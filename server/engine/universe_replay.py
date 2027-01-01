"""Queue-owned replay of the frozen whole-market experiments, independent of previous picks."""
from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import re
import time
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

from server.engine import absolute_return, cash_quality, defensive, dislocation, issuer_events, multiweek
from server.engine.medium_horizon import HOLD, METHODS, NAMES, confirm_estimates, rank_medium, revisions
from server.engine.universe_ledger import AUCTION, GRID, HALTS, RULES, SHORT_STRESS, evaluate, fen, limits, risk
from server.engine.universe_selection import FAMILIES, checked, daily_panel, demand, rank

YEARS = ("2025", "2026")
FILES = ("daily.csv.gz", "aliases.json", "actions.json", "rules.md", "auction.md",
         "refs-2025.csv.gz", "refs-2026.csv.gz", "minutes-2025.json.gz", "minutes-2026.json.gz")
CASES = [(family, rule, stress) for family in (*FAMILIES, "MIX")
         for rule in (*RULES, *AUCTION)
         for stress in (("PRIMARY", "COST") if rule in AUCTION else SHORT_STRESS)]
PRICE_FILES = tuple(f for f in FILES if f != "auction.md")
QUALITY_FILES = PRICE_FILES + ("fundamentals.csv.gz",)
EVENT_FILES = PRICE_FILES + ("notices.json",)
MEDIUM_FILES = PRICE_FILES + ("reports.csv.gz", "printed-eps.json")
STRESS = ("PRIMARY", "EARLY", "DELAY", "HIGHCOST", "WEIGHTED")
WEEK_CASES = [(family, rule, stress) for family in multiweek.NAMES
              for rule in multiweek.METHODS for stress in STRESS]
ABSOLUTE_CASES = [(family, rule, stress) for family in absolute_return.NAMES
                  for rule in multiweek.METHODS for stress in STRESS]
QUALITY_CASES = [(family, rule, stress) for family in cash_quality.NAMES
                 for rule in multiweek.METHODS for stress in STRESS]
DEFENSIVE_CASES = [(family, rule, stress) for family in defensive.NAMES
                   for rule in METHODS for stress in STRESS]
EVENT_CASES = [(family, rule, stress) for family in (*issuer_events.NAMES, "MIX")
               for rule in issuer_events.METHODS for stress in STRESS]
DISLOCATION_CASES = [(family, rule, stress) for family in (*dislocation.NAMES, "MIX")
                     for rule in dislocation.METHODS for stress in STRESS]
MEDIUM_CASES = [(family, rule, stress) for family in (*NAMES, "MIX") for rule in METHODS
                for stress in STRESS]


def digest(data):
    return hashlib.sha256(data).hexdigest()


def protocol():
    base = Path(__file__).resolve().parents[2]
    modules = ("server/engine/absolute_return.py", "server/engine/multiweek.py", "server/engine/issuer_events.py",
               "server/engine/cash_quality.py", "server/engine/defensive.py",
               "server/engine/dislocation.py", "server/engine/medium_horizon.py", "server/engine/universe_replay.py", "server/engine/universe_selection.py",
               "server/engine/universe_ledger.py", "server/engine/causal_research.py",
               "server/engine/causal_replay.py", "server/engine/market_truth.py",
               "server/engine/strategy_four_lanes.py", "server/engine/strategy_rule_replay.py",
               "server/common/research_execution_math.py", "tools/run_causal_research.py")
    return digest(b"\0".join((base / file).read_bytes().replace(b"\r\n", b"\n") for file in modules))


def validate_request(request):
    keys = {"study", "source_job", "source_receipt", "protocol", "files", "selections", "capital", "bps"}
    weeks = request.get("design") in ("WEEKS", "ABSOLUTE", "DEFENSIVE")
    medium = request.get("design") == "MEDIUM"
    notices = request.get("design") == "EVENT"
    dislocated = request.get("design") == "DISLOCATION"
    files = EVENT_FILES if notices else PRICE_FILES if weeks or dislocated else MEDIUM_FILES if medium else FILES
    quality = request.get("design") == "QUALITY"
    if quality:
        files = QUALITY_FILES
    if weeks or notices or medium or dislocated or quality:
        keys.add("design")
    if (set(request) != keys or request["study"] != "UNIVERSE_REPLAY" or request["capital"] != 50000 or
            request["bps"] != 50 or not re.fullmatch("[0-9a-f]{32}", request["source_job"]) or
            set(request["files"]) != set(files) or set(request["selections"]) != set(YEARS) or
            request["protocol"] != protocol() or not all(re.fullmatch("[0-9a-f]{64}", h) for h in
            (request["source_receipt"], *request["files"].values(), *request["selections"].values()))):
        raise ValueError("invalid frozen universe study")


def verified_frame(record, row):
    """Only the original labels can participate in triggers or fills. No imputed volume."""
    bars, lower = record["bars"], record["qty_lower"]
    labels = tuple(r[0] for r in bars)
    offset = int(labels[0] == "0931")
    full = GRID[offset:]
    if (not record["research_ohlcv_ok"] or labels != full or
            len(lower) != len(bars) or any(len(b) != 6 for b in bars)):
        raise ValueError("unverified minute grid")
    raw = np.asarray([r[1:] for r in bars])
    qty = np.asarray(lower)
    if (raw.dtype.kind not in "iu" or qty.dtype.kind not in "iu" or qty.ndim != 1 or
            (qty < 0).any() or (qty > raw[:, 4]).any() or (raw[:, 2] <= 0).any() or
            (raw[:, 2] > np.minimum(raw[:, 0], raw[:, 3])).any() or
            (raw[:, 1] < np.maximum(raw[:, 0], raw[:, 3])).any() or
            [raw[0, 0], raw[:, 1].max(), raw[:, 2].min(), raw[-1, 3]] !=
            [fen(row[k]) for k in ("open", "high", "low", "close")] or
            qty.sum() > record["daily_shares"]):
        raise ValueError("minute OHLCV does not reconcile")
    raw[:, 4] = qty
    row.update(offset=offset, frame=raw, basis=record["basis"],
               excluded_decisions=record.get("excluded_decisions", ()),
               excluded_windows=record.get("excluded_windows", ()))
    if labels != GRID:
        # Missing auction indications can only widen NAV risk. These bounds are never fill prices.
        bounds = np.empty((len(GRID), 4), dtype=np.int64)
        bounds[:] = [0, fen(row["high"]), fen(row["low"]), 0]
        bounds[[GRID.index(s) for s in labels]] = raw[:, :4]
        row["bounds"] = bounds


def market_for(panel, wanted, tape, events):
    days, codes, fields, _ = panel
    market, missing, halts = {}, [], []
    origins = {}
    if any(c not in wanted or set(dd) - set(wanted[c]) for c, dd in tape.items()):
        raise ValueError("unexpected minute partition")
    for c, dates in wanted.items():
        j = codes.index(c)
        for d in dates:
            key, i = (c, d), days.index(d)
            rec = tape.get(c, {}).get(d)
            if key in HALTS:
                if rec:
                    raise ValueError("suspension conflicts with tape")
                market[key] = dict(notice=HALTS[key], distribution=events.get(key))
                halts.append(key)
                continue
            row = {k: float(fields[k][i, j]) for k in ("open", "high", "low", "close", "pre_close")}
            if (not all(np.isfinite(p) and p > 0 for p in row.values()) or
                    fields["suspended"][i, j] != 0 or fields["unknown_name"][i, j] != 0):
                # Already-public actions remain known even if the later quote is unusable.
                market[key] = dict(unavailable=True, distribution=events.get(key))
                missing.append(key)
                continue
            special = ((c == "300561" and "2025-04-24" <= d <= "2025-04-30") or
                       (c == "002693" and "2025-04-30" <= d <= "2025-05-09"))
            blocked = bool(fields["excluded"][i, j])
            row.update(excluded=blocked, exit_verified=not blocked or special,
                       distribution=events.get(key), **limits(c, d, row["pre_close"]))
            if rec:
                if abs(fields["volume"][i, j] - rec["daily_shares"]) > 50:
                    raise ValueError(f"daily volume disagrees: {key}")
                verified_frame(rec, row)
                origins[row["basis"]] = origins.get(row["basis"], 0)+1
            else:
                missing.append(key)
            market[key] = row
    return market, dict(wanted=sum(map(len, wanted.values())), symbols=len(wanted), missing=missing,
                        notices=halts, verified=sum(origins.values()), sources=origins)


def experiment(inputs, family, rule, stress):
    results, years = {}, []
    for year in YEARS:
        days, plans, market = inputs[year]
        results[year], paths = evaluate(plans[family], days, market, rule, stress, year)
        years.append(paths)
    # A deletion in either half of either year can change the next year's initial equity.
    continuous = {(a if a == b else a+"-"+b): risk([left, right])
                  for a, left in years[0].items() for b, right in years[1].items()
                  if (rule in METHODS or rule in dislocation.METHODS or rule in issuer_events.METHODS
                      or rule in multiweek.METHODS or a == b)}
    passed = (all(r["passed"] for r in results.values()) and
              all(r and r["passed"] for r in continuous.values()))
    return dict(family=family, rule=rule, scenario=stress, years=results, continuous=continuous,
                complete=all(r is not None for r in continuous.values()), met_metrics=passed,
                primary=rule not in AUCTION and family not in ("FIXED", "BLIND") and stress == "PRIMARY")


def run(engine, folder, request):
    from tools.run_causal_research import save

    validate_request(request)
    identity = digest(json.dumps(request, sort_keys=True).encode())
    if folder.name != identity[:32]:
        raise ValueError("unexpected job directory")
    weeks = request.get("design") == "WEEKS"
    defense = request.get("design") == "DEFENSIVE"
    absolute = request.get("design") == "ABSOLUTE"
    quality = request.get("design") == "QUALITY"
    medium = request.get("design") == "MEDIUM"
    notices = request.get("design") == "EVENT"
    dislocated = request.get("design") == "DISLOCATION"
    cases = EVENT_CASES if notices else DISLOCATION_CASES if dislocated else MEDIUM_CASES if medium else CASES
    horizon = issuer_events.HOLD if notices else dislocation.HOLD if dislocated else HOLD if medium else 7
    if weeks:
        cases, horizon = WEEK_CASES, multiweek.HOLD
    if absolute:
        cases, horizon = ABSOLUTE_CASES, multiweek.HOLD
    if quality:
        cases, horizon = QUALITY_CASES, multiweek.HOLD
    if defense:
        cases, horizon = DEFENSIVE_CASES, defensive.HOLD
    deadline = time.monotonic()+900
    progress = dict(pid=os.getpid(), run_uid=os.environ["PROBIGA_SCHEDULER_HISTORY_RUN_UID"],
                    total=len(cases)+len(YEARS), completed=0)

    def tick(name):
        if time.monotonic() > deadline:
            raise TimeoutError(f"universe replay: {name}")
        progress.update(current=name, last_progress_at=datetime.now().isoformat())
        save(folder/"progress.json", progress)

    def load(name):
        return checked(folder/name, request["files"][name])

    def csv(name):
        return pd.read_csv(io.BytesIO(load(name)), compression="gzip", dtype={"stock_code": str}, low_memory=False)

    tick("verify")
    load("rules.md")
    if not (weeks or absolute or quality or defense or medium or dislocated or notices):
        load("auction.md")
    source = folder.parent/request["source_job"]
    extras = csv("daily.csv.gz")
    actions = json.loads(load("actions.json"))
    events = {(c, d): p for c, d, p, *_ in actions}
    if medium:
        docs = pd.read_csv(io.BytesIO(load("reports.csv.gz")), compression="gzip", dtype=str, keep_default_na=False)
        earnings = revisions(docs, actions)
        del docs
        tick("reports")
    aliases = {c: v["previous"] for c, v in json.loads(load("aliases.json"))["mapping"].items()}
    inputs, coverage, summary, receipts = {}, {}, {}, {}
    for year in YEARS:
        panel = daily_panel(source, request["source_receipt"], extras, year, tick, aliases, events,
                            csv("refs-"+year+".csv.gz"))
        if defense:
            selection = defensive.rank_defensive(panel, year)
        elif quality:
            selection = cash_quality.rank_quality(panel, year, csv("fundamentals.csv.gz"))
        elif absolute:
            selection = absolute_return.rank_absolute(panel, year)
        elif weeks:
            selection = multiweek.rank_weeks(panel, year)
        elif notices:
            selection = issuer_events.rank_notices(panel, year, json.loads(load("notices.json")))
        elif dislocated:
            selection = dislocation.rank_dislocations(panel, year, actions)
        else:
            selection = rank_medium(panel, year, earnings) if medium else rank(panel, year)
        raw = json.dumps(selection, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()
        if digest(raw) != request["selections"][year]:
            raise ValueError(f"selection changed: {year}")
        save(folder/f"selection-{year}.json", json.loads(raw))
        if medium:
            confirm_estimates(selection["plans"], json.loads(load("printed-eps.json")))
        tape = json.loads(gzip.decompress(load("minutes-"+year+".json.gz")))
        wanted = demand(panel, selection, horizon)
        market, detail = market_for(panel, wanted, tape, events)
        detail.update(sessions=len(selection["coverage"]), universe=len(panel[1]))
        coverage[year] = detail
        inputs[year] = panel[0], selection["plans"], market
        del panel, selection, tape
        progress["completed"] += 1
        tick(year)
    checkpoint = folder/"receipts.json"
    if checkpoint.is_file():
        prior = json.loads(checkpoint.read_bytes())
        if prior["identity"] != identity:
            raise ValueError("wrong checkpoint identity")
        receipts = prior["receipts"]
    for family, rule, stress in cases:
        key = "-".join((family, rule, stress))
        path = folder/(key+".json")
        if key in receipts:
            item = json.loads(checked(path, receipts[key]))
        else:
            item = experiment(inputs, family, rule, stress)
            save(path, item)
            receipts[key] = digest(path.read_bytes())
            save(checkpoint, dict(identity=identity, receipts=receipts))
        for year in YEARS:
            del item["years"][year]["orders"]
        summary[key] = item
        progress["completed"] += 1
        tick(key)
    report = dict(request=request, mode="HISTORICAL_REPLAY", money_unit="CNY_FEN", receipts=receipts,
                  funding_eligible=False, real_order_authority=False, coverage=coverage, summary=summary,
                  qualified=[k for k, v in summary.items() if v["primary"] and v["met_metrics"]])
    save(folder/"replay.json", report)
    return digest((folder/"replay.json").read_bytes())
