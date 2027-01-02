"""Bind Plan B to the inputs of a completed, immutable historical replay."""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import re
import time

from sqlalchemy import text

from tools import run_causal_research as replay


# Sealed sessions for both ranking and execution, including original file hashes and revision.
TAPE_DIGEST = "8ad9b816d4c5e89875da1dfa8037637ecad0d4704f856ce4fd7d72313e903bd5"
SSE_DIGEST = "84e9577306a06bb52e0fb96eee32efbe5e7e681a685958d3e85f1a947f5e7510"


def protocol():
    modules = (
        "planb_inputs", "planb_study", "planb_auction", "planb_pair", "paper_research",
        "verified_strategy", "solo_risk_guard", "strategy_four_lanes", "strategy_rule_replay",
        "causal_research", "causal_replay", "replay_actions", "replay_archive", "replay_names",
        "market_truth",
    )
    files = [f"server/engine/{name}.py" for name in modules] + [
        replay.SCRIPT, "server/common/research_execution_math.py",
        "server/common/capital_flow_source_contract.py", "server/common/qmt_history_coverage.py",
        "integrations/qmt/datadir.py",
    ]
    digest = hashlib.sha256()
    for name in files:
        digest.update(name.encode() + b"\0")
        digest.update((replay.ROOT / name).read_bytes().replace(b"\r\n", b"\n"))
    return digest.hexdigest()


def _request(job, receipt):
    if not re.fullmatch("[0-9a-f]{32}", job) or not re.fullmatch("[0-9a-f]{64}", receipt):
        raise ValueError("invalid Plan B source identity")
    return dict(study=replay.PLANB, source_job=job, source_receipt=receipt, protocol=protocol(),
                capital=50000, start="2025-12-01", source_start="2026-01-05", end="2026-12-30",
                tape_digest=TAPE_DIGEST, sse_digest=SSE_DIGEST)


def validate_request(request):
    if request != _request(request.get("source_job", ""), request.get("source_receipt", "")):
        raise ValueError("Plan B protocol changed after registration")


def _source(engine, job):
    if not re.fullmatch("[0-9a-f]{32}", job):
        raise ValueError("invalid Plan B source job")
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT request_json, idempotency_key, result_ref FROM st_job_v2
            WHERE job_id=:job AND job_type=:kind AND status='COMPLETED'
        """), dict(job=job, kind=replay.JOB)).one_or_none()
    if not row:
        raise ValueError("Plan B requires a completed causal replay")
    original = json.loads(row.request_json)
    key = replay._hash(json.dumps(original, sort_keys=True).encode())
    request = _request(job, row.result_ref or "")
    if (key != row.idempotency_key or job != key[:32] or "study" in original
            or original.get("start") != request["source_start"] or original.get("end") != request["end"]
            or not all(re.fullmatch("[0-9a-f]{64}", original.get(k + "_digest", ""))
                       for k in ("archive", "auction", "flow", "reference", "industry"))):
        raise ValueError("incompatible Plan B source protocol")
    return request, original


def request_for(engine, job):
    return _source(engine, job)[0]


def _verified(path: Path, expected):
    data = path.read_bytes()
    if replay._hash(data) != expected:
        raise ValueError(f"Plan B source digest mismatch: {path.name}")
    return data


def _load(market, source, request, original):
    report = json.loads(_verified(source / "replay.json", request["source_receipt"]))
    if (report["request"] != original or report["mode"] != "HISTORICAL_REPLAY"
            or report["funding_eligible"] is not False or report["real_order_authority"] is not False):
        raise ValueError("invalid Plan B source replay")
    manifest = json.loads(_verified(source / "sources.json", report["source_hash"]))
    hashes = manifest["hashes"]
    # Never write progress into the source job. Only copy the inputs read by Market.inputs.
    evidence = {"auction_0930.npz", "dividends.json", "flow_evidence.json", "flow_receipts.csv.gz",
                "industry_evidence.json", "reference_evidence.json", "shares_receipts.csv.gz",
                "qmt_verified_replay_days.jsonl"}
    required = evidence | {"calendar", "sectors", "shares"}
    required.update("daily-" + d for d in sorted(manifest["daily"])[::10])
    if not manifest["daily"] or not required <= hashes.keys():
        raise ValueError("incomplete Plan B input manifest")
    for i, (key, digest) in enumerate(hashes.items()):
        if i % 100 == 0:
            market.progress("Plan B archive", i, len(hashes))
        if re.fullmatch(r"\d{4}-\d\d-\d\d-[0-9a-f]{16}", key):
            # Index the original minute tapes in place. Market.prepare fetches only gaps.
            market._read_minutes(source / (key + ".json"))
            if market.hashes[key] != digest:
                raise ValueError(f"Plan B minute digest mismatch: {key}")
            continue
        if key in evidence or re.fullmatch(r"names-\d{4}-\d\d-\d\d\.json", key):
            name = key
        elif key in {"calendar", "sectors", "shares"} or re.fullmatch(r"daily-\d{4}-\d\d-\d\d", key):
            name = key + ".csv.gz"
        else:
            continue
        path = market.folder / name
        if path.exists():
            _verified(path, digest)
        else:
            tmp = path.with_suffix(".part")
            tmp.write_bytes(_verified(source / name, digest))
            replay._receipt_io(tmp.replace, path)
    # With no engine attached a missing daily partition cannot silently refresh from live SQL.
    inputs = dict(original)
    inputs.pop("history_from", None)
    dates, *_ = market.inputs(inputs)
    if (dates != report["dates"] or market.daily_counts != manifest["daily"]
            or any(market.hashes.get(k) != hashes[k] for k in required)):
        raise ValueError("Plan B archived coverage changed")


def _supplement_dividends(market, request):
    """Bind newly verified settlement events without revising the sealed source replay."""
    from server.engine.replay_actions import load_actions

    def identity(row):
        # A later ingestion of the same retained source revision can change these two fields.
        return {k: v for k, v in row.items() if k not in {"source_batch", "received_at"}}

    archived = market.daily.actions
    ids = {row["event_id"] for row in archived.values()}
    extra = {}
    for row in load_actions(market.engine, request["source_start"], request["end"]):
        key = row["code"], row["ex_date"]
        if key in archived:
            if identity(row) != identity(archived[key]):
                raise ValueError(f"Plan B dividend conflicts with archive: {key}")
            continue
        if key in extra or row["event_id"] in ids or row["scope"] != "RETROSPECTIVE_SETTLEMENT_ONLY":
            raise ValueError(f"ambiguous Plan B dividend: {key}")
        ids.add(row["event_id"])
        extra[key] = row

    path = market.folder / "planb-dividends.json"
    if not path.exists():
        replay.save(path, list(extra.values()))
    raw = path.read_bytes()
    frozen = json.loads(raw)
    if [identity(row) for row in frozen] != [identity(row) for row in extra.values()]:
        raise ValueError("Plan B supplemental dividend evidence changed")
    market.hashes[path.name] = replay._hash(raw)
    market.daily.actions = {**archived, **{(row["code"], row["ex_date"]): row for row in frozen}}


def _supplement_minutes(market, digest):
    import numpy as np
    from server.engine.causal_replay import _GRID

    path = market.folder.parent / f"planb-tape-{digest}.json"
    proofs = json.loads(_verified(path, digest))
    if len({(p["code"], p["date"]) for p in proofs}) != len(proofs):
        raise ValueError("duplicate Plan B minute session")
    with np.load(market.folder / "auction_0930.npz", allow_pickle=False) as archive:
        auction = {key: archive[key] for key in ("days", "codes", "open", "volume", "amount")}
    market.planb_first_minutes = {}
    for proof in proofs:
        _attach_session(market, proof, auction, _GRID)
    market.hashes[path.name] = digest


def _attach_session(market, proof, auction, grid):
    code, day = proof["code"], proof["date"]
    rows = proof["bars"]
    daily = market.daily.get((code, day))
    if (not daily or daily["suspended"]
            or proof["dataset"] != "neigezhu/china-a-share-1min-ohlcv"
            or proof["revision"] != "ba589a11534825044fe5a6b84838f50ba8d8d188"
            or not re.fullmatch("[0-9a-f]{64}", proof["sha256"])
            or proof["file"] != f"data/stock_1m/{'SH' if code.startswith('6') else 'SZ'}/{code}.parquet"
            or tuple(r[0] for r in rows) != ("09:30",) + grid):
        raise ValueError("unexpected Plan B minute source or clock")
    i, j = list(auction["days"]).index(day), list(auction["codes"]).index(code)
    opening = [auction[k][i, j] for k in ("open", "volume", "amount")]
    # The public minute file truncates turnover to whole yuan. The auction may carry cents.
    if (rows[0][4:6] != opening[:2] or not math.isfinite(opening[2])
            or rows[0][6] != math.floor(opening[2]) or rows[0][4] != daily["auction_open"]
            or [rows[0][1], max(r[2] for r in rows), min(r[3] for r in rows), rows[-1][4]]
            != [daily[k] for k in ("open", "high", "low", "close")]
            or sum(r[5] for r in rows) != daily["volume"]
            or not 0 <= daily["amount"] - sum(r[6] for r in rows) <= sum(r[5] > 0 for r in rows)):
        raise ValueError("Plan B supplement disagrees with daily bar or auction")
    # If later prints cannot be reconciled, bind only the independently verified opening.
    # Never publish such a session to the full-minute cache or use it to rank candidates.
    if proof.get("scope") == "OPENING_ONLY":
        for _, op, hi, lo, close, vol, amount in rows[:2]:
            if not (all(math.isfinite(x) for x in (op, hi, lo, close, vol, amount))
                    and daily["low"] <= lo <= min(op, close) <= max(op, close) <= hi <= daily["high"]
                    and vol > 0 and lo * vol - 1 <= amount <= hi * vol + 1):
                raise ValueError("invalid opening minute")
        market.planb_first_minutes[code, day] = (rows[1][4], rows[1][5], proof["dataset"])
        return
    if "scope" in proof:
        raise ValueError("unknown Plan B tape scope")
    tape, qty, money = [], 0, 0
    for stamp, op, hi, lo, close, vol, amount in rows:
        if (not all(math.isfinite(x) for x in (op, hi, lo, close, vol, amount))
                or not 0 < lo <= min(op, close) <= max(op, close) <= hi or vol < 0 or amount < 0
                or not daily["low"] * vol - 1 <= amount <= daily["high"] * vol + 1):
            raise ValueError("invalid supplemental minute")
        qty += vol
        money += amount
        tape.append([stamp, close, money / qty, vol])
    key = day + "-" + proof["sha256"][:16]
    cached = market.folder / (key + ".json")
    if not cached.exists():
        replay.save(cached, dict(bars={code: tape}, sources={proof["dataset"]: len(tape)}))
    if market._read_minutes(cached) != {code: tape}:
        raise ValueError("conflicting supplemental minute cache")


def _index_closes(market, digest):
    """QMT index bars are public at close. Bind the exact series, distinct from 000001.SZ."""
    from datetime import date
    from integrations.qmt.datadir import DAILY_PERIOD, iter_index_daily_rows, load_dat
    from server.engine.replay_archive import _roots

    path = market.folder / "sse-index.json"
    if not path.exists():
        dates = [date.fromisoformat(day) for day in market.calendar]
        for root, _ in _roots():
            archive = load_dat(root, "SH", DAILY_PERIOD, "000001")
            if archive is None:
                continue
            series = [(dt.isoformat(), row[-1], float(row[4]), float(row[9]))
                      for dt, row in iter_index_daily_rows(archive, dates)]
            blob = json.dumps(series, separators=(",", ":"), allow_nan=False).encode()
            if replay._hash(blob) == digest:
                temp = path.with_suffix(".part")
                temp.write_bytes(blob)
                replay._receipt_io(temp.replace, path)
                break
        else:
            raise ValueError("Plan B SSE Composite archive unavailable or changed")
    rows = json.loads(_verified(path, digest))
    if ([r[0] for r in rows] != list(market.calendar)
            or any(symbol != "000001.SH" or not (0 < close < math.inf and 0 < prev < math.inf)
                   or (i and abs(rows[i-1][2] - prev) > .0011)
                   for i, (_, symbol, close, prev) in enumerate(rows))):
        raise ValueError("invalid SSE Composite coverage")
    market.hashes[path.name] = digest
    return [r[2] for r in rows]


def run(engine, folder, request):
    from server.engine import planb_study

    expected, original = _source(engine, request["source_job"])
    if request != expected:
        raise ValueError("Plan B source or protocol changed")
    market = replay.Market(None, folder, time.monotonic() + 1200)
    _load(market, folder.parent / request["source_job"], request, original)
    market.sse_closes = _index_closes(market, request["sse_digest"])
    market.engine = engine
    _supplement_dividends(market, request)
    _supplement_minutes(market, request["tape_digest"])
    receipt = planb_study.run(market, request)
    _verified(folder / "replay.json", receipt)
    return receipt
