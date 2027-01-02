"""Historical 50k first-dip comparison. Never attribute these wallets to the flow-gated mix."""
from __future__ import annotations

from bisect import bisect_right
import csv
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import re
import time

import numpy as np
import pandas as pd

from server.engine import planb_auction, planb_inputs, planb_study as study, verified_strategy as plan
from server.engine.causal_replay import _GRID, daily_limits
from server.engine.market_truth import CHINEXT_20CM_EFFECTIVE_DATE
from tools import run_causal_research as task

BANDS = (1e12, *study.MARKET_BANDS)
COSTS = (25, 50, 100)
CASES = ("base", "lowdip", "always", *("band" + str(i) for i in range(len(BANDS) + 1)))


def request_for(digest):
    if not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ValueError("invalid historical panel identity")
    return dict(study=task.DIP_HISTORY, source=digest, capital=50000, bands=list(BANDS),
                protocol=planb_inputs.protocol(), study_hash=sha256(Path(__file__).read_bytes()).hexdigest())


def _input(base, hashes, name):
    return planb_inputs._verified(base / name, hashes[name])


class Panel:
    """Raw stock prices only. Backfilled names and contemporary industry labels are not PIT evidence."""

    def __init__(self, base, hashes):
        self.base, self.hashes = base, hashes
        with np.load(BytesIO(_input(base, hashes, "panel.npz")), allow_pickle=False) as f:
            self.days = f["days"].tolist()
            self.codes = f["codes"]
            self.data = {k: f[k] for k in ("open", "high", "low", "close", "pre_close", "amount", "volume")}
        if (self.days != sorted(set(self.days)) or self.codes.tolist() != sorted(set(self.codes.tolist()))
                or not all(re.fullmatch(r"(00|30|60|68)\d{4}", c) for c in self.codes)
                or not all(x.shape == (len(self.days), len(self.codes)) for x in self.data.values())):
            raise ValueError("invalid daily stock axes")
        self.index = {c: j for j, c in enumerate(self.codes)}
        flow = list(csv.DictReader(_input(base, hashes, "proof.csv").decode("utf-8-sig").splitlines()))
        self.start = self.days.index("2020-01-02")
        if (self.start < 26 or self.days[-1] != "2025-12-31" or len(flow) != 1455
                or [x["date"] for x in flow] != self.days[self.start:] or any(int(x["timely_count"]) for x in flow)):
            raise ValueError("historical flow audit changed, review full portfolio eligibility")
        self.flow_days = sum(int(x["eligible_count"]) > 0 for x in flow)
        d = self.data
        o, h, l, c, p, a, v = d.values()
        valid = ((o > 0) & (p > 0) & (l > 0) & (a > 0) & (v > 0)
                 & (l <= np.minimum(o, c)) & (h >= np.maximum(o, c)))
        if not all(np.isfinite(x[valid]).all() for x in d.values()) or (valid[1:].sum(axis=1) < 1000).any():
            raise ValueError("missing market session or malformed daily values")
        self.valid = valid
        self.regular = valid & (valid.cumsum(axis=0, dtype=np.int32) > 5)
        self.total = np.sum(a, axis=1, where=valid)
        with np.load(BytesIO(_input(base, hashes, "additional.npz")), allow_pickle=False) as add:
            if (add["days"].tolist() != self.days or not np.isfinite(add["turnover"]).all()
                    or (add["turnover"] < 0).any() or add["turnover"].shape != self.total.shape):
                raise ValueError("unreconciled additional turnover")
            self.total += add["turnover"]
        self.events = json.loads(_input(base, hashes, "dividends.json"))
        self.reg_amount = np.sum(a, axis=1, where=self.regular)
        self.chain = np.abs(c[:-1] - p[1:]) < .005
        with np.errstate(invalid="ignore", divide="ignore"):
            self.change = np.round((c / p - 1) * 100, 2)
        self.eq = np.array([np.clip(x[m], -11, 21).mean() if m.any() else np.nan
                            for x, m in zip(self.change, self.regular)])
        self.growth = np.char.startswith(self.codes, "30")
        self.tech = np.char.startswith(self.codes, "68")

    def band(self, i):
        return np.where(self.tech | (self.growth & (self.days[i] >= CHINEXT_20CM_EFFECTIVE_DATE.isoformat())),
                        19.5, 9.5)

    def select(self, n):
        i, d = n - 1, self.data
        ch, reg = self.change, self.regular
        info = dict(entry=self.days[n], signal=self.days[i], turnover=float(self.total[i]),
                    regular_turnover=float(self.reg_amount[i]), regular_avg20=float(self.reg_amount[i-19:i+1].mean()))
        if not info["regular_avg20"] > 0 or not np.isfinite(self.eq[i-9:i+1]).all():
            raise ValueError("incomplete first dip lookback")
        ratio = info["regular_turnover"] / info["regular_avg20"]
        prev = reg[i-1] & (ch[i-1] >= self.band(i-1))
        premium = ch[i, prev & reg[i]]
        info.update(regular_ratio=ratio, down=int((reg[i] & (ch[i] <= -self.band(i))).sum()),
                    ret10=float((np.prod(1 + self.eq[i-9:i+1] / 100) - 1) * 100),
                    premium=float(premium.mean()) if len(premium) else None)
        if (ratio < .9 or info["ret10"] <= plan.CRASH_LOCK_RET10_PCT or info["down"] > plan.FIRST_DIP_MAX_DT_CNT
                or not len(premium) or info["premium"] < plan.FIRST_DIP_MIN_YZT_RET_PCT):
            return info, []
        idx = np.flatnonzero(prev & reg[i] & self.valid[i-20:n].all(axis=0) & self.chain[i-20:i].all(axis=0))
        if not len(idx):
            return info, []
        close, amt = d["close"], d["amount"]
        frame = pd.DataFrame(dict(prev_zt=prev[idx], is_zt=ch[i, idx] >= self.band(i)[idx],
                                  change_pct=ch[i, idx], amount=amt[i, idx], close=close[i, idx],
                                  vol_ratio5=amt[i, idx] * 5 / amt[i-4:n, idx].sum(axis=0),
                                  ma5=close[i-4:n, idx].mean(axis=0)), index=self.codes[idx])
        candidates = []
        for code, row in study.filter_rows(frame, "dip", "old", set()).iloc[:12].iterrows():
            item = plan._record(code, row, "first_dip", None)
            vp = plan.build_operation_plan(item, signal_date=info["signal"], buy_date=info["entry"],
                                           sell_date="", rank=len(candidates)+1)
            if vp["shares"] > 0:
                candidates.append(dict(item, verified_plan=vp))
            if len(candidates) == plan.STRATEGIES["first_dip"]["max_picks"]:
                break
        return info, candidates

    def quote(self, n, code):
        day, j = self.days[n], self.index[code]
        path = "bars/" + code + ".npz"
        if path not in self.hashes or not self.valid[n, j]:
            return None
        with np.load(BytesIO(_input(self.base, self.hashes, path)), allow_pickle=False) as f:
            dates = f["days"].tolist()
            if day not in dates:
                return None
            if dates != sorted(set(dates)) or f["time"].tolist() != ["09:30", *_GRID]:
                raise ValueError(f"invalid minute grid {day} {code}")
            k = dates.index(day)
            op, hi, lo, cl, vol, cash = [f[key][k] for key in ("open", "high", "low", "close", "volume", "amount")]
            src = str(f["source"][k])
        row = {key: float(value[n, j]) for key, value in self.data.items()}
        row.update(daily_limits(code, "", day, row["pre_close"]))
        active = vol > 0
        if (not all(z.shape == (241,) and np.isfinite(z).all() for z in (op, hi, lo, cl, vol, cash))
                or np.any(vol < 0) or np.any(cash < 0) or not active.any()
                or np.any(lo[active] > np.minimum(op, cl)[active] + .0001)
                or np.any(hi[active] < np.maximum(op, cl)[active] - .0001)
                or abs(op[active][0] - row["open"]) > .005 or abs(cl[-1] - row["close"]) > .005
                or hi[active].max() > row["high"] + .005 or lo[active].min() < row["low"] - .005
                or abs(vol.sum() - row["volume"]) >= 100
                or abs(cash.sum() - row["amount"]) > max(242, row["amount"] * 1e-6)
                or np.any(cl[1:] < row["limit_down"] - .005) or np.any(cl[1:] > row["limit_up"] + .005)):
            raise ValueError(f"minute evidence conflicts with daily bar {day} {code}")
        # A mixed OHLC bar must never stand in for an independent opening print.
        single = (active[0] and hi[0] == lo[0] == cl[0] == op[0]
                  and abs(cl[0]*vol[0] - cash[0]) <= cl[0]*100 + 1)
        row.update(source=src, single=bool(single), auction_open=float(cl[0]) if active[0] else np.nan,
                   suspended=False, excluded=False, unknown_name=False, vol_ratio=None,
                   dividend=self.events.get(day + "/" + code), minutes=list(zip(_GRID, cl[1:].tolist(), vol[1:].tolist())))
        return row


def variants(items, total):
    group = bisect_right(BANDS, total)
    small = [r for r in items if r["amount"]*1000 < total]
    return {name: small if (name == "always" or name == "lowdip" and total < 2.5e12
                            or name == "band" + str(group)) else items for name in CASES}


def _wallets():
    for mode in ("minute", "single"):
        for c in COSTS:
            for rule in CASES:
                yield f"{mode}.{rule}:{c}", mode, rule, c
            for rule in ("base", "lowdip"):
                yield f"year_{mode}.{rule}:{c}", mode, rule, c


def _session(panel, n, states):
    day = panel.days[n]
    info, items = panel.select(n)
    info["breadth"] = None  # First dips never require the mainline opening breadth gate.
    picks = variants(items, info["turnover"])
    needed = {p["stock_code"] for state in states.values() for p in state.get("open_positions", [])}
    codes = needed | {r["stock_code"] for r in items}
    bars = {code: panel.quote(n, code) for code in sorted(codes)}
    info["candidates"] = {r["stock_code"]: dict(amount=r["amount"],
                         share_pct=100*r["amount"]/info["turnover"],
                         source=(bars[r["stock_code"]] or {}).get("source"),
                         single=(bars[r["stock_code"]] or {}).get("single")) for r in items}
    info["missing"] = [c for c in bars if bars[c] is None]
    openings = dict(minute=bars, single={c: b if b and b["single"] else None for c, b in bars.items()})
    books = {}
    for key, mode, rule, cost in _wallets():
        state = states[key]
        if "error" not in state:
            try:
                books[key] = study.settle(state, "dip.old", info, picks[rule], openings[mode], bars, study.costs(cost))
                for pos in state["open_positions"]:
                    if pos["entry_date"] == day:
                        pos["entry_mode"] = mode + "_0931"
                        pos["entry_source"] = bars[pos["stock_code"]]["source"]
                continue
            except study.MissingPosition as exc:
                states[key] = dict(error=str(exc), blocked=day)
        books[key] = states[key]
    return dict(info=info, books=books)

def run(engine, folder, request):
    if request != request_for(request["source"]):
        raise ValueError("historical dip comparison protocol changed")
    market = task.Market(None, folder, time.monotonic()+900)
    source = folder.parent / ("dip-input-" + request["source"])
    hashes = json.loads(planb_inputs._verified(source / "manifest.json", request["source"]))
    market.progress("daily panel", 0, 1455)
    panel = Panel(source, hashes)
    dates = panel.days[panel.start:]
    checkpoint = folder / "state.json"
    states = {key: planb_auction.initial() for key, *_ in _wallets()}
    results = {}
    if checkpoint.exists():
        saved = json.loads(checkpoint.read_bytes())
        if (saved["request"] != request or set(saved["states"]) != set(states)
                or list(saved["results"]) != dates[:len(saved["results"])]):
            raise ValueError("incompatible paired research checkpoint")
        states, results = saved["states"], saved["results"]
    for n, day in enumerate(dates):
        if day in results:
            continue
        if n and day[:4] != dates[n-1][:4]:
            states.update({k: planb_auction.initial() for k in states if k.startswith("year_")})
        session = _session(panel, panel.start+n, states)
        path = folder / ("book-" + day + ".json")
        task.save(path, session)
        results[day] = sha256(path.read_bytes()).hexdigest()
        if (n+1) % 20 == 0 or n+1 == len(dates):
            task.save(checkpoint, dict(request=request, states=states, results=results))
            market.progress("first dip " + day, n+1, len(dates))
    errors, gaps = {}, {}
    for day, digest in results.items():
        row = json.loads(planb_inputs._verified(folder / ("book-" + day + ".json"), digest))
        if row["info"]["missing"]:
            gaps[day] = row["info"]["missing"]
        for key, ledger in row["books"].items():
            if "error" in ledger:
                errors.setdefault(key, ledger["error"])
    report = dict(request=request, mode="HISTORICAL_REPLAY", funding_eligible=False, real_order_authority=False,
                  mix=dict(status="BLOCKED", timely=0, raw_matched=panel.flow_days, days=len(dates)),
                  first_dip=dict(status="BLOCKED" if errors or gaps else "COMPLETE", errors=errors, gaps=gaps,
                                 name_history="UNKNOWN", universe="archived OHLC, no current name screen"),
                  books=results)
    path = folder / "replay.json"
    task.save(path, report)
    return sha256(path.read_bytes()).hexdigest()
