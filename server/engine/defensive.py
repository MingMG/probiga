"""Pre-close countercyclical cross-sections. Only past returns enter either cash rule."""
from __future__ import annotations

from hashlib import sha256

import numpy as np
import pandas as pd

from server.common.research_execution_math import can_buy
from server.engine.medium_horizon import HOLD
from server.engine.multiweek import normalized
from server.engine.universe_selection import sections

RANKS = ("TAIL", "BID", "RESIDUAL", "BLEND", "FIXED", "BLIND")
NAMES = (*RANKS, "SHOCK", "HURDLE")


def anchors(days, year, phase=0):
    for half in (False, True):
        dates = [i for i, d in enumerate(days) if d.startswith(year) and (d[5:7] > "06") == half]
        for j in range(phase, len(dates)-HOLD+1, HOLD):
            yield dates[j]-1


def response(panel, s, relative=False):
    days, codes, x, _ = panel
    if s < 59:
        raise ValueError("sixty pre-signal bars required")
    block = slice(s-59, s+1)
    c, op, prev, amt = (x[k][block] for k in ("close", "open", "pre_close", "amount"))
    allowed = np.array([can_buy(code) and not code.startswith("689") for code in codes])
    valid = ((c > 0) & (prev > 0) & (op > 0) & (amt > 0) & (x["volume"][block] > 0)
             & (x["suspended"][block] == 0) & ~x["ex_day"][block]).all(axis=0)
    valid &= (np.abs(c[:-1]-prev[1:]) <= .005).all(axis=0) & allowed & (c[-1] >= 3) & (c[-1] <= 47)
    if s >= 60:
        valid &= np.abs(x["close"][s-60]-prev[0]) <= .005
    turnover = amt[-20:].mean(axis=0)
    limit = np.percentile(turnover[valid], 75) if relative and valid.any() else 2e8
    ids = np.flatnonzero(valid & (turnover >= limit))
    if not len(ids):
        return pd.DataFrame(columns=RANKS, dtype=float), dict(population=0, shock=True, hurdle=False)
    c, op, prev, amt = (a[:, ids] for a in (c, op, prev, amt))
    r = c/prev-1
    m = np.median(r, axis=1)
    five = c[-1]/c[-6]-1
    weeks = [float(np.median(c[j+10]/c[j]-1)) for j in (-31, -21, -11)]
    detail = dict(population=len(ids), five=float(np.median(five)), falling=float((five < 0).mean()),
                  windows=weeks, hurdle=sum(v > .015 for v in weeks) >= 2)
    detail["shock"] = detail["five"] < -.02 and detail["falling"] >= 2/3
    center = m-m.mean()
    ss = center @ center
    beta = (center @ r)/ss if ss > 1e-12 else np.full(len(ids), np.nan)
    residual = (r-m[:, None]*beta).std(axis=0)
    down = r[m < 0].mean(axis=0) if (m < 0).any() else np.full(len(ids), np.nan)
    stable = (pd.Series(-residual).rank(pct=True)+pd.Series(down).rank(pct=True))/2
    tail = []
    for start in (0, 30):
        dates = start + np.argsort(m[start:start+30], kind="stable")[:6]
        tail.append(r[dates].mean(axis=0) if m[dates[-1]] < 0 else np.full(len(ids), np.nan))
    cumulative = np.vstack((np.zeros(len(ids)), amt.cumsum(axis=0)))
    prior = (cumulative[20:60]-cumulative[:40])/20
    excess = (amt[20:] > prior) & (m[20:, None] < 0)
    intraday = c[20:]/op[20:]-1
    bid = []
    for part in (slice(0, 20), slice(20, 40)):
        mask = excess[part]
        n = mask.sum(axis=0)
        total = (mask*intraday[part]).sum(axis=0)
        largest = np.where(mask, intraday[part], -np.inf).max(axis=0)
        bid.append(np.where(n >= 3, (total-largest)/np.maximum(1, n-1), np.nan))
    random = [int.from_bytes(sha256((days[s]+"/"+codes[j]).encode()).digest()[:6], "big") for j in ids]
    scores = pd.DataFrame(dict(TAIL=np.minimum(*tail), BID=np.minimum(*bid),
                               RESIDUAL=stable.to_numpy(), FIXED=-beta, BLIND=random), index=ids)
    return scores, detail


def ranked(scores):
    table = scores.copy()
    table["BLEND"] = table[["TAIL", "BID", "RESIDUAL"]].rank(pct=True).mean(axis=1, skipna=False)
    for name in ("TAIL", "BID"):
        table[name] = table[name].where(table[name] > 0)
    return {name: table[name].nlargest(int(table[name].count())//5).dropna() for name in RANKS}


def basket(panel, s, leaders, industries):
    x = panel[2]
    interval = slice(s-19, s+1)
    ids = leaders.index.to_numpy(dtype=int)
    prev = x["pre_close"][interval, ids]
    z = normalized(x["close"][interval, ids]/prev-1)
    chosen, seen = [], set()
    for j, k in enumerate(ids):
        if industries[k] in seen or not np.isfinite(z[:, j]).all():
            continue
        if chosen and np.any(z[:, j] @ z[:, chosen] >= .65):
            continue
        seen.add(industries[k])
        chosen.append(j)
        if len(chosen) == 4:
            break
    return ids[chosen]


def rank_defensive(panel, year):
    days, codes, x, _ = panel
    due = set(anchors(days, year))
    plans, coverage = {k: [] for k in NAMES}, []
    for s, use, industry, info in sections(panel, year, 60):
        if s not in due:
            continue
        pool, state = response(panel, s)
        info.update(state)
        pool = pool.loc[use[pool.index.to_numpy(dtype=int)]]
        info["qualified"] = len(pool)
        for name, leaders in ranked(pool).items():
            info[name] = len(leaders)
            for k in basket(panel, s, leaders, industry):
                b = slice(s-19, s+1)
                swing = float(((x["high"][b, k]-x["low"][b, k])/x["pre_close"][b, k]).mean())
                amount = min(7500, int(2/max(.01, swing))*100)
                if state["shock"]:
                    amount = amount//200*100
                pick = dict(code=str(codes[k]), index=s+1, date=days[s+1], signal_date=days[s], family=name,
                            industry=industry[k], published=info["industry_date"], score=float(leaders[k]),
                            reference=float(x["close"][s, k]), floor=float(x["low"][s-4:s+1, k].min()),
                            swing=swing, risk=amount)
                plans[name].append(pick)
                if name == "BLEND":
                    if not state["shock"]:
                        plans["SHOCK"].append(dict(pick, family="SHOCK"))
                    if state["hurdle"]:
                        plans["HURDLE"].append(dict(pick, family="HURDLE"))
        coverage.append(info)
    return dict(plans=plans, coverage=coverage)
