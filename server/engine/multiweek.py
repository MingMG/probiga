"""Multi-week cross-sections. No order outcomes, announcement titles or future constituents."""
from __future__ import annotations

from hashlib import sha256

import numpy as np
import pandas as pd

from server.engine.universe_selection import sections

FAMILIES = ("EASE", "SHIELD", "COSTBASE", "TWIN")
NAMES = (*FAMILIES, "BLIND", "MIX")
METHODS = ("FORTNIGHT", "MONTH", "CEILING", "FOLLOW", "FLEX", "DUSK")
HOLD = 24


def normalized(r):
    centered = r - r.mean(axis=0)
    norm = np.sqrt((centered**2).sum(axis=0))
    return centered / np.where(norm > 1e-10, norm, np.nan)


def leaders(x, i, use, industry, day):
    # All sixty observations end at the signal close. No backward adjustment across a reset.
    s = slice(i-59, i+1)
    c, prev, vol, high, low = (x[k][s] for k in ("close", "pre_close", "volume", "high", "low"))
    valid = (use & (c[-1] <= 47) & ~x["ex_day"][s].any(axis=0)
             & ((prev > 0) & (low > 0) & (low <= c) & (c <= high) & (vol > 0)
                & (x["suspended"][s] == 0) & (np.abs(x["close"][i-60:i]-prev) <= .005)).all(axis=0))
    ids = np.flatnonzero(valid)
    if not len(ids):
        return {}, 0
    c, prev, vol, high, low = (a[:, ids] for a in (c, prev, vol, high, low))
    r = c/prev-1
    swing = (high-low)/prev
    month = c[-1]/c[-21]-1
    last = c[-1]/c[-6]-1
    market = np.median(r, axis=1)
    curve = np.r_[1., np.cumprod(1+market[-20:])]
    draw = float(1-curve[-1]/curve.max())
    typical = swing[-20:].mean(axis=0)
    down = np.minimum(r[-20:], 0)
    downside = np.sqrt((down**2).mean(axis=0))
    frame = pd.DataFrame(dict(sector=industry[ids], month=month, loss=downside))
    group = frame.groupby("sector")
    neutral = (group.month.transform("size").to_numpy() >= 8) & (np.abs(group.month.transform("median").to_numpy()) <= .06)

    def ratio(period):
        amount, change = vol[period], r[period]
        red, green = change < 0, change > 0
        with np.errstate(divide="ignore", invalid="ignore"):
            score = (amount*red).sum(axis=0)*green.sum(axis=0)/((amount*green).sum(axis=0)*red.sum(axis=0))
        return np.where((red.sum(axis=0) >= 3) & (green.sum(axis=0) >= 3), score, np.nan)

    recent, history = ratio(slice(-10, None)), ratio(slice(-60, -10))
    quiet = (neutral & (recent < history) & (recent < 1) & (downside <= group.loss.transform("median").to_numpy())
             & (swing[-10:].mean(axis=0) < swing[:-10].mean(axis=0)) & (month >= -.06))
    # Exclude both tails of each security's relative returns from the resilience score.
    edge = r-market[:, None]
    trimmed = np.sort(edge, axis=0)[3:-3]
    weak, strong = market < 0, market > 0
    outperform = (edge > 0).mean(axis=0)
    resilient = ((weak.sum() >= 10) & (strong.sum() >= 10) & (edge[weak].sum(axis=0) > 0)
                 & (r[strong].sum(axis=0) >= .8*market[strong].sum()) & (trimmed.mean(axis=0) > 0)
                 & (month > 0) & (month <= .18) & (last <= .05))
    prices = c*vol
    recent_cost = prices[-20:].sum(axis=0)/vol[-20:].sum(axis=0)
    old_cost = prices[:-20].sum(axis=0)/vol[:-20].sum(axis=0)
    shift = recent_cost/old_cost-1
    below = (vol*(c <= c[-1])).sum(axis=0)/vol.sum(axis=0)
    shelf = ((shift >= .03) & (shift <= .15) & (below >= .80)
             & (c[-1] >= recent_cost) & (c[-1] <= 1.05*recent_cost) & (np.abs(last) <= .04))

    # The closest peer is determined without the five sessions used to measure divergence.
    history_r = normalized(r[:-5])
    twin = np.full(len(ids), -1, dtype=int)
    fit = np.full(len(ids), -1.)
    for members in group.indices.values():
        if len(members) < 3:
            continue
        block = history_r[:, members]
        corr = np.nan_to_num(block.T @ block, nan=-1.)
        np.fill_diagonal(corr, -1.)
        peers = corr.argmax(axis=1)
        twin[members], fit[members] = members[peers], corr[np.arange(len(members)), peers]
    gap = last[twin]-last
    lag = (fit >= .60) & (last[twin] >= .05) & (last >= -.02) & (last <= .03) & (gap >= .05)
    scores = {"EASE": (quiet, history-recent), "SHIELD": (resilient, outperform),
              "COSTBASE": (shelf, below-shift), "TWIN": (lag, fit*gap)}
    chosen = {}
    for name, (mask, score) in scores.items():
        pool = np.flatnonzero(mask & np.isfinite(score))
        if len(pool):
            k = pool[score[pool].argmax()]
            chosen[name] = (int(ids[k]), len(pool), float(score[k]), float(typical[k]), draw,
                            int(ids[twin[k]]) if name == "TWIN" else None)
    k = int.from_bytes(sha256(day.encode()).digest()[:8], "big") % len(ids)
    chosen["BLIND"] = (int(ids[k]), len(ids), 0., float(typical[k]), draw, None)
    return chosen, len(ids)


def rank_weeks(panel, year):
    days, codes, x, _ = panel
    plans = {name: [] for name in NAMES}
    raw, coverage = [], []
    for n, (i, use, industry, detail) in enumerate(sections(panel, year, 60)):
        day = days[i+1]
        chosen, count = leaders(x, i, use, industry, day)
        detail["continuous60"] = count
        for name in FAMILIES:
            detail[name] = chosen[name][1] if name in chosen else 0
        coverage.append(detail)
        rotation = FAMILIES[(n//4) % len(FAMILIES)]
        for name, (j, size, score, swing, draw, twin) in chosen.items():
            risk = min(5000, int(1.8/max(swing, .01))*100)
            if draw >= .05:
                risk = risk//200*100
            pick = dict(code=str(codes[j]), index=i+1, family=name, date=day, signal_date=days[i],
                        reference=float(x["close"][i, j]), swing=swing, score=score, market_draw=draw,
                        industry=industry[j], published=detail["industry_date"], risk=risk,
                        peer=None if twin is None else str(codes[twin]))
            raw.append(pick)
            if (i+HOLD >= len(days) or day[:4] != days[i+HOLD][:4]
                    or (day[5:7] <= "06") != (days[i+HOLD][5:7] <= "06")):
                continue
            for group in ((name, "MIX") if name == rotation else (name,)):
                active = [a for a in plans[group] if i+1-a["index"] < HOLD]
                if active and (len(active) >= 6 or i+1-active[-1]["index"] < 4):
                    continue
                if any(a["code"] == pick["code"] or a["industry"] == industry[j] for a in active):
                    continue
                if active:
                    cols = [j]+[codes.index(a["code"]) for a in active]
                    s = slice(i-19, i+1)
                    with np.errstate(divide="ignore", invalid="ignore"):
                        z = normalized(x["close"][s, cols]/x["pre_close"][s, cols]-1)
                    rho = z[:, 0] @ z[:, 1:]
                    if not np.all(np.isfinite(rho) & (rho < .75)) or x["ex_day"][s, cols].any():
                        continue
                plans[group].append(pick)
    return dict(plans=plans, coverage=coverage, leaders=raw)
