"""Three distinct cash-equity hypotheses. All ranking uses the preceding close or earlier."""
from __future__ import annotations

from collections import Counter
from datetime import date

import numpy as np

from server.engine.universe_selection import sections

NAMES = ("PANIC", "GAPS", "CASH")
METHODS = ("WAIT", "QUICK", "HARVEST", "ABSORB", "BUDGET")
HOLD = 10


def signals(x, i, use, detail, cash, clean):
    c, op, prev, amt = (x[k] for k in ("close", "open", "pre_close", "amount"))
    look = slice(i-9, i+1)
    with np.errstate(divide="ignore", invalid="ignore"):
        ret = c[i]/prev[i]-1
        ranges = (x["high"][i-19:i+1]-x["low"][i-19:i+1])/c[i-19:i+1]
        swing = ranges.mean(axis=0)
        depth = amt[i]/amt[i-20:i].mean(axis=0)
        gaps = op[look]/prev[look]-1
        gap_sum = gaps.sum(axis=0)
        day_sum = (c[look]/op[look]-1).sum(axis=0)
        ten = c[i]/c[i-10]-1
        prior = c[i-1]
        distribution = cash/prior
    breadth = float((ret[use] < 0).mean()) if use.any() else 0.
    detail["down_fraction"] = breadth
    panic = (use & (detail["market"] <= -.012) & (breadth >= .7) & (ret <= -.04)
             & (ret >= -.095) & (c[i] > x["low"][i]) & (depth >= 1.2))
    discount = (use & ((gaps < 0).sum(axis=0) >= 6) & (gap_sum <= -.05)
                & (day_sum >= .05) & (np.abs(ten) <= .05) & (depth <= 2))
    # The exceptional session is the ex-date itself. Require a matching cash-only
    # reference reset. No incoming dividend, adjusted series or later adjustment.
    payout = (clean & (distribution >= .01) & (np.abs(prior-prev[i]-cash) <= .00501)
              & x["ex_day"][i] & (np.abs(ret) <= .04))
    return {"PANIC": (panic, -ret/np.maximum(.01, swing)),
            "GAPS": (discount, np.minimum(day_sum, -gap_sum)),
            "CASH": (payout, distribution)}, swing


def rank_dislocations(panel, year, actions):
    days, codes, x, _ = panel
    positions = {c: j for j, c in enumerate(codes)}
    payouts = {}
    known = [r for r in actions if r[0] in positions and r[2] and date.fromisoformat(r[2]) < date.fromisoformat(r[1])]
    counts = Counter((r[0], r[1]) for r in known)
    for code, ex, public, _, amount, bonus, split in known:
        if counts[code, ex] == 1 and amount and amount > 0 and np.isfinite(amount) and not bonus and not split:
            payouts.setdefault(ex, {})[positions[code]] = amount/10
    plans = {name: [] for name in (*NAMES, "MIX")}
    leaders, coverage = [], []

    def reserve(group, pick):
        active = [p for p in plans[group] if pick["index"]-p["index"] < HOLD]
        if active and (pick["index"]-active[-1]["index"] < 3 or len(active) >= 4):
            return False
        if any(p["industry"] == pick["industry"] or p["code"] == pick["code"] for p in active):
            return False
        plans[group].append(pick)
        return True

    for i, use, industries, detail in sections(panel, year, 20, cash_reset=True):
        cash = np.zeros(len(codes))
        for j, value in payouts.get(days[i], {}).items():
            cash[j] = value
        normal = use & ~x["ex_day"][i] & (np.abs(x["close"][i-1]-x["pre_close"][i]) <= .005)
        candidates, swing = signals(x, i, normal, detail, cash, use)
        day = days[i+1]
        for name in NAMES:
            mask, score = candidates[name]
            ids = np.flatnonzero(mask & np.isfinite(score))
            detail[name] = len(ids)
            if not len(ids):
                continue
            j = int(ids[np.argmax(score[ids])])
            risk = min(5000, int(1.5/max(.01, swing[j]))*100)
            pick = dict(code=str(codes[j]), family=name, index=i+1, date=day, signal_date=days[i],
                        industry=industries[j], published=detail["industry_date"], risk=risk,
                        reference=float(x["close"][i, j]), swing=float(swing[j]), score=float(score[j]))
            leaders.append(pick)
            if (i+HOLD >= len(days) or day[:4] != days[i+HOLD][:4]
                    or (day[5:7] <= "06") != (days[i+HOLD][5:7] <= "06")):
                continue
            if reserve(name, pick):
                reserve("MIX", pick)
        coverage.append(detail)
    return dict(plans=plans, leaders=leaders, coverage=coverage)
