"""Frozen research hypotheses. No account access or promotion."""
from __future__ import annotations

import numpy as np

_TREND = dict(stop=.07, take=None, arm=.08, trail=.06, floor=.02, days=20, gap=.03)
IDEAS = {
    "G_TREND": dict(**_TREND, weight=.95),
    "JOINT": dict(**_TREND, weight=.35, risk=.01),
    "C_PULLBACK": dict(stop=.05, take=None, arm=.08, trail=.04, days=12, weight=.35, risk=.01, gap=.02),
    "C_REPAIR": dict(stop=.04, take=None, arm=.07, trail=.03, days=8, weight=.35, risk=.01, gap=.02),
}


def policies():
    from server.engine.paper_research import PAPER_POLICIES
    from server.engine.registry_research import REGISTRY_POLICIES
    merged = {**IDEAS, **PAPER_POLICIES, **REGISTRY_POLICIES}
    if len(merged) != len(IDEAS) + len(PAPER_POLICIES) + len(REGISTRY_POLICIES):
        raise ValueError("duplicate research strategy")
    for rule in merged.values():
        if not (0 < rule["weight"] <= 1 and 0 < rule["stop"] < 1 and 0 < rule["days"] <= 60):
            raise ValueError("invalid execution policy")
    return merged


def budget_fraction(policy, equity, peak):
    size = policy["weight"]
    if policy.get("risk"):
        if equity <= .90 * peak:
            return 0.
        size = min(size, policy["risk"] / policy["stop"])
        if equity <= .95 * peak:
            size *= .5
    return size


def choose(daily, days, start, last_signal, *, opening_filter):
    """For daily diagnostics use no entry-session observations for ranking, size or limits."""
    data = daily.data
    stocks = list(daily.codes)
    op, c, h, l, pre, amount, valid = (data[k] for k in
        ("open","close","high","low","pre_close","amount","regular_history"))
    adv = ((c > pre) & valid).sum(axis=1)
    moves = ((c != pre) & valid).sum(axis=1)
    breadth = np.divide(adv, moves, out=np.full(len(days), np.nan), where=moves > 0)
    tr = np.maximum(h-l, np.maximum(abs(h-pre), abs(l-pre)))
    picks, counts = [], []
    for i in range(59, len(days)-1):
        day, entry = days[i], days[i+1]
        if entry < start or day > last_signal:
            continue
        eligible = data["price_history"][i-59:i+1].all(axis=0) & valid[i]
        # Do not rank a stock on an unadjusted discontinuity.
        eligible &= (abs(c[i-59:i] - pre[i-58:i+1]) <= .005).all(axis=0)
        row = dict(date=entry, signal_date=day)
        with np.errstate(divide="ignore", invalid="ignore"):
            price = c[i]
            ma20, ma60 = c[i-19:i+1].mean(axis=0), c[i-59:i+1].mean(axis=0)
            amt = amount[i-19:i+1].mean(axis=0)
            volatility = tr[i-19:i+1].mean(axis=0) / price
            pct, yesterday = price / pre[i] - 1, c[i-1] / pre[i-1] - 1
            mom, multiple = price / c[i-20] - 1, amount[i] / amt
            base = eligible & (price >= 3) & (amt >= 1e8) & (volatility > 0)
            wide = breadth[i-4:i+1].mean() >= .45
            trend = (base & wide & (breadth[i] >= .35) & (price > ma20) & (ma20 > ma60)
                     & (volatility <= .045) & (price >= .99 * c[i-19:i].max(axis=0))
                     & (pct >= .01-1e-10) & (pct <= .05+1e-10) & (multiple >= 1.2) & (multiple <= 3))
            dip = (base & wide & (ma20 > ma60) & (price >= .99*ma20) & (price <= 1.02*ma20)
                   & (mom >= .05) & (mom <= .25) & (price < c[i-3]) & (multiple <= .85)
                   & (price >= (h[i]+l[i])*.5))
            turn = (base & (breadth[i-1] <= .30) & (breadth[i] >= .60) & (price > ma20)
                    & (mom > 0) & (pct >= 0) & (pct <= .04+1e-10) & (yesterday > -.03))
            ranks = {"G_TREND": (trend, (price/c[i-59]-1)/volatility),
                     "C_PULLBACK": (dip, mom/volatility),
                     "C_REPAIR": (turn, (mom + yesterday)/volatility)}
        ranks["JOINT"] = ranks["G_TREND"]
        for name, (mask, score) in ranks.items():
            policy = IDEAS[name]
            ok = eligible.copy()
            if not np.isfinite(breadth[i-(1 if name == "C_REPAIR" else 4):i+1]).all():
                ok[:] = False
            if opening_filter:
                ok &= (op[i+1] > 0) & ~data["excluded"][i+1] & (abs(pre[i+1]-price) <= .005)
            row[name] = int(ok.sum())
            ranked = np.flatnonzero(mask & np.isfinite(score))
            for j in ranked[np.argsort(-score[ranked], kind="stable")[:2 if opening_filter else 1]]:
                if not ok[j]:
                    continue
                if opening_filter and not .98*price[j] <= op[i+1,j] <= (1+policy["gap"])*price[j]:
                    continue
                picks.append(dict(date=entry, signal_date=day, code=stocks[j], weapon=name, industry="",
                                  score=float(score[j]), reference=float(price[j])))
                break
        counts.append(row)
    return picks, counts
