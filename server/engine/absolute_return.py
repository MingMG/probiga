"""Market-wide opportunities. Compute the clock before looking at any individual order."""
from __future__ import annotations

import numpy as np

from server.common.research_execution_math import can_buy
from server.engine.universe_selection import sections
from server.engine.multiweek import HOLD, normalized

CLOCKS = ("REPAIR", "PANIC", "EXPAND", "RESET")


def market_clock(days, signal, close, eligible):
    ids = np.flatnonzero(eligible)
    if not len(ids):
        return (), {}
    today = close[signal, ids]
    up = float((today > close[signal-1, ids]).mean())
    five = float((today > close[signal-5, ids]).mean())
    weak = float((today < close[signal-5, ids]).mean())
    red = float((today < close[signal-1, ids]).mean())
    # Determine the month of the NEXT scheduled session, never the next quote.
    reset = days[signal+1][:7] != days[signal-2][:7]
    flags = (weak > .65 and up >= .55, red >= .85, five >= .65 and up >= .65, reset)
    return tuple(k for k, flag in zip(CLOCKS, flags) if flag), dict(
        advancing=up, falling=red, advancing5=five, falling5=weak, count=len(ids))


def clock_pool(codes, x):
    """A price-only cohort for cross-period measurement, also available without name histories."""
    c, prev, amount = (x[k] for k in ("close", "pre_close", "amount"))
    good = (c > 0) & (prev > 0) & (amount > 0) & (x["volume"] > 0) & (x["suspended"] == 0)
    good[1:] &= np.abs(c[:-1]-prev[1:]) <= .005
    available = np.array([can_buy(k) and not k.startswith("689") for k in codes])
    for i in range(20, len(c)-1):
        period = slice(i-19, i+1)
        yield i, (available & good[period].all(axis=0) & (c[i] >= 3) & (c[i] <= 47)
                  & (amount[period].mean(axis=0) >= 2e8))


NAMES = (*CLOCKS, "FIXED")
SEATS = 6


def rank_absolute(panel, year):
    """At most one basket per locked period, led by turnover per unit of price range."""
    days, codes, x, _ = panel
    plans = {k: [] for k in NAMES}
    coverage = []
    c = x["close"]
    pools = dict(clock_pool(codes, x))
    for s, use, industry, detail in sections(panel, year, 20):
        i = s+1
        events, counts = market_clock(days, s, c, pools[s])
        detail.update(clocks=events, participation=counts)
        coverage.append(detail)
        if i+HOLD > len(days) or days[i][:4] != days[i+HOLD-1][:4] or (
                (days[i][5:7] <= "06") != (days[i+HOLD-1][5:7] <= "06")):
            continue
        due = [name for name in (*events, "FIXED")
               if not plans[name] or i-plans[name][-1]["index"] >= HOLD]
        if not due:
            continue
        ids = np.flatnonzero(use & pools[s])
        if not len(ids):
            continue
        period = slice(i-20, i)
        prev = x["pre_close"][period, ids]
        swing = (x["high"][period, ids]-x["low"][period, ids])/prev
        z = normalized(c[period, ids]/prev-1)
        score = np.median(x["amount"][period, ids]/np.maximum(.005, swing), axis=0)
        ranked = np.argsort(-score, kind="stable")
        for name in due:
            # The control basket buys the same liquidity ranking at fixed intervals.
            chosen, seen = [], set()
            for j in ranked:
                k = int(ids[j])
                sector = industry[k]
                if sector in seen or not np.isfinite(z[:, j]).all():
                    continue
                if chosen and np.any(z[:, j] @ z[:, chosen] >= .65):
                    continue
                typical = float(swing[:, j].mean())
                budget = min(5000, int(1.5/max(.01, typical))*100)
                if counts["falling"] >= .85:
                    budget = budget//200*100
                plans[name].append(dict(
                    family=name, code=str(codes[k]), date=days[i], index=i, signal_date=days[s],
                    industry=sector, published=detail["industry_date"], score=float(score[j]),
                    reference=float(c[s, k]), swing=typical, risk=budget))
                chosen.append(j)
                seen.add(sector)
                if len(chosen) == SEATS:
                    break
    return dict(plans=plans, coverage=coverage)
