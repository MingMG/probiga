"""Lagged financial cross-sections and a pre-trade market breadth rule."""
from __future__ import annotations

import numpy as np
import pandas as pd

from server.engine.absolute_return import SEATS, clock_pool
from server.engine.multiweek import HOLD, normalized
from server.engine.universe_selection import sections

NAMES = ("ROE", "CASHFLOW", "REPRICE", "JOINT", "GATED", "FIXED")
FIELDS = ["roe_wtd", "oper_cf_ps", "net_asset_ps"]


def periods(day):
    y, m = int(day[:4]), int(day[5:7])
    if m < 6:
        return f"{y-2}-09-30", f"{y-2}-06-30"
    if m < 10:
        return f"{y-1}-03-31", f"{y-2}-09-30"
    if m < 12:
        return f"{y-1}-06-30", f"{y-1}-03-31"
    return f"{y-1}-09-30", f"{y-1}-06-30"


def reports(frame):
    data = frame.copy()
    dates = data[["published_at", "notice_date", "source_update_date"]].apply(lambda x: x.str[:10])
    if dates.isna().any().any() or not dates.max(axis=1).equals(data["usable"]):
        raise ValueError("financial availability mismatch")
    for column in dates:
        if (dates[column] < data.report_date).any() or pd.to_datetime(dates[column], errors="coerce").isna().any():
            raise ValueError("invalid financial dates")
    return dict(tuple(data.groupby("report_date")))


def snapshot(book, period, cutoff):
    f = book[period]
    visible = f[f.usable < cutoff]
    last = visible[visible.usable == visible.groupby("stock_code").usable.transform("max")]
    unique = last.drop_duplicates(["stock_code", *FIELDS])
    return unique[~unique.stock_code.duplicated(keep=False)].set_index("stock_code")


def breadth(c, s, pool):
    if not pool.any():
        return dict(open_market=False, population=0)
    now = c[s, pool]
    up = float((now > c[s-20, pool]).mean())
    above = float((now > c[s-19:s+1, pool].mean(axis=0)).mean())
    return dict(open_market=up >= .5 and above >= .5, population=int(pool.sum()), up=up, above=above)


def cross_section(panel, s, use, book):
    days, codes, x, _ = panel
    c, prev = x["close"], x["pre_close"]
    now, old = periods(days[s])
    a = snapshot(book, now, days[s])
    b = snapshot(book, old, days[s-40])
    interval = slice(s-39, s+1)
    good = ((np.abs(c[s-40:s] - prev[interval]) <= .005) & (prev[interval] > 0)
            & (x["volume"][interval] > 0) & (x["suspended"][interval] == 0)
            & ~x["ex_day"][interval].astype(bool)).all(axis=0)
    ids = np.flatnonzero(use & good)
    symbols = np.asarray(codes)[ids]
    curr = a.reindex(symbols)
    past = b.reindex(symbols)
    v = curr[FIELDS].to_numpy(float)
    old_bps = past.net_asset_ps.to_numpy(float)
    with np.errstate(divide="ignore", invalid="ignore"):
        growth = v[:, 2]/old_bps
    valid = (np.isfinite(v).all(axis=1) & (old_bps > 0) & (growth >= .67) & (growth <= 1.5))
    ids = ids[valid]
    relative = c[s, ids]/c[s-40, ids]
    scores = pd.DataFrame(dict(ROE=v[valid, 0], CASHFLOW=v[valid, 1]/v[valid, 2],
                               REPRICE=1-relative/growth[valid], FIXED=1-relative), index=ids)
    scores["JOINT"] = scores[["ROE", "CASHFLOW", "REPRICE"]].rank(pct=True).mean(axis=1)
    scores["release"] = curr.usable.to_numpy()[valid]
    scores["prior"] = past.usable.to_numpy()[valid]
    return scores


def cycles(panel, year, book, stride=HOLD):
    days, codes, x, _ = panel
    pools = dict(clock_pool(codes, x))
    counts = [0, 0]
    for s, use, industry, detail in sections(panel, year, 40):
        i = s+1
        half = int(days[i][5:7] > "06")
        counts[half] += 1
        if ((counts[half]-1) % stride or i+HOLD > len(days) or not days[i+HOLD-1].startswith(year)
                or half != int(days[i+HOLD-1][5:7] > "06")):
            continue
        detail.update(breadth(x["close"], s, pools[s]))
        mask = use & pools[s]
        score = cross_section(panel, s, mask, book)
        detail.update(qualified=len(score), reports=periods(days[s]))
        yield s, mask, industry, detail, score


def rank_quality(panel, year, frame):
    days, codes, x, _ = panel
    plans = {name: [] for name in NAMES}
    coverage = []
    for s, _, industry, detail, score in cycles(panel, year, reports(frame)):
        coverage.append(detail)
        interval = slice(s-19, s+1)
        ids = score.index.to_numpy()
        prev = x["pre_close"][interval, ids]
        z = normalized(x["close"][interval, ids]/prev-1)
        swings = ((x["high"][interval, ids]-x["low"][interval, ids])/prev).mean(axis=0)
        for name in NAMES:
            if name == "GATED":
                continue
            chosen, seen = [], set()
            for j in np.argsort(-score[name].to_numpy(), kind="stable")[:len(ids)//5]:
                k = int(ids[j])
                sector = industry[k]
                if sector in seen or not np.isfinite(z[:, j]).all():
                    continue
                if chosen and np.any(z[:, j] @ z[:, chosen] >= .65):
                    continue
                typical = float(swings[j])
                budget = min(5000, int(1.5/max(.01, typical))*100)
                if not detail["open_market"]:
                    budget = budget//200*100
                pick = dict(family=name, code=str(codes[k]), date=days[s+1], index=s+1, signal_date=days[s],
                            industry=sector, published=detail["industry_date"], score=float(score.at[k, name]),
                            release=score.at[k, "release"], prior=score.at[k, "prior"],
                            reference=float(x["close"][s, k]), swing=typical, risk=budget)
                plans[name].append(pick)
                if name == "JOINT" and detail["open_market"]:
                    plans["GATED"].append(dict(pick, family="GATED"))
                chosen.append(j)
                seen.add(sector)
                if len(chosen) == SEATS:
                    break
    return dict(plans=plans, coverage=coverage)
