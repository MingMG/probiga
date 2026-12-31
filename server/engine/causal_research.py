"""Point-in-time W1..W4 research signals. D closes and next-session auction only."""
from __future__ import annotations

from bisect import bisect_left

import numpy as np
import pandas as pd

from server.common.research_execution_math import can_buy
from server.engine.causal_replay import daily_limits


# Post-event matching evidence only. Never feed announcements or resumption
# dates into the stock selector. Intervals end at the resumption auction.
HALTS = {
    "300159": [("2025-03-19", "2025-03-20", "2025-03-19/1222835433"),
               ("2026-06-18", "2026-06-22", "2026-06-18/1225376763")],
    "300214": [("2026-06-29", "2026-07-13", "2026-07-11/1225419844")],
    "002828": [("2026-07-27", "2026-08-03", "2026-08-01/1225452321")],
    "002721": [("2025-06-13", "2025-06-16", "2025-06-13/1223860917")],
    "603213": [("2025-08-20", "2025-09-03", "2025-09-03/1224635549")],
    "603007": [("2026-04-20", "2026-04-21", "2026-04-18/1225117429")],
    "300087": [("2026-01-06", "2026-01-09", "2026-01-09/1224926091")],
    "000973": [("2024-11-01", "2024-11-15", "2024-11-15/1221727075")],
    "300137": [("2024-11-11", "2024-11-12", "2024-11-11/1221663468")],
}


# The daily archive can carry a later short name. These are verified exchange
# status intervals [first effective session, first ordinary session) from the
# issuers' implementation notices. Do not treat their later ingestion as a
# historical alert. This mask can only remove eligibility, never restore it.
_RISK_WARNINGS = (
    ("002721", "2024-06-12", "2025-06-16"),  # 2024-049 CNINFO 1223860917
    ("000595", "2025-04-29", "2026-07-02"),  # AN202504261662472495 AN202606301826606293
    ("000697", "2025-04-21", "2026-05-06"),  # AN202504171658006166 AN202604291821772664
    ("000972", "2025-04-01", "2026-06-29"),  # AN202503281648749874 AN202606251823862819
    ("000972", "2026-11-04", None),  # AN202611021831333702
    ("002047", "2025-04-28", "2026-05-21"),  # AN202504251661837386 AN202605191822454813
    ("002529", "2025-04-29", "2026-06-15"),  # AN202504271663309618 AN202606111823465521
    ("002693", "2025-04-30", "2026-05-25"),  # AN202504291664132943 AN202605211822654760
    ("002762", "2025-04-24", "2026-06-22"),  # AN202504221660651115 AN202606171823640716
    ("003032", "2025-04-23", "2026-06-11"),  # AN202504211660111171 AN202606091823399275
    ("300159", "2025-03-20", "2026-06-22"),  # AN202503181644516718 AN202606171823640031
    ("300311", "2025-06-24", "2026-08-05"),  # AN202506201694517542 AN202608031827594576
    # https://static.cninfo.com.cn/finalpage/2024-07-05/1220539838.PDF#page=2
    # https://static.cninfo.com.cn/finalpage/2026-01-13/1224930762.PDF#page=1
    ("300376", "2024-07-09", "2026-01-14"),
    ("300561", "2025-04-24", "2026-05-28"),  # AN202504221660671731 AN202605261822889429
    ("600358", "2025-03-18", "2026-04-20"),  # AN202503141644381420 AN202604161821267703
    ("600360", "2024-05-06", "2026-05-20"),  # AN202404291631677231 AN202605181822397818
    ("600777", "2024-04-30", "2026-06-23"),  # AN202404261631446381 AN202606181823669166
    ("603007", "2021-05-06", "2026-04-21"),  # CNINFO 1211419047, 1225117429
    ("603268", "2025-04-29", "2026-04-20"),  # AN202504271663302795 AN202604161821271408
    ("603389", "2025-05-06", "2026-07-01"),  # AN202504291664669171 AN202606291826548626
)


def exclude_risk_warnings(excluded, days, codes):
    for code, first, normal in _RISK_WARNINGS:
        if code in codes:
            stop = bisect_left(days, normal) if normal else len(days)
            excluded[bisect_left(days, first):stop, codes[code]] = True


def _asof_events(events, sessions, codes):
    """Apply the newest effective record already available before each decision."""
    events = events.sort_values(["available", "effective"])
    if events.duplicated(["stock_code", "effective", "available"]).any():
        events = events.drop_duplicates()
        if events.duplicated(["stock_code", "effective", "available"]).any():
            raise ValueError("conflicting as-of reference facts")
    cutoffs = np.array([day + " 09:26:00" for day in sessions])
    updates = {}
    for code, effective, available, value in events.itertuples(index=False, name=None):
        i = int(cutoffs.searchsorted(max(str(available), str(effective)), side="right"))
        if i < len(sessions) and code in codes:
            updates.setdefault(i, []).append((codes[code], str(effective), value))
    return updates


def _apply(updates, day, state, last):
    for j, stamp, value in updates.get(day, ()):
        if stamp >= last[j]:
            state[j], last[j] = value, stamp


def _leaders(mask, score):
    eligible = np.flatnonzero(mask & np.isfinite(score))
    return eligible[np.argsort(-score[eligible], kind="stable")[:2]]


class Daily:
    """Use the same dated reference prices for marking holdings and simulating orders."""
    def __init__(self, frame, dates, codes):
        self.dates = {d: i for i, d in enumerate(dates)}
        self.codes = codes
        self.data = frame
        self.open_time = "09:30" if "auction_open" in frame else "09:26"
        self.actions = {}
        self.open_industries = {}
        self.industry_publications = ()

    def get(self, key, default=None):
        code, day = key
        i, j = self.dates[day], self.codes[code]
        data = self.data
        exists = data["exists"][i, j]
        # QMT may publish a zero-volume, zero-turnover price during a halt.
        # Only a matching issuer notice can establish the halt.
        if not exists or ("volume" in data and data["volume"][i, j] == 0 and data["amount"][i, j] == 0):
            for first, resume, notice in HALTS.get(code, ()):
                if first <= day < resume:
                    return dict(suspended=True, excluded=True,
                                notice=f"https://static.cninfo.com.cn/finalpage/{notice}.PDF")
        if not exists:
            return default
        result = {k: float(data[k][i, j]) for k in ("open", "pre_close", "close", "high", "low",
                                                      "amount", "volume") if k in data}
        result["suspended"] = bool(data["suspended"][i, j])
        result["excluded"] = bool(data["excluded"][i, j])
        result["unknown_name"] = bool(data["unknown_name"][i, j])
        if "auction_open" in data:
            result["auction_open"] = float(data["auction_open"][i, j])
        if key in self.actions:
            result["dividend"] = self.actions[key]
        excluded = bool(data["excluded"][i, j])
        # SSE/SZSE 2026 trading rules, effective 6 July. Regular main-board
        # stocks and risk-warning stocks now have the same 10% band. For an
        # existing position, an absent name alone need not prevent an exit.
        # Never use this rule to qualify a new entry or infer a stock name.
        if (excluded and data["unknown_name"][i, j] and day >= "2026-07-06"
                and code.startswith(("00","60","30")) and i >= 6
                and data["regular_history"][i-6:i, j].all()
                and abs(result["pre_close"] - data["close"][i-1, j]) < .005):
            excluded = False
            result["limit_basis"] = ("SZSE_20260706_CHINEXT_CONTINUOUS" if code.startswith("30")
                                     else "SSE_SZSE_20260706_MAIN_CONTINUOUS")
        if (code == "300137" and day >= "2024-11-12" and day <= "2024-12-31"
                and excluded and not data["unknown_name"][i,j]):
            # CNINFO 2024-081, ST implementation on resumption. Exit only.
            excluded = False
            result["limit_basis"] = "SZSE_CHINEXT_ST_CNINFO_1221663468"
        result.update(daily_limits(code, "ST" if excluded else "", day, result["pre_close"]))
        return result

    __getitem__ = get


def build_signals(frame, sessions, sectors, shares, start, last_signal):
    """No current snapshot or future membership. OHLC represents public exchange history.

    Historical bars model event time, not our archive's ingestion time. Non-price
    data is gated on actual receipt. Do not label this a live recommendation log.
    """
    days = list(sessions)
    stocks = sorted(frame.stock_code.unique())
    codes = {symbol: j for j, symbol in enumerate(stocks)}
    d = pd.Categorical(frame.trade_date, categories=days).codes
    s = pd.Categorical(frame.stock_code, categories=stocks).codes
    shape = len(days), len(stocks)
    if d.min() < 0 or frame.duplicated(["stock_code", "trade_date"]).any():
        raise ValueError("off-calendar or duplicate daily evidence")
    data = {}
    for col in ("open", "close", "high", "low", "pre_close", "amount", "flow", "available"):
        data[col] = np.full(shape, np.nan)
        data[col][d, s] = frame[col].to_numpy(dtype=float)
    if "volume" in frame:
        data["volume"] = np.full(shape, np.nan)
        data["volume"][d, s] = frame.volume.to_numpy(dtype=float)
    if "auction_open" in frame:
        data["auction_open"] = np.full(shape, np.nan)
        data["auction_open"][d, s] = frame.auction_open.to_numpy(dtype=float)
    for col in ("exists", "excluded", "suspended"):
        data[col] = np.zeros(shape, dtype=bool)
        data[col][d, s] = True if col == "exists" else frame[col].to_numpy(dtype=bool)
    exclude_risk_warnings(data["excluded"], days, codes)
    data["unknown_name"] = np.zeros(shape, dtype=bool)
    if "unknown_name" in frame:
        data["unknown_name"][d, s] = frame.unknown_name.to_numpy(dtype=bool)
    daily = Daily(data, days, codes)
    industry_events = _asof_events(sectors, days, codes)
    share_events = _asof_events(shares, days, codes)
    industry = np.full(len(stocks), "", object)
    outstanding = np.full(len(stocks), np.nan)
    last_industry, last_cap = [""] * len(stocks), [""] * len(stocks)
    op, close, hi, lo, pre, amount, flow, available = (data[k] for k in
        ("open", "close", "high", "low", "pre_close", "amount", "flow", "available"))
    ordinary = np.array([c.startswith(("00", "60")) for c in stocks])
    permitted = np.array([can_buy(c) for c in stocks])
    band = np.where(ordinary, .1, .2)
    # An unknown name precludes trading or inferring limits on that date. It does
    # not erase a verified OHLC observation used in a later moving average.
    prices = ((close > 0) & (pre > 0) & (op > 0) & (amount > 0)
              & (hi >= np.maximum(close, op)) & (lo <= np.minimum(close, op)) & (lo > 0)
              & ~data["suspended"])
    valid = ~data["excluded"] & prices
    data["regular_history"] = valid
    data["price_history"] = prices
    # A new listing must have five prior sessions before using normal price limits.
    regular = valid & (valid.cumsum(axis=0) > 5)
    zt = regular & (np.rint(close * 100) == np.floor(pre * (1 + band) * 100 + .5000001))
    dt = regular & (np.rint(close * 100) == np.floor(pre * (1 - band) * 100 + .5000001))
    # Preserve gaps in rolling windows. Never turn unavailable observations into zero flows.
    ret = np.divide(close, pre, out=np.full(shape, np.nan), where=prices) * 100 - 100
    streak = np.zeros(len(stocks), int)
    counts, premiums = [], []
    lock = was_ready = False
    cooldown = prev_high_count = 0
    signals, coverage = [], []
    for j in range(21):
        _apply(industry_events, j, industry, last_industry)
        _apply(share_events, j, outstanding, last_cap)
    for i in range(20, len(days) - 1):
        day, entry = days[i], days[i + 1]
        _apply(industry_events, i+1, industry, last_industry)
        _apply(share_events, i+1, outstanding, last_cap)
        # Use the latest published classification within a prespecified one-week horizon.
        y = (pd.Timestamp(day) - pd.Timedelta(days=7)).date().isoformat()
        sectors_now = np.where(np.asarray(last_industry) >= y, industry, "")
        if entry >= start and day <= last_signal and np.any(sectors_now != ""):
            daily.open_industries[entry] = sectors_now
        c, a, r = close[i], amount[i], ret[i]
        stable = regular[i]
        prev2 = streak == 2
        tradable = zt[i] & ordinary & (hi[i] > lo[i]) & (a >= 1e8)
        leaders = r[(streak >= 2) & stable]
        premiums.append(leaders)
        counts.append((int(prev2.sum()), int((prev2 & tradable).sum())))
        streak = (streak + 1) * tradable
        pool = np.concatenate(premiums[-3:])
        denom, num = np.sum(counts[-5:], axis=0)
        p23 = num/denom if denom else np.nan
        premium = np.median(pool) if pool.size else np.nan
        kill = (pool <= -7).mean() if pool.size else 1.
        height, n_high, down = streak.max(), (streak >= 3).sum(), int(dt[i].sum())
        ready = height >= 4 and denom >= 8 and pool.size >= 6 and p23 >= .28 and premium >= 1 and kill <= .18
        cooldown = max(0, cooldown-1)
        if prev_high_count >= 4 and n_high <= prev_high_count / 2:
            cooldown, lock = 2, False
        elif height <= 2 or p23 < .18 or premium < -1.5 or kill >= .25 or down >= 60:
            lock = False
        elif ready and was_ready and not cooldown:
            lock = True
        was_ready, prev_high_count = ready, n_high
        if i < 60:
            continue
        cutoff = int(entry.replace("-", "") + "092600")
        f = np.where(available[i-5:i+1] < cutoff, flow[i-5:i+1], np.nan)
        with np.errstate(divide="ignore", invalid="ignore"):
            v5 = a / amount[i-5:i].mean(axis=0)
            flow5 = f[1:].sum(axis=0) / amount[i-4:i+1].sum(axis=0)
            ignition = []
            for j in range(i-5, i+1):
                ignition.append((amount[j] >= 2 * np.median(amount[j-10:j], axis=0))
                                & (f[j-i+5] / amount[j] >= .15) & (ret[j] >= 3.5) & (close[j] > op[j]))
            low, high = lo[i-60:i].min(axis=0), hi[i-60:i].max(axis=0)
            pos = (close[i-1] - low) / (high-low)
            bias = close[i-1] / close[i-20:i].mean(axis=0) - 1
            prior10 = close[i-1] / close[i-11] - 1
            ret20 = c / close[i-20] - 1
            opening = data.get("auction_open", op)[i+1]
            gap = opening / pre[i+1] - 1
            flow_pct = f[-1] / a
        if entry < start or day > last_signal:
            continue
        eligible_open = stable & (pre[i+1] > 0) & ~data["excluded"][i+1]
        auction = eligible_open & (opening > 0)
        # A watchlist-only capture cannot describe a market majority.
        broad = 2 * auction.sum() > eligible_open.sum()
        breadth = (opening[auction] > pre[i+1, auction]).mean() if broad else np.nan
        last_zt = r[zt[i-1] & stable]
        yzt = float(last_zt.mean()) if last_zt.size else np.nan
        auction &= permitted
        common = auction & (a >= 2e8)
        tw = .50 <= breadth <= .85 and down < 60
        ma20 = close[i-19:i+1].mean(axis=0)
        inside = (sectors_now != "") & (sectors_now != "其他")
        core = inside & stable & (a >= 2e8) & (ret20 >= .15) & (c > ma20)
        industries, size = np.unique(sectors_now[core], return_counts=True)
        strong = np.isin(sectors_now, industries[size >= 3])
        cap = c * outstanding / 1e8
        w1_known = (np.isfinite(cap) & np.isfinite(f).all(axis=0)
                    & prices[i-60:i+1].all(axis=0))
        w2_known = inside & np.isfinite(flow5) & prices[i-20:i+1].all(axis=0)
        w4 = auction & (streak >= 3) & (a >= 3e8) & (gap >= .005) & (gap <= .065)
        picks = {
            "W1": (common & tw & w1_known & ignition[-1] & ~np.any(ignition[:-1], axis=0)
                   & (cap >= 25) & (cap <= 250) & (pos <= .50) & (abs(bias) <= .06)
                   & (prior10 <= .10) & (hi[i] > lo[i]) & (gap >= -.03) & (gap <= .05), flow_pct),
            "W2": (common & tw & w2_known & strong & (c > ma20) & (r >= 0) & (r <= 6.5)
                   & (flow5 > 0) & (gap >= -.035) & (gap <= .04), flow5),
            "W3": (common & (down <= 15) & (yzt >= 1.5) & zt[i-1] & ~zt[i]
                   & (r >= -5) & (r <= 0) & (v5 <= 1.2) & (c >= close[i-4:i+1].mean(axis=0))
                   & (gap >= -.03) & (gap <= .01), a),
            "W4": (w4, a),
            "W4_LOCK": (w4 & lock & (.45 <= breadth <= .80), a),
        }
        coverage.append(dict(date=entry, signal_date=day, universe=int((stable & permitted).sum()),
                             auction=int(auction.sum()), W1=int((w1_known & auction).sum()),
                             W2=int((w2_known & auction).sum()), industry=int((inside & auction).sum()),
                             W3=int((auction & np.isfinite(v5)).sum()), W4=int(auction.sum()),
                             down=down, red_open=float(breadth) if broad and auction.any() else None))
        for weapon, (mask, score) in picks.items():
            for j in _leaders(mask, score):
                signals.append(dict(date=entry, code=stocks[j], signal_date=day, weapon=weapon,
                                    industry=str(sectors_now[j]), score=float(score[j])))
    return signals, daily, coverage
