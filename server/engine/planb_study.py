"""Paired historical Plan B experiments. Only the independent research queue runs this study."""
from __future__ import annotations

from bisect import bisect_right
from collections import Counter
from itertools import product
from math import isfinite

import numpy as np
import pandas as pd

from server.common.research_execution_math import can_buy
from server.engine import planb_auction, solo_risk_guard as paper, verified_strategy as plan
from server.engine.causal_replay import ACCOUNT, _GRID, cash_dividend, entry_quantity
from server.engine.paper_research import _mainlines, _market
from server.engine.replay_archive import archive_first_minute

# The old, proposed and one-factor variants share one tape, an opening clock and the same cash rules.
TRACKS = {
    "main": ("old", "gemini", "no_ma5", "cap80", "no_cap", "cf5_5", "cf5_3", "no_ratio", "no_floor5",
             "no_positive5", "no_daily_flow", "no_ma20", "no_floor", "no_ceiling", "no_lead"),
    "ice": ("old", "no_ma5", "no_prev", "no_ma20", "no_daily_flow", "no_positive5"),
    "dip": ("old", "no_ma5", "no_volume", "no_loss_floor", "no_limits", "no_premium",
            "no_gap", "no_weak_cut"),
}
STRATEGIES = {"main": "domestic_mainline", "ice": "icepoint", "dip": "first_dip"}
CASES = [track + "." + variant for track, variants in TRACKS.items() for variant in variants]
MIXES = {
    "mix.old": ("main.old", "ice.old", "dip.old"),
    "mix.gemini": ("main.gemini", "ice.no_ma5", "dip.old"),
    "mix.no_dip": ("main.old", "ice.old"),
    "mix.no_ma5": ("main.no_ma5", "ice.no_ma5", "dip.old"),
}
FLOW_CASES = ("old", "cf5_5", "no_ratio", "no_floor5")
FLOORS = {"old": 8, "cf5_5": 5, "cf5_3": 3, "no_ratio": 0}
RANKS = ("pool", "fixed", "raw", "five", "today", "amount")
RANK_CASES = [f"{method}_{floor}" for method in RANKS for floor in FLOORS.values()]
VOLUME_GATES = ("vol90", "joint", "full90", "fulljoint")
GATES = ("amount15", "amount20", "expanding", "trend", "height", "breadth", "redopen", "recovery", "liquid_trend")
DIP_CASES = [side + gate for gate in GATES for side in ("", "not_")]
CASES.extend("dip." + gate for gate in (*DIP_CASES, *VOLUME_GATES))
CASES.extend("main." + variant for variant in RANK_CASES)
MAIN_CASES = (*FLOW_CASES, "cf5_3", *RANK_CASES)
SIGNAL_CASES = ["main." + flow for flow in MAIN_CASES] + ["dip.old"]
for flow in MAIN_CASES:
    tracks = ("main." + flow, "ice.old")
    if flow != "old":
        MIXES["mix." + flow] = tracks + ("dip.old",)
        MIXES["mix." + flow + "_no_dip"] = tracks
    gates = VOLUME_GATES if flow in FLOORS else VOLUME_GATES[:2]
    if flow in FLOW_CASES:
        gates = (*DIP_CASES, *gates)
    for gate in gates:
        MIXES["mix." + flow + "_" + gate] = tracks + ("dip." + gate,)
CASES.extend(MIXES)
MARKET_BANDS = (1.3e12, 1.5e12, 2e12, 2.5e12)
STOCK_BANDS = (5e8, 10e8, 20e8, 50e8, 100e8)
BAND_BASES = [f"mix.{flow}_{gate}" for flow in ("old", "cf5_5", "fixed_8", "fixed_5", "fixed_0",
                                               "raw_5", "five_5", "today_5", "amount_5")
              for gate in ("vol90", "joint")] + ["mix.old", "mix.no_dip", "mix.fixed_5", "mix.fixed_5_no_dip"]
CAPACITY_BASE = "mix.fixed_8_vol90"
SIZE_BASES = ("mix.old_vol90", "mix.old_joint", "mix.fixed_5_vol90", "mix.fixed_5_joint", CAPACITY_BASE)
CASES.extend(f"{base}_m{i}" for base in BAND_BASES for i in range(len(MARKET_BANDS) + 1))
CASES.extend(f"{base}_s{i}" for base in SIZE_BASES for i in range(len(STOCK_BANDS) + 1))
CASES.extend(base + suffix for base in SIZE_BASES for suffix in ("_small", "_large", "_share", "_fading"))
# Thresholds in thousandths of a percent of market turnover. 100 means 0.1%.
RELATIVE_CAPS = (25, 50, 75, 80, 90, 95, 100, 105, 110, 120, 125, 130, 135, 150, 175, 200, 250)
ABSOLUTE_CAPS = (5, 10, 15, 20, 25, 30, 50)
CAPACITY_RULES = {}
for market, sector, relative, absolute in (
    *product((0, 15), (0, 100), (0, *RELATIVE_CAPS), (0,)),
    *product((0, 15), (0, 100), (0, 100), ABSOLUTE_CAPS),
    *product((13, 20, 25), (0, 100), (0, 100), (0,)),
    *product((0,), (90, 95, 105, 110, 120), (0, 100), (0,)),
):
    suffix = "".join(f"_{prefix}{value}" for prefix, value in
                     zip(("turn", "sector", "rel", "amt"), (market, sector, relative, absolute)) if value)
    if suffix:
        CAPACITY_RULES[CAPACITY_BASE + suffix] = (market, sector, relative, absolute)
CASES.extend(CAPACITY_RULES)
ROBUSTNESS = ("", "_turn15", "_sector100", "_rel100", "_amt10", "_sector100_rel100", "_turn15_sector100_rel100")
CASES.extend(f"{CAPACITY_BASE}{rule}_omit{month}" for rule in ROBUSTNESS for month in range(7, 13))
CASES.extend(f"{CAPACITY_BASE}{rule}_only_{track}" for rule in ROBUSTNESS[1:] for track in STRATEGIES)
REGIME_BASES = (CAPACITY_BASE, "dip.vol90")
REGIME_SUFFIXES = ("_cap10", "_hot15", "_hot20", "_hotfree", "_mild", "_lowdip", "_lowmild",
                   "_combined", "_dip10", "_free20", "_dipfree20")
CASES.extend(base + suffix for base in REGIME_BASES for suffix in REGIME_SUFFIXES)
COSTS = (25, 50, 100)
SPLIT = "2026-07-01"


def costs(bps):
    # 25/50 bp target round-trip including statutory fees, subject to the minimum commission.
    # 100 is the existing paper account's round-trip slippage PLUS fees.
    fees = 2 * (ACCOUNT["commission_rate"] + ACCOUNT["transfer_fee_rate"]) + ACCOUNT["sell_stamp_duty_rate"]
    return dict(ACCOUNT, default_slippage_rate=(bps / 10000 - fees) / 2) if bps != 100 else dict(ACCOUNT)


def filter_rows(s, track, variant, active):
    if track == "dip":
        mask = (s.prev_zt & ~s.is_zt & (s.change_pct <= 0) & (s.amount >= plan.FIRST_DIP_MIN_AMT_YUAN)
                & ((variant == "no_loss_floor") | (s.change_pct >= plan.FIRST_DIP_CHG_MIN_PCT))
                & ((variant == "no_volume") | (s.vol_ratio5 <= plan.FIRST_DIP_MAX_VOL_RATIO5))
                & ((variant == "no_ma5") | (s.close >= s.ma5)))
        rows = s.loc[mask]
        return rows.loc[rows.index.map(can_buy)].sort_values("amount", ascending=False)
    main = track == "main"
    lo, hi, minimum = (0, 6.5, 2e8) if main else (.3, 5.5, 1.5e8)
    floor, cap = (-5, 12) if main else (-6, 10)
    if variant in ("cap80", "gemini"):
        cap = 80
    if variant == "no_cap":
        cap = np.inf
    mask = (s.is_main & (s.amount >= minimum) & s.change_pct.between(lo, hi)
            & ((variant in ("no_ma5", "gemini")) | (s.close > s.ma5))
            & ((variant == "no_ma20") | (s.close > s.ma20))
            & np.isfinite(s.ret10_prev) & s.ret10_prev.between(floor, cap)
            & np.isfinite(s.cf5_ratio) & np.isfinite(s.main_net_inflow)
            & ((variant == "no_daily_flow") | (s.main_net_inflow > 0))
            & ((variant in ("no_positive5", "no_floor5")) | (s.cf5 > 0)))
    if main:
        mask &= s.industry.isin(active)
        if variant not in ("no_ratio", "no_floor5"):
            mask &= s.cf5_ratio >= FLOORS.get(variant, 8)
    return s.loc[mask]


def ranking_lists(rows):
    """Start with positive five-day flows. Apply the floor before the industry and list caps."""
    if rows.empty:
        return {}
    rows = rows.sort_index()  # Equal unrounded scores always break by ascending stock code.
    five, today = rows.cf5_ratio, rows.main_net_inflow / rows.amount * 100

    def blend(a, b):
        # Combine ranks before normalization to preserve mathematical ties.
        return (3 * a.rank() + 2 * b.rank()) * (20 / len(a))

    fixed = dict(fixed=blend(five, today), raw=.6 * five + .4 * today,
                 five=five, today=today, amount=rows.amount / 1e8)
    records = {c: plan._record(c, r, STRATEGIES["main"], None) for c, r in rows.iterrows()}
    lists = {}
    for floor in FLOORS.values():
        keep = five >= floor
        if not keep.any():
            continue
        scores = dict(pool=blend(five[keep], today[keep]), **{k: v[keep] for k, v in fixed.items()})
        for method, values in scores.items():
            ranked = values.sort_values(ascending=False, kind="stable")
            picks = [dict(records[c], score=round(float(v), 1)) for c, v in ranked.items()]
            lists[f"main.{method}_{floor}"] = plan.cap_per_industry(picks, 12)
    return lists


def volume_gates(regular_ratio, full_ratio, ew_ratio):
    """Pass unless turnover shrinks by over 10%, optionally requiring EW below MA20 as well."""
    if not all(isfinite(x) and x > 0 for x in (regular_ratio, full_ratio, ew_ratio)):
        raise ValueError("invalid volume or equal-weight benchmark")
    return dict(vol90=regular_ratio >= .9, joint=regular_ratio >= .9 or ew_ratio >= 1,
                full90=full_ratio >= .9, fulljoint=full_ratio >= .9 or ew_ratio >= 1)


def regime_cases(selected, info):
    """Filter only the final entry lists. Standalone first dips do not require flow coverage."""
    total = info["turnover"]
    hot, low = total > 2.5e12, total < 2.5e12
    mild = .9 <= info["regular_turnover"] / info["regular_avg20"] < 1
    for base in REGIME_BASES:
        for row in selected.get(base, ()):
            dip = row["strategy_key"] == STRATEGIES["dip"]
            amount = row["amount"] * 100000
            if amount < total * 100:
                allowed = REGIME_SUFFIXES
            else:
                # At or above the 0.1% cap, only an explicit relaxation can admit this row.
                relax = {
                    "_hot15": hot and amount < total * 150,
                    "_hot20": hot and amount < total * 200,
                    "_hotfree": hot,
                    "_mild": not (dip and mild),
                    "_lowdip": not (dip and low),
                    "_lowmild": not (dip and low and mild),
                    "_combined": hot or (mild and not dip),
                    "_dip10": not dip,
                    "_free20": total >= 2e12,
                    "_dipfree20": not dip or total >= 2e12,
                }
                allowed = (suffix for suffix, passed in relax.items() if passed)
            for suffix in allowed:
                selected.setdefault(base + suffix, []).append(row)


def capacity_cases(selected, info):
    """Only restrict new entries, never reorder the shortlist or force out yesterday's positions."""
    total = info["turnover"]
    band = bisect_right(MARKET_BANDS, total)
    for base in BAND_BASES:
        selected[f"{base}_m{band}"] = selected[base]
    for base in SIZE_BASES:
        for row in selected[base]:
            amount = row["amount"]
            share = info["sector_relative"].get(row["industry"])
            buckets = [f"_s{bisect_right(STOCK_BANDS, amount)}", "_small" if amount < .001 * total else "_large"]
            if share is not None:
                buckets.append("_share" if share >= 1 else "_fading")
            for suffix in buckets:
                selected.setdefault(base + suffix, []).append(row)
    basket = selected[CAPACITY_BASE]
    if not basket:
        return
    for key, (market, sector, relative, absolute) in CAPACITY_RULES.items():
        if total < market * 1e11:
            continue
        for row in basket:
            share = info["sector_relative"].get(row["industry"])
            if sector and (share is None or share < sector / 100):
                continue
            if relative and row["amount"] * 100000 >= total * relative:
                continue
            if absolute and row["amount"] >= absolute * 1e8:
                continue
            selected.setdefault(key, []).append(row)
    # Skip new entries only. Carry positions through omitted months and keep the normal exit clock.
    entry_month = int(info["entry"][5:7])
    for rule in ROBUSTNESS:
        key = CAPACITY_BASE + rule
        kept = selected.get(key, [])
        for month in range(7, 13):
            if month != entry_month:
                selected[f"{key}_omit{month}"] = kept
        if rule:
            for track, strategy in STRATEGIES.items():
                selected[f"{key}_only_{track}"] = [r for r in basket if r["strategy_key"] != strategy or r in kept]


def market_gates(amount, prior_mean, above, height, up, opening):
    # The first six and last conditions use yesterday's close. Auction breadth locks at 09:30.
    return dict(amount15=amount >= 1.5e12, amount20=amount >= 2e12,
                expanding=amount >= prior_mean, trend=above, height=height, breadth=up >= 50,
                redopen=None if opening is None else opening >= 50,
                recovery=None if opening is None else up < 50 and opening >= 50,
                liquid_trend=amount >= 2e12 and above)


class Universe:
    def __init__(self, market):
        self.market, self.d = market, market.daily.data
        self.days, self.names = market.calendar, np.array(list(market.daily.codes))
        d = self.d
        self.main = np.char.startswith(self.names, "00") | np.char.startswith(self.names, "60")
        self.band = np.where(self.main, 9.5, 19.5)
        valid = d["price_history"]
        self.regular = d["regular_history"] & (d["regular_history"].cumsum(axis=0) > 5)
        self.chain = np.abs(d["close"][:-1] - d["pre_close"][1:]) < .005
        with np.errstate(divide="ignore", invalid="ignore"):
            self.change = np.where(valid, (d["close"] / d["pre_close"] - 1) * 100, np.nan).round(2)
            self.ret10 = (d["close"][10:] / d["close"][:-10] - 1) * 100
        self.market_stats = _market(self.change, d["amount"], self.regular, self.ret10, 11, len(self.days))
        # Include all traded Shanghai/Shenzhen A shares in turnover, even if not selectable.
        self.turnover = np.sum(d["amount"], axis=1, where=valid)
        self.regular_turnover = np.sum(d["amount"], axis=1, where=self.regular & (d["amount"] > 0))
        self.index = np.asarray(market.sse_closes, dtype=float)
        if len(self.index) != len(self.days) or not np.all(np.isfinite(self.index) & (self.index > 0)):
            raise ValueError("incomplete index history")
        band = np.where(self.main, .10, .20)
        upper = np.floor(d["pre_close"] * (1 + band) * 100 + .5000001)
        self.sealed = self.regular & ~d["unknown_name"] & (np.rint(d["close"] * 100) == upper)

    def snapshot(self, n):
        """For entry session n, features stop at n-1 and flow receipts at 08:30 on n."""
        d, i, entry = self.d, n - 1, self.days[n]
        signal = self.days[i]
        obs = d["available"][n-5:n]
        earliest = np.array([int(day.replace("-", "") + "150000") for day in self.days[n-5:n]])[:, None]
        flows = np.where((obs >= earliest) & (obs < int(entry.replace("-", "") + "083000")),
                         d["flow"][n-5:n], np.nan)
        count = int((np.isfinite(flows[-1]) & (d["close"][i] > 0)).sum())
        ready, minimum = plan.flow_coverage_sufficient(count, int((d["close"][i] > 0).sum()))
        opening, pre = d["auction_open"][n], d["pre_close"][n]
        # A stock traded later that day is not evidence it had an opening print.
        seen = self.regular[i] & np.isfinite(opening) & (opening > 0) & (pre > 0) & self.chain[i]
        breadth = float((opening[seen] > pre[seen]).mean() * 100) if seen.sum() > self.regular[i].sum() / 2 else None
        info = dict(signal=signal, entry=entry, timely=count, minimum=minimum, flow_ready=bool(ready),
                    prints=int(seen.sum()), breadth=breadth, five_day=0)
        published = [group for date, group in self.market.daily.industry_publications if date < signal]
        if n < 60:
            return None, info
        amount = float(self.turnover[i])
        mean = float(self.turnover[i-20:i].mean())
        if not (0 < amount < np.inf and 0 < mean < np.inf):
            raise ValueError("invalid market turnover")
        close, ma20 = float(self.index[i]), float(self.index[n-20:n].mean())
        leaders = self.names[self.sealed[n-5:n].all(axis=0)].tolist()
        gates = market_gates(amount, mean, close > ma20, bool(leaders), float(self.market_stats[i, 1]), breadth)
        # Original study includes the signal day. The all-A sensitivity uses 20 preceding days.
        regular20 = self.regular_turnover[n-20:n]
        if not np.all(regular20 > 0) or not np.all(self.turnover[i-20:i] > 0):
            raise ValueError("incomplete turnover window")
        ew = np.cumprod(1 + self.market_stats[n-20:n, 0] / 100)
        ew_ratio = float(ew[-1] / ew.mean())
        regular_mean = float(regular20.mean())
        gates.update(volume_gates(float(regular20[-1]) / regular_mean, amount / mean, ew_ratio))
        info.update(turnover=amount, prior_turnover20=mean, sse=close, sse_ma20=ma20,
                    regular_turnover=float(regular20[-1]), regular_avg20=regular_mean, ew_to_ma20=ew_ratio,
                    five_boards=leaders, gates=gates)
        group = published[-1] if published else {}
        ok = (self.regular[i] & d["price_history"][n-21:n].all(axis=0)
              & self.chain[n-21:i].all(axis=0))
        idx = np.flatnonzero(ok)
        names = self.names[idx]
        c = d["close"][i, idx]
        total = d["amount"][n-5:n, idx].sum(axis=0)
        net = flows[:, idx].sum(axis=0)
        regular = self.regular[i]
        zt_prev = self.regular[i-1] & (self.change[i-1] >= self.band)
        premium = self.change[i, zt_prev & regular]
        stats = self.market_stats
        info.update(five_day=int(np.isfinite(net).sum()), down=int((regular & (self.change[i] <= -self.band)).sum()),
                    premium=float(premium.mean()) if len(premium) else None,
                    up=float(stats[i, 1]), hud=float(stats[i, 2]), prev=float(stats[i-1, 1]),
                    ret10=float((np.prod(1 + stats[n-10:n, 0] / 100) - 1) * 100))
        long_ok = d["price_history"][n-60:n, idx].all(axis=0) & self.chain[n-60:i, idx].all(axis=0)
        s = pd.DataFrame(dict(
            name=names, industry=[group.get(code, "其他") for code in names], is_main=self.main[idx],
            close=c, high=d["high"][i, idx], low=d["low"][i, idx], pre_close=d["pre_close"][i, idx],
            open=d["open"][i, idx], change_pct=self.change[i, idx], amount=d["amount"][i, idx],
            is_zt=self.change[i, idx] >= self.band[idx], prev_zt=zt_prev[idx],
            ma5=d["close"][n-5:n, idx].mean(axis=0), ma20=d["close"][n-20:n, idx].mean(axis=0),
            ma60=np.where(long_ok, d["close"][n-60:n, idx].mean(axis=0), np.nan),
            amt5=total / 5, vol_ratio5=d["amount"][i, idx] * 5 / total,
            ret10_prev=self.ret10[i-11, idx], ret20=(c / d["close"][n-21, idx] - 1) * 100,
            dist_hi20=(c / d["high"][n-20:n, idx].max(axis=0) - 1) * 100,
            main_net_inflow=flows[-1, idx], cf5=net, cf5_ratio=net / total * 100,
        ), index=names)
        if ready and group and breadth is not None:
            recent = pd.DataFrame(self.change[n-3:n, idx].T, index=names)
            active = _mainlines(s, (np.prod(1 + stats[n-20:n, 0] / 100) - 1) * 100, recent)
            info["active"] = sorted(str(x) for x in active if x != "其他")
        return s, info

    def select(self, n):
        s, info = self.snapshot(n)
        lists = {}
        if s is None or info["ret10"] <= plan.CRASH_LOCK_RET10_PCT:
            return lists, info
        active = set(info.get("active", ()))
        for track, variants in TRACKS.items():
            if track == "main" and not active:
                continue
            if track == "ice" and not (info["flow_ready"] and info["up"] < plan.ICEPOINT_UP_MAX_PCT
                                       and info["hud"] < plan.ICEPOINT_HUD_UP_MAX_PCT):
                continue
            for variant in variants:
                if track == "ice" and variant != "no_prev" and info["prev"] >= plan.ICEPOINT_PREV1_UP_MAX_PCT:
                    continue
                if track == "dip":
                    if info["down"] > plan.FIRST_DIP_MAX_DT_CNT and variant != "no_limits":
                        continue
                    if variant != "no_premium" and (info["premium"] is None or
                                                    info["premium"] < plan.FIRST_DIP_MIN_YZT_RET_PCT):
                        continue
                case = track + "." + variant
                if variant in ("no_floor", "no_ceiling", "no_lead", "no_gap", "no_weak_cut"):
                    lists[case] = lists.get(track + ".old", [])
                    continue
                rows = filter_rows(s, track, variant, active)
                if track == "dip":
                    lists[case] = plan.cap_per_industry([plan._record(c, r, "first_dip", None)
                                                         for c, r in rows.iterrows()], 12)
                else:
                    lists[case] = plan._ranked(rows, STRATEGIES[track], 12)
                if case == "main.no_ratio":
                    lists.update(ranking_lists(rows))
                    info["rank_pool"] = rows[["cf5_ratio", "main_net_inflow", "amount", "industry"]].to_dict("index")
        codes = {p["stock_code"] for k, picks in lists.items() if not k.startswith("dip.") for p in picks}
        drive = {}
        if codes:
            day = info["signal"]
            self.market.prepare(day, sorted(codes))
            traces = {}
            for code in sorted(codes):
                tape = minutes(self.market, code, day)
                if tape:
                    traces[code] = [(t, p) for t, p, v in tape if v > 0]
            info["missing_drive"] = sorted(codes - traces.keys())
            drive = plan.classify_drive_nature(
                None, day, sorted(codes), kline_map=s.loc[sorted(codes)].to_dict("index"),
                market_median_pct=float(s.change_pct.median()),
                industry_medians=s.groupby("industry").change_pct.median().to_dict(), minute_prices=traces)
        selected = {}
        info["ranked"] = {k: [p["stock_code"] for p in picks] for k, picks in lists.items() if picks}
        for case, rows in lists.items():
            track, variant = case.split(".")
            if track == "ice":
                rows = sorted(rows, key=lambda r: drive[r["stock_code"]]["tier"], reverse=True)
            chosen = []
            for row in rows:
                dn = drive.get(row["stock_code"], {})
                if track == "main" and variant != "no_lead" and not (dn.get("has_minute") and dn.get("code") == "ACTIVE_LEAD"):
                    continue
                if track == "ice" and dn.get("has_minute") and dn["code"] in ("FOLLOWER_UP", "PASSIVE_UP"):
                    continue
                vp = plan.build_operation_plan(row, signal_date=info["signal"], buy_date=info["entry"],
                                               sell_date="", rank=len(chosen)+1)
                if vp["shares"] > 0:
                    chosen.append(dict(row, verified_plan=vp))
                if len(chosen) == plan.STRATEGIES[STRATEGIES[track]]["max_picks"]:
                    break
            if chosen:
                selected[case] = chosen
        for gate, passed in info["gates"].items():
            if passed is not None and "dip.old" in selected:
                selected["dip." + ("" if passed else "not_") + gate] = selected["dip.old"]
        # One shared account under the production data gate. Do not invent overnight signals.
        info["instruments"] = {r["stock_code"]: dict(amount=r["amount"], industry=r["industry"])
                               for rows in selected.values() for r in rows}
        if info["flow_ready"]:
            # Use one published classification throughout the trailing window, including non-candidates.
            group = next((g for date, g in reversed(self.market.daily.industry_publications)
                          if date < info["signal"]), {})
            sectors = {item["industry"] for item in info["instruments"].values()} - {"其他"}
            info["sector_relative"] = {}
            if sectors:
                labels = np.array([group.get(c, "") for c in self.names])
                amounts = np.where(self.d["price_history"][n-21:n], self.d["amount"][n-21:n], 0.)
                for sector in sorted(sectors):
                    shares = amounts[:, labels == sector].sum(axis=1) / self.turnover[n-21:n]
                    if np.all(shares > 0):
                        info["sector_relative"][sector] = float(shares[-1] / shares[:-1].mean())
            for mix, tracks in MIXES.items():
                basket = {}
                for branch in tracks:
                    for row in selected.get(branch, []):
                        basket.setdefault(row["stock_code"], row)
                selected[mix] = list(basket.values())
            capacity_cases(selected, info)
        regime_cases(selected, info)
        return selected, info

    def opening(self, code, n):
        # Never use the quality of the rest of today's tape to free up entry cash.
        row = self.market.daily.get((code, self.days[n]))
        if not row or row.get("suspended") or not row.get("limit_up"):
            return None
        return {k: row[k] for k in ("auction_open", "pre_close", "limit_up", "excluded", "unknown_name", "suspended")}

    def quote(self, code, n):
        day, d = self.days[n], self.d
        bar = self.market.daily.get((code, day))
        if not bar or bar["suspended"]:
            return bar
        tape = minutes(self.market, code, day)
        if not tape and bar["limit_up"]:
            first = archive_first_minute(code, day, bar)
            supplement = getattr(self.market, "planb_first_minutes", {}).get((code, day))
            if supplement:
                if first and first[:2] != supplement[:2]:
                    raise ValueError(f"{day} {code} conflicting first minute")
                first = supplement
            if first:
                price, volume, source = first
                return dict(bar, minutes=[("09:31", price, volume)], first_only=source)
        if (not tape or not bar["limit_up"] or abs(tape[-1][1] - bar["close"]) > .005
                or any(not bar["limit_down"] <= px <= bar["limit_up"] for _, px, _ in tape)):
            return None
        j = self.market.daily.codes[code]
        volumes = d["volume"][n-5:n, j]
        bar.update(minutes=tape, change_pct=self.change[n, j],
                   vol_ratio=bar["volume"] / volumes.mean() if (volumes > 0).all() else None)
        for w in (5, 10):
            seq = d["close"][n-w+1:n+1, j]
            bar["ma" + str(w)] = float(seq.mean()) if (seq > 0).all() else None
        return bar


def minutes(market, code, day):
    tape = [(stamp, price, volume) for stamp, price, _, volume in (market.get((code, day)) or ())
            if stamp > "09:30"]
    if tuple(t for t, _, _ in tape) != _GRID or any(not (isfinite(p) and p > 0 and isfinite(v) and v >= 0)
                                                   for _, p, v in tape):
        return []
    return tape


def confirm(case, item, bar, breadth):
    if not bar or bar["suspended"] or bar["excluded"] or bar.get("unknown_name"):
        return "NO_QUOTE_OR_RESTRICTED"
    op = bar["auction_open"]
    if not isfinite(op) or op <= 0 or abs(bar["pre_close"] - item["close"]) > .005:
        return "NO_PRINT_OR_REFERENCE_CHANGED"
    track, variant = case.split(".")
    if track == "main" or (track == "mix" and item["strategy_key"] == "domestic_mainline"):
        if breadth is None or (variant != "no_floor" and breadth < 50) or (variant != "no_ceiling" and breadth >= 85):
            return "BREADTH"
    vp = item["verified_plan"]
    gap = round((op / bar["pre_close"] - 1) * 100, 8)
    if variant == "no_gap":
        vp = dict(vp, limit_price=None, gap_down_floor_price=None)
    else:
        status, _ = plan.auction_gate(gap, at_limit=op >= bar["limit_up"],
                                      gap_up_skip_pct=vp["gap_up_skip_pct"], gap_down_skip_pct=vp["gap_down_skip_pct"])
        if status != "EXECUTABLE":
            return "GAP"
    if op >= bar["limit_up"]:
        return "LIMIT_UP"
    return dict(item, verified_plan=vp, auction_open=op, auction_status="EXECUTABLE")


class MissingPosition(ValueError):
    pass


def settle(state, case, info, candidates, opening, bars, account, *, independent=False):
    day = info["entry"]
    record = dict(orders=[], rejected={}, sold=[], candidates=[r["stock_code"] for r in candidates])
    held = state["open_positions"]
    dividends = []
    for p in held:
        code = p["stock_code"]
        b = bars[code]
        if not b or (b.get("first_only") and not p.get("pending_exit")):
            raise MissingPosition(f"{day} {code} missing position evidence")
        if not b["suspended"] and abs(b["pre_close"] - p["latest_price"]) > .005:
            payment = cash_dividend(b, p["latest_price"], p["shares"], day)
            if not payment:
                raise MissingPosition(f"{day} {code} unverified corporate action")
            dividends.append(dict(payment, code=code))
            p["net_dividends"] = round(p.get("net_dividends", 0) + payment["net"], 2)
    eligible = []
    for item in candidates:
        code = item["stock_code"]
        checked = confirm(case, item, opening[code], info["breadth"])
        if isinstance(checked, str):
            record["rejected"][code] = checked
        else:
            eligible.append(checked)
            record["rejected"][code] = "CASH_SLOT_OR_LOT"
    pool = dict(flat_items=eligible, trade_date=info["signal"], verified_strategy_version=planb_auction.VERSION,
                auction_confirmed_at=day + " 09:30:00")
    cap = dict(effective_position_cap_pct=100, effective_single_cap_pct=50)
    frozen = paper._freeze_paper_buys(state, pool, {}, cap, day + " 09:30:00", account=account)
    for order in frozen:
        code = order["stock_code"]
        if independent:
            # No competing slots. Pre-size once at the plan limit under the highest fee stress.
            order["shares"] = entry_quantity(code, day, order["limit_price"], order["budget_yuan"], costs(100))
            if not order["shares"]:
                record["rejected"][code] = "LOT_AT_LIMIT"
                continue
        if not bars[code] or bars[code]["suspended"]:
            raise MissingPosition(f"{day} {code} missing frozen-order tape")
        partial = bars[code].get("first_only")
        rejection = paper._paper_buy(state, order, bars[code], day, account=account)
        stamp, price, volume = bars[code]["minutes"][0]
        if partial and not rejection:
            # T+1 forbids a sale. Only the stop can queue a first-dip exit on the entry day.
            # A verified daily low above it proves no trigger. The missing path still precludes minute DD.
            if (order["exit_profile"] != "first_dip_quick"
                    or not bars[code]["low"] > held[-1]["hard_stop"]):
                raise MissingPosition(f"{day} {code} unresolved intraday path")
            record.setdefault("entry_day_partial", []).append(code)
            state["unknown_minute_drawdown"] = True
        record["orders"].append(dict(code=code, signal_at=order["signal_at"], stamp=stamp, price=price,
                                     volume=volume, shares=order["shares"], limit=order["limit_price"], reason=rejection,
                                     first_only=partial, strategy=order["strategy_key"],
                                     fee=None if rejection else held[-1]["entry_fee"]))
        if rejection:
            record["rejected"][code] = rejection
        else:
            del record["rejected"][code]
    for p in held:
        paper._prepare_paper_position(p, bars[p["stock_code"]], day)
    for i, stamp in enumerate(_GRID):
        if not held:
            break
        for p in list(held):
            bar = bars[p["stock_code"]]
            if bar.get("first_only") and p["entry_date"] == day:
                continue
            if paper._paper_position_minute(state, p, bar, day, i, account=account):
                held.remove(p)
                closed = state["closed_trades"].pop(0)
                if bar.get("first_only"):
                    closed["first_minute_source"] = bar["first_only"]
                if closed.get("net_dividends"):
                    closed["pnl_yuan"] = round(closed["pnl_yuan"] + closed["net_dividends"], 2)
                    closed["net_ret_pct"] = round(100 * closed["pnl_yuan"] / closed["initial_cost_amount"], 2)
                record["sold"].append(closed)
            elif bar.get("first_only"):
                raise MissingPosition(f"{day} {p['stock_code']} incomplete opening exit")
            elif case == "dip.no_weak_cut" and (p.get("pending_exit") or {}).get("reason") == "FIRST_DIP_WEAK_CUT":
                del p["pending_exit"]
        if not state.get("unknown_minute_drawdown"):
            paper._mark_minute_drawdown(state, day + " " + stamp + ":00")
    for p in held:
        paper._mark_paper_position(p, bars[p["stock_code"]], day, False)
    if dividends:
        record["dividends"] = dividends
        state["cash"] = round(state["cash"] + sum(x["net"] for x in dividends), 2)
    value = round(state["cash"] + sum(p["shares"] * p["latest_price"] for p in held), 2)
    if len(held) > 2 or state["cash"] < 0 or not isfinite(value):
        raise ValueError(f"{day} {case} invalid ledger")
    state["equity"] = value
    record.update(cash=state["cash"], equity=value,
                  drawdown=None if state.get("unknown_minute_drawdown") else state["intraday_max_drawdown_pct"],
                  positions=[[p["stock_code"], p["shares"], p["latest_price"]] for p in held])
    return record


def fixed_returns(p):
    """Reprice an unchanged, fully settled trade under each fee schedule."""
    from server.common.research_execution_math import _execution_fee
    def net(bps):
        def cash(qty, price, sell):
            gross = round(qty * price, 2)
            fee = round(_execution_fee(gross, account=costs(bps), sell=sell), 2)
            return round(gross - fee if sell else gross + fee, 2)
        paid = cash(p["initial_shares"], p["entry_price"], False)
        proceeds = cash(p["exit_shares"], p["exit_price"], True) + p.get("net_dividends", 0)
        if p.get("partial_exit_at"):
            proceeds += cash(p["initial_shares"] - p["exit_shares"], p["partial_exit_price"], True)
        if bps == 100 and abs(proceeds - paid - p["pnl_yuan"]) > .011:
            raise ValueError("independent signal settlement mismatch")
        return round(100 * (proceeds / paid - 1), 6)
    return {str(bps): net(bps) for bps in COSTS}


def independent_signals(active, picks, info, opening, bars):
    """A separate fresh wallet for every unique plan. Membership is frozen before fills."""
    day = info["entry"]
    new, done = {}, []
    for case in SIGNAL_CASES:
        for item in picks.get(case, []):
            code = item["stock_code"]
            key = day + "." + case.split(".")[0] + "." + code
            if key not in new:
                new[key] = item
                active[key] = dict(entry=day, code=code, cases=[], cf5_ratio=item.get("cf5_ratio"),
                                   state=planb_auction.initial())
            active[key]["cases"].append(case)
    for key, signal in list(active.items()):
        code, state = signal["code"], signal["state"]
        try:
            row = settle(state, signal["cases"][0], info, [new[key]] if key in new else [],
                         opening, bars, costs(100), independent=True)
        except MissingPosition as exc:
            signal.update(status="BLOCKED", reason=str(exc))
        else:
            if row["sold"]:
                sale, = row["sold"]
                signal.update(status="CLOSED", trade=sale, returns=fixed_returns(sale))
            elif state["open_positions"]:
                continue
            else:
                signal.update(status="REJECTED", reason=row["rejected"][code])
        del signal["state"]
        done.append(active.pop(key))
    return done


def summarize(log, key):
    items = [(day, v["books"][key]) for day, v in log.items()]
    if not items or items[-1][1].get("error"):
        return dict(status="BLOCKED", reason=items[-1][1]["error"] if items else "empty")
    rows = [r for _, r in items]
    equity = np.array([planb_auction.INITIAL] + [r["equity"] for r in rows])
    close_dd = (1 - equity / np.maximum.accumulate(equity)).max()
    trades = [t for r in rows for t in r["sold"]]
    first = next((r["equity"] for d, r in reversed(items) if d < SPLIT), planb_auction.INITIAL)
    gains = [t["pnl_yuan"] for t in trades]
    win = sum(x for x in gains if x > 0)
    loss = -sum(x for x in gains if x < 0)
    def filled(rows):
        return [(d, o["code"]) for d, r in rows for o in r["orders"] if not o["reason"]]
    buys = filled(items)
    base_key = key.split(".")[0] + ".old:" + key.split(":", 1)[1]
    base = [(day, v["books"][base_key]) for day, v in log.items()]
    valid_base = not base[-1][1].get("error")
    baseline = set(filled(base)) if valid_base else set()
    return dict(status="COMPLETE", orders=sum(len(r["orders"]) for r in rows),
                bought=len(buys), closed=len(gains), open=len(rows[-1]["positions"]),
                h1_buys=sum(d < SPLIT for d, _ in buys), h2_buys=sum(d >= SPLIT for d, _ in buys),
                h1_pct=round(100*(first/planb_auction.INITIAL-1), 3),
                h2_pct=round(100*(rows[-1]["equity"]/first-1), 3),
                return_pct=round(100*(rows[-1]["equity"]/planb_auction.INITIAL-1), 3),
                max_dd_pct=rows[-1]["drawdown"],
                close_dd_pct=round(float(close_dd) * 100, 3),
                partial_dates=[d for d, r in items if r.get("entry_day_partial")],
                profit_factor=round(win / loss, 3) if loss else None,
                mean_net_pct=round(sum(t["net_ret_pct"] for t in trades)/len(gains), 3) if gains else None,
                rejected=dict(Counter(reason for r in rows for reason in r["rejected"].values())),
                changed_shortlists=sum(r["candidates"] != b["candidates"] for (_, r), (_, b) in zip(items, base))
                if valid_base else None,
                extra=sorted(set(buys) - baseline) if valid_base else None,
                missed=sorted(baseline - set(buys)) if valid_base else None)


def run(market, request):
    import json
    from tools.run_causal_research import save, _hash

    universe = Universe(market)
    folder = market.folder
    dates = [(n, d) for n, d in enumerate(market.calendar)
             if max(request["source_start"], request["start"]) <= d <= request["end"]]
    schedules = {case + ":" + str(bps): (case, costs(bps)) for case in CASES for bps in COSTS}
    # Always report every calendar quarter separately for the two first-dip evidence gaps.
    # Independent quarterly ledgers start flat. They are not a splice of the annual account.
    quarterly = {key + ":Q": config for key, config in schedules.items()
                 if config[0] in ("dip.old", "dip.no_volume", "dip.no_premium")}
    schedules.update(quarterly)
    states = {key: planb_auction.initial() for key in schedules}
    singles = {}
    log = {}
    supplements = market.hashes.get("planb-dividends.json")
    def quarter(day):
        return day[:4] + "Q" + str((int(day[5:7]) - 1) // 3 + 1)

    checkpoint = folder / "study-state.json"
    if checkpoint.exists():
        restored = json.loads(checkpoint.read_bytes())
        if (restored["request"] != request or set(restored["states"]) != set(states)
                or restored.get("supplements") != supplements):
            raise ValueError("incompatible Plan B checkpoint")
        states = restored["states"]
        singles = restored["singles"]
        for _, day in dates[:restored["count"]]:
            log[day] = json.loads((folder / ("book-" + day + ".json")).read_bytes())
    for j, (n, day) in enumerate(dates):
        if j < len(log):
            continue
        market.progress("Plan B " + day, j, len(dates))
        if j and quarter(day) != quarter(dates[j-1][1]):
            states.update({key: planb_auction.initial() for key in quarterly})
        picks, info = universe.select(n)
        codes = {r["stock_code"] for rows in picks.values() for r in rows}
        codes.update(p["stock_code"] for state in states.values() for p in state.get("open_positions", ()))
        codes.update(signal["code"] for signal in singles.values())
        if codes:
            market.prepare(day, sorted(codes))
        opening = {c: universe.opening(c, n) for c in sorted(codes)}
        bars = {c: universe.quote(c, n) for c in sorted(codes)}
        info["missing_quotes"] = [c for c, b in bars.items() if not b]
        info["first_only"] = [c for c, b in bars.items() if b and b.get("first_only")]
        books = {}
        for key, (case, account) in schedules.items():
            state = states[key]
            if "error" in state:
                books[key] = state
                continue
            try:
                books[key] = settle(state, case, info, picks.get(case, []), opening, bars, account)
            except MissingPosition as exc:
                states[key] = books[key] = dict(error=str(exc))
        signals = independent_signals(singles, picks, info, opening, bars)
        log[day] = dict(info=info, books=books, signals=signals)
        save(folder / ("book-" + day + ".json"), log[day])
        save(checkpoint, dict(request=request, count=j+1, states=states, singles=singles, supplements=supplements))
    market.progress("Plan B audit", len(log), len(dates))
    if list(log) != [d for _, d in dates] or not log:
        raise ValueError("incomplete Plan B date coverage")
    summary = {key: summarize(log, key) for key in schedules if key not in quarterly}
    windows = {}
    for q in sorted({quarter(d) for d in log}):
        part = {d: v for d, v in log.items() if quarter(d) == q}
        windows[q] = {key: summarize(part, key) for key in quarterly}
    for key, stats in [*summary.items(), *((k,v) for group in windows.values() for k,v in group.items())]:
        if stats["status"] == "COMPLETE" and stats["closed"] + stats["open"] != stats["bought"]:
            raise ValueError("position reconciliation failed " + key)
    save(folder / "sources.json", dict(hashes=market.hashes, minute_sources=dict(market.sources)))
    report = dict(mode="HISTORICAL_REPLAY", request=request, funding_eligible=False, real_order_authority=False,
                  coverage=[entry["info"] for entry in log.values()],
                  source_hash=_hash((folder / "sources.json").read_bytes()),
                  books={day: _hash((folder / ("book-" + day + ".json")).read_bytes()) for day in log},
                  summary=summary, costs={str(bps): costs(bps) for bps in COSTS}, split=SPLIT,
                  independent_signals=[s for row in log.values() for s in row["signals"]]
                      + [dict(s, status="OPEN") for s in singles.values()],
                  quarters=windows, independent_holdout=False,
                  scope="isolated and shared tracks, archived prices, published industries, timed flows")
    save(folder / "replay.json", report)
    return _hash((folder / "replay.json").read_bytes())
