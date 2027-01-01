"""Historical selection experiments. None is an archive of live Plan B or challenger orders.

Dated exchange bars use market event time. Only the opening print and its reference
price are used on D+1. Sector and flow observations must predate the 09:26 cutoff.
"""
from __future__ import annotations

from collections import Counter

import numpy as np
import pandas as pd

from server.common.research_execution_math import can_buy
from server.engine import verified_strategy as plan


# The shared replay engine uses fixed exits and at most two concurrent positions.
_S4 = dict(weight=.50, stop=abs(plan.S4_HARD_STOP_PCT) / 100,
           take=plan.S4_PARTIAL_TP_PCT / 100, days=plan.S4_MAX_HOLD_DAYS)
PAPER_POLICIES = {
    "PLANB_ICE_R": dict(_S4),
    "PLANB_MAIN_R": dict(_S4),
    "PLANB_TAMED_R": dict(weight=.30, stop=.08, take=.045, days=3),
    "PLANB_BLEND_R": dict(_S4, weight=.30),
    "ARENA_A_R": dict(weight=.175, stop=.065, take=None, days=2),
    "ARENA_B_WATCH_R": dict(weight=.175, stop=.065, take=None, days=6),
    "ARENA_C_R": dict(weight=.20, stop=.055, take=None, days=6),
}
_ORIGINALS = {
    "PLANB": "缺同版逐日 09:26 冻结记录、实际仓位上限、风险公告及分钟主动领涨排序。",
    "ARENA_A": "缺同版逐日竞价确认及冻结时点，原策略最多四只，统一回放最多两只。",
    "ARENA_B": "缺逐时反转判定、当时观察名单和可用个股报价，不能从日线推断盘中反转。",
    "ARENA_C": "缺同版逐日竞价冻结记录及决策时的等权 MA20 快照。",
}
_BRANCHES = {
    "PLANB_ICE_R": "双日弱市、活跃股广度、主板逆势资金排序。",
    "PLANB_MAIN_R": "行业三日共振或趋势抱团，按资金排序，竞价红开率 50% 至不足 85%。",
    "PLANB_TAMED_R": "非一字强势股，按资金、量比和成交额排序，固定 30% 仓位及 8% 止损。",
    "PLANB_BLEND_R": "冰点、主线、强龙头依次入选，固定单只 30%，未重建海外共振。",
    "ARENA_A_R": "共用重建候选池，按两日持有期研究，单只 17.5%，最多两只。",
    "ARENA_B_WATCH_R": "主板资金观察池，以 09:26 强势行业和红开广度替代盘中点火，未验证实际反转。",
    "ARENA_C_R": "共用重建候选池，等权指数不低于 MA20，20 日波动率大于零且不超过 3.5%。",
}


def _inventory(signals, coverage):
    counts = Counter(s["weapon"] for s in signals)
    inventory = [dict(key=k, version=plan.VERIFIED_STRATEGY_VERSION if k == "PLANB" else "probiga.arena-challenger.v2",
                      status="BLOCKED",
                      reason="本次历史输入" + reason) for k, reason in _ORIGINALS.items()]
    for key, description in _BRANCHES.items():
        observed = sum(day[key] > 0 for day in coverage)
        inventory.append(dict(
            key=key, version=plan.VERIFIED_STRATEGY_VERSION + "-selection-v1",
            status="COMPLETE" if observed else "BLOCKED", signal_count=counts[key],
            observed_days=observed, total_days=len(coverage),
            reason=("仅重建选股，统一成交和固定退出规则。" if observed else "无满足所需数据条件的交易日。")
                   + description + "未复现原账户、分钟排序及公告排雷。"))
    return inventory


def _market(change, amount, eligible, ret10, first, end):
    """Equal-weight market breadth and active-stock breadth in the lookback only."""
    rows = np.full((len(change), 3), np.nan)
    for i in range(first, end):
        mask = eligible[i]
        pct = change[i, mask]
        if not len(pct):
            continue
        liquid = np.flatnonzero(mask & (amount[i] >= 1.5e8))
        if len(liquid) > 50 and i >= 11:
            liquid = liquid[np.argsort(-ret10[i - 11, liquid], kind="stable")[:50]]
        hud = (change[i, liquid] > 0).mean() * 100 if len(liquid) else np.nan
        rows[i] = (np.clip(pct, -11, 21).mean(), (pct > 0).mean() * 100, hud)
    return rows


def _mainlines(snapshot, market_ret20, recent):
    sectors = plan.compute_mainline_radar(snapshot, market_ret20)["sectors"]
    active = {s["industry"] for s in sectors}
    industry = snapshot["industry"]
    zt = snapshot["is_zt"].groupby(industry).sum()
    clustered = zt.index[zt >= plan.DOMESTIC_MAINLINE_MIN_ZT]
    if len(clustered):
        grouped = recent.groupby(industry)
        medians = grouped.median().where(grouped.count() >= 10)
        trend = medians.sum(axis=1, min_count=3).round(2)
        active.update(clustered.intersection(trend.index[trend >= plan.RESONANCE_INDUSTRY_3D_PCT]))
    return active


# Frozen historical Plan B v1 tamed-leader parameters kept local for immutable selection study benchmarks.
_HIST_TAMED_CRASH_DT_MIN = 45
_HIST_TAMED_MIN_FLOW_RATIO_PCT = 3.0
_HIST_TAMED_MIN_AMT_YUAN = 3.0e8
_HIST_TAMED_MIN_VOL_RATIO5 = 1.5
_HIST_TAMED_MIN_CLOSE_POS = 0.85
_HIST_TAMED_MAX_RET20_PREV = 35.0
_HIST_TAMED_20CM_MIN_CHG_PCT = 14.0
_HIST_TAMED_MAX_WEIGHT_PCT = 30.0
_HIST_TAMED_WEAK_WEIGHT_PCT = 12.0
_HIST_TAMED_GAP_DOWN_PCT = -5.0
_HIST_TAMED_GAP_UP_10_PCT = 7.5
_HIST_TAMED_GAP_UP_20_PCT = 12.0


def _tamed(s, above):
    strong = ((s.is_main & s.is_zt)
              | (~s.is_main & (s.change_pct >= _HIST_TAMED_20CM_MIN_CHG_PCT)))
    pool = s[strong & ~(s.is_zt & (s.high == s.low))
             & (s.amount >= _HIST_TAMED_MIN_AMT_YUAN)
             & (s.vol_ratio5 >= _HIST_TAMED_MIN_VOL_RATIO5)
             & (s.close_pos >= _HIST_TAMED_MIN_CLOSE_POS)
             & (s.ret20_prev <= _HIST_TAMED_MAX_RET20_PREV)
             & (s.close > s.ma20)
             & (s.main_net_inflow / s.amount * 100 >= _HIST_TAMED_MIN_FLOW_RATIO_PCT)]
    score = ((pool.main_net_inflow / pool.amount).rank(pct=True) * 40
             + pool.vol_ratio5.rank(pct=True) * 30 + pool.amount.rank(pct=True) * 30)
    weight = _HIST_TAMED_MAX_WEIGHT_PCT if above else _HIST_TAMED_WEAK_WEIGHT_PCT
    return [dict(stock_code=code, strategy_key="tamed_leader", score=float(value),
                 close=float(pool.at[code, "close"]), slot_weight_pct=weight)
            for code, value in score.nlargest(8).items()]


def _auction(candidates, snapshot, day, entry, breadth):
    """Freeze the affordable short list first. An auction failure never promotes a reserve."""
    import math
    passed = []
    for track in candidates:
        picked = 0
        for item in track:
            key, code = item["strategy_key"], item["stock_code"]
            if key == "tamed_leader":
                is20 = not bool(snapshot.at[code, "is_main"])
                gap_up = _HIST_TAMED_GAP_UP_20_PCT if is20 else _HIST_TAMED_GAP_UP_10_PCT
                gap_dn = _HIST_TAMED_GAP_DOWN_PCT
                budget = plan.ACCOUNT_CAPITAL_YUAN * float(item.get("slot_weight_pct") or _HIST_TAMED_MAX_WEIGHT_PCT) / 100.0
                limit_px = math.floor((float(item["close"]) * (1.0 + gap_up / 100.0) - 1e-9) * 100.0) / 100.0
                shares = int(budget // (limit_px * 100.0)) * 100 if limit_px > 0 and can_buy(code) else 0
                if shares <= 0:
                    continue
                req_up, max_up, max_picks = None, None, 1
            else:
                terms = plan.build_operation_plan(item, signal_date=day, buy_date=entry, sell_date="", rank=picked + 1)
                if terms["shares"] <= 0:
                    continue
                req_up, max_up = terms["requires_market_open_up_pct"], terms["max_market_open_up_pct"]
                gap_up, gap_dn = terms["gap_up_skip_pct"], terms["gap_down_skip_pct"]
                max_picks = plan.STRATEGIES[key]["max_picks"]
            picked += 1
            gap = snapshot.at[code, "gap"]
            if np.isfinite(gap):
                outcome, _ = plan.auction_gate(
                    round(float(gap), 8), at_limit=gap >= (9.5 if snapshot.at[code, "is_main"] else 19.5),
                    requires_market_open_up_pct=req_up,
                    max_market_open_up_pct=max_up, market_open_up_pct=breadth,
                    gap_up_skip_pct=gap_up, gap_down_skip_pct=gap_dn)
                if outcome == "EXECUTABLE":
                    passed.append((key, code, item["score"]))
            if picked >= max_picks:
                break
    return passed


def _opening_watch(s, breadth, median_gap):
    """An opening-strength diagnostic for the flow-backed watch list, not a reversal signal."""
    if s.empty or breadth < 58 or median_gap < .35:
        return []
    sector_returns = s.gap.groupby(s.industry).mean()
    leaders = set(sector_returns[sector_returns >= 1].nlargest(2).index)
    pool = plan._filter(s, 0, 6.5, 2e8, inds=leaders, ret10_hi=12)
    score = pool.cf5_ratio * .6 + pool.main_net_inflow / pool.amount * 40
    return [(code, float(value)) for code, value in score.nlargest(5).items() if 0 <= pool.at[code, "gap"] < 6.5]


def paper_signals(engine, daily, sessions, sectors, shares, start, last_signal):
    """Reuse frozen Daily matrices only. No current snapshots or account queries."""
    from server.engine.causal_research import _apply, _asof_events

    days = list(sessions)
    if days != sorted(set(days)) or daily.dates != {day: i for i, day in enumerate(days)}:
        raise ValueError("paper research calendar differs from daily evidence")
    first = max(22, np.searchsorted(days, start))
    end = min(len(days), np.searchsorted(days, last_signal, side="right") + 1)
    if end <= first:
        return dict(signals=[], coverage=[], inventory=_inventory([], []))
    codes, data = daily.codes, daily.data
    names = np.asarray(list(codes), dtype=str)
    buyable = np.array([can_buy(code) for code in names], dtype=bool)
    op, high, low, close, previous, amount, flow, available = (data[k] for k in
        ("open", "high", "low", "close", "pre_close", "amount", "flow", "available"))
    valid = data["price_history"]
    regular = data["regular_history"] & (data["regular_history"].cumsum(axis=0) > 5)
    main = np.char.startswith(names, "00") | np.char.startswith(names, "60")
    continuous = np.abs(close[:-1] - previous[1:]) <= .005
    with np.errstate(divide="ignore", invalid="ignore"):
        change = np.where(valid, (close / previous - 1) * 100, np.nan).round(8)
        ret10 = np.where(valid[10:] & valid[:-10], (close[10:] / close[:-10] - 1) * 100, np.nan)
    market = _market(change, amount, regular, ret10, max(0, first - 20), end - 1)
    band = np.where(main, 9.5, 19.5)
    industry = np.full(len(names), "", object)
    effective = [""] * len(names)
    updates = _asof_events(sectors.dropna(subset=["available", "effective"]).fillna({"value": ""}), days, codes)
    signals, coverage = [], []
    for n, entry in enumerate(days[:end]):
        _apply(updates, n, industry, effective)
        if n < first:
            continue
        i, day = n - 1, days[n - 1]
        known = regular[i] & valid[n - 20:n].all(axis=0) & continuous[n - 20:i].all(axis=0)
        opening = data.get("auction_open", op)[n]
        auction = (opening > 0) & (previous[n] > 0) & ~data["excluded"][n] & continuous[i]
        gap = (np.divide(opening, previous[n], out=np.full(len(names), np.nan), where=auction) * 100 - 100).round(8)
        cutoff = int(entry.replace("-", "") + "092600")
        observed = available[n - 5:n]
        flows = np.where((observed >= 10**13) & (observed < cutoff) & np.isfinite(flow[n - 5:n]),
                         flow[n - 5:n], np.nan)
        priced = close[i] > 0
        sufficient, _ = plan.flow_coverage_sufficient(int((np.isfinite(flows[-1]) & priced).sum()), int(priced.sum()))
        ago = (pd.Timestamp(day) - pd.Timedelta(days=7)).date().isoformat()
        sector = np.where(np.asarray(effective) >= ago, industry, "")
        classified = ~np.isin(sector, ("", "其他", "未知"))
        bench = market[n - 20:n, 0]
        ready = sufficient and np.isfinite(bench).all()
        base = known & np.isfinite(flows).all(axis=0) & ready
        # The other tracks already require main-board codes. Keep all codes in the radar.
        leader = (buyable & known & valid[n - 22:n].all(axis=0) & continuous[n - 22:i].all(axis=0)
                  & np.isfinite(flows[-1]) & ready)
        thematic = base & classified
        mixed = (base & main) | leader

        def count(mask):
            return int((mask & auction).sum())

        breadth_mask = regular[i] & auction
        if breadth_mask.sum() * 2 <= regular[i].sum():
            coverage.append(dict(date=entry, **dict.fromkeys(PAPER_POLICIES, 0)))
            continue
        coverage.append(dict(date=entry, PLANB_ICE_R=count(base & main), PLANB_MAIN_R=count(thematic & main),
                             PLANB_TAMED_R=count(leader), PLANB_BLEND_R=count(mixed), ARENA_A_R=count(mixed),
                             ARENA_B_WATCH_R=count(thematic & main), ARENA_C_R=count(mixed)))
        if not ready or not (mixed & auction).any():
            continue
        index = np.cumprod(1 + bench / 100)
        above = index[-1] >= index.mean()
        crash = (index[-1] / index[-11] - 1) * 100 <= plan.CRASH_LOCK_RET10_PCT
        up, hud = market[i, 1:]
        ice = (up < plan.ICEPOINT_UP_MAX_PCT and hud < plan.ICEPOINT_HUD_UP_MAX_PCT
               and market[i - 1, 1] < plan.ICEPOINT_PREV1_UP_MAX_PCT)
        breadth = float((gap[breadth_mask] > 0).mean() * 100)
        down = int((regular[i] & (change[i] <= -band)).sum())
        selected = np.flatnonzero(known)
        c = close[i, selected]
        width = high[i, selected] - low[i, selected]
        pos = np.divide(c - low[i, selected], width, out=np.ones(len(c)), where=width > 0)
        totals = amount[n - 5:n, selected].sum(axis=0)
        net = flows[:, selected].sum(axis=0)
        ma60 = np.full(len(c), np.nan)
        if n >= 60:
            full = valid[n - 60:n, selected].all(axis=0) & continuous[n - 60:i, selected].all(axis=0)
            ma60 = np.where(full, close[n - 60:n, selected].mean(axis=0), np.nan)
        history = close[i - 21:i - 19, selected]
        ret20 = np.divide(close[i - 1:i + 1, selected], history,
                          out=np.full(history.shape, np.nan), where=history > 0) * 100 - 100
        s = pd.DataFrame(dict(
            name=names[selected], industry=sector[selected], is_main=main[selected], close=c,
            high=high[i, selected], low=low[i, selected], close_pos=pos,
            is_zt=change[i, selected] >= band[selected], change_pct=change[i, selected], amount=amount[i, selected],
            ma5=close[n - 5:n, selected].mean(axis=0), ma20=close[n - 20:n, selected].mean(axis=0), ma60=ma60,
            amt5=totals / 5, vol_ratio5=amount[i, selected] * 5 / totals,
            ret10_prev=ret10[i - 11, selected], ret20_prev=ret20[0], ret20=ret20[1],
            dist_hi20=(c / high[n - 20:n, selected].max(axis=0) - 1) * 100,
            vol20=change[n - 20:n, selected].std(axis=0, ddof=1),
            main_net_inflow=flows[-1, selected], cf5=net, cf5_ratio=net / totals * 100, gap=gap[selected],
        ), index=names[selected])
        sectors_today = s.loc[classified[selected]]
        recent = pd.DataFrame(change[n - 3:n, selected].T, index=s.index)
        active = _mainlines(sectors_today, (index[-1] - 1) * 100, recent.loc[sectors_today.index])
        tracks = []
        if not crash:
            if ice:
                tracks.append(plan._ranked(plan._filter(s, .3, 5.5, 1.5e8, ret10_lo=-6), "icepoint", 12))
            if active:
                tracks.append(plan._ranked(plan._filter(s, 0, 6.5, 2e8, inds=active, ret10_hi=12),
                                           "domestic_mainline", 12))
            if down < _HIST_TAMED_CRASH_DT_MIN:
                tracks.append(_tamed(s.loc[leader[selected]], above))
        passed = _auction(tracks, s, day, entry, breadth)
        picks = {"ARENA_B_WATCH_R": _opening_watch(sectors_today, breadth, np.median(gap[breadth_mask]))}
        for track, key in (("icepoint", "PLANB_ICE_R"), ("domestic_mainline", "PLANB_MAIN_R"),
                           ("tamed_leader", "PLANB_TAMED_R")):
            picks[key] = [(code, score) for branch, code, score in passed if branch == track]
        combined = {}
        for _, code, score in passed:
            combined.setdefault(code, score)
        picks["PLANB_BLEND_R"] = picks["ARENA_A_R"] = list(combined.items())
        picks["ARENA_C_R"] = [(code, score) for code, score in combined.items()
                              if above and 0 < s.at[code, "vol20"] <= 3.5]
        for weapon, ranked in picks.items():
            for code, score in ranked[:2]:
                signals.append(dict(date=entry, signal_date=day, code=code, weapon=weapon,
                                    industry=str(s.at[code, "industry"]), score=float(score)))
    return dict(signals=signals, coverage=coverage, inventory=_inventory(signals, coverage))
