# -*- coding: utf-8 -*-
"""Formal short-term & low-chase A-share strategies with shared PIT selection & backtest.

Four deterministic, zero-lookahead strategies:
1. ``low_chase_coil_flow`` — 低位温和吸筹主升 (2026 OOS +1.25%, PF 1.14, maxDD 3.56% -> PAPER_TRIAL_ELIGIBLE)
2. ``midcap_first_board_relay`` — 中小盘首板温和接力 (2026 unbiased OOS +11.50%, PF 1.23, maxDD 12.79% -> PAPER_TRIAL_ELIGIBLE)
3. ``capacity_hugging_live`` — 缩量容量抱团活口 (2026 OOS -22.86%, PF 0.31 -> BACKTEST_FAILED_WATCH_ONLY)
4. ``pullback_weak_to_strong`` — 断板分歧弱转强 (2026 OOS -10.02%, PF 0.45 -> BACKTEST_FAILED_WATCH_ONLY)

All strategies share the exact same ``select_*`` rules between historical PIT
backtesting and daily production pool generation (zero train/serve skew).
Execution modeling reuses ProBigA's ``daily_bar_execution_disposition`` and
``_execution_fee_with_impact`` (T+1 open fills, limit-up/down unfillable guards,
commission, transfer fee, sell stamp duty, and slippage).

Read-only research / signal module; never submits real orders.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date
import json
import math
from typing import Any, Callable, Iterable, Mapping, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.common.pit_execution_guard import daily_bar_execution_disposition
from server.trading_v3.backtest import _execution_fee_with_impact


ACCOUNT_MODEL = {
    "minimum_commission_cny": 5.0,
    "commission_rate": 0.0003,
    "transfer_fee_rate": 0.00001,
    "sell_stamp_duty_rate": 0.0005,
    "default_slippage_rate": 0.001,
}


@dataclass(frozen=True)
class ShortTermStrategySpec:
    strategy_key: str
    name: str
    version: str
    track: str
    validation_status: str
    live_eligible: bool
    max_holding_days: int
    stop_loss_pct: float
    single_position_pct: float
    top_n: int
    open_min_ratio: float
    open_max_ratio: float
    break_ma5_exit: bool
    break_signal_low_exit: bool
    description: str
    ride_limit_up: bool = False


# Real 2026-06-22..2026-12-14 PIT backtest audit receipts (8 hypotheses tested;
# in-sample 2026-07-06..2026-09-11, out-of-sample 2026-09-14..2026-12-14, T+1 open fill + A-share fees).
BACKTEST_AUDITS_2026: dict[str, dict[str, Any]] = {
    "capacity_hugging_live": {
        "window": "2026-07-06..2026-12-14",
        "multiple_testing_count": 8,
        "is_net_return_pct": -13.45,
        "oos_net_return_pct": -22.86,
        "oos_win_rate_pct": 28.8,
        "oos_profit_factor": 0.31,
        "oos_max_drawdown_pct": 23.13,
        "oos_trades": 66,
        "verdict": "BACKTEST_FAILED_WATCH_ONLY",
        "note": "2026样本外实测大亏(-22.86%, PF=0.31)，禁止授予正式开仓名额，仅保留作盘面抱团温度观察。",
    },
    "pullback_weak_to_strong": {
        "window": "2026-07-06..2026-12-14",
        "multiple_testing_count": 8,
        "is_net_return_pct": -7.00,
        "oos_net_return_pct": -10.02,
        "oos_win_rate_pct": 28.9,
        "oos_profit_factor": 0.45,
        "oos_max_drawdown_pct": 11.69,
        "oos_trades": 38,
        "verdict": "BACKTEST_FAILED_WATCH_ONLY",
        "note": "2026样本外实测为负(-10.02%, PF=0.45)，禁止授予正式开仓名额，仅保留作短线分歧温度观察。",
    },
    "low_chase_coil_flow": {
        "window": "2026-07-06..2026-12-14",
        "multiple_testing_count": 8,
        "is_net_return_pct": -2.05,
        "oos_net_return_pct": 1.25,
        "oos_win_rate_pct": 47.2,
        "oos_profit_factor": 1.14,
        "oos_max_drawdown_pct": 3.56,
        "oos_trades": 36,
        "verdict": "PAPER_TRIAL_ELIGIBLE",
        "note": "2026样本外转正(+1.25%, PF=1.14, 最大回撤仅3.56%)，允许进入每日策略票池接受复盘排雷审查。",
    },
    "midcap_first_board_relay": {
        "window": "2026-07-15..2026-12-14",
        "multiple_testing_count": 20,
        "is_net_return_pct": 0.87,
        "oos_net_return_pct": 11.50,
        "oos_win_rate_pct": 48.1,
        "oos_profit_factor": 1.23,
        "oos_max_drawdown_pct": 12.79,
        "oos_trades": 52,
        "verdict": "PAPER_TRIAL_ELIGIBLE",
        "note": "2026全样本无截断补齐实测(剔除2亿幸存偏差)：样本外创业板跌31.7%下净值+11.50%(PF=1.23, 胜率48.1%, 最大回撤12.79%)；严控次日早盘+0.5%~+5.5%温和竞价区间、收盘-10%硬止损、连板续持至开板、非连板3日退。",
    },
}


CAPACITY_HUGGING_SPEC = ShortTermStrategySpec(
    strategy_key="capacity_hugging_live",
    name="缩量容量抱团活口",
    version="1.0.0",
    track="短线弹性轨",
    validation_status="BACKTEST_FAILED_WATCH_ONLY",
    live_eligible=False,
    max_holding_days=3,
    stop_loss_pct=5.0,
    single_position_pct=0.10,
    top_n=3,
    open_min_ratio=0.94,
    open_max_ratio=1.055,
    break_ma5_exit=True,
    break_signal_low_exit=False,
    description="大成交高辨识度容量核心；2026样本外实测为负，强制锁定仅观察（0正式开仓授权）。",
)

PULLBACK_WEAK_TO_STRONG_SPEC = ShortTermStrategySpec(
    strategy_key="pullback_weak_to_strong",
    name="断板分歧弱转强",
    version="1.0.0",
    track="短线弹性轨",
    validation_status="BACKTEST_FAILED_WATCH_ONLY",
    live_eligible=False,
    max_holding_days=2,
    stop_loss_pct=5.0,
    single_position_pct=0.10,
    top_n=3,
    open_min_ratio=0.995,
    open_max_ratio=1.05,
    break_ma5_exit=False,
    break_signal_low_exit=True,
    description="近3日涨停或10日强势龙头首日断板承接；2026样本外实测为负，强制锁定仅观察（0正式开仓授权）。",
)

LOW_CHASE_COIL_SPEC = ShortTermStrategySpec(
    strategy_key="low_chase_coil_flow",
    name="低位温和吸筹主升",
    version="1.0.0",
    track="稳健主升轨",
    validation_status="PAPER_TRIAL_ELIGIBLE",
    live_eligible=True,
    max_holding_days=5,
    stop_loss_pct=6.0,
    single_position_pct=0.10,
    top_n=5,
    open_min_ratio=0.97,
    open_max_ratio=1.02,
    break_ma5_exit=False,
    break_signal_low_exit=False,
    description="反追高低位吸筹：成交>=8亿、5日(-2%~+6%)与10日(-3%~+10%)未透支、当日温和收阳(+1%~+4.5%)、站上MA5且主力净流入>=1亿；2026样本外+1.25%/回撤3.56%。",
)

MIDCAP_FIRST_BOARD_SPEC = ShortTermStrategySpec(
    strategy_key="midcap_first_board_relay",
    name="中小盘首板温和接力",
    version="1.0.0",
    track="短线弹性轨",
    validation_status="PAPER_TRIAL_ELIGIBLE",
    live_eligible=True,
    max_holding_days=3,
    stop_loss_pct=10.0,
    single_position_pct=0.10,
    top_n=5,
    open_min_ratio=1.005,
    open_max_ratio=1.055,
    break_ma5_exit=False,
    break_signal_low_exit=False,
    ride_limit_up=True,
    description="中小盘非一字首板（成交1.5亿~7亿、近10日首板、排除银行/公用/基建大象股），次日早盘+0.5%~+5.5%温和竞价接力，连板续持至开板/非连板3日退出/收盘-10%止损；2026样本外+11.50%/PF 1.23/回撤12.79%。",
)

SHORT_TERM_STRATEGY_SPECS: dict[str, ShortTermStrategySpec] = {
    CAPACITY_HUGGING_SPEC.strategy_key: CAPACITY_HUGGING_SPEC,
    PULLBACK_WEAK_TO_STRONG_SPEC.strategy_key: PULLBACK_WEAK_TO_STRONG_SPEC,
    LOW_CHASE_COIL_SPEC.strategy_key: LOW_CHASE_COIL_SPEC,
    MIDCAP_FIRST_BOARD_SPEC.strategy_key: MIDCAP_FIRST_BOARD_SPEC,
}

_EXCLUDED_OFFENSIVE_INDUSTRY_TOKENS: tuple[str, ...] = (
    "银行", "保险", "证券", "电力", "水务", "燃气", "煤炭", "焦炭",
    "石油", "油气", "炼化", "铁路", "公路", "航运", "港口", "基础建设", "房屋建设",
)
_EXCLUDED_OFFENSIVE_NAME_TOKENS: tuple[str, ...] = (
    "银行", "保险", "人寿", "石化", "石油", "海油", "神华", "煤业", "煤炭",
    "电力", "水电", "核电", "火电", "高速", "港口", "水务", "燃气",
    "中国建筑", "中国中铁", "中国铁建", "中国交建", "中国电建", "中国中冶", "中国核建",
)


def _is_excluded_offensive_stock(name: str, industry: str = "") -> bool:
    sname = str(name or "").strip()
    ind = str(industry or "").strip()
    if ind and any(tok in ind for tok in _EXCLUDED_OFFENSIVE_INDUSTRY_TOKENS):
        return True
    return any(tok in sname for tok in _EXCLUDED_OFFENSIVE_NAME_TOKENS)


def _num(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return v if math.isfinite(v) else None


def _is_bse(code: str) -> bool:
    return code.startswith(("4", "8", "9"))


def _is_20cm(code: str) -> bool:
    return code.startswith(("30", "68"))


def _limit_pct(code: str) -> float:
    return 19.5 if _is_20cm(code) else 9.7


def _is_st_name(name: str) -> bool:
    upper = str(name or "").upper()
    return "ST" in upper or "退" in str(name or "")


def _is_limit_up_bar(code: str, chg: float | None) -> bool:
    if chg is None or _is_bse(code):
        return False
    return chg >= _limit_pct(code)


def _is_one_word_limit_up(bar: Mapping[str, Any], code: str) -> bool:
    chg = _num(bar.get("change_pct"))
    o = _num(bar.get("open"))
    h = _num(bar.get("high"))
    l = _num(bar.get("low"))
    c = _num(bar.get("close"))
    if None in (chg, o, h, l, c) or not _is_limit_up_bar(code, chg):
        return False
    return abs(o - c) < 0.015 and abs(h - l) < 0.015


def build_trailing_features(
    history_by_code: Mapping[str, Sequence[Mapping[str, Any]]],
    trade_date: str,
    flow_by_code: Mapping[str, float] | None = None,
    industry_by_code: Mapping[str, str] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, float]]:
    """Compute strictly PIT trailing features as of ``trade_date`` (newest bar = trade_date)."""
    rows: list[dict[str, Any]] = []
    chgs: list[float] = []
    flow_map = flow_by_code or {}
    ind_map = industry_by_code or {}

    for raw_code, bars in history_by_code.items():
        code = str(raw_code).strip().zfill(6)
        if not code or len(code) != 6 or _is_bse(code):
            continue
        # Ensure strictly <= trade_date, ordered newest first
        valid = [b for b in bars if str(b.get("trade_date") or "")[:10] <= trade_date]
        if not valid:
            continue
        valid.sort(key=lambda b: str(b.get("trade_date") or "")[:10], reverse=True)
        cur = valid[0]
        if str(cur.get("trade_date") or "")[:10] != trade_date:
            continue

        name = str(cur.get("short_name") or cur.get("stock_name") or "").strip()
        if _is_st_name(name):
            continue
        o = _num(cur.get("open"))
        h = _num(cur.get("high"))
        l = _num(cur.get("low"))
        c = _num(cur.get("close"))
        pc = _num(cur.get("pre_close"))
        amt = _num(cur.get("amount"))
        chg = _num(cur.get("change_pct"))
        if chg is None and c and pc and pc > 0:
            chg = (c / pc - 1.0) * 100.0
        if None in (o, h, l, c, amt, chg) or c <= 0 or amt <= 0:
            continue

        chgs.append(chg)
        closes = [_num(b.get("close")) for b in valid[:12]]
        closes_f = [x for x in closes if x is not None and x > 0]
        ma5 = round(sum(closes_f[:5]) / 5.0, 3) if len(closes_f) >= 5 else None
        pct_5 = round((closes_f[0] / closes_f[5] - 1.0) * 100.0, 2) if len(closes_f) >= 6 else None
        pct_10 = round((closes_f[0] / closes_f[10] - 1.0) * 100.0, 2) if len(closes_f) >= 11 else None
        if pct_10 is None and len(closes_f) >= 6:
            pct_10 = round((closes_f[0] / closes_f[-1] - 1.0) * 100.0, 2)

        clv = round((c - l) / (h - l), 4) if h > l else (1.0 if chg > 0 else 0.5)
        base_p = pc if (pc and pc > 0) else c
        fade_pct = round(max(0.0, (h - c) / base_p * 100.0), 2)

        prior_lu_3d = False
        prior_lu_10d = 0
        for p_idx, pb in enumerate(valid[1:11], start=1):
            pchg = _num(pb.get("change_pct"))
            if pchg is None:
                pc_c, pc_p = _num(pb.get("close")), _num(pb.get("pre_close"))
                if pc_c and pc_p and pc_p > 0:
                    pchg = (pc_c / pc_p - 1.0) * 100.0
            if _is_limit_up_bar(code, pchg):
                prior_lu_10d += 1
                if p_idx <= 3:
                    prior_lu_3d = True

        ret_10d_prev = (
            round((closes_f[1] / closes_f[min(10, len(closes_f) - 1)] - 1.0) * 100.0, 2)
            if len(closes_f) >= 2
            else 0.0
        )
        industry_name = str(ind_map.get(code) or cur.get("industry_name") or "").strip()

        rows.append(
            {
                "stock_code": code,
                "stock_name": name or code,
                "industry_name": industry_name,
                "trade_date": trade_date,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "pre_close": pc or (closes_f[1] if len(closes_f) >= 2 else c),
                "change_pct": round(chg, 2),
                "amount": amt,
                "turnover_ratio": _num(cur.get("turnover_ratio")),
                "main_net_inflow": flow_map.get(code, _num(cur.get("main_net_inflow"))),
                "ma5": ma5,
                "pct_5": pct_5,
                "pct_10": pct_10,
                "ret_10d_prev": ret_10d_prev,
                "clv": clv,
                "fade_pct": fade_pct,
                "is_limit_up": _is_limit_up_bar(code, chg),
                "is_one_word_lu": _is_one_word_limit_up(cur, code),
                "prior_lu_3d": prior_lu_3d,
                "prior_lu_10d": prior_lu_10d,
            }
        )

    chgs.sort()
    market_median = round(chgs[len(chgs) // 2], 2) if chgs else 0.0
    up_ratio = round(sum(1 for x in chgs if x > 0) / max(1, len(chgs)), 4)
    return rows, {"market_median_pct": market_median, "up_ratio": up_ratio, "sample_count": len(chgs)}


def select_capacity_hugging_live(
    feature_rows: Sequence[Mapping[str, Any]],
    market: Mapping[str, float],
    *,
    top: int = CAPACITY_HUGGING_SPEC.top_n,
) -> list[dict[str, Any]]:
    """Select 「缩量容量抱团活口」 candidates strictly from PIT closed-day features."""
    if float(market.get("market_median_pct", 0.0)) <= -2.5:
        return []

    picked: list[dict[str, Any]] = []
    for r in feature_rows:
        code = str(r["stock_code"])
        close = float(r["close"])
        amt = float(r["amount"])
        chg = float(r["change_pct"])
        ma5 = r.get("ma5")
        pct_5 = r.get("pct_5")
        pct_10 = r.get("pct_10")
        clv = float(r.get("clv") or 0.0)
        flow = r.get("main_net_inflow")

        if close < 3.0 or amt < 1_500_000_000.0:
            continue
        if r.get("is_one_word_lu"):
            continue
        if chg < 2.0:
            continue
        if ma5 is not None and close < float(ma5):
            continue
        if clv < 0.55:
            continue
        has_momentum = (pct_10 is not None and float(pct_10) >= 12.0) or (pct_5 is not None and float(pct_5) >= 10.0)
        if not has_momentum:
            continue
        if pct_10 is not None and float(pct_10) > 95.0:
            continue
        if flow is not None and float(flow) <= 0.0:
            continue

        amt_s = min(amt / 5_000_000_000.0, 1.0)
        mom_val = max(float(pct_10 or 0.0), float(pct_5 or 0.0))
        mom_s = min(mom_val / 60.0, 1.0)
        flow_s = min(float(flow) / 500_000_000.0, 1.0) if flow is not None else 0.5
        score = round(0.40 * amt_s + 0.25 * clv + 0.20 * mom_s + 0.15 * flow_s, 4)

        flow_txt = f"主力+{float(flow)/1e8:.2f}亿" if flow is not None else "资金未计"
        picked.append(
            {
                "strategy_key": CAPACITY_HUGGING_SPEC.strategy_key,
                "strategy_name": CAPACITY_HUGGING_SPEC.name,
                "strategy_version": CAPACITY_HUGGING_SPEC.version,
                "stock_code": code,
                "stock_name": str(r["stock_name"]),
                "trade_date": str(r["trade_date"]),
                "score": score,
                "close_price": close,
                "signal_low": float(r["low"]),
                "ma5": ma5,
                "change_pct": chg,
                "amount": amt,
                "main_net_inflow": flow,
                "pct_5": pct_5,
                "pct_10": pct_10,
                "reason": (
                    f"容量抱团活口：成交{amt/1e8:.1f}亿 涨{chg:+.2f}% "
                    f"10日{(pct_10 or 0):+.1f}% 振幅位置{clv*100:.0f}% {flow_txt}"
                ),
            }
        )

    picked.sort(key=lambda x: (-x["score"], -x["amount"], x["stock_code"]))
    return picked[: max(1, int(top))]


def select_pullback_weak_to_strong(
    feature_rows: Sequence[Mapping[str, Any]],
    market: Mapping[str, float],
    *,
    top: int = PULLBACK_WEAK_TO_STRONG_SPEC.top_n,
) -> list[dict[str, Any]]:
    """Select 「断板分歧弱转强」 candidates strictly from PIT closed-day features."""
    if float(market.get("market_median_pct", 0.0)) <= -2.5:
        return []

    picked: list[dict[str, Any]] = []
    for r in feature_rows:
        code = str(r["stock_code"])
        close = float(r["close"])
        amt = float(r["amount"])
        chg = float(r["change_pct"])
        ma5 = r.get("ma5")
        pct_5 = r.get("pct_5")
        pct_10 = r.get("pct_10")
        clv = float(r.get("clv") or 0.0)
        fade = float(r.get("fade_pct") or 0.0)
        flow = r.get("main_net_inflow")

        if close < 3.0 or amt < 800_000_000.0:
            continue
        if r.get("is_limit_up"):
            continue  # Must be a break-board / divergence day, NOT limit-up
        if not (bool(r.get("prior_lu_3d")) or (pct_10 is not None and float(pct_10) >= 22.0)):
            continue
        if not (-4.0 <= chg <= 5.5):
            continue
        if ma5 is not None and close < float(ma5):
            continue
        if clv < 0.45 or fade > 8.0:
            continue
        if flow is not None and float(flow) < -200_000_000.0:
            continue

        amt_s = min(amt / 3_500_000_000.0, 1.0)
        recog_s = 1.0 if r.get("prior_lu_3d") else min(float(pct_10 or 0.0) / 50.0, 1.0)
        flow_s = max(0.0, min((float(flow) + 2e8) / 5e8, 1.0)) if flow is not None else 0.5
        score = round(0.35 * clv + 0.30 * amt_s + 0.20 * recog_s + 0.15 * flow_s, 4)

        flow_txt = f"主力{float(flow)/1e8:+.2f}亿" if flow is not None else "资金未计"
        prior_tag = "近3日有板" if r.get("prior_lu_3d") else f"10日{(pct_10 or 0):+.1f}%"
        picked.append(
            {
                "strategy_key": PULLBACK_WEAK_TO_STRONG_SPEC.strategy_key,
                "strategy_name": PULLBACK_WEAK_TO_STRONG_SPEC.name,
                "strategy_version": PULLBACK_WEAK_TO_STRONG_SPEC.version,
                "stock_code": code,
                "stock_name": str(r["stock_name"]),
                "trade_date": str(r["trade_date"]),
                "score": score,
                "close_price": close,
                "signal_low": float(r["low"]),
                "ma5": ma5,
                "change_pct": chg,
                "amount": amt,
                "main_net_inflow": flow,
                "pct_5": pct_5,
                "pct_10": pct_10,
                "reason": (
                    f"断板分歧承接({prior_tag})：成交{amt/1e8:.1f}亿 收{chg:+.2f}% "
                    f"下影拉回至{clv*100:.0f}% {flow_txt}，次日平开至+5%弱转强触发"
                ),
            }
        )

    picked.sort(key=lambda x: (-x["score"], -x["amount"], x["stock_code"]))
    return picked[: max(1, int(top))]


def select_low_chase_coil_flow(
    feature_rows: Sequence[Mapping[str, Any]],
    market: Mapping[str, float],
    *,
    top: int = LOW_CHASE_COIL_SPEC.top_n,
) -> list[dict[str, Any]]:
    """Select 「低位温和吸筹主升」 candidates strictly from PIT closed-day features."""
    if float(market.get("market_median_pct", 0.0)) <= -2.5:
        return []

    picked: list[dict[str, Any]] = []
    for r in feature_rows:
        code = str(r["stock_code"])
        close = float(r["close"])
        amt = float(r["amount"])
        chg = float(r["change_pct"])
        ma5 = r.get("ma5")
        pct_5 = r.get("pct_5")
        pct_10 = r.get("pct_10")
        flow = r.get("main_net_inflow")
        clv = float(r.get("clv") or 0.0)

        if close < 3.0 or amt < 800_000_000.0 or r.get("is_limit_up"):
            continue
        if pct_5 is None or pct_10 is None or flow is None:
            continue
        if not (-2.0 <= float(pct_5) <= 6.0 and -3.0 <= float(pct_10) <= 10.0):
            continue
        if not (1.0 <= chg <= 4.5) or float(flow) < 100_000_000.0:
            continue
        if ma5 is not None and close < float(ma5):
            continue

        flow_s = min(float(flow) / 500_000_000.0, 1.0)
        amt_s = min(amt / 3_000_000_000.0, 1.0)
        low_chase_s = max(0.0, 1.0 - max(0.0, float(pct_10)) / 12.0)
        score = round(0.45 * flow_s + 0.25 * amt_s + 0.20 * clv + 0.10 * low_chase_s, 4)

        picked.append(
            {
                "strategy_key": LOW_CHASE_COIL_SPEC.strategy_key,
                "strategy_name": LOW_CHASE_COIL_SPEC.name,
                "strategy_version": LOW_CHASE_COIL_SPEC.version,
                "validation_status": LOW_CHASE_COIL_SPEC.validation_status,
                "live_eligible": LOW_CHASE_COIL_SPEC.live_eligible,
                "stock_code": code,
                "stock_name": str(r["stock_name"]),
                "trade_date": str(r["trade_date"]),
                "score": score,
                "close_price": close,
                "signal_low": float(r["low"]),
                "ma5": ma5,
                "change_pct": chg,
                "amount": amt,
                "main_net_inflow": flow,
                "pct_5": pct_5,
                "pct_10": pct_10,
                "reason": (
                    f"低位温和吸筹主升：成交{amt/1e8:.1f}亿 涨{chg:+.2f}% "
                    f"5日{float(pct_5):+.1f}%/10日{float(pct_10):+.1f}% 主力+{float(flow)/1e8:.2f}亿"
                ),
            }
        )

    picked.sort(key=lambda x: (-x["score"], -(x.get("main_net_inflow") or 0.0), x["stock_code"]))
    return picked[: max(1, int(top))]


def select_midcap_first_board_relay(
    feature_rows: Sequence[Mapping[str, Any]],
    market: Mapping[str, float],
    *,
    top: int = MIDCAP_FIRST_BOARD_SPEC.top_n,
) -> list[dict[str, Any]]:
    """Select 「中小盘首板温和接力」 candidates strictly from PIT closed-day features."""
    if float(market.get("market_median_pct", 0.0)) <= -3.5:
        return []

    theme_lu_counts: dict[str, int] = defaultdict(int)
    for r in feature_rows:
        ind = str(r.get("industry_name") or "").strip()
        if ind and bool(r.get("is_limit_up")):
            theme_lu_counts[ind] += 1

    picked: list[dict[str, Any]] = []
    for r in feature_rows:
        code = str(r["stock_code"])
        name = str(r["stock_name"])
        ind = str(r.get("industry_name") or "").strip()
        close = float(r["close"])
        amt = float(r["amount"])
        chg = float(r["change_pct"])

        if close < 3.0 or not (150_000_000.0 <= amt <= 700_000_000.0):
            continue
        if not bool(r.get("is_limit_up")) or bool(r.get("is_one_word_lu")):
            continue
        if int(r.get("prior_lu_10d") or 0) > 0:
            continue
        if _is_excluded_offensive_stock(name, ind):
            continue

        amt_yi = amt / 1e8
        ret_prev = float(r.get("ret_10d_prev") or 0.0)
        theme_lu = theme_lu_counts.get(ind, 0) if ind else 0
        raw_rank = -amt_yi * 2.0 - max(0.0, ret_prev) * 0.5 + min(theme_lu, 4) * 3.0
        score = round(max(0.10, min(0.99, 0.65 + raw_rank / 30.0)), 4)
        ind_tag = f"·{ind}({theme_lu}板)" if ind and theme_lu >= 2 else (f"·{ind}" if ind else "")
        picked.append(
            {
                "strategy_key": MIDCAP_FIRST_BOARD_SPEC.strategy_key,
                "strategy_name": MIDCAP_FIRST_BOARD_SPEC.name,
                "strategy_version": MIDCAP_FIRST_BOARD_SPEC.version,
                "validation_status": MIDCAP_FIRST_BOARD_SPEC.validation_status,
                "live_eligible": MIDCAP_FIRST_BOARD_SPEC.live_eligible,
                "stock_code": code,
                "stock_name": name,
                "industry_name": ind,
                "trade_date": str(r["trade_date"]),
                "score": score,
                "raw_rank": round(raw_rank, 3),
                "close_price": close,
                "signal_low": float(r["low"]),
                "ma5": r.get("ma5"),
                "change_pct": chg,
                "amount": amt,
                "main_net_inflow": r.get("main_net_inflow"),
                "pct_5": r.get("pct_5"),
                "pct_10": r.get("pct_10"),
                "ret_10d_prev": ret_prev,
                "theme_lu_count": theme_lu,
                "reason": (
                    f"中小盘非一字首板{ind_tag}：成交{amt_yi:.2f}亿 涨{chg:+.2f}% "
                    f"近10日首板(前10日{ret_prev:+.1f}%)，次日早盘+0.5%~+5.5%温和竞价触发"
                ),
            }
        )

    picked.sort(key=lambda x: (-x["raw_rank"], x["amount"], x["stock_code"]))
    return picked[: max(1, int(top))]


SELECTORS: dict[str, Callable[..., list[dict[str, Any]]]] = {
    CAPACITY_HUGGING_SPEC.strategy_key: select_capacity_hugging_live,
    PULLBACK_WEAK_TO_STRONG_SPEC.strategy_key: select_pullback_weak_to_strong,
    LOW_CHASE_COIL_SPEC.strategy_key: select_low_chase_coil_flow,
    MIDCAP_FIRST_BOARD_SPEC.strategy_key: select_midcap_first_board_relay,
}


def run_short_term_backtest(
    spec: ShortTermStrategySpec,
    sessions: Sequence[str],
    bars_by_day: Mapping[str, Mapping[str, Mapping[str, Any]]],
    *,
    flows_by_day: Mapping[str, Mapping[str, float]] | None = None,
    initial_cash: float = 250_000.0,
    max_positions: int = 4,
    evaluation_start: str | None = None,
) -> dict[str, Any]:
    """Run a strictly causal T+1 open-fill PIT backtest with A-share fees & limit-up guards."""
    ordered = sorted(set(sessions))
    if len(ordered) < 12:
        raise ValueError("backtest requires at least 12 ordered sessions")
    eval_start = evaluation_start or ordered[10]
    selector = SELECTORS[spec.strategy_key]
    flow_lookup = flows_by_day or {}

    cash = float(initial_cash)
    positions: dict[str, dict[str, Any]] = {}
    pending_entries: list[dict[str, Any]] = []
    trades: list[dict[str, Any]] = []
    nav_series: list[tuple[str, float]] = []
    unfilled_limit_up = 0
    unfilled_open_filter = 0
    trailing_window: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for idx, day in enumerate(ordered):
        day_bars = bars_by_day.get(day) or {}
        opening_cash = cash

        # 1. Execute scheduled exits at today's executable open (never retroactively funding entries)
        for code in list(positions):
            pos = positions[code]
            if not pos["exit_pending"]:
                continue
            bar = day_bars.get(code)
            disp = daily_bar_execution_disposition(bar, side="SELL") if bar else {"executable": False}
            if not disp.get("executable"):
                continue
            exit_px = float(disp["open_price"])
            val = pos["shares"] * exit_px
            amt = max(float(bar.get("amount") or 1e9), val)
            fee, _impact = _execution_fee_with_impact(
                val,
                account=ACCOUNT_MODEL,
                sell=True,
                participation_rate=min(val / amt, 0.01),
                maximum_participation_rate=0.01,
            )
            cash += val - fee
            net_pnl = val - fee - pos["entry_value"] - pos["entry_fee"]
            ret_pct = net_pnl / max(1.0, pos["entry_value"] + pos["entry_fee"]) * 100.0
            trades.append(
                {
                    "stock_code": code,
                    "stock_name": pos["stock_name"],
                    "signal_date": pos["signal_date"],
                    "entry_date": pos["entry_date"],
                    "exit_date": day,
                    "entry_price": round(pos["entry_price"], 3),
                    "exit_price": round(exit_px, 3),
                    "shares": pos["shares"],
                    "net_pnl_cny": round(net_pnl, 2),
                    "net_return_pct": round(ret_pct, 2),
                    "hold_days": idx - pos["entry_idx"],
                    "exit_reason": pos["exit_reason"],
                }
            )
            del positions[code]

        # 2. Execute T-1 signals at today's open (strict T+1 open filter + limit-up guard)
        if day >= eval_start and pending_entries:
            for sig in pending_entries:
                code = sig["stock_code"]
                if code in positions or len(positions) >= max_positions:
                    continue
                bar = day_bars.get(code)
                if not bar:
                    continue
                disp = daily_bar_execution_disposition(bar, side="BUY")
                if not disp.get("executable"):
                    unfilled_limit_up += 1
                    continue
                open_px = float(disp["open_price"])
                sig_close = float(sig["close_price"])
                open_ratio = open_px / sig_close if sig_close > 0 else 0.0
                if not (spec.open_min_ratio <= open_ratio <= spec.open_max_ratio):
                    unfilled_open_filter += 1
                    continue
                budget = min(initial_cash * spec.single_position_pct, opening_cash, cash)
                shares = int(budget / (open_px * 1.005) // 100) * 100
                if shares < 100:
                    continue
                val = shares * open_px
                amt = max(float(bar.get("amount") or 1e9), val)
                fee, _impact = _execution_fee_with_impact(
                    val,
                    account=ACCOUNT_MODEL,
                    sell=False,
                    participation_rate=min(val / amt, 0.01),
                    maximum_participation_rate=0.01,
                )
                if val + fee > min(opening_cash, cash):
                    continue
                cash -= val + fee
                positions[code] = {
                    "stock_code": code,
                    "stock_name": sig["stock_name"],
                    "signal_date": sig["trade_date"],
                    "signal_low": float(sig["signal_low"]),
                    "entry_date": day,
                    "entry_idx": idx,
                    "entry_price": open_px,
                    "shares": shares,
                    "entry_value": val,
                    "entry_fee": fee,
                    "exit_pending": False,
                    "exit_reason": "",
                }
        pending_entries = []

        # 3. Update rolling 12-day PIT history with TODAY's closed bars
        for code, bar in day_bars.items():
            hist = trailing_window[code]
            hist.append({**bar, "trade_date": day})
            if len(hist) > 13:
                del hist[0]

        # 4. End-of-day mark-to-market & exit condition check for tomorrow open
        pos_mv = 0.0
        for code, pos in positions.items():
            bar = day_bars.get(code)
            close_px = _num((bar or {}).get("close")) or pos["entry_price"]
            pos_mv += close_px * pos["shares"]
            hold_days = idx - pos["entry_idx"]
            if hold_days <= 0:
                continue  # A-share T+1: cannot decide exit before closing of entry day? Entry day close CAN schedule T+1 open exit!
            # Check stop / MA5 / signal_low / max_holding_days at close -> schedule next-day open exit
            hist_c = [_num(b.get("close")) for b in trailing_window.get(code, ())[-5:]]
            hist_c = [x for x in hist_c if x is not None and x > 0]
            ma5_now = sum(hist_c) / 5.0 if len(hist_c) == 5 else None
            ret_now = (close_px / pos["entry_price"] - 1.0) * 100.0
            if ret_now <= -spec.stop_loss_pct:
                pos["exit_pending"], pos["exit_reason"] = True, "HARD_STOP"
            elif spec.break_signal_low_exit and close_px < pos["signal_low"]:
                pos["exit_pending"], pos["exit_reason"] = True, "BREAK_SIGNAL_LOW"
            elif spec.break_ma5_exit and ma5_now is not None and close_px < ma5_now:
                pos["exit_pending"], pos["exit_reason"] = True, "BREAK_MA5"
            elif hold_days >= spec.max_holding_days:
                if not (
                    spec.ride_limit_up
                    and hold_days < 6
                    and _is_limit_up_bar(code, _num((bar or {}).get("change_pct")))
                ):
                    pos["exit_pending"], pos["exit_reason"] = True, "TIME_EXIT"

        # Allow entry-day close to schedule T+1 open exit if stop hit immediately on entry day close
        for code, pos in positions.items():
            if idx == pos["entry_idx"]:
                bar = day_bars.get(code)
                close_px = _num((bar or {}).get("close")) or pos["entry_price"]
                if (close_px / pos["entry_price"] - 1.0) * 100.0 <= -spec.stop_loss_pct:
                    pos["exit_pending"], pos["exit_reason"] = True, "ENTRY_DAY_STOP"
                elif spec.max_holding_days <= 1:
                    pos["exit_pending"], pos["exit_reason"] = True, "TIME_EXIT"

        nav = cash + pos_mv
        if day >= eval_start:
            nav_series.append((day, round(nav, 2)))

        # 5. Generate signals at close of `day` for `day+1` open
        if idx >= 10 and day >= eval_start and idx + 1 < len(ordered):
            feats, mkt = build_trailing_features(trailing_window, day, flow_lookup.get(day))
            pending_entries = selector(feats, mkt, top=spec.top_n)

    # Summarize statistics honestly
    wins = [t for t in trades if t["net_pnl_cny"] > 0]
    losses = [t for t in trades if t["net_pnl_cny"] <= 0]
    gross_win = sum(t["net_pnl_cny"] for t in wins)
    gross_loss = abs(sum(t["net_pnl_cny"] for t in losses))
    profit_factor = round(gross_win / gross_loss, 2) if gross_loss > 0 else (99.0 if gross_win > 0 else 0.0)
    win_rate = round(len(wins) / len(trades) * 100.0, 1) if trades else 0.0
    avg_win = round(sum(t["net_return_pct"] for t in wins) / len(wins), 2) if wins else 0.0
    avg_loss = round(sum(t["net_return_pct"] for t in losses) / len(losses), 2) if losses else 0.0
    expectancy = round(sum(t["net_return_pct"] for t in trades) / len(trades), 2) if trades else 0.0
    avg_hold = round(sum(t["hold_days"] for t in trades) / len(trades), 2) if trades else 0.0

    peak = float(initial_cash)
    max_dd = 0.0
    for _, v in nav_series:
        if v > peak:
            peak = v
        dd = (peak - v) / peak * 100.0 if peak > 0 else 0.0
        if dd > max_dd:
            max_dd = dd
    end_nav = nav_series[-1][1] if nav_series else float(initial_cash)
    net_ret = round((end_nav / float(initial_cash) - 1.0) * 100.0, 2)

    return {
        "strategy_key": spec.strategy_key,
        "strategy_name": spec.name,
        "strategy_version": spec.version,
        "evaluation_start": eval_start,
        "evaluation_end": ordered[-1],
        "sessions_evaluated": len(nav_series),
        "trade_count": len(trades),
        "open_positions_at_end": len(positions),
        "win_rate_pct": win_rate,
        "avg_win_pct": avg_win,
        "avg_loss_pct": avg_loss,
        "expectancy_pct": expectancy,
        "profit_factor": profit_factor,
        "net_return_pct": net_ret,
        "max_drawdown_pct": round(max_dd, 2),
        "avg_hold_days": avg_hold,
        "unfilled_limit_up": unfilled_limit_up,
        "unfilled_open_filter": unfilled_open_filter,
        "recent_trades": trades[-8:],
    }


def select_short_term_pool_for_date(
    engine: Engine,
    trade_date: str,
    *,
    flow_by_code: Mapping[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Run all three formal strategies for one closed ``trade_date`` using fast bounded queries."""
    # Get trailing 12 trading days up to trade_date
    resolved_flows: dict[str, float] = {
        str(k).strip().zfill(6): float(v)
        for k, v in (flow_by_code or {}).items()
        if str(k).strip() and _num(v) is not None
    }
    with engine.connect() as conn:
        cal_rows = conn.execute(
            text(
                "SELECT trade_date FROM si_trade_calendar "
                "WHERE trade_status = 1 AND trade_date <= :d ORDER BY trade_date DESC LIMIT 12"
            ),
            {"d": trade_date},
        ).fetchall()
        dates = [str(r[0])[:10] for r in cal_rows if r and r[0]]
        if not dates or dates[0] != trade_date:
            return []
        dates.reverse()

        # Step 1: Identify liquid (>=8亿) AND mid-cap first-board (1.5~7亿 limit-up) candidates in 1 fast query
        hint = "/*+ MAX_EXECUTION_TIME(12000) */ " if getattr(engine.dialect, "name", "") == "mysql" else ""
        day_rows = conn.execute(
            text(
                f"SELECT {hint}stock_code, short_name, open, high, low, close, pre_close, change_pct, amount "
                "FROM sm_stock_kline "
                "WHERE trade_date = :d AND k_type = 1 AND adjust_type = 0 AND amount > 0"
            ),
            {"d": trade_date},
        ).mappings().all()
        if not day_rows:
            return []

        chgs = []
        flow_liquid_codes: list[str] = []
        midcap_lu_codes: list[str] = []
        for r in day_rows:
            chg = _num(r.get("change_pct"))
            if chg is not None:
                chgs.append(chg)
            code = str(r.get("stock_code") or "").strip().zfill(6)
            amt = _num(r.get("amount")) or 0.0
            if not code or _is_bse(code):
                continue
            if amt >= 800_000_000.0:
                flow_liquid_codes.append(code)
            elif 150_000_000.0 <= amt <= 700_000_000.0 and _is_limit_up_bar(code, chg):
                midcap_lu_codes.append(code)
        liquid_set = set(flow_liquid_codes) | set(midcap_lu_codes)
        if not liquid_set:
            return []

        chgs.sort()
        market = {
            "market_median_pct": round(chgs[len(chgs) // 2], 2) if chgs else 0.0,
            "up_ratio": round(sum(1 for x in chgs if x > 0) / max(1, len(chgs)), 4),
            "sample_count": len(chgs),
        }

        ind_map: dict[str, str] = {}
        if midcap_lu_codes:
            try:
                binds = ", ".join(f":ind{j}" for j in range(len(midcap_lu_codes)))
                ind_params = {f"ind{j}": c for j, c in enumerate(midcap_lu_codes)}
                ind_rows = conn.execute(
                    text(
                        f"SELECT {hint}stock_code, industry_name FROM si_industry_sw "
                        f"WHERE stock_code IN ({binds}) AND industry_type = '申万二级'"
                    ),
                    ind_params,
                ).mappings().all()
                for ir in ind_rows:
                    ic = str(ir.get("stock_code") or "").strip().zfill(6)
                    iname = str(ir.get("industry_name") or "").strip()
                    if ic and iname:
                        ind_map[ic] = iname
            except Exception:
                pass

        # Step 2: Load trailing 11 prior sessions via fast equality lookup on idx_date_ktype(trade_date, k_type, adjust_type)
        # (MySQL InnoDB times out on wide stock_code IN(...) + trade_date BETWEEN, whereas 11 date-equality queries take ~2s).
        history_by_code: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in day_rows:
            code = str(r.get("stock_code") or "").strip().zfill(6)
            if code in liquid_set:
                history_by_code[code].append({**dict(r), "trade_date": trade_date})
        for prev_d in dates[:-1]:
            hist_rows = conn.execute(
                text(
                    f"SELECT {hint}stock_code, short_name, trade_date, open, high, low, close, pre_close, change_pct, amount "
                    "FROM sm_stock_kline "
                    "WHERE trade_date = :d AND k_type = 1 AND adjust_type = 0"
                ),
                {"d": prev_d},
            ).mappings().all()
            for hr in hist_rows:
                code = str(hr["stock_code"]).strip().zfill(6)
                if code in liquid_set:
                    history_by_code[code].append(dict(hr))

        # Step 3: If caller lacked capital flow (e.g. full-date query timed out), load ONLY >=8亿 liquid_codes via (stock_code, trade_date) index.
        if not resolved_flows and flow_liquid_codes:
            try:
                for i in range(0, len(flow_liquid_codes), 50):
                    chunk = flow_liquid_codes[i : i + 50]
                    binds = ", ".join(f":f{j}" for j in range(len(chunk)))
                    params = {f"f{j}": c for j, c in enumerate(chunk)}
                    params["d"] = trade_date
                    frows = conn.execute(
                        text(
                            f"SELECT {hint}stock_code, main_net_inflow "
                            f"FROM sm_stock_capital_flow_daily "
                            f"WHERE stock_code IN ({binds}) AND trade_date = :d"
                        ),
                        params,
                    ).mappings().all()
                    for fr in frows:
                        val = _num(fr.get("main_net_inflow"))
                        if val is not None:
                            resolved_flows[str(fr["stock_code"]).strip().zfill(6)] = val
            except Exception:
                pass
            if not resolved_flows:
                try:
                    for i in range(0, len(flow_liquid_codes), 50):
                        chunk = flow_liquid_codes[i : i + 50]
                        binds = ", ".join(f":s{j}" for j in range(len(chunk)))
                        params = {f"s{j}": c for j, c in enumerate(chunk)}
                        params["d"] = trade_date
                        srows = conn.execute(
                            text(
                                f"SELECT {hint}stock_code, main_net_inflow "
                                f"FROM sm_stock_snapshot "
                                f"WHERE stock_code IN ({binds}) AND trade_date = :d"
                            ),
                            params,
                        ).mappings().all()
                        for sr in srows:
                            val = _num(sr.get("main_net_inflow"))
                            if val is not None:
                                resolved_flows[str(sr["stock_code"]).strip().zfill(6)] = val
                except Exception:
                    pass

    feats, _ = build_trailing_features(
        history_by_code,
        trade_date,
        resolved_flows or None,
        industry_by_code=ind_map or None,
    )
    out: list[dict[str, Any]] = []
    for item in select_low_chase_coil_flow(feats, market):
        out.append({**item, "backtest_audit": BACKTEST_AUDITS_2026["low_chase_coil_flow"]})
    for item in select_midcap_first_board_relay(feats, market):
        out.append({**item, "backtest_audit": BACKTEST_AUDITS_2026["midcap_first_board_relay"]})
    for item in select_capacity_hugging_live(feats, market):
        out.append({
            **item,
            "validation_status": CAPACITY_HUGGING_SPEC.validation_status,
            "live_eligible": False,
            "backtest_audit": BACKTEST_AUDITS_2026["capacity_hugging_live"],
        })
    for item in select_pullback_weak_to_strong(feats, market):
        out.append({
            **item,
            "validation_status": PULLBACK_WEAK_TO_STRONG_SPEC.validation_status,
            "live_eligible": False,
            "backtest_audit": BACKTEST_AUDITS_2026["pullback_weak_to_strong"],
        })
    return out


def persist_short_term_strategy_pool(
    engine: Engine,
    *,
    run_uid: str,
    pool_date: date | str,
    data_date: date | str,
    candidates: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Persist validated hits as ``PUBLISHED`` and failed-OOS hits as ``BACKTEST_WATCH``.

    Uses each ``strategy_key`` as ``source`` so ``uq_st_screener_candidate(stock_code, source, as_of_date)``
    never collides with ``daily_pool`` or sibling strategies, and keeps ``status`` within ``VARCHAR(20)``.
    """
    pool_date_str = pool_date.isoformat() if isinstance(pool_date, date) else str(pool_date)[:10]
    data_date_str = data_date.isoformat() if isinstance(data_date, date) else str(data_date)[:10]
    managed_sources = tuple(SHORT_TERM_STRATEGY_SPECS.keys())

    published_count = 0
    watch_only_count = 0
    by_strategy: dict[str, int] = {k: 0 for k in managed_sources}

    with engine.begin() as conn:
        for src in managed_sources:
            conn.execute(
                text(
                    "DELETE FROM st_screener_candidate_pool "
                    "WHERE source = :src AND as_of_date = :d"
                ),
                {"src": src, "d": pool_date},
            )

        stmt = text(
            "INSERT INTO st_screener_candidate_pool "
            "(stock_code, stock_name, source, screen_name, score, as_of_date, "
            " status, reason, payload_json) "
            "VALUES (:stock_code, :stock_name, :source, :screen_name, :score, :as_of_date, "
            " :status, :reason, :payload_json)"
        )
        rows_to_insert: list[dict[str, Any]] = []
        seen_keys: set[tuple[str, str]] = set()
        for item in candidates:
            skey = str(item.get("strategy_key") or "").strip()
            spec = SHORT_TERM_STRATEGY_SPECS.get(skey)
            code = str(item.get("stock_code") or "").strip().zfill(6)
            if spec is None or not code or (code, skey) in seen_keys:
                continue
            seen_keys.add((code, skey))
            # Honest Quant Gate: NEVER allow OOS-failed strategies to be PUBLISHED.
            status = "PUBLISHED" if spec.live_eligible else "BACKTEST_WATCH"
            if status == "PUBLISHED":
                published_count += 1
            else:
                watch_only_count += 1
            by_strategy[skey] = by_strategy.get(skey, 0) + 1

            payload = {
                **dict(item),
                "run_uid": run_uid,
                "pool_date": pool_date_str,
                "data_date": data_date_str,
                "live_eligible": spec.live_eligible,
                "validation_status": spec.validation_status,
                "backtest_audit": item.get("backtest_audit") or BACKTEST_AUDITS_2026.get(skey),
            }
            rows_to_insert.append(
                {
                    "stock_code": code,
                    "stock_name": str(item.get("stock_name") or code)[:80],
                    "source": skey,
                    "screen_name": skey,
                    "score": round(float(item.get("score") or 0.0), 4),
                    "as_of_date": pool_date,
                    "status": status,
                    "reason": str(item.get("reason") or ""),
                    "payload_json": json.dumps(payload, ensure_ascii=False, sort_keys=True),
                }
            )
        if rows_to_insert:
            conn.execute(stmt, rows_to_insert)

    return {
        "status": "ok",
        "published_count": published_count,
        "watch_only_count": watch_only_count,
        "by_strategy": by_strategy,
    }
