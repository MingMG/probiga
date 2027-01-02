# -*- coding: utf-8 -*-
"""Unified Four-Lane Strategy Engine, Auction Gate, Handoffs & Fillable Scorecard.

SINGLE authoritative stock-selection engine for ProBigA:
  MarketTruthSnapshot -> strategy_four_lanes -> ONE unified result
consumed by Web main pool (/api/hot-data/recommended-stocks), st_recommended_stocks,
solo_cockpit, 08:30 premarket refresh, 08:45 early briefing, 09:26 auction,
18:15 review, and WeCom pushes.

Zero-DDL persistence via ``st_strategy_center_config``:
  - ``_daily_action_pool``: rolling 60 trading-day 4-lane pools (both post_close & premarket editions)
  - ``_battle_chain_scorecard``: dual-metric (ALL vs FILLABLE) 1/3/5/10d scorecard
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta
import json
import logging
import math
import statistics
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

_LOG = logging.getLogger(__name__)

import numpy as np
import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.common.analysis_pool_receipt import DEFAULT_RECOMMEND_TOP_N
from server.common.research_execution_math import can_buy
from server.engine.market_truth import (
    STYLE_BUCKET_LABELS,
    _kv_read,
    _kv_write,
    _recent_trade_dates,
    compute_market_mood_score,
    evaluate_active_styles,
    evaluate_recommend_action_policy,
    is_post_close_trade_date_ready,
    load_market_truth,
    price_limit_threshold_pct,
    resolve_style_bucket,
)
from server.engine.verified_strategy import (
    GAP_UP_SKIP_PCT as VERIFIED_GAP_UP_SKIP_PCT,
    SELECTION_RULE_VERSION,
    STRATEGIES as VERIFIED_STRATEGIES,
    VERIFIED_STRATEGY_VERSION,
    auction_gate as verified_auction_gate,
    build_operation_plan,
    build_post_close_plan,
    decision_summary,
    next_trade_dates,
    verified_action_policy,
)

POOL_SCHEMA = "probiga.daily-action-pool.v3"
DEFAULT_MIN_QUALITY_SCORE = 84.0
MAX_PER_SECTOR = 3
SECTOR_CONCENTRATION_CAP_PCT = 20

INTRADAY_TIME_WINDOWS: tuple[dict[str, str], ...] = (
    {
        "window": "09:30-09:45",
        "label": "开盘前15分钟（高波动禁冲动追高）",
        "rule": "仅允许 09:26 绿灯龙头/弱转强执行；普通波段/低吸严禁前15分钟冲动追高",
    },
    {
        "window": "10:30-11:15 & 14:00-14:30",
        "label": "分歧低吸与资金回流黄金窗",
        "rule": "承接确认、缩量回踩均线及站稳分时 VWAP 的主买窗口",
    },
    {
        "window": "14:50后",
        "label": "尾盘防偷袭骗炮禁令",
        "rule": "防尾盘偷袭骗炮，非明确缩量回踩关键均线一律不开新仓",
    },
)
SCORECARD_SCHEMA = "probiga.four-lane-scorecard.v1"
ACTION_POOL_KEY = "_daily_action_pool"
SCORECARD_KEY = "_battle_chain_scorecard"
MAX_POOL_DAYS = 60
SHANGHAI = ZoneInfo("Asia/Shanghai")

LANE_ORDER: tuple[str, ...] = ("short_term", "swing", "main_wave", "mainline")

LANE_META: dict[str, dict[str, str]] = {
    "short_term": {
        "name": "短线",
        "hold_rule": "持有 1–3 个交易日；次日重点看竞价与早盘30分钟承接",
        "exit_rule": "次日不板或破分时均线/昨涨停实体中位果断兑现；跌破结构止损位无条件出局",
    },
    "swing": {
        "name": "波段",
        "hold_rule": "持有 3–10 个交易日；沿 5/10 日线持有，不做无效盘中T",
        "exit_rule": "有效跌破结构支撑位（10/20日线或前低）止损；到达结构目标位或放量滞涨分批止盈",
    },
    "main_wave": {
        "name": "主升浪",
        "hold_rule": "持有 5–20 个交易日；不破趋势生命线锁仓跟随",
        "exit_rule": "有效跌破 5 日线减半、跌破结构生命线（10/20日线）清仓；高位巨量长上影直接止盈",
    },
    "mainline": {
        "name": "主线",
        "hold_rule": "跟随主线周期：启动/发酵持有，高潮减仓",
        "exit_rule": "主线进入退潮无条件退出；个股逆势破结构支撑位优先换出",
    },
}

# Layer-2 Sub-Strategy Registry under the 4 Layer-1 Lanes (Unified 3-Layer Spec)
SUB_STRATEGY_REGISTRY: dict[str, dict[str, Any]] = {
    "st_vol_launch_relay": {
        "lane": "short_term",
        "name": "量价启动/身位接力",
        "status": "ACTIVE",
        "weight": 1.0,
        "notes": "短线主招式：奖励资金净流入、温和放量启动与近期涨停辨识度，剔除一字板",
    },
    "st_defensive_resilient": {
        "lane": "short_term",
        "name": "弱市逆势抗跌试错",
        "status": "ACTIVE",
        "weight": 1.0,
        "notes": "防守日短线招式：收紧追高(<6.5%)，优选逆势收红与资金承接标的",
    },
    "sw_shrink_pullback_ma": {
        "lane": "swing",
        "name": "缩量回踩均线低吸",
        "status": "ACTIVE",
        "weight": 1.0,
        "notes": "波段主招式：站稳MA20、缩量回踩MA5/MA10、低波+基本面估值支撑",
    },
    "mw_trend_near_high": {
        "lane": "main_wave",
        "name": "多头排列近新高主升",
        "status": "ACTIVE",
        "weight": 1.0,
        "notes": "主升浪主招式：均线多头+近20/60日新高+低波稳态上行，废除反新高门槛",
    },
    "ml_core_leader_midcap": {
        "lane": "mainline",
        "name": "主线高流动性核心中军",
        "status": "ACTIVE",
        "weight": 1.0,
        "notes": "主线主招式：高成交额梯队+资金持续流入+Top-3主线共振加权",
    },
}


def compute_structural_trade_levels(
    *,
    close: float,
    lane: str,
    code: str,
    ma5: float | None = None,
    ma10: float | None = None,
    ma20: float | None = None,
    low_20: float | None = None,
    high_20: float | None = None,
    high_60: float | None = None,
    volatility_20: float | None = None,
) -> dict[str, Any]:
    """Compute true per-stock structural entry, stop-loss, target, and risk-reward ratio.

    Strictly anchored to each stock's MA5/MA10/MA20/20d-low/20d-high and 20d volatility
    (ATR proxy), replacing fixed strategy percentages.
    """
    cl = max(0.01, float(close))
    vol = float(volatility_20) if (volatility_20 is not None and math.isfinite(float(volatility_20)) and float(volatility_20) > 0) else 2.5
    atr_abs = cl * max(0.012, min(0.065, vol / 100.0))

    def _valid(v: float | None) -> float | None:
        if v is None:
            return None
        fv = float(v)
        return fv if (math.isfinite(fv) and fv > 0) else None

    m5, m10, m20 = _valid(ma5), _valid(ma10), _valid(ma20)
    l20, h20, h60 = _valid(low_20), _valid(high_20), _valid(high_60)

    # Structural entry zone around close & MA5/MA10
    if lane == "swing":
        anchor = m5 if (m5 and abs(m5 / cl - 1.0) <= 0.04) else cl
        entry_low = round(min(cl, anchor) - 0.5 * atr_abs, 2)
        entry_high = round(max(cl, anchor) + 0.4 * atr_abs, 2)
    elif lane == "short_term":
        entry_low = round(cl - 0.6 * atr_abs, 2)
        entry_high = round(cl + 1.0 * atr_abs, 2)
    else:
        entry_low = round(cl - 0.5 * atr_abs, 2)
        entry_high = round(cl + 0.8 * atr_abs, 2)
    entry_low = max(round(cl * 0.94, 2), entry_low)
    entry_high = min(round(cl * (1.0 + _no_chase_cap_pct(code) / 100.0), 2), max(entry_low + 0.01, entry_high))
    entry_mid = (entry_low + entry_high) / 2.0

    # Structural stop-loss: nearest valid structural support below close, bounded by [3.5%, 10%] risk
    support_cands: list[tuple[float, str]] = []
    if lane == "short_term":
        if m5 and m5 < cl:
            support_cands.append((m5 * 0.99, "MA5下方"))
        if m10 and m10 < cl:
            support_cands.append((m10 * 0.99, "MA10下方"))
    elif lane == "swing":
        if m10 and m10 < cl:
            support_cands.append((m10 * 0.99, "MA10下方"))
        if m20 and m20 < cl:
            support_cands.append((m20 * 0.99, "MA20下方"))
        if l20 and l20 < cl:
            support_cands.append((l20 * 0.99, "20日低点"))
    else:
        if m10 and m10 < cl:
            support_cands.append((m10 * 0.99, "MA10下方"))
        if m20 and m20 < cl:
            support_cands.append((m20 * 0.985, "MA20下方"))
        if l20 and l20 < cl:
            support_cands.append((l20 * 0.99, "20日低点"))

    max_stop_drop = 0.08 if lane == "short_term" else 0.10
    min_stop_drop = 0.035
    chosen_stop = cl - 1.8 * atr_abs
    stop_basis = "1.8×ATR波动止损"
    for px, lbl in support_cands:
        drop = (cl - px) / cl
        if min_stop_drop <= drop <= max_stop_drop:
            chosen_stop = px
            stop_basis = lbl
            break
    stop_loss = round(max(cl * (1.0 - max_stop_drop), min(cl * (1.0 - min_stop_drop), chosen_stop)), 2)

    # Structural targets: prior 20d/60d high when above close with headroom, else ATR trend expansion
    risk_unit = max(0.01, entry_mid - stop_loss)
    tp_mult = 2.0 if lane == "short_term" else (2.4 if lane == "swing" else 2.8)
    atr_tp1 = entry_mid + max(risk_unit * tp_mult, 2.6 * atr_abs)
    high_refs = [p for p in (h20, h60) if p and p >= entry_mid * 1.05]
    if high_refs and min(high_refs) >= entry_mid + risk_unit * 1.4:
        tp1 = round(min(high_refs), 2)
    else:
        tp1 = round(atr_tp1, 2)
    tp2 = round(max(tp1 * 1.05, entry_mid + risk_unit * (tp_mult + 1.0)), 2)
    rr = round((tp1 - entry_mid) / risk_unit, 2)

    return {
        "entry_price_low": entry_low,
        "entry_price_high": entry_high,
        "stop_loss_price": stop_loss,
        "take_profit_1": tp1,
        "take_profit_2": tp2,
        "risk_reward_ratio": rr,
        "stop_basis": stop_basis,
        "invalidation_condition": f"收盘有效跌破 {stop_loss:.2f}（{stop_basis}）即止损失效",
    }

_CRITICAL_NOTICE_KEYWORDS = (
    "立案调查", "退市风险", "强制退市", "涉嫌违法", "财务造假", "债务违约", "暂停上市",
)
# Anti-Trap Item 7: Tiered & time-decayed black history (verified zero false positives on routine audit boilerplate)
# Tier 1 (180d fatal hard veto): unresolved investigation / fraud / delisting / unresolved illegal guarantee
_TIER1_FATAL_NOTICE_KEYWORDS = (
    "立案调查", "立案告知书", "重大财务造假", "财务造假",
    "实施退市风险警示", "强制退市", "重大违法", "违规担保",
)
# Tier 2 (365d warning tag only — NEVER hard exclude; allows light-position short-term participation with explicit reminder)
_TIER2_FLAW_NOTICE_KEYWORDS = (
    "行政处罚决定书", "行政处罚事先告知书", "虚假陈述", "警示函",
    "信披违规", "监管关注函", "通报批评", "公开谴责", "实施其他风险警示",
)
_BLACK_HISTORY_BOILERPLATE_EXCLUDE = (
    "汇总表", "专项说明", "专项报告", "核查意见", "鉴证报告", "独立意见", "不存在",
)
_RESOLVED_NOTICE_KEYWORDS = ("解除", "已解决", "结案", "撤销", "撤回")
_MINE_CLEARANCE_FATAL_KEYWORDS = ("立案", "造假", "强制退市", "重大违法")
_MINE_CLEARANCE_FLAW_KEYWORDS = ("处罚", "退市", "违规担保", "资金占用", "财务风险")


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def _limit_ratio(code: str, name: str = "", trade_date: str | None = None) -> float:
    thr = price_limit_threshold_pct(code, name, trade_date=trade_date)
    if thr <= 5.0:
        return 1.05
    if thr >= 29.0:
        return 1.30
    if thr >= 19.0:
        return 1.20
    return 1.10


def _no_chase_cap_pct(code: str) -> float:
    return 12.0 if str(code).startswith(("30", "68")) else 7.0


def _hard_stop_price(close: float, lane: str, code: str) -> float:
    if lane == "short_term":
        pct = 0.07 if str(code).startswith(("30", "68")) else 0.05
    elif lane == "swing":
        pct = 0.06
    elif lane == "main_wave":
        pct = 0.07
    else:
        pct = 0.06
    return round(close * (1.0 - pct), 2)


def _series_score(s: pd.Series, low: float, high: float, default: float = 50.0) -> pd.Series:
    num = pd.to_numeric(s, errors="coerce")
    if high == low:
        return pd.Series(default, index=s.index, dtype=float)
    return ((num - low) / (high - low) * 100.0).clip(0.0, 100.0).fillna(default)


def _pct_score(s: pd.Series, default: float = 50.0) -> pd.Series:
    num = pd.to_numeric(s, errors="coerce")
    if int(num.notna().sum()) == 0:
        return pd.Series(default, index=s.index, dtype=float)
    return (num.rank(pct=True, method="average") * 100.0).fillna(default)


def _num_col(df: pd.DataFrame, col: str, default: float = np.nan) -> pd.Series:
    if col not in df.columns:
        return pd.Series(default, index=df.index, dtype=float)
    return pd.to_numeric(df[col], errors="coerce")


def _make_candidate(
    *,
    lane: str,
    stock_code: str,
    stock_name: str,
    industry: str,
    close: float,
    change_pct: float,
    amount_yi: float,
    net_inflow_yi: float | None,
    role: str,
    entry_rule: str,
    mainline_name: str = "",
    score: float = 0.0,
    action_policy: Mapping[str, Any] | None = None,
    watch_only: bool = False,
    ai_score: float | None = None,
    short_term_score: float | None = None,
    long_term_score: float | None = None,
    capital_score: float | None = None,
    technical_score: float | None = None,
    fundamental_score: float | None = None,
    valuation_score: float | None = None,
    reason: str = "",
    sub_strategy: str = "",
    levels: Mapping[str, Any] | None = None,
    volume_price_tag: str = "",
    volume_price_features: Mapping[str, Any] | None = None,
    lifting_risk: Mapping[str, Any] | None = None,
    regulatory_anomaly_risk: Mapping[str, Any] | None = None,
    history_flaw_risk: Mapping[str, Any] | None = None,
    style_bucket: str = "",
) -> dict[str, Any]:
    meta = LANE_META[lane]
    sb = str(style_bucket or "").strip().upper()
    if sb not in STYLE_BUCKET_LABELS:
        sb = "ELASTIC" if lane == "short_term" else "STEADY"
    sb_label = STYLE_BUCKET_LABELS[sb]
    cap_pct = _no_chase_cap_pct(stock_code)
    pol = dict(action_policy or {})
    action_level = str(pol.get("action_level") or ("WATCH_ONLY" if watch_only else "EXECUTABLE"))
    action_label = str(pol.get("action_label") or ("只观察" if watch_only else "可执行"))
    pos_cap = int(pol.get("position_cap_pct") if pol.get("position_cap_pct") is not None else (0 if watch_only else 60))
    single_cap = int(pol.get("single_stock_cap_pct") if pol.get("single_stock_cap_pct") is not None else (0 if watch_only else 15))
    is_watch = bool(watch_only or action_level == "WATCH_ONLY")
    if is_watch:
        auc_status = "WATCH_ONLY"
        auc_note = "连续极端弱市只观察，不开新仓"
    elif action_level == "LIGHT_TRIAL":
        auc_status = "PENDING_AUCTION"
        auc_note = f"弱势轻仓试错（总仓≤{pos_cap}%/单票≤{single_cap}%），待 09:26 竞价确认"
    else:
        auc_status = "PENDING_AUCTION"
        auc_note = "待 09:26 竞价确认"
    lvl = dict(levels or compute_structural_trade_levels(close=close, lane=lane, code=stock_code))
    sub_meta = SUB_STRATEGY_REGISTRY.get(sub_strategy, {})
    probe_pct = 0.0 if is_watch else round(single_cap * 0.5, 1)
    add_pct = 0.0 if is_watch else round(single_cap - probe_pct, 1)
    stop_prot_px = round(float(lvl["stop_loss_price"]) * 0.985, 2)
    execution_plan = {
        "buy_order_style": f"限价区间挂单（{lvl['entry_price_low']}~{lvl['entry_price_high']}，错过不追高，高开超 {cap_pct:.0f}% 直接放弃）",
        "stop_order_style": f"触发止损({lvl['stop_loss_price']})时使用对手价 / 低于现价1.5%保护价({stop_prot_px})先跑出来，绝不挂死限价等反弹",
        "probe_tranche_pct": probe_pct,
        "add_tranche_pct": add_pct,
        "add_tranche_rule": f"分批建仓：底仓试错 50%({probe_pct}%)，次日走强确认符合剧本且站稳分时 VWAP 再加剩余 50%({add_pct}%)，走弱严禁补仓",
        "take_profit_split": f"分批止盈：到达目标1({lvl['take_profit_1']})或冲高滞涨先减半锁利，剩半仓上移至保本止损/沿5日线博主升",
        "time_windows": [dict(w) for w in INTRADAY_TIME_WINDOWS],
    }
    return {
        "lane": lane,
        "lane_name": meta["name"],
        "style_bucket": sb,
        "style_bucket_label": sb_label,
        "sub_strategy": sub_strategy,
        "sub_strategy_name": str(sub_meta.get("name") or role),
        "stock_code": stock_code,
        "stock_name": stock_name,
        "industry": industry,
        "mainline_name": mainline_name,
        "role": role,
        "close": round(close, 2),
        "change_pct": round(change_pct, 2),
        "amount_yi": round(amount_yi, 2),
        "net_inflow_yi": round(net_inflow_yi, 2) if net_inflow_yi is not None else None,
        "score": round(score, 1),
        "ai_score": round(ai_score if ai_score is not None else score, 1),
        "short_term_score": round(short_term_score if short_term_score is not None else score, 1),
        "long_term_score": round(long_term_score if long_term_score is not None else score, 1),
        "capital_score": round(capital_score if capital_score is not None else 50.0, 1),
        "technical_score": round(technical_score if technical_score is not None else 50.0, 1),
        "fundamental_score": round(fundamental_score if fundamental_score is not None else 50.0, 1),
        "valuation_score": round(valuation_score if valuation_score is not None else 50.0, 1),
        "action_level": action_level,
        "action_label": action_label,
        "position_cap_pct": pos_cap,
        "single_stock_cap_pct": single_cap,
        "no_chase_price": round(close * (1.0 + cap_pct / 100.0), 2),
        "no_chase_pct": cap_pct,
        "entry_price_low": lvl["entry_price_low"],
        "entry_price_high": lvl["entry_price_high"],
        "stop_loss_price": lvl["stop_loss_price"],
        "hard_stop_price": lvl["stop_loss_price"],
        "take_profit_1": lvl["take_profit_1"],
        "take_profit_2": lvl["take_profit_2"],
        "risk_reward_ratio": lvl["risk_reward_ratio"],
        "invalidation_condition": lvl["invalidation_condition"],
        "entry_rule": entry_rule,
        "hold_rule": meta["hold_rule"],
        "exit_rule": meta["exit_rule"],
        "reason": reason or f"{meta['name']}评分 {score:.1f} · {role}",
        "volume_price_tag": volume_price_tag or "量价均衡",
        "volume_price_features": dict(volume_price_features or {}),
        "execution_plan": execution_plan,
        "lifting_risk": dict(lifting_risk or {"has_risk": False}),
        "regulatory_anomaly_risk": dict(regulatory_anomaly_risk or {"has_risk": False}),
        "history_flaw_risk": dict(history_flaw_risk or {"has_risk": False}),
        "watch_only": is_watch,
        "stage": "WATCH_ONLY" if is_watch else "PRE_AUCTION_WATCH",
        "auction_status": auc_status,
        "auction_note": auc_note,
    }


def score_four_lanes_frame(
    day_df: pd.DataFrame,
    *,
    action_policy: Mapping[str, Any],
    mainline_code_to_name: Mapping[str, str] | None = None,
    trade_date: str = "",
    top_n: int = DEFAULT_RECOMMEND_TOP_N,
    critical_risk_codes: set[str] | None = None,
    lifting_risk_map: Mapping[str, Mapping[str, Any]] | None = None,
    flaw_risk_map: Mapping[str, Mapping[str, Any]] | None = None,
    min_quality_score: float | None = None,
    max_per_sector: int = MAX_PER_SECTOR,
) -> dict[str, Any]:
    """Market-First unified selector (0..top_n, active-style gated, hard quality floor, post-hoc tagging).

    Pure function shared verbatim by production ``build_four_lane_pool``,
    ``sync_analysis_fast`` publication mapping, and zero-lookahead OOS backtests.
    """
    lanes: dict[str, list[dict[str, Any]]] = {k: [] for k in LANE_ORDER}
    lane_notes: dict[str, str] = {}
    if day_df is None or day_df.empty:
        for k in LANE_ORDER:
            lane_notes[k] = "无可用行情标的"
        return {
            "lanes": lanes,
            "flat_items": [],
            "lane_notes": lane_notes,
            "active_styles": [],
            "dormant_styles": list(LANE_ORDER),
            "style_reasons": {},
            "scored_df": pd.DataFrame(),
        }

    df = day_df.copy()
    codes = df["stock_code"].astype(str).str.strip().str.zfill(6)
    df["stock_code"] = codes
    names = df["short_name"].fillna("").astype(str) if "short_name" in df.columns else pd.Series("", index=df.index)
    df["short_name"] = names
    industries = df["industry"].fillna("").astype(str) if "industry" in df.columns else pd.Series("", index=df.index)
    df["industry"] = industries

    has_close_col = "close" in df.columns and df["close"].notna().any()
    close = _num_col(df, "close", 0.0).fillna(0.0) if has_close_col else _num_col(df, "entry_price_high", 10.0).fillna(10.0)
    open_px = _num_col(df, "open", 0.0).fillna(0.0)
    high_px = _num_col(df, "high", 0.0).fillna(0.0)
    low_px = _num_col(df, "low", 0.0).fillna(0.0)
    change_pct = _num_col(df, "change_pct", 0.0).fillna(0.0)
    amount = _num_col(df, "amount", 0.0).fillna(0.0)
    turnover = _num_col(df, "turnover_ratio", np.nan)

    ma5 = _num_col(df, "ma5")
    ma10 = _num_col(df, "ma10")
    ma20 = _num_col(df, "ma20")
    ma60 = _num_col(df, "ma60")
    amount_ma5 = _num_col(df, "amount_ma5")
    amount_ma20 = _num_col(df, "amount_ma20")
    pct_5 = _num_col(df, "pct_5", 0.0).fillna(0.0)
    volatility_20 = _num_col(df, "volatility_20", 2.5).fillna(2.5)
    high_20 = _num_col(df, "high_20")
    high_60 = _num_col(df, "high_60")
    dist_ma5 = _num_col(df, "dist_ma5")
    if dist_ma5.isna().all() and ma5.notna().any():
        dist_ma5 = (close / ma5.replace(0, np.nan) - 1.0) * 100.0
    df["dist_ma5"] = dist_ma5
    dist_ma20 = _num_col(df, "dist_ma20")
    if dist_ma20.isna().all() and ma20.notna().any():
        dist_ma20 = (close / ma20.replace(0, np.nan) - 1.0) * 100.0
    df["dist_ma20"] = dist_ma20
    amount_ratio_5 = _num_col(df, "amount_ratio_5")
    if amount_ratio_5.isna().all() and amount_ma5.notna().any():
        amount_ratio_5 = amount / amount_ma5.replace(0, np.nan)
    df["amount_ratio_5"] = amount_ratio_5

    main_net = _num_col(df, "main_net_inflow")
    flow_5d = _num_col(df, "flow_5d")
    flow_20d = _num_col(df, "flow_20d")
    zt_5d = _num_col(df, "zt_5d", 0.0).fillna(0.0)
    hot_rank = _num_col(df, "fused_rank")

    # Board / security-type / date versioned limit threshold
    lim_pct = pd.Series(
        [price_limit_threshold_pct(c, n, trade_date=trade_date) for c, n in zip(codes, names)],
        index=df.index,
        dtype=float,
    )
    is_st = names.str.upper().str.contains("ST|退", regex=True)
    is_zt = change_pct >= lim_pct
    is_one_word_up = (open_px > 0) & (open_px == high_px) & (open_px == low_px) & is_zt
    prev_one_word = _num_col(df, "prev_one_word_2d", 0.0).fillna(0.0)
    prev_divergence = _num_col(df, "prev_divergence", 0.0).fillna(0.0)
    prev_high_20 = _num_col(df, "prev_high_20").fillna(high_20)
    prev_ar5 = _num_col(df, "prev_amount_ratio_5", 1.0).fillna(1.0)
    amount_min_20 = _num_col(df, "amount_min_20")
    pre_close_px = _num_col(df, "pre_close")

    # Item 2.5: Complete Volume-Price System (bad VP hard vetoes + top divergence + pattern-matched good VP bonuses)
    has_ohlc = (open_px > 0) & (high_px >= low_px) & (high_px > 0)
    bar_range = (high_px - low_px).where((high_px - low_px) > 1e-6, np.nan)
    body = (close - open_px).abs()
    upper_shadow = (high_px - np.maximum(open_px, close)).clip(lower=0.0)
    lower_shadow = (np.minimum(open_px, close) - low_px).clip(lower=0.0)
    upper_shadow_ratio = (upper_shadow / bar_range).fillna(0.0).clip(0.0, 1.0)
    lower_shadow_ratio = (lower_shadow / bar_range).fillna(0.0).clip(0.0, 1.0)
    close_pos = ((close - low_px) / bar_range).fillna(0.5).clip(0.0, 1.0)
    body_ratio = (body / bar_range).fillna(0.5).clip(0.0, 1.0)
    ar5_val = amount_ratio_5.fillna(1.0)

    # Good Volume-Price Pattern Bonuses (computed first so strong divergence-to-consensus dragons are never misfired)
    vp_good_wrap_back = (
        has_ohlc
        & (prev_divergence >= 1.0)
        & (close >= open_px)
        & (change_pct >= 1.5)
        & (close_pos >= 0.70)
        & ((ar5_val <= 2.2) | is_zt)
        & (pre_close_px.isna() | (close >= pre_close_px * 1.015))
    )
    vp_good_platform_break = (
        has_ohlc
        & prev_high_20.notna()
        & (close >= prev_high_20 * 0.995)
        & (pct_5 <= 8.0) & (dist_ma20.fillna(0.0) <= 10.0)
        & (ar5_val >= 1.4) & (ar5_val <= 2.8)
        & (close >= open_px) & (change_pct > 0.0)
        & (close_pos >= 0.72) & (upper_shadow_ratio <= 0.25)
    )
    vp_good_lock_accel = (
        has_ohlc
        & (zt_5d >= 1.0)
        & (prev_ar5 >= 1.6)
        & (ar5_val <= 1.15)
        & (change_pct >= 3.0)
        & (close_pos >= 0.80)
    )
    vp_good_breakout = (
        has_ohlc
        & (ar5_val >= 1.2) & (ar5_val <= 3.5)
        & (close >= open_px) & (change_pct > 0.0)
        & (close_pos >= 0.72) & (upper_shadow_ratio <= 0.25)
    )
    dist_ma10 = (close / ma10.replace(0, np.nan) - 1.0) * 100.0 if ma10.notna().any() else pd.Series(np.nan, index=df.index)
    near_any_ma = (
        (dist_ma5.abs() <= 2.5).fillna(False)
        | (dist_ma10.abs() <= 2.5).fillna(False)
        | (dist_ma20.abs() <= 3.0).fillna(False)
    )
    vp_good_ground_vol = (
        near_any_ma
        & amount_min_20.notna() & (amount <= amount_min_20 * 1.15)
        & (ar5_val <= 0.65)
        & (change_pct >= -1.5) & (change_pct <= 3.0)
        & ((lower_shadow_ratio >= 0.25) | (close >= open_px))
    )
    vp_good_pullback = (
        near_any_ma
        & (ar5_val < 0.85) & (ar5_val > 0.25)
        & (change_pct >= -2.0) & (change_pct <= 3.0)
        & ((lower_shadow_ratio >= 0.25) | (body_ratio <= 0.45) | (close >= open_px))
    )

    # 6 Bad Volume-Price Hard Vetoes + High Top-Divergence Warning (never buy distribution, never kill healthy wrap-back dragons)
    vp_bad_high_stall = (
        has_ohlc
        & ~vp_good_wrap_back
        & (ar5_val >= 2.5)
        & ((pct_5 >= 8.0) | (dist_ma20.fillna(0.0) >= 12.0))
        & ((upper_shadow > body * 1.1) | (close < open_px) | (change_pct < 2.0))
    )
    vp_bad_vol_breakdown = (
        (ar5_val >= 1.3)
        & (change_pct <= -1.5)
        & (
            (ma5.notna() & ma10.notna() & (close < ma5) & (close < ma10))
            | (ma20.notna() & (close < ma20))
        )
    )
    vp_bad_oneword_dump = (
        has_ohlc
        & (prev_one_word >= 1.0)
        & (ar5_val >= 2.5)
        & ~is_zt
        & ((close < open_px) | (upper_shadow_ratio >= 0.35))
    )
    vp_bad_shrink_bleed = (
        ma5.notna() & ma10.notna() & ma20.notna()
        & (close < ma5) & (ma5 < ma10) & (ma10 < ma20)
        & (ar5_val < 0.85) & (change_pct < 0.0)
    )
    vp_bad_death_turnover = (
        has_ohlc
        & ((pct_5 >= 10.0) | (dist_ma20.fillna(0.0) >= 12.0))
        & (turnover.fillna(0.0) >= 25.0)
        & ~is_zt
        & ((close < open_px) | (close_pos <= 0.55) | (upper_shadow_ratio >= 0.30))
    )
    vp_bad_fake_breakout = (
        has_ohlc
        & prev_high_20.notna()
        & (high_px >= prev_high_20 * 0.995)
        & (close < prev_high_20 * 0.97)
        & (ar5_val < 0.95)
        & (upper_shadow_ratio >= 0.35)
    )
    vp_top_divergence = (
        has_ohlc
        & prev_high_20.notna()
        & (close >= prev_high_20 * 0.98)
        & (ar5_val < 0.80)
        & (main_net.fillna(0.0) < 0.0)
    )
    bad_vp_veto = (
        vp_bad_high_stall
        | vp_bad_vol_breakdown
        | vp_bad_oneword_dump
        | vp_bad_shrink_bleed
        | vp_bad_death_turnover
        | vp_bad_fake_breakout
    )

    df["_vp_ar5"] = ar5_val
    df["_vp_upper_shadow"] = upper_shadow_ratio
    df["_vp_lower_shadow"] = lower_shadow_ratio
    df["_vp_close_pos"] = close_pos
    df["_vp_body_ratio"] = body_ratio
    df["_vp_good_wrap_back"] = vp_good_wrap_back
    df["_vp_good_platform_break"] = vp_good_platform_break
    df["_vp_good_lock_accel"] = vp_good_lock_accel
    df["_vp_good_breakout"] = vp_good_breakout
    df["_vp_good_ground_vol"] = vp_good_ground_vol
    df["_vp_good_pullback"] = vp_good_pullback
    df["_vp_top_divergence"] = vp_top_divergence
    df["_dist_ma10"] = dist_ma10

    # Base technical score (removed anti-market volatility penalty)
    has_ma_bars = ma5.notna().any() or ma20.notna().any()
    if has_ma_bars:
        trend_score = (
            (close > ma5).astype(float) * 12.0
            + (close > ma10).astype(float) * 10.0
            + (close > ma20).astype(float) * 12.0
            + (ma5 > ma10).astype(float) * 8.0
            + (ma10 > ma20).astype(float) * 8.0
        )
        df["technical_score"] = (
            30.0 + trend_score
            + (_series_score(pct_5, -8.0, 12.0) - 50.0) * 0.18
            + (_series_score(dist_ma20, -15.0, 12.0) - 50.0) * 0.12
            + (_series_score(amount_ratio_5, 0.5, 2.5) - 50.0) * 0.10
            + (_series_score(turnover, 0.5, 8.0) - 50.0) * 0.08
        ).clip(0.0, 100.0)
    else:
        df["technical_score"] = _num_col(df, "technical_score", 60.0).fillna(_num_col(df, "short_term_score", 60.0)).fillna(60.0).clip(0.0, 100.0)

    # Fundamental / growth / valuation / risk (PIT finance; neutral 55 when unavailable in tiny test DB)
    if "roe_wtd" in df.columns and df["roe_wtd"].notna().any():
        roe = _series_score(df["roe_wtd"], -5.0, 18.0)
        gm = _series_score(_num_col(df, "gross_margin"), 5.0, 45.0)
        nm = _series_score(_num_col(df, "net_margin"), -10.0, 20.0)
        ocf = _series_score(_num_col(df, "oper_cf_ps"), -1.0, 2.0)
        df["fundamental_score"] = (roe * 0.38 + gm * 0.24 + nm * 0.24 + ocf * 0.14).clip(0.0, 100.0)
        df["growth_score"] = (
            _series_score(_num_col(df, "total_rev_yoy_gr"), -20.0, 40.0) * 0.35
            + _series_score(_num_col(df, "net_profit_yoy_gr"), -40.0, 80.0) * 0.45
            + _series_score(_num_col(df, "non_gaap_net_profit_yoy_gr"), -40.0, 80.0) * 0.20
        ).clip(0.0, 100.0)
        pb = close / _num_col(df, "net_asset_ps").replace(0, np.nan)
        df["valuation_score"] = (100.0 - _series_score(pb, 1.0, 9.0) * 0.70).mask(pb <= 0, 35.0).fillna(55.0).clip(0.0, 100.0)
        df["risk_score"] = (
            (100.0 - _series_score(_num_col(df, "asset_liab_ratio"), 30.0, 85.0) * 0.65) * 0.55
            + _series_score(_num_col(df, "cash_flow_ratio"), -0.2, 1.5) * 0.25
            + _series_score(_num_col(df, "curr_ratio"), 0.8, 2.0) * 0.20
        ).clip(0.0, 100.0)
        df["long_term_score"] = (
            df["fundamental_score"] * 0.34
            + df["growth_score"] * 0.28
            + df["valuation_score"] * 0.20
            + df["risk_score"] * 0.18
        ).clip(0.0, 100.0)
    else:
        for col_name, default_val in (
            ("fundamental_score", 55.0),
            ("growth_score", 55.0),
            ("valuation_score", 55.0),
            ("risk_score", 55.0),
            ("long_term_score", 55.0),
        ):
            df[col_name] = _num_col(df, col_name, default_val).fillna(default_val).clip(0.0, 100.0)

    # Cross-sectional capital score only when >50% of universe has capital flow
    has_flow = bool(main_net.notna().mean() > 0.5)
    if has_flow:
        main_ratio = main_net / amount.replace(0, np.nan) * 100.0
        flow5_ratio = flow_5d / (amount_ma5 * 5.0).replace(0, np.nan) * 100.0 if flow_5d.notna().any() else main_ratio
        flow20_ratio = flow_20d / (amount_ma20 * 20.0).replace(0, np.nan) * 100.0 if flow_20d.notna().any() else flow5_ratio
        df["capital_score"] = (
            _pct_score(main_ratio) * 0.20
            + _pct_score(flow5_ratio) * 0.45
            + _pct_score(flow20_ratio) * 0.35
        ).clip(0.0, 100.0)
    else:
        df["capital_score"] = _num_col(df, "capital_score", 55.0).fillna(55.0).clip(0.0, 100.0)

    mood_score = float(action_policy.get("market_mood_score") or compute_market_mood_score(df, trade_date=trade_date))
    if has_ma_bars or "short_term_score" not in df.columns:
        df["short_term_score"] = (
            df["technical_score"] * 0.38
            + df["capital_score"] * 0.34
            + (50.0 * 0.75 + mood_score * 0.25) * 0.14
            + 58.0 * 0.14
        ).clip(0.0, 100.0)
    else:
        df["short_term_score"] = _num_col(df, "short_term_score", 60.0).fillna(60.0).clip(0.0, 100.0)
    df["ai_score"] = (df["short_term_score"] * 0.50 + df["long_term_score"] * 0.50).clip(0.0, 100.0)
    df["amt_pct"] = amount.rank(pct=True) * 100.0

    # Unified Truth Table Active Style Gating (strictly respects frozen_lanes; RED/WATCH_ONLY = 0 open signals)
    ml_map = {str(k).strip().zfill(6): str(v) for k, v in (mainline_code_to_name or {}).items() if v}
    in_ml = codes.isin(ml_map)
    is_def = bool(action_policy.get("is_defensive"))
    action_level = str(action_policy.get("action_level") or "EXECUTABLE")
    is_watch_only = bool(
        action_level == "WATCH_ONLY"
        or action_policy.get("no_trade")
        or str(action_policy.get("light") or "").upper() == "RED"
    )
    frozen_set = {str(s) for s in (action_policy.get("frozen_lanes") or []) if str(s) in LANE_ORDER}
    mkt_med = float(
        action_policy.get("market_median_pct")
        if action_policy.get("market_median_pct") is not None
        else (float(change_pct.median()) if len(change_pct) else 0.0)
    )

    if is_watch_only:
        active_styles = []
        style_reasons = dict(action_policy.get("style_reasons") or {})
        for lk in LANE_ORDER:
            style_reasons.setdefault(lk, "冻结（RED 停手空仓：全部新开仓禁止）")
        return {
            "lanes": {k: [] for k in LANE_ORDER},
            "flat_items": [],
            "lane_notes": {k: style_reasons.get(k) or "停手空仓（RED）：全部新开仓已冻结（0 只）" for k in LANE_ORDER},
            "active_styles": [],
            "dormant_styles": list(LANE_ORDER),
            "style_reasons": style_reasons,
            "min_quality_score": float(min_quality_score if min_quality_score is not None else DEFAULT_MIN_QUALITY_SCORE),
            "sector_concentration_cap_pct": SECTOR_CONCENTRATION_CAP_PCT,
            "sector_cap_skipped": 0,
            "scored_df": df,
        }

    raw_active = action_policy.get("active_styles")
    if isinstance(raw_active, (list, tuple)) and len(raw_active) > 0:
        active_styles = [str(s) for s in raw_active if str(s) in LANE_ORDER and str(s) not in frozen_set][:4]
        style_reasons = dict(action_policy.get("style_reasons") or {})
    else:
        inferred = evaluate_active_styles(
            {
                "up_coverage_pct": float((change_pct > 0).mean() * 100.0) if len(change_pct) else 50.0,
                "return_median_pct": mkt_med,
                "limit_up_count": int(is_zt.sum()),
                "max_boards": 3 if int(is_zt.sum()) >= 30 else (2 if int(is_zt.sum()) >= 1 else 0),
                "bull_trend_ratio_pct": float(((close > ma20) & (ma5 > ma20)).mean() * 100.0) if ma20.notna().any() else 40.0,
            },
            mainlines=[{"name": "主线", "stage": "START"}] if ml_map else [],
            action_policy=action_policy,
        )
        active_styles = [s for s in inferred["active_styles"] if s not in frozen_set]
        style_reasons = dict(inferred["reasons"])
    dormant_styles = [s for s in LANE_ORDER if s not in active_styles]

    # Factor building blocks (3 anti-market fixes verified on 2025 IS + 2026 Blind OOS)
    low_vol_score = 100.0 - _series_score(volatility_20, 1.2, 5.5, default=50.0)
    trend_align = (
        (close > ma5).astype(float) * 20.0
        + (ma5 > ma10).astype(float) * 18.0
        + (ma10 > ma20).astype(float) * 22.0
        + (close > ma20).astype(float) * 22.0
        + (ma20.notna() & ma60.notna() & (ma20 >= ma60 * 0.98)).astype(float) * 18.0
    )
    near_high_score = np.maximum(
        _series_score((close / high_20.replace(0, np.nan)) * 100.0, 88.0, 100.0, default=45.0),
        _series_score((close / high_60.replace(0, np.nan)) * 100.0, 85.0, 100.0, default=45.0),
    )

    # Fix 1 (Short-Term): Remove low_vol 12% & >1.6x volume penalty; reward capital burst + volume expansion + ZT + hot_rank
    vol_launch = _series_score(amount_ratio_5, 0.9, 2.8, default=48.0)
    leader_vis = pd.Series(np.where(zt_5d >= 2, 95.0, np.where(zt_5d == 1, 84.0, 45.0)), index=df.index, dtype=float)
    has_hot = bool(hot_rank.notna().any())
    hot_bonus = (
        (100.0 - (hot_rank.clip(1, 100) - 1.0) * 0.55).fillna(48.0)
        if has_hot
        else (leader_vis * 0.60 + df["amt_pct"] * 0.40)
    )
    # Fix 3 (Defensive / Low-Buy Swing) & shared pullback_score (also anchors mainline anti-chase low-buy)
    shrink_v = 100.0 - _series_score(amount_ratio_5, 0.50, 1.35, default=50.0)
    near_ma5 = 100.0 - _series_score(dist_ma5.abs(), 0.0, 6.0, default=50.0)
    hold_ma20 = (
        np.where(ma20.notna(), (close >= ma20 * 0.98).astype(float) * 60.0, 60.0)
        + np.where(ma20.notna() & ma60.notna(), (ma20 >= ma60 * 0.97).astype(float) * 40.0, np.where(ma20.isna(), 20.0, 0.0))
    )
    pullback_score = (shrink_v * 0.35 + near_ma5 * 0.25 + hold_ma20 * 0.25 + low_vol_score * 0.15).clip(0.0, 100.0)

    vp_div_pen = np.where(vp_top_divergence, 6.0, 0.0)
    vp_st_bonus = np.where(vp_good_wrap_back, 1.5, np.where(vp_good_lock_accel, 1.0, np.where(vp_good_platform_break, 0.5, 0.0)))
    # Blend validated V2 midcap first-board relay factor into ELASTIC (short_term) scoring
    prior_lu_10d = _num_col(df, "prior_lu_10d", 0.0).fillna(0.0)
    ret_10d_prev = _num_col(df, "ret_10d_prev", 0.0).fillna(0.0)
    ind_lu_map = is_zt.groupby(industries).sum().to_dict() if len(df) else {}
    theme_lu = industries.map(lambda ind_v: float(ind_lu_map.get(ind_v, 0.0)) if ind_v else 0.0).astype(float)
    has_mainline_ctx = bool(ml_map)
    # In 0-mainline defensive regimes, require sector resonance (>=2 limit-ups in same industry)
    # so isolated lone-wolf limit-up chasers are filtered out.
    is_midcap_first_board = (
        is_zt
        & ~is_one_word_up
        & (prior_lu_10d <= 0.0)
        & (close >= 3.0)
        & (amount >= 150_000_000.0)
        & (amount <= 700_000_000.0)
        & (ret_10d_prev <= 25.0)
        & (has_mainline_ctx | ~pd.Series(is_def, index=df.index) | (theme_lu >= 2.0))
    )
    relay_raw = -(amount / 1e8) * 2.0 - ret_10d_prev.clip(lower=0.0) * 0.5 + theme_lu.clip(upper=4.0) * 3.0
    relay_elastic_score = (86.0 + relay_raw * 0.65).clip(82.0, 96.0)
    df["_is_midcap_first_board"] = is_midcap_first_board
    df["_theme_lu_count"] = theme_lu

    base_score_st = (
        df["capital_score"] * 0.34
        + vol_launch * 0.18
        + df["technical_score"] * 0.18
        + leader_vis * 0.18
        + hot_bonus * 0.12
        + vp_st_bonus
        - vp_div_pen
    ).clip(0.0, 100.0)
    df["score_short_term"] = np.where(is_midcap_first_board, np.maximum(base_score_st, relay_elastic_score), base_score_st).clip(0.0, 100.0)

    # Fix 2 (Mainline): Hard-bound strictly to Top-3 mainline constituents; reward capital + pullback/core strength (no peak chasing)
    df["score_mainline"] = (
        df["amt_pct"] * 0.22
        + df["capital_score"] * 0.28
        + df["long_term_score"] * 0.20
        + pullback_score * 0.16
        + trend_align * 0.14
        + np.where(vp_good_pullback | vp_good_wrap_back, 1.2, 0.0)
        - vp_div_pen
    ).clip(0.0, 100.0)

    # Main-Wave trend score
    df["score_main_wave"] = (
        trend_align * 0.30
        + near_high_score * 0.25
        + low_vol_score * 0.20
        + df["capital_score"] * 0.15
        + df["long_term_score"] * 0.10
        + np.where(vp_good_platform_break | vp_good_lock_accel, 1.0, 0.0)
        - vp_div_pen
    ).clip(0.0, 100.0)

    cf_lv_bonus = np.where(
        (flow_5d.fillna(0.0) > 0.0)
        & (volatility_20.fillna(4.0) <= 3.6)
        & ma20.notna()
        & ma60.notna()
        & (ma20 > ma60),
        3.0,
        0.0,
    )
    hi_vol_pen = np.where(is_def & (volatility_20.fillna(0.0) > 5.0), 3.0, 0.0)
    if is_def:
        excess_chg = change_pct - mkt_med
        resil_alpha = (
            _series_score(excess_chg, 0.0, 4.5, default=45.0) * 0.55
            + (change_pct > 0.0).astype(float) * 45.0
        ).clip(0.0, 100.0)
        def_resil_leader = (
            df["capital_score"] * 0.34
            + df["technical_score"] * 0.20
            + leader_vis * 0.20
            + resil_alpha * 0.14
            + vol_launch * 0.12
        ).clip(0.0, 100.0)
        def_pullback = (
            df["long_term_score"] * 0.28
            + pullback_score * 0.26
            + df["capital_score"] * 0.24
            + resil_alpha * 0.12
            + df["valuation_score"] * 0.10
            + np.where(in_ml & (hold_ma20 >= 60.0), 6.0, 0.0)
        ).clip(0.0, 100.0)
        df["score_swing"] = np.maximum(def_resil_leader, def_pullback)
        vp_sw_bonus = np.where(vp_good_ground_vol, 1.5, np.where(vp_good_pullback, 1.0, np.where(vp_good_wrap_back | vp_good_breakout, 1.0, 0.0)))
        df["score_swing"] = (df["score_swing"] + vp_sw_bonus + cf_lv_bonus - hi_vol_pen - vp_div_pen).clip(0.0, 100.0)
    else:
        vp_sw_bonus = np.where(vp_good_ground_vol, 1.5, np.where(vp_good_pullback, 1.0, 0.0))
        df["score_swing"] = (
            df["long_term_score"] * 0.30
            + pullback_score * 0.28
            + df["valuation_score"] * 0.14
            + low_vol_score * 0.12
            + df["capital_score"] * 0.16
            + np.where(in_ml, 4.0, 0.0)
            + vp_sw_bonus
            + cf_lv_bonus
            - vp_div_pen
        ).clip(0.0, 100.0)

    # Hard stock-level base exclusions (including Item 2.5 bad volume-price hard veto & huge 30d unlock veto)
    crit_set = set(critical_risk_codes or ())
    lift_map = {str(k).strip().zfill(6): dict(v) for k, v in (lifting_risk_map or {}).items()}
    huge_lift_codes = {
        c for c, v in lift_map.items()
        if float(v.get("ratio_pct") or 0.0) >= 5.0 or float(v.get("amount_yi") or 0.0) >= 5.0
    }
    warn_lift_codes = {c for c in lift_map if c not in huge_lift_codes}
    pct_10 = _num_col(df, "pct_10", 0.0).fillna(0.0)
    is_20cm = codes.str.startswith(("300", "301", "688", "689"))
    reg_anom_mask = np.where(is_20cm, pct_10 >= 140.0, pct_10 >= 75.0)
    df["_pct_10"] = pct_10
    df["_reg_anom"] = reg_anom_mask

    has_fin_ok = (
        df["has_finance"].astype(bool)
        if "has_finance" in df.columns and df["has_finance"].astype(bool).any()
        else pd.Series(True, index=df.index)
    )
    hard_base = (
        codes.str.match(r"^(0|3|6)")
        & ~is_st
        & ~codes.isin(crit_set)
        & ~codes.isin(huge_lift_codes)
        & (close > 0.0)
        & (change_pct > -7.0)
        & (df["long_term_score"] >= 35.0)
        & has_fin_ok
        & ~is_one_word_up
        & ~bad_vp_veto
    )
    target_n = max(1, int(top_n))
    hard_liq = hard_base & (amount >= 80_000_000)
    hard = hard_liq if int(hard_liq.sum()) >= target_n else (hard_base & (amount >= 30_000_000))
    if int(hard.sum()) == 0:
        hard = hard_base

    no_lone_chase = pd.Series(True, index=df.index)
    if not has_mainline_ctx and is_def:
        no_lone_chase = ~(((change_pct >= 8.5) & (theme_lu < 2.0)) | (pct_5 >= 14.0))
    ml_liq = 150_000_000 if int((hard & in_ml & (amount >= 150_000_000)).sum()) >= 1 else 80_000_000
    elig_map: dict[str, pd.Series] = {
        "short_term": hard & no_lone_chase & (is_midcap_first_board | ((change_pct < (6.5 if is_def else lim_pct + 0.5)) & (change_pct > -2.5))),
        "mainline": hard & in_ml & (amount >= ml_liq) & (change_pct < (5.0 if is_def else 6.0)) & (dist_ma20.fillna(0.0) < 15.0),
        "main_wave": hard & (ma20.isna() | (ma20 <= 0) | (close >= ma20 * 0.99)) & (change_pct < 8.5) & (dist_ma20.fillna(0.0) < 22.0),
        "swing": hard & (change_pct < (6.0 if is_def else 7.0)) & (dist_ma20.fillna(0.0) < (12.0 if is_def else 14.0)),
    }
    score_col_map = {
        "short_term": "score_short_term",
        "swing": "score_swing",
        "main_wave": "score_main_wave",
        "mainline": "score_mainline",
    }

    # Unified Market-First ranking across ONLY active_styles with dynamic Elastic/Steady coexistence
    best_sc = pd.Series(-1.0, index=df.index, dtype=float)
    best_style = pd.Series("", index=df.index, dtype=object)
    hit_count = pd.Series(0, index=df.index, dtype=int)
    steady_styles = [s for s in active_styles if s != "short_term"]
    steady_best_sc = pd.Series(-1.0, index=df.index, dtype=float)
    steady_best_style = pd.Series("", index=df.index, dtype=object)
    for st_key in active_styles:
        mask = elig_map[st_key]
        sc = df[score_col_map[st_key]].fillna(0.0)
        hit_count = hit_count + mask.astype(int)
        better = mask & (sc > best_sc)
        best_sc = best_sc.where(~better, sc)
        best_style = best_style.where(~better, st_key)
        if st_key != "short_term":
            s_better = mask & (sc > steady_best_sc)
            steady_best_sc = steady_best_sc.where(~s_better, sc)
            steady_best_style = steady_best_style.where(~s_better, st_key)

    flaw_map = {str(k).strip().zfill(6): dict(v) for k, v in (flaw_risk_map or {}).items() if isinstance(v, Mapping)}
    lift_pen = codes.map(lambda c: 5.0 if c in warn_lift_codes else 0.0).astype(float)
    anom_pen = np.where(reg_anom_mask, 4.0, 0.0)
    flaw_pen = codes.map(lambda c: 2.0 if c in flaw_map else 0.0).astype(float)
    penalty_total = lift_pen + anom_pen + flaw_pen
    unified_score = (best_sc + np.where(hit_count >= 2, 2.0, 0.0) - penalty_total).clip(0.0, 100.0)
    df["unified_score"] = unified_score
    df["best_style"] = best_style
    df["_elastic_score"] = (df["score_short_term"].fillna(0.0) + np.where(hit_count >= 2, 2.0, 0.0) - penalty_total).clip(0.0, 100.0)
    df["_steady_score"] = (steady_best_sc + np.where(hit_count >= 2, 2.0, 0.0) - penalty_total).clip(0.0, 100.0)
    df["_steady_style"] = steady_best_style
    df["_trend_align"] = trend_align
    df["_near_high"] = near_high_score

    # Hard quality floor: 宁缺毋滥 (0..target_n picks; calibrated on 2025 IS & validated blind on 2026 OOS)
    if min_quality_score is not None:
        eff_floor = float(min_quality_score)
    elif not has_ma_bars:
        eff_floor = 62.0
    else:
        base_floor = DEFAULT_MIN_QUALITY_SCORE if has_flow else (DEFAULT_MIN_QUALITY_SCORE - 6.0)
        eff_floor = base_floor if len(df) >= 25 else min(base_floor, 68.0)

    pass_mask = (hit_count > 0) & (unified_score >= eff_floor)
    passed_df = df.loc[pass_mask].sort_values(
        ["unified_score", "capital_score", "stock_code"],
        ascending=[False, False, True],
        kind="mergesort",
    )

    # Compute dynamic Elastic vs Steady slot budget from action_policy
    elastic_open = "short_term" in active_styles
    steady_open = bool(steady_styles)
    pol_e_ratio = action_policy.get("elastic_ratio_pct")
    pol_s_ratio = action_policy.get("steady_ratio_pct")
    if elastic_open and steady_open:
        e_ratio = int(pol_e_ratio) if pol_e_ratio is not None else 40
        s_ratio = int(pol_s_ratio) if pol_s_ratio is not None else (100 - e_ratio)
        elastic_quota = max(1, min(target_n - 1, round(target_n * e_ratio / 100.0))) if target_n >= 2 else target_n
        steady_quota = max(0, target_n - elastic_quota)
    elif elastic_open:
        e_ratio, s_ratio = 100, 0
        elastic_quota, steady_quota = target_n, 0
    elif steady_open:
        e_ratio, s_ratio = 0, 100
        elastic_quota, steady_quota = 0, target_n
    else:
        e_ratio, s_ratio = 0, 0
        elastic_quota, steady_quota = 0, 0
    style_mix_label = str(
        action_policy.get("style_mix_label")
        or (f"⚡ 弹性{e_ratio}% + 🛡️ 稳健{s_ratio}%" if (e_ratio or s_ratio) else "停手空仓 0%")
    )

    role_entry_map = {
        "short_term": (
            "中盘首板弹性试错/情绪先锋",
            "09:26 竞价承接确认（高开 +0.5%~+5.5% 温和承接/弱转强，禁追一字板）",
        ),
        "swing": (
            "防守逆势承接/缩量回踩低吸" if is_def else "低追资金流+缩量回踩承接",
            "回踩 MA5/MA10/MA20 缩量企稳低吸（禁追高）",
        ),
        "main_wave": (
            "多头排列+近新高主升",
            "次日平开/小幅高开 ≤3% 或回踩 5 日线承接确认",
        ),
        "mainline": (
            "Top-3 主线高流动性核心",
            "围绕主线核心低吸/承接（高开 ≤5% 优先，禁追过度一致）",
        ),
    }

    flat_items: list[dict[str, Any]] = []
    sector_counts: dict[str, int] = defaultdict(int)
    sector_cap_skipped = 0
    eff_max_sector = max(1, int(max_per_sector)) if max_per_sector else 0
    selected_codes: set[str] = set()

    def _try_materialize(row: pd.Series, forced_bucket: str | None = None) -> dict[str, Any] | None:
        nonlocal sector_cap_skipped
        code = str(row["stock_code"])
        if code in selected_codes:
            return None
        name = str(row["short_name"] or code)
        ind = str(row["industry"] or "")
        ml_name = ml_map.get(code, "")
        sector_bucket = (ml_name or ind).strip()
        if eff_max_sector > 0 and sector_bucket and len(passed_df) > eff_max_sector:
            if sector_counts[sector_bucket] >= eff_max_sector:
                sector_cap_skipped += 1
                return None
        cl = float(row.get("close") if pd.notna(row.get("close")) else (row.get("entry_price_high") or 10.0))
        chg = float(row.get("change_pct") if pd.notna(row.get("change_pct")) else 0.0)
        amt_yi = float(row.get("amount") if pd.notna(row.get("amount")) else 0.0) / 1e8
        net_yi = float(row["main_net_inflow"] or 0.0) / 1e8 if pd.notna(row.get("main_net_inflow")) else 0.0
        is_mfb = bool(row.get("_is_midcap_first_board"))
        bs = str(row["best_style"] or "swing")
        r_zt5 = float(row.get("zt_5d") or 0.0) if pd.notna(row.get("zt_5d")) else 0.0
        r_ar5 = float(row.get("amount_ratio_5") or 1.0) if pd.notna(row.get("amount_ratio_5")) else 1.0
        r_hr = float(row.get("fused_rank")) if ("fused_rank" in row and pd.notna(row.get("fused_rank"))) else 999.0
        r_ta = float(row.get("_trend_align") or 0.0)
        r_nh = float(row.get("_near_high") or 0.0)

        if forced_bucket == "ELASTIC" and "short_term" in active_styles:
            lane_key = "short_term"
            sc_val = float(row.get("_elastic_score") or row["unified_score"])
            bucket_k = "ELASTIC"
        elif forced_bucket == "STEADY" and steady_styles:
            sb_st = str(row.get("_steady_style") or "")
            if ml_name and "mainline" in steady_styles and amt_yi >= 1.5:
                lane_key = "mainline"
            elif r_ta >= 80.0 and r_nh >= 75.0 and "main_wave" in steady_styles:
                lane_key = "main_wave"
            elif sb_st in steady_styles:
                lane_key = sb_st
            else:
                lane_key = steady_styles[0]
            sc_val = float(row.get("_steady_score") or row["unified_score"])
            bucket_k = "STEADY"
        else:
            sc_val = float(row["unified_score"])
            if is_mfb and "short_term" in active_styles:
                lane_key = "short_term"
            elif ml_name and "mainline" in active_styles and amt_yi >= 1.5:
                lane_key = "mainline"
            elif (r_zt5 >= 1.0 or r_hr <= 50.0 or (r_ar5 >= 1.8 and chg >= 3.0)) and ("short_term" in active_styles):
                lane_key = "short_term"
            elif r_ta >= 80.0 and r_nh >= 75.0 and "main_wave" in active_styles:
                lane_key = "main_wave"
            elif bs in active_styles:
                lane_key = bs
            else:
                lane_key = active_styles[0] if active_styles else "swing"
            bucket_k = "ELASTIC" if (lane_key == "short_term" or is_mfb) else "STEADY"

        levels = compute_structural_trade_levels(
            close=cl,
            lane=lane_key,
            code=code,
            ma5=row.get("ma5") if pd.notna(row.get("ma5")) else None,
            ma10=row.get("ma10") if pd.notna(row.get("ma10")) else None,
            ma20=row.get("ma20") if pd.notna(row.get("ma20")) else None,
            low_20=row.get("low_20") if pd.notna(row.get("low_20")) else None,
            high_20=row.get("high_20") if pd.notna(row.get("high_20")) else None,
            high_60=row.get("high_60") if pd.notna(row.get("high_60")) else None,
            volatility_20=row.get("volatility_20") if pd.notna(row.get("volatility_20")) else None,
        )
        if float(levels.get("risk_reward_ratio") or 0.0) < 1.1:
            return None

        base_role, base_entry = role_entry_map[lane_key]
        if is_mfb and lane_key == "short_term":
            r_tlu = int(row.get("_theme_lu_count") or 0)
            role = f"中盘首板接力{f'·板块{r_tlu}板' if r_tlu >= 2 else ''}"
            sub_strat_key = "st_vol_launch_relay"
        else:
            role = f"{ml_name}·{base_role}" if (lane_key == "mainline" and ml_name) else base_role
            sub_strat_key = (
                ("st_defensive_resilient" if is_def else "st_vol_launch_relay") if lane_key == "short_term"
                else ("sw_shrink_pullback_ma" if lane_key == "swing"
                      else ("mw_trend_near_high" if lane_key == "main_wave" else "ml_core_leader_midcap"))
            )
        hot_note = f" | 热股#{int(r_hr)}" if r_hr <= 100 else ""
        r_us = float(row.get("_vp_upper_shadow") or 0.0)
        r_ls = float(row.get("_vp_lower_shadow") or 0.0)
        r_cp = float(row.get("_vp_close_pos") or 0.5)
        r_br = float(row.get("_vp_body_ratio") or 0.5)
        r_dm5 = abs(float(row.get("dist_ma5"))) if pd.notna(row.get("dist_ma5")) else 99.0
        r_dm10 = abs(float(row.get("_dist_ma10"))) if pd.notna(row.get("_dist_ma10")) else 99.0
        r_dm20 = abs(float(row.get("dist_ma20"))) if pd.notna(row.get("dist_ma20")) else 99.0
        if bool(row.get("_vp_top_divergence")):
            vp_tag = "高位量价顶背离警示"
        elif bool(row.get("_vp_good_wrap_back")):
            vp_tag = "分歧转一致反包"
        elif bool(row.get("_vp_good_lock_accel")):
            vp_tag = "分歧后缩量锁仓加速"
        elif bool(row.get("_vp_good_platform_break")):
            vp_tag = "放量突破前高"
        elif bool(row.get("_vp_good_breakout")):
            vp_tag = "放量实体突破" if r_ar5 >= 1.5 else "温和放量承接"
        elif bool(row.get("_vp_good_ground_vol")):
            vp_tag = "地量企稳低吸"
        elif bool(row.get("_vp_good_pullback")):
            if r_dm5 <= 2.5:
                vp_tag = "缩量回踩MA5"
            elif r_dm10 <= 2.5:
                vp_tag = "缩量回踩MA10"
            elif r_dm20 <= 3.0:
                vp_tag = "缩量回踩MA20"
            else:
                vp_tag = "下影缩量企稳"
        elif r_ar5 >= 1.2 and chg > 0 and r_cp >= 0.60:
            vp_tag = "温和放量承接"
        elif r_ar5 < 0.85 and r_ls >= 0.25:
            vp_tag = "缩量下影企稳"
        else:
            vp_tag = "量价均衡"
        vp_feats = {
            "amount_ratio_5": round(r_ar5, 2),
            "upper_shadow_ratio": round(r_us, 2),
            "lower_shadow_ratio": round(r_ls, 2),
            "close_pos": round(r_cp, 2),
            "body_ratio": round(r_br, 2),
        }
        lift_info = lift_map.get(code)
        lifting_risk_obj = (
            {
                "has_risk": True,
                "lift_date": str(lift_info.get("lift_date") or ""),
                "ratio_pct": round(float(lift_info.get("ratio_pct") or 0.0), 2),
                "amount_yi": round(float(lift_info.get("amount_yi") or 0.0), 2),
                "label": f"未来30日解禁预警({lift_info.get('lift_date')} · 占流通{float(lift_info.get('ratio_pct') or 0):.1f}%)",
            }
            if lift_info
            else {"has_risk": False}
        )
        r_pct10 = float(row.get("_pct_10") or 0.0)
        reg_anom_obj = (
            {
                "has_risk": True,
                "pct_10": round(r_pct10, 1),
                "label": f"临近监管严重异动红线（10日涨{r_pct10:+.1f}%，防停牌核查）",
            }
            if bool(row.get("_reg_anom"))
            else {"has_risk": False}
        )
        flaw_info = flaw_map.get(code)
        flaw_risk_obj = (
            {
                "has_risk": True,
                "tier": "TIER2_WARNING",
                "notice_date": str(flaw_info.get("notice_date") or ""),
                "reason": str(flaw_info.get("reason") or ""),
                "label": f"近1年历史瑕疵警示({flaw_info.get('notice_date') or '近期'}·限轻仓短线，不宜重仓长拿)",
            }
            if flaw_info
            else {"has_risk": False}
        )
        sb_lbl = STYLE_BUCKET_LABELS[bucket_k]
        cand = _make_candidate(
            lane=lane_key,
            stock_code=code,
            stock_name=name,
            industry=ind or ml_name,
            close=cl,
            change_pct=chg,
            amount_yi=amt_yi,
            net_inflow_yi=net_yi,
            role=role,
            entry_rule=base_entry,
            mainline_name=ml_name,
            score=sc_val,
            action_policy=action_policy,
            watch_only=is_watch_only,
            ai_score=float(row["ai_score"]),
            short_term_score=float(row["short_term_score"]),
            long_term_score=float(row["long_term_score"]),
            capital_score=float(row["capital_score"]),
            technical_score=float(row["technical_score"]),
            fundamental_score=float(row["fundamental_score"]),
            valuation_score=float(row["valuation_score"]),
            sub_strategy=sub_strat_key,
            levels=levels,
            volume_price_tag=vp_tag,
            volume_price_features=vp_feats,
            lifting_risk=lifting_risk_obj,
            regulatory_anomaly_risk=reg_anom_obj,
            history_flaw_risk=flaw_risk_obj,
            style_bucket=bucket_k,
            reason=(
                f"{sb_lbl} · 市场统一分 {sc_val:.1f}（{LANE_META[lane_key]['name']}·{vp_tag}·量比{r_ar5:.2f}）| "
                f"资金 {float(row['capital_score']):.1f}/技术 {float(row['technical_score']):.1f}{hot_note} | "
                f"盈亏比 {levels['risk_reward_ratio']}:1 | "
                f"{action_policy.get('action_label', '可执行')}(总仓≤{action_policy.get('position_cap_pct', 60)}%)"
                + (f" | ⚠️{lifting_risk_obj['label']}" if lifting_risk_obj["has_risk"] else "")
                + (f" | ⚠️{reg_anom_obj['label']}" if reg_anom_obj["has_risk"] else "")
                + (f" | ⚠️{flaw_risk_obj['label']}" if flaw_risk_obj["has_risk"] else "")
            ),
        )
        selected_codes.add(code)
        if sector_bucket:
            sector_counts[sector_bucket] += 1
        lanes[lane_key].append(cand)
        flat_items.append(cand)
        return cand

    if elastic_open and steady_open and elastic_quota > 0 and steady_quota > 0:
        # Pass 1: Allocate ELASTIC quota (prioritize verified midcap first-board & short_term leaders)
        elastic_df = df.loc[elig_map["short_term"] & (df["_elastic_score"] >= eff_floor)].sort_values(
            ["_is_midcap_first_board", "_elastic_score", "capital_score", "stock_code"],
            ascending=[False, False, False, True],
            kind="mergesort",
        )
        e_picked = 0
        for _, row in elastic_df.iterrows():
            if e_picked >= elastic_quota or len(flat_items) >= target_n:
                break
            if _try_materialize(row, forced_bucket="ELASTIC") is not None:
                e_picked += 1

        # Pass 2: Allocate STEADY quota (low-chase capital flow / pullback / mainline / main_wave)
        steady_mask = pd.Series(False, index=df.index)
        for sk in steady_styles:
            steady_mask = steady_mask | elig_map[sk]
        steady_df = df.loc[steady_mask & (df["_steady_score"] >= eff_floor)].sort_values(
            ["_steady_score", "capital_score", "stock_code"],
            ascending=[False, False, True],
            kind="mergesort",
        )
        s_picked = 0
        for _, row in steady_df.iterrows():
            if s_picked >= steady_quota or len(flat_items) >= target_n:
                break
            if _try_materialize(row, forced_bucket="STEADY") is not None:
                s_picked += 1

        # Pass 3: Overflow fill up to target_n if one bucket had fewer quality-passing stocks
        for _, row in passed_df.iterrows():
            if len(flat_items) >= target_n:
                break
            _try_materialize(row, forced_bucket=None)
    else:
        for _, row in passed_df.iterrows():
            if len(flat_items) >= target_n:
                break
            _try_materialize(row, forced_bucket=None)

    flat_items.sort(key=lambda x: (-float(x.get("score") or 0.0), str(x.get("stock_code") or "")))

    act_lbl = str(action_policy.get("action_label") or "可执行")
    pos_cap = int(action_policy.get("position_cap_pct") or 0)
    for lane_key in LANE_ORDER:
        cnt = len(lanes[lane_key])
        if lane_key in dormant_styles and cnt == 0:
            lane_notes[lane_key] = style_reasons.get(lane_key) or "当前市场风格休眠（0 只）"
        elif cnt == 0:
            lane_notes[lane_key] = f"未达硬及格线(≥{eff_floor:.0f})，宁缺毋滥（0 只）"
        elif is_watch_only:
            lane_notes[lane_key] = f"连续极端弱市只观察（{cnt} 只，仓位上限 0%）"
        elif is_def:
            lane_notes[lane_key] = f"{act_lbl}（总仓≤{pos_cap}%，精选 {cnt} 只，待 09:26 竞价拍板）"
        else:
            lane_notes[lane_key] = f"{act_lbl}（总仓≤{pos_cap}%，精选 {cnt} 只，待 09:26 竞价拍板）"

    return {
        "lanes": lanes,
        "flat_items": flat_items,
        "lane_notes": lane_notes,
        "active_styles": active_styles,
        "dormant_styles": dormant_styles,
        "style_reasons": style_reasons,
        "elastic_ratio_pct": e_ratio,
        "steady_ratio_pct": s_ratio,
        "style_mix_label": style_mix_label,
        "min_quality_score": eff_floor,
        "sector_concentration_cap_pct": SECTOR_CONCENTRATION_CAP_PCT,
        "sector_cap_skipped": sector_cap_skipped,
        "scored_df": df,
    }


def load_stock_risk_flags(
    engine: Engine,
    trade_date: str,
    *,
    stock_codes: Sequence[str] | None = None,
) -> tuple[set[str], dict[str, dict[str, Any]]]:
    """Tiered black-history check strictly <= trade_date (zero look-ahead).

    Tier 1 (hard veto): 7d critical notices, 180d unresolved fatal notices, mine-clearance score >= 80.
    Tier 2 (warning label only): 365d penalties / warnings, mine-clearance 60..79.
    Pass ``stock_codes`` in production so MySQL uses the stock_code index instead of scanning 365d market-wide notices.
    """
    if stock_codes is not None:
        scoped = sorted({str(c).strip().zfill(6) for c in stock_codes if str(c).strip()})
        if not scoped:
            return set(), {}
    else:
        scoped = None
    code_clause = ""
    code_params: dict[str, Any] = {}
    if scoped is not None:
        ph = ",".join(f":rc{i}" for i in range(len(scoped)))
        code_clause = f" AND stock_code IN ({ph})"
        code_params = {f"rc{i}": c for i, c in enumerate(scoped)}

    notice_start = (date.fromisoformat(trade_date) - timedelta(days=7)).isoformat()
    td_date = date.fromisoformat(trade_date)
    tier1_start = (td_date - timedelta(days=180)).isoformat()
    tier2_start = (td_date - timedelta(days=365)).isoformat()
    critical_codes: set[str] = set()
    flaw_risk_map: dict[str, dict[str, Any]] = {}
    with engine.connect() as conn:
        try:
            n_rows = conn.execute(
                text(f"SELECT stock_code, title FROM si_notice_eastmoney WHERE notice_date BETWEEN :ns AND :ne{code_clause}"),
                {"ns": notice_start, "ne": trade_date, **code_params},
            ).fetchall()
            for sc, title in n_rows:
                t_str = str(title or "")
                if any(ex in t_str for ex in _BLACK_HISTORY_BOILERPLATE_EXCLUDE):
                    continue
                if any(r in t_str for r in _RESOLVED_NOTICE_KEYWORDS):
                    continue
                if any(k in t_str for k in _CRITICAL_NOTICE_KEYWORDS):
                    critical_codes.add(str(sc).strip().zfill(6))
        except Exception as exc:
            _LOG.warning("load_stock_risk_flags critical notice scan failed (%s): %s", trade_date, exc)

        try:
            bh_rows = conn.execute(
                text(
                    f"""
                    SELECT stock_code, notice_date, title
                      FROM si_notice_eastmoney
                     WHERE notice_date BETWEEN :bhs AND :bhe{code_clause}
                       AND (
                           title LIKE '%立案调查%'
                           OR title LIKE '%立案告知书%'
                           OR title LIKE '%财务造假%'
                           OR title LIKE '%实施退市风险警示%'
                           OR title LIKE '%强制退市%'
                           OR title LIKE '%重大违法%'
                           OR title LIKE '%违规担保%'
                           OR title LIKE '%行政处罚决定书%'
                           OR title LIKE '%行政处罚事先告知书%'
                           OR title LIKE '%虚假陈述%'
                           OR title LIKE '%警示函%'
                           OR title LIKE '%信披违规%'
                           OR title LIKE '%监管关注函%'
                           OR title LIKE '%通报批评%'
                           OR title LIKE '%公开谴责%'
                           OR title LIKE '%实施其他风险警示%'
                       )
                     ORDER BY notice_date DESC
                    """
                ),
                {"bhs": tier2_start, "bhe": trade_date, **code_params},
            ).fetchall()
            for sc, nd, title in bh_rows:
                t_str = str(title or "")
                if any(ex in t_str for ex in _BLACK_HISTORY_BOILERPLATE_EXCLUDE):
                    continue
                cs = str(sc).strip().zfill(6)
                nd_str = str(nd)[:10]
                is_resolved = any(r in t_str for r in _RESOLVED_NOTICE_KEYWORDS)
                if nd_str >= tier1_start and not is_resolved and any(k in t_str for k in _TIER1_FATAL_NOTICE_KEYWORDS):
                    critical_codes.add(cs)
                    continue
                if any(k in t_str for k in _TIER2_FLAW_NOTICE_KEYWORDS) or any(k in t_str for k in _TIER1_FATAL_NOTICE_KEYWORDS):
                    prev_f = flaw_risk_map.get(cs)
                    if not prev_f or nd_str > str(prev_f.get("notice_date") or ""):
                        flaw_risk_map[cs] = {"notice_date": nd_str, "reason": t_str[:80]}
        except Exception as exc:
            _LOG.warning("load_stock_risk_flags history flaw scan failed (%s): %s", trade_date, exc)

        try:
            mc_rows = conn.execute(
                text(
                    f"SELECT stock_code, score, f_type, reason FROM st_mine_clearance_tdx "
                    f"WHERE (etl_sync_at IS NULL OR etl_sync_at <= :cut){code_clause}"
                ),
                {"cut": f"{trade_date} 23:59:59", **code_params},
            ).fetchall()
            for sc_m, sc_val, f_t, rsn in mc_rows:
                cs = str(sc_m).strip().zfill(6)
                blob = f"{f_t or ''} {rsn or ''}"
                sc_num = float(sc_val) if sc_val is not None else 0.0
                if sc_num >= 80.0 or any(k in blob for k in _MINE_CLEARANCE_FATAL_KEYWORDS):
                    critical_codes.add(cs)
                elif sc_num >= 60.0 or any(k in blob for k in _MINE_CLEARANCE_FLAW_KEYWORDS):
                    flaw_risk_map.setdefault(cs, {"notice_date": trade_date, "reason": blob.strip()[:80]})
        except Exception as exc:
            _LOG.warning("load_stock_risk_flags mine clearance scan failed (%s): %s", trade_date, exc)

    for cs in list(critical_codes):
        flaw_risk_map.pop(cs, None)
    return critical_codes, flaw_risk_map


def _flaw_obj(flaw: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if not flaw:
        return None
    return {
        "has_risk": True,
        "tier": "TIER2_WARNING",
        "notice_date": str(flaw.get("notice_date") or ""),
        "reason": str(flaw.get("reason") or ""),
        "label": f"近1年历史瑕疵警示({flaw.get('notice_date') or '近期'})",
    }


def verified_pool_item(
    cand: Mapping[str, Any],
    vp: Mapping[str, Any],
    policy: Mapping[str, Any],
    *,
    flaw: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Wrap one verified candidate + its operation card into the shared pool-item contract."""
    key = str(vp["strategy_key"])
    flaw_o = _flaw_obj(flaw)
    dn = cand.get("drive_nature") if isinstance(cand.get("drive_nature"), Mapping) else None
    dn_tag = f"｜{dn['label']}（{dn.get('reason', '')}）" if (dn and dn.get("label")) else ""
    reason = (
        f"{vp['strategy_label']}（{vp['wallet_label']}·{vp['rank_label']}）：{VERIFIED_STRATEGIES[key]['desc']}"
        f"{dn_tag}"
        + (f"｜5日主力净流入 {cand['cf5_yi']:+.2f}亿（占成交 {cand['cf5_ratio_pct']:.2f}%）"
           if cand.get("cf5_yi") is not None and cand.get("cf5_ratio_pct") is not None else "｜5日资金数据不全")
        + (f"｜当日主力 {cand['net_inflow_yi']:+.2f}亿" if cand.get("net_inflow_yi") is not None else "｜当日资金未知")
        + (f"｜{cand['resonance_evidence']}" if cand.get("resonance_evidence") else "")
        + (f"｜{cand['mainline_evidence']}" if cand.get("mainline_evidence") else "")
        + (f"｜⚠️{flaw_o['label']}" if flaw_o else "")
    )
    levels = {
        "entry_price_low": round(float(cand.get("close") or 0.0), 2),
        "entry_price_high": vp["limit_price"],
        "stop_loss_price": vp["stop_price"],
        "take_profit_1": None,
        "take_profit_2": None,
        "risk_reward_ratio": None,
        "invalidation_condition": vp["stop_instruction"],
    }
    item = _make_candidate(
        lane="mainline" if key == "domestic_mainline" else "short_term",
        stock_code=str(cand["stock_code"]),
        stock_name=str(cand.get("stock_name") or cand["stock_code"]),
        industry=str(cand.get("industry") or ""),
        close=float(cand.get("close") or 0.0),
        change_pct=float(cand.get("change_pct") or 0.0),
        amount_yi=float(cand.get("amount_yi") or 0.0),
        net_inflow_yi=cand.get("net_inflow_yi"),
        role=f"{vp['strategy_label']}·{vp['wallet_label']}",
        entry_rule=str(vp["buy_instruction"]),
        score=float(cand.get("score") or 0.0),
        action_policy=policy,
        reason=reason,
        sub_strategy=f"verified_{key}",
        levels=levels,
        volume_price_tag=str(vp["strategy_label"]),
        history_flaw_risk=flaw_o,
        style_bucket="ELASTIC" if vp["wallet"] == "main" else "STEADY",
    )
    item.update({
        "strategy_key": key,
        "strategy_label": vp["strategy_label"],
        "action_tier": vp.get("action_tier") or ("A" if key == "first_dip" else "S"),
        "tier_badge": vp.get("tier_badge") or ("⚡ A级小仓解痒" if key == "first_dip" else "🔥 S级重拳出击"),
        "wallet": vp["wallet"],
        "wallet_label": vp["wallet_label"],
        "verified_plan": dict(vp),
        "hold_rule": vp["hold_rule"],
        "exit_rule": vp["sell_instruction"],
        "stop_price": vp["stop_price"],
        "no_chase_pct": float(vp.get("gap_up_skip_pct") or VERIFIED_GAP_UP_SKIP_PCT),
        "no_chase_price": vp["limit_price"],
        "entry_reason": reason,
        "cf5_yi": cand.get("cf5_yi"),
        "cf5_ratio_pct": cand.get("cf5_ratio_pct"),
        "vol20": cand.get("vol20"),
        "mainline_evidence": cand.get("mainline_evidence"),
        "drive_nature": dict(dn) if dn else None,
        "execution_plan": {
            "buy_order_style": vp["buy_instruction"],
            "stop_order_style": vp["stop_instruction"],
            "sell_rule": vp["sell_instruction"],
            "gap_rule": vp["gap_rule"],
            "probe_tranche_pct": vp["weight_pct"],
            "add_tranche_pct": 0.0,
            "add_tranche_rule": "一次买足计划股数，不加仓、不补仓",
            "take_profit_split": vp["sell_instruction"],
            "time_windows": [],
        },
    })
    return item


def _compact_pool_history(by_date: dict[str, Any], keep_latest: int = 2) -> dict[str, Any]:
    """Keep the heavy resonance bench only on the latest pool days (premarket needs the newest one)."""
    keys = sorted(by_date)[-MAX_POOL_DAYS:]
    out = {k: by_date[k] for k in keys}
    for k in keys[:-keep_latest]:
        bucket = out.get(k)
        if not isinstance(bucket, dict):
            continue
        docs = [bucket] + [e for e in (bucket.get("editions") or {}).values() if isinstance(e, dict)]
        for d in docs:
            ctx = d.get("verified_plan_context")
            if isinstance(ctx, dict) and ctx.get("resonance_bench"):
                d["verified_plan_context"] = {kk: vv for kk, vv in ctx.items() if kk != "resonance_bench"}
    return out


def _pool_edition_summary(doc: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(doc, Mapping) or doc.get("status") != "READY":
        return None
    pol = doc.get("action_policy") or {}
    return {
        "edition": str(doc.get("edition") or "post_close"),
        "selection_rule_version": doc.get("selection_rule_version"),
        "trade_date": str(doc.get("trade_date") or ""),
        "execution_date": str(doc.get("execution_date") or ""),
        "data_cutoff_at": str(doc.get("data_cutoff_at") or ""),
        "observed_at": str(doc.get("observed_at") or ""),
        "total_candidates": int(doc.get("total_candidates") or 0),
        "action_level": str(pol.get("action_level") or ""),
        "action_label": str(pol.get("action_label") or ""),
        "position_cap_pct": pol.get("position_cap_pct"),
        "single_stock_cap_pct": pol.get("single_stock_cap_pct"),
    }


def has_restricted_picks(pool: Mapping[str, Any]) -> bool:
    return any(not can_buy(x.get("stock_code")) for x in pool.get("flat_items") or [])


def build_four_lane_pool(
    engine: Engine,
    market_truth: Mapping[str, Any] | None = None,
    *,
    trade_date: str | None = None,
    top_n: int = DEFAULT_RECOMMEND_TOP_N,
    persist: bool = True,
    force: bool = False,
) -> dict[str, Any]:
    """Generate the authoritative daily pool from the frozen verified dual-wallet rules."""
    del top_n  # pool size is fixed by the verified wallet slots
    truth = dict(market_truth) if market_truth else load_market_truth(engine, trade_date=trade_date)
    td = str(truth.get("trade_date") or trade_date or "")
    if not td or truth.get("status") != "READY":
        return {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": td, "lanes": {}, "flat_items": []}
    if persist:
        ready, block_reason = is_post_close_trade_date_ready(engine, td)
        if not ready:
            return {
                "schema": POOL_SCHEMA,
                "status": "UNAVAILABLE",
                "trade_date": td,
                "reason": block_reason,
                "lanes": {},
                "flat_items": [],
            }

    hist_doc = _kv_read(engine, ACTION_POOL_KEY) or {"schema": POOL_SCHEMA, "by_date": {}}
    by_date: dict[str, dict[str, Any]] = dict(hist_doc.get("by_date") or {})
    existing = by_date.get(td) if isinstance(by_date.get(td), dict) else None
    # A prior close is an archive. The morning refresh may recompute privately, never relabel it.
    if (persist and existing and existing.get("status") == "READY"
            and existing.get("selection_rule_version") != SELECTION_RULE_VERSION
            and (existing.get("auction_confirmed_at") or td < _now_shanghai().date().isoformat())):
        return existing
    if (
        not force
        and existing
        and existing.get("schema") == POOL_SCHEMA
        and existing.get("status") == "READY"
        and existing.get("truth_hash") == truth.get("truth_hash")
        and existing.get("verified_strategy_version") == VERIFIED_STRATEGY_VERSION
        and existing.get("selection_rule_version") == SELECTION_RULE_VERSION
        and (existing.get("auction_confirmed_at") or not has_restricted_picks(existing))
        and isinstance(existing.get("etf_trend_wallet"), dict)
        and isinstance((existing.get("mainline_radar") or {}).get("hot_clusters"), list)
    ):
        return existing

    sentiment = truth.get("sentiment") or {}
    observed_at = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    plan = build_post_close_plan(engine, td, record_audit=persist)
    base_doc: dict[str, Any] = {
        "schema": POOL_SCHEMA,
        "edition": "post_close",
        "trade_date": td,
        "close_trade_date": str(truth.get("close_trade_date") or td),
        "applicable_trade_date": str(truth.get("applicable_trade_date") or ""),
        "data_cutoff_at": f"{td} 15:00:00",
        "observed_at": observed_at,
        "truth_hash": truth.get("truth_hash"),
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "sentiment_cycle": str(sentiment.get("cycle") or ""),
        "sentiment_label": sentiment.get("label", ""),
        "flow_coverage": plan.get("flow_coverage"),
    }

    if plan["status"] == "WAITING_DATA":
        if (
            not force
            and existing
            and existing.get("status") == "WAITING_DATA"
            and existing.get("truth_hash") == truth.get("truth_hash")
            and existing.get("flow_coverage") == plan.get("flow_coverage")
        ):
            return existing
        decision = decision_summary(status="WAITING_DATA", counts={}, plan_reasons=[], waiting_reason=str(plan["reason"]))
        doc = {
            **base_doc,
            "status": "WAITING_DATA",
            "reason": plan["reason"],
            "decision": decision,
            "action_policy": verified_action_policy({}, decision),
            "lanes": {k: [] for k in LANE_ORDER},
            "flat_items": [],
            "total_candidates": 0,
            "no_trade": True,
            "light": decision["light"],
            "position_cap_pct": 0,
            "single_stock_cap_pct": 0,
        }
        if persist:
            by_date[td] = doc
            _kv_write(engine, ACTION_POOL_KEY, {"schema": POOL_SCHEMA, "updated_at": observed_at, "by_date": _compact_pool_history(by_date)}, updated_by="four_lanes")
        return doc
    if plan["status"] != "READY":
        return {**base_doc, "status": "UNAVAILABLE", "reason": plan.get("reason"), "lanes": {}, "flat_items": []}

    cand_codes = [
        str(c["stock_code"])
        for key in ("domestic_mainline", "icepoint", "first_dip")
        for c in ((plan.get("candidates") or {}).get(key) or [])
    ]
    critical, flaw_map = load_stock_risk_flags(engine, td, stock_codes=cand_codes)
    buy_d, sell_d = next_trade_dates(engine, td, 2)
    counts: dict[str, int] = {}
    picked: list[tuple[dict[str, Any], dict[str, Any]]] = []
    vetoed: list[dict[str, str]] = []
    seen_pick_codes: set[str] = set()
    from server.engine.verified_strategy import STRATEGIES as _VER_STRATS
    overall_rank = 0
    for key in ("domestic_mainline", "icepoint", "first_dip"):
        max_picks = int((_VER_STRATS.get(key) or {}).get("max_picks") or 2)
        key_cnt = 0
        for cand in (plan.get("candidates") or {}).get(key) or []:
            if key_cnt >= max_picks:
                break
            sc_k = str(cand["stock_code"]).zfill(6)
            if not can_buy(sc_k) or sc_k in seen_pick_codes:
                continue
            if sc_k in critical:
                vetoed.append({"stock_code": sc_k, "stock_name": cand["stock_name"], "reason": "近期重大风险公告（立案/退市/造假等）一票否决"})
                continue
            vp_try = build_operation_plan(cand, signal_date=td, buy_date=buy_d, sell_date=sell_d, rank=overall_rank + 1)
            if int(vp_try.get("shares") or 0) <= 0:
                vetoed.append({"stock_code": sc_k, "stock_name": cand["stock_name"], "reason": "5万账户单只预算不足买1手，自动顺延下一只"})
                continue
            overall_rank += 1
            key_cnt += 1
            seen_pick_codes.add(sc_k)
            picked.append((cand, vp_try))
        counts[key] = key_cnt
    ew_above = bool((plan.get("market") or {}).get("ew_above_ma20", True))
    decision = decision_summary(
        status="READY",
        counts=counts,
        plan_reasons=plan.get("reasons") or [],
        crash_lock=bool((plan.get("market") or {}).get("crash_lock")),
        ew_above_ma20=ew_above,
    )
    policy = verified_action_policy(counts, decision)
    flat = [verified_pool_item(c, vp, policy, flaw=flaw_map.get(c["stock_code"])) for c, vp in picked]
    lanes: dict[str, list[dict[str, Any]]] = {k: [] for k in LANE_ORDER}
    for it in flat:
        lanes.setdefault(str(it.get("lane") or "short_term"), []).append(it)
    active_styles = [k for k in ("short_term", "swing", "mainline") if lanes[k]]
    dormant_styles = [k for k in LANE_ORDER if k not in active_styles]

    raw_existing_pm = ((existing or {}).get("editions") or {}).get("premarket") if isinstance(existing, dict) else None
    existing_premarket = (
        raw_existing_pm
        if isinstance(raw_existing_pm, dict)
        and raw_existing_pm.get("selection_rule_version") == SELECTION_RULE_VERSION
        and not has_restricted_picks(raw_existing_pm)
        and (not truth.get("truth_hash") or raw_existing_pm.get("truth_hash") == truth.get("truth_hash"))
        else None
    )
    core_doc: dict[str, Any] = {
        **base_doc,
        "status": "READY",
        "stage": "PRE_AUCTION_WATCH",
        "top_n": len(flat),
        "decision": decision,
        "mainline_radar": plan.get("mainline_radar") or {},
        "etf_trend_wallet": plan.get("etf_trend_wallet") or {},
        "flow_audit": plan.get("flow_audit") or {},
        "selection_rule_version": plan["selection_rule_version"],
        "verified_plan_context": plan,
        "dropped_followers": list(plan.get("dropped_followers") or []),
        "risk_vetoed": vetoed,
        "action_policy": policy,
        "active_styles": active_styles,
        "dormant_styles": dormant_styles,
        "frozen_lanes": [],
        "style_reasons": {},
        "elastic_ratio_pct": None,
        "steady_ratio_pct": None,
        "style_mix_label": decision["headline"],
        "style_switch_facts": truth.get("style_switch_facts") or {},
        "no_trade": decision["status"] != "TRADE",
        "light": decision["light"],
        "position_cap_pct": int(policy["position_cap_pct"]),
        "single_stock_cap_pct": int(policy["single_stock_cap_pct"]),
        "sector_concentration_cap_pct": SECTOR_CONCENTRATION_CAP_PCT,
        "intraday_time_windows": [],
        "lane_notes": {
            "short_term": f"5万极简纯股主仓（最多2只 · 🔥 S级重拳≤60%=3万 + ⚡ A级首阴低吸≤20%=1万·严禁补仓 · {VERIFIED_STRATEGY_VERSION}）",
            "swing": "已合并至5万极简纯股主仓（S级 -5%硬止损/+7.5%卖一半提保本/MA5→MA10；A级首阴低吸 -4%止损/+7%止盈/T+1 10:30弱切/T+2 14:50清）",
            "main_wave": "已合并至5万极简纯股主仓",
            "mainline": "🔥 S级重拳出击（5日净流≥8% + 1分钟主动领涨 + 次日09:26红开50%~85%确认，单笔≤3万）",
        },
        "lanes": lanes,
        "flat_items": flat,
        "total_candidates": len(flat),
        "auction_confirmed_at": None,
    }
    post_close_copy = json.loads(json.dumps(core_doc, ensure_ascii=False))
    pool_doc = {
        **core_doc,
        "editions": {
            "post_close": post_close_copy,
            **({"premarket": existing_premarket} if isinstance(existing_premarket, dict) else {}),
        },
        "available_editions": ["post_close"] + (["premarket"] if isinstance(existing_premarket, dict) else []),
        "post_close_summary": _pool_edition_summary(post_close_copy),
        "premarket_summary": _pool_edition_summary(existing_premarket),
    }

    if persist:
        by_date[td] = pool_doc
        _kv_write(engine, ACTION_POOL_KEY, {"schema": POOL_SCHEMA, "updated_at": observed_at, "by_date": _compact_pool_history(by_date)}, updated_by="four_lanes")

    return pool_doc


def save_premarket_action_pool(
    engine: Engine,
    *,
    trade_date: str,
    premarket_doc: Mapping[str, Any],
) -> dict[str, Any]:
    """Persist the 08:30 premarket edition inside ``_daily_action_pool`` alongside ``post_close``."""
    td = str(trade_date)[:10]
    hist_doc = _kv_read(engine, ACTION_POOL_KEY) or {"schema": POOL_SCHEMA, "by_date": {}}
    by_date: dict[str, dict[str, Any]] = dict(hist_doc.get("by_date") or {})
    bucket = dict(by_date.get(td) or {})
    editions = dict(bucket.get("editions") or {})
    if "post_close" not in editions and bucket.get("status") == "READY":
        pc = {k: v for k, v in bucket.items() if k not in {"editions", "available_editions", "post_close_summary", "premarket_summary"}}
        editions["post_close"] = pc

    pm_clean = json.loads(json.dumps(dict(premarket_doc), ensure_ascii=False, default=str))
    pm_clean["edition"] = "premarket"
    editions["premarket"] = pm_clean

    if not bucket:
        bucket = dict(pm_clean)
    bucket["editions"] = editions
    bucket["available_editions"] = [e for e in ("post_close", "premarket") if isinstance(editions.get(e), dict)]
    bucket["post_close_summary"] = _pool_edition_summary(editions.get("post_close"))
    bucket["premarket_summary"] = _pool_edition_summary(editions.get("premarket"))

    observed_at = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    by_date[td] = bucket
    trimmed = {k: by_date[k] for k in sorted(by_date)[-MAX_POOL_DAYS:]}
    _kv_write(
        engine,
        ACTION_POOL_KEY,
        {"schema": POOL_SCHEMA, "updated_at": observed_at, "by_date": trimmed},
        updated_by="four_lanes_premarket",
    )
    return pm_clean


def confirm_auction_pool(
    engine: Engine,
    pool_doc: Mapping[str, Any],
    *,
    quotes_by_code: Mapping[str, Mapping[str, Any]] | None = None,
    market_open_up_pct: float | None = None,
    persist: bool = True,
) -> dict[str, Any]:
    """09:26 gate for S4 asymmetric picks: open gap in [-3.5%, +4%) (+ broad red-open ≥50% for domestic mainline)."""
    if (pool_doc.get("verified_strategy_version")
            and pool_doc.get("selection_rule_version") != SELECTION_RULE_VERSION):
        return {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": pool_doc.get("trade_date"),
                "no_trade": True, "lanes": {}, "flat_items": [],
                "reason": "名单的选股规则版本不匹配，不能在竞价后重选或确认。"}
    updated = json.loads(json.dumps(pool_doc, ensure_ascii=False, default=str))
    items = [dict(x) for x in (updated.get("flat_items") or []) if isinstance(x, dict)]
    if not items and isinstance(updated.get("lanes"), Mapping):
        items = [
            dict(x)
            for ls in (updated.get("lanes") or {}).values()
            for x in (ls or [])
            if isinstance(x, dict)
        ]
    # A previously frozen shortlist may predate this account restriction. Do not
    # introduce new candidates at confirmation, after the auction is observable.
    eligible = [it for it in items if can_buy(it.get("stock_code"))]
    if len(eligible) != len(items):
        items = eligible
        updated.update(total_candidates=len(items), top_n=len(items))
        for rank, it in enumerate(items, 1):
            if it.get("verified_plan"):
                it["verified_plan"]["rank"] = rank
        if not any(not it.get("watch_only") for it in items):
            decision = decision_summary(status="READY", counts={}, plan_reasons=["账户买入范围内无可用候选"])
            updated.update(no_trade=True, decision=decision, light=decision["light"],
                           style_mix_label=decision["headline"], action_policy=verified_action_policy({}, decision),
                           position_cap_pct=0, single_stock_cap_pct=0)
    all_codes = sorted({str(it.get("stock_code") or "").zfill(6) for it in items if it.get("stock_code")})
    qmap: dict[str, dict[str, Any]] = {str(k): dict(v) for k, v in (quotes_by_code or {}).items()}
    td = str(updated.get("trade_date") or "")[:10]
    exec_td = str(updated.get("execution_date") or updated.get("applicable_trade_date") or "")[:10]

    def _quote_is_fresh(row_dt: Any) -> bool:
        d = str(row_dt or "").strip()[:10]
        if not d:
            return False
        if exec_td:
            return d == exec_td
        if td:
            return d > td
        return True

    def _current_quote_is_fresh(snap_at: Any, sync_at: Any) -> bool:
        ts = str(snap_at or sync_at or "").strip()[:19]
        if len(ts) < 10:
            return False
        d = ts[:10]
        if exec_td:
            if d != exec_td:
                return False
            # Strictly accept 09:25..09:29 official auction window (exclude 09:30+ continuous prices)
            if len(ts) >= 16 and not ("09:25" <= ts[11:16] < "09:30"):
                return False
            return True
        if td:
            return d > td
        return True

    if not qmap and all_codes:
        ph = ",".join(f":q{i}" for i in range(len(all_codes)))
        params = {f"q{i}": c for i, c in enumerate(all_codes)}
        now_hhmm = _now_shanghai().strftime("%H:%M")
        prefer_snapshot_open = bool(exec_td and now_hhmm >= "09:30")
        with engine.connect() as conn:
            def _load_snapshot_open(codes_subset: list[str]) -> None:
                if not codes_subset:
                    return
                mph = ",".join(f":m{i}" for i in range(len(codes_subset)))
                try:
                    rows = conn.execute(
                        text(
                            f"SELECT stock_code, open, price, pre_close, change_pct, trade_date "
                            f"FROM sm_stock_snapshot WHERE stock_code IN ({mph})"
                        ),
                        {f"m{i}": c for i, c in enumerate(codes_subset)},
                    ).fetchall()
                    for sc, op, px, pre, pct, rdt in rows:
                        if not _quote_is_fresh(rdt):
                            continue
                        op_f = float(op or 0)
                        if op_f <= 0:
                            continue
                        qmap[str(sc).zfill(6)] = {
                            "open": op_f,
                            "pre_close": float(pre or 0),
                            "change_pct": float(pct or 0),
                        }
                except Exception as exc:
                    _LOG.warning("confirm_auction_pool sm_stock_snapshot read failed: %s", exc)

            def _load_current_quotes(codes_subset: list[str]) -> None:
                if not codes_subset:
                    return
                cph = ",".join(f":c{i}" for i in range(len(codes_subset)))
                try:
                    cur_rows = conn.execute(
                        text(
                            f"SELECT stock_code, price, `change`, change_pct, snapshot_at, etl_sync_at "
                            f"FROM sm_stock_current WHERE stock_code IN ({cph})"
                        ),
                        {f"c{i}": c for i, c in enumerate(codes_subset)},
                    ).fetchall()
                    for sc, px, chg, pct, snap_at, sync_at in cur_rows:
                        if not _current_quote_is_fresh(snap_at, sync_at):
                            continue
                        px_f = float(px or 0)
                        if px_f <= 0:
                            continue
                        pre_f = (px_f - float(chg)) if chg is not None else 0.0
                        qmap[str(sc).zfill(6)] = {
                            "open": px_f,
                            "pre_close": pre_f if pre_f > 0 else 0.0,
                            "change_pct": float(pct or 0),
                        }
                except Exception as exc:
                    _LOG.warning("confirm_auction_pool sm_stock_current read failed: %s", exc)

            def _load_minute_open(codes_subset: list[str]) -> None:
                if not codes_subset or not exec_td:
                    return
                mph = ",".join(f":mn{i}" for i in range(len(codes_subset)))
                try:
                    from server.common.db import get_minute_engine
                    min_eng = get_minute_engine()
                except Exception:
                    min_eng = None
                target_eng = min_eng if (min_eng is not None and getattr(engine.dialect, "name", "") != "sqlite") else engine
                try:
                    with target_eng.connect() as mconn:
                        mrows = mconn.execute(
                            text(
                                f"SELECT stock_code, open, trade_time "
                                f"FROM sm_stock_minute "
                                f"WHERE trade_date = :d AND stock_code IN ({mph}) AND open > 0 "
                                f"ORDER BY stock_code ASC, trade_time ASC"
                            ),
                            {"d": exec_td, **{f"mn{i}": c for i, c in enumerate(codes_subset)}},
                        ).fetchall()
                    for sc, op, _tt in mrows:
                        code6 = str(sc).zfill(6)
                        if code6 in qmap:
                            continue
                        op_f = float(op or 0)
                        if op_f > 0:
                            qmap[code6] = {"open": op_f, "pre_close": 0.0, "change_pct": 0.0}
                except Exception as exc:
                    _LOG.warning("confirm_auction_pool sm_stock_minute open fallback failed: %s", exc)

            # After 09:30 continuous trading starts, sm_stock_current.price is no longer the auction open;
            # never contaminate auction_open with intraday continuous prices. Prefer close snapshot, then
            # earliest minute bar open, and only fall back to sm_stock_current if its timestamp is strictly
            # inside the official 09:25..09:29 auction window (enforced by _current_quote_is_fresh).
            if prefer_snapshot_open:
                _load_snapshot_open(all_codes)
                _load_minute_open([c for c in all_codes if c not in qmap])
                _load_current_quotes([c for c in all_codes if c not in qmap])
            else:
                _load_current_quotes(all_codes)
                _load_snapshot_open([c for c in all_codes if c not in qmap])

    # Resolve broad-market 09:26 red-open breadth for domestic_mainline confirmation (once per call)
    resolved_open_up = market_open_up_pct
    needs_mkt_open = any(
        bool((it.get("verified_plan") or {}).get("requires_market_open_up_pct"))
        or str(it.get("strategy_key") or "") == "domestic_mainline"
        for it in items
        if not it.get("watch_only")
    )
    if resolved_open_up is None and needs_mkt_open and exec_td:
        now_hhmm_b = _now_shanghai().strftime("%H:%M")
        try:
            with engine.connect() as conn:
                if now_hhmm_b < "09:30":
                    b_row = conn.execute(
                        text(
                            "SELECT COUNT(*) AS n, SUM(CASE WHEN change_pct > 0 THEN 1 ELSE 0 END) AS up_n "
                            "FROM sm_stock_current "
                            "WHERE price > 0 AND LEFT(CAST(snapshot_at AS CHAR), 10) = :d "
                            "AND SUBSTR(CAST(snapshot_at AS CHAR), 12, 5) BETWEEN '09:25' AND '09:29' "
                            "AND (stock_code LIKE '00%' OR stock_code LIKE '30%' "
                            "     OR stock_code LIKE '60%' OR stock_code LIKE '68%')"
                        ),
                        {"d": exec_td},
                    ).fetchone()
                    if b_row and int(b_row[0] or 0) >= 1000:
                        resolved_open_up = round(float(b_row[1] or 0) / float(b_row[0]) * 100.0, 2)
                if resolved_open_up is None:
                    s_row = conn.execute(
                        text(
                            "SELECT COUNT(*) AS n, SUM(CASE WHEN open > pre_close THEN 1 ELSE 0 END) AS up_n "
                            "FROM sm_stock_snapshot "
                            "WHERE trade_date = :d AND open > 0 AND pre_close > 0 "
                            "AND (stock_code LIKE '00%' OR stock_code LIKE '30%' "
                            "     OR stock_code LIKE '60%' OR stock_code LIKE '68%')"
                        ),
                        {"d": exec_td},
                    ).fetchone()
                    if s_row and int(s_row[0] or 0) >= 1000:
                        resolved_open_up = round(float(s_row[1] or 0) / float(s_row[0]) * 100.0, 2)
                if resolved_open_up is None:
                    obs_up = conn.execute(
                        text(
                            "SELECT positive_breadth_pct FROM sm_intraday_alert_observation "
                            "WHERE trade_date = :d AND session_minute <= 1 ORDER BY session_minute ASC LIMIT 1"
                        ),
                        {"d": exec_td},
                    ).scalar()
                    if obs_up is not None:
                        resolved_open_up = round(float(obs_up), 2)
        except Exception as exc:
            _LOG.warning("confirm_auction_pool market_open_up_pct read failed: %s", exc)

    exec_cnt = inv_cnt = watch_cnt = pend_cnt = 0
    for item in items:
        if item.get("watch_only"):
            item["auction_status"] = "WATCH_ONLY"
            item["stage"] = "WATCH_ONLY"
            watch_cnt += 1
            continue
        sc = str(item["stock_code"]).zfill(6)
        q = qmap.get(sc)
        if not q or float(q.get("open") or 0) <= 0:
            item["auction_status"] = "PENDING_AUCTION"
            item["stage"] = "PRE_AUCTION_WATCH"
            item["auction_note"] = "竞价快照暂缺，待开盘观察"
            pend_cnt += 1
            continue
        op = float(q["open"])
        vp = dict(item.get("verified_plan") or {})
        pre = float(q.get("pre_close") or vp.get("signal_close") or item.get("close") or 0)
        gap_pct = round((op / pre - 1.0) * 100.0, 8) if pre > 0 else float(q.get("change_pct") or 0)
        lim = _limit_ratio(sc, item.get("stock_name", ""), trade_date=td or None)
        strat_k = str(vp.get("strategy_key") or item.get("strategy_key") or "")
        req_open_up = vp.get("requires_market_open_up_pct")
        max_open_up = vp.get("max_market_open_up_pct")
        if req_open_up is None and strat_k == "domestic_mainline":
            req_open_up = 50.0
        if max_open_up is None and strat_k == "domestic_mainline":
            max_open_up = 85.0
        gap_up_cap = float(vp.get("gap_up_skip_pct") or VERIFIED_GAP_UP_SKIP_PCT)
        gap_dn_cap = float(vp.get("gap_down_skip_pct") if vp.get("gap_down_skip_pct") is not None else -3.5)
        status, note = verified_auction_gate(
            gap_pct,
            at_limit=bool(pre > 0 and op >= pre * lim * 0.997),
            requires_market_open_up_pct=float(req_open_up) if req_open_up else None,
            max_market_open_up_pct=float(max_open_up) if max_open_up else None,
            market_open_up_pct=resolved_open_up,
            gap_up_skip_pct=gap_up_cap,
            gap_down_skip_pct=gap_dn_cap,
        )
        item["auction_open"] = round(op, 2)
        item["auction_gap_pct"] = round(gap_pct, 2)
        item["auction_status"] = status
        item["stage"] = status
        item["auction_note"] = note
        item["auction_reason_code"] = "AUCTION_PASS" if status == "EXECUTABLE" else "VERIFIED_GAP_RULE"
        if status == "EXECUTABLE":
            exec_cnt += 1
            if vp.get("strategy_key"):
                item["verified_plan"] = build_operation_plan(
                    {
                        "stock_code": sc,
                        "strategy_key": vp["strategy_key"],
                        "close": vp.get("signal_close") or pre,
                        "requires_market_open_up_pct": req_open_up,
                        "max_market_open_up_pct": max_open_up,
                        "slot_weight_pct": vp.get("slot_weight_pct") or vp.get("weight_pct"),
                        "is_20cm": vp.get("is_20cm"),
                    },
                    signal_date=str(vp.get("signal_date") or td),
                    buy_date=str(vp.get("buy_date") or ""),
                    sell_date=str(vp.get("sell_date") or ""),
                    rank=int(vp.get("rank") or 1),
                    entry_price=op,
                )
                item["stop_price"] = item["verified_plan"]["stop_price"]
                item["stop_loss_price"] = item["verified_plan"]["stop_price"]
                item["hard_stop_price"] = item["verified_plan"]["stop_price"]
                item["entry_rule"] = item["verified_plan"]["buy_instruction"]
        elif status == "PENDING_AUCTION":
            pend_cnt += 1
        else:
            inv_cnt += 1

    lanes: dict[str, list[dict[str, Any]]] = {k: [] for k in LANE_ORDER}
    for it in items:
        lanes.setdefault(str(it.get("lane") or "short_term"), []).append(it)
    updated["flat_items"] = items
    updated["lanes"] = lanes
    updated["stage"] = "AUCTION_CONFIRMED"
    updated["market_open_up_pct"] = resolved_open_up
    updated["auction_summary"] = {
        "executable": exec_cnt,
        "invalidated": inv_cnt,
        "watch_only": watch_cnt,
        "pending": pend_cnt,
        "market_open_up_pct": resolved_open_up,
    }
    updated["auction_confirmed_at"] = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    if persist and td:
        hist_doc = _kv_read(engine, ACTION_POOL_KEY) or {"schema": POOL_SCHEMA, "by_date": {}}
        by_date = dict(hist_doc.get("by_date") or {})
        existing = dict(by_date.get(td) or {})
        editions = dict(existing.get("editions") or updated.get("editions") or {})
        active_ed = str(updated.get("edition") or "post_close")
        editions[active_ed] = {k: v for k, v in updated.items() if k not in {"editions", "available_editions", "post_close_summary", "premarket_summary"}}
        updated["editions"] = editions
        updated["available_editions"] = [e for e in ("post_close", "premarket") if isinstance(editions.get(e), dict)]
        updated["post_close_summary"] = _pool_edition_summary(editions.get("post_close"))
        updated["premarket_summary"] = _pool_edition_summary(editions.get("premarket"))
        by_date[td] = updated
        _kv_write(
            engine,
            ACTION_POOL_KEY,
            {"schema": POOL_SCHEMA, "updated_at": updated["auction_confirmed_at"], "by_date": _compact_pool_history(by_date)},
            updated_by="four_lanes_auction",
        )
    return updated


def evaluate_holding_handoffs(
    holdings: Sequence[Mapping[str, Any]],
    market_truth: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Apply explicit dynamic handoff rules and one-way anti-bagholding stop redline (Item 5)."""
    mainlines_list = list(market_truth.get("mainlines") or [])
    mainlines = {str(m.get("name")): str(m.get("stage")) for m in mainlines_list}
    top3_member_codes: set[str] = set()
    for m in mainlines_list:
        for c in (m.get("member_codes") or []):
            top3_member_codes.add(str(c).strip().zfill(6))
        for grp in ("leaders", "mid_caps", "low_catchups"):
            for it in (m.get(grp) or []):
                top3_member_codes.add(str(it.get("stock_code") or "").strip().zfill(6))

    huddle_collapse = bool((market_truth.get("style_switch_facts") or {}).get("huddle_collapse"))
    actions: list[dict[str, Any]] = []
    for h in holdings:
        code = str(h.get("stock_code") or "").strip().zfill(6)
        name = str(h.get("stock_name") or h.get("short_name") or code)
        lane = str(h.get("lane") or "swing")
        close = float(h.get("close") or 0)
        ma5 = float(h.get("ma5") or 0)
        ma10 = float(h.get("ma10") or 0)
        ma20 = float(h.get("ma20") or 0)
        pnl_pct = float(h.get("pnl_pct") or 0)
        chg_pct = float(h.get("change_pct") or 0)
        ml_name = str(h.get("mainline_name") or h.get("industry") or "")
        ml_stage = mainlines.get(ml_name, "")
        in_top3_ml = bool(ml_stage in {"START", "FERMENT"} or code in top3_member_codes)
        vol_ratio = float(h.get("vol_ratio_5d") or 1.0)
        chg_2d = float(h.get("change_2d_pct") or 0)
        stop_px = float(h.get("stop_loss_price") or h.get("hard_stop_price") or 0)
        vwap = float(h.get("vwap") or h.get("intraday_avg_price") or 0)
        intraday_vol_ratio = float(h.get("intraday_vol_ratio") or vol_ratio or 1.0)
        is_limit_up = bool(h.get("is_limit_up")) or chg_pct >= price_limit_threshold_pct(code, name)

        # Redline 1: Structural stop breach OR hard drawdown stop (NEVER downgrade losing position into longer lane!)
        stop_limit = -8.0 if lane == "real_holding" else (-5.0 if lane == "short_term" else (-6.0 if lane == "swing" else -7.0))
        if (
            (stop_px > 0 and close > 0 and close < stop_px)
            or pnl_pct <= stop_limit
            or (ma10 > 0 and close > 0 and close < ma10 * 0.985 and pnl_pct < 0)
        ):
            deep_prefix = f"已深度破位/亏损 {pnl_pct:+.2f}%" if pnl_pct <= -10.0 else f"触及结构止损/破10日线（浮亏 {pnl_pct:+.2f}%）"
            actions.append(
                {
                    "stock_code": code,
                    "stock_name": name,
                    "from_lane": lane,
                    "to_lane": "EXIT_STOP",
                    "rule": "反死扛硬红线",
                    "action": f"{deep_prefix}，严禁补仓或将短线拿成波段死扛，反抽减仓/用对手价保护价果断止损出局",
                }
            )
            continue

        # Redline 1.5 (Anti-Trap Detail 3): Logic-broken early cut BEFORE waiting for -8% hard stop!
        net_inflow = float(h.get("net_inflow") or h.get("main_net_inflow") or 0.0)
        broke_ma_with_vol = bool(
            close > 0
            and ((ma5 > 0 and close < ma5) or (ma10 > 0 and close < ma10))
            and vol_ratio >= 1.2
            and (net_inflow < 0.0 or chg_pct <= -1.5)
        )
        logic_broken = bool(
            h.get("logic_broken")
            or ml_stage == "EBB"
            or huddle_collapse
            or broke_ma_with_vol
        )
        if logic_broken and not is_limit_up and pnl_pct < 3.0:
            why_parts = []
            if ml_stage == "EBB":
                why_parts.append(f"所属板块({ml_name})退潮")
            if huddle_collapse:
                why_parts.append("抱团瓦解")
            if broke_ma_with_vol:
                why_parts.append("放量破5/10日均线伴资金流出")
            why_txt = "、".join(why_parts) or "买入逻辑证伪"
            actions.append(
                {
                    "stock_code": code,
                    "stock_name": name,
                    "from_lane": lane,
                    "to_lane": "EARLY_CUT",
                    "rule": "逻辑证伪提前纠错",
                    "action": f"逻辑证伪（{why_txt}，当前盈亏 {pnl_pct:+.2f}%），不等跌到-8%硬止损，次日反抽即果断纠错离场",
                }
            )
            continue

        # Redline 2: Short-term promoted to trend/main_wave when entering Top-3 mainline & trending along MA5/MA10
        if (
            lane == "short_term"
            and in_top3_ml
            and pnl_pct >= 2.0
            and ((ma5 > 0 and close >= ma5) or (ma10 > 0 and ma5 >= ma10 and close >= ma10))
        ):
            actions.append(
                {
                    "stock_code": code,
                    "stock_name": name,
                    "from_lane": "short_term",
                    "to_lane": "main_wave",
                    "rule": "短线→主升/趋势换轨",
                    "action": "走强进入 Top-3 主线且沿 MA5/MA10 走趋势，自动切换为主升/趋势锁仓（破5日线减半、破10日线清仓）",
                }
            )
            continue

        # Redline 3: Short-term next-day below expectation / VWAP volume breakdown -> cash in!
        if lane == "short_term" and not is_limit_up:
            vwap_broken = bool(vwap > 0 and close > 0 and close < vwap and intraday_vol_ratio >= 1.0)
            broken_support = bool(
                (ma5 > 0 and close > 0 and close < ma5)
                or vwap_broken
                or (chg_pct < 0 and pnl_pct < 2.0)
                or huddle_collapse
            )
            if broken_support:
                reason_vwap = "放量砸破 VWAP 分时均价线且反抽无力" if vwap_broken else "次日不板/破5日线承接（含抱团瓦解风险）"
                actions.append(
                    {
                        "stock_code": code,
                        "stock_name": name,
                        "from_lane": "short_term",
                        "to_lane": "EXIT_CASH_IN",
                        "rule": "短线不及预期/破VWAP兑现",
                        "action": f"{reason_vwap}，果断兑现，严禁把短线拿成波段死扛",
                    }
                )
                continue

        if lane == "mainline" and ml_stage in {"CLIMAX", "EBB"}:
            if ma20 > 0 and close >= ma20 and vol_ratio <= 1.1 and pnl_pct >= -2.0:
                actions.append(
                    {
                        "stock_code": code,
                        "stock_name": name,
                        "from_lane": "mainline",
                        "to_lane": "swing",
                        "rule": "主线→波段交接",
                        "action": "主线进入高潮/退潮但趋势中军缩量守住20日线，降频转为波段管理（破10日线止损）",
                    }
                )
            else:
                actions.append(
                    {
                        "stock_code": code,
                        "stock_name": name,
                        "from_lane": "mainline",
                        "to_lane": "EXIT_MAINLINE_EBB",
                        "rule": "主线退潮退出",
                        "action": f"所属主线 {ml_name} 进入{ml_stage}，高位题材股无条件兑现退出",
                    }
                )
        elif lane == "swing" and ma5 > 0 and close > ma5 * 1.02 and chg_2d >= 8.0 and pnl_pct >= 5.0:
            actions.append(
                {
                    "stock_code": code,
                    "stock_name": name,
                    "from_lane": "swing",
                    "to_lane": "main_wave",
                    "rule": "波段→主升浪交接",
                    "action": "波段低吸票放量加速，切换为主升浪移动止盈（抬高止损至5日线）",
                }
            )
    return actions


def compute_four_lane_scorecard(
    engine: Engine,
    *,
    as_of_date: str | None = None,
    persist: bool = True,
) -> dict[str, Any]:
    """Backfill 1/3/5/10d T+1 open returns (ALL vs FILLABLE) for persisted 4-lane pools."""
    hist_doc = _kv_read(engine, ACTION_POOL_KEY) or {}
    by_date: dict[str, dict[str, Any]] = dict(hist_doc.get("by_date") or {})
    end_d = as_of_date or max(by_date, default=_now_shanghai().date().isoformat())
    tds = _recent_trade_dates(engine, end_d, limit=90)
    td_idx = {d: i for i, d in enumerate(tds)}
    next_td = {tds[i]: tds[i + 1] for i in range(len(tds) - 1)}

    signals: list[tuple[str, str, str, str]] = []
    for d, doc in sorted(by_date.items()):
        for lane_key, items in (doc.get("lanes") or {}).items():
            for it in items:
                if it.get("watch_only"):
                    continue
                signals.append((lane_key, d, str(it["stock_code"]), str(it.get("stock_name") or "")))

    kmap: dict[str, dict[str, tuple[float, float, float, float, float, float]]] = defaultdict(dict)
    codes = sorted({s[2] for s in signals})
    if codes and tds:
        min_d = tds[0]
        with engine.connect() as conn:
            for i in range(0, len(codes), 300):
                chunk = codes[i:i + 300]
                ph = ",".join(f":s{j}" for j in range(len(chunk)))
                rows = conn.execute(
                    text(
                        f"SELECT stock_code, trade_date, open, high, low, close, volume, pre_close "
                        f"FROM sm_stock_kline WHERE k_type=1 AND adjust_type=0 "
                        f"AND trade_date >= :min_d AND stock_code IN ({ph})"
                    ),
                    {"min_d": min_d, **{f"s{j}": c for j, c in enumerate(chunk)}},
                ).fetchall()
                for sc, td_v, op, hi, lo, cl, vol, pre in rows:
                    kmap[str(sc).zfill(6)][str(td_v)[:10]] = (
                        float(op or 0), float(hi or 0), float(lo or 0),
                        float(cl or 0), float(vol or 0), float(pre or 0),
                    )

    lane_stats: dict[str, dict[str, Any]] = {}
    for lane_key in LANE_ORDER:
        sub = [s for s in signals if s[0] == lane_key]
        eval_n = unfill_n = 0
        rets_all: dict[int, list[float]] = {1: [], 3: [], 5: [], 10: []}
        rets_fill: dict[int, list[float]] = {1: [], 3: [], 5: [], 10: []}
        for _, sig_d, sc, sn in sub:
            entry_d = next_td.get(sig_d)
            if not entry_d or entry_d not in td_idx:
                continue
            bar = kmap[sc].get(entry_d)
            if not bar or bar[0] <= 0 or bar[4] <= 0:
                continue
            op, hi, lo, cl, vol, pre = bar
            e_idx = td_idx[entry_d]
            if pre <= 0 and e_idx > 0:
                pb = kmap[sc].get(tds[e_idx - 1])
                if pb:
                    pre = pb[3]
            lim = _limit_ratio(sc, sn, trade_date=entry_d)
            unfill = pre > 0 and op >= pre * lim * 0.997
            eval_n += 1
            if unfill:
                unfill_n += 1
            for h in (1, 3, 5, 10):
                if e_idx + h >= len(tds):
                    continue
                eb = kmap[sc].get(tds[e_idx + h])
                if eb and eb[3] > 0:
                    ret = (eb[3] / op - 1.0) * 100.0
                    rets_all[h].append(ret)
                    if not unfill:
                        rets_fill[h].append(ret)

        def _agg(vals: list[float]) -> dict[str, Any]:
            if len(vals) < 10:
                return {"n": len(vals), "status": "未知(样本不足<10)", "avg_pct": round(statistics.mean(vals), 2) if vals else None}
            wins = [v for v in vals if v > 0]
            losses = [v for v in vals if v < 0]
            plr = round(statistics.mean(wins) / abs(statistics.mean(losses)), 2) if (wins and losses) else None
            return {
                "n": len(vals),
                "status": "READY",
                "avg_pct": round(statistics.mean(vals), 2),
                "median_pct": round(statistics.median(vals), 2),
                "win_rate_pct": round(len(wins) * 100.0 / len(vals), 1),
                "plr": plr,
                "max_loss_pct": round(min(vals), 2),
            }

        lane_stats[lane_key] = {
            "lane_name": LANE_META[lane_key]["name"],
            "evaluated": eval_n,
            "unfillable": unfill_n,
            "unfillable_pct": round(unfill_n * 100.0 / eval_n, 1) if eval_n else 0.0,
            "horizons": {
                f"{h}d": {"all": _agg(rets_all[h]), "fillable": _agg(rets_fill[h])}
                for h in (1, 3, 5, 10)
            },
        }

    scorecard = {
        "schema": SCORECARD_SCHEMA,
        "as_of_date": end_d,
        "updated_at": _now_shanghai().strftime("%Y-%m-%d %H:%M:%S"),
        "pool_days_recorded": len(by_date),
        "entry_basis": "T+1开盘价买入（双口径：全口径 vs 剔除一字板/开盘涨停可成交口径）",
        "lanes": lane_stats,
    }
    if persist:
        _kv_write(engine, SCORECARD_KEY, scorecard, updated_by="four_lanes_scorecard")
    return scorecard


def load_action_pool(
    engine: Engine,
    trade_date: str | None = None,
    *,
    edition: str = "auto",
) -> dict[str, Any]:
    """Load persisted unified 4-lane pool (supports ``auto``, ``post_close``, ``premarket``).

    Guards against pre-15:00 bogus same-day ``post_close`` entries: before 15:00 on a trading day,
    an unclosed same-day ``post_close`` bucket is ignored so the valid prior-close / premarket pool serves.
    """
    doc = _kv_read(engine, ACTION_POOL_KEY) or {}
    by_date = doc.get("by_date") or {}
    if not by_date:
        return {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": str(trade_date or ""), "lanes": {}, "flat_items": []}

    now_sh = _now_shanghai()
    today_str = now_sh.date().isoformat()
    before_close = now_sh.hour < 15

    def _bucket_valid(d_key: str, b: Any) -> bool:
        if not isinstance(b, dict):
            return False
        if d_key > today_str:
            return False
        if d_key == today_str and before_close:
            # Before 15:00 close, never serve a bogus today post_close snapshot
            return False
        return True

    req_key = str(trade_date or "").strip()[:10]
    if req_key and _bucket_valid(req_key, by_date.get(req_key)):
        key = req_key
    elif req_key and (req_key > today_str or (req_key == today_str and before_close)):
        valid_keys = [d for d in sorted(by_date) if _bucket_valid(d, by_date.get(d))]
        if not valid_keys:
            return {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": req_key, "lanes": {}, "flat_items": []}
        key = valid_keys[-1]
    elif req_key:
        key = req_key
    else:
        valid_keys = [d for d in sorted(by_date) if _bucket_valid(d, by_date.get(d))]
        if not valid_keys:
            return {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": "", "lanes": {}, "flat_items": []}
        key = valid_keys[-1]

    bucket = by_date.get(key)
    if not isinstance(bucket, dict):
        return {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": key, "lanes": {}, "flat_items": []}

    editions = bucket.get("editions") if isinstance(bucket.get("editions"), dict) else {}
    pc_ed = editions.get("post_close") if isinstance(editions.get("post_close"), dict) else None
    pm_ed = editions.get("premarket") if isinstance(editions.get("premarket"), dict) else None
    if pm_ed and pc_ed and (
        (pc_ed.get("truth_hash") and pm_ed.get("truth_hash") != pc_ed.get("truth_hash"))
        or pm_ed.get("verified_strategy_version") != pc_ed.get("verified_strategy_version")
        or (pm_ed.get("selection_rule_version") != pc_ed.get("selection_rule_version")
            and not (pm_ed.get("rebuilt_before_auction")
                     and pm_ed.get("selection_rule_version") == SELECTION_RULE_VERSION))
    ):
        pm_ed = None
    req_ed = str(edition or "auto").strip().lower()
    chosen: dict[str, Any]
    if req_ed == "premarket":
        if not isinstance(pm_ed, dict):
            return {
                "schema": POOL_SCHEMA,
                "status": "UNAVAILABLE",
                "reason": "premarket_edition_missing",
                "trade_date": key,
                "lanes": {},
                "flat_items": [],
            }
        chosen = dict(pm_ed)
    elif req_ed == "post_close" and isinstance(pc_ed, dict):
        chosen = dict(pc_ed)
    elif req_ed == "auto" and isinstance(pm_ed, dict):
        chosen = dict(pm_ed)
    elif isinstance(pc_ed, dict):
        chosen = dict(pc_ed)
    else:
        chosen = dict(bucket)

    chosen["available_editions"] = (
        (["post_close"] if isinstance(pc_ed, dict) else [])
        + (["premarket"] if isinstance(pm_ed, dict) else [])
    ) or [str(chosen.get("edition") or "post_close")]
    chosen["post_close_summary"] = _pool_edition_summary(pc_ed or bucket)
    chosen["premarket_summary"] = _pool_edition_summary(pm_ed)
    return chosen


def load_scorecard(engine: Engine) -> dict[str, Any]:
    doc = _kv_read(engine, SCORECARD_KEY)
    if doc and isinstance(doc.get("lanes"), dict):
        return doc
    return {"schema": SCORECARD_SCHEMA, "as_of_date": "", "pool_days_recorded": 0, "lanes": {}}
