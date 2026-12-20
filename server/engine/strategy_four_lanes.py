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
import math
import statistics
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.common.analysis_pool_receipt import DEFAULT_RECOMMEND_TOP_N
from server.engine.market_truth import (
    _kv_read,
    _kv_write,
    _recent_trade_dates,
    compute_market_mood_score,
    evaluate_recommend_action_policy,
    load_market_truth,
    price_limit_threshold_pct,
)

POOL_SCHEMA = "probiga.daily-action-pool.v2"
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
    net_inflow_yi: float,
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
) -> dict[str, Any]:
    meta = LANE_META[lane]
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
    return {
        "lane": lane,
        "lane_name": meta["name"],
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
        "net_inflow_yi": round(net_inflow_yi, 2),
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
        "watch_only": is_watch,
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
) -> dict[str, Any]:
    """OOS-verified 4-category independent scorer & round-robin Top-N selector.

    Pure function shared verbatim by production ``build_four_lane_pool``,
    ``sync_analysis_fast`` publication mapping, and zero-lookahead OOS backtests.
    """
    lanes: dict[str, list[dict[str, Any]]] = {k: [] for k in LANE_ORDER}
    lane_notes: dict[str, str] = {}
    if day_df is None or day_df.empty:
        for k in LANE_ORDER:
            lane_notes[k] = "无可用行情标的"
        return {"lanes": lanes, "flat_items": [], "lane_notes": lane_notes, "scored_df": pd.DataFrame()}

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
    dist_ma20 = _num_col(df, "dist_ma20")
    if dist_ma20.isna().all() and ma20.notna().any():
        dist_ma20 = (close / ma20.replace(0, np.nan) - 1.0) * 100.0
    amount_ratio_5 = _num_col(df, "amount_ratio_5")
    if amount_ratio_5.isna().all() and amount_ma5.notna().any():
        amount_ratio_5 = amount / amount_ma5.replace(0, np.nan)

    main_net = _num_col(df, "main_net_inflow")
    flow_5d = _num_col(df, "flow_5d")
    flow_20d = _num_col(df, "flow_20d")
    zt_5d = _num_col(df, "zt_5d", 0.0).fillna(0.0)

    # Board / security-type / date versioned limit threshold
    lim_pct = pd.Series(
        [price_limit_threshold_pct(c, n, trade_date=trade_date) for c, n in zip(codes, names)],
        index=df.index,
        dtype=float,
    )
    is_st = names.str.upper().str.contains("ST|退", regex=True)
    is_zt = change_pct >= lim_pct
    is_one_word_up = (open_px > 0) & (open_px == high_px) & (open_px == low_px) & is_zt

    # Base factor scores (identical to OOS-verified equations; preserve pre-scored columns in minimal test frames)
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
            + (_series_score(amount_ratio_5, 0.5, 2.2) - 50.0) * 0.10
            + (_series_score(turnover, 0.5, 8.0) - 50.0) * 0.08
            - (_series_score(volatility_20, 2.5, 9.0) - 50.0).clip(lower=0.0) * 0.10
        ).clip(0.0, 100.0)
    else:
        df["technical_score"] = _num_col(df, "technical_score", 60.0).fillna(_num_col(df, "short_term_score", 60.0)).fillna(60.0).clip(0.0, 100.0)

    # Fundamental / growth / valuation / risk (PIT finance; neutral 50 when unavailable in tiny test DB)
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
        df["capital_score"] = _num_col(df, "capital_score", 50.0).fillna(50.0).clip(0.0, 100.0)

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

    # 4 Strategy-Aligned Independent Category Scores (OOS-verified)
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
    mod_vol_launch = (100.0 - (amount_ratio_5.fillna(1.0) - 1.6).abs() * 35.0).clip(20.0, 100.0)
    shrink_v = 100.0 - _series_score(amount_ratio_5, 0.50, 1.35, default=50.0)
    near_ma5 = 100.0 - _series_score(dist_ma5.abs(), 0.0, 6.0, default=50.0)
    hold_ma20 = (
        (close >= ma20 * 0.98).astype(float) * 60.0
        + (ma20.notna() & ma60.notna() & (ma20 >= ma60 * 0.97)).astype(float) * 40.0
    )
    pullback_score = (shrink_v * 0.35 + near_ma5 * 0.25 + hold_ma20 * 0.25 + low_vol_score * 0.15).clip(0.0, 100.0)
    leader_vis = pd.Series(np.where(zt_5d >= 2, 90.0, np.where(zt_5d == 1, 78.0, 50.0)), index=df.index, dtype=float)

    ml_map = dict(mainline_code_to_name or {})
    in_ml_bonus = codes.map(lambda c: 6.0 if c in ml_map else 0.0).astype(float)

    df["score_short_term"] = (
        df["capital_score"] * 0.32
        + mod_vol_launch * 0.22
        + df["technical_score"] * 0.20
        + leader_vis * 0.14
        + low_vol_score * 0.12
    ).clip(0.0, 100.0)
    df["score_swing"] = (
        df["long_term_score"] * 0.32
        + pullback_score * 0.26
        + df["valuation_score"] * 0.16
        + low_vol_score * 0.14
        + df["capital_score"] * 0.12
    ).clip(0.0, 100.0)
    df["score_main_wave"] = (
        trend_align * 0.30
        + near_high_score * 0.25
        + low_vol_score * 0.22
        + df["capital_score"] * 0.13
        + df["long_term_score"] * 0.10
    ).clip(0.0, 100.0)
    df["score_mainline"] = (
        df["amt_pct"] * 0.28
        + df["capital_score"] * 0.24
        + df["long_term_score"] * 0.20
        + trend_align * 0.16
        + near_high_score * 0.12
        + in_ml_bonus
    ).clip(0.0, 100.0)

    # Hard individual-stock exclusions (market regime NEVER wipes this pool to 0)
    crit_set = set(critical_risk_codes or ())
    has_fin_ok = (
        df["has_finance"].astype(bool)
        if "has_finance" in df.columns and df["has_finance"].astype(bool).any()
        else pd.Series(True, index=df.index)
    )
    hard_base = (
        codes.str.match(r"^(0|3|6)")
        & ~is_st
        & ~codes.isin(crit_set)
        & (close > 0.0)
        & (change_pct > -7.0)
        & (df["short_term_score"] >= 40.0)
        & (df["long_term_score"] >= 35.0)
        & has_fin_ok
        & ~is_one_word_up
    )
    target_n = max(1, int(top_n))
    hard_liq = hard_base & (amount >= 80_000_000)
    hard = hard_liq if int(hard_liq.sum()) >= target_n else (hard_base & (amount >= 30_000_000))
    if int(hard.sum()) == 0:
        hard = hard_base

    is_def = bool(action_policy.get("is_defensive"))
    action_level = str(action_policy.get("action_level") or "EXECUTABLE")
    is_watch_only = action_level == "WATCH_ONLY"

    elig_map: dict[str, pd.Series] = {
        "short_term": hard & (change_pct < (6.5 if is_def else lim_pct + 0.5)),
        "swing": hard & (change_pct < (5.0 if is_def else 7.0)) & (dist_ma20.fillna(0.0) < (10.0 if is_def else 14.0)),
        "main_wave": hard & (ma20.isna() | (ma20 <= 0) | (close >= ma20 * 0.99)) & (change_pct < (6.0 if is_def else 8.5)) & (dist_ma20.fillna(0.0) < 22.0),
        "mainline": hard & (amount >= (200_000_000 if int((hard & (amount >= 200_000_000)).sum()) >= 2 else 80_000_000)) & (change_pct < (6.0 if is_def else 9.0)),
    }

    score_col_map = {
        "short_term": "score_short_term",
        "swing": "score_swing",
        "main_wave": "score_main_wave",
        "mainline": "score_mainline",
    }

    # Build per-lane ranked lists with fallback to hard pool when narrow
    ranked_by_lane: dict[str, list[tuple[Any, float, str]]] = {}
    hard_df = df.loc[hard]
    for lane_key in LANE_ORDER:
        sub = df.loc[elig_map[lane_key]]
        if len(sub) < max(2, target_n // len(LANE_ORDER)):
            sub = hard_df
        if sub.empty:
            ranked_by_lane[lane_key] = []
            continue
        sc_col = score_col_map[lane_key]
        ordered = sub.assign(_sc=sub[sc_col].fillna(0.0)).sort_values(
            ["_sc", "stock_code"], ascending=[False, True], kind="mergesort"
        )
        ranked_by_lane[lane_key] = [
            (idx, float(sc), str(code))
            for idx, sc, code in zip(ordered.index, ordered["_sc"], ordered["stock_code"])
        ]

    # Round-robin deduplicated allocation across all 4 lanes up to target_n (default 8 = 2 per lane)
    selected: list[tuple[Any, str, float]] = []
    used_codes: set[str] = set()
    cursors = {k: 0 for k in LANE_ORDER}
    while len(selected) < target_n:
        progressed = False
        for lane_key in LANE_ORDER:
            if len(selected) >= target_n:
                break
            items = ranked_by_lane[lane_key]
            ptr = cursors[lane_key]
            while ptr < len(items):
                r_idx, sc_val, sc_code = items[ptr]
                ptr += 1
                if sc_code in used_codes:
                    continue
                used_codes.add(sc_code)
                selected.append((r_idx, lane_key, sc_val))
                progressed = True
                break
            cursors[lane_key] = ptr
        if not progressed:
            break

    role_entry_map = {
        "short_term": (
            "量价启动/龙头辨识度",
            "09:26 竞价承接确认（高开 -1%~+5% 低吸/弱转强，禁追一字板）",
        ),
        "swing": (
            "缩量回踩+基本面承接",
            "回踩 MA5/MA10/MA20 缩量企稳低吸（禁追高）",
        ),
        "main_wave": (
            "多头排列+近新高主升",
            "次日平开/小幅高开 ≤3% 或回踩 5 日线承接确认",
        ),
        "mainline": (
            "主线高流动性核心中军",
            "围绕主线核心低吸/承接（高开 ≤5% 优先，禁追过度一致）",
        ),
    }

    flat_items: list[dict[str, Any]] = []
    for r_idx, lane_key, sc_val in selected:
        row = df.loc[r_idx]
        code = str(row["stock_code"])
        name = str(row["short_name"] or code)
        ind = str(row["industry"] or "")
        ml_name = ml_map.get(code, "")
        cl = float(row.get("close") if pd.notna(row.get("close")) else (row.get("entry_price_high") or 10.0))
        chg = float(row.get("change_pct") if pd.notna(row.get("change_pct")) else 0.0)
        amt_yi = float(row.get("amount") if pd.notna(row.get("amount")) else 0.0) / 1e8
        net_yi = float(row["main_net_inflow"] or 0.0) / 1e8 if pd.notna(row.get("main_net_inflow")) else 0.0
        base_role, base_entry = role_entry_map[lane_key]
        role = f"{ml_name}·{base_role}" if (lane_key == "mainline" and ml_name) else base_role
        sub_strat_key = (
            ("st_defensive_resilient" if is_def else "st_vol_launch_relay") if lane_key == "short_term"
            else ("sw_shrink_pullback_ma" if lane_key == "swing"
                  else ("mw_trend_near_high" if lane_key == "main_wave" else "ml_core_leader_midcap"))
        )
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
            reason=(
                f"{LANE_META[lane_key]['name']}分 {sc_val:.1f} | "
                f"综合 {float(row['ai_score']):.1f}(短{float(row['short_term_score']):.1f}/长{float(row['long_term_score']):.1f}) | "
                f"盈亏比 {levels['risk_reward_ratio']}:1 | "
                f"{action_policy.get('action_label', '可执行')}(总仓≤{action_policy.get('position_cap_pct', 60)}%)"
            ),
        )
        lanes[lane_key].append(cand)
        flat_items.append(cand)

    act_lbl = str(action_policy.get("action_label") or "可执行")
    pos_cap = int(action_policy.get("position_cap_pct") or 0)
    for lane_key in LANE_ORDER:
        cnt = len(lanes[lane_key])
        if is_watch_only:
            lane_notes[lane_key] = f"连续极端弱市只观察（{cnt} 只，仓位上限 0%）"
        elif is_def:
            lane_notes[lane_key] = f"{act_lbl}（收紧追高，总仓≤{pos_cap}%，筛出 {cnt} 只）"
        else:
            lane_notes[lane_key] = f"{act_lbl}（总仓≤{pos_cap}%，筛出 {cnt} 只）"

    return {
        "lanes": lanes,
        "flat_items": flat_items,
        "lane_notes": lane_notes,
        "scored_df": df,
    }


def _fetch_universe_frame(engine: Engine, trade_date: str) -> tuple[pd.DataFrame, set[str]]:
    """Load PIT daily kline (65d), capital flow (20d), finance, and recent critical notices."""
    tds = _recent_trade_dates(engine, trade_date, limit=65)
    start_65d = tds[0] if tds else (date.fromisoformat(trade_date) - timedelta(days=105)).isoformat()
    start_20d = tds[-20] if len(tds) >= 20 else start_65d
    notice_start = (date.fromisoformat(trade_date) - timedelta(days=7)).isoformat()
    fin_start = (date.fromisoformat(trade_date) - timedelta(days=460)).isoformat()

    with engine.connect() as conn:
        # 1. Today liquid A-shares
        today_rows = conn.execute(
            text(
                """
                SELECT k.stock_code,
                       COALESCE(s.short_name, k.stock_code) AS short_name,
                       COALESCE(s.industry, '') AS industry,
                       k.open, k.high, k.low, k.close, k.pre_close, k.change_pct, k.volume, k.amount,
                       COALESCE(s.turnover_ratio, 0) AS turnover_ratio
                  FROM sm_stock_kline k
                  LEFT JOIN sm_stock_snapshot s ON s.stock_code = k.stock_code
                 WHERE k.k_type = 1 AND k.adjust_type = 0
                   AND k.trade_date = :d
                   AND k.close > 0
                """
            ),
            {"d": trade_date},
        ).fetchall()
        if not today_rows:
            return pd.DataFrame(), set()

        today_df = pd.DataFrame(
            today_rows,
            columns=[
                "stock_code", "short_name", "industry",
                "open", "high", "low", "close", "pre_close",
                "change_pct", "volume", "amount", "turnover_ratio",
            ],
        )
        today_df["stock_code"] = today_df["stock_code"].astype(str).str.strip().str.zfill(6)
        today_df = today_df[today_df["stock_code"].str.match(r"^(0|3|6)")].copy()
        for c in ("open", "high", "low", "close", "pre_close", "change_pct", "volume", "amount", "turnover_ratio"):
            today_df[c] = pd.to_numeric(today_df[c], errors="coerce")

        # Enrich short_name from si_all_code when available (catches ST names accurately)
        try:
            ac_rows = conn.execute(text("SELECT stock_code, short_name FROM si_all_code")).fetchall()
            if ac_rows:
                ac_map = {str(r[0]).strip().zfill(6): str(r[1] or "") for r in ac_rows if r[1]}
                today_df["short_name"] = [
                    ac_map.get(c) or n for c, n in zip(today_df["stock_code"], today_df["short_name"])
                ]
        except Exception:
            pass

        # Narrow to liquid active pool (>=80M, fallback >=30M or all if tiny test DB)
        liq_mask = today_df["amount"].fillna(0.0) >= 80_000_000
        if int(liq_mask.sum()) >= 20:
            active_df = today_df.loc[liq_mask].copy()
        elif int((today_df["amount"].fillna(0.0) >= 30_000_000).sum()) >= 8:
            active_df = today_df.loc[today_df["amount"].fillna(0.0) >= 30_000_000].copy()
        else:
            active_df = today_df.copy()

        codes = active_df["stock_code"].tolist()
        if not codes:
            return pd.DataFrame(), set()

        # 2. 65-day kline history for technical indicators (single date-range query + vectorized rolling)
        code_set = set(codes)
        h_rows = conn.execute(
            text(
                """
                SELECT stock_code, trade_date, high, low, close, amount, change_pct
                  FROM sm_stock_kline
                 WHERE k_type = 1 AND adjust_type = 0
                   AND trade_date BETWEEN :s AND :e
                 ORDER BY stock_code, trade_date ASC
                """
            ),
            {"s": start_65d, "e": trade_date},
        ).fetchall()

        if h_rows:
            hdf = pd.DataFrame(h_rows, columns=["stock_code", "trade_date", "high", "low", "close", "amount", "change_pct"])
            hdf["stock_code"] = hdf["stock_code"].astype(str).str.strip().str.zfill(6)
            hdf = hdf[hdf["stock_code"].isin(code_set)].copy()
            if not hdf.empty:
                for c in ("high", "low", "close", "amount", "change_pct"):
                    hdf[c] = pd.to_numeric(hdf[c], errors="coerce")
                name_lookup = dict(zip(active_df["stock_code"], active_df["short_name"]))
                sc_s = hdf["stock_code"]
                is_st_h = sc_s.map(lambda c: "ST" in str(name_lookup.get(c, "")).upper() or "退" in str(name_lookup.get(c, "")))
                is_20_h = sc_s.str.startswith(("300", "301", "688", "689"))
                is_30_h = sc_s.str.startswith(("8", "4", "92"))
                hdf["lim_pct"] = np.where(is_st_h, 4.8, np.where(is_30_h, 29.5, np.where(is_20_h, 19.5, 9.7)))
                hdf["is_zt"] = (hdf["change_pct"] >= hdf["lim_pct"]).astype(float)

                g = hdf.groupby("stock_code", sort=False)
                hdf["ma5"] = g["close"].transform(lambda s: s.rolling(5, min_periods=5).mean())
                hdf["ma10"] = g["close"].transform(lambda s: s.rolling(10, min_periods=10).mean())
                hdf["ma20"] = g["close"].transform(lambda s: s.rolling(20, min_periods=20).mean())
                hdf["ma60"] = g["close"].transform(lambda s: s.rolling(60, min_periods=60).mean())
                hdf["amount_ma5"] = g["amount"].transform(lambda s: s.rolling(5, min_periods=5).mean())
                hdf["amount_ma20"] = g["amount"].transform(lambda s: s.rolling(20, min_periods=20).mean())
                hdf["pct_5"] = (hdf["close"] / g["close"].shift(5).replace(0, np.nan) - 1.0) * 100.0
                hdf["volatility_20"] = g["change_pct"].transform(lambda s: s.rolling(20, min_periods=10).std()).fillna(2.5)
                hdf["high_20"] = g["high"].transform(lambda s: s.rolling(20, min_periods=5).max())
                hdf["high_60"] = g["high"].transform(lambda s: s.rolling(60, min_periods=10).max()).fillna(hdf["high_20"])
                hdf["low_20"] = g["low"].transform(lambda s: s.rolling(20, min_periods=5).min())
                hdf["zt_5d"] = g["is_zt"].transform(lambda s: s.rolling(5, min_periods=1).sum())
                hdf["dist_ma5"] = (hdf["close"] / hdf["ma5"].replace(0, np.nan) - 1.0) * 100.0
                hdf["dist_ma20"] = (hdf["close"] / hdf["ma20"].replace(0, np.nan) - 1.0) * 100.0
                hdf["amount_ratio_5"] = hdf["amount"] / hdf["amount_ma5"].replace(0, np.nan)

                last_feat = hdf.groupby("stock_code", sort=False).tail(1)[[
                    "stock_code", "ma5", "ma10", "ma20", "ma60",
                    "amount_ma5", "amount_ma20", "pct_5", "volatility_20",
                    "high_20", "high_60", "low_20", "dist_ma5", "dist_ma20",
                    "amount_ratio_5", "zt_5d",
                ]]
                active_df = active_df.merge(last_feat, on="stock_code", how="left")

        # 3. 20-day capital flow (single date-range query, PIT <= trade_date)
        try:
            f_rows = conn.execute(
                text(
                    """
                    SELECT stock_code, trade_date, main_net_inflow
                      FROM sm_stock_capital_flow_daily
                     WHERE trade_date BETWEEN :s AND :e
                     ORDER BY stock_code, trade_date ASC
                    """
                ),
                {"s": start_20d, "e": trade_date},
            ).fetchall()
        except Exception:
            f_rows = []

        if f_rows:
            fdf = pd.DataFrame(f_rows, columns=["stock_code", "trade_date", "main_net_inflow"])
            fdf["stock_code"] = fdf["stock_code"].astype(str).str.strip().str.zfill(6)
            fdf = fdf[fdf["stock_code"].isin(code_set)].copy()
            if not fdf.empty:
                fdf["trade_date"] = fdf["trade_date"].astype(str).str[:10]
                fdf["main_net_inflow"] = pd.to_numeric(fdf["main_net_inflow"], errors="coerce")
                fdf = fdf.drop_duplicates(subset=["stock_code", "trade_date"], keep="last")
                fg = fdf.groupby("stock_code", sort=False)
                fdf["flow_5d"] = fg["main_net_inflow"].transform(lambda s: s.rolling(5, min_periods=1).sum())
                fdf["flow_20d"] = fg["main_net_inflow"].transform(lambda s: s.rolling(20, min_periods=1).sum())
                last_flow = fg.tail(1)[["stock_code", "main_net_inflow", "flow_5d", "flow_20d"]]
                active_df = active_df.merge(last_flow, on="stock_code", how="left")

        # 4. PIT finance (strictly notice_date <= trade_date; optional for minimal SQLite tests)
        try:
            fin_rows = conn.execute(
                text(
                    """
                    SELECT stock_code, report_date, notice_date,
                           roe_wtd, gross_margin, net_margin, oper_cf_ps,
                           total_rev_yoy_gr, net_profit_yoy_gr, non_gaap_net_profit_yoy_gr,
                           net_asset_ps, asset_liab_ratio, cash_flow_ratio, curr_ratio
                      FROM si_stock_finance
                     WHERE report_date >= :fs
                    """
                ),
                {"fs": fin_start},
            ).fetchall()
            if fin_rows:
                fin_cols = [
                    "stock_code", "report_date", "notice_date",
                    "roe_wtd", "gross_margin", "net_margin", "oper_cf_ps",
                    "total_rev_yoy_gr", "net_profit_yoy_gr", "non_gaap_net_profit_yoy_gr",
                    "net_asset_ps", "asset_liab_ratio", "cash_flow_ratio", "curr_ratio",
                ]
                fin_df = pd.DataFrame(fin_rows, columns=fin_cols)
                fin_df["stock_code"] = fin_df["stock_code"].astype(str).str.strip().str.zfill(6)
                fin_df["report_date"] = pd.to_datetime(fin_df["report_date"], errors="coerce")
                fin_df["notice_date"] = pd.to_datetime(fin_df["notice_date"], errors="coerce")
                fin_df["eff_date"] = fin_df["notice_date"].fillna(fin_df["report_date"] + pd.Timedelta(days=120))
                td_ts = pd.Timestamp(trade_date)
                fin_df = fin_df[fin_df["eff_date"].notna() & (fin_df["eff_date"] <= td_ts)]
                fin_df = (
                    fin_df.sort_values(["eff_date", "report_date"])
                    .drop_duplicates(subset=["stock_code"], keep="last")
                )
                fin_df["has_finance"] = True
                keep_fin = [
                    "stock_code", "has_finance",
                    "roe_wtd", "gross_margin", "net_margin", "oper_cf_ps",
                    "total_rev_yoy_gr", "net_profit_yoy_gr", "non_gaap_net_profit_yoy_gr",
                    "net_asset_ps", "asset_liab_ratio", "cash_flow_ratio", "curr_ratio",
                ]
                active_df = active_df.merge(fin_df[keep_fin], on="stock_code", how="left")
                active_df["has_finance"] = active_df["has_finance"].fillna(False)
        except Exception:
            pass

        # 5. Recent 7d critical risk announcements (PIT notice_date <= trade_date)
        critical_codes: set[str] = set()
        try:
            n_rows = conn.execute(
                text(
                    """
                    SELECT stock_code, title
                      FROM si_notice_eastmoney
                     WHERE notice_date BETWEEN :ns AND :ne
                    """
                ),
                {"ns": notice_start, "ne": trade_date},
            ).fetchall()
            for sc, title in n_rows:
                t_str = str(title or "")
                if any(k in t_str for k in _CRITICAL_NOTICE_KEYWORDS):
                    critical_codes.add(str(sc).strip().zfill(6))
        except Exception:
            pass

    return active_df, critical_codes


def _pool_edition_summary(doc: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(doc, Mapping) or doc.get("status") != "READY":
        return None
    pol = doc.get("action_policy") or {}
    return {
        "edition": str(doc.get("edition") or "post_close"),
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


def build_four_lane_pool(
    engine: Engine,
    market_truth: Mapping[str, Any] | None = None,
    *,
    trade_date: str | None = None,
    top_n: int = DEFAULT_RECOMMEND_TOP_N,
    persist: bool = True,
    force: bool = False,
) -> dict[str, Any]:
    """Generate the SINGLE authoritative 4-lane daily action pool from MarketTruthSnapshot."""
    truth = dict(market_truth) if market_truth else load_market_truth(engine, trade_date=trade_date)
    td = str(truth.get("trade_date") or trade_date or "")
    if not td or truth.get("status") != "READY":
        return {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": td, "lanes": {}, "flat_items": []}

    target_n = max(1, int(top_n))
    hist_doc = _kv_read(engine, ACTION_POOL_KEY) or {"schema": POOL_SCHEMA, "by_date": {}}
    by_date: dict[str, dict[str, Any]] = dict(hist_doc.get("by_date") or {})
    existing = by_date.get(td) if isinstance(by_date.get(td), dict) else None
    if (
        not force
        and existing
        and existing.get("schema") == POOL_SCHEMA
        and existing.get("truth_hash") == truth.get("truth_hash")
        and int(existing.get("top_n") or 0) == target_n
    ):
        return existing

    sentiment = truth.get("sentiment") or {}
    cycle = str(sentiment.get("cycle") or "EBB")
    gate = truth.get("no_trade_gate") or {}
    action_policy = dict(truth.get("action_policy") or {})
    if not action_policy:
        action_policy = evaluate_recommend_action_policy(
            truth.get("metrics") or {},
            sentiment=sentiment,
            external_gate=truth.get("external_gate"),
        )
    mainlines = list(truth.get("mainlines") or [])
    active_mainlines = [m for m in mainlines if m.get("stage") in {"START", "FERMENT"}]

    mainline_code_to_name: dict[str, str] = {}
    for ml in (active_mainlines or mainlines):
        for grp in ("leaders", "mid_caps", "low_catchups"):
            for item in ml.get(grp) or []:
                mainline_code_to_name.setdefault(str(item["stock_code"]).zfill(6), str(ml["name"]))

    universe_df, critical_codes = _fetch_universe_frame(engine, td)
    scored = score_four_lanes_frame(
        universe_df,
        action_policy=action_policy,
        mainline_code_to_name=mainline_code_to_name,
        trade_date=td,
        top_n=target_n,
        critical_risk_codes=critical_codes,
    )

    observed_at = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    existing_premarket = ((existing or {}).get("editions") or {}).get("premarket") if isinstance(existing, dict) else None

    core_doc: dict[str, Any] = {
        "schema": POOL_SCHEMA,
        "status": "READY",
        "edition": "post_close",
        "trade_date": td,
        "data_cutoff_at": f"{td} 15:00:00",
        "observed_at": observed_at,
        "truth_hash": truth.get("truth_hash"),
        "top_n": target_n,
        "sentiment_cycle": cycle,
        "sentiment_label": sentiment.get("label", cycle),
        "action_policy": action_policy,
        "no_trade": bool(action_policy.get("action_level") == "WATCH_ONLY"),
        "light": gate.get("light", "YELLOW"),
        "position_cap_pct": int(action_policy.get("position_cap_pct") or 0),
        "single_stock_cap_pct": int(action_policy.get("single_stock_cap_pct") or 0),
        "lane_notes": scored["lane_notes"],
        "lanes": scored["lanes"],
        "flat_items": scored["flat_items"],
        "total_candidates": len(scored["flat_items"]),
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
        trimmed = {k: by_date[k] for k in sorted(by_date)[-MAX_POOL_DAYS:]}
        _kv_write(engine, ACTION_POOL_KEY, {"schema": POOL_SCHEMA, "updated_at": observed_at, "by_date": trimmed}, updated_by="four_lanes")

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
    persist: bool = True,
) -> dict[str, Any]:
    """09:26 auction check: classify candidates into EXECUTABLE / UNFILLABLE_SKIP / REJECT_WEAK."""
    updated = json.loads(json.dumps(pool_doc, ensure_ascii=False, default=str))
    lanes = updated.get("lanes") or {}
    all_codes = sorted({item["stock_code"] for items in lanes.values() for item in items})
    qmap: dict[str, dict[str, Any]] = {str(k): dict(v) for k, v in (quotes_by_code or {}).items()}
    td = str(updated.get("trade_date") or "")

    if not qmap and all_codes:
        ph = ",".join(f":q{i}" for i in range(len(all_codes)))
        try:
            with engine.connect() as conn:
                rows = conn.execute(
                    text(
                        f"SELECT stock_code, open, price, pre_close, change_pct "
                        f"FROM sm_stock_snapshot WHERE stock_code IN ({ph})"
                    ),
                    {f"q{i}": c for i, c in enumerate(all_codes)},
                ).fetchall()
            for sc, op, px, pre, pct in rows:
                qmap[str(sc).zfill(6)] = {
                    "open": float(op or px or 0),
                    "pre_close": float(pre or 0),
                    "change_pct": float(pct or 0),
                }
        except Exception:
            pass

    flat_out: list[dict[str, Any]] = []
    for lane_key in LANE_ORDER:
        for item in lanes.get(lane_key) or []:
            if item.get("watch_only"):
                item["auction_status"] = "WATCH_ONLY"
                flat_out.append(item)
                continue
            sc = str(item["stock_code"]).zfill(6)
            q = qmap.get(sc)
            if not q or float(q.get("open") or 0) <= 0:
                item["auction_status"] = "PENDING_AUCTION"
                item["auction_note"] = "竞价快照暂缺，待开盘观察"
                flat_out.append(item)
                continue
            op = float(q["open"])
            pre = float(q.get("pre_close") or item.get("close") or 0)
            gap_pct = ((op / pre - 1.0) * 100.0) if pre > 0 else float(q.get("change_pct") or 0)
            lim = _limit_ratio(sc, item.get("stock_name", ""), trade_date=td or None)
            no_chase_pct = float(item.get("no_chase_pct") or _no_chase_cap_pct(sc))
            item["auction_open"] = round(op, 2)
            item["auction_gap_pct"] = round(gap_pct, 2)
            if (pre > 0 and op >= pre * lim * 0.997) or gap_pct >= no_chase_pct:
                item["auction_status"] = "UNFILLABLE_SKIP"
                item["auction_note"] = f"竞价过高/涨停({gap_pct:+.2f}%)，买不到且不追高"
            elif gap_pct <= -4.0:
                item["auction_status"] = "REJECT_WEAK"
                item["auction_note"] = f"竞价大幅低开({gap_pct:+.2f}%)破承接，放弃"
            else:
                item["auction_status"] = "EXECUTABLE"
                item["auction_note"] = f"竞价 {gap_pct:+.2f}% 处于可执行区间，按计划低吸/承接"
            flat_out.append(item)

    updated["flat_items"] = flat_out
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
            {"schema": POOL_SCHEMA, "updated_at": updated["auction_confirmed_at"], "by_date": by_date},
            updated_by="four_lanes_auction",
        )
    return updated


def evaluate_holding_handoffs(
    holdings: Sequence[Mapping[str, Any]],
    market_truth: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Apply explicit 4-lane handoff rules and one-way anti-bagholding stop redline."""
    mainlines = {str(m.get("name")): str(m.get("stage")) for m in (market_truth.get("mainlines") or [])}
    actions: list[dict[str, Any]] = []
    for h in holdings:
        code = str(h.get("stock_code") or "")
        name = str(h.get("stock_name") or code)
        lane = str(h.get("lane") or "swing")
        close = float(h.get("close") or 0)
        ma5 = float(h.get("ma5") or 0)
        ma10 = float(h.get("ma10") or 0)
        ma20 = float(h.get("ma20") or 0)
        pnl_pct = float(h.get("pnl_pct") or 0)
        ml_name = str(h.get("mainline_name") or h.get("industry") or "")
        ml_stage = mainlines.get(ml_name, "")
        vol_ratio = float(h.get("vol_ratio_5d") or 1.0)
        chg_2d = float(h.get("change_2d_pct") or 0)

        # Redline: NEVER downgrade a losing position into a longer lane!
        stop_limit = -5.0 if lane == "short_term" else (-6.0 if lane == "swing" else -7.0)
        if pnl_pct <= stop_limit or (ma10 > 0 and close < ma10 * 0.985 and pnl_pct < 0):
            actions.append(
                {
                    "stock_code": code,
                    "stock_name": name,
                    "from_lane": lane,
                    "to_lane": "EXIT_STOP",
                    "rule": "反死扛硬红线",
                    "action": f"触及止损/破10日线（浮盈 {pnl_pct:+.1f}%），严禁降级转长线死扛，果断止损出局",
                }
            )
            continue

        if lane == "short_term" and ma5 > 0 and close >= ma5 and pnl_pct >= 3.0 and ml_stage == "FERMENT":
            actions.append(
                {
                    "stock_code": code,
                    "stock_name": name,
                    "from_lane": "short_term",
                    "to_lane": "main_wave",
                    "rule": "短线→主升浪交接",
                    "action": "沿5日线走强且主线处于发酵期，升格为主升浪锁仓（破5日线减半、破10日线清仓）",
                }
            )
        elif lane == "mainline" and ml_stage in {"CLIMAX", "EBB"}:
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
    """Load persisted unified 4-lane pool (supports ``auto``, ``post_close``, ``premarket``)."""
    doc = _kv_read(engine, ACTION_POOL_KEY) or {}
    by_date = doc.get("by_date") or {}
    if not by_date:
        return {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": str(trade_date or ""), "lanes": {}, "flat_items": []}
    key = str(trade_date)[:10] if trade_date else sorted(by_date)[-1]
    bucket = by_date.get(key)
    if not isinstance(bucket, dict):
        return {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": key, "lanes": {}, "flat_items": []}

    editions = bucket.get("editions") if isinstance(bucket.get("editions"), dict) else {}
    req_ed = str(edition or "auto").strip().lower()
    chosen: dict[str, Any]
    if req_ed == "premarket" and isinstance(editions.get("premarket"), dict):
        chosen = dict(editions["premarket"])
    elif req_ed == "post_close" and isinstance(editions.get("post_close"), dict):
        chosen = dict(editions["post_close"])
    elif req_ed == "auto" and isinstance(editions.get("premarket"), dict):
        chosen = dict(editions["premarket"])
    elif isinstance(editions.get("post_close"), dict):
        chosen = dict(editions["post_close"])
    else:
        chosen = dict(bucket)

    chosen["available_editions"] = [e for e in ("post_close", "premarket") if isinstance(editions.get(e), dict)] or [str(chosen.get("edition") or "post_close")]
    chosen["post_close_summary"] = _pool_edition_summary(editions.get("post_close") or bucket)
    chosen["premarket_summary"] = _pool_edition_summary(editions.get("premarket"))
    return chosen


def load_scorecard(engine: Engine) -> dict[str, Any]:
    doc = _kv_read(engine, SCORECARD_KEY)
    if doc and isinstance(doc.get("lanes"), dict):
        return doc
    return {"schema": SCORECARD_SCHEMA, "as_of_date": "", "pool_days_recorded": 0, "lanes": {}}
