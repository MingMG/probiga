# -*- coding: utf-8 -*-
"""Unified Market Truth Layer — Single Source of Truth for ProBigA.

Replaces fragmented sentiment/regime/mainline calculations with one deterministic,
zero-DDL persisted daily truth object (``st_strategy_center_config._market_truth_daily``):
  1. One 5-state sentiment cycle (ICE / START / FERMENT / CLIMAX / EBB) with hysteresis
  2. One Eastmoney-concept Top-3 mainline engine (START / FERMENT / CLIMAX / EBB)
  3. One top-level "今日不宜出手" (No-Trade Gate) traffic light shared by Web & WeCom

Also absorbs the V2 market-state transition helper formerly in ``market_state_v2.py``.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, time as datetime_time, timedelta
import hashlib
import json
import math
import statistics
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.common.versioned_strategy_config import (
    load_market_state_config,
    market_state_config_hash,
)

SCHEMA = "probiga.market-truth.v1"
TRUTH_DAILY_KEY = "_market_truth_daily"
TRUTH_LATEST_KEY = "_market_truth_latest"
MAX_HISTORY_DAYS = 90
SHANGHAI = ZoneInfo("Asia/Shanghai")

CYCLE_META: dict[str, dict[str, Any]] = {
    "ICE": {
        "label": "冰点试错期",
        "position_cap_pct": 20,
        "advice": "极端冰点仅可轻仓观察冰点反核/波段低吸，严禁追高",
    },
    "START": {
        "label": "启动修复期",
        "position_cap_pct": 60,
        "advice": "情绪转暖启动，四类策略开启，优先主线与短线试错",
    },
    "FERMENT": {
        "label": "发酵主升期",
        "position_cap_pct": 80,
        "advice": "主线明确、赚钱效应持续，四类策略全开正常仓位",
    },
    "CLIMAX": {
        "label": "高潮分化期",
        "position_cap_pct": 40,
        "advice": "高潮后严禁追高新开仓，仅做核心主线分歧低吸与持仓兑现",
    },
    "EBB": {
        "label": "退潮防守期",
        "position_cap_pct": 10,
        "advice": "退潮亏损效应扩散，触发今日不宜出手，短线/主升浪新开仓冻结",
    },
}

MAINLINE_STAGE_LABELS: dict[str, str] = {
    "START": "启动",
    "FERMENT": "发酵",
    "CLIMAX": "高潮",
    "EBB": "退潮",
}

STATE_SEVERITY = {
    "trend_bullish": 0,
    "high_range": 1,
    "risk_declining": 2,
    "extreme_event": 3,
    "unknown": 4,
}


CHINEXT_20CM_EFFECTIVE_DATE = date(2020, 8, 24)


def price_limit_threshold_pct(
    stock_code: Any,
    short_name: Any = "",
    trade_date: Any = None,
) -> float:
    """Versioned A-share board/security-type/date limit threshold (%)."""
    code = str(stock_code or "").strip().split(".")[0].zfill(6)
    name = str(short_name or "").upper()
    if "ST" in name or "退" in name:
        return 4.8
    if code.startswith(("8", "4", "92")):
        return 29.5
    if code.startswith(("688", "689")):
        return 19.5
    if code.startswith(("300", "301")):
        if trade_date:
            try:
                td = trade_date if isinstance(trade_date, date) else date.fromisoformat(str(trade_date)[:10])
                if td < CHINEXT_20CM_EFFECTIVE_DATE:
                    return 9.7
            except ValueError:
                pass
        return 19.5
    return 9.7


def compute_market_mood_score(
    source: Any,
    *,
    trade_date: Any = None,
) -> float:
    """Single authoritative 0-100 market mood score (replaces sync_analysis_fast.compute_market_mood)."""
    if isinstance(source, Mapping):
        up_pct = _num(source.get("up_coverage_pct"))
        if up_pct is None:
            return 50.0
        total = max(1, int(source.get("total_count") or 1))
        zt = int(source.get("limit_up_count") or 0)
        dt = int(source.get("limit_down_count") or 0)
        avg_chg = _num(source.get("avg_change_pct"), _num(source.get("return_median_pct"), 0.0)) or 0.0
        score = 50.0 + (up_pct / 100.0 - 0.5) * 70.0 + avg_chg * 4.0 + ((zt - dt) / total) * 120.0
        return round(max(0.0, min(100.0, score)), 1)

    # pandas DataFrame or sequence of kline records
    try:
        import pandas as pd
        if isinstance(source, pd.DataFrame):
            if source.empty or "change_pct" not in source.columns:
                return 50.0
            chg = pd.to_numeric(source["change_pct"], errors="coerce")
            valid = chg.notna()
            n_tot = int(valid.sum())
            if n_tot <= 0:
                return 50.0
            sub = source.loc[valid]
            chg_v = chg.loc[valid]
            codes = sub["stock_code"].astype(str) if "stock_code" in sub.columns else pd.Series("", index=sub.index)
            names = sub["short_name"].fillna("").astype(str) if "short_name" in sub.columns else pd.Series("", index=sub.index)
            lims = pd.Series(
                [price_limit_threshold_pct(c, n, trade_date=trade_date) for c, n in zip(codes, names)],
                index=sub.index,
                dtype=float,
            )
            adv_ratio = float((chg_v > 0).mean())
            zt_ratio = float((chg_v >= lims).mean())
            dt_ratio = float((chg_v <= -lims).mean())
            avg_chg = float(chg_v.mean())
            score = 50.0 + (adv_ratio - 0.5) * 70.0 + avg_chg * 4.0 + (zt_ratio - dt_ratio) * 120.0
            return round(max(0.0, min(100.0, score)), 1)
    except Exception:
        pass
    return 50.0


def evaluate_recommend_action_policy(
    metrics: Mapping[str, Any],
    *,
    sentiment: Mapping[str, Any] | None = None,
    previous_truth: Mapping[str, Any] | None = None,
    recent_metrics: Sequence[Mapping[str, Any]] = (),
    external_gate: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Single-place market action level & position cap for main recommended pool.

    Defensive/weak days keep emitting Top-N picks as LIGHT_TRIAL (15% total / 5% single).
    Only multi-day extreme selloff triggers WATCH_ONLY (0% cap, still emits Top-N).
    Icepoint first-repair days get boosted TRIAL_REPAIR priority (30% total / 10% single).
    """
    sent = dict(sentiment) if sentiment else classify_sentiment_cycle(metrics, previous_truth=previous_truth)
    cycle = str(sent.get("cycle") or "EBB").upper()
    up_pct = _num(metrics.get("up_coverage_pct"), 50.0) or 0.0
    med_pct = _num(metrics.get("return_median_pct"), 0.0) or 0.0
    zt_cnt = int(metrics.get("limit_up_count") or 0)
    dt_cnt = int(metrics.get("limit_down_count") or 0)
    amt_yi = _num(metrics.get("total_amount_yi"), 0.0) or 0.0
    mood_score = compute_market_mood_score(metrics)

    hist = [dict(m) for m in recent_metrics if isinstance(m, Mapping)]
    if not hist and previous_truth and isinstance(previous_truth.get("metrics"), Mapping):
        hist = [dict(previous_truth["metrics"])]

    prev_m = hist[-1] if hist else {}
    prev_dt = int(prev_m.get("limit_down_count") or 0)
    prev_zt = int(prev_m.get("limit_up_count") or 0)
    prev_up = _num(prev_m.get("up_coverage_pct"))
    prev_med = _num(prev_m.get("return_median_pct"))
    amt_list = [float(_num(m.get("total_amount_yi"), 0.0) or 0.0) for m in hist[-20:] if (_num(m.get("total_amount_yi"), 0.0) or 0.0) > 0]
    amt_avg = (sum(amt_list) / len(amt_list)) if len(amt_list) >= 5 else amt_yi
    amt_ratio = (amt_yi / amt_avg) if amt_avg > 0 else 1.0

    # Multi-day extreme halt ONLY on >=2 consecutive severe crash sessions (never single-day breadth < 30%)
    extreme_stop = bool(
        hist and (
            (dt_cnt >= 60 and prev_dt >= 40)
            or (dt_cnt >= 40 and prev_dt >= 40 and amt_ratio < 0.85)
            or (med_pct <= -3.0 and prev_med is not None and prev_med <= -2.5)
        )
    )
    # Icepoint first repair: weak/icepoint in prior 1-3 sessions followed by breadth rebound + ZT up + DT down
    recent_3 = hist[-3:]
    prior_ice = bool(
        recent_3 and (
            min((_num(m.get("up_coverage_pct"), 50.0) or 50.0) for m in recent_3) <= 28.0
            or max(int(m.get("limit_down_count") or 0) for m in recent_3) >= 30
        )
    )
    icepoint_repair = bool(
        prior_ice and prev_up is not None
        and (up_pct >= prev_up + 10.0 or up_pct >= 45.0)
        and zt_cnt >= prev_zt
        and dt_cnt <= prev_dt
    )

    reasons: list[str] = list(sent.get("reasons") or [])
    if extreme_stop:
        action_level = "WATCH_ONLY"
        action_label = "只观察（连续极端弱市）"
        pos_cap, single_cap = 0, 0
        is_defensive = True
        reasons.append(f"连续多日极端跌停/普跌（跌停{prev_dt}→{dt_cnt}家），暂缓新开仓仅观察")
    elif icepoint_repair:
        action_level = "TRIAL_REPAIR"
        action_label = "冰点修复试错"
        pos_cap, single_cap = 30, 10
        is_defensive = False
        reasons.append(f"冰点后首日修复（红盘{prev_up:.1f}%→{up_pct:.1f}%、涨停{prev_zt}→{zt_cnt}、跌停{prev_dt}→{dt_cnt}），提高试错优先级")
    elif cycle in {"EBB", "ICE"}:
        action_level = "LIGHT_TRIAL"
        action_label = "轻仓试错（防守）"
        pos_cap, single_cap = 15, 5
        is_defensive = True
        reasons.append("防守弱市照常出票，收紧追高阈值，总仓位≤15%、单票≤5%")
    elif cycle == "CLIMAX":
        action_level = "TRIAL"
        action_label = "谨慎试错（高潮分化）"
        pos_cap, single_cap = 35, 10
        is_defensive = False
    else:
        action_level = "EXECUTABLE"
        action_label = "可执行"
        pos_cap = int(sent.get("position_cap_pct") or 60)
        single_cap = 15 if pos_cap >= 60 else 10
        is_defensive = False

    if external_gate:
        worst_ext = _num(external_gate.get("worst_change_pct"))
        if (worst_ext is not None and worst_ext <= -2.5) or bool(external_gate.get("major_bearish_event")):
            pos_cap = min(pos_cap, 15)
            single_cap = min(single_cap, 5)
            if action_level == "EXECUTABLE":
                action_level = "TRIAL"
                action_label = "谨慎试错（外盘冲击降级）"
            reasons.append(f"外盘冲击（{external_gate.get('worst_name') or '外盘'} {worst_ext}%），下调仓位上限至≤{pos_cap}%")

    return {
        "action_level": action_level,
        "action_label": action_label,
        "position_cap_pct": pos_cap,
        "single_stock_cap_pct": single_cap,
        "cycle": cycle,
        "cycle_label": str(sent.get("label") or CYCLE_META.get(cycle, {}).get("label", cycle)),
        "market_mood_score": mood_score,
        "is_defensive": is_defensive,
        "icepoint_repair": icepoint_repair,
        "extreme_stop": extreme_stop,
        "reasons": reasons,
    }


def evaluate_active_styles(
    metrics: Mapping[str, Any],
    *,
    recent_metrics: Sequence[Mapping[str, Any]] = (),
    mainlines: Sequence[Mapping[str, Any]] = (),
    action_policy: Mapping[str, Any] | None = None,
    style_switch_facts: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Market-first style activation (1-3 active styles; invalid styles dormant = 0 picks).

    Decides strictly from recent 3-5 session money-making reality rather than rigid quotas:
      - short_term: 3d max_boards >= 3 & positive ZT next-day premium, OR icepoint first repair
      - mainline: >=1 active/confirmed Top-3 mainline (not rotation chaos)
      - main_wave: non-defensive START/FERMENT/CLIMAX with expanding bull trend or active mainline
      - swing: defensive (ICE/EBB), CLIMAX divergence, shrink/differentiation, or safe fallback
    """
    pol = dict(action_policy or evaluate_recommend_action_policy(metrics, recent_metrics=recent_metrics))
    facts = dict(style_switch_facts or {})
    cycle = str(pol.get("cycle") or "EBB").upper()
    is_def = bool(pol.get("is_defensive"))
    ice_rep = bool(pol.get("icepoint_repair"))
    ext_stop = bool(pol.get("extreme_stop"))
    rotation_chaos = bool(facts.get("rotation_chaos"))
    huddle_collapse = bool(facts.get("huddle_collapse"))

    hist = [dict(m) for m in recent_metrics if isinstance(m, Mapping)]
    win3 = (hist[-2:] + [dict(metrics)]) if hist else [dict(metrics)]
    recent_boards = max(int(m.get("max_boards") or 0) for m in win3)
    zt_prems = [float(m["prev_zt_avg_chg_pct"]) for m in win3 if m.get("prev_zt_avg_chg_pct") is not None]
    avg_zt_prem = (sum(zt_prems) / len(zt_prems)) if zt_prems else None
    today_zt_prem = _num(metrics.get("prev_zt_avg_chg_pct"))
    up_pct = _num(metrics.get("up_coverage_pct"), 50.0) or 0.0
    amt_chg = _num(metrics.get("amount_change_pct"), 0.0) or 0.0
    zt_cnt = int(metrics.get("limit_up_count") or 0)
    bull_ratio = _num(metrics.get("bull_trend_ratio_pct"), 0.0) or 0.0
    prev_bull = [float(_num(m.get("bull_trend_ratio_pct"), 0.0) or 0.0) for m in hist[-3:] if m.get("bull_trend_ratio_pct") is not None]
    bull_expanding = bool(bull_ratio >= 38.0 or (prev_bull and bull_ratio > (sum(prev_bull) / len(prev_bull)) + 1.5))

    active_mls = [m for m in mainlines if str(m.get("stage") or "") in {"START", "FERMENT"}]
    has_active_ml = bool(active_mls) and not rotation_chaos

    if ext_stop:
        return {
            "active_styles": ["swing"],
            "dormant_styles": ["short_term", "main_wave", "mainline"],
            "reasons": {
                "swing": "连续极端弱市，仅保留防守抗跌观察名单（仓位 0%）",
                "short_term": "休眠（连续极端弱市）",
                "main_wave": "休眠（连续极端弱市）",
                "mainline": "休眠（连续极端弱市）",
            },
        }

    active: list[str] = []
    reasons: dict[str, str] = {}

    # 1. Short-term sentiment style
    st_ok = bool(
        ice_rep
        or (
            recent_boards >= 3
            and (
                (today_zt_prem is not None and today_zt_prem > 0.0)
                or (avg_zt_prem is not None and avg_zt_prem > 0.5)
            )
            and (not is_def or (today_zt_prem is not None and today_zt_prem >= 1.0))
        )
        or (
            cycle in {"START", "FERMENT"}
            and zt_cnt >= 50
            and (today_zt_prem is None or today_zt_prem >= 0.0)
        )
    )
    if st_ok:
        active.append("short_term")
        reasons["short_term"] = (
            "冰点首日修复激活短线情绪试错" if ice_rep
            else f"近3日连板高度{recent_boards}板且昨涨停溢价为正({today_zt_prem if today_zt_prem is not None else 0.0:+.2f}%)"
        )
    else:
        reasons["short_term"] = f"休眠（连板{recent_boards}板 / 昨涨停溢价{today_zt_prem if today_zt_prem is not None else 0.0:+.2f}% / {cycle}）"

    # 2. Mainline style (strictly requires real non-chaos Top-3 mainline)
    if has_active_ml and not (cycle == "ICE" and not ice_rep):
        active.append("mainline")
        ml_names = "、".join(str(m.get("name") or "") for m in active_mls[:3])
        reasons["mainline"] = f"Top-3 主线延续走强（{ml_names}）"
    else:
        reasons["mainline"] = "休眠（电风扇轮动/当前无持续确立主线）" if rotation_chaos else "休眠（当前无持续 Top-3 主线）"

    # 3. Main-wave trend style
    mw_ok = bool(
        not is_def
        and cycle in {"START", "FERMENT", "CLIMAX"}
        and (bull_expanding or has_active_ml)
    )
    if mw_ok:
        active.append("main_wave")
        reasons["main_wave"] = f"多头趋势扩张（占比 {bull_ratio:.1f}%），主升趋势风格有效"
    else:
        reasons["main_wave"] = f"休眠（{cycle} 防守或趋势股未扩张）"

    # 4. Defensive / low-buy swing style
    sw_ok = bool(
        is_def
        or cycle == "CLIMAX"
        or rotation_chaos
        or huddle_collapse
        or up_pct < 55.0
        or amt_chg < -3.0
        or not active
    )
    if sw_ok and len(active) < 3:
        active.append("swing")
        reasons["swing"] = (
            "防守弱市激活逆势抗跌+资金承接低吸风格" if is_def
            else ("抱团瓦解/分化市激活低位回踩低吸风格" if huddle_collapse else "缩量/分化市激活波段回踩低吸风格")
        )
    elif sw_ok and is_def:
        active = ["swing"] + [s for s in active if s != "swing"][:2]
        reasons["swing"] = "防守弱市优先激活逆势抗跌+资金承接低吸风格"
    else:
        reasons["swing"] = "休眠（强势主升/情绪市优先进攻风格）"

    active = active[:3]
    dormant = [s for s in ("short_term", "swing", "main_wave", "mainline") if s not in active]
    return {
        "active_styles": active,
        "dormant_styles": dormant,
        "reasons": reasons,
    }


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def _num(value: Any, default: float | None = None) -> float | None:
    try:
        n = float(value)
    except (TypeError, ValueError):
        return default
    return n if math.isfinite(n) else default


def _round2(value: float | None) -> float | None:
    return None if value is None else round(float(value), 2)


def _kv_read(engine: Engine, key: str) -> dict[str, Any] | None:
    try:
        with engine.connect() as conn:
            raw = conn.execute(
                text(
                    "SELECT config_json FROM st_strategy_center_config "
                    "WHERE strategy_key = :k LIMIT 1"
                ),
                {"k": key},
            ).scalar()
        if not raw:
            return None
        parsed = json.loads(str(raw))
        return parsed if isinstance(parsed, dict) else None
    except Exception:
        return None


def _kv_write(engine: Engine, key: str, payload: Mapping[str, Any], *, updated_by: str = "market_truth") -> None:
    serialized = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), default=str)
    now_dt = _now_shanghai()
    with engine.begin() as conn:
        exists = conn.execute(
            text("SELECT 1 FROM st_strategy_center_config WHERE strategy_key = :k LIMIT 1"),
            {"k": key},
        ).scalar()
        if exists:
            conn.execute(
                text(
                    "UPDATE st_strategy_center_config "
                    "SET config_json = :p, version = version + 1, "
                    "updated_by = :u, updated_at = :t "
                    "WHERE strategy_key = :k"
                ),
                {"k": key, "p": serialized, "u": updated_by, "t": now_dt},
            )
        else:
            conn.execute(
                text(
                    "INSERT INTO st_strategy_center_config "
                    "(strategy_key, enabled, base_weight, config_json, version, updated_by, updated_at) "
                    "VALUES (:k, 0, 0.0000, :p, 1, :u, :t)"
                ),
                {"k": key, "p": serialized, "u": updated_by, "t": now_dt},
            )


def resolve_effective_position_caps(
    action_policy: Mapping[str, Any] | None = None,
    *,
    external_gate: Mapping[str, Any] | None = None,
    cool_off_guard: Mapping[str, Any] | None = None,
    has_candidates: bool | None = None,
) -> dict[str, Any]:
    """Single authoritative calculation of effective total & single-stock position caps.

    Takes the strictest constraint across ``action_policy``, ``external_gate``,
    ``cool_off_guard``, and empty-pool state so recommended-stocks, market-truth,
    solo-cockpit, daily_playbook scenarios, cash_strategy, execution_plan, and
    WeCom never emit conflicting numbers.
    """
    pol = dict(action_policy or {})
    act_lvl = str(pol.get("action_level") or "LIGHT_TRIAL")
    raw_pos = pol.get("raw_position_cap_pct")
    if raw_pos is None:
        raw_pos = pol.get("position_cap_pct")
    base_pos = 0 if act_lvl == "WATCH_ONLY" else (int(raw_pos) if raw_pos is not None else 15)
    raw_single = pol.get("raw_single_stock_cap_pct")
    if raw_single is None:
        raw_single = pol.get("single_stock_cap_pct")
    base_single = 0 if act_lvl == "WATCH_ONLY" else (int(raw_single) if raw_single is not None else 5)
    base_pos = max(0, min(100, base_pos))
    base_single = max(0, min(base_pos, base_single)) if base_pos > 0 else 0

    act_label = str(pol.get("action_label") or ("连续极端弱市只观察" if act_lvl == "WATCH_ONLY" else "情绪周期策略"))
    act_reasons = [str(r) for r in (pol.get("reasons") or []) if r]
    # Tuple: (cap_pct, single_cap_pct, tie_priority_lower_wins, source_key, label, reason)
    constraints: list[tuple[int, int, int, str, str, str]] = [
        (
            base_pos,
            base_single,
            3,
            "action_policy",
            act_label,
            "；".join(act_reasons[:2]) if act_reasons else f"按市场情绪周期策略（总仓 ≤{base_pos}%）",
        )
    ]

    if isinstance(external_gate, Mapping) and external_gate:
        worst_ext = _num(external_gate.get("worst_change_pct"))
        major_bear = bool(external_gate.get("major_bearish_event"))
        anti_nuc = bool(external_gate.get("anti_nuclear"))
        ext_cap_raw = external_gate.get("cap_pct")
        if ext_cap_raw is None and (anti_nuc or major_bear or (worst_ext is not None and worst_ext <= -2.5)):
            ext_cap_raw = 15
        if ext_cap_raw is not None:
            ext_pos = max(0, min(100, int(ext_cap_raw)))
            ext_single = 0 if ext_pos == 0 else min(base_single if base_single > 0 else 5, max(1, min(5, ext_pos // 2)))
            ext_why = (
                str(external_gate.get("advice") or "")
                or f"外盘冲击（{external_gate.get('worst_name') or '外盘'} {worst_ext}%）"
            )
            constraints.append((ext_pos, ext_single, 2, "external_gate", "外盘门禁", ext_why))

    if isinstance(cool_off_guard, Mapping) and bool(cool_off_guard.get("triggered")) and cool_off_guard.get("cap_pct") is not None:
        c_pos = max(0, min(100, int(cool_off_guard["cap_pct"])))
        c_single = 0 if c_pos == 0 else min(base_single if base_single > 0 else 5, max(1, c_pos // 2))
        c_why = str(cool_off_guard.get("reason") or cool_off_guard.get("label") or "触发连亏/回撤冷静期刹车")
        constraints.append((c_pos, c_single, 1, "cool_off_guard", "冷静期刹车", c_why))

    if has_candidates is False:
        constraints.append((0, 0, 0, "empty_pool", "空仓宁缺毋滥", "今日无通过硬及格线的标的"))

    # Pick strictest total cap; on ties, prefer more urgent operational guard (lower tie_priority)
    winner = min(constraints, key=lambda item: (item[0], item[2]))
    eff_pos = winner[0]
    eff_single = 0 if eff_pos == 0 else min(eff_pos, min(c[1] for c in constraints if c[0] == eff_pos or c[3] == winner[3]))
    if eff_pos > 0 and eff_single <= 0:
        eff_single = min(eff_pos, max(1, eff_pos // 2))
    rec_cash = max(0, min(100, 100 - eff_pos))
    probe_pct = 0.0 if eff_single <= 0 else round(eff_single * 0.5, 1)
    add_pct = 0.0 if eff_single <= 0 else round(eff_single - probe_pct, 1)

    return {
        "effective_position_cap_pct": eff_pos,
        "effective_single_cap_pct": eff_single,
        "recommended_cash_pct": rec_cash,
        "probe_tranche_pct": probe_pct,
        "add_tranche_pct": add_pct,
        "binding_source": winner[3],
        "binding_label": winner[4],
        "binding_reason": winner[5],
        "raw_action_policy_cap_pct": base_pos,
        "raw_single_cap_pct": base_single,
    }


def apply_effective_caps_to_policy(
    action_policy: Mapping[str, Any] | None,
    effective_caps: Mapping[str, Any],
) -> dict[str, Any]:
    """Return a copy of ``action_policy`` synced to the single authoritative effective caps."""
    pol = dict(action_policy or {})
    if "raw_position_cap_pct" not in pol:
        pol["raw_position_cap_pct"] = int(effective_caps.get("raw_action_policy_cap_pct") or 0)
    if "raw_single_stock_cap_pct" not in pol:
        pol["raw_single_stock_cap_pct"] = int(effective_caps.get("raw_single_cap_pct") or 0)
    eff_pos = int(effective_caps.get("effective_position_cap_pct") or 0)
    eff_single = int(effective_caps.get("effective_single_cap_pct") or 0)
    pol["position_cap_pct"] = eff_pos
    pol["single_stock_cap_pct"] = eff_single
    pol["effective_position_cap_pct"] = eff_pos
    pol["effective_single_cap_pct"] = eff_single
    pol["cap_binding_source"] = str(effective_caps.get("binding_source") or "action_policy")
    pol["cap_binding_label"] = str(effective_caps.get("binding_label") or "")
    pol["cap_binding_reason"] = str(effective_caps.get("binding_reason") or "")
    return pol


def apply_effective_caps_to_execution_plan(
    execution_plan: Mapping[str, Any] | None,
    effective_caps: Mapping[str, Any],
) -> dict[str, Any]:
    """Sync candidate execution_plan tranche percentages to the single authoritative effective cap."""
    ep = dict(execution_plan or {})
    eff_pos = int(effective_caps.get("effective_position_cap_pct") or 0)
    eff_single = int(effective_caps.get("effective_single_cap_pct") or 0)
    probe_pct = float(effective_caps.get("probe_tranche_pct") or 0.0)
    add_pct = float(effective_caps.get("add_tranche_pct") or 0.0)
    bind_lbl = str(effective_caps.get("binding_label") or "")
    ep["effective_position_cap_pct"] = eff_pos
    ep["effective_single_cap_pct"] = eff_single
    ep["cap_binding_source"] = str(effective_caps.get("binding_source") or "action_policy")
    ep["cap_binding_label"] = bind_lbl
    ep["probe_tranche_pct"] = probe_pct
    ep["add_tranche_pct"] = add_pct
    if eff_single <= 0:
        ep["add_tranche_rule"] = f"当前生效上限 0%（{bind_lbl or '空仓/只观察'}），暂不开新仓"
    else:
        bind_note = f"（{bind_lbl}封顶：总仓≤{eff_pos}%/单票≤{eff_single}%）" if bind_lbl else f"（总仓≤{eff_pos}%/单票≤{eff_single}%）"
        ep["add_tranche_rule"] = (
            f"分批建仓{bind_note}：底仓试错 50%({probe_pct}%)，"
            f"次日走强确认符合剧本且站稳分时 VWAP 再加剩余 50%({add_pct}%)，走弱严禁补仓"
        )
    return ep


UNIFIED_VERSION_KEYS: tuple[str, ...] = (
    "_daily_action_pool",
    "_daily_playbook_history",
    "_market_truth_daily",
    "_gj_qmt_snapshot",
    "_gj_qmt_orders",
)


def read_unified_db_version(engine: Engine) -> str:
    """Ultra-light DB version stamp across unified state keys to keep multi-worker caches in sync."""
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT strategy_key, COALESCE(version, 0), COALESCE(updated_at, ''), "
                    "LENGTH(COALESCE(config_json, '')) "
                    "FROM st_strategy_center_config "
                    "WHERE strategy_key IN ("
                    "'_daily_action_pool','_daily_playbook_history','_market_truth_daily',"
                    "'_gj_qmt_snapshot','_gj_qmt_orders') "
                    "ORDER BY strategy_key"
                )
            ).fetchall()
        if not rows:
            return ""
        return "|".join(f"{r[0]}:{r[1]}:{r[2]}:{r[3]}" for r in rows)
    except Exception:
        return ""


def canonical_truth_hash(payload: Mapping[str, Any]) -> str:
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


# ---------------------------------------------------------------------------
# Absorbed V2 deterministic classifier (replaces deleted market_state_v2.py)
# ---------------------------------------------------------------------------

def classify_market_state(
    snapshot: dict[str, Any] | None,
    *,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    snapshot = snapshot or {}
    config = config or load_market_state_config()
    thresholds = config["thresholds"]
    risk = _num(snapshot.get("risk_score"))
    change = _num(snapshot.get("market_change_pct"))
    breadth = _num(snapshot.get("breadth_pct"))
    trend = _num(snapshot.get("trend_score"))
    switch = _num(snapshot.get("switch_score"))
    evidence: list[str] = []

    extreme_cfg = thresholds["extreme_event"]
    extreme_flag = any(bool(snapshot.get(flag)) for flag in extreme_cfg["explicit_flags"])
    if (
        extreme_flag
        or (risk is not None and risk >= float(extreme_cfg["risk_score_enter_gte"]))
        or (change is not None and change <= float(extreme_cfg["market_change_enter_lte"]))
    ):
        if extreme_flag:
            evidence.append("极端事件标志已触发")
        if risk is not None and risk >= float(extreme_cfg["risk_score_enter_gte"]):
            evidence.append(f"风险分数{risk:.1f}达到极端阈值")
        if change is not None and change <= float(extreme_cfg["market_change_enter_lte"]):
            evidence.append(f"市场变动{change:.2f}%达到极端阈值")
        return {"candidate_state": "extreme_event", "evidence": evidence, "source_status": "fresh"}

    risk_cfg = thresholds["risk_declining"]
    risk_flag = any(bool(snapshot.get(flag)) for flag in risk_cfg["explicit_flags"])
    if (
        risk_flag
        or (risk is not None and risk >= float(risk_cfg["risk_score_enter_gte"]))
        or (change is not None and change < float(risk_cfg["market_change_enter_lt"]))
    ):
        if risk_flag:
            evidence.append("风险/技术风控标志已触发")
        if risk is not None and risk >= float(risk_cfg["risk_score_enter_gte"]):
            evidence.append(f"风险分数{risk:.1f}偏高")
        if change is not None and change < float(risk_cfg["market_change_enter_lt"]):
            evidence.append(f"市场变动{change:.2f}%偏弱")
        return {"candidate_state": "risk_declining", "evidence": evidence, "source_status": "fresh"}

    high_cfg = thresholds["high_range"]
    high_flag = any(bool(snapshot.get(flag)) for flag in high_cfg["explicit_flags"])
    if (
        high_flag
        or (breadth is not None and breadth < float(high_cfg["breadth_enter_lt"]))
        or (switch is not None and switch >= float(high_cfg["switch_score_enter_gte"]))
    ):
        if high_flag:
            evidence.append("市场处于高位区间")
        if breadth is not None and breadth < float(high_cfg["breadth_enter_lt"]):
            evidence.append(f"市场宽度{breadth:.1f}%收窄")
        if switch is not None and switch >= float(high_cfg["switch_score_enter_gte"]):
            evidence.append(f"风格切换分数{switch:.1f}偏高")
        return {"candidate_state": "high_range", "evidence": evidence, "source_status": "fresh"}

    bull_cfg = thresholds["trend_bullish"]
    if risk is not None and breadth is not None and trend is not None:
        if (
            trend >= float(bull_cfg["trend_score_enter_gte"])
            and breadth >= float(bull_cfg["breadth_enter_gte"])
            and risk < float(bull_cfg["risk_score_enter_lt"])
        ):
            evidence.extend(
                [
                    f"趋势分数{trend:.1f}达到偏多阈值",
                    f"市场宽度{breadth:.1f}%支持趋势",
                    f"风险分数{risk:.1f}低于偏多上限",
                ]
            )
            return {"candidate_state": "trend_bullish", "evidence": evidence, "source_status": "fresh"}
        evidence.append("有效数据未满足趋势偏多，按高位震荡观察")
        return {"candidate_state": "high_range", "evidence": evidence, "source_status": "fresh"}

    available = {
        "risk_score": risk,
        "market_change_pct": change,
        "breadth_pct": breadth,
        "trend_score": trend,
        "switch_score": switch,
    }
    missing = [k for k, v in available.items() if v is None]
    return {
        "candidate_state": "unknown",
        "evidence": ["缺少状态模型必要输入：" + "、".join(missing)],
        "source_status": "missing",
        "missing_inputs": missing,
    }


def transition_market_state(
    snapshot: dict[str, Any] | None,
    *,
    previous: dict[str, Any] | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    config = config or load_market_state_config()
    classified = classify_market_state(snapshot, config=config)
    candidate = str(classified["candidate_state"])
    transition = config["transition"]
    previous = previous or {}
    previous_final = str(previous.get("final_state") or "")
    previous_candidate = str(previous.get("candidate_state") or "")
    previous_streak = int(previous.get("candidate_streak") or 0)
    previous_days = int(previous.get("state_days") or 0)
    previous_cooldown = int(previous.get("cooldown_remaining") or 0)

    result = {
        **classified,
        "key": candidate,
        "final_state": candidate,
        "candidate_streak": 1,
        "state_days": 1,
        "cooldown_remaining": 0,
        "config_version": str(config["config_version"]),
        "config_hash": market_state_config_hash(),
        "transition_reason": "initial_state",
    }
    if candidate == "unknown":
        result["key"] = "unknown"
        result["transition_reason"] = "missing_required_inputs"
        return result
    if not previous_final or previous_final == "unknown":
        if candidate == "extreme_event":
            result["cooldown_remaining"] = int(transition["cooldown_after_extreme_trade_days"])
            result["transition_reason"] = "initial_extreme_event"
        return result

    candidate_streak = previous_streak + 1 if candidate == previous_candidate else 1
    result["candidate_streak"] = candidate_streak

    if candidate == "extreme_event":
        result["key"] = "extreme_event"
        result["final_state"] = "extreme_event"
        result["state_days"] = previous_days + 1 if previous_final == candidate else 1
        result["cooldown_remaining"] = int(transition["cooldown_after_extreme_trade_days"])
        result["transition_reason"] = "extreme_event_immediate"
        return result

    if previous_final == "extreme_event":
        result["key"] = str(transition["cooldown_state"])
        result["final_state"] = str(transition["cooldown_state"])
        result["state_days"] = 1
        result["cooldown_remaining"] = int(transition["cooldown_after_extreme_trade_days"])
        result["transition_reason"] = "post_extreme_cooldown_started"
        return result

    if previous_cooldown > 0:
        result["key"] = str(transition["cooldown_state"])
        result["final_state"] = str(transition["cooldown_state"])
        result["state_days"] = previous_days + 1 if previous_final == result["final_state"] else 1
        result["cooldown_remaining"] = max(0, previous_cooldown - 1)
        result["transition_reason"] = "post_extreme_cooldown_active"
        return result

    risk = _num((snapshot or {}).get("risk_score"))
    change = _num((snapshot or {}).get("market_change_pct"))
    breadth = _num((snapshot or {}).get("breadth_pct"))
    trend = _num((snapshot or {}).get("trend_score"))
    switch = _num((snapshot or {}).get("switch_score"))
    thresholds = config["thresholds"]
    keep_previous = False
    if previous_final == "risk_declining":
        cfg = thresholds["risk_declining"]
        risk_flag = any(bool((snapshot or {}).get(flag)) for flag in cfg["explicit_flags"])
        keep_previous = (
            risk_flag or risk is None or change is None
            or risk >= float(cfg["risk_score_exit_lt"])
            or change < float(cfg["market_change_exit_gte"])
        )
    elif previous_final == "high_range":
        cfg = thresholds["high_range"]
        high_flag = any(bool((snapshot or {}).get(flag)) for flag in cfg["explicit_flags"])
        keep_previous = (
            high_flag or breadth is None or switch is None
            or breadth < float(cfg["breadth_exit_gte"])
            or switch >= float(cfg["switch_score_exit_lt"])
        )
    elif previous_final == "trend_bullish":
        cfg = thresholds["trend_bullish"]
        keep_previous = (
            trend is not None and breadth is not None and risk is not None
            and trend >= float(cfg["trend_score_exit_lt"])
            and breadth >= float(cfg["breadth_exit_lt"])
            and risk < float(cfg["risk_score_exit_gte"])
        )
    if keep_previous and candidate != "extreme_event":
        result["key"] = previous_final
        result["final_state"] = previous_final
        result["state_days"] = previous_days + 1
        result["transition_reason"] = "hysteresis_exit_threshold_not_met"
        return result

    if candidate == previous_final:
        result["key"] = previous_final
        result["final_state"] = previous_final
        result["state_days"] = previous_days + 1
        result["transition_reason"] = "state_continues"
        return result

    worsening = STATE_SEVERITY.get(candidate, 4) > STATE_SEVERITY.get(previous_final, 4)
    if worsening and bool(transition.get("worsening_transition_is_immediate")):
        result["state_days"] = 1
        result["transition_reason"] = "risk_worsening_immediate"
        return result

    confirm_days = int((transition["confirm_days"] or {}).get(candidate, 1))
    minimum_days = int((transition["minimum_state_days"] or {}).get(previous_final, 1))
    if candidate_streak >= confirm_days and previous_days >= minimum_days:
        result["state_days"] = 1
        result["transition_reason"] = "confirmed_transition"
        return result

    result["key"] = previous_final
    result["final_state"] = previous_final
    result["state_days"] = previous_days + 1
    result["transition_reason"] = (
        f"transition_pending:{candidate_streak}/{confirm_days};"
        f"state_days:{previous_days}/{minimum_days}"
    )
    return result


# ---------------------------------------------------------------------------
# Unified 5-State Sentiment Cycle + Hysteresis
# ---------------------------------------------------------------------------

def classify_sentiment_cycle(
    metrics: Mapping[str, Any],
    *,
    previous_truth: Mapping[str, Any] | None = None,
    mainline_count: int = 0,
) -> dict[str, Any]:
    """Classify the unified 5-state sentiment cycle with anti-whipsaw hysteresis."""
    up_pct = _num(metrics.get("up_coverage_pct"), 50.0) or 0.0
    med_pct = _num(metrics.get("return_median_pct"), 0.0) or 0.0
    zt_cnt = int(metrics.get("limit_up_count") or 0)
    dt_cnt = int(metrics.get("limit_down_count") or 0)
    max_boards = int(metrics.get("max_boards") or 0)
    broken_rate = _num(metrics.get("broken_rate_pct"), 25.0) or 0.0
    prev_zt_chg = _num(metrics.get("prev_zt_avg_chg_pct"))
    amt_chg = _num(metrics.get("amount_change_pct"), 0.0) or 0.0
    prev_up_pct = _num(metrics.get("prev_up_coverage_pct"))

    prev_cycle = str((previous_truth or {}).get("sentiment", {}).get("cycle") or "")
    prev_repair_days = int((previous_truth or {}).get("sentiment", {}).get("repair_streak") or 0)
    reasons: list[str] = []

    # 1. Raw candidate cycle
    if up_pct < 20.0 or (max_boards <= 2 and dt_cnt >= 20):
        candidate = "ICE"
        reasons.append(f"上涨占比 {up_pct:.1f}% / 跌停 {dt_cnt} 家 / 连板高度 {max_boards}，处于冰点")
    elif (
        med_pct <= -3.5
        or (up_pct < 35.0 and prev_up_pct is not None and prev_up_pct < 35.0)
        or med_pct < -1.5
        or (prev_zt_chg is not None and prev_zt_chg < -2.0)
    ):
        candidate = "EBB"
        reasons.append(
            f"中位涨幅 {med_pct:+.2f}%、上涨占比 {up_pct:.1f}%"
            + (f"、昨涨停溢价 {prev_zt_chg:+.2f}%" if prev_zt_chg is not None else "")
        )
    elif (
        (max_boards >= 6 and broken_rate >= 40.0)
        or (prev_up_pct is not None and prev_up_pct >= 75.0 and up_pct < 45.0)
        or (zt_cnt >= 90 and broken_rate >= 38.0)
    ):
        candidate = "CLIMAX"
        reasons.append(f"连板高度 {max_boards}、炸板率 {broken_rate:.1f}%，进入高潮分化")
    elif (
        up_pct >= 45.0
        and (prev_up_pct is None or prev_up_pct >= 45.0)
        and mainline_count >= 1
        and max_boards >= 4
        and broken_rate < 35.0
    ):
        candidate = "FERMENT"
        reasons.append(f"连续强势（上涨 {up_pct:.1f}%）、{mainline_count} 条主线清晰、连板高度 {max_boards}")
    elif up_pct >= 50.0 and broken_rate <= 35.0 and (amt_chg >= 0 or (prev_zt_chg is not None and prev_zt_chg > 0)):
        candidate = "START"
        reasons.append(f"上涨占比回升至 {up_pct:.1f}%、封板率 {100.0 - broken_rate:.1f}%，启动修复")
    elif up_pct < 40.0 or med_pct < -0.5:
        candidate = "EBB"
        reasons.append(f"市场偏弱（上涨 {up_pct:.1f}%、中位 {med_pct:+.2f}%），按退潮防守")
    else:
        candidate = "START"
        reasons.append(f"温和修复（上涨 {up_pct:.1f}%、中位 {med_pct:+.2f}%）")

    # 2. Anti-whipsaw hysteresis: leaving EBB requires 1 strong repair (>=60% & low limit-down)
    # or 2 consecutive mild repair days.
    cycle = candidate
    repair_streak = 0
    hysteresis_note = ""
    if prev_cycle == "EBB" and candidate in {"START", "FERMENT"}:
        strong_repair = up_pct >= 60.0 and dt_cnt < 15 and med_pct > 0.5
        mild_repair = up_pct >= 48.0 and med_pct >= 0.0 and dt_cnt < 20
        if strong_repair:
            cycle = "START"
            repair_streak = prev_repair_days + 1
            hysteresis_note = "强修复确认脱离退潮"
        elif mild_repair:
            repair_streak = prev_repair_days + 1
            if repair_streak >= 2:
                cycle = "START"
                hysteresis_note = "连续2日温和修复脱离退潮"
            else:
                cycle = "EBB"
                hysteresis_note = "退潮滞回保护（仅1日温和反弹，防一日游）"
                reasons.append(hysteresis_note)
        else:
            cycle = "EBB"
            repair_streak = 0
            hysteresis_note = "未达退潮解除门槛"
    elif candidate in {"START", "FERMENT"}:
        repair_streak = prev_repair_days + 1

    meta = CYCLE_META[cycle]
    return {
        "cycle": cycle,
        "candidate_cycle": candidate,
        "label": meta["label"],
        "position_cap_pct": meta["position_cap_pct"],
        "advice": meta["advice"],
        "repair_streak": repair_streak,
        "hysteresis_note": hysteresis_note,
        "reasons": reasons,
    }


# ---------------------------------------------------------------------------
# Unified "今日不宜出手" No-Trade Gate
# ---------------------------------------------------------------------------

def evaluate_no_trade_gate(
    *,
    sentiment: Mapping[str, Any],
    metrics: Mapping[str, Any],
    mainlines: Sequence[Mapping[str, Any]],
    external_gate: Mapping[str, Any] | None = None,
    auction_snapshot: Mapping[str, Any] | None = None,
    intraday_snapshot: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Evaluate the single authoritative RED/YELLOW/GREEN action light."""
    cycle = str(sentiment.get("cycle") or "EBB")
    up_pct = _num(metrics.get("up_coverage_pct"), 50.0) or 0.0
    med_pct = _num(metrics.get("return_median_pct"), 0.0) or 0.0
    neg_streak = int(metrics.get("negative_median_streak") or 0)
    down_pct = 100.0 - up_pct

    reasons: list[str] = []

    # Rule 1: EBB cycle without strong 09:26 auction repair
    if cycle == "EBB":
        auc_up = _num((auction_snapshot or {}).get("auction_up_pct"))
        auc_dt = int((auction_snapshot or {}).get("auction_limit_down_count") or 0)
        if auction_snapshot is None:
            reasons.append("情绪处于退潮防守期（EBB）")
        elif (auc_up is not None and auc_up < 35.0) or auc_dt >= 15:
            reasons.append(f"退潮期且竞价未修复（竞价红盘 {auc_up if auc_up is not None else '-'}%、跌停开盘 {auc_dt} 家）")
        elif auc_up is None or auc_up < 55.0:
            reasons.append("退潮期且竞价无强修复")

    # Rule 2: Extreme single-day selloff or overseas black swan
    if med_pct <= -3.0 or down_pct >= 80.0:
        reasons.append(f"单日极端普跌（中位 {med_pct:+.2f}%、下跌家数占比 {down_pct:.1f}%）")
    if external_gate:
        worst_ext = _num(external_gate.get("worst_change_pct"))
        if worst_ext is not None and worst_ext <= -2.5:
            reasons.append(f"外盘重大冲击（{external_gate.get('worst_name') or 'A50/纳指'} {worst_ext:+.2f}%）")
        if bool(external_gate.get("major_bearish_event")):
            reasons.append("触发重大利空事件门禁")

    # Rule 3: Intraday avalanche
    if intraday_snapshot:
        drop_from_open = _num(intraday_snapshot.get("up_pct_drop_from_open"), 0.0) or 0.0
        down_cnt = int(intraday_snapshot.get("down_count") or 0)
        if drop_from_open > 25.0 and down_cnt > 4000:
            reasons.append(f"盘中情绪雪崩（红盘率回落 {drop_from_open:.1f}pct、下跌 {down_cnt} 家）")

    # Rule 4: No valid mainline + 3 consecutive negative median days
    active_mainlines = [m for m in mainlines if m.get("stage") in {"START", "FERMENT"}]
    if not active_mainlines and neg_streak >= 3:
        reasons.append(f"无明确主线且连续 {neg_streak} 日全市场中位收益为负（电风扇阴跌市）")

    if reasons:
        return {
            "light": "RED",
            "no_trade": True,
            "headline": f"【今日不宜出手】{'；'.join(reasons[:2])}｜短线与主升浪新开仓已冻结",
            "reasons": reasons,
            "position_cap_pct": 10,
            "frozen_lanes": ["short_term", "main_wave", "mainline"],
        }

    if cycle in {"ICE", "CLIMAX"} or not active_mainlines:
        warn_reasons: list[str] = []
        if cycle == "ICE":
            warn_reasons.append("冰点期仅限轻仓试错，禁止追高")
        elif cycle == "CLIMAX":
            warn_reasons.append("高潮分化期禁止追高，只做核心分歧低吸与兑现")
        if not active_mainlines:
            warn_reasons.append("当前无持续主线，以波段低吸为主")
        return {
            "light": "YELLOW",
            "no_trade": False,
            "headline": f"【谨慎控仓】{'；'.join(warn_reasons)}",
            "reasons": warn_reasons,
            "position_cap_pct": min(40, int(sentiment.get("position_cap_pct") or 40)),
            "frozen_lanes": ["short_term"] if cycle == "CLIMAX" else [],
        }

    return {
        "light": "GREEN",
        "no_trade": False,
        "headline": f"【可按纪律出手】{sentiment.get('label')} · 主线 {len(active_mainlines)} 条清晰 · 总仓位上限 ≤{sentiment.get('position_cap_pct')}%",
        "reasons": [f"情绪{sentiment.get('label')}且存在 {len(active_mainlines)} 条活跃主线"],
        "position_cap_pct": int(sentiment.get("position_cap_pct") or 60),
        "frozen_lanes": [],
    }


# ---------------------------------------------------------------------------
# Database collectors (Read-only queries on authoritative base tables)
# ---------------------------------------------------------------------------

def is_post_close_trade_date_ready(
    engine: Engine,
    trade_date: str,
    *,
    now: datetime | None = None,
) -> tuple[bool, str]:
    """Hard gate: refuse generating/persisting post_close truth/pool before 15:00 close or without daily kline."""
    td = str(trade_date or "").strip()[:10]
    if not td:
        return False, "empty_trade_date"
    current = now or _now_shanghai()
    if current.tzinfo is not None:
        current = current.astimezone(SHANGHAI).replace(tzinfo=None)
    today_str = current.date().isoformat()
    if td > today_str:
        return False, "future_trade_date"
    if td == today_str and current.time() < datetime_time(15, 0):
        return False, "before_market_close_1500"
    try:
        with engine.connect() as conn:
            cnt = conn.execute(
                text(
                    "SELECT COUNT(*) FROM sm_stock_kline "
                    "WHERE k_type = 1 AND adjust_type = 0 AND trade_date = :d"
                ),
                {"d": td},
            ).scalar()
        if int(cnt or 0) <= 0:
            return False, "no_closed_daily_kline"
    except Exception:
        return False, "kline_check_unavailable"
    return True, "ok"


def overlay_live_quotes_on_items(
    engine: Engine,
    items: Sequence[dict[str, Any]],
    *,
    pool_trade_date: str = "",
    now: datetime | None = None,
) -> dict[str, Any]:
    """Overlay real-time ``sm_stock_current`` quotes onto pool/cockpit candidate items during trading hours.

    Always preserves ``signal_close`` and ``signal_change_pct`` from the pick date, while
    binding ``price``/``close``/``change_pct`` to ``live_price``/``live_change_pct`` whenever
    ``sm_stock_current`` has a fresher intraday quote (e.g., today >= 09:15 > pool_trade_date).
    """
    pool_td = str(pool_trade_date or "").strip()[:10]
    codes = sorted({
        str(it.get("stock_code") or "").strip().zfill(6)
        for it in items
        if isinstance(it, dict) and str(it.get("stock_code") or "").strip()
    })
    live_map: dict[str, dict[str, Any]] = {}
    if codes:
        ph = ",".join(f":lc{i}" for i in range(len(codes)))
        try:
            with engine.connect() as conn:
                rows = conn.execute(
                    text(
                        f"SELECT stock_code, price, change_pct, snapshot_at "
                        f"FROM sm_stock_current "
                        f"WHERE price > 0 AND stock_code IN ({ph})"
                    ),
                    {f"lc{i}": c for i, c in enumerate(codes)},
                ).fetchall()
            current = now or _now_shanghai()
            if current.tzinfo is not None:
                current = current.astimezone(SHANGHAI).replace(tzinfo=None)
            today_str = current.date().isoformat()
            is_intraday_now = datetime_time(9, 15) <= current.time() < datetime_time(15, 5)
            for sc, px, chg, snap_at in rows:
                cs = str(sc or "").strip().zfill(6)
                snap_str = str(snap_at or "").strip()[:19]
                snap_d = snap_str[:10]
                snap_t = snap_str[11:19]
                if not snap_d or px is None:
                    continue
                is_fresher = bool(
                    (pool_td and snap_d > pool_td and (not snap_t or snap_t >= "09:15:00"))
                    or (pool_td and snap_d == pool_td and snap_d == today_str and is_intraday_now)
                    or (not pool_td and snap_d == today_str and (not snap_t or snap_t >= "09:15:00"))
                )
                if not is_fresher:
                    continue
                prev = live_map.get(cs)
                if prev is None or snap_str > str(prev.get("snapshot_at") or ""):
                    live_map[cs] = {
                        "price": round(float(px), 2),
                        "change_pct": round(float(chg), 2) if chg is not None else None,
                        "snapshot_at": snap_str,
                    }
        except Exception:
            live_map = {}

    latest_snap = ""
    live_count = 0
    for it in items:
        if not isinstance(it, dict):
            continue
        cs = str(it.get("stock_code") or "").strip().zfill(6)
        # Preserve original pick-date close & change_pct before applying live overlay
        if "signal_close" not in it:
            orig_px = it.get("close") if it.get("close") is not None else it.get("price")
            it["signal_close"] = round(float(orig_px), 2) if orig_px is not None else None
        if "signal_change_pct" not in it:
            orig_chg = it.get("change_pct")
            it["signal_change_pct"] = round(float(orig_chg), 2) if orig_chg is not None else None
        q = live_map.get(cs)
        if q:
            it["live_price"] = q["price"]
            it["live_change_pct"] = q["change_pct"]
            it["live_snapshot_at"] = q["snapshot_at"]
            it["quote_is_live"] = True
            it["price"] = q["price"]
            it["close"] = q["price"]
            if q["change_pct"] is not None:
                it["change_pct"] = q["change_pct"]
            live_count += 1
            if q["snapshot_at"] > latest_snap:
                latest_snap = q["snapshot_at"]
        else:
            it["live_price"] = None
            it["live_change_pct"] = None
            it["live_snapshot_at"] = None
            it["quote_is_live"] = False

    return {
        "quote_is_live": live_count > 0,
        "live_snapshot_at": latest_snap or None,
        "live_count": live_count,
    }


def resolve_latest_trade_date(
    engine: Engine,
    requested_date: str | None = None,
    *,
    now: datetime | None = None,
) -> str:
    current = now or _now_shanghai()
    if current.tzinfo is not None:
        current = current.astimezone(SHANGHAI).replace(tzinfo=None)
    today_str = current.date().isoformat()
    before_close = current.time() < datetime_time(15, 0)

    if requested_date:
        req_d = str(requested_date).strip()[:10]
        # Never allow today before 15:00 close (or future date) to trigger a bogus post_close build!
        if req_d > today_str or (req_d == today_str and before_close):
            pass  # fall through to latest closed kline date strictly < today_str
        else:
            return req_d

    comparator = "<" if before_close else "<="
    with engine.connect() as conn:
        d = conn.execute(
            text(
                f"SELECT MAX(trade_date) FROM sm_stock_kline "
                f"WHERE k_type = 1 AND adjust_type = 0 AND trade_date {comparator} :today"
            ),
            {"today": today_str},
        ).scalar()
    return str(d)[:10] if d else ""


def _recent_trade_dates(engine: Engine, end_date: str, limit: int = 25) -> list[str]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT trade_date FROM si_trade_calendar "
                "WHERE trade_status = 1 AND trade_date <= :d "
                "ORDER BY trade_date DESC LIMIT :lim"
            ),
            {"d": end_date, "lim": int(limit)},
        ).scalars().all()
    if rows:
        return sorted(str(r)[:10] for r in rows)
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT DISTINCT trade_date FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 AND trade_date <= :d "
                "ORDER BY trade_date DESC LIMIT :lim"
            ),
            {"d": end_date, "lim": int(limit)},
        ).scalars().all()
    return sorted(str(r)[:10] for r in rows)


def collect_market_metrics(engine: Engine, trade_date: str) -> dict[str, Any]:
    """Compute authoritative full-market breadth, median, limit-up/down, boards, and prev-ZT premium."""
    tds = _recent_trade_dates(engine, trade_date, limit=12)
    if not tds or trade_date not in tds:
        tds = sorted({*tds, trade_date})
    idx = tds.index(trade_date)
    prev_td = tds[idx - 1] if idx > 0 else None
    start_6d = tds[max(0, idx - 5)]

    with engine.connect() as conn:
        # Today full A-share bars; enrich short_name from si_all_code / sm_stock_snapshot for ST 5% accuracy
        name_map: dict[str, str] = {}
        for tbl in ("si_all_code", "sm_stock_snapshot"):
            try:
                for sc_n, nm_n in conn.execute(text(f"SELECT stock_code, short_name FROM {tbl}")).fetchall():
                    if sc_n and nm_n and str(sc_n) not in name_map:
                        name_map[str(sc_n)] = str(nm_n)
            except Exception:
                continue

        day_rows = conn.execute(
            text(
                """
                SELECT stock_code, open, high, low, close, pre_close, change_pct, amount
                  FROM sm_stock_kline
                 WHERE k_type = 1 AND adjust_type = 0
                   AND trade_date = :d
                   AND close > 0
                """
            ),
            {"d": trade_date},
        ).fetchall()

        chgs: list[float] = []
        up_cnt = down_cnt = flat_cnt = zt_cnt = dt_cnt = touch_zt = 0
        total_amt = 0.0
        zt_codes_today: list[str] = []
        for code, op, hi, lo, cl, pre, pct, amt in day_rows:
            code_s = str(code)
            if not code_s.startswith(("00", "30", "60", "68")):
                continue
            short_name = name_map.get(code_s, "")
            p = _num(pct, 0.0) or 0.0
            chgs.append(p)
            total_amt += float(amt or 0.0)
            if p > 0:
                up_cnt += 1
            elif p < 0:
                down_cnt += 1
            else:
                flat_cnt += 1
            lim_thr = price_limit_threshold_pct(code_s, short_name, trade_date=trade_date)
            pre_f = float(pre or 0.0)
            hi_f = float(hi or 0.0)
            if p >= lim_thr:
                zt_cnt += 1
                zt_codes_today.append(code_s)
            elif pre_f > 0 and ((hi_f / pre_f - 1.0) * 100.0) >= lim_thr:
                touch_zt += 1
            if p <= -lim_thr:
                dt_cnt += 1

        total_cnt = len(chgs)
        up_pct = (up_cnt * 100.0 / total_cnt) if total_cnt else 0.0
        med_pct = statistics.median(chgs) if chgs else 0.0
        broken_cnt = touch_zt
        broken_rate = (broken_cnt * 100.0 / (zt_cnt + broken_cnt)) if (zt_cnt + broken_cnt) > 0 else 0.0

        # Max consecutive boards among today's limit-up stocks (6-day window)
        max_boards = 1 if zt_codes_today else 0
        if zt_codes_today:
            sample_codes = zt_codes_today[:120]
            ph = ",".join(f":z{i}" for i in range(len(sample_codes)))
            params = {"s": start_6d, "e": trade_date, **{f"z{i}": c for i, c in enumerate(sample_codes)}}
            b_rows = conn.execute(
                text(
                    f"""
                    SELECT stock_code, COUNT(*) AS cnt
                      FROM sm_stock_kline
                     WHERE k_type = 1 AND adjust_type = 0
                       AND trade_date BETWEEN :s AND :e
                       AND stock_code IN ({ph})
                       AND change_pct >= 9.5
                     GROUP BY stock_code
                    """
                ),
                params,
            ).fetchall()
            if b_rows:
                max_boards = max(int(r[1] or 1) for r in b_rows)

        # Previous trading day stats (amount change, prev breadth, prev ZT avg today change)
        prev_amt = 0.0
        prev_up_pct: float | None = None
        prev_zt_avg_chg: float | None = None
        if prev_td:
            prev_rows = conn.execute(
                text(
                    """
                    SELECT stock_code, change_pct, amount
                      FROM sm_stock_kline
                     WHERE k_type = 1 AND adjust_type = 0
                       AND trade_date = :d AND close > 0
                    """
                ),
                {"d": prev_td},
            ).fetchall()
            p_tot = p_up = 0
            prev_zt_codes: list[str] = []
            for code, pct, amt in prev_rows:
                cs = str(code)
                if not cs.startswith(("00", "30", "60", "68")):
                    continue
                p = _num(pct, 0.0) or 0.0
                p_tot += 1
                if p > 0:
                    p_up += 1
                prev_amt += float(amt or 0.0)
                if p >= (19.5 if cs.startswith(("30", "68")) else 9.5):
                    prev_zt_codes.append(cs)
            if p_tot > 0:
                prev_up_pct = p_up * 100.0 / p_tot
            if prev_zt_codes:
                today_chg_map = {str(r[0]): _num(r[6], 0.0) or 0.0 for r in day_rows}
                matched = [today_chg_map[c] for c in prev_zt_codes if c in today_chg_map]
                if matched:
                    prev_zt_avg_chg = statistics.mean(matched)

        amt_chg_pct = ((total_amt - prev_amt) * 100.0 / prev_amt) if prev_amt > 0 else 0.0

        # Bull-trend stock ratio (% of stocks closing above MA20 with MA5 > MA20 over recent 20d)
        bull_trend_ratio_pct = 0.0
        try:
            start_20d = tds[max(0, idx - 19)] if tds else trade_date
            ma_rows = conn.execute(
                text(
                    """
                    SELECT stock_code, trade_date, close
                      FROM sm_stock_kline
                     WHERE k_type = 1 AND adjust_type = 0
                       AND trade_date BETWEEN :s20 AND :e
                       AND close > 0
                     ORDER BY stock_code, trade_date ASC
                    """
                ),
                {"s20": start_20d, "e": trade_date},
            ).fetchall()
            if ma_rows:
                closes_by_code: dict[str, list[float]] = defaultdict(list)
                for sc_m, _, cl_m in ma_rows:
                    cs = str(sc_m)
                    if cs.startswith(("00", "30", "60", "68")):
                        closes_by_code[cs].append(float(cl_m))
                bull_n = tot_ma = 0
                for vals in closes_by_code.values():
                    if len(vals) >= 15:
                        tot_ma += 1
                        ma5_v = sum(vals[-5:]) / 5.0
                        ma20_v = sum(vals[-20:]) / min(20, len(vals))
                        if vals[-1] > ma20_v and ma5_v > ma20_v:
                            bull_n += 1
                if tot_ma > 0:
                    bull_trend_ratio_pct = bull_n * 100.0 / tot_ma
        except Exception:
            pass

        # Consecutive negative median days (from st_quant_review_digest if present, plus today)
        neg_streak = 1 if med_pct < 0 else 0
        if neg_streak:
            try:
                q_rows = conn.execute(
                    text(
                        "SELECT review_date, market_structure_json "
                        "FROM st_quant_review_digest "
                        "WHERE review_date < :d ORDER BY review_date DESC LIMIT 5"
                    ),
                    {"d": trade_date},
                ).fetchall()
                for _, msj in q_rows:
                    ms = json.loads(msj) if msj else {}
                    m = _num(ms.get("return_median_pct"))
                    if m is not None and m < 0:
                        neg_streak += 1
                    else:
                        break
            except Exception:
                pass

    return {
        "total_count": total_cnt,
        "up_count": up_cnt,
        "down_count": down_cnt,
        "flat_count": flat_cnt,
        "up_coverage_pct": _round2(up_pct),
        "prev_up_coverage_pct": _round2(prev_up_pct),
        "return_median_pct": _round2(med_pct),
        "limit_up_count": zt_cnt,
        "limit_down_count": dt_cnt,
        "broken_board_count": broken_cnt,
        "broken_rate_pct": _round2(broken_rate),
        "max_boards": max_boards,
        "prev_zt_avg_chg_pct": _round2(prev_zt_avg_chg),
        "total_amount_yi": round(total_amt / 1e8, 1),
        "amount_change_pct": _round2(amt_chg_pct),
        "bull_trend_ratio_pct": _round2(bull_trend_ratio_pct),
        "negative_median_streak": neg_streak,
    }


def compute_style_switch_facts(
    engine: Engine,
    trade_date: str,
    *,
    metrics: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Compute 3 objective market style-switch facts (Item 6, zero-lookahead):
      1. rotation_chaos: yesterday Top-5 concepts' today Top-10 retention & next-day avg return
      2. huddle_collapse: Top-10 prior-5d counter-trend huddle cores breaking MA5 / dumping on broad rebound
      3. mainline confirmation metadata consumed by compute_eastmoney_mainlines
    """
    tds = _recent_trade_dates(engine, trade_date, limit=10)
    if not tds or trade_date not in tds:
        tds = sorted({*tds, trade_date})
    idx = tds.index(trade_date)
    prev_td = tds[idx - 1] if idx > 0 else None
    start_6d = tds[max(0, idx - 5)]

    rotation_chaos = False
    retention_top10_pct: float | None = None
    prev_top5_avg_chg: float | None = None
    prev_top5_names: list[str] = []
    huddle_collapse = False
    huddle_break_ratio: float | None = None
    huddle_avg_chg: float | None = None
    huddle_cores: list[dict[str, Any]] = []

    up_pct = _num((metrics or {}).get("up_coverage_pct"), 50.0) or 50.0
    med_pct = _num((metrics or {}).get("return_median_pct"), 0.0) or 0.0

    with engine.connect() as conn:
        # 1. Electric-fan rotation / no-mainline check from sm_concept_east_kline
        if prev_td:
            try:
                bk_nm: dict[str, str] = {}
                try:
                    for fic, fnm in conn.execute(
                        text("SELECT DISTINCT index_code, index_name FROM sm_concept_capital_flow_east WHERE index_code IS NOT NULL AND index_name IS NOT NULL")
                    ).fetchall():
                        if fic and fnm:
                            bk_nm[str(fic).strip()] = str(fnm).strip()
                except Exception:
                    pass
                c_rows = conn.execute(
                    text(
                        """
                        SELECT k.index_code, COALESCE(c.name, k.index_code) AS cname,
                               k.trade_date, k.change_pct
                          FROM sm_concept_east_kline k
                          LEFT JOIN si_concept_code_east c ON c.concept_code = k.index_code
                         WHERE k.k_type = 1 AND k.trade_date IN (:p, :t)
                        """
                    ),
                    {"p": prev_td, "t": trade_date},
                ).fetchall()
                prev_list: list[tuple[str, str, float]] = []
                today_list: list[tuple[str, str, float]] = []
                for ic, cn, td_v, pct in c_rows:
                    ic_s = str(ic)
                    nm = bk_nm.get(ic_s) or str(cn or ic_s)
                    if any(sk in nm for sk in ("昨日", "融资融券", "深股通", "沪股通", "MSCI", "ST股", "百元股", "富时", "次新股")):
                        continue
                    item = (str(ic), nm, float(_num(pct, 0.0) or 0.0))
                    if str(td_v)[:10] == prev_td:
                        prev_list.append(item)
                    elif str(td_v)[:10] == trade_date:
                        today_list.append(item)
                if len(prev_list) >= 10 and len(today_list) >= 10:
                    prev_top5 = sorted(prev_list, key=lambda x: x[2], reverse=True)[:5]
                    today_top10_codes = {x[0] for x in sorted(today_list, key=lambda x: x[2], reverse=True)[:10]}
                    today_chg_map = {x[0]: x[2] for x in today_list}
                    retained = sum(1 for x in prev_top5 if x[0] in today_top10_codes)
                    next_chgs = [today_chg_map[x[0]] for x in prev_top5 if x[0] in today_chg_map]
                    retention_top10_pct = round(retained * 100.0 / len(prev_top5), 1)
                    prev_top5_avg_chg = round(statistics.mean(next_chgs), 2) if next_chgs else None
                    prev_top5_names = [x[1] for x in prev_top5]
                    if retention_top10_pct <= 20.0 and prev_top5_avg_chg is not None and prev_top5_avg_chg < 0.0:
                        rotation_chaos = True
            except Exception:
                pass

        # 2. Huddle-core strength & collapse seesaw (prior 5d liquid outperformers)
        if prev_td and len(tds) >= 6:
            try:
                k_rows = conn.execute(
                    text(
                        """
                        SELECT stock_code, trade_date, close, change_pct, amount
                          FROM sm_stock_kline
                         WHERE k_type = 1 AND adjust_type = 0
                           AND trade_date BETWEEN :s6 AND :e
                           AND close > 0
                         ORDER BY stock_code, trade_date ASC
                        """
                    ),
                    {"s6": start_6d, "e": trade_date},
                ).fetchall()
                by_code: dict[str, list[tuple[str, float, float, float]]] = defaultdict(list)
                for sc, td_v, cl, pct, amt in k_rows:
                    cs = str(sc)
                    if cs.startswith(("00", "30", "60", "68")):
                        by_code[cs].append((str(td_v)[:10], float(cl or 0), float(_num(pct, 0.0) or 0.0), float(amt or 0)))

                prior_cands: list[tuple[float, str, float, float, float, bool]] = []
                for cs, bars in by_code.items():
                    if len(bars) < 5 or bars[-1][0] != trade_date:
                        continue
                    prior_bars = bars[:-1]
                    if len(prior_bars) < 4:
                        continue
                    avg_amt = sum(b[3] for b in prior_bars) / len(prior_bars)
                    if avg_amt < 300_000_000:
                        continue
                    cum_prior = sum(b[2] for b in prior_bars[-5:])
                    if cum_prior < 8.0:
                        continue
                    ma5_now = sum(b[1] for b in bars[-5:]) / 5.0
                    today_cl, today_chg, today_amt = bars[-1][1], bars[-1][2], bars[-1][3]
                    broke = (today_cl < ma5_now) or (today_chg <= -3.0 and today_amt >= avg_amt * 1.1)
                    prior_cands.append((cum_prior, cs, today_chg, today_cl, ma5_now, broke))

                if len(prior_cands) >= 5:
                    prior_cands.sort(key=lambda x: x[0], reverse=True)
                    top10 = prior_cands[:10]
                    huddle_avg_chg = round(statistics.mean(x[2] for x in top10), 2)
                    huddle_break_ratio = round(sum(1 for x in top10 if x[5]) * 100.0 / len(top10), 1)
                    huddle_cores = [
                        {
                            "stock_code": x[1],
                            "prior_5d_pct": round(x[0], 1),
                            "today_chg_pct": round(x[2], 2),
                            "broke_ma5": x[5],
                        }
                        for x in top10[:5]
                    ]
                    broad_rebound = (up_pct >= 55.0 or med_pct >= 0.5)
                    if broad_rebound and (huddle_break_ratio >= 50.0 or huddle_avg_chg <= -2.5):
                        huddle_collapse = True
            except Exception:
                pass

    return {
        "rotation_chaos": rotation_chaos,
        "rotation_label": "电风扇轮动 · 当前无主线" if rotation_chaos else "板块轮动正常",
        "prev_top5_retention_top10_pct": retention_top10_pct,
        "prev_top5_next_avg_chg_pct": prev_top5_avg_chg,
        "prev_top5_concepts": prev_top5_names,
        "huddle_collapse": huddle_collapse,
        "huddle_label": "抱团瓦解：旧抱团只卖不买，防接飞刀" if huddle_collapse else "抱团结构正常",
        "huddle_break_ma5_ratio_pct": huddle_break_ratio,
        "huddle_top10_avg_chg_pct": huddle_avg_chg,
        "huddle_cores": huddle_cores,
    }


def compute_eastmoney_mainlines(
    engine: Engine,
    trade_date: str,
    *,
    catalyst_themes: Sequence[str] = (),
    rotation_chaos: bool = False,
) -> tuple[list[dict[str, Any]], str]:
    """Identify Top 3 Eastmoney concept mainlines and their 4 lifecycle stages.

    Returns ``([], "今日无明确主线（电风扇轮动）")`` when no concept passes hard criteria.
    """
    tds = _recent_trade_dates(engine, trade_date, limit=25)
    if not tds or trade_date not in tds:
        tds = sorted({*tds, trade_date})
    idx = tds.index(trade_date)
    start_5d = tds[max(0, idx - 4)]
    start_20d = tds[max(0, idx - 19)]

    with engine.connect() as conn:
        # 1. Resolve all BK code -> Chinese name from sm_concept_capital_flow_east
        bk_name_map: dict[str, str] = {}
        flow_map: dict[str, float] = {}
        try:
            nm_rows = conn.execute(
                text(
                    "SELECT DISTINCT index_code, index_name "
                    "FROM sm_concept_capital_flow_east "
                    "WHERE index_code IS NOT NULL AND index_name IS NOT NULL"
                )
            ).fetchall()
            for fic, fnm in nm_rows:
                ic_s = str(fic or "").strip()
                nm_s = str(fnm or "").strip()
                if ic_s and nm_s:
                    bk_name_map[ic_s] = nm_s
            f_rows = conn.execute(
                text(
                    """
                    SELECT index_code, index_name, main_net_inflow
                      FROM sm_concept_capital_flow_east
                     WHERE days_type IN (1, 3)
                     ORDER BY snapshot_at DESC
                     LIMIT 1500
                    """
                )
            ).fetchall()
            for fic, fnm, net in f_rows:
                ic_s = str(fic or "").strip()
                nm_s = str(fnm or "").strip()
                if ic_s and ic_s not in flow_map:
                    flow_map[ic_s] = float(net or 0.0)
                if nm_s and nm_s not in flow_map:
                    flow_map[nm_s] = float(net or 0.0)
        except Exception:
            pass

        # 2. Concept kline over last 20 trading days
        c_rows = conn.execute(
            text(
                """
                SELECT k.index_code, COALESCE(c.name, k.index_code) AS concept_name,
                       k.trade_date, k.change_pct, k.amount, k.close
                  FROM sm_concept_east_kline k
                  LEFT JOIN si_concept_code_east c ON c.concept_code = k.index_code
                 WHERE k.k_type = 1
                   AND k.trade_date BETWEEN :s20 AND :e
                """
            ),
            {"s20": start_20d, "e": trade_date},
        ).fetchall()

        if not c_rows:
            return [], "今日无明确主线（概念行情暂缺）"

        # Group by date & concept
        by_day: dict[str, list[tuple[str, str, float, float]]] = defaultdict(list)
        by_code: dict[str, list[tuple[str, float, float, float]]] = defaultdict(list)
        code_names: dict[str, str] = {}
        for ic, nm, td, pct, amt, cl in c_rows:
            ic_s = str(ic)
            nm_s = bk_name_map.get(ic_s) or str(nm or ic_s)
            # Filter out overly generic/administrative tags
            if any(skip in nm_s for skip in ("昨日涨停", "昨日连板", "昨日触板", "昨日打", "昨日首", "昨日二", "昨日三", "融资融券", "深股通", "沪股通", "富时罗素", "标准普尔", "MSCI", "转融券", "机构重仓", "百元股", "高价股", "低价股", "ST股", "次新股", "参股", "证金持股")):
                continue
            code_names[ic_s] = nm_s
            td_s = str(td)[:10]
            p = _num(pct, 0.0) or 0.0
            a = float(amt or 0.0)
            c_val = float(cl or 0.0)
            by_day[td_s].append((ic_s, nm_s, p, a))
            by_code[ic_s].append((td_s, p, a, c_val))

        today_list = by_day.get(trade_date) or []
        if not today_list:
            return [], "今日无明确主线（当日概念数据未更新）"

        # Compute daily top-20% persistence over recent 5 trading days
        recent_5 = [d for d in tds if d >= start_5d]
        top20_hits: dict[str, int] = defaultdict(int)
        for d in recent_5:
            dlist = sorted(by_day.get(d) or [], key=lambda x: x[2], reverse=True)
            cut = max(10, int(len(dlist) * 0.20))
            for item in dlist[:cut]:
                top20_hits[item[0]] += 1

        # Today rankings: top 15% change_pct, top 15% amount
        n_today = len(today_list)
        top15_n = max(12, int(n_today * 0.15))
        pct_ranked = sorted(today_list, key=lambda x: x[2], reverse=True)
        amt_ranked = sorted(today_list, key=lambda x: x[3], reverse=True)
        top15_pct_codes = {x[0] for x in pct_ranked[:top15_n]}
        top15_amt_codes = {x[0] for x in amt_ranked[:top15_n]}
        total_concept_amt = sum(x[3] for x in today_list) or 1.0

        # Pre-filter candidate concepts (top 35 by change_pct with positive return)
        cand_codes = [x[0] for x in pct_ranked[:35] if x[2] > 0.5]
        if not cand_codes:
            return [], "今日无明确主线（电风扇轮动）"

        # Load constituents matching BK code, full Chinese name, or suffix-trimmed name (e.g. '预制菜概念' -> '预制菜')
        lookup_keys_set: set[str] = set()
        name_to_codes: dict[str, list[str]] = defaultdict(list)
        for c in cand_codes:
            nm = code_names.get(c, c)
            aliases = {c, nm}
            for suffix in ("概念", "板块", "经济"):
                if nm.endswith(suffix) and len(nm) > len(suffix) + 1:
                    aliases.add(nm[:-len(suffix)])
            for al in aliases:
                lookup_keys_set.add(al)
                if c not in name_to_codes[al]:
                    name_to_codes[al].append(c)
        lookup_keys = sorted(lookup_keys_set)
        ph = ",".join(f":cc{i}" for i in range(len(lookup_keys)))
        const_rows = conn.execute(
            text(
                f"""
                SELECT m.concept_code, m.stock_code,
                       COALESCE(s.short_name, m.short_name, m.stock_code) AS short_name,
                       k.close, k.change_pct, k.amount,
                       COALESCE(s.main_net_inflow, 0) AS net_inflow,
                       COALESCE(s.change_5d, 0) AS chg_5d,
                       COALESCE(s.market_cap, 0) AS mcap
                  FROM si_concept_constituent_east m
                  JOIN sm_stock_kline k
                    ON k.stock_code = m.stock_code
                   AND k.trade_date = :d AND k.k_type = 1 AND k.adjust_type = 0
                  LEFT JOIN sm_stock_snapshot s ON s.stock_code = m.stock_code
                 WHERE m.concept_code IN ({ph})
                   AND k.close > 0
                """
            ),
            {"d": trade_date, **{f"cc{i}": c for i, c in enumerate(lookup_keys)}},
        ).fetchall()

        members_by_concept: dict[str, list[dict[str, Any]]] = defaultdict(list)
        seen_member: set[tuple[str, str]] = set()
        for cc, sc, sn, cl, pct, amt, net, c5, mcap in const_rows:
            sc_s = str(sc)
            if not sc_s.startswith(("00", "30", "60", "68")):
                continue
            if "ST" in str(sn or "").upper():
                continue
            p = _num(pct, 0.0) or 0.0
            row_obj = {
                "stock_code": sc_s,
                "stock_name": str(sn or sc_s),
                "close": round(float(cl or 0.0), 2),
                "change_pct": round(p, 2),
                "amount_yi": round(float(amt or 0.0) / 1e8, 2),
                "net_inflow_yi": round(float(net or 0.0) / 1e8, 2),
                "change_5d": round(float(c5 or 0.0), 2),
                "market_cap_yi": round(float(mcap or 0.0) / 1e8, 1),
                "is_limit_up": p >= (19.5 if sc_s.startswith(("30", "68")) else 9.5),
            }
            for target_code in name_to_codes.get(str(cc), [str(cc)]):
                if (target_code, sc_s) not in seen_member:
                    seen_member.add((target_code, sc_s))
                    members_by_concept[target_code].append(row_obj)

    today_map = {x[0]: x for x in today_list}
    catalyst_set = {str(t).strip() for t in catalyst_themes if str(t).strip()}
    qualified: list[dict[str, Any]] = []

    for code in cand_codes:
        _, name, chg_pct, amt = today_map[code]
        members = members_by_concept.get(code) or []
        zt_members = [m for m in members if m["is_limit_up"]]
        strong_members = [m for m in members if m["change_pct"] >= 5.0 and m["amount_yi"] >= 3.0]
        zt_cnt = len(zt_members)
        persist_5d = int(top20_hits.get(code, 0))
        net_flow = flow_map.get(code, flow_map.get(name, 0.0))
        has_catalyst = any(name in ct or ct in name for ct in catalyst_set)

        # Hard mainline criteria:
        # 1) Fund strength: top15% amount OR positive main inflow
        fund_ok = (code in top15_amt_codes) or (net_flow > 0)
        # 2) Money-making effect: top15% gain AND (>=2 limit-ups OR >=3 strong trend stocks)
        effect_ok = (code in top15_pct_codes) and (zt_cnt >= 2 or len(strong_members) >= 3)
        # 3) Persistence: >=2 days in top 20% over 5d OR fresh P0/P1 catalyst OR strong ignition (>=4 ZT)
        persist_ok = (persist_5d >= 2) or has_catalyst or (zt_cnt >= 4)

        if not (fund_ok and effect_ok and persist_ok):
            continue

        # 20d crowding & recent trend for 4-stage lifecycle
        hist = sorted(by_code.get(code) or [], key=lambda x: x[0])
        hist_amts = [h[2] for h in hist]
        max_20d_amt = max(hist_amts) if hist_amts else amt
        crowding_high = max_20d_amt > 0 and amt >= max_20d_amt * 0.95
        cum_3d_pct = sum(h[1] for h in hist[-3:]) if hist else chg_pct
        prev_2d_neg = len(hist) >= 2 and hist[-1][1] < 0 and hist[-2][1] < 0

        if prev_2d_neg or (chg_pct < 0 and net_flow < 0):
            stage = "EBB"
        elif (crowding_high and zt_cnt >= 5) or cum_3d_pct >= 12.0:
            stage = "CLIMAX"
        elif persist_5d >= 2 and cum_3d_pct >= 3.0:
            stage = "FERMENT"
        else:
            stage = "START"

        # Pick 1-2 leaders (limit-up + top amount), 1-2 trend mid-caps (large amount + positive), 1-2 low catch-ups
        leaders = sorted(zt_members or strong_members, key=lambda m: (m["change_pct"], m["amount_yi"]), reverse=True)[:2]
        leader_codes = {m["stock_code"] for m in leaders}
        mid_caps = sorted(
            [m for m in members if m["stock_code"] not in leader_codes and m["amount_yi"] >= 8.0 and m["change_pct"] >= 2.0],
            key=lambda m: m["amount_yi"],
            reverse=True,
        )[:2]
        used_codes = leader_codes | {m["stock_code"] for m in mid_caps}
        low_catchups = sorted(
            [m for m in members if m["stock_code"] not in used_codes and 1.0 <= m["change_pct"] <= 6.5 and m["change_5d"] < 12.0 and m["amount_yi"] >= 1.5],
            key=lambda m: (m["net_inflow_yi"], m["change_pct"]),
            reverse=True,
        )[:2]

        # Item 6: Mainline divergence confirmation check
        # Requires >=2d persistence + net inflow + survived divergence (not pure 1-day pop) + leader & midcap echelon
        survived_divergence = bool(
            len(hist) >= 3 and any(h[1] <= 1.2 for h in hist[-4:-1]) and cum_3d_pct > 1.5
        )
        mainline_confirmed = bool(
            persist_5d >= 2
            and net_flow > 0
            and (survived_divergence or persist_5d >= 3)
            and len(leaders) >= 1
            and len(mid_caps) >= 1
            and stage in {"START", "FERMENT"}
        )
        confirmation_status = "CONFIRMED" if mainline_confirmed else "TENTATIVE"
        confirmation_label = "主线确立" if mainline_confirmed else "试探题材"
        if rotation_chaos and not mainline_confirmed:
            continue

        amt_share = amt * 100.0 / total_concept_amt
        score = round(
            chg_pct * 8.0 + zt_cnt * 6.0 + persist_5d * 5.0 + min(15.0, amt_share * 4.0)
            + (8.0 if has_catalyst else 0.0) + (6.0 if mainline_confirmed else 0.0),
            1,
        )
        qualified.append(
            {
                "concept_code": code,
                "name": name,
                "stage": stage,
                "stage_label": MAINLINE_STAGE_LABELS[stage],
                "confirmation_status": confirmation_status,
                "confirmation_label": confirmation_label,
                "score": score,
                "change_pct": round(chg_pct, 2),
                "cum_3d_pct": round(cum_3d_pct, 2),
                "amount_yi": round(amt / 1e8, 1),
                "amount_share_pct": round(amt_share, 2),
                "net_inflow_yi": round(net_flow / 1e8, 2),
                "limit_up_count": zt_cnt,
                "strong_count": len(strong_members),
                "persistence_5d": persist_5d,
                "crowding_high": crowding_high,
                "has_catalyst": has_catalyst,
                "member_codes": [m["stock_code"] for m in members],
                "leaders": leaders,
                "mid_caps": mid_caps,
                "low_catchups": low_catchups,
            }
        )

    qualified.sort(key=lambda m: (1 if m.get("confirmation_status") == "CONFIRMED" else 0, m["score"]), reverse=True)
    top3 = qualified[:3]
    if not top3:
        return [], "电风扇轮动 · 当前无主线" if rotation_chaos else "今日无明确主线（电风扇轮动）"
    summary = "、".join(f"{m['name']}({m['stage_label']}/{m['confirmation_label']})" for m in top3)
    return top3, summary


def _load_external_gate_summary(engine: Engine) -> dict[str, Any]:
    try:
        from server.engine.solo_risk_guard import evaluate_external_market_gate
        with engine.connect() as conn:
            ext = evaluate_external_market_gate(conn)
        items = list(ext.get("items") or [])
        worst_chg = None
        worst_name = ""
        vix_spike = False
        for it in items:
            nm = str(it.get("name") or "")
            c = _num(it.get("change_pct"))
            if c is None:
                continue
            # VIX / volatility rising is bearish; dropping is bullish. Ignore FX/rates for equity drop check.
            if "VIX" in nm.upper() or "恐慌" in nm:
                if c >= 15.0:
                    vix_spike = True
                continue
            if any(skip in nm for skip in ("汇率", "美元", "人民币", "国债", "美债", "黄金", "原油")):
                continue
            if worst_chg is None or c < worst_chg:
                worst_chg = c
                worst_name = nm
        return {
            "label": str(ext.get("label") or ""),
            "tone": str(ext.get("tone") or "neutral"),
            "worst_name": worst_name,
            "worst_change_pct": _round2(worst_chg),
            "major_bearish_event": vix_spike,
            "items": items[:6],
        }
    except Exception:
        return {"label": "外盘暂缺", "tone": "neutral", "worst_name": "", "worst_change_pct": None, "major_bearish_event": False, "items": []}


def build_market_truth_snapshot(
    engine: Engine,
    trade_date: str | None = None,
    *,
    persist: bool = True,
    force: bool = False,
    catalyst_themes: Sequence[str] = (),
    auction_snapshot: Mapping[str, Any] | None = None,
    intraday_snapshot: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build (or load cached) unified MarketTruthSnapshot for ``trade_date``."""
    td = resolve_latest_trade_date(engine, trade_date)
    if not td:
        return {
            "schema": SCHEMA,
            "status": "UNAVAILABLE",
            "trade_date": "",
            "reason": "no_kline_data",
        }
    ready, block_reason = is_post_close_trade_date_ready(engine, td)
    if not ready:
        return {
            "schema": SCHEMA,
            "status": "UNAVAILABLE",
            "trade_date": td,
            "reason": block_reason,
        }

    history_doc = _kv_read(engine, TRUTH_DAILY_KEY) or {"schema": SCHEMA, "by_date": {}}
    by_date: dict[str, dict[str, Any]] = dict(history_doc.get("by_date") or {})
    if not force and auction_snapshot is None and intraday_snapshot is None and td in by_date:
        return by_date[td]

    prior_dates = [d for d in sorted(by_date) if d < td]
    previous_truth = by_date[prior_dates[-1]] if prior_dates else None
    recent_metrics = [
        by_date[d]["metrics"]
        for d in prior_dates[-20:]
        if isinstance(by_date[d].get("metrics"), Mapping)
    ]

    metrics = collect_market_metrics(engine, td)
    style_switch_facts = compute_style_switch_facts(engine, td, metrics=metrics)
    mainlines, mainline_summary = compute_eastmoney_mainlines(
        engine,
        td,
        catalyst_themes=catalyst_themes,
        rotation_chaos=bool(style_switch_facts.get("rotation_chaos")),
    )
    sentiment = classify_sentiment_cycle(metrics, previous_truth=previous_truth, mainline_count=len(mainlines))
    ext_gate = _load_external_gate_summary(engine)
    no_trade_gate = evaluate_no_trade_gate(
        sentiment=sentiment,
        metrics=metrics,
        mainlines=mainlines,
        external_gate=ext_gate,
        auction_snapshot=auction_snapshot,
        intraday_snapshot=intraday_snapshot,
    )
    action_policy = evaluate_recommend_action_policy(
        metrics,
        sentiment=sentiment,
        previous_truth=previous_truth,
        recent_metrics=recent_metrics,
        external_gate=ext_gate,
    )
    active_styles_info = evaluate_active_styles(
        metrics,
        recent_metrics=recent_metrics,
        mainlines=mainlines,
        action_policy=action_policy,
        style_switch_facts=style_switch_facts,
    )
    action_policy["active_styles"] = active_styles_info["active_styles"]
    action_policy["dormant_styles"] = active_styles_info["dormant_styles"]
    action_policy["style_reasons"] = active_styles_info["reasons"]
    action_policy["rotation_chaos"] = bool(style_switch_facts.get("rotation_chaos"))
    action_policy["huddle_collapse"] = bool(style_switch_facts.get("huddle_collapse"))
    action_policy["market_median_pct"] = _num(metrics.get("return_median_pct"), 0.0) or 0.0

    observed_at = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    core_payload = {
        "schema": SCHEMA,
        "status": "READY",
        "trade_date": td,
        "observed_at": observed_at,
        "metrics": metrics,
        "market_mood_score": action_policy["market_mood_score"],
        "sentiment": sentiment,
        "action_policy": action_policy,
        "active_styles": active_styles_info,
        "style_switch_facts": style_switch_facts,
        "mainlines": mainlines,
        "mainline_summary": mainline_summary,
        "external_gate": ext_gate,
        "no_trade_gate": no_trade_gate,
    }
    core_payload["truth_hash"] = canonical_truth_hash(
        {
            "trade_date": td,
            "sentiment": sentiment["cycle"],
            "light": no_trade_gate["light"],
            "active_styles": active_styles_info["active_styles"],
            "rotation_chaos": bool(style_switch_facts.get("rotation_chaos")),
            "huddle_collapse": bool(style_switch_facts.get("huddle_collapse")),
            "mainlines": [(m["concept_code"], m["stage"]) for m in mainlines],
        }
    )

    if persist:
        by_date[td] = core_payload
        trimmed = {k: by_date[k] for k in sorted(by_date)[-MAX_HISTORY_DAYS:]}
        _kv_write(engine, TRUTH_DAILY_KEY, {"schema": SCHEMA, "updated_at": observed_at, "by_date": trimmed})
        _kv_write(engine, TRUTH_LATEST_KEY, core_payload)

    return core_payload


def load_market_truth(engine: Engine, trade_date: str | None = None, *, auto_build: bool = True) -> dict[str, Any]:
    """Read persisted MarketTruthSnapshot (<5ms) or build on demand (blocks unclosed pre-15:00 today)."""
    current = _now_shanghai()
    today_str = current.date().isoformat()
    before_close = current.time() < datetime_time(15, 0)

    def _is_valid_closed_entry(doc: Any) -> bool:
        if not isinstance(doc, dict) or doc.get("status") != "READY":
            return False
        d = str(doc.get("trade_date") or "")[:10]
        if not d:
            return False
        if d > today_str or (d == today_str and before_close):
            return False
        return True

    req_d = str(trade_date or "").strip()[:10]
    if req_d and (req_d > today_str or (req_d == today_str and before_close)):
        req_d = ""  # Fall back to latest valid closed session instead of unclosed today

    if not req_d:
        latest = _kv_read(engine, TRUTH_LATEST_KEY)
        if _is_valid_closed_entry(latest):
            return latest
        hist = _kv_read(engine, TRUTH_DAILY_KEY) or {}
        by_date = hist.get("by_date") or {}
        for d in sorted(by_date, reverse=True):
            if _is_valid_closed_entry(by_date.get(d)):
                return by_date[d]
    else:
        hist = _kv_read(engine, TRUTH_DAILY_KEY) or {}
        hit = (hist.get("by_date") or {}).get(req_d)
        if _is_valid_closed_entry(hit):
            return hit
    if auto_build:
        return build_market_truth_snapshot(engine, trade_date=req_d or None, persist=True)
    return {"schema": SCHEMA, "status": "UNAVAILABLE", "trade_date": req_d}
