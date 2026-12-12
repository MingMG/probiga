"""Unified pool decision card: logic, price-volume match, verdict, dynamic sizing."""

from __future__ import annotations

import json
import math
from typing import Any, Mapping


_ACTIONABLE_SIGNALS = frozenset({"BUY_READY", "CONFIRM", "BUY", "STRONG_BUY"})
_HARD_BLOCK_SIGNALS = frozenset({"SELL", "SELL_ALERT", "EXIT", "REDUCE", "BLOCK", "SUSPENDED"})
_VERDICT_LABELS = {
    "TRADEABLE": "值得交易（需满足触发条件）",
    "PREPARE": "重点准备（等待量价/竞价确认）",
    "WATCH": "值得跟踪（暂不交易）",
    "IGNORE": "暂不跟踪",
}
_MATCH_LABELS = {
    "MATCHED": "逻辑与量价一致",
    "DIVERGENT": "逻辑与量价背离",
    "UNCONFIRMED": "有逻辑待量价确认",
    "NO_LOGIC_ONLY_PV": "仅量价异动、缺独立逻辑",
    "INSUFFICIENT": "证据不足",
}


def _num(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _texts(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return []
        if raw.startswith("[") or raw.startswith("{"):
            try:
                return _texts(json.loads(raw))
            except ValueError:
                pass
        return [raw]
    if isinstance(value, Mapping):
        out: list[str] = []
        for item in value.values():
            out.extend(_texts(item))
        return out
    if isinstance(value, (list, tuple, set)):
        out = []
        for item in value:
            out.extend(_texts(item))
        return out
    return [str(value).strip()]


def _dedup(items: list[str], *, limit: int = 6) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for raw in items:
        text = str(raw or "").strip()
        if text and text not in seen:
            seen.add(text)
            out.append(text)
            if len(out) >= limit:
                break
    return out


def _extract_logic(item: Mapping[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    themes = _dedup(
        _texts(item.get("primary_theme"))
        + _texts(item.get("theme_codes"))
        + _texts(item.get("industry_name"))
        + _texts(payload.get("theme_codes")),
        limit=4,
    )
    strategies = _dedup(
        _texts(item.get("strategy_keys"))
        + _texts(item.get("primary_strategy"))
        + _texts(item.get("dominant_strategy"))
        + _texts(item.get("strategy_profile")),
        limit=4,
    )
    reasons = _dedup(
        _texts(item.get("thesis"))
        + _texts(item.get("reasons"))
        + _texts(item.get("reason"))
        + _texts(item.get("pattern_summary"))
        + _texts(payload.get("reason")),
        limit=4,
    )
    event_surprise = _num(item.get("event_surprise") or payload.get("event_surprise"))
    event_priced_in = _num(item.get("event_priced_in") or payload.get("event_priced_in"))
    evidence_as_of = str(
        item.get("evidence_as_of")
        or item.get("published_at")
        or item.get("as_of_date")
        or item.get("pick_date")
        or ""
    ).strip() or "UNKNOWN"

    points: list[str] = []
    if themes:
        points.append("主线/行业：" + "、".join(themes))
    if strategies:
        points.append("命中策略：" + "、".join(strategies))
    if event_surprise is not None and event_surprise >= 0.65:
        points.append(f"存在事件催化（新颖度 {event_surprise:.2f}）")
    if event_priced_in is not None and event_priced_in >= 0.70:
        points.append(f"事件可能已被价格消化（消化度 {event_priced_in:.2f}）")
    for text in reasons:
        if text not in points and "来自已验证的规范治理批次" not in text:
            points.append(text)

    has_catalyst = bool(
        themes or strategies or (event_surprise is not None and event_surprise >= 0.55)
    )
    if has_catalyst and (len(strategies) >= 2 or (event_surprise or 0.0) >= 0.65 or (themes and strategies)):
        strength = "STRONG"
    elif has_catalyst:
        strength = "MODERATE"
    elif reasons:
        strength = "WEAK"
    else:
        strength = "NONE"

    return {
        "strength": strength,
        "catalyst_status": "AVAILABLE" if has_catalyst else "UNKNOWN",
        "evidence_as_of": evidence_as_of,
        "themes": themes,
        "strategies": strategies,
        "event_priced_in": event_priced_in,
        "summary": "；".join(_dedup(points, limit=4)) or "未见明确事件或主线逻辑（仅技术/候选记录）",
    }


def _extract_price_volume(item: Mapping[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    change_pct = _num(item.get("change_pct") if item.get("change_pct") is not None else payload.get("change_pct"))
    close_pos = _num(item.get("close_position") if item.get("close_position") is not None else payload.get("close_position"))
    amount = _num(item.get("amount") if item.get("amount") is not None else payload.get("amount"))
    adv_cny = _num(item.get("adv_cny") or item.get("avg_daily_amount_cny") or amount)
    amount_ratio = _num(
        item.get("amount_ratio_1_20")
        or item.get("amount_ratio_5_20")
        or item.get("volume_ratio")
        or payload.get("volume_ratio")
    )
    rel_strength = _num(item.get("relative_strength_20d_pct") or item.get("latest_relative_to_market_pct"))
    breadth = _num(item.get("sector_breadth_pct"))
    dist_ma20 = _num(item.get("distance_ma20_pct"))
    crowding = _num(item.get("sector_crowding"))
    main_inflow = _num(item.get("main_net_inflow") if item.get("main_net_inflow") is not None else payload.get("main_net_inflow"))
    chase_status = str(item.get("chase_risk_status") or "").strip().upper()
    main_wave = str(item.get("main_wave_signal") or "").strip().upper()

    supporting: list[str] = []
    warnings: list[str] = []

    if change_pct is not None:
        if change_pct >= 0:
            supporting.append(f"涨跌幅 {change_pct:+.2f}%")
        else:
            warnings.append(f"当日走弱 {change_pct:+.2f}%")
    if close_pos is not None:
        if close_pos >= 0.70:
            supporting.append(f"收盘强于日内振幅 {close_pos * 100:.0f}% 位置")
        elif close_pos <= 0.35:
            warnings.append(f"冲高回落，收盘仅位于振幅 {close_pos * 100:.0f}%")
    if amount_ratio is not None:
        if amount_ratio >= 1.30:
            supporting.append(f"量能放大至均值 {amount_ratio:.2f} 倍")
        elif amount_ratio < 0.75:
            warnings.append(f"缩量（均值 {amount_ratio:.2f} 倍）")
    elif amount is not None:
        supporting.append(f"成交额 {amount / 1e8:.2f} 亿")
    if main_inflow is not None:
        if main_inflow > 0:
            supporting.append(f"主力净流入 {main_inflow / 1e8:.2f} 亿")
        elif main_inflow < 0:
            warnings.append(f"主力净流出 {abs(main_inflow) / 1e8:.2f} 亿")
    if rel_strength is not None:
        if rel_strength >= 3.0:
            supporting.append(f"相对指数走强 {rel_strength:+.1f}%")
        elif rel_strength <= -3.0:
            warnings.append(f"相对指数偏弱 {rel_strength:+.1f}%")
    if breadth is not None:
        if breadth >= 60.0:
            supporting.append(f"板块宽度 {breadth:.1f}%")
        elif breadth < 40.0:
            warnings.append(f"板块宽度仅 {breadth:.1f}%，扩散不足")
    if dist_ma20 is not None and dist_ma20 >= 14.0:
        warnings.append(f"偏离 MA20 达 {dist_ma20:.1f}%，追高风险偏高")
    if crowding is not None and crowding >= 0.70:
        warnings.append(f"板块拥挤度 {crowding:.2f} 偏高")
    if chase_status and chase_status not in {"ALLOW", "PASS", "LOW", "NORMAL", "DATA_BLOCKED"}:
        warnings.append(f"追高风控状态={chase_status}")
    if main_wave in _HARD_BLOCK_SIGNALS:
        warnings.append(f"趋势模块提示={main_wave}")

    has_pv_metrics = any(
        val is not None
        for val in (change_pct, close_pos, amount_ratio, amount, rel_strength, breadth, main_inflow)
    )
    hard_extended = (
        (dist_ma20 is not None and dist_ma20 >= 14.0)
        or (crowding is not None and crowding >= 0.70)
        or (chase_status not in {"", "ALLOW", "PASS", "LOW", "NORMAL", "DATA_BLOCKED"})
    )
    weak_pv = (
        main_wave in _HARD_BLOCK_SIGNALS
        or (change_pct is not None and change_pct <= -3.0)
        or (close_pos is not None and close_pos <= 0.35)
        or (main_inflow is not None and main_inflow < 0 and (change_pct or 0.0) < 0)
    )
    if not has_pv_metrics:
        state = "INSUFFICIENT"
    elif weak_pv:
        state = "WEAK"
    elif hard_extended:
        state = "EXTENDED"
    elif len(supporting) >= 2 and not warnings:
        state = "CONFIRMED"
    elif supporting:
        state = "NEUTRAL"
    else:
        state = "WEAK"

    return {
        "state": state,
        "adv_cny": adv_cny,
        "supporting": _dedup(supporting, limit=5),
        "warnings": _dedup(warnings, limit=5),
        "summary": "；".join(_dedup(supporting + warnings, limit=4)) or "缺少量价明细字段",
    }


def _match_logic_and_pv(logic: Mapping[str, Any], pv: Mapping[str, Any]) -> dict[str, Any]:
    ls = logic["strength"]
    ps = pv["state"]
    priced_in = logic.get("event_priced_in")

    if ls in {"STRONG", "MODERATE"}:
        if ps == "WEAK" or (priced_in is not None and priced_in >= 0.70):
            status = "DIVERGENT"
            reason = "有策略/主线逻辑，但量价转弱或事件已充分消化，存在背离"
        elif ps == "EXTENDED":
            status = "DIVERGENT"
            reason = "逻辑存在但价格已明显偏离或拥挤，不宜直接追高"
        elif ps == "CONFIRMED":
            status = "MATCHED"
            reason = "逻辑支撑与量价放量承接一致"
        else:
            status = "UNCONFIRMED"
            reason = "具备逻辑基础，但量价或板块扩散尚未完全确认"
    elif ps in {"CONFIRMED", "NEUTRAL"}:
        status = "NO_LOGIC_ONLY_PV"
        reason = "仅观察到量价/资金走强，缺少独立题材或催化逻辑"
    elif ps == "INSUFFICIENT":
        status = "INSUFFICIENT"
        reason = "缺少逻辑与量价核心字段"
    else:
        status = "DIVERGENT"
        reason = "缺乏独立逻辑且量价偏弱/追高风险高"

    return {
        "status": status,
        "label": _MATCH_LABELS[status],
        "reason": reason,
    }


def _compute_dynamic_position(
    *,
    verdict: str,
    calibrated: bool,
    probability: float | None,
    payoff_ratio: float | None,
    reference_price: float | None,
    stop_loss_price: float | None,
    volatility_20d_pct: float | None,
    adv_cny: float | None,
    reference_capital_cny: float | None,
    market_risk_cap: float | None,
    cluster_size: int,
    governance_target_weight: float | None,
    trade_risk_budget: float = 0.005,
    participation_rate: float = 0.015,
) -> dict[str, Any]:
    if verdict != "TRADEABLE":
        return {
            "suggested_position_pct": 0.0,
            "model_position_pct": 0.0,
            "governance_target_pct": round((governance_target_weight or 0.0) * 100.0, 2),
            "sizing_basis": "NO_TRADE_VERDICT",
            "reason": "未达到可交易结论，建议仓位 0%",
        }

    regime_cap = 1.0 if market_risk_cap is None else max(0.0, min(1.0, market_risk_cap))
    if regime_cap <= 0.0:
        return {
            "suggested_position_pct": 0.0,
            "model_position_pct": 0.0,
            "governance_target_pct": round((governance_target_weight or 0.0) * 100.0, 2),
            "sizing_basis": "MARKET_REGIME_DEFENSIVE",
            "reason": "市场风险预算为 0%，空仓防守",
        }

    stop_distance: float | None = None
    distance_source = "UNKNOWN"
    if reference_price and stop_loss_price and reference_price > 0 and stop_loss_price < reference_price:
        stop_distance = (reference_price - stop_loss_price) / reference_price
        distance_source = "PROTECTIVE_STOP"
    elif volatility_20d_pct is not None and volatility_20d_pct > 0:
        # 20d annualized/period vol -> ~2 daily sigma stop proxy.
        daily_vol = (volatility_20d_pct / 100.0) / math.sqrt(252.0) if volatility_20d_pct > 10.0 else (volatility_20d_pct / 100.0)
        stop_distance = max(0.02, 2.0 * daily_vol)
        distance_source = "VOLATILITY_PROXY"

    if stop_distance is None or stop_distance <= 0:
        if governance_target_weight and governance_target_weight > 0:
            final_weight = governance_target_weight * regime_cap / math.sqrt(max(1, cluster_size))
            return {
                "suggested_position_pct": round(final_weight * 100.0, 2),
                "model_position_pct": round(final_weight * 100.0, 2),
                "governance_target_pct": round(governance_target_weight * 100.0, 2),
                "sizing_basis": "GOVERNANCE_TARGET_SCALED",
                "reason": "缺少止损/波动明细，按治理目标仓位并扣除相关性与市场风险预算",
            }
        return {
            "suggested_position_pct": 0.0,
            "model_position_pct": 0.0,
            "governance_target_pct": 0.0,
            "sizing_basis": "UNKNOWN_RISK_DISTANCE",
            "reason": "缺少止损价与波动率，无法计算单笔风险仓位（建议 0%）",
        }

    # 1) Stop-distance risk budget sizing (no hardcoded single-stock cap).
    risk_weight = trade_risk_budget / max(stop_distance, 0.015)

    # 2) Fractional Kelly scaling from probability & payoff ratio.
    p = probability if probability is not None else 0.55
    b = payoff_ratio if (payoff_ratio is not None and payoff_ratio > 0.2) else 1.8
    kelly_raw = p - (1.0 - p) / b
    if kelly_raw <= 0:
        return {
            "suggested_position_pct": 0.0,
            "model_position_pct": 0.0,
            "governance_target_pct": round((governance_target_weight or 0.0) * 100.0, 2),
            "sizing_basis": "NON_POSITIVE_EDGE",
            "reason": f"胜率({p:.2f})/赔率({b:.2f})期望为负，建议仓位 0%",
        }
    kelly_fraction = 0.5 if calibrated else 0.25
    kelly_weight = kelly_raw * kelly_fraction

    # Combine risk-budget weight and fractional Kelly smoothly, then scale by regime & correlation cluster.
    model_weight = min(risk_weight, kelly_weight) * regime_cap / math.sqrt(max(1, cluster_size))

    # 3) Liquidity capacity constraint (reusing ADV participation math).
    liquidity_bound: float | None = None
    if adv_cny is not None and adv_cny > 0 and reference_capital_cny is not None and reference_capital_cny > 0:
        liquidity_bound = (adv_cny * participation_rate) / reference_capital_cny
        model_weight = min(model_weight, liquidity_bound)

    final_weight = model_weight
    basis = "DYNAMIC_RISK_KELLY"
    if governance_target_weight is not None and governance_target_weight > 0 and governance_target_weight < final_weight:
        final_weight = governance_target_weight
        basis = "GOVERNANCE_PORTFOLIO_CONSTRAINED"

    final_weight = max(0.0, min(regime_cap, final_weight))
    parts = [
        f"止损距 {stop_distance * 100:.1f}%({distance_source})",
        f"{'半凯利' if calibrated else '1/4凯利(未校准先验)'}",
        f"市场风险预算 {regime_cap * 100:.0f}%",
    ]
    if cluster_size > 1:
        parts.append(f"相关性簇 {cluster_size} 只折扣")
    if liquidity_bound is not None:
        parts.append(f"流动性上限 {liquidity_bound * 100:.1f}%")
    return {
        "suggested_position_pct": round(final_weight * 100.0, 2),
        "model_position_pct": round(model_weight * 100.0, 2),
        "governance_target_pct": round((governance_target_weight or 0.0) * 100.0, 2),
        "stop_distance_pct": round(stop_distance * 100.0, 2),
        "sizing_basis": basis,
        "reason": "；".join(parts),
    }


def load_active_pool_calibrations(engine: Any = None) -> dict[str, Any]:
    """Load OOS-validated active V3 CalibrationTables for pool cards; fail soft to empty."""
    try:
        from server.db.session import get_engine
        from server.trading_v3.repository import TradingV3Repository

        repo = TradingV3Repository(engine if engine is not None else get_engine())
        return dict(repo.active_calibrations() or {})
    except Exception:
        return {}


def _resolve_calibration_bucket(
    item: Mapping[str, Any],
    payload: Mapping[str, Any],
    strategies: list[str],
    calibrations: Mapping[str, Any] | None,
) -> Any | None:
    if not calibrations:
        return None
    score = _num(
        item.get("raw_score")
        if item.get("raw_score") is not None
        else item.get("score")
        if item.get("score") is not None
        else item.get("composite_score")
        if item.get("composite_score") is not None
        else item.get("final_score")
        if item.get("final_score") is not None
        else item.get("rank_score")
        if item.get("rank_score") is not None
        else payload.get("score")
    )
    if score is None:
        return None
    for key in strategies:
        table = calibrations.get(key)
        if table is None or not hasattr(table, "bucket_for"):
            continue
        bucket = table.bucket_for(score)
        if bucket is not None:
            return bucket
    return None


def build_pool_decision_card(
    item: Mapping[str, Any],
    *,
    market_risk_cap: float | None = None,
    market_state: str | None = None,
    reference_capital_cny: float | None = None,
    assessment: Mapping[str, Any] | None = None,
    calibrations: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a unified, evidence-backed decision card for one pool stock."""
    payload = item.get("payload") if isinstance(item.get("payload"), Mapping) else {}
    target = item.get("target") if isinstance(item.get("target"), Mapping) else {}
    action_plan = item.get("action_plan") if isinstance(item.get("action_plan"), Mapping) else {}
    assessment = assessment or {}

    logic = _extract_logic(item, payload)
    pv = _extract_price_volume(item, payload)
    match = _match_logic_and_pv(logic, pv)

    sample_count = int(item.get("sample_count") or 0)
    prob = _num(item.get("probability_positive"))
    exp_ret = _num(item.get("expected_return_net_pct"))
    cal_payoff: float | None = None
    if sample_count < 20 or prob is None or exp_ret is None:
        bucket = _resolve_calibration_bucket(item, payload, logic["strategies"], calibrations)
        if bucket is not None:
            b_samples = int(getattr(bucket, "sample_count", 0) or 0)
            b_prob = _num(getattr(bucket, "probability_positive", None))
            b_ret = _num(getattr(bucket, "expected_return_net_pct", None))
            b_payoff = _num(getattr(bucket, "payoff_ratio", None))
            if b_samples > sample_count and b_prob is not None and b_ret is not None:
                sample_count = b_samples
                prob = b_prob
                exp_ret = b_ret
                if b_payoff is not None and b_payoff > 0.2:
                    cal_payoff = b_payoff
    calibrated = bool(sample_count >= 20 and prob is not None and exp_ret is not None)
    calibration_status = "CALIBRATED" if calibrated else "UNCALIBRATED_PRIOR"

    signal = str(item.get("signal_status") or item.get("action") or "").strip().upper()
    recommend = str(item.get("recommend_status") or "").strip().upper()
    gate_status = str(assessment.get("gate_status") or "").strip().upper()
    pool_levels = {str(x).lower() for x in (item.get("governance_pool_levels") or ())}
    has_target = bool(target)
    hard_blocked = (
        signal in _HARD_BLOCK_SIGNALS
        or recommend in {"BLOCK", "SUSPENDED"}
        or gate_status in {"BLOCKED", "REJECTED", "FAILED"}
        or pv["state"] == "WEAK"
    )

    if hard_blocked:
        verdict = "IGNORE"
    elif (
        (has_target or "tradable" in pool_levels or (recommend == "ALLOW" and signal in _ACTIONABLE_SIGNALS))
        and match["status"] == "MATCHED"
        and (market_risk_cap is None or market_risk_cap > 0.0)
    ):
        verdict = "TRADEABLE"
    elif (
        has_target
        or "tradable" in pool_levels
        or "confirmation" in pool_levels
        or match["status"] in {"MATCHED", "UNCONFIRMED"}
    ):
        verdict = "PREPARE" if (has_target or "confirmation" in pool_levels or match["status"] == "MATCHED") else "WATCH"
    elif match["status"] == "NO_LOGIC_ONLY_PV" and pv["state"] == "CONFIRMED":
        verdict = "WATCH"
    else:
        verdict = "IGNORE"

    ref_price = _num(
        target.get("reference_price")
        or item.get("entry_price_high")
        or item.get("close_price")
        or payload.get("close_price")
    )
    stop_price = _num(
        action_plan.get("protective_stop")
        or target.get("stop_loss_price")
        or item.get("stop_loss_price")
    )
    payoff = cal_payoff if cal_payoff is not None else _num(item.get("payoff_ratio") or target.get("planned_risk_reward_ratio"))
    if payoff is None and ref_price and stop_price and ref_price > stop_price:
        tp1 = _num(target.get("take_profit_1") or item.get("take_profit_1"))
        if tp1 and tp1 > ref_price:
            payoff = (tp1 - ref_price) / (ref_price - stop_price)

    vol_20d = _num(item.get("realized_volatility_20d_pct") or item.get("volatility_20d_pct"))
    gov_weight = _num(target.get("target_weight"))
    if gov_weight is None and target.get("target_bp") is not None:
        gov_weight = (_num(target.get("target_bp")) or 0.0) / 10_000.0
    cap_cny = _num(target.get("reference_capital_cny")) or reference_capital_cny
    cluster_size = max(1, int(item.get("correlation_cluster_size") or 1))

    sizing = _compute_dynamic_position(
        verdict=verdict,
        calibrated=calibrated,
        probability=prob,
        payoff_ratio=payoff,
        reference_price=ref_price,
        stop_loss_price=stop_price,
        volatility_20d_pct=vol_20d,
        adv_cny=pv["adv_cny"],
        reference_capital_cny=cap_cny,
        market_risk_cap=market_risk_cap,
        cluster_size=cluster_size,
        governance_target_weight=gov_weight,
    )
    if verdict == "TRADEABLE" and sizing["suggested_position_pct"] <= 0.0:
        verdict = "PREPARE"

    triggers = _dedup(
        _texts(item.get("entry_conditions_json"))
        + (
            [f"价格位于参考买点附近（参考价 {ref_price:.2f}）且量能高于基线"]
            if ref_price is not None
            else ["盘中站稳均价线/关键位且量能有效配合"]
        )
        + ["板块同步走强且无集合竞价风控阻断"],
        limit=4,
    )
    invalidations = _dedup(
        _texts(item.get("invalidation_reason"))
        + _texts(item.get("sell_rules_json"))
        + (
            [f"跌破保护止损位 {stop_price:.2f} 且无法收回"]
            if stop_price is not None
            else ["跌破当日关键低点或放量滞涨破位"]
        )
        + ["原有主线逻辑证伪或板块宽度明显回落"],
        limit=4,
    )

    return {
        "schema": "probiga.pool-decision-card.v1",
        "stock_code": str(item.get("stock_code") or "").strip().zfill(6),
        "stock_name": str(item.get("stock_name") or item.get("short_name") or ""),
        "market_state": str(market_state or "UNKNOWN"),
        "calibration_status": calibration_status,
        "logic": logic,
        "price_volume": pv,
        "logic_price_match": match,
        "verdict": verdict,
        "verdict_label": _VERDICT_LABELS[verdict],
        "worth_tracking": verdict in {"WATCH", "PREPARE", "TRADEABLE"},
        "worth_trading": verdict == "TRADEABLE",
        "suggested_position_pct": sizing["suggested_position_pct"],
        "position_sizing": sizing,
        "triggers": triggers,
        "invalidations": invalidations,
        "real_order_authority": False,
        "automatic_real_order_submission": False,
    }


def format_decision_card_markdown(card: Mapping[str, Any]) -> list[str]:
    """Render concise Chinese decision-card bullets for WeCom delivery."""
    logic = card.get("logic") or {}
    pv = card.get("price_volume") or {}
    match = card.get("logic_price_match") or {}
    sizing = card.get("position_sizing") or {}
    cal_tag = "已校准" if card.get("calibration_status") == "CALIBRATED" else "未校准先验"
    pos_pct = float(card.get("suggested_position_pct") or 0.0)
    track_text = "是" if card.get("worth_tracking") else "否"
    trade_text = "是" if card.get("worth_trading") else "否"
    triggers = "；".join(card.get("triggers") or ()) or "—"
    invalidations = "；".join(card.get("invalidations") or ()) or "—"
    return [
        f"- 逻辑：{logic.get('summary') or '—'}（证据时点={logic.get('evidence_as_of') or 'UNKNOWN'}）",
        f"- 量价：{pv.get('summary') or '—'}",
        f"- 逻辑与量价匹配：{match.get('label') or '—'}（{match.get('reason') or '—'}）",
        f"- 结论：{card.get('verdict_label') or '—'}｜值得跟踪={track_text}｜值得交易={trade_text}（{cal_tag}）",
        f"- 建议仓位：{pos_pct:.2f}%（{sizing.get('reason') or '—'}）",
        f"- 触发条件：{triggers}",
        f"- 失效条件：{invalidations}",
    ]
