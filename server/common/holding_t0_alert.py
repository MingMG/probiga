"""Intraday holding gap-up/fade, pullback ("先卖做T"), buyback, and direct news detection."""

from __future__ import annotations

from datetime import datetime, timedelta
import math
import re
from typing import Any, Iterable, Mapping, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine


def _num(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(parsed):
        return None
    return parsed


def _pos(value: Any) -> float | None:
    parsed = _num(value)
    return parsed if parsed is not None and parsed > 0 else None


def _fmt_px(value: float | None) -> str:
    if value is None:
        return "—"
    return f"{value:.3f}" if abs(value) < 5 else f"{value:.2f}"


def _fmt_amount_cny(price: float | None, shares: int) -> str:
    """Format estimated CNY trade notional (placed ahead of share count in WeCom copy)."""
    if price is None or price <= 0 or shares <= 0:
        return ""
    amt = float(price) * int(shares)
    if amt >= 10_000.0:
        return f"约 {amt / 10_000.0:.2f} 万元"
    return f"约 {amt:,.0f} 元"


def _round_lot_shares(sellable_qty: int, ratio: float = 0.5) -> int:
    qty = max(0, int(sellable_qty or 0))
    if qty <= 0 or ratio <= 0:
        return 0
    if qty >= 100:
        return min(qty, max(100, (int(qty * ratio) // 100) * 100))
    return qty


def _format_price_range(low_px: float | None, high_px: float | None) -> str:
    if low_px is None and high_px is None:
        return ""
    vals = [float(v) for v in (low_px, high_px) if v is not None and math.isfinite(float(v))]
    if not vals:
        return ""
    lo, hi = min(vals), max(vals)
    lo_s, hi_s = _fmt_px(lo), _fmt_px(hi)
    return f"{lo_s} 元" if lo_s == hi_s else f"{lo_s}–{hi_s} 元"


def resolve_intraday_vwap(
    *,
    avg_price: Any = None,
    amount: Any = None,
    volume: Any = None,
    low_price: Any = None,
    high_price: Any = None,
    price: Any = None,
) -> float | None:
    """Resolve reliable intraday VWAP while guarding against hand/share unit mismatch."""
    low = _pos(low_price)
    high = _pos(high_price)
    cur = _pos(price)
    bounds = [v for v in (low, high, cur) if v is not None]
    lo = min(bounds) * 0.95 if bounds else None
    hi = max(bounds) * 1.05 if bounds else None

    def _in_range(candidate: float | None) -> float | None:
        if candidate is None:
            return None
        if lo is not None and hi is not None:
            return candidate if lo <= candidate <= hi else None
        return candidate

    direct_avg = _in_range(_pos(avg_price))
    if direct_avg is not None:
        return round(direct_avg, 4)

    amt = _pos(amount)
    vol = _pos(volume)
    if amt is None or vol is None:
        return None
    raw = amt / vol
    matched = _in_range(raw) or _in_range(raw / 100.0)
    return round(matched, 4) if matched is not None else None


def _evaluate_pullback_point(
    *,
    cur: float,
    pre: float,
    opn: float | None,
    peak: float,
    resolved_vwap: float | None,
    flow_level: str = "",
) -> dict[str, Any]:
    """Evaluate single-snapshot T+0 pullback rules cleanly without side effects."""
    change_pct = round((cur / pre - 1.0) * 100.0, 2)
    open_gain_pct = round((opn / pre - 1.0) * 100.0, 2) if opn else None
    peak_gain_pct = round((peak / pre - 1.0) * 100.0, 2)
    drawdown_from_high_pct = round((cur / peak - 1.0) * 100.0, 2)
    below_open_pct = round((cur / opn - 1.0) * 100.0, 2) if opn else None
    below_vwap_pct = round((cur / resolved_vwap - 1.0) * 100.0, 2) if resolved_vwap else None

    has_morning_pop = (peak_gain_pct >= 1.2) or (
        open_gain_pct is not None and open_gain_pct >= 0.5
    )
    flow_out = str(flow_level or "").lower() in {"out", "strong_out"}

    broke_open_and_vwap = (
        has_morning_pop
        and drawdown_from_high_pct <= -2.2
        and (below_open_pct is not None and below_open_pct <= -0.5)
        and (below_vwap_pct is None or below_vwap_pct <= -0.5)
    )
    gap_open_dump = (
        open_gain_pct is not None
        and open_gain_pct >= 0.5
        and below_open_pct is not None
        and below_open_pct <= -1.5
        and drawdown_from_high_pct <= -1.8
    )
    surge_reversal = peak_gain_pct >= 2.0 and drawdown_from_high_pct <= -3.0

    watch_fade = (
        has_morning_pop
        and drawdown_from_high_pct <= -1.5
        and (
            (below_vwap_pct is not None and below_vwap_pct <= -0.3)
            or (below_open_pct is not None and below_open_pct <= -0.3)
            or flow_out
        )
    )

    low_open_breakdown_high = (
        open_gain_pct is not None
        and open_gain_pct < 0.5
        and change_pct <= -2.0
        and drawdown_from_high_pct <= -1.8
        and (below_open_pct is not None and below_open_pct <= -0.8)
        and (below_vwap_pct is not None and below_vwap_pct <= -0.8)
    )
    low_open_breakdown_watch = (
        open_gain_pct is not None
        and open_gain_pct < 0.5
        and change_pct <= -1.2
        and drawdown_from_high_pct <= -1.2
        and (below_open_pct is not None and below_open_pct <= -0.4)
        and (below_vwap_pct is not None and below_vwap_pct <= -0.4)
    )

    if broke_open_and_vwap or gap_open_dump or surge_reversal or low_open_breakdown_high:
        severity = "HIGH"
    elif watch_fade or low_open_breakdown_watch:
        severity = "WATCH"
    else:
        severity = "NONE"

    if open_gain_pct is not None and open_gain_pct >= 0.5:
        pattern_label = "高开低走"
    elif peak_gain_pct >= 1.5:
        pattern_label = "冲高回落"
    elif low_open_breakdown_high or low_open_breakdown_watch:
        pattern_label = "破位转弱"
    else:
        pattern_label = "冲高转弱"

    return {
        "severity": severity,
        "triggered": severity in {"HIGH", "WATCH"},
        "pattern_label": pattern_label,
        "change_pct": change_pct,
        "open_gain_pct": open_gain_pct,
        "peak_gain_pct": peak_gain_pct,
        "drawdown_from_high_pct": drawdown_from_high_pct,
        "below_open_pct": below_open_pct,
        "below_vwap_pct": below_vwap_pct,
        "has_morning_pop": has_morning_pop,
    }


def _scan_minute_timeline(
    minute_bars: Sequence[Mapping[str, Any]],
    *,
    pre_close: float | None,
    open_price: float | None,
    flow_level: str = "",
    ref_sell_price: float | None = None,
    min_buyback_spread_pct: float = 2.0,
) -> dict[str, Any]:
    """Walk intraday bars causally to find real first WATCH/HIGH times and bounce buyback."""
    result: dict[str, Any] = {
        "first_watch_time": "",
        "first_watch_price": None,
        "first_trigger_time": "",
        "first_trigger_price": None,
        "first_trigger_vwap": None,
        "first_trigger_price_range": "",
        "had_intraday_dump": False,
        "buyback_from_bars": False,
        "buyback_bar_time": "",
    }
    if not minute_bars or pre_close is None or pre_close <= 0:
        return result

    parsed_bars: list[dict[str, Any]] = []
    for raw in minute_bars:
        px = _pos(raw.get("price"))
        if px is None:
            continue
        parsed_bars.append({
            "time": str(raw.get("time") or raw.get("trade_time") or "")[-5:].strip(),
            "price": px,
            "avg_price": _pos(raw.get("avg_price")),
            "amount": _pos(raw.get("amount")),
            "volume": _pos(raw.get("volume")),
        })
    if not parsed_bars:
        return result

    opn = _pos(open_price) or parsed_bars[0]["price"]
    run_peak = opn
    run_low = parsed_bars[0]["price"]
    post_dump_low: float | None = None
    post_dump_low_idx = -1
    sum_amt = 0.0
    sum_vol = 0.0
    last_avg = None

    for idx, bar in enumerate(parsed_bars):
        px = bar["price"]
        if px > run_peak:
            run_peak = px
        if px < run_low:
            run_low = px
        if bar["avg_price"] is not None:
            last_avg = bar["avg_price"]
        if bar["amount"] is not None and bar["volume"] is not None:
            sum_amt += bar["amount"]
            sum_vol += bar["volume"]
        vwap_now = resolve_intraday_vwap(
            avg_price=last_avg,
            amount=sum_amt if sum_amt > 0 else None,
            volume=sum_vol if sum_vol > 0 else None,
            low_price=run_low,
            high_price=run_peak,
            price=px,
        )
        point = _evaluate_pullback_point(
            cur=px,
            pre=pre_close,
            opn=opn,
            peak=run_peak,
            resolved_vwap=vwap_now,
            flow_level=flow_level,
        )
        if point["triggered"] and not result["first_watch_time"]:
            result["first_watch_time"] = bar["time"]
            result["first_watch_price"] = round(px, 3)
        if point["severity"] == "HIGH" and not result["first_trigger_time"]:
            result["first_trigger_time"] = bar["time"]
            result["first_trigger_price"] = round(px, 3)
            result["first_trigger_vwap"] = round(vwap_now, 3) if vwap_now is not None else None
            lo_ref = min(v for v in (px, vwap_now or px, opn) if v is not None)
            hi_ref = max(v for v in (px, vwap_now or px, opn) if v is not None)
            result["first_trigger_price_range"] = _format_price_range(lo_ref, hi_ref)
        if (point["has_morning_pop"] and point["drawdown_from_high_pct"] <= -2.2) or point["severity"] == "HIGH":
            result["had_intraday_dump"] = True
        if result["had_intraday_dump"]:
            if post_dump_low is None or px < post_dump_low:
                post_dump_low = px
                post_dump_low_idx = idx

    # Detect genuine post-dump stabilization + VWAP reclaim with minimum T+0 spread.
    # Requiring post_dump_low (after the sell dump) and >= min_buyback_spread_pct below
    # the sell anchor prevents early false buybacks (e.g., 2026-12-07 09:46/11:07 300115).
    anchor_sell_px = _pos(ref_sell_price) or _pos(result["first_trigger_price"]) or _pos(result["first_watch_price"])
    if (
        result["had_intraday_dump"]
        and post_dump_low is not None
        and anchor_sell_px is not None
        and len(parsed_bars) >= 5
        and post_dump_low_idx <= len(parsed_bars) - 3
    ):
        tail = parsed_bars[-2:]
        latest = parsed_bars[-1]
        latest_vwap = resolve_intraday_vwap(
            avg_price=last_avg,
            amount=sum_amt if sum_amt > 0 else None,
            volume=sum_vol if sum_vol > 0 else None,
            low_price=run_low,
            high_price=run_peak,
            price=latest["price"],
        )
        held_above_low = all(b["price"] >= post_dump_low * 1.003 for b in tail)
        bounced = latest["price"] >= post_dump_low * 1.010
        reclaimed_vwap = latest_vwap is not None and latest["price"] >= latest_vwap * 0.998
        spread_ok = latest["price"] <= anchor_sell_px * (1.0 - max(0.0, float(min_buyback_spread_pct)) / 100.0)
        if held_above_low and bounced and reclaimed_vwap and spread_ok:
            result["buyback_from_bars"] = True
            result["buyback_bar_time"] = latest["time"]

    return result


def evaluate_intraday_t0_pullback(
    *,
    stock_code: str,
    short_name: str = "",
    price: Any,
    open_price: Any = None,
    high_price: Any = None,
    low_price: Any = None,
    pre_close: Any = None,
    vwap: Any = None,
    amount: Any = None,
    volume: Any = None,
    shares: int = 0,
    sellable_shares: int | None = None,
    t1_blocked: bool = False,
    flow_level: str = "",
    cost_price: Any = None,
    trade_date: str = "",
    as_of: str = "",
    peak_time: str = "",
    minute_bars: Sequence[Mapping[str, Any]] | None = None,
    today_sell_shares: int = 0,
    today_avg_sell_price: Any = None,
    news_hits: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Detect intraday gap-up fade, causal first trigger time, buyback readiness, and direct news."""
    code = str(stock_code or "").strip().zfill(6)
    name = str(short_name or code).strip() or code
    qty = max(0, int(shares or 0))
    sellable_qty = max(0, int(qty if sellable_shares is None else sellable_shares))
    sold_today = max(0, int(today_sell_shares or 0))
    avg_sold_px = _pos(today_avg_sell_price)
    can_sell_t0 = (not bool(t1_blocked)) and sellable_qty > 0
    cur = _pos(price)
    pre = _pos(pre_close)
    opn = _pos(open_price)
    high = _pos(high_price)
    low = _pos(low_price)
    cost = _pos(cost_price)
    news_list = [dict(x) for x in (news_hits or []) if isinstance(x, Mapping)]
    resolved_vwap = resolve_intraday_vwap(
        avg_price=vwap,
        amount=amount,
        volume=volume,
        low_price=low,
        high_price=high,
        price=cur,
    )

    if qty <= 0 or cur is None or pre is None or (opn is None and high is None):
        return {
            "stock_code": code,
            "short_name": name,
            "triggered": False,
            "severity": "NONE",
            "status": "UNAVAILABLE",
            "action_side": "NEWS" if news_list else "HOLD",
            "can_sell_t0": can_sell_t0,
            "t1_blocked": bool(t1_blocked),
            "pattern_label": "",
            "advice": "",
            "advice_short": "",
            "action_badge": "",
            "reason": "",
            "suggested_ratio": 0.0,
            "suggested_shares": 0,
            "sellable_shares": sellable_qty,
            "sell_price_low": None,
            "sell_price_high": None,
            "sell_price_range": "",
            "buyback_note": "",
            "buyback_triggered": False,
            "buyback_time": "",
            "buyback_shares": 0,
            "buyback_price_low": None,
            "buyback_price_high": None,
            "buyback_price_range": "",
            "buyback_reason": "",
            "first_watch_time": "",
            "first_watch_price": None,
            "first_trigger_time": "",
            "first_trigger_price": None,
            "first_trigger_price_range": "",
            "signal_time_label": "",
            "news_hits": news_list[:4],
            "trade_date": str(trade_date or "")[:10],
            "as_of": str(as_of or ""),
            "peak_time": str(peak_time or ""),
            "metrics": {},
        }

    peak_candidates = [v for v in (high, opn, cur) if v is not None]
    peak = max(peak_candidates)
    point = _evaluate_pullback_point(
        cur=cur,
        pre=pre,
        opn=opn,
        peak=peak,
        resolved_vwap=resolved_vwap,
        flow_level=flow_level,
    )
    timeline = _scan_minute_timeline(
        minute_bars or (),
        pre_close=pre,
        open_price=opn,
        flow_level=flow_level,
        ref_sell_price=avg_sold_px,
    )

    severity = str(point["severity"])
    triggered = bool(point["triggered"])
    pattern_label = str(point["pattern_label"])
    change_pct = float(point["change_pct"])
    open_gain_pct = point["open_gain_pct"]
    peak_gain_pct = float(point["peak_gain_pct"])
    drawdown_from_high_pct = float(point["drawdown_from_high_pct"])
    below_open_pct = point["below_open_pct"]
    below_vwap_pct = point["below_vwap_pct"]

    suggested_ratio = 0.5 if severity == "HIGH" else (0.3 if severity == "WATCH" else 0.0)
    if triggered and can_sell_t0 and suggested_ratio > 0:
        if sellable_qty >= 100:
            suggested_shares = min(
                sellable_qty,
                max(100, (int(sellable_qty * suggested_ratio) // 100) * 100),
            )
        else:
            suggested_shares = sellable_qty
    else:
        suggested_shares = 0

    reclaim_ref = round(resolved_vwap or opn or cur, 3)
    support_ref = round(min(cur, resolved_vwap or cur) * 0.975, 3)
    sell_low = round(min(cur, reclaim_ref), 3)
    sell_high = round(max(cur, reclaim_ref), 3)
    sell_price_range = _format_price_range(sell_low, sell_high) if triggered else ""

    buyback_shares = sold_today if sold_today > 0 else suggested_shares
    bb_low = support_ref
    bb_high = round(min(cur, reclaim_ref), 3)
    if bb_low > bb_high:
        bb_low, bb_high = bb_high, bb_low
    buyback_price_range = _format_price_range(bb_low, bb_high) if (triggered or sold_today > 0 or timeline["buyback_from_bars"]) else ""

    # Live buyback trigger requires actual bounce off intraday low + >=2.0% spread below sell price.
    sold_bounce_ready = bool(
        sold_today > 0
        and low is not None
        and cur >= low * 1.005
        and (avg_sold_px is None or cur <= avg_sold_px * 0.980)
        and (resolved_vwap is None or cur >= resolved_vwap * 0.996)
    )
    buyback_triggered = bool(sold_bounce_ready or timeline["buyback_from_bars"])
    as_of_hhmm = str(as_of or "").strip()[-5:] if len(str(as_of or "").strip()) >= 5 else ""
    buyback_time = timeline["buyback_bar_time"] or (as_of_hhmm if buyback_triggered else "")
    buyback_reason = ""
    if buyback_triggered:
        if sold_today > 0 and avg_sold_px is not None:
            spread_pct = round((cur / avg_sold_px - 1.0) * 100.0, 2)
            buyback_reason = (
                f"今日已先卖 {sold_today} 股（均价 {_fmt_px(avg_sold_px)}），"
                f"现价 {_fmt_px(cur)} 较卖出均价低 {abs(spread_pct):.2f}% 且从日内低点 {_fmt_px(low)} 企稳回升，"
                f"可在 {buyback_price_range} 分批接回 {buyback_shares} 股做T摊薄成本。"
            )
        else:
            buyback_reason = (
                f"早盘冲高回落后在 {_fmt_px(low)} 附近企稳，现已回升重回分时均价 "
                f"{_fmt_px(resolved_vwap or reclaim_ref)} 一带，满足分批低吸接回参考条件。"
            )

    metrics = {
        "price": round(cur, 4),
        "pre_close": round(pre, 4),
        "open_price": round(opn, 4) if opn is not None else None,
        "high_price": round(peak, 4),
        "low_price": round(low, 4) if low is not None else None,
        "vwap": round(resolved_vwap, 4) if resolved_vwap is not None else None,
        "change_pct": change_pct,
        "open_gain_pct": open_gain_pct,
        "peak_gain_pct": peak_gain_pct,
        "drawdown_from_high_pct": drawdown_from_high_pct,
        "below_open_pct": below_open_pct,
        "below_vwap_pct": below_vwap_pct,
    }

    first_trig = timeline["first_trigger_time"] or timeline["first_watch_time"]
    if buyback_triggered and (not triggered or sold_today > 0):
        action_side = "BUY"
    elif triggered:
        action_side = "SELL"
    elif news_list:
        action_side = "NEWS"
    else:
        action_side = "HOLD"

    if triggered:
        if first_trig and as_of_hhmm and first_trig != as_of_hhmm:
            signal_time_label = f"首触 {first_trig} · 最新 {as_of_hhmm}"
        else:
            signal_time_label = first_trig or str(as_of or "")[-8:].strip()
    elif buyback_triggered:
        signal_time_label = f"企稳 {buyback_time}" if buyback_time else str(as_of or "")[-8:].strip()
    else:
        signal_time_label = str(as_of or "")[-8:].strip()

    if not triggered:
        return {
            "stock_code": code,
            "short_name": name,
            "triggered": False,
            "severity": "NONE",
            "status": "BUYBACK" if buyback_triggered else "OK",
            "action_side": action_side,
            "can_sell_t0": can_sell_t0,
            "t1_blocked": bool(t1_blocked),
            "pattern_label": "企稳接回" if buyback_triggered else "",
            "advice": "低吸接回" if buyback_triggered else "",
            "advice_short": "低吸接回" if buyback_triggered else "",
            "action_badge": "低吸接回 · 企稳做T" if buyback_triggered else "",
            "reason": buyback_reason,
            "suggested_ratio": 0.0,
            "suggested_shares": 0,
            "sellable_shares": sellable_qty,
            "sell_price_low": None,
            "sell_price_high": None,
            "sell_price_range": "",
            "buyback_note": buyback_reason,
            "buyback_triggered": buyback_triggered,
            "buyback_time": buyback_time,
            "buyback_shares": buyback_shares if buyback_triggered else 0,
            "buyback_price_low": bb_low if buyback_triggered else None,
            "buyback_price_high": bb_high if buyback_triggered else None,
            "buyback_price_range": buyback_price_range if buyback_triggered else "",
            "buyback_reason": buyback_reason,
            "first_watch_time": timeline["first_watch_time"],
            "first_watch_price": timeline["first_watch_price"],
            "first_trigger_time": timeline["first_trigger_time"],
            "first_trigger_price": timeline["first_trigger_price"],
            "first_trigger_price_range": timeline["first_trigger_price_range"],
            "signal_time_label": signal_time_label,
            "news_hits": news_list[:4],
            "trade_date": str(trade_date or "")[:10],
            "as_of": str(as_of or ""),
            "peak_time": str(peak_time or ""),
            "metrics": metrics,
        }

    open_desc = (
        f"高开 {open_gain_pct:+.2f}%（{opn:.3f}）"
        if open_gain_pct is not None and open_gain_pct >= 0.5
        else f"开盘 {opn:.3f}"
        if opn is not None
        else "早盘"
    )
    open_break_desc = f"开盘价 {opn:.3f}" if opn is not None and (below_open_pct or 0) <= -0.3 else ""
    vwap_desc = (
        f" 与分时均价 {resolved_vwap:.3f}" if open_break_desc and resolved_vwap is not None and (below_vwap_pct or 0) <= -0.3
        else f"分时均价 {resolved_vwap:.3f}" if resolved_vwap is not None and (below_vwap_pct or 0) <= -0.3
        else ""
    )
    break_desc = f"已跌破{open_break_desc or '早盘支撑'}{vwap_desc}"
    cost_desc = f"，当前浮盈 {((cur / cost) - 1.0) * 100.0:+.2f}%" if cost else ""

    if not can_sell_t0:
        advice = "今日买入T+1受限"
        advice_short = "T+1锁定"
        action_badge = f"T+1受限 · {pattern_label}"
        buyback_note = "今日新买份额受 T+1 限制不可当日卖出，关注下一交易日开盘能否承接，不盲目加仓摊薄。"
        action_desc = "今日买入受 T+1 限制暂不可卖，待下一交易日开盘若继续走弱优先减仓。"
    elif severity == "HIGH":
        advice = "先卖做T"
        advice_short = "先卖做T"
        action_badge = f"先卖做T · {pattern_label}"
        pct_label = int(round((suggested_shares / sellable_qty) * 100)) if sellable_qty else 50
        buyback_note = (
            f"先卖 {suggested_shares} 股（约可卖 {pct_label}%）；"
            f"等急跌企稳（参考 {support_ref} 附近）或放量重回 {reclaim_ref} 上方再分批接回做T，若不企稳则顺势降仓防越套越深。"
        )
        action_desc = f"建议先卖 {suggested_shares} 股做T锁住回撤，防继续下杀越套越深。"
    else:
        advice = "准备先卖做T"
        advice_short = "预警做T"
        action_badge = f"预警做T · {pattern_label}"
        buyback_note = f"当前已现走弱苗头，紧盯分时均价/开盘支撑 {reclaim_ref}，若反抽无力可先减 {suggested_shares} 股做T。"
        action_desc = f"反抽无力时可先减 {suggested_shares} 股做T。"

    peak_time_note = f"（{peak_time}）" if peak_time else ""
    trig_note = (
        f"首次触发约在 {first_trig}（{timeline['first_trigger_price_range'] or _fmt_px(timeline['first_trigger_price'])}），"
        if first_trig and timeline["first_trigger_price"] is not None
        else ""
    )
    reason = (
        f"{open_desc}后盘中最高冲至 {peak:.3f}（{peak_gain_pct:+.2f}%）{peak_time_note}，"
        f"{trig_note}"
        f"现回落 {drawdown_from_high_pct:.2f}% 至 {cur:.3f}（{change_pct:+.2f}%），"
        f"{break_desc}{cost_desc}。{action_desc}"
    )

    return {
        "stock_code": code,
        "short_name": name,
        "triggered": True,
        "severity": severity,
        "status": "TRIGGERED" if severity == "HIGH" else "WATCH",
        "action_side": action_side,
        "can_sell_t0": can_sell_t0,
        "t1_blocked": bool(t1_blocked),
        "pattern_label": pattern_label,
        "advice": advice,
        "advice_short": advice_short,
        "action_badge": action_badge,
        "reason": reason,
        "suggested_ratio": suggested_ratio,
        "suggested_shares": suggested_shares,
        "sellable_shares": sellable_qty,
        "sell_price_low": sell_low,
        "sell_price_high": sell_high,
        "sell_price_range": sell_price_range,
        "buyback_note": buyback_note,
        "buyback_triggered": buyback_triggered,
        "buyback_time": buyback_time,
        "buyback_shares": buyback_shares,
        "buyback_price_low": bb_low,
        "buyback_price_high": bb_high,
        "buyback_price_range": buyback_price_range,
        "buyback_reason": buyback_reason,
        "first_watch_time": timeline["first_watch_time"],
        "first_watch_price": timeline["first_watch_price"],
        "first_trigger_time": timeline["first_trigger_time"],
        "first_trigger_price": timeline["first_trigger_price"],
        "first_trigger_price_range": timeline["first_trigger_price_range"],
        "signal_time_label": signal_time_label,
        "news_hits": news_list[:4],
        "trade_date": str(trade_date or "")[:10],
        "as_of": str(as_of or ""),
        "peak_time": str(peak_time or ""),
        "metrics": metrics,
    }


def load_holding_intraday_bars(
    main_engine: Engine,
    kline_engine: Engine | None = None,
    *,
    codes: Iterable[str],
    trade_date: str,
) -> dict[str, dict[str, Any]]:
    """Load session OHLC/VWAP plus chronological minute bars for holding codes."""
    clean = sorted({str(c or "").strip().zfill(6) for c in codes if str(c or "").strip()})
    day_str = str(trade_date or "")[:10]
    if not clean or not day_str:
        return {}
    try:
        day_dt = datetime.fromisoformat(day_str)
    except ValueError:
        return {}
    day_start = day_dt.replace(hour=0, minute=0, second=0, microsecond=0)
    day_end = day_start + timedelta(days=1)

    binds = ", ".join(f":c{i}" for i in range(len(clean)))
    base_params: dict[str, Any] = {f"c{i}": code for i, code in enumerate(clean)}
    out: dict[str, dict[str, Any]] = {}

    minute_params = {**base_params, "t0": day_start, "t1": day_end}
    for eng in (main_engine, kline_engine):
        if eng is None:
            continue
        try:
            with eng.connect() as conn:
                rows = conn.execute(
                    text(
                        f"""
                        SELECT /*+ MAX_EXECUTION_TIME(2500) */
                               stock_code, trade_time, price, avg_price, volume, amount
                        FROM sm_stock_minute
                        WHERE stock_code IN ({binds})
                          AND trade_time >= :t0 AND trade_time < :t1
                        ORDER BY stock_code, trade_time ASC
                        """
                    ),
                    minute_params,
                ).mappings().all()
        except Exception:
            rows = []
        if not rows:
            continue
        grouped: dict[str, list[Mapping[str, Any]]] = {}
        for row in rows:
            c = str(row.get("stock_code") or "").strip().zfill(6)
            grouped.setdefault(c, []).append(row)
        for c, bars in grouped.items():
            prices: list[tuple[float, str]] = []
            compact_bars: list[dict[str, Any]] = []
            sum_amt = 0.0
            sum_vol = 0.0
            latest_avg = None
            for b in bars:
                p = _pos(b.get("price"))
                t = str(b.get("trade_time") or "")[11:16]
                avg = _pos(b.get("avg_price"))
                a = _pos(b.get("amount"))
                v = _pos(b.get("volume"))
                if p is not None:
                    prices.append((p, t))
                    compact_bars.append({
                        "time": t,
                        "price": p,
                        "avg_price": avg,
                        "volume": v,
                        "amount": a,
                    })
                if avg is not None:
                    latest_avg = avg
                if a is not None and v is not None:
                    sum_amt += a
                    sum_vol += v
            if not prices:
                continue
            peak_p, peak_t = max(prices, key=lambda x: x[0])
            low_p = min(p for p, _ in prices)
            out[c] = {
                "open": prices[0][0],
                "high": peak_p,
                "low": low_p,
                "close": prices[-1][0],
                "vwap": latest_avg,
                "amount": sum_amt if sum_amt > 0 else None,
                "volume": sum_vol if sum_vol > 0 else None,
                "peak_time": peak_t,
                "latest_time": f"{day_str} {prices[-1][1]}".strip(),
                "source": "sm_stock_minute",
                "bars": compact_bars,
            }
        if len(out) == len(clean):
            break

    kline_eng = kline_engine or main_engine
    for tbl, code_col, extra_where in (
        ("sm_stock_kline", "stock_code", "k_type = 1"),
        ("sm_etf_kline", "etf_code", "k_type = 1 AND adjust_type = 0"),
    ):
        missing = [
            c for c in clean
            if c not in out or out[c].get("pre_close") is None
        ]
        if not missing:
            break
        m_binds = ", ".join(f":m{i}" for i in range(len(missing)))
        m_params = {**{f"m{i}": code for i, code in enumerate(missing)}, "td": day_str}
        for eng in (kline_eng, main_engine):
            if eng is None:
                continue
            try:
                with eng.connect() as conn:
                    rows = conn.execute(
                        text(
                            f"""
                            SELECT /*+ MAX_EXECUTION_TIME(2500) */
                                   {code_col} AS stock_code, short_name, open, high, low,
                                   close, pre_close, volume, amount, trade_date
                            FROM {tbl}
                            WHERE {extra_where}
                              AND {code_col} IN ({m_binds})
                              AND trade_date = :td
                            LIMIT 100
                            """
                        ),
                        m_params,
                    ).mappings().all()
            except Exception:
                rows = []
            if not rows:
                continue
            for row in rows:
                c = str(row.get("stock_code") or "").strip().zfill(6)
                existing = out.setdefault(c, {})
                for fld in ("open", "high", "low", "close", "pre_close", "volume", "amount"):
                    if existing.get(fld) is None and row.get(fld) is not None:
                        existing[fld] = _pos(row.get(fld))
                if not existing.get("short_name") and row.get("short_name"):
                    existing["short_name"] = str(row.get("short_name") or "").strip()
                if not existing.get("source"):
                    existing["source"] = tbl
                if not existing.get("latest_time") and row.get("trade_date"):
                    existing["latest_time"] = str(row.get("trade_date"))[:10]
            break
    return out


_NOTICE_RISK_TERMS = (
    "减持", "问询函", "监管函", "立案", "处罚", "警示函", "亏损", "下修",
    "预亏", "停牌", "退市", "违约", "诉讼", "冻结", "质押违约", "业绩下滑",
)
_NOTICE_CATALYST_TERMS = (
    "中标", "获批", "签约", "订单", "增持", "回购", "预增", "扭亏",
    "分红", "合作", "专利", "复牌",
)


def load_holding_live_news(
    main_engine: Engine,
    holdings: Iterable[Mapping[str, Any]],
    *,
    trade_date: str = "",
) -> dict[str, list[dict[str, Any]]]:
    """Load bounded recent direct-stock flash news and notices matched to holdings."""
    clean_holdings = [
        {
            "stock_code": str(h.get("stock_code") or "").strip().zfill(6),
            "short_name": str(h.get("display_name") or h.get("short_name") or "").strip(),
        }
        for h in holdings
        if str(h.get("stock_code") or "").strip()
    ]
    if not clean_holdings:
        return {}

    from server.common.tech_risk import (
        _match_news_black_swan,
        _match_news_opportunity,
        _news_stock_refs,
        _parse_jsonish,
        _row_text,
    )

    def _matches_holding_directly(text_all: str, h: Mapping[str, Any], refs: Sequence[Mapping[str, Any]]) -> bool:
        h_code = str(h.get("stock_code") or "").strip().zfill(6)
        h_name = str(h.get("short_name") or "").strip()
        for ref in refs:
            r_code = str(ref.get("code") or "").strip().zfill(6) if ref.get("code") else ""
            r_name = str(ref.get("name") or "").strip()
            if h_code and r_code and r_code == h_code:
                return True
            if h_name and r_name and (r_name == h_name or r_name in h_name):
                return True
        return bool((h_code and h_code in text_all) or (h_name and h_name in text_all))

    day_str = str(trade_date or "")[:10]
    by_code: dict[str, list[dict[str, Any]]] = {}
    seen_titles: set[tuple[str, str]] = set()

    def _add_hit(code: str, item: dict[str, Any]) -> None:
        title = re.sub(r"\s+", " ", str(item.get("title") or "").strip())[:140]
        if not title:
            return
        dedupe_key = (code, title)
        if dedupe_key in seen_titles:
            return
        seen_titles.add(dedupe_key)
        item["title"] = title
        by_code.setdefault(code, []).append(item)

    flash_rows: list[Mapping[str, Any]] = []
    try:
        with main_engine.connect() as conn:
            if day_str:
                try:
                    d_end = (datetime.fromisoformat(day_str) + timedelta(days=1)).isoformat()
                    d_start = (datetime.fromisoformat(day_str) - timedelta(days=1)).isoformat()
                except ValueError:
                    d_start = d_end = ""
                if d_start and d_end:
                    flash_rows = conn.execute(
                        text(
                            "SELECT /*+ MAX_EXECUTION_TIME(1500) */ "
                            "source, title, content, publish_time, subjects, stocks "
                            "FROM st_news_flash "
                            "WHERE publish_time >= :t0 AND publish_time < :t1 "
                            "ORDER BY publish_time DESC LIMIT 120"
                        ),
                        {"t0": d_start, "t1": d_end},
                    ).mappings().all()
            if not flash_rows:
                flash_rows = conn.execute(
                    text(
                        "SELECT /*+ MAX_EXECUTION_TIME(1500) */ "
                        "source, title, content, publish_time, subjects, stocks "
                        "FROM st_news_flash ORDER BY publish_time DESC LIMIT 120"
                    )
                ).mappings().all()
    except Exception:
        flash_rows = []

    for row in flash_rows:
        item = {
            **dict(row),
            "subjects": _parse_jsonish(row.get("subjects")),
            "stocks": _parse_jsonish(row.get("stocks")),
        }
        full_text = _row_text(item)
        if not full_text.strip():
            continue
        refs = _news_stock_refs(item)
        risk_hits = _match_news_black_swan(item)
        opp_hits = _match_news_opportunity(item)
        if risk_hits:
            direction = "RISK"
            labels = list(dict.fromkeys(lbl for h in risk_hits for lbl in (h.get("labels") or [])))[:3]
        elif opp_hits:
            direction = "CATALYST"
            labels = list(dict.fromkeys(lbl for h in opp_hits for lbl in (h.get("labels") or [])))[:3]
        elif any(term in full_text for term in _NOTICE_RISK_TERMS):
            direction = "RISK"
            labels = ["持仓快讯偏空"]
        elif any(term in full_text for term in _NOTICE_CATALYST_TERMS):
            direction = "CATALYST"
            labels = ["持仓快讯催化"]
        else:
            direction = "INFO"
            labels = ["直连快讯"]

        for h in clean_holdings:
            if _matches_holding_directly(full_text, h, refs):
                _add_hit(
                    h["stock_code"],
                    {
                        "stock_code": h["stock_code"],
                        "title": str(item.get("title") or item.get("content") or ""),
                        "publish_time": str(item.get("publish_time") or "")[:16].replace("T", " "),
                        "source": str(item.get("source") or "快讯"),
                        "direction": direction,
                        "labels": labels,
                        "kind": "news",
                    },
                )

    codes = [h["stock_code"] for h in clean_holdings]
    binds = ", ".join(f":nc{i}" for i in range(len(codes)))
    notice_params: dict[str, Any] = {f"nc{i}": code for i, code in enumerate(codes)}
    notice_rows: list[Mapping[str, Any]] = []
    try:
        cutoff_day = (datetime.fromisoformat(day_str) - timedelta(days=3)).date().isoformat() if day_str else ""
    except ValueError:
        cutoff_day = ""
    try:
        with main_engine.connect() as conn:
            where_dt = "AND notice_date >= :nd" if cutoff_day else ""
            if cutoff_day:
                notice_params["nd"] = cutoff_day
            notice_rows = conn.execute(
                text(
                    f"""
                    SELECT /*+ MAX_EXECUTION_TIME(1500) */
                           stock_code, title, column_name, notice_date, display_time, detail_url
                    FROM si_notice_eastmoney
                    WHERE stock_code IN ({binds}) {where_dt}
                    ORDER BY notice_date DESC, display_time DESC
                    LIMIT 60
                    """
                ),
                notice_params,
            ).mappings().all()
    except Exception:
        notice_rows = []

    for row in notice_rows:
        c = str(row.get("stock_code") or "").strip().zfill(6)
        title = str(row.get("title") or "").strip()
        if not c or not title:
            continue
        col_name = str(row.get("column_name") or "").strip()
        text_all = f"{title} {col_name}"
        if any(term in text_all for term in _NOTICE_RISK_TERMS):
            direction, labels = "RISK", ["公告风险"]
        elif any(term in text_all for term in _NOTICE_CATALYST_TERMS):
            direction, labels = "CATALYST", ["公告催化"]
        else:
            direction, labels = "INFO", [col_name or "公司公告"]
        _add_hit(
            c,
            {
                "stock_code": c,
                "title": title,
                "publish_time": str(row.get("display_time") or row.get("notice_date") or "")[:16],
                "source": "东财公告",
                "direction": direction,
                "labels": labels,
                "kind": "notice",
                "detail_url": str(row.get("detail_url") or ""),
            },
        )

    return {c: items[:4] for c, items in by_code.items()}


def format_holding_t0_wecom_markdown(
    alerts: Iterable[Mapping[str, Any]],
    *,
    trade_date: str,
    as_of: str,
) -> str:
    """Format triggered holding sell/buyback/news warnings with price/amount first, shares after."""
    items = list(alerts)
    as_of_text = str(as_of or "").strip()
    stamp = as_of_text if (not trade_date or as_of_text.startswith(trade_date)) else f"{trade_date} {as_of_text}".strip()
    lines = [
        f"## 持仓盘中做T与消息联动提醒（{stamp}）",
        "",
        "> 仅做T风控与挂单参考，不自动下单。价格与预估金额在前，股数在后；若东财条件单已成交请忽略。",
        "",
    ]
    for item in items:
        m = dict(item.get("metrics") or {})
        name = item.get("short_name") or item.get("stock_code")
        code = item.get("stock_code") or ""
        side = str(item.get("action_side") or "").upper()
        pattern = item.get("pattern_label") or ("企稳接回" if item.get("buyback_triggered") else "盘中异动")
        badge = item.get("advice") or ("低吸接回" if side == "BUY" else "先卖做T" if side == "SELL" else "消息异动")
        cur_px = _pos(m.get("price"))
        chg_pct = float(m.get("change_pct") or 0.0)
        trig_time = item.get("signal_time_label") or item.get("first_trigger_time") or stamp
        news_part = ""
        hits = item.get("news_hits") or []
        if hits:
            top = hits[0]
            news_part = f"｜消息[{top.get('direction')}] {top.get('title')}"

        if side == "BUY" or (item.get("buyback_triggered") and not item.get("triggered")):
            bb_shares = int(item.get("buyback_shares") or item.get("suggested_shares") or 0)
            px_range = item.get("buyback_price_range") or "均价企稳区"
            amt_txt = _fmt_amount_cny(cur_px, bb_shares)
            amt_part = f"预计买入{amt_txt}（建议接回 {bb_shares} 股）" if amt_txt else f"建议接回 {bb_shares} 股"
            reason_txt = item.get("buyback_reason") or item.get("buyback_note") or ""
            lines.append(
                f"- **{name}（{code}）· {badge}（{pattern}）**：挂单价区 {px_range}｜{amt_part}，"
                f"现价 {_fmt_px(cur_px)}（{chg_pct:+.2f}%），时间 {trig_time}。{reason_txt}{news_part}"
            )
        else:
            sell_shares = int(item.get("suggested_shares") or 0)
            px_range = item.get("sell_price_range") or _fmt_px(cur_px)
            amt_txt = _fmt_amount_cny(cur_px, sell_shares)
            if sell_shares > 0:
                amt_part = f"预计卖出{amt_txt}（先卖 {sell_shares} 股）" if amt_txt else f"先卖 {sell_shares} 股"
            else:
                amt_part = "提示控仓（暂不可卖）"
            buyback_cap = f"｜接回红线 ≤ {_fmt_px(cur_px * 0.98)} 元（差价 ≥ 2.0%）" if cur_px and sell_shares > 0 else ""
            reason_txt = item.get("reason") or item.get("buyback_note") or ""
            lines.append(
                f"- **{name}（{code}）· {badge}（{pattern}）**：挂单价区 {px_range}｜{amt_part}，"
                f"现价 {_fmt_px(cur_px)}（{chg_pct:+.2f}%），时间 {trig_time}{buyback_cap}。{reason_txt}{news_part}"
            )
    return "\n".join(lines)


def build_holding_premarket_t0_plan(
    main_engine: Engine,
    kline_engine: Engine | None = None,
    *,
    trade_date: str,
    sell_ratio: float = 0.5,
) -> list[dict[str, Any]]:
    """Build daily pre-market Eastmoney conditional-order parameters for held positions."""
    day_str = str(trade_date or "")[:10]
    with main_engine.connect() as conn:
        holdings = [
            dict(r)
            for r in conn.execute(
                text(
                    "SELECT stock_code, short_name, cost_price, shares, position_date "
                    "FROM st_user_portfolio WHERE shares > 0 ORDER BY id"
                )
            ).mappings().all()
        ]
    if not holdings:
        return []

    k_engines = [eng for eng in (kline_engine, main_engine) if eng is not None]
    if len(k_engines) == 2 and k_engines[0] is k_engines[1]:
        k_engines = [k_engines[0]]
    try:
        day_lo = (datetime.fromisoformat(day_str) - timedelta(days=30)).date().isoformat() if day_str else ""
    except ValueError:
        day_lo = ""
    plans: list[dict[str, Any]] = []
    for h in holdings:
        code = str(h["stock_code"]).strip().zfill(6)
        shares = int(h.get("shares") or 0)
        if shares <= 0:
            continue
        pos_date = str(h.get("position_date") or "")[:10]
        t1_blocked = bool(pos_date and day_str and pos_date >= day_str)
        sellable = 0 if t1_blocked else shares
        t0_shares = _round_lot_shares(sellable, ratio=sell_ratio)

        prev_row = None
        lo_clause = "AND trade_date >= :td_lo " if day_lo else ""
        q_params: dict[str, Any] = {"c": code, "td": day_str}
        if day_lo:
            q_params["td_lo"] = day_lo
        for tbl, code_col, extra_where in (
            ("sm_stock_kline", "stock_code", "k_type = 1 AND adjust_type = 0"),
            ("sm_etf_kline", "etf_code", "k_type = 1 AND adjust_type = 0"),
        ):
            for eng in k_engines:
                try:
                    with eng.connect() as conn:
                        prev_row = conn.execute(
                            text(
                                f"SELECT /*+ MAX_EXECUTION_TIME(2500) */ "
                                f"trade_date, open, high, low, close, volume, amount "
                                f"FROM {tbl} WHERE {code_col} = :c AND {extra_where} "
                                f"{lo_clause}AND trade_date < :td ORDER BY trade_date DESC LIMIT 1"
                            ),
                            q_params,
                        ).mappings().first()
                except Exception:
                    prev_row = None
                if prev_row:
                    break
            if prev_row:
                break

        prev_close = _pos(prev_row.get("close")) if prev_row else _pos(h.get("cost_price"))
        prev_low = _pos(prev_row.get("low")) if prev_row else None
        if prev_close is None:
            continue
        digits = 3 if prev_close < 5.0 else 2
        pullback_arm_px = round(prev_close * 1.02, digits)
        defense_candidates = [prev_close * 0.985]
        if prev_low is not None and prev_low <= prev_close:
            defense_candidates.append(prev_low)
        defense_px = round(min(defense_candidates), digits)
        plans.append(
            {
                "stock_code": code,
                "short_name": str(h.get("short_name") or code).strip() or code,
                "shares": shares,
                "sellable_shares": sellable,
                "t1_blocked": t1_blocked,
                "t0_shares": t0_shares,
                "prev_close": round(prev_close, digits),
                "prev_date": str(prev_row.get("trade_date") or "")[:10] if prev_row else "",
                "market_value": round(prev_close * sellable, 2),
                "pullback_arm_price": pullback_arm_px,
                "pullback_drop_pct": 2.0,
                "pullback_est_amount": round(pullback_arm_px * t0_shares, 2),
                "defense_price": defense_px,
                "defense_est_amount": round(defense_px * t0_shares, 2),
                "buyback_spread_pct": 2.0,
            }
        )
    return plans


def format_holding_t0_premarket_wecom_markdown(
    plans: Iterable[Mapping[str, Any]],
    *,
    trade_date: str,
    as_of: str = "09:05",
) -> str:
    """Format daily pre-market Eastmoney conditional-order card (price/amount first, shares after)."""
    items = list(plans)
    lines = [
        f"## 今日东财条件单参数（{trade_date} {as_of}）",
        "",
        "> 仅挂单参数参考，不自动下单；价格与预计金额在前，股数在后（①②条件单二选一防卖超）。",
        "",
    ]
    for idx, p in enumerate(items, start=1):
        name = p["short_name"]
        code = p["stock_code"]
        prev_px = _fmt_px(_pos(p.get("prev_close")))
        sellable = int(p.get("sellable_shares") or 0)
        t0_shares = int(p.get("t0_shares") or 0)
        if p.get("t1_blocked") or sellable <= 0:
            lines.append(f"### {idx}. {name}（{code}）｜昨收 {prev_px}｜今日 T+1 锁仓不可卖")
            lines.append("")
            continue
        mv_txt = _fmt_amount_cny(_pos(p.get("prev_close")), sellable)
        arm_px = _fmt_px(_pos(p.get("pullback_arm_price")))
        arm_amt = _fmt_amount_cny(_pos(p.get("pullback_arm_price")), t0_shares)
        def_px = _fmt_px(_pos(p.get("defense_price")))
        def_amt = _fmt_amount_cny(_pos(p.get("defense_price")), t0_shares)
        lines.append(f"### {idx}. {name}（{code}）｜昨收 {prev_px}｜可卖市值{mv_txt}（{sellable} 股）")
        lines.append(
            f"- **①【回落卖出】**：涨至 **{arm_px} 元**以上启动，回落 **2.0%** 触发｜"
            f"委托价：买一/买二（限价）｜预计卖出**{arm_amt}**（{t0_shares} 股）"
        )
        lines.append(
            f"- **②【股价条件·破位】**：跌破 **{def_px} 元**触发｜"
            f"委托价：买一（限价）｜预计卖出**{def_amt}**（{t0_shares} 股）"
        )
        lines.append("- **接回底线**：低于实际卖价 **2.0%** 以上且企稳再接回（尾盘 14:45 另有汇总决策提醒）")
        lines.append("")
    return "\n".join(lines).strip()


def format_holding_t0_eod_buyback_wecom_markdown(
    decisions: Iterable[Mapping[str, Any]],
    *,
    trade_date: str,
    as_of: str = "14:45",
) -> str:
    """Format 14:45 tail buyback decision card (spread/profit/amount first, shares after)."""
    items = list(decisions)
    lines = [
        f"## 尾盘做T接回决策（{trade_date} {as_of}）",
        "",
        "> 仅做T参考，不自动下单；请按东财实际成交卖价复核。价格与金额在前，股数在后。",
        "",
    ]
    for d in items:
        name = d["short_name"]
        code = d["stock_code"]
        sell_px = _pos(d.get("ref_sell_price"))
        cur_px = _pos(d.get("cur_price"))
        qty = int(d.get("shares") or 0)
        spread_pct = float(d.get("spread_pct") or 0.0)
        est_profit = float(d.get("est_profit") or 0.0)
        buy_amt_txt = _fmt_amount_cny(cur_px, qty)
        sell_amt_txt = _fmt_amount_cny(sell_px, qty)
        hi_px = round(cur_px * 1.003, 3 if (cur_px or 0) < 5 else 2) if cur_px else None
        px_zone = _format_price_range(cur_px, hi_px)
        tag = "满足接回差价" if spread_pct <= -1.5 else "差价偏小谨慎接回"
        lines.append(f"- **{name}（{code}）· {tag}**")
        lines.append(
            f"  - 差价：卖参考 {_fmt_px(sell_px)} → 现价 **{_fmt_px(cur_px)} 元**"
            f"（{spread_pct:+.2f}%，预计差价 **{est_profit:+,.0f} 元**）"
        )
        lines.append(
            f"  - **选项 A（接回做T）**：挂单 **{px_zone}**｜预计买入**{buy_amt_txt}**（买入 {qty} 股）"
        )
        lines.append(
            f"  - **选项 B（顺势减仓）**：不接回，保留**{sell_amt_txt}**现金锁住回撤"
        )
    return "\n".join(lines).strip()
