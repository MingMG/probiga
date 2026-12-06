"""Intraday holding gap-up/fade and surge-pullback ("先卖做T") detection."""

from __future__ import annotations

from datetime import datetime, timedelta
import math
from typing import Any, Iterable, Mapping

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
) -> dict[str, Any]:
    """Detect intraday gap-up-and-fade or surge-pullback breakdowns on holdings."""
    code = str(stock_code or "").strip().zfill(6)
    name = str(short_name or code).strip() or code
    qty = max(0, int(shares or 0))
    sellable_qty = max(
        0,
        int(qty if sellable_shares is None else sellable_shares),
    )
    can_sell_t0 = (not bool(t1_blocked)) and sellable_qty > 0
    cur = _pos(price)
    pre = _pos(pre_close)
    opn = _pos(open_price)
    high = _pos(high_price)
    low = _pos(low_price)
    cost = _pos(cost_price)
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
            "buyback_note": "",
            "trade_date": str(trade_date or "")[:10],
            "as_of": str(as_of or ""),
            "peak_time": str(peak_time or ""),
            "metrics": {},
        }

    peak_candidates = [v for v in (high, opn, cur) if v is not None]
    peak = max(peak_candidates)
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

    if broke_open_and_vwap or gap_open_dump or surge_reversal:
        severity = "HIGH"
    elif watch_fade:
        severity = "WATCH"
    else:
        severity = "NONE"

    triggered = severity in {"HIGH", "WATCH"}
    if open_gain_pct is not None and open_gain_pct >= 0.5:
        pattern_label = "高开低走"
    elif peak_gain_pct >= 1.5:
        pattern_label = "冲高回落"
    else:
        pattern_label = "冲高转弱"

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

    if not triggered:
        return {
            "stock_code": code,
            "short_name": name,
            "triggered": False,
            "severity": "NONE",
            "status": "OK",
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
            "buyback_note": "",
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
        support_ref = round(min(cur, resolved_vwap or cur) * 0.975, 3)
        reclaim_ref = round(resolved_vwap or opn or cur, 3)
        buyback_note = (
            f"先卖 {suggested_shares} 股（约可卖 {pct_label}%）；"
            f"等急跌企稳（参考 {support_ref} 附近）或放量重回 {reclaim_ref} 上方再分批接回做T，若不企稳则顺势降仓防越套越深。"
        )
        action_desc = f"建议先卖 {suggested_shares} 股做T锁住回撤，防继续下杀越套越深。"
    else:
        advice = "准备先卖做T"
        advice_short = "预警做T"
        action_badge = f"预警做T · {pattern_label}"
        reclaim_ref = round(resolved_vwap or opn or cur, 3)
        buyback_note = f"当前已现走弱苗头，紧盯分时均价/开盘支撑 {reclaim_ref}，若反抽无力可先减 {suggested_shares} 股做T。"
        action_desc = f"反抽无力时可先减 {suggested_shares} 股做T。"

    peak_time_note = f"（{peak_time}）" if peak_time else ""
    reason = (
        f"{open_desc}后盘中最高冲至 {peak:.3f}（{peak_gain_pct:+.2f}%）{peak_time_note}，"
        f"现回落 {drawdown_from_high_pct:.2f}% 至 {cur:.3f}（{change_pct:+.2f}%），"
        f"{break_desc}{cost_desc}。{action_desc}"
    )

    return {
        "stock_code": code,
        "short_name": name,
        "triggered": True,
        "severity": severity,
        "status": "TRIGGERED" if severity == "HIGH" else "WATCH",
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
        "buyback_note": buyback_note,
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
    """Load session OHLC/VWAP for holding codes from minute bars and stock/ETF daily klines."""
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

    # 1) Intraday minute bars give exact opening price, intraday peak time, and VWAP.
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
            sum_amt = 0.0
            sum_vol = 0.0
            latest_avg = None
            for b in bars:
                p = _pos(b.get("price"))
                t = str(b.get("trade_time") or "")[11:16]
                if p is not None:
                    prices.append((p, t))
                avg = _pos(b.get("avg_price"))
                if avg is not None:
                    latest_avg = avg
                a = _pos(b.get("amount"))
                v = _pos(b.get("volume"))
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
            }
        if len(out) == len(clean):
            break

    # 2) Fill missing OHLC/pre_close from stock/ETF daily kline tables cleanly.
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


def format_holding_t0_wecom_markdown(
    alerts: Iterable[Mapping[str, Any]],
    *,
    trade_date: str,
    as_of: str,
) -> str:
    """Format triggered holding T+0 pullback warnings into concise WeCom markdown."""
    items = list(alerts)
    as_of_text = str(as_of or "").strip()
    stamp = as_of_text if (not trade_date or as_of_text.startswith(trade_date)) else f"{trade_date} {as_of_text}".strip()
    lines = [
        f"## 持仓高开低走/冲高回落做T预警（{stamp}）",
        "",
        "> 仅盘中风控与做T参考，不自动下单。高位放量跌破开盘价/分时均价时优先分批做T防深套。",
        "",
    ]
    for item in items:
        m = dict(item.get("metrics") or {})
        name = item.get("short_name") or item.get("stock_code")
        code = item.get("stock_code") or ""
        pattern = item.get("pattern_label") or "冲高回落"
        badge = item.get("advice") or "先卖做T"
        chg_pct = float(m.get("change_pct") or 0.0)
        peak_pct = float(m.get("peak_gain_pct") or 0.0)
        dd_pct = float(m.get("drawdown_from_high_pct") or 0.0)
        vwap_text = f"，均价 {float(m['vwap']):.3f}" if m.get("vwap") else ""
        lines.append(
            f"- **{name}（{code}）· {badge}（{pattern}）**：现价 {m.get('price')}（{chg_pct:+.2f}%），"
            f"最高 {m.get('high_price')}（{peak_pct:+.2f}%）后回撤 {dd_pct:.2f}%{vwap_text}。"
            f"{item.get('buyback_note') or item.get('reason') or ''}"
        )
    return "\n".join(lines)
