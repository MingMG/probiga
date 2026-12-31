# -*- coding: utf-8 -*-
"""Read-only ProBigA stock fact pack builder for AI stock expectation chats."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import re
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.common.holding_t0_alert import (
    evaluate_intraday_t0_pullback,
    load_holding_intraday_bars,
    resolve_intraday_vwap,
)

CST = timezone(timedelta(hours=8))
_CODE_RE = re.compile(r"(?<!\d)((?:00|30|60|68|15|51|56|58|43|83|87|92)\d{4})(?!\d)")
_MIRROR_SIM_KEY = "__mirror_sim_challenge__"
_CORE_INDICES = (
    ("000001", "上证指数"),
    ("399001", "深证成指"),
    ("399006", "创业板指"),
    ("000300", "沪深300"),
    ("000688", "科创50"),
    ("000852", "中证1000"),
)


def _num(value: Any, digits: int = 3) -> float | None:
    if value is None:
        return None
    try:
        num = float(Decimal(str(value)))
    except Exception:
        return None
    return round(num, digits)


def _str_time(value: Any) -> str | None:
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat(sep=" ", timespec="seconds") if isinstance(value, datetime) else value.isoformat()
    text_val = str(value).strip()
    return text_val or None


def _safe_rows(conn: Any, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    try:
        rows = conn.execute(text(sql), params or {}).mappings().all()
        return [dict(row) for row in rows]
    except Exception:
        return []


def resolve_stock_from_question(conn: Any, question: str) -> tuple[str | None, str | None]:
    """Identify one 6-digit A-share/ETF code from an explicit code or Chinese short_name."""
    text_q = str(question or "").strip()
    if not text_q:
        return None, None
    match = _CODE_RE.search(text_q)
    if match:
        code = match.group(1)
        for sql in (
            "SELECT short_name FROM si_all_code WHERE stock_code = :code LIMIT 1",
            "SELECT short_name FROM sm_stock_current WHERE stock_code = :code LIMIT 1",
            "SELECT short_name FROM sm_etf_kline WHERE etf_code = :code AND short_name IS NOT NULL AND short_name != '' ORDER BY trade_date DESC LIMIT 1",
            "SELECT short_name FROM st_user_portfolio WHERE stock_code = :code AND short_name IS NOT NULL AND short_name != '' LIMIT 1",
        ):
            rows = _safe_rows(conn, sql, {"code": code})
            if rows and str(rows[0].get("short_name") or "").strip():
                return code, str(rows[0]["short_name"]).strip()
        return code, None

    # Fallback: match longest known Chinese stock short_name appearing inside question.
    for sql in (
        "SELECT stock_code, short_name FROM st_user_portfolio WHERE short_name IS NOT NULL AND short_name != ''",
        "SELECT stock_code, short_name FROM si_all_code WHERE short_name IS NOT NULL AND short_name != ''",
        "SELECT stock_code, short_name FROM sm_stock_current WHERE short_name IS NOT NULL AND short_name != ''",
    ):
        rows = _safe_rows(conn, sql)
        if not rows:
            continue
        best_code: str | None = None
        best_name: str | None = None
        for row in rows:
            name = str(row.get("short_name") or "").strip()
            code = str(row.get("stock_code") or "").strip()
            if len(name) < 2 or not code:
                continue
            if name in text_q and (best_name is None or len(name) > len(best_name)):
                best_code = code
                best_name = name
        if best_code:
            return best_code, best_name
    return None, None


def _in_binds(values: list[str], prefix: str = "c") -> tuple[str, dict[str, Any]]:
    binds = ", ".join(f":{prefix}{i}" for i in range(len(values)))
    params = {f"{prefix}{i}": val for i, val in enumerate(values)}
    return binds, params


def _load_indices_snapshot(conn: Any) -> list[dict[str, Any]]:
    codes = [code for code, _ in _CORE_INDICES]
    binds, params = _in_binds(codes, "idx")
    kline_td_rows = _safe_rows(
        conn,
        "SELECT MAX(trade_date) AS td FROM sm_index_kline WHERE index_code = '000001' AND k_type = 1",
    )
    kline_td = _str_time((kline_td_rows[0] if kline_td_rows else {}).get("td"))
    if not kline_td:
        any_td = _safe_rows(
            conn,
            f"SELECT MAX(trade_date) AS td FROM sm_index_kline WHERE k_type = 1 AND index_code IN ({binds})",
            params,
        )
        kline_td = _str_time((any_td[0] if any_td else {}).get("td"))

    kline_map: dict[str, dict[str, Any]] = {}
    if kline_td:
        for r in _safe_rows(
            conn,
            f"SELECT index_code, trade_date, close, change_pct, amount "
            f"FROM sm_index_kline WHERE k_type = 1 AND trade_date = :td AND index_code IN ({binds})",
            {**params, "td": kline_td[:10]},
        ):
            code = str(r.get("index_code") or "").strip()
            if code:
                kline_map[code] = r

    cur_map: dict[str, dict[str, Any]] = {}
    for r in _safe_rows(
        conn,
        f"SELECT index_code, short_name, price, change_pct, snapshot_at "
        f"FROM sm_index_current WHERE index_code IN ({binds})",
        params,
    ):
        code = str(r.get("index_code") or "").strip()
        if code:
            cur_map[code] = r

    out: list[dict[str, Any]] = []
    for code, default_name in _CORE_INDICES:
        k = kline_map.get(code)
        c = cur_map.get(code)
        k_date = (_str_time((k or {}).get("trade_date")) or "")[:10]
        c_snap = _str_time((c or {}).get("snapshot_at")) or ""
        c_date = c_snap[:10]
        use_cur = bool(c and _num(c.get("price")) and (not k_date or c_date >= k_date))
        if use_cur and c is not None:
            out.append({
                "index_code": code,
                "name": str(c.get("short_name") or "").strip() or default_name,
                "price": _num(c.get("price"), 2),
                "change_pct": _num(c.get("change_pct"), 2),
                "as_of": c_snap or k_date,
                "source": "sm_index_current",
            })
        elif k is not None:
            out.append({
                "index_code": code,
                "name": default_name,
                "price": _num(k.get("close"), 2),
                "change_pct": _num(k.get("change_pct"), 2),
                "as_of": k_date,
                "source": "sm_index_kline",
            })
    return out


def _load_latest_quotes_map(conn: Any, codes: list[str]) -> dict[str, dict[str, Any]]:
    clean = sorted({str(c or "").strip().zfill(6) for c in codes if str(c or "").strip()})
    if not clean:
        return {}
    binds, params = _in_binds(clean, "q")
    cur_map: dict[str, dict[str, Any]] = {}
    for r in _safe_rows(
        conn,
        f"SELECT stock_code, short_name, price, `change`, change_pct, volume, amount, snapshot_at, data_source "
        f"FROM sm_stock_current WHERE stock_code IN ({binds}) ORDER BY stock_code, snapshot_at DESC",
        params,
    ):
        c = str(r.get("stock_code") or "").strip().zfill(6)
        if c and c not in cur_map:
            cur_map[c] = r

    since = (datetime.now(CST).date() - timedelta(days=45)).isoformat()
    kline_map: dict[str, dict[str, Any]] = {}
    grouped_stock: dict[str, list[dict[str, Any]]] = {}
    for r in _safe_rows(
        conn,
        f"SELECT * FROM sm_stock_kline WHERE stock_code IN ({binds}) AND k_type = 1 AND adjust_type = 0 "
        f"AND trade_date >= :since ORDER BY stock_code, trade_date DESC",
        {**params, "since": since},
    ):
        c = str(r.get("stock_code") or "").strip().zfill(6)
        if c and len(grouped_stock.get(c, ())) < 2:
            grouped_stock.setdefault(c, []).append(r)
    for c, rows in grouped_stock.items():
        row = dict(rows[0])
        row["_source"] = "sm_stock_kline"
        if row.get("pre_close") is None and len(rows) > 1:
            row["pre_close"] = rows[1].get("close")
        kline_map[c] = row

    missing_codes = [c for c in clean if c not in kline_map]
    if missing_codes:
        ebinds, eparams = _in_binds(missing_codes, "ek")
        grouped_etf: dict[str, list[dict[str, Any]]] = {}
        for r in _safe_rows(
            conn,
            f"SELECT * FROM sm_etf_kline WHERE etf_code IN ({ebinds}) AND k_type = 1 AND adjust_type = 0 "
            f"AND trade_date >= :since ORDER BY etf_code, trade_date DESC",
            {**eparams, "since": since},
        ):
            c = str(r.get("etf_code") or "").strip().zfill(6)
            if c and len(grouped_etf.get(c, ())) < 2:
                grouped_etf.setdefault(c, []).append(r)
        for c, rows in grouped_etf.items():
            row = dict(rows[0])
            row["_source"] = "sm_etf_kline"
            if row.get("pre_close") is None and len(rows) > 1:
                row["pre_close"] = rows[1].get("close")
            kline_map[c] = row

    for code in clean:
        if code in kline_map:
            continue
        rows = _safe_rows(
            conn,
            "SELECT * FROM sm_stock_kline WHERE stock_code = :code AND k_type = 1 AND adjust_type = 0 "
            "ORDER BY trade_date DESC LIMIT 2",
            {"code": code},
        )
        src = "sm_stock_kline"
        if not rows:
            rows = _safe_rows(
                conn,
                "SELECT * FROM sm_etf_kline WHERE etf_code = :code AND k_type = 1 AND adjust_type = 0 "
                "ORDER BY trade_date DESC LIMIT 2",
                {"code": code},
            )
            src = "sm_etf_kline"
        if rows:
            row = dict(rows[0])
            row["_source"] = src
            if row.get("pre_close") is None and len(rows) > 1:
                row["pre_close"] = rows[1].get("close")
            kline_map[code] = row

    name_map: dict[str, str] = {}
    for r in _safe_rows(
        conn,
        f"SELECT stock_code, short_name FROM si_all_code WHERE stock_code IN ({binds})",
        params,
    ):
        nc = str(r.get("stock_code") or "").strip().zfill(6)
        nn = str(r.get("short_name") or "").strip()
        if nc and nn and nn != nc:
            name_map[nc] = nn

    quotes: dict[str, dict[str, Any]] = {}
    for code in clean:
        c_row = cur_map.get(code)
        k_row = kline_map.get(code)
        k_date = (_str_time((k_row or {}).get("trade_date")) or "")[:10]
        c_snap = _str_time((c_row or {}).get("snapshot_at")) or ""
        c_date = c_snap[:10]
        use_cur = bool(c_row and _num(c_row.get("price")) and (not k_date or c_date >= k_date))
        if use_cur and c_row is not None:
            same_day = bool(k_row and k_date == c_date)
            vol_lots = _num(c_row.get("volume"), 2)
            amount = _num(c_row.get("amount"), 2)
            vwap = resolve_intraday_vwap(
                amount=amount,
                volume=vol_lots,
                low_price=k_row.get("low") if same_day and k_row else None,
                high_price=k_row.get("high") if same_day and k_row else None,
                price=c_row.get("price"),
            )
            raw_short = str(c_row.get("short_name") or (k_row or {}).get("short_name") or "").strip()
            quotes[code] = {
                "short_name": (raw_short if raw_short and raw_short != code else name_map.get(code) or raw_short),
                "price": _num(c_row.get("price"), 3),
                "change_pct": _num(c_row.get("change_pct"), 2),
                "open": _num(k_row.get("open"), 3) if same_day and k_row else None,
                "high": _num(k_row.get("high"), 3) if same_day and k_row else None,
                "low": _num(k_row.get("low"), 3) if same_day and k_row else None,
                "pre_close": _num(k_row.get("pre_close"), 3) if same_day and k_row else (_num(k_row.get("close"), 3) if k_row else None),
                "vwap": vwap,
                "amount": amount if amount is not None else (_num(k_row.get("amount"), 2) if same_day and k_row else None),
                "volume": (vol_lots * 100.0) if vol_lots else (_num(k_row.get("volume"), 2) if same_day and k_row else None),
                "trade_date": c_date or k_date,
                "snapshot_at": c_snap or k_date,
                "data_source": str(c_row.get("data_source") or "sm_stock_current"),
            }
        elif k_row is not None:
            amt = _num(k_row.get("amount"), 2)
            vol = _num(k_row.get("volume"), 2)
            vwap = resolve_intraday_vwap(
                amount=amt,
                volume=vol,
                low_price=k_row.get("low"),
                high_price=k_row.get("high"),
                price=k_row.get("close"),
            )
            raw_short = str(k_row.get("short_name") or "").strip()
            quotes[code] = {
                "short_name": (raw_short if raw_short and raw_short != code else name_map.get(code) or raw_short),
                "price": _num(k_row.get("close"), 3),
                "change_pct": _num(k_row.get("change_pct"), 2),
                "open": _num(k_row.get("open"), 3),
                "high": _num(k_row.get("high"), 3),
                "low": _num(k_row.get("low"), 3),
                "pre_close": _num(k_row.get("pre_close"), 3),
                "vwap": vwap,
                "amount": amt,
                "volume": vol,
                "trade_date": k_date,
                "snapshot_at": k_date,
                "data_source": str(k_row.get("_source") or "sm_stock_kline"),
            }
    return quotes


def _excerpt_review(raw: str, max_chars: int = 800) -> str:
    cleaned = re.sub(r"\n{3,}", "\n\n", str(raw or "").strip())
    if not cleaned or len(cleaned) <= max_chars:
        return cleaned
    sec_pos = cleaned.find("\n## ")
    if 240 <= sec_pos <= max_chars:
        return cleaned[:sec_pos].rstrip()
    cut = cleaned.rfind("\n", 0, max_chars)
    if cut >= 240:
        return cleaned[:cut].rstrip()
    return cleaned[:max_chars].rstrip() + "…"


def _load_daily_review_digest(conn: Any) -> dict[str, Any] | None:
    rows = _safe_rows(
        conn,
        "SELECT review_date, compact_review, market_structure_json, industry_rotation_json "
        "FROM st_quant_review_digest "
        "WHERE adjust_type = 0 AND publish_status = 'ready' "
        "ORDER BY review_date DESC LIMIT 1",
    )
    if rows:
        r = rows[0]
        excerpt = _excerpt_review(str(r.get("compact_review") or ""))
        market_obj: dict[str, Any] = {}
        rot_obj: dict[str, Any] = {}
        try:
            market_obj = json.loads(str(r.get("market_structure_json") or "{}"))
        except Exception:
            market_obj = {}
        try:
            rot_obj = json.loads(str(r.get("industry_rotation_json") or "{}"))
        except Exception:
            rot_obj = {}
        return {
            "review_date": _str_time(r.get("review_date")),
            "rotation_state": rot_obj.get("rotation_state") or rot_obj.get("status"),
            "return_median_pct": _num(market_obj.get("return_median_pct"), 2),
            "summary": excerpt,
            "source": "st_quant_review_digest",
        }
    legacy = _safe_rows(
        conn,
        "SELECT review_date, summary FROM st_daily_review ORDER BY review_date DESC LIMIT 1",
    )
    if legacy:
        text_val = re.sub(r"\n{3,}", "\n\n", str(legacy[0].get("summary") or "").strip())
        return {
            "review_date": _str_time(legacy[0].get("review_date")),
            "summary": text_val[:850].rstrip() + ("…" if len(text_val) > 850 else ""),
            "source": "st_daily_review",
        }
    return None


def _load_portfolio_and_sim(
    engine: Engine,
    conn: Any,
    *,
    market_trade_date: str | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any] | None]:
    port_rows = _safe_rows(
        conn,
        "SELECT * FROM st_user_portfolio ORDER BY (shares > 0) DESC, sort_order, id LIMIT 30",
    )
    sim_data: dict[str, Any] = {}
    sim_rows = _safe_rows(
        conn,
        "SELECT definition_json FROM st_screener_saved WHERE name = :key LIMIT 1",
        {"key": _MIRROR_SIM_KEY},
    )
    if sim_rows:
        try:
            parsed = json.loads(str(sim_rows[0].get("definition_json") or "{}"))
            if isinstance(parsed, dict):
                sim_data = parsed
        except Exception:
            sim_data = {}

    sim_raw_positions = [
        p for p in (sim_data.get("positions") or [])
        if isinstance(p, dict) and str(p.get("stock_code") or "").strip() and int(p.get("shares") or 0) > 0
    ]
    all_codes = [
        str(r.get("stock_code") or "").strip().zfill(6)
        for r in port_rows
        if str(r.get("stock_code") or "").strip()
    ] + [
        str(p.get("stock_code") or "").strip().zfill(6)
        for p in sim_raw_positions
    ]
    quotes = _load_latest_quotes_map(conn, all_codes)

    holding_rows = [r for r in port_rows if int(r.get("shares") or 0) > 0 and str(r.get("stock_code") or "").strip()]
    holding_codes = [str(r.get("stock_code") or "").strip().zfill(6) for r in holding_rows]
    bar_dates = {
        str((quotes.get(c) or {}).get("trade_date") or market_trade_date or "")[:10]
        for c in holding_codes
    }
    bars_map: dict[str, dict[str, Any]] = {}
    for td in sorted(d for d in bar_dates if d):
        day_codes = [
            c for c in holding_codes
            if str((quotes.get(c) or {}).get("trade_date") or market_trade_date or "")[:10] == td
        ]
        if day_codes:
            try:
                bars_map.update(load_holding_intraday_bars(engine, None, codes=day_codes, trade_date=td))
            except Exception:
                pass

    today_buy_map: dict[str, int] = {}
    ref_td = max((d for d in bar_dates if d), default=(market_trade_date or "")[:10])
    if holding_codes and ref_td:
        h_binds, h_params = _in_binds(holding_codes, "tb")
        for tr in _safe_rows(
            conn,
            f"SELECT stock_code, shares, source FROM st_portfolio_trans_log "
            f"WHERE stock_code IN ({h_binds}) AND trans_date = :td AND trans_type = 'buy' AND COALESCE(source,'') NOT IN ('initial','broker_balance') ORDER BY id",
            {**h_params, "td": ref_td},
        ):
            tc = str(tr.get("stock_code") or "").strip().zfill(6)
            if tr.get("source") == "position_add":
                today_buy_map[tc] = 0
            today_buy_map[tc] = today_buy_map.get(tc, 0) + max(0, int(tr.get("shares") or 0))

    holdings_out: list[dict[str, Any]] = []
    for r in holding_rows:
        code = str(r.get("stock_code") or "").strip().zfill(6)
        shares = max(0, int(r.get("shares") or 0))
        cost = _num(r.get("cost_price"), 3)
        q = quotes.get(code) or {}
        bar = bars_map.get(code) or {}
        cur_price = _num(q.get("price") or bar.get("close"), 3)
        raw_name = str(r.get("short_name") or "").strip()
        q_name = str(q.get("short_name") or "").strip()
        b_name = str(bar.get("short_name") or "").strip()
        name = next((cand for cand in (raw_name, q_name, b_name) if cand and cand != code), "") or code
        td = str(q.get("trade_date") or ref_td or "")[:10]
        pos_date = (_str_time(r.get("position_date")) or "")[:10]
        t1_blocked_add = bool(pos_date and td and pos_date == td and str(r.get("position_source") or "").strip() == "add")
        today_buys = today_buy_map.get(code, 0)
        sellable = 0 if t1_blocked_add else max(0, shares - today_buys)
        t1_blocked = bool(shares > 0 and sellable <= 0)
        pnl_pct = round((cur_price / cost - 1.0) * 100.0, 2) if cur_price and cost and cost > 0 else None
        pnl_amount = round((cur_price - cost) * shares, 2) if cur_price is not None and cost is not None else None

        pre_ref = q.get("pre_close") or bar.get("pre_close")
        high_cands = [v for v in (bar.get("high"), q.get("high"), cur_price) if v is not None and float(v) > 0]
        t0_raw = evaluate_intraday_t0_pullback(
            stock_code=code,
            short_name=name,
            price=cur_price,
            open_price=bar.get("open") or q.get("open"),
            high_price=max(high_cands) if high_cands else None,
            low_price=bar.get("low") or q.get("low"),
            pre_close=pre_ref,
            vwap=bar.get("vwap") or q.get("vwap"),
            amount=q.get("amount") or bar.get("amount"),
            volume=q.get("volume") or bar.get("volume"),
            shares=shares,
            sellable_shares=sellable,
            t1_blocked=t1_blocked,
            cost_price=cost,
            trade_date=td,
            as_of=str(bar.get("latest_time") or q.get("snapshot_at") or td),
            peak_time=str(bar.get("peak_time") or ""),
        )
        t0_metrics = t0_raw.get("metrics") or {}
        t0_summary = {
            "triggered": bool(t0_raw.get("triggered")),
            "severity": t0_raw.get("severity"),
            "pattern_label": t0_raw.get("pattern_label"),
            "advice_short": t0_raw.get("advice_short"),
            "reason": t0_raw.get("reason"),
            "suggested_shares": t0_raw.get("suggested_shares"),
            "sellable_shares": sellable,
            "buyback_note": t0_raw.get("buyback_note"),
            "vwap": _num(t0_metrics.get("vwap"), 3),
        }
        holdings_out.append({
            "stock_code": code,
            "short_name": name,
            "shares": shares,
            "cost_price": cost,
            "position_date": pos_date or None,
            "price": cur_price,
            "change_pct": _num(q.get("change_pct"), 2),
            "vwap": t0_summary["vwap"] or _num(q.get("vwap") or bar.get("vwap"), 3),
            "pnl_pct": pnl_pct,
            "pnl_amount": pnl_amount,
            "quote_date": q.get("snapshot_at") or td,
            "quote_source": q.get("data_source"),
            "notes": str(r.get("notes") or "").strip()[:200] or None,
            "last_operation": str(r.get("last_operation") or "").strip()[:120] or None,
            "t0_alert": t0_summary,
        })

    watchlist_out: list[dict[str, Any]] = []
    for r in port_rows:
        if int(r.get("shares") or 0) > 0:
            continue
        code = str(r.get("stock_code") or "").strip().zfill(6)
        if not code:
            continue
        q = quotes.get(code) or {}
        watchlist_out.append({
            "stock_code": code,
            "short_name": str(r.get("short_name") or q.get("short_name") or code).strip(),
            "price": _num(q.get("price"), 3),
            "change_pct": _num(q.get("change_pct"), 2),
            "quote_date": q.get("snapshot_at"),
            "notes": str(r.get("notes") or "").strip()[:120] or None,
        })
        if len(watchlist_out) >= 10:
            break

    sim_account = None
    if sim_data:
        sim_positions_out: list[dict[str, Any]] = []
        for pos in sim_raw_positions:
            code = str(pos.get("stock_code") or "").strip().zfill(6)
            shares = max(0, int(pos.get("shares") or 0))
            cost = _num(pos.get("cost_price"), 3)
            q = quotes.get(code) or {}
            cur_price = _num(q.get("price"), 3)
            pnl_pct = round((cur_price / cost - 1.0) * 100.0, 2) if cur_price and cost and cost > 0 else None
            sim_positions_out.append({
                "stock_code": code,
                "stock_name": str(pos.get("stock_name") or q.get("short_name") or code).strip(),
                "shares": shares,
                "cost_price": cost,
                "price": cur_price,
                "change_pct": _num(q.get("change_pct"), 2),
                "pnl_pct": pnl_pct,
                "rule": str(pos.get("rule") or "").strip()[:200] or None,
            })
        sim_account = {
            "cash": _num(sim_data.get("cash"), 2),
            "positions": sim_positions_out,
        }

    return holdings_out, watchlist_out, sim_account


def build_stock_expectation_context(
    engine: Engine,
    question: str,
    *,
    channel: str = "stock",
) -> dict[str, Any]:
    """Build a bounded, timestamped read-only fact pack for AI stock or general chats."""
    generated_at = datetime.now(CST).replace(microsecond=0).isoformat()
    missing: list[str] = []
    with engine.connect() as conn:
        stock_code, stock_name = resolve_stock_from_question(conn, question)

        market_rows = _safe_rows(
            conn,
            "SELECT trade_date, up_cnt, down_cnt, sideline_cnt, total, total_amount "
            "FROM sm_market_overview_daily ORDER BY trade_date DESC LIMIT 1",
        )
        market_overview = None
        if market_rows:
            m = market_rows[0]
            market_overview = {
                "trade_date": _str_time(m.get("trade_date")),
                "up_cnt": int(m["up_cnt"]) if m.get("up_cnt") is not None else None,
                "down_cnt": int(m["down_cnt"]) if m.get("down_cnt") is not None else None,
                "total": int(m["total"]) if m.get("total") is not None else None,
                "total_amount_yi": _num(float(m["total_amount"]) / 1e8, 2) if m.get("total_amount") is not None else None,
            }
        else:
            missing.append("market_overview")

        indices = _load_indices_snapshot(conn)
        daily_review = _load_daily_review_digest(conn)
        mkt_td = (market_overview or {}).get("trade_date") or (daily_review or {}).get("review_date")
        portfolio_holdings, watchlist, mirror_sim_account = _load_portfolio_and_sim(
            engine,
            conn,
            market_trade_date=mkt_td,
        )

        context: dict[str, Any] = {
            "channel": channel,
            "stock_code": stock_code,
            "stock_name": stock_name,
            "generated_at": generated_at,
            "market_overview": market_overview,
            "indices": indices,
            "daily_review": daily_review,
            "portfolio_holdings": portfolio_holdings,
            "watchlist": watchlist,
            "mirror_sim_account": mirror_sim_account,
            "quote": None,
            "daily_kline": [],
            "capital_flow": [],
            "notices": [],
            "concepts": [],
            "user_holding": None,
            "mirror_sim": None,
            "missing_sections": missing,
        }
        if not stock_code:
            return context

        # 1. Latest realtime / closing quote snapshot (volume in sm_stock_current is in lots = 100 shares).
        quote_rows = _safe_rows(
            conn,
            "SELECT stock_code, short_name, price, `change`, change_pct, volume, amount, snapshot_at, data_source "
            "FROM sm_stock_current WHERE stock_code = :code ORDER BY snapshot_at DESC LIMIT 1",
            {"code": stock_code},
        )
        if quote_rows:
            q = quote_rows[0]
            if not context["stock_name"] and q.get("short_name"):
                context["stock_name"] = str(q["short_name"]).strip()
            vol_lots = _num(q.get("volume"), 2)
            amount = _num(q.get("amount"), 2)
            vwap = round(amount / (vol_lots * 100.0), 3) if vol_lots and vol_lots > 0 and amount and amount > 0 else None
            context["quote"] = {
                "price": _num(q.get("price"), 3),
                "change": _num(q.get("change"), 3),
                "change_pct": _num(q.get("change_pct"), 2),
                "volume_lots": vol_lots,
                "amount_yi": round(amount / 1e8, 3) if amount is not None else None,
                "vwap": vwap,
                "snapshot_at": _str_time(q.get("snapshot_at")),
                "data_source": q.get("data_source"),
            }

        # 2. Recent 10 trading days unadjusted daily K-line (bounded 45-day window first, unbounded fallback).
        recent_since = (datetime.now(CST).date() - timedelta(days=45)).isoformat()
        kline_rows = _safe_rows(
            conn,
            "SELECT trade_date, open, high, low, close, change_pct, volume, amount "
            "FROM sm_stock_kline "
            "WHERE stock_code = :code AND k_type = 1 AND adjust_type = 0 AND trade_date >= :since "
            "ORDER BY trade_date DESC LIMIT 10",
            {"code": stock_code, "since": recent_since},
        )
        kline_source = "sm_stock_kline"
        if not kline_rows:
            kline_rows = _safe_rows(
                conn,
                "SELECT trade_date, open, high, low, close, change_pct, volume, amount "
                "FROM sm_etf_kline "
                "WHERE etf_code = :code AND k_type = 1 AND adjust_type = 0 AND trade_date >= :since "
                "ORDER BY trade_date DESC LIMIT 10",
                {"code": stock_code, "since": recent_since},
            )
            kline_source = "sm_etf_kline"
        if not kline_rows:
            kline_rows = _safe_rows(
                conn,
                "SELECT trade_date, open, high, low, close, change_pct, volume, amount "
                "FROM sm_stock_kline "
                "WHERE stock_code = :code AND k_type = 1 AND adjust_type = 0 "
                "ORDER BY trade_date DESC LIMIT 10",
                {"code": stock_code},
            )
            kline_source = "sm_stock_kline"
        if not kline_rows:
            kline_rows = _safe_rows(
                conn,
                "SELECT trade_date, open, high, low, close, change_pct, volume, amount "
                "FROM sm_etf_kline "
                "WHERE etf_code = :code AND k_type = 1 AND adjust_type = 0 "
                "ORDER BY trade_date DESC LIMIT 10",
                {"code": stock_code},
            )
            kline_source = "sm_etf_kline"

        if kline_rows:
            context["daily_kline"] = [
                {
                    "trade_date": _str_time(r.get("trade_date")),
                    "open": _num(r.get("open"), 3),
                    "high": _num(r.get("high"), 3),
                    "low": _num(r.get("low"), 3),
                    "close": _num(r.get("close"), 3),
                    "change_pct": _num(r.get("change_pct"), 2),
                    "amount_yi": _num(float(r["amount"]) / 1e8, 3) if r.get("amount") is not None else None,
                }
                for r in reversed(kline_rows)
            ]
            latest_k = kline_rows[0]
            k_date = (_str_time(latest_k.get("trade_date")) or "")[:10]
            q_snap = str((context["quote"] or {}).get("snapshot_at") or "")[:10]
            if context["quote"] is None or (k_date and (not q_snap or k_date > q_snap)):
                vol = _num(latest_k.get("volume"), 2)
                amt = _num(latest_k.get("amount"), 2)
                context["quote"] = {
                    "price": _num(latest_k.get("close"), 3),
                    "change": None,
                    "change_pct": _num(latest_k.get("change_pct"), 2),
                    "volume_lots": vol,
                    "amount_yi": round(amt / 1e8, 3) if amt is not None else None,
                    "vwap": resolve_intraday_vwap(
                        amount=amt,
                        volume=vol,
                        low_price=latest_k.get("low"),
                        high_price=latest_k.get("high"),
                        price=latest_k.get("close"),
                    ),
                    "snapshot_at": k_date,
                    "data_source": kline_source,
                }
        else:
            missing.append("daily_kline")
        if context["quote"] is None:
            missing.append("quote")

        # 3. Recent 5 days daily capital flow (bounded 45-day window first, unbounded fallback).
        flow_rows = _safe_rows(
            conn,
            "SELECT trade_date, main_net_inflow, max_net_inflow, lg_net_inflow, data_source "
            "FROM sm_stock_capital_flow_daily "
            "WHERE stock_code = :code AND trade_date >= :since ORDER BY trade_date DESC LIMIT 5",
            {"code": stock_code, "since": recent_since},
        )
        if not flow_rows:
            flow_rows = _safe_rows(
                conn,
                "SELECT trade_date, main_net_inflow, max_net_inflow, lg_net_inflow, data_source "
                "FROM sm_stock_capital_flow_daily "
                "WHERE stock_code = :code ORDER BY trade_date DESC LIMIT 5",
                {"code": stock_code},
            )
        if flow_rows:
            context["capital_flow"] = [
                {
                    "trade_date": _str_time(r.get("trade_date")),
                    "main_net_wan": _num(float(r["main_net_inflow"]) / 1e4, 1) if r.get("main_net_inflow") is not None else None,
                    "super_large_wan": _num(float(r["max_net_inflow"]) / 1e4, 1) if r.get("max_net_inflow") is not None else None,
                    "large_wan": _num(float(r["lg_net_inflow"]) / 1e4, 1) if r.get("lg_net_inflow") is not None else None,
                    "data_source": r.get("data_source"),
                }
                for r in reversed(flow_rows)
            ]
        else:
            missing.append("capital_flow")

        # 4. Latest 5 notices.
        notice_rows = _safe_rows(
            conn,
            "SELECT notice_date, title FROM si_notice_eastmoney "
            "WHERE stock_code = :code ORDER BY notice_date DESC, id DESC LIMIT 5",
            {"code": stock_code},
        )
        if notice_rows:
            context["notices"] = [
                {"notice_date": _str_time(r.get("notice_date")), "title": str(r.get("title") or "").strip()[:120]}
                for r in notice_rows
            ]
        else:
            missing.append("notices")

        # 5. Latest industry/concept memberships (best-effort).
        concept_names: list[str] = []
        for sql in (
            "SELECT industry_name AS label FROM qmt_industry_member_snapshot WHERE stock_code = :code ORDER BY snapshot_date DESC LIMIT 3",
            "SELECT concept_name AS label FROM qmt_concept_member_snapshot WHERE stock_code = :code ORDER BY snapshot_date DESC LIMIT 6",
        ):
            for r in _safe_rows(conn, sql, {"code": stock_code}):
                lbl = str(r.get("label") or "").strip()
                if lbl and lbl not in concept_names:
                    concept_names.append(lbl)
        context["concepts"] = concept_names[:8]

        # 6. User portfolio holding for this stock (preserve exact single-stock shape).
        for h in portfolio_holdings:
            if h.get("stock_code") == stock_code:
                context["user_holding"] = {
                    "shares": h["shares"],
                    "cost_price": h["cost_price"],
                    "position_date": h.get("position_date"),
                    "notes": h.get("notes"),
                    "last_operation": h.get("last_operation"),
                    "t0_alert": h.get("t0_alert"),
                }
                break

        # 7. Mirror-sim challenge position & rule (if held).
        if mirror_sim_account:
            for pos in mirror_sim_account.get("positions") or []:
                if str(pos.get("stock_code") or "").strip() == stock_code:
                    context["mirror_sim"] = {
                        "shares": int(pos.get("shares") or 0),
                        "cost_price": pos.get("cost_price"),
                        "rule": pos.get("rule"),
                        "cash": mirror_sim_account.get("cash"),
                    }
                    break

    return context


def format_stock_context_for_prompt(ctx: dict[str, Any] | None) -> str:
    """Format a stock expectation fact pack into concise Chinese text for LLM prompts."""
    if not isinstance(ctx, dict):
        return ""
    lines: list[str] = []
    code = ctx.get("stock_code")
    name = ctx.get("stock_name")
    generated_at = ctx.get("generated_at") or ""
    if code:
        lines.append(f"【ProBigA 系统实时事实包｜标的：{name or code}（{code}）｜抓取时间：{generated_at}】")
    else:
        lines.append(f"【ProBigA 系统实时事实包｜抓取时间：{generated_at}】")

    mkt = ctx.get("market_overview")
    if isinstance(mkt, dict):
        lines.append(
            f"- 大盘环境（{mkt.get('trade_date')}）：涨 {mkt.get('up_cnt')} / 跌 {mkt.get('down_cnt')}（总 {mkt.get('total')}），两市成交 {mkt.get('total_amount_yi')} 亿元"
        )

    indices = ctx.get("indices") or []
    if indices:
        idx_parts = [
            f"{i.get('name')} {i.get('price')} ({'+' if (i.get('change_pct') or 0) > 0 else ''}{i.get('change_pct')}%)"
            for i in indices if isinstance(i, dict)
        ]
        if idx_parts:
            idx_date = str(indices[0].get("as_of") or "")
            lines.append(f"- 主要指数（{idx_date}）：" + "；".join(idx_parts))

    quote = ctx.get("quote")
    if isinstance(quote, dict):
        lines.append(
            f"- 最新行情（{quote.get('snapshot_at')}，来源 {quote.get('data_source')}）："
            f"现价 {quote.get('price')} 元，涨跌幅 {quote.get('change_pct')}%，分时均价(黄线) {quote.get('vwap')} 元，"
            f"成交额 {quote.get('amount_yi')} 亿元，成交量 {quote.get('volume_lots')} 手"
        )

    concepts = ctx.get("concepts") or []
    if concepts:
        lines.append("- 所属行业/概念：" + "、".join(str(c) for c in concepts))

    holding = ctx.get("user_holding")
    if isinstance(holding, dict):
        lines.append(
            f"- 用户实盘该股持仓：{holding.get('shares')} 股，成本 {holding.get('cost_price')} 元"
            + (f"，备注：{holding.get('notes')}" if holding.get("notes") else "")
        )

    holdings = ctx.get("portfolio_holdings") or []
    if holdings and not code:
        lines.append("- 用户实盘持仓：")
        for h in holdings[:12]:
            if not isinstance(h, dict):
                continue
            parts = [
                f"  · {h.get('short_name') or h.get('stock_code')}({h.get('stock_code')}): "
                f"{h.get('shares')}股，成本{h.get('cost_price')}，现价{h.get('price')}({h.get('change_pct')}%)"
            ]
            if h.get("vwap") is not None:
                parts.append(f"黄线{h.get('vwap')}")
            if h.get("pnl_pct") is not None:
                parts.append(f"浮盈亏{h.get('pnl_pct')}%")
            t0 = h.get("t0_alert") if isinstance(h.get("t0_alert"), dict) else {}
            if t0.get("triggered"):
                parts.append(f"做T预警：{t0.get('advice_short')}·{t0.get('pattern_label')}")
            lines.append("；".join(parts))

    sim = ctx.get("mirror_sim")
    if isinstance(sim, dict):
        lines.append(
            f"- 镜像模拟持仓：{sim.get('shares')} 股，成本 {sim.get('cost_price')} 元，账户现金 {sim.get('cash')} 元"
            + (f"，规则：{sim.get('rule')}" if sim.get("rule") else "")
        )

    klines = ctx.get("daily_kline") or []
    if klines:
        lines.append("- 近10日日线（日期｜开/高/低/收｜涨跌幅｜成交额亿）：")
        for r in klines[-10:]:
            lines.append(
                f"  {r.get('trade_date')} | {r.get('open')}/{r.get('high')}/{r.get('low')}/{r.get('close')} | {r.get('change_pct')}% | {r.get('amount_yi')}亿"
            )

    flows = ctx.get("capital_flow") or []
    if flows:
        lines.append("- 近5日主力资金流（万元）：")
        for r in flows[-5:]:
            lines.append(
                f"  {r.get('trade_date')} | 主力净流入 {r.get('main_net_wan')}万（超大单 {r.get('super_large_wan')}万 / 大单 {r.get('large_wan')}万）"
            )

    notices = ctx.get("notices") or []
    if notices:
        lines.append("- 最新公告：")
        for n in notices[:5]:
            lines.append(f"  {n.get('notice_date')} | {n.get('title')}")

    review = ctx.get("daily_review")
    if isinstance(review, dict) and review.get("summary") and not code:
        lines.append(f"- 最新盘后量化复盘（{review.get('review_date')}）：\n{str(review.get('summary'))[:800]}")

    missing = ctx.get("missing") or []
    if missing:
        lines.append("- 当前缺失字段（禁止编造）：" + "、".join(str(m) for m in missing))

    return "\n".join(lines) if len(lines) > 1 else ""
