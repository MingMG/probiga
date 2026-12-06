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

CST = timezone(timedelta(hours=8))
_CODE_RE = re.compile(r"(?<!\d)((?:00|30|60|68|15|51|56|58|43|83|87|92)\d{4})(?!\d)")
_MIRROR_SIM_KEY = "__mirror_sim_challenge__"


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
        ):
            rows = _safe_rows(conn, sql, {"code": code})
            if rows and str(rows[0].get("short_name") or "").strip():
                return code, str(rows[0]["short_name"]).strip()
        return code, None

    # Fallback: match longest known Chinese stock short_name appearing inside question.
    for sql in (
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


def build_stock_expectation_context(engine: Engine, question: str) -> dict[str, Any]:
    """Build a bounded, timestamped read-only fact pack for an AI stock expectation turn."""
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

        context: dict[str, Any] = {
            "stock_code": stock_code,
            "stock_name": stock_name,
            "generated_at": generated_at,
            "market_overview": market_overview,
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
        else:
            missing.append("quote")

        # 2. Recent 10 trading days unadjusted daily K-line.
        kline_rows = _safe_rows(
            conn,
            "SELECT trade_date, open, high, low, close, change_pct, volume, amount "
            "FROM sm_stock_kline "
            "WHERE stock_code = :code AND k_type = 1 AND adjust_type = 0 "
            "ORDER BY trade_date DESC LIMIT 10",
            {"code": stock_code},
        )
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
        else:
            missing.append("daily_kline")

        # 3. Recent 5 days daily capital flow.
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

        # 6. User portfolio holding.
        port_rows = _safe_rows(
            conn,
            "SELECT stock_code, short_name, cost_price, shares, position_date, notes, last_operation "
            "FROM st_user_portfolio WHERE stock_code = :code AND shares > 0 LIMIT 1",
            {"code": stock_code},
        )
        if port_rows:
            p = port_rows[0]
            context["user_holding"] = {
                "shares": int(p.get("shares") or 0),
                "cost_price": _num(p.get("cost_price"), 3),
                "position_date": _str_time(p.get("position_date")),
                "notes": str(p.get("notes") or "").strip()[:200] or None,
                "last_operation": str(p.get("last_operation") or "").strip()[:120] or None,
            }

        # 7. Mirror-sim challenge position & rule (if held).
        sim_rows = _safe_rows(
            conn,
            "SELECT definition_json FROM st_screener_saved WHERE name = :key LIMIT 1",
            {"key": _MIRROR_SIM_KEY},
        )
        if sim_rows:
            try:
                sim_data = json.loads(str(sim_rows[0].get("definition_json") or "{}"))
            except Exception:
                sim_data = {}
            for pos in sim_data.get("positions") or []:
                if str(pos.get("stock_code") or "").strip() == stock_code and int(pos.get("shares") or 0) > 0:
                    context["mirror_sim"] = {
                        "shares": int(pos.get("shares") or 0),
                        "cost_price": _num(pos.get("cost_price"), 3),
                        "rule": str(pos.get("rule") or "").strip()[:200] or None,
                        "cash": _num(sim_data.get("cash"), 2),
                    }
                    break

    return context
