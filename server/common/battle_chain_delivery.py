# -*- coding: utf-8 -*-
"""Unified Daily Battle Chain Renderer & 3-Channel WeCom Delivery (P2).

All 5 daily/weekly windows read the exact same MarketTruthSnapshot, EventStream,
DailyActionPool, and FourLaneScorecard — producing identical conclusions and
content hashes on both the Web homepage and Enterprise WeChat.

Converged 3-channel routing:
  - ``briefing`` (作战主群): 08:45 premarket, 09:26 auction, 18:15 review, Fri 19:00 weekly
  - ``intraday`` (盘中事件群): P0 critical events, regime/no-trade flips, holding stop alerts
  - ``collection_alert`` (运维告警群): disk runway & collection faults
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
import hashlib
import json
import os
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

from integrations.wecom.delivery import deliver_markdown
from server.common.config import get_wecom_webhook
from server.engine.market_events import (
    apply_intraday_sector_resonance,
    build_and_persist_event_stream,
    load_event_stream,
)
from server.engine.market_truth import (
    TRUTH_DAILY_KEY,
    _kv_read,
    _kv_write,
    apply_effective_caps_to_execution_plan,
    apply_effective_caps_to_policy,
    build_market_truth_snapshot,
    load_market_truth,
    resolve_effective_position_caps,
)
from server.engine.strategy_four_lanes import (
    INTRADAY_TIME_WINDOWS,
    LANE_META,
    SECTOR_CONCENTRATION_CAP_PCT,
    build_four_lane_pool,
    compute_four_lane_scorecard,
    confirm_auction_pool,
    evaluate_holding_handoffs,
    load_action_pool,
    load_scorecard,
)

SHANGHAI = ZoneInfo("Asia/Shanghai")
VALID_WINDOWS = frozenset({"premarket", "auction", "intraday", "review", "weekly"})
PLAYBOOK_HISTORY_KEY = "_daily_playbook_history"
PLAYBOOK_SCHEMA = "probiga.daily-playbook.v1"
MAX_PLAYBOOK_DAYS = 30

WINDOW_CHANNELS: dict[str, str] = {
    "premarket": "briefing",
    "auction": "briefing",
    "intraday": "intraday",
    "review": "briefing",
    "weekly": "briefing",
}

WINDOW_TITLES: dict[str, str] = {
    "premarket": "## 🌅 08:45 盘前作战令",
    "auction": "## 🔔 09:26 竞价确认",
    "intraday": "## ⚡ 盘中重要事件提醒",
    "review": "## 📊 18:15 盘后复盘与明日计划",
    "weekly": "## 🏆 每周四类策略成绩单",
}


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def load_merged_real_positions(conn) -> list[dict[str, Any]]:
    """Merge Guojin QMT real holdings (GUOJIN_REAL) + main portfolio (USER_MAIN_PORTFOLIO).

    Preserves distinct account sources so a small QMT account never masks the user's
    primary portfolio in ``st_user_portfolio``. Falls back to ``sm_stock_snapshot``
    only for codes not present in either authoritative source.
    """
    from server.engine.gj_live_broker import load_real_guojin_positions

    merged: list[dict[str, Any]] = []
    seen_pairs: set[tuple[str, str]] = set()
    seen_codes: set[str] = set()

    # 1. Primary user portfolio (st_user_portfolio WHERE is_holding = 1 AND shares > 0)
    try:
        pf_rows = conn.execute(
            text(
                "SELECT p.stock_code, COALESCE(NULLIF(p.short_name, ''), s.short_name, p.stock_code) AS short_name, "
                "COALESCE(s.industry, '') AS industry, p.cost_price, p.shares "
                "FROM st_user_portfolio p "
                "LEFT JOIN sm_stock_snapshot s ON p.stock_code = s.stock_code "
                "WHERE p.is_holding = 1 AND p.shares > 0 "
                "ORDER BY p.sort_order ASC, p.id ASC LIMIT 50"
            )
        ).mappings().all()
        for r in pf_rows:
            cs = str(r["stock_code"] or "").strip().zfill(6)
            qty = int(r["shares"] or 0)
            if not cs or qty <= 0:
                continue
            cost = float(r["cost_price"] or 0.0) or None
            pair = (cs, "USER_MAIN_PORTFOLIO")
            if pair in seen_pairs:
                continue
            seen_pairs.add(pair)
            seen_codes.add(cs)
            merged.append({
                "stock_code": cs,
                "short_name": str(r["short_name"] or cs),
                "industry": str(r["industry"] or ""),
                "source": "USER_MAIN_PORTFOLIO",
                "cost_price": cost,
                "qty": qty,
                "market_value": None,
                "last_price": None,
                "pnl_pct": None,
            })
    except Exception:
        pass

    # 2. Guojin QMT live account positions
    for p in load_real_guojin_positions(conn):
        cs = str(p.get("stock_code") or "").strip().zfill(6)
        qty = int(p.get("qty") or 0)
        if not cs or qty <= 0:
            continue
        pair = (cs, "GUOJIN_REAL")
        if pair in seen_pairs:
            continue
        seen_pairs.add(pair)
        seen_codes.add(cs)
        merged.append({**dict(p), "stock_code": cs, "source": "GUOJIN_REAL"})

    # 3. Fallback to snapshot holding flags ONLY when both authoritative sources are empty
    if not merged:
        try:
            rows = conn.execute(
                text(
                    "SELECT stock_code, COALESCE(short_name, stock_code) AS short_name, "
                    "COALESCE(industry, '') AS industry, price AS cost_price "
                    "FROM sm_stock_snapshot WHERE is_holding = 1 LIMIT 30"
                )
            ).mappings().all()
            for r in rows:
                cs = str(r["stock_code"] or "").strip().zfill(6)
                if not cs or cs in seen_codes:
                    continue
                seen_codes.add(cs)
                merged.append({
                    "stock_code": cs,
                    "short_name": str(r["short_name"] or cs),
                    "industry": str(r["industry"] or ""),
                    "source": "SNAPSHOT_HOLDING",
                    "cost_price": float(r["cost_price"] or 0.0) or None,
                    "qty": 0,
                })
        except Exception:
            pass
    return merged


def _load_real_holdings_enriched(engine: Engine, trade_date: str) -> list[dict[str, Any]]:
    """Load merged real holdings (USER_MAIN_PORTFOLIO + GUOJIN_REAL), enriched with stock/ETF MA5/MA10/MA20."""
    raw_positions: list[dict[str, Any]] = []
    with engine.connect() as conn:
        raw_positions = load_merged_real_positions(conn)
        if not raw_positions:
            return []

        codes = sorted({str(p["stock_code"]).strip().zfill(6) for p in raw_positions})
        ph = ",".join(f":hc{i}" for i in range(len(codes)))
        try:
            s45 = (date.fromisoformat(str(trade_date)[:10]) - timedelta(days=45)).isoformat()
        except ValueError:
            s45 = "2000-01-01"
        k_map: dict[str, list[tuple[float, float, float]]] = {}
        flow_map: dict[str, float] = {}
        try:
            k_rows = conn.execute(
                text(
                    f"SELECT stock_code, close, change_pct, COALESCE(amount, 0) FROM sm_stock_kline "
                    f"WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :s45 AND :d "
                    f"AND stock_code IN ({ph}) ORDER BY stock_code, trade_date DESC"
                ),
                {"s45": s45, "d": trade_date, **{f"hc{i}": c for i, c in enumerate(codes)}},
            ).fetchall()
            for sc, cl, chg, amt in k_rows:
                cs = str(sc).strip().zfill(6)
                lst = k_map.setdefault(cs, [])
                if len(lst) < 20:
                    lst.append((float(cl or 0.0), float(chg or 0.0), float(amt or 0.0)))
        except Exception:
            pass

        # ETFs (e.g., 588000, 562500) live in sm_etf_kline, not sm_stock_kline
        missing_codes = [c for c in codes if c not in k_map]
        if missing_codes:
            ph_e = ",".join(f":ec{i}" for i in range(len(missing_codes)))
            try:
                e_rows = conn.execute(
                    text(
                        f"SELECT etf_code, close, change_pct, COALESCE(amount, 0) FROM sm_etf_kline "
                        f"WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :s45 AND :d "
                        f"AND etf_code IN ({ph_e}) ORDER BY etf_code, trade_date DESC"
                    ),
                    {"s45": s45, "d": trade_date, **{f"ec{i}": c for i, c in enumerate(missing_codes)}},
                ).fetchall()
                for sc, cl, chg, amt in e_rows:
                    cs = str(sc).strip().zfill(6)
                    lst = k_map.setdefault(cs, [])
                    if len(lst) < 20:
                        lst.append((float(cl or 0.0), float(chg or 0.0), float(amt or 0.0)))
            except Exception:
                pass

        # Live intraday quote overlay when sm_stock_current has a fresher trade_date/price
        live_px_map: dict[str, tuple[float, float]] = {}
        try:
            cur_rows = conn.execute(
                text(
                    f"SELECT stock_code, price, change_pct FROM sm_stock_current "
                    f"WHERE stock_code IN ({ph}) AND price > 0"
                ),
                {f"hc{i}": c for i, c in enumerate(codes)},
            ).fetchall()
            for sc, px, chg in cur_rows:
                live_px_map[str(sc).strip().zfill(6)] = (float(px or 0.0), float(chg or 0.0))
        except Exception:
            pass

        try:
            f_rows = conn.execute(
                text(
                    f"SELECT stock_code, main_net_inflow FROM sm_stock_capital_flow_daily "
                    f"WHERE trade_date = :d AND stock_code IN ({ph})"
                ),
                {"d": trade_date, **{f"hc{i}": c for i, c in enumerate(codes)}},
            ).fetchall()
            for sc, net in f_rows:
                flow_map[str(sc).strip().zfill(6)] = float(net or 0.0)
        except Exception:
            pass

    enriched: list[dict[str, Any]] = []
    for p in raw_positions:
        cs = str(p["stock_code"]).strip().zfill(6)
        bars = k_map.get(cs) or []
        qty = int(p.get("qty") or 0)
        cost = float(p.get("cost_price") or 0.0)
        mv = float(p.get("market_value") or 0.0)
        snap_last = float(p.get("last_price") or 0.0) or (mv / qty if (mv > 0 and qty > 0) else 0.0)
        # Prefer actual daily bar close (stock/ETF kline); else live current quote; else snapshot price. NEVER cost_price.
        if bars and bars[0][0] > 0:
            close = bars[0][0]
            chg_pct = bars[0][1]
        elif cs in live_px_map and live_px_map[cs][0] > 0:
            close, chg_pct = live_px_map[cs]
        else:
            close = snap_last
            chg_pct = 0.0
        # Compute authoritative market value from latest close * qty whenever available
        if close > 0 and qty > 0:
            mv = round(close * qty, 2)
        closes = [b[0] for b in bars if b[0] > 0]
        amts = [b[2] for b in bars if b[2] > 0]
        ma5 = sum(closes[:5]) / min(5, len(closes)) if closes else 0.0
        ma10 = sum(closes[:10]) / min(10, len(closes)) if closes else 0.0
        ma20 = sum(closes[:20]) / min(20, len(closes)) if closes else 0.0
        vol_ratio_5d = (amts[0] / (sum(amts[:5]) / len(amts[:5]))) if len(amts) >= 2 and sum(amts[:5]) > 0 else 1.0

        # Prefer exact latest bar close / cost when fresh bar exists; fallback to broker snapshot pnl_pct
        raw_pnl = p.get("pnl_pct")
        if cost > 0 and close > 0 and (bars or raw_pnl is None):
            pnl_pct = round((close / cost - 1.0) * 100.0, 2)
        elif raw_pnl is not None:
            pnl_pct = round(float(raw_pnl), 2)
        elif mv > 0 and qty > 0 and cost > 0:
            pnl_pct = round((mv / (qty * cost) - 1.0) * 100.0, 2)
        else:
            pnl_pct = 0.0

        enriched.append({
            "stock_code": cs,
            "stock_name": str(p.get("short_name") or cs),
            "industry": str(p.get("industry") or ""),
            "source": str(p.get("source") or "GUOJIN_REAL"),
            "lane": str(p.get("lane") or "real_holding"),
            "qty": qty,
            "cost_price": round(cost, 4) if cost > 0 else None,
            "market_value": round(mv, 2) if mv > 0 else None,
            "close": round(close, 4) if close > 0 else None,
            "change_pct": round(chg_pct, 2),
            "ma5": round(ma5, 4),
            "ma10": round(ma10, 4),
            "ma20": round(ma20, 4),
            "vol_ratio_5d": round(vol_ratio_5d, 2),
            "main_net_inflow": flow_map.get(cs, 0.0),
            "pnl_pct": pnl_pct,
        })
    return enriched


def build_cash_strategy(
    engine: Engine,
    market_truth: Mapping[str, Any],
    action_pool: Mapping[str, Any],
    *,
    effective_caps: Mapping[str, Any] | None = None,
    cool_off_guard: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Anti-Trap Detail 6: First-class explicit 'Empty Position = Primary Strategy' card with honest history."""
    pol = dict(market_truth.get("action_policy") or action_pool.get("action_policy") or {})
    facts = dict(market_truth.get("style_switch_facts") or {})
    items = list(action_pool.get("flat_items") or [])
    act_lvl = str(pol.get("action_level") or "LIGHT_TRIAL")
    rot_chaos = bool(facts.get("rotation_chaos"))
    hud_col = bool(facts.get("huddle_collapse"))
    is_def = bool(pol.get("is_defensive"))

    cog = dict(cool_off_guard) if isinstance(cool_off_guard, Mapping) else build_cool_off_guard(engine)
    caps = (
        dict(effective_caps)
        if isinstance(effective_caps, Mapping)
        else resolve_effective_position_caps(
            pol,
            external_gate=market_truth.get("external_gate"),
            cool_off_guard=cog,
            has_candidates=bool(items),
        )
    )
    eff_pos = int(caps.get("effective_position_cap_pct") or 0)
    eff_single = int(caps.get("effective_single_cap_pct") or 0)
    rec_cash = int(caps.get("recommended_cash_pct") if caps.get("recommended_cash_pct") is not None else max(0, 100 - eff_pos))

    is_cond_yellow = bool(str(pol.get("light") or "") == "YELLOW" and eff_pos > 0 and len(items) > 0)
    active = bool(len(items) == 0 or eff_pos == 0 or (act_lvl == "WATCH_ONLY" and not is_cond_yellow) or hud_col or (rot_chaos and is_def))
    reasons: list[str] = []
    if len(items) == 0:
        reasons.append("今日全市场无通过硬及格线的标的（宁缺毋滥）")
    if act_lvl == "WATCH_ONLY" and not is_cond_yellow:
        reasons.append("触发连续极端弱市只观察门禁（仓位上限 0%）")
    if cog.get("triggered"):
        reasons.append(f"冷静期刹车生效（生效总仓 ≤{eff_pos}% / 建议现金 ≥{rec_cash}%）")
    if rot_chaos and active:
        reasons.append("电风扇轮动无主线，追高大概率负溢价")
    if hud_col:
        reasons.append("旧抱团瓦解补跌，防接飞刀")

    # Honest avoided-drawdown summary from persisted _market_truth_daily (never fabricated)
    hist_doc = _kv_read(engine, TRUTH_DAILY_KEY) or {}
    by_d = hist_doc.get("by_date") or {}
    weak_meds: list[float] = []
    for d_doc in by_d.values():
        if not isinstance(d_doc, Mapping):
            continue
        d_pol = d_doc.get("action_policy") or {}
        d_f = d_doc.get("style_switch_facts") or {}
        d_m = d_doc.get("metrics") or {}
        if (d_pol.get("is_defensive") or d_f.get("rotation_chaos")) and d_m.get("return_median_pct") is not None:
            weak_meds.append(float(d_m["return_median_pct"]))

    if len(weak_meds) >= 5:
        avg_med = round(sum(weak_meds) / len(weak_meds), 2)
        avoided_summary = f"近 {len(weak_meds)} 个防守/电风扇日全A中位均跌 {avg_med:+.2f}%，空仓/极轻仓有效规避回撤"
    else:
        avoided_summary = f"历史空仓日样本不足/未知（已记录 {len(weak_meds)} 天 < 5），待实盘持续沉淀"

    return {
        "active": active,
        "label": (
            "空仓休息（一级策略）" if active
            else ("条件预备（09:26达标才买，不达标自动0%空仓）" if is_cond_yellow else "按纪律轻仓/正常执行")
        ),
        "recommended_cash_pct": rec_cash,
        "effective_position_cap_pct": eff_pos,
        "effective_single_cap_pct": eff_single,
        "cap_binding_source": str(caps.get("binding_source") or "action_policy"),
        "cap_binding_label": str(caps.get("binding_label") or ""),
        "reason": "；".join(reasons) if reasons else "市场存在有效风格且有达标标的",
        "avoided_drawdown_summary": avoided_summary,
    }


def _compute_weighted_holdings_pnl(holdings: Sequence[Mapping[str, Any]]) -> tuple[float | None, float, float, list[dict[str, Any]]]:
    """Compute cost/market-value weighted combined floating PnL% across merged real holdings."""
    tot_cost = 0.0
    tot_mv = 0.0
    single_stop_alerts: list[dict[str, Any]] = []
    for h in holdings:
        qty = int(h.get("qty") or 0)
        cost = float(h.get("cost_price") or 0.0)
        close = float(h.get("close") or 0.0)
        mv = float(h.get("market_value") or 0.0)
        if mv <= 0 and close > 0 and qty > 0:
            mv = close * qty
        cost_val = cost * qty if (cost > 0 and qty > 0) else 0.0
        if cost_val > 0 and mv > 0:
            tot_cost += cost_val
            tot_mv += mv
        pnl = h.get("pnl_pct")
        if pnl is not None and float(pnl) <= -8.0:
            single_stop_alerts.append({
                "stock_code": str(h.get("stock_code") or "").zfill(6),
                "stock_name": str(h.get("stock_name") or ""),
                "source": str(h.get("source") or ""),
                "pnl_pct": round(float(pnl), 2),
                "market_value": round(mv, 2),
                "verdict": "EXIT_STOP",
            })
    if tot_cost > 0 and tot_mv > 0:
        return round((tot_mv / tot_cost - 1.0) * 100.0, 2), round(tot_mv, 2), round(tot_cost, 2), single_stop_alerts
    if len(holdings) == 1 and holdings[0].get("pnl_pct") is not None:
        return round(float(holdings[0]["pnl_pct"]), 2), round(tot_mv, 2), round(tot_cost, 2), single_stop_alerts
    return None, round(tot_mv, 2), round(tot_cost, 2), single_stop_alerts


def build_cool_off_guard(
    engine: Engine,
    live_ledger: Mapping[str, Any] | None = None,
    *,
    holdings: Sequence[Mapping[str, Any]] | None = None,
    trade_date: str | None = None,
) -> dict[str, Any]:
    """Anti-Trap Detail 6: Mandatory cool-off brake after >=3 consecutive losses or >=8% combined portfolio drawdown.

    Computes market-value-weighted floating PnL% across merged real accounts (USER_MAIN_PORTFOLIO + GUOJIN_REAL)
    so a tiny test account (<1% weight) never false-locks the entire system's global position cap.
    """
    from server.engine.gj_live_broker import KEY_ORDERS, _kv_get

    with engine.connect() as conn:
        orders = _kv_get(conn, KEY_ORDERS, []) or []
        td_resolved = str(trade_date or "").strip()[:10]
        if not td_resolved and holdings is None:
            try:
                td_resolved = str(
                    conn.execute(
                        text(
                            "SELECT trade_date FROM sm_stock_kline "
                            "WHERE k_type = 1 AND adjust_type = 0 "
                            "ORDER BY trade_date DESC LIMIT 1"
                        )
                    ).scalar()
                    or ""
                )[:10]
            except Exception:
                td_resolved = _now_shanghai().date().isoformat()
    if not isinstance(orders, list):
        orders = []

    recent_pnls: list[float] = []
    for o in orders:
        if isinstance(o, dict) and o.get("realized_pnl_pct") is not None:
            try:
                recent_pnls.append(float(o["realized_pnl_pct"]))
            except (TypeError, ValueError):
                pass
    consec_losses = 0
    for p_val in recent_pnls:
        if p_val < 0:
            consec_losses += 1
        else:
            break

    from server.engine.verified_strategy import ACCOUNT_CAPITAL_YUAN

    merged_holdings = list(holdings) if holdings is not None else _load_real_holdings_enriched(engine, td_resolved or _now_shanghai().date().isoformat())
    float_pnl, tot_mv, tot_cost, single_stops = _compute_weighted_holdings_pnl(merged_holdings)
    if float_pnl is None:
        float_pnl = (live_ledger or {}).get("live_execution", {}).get("floating_pnl_pct")

    # Measure drawdown against at least the 5w account base so a tiny leftover test lot (<5k) cannot false-lock the cockpit.
    if tot_cost > 0 and tot_mv > 0:
        account_dd_pct = round((tot_mv - tot_cost) / max(tot_cost, ACCOUNT_CAPITAL_YUAN) * 100.0, 2)
    else:
        account_dd_pct = float_pnl

    triggered = bool(consec_losses >= 3 or (account_dd_pct is not None and float(account_dd_pct) <= -8.0))
    if triggered:
        parts = []
        if consec_losses >= 3:
            parts.append(f"近期连续亏损 {consec_losses} 笔")
        if account_dd_pct is not None and float(account_dd_pct) <= -8.0:
            parts.append(f"合并账户浮亏 {float(account_dd_pct):+.2f}% 触发回撤刹车线(-8%)")
        return {
            "triggered": True,
            "cap_pct": 10,
            "cool_off_days": 2,
            "consecutive_losses": consec_losses,
            "floating_pnl_pct": float_pnl,
            "account_drawdown_pct": account_dd_pct,
            "total_market_value": tot_mv,
            "total_cost_value": tot_cost,
            "holdings_count": len(merged_holdings),
            "single_stop_alerts": single_stops,
            "label": "触发连亏/回撤冷静期刹车（强制降仓 ≤10% / 休息 1–2 天防上头）",
            "reason": "；".join(parts),
        }
    single_desc = ", ".join(f"{s['stock_code']}({float(s['pnl_pct']):+.2f}%)" for s in single_stops)
    single_note = f"（注：个股 {single_desc} 仍触发单票 EXIT_STOP 红线）" if single_stops else ""
    dd_txt = f"{float(account_dd_pct):+.2f}%" if account_dd_pct is not None else "—"
    return {
        "triggered": False,
        "cap_pct": None,
        "cool_off_days": 0,
        "consecutive_losses": consec_losses,
        "floating_pnl_pct": float_pnl,
        "account_drawdown_pct": account_dd_pct,
        "total_market_value": tot_mv,
        "total_cost_value": tot_cost,
        "holdings_count": len(merged_holdings),
        "single_stop_alerts": single_stops,
        "label": "冷静期未触发（按账户基准浮盈亏正常执行）",
        "reason": f"按账户基准浮盈亏 {dd_txt}（持仓市值 ¥{tot_mv:,.0f}），未触及连亏3笔或-8%全局刹车线{single_note}",
    }


def _authoritative_policy_and_ext(
    market_truth: Mapping[str, Any] | None,
    action_pool: Mapping[str, Any] | None,
) -> tuple[dict[str, Any], Mapping[str, Any] | None]:
    mt = market_truth or {}
    ap = action_pool or {}
    if ap.get("verified_strategy_version") and isinstance(ap.get("action_policy"), Mapping):
        return dict(ap["action_policy"]), None
    return dict(mt.get("action_policy") or ap.get("action_policy") or {}), mt.get("external_gate")


def build_daily_playbook_and_postmortem(
    engine: Engine,
    market_truth: Mapping[str, Any],
    action_pool: Mapping[str, Any],
    *,
    event_stream: Mapping[str, Any] | None = None,
    holdings: Sequence[Mapping[str, Any]] = (),
    persist: bool = True,
    allow_llm: bool = False,
    force_llm: bool = False,
) -> dict[str, Any]:
    """Item 7: ① Yesterday Post-mortem -> ② Guojin Real Holdings Priority -> ③ Tomorrow A/B/C Playbook."""
    td = str(market_truth.get("trade_date") or "")
    metrics = dict(market_truth.get("metrics") or {})
    facts = dict(market_truth.get("style_switch_facts") or {})
    sent = dict(market_truth.get("sentiment") or {})
    pol, ext_gate_eff = _authoritative_policy_and_ext(market_truth, action_pool)
    mainlines = list(market_truth.get("mainlines") or [])
    unified_ml_init = _unified_mainline_names(market_truth, action_pool)
    eff_ml_count = len(unified_ml_init) if unified_ml_init else len(mainlines)
    pool_items = list(action_pool.get("flat_items") or [])

    hist_doc = _kv_read(engine, PLAYBOOK_HISTORY_KEY) or {"schema": PLAYBOOK_SCHEMA, "by_date": {}}
    by_date: dict[str, dict[str, Any]] = dict(hist_doc.get("by_date") or {})
    prior_dates = [d for d in sorted(by_date) if d < td]

    # ① Yesterday Playbook Post-mortem (zero look-ahead)
    if not prior_dates:
        postmortem: dict[str, Any] = {
            "status": "INITIAL_ESTABLISHED",
            "prev_trade_date": "",
            "matched_scenario": "NONE",
            "summary": "首次建立每日推演记忆（无昨日剧本可验尸）",
            "slaps": [],
            "rolling_memory": [],
        }
    else:
        prev_d = prior_dates[-1]
        prev_pb = dict(by_date[prev_d] or {})
        up_pct = float(metrics.get("up_coverage_pct") or 50.0)
        med_pct = float(metrics.get("return_median_pct") or 0.0)
        rot_chaos = bool(facts.get("rotation_chaos"))
        hud_col = bool(facts.get("huddle_collapse"))
        if hud_col:
            matched_sc = "B"
            match_reason = f"走入剧本 B（风格切换/抱团瓦解：红盘 {up_pct:.1f}%，旧抱团核心破5日线 {facts.get('huddle_break_ma5_ratio_pct')}%）"
        elif rot_chaos or up_pct < 38.0 or med_pct < -0.5:
            matched_sc = "C"
            match_reason = f"走入剧本 C（电风扇/缩量偏弱：红盘 {up_pct:.1f}%、中位 {med_pct:+.2f}%、核心主线 {eff_ml_count} 条）"
        else:
            matched_sc = "A"
            match_reason = f"走入剧本 A（顺势承接/修复：红盘 {up_pct:.1f}%、中位 {med_pct:+.2f}%、核心主线 {eff_ml_count} 条）"

        slaps: list[str] = []
        prev_mls = [str(m) for m in (prev_pb.get("expected_mainlines") or [])]
        today_mls = {str(m.get("name") or "") for m in mainlines} | set(unified_ml_init)
        if prev_mls and rot_chaos and eff_ml_count == 0:
            slaps.append(f"昨日预期主线({'/'.join(prev_mls[:2])})今日退化为电风扇轮动，未延续")
        elif prev_mls and not any(
            any(tok in t for tok in (m, "计算机" if ("网络" in m or "VPN" in m) else m))
            for m in prev_mls for t in today_mls
        ):
            slaps.append(f"昨日主线({'/'.join(prev_mls[:2])})今日掉出前3，板块切换偏快")
        if hud_col:
            slaps.append("旧抱团在大盘反弹日集体补跌，需严防接飞刀")

        prev_mem = list((prev_pb.get("postmortem") or {}).get("rolling_memory") or [])
        lesson = f"{td}: {matched_sc}({up_pct:.0f}%红盘)" + (f" · 教训:{slaps[0]}" if slaps else " · 符合预案")
        postmortem = {
            "status": "VERIFIED",
            "prev_trade_date": prev_d,
            "matched_scenario": matched_sc,
            "summary": match_reason,
            "slaps": slaps,
            "rolling_memory": (prev_mem + [lesson])[-5:],
        }

    # ② Guojin Real Holdings Priority Diagnosis (always before new stock candidates)
    real_holdings = list(holdings) if holdings else _load_real_holdings_enriched(engine, td)
    handoffs = evaluate_holding_handoffs(real_holdings, market_truth) if real_holdings else []
    hf_by_code = {str(h.get("stock_code") or "").zfill(6): h for h in handoffs}
    holdings_diagnosis: list[dict[str, Any]] = []
    for h in real_holdings:
        cs = str(h.get("stock_code") or "").zfill(6)
        hf = hf_by_code.get(cs)
        if hf:
            advice = str(hf.get("action") or "")
            verdict = str(hf.get("to_lane") or "HOLD")
            rule = str(hf.get("rule") or "")
        else:
            pnl = float(h.get("pnl_pct") or 0.0)
            cl, ma5 = float(h.get("close") or 0.0), float(h.get("ma5") or 0.0)
            pnl_word = "浮盈" if pnl >= 0 else "浮亏"
            if ma5 > 0 and cl >= ma5 and pnl >= 0:
                verdict, rule, advice = "HOLD_TREND", "沿5日线正常持有", f"{pnl_word} {pnl:+.2f}% 且站稳MA5({ma5:.2f})，可锁仓观察，破MA5减仓"
            elif pnl < 0:
                verdict, rule, advice = "HOLD_WATCH", "亏损防守警示", f"{pnl_word} {pnl:+.2f}%，严禁补仓死扛，次日若破承接优先反抽减仓/止损"
            else:
                verdict, rule, advice = "HOLD_WATCH", "防守观察", f"{pnl_word} {pnl:+.2f}%，严守止损线，次日若破承接优先兑现"
        holdings_diagnosis.append({
            "stock_code": cs,
            "stock_name": str(h.get("stock_name") or cs),
            "source": str(h.get("source") or "GUOJIN_REAL"),
            "account_label": "主账户持仓" if str(h.get("source") or "") == "USER_MAIN_PORTFOLIO" else ("国金QMT实盘" if str(h.get("source") or "") == "GUOJIN_REAL" else str(h.get("source") or "")),
            "qty": int(h.get("qty") or 0),
            "cost_price": h.get("cost_price"),
            "market_value": h.get("market_value"),
            "close": h.get("close"),
            "change_pct": h.get("change_pct"),
            "ma5": h.get("ma5"),
            "ma10": h.get("ma10"),
            "ma20": h.get("ma20"),
            "pnl_pct": h.get("pnl_pct"),
            "verdict": verdict,
            "rule": rule,
            "advice": advice,
        })

    # ③ Tomorrow A/B/C Playbook & 09:26 Matching Conditions (strictly referencing single effective_caps)
    cool_off_guard = build_cool_off_guard(engine, holdings=real_holdings, trade_date=td)
    effective_caps = resolve_effective_position_caps(
        pol,
        external_gate=ext_gate_eff,
        cool_off_guard=cool_off_guard,
        has_candidates=bool(pool_items),
    )
    pos_cap = int(effective_caps["effective_position_cap_pct"])
    single_cap = int(effective_caps["effective_single_cap_pct"])
    bind_lbl = str(effective_caps.get("binding_label") or "")
    bind_suffix = f" · {bind_lbl}封顶" if bind_lbl else ""
    active_styles = list(pol.get("active_styles") or action_pool.get("active_styles") or [])
    p0_p1_titles = [
        str(e.get("title") or "")[:45]
        for e in ((event_stream or {}).get("events") or [])
        if e.get("priority") in {"P0_CRITICAL", "P1_HIGH"}
    ][:2]
    top_watch = [f"{x['stock_code']} {x['stock_name']}({x['lane_name']}·{x.get('volume_price_tag', '量价均衡')})" for x in pool_items[:4]]
    cat_watch = [
        f"{x['stock_code']} {x['stock_name']}"
        for x in pool_items
        if x.get("premarket_adjustment") in {"ADDED_CATALYST", "ADDED_RESONANCE", "BOOSTED"}
    ][:3]
    ml_names = [str(m.get("name") or "") for m in mainlines[:3]]

    from server.engine.market_events import build_global_macro_panorama
    from server.engine.strategy_evolution import compute_scenario_probabilities, evaluate_and_evolve_daily

    ev_doc = dict(event_stream or {})
    all_evs = list(ev_doc.get("events") or [])
    dom_evs = list(ev_doc.get("domestic_events") or [e for e in all_evs if e.get("region") != "GLOBAL"])[:4]
    glob_evs = list(ev_doc.get("global_events") or [e for e in all_evs if e.get("region") == "GLOBAL"])[:4]
    glob_pan = dict(ev_doc.get("global_macro_panorama") or build_global_macro_panorama(engine))
    _attach_overseas_warnings_to_pool(action_pool, glob_pan)
    unified_ml_names = _unified_mainline_names(market_truth, action_pool)
    ml_names = unified_ml_names[:3] or ml_names

    scenario_probabilities = compute_scenario_probabilities(
        cycle=str(sent.get("cycle") or ""),
        metrics=metrics,
        facts=facts,
        mainlines_count=len(unified_ml_names) or len(mainlines),
        history_by_date=by_date,
        global_macro_tilt=str(glob_pan.get("tilt") or "NEUTRAL"),
    )
    scenarios = _build_playbook_scenarios(
        effective_caps=effective_caps,
        ml_names=ml_names,
        top_watch=top_watch,
        cat_watch=cat_watch,
        p0_p1_titles=p0_p1_titles,
        scenario_probs=scenario_probabilities,
    )

    existing_llm_note = str(((by_date.get(td) or {}).get("llm_note") or "")).strip()
    llm_note = existing_llm_note
    if allow_llm and (force_llm or not existing_llm_note):
        try:
            from server.engine.ai_copilot import generate_local_llm_text

            vdec_ctx = action_pool.get("decision") if isinstance(action_pool, Mapping) else None
            ov_warns = [
                f"{x.get('stock_name')}:{x.get('overseas_warning')}"
                for x in (action_pool.get("flat_items") or [])
                if isinstance(x, Mapping) and x.get("overseas_warning")
            ][:3]
            note_ctx = {
                "trade_date": td,
                "cycle": sent.get("cycle"),
                "non_st_zt_dt": f"{metrics.get('non_st_limit_up_count', '-')}/{metrics.get('non_st_limit_down_count', '-')}",
                "up_ratio_pct": metrics.get("up_coverage_pct"),
                "decision_light": (vdec_ctx or {}).get("light") or gate.get("light"),
                "decision_headline": (vdec_ctx or {}).get("headline") or gate.get("headline"),
                "decision_reasons": list((vdec_ctx or {}).get("reasons") or [])[:2],
                "pos_cap_pct": pos_cap,
                "mainlines": ml_names[:3],
                "overseas_warnings": ov_warns,
                "holdings": [
                    {"code": h.get("stock_code"), "name": h.get("stock_name"), "pnl_pct": h.get("pnl_pct"), "rule": h.get("rule")}
                    for h in holdings_diagnosis[:4]
                ],
                "postmortem": postmortem.get("summary") or "",
            }
            fresh_note, _src, _mdl = generate_local_llm_text(
                "根据以下统一的看盘与选股决策摘要，用 2 句大白话写明日最关键的执行纪律（严格与 decision_light/decision_headline 一致，不得自相矛盾，总字数≤95字，严禁编造数字）：\n"
                + json.dumps(note_ctx, ensure_ascii=False),
                system_instruction="你是 A 股首席风控与交易官，语言犀利、看盘与选股必须严丝合缝。",
                timeout_sec=25,
            )
            if str(fresh_note or "").strip():
                llm_note = str(fresh_note).strip()
        except Exception:
            llm_note = existing_llm_note
    cash_strategy = build_cash_strategy(
        engine, market_truth, action_pool, effective_caps=effective_caps, cool_off_guard=cool_off_guard
    )
    news_panorama = {
        "domestic_catalysts": [
            {"title": str(e.get("title") or "")[:90], "direction": e.get("direction_label"), "reaction": e.get("market_reaction")}
            for e in dom_evs
        ],
        "global_events": [
            {"title": str(e.get("title") or "")[:90], "direction": e.get("direction_label"), "a_share_mapping": e.get("global_a_share_mapping") or []}
            for e in glob_evs
        ],
        "global_macro_mapping": glob_pan,
    }
    playbook_doc = {
        "schema": PLAYBOOK_SCHEMA,
        "trade_date": td,
        "updated_at": _now_shanghai().strftime("%Y-%m-%d %H:%M:%S"),
        "source": "ai_enhanced" if llm_note else "deterministic_facts",
        "cycle": sent.get("cycle"),
        "active_styles": active_styles,
        "expected_mainlines": ml_names,
        "effective_position_cap_pct": pos_cap,
        "effective_single_cap_pct": single_cap,
        "cap_binding_source": effective_caps["binding_source"],
        "cap_binding_label": bind_lbl,
        "effective_caps": effective_caps,
        "postmortem": postmortem,
        "real_holdings_diagnosis": holdings_diagnosis,
        "scenarios": scenarios,
        "scenario_probabilities": scenario_probabilities,
        "news_panorama": news_panorama,
        "cash_strategy": cash_strategy,
        "cool_off_guard": cool_off_guard,
        "intraday_time_windows": [dict(w) for w in INTRADAY_TIME_WINDOWS],
        "llm_note": llm_note,
    }
    if persist and td:
        by_date[td] = playbook_doc
        trimmed = {k: by_date[k] for k in sorted(by_date)[-MAX_PLAYBOOK_DAYS:]}
        _kv_write(engine, PLAYBOOK_HISTORY_KEY, {"schema": PLAYBOOK_SCHEMA, "updated_at": playbook_doc["updated_at"], "by_date": trimmed}, updated_by="daily_playbook")
        try:
            evaluate_and_evolve_daily(engine, td, persist=True)
        except Exception:
            pass
    return playbook_doc


def _build_playbook_scenarios(
    *,
    effective_caps: Mapping[str, Any],
    ml_names: Sequence[str],
    top_watch: Sequence[str],
    cat_watch: Sequence[str],
    p0_p1_titles: Sequence[str],
    scenario_probs: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    pos_cap = int(effective_caps.get("effective_position_cap_pct") or 0)
    single_cap = int(effective_caps.get("effective_single_cap_pct") or 0)
    bind_lbl = str(effective_caps.get("binding_label") or "")
    bind_note = f" · {bind_lbl}生效" if bind_lbl else ""
    def_cap = min(pos_cap, 10)
    probs = (scenario_probs or {}).get("probs") or {}
    roles = (scenario_probs or {}).get("roles") or {}
    cal_lbl = str((scenario_probs or {}).get("calibration_label") or "")
    sample_cnt = int((scenario_probs or {}).get("sample_count") or 0)

    def _sc_title(sc_id: str, base: str) -> str:
        p = probs.get(sc_id)
        role = roles.get(sc_id)
        if p is not None and role:
            return f"剧本 {sc_id}（{role} · {p}%）｜{base}"
        return f"剧本 {sc_id}｜{base}"

    a_action = (
        f"当前生效总仓上限 0%（{bind_lbl or '只观察/空仓'}），不开新仓，仅跟踪观察 09:26 竞价强弱"
        if pos_cap <= 0
        else f"按 09:26 竞价绿灯标的执行（生效总仓 ≤{pos_cap}% / 单票 ≤{single_cap}%{bind_note}），剔除过度一致高开与破位弱股"
    )
    b_action = (
        f"旧抱团只卖不买严防接飞刀；当前生效上限 0%（{bind_lbl or '只观察'}），暂不开新仓"
        if single_cap <= 0
        else f"旧抱团只卖不买严防接飞刀；仅轻仓切入 08:30 催化增补或低位首启承接标的（单票 ≤{single_cap}%，总仓 ≤{pos_cap}%）"
    )
    c_action = (
        "管住手不开新仓（所有条件预备池自动作废，总仓 0%），优先按纪律处理现有持仓止损与兑现，绝不硬凑单"
        if def_cap <= 0 or str((scenario_probs or {}).get("primary_id") or "") == "C"
        else f"管住手不开新仓（或极轻试错总仓 ≤{def_cap}% 仅观察），优先按纪律处理现有持仓止损与兑现，绝不硬凑单"
    )
    return [
        {
            "id": "A",
            "title": _sc_title("A", "顺势发酵 / 强承接"),
            "probability_pct": probs.get("A"),
            "role_tag": roles.get("A") or "",
            "calibration_label": cal_lbl,
            "sample_count": sample_cnt,
            "match_0926": f"09:26 竞价红盘 50%~85%（防≥85%高潮低走）、涨停溢价为正，且{'/'.join(ml_names) if ml_names else '备选核心'}高开 +0.8%~+3.5% 承接放量",
            "action": a_action,
            "watch_targets": list(top_watch[:3]) or ["当前活水池无达标标的，等待09:26新信号"],
        },
        {
            "id": "B",
            "title": _sc_title("B", "风格切换 / 抱团瓦解切新方向"),
            "probability_pct": probs.get("B"),
            "role_tag": roles.get("B") or "",
            "calibration_label": cal_lbl,
            "sample_count": sample_cnt,
            "match_0926": "09:26 大盘普反 ≥55% 同时旧高位抱团集体低开破位，或隔夜新催化方向竞价放量领涨",
            "action": b_action,
            "watch_targets": list(cat_watch) or list(top_watch[-2:]) or (list(p0_p1_titles) or ["关注08:30盘前催化增补"]),
        },
        {
            "id": "C",
            "title": _sc_title("C", "电风扇缩量 / 不及预期管住手"),
            "probability_pct": probs.get("C"),
            "role_tag": roles.get("C") or "",
            "calibration_label": cal_lbl,
            "sample_count": sample_cnt,
            "match_0926": "09:26 竞价红盘 <35% 或昨强板块批量低开无承接、量能明显萎缩",
            "action": c_action,
            "watch_targets": ["空仓防守 / 仅处理现有持仓"],
        },
    ]


_OVERSEAS_INDUSTRY_LINKS: dict[str, tuple[str, ...]] = {
    "半导体": ("电子", "计算机", "通信"),
    "AI算力": ("计算机", "通信", "电子"),
    "光模块": ("通信", "电子", "计算机"),
    "新能源车": ("汽车", "电力设备", "基础化工"),
    "智能驾驶": ("汽车", "电子"),
    "锂电": ("电力设备", "基础化工", "有色金属"),
    "黄金": ("有色金属",),
    "贵金属": ("有色金属",),
    "油气开采": ("石油石化", "基础化工"),
    "医药": ("医药生物",),
}


def _attach_overseas_warnings_to_pool(pool: Mapping[str, Any] | None, glob_pan: Mapping[str, Any] | None) -> None:
    """Link global bearish macro mappings directly onto matching candidate cards so market view & picks stay coherent."""
    if not isinstance(pool, dict) or not isinstance(glob_pan, Mapping):
        return
    bear_signals = [
        s for s in (glob_pan.get("signals") or [])
        if isinstance(s, Mapping) and str(s.get("direction") or "").upper() == "BEARISH"
    ]
    if not bear_signals:
        return

    def _warn_for(it: dict[str, Any]) -> None:
        ind = str(it.get("industry") or "").strip()
        if not ind:
            return
        hits: list[str] = []
        for sig in bear_signals:
            mapped = list(sig.get("a_share_sectors") or [])
            matched = False
            for ms in mapped:
                if ind in ms or ms in ind or ind in _OVERSEAS_INDUSTRY_LINKS.get(ms, ()):
                    matched = True
                    break
            if matched:
                hits.append(f"{sig.get('name', '外盘')} {float(sig.get('change_pct') or 0):+.2f}%")
        if hits:
            it["overseas_warning"] = f"⚠️ 外盘承压({' / '.join(hits[:2])})：明早防低开破位，仅认 09:26 承接转强"

    for it in (pool.get("flat_items") or []):
        if isinstance(it, dict):
            _warn_for(it)
    for lane_items in (pool.get("lanes") or {}).values():
        for it in (lane_items or []):
            if isinstance(it, dict):
                _warn_for(it)


def _unified_mainline_names(market_truth: Mapping[str, Any] | None, action_pool: Mapping[str, Any] | None) -> list[str]:
    """Merge concept mainlines + verified 20d core sectors + ZT hot clusters into one consistent mainline list."""
    names: list[str] = []
    for m in ((market_truth or {}).get("mainlines") or []):
        nm = str(m.get("name") or "").strip()
        if nm and nm not in names:
            names.append(nm)
    radar = ((action_pool or {}).get("mainline_radar") or {}) if isinstance(action_pool, Mapping) else {}
    for s in (radar.get("sectors") or []):
        nm = str(s.get("industry") or "").strip()
        if nm and nm not in names:
            names.append(nm)
    for hc in (radar.get("hot_clusters") or [])[:2]:
        nm = str(hc.get("concept_name") or "").strip()
        if nm and nm not in names:
            names.append(nm)
    return names


def _align_truth_with_verified_pool(
    truth: dict[str, Any],
    pool: Mapping[str, Any] | None,
    effective_caps: Mapping[str, Any],
) -> None:
    """Enforce single-source-of-truth across market_truth and verified Plan B pool (eliminates split-brain banners/reasons)."""
    if not isinstance(truth, dict):
        return
    truth["action_policy"] = apply_effective_caps_to_policy(truth.get("action_policy"), effective_caps)
    if isinstance(pool, Mapping) and pool.get("verified_strategy_version") and isinstance(pool.get("decision"), Mapping):
        vdec = pool["decision"]
        vpol = pool.get("action_policy") or {}
        v_no_trade = (str(vdec.get("status") or "").upper() != "TRADE") or int(effective_caps["effective_position_cap_pct"]) <= 0
        v_light = str(vdec.get("light") or ("GREEN" if not v_no_trade else "YELLOW"))
        v_headline = str(vdec.get("headline") or "")
        v_label = str(vpol.get("action_label") or vdec.get("regime_label") or ("空仓等待" if v_no_trade else "5万纯股主仓"))
        v_reasons = [str(r) for r in (vdec.get("reasons") or []) if str(r).strip()]
        active_lanes = list(pool.get("active_styles") or [])
        dormant_lanes = list(pool.get("dormant_styles") or [])
        if isinstance(truth.get("action_policy"), dict):
            truth["action_policy"]["action_level"] = "WATCH_ONLY" if (v_no_trade or v_light == "YELLOW") else "EXECUTABLE"
            truth["action_policy"]["action_label"] = v_label
            truth["action_policy"]["no_trade"] = v_no_trade
            truth["action_policy"]["light"] = v_light
            if v_reasons:
                truth["action_policy"]["reasons"] = v_reasons
        if isinstance(truth.get("no_trade_gate"), dict):
            truth["no_trade_gate"]["no_trade"] = v_no_trade
            truth["no_trade_gate"]["light"] = v_light
            if v_headline:
                truth["no_trade_gate"]["headline"] = v_headline
            truth["no_trade_gate"]["action_label"] = v_label
            if v_reasons:
                truth["no_trade_gate"]["reasons"] = v_reasons
            truth["no_trade_gate"]["allowed_lanes"] = active_lanes
            truth["no_trade_gate"]["frozen_lanes"] = dormant_lanes
            if v_headline:
                truth["no_trade_gate"]["style_mix_label"] = v_headline
        # Sync unified mainline summary and rotation label when concept mainlines were empty but verified radar found active themes
        u_names = _unified_mainline_names(truth, pool)
        if not (truth.get("mainlines") or []) and u_names:
            truth["mainline_summary"] = "、".join(u_names[:3]) + "（盘面核心主线/涨停梯队共振）"
        if u_names and isinstance(truth.get("style_switch_facts"), dict) and truth["style_switch_facts"].get("rotation_chaos"):
            truth["style_switch_facts"]["rotation_label"] = "电风扇轮动 · 仅局部主线抱团（切忌追后排杂毛）"
    if isinstance(truth.get("no_trade_gate"), dict):
        truth["no_trade_gate"]["position_cap_pct"] = int(effective_caps["effective_position_cap_pct"])
        truth["no_trade_gate"]["single_stock_cap_pct"] = float(effective_caps["effective_single_cap_pct"])


def _sync_pool_effective_caps(pool: dict[str, Any], effective_caps: Mapping[str, Any]) -> None:
    """Propagate single authoritative effective_caps to pool header, lanes, and every candidate execution_plan."""
    eff_pos = int(effective_caps.get("effective_position_cap_pct") or 0)
    eff_single = int(effective_caps.get("effective_single_cap_pct") or 0)
    pool["action_policy"] = apply_effective_caps_to_policy(pool.get("action_policy"), effective_caps)
    pool["position_cap_pct"] = eff_pos
    pool["single_stock_cap_pct"] = eff_single
    pool["effective_position_cap_pct"] = eff_pos
    pool["effective_single_cap_pct"] = eff_single
    pool["cap_binding_source"] = str(effective_caps.get("binding_source") or "action_policy")
    pool["cap_binding_label"] = str(effective_caps.get("binding_label") or "")
    pool["effective_caps"] = dict(effective_caps)

    def _sync_item(it: dict[str, Any]) -> None:
        vp = it.get("verified_plan") if isinstance(it.get("verified_plan"), Mapping) else {}
        slot_w = int(round(float(vp.get("slot_weight_pct") or it.get("slot_weight_pct") or eff_single)))
        item_single = min(eff_single, slot_w) if eff_single > 0 else 0
        it["position_cap_pct"] = eff_pos
        it["single_stock_cap_pct"] = item_single
        it["effective_position_cap_pct"] = eff_pos
        it["effective_single_cap_pct"] = item_single
        if isinstance(it.get("execution_plan"), Mapping):
            it["execution_plan"] = apply_effective_caps_to_execution_plan(it.get("execution_plan"), effective_caps)

    for it in (pool.get("flat_items") or []):
        if isinstance(it, dict):
            _sync_item(it)
    for lane_items in (pool.get("lanes") or {}).values():
        for it in (lane_items or []):
            if isinstance(it, dict):
                _sync_item(it)


def build_live_vs_pool_ledger(
    engine: Engine,
    scorecard: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Item 9: Minimal side-by-side comparison of system pool scorecard vs Guojin real account/orders."""
    from server.engine.gj_live_broker import KEY_ORDERS, KEY_SNAPSHOT, _kv_get

    sc = dict(scorecard or load_scorecard(engine) or {})
    with engine.connect() as conn:
        snap = _kv_get(conn, KEY_SNAPSHOT, {}) or {}
        orders = _kv_get(conn, KEY_ORDERS, []) or []
    if not isinstance(orders, list):
        orders = []

    positions = [p for p in (snap.get("positions") or []) if int(p.get("qty") or 0) > 0] if isinstance(snap, dict) else []
    filled_orders = [
        o for o in orders
        if isinstance(o, dict) and str(o.get("status") or "").upper() in {"FILLED", "PARTIAL_FILLED", "SUBMITTED_FILLED", "DONE"}
    ]

    # Also check imported/bookkept real trade rows in st_trade_flow (strictly excluding simulation rows)
    statement_trades = 0
    try:
        with engine.connect() as conn:
            statement_trades = int(
                conn.execute(
                    text(
                        "SELECT COUNT(*) FROM st_trade_flow "
                        "WHERE COALESCE(source, '') != 'simulation' "
                        "AND (trade_mode IN ('LIVE', 'REAL', 'GUOJIN', 'manual_bookkeeping') "
                        "     OR source IN ('watchlist', 'broker_import'))"
                    )
                ).scalar()
                or 0
            )
    except Exception:
        statement_trades = 0

    total_real_trades = len(filled_orders) + statement_trades
    merged_real = _load_real_holdings_enriched(engine, str(sc.get("as_of_date") or _now_shanghai().date().isoformat()))
    float_pnl_pct, total_mkt_val, total_cost_val, _ = _compute_weighted_holdings_pnl(merged_real)
    active_pos_cnt = len(merged_real) if merged_real else len(positions)

    pool_lanes_summary: dict[str, Any] = {}
    for k in ("short_term", "swing", "main_wave", "mainline"):
        row = (sc.get("lanes") or {}).get(k) or {}
        h1 = ((row.get("horizons") or {}).get("1d") or {}).get("fillable") or {}
        h5 = ((row.get("horizons") or {}).get("5d") or {}).get("fillable") or {}
        pool_lanes_summary[k] = {
            "lane_name": LANE_META[k]["name"],
            "evaluated": int(row.get("evaluated") or 0),
            "1d_fillable_avg_pct": h1.get("avg_pct"),
            "5d_fillable_avg_pct": h5.get("avg_pct"),
            "5d_win_rate_pct": h5.get("win_rate_pct"),
            "status": h5.get("status") or "未知(样本不足<10)",
        }

    live_status = "READY" if total_real_trades >= 5 else "INSUFFICIENT_SAMPLE"
    live_note = (
        f"同期实盘已核对成交 {total_real_trades} 笔，合并持仓 {active_pos_cnt} 只（总市值 ¥{total_mkt_val:,.0f}）"
        if live_status == "READY"
        else f"实盘样本不足/未知（已同步实盘成交 {total_real_trades} 笔 < 5，合并持仓 {active_pos_cnt} 只，总市值 ¥{total_mkt_val:,.0f}），绝不伪造归因"
    )
    return {
        "schema": "probiga.live-vs-pool-ledger.v1",
        "as_of_date": str(sc.get("as_of_date") or ""),
        "system_pool": {
            "pool_days_recorded": int(sc.get("pool_days_recorded") or 0),
            "entry_basis": sc.get("entry_basis", "T+1开盘买入（可成交口径）"),
            "lanes": pool_lanes_summary,
        },
        "live_execution": {
            "status": live_status,
            "real_filled_trades": total_real_trades,
            "active_positions_count": active_pos_cnt,
            "total_market_value": total_mkt_val,
            "total_cost_value": total_cost_val,
            "floating_pnl_pct": float_pnl_pct,
            "realized_win_rate_pct": None if live_status != "READY" else None,
            "note": live_note,
        },
    }


def _fmt_mainlines(mainlines: Sequence[Mapping[str, Any]], summary: str) -> list[str]:
    if not mainlines:
        return [f"- **唯一主线**：{summary or '今日无明确主线（电风扇轮动）'}"]
    lines = [f"- **唯一主线 Top {len(mainlines)}**：{summary}"]
    for m in mainlines[:3]:
        lds = "、".join(f"{x['stock_name']}({x['change_pct']:+.1f}%)" for x in (m.get("leaders") or [])[:2]) or "—"
        mids = "、".join(f"{x['stock_name']}" for x in (m.get("mid_caps") or [])[:2]) or "—"
        lines.append(
            f"  - **{m['name']}**（`{m['stage_label']}` · 今日 `{m['change_pct']:+.2f}%` · 涨停 `{m['limit_up_count']}` 家 · 5日持续 `{m['persistence_5d']}天`）：龙头 {lds}｜中军 {mids}"
        )
    return lines


def _fmt_four_lanes(
    pool: Mapping[str, Any],
    *,
    include_auction: bool = False,
    effective_caps: Mapping[str, Any] | None = None,
) -> list[str]:
    ed_lbl = "08:30 盘前版" if str(pool.get("edition") or "") == "premarket" else "18:15 盘后版"
    cutoff = str(pool.get("data_cutoff_at") or "")
    ver = str(pool.get("verified_strategy_version") or "")
    decision = pool.get("decision") or {}
    pm_ctx = pool.get("premarket_context") or {}
    radar = pool.get("mainline_radar") or {}
    etf_wallet = pool.get("etf_trend_wallet") or {}
    flow_cov = pool.get("flow_coverage")

    if ver:
        lines = [f"### Plan B 5万纯股极简操作名单（{ed_lbl} · 版本 `{ver}` · 最多2只 · 零ETF）"]
        if decision.get("headline"):
            lines.append(f"- **今日股票结论**：{decision['headline']}")
        lines.append(
            "- **5万资金分配**：最多同时拿 `2` 只纯股（零ETF）｜"
            "🔥 **S级重拳出击**（国内主线单只≤60%=`3.0万`·5日净流≥8%+1分钟主动领涨·09:26红开50%~85%·-5%硬止损/+7.5%卖一半提保本/MA5→MA10）＋ "
            "⚡ **A级小仓解痒·首阴低吸**（单只≤20%=`1.0万`·**严禁亏损补仓**·跌停≤15且昨涨停均涨≥+1.5%·昨涨停缩量收阴站5日线·09:26平/低开[-3%,+1%]·-4%止损/+7%止盈/T+1 10:30弱切/T+2 14:50清）"
        )
        data_parts: list[str] = []
        if flow_cov is not None:
            data_parts.append(f"资金流覆盖 `{flow_cov}` 只")
        if pm_ctx.get("overseas_status") == "MISSING":
            data_parts.append("⚠️ **今日外盘数据缺失**（里应外合与外盘避雷今天不可用）")
        elif pm_ctx.get("overseas_status") == "READY":
            bear_s = list(pm_ctx.get("global_bearish_sectors") or [])
            bull_s = list(pm_ctx.get("global_bullish_sectors") or [])
            data_parts.append(
                f"外盘已采（{pm_ctx.get('overseas_captured_at', '')[11:16]}）"
                + (f"｜共振候选板块：{'/'.join(bull_s[:3])}" if bull_s else "")
                + (f"｜外盘大跌避雷：{'/'.join(bear_s[:3])}" if bear_s else "")
            )
        if data_parts:
            lines.append(f"- **数据状态**：{'｜'.join(data_parts)}")
        if pool.get("status") == "WAITING_DATA":
            lines.append(f"- ⏳ {pool.get('reason') or '资金流尚未写全，等待写全后再出名单'}")
            return lines
        items = list(pool.get("flat_items") or [])
        if not items:
            lines.append("- 今日无达标股票，拿稳现金空仓休息。")
        else:
            for it in items:
                vp = it.get("verified_plan") or {}
                dn = it.get("drive_nature") if isinstance(it.get("drive_nature"), Mapping) else None
                dn_txt = f"｜`{dn['label']}`({dn.get('reason', '')})" if (dn and dn.get("label")) else ""
                ov_txt = f"｜{it['overseas_warning']}" if it.get("overseas_warning") else ""
                auc = ""
                if include_auction and it.get("auction_status"):
                    auc = f"｜09:26：`{it['auction_status']}` {it.get('auction_note', '')}"
                tier_tag = f"{vp['tier_badge']} · " if vp.get("tier_badge") else ""
                lines.append(
                    f"  - `{it['stock_code']} {it['stock_name']}`（{it.get('industry') or '—'}）"
                    f"**【{tier_tag}{vp.get('strategy_label') or it.get('strategy_label') or '主战'} · {vp.get('rank_label') or ''}】**"
                    f" 收 `{it.get('close')}` ({float(it.get('change_pct') or 0):+.1f}%){dn_txt}{ov_txt}"
                    f"｜{vp.get('buy_instruction') or it.get('entry_rule') or ''}"
                    f"｜止损参考 `{vp.get('stop_price') or it.get('stop_price')}`（最多亏约 `{int(round(float(vp.get('max_loss_yuan') or 0)))}` 元）"
                    f"｜{vp.get('sell_instruction') or ''}{auc}"
                )
        dropped_fl = list(pool.get("dropped_followers") or [])
        if dropped_fl:
            df_txt = "、".join(f"{x['stock_code']}{x['stock_name']}({x.get('drive_label', '跟风')})" for x in dropped_fl[:5])
            lines.append(f"- **已硬剔除早盘弱势跟风杂毛**：{df_txt}（只留主动核心，不拿后排跟风凑数）")
        removed_items = list(pool.get("removed_items") or [])
        if removed_items:
            rm_txt = "、".join(f"{x['stock_code']}{x['stock_name']}" for x in removed_items[:5])
            lines.append(f"- **08:30 盘前剔除**（公告/外盘大跌避雷）：{rm_txt}")
        if etf_wallet.get("status") == "READY" and etf_wallet.get("items"):
            from server.engine.verified_strategy import attach_etf_real_holdings_diff
            ew_view = (
                etf_wallet
                if "rebalance_status_label" in etf_wallet
                else attach_etf_real_holdings_diff(etf_wallet, None, trade_date=str(pool.get("trade_date") or ""))
            )
            diff_parts = [
                f"{it['name']}({it['shares']}股｜{it.get('delta_action', '')})"
                for it in (ew_view.get("items") or [])
                if it.get("shares") or it.get("held_shares")
            ]
            reb_tag = f"｜{ew_view['rebalance_status_label']}" if ew_view.get("rebalance_status_label") else ""
            lines.append(
                f"- **稳健趋势ETF底仓（30% · 1.5万 · 月初调仓）**：{' ＋ '.join(diff_parts) or ew_view.get('summary') or ''}"
                f"（余现金约 `{int(round(float(ew_view.get('residual_cash_yuan') or 0)))}` 元{reb_tag}）"
            )
        if radar.get("label"):
            s_names = "；".join(
                f"{s['industry']}({s['core_count']}只：{'/'.join(s.get('sample_names') or [])})"
                for s in (radar.get("sectors") or [])[:2]
            )
            lines.append(f"- **热点抱团观察雷达（仅观察·不入买点）**：{radar['label']}" + (f" → {s_names}" if s_names else ""))
            for hc in (radar.get("hot_clusters") or [])[:3]:
                rel = f"（关联:{'/'.join(hc.get('related_tags') or [])}）" if hc.get("related_tags") else ""
                lds = "、".join(
                    f"{x['stock_name']}({x['change_pct']:+.1f}%/{x['net_inflow_yi']:+.1f}亿)"
                    for x in (hc.get("leaders") or [])[:3]
                )
                n_txt = f"｜催化：{(hc.get('news') or [{}])[0].get('title', '')}" if hc.get("news") else ""
                lines.append(
                    f"  - 🔥 `{hc['concept_name']}`{rel} 板块中位 `{float(hc.get('median_change_pct') or 0):+.1f}%`"
                    f"｜涨停 `{hc['zt_count']}` 只｜正流入 `{hc['inflow_yi']}亿`｜前排：{lds}{n_txt}"
                )
            hl_news = list(radar.get("domestic_news_highlights") or [])
            if hl_news:
                lines.append("  - 📰 盘后/周末国内快讯：" + "；".join(f"{x['title']}" for x in hl_news[:3]))
            lines.append("  - ⚠️ 仅观察不追高（2026样本外：涨停+利好次日追高大面率35.7%）。")
        return lines

    lanes = pool.get("lanes") or {}
    notes = pool.get("lane_notes") or {}
    pol = pool.get("action_policy") or {}
    caps = dict(effective_caps or pool.get("effective_caps") or resolve_effective_position_caps(pol, has_candidates=bool(pool.get("flat_items"))))
    eff_pos = int(caps.get("effective_position_cap_pct") or 0)
    eff_single = int(caps.get("effective_single_cap_pct") or 0)
    bind_lbl = str(caps.get("binding_label") or "")
    act_lbl = str(pol.get("action_label") or "")
    bind_txt = f"({bind_lbl})" if bind_lbl and bind_lbl != act_lbl else ""
    cap_txt = f"｜行动 `{act_lbl}` 生效总仓 `≤{eff_pos}%` 单票 `≤{eff_single}%`{bind_txt}" if (act_lbl or bind_lbl) else ""
    cutoff_txt = f" · 截止 `{cutoff}`" if cutoff else ""
    lines = [f"### 唯一活水备选池（{ed_lbl}{cutoff_txt}{cap_txt} · 待 09:26 竞价拍板）"]
    active_st = list(pool.get("active_styles") or [])
    dormant_st = list(pool.get("dormant_styles") or [])
    if active_st:
        act_cn = "、".join(LANE_META[k]["name"] for k in active_st if k in LANE_META)
        dorm_cn = "、".join(LANE_META[k]["name"] for k in dormant_st if k in LANE_META) or "无"
        lines.append(f"- **市场有效风格**：`{act_cn}`｜**自动休眠**：`{dorm_cn}`｜**精选总数**：`{len(pool.get('flat_items') or [])}` 只（0–8只宁缺毋滥）")
    for key in ("short_term", "swing", "main_wave", "mainline"):
        name = LANE_META[key]["name"]
        items = list(lanes.get(key) or [])
        note = notes.get(key) or ""
        if not items:
            lines.append(f"- **{name}**：空（{note or '休眠/未达硬及格线'}）")
            continue
        lines.append(f"- **{name}**（{note}）：")
        for it in items[:4]:
            auc = ""
            if include_auction:
                auc = f" · 竞价 `{it.get('auction_status')}`（{it.get('auction_note', '')}）"
            watch_tag = " [仅观察]" if it.get("watch_only") else ""
            rr_txt = f" · 盈亏比 `{it.get('risk_reward_ratio')}:1`" if it.get("risk_reward_ratio") else ""
            pm_tag = f" [{it['premarket_adjustment']}]" if it.get("premarket_adjustment") and it.get("premarket_adjustment") != "UNCHANGED" else ""
            vp_txt = f" · `{it.get('volume_price_tag', '量价均衡')}`" if it.get("volume_price_tag") else ""
            lines.append(
                f"  - `{it['stock_code']} {it['stock_name']}`{watch_tag}{pm_tag} 分 `{it.get('score', '-')}` 收 `{it['close']}` ({it['change_pct']:+.1f}%){vp_txt} · {it['role']} · 止损 `{it.get('stop_loss_price', it['hard_stop_price'])}`{rr_txt}{auc}"
            )
    return lines


def render_battle_chain_markdown(
    window: str,
    *,
    market_truth: Mapping[str, Any],
    event_stream: Mapping[str, Any] | None = None,
    action_pool: Mapping[str, Any] | None = None,
    scorecard: Mapping[str, Any] | None = None,
    handoffs: Sequence[Mapping[str, Any]] = (),
    daily_playbook: Mapping[str, Any] | None = None,
    live_ledger: Mapping[str, Any] | None = None,
    self_review: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Render deterministic Markdown + content hash shared by Web and WeCom."""
    if window not in VALID_WINDOWS:
        raise ValueError(f"unsupported battle chain window: {window}")

    td = str(market_truth.get("trade_date") or "")
    sent = market_truth.get("sentiment") or {}
    gate = market_truth.get("no_trade_gate") or {}
    metrics = market_truth.get("metrics") or {}
    facts = market_truth.get("style_switch_facts") or {}
    mainlines = list(market_truth.get("mainlines") or [])
    events = list((event_stream or {}).get("events") or [])
    pool = action_pool or {}

    light_icon = {"RED": "🔴", "YELLOW": "🟡", "GREEN": "🟢"}.get(str(gate.get("light") or "YELLOW"), "🟡")
    app_td = str(market_truth.get("applicable_trade_date") or "")
    date_span = f"依据收盘 {td} → 适用 {app_td}" if app_td else td
    title = f"{WINDOW_TITLES[window]}｜{date_span}"
    lines: list[str] = [title, ""]

    # Single authoritative effective cap for banner, pool header, and scenarios
    base_pol_r, ext_gate_r = _authoritative_policy_and_ext(market_truth, pool)
    eff_caps = (
        dict((daily_playbook or {}).get("effective_caps") or {})
        or dict(pool.get("effective_caps") or {})
        or resolve_effective_position_caps(
            base_pol_r,
            external_gate=ext_gate_r,
            cool_off_guard=(daily_playbook or {}).get("cool_off_guard"),
            has_candidates=bool(pool.get("flat_items")) if pool else None,
        )
    )
    eff_pos = int(eff_caps.get("effective_position_cap_pct") or 0)
    eff_single = int(eff_caps.get("effective_single_cap_pct") or 0)
    bind_lbl = str(eff_caps.get("binding_label") or "")
    bind_tag = f"（{bind_lbl}）" if bind_lbl else ""

    # Prominent No-Trade Banner on every decision window (align to verified dual-wallet decision when active)
    ver_mode = bool(pool.get("verified_strategy_version") and isinstance(pool.get("decision"), Mapping) and pool.get("decision"))
    nst_zt = metrics.get("non_st_limit_up_count")
    nst_dt = metrics.get("non_st_limit_down_count")
    zt_dt_txt = (
        f"非ST涨/跌停 `{nst_zt}/{nst_dt}`(含ST `{metrics.get('limit_up_count', 0)}/{metrics.get('limit_down_count', 0)}`)"
        if (nst_zt is not None and nst_dt is not None)
        else f"涨停/跌停 `{metrics.get('limit_up_count', 0)}/{metrics.get('limit_down_count', 0)}`"
    )
    prem_v = metrics.get("prev_zt_avg_chg_pct")
    extra_mood = (
        (f"｜最高 `{metrics['max_boards']}板`" if metrics.get("max_boards") else "")
        + (f"｜昨板今溢价 `{float(prem_v):+.2f}%`" if prem_v is not None else "")
    )
    if ver_mode:
        ver_dec = dict(pool.get("decision") or {})
        v_icon = {"RED": "🔴", "YELLOW": "🟡", "GREEN": "🟢"}.get(str(ver_dec.get("light") or "YELLOW"), "🟡")
        v_regime = str(ver_dec.get("regime_label") or ("空仓等待" if ver_dec.get("status") != "TRADE" else "5万纯股主仓"))
        cap_desc = (
            f"条件预备（09:26达标才执行≤{eff_pos}%/单票≤{eff_single}%，不达标0%空仓）"
            if str(ver_dec.get("light") or "") == "YELLOW" and eff_pos > 0
            else f"生效总仓上限 `≤{eff_pos}%` / 单票 `≤{eff_single}%`{bind_tag}"
        )
        raw_hl = str(ver_dec.get("headline") or gate.get("headline") or "状态待更新").strip()
        banner_hl = raw_hl if raw_hl.startswith(("🔴", "🟡", "🟢", "⚪", "⏳")) else f"{v_icon} {raw_hl}"
        lines.append(f"> **{banner_hl}**")
        lines.append(
            f"- **策略状态**：`{v_regime}`（版本 `{pool['verified_strategy_version']}`）｜"
            f"{cap_desc}｜"
            f"红盘 `{metrics.get('up_coverage_pct', '-')}%`｜中位 `{metrics.get('return_median_pct', '-')}%`｜"
            f"{zt_dt_txt}{extra_mood}｜成交 `{metrics.get('total_amount_yi', '-')}亿`"
        )
    else:
        lines.append(f"> {light_icon} **{gate.get('headline') or '状态待更新'}**")
        lines.append(
            f"- **情绪周期**：`{sent.get('cycle', '-')}` {sent.get('label', '—')}｜"
            f"生效总仓上限 `≤{eff_pos}%` / 单票 `≤{eff_single}%`{bind_tag}｜"
            f"红盘 `{metrics.get('up_coverage_pct', '-')}%`｜中位 `{metrics.get('return_median_pct', '-')}%`｜"
            f"涨停/跌停 `{metrics.get('limit_up_count', 0)}/{metrics.get('limit_down_count', 0)}`｜成交 `{metrics.get('total_amount_yi', '-')}亿`"
        )
    if facts.get("rotation_chaos") or facts.get("huddle_collapse"):
        flags = []
        if facts.get("rotation_chaos"):
            flags.append(f"⚠️ {facts.get('rotation_label', '电风扇轮动 · 当前无主线')}")
        if facts.get("huddle_collapse"):
            flags.append(f"🚨 {facts.get('huddle_label', '抱团瓦解：旧抱团只卖不买')}")
        lines.append(f"- **风格切换预警**：{'｜'.join(flags)}")

    if window == "auction" and ver_mode:
        # Slim 5-line actionable 09:26 WeCom card: verdict + exact executable order card + holding stops only
        auc_sum = pool.get("auction_summary") or {}
        open_up = auc_sum.get("market_open_up_pct")
        if open_up is None:
            open_up = pool.get("market_open_up_pct")
        items_a = list(pool.get("flat_items") or [])
        exec_a = [x for x in items_a if str(x.get("auction_status") or "").upper() == "EXECUTABLE"]
        inv_a = [x for x in items_a if str(x.get("auction_status") or "").upper() in {"INVALIDATED", "PREMARKET_EXCLUDED"}]
        open_txt = f"全市场红开 `{float(open_up):.1f}%`" if open_up is not None else "红开待核"
        if exec_a:
            lines.append(f"### 🟢 09:26 行动令（{open_txt} · 可买 `{len(exec_a)}` 只 · 5万最多2只）")
            for it in exec_a[:2]:
                vp = it.get("verified_plan") or {}
                t_tag = vp.get("tier_badge") or ("⚡ A级小仓" if it.get("strategy_key") == "first_dip" else "🔥 S级重拳")
                lines.append(
                    f"- **{t_tag} `{it['stock_code']} {it['stock_name']}`**：开盘 `{it.get('auction_open', it.get('close'))}` "
                    f"｜限价 `≤{vp.get('limit_price', '—')}` 买 **`{vp.get('shares', 0)}股`**（上限 `{vp.get('weight_pct', '—')}%`）"
                    f"｜硬止损 `{vp.get('stop_price', '—')}`｜止盈 `{vp.get('partial_tp_price', '—')}`"
                )
        else:
            why_a = "；".join(
                f"{x['stock_code']}{x['stock_name']}({x.get('auction_note') or x.get('auction_status')})"
                for x in inv_a[:3]
            ) or "今日无达标竞价买点"
            lines.append(f"### 🟡 09:26 行动令（{open_txt} · 今日不开新仓）")
            lines.append(f"- **放弃原因**：{why_a}")
        if handoffs:
            lines.append("- **持仓优先处理**：" + "｜".join(f"`{hf['stock_code']}{hf['stock_name']}` {hf['action']}" for hf in handoffs[:3]))
        lines.append("- 👉 打开「今日交易」照卡下单并 3 秒记成交（严禁买成第 3 只、严禁亏损补仓）")
    elif window in {"premarket", "auction", "review"}:
        # Item 7 order on 18:15 review & 08:45 premarket: ① Post-mortem -> ② Real Holdings Priority -> ③ A/B/C Playbook
        if daily_playbook and window in {"review", "premarket"}:
            pm = daily_playbook.get("postmortem") or {}
            lines.append("")
            lines.append("### ① 昨日剧本验尸")
            lines.append(f"- {pm.get('summary') or '首次建立推演记忆'}")
            for sl in (pm.get("slaps") or [])[:2]:
                lines.append(f"  - 打脸复盘：{sl}")

            lines.append("")
            lines.append("### ② 国金真实持仓优先诊断")
            h_diag = list(daily_playbook.get("real_holdings_diagnosis") or [])
            if not h_diag:
                lines.append("- 当前国金无实盘持仓（空仓等待高确定性机会）")
            else:
                for hd in h_diag[:8]:
                    pnl_v = float(hd.get("pnl_pct") or 0.0)
                    pnl_lbl = "浮盈" if pnl_v >= 0 else "浮亏"
                    lines.append(
                        f"- `{hd['stock_code']} {hd['stock_name']}`（{hd.get('rule', '')}｜{pnl_lbl} `{pnl_v:+.2f}%`）：{hd.get('advice', '')}"
                    )

            cs_card = daily_playbook.get("cash_strategy") or {}
            if cs_card.get("active"):
                lines.append(f"- 🛑 **{cs_card.get('label', '空仓休息（一级策略）')}**：{cs_card.get('reason', '')}（{cs_card.get('avoided_drawdown_summary', '')}）")
            cog = daily_playbook.get("cool_off_guard") or {}
            if cog.get("triggered"):
                lines.append(f"- ❄️ **{cog.get('label', '触发冷静期刹车')}**：{cog.get('reason', '')}")

            lines.append("")
            sc_prob_summary = (daily_playbook.get("scenario_probabilities") or {}).get("summary") or ""
            lines.append("### ③ 明日 A/B/C 推演剧本与 09:26 对号入座" + (f"（{sc_prob_summary}）" if sc_prob_summary else ""))
            for sc_item in (daily_playbook.get("scenarios") or [])[:3]:
                targets = "、".join(sc_item.get("watch_targets") or [])
                lines.append(f"- **{sc_item['title']}**：`09:26条件` {sc_item['match_0926']} → `应对` {sc_item['action']}（观察：{targets}）")
            if daily_playbook.get("llm_note"):
                lines.append(f"- **纪律摘要**：{daily_playbook['llm_note']}")
            lines.append("")

        if window in {"premarket", "auction"}:
            lines.append("- **日内时间窗纪律**：`09:30-09:45` 仅限09:26绿灯龙头/弱转强（普通波段禁前15分冲动追高）｜`10:30-11:15 & 14:00-14:30` 分歧低吸主窗｜`14:50后` 防尾盘偷袭骗炮不开新仓")
            lines.append(f"- **仓位与挂单纪律**：买单限价区间挂单（错过不追高），止损对手价/低1.5%保护价先跑；分批建仓 50%+50%，同板块合计 ≤`{SECTOR_CONCENTRATION_CAP_PCT}%`")

        lines.extend(_fmt_mainlines(mainlines, str(market_truth.get("mainline_summary") or "")))
        dom_ev = [e for e in events if e.get("priority") in {"P0_CRITICAL", "P1_HIGH"} and e.get("region") != "GLOBAL"][:3]
        glob_ev = [e for e in events if e.get("priority") in {"P0_CRITICAL", "P1_HIGH"} and e.get("region") == "GLOBAL"][:3]
        glob_sigs = list(((event_stream or {}).get("global_macro_panorama") or {}).get("signals") or [])[:3]
        if dom_ev:
            lines.append("- **国内重要催化**：")
            for ev in dom_ev:
                ml_tag = f"[{'/'.join(ev['matched_mainlines'][:2])}]" if ev.get("matched_mainlines") else ""
                lines.append(
                    f"  - `{ev['priority'][:2]}` {ev['direction_label']} {ml_tag} {ev['title']}（{ev['digestion_label']}｜{ev['market_reaction']}）"
                )
        else:
            lines.append("- **国内重要催化**：近 24h 无 P0/P1 级国内重大催化")
        if glob_sigs or glob_ev:
            lines.append("- **海外宏观/美股/大宗/地缘映射**：")
            for gs in glob_sigs:
                lines.append(f"  - 🌍 {gs.get('summary', '')}")
            for ev in glob_ev:
                m_txt = f"→映射{'/'.join(ev['global_a_share_mapping'][:2])}" if ev.get("global_a_share_mapping") else ""
                lines.append(f"  - 🌍 `{ev['priority'][:2]}` {ev['direction_label']} {ev['title']} {m_txt}")
        else:
            lines.append("- **海外宏观/美股/大宗映射**：隔夜外盘平稳，无重大海外冲击")
        lines.append("")
        lines.extend(_fmt_four_lanes(pool, include_auction=(window == "auction"), effective_caps=eff_caps))
        if handoffs and not (daily_playbook and window in {"review", "premarket"}):
            lines.append("")
            lines.append("### 持仓策略交接与防死扛提醒")
            for hf in handoffs[:5]:
                lines.append(f"- `{hf['stock_code']} {hf['stock_name']}`（{hf['rule']}）：{hf['action']}")

    elif window == "intraday":
        # Item 8: Only push non-holding P0/P1 events when sector capital resonance is confirmed!
        resonated_events = [
            e for e in events
            if e.get("hits_holding")
            or (e.get("priority") in {"P0_CRITICAL", "P1_HIGH"} and e.get("capital_resonated") is True)
        ][:5]
        if resonated_events:
            lines.append("### 盘中突发消息 + 资金真认了共振提醒")
            for ev in resonated_events:
                lat = f" · 延迟 {ev['latency_seconds']}s" if ev.get("latency_seconds") is not None else ""
                res_txt = ev.get("resonance_note") or ev.get("market_reaction") or ""
                lines.append(
                    f"- **{ev['direction_label']}**｜{ev['title']}｜{res_txt}{lat}"
                )
        if handoffs:
            lines.append("### 持仓止损/交接触发")
            for hf in handoffs[:5]:
                lines.append(f"- `{hf['stock_code']} {hf['stock_name']}`（{hf['rule']}）：{hf['action']}")
        if not resonated_events and not handoffs and not gate.get("no_trade"):
            return {
                "window": window,
                "trade_date": td,
                "should_push": False,
                "reason": "no_resonated_intraday_event",
                "markdown": "",
                "content_sha256": "",
            }

    elif window == "weekly":
        sc = scorecard or {}
        lines.append(f"- **统计口径**：{sc.get('entry_basis', 'T+1开盘买入，区分全口径与可成交口径')}（累计记录 `{sc.get('pool_days_recorded', 0)}` 天）")
        for key in ("short_term", "swing", "main_wave", "mainline"):
            row = (sc.get("lanes") or {}).get(key) or {}
            h5 = ((row.get("horizons") or {}).get("5d") or {}).get("fillable") or {}
            h1 = ((row.get("horizons") or {}).get("1d") or {}).get("fillable") or {}
            if h5.get("status") == "READY":
                lines.append(
                    f"- **{LANE_META[key]['name']}**（买不到占比 `{row.get('unfillable_pct', 0)}%`）："
                    f"1日 `{h1.get('avg_pct', '-')}%`｜5日可成交 `{h5['avg_pct']:+.2f}%`（胜率 `{h5['win_rate_pct']}%` / 盈亏比 `{h5.get('plr', '-')}` / 最大单笔 `{h5['max_loss_pct']}%`）"
                )
            else:
                lines.append(f"- **{LANE_META[key]['name']}**：{h5.get('status', '未知(样本不足<10)')}（样本 {row.get('evaluated', 0)}）")
        if live_ledger:
            le = live_ledger.get("live_execution") or {}
            lines.append("")
            lines.append("### 实盘对照账单（系统备选池 vs 国金实盘执行）")
            lines.append(f"- **国金实盘**：{le.get('note', '样本不足/未知')}")
            if le.get("floating_pnl_pct") is not None:
                lines.append(f"- **实盘持仓浮盈**：`{le['floating_pnl_pct']:+.2f}%`（活跃持仓 `{le.get('active_positions_count', 0)}` 只）")
        lines.extend(_fmt_mainlines(mainlines, str(market_truth.get("mainline_summary") or "")))

    if window == "review" and isinstance(self_review, Mapping) and self_review.get("ai_diagnosis"):
        lines.append("")
        lines.append(f"### 🪞 AI 每日打脸自我复盘 & 擂台战报（{self_review.get('ai_model') or 'AI'}）")
        for ln in str(self_review.get("ai_diagnosis") or "").splitlines():
            s_ln = ln.strip()
            if s_ln:
                lines.append(f"- {s_ln}")
        standings = list(self_review.get("arena_standings") or [])
        if standings:
            lines.append(
                "- **模拟擂台**："
                + " ｜ ".join(
                    f"{r.get('name','').split('·')[0].strip()} `{float(r.get('nav') or 1.0):.4f}`({float(r.get('cum_ret_pct') or 0):+.2f}%)"
                    for r in standings[:4]
                )
            )

    markdown = "\n".join(lines).strip()
    digest = hashlib.sha256(markdown.encode("utf-8")).hexdigest()[:16]
    return {
        "window": window,
        "trade_date": td,
        "title": title,
        "channel": WINDOW_CHANNELS[window],
        "should_push": True,
        "markdown": markdown,
        "content_sha256": digest,
        "truth_hash": market_truth.get("truth_hash"),
    }


def dispatch_battle_chain(
    engine: Engine,
    window: str,
    *,
    trade_date: str | None = None,
    push: bool = True,
    force_refresh: bool = False,
    holdings: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Run the unified battle chain for ``window`` and optionally deliver to WeCom."""
    if window not in VALID_WINDOWS:
        raise ValueError(f"unsupported battle chain window: {window}")

    truth = build_market_truth_snapshot(engine, trade_date=trade_date, persist=True, force=force_refresh)
    if truth.get("status") != "READY":
        return {"status": "UNAVAILABLE", "window": window, "reason": truth.get("reason", "truth_unavailable")}

    events = build_and_persist_event_stream(engine, truth, hours=24, persist=True)
    if window == "intraday":
        events["events"] = apply_intraday_sector_resonance(
            engine,
            events.get("events") or [],
            mainlines=truth.get("mainlines") or [],
        )
    if window == "premarket":
        # Always require a genuine 08:30 refreshed premarket edition; auto-refresh once if missing, warn loudly if still unavailable
        pool = load_action_pool(engine, trade_date=truth["trade_date"], edition="premarket")
        if pool.get("status") != "READY":
            try:
                from biz.analysis.premarket_recommend_refresh import refresh_premarket_recommend_pool
                refresh_premarket_recommend_pool(engine, persist=True)
                pool = load_action_pool(engine, trade_date=truth["trade_date"], edition="premarket")
            except Exception as exc:
                import logging
                logging.getLogger(__name__).warning("dispatch_battle_chain premarket auto-refresh failed: %s", exc)
        if pool.get("status") != "READY":
            pool = load_action_pool(engine, trade_date=truth["trade_date"], edition="post_close")
            if pool.get("status") != "READY":
                pool = build_four_lane_pool(engine, truth, persist=True, force=force_refresh)
            pool["premarket_warning"] = "⚠️ 08:30 盘前刷新未完成（外盘大跌避雷与盘前重大公告尚未过滤，请勿盲目照买）"
    elif window == "auction":
        pool = load_action_pool(engine, trade_date=truth["trade_date"], edition="auto")
        if pool.get("status") != "READY":
            pool = build_four_lane_pool(engine, truth, persist=True, force=force_refresh)
        pool = confirm_auction_pool(engine, pool, persist=True)
    elif window == "intraday":
        pool = load_action_pool(engine, trade_date=truth["trade_date"], edition="auto")
        if pool.get("status") != "READY":
            pool = build_four_lane_pool(engine, truth, persist=True, force=force_refresh)
    else:
        pool = build_four_lane_pool(engine, truth, persist=True, force=force_refresh)
    if window == "review":
        # Keep portfolio/watch ETFs (588000, 562500, etc.) fresh in sm_etf_kline post-close
        try:
            from server.common.etf_kline_sync import sync_portfolio_etf_klines
            sync_portfolio_etf_klines(engine, days=30)
        except Exception:
            pass
    scorecard = compute_four_lane_scorecard(engine, as_of_date=truth["trade_date"], persist=True) if window in {"review", "weekly"} else load_scorecard(engine)
    handoffs = evaluate_holding_handoffs(holdings, truth) if holdings else []
    live_ledger = build_live_vs_pool_ledger(engine, scorecard) if window == "weekly" else None
    cool_off_live = build_cool_off_guard(engine, live_ledger, trade_date=truth["trade_date"])
    base_policy_live, ext_gate_live = _authoritative_policy_and_ext(truth, pool)
    eff_caps_live = resolve_effective_position_caps(
        base_policy_live,
        external_gate=ext_gate_live,
        cool_off_guard=cool_off_live,
        has_candidates=bool(pool.get("flat_items")),
    )
    _align_truth_with_verified_pool(truth, pool, eff_caps_live)
    _attach_overseas_warnings_to_pool(pool, (events or {}).get("global_macro_panorama"))
    if isinstance(pool, dict):
        _sync_pool_effective_caps(pool, eff_caps_live)
    daily_playbook = (
        build_daily_playbook_and_postmortem(
            engine,
            truth,
            pool,
            event_stream=events,
            holdings=holdings,
            persist=True,
            allow_llm=push,
            force_llm=bool(force_refresh),
        )
        if window in {"review", "premarket"}
        else None
    )
    self_review_doc = None
    if window in {"auction", "review"}:
        # Automatic simulation-only unified paper trading loop + parallel Challenger Arena (zero real orders).
        # Isolate simulation sizing from manual real-account cool_off_guard so paper ledger tracks true strategy caps.
        paper_caps_live = resolve_effective_position_caps(
            base_policy_live,
            external_gate=ext_gate_live,
            cool_off_guard=None,
            has_candidates=bool(pool.get("flat_items")),
        )
        try:
            from server.engine.solo_risk_guard import sync_unified_paper_ledger
            sync_unified_paper_ledger(
                engine,
                market_truth=truth,
                action_pool=pool,
                effective_caps=paper_caps_live,
                mode="auction" if window == "auction" else "review",
            )
        except Exception as exc:
            import logging
            logging.getLogger(__name__).warning("dispatch_battle_chain sync_unified_paper_ledger failed (%s): %s", window, exc)
        try:
            from server.engine.arena_evolution import run_daily_self_review, sync_arena_challengers
            sync_arena_challengers(
                engine,
                mode="auction" if window == "auction" else "review",
                trade_date=str(truth.get("trade_date") or ""),
                execution_date=str((pool or {}).get("execution_date") or truth.get("applicable_trade_date") or ""),
                action_pool=pool,
                market_truth=truth,
            )
            if window == "review":
                self_review_doc = run_daily_self_review(
                    engine,
                    trade_date=str(truth.get("trade_date") or ""),
                    allow_llm=bool(push),
                    force=bool(force_refresh),
                )
        except Exception as exc:
            import logging
            logging.getLogger(__name__).warning("dispatch_battle_chain arena_evolution failed (%s): %s", window, exc)
    if window in {"review", "premarket", "auction"}:
        # Precompute solo-cockpit persistent cache after close/premarket/09:26 auction so web reads stay <300ms.
        try:
            from server.engine.solo_cockpit import build_solo_cockpit
            from server.engine.solo_risk_guard import record_shadow_snapshot
            cockpit_snap = build_solo_cockpit(engine, requested_date=None, _force=True)
            if window == "auction" and isinstance(cockpit_snap, dict):
                record_shadow_snapshot(engine, cockpit_snap)
        except Exception as exc:
            import logging
            logging.getLogger(__name__).warning("dispatch_battle_chain cockpit cache precompute failed (%s): %s", window, exc)

    rendered = render_battle_chain_markdown(
        window,
        market_truth=truth,
        event_stream=events,
        action_pool=pool,
        scorecard=scorecard,
        handoffs=handoffs,
        daily_playbook=daily_playbook,
        live_ledger=live_ledger,
        self_review=self_review_doc,
    )
    if window == "premarket" and isinstance(pool, dict) and pool.get("premarket_warning") and isinstance(rendered, dict):
        warn_banner = f"> **{pool['premarket_warning']}**\n\n"
        rendered["markdown"] = warn_banner + str(rendered.get("markdown") or "")
        rendered["content_sha256"] = hashlib.sha256(rendered["markdown"].encode("utf-8")).hexdigest()[:16]

    delivery_info: dict[str, Any] = {"status": "NOT_REQUESTED"}
    if push and rendered.get("should_push"):
        channel = WINDOW_CHANNELS[window]
        webhook = get_wecom_webhook(channel, required=False)
        if not webhook and channel != "briefing":
            channel = "briefing"
            webhook = get_wecom_webhook("briefing", required=False)
        if not webhook:
            delivery_info = {"status": "SKIPPED", "reason": f"webhook_unconfigured:{channel}"}
        else:
            # Intraday uses 30-min bucketed slot; daily windows key on content_sha256 so
            # deliver_markdown's strict receipt-identity check replays unchanged retries
            # idempotently while allowing updated briefings (08:30 overseas / 09:26 auction / new P0 alert).
            if window == "intraday":
                now_sh = _now_shanghai()
                slot = now_sh.strftime("%Y-%m-%d:%H") + (":00" if now_sh.minute < 30 else ":30")
                idem_key = f"battle-chain:intraday:{slot}:{rendered['content_sha256']}"
            else:
                idem_key = f"battle-chain:{window}:{truth['trade_date']}:{rendered['content_sha256']}"
            res = deliver_markdown(
                webhook,
                rendered["markdown"],
                engine=engine,
                delivery_kind=f"battle_chain_{window}",
                webhook_kind=channel,
                title=rendered["title"],
                timeout=10.0,
                idempotency_key=idem_key,
            )
            delivery_info = {
                "status": "DELIVERED",
                "channel": channel,
                "delivery_id": res.delivery_id,
                "idempotent_replay": res.idempotent_replay,
            }
    elif push and not rendered.get("should_push"):
        delivery_info = {"status": "SKIPPED", "reason": rendered.get("reason", "nothing_to_push")}

    return {
        "status": "OK",
        "window": window,
        "trade_date": truth["trade_date"],
        "truth_hash": truth.get("truth_hash"),
        "content_sha256": rendered.get("content_sha256"),
        "no_trade": bool((truth.get("no_trade_gate") or {}).get("no_trade")),
        "light": (truth.get("no_trade_gate") or {}).get("light"),
        "markdown": rendered.get("markdown", ""),
        "delivery": delivery_info,
        "market_truth": truth,
        "event_stream": events,
        "action_pool": pool,
        "scorecard": scorecard,
        "daily_playbook": daily_playbook,
        "live_vs_pool_ledger": live_ledger,
    }


def load_unified_battle_bundle(engine: Engine, trade_date: str | None = None) -> dict[str, Any]:
    """Fast read (<20ms cached) for Web homepage to render identical truth as WeCom."""
    truth = load_market_truth(engine, trade_date=trade_date, auto_build=True)
    if truth.get("status") != "READY":
        return {"status": "UNAVAILABLE", "trade_date": str(trade_date or "")}
    td = truth["trade_date"]
    events = load_event_stream(engine)
    if events.get("trade_date") != td:
        events = build_and_persist_event_stream(engine, truth, hours=24, persist=True)
    pool = load_action_pool(engine, trade_date=td)
    waiting_stale = False
    if pool.get("status") == "WAITING_DATA":
        obs_s = str(pool.get("observed_at") or "")[:19]
        try:
            waiting_stale = (not obs_s) or (_now_shanghai().replace(tzinfo=None) - datetime.fromisoformat(obs_s)).total_seconds() >= 300
        except Exception:
            waiting_stale = True
    from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION

    if (
        pool.get("status") not in {"READY", "WAITING_DATA"}
        or pool.get("verified_strategy_version") != VERIFIED_STRATEGY_VERSION
        or (truth.get("truth_hash") and pool.get("truth_hash") and pool.get("truth_hash") != truth.get("truth_hash"))
        or waiting_stale
    ):
        pool = build_four_lane_pool(engine, truth, persist=True, force=True)
    scorecard = load_scorecard(engine)
    if not scorecard.get("lanes"):
        scorecard = compute_four_lane_scorecard(engine, as_of_date=td, persist=True)
    pb_hist = _kv_read(engine, PLAYBOOK_HISTORY_KEY) or {}
    daily_playbook = (pb_hist.get("by_date") or {}).get(td)
    if not isinstance(daily_playbook, dict):
        daily_playbook = build_daily_playbook_and_postmortem(
            engine, truth, pool, event_stream=events, persist=True, allow_llm=False
        )
    live_ledger = build_live_vs_pool_ledger(engine, scorecard)
    merged_holdings_live = _load_real_holdings_enriched(engine, td)
    cool_off_guard = build_cool_off_guard(engine, live_ledger, holdings=merged_holdings_live, trade_date=td)
    base_policy_bundle, ext_gate_bundle = _authoritative_policy_and_ext(truth, pool)
    effective_caps = resolve_effective_position_caps(
        base_policy_bundle,
        external_gate=ext_gate_bundle,
        cool_off_guard=cool_off_guard,
        has_candidates=bool(pool.get("flat_items")),
    )
    _align_truth_with_verified_pool(truth, pool, effective_caps)
    _attach_overseas_warnings_to_pool(pool, (events or {}).get("global_macro_panorama"))
    if isinstance(pool, dict):
        _sync_pool_effective_caps(pool, effective_caps)
    cash_strategy = build_cash_strategy(
        engine, truth, pool, effective_caps=effective_caps, cool_off_guard=cool_off_guard
    )
    if isinstance(daily_playbook, dict):
        # Always refresh real_holdings_diagnosis against latest merged holdings + ETF klines
        try:
            hf_live = evaluate_holding_handoffs(merged_holdings_live, truth) if merged_holdings_live else []
            hf_map = {str(h.get("stock_code") or "").zfill(6): h for h in hf_live}
            fresh_diag: list[dict[str, Any]] = []
            for h in merged_holdings_live:
                cs = str(h.get("stock_code") or "").zfill(6)
                hf = hf_map.get(cs)
                if hf:
                    verdict, rule, advice = str(hf.get("to_lane") or "HOLD"), str(hf.get("rule") or ""), str(hf.get("action") or "")
                else:
                    pnl = float(h.get("pnl_pct") or 0.0)
                    cl, ma5 = float(h.get("close") or 0.0), float(h.get("ma5") or 0.0)
                    pnl_word = "浮盈" if pnl >= 0 else "浮亏"
                    if ma5 > 0 and cl >= ma5 and pnl >= 0:
                        verdict, rule, advice = "HOLD_TREND", "沿5日线正常持有", f"{pnl_word} {pnl:+.2f}% 且站稳MA5({ma5:.2f})，可锁仓观察，破MA5减仓"
                    elif pnl < 0:
                        verdict, rule, advice = "HOLD_WATCH", "亏损防守警示", f"{pnl_word} {pnl:+.2f}%，严禁补仓死扛，次日若破承接优先反抽减仓/止损"
                    else:
                        verdict, rule, advice = "HOLD_WATCH", "防守观察", f"{pnl_word} {pnl:+.2f}%，严守止损线，次日若破承接优先兑现"
                fresh_diag.append({
                    "stock_code": cs,
                    "stock_name": str(h.get("stock_name") or cs),
                    "source": str(h.get("source") or "GUOJIN_REAL"),
                    "account_label": "主账户持仓" if str(h.get("source") or "") == "USER_MAIN_PORTFOLIO" else ("国金QMT实盘" if str(h.get("source") or "") == "GUOJIN_REAL" else str(h.get("source") or "")),
                    "qty": int(h.get("qty") or 0),
                    "cost_price": h.get("cost_price"),
                    "market_value": h.get("market_value"),
                    "close": h.get("close"),
                    "change_pct": h.get("change_pct"),
                    "ma5": h.get("ma5"),
                    "ma10": h.get("ma10"),
                    "ma20": h.get("ma20"),
                    "pnl_pct": h.get("pnl_pct"),
                    "verdict": verdict,
                    "rule": rule,
                    "advice": advice,
                })
            daily_playbook["real_holdings_diagnosis"] = fresh_diag
        except Exception:
            pass
        prev_eff = daily_playbook.get("effective_caps") or {}
        if (
            prev_eff.get("effective_position_cap_pct") != effective_caps["effective_position_cap_pct"]
            or prev_eff.get("effective_single_cap_pct") != effective_caps["effective_single_cap_pct"]
            or prev_eff.get("binding_source") != effective_caps["binding_source"]
        ):
            pool_items = list(pool.get("flat_items") or [])
            top_watch = [f"{x['stock_code']} {x['stock_name']}({x['lane_name']}·{x.get('volume_price_tag', '量价均衡')})" for x in pool_items[:4]]
            cat_watch = [
                f"{x['stock_code']} {x['stock_name']}"
                for x in pool_items
                if x.get("premarket_adjustment") in {"ADDED_CATALYST", "ADDED_RESONANCE", "BOOSTED"}
            ][:3]
            ml_names = [str(m.get("name") or "") for m in (truth.get("mainlines") or [])[:3]]
            p0_p1_titles = [
                str(e.get("title") or "")[:45]
                for e in ((events or {}).get("events") or [])
                if e.get("priority") in {"P0_CRITICAL", "P1_HIGH"}
            ][:2]
            daily_playbook["scenarios"] = _build_playbook_scenarios(
                effective_caps=effective_caps,
                ml_names=ml_names,
                top_watch=top_watch,
                cat_watch=cat_watch,
                p0_p1_titles=p0_p1_titles,
                scenario_probs=daily_playbook.get("scenario_probabilities"),
            )
        daily_playbook["effective_position_cap_pct"] = effective_caps["effective_position_cap_pct"]
        daily_playbook["effective_single_cap_pct"] = effective_caps["effective_single_cap_pct"]
        daily_playbook["cap_binding_source"] = effective_caps["binding_source"]
        daily_playbook["cap_binding_label"] = effective_caps["binding_label"]
        daily_playbook["effective_caps"] = effective_caps
        daily_playbook["cash_strategy"] = cash_strategy
        daily_playbook["cool_off_guard"] = cool_off_guard
    self_review_doc = None
    try:
        from server.engine.arena_evolution import KEY_DAILY_SELF_REVIEW
        sr_raw = _kv_read(engine, KEY_DAILY_SELF_REVIEW)
        if isinstance(sr_raw, dict) and str(sr_raw.get("trade_date") or "")[:10] == td:
            self_review_doc = sr_raw
    except Exception:
        pass
    rendered = render_battle_chain_markdown(
        "review",
        market_truth=truth,
        event_stream=events,
        action_pool=pool,
        scorecard=scorecard,
        daily_playbook=daily_playbook,
        live_ledger=live_ledger,
        self_review=self_review_doc,
    )
    return {
        "status": "READY",
        "trade_date": td,
        "close_trade_date": str(truth.get("close_trade_date") or td),
        "applicable_trade_date": str(truth.get("applicable_trade_date") or ""),
        "truth_hash": truth.get("truth_hash"),
        "content_sha256": rendered.get("content_sha256"),
        "effective_position_cap_pct": effective_caps["effective_position_cap_pct"],
        "effective_single_cap_pct": effective_caps["effective_single_cap_pct"],
        "cap_binding_source": effective_caps["binding_source"],
        "cap_binding_label": effective_caps["binding_label"],
        "effective_caps": effective_caps,
        "market_truth": truth,
        "event_stream": events,
        "action_pool": pool,
        "scorecard": scorecard,
        "daily_playbook": daily_playbook,
        "live_vs_pool_ledger": live_ledger,
        "cash_strategy": cash_strategy,
        "cool_off_guard": cool_off_guard,
    }
