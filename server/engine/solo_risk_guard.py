# -*- coding: utf-8 -*-
"""Solo-Trader Full-Loop Risk Guard, ATR Sizing, Landmine Filter, Crowding Brake,
Pre-Market Health Check, 09:26 Shadow Ledger & 4-Window WeCom Dispatcher.

Strictly read-only on real broker accounts (real_order_authority = False).
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
from sqlalchemy import text

from server.common.research_execution_math import can_buy

_SHANGHAI = ZoneInfo("Asia/Shanghai")


def _now_shanghai_str() -> str:
    return datetime.now(_SHANGHAI).strftime("%Y-%m-%d %H:%M:%S")

LANDMINE_KEYWORDS: tuple[str, ...] = (
    "减持",
    "立案",
    "调查",
    "退市",
    "业绩预亏",
    "业绩预减",
    "警示函",
    "监管函",
    "问询函",
    "行政处罚",
    "冻结",
    "违约",
    "破产",
    "ST",
)

P0_TASK_KEYWORDS: tuple[str, ...] = (
    "日线",
    "快照",
    "资金",
    "公告",
    "外部市场",
    "复盘",
    "早报",
)


def _sf(v: Any, nd: int = 2) -> float | None:
    try:
        f = float(v)
        if np.isnan(f) or np.isinf(f):
            return None
        return round(f, nd)
    except Exception:
        return None


def evaluate_external_market_gate(conn, *, as_of_cutoff: str | None = None) -> dict[str, Any]:
    """09:15 overnight external market gate (A50, Nasdaq, Hang Seng, USD/CNH, VIX)."""
    try:
        if as_of_cutoff:
            snap_id = conn.execute(
                text(
                    "SELECT snapshot_id FROM st_external_market_context "
                    "WHERE captured_at <= :cut ORDER BY id DESC LIMIT 1"
                ),
                {"cut": str(as_of_cutoff)[:19]},
            ).scalar()
        else:
            snap_id = conn.execute(
                text("SELECT snapshot_id FROM st_external_market_context ORDER BY id DESC LIMIT 1")
            ).scalar()
    except Exception:
        snap_id = None
    if not snap_id:
        return {
            "status": "UNKNOWN",
            "tone": "neutral",
            "label": "⚪ 外盘数据待同步",
            "anti_nuclear": False,
            "items": [],
            "advice": "未获取到最新外盘快照，开盘前 5 分钟先观察竞价承接。",
        }

    rows = conn.execute(
        text(
            """
            SELECT symbol, display_name, change_pct, captured_at
            FROM st_external_market_context
            WHERE snapshot_id = :s
              AND symbol IN ('a50', 'nasdaq', 'nasdaq_futures', 'hang_seng', 'usdcnh', 'vix')
            """
        ),
        {"s": snap_id},
    ).mappings().all()
    by_sym = {str(r["symbol"]): dict(r) for r in rows}

    a50 = _sf((by_sym.get("a50") or {}).get("change_pct"))
    nq = _sf((by_sym.get("nasdaq") or {}).get("change_pct"))
    cnh = _sf((by_sym.get("usdcnh") or {}).get("change_pct"))
    vix = _sf((by_sym.get("vix") or {}).get("change_pct"))
    captured = str((rows[0]["captured_at"] if rows else "") or "")[:19]

    anti_nuclear = False
    if (a50 is not None and a50 <= -2.0) or (nq is not None and nq <= -2.5) or (cnh is not None and cnh >= 0.8):
        status, tone = "OPEN_ANTI_NUCLEAR", "danger"
        anti_nuclear = True
        label = "🔴 开盘防核模式（外盘/汇率重挫）"
        advice = "隔夜外盘或汇率大幅异动：开盘前 15 分钟禁追一切高开票，先看低开承接再决定。"
    elif (a50 is not None and a50 <= -1.0) or (nq is not None and nq <= -1.5):
        status, tone = "CAUTION", "warning"
        label = "🟡 外盘偏弱 · 控高开追涨"
        advice = "外盘偏弱，竞价高开 >+3% 慎追，优先观察分歧承接。"
    else:
        status, tone = "CLEAR", "safe"
        label = "🟢 外盘平稳 · 正常竞价"
        advice = "隔夜外盘无系统性冲击，按既定 09:26 竞价红绿灯执行。"

    items = [
        {"symbol": sym, "name": by_sym[sym]["display_name"], "change_pct": _sf(by_sym[sym]["change_pct"])}
        for sym in ("a50", "nasdaq", "hang_seng", "usdcnh", "vix")
        if sym in by_sym
    ]
    return {
        "status": status,
        "tone": tone,
        "label": label,
        "anti_nuclear": anti_nuclear,
        "captured_at": captured,
        "items": items,
        "advice": advice,
    }


def evaluate_account_drawdown_governor(conn, account_id: str = "paper-main-v2") -> dict[str, Any]:
    """Equity-curve drawdown governor: >=5% halves cap; >=8% locks to 10% trial; >=12% hard circuit breaker."""
    from server.engine.verified_strategy import S4_ACCOUNT_CIRCUIT_BREAKER_DD_PCT

    try:
        row = conn.execute(
            text(
                """
                SELECT trade_date, total_equity, peak_equity, drawdown
                FROM st_equity_daily_v2
                WHERE account_id = :aid
                ORDER BY trade_date DESC
                LIMIT 1
                """
            ),
            {"aid": account_id},
        ).mappings().first()
    except Exception:
        row = None

    if not row:
        return {
            "account_id": account_id,
            "state": "NORMAL",
            "tone": "safe",
            "label": "🟢 净值正常（无回撤降档）",
            "drawdown_pct": 0.0,
            "position_scale": 1.0,
            "cap_override_pct": None,
            "total_equity": None,
            "peak_equity": None,
        }

    eq = float(row["total_equity"] or 0)
    pk = float(row["peak_equity"] or eq or 1)
    dd_raw = float(row["drawdown"] or 0)
    dd_pct = round(max(dd_raw * 100.0 if dd_raw <= 1.0 else dd_raw, max(0.0, (1.0 - eq / pk) * 100.0) if pk > 0 else 0.0), 2)

    if dd_pct >= S4_ACCOUNT_CIRCUIT_BREAKER_DD_PCT:
        state, tone, scale, cap_ov = "CIRCUIT_BREAKER_12", "danger", 0.0, 0
        label = f"🔴 回撤 {dd_pct:.1f}% ≥ {S4_ACCOUNT_CIRCUIT_BREAKER_DD_PCT:.0f}% · 触发总账户硬熔断（清仓停手）"
    elif dd_pct >= 8.0:
        state, tone, scale, cap_ov = "TRIAL_LOCK", "danger", 0.25, 10
        label = f"🔴 回撤 {dd_pct:.1f}% ≥ 8% · 强锁 10% 试错仓"
    elif dd_pct >= 5.0:
        state, tone, scale, cap_ov = "HALF_POSITION", "warning", 0.5, None
        label = f"🟡 回撤 {dd_pct:.1f}% ≥ 5% · 总仓位上限减半"
    else:
        state, tone, scale, cap_ov = "NORMAL", "safe", 1.0, None
        label = f"🟢 账户回撤 {dd_pct:.2f}% · 仓位正常"

    return {
        "account_id": account_id,
        "trade_date": str(row["trade_date"])[:10],
        "state": state,
        "tone": tone,
        "label": label,
        "drawdown_pct": dd_pct,
        "position_scale": scale,
        "cap_override_pct": cap_ov,
        "total_equity": round(eq, 2),
        "peak_equity": round(pk, 2),
    }


def evaluate_sector_crowding(conn, td: str, leading_industries: list[str]) -> dict[str, dict[str, Any]]:
    """Compute 10-day sector turnover-share crowding ratio for leading industries (zero-JOIN indexed <0.3s)."""
    if not leading_industries:
        return {}
    start_16d = (date.fromisoformat(td) - timedelta(days=16)).isoformat()
    try:
        # Step 1: Total daily market turnover (single index scan on trade_date)
        tot_rows = conn.execute(
            text(
                """
                SELECT trade_date, SUM(amount) AS mkt_amt
                FROM sm_stock_kline
                WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :s AND :d
                GROUP BY trade_date
                """
            ),
            {"s": start_16d, "d": td},
        ).mappings().all()
        day_totals = {str(r["trade_date"])[:10]: float(r["mkt_amt"] or 0) for r in tot_rows}

        # Step 2: Only stocks belonging to the Top-5 leading industries (~250 stocks)
        i_ph = ",".join(f":ind{i}" for i in range(len(leading_industries)))
        s_rows = conn.execute(
            text(f"SELECT stock_code, industry FROM sm_stock_snapshot WHERE industry IN ({i_ph})"),
            {f"ind{i}": ind for i, ind in enumerate(leading_industries)},
        ).mappings().all()
        code_to_ind = {str(r["stock_code"]): str(r["industry"]) for r in s_rows}
        if not code_to_ind:
            return {}

        c_list = list(code_to_ind.keys())
        c_ph = ",".join(f":sc{i}" for i in range(len(c_list)))
        k_rows = conn.execute(
            text(
                f"""
                SELECT trade_date, stock_code, amount
                FROM sm_stock_kline
                WHERE k_type = 1 AND adjust_type = 0 AND stock_code IN ({c_ph}) AND trade_date BETWEEN :s AND :d
                """
            ),
            {"s": start_16d, "d": td, **{f"sc{i}": c for i, c in enumerate(c_list)}},
        ).mappings().all()
    except Exception:
        return {}

    ind_day: dict[str, dict[str, float]] = {}
    for r in k_rows:
        dt = str(r["trade_date"])[:10]
        ind = code_to_ind.get(str(r["stock_code"]))
        if not ind:
            continue
        amt = float(r["amount"] or 0)
        dmap = ind_day.setdefault(ind, {})
        dmap[dt] = dmap.get(dt, 0.0) + amt

    result: dict[str, dict[str, Any]] = {}
    for ind in leading_industries:
        series = ind_day.get(ind) or {}
        if td not in series or day_totals.get(td, 0) <= 0:
            continue
        today_share = series[td] / day_totals[td] * 100.0
        hist_shares = [
            amt / day_totals[dt] * 100.0
            for dt, amt in series.items()
            if dt != td and day_totals.get(dt, 0) > 0
        ]
        if not hist_shares:
            pct_rank = 50.0
            ratio = 1.0
        else:
            pct_rank = sum(1 for x in hist_shares if x <= today_share) / len(hist_shares) * 100.0
            avg_sh = float(np.mean(hist_shares))
            ratio = today_share / avg_sh if avg_sh > 0 else 1.0
        overheated = pct_rank >= 95.0 and ratio >= 1.35
        result[ind] = {
            "share_pct": round(today_share, 2),
            "crowding_pct_rank": round(pct_rank, 0),
            "crowding_ratio": round(ratio, 2),
            "overheated": overheated,
            "brake_label": "🔴 拥挤高潮刹车" if overheated else ("🟡 热度偏高" if pct_rank >= 80.0 else "🟢 拥挤度健康"),
            "brake_tone": "danger" if overheated else ("warning" if pct_rank >= 80.0 else "safe"),
        }
    return result


def screen_landmines(
    conn,
    stock_codes: list[str],
    td: str,
    snap_flow_map: dict[str, tuple[float, float]] | None = None,
) -> dict[str, list[str]]:
    """One-vote landmine veto: 7-day adverse notices + extreme outflow/turnover divergence."""
    codes = [str(c).strip()[:6] for c in stock_codes if c]
    if not codes:
        return {}
    blocked: dict[str, list[str]] = {}
    d7 = (date.fromisoformat(td) - timedelta(days=7)).isoformat()
    ph = ",".join(f":lc{i}" for i in range(len(codes)))
    params = {"d7": d7, "td": td, **{f"lc{i}": c for i, c in enumerate(codes)}}
    try:
        rows = conn.execute(
            text(
                f"""
                SELECT stock_code, notice_date, title
                FROM si_notice_eastmoney
                WHERE stock_code IN ({ph})
                  AND notice_date BETWEEN :d7 AND :td
                ORDER BY notice_date DESC
                """
            ),
            params,
        ).mappings().all()
        for r in rows:
            c = str(r["stock_code"])
            title = str(r["title"] or "")
            for kw in LANDMINE_KEYWORDS:
                if kw in title:
                    reason = f"近7日风险公告[{kw}]：{title[:28]}"
                    lst = blocked.setdefault(c, [])
                    if len(lst) < 2 and reason not in lst:
                        lst.append(reason)
                    break
    except Exception as exc:
        import logging
        logging.getLogger(__name__).warning("screen_landmines notice query failed: %s", exc)

    if snap_flow_map:
        for c, (net_yi, turn_pct) in snap_flow_map.items():
            if net_yi <= -1.5 and turn_pct >= 20.0:
                blocked.setdefault(c, []).append(f"主力巨幅流出({net_yi:.1f}亿)+高换手({turn_pct:.1f}%)")
    return blocked


def compute_atr_sizing(
    highs: list[float],
    lows: list[float],
    closes: list[float],
    hard_stop: float,
    *,
    max_risk_pct: float = 1.2,
    max_single_pct: float = 15.0,
    governor_scale: float = 1.0,
) -> dict[str, Any]:
    """Volatility-normalized single-stock position sizing so a hard-stop hit loses <= 1.2% equity."""
    cls = float(closes[0]) if closes else 0.0
    if cls <= 0:
        return {"atr20": None, "atr_pct": None, "rec_pos_pct": 0.0}
    trs = []
    # bars are ordered newest-first (index 0 = today, index 1 = yesterday)
    n = min(len(highs), len(lows), len(closes))
    for i in range(min(20, n)):
        h, l = float(highs[i]), float(lows[i])
        prev_c = float(closes[i + 1]) if (i + 1) < n else float(closes[i])
        trs.append(max(h - l, abs(h - prev_c), abs(l - prev_c)))
    atr20 = float(np.mean(trs)) if trs else cls * 0.04
    atr_pct = atr20 / cls * 100.0
    stop_dist_pct = max(atr_pct * 1.5, ((cls - hard_stop) / cls * 100.0) if hard_stop > 0 else 5.0, 3.0)
    raw_pos = (max_risk_pct / stop_dist_pct) * 100.0
    rec_pos = round(min(max_single_pct, raw_pos) * max(0.0, governor_scale), 1)
    return {
        "atr20": round(atr20, 2),
        "atr_pct": round(atr_pct, 2),
        "stop_dist_pct": round(stop_dist_pct, 1),
        "rec_pos_pct": max(1.0, rec_pos) if governor_scale > 0 else 0.0,
    }


def evaluate_premarket_health(conn, td: str) -> dict[str, Any]:
    """09:10 5-second pre-market health check across DB, quotes, P0 scheduler, and WeCom."""
    from server.common.config import get_wecom_webhook

    checks: list[dict[str, Any]] = []
    # 1. Kline freshness
    checks.append({
        "name": "日线行情库",
        "ok": bool(td),
        "detail": f"最新交易日 {td}" if td else "无日线数据",
    })
    # 2. Snapshot quotes
    try:
        snap_cnt = int(conn.execute(text("SELECT COUNT(*) FROM sm_stock_snapshot")).scalar() or 0)
    except Exception:
        snap_cnt = 0
    checks.append({
        "name": "实时快照源",
        "ok": snap_cnt >= 4000,
        "detail": f"{snap_cnt} 只覆盖（QMT主源+备源兜底）",
    })
    # 3. P0 vs P2 scheduler health
    p0_ok, p0_fail, p2_fail = 0, 0, 0
    try:
        tasks = conn.execute(
            text("SELECT task_name, last_run_status FROM st_scheduled_tasks WHERE enabled = 1")
        ).mappings().all()
        for t in tasks:
            nm = str(t["task_name"] or "")
            st = str(t["last_run_status"] or "").lower()
            is_p0 = any(k in nm for k in P0_TASK_KEYWORDS)
            ok = st in ("success", "ok", "")
            if is_p0:
                if ok:
                    p0_ok += 1
                else:
                    p0_fail += 1
            elif not ok:
                p2_fail += 1
    except Exception:
        pass
    checks.append({
        "name": "P0核心调度",
        "ok": p0_fail == 0,
        "detail": f"P0正常 {p0_ok} / 异常 {p0_fail}（旁路P2异常 {p2_fail} 已隔离）",
    })
    # 4. WeCom webhook
    has_wecom = bool(get_wecom_webhook("holding_t0") or get_wecom_webhook("briefing"))
    checks.append({
        "name": "企微预警通道",
        "ok": has_wecom,
        "detail": "4时间窗企微Webhook就绪" if has_wecom else "未配置企微Webhook（仅页面展示）",
    })

    if all(c["ok"] for c in checks):
        overall, tone, label = "GREEN", "safe", "🟢 战前全绿 · 可正常作战"
    elif checks[0]["ok"] and checks[1]["ok"]:
        overall, tone, label = "YELLOW", "warning", "🟡 核心行情正常 · 部分辅助项需留意"
    else:
        overall, tone, label = "RED", "danger", "🔴 核心行情异常 · 暂停开新仓"

    return {
        "checked_at": _now_shanghai_str(),
        "overall": overall,
        "tone": tone,
        "label": label,
        "checks": checks,
    }


KEY_SHADOW_LEDGER = "_solo_shadow_ledger"
KEY_UNIFIED_PAPER_LEDGER = "_unified_four_lane_paper_ledger"
UNIFIED_PAPER_INITIAL_CASH = 50000.0
_PAPER_SCHEMA = "probiga.unified-four-lane-paper-ledger.v2"


def _default_unified_paper_state() -> dict[str, Any]:
    from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION

    return {
        "schema": _PAPER_SCHEMA,
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "mode": "SIMULATION_ONLY",
        "label": f"Plan B 5万纯股最多2只自动模拟盘（SIMULATION_ONLY · {VERIFIED_STRATEGY_VERSION}）",
        "automatic_real_order_submission": False,
        "real_order_authority": False,
        "initial_capital": UNIFIED_PAPER_INITIAL_CASH,
        "cash": UNIFIED_PAPER_INITIAL_CASH,
        "nav": 1.0,
        "peak_nav": 1.0,
        "max_drawdown_pct": 0.0,
        "cum_return_pct": 0.0,
        "cash_defense_days": 0,
        "cash_defense_avoided_med_sum": 0.0,
        "last_trade_date": "",
        "updated_at": "",
        "open_positions": [],
        "closed_trades": [],
        "equity_curve": [],
    }


def _summarize_unified_paper_state(state: dict[str, Any]) -> dict[str, Any]:
    from server.engine.verified_strategy import (
        ACCOUNT_CAPITAL_YUAN,
        ETF_TREND_BUDGET_YUAN,
        SELECTION_RULE_VERSION,
        VERIFIED_STRATEGY_VERSION,
        WALLETS,
    )

    open_pos = list(state.get("open_positions") or [])
    closed = list(state.get("closed_trades") or [])
    wins = sum(1 for t in closed if float(t.get("net_ret_pct") or 0.0) > 0)
    win_rate = round(wins / len(closed) * 100.0, 1) if closed else None
    avg_ret = round(sum(float(t.get("net_ret_pct") or 0.0) for t in closed) / len(closed), 2) if closed else None
    init_cap = float(state.get("initial_capital") or UNIFIED_PAPER_INITIAL_CASH)
    cash = float(state.get("cash") if state.get("cash") is not None else init_cap)
    pos_mv = sum(
        float(p.get("shares") or 0) * float(p.get("latest_price") or p.get("entry_price") or 0.0)
        for p in open_pos
    )
    total_equity = round(cash + pos_mv, 2)
    nav = round(total_equity / init_cap, 4) if init_cap > 0 else 1.0
    peak_nav = max(float(state.get("peak_nav") or 1.0), nav)
    dd_pct = round(max(0.0, (1.0 - nav / peak_nav) * 100.0), 2) if peak_nav > 0 else 0.0
    max_dd = round(max(float(state.get("max_drawdown_pct") or 0.0), dd_pct), 2)
    cash_pct = round((cash / total_equity) * 100.0, 1) if total_equity > 0 else 100.0
    defense_days = int(state.get("cash_defense_days") or 0)
    eq_curve = list(state.get("equity_curve") or [])
    v_days = sum(1 for e in eq_curve if e.get("strategy_version") == VERIFIED_STRATEGY_VERSION
                 and e.get("selection_rule_version") == SELECTION_RULE_VERSION)
    main_mv = sum(
        float(p.get("shares") or 0) * float(p.get("latest_price") or p.get("entry_price") or 0.0)
        for p in open_pos if p.get("wallet") == "main"
    )
    rt_mv = sum(
        float(p.get("shares") or 0) * float(p.get("latest_price") or p.get("entry_price") or 0.0)
        for p in open_pos if p.get("wallet") == "routine"
    )
    etf_track = state.get("etf_paper_track") if isinstance(state.get("etf_paper_track"), Mapping) else {}
    etf_init = float(etf_track.get("initial_capital") or ETF_TREND_BUDGET_YUAN)
    etf_nav = float(etf_track.get("nav") or 1.0)
    etf_ret = round((etf_nav - 1.0) * 100.0, 2)
    etf_eq = float(etf_track.get("total_equity") or round(etf_init * etf_nav, 2))
    etf_enabled = bool(etf_init > 0.0 and etf_track.get("last_trade_date"))
    if etf_enabled:
        etf_w_pct = int(round(etf_init / ACCOUNT_CAPITAL_YUAN * 100.0)) if ACCOUNT_CAPITAL_YUAN > 0 else 30
        stk_w_pct = max(0, 100 - etf_w_pct)
        comb_nav = round((stk_w_pct / 100.0) * nav + (etf_w_pct / 100.0) * etf_nav, 4)
        comb_ret = round((comb_nav - 1.0) * 100.0, 2)
        tri_label = (
            f"5万股{stk_w_pct}+ETF{etf_w_pct} 合成净值 {comb_nav:.4f} ({comb_ret:+.2f}%)｜"
            f"股票 {nav:.4f} ＋ 稳健ETF {etf_nav:.4f}"
        )
    else:
        stk_w_pct = 100
        etf_w_pct = 0
        comb_nav = nav
        comb_ret = round((nav - 1.0) * 100.0, 2)
        tri_label = (
            f"5万纯股极简最多2只 净值 {comb_nav:.4f} ({comb_ret:+.2f}%)｜"
            f"🔥 S级重拳≤60%(3万) + ⚡ A级首阴低吸≤20%(1万·严禁补仓)"
        )
    tri_wallet_summary = {
        "stock_weight_pct": stk_w_pct,
        "etf_weight_pct": etf_w_pct,
        "stock_nav": nav,
        "stock_cum_return_pct": round((nav - 1.0) * 100.0, 2),
        "etf_nav": round(etf_nav, 4),
        "etf_cum_return_pct": etf_ret,
        "etf_total_equity": round(etf_eq, 2),
        "etf_last_rebalance_month": str(etf_track.get("last_rebalance_month") or ""),
        "etf_active": etf_enabled,
        "combined_nav": comb_nav,
        "combined_cum_return_pct": comb_ret,
        "combined_equity_yuan": round(ACCOUNT_CAPITAL_YUAN * comb_nav, 2),
        "combined_equity_5w": round(ACCOUNT_CAPITAL_YUAN * comb_nav, 2),
        "label": tri_label,
    }
    return {
        "schema": str(state.get("schema") or _PAPER_SCHEMA),
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "validation_selection_rule_version": SELECTION_RULE_VERSION,
        "verified_validation_days": v_days,
        "verified_validation_target_days": 20,
        "verified_validation_label": f"模拟盘当前选股规则检验进度：{v_days}/20 个交易日（{SELECTION_RULE_VERSION}）",
        "mode": "SIMULATION_ONLY",
        "label": f"Plan B 5万纯股最多2只自动模拟盘（SIMULATION_ONLY · {VERIFIED_STRATEGY_VERSION}）",
        "entry_timing_rule": "09:26 冻结委托，09:31 分钟价模拟，卖出最早在触发后下一分钟且遵循 T+1。单边滑点 0.50% 另计费用。",
        "pending_orders": list(state.get("pending_orders") or []),
        "unfilled_orders": list(state.get("unfilled_orders") or [])[:20],
        "last_auction_date": state.get("last_auction_date", ""),
        "auction_confirmed_at": state.get("auction_confirmed_at"),
        "auction_frozen_at": state.get("auction_frozen_at", ""),
        "auction_evidence": eq_curve[-1].get("auction_evidence") if eq_curve else None,
        "review_status": state.get("review_status", "NOT_STARTED"),
        "blocked_date": state.get("blocked_date", ""),
        "blocked_reason": state.get("blocked_reason", ""),
        "missing_quotes": state.get("missing_quotes", []),
        "cost_model": state.get("cost_model"),
        "legacy_snapshot_preserved": bool(state.get("legacy_pre_verified_snapshot")),
        "original_capital": (state.get("legacy_pre_verified_snapshot") or {}).get("initial_capital", init_cap),
        "inherited_closed_trades": list(state.get("inherited_closed_trades") or [])[:15],
        "automatic_real_order_submission": False,
        "real_order_authority": False,
        "active": bool(state.get("last_trade_date")),
        "last_trade_date": str(state.get("last_trade_date") or ""),
        "updated_at": str(state.get("updated_at") or ""),
        "initial_capital": round(init_cap, 2),
        "cash": round(cash, 2),
        "positions_market_value": round(pos_mv, 2),
        "wallet_usage": {
            "main_pct": round(main_mv / total_equity * 100.0, 1) if total_equity > 0 else 0.0,
            "main_cap_pct": float(WALLETS["main"]["cap_pct"]),
            "routine_pct": round(rt_mv / total_equity * 100.0, 1) if total_equity > 0 else 0.0,
            "routine_cap_pct": 0.0,
        },
        "etf_paper_track": dict(etf_track) if etf_track else {
            "initial_capital": ETF_TREND_BUDGET_YUAN,
            "cash": ETF_TREND_BUDGET_YUAN,
            "total_equity": ETF_TREND_BUDGET_YUAN,
            "nav": 1.0,
            "cum_return_pct": 0.0,
            "last_trade_date": "",
            "last_rebalance_month": "",
            "positions": [],
        },
        "tri_wallet_summary": tri_wallet_summary,
        "total_equity": total_equity,
        "cash_pct": cash_pct,
        "nav": nav,
        "peak_nav": round(peak_nav, 4),
        "cum_return_pct": round((nav - 1.0) * 100.0, 2),
        "max_drawdown_pct": max_dd,
        "intraday_max_drawdown_pct": state.get("intraday_max_drawdown_pct"),
        "intraday_drawdown_at": state.get("intraday_drawdown_at"),
        "open_positions_count": len(open_pos),
        "closed_trades_count": len(closed),
        "win_rate_pct": win_rate,
        "avg_trade_ret_pct": avg_ret,
        "cash_defense_days": defense_days,
        "last_review_date": str(state.get("last_review_date") or ""),
        "open_positions": open_pos[:12],
        "recent_closed_trades": closed[:15],
        "equity_curve": eq_curve[-30:],
    }


def get_unified_paper_ledger_summary(conn) -> dict[str, Any]:
    """Read-only summary of the unified four-lane auto paper ledger (zero DDL)."""
    from server.engine.gj_live_broker import _kv_get

    try:
        raw = _kv_get(conn, KEY_UNIFIED_PAPER_LEDGER, None)
    except Exception:
        raw = None
    state = _causal_paper_state(raw)
    return _summarize_unified_paper_state(state)


def _causal_paper_state(raw: dict[str, Any] | None) -> dict[str, Any]:
    """Keep the complete old book and manage every carried position without importing old returns."""
    from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION

    if not raw:
        return _default_unified_paper_state()
    if raw.get("schema") == _PAPER_SCHEMA and raw.get("verified_strategy_version") == VERIFIED_STRATEGY_VERSION:
        return dict(raw)
    state = _default_unified_paper_state()
    state["legacy_pre_verified_snapshot"] = raw
    state["legacy_archived_positions"] = raw.get("open_positions", [])
    held = [dict(p, inherited=True) for p in raw.get("open_positions", [])]
    if held:
        cash = float(raw["cash"])
        basis = cash + sum(int(p["shares"]) * float(p.get("latest_price") or p["entry_price"]) for p in held)
        state.update(cash=cash, initial_capital=round(basis, 2), open_positions=held)
    state.update(last_review_date=raw.get("last_review_date", ""), last_trade_date=raw.get("last_trade_date", ""))
    return state


def _paper_quotes(conn, day: str, names: dict[str, str]) -> dict[str, dict]:
    """Load one bounded QMT session. A missing key is missing evidence, never a synthetic halt."""
    from sqlalchemy import bindparam
    from server.common.qmt_index_minute_grid import CORE_GRID
    from server.engine.causal_replay import daily_limits

    if not names:
        return {}
    if len(names) > 80:
        raise ValueError("paper quote batch exceeds 80 securities")
    params = {"codes": sorted(names), "day": day, "start": (date.fromisoformat(day) - timedelta(days=45)).isoformat(),
              "first": day + " 09:31:00", "last": day + " 15:00:00"}
    def rows(sql):
        stmt = text(sql).bindparams(bindparam("codes", expanding=True))
        return conn.execute(stmt, params).mappings()

    history = {code: [] for code in names}
    for row in rows("""
        SELECT /*+ MAX_EXECUTION_TIME(5000) */ stock_code, trade_date, open, high, low, close, volume,
               pre_close, change_pct, quality_status
          FROM sm_stock_kline WHERE stock_code IN :codes AND trade_date BETWEEN :start AND :day
            AND k_type=1 AND adjust_type=0
            AND ((data_source='qmt_datadir' AND quality_status='VERIFIED' AND permission_status='SUPPORTED')
              OR (data_source='gj_big_qmt_inner' AND quality_status='QMT_ATTESTED')
              OR quality_status='SUSPENDED')
         ORDER BY stock_code, trade_date
    """):
        history[row["stock_code"]].append(row)
    minutes = {code: [] for code in names}
    for row in rows("""
        SELECT /*+ MAX_EXECUTION_TIME(5000) */ stock_code, trade_time, price, volume
          FROM sm_stock_minute WHERE stock_code IN :codes AND trade_date=:day
            AND trade_time BETWEEN :first AND :last AND trade_time=source_time
            AND data_source='qmt_datadir' AND quality_status='VERIFIED' AND permission_status='SUPPORTED'
            AND price>0 AND volume>=0 AND amount>=0
         ORDER BY stock_code, trade_time
    """):
        minutes[row["stock_code"]].append(
            (str(row["trade_time"])[11:], float(row["price"]), float(row["volume"]) * 100)
        )
    missing_daily = [code for code, seq in history.items() if not seq or str(seq[-1]["trade_date"])[:10] != day]
    result = {}
    if missing_daily:
        # A genuine QMT suspension has no kline row. Only an exact published inventory can establish it.
        from server.common.qmt_datadir_result import load_receipt
        receipt = load_receipt(conn, dataset="stock_daily", trade_date=day)
        manifest = ((receipt or {}).get("detail") or {}).get("full_market_manifest_hash")
        if manifest and receipt["status"] == "COMPLETE":
            stmt = text("""SELECT /*+ MAX_EXECUTION_TIME(3000) */ stock_code FROM qmt_history_coverage_entity
                  WHERE manifest_hash=:digest AND classification='NO_TRADE' AND expected_state='NO_TRADE'
                    AND bar_count=0 AND stock_code IN :codes""").bindparams(bindparam("codes", expanding=True))
            for code in conn.execute(stmt, {"codes": missing_daily, "digest": manifest}).scalars():
                if not minutes[code]:
                    result[code] = {"suspended": True, "minutes": []}
    for code, seq in history.items():
        if code in missing_daily:
            continue
        cur = seq[-1]
        ticks = minutes[code]
        if cur["quality_status"] == "SUSPENDED" and not ticks:
            result[code] = {"suspended": True, "minutes": []}
            continue
        if (tuple(t[0] for t in ticks) != CORE_GRID[1:] or not cur["close"]
                or ticks[-1][1] != float(cur["close"]) or not cur["volume"] or not cur["pre_close"]):
            continue
        limits = daily_limits(code, names[code], day, float(cur["pre_close"]))
        if (not limits["limit_up"] or not limits["limit_down"]
                or any(not limits["limit_down"] <= px <= limits["limit_up"] for _, px, _ in ticks)):
            continue
        closes = [float(x["close"]) for x in seq if x["close"] and x["volume"]]
        vols = [float(x["volume"]) for x in seq[:-1] if x["volume"]][-5:]
        bar = {field: float(cur[field]) for field in ("open", "high", "low", "close", "volume", "pre_close")}
        if any(value <= 0 or not np.isfinite(value) for value in bar.values()):
            continue
        result[code] = {
            **bar, **limits, "suspended": False,
            "change_pct": (bar["close"] / bar["pre_close"] - 1) * 100,
            "vol_ratio": bar["volume"] * len(vols) / sum(vols) if vols else None,
            **{f"ma{n}": sum(closes[-n:]) / n if len(closes) >= n else None for n in (5, 10, 20)},
            "minutes": [(stamp[:5], price, shares) for stamp, price, shares in ticks],
        }
    return result


def _auction_time_valid(confirmed, frozen, day):
    if not (isinstance(confirmed, str) and isinstance(frozen, str)
            and day + " 09:26:00" <= confirmed <= frozen < day + " 09:30:00"):
        return False
    try:
        return all(datetime.fromisoformat(t).strftime("%Y-%m-%d %H:%M:%S") == t for t in (confirmed, frozen))
    except ValueError:
        return False


def _confirmed_auction(pool, signal_day, day, now):
    """Only the four-lane auction stage may freeze an opening decision."""
    return (pool.get("stage") == "AUCTION_CONFIRMED" and bool(signal_day) and signal_day < day
            and str(pool.get("trade_date") or "")[:10] == signal_day
            and all(not pool.get(k) or str(pool[k])[:10] == day for k in ("execution_date", "applicable_trade_date"))
            and _auction_time_valid(pool.get("auction_confirmed_at"), now, day))


def _auction_evidence(book, day):
    confirmed = book.get("auction_confirmed_at")
    frozen = book.get("auction_frozen_at")
    if book.get("last_auction_date") != day or not _auction_time_valid(confirmed, frozen, day):
        return {"status": "BLOCKED", "reason": "NO_VERIFIED_AUCTION_FREEZE", "trade_date": day}
    return {"status": "COMPLETE", "trade_date": day, "confirmed_at": confirmed, "frozen_at": frozen}


def _freeze_paper_buys(state, pool, truth, caps, now, *, account=None):
    """Reserve one ranked basket against opening cash, before any same-day sale proceeds."""
    from server.engine.causal_replay import ACCOUNT, entry_quantity
    from server.engine.market_truth import resolve_style_bucket
    from server.engine.verified_strategy import FIRST_DIP_WEIGHT_PCT, MAX_PER_INDUSTRY, S_TIER_WEIGHT_PCT, WALLETS

    candidates = list(pool.get("flat_items") or [])
    verified = bool(pool.get("verified_strategy_version") or any(it.get("verified_plan") or it.get("wallet") for it in candidates))
    decision = (pool.get("decision") or {}).get("status")
    if verified:
        blocked = decision != "TRADE" if decision else pool.get("no_trade", False)
    else:
        blocked = (truth.get("no_trade_gate") or {}).get("no_trade")
    cap = min(float(caps.get("effective_position_cap_pct") or 0), 100)
    single = min(float(caps.get("effective_single_cap_pct") or 0), S_TIER_WEIGHT_PCT)
    if blocked or cap <= 0 or single <= 0:
        return []
    held = list(state["open_positions"])
    invested = sum(int(p["shares"]) * float(p.get("latest_price") or p["entry_price"]) for p in held)
    cash = float(state["cash"])
    equity = cash + invested
    remaining = min(cash, equity * cap / 100 - invested)
    orders = []

    def is_a_tier(it):
        vp = it.get("verified_plan") or {}
        return (vp.get("strategy_key") or it.get("strategy_key")) == "first_dip" or (
            vp.get("exit_profile") or it.get("exit_profile")) == "first_dip_quick"

    eligible = (it for it in candidates if can_buy(it.get("stock_code")))
    for item in sorted(eligible, key=is_a_tier):
        if len(held) >= WALLETS["main"]["slots"] or remaining <= 0:
            break
        code = str(item.get("stock_code") or "").strip()
        industry = item.get("industry") or ""
        if (item.get("auction_status") != "EXECUTABLE" or item.get("watch_only")
                or len(code) != 6 or not code.isdigit() or any(p["stock_code"] == code for p in held)
                or str(item.get("stock_name") or "").upper().startswith(("N", "C", "ST", "*ST", "退"))
                or (industry and sum(p.get("industry") == industry for p in held) >= MAX_PER_INDUSTRY)):
            continue
        vp = item.get("verified_plan") or {}
        if vp.get("buy_date") and str(vp["buy_date"])[:10] != now[:10]:
            continue
        if verified and (vp.get("wallet") or item.get("wallet")) != "main":
            continue
        a_tier = is_a_tier(item)
        weight = min(single, float(vp.get("max_slot_weight_pct") or vp.get("slot_weight_pct") or vp.get("weight_pct") or single))
        if a_tier:
            weight = min(weight, FIRST_DIP_WEIGHT_PCT)
        budget = round(min(remaining, equity * weight / 100), 2)
        reference = _sf(item.get("auction_open"), 4)
        if not reference or reference <= 0 or budget <= 0:
            continue
        quantity = entry_quantity(code, now[:10], reference, budget, account or ACCOUNT)
        if quantity <= 0:
            continue
        bucket, label = resolve_style_bucket(item)
        order = {
            "stock_code": code, "stock_name": item.get("stock_name") or code, "industry": industry,
            "lane": item.get("lane") or "swing", "lane_name": item.get("lane_name") or item.get("lane"),
            "style_bucket": bucket, "style_bucket_label": label, "signal_at": now,
            "auction_confirmed_at": pool["auction_confirmed_at"],
            "signal_date": str(truth.get("trade_date") or pool["trade_date"])[:10],
            "auction_open": reference, "budget_yuan": budget, "shares": quantity,
            "strategy_key": vp.get("strategy_key") or item.get("strategy_key"),
            "strategy_label": vp.get("strategy_label") or item.get("strategy_label"),
            "action_tier": "A" if a_tier else "S",
            "exit_profile": ("first_dip_quick" if a_tier else "asymmetric_split") if verified else "four_lanes",
            "stop_ratio": vp.get("stop_ratio") or (0.96 if a_tier else WALLETS["main"]["stop_ratio"]),
            "hard_stop": item.get("hard_stop_price") or item.get("stop_loss_price") or item.get("stop_price"),
            "take_profit_1": item.get("take_profit_1"), "limit_price": vp.get("limit_price"),
            "gap_down_floor_price": vp.get("gap_down_floor_price"),
            "weight_pct": weight, "wallet": "main" if verified else None,
            "wallet_label": WALLETS["main"]["label"] if verified else None,
            "verified_strategy_version": state["verified_strategy_version"], "sell_date": vp.get("sell_date"),
            "selection_rule_version": pool.get("selection_rule_version"),
        }
        orders.append(order)
        held.append(order)
        remaining = round(remaining - budget, 2)
    return orders


def _reject_restricted_buys(book):
    """Archive excluded pending entries before requiring quotes. Existing positions still need marks."""
    for order in list(book.get("pending_orders") or []):
        if not can_buy(order["stock_code"]):
            book["pending_orders"].remove(order)
            book.setdefault("unfilled_orders", []).insert(0, {**order, "reason": "BUY_NOT_PERMITTED"})


def _paper_buy(state, order, bar, day, *, account=None):
    from server.common.research_execution_math import _execution_fee
    from server.engine.causal_replay import ACCOUNT, fill_reason
    from server.engine.verified_strategy import FIRST_DIP_TP_PCT, S4_PARTIAL_TP_PCT

    if not can_buy(order["stock_code"]):
        return "BUY_NOT_PERMITTED"
    if bar["suspended"]:
        return "SUSPENDED"
    stamp, price, volume = bar["minutes"][0]
    if order["signal_at"][:10] != day or order["signal_at"] >= f"{day} {stamp}:00":
        raise ValueError("paper entry lacks an earlier frozen instruction for this session")
    shares = order["shares"]
    reason = fill_reason("BUY", price, volume, shares, bar)
    if reason:
        return reason
    if order.get("limit_price") and price > float(order["limit_price"]):
        return "LIMIT_PRICE_EXCEEDED"
    if order.get("gap_down_floor_price") and price < float(order["gap_down_floor_price"]):
        return "BELOW_PRICE_FLOOR"
    gross = round(price * shares, 2)
    fee = round(_execution_fee(gross, account=account or ACCOUNT, sell=False), 2)
    cost = round(gross + fee, 2)
    if cost > min(order["budget_yuan"], state["cash"]):
        return "BUDGET_EXCEEDED"
    if order["exit_profile"] == "four_lanes":
        stop = float(order.get("hard_stop") or price * .94)
        target = float(order.get("take_profit_1") or price * 1.12)
    else:
        stop = price * float(order["stop_ratio"])
        target = price * (1 + (FIRST_DIP_TP_PCT if order["exit_profile"] == "first_dip_quick" else S4_PARTIAL_TP_PCT) / 100)
    state["cash"] = round(state["cash"] - cost, 2)
    state["open_positions"].append({
        **order, "entry_mode": "qmt_minute_0931", "entry_at": f"{day} {stamp}:00", "entry_date": day,
        "entry_price": price, "entry_fee": fee, "entry_volume_shares": volume, "initial_shares": shares,
        "cost_amount": cost, "initial_cost_amount": cost, "realized_proceeds_yuan": 0.0, "partial_taken": False,
        "hard_stop": round(stop, 4), "stop_price": round(stop, 4), "take_profit_1": round(target, 4),
        "peak_price": price, "holding_days": 0,
    })
    return None


def _queue_paper_exit(pos, at, reason, *, partial=False):
    pos["pending_exit"] = {"signal_at": at, "reason": reason,
                           "shares": (pos["shares"] // 200) * 100 if partial else pos["shares"]}


def _paper_sell(state, pos, bar, at, price, volume, *, account=None):
    from server.common.research_execution_math import _execution_fee
    from server.engine.causal_replay import ACCOUNT, fill_reason
    from server.engine.verified_strategy import S4_BREAKEVEN_BUFFER_PCT

    order = pos["pending_exit"]
    if at <= order["signal_at"] or at[:10] <= pos["entry_date"]:
        return False
    shares = order["shares"]
    reason = fill_reason("SELL", price, volume, shares, bar)
    if reason:
        order.update(last_attempt_at=at, last_rejection=reason)
        return False
    gross = round(price * shares, 2)
    fee = round(_execution_fee(gross, account=account or ACCOUNT, sell=True), 2)
    proceeds = round(gross - fee, 2)
    state["cash"] = round(state["cash"] + proceeds, 2)
    total = round(float(pos.get("realized_proceeds_yuan") or 0) + proceeds, 2)
    del pos["pending_exit"]
    if shares < pos["shares"]:
        stop = max(pos["hard_stop"], round(pos["entry_price"] * (1 + S4_BREAKEVEN_BUFFER_PCT / 100), 4))
        pos.update(shares=pos["shares"] - shares, realized_proceeds_yuan=total, partial_taken=True,
                   partial_exit_date=at[:10], partial_exit_at=at, partial_exit_price=price, partial_exit_fee=fee,
                   partial_exit_volume_shares=volume, partial_exit_signal_at=order["signal_at"],
                   partial_exit_reason=order["reason"], hard_stop=stop, stop_price=stop)
        return False
    cost = float(pos.get("initial_cost_amount") or pos.get("cost_amount") or pos["entry_price"] * shares)
    pos.pop("_day_pv", None)
    pos.pop("_day_vol", None)
    trade = {
        **pos, "shares": pos.get("initial_shares") or shares, "exit_shares": shares,
        "exit_date": at[:10], "exit_at": at, "exit_signal_at": order["signal_at"], "exit_price": price,
        "exit_fee": fee, "exit_volume_shares": volume, "exit_reason": order["reason"],
        "realized_proceeds_yuan": total, "pnl_yuan": round(total - cost, 2),
        "net_ret_pct": round((total / cost - 1) * 100, 2),
    }
    key = "inherited_closed_trades" if pos.get("inherited") else "closed_trades"
    state.setdefault(key, []).insert(0, trade)
    return True


def _paper_close_signal(pos, bar, bear):
    """Daily close, volume and MA decisions are executable only in a later session."""
    from server.engine import verified_strategy as v

    days = pos["holding_days"]
    entry, close = pos["entry_price"], bar["close"]
    gain = (close / entry - 1) * 100
    vr = bar["vol_ratio"]
    profile = pos["exit_profile"]
    if profile == "four_lanes":
        stop = pos["hard_stop"]
        if pos["peak_pnl_pct"] >= 14:
            stop = max(stop, bar["ma5"] or 0, entry * 1.07)
        elif pos["peak_pnl_pct"] >= 8:
            stop = max(stop, entry * 1.01)
        pos["hard_stop"] = pos["stop_price"] = round(stop, 4)
        short = pos.get("lane") in {"short_term", "mainline"}
        if vr is not None and vr >= 1.6 and bar["change_pct"] <= -3.5 and gain < 0:
            return "HEAVY_VOL_DUMP"
        if bar["ma20"] and close < bar["ma20"] * .99:
            return "BREAK_MA20"
        if bear and gain < 2:
            return "MKT_BEAR_DEFENSE"
        if short and days >= 2 and gain < 0:
            return "SHORT_WEAK_EXIT"
        if not short and days >= 8 and gain <= .5:
            return "STAGNANT_ROTATE"
        if days >= (5 if short else 15):
            return "TIME_EXIT"
        if bar["change_pct"] < 0 and vr and vr < 1.1:
            pos["last_diagnosis"] = f"缩量洗盘条件未触发卖出（量比{vr:.2f}）"
        return None
    if close >= bar["limit_up"]:
        return None
    if profile == "first_dip_quick":
        return "FIRST_DIP_TIME_EXIT" if days >= v.FIRST_DIP_MAX_HOLD_DAYS else None
    if (bar["high"] >= entry * (1 + v.S4_CLIMAX_HIGH_PCT / 100)
            and (close / bar["high"] - 1) * 100 <= v.S4_CLIMAX_PULLBACK_PCT
            and vr is not None and vr >= v.S4_CLIMAX_VOL_RATIO):
        if not pos.get("partial_taken") and pos["shares"] >= 200 and close >= bar["open"]:
            return "CLIMAX_PARTIAL"
        return "CLIMAX_TAKE_PROFIT"
    if days == v.S4_TIME_CUT_HOLD_DAY and not pos.get("partial_taken") and gain < v.S4_TIME_CUT_MIN_GAIN_PCT:
        return "TIME_CUT"
    if days >= v.S4_TIME_CUT_HOLD_DAY:
        wide = pos["peak_pnl_pct"] >= v.S4_WIDE_TRAIL_PEAK_PCT
        ma = bar["ma10" if wide else "ma5"]
        drawdown = v.S4_TRAIL_DD2_PCT if wide else v.S4_TRAIL_DD1_PCT
        if (ma and close < ma) or close < pos["peak_price"] * (1 - drawdown / 100):
            return "WIDE_TRAIL_TP" if wide else "MA5_TRAIL_EXIT"
    return "MAX_HOLD_EXIT" if days >= v.S4_MAX_HOLD_DAYS else None


def _prepare_paper_position(pos, bar, day):
    from server.engine import verified_strategy as v

    if bar["suspended"]:
        pos["last_diagnosis"] = "停牌，保留原仓和待卖指令"
        return
    bought = pos["entry_date"] == day
    entry = float(pos["entry_price"])
    profile = pos.setdefault("exit_profile", "asymmetric_split" if pos.get("wallet") else "four_lanes")
    target = v.FIRST_DIP_TP_PCT if profile == "first_dip_quick" else v.S4_PARTIAL_TP_PCT
    pos.setdefault("take_profit_1", round(entry * (1 + target / 100), 4))
    pos.setdefault("hard_stop", pos.get("stop_price") or entry * (.94 if profile == "four_lanes" else (.96 if profile == "first_dip_quick" else .95)))
    pos["holding_days"] = 1 if bought else int(pos.get("holding_days") or 1) + 1
    pos["peak_price"] = float(pos.get("peak_price") or entry)
    pos["_day_pv"] = 0.0
    pos["_day_vol"] = 0.0


def _paper_position_minute(state, pos, bar, day, index, *, account=None):
    from server.engine import verified_strategy as v

    if bar["suspended"]:
        return False
    bought = pos["entry_date"] == day
    entry = pos["entry_price"]
    profile = pos["exit_profile"]
    stamp, price, volume = bar["minutes"][index]
    at = f"{day} {stamp}:00"
    if volume > 0:
        pos["_day_pv"] = float(pos.get("_day_pv") or 0.0) + price * volume
        pos["_day_vol"] = float(pos.get("_day_vol") or 0.0) + volume
    if bought and at <= pos.get("entry_at", day + " 15:00:00"):
        return False
    if pos.get("pending_exit") and _paper_sell(state, pos, bar, at, price, volume, account=account):
        return True
    if volume <= 0:
        return False
    pos["latest_price"] = price
    pos["peak_price"] = max(pos["peak_price"], price)
    if price <= pos["hard_stop"]:
        if not pos.get("pending_exit") or pos["pending_exit"]["shares"] < pos["shares"]:
            if profile == "four_lanes":
                reason = "TRAILING_PROFIT" if pos["hard_stop"] > entry else "STOP_LOSS"
            else:
                reason = "BE_STOP" if pos.get("partial_taken") else "HARD_STOP"
            _queue_paper_exit(pos, at, reason)
    elif (not bought and not pos.get("pending_exit") and not pos.get("partial_taken")
          and pos.get("take_profit_1") and pos["take_profit_1"] <= price < bar["limit_up"]):
        if profile != "asymmetric_split":
            _queue_paper_exit(pos, at, "FIRST_DIP_TP" if profile == "first_dip_quick" else "TAKE_PROFIT")
        elif pos["shares"] >= 200:
            _queue_paper_exit(pos, at, "PARTIAL_TP", partial=True)
        else:
            stop = round(entry * (1 + v.S4_INDIVISIBLE_LOT_BE_PCT / 100), 4)
            pos.update(partial_taken=True, hard_stop=stop, stop_price=stop)
    elif profile == "first_dip_quick" and not bought and not pos.get("pending_exit"):
        vwap = (pos["_day_pv"] / pos["_day_vol"]) if float(pos.get("_day_vol") or 0.0) > 0 else price
        hd = int(pos.get("holding_days") or 1)
        if hd == v.FIRST_DIP_WEAK_CUT_HOLD_DAY and stamp >= v.FIRST_DIP_WEAK_CUT_TIME and price < entry and price < vwap:
            _queue_paper_exit(pos, at, "FIRST_DIP_WEAK_CUT")
        elif hd >= v.FIRST_DIP_MAX_HOLD_DAYS and stamp >= v.FIRST_DIP_TIME_EXIT_TIME and price < bar["limit_up"]:
            _queue_paper_exit(pos, at, "FIRST_DIP_TIME_EXIT")
    return False


def _mark_paper_position(pos, bar, day, bear):
    pos.pop("_day_pv", None)
    pos.pop("_day_vol", None)
    if bar["suspended"]:
        return
    bought = pos["entry_date"] == day
    entry = pos["entry_price"]
    peak = pos["peak_price"]
    # The daily high may precede today's buy. Only post-entry observations contribute on day one.
    peak = peak if bought else max(peak, bar["high"])
    pos.update(latest_price=bar["close"], last_mark_date=day, peak_price=peak,
               peak_pnl_pct=round((peak / entry - 1) * 100, 2),
               unrealized_pnl_pct=round((bar["close"] / entry - 1) * 100, 2),
               last_diagnosis="买入日 T+1 锁仓" if bought else "持仓，未触发卖出")
    if not bought and not pos.get("pending_exit"):
        reason = _paper_close_signal(pos, bar, bear)
        if reason:
            _queue_paper_exit(pos, day + " 15:00:00", reason, partial=reason == "CLIMAX_PARTIAL")
    if pos.get("pending_exit"):
        pos["last_diagnosis"] = f"{pos['pending_exit']['reason']} 待后续可成交分钟"


def _mark_minute_drawdown(state, at):
    equity = round(state["cash"] + sum(p["shares"] * (p.get("latest_price") or p["entry_price"])
                                      for p in state["open_positions"]), 2)
    peak = max(state.get("intraday_peak_equity", state["initial_capital"]), equity)
    state["intraday_peak_equity"] = peak
    drawdown = round(100 * (1 - equity / peak), 2)
    if drawdown > state.get("intraday_max_drawdown_pct", -1):
        state.update(intraday_max_drawdown_pct=drawdown, intraday_drawdown_at=at)


def _review_paper_day(conn, state, day, truth):
    _reject_restricted_buys(state)
    orders = state.get("pending_orders", [])
    evidence = _auction_evidence(state, day)
    frozen = evidence["status"] == "COMPLETE"
    if orders and (not frozen or any(o.get("auction_confirmed_at") != evidence["confirmed_at"]
                                    or o.get("signal_at") != evidence["frozen_at"] for o in orders)):
        for order in orders:
            state.setdefault("unfilled_orders", []).insert(0, {**order, "reason": "NO_VERIFIED_AUCTION_FREEZE"})
        state["pending_orders"] = orders = []
        frozen = False
        evidence.update(status="BLOCKED", reason="NO_VERIFIED_AUCTION_FREEZE")
    names = {p["stock_code"]: p.get("stock_name") or p["stock_code"] for p in [*orders, *state["open_positions"]]}
    bars = _paper_quotes(conn, day, names)
    missing = sorted(set(names) - set(bars))
    if missing:
        state.update(review_status="BLOCKED", blocked_date=day, missing_quotes=missing,
                     blocked_reason="INCOMPLETE_QUOTE_EVIDENCE")
        return
    for p in state["open_positions"]:
        bar = bars[p["stock_code"]]
        if (not bar["suspended"] and p.get("latest_price") and p.get("last_mark_date", "") < day
                and abs(bar["pre_close"] - p["latest_price"]) > .011):
            state.update(review_status="BLOCKED", blocked_date=day, missing_quotes=[p["stock_code"]],
                         blocked_reason="UNVERIFIED_CORPORATE_ACTION")
            return
    # No order can consume a later sale's cash, capital allocation or freed slot.
    for order in orders:
        bar = bars[order["stock_code"]]
        reason = _paper_buy(state, order, bar, day)
        if reason:
            state.setdefault("unfilled_orders", []).insert(0, {
                **order, "reason": reason, "attempt_at": day + " 09:31:00",
                "quote": bar["minutes"][0] if bar["minutes"] else None,
            })
    state["pending_orders"] = []
    trend = truth.get("market_trend_20d") or {}
    bear = (trend.get("status") == "READY" and trend.get("above_ma20") is False
            and float(trend.get("dist_ma20_pct") or 0) <= -.8)
    invested_today = bool(state["open_positions"])
    for pos in state["open_positions"]:
        _prepare_paper_position(pos, bars[pos["stock_code"]], day)
    grid = next((bar["minutes"] for bar in bars.values() if not bar["suspended"]), [])
    for index, (stamp, _, _) in enumerate(grid):
        if not state["open_positions"]:
            break
        state["open_positions"] = [
            pos for pos in state["open_positions"]
            if not _paper_position_minute(state, pos, bars[pos["stock_code"]], day, index)
        ]
        _mark_minute_drawdown(state, f"{day} {stamp}:00")
    for pos in state["open_positions"]:
        _mark_paper_position(pos, bars[pos["stock_code"]], day, bear)
    equity = round(state["cash"] + sum(p["shares"] * float(p.get("latest_price") or p["entry_price"])
                                      for p in state["open_positions"]), 2)
    nav = round(equity / state["initial_capital"], 4)
    peak = max(state["peak_nav"], nav)
    dd = round((1 - nav / peak) * 100, 2)
    defense = frozen and not invested_today and not orders
    point = {
        "auction_evidence": evidence,
        "trade_date": day, "nav": nav, "total_equity": equity,
        "cash_pct": round(100 * state["cash"] / equity, 1) if equity else 0,
        "open_positions": len(state["open_positions"]), "cash_defense": defense,
        "eff_pos_cap_pct": state.get("auction_cap_pct") if frozen else None,
        "market_median_pct": (truth.get("metrics") or {}).get("return_median_pct"),
        "strategy_version": state["verified_strategy_version"] if frozen else None,
        "selection_rule_version": state.get("auction_selection_rule_version") if frozen else None,
    }
    state.update(last_trade_date=day, last_review_date=day, review_status="COMPLETE", blocked_date="", missing_quotes=[], blocked_reason="",
                 nav=nav, peak_nav=peak, max_drawdown_pct=max(state["max_drawdown_pct"], dd),
                 cum_return_pct=round(100 * (nav - 1), 2), cash_defense_days=state["cash_defense_days"] + int(defense),
                 equity_curve=[*state["equity_curve"], point][-90:])


def _catch_up_paper_days(conn, state, before):
    """Recover missing sessions in sequence. Never manufacture missed opening decisions."""
    pending = state.get("pending_orders") or []
    start = state.get("blocked_date") or (pending[0]["signal_at"][:10] if pending else "")
    if not start and state["open_positions"] and state.get("last_review_date"):
        start = (date.fromisoformat(state["last_review_date"]) + timedelta(days=1)).isoformat()
    if not start or start >= before:
        return
    sessions = {str(d)[:10] for d in conn.execute(text("""
        SELECT /*+ MAX_EXECUTION_TIME(3000) */ trade_date FROM si_trade_calendar
         WHERE trade_status=1 AND trade_date>=:start AND trade_date<:end ORDER BY trade_date LIMIT 9
    """), {"start": start, "end": before}).scalars()}
    if pending or state.get("blocked_date"):
        sessions.add(start)
    for index, day in enumerate(sorted(sessions)):
        if index == 8:
            state.update(review_status="BLOCKED", blocked_date=day, blocked_reason="CATCHUP_LIMIT")
            return
        previous_truth = state.get("blocked_truth", {}) if day == state.get("blocked_date") else {}
        _review_paper_day(conn, state, day, previous_truth)
        if state.get("blocked_date"):
            return
        state.pop("blocked_truth", None)
        if not state["open_positions"]:
            return


def sync_unified_paper_ledger(
    engine, *, market_truth: dict[str, Any], action_pool: dict[str, Any], effective_caps: dict[str, Any],
    mode: str = "review",
) -> dict[str, Any]:
    """Freeze before the open. Settle from full minute evidence after close. No broker orders."""
    from server.engine.gj_live_broker import _kv_get, _kv_set
    from server.engine.causal_replay import ACCOUNT
    from server.engine.verified_strategy import SELECTION_RULE_VERSION

    if mode not in {"review", "auction"}:
        raise ValueError("invalid paper ledger mode")
    signal_day = str(market_truth.get("trade_date") or action_pool.get("trade_date") or "")[:10]
    day = (str(action_pool.get("execution_date") or market_truth.get("applicable_trade_date") or "")[:10]
           if mode == "auction" else signal_day)
    with engine.begin() as conn:
        raw = _kv_get(conn, KEY_UNIFIED_PAPER_LEDGER, None, for_update=True)
        state = _causal_paper_state(raw)
        now = _now_shanghai_str()
        if (not day or day <= state.get("last_review_date", "") or day < state.get("last_auction_date", "")
                or day < (state.get("blocked_date") or "") or day < (state.get("last_trade_date") or "")
                or day > now[:10] or (mode == "review" and now < day + " 15:00:00")):
            return _summarize_unified_paper_state(state)
        if mode == "auction":
            if (not _confirmed_auction(action_pool, signal_day, day, now)
                    or date.fromisoformat(day).weekday() >= 5
                    or (market_truth.get("applicable_trade_date") and str(market_truth["applicable_trade_date"])[:10] != day)
                    or state.get("last_auction_date") == day
                    or action_pool.get("selection_rule_version") != SELECTION_RULE_VERSION
                    or action_pool.get("verified_strategy_version") not in (None, "", state["verified_strategy_version"])):
                return _summarize_unified_paper_state(state)
        _catch_up_paper_days(conn, state, day)
        if not state.get("blocked_date") or (state["blocked_date"] == day and mode == "review"):
            if mode == "auction":
                now = _now_shanghai_str()
                if _confirmed_auction(action_pool, signal_day, day, now):
                    state.update(pending_orders=_freeze_paper_buys(state, action_pool, market_truth, effective_caps, now),
                                 auction_confirmed_at=action_pool["auction_confirmed_at"],
                                 auction_selection_rule_version=action_pool.get("selection_rule_version"),
                                 last_auction_date=day, auction_frozen_at=now, last_trade_date=day,
                                 auction_cap_pct=effective_caps.get("effective_position_cap_pct"), review_status="NOT_STARTED")
            else:
                _review_paper_day(conn, state, day, market_truth)
                if state.get("blocked_date"):
                    state["blocked_truth"] = {"market_trend_20d": market_truth.get("market_trend_20d"),
                                              "metrics": market_truth.get("metrics")}
                else:
                    state.pop("blocked_truth", None)
        state.update(updated_at=now, cost_model=dict(ACCOUNT))
        _kv_set(conn, KEY_UNIFIED_PAPER_LEDGER, state, updated_by="unified_paper_ledger")
    return _summarize_unified_paper_state(state)


def record_shadow_snapshot(engine, cockpit_payload: dict[str, Any]) -> dict[str, Any]:
    """Idempotently record today's immutable 09:26 shadow-ledger signals (zero-DDL, never touches real broker)."""
    from server.engine.gj_live_broker import _kv_get, _kv_set

    td = str(cockpit_payload.get("trade_date") or "")[:10]
    if not td:
        return {"recorded": 0, "trade_date": "", "status": "empty"}
    pb = cockpit_payload.get("playbooks") or {}
    items = []
    for key, track in (("dragons", "TRACK_A_DRAGON"), ("pullbacks", "TRACK_B_ALL_WEATHER")):
        eligible = [x for x in pb.get(key) or [] if can_buy(x.get("stock_code"))]
        items.extend((track, x) for x in eligible[:3])
    recorded = 0
    now_str = _now_shanghai_str()
    with engine.begin() as conn:
        rows = list(_kv_get(conn, KEY_SHADOW_LEDGER, [], for_update=True) or [])
        existing_idx = {
            (str(r.get("trade_date")), str(r.get("track")), str(r.get("stock_code"))): idx
            for idx, r in enumerate(rows)
        }
        for track, x in items:
            code = str(x.get("stock_code") or "")
            if not code:
                continue
            lt = x.get("auction_light") or {}
            new_open = _sf(lt.get("live_open") or x.get("auction_open"))
            new_light = str(lt.get("code") or "STANDBY")[:32]
            key = (td, track, code)
            if key in existing_idx:
                old_row = rows[existing_idx[key]]
                # Allow real 09:26 auction data to upgrade a prior STANDBY/None placeholder
                if old_row.get("auction_open") is None and (new_open is not None or new_light != "STANDBY"):
                    old_row["auction_open"] = new_open
                    old_row["auction_light"] = new_light
                    old_row["recorded_at"] = now_str
                    recorded += 1
                continue
            rows.insert(
                0,
                {
                    "trade_date": td,
                    "track": track,
                    "stock_code": code,
                    "stock_name": str(x.get("stock_name") or code)[:60],
                    "signal_close": float(x.get("close") or 0),
                    "auction_open": new_open,
                    "auction_light": new_light,
                    "rec_pos_pct": float((x.get("atr_sizing") or {}).get("rec_pos_pct") or 0),
                    "hard_stop": _sf(x.get("hard_stop")),
                    "recorded_at": now_str,
                },
            )
            existing_idx = {k: v + 1 for k, v in existing_idx.items()}
            existing_idx[key] = 0
            recorded += 1
        if recorded:
            _kv_set(conn, KEY_SHADOW_LEDGER, rows[:200], updated_by="solo_shadow")
    return {"status": "ok", "trade_date": td, "recorded": recorded, "total_candidates": len(items)}


def get_shadow_and_deviation_summary(conn, td: str, actual_holding_codes: set[str]) -> dict[str, Any]:
    """Return forward shadow-ledger stats + execution deviation ledger (Signal vs Actual)."""
    from server.engine.gj_live_broker import _kv_get

    try:
        rows = list(_kv_get(conn, KEY_SHADOW_LEDGER, []) or [])[:30]
    except Exception:
        rows = []

    if not rows:
        return {
            "total_records": 0,
            "settled_count": 0,
            "win_rate_pct": None,
            "avg_ret_pct": None,
            "recent": [],
            "execution_deviation": {
                "followed_count": 0,
                "missed_count": 0,
                "unplanned_holdings": sorted(actual_holding_codes),
                "summary": "尚未记录 09:26 影子快照；点击「📌 锁定今日影子快照」开启真实前瞻追踪。",
            },
        }

    codes = list({str(r["stock_code"]) for r in rows})
    ph = ",".join(f":sc{i}" for i in range(len(codes)))
    latest_px = {
        str(r["stock_code"]): float(r["close"])
        for r in conn.execute(
            text(f"SELECT stock_code, close FROM sm_stock_kline WHERE k_type = 1 AND adjust_type = 0 AND trade_date = :d AND stock_code IN ({ph})"),
            {"d": td, **{f"sc{i}": c for i, c in enumerate(codes)}},
        ).mappings().all()
    }

    paper = _kv_get(conn, KEY_UNIFIED_PAPER_LEDGER, {}) or {}
    settled = {
        (t["stock_code"], t["signal_date"], t["entry_date"]): t
        for t in paper.get("closed_trades", []) if t.get("entry_mode") == "qmt_minute_0931"
        and t.get("signal_date") and t.get("exit_at") and t["exit_at"][:10] <= td and not t.get("inherited")
    }
    recent = []
    rets = {}
    shadow_codes = set()
    for r in rows:
        c = str(r["stock_code"])
        shadow_codes.add(c)
        recorded = str(r.get("recorded_at") or "")
        key = (c, str(r["trade_date"]), recorded[:10])
        trade = settled.get(key)
        if trade and not (trade["signal_at"] <= recorded < trade["entry_at"]):
            trade = None
        cur = latest_px.get(c)
        ret_pct = trade["net_ret_pct"] if trade else None
        if trade:
            rets[key] = ret_pct
        recent.append({
            "trade_date": str(r["trade_date"]),
            "track": str(r["track"]),
            "stock_code": c,
            "stock_name": str(r["stock_name"]),
            "entry_px": trade["entry_price"] if trade else None,
            "entry_at": trade["entry_at"] if trade else None,
            "exit_at": trade["exit_at"] if trade else None,
            "basis": "SETTLED_SIMULATION" if trade else "SIGNAL_ONLY",
            "latest_px": round(cur, 2) if cur else None,
            "ret_pct": ret_pct,
            "auction_light": str(r["auction_light"]),
            "rec_pos_pct": float(r["rec_pos_pct"] or 0),
            "in_actual_holdings": c in actual_holding_codes,
        })

    followed = len(shadow_codes & actual_holding_codes)
    missed = len(shadow_codes - actual_holding_codes)
    unplanned = sorted(actual_holding_codes - shadow_codes)
    win_rate = round(sum(1 for x in rets.values() if x > 0) / len(rets) * 100.0, 1) if rets else None
    avg_ret = round(float(np.mean(list(rets.values()))), 2) if rets else None

    return {
        "total_records": len(rows),
        "settled_count": len(rets),
        "win_rate_pct": win_rate,
        "avg_ret_pct": avg_ret,
        "recent": recent[:10],
        "execution_deviation": {
            "followed_count": followed,
            "missed_count": missed,
            "unplanned_holdings": unplanned,
            "summary": f"影子信号与现有持仓重合 {followed} 只 · 未持有 {missed} 只 · 计划外持仓 {len(unplanned)} 只" + (f" ({','.join(unplanned[:4])})" if unplanned else ""),
        },
    }
