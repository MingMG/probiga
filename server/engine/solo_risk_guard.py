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
UNIFIED_PAPER_FRICTION_PCT = 0.15


def _default_unified_paper_state() -> dict[str, Any]:
    from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION

    return {
        "schema": "probiga.unified-four-lane-paper-ledger.v1",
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
    v_days = sum(1 for e in eq_curve if e.get("strategy_version") == VERIFIED_STRATEGY_VERSION)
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
            f"S4主力≤50%优先 + 驯化强龙头补位≤30%(弱12%)"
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
        "schema": str(state.get("schema") or "probiga.unified-four-lane-paper-ledger.v1"),
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "verified_validation_days": v_days,
        "verified_validation_target_days": 20,
        "verified_validation_label": f"模拟盘实盘前检验进度：{v_days}/20 个交易日（版本 {VERIFIED_STRATEGY_VERSION}）",
        "mode": "SIMULATION_ONLY",
        "label": f"Plan B 5万纯股最多2只自动模拟盘（SIMULATION_ONLY · {VERIFIED_STRATEGY_VERSION}）",
        "entry_timing_rule": "09:26 开盘价买入（5万最多2只 · S4主力≤50%优先，主线需红开50%~85%；驯化强龙头补1槽≤30%/弱市12%）· S4(-5%止损/+7.5%半仓提保本/MA5→MA10) / 龙头(-8~-11%止损/+4.5%快盈/封板锁仓/T+3收盘清)",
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
    state = dict(raw) if isinstance(raw, dict) else _default_unified_paper_state()
    return _summarize_unified_paper_state(state)


def sync_unified_paper_ledger(
    engine,
    *,
    market_truth: dict[str, Any],
    action_pool: dict[str, Any],
    effective_caps: dict[str, Any],
    mode: str = "review",
) -> dict[str, Any]:
    """Automatically run unified 4-lane paper trading loop (SIMULATION_ONLY, zero real orders).

    1. ``mode == "review"`` (18:15 post-close): marks open paper positions against real
       ``sm_stock_kline`` on ``trade_date`` and settles hard-stop / take-profit / max-hold-day exits
       with 0.15% round-trip friction. NEVER opens next-day positions prematurely.
    2. ``mode == "auction"`` (09:26 next-morning auction): opens new paper positions from the
       final pool (including 08:30 premarket additions) ONLY for ``EXECUTABLE`` green-light targets
       at live/auction prices, respecting ``effective_position_cap_pct`` and elastic/steady mix.
    """
    from server.engine.gj_live_broker import _kv_get, _kv_set
    from server.engine.market_truth import resolve_style_bucket

    td = str(market_truth.get("trade_date") or action_pool.get("trade_date") or "")[:10]
    if not td:
        return _summarize_unified_paper_state(_default_unified_paper_state())
    exec_td = (
        str(action_pool.get("execution_date") or market_truth.get("applicable_trade_date") or td)[:10]
        if mode == "auction"
        else td
    )

    now_str = _now_shanghai_str()
    eff_pos_cap = max(0, min(100, int(effective_caps.get("effective_position_cap_pct") or 0)))
    eff_single_cap = max(0.0, min(100.0, float(effective_caps.get("effective_single_cap_pct") or 0)))
    cap_binding_src = str(effective_caps.get("binding_source") or "").strip()
    no_trade = bool((market_truth.get("no_trade_gate") or {}).get("no_trade"))
    med_pct = float((market_truth.get("metrics") or {}).get("return_median_pct") or 0.0)
    candidates = list(action_pool.get("flat_items") or [])

    with engine.begin() as conn:
        raw = _kv_get(conn, KEY_UNIFIED_PAPER_LEDGER, None, for_update=True)
        state = dict(raw) if isinstance(raw, dict) else _default_unified_paper_state()
        # Reject out-of-order historical review replays so D-1 never overwrites D's curve or positions.
        prev_review_td = str(state.get("last_review_date") or "")[:10]
        if mode == "review" and prev_review_td and td < prev_review_td:
            return _summarize_unified_paper_state(state)
        init_cap = float(state.get("initial_capital") or UNIFIED_PAPER_INITIAL_CASH)
        cash = float(state.get("cash") if state.get("cash") is not None else init_cap)
        open_positions: list[dict[str, Any]] = [dict(p) for p in (state.get("open_positions") or [])]
        closed_trades: list[dict[str, Any]] = [dict(t) for t in (state.get("closed_trades") or [])]
        equity_curve: list[dict[str, Any]] = [dict(e) for e in (state.get("equity_curve") or [])]

        from server.engine.verified_strategy import (
            ETF_TREND_BUDGET_YUAN,
            MAX_PER_INDUSTRY,
            S4_BREAKEVEN_BUFFER_PCT,
            S4_CLIMAX_HIGH_PCT,
            S4_CLIMAX_PULLBACK_PCT,
            S4_CLIMAX_VOL_RATIO,
            S4_INDIVISIBLE_LOT_BE_PCT,
            S4_MAX_HOLD_DAYS,
            S4_PARTIAL_TP_PCT,
            S4_TIME_CUT_HOLD_DAY,
            S4_TIME_CUT_MIN_GAIN_PCT,
            S4_TRAIL_DD1_PCT,
            S4_TRAIL_DD2_PCT,
            S4_WIDE_TRAIL_PEAK_PCT,
            TAMED_LEADER_MAX_HOLD_DAYS,
            TAMED_LEADER_MAX_WEIGHT_PCT,
            TAMED_LEADER_QUICK_TP_PCT,
            VERIFIED_STRATEGY_VERSION,
            WALLETS,
        )

        is_verified_pool = bool(
            action_pool.get("verified_strategy_version")
            or any(isinstance(it.get("verified_plan"), Mapping) or it.get("wallet") in WALLETS for it in candidates)
        )
        if is_verified_pool:
            vdec = action_pool.get("decision") if isinstance(action_pool.get("decision"), Mapping) else {}
            if vdec:
                no_trade = str(vdec.get("status") or "").upper() != "TRADE"
            elif "no_trade" in action_pool:
                no_trade = bool(action_pool.get("no_trade"))
            else:
                no_trade = not bool(candidates)
            if cap_binding_src not in {"", "action_policy"} and eff_pos_cap <= 0:
                no_trade = True
        legacy_archived_positions: list[dict[str, Any]] = list(state.get("legacy_archived_positions") or [])
        legacy_pre_verified_snapshot = state.get("legacy_pre_verified_snapshot")
        migrated_version = False
        if is_verified_pool:
            prev_ver = str(state.get("verified_strategy_version") or "")
            legacy_open = [
                p for p in open_positions
                if p.get("verified_strategy_version") != VERIFIED_STRATEGY_VERSION
            ]
            verified_open = [
                p for p in open_positions
                if p.get("verified_strategy_version") == VERIFIED_STRATEGY_VERSION
            ]
            version_switched = bool(prev_ver and prev_ver != VERIFIED_STRATEGY_VERSION)
            if legacy_open or (version_switched and not verified_open):
                migrated_version = True
                legacy_pre_verified_snapshot = {
                    "archived_at": now_str,
                    "previous_version": prev_ver or "legacy",
                    "reason": f"策略升级至 {VERIFIED_STRATEGY_VERSION}，旧模拟仓可逆归档，新策略独立从5万初始资金起算",
                    "initial_capital": round(init_cap, 2),
                    "nav": float(state.get("nav") or 1.0),
                    "cash": round(cash, 2),
                    "closed_trades_count": len(closed_trades),
                    "closed_trades": list(closed_trades[:120]),
                }
                for lp in legacy_open:
                    legacy_archived_positions.append({
                        **lp,
                        "archived_at": now_str,
                        "archive_reason": f"策略升级至 {VERIFIED_STRATEGY_VERSION}，旧策略模拟仓归档留存",
                    })
                open_positions = verified_open
                if not verified_open:
                    init_cap = UNIFIED_PAPER_INITIAL_CASH
                    cash = init_cap
                    closed_trades = [t for t in closed_trades if t.get("verified_strategy_version") == VERIFIED_STRATEGY_VERSION]
                    state["peak_nav"] = 1.0
                    state["max_drawdown_pct"] = 0.0
                    state["cash_defense_days"] = 0

        # Step 1: Mark-to-market & exit settlement using real sm_stock_kline bars (with MA5/MA20 & vol_ratio for washout vs dump)
        held_codes = sorted({str(p.get("stock_code") or "").zfill(6) for p in open_positions if p.get("stock_code")})
        bars_today: dict[str, dict[str, float]] = {}
        mt20_state = market_truth.get("market_trend_20d") or {}
        mkt_bear_break = bool(
            mt20_state.get("status") == "READY"
            and mt20_state.get("above_ma20") is False
            and float(mt20_state.get("dist_ma20_pct") or 0.0) <= -0.8
        )
        if held_codes and mode == "review":
            ph = ",".join(f":pc{i}" for i in range(len(held_codes)))
            s_hist = (datetime.strptime(td, "%Y-%m-%d").date() - timedelta(days=40)).isoformat()
            from server.common.scheduler_tasks import table_columns as _tbl_cols
            kline_cols = _tbl_cols(engine, "sm_stock_kline")
            qs_sel = ", quality_status" if "quality_status" in kline_cols else ""
            rows = conn.execute(
                text(
                    f"SELECT stock_code, trade_date, open, high, low, close, volume, change_pct{qs_sel} "
                    f"FROM sm_stock_kline "
                    f"WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :s AND :d AND stock_code IN ({ph}) "
                    f"ORDER BY stock_code, trade_date ASC"
                ),
                {"s": s_hist, "d": td, **{f"pc{i}": c for i, c in enumerate(held_codes)}},
            ).mappings().all()
            hist_by_code: dict[str, list[dict[str, Any]]] = {}
            for r in rows:
                c_key = str(r["stock_code"]).zfill(6)
                hist_by_code.setdefault(c_key, []).append(dict(r))
            for c_key, seq in hist_by_code.items():
                td_bars = [x for x in seq if str(x.get("trade_date") or "")[:10] == td]
                if not td_bars:
                    continue
                cur_b = td_bars[-1]
                closes = [float(x["close"] or 0.0) for x in seq if float(x["close"] or 0.0) > 0]
                vols = [float(x["volume"] or 0.0) for x in seq]
                ma5_v = sum(closes[-5:]) / 5.0 if len(closes) >= 5 else 0.0
                ma10_v = sum(closes[-10:]) / 10.0 if len(closes) >= 10 else 0.0
                ma20_v = sum(closes[-20:]) / 20.0 if len(closes) >= 20 else 0.0
                prev_vols = [v for v in vols[:-1][-5:] if v > 0]
                cur_vol = float(cur_b.get("volume") or 0.0)
                vol_ratio = (cur_vol / (sum(prev_vols) / len(prev_vols))) if (cur_vol > 0 and prev_vols) else 1.0
                chg_v = float(cur_b.get("change_pct") or 0.0)
                bars_today[c_key] = {
                    "open": float(cur_b["open"] or cur_b["close"] or 0.0),
                    "high": float(cur_b["high"] or cur_b["close"] or 0.0),
                    "low": float(cur_b["low"] or cur_b["close"] or 0.0),
                    "close": float(cur_b["close"] or 0.0),
                    "volume": cur_vol,
                    "quality_status": str(cur_b.get("quality_status") or "").upper(),
                    "change_pct": chg_v,
                    "ma5": ma5_v,
                    "ma10": ma10_v,
                    "ma20": ma20_v,
                    "vol_ratio": vol_ratio,
                }

        remaining_open: list[dict[str, Any]] = []

        for pos in open_positions:
            code = str(pos.get("stock_code") or "").zfill(6)
            entry_date = str(pos.get("entry_date") or "")[:10]
            last_mark = str(pos.get("last_mark_date") or entry_date)[:10]
            entry_px = float(pos.get("entry_price") or 0.0)
            is_verified_pos = bool(pos.get("verified_strategy_version") or pos.get("wallet") in WALLETS)
            w_key = str(pos.get("wallet") or "main")
            def_stop_ratio = float((WALLETS.get(w_key) or {}).get("stop_ratio") or 0.95) if is_verified_pos else 0.94
            stop_px = float(pos.get("hard_stop") or pos.get("stop_price") or (round(entry_px * def_stop_ratio, 4) if entry_px > 0 else 0.0))
            if stop_px > 0:
                pos["hard_stop"] = round(stop_px, 4)
                pos["stop_price"] = round(stop_px, 4)
            bar = bars_today.get(code)
            if not bar or bar["close"] <= 0:
                remaining_open.append(pos)
                continue
            if entry_date > td or (last_mark and td < last_mark):
                remaining_open.append(pos)
                continue

            shares = int(pos.get("shares") or 0)
            cls_pnl = ((bar["close"] / entry_px) - 1.0) * 100.0 if entry_px > 0 else 0.0
            if is_verified_pos:
                # Plan B dual-profile verified exit:
                #  - au_quick (tamed_leader): -8%/-11% stop, sealed ZT lock, intraday +4.5% QUICK_TP, Day 3 close exit.
                #  - asymmetric_split (S4): -5% hard stop, sealed ZT lock, +7.5% sell-half + BE, Day 3 <+2% cut, MA5->MA10.
                is_au_quick = (
                    str(pos.get("exit_profile") or "") == "au_quick"
                    or str(pos.get("strategy_key") or "") == "tamed_leader"
                )
                half_fee = UNIFIED_PAPER_FRICTION_PCT / 2.0 / 100.0
                init_shares = int(pos.get("initial_shares") or shares)
                init_cost = float(
                    pos.get("initial_cost_amount")
                    or pos.get("cost_amount")
                    or (init_shares * entry_px * (1.0 + half_fee))
                )
                realized_proc = float(pos.get("realized_proceeds_yuan") or 0.0)
                partial_taken = bool(pos.get("partial_taken"))
                prev_peak_px = float(pos.get("peak_price") or entry_px or bar["close"])
                hi_v = float(bar.get("high") or bar["close"])
                lo_v = float(bar.get("low") or bar["close"])
                op_v = float(bar.get("open") or bar["close"])
                cl_v = float(bar["close"])
                if entry_date == td:
                    peak_px = max(prev_peak_px, hi_v)
                    peak_pnl = ((peak_px / entry_px - 1.0) * 100.0) if entry_px > 0 else 0.0
                    pos["latest_price"] = round(cl_v, 4)
                    pos["last_mark_date"] = td
                    pos["holding_days"] = 1
                    pos["peak_price"] = round(peak_px, 4)
                    pos["peak_pnl_pct"] = round(peak_pnl, 2)
                    pos["unrealized_pnl_pct"] = round(cls_pnl, 2)
                    if is_au_quick:
                        pos["last_diagnosis"] = f"驯化龙头第1天(T+1锁仓) · 硬止损 {stop_px:.2f} · 次日冲+{TAMED_LEADER_QUICK_TP_PCT:.1f}%落袋/封板锁仓"
                    else:
                        pos["last_diagnosis"] = f"买入第1天(T+1锁仓) · 硬止损 {stop_px:.2f} (-5%) · 达+7.5%卖一半提保本"
                    remaining_open.append(pos)
                    continue
                hold_days = max(2, int(pos.get("holding_days") or 1) + (1 if last_mark < td else 0))
                is_suspended = (bar.get("volume", 1.0) <= 0) or (bar.get("quality_status") == "SUSPENDED")
                board_limit = 19.5 if code.startswith(("30", "68")) else (29.5 if code.startswith(("8", "4", "92")) else 9.5)
                is_limit_down_locked = (
                    bar.get("high", 0.0) > 0
                    and abs(bar.get("high", 0.0) - bar.get("low", 0.0)) < 1e-6
                    and bar.get("change_pct", 0.0) <= -board_limit
                )
                is_limit_up_sealed = (
                    bar.get("high", 0.0) > 0
                    and abs(bar.get("close", 0.0) - bar.get("high", 0.0)) < 1e-6
                    and bar.get("change_pct", 0.0) >= board_limit
                )
                ma5_v = float(bar.get("ma5") or 0.0)
                ma10_v = float(bar.get("ma10") or 0.0)
                vr_v = float(bar.get("vol_ratio") or 1.0)
                pullback_from_hi = ((cl_v / hi_v - 1.0) * 100.0) if hi_v > 0 else 0.0
                peak_px = max(prev_peak_px, hi_v)
                peak_pnl = ((peak_px / entry_px - 1.0) * 100.0) if entry_px > 0 else 0.0

                exit_reason = ""
                exit_px = cl_v
                if not is_suspended and not is_limit_down_locked:
                    # 1. Conservative hard/breakeven stop check before upside actions
                    if stop_px > 0 and (lo_v <= stop_px or cl_v <= stop_px):
                        exit_reason = "BE_STOP" if (partial_taken and entry_px > 0 and stop_px >= entry_px) else "HARD_STOP"
                        exit_px = min(op_v, stop_px) if (lo_v <= stop_px and op_v > 0) else cl_v
                    elif is_limit_up_sealed:
                        exit_reason = ""  # Sealed limit-up: lock & ride main wave!
                    elif is_au_quick:
                        # Tamed Leader au_quick exit: intraday +4.5% quick TP or Day 3 (T+3) close time exit
                        qtp_px = round(entry_px * (1.0 + TAMED_LEADER_QUICK_TP_PCT / 100.0), 4) if entry_px > 0 else 0.0
                        if qtp_px > 0 and hi_v >= qtp_px:
                            exit_reason = "QUICK_TP"
                            exit_px = max(op_v, qtp_px) if op_v > 0 else qtp_px
                        elif hold_days >= TAMED_LEADER_MAX_HOLD_DAYS:
                            exit_reason = "QUICK_TIME_EXIT"
                            exit_px = cl_v
                    else:
                        # 2. Climax blowoff (high >= +7%, pullback <= -4.5%, vol >= 1.8x)
                        is_climax = (
                            entry_px > 0
                            and hi_v >= entry_px * (1.0 + S4_CLIMAX_HIGH_PCT / 100.0)
                            and pullback_from_hi <= S4_CLIMAX_PULLBACK_PCT
                            and vr_v >= S4_CLIMAX_VOL_RATIO
                        )
                        if is_climax:
                            if not partial_taken and shares >= 200 and cl_v >= op_v:
                                sell_sh = (shares // 200) * 100
                                part_proc = round(sell_sh * cl_v * (1.0 - half_fee), 2)
                                cash = round(cash + part_proc, 2)
                                realized_proc = round(realized_proc + part_proc, 2)
                                shares -= sell_sh
                                partial_taken = True
                                stop_px = max(stop_px, round(entry_px * (1.0 + S4_BREAKEVEN_BUFFER_PCT / 100.0), 4))
                                pos["shares"] = shares
                                pos["realized_proceeds_yuan"] = realized_proc
                                pos["partial_taken"] = True
                                pos["partial_exit_date"] = td
                                pos["partial_exit_price"] = round(cl_v, 4)
                                pos["hard_stop"] = round(stop_px, 4)
                                pos["stop_price"] = round(stop_px, 4)
                            else:
                                exit_reason = "CLIMAX_TAKE_PROFIT"
                                exit_px = cl_v

                        # 3. First-tier +7.5% partial take-profit + breakeven stop promotion
                        if (
                            not exit_reason
                            and not partial_taken
                            and entry_px > 0
                            and hi_v >= entry_px * (1.0 + S4_PARTIAL_TP_PCT / 100.0)
                        ):
                            tp_px = round(entry_px * (1.0 + S4_PARTIAL_TP_PCT / 100.0), 4)
                            fill_tp = max(op_v, tp_px) if op_v > 0 else tp_px
                            if shares >= 200:
                                sell_sh = (shares // 200) * 100
                                part_proc = round(sell_sh * fill_tp * (1.0 - half_fee), 2)
                                cash = round(cash + part_proc, 2)
                                realized_proc = round(realized_proc + part_proc, 2)
                                shares -= sell_sh
                                partial_taken = True
                                stop_px = max(stop_px, round(entry_px * (1.0 + S4_BREAKEVEN_BUFFER_PCT / 100.0), 4))
                                pos["shares"] = shares
                                pos["realized_proceeds_yuan"] = realized_proc
                                pos["partial_taken"] = True
                                pos["partial_exit_date"] = td
                                pos["partial_exit_price"] = round(fill_tp, 4)
                                pos["hard_stop"] = round(stop_px, 4)
                                pos["stop_price"] = round(stop_px, 4)
                            else:
                                # Indivisible 100-share lot: hold full lot and tighten stop above entry (+1.0%)
                                partial_taken = True
                                stop_px = max(stop_px, round(entry_px * (1.0 + S4_INDIVISIBLE_LOT_BE_PCT / 100.0), 4))
                                pos["partial_taken"] = True
                                pos["hard_stop"] = round(stop_px, 4)
                                pos["stop_price"] = round(stop_px, 4)

                        # 4. Day-3 dead-money time cut & Day 3+ uncapped MA5 -> MA10 trailing runner
                        if not exit_reason:
                            if hold_days == S4_TIME_CUT_HOLD_DAY and not partial_taken and cls_pnl < S4_TIME_CUT_MIN_GAIN_PCT:
                                exit_reason = "TIME_CUT"
                                exit_px = cl_v
                            elif hold_days >= S4_TIME_CUT_HOLD_DAY:
                                if peak_pnl >= S4_WIDE_TRAIL_PEAK_PCT:
                                    wide_dd_px = peak_px * (1.0 - S4_TRAIL_DD2_PCT / 100.0)
                                    if (ma10_v > 0 and cl_v < ma10_v) or cl_v < wide_dd_px:
                                        exit_reason = "WIDE_TRAIL_TP"
                                        exit_px = cl_v
                                else:
                                    trail_dd_px = peak_px * (1.0 - S4_TRAIL_DD1_PCT / 100.0)
                                    if (ma5_v > 0 and cl_v < ma5_v) or cl_v < trail_dd_px:
                                        exit_reason = "MA5_TRAIL_EXIT"
                                        exit_px = cl_v
                        if not exit_reason and hold_days >= S4_MAX_HOLD_DAYS:
                            exit_reason = "MAX_HOLD_EXIT"
                            exit_px = cl_v

                if exit_reason:
                    final_proc = round(shares * exit_px * (1.0 - half_fee), 2)
                    cash = round(cash + final_proc, 2)
                    total_proc = round(realized_proc + final_proc, 2)
                    pnl_yuan = round(total_proc - init_cost, 2)
                    net_ret_pct = round((total_proc / init_cost - 1.0) * 100.0, 2) if init_cost > 0 else 0.0
                    closed_trades.insert(
                        0,
                        {
                            "stock_code": code,
                            "stock_name": str(pos.get("stock_name") or code),
                            "lane": str(pos.get("lane") or "short_term"),
                            "lane_name": str(pos.get("strategy_label") or pos.get("lane_name") or "S4小亏大赚主仓"),
                            "wallet": w_key,
                            "strategy_key": str(pos.get("strategy_key") or ""),
                            "verified_strategy_version": str(pos.get("verified_strategy_version") or VERIFIED_STRATEGY_VERSION),
                            "entry_date": entry_date,
                            "exit_date": td,
                            "entry_price": round(entry_px, 4),
                            "exit_price": round(exit_px, 4),
                            "shares": init_shares,
                            "exit_shares": shares,
                            "partial_taken": partial_taken,
                            "holding_days": hold_days,
                            "exit_reason": exit_reason,
                            "net_ret_pct": net_ret_pct,
                            "pnl_yuan": pnl_yuan,
                        },
                    )
                    continue
                pos["latest_price"] = round(cl_v, 4)
                pos["last_mark_date"] = td
                pos["holding_days"] = hold_days
                pos["unrealized_pnl_pct"] = round(cls_pnl, 2)
                pos["peak_price"] = round(peak_px, 4)
                pos["peak_pnl_pct"] = round(peak_pnl, 2)
                if is_suspended:
                    pos["last_diagnosis"] = "今日停牌无法成交卖出 · 顺延至复牌日"
                elif is_limit_down_locked:
                    pos["last_diagnosis"] = "今日一字跌停无法卖出 · 顺延至次日"
                elif is_limit_up_sealed:
                    pos["last_diagnosis"] = f"涨停封板锁仓({cls_pnl:+.1f}%) · 绝不卖飞，次日看承接"
                elif is_au_quick:
                    pos["last_diagnosis"] = f"驯化龙头持仓({cls_pnl:+.1f}%) · 硬止损 {stop_px:.2f} · 冲+{TAMED_LEADER_QUICK_TP_PCT:.1f}%落袋/T+3收盘清(第{hold_days}天)"
                elif partial_taken:
                    trail_tag = f"10日线({ma10_v:.2f})" if peak_pnl >= S4_WIDE_TRAIL_PEAK_PCT else f"5日线({ma5_v:.2f})"
                    pos["last_diagnosis"] = f"已半仓锁利(+7.5%) · 止损已提保本({stop_px:.2f}) · 余仓沿{trail_tag}拿主升(第{hold_days}天)"
                else:
                    pos["last_diagnosis"] = f"趋势持仓({cls_pnl:+.1f}%) · 硬止损 {stop_px:.2f} · 达+7.5%先卖一半提保本(第{hold_days}天)"
                remaining_open.append(pos)
                continue

            if entry_date >= td:
                remaining_open.append(pos)
                continue

            tp_px = float(pos.get("take_profit_1") or 0.0)
            lane = str(pos.get("lane") or "swing")
            max_days = 5 if lane in {"short_term", "mainline"} else 15
            hold_days = int(pos.get("holding_days") or 0) + (1 if last_mark < td else 0)
            ma5_v = float(bar.get("ma5") or 0.0)
            ma20_v = float(bar.get("ma20") or 0.0)
            vol_ratio = float(bar.get("vol_ratio") or 1.0)
            chg_v = float(bar.get("change_pct") or 0.0)
            hi_pnl = ((bar["high"] / entry_px) - 1.0) * 100.0 if entry_px > 0 else 0.0
            peak_pnl = max(float(pos.get("peak_pnl_pct") or 0.0), hi_pnl)
            pos["peak_pnl_pct"] = round(peak_pnl, 2)

            if entry_px > 0:
                if peak_pnl >= 14.0:
                    trail_px = max(ma5_v, entry_px * 1.07) if ma5_v > 0 else entry_px * 1.07
                    stop_px = max(stop_px, round(trail_px, 4))
                elif peak_pnl >= 8.0:
                    stop_px = max(stop_px, round(entry_px * 1.01, 4))
                pos["hard_stop"] = round(stop_px, 4)
                pos["stop_price"] = round(stop_px, 4)

            exit_px: float | None = None
            exit_reason = ""
            if stop_px > 0 and bar["low"] <= stop_px:
                exit_px = min(bar["open"], stop_px) if bar["open"] > 0 else stop_px
                exit_reason = "TRAILING_PROFIT" if (entry_px > 0 and stop_px > entry_px) else "STOP_LOSS"
            elif tp_px > 0 and bar["high"] >= tp_px:
                exit_px = max(bar["open"], tp_px) if bar["open"] > 0 else tp_px
                exit_reason = "TAKE_PROFIT"
            elif vol_ratio >= 1.60 and chg_v <= -3.5 and cls_pnl < 0:
                exit_px = bar["close"]
                exit_reason = "HEAVY_VOL_DUMP"
            elif ma20_v > 0 and bar["close"] < ma20_v * 0.99:
                exit_px = bar["close"]
                exit_reason = "BREAK_MA20"
            elif mkt_bear_break and cls_pnl < 2.0:
                exit_px = bar["close"]
                exit_reason = "MKT_BEAR_DEFENSE"
            elif lane in {"short_term", "mainline"} and hold_days >= 2 and cls_pnl < 0:
                exit_px = bar["close"]
                exit_reason = "SHORT_WEAK_EXIT"
            elif lane in {"swing", "main_wave"} and hold_days >= 8 and cls_pnl <= 0.5:
                exit_px = bar["close"]
                exit_reason = "STAGNANT_ROTATE"
            elif hold_days >= max_days:
                exit_px = bar["close"]
                exit_reason = "TIME_EXIT"

            if exit_px is not None and exit_px > 0 and entry_px > 0 and shares > 0:
                gross_ret_pct = (exit_px / entry_px - 1.0) * 100.0
                net_ret_pct = round(gross_ret_pct - UNIFIED_PAPER_FRICTION_PCT, 2)
                proceeds = round(shares * exit_px * (1.0 - UNIFIED_PAPER_FRICTION_PCT / 100.0), 2)
                pnl_yuan = round(proceeds - float(pos.get("cost_amount") or shares * entry_px), 2)
                cash = round(cash + proceeds, 2)
                closed_trades.insert(
                    0,
                    {
                        "stock_code": code,
                        "stock_name": str(pos.get("stock_name") or code),
                        "lane": lane,
                        "lane_name": str(pos.get("lane_name") or lane),
                        "entry_date": entry_date,
                        "exit_date": td,
                        "entry_price": round(entry_px, 4),
                        "exit_price": round(exit_px, 4),
                        "shares": shares,
                        "holding_days": hold_days,
                        "exit_reason": exit_reason,
                        "net_ret_pct": net_ret_pct,
                        "pnl_yuan": pnl_yuan,
                    },
                )
            else:
                pos["latest_price"] = round(bar["close"], 4)
                pos["last_mark_date"] = td
                pos["holding_days"] = hold_days
                pos["unrealized_pnl_pct"] = round(cls_pnl, 2)
                if chg_v < 0 and vol_ratio < 1.10 and (ma20_v == 0 or bar["close"] >= ma20_v * 0.99):
                    pos["last_diagnosis"] = f"缩量洗盘未破位(量比{vol_ratio:.2f}x)·继续持有"
                else:
                    pos["last_diagnosis"] = "趋势完好·按动态止损跟踪"
                remaining_open.append(pos)

        open_positions = remaining_open

        # Step 2: Auto paper entry — STRICTLY 09:26 auction window only (18:15 review only does MTM/exits)
        total_eq_now = cash + sum(
            float(p.get("shares") or 0) * float(p.get("latest_price") or p.get("entry_price") or 0.0)
            for p in open_positions
        )
        max_invested_yuan = total_eq_now * (eff_pos_cap / 100.0)
        cur_invested_yuan = sum(
            float(p.get("shares") or 0) * float(p.get("latest_price") or p.get("entry_price") or 0.0)
            for p in open_positions
        )
        held_set = {str(p.get("stock_code") or "").zfill(6) for p in open_positions}
        opened_today = any(str(p.get("entry_date") or "")[:10] == exec_td for p in open_positions)
        opened_count = 0

        if mode == "auction" and candidates and not opened_today:
            if is_verified_pool:
                # Unified adaptive stock wallet execution (main 70%/4 slots);
                # apply global eff_pos_cap ONLY when an external risk brake (cool-off/ext_gate) binds.
                half_fee = UNIFIED_PAPER_FRICTION_PCT / 2.0 / 100.0
                ext_brake_active = cap_binding_src not in {"", "action_policy"}
                for w_key, w_meta in WALLETS.items():
                    if no_trade or (ext_brake_active and eff_pos_cap <= 0):
                        break
                    w_cap_yuan = total_eq_now * (float(w_meta["cap_pct"]) / 100.0)
                    w_slots = int(w_meta["slots"])
                    w_open = [p for p in open_positions if p.get("wallet") == w_key]
                    w_used_yuan = sum(
                        float(p.get("shares") or 0) * float(p.get("latest_price") or p.get("entry_price") or 0.0)
                        for p in w_open
                    )
                    w_cnt = len(w_open)
                    w_ind_used: dict[str, int] = {}
                    for p in w_open:
                        ind_p = str(p.get("industry") or "")
                        if ind_p:
                            w_ind_used[ind_p] = w_ind_used.get(ind_p, 0) + 1
                    w_cands = [
                        it for it in candidates
                        if str((it.get("verified_plan") or {}).get("wallet") or it.get("wallet") or "") == w_key
                        and str(it.get("auction_status") or "").upper() == "EXECUTABLE"
                    ]
                    # Plan B priority: S4 tracks (icepoint/domestic_mainline/resonance) always fill first;
                    # tamed_leader fills AT MOST 1 slot ONLY if total open slots < 2.
                    w_cands.sort(key=lambda x: (1 if str((x.get("verified_plan") or {}).get("strategy_key") or x.get("strategy_key") or "") == "tamed_leader" else 0))
                    tl_open_cnt = sum(
                        1 for p in w_open
                        if str(p.get("strategy_key") or "") == "tamed_leader" or str(p.get("exit_profile") or "") == "au_quick"
                    )
                    default_slot_weight_pct = float(w_meta["cap_pct"]) / max(1, w_slots)
                    for it in w_cands:
                        if w_cnt >= w_slots:
                            break
                        vp = dict(it.get("verified_plan") or {})
                        strat_k = str(vp.get("strategy_key") or it.get("strategy_key") or "")
                        is_tl = strat_k == "tamed_leader" or str(vp.get("exit_profile") or "") == "au_quick"
                        if is_tl and tl_open_cnt >= 1:
                            continue
                        code = str(it.get("stock_code") or "").zfill(6)
                        ind = str(it.get("industry") or "")
                        if not code or code in held_set:
                            continue
                        if ind and w_ind_used.get(ind, 0) >= MAX_PER_INDUSTRY:
                            continue
                        px = float(it.get("auction_open") or it.get("live_price") or 0.0)
                        if px <= 0:
                            continue
                        item_weight_pct = float(
                            vp.get("max_slot_weight_pct")
                            or vp.get("slot_weight_pct")
                            or vp.get("weight_pct")
                            or (TAMED_LEADER_MAX_WEIGHT_PCT if is_tl else default_slot_weight_pct)
                        )
                        slot_budget = total_eq_now * (item_weight_pct / 100.0)
                        avail_w = min(cash / (1.0 + half_fee), max(0.0, w_cap_yuan - w_used_yuan))
                        if ext_brake_active:
                            avail_total = max(0.0, max_invested_yuan - cur_invested_yuan)
                            avail_w = min(avail_w, avail_total)
                        target_alloc = min(avail_w, slot_budget)
                        lots = int(target_alloc // (px * 100.0))
                        if lots <= 0:
                            continue
                        shares = lots * 100
                        gross_cost = round(shares * px, 2)
                        cost_with_fee = round(gross_cost * (1.0 + half_fee), 2)
                        if cost_with_fee > cash:
                            continue
                        stop_ratio_i = float(vp.get("stop_ratio") or float(w_meta["stop_ratio"]))
                        stop_px = round(px * stop_ratio_i, 4)
                        tp_pct_i = TAMED_LEADER_QUICK_TP_PCT if is_tl else S4_PARTIAL_TP_PCT
                        cash = round(cash - cost_with_fee, 2)
                        w_used_yuan += gross_cost
                        cur_invested_yuan += gross_cost
                        w_cnt += 1
                        if is_tl:
                            tl_open_cnt += 1
                        if ind:
                            w_ind_used[ind] = w_ind_used.get(ind, 0) + 1
                        held_set.add(code)
                        open_positions.append({
                            "stock_code": code,
                            "stock_name": str(it.get("stock_name") or code),
                            "industry": ind,
                            "lane": str(it.get("lane") or "short_term"),
                            "lane_name": str(vp.get("strategy_label") or it.get("strategy_label") or w_meta["label"]),
                            "wallet": w_key,
                            "wallet_label": str(w_meta["label"]),
                            "strategy_key": strat_k,
                            "strategy_label": str(vp.get("strategy_label") or it.get("strategy_label") or ""),
                            "exit_profile": "au_quick" if is_tl else "asymmetric_split",
                            "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
                            "style_bucket": "ELASTIC" if w_key == "main" else "STEADY",
                            "style_bucket_label": str(w_meta["label"]),
                            "entry_date": exec_td,
                            "sell_date": str(vp.get("sell_date") or ""),
                            "last_mark_date": exec_td,
                            "entry_price": round(px, 4),
                            "latest_price": round(px, 4),
                            "shares": shares,
                            "initial_shares": shares,
                            "cost_amount": cost_with_fee,
                            "initial_cost_amount": cost_with_fee,
                            "realized_proceeds_yuan": 0.0,
                            "partial_taken": False,
                            "partial_exit_date": "",
                            "partial_exit_price": None,
                            "weight_pct": round(gross_cost / total_eq_now * 100.0, 1) if total_eq_now > 0 else 0.0,
                            "hard_stop": stop_px,
                            "stop_price": stop_px,
                            "take_profit_1": round(px * (1.0 + tp_pct_i / 100.0), 4),
                            "peak_price": round(px, 4),
                            "peak_pnl_pct": 0.0,
                            "holding_days": 1,
                            "unrealized_pnl_pct": 0.0,
                            "entry_mode": "auction_0926_verified",
                            "recorded_at": now_str,
                        })
                        opened_count += 1
            elif not no_trade and eff_pos_cap > 0 and eff_single_cap > 0:
                eligible_elastic: list[dict[str, Any]] = []
                eligible_steady: list[dict[str, Any]] = []
                for it in candidates:
                    code = str(it.get("stock_code") or "").zfill(6)
                    if not code or code in held_set:
                        continue
                    auct_st = str(it.get("auction_status") or "").upper()
                    if auct_st != "EXECUTABLE":
                        continue
                    px = float(it.get("auction_open") or it.get("live_price") or 0.0)
                    if px <= 0:
                        continue
                    bucket, _ = resolve_style_bucket(it)
                    if bucket == "ELASTIC":
                        eligible_elastic.append(it)
                    else:
                        eligible_steady.append(it)

                eligible: list[dict[str, Any]] = []
                for idx in range(max(len(eligible_elastic), len(eligible_steady))):
                    if idx < len(eligible_steady):
                        eligible.append(eligible_steady[idx])
                    if idx < len(eligible_elastic):
                        eligible.append(eligible_elastic[idx])

                for it in eligible[:4]:
                    avail_budget = min(cash, max(0.0, max_invested_yuan - cur_invested_yuan))
                    if avail_budget < 1000.0:
                        break
                    code = str(it.get("stock_code") or "").zfill(6)
                    px = float(it.get("auction_open") or it.get("live_price") or 0.0)
                    target_alloc = min(avail_budget, total_eq_now * (eff_single_cap / 100.0))
                    lots = int(target_alloc // (px * 100.0))
                    if lots <= 0:
                        continue
                    shares = lots * 100
                    cost_amt = round(shares * px, 2)
                    if cost_amt > cash:
                        continue
                    hard_stop = float(it.get("hard_stop_price") or it.get("stop_loss_price") or it.get("stop_price") or round(px * 0.94, 2))
                    tp1 = float(it.get("take_profit_1") or round(px * 1.12, 2))
                    sb, sb_lbl = resolve_style_bucket(it)
                    cash = round(cash - cost_amt, 2)
                    cur_invested_yuan += cost_amt
                    held_set.add(code)
                    open_positions.append({
                        "stock_code": code,
                        "stock_name": str(it.get("stock_name") or code),
                        "lane": str(it.get("lane") or "swing"),
                        "lane_name": str(it.get("lane_name") or it.get("lane") or "统一四赛道"),
                        "style_bucket": sb,
                        "style_bucket_label": sb_lbl,
                        "entry_date": exec_td,
                        "last_mark_date": exec_td,
                        "entry_price": round(px, 4),
                        "latest_price": round(px, 4),
                        "shares": shares,
                        "cost_amount": cost_amt,
                        "weight_pct": round(cost_amt / total_eq_now * 100.0, 1) if total_eq_now > 0 else 0.0,
                        "hard_stop": round(hard_stop, 4),
                        "stop_price": round(hard_stop, 4),
                        "take_profit_1": round(tp1, 4),
                        "peak_pnl_pct": 0.0,
                        "holding_days": 0,
                        "unrealized_pnl_pct": 0.0,
                        "entry_mode": "auction_0926",
                        "recorded_at": now_str,
                    })
                    opened_count += 1

        # Step 3: Record equity curve & empty-position defense day (idempotent per trade_date)
        pos_mv = sum(
            float(p.get("shares") or 0) * float(p.get("latest_price") or p.get("entry_price") or 0.0)
            for p in open_positions
        )
        total_eq_end = round(cash + pos_mv, 2)
        nav = round(total_eq_end / init_cap, 4) if init_cap > 0 else 1.0
        peak_nav = round(max(float(state.get("peak_nav") or 1.0), nav), 4)
        dd_pct = round(max(0.0, (1.0 - nav / peak_nav) * 100.0), 2) if peak_nav > 0 else 0.0
        max_dd = round(max(float(state.get("max_drawdown_pct") or 0.0), dd_pct), 2)

        curve_td = td if mode == "review" else (exec_td or td)
        is_defense_day = bool(mode == "review" and len(open_positions) == 0 and (eff_pos_cap == 0 or no_trade or not candidates))
        prev_curve_by_d = {str(e.get("trade_date")): e for e in equity_curve if e.get("trade_date")}
        prev_was_defense = bool((prev_curve_by_d.get(curve_td) or {}).get("cash_defense"))
        defense_days = int(state.get("cash_defense_days") or 0)
        if mode == "review" and is_defense_day and not prev_was_defense:
            defense_days += 1

        if mode == "review" or opened_count > 0 or curve_td not in prev_curve_by_d:
            prev_curve_by_d[curve_td] = {
                "trade_date": curve_td,
                "nav": nav,
                "total_equity": total_eq_end,
                "cash_pct": round((cash / total_eq_end) * 100.0, 1) if total_eq_end > 0 else 100.0,
                "open_positions": len(open_positions),
                "eff_pos_cap_pct": eff_pos_cap,
                "cash_defense": is_defense_day,
                "market_median_pct": round(med_pct, 2),
                "strategy_version": VERIFIED_STRATEGY_VERSION if (is_verified_pool or action_pool.get("verified_strategy_version")) else str(state.get("verified_strategy_version") or VERIFIED_STRATEGY_VERSION),
            }
        new_curve = [prev_curve_by_d[k] for k in sorted(prev_curve_by_d)[-90:]]

        # Non-breaking 30% ETF Risk-Parity paper track (marked on review, monthly rebalance, never resets 20d stock counter)
        etf_track_raw = None if migrated_version else state.get("etf_paper_track")
        etf_track: dict[str, Any] = dict(etf_track_raw) if isinstance(etf_track_raw, Mapping) else {
            "initial_capital": ETF_TREND_BUDGET_YUAN,
            "cash": ETF_TREND_BUDGET_YUAN,
            "total_equity": ETF_TREND_BUDGET_YUAN,
            "nav": 1.0,
            "cum_return_pct": 0.0,
            "last_trade_date": "",
            "last_rebalance_month": "",
            "positions": [],
        }
        etf_wallet_doc = action_pool.get("etf_trend_wallet") if isinstance(action_pool.get("etf_trend_wallet"), Mapping) else {}
        if mode == "review" and etf_wallet_doc.get("status") == "READY" and etf_wallet_doc.get("items"):
            etf_items = [dict(x) for x in (etf_wallet_doc.get("items") or []) if isinstance(x, Mapping)]
            px_by_etf = {
                str(x.get("etf_code") or "").zfill(6): float(x.get("close") or 0.0)
                for x in etf_items if float(x.get("close") or 0.0) > 0
            }
            cur_etf_pos = [dict(p) for p in (etf_track.get("positions") or []) if int(p.get("shares") or 0) > 0]
            etf_cash = float(etf_track.get("cash") if etf_track.get("cash") is not None else ETF_TREND_BUDGET_YUAN)
            etf_init_cap = float(etf_track.get("initial_capital") or ETF_TREND_BUDGET_YUAN)
            cur_month = td[:7]
            if not cur_etf_pos or str(etf_track.get("last_rebalance_month") or "") != cur_month:
                # Mark old holdings to close before monthly rebalance
                eq_before = etf_cash + sum(
                    int(p["shares"]) * px_by_etf.get(str(p["etf_code"]).zfill(6), float(p.get("latest_price") or p.get("cost_price") or 0.0))
                    for p in cur_etf_pos
                )
                scale = (eq_before / float(etf_wallet_doc.get("budget_yuan") or ETF_TREND_BUDGET_YUAN)) if eq_before > 0 else 1.0
                new_pos: list[dict[str, Any]] = []
                spent = 0.0
                for it in etf_items:
                    ec = str(it.get("etf_code") or "").zfill(6)
                    px = px_by_etf.get(ec, 0.0)
                    tgt_yuan = float(it.get("target_yuan") or 0.0) * scale
                    sh = int(tgt_yuan // (px * 100.0)) * 100 if px > 0 else 0
                    if sh > 0:
                        cost_amt = round(sh * px, 2)
                        spent += cost_amt
                        new_pos.append({
                            "etf_code": ec,
                            "name": str(it.get("name") or ec),
                            "shares": sh,
                            "cost_price": round(px, 4),
                            "latest_price": round(px, 4),
                            "market_value": cost_amt,
                        })
                etf_cash = round(max(0.0, eq_before - spent), 2)
                cur_etf_pos = new_pos
                etf_track["last_rebalance_month"] = cur_month
            else:
                for p in cur_etf_pos:
                    ec = str(p.get("etf_code") or "").zfill(6)
                    px = px_by_etf.get(ec, float(p.get("latest_price") or p.get("cost_price") or 0.0))
                    p["latest_price"] = round(px, 4)
                    p["market_value"] = round(int(p["shares"]) * px, 2)
            etf_mv = sum(float(p.get("market_value") or 0.0) for p in cur_etf_pos)
            etf_tot = round(etf_cash + etf_mv, 2)
            etf_nav_now = round(etf_tot / etf_init_cap, 4) if etf_init_cap > 0 else 1.0
            etf_track.update({
                "initial_capital": round(etf_init_cap, 2),
                "cash": round(etf_cash, 2),
                "positions_market_value": round(etf_mv, 2),
                "total_equity": etf_tot,
                "nav": etf_nav_now,
                "cum_return_pct": round((etf_nav_now - 1.0) * 100.0, 2),
                "last_trade_date": td,
                "positions": cur_etf_pos,
            })

        new_state = {
            "schema": "probiga.unified-four-lane-paper-ledger.v1",
            "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
            "mode": "SIMULATION_ONLY",
            "label": f"Plan B 5万纯股最多2只自动模拟盘（SIMULATION_ONLY · {VERIFIED_STRATEGY_VERSION}）",
            "automatic_real_order_submission": False,
            "real_order_authority": False,
            "initial_capital": init_cap,
            "cash": cash,
            "nav": nav,
            "peak_nav": peak_nav,
            "max_drawdown_pct": max_dd,
            "cum_return_pct": round((nav - 1.0) * 100.0, 2),
            "cash_defense_days": defense_days,
            "last_trade_date": curve_td,
            "last_review_date": td if mode == "review" else str(state.get("last_review_date") or ""),
            "updated_at": now_str,
            "open_positions": open_positions,
            "closed_trades": closed_trades[:120],
            "equity_curve": new_curve,
            "etf_paper_track": etf_track,
            "legacy_archived_positions": legacy_archived_positions[-50:],
            "legacy_pre_verified_snapshot": legacy_pre_verified_snapshot,
        }
        _kv_set(conn, KEY_UNIFIED_PAPER_LEDGER, new_state, updated_by="unified_paper_ledger")
    return _summarize_unified_paper_state(new_state)


def record_shadow_snapshot(engine, cockpit_payload: dict[str, Any]) -> dict[str, Any]:
    """Idempotently record today's immutable 09:26 shadow-ledger signals (zero-DDL, never touches real broker)."""
    from server.engine.gj_live_broker import _kv_get, _kv_set

    td = str(cockpit_payload.get("trade_date") or "")[:10]
    if not td:
        return {"recorded": 0, "trade_date": "", "status": "empty"}
    pb = cockpit_payload.get("playbooks") or {}
    items: list[tuple[str, dict[str, Any]]] = [
        ("TRACK_A_DRAGON", x) for x in (pb.get("dragons") or [])[:3]
    ] + [
        ("TRACK_B_ALL_WEATHER", x) for x in (pb.get("pullbacks") or [])[:3]
    ]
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

    recent = []
    rets = []
    shadow_codes = set()
    for r in rows:
        c = str(r["stock_code"])
        shadow_codes.add(c)
        entry = float(r["auction_open"] or r["signal_close"] or 0)
        cur = latest_px.get(c)
        ret_pct = round(((cur / entry) - 1.0) * 100.0 - 0.15, 2) if (entry > 0 and cur and str(r["trade_date"]) < td) else None
        if ret_pct is not None:
            rets.append(ret_pct)
        recent.append({
            "trade_date": str(r["trade_date"]),
            "track": str(r["track"]),
            "stock_code": c,
            "stock_name": str(r["stock_name"]),
            "entry_px": round(entry, 2),
            "latest_px": round(cur, 2) if cur else None,
            "ret_pct": ret_pct,
            "auction_light": str(r["auction_light"]),
            "rec_pos_pct": float(r["rec_pos_pct"] or 0),
            "in_actual_holdings": c in actual_holding_codes,
        })

    followed = len(shadow_codes & actual_holding_codes)
    missed = len(shadow_codes - actual_holding_codes)
    unplanned = sorted(actual_holding_codes - shadow_codes)
    win_rate = round(sum(1 for x in rets if x > 0) / len(rets) * 100.0, 1) if rets else None
    avg_ret = round(float(np.mean(rets)), 2) if rets else None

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
            "summary": f"影子信号已跟单 {followed} 只 · 未跟单 {missed} 只 · 计划外持仓 {len(unplanned)} 只" + (f" ({','.join(unplanned[:4])})" if unplanned else ""),
        },
    }
