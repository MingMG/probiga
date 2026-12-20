# -*- coding: utf-8 -*-
"""Solo-Trader Full-Loop Risk Guard, ATR Sizing, Landmine Filter, Crowding Brake,
Pre-Market Health Check, 09:26 Shadow Ledger & 4-Window WeCom Dispatcher.

Strictly read-only on real broker accounts (real_order_authority = False).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any

import numpy as np
from sqlalchemy import text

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


def evaluate_external_market_gate(conn) -> dict[str, Any]:
    """09:15 overnight external market gate (A50, Nasdaq, Hang Seng, USD/CNH, VIX)."""
    try:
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
    """Equity-curve drawdown governor: >5% DD halves cap; >8% DD locks to 10% trial mode."""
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

    if dd_pct >= 8.0:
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
                WHERE trade_date BETWEEN :s AND :d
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
                WHERE stock_code IN ({c_ph}) AND trade_date BETWEEN :s AND :d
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
    except Exception:
        pass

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
        "checked_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "overall": overall,
        "tone": tone,
        "label": label,
        "checks": checks,
    }


def ensure_shadow_table(conn) -> None:
    conn.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS st_solo_shadow_ledger (
                id BIGINT AUTO_INCREMENT PRIMARY KEY,
                trade_date VARCHAR(10) NOT NULL,
                track VARCHAR(24) NOT NULL,
                stock_code VARCHAR(16) NOT NULL,
                stock_name VARCHAR(64) NOT NULL DEFAULT '',
                signal_close DECIMAL(12, 3) NOT NULL DEFAULT 0,
                auction_open DECIMAL(12, 3) NULL,
                auction_light VARCHAR(32) NOT NULL DEFAULT 'STANDBY',
                rec_pos_pct DECIMAL(6, 2) NOT NULL DEFAULT 0,
                hard_stop DECIMAL(12, 3) NULL,
                recorded_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE KEY uk_solo_shadow (trade_date, track, stock_code)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """
        )
    )


def record_shadow_snapshot(engine, cockpit_payload: dict[str, Any]) -> dict[str, Any]:
    """Idempotently record today's immutable 09:26 shadow-ledger signals (never touches real broker)."""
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
    with engine.begin() as conn:
        ensure_shadow_table(conn)
        for track, x in items:
            code = str(x.get("stock_code") or "")
            if not code:
                continue
            lt = x.get("auction_light") or {}
            res = conn.execute(
                text(
                    """
                    INSERT IGNORE INTO st_solo_shadow_ledger
                        (trade_date, track, stock_code, stock_name, signal_close, auction_open, auction_light, rec_pos_pct, hard_stop)
                    VALUES
                        (:td, :tr, :c, :nm, :cls, :opn, :lt, :pos, :hs)
                    """
                ),
                {
                    "td": td,
                    "tr": track,
                    "c": code,
                    "nm": str(x.get("stock_name") or code)[:60],
                    "cls": float(x.get("close") or 0),
                    "opn": _sf(lt.get("live_open")),
                    "lt": str(lt.get("code") or "STANDBY")[:32],
                    "pos": float((x.get("atr_sizing") or {}).get("rec_pos_pct") or 0),
                    "hs": _sf(x.get("hard_stop")),
                },
            )
            if res.rowcount:
                recorded += 1
    return {"status": "ok", "trade_date": td, "recorded": recorded, "total_candidates": len(items)}


def get_shadow_and_deviation_summary(conn, td: str, actual_holding_codes: set[str]) -> dict[str, Any]:
    """Return forward shadow-ledger stats + execution deviation ledger (Signal vs Actual)."""
    try:
        rows = conn.execute(
            text(
                """
                SELECT trade_date, track, stock_code, stock_name, signal_close, auction_open,
                       auction_light, rec_pos_pct, hard_stop, recorded_at
                FROM st_solo_shadow_ledger
                ORDER BY trade_date DESC, id DESC
                LIMIT 30
                """
            )
        ).mappings().all()
    except Exception:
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
            text(f"SELECT stock_code, close FROM sm_stock_kline WHERE trade_date = :d AND stock_code IN ({ph})"),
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


def format_window_wecom_message(cockpit: dict[str, Any], window: str) -> str:
    """Format concise, actionable WeCom markdown for each of the 4 solo-trader time windows."""
    td = cockpit.get("trade_date") or ""
    mk = cockpit.get("market") or {}
    ext = cockpit.get("external_gate") or {}
    gov = cockpit.get("drawdown_governor") or {}
    hlth = cockpit.get("premarket_health") or {}
    hg = cockpit.get("holdings_guard") or {}
    pb = cockpit.get("playbooks") or {}
    win = (window or "review").strip().lower()

    if win == "premarket":
        lines = [
            f"### 🌅 ProBigA 09:10 战前体检（{td}）",
            f"- 系统状态：**{hlth.get('label', '—')}**",
            f"- 外盘门禁：**{ext.get('label', '—')}**（{ext.get('advice', '')}）",
            f"- 账户回撤：**{gov.get('label', '—')}**",
            f"- 今日仓位上限：**≤ {mk.get('position_cap_pct', 0)}%**（{mk.get('cycle', '')}）",
        ]
        return "\n".join(lines)

    if win == "auction":
        greens = [
            x for x in (pb.get("dragons") or []) + (pb.get("pullbacks") or [])
            if (x.get("auction_light") or {}).get("code") == "GREEN"
        ]
        lines = [
            f"### 🚦 ProBigA 09:26 竞价红绿灯（{td}）",
            f"- 外盘门禁：{ext.get('label', '—')}｜总仓上限 ≤ {mk.get('position_cap_pct', 0)}%",
            f"- 🟢 竞价绿灯可关注：**{len(greens)}** 只",
        ]
        for x in greens[:5]:
            pos = (x.get("atr_sizing") or {}).get("rec_pos_pct", "—")
            lines.append(f"- **{x['stock_code']} {x['stock_name']}**｜建议仓位 ≤{pos}%｜{x.get('trigger', '')}")
        if not greens:
            lines.append("- 今日无竞价绿灯达标标的，严守空仓/观望纪律。")
        return "\n".join(lines)

    if win in ("intraday", "close"):
        title = "🚨 盘中持仓止损秒预警" if win == "intraday" else "🔔 14:45 尾盘纪律确认"
        alerts = [h for h in (hg.get("items") or []) if h.get("severity") == "danger"]
        lines = [f"### {title}（{td}）", f"- 当前持仓 {hg.get('count', 0)} 只 · 危险预警 **{len(alerts)}** 只"]
        for h in alerts:
            lines.append(f"- **{h['stock_code']} {h['stock_name']}** {h.get('label', '')}：{h.get('action', '')}")
        if not alerts:
            lines.append("- 🟢 当前全部持仓结构健康，无需违纪乱做T。")
        return "\n".join(lines)

    # Default: 17:30 review
    lines = [
        f"### 📊 ProBigA 17:30 盘后一屏计划（{td}）",
        f"- 情绪周期：**{mk.get('cycle', '')}**｜风格路由：{mk.get('style_route', '')}｜仓位上限 ≤ {mk.get('position_cap_pct', 0)}%",
        f"- 全天候轨道B：{len(pb.get('pullbacks') or [])} 只｜冠军龙头轨道A：{len(pb.get('dragons') or [])} 只｜排雷拦截：{len(cockpit.get('landmines_blocked') or [])} 只",
        f"- 持仓体检：监测 {hg.get('count', 0)} 只，危险预警 **{hg.get('alert_count', 0)}** 只",
    ]
    return "\n".join(lines)
