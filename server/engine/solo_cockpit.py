# -*- coding: utf-8 -*-
"""Solo-Trader All-in-One A-Share Cockpit Engine (read-only advisory + WeCom alert).

Unifies the 4 core solo-trader workflows directly on ProBigA MySQL data (<2s cold, <50ms cached):
1. Market Emotion & Style Router ("分歧切核心，弱势切抱团") + Equal-Weight Broad Index Gate
2. Sector Rotation (Leading Mainlines vs Dragging Sectors like Banks)
3. 3-Playbook Individual Stock Screener (Champion Dragon + Yeren/Zhukuang Shrink-Vol Pullback)
   + 09:26 Auction Traffic-Light Check
4. Real & Paper Holdings Guard ("拿得住 vs 放量滞涨 vs 高开低走 vs 破位死扛") + Instant Stock Diagnosis
"""

from __future__ import annotations

import threading
import time
from datetime import date, timedelta
from typing import Any

import numpy as np
import pandas as pd
from sqlalchemy import text

from server.engine.all_weather_alpha import compute_all_weather_alpha

_CACHE_TTL = 1800.0
_CACHE_LOCK = threading.Lock()
_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_REFRESHING: set[str] = set()


def _safe_float(v: Any, nd: int = 2) -> float | None:
    try:
        f = float(v)
        if np.isnan(f) or np.isinf(f):
            return None
        return round(f, nd)
    except (TypeError, ValueError):
        return None


def _resolve_date(conn, requested_date: str | None) -> str | None:
    req = str(requested_date or "").strip()[:10]
    if req:
        try:
            date.fromisoformat(req)
        except ValueError:
            req = ""
    if req:
        val = conn.execute(
            text("SELECT MAX(trade_date) FROM sm_stock_kline WHERE trade_date <= :d"),
            {"d": req},
        ).scalar()
    else:
        val = conn.execute(text("SELECT MAX(trade_date) FROM sm_stock_kline")).scalar()
    return str(val)[:10] if val is not None else None


def diagnose_holding_bar(
    *,
    close: float,
    open_px: float,
    high: float,
    change_pct: float,
    ma5: float | None,
    ma20: float | None,
    vol_ratio_5d: float | None,
    turnover_ratio: float | None,
    boards_6d: int = 0,
) -> dict[str, Any]:
    """Classify a holding into actionable Zhukuang/Yeren/Champion risk states."""
    intraday_pullback = ((close / high - 1.0) * 100.0) if high > 0 else 0.0
    open_to_close = ((close / open_px - 1.0) * 100.0) if open_px > 0 else 0.0
    is_limit_up = change_pct >= 9.5

    alerts: list[str] = []
    if open_px > 0 and open_to_close <= -3.0:
        alerts.append(f"高开低走({open_to_close:+.1f}%)")
    if intraday_pullback <= -3.5 and not is_limit_up:
        alerts.append(f"冲高回落({intraday_pullback:+.1f}%)")
    if vol_ratio_5d is not None and vol_ratio_5d >= 2.5 and -2.0 <= change_pct <= 3.5:
        alerts.append(f"放量滞涨(量比{vol_ratio_5d:.1f}x)")

    if is_limit_up:
        state = "HOLD_ACCELERATE"
        label = "主升加速 · 锁仓"
        severity = "safe"
        action = "连板封死继续锁仓不乱做T；次日不板或炸板回封无力果断兑现。"
    elif alerts:
        state = "WARN_REDUCE_T0"
        label = "⚠️ " + " / ".join(alerts[:2])
        severity = "danger"
        stop_ref = ma5 or (close * 0.96)
        action = f"短线抛压明显，次日反抽无力先减仓/做T防越套越深；硬防守 {stop_ref:.2f}。"
    elif ma20 is not None and close < ma20 * 0.995:
        state = "RISK_DEAD_HOLD"
        label = "🔴 破位死扛风险"
        severity = "danger"
        action = f"已跌破20日趋势线({ma20:.2f})，严禁补仓摊平；反抽站不回 {ma20:.2f} 果断止损。"
    elif ma20 is not None and close >= ma20 and (vol_ratio_5d is None or vol_ratio_5d <= 0.95):
        state = "HOLD_HEALTHY"
        label = "🟢 拿得住（缩量健康）"
        severity = "safe"
        action = f"缩量整理未破20日线({ma20:.2f})，按筐哥纪律拿住不动、别乱做T，跌破 {ma20:.2f} 再切。"
    elif ma5 is not None and close < ma5:
        state = "WATCH_EDGE"
        label = "🟡 临界防守边缘"
        severity = "warning"
        stop_ref = ma20 or (close * 0.96)
        action = f"微破5日线({ma5:.2f})，站回5日线可留，放量跌破 {stop_ref:.2f} 果断减仓。"
    else:
        state = "HOLD_NORMAL"
        label = "🟢 趋势正常"
        severity = "safe"
        stop_ref = ma5 or ma20 or (close * 0.95)
        action = f"沿均线正常持有，防守位 {stop_ref:.2f}。"

    return {
        "state": state,
        "label": label,
        "severity": severity,
        "alerts": alerts,
        "intraday_pullback_pct": round(intraday_pullback, 2),
        "open_to_close_pct": round(open_to_close, 2),
        "action": action,
    }


def evaluate_auction_light(
    *,
    track: str,
    prev_close: float,
    live_open: float | None,
    live_price: float | None,
    is_same_day_live: bool,
) -> dict[str, str]:
    """Compute 09:26 auction / intraday traffic light for a candidate."""
    if not is_same_day_live or not live_open or prev_close <= 0:
        return {"code": "STANDBY", "label": "⚪ 待次日09:26竞价", "tone": "neutral"}
    gap = (live_open / prev_close - 1.0) * 100.0
    if track == "DRAGON":
        if 1.5 <= gap <= 5.5:
            return {"code": "GREEN", "label": f"🟢 竞价弱转强 ({gap:+.1f}%)", "tone": "safe"}
        if gap > 7.5:
            return {"code": "RED", "label": f"🔴 过高禁追 ({gap:+.1f}%)", "tone": "danger"}
        if gap < -1.5:
            return {"code": "RED", "label": f"🔴 竞价不及预期 ({gap:+.1f}%)", "tone": "danger"}
        return {"code": "YELLOW", "label": f"🟡 竞价观察 ({gap:+.1f}%)", "tone": "warning"}
    # PULLBACK / LOW-VOL
    if -2.0 <= gap <= 2.5:
        return {"code": "GREEN", "label": f"🟢 低吸达标 ({gap:+.1f}%)", "tone": "safe"}
    if gap > 3.5:
        return {"code": "RED", "label": f"🔴 高开偏离禁追 ({gap:+.1f}%)", "tone": "danger"}
    return {"code": "YELLOW", "label": f"🟡 弱势观察 ({gap:+.1f}%)", "tone": "warning"}


def build_solo_cockpit(engine, requested_date: str | None = None, *, _force: bool = False) -> dict[str, Any]:
    """Build complete single-screen solo-trader A-share cockpit payload."""
    cache_key = str(requested_date or "").strip()[:10] or "__LATEST__"
    now = time.monotonic()
    if not _force:
        with _CACHE_LOCK:
            hit = _CACHE.get(cache_key)
            if hit:
                if (now - hit[0]) < _CACHE_TTL:
                    return hit[1]
                # Stale-while-revalidate: never block concurrent browser tabs on cold rebuild
                if cache_key not in _REFRESHING:
                    _REFRESHING.add(cache_key)
                    def _bg():
                        try:
                            build_solo_cockpit(engine, requested_date=requested_date, _force=True)
                        except Exception:
                            pass
                        finally:
                            with _CACHE_LOCK:
                                _REFRESHING.discard(cache_key)
                    threading.Thread(target=_bg, daemon=True).start()
                return hit[1]

    all_weather = compute_all_weather_alpha(engine, requested_date=requested_date)
    td = all_weather.get("trade_date") or ""
    if not td:
        return {
            "status": "unavailable",
            "reason": "no_kline_data",
            "trade_date": "",
            "automatic_real_order_submission": False,
            "real_order_authority": False,
        }

    with engine.connect() as conn:
        # 1. Market stats (limit-up / limit-down / total amount / breadth)
        m_row = conn.execute(
            text(
                """
                SELECT COUNT(*) AS total,
                       SUM(CASE WHEN change_pct > 0 THEN 1 ELSE 0 END) AS up_cnt,
                       SUM(CASE WHEN change_pct < 0 THEN 1 ELSE 0 END) AS down_cnt,
                       SUM(CASE WHEN change_pct >= 9.5 THEN 1 ELSE 0 END) AS limit_up,
                       SUM(CASE WHEN change_pct <= -9.5 THEN 1 ELSE 0 END) AS limit_down,
                       ROUND(SUM(amount)/1e8, 0) AS total_amt_yi
                FROM sm_stock_kline
                WHERE trade_date = :d AND LEFT(stock_code, 2) IN ('00','30','60','68')
                """
            ),
            {"d": td},
        ).mappings().one()

        # 2. Sector rotation (leading mainlines vs dragging sectors)
        sec_rows = conn.execute(
            text(
                """
                SELECT s.industry,
                       COUNT(*) AS cnt,
                       ROUND(AVG(k.change_pct), 2) AS avg_pct,
                       ROUND(SUM(CASE WHEN k.change_pct > 0 THEN 1 ELSE 0 END)/COUNT(*)*100, 1) AS up_ratio,
                       SUM(CASE WHEN k.change_pct >= 9.5 THEN 1 ELSE 0 END) AS limit_up_cnt,
                       ROUND(SUM(COALESCE(s.main_net_inflow, 0))/1e8, 2) AS net_inflow_yi
                FROM sm_stock_kline k
                JOIN sm_stock_snapshot s ON k.stock_code = s.stock_code
                WHERE k.trade_date = :d AND s.industry IS NOT NULL AND s.industry <> ''
                GROUP BY s.industry
                HAVING COUNT(*) >= 8
                ORDER BY avg_pct DESC
                """
            ),
            {"d": td},
        ).mappings().all()

        leading_sectors = [dict(r) for r in sec_rows[:5]]
        lagging_sectors = [dict(r) for r in reversed(sec_rows[-3:])] if len(sec_rows) >= 3 else []

        # 3. Nuclear limit-down feedback (20亿+ or top amount limit-downs)
        nuc_rows = conn.execute(
            text(
                """
                SELECT k.stock_code, s.short_name, s.industry,
                       ROUND(k.close,2) AS cls, ROUND(k.change_pct,2) AS pct,
                       ROUND(k.amount/1e8,2) AS amt_yi
                FROM sm_stock_kline k
                LEFT JOIN sm_stock_snapshot s ON k.stock_code = s.stock_code
                WHERE k.trade_date = :d AND k.change_pct <= -9.5
                  AND COALESCE(s.short_name,'') NOT LIKE '%ST%'
                ORDER BY k.amount DESC
                LIMIT 5
                """
            ),
            {"d": td},
        ).mappings().all()

        # 4. Track A: Champion Dragon Ladder (2+ boards in 6 trading days, >= 5亿, non-ST; two-step indexed)
        start_6d = (date.fromisoformat(td) - timedelta(days=12)).isoformat()
        dragon_raw = conn.execute(
            text(
                """
                SELECT k.stock_code, s.short_name, s.industry,
                       ROUND(k.close,2) AS cls, ROUND(k.change_pct,2) AS pct,
                       ROUND(k.amount/1e8,2) AS amt_yi, ROUND(COALESCE(s.turnover_ratio,0),2) AS turn_pct,
                       ROUND(COALESCE(s.main_net_inflow,0)/1e8,2) AS net_yi,
                       s.trade_date AS snap_date, s.open AS snap_open, s.price AS snap_price
                FROM sm_stock_kline k
                JOIN sm_stock_snapshot s ON k.stock_code = s.stock_code
                WHERE k.trade_date = :d AND k.change_pct >= 9.5 AND k.amount >= 500000000
                  AND COALESCE(s.short_name,'') NOT LIKE '%ST%'
                  AND LEFT(k.stock_code, 2) IN ('00','30','60','68')
                ORDER BY k.amount DESC
                LIMIT 40
                """
            ),
            {"d": td},
        ).mappings().all()
        dragon_rows = []
        if dragon_raw:
            d_codes = [str(r["stock_code"]) for r in dragon_raw]
            d_ph = ",".join(f":dc{i}" for i in range(len(d_codes)))
            d_params = {"s6": start_6d, "d": td, **{f"dc{i}": c for i, c in enumerate(d_codes)}}
            b_counts = {
                str(r["stock_code"]): int(r["boards_6d"] or 1)
                for r in conn.execute(
                    text(
                        f"""
                        SELECT stock_code, COUNT(*) AS boards_6d
                        FROM sm_stock_kline
                        WHERE stock_code IN ({d_ph})
                          AND trade_date BETWEEN :s6 AND :d
                          AND change_pct >= 9.5
                        GROUP BY stock_code
                        """
                    ),
                    d_params,
                ).mappings().all()
            }
            enriched = [{**dict(r), "boards_6d": b_counts.get(str(r["stock_code"]), 1)} for r in dragon_raw]
            enriched.sort(key=lambda x: (int(x["boards_6d"]), float(x["amt_yi"] or 0)), reverse=True)
            dragon_rows = enriched[:6]

        # 5. Track B: Zhukuang/Yeren Shrink-Volume Trend Pullback (two-step indexed query <0.5s)
        start_40d = (date.fromisoformat(td) - timedelta(days=45)).isoformat()
        liq_cand_rows = conn.execute(
            text(
                """
                SELECT k.stock_code, s.short_name, s.industry,
                       ROUND(COALESCE(s.turnover_ratio,0),2) AS turn_pct,
                       s.trade_date AS snap_date, s.open AS snap_open, s.price AS snap_price
                FROM sm_stock_kline k
                JOIN sm_stock_snapshot s ON k.stock_code = s.stock_code
                WHERE k.trade_date = :d AND k.amount >= 500000000
                  AND k.change_pct BETWEEN -3.5 AND 2.5
                  AND COALESCE(s.short_name,'') NOT LIKE '%ST%'
                  AND LEFT(k.stock_code, 2) IN ('00','30','60','68')
                ORDER BY k.amount DESC
                LIMIT 120
                """
            ),
            {"d": td},
        ).mappings().all()
        pullback_rows = []
        if liq_cand_rows:
            liq_meta = {str(r["stock_code"]): dict(r) for r in liq_cand_rows}
            l_codes = list(liq_meta.keys())
            l_ph = ",".join(f":lc{i}" for i in range(len(l_codes)))
            l_params = {"s40": start_40d, "d": td, **{f"lc{i}": c for i, c in enumerate(l_codes)}}
            k_bars = conn.execute(
                text(
                    f"""
                    SELECT stock_code, trade_date, close, volume, amount, change_pct
                    FROM sm_stock_kline
                    WHERE stock_code IN ({l_ph}) AND trade_date BETWEEN :s40 AND :d
                    ORDER BY stock_code, trade_date DESC
                    """
                ),
                l_params,
            ).mappings().all()
            grouped: dict[str, list[dict[str, Any]]] = {}
            for kb in k_bars:
                c = str(kb["stock_code"])
                lst = grouped.setdefault(c, [])
                if len(lst) < 20:
                    lst.append(dict(kb))
            scored_pb = []
            for c, bars in grouped.items():
                if len(bars) < 20:
                    continue
                b0 = bars[0]
                cls = float(b0["close"])
                pct = float(b0["change_pct"])
                amt = float(b0["amount"])
                vol1 = float(b0["volume"])
                avg_vol5 = float(np.mean([float(b["volume"]) for b in bars[1:6]]))
                if avg_vol5 <= 0:
                    continue
                vr5 = vol1 / avg_vol5
                ma5 = float(np.mean([float(b["close"]) for b in bars[:5]]))
                ma20 = float(np.mean([float(b["close"]) for b in bars[:20]]))
                cls20 = float(bars[19]["close"])
                chg20 = (cls / cls20 - 1.0) * 100.0 if cls20 > 0 else 0.0
                if (
                    cls > ma20
                    and ma5 >= ma20
                    and (ma5 * 0.97 <= cls <= ma5 * 1.03)
                    and (0.45 <= vr5 <= 0.85)
                    and (2.0 <= chg20 <= 22.0)
                ):
                    m0 = liq_meta[c]
                    scored_pb.append({
                        "stock_code": c,
                        "short_name": m0["short_name"],
                        "industry": m0["industry"],
                        "cls": round(cls, 2),
                        "pct": round(pct, 2),
                        "amt_yi": round(amt / 1e8, 2),
                        "turn_pct": m0["turn_pct"],
                        "ma5": round(ma5, 2),
                        "ma20": round(ma20, 2),
                        "vr5": round(vr5, 2),
                        "chg20_pct": round(chg20, 1),
                        "snap_date": m0["snap_date"],
                        "snap_open": m0["snap_open"],
                        "snap_price": m0["snap_price"],
                        "_amt": amt,
                    })
            scored_pb.sort(key=lambda x: x["_amt"], reverse=True)
            pullback_rows = scored_pb[:5]

        # 6. Holdings Guard: Real holdings (is_holding=1) + V2 paper open lots
        real_hold = conn.execute(
            text(
                "SELECT stock_code, short_name, industry, 'REAL' AS source, NULL AS cost_price, NULL AS qty "
                "FROM sm_stock_snapshot WHERE is_holding = 1"
            )
        ).mappings().all()
        v2_hold_raw = conn.execute(
            text(
                """
                SELECT stock_code,
                       ROUND(SUM(cost_price * remaining_quantity)/NULLIF(SUM(remaining_quantity),0), 2) AS cost_price,
                       SUM(remaining_quantity) AS qty
                FROM st_position_lot_v2
                WHERE remaining_quantity > 0
                GROUP BY stock_code
                """
            )
        ).mappings().all()
        v2_meta: dict[str, dict[str, Any]] = {}
        if v2_hold_raw:
            v2_codes = [str(r["stock_code"]) for r in v2_hold_raw]
            v2_ph = ",".join(f":vc{i}" for i in range(len(v2_codes)))
            v2_snap = conn.execute(
                text(f"SELECT stock_code, short_name, industry FROM sm_stock_snapshot WHERE stock_code IN ({v2_ph})"),
                {f"vc{i}": c for i, c in enumerate(v2_codes)},
            ).mappings().all()
            v2_meta = {str(r["stock_code"]): dict(r) for r in v2_snap}
        v2_hold = [
            {
                "stock_code": str(r["stock_code"]),
                "short_name": (v2_meta.get(str(r["stock_code"])) or {}).get("short_name") or str(r["stock_code"]),
                "industry": (v2_meta.get(str(r["stock_code"])) or {}).get("industry") or "",
                "source": "PAPER_V2",
                "cost_price": r["cost_price"],
                "qty": r["qty"],
            }
            for r in v2_hold_raw
        ]

        hold_map: dict[str, dict[str, Any]] = {}
        for r in list(real_hold) + list(v2_hold):
            c = str(r["stock_code"])
            if c not in hold_map or r["source"] == "REAL":
                hold_map[c] = dict(r)

        holdings_diag: list[dict[str, Any]] = []
        if hold_map:
            h_codes = list(hold_map.keys())
            ph = ",".join(f":hc{i}" for i in range(len(h_codes)))
            h_params = {"s40": start_40d, "d": td, **{f"hc{i}": c for i, c in enumerate(h_codes)}}
            h_rows = conn.execute(
                text(
                    f"""
                    WITH recent AS (
                        SELECT stock_code, trade_date, open, high, low, close, volume, amount, change_pct,
                               ROW_NUMBER() OVER (PARTITION BY stock_code ORDER BY trade_date DESC) AS rn
                        FROM sm_stock_kline
                        WHERE trade_date BETWEEN :s40 AND :d AND stock_code IN ({ph})
                    )
                    SELECT stock_code,
                           MAX(CASE WHEN rn=1 THEN open END) AS opn,
                           MAX(CASE WHEN rn=1 THEN high END) AS hi,
                           MAX(CASE WHEN rn=1 THEN close END) AS cls,
                           MAX(CASE WHEN rn=1 THEN change_pct END) AS pct,
                           MAX(CASE WHEN rn=1 THEN amount END) AS amt,
                           MAX(CASE WHEN rn=1 THEN volume END) AS vol1,
                           AVG(CASE WHEN rn BETWEEN 2 AND 6 THEN volume END) AS avg_vol5,
                           AVG(CASE WHEN rn<=5 THEN close END) AS ma5,
                           AVG(CASE WHEN rn<=20 THEN close END) AS ma20
                    FROM recent WHERE rn <= 20
                    GROUP BY stock_code
                    """
                ),
                h_params,
            ).mappings().all()
            for hr in h_rows:
                code = str(hr["stock_code"])
                hm = hold_map[code]
                cls = float(hr["cls"] or 0)
                opn = float(hr["opn"] or cls)
                hi = float(hr["hi"] or cls)
                pct = float(hr["pct"] or 0)
                ma5 = _safe_float(hr["ma5"])
                ma20 = _safe_float(hr["ma20"])
                vr5 = _safe_float(float(hr["vol1"]) / float(hr["avg_vol5"])) if hr["avg_vol5"] else None
                cost = _safe_float(hm.get("cost_price"))
                pnl_pct = round((cls / cost - 1.0) * 100.0, 2) if cost and cost > 0 else None
                diag = diagnose_holding_bar(
                    close=cls, open_px=opn, high=hi, change_pct=pct,
                    ma5=ma5, ma20=ma20, vol_ratio_5d=vr5, turnover_ratio=None,
                )
                holdings_diag.append({
                    "stock_code": code,
                    "stock_name": hm["short_name"],
                    "industry": hm["industry"],
                    "source": hm["source"],
                    "qty": int(hm["qty"]) if hm.get("qty") else None,
                    "cost_price": cost,
                    "close": round(cls, 2),
                    "change_pct": round(pct, 2),
                    "pnl_pct": pnl_pct,
                    "ma5": ma5,
                    "ma20": ma20,
                    "vol_ratio_5d": vr5,
                    **diag,
                })
            # Sort danger alerts first
            sev_ord = {"danger": 0, "warning": 1, "safe": 2}
            holdings_diag.sort(key=lambda x: (sev_ord.get(x["severity"], 9), x["stock_code"]))

    # Market style routing ("分歧切核心，弱势切抱团")
    total = int(m_row["total"] or 1)
    up_cnt = int(m_row["up_cnt"] or 0)
    down_cnt = int(m_row["down_cnt"] or 0)
    limit_up = int(m_row["limit_up"] or 0)
    limit_down = int(m_row["limit_down"] or 0)
    amt_yi = float(m_row["total_amt_yi"] or 0)
    breadth_pct = round(up_cnt / total * 100.0, 1)
    aw_reg = all_weather.get("regime") or {}
    a1_on = bool(aw_reg.get("engine_a1_enabled"))
    a2_on = bool(aw_reg.get("engine_a2_enabled"))

    if limit_down >= 25 or breadth_pct < 30.0:
        cycle = "退潮 / 强分歧弱市"
        style_route = "弱势切抱团低吸 · 严禁追后排"
        pos_cap_pct = 20 if not a1_on else 40
        headline = f"红盘率仅 {breadth_pct}%、跌停 {limit_down} 家，高位大面频发：冠军战法严禁接杂毛（可空仓），只看缩量趋势低吸或等极度冰点反攻。"
    elif a1_on and breadth_pct >= 50.0 and limit_down <= 10:
        cycle = "主升进攻期"
        style_route = "主线龙头 + 低波趋势共振"
        pos_cap_pct = 70
        headline = f"全市场等权站稳 MA20/MA60，红盘率 {breadth_pct}%、涨停 {limit_up} 家：A1 趋势引擎与主线龙头同步启用，顺势做强。"
    elif a2_on:
        cycle = "极度冰点反转日"
        style_route = "冰点抢先手（3日快进快出）"
        pos_cap_pct = 30
        headline = f"恐慌冰点后出现强反转（红盘率 {breadth_pct}%）：A2 冰点引擎触发，适合 3 日快进快出博弈反弹。"
    else:
        cycle = "震荡分化期"
        style_route = "分歧切核心 · 缩量低吸中军"
        pos_cap_pct = 30
        headline = f"震荡轮动（成交 {amt_yi:.0f}亿、红盘率 {breadth_pct}%）：放弃后排跟风，只围绕领涨前2主线核心与缩量回踩5日线中军操作。"

    dragons = []
    for r in dragon_rows:
        cls = float(r["cls"])
        snap_same = str(r["snap_date"] or "")[:10] > td
        light = evaluate_auction_light(
            track="DRAGON", prev_close=cls,
            live_open=_safe_float(r["snap_open"]), live_price=_safe_float(r["snap_price"]),
            is_same_day_live=snap_same,
        )
        turn = float(r["turn_pct"] or 0)
        health = "换手健康" if turn <= 22 else "高换手强博弈"
        dragons.append({
            "stock_code": str(r["stock_code"]),
            "stock_name": str(r["short_name"]),
            "industry": str(r["industry"] or ""),
            "boards_6d": int(r["boards_6d"] or 1),
            "close": cls,
            "change_pct": float(r["pct"]),
            "amount_yi": float(r["amt_yi"]),
            "turnover_pct": turn,
            "net_inflow_yi": float(r["net_yi"] or 0),
            "role": f"6日{int(r['boards_6d'] or 1)}板 · {health}",
            "trigger": f"竞价高开 +1.5%~+5.5% 放量弱转强（{cls*1.015:.2f}~{cls*1.055:.2f}），不追一字",
            "stop_rule": "次日不板/炸板回封无力果断兑现，硬止损 -6%",
            "auction_light": light,
        })

    pullbacks = []
    for r in pullback_rows:
        cls = float(r["cls"])
        ma5 = float(r["ma5"])
        ma20 = float(r["ma20"])
        snap_same = str(r["snap_date"] or "")[:10] > td
        light = evaluate_auction_light(
            track="PULLBACK", prev_close=cls,
            live_open=_safe_float(r["snap_open"]), live_price=_safe_float(r["snap_price"]),
            is_same_day_live=snap_same,
        )
        pullbacks.append({
            "stock_code": str(r["stock_code"]),
            "stock_name": str(r["short_name"]),
            "industry": str(r["industry"] or ""),
            "close": cls,
            "change_pct": float(r["pct"]),
            "amount_yi": float(r["amt_yi"]),
            "vol_ratio_5d": float(r["vr5"]),
            "chg_20d_pct": float(r["chg20_pct"]),
            "ma5": ma5,
            "ma20": ma20,
            "trigger": f"回踩 MA5 附近低吸（{min(ma5, cls)*0.99:.2f}~{max(ma5, cls)*1.01:.2f}），高开 >+2.5% 禁追",
            "stop_rule": f"有效跌破 MA20 ({ma20:.2f}) 果断止损，不死扛",
            "auction_light": light,
        })

    payload = {
        "status": "ok",
        "trade_date": td,
        "market": {
            "up_count": up_cnt,
            "down_count": down_cnt,
            "total_count": total,
            "breadth_pct": breadth_pct,
            "limit_up": limit_up,
            "limit_down": limit_down,
            "total_amount_yi": amt_yi,
            "cycle": cycle,
            "style_route": style_route,
            "position_cap_pct": pos_cap_pct,
            "headline": headline,
            "nuclear_feedback": [dict(r) for r in nuc_rows],
        },
        "all_weather": {
            "action": all_weather.get("action"),
            "action_label": all_weather.get("action_label"),
            "regime": aw_reg,
            "backtest_proof": all_weather.get("backtest_proof"),
            "candidates": all_weather.get("candidates") or [],
        },
        "sector_rotation": {
            "leading": leading_sectors,
            "lagging": lagging_sectors,
        },
        "playbooks": {
            "dragons": dragons,
            "pullbacks": pullbacks,
        },
        "holdings_guard": {
            "count": len(holdings_diag),
            "alert_count": sum(1 for h in holdings_diag if h["severity"] == "danger"),
            "items": holdings_diag,
        },
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }
    with _CACHE_LOCK:
        _CACHE[cache_key] = (now, payload)
        if len(_CACHE) > 24:
            _CACHE.pop(next(iter(_CACHE)))
    return payload


def diagnose_single_stock(engine, stock_code: str, requested_date: str | None = None) -> dict[str, Any]:
    """Instant (<300ms) actionable stock diagnosis for '明天怎么走'."""
    code = str(stock_code or "").strip()[:6]
    if not code.isdigit() or len(code) != 6:
        return {"status": "error", "error": "请输入 6 位股票代码"}

    with engine.connect() as conn:
        td = _resolve_date(conn, requested_date)
        if not td:
            return {"status": "error", "error": "无可用行情数据"}
        snap = conn.execute(
            text(
                "SELECT short_name, industry, turnover_ratio, main_net_inflow, market_cap "
                "FROM sm_stock_snapshot WHERE stock_code = :c"
            ),
            {"c": code},
        ).mappings().first()
        start_40d = (date.fromisoformat(td) - timedelta(days=50)).isoformat()
        bars = conn.execute(
            text(
                """
                SELECT trade_date, open, high, low, close, volume, amount, change_pct
                FROM sm_stock_kline
                WHERE stock_code = :c AND trade_date BETWEEN :s AND :e
                ORDER BY trade_date DESC
                LIMIT 25
                """
            ),
            {"c": code, "s": start_40d, "e": td},
        ).mappings().all()

    if not bars:
        return {"status": "error", "error": f"未找到 {code} 的历史行情"}

    latest = bars[0]
    cls = float(latest["close"])
    opn = float(latest["open"])
    hi = float(latest["high"])
    pct = float(latest["change_pct"])
    amt_yi = round(float(latest["amount"]) / 1e8, 2)
    closes = [float(b["close"]) for b in bars]
    highs = [float(b["high"]) for b in bars]
    vols = [float(b["volume"]) for b in bars]

    ma5 = round(float(np.mean(closes[:5])), 2) if len(closes) >= 5 else None
    ma10 = round(float(np.mean(closes[:10])), 2) if len(closes) >= 10 else None
    ma20 = round(float(np.mean(closes[:20])), 2) if len(closes) >= 20 else None
    vr5 = round(vols[0] / float(np.mean(vols[1:6])), 2) if len(vols) >= 6 and np.mean(vols[1:6]) > 0 else None
    chg5 = round((closes[0] / closes[5] - 1.0) * 100.0, 1) if len(closes) > 5 else None
    chg20 = round((closes[0] / closes[19] - 1.0) * 100.0, 1) if len(closes) >= 20 else None
    res20 = round(max(highs[:20]), 2)
    boards_6d = sum(1 for b in bars[:6] if float(b["change_pct"]) >= 9.5)

    diag = diagnose_holding_bar(
        close=cls, open_px=opn, high=hi, change_pct=pct,
        ma5=ma5, ma20=ma20, vol_ratio_5d=vr5,
        turnover_ratio=_safe_float((snap or {}).get("turnover_ratio")),
        boards_6d=boards_6d,
    )
    support = ma5 if (ma5 and cls >= ma5) else (ma20 or round(cls * 0.96, 2))
    hard_stop = ma20 if (ma20 and cls >= ma20) else round(cls * 0.95, 2)

    scenarios = [
        f"强剧本（弱转强/放量突破）：明日竞价高开 +1%~+4% 且开盘 15 分钟放量站稳 {max(cls, res20):.2f}，顺势看高一线，沿 5 日线（{ma5 or cls:.2f}）持有。",
        f"中性剧本（缩量回踩低吸）：明日小幅低开或回踩 {support:.2f} 附近明显缩量企稳，可轻仓试错（≤10%），不追高。",
        f"弱剧本（破位/高开低走防守）：若高开低走或放量有效跌破 {hard_stop:.2f}，按纪律果断减仓/止损，绝不死扛摊平。",
    ]

    return {
        "status": "ok",
        "trade_date": str(latest["trade_date"])[:10],
        "stock_code": code,
        "stock_name": str((snap or {}).get("short_name") or code),
        "industry": str((snap or {}).get("industry") or "—"),
        "metrics": {
            "close": round(cls, 2),
            "change_pct": round(pct, 2),
            "amount_yi": amt_yi,
            "turnover_pct": _safe_float((snap or {}).get("turnover_ratio")),
            "net_inflow_yi": _safe_float(float((snap or {}).get("main_net_inflow") or 0) / 1e8),
            "ma5": ma5,
            "ma10": ma10,
            "ma20": ma20,
            "vol_ratio_5d": vr5,
            "chg_5d_pct": chg5,
            "chg_20d_pct": chg20,
            "resistance_20d": res20,
            "support_ref": round(support, 2),
            "hard_stop": round(hard_stop, 2),
            "boards_6d": boards_6d,
        },
        "diagnosis": diag,
        "scenarios": scenarios,
        "real_order_authority": False,
    }
