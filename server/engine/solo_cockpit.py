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
from server.engine.solo_risk_guard import (
    compute_atr_sizing,
    evaluate_account_drawdown_governor,
    evaluate_external_market_gate,
    evaluate_premarket_health,
    evaluate_sector_crowding,
    get_shadow_and_deviation_summary,
    screen_landmines,
)

_CACHE_TTL = 1800.0
_DB_CACHE_KEY = "_solo_cockpit_cache"
_CACHE_LOCK = threading.Lock()
_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_REFRESHING: set[str] = set()


def _db_cache_read(engine, cache_key: str) -> tuple[float, dict[str, Any]] | None:
    try:
        from server.engine.gj_live_broker import _kv_get
        with engine.connect() as conn:
            blob = _kv_get(conn, _DB_CACHE_KEY, None)
        if isinstance(blob, dict) and blob.get("cache_key") == cache_key and isinstance(blob.get("payload"), dict):
            return float(blob.get("ts") or 0.0), blob["payload"]
    except Exception:
        pass
    return None


def _db_cache_write(engine, cache_key: str, payload: dict[str, Any]) -> None:
    try:
        from server.engine.gj_live_broker import _kv_set
        with engine.begin() as conn:
            _kv_set(conn, _DB_CACHE_KEY, {"cache_key": cache_key, "ts": time.time(), "payload": payload}, updated_by="solo_cache")
    except Exception:
        pass

# 2-year empirical full-market backtest (2024-12-20 ~ 2026-12-18, 484 trading days, 5,247 A-shares,
# strict T+1 open buy, one-word limit-up filtered, 0.15% round-trip cost, zero look-ahead)
BACKTEST_SCORECARD_2Y: dict[str, Any] = {
    "period": "2024-12-20 ~ 2026-12-18",
    "trading_days": 484,
    "cost_model": "严格 T+1 开盘买入 · 过滤一字板 · 双边扣 0.15% 费用",
    "rows": [
        {
            "key": "all_weather_dual",
            "name": "轨道 B · 全天候双引擎（A1低波强趋势 + A2冰点反攻）",
            "win_rate": "盈亏比 2.04",
            "avg_ret": "卡玛 1.54",
            "is_2025": "+16.7%",
            "oos_2026": "+11.8%",
            "cum_2y": "+30.5%",
            "max_dd": "-9.2%",
            "status": "主引擎 · 已启用",
            "tone": "safe",
            "note": "弱市(<MA60)严格空仓防守，样本内外双正、回撤最小",
        },
        {
            "key": "dragon_t1",
            "name": "轨道 A · 冠军身位龙（竞价 -2%~+5% · 隔日不板即兑现）",
            "win_rate": "52.1% (1429笔)",
            "avg_ret": "笔均 +0.57%",
            "is_2025": "+130.8%",
            "oos_2026": "+416.1%",
            "cum_2y": "显著正期望",
            "max_dd": "-23.4%",
            "status": "仅限隔日 · 轻仓",
            "tone": "warning",
            "note": "⚠️ 违纪拿3天即变 -1.6% / 回撤 -45.9%，严守次日不板兑现",
        },
        {
            "key": "retired_raw_pb",
            "name": "已淘汰对照 · 旧裸缩量回踩MA5（无大盘门禁 · 持有5日）",
            "win_rate": "43.4% (1412笔)",
            "avg_ret": "笔均 -0.35%",
            "is_2025": "-0.1%",
            "oos_2026": "-31.9%",
            "cum_2y": "-32.0%",
            "max_dd": "-43.4%",
            "status": "已淘汰（负期望）",
            "tone": "danger",
            "note": "弱市易接下跌中继，已由轨道 B 全天候双引擎替代",
        },
        {
            "key": "benchmark_eq_a",
            "name": "基准参照 · 等权全A指数（5,247只A股）",
            "win_rate": "全市场等权",
            "avg_ret": "—",
            "is_2025": "—",
            "oos_2026": "—",
            "cum_2y": "+13.6%",
            "max_dd": "-29.0%",
            "status": "市场基准",
            "tone": "neutral",
            "note": "A1 多头达标 218/484 天 · A2 冰点反攻 51/484 天",
        },
    ],
}


def _load_ai_theme_radar(engine, trade_date: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Load top AI news catalyst themes from research_radar for cross-linkage (non-blocking)."""
    try:
        from biz.research_radar.radar import build_research_radar

        radar = build_research_radar(engine, trade_date or None) or {}
        raw_themes = list(radar.get("themes") or [])
        top_themes: list[dict[str, Any]] = []
        for t in raw_themes:
            if not t.get("active") and str(t.get("rank_tier") or "") not in ("S", "A"):
                continue
            top_themes.append({
                "rank": t.get("rank"),
                "id": str(t.get("id") or ""),
                "name": str(t.get("name") or ""),
                "category": str(t.get("category") or ""),
                "rank_tier": str(t.get("rank_tier") or "观察"),
                "score": t.get("score"),
                "status": str(t.get("status") or ""),
                "keywords": list(t.get("keywords") or []),
                "stock_codes": {
                    str(s.get("code") or "").split(".")[0].zfill(6)
                    for s in (t.get("stocks") or [])
                    if s and s.get("code")
                },
            })
        return top_themes, raw_themes
    except Exception:
        return [], []


def _match_stock_ai_themes(
    stock_code: str,
    stock_name: str,
    industry: str,
    themes: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    code = str(stock_code or "").split(".")[0].zfill(6)
    hay = f"{stock_name or ''} {industry or ''}".lower()
    matched: list[dict[str, Any]] = []
    for t in themes:
        hit = code in (t.get("stock_codes") or set())
        if not hit and hay.strip():
            for kw in (t.get("keywords") or []):
                k = str(kw or "").strip().lower()
                if len(k) >= 2 and k in hay:
                    hit = True
                    break
        if hit:
            matched.append({
                "name": t.get("name") or "",
                "rank_tier": t.get("rank_tier") or "A",
                "score": t.get("score"),
            })
            if len(matched) >= 2:
                break
    return matched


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
        # Cross-worker / post-restart persistent DB cache (<80ms)
        db_hit = _db_cache_read(engine, cache_key)
        if db_hit:
            db_ts, db_payload = db_hit
            with _CACHE_LOCK:
                _CACHE[cache_key] = (now, db_payload)
                if (time.time() - db_ts) >= _CACHE_TTL and cache_key not in _REFRESHING:
                    _REFRESHING.add(cache_key)
                    def _bg_db():
                        try:
                            build_solo_cockpit(engine, requested_date=requested_date, _force=True)
                        except Exception:
                            pass
                        finally:
                            with _CACHE_LOCK:
                                _REFRESHING.discard(cache_key)
                    threading.Thread(target=_bg_db, daemon=True).start()
            return db_payload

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

        # 5. Track B: 2Y-Verified All-Weather Dual-Engine (A1 Low-Vol Trend / A2 Icepoint Rebound)
        # Replaces negative-EV raw shrink-vol MA5 pullback (-32.0% over 2Y) with verified +30.5% / -9.2% MDD engine.
        start_40d = (date.fromisoformat(td) - timedelta(days=45)).isoformat()
        aw_cands = list(all_weather.get("candidates") or [])
        aw_snap_map: dict[str, dict[str, Any]] = {}
        if aw_cands:
            aw_codes = [str(c["stock_code"]) for c in aw_cands if c.get("stock_code")]
            if aw_codes:
                aw_ph = ",".join(f":ac{i}" for i in range(len(aw_codes)))
                aw_snaps = conn.execute(
                    text(
                        f"SELECT stock_code, trade_date AS snap_date, open AS snap_open, price AS snap_price "
                        f"FROM sm_stock_snapshot WHERE stock_code IN ({aw_ph})"
                    ),
                    {f"ac{i}": c for i, c in enumerate(aw_codes)},
                ).mappings().all()
                aw_snap_map = {str(r["stock_code"]): dict(r) for r in aw_snaps}

        # 6. Holdings Guard: Guojin real holdings + Watchlist real holdings (is_holding=1) + V2 paper open lots
        from server.engine.gj_live_broker import load_real_guojin_positions

        gj_hold = load_real_guojin_positions(conn)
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
        for r in list(gj_hold) + list(real_hold) + list(v2_hold):
            c = str(r["stock_code"])
            if c not in hold_map or r["source"] == "GUOJIN_REAL":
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

        # 7. Full-loop risk guards: External market gate, Drawdown governor, Pre-market health, Crowding, Landmines, ATR sizing, Shadow ledger
        external_gate = evaluate_external_market_gate(conn)
        drawdown_governor = evaluate_account_drawdown_governor(conn)
        premarket_health = evaluate_premarket_health(conn, td)
        crowding_map = evaluate_sector_crowding(conn, td, [str(s["industry"]) for s in leading_sectors])
        for s in leading_sectors:
            cr = crowding_map.get(str(s["industry"]))
            if cr:
                s["crowding"] = cr

        all_cand_codes = list({str(r["stock_code"]) for r in dragon_rows} | {str(c.get("stock_code") or "") for c in aw_cands if c.get("stock_code")})
        snap_flow_map = {
            str(r["stock_code"]): (float(r.get("net_yi") or 0), float(r.get("turn_pct") or 0))
            for r in dragon_rows
        }
        landmine_map = screen_landmines(conn, all_cand_codes, td, snap_flow_map)

        # Batch 20-day H/L/C bars for ATR sizing on surviving candidates
        surviving_codes = [c for c in all_cand_codes if c not in landmine_map]
        atr_bars: dict[str, tuple[list[float], list[float], list[float]]] = {}
        if surviving_codes:
            a_ph = ",".join(f":at{i}" for i in range(len(surviving_codes)))
            a_rows = conn.execute(
                text(
                    f"""
                    SELECT stock_code, high, low, close
                    FROM sm_stock_kline
                    WHERE stock_code IN ({a_ph}) AND trade_date BETWEEN :s40 AND :d
                    ORDER BY stock_code, trade_date DESC
                    """
                ),
                {"s40": start_40d, "d": td, **{f"at{i}": c for i, c in enumerate(surviving_codes)}},
            ).mappings().all()
            for ar in a_rows:
                sc = str(ar["stock_code"])
                hs, ls, cs = atr_bars.setdefault(sc, ([], [], []))
                if len(cs) < 21:
                    hs.append(float(ar["high"] or ar["close"] or 0))
                    ls.append(float(ar["low"] or ar["close"] or 0))
                    cs.append(float(ar["close"] or 0))

        shadow_ledger = get_shadow_and_deviation_summary(conn, td, set(hold_map.keys()))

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

    # Apply Account Drawdown Governor & External Market Anti-Nuclear Gate
    gov_scale = float(drawdown_governor.get("position_scale", 1.0))
    if drawdown_governor.get("cap_override_pct") is not None:
        pos_cap_pct = min(pos_cap_pct, int(drawdown_governor["cap_override_pct"]))
    elif gov_scale < 1.0:
        pos_cap_pct = max(10, int(round(pos_cap_pct * gov_scale)))
    if external_gate.get("anti_nuclear"):
        pos_cap_pct = min(pos_cap_pct, 20)
        headline = f"【外盘防核】{external_gate.get('advice', '')} " + headline

    top3_mainlines = {str(s["industry"]) for s in leading_sectors[:3]}
    landmines_blocked: list[dict[str, Any]] = []

    ai_themes_index, _ = _load_ai_theme_radar(engine, td)
    dragons = []
    for r in dragon_rows:
        code = str(r["stock_code"])
        if code in landmine_map:
            landmines_blocked.append({
                "stock_code": code,
                "stock_name": str(r["short_name"]),
                "track": "轨道A龙头",
                "reasons": landmine_map[code],
            })
            continue
        cls = float(r["cls"])
        ind = str(r["industry"] or "")
        snap_same = str(r["snap_date"] or "")[:10] > td
        light = evaluate_auction_light(
            track="DRAGON", prev_close=cls,
            live_open=_safe_float(r["snap_open"]), live_price=_safe_float(r["snap_price"]),
            is_same_day_live=snap_same,
        )
        turn = float(r["turn_pct"] or 0)
        health = "换手健康" if turn <= 22 else "高换手强博弈"
        hard_stop = round(cls * 0.94, 2)
        hs, ls, cs = atr_bars.get(code, ([cls * 1.05], [cls * 0.95], [cls]))
        atr_sz = compute_atr_sizing(hs, ls, cs, hard_stop, max_risk_pct=1.0, max_single_pct=10.0, governor_scale=gov_scale)
        cr = crowding_map.get(ind) or {}
        dragons.append({
            "stock_code": code,
            "stock_name": str(r["short_name"]),
            "industry": ind,
            "in_mainline": ind in top3_mainlines,
            "crowding_overheated": bool(cr.get("overheated")),
            "boards_6d": int(r["boards_6d"] or 1),
            "close": cls,
            "change_pct": float(r["pct"]),
            "amount_yi": float(r["amt_yi"]),
            "turnover_pct": turn,
            "net_inflow_yi": float(r["net_yi"] or 0),
            "role": f"6日{int(r['boards_6d'] or 1)}板 · {health}",
            "trigger": f"竞价高开 +1.5%~+5.5% 放量弱转强（{cls*1.015:.2f}~{cls*1.055:.2f}），不追一字",
            "stop_rule": "次日不板/炸板回封无力果断兑现，硬止损 -6%",
            "hard_stop": hard_stop,
            "atr_sizing": atr_sz,
            "auction_light": light,
            "ai_themes": _match_stock_ai_themes(code, str(r["short_name"]), ind, ai_themes_index),
        })

    pullbacks = []
    for c in aw_cands:
        code = str(c.get("stock_code") or "")
        if code in landmine_map:
            landmines_blocked.append({
                "stock_code": code,
                "stock_name": str(c.get("stock_name") or code),
                "track": "轨道B双引擎",
                "reasons": landmine_map[code],
            })
            continue
        cls = float(c.get("close") or 0)
        ind = str(c.get("industry") or "")
        sn = aw_snap_map.get(code) or {}
        snap_same = str(sn.get("snap_date") or "")[:10] > td
        light = evaluate_auction_light(
            track="PULLBACK", prev_close=cls,
            live_open=_safe_float(sn.get("snap_open")), live_price=_safe_float(sn.get("snap_price")),
            is_same_day_live=snap_same,
        )
        hard_stop = float(c.get("stop_loss") or round(cls * 0.94, 2))
        hs, ls, cs = atr_bars.get(code, ([cls * 1.03], [cls * 0.97], [cls]))
        atr_sz = compute_atr_sizing(hs, ls, cs, hard_stop, max_risk_pct=1.2, max_single_pct=20.0, governor_scale=gov_scale)
        cr = crowding_map.get(ind) or {}
        pullbacks.append({
            "engine": str(c.get("engine") or ""),
            "engine_label": str(c.get("engine_label") or "全天候双引擎"),
            "stock_code": code,
            "stock_name": str(c.get("stock_name") or code),
            "industry": ind,
            "in_mainline": ind in top3_mainlines,
            "crowding_overheated": bool(cr.get("overheated")),
            "close": cls,
            "change_pct": float(c.get("change_pct") or 0),
            "amount_yi": float(c.get("amount_yi") or 0),
            "vol_ratio_5d": _safe_float(c.get("vol_ratio_5d")),
            "chg_20d_pct": _safe_float(c.get("chg_20d_pct")),
            "trigger": str(c.get("entry_rule") or ""),
            "stop_rule": f"硬止损 {c.get('stop_loss')} / 止盈 {c.get('take_profit')} / 最长持有 {c.get('max_hold_days')}日",
            "hard_stop": hard_stop,
            "atr_sizing": atr_sz,
            "auction_light": light,
            "ai_themes": _match_stock_ai_themes(code, str(c.get("stock_name") or code), ind, ai_themes_index),
        })

    ai_themes_top = [
        {
            "rank": t.get("rank"),
            "name": t.get("name"),
            "category": t.get("category"),
            "rank_tier": t.get("rank_tier"),
            "score": t.get("score"),
            "status": t.get("status"),
        }
        for t in ai_themes_index[:8]
    ]

    # Attach unified Single Source of Truth (Sentiment + Top-3 Mainlines + Event Stream + 4-Lane Pool + Scorecard)
    unified_bundle: dict[str, Any] = {}
    holding_handoffs: list[dict[str, Any]] = []
    try:
        from server.common.battle_chain_delivery import load_unified_battle_bundle
        from server.engine.strategy_four_lanes import evaluate_holding_handoffs

        unified_bundle = load_unified_battle_bundle(engine, trade_date=td)
        mt = unified_bundle.get("market_truth") or {}
        if mt.get("status") == "READY":
            mt_sent = mt.get("sentiment") or {}
            mt_gate = mt.get("no_trade_gate") or {}
            cycle = f"{mt_sent.get('cycle', '')} · {mt_sent.get('label', cycle)}"
            pos_cap_pct = min(int(pos_cap_pct), int(mt_gate.get("position_cap_pct") or pos_cap_pct))
            headline = str(mt_gate.get("headline") or headline)
            holding_handoffs = evaluate_holding_handoffs(holdings_diag, mt)
    except Exception:
        unified_bundle = {}

    payload = {
        "status": "ok",
        "trade_date": td,
        "unified_truth": unified_bundle,
        "holding_handoffs": holding_handoffs,
        "premarket_health": premarket_health,
        "external_gate": external_gate,
        "drawdown_governor": drawdown_governor,
        "landmines_blocked": landmines_blocked,
        "shadow_ledger": shadow_ledger,
        "backtest_scorecard": BACKTEST_SCORECARD_2Y,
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
        "ai_themes_top": ai_themes_top,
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
    _db_cache_write(engine, cache_key, payload)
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
    lows = [float(b["low"]) for b in bars]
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
    atr_sz = compute_atr_sizing(highs, lows, closes, hard_stop, max_risk_pct=1.2, max_single_pct=15.0)
    with engine.connect() as conn:
        lm = screen_landmines(conn, [code], str(latest["trade_date"])[:10])
    landmine_alerts = lm.get(code) or []

    scenarios = [
        f"强剧本（弱转强/放量突破）：明日竞价高开 +1%~+4% 且开盘 15 分钟放量站稳 {max(cls, res20):.2f}，顺势看高一线，沿 5 日线（{ma5 or cls:.2f}）持有。",
        f"中性剧本（缩量回踩低吸）：明日小幅低开或回踩 {support:.2f} 附近明显缩量企稳，按 ATR 建议仓位 ≤{atr_sz.get('rec_pos_pct', 10)}% 试错，不追高。",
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
            "atr_pct": atr_sz.get("atr_pct"),
            "rec_pos_pct": atr_sz.get("rec_pos_pct"),
        },
        "landmine_alerts": landmine_alerts,
        "diagnosis": diag,
        "scenarios": scenarios,
        "real_order_authority": False,
    }
