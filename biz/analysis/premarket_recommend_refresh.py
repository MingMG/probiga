# -*- coding: utf-8 -*-
"""08:30 Premarket Refresh for the SINGLE Unified Four-Lane Action Pool.

Reads the previous trading day's ``post_close`` edition from ``_daily_action_pool``,
applies strictly pre-cutoff (``<= 08:30:00`` Shanghai time) announcements, overnight/weekend
news flashes, premarket theme hits, and overnight external-market risk gates, and writes
``editions["premarket"]`` back into ``_daily_action_pool`` WITHOUT overwriting ``post_close``.

Zero look-ahead. Zero duplicate stores. Directly consumed by 08:45 early briefing,
09:26 auction confirmation, Web /api/hot-data/recommended-stocks, and solo_cockpit.
"""
from __future__ import annotations

from datetime import datetime
import json
import logging
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.engine.market_truth import (
    evaluate_recommend_action_policy,
    load_market_truth,
)
from server.engine.strategy_four_lanes import (
    LANE_ORDER,
    POOL_SCHEMA,
    build_four_lane_pool,
    load_action_pool,
    save_premarket_action_pool,
)

SHANGHAI = ZoneInfo("Asia/Shanghai")
_LOG = logging.getLogger(__name__)

_NEG_NEWS_KEYWORDS = (
    "立案", "调查", "处罚", "退市", "违约", "暴雷", "造假", "停产", "起诉",
    "减持", "预亏", "业绩下滑", "问询函", "警示函", "失联", "质押爆仓", "重大诉讼",
)
_CRIT_NEWS_KEYWORDS = ("立案调查", "退市风险", "强制退市", "涉嫌违法", "财务造假", "债务违约")
_POS_NEWS_KEYWORDS = (
    "中标", "重大合同", "业绩预增", "业绩大增", "回购", "增持", "获批",
    "突破", "量产", "战略合作", "利好", "涨价", "政策支持",
)


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def _prev_trade_date(engine: Engine, execution_date: str) -> str:
    with engine.connect() as conn:
        val = conn.execute(
            text(
                "SELECT MAX(trade_date) FROM si_trade_calendar "
                "WHERE trade_date < :d AND trade_status = 1"
            ),
            {"d": execution_date},
        ).scalar()
        if not val:
            val = conn.execute(
                text("SELECT MAX(trade_date) FROM sm_stock_kline WHERE trade_date < :d"),
                {"d": execution_date},
            ).scalar()
    return str(val)[:10] if val else ""


def refresh_premarket_recommend_pool(
    engine: Engine,
    *,
    execution_date: str | None = None,
    cutoff_time: str = "08:30:00",
    persist: bool = True,
) -> dict[str, Any]:
    """Re-gate previous trade day's unified 4-lane post_close pool using strictly <= cutoff_at data.

    Zero look-ahead:
      - st_news_flash: publish_time > prev_td 15:00:00 AND publish_time <= cutoff_at
      - si_notice_eastmoney: notice_date >= prev_td AND COALESCE(source_time, received_at, etl_sync_at) <= cutoff_at
      - st_premarket_theme_stock_candidate: session_date = execution_date AND created_at <= cutoff_at
      - external market gate: latest snapshot available before cutoff_at
    """
    from biz.analysis.sync_analysis_fast import classify_notice_title
    from server.engine.solo_risk_guard import evaluate_external_market_gate

    now = _now_shanghai()
    exec_d = str(execution_date or now.date().isoformat())[:10]
    cutoff_dt = datetime.fromisoformat(f"{exec_d} {cutoff_time[:8]}")
    if exec_d == now.date().isoformat() and now < cutoff_dt:
        cutoff_dt = now
    cutoff_str = cutoff_dt.strftime("%Y-%m-%d %H:%M:%S")

    prev_td = _prev_trade_date(engine, exec_d)
    if not prev_td:
        return {"status": "UNAVAILABLE", "reason": "previous_trade_date_unavailable", "execution_date": exec_d}

    base_pool = load_action_pool(engine, trade_date=prev_td, edition="post_close")
    if base_pool.get("status") != "READY" or not base_pool.get("flat_items"):
        truth = load_market_truth(engine, trade_date=prev_td, auto_build=True)
        if truth.get("status") == "READY":
            base_pool = build_four_lane_pool(engine, truth, trade_date=prev_td, persist=persist)
    if base_pool.get("status") != "READY" or not base_pool.get("flat_items"):
        return {
            "status": "UNAVAILABLE",
            "reason": "post_close_pool_empty",
            "trade_date": prev_td,
            "execution_date": exec_d,
            "data_cutoff_at": cutoff_str,
        }

    base_items = [dict(x) for x in (base_pool.get("flat_items") or [])]
    codes = [str(it.get("stock_code") or "").strip().zfill(6) for it in base_items]
    prev_close_str = f"{prev_td} 15:00:00"

    notices_by_code: dict[str, list[dict[str, Any]]] = {c: [] for c in codes}
    news_by_code: dict[str, list[dict[str, Any]]] = {c: [] for c in codes}
    theme_by_code: dict[str, list[dict[str, Any]]] = {c: [] for c in codes}
    ext_gate: dict[str, Any] = {}
    news_total_scanned = 0

    with engine.connect() as conn:
        try:
            ext_gate = evaluate_external_market_gate(conn) or {}
        except Exception as exc:
            _LOG.warning("premarket external_gate read failed: %s", exc)

        if codes:
            ph = ",".join(f":c{i}" for i in range(len(codes)))
            params = {"prev_td": prev_td, "cutoff": cutoff_str, **{f"c{i}": c for i, c in enumerate(codes)}}
            try:
                nrows = conn.execute(
                    text(
                        f"""
                        SELECT stock_code, notice_date, title,
                               COALESCE(source_time, received_at, etl_sync_at) AS known_at
                          FROM si_notice_eastmoney
                         WHERE stock_code IN ({ph})
                           AND notice_date >= :prev_td
                           AND COALESCE(source_time, received_at, etl_sync_at) <= :cutoff
                         ORDER BY known_at DESC
                        """
                    ),
                    params,
                ).mappings().all()
                for nr in nrows:
                    sc = str(nr["stock_code"]).strip().zfill(6)
                    if sc in notices_by_code:
                        notices_by_code[sc].append({
                            "title": str(nr["title"] or ""),
                            "known_at": str(nr["known_at"] or "")[:19],
                            "sentiment": classify_notice_title(str(nr["title"] or "")),
                        })
            except Exception as exc:
                _LOG.warning("premarket notice query failed: %s", exc)

        try:
            frows = conn.execute(
                text(
                    """
                    SELECT title, content, publish_time, level, stocks
                      FROM st_news_flash
                     WHERE publish_time > :since AND publish_time <= :cutoff
                     ORDER BY publish_time DESC
                     LIMIT 800
                    """
                ),
                {"since": prev_close_str, "cutoff": cutoff_str},
            ).mappings().all()
            news_total_scanned = len(frows)
            name_map = {
                str(it["stock_code"]).zfill(6): str(it.get("stock_name") or it.get("short_name") or "")
                for it in base_items
            }
            for fr in frows:
                hay = f"{fr.get('stocks') or ''} {fr.get('title') or ''} {str(fr.get('content') or '')[:240]}"
                for sc in codes:
                    nm = name_map.get(sc, "")
                    if sc in hay or (len(nm) >= 2 and nm in hay):
                        news_by_code[sc].append({
                            "title": str(fr.get("title") or "")[:160],
                            "publish_time": str(fr.get("publish_time") or "")[:19],
                            "level": str(fr.get("level") or "C"),
                        })
        except Exception as exc:
            _LOG.warning("premarket news_flash query failed: %s", exc)

        if codes:
            ph = ",".join(f":tc{i}" for i in range(len(codes)))
            tparams = {"ex_d": exec_d, "cutoff": cutoff_str, **{f"tc{i}": c for i, c in enumerate(codes)}}
            try:
                trows = conn.execute(
                    text(
                        f"""
                        SELECT c.stock_code, c.theme_name, c.candidate_score
                          FROM st_premarket_theme_stock_candidate c
                          JOIN st_premarket_theme_forecast_run r ON r.run_uid = c.run_uid
                         WHERE r.session_date = :ex_d
                           AND r.cutoff_at <= :cutoff
                           AND c.created_at <= :cutoff
                           AND c.stock_code IN ({ph})
                         ORDER BY c.candidate_score DESC
                        """
                    ),
                    tparams,
                ).mappings().all()
                for tr in trows:
                    sc = str(tr["stock_code"]).strip().zfill(6)
                    if sc in theme_by_code:
                        theme_by_code[sc].append({
                            "theme_name": str(tr["theme_name"] or ""),
                            "candidate_score": float(tr["candidate_score"] or 0.0),
                        })
            except Exception as exc:
                _LOG.warning("premarket theme forecast query failed: %s", exc)

    policy = dict(base_pool.get("action_policy") or {})
    if not policy:
        mt = load_market_truth(engine, trade_date=prev_td, auto_build=False)
        policy = dict((mt or {}).get("action_policy") or evaluate_recommend_action_policy((mt or {}).get("metrics") or {}))

    ext_anti_nuclear = bool(ext_gate.get("anti_nuclear"))
    ext_items = list(ext_gate.get("items") or [])
    ext_worst = min(
        (float(x["change_pct"]) for x in ext_items if x.get("change_pct") is not None and "VIX" not in str(x.get("name") or "").upper()),
        default=0.0,
    )
    if ext_anti_nuclear or ext_worst <= -2.5:
        policy["position_cap_pct"] = min(int(policy.get("position_cap_pct") or 15), 15)
        policy["single_stock_cap_pct"] = min(int(policy.get("single_stock_cap_pct") or 5), 5)
        if policy.get("action_level") == "EXECUTABLE":
            policy["action_level"] = "TRIAL"
            policy["action_label"] = "谨慎试错（盘前外盘降级）"
        policy["reasons"] = list(policy.get("reasons") or []) + [
            f"盘前外盘冲击({ext_gate.get('label') or f'{ext_worst:+.2f}%'})，下调总仓位上限至≤{policy['position_cap_pct']}%"
        ]

    single_cap = int(policy.get("single_stock_cap_pct") or 0)
    pos_cap = int(policy.get("position_cap_pct") or 0)
    lanes_out: dict[str, list[dict[str, Any]]] = {k: [] for k in LANE_ORDER}
    kept: list[dict[str, Any]] = []
    removed: list[dict[str, Any]] = []

    for raw in base_items:
        item = json.loads(json.dumps(raw, ensure_ascii=False, default=str))
        sc = str(item.get("stock_code") or "").strip().zfill(6)
        lane_key = str(item.get("lane") or "short_term")
        if lane_key not in lanes_out:
            lane_key = "short_term"
        reasons: list[str] = []
        adj = "UNCHANGED"
        exclude = False

        for n in notices_by_code.get(sc, ()):
            sent = n["sentiment"]
            title = n["title"]
            if sent == "CRITICAL" or any(k in title for k in _CRIT_NEWS_KEYWORDS):
                exclude = True
                reasons.append(f"盘前重大利空公告({n['known_at']}): {title[:60]}")
            elif sent == "NEGATIVE":
                adj = "DOWNGRADED"
                reasons.append(f"盘前利空公告({n['known_at']}): {title[:60]}")
            elif sent == "POSITIVE" and adj != "DOWNGRADED":
                adj = "BOOSTED"
                reasons.append(f"盘前利好公告({n['known_at']}): {title[:60]}")

        for nf in news_by_code.get(sc, ()):
            t = nf["title"]
            if any(k in t for k in _CRIT_NEWS_KEYWORDS):
                exclude = True
                reasons.append(f"盘前重大利空快讯({nf['publish_time']}): {t[:60]}")
            elif any(k in t for k in _NEG_NEWS_KEYWORDS):
                adj = "DOWNGRADED"
                reasons.append(f"盘前偏空快讯({nf['publish_time']}): {t[:60]}")
            elif any(k in t for k in _POS_NEWS_KEYWORDS) and adj != "DOWNGRADED":
                adj = "BOOSTED"
                reasons.append(f"盘前催化快讯({nf['publish_time']}): {t[:60]}")

        themes = theme_by_code.get(sc, ())
        if themes and adj != "DOWNGRADED" and not exclude:
            adj = "BOOSTED"
            t_names = "、".join(t["theme_name"] for t in themes[:2])
            reasons.append(f"命中盘前题材催化({t_names})")

        if ext_anti_nuclear or ext_worst <= -2.5:
            if adj == "UNCHANGED":
                adj = "DOWNGRADED"
            reasons.append("外盘防核门禁触发，仓位下调并收紧试错")

        item["premarket_adjustment"] = "REMOVED" if exclude else adj
        item["premarket_reasons"] = reasons
        item["action_level"] = str(policy.get("action_level") or item.get("action_level") or "LIGHT_TRIAL")
        item["action_label"] = str(policy.get("action_label") or item.get("action_label") or "轻仓试错")
        item["position_cap_pct"] = pos_cap
        item["single_stock_cap_pct"] = single_cap

        if exclude:
            item["watch_only"] = True
            item["auction_status"] = "PREMARKET_EXCLUDED"
            item["auction_note"] = "；".join(reasons[:2])
            removed.append(item)
            continue

        cur_score = float(item.get("score") or 0.0)
        if adj == "DOWNGRADED":
            item["score"] = round(max(0.0, cur_score - 4.0), 1)
            item["single_stock_cap_pct"] = max(0, int(round(single_cap * 0.5)))
        elif adj == "BOOSTED":
            item["score"] = round(min(100.0, cur_score + 4.0), 1)
        if reasons:
            item["reason"] = (f"[盘前{adj}] " + "；".join(reasons[:2]) + " | " + str(item.get("reason") or ""))[:500]
        lanes_out[lane_key].append(item)
        kept.append(item)

    for k in LANE_ORDER:
        lanes_out[k].sort(key=lambda x: (float(x.get("score") or 0.0), str(x.get("stock_code") or "")), reverse=True)
    kept.sort(key=lambda x: (float(x.get("score") or 0.0), str(x.get("stock_code") or "")), reverse=True)

    ctx = {
        "execution_date": exec_d,
        "source_trade_date": prev_td,
        "data_cutoff_at": cutoff_str,
        "news_scanned": news_total_scanned,
        "external_label": str(ext_gate.get("label") or ""),
        "external_anti_nuclear": ext_anti_nuclear,
        "kept_count": len(kept),
        "removed_count": len(removed),
        "boosted_count": sum(1 for x in kept if x["premarket_adjustment"] == "BOOSTED"),
        "downgraded_count": sum(1 for x in kept if x["premarket_adjustment"] == "DOWNGRADED"),
    }
    observed_at = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    premarket_doc: dict[str, Any] = {
        "schema": POOL_SCHEMA,
        "status": "READY",
        "edition": "premarket",
        "trade_date": prev_td,
        "execution_date": exec_d,
        "data_cutoff_at": cutoff_str,
        "observed_at": observed_at,
        "truth_hash": base_pool.get("truth_hash"),
        "top_n": base_pool.get("top_n", len(base_items)),
        "sentiment_cycle": base_pool.get("sentiment_cycle"),
        "sentiment_label": base_pool.get("sentiment_label"),
        "action_policy": policy,
        "no_trade": bool(policy.get("action_level") == "WATCH_ONLY"),
        "light": base_pool.get("light", "YELLOW"),
        "position_cap_pct": pos_cap,
        "single_stock_cap_pct": single_cap,
        "lane_notes": {
            k: f"盘前版(截止 {cutoff_str[11:16]}) · 总仓≤{pos_cap}% · {len(lanes_out[k])} 只"
            for k in LANE_ORDER
        },
        "lanes": lanes_out,
        "flat_items": kept,
        "removed_items": removed,
        "premarket_context": ctx,
        "total_candidates": len(kept),
        "auction_confirmed_at": None,
    }
    if persist:
        save_premarket_action_pool(engine, trade_date=prev_td, premarket_doc=premarket_doc)

    return {
        "status": "OK",
        "edition": "premarket",
        "trade_date": prev_td,
        "execution_date": exec_d,
        "data_cutoff_at": cutoff_str,
        "action_policy": policy,
        "lanes": lanes_out,
        "items": kept,
        "removed_items": removed,
        "premarket_context": ctx,
    }


def find_missed_recent_recommend_dates(
    engine: Engine,
    *,
    as_of_date: str | None = None,
    lookback_sessions: int = 5,
    min_kline_rows: int = 4500,
) -> list[str]:
    """Return recent closed trading days with complete K-line but no done analysis_fast run."""
    anchor = str(as_of_date or _now_shanghai().date().isoformat())[:10]
    with engine.connect() as conn:
        cal_rows = conn.execute(
            text(
                """
                SELECT trade_date
                  FROM si_trade_calendar
                 WHERE trade_date <= :anchor AND trade_status = 1
                 ORDER BY trade_date DESC
                 LIMIT :lim
                """
            ),
            {"anchor": anchor, "lim": int(lookback_sessions) + 1},
        ).fetchall()
        candidates = [str(r[0])[:10] for r in cal_rows]
        if not candidates:
            return []
        ph = ",".join(f":d{i}" for i in range(len(candidates)))
        params = {f"d{i}": d for i, d in enumerate(candidates)}
        k_counts = {
            str(r[0])[:10]: int(r[1] or 0)
            for r in conn.execute(
                text(
                    f"SELECT trade_date, COUNT(*) FROM sm_stock_kline "
                    f"WHERE k_type = 1 AND adjust_type = 0 AND trade_date IN ({ph}) GROUP BY trade_date"
                ),
                params,
            ).fetchall()
        }
        done_dates = {
            str(r[0])[:10]
            for r in conn.execute(
                text(
                    f"SELECT DISTINCT trade_date FROM st_recommended_run_history "
                    f"WHERE status = 'done' AND trade_date IN ({ph})"
                ),
                params,
            ).fetchall()
        }
    return sorted(d for d in candidates if k_counts.get(d, 0) >= min_kline_rows and d not in done_dates)
