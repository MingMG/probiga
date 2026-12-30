# -*- coding: utf-8 -*-
"""Unified Market Truth Layer — Single Source of Truth for ProBigA.

Replaces fragmented sentiment/regime/mainline calculations with one deterministic,
zero-DDL persisted daily truth object (``st_strategy_center_config._market_truth_daily``):
  1. One 5-state sentiment cycle (ICE / START / FERMENT / CLIMAX / EBB) with hysteresis
  2. One Eastmoney-concept Top-3 mainline engine (START / FERMENT / CLIMAX / EBB)
  3. One top-level "今日不宜出手" (No-Trade Gate) traffic light shared by Web & WeCom

Also absorbs the V2 market-state transition helper formerly in ``market_state_v2.py``.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, time as datetime_time, timedelta
import hashlib
import json
import math
import statistics
import time as _time
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.common.versioned_strategy_config import (
    load_market_state_config,
    market_state_config_hash,
)

SCHEMA = "probiga.market-truth.v3"
TRUTH_DAILY_KEY = "_market_truth_daily"
TRUTH_LATEST_KEY = "_market_truth_latest"
MAX_HISTORY_DAYS = 90
SHANGHAI = ZoneInfo("Asia/Shanghai")

CYCLE_META: dict[str, dict[str, Any]] = {
    "ICE": {
        "label": "冰点试错期",
        "position_cap_pct": 20,
        "advice": "冰点轻仓配比试错（⚡弹性40% + 🛡️稳健60%），总仓≤20%、严守止损",
    },
    "START": {
        "label": "启动修复期",
        "position_cap_pct": 40,
        "advice": "情绪转暖启动（⚡弹性55% + 🛡️稳健45%），平量首日总仓≤30%、放量确认≤40%",
    },
    "FERMENT": {
        "label": "发酵主升期",
        "position_cap_pct": 60,
        "advice": "主线明确、赚钱效应持续（⚡弹性60% + 🛡️稳健40%），四赛道全开主升进攻（总仓 50%–70%）",
    },
    "CLIMAX": {
        "label": "高潮分化期",
        "position_cap_pct": 30,
        "advice": "高潮防分化（⚡弹性35% + 🛡️稳健65%）：核心分歧低吸+精选弹性试错，禁追后排跟风（总仓≤30%）",
    },
    "EBB": {
        "label": "退潮防守期",
        "position_cap_pct": 15,
        "advice": "退潮轻仓配比试错（⚡弹性30% + 🛡️稳健70%）：逆势低吸为主+小仓弹性试错，总仓≤15%、单票≤5%",
    },
}

ALL_LANES: tuple[str, ...] = ("short_term", "swing", "main_wave", "mainline")

STYLE_BUCKET_LABELS: dict[str, str] = {
    "ELASTIC": "⚡ 弹性试错",
    "STEADY": "🛡️ 稳健趋势",
}
CAPITAL_FLOW_DISCLAIMER = "仅供参考，谨防拆单失真，结合量价看"

# All-weather A-share-account tradable defensive ETF universe (verified 2025 IS & 2026 OOS)
DEFENSIVE_ETF_UNIVERSE: tuple[tuple[str, str, str], ...] = (
    ("518880", "黄金ETF", "避险贵金属"),
    ("511010", "国债ETF", "利率防御"),
    ("512890", "红利低波ETF", "低波高息"),
    ("510880", "红利ETF", "高息防御"),
    ("513100", "纳指ETF", "海外科技"),
    ("513500", "标普500ETF", "海外宽基"),
    ("511380", "可转债ETF", "股债双性"),
)
CASH_DEFENSE_ETF: tuple[str, str, str] = ("511880", "银华日利ETF", "场内现金理财")


def resolve_style_bucket(item: Mapping[str, Any] | None) -> tuple[str, str]:
    """Return canonical (style_bucket, style_bucket_label) for a candidate item."""
    if isinstance(item, Mapping):
        raw = str(item.get("style_bucket") or "").strip().upper()
        if raw in STYLE_BUCKET_LABELS:
            return raw, str(item.get("style_bucket_label") or STYLE_BUCKET_LABELS[raw])
        lane = str(item.get("lane") or item.get("primary_strategy") or item.get("engine") or "").strip().lower()
        sub = str(item.get("sub_strategy") or item.get("strategy_profile") or "").strip().lower()
        if lane == "short_term" or sub.startswith("st_"):
            return "ELASTIC", STYLE_BUCKET_LABELS["ELASTIC"]
    return "STEADY", STYLE_BUCKET_LABELS["STEADY"]


def format_capital_flow_yuan(val: Any) -> str:
    """Format RMB yuan flow value into concise Chinese label (+1.99亿 / -2460万 / +52.3万)."""
    if val is None or val == "":
        return "—"
    try:
        v = float(val)
    except (TypeError, ValueError):
        return "—"
    if math.isnan(v) or math.isinf(v):
        return "—"
    if abs(v) < 0.5:
        return "0"
    sign = "+" if v > 0 else "-"
    av = abs(v)
    if av >= 1e8:
        return f"{sign}{av / 1e8:.2f}亿"
    if av >= 1e4:
        wan = av / 1e4
        return f"{sign}{wan:.0f}万" if wan >= 100.0 else f"{sign}{wan:.1f}万"
    return f"{sign}{av:.0f}元"


def build_capital_flow_breakdown(
    *,
    main_net: Any = None,
    super_large_net: Any = None,
    large_net: Any = None,
    medium_net: Any = None,
    small_net: Any = None,
    flow_time: str = "",
    flow_source: str = "unavailable",
) -> dict[str, Any]:
    """Build standardized 5-tier capital flow payload (主力 / 超大单 / 大单 / 中单 / 小单)."""
    def _clean(x: Any) -> float | None:
        if x is None or x == "":
            return None
        try:
            f = float(x)
            return None if (math.isnan(f) or math.isinf(f)) else round(f, 2)
        except (TypeError, ValueError):
            return None

    m_v = _clean(main_net)
    sl_v = _clean(super_large_net)
    lg_v = _clean(large_net)
    md_v = _clean(medium_net)
    sm_v = _clean(small_net)
    avail = m_v is not None
    main_fmt = format_capital_flow_yuan(m_v)
    sl_fmt = format_capital_flow_yuan(sl_v)
    lg_fmt = format_capital_flow_yuan(lg_v)
    md_fmt = format_capital_flow_yuan(md_v)
    sm_fmt = format_capital_flow_yuan(sm_v)
    return {
        "main_net": m_v,
        "super_large_net": sl_v,
        "large_net": lg_v,
        "medium_net": md_v,
        "small_net": sm_v,
        "main_label": f"主力 {main_fmt}" if avail else "主力 —",
        "super_large_label": sl_fmt,
        "large_label": lg_fmt,
        "medium_label": md_fmt,
        "small_label": sm_fmt,
        "detail_label": f"超大 {sl_fmt} / 大 {lg_fmt} / 中 {md_fmt} / 小 {sm_fmt}",
        "flow_time": str(flow_time or "").strip(),
        "flow_source": str(flow_source or "unavailable"),
        "available": avail,
        "disclaimer": CAPITAL_FLOW_DISCLAIMER,
    }


def attach_capital_flow_breakdown(
    engine: Engine,
    items: Sequence[dict[str, Any]],
    *,
    trade_date: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Attach 5-tier capital flow breakdown onto candidate/holding dicts via strict indexed batch queries (<200ms).

    Query strategy (zero full-table scan, zero N+1):
      1. Batch lookup on ``sm_stock_capital_flow_daily`` over a 14-day window using ``idx_scfd_code_date(stock_code, trade_date)``.
      2. During intraday (09:15-15:05) OR for codes missing a complete 5-tier daily row on ``target_date``,
         run a single batched ``UNION ALL`` of per-code ``LIMIT 1`` backward index seeks on
         ``sm_stock_capital_flow_min`` (``idx_scfm_code_time(stock_code, trade_time)``) — 1 row read per stock.
    """
    t0 = _time.perf_counter()
    target_items = [it for it in items if isinstance(it, dict) and str(it.get("stock_code") or "").strip()]
    codes = sorted({
        str(it.get("stock_code") or "").strip().split(".")[0].zfill(6)
        for it in target_items
        if len(str(it.get("stock_code") or "").strip().split(".")[0]) == 6
        and str(it.get("stock_code") or "").strip().split(".")[0].isdigit()
    })
    if not codes:
        return {"matched": 0, "source_counts": {}, "elapsed_ms": 0.0}

    current = now or _now_shanghai()
    if current.tzinfo is not None:
        current = current.astimezone(SHANGHAI).replace(tzinfo=None)
    today_str = current.date().isoformat()
    req_td = str(trade_date or "").strip()[:10]
    end_td = req_td if req_td else today_str
    try:
        start_td = (date.fromisoformat(end_td) - timedelta(days=14)).isoformat()
    except ValueError:
        end_td = today_str
        start_td = (current.date() - timedelta(days=14)).isoformat()
    is_intraday = (
        datetime_time(9, 15) <= current.time() < datetime_time(15, 5)
        and (not req_td or req_td <= today_str)
    )

    flow_engine = engine
    is_mysql = getattr(getattr(engine, "dialect", None), "name", "") == "mysql"
    if is_mysql:
        try:
            from server.common.config import get_settings
            from server.common.minute_data import get_minute_engine
            if (get_settings().minute_mysql_url or "").strip():
                flow_engine = get_minute_engine()
        except Exception:
            flow_engine = engine
    is_flow_mysql = getattr(getattr(flow_engine, "dialect", None), "name", "") == "mysql"

    daily_map: dict[str, dict[str, Any]] = {}
    min_map: dict[str, dict[str, Any]] = {}
    ph = ",".join(f":cf{i}" for i in range(len(codes)))
    c_params: dict[str, Any] = {f"cf{i}": c for i, c in enumerate(codes)}

    try:
        with flow_engine.connect() as conn:
            # Step 1: Indexed batch read on sm_stock_capital_flow_daily (idx_scfd_code_date)
            hint_d = "/*+ MAX_EXECUTION_TIME(1500) */ " if is_flow_mysql else ""
            try:
                d_rows = conn.execute(
                    text(
                        f"SELECT {hint_d}stock_code, trade_date, main_net_inflow, max_net_inflow, "
                        f"lg_net_inflow, mid_net_inflow, sm_net_inflow "
                        f"FROM sm_stock_capital_flow_daily "
                        f"WHERE stock_code IN ({ph}) AND trade_date BETWEEN :d0 AND :d1 "
                        f"ORDER BY stock_code, trade_date DESC"
                    ),
                    {**c_params, "d0": start_td, "d1": end_td},
                ).fetchall()
                for sc, td_v, main_v, max_v, lg_v, mid_v, sm_v in d_rows:
                    cs = str(sc or "").strip().zfill(6)
                    if cs in daily_map or main_v is None:
                        continue
                    td_s = str(td_v or "")[:10]
                    daily_map[cs] = {
                        "trade_date": td_s,
                        "main_net": main_v,
                        "super_large_net": max_v,
                        "large_net": lg_v,
                        "medium_net": mid_v,
                        "small_net": sm_v,
                        "flow_time": f"{td_s} 收盘" if td_s else "收盘",
                        "flow_source": "sm_stock_capital_flow_daily",
                    }
            except Exception:
                # Minimal SQLite test schemas may only define (stock_code, trade_date, main_net_inflow)
                try:
                    d_rows_min = conn.execute(
                        text(
                            f"SELECT stock_code, trade_date, main_net_inflow "
                            f"FROM sm_stock_capital_flow_daily "
                            f"WHERE stock_code IN ({ph}) AND trade_date BETWEEN :d0 AND :d1 "
                            f"ORDER BY stock_code, trade_date DESC"
                        ),
                        {**c_params, "d0": start_td, "d1": end_td},
                    ).fetchall()
                    for sc, td_v, main_v in d_rows_min:
                        cs = str(sc or "").strip().zfill(6)
                        if cs in daily_map or main_v is None:
                            continue
                        td_s = str(td_v or "")[:10]
                        daily_map[cs] = {
                            "trade_date": td_s,
                            "main_net": main_v,
                            "super_large_net": None,
                            "large_net": None,
                            "medium_net": None,
                            "small_net": None,
                            "flow_time": f"{td_s} 收盘" if td_s else "收盘",
                            "flow_source": "sm_stock_capital_flow_daily",
                        }
                except Exception:
                    pass

            # Step 2: Indexed single-query UNION ALL LIMIT-1 seek on sm_stock_capital_flow_min
            # Only triggered intraday OR for codes missing complete 5-tier daily rows for end_td.
            if is_intraday:
                min_codes = list(codes)
                min_date = today_str
            else:
                min_codes = [
                    c for c in codes
                    if c not in daily_map
                    or daily_map[c]["trade_date"] < end_td
                    or daily_map[c]["super_large_net"] is None
                ]
                min_date = end_td

            if min_codes:
                t_start = f"{min_date} 09:15:00"
                t_end = f"{min_date} 15:15:00"
                idx_hint = " FORCE INDEX (idx_scfm_code_time)" if is_flow_mysql else ""
                hint_m = "/*+ MAX_EXECUTION_TIME(1500) */ " if is_flow_mysql else ""
                # Batch in chunks of 25 codes per UNION ALL so SQL stays tiny & fast (<30ms)
                for chunk_start in range(0, len(min_codes), 25):
                    chunk = min_codes[chunk_start:chunk_start + 25]
                    branches = []
                    m_params: dict[str, Any] = {"t0": t_start, "t1": t_end}
                    for i, code in enumerate(chunk):
                        m_params[f"mc{i}"] = code
                        branches.append(
                            f"SELECT * FROM ("
                            f"SELECT stock_code, trade_time, main_net_inflow, max_net_inflow, "
                            f"lg_net_inflow, mid_net_inflow, sm_net_inflow "
                            f"FROM sm_stock_capital_flow_min{idx_hint} "
                            f"WHERE stock_code = :mc{i} AND trade_time >= :t0 AND trade_time <= :t1 "
                            f"ORDER BY trade_time DESC LIMIT 1"
                            f") AS _m{i}"
                        )
                    sql_min = f"SELECT {hint_m}* FROM (" + " UNION ALL ".join(branches) + ") AS _cf_batch"
                    try:
                        m_rows = conn.execute(text(sql_min), m_params).fetchall()
                        for sc, tt_v, main_v, max_v, lg_v, mid_v, sm_v in m_rows:
                            cs = str(sc or "").strip().zfill(6)
                            if main_v is None:
                                continue
                            tt_s = str(tt_v or "").strip()[:16]
                            min_map[cs] = {
                                "trade_date": tt_s[:10],
                                "main_net": main_v,
                                "super_large_net": max_v,
                                "large_net": lg_v,
                                "medium_net": mid_v,
                                "small_net": sm_v,
                                "flow_time": tt_s,
                                "flow_source": "sm_stock_capital_flow_min",
                            }
                    except Exception:
                        break
    except Exception:
        pass

    matched = 0
    source_counts: dict[str, int] = {}
    for it in target_items:
        cs = str(it.get("stock_code") or "").strip().split(".")[0].zfill(6)
        m_row = min_map.get(cs)
        d_row = daily_map.get(cs)
        chosen: dict[str, Any] | None = None
        if m_row and (
            is_intraday
            or not d_row
            or m_row["trade_date"] > d_row["trade_date"]
            or (m_row["trade_date"] == d_row["trade_date"] and d_row["super_large_net"] is None and m_row["super_large_net"] is not None)
        ):
            chosen = m_row
        elif d_row:
            chosen = d_row
        elif m_row:
            chosen = m_row

        if chosen:
            bd = build_capital_flow_breakdown(
                main_net=chosen["main_net"],
                super_large_net=chosen["super_large_net"],
                large_net=chosen["large_net"],
                medium_net=chosen["medium_net"],
                small_net=chosen["small_net"],
                flow_time=chosen["flow_time"],
                flow_source=chosen["flow_source"],
            )
            matched += 1
            src = bd["flow_source"]
            source_counts[src] = source_counts.get(src, 0) + 1
        else:
            bd = build_capital_flow_breakdown(flow_source="unavailable")
        it["capital_flow_breakdown"] = bd

    return {
        "matched": matched,
        "source_counts": source_counts,
        "elapsed_ms": round((_time.perf_counter() - t0) * 1000.0, 1),
    }


def _is_st_or_delist(short_name: Any) -> bool:
    name = str(short_name or "").upper()
    return ("ST" in name) or ("退" in name)


def resolve_next_trade_date(engine: Engine, close_date: str) -> str:
    """Resolve the next trading day applicable for decisions derived from ``close_date``."""
    cd = str(close_date or "").strip()[:10]
    if not cd:
        return ""
    try:
        with engine.connect() as conn:
            nxt = conn.execute(
                text(
                    "SELECT MIN(trade_date) FROM si_trade_calendar "
                    "WHERE trade_status = 1 AND trade_date > :d"
                ),
                {"d": cd},
            ).scalar()
            if nxt:
                return str(nxt)[:10]
    except Exception:
        pass
    try:
        d = date.fromisoformat(cd) + timedelta(days=1)
        while d.weekday() >= 5:
            d += timedelta(days=1)
        return d.isoformat()
    except ValueError:
        return ""


def _fmt_mmdd_hm(ts_value: Any, fallback_date: Any, fallback_hm: str) -> str:
    s = str(ts_value or "").strip()
    if len(s) >= 16 and s[4] == "-" and s[7] == "-" and s[13] == ":":
        return f"{s[5:10]} {s[11:16]}"
    d_s = str(fallback_date or "").strip()[:10]
    if len(d_s) == 10 and d_s[4] == "-":
        return f"{d_s[5:10]} {fallback_hm}"
    return fallback_hm


def build_candidate_window_labels(
    *,
    edition: Any = "post_close",
    stage: Any = "PRE_AUCTION_WATCH",
    lane: Any = "swing",
    observed_at: Any = None,
    data_cutoff_at: Any = None,
    close_trade_date: Any = None,
    applicable_trade_date: Any = None,
    premarket_adjustment: Any = None,
    auction_confirmed_at: Any = None,
    now: datetime | None = None,
) -> dict[str, str]:
    """Build explicit per-candidate selection-time and watch-window labels."""
    ed = str(edition or "post_close").strip().lower()
    st = str(stage or "").strip().upper()
    pm_adj = str(premarket_adjustment or "").strip().upper()
    close_td = str(close_trade_date or "").strip()[:10]
    app_td = str(applicable_trade_date or "").strip()[:10]

    if st == "AUCTION_CONFIRMED" or ed == "auction":
        ts_lbl = _fmt_mmdd_hm(auction_confirmed_at or observed_at, app_td or close_td, "09:26")
        selected_window_label = f"{ts_lbl} 竞价确认"
    elif ed == "premarket" or pm_adj in {"ADDED_CATALYST", "ADDED_RESONANCE"}:
        ts_lbl = _fmt_mmdd_hm(data_cutoff_at or observed_at, app_td or close_td, "08:30")
        selected_window_label = f"{ts_lbl} {'盘前增补' if pm_adj in {'ADDED_CATALYST', 'ADDED_RESONANCE'} else '盘前刷新'}"
    else:
        ts_lbl = _fmt_mmdd_hm(observed_at or data_cutoff_at, close_td, "15:00")
        selected_window_label = f"{ts_lbl} 盘后选出"

    cur = now or _now_shanghai()
    if cur.tzinfo is not None:
        cur = cur.astimezone(SHANGHAI).replace(tzinfo=None)
    today_str = cur.date().isoformat()
    app_mmdd = app_td[5:10] if len(app_td) == 10 else ""
    lane_s = str(lane or "swing").strip().lower()
    is_fast_lane = lane_s in {"short_term", "mainline"}

    if not app_td:
        watch_status = "UPCOMING"
        watch_window_label = "下个交易日 09:26 竞价观察"
    elif today_str < app_td:
        watch_status = "UPCOMING"
        try:
            day_prefix = "明早 " if date.fromisoformat(app_td) == cur.date() + timedelta(days=1) else "下个交易日 "
        except ValueError:
            day_prefix = "明早 "
        if is_fast_lane:
            watch_window_label = f"{day_prefix}{app_mmdd} 09:26 竞价观察（09:30–10:00 承接）"
        else:
            watch_window_label = f"{day_prefix}{app_mmdd} 09:26 竞价 → 盘中回踩低吸观察"
    elif today_str == app_td and cur.time() < datetime_time(15, 0):
        watch_status = "ACTIVE_TODAY"
        watch_window_label = f"今日 {app_mmdd} 盘中观察（09:26 竞价/分时承接）"
    else:
        watch_status = "EXPIRED_REVIEW"
        watch_window_label = "已过观察期 · 仅复盘对照"

    return {
        "selected_window_label": selected_window_label,
        "watch_window_label": watch_window_label,
        "watch_status": watch_status,
    }


def enrich_candidates_live_news_and_badges(
    engine: Engine,
    items: Sequence[dict[str, Any]],
    *,
    trade_date: str = "",
) -> None:
    """Attach live 24h RISK/CATALYST news alerts and new-pick badges onto candidate dicts in-place."""
    valid_items = [it for it in items if isinstance(it, dict) and str(it.get("stock_code") or "").strip()]
    if not valid_items:
        return
    news_by_code: dict[str, list[dict[str, Any]]] = {}
    try:
        from server.common.holding_t0_alert import load_holding_live_news

        holders = [
            {
                "stock_code": str(it.get("stock_code") or "").strip().zfill(6),
                "short_name": str(it.get("short_name") or it.get("stock_name") or "").strip(),
            }
            for it in valid_items
        ]
        news_by_code = load_holding_live_news(
            engine,
            holders,
            trade_date=str(trade_date or _now_shanghai().date().isoformat())[:10],
        )
    except Exception:
        news_by_code = {}

    for it in valid_items:
        code = str(it.get("stock_code") or "").strip().zfill(6)
        pm_adj = str(it.get("premarket_adjustment") or "").strip().upper()
        if pm_adj in {"ADDED_CATALYST", "ADDED_RESONANCE"}:
            it["is_intraday_new"] = True
            it["new_badge_label"] = "🆕 盘前新增"
        elif pm_adj == "ADDED_INTRADAY" or bool(it.get("is_intraday_new")):
            it["is_intraday_new"] = True
            it["new_badge_label"] = str(it.get("new_badge_label") or "🆕 盘中新增")
        else:
            it["is_intraday_new"] = False
            it["new_badge_label"] = ""

        raw_hits = news_by_code.get(code) or []
        act_hits = [
            {
                "direction": str(h.get("direction") or ""),
                "title": str(h.get("title") or "")[:90],
                "publish_time": str(h.get("publish_time") or ""),
                "source": str(h.get("source") or ""),
                "labels": list(h.get("labels") or [])[:3],
            }
            for h in raw_hits
            if str(h.get("direction") or "") in {"RISK", "CATALYST"}
        ]
        # Prioritize RISK (black swan) ahead of CATALYST so risk warnings are never masked
        act_hits.sort(key=lambda x: 0 if x["direction"] == "RISK" else 1)
        it["live_news_alerts"] = act_hits[:3]
        if act_hits:
            top = act_hits[0]
            it["news_alert_direction"] = top["direction"]
            short_t = top["title"][:28] + ("…" if len(top["title"]) > 28 else "")
            if top["direction"] == "RISK":
                it["news_alert_badge"] = f"⚠️ 突发利空黑天鹅：{short_t}"
            else:
                it["news_alert_badge"] = f"🔥 突发利好：{short_t}"
        else:
            it["news_alert_direction"] = ""
            it["news_alert_badge"] = ""

MAINLINE_STAGE_LABELS: dict[str, str] = {
    "START": "启动",
    "FERMENT": "发酵",
    "CLIMAX": "高潮",
    "EBB": "退潮",
}

STATE_SEVERITY = {
    "trend_bullish": 0,
    "high_range": 1,
    "risk_declining": 2,
    "extreme_event": 3,
    "unknown": 4,
}


CHINEXT_20CM_EFFECTIVE_DATE = date(2020, 8, 24)


def price_limit_threshold_pct(
    stock_code: Any,
    short_name: Any = "",
    trade_date: Any = None,
) -> float:
    """Versioned A-share board/security-type/date limit threshold (%)."""
    code = str(stock_code or "").strip().split(".")[0].zfill(6)
    name = str(short_name or "").upper()
    if "ST" in name or "退" in name:
        return 4.8
    if code.startswith(("8", "4", "92")):
        return 29.5
    if code.startswith(("688", "689")):
        return 19.5
    if code.startswith(("300", "301")):
        if trade_date:
            try:
                td = trade_date if isinstance(trade_date, date) else date.fromisoformat(str(trade_date)[:10])
                if td < CHINEXT_20CM_EFFECTIVE_DATE:
                    return 9.7
            except ValueError:
                pass
        return 19.5
    return 9.7


def compute_market_mood_score(
    source: Any,
    *,
    trade_date: Any = None,
) -> float:
    """Single authoritative 0-100 market mood score (replaces sync_analysis_fast.compute_market_mood)."""
    if isinstance(source, Mapping):
        up_pct = _num(source.get("up_coverage_pct"))
        if up_pct is None:
            return 50.0
        total = max(1, int(source.get("total_count") or 1))
        zt = int(source.get("limit_up_count") or 0)
        dt = int(source.get("limit_down_count") or 0)
        avg_chg = _num(source.get("avg_change_pct"), _num(source.get("return_median_pct"), 0.0)) or 0.0
        score = 50.0 + (up_pct / 100.0 - 0.5) * 70.0 + avg_chg * 4.0 + ((zt - dt) / total) * 120.0
        return round(max(0.0, min(100.0, score)), 1)

    # pandas DataFrame or sequence of kline records
    try:
        import pandas as pd
        if isinstance(source, pd.DataFrame):
            if source.empty or "change_pct" not in source.columns:
                return 50.0
            chg = pd.to_numeric(source["change_pct"], errors="coerce")
            valid = chg.notna()
            n_tot = int(valid.sum())
            if n_tot <= 0:
                return 50.0
            sub = source.loc[valid]
            chg_v = chg.loc[valid]
            codes = sub["stock_code"].astype(str) if "stock_code" in sub.columns else pd.Series("", index=sub.index)
            names = sub["short_name"].fillna("").astype(str) if "short_name" in sub.columns else pd.Series("", index=sub.index)
            lims = pd.Series(
                [price_limit_threshold_pct(c, n, trade_date=trade_date) for c, n in zip(codes, names)],
                index=sub.index,
                dtype=float,
            )
            adv_ratio = float((chg_v > 0).mean())
            zt_ratio = float((chg_v >= lims).mean())
            dt_ratio = float((chg_v <= -lims).mean())
            avg_chg = float(chg_v.mean())
            score = 50.0 + (adv_ratio - 0.5) * 70.0 + avg_chg * 4.0 + (zt_ratio - dt_ratio) * 120.0
            return round(max(0.0, min(100.0, score)), 1)
    except Exception:
        pass
    return 50.0


def derive_unified_market_decision(
    metrics: Mapping[str, Any],
    *,
    sentiment: Mapping[str, Any] | None = None,
    mainlines: Sequence[Mapping[str, Any]] = (),
    previous_truth: Mapping[str, Any] | None = None,
    recent_metrics: Sequence[Mapping[str, Any]] = (),
    external_gate: Mapping[str, Any] | None = None,
    auction_snapshot: Mapping[str, Any] | None = None,
    intraday_snapshot: Mapping[str, Any] | None = None,
    style_switch_facts: Mapping[str, Any] | None = None,
    market_trend_20d: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Single authoritative truth table: Cycle -> Traffic Light -> Cap -> Allowed/Frozen Lanes -> Action Policy.

    Eliminates all contradictions between ``no_trade_gate``, ``action_policy``, and ``active_styles``:
      1. Extreme crash / overseas black swan / intraday avalanche -> RED (0% cap, all lanes frozen)
      2. EBB -> YELLOW (<=15% total / <=5% single, swing only)
      3. ICE -> YELLOW (<=20% total / <=5% single, swing icepoint low-buy only)
      4. START -> GREEN (30% flat-vol day1 / 40% vol-confirmed, short_term + mainline + swing)
      5. FERMENT -> GREEN (50%-70% total, all 4 lanes open)
      6. CLIMAX -> YELLOW (<=30% total, swing + mainline core divergence only; short_term/main_wave frozen)
    """
    sent = dict(sentiment) if sentiment else classify_sentiment_cycle(
        metrics, previous_truth=previous_truth, mainline_count=len(mainlines),
    )
    cycle = str(sent.get("cycle") or "EBB").upper()
    facts = dict(style_switch_facts or {})
    rotation_chaos = bool(facts.get("rotation_chaos"))
    up_pct = _num(metrics.get("up_coverage_pct"), 50.0) or 0.0
    med_pct = _num(metrics.get("return_median_pct"), 0.0) or 0.0
    zt_cnt = int(metrics.get("limit_up_count") or 0)
    dt_cnt = int(metrics.get("limit_down_count") or 0)
    non_st_dt = (
        int(metrics["non_st_limit_down_count"])
        if metrics.get("non_st_limit_down_count") is not None
        else dt_cnt
    )
    amt_yi = _num(metrics.get("total_amount_yi"), 0.0) or 0.0
    amt_chg = _num(metrics.get("amount_change_pct"), 0.0) or 0.0
    mood_score = compute_market_mood_score(metrics)

    hist = [dict(m) for m in recent_metrics if isinstance(m, Mapping)]
    if not hist and previous_truth and isinstance(previous_truth.get("metrics"), Mapping):
        hist = [dict(previous_truth["metrics"])]

    prev_m = hist[-1] if hist else {}
    prev_dt = (
        int(prev_m["non_st_limit_down_count"])
        if prev_m.get("non_st_limit_down_count") is not None
        else int(prev_m.get("limit_down_count") or 0)
    )
    prev_zt = int(prev_m.get("limit_up_count") or 0)
    prev_up = _num(prev_m.get("up_coverage_pct"))
    prev_med = _num(prev_m.get("return_median_pct"))
    amt_list = [
        float(_num(m.get("total_amount_yi"), 0.0) or 0.0)
        for m in hist[-20:]
        if (_num(m.get("total_amount_yi"), 0.0) or 0.0) > 0
    ]
    amt_avg = (sum(amt_list) / len(amt_list)) if len(amt_list) >= 5 else amt_yi
    amt_ratio = (amt_yi / amt_avg) if amt_avg > 0 else 1.0

    # 1. RED halt checks: multi-day extreme crash, single-day extreme crash, overseas black swan, intraday avalanche
    red_reasons: list[str] = []
    extreme_multi = bool(
        hist and (
            (non_st_dt >= 60 and prev_dt >= 40)
            or (non_st_dt >= 40 and prev_dt >= 40 and amt_ratio < 0.85)
            or (med_pct <= -3.0 and prev_med is not None and prev_med <= -2.5)
        )
    )
    if extreme_multi:
        red_reasons.append(f"连续极端崩盘（非ST跌停{prev_dt}→{non_st_dt}家、中位{med_pct:+.2f}%）")
    elif med_pct <= -3.5 or (med_pct <= -3.0 and non_st_dt >= 40) or (up_pct <= 12.0 and med_pct <= -3.0):
        red_reasons.append(f"单日极端崩盘（中位 {med_pct:+.2f}%、红盘 {up_pct:.1f}%、非ST跌停 {non_st_dt} 家）")

    if external_gate:
        worst_ext = _num(external_gate.get("worst_change_pct"))
        if worst_ext is not None and worst_ext <= -2.5:
            red_reasons.append(f"外盘黑天鹅冲击（{external_gate.get('worst_name') or 'A50/纳指'} {worst_ext:+.2f}%）")
        if bool(external_gate.get("major_bearish_event")):
            red_reasons.append("触发重大外盘/宏观黑天鹅利空门禁")

    if intraday_snapshot:
        drop_from_open = _num(intraday_snapshot.get("up_pct_drop_from_open"), 0.0) or 0.0
        down_cnt = int(intraday_snapshot.get("down_count") or 0)
        if drop_from_open > 25.0 and down_cnt > 4000:
            red_reasons.append(f"盘中情绪雪崩（红盘率回落 {drop_from_open:.1f}pct、下跌 {down_cnt} 家）")

    extreme_stop = bool(red_reasons)

    # Icepoint first-day repair signal (only applies when cycle has stepped out of crash/ice into START)
    recent_3 = hist[-3:]
    prior_ice = bool(
        recent_3 and (
            min((_num(m.get("up_coverage_pct"), 50.0) or 50.0) for m in recent_3) <= 28.0
            or max(
                int(m["non_st_limit_down_count"]) if m.get("non_st_limit_down_count") is not None else int(m.get("limit_down_count") or 0)
                for m in recent_3
            ) >= 30
        )
    )
    icepoint_repair = bool(
        not extreme_stop
        and prior_ice
        and prev_up is not None
        and (up_pct >= prev_up + 10.0 or up_pct >= 45.0)
        and zt_cnt >= prev_zt
        and non_st_dt <= prev_dt
    )

    active_mls = [m for m in mainlines if str(m.get("stage") or "") in {"START", "FERMENT"}]
    has_active_ml = bool(active_mls) and not rotation_chaos
    ml_names = "、".join(str(m.get("name") or "") for m in active_mls[:3])
    flat_vol_day1 = bool(sent.get("flat_vol_rebound_day1"))

    reasons: list[str] = list(sent.get("reasons") or [])
    style_reasons: dict[str, str] = {}

    if extreme_stop:
        light = "RED"
        no_trade = True
        action_level = "WATCH_ONLY"
        action_label = "停手空仓"
        pos_cap, single_cap = 0, 0
        elastic_ratio, steady_ratio = 0, 0
        is_defensive = True
        allowed_lanes: list[str] = []
        headline = f"【停手空仓】{'；'.join(red_reasons[:2])}｜全部新开仓已冻结（总仓 0%）"
        gate_reasons = list(red_reasons)
        reasons.extend(red_reasons)
        for lk in ALL_LANES:
            style_reasons[lk] = "冻结（RED 停手空仓：全部新开仓禁止）"
    elif cycle == "EBB":
        light = "YELLOW"
        no_trade = False
        action_level = "LIGHT_TRIAL"
        action_label = "退潮防守（⚡弹性30% + 🛡️稳健70% 轻仓试错）"
        pos_cap, single_cap = 15, 5
        elastic_ratio, steady_ratio = 30, 70
        is_defensive = True
        allowed_lanes = ["swing", "short_term"]
        auc_note = ""
        if auction_snapshot is not None:
            auc_up = _num(auction_snapshot.get("auction_up_pct"))
            auc_dt = int(auction_snapshot.get("auction_limit_down_count") or 0)
            if (auc_up is not None and auc_up < 35.0) or auc_dt >= 15:
                auc_note = f"（竞价红盘 {auc_up if auc_up is not None else '-'}%、跌停开盘 {auc_dt} 家）"
        headline = f"【退潮防守】⚡弹性30% + 🛡️稳健70% 轻仓配比试错（逆势抗跌低吸为主 + 中盘首板弹性试错）{auc_note}｜总仓上限 ≤15%（单票 ≤5%）"
        gate_reasons = [f"情绪处于退潮防守期（EBB）：开放逆势抗跌低吸 + 轻仓中盘首板弹性试错（配比 30/70）{auc_note}"]
        reasons.append("退潮防守：⚡弹性30%+🛡️稳健70%轻仓试错，总仓≤15%、单票≤5%、严格止损，主升/主线冻结")
        style_reasons = {
            "swing": "退潮防守主仓（🛡️稳健70%）：逆势抗跌+资金承接低吸（总仓≤15%/单票≤5%）",
            "short_term": "退潮轻仓试错（⚡弹性30%）：仅限非一字中盘首板/高辨识度先锋，严守止损",
            "main_wave": "冻结（EBB 退潮防守期暂停主升追涨）",
            "mainline": "冻结（EBB 退潮防守期暂停主线接力）",
        }
    elif cycle == "ICE":
        light = "YELLOW"
        no_trade = False
        action_level = "LIGHT_TRIAL"
        action_label = "冰点试错（⚡弹性40% + 🛡️稳健60%）"
        pos_cap, single_cap = 20, 5
        elastic_ratio, steady_ratio = 40, 60
        is_defensive = True
        allowed_lanes = ["swing", "short_term"]
        headline = "【冰点试错】⚡弹性40% + 🛡️稳健60%：冰点首启低吸与中盘首板弹性试错并存，严控止损｜总仓上限 ≤20%（单票 ≤5%）"
        gate_reasons = ["极端冰点期（ICE）：开放冰点首启低吸 + 中盘首板弹性试错（配比 40/60），总仓≤20%"]
        reasons.append("冰点试错：⚡弹性40%+🛡️稳健60%并存试错，总仓≤20%、单票≤5%，严守止损")
        style_reasons = {
            "swing": "冰点期稳健仓（🛡️稳健60%）：冰点首启缩量低吸（总仓≤20%/单票≤5%）",
            "short_term": "冰点期弹性仓（⚡弹性40%）：冰点破局中盘首板试错，次日不板即兑现",
            "main_wave": "冻结（ICE 极端冰点期暂停主升追涨）",
            "mainline": "冻结（ICE 极端冰点期等待主线承接确认）",
        }
    elif cycle == "CLIMAX":
        light = "YELLOW"
        no_trade = False
        action_level = "TRIAL"
        action_label = "高潮防分化（⚡弹性35% + 🛡️稳健65%）"
        pos_cap, single_cap = 30, 10
        elastic_ratio, steady_ratio = 35, 65
        is_defensive = False
        allowed_lanes = ["swing", "short_term", "mainline"] if has_active_ml else ["swing", "short_term"]
        headline = "【高潮防分化】⚡弹性35% + 🛡️稳健65%：核心分歧低吸 + 精选弹性试错，禁追后排跟风｜总仓上限 ≤30%（单票 ≤10%）"
        gate_reasons = ["高潮分化期（CLIMAX）：禁追后排跟风，核心分歧低吸与精选弹性试错并存（配比 35/65）"]
        reasons.append("高潮防分化：⚡弹性35%+🛡️稳健65%配比控仓，总仓≤30%，主升浪追高冻结")
        style_reasons = {
            "swing": "高潮分化稳健仓（🛡️稳健65%）：缩量回踩与核心分歧低吸",
            "short_term": "高潮分化弹性仓（⚡弹性35%）：精选非一字中盘首板/分歧转一致，禁追后排",
            "mainline": f"高潮分化期开放核心主线分歧低吸（{ml_names}）" if has_active_ml else "冻结（当前无持续活跃主线）",
            "main_wave": "冻结（CLIMAX 高潮防分化，禁高位追涨）",
        }
    elif cycle == "FERMENT":
        light = "GREEN"
        no_trade = False
        action_level = "EXECUTABLE"
        action_label = "主升进攻（⚡弹性60% + 🛡️稳健40%）"
        pos_cap = 70 if (amt_chg >= 5.0 and len(active_mls) >= 2) else 60
        single_cap = 15
        elastic_ratio, steady_ratio = 60, 40
        is_defensive = False
        allowed_lanes = list(ALL_LANES)
        ml_desc = f"主线 {len(active_mls)} 条清晰（{ml_names}）" if active_mls else "赚钱效应延续"
        headline = f"【主升进攻】{sent.get('label', '发酵主升期')} · {ml_desc} · ⚡弹性60%+🛡️稳健40%四赛道全开｜总仓上限 ≤{pos_cap}%"
        gate_reasons = [f"主升发酵期（FERMENT）：{ml_desc}，⚡弹性60%+🛡️稳健40%全四赛道开放"]
        style_reasons = {
            "short_term": "主升发酵弹性主攻（⚡弹性60%）：情绪龙头与中盘首板接力",
            "swing": "主升发酵稳健配比（🛡️稳健40%）：趋势回踩低吸",
            "main_wave": "主升发酵稳健趋势（🛡️稳健40%）：多头主升趋势",
            "mainline": f"主升发酵期开放：Top-3 主线核心（{ml_names}）" if ml_names else "主升发酵期开放：主线核心跟踪",
        }
    else:  # START
        allowed_lanes = ["short_term", "mainline", "swing"] if has_active_ml else ["short_term", "swing"]
        if has_active_ml:
            elastic_ratio, steady_ratio = 55, 45
            mix_tag = "⚡弹性55%+🛡️稳健45%"
        else:
            # 0-mainline fan-rotation brake: prevent chasing short-term relays without mainline resonance
            elastic_ratio, steady_ratio = 25, 75
            mix_tag = "电风扇无主线·短线限速（⚡弹性25%+🛡️稳健75%）"
        if flat_vol_day1:
            light = "GREEN" if has_active_ml else "YELLOW"
            no_trade = False
            action_level = "TRIAL_REPAIR"
            action_label = f"启动修复（平量普反首日·{mix_tag}）"
            pos_cap, single_cap = (30, 10) if has_active_ml else (25, 8)
            is_defensive = not has_active_ml
            headline = f"【启动修复·平量首日】平量普反首日·待次日补量承接确认 · {mix_tag}｜总仓上限 ≤{pos_cap}%（单票 ≤{single_cap}%）"
            gate_reasons = [f"启动修复期（START）：平量普反首日·待次日补量承接确认，{mix_tag}，总仓收紧至≤{pos_cap}%"]
            if not any("平量普反首日" in r for r in reasons):
                reasons.append(f"平量普反首日·待次日补量承接确认（建议总仓收紧至≤{pos_cap}%）")
        elif icepoint_repair:
            light = "GREEN" if has_active_ml else "YELLOW"
            no_trade = False
            action_level = "TRIAL_REPAIR"
            action_label = f"冰点修复试错（{mix_tag}）"
            pos_cap, single_cap = (30, 10) if has_active_ml else (25, 8)
            is_defensive = not has_active_ml
            headline = f"【启动修复·冰点首启】冰点后首日修复试错 · {mix_tag}｜总仓上限 ≤{pos_cap}%（单票 ≤{single_cap}%）"
            gate_reasons = [f"冰点后首日修复（红盘{prev_up:.1f}%→{up_pct:.1f}%、涨停{prev_zt}→{zt_cnt}）"]
            reasons.append(f"冰点后首日修复（红盘{prev_up:.1f}%→{up_pct:.1f}%、涨停{prev_zt}→{zt_cnt}、非ST跌停{prev_dt}→{non_st_dt}），{'提高试错优先级' if has_active_ml else '但主线未确立，短线限速优先波段低吸'}")
        else:
            light = "GREEN" if has_active_ml else "YELLOW"
            no_trade = False
            action_level = "EXECUTABLE" if has_active_ml else "TRIAL_REPAIR"
            action_label = f"启动修复（{'放量确认' if has_active_ml else '无主线轮动'}·{mix_tag}）"
            pos_cap, single_cap = (40, 10) if has_active_ml else (25, 8)
            is_defensive = not has_active_ml
            ml_txt = f"主线 {len(active_mls)} 条" if active_mls else "0主线电风扇轮动"
            headline = f"【启动修复】{ml_txt} · {mix_tag}｜总仓上限 ≤{pos_cap}%"
            gate_reasons = [f"启动修复期（START）：{ml_txt}，{mix_tag}，总仓上限 ≤{pos_cap}%"]
        style_reasons = {
            "short_term": (
                "启动修复弹性仓（⚡弹性55%）：先锋情绪与中盘首板量价试错"
                if has_active_ml
                else "无主线短线限速（⚡弹性25%）：严控追高接力，仅极轻仓首启低吸"
            ),
            "mainline": f"启动修复期开放：Top-3 主线核心（{ml_names}）" if has_active_ml else "冻结（当前无确立 Top-3 主线）",
            "swing": f"启动修复稳健仓（🛡️稳健{steady_ratio}%）：回踩承接低吸主攻",
            "main_wave": "冻结（START 启动首阶段待主升发酵确认后再开放主升浪）",
        }

    # 20-day Equal-Weight Market Trend Master Gate (verified on 2025 IS + 2026 OOS)
    trend_gate_active = False
    trend_gate_note = ""
    mt20 = dict(market_trend_20d or {})
    if mt20.get("status") == "READY" and not extreme_stop:
        above_ma20 = bool(mt20.get("above_ma20"))
        bull_streak = int(mt20.get("bull_streak") or 0)
        dist_ma20 = _num(mt20.get("dist_ma20_pct"), 0.0) or 0.0
        if not above_ma20:
            trend_gate_active = True
            deep_bear = dist_ma20 <= -3.0 and cycle in {"EBB", "ICE"}
            bear_cap = 10 if deep_bear else 15
            pos_cap = min(pos_cap, bear_cap)
            single_cap = min(single_cap, 5) if pos_cap > 0 else 0
            if light == "GREEN":
                light = "YELLOW"
            is_defensive = True
            if pos_cap > 0:
                elastic_ratio = min(elastic_ratio, 20)
                steady_ratio = 100 - elastic_ratio
            allowed_lanes = [lk for lk in allowed_lanes if lk in {"swing", "short_term"}] or ["swing"]
            for lk in ("main_wave", "mainline"):
                style_reasons[lk] = f"冻结（大盘处于20日线下方 {dist_ma20:+.2f}%，暂停追涨/接力）"
            trend_gate_note = (
                f"大盘处于20日线下方（偏离 {dist_ma20:+.2f}%），触发熊市防守总闸：个股仓位压至 ≤{pos_cap}%，主仓建议切防御ETF/现金"
            )
            reasons.insert(0, trend_gate_note)
            gate_reasons.insert(0, trend_gate_note)
            headline = f"【20日线熊市防守】大盘偏离20日线 {dist_ma20:+.2f}% · 个股总仓压至 ≤{pos_cap}%（单票 ≤{single_cap}%）｜主仓建议关注全天候防御ETF/现金"
        elif bull_streak < 3:
            if pos_cap > 30:
                pos_cap = 30
                single_cap = min(single_cap, 10)
            trend_gate_note = f"大盘刚站上20日线第 {bull_streak}/3 天，待满3日趋势确认后再放开重仓（当前总仓 ≤{pos_cap}%）"
            reasons.append(trend_gate_note)
        else:
            trend_gate_note = f"大盘已连续 {bull_streak} 日站稳20日线上方（+{abs(dist_ma20):.2f}%），趋势门禁放行"
            reasons.append(trend_gate_note)

    style_mix_label = (
        "停手空仓 0%"
        if (elastic_ratio == 0 and steady_ratio == 0)
        else f"⚡ 弹性{elastic_ratio}% + 🛡️ 稳健{steady_ratio}%"
    )
    frozen_lanes = [lk for lk in ALL_LANES if lk not in allowed_lanes]
    active_styles = list(allowed_lanes)
    dormant_styles = list(frozen_lanes)

    no_trade_gate = {
        "light": light,
        "no_trade": no_trade,
        "headline": headline,
        "reasons": gate_reasons,
        "position_cap_pct": pos_cap,
        "single_stock_cap_pct": single_cap,
        "elastic_ratio_pct": elastic_ratio,
        "steady_ratio_pct": steady_ratio,
        "style_mix_label": style_mix_label,
        "allowed_lanes": list(allowed_lanes),
        "frozen_lanes": list(frozen_lanes),
    }
    action_policy = {
        "action_level": action_level,
        "action_label": action_label,
        "light": light,
        "no_trade": no_trade,
        "position_cap_pct": pos_cap,
        "single_stock_cap_pct": single_cap,
        "elastic_ratio_pct": elastic_ratio,
        "steady_ratio_pct": steady_ratio,
        "style_mix_label": style_mix_label,
        "cycle": cycle,
        "cycle_label": str(sent.get("label") or CYCLE_META.get(cycle, {}).get("label", cycle)),
        "market_mood_score": mood_score,
        "is_defensive": is_defensive,
        "bear_gate_active": trend_gate_active,
        "trend_gate_note": trend_gate_note,
        "icepoint_repair": icepoint_repair,
        "extreme_stop": extreme_stop,
        "flat_vol_rebound_day1": flat_vol_day1,
        "allowed_lanes": list(allowed_lanes),
        "frozen_lanes": list(frozen_lanes),
        "active_styles": active_styles,
        "dormant_styles": dormant_styles,
        "style_reasons": style_reasons,
        "reasons": reasons,
    }
    active_styles_info = {
        "active_styles": active_styles,
        "dormant_styles": dormant_styles,
        "frozen_lanes": list(frozen_lanes),
        "reasons": style_reasons,
    }
    return {
        "sentiment": sent,
        "no_trade_gate": no_trade_gate,
        "action_policy": action_policy,
        "active_styles": active_styles_info,
    }


def evaluate_recommend_action_policy(
    metrics: Mapping[str, Any],
    *,
    sentiment: Mapping[str, Any] | None = None,
    previous_truth: Mapping[str, Any] | None = None,
    recent_metrics: Sequence[Mapping[str, Any]] = (),
    external_gate: Mapping[str, Any] | None = None,
    mainlines: Sequence[Mapping[str, Any]] = (),
    auction_snapshot: Mapping[str, Any] | None = None,
    intraday_snapshot: Mapping[str, Any] | None = None,
    style_switch_facts: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Single-place market action level & position cap derived from the unified truth table."""
    return derive_unified_market_decision(
        metrics,
        sentiment=sentiment,
        mainlines=mainlines,
        previous_truth=previous_truth,
        recent_metrics=recent_metrics,
        external_gate=external_gate,
        auction_snapshot=auction_snapshot,
        intraday_snapshot=intraday_snapshot,
        style_switch_facts=style_switch_facts,
    )["action_policy"]


def evaluate_active_styles(
    metrics: Mapping[str, Any],
    *,
    recent_metrics: Sequence[Mapping[str, Any]] = (),
    mainlines: Sequence[Mapping[str, Any]] = (),
    action_policy: Mapping[str, Any] | None = None,
    style_switch_facts: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Return active/dormant styles strictly governed by the unified truth table and frozen_lanes."""
    if isinstance(action_policy, Mapping) and "frozen_lanes" in action_policy and "active_styles" in action_policy:
        frozen = set(str(s) for s in (action_policy.get("frozen_lanes") or []))
        active = [str(s) for s in (action_policy.get("active_styles") or []) if str(s) in ALL_LANES and str(s) not in frozen]
        if bool(action_policy.get("no_trade")) or str(action_policy.get("action_level") or "") == "WATCH_ONLY":
            active = []
        dormant = [s for s in ALL_LANES if s not in active]
        return {
            "active_styles": active,
            "dormant_styles": dormant,
            "frozen_lanes": sorted(frozen),
            "reasons": dict(action_policy.get("style_reasons") or {}),
        }
    sent = {"cycle": str((action_policy or {}).get("cycle") or "")} if (action_policy and action_policy.get("cycle")) else None
    if sent and (action_policy or {}).get("flat_vol_rebound_day1"):
        sent["flat_vol_rebound_day1"] = True
    return derive_unified_market_decision(
        metrics,
        sentiment=sent,
        mainlines=mainlines,
        recent_metrics=recent_metrics,
        style_switch_facts=style_switch_facts,
    )["active_styles"]


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def _num(value: Any, default: float | None = None) -> float | None:
    try:
        n = float(value)
    except (TypeError, ValueError):
        return default
    return n if math.isfinite(n) else default


def _round2(value: float | None) -> float | None:
    return None if value is None else round(float(value), 2)


def _kv_read(engine: Engine, key: str) -> dict[str, Any] | None:
    try:
        with engine.connect() as conn:
            raw = conn.execute(
                text(
                    "SELECT config_json FROM st_strategy_center_config "
                    "WHERE strategy_key = :k LIMIT 1"
                ),
                {"k": key},
            ).scalar()
        if not raw:
            return None
        parsed = json.loads(str(raw))
        return parsed if isinstance(parsed, dict) else None
    except Exception:
        return None


def _kv_write(engine: Engine, key: str, payload: Mapping[str, Any], *, updated_by: str = "market_truth") -> None:
    serialized = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), default=str)
    now_dt = _now_shanghai()
    with engine.begin() as conn:
        exists = conn.execute(
            text("SELECT 1 FROM st_strategy_center_config WHERE strategy_key = :k LIMIT 1"),
            {"k": key},
        ).scalar()
        if exists:
            conn.execute(
                text(
                    "UPDATE st_strategy_center_config "
                    "SET config_json = :p, version = version + 1, "
                    "updated_by = :u, updated_at = :t "
                    "WHERE strategy_key = :k"
                ),
                {"k": key, "p": serialized, "u": updated_by, "t": now_dt},
            )
        else:
            conn.execute(
                text(
                    "INSERT INTO st_strategy_center_config "
                    "(strategy_key, enabled, base_weight, config_json, version, updated_by, updated_at) "
                    "VALUES (:k, 0, 0.0000, :p, 1, :u, :t)"
                ),
                {"k": key, "p": serialized, "u": updated_by, "t": now_dt},
            )


def resolve_effective_position_caps(
    action_policy: Mapping[str, Any] | None = None,
    *,
    external_gate: Mapping[str, Any] | None = None,
    cool_off_guard: Mapping[str, Any] | None = None,
    has_candidates: bool | None = None,
) -> dict[str, Any]:
    """Single authoritative calculation of effective total & single-stock position caps.

    Takes the strictest constraint across ``action_policy``, ``external_gate``,
    ``cool_off_guard``, and empty-pool state so recommended-stocks, market-truth,
    solo-cockpit, daily_playbook scenarios, cash_strategy, execution_plan, and
    WeCom never emit conflicting numbers.
    """
    pol = dict(action_policy or {})
    act_lvl = str(pol.get("action_level") or "LIGHT_TRIAL")
    raw_pos = pol.get("raw_position_cap_pct")
    if raw_pos is None:
        raw_pos = pol.get("position_cap_pct")
    base_pos = 0 if act_lvl == "WATCH_ONLY" else (int(raw_pos) if raw_pos is not None else 15)
    raw_single = pol.get("raw_single_stock_cap_pct")
    if raw_single is None:
        raw_single = pol.get("single_stock_cap_pct")
    base_single = 0 if act_lvl == "WATCH_ONLY" else (int(raw_single) if raw_single is not None else 5)
    base_pos = max(0, min(100, base_pos))
    base_single = max(0, min(base_pos, base_single)) if base_pos > 0 else 0

    act_label = str(pol.get("action_label") or ("连续极端弱市只观察" if act_lvl == "WATCH_ONLY" else "情绪周期策略"))
    act_reasons = [str(r) for r in (pol.get("reasons") or []) if r]
    # Tuple: (cap_pct, single_cap_pct, tie_priority_lower_wins, source_key, label, reason)
    constraints: list[tuple[int, int, int, str, str, str]] = [
        (
            base_pos,
            base_single,
            3,
            "action_policy",
            act_label,
            "；".join(act_reasons[:2]) if act_reasons else f"按市场情绪周期策略（总仓 ≤{base_pos}%）",
        )
    ]

    if isinstance(external_gate, Mapping) and external_gate:
        worst_ext = _num(external_gate.get("worst_change_pct"))
        major_bear = bool(external_gate.get("major_bearish_event"))
        anti_nuc = bool(external_gate.get("anti_nuclear"))
        ext_cap_raw = external_gate.get("cap_pct")
        if ext_cap_raw is None and (anti_nuc or major_bear or (worst_ext is not None and worst_ext <= -2.5)):
            ext_cap_raw = 15
        if ext_cap_raw is not None:
            ext_pos = max(0, min(100, int(ext_cap_raw)))
            ext_single = 0 if ext_pos == 0 else min(base_single if base_single > 0 else 5, max(1, min(5, ext_pos // 2)))
            ext_why = (
                str(external_gate.get("advice") or "")
                or f"外盘冲击（{external_gate.get('worst_name') or '外盘'} {worst_ext}%）"
            )
            constraints.append((ext_pos, ext_single, 2, "external_gate", "外盘门禁", ext_why))

    if isinstance(cool_off_guard, Mapping) and bool(cool_off_guard.get("triggered")) and cool_off_guard.get("cap_pct") is not None:
        c_pos = max(0, min(100, int(cool_off_guard["cap_pct"])))
        c_single = 0 if c_pos == 0 else min(base_single if base_single > 0 else 5, max(1, c_pos // 2))
        c_why = str(cool_off_guard.get("reason") or cool_off_guard.get("label") or "触发连亏/回撤冷静期刹车")
        constraints.append((c_pos, c_single, 1, "cool_off_guard", "冷静期刹车", c_why))

    if has_candidates is False:
        constraints.append((0, 0, 0, "empty_pool", "空仓宁缺毋滥", "今日无通过硬及格线的标的"))

    # Pick strictest total cap; on ties, prefer more urgent operational guard (lower tie_priority)
    winner = min(constraints, key=lambda item: (item[0], item[2]))
    eff_pos = winner[0]
    eff_single = 0 if eff_pos == 0 else min(eff_pos, min(c[1] for c in constraints if c[0] == eff_pos or c[3] == winner[3]))
    if eff_pos > 0 and eff_single <= 0:
        eff_single = min(eff_pos, max(1, eff_pos // 2))
    rec_cash = max(0, min(100, 100 - eff_pos))
    probe_pct = 0.0 if eff_single <= 0 else round(eff_single * 0.5, 1)
    add_pct = 0.0 if eff_single <= 0 else round(eff_single - probe_pct, 1)

    return {
        "effective_position_cap_pct": eff_pos,
        "effective_single_cap_pct": eff_single,
        "recommended_cash_pct": rec_cash,
        "probe_tranche_pct": probe_pct,
        "add_tranche_pct": add_pct,
        "binding_source": winner[3],
        "binding_label": winner[4],
        "binding_reason": winner[5],
        "raw_action_policy_cap_pct": base_pos,
        "raw_single_cap_pct": base_single,
    }


def apply_effective_caps_to_policy(
    action_policy: Mapping[str, Any] | None,
    effective_caps: Mapping[str, Any],
) -> dict[str, Any]:
    """Return a copy of ``action_policy`` synced to the single authoritative effective caps."""
    pol = dict(action_policy or {})
    if "raw_position_cap_pct" not in pol:
        pol["raw_position_cap_pct"] = int(effective_caps.get("raw_action_policy_cap_pct") or 0)
    if "raw_single_stock_cap_pct" not in pol:
        pol["raw_single_stock_cap_pct"] = int(effective_caps.get("raw_single_cap_pct") or 0)
    eff_pos = int(effective_caps.get("effective_position_cap_pct") or 0)
    eff_single = int(effective_caps.get("effective_single_cap_pct") or 0)
    pol["position_cap_pct"] = eff_pos
    pol["single_stock_cap_pct"] = eff_single
    pol["effective_position_cap_pct"] = eff_pos
    pol["effective_single_cap_pct"] = eff_single
    pol["cap_binding_source"] = str(effective_caps.get("binding_source") or "action_policy")
    pol["cap_binding_label"] = str(effective_caps.get("binding_label") or "")
    pol["cap_binding_reason"] = str(effective_caps.get("binding_reason") or "")
    return pol


def apply_effective_caps_to_execution_plan(
    execution_plan: Mapping[str, Any] | None,
    effective_caps: Mapping[str, Any],
) -> dict[str, Any]:
    """Sync candidate execution_plan tranche percentages to the single authoritative effective cap."""
    ep = dict(execution_plan or {})
    eff_pos = int(effective_caps.get("effective_position_cap_pct") or 0)
    eff_single = int(effective_caps.get("effective_single_cap_pct") or 0)
    bind_lbl = str(effective_caps.get("binding_label") or "")
    ep["effective_position_cap_pct"] = eff_pos
    ep["effective_single_cap_pct"] = eff_single
    ep["cap_binding_source"] = str(effective_caps.get("binding_source") or "action_policy")
    ep["cap_binding_label"] = bind_lbl
    # Verified 2-day dual-wallet picks buy once at 09:26 open with zero T+1 add-on; never overwrite with old 50%+50% rule
    if ep.get("sell_rule") or "一次买足" in str(ep.get("add_tranche_rule") or ""):
        ep["add_tranche_pct"] = 0.0
        if eff_single <= 0:
            ep["probe_tranche_pct"] = 0.0
            ep["add_tranche_rule"] = f"当前生效上限 0%（{bind_lbl or '空仓/只观察'}），暂不开新仓"
        return ep
    probe_pct = float(effective_caps.get("probe_tranche_pct") or 0.0)
    add_pct = float(effective_caps.get("add_tranche_pct") or 0.0)
    ep["probe_tranche_pct"] = probe_pct
    ep["add_tranche_pct"] = add_pct
    if eff_single <= 0:
        ep["add_tranche_rule"] = f"当前生效上限 0%（{bind_lbl or '空仓/只观察'}），暂不开新仓"
    else:
        bind_note = f"（{bind_lbl}封顶：总仓≤{eff_pos}%/单票≤{eff_single}%）" if bind_lbl else f"（总仓≤{eff_pos}%/单票≤{eff_single}%）"
        ep["add_tranche_rule"] = (
            f"分批建仓{bind_note}：底仓试错 50%({probe_pct}%)，"
            f"次日走强确认符合剧本且站稳分时 VWAP 再加剩余 50%({add_pct}%)，走弱严禁补仓"
        )
    return ep


UNIFIED_VERSION_KEYS: tuple[str, ...] = (
    "_daily_action_pool",
    "_daily_playbook_history",
    "_market_truth_daily",
    "_gj_qmt_snapshot",
    "_gj_qmt_orders",
    "_unified_four_lane_paper_ledger",
)


def read_unified_db_version(engine: Engine) -> str:
    """Ultra-light DB version stamp across unified state keys & user portfolio to keep caches in sync."""
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT strategy_key, COALESCE(version, 0), COALESCE(updated_at, ''), "
                    "LENGTH(COALESCE(config_json, '')) "
                    "FROM st_strategy_center_config "
                    "WHERE strategy_key IN ("
                    "'_daily_action_pool','_daily_playbook_history','_market_truth_daily',"
                    "'_gj_qmt_snapshot','_gj_qmt_orders','_unified_four_lane_paper_ledger') "
                    "ORDER BY strategy_key"
                )
            ).fetchall()
            pf_stamp = ""
            try:
                pf = conn.execute(
                    text(
                        "SELECT COUNT(*), COALESCE(SUM(CASE WHEN is_holding=1 THEN shares ELSE 0 END), 0), "
                        "COALESCE(MAX(etl_sync_at), '') FROM st_user_portfolio"
                    )
                ).first()
                if pf:
                    pf_stamp = f"pf:{pf[0]}:{pf[1]}:{pf[2]}"
            except Exception:
                pf_stamp = ""
        if not rows and not pf_stamp:
            return ""
        parts = [f"{r[0]}:{r[1]}:{r[2]}:{r[3]}" for r in rows]
        if pf_stamp:
            parts.append(pf_stamp)
        return "|".join(parts)
    except Exception:
        return ""


def canonical_truth_hash(payload: Mapping[str, Any]) -> str:
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


# ---------------------------------------------------------------------------
# Absorbed V2 deterministic classifier (replaces deleted market_state_v2.py)
# ---------------------------------------------------------------------------

def classify_market_state(
    snapshot: dict[str, Any] | None,
    *,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    snapshot = snapshot or {}
    config = config or load_market_state_config()
    thresholds = config["thresholds"]
    risk = _num(snapshot.get("risk_score"))
    change = _num(snapshot.get("market_change_pct"))
    breadth = _num(snapshot.get("breadth_pct"))
    trend = _num(snapshot.get("trend_score"))
    switch = _num(snapshot.get("switch_score"))
    evidence: list[str] = []

    extreme_cfg = thresholds["extreme_event"]
    extreme_flag = any(bool(snapshot.get(flag)) for flag in extreme_cfg["explicit_flags"])
    if (
        extreme_flag
        or (risk is not None and risk >= float(extreme_cfg["risk_score_enter_gte"]))
        or (change is not None and change <= float(extreme_cfg["market_change_enter_lte"]))
    ):
        if extreme_flag:
            evidence.append("极端事件标志已触发")
        if risk is not None and risk >= float(extreme_cfg["risk_score_enter_gte"]):
            evidence.append(f"风险分数{risk:.1f}达到极端阈值")
        if change is not None and change <= float(extreme_cfg["market_change_enter_lte"]):
            evidence.append(f"市场变动{change:.2f}%达到极端阈值")
        return {"candidate_state": "extreme_event", "evidence": evidence, "source_status": "fresh"}

    risk_cfg = thresholds["risk_declining"]
    risk_flag = any(bool(snapshot.get(flag)) for flag in risk_cfg["explicit_flags"])
    if (
        risk_flag
        or (risk is not None and risk >= float(risk_cfg["risk_score_enter_gte"]))
        or (change is not None and change < float(risk_cfg["market_change_enter_lt"]))
    ):
        if risk_flag:
            evidence.append("风险/技术风控标志已触发")
        if risk is not None and risk >= float(risk_cfg["risk_score_enter_gte"]):
            evidence.append(f"风险分数{risk:.1f}偏高")
        if change is not None and change < float(risk_cfg["market_change_enter_lt"]):
            evidence.append(f"市场变动{change:.2f}%偏弱")
        return {"candidate_state": "risk_declining", "evidence": evidence, "source_status": "fresh"}

    high_cfg = thresholds["high_range"]
    high_flag = any(bool(snapshot.get(flag)) for flag in high_cfg["explicit_flags"])
    if (
        high_flag
        or (breadth is not None and breadth < float(high_cfg["breadth_enter_lt"]))
        or (switch is not None and switch >= float(high_cfg["switch_score_enter_gte"]))
    ):
        if high_flag:
            evidence.append("市场处于高位区间")
        if breadth is not None and breadth < float(high_cfg["breadth_enter_lt"]):
            evidence.append(f"市场宽度{breadth:.1f}%收窄")
        if switch is not None and switch >= float(high_cfg["switch_score_enter_gte"]):
            evidence.append(f"风格切换分数{switch:.1f}偏高")
        return {"candidate_state": "high_range", "evidence": evidence, "source_status": "fresh"}

    bull_cfg = thresholds["trend_bullish"]
    if risk is not None and breadth is not None and trend is not None:
        if (
            trend >= float(bull_cfg["trend_score_enter_gte"])
            and breadth >= float(bull_cfg["breadth_enter_gte"])
            and risk < float(bull_cfg["risk_score_enter_lt"])
        ):
            evidence.extend(
                [
                    f"趋势分数{trend:.1f}达到偏多阈值",
                    f"市场宽度{breadth:.1f}%支持趋势",
                    f"风险分数{risk:.1f}低于偏多上限",
                ]
            )
            return {"candidate_state": "trend_bullish", "evidence": evidence, "source_status": "fresh"}
        evidence.append("有效数据未满足趋势偏多，按高位震荡观察")
        return {"candidate_state": "high_range", "evidence": evidence, "source_status": "fresh"}

    available = {
        "risk_score": risk,
        "market_change_pct": change,
        "breadth_pct": breadth,
        "trend_score": trend,
        "switch_score": switch,
    }
    missing = [k for k, v in available.items() if v is None]
    return {
        "candidate_state": "unknown",
        "evidence": ["缺少状态模型必要输入：" + "、".join(missing)],
        "source_status": "missing",
        "missing_inputs": missing,
    }


def transition_market_state(
    snapshot: dict[str, Any] | None,
    *,
    previous: dict[str, Any] | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    config = config or load_market_state_config()
    classified = classify_market_state(snapshot, config=config)
    candidate = str(classified["candidate_state"])
    transition = config["transition"]
    previous = previous or {}
    previous_final = str(previous.get("final_state") or "")
    previous_candidate = str(previous.get("candidate_state") or "")
    previous_streak = int(previous.get("candidate_streak") or 0)
    previous_days = int(previous.get("state_days") or 0)
    previous_cooldown = int(previous.get("cooldown_remaining") or 0)

    result = {
        **classified,
        "key": candidate,
        "final_state": candidate,
        "candidate_streak": 1,
        "state_days": 1,
        "cooldown_remaining": 0,
        "config_version": str(config["config_version"]),
        "config_hash": market_state_config_hash(),
        "transition_reason": "initial_state",
    }
    if candidate == "unknown":
        result["key"] = "unknown"
        result["transition_reason"] = "missing_required_inputs"
        return result
    if not previous_final or previous_final == "unknown":
        if candidate == "extreme_event":
            result["cooldown_remaining"] = int(transition["cooldown_after_extreme_trade_days"])
            result["transition_reason"] = "initial_extreme_event"
        return result

    candidate_streak = previous_streak + 1 if candidate == previous_candidate else 1
    result["candidate_streak"] = candidate_streak

    if candidate == "extreme_event":
        result["key"] = "extreme_event"
        result["final_state"] = "extreme_event"
        result["state_days"] = previous_days + 1 if previous_final == candidate else 1
        result["cooldown_remaining"] = int(transition["cooldown_after_extreme_trade_days"])
        result["transition_reason"] = "extreme_event_immediate"
        return result

    if previous_final == "extreme_event":
        result["key"] = str(transition["cooldown_state"])
        result["final_state"] = str(transition["cooldown_state"])
        result["state_days"] = 1
        result["cooldown_remaining"] = int(transition["cooldown_after_extreme_trade_days"])
        result["transition_reason"] = "post_extreme_cooldown_started"
        return result

    if previous_cooldown > 0:
        result["key"] = str(transition["cooldown_state"])
        result["final_state"] = str(transition["cooldown_state"])
        result["state_days"] = previous_days + 1 if previous_final == result["final_state"] else 1
        result["cooldown_remaining"] = max(0, previous_cooldown - 1)
        result["transition_reason"] = "post_extreme_cooldown_active"
        return result

    risk = _num((snapshot or {}).get("risk_score"))
    change = _num((snapshot or {}).get("market_change_pct"))
    breadth = _num((snapshot or {}).get("breadth_pct"))
    trend = _num((snapshot or {}).get("trend_score"))
    switch = _num((snapshot or {}).get("switch_score"))
    thresholds = config["thresholds"]
    keep_previous = False
    if previous_final == "risk_declining":
        cfg = thresholds["risk_declining"]
        risk_flag = any(bool((snapshot or {}).get(flag)) for flag in cfg["explicit_flags"])
        keep_previous = (
            risk_flag or risk is None or change is None
            or risk >= float(cfg["risk_score_exit_lt"])
            or change < float(cfg["market_change_exit_gte"])
        )
    elif previous_final == "high_range":
        cfg = thresholds["high_range"]
        high_flag = any(bool((snapshot or {}).get(flag)) for flag in cfg["explicit_flags"])
        keep_previous = (
            high_flag or breadth is None or switch is None
            or breadth < float(cfg["breadth_exit_gte"])
            or switch >= float(cfg["switch_score_exit_lt"])
        )
    elif previous_final == "trend_bullish":
        cfg = thresholds["trend_bullish"]
        keep_previous = (
            trend is not None and breadth is not None and risk is not None
            and trend >= float(cfg["trend_score_exit_lt"])
            and breadth >= float(cfg["breadth_exit_lt"])
            and risk < float(cfg["risk_score_exit_gte"])
        )
    if keep_previous and candidate != "extreme_event":
        result["key"] = previous_final
        result["final_state"] = previous_final
        result["state_days"] = previous_days + 1
        result["transition_reason"] = "hysteresis_exit_threshold_not_met"
        return result

    if candidate == previous_final:
        result["key"] = previous_final
        result["final_state"] = previous_final
        result["state_days"] = previous_days + 1
        result["transition_reason"] = "state_continues"
        return result

    worsening = STATE_SEVERITY.get(candidate, 4) > STATE_SEVERITY.get(previous_final, 4)
    if worsening and bool(transition.get("worsening_transition_is_immediate")):
        result["state_days"] = 1
        result["transition_reason"] = "risk_worsening_immediate"
        return result

    confirm_days = int((transition["confirm_days"] or {}).get(candidate, 1))
    minimum_days = int((transition["minimum_state_days"] or {}).get(previous_final, 1))
    if candidate_streak >= confirm_days and previous_days >= minimum_days:
        result["state_days"] = 1
        result["transition_reason"] = "confirmed_transition"
        return result

    result["key"] = previous_final
    result["final_state"] = previous_final
    result["state_days"] = previous_days + 1
    result["transition_reason"] = (
        f"transition_pending:{candidate_streak}/{confirm_days};"
        f"state_days:{previous_days}/{minimum_days}"
    )
    return result


# ---------------------------------------------------------------------------
# Unified 5-State Sentiment Cycle + Hysteresis
# ---------------------------------------------------------------------------

def classify_sentiment_cycle(
    metrics: Mapping[str, Any],
    *,
    previous_truth: Mapping[str, Any] | None = None,
    mainline_count: int = 0,
) -> dict[str, Any]:
    """Classify the unified 5-state sentiment cycle with non-ST limit-down & anti-whipsaw hysteresis."""
    up_pct = _num(metrics.get("up_coverage_pct"), 50.0) or 0.0
    med_pct = _num(metrics.get("return_median_pct"), 0.0) or 0.0
    zt_cnt = int(metrics.get("limit_up_count") or 0)
    dt_cnt = int(metrics.get("limit_down_count") or 0)
    non_st_dt = (
        int(metrics["non_st_limit_down_count"])
        if metrics.get("non_st_limit_down_count") is not None
        else dt_cnt
    )
    max_boards = int(metrics.get("max_boards") or 0)
    broken_rate = _num(metrics.get("broken_rate_pct"), 25.0) or 0.0
    prev_zt_chg = _num(metrics.get("prev_zt_avg_chg_pct"))
    amt_chg = _num(metrics.get("amount_change_pct"), 0.0) or 0.0
    prev_up_pct = _num(metrics.get("prev_up_coverage_pct"))

    prev_cycle = str((previous_truth or {}).get("sentiment", {}).get("cycle") or "")
    prev_repair_days = int((previous_truth or {}).get("sentiment", {}).get("repair_streak") or 0)
    reasons: list[str] = []

    # 1. Raw candidate cycle (uses non-ST limit-down count so ST/delisting tails don't distort sentiment)
    if up_pct < 20.0 or (max_boards <= 2 and non_st_dt >= 20):
        candidate = "ICE"
        reasons.append(f"上涨占比 {up_pct:.1f}% / 非ST跌停 {non_st_dt} 家（含ST共 {dt_cnt} 家）/ 连板高度 {max_boards}，处于冰点")
    elif (
        med_pct <= -3.5
        or (up_pct < 25.0 and med_pct <= -1.2)
        or (up_pct < 35.0 and prev_up_pct is not None and prev_up_pct < 35.0)
        or med_pct < -1.5
        or (prev_zt_chg is not None and prev_zt_chg < -2.0)
    ):
        candidate = "EBB"
        reasons.append(
            f"中位涨幅 {med_pct:+.2f}%、上涨占比 {up_pct:.1f}%"
            + (f"、昨涨停溢价 {prev_zt_chg:+.2f}%" if prev_zt_chg is not None else "")
        )
    elif (
        (max_boards >= 6 and broken_rate >= 40.0)
        or (prev_up_pct is not None and prev_up_pct >= 75.0 and up_pct < 45.0)
        or (zt_cnt >= 90 and broken_rate >= 38.0)
    ):
        candidate = "CLIMAX"
        reasons.append(f"连板高度 {max_boards}、炸板率 {broken_rate:.1f}%，进入高潮分化")
    elif (
        up_pct >= 45.0
        and (prev_up_pct is None or prev_up_pct >= 45.0)
        and mainline_count >= 1
        and max_boards >= 4
        and broken_rate < 35.0
    ):
        candidate = "FERMENT"
        reasons.append(f"连续强势（上涨 {up_pct:.1f}%）、{mainline_count} 条主线清晰、连板高度 {max_boards}")
    elif up_pct >= 50.0 and broken_rate <= 35.0 and (amt_chg >= 0 or (prev_zt_chg is not None and prev_zt_chg > 0)):
        candidate = "START"
        reasons.append(f"上涨占比回升至 {up_pct:.1f}%、封板率 {100.0 - broken_rate:.1f}%，启动修复")
    elif up_pct < 40.0 or med_pct < -0.5:
        candidate = "EBB"
        reasons.append(f"市场偏弱（上涨 {up_pct:.1f}%、中位 {med_pct:+.2f}%），按退潮防守")
    else:
        candidate = "START"
        reasons.append(f"温和修复（上涨 {up_pct:.1f}%、中位 {med_pct:+.2f}%）")

    # 2. Anti-whipsaw hysteresis: leaving EBB requires 1 strong repair (non-ST DT < 15 OR ZT >= 3x DT)
    # or 2 consecutive mild repair days (non-ST DT < 20).
    cycle = candidate
    repair_streak = 0
    hysteresis_note = ""
    if prev_cycle == "EBB" and candidate in {"START", "FERMENT"}:
        strong_repair = (
            up_pct >= 60.0
            and med_pct > 0.5
            and (non_st_dt < 15 or zt_cnt >= 3 * max(dt_cnt, 1))
        )
        mild_repair = up_pct >= 48.0 and med_pct >= 0.0 and non_st_dt < 20
        if strong_repair:
            cycle = "START"
            repair_streak = prev_repair_days + 1
            hysteresis_note = f"强修复确认脱离退潮（上涨{up_pct:.1f}%、涨停{zt_cnt}/非ST跌停{non_st_dt}）"
            reasons.append(hysteresis_note)
        elif mild_repair:
            repair_streak = prev_repair_days + 1
            if repair_streak >= 2:
                cycle = "START"
                hysteresis_note = "连续2日温和修复脱离退潮"
            else:
                cycle = "EBB"
                hysteresis_note = "退潮滞回保护（仅1日温和反弹，防一日游）"
                reasons.append(hysteresis_note)
        else:
            cycle = "EBB"
            repair_streak = 0
            hysteresis_note = "未达退潮解除门槛"
    elif candidate in {"START", "FERMENT"}:
        repair_streak = prev_repair_days + 1

    meta = dict(CYCLE_META[cycle])
    flat_vol_rebound_day1 = bool(
        cycle == "START"
        and up_pct >= 65.0
        and amt_chg < 8.0
        and (prev_cycle != "START" or repair_streak <= 1)
    )
    if flat_vol_rebound_day1:
        meta["label"] = "启动修复期（平量普反首日·待次日补量承接确认）"
        meta["position_cap_pct"] = 30
        meta["advice"] = "平量普反首日·待次日补量承接确认，建议总仓收紧至≤30%（开放短线/主线/波段）"
        reasons.append("平量普反首日·待次日补量承接确认（成交额变动 %.1f%% < 8%%，建议总仓收紧至 30%%）" % amt_chg)

    return {
        "cycle": cycle,
        "candidate_cycle": candidate,
        "label": meta["label"],
        "position_cap_pct": meta["position_cap_pct"],
        "advice": meta["advice"],
        "flat_vol_rebound_day1": flat_vol_rebound_day1,
        "repair_streak": repair_streak,
        "hysteresis_note": hysteresis_note,
        "reasons": reasons,
    }


# ---------------------------------------------------------------------------
# Unified Traffic Light Gate (derived strictly from derive_unified_market_decision)
# ---------------------------------------------------------------------------

def evaluate_no_trade_gate(
    *,
    sentiment: Mapping[str, Any],
    metrics: Mapping[str, Any],
    mainlines: Sequence[Mapping[str, Any]],
    external_gate: Mapping[str, Any] | None = None,
    auction_snapshot: Mapping[str, Any] | None = None,
    intraday_snapshot: Mapping[str, Any] | None = None,
    recent_metrics: Sequence[Mapping[str, Any]] = (),
    style_switch_facts: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Evaluate the single authoritative RED/YELLOW/GREEN action light from the unified truth table."""
    return derive_unified_market_decision(
        metrics,
        sentiment=sentiment,
        mainlines=mainlines,
        recent_metrics=recent_metrics,
        external_gate=external_gate,
        auction_snapshot=auction_snapshot,
        intraday_snapshot=intraday_snapshot,
        style_switch_facts=style_switch_facts,
    )["no_trade_gate"]


# ---------------------------------------------------------------------------
# Database collectors (Read-only queries on authoritative base tables)
# ---------------------------------------------------------------------------

def is_post_close_trade_date_ready(
    engine: Engine,
    trade_date: str,
    *,
    now: datetime | None = None,
) -> tuple[bool, str]:
    """Hard gate: refuse generating/persisting post_close truth/pool before 15:00 close or without daily kline."""
    td = str(trade_date or "").strip()[:10]
    if not td:
        return False, "empty_trade_date"
    current = now or _now_shanghai()
    if current.tzinfo is not None:
        current = current.astimezone(SHANGHAI).replace(tzinfo=None)
    today_str = current.date().isoformat()
    if td > today_str:
        return False, "future_trade_date"
    if td == today_str and current.time() < datetime_time(15, 0):
        return False, "before_market_close_1500"
    try:
        with engine.connect() as conn:
            cnt = conn.execute(
                text(
                    "SELECT COUNT(*) FROM sm_stock_kline "
                    "WHERE k_type = 1 AND adjust_type = 0 AND trade_date = :d"
                ),
                {"d": td},
            ).scalar()
        if int(cnt or 0) <= 0:
            return False, "no_closed_daily_kline"
    except Exception:
        return False, "kline_check_unavailable"
    return True, "ok"


def overlay_live_quotes_on_items(
    engine: Engine,
    items: Sequence[dict[str, Any]],
    *,
    pool_trade_date: str = "",
    now: datetime | None = None,
) -> dict[str, Any]:
    """Overlay real-time ``sm_stock_current`` quotes onto pool/cockpit candidate items during trading hours.

    Always preserves ``signal_close`` and ``signal_change_pct`` from the pick date, while
    binding ``price``/``close``/``change_pct`` to ``live_price``/``live_change_pct`` whenever
    ``sm_stock_current`` has a fresher intraday quote (e.g., today >= 09:15 > pool_trade_date).
    """
    pool_td = str(pool_trade_date or "").strip()[:10]
    codes = sorted({
        str(it.get("stock_code") or "").strip().zfill(6)
        for it in items
        if isinstance(it, dict) and str(it.get("stock_code") or "").strip()
    })
    live_map: dict[str, dict[str, Any]] = {}
    if codes:
        ph = ",".join(f":lc{i}" for i in range(len(codes)))
        try:
            with engine.connect() as conn:
                rows = conn.execute(
                    text(
                        f"SELECT stock_code, price, change_pct, snapshot_at "
                        f"FROM sm_stock_current "
                        f"WHERE price > 0 AND stock_code IN ({ph})"
                    ),
                    {f"lc{i}": c for i, c in enumerate(codes)},
                ).fetchall()
            current = now or _now_shanghai()
            if current.tzinfo is not None:
                current = current.astimezone(SHANGHAI).replace(tzinfo=None)
            today_str = current.date().isoformat()
            is_intraday_now = datetime_time(9, 15) <= current.time() < datetime_time(15, 5)
            for sc, px, chg, snap_at in rows:
                cs = str(sc or "").strip().zfill(6)
                snap_str = str(snap_at or "").strip()[:19]
                snap_d = snap_str[:10]
                snap_t = snap_str[11:19]
                if not snap_d or px is None:
                    continue
                is_fresher = bool(
                    (pool_td and snap_d > pool_td and (not snap_t or snap_t >= "09:15:00"))
                    or (pool_td and snap_d == pool_td and snap_d == today_str and is_intraday_now)
                    or (not pool_td and snap_d == today_str and (not snap_t or snap_t >= "09:15:00"))
                )
                if not is_fresher:
                    continue
                prev = live_map.get(cs)
                if prev is None or snap_str > str(prev.get("snapshot_at") or ""):
                    live_map[cs] = {
                        "price": round(float(px), 2),
                        "change_pct": round(float(chg), 2) if chg is not None else None,
                        "snapshot_at": snap_str,
                    }
        except Exception:
            live_map = {}

    latest_snap = ""
    live_count = 0
    for it in items:
        if not isinstance(it, dict):
            continue
        cs = str(it.get("stock_code") or "").strip().zfill(6)
        # Preserve original pick-date close & change_pct before applying live overlay
        if "signal_close" not in it:
            orig_px = it.get("close") if it.get("close") is not None else it.get("price")
            it["signal_close"] = round(float(orig_px), 2) if orig_px is not None else None
        if "signal_change_pct" not in it:
            orig_chg = it.get("change_pct")
            it["signal_change_pct"] = round(float(orig_chg), 2) if orig_chg is not None else None
        q = live_map.get(cs)
        if q:
            it["live_price"] = q["price"]
            it["live_change_pct"] = q["change_pct"]
            it["live_snapshot_at"] = q["snapshot_at"]
            it["quote_is_live"] = True
            it["price"] = q["price"]
            it["close"] = q["price"]
            if q["change_pct"] is not None:
                it["change_pct"] = q["change_pct"]
            live_count += 1
            if q["snapshot_at"] > latest_snap:
                latest_snap = q["snapshot_at"]
        else:
            it["live_price"] = None
            it["live_change_pct"] = None
            it["live_snapshot_at"] = None
            it["quote_is_live"] = False

    return {
        "quote_is_live": live_count > 0,
        "live_snapshot_at": latest_snap or None,
        "live_count": live_count,
    }


def resolve_latest_trade_date(
    engine: Engine,
    requested_date: str | None = None,
    *,
    now: datetime | None = None,
) -> str:
    current = now or _now_shanghai()
    if current.tzinfo is not None:
        current = current.astimezone(SHANGHAI).replace(tzinfo=None)
    today_str = current.date().isoformat()
    before_close = current.time() < datetime_time(15, 0)

    if requested_date:
        req_d = str(requested_date).strip()[:10]
        # Never allow today before 15:00 close (or future date) to trigger a bogus post_close build!
        if req_d > today_str or (req_d == today_str and before_close):
            pass  # fall through to latest closed kline date strictly < today_str
        else:
            return req_d

    comparator = "<" if before_close else "<="
    with engine.connect() as conn:
        d = conn.execute(
            text(
                f"SELECT trade_date FROM sm_stock_kline "
                f"WHERE k_type = 1 AND adjust_type = 0 AND trade_date {comparator} :today "
                f"ORDER BY trade_date DESC LIMIT 1"
            ),
            {"today": today_str},
        ).scalar()
    return str(d)[:10] if d else ""


def _recent_trade_dates(engine: Engine, end_date: str, limit: int = 25) -> list[str]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT trade_date FROM si_trade_calendar "
                "WHERE trade_status = 1 AND trade_date <= :d "
                "ORDER BY trade_date DESC LIMIT :lim"
            ),
            {"d": end_date, "lim": int(limit)},
        ).scalars().all()
    if rows:
        return sorted(str(r)[:10] for r in rows)
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT DISTINCT trade_date FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 AND trade_date <= :d "
                "ORDER BY trade_date DESC LIMIT :lim"
            ),
            {"d": end_date, "lim": int(limit)},
        ).scalars().all()
    return sorted(str(r)[:10] for r in rows)


def collect_market_metrics(engine: Engine, trade_date: str) -> dict[str, Any]:
    """Compute authoritative full-market breadth, median, limit-up/down, boards, and prev-ZT premium."""
    tds = _recent_trade_dates(engine, trade_date, limit=12)
    if not tds or trade_date not in tds:
        tds = sorted({*tds, trade_date})
    idx = tds.index(trade_date)
    prev_td = tds[idx - 1] if idx > 0 else None
    start_6d = tds[max(0, idx - 5)]

    with engine.connect() as conn:
        # Today full A-share bars; enrich short_name from si_all_code / sm_stock_snapshot for ST 5% accuracy
        name_map: dict[str, str] = {}
        for tbl in ("si_all_code", "sm_stock_snapshot"):
            try:
                for sc_n, nm_n in conn.execute(text(f"SELECT stock_code, short_name FROM {tbl}")).fetchall():
                    if sc_n and nm_n:
                        cs_n = str(sc_n).strip().zfill(6)
                        if cs_n not in name_map:
                            name_map[cs_n] = str(nm_n)
            except Exception:
                continue

        day_rows = conn.execute(
            text(
                """
                SELECT stock_code, open, high, low, close, pre_close, change_pct, amount
                  FROM sm_stock_kline
                 WHERE k_type = 1 AND adjust_type = 0
                   AND trade_date = :d
                   AND close > 0
                """
            ),
            {"d": trade_date},
        ).fetchall()

        chgs: list[float] = []
        up_cnt = down_cnt = flat_cnt = zt_cnt = dt_cnt = touch_zt = 0
        non_st_zt_cnt = non_st_dt_cnt = 0
        total_amt = 0.0
        zt_codes_today: list[str] = []
        for code, op, hi, lo, cl, pre, pct, amt in day_rows:
            code_s = str(code).strip().zfill(6)
            if not code_s.startswith(("00", "30", "60", "68")):
                continue
            short_name = name_map.get(code_s, "")
            is_st = _is_st_or_delist(short_name)
            p = _num(pct, 0.0) or 0.0
            chgs.append(p)
            total_amt += float(amt or 0.0)
            if p > 0:
                up_cnt += 1
            elif p < 0:
                down_cnt += 1
            else:
                flat_cnt += 1
            lim_thr = price_limit_threshold_pct(code_s, short_name, trade_date=trade_date)
            pre_f = float(pre or 0.0)
            hi_f = float(hi or 0.0)
            if p >= lim_thr:
                zt_cnt += 1
                if not is_st:
                    non_st_zt_cnt += 1
                zt_codes_today.append(code_s)
            elif pre_f > 0 and ((hi_f / pre_f - 1.0) * 100.0) >= lim_thr:
                touch_zt += 1
            if p <= -lim_thr:
                dt_cnt += 1
                if not is_st:
                    non_st_dt_cnt += 1

        total_cnt = len(chgs)
        up_pct = (up_cnt * 100.0 / total_cnt) if total_cnt else 0.0
        med_pct = statistics.median(chgs) if chgs else 0.0
        broken_cnt = touch_zt
        broken_rate = (broken_cnt * 100.0 / (zt_cnt + broken_cnt)) if (zt_cnt + broken_cnt) > 0 else 0.0

        # Max consecutive boards among today's limit-up stocks (6-day window)
        max_boards = 1 if zt_codes_today else 0
        if zt_codes_today:
            sample_codes = zt_codes_today[:120]
            ph = ",".join(f":z{i}" for i in range(len(sample_codes)))
            params = {"s": start_6d, "e": trade_date, **{f"z{i}": c for i, c in enumerate(sample_codes)}}
            b_rows = conn.execute(
                text(
                    f"""
                    SELECT stock_code, COUNT(*) AS cnt
                      FROM sm_stock_kline
                     WHERE k_type = 1 AND adjust_type = 0
                       AND trade_date BETWEEN :s AND :e
                       AND stock_code IN ({ph})
                       AND change_pct >= 9.5
                     GROUP BY stock_code
                    """
                ),
                params,
            ).fetchall()
            if b_rows:
                max_boards = max(int(r[1] or 1) for r in b_rows)

        # Previous trading day stats (amount change, prev breadth, prev ZT avg today change)
        prev_amt = 0.0
        prev_up_pct: float | None = None
        prev_zt_avg_chg: float | None = None
        if prev_td:
            prev_rows = conn.execute(
                text(
                    """
                    SELECT stock_code, change_pct, amount
                      FROM sm_stock_kline
                     WHERE k_type = 1 AND adjust_type = 0
                       AND trade_date = :d AND close > 0
                    """
                ),
                {"d": prev_td},
            ).fetchall()
            p_tot = p_up = 0
            prev_zt_codes: list[str] = []
            for code, pct, amt in prev_rows:
                cs = str(code)
                if not cs.startswith(("00", "30", "60", "68")):
                    continue
                p = _num(pct, 0.0) or 0.0
                p_tot += 1
                if p > 0:
                    p_up += 1
                prev_amt += float(amt or 0.0)
                if p >= (19.5 if cs.startswith(("30", "68")) else 9.5):
                    prev_zt_codes.append(cs)
            if p_tot > 0:
                prev_up_pct = p_up * 100.0 / p_tot
            if prev_zt_codes:
                today_chg_map = {str(r[0]): _num(r[6], 0.0) or 0.0 for r in day_rows}
                matched = [today_chg_map[c] for c in prev_zt_codes if c in today_chg_map]
                if matched:
                    prev_zt_avg_chg = statistics.mean(matched)

        amt_chg_pct = ((total_amt - prev_amt) * 100.0 / prev_amt) if prev_amt > 0 else 0.0

        # Bull-trend stock ratio (% of stocks closing above MA20 with MA5 > MA20 over recent 20d)
        bull_trend_ratio_pct = 0.0
        try:
            start_20d = tds[max(0, idx - 19)] if tds else trade_date
            ma_rows = conn.execute(
                text(
                    """
                    SELECT stock_code, trade_date, close
                      FROM sm_stock_kline
                     WHERE k_type = 1 AND adjust_type = 0
                       AND trade_date BETWEEN :s20 AND :e
                       AND close > 0
                     ORDER BY stock_code, trade_date ASC
                    """
                ),
                {"s20": start_20d, "e": trade_date},
            ).fetchall()
            if ma_rows:
                closes_by_code: dict[str, list[float]] = defaultdict(list)
                for sc_m, _, cl_m in ma_rows:
                    cs = str(sc_m)
                    if cs.startswith(("00", "30", "60", "68")):
                        closes_by_code[cs].append(float(cl_m))
                bull_n = tot_ma = 0
                for vals in closes_by_code.values():
                    if len(vals) >= 15:
                        tot_ma += 1
                        ma5_v = sum(vals[-5:]) / 5.0
                        ma20_v = sum(vals[-20:]) / min(20, len(vals))
                        if vals[-1] > ma20_v and ma5_v > ma20_v:
                            bull_n += 1
                if tot_ma > 0:
                    bull_trend_ratio_pct = bull_n * 100.0 / tot_ma
        except Exception:
            pass

        # Consecutive negative median days (from st_quant_review_digest if present, plus today)
        neg_streak = 1 if med_pct < 0 else 0
        if neg_streak:
            try:
                q_rows = conn.execute(
                    text(
                        "SELECT review_date, market_structure_json "
                        "FROM st_quant_review_digest "
                        "WHERE review_date < :d ORDER BY review_date DESC LIMIT 5"
                    ),
                    {"d": trade_date},
                ).fetchall()
                for _, msj in q_rows:
                    ms = json.loads(msj) if msj else {}
                    m = _num(ms.get("return_median_pct"))
                    if m is not None and m < 0:
                        neg_streak += 1
                    else:
                        break
            except Exception:
                pass

    return {
        "total_count": total_cnt,
        "up_count": up_cnt,
        "down_count": down_cnt,
        "flat_count": flat_cnt,
        "up_coverage_pct": _round2(up_pct),
        "prev_up_coverage_pct": _round2(prev_up_pct),
        "return_median_pct": _round2(med_pct),
        "limit_up_count": zt_cnt,
        "limit_down_count": dt_cnt,
        "non_st_limit_up_count": non_st_zt_cnt,
        "non_st_limit_down_count": non_st_dt_cnt,
        "broken_board_count": broken_cnt,
        "broken_rate_pct": _round2(broken_rate),
        "max_boards": max_boards,
        "prev_zt_avg_chg_pct": _round2(prev_zt_avg_chg),
        "total_amount_yi": round(total_amt / 1e8, 1),
        "amount_change_pct": _round2(amt_chg_pct),
        "bull_trend_ratio_pct": _round2(bull_trend_ratio_pct),
        "negative_median_streak": neg_streak,
    }


def compute_style_switch_facts(
    engine: Engine,
    trade_date: str,
    *,
    metrics: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Compute 3 objective market style-switch facts (Item 6, zero-lookahead):
      1. rotation_chaos: yesterday Top-5 concepts' today Top-10 retention & next-day avg return
      2. huddle_collapse: Top-10 prior-5d counter-trend huddle cores breaking MA5 / dumping on broad rebound
      3. mainline confirmation metadata consumed by compute_eastmoney_mainlines
    """
    tds = _recent_trade_dates(engine, trade_date, limit=10)
    if not tds or trade_date not in tds:
        tds = sorted({*tds, trade_date})
    idx = tds.index(trade_date)
    prev_td = tds[idx - 1] if idx > 0 else None
    start_6d = tds[max(0, idx - 5)]

    rotation_chaos = False
    retention_top10_pct: float | None = None
    prev_top5_avg_chg: float | None = None
    prev_top5_names: list[str] = []
    huddle_collapse = False
    huddle_break_ratio: float | None = None
    huddle_avg_chg: float | None = None
    huddle_cores: list[dict[str, Any]] = []

    up_pct = _num((metrics or {}).get("up_coverage_pct"), 50.0) or 50.0
    med_pct = _num((metrics or {}).get("return_median_pct"), 0.0) or 0.0

    with engine.connect() as conn:
        # 1. Electric-fan rotation / no-mainline check from sm_concept_east_kline
        if prev_td:
            try:
                bk_nm: dict[str, str] = {}
                try:
                    for fic, fnm in conn.execute(
                        text("SELECT DISTINCT index_code, index_name FROM sm_concept_capital_flow_east WHERE index_code IS NOT NULL AND index_name IS NOT NULL")
                    ).fetchall():
                        if fic and fnm:
                            bk_nm[str(fic).strip()] = str(fnm).strip()
                except Exception:
                    pass
                c_rows = conn.execute(
                    text(
                        """
                        SELECT k.index_code, COALESCE(c.name, k.index_code) AS cname,
                               k.trade_date, k.change_pct
                          FROM sm_concept_east_kline k
                          LEFT JOIN si_concept_code_east c ON c.concept_code = k.index_code
                         WHERE k.k_type = 1 AND k.trade_date IN (:p, :t)
                        """
                    ),
                    {"p": prev_td, "t": trade_date},
                ).fetchall()
                prev_list: list[tuple[str, str, float]] = []
                today_list: list[tuple[str, str, float]] = []
                for ic, cn, td_v, pct in c_rows:
                    ic_s = str(ic)
                    nm = bk_nm.get(ic_s) or str(cn or ic_s)
                    if any(sk in nm for sk in ("昨日", "融资融券", "深股通", "沪股通", "MSCI", "ST股", "百元股", "富时", "次新股")):
                        continue
                    item = (str(ic), nm, float(_num(pct, 0.0) or 0.0))
                    if str(td_v)[:10] == prev_td:
                        prev_list.append(item)
                    elif str(td_v)[:10] == trade_date:
                        today_list.append(item)
                if len(prev_list) >= 10 and len(today_list) >= 10:
                    prev_top5 = sorted(prev_list, key=lambda x: x[2], reverse=True)[:5]
                    today_top10_codes = {x[0] for x in sorted(today_list, key=lambda x: x[2], reverse=True)[:10]}
                    today_chg_map = {x[0]: x[2] for x in today_list}
                    retained = sum(1 for x in prev_top5 if x[0] in today_top10_codes)
                    next_chgs = [today_chg_map[x[0]] for x in prev_top5 if x[0] in today_chg_map]
                    retention_top10_pct = round(retained * 100.0 / len(prev_top5), 1)
                    prev_top5_avg_chg = round(statistics.mean(next_chgs), 2) if next_chgs else None
                    prev_top5_names = [x[1] for x in prev_top5]
                    if retention_top10_pct <= 20.0 and prev_top5_avg_chg is not None and prev_top5_avg_chg < 0.0:
                        rotation_chaos = True
            except Exception:
                pass

        # 2. Huddle-core strength & collapse seesaw (prior 5d liquid outperformers)
        if prev_td and len(tds) >= 6:
            try:
                k_rows = conn.execute(
                    text(
                        """
                        SELECT stock_code, trade_date, close, change_pct, amount
                          FROM sm_stock_kline
                         WHERE k_type = 1 AND adjust_type = 0
                           AND trade_date BETWEEN :s6 AND :e
                           AND close > 0
                         ORDER BY stock_code, trade_date ASC
                        """
                    ),
                    {"s6": start_6d, "e": trade_date},
                ).fetchall()
                by_code: dict[str, list[tuple[str, float, float, float]]] = defaultdict(list)
                for sc, td_v, cl, pct, amt in k_rows:
                    cs = str(sc)
                    if cs.startswith(("00", "30", "60", "68")):
                        by_code[cs].append((str(td_v)[:10], float(cl or 0), float(_num(pct, 0.0) or 0.0), float(amt or 0)))

                prior_cands: list[tuple[float, str, float, float, float, bool]] = []
                for cs, bars in by_code.items():
                    if len(bars) < 5 or bars[-1][0] != trade_date:
                        continue
                    prior_bars = bars[:-1]
                    if len(prior_bars) < 4:
                        continue
                    avg_amt = sum(b[3] for b in prior_bars) / len(prior_bars)
                    if avg_amt < 300_000_000:
                        continue
                    cum_prior = sum(b[2] for b in prior_bars[-5:])
                    if cum_prior < 8.0:
                        continue
                    ma5_now = sum(b[1] for b in bars[-5:]) / 5.0
                    today_cl, today_chg, today_amt = bars[-1][1], bars[-1][2], bars[-1][3]
                    broke = (today_cl < ma5_now) or (today_chg <= -3.0 and today_amt >= avg_amt * 1.1)
                    prior_cands.append((cum_prior, cs, today_chg, today_cl, ma5_now, broke))

                if len(prior_cands) >= 5:
                    prior_cands.sort(key=lambda x: x[0], reverse=True)
                    top10 = prior_cands[:10]
                    huddle_avg_chg = round(statistics.mean(x[2] for x in top10), 2)
                    huddle_break_ratio = round(sum(1 for x in top10 if x[5]) * 100.0 / len(top10), 1)
                    huddle_cores = [
                        {
                            "stock_code": x[1],
                            "prior_5d_pct": round(x[0], 1),
                            "today_chg_pct": round(x[2], 2),
                            "broke_ma5": x[5],
                        }
                        for x in top10[:5]
                    ]
                    broad_rebound = (up_pct >= 55.0 or med_pct >= 0.5)
                    if broad_rebound and (huddle_break_ratio >= 50.0 or huddle_avg_chg <= -2.5):
                        huddle_collapse = True
            except Exception:
                pass

    return {
        "rotation_chaos": rotation_chaos,
        "rotation_label": "电风扇轮动 · 当前无主线" if rotation_chaos else "板块轮动正常",
        "prev_top5_retention_top10_pct": retention_top10_pct,
        "prev_top5_next_avg_chg_pct": prev_top5_avg_chg,
        "prev_top5_concepts": prev_top5_names,
        "huddle_collapse": huddle_collapse,
        "huddle_label": "抱团瓦解：旧抱团只卖不买，防接飞刀" if huddle_collapse else "抱团结构正常",
        "huddle_break_ma5_ratio_pct": huddle_break_ratio,
        "huddle_top10_avg_chg_pct": huddle_avg_chg,
        "huddle_cores": huddle_cores,
    }


def compute_eastmoney_mainlines(
    engine: Engine,
    trade_date: str,
    *,
    catalyst_themes: Sequence[str] = (),
    rotation_chaos: bool = False,
) -> tuple[list[dict[str, Any]], str]:
    """Identify Top 3 Eastmoney concept mainlines and their 4 lifecycle stages.

    Returns ``([], "今日无明确主线（电风扇轮动）")`` when no concept passes hard criteria.
    """
    tds = _recent_trade_dates(engine, trade_date, limit=25)
    if not tds or trade_date not in tds:
        tds = sorted({*tds, trade_date})
    idx = tds.index(trade_date)
    start_5d = tds[max(0, idx - 4)]
    start_20d = tds[max(0, idx - 19)]

    with engine.connect() as conn:
        # 1. Resolve all BK code -> Chinese name from sm_concept_capital_flow_east
        bk_name_map: dict[str, str] = {}
        flow_map: dict[str, float] = {}
        try:
            nm_rows = conn.execute(
                text(
                    "SELECT DISTINCT index_code, index_name "
                    "FROM sm_concept_capital_flow_east "
                    "WHERE index_code IS NOT NULL AND index_name IS NOT NULL"
                )
            ).fetchall()
            for fic, fnm in nm_rows:
                ic_s = str(fic or "").strip()
                nm_s = str(fnm or "").strip()
                if ic_s and nm_s:
                    bk_name_map[ic_s] = nm_s
            f_rows = conn.execute(
                text(
                    """
                    SELECT index_code, index_name, main_net_inflow
                      FROM sm_concept_capital_flow_east
                     WHERE days_type IN (1, 3)
                     ORDER BY snapshot_at DESC
                     LIMIT 1500
                    """
                )
            ).fetchall()
            for fic, fnm, net in f_rows:
                ic_s = str(fic or "").strip()
                nm_s = str(fnm or "").strip()
                if ic_s and ic_s not in flow_map:
                    flow_map[ic_s] = float(net or 0.0)
                if nm_s and nm_s not in flow_map:
                    flow_map[nm_s] = float(net or 0.0)
        except Exception:
            pass

        # 2. Concept kline over last 20 trading days
        c_rows = conn.execute(
            text(
                """
                SELECT k.index_code, COALESCE(c.name, k.index_code) AS concept_name,
                       k.trade_date, k.change_pct, k.amount, k.close
                  FROM sm_concept_east_kline k
                  LEFT JOIN si_concept_code_east c ON c.concept_code = k.index_code
                 WHERE k.k_type = 1
                   AND k.trade_date BETWEEN :s20 AND :e
                """
            ),
            {"s20": start_20d, "e": trade_date},
        ).fetchall()

        if not c_rows:
            return [], "今日无明确主线（概念行情暂缺）"

        # Group by date & concept
        by_day: dict[str, list[tuple[str, str, float, float]]] = defaultdict(list)
        by_code: dict[str, list[tuple[str, float, float, float]]] = defaultdict(list)
        code_names: dict[str, str] = {}
        for ic, nm, td, pct, amt, cl in c_rows:
            ic_s = str(ic)
            nm_s = bk_name_map.get(ic_s) or str(nm or ic_s)
            # Filter out overly generic/administrative tags
            if any(skip in nm_s for skip in ("昨日涨停", "昨日连板", "昨日触板", "昨日打", "昨日首", "昨日二", "昨日三", "融资融券", "深股通", "沪股通", "富时罗素", "标准普尔", "MSCI", "转融券", "机构重仓", "百元股", "高价股", "低价股", "ST股", "次新股", "参股", "证金持股")):
                continue
            code_names[ic_s] = nm_s
            td_s = str(td)[:10]
            p = _num(pct, 0.0) or 0.0
            a = float(amt or 0.0)
            c_val = float(cl or 0.0)
            by_day[td_s].append((ic_s, nm_s, p, a))
            by_code[ic_s].append((td_s, p, a, c_val))

        today_list = by_day.get(trade_date) or []
        if not today_list:
            return [], "今日无明确主线（当日概念数据未更新）"

        # Compute daily top-20% persistence over recent 5 trading days
        recent_5 = [d for d in tds if d >= start_5d]
        top20_hits: dict[str, int] = defaultdict(int)
        for d in recent_5:
            dlist = sorted(by_day.get(d) or [], key=lambda x: x[2], reverse=True)
            cut = max(10, int(len(dlist) * 0.20))
            for item in dlist[:cut]:
                top20_hits[item[0]] += 1

        # Today rankings: top 15% change_pct, top 15% amount
        n_today = len(today_list)
        top15_n = max(12, int(n_today * 0.15))
        pct_ranked = sorted(today_list, key=lambda x: x[2], reverse=True)
        amt_ranked = sorted(today_list, key=lambda x: x[3], reverse=True)
        top15_pct_codes = {x[0] for x in pct_ranked[:top15_n]}
        top15_amt_codes = {x[0] for x in amt_ranked[:top15_n]}
        total_concept_amt = sum(x[3] for x in today_list) or 1.0

        # Pre-filter candidate concepts: on weak days (median <= 0.5%), allow flat/slightly negative concepts
        # that carry strong limit-up ladders (e.g. 网络安全 6ZT / 锂电 5ZT) instead of dropping everything to 0 mainlines.
        weak_concept_day = bool(pct_ranked and pct_ranked[min(10, len(pct_ranked) - 1)][2] <= 0.5)
        min_chg_thr = -0.8 if weak_concept_day else 0.5
        cand_codes = list(dict.fromkeys(
            [x[0] for x in pct_ranked[:35] if x[2] > min_chg_thr]
            + ([x[0] for x in amt_ranked[:15] if x[2] > -1.0] if weak_concept_day else [])
        ))
        if not cand_codes:
            return [], "今日无明确主线（电风扇轮动）"

        # Load constituents matching BK code, full Chinese name, or suffix-trimmed name (e.g. '预制菜概念' -> '预制菜')
        lookup_keys_set: set[str] = set()
        name_to_codes: dict[str, list[str]] = defaultdict(list)
        for c in cand_codes:
            nm = code_names.get(c, c)
            aliases = {c, nm}
            for suffix in ("概念", "板块", "经济"):
                if nm.endswith(suffix) and len(nm) > len(suffix) + 1:
                    aliases.add(nm[:-len(suffix)])
            for al in aliases:
                lookup_keys_set.add(al)
                if c not in name_to_codes[al]:
                    name_to_codes[al].append(c)
        lookup_keys = sorted(lookup_keys_set)
        ph = ",".join(f":cc{i}" for i in range(len(lookup_keys)))
        const_rows = conn.execute(
            text(
                f"""
                SELECT m.concept_code, m.stock_code,
                       COALESCE(s.short_name, m.short_name, m.stock_code) AS short_name,
                       k.close, k.change_pct, k.amount,
                       COALESCE(s.main_net_inflow, 0) AS net_inflow,
                       COALESCE(s.change_5d, 0) AS chg_5d,
                       COALESCE(s.market_cap, 0) AS mcap
                  FROM si_concept_constituent_east m
                  JOIN sm_stock_kline k
                    ON k.stock_code = m.stock_code
                   AND k.trade_date = :d AND k.k_type = 1 AND k.adjust_type = 0
                  LEFT JOIN sm_stock_snapshot s ON s.stock_code = m.stock_code
                 WHERE m.concept_code IN ({ph})
                   AND k.close > 0
                """
            ),
            {"d": trade_date, **{f"cc{i}": c for i, c in enumerate(lookup_keys)}},
        ).fetchall()

        members_by_concept: dict[str, list[dict[str, Any]]] = defaultdict(list)
        seen_member: set[tuple[str, str]] = set()
        for cc, sc, sn, cl, pct, amt, net, c5, mcap in const_rows:
            sc_s = str(sc)
            if not sc_s.startswith(("00", "30", "60", "68")):
                continue
            if "ST" in str(sn or "").upper():
                continue
            p = _num(pct, 0.0) or 0.0
            row_obj = {
                "stock_code": sc_s,
                "stock_name": str(sn or sc_s),
                "close": round(float(cl or 0.0), 2),
                "change_pct": round(p, 2),
                "amount_yi": round(float(amt or 0.0) / 1e8, 2),
                "net_inflow_yi": round(float(net or 0.0) / 1e8, 2),
                "change_5d": round(float(c5 or 0.0), 2),
                "market_cap_yi": round(float(mcap or 0.0) / 1e8, 1),
                "is_limit_up": p >= (19.5 if sc_s.startswith(("30", "68")) else 9.5),
            }
            for target_code in name_to_codes.get(str(cc), [str(cc)]):
                if (target_code, sc_s) not in seen_member:
                    seen_member.add((target_code, sc_s))
                    members_by_concept[target_code].append(row_obj)

    today_map = {x[0]: x for x in today_list}
    catalyst_set = {str(t).strip() for t in catalyst_themes if str(t).strip()}
    qualified: list[dict[str, Any]] = []

    for code in cand_codes:
        _, name, chg_pct, amt = today_map[code]
        members = members_by_concept.get(code) or []
        zt_members = [m for m in members if m["is_limit_up"]]
        strong_members = [m for m in members if m["change_pct"] >= 5.0 and m["amount_yi"] >= 3.0]
        zt_cnt = len(zt_members)
        persist_5d = int(top20_hits.get(code, 0))
        net_flow = flow_map.get(code, flow_map.get(name, 0.0))
        has_catalyst = any(name in ct or ct in name for ct in catalyst_set)

        # Hard mainline criteria:
        # 1) Fund strength: top15% amount OR positive main inflow
        fund_ok = (code in top15_amt_codes) or (net_flow > 0)
        # 2) Money-making effect: top15% gain AND (>=2 limit-ups OR >=3 strong trend stocks),
        #    OR on weak days a strong >=3 limit-up ladder with top15% amount/gain concentration.
        effect_ok = (
            ((code in top15_pct_codes) and (zt_cnt >= 2 or len(strong_members) >= 3))
            or (weak_concept_day and zt_cnt >= 3 and (code in top15_pct_codes or code in top15_amt_codes))
        )
        # 3) Persistence: >=2 days in top 20% over 5d OR fresh P0/P1 catalyst OR strong ignition (>=3 ZT)
        persist_ok = (persist_5d >= 2) or has_catalyst or (zt_cnt >= 3)

        if not (fund_ok and effect_ok and persist_ok):
            continue

        # 20d crowding & recent trend for 4-stage lifecycle
        hist = sorted(by_code.get(code) or [], key=lambda x: x[0])
        hist_amts = [h[2] for h in hist]
        max_20d_amt = max(hist_amts) if hist_amts else amt
        crowding_high = max_20d_amt > 0 and amt >= max_20d_amt * 0.95
        cum_3d_pct = sum(h[1] for h in hist[-3:]) if hist else chg_pct
        prev_2d_neg = len(hist) >= 2 and hist[-1][1] < 0 and hist[-2][1] < 0

        if prev_2d_neg or (chg_pct < 0 and net_flow < 0):
            stage = "EBB"
        elif (crowding_high and zt_cnt >= 5) or cum_3d_pct >= 12.0:
            stage = "CLIMAX"
        elif persist_5d >= 2 and cum_3d_pct >= 3.0:
            stage = "FERMENT"
        else:
            stage = "START"

        # Pick 1-2 leaders (limit-up + top amount), 1-2 trend mid-caps (large amount + positive), 1-2 low catch-ups
        leaders = sorted(zt_members or strong_members, key=lambda m: (m["change_pct"], m["amount_yi"]), reverse=True)[:2]
        leader_codes = {m["stock_code"] for m in leaders}
        mid_caps = sorted(
            [m for m in members if m["stock_code"] not in leader_codes and m["amount_yi"] >= 8.0 and m["change_pct"] >= 2.0],
            key=lambda m: m["amount_yi"],
            reverse=True,
        )[:2]
        used_codes = leader_codes | {m["stock_code"] for m in mid_caps}
        low_catchups = sorted(
            [m for m in members if m["stock_code"] not in used_codes and 1.0 <= m["change_pct"] <= 6.5 and m["change_5d"] < 12.0 and m["amount_yi"] >= 1.5],
            key=lambda m: (m["net_inflow_yi"], m["change_pct"]),
            reverse=True,
        )[:2]

        # Item 6: Mainline divergence confirmation check
        # Requires >=2d persistence + net inflow + survived divergence (not pure 1-day pop) + leader & midcap echelon
        survived_divergence = bool(
            len(hist) >= 3 and any(h[1] <= 1.2 for h in hist[-4:-1]) and cum_3d_pct > 1.5
        )
        mainline_confirmed = bool(
            persist_5d >= 2
            and net_flow > 0
            and (survived_divergence or persist_5d >= 3)
            and len(leaders) >= 1
            and len(mid_caps) >= 1
            and stage in {"START", "FERMENT"}
        )
        confirmation_status = "CONFIRMED" if mainline_confirmed else "TENTATIVE"
        confirmation_label = "主线确立" if mainline_confirmed else "试探题材"
        if rotation_chaos and not mainline_confirmed and zt_cnt < 4:
            continue

        amt_share = amt * 100.0 / total_concept_amt
        score = round(
            chg_pct * 8.0 + zt_cnt * 6.0 + persist_5d * 5.0 + min(15.0, amt_share * 4.0)
            + (8.0 if has_catalyst else 0.0) + (6.0 if mainline_confirmed else 0.0),
            1,
        )
        qualified.append(
            {
                "concept_code": code,
                "name": name,
                "stage": stage,
                "stage_label": MAINLINE_STAGE_LABELS[stage],
                "confirmation_status": confirmation_status,
                "confirmation_label": confirmation_label,
                "score": score,
                "change_pct": round(chg_pct, 2),
                "cum_3d_pct": round(cum_3d_pct, 2),
                "amount_yi": round(amt / 1e8, 1),
                "amount_share_pct": round(amt_share, 2),
                "net_inflow_yi": round(net_flow / 1e8, 2),
                "limit_up_count": zt_cnt,
                "strong_count": len(strong_members),
                "persistence_5d": persist_5d,
                "crowding_high": crowding_high,
                "has_catalyst": has_catalyst,
                "member_codes": [m["stock_code"] for m in members],
                "leaders": leaders,
                "mid_caps": mid_caps,
                "low_catchups": low_catchups,
            }
        )

    qualified.sort(key=lambda m: (1 if m.get("confirmation_status") == "CONFIRMED" else 0, m["score"]), reverse=True)
    top3 = qualified[:3]
    if not top3:
        return [], "电风扇轮动 · 当前无主线" if rotation_chaos else "今日无明确主线（电风扇轮动）"
    summary = "、".join(f"{m['name']}({m['stage_label']}/{m['confirmation_label']})" for m in top3)
    return top3, summary


def _load_external_gate_summary(engine: Engine, *, trade_date: str | None = None) -> dict[str, Any]:
    try:
        from server.engine.solo_risk_guard import evaluate_external_market_gate
        cutoff = f"{str(trade_date)[:10]} 23:59:59" if trade_date else None
        with engine.connect() as conn:
            ext = evaluate_external_market_gate(conn, as_of_cutoff=cutoff)
        items = list(ext.get("items") or [])
        worst_chg = None
        worst_name = ""
        vix_spike = False
        for it in items:
            nm = str(it.get("name") or "")
            c = _num(it.get("change_pct"))
            if c is None:
                continue
            # VIX / volatility rising is bearish; dropping is bullish. Ignore FX/rates for equity drop check.
            if "VIX" in nm.upper() or "恐慌" in nm:
                if c >= 15.0:
                    vix_spike = True
                continue
            if any(skip in nm for skip in ("汇率", "美元", "人民币", "国债", "美债", "黄金", "原油")):
                continue
            if worst_chg is None or c < worst_chg:
                worst_chg = c
                worst_name = nm
        return {
            "label": str(ext.get("label") or ""),
            "tone": str(ext.get("tone") or "neutral"),
            "worst_name": worst_name,
            "worst_change_pct": _round2(worst_chg),
            "major_bearish_event": vix_spike,
            "items": items[:6],
        }
    except Exception:
        return {"label": "外盘暂缺", "tone": "neutral", "worst_name": "", "worst_change_pct": None, "major_bearish_event": False, "items": []}


def compute_market_trend_and_defensive_etfs(
    engine: Engine,
    trade_date: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Compute backward-looking 20d equal-weight market trend gate and all-weather defensive ETF picks.

    Strictly point-in-time (<= trade_date, zero look-ahead). Gracefully returns neutral / empty
    when history is short (e.g. minimal SQLite unit-test fixtures).
    """
    tds = _recent_trade_dates(engine, trade_date, limit=30)
    if not tds or trade_date not in tds:
        tds = sorted({*tds, trade_date})

    trend: dict[str, Any] = {
        "status": "INSUFFICIENT_HISTORY",
        "trade_date": trade_date,
        "above_ma20": None,
        "dist_ma20_pct": None,
        "bull_streak": 0,
        "bear_gate_active": False,
        "label": "趋势样本不足",
    }
    etf_alloc: dict[str, Any] = {
        "status": "UNAVAILABLE",
        "trade_date": trade_date,
        "mode": "CASH_DEFENSE",
        "disclaimer": "全天候防御配置参考（普通A股证券账户可直接买卖，仅供参考不自动下单）",
        "items": [],
        "summary": "",
    }

    with engine.connect() as conn:
        # 1. Equal-weight market median index vs MA20 (strictly <= trade_date)
        if len(tds) >= 20:
            try:
                rows = conn.execute(
                    text(
                        """
                        SELECT trade_date, change_pct
                          FROM sm_stock_kline
                         WHERE k_type = 1 AND adjust_type = 0
                           AND trade_date BETWEEN :s AND :e
                           AND close > 0
                        """
                    ),
                    {"s": tds[0], "e": trade_date},
                ).fetchall()
                by_d: dict[str, list[float]] = defaultdict(list)
                for d_v, pct_v in rows:
                    ds = str(d_v)[:10]
                    if pct_v is not None:
                        by_d[ds].append(float(pct_v))
                valid_days = [d for d in tds if len(by_d.get(d) or ()) >= 3]
                if len(valid_days) >= 20:
                    idx_series: list[float] = []
                    cur_idx = 100.0
                    for d in valid_days:
                        med = statistics.median(by_d[d])
                        cur_idx *= (1.0 + med / 100.0)
                        idx_series.append(cur_idx)
                    streak = 0
                    ma20_last = 100.0
                    for i in range(19, len(idx_series)):
                        ma20_i = sum(idx_series[i - 19 : i + 1]) / 20.0
                        if idx_series[i] >= ma20_i:
                            streak += 1
                        else:
                            streak = 0
                        ma20_last = ma20_i
                    idx_last = idx_series[-1]
                    dist_pct = (idx_last / ma20_last - 1.0) * 100.0 if ma20_last > 0 else 0.0
                    above = idx_last >= ma20_last
                    trend = {
                        "status": "READY",
                        "trade_date": trade_date,
                        "index_level": round(idx_last, 2),
                        "ma20_level": round(ma20_last, 2),
                        "above_ma20": above,
                        "dist_ma20_pct": round(dist_pct, 2),
                        "bull_streak": streak,
                        "bear_gate_active": not above,
                        "label": (
                            f"站稳20日线第 {streak} 天（{dist_pct:+.2f}%）"
                            if above
                            else f"处于20日线下方（{dist_pct:+.2f}% · 熊市防守）"
                        ),
                    }
            except Exception:
                pass

        # 2. All-Weather Defensive ETF Rotation (strictly <= trade_date, close > MA20 & ret20 > 0.5%)
        try:
            all_codes = [c for c, _, _ in DEFENSIVE_ETF_UNIVERSE] + [CASH_DEFENSE_ETF[0]]
            ph = ",".join(f":ec{i}" for i in range(len(all_codes)))
            s_etf = tds[0] if len(tds) >= 22 else (date.fromisoformat(trade_date) - timedelta(days=45)).isoformat()
            erows = conn.execute(
                text(
                    f"""
                    SELECT etf_code, short_name, trade_date, close, change_pct
                      FROM sm_etf_kline
                     WHERE k_type = 1 AND adjust_type = 0
                       AND etf_code IN ({ph})
                       AND trade_date BETWEEN :s AND :e
                       AND close > 0
                     ORDER BY etf_code, trade_date ASC
                    """
                ),
                {"s": s_etf, "e": trade_date, **{f"ec{i}": c for i, c in enumerate(all_codes)}},
            ).fetchall()
            meta_map = {c: (nm, role) for c, nm, role in (*DEFENSIVE_ETF_UNIVERSE, CASH_DEFENSE_ETF)}
            by_etf: dict[str, list[tuple[str, float, float]]] = defaultdict(list)
            db_names: dict[str, str] = {}
            for ec, sn, dt_v, cl_v, chg_v in erows:
                c = str(ec).strip().zfill(6)
                if sn:
                    db_names[c] = str(sn)
                by_etf[c].append((str(dt_v)[:10], float(cl_v), float(chg_v or 0.0)))

            scored: list[dict[str, Any]] = []
            for ec, fallback_nm, role in DEFENSIVE_ETF_UNIVERSE:
                bars = by_etf.get(ec) or []
                if len(bars) < 20:
                    continue
                closes = [b[1] for b in bars]
                chgs = [b[2] for b in bars[-20:]]
                cls_now = closes[-1]
                ma20_e = sum(closes[-20:]) / 20.0
                base_20 = closes[-21] if len(closes) >= 21 else closes[0]
                ret20 = ((cls_now / base_20) - 1.0) * 100.0 if base_20 > 0 else 0.0
                vol20 = statistics.pstdev(chgs) if len(chgs) >= 5 else 1.0
                if cls_now > ma20_e and ret20 > 0.5:
                    score_val = ret20 / max(0.35, vol20)
                    scored.append(
                        {
                            "code": ec,
                            "name": db_names.get(ec) or fallback_nm,
                            "role": role,
                            "close": round(cls_now, 3),
                            "change_pct": round(bars[-1][2], 2),
                            "ma20": round(ma20_e, 3),
                            "ret20_pct": round(ret20, 2),
                            "vol20_pct": round(vol20, 2),
                            "momentum_score": round(score_val, 2),
                            "above_ma20": True,
                        }
                    )
            scored.sort(key=lambda x: -x["momentum_score"])
            picks = scored[:2]
            if picks:
                w = round(100.0 / len(picks), 0)
                for p in picks:
                    p["suggested_weight_pct"] = int(w)
                summary = " / ".join(f"{p['code']} {p['name']}(20日{p['ret20_pct']:+.1f}%)" for p in picks)
                etf_alloc = {
                    "status": "READY",
                    "trade_date": trade_date,
                    "mode": "DEFENSIVE_ETF_ROTATION",
                    "disclaimer": "全天候防御配置参考（普通A股证券账户可直接买卖，仅供参考不自动下单）",
                    "items": picks,
                    "summary": f"站上20日线最强防御ETF：{summary}",
                }
            elif CASH_DEFENSE_ETF[0] in by_etf:
                c_bars = by_etf[CASH_DEFENSE_ETF[0]]
                c_cls = c_bars[-1][1]
                etf_alloc = {
                    "status": "READY",
                    "trade_date": trade_date,
                    "mode": "CASH_ETF",
                    "disclaimer": "全天候防御配置参考（普通A股证券账户可直接买卖，仅供参考不自动下单）",
                    "items": [
                        {
                            "code": CASH_DEFENSE_ETF[0],
                            "name": db_names.get(CASH_DEFENSE_ETF[0]) or CASH_DEFENSE_ETF[1],
                            "role": CASH_DEFENSE_ETF[2],
                            "close": round(c_cls, 3),
                            "change_pct": round(c_bars[-1][2], 2),
                            "ma20": round(c_cls, 3),
                            "ret20_pct": 0.1,
                            "vol20_pct": 0.05,
                            "momentum_score": 0.0,
                            "above_ma20": True,
                            "suggested_weight_pct": 100,
                        }
                    ],
                    "summary": "所有风险与防御ETF均弱于20日线，建议现金/511880 银华日利ETF防守",
                }
        except Exception:
            pass

    return trend, etf_alloc


def build_market_truth_snapshot(
    engine: Engine,
    trade_date: str | None = None,
    *,
    persist: bool = True,
    force: bool = False,
    catalyst_themes: Sequence[str] = (),
    auction_snapshot: Mapping[str, Any] | None = None,
    intraday_snapshot: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build (or load cached) unified MarketTruthSnapshot for ``trade_date``."""
    td = resolve_latest_trade_date(engine, trade_date)
    if not td:
        return {
            "schema": SCHEMA,
            "status": "UNAVAILABLE",
            "trade_date": "",
            "reason": "no_kline_data",
        }
    ready, block_reason = is_post_close_trade_date_ready(engine, td)
    if not ready:
        return {
            "schema": SCHEMA,
            "status": "UNAVAILABLE",
            "trade_date": td,
            "reason": block_reason,
        }

    history_doc = _kv_read(engine, TRUTH_DAILY_KEY) or {"schema": SCHEMA, "by_date": {}}
    by_date: dict[str, dict[str, Any]] = dict(history_doc.get("by_date") or {})
    if (
        not force
        and auction_snapshot is None
        and intraday_snapshot is None
        and td in by_date
        and by_date[td].get("schema") == SCHEMA
    ):
        cached_entry = by_date[td]
        stale_concept_msg = str(cached_entry.get("mainline_summary") or "")
        need_concept_refresh = False
        if not (cached_entry.get("mainlines") or []) and (
            "当日概念数据未更新" in stale_concept_msg or "概念行情暂缺" in stale_concept_msg
        ):
            try:
                with engine.connect() as conn:
                    has_ck = conn.execute(
                        text("SELECT 1 FROM sm_concept_east_kline WHERE trade_date = :d AND k_type = 1 LIMIT 1"),
                        {"d": td},
                    ).first()
                    need_concept_refresh = bool(has_ck)
            except Exception:
                need_concept_refresh = False
        if not need_concept_refresh:
            return cached_entry

    prior_dates = [d for d in sorted(by_date) if d < td]
    previous_truth = by_date[prior_dates[-1]] if prior_dates else None
    recent_metrics = [
        by_date[d]["metrics"]
        for d in prior_dates[-20:]
        if isinstance(by_date[d].get("metrics"), Mapping)
    ]

    metrics = collect_market_metrics(engine, td)
    market_trend_20d, defensive_etf_allocation = compute_market_trend_and_defensive_etfs(engine, td)
    style_switch_facts = compute_style_switch_facts(engine, td, metrics=metrics)
    mainlines, mainline_summary = compute_eastmoney_mainlines(
        engine,
        td,
        catalyst_themes=catalyst_themes,
        rotation_chaos=bool(style_switch_facts.get("rotation_chaos")),
    )
    sentiment = classify_sentiment_cycle(metrics, previous_truth=previous_truth, mainline_count=len(mainlines))
    ext_gate = _load_external_gate_summary(engine, trade_date=td)
    decision = derive_unified_market_decision(
        metrics,
        sentiment=sentiment,
        mainlines=mainlines,
        previous_truth=previous_truth,
        recent_metrics=recent_metrics,
        external_gate=ext_gate,
        auction_snapshot=auction_snapshot,
        intraday_snapshot=intraday_snapshot,
        style_switch_facts=style_switch_facts,
        market_trend_20d=market_trend_20d,
    )
    no_trade_gate = decision["no_trade_gate"]
    action_policy = decision["action_policy"]
    active_styles_info = decision["active_styles"]
    action_policy["rotation_chaos"] = bool(style_switch_facts.get("rotation_chaos"))
    action_policy["huddle_collapse"] = bool(style_switch_facts.get("huddle_collapse"))
    action_policy["market_median_pct"] = _num(metrics.get("return_median_pct"), 0.0) or 0.0

    observed_at = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    applicable_td = resolve_next_trade_date(engine, td)
    core_payload = {
        "schema": SCHEMA,
        "status": "READY",
        "trade_date": td,
        "close_trade_date": td,
        "applicable_trade_date": applicable_td,
        "observed_at": observed_at,
        "metrics": metrics,
        "market_mood_score": action_policy["market_mood_score"],
        "sentiment": sentiment,
        "action_policy": action_policy,
        "active_styles": active_styles_info,
        "style_switch_facts": style_switch_facts,
        "mainlines": mainlines,
        "mainline_summary": mainline_summary,
        "external_gate": ext_gate,
        "no_trade_gate": no_trade_gate,
        "market_trend_20d": market_trend_20d,
        "defensive_etf_allocation": defensive_etf_allocation,
    }
    core_payload["truth_hash"] = canonical_truth_hash(
        {
            "trade_date": td,
            "sentiment": sentiment["cycle"],
            "light": no_trade_gate["light"],
            "position_cap_pct": no_trade_gate["position_cap_pct"],
            "active_styles": active_styles_info["active_styles"],
            "frozen_lanes": no_trade_gate["frozen_lanes"],
            "rotation_chaos": bool(style_switch_facts.get("rotation_chaos")),
            "huddle_collapse": bool(style_switch_facts.get("huddle_collapse")),
            "mainlines": [(m["concept_code"], m["stage"]) for m in mainlines],
        }
    )

    if persist:
        by_date[td] = core_payload
        trimmed = {k: by_date[k] for k in sorted(by_date)[-MAX_HISTORY_DAYS:]}
        _kv_write(engine, TRUTH_DAILY_KEY, {"schema": SCHEMA, "updated_at": observed_at, "by_date": trimmed})
        if not trimmed or td >= max(trimmed):
            _kv_write(engine, TRUTH_LATEST_KEY, core_payload)

    return core_payload


def load_market_truth(engine: Engine, trade_date: str | None = None, *, auto_build: bool = True) -> dict[str, Any]:
    """Read persisted MarketTruthSnapshot (<5ms) or build on demand (blocks unclosed pre-15:00 today)."""
    current = _now_shanghai()
    today_str = current.date().isoformat()
    before_close = current.time() < datetime_time(15, 0)

    def _is_valid_closed_entry(doc: Any) -> bool:
        if not isinstance(doc, dict) or doc.get("status") != "READY":
            return False
        if doc.get("schema") and doc.get("schema") != SCHEMA:
            return False
        d = str(doc.get("trade_date") or "")[:10]
        if not d:
            return False
        if d > today_str or (d == today_str and before_close):
            return False
        return True

    req_d = str(trade_date or "").strip()[:10]
    if req_d and (req_d > today_str or (req_d == today_str and before_close)):
        req_d = ""  # Fall back to latest valid closed session instead of unclosed today

    def _hydrate_dates(doc: dict[str, Any]) -> dict[str, Any]:
        td_v = str(doc.get("trade_date") or "")[:10]
        if td_v:
            if not doc.get("close_trade_date"):
                doc["close_trade_date"] = td_v
            if not doc.get("applicable_trade_date"):
                doc["applicable_trade_date"] = resolve_next_trade_date(engine, td_v)
            if not isinstance(doc.get("market_trend_20d"), dict) or not isinstance(doc.get("defensive_etf_allocation"), dict):
                try:
                    t20, detf = compute_market_trend_and_defensive_etfs(engine, td_v)
                    doc.setdefault("market_trend_20d", t20)
                    doc.setdefault("defensive_etf_allocation", detf)
                except Exception:
                    pass
        return doc

    if not req_d:
        expected_td = resolve_latest_trade_date(engine, now=current)
        latest = _kv_read(engine, TRUTH_LATEST_KEY)
        if _is_valid_closed_entry(latest) and (not expected_td or str(latest.get("trade_date") or "")[:10] >= expected_td):
            return _hydrate_dates(latest)
        hist = _kv_read(engine, TRUTH_DAILY_KEY) or {}
        by_date = hist.get("by_date") or {}
        for d in sorted(by_date, reverse=True):
            cand = by_date.get(d)
            if _is_valid_closed_entry(cand) and (not expected_td or d >= expected_td):
                hydrated = _hydrate_dates(cand)
                try:
                    _kv_write(engine, TRUTH_LATEST_KEY, hydrated, updated_by="market_truth_sync")
                except Exception:
                    pass
                return hydrated
    else:
        hist = _kv_read(engine, TRUTH_DAILY_KEY) or {}
        hit = (hist.get("by_date") or {}).get(req_d)
        if _is_valid_closed_entry(hit):
            return _hydrate_dates(hit)
    if auto_build:
        return build_market_truth_snapshot(engine, trade_date=req_d or None, persist=True)
    return {"schema": SCHEMA, "status": "UNAVAILABLE", "trade_date": req_d}
