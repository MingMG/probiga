# -*- coding: utf-8 -*-
"""Intraday and post-close WeCom alerts for Day-1 theme ignition and bottom volume probes.

Reuses the existing ``st_intraday_alert_state`` deduplication table and WeCom
``intraday`` webhook channel without introducing any schema changes or new
scheduler tasks. All outputs are observation candidates only (never automated
orders).
"""
from __future__ import annotations

from collections import defaultdict
from contextlib import nullcontext
from datetime import date, datetime, timedelta
import hashlib
import json
import logging
import math
import re
import threading
from typing import Any, Callable, Mapping, Sequence
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from integrations.wecom.delivery import deliver_markdown
from server.common.config import get_wecom_webhook
from server.common.mysql_lock import mysql_named_lock
from server.engine.pattern_screener import (
    _A_SHARE_RE,
    _detect_concept_bursts,
    _is_st_name,
    _limit_up_threshold,
    _load_kline_history_chunked,
    _load_short_names,
    _load_sw_l2_map,
    _load_ths_concept_map,
    _recent_trade_dates,
    _safe_float,
    _sql_in,
    scan_bottom_volume_probe,
    scan_theme_ignition_relay,
)

LOGGER = logging.getLogger(__name__)
CN_TZ = ZoneInfo("Asia/Shanghai")
STATE_TABLE = "st_intraday_alert_state"
PATTERN_ALERT_LOCK_NAME = "probiga:pattern_theme_alert_dispatch"
_PATTERN_ALERT_DISPATCH_LOCK = threading.Lock()

EVENT_PREMARKET_START_MINUTE = 9 * 60 + 8
EVENT_PREMARKET_END_MINUTE = 9 * 60 + 29
MORNING_MAINLINE_OPEN_START_MINUTE = 9 * 60 + 26
MORNING_MAINLINE_OPEN_END_MINUTE = 9 * 60 + 42
INTRADAY_START_MINUTE = 9 * 60 + 33
INTRADAY_END_MINUTE = 15 * 60
CLOSE_WINDOW_START_MINUTE = 15 * 60 + 1
CLOSE_WINDOW_END_MINUTE = 15 * 60 + 10
INTRADAY_SCAN_INTERVAL_MINUTES = 5
THEME_ESCALATION_COOLDOWN_MINUTES = 60
THEME_ESCALATION_MIN_DELTA = 3
INTRADAY_THEME_PER_TICK_CAP = 2
INTRADAY_THEME_DAILY_CAP = 6
DEFAULT_MIN_SNAPSHOT_ROWS = 3000

EVENT_TYPE_TICK = "PATTERN_ALERT_TICK"
EVENT_TYPE_THEME_IGNITE = "PATTERN_THEME_IGNITE"
EVENT_TYPE_BOTTOM_PROBE = "PATTERN_BOTTOM_PROBE"
EVENT_TYPE_CLOSE_SUMMARY = "PATTERN_CLOSE_SUMMARY"
EVENT_TYPE_EVENT_PREMARKET = "PATTERN_EVENT_PREMARKET"
EVENT_TYPE_PREV_MAINLINE_OPEN = "PATTERN_PREV_MAINLINE_OPEN"

_EVENT_EDITORIAL_TRIGGERS = ("电报解读", "九点特供")
_EVENT_HIGH_TRIGGERS = (
    "电报解读", "九点特供", "IPO", "提交上市", "上市文件", "上市申请",
    "估值", "参股", "重大突破", "重磅发布", "断供", "停产",
)
_EVENT_STD_TRIGGERS = (
    "上市", "并购", "重组", "涨价", "提价", "开源", "首发", "量产", "获批",
    "中标", "签单", "大单", "暴涨", "飙升", "大涨", "翻倍", "超预期",
    "重磅", "战略合作", "纳入", "补贴", "政策", "规划", "订单",
)
_EVENT_NEGATIVE_TITLE_TOKENS = (
    "立案", "调查", "退市", "暴雷", "减持", "处罚", "违规",
    "跌停", "暴跌", "大跌", "业绩预亏", "亏损",
)
_EVENT_ROUNDUP_TITLE_TOKENS = (
    "新闻精选", "早报", "晚报", "盘前必读", "投资避雷针", "主题前瞻", "一周回顾", "每日复盘",
)
_SHORT_ASCII_CONCEPT_ALLOWLIST = frozenset({"cpo", "hbm", "aidc", "evtol", "bci"})
_GENERIC_EVENT_CONCEPT_TOKENS = frozenset({
    "人工智能", "新能源", "新能源汽车", "数字经济", "电子信息", "先进制造",
    "国产替代", "自主可控", "智能制造", "互联网", "云计算", "大数据",
    "消费电子", "半导体", "新能源车", "汽车电子", "信息技术", "绿色电力",
    "网络安全", "物联网", "锂电池", "英伟达", "特斯拉", "比亚迪",
})


def _china_now() -> datetime:
    return datetime.now(CN_TZ).replace(tzinfo=None)


def _as_naive_cn(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except (TypeError, ValueError):
            return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(CN_TZ).replace(tzinfo=None)
    return parsed


def _elapsed_trading_minutes(dt: datetime) -> int:
    minute = dt.hour * 60 + dt.minute
    if minute <= 9 * 60 + 30:
        return 1
    if minute <= 11 * 60 + 30:
        return max(1, minute - (9 * 60 + 30))
    if minute < 13 * 60:
        return 120
    if minute <= 15 * 60:
        return min(240, 120 + (minute - 13 * 60))
    return 240


def _tencent_symbol(code: str) -> str:
    c = str(code or "").strip().zfill(6)
    if c.startswith(("6", "90")):
        return f"sh{c}"
    if c.startswith(("8", "4", "92")):
        return f"bj{c}"
    return f"sz{c}"


def fetch_tencent_stock_ohlc(
    codes: Sequence[str],
    *,
    trade_date: str,
    timeout: float = 6.0,
    allow_auction: bool = False,
) -> dict[str, dict[str, Any]]:
    """Fetch exact intraday/closing OHLC for a small shortlist via Tencent qt API."""
    clean = sorted({str(c or "").strip().zfill(6) for c in codes if _A_SHARE_RE.fullmatch(str(c or "").strip().zfill(6))})
    if not clean:
        return {}
    expected_ymd = str(trade_date or "").replace("-", "")[:8]
    out: dict[str, dict[str, Any]] = {}
    batch_size = 60
    with httpx.Client(timeout=timeout, trust_env=False) as client:
        for i in range(0, len(clean), batch_size):
            chunk = clean[i : i + batch_size]
            sym_to_code = {_tencent_symbol(c): c for c in chunk}
            url = "https://qt.gtimg.cn/q=" + ",".join(sym_to_code.keys())
            try:
                resp = client.get(
                    url,
                    headers={"Referer": "https://gu.qq.com/", "User-Agent": "Mozilla/5.0"},
                )
                resp.raise_for_status()
                body = resp.content.decode("gb18030", errors="replace")
            except Exception as exc:
                LOGGER.warning("tencent batch quote failed: %s", type(exc).__name__)
                continue
            for line in body.splitlines():
                match = re.match(r'v_([a-z]{2}\d{6})="(.*)";?$', line.strip())
                if not match:
                    continue
                code = sym_to_code.get(match.group(1))
                if not code:
                    continue
                parts = match.group(2).split("~")
                if len(parts) < 39:
                    continue
                ts_raw = str(parts[30] or "").strip()
                if expected_ymd and not ts_raw.startswith(expected_ymd):
                    continue
                close_px = _safe_float(parts[3], -1.0)
                pre_close = _safe_float(parts[4], -1.0)
                open_px = _safe_float(parts[5], -1.0)
                change_pct = _safe_float(parts[32], float("nan"))
                high_px = _safe_float(parts[33], -1.0)
                low_px = _safe_float(parts[34], -1.0)
                vol_hands = _safe_float(parts[36], -1.0)
                amt_wan = _safe_float(parts[37], -1.0)
                turnover = _safe_float(parts[38], -1.0)
                if close_px <= 0 or open_px <= 0 or not math.isfinite(change_pct):
                    continue
                if high_px <= 0:
                    if not allow_auction:
                        continue
                    high_px = max(open_px, close_px)
                out[code] = {
                    "stock_code": code,
                    "short_name": str(parts[1] or "").strip(),
                    "open": open_px,
                    "high": high_px,
                    "low": low_px if low_px > 0 else min(open_px, close_px),
                    "close": close_px,
                    "pre_close": pre_close if pre_close > 0 else None,
                    "change_pct": change_pct,
                    "volume": vol_hands * 100.0 if vol_hands >= 0 else 0.0,
                    "amount": amt_wan * 10_000.0 if amt_wan >= 0 else 0.0,
                    "turnover_ratio": turnover if turnover >= 0 else None,
                    "source": "tencent_qt",
                }
    return out


def _load_minute_ohlc_fallback(
    main_engine: Engine,
    codes: Sequence[str],
    *,
    trade_date: str,
) -> dict[str, dict[str, Any]]:
    clean = [str(c).strip().zfill(6) for c in codes if c]
    if not clean:
        return {}
    try:
        day_start = datetime.fromisoformat(trade_date)
    except ValueError:
        return {}
    day_end = day_start + timedelta(days=1)
    ph, params = _sql_in("mn", clean)
    params.update({"t0": day_start, "t1": day_end})
    try:
        with main_engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"SELECT /*+ MAX_EXECUTION_TIME(2500) */ stock_code, trade_time, price, volume, amount "
                    f"FROM sm_stock_minute WHERE stock_code IN ({ph}) "
                    f"AND trade_time >= :t0 AND trade_time < :t1 "
                    f"ORDER BY stock_code, trade_time ASC"
                ),
                params,
            ).mappings().all()
    except Exception:
        return {}
    grouped: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[str(row["stock_code"]).strip().zfill(6)].append(row)
    out: dict[str, dict[str, Any]] = {}
    for code, bars in grouped.items():
        prices = [_safe_float(b.get("price"), -1.0) for b in bars]
        prices = [p for p in prices if p > 0]
        if not prices:
            continue
        out[code] = {
            "stock_code": code,
            "open": prices[0],
            "high": max(prices),
            "low": min(prices),
            "close": prices[-1],
            "source": "sm_stock_minute",
        }
    return out


def _load_today_current_snapshot(
    current_engine: Engine,
    *,
    trade_date: str,
    min_rows: int = DEFAULT_MIN_SNAPSHOT_ROWS,
    require_close_bell: bool = False,
) -> tuple[dict[str, dict[str, Any]], datetime | None]:
    day_start = datetime.fromisoformat(trade_date)
    day_end = day_start + timedelta(days=1)
    with current_engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT stock_code, short_name, price, change_pct, volume, amount, snapshot_at "
                "FROM sm_stock_current "
                "WHERE price > 0 AND snapshot_at >= :t0 AND snapshot_at < :t1"
            ),
            {"t0": day_start, "t1": day_end},
        ).mappings().all()

    by_code: dict[str, dict[str, Any]] = {}
    latest_snap: datetime | None = None
    for row in rows:
        code = str(row.get("stock_code") or "").strip().zfill(6)
        if not _A_SHARE_RE.fullmatch(code):
            continue
        price = _safe_float(row.get("price"), -1.0)
        chg = _safe_float(row.get("change_pct"), float("nan"))
        amt = _safe_float(row.get("amount"), -1.0)
        vol = _safe_float(row.get("volume"), 0.0)
        if price <= 0 or not math.isfinite(chg) or abs(chg) > 100 or amt < 0:
            continue
        snap_dt = _as_naive_cn(row.get("snapshot_at"))
        if snap_dt is not None and (latest_snap is None or snap_dt > latest_snap):
            latest_snap = snap_dt
        by_code[code] = {
            "stock_code": code,
            "short_name": str(row.get("short_name") or "").strip(),
            "price": price,
            "close": price,
            "change_pct": chg,
            "volume": vol,
            "amount": amt,
            "snapshot_at": snap_dt,
        }
    if len(by_code) < min_rows:
        return {}, latest_snap
    if require_close_bell:
        close_cutoff = day_start.replace(hour=14, minute=58, second=0)
        if latest_snap is None or latest_snap < close_cutoff:
            return {}, latest_snap
    return by_code, latest_snap


def _has_today_kline_rows(main_engine: Engine, trade_date: str, *, min_rows: int) -> bool:
    try:
        with main_engine.connect() as conn:
            cnt = conn.execute(
                text(
                    "SELECT COUNT(*) FROM sm_stock_kline "
                    "WHERE trade_date = :d AND k_type = 1 AND adjust_type = 0"
                ),
                {"d": trade_date},
            ).scalar()
        return int(cnt or 0) >= min_rows
    except Exception:
        return False


def _detect_live_theme_signals(
    main_engine: Engine,
    live_rows: Mapping[str, Mapping[str, Any]],
    *,
    trade_date: str,
    elapsed_ratio: float,
    include_relay: bool = False,
    min_theme_members: int = 3,
    min_theme_amount_yi: float = 30.0,
    min_stock_amount_yi: float = 5.0,
    catalyzed_concepts: Sequence[str] = (),
) -> dict[str, Any]:
    """Detect newly ignited Day-1 themes (and optional Day-2/3 relay candidates) from live quotes."""
    prev_cutoff = (date.fromisoformat(trade_date) - timedelta(days=1)).isoformat()
    prev_dates = _recent_trade_dates(main_engine, prev_cutoff, 2)
    if len(prev_dates) < 2:
        return {"day1_new_themes": [], "relay_candidates": [], "prev_dates": prev_dates}
    d1, d2 = prev_dates[0], prev_dates[1]

    with main_engine.connect() as conn:
        k_prev = conn.execute(
            text(
                "SELECT trade_date, stock_code, open, high, low, close, change_pct, amount "
                "FROM sm_stock_kline "
                "WHERE trade_date IN (:d1, :d2) AND k_type = 1 AND adjust_type = 0"
            ),
            {"d1": d1, "d2": d2},
        ).mappings().all()

    names = _load_short_names(main_engine)
    sw_map = _load_sw_l2_map(main_engine)
    concept_to_codes, code_to_concepts = _load_ths_concept_map(main_engine)
    by_day: dict[str, dict[str, dict[str, Any]]] = {d1: {}, d2: {}}
    for row in k_prev:
        td = str(row["trade_date"])[:10]
        code = str(row["stock_code"] or "").strip().zfill(6)
        if td in by_day and _A_SHARE_RE.fullmatch(code):
            by_day[td][code] = dict(row)

    eod_stock_amt = min_stock_amount_yi * 1e8
    eod_theme_amt = min_theme_amount_yi * 1e8
    prev_active: dict[str, dict[str, Any]] = {}
    for prev_day in (d1, d2):
        grouped: dict[str, list[tuple[str, float, float]]] = defaultdict(list)
        strong_prev: dict[str, dict[str, Any]] = {}
        for code, r in by_day[prev_day].items():
            name = names.get(code) or code
            if _is_st_name(name):
                continue
            chg = _safe_float(r.get("change_pct"))
            amt = _safe_float(r.get("amount"))
            if chg >= 5.0 and amt >= eod_stock_amt:
                ind = sw_map.get(code)
                if ind:
                    grouped[ind].append((code, chg, amt))
                strong_prev[code] = {
                    "stock_code": code,
                    "change_pct": chg,
                    "amount": amt,
                    "limit_up_locked": chg >= _limit_up_threshold(code),
                }
        for ind, vals in grouped.items():
            total_amt = sum(v[2] for v in vals)
            if len(vals) >= min_theme_members and total_amt >= eod_theme_amt:
                existing = prev_active.get(ind)
                if not existing or len(vals) > existing["strong_count"]:
                    prev_active[ind] = {
                        "theme_name": ind,
                        "theme_kind": "industry",
                        "ignite_date": prev_day,
                        "strong_count": len(vals),
                        "total_amount_yi": round(total_amt / 1e8, 1),
                    }
        for tname, cinfo in _detect_concept_bursts(
            strong_prev,
            concept_to_codes,
            sw_map,
            min_theme_members=min_theme_members,
            min_theme_amt=eod_theme_amt,
            dedup_overlap=False,
        ).items():
            existing = prev_active.get(tname)
            if not existing or cinfo["strong_count"] > existing["strong_count"]:
                prev_active[tname] = {
                    "theme_name": tname,
                    "theme_kind": "concept",
                    "concept_name": cinfo["concept_name"],
                    "ignite_date": prev_day,
                    "strong_count": cinfo["strong_count"],
                    "limit_up_count": cinfo["limit_up_count"],
                    "total_amount_yi": round(cinfo["total_amt"] / 1e8, 1),
                }

    ratio = max(0.25, min(1.0, float(elapsed_ratio)))
    live_stock_amt = max(1.5e8, eod_stock_amt * ratio)
    live_theme_amt = max(10.0e8, eod_theme_amt * ratio)

    today_grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    today_strong_map: dict[str, dict[str, Any]] = {}
    for code, r in live_rows.items():
        name = str(r.get("short_name") or names.get(code) or code)
        if _is_st_name(name):
            continue
        chg = _safe_float(r.get("change_pct"))
        amt = _safe_float(r.get("amount"))
        if chg >= 5.0 and amt >= live_stock_amt:
            member_item = {
                "stock_code": code,
                "short_name": name,
                "price": round(_safe_float(r.get("price")), 2),
                "change_pct": round(chg, 2),
                "amount": amt,
                "amount_yi": round(amt / 1e8, 1),
                "limit_up_locked": chg >= _limit_up_threshold(code),
            }
            today_strong_map[code] = member_item
            ind = sw_map.get(code)
            if ind:
                today_grouped[ind].append(member_item)

    day1_new_themes: list[dict[str, Any]] = []
    for ind, members in today_grouped.items():
        if ind in prev_active:
            continue
        total_amt = sum(m["amount"] for m in members)
        lu_cnt = sum(1 for m in members if m.get("limit_up_locked"))
        max_chg = max((m["change_pct"] for m in members), default=0.0)
        # De-noise weak 3-stock +5.x% bounces: require a >=9.5% leader, >=1 board seal, or broad 5+ stock surge.
        has_conviction = (
            lu_cnt >= 1
            or max_chg >= 9.5
            or (len(members) >= 5 and total_amt >= live_theme_amt * 1.5)
        )
        if len(members) >= min_theme_members and total_amt >= live_theme_amt and has_conviction:
            leaders = sorted(members, key=lambda x: (-int(bool(x.get("limit_up_locked"))), -x["amount"], -x["change_pct"]))[:4]
            day1_new_themes.append(
                {
                    "theme_name": ind,
                    "theme_kind": "industry",
                    "ignite_date": trade_date,
                    "limit_up_count": lu_cnt,
                    "strong_count": len(members),
                    "total_amount_yi": round(total_amt / 1e8, 1),
                    "leaders": leaders,
                }
            )

    catalyzed_set = {str(c or "").strip() for c in catalyzed_concepts if str(c or "").strip()}
    concept_today = _detect_concept_bursts(
        today_strong_map,
        concept_to_codes,
        sw_map,
        min_theme_members=min_theme_members,
        min_theme_amt=live_theme_amt,
        dedup_overlap=True,
    )
    concept_added = 0
    for tname, cinfo in concept_today.items():
        cname = cinfo["concept_name"]
        is_catalyzed = cname in catalyzed_set
        prev_info = prev_active.get(tname)
        if prev_info is not None:
            prev_lu = int(prev_info.get("limit_up_count") or 0)
            # Re-allow a broad concept when an overnight catalyst confirms live OR limit-ups jump sharply.
            lu_jump = cinfo["limit_up_count"] >= max(4, prev_lu + 2)
            if not (is_catalyzed or lu_jump):
                continue
        else:
            # De-noise weak un-catalyzed concept noise: require >=2 limit-ups across >=2 industries or 5+ strong with a board.
            concept_conv = (
                is_catalyzed
                or (cinfo["limit_up_count"] >= 2 and cinfo["distinct_industry_count"] >= 2)
                or (cinfo["strong_count"] >= 5 and cinfo["limit_up_count"] >= 1)
            )
            if not concept_conv:
                continue
        leaders = sorted(cinfo["hits"], key=lambda x: (-int(bool(x["limit_up_locked"])), -x["amount"], -x["change_pct"]))[:4]
        day1_new_themes.append(
            {
                "theme_name": tname,
                "theme_kind": "concept",
                "concept_name": cname,
                "catalyzed": is_catalyzed,
                "distinct_industry_count": cinfo["distinct_industry_count"],
                "limit_up_count": cinfo["limit_up_count"],
                "ignite_date": trade_date,
                "strong_count": cinfo["strong_count"],
                "total_amount_yi": round(cinfo["total_amt"] / 1e8, 1),
                "leaders": leaders,
            }
        )
        concept_added += 1
        if concept_added >= 2:
            break
    day1_new_themes.sort(
        key=lambda x: (
            -int(bool(x.get("catalyzed"))),
            -int(x.get("limit_up_count") or 0),
            -x["strong_count"],
            -x["total_amount_yi"],
            x["theme_name"],
        )
    )

    relay_candidates: list[dict[str, Any]] = []
    if include_relay and prev_active:
        for code, r0 in live_rows.items():
            ind = sw_map.get(code)
            matched_theme = ind if (ind and ind in prev_active) else None
            if matched_theme is None and code_to_concepts:
                c_matches = [
                    f"概念·{cname}"
                    for cname in code_to_concepts.get(code, ())
                    if f"概念·{cname}" in prev_active
                ]
                if c_matches:
                    matched_theme = max(
                        c_matches,
                        key=lambda t: (prev_active[t]["strong_count"], prev_active[t]["total_amount_yi"]),
                    )
            if not matched_theme:
                continue
            name = str(r0.get("short_name") or names.get(code) or code)
            if _is_st_name(name):
                continue
            strong_ref = None
            for rp in (by_day[d1].get(code), by_day[d2].get(code)):
                if rp and _safe_float(rp.get("change_pct")) >= 5.0 and _safe_float(rp.get("amount")) >= eod_stock_amt:
                    strong_ref = rp
                    break
            if strong_ref is None:
                continue
            chg0 = _safe_float(r0.get("change_pct"))
            amt0 = _safe_float(r0.get("amount"))
            c0 = _safe_float(r0.get("price"))
            if amt0 < live_stock_amt or c0 <= 0:
                continue
            if chg0 >= _limit_up_threshold(code) or not (-5.5 <= chg0 <= 6.5):
                continue
            ref_mid = (_safe_float(strong_ref.get("open")) + _safe_float(strong_ref.get("close"))) / 2.0
            if ref_mid > 0 and c0 < ref_mid * 0.96:
                continue
            tinfo = prev_active[matched_theme]
            invalidation = round(max(ref_mid * 0.97, c0 * 0.94), 2)
            confirm_low = round(min(c0, max(ref_mid, c0 * 0.985)), 2)
            confirm_high = round(c0 * 1.015, 2)
            relay_candidates.append(
                {
                    "stock_code": code,
                    "short_name": name,
                    "theme_name": matched_theme,
                    "theme_role": "次日分歧接力",
                    "theme_ignite_date": tinfo["ignite_date"],
                    "theme_strong_count": tinfo["strong_count"],
                    "theme_total_amount_yi": tinfo["total_amount_yi"],
                    "price": round(c0, 2),
                    "change_pct": round(chg0, 2),
                    "amount": amt0,
                    "amount_yi": round(amt0 / 1e8, 1),
                    "confirm_zone": f"{confirm_low:.2f}~{confirm_high:.2f}",
                    "invalidation_price": invalidation,
                }
            )
        relay_candidates.sort(key=lambda x: (-x["amount"], x["stock_code"]))

    return {
        "day1_new_themes": day1_new_themes[:6],
        "relay_candidates": relay_candidates[:6],
        "prev_dates": prev_dates,
    }


def _detect_live_bottom_probes(
    main_engine: Engine,
    live_rows: Mapping[str, Mapping[str, Any]],
    *,
    trade_date: str,
    phase: str,
    quote_fetcher: Callable[..., dict[str, dict[str, Any]]] | None = None,
    min_prev_change: float = 5.0,
    vol_boost: float = 1.5,
    min_upper_shadow_pct: float = 2.5,
) -> list[dict[str, Any]]:
    """Fast live bottom-volume-probe detector using T-1 kline shortlist + live OHLC."""
    prev_cutoff = (date.fromisoformat(trade_date) - timedelta(days=1)).isoformat()
    prev_dates = _recent_trade_dates(main_engine, prev_cutoff, 1)
    if not prev_dates:
        return []
    d1 = prev_dates[0]

    with main_engine.connect() as conn:
        k1_rows = conn.execute(
            text(
                "SELECT stock_code, open, high, low, close, change_pct, volume, amount "
                "FROM sm_stock_kline "
                "WHERE trade_date = :d1 AND k_type = 1 AND adjust_type = 0 AND change_pct >= :min_chg"
            ),
            {"d1": d1, "min_chg": min_prev_change},
        ).mappings().all()

    names = _load_short_names(main_engine)
    amt_ratio_min = 1.20 if phase == "intraday" else 1.30
    probe_vol_ratio_min = 1.25 if phase == "intraday" else 1.30

    shortlist: dict[str, tuple[str, dict[str, Any], Mapping[str, Any]]] = {}
    for r1 in k1_rows:
        code = str(r1.get("stock_code") or "").strip().zfill(6)
        if not _A_SHARE_RE.fullmatch(code):
            continue
        live = live_rows.get(code)
        if not live:
            continue
        name = str(live.get("short_name") or names.get(code) or code)
        if _is_st_name(name):
            continue
        o1, c1 = _safe_float(r1.get("open")), _safe_float(r1.get("close"))
        v1, a1 = _safe_float(r1.get("volume")), _safe_float(r1.get("amount"))
        c0, a0 = _safe_float(live.get("price")), _safe_float(live.get("amount"))
        if c1 <= 0 or c1 <= o1 or v1 <= 0 or a1 <= 0 or c0 <= 0 or a0 <= 0:
            continue
        if c0 < (o1 + c1) / 2.0:
            continue
        if a0 < a1 * amt_ratio_min:
            continue
        shortlist[code] = (name, dict(r1), live)

    if not shortlist:
        return []

    fetcher = quote_fetcher or fetch_tencent_stock_ohlc
    ohlc_map = fetcher(list(shortlist.keys()), trade_date=trade_date)
    missing_codes = [c for c in shortlist if c not in ohlc_map]
    if missing_codes:
        minute_fb = _load_minute_ohlc_fallback(main_engine, missing_codes, trade_date=trade_date)
        for c, fb in minute_fb.items():
            live = shortlist[c][2]
            merged = dict(fb)
            merged.setdefault("change_pct", _safe_float(live.get("change_pct")))
            merged.setdefault("amount", _safe_float(live.get("amount")))
            merged.setdefault("volume", _safe_float(live.get("volume")) * 100.0)
            ohlc_map[c] = merged

    shadow_candidates: list[tuple[str, str, dict[str, Any], dict[str, Any]]] = []
    for code, (name, r1, live) in shortlist.items():
        q0 = ohlc_map.get(code)
        if not q0:
            continue
        o1, c1, v1, a1 = (
            _safe_float(r1.get("open")),
            _safe_float(r1.get("close")),
            _safe_float(r1.get("volume")),
            _safe_float(r1.get("amount")),
        )
        o0 = _safe_float(q0.get("open"))
        h0 = _safe_float(q0.get("high"))
        l0 = _safe_float(q0.get("low"), min(o0, _safe_float(q0.get("close"))))
        c0 = _safe_float(q0.get("close"), _safe_float(live.get("price")))
        a0 = _safe_float(q0.get("amount"), _safe_float(live.get("amount")))
        v0_shares = _safe_float(q0.get("volume"), 0.0)
        if v0_shares <= 0 and c0 > 0 and a0 > 0:
            v0_shares = a0 / c0
        # Guard against hands vs shares unit mismatch between live quote and kline.
        if c0 > 0 and a0 > 0 and v0_shares > 0:
            implied_px = a0 / v0_shares
            if implied_px > c0 * 20.0:
                v0_shares *= 100.0
        vol_ratio = (v0_shares / v1) if (v1 > 0 and v0_shares > 0) else (a0 / a1 if a1 > 0 else 0.0)
        if c0 <= 0 or o0 <= 0 or h0 <= 0 or vol_ratio < probe_vol_ratio_min:
            continue
        if c0 < (o1 + c1) / 2.0:
            continue
        upper0 = h0 - max(o0, c0)
        body0 = abs(c0 - o0)
        if upper0 / c0 < (min_upper_shadow_pct / 100.0):
            continue
        if upper0 < max(body0 * 0.8, c0 * 0.015):
            continue
        q0_norm = {
            "open": o0,
            "high": h0,
            "low": l0,
            "close": c0,
            "change_pct": _safe_float(q0.get("change_pct"), _safe_float(live.get("change_pct"))),
            "volume": v0_shares,
            "amount": a0,
            "vol_ratio": vol_ratio,
        }
        shadow_candidates.append((code, name, q0_norm, r1))

    if not shadow_candidates:
        return []

    shadow_candidates.sort(key=lambda x: (x[2]["vol_ratio"] * x[2]["amount"]), reverse=True)
    shadow_candidates = shadow_candidates[:20]

    cand_codes = [x[0] for x in shadow_candidates]
    start_date = (date.fromisoformat(d1) - timedelta(days=190)).isoformat()
    by_code = _load_kline_history_chunked(main_engine, cand_codes, start_date, d1, chunk_size=3, max_exec_ms=12000)

    sw_map = _load_sw_l2_map(main_engine)
    matched: list[dict[str, Any]] = []
    for code, name, q0, r1 in shadow_candidates:
        prev_bars = by_code.get(code) or []
        if len(prev_bars) < 61:
            continue
        bars = [q0] + prev_bars
        closes = [_safe_float(x["close"]) for x in bars]
        lows = [_safe_float(x["low"]) for x in bars]
        vols = [_safe_float(x["volume"]) for x in bars]

        ma5_1 = sum(closes[1:6]) / 5.0
        ma10_1 = sum(closes[1:11]) / 10.0
        ma20_1 = sum(closes[1:21]) / 20.0
        ma30_1 = sum(closes[1:31]) / 30.0
        ma60_1 = sum(closes[1:61]) / 60.0
        ma20_2 = sum(closes[2:22]) / 20.0
        ma60_2 = sum(closes[2:62]) / 60.0
        ma120_0 = sum(closes[0:120]) / 120.0 if len(closes) >= 120 else None

        low_15 = min(lows[1 : min(16, len(lows))])
        low_60 = min(lows[1 : min(61, len(lows))])
        if low_60 <= 0 or low_15 > low_60 * 1.06:
            continue

        depressed = (ma20_2 <= ma60_2 * 1.03) and (closes[2] <= ma60_2 * 1.04)
        if ma120_0 is not None:
            depressed = depressed and (ma60_2 <= ma120_0 * 1.05)
        if not depressed:
            continue

        o1, c1 = _safe_float(r1["open"]), _safe_float(r1["close"])
        if c1 < ma5_1 or c1 < ma10_1 or c1 < ma20_1:
            continue
        anchor_low = min(o1, closes[2])
        crossed_mas = [
            label
            for label, mval in (
                ("MA5", ma5_1),
                ("MA10", ma10_1),
                ("MA20", ma20_1),
                ("MA30", ma30_1),
                ("MA60", ma60_1),
            )
            if c1 >= mval and anchor_low <= mval * 1.015
        ]
        if len(crossed_mas) < 2:
            continue

        prior_vols = vols[2:22]
        avg_v20 = sum(prior_vols) / len(prior_vols) if prior_vols else 0.0
        prev_vol_ratio = (vols[1] / avg_v20) if avg_v20 > 0 else 0.0
        if prev_vol_ratio < vol_boost:
            continue

        o0, h0, c0 = q0["open"], q0["high"], q0["close"]
        t0_vs_t1_vol = q0["vol_ratio"]
        upper_shadow_pct = (h0 - max(o0, c0)) / c0 * 100.0
        gap_pct = (o0 / c1 - 1.0) * 100.0
        near_ma120 = ma120_0 is not None and h0 >= ma120_0 * 0.94
        probe_stage = "顶半年线试盘" if near_ma120 else "放量长上影分歧"
        confirm_low = round((o1 + c1) / 2.0, 2)
        confirm_high = round(c1, 2)
        invalidation_price = round(o1 + (c1 - o1) * 0.4, 2)

        matched.append(
            {
                "stock_code": code,
                "short_name": name,
                "industry_name": sw_map.get(code, ""),
                "price": round(c0, 2),
                "change_pct": round(q0["change_pct"], 2),
                "amount": round(q0["amount"], 2),
                "vol_ratio": round(t0_vs_t1_vol, 2),
                "prev_change_pct": round(_safe_float(r1.get("change_pct")), 2),
                "prev_vol_ratio": round(prev_vol_ratio, 2),
                "upper_shadow_pct": round(upper_shadow_pct, 2),
                "gap_pct": round(gap_pct, 2),
                "crossed_ma_count": len(crossed_mas),
                "near_ma120": near_ma120,
                "probe_stage": probe_stage,
                "confirm_zone": f"{confirm_low:.2f}~{confirm_high:.2f}",
                "invalidation_price": invalidation_price,
                "data_date": trade_date,
            }
        )

    matched.sort(
        key=lambda x: (
            1 if x["near_ma120"] else 0,
            1 if x["crossed_ma_count"] >= 3 else 0,
            1 if x["gap_pct"] > 0 else 0,
            round(x["vol_ratio"] * x["prev_vol_ratio"], 2),
            x["amount"],
        ),
        reverse=True,
    )
    return matched[:6]


def _upsert_alert_state(conn: Connection, trade_day: date, row: Mapping[str, Any]) -> None:
    is_mysql = getattr(getattr(conn, "dialect", None), "name", "") == "mysql"
    evidence_json = json.dumps(
        row.get("evidence") or {},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    evidence_hash = hashlib.sha256(evidence_json.encode("utf-8")).hexdigest()
    params = {
        "trade_date": trade_day if is_mysql else trade_day.isoformat(),
        "event_key": str(row["event_key"])[:220],
        "cycle": int(row.get("cycle") or 1),
        "event_type": str(row.get("event_type") or EVENT_TYPE_TICK)[:48],
        "subject_code": str(row.get("subject_code") or "")[:160],
        "subject_name": str(row.get("subject_name") or "")[:192],
        "direction": str(row.get("direction") or "UP")[:16],
        "state": str(row.get("state") or "DETECTED")[:24],
        "severity": int(row.get("severity") or 2),
        "hit_count": int(row.get("hit_count") or 1),
        "miss_count": int(row.get("miss_count") or 0),
        "first_seen_at": row.get("first_seen_at") or row["updated_at"],
        "last_seen_at": row.get("last_seen_at") or row["updated_at"],
        "last_sent_state": row.get("last_sent_state"),
        "last_sent_at": row.get("last_sent_at"),
        "cooldown_until": row.get("cooldown_until"),
        "evidence_hash": evidence_hash,
        "evidence_json": evidence_json,
        "updated_at": row["updated_at"],
    }
    if not is_mysql:
        for k in ("first_seen_at", "last_seen_at", "last_sent_at", "cooldown_until", "updated_at"):
            if isinstance(params[k], datetime):
                params[k] = params[k].isoformat(sep=" ")
        sql = f"""
            INSERT INTO {STATE_TABLE} (
                trade_date, event_key, cycle, event_type, subject_code,
                subject_name, direction, state, severity, hit_count, miss_count,
                first_seen_at, last_seen_at, last_sent_state, last_sent_at,
                cooldown_until, evidence_hash, evidence_json, updated_at
            ) VALUES (
                :trade_date, :event_key, :cycle, :event_type, :subject_code,
                :subject_name, :direction, :state, :severity, :hit_count, :miss_count,
                :first_seen_at, :last_seen_at, :last_sent_state, :last_sent_at,
                :cooldown_until, :evidence_hash, :evidence_json, :updated_at
            )
            ON CONFLICT(trade_date, event_key) DO UPDATE SET
                cycle=excluded.cycle, event_type=excluded.event_type,
                subject_code=excluded.subject_code, subject_name=excluded.subject_name,
                direction=excluded.direction, state=excluded.state,
                severity=excluded.severity, hit_count=excluded.hit_count,
                miss_count=excluded.miss_count, first_seen_at=excluded.first_seen_at,
                last_seen_at=excluded.last_seen_at, last_sent_state=excluded.last_sent_state,
                last_sent_at=excluded.last_sent_at, cooldown_until=excluded.cooldown_until,
                evidence_hash=excluded.evidence_hash, evidence_json=excluded.evidence_json,
                updated_at=excluded.updated_at
        """
    else:
        sql = f"""
            INSERT INTO {STATE_TABLE} (
                trade_date, event_key, cycle, event_type, subject_code,
                subject_name, direction, state, severity, hit_count, miss_count,
                first_seen_at, last_seen_at, last_sent_state, last_sent_at,
                cooldown_until, evidence_hash, evidence_json, updated_at
            ) VALUES (
                :trade_date, :event_key, :cycle, :event_type, :subject_code,
                :subject_name, :direction, :state, :severity, :hit_count, :miss_count,
                :first_seen_at, :last_seen_at, :last_sent_state, :last_sent_at,
                :cooldown_until, :evidence_hash, :evidence_json, :updated_at
            )
            ON DUPLICATE KEY UPDATE
                cycle=VALUES(cycle), event_type=VALUES(event_type),
                subject_code=VALUES(subject_code), subject_name=VALUES(subject_name),
                direction=VALUES(direction), state=VALUES(state),
                severity=VALUES(severity), hit_count=VALUES(hit_count),
                miss_count=VALUES(miss_count), first_seen_at=VALUES(first_seen_at),
                last_seen_at=VALUES(last_seen_at), last_sent_state=VALUES(last_sent_state),
                last_sent_at=VALUES(last_sent_at), cooldown_until=VALUES(cooldown_until),
                evidence_hash=VALUES(evidence_hash), evidence_json=VALUES(evidence_json),
                updated_at=VALUES(updated_at)
        """
    conn.execute(text(sql), params)


def _load_existing_states(conn: Connection, trade_day: date, event_types: Sequence[str]) -> dict[str, dict[str, Any]]:
    is_mysql = getattr(getattr(conn, "dialect", None), "name", "") == "mysql"
    ph, params = _sql_in("et", list(event_types))
    params["td"] = trade_day if is_mysql else trade_day.isoformat()
    rows = conn.execute(
        text(f"SELECT * FROM {STATE_TABLE} WHERE trade_date = :td AND event_type IN ({ph})"),
        params,
    ).mappings().all()
    return {str(r["event_key"]): dict(r) for r in rows}


def format_intraday_pattern_wecom_markdown(
    *,
    themes: Sequence[Mapping[str, Any]],
    probes: Sequence[Mapping[str, Any]],
    trade_date: str,
    as_of: str,
) -> str:
    """Render concise intraday WeCom alert for Day-1 themes and bottom volume probes."""
    lines = [
        f"## 盘中主线首日发酵与底部试盘提醒（{trade_date} {as_of}）",
        "",
        "> 观察候选仅供参考，不构成投资建议、不自动下单；首日封板次日盯分歧承接，底部试盘须等次日确认。",
        "",
    ]
    if themes:
        lines.append("### 主线首日发酵（今日新启动）")
        for t in themes:
            leader_parts = []
            for ld in (t.get("leaders") or [])[:4]:
                lock_tag = "封" if ld.get("limit_up_locked") else ""
                leader_parts.append(
                    f"`{ld['stock_code']}` {ld['short_name']}({ld['change_pct']:+.1f}%/{ld['amount_yi']}亿{lock_tag})"
                )
            leaders_txt = "、".join(leader_parts)
            lines.append(
                f"- **{t['theme_name']}**：已有 **{t['strong_count']}只** 放量大涨（合计 {t['total_amount_yi']}亿）"
                + (f"｜领涨：{leaders_txt}" if leaders_txt else "")
            )
        lines.append("")

    if probes:
        lines.append("### 底部放量试盘（仙人指路/长上影观察）")
        for p in probes:
            ind = f"·{p['industry_name']}" if p.get("industry_name") else ""
            lines.append(
                f"- **{p['short_name']}（{p['stock_code']}）· {p['probe_stage']}{ind}**："
                f"昨 +{p['prev_change_pct']:.1f}%（{p['prev_vol_ratio']:.1f}倍量穿{p['crossed_ma_count']}线），"
                f"今跳空 {p['gap_pct']:+.1f}% / {p['vol_ratio']:.1f}倍量 / 上影 {p['upper_shadow_pct']:.1f}%，"
                f"现价 {p['price']:.2f}（{p['change_pct']:+.2f}%）｜次日回踩区 `{p['confirm_zone']}`，破 `{p['invalidation_price']:.2f}` 放弃"
            )
        lines.append("")

    return "\n".join(lines).strip()


def format_close_pattern_wecom_markdown(
    *,
    day1_themes: Sequence[Mapping[str, Any]],
    relay_candidates: Sequence[Mapping[str, Any]],
    probes: Sequence[Mapping[str, Any]],
    trade_date: str,
    source_label: str,
    miss_audit: Mapping[str, Any] | None = None,
) -> str:
    """Render concise post-close WeCom summary covering Day-1 themes, next-day relays, bottom probes, and miss audit."""
    lines = [
        f"## 收盘主线发酵与底部试盘汇总（{trade_date}）",
        "",
        f"> 数据口径：{source_label}｜观察候选仅供参考，不自动下单；可在系统「盘中作战」或「选股工作台」点「问预期」深聊。",
        "",
    ]
    if day1_themes:
        lines.append("### 今日首日发酵主线（次日盯分歧接力）")
        for t in day1_themes[:5]:
            leader_parts = []
            for ld in (t.get("leaders") or [])[:3]:
                lock_tag = "封" if ld.get("limit_up_locked") else ""
                leader_parts.append(
                    f"`{ld['stock_code']}` {ld['short_name']}({ld['change_pct']:+.1f}%/{ld['amount_yi']}亿{lock_tag})"
                )
            suffix = f"｜代表：{'、'.join(leader_parts)}" if leader_parts else ""
            lines.append(
                f"- **{t['theme_name']}**：**{t['strong_count']}只** 放量大涨 / {t['total_amount_yi']}亿{suffix}"
            )
        lines.append("")

    if relay_candidates:
        lines.append("### 昨日主线·次日分歧接力前列")
        for r in relay_candidates[:5]:
            amt_yi = r.get("amount_yi")
            if amt_yi is None:
                amt_yi = round(_safe_float(r.get("amount")) / 1e8, 1)
            theme_name = r.get("theme_name") or r.get("industry_name") or ""
            lines.append(
                f"- **{r['short_name']}（{r['stock_code']}）· {theme_name}**："
                f"{_safe_float(r.get('change_pct')):+.2f}% / {amt_yi}亿｜"
                f"承接区 `{r['confirm_zone']}`，破 `{_safe_float(r.get('invalidation_price')):.2f}` 防守"
            )
        lines.append("")

    if probes:
        lines.append("### 今日底部放量试盘（明日回踩确认）")
        for p in probes[:6]:
            ind = f"·{p['industry_name']}" if p.get("industry_name") else ""
            lines.append(
                f"- **{p['short_name']}（{p['stock_code']}）· {p['probe_stage']}{ind}**："
                f"昨 +{_safe_float(p.get('prev_change_pct')):.1f}%({_safe_float(p.get('prev_vol_ratio')):.1f}倍量) → "
                f"今 {_safe_float(p.get('change_pct')):+.2f}%({_safe_float(p.get('vol_ratio')):.1f}倍量/上影{_safe_float(p.get('upper_shadow_pct')):.1f}%)｜"
                f"回踩区 `{p['confirm_zone']}`，破 `{_safe_float(p.get('invalidation_price')):.2f}` 放弃"
            )
        lines.append("")

    if miss_audit:
        missed_themes = list(miss_audit.get("missed_themes") or [])
        missed_leaders = list(miss_audit.get("missed_leaders") or [])
        delayed = bool(miss_audit.get("morning_scan_delayed"))
        first_tick = str(miss_audit.get("first_tick_at") or "无记录")
        if delayed or missed_themes or missed_leaders:
            lines.append("### 今日漏抓自检（自动复盘）")
            if delayed:
                lines.append(f"- **早盘扫描异常**：盘中主线扫描首次落盘 `{first_tick}`（晚于 09:45），请核查早盘链路")
            for mt in missed_themes[:3]:
                lines.append(
                    f"- 漏抓主线 **{mt['theme_name']}**（{mt['strong_count']}只/{mt['total_amount_yi']}亿）｜归因：{mt['reason']}"
                )
            for ml in missed_leaders[:4]:
                concept_tag = f"·{ml['concept']}" if ml.get("concept") else ""
                lines.append(
                    f"- 漏抓强势股 **{ml['short_name']}（{ml['stock_code']}）**{concept_tag} "
                    f"({ml['change_pct']:+.1f}%/{ml['amount_yi']}亿)｜归因：{ml['reason']}"
                )
            lines.append("")
        elif day1_themes:
            lines.append(f"### 今日漏抓自检：早盘扫描正常（首检 {first_tick}），核心首日主线均已盘前/盘中覆盖。")
            lines.append("")

    return "\n".join(lines).strip()


def _extract_concept_match_tokens(concept_name: str) -> list[str]:
    """Derive high-signal lowercase tokens for matching overnight news to a THS concept."""
    raw = str(concept_name or "").strip()
    if not raw:
        return []
    parts: list[str] = []
    paren_items = re.findall(r"[（(]([^()（）]+)[）)]", raw)
    base = re.sub(r"[（(][^()（）]+[）)]", "", raw).strip()
    for candidate in [base, *paren_items]:
        cleaned = re.sub(r"(?:概念股|概念|板块|产业链|主题)$", "", candidate.strip()).strip()
        if not cleaned or cleaned in _GENERIC_EVENT_CONCEPT_TOKENS:
            continue
        low = cleaned.casefold()
        if re.fullmatch(r"[a-z0-9_+.-]+", low):
            if len(low) >= 4 or low in _SHORT_ASCII_CONCEPT_ALLOWLIST:
                parts.append(low)
        else:
            if len(cleaned) >= 3:
                parts.append(low)
    return list(dict.fromkeys(parts))


def _token_in_text(token: str, text_lower: str) -> bool:
    if re.fullmatch(r"[a-z0-9_+.-]+", token):
        return bool(re.search(rf"(?<![a-z0-9]){re.escape(token)}(?![a-z0-9])", text_lower))
    return token in text_lower


def format_premarket_event_concept_wecom_markdown(
    *,
    events: Sequence[Mapping[str, Any]],
    trade_date: str,
    as_of: str,
) -> str:
    """Render concise premarket WeCom card for overnight event-driven concept watchlists."""
    lines = [
        f"## 盘前突发事件与概念共振观察（{trade_date} {as_of}）",
        "",
        "> 严格基于盘前隔夜资讯与昨收前量价资金数据，不自动下单；开盘须等高开 +1%~+4% 且放量站稳突破位确认，高开 >7% 不盲追。",
        "",
    ]
    for ev in events:
        lines.append(
            f"### 概念·{ev['concept_name']}（隔夜 {ev['hit_count']} 条催化 / {ev['source_count']} 个信源）"
        )
        for hl in (ev.get("headlines") or [])[:2]:
            lines.append(f"- 催化：`{hl['publish_time']}` [{hl['source']}] {hl['title']}")
        for st in (ev.get("stocks") or [])[:5]:
            flow_yi = st.get("flow_3d_yi")
            flow_rate = st.get("flow_3d_rate_pct")
            if flow_yi is not None and flow_rate is not None:
                flow_txt = f"近3日主力 {flow_yi:+.2f}亿({flow_rate:+.1f}%/{st['pos_flow_days']}日净入)"
            elif flow_yi is not None:
                flow_txt = f"近3日主力 {flow_yi:+.2f}亿({st['pos_flow_days']}日净入)"
            else:
                flow_txt = "资金未知"
            mention_tag = "·电报点名" if st.get("direct_mentioned") else ""
            lines.append(
                f"- **{st['short_name']}（{st['stock_code']}）**{mention_tag}："
                f"昨收 {st['prev_close']:.2f}({st['prev_change_pct']:+.1f}%/{st['prev_amount_yi']:.1f}亿)｜"
                f"{flow_txt}｜突破参考位 `{st['breakout_level']:.2f}`"
            )
        lines.append("")
    return "\n".join(lines).strip()


def scan_overnight_event_concept_premarket(
    main_engine: Engine,
    *,
    mode: str = "shadow",
    now: datetime | None = None,
    delivery_fn: Callable[..., Any] | None = None,
    webhook_getter: Callable[..., str] | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Detect overnight breaking event -> THS concept resonance & pre-positioned core stocks (strictly as-of premarket)."""
    observed_at = _as_naive_cn(now or _china_now())
    assert observed_at is not None
    hhmm = observed_at.hour * 60 + observed_at.minute
    if not force and not (EVENT_PREMARKET_START_MINUTE <= hhmm <= EVENT_PREMARKET_END_MINUTE):
        return {"status": "skipped", "reason": "outside_event_premarket_window", "delivered": 0}

    trade_day = observed_at.date()
    trade_date = trade_day.isoformat()
    event_key = f"PATTERN_EVENT_PREMARKET:{trade_date}"
    is_mysql = getattr(getattr(main_engine, "dialect", None), "name", "") == "mysql"
    lock_cm = mysql_named_lock(main_engine, PATTERN_ALERT_LOCK_NAME, timeout_seconds=1) if is_mysql else nullcontext()

    with _PATTERN_ALERT_DISPATCH_LOCK:
        with lock_cm:
            with main_engine.connect() as conn:
                existing = _load_existing_states(conn, trade_day, (EVENT_TYPE_EVENT_PREMARKET,))
            prev = existing.get(event_key) or {}
            if str(prev.get("last_sent_state") or "") == "SENT":
                return {"status": "already_sent", "trade_date": trade_date, "delivered": 0}

            prev_cutoff = (trade_day - timedelta(days=1)).isoformat()
            prev_dates = _recent_trade_dates(main_engine, prev_cutoff, 3)
            if not prev_dates:
                return {"status": "skipped", "reason": "prior_trade_date_missing", "trade_date": trade_date, "delivered": 0}
            d1 = prev_dates[0]
            news_start = datetime.combine(date.fromisoformat(d1), datetime.min.time()).replace(hour=15, minute=0, second=0)

            concept_to_codes, _ = _load_ths_concept_map(main_engine, max_members=850)
            if not concept_to_codes:
                return {"status": "empty", "reason": "concept_map_unavailable", "trade_date": trade_date, "delivered": 0}

            token_to_concepts: list[tuple[str, str]] = []
            for cname in concept_to_codes:
                for tok in _extract_concept_match_tokens(cname):
                    token_to_concepts.append((tok, cname))
            if not token_to_concepts:
                return {"status": "empty", "reason": "no_concept_tokens", "trade_date": trade_date, "delivered": 0}

            try:
                with main_engine.connect() as conn:
                    news_rows = conn.execute(
                        text(
                            "SELECT source, title, content, publish_time "
                            "FROM st_news_flash "
                            "WHERE publish_time >= :t0 AND publish_time <= :t1 "
                            "AND (first_seen_at IS NULL OR first_seen_at <= :t1) "
                            "ORDER BY publish_time DESC "
                            "LIMIT 4000"
                        ),
                        {"t0": news_start, "t1": observed_at},
                    ).mappings().all()
            except Exception as exc:
                LOGGER.warning("overnight news query failed: %s", type(exc).__name__)
                return {"status": "skipped", "reason": "news_query_failed", "trade_date": trade_date, "delivered": 0}

            concept_hits: dict[str, list[dict[str, Any]]] = defaultdict(list)
            seen_news_keys: set[tuple[str, str, str]] = set()
            for row in news_rows:
                source = str(row.get("source") or "").strip().lower() or "wire"
                title = str(row.get("title") or "").strip()
                content = str(row.get("content") or "").strip()
                if any(neg in title for neg in _EVENT_NEGATIVE_TITLE_TOKENS):
                    continue
                if any(rt in title for rt in _EVENT_ROUNDUP_TITLE_TOKENS):
                    continue
                # Match concepts strictly on headline (or lead clause for title-less flashes)
                # so multi-topic digests never falsely trigger unrelated footnotes.
                if title:
                    match_text = title.split("；", 1)[0] if "九点特供" in title else title
                else:
                    match_text = content[:160]
                if not match_text:
                    continue
                trigger_text = f"{match_text} {content[:180]}".strip()
                match_low = match_text.casefold()
                trigger_low = trigger_text.casefold()
                high_hit = any(t.casefold() in trigger_low for t in _EVENT_HIGH_TRIGGERS)
                std_hit = any(t.casefold() in trigger_low for t in _EVENT_STD_TRIGGERS)
                if not (high_hit or std_hit):
                    continue
                is_editorial = any(t in title for t in _EVENT_EDITORIAL_TRIGGERS)
                weight = 3.0 if high_hit else 1.5
                if is_editorial:
                    weight += 2.0
                pub_dt = _as_naive_cn(row.get("publish_time"))
                pub_txt = pub_dt.strftime("%m-%d %H:%M") if pub_dt else str(row.get("publish_time") or "")[:16]
                dedup_sig = (title[:28] or content[:28]).strip()
                headline_display = (title or content[:52]).replace("\n", " ").strip()[:68]
                full_text = f"{title} {content[:3000]}".strip()
                for tok, cname in token_to_concepts:
                    if not _token_in_text(tok, match_low):
                        continue
                    ukey = (cname, source, dedup_sig)
                    if ukey in seen_news_keys:
                        continue
                    seen_news_keys.add(ukey)
                    concept_hits[cname].append(
                        {
                            "source": source,
                            "title": headline_display,
                            "full_text": full_text,
                            "publish_time": pub_txt,
                            "weight": weight,
                            "is_editorial": is_editorial,
                            "sig": dedup_sig,
                        }
                    )

            ranked_concepts: list[dict[str, Any]] = []
            for cname, hits in concept_hits.items():
                sources = {h["source"] for h in hits}
                editorial_cnt = sum(1 for h in hits if h["is_editorial"])
                total_weight = sum(h["weight"] for h in hits)
                if not ((len(sources) >= 2 and len(hits) >= 3) or (editorial_cnt >= 1 and len(hits) >= 2)):
                    continue
                ranked_concepts.append(
                    {
                        "concept_name": cname,
                        "hit_count": len(hits),
                        "source_count": len(sources),
                        "editorial_count": editorial_cnt,
                        "total_weight": total_weight,
                        "hits": hits,
                        "sigs": {h["sig"] for h in hits},
                    }
                )
            ranked_concepts.sort(
                key=lambda x: (x["editorial_count"], x["source_count"], x["total_weight"], x["hit_count"]),
                reverse=True,
            )

            selected_concepts: list[dict[str, Any]] = []
            for rc in ranked_concepts:
                if any(
                    len(rc["sigs"] & prev_c["sigs"]) / max(1, len(rc["sigs"])) >= 0.80
                    for prev_c in selected_concepts
                ):
                    continue
                selected_concepts.append(rc)
                if len(selected_concepts) >= 2:
                    break

            if not selected_concepts:
                return {"status": "empty", "trade_date": trade_date, "concepts": [], "delivered": 0}

            ph_d, dparams = _sql_in("pd", prev_dates)
            with main_engine.connect() as conn:
                k_prev = conn.execute(
                    text(
                        f"SELECT trade_date, stock_code, open, high, low, close, change_pct, amount "
                        f"FROM sm_stock_kline "
                        f"WHERE trade_date IN ({ph_d}) AND k_type = 1 AND adjust_type = 0"
                    ),
                    dparams,
                ).mappings().all()
                try:
                    f_prev = conn.execute(
                        text(
                            f"SELECT trade_date, stock_code, main_net_inflow "
                            f"FROM sm_stock_capital_flow_daily "
                            f"WHERE trade_date IN ({ph_d})"
                        ),
                        dparams,
                    ).mappings().all()
                except Exception:
                    f_prev = []

            names = _load_short_names(main_engine)
            k_by_day: dict[str, dict[str, dict[str, Any]]] = {d: {} for d in prev_dates}
            for row in k_prev:
                td = str(row["trade_date"])[:10]
                code = str(row["stock_code"] or "").strip().zfill(6)
                if td in k_by_day and _A_SHARE_RE.fullmatch(code):
                    k_by_day[td][code] = dict(row)

            flow_by_code: dict[str, list[float]] = defaultdict(list)
            for row in f_prev:
                code = str(row["stock_code"] or "").strip().zfill(6)
                if _A_SHARE_RE.fullmatch(code):
                    flow_by_code[code].append(_safe_float(row.get("main_net_inflow")))
            has_market_flow = bool(flow_by_code)

            events_payload: list[dict[str, Any]] = []
            start_hist = (date.fromisoformat(d1) - timedelta(days=45)).isoformat()
            concept_shortlists: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
            all_hist_codes: list[str] = []
            seen_hist_codes: set[str] = set()
            for rc in selected_concepts:
                cname = rc["concept_name"]
                members = concept_to_codes.get(cname) or set()
                combined_news_text = " ".join(h["full_text"] for h in rc["hits"])
                pre_cands: list[dict[str, Any]] = []
                for code in members:
                    if code.startswith(("92", "8", "4")):
                        continue
                    r1 = k_by_day[d1].get(code)
                    if not r1:
                        continue
                    sname = names.get(code) or code
                    if _is_st_name(sname):
                        continue
                    c1 = _safe_float(r1.get("close"))
                    chg1 = _safe_float(r1.get("change_pct"))
                    amt1 = _safe_float(r1.get("amount"))
                    if c1 <= 0 or chg1 >= _limit_up_threshold(code) or chg1 < -4.0:
                        continue
                    amts_3d = [_safe_float(k_by_day[d].get(code, {}).get("amount")) for d in prev_dates if code in k_by_day[d]]
                    sum_amt_3d = sum(amts_3d) if amts_3d else amt1
                    avg_amt_3d = sum_amt_3d / len(amts_3d) if amts_3d else amt1
                    direct_mentioned = len(sname) >= 2 and sname in combined_news_text
                    if amt1 < 2.0e8 and avg_amt_3d < 1.5e8 and not (direct_mentioned and amt1 >= 1.2e8):
                        continue
                    flows = flow_by_code.get(code) or []
                    sum_flow = sum(flows) if flows else 0.0
                    pos_days = sum(1 for v in flows if v > 0)
                    flow_rate_pct = (sum_flow / sum_amt_3d * 100.0) if (flows and sum_amt_3d > 0) else None
                    if has_market_flow and not direct_mentioned and (sum_flow <= 0 or (flow_rate_pct is not None and flow_rate_pct < 3.0)):
                        continue
                    # Quick 3-day momentum from already-loaded k_by_day (zero extra SQL!)
                    oldest_d = prev_dates[-1]
                    c_old = _safe_float(k_by_day[oldest_d].get(code, {}).get("open"), c1)
                    mom_3d = ((c1 / c_old) - 1.0) * 100.0 if c_old > 0 else chg1
                    pre_cands.append(
                        {
                            "stock_code": code,
                            "short_name": sname,
                            "prev_close": round(c1, 2),
                            "prev_change_pct": round(chg1, 2),
                            "prev_amount_yi": round(amt1 / 1e8, 2),
                            "flow_3d": sum_flow,
                            "flow_3d_yi": round(sum_flow / 1e8, 2) if flows else None,
                            "flow_3d_rate_pct": round(flow_rate_pct, 1) if flow_rate_pct is not None else None,
                            "pos_flow_days": pos_days,
                            "mom_3d": round(mom_3d, 2),
                            "direct_mentioned": direct_mentioned,
                        }
                    )

                if not pre_cands:
                    continue
                # Rank shortlist by inflow intensity + multi-day persistence + active momentum
                # so high-elasticity pre-positioned leaders stay in top 20 ahead of passive mega-caps.
                pre_cands.sort(
                    key=lambda x: (
                        1 if x["direct_mentioned"] else 0,
                        (x["flow_3d_rate_pct"] or 0.0)
                        + x["pos_flow_days"] * 2.5
                        + (5.0 if 2.0 <= x["mom_3d"] <= 14.0 else 0.0)
                        + (3.0 if x["stock_code"].startswith(("30", "68")) else 0.0),
                        x["flow_3d"],
                    ),
                    reverse=True,
                )
                shortlist = pre_cands[:20]
                concept_shortlists.append((rc, shortlist))
                for item in shortlist:
                    sc = item["stock_code"]
                    if sc not in seen_hist_codes:
                        seen_hist_codes.add(sc)
                        all_hist_codes.append(sc)

            hist_map = (
                _load_kline_history_chunked(
                    main_engine,
                    all_hist_codes,
                    start_hist,
                    d1,
                    chunk_size=10,
                    max_exec_ms=10000,
                )
                if all_hist_codes
                else {}
            )

            for rc, shortlist in concept_shortlists:
                cname = rc["concept_name"]
                scored_stocks: list[dict[str, Any]] = []
                for cand in shortlist:
                    code = cand["stock_code"]
                    bars = hist_map.get(code) or []
                    closes = [_safe_float(b.get("close")) for b in bars if _safe_float(b.get("close")) > 0]
                    highs = [_safe_float(b.get("high")) for b in bars if _safe_float(b.get("high")) > 0]
                    c1 = cand["prev_close"]
                    if len(closes) >= 2:
                        ma5 = sum(closes[: min(5, len(closes))]) / min(5, len(closes))
                        ma20 = sum(closes[: min(20, len(closes))]) / min(20, len(closes))
                        base_5d = closes[min(5, len(closes) - 1)]
                        ret_5d = ((c1 / base_5d) - 1.0) * 100.0 if base_5d > 0 else 0.0
                        base_3d = closes[min(3, len(closes) - 1)]
                        ret_3d = ((c1 / base_3d) - 1.0) * 100.0 if base_3d > 0 else 0.0
                        high_10d = max(highs[: min(10, len(highs))]) if highs else c1
                        if ret_5d > 18.0:
                            continue
                        if c1 < ma20 * 0.96:
                            continue
                        if high_10d > 0 and c1 < high_10d * 0.85:
                            continue
                    else:
                        ma5 = ma20 = c1
                        ret_3d = cand["prev_change_pct"]
                        high_10d = round(c1 * 1.03, 2)

                    flow_rate = cand["flow_3d_rate_pct"] or 0.0
                    flow_yi = cand["flow_3d_yi"] or 0.0
                    score = 0.0
                    score += min(36.0, max(0.0, flow_rate * 2.2)) + min(10.0, max(0.0, flow_yi * 4.0)) + cand["pos_flow_days"] * 5.0
                    if 2.0 <= ret_3d <= 12.0:
                        score += 14.0
                    elif 0.0 < ret_3d < 2.0:
                        score += 6.0
                    if c1 >= ma5 and ma5 >= ma20 * 0.99:
                        score += 8.0
                    prox = c1 / high_10d if high_10d > 0 else 0.95
                    if prox >= 0.95:
                        score += 12.0
                    elif prox >= 0.90:
                        score += 6.0
                    score += min(8.0, cand["prev_amount_yi"] * 1.5)
                    if code.startswith(("30", "68")):
                        score += 6.0
                    if cand["direct_mentioned"]:
                        score += 24.0

                    breakout_lvl = round(max(high_10d, c1 * 1.02), 2)
                    scored_stocks.append(
                        {
                            "stock_code": code,
                            "short_name": cand["short_name"],
                            "prev_close": c1,
                            "prev_change_pct": cand["prev_change_pct"],
                            "prev_amount_yi": cand["prev_amount_yi"],
                            "flow_3d_yi": cand["flow_3d_yi"],
                            "flow_3d_rate_pct": cand["flow_3d_rate_pct"],
                            "pos_flow_days": cand["pos_flow_days"],
                            "direct_mentioned": cand["direct_mentioned"],
                            "breakout_level": breakout_lvl,
                            "score": round(score, 1),
                        }
                    )

                if not scored_stocks:
                    continue
                scored_stocks.sort(key=lambda x: (-x["score"], -x["prev_amount_yi"], x["stock_code"]))
                headlines = sorted(rc["hits"], key=lambda h: (-int(h["is_editorial"]), -h["weight"], h["publish_time"]))[:2]
                events_payload.append(
                    {
                        "concept_name": cname,
                        "hit_count": rc["hit_count"],
                        "source_count": rc["source_count"],
                        "headlines": [
                            {"publish_time": h["publish_time"], "source": h["source"], "title": h["title"]}
                            for h in headlines
                        ],
                        "stocks": scored_stocks[:5],
                    }
                )

            if not events_payload:
                return {"status": "empty", "trade_date": trade_date, "concepts": [], "delivered": 0}

            markdown = format_premarket_event_concept_wecom_markdown(
                events=events_payload,
                trade_date=trade_date,
                as_of=observed_at.strftime("%H:%M"),
            )
            delivered = 0
            delivered_ok = False
            try:
                if mode == "live" and markdown:
                    resolve_wh = webhook_getter or get_wecom_webhook
                    send_fn = delivery_fn or deliver_markdown
                    webhook = resolve_wh("intraday", required=True)
                    send_fn(
                        webhook,
                        markdown,
                        engine=main_engine,
                        delivery_kind="premarket_event_concept_alert",
                        title="盘前突发事件与概念共振观察",
                        webhook_kind="intraday",
                    )
                    delivered = 1
                    delivered_ok = True
            finally:
                with main_engine.begin() as conn:
                    _upsert_alert_state(
                        conn,
                        trade_day,
                        {
                            "event_key": event_key,
                            "event_type": EVENT_TYPE_EVENT_PREMARKET,
                            "subject_code": trade_date,
                            "subject_name": "盘前突发事件与概念共振观察",
                            "direction": "UP",
                            "state": "SENT" if delivered_ok else "READY",
                            "severity": 3,
                            "hit_count": int(prev.get("hit_count") or 0) + 1,
                            "first_seen_at": prev.get("first_seen_at") or observed_at,
                            "last_seen_at": observed_at,
                            "last_sent_state": "SENT" if delivered_ok else prev.get("last_sent_state"),
                            "last_sent_at": observed_at if delivered_ok else prev.get("last_sent_at"),
                            "cooldown_until": None,
                            "evidence": {
                                "concepts": [e["concept_name"] for e in events_payload],
                                "stocks": [
                                    s["stock_code"]
                                    for e in events_payload
                                    for s in e["stocks"]
                                ],
                                "events": events_payload,
                            },
                            "updated_at": observed_at,
                        },
                    )

            return {
                "status": "ok",
                "phase": "premarket",
                "mode": mode,
                "trade_date": trade_date,
                "concepts": [e["concept_name"] for e in events_payload],
                "stocks": [s["stock_code"] for e in events_payload for s in e["stocks"]],
                "events": events_payload,
                "delivered": delivered,
                "markdown": markdown if mode != "live" else "",
            }


def _audit_daily_misses(
    main_engine: Engine,
    *,
    trade_day: date,
    day1_themes: Sequence[Mapping[str, Any]],
    market_rows: Mapping[str, Mapping[str, Any]],
    sw_map: Mapping[str, str],
    code_to_concepts: Mapping[str, set[str]],
) -> dict[str, Any]:
    """Compare today's actual strong themes/leaders against premarket & intraday alerts to flag misses."""
    with main_engine.connect() as conn:
        states = _load_existing_states(
            conn,
            trade_day,
            (
                EVENT_TYPE_TICK,
                EVENT_TYPE_EVENT_PREMARKET,
                EVENT_TYPE_THEME_IGNITE,
                EVENT_TYPE_BOTTOM_PROBE,
            ),
        )

    first_tick: datetime | None = None
    alerted_themes: set[str] = set()
    premarket_concepts: set[str] = set()
    premarket_stocks: set[str] = set()
    for row in states.values():
        etype = str(row.get("event_type") or "")
        if etype == EVENT_TYPE_TICK:
            seen = _as_naive_cn(row.get("first_seen_at"))
            if seen is not None and (first_tick is None or seen < first_tick):
                first_tick = seen
        elif etype == EVENT_TYPE_THEME_IGNITE and row.get("last_sent_at"):
            alerted_themes.add(str(row.get("subject_name") or "").strip())
        elif etype == EVENT_TYPE_EVENT_PREMARKET and row.get("last_sent_at"):
            try:
                ev = json.loads(row.get("evidence_json") or "{}")
            except Exception:
                ev = {}
            for cname in ev.get("concepts") or []:
                premarket_concepts.add(str(cname).strip())
            for scode in ev.get("stocks") or []:
                premarket_stocks.add(str(scode).strip().zfill(6))

    morning_scan_delayed = (
        first_tick is None or (first_tick.hour * 60 + first_tick.minute) > (9 * 60 + 45)
    )
    first_tick_str = first_tick.strftime("%H:%M") if first_tick else ""

    missed_themes: list[dict[str, Any]] = []
    for t in day1_themes[:5]:
        tname = str(t.get("theme_name") or "").strip()
        bare_name = tname.removeprefix("概念·")
        if tname in alerted_themes or bare_name in premarket_concepts:
            continue
        reason = "早盘扫描延迟/缺失" if morning_scan_delayed else "盘中未达阈值或尾盘启动"
        missed_themes.append(
            {
                "theme_name": tname,
                "strong_count": int(t.get("strong_count") or 0),
                "total_amount_yi": _safe_float(t.get("total_amount_yi")),
                "reason": reason,
            }
        )

    # Identify top liquid limit-up / >=15% leaders today
    names = _load_short_names(main_engine)
    big_leaders: list[dict[str, Any]] = []
    for code, r in market_rows.items():
        sname = str(r.get("short_name") or names.get(code) or code)
        if _is_st_name(sname):
            continue
        chg = _safe_float(r.get("change_pct"))
        amt = _safe_float(r.get("amount"))
        if amt < 8.0e8:
            continue
        if chg >= _limit_up_threshold(code) or chg >= 15.0:
            big_leaders.append(
                {
                    "stock_code": code,
                    "short_name": sname,
                    "change_pct": round(chg, 1),
                    "amount": amt,
                    "amount_yi": round(amt / 1e8, 1),
                }
            )
    big_leaders.sort(key=lambda x: (-x["amount"], -x["change_pct"]))

    missed_leaders: list[dict[str, Any]] = []
    for ld in big_leaders[:6]:
        code = ld["stock_code"]
        ind = sw_map.get(code, "")
        concepts = code_to_concepts.get(code) or set()
        covered = (
            code in premarket_stocks
            or (ind and ind in alerted_themes)
            or any((f"概念·{c}" in alerted_themes or c in premarket_concepts) for c in concepts)
        )
        if covered:
            continue
        matched_day1_concept = next(
            (
                str(t.get("theme_name") or "").removeprefix("概念·")
                for t in day1_themes
                if str(t.get("theme_name") or "").removeprefix("概念·") in concepts
            ),
            "",
        )
        if morning_scan_delayed:
            reason = "早盘扫描延迟/缺失"
        elif matched_day1_concept:
            reason = f"概念·{matched_day1_concept}盘中未触发或尾盘爆发"
        else:
            reason = "无板块集群共振（单票或新题材未映射）"
        missed_leaders.append(
            {
                "stock_code": code,
                "short_name": ld["short_name"],
                "change_pct": ld["change_pct"],
                "amount_yi": ld["amount_yi"],
                "concept": matched_day1_concept or ind,
                "reason": reason,
            }
        )

    return {
        "first_tick_at": first_tick_str,
        "morning_scan_delayed": morning_scan_delayed,
        "alerted_themes": sorted(alerted_themes),
        "premarket_concepts": sorted(premarket_concepts),
        "missed_themes": missed_themes,
        "missed_leaders": missed_leaders,
    }


def _parse_theme_count(state_str: str) -> int:
    m = re.search(r"(\d+)", str(state_str or ""))
    return int(m.group(1)) if m else 0


def scan_pattern_theme_intraday_alerts(
    main_engine: Engine,
    current_engine: Engine,
    *,
    mode: str = "shadow",
    now: datetime | None = None,
    delivery_fn: Callable[..., Any] | None = None,
    webhook_getter: Callable[..., str] | None = None,
    quote_fetcher: Callable[..., dict[str, dict[str, Any]]] | None = None,
    min_snapshot_rows: int = DEFAULT_MIN_SNAPSHOT_ROWS,
    scan_interval_minutes: int = INTRADAY_SCAN_INTERVAL_MINUTES,
    force: bool = False,
) -> dict[str, Any]:
    """Run throttled intraday scan for newly ignited Day-1 themes & bottom volume probes."""
    observed_at = _as_naive_cn(now or _china_now())
    assert observed_at is not None
    hhmm = observed_at.hour * 60 + observed_at.minute
    if not force and not (INTRADAY_START_MINUTE <= hhmm <= INTRADAY_END_MINUTE):
        return {"status": "skipped", "reason": "outside_pattern_intraday_window", "delivered": 0}

    trade_day = observed_at.date()
    trade_date = trade_day.isoformat()
    is_mysql = getattr(getattr(main_engine, "dialect", None), "name", "") == "mysql"
    lock_cm = mysql_named_lock(main_engine, PATTERN_ALERT_LOCK_NAME, timeout_seconds=1) if is_mysql else nullcontext()

    with _PATTERN_ALERT_DISPATCH_LOCK:
        with lock_cm:
            with main_engine.connect() as conn:
                prev_states = _load_existing_states(
                    conn,
                    trade_day,
                    (EVENT_TYPE_TICK, EVENT_TYPE_THEME_IGNITE, EVENT_TYPE_BOTTOM_PROBE, EVENT_TYPE_EVENT_PREMARKET),
                )
            catalyzed_concepts: list[str] = []
            pm_ev_row = prev_states.get(f"PATTERN_EVENT_PREMARKET:{trade_date}")
            if pm_ev_row:
                try:
                    pm_ev = json.loads(pm_ev_row.get("evidence_json") or "{}")
                    catalyzed_concepts = [str(c).strip() for c in (pm_ev.get("concepts") or []) if str(c).strip()]
                except Exception:
                    catalyzed_concepts = []
            tick_key = f"PATTERN_ALERT_TICK:{str(mode or 'shadow').strip().upper()}"
            tick_row = prev_states.get(tick_key)
            if not force and tick_row and scan_interval_minutes > 0:
                last_tick = _as_naive_cn(tick_row.get("last_seen_at"))
                if last_tick is not None and (observed_at - last_tick).total_seconds() < scan_interval_minutes * 60:
                    return {"status": "throttled", "trade_date": trade_date, "delivered": 0}

            live_rows, latest_snap = _load_today_current_snapshot(
                current_engine,
                trade_date=trade_date,
                min_rows=min_snapshot_rows,
                require_close_bell=False,
            )
            if not live_rows:
                return {"status": "skipped", "reason": "live_snapshot_unavailable", "trade_date": trade_date, "delivered": 0}

            elapsed_ratio = max(0.25, min(1.0, _elapsed_trading_minutes(observed_at) / 240.0))
            theme_res = _detect_live_theme_signals(
                main_engine,
                live_rows,
                trade_date=trade_date,
                elapsed_ratio=elapsed_ratio,
                include_relay=False,
                catalyzed_concepts=catalyzed_concepts,
            )
            probes = _detect_live_bottom_probes(
                main_engine,
                live_rows,
                trade_date=trade_date,
                phase="intraday",
                quote_fetcher=quote_fetcher,
            )

            themes_to_send: list[dict[str, Any]] = []
            probes_to_send: list[dict[str, Any]] = []
            sent_keys: set[str] = set()
            state_updates: list[dict[str, Any]] = [
                {
                    "event_key": tick_key,
                    "event_type": EVENT_TYPE_TICK,
                    "subject_code": "INTRADAY",
                    "subject_name": "盘中主线与试盘节流心跳",
                    "direction": "NEUTRAL",
                    "state": "OK",
                    "severity": 0,
                    "hit_count": int((tick_row or {}).get("hit_count") or 0) + 1,
                    "first_seen_at": (tick_row or {}).get("first_seen_at") or observed_at,
                    "last_seen_at": observed_at,
                    "last_sent_state": None,
                    "last_sent_at": None,
                    "cooldown_until": None,
                    "evidence": {"snapshot_at": str(latest_snap or ""), "themes": len(theme_res["day1_new_themes"]), "probes": len(probes)},
                    "updated_at": observed_at,
                }
            ]

            already_sent_themes_today = sum(
                1
                for r in prev_states.values()
                if str(r.get("event_type") or "") == EVENT_TYPE_THEME_IGNITE and r.get("last_sent_at")
            )
            new_theme_sends_this_tick = 0
            for t in theme_res["day1_new_themes"]:
                key = f"PATTERN_THEME_IGNITE:{t['theme_name']}"
                prev = prev_states.get(key) or {}
                prev_sent_cnt = _parse_theme_count(prev.get("last_sent_state") or "")
                cd_until = _as_naive_cn(prev.get("cooldown_until"))
                cd_ok = cd_until is None or observed_at >= cd_until
                cur_cnt = int(t["strong_count"])
                is_escalation = prev_sent_cnt > 0 and cur_cnt >= prev_sent_cnt + THEME_ESCALATION_MIN_DELTA and cd_ok
                is_catalyzed = bool(t.get("catalyzed"))
                can_send_new = (
                    prev_sent_cnt == 0
                    and (
                        is_catalyzed
                        or (
                            new_theme_sends_this_tick < INTRADAY_THEME_PER_TICK_CAP
                            and already_sent_themes_today + new_theme_sends_this_tick < INTRADAY_THEME_DAILY_CAP
                        )
                    )
                )
                should_send = can_send_new or is_escalation
                if should_send:
                    themes_to_send.append(t)
                    sent_keys.add(key)
                    if prev_sent_cnt == 0:
                        new_theme_sends_this_tick += 1
                state_updates.append(
                    {
                        "event_key": key,
                        "event_type": EVENT_TYPE_THEME_IGNITE,
                        "subject_code": t["theme_name"],
                        "subject_name": t["theme_name"],
                        "direction": "UP",
                        "state": f"N{cur_cnt}",
                        "severity": 3,
                        "hit_count": int(prev.get("hit_count") or 0) + 1,
                        "first_seen_at": prev.get("first_seen_at") or observed_at,
                        "last_seen_at": observed_at,
                        "last_sent_state": prev.get("last_sent_state"),
                        "last_sent_at": prev.get("last_sent_at"),
                        "cooldown_until": prev.get("cooldown_until"),
                        "evidence": t,
                        "updated_at": observed_at,
                    }
                )

            for p in probes:
                key = f"PATTERN_BOTTOM_PROBE:{p['stock_code']}"
                prev = prev_states.get(key) or {}
                should_send = not str(prev.get("last_sent_state") or "").strip()
                if should_send:
                    probes_to_send.append(p)
                    sent_keys.add(key)
                state_updates.append(
                    {
                        "event_key": key,
                        "event_type": EVENT_TYPE_BOTTOM_PROBE,
                        "subject_code": p["stock_code"],
                        "subject_name": p["short_name"],
                        "direction": "UP",
                        "state": "HIT",
                        "severity": 3 if p.get("near_ma120") else 2,
                        "hit_count": int(prev.get("hit_count") or 0) + 1,
                        "first_seen_at": prev.get("first_seen_at") or observed_at,
                        "last_seen_at": observed_at,
                        "last_sent_state": prev.get("last_sent_state"),
                        "last_sent_at": prev.get("last_sent_at"),
                        "cooldown_until": prev.get("cooldown_until"),
                        "evidence": p,
                        "updated_at": observed_at,
                    }
                )

            delivered = 0
            delivered_ok = False
            markdown = ""
            if themes_to_send or probes_to_send:
                markdown = format_intraday_pattern_wecom_markdown(
                    themes=themes_to_send,
                    probes=probes_to_send,
                    trade_date=trade_date,
                    as_of=observed_at.strftime("%H:%M"),
                )
            try:
                if mode == "live" and markdown:
                    resolve_wh = webhook_getter or get_wecom_webhook
                    send_fn = delivery_fn or deliver_markdown
                    webhook = resolve_wh("intraday", required=True)
                    send_fn(
                        webhook,
                        markdown,
                        engine=main_engine,
                        delivery_kind="intraday_pattern_theme_alert",
                        title="盘中主线首日发酵与底部试盘提醒",
                        webhook_kind="intraday",
                    )
                    delivered = len(themes_to_send) + len(probes_to_send)
                    delivered_ok = True
            finally:
                with main_engine.begin() as conn:
                    for st in state_updates:
                        if delivered_ok and st["event_key"] in sent_keys:
                            st["last_sent_state"] = st["state"]
                            st["last_sent_at"] = observed_at
                            if st["event_type"] == EVENT_TYPE_THEME_IGNITE:
                                st["cooldown_until"] = observed_at + timedelta(minutes=THEME_ESCALATION_COOLDOWN_MINUTES)
                        _upsert_alert_state(conn, trade_day, st)

            return {
                "status": "ok",
                "phase": "intraday",
                "mode": mode,
                "trade_date": trade_date,
                "new_themes": [t["theme_name"] for t in themes_to_send],
                "new_probes": [p["stock_code"] for p in probes_to_send],
                "delivered": delivered,
                "markdown": markdown if mode != "live" else "",
            }


def scan_pattern_theme_close_alerts(
    main_engine: Engine,
    current_engine: Engine | None = None,
    *,
    trade_date: str = "",
    mode: str = "shadow",
    now: datetime | None = None,
    delivery_fn: Callable[..., Any] | None = None,
    webhook_getter: Callable[..., str] | None = None,
    quote_fetcher: Callable[..., dict[str, dict[str, Any]]] | None = None,
    min_snapshot_rows: int = DEFAULT_MIN_SNAPSHOT_ROWS,
) -> dict[str, Any]:
    """Send at most one idempotent post-close WeCom summary for Day-1 themes, relays & bottom probes."""
    observed_at = _as_naive_cn(now or _china_now())
    assert observed_at is not None
    target_date = str(trade_date or observed_at.date().isoformat())[:10]
    trade_day = date.fromisoformat(target_date)
    summary_key = f"PATTERN_CLOSE_SUMMARY:{target_date}"

    is_mysql = getattr(getattr(main_engine, "dialect", None), "name", "") == "mysql"
    lock_cm = mysql_named_lock(main_engine, PATTERN_ALERT_LOCK_NAME, timeout_seconds=1) if is_mysql else nullcontext()

    with _PATTERN_ALERT_DISPATCH_LOCK:
        with lock_cm:
            with main_engine.connect() as conn:
                existing = _load_existing_states(conn, trade_day, (EVENT_TYPE_CLOSE_SUMMARY,))
            prev = existing.get(summary_key) or {}
            if str(prev.get("last_sent_state") or "") == "SENT":
                return {
                    "status": "already_sent",
                    "phase": "close",
                    "trade_date": target_date,
                    "delivered": 0,
                }

            use_formal_kline = _has_today_kline_rows(main_engine, target_date, min_rows=min_snapshot_rows)
            audit_market_rows: dict[str, dict[str, Any]] = {}
            if use_formal_kline:
                theme_scan = scan_theme_ignition_relay(main_engine, trade_date=target_date, top=12)
                probe_scan = scan_bottom_volume_probe(main_engine, trade_date=target_date, top=8)
                all_data = list(theme_scan.get("data") or [])
                day1_raw = [t for t in ((theme_scan.get("themes") or {}).get("day1_ignited") or []) if not t.get("is_continuing")]
                # Attach representative leaders from day1 scan rows for concise display.
                leaders_by_theme: dict[str, list[dict[str, Any]]] = defaultdict(list)
                for row in all_data:
                    if str(row.get("theme_role") or "").startswith("首日"):
                        leaders_by_theme[str(row.get("theme_name") or "")].append(
                            {
                                "stock_code": row["stock_code"],
                                "short_name": row.get("short_name") or row.get("stock_name") or row["stock_code"],
                                "change_pct": _safe_float(row.get("change_pct")),
                                "amount_yi": round(_safe_float(row.get("amount")) / 1e8, 1),
                                "limit_up_locked": bool(row.get("limit_up_locked")),
                            }
                        )
                day1_themes = [
                    {**t, "leaders": leaders_by_theme.get(str(t.get("theme_name") or ""), [])[:3]}
                    for t in day1_raw[:5]
                ]
                relay_candidates = [r for r in all_data if str(r.get("theme_role") or "") == "次日分歧接力"][:5]
                probes = list(probe_scan.get("data") or [])[:6]
                source_label = "收盘正式日线"
                with main_engine.connect() as conn:
                    k_day = conn.execute(
                        text(
                            "SELECT stock_code, change_pct, amount FROM sm_stock_kline "
                            "WHERE trade_date = :d AND k_type = 1 AND adjust_type = 0 AND amount >= 800000000"
                        ),
                        {"d": target_date},
                    ).mappings().all()
                for kr in k_day:
                    kc = str(kr.get("stock_code") or "").strip().zfill(6)
                    if _A_SHARE_RE.fullmatch(kc):
                        audit_market_rows[kc] = dict(kr)
            else:
                if current_engine is None:
                    return {
                        "status": "skipped",
                        "reason": "eod_kline_not_ready",
                        "phase": "close",
                        "trade_date": target_date,
                        "delivered": 0,
                    }
                live_rows, _snap = _load_today_current_snapshot(
                    current_engine,
                    trade_date=target_date,
                    min_rows=min_snapshot_rows,
                    require_close_bell=True,
                )
                if not live_rows:
                    return {
                        "status": "skipped",
                        "reason": "close_snapshot_not_ready",
                        "phase": "close",
                        "trade_date": target_date,
                        "delivered": 0,
                    }
                theme_res = _detect_live_theme_signals(
                    main_engine,
                    live_rows,
                    trade_date=target_date,
                    elapsed_ratio=1.0,
                    include_relay=True,
                )
                day1_themes = theme_res["day1_new_themes"]
                relay_candidates = theme_res["relay_candidates"]
                probes = _detect_live_bottom_probes(
                    main_engine,
                    live_rows,
                    trade_date=target_date,
                    phase="close",
                    quote_fetcher=quote_fetcher,
                )
                source_label = "15:00 收盘快照"
                audit_market_rows = live_rows

            sw_map = _load_sw_l2_map(main_engine)
            _, code_to_concepts = _load_ths_concept_map(main_engine)
            miss_audit = _audit_daily_misses(
                main_engine,
                trade_day=trade_day,
                day1_themes=day1_themes,
                market_rows=audit_market_rows,
                sw_map=sw_map,
                code_to_concepts=code_to_concepts,
            )

            has_signal = bool(day1_themes or relay_candidates or probes)
            markdown = ""
            if has_signal:
                markdown = format_close_pattern_wecom_markdown(
                    day1_themes=day1_themes,
                    relay_candidates=relay_candidates,
                    probes=probes,
                    trade_date=target_date,
                    source_label=source_label,
                    miss_audit=miss_audit,
                )

            delivered = 0
            delivered_ok = False
            try:
                if mode == "live" and markdown:
                    resolve_wh = webhook_getter or get_wecom_webhook
                    send_fn = delivery_fn or deliver_markdown
                    webhook = resolve_wh("intraday", required=True)
                    send_fn(
                        webhook,
                        markdown,
                        engine=main_engine,
                        delivery_kind="close_pattern_theme_alert",
                        title="收盘主线发酵与底部试盘汇总",
                        webhook_kind="intraday",
                    )
                    delivered = 1
                    delivered_ok = True
            finally:
                with main_engine.begin() as conn:
                    state_val = "SENT" if delivered_ok else ("EMPTY" if not has_signal else "READY")
                    _upsert_alert_state(
                        conn,
                        trade_day,
                        {
                            "event_key": summary_key,
                            "event_type": EVENT_TYPE_CLOSE_SUMMARY,
                            "subject_code": target_date,
                            "subject_name": "收盘主线发酵与底部试盘汇总",
                            "direction": "UP",
                            "state": state_val,
                            "severity": 3 if has_signal else 0,
                            "hit_count": int(prev.get("hit_count") or 0) + 1,
                            "first_seen_at": prev.get("first_seen_at") or observed_at,
                            "last_seen_at": observed_at,
                            "last_sent_state": "SENT" if delivered_ok else prev.get("last_sent_state"),
                            "last_sent_at": observed_at if delivered_ok else prev.get("last_sent_at"),
                            "cooldown_until": None,
                            "evidence": {
                                "source": source_label,
                                "day1_themes": [t["theme_name"] for t in day1_themes],
                                "relay_codes": [r["stock_code"] for r in relay_candidates],
                                "probe_codes": [p["stock_code"] for p in probes],
                                "miss_audit": miss_audit,
                            },
                            "updated_at": observed_at,
                        },
                    )

            return {
                "status": "ok" if has_signal else "empty",
                "phase": "close",
                "mode": mode,
                "trade_date": target_date,
                "source": source_label,
                "day1_themes": [t["theme_name"] for t in day1_themes],
                "relay_count": len(relay_candidates),
                "probe_codes": [p["stock_code"] for p in probes],
                "miss_audit": miss_audit,
                "delivered": delivered,
                "markdown": markdown if mode != "live" else "",
            }


def format_prev_mainline_morning_open_markdown(
    *,
    mainlines: Sequence[Mapping[str, Any]],
    relay_picks: Sequence[Mapping[str, Any]],
    prev_trade_date: str,
    trade_date: str,
    as_of: str,
) -> str:
    """Render concise 09:26/09:35 WeCom card for yesterday's mainlines & midcap first-board relay open."""
    lines = [
        f"## 昨日主线早盘竞价与首板接力直推（{trade_date} {as_of}）",
        "",
        f"> 基准交易日：{prev_trade_date}｜客观播报竞价强弱与接力窗口，不构成投资建议、不自动实盘下单；开幅 >+5.5% 不盲追，低开 <+0.5% 不接飞刀。",
        "",
    ]
    if mainlines:
        lines.append("### 昨日强主线今早竞价/开盘承接")
        for m in mainlines[:3]:
            lu_txt = f"/{m['limit_up_count']}板" if int(m.get("limit_up_count") or 0) > 0 else ""
            temp = str(m.get("open_temperature") or "待观察")
            lines.append(
                f"- **{m['theme_name']}**（昨 {m['strong_count']}只{lu_txt}/{m['total_amount_yi']}亿｜今早 **{temp}**）"
            )
            leader_parts = []
            for ld in (m.get("leaders") or [])[:3]:
                chg = ld.get("live_change_pct")
                chg_txt = f"{chg:+.1f}%" if chg is not None else "待成交"
                leader_parts.append(f"`{ld['stock_code']}` {ld['short_name']}({chg_txt})")
            if leader_parts:
                lines.append(f"  - 前排竞价：{'、'.join(leader_parts)}")
            peer_parts = []
            for pr in (m.get("peers") or [])[:3]:
                chg = pr.get("live_change_pct")
                if chg is None:
                    continue
                tag = "温和" if 0.5 <= chg <= 5.5 else ("偏高" if chg > 5.5 else "偏弱")
                peer_parts.append(f"`{pr['stock_code']}` {pr['short_name']}({chg:+.1f}%·{tag})")
            if peer_parts:
                lines.append(f"  - 板块低位/跟风：{'、'.join(peer_parts)}")
        lines.append("")

    if relay_picks:
        lines.append("### 进攻轨·中小盘首板温和接力（+0.5%~+5.5% 窗口）")
        for r in relay_picks[:5]:
            chg = r.get("live_change_pct")
            px = r.get("live_price")
            if chg is None or px is None:
                status = "⏳ 暂无实时竞价"
                quote_txt = f"昨收 {r['prev_close']:.2f}"
            else:
                if 0.5 <= chg <= 5.5:
                    status = "✅ 落入温和区间"
                elif chg > 5.5:
                    status = "⏭️ 开幅偏高不追"
                else:
                    status = "⏭️ 竞价偏弱放弃"
                quote_txt = f"现价 {px:.2f}（{chg:+.2f}%）"
            ind = f"·{r['industry_name']}" if r.get("industry_name") else ""
            lines.append(
                f"- **{r['short_name']}（{r['stock_code']}）**{ind}：{quote_txt}｜**{status}**（昨成交 {r['prev_amount_yi']:.2f}亿）"
            )
        lines.append("")

    return "\n".join(lines).strip()


def scan_prev_mainline_morning_open_alert(
    main_engine: Engine,
    current_engine: Engine | None = None,
    *,
    mode: str = "shadow",
    now: datetime | None = None,
    delivery_fn: Callable[..., Any] | None = None,
    webhook_getter: Callable[..., str] | None = None,
    quote_fetcher: Callable[..., dict[str, dict[str, Any]]] | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """At 09:26-09:42 push ONE idempotent WeCom alert on yesterday's top mainlines + first-board relay auction."""
    observed_at = _as_naive_cn(now or _china_now())
    assert observed_at is not None
    hhmm = observed_at.hour * 60 + observed_at.minute
    if not force and not (MORNING_MAINLINE_OPEN_START_MINUTE <= hhmm <= MORNING_MAINLINE_OPEN_END_MINUTE):
        return {"status": "skipped", "reason": "outside_morning_mainline_window", "delivered": 0}

    trade_day = observed_at.date()
    trade_date = trade_day.isoformat()
    event_key = f"PATTERN_PREV_MAINLINE_OPEN:{trade_date}"
    is_mysql = getattr(getattr(main_engine, "dialect", None), "name", "") == "mysql"
    lock_cm = mysql_named_lock(main_engine, PATTERN_ALERT_LOCK_NAME, timeout_seconds=1) if is_mysql else nullcontext()

    with _PATTERN_ALERT_DISPATCH_LOCK:
        with lock_cm:
            with main_engine.connect() as conn:
                existing = _load_existing_states(conn, trade_day, (EVENT_TYPE_PREV_MAINLINE_OPEN,))
            prev = existing.get(event_key) or {}
            if str(prev.get("last_sent_state") or "") == "SENT":
                return {"status": "already_sent", "trade_date": trade_date, "delivered": 0}

            prev_cutoff = (trade_day - timedelta(days=1)).isoformat()
            prev_dates = _recent_trade_dates(main_engine, prev_cutoff, 1)
            if not prev_dates:
                return {"status": "skipped", "reason": "prior_trade_date_missing", "trade_date": trade_date, "delivered": 0}
            d1 = prev_dates[0]

            with main_engine.connect() as conn:
                k_prev = conn.execute(
                    text(
                        "SELECT stock_code, close, change_pct, amount "
                        "FROM sm_stock_kline "
                        "WHERE trade_date = :d1 AND k_type = 1 AND adjust_type = 0 AND amount > 0"
                    ),
                    {"d1": d1},
                ).mappings().all()
                try:
                    relay_rows = conn.execute(
                        text(
                            "SELECT stock_code, stock_name, score, reason, payload_json "
                            "FROM st_screener_candidate_pool "
                            "WHERE as_of_date = :d1 AND source = 'midcap_first_board_relay' AND status = 'PUBLISHED' "
                            "ORDER BY score DESC, stock_code ASC LIMIT 5"
                        ),
                        {"d1": d1},
                    ).mappings().all()
                except Exception:
                    relay_rows = []

            names = _load_short_names(main_engine)
            sw_map = _load_sw_l2_map(main_engine)
            concept_to_codes, _ = _load_ths_concept_map(main_engine)

            by_code_d1: dict[str, dict[str, Any]] = {}
            ind_strong: dict[str, list[dict[str, Any]]] = defaultdict(list)
            ind_peers: dict[str, list[dict[str, Any]]] = defaultdict(list)
            strong_prev: dict[str, dict[str, Any]] = {}
            for r in k_prev:
                code = str(r.get("stock_code") or "").strip().zfill(6)
                if not _A_SHARE_RE.fullmatch(code):
                    continue
                sname = names.get(code) or code
                if _is_st_name(sname):
                    continue
                close = _safe_float(r.get("close"))
                chg = _safe_float(r.get("change_pct"))
                amt = _safe_float(r.get("amount"))
                if close <= 0:
                    continue
                item = {
                    "stock_code": code,
                    "short_name": sname,
                    "prev_close": close,
                    "change_pct": round(chg, 2),
                    "prev_change_pct": round(chg, 2),
                    "amount": amt,
                    "amount_yi": round(amt / 1e8, 2),
                    "limit_up_locked": chg >= _limit_up_threshold(code),
                }
                by_code_d1[code] = item
                ind = sw_map.get(code)
                if chg >= 5.0 and amt >= 5.0e8:
                    strong_prev[code] = item
                    if ind:
                        ind_strong[ind].append(item)
                elif ind and 1.5 <= chg < _limit_up_threshold(code) and amt >= 3.0e8:
                    ind_peers[ind].append(item)

            raw_themes: list[dict[str, Any]] = []
            for tname, cinfo in _detect_concept_bursts(
                strong_prev,
                concept_to_codes,
                sw_map,
                min_theme_members=3,
                min_theme_amt=30.0e8,
                dedup_overlap=True,
            ).items():
                if not (cinfo["limit_up_count"] >= 2 or cinfo["strong_count"] >= 5):
                    continue
                leaders = sorted(
                    cinfo["hits"],
                    key=lambda x: (-int(bool(x.get("limit_up_locked"))), -x["amount"], -x["prev_change_pct"]),
                )[:3]
                leader_codes = {x["stock_code"] for x in leaders}
                cname = cinfo["concept_name"]
                peers = [
                    by_code_d1[c]
                    for c in (concept_to_codes.get(cname) or ())
                    if c in by_code_d1
                    and c not in leader_codes
                    and not by_code_d1[c]["limit_up_locked"]
                    and 1.5 <= by_code_d1[c]["prev_change_pct"] <= 8.5
                    and by_code_d1[c]["amount"] >= 3.0e8
                ]
                peers.sort(key=lambda x: (-x["amount"], -x["prev_change_pct"]))
                raw_themes.append(
                    {
                        "theme_name": tname,
                        "theme_kind": "concept",
                        "strong_count": cinfo["strong_count"],
                        "limit_up_count": cinfo["limit_up_count"],
                        "total_amount_yi": round(cinfo["total_amt"] / 1e8, 1),
                        "leaders": leaders,
                        "peers": peers[:3],
                        "member_codes": {x["stock_code"] for x in cinfo["hits"]},
                    }
                )

            for ind, members in ind_strong.items():
                total_amt = sum(m["amount"] for m in members)
                lu_cnt = sum(1 for m in members if m["limit_up_locked"])
                max_chg = max((m["prev_change_pct"] for m in members), default=0.0)
                if len(members) >= 3 and total_amt >= 30.0e8 and (lu_cnt >= 1 or max_chg >= 9.5):
                    leaders = sorted(
                        members,
                        key=lambda x: (-int(bool(x.get("limit_up_locked"))), -x["amount"], -x["prev_change_pct"]),
                    )[:3]
                    peers = sorted(ind_peers.get(ind, []), key=lambda x: (-x["amount"], -x["prev_change_pct"]))[:3]
                    raw_themes.append(
                        {
                            "theme_name": ind,
                            "theme_kind": "industry",
                            "strong_count": len(members),
                            "limit_up_count": lu_cnt,
                            "total_amount_yi": round(total_amt / 1e8, 1),
                            "leaders": leaders,
                            "peers": peers,
                            "member_codes": {m["stock_code"] for m in members},
                        }
                    )

            raw_themes.sort(
                key=lambda x: (
                    -int(x["limit_up_count"]),
                    -int(x["strong_count"]),
                    -float(x["total_amount_yi"]),
                    x["theme_name"],
                )
            )
            selected_themes: list[dict[str, Any]] = []
            for th in raw_themes:
                mc = th["member_codes"]
                if any(len(mc & prev_t["member_codes"]) / max(1, min(len(mc), len(prev_t["member_codes"]))) >= 0.60 for prev_t in selected_themes):
                    continue
                selected_themes.append(th)
                if len(selected_themes) >= 3:
                    break

            relay_picks: list[dict[str, Any]] = []
            for rr in relay_rows:
                code = str(rr.get("stock_code") or "").strip().zfill(6)
                if not code:
                    continue
                payload = {}
                try:
                    payload = json.loads(str(rr.get("payload_json") or "{}"))
                except Exception:
                    payload = {}
                d1_info = by_code_d1.get(code) or {}
                prev_close = _safe_float(payload.get("close_price"), _safe_float(d1_info.get("prev_close")))
                prev_amt = _safe_float(payload.get("amount"), _safe_float(d1_info.get("amount")))
                relay_picks.append(
                    {
                        "stock_code": code,
                        "short_name": str(rr.get("stock_name") or names.get(code) or code),
                        "industry_name": str(payload.get("industry_name") or sw_map.get(code) or ""),
                        "prev_close": round(prev_close, 2),
                        "prev_amount_yi": round(prev_amt / 1e8, 2),
                    }
                )

            if not selected_themes and not relay_picks:
                return {"status": "empty", "trade_date": trade_date, "prev_trade_date": d1, "delivered": 0}

            watch_codes: list[str] = []
            seen_codes: set[str] = set()
            for th in selected_themes:
                for item in (*th["leaders"], *th["peers"]):
                    if item["stock_code"] not in seen_codes:
                        seen_codes.add(item["stock_code"])
                        watch_codes.append(item["stock_code"])
            for rp in relay_picks:
                if rp["stock_code"] not in seen_codes:
                    seen_codes.add(rp["stock_code"])
                    watch_codes.append(rp["stock_code"])

            if quote_fetcher is not None:
                live_quotes = quote_fetcher(watch_codes, trade_date=trade_date)
            else:
                live_quotes = fetch_tencent_stock_ohlc(watch_codes, trade_date=trade_date, allow_auction=True)

            missing_codes = [c for c in watch_codes if c not in live_quotes]
            if missing_codes and current_engine is not None:
                day_start = datetime.fromisoformat(trade_date)
                day_end = day_start + timedelta(days=1)
                ph, qparams = _sql_in("mc", missing_codes)
                qparams.update({"t0": day_start, "t1": day_end})
                try:
                    with current_engine.connect() as conn:
                        crows = conn.execute(
                            text(
                                f"SELECT stock_code, short_name, price, change_pct "
                                f"FROM sm_stock_current WHERE stock_code IN ({ph}) "
                                f"AND price > 0 AND snapshot_at >= :t0 AND snapshot_at < :t1"
                            ),
                            qparams,
                        ).mappings().all()
                    for cr in crows:
                        c = str(cr["stock_code"]).strip().zfill(6)
                        live_quotes[c] = {
                            "stock_code": c,
                            "short_name": str(cr.get("short_name") or names.get(c) or c),
                            "close": _safe_float(cr.get("price")),
                            "change_pct": _safe_float(cr.get("change_pct")),
                            "source": "sm_stock_current",
                        }
                except Exception:
                    pass

            if not live_quotes:
                return {"status": "skipped", "reason": "morning_quotes_unavailable", "trade_date": trade_date, "delivered": 0}

            mainlines_out: list[dict[str, Any]] = []
            for th in selected_themes:
                leader_chgs: list[float] = []
                leaders_enriched = []
                for ld in th["leaders"]:
                    q = live_quotes.get(ld["stock_code"])
                    chg = round(_safe_float(q.get("change_pct")), 2) if q else None
                    if chg is not None:
                        leader_chgs.append(chg)
                    leaders_enriched.append({**ld, "live_change_pct": chg})
                peers_enriched = []
                for pr in th["peers"]:
                    q = live_quotes.get(pr["stock_code"])
                    chg = round(_safe_float(q.get("change_pct")), 2) if q else None
                    peers_enriched.append({**pr, "live_change_pct": chg})
                if leader_chgs:
                    avg_chg = sum(leader_chgs) / len(leader_chgs)
                    temp = "强承接" if avg_chg >= 3.0 else ("温和分化" if avg_chg >= 0.0 else "高开兑现/偏弱")
                else:
                    temp = "待观察"
                mainlines_out.append(
                    {
                        "theme_name": th["theme_name"],
                        "theme_kind": th["theme_kind"],
                        "strong_count": th["strong_count"],
                        "limit_up_count": th["limit_up_count"],
                        "total_amount_yi": th["total_amount_yi"],
                        "open_temperature": temp,
                        "leaders": leaders_enriched,
                        "peers": peers_enriched,
                    }
                )

            relay_out: list[dict[str, Any]] = []
            for rp in relay_picks:
                q = live_quotes.get(rp["stock_code"])
                relay_out.append(
                    {
                        **rp,
                        "live_price": round(_safe_float(q.get("close")), 2) if q else None,
                        "live_change_pct": round(_safe_float(q.get("change_pct")), 2) if q else None,
                    }
                )

            markdown = format_prev_mainline_morning_open_markdown(
                mainlines=mainlines_out,
                relay_picks=relay_out,
                prev_trade_date=d1,
                trade_date=trade_date,
                as_of=observed_at.strftime("%H:%M"),
            )
            delivered = 0
            delivered_ok = False
            try:
                if mode == "live" and markdown:
                    resolve_wh = webhook_getter or get_wecom_webhook
                    send_fn = delivery_fn or deliver_markdown
                    webhook = resolve_wh("intraday", required=True)
                    send_fn(
                        webhook,
                        markdown,
                        engine=main_engine,
                        delivery_kind="prev_mainline_morning_open_alert",
                        title="昨日主线早盘竞价与首板接力直推",
                        webhook_kind="intraday",
                    )
                    delivered = 1
                    delivered_ok = True
            finally:
                with main_engine.begin() as conn:
                    _upsert_alert_state(
                        conn,
                        trade_day,
                        {
                            "event_key": event_key,
                            "event_type": EVENT_TYPE_PREV_MAINLINE_OPEN,
                            "subject_code": trade_date,
                            "subject_name": "昨日主线早盘竞价与首板接力直推",
                            "direction": "UP",
                            "state": "SENT" if delivered_ok else "READY",
                            "severity": 3,
                            "hit_count": int(prev.get("hit_count") or 0) + 1,
                            "first_seen_at": prev.get("first_seen_at") or observed_at,
                            "last_seen_at": observed_at,
                            "last_sent_state": "SENT" if delivered_ok else prev.get("last_sent_state"),
                            "last_sent_at": observed_at if delivered_ok else prev.get("last_sent_at"),
                            "cooldown_until": None,
                            "evidence": {
                                "prev_trade_date": d1,
                                "themes": [m["theme_name"] for m in mainlines_out],
                                "relay_codes": [r["stock_code"] for r in relay_out],
                            },
                            "updated_at": observed_at,
                        },
                    )

            return {
                "status": "ok",
                "phase": "morning_open",
                "mode": mode,
                "trade_date": trade_date,
                "prev_trade_date": d1,
                "themes": [m["theme_name"] for m in mainlines_out],
                "relay_codes": [r["stock_code"] for r in relay_out],
                "delivered": delivered,
                "markdown": markdown if mode != "live" else "",
            }


__all__ = [
    "CLOSE_WINDOW_END_MINUTE",
    "CLOSE_WINDOW_START_MINUTE",
    "EVENT_PREMARKET_END_MINUTE",
    "EVENT_PREMARKET_START_MINUTE",
    "INTRADAY_END_MINUTE",
    "INTRADAY_START_MINUTE",
    "MORNING_MAINLINE_OPEN_END_MINUTE",
    "MORNING_MAINLINE_OPEN_START_MINUTE",
    "fetch_tencent_stock_ohlc",
    "format_close_pattern_wecom_markdown",
    "format_intraday_pattern_wecom_markdown",
    "format_premarket_event_concept_wecom_markdown",
    "format_prev_mainline_morning_open_markdown",
    "scan_overnight_event_concept_premarket",
    "scan_pattern_theme_close_alerts",
    "scan_pattern_theme_intraday_alerts",
    "scan_prev_mainline_morning_open_alert",
]
