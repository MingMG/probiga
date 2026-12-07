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
    _is_st_name,
    _limit_up_threshold,
    _load_short_names,
    _load_sw_l2_map,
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

INTRADAY_START_MINUTE = 9 * 60 + 40
INTRADAY_END_MINUTE = 15 * 60
CLOSE_WINDOW_START_MINUTE = 15 * 60 + 1
CLOSE_WINDOW_END_MINUTE = 15 * 60 + 10
INTRADAY_SCAN_INTERVAL_MINUTES = 5
THEME_ESCALATION_COOLDOWN_MINUTES = 60
THEME_ESCALATION_MIN_DELTA = 3
DEFAULT_MIN_SNAPSHOT_ROWS = 3000

EVENT_TYPE_TICK = "PATTERN_ALERT_TICK"
EVENT_TYPE_THEME_IGNITE = "PATTERN_THEME_IGNITE"
EVENT_TYPE_BOTTOM_PROBE = "PATTERN_BOTTOM_PROBE"
EVENT_TYPE_CLOSE_SUMMARY = "PATTERN_CLOSE_SUMMARY"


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
                if close_px <= 0 or open_px <= 0 or high_px <= 0 or not math.isfinite(change_pct):
                    continue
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
        for code, r in by_day[prev_day].items():
            name = names.get(code) or code
            if _is_st_name(name):
                continue
            ind = sw_map.get(code)
            if not ind:
                continue
            chg = _safe_float(r.get("change_pct"))
            amt = _safe_float(r.get("amount"))
            if chg >= 5.0 and amt >= eod_stock_amt:
                grouped[ind].append((code, chg, amt))
        for ind, vals in grouped.items():
            total_amt = sum(v[2] for v in vals)
            if len(vals) >= min_theme_members and total_amt >= eod_theme_amt:
                existing = prev_active.get(ind)
                if not existing or len(vals) > existing["strong_count"]:
                    prev_active[ind] = {
                        "theme_name": ind,
                        "ignite_date": prev_day,
                        "strong_count": len(vals),
                        "total_amount_yi": round(total_amt / 1e8, 1),
                    }

    ratio = max(0.25, min(1.0, float(elapsed_ratio)))
    live_stock_amt = max(1.5e8, eod_stock_amt * ratio)
    live_theme_amt = max(10.0e8, eod_theme_amt * ratio)

    today_grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for code, r in live_rows.items():
        name = str(r.get("short_name") or names.get(code) or code)
        if _is_st_name(name):
            continue
        ind = sw_map.get(code)
        if not ind:
            continue
        chg = _safe_float(r.get("change_pct"))
        amt = _safe_float(r.get("amount"))
        if chg >= 5.0 and amt >= live_stock_amt:
            today_grouped[ind].append(
                {
                    "stock_code": code,
                    "short_name": name,
                    "price": round(_safe_float(r.get("price")), 2),
                    "change_pct": round(chg, 2),
                    "amount": amt,
                    "amount_yi": round(amt / 1e8, 1),
                    "limit_up_locked": chg >= _limit_up_threshold(code),
                }
            )

    day1_new_themes: list[dict[str, Any]] = []
    for ind, members in today_grouped.items():
        if ind in prev_active:
            continue
        total_amt = sum(m["amount"] for m in members)
        if len(members) >= min_theme_members and total_amt >= live_theme_amt:
            leaders = sorted(members, key=lambda x: (-x["amount"], -x["change_pct"]))[:4]
            day1_new_themes.append(
                {
                    "theme_name": ind,
                    "ignite_date": trade_date,
                    "strong_count": len(members),
                    "total_amount_yi": round(total_amt / 1e8, 1),
                    "leaders": leaders,
                }
            )
    day1_new_themes.sort(key=lambda x: (-x["strong_count"], -x["total_amount_yi"], x["theme_name"]))

    relay_candidates: list[dict[str, Any]] = []
    if include_relay and prev_active:
        for code, r0 in live_rows.items():
            ind = sw_map.get(code)
            if not ind or ind not in prev_active:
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
            tinfo = prev_active[ind]
            invalidation = round(max(ref_mid * 0.97, c0 * 0.94), 2)
            confirm_low = round(min(c0, max(ref_mid, c0 * 0.985)), 2)
            confirm_high = round(c0 * 1.015, 2)
            relay_candidates.append(
                {
                    "stock_code": code,
                    "short_name": name,
                    "theme_name": ind,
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
    start_date = (date.fromisoformat(d1) - timedelta(days=195)).isoformat()
    ph, hparams = _sql_in("lbp", cand_codes)
    hparams.update({"s": start_date, "d1": d1})
    with main_engine.connect() as conn:
        hist_rows = conn.execute(
            text(
                f"SELECT /*+ MAX_EXECUTION_TIME(25000) INDEX(sm_stock_kline idx_kline_code_type_date) */ "
                f"stock_code, trade_date, open, high, low, close, volume "
                f"FROM sm_stock_kline "
                f"WHERE stock_code IN ({ph}) AND k_type = 1 AND adjust_type = 0 "
                f"AND trade_date BETWEEN :s AND :d1 "
                f"ORDER BY stock_code, trade_date DESC"
            ),
            hparams,
        ).mappings().all()

    by_code: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in hist_rows:
        by_code[str(row["stock_code"]).strip().zfill(6)].append(dict(row))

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
) -> str:
    """Render concise post-close WeCom summary covering Day-1 themes, next-day relays, and bottom probes."""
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

    return "\n".join(lines).strip()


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
                    (EVENT_TYPE_TICK, EVENT_TYPE_THEME_IGNITE, EVENT_TYPE_BOTTOM_PROBE),
                )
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

            for t in theme_res["day1_new_themes"]:
                key = f"PATTERN_THEME_IGNITE:{t['theme_name']}"
                prev = prev_states.get(key) or {}
                prev_sent_cnt = _parse_theme_count(prev.get("last_sent_state") or "")
                cd_until = _as_naive_cn(prev.get("cooldown_until"))
                cd_ok = cd_until is None or observed_at >= cd_until
                cur_cnt = int(t["strong_count"])
                should_send = (prev_sent_cnt == 0) or (
                    cur_cnt >= prev_sent_cnt + THEME_ESCALATION_MIN_DELTA and cd_ok
                )
                if should_send:
                    themes_to_send.append(t)
                    sent_keys.add(key)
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

            has_signal = bool(day1_themes or relay_candidates or probes)
            markdown = ""
            if has_signal:
                markdown = format_close_pattern_wecom_markdown(
                    day1_themes=day1_themes,
                    relay_candidates=relay_candidates,
                    probes=probes,
                    trade_date=target_date,
                    source_label=source_label,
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
                "delivered": delivered,
                "markdown": markdown if mode != "live" else "",
            }


__all__ = [
    "CLOSE_WINDOW_END_MINUTE",
    "CLOSE_WINDOW_START_MINUTE",
    "INTRADAY_END_MINUTE",
    "INTRADAY_START_MINUTE",
    "fetch_tencent_stock_ohlc",
    "format_close_pattern_wecom_markdown",
    "format_intraday_pattern_wecom_markdown",
    "scan_pattern_theme_close_alerts",
    "scan_pattern_theme_intraday_alerts",
]
