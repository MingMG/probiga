"""Lightweight 10-second intraday holding fast monitor (Tencent primary, Eastmoney fallback)."""

from __future__ import annotations

from datetime import date, datetime, timedelta
import logging
import os
from pathlib import Path
import threading
from time import monotonic
from typing import Any, Callable, Mapping, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.common.holding_t0_alert import (
    _num,
    _pos,
    evaluate_intraday_t0_pullback,
    load_holding_intraday_bars,
    load_holding_live_news,
    resolve_intraday_vwap,
)
from server.common.qmt_attestation_contract import canonical_digest

LOGGER = logging.getLogger(__name__)
FAST_CYCLE_SECONDS = 10
NEWS_REFRESH_SECONDS = 60
PROFILE_REFRESH_SECONDS = 900
MAX_OVERLAY_AGE_SECONDS = 30

_STATE_LOCK = threading.Lock()
_STOP_EVENT = threading.Event()
_START_LOCK = threading.Lock()
_THREAD: threading.Thread | None = None

_SESSION_MEMORY: dict[str, dict[str, Any]] = {}
_TRADE_DAY_CACHE: dict[str, bool] = {}
_LATEST_SNAPSHOT: dict[str, Any] | None = None


def reset_fast_monitor_memory() -> None:
    """Clear in-memory bar/quote caches (used by deterministic tests)."""
    with _STATE_LOCK:
        _SESSION_MEMORY.clear()
        _TRADE_DAY_CACHE.clear()
        global _LATEST_SNAPSHOT
        _LATEST_SNAPSHOT = None


def is_fast_monitor_window(now: datetime) -> bool:
    """True during China A-share active session windows (09:25-11:32, 12:58-15:02 Mon-Fri)."""
    if now.weekday() >= 5:
        return False
    hhmm = now.hour * 100 + now.minute
    return (925 <= hhmm <= 1132) or (1258 <= hhmm <= 1502)


def _is_trade_day_cached(engine: Engine, day: date) -> bool:
    key = day.isoformat()
    with _STATE_LOCK:
        cached = _TRADE_DAY_CACHE.get(key)
    if cached is not None:
        return cached
    from biz.intraday_alert.core import _is_trade_day

    is_td = bool(_is_trade_day(engine, day))
    with _STATE_LOCK:
        if len(_TRADE_DAY_CACHE) > 16:
            _TRADE_DAY_CACHE.clear()
        _TRADE_DAY_CACHE[key] = is_td
    return is_td


def fetch_holding_fast_quotes(
    codes: Sequence[str],
    *,
    timeout_seconds: float = 2.5,
) -> dict[str, dict[str, Any]]:
    """Fetch holding live OHLC/VWAP via Tencent primary (~76ms) + Eastmoney fallback (~337ms)."""
    clean = sorted({str(c or "").strip().zfill(6) for c in codes if str(c or "").strip()})
    if not clean:
        return {}
    from server.trading_v2.public_quote_failover import (
        _fetch_eastmoney_batch,
        _fetch_tencent_batch,
    )

    quotes: dict[str, dict[str, Any]] = {}
    try:
        tx = _fetch_tencent_batch(clean, timeout_seconds=timeout_seconds)
        for code, row in tx.items():
            vwap = resolve_intraday_vwap(
                avg_price=row.get("vwap"),
                amount=row.get("amount"),
                volume=row.get("volume"),
                low_price=row.get("low"),
                high_price=row.get("high"),
                price=row.get("price"),
            )
            quotes[code] = {**row, "vwap": vwap, "provider": "tencent_10s"}
    except Exception as exc:
        LOGGER.debug("fast tencent quote batch failed: %s", type(exc).__name__)

    missing = [code for code in clean if code not in quotes]
    if missing:
        try:
            em = _fetch_eastmoney_batch(missing, timeout_seconds=timeout_seconds + 0.5)
            for code, row in em.items():
                vwap = resolve_intraday_vwap(
                    amount=row.get("amount"),
                    volume=row.get("volume"),
                    low_price=row.get("low"),
                    high_price=row.get("high"),
                    price=row.get("price"),
                )
                quotes[code] = {**row, "vwap": vwap, "provider": "eastmoney_10s"}
        except Exception as exc:
            LOGGER.debug("fast eastmoney fallback failed: %s", type(exc).__name__)
    return quotes


def _session_bucket(trade_date: str) -> dict[str, Any]:
    bucket = _SESSION_MEMORY.get(trade_date)
    if bucket is None:
        if len(_SESSION_MEMORY) >= 4:
            _SESSION_MEMORY.clear()
        bucket = {
            "seeded_codes": set(),
            "bars": {},
            "peak_times": {},
            "low_prices": {},
            "high_prices": {},
            "open_prices": {},
            "pre_closes": {},
            "news_mono": 0.0,
            "news_map": {},
            "profile_mono": 0.0,
            "profiles": {},
        }
        _SESSION_MEMORY[trade_date] = bucket
    return bucket


def _filter_holding_risks(rows_list: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    filtered: list[dict[str, Any]] = []
    for row in rows_list:
        if int(row.get("shares") or 0) <= 0:
            continue
        watch = row.get("watch_analysis") or {}
        guard = str((watch.get("drawdown_guard") or {}).get("level") or "").upper()
        advice = str(watch.get("operation_advice") or "")
        t0 = row.get("t0_pullback_alert") or watch.get("t0_pullback_alert") or {}
        news_hits = [
            nh for nh in (row.get("holding_news_hits") or [])
            if str((nh or {}).get("direction") or "") in {"RISK", "CATALYST"}
        ]
        profit_pct = _num(row.get("profit_pct"))
        if (
            row.get("macro_risk_triggered")
            or (t0 and (t0.get("triggered") or t0.get("buyback_triggered")))
            or news_hits
            or guard in {"HIGH", "MEDIUM"}
            or (profit_pct is not None and profit_pct <= -2)
            or any(tok in advice for tok in ("卖", "减", "风险", "止损", "做T", "接回"))
        ):
            filtered.append(dict(row))
    filtered.sort(key=lambda r: float(_num(r.get("profit_pct")) or 0.0))
    return filtered


def run_holding_fast_cycle(
    main_engine: Engine,
    kline_engine: Engine | None = None,
    *,
    now: datetime | None = None,
    mode: str = "live",
    quote_fetcher: Callable[..., dict[str, dict[str, Any]]] | None = None,
    dispatch_fn: Callable[..., int] | None = None,
) -> dict[str, Any]:
    """Run one 10-second fast scan over active holdings, update memory overlay, and dispatch WeCom."""
    from biz.intraday_alert.core import china_now, dispatch_holding_alert_notifications
    from server.api.routers import hot_data

    observed_at = (now or china_now()).replace(tzinfo=None, microsecond=0)
    trade_date = observed_at.date().isoformat()
    hhmm_now = observed_at.strftime("%H:%M")

    with main_engine.connect() as conn:
        holdings = [
            dict(r)
            for r in conn.execute(
                text(
                    "SELECT stock_code, short_name, cost_price, shares, position_date "
                    "FROM st_user_portfolio WHERE shares > 0 ORDER BY id"
                )
            ).mappings().all()
        ]
    if not holdings:
        return {"status": "empty", "checked": 0, "triggered": 0, "delivered": 0}

    codes = [str(h["stock_code"]).strip().zfill(6) for h in holdings]
    binds = ", ".join(f":c{i}" for i in range(len(codes)))
    c_params: dict[str, Any] = {f"c{i}": c for i, c in enumerate(codes)}

    today_trades_map: dict[str, list[dict[str, Any]]] = {}
    try:
        with main_engine.connect() as conn:
            t_rows = conn.execute(
                text(
                    f"SELECT stock_code, trans_type, price, shares, source "
                    f"FROM st_portfolio_trans_log WHERE stock_code IN ({binds}) "
                    "AND trans_date = :td AND COALESCE(source,'') NOT IN ('initial','broker_balance') ORDER BY stock_code, id"
                ),
                {**c_params, "td": trade_date},
            ).mappings().all()
        for tr in t_rows:
            tc = str(tr.get("stock_code") or "").strip().zfill(6)
            today_trades_map.setdefault(tc, []).append(dict(tr))
    except Exception:
        today_trades_map = {}

    mono_now = monotonic()
    with _STATE_LOCK:
        bucket = _session_bucket(trade_date)
        unseeded = [c for c in codes if c not in bucket["seeded_codes"]]
        need_profiles = (mono_now - float(bucket["profile_mono"])) >= PROFILE_REFRESH_SECONDS or not bucket["profiles"]
        need_news = (mono_now - float(bucket["news_mono"])) >= NEWS_REFRESH_SECONDS

    if unseeded:
        seeded_bars = load_holding_intraday_bars(main_engine, kline_engine, codes=unseeded, trade_date=trade_date)
    else:
        seeded_bars = {}

    profiles_fresh: dict[str, str] | None = None
    if need_profiles:
        profiles_fresh = {}
        try:
            with main_engine.connect() as conn:
                p_rows = conn.execute(
                    text(f"SELECT stock_code, industry FROM sm_stock_snapshot WHERE stock_code IN ({binds})"),
                    c_params,
                ).mappings().all()
            for pr in p_rows:
                profiles_fresh[str(pr.get("stock_code") or "").strip().zfill(6)] = str(pr.get("industry") or "")
        except Exception:
            profiles_fresh = {}

    news_fresh: dict[str, list[dict[str, Any]]] | None = None
    if need_news:
        news_fresh = load_holding_live_news(main_engine, holdings, trade_date=trade_date)

    quotes = (quote_fetcher or fetch_holding_fast_quotes)(codes)

    with _STATE_LOCK:
        bucket = _session_bucket(trade_date)
        for c in unseeded:
            bucket["seeded_codes"].add(c)
            b = seeded_bars.get(c) or {}
            if b.get("bars"):
                bucket["bars"][c] = [dict(pt) for pt in b["bars"]]
            if b.get("high"):
                bucket["high_prices"][c] = float(b["high"])
            if b.get("peak_time"):
                bucket["peak_times"][c] = str(b["peak_time"])
            if b.get("low"):
                bucket["low_prices"][c] = float(b["low"])
            if b.get("open"):
                bucket["open_prices"][c] = float(b["open"])
            if b.get("pre_close"):
                bucket["pre_closes"][c] = float(b["pre_close"])
        if profiles_fresh is not None:
            bucket["profiles"] = profiles_fresh
            bucket["profile_mono"] = mono_now
        if news_fresh is not None:
            bucket["news_map"] = news_fresh
            bucket["news_mono"] = mono_now

        profiles_snap = dict(bucket["profiles"])
        news_snap = dict(bucket["news_map"])

        overlay_quotes: dict[str, dict[str, Any]] = {}
        overlay_bars: dict[str, dict[str, Any]] = {}
        eval_inputs: list[tuple[dict[str, Any], dict[str, Any], dict[str, Any]]] = []

        for h in holdings:
            code = str(h["stock_code"]).strip().zfill(6)
            q = dict(quotes.get(code) or {})
            px = _pos(q.get("price"))
            if px is not None:
                src_dt = q.get("source_time")
                src_hhmm = src_dt.strftime("%H:%M") if isinstance(src_dt, datetime) else hhmm_now
                bar_list = bucket["bars"].setdefault(code, [])
                cur_high = _pos(q.get("high")) or px
                cur_low = _pos(q.get("low")) or px
                cur_open = _pos(q.get("open"))
                cur_pre = _pos(q.get("pre_close"))

                prev_high = bucket["high_prices"].get(code)
                if prev_high is None or cur_high > prev_high:
                    bucket["high_prices"][code] = cur_high
                    if cur_high <= px * 1.002 or not bucket["peak_times"].get(code):
                        bucket["peak_times"][code] = src_hhmm
                prev_low = bucket["low_prices"].get(code)
                if prev_low is None or cur_low < prev_low:
                    bucket["low_prices"][code] = cur_low
                if cur_open is not None and not bucket["open_prices"].get(code):
                    bucket["open_prices"][code] = cur_open
                if cur_pre is not None:
                    bucket["pre_closes"][code] = cur_pre

                bar_point = {
                    "time": src_hhmm,
                    "price": px,
                    "avg_price": _pos(q.get("vwap")),
                    "volume": _pos(q.get("volume")),
                    "amount": _pos(q.get("amount")),
                }
                if bar_list and bar_list[-1].get("time") == src_hhmm:
                    bar_list[-1] = bar_point
                else:
                    bar_list.append(bar_point)
                    if len(bar_list) > 260:
                        del bar_list[:-260]

            bar_state = {
                "open": bucket["open_prices"].get(code),
                "high": bucket["high_prices"].get(code),
                "low": bucket["low_prices"].get(code),
                "close": px if px is not None else (bucket["bars"].get(code) or [{}])[-1].get("price"),
                "pre_close": bucket["pre_closes"].get(code),
                "vwap": _pos(q.get("vwap")) or (bucket["bars"].get(code) or [{}])[-1].get("avg_price"),
                "amount": _pos(q.get("amount")),
                "volume": _pos(q.get("volume")),
                "peak_time": bucket["peak_times"].get(code) or "",
                "latest_time": (
                    q["source_time"].isoformat(sep=" ", timespec="seconds")
                    if isinstance(q.get("source_time"), datetime)
                    else observed_at.isoformat(sep=" ", timespec="seconds")
                ),
                "bars": [dict(pt) for pt in (bucket["bars"].get(code) or [])],
            }
            if q:
                px_val = _pos(q.get("price"))
                pre_val = _pos(q.get("pre_close")) or bucket["pre_closes"].get(code)
                overlay_quotes[code] = {
                    **q,
                    "source": str(q.get("provider") or "tencent_10s"),
                    "change": round(px_val - pre_val, 4) if (px_val is not None and pre_val) else q.get("change"),
                    "quote_age_seconds": 0,
                    "snapshot_at": bar_state["latest_time"],
                }
            overlay_bars[code] = bar_state
            eval_inputs.append((h, q, bar_state))

    portfolio_rows: list[dict[str, Any]] = []
    triggered_alerts: list[dict[str, Any]] = []
    for h, q, bar_state in eval_inputs:
        code = str(h["stock_code"]).strip().zfill(6)
        shares = int(h.get("shares") or 0)
        cost_px = float(h.get("cost_price") or 0.0)
        cur_px = float(_pos(q.get("price")) or _pos(bar_state.get("close")) or 0.0)
        pre_px = _pos(q.get("pre_close")) or _pos(bar_state.get("pre_close"))
        chg_pct = _num(q.get("change_pct"))
        if chg_pct is None and cur_px > 0 and pre_px:
            chg_pct = round((cur_px / pre_px - 1.0) * 100.0, 2)

        trades = hot_data.portfolio_day_trades(today_trades_map.get(code, []))
        pos_date = str(h.get("position_date") or "")[:10]
        t1_blocked = bool(pos_date and pos_date >= trade_date)
        trade_state = hot_data._portfolio_today_trade_state(shares, trades)
        sellable_shares = 0 if (shares <= 0 or t1_blocked) else max(0, shares - int(trade_state.get("today_buy_shares") or 0))
        sold_qty = int(trade_state.get("today_sell_shares") or 0)
        sold_amt = float(trade_state.get("today_sell_amount") or 0.0)
        news_hits = news_snap.get(code, [])
        direct_risk = next((nh for nh in news_hits if str(nh.get("direction") or "") == "RISK"), None)
        display_name = str(q.get("short_name") or h.get("short_name") or code).strip()

        t0_alert = evaluate_intraday_t0_pullback(
            stock_code=code,
            short_name=display_name,
            price=cur_px if cur_px > 0 else None,
            open_price=bar_state.get("open"),
            high_price=bar_state.get("high"),
            low_price=bar_state.get("low"),
            pre_close=pre_px,
            vwap=bar_state.get("vwap"),
            amount=bar_state.get("amount"),
            volume=bar_state.get("volume"),
            shares=shares,
            sellable_shares=sellable_shares,
            t1_blocked=t1_blocked,
            cost_price=cost_px,
            trade_date=trade_date,
            as_of=bar_state.get("latest_time") or hhmm_now,
            peak_time=bar_state.get("peak_time") or "",
            minute_bars=bar_state.get("bars") or (),
            today_sell_shares=sold_qty,
            today_avg_sell_price=(sold_amt / sold_qty) if sold_qty > 0 and sold_amt > 0 else None,
            news_hits=news_hits,
        )

        profit = round((cur_px - cost_px) * shares, 2) if (shares > 0 and cur_px > 0 and cost_px > 0) else None
        profit_pct = round((cur_px / cost_px - 1.0) * 100.0, 2) if (shares > 0 and cur_px > 0 and cost_px > 0) else None
        chg_amt = round(cur_px - pre_px, 4) if (cur_px > 0 and pre_px) else None
        today_profit = hot_data._portfolio_day_profit(
            shares, cur_px, cur_px if cur_px > 0 else None, chg_amt, pre_px, chg_pct, code, trades, trade_date,
        )

        row_dict: dict[str, Any] = {
            "stock_code": code,
            "short_name": str(h.get("short_name") or display_name),
            "display_name": display_name,
            "shares": shares,
            "sellable_shares": sellable_shares,
            "t1_blocked": t1_blocked,
            "cost_price": cost_px,
            "cur_price": cur_px if cur_px > 0 else None,
            "change_pct": chg_pct,
            "profit": profit,
            "profit_pct": profit_pct,
            "today_profit": today_profit,
            "today_sell_shares": sold_qty,
            "industry_name": profiles_snap.get(code, ""),
            "quote_status": "fresh" if q else "stale",
            "quote_source": str(q.get("provider") or "sm_stock_minute"),
            "quote_trade_date": trade_date,
            "snapshot_at": bar_state.get("latest_time") or "",
            "flow_status": "unavailable",
            "holding_news_hits": news_hits,
            "macro_risk_triggered": bool(direct_risk is not None),
            "macro_risk_reason": f"[{direct_risk.get('publish_time') or '最新'}] {direct_risk.get('title')}" if direct_risk else "",
            "t0_pullback_alert": t0_alert,
        }
        row_dict["watch_analysis"] = hot_data._portfolio_build_watch_analysis(row_dict)
        portfolio_rows.append(row_dict)

        actionable_news = [nh for nh in news_hits if str(nh.get("direction") or "") in {"RISK", "CATALYST"}]
        if t0_alert.get("triggered") or t0_alert.get("buyback_triggered") or actionable_news:
            triggered_alerts.append(t0_alert)

    delivered = 0
    if triggered_alerts:
        delivered = (dispatch_fn or dispatch_holding_alert_notifications)(
            main_engine,
            triggered_alerts,
            mode=mode,
            now=observed_at,
        )

    obs_hhmm = observed_at.hour * 100 + observed_at.minute
    if 1445 <= obs_hhmm <= 1455:
        try:
            from biz.intraday_alert.core import scan_holding_t0_eod_buyback_decision

            scan_holding_t0_eod_buyback_decision(
                main_engine,
                kline_engine,
                mode=mode,
                now=observed_at,
                live_quotes=overlay_quotes,
            )
        except Exception as exc:
            LOGGER.warning("holding t0 eod buyback decision skipped: %s", type(exc).__name__)

    risk_rows = _filter_holding_risks(portfolio_rows)
    obs_iso = observed_at.isoformat(timespec="seconds")
    portfolio_payload = {
        "holdingCount": len(portfolio_rows),
        "data": portfolio_rows,
        "risks": risk_rows,
        "fast_cycle_seconds": FAST_CYCLE_SECONDS,
        "updated_at": obs_iso,
    }
    component_payload = {
        "requested_date": trade_date,
        "trade_date": trade_date,
        "version": canonical_digest(portfolio_payload),
        "observation": {
            "source_at": obs_iso,
            "received_at": obs_iso,
            "state": "fresh" if overlay_quotes else "delayed",
            "cycle_seconds": FAST_CYCLE_SECONDS,
        },
        "portfolio": portfolio_payload,
    }
    global _LATEST_SNAPSHOT
    with _STATE_LOCK:
        _LATEST_SNAPSHOT = {
            "trade_date": trade_date,
            "captured_at": observed_at,
            "quotes": overlay_quotes,
            "bars": overlay_bars,
            "component": component_payload,
        }
    return {
        "status": "ok",
        "trade_date": trade_date,
        "checked": len(holdings),
        "quoted": len(overlay_quotes),
        "triggered": len(triggered_alerts),
        "delivered": delivered,
    }


def get_fast_portfolio_overlay(trade_date: str, *, now: datetime | None = None) -> dict[str, Any] | None:
    """Return fresh <=30s in-memory quotes and rolling minute bars for the target trade_date."""
    from biz.intraday_alert.core import china_now

    ref_now = (now or china_now()).replace(tzinfo=None)
    with _STATE_LOCK:
        snap = _LATEST_SNAPSHOT
    if not snap or snap.get("trade_date") != str(trade_date)[:10]:
        return None
    captured = snap.get("captured_at")
    if not isinstance(captured, datetime) or (ref_now - captured).total_seconds() > MAX_OVERLAY_AGE_SECONDS:
        return None
    return {"quotes": dict(snap["quotes"]), "bars": dict(snap["bars"]), "captured_at": captured}


def get_fast_portfolio_component(trade_date: str, *, now: datetime | None = None) -> dict[str, Any] | None:
    """Return latest 10s portfolio_alerts component for WebSocket stream delivery."""
    from biz.intraday_alert.core import china_now

    ref_now = (now or china_now()).replace(tzinfo=None)
    with _STATE_LOCK:
        snap = _LATEST_SNAPSHOT
    if not snap or snap.get("trade_date") != str(trade_date)[:10]:
        return None
    captured = snap.get("captured_at")
    if not isinstance(captured, datetime) or (ref_now - captured).total_seconds() > MAX_OVERLAY_AGE_SECONDS:
        return None
    return dict(snap["component"])


def _monitor_loop() -> None:
    import fcntl

    fd = None
    try:
        from biz.intraday_alert.core import china_now
        from server.api.routers._engine import get_engine
        from server.common.kline_data import get_kline_engine
        from server.common.trading_day_store import journal_runtime_root

        lock_path = journal_runtime_root() / "holding-fast-monitor.lock"
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        main_eng = get_engine()
        kline_eng = get_kline_engine()
    except Exception:
        LOGGER.exception("holding fast monitor startup/lock skipped")
        if fd is not None:
            os.close(fd)
        return

    premarket_sent_date = ""
    event_premarket_sent_date = ""
    event_premarket_last_check: float | None = None
    mainline_open_sent_date = ""
    mainline_open_last_check: float | None = None
    pool_news_last_check: float | None = None
    try:
        while not _STOP_EVENT.is_set():
            started = monotonic()
            try:
                now = china_now().replace(tzinfo=None)
                hhmm = now.hour * 100 + now.minute
                today_iso = now.date().isoformat()
                if (
                    now.weekday() < 5
                    and 905 <= hhmm <= 925
                    and premarket_sent_date != today_iso
                    and _is_trade_day_cached(main_eng, now.date())
                ):
                    from biz.intraday_alert.core import scan_holding_t0_premarket_plan

                    pm_res = scan_holding_t0_premarket_plan(main_eng, kline_eng, mode="live", now=now)
                    if pm_res.get("status") == "already_sent" or int(pm_res.get("delivered") or 0) > 0:
                        premarket_sent_date = today_iso
                if (
                    now.weekday() < 5
                    and 908 <= hhmm <= 925
                    and event_premarket_sent_date != today_iso
                    and (event_premarket_last_check is None or (started - event_premarket_last_check) >= 300.0)
                    and _is_trade_day_cached(main_eng, now.date())
                ):
                    from server.common.pattern_theme_alert import scan_overnight_event_concept_premarket

                    event_premarket_last_check = started
                    ev_res = scan_overnight_event_concept_premarket(main_eng, mode="live", now=now)
                    if ev_res.get("status") == "already_sent" or int(ev_res.get("delivered") or 0) > 0:
                        event_premarket_sent_date = today_iso
                if (
                    now.weekday() < 5
                    and 926 <= hhmm <= 940
                    and mainline_open_sent_date != today_iso
                    and (mainline_open_last_check is None or (started - mainline_open_last_check) >= 60.0)
                    and _is_trade_day_cached(main_eng, now.date())
                ):
                    from server.common.pattern_theme_alert import scan_prev_mainline_morning_open_alert

                    mainline_open_last_check = started
                    mo_res = scan_prev_mainline_morning_open_alert(main_eng, None, mode="live", now=now)
                    if mo_res.get("status") in {"already_sent", "empty"} or int(mo_res.get("delivered") or 0) > 0:
                        mainline_open_sent_date = today_iso
                if is_fast_monitor_window(now) and _is_trade_day_cached(main_eng, now.date()):
                    run_holding_fast_cycle(main_eng, kline_eng, now=now, mode="live")
                    if pool_news_last_check is None or (started - pool_news_last_check) >= 60.0:
                        from biz.intraday_alert.core import scan_candidate_pool_live_alerts

                        pool_news_last_check = started
                        try:
                            scan_candidate_pool_live_alerts(main_eng, mode="live", now=now)
                        except Exception as pool_exc:
                            LOGGER.warning("candidate pool live news scan failed: %s", type(pool_exc).__name__)
            except Exception as exc:
                LOGGER.warning("holding fast monitor cycle failed: %s", type(exc).__name__)
            _STOP_EVENT.wait(max(1.0, FAST_CYCLE_SECONDS - (monotonic() - started)))
    except Exception:
        LOGGER.exception("holding fast monitor loop crashed")
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def start_holding_fast_monitor() -> None:
    """Start persistent 10-second holding monitor on POSIX production API server."""
    global _THREAD
    if os.name != "posix" or os.environ.get("PROBIGA_DEPLOYMENT_MODE") != "production":
        return
    with _START_LOCK:
        if _THREAD and _THREAD.is_alive():
            return
        _STOP_EVENT.clear()
        _THREAD = threading.Thread(target=_monitor_loop, name="holding-fast-monitor", daemon=True)
        _THREAD.start()


def stop_holding_fast_monitor() -> None:
    """Signal and join the persistent 10-second holding monitor cleanly."""
    global _THREAD
    _STOP_EVENT.set()
    if _THREAD:
        _THREAD.join(timeout=5)
        _THREAD = None
