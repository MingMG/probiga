"""Exact-session market breadth and ranking observations for the home page."""
from __future__ import annotations

import json
import logging
import math
import os
import re
import sqlite3
from collections import OrderedDict, defaultdict
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from threading import Lock
from statistics import median
from time import monotonic
from zoneinfo import ZoneInfo

from fastapi import APIRouter, HTTPException, Query
from sqlalchemy.exc import SQLAlchemyError

from biz.intraday_alert.core import MAX_SOURCE_AGE_SECONDS, QualityGateError, validate_qmt_snapshot
from server.api.routers._engine import get_engine
from server.common.current_data import get_current_engine
from server.common.daily_delivery_control import load_completed_market_capture_receipt
from server.common.kline_data import get_kline_engine
from server.common.index_live import read_live_indices
from server.common.liquidity_live import read_live_liquidity
from server.common.turnover_live import read_live_turnover
from server.common.limit_up_events import LIMIT_STATUS_BASIS
from server.common.limit_up_event_schema import LIMIT_UP_EVENT_TABLE
from server.common.market_close_ladder import load_market_close_ladder
from server.common import market_dashboard_store as dashboard_store
from server.common.market_live_ladder import capture_live_ladder
from server.common.qmt_attestation_contract import canonical_digest
from server.common.sector_heatmap_store import read_concept_names, read_industry_flow
from server.common.sql_reader import bind_sql_connection, read_sql_rows
from server.common.qmt_announcement_pit import _live_announcement_reply_budget
from server.common.turnover_snapshot import (
    TURNOVER_CAPTURE_KIND,
    TURNOVER_PROVIDER,
    TURNOVER_SOURCE_FIELD,
    TURNOVER_UNIT,
    _reconstruct_persisted_capture,
)
from server.common.turnover_snapshot_schema import TURNOVER_SNAPSHOT_ROW_TABLE, TURNOVER_SNAPSHOT_RUN_TABLE
from server.common.verified_daily_market_truth import VERIFIED_FREE_DAILY_ROW_SOURCES


router = APIRouter(tags=["market-home"])
logger = logging.getLogger(__name__)
SHANGHAI = ZoneInfo("Asia/Shanghai")
INDEX_NAMES = {
    "000001": "上证指数",
    "399001": "深证成指",
    "399006": "创业板指",
    "000680": "科创综指",
    "000688": "科创50",
    "000300": "沪深300",
    "000852": "中证1000",
}
BUCKETS = (
    ("below_minus_7", "≤−7%", None, -7),
    ("minus_7_to_5", "−7% 至 −5%", -7, -5),
    ("minus_5_to_3", "−5% 至 −3%", -5, -3),
    ("minus_3_to_1", "−3% 至 −1%", -3, -1),
    ("minus_1_to_0", "−1% 至 0%", -1, 0),
    ("flat", "平盘", 0, 0),
    ("plus_0_to_1", "0% 至 +1%", 0, 1),
    ("plus_1_to_3", "+1% 至 +3%", 1, 3),
    ("plus_3_to_5", "+3% 至 +5%", 3, 5),
    ("plus_5_to_7", "+5% 至 +7%", 5, 7),
    ("above_plus_7", "≥+7%", 7, None),
)
LIVE_SOURCE = "gj_big_qmt_inner"
VERIFIED_DAILY = {"qmt_datadir", LIVE_SOURCE}
_STOCK_LIMIT = 7_000
_INDEX_LIMIT = 2 * len(INDEX_NAMES)
_EVENT_LIMIT = 20
_RANK_LIMIT = 10
_TURNOVER_CORRECTION_LIMIT = 16
_CACHE_TTL = 10
_CLOSED_CACHE_TTL = 30
_CACHE_SIZE = 32
_LIVE_MAX_AGE = timedelta(seconds=MAX_SOURCE_AGE_SECONDS)
_HEATMAP_SESSIONS = 5
_HEATMAP_TAIL = 6
_HEATMAP_BOARD_LIMIT = 1_500
_HEATMAP_MINUTES = 240
_HEATMAP_CONCEPT_SOURCE = "东财概念行情"
_HEATMAP_INDUSTRY_SOURCE = "东财一级行业行情"
_HEATMAP_CONCEPT_FLOW_SOURCE = "东财概念主力净流入"
_HEATMAP_INDUSTRY_FLOW_SOURCE = "东财一级行业主力净流入"
_cache: OrderedDict[str, tuple[float, dict]] = OrderedDict()
_board_member_cache: OrderedDict[str, tuple[float, list[dict]]] = OrderedDict()
_ladder_member_cache: OrderedDict[str, tuple[float, dict]] = OrderedDict()
_heatmap_series_cache: OrderedDict[str, tuple[float, dict]] = OrderedDict()
_cache_lock = Lock()
_board_inflight: dict[str, Future] = {}


def _number(value):
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if not isinstance(value, bool) and math.isfinite(result) else None


def _nonnegative(value):
    result = _number(value)
    return result if result is not None and result >= 0 else None


def _clock(value):
    try:
        result = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    return result.astimezone(SHANGHAI).replace(tzinfo=None) if result.tzinfo else result


def _timestamp(value: datetime) -> str:
    return value.replace(tzinfo=SHANGHAI).isoformat(timespec="seconds")


def _read(engine, sql: str, params: dict, *, deadline: float) -> list[dict]:
    if monotonic() >= deadline:
        raise TimeoutError("market board read budget exhausted")
    rows = read_sql_rows(engine, sql, params, context="market_home")
    if monotonic() >= deadline:
        raise TimeoutError("market board read budget exhausted")
    return rows


def _live_session(now: datetime) -> bool:
    return time(9, 30) <= now.time() <= time(11, 30) or time(13) <= now.time() < time(15)


def _fresh_live_stamp(stamp: datetime | None, now: datetime) -> bool:
    return bool(stamp and stamp.date() == now.date() and _live_session(stamp) and _live_session(now)
                and timedelta(0) <= now - stamp <= _LIVE_MAX_AGE)


def _trading_day(day: str, deadline: float) -> bool:
    rows = _read(get_engine(), """
        SELECT /*+ MAX_EXECUTION_TIME(1500) */ trade_status
        FROM si_trade_calendar WHERE trade_date=:day LIMIT 2
    """, {"day": day}, deadline=deadline)
    return len(rows) == 1 and rows[0]["trade_status"] == 1


def _daily_source_valid(row: dict) -> bool:
    provider = row.get("data_source")
    quality = row.get("quality_status")
    return row.get("permission_status") == "SUPPORTED" and (
        (provider in VERIFIED_DAILY and quality in {"VERIFIED", "QMT_ATTESTED"})
        or (provider in VERIFIED_FREE_DAILY_ROW_SOURCES and quality == "SOURCE_VERIFIED")
    )


def _day_quotes(day: str, now: datetime, deadline: float) -> list[dict]:
    rows = _read(get_kline_engine(), """
        SELECT /*+ MAX_EXECUTION_TIME(2500) */ id, stock_code, short_name, trade_date,
               open, high, low, close AS price, volume, pre_close, amount, turnover_ratio AS turnover_rate,
               data_source, quality_status, permission_status
        FROM sm_stock_kline
        WHERE trade_date=:day AND k_type=1 AND adjust_type=0 AND etl_sync_at<=:now
          AND permission_status='SUPPORTED' AND quality_status IN ('VERIFIED','QMT_ATTESTED','SOURCE_VERIFIED')
        LIMIT :limit
    """, {"day": day, "now": now, "limit": _STOCK_LIMIT + 1}, deadline=deadline)
    if len(rows) > _STOCK_LIMIT:
        raise ValueError("market board daily rows exceed bound")
    return [row for row in rows if _daily_source_valid(row)]


def _turnover_quote_binding(row: dict, quote: dict, rate: float) -> str | None:
    # Bind to the already-read daily partition instead of thousands of random kline lookups.
    fields = (("target_row_id", "id"), ("qmt_open", "open"), ("qmt_high", "high"),
              ("qmt_low", "low"), ("qmt_close", "price"), ("qmt_data_source", "data_source"),
              ("qmt_quality_status", "quality_status"), ("qmt_permission_status", "permission_status"))
    if any(row[key] is None or row[key] != quote[field] for key, field in fields):
        return None
    original = all(quote[field] is not None and quote[field] == row[key]
                   for key, field in (("qmt_volume_shares", "volume"), ("qmt_amount", "amount")))
    if original and (quote["turnover_rate"] is None or quote["turnover_rate"] == rate):
        return "exact"
    source_fields = (("source_open", "open"), ("source_high", "high"), ("source_low", "low"),
                     ("source_close", "price"), ("source_volume_shares", "volume"))
    if (quote["data_source"] == "qmt_datadir" and quote["turnover_rate"] == rate
            and all(row[key] is not None and row[key] == quote[field] for key, field in source_fields)
            and row["source_amount"] is not None and quote["amount"] is not None
            and abs(Decimal(str(quote["amount"])) - Decimal(str(row["source_amount"]))) <= Decimal("0.50")):
        return "corrected"
    return None


def _verified_turnover(day: str, quotes: list[dict], stocks: list[dict], now: datetime, deadline: float) -> dict | None:
    """Reuse the sealed capture stage and match its rates to the board's current quote set."""
    engine = get_engine()
    params = {"day": day, "now": now, "count": len(stocks), "kind": TURNOVER_CAPTURE_KIND,
              "provider": TURNOVER_PROVIDER, "field": TURNOVER_SOURCE_FIELD, "unit": TURNOVER_UNIT}
    runs = _read(engine, f"""
        SELECT /*+ MAX_EXECUTION_TIME(1200) */ run_id, collector_build_sha, decision_at, published_at, expected_count,
               semantic_sha256, field_value_root_sha256
        FROM {TURNOVER_SNAPSHOT_RUN_TABLE}
        WHERE target_date=:day AND published_at<=:now AND decision_at<=:now
          AND capture_kind=:kind AND provider=:provider AND source_field=:field AND unit=:unit
          AND status='COMPLETED' AND expected_count BETWEEN 1 AND :count AND expected_count=fetched_count
          AND expected_count=valid_count AND expected_count=matched_count AND expected_count=promoted_count
        ORDER BY expected_count DESC, decision_at DESC, published_at DESC, run_id DESC LIMIT 1
    """, params, deadline=deadline)
    if not runs:
        return None
    run = runs[0]
    expected_count = run["expected_count"]
    completion = load_completed_market_capture_receipt(
        engine, raw_run_id=run["run_id"], stage_name="target_turnover_snapshot", target_date=day,
        build_sha=run["collector_build_sha"], decision_at=now,
    )
    receipt = completion["receipt"]
    known_at, published_at = _clock(completion["known_at"]), _clock(run["published_at"])
    decision_at = _clock(run["decision_at"])
    if (not decision_at or not known_at or not published_at or not decision_at <= published_at <= known_at <= now
            or _clock(receipt.get("decision_at")) != decision_at or _clock(receipt.get("published_at")) != published_at
            or any(receipt.get(key) != run[key] for key in ("semantic_sha256", "field_value_root_sha256"))
            or receipt.get("expected_count") != expected_count or receipt.get("promoted_count") != expected_count):
        return None
    rows = _read(engine, f"""
        SELECT /*+ MAX_EXECUTION_TIME(2000) */ r.stock_code, CAST(r.field_value_decimal AS CHAR) AS rate,
               r.target_row_id, r.qmt_open, r.qmt_high, r.qmt_low, r.qmt_close,
               r.qmt_volume_shares, r.qmt_amount, r.qmt_data_source, r.qmt_quality_status, r.qmt_permission_status,
               r.source_open, r.source_high, r.source_low, r.source_close, r.source_volume_shares, r.source_amount
        FROM {TURNOVER_SNAPSHOT_ROW_TABLE} r
        WHERE r.run_id=:run_id AND r.trade_date=:day AND r.k_type=1 AND r.adjust_type=0
          AND r.validation_status='MATCHED' AND r.promoted_at<=:now
        ORDER BY r.stock_code LIMIT :limit
    """, {"day": day, "now": now, "run_id": run["run_id"], "limit": expected_count + 1}, deadline=deadline)
    if len(rows) != expected_count:
        return None
    quote_by_code = {row["stock_code"]: row for row in _unique_rows(quotes, "stock_code")}
    stock_by_code = {row["stock_code"]: row for row in stocks}
    seen, values, corrected, root_items = set(), {}, {}, []
    for row in rows:
        code = row["stock_code"]
        quote = quote_by_code.get(code)
        rate = _nonnegative(row["rate"])
        if code not in stock_by_code or code in seen or quote is None or rate is None:
            return None
        seen.add(code)
        root_items.append({"stock_code": code, "trade_date": day,
                           "turnover_percent": format(Decimal(str(row["rate"])).normalize(), "f") if rate else "0"})
        binding = _turnover_quote_binding(row, quote, rate)
        if binding is not None:
            (corrected if binding == "corrected" else values)[code] = rate
    if canonical_digest(root_items) != run["field_value_root_sha256"]:
        return None
    if 0 < len(corrected) <= _TURNOVER_CORRECTION_LIMIT:
        keys = {f"code_{index}": code for index, code in enumerate(corrected)}
        corrected_rows = _read(engine, f"""
            SELECT /*+ MAX_EXECUTION_TIME(1200) */ * FROM {TURNOVER_SNAPSHOT_ROW_TABLE}
            WHERE run_id=:run_id AND trade_date=:day AND k_type=1 AND adjust_type=0
              AND stock_code IN ({', '.join(f':{key}' for key in keys)}) AND length(raw_payload)<=16384
            LIMIT :limit
        """, {**keys, "day": day, "run_id": run["run_id"], "limit": len(corrected) + 1}, deadline=deadline)
        # QMT DAT records traded amount to yuan. The second binding permits that
        # rounding only after the original source row has been reconstructed.
        for row in _unique_rows(corrected_rows, "stock_code"):
            try:
                captured = _reconstruct_persisted_capture(row, decision_at=decision_at, published_at=published_at)
            except (RuntimeError, ValueError):
                continue
            code = captured.target.stock_code
            if code in corrected and captured.turnover_percent == Decimal(str(corrected[code])):
                values[code] = corrected[code]
    if not values:
        return None
    for stock in stocks:
        rate = values.get(stock["stock_code"])
        stock["turnover_rate"] = rate
        if rate is not None:
            stock["turnover_rate_source"] = TURNOVER_PROVIDER
    return {"run_id": run["run_id"], "source": TURNOVER_PROVIDER,
            "decision_at": decision_at.replace(tzinfo=SHANGHAI).isoformat(),
            "published_at": published_at.replace(tzinfo=SHANGHAI).isoformat(),
            "known_at": _timestamp(known_at), "field_value_root_sha256": run["field_value_root_sha256"],
            "sample_size": len(stocks), "verified_count": len(values),
            "corrected_binding_count": len(values.keys() & corrected.keys())}


def _live_quotes(day: str, now: datetime, deadline: float) -> tuple[list[dict], datetime | None]:
    started = monotonic()
    engine = get_current_engine()
    with engine.connect() as connection:
        if connection.dialect.name == "mysql":
            connection = connection.execution_options(isolation_level="REPEATABLE READ")
        with (_live_announcement_reply_budget(connection, deadline=deadline, stage="market-board-live-snapshot"),
              bind_sql_connection(connection)):
            return _live_quote_batch(engine, day, now + timedelta(seconds=monotonic() - started), deadline)


def _live_quote_batch(engine, day: str, now: datetime, deadline: float) -> tuple[list[dict], datetime | None]:
    started = monotonic()
    rows = _read(engine, """
        SELECT /*+ MAX_EXECUTION_TIME(1500) */ receipt_id, source_provider,
               source_snapshot_token, source_generated_at, expected_count,
               observed_count, coverage, published_at, capture_mode, quality_status, evidence_json
        FROM st_qmt_realtime_sync_receipt_v2
        WHERE source_provider=:source
        ORDER BY published_at DESC, created_at DESC LIMIT 1
    """, {"source": LIVE_SOURCE}, deadline=deadline)
    if not rows:
        return [], None
    now += timedelta(seconds=monotonic() - started)
    receipt = rows[0]
    evidence = receipt.get("evidence_json")
    evidence = json.loads(evidence) if isinstance(evidence, (str, bytes)) else evidence
    batch_id = evidence.get("full_batch_id") if isinstance(evidence, dict) else None
    generated = _clock(receipt.get("source_generated_at"))
    published = _clock(receipt.get("published_at"))
    expected, observed = _number(receipt.get("expected_count")), _number(receipt.get("observed_count"))
    paused = time(11, 30) < now.time() < time(13)
    pause_at = now.replace(hour=11, minute=30, second=0, microsecond=0)
    fresh = (generated and generated >= pause_at - _LIVE_MAX_AGE) if paused else _fresh_live_stamp(generated, now)
    if (not isinstance(batch_id, str) or not batch_id or not generated or not published
            or not generated <= published <= now
            or generated.date().isoformat() != day or not fresh
            or not expected or not observed or not 0.95 <= observed / expected <= 1):
        return [], None
    stocks = _read(engine, """
        SELECT /*+ MAX_EXECUTION_TIME(2500) */ stock_code, short_name, price, change_pct, amount,
               snapshot_at, batch_id, data_source, quality_status, permission_status
        FROM sm_stock_current
        WHERE batch_id=:batch_id AND data_source=:source
          AND snapshot_at<=:now AND permission_status='SUPPORTED'
          AND quality_status IN ('VALIDATED','VERIFIED','VERIFIED_LIVE','QMT_ATTESTED')
        LIMIT :limit
    """, {"batch_id": batch_id, "source": LIVE_SOURCE,
          "now": now, "limit": _STOCK_LIMIT + 1}, deadline=deadline)
    if len(stocks) > _STOCK_LIMIT:
        raise ValueError("market board live rows exceed bound")
    # Lunch pauses the market clock; the source/publication timestamps remain
    # unchanged and must still be at or before the actual request time.
    validation_at = max(pause_at, generated, published) if paused else now
    snapshot = validate_qmt_snapshot(receipt, stocks, now=validation_at)
    if snapshot.warnings or len(stocks) != len({row.get("stock_code") for row in stocks}):
        return [], None
    identity = {key: receipt.get(key) for key in ("receipt_id", "source_provider", "source_snapshot_token")}
    identity["batch_id"] = batch_id
    return [dict(row, trade_date=day, quote_identity=identity) for row in snapshot.rows], generated


def _index_quotes(day: str, close_at: datetime, now: datetime, deadline: float) -> list[dict]:
    params = {f"code_{index}": code for index, code in enumerate(INDEX_NAMES)}
    codes = ", ".join(f":{key}" for key in params)
    params.update(day=day, close_at=close_at, now=now, limit=_INDEX_LIMIT + 1)
    return _read(get_kline_engine(), f"""
        SELECT /*+ MAX_EXECUTION_TIME(1500) */ index_code, trade_date, trade_time, etl_sync_at,
               close AS price, change_pct, amount
        FROM sm_index_kline WHERE index_code IN ({codes}) AND trade_date=:day
          AND k_type=1 AND trade_time=:close_at AND etl_sync_at BETWEEN :close_at AND :now
        LIMIT :limit
    """, params, deadline=deadline)


def _unique_rows(rows: list[dict], key: str) -> list[dict]:
    unique = {}
    duplicate = set()
    for row in rows:
        code = str(row.get(key) or "")
        if not re.fullmatch(r"[0-9]{6}", code):
            continue
        if code in unique:
            duplicate.add(code)
        unique[code] = row
    return [row for code, row in unique.items() if code not in duplicate]


def _stock_rows(rows: list[dict], day: str, *, live: bool) -> list[dict]:
    result = []
    for row in _unique_rows(rows, "stock_code"):
        if str(row.get("trade_date"))[:10] != day:
            continue
        price = _number(row.get("price"))
        previous = _number(row.get("pre_close"))
        if price is None or price <= 0:
            continue
        if live:
            change = _number(row.get("change_pct"))
        else:
            change = round((price - previous) / previous * 100, 6) if previous and previous > 0 else None
        if change is not None and (not math.isfinite(change) or change <= -100):
            change = None
        result.append({
            "stock_code": row["stock_code"], "short_name": row.get("short_name") or row["stock_code"],
            "trade_date": day, "price": price, "change_pct": change,
            "amount": _nonnegative(row.get("amount")),
            # DAT/native writers do not update turnover_ratio, which may still
            # contain the previous publisher's value on an upserted row.
            "turnover_rate": (_nonnegative(row.get("turnover_rate"))
                              if row.get("data_source") in VERIFIED_FREE_DAILY_ROW_SOURCES else None),
            "source": row.get("data_source"),
        })
    return result


def _close_drawdowns(stocks: list[dict], quotes: list[dict]) -> dict:
    highs = {row["stock_code"]: _number(row.get("high")) for row in _unique_rows(quotes, "stock_code")}
    measured = []
    for row in stocks:
        high = highs.get(row["stock_code"])
        if high is None or high < row["price"] or high <= 0:
            continue
        measured.append({**row, "high": high, "drawdown_pct": (high - row["price"]) / high * 100})
    # The video says "more than 7%"; exactly 7% is not above the threshold.
    large = [row for row in measured if row["drawdown_pct"] > 7 + 1e-9]
    large.sort(key=lambda row: (-row["drawdown_pct"], row["stock_code"]))
    return {
        "status": "unavailable" if not measured else "complete" if len(measured) == len(stocks) else "partial",
        "threshold_pct": 7, "comparison": "strictly_greater",
        "count": len(large) if measured else None,
        "sample_count": len(measured), "expected_sample_count": len(stocks),
        "formula": "(当日最高价 - 收盘价) / 当日最高价 × 100% > 7%",
        "rows": large[:_RANK_LIMIT],
    }


def _index_rows(rows: list[dict], day: str, close_at: datetime, now: datetime) -> list[dict]:
    if len(rows) > _INDEX_LIMIT:
        return []
    result = {}
    for row in _unique_rows(rows, "index_code"):
        code = row["index_code"]
        price, change = _number(row.get("price")), _number(row.get("change_pct"))
        if code not in INDEX_NAMES or str(row.get("trade_date"))[:10] != day or price is None or price <= 0:
            continue
        ingested_at = _clock(row.get("etl_sync_at"))
        if _clock(row.get("trade_time")) != close_at or not ingested_at or not close_at <= ingested_at <= now:
            continue
        # Daily publishers use 15:00 as the exchange close marker. A matching
        # post-close ingestion proves a current store observation, not a PIT receipt.
        result[code] = {
            "index_code": code, "index_name": INDEX_NAMES[code], "trade_date": day, "price": price,
            "change_pct": change if change is not None and change > -100 else None,
            "amount": _nonnegative(row.get("amount")), "source": "sm_index_kline",
            "as_of": _timestamp(close_at), "ingested_at": _timestamp(ingested_at),
            "evidence_mode": "CURRENT_OBSERVATION",
        }
    return [result[code] for code in INDEX_NAMES if code in result]


def _event_boundary(column: str, source: int, before) -> tuple[str, dict]:
    if before is None:
        return "", {}
    stamp, cursor_source, identity = before
    operator = "<=" if source < cursor_source else "<"
    clause = f" AND ({column} {operator} :before_stamp"
    if source == cursor_source:
        clause += f" OR ({column}=:before_stamp AND event_id<:before_id)"
    return clause + ")", {"before_stamp": stamp, "before_id": identity}


def _market_events(day: date, now: datetime, deadline: float, *, before=None, paged=False) -> list[dict]:
    boundary, bindings = _event_boundary("snapshot_at", 0, before)

    start = datetime.combine(day, time.min)
    rows = _read(get_engine(), f"""
        SELECT /*+ MAX_EXECUTION_TIME(1500) */ event_id, event_type, direction, stock_code, sector_name,
               snapshot_at, data_source, detail_json
        FROM sm_market_radar_event
        WHERE snapshot_at>=:start AND snapshot_at<:end AND snapshot_at<=:now
          AND created_at>=snapshot_at AND created_at<=:now AND data_source='qmt_full_tick_5level'
          AND event_type IN ('stock_anomaly','sector_anomaly')
        {boundary}
        ORDER BY snapshot_at DESC, event_id DESC LIMIT :limit
    """, {"start": start, "end": start + timedelta(days=1), "now": now,
          "limit": 50 if paged else _EVENT_LIMIT, **bindings}, deadline=deadline)
    result = [{"_cursor": (_clock(row["snapshot_at"]).isoformat(sep=" "), 0, int(row["event_id"]))} for row in rows] if paged else []
    for index, row in enumerate(rows):
        stamp = _clock(row.get("snapshot_at"))
        code = str(row.get("stock_code") or "")
        sector = str(row.get("sector_name") or "")
        if not stamp or stamp.date() != day or not _live_session(stamp):
            continue
        if row["event_type"] == "stock_anomaly" and not re.fullmatch(r"[0-9]{6}", code):
            continue
        if row["event_type"] == "sector_anomaly" and not sector:
            continue
        detail = {}
        try:
            raw = json.loads(row.get("detail_json") or "{}")
            if code and isinstance(raw, dict) and isinstance(raw.get("stock"), dict):
                detail["short_name"] = str(raw["stock"].get("short_name") or "")[:128]
        except (TypeError, ValueError):
            pass
        item = {"event_type": row["event_type"], "direction": row["direction"],
                       "stock_code": code or None, "sector_name": sector or None, "snapshot_at": _timestamp(stamp),
                       "data_source": row["data_source"], "detail_json": detail}
        if paged:
            result[index].update(item)
        else:
            result.append(item)
    return result


def _limit_up_events(day: date, now: datetime, deadline: float, *, before=None, paged=False) -> list[dict]:
    boundary, bindings = _event_boundary("event_at", 1, before)

    rows = _read(get_current_engine(), f"""
        SELECT /*+ MAX_EXECUTION_TIME(1500) INDEX(sm_limit_up_event idx_limit_up_event_time) */ event_id, event_type, stock_code, short_name,
               event_at, source_snapshot_at, created_at, source_provider, evidence_json
        FROM {LIMIT_UP_EVENT_TABLE}
        WHERE trade_date=:day AND event_at BETWEEN :opening AND :close_window
          AND event_at<=source_snapshot_at AND source_snapshot_at<=created_at AND created_at<=:now
          AND source_provider=:provider AND limit_status_basis=:basis
          AND event_type IN ('TOUCH','SEAL','RESEAL','BREAK')
        {boundary}
        ORDER BY event_at DESC, event_id DESC LIMIT :limit
    """, {"day": day.isoformat(), "opening": datetime.combine(day, time(9, 30)),
          "close_window": datetime.combine(day, time(15, 1)), "now": now,
          "provider": LIVE_SOURCE, "basis": LIMIT_STATUS_BASIS, "limit": 50 if paged else _EVENT_LIMIT, **bindings}, deadline=deadline)
    result = [{"_cursor": (_clock(row["event_at"]).isoformat(sep=" "), 1, int(row["event_id"]))} for row in rows] if paged else []
    for index, row in enumerate(rows):
        event_at, source_at, known_at = (_clock(row.get(key)) for key in ("event_at", "source_snapshot_at", "created_at"))
        code, kind = row.get("stock_code"), row.get("event_type")
        if (not event_at or not source_at or not known_at or not event_at <= source_at <= known_at <= now
                or event_at.date() != day or source_at.date() != day or known_at.date() != day
                or not isinstance(code, str) or not re.fullmatch(r"[0-9]{6}", code)):
            continue
        try:
            evidence = json.loads(row.get("evidence_json") or "{}")
        except (TypeError, ValueError):
            continue
        if (not isinstance(evidence, dict) or evidence.get("limit_status_basis") != LIMIT_STATUS_BASIS
                or evidence.get("at_limit") is not (kind != "BREAK")
                or (kind in {"SEAL", "RESEAL", "BREAK"} and evidence.get("sealed") is not (kind != "BREAK"))):
            continue
        item = {"event_type": kind, "event_family": "LIMIT_UP_LIFECYCLE", "stock_code": code,
                       "snapshot_at": event_at.replace(tzinfo=SHANGHAI).isoformat(),
                       "source_snapshot_at": source_at.replace(tzinfo=SHANGHAI).isoformat(),
                       "available_at": known_at.replace(tzinfo=SHANGHAI).isoformat(),
                       "data_source": row["source_provider"], "detail_json": {"short_name": str(row.get("short_name") or "")[:128]}}
        if paged:
            result[index].update(item)
        else:
            result.append(item)
    return result


def _read_event_page(requested: str, before: str | None = None) -> dict:
    now = datetime.now(SHANGHAI).replace(tzinfo=None)
    try:
        selected = date.fromisoformat(requested)
        boundary = None
        if before:
            stamp, source, identity = before.split("|")
            stamp = datetime.fromisoformat(stamp)
            source, identity = int(source), int(identity)
            if stamp.tzinfo or stamp.date() != selected or source not in (0, 1) or identity < 1:
                raise ValueError("invalid cursor")
            boundary = (stamp, source, identity)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="invalid event date or cursor") from exc
    deadline = monotonic() + 5
    try:
        rows = [*_limit_up_events(selected, now, deadline, before=boundary, paged=True),
                *_market_events(selected, now, deadline, before=boundary, paged=True)]
    except (SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
        raise HTTPException(status_code=503, detail="event history unavailable; retry") from exc
    rows.sort(key=lambda row: row["_cursor"], reverse=True)
    page = rows[:50]
    cursor = "|".join(map(str, page[-1]["_cursor"])) if len(page) == 50 else None
    return {"requested_date": requested,
            "events": [{key: value for key, value in row.items() if key != "_cursor"}
                       for row in page if "event_type" in row], "next_cursor": cursor}


@router.get("/monitor/events")
def monitor_events(requested: str = Query(alias="date", pattern=r"^\d{4}-\d{2}-\d{2}$"),
                   before: str | None = Query(default=None, max_length=100)) -> dict:
    if before:
        return _read_event_page(requested, before)
    selected = _selected_day(requested)
    stored = dashboard_store.component(requested, "events")
    if stored is not None:
        return stored
    if selected < datetime.now(SHANGHAI).date():
        return _read_event_page(requested)
    raise HTTPException(status_code=503, detail="dashboard events snapshot not published")


def _selected_day(requested):
    try:
        return date.fromisoformat(requested)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="date must be a valid exchange date") from exc


def _distribution(rows: list[dict]) -> list[dict]:
    values = [row["change_pct"] for row in rows]
    result = []
    for key, label, lower, upper in BUCKETS:
        if key == "flat":
            count = values.count(0)
        elif upper is not None and upper <= 0:
            count = sum(value < 0 and (lower is None or lower < value) and value <= upper for value in values)
        else:
            count = sum(value > 0 and lower <= value and (upper is None or value < upper) for value in values)
        result.append({"key": key, "label": label, "lower": lower, "upper": upper, "count": count})
    return result


def _rank(rows: list[dict], key: str, *, descending: bool) -> list[dict]:
    order = -1 if descending else 1
    return sorted(rows, key=lambda row: (order * row[key], row["stock_code"]))[:_RANK_LIMIT]


def _close_liquidity(day: str, stocks: list[dict], now: datetime, deadline: float) -> dict:
    rates = [row["turnover_rate"] for row in stocks if row["turnover_rate"] is not None]
    result = {"trade_date": day, "known_at": _timestamp(now), "evidence_mode": "CURRENT_OBSERVATION",
              "turnover_median_pct": median(rates) if rates else None,
              "turnover_sample_count": len(rates), "volume_ratio5": None,
              "volume_sample_count": 0, "volume_reference_dates": [],
              "volume_definition": "同样本当日成交股数 / 前5个完整交易日平均成交股数"}
    try:
        result.update(_close_volume_ratio(day, stocks, now, deadline))
    except (SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
        logger.warning("market board close volume ratio unavailable: %s", type(exc).__name__)
    return result


def _close_volume_ratio(day: str, stocks: list[dict], now: datetime, deadline: float) -> dict:
    sessions = _read(get_engine(), """
        SELECT /*+ MAX_EXECUTION_TIME(1200) */ DISTINCT trade_date FROM si_trade_calendar
        WHERE trade_date<=:day AND trade_status=1 ORDER BY trade_date DESC LIMIT 6
    """, {"day": day}, deadline=deadline)
    days = [str(row["trade_date"])[:10] for row in sessions]
    if len(days) != 6 or days[0] != day:
        return {}
    params = {f"session_{index}": value for index, value in enumerate(days)}
    slots = ",".join(":" + key for key in params)
    codes = {f"sample_{index}": row["stock_code"] for index, row in enumerate(stocks)}
    code_slots = ",".join(":" + key for key in codes)
    sources = {f"free_source_{index}": value for index, value in enumerate(sorted(VERIFIED_FREE_DAILY_ROW_SOURCES))}
    source_slots = ",".join(":" + key for key in sources)
    rows = _read(get_kline_engine(), f"""
        SELECT /*+ MAX_EXECUTION_TIME(2500) */
               COUNT(*) AS sample_count, SUM(current_volume) AS current_volume,
               SUM(previous_volume)/5.0 AS baseline_volume
        FROM (
            SELECT /*+ INDEX(sm_stock_kline idx_date_ktype) */ stock_code,
                   SUM(CASE WHEN trade_date=:day THEN volume ELSE 0 END) AS current_volume,
                   SUM(CASE WHEN trade_date<>:day THEN volume ELSE 0 END) AS previous_volume
            FROM sm_stock_kline WHERE trade_date IN ({slots}) AND k_type=1 AND adjust_type=0
              AND stock_code IN ({code_slots})
              AND permission_status='SUPPORTED'
              AND ((quality_status IN ('VERIFIED','QMT_ATTESTED') AND data_source IN ('qmt_datadir','gj_big_qmt_inner'))
                   OR (quality_status='SOURCE_VERIFIED' AND data_source IN ({source_slots})))
              AND volume>=0
              AND close>0 AND pre_close>0 AND etl_sync_at<=:now
            GROUP BY stock_code HAVING COUNT(*)=6 AND COUNT(DISTINCT trade_date)=6
        ) AS common_sample
    """, {**params, **codes, **sources, "day": day, "now": now}, deadline=deadline)
    if len(rows) != 1:
        return {}
    row = rows[0]
    current, baseline = _nonnegative(row["current_volume"]), _number(row["baseline_volume"])
    count = row["sample_count"]
    if type(count) is int and 0 < count <= len(stocks) and current is not None and baseline is not None and baseline >= 0:
        return {"volume_ratio5": current / baseline if baseline else None, "volume_sample_count": count,
                "volume_reference_dates": sorted(days[1:])}
    return {}


def _breadth_history(day: str, deadline: float) -> list[dict]:
    overview_rows = _read(get_engine(), """
        SELECT /*+ MAX_EXECUTION_TIME(1000) */ trade_date, up_cnt, total
        FROM sm_market_overview_daily
        WHERE trade_date < :day AND total >= 3000
        ORDER BY trade_date DESC LIMIT 19
    """, {"day": day}, deadline=deadline)
    by_day = {str(r.get("trade_date") or "")[:10]: r for r in overview_rows if r.get("trade_date")}
    try:
        kline_rows = _read(get_kline_engine(), """
            SELECT /*+ MAX_EXECUTION_TIME(1500) */ trade_date,
                   SUM(CASE WHEN change_pct > 0 THEN 1 ELSE 0 END) AS up_cnt,
                   COUNT(*) AS total
            FROM sm_stock_kline
            WHERE k_type = 1 AND adjust_type = 0 AND change_pct IS NOT NULL
              AND trade_date < :day AND trade_date >= DATE_SUB(:day, INTERVAL 40 DAY)
            GROUP BY trade_date
            HAVING COUNT(*) >= 3000
            ORDER BY trade_date DESC LIMIT 19
        """, {"day": day}, deadline=deadline)
        for kr in kline_rows:
            kday = str(kr.get("trade_date") or "")[:10]
            if kday and kday not in by_day:
                by_day[kday] = kr
    except Exception:
        pass
    return [by_day[d] for d in sorted(by_day.keys(), reverse=True)[:19]]


def _breadth_comparison(history: list[dict], up: int, total: int) -> dict:
    valid = []
    seen = set()
    for row in history:
        count, size = _number(row.get("up_cnt")), _number(row.get("total"))
        day = str(row.get("trade_date"))[:10]
        if day in seen:
            return {}
        seen.add(day)
        if (count is not None and size is not None and count.is_integer() and size.is_integer()
                and 0 <= count <= size and size >= 3000):
            valid.append((day, round(count / size * 1000)))
    valid.sort(reverse=True)
    current = round(up / total * 1000)
    prior = [value for _, value in valid[:19]]
    return {
        "heat_status": "上涨少于四成" if current < 400 else "上涨多于六成" if current > 600 else "涨跌相对均衡",
        "heat_percentile": round((sum(value < current for value in prior)
                                  + sum(value == current for value in prior) / 2) / len(prior) * 100)
                           if prior else None,
        "heat_percentile_sample_count": len(prior),
        "breadth_change_pp": round((current - prior[0]) / 10, 2) if prior else None,
        "comparison_trade_date": valid[0][0] if valid else None,
        "heat_percentile_method": "此前最多19个已存交易日的广度中位秩；不含当日 · sm_market_overview_daily",
    }


def _source_failure(exc: Exception) -> dict:
    result = {"type": type(exc).__name__,
              "code": getattr(exc, "reason_code", None) or getattr(exc, "code", None) or type(exc).__name__}
    if getattr(exc, "detail", None) == "market-board-live-snapshot":
        result["stage"] = exc.detail
    # Keep driver diagnostics without returning SQL, parameters or connection URLs.
    cause, seen = exc, set()
    while cause is not None and id(cause) not in seen and len(seen) < 8:
        seen.add(id(cause))
        args = getattr(getattr(cause, "orig", None), "args", ())
        if args and type(args[0]) is int:
            result["database_errno"] = args[0]
            break
        cause = cause.__cause__
    return result


def _live_board_inputs(day: str, now: datetime, deadline: float) -> dict:
    parts, _ = dashboard_store.read(day, now=now)
    result = {"source_errors": {}, "indices": [], "turnover": None, "ladder": None,
              "breadth_history": parts.get("breadth_history", ({"rows": []}, {}))[0]["rows"]}
    try:
        result["quotes"] = _live_quotes(day, now, deadline)
    except (OSError, sqlite3.Error, SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
        result["quotes"] = ([], None)
        result["source_errors"]["quotes"] = _source_failure(exc)
    return result


def build_market_board(day: date, *, now: datetime) -> dict:
    """Keep exact dated reads and unavailable data boundaries independent."""
    started_at = monotonic()
    day_text = day.isoformat()
    same_day = day == now.date()
    live = same_day and _live_session(now)
    lunch = same_day and time(11, 30) < now.time() < time(13)
    close_ready = day < now.date() or (same_day and now.time() >= time(15))
    deadline = started_at + (12 if close_ready else 14)
    as_of = None
    source = None
    turnover_evidence = None
    live_turnover = None
    limit_ladder = None
    stocks, indices, events = [], [], []
    history, source_errors = [], {}
    stage = "not_closed_or_not_trading"
    if close_ready or live or lunch:
        try:
            trading = _trading_day(day_text, deadline)
        except (SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
            logger.warning("market board calendar unavailable: %s", type(exc).__name__)
            stage, trading = "calendar_unavailable", False
        if trading:
            stage = "lunch_pause" if lunch else "market_data_unavailable"
            close = datetime.combine(day, time(15))
            if live or lunch:
                inputs = _live_board_inputs(day_text, now + timedelta(seconds=monotonic() - started_at), deadline)
                history, source_errors = inputs["breadth_history"], inputs["source_errors"]
                indices, live_turnover = inputs["indices"], inputs["turnover"]
                limit_ladder = inputs["ladder"]
            if live or lunch or close_ready:
                try:
                    quotes, observed_at = inputs["quotes"] if live or lunch else (
                        _day_quotes(day_text, now, deadline), close,
                    )
                    stocks = _stock_rows(quotes, day_text, live=live or lunch)
                    if stocks:
                        as_of = observed_at
                        source = "sm_stock_current" if live or lunch else "sm_stock_kline"
                except (SQLAlchemyError, RuntimeError, TimeoutError, ValueError, QualityGateError) as exc:
                    logger.warning("market board stock data unavailable: %s", type(exc).__name__)
            if close_ready and stocks:
                try:
                    history = _breadth_history(day_text, deadline)
                except (SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
                    source_errors["breadth_history"] = _source_failure(exc)
            # Shared current-table timestamps cannot attest index provenance.
            # Intraday observations above retain the direct provider identity.
            if close_ready:
                try:
                    indices = _index_rows(_index_quotes(day_text, close, now, deadline), day_text, close, now)
                except (SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
                    logger.warning("market board index data unavailable: %s", type(exc).__name__)
            if close_ready and stocks:
                try:
                    limit_ladder = load_market_close_ladder(day, quotes=quotes, now=now)
                except (OSError, RuntimeError, ValueError) as exc:
                    logger.warning("market board close limit ladder unavailable: %s", type(exc).__name__)
            if close_ready and stocks and any(row["turnover_rate"] is None for row in stocks):
                try:
                    turnover_evidence = _verified_turnover(day_text, quotes, stocks, now, deadline)
                except (SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
                    logger.warning("market board turnover evidence unavailable: %s", type(exc).__name__)
            if close_ready:
                try:
                    events = _limit_up_events(day, now, deadline)
                except (SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
                    logger.warning("market board QMT limit events unavailable: %s", type(exc).__name__)
                try:
                    radar = _market_events(day, now, deadline)
                    events = sorted([*events, *radar], key=lambda row: _clock(row["snapshot_at"]), reverse=True)[:_EVENT_LIMIT]
                except (SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
                    logger.warning("market board radar events unavailable: %s", type(exc).__name__)
    if live and stocks and not _fresh_live_stamp(as_of, now + timedelta(seconds=monotonic() - started_at)):
        stocks = []
        as_of, source, stage = None, None, "live_quote_expired"
    unavailable = [] if limit_ladder is not None else ["limit_ladder"]
    if limit_ladder is not None:
        for field in ("limit_up_count", "max_streak", "limit_down_count", "opened_limit_up_count"):
            if limit_ladder.get(field) is None:
                unavailable.append("limit_ladder." + field)
    if not events:
        unavailable.append("events")
    amount_complete = bool(stocks) and all(row["amount"] is not None for row in stocks)
    turnover_rows = [row for row in stocks if row["turnover_rate"] is not None]
    if turnover_evidence is None and len(turnover_rows) != len(stocks):
        turnover_rows = []
    if live_turnover:
        turnover_rows = live_turnover["rows"]
    turnover_expected = live_turnover["observed_count"] if live_turnover else len(stocks)
    liquidity = None
    if close_ready and stocks:
        try:
            liquidity = _close_liquidity(day_text, stocks, now, deadline)
        except (SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
            logger.warning("market board liquidity unavailable: %s", type(exc).__name__)
        if not liquidity or liquidity["volume_ratio5"] is None:
            unavailable.append("liquidity.volume_ratio5")
    return_stocks = [row for row in stocks if row["change_pct"] is not None]
    if not return_stocks:
        unavailable.extend(("distribution", "strong", "rankings.gainers", "rankings.losers"))
    if not amount_complete:
        unavailable.append("rankings.amount")
    if not turnover_rows:
        unavailable.append("rankings.turnover")
    available_indices = {row["index_code"] for row in indices}
    missing_indices = [code for code in INDEX_NAMES if code not in available_indices]
    if missing_indices or any(row["change_pct"] is None for row in indices):
        unavailable.append("indices")
    if not stocks and indices:
        as_of = min(_clock(row["as_of"]) for row in indices)
        source = indices[0]["source"]
    if not as_of and events:
        as_of = _clock(events[0]["snapshot_at"])
        source = LIMIT_UP_EVENT_TABLE if events[0].get("event_family") == "LIMIT_UP_LIFECYCLE" else "sm_market_radar_event"
    if not as_of and live_turnover:
        as_of, source = _clock(live_turnover["as_of"]), live_turnover["source"]
    up = [row for row in return_stocks if row["change_pct"] > 0]
    down = [row for row in return_stocks if row["change_pct"] < 0]
    small = [row for row in return_stocks if row["stock_code"].startswith(("002", "300", "301"))]
    status = "unavailable"
    if as_of:
        status = "partial" if unavailable or len(turnover_rows) != len(stocks) else "available"
    return {
        "status": status,
        "source_errors": source_errors,
        "quote_identity": quotes[0].get("quote_identity") if stocks and source == "sm_stock_current" else None,
        "reason": None if as_of else stage,
        "requested_date": day_text, "trade_date": day_text if as_of else None,
        "as_of": _timestamp(as_of) if as_of else None, "source": source,
        "as_of_basis": {"sm_stock_current": "qmt_snapshot", "sm_stock_kline": "exchange_close",
                        "sm_index_kline": "exchange_close", "sm_market_radar_event": "radar_observation",
                        LIMIT_UP_EVENT_TABLE: "qmt_limit_event", "eastmoney.push2.index": "public_index_snapshot",
                        "eastmoney.push2.f8": "public_stock_ranking"}.get(source),
        "sample_size": len(return_stocks), "sample_scope": "verified_quotes_with_price_and_change_pct",
        "price_sample_size": len(stocks),
        "close_drawdowns": _close_drawdowns(stocks, quotes) if source == "sm_stock_kline" else None,
        "sample_sources": sorted({row["source"] for row in stocks}),
        "market_overview": {
            "status": "available", "trade_date": day_text, "requested_date": day_text,
            "data_time": _timestamp(as_of), "data_source": source, "scope_label": "已核验行情样本",
            "timezone": "Asia/Shanghai", "is_realtime": bool(live),
            "freshness_status": "realtime" if live else "paused" if lunch else "close",
            "total_count": len(return_stocks), "up_count": len(up), "down_count": len(down),
            "flat_count": len(return_stocks)-len(up)-len(down),
            "total_amount": sum(row["amount"] for row in return_stocks)
                if all(row["amount"] is not None for row in return_stocks) else None,
            **_breadth_comparison(history, len(up), len(return_stocks)),
            "board_sample": {
                "scope": "002 / 300 / 301 代码样本，不是中证1000成分股",
                "count": len(small),
                "change": sum(row["change_pct"] for row in small) / len(small) if small else None,
            },
        } if return_stocks else None,
        "distribution": _distribution(return_stocks) if return_stocks else [],
        "strong": {"up_3pct": sum(row["change_pct"] >= 3 for row in up) if return_stocks else None,
                   "down_3pct": sum(row["change_pct"] <= -3 for row in down) if return_stocks else None},
        "rankings": {
            "gainers": _rank(up, "change_pct", descending=True),
            "losers": _rank(down, "change_pct", descending=False),
            "amount": _rank(stocks, "amount", descending=True) if amount_complete else [],
            "turnover": _rank(turnover_rows, "turnover_rate", descending=True),
        },
        "turnover_evidence": turnover_evidence,
        "ranking_observations": {"turnover": {key: value for key, value in live_turnover.items() if key != "rows"}} if live_turnover else {},
        "liquidity": liquidity,
        "turnover_coverage": {
            "status": ("unavailable" if not turnover_rows else
                       "complete" if len(turnover_rows) == turnover_expected else "partial"),
            "verified_count": len(turnover_rows), "sample_size": turnover_expected,
            "excluded_count": live_turnover["excluded_count"] if live_turnover else len(stocks) - len(turnover_rows),
            "excluded_codes": (sorted(row["stock_code"] for row in stocks if row["turnover_rate"] is None)[:20]
                               if turnover_evidence else []),
        },
        "indices": indices, "missing_index_codes": missing_indices,
        "events": events, "limit_ladder": limit_ladder, "unavailable_fields": unavailable,
    }


def _capture_liquidity(requested: str) -> dict:
    started = monotonic()
    now = datetime.now(SHANGHAI).replace(tzinfo=None)
    try:
        selected = date.fromisoformat(requested)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="invalid liquidity date") from exc
    if selected != now.date() or not (_live_session(now) or time(11, 30) < now.time() < time(13)):
        return {"status": "not_intraday", "requested_date": requested}
    deadline = monotonic()+22
    stage = "trading_calendar"
    try:
        if not _trading_day(requested, deadline):
            return {"status": "not_intraday", "requested_date": requested}
        stage = "liquidity_snapshot"
        return read_live_liquidity(requested, now=now + timedelta(seconds=monotonic() - started), deadline=deadline)
    except (OSError, sqlite3.Error, SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
        failure = {"stage": stage, **_source_failure(exc)}
        if str(exc).startswith(("liquidity_live:", "DATA_BLOCKED:")):
            failure["reason"] = str(exc)[:200]
        logger.warning("intraday liquidity unavailable: %s", failure)
        raise HTTPException(status_code=503, detail={"error": "intraday_liquidity_unavailable", **failure}) from exc


@router.get("/monitor/liquidity")
def market_liquidity(requested: str = Query(alias="date", pattern=r"^\d{4}-\d{2}-\d{2}$")) -> dict:
    selected = _selected_day(requested)
    now = datetime.now(SHANGHAI).replace(tzinfo=None)
    if selected != now.date() or now.time() >= time(15):
        return {"status": "not_intraday", "requested_date": requested}
    stored = dashboard_store.component(requested, "liquidity", now=now)
    if stored is None:
        raise HTTPException(status_code=503, detail="dashboard liquidity snapshot not published")
    if stored["observation"]["state"] == "expired":
        stored["status"] = "stale"
    return stored


def _historical_board(requested: str) -> dict:
    try:
        selected_day = date.fromisoformat(requested)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="date must be a valid exchange date") from exc
    key = requested
    now = datetime.now(SHANGHAI).replace(tzinfo=None)
    with _cache_lock:
        cached = _cache.get(key)
        if cached:
            captured, board = cached
            is_live = board.get("source") == "sm_stock_current"
            is_complete_close = board.get("as_of_basis") == "exchange_close" and board.get("status") == "available"
            ttl = _CLOSED_CACHE_TTL if is_complete_close else _CACHE_TTL
            if monotonic() - captured < ttl and (not is_live or _fresh_live_stamp(_clock(board.get("as_of")), now)):
                return board
        pending = _board_inflight.get(key)
        owner = pending is None
        if owner:
            pending = _board_inflight[key] = Future()
    if not owner:
        try:
            return pending.result(timeout=18)
        except TimeoutError as exc:
            raise HTTPException(status_code=503, detail="market board capture owner deadline exceeded") from exc
    try:
        result = build_market_board(selected_day, now=now)
        with _cache_lock:
            _cache[key] = (monotonic(), result)
            _cache.move_to_end(key)
            while len(_cache) > _CACHE_SIZE:
                _cache.popitem(last=False)
        pending.set_result(result)
        return result
    except BaseException as exc:
        pending.set_exception(exc)
        raise
    finally:
        with _cache_lock:
            _board_inflight.pop(key, None)


def _attach_limit_ladder_members(selected: date, ladder: dict | None, *, now: datetime) -> None:
    """Attach verified streak_members onto a limit_ladder dict when missing (e.g. older stored snapshot)."""
    if not isinstance(ladder, dict) or ladder.get("streak_members") or not isinstance(ladder.get("rows"), list):
        return
    cache_key = f"{selected.isoformat()}|{ladder.get('count')}|{ladder.get('max_streak')}|{len(ladder.get('rows') or [])}"
    now_mono = monotonic()
    with _cache_lock:
        hit = _ladder_member_cache.get(cache_key)
        if hit and now_mono - hit[0] < 120:
            _ladder_member_cache.move_to_end(cache_key)
            ladder["streak_members"] = hit[1]
            return
    from server.common.market_close_ladder import _load_record
    try:
        loaded = _load_record(selected, now)
    except Exception:
        loaded = None
    if loaded is not None:
        _record, pool = loaded
        by_streak: dict[str, list[dict]] = defaultdict(list)
        for row in pool:
            code = str(row.get("stock_code") or "").strip()
            name = str(row.get("short_name") or "").strip()
            streak = row.get("streak")
            if code and streak is not None:
                by_streak[str(streak)].append({"stock_code": code, "short_name": name or code})
        if by_streak:
            result_map = dict(by_streak)
            with _cache_lock:
                _ladder_member_cache[cache_key] = (monotonic(), result_map)
                _ladder_member_cache.move_to_end(cache_key)
                while len(_ladder_member_cache) > 32:
                    _ladder_member_cache.popitem(last=False)
            ladder["streak_members"] = result_map
            return
    names = sorted({str(name).strip() for item in ladder["rows"] for name in (item.get("stocks") or []) if str(name).strip()})
    if not names:
        return
    try:
        bindings = {f"nm_{i}": n for i, n in enumerate(names[:120])}
        ph = ", ".join(f":{k}" for k in bindings)
        rows = _read(get_engine(), f"""
            SELECT /*+ MAX_EXECUTION_TIME(1500) */ stock_code, short_name
            FROM si_all_code WHERE short_name IN ({ph}) LIMIT 200
        """, bindings, deadline=monotonic() + 2)
    except Exception:
        rows = []
    name_map: dict[str, str] = {}
    ambiguous: set[str] = set()
    for row in rows:
        nm = str(row.get("short_name") or "").strip()
        sc = str(row.get("stock_code") or "").strip()
        if nm in name_map and name_map[nm] != sc:
            ambiguous.add(nm)
        elif nm and re.fullmatch(r"[0-9]{6}", sc):
            name_map[nm] = sc
    by_streak = {}
    for item in ladder["rows"]:
        streak = item.get("streak")
        items = [{"stock_code": name_map[n], "short_name": n}
                 for n in (item.get("stocks") or [])
                 if n in name_map and n not in ambiguous]
        if items and streak is not None:
            by_streak[str(streak)] = items
    if by_streak:
        with _cache_lock:
            _ladder_member_cache[cache_key] = (monotonic(), by_streak)
            _ladder_member_cache.move_to_end(cache_key)
            while len(_ladder_member_cache) > 32:
                _ladder_member_cache.popitem(last=False)
        ladder["streak_members"] = by_streak


def _can_read_closed_board_direct(selected: date, now: datetime) -> bool:
    """Allow DB-backed close reads for prior dates, or post-close today on non-POSIX hosts without dashboard_worker."""
    return selected < now.date() or (
        os.name != "posix" and selected == now.date() and now.time() >= time(15, 30)
    )


@router.get("/monitor/board")
def market_board(requested: str = Query(alias="date", pattern=r"^\d{4}-\d{2}-\d{2}$")) -> dict:
    selected = _selected_day(requested)
    now = datetime.now(SHANGHAI).replace(tzinfo=None)
    stored = dashboard_store.board(requested, now=now)
    if stored is not None:
        _attach_limit_ladder_members(selected, stored.get("limit_ladder"), now=now)
        return stored
    if _can_read_closed_board_direct(selected, now):
        result = _historical_board(requested)
        _attach_limit_ladder_members(selected, result.get("limit_ladder"), now=now)
        return result
    raise HTTPException(status_code=503, detail="dashboard market snapshot not published")


@router.get("/monitor/runtime")
def market_snapshot_runtime() -> dict:
    state = dashboard_store.runtime()
    return {key: value for key, value in state.items() if key != "token"}


def _sector_rank(rows: list[dict], source: str) -> dict:
    ranked = sorted(rows, key=lambda row: (-row["value"], row["name"], row["code"]))
    positive = [row for row in ranked if row["value"] > 0]
    negative = sorted((row for row in ranked if row["value"] < 0),
                      key=lambda row: (row["value"], row["name"], row["code"]))
    flat = [row for row in ranked if row["value"] == 0]
    displayed = positive[:_HEATMAP_TAIL] + negative[:_HEATMAP_TAIL]
    if len(displayed) < _HEATMAP_TAIL:
        displayed += flat[:_HEATMAP_TAIL - len(displayed)]
    note = f"{source} · {len(rows)} 个有数据板块" if rows else f"{source} · 当日数据待核验"
    return {"status": "available" if rows else "unavailable", "rows": displayed, "note": note}


def _native_close_series(window: list[dict]) -> list[float]:
    closes = [_number(row["close"]) for row in window]
    changes = [_number(row["change"]) for row in window]
    if any(close is None or close <= 0 for close in closes) or any(change is None for change in changes):
        return []
    previous = [close - change for close, change in zip(closes, changes)]
    if previous[0] <= 0 or any(abs(prev - close) > 0.02 for prev, close in zip(previous[1:], closes)):
        return []
    return [0.0, *[round((close / previous[0] - 1) * 100, 8) for close in closes]]


def _sector_changes(rows: list[dict], names: dict[str, str], sessions: list[str], source: str, *, native=False) -> tuple[dict, dict]:
    history: dict[str, dict[str, dict | None]] = defaultdict(dict)
    selected = sessions[-1]
    for row in rows:
        code, session = str(row["code"] or ""), str(row["session"])[:10]
        if not code or session not in sessions or (native and not re.fullmatch(r"BK[0-9]{4,8}", code)):
            continue
        value = _number(row["change_pct"])
        # A duplicated identity is ambiguous even when one copy looks valid.
        valid = value is not None and value > -100 and session not in history[code]
        history[code][session] = {**row, "change_pct": value} if valid else None

    daily, five_day = [], []
    for code, changes in history.items():
        current = changes.get(selected)
        if current is None:
            continue
        identity = {"code": code, "name": names.get(code, code), "source": source}
        today = {**identity, "value": current["change_pct"]}
        daily.append(today)
        window = [changes.get(session) for session in sessions]
        if len(window) != _HEATMAP_SESSIONS or any(value is None for value in window):
            continue
        if native:
            series = _native_close_series(window)
        else:
            gross_return = 1.0
            series = [0.0]
            for row in window:
                gross_return *= 1 + row["change_pct"] / 100
                series.append(round((gross_return - 1) * 100, 8))
        if series:
            curve = {"series": series, "series_label": "近 5 个交易日"}
            five_day.append({**identity, "value": series[-1], **curve})
            today.update(curve)
    basis = "连续 5 个交易日收盘价" if native else "连续 5 个交易日复合涨幅"
    return _sector_rank(daily, source), _sector_rank(five_day, f"{source} · {basis}")


def _sector_read(engine_factory, sql, params, *, deadline, limit, stage):
    try:
        rows = _read(engine_factory(), sql, {**params, "limit": limit + 1}, deadline=deadline)
        if len(rows) > limit:
            raise ValueError("sector heatmap row limit exceeded")
        return rows
    except (SQLAlchemyError, RuntimeError, TimeoutError, ValueError) as exc:
        logger.warning("sector heatmap %s unavailable: %s", stage, type(exc).__name__)
        return []


def _concept_minute_curves(metric: dict, closes: dict, selected: str, now: datetime, deadline: float) -> None:
    codes = [row["code"] for row in metric["rows"]]
    if not codes:
        return
    bindings = {f"code_{index}": code for index, code in enumerate(codes)}
    placeholders = ", ".join(f":{key}" for key in bindings)
    rows = _sector_read(get_kline_engine, f"""
        SELECT /*+ MAX_EXECUTION_TIME(1400) */ index_code, trade_time, price
        FROM sm_concept_east_minute
        WHERE trade_date = :selected AND trade_time >= :selected AND trade_time < :tomorrow AND etl_sync_at <= :now
          AND index_code IN ({placeholders})
        ORDER BY index_code, trade_time LIMIT :limit
    """, {**bindings, "selected": selected, "tomorrow": date.fromisoformat(selected) + timedelta(days=1),
          "now": now}, deadline=deadline, limit=len(codes) * _HEATMAP_MINUTES, stage="concept minute curves")
    opens = (datetime.fromisoformat(selected + "T09:30:00"), datetime.fromisoformat(selected + "T13:00:00"))
    expected = [opened + timedelta(minutes=minute) for opened in opens for minute in range(1, 121)]
    by_code = defaultdict(list)
    for row in rows:
        by_code[row["index_code"]].append(row)
    for row in metric["rows"]:
        minutes = by_code[row["code"]]
        if [_clock(point["trade_time"]) for point in minutes] != expected:
            continue
        # Keep a bounded, time-ordered series of actual observations, including the close.
        prices = [_number(point["price"]) for point in minutes]
        close = closes.get(row["code"])
        if close is not None and all(price is not None and price > 0 for price in prices) and abs(prices[-1] - close) <= 0.02:
            row["series"] = [prices[0], *prices[4::5]]
            row["series_label"] = "当日分时"


def _read_sector_store(reader, selected: str, now: datetime) -> list[dict]:
    try:
        return reader(selected, now=now)
    except (OSError, sqlite3.Error, ValueError) as exc:
        logger.warning("sector heatmap %s unavailable: %s", reader.__name__, type(exc).__name__)
        return []


def _concept_close_coverage(selected: str, now: datetime, codes: set[str], deadline: float) -> dict | None:
    if not codes:
        return None
    rows = _sector_read(get_engine, """
        SELECT /*+ MAX_EXECUTION_TIME(1000) */ output
        FROM st_scheduled_task_history
        WHERE task_type='eastmoney_concept_kline' AND status IN ('success','degraded')
          AND exit_code=0 AND run_at>=:selected AND finished_at<=:now
        ORDER BY id DESC LIMIT :receipt_limit
    """, {"selected": selected, "now": now, "receipt_limit": 6}, deadline=deadline, limit=6,
        stage="concept close coverage")
    from server.common.scheduler_validation import (
        _eastmoney_concept_market_output_status, _eastmoney_concept_market_payload,
        _notice_code_set_hash,
    )
    for row in rows:
        output = row.get("output")
        receipt = _eastmoney_concept_market_payload(output)
        if not receipt or receipt.get("target_trade_date") != selected:
            continue
        if _eastmoney_concept_market_output_status("eastmoney_concept_kline", output, return_code=0) != "degraded":
            return None
        directory = receipt["directory"]
        coverage = directory["session_coverage"]
        excluded = {item["code"] for item in coverage["exclusions"]}
        if (not codes & excluded and _notice_code_set_hash(codes) == coverage["eligible_code_set_sha256"]
                and _notice_code_set_hash(codes | excluded) == directory["code_set_sha256"]):
            return {"observed_count": directory["observed_count"], "eligible_count": len(codes),
                    "excluded_count": len(excluded), "reason": "NATIVE_DAILY_BAR_UNAVAILABLE"}
        return None
    return None


def _concept_flow_history_coverage(selected: str, now: datetime, codes: set[str], deadline: float) -> dict | None:
    if not codes:
        return None
    rows = _sector_read(get_engine, """
        SELECT /*+ MAX_EXECUTION_TIME(1000) */ output
        FROM st_scheduled_task_history
        WHERE task_type='eastmoney_concept_flow_snapshot' AND status IN ('success','degraded')
          AND exit_code=0 AND run_at>=:selected AND finished_at<=:now
          AND (output LIKE :compact_date OR output LIKE :spaced_date)
        ORDER BY id DESC LIMIT :receipt_limit
    """, {"selected": selected, "now": now, "receipt_limit": 12,
          "compact_date": f'%"source_date":"{selected}"%',
          "spaced_date": f'%"source_date": "{selected}"%'}, deadline=deadline, limit=12,
        stage="historical concept flow coverage")
    from server.common.scheduler_validation import _eastmoney_concept_flow_payload
    from tools.fetch_concept_flow_datacenter import validate_task_result

    for row in rows:
        receipt = _eastmoney_concept_flow_payload(row.get("output"))
        if not receipt or receipt.get("source_date") != selected:
            continue
        try:
            if validate_task_result(dict(receipt), 0, expected_session=selected) != "degraded":
                return None
            manifest = receipt["manifest"]
            if manifest["code_set_hash"] != canonical_digest(sorted(codes)):
                return None
            native = manifest["native_history"]
            return {"observed_count": native["roster_count"], "eligible_count": native["available_count"],
                    "excluded_count": native["missing_count"], "source": "eastmoney.push2his"}
        except (KeyError, TypeError, ValueError):
            return None
    return None


def _live_sector_metrics(result, changes, industry_changes, sessions, now):
    from server.common.sector_live import read_live_boards
    from tools.fetch_sector_heat_east_daily import _build_fixed_industry_rows, _source_timestamp
    selected = sessions[-1]
    try:
        snapshots = read_live_boards(selected, now=now)
    except (OSError, sqlite3.Error, RuntimeError, TimeoutError, ValueError) as exc:
        logger.warning("sector live capture unavailable: %s", exc)
        snapshots = {"error_3": str(exc), "error_2": str(exc)}
    for kind in (3, 2):
        if snapshots.get(f"error_{kind}"):
            logger.warning("sector live kind=%s unavailable: %s", kind, snapshots[f"error_{kind}"])
    anchor = now
    if time(11, 30) < now.time() < time(13):
        anchor = now.replace(hour=11, minute=30, second=0, microsecond=0)
    elif now.time() > time(15):
        anchor = now.replace(hour=15, minute=0, second=0, microsecond=0)
    for kind, section, history, source in (
        (3, "concept", changes, _HEATMAP_CONCEPT_SOURCE),
        (2, "industry", industry_changes, _HEATMAP_INDUSTRY_SOURCE),
    ):
        rows = snapshots.get(kind, [])
        stamps = [_source_timestamp(row["f124"]) for row in rows]
        as_of = min(stamps) if stamps else None
        # Do not carry a stale board into a current ranking. Lunch/close pauses
        # measure age against the end of the preceding trading window.
        fresh = as_of is not None and (anchor - as_of).total_seconds() <= 180
        metrics = result[section]
        if not fresh:
            for metric in metrics.values():
                metric.update(status="unavailable", rows=[], as_of=as_of.isoformat(sep=" ") if as_of else None,
                              note="盘中板块数据已过期" if rows else "盘中板块源暂不可用，将自动重试")
            continue
        names = {row["f12"]: row["f14"] for row in rows}
        current, flow = [], []
        if kind == 3:
            current = [{"code": row["f12"], "session": selected, "change_pct": row.get("f3"),
                        "close": row.get("f2"), "change": row.get("f4")} for row in rows]
            flow_names = names
        else:
            fixed, _ = _build_fixed_industry_rows([
                {"concept_code": row["f12"], "concept_name": row["f14"],
                 "change_pct": _number(row.get("f3")), "hot_value": _number(row.get("f6"))}
                for row in rows
            ])
            current = [{"code": row["concept_name"], "session": selected, "change_pct": row["change_pct"]} for row in fixed]
            names = {row["code"]: row["code"] for row in current}
            flow_names = {row["concept_code"]: row["concept_name"] for row in fixed if row["hot_tag"] == "东财一级行业成交额"}
        metrics["change"], metrics["five_day_return"] = _sector_changes(
            [row for row in history if str(row["session"])[:10] != selected] + current,
            names, sessions, source, native=(kind == 3),
        )
        flow_source = _HEATMAP_CONCEPT_FLOW_SOURCE if kind == 3 else _HEATMAP_INDUSTRY_FLOW_SOURCE
        for row in rows:
            main, largest, big = map(_number, (row.get("f62"), row.get("f66"), row.get("f72")))
            if row["f12"] in flow_names and None not in (main, largest, big) and abs(main - largest - big) <= 0.03:
                flow.append({"code": row["f12"], "name": flow_names[row["f12"]], "value": main, "source": flow_source})
        metrics["net_inflow"] = _sector_rank(flow, flow_source)
        for mode, metric in metrics.items():
            metric["as_of"] = as_of.isoformat(sep=" ")
            metric["note"] += " · 盘中观测" + (" · 前4日加当日盘中" if mode == "five_day_return" else "")
            if mode == "five_day_return":
                for row in metric["rows"]:
                    row["series_label"] = "前4日及当日盘中"
    result["observation_mode"] = "intraday"
    return result


def build_sector_heatmap(day: date, *, now: datetime) -> dict:
    started = monotonic()
    selected = day.isoformat()
    concept = {"change": _sector_rank([], _HEATMAP_CONCEPT_SOURCE),
               "five_day_return": _sector_rank([], _HEATMAP_CONCEPT_SOURCE),
               "net_inflow": _sector_rank([], _HEATMAP_CONCEPT_FLOW_SOURCE)}
    industry = {"change": _sector_rank([], _HEATMAP_INDUSTRY_SOURCE),
                "five_day_return": _sector_rank([], _HEATMAP_INDUSTRY_SOURCE),
                "net_inflow": _sector_rank([], _HEATMAP_INDUSTRY_FLOW_SOURCE)}
    result = {"requested_date": selected, "trade_date": None, "concept": concept, "industry": industry}
    if day > now.date() or (day == now.date() and now.time() < time(9, 25)):
        return result
    deadline = monotonic() + 8
    sessions = _sector_read(get_engine, """
        SELECT /*+ MAX_EXECUTION_TIME(1200) */ trade_date FROM si_trade_calendar
        WHERE trade_status=1 AND trade_date <= :selected
        ORDER BY trade_date DESC LIMIT :session_limit
    """, {"selected": selected, "session_limit": _HEATMAP_SESSIONS}, deadline=deadline,
        limit=_HEATMAP_SESSIONS, stage="trading calendar")
    sessions = [str(row["trade_date"])[:10] for row in reversed(sessions)]
    if not sessions or sessions[-1] != selected or len(set(sessions)) != len(sessions):
        return result
    result["trade_date"] = selected
    live = day == now.date() and now.time() < time(15, 10)
    bounds = {"selected": selected, "start": sessions[0], "now": now}
    changes = _sector_read(get_kline_engine, """
        SELECT /*+ MAX_EXECUTION_TIME(1800) */ index_code AS code, trade_date AS session, trade_time,
               change_pct, close, `change`
        FROM sm_concept_east_kline WHERE k_type=1 AND trade_date BETWEEN :start AND :selected
          AND etl_sync_at <= :now LIMIT :limit
    """, bounds, deadline=deadline, limit=len(sessions) * _HEATMAP_BOARD_LIMIT, stage="concept closes")
    changes = [row for row in changes if _clock(row["trade_time"]) == _clock(row["session"])]
    industry_changes = _sector_read(get_engine, """
        SELECT /*+ MAX_EXECUTION_TIME(1500) */ concept_name AS code, concept_code AS native_code,
               snapshot_date AS session, change_pct, hot_tag
        FROM st_hot_concept_ths_daily WHERE plate_type=3 AND snapshot_date BETWEEN :start AND :selected
          AND hot_tag LIKE '东财一级行业%' AND etl_sync_at <= :now LIMIT :limit
    """, bounds, deadline=deadline, limit=len(sessions) * 100, stage="industry closes")
    if live:
        return _live_sector_metrics(result, changes, industry_changes, sessions, now + timedelta(seconds=monotonic() - started))
    flows = _sector_read(get_engine, """
        SELECT /*+ MAX_EXECUTION_TIME(1400) */ index_code AS code, MAX(index_name) AS name,
               MAX(main_net_inflow) AS main_net_inflow, MAX(max_net_inflow) AS max_net_inflow, MAX(lg_net_inflow) AS lg_net_inflow
        FROM sm_concept_capital_flow_east WHERE days_type=1 AND snapshot_at=:snapshot AND etl_sync_at <= :now
          AND index_code LIKE 'BK%' GROUP BY index_code HAVING COUNT(*)=1 LIMIT :limit
    """, {**bounds, "snapshot": selected + " 00:00:00"}, deadline=deadline,
        limit=_HEATMAP_BOARD_LIMIT, stage="concept capital flow")
    names = {row["code"]: row["name"] for row in flows if row["name"]}
    names.update({row["index_code"]: row["index_name"] for row in _read_sector_store(read_concept_names, selected, now)})
    concept["change"], concept["five_day_return"] = _sector_changes(changes, names, sessions, _HEATMAP_CONCEPT_SOURCE, native=True)
    flow_rows = []
    for row in flows:
        code = row["code"]
        main, big, largest = map(_number, (row["main_net_inflow"], row["lg_net_inflow"], row["max_net_inflow"]))
        if re.fullmatch(r"BK[0-9]{4,8}", code) and None not in (main, big, largest) and abs(main - big - largest) <= 0.03:
            flow_rows.append({"code": code, "name": names.get(code, code), "value": main, "source": _HEATMAP_CONCEPT_FLOW_SOURCE})
    concept["net_inflow"] = _sector_rank(flow_rows, _HEATMAP_CONCEPT_FLOW_SOURCE)

    # The collector's fixed industry names identify the board. Its representative
    # vendor code may change when a primary industry aggregates several children.
    industry_names = {row["code"]: row["code"] for row in industry_changes if row["code"]}
    industry["change"], industry["five_day_return"] = _sector_changes(
        industry_changes, industry_names, sessions, _HEATMAP_INDUSTRY_SOURCE,
    )
    native_industries = defaultdict(set)
    for row in industry_changes:
        if str(row["session"])[:10] == selected and row["hot_tag"] == "东财一级行业成交额":
            native_industries[row["native_code"]].add(row["code"])
    industry_flows = []
    for row in _read_sector_store(read_industry_flow, selected, now):
        name_set = native_industries[row["index_code"]]
        if len(name_set) == 1:
            industry_flows.append({"code": row["index_code"], "name": next(iter(name_set)),
                                   "value": float(row["main_net_inflow"]), "source": _HEATMAP_INDUSTRY_FLOW_SOURCE})
    industry["net_inflow"] = _sector_rank(industry_flows, _HEATMAP_INDUSTRY_FLOW_SOURCE)
    closes = {row["code"]: _number(row["close"]) for row in changes if str(row["session"])[:10] == selected}
    coverage = _concept_close_coverage(selected, now, set(closes), deadline)
    if coverage:
        note = (f"收盘行情已核验 {coverage['eligible_count']}/{coverage['observed_count']} 个板块，"
                f"{coverage['excluded_count']} 个未返回收盘行情")
        for metric in ("change", "five_day_return"):
            concept[metric]["coverage"] = coverage
            concept[metric]["note"] += f" · {note}"
    flow_coverage = _concept_flow_history_coverage(selected, now, {row["code"] for row in flow_rows}, deadline)
    if flow_coverage:
        metric = concept["net_inflow"]
        metric["coverage"] = flow_coverage
        metric["note"] = (f"东财历史日资金流 · 已核验 {flow_coverage['eligible_count']}/"
                          f"{flow_coverage['observed_count']} 个当日板块")
        if flow_coverage["excluded_count"]:
            metric["note"] += f"，{flow_coverage['excluded_count']} 个未返回可核验数据"
        for row in metric["rows"]:
            row["source"] = "东财历史日资金流"
    _concept_minute_curves(concept["change"], closes, selected, now, deadline)
    _attach_heatmap_flow_curves(result, sessions, now, deadline)
    return result


def _attach_heatmap_flow_curves(result: dict, sessions: list[str], now: datetime, deadline: float) -> None:
    """Attach real 5-session flow series (or matching 5-day price curve when flow history has <2 sessions)."""
    if not sessions:
        return
    c_rows = (result.get("concept") or {}).get("net_inflow", {}).get("rows") or []
    c_codes = [str(r.get("code") or "") for r in c_rows if re.fullmatch(r"BK[0-9]{4,8}", str(r.get("code") or ""))]
    c_series: dict[str, list[float]] = {}
    if c_codes and len(sessions) >= 2:
        binds = {f"c_{i}": code for i, code in enumerate(c_codes[:24])}
        sbinds = {f"s_{i}": f"{s} 00:00:00" for i, s in enumerate(sessions)}
        ph = ", ".join(f":{k}" for k in binds)
        sph = ", ".join(f":{k}" for k in sbinds)
        rows = _sector_read(get_engine, f"""
            SELECT /*+ MAX_EXECUTION_TIME(1400) */ index_code AS code, snapshot_at, MAX(main_net_inflow) AS val
            FROM sm_concept_capital_flow_east
            WHERE days_type=1 AND index_code IN ({ph}) AND snapshot_at IN ({sph}) AND etl_sync_at <= :now
            GROUP BY index_code, snapshot_at HAVING COUNT(*)=1 LIMIT :limit
        """, {**binds, **sbinds, "now": now}, deadline=deadline, limit=len(c_codes[:24]) * len(sessions),
            stage="concept flow curves")
        by_code: dict[str, dict[str, float]] = defaultdict(dict)
        for r in rows:
            val = _number(r.get("val"))
            if val is not None:
                by_code[str(r["code"])][str(r["snapshot_at"])[:10]] = val
        for code, dated in by_code.items():
            pts = [dated[s] for s in sessions if s in dated]
            if len(pts) >= 2:
                c_series[code] = pts
    five_map: dict[str, tuple[list[float], str]] = {}
    for section in ("concept", "industry"):
        for r in ((result.get(section) or {}).get("five_day_return") or {}).get("rows") or []:
            if isinstance(r.get("series"), list) and len(r["series"]) >= 2:
                label = str(r.get("series_label") or "近 5 个交易日")
                for key in (str(r.get("code") or ""), str(r.get("name") or "")):
                    if key:
                        five_map[f"{section}:{key}"] = (r["series"], label)
    for row in c_rows:
        if isinstance(row.get("series"), list) and len(row["series"]) >= 2:
            continue
        code = str(row.get("code") or "")
        if code in c_series:
            row["series"] = c_series[code]
            row["series_label"] = "近5日主力净流入"
        elif f"concept:{code}" in five_map:
            row["series"], row["series_label"] = five_map[f"concept:{code}"]
    i_rows = (result.get("industry") or {}).get("net_inflow", {}).get("rows") or []
    if i_rows and len(sessions) >= 2:
        i_hist: dict[str, list[float]] = defaultdict(list)
        for sess in sessions:
            for fr in _read_sector_store(read_industry_flow, sess, now):
                val = _number(fr.get("main_net_inflow"))
                if val is not None:
                    i_hist[str(fr.get("index_code") or "")].append(val)
        for row in i_rows:
            if isinstance(row.get("series"), list) and len(row["series"]) >= 2:
                continue
            pts = i_hist.get(str(row.get("code") or "")) or []
            if len(pts) >= 2:
                row["series"] = pts
                row["series_label"] = "近5日主力净流入"
            elif f"industry:{row.get('name')}" in five_map:
                row["series"], row["series_label"] = five_map[f"industry:{row.get('name')}"]


def _backfill_stored_heatmap_series(stored: dict, selected: str, *, now: datetime) -> None:
    """Populate missing concept.change / net_inflow curves on previously persisted snapshots."""
    if not isinstance(stored, dict):
        return
    c_change_rows = ((stored.get("concept") or {}).get("change") or {}).get("rows") or []
    need_c_change = bool(c_change_rows) and not any(isinstance(r.get("series"), list) and len(r["series"]) >= 2 for r in c_change_rows)
    need_flow = any(
        bool(rows_list) and not any(isinstance(r.get("series"), list) and len(r["series"]) >= 2 for r in rows_list)
        for rows_list in (
            ((stored.get("concept") or {}).get("net_inflow") or {}).get("rows") or [],
            ((stored.get("industry") or {}).get("net_inflow") or {}).get("rows") or [],
        )
    )
    if not (need_c_change or need_flow):
        return
    c_flow_rows = ((stored.get("concept") or {}).get("net_inflow") or {}).get("rows") or []
    i_flow_rows = ((stored.get("industry") or {}).get("net_inflow") or {}).get("rows") or []
    cache_key = f"{selected}|{len(c_change_rows)}|{len(c_flow_rows)}|{len(i_flow_rows)}|{c_change_rows[0].get('code') if c_change_rows else ''}"
    now_mono = monotonic()
    with _cache_lock:
        cached_curves = _heatmap_series_cache.get(cache_key)
        if cached_curves and now_mono - cached_curves[0] < 120:
            _heatmap_series_cache.move_to_end(cache_key)
            curve_map = cached_curves[1]
            for section in ("concept", "industry"):
                for mode in ("change", "net_inflow"):
                    for row in ((stored.get(section) or {}).get(mode) or {}).get("rows") or []:
                        if isinstance(row.get("series"), list) and len(row["series"]) >= 2:
                            continue
                        k = f"{section}:{mode}:{row.get('code') or ''}:{row.get('name') or ''}"
                        if k in curve_map:
                            row["series"], row["series_label"] = curve_map[k]
            return
    deadline = monotonic() + 4
    sessions = _sector_read(get_engine, """
        SELECT /*+ MAX_EXECUTION_TIME(1000) */ trade_date FROM si_trade_calendar
        WHERE trade_status=1 AND trade_date <= :selected ORDER BY trade_date DESC LIMIT :session_limit
    """, {"selected": selected, "session_limit": _HEATMAP_SESSIONS}, deadline=deadline, limit=_HEATMAP_SESSIONS,
        stage="stored heatmap sessions")
    sessions = [str(row["trade_date"])[:10] for row in reversed(sessions)]
    if len(sessions) < 2:
        return
    if need_c_change:
        codes = [str(r.get("code") or "") for r in c_change_rows if re.fullmatch(r"BK[0-9]{4,8}", str(r.get("code") or ""))]
        if codes:
            binds = {f"cc_{i}": code for i, code in enumerate(codes[:24])}
            ph = ", ".join(f":{k}" for k in binds)
            krows = _sector_read(get_kline_engine, f"""
                SELECT /*+ MAX_EXECUTION_TIME(1500) */ index_code AS code, trade_date AS session, trade_time, close, `change`
                FROM sm_concept_east_kline
                WHERE k_type=1 AND index_code IN ({ph}) AND trade_date BETWEEN :start AND :selected AND etl_sync_at <= :now
                LIMIT :limit
            """, {**binds, "start": sessions[0], "selected": selected, "now": now}, deadline=deadline,
                limit=len(codes[:24]) * len(sessions) * 2, stage="stored concept change curves")
            krows = [r for r in krows if _clock(r["trade_time"]) == _clock(r["session"])]
            by_code: dict[str, dict[str, dict]] = defaultdict(dict)
            for r in krows:
                by_code[str(r["code"])][str(r["session"])[:10]] = r
            for row in c_change_rows:
                if isinstance(row.get("series"), list) and len(row["series"]) >= 2:
                    continue
                window = [by_code[str(row.get("code") or "")].get(s) for s in sessions]
                if len(window) == len(sessions) and all(w is not None for w in window):
                    series = _native_close_series(window)
                    if len(series) >= 2:
                        row["series"] = series
                        row["series_label"] = "近 5 个交易日"
    _attach_heatmap_flow_curves(stored, sessions, now, deadline)
    i_flow_rows = ((stored.get("industry") or {}).get("net_inflow") or {}).get("rows") or []
    missing_ind = [str(r.get("name") or "") for r in i_flow_rows if r.get("name") and not (isinstance(r.get("series"), list) and len(r["series"]) >= 2)]
    if missing_ind:
        nb = {f"in_{i}": nm for i, nm in enumerate(missing_ind[:24])}
        nph = ", ".join(f":{k}" for k in nb)
        ir = _sector_read(get_engine, f"""
            SELECT /*+ MAX_EXECUTION_TIME(1400) */ concept_name AS code, snapshot_date AS session, change_pct
            FROM st_hot_concept_ths_daily
            WHERE plate_type=3 AND snapshot_date BETWEEN :start AND :selected
              AND hot_tag LIKE '东财一级行业%' AND concept_name IN ({nph}) AND etl_sync_at <= :now
            LIMIT :limit
        """, {**nb, "start": sessions[0], "selected": selected, "now": now}, deadline=deadline,
            limit=len(missing_ind[:24]) * len(sessions) * 2, stage="stored industry inflow fallback curves")
        by_nm: dict[str, dict[str, float]] = defaultdict(dict)
        for r in ir:
            pct = _number(r.get("change_pct"))
            if pct is not None:
                by_nm[str(r["code"])][str(r["session"])[:10]] = pct
        for row in i_flow_rows:
            if isinstance(row.get("series"), list) and len(row["series"]) >= 2:
                continue
            dated = by_nm.get(str(row.get("name") or "")) or {}
            if all(s in dated for s in sessions):
                g = 1.0
                s_pts = [0.0]
                for s in sessions:
                    g *= 1 + dated[s] / 100.0
                    s_pts.append(round((g - 1) * 100.0, 8))
                row["series"] = s_pts
                row["series_label"] = "近 5 个交易日"
    populated: dict[str, tuple[list[float], str]] = {}
    for section in ("concept", "industry"):
        for mode in ("change", "net_inflow"):
            for row in ((stored.get(section) or {}).get(mode) or {}).get("rows") or []:
                if isinstance(row.get("series"), list) and len(row["series"]) >= 2:
                    k = f"{section}:{mode}:{row.get('code') or ''}:{row.get('name') or ''}"
                    populated[k] = (list(row["series"]), str(row.get("series_label") or "近 5 个交易日"))
    if populated:
        with _cache_lock:
            _heatmap_series_cache[cache_key] = (monotonic(), populated)
            _heatmap_series_cache.move_to_end(cache_key)
            while len(_heatmap_series_cache) > 24:
                _heatmap_series_cache.popitem(last=False)


@router.get("/monitor/sector-heatmap")
def sector_heatmap(requested: str = Query(alias="date", pattern=r"^\d{4}-\d{2}-\d{2}$")) -> dict:
    selected_day = _selected_day(requested)
    now = datetime.now(SHANGHAI).replace(tzinfo=None)
    stored = dashboard_store.heatmap(requested, now=now)
    if stored is not None:
        _backfill_stored_heatmap_series(stored, requested, now=now)
        return stored
    if _can_read_closed_board_direct(selected_day, now):
        return build_sector_heatmap(selected_day, now=now)
    raise HTTPException(status_code=503, detail="dashboard sector snapshot not published")


_ROTATION_INDEX_NAMES = {
    "000001": "上证指数",
    "000300": "沪深300",
    "399006": "创业板指",
    "000852": "中证1000",
}


def _trading_minute_offset(hhmm: str) -> int:
    try:
        hour, minute = int(hhmm[:2]), int(hhmm[3:5])
    except (TypeError, ValueError):
        return 0
    total = hour * 60 + minute
    if total >= 13 * 60:
        total -= 90  # exclude 11:30-13:00 lunch break
    return total - (9 * 60 + 30)


def build_sector_intraday_rotation(
    selected: str,
    *,
    kind: str = "concept",
    metric: str = "net_inflow",
    window_min: int = 15,
    extra: str = "",
    now: datetime | None = None,
) -> dict:
    from server.common.index_live import read_intraday_index_history, read_live_indices
    from server.common.sector_live import latest_intraday_board_day, read_intraday_board_history, read_live_boards

    now_dt = now or datetime.now(SHANGHAI).replace(tzinfo=None)
    kind_key = "industry" if kind == "industry" else "concept"
    kind_num = 2 if kind_key == "industry" else 3
    metric_key = "change_pct" if metric == "change_pct" else "net_inflow"
    win = window_min if window_min in (5, 15, 30, 60) else 15

    board_points = read_intraday_board_history(kind_num, selected)
    resolved_day = selected
    if not board_points:
        resolved_day = _resolve_rotation_day(selected, kind_num, now_dt)
        if resolved_day != selected:
            board_points = read_intraday_board_history(kind_num, resolved_day)
    index_points = read_intraday_index_history(resolved_day)

    is_today_live = resolved_day == now_dt.date().isoformat() and time(9, 25) <= now_dt.time() <= time(15, 10)
    if is_today_live:
        need_board = not board_points
        if board_points:
            try:
                last_cap = datetime.fromisoformat(board_points[-1]["captured_at"])
                need_board = (now_dt - last_cap).total_seconds() > 60
            except ValueError:
                need_board = True
        if need_board:
            try:
                read_live_boards(resolved_day, now=now_dt)
                board_points = read_intraday_board_history(kind_num, resolved_day)
            except Exception as exc:
                logger.warning("sector intraday rotation live board refresh skipped: %s", exc)
        if not index_points or (
            index_points
            and (now_dt - datetime.fromisoformat(index_points[-1]["captured_at"])).total_seconds() > 60
        ):
            try:
                read_live_indices(_ROTATION_INDEX_NAMES, resolved_day, now=now_dt, deadline=monotonic() + 4)
                index_points = read_intraday_index_history(resolved_day)
            except Exception as exc:
                logger.warning("sector intraday rotation live index refresh skipped: %s", exc)

    if not board_points:
        return _rotation_empty_or_close_payload(
            requested_day=selected,
            trade_day=resolved_day,
            kind_key=kind_key,
            metric_key=metric_key,
            win=win,
            now_dt=now_dt,
        )

    times = [pt["minute"] for pt in board_points]
    latest_minute = times[-1]
    latest_as_of = f"{resolved_day} {latest_minute}"

    # Build per-board time series indexed by minute position
    board_meta: dict[str, str] = {}
    board_inflow: dict[str, list[float | None]] = {}
    board_change: dict[str, list[float | None]] = {}
    n_pts = len(times)
    for idx, pt in enumerate(board_points):
        for item in pt["rows"]:
            if not isinstance(item, list) or len(item) < 4:
                continue
            code, name, chg, inflow = str(item[0]), str(item[1]), item[2], item[3]
            if not code or not name:
                continue
            board_meta[code] = name
            if code not in board_inflow:
                board_inflow[code] = [None] * n_pts
                board_change[code] = [None] * n_pts
            board_inflow[code][idx] = round(float(inflow) / 1e8, 2) if inflow is not None else None
            board_change[code][idx] = round(float(chg), 2) if chg is not None else None

    # Find pulse window baseline index
    latest_offset = _trading_minute_offset(latest_minute)
    base_idx = 0
    for idx in range(n_pts - 1, -1, -1):
        if latest_offset - _trading_minute_offset(times[idx]) >= win:
            base_idx = idx
            break
    base_minute = times[base_idx]

    def _latest_valid(vals: list[float | None]) -> float | None:
        for v in reversed(vals):
            if v is not None:
                return v
        return None

    def _at_or_before(vals: list[float | None], target_idx: int) -> float | None:
        for i in range(target_idx, -1, -1):
            if vals[i] is not None:
                return vals[i]
        return None

    snapshot_rows = []
    for code, name in board_meta.items():
        inf_vals = board_inflow[code]
        chg_vals = board_change[code]
        cur_inf = _latest_valid(inf_vals)
        cur_chg = _latest_valid(chg_vals)
        base_inf = _at_or_before(inf_vals, base_idx)
        base_chg = _at_or_before(chg_vals, base_idx)
        delta_inf = round(cur_inf - base_inf, 2) if (cur_inf is not None and base_inf is not None) else 0.0
        delta_chg = round(cur_chg - base_chg, 2) if (cur_chg is not None and base_chg is not None) else 0.0
        snapshot_rows.append({
            "code": code,
            "name": name,
            "inflow_yi": cur_inf,
            "change_pct": cur_chg,
            "delta_inflow_yi": delta_inf,
            "delta_change_pct": delta_chg,
        })

    # Choose default top inflow/outflow (or gainer/loser) + user pinned extra boards
    valid_for_metric = [
        r for r in snapshot_rows
        if (r["inflow_yi"] if metric_key == "net_inflow" else r["change_pct"]) is not None
    ]
    valid_for_metric.sort(
        key=lambda r: float(r["inflow_yi"] if metric_key == "net_inflow" else r["change_pct"]),
        reverse=True,
    )
    top_pos = [
        (r["code"], "in")
        for r in valid_for_metric[:8]
        if float(r["inflow_yi"] if metric_key == "net_inflow" else r["change_pct"]) > 0
    ]
    top_neg = [
        (r["code"], "out")
        for r in reversed(valid_for_metric[-5:])
        if float(r["inflow_yi"] if metric_key == "net_inflow" else r["change_pct"]) < 0
    ]
    chosen_codes: list[tuple[str, str]] = []
    seen_codes: set[str] = set()
    for code, direction in top_pos + top_neg:
        if code not in seen_codes:
            seen_codes.add(code)
            chosen_codes.append((code, direction))

    extra_tokens = [tok.strip() for tok in str(extra or "").split(",") if tok.strip()]
    added_extra = 0
    for tok in extra_tokens:
        if added_extra >= 8:
            break
        matched = None
        for r in valid_for_metric:
            if r["code"] == tok or r["name"] == tok:
                matched = r
                break
        if matched is None:
            for r in valid_for_metric:
                if tok in r["name"]:
                    matched = r
                    break
        if matched and matched["code"] not in seen_codes:
            seen_codes.add(matched["code"])
            chosen_codes.append((matched["code"], "pinned"))
            added_extra += 1

    row_by_code = {r["code"]: r for r in snapshot_rows}
    series = []
    for code, direction in chosen_codes:
        r = row_by_code[code]
        series.append({
            "code": code,
            "name": r["name"],
            "direction": direction,
            "latest_inflow_yi": r["inflow_yi"],
            "latest_change_pct": r["change_pct"],
            "delta_inflow_yi": r["delta_inflow_yi"],
            "delta_change_pct": r["delta_change_pct"],
            "inflow_values": board_inflow[code],
            "change_values": board_change[code],
        })

    # Pulse rankings (recent window_min delta)
    pulse_valid = [r for r in snapshot_rows if r["inflow_yi"] is not None]
    pulse_by_inflow = sorted(pulse_valid, key=lambda r: r["delta_inflow_yi"], reverse=True)
    top_surge = [r for r in pulse_by_inflow[:8] if r["delta_inflow_yi"] > 0]
    top_dump = [r for r in reversed(pulse_by_inflow[-8:]) if r["delta_inflow_yi"] < 0]

    # Align major indices to board times
    idx_by_minute: dict[str, dict[str, tuple[float, float]]] = {}
    for pt in index_points:
        minute_map: dict[str, tuple[float, float]] = {}
        for item in pt["rows"]:
            if isinstance(item, list) and len(item) >= 4:
                minute_map[str(item[0])] = (float(item[2]), float(item[3]))
        idx_by_minute[pt["minute"]] = minute_map
    idx_minutes_sorted = sorted(idx_by_minute.keys())

    indices_payload = []
    sh_series: list[float | None] = []
    for code, label in _ROTATION_INDEX_NAMES.items():
        chg_series: list[float | None] = []
        latest_price = None
        latest_chg = None
        ptr = 0
        last_seen: tuple[float, float] | None = None
        for t in times:
            while ptr < len(idx_minutes_sorted) and idx_minutes_sorted[ptr] <= t:
                val = idx_by_minute[idx_minutes_sorted[ptr]].get(code)
                if val is not None:
                    last_seen = val
                ptr += 1
            if last_seen is not None:
                latest_price, latest_chg = last_seen
                chg_series.append(round(last_seen[1], 2))
            else:
                chg_series.append(None)
        if code == "000001":
            sh_series = chg_series
        indices_payload.append({
            "code": code,
            "name": label,
            "price": latest_price,
            "change_pct": latest_chg,
            "change_values": chg_series,
        })

    # Build rotation relay timeline buckets (every win trading minutes)
    timeline = []
    if n_pts >= 2:
        buckets: list[tuple[int, int]] = []
        cur_start = 0
        cur_bucket_id = _trading_minute_offset(times[0]) // win
        for i in range(1, n_pts):
            b_id = _trading_minute_offset(times[i]) // win
            if b_id != cur_bucket_id:
                buckets.append((cur_start, i - 1))
                cur_start = i - 1
                cur_bucket_id = b_id
        buckets.append((cur_start, n_pts - 1))

        for s_idx, e_idx in reversed(buckets):
            if e_idx <= s_idx:
                continue
            deltas = []
            for code, name in board_meta.items():
                v_start = _at_or_before(board_inflow[code], s_idx)
                v_end = _at_or_before(board_inflow[code], e_idx)
                if v_start is None or v_end is None:
                    continue
                d_val = round(v_end - v_start, 2)
                c_start = _at_or_before(board_change[code], s_idx)
                c_end = _at_or_before(board_change[code], e_idx)
                d_chg = round(c_end - c_start, 2) if (c_start is not None and c_end is not None) else None
                deltas.append((code, name, d_val, d_chg))
            deltas.sort(key=lambda x: x[2], reverse=True)
            leaders = [
                {"code": c, "name": n, "delta_inflow_yi": d, "delta_change_pct": dc}
                for c, n, d, dc in deltas[:3]
                if d > 0
            ]
            laggards = [
                {"code": c, "name": n, "delta_inflow_yi": d, "delta_change_pct": dc}
                for c, n, d, dc in reversed(deltas[-2:])
                if d < 0
            ]
            sh_delta = None
            if s_idx < len(sh_series) and e_idx < len(sh_series) and sh_series[s_idx] is not None and sh_series[e_idx] is not None:
                sh_delta = round(sh_series[e_idx] - sh_series[s_idx], 2)
            timeline.append({
                "start": times[s_idx],
                "end": times[e_idx],
                "sh_delta_pct": sh_delta,
                "leaders": leaders,
                "laggards": laggards,
            })

    all_boards = sorted(
        [
            [r["code"], r["name"], r["change_pct"], r["inflow_yi"], r["delta_inflow_yi"]]
            for r in snapshot_rows
            if r["inflow_yi"] is not None or r["change_pct"] is not None
        ],
        key=lambda x: (x[3] if x[3] is not None else -1e9),
        reverse=True,
    )

    return {
        "status": "ok",
        "requested_date": selected,
        "trade_date": resolved_day,
        "kind": kind_key,
        "kind_label": "行业板块" if kind_key == "industry" else "概念板块",
        "metric": metric_key,
        "window_min": win,
        "as_of": latest_as_of,
        "point_count": n_pts,
        "times": times,
        "series": series,
        "indices": indices_payload,
        "pulse": {
            "base_minute": base_minute,
            "latest_minute": latest_minute,
            "top_surge": top_surge,
            "top_dump": top_dump,
        },
        "timeline": timeline[:16],
        "all_boards": all_boards,
        "note": f"东财盘中实时观测 · 已记录 {n_pts} 个分钟点（最新 {latest_minute}）",
    }


def _resolve_rotation_day(selected: str, kind_num: int, now_dt: datetime) -> str:
    """Resolve non-trading or pre-open dates to the latest session with recorded/market data."""
    from server.common.sector_live import latest_intraday_board_day

    today_iso = now_dt.date().isoformat()
    if selected > today_iso:
        selected = today_iso
    if selected < today_iso:
        try:
            if _trading_day(selected, monotonic() + 6.0):
                return selected
        except Exception:
            return selected
    elif selected == today_iso and now_dt.time() >= time(9, 25):
        try:
            if _trading_day(selected, monotonic() + 6.0):
                return selected
        except Exception:
            pass

    live_day = None
    try:
        live_day = latest_intraday_board_day(kind_num, max_day=selected)
    except Exception:
        live_day = None
    cal_day = None
    try:
        rows = _read(
            get_engine(),
            "SELECT /*+ MAX_EXECUTION_TIME(1500) */ trade_date FROM si_trade_calendar WHERE trade_status=1 AND trade_date <= :d ORDER BY trade_date DESC LIMIT 1",
            {"d": selected},
            deadline=monotonic() + 6.0,
        )
        if rows and rows[0].get("trade_date"):
            cal_day = str(rows[0]["trade_date"])[:10]
    except Exception:
        cal_day = None
    return max((d for d in (live_day, cal_day) if d), default=selected)


def _rotation_empty_or_close_payload(
    *,
    requested_day: str,
    trade_day: str,
    kind_key: str,
    metric_key: str,
    win: int,
    now_dt: datetime,
) -> dict:
    """Return closing sector catalog + index snapshot when intraday minute history is absent."""
    kind_label = "行业板块" if kind_key == "industry" else "概念板块"
    if requested_day == now_dt.date().isoformat() and now_dt.time() < time(9, 25) and trade_day == requested_day:
        return {
            "status": "empty",
            "requested_date": requested_day,
            "trade_date": trade_day,
            "kind": kind_key,
            "kind_label": kind_label,
            "metric": metric_key,
            "window_min": win,
            "as_of": None,
            "point_count": 0,
            "times": [],
            "series": [],
            "indices": [],
            "pulse": {"base_minute": None, "latest_minute": None, "top_surge": [], "top_dump": []},
            "timeline": [],
            "all_boards": [],
            "note": "当前尚无该交易日的盘中分钟轨迹（交易时段 09:25 起每分钟自动累积）。",
        }

    idx_deadline = monotonic() + 8.0
    indices_payload: list[dict] = []
    all_boards: list[list] = []
    top_surge: list[dict] = []
    top_dump: list[dict] = []
    try:
        idx_codes = list(_ROTATION_INDEX_NAMES.keys())
        idx_binds = ", ".join(f":c{i}" for i in range(len(idx_codes)))
        idx_params = {f"c{i}": code for i, code in enumerate(idx_codes)}
        idx_params["td"] = trade_day
        idx_rows = _read(
            get_kline_engine(),
            f"SELECT /*+ MAX_EXECUTION_TIME(2500) */ index_code, close, change_pct FROM sm_index_kline "
            f"WHERE k_type=1 AND trade_date=:td AND index_code IN ({idx_binds})",
            idx_params,
            deadline=idx_deadline,
        )
        by_code = {str(r["index_code"]): r for r in idx_rows}
        for code, label in _ROTATION_INDEX_NAMES.items():
            row = by_code.get(code)
            if row:
                indices_payload.append({
                    "code": code,
                    "name": label,
                    "price": round(float(row["close"]), 2) if row.get("close") is not None else None,
                    "change_pct": round(float(row["change_pct"]), 2) if row.get("change_pct") is not None else None,
                    "change_values": [],
                })
    except Exception as exc:
        logger.warning("sector intraday rotation closing index fallback failed: %s", exc)
        indices_payload = []

    try:
        board_deadline = monotonic() + 10.0
        if kind_key == "concept":
            flows = _read(
                get_engine(),
                "SELECT /*+ MAX_EXECUTION_TIME(3000) */ index_code AS code, MAX(index_name) AS name, "
                "MAX(main_net_inflow) AS inflow, MAX(change_pct) AS chg "
                "FROM sm_concept_capital_flow_east WHERE days_type=1 AND snapshot_at=:snap "
                "AND index_code LIKE 'BK%' GROUP BY index_code LIMIT 1500",
                {"snap": f"{trade_day} 00:00:00"},
                deadline=board_deadline,
            )
            board_rows = []
            for r in flows:
                code = str(r.get("code") or "")
                name = str(r.get("name") or "").strip()
                if not code or not name:
                    continue
                inf = round(float(r["inflow"]) / 1e8, 2) if r.get("inflow") is not None else None
                chg = round(float(r["chg"]), 2) if r.get("chg") is not None else None
                board_rows.append({"code": code, "name": name, "change_pct": chg, "inflow_yi": inf, "delta_inflow_yi": inf, "delta_change_pct": chg})
        else:
            ind_rows = _read(
                get_engine(),
                "SELECT /*+ MAX_EXECUTION_TIME(2000) */ concept_code AS code, concept_name AS name, MAX(change_pct) AS chg "
                "FROM st_hot_concept_ths_daily WHERE plate_type=3 AND snapshot_date=:td AND hot_tag LIKE '东财一级行业%' "
                "GROUP BY concept_code, concept_name LIMIT 200",
                {"td": trade_day},
                deadline=board_deadline,
            )
            ind_flow_map: dict[str, float] = {}
            for fr in _read_sector_store(read_industry_flow, trade_day, now_dt):
                if fr.get("index_code") and fr.get("main_net_inflow") is not None:
                    ind_flow_map[str(fr["index_code"])] = round(float(fr["main_net_inflow"]) / 1e8, 2)
            board_rows = []
            for r in ind_rows:
                code = str(r.get("code") or "")
                name = str(r.get("name") or "").strip()
                if not name:
                    continue
                chg = round(float(r["chg"]), 2) if r.get("chg") is not None else None
                inf = ind_flow_map.get(code)
                board_rows.append({"code": code or name, "name": name, "change_pct": chg, "inflow_yi": inf, "delta_inflow_yi": inf, "delta_change_pct": chg})
        sort_key = (lambda b: b["inflow_yi"] if metric_key == "net_inflow" and b["inflow_yi"] is not None else (b["change_pct"] if b["change_pct"] is not None else -1e9))
        board_rows.sort(key=sort_key, reverse=True)
        all_boards = [[r["code"], r["name"], r["change_pct"], r["inflow_yi"], r["delta_inflow_yi"]] for r in board_rows]
        top_surge = [r for r in board_rows[:8] if (r["inflow_yi"] if r["inflow_yi"] is not None else r["change_pct"] or 0) > 0]
        top_dump = [r for r in reversed(board_rows[-8:]) if (r["inflow_yi"] if r["inflow_yi"] is not None else r["change_pct"] or 0) < 0]
    except Exception as exc:
        logger.warning("sector intraday rotation closing board fallback failed: %s", exc)
        all_boards = []

    date_note = f"（已切至最近交易日 {trade_day}）" if trade_day != requested_day else ""
    note = (
        f"最近交易日 {trade_day} 暂无盘中分钟采样，当前提供收盘板块列表与指数快照（共 {len(all_boards)} 个板块；交易时段 09:25 后自动绘制分钟轨迹）{date_note}"
        if all_boards
        else "当前尚无该交易日的盘中分钟轨迹（交易时段 09:25 起每分钟自动累积）。"
    )
    return {
        "status": "empty",
        "requested_date": requested_day,
        "trade_date": trade_day,
        "kind": kind_key,
        "kind_label": kind_label,
        "metric": metric_key,
        "window_min": win,
        "as_of": f"{trade_day} 收盘" if all_boards else None,
        "point_count": 0,
        "times": [],
        "series": [],
        "indices": indices_payload,
        "pulse": {"base_minute": None, "latest_minute": f"{trade_day} 收盘" if all_boards else None, "top_surge": top_surge, "top_dump": top_dump},
        "timeline": [],
        "all_boards": all_boards,
        "note": note,
    }


@router.get("/monitor/sector-intraday-rotation")
def sector_intraday_rotation(
    requested: str | None = Query(default=None, alias="date", pattern=r"^\d{4}-\d{2}-\d{2}$"),
    kind: str = Query(default="concept", pattern=r"^(concept|industry)$"),
    metric: str = Query(default="net_inflow", pattern=r"^(net_inflow|change_pct)$"),
    window_min: int = Query(default=15, ge=5, le=60),
    extra: str = Query(default=""),
) -> dict:
    now = datetime.now(SHANGHAI).replace(tzinfo=None)
    selected = requested or now.date().isoformat()
    return build_sector_intraday_rotation(
        selected,
        kind=kind,
        metric=metric,
        window_min=window_min,
        extra=extra,
        now=now,
    )


def _fetch_eastmoney_board_members(board_code: str, *, timeout: float = 3.0) -> list[dict]:
    """Fetch verified Eastmoney BK board constituent stock codes/names with short TTL cache."""
    if not re.fullmatch(r"BK[0-9]{4,8}", board_code):
        return []
    now_mono = monotonic()
    with _cache_lock:
        cached = _board_member_cache.get(board_code)
        if cached and now_mono - cached[0] < 300:
            _board_member_cache.move_to_end(board_code)
            return list(cached[1])
    try:
        from tools.sync_eastmoney_concept_market import _resolved_curl_json
        payload = _resolved_curl_json(
            "https://push2delay.eastmoney.com/api/qt/clist/get",
            {
                "fs": f"b:{board_code}",
                "fields": "f12,f14",
                "fid": "f3",
                "po": 1,
                "pz": 80,
                "pn": 1,
                "np": 1,
                "fltt": 2,
                "invt": 2,
            },
            host="push2delay.eastmoney.com",
            timeout=max(1, int(timeout)),
        )
        diff = ((payload or {}).get("data") or {}).get("diff") or []
        out = []
        seen: set[str] = set()
        for item in diff:
            if not isinstance(item, dict):
                continue
            sc = str(item.get("f12") or "").strip().zfill(6)
            sn = str(item.get("f14") or sc).strip()
            if re.fullmatch(r"[0-9]{6}", sc) and sc not in seen:
                seen.add(sc)
                out.append({"stock_code": sc, "short_name": sn or sc})
        if out:
            with _cache_lock:
                _board_member_cache[board_code] = (monotonic(), out)
                _board_member_cache.move_to_end(board_code)
                while len(_board_member_cache) > 128:
                    _board_member_cache.popitem(last=False)
        return out
    except Exception as exc:
        logger.warning("eastmoney board directory %s unavailable: %s", board_code, type(exc).__name__)
        return []


def _lookup_sector_members(kind: str, code: str, name: str, selected: str, *, now: datetime, limit: int) -> tuple[list[dict], str]:
    """Resolve board constituent codes & names from verified catalog/snapshot tables without fabricating."""
    deadline = monotonic() + 4
    board_code = str(code or "").strip()[:80]
    board_name = str(name or board_code or "").strip()[:120]
    stripped = re.sub(r"(?:概念|_含一字|_含昨日涨停)$", "", board_name).strip() or board_name
    candidates = [x for x in dict.fromkeys([board_name, stripped, board_code]) if x]
    c_binds = {f"n_{i}": val for i, val in enumerate(candidates)}
    c_ph = ", ".join(f":{k}" for k in c_binds)

    if kind == "industry":
        sw_candidates = [f"SW1{v}" if not v.startswith("SW1") else v for v in candidates]
        sw_binds = {f"sw_{i}": val for i, val in enumerate(sw_candidates)}
        sw_ph = ", ".join(f":{k}" for k in sw_binds)
        rows = _sector_read(get_engine, f"""
            SELECT /*+ MAX_EXECUTION_TIME(1500) */ stock_code, MAX(short_name) AS short_name
            FROM qmt_industry_member_snapshot
            WHERE snapshot_date = (
                SELECT MAX(snapshot_date) FROM qmt_industry_member_snapshot
                WHERE snapshot_date <= :selected AND industry_code IN ({sw_ph})
            )
              AND industry_code IN ({sw_ph})
            GROUP BY stock_code LIMIT :limit
        """, {**sw_binds, "selected": selected}, deadline=deadline, limit=3000, stage="qmt industry members")
        if rows:
            return rows, "qmt_industry_member_snapshot"
        rows = _sector_read(get_engine, f"""
            SELECT /*+ MAX_EXECUTION_TIME(1500) */ sp.stock_code, COALESCE(MAX(ac.short_name), sp.stock_code) AS short_name
            FROM si_stock_plate_east sp
            LEFT JOIN si_all_code ac ON ac.stock_code = sp.stock_code
            WHERE sp.plate_type = '行业' AND sp.plate_name IN ({c_ph})
            GROUP BY sp.stock_code LIMIT :limit
        """, c_binds, deadline=deadline, limit=3000, stage="east plate industry members")
        if rows:
            return rows, "si_stock_plate_east"
        rows = _sector_read(get_engine, f"""
            SELECT /*+ MAX_EXECUTION_TIME(1500) */ sw.stock_code, COALESCE(MAX(ac.short_name), sw.stock_code) AS short_name
            FROM si_industry_sw sw
            LEFT JOIN si_all_code ac ON ac.stock_code = sw.stock_code
            WHERE sw.industry_type = '申万一级' AND sw.industry_name IN ({c_ph})
            GROUP BY sw.stock_code LIMIT :limit
        """, c_binds, deadline=deadline, limit=3000, stage="sw industry members")
        if rows:
            return rows, "si_industry_sw"
        if re.fullmatch(r"BK[0-9]{4,8}", board_code):
            bk_rows = _fetch_eastmoney_board_members(board_code, timeout=3.0)
            if bk_rows:
                return bk_rows, "eastmoney_board_directory"
        return [], "unavailable"

    rows = _sector_read(get_engine, f"""
        SELECT /*+ MAX_EXECUTION_TIME(1200) */ stock_code, MAX(short_name) AS short_name
        FROM si_concept_constituent_east WHERE concept_code IN ({c_ph})
        GROUP BY stock_code LIMIT :limit
    """, c_binds, deadline=deadline, limit=3000, stage="si_concept_constituent_east")
    if rows:
        return rows, "si_concept_constituent_east"

    rows = _sector_read(get_engine, f"""
        SELECT /*+ MAX_EXECUTION_TIME(1500) */ stock_code, MAX(short_name) AS short_name
        FROM qmt_concept_member_snapshot
        WHERE snapshot_date = (
            SELECT MAX(snapshot_date) FROM qmt_concept_member_snapshot
            WHERE snapshot_date <= :selected AND concept_code IN ({c_ph})
        )
          AND concept_code IN ({c_ph})
        GROUP BY stock_code LIMIT :limit
    """, {**c_binds, "selected": selected}, deadline=deadline, limit=3000, stage="qmt concept members")
    if rows:
        return rows, "qmt_concept_member_snapshot"

    rows = _sector_read(get_engine, f"""
        SELECT /*+ MAX_EXECUTION_TIME(1200) */ ce.stock_code, COALESCE(MAX(ac.short_name), ce.stock_code) AS short_name
        FROM si_stock_concept_east ce
        LEFT JOIN si_all_code ac ON ac.stock_code = ce.stock_code
        WHERE ce.name IN ({c_ph})
        GROUP BY ce.stock_code LIMIT :limit
    """, c_binds, deadline=deadline, limit=3000, stage="east stock concept members")
    if rows:
        return rows, "si_stock_concept_east"

    rows = _sector_read(get_engine, f"""
        SELECT /*+ MAX_EXECUTION_TIME(1200) */ sp.stock_code, COALESCE(MAX(ac.short_name), sp.stock_code) AS short_name
        FROM si_stock_plate_east sp
        LEFT JOIN si_all_code ac ON ac.stock_code = sp.stock_code
        WHERE sp.plate_type = '概念' AND sp.plate_name IN ({c_ph})
        GROUP BY sp.stock_code LIMIT :limit
    """, c_binds, deadline=deadline, limit=3000, stage="east plate concept members")
    if rows:
        return rows, "si_stock_plate_east"

    rows = _sector_read(get_engine, f"""
        SELECT /*+ MAX_EXECUTION_TIME(1200) */ ct.stock_code, MAX(ct.short_name) AS short_name
        FROM si_concept_constituent_ths ct
        JOIN si_concept_code_ths cc ON ct.query_key = cc.index_code AND ct.query_type = 'index_code'
        WHERE cc.name IN ({c_ph})
        GROUP BY ct.stock_code LIMIT :limit
    """, c_binds, deadline=deadline, limit=3000, stage="ths concept members")
    if rows:
        return rows, "si_concept_constituent_ths"

    if re.fullmatch(r"BK[0-9]{4,8}", board_code):
        bk_rows = _fetch_eastmoney_board_members(board_code, timeout=3.0)
        if bk_rows:
            return bk_rows, "eastmoney_board_directory"
    return [], "unavailable"


@router.get("/monitor/sector-members")
def monitor_sector_members(
    kind: str = Query(pattern=r"^(concept|industry)$"),
    code: str = Query(default="", max_length=80),
    name: str = Query(default="", max_length=120),
    requested: str = Query(alias="date", pattern=r"^\d{4}-\d{2}-\d{2}$"),
    limit: int = Query(default=30, ge=1, le=80),
) -> dict:
    selected_day = _selected_day(requested)
    now = datetime.now(SHANGHAI).replace(tzinfo=None)
    raw_members, source = _lookup_sector_members(kind, code, name, requested, now=now, limit=limit)
    members_map: dict[str, dict] = {}
    for row in raw_members:
        sc = str(row.get("stock_code") or "").strip().zfill(6)
        if not re.fullmatch(r"[0-9]{6}", sc):
            continue
        sn = str(row.get("short_name") or sc).strip()
        members_map[sc] = {"stock_code": sc, "short_name": sn or sc, "price": None, "change_pct": None, "amount": None}

    codes_list = sorted(members_map.keys())
    if codes_list:
        binds = {f"ms_{i}": sc for i, sc in enumerate(codes_list[:2000])}
        ph = ", ".join(f":{k}" for k in binds)
        krows = _sector_read(get_kline_engine, f"""
            SELECT /*+ MAX_EXECUTION_TIME(2500) INDEX(sm_stock_kline idx_date_ktype) */ stock_code,
                   close AS price, pre_close, amount
            FROM sm_stock_kline
            WHERE trade_date = :selected AND k_type = 1 AND adjust_type = 0 AND stock_code IN ({ph})
            LIMIT :limit
        """, {**binds, "selected": requested}, deadline=monotonic() + 4, limit=2500, stage="sector member kline")
        for r in krows:
            sc = str(r.get("stock_code") or "").zfill(6)
            if sc not in members_map:
                continue
            px = _number(r.get("price"))
            pre = _number(r.get("pre_close"))
            chg = round((px - pre) / pre * 100.0, 2) if (px is not None and pre is not None and pre > 0) else None
            members_map[sc]["price"] = px
            members_map[sc]["change_pct"] = chg
            members_map[sc]["amount"] = _number(r.get("amount"))
        if selected_day == now.date() and (_live_session(now) or time(11, 30) < now.time() < time(13)):
            try:
                crows = read_sql_rows(
                    get_current_engine(),
                    f"""
                    SELECT /*+ MAX_EXECUTION_TIME(1500) */ stock_code, price, change_pct, amount
                    FROM sm_stock_current
                    WHERE stock_code IN ({ph}) AND snapshot_at >= :selected AND snapshot_at < :tomorrow AND price > 0
                    """,
                    {**binds, "selected": requested, "tomorrow": (selected_day + timedelta(days=1)).isoformat()},
                    context="sector_members_live",
                )
                for r in crows:
                    sc = str(r.get("stock_code") or "").zfill(6)
                    if sc in members_map:
                        members_map[sc]["price"] = _number(r.get("price"))
                        members_map[sc]["change_pct"] = _number(r.get("change_pct"))
                        members_map[sc]["amount"] = _number(r.get("amount"))
            except Exception:
                pass

    ordered = sorted(
        members_map.values(),
        key=lambda item: (
            item["change_pct"] is None,
            -(item["change_pct"] if item["change_pct"] is not None else 0.0),
            -(item["amount"] if item["amount"] is not None else 0.0),
            item["stock_code"],
        ),
    )
    return {
        "kind": kind,
        "code": code,
        "name": name or code,
        "trade_date": requested,
        "membership_source": source,
        "total": len(ordered),
        "members": ordered[:limit],
    }


@router.get("/market/panorama")
def market_panorama(
    requested: str | None = Query(default=None, alias="date"),
    force: bool = Query(default=False),
) -> dict:
    from server.engine.market_panorama import build_market_panorama

    return build_market_panorama(get_engine(), requested_date=requested, _force=force)


@router.get("/market/sector-stocks")
def market_sector_stocks(
    kind: str = Query(default="industry", pattern=r"^(concept|industry)$"),
    name: str = Query(..., min_length=1, max_length=120),
    code: str = Query(default="", max_length=80),
    requested: str | None = Query(default=None, alias="date"),
    limit: int = Query(default=30, ge=1, le=60),
) -> dict:
    from server.engine.market_panorama import build_sector_stocks_detail

    return build_sector_stocks_detail(
        get_engine(), kind=kind, name=name, code=code, trade_date=requested, limit=limit
    )


@router.post("/market/panorama/ai-attribution")
def market_panorama_ai_attribution(
    requested: str | None = Query(default=None, alias="date"),
    force: bool = Query(default=False),
) -> dict:
    from server.engine.market_panorama import generate_panorama_ai_attribution

    return generate_panorama_ai_attribution(get_engine(), requested_date=requested, force=force)


@router.get("/market/follow-desk")
def market_follow_desk(
    requested: str | None = Query(default=None, alias="date"),
    sector: str | None = Query(default=None, max_length=60),
    force: bool = Query(default=False),
) -> dict:
    from server.engine.follow_market import build_follow_market_desk

    return build_follow_market_desk(get_engine(), requested_date=requested, sector_name=sector, _force=force)


@router.get("/market/follow-sector-buckets")
def market_follow_sector_buckets(
    name: str = Query(..., min_length=1, max_length=80),
    code: str = Query(default="", max_length=60),
    stage: str = Query(default="", max_length=40),
    requested: str | None = Query(default=None, alias="date"),
    limit: int = Query(default=24, ge=1, le=50),
) -> dict:
    from server.engine.follow_market import build_mainline_three_buckets

    return build_mainline_three_buckets(
        get_engine(), sector_name=name, sector_code=code, sector_stage=stage, trade_date=requested, limit=limit
    )


@router.post("/market/compound-account")
def market_update_compound_account(
    initial_capital: float = Query(..., ge=1000.0, le=50000000.0),
    reset_epoch_now: bool = Query(default=False),
) -> dict:
    from server.engine.follow_market import compute_compound_brake_state, save_compound_account_config
    from server.engine.solo_cockpit import invalidate_solo_cockpit_cache

    eng = get_engine()
    try:
        cfg = save_compound_account_config(eng, initial_capital=initial_capital, reset_epoch_now=reset_epoch_now)
        invalidate_solo_cockpit_cache(eng)
        st = compute_compound_brake_state(eng)
        return {"status": "ok", "config": cfg, "compound_sizing": st}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/market/popularity-board")
def market_popularity_board(
    requested: str | None = Query(default=None, alias="date"),
    scope: str = Query(default="non688", pattern=r"^(all|non688|mainboard)$"),
    contestants: str = Query(default="all", pattern=r"^(all|hot)$"),
    style: str = Query(default="all", max_length=32),
    exclude_yz: bool = Query(default=False),
    limit: int = Query(default=30, ge=5, le=50),
    force: bool = Query(default=False),
) -> dict:
    from server.engine.popularity_board import build_popularity_board

    try:
        return build_popularity_board(
            get_engine(),
            requested_date=requested,
            scope=scope,
            contestant_mode=contestants,
            style_filter=style,
            exclude_yz=exclude_yz,
            limit=limit,
            force=force,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/market/behavior-context")
def market_behavior_context(
    requested: str | None = Query(default=None, alias="date"),
    force: bool = Query(default=False),
) -> dict:
    from server.engine.market_behavior_engine import build_market_behavior_context

    try:
        return build_market_behavior_context(
            get_engine(),
            requested_date=requested,
            force=force,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
