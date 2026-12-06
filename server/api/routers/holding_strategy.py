# -*- coding: utf-8 -*-
"""Point-in-time strategy projection for holdings recorded in the watchlist."""

from __future__ import annotations

import hashlib
import json
import math
import re
import threading
import weakref
from collections import OrderedDict
from contextlib import nullcontext
from datetime import date, datetime, timedelta, timezone
from time import monotonic
from typing import Any, Iterable

from sqlalchemy import bindparam, text
from sqlalchemy.engine import Connection, Engine

from server.common.pit_facts import PIT_AVAILABLE, load_event_facts
from server.engine.event_risk_engine import EventRiskEngine


_STOCK_CODE_RE = re.compile(r"^\d{6}$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SHANGHAI_TZ = timezone(timedelta(hours=8))
_TRUSTED_RUN_STATUSES = {"COMPLETED"}
_DEFENSIVE_REGIMES = {"RISK_OFF", "PANIC_RECOVERY"}
_TABLE_COLUMNS_CACHE_TTL_SECONDS = 300.0
_TABLE_COLUMNS_CACHE_MAX_ENTRIES = 128
_TABLE_COLUMNS_CACHE: OrderedDict[
    tuple[int, str], tuple[float, Any, frozenset[str]]
] = OrderedDict()
_TABLE_COLUMNS_CACHE_LOCK = threading.Lock()
_RECENT_DAILY_LOOKBACK_DAYS = 100


def _number(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) and number > 0 else None


def _range(low: Any, high: Any) -> dict[str, float] | None:
    left = _number(low)
    right = _number(high)
    if left is None and right is None:
        return None
    if left is None:
        left = right
    if right is None:
        right = left
    assert left is not None and right is not None
    return {"low": round(min(left, right), 4), "high": round(max(left, right), 4)}


def _first_text(*values: Any) -> str:
    for value in values:
        normalized = str(value or "").strip()
        if normalized:
            return normalized
    return ""


def _cutoff_datetime(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    else:
        normalized = str(value or "").strip().replace("Z", "+00:00")
        parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(_SHANGHAI_TZ).replace(tzinfo=None)
    return parsed


def build_daily_market_holding_context(
    decision_run: dict[str, Any] | None,
    trade_date: str,
) -> dict[str, Any]:
    """Project one immutable daily decision into a holding risk instruction.

    ``requested_as_of`` binds the run to the session being reviewed, while the
    run's ``trade_date`` may legitimately be the previous completed session
    during the pre-market review. Missing, blocked, or cross-session runs fail
    closed and may never silently authorize a normal HOLD.
    """
    target_date = str(trade_date or "")[:10]
    run = dict(decision_run or {})
    regime = dict(run.get("regime") or {})
    run_status = str(run.get("status") or "MISSING").upper()
    session_date = str(run.get("requested_as_of") or "")[:10]
    data_date = str(run.get("trade_date") or "")[:10]
    dominant_state = str(
        run.get("dominant_regime")
        or regime.get("dominant_state")
        or "DATA_BLOCKED"
    ).upper()
    quality_status = str(regime.get("quality_status") or "BLOCK").upper()
    risk_asset_cap = None
    for value in (run.get("risk_asset_cap"), regime.get("risk_asset_cap")):
        try:
            risk_asset_cap = max(0.0, min(1.0, float(value)))
            break
        except (TypeError, ValueError):
            continue

    blockers = []
    if not run.get("run_uid"):
        blockers.append("DAILY_DECISION_RUN_MISSING")
    if run_status not in _TRUSTED_RUN_STATUSES:
        blockers.append(f"DAILY_DECISION_RUN_{run_status}")
    if run.get("decision_integrity_verified") is not True:
        blockers.append("DAILY_DECISION_INTEGRITY_UNVERIFIED")
    if session_date != target_date:
        blockers.append("DAILY_DECISION_SESSION_MISMATCH")
    if not _DATE_RE.fullmatch(data_date) or data_date > target_date:
        blockers.append("DAILY_DECISION_DATA_DATE_INVALID")
    if quality_status != "PASS":
        blockers.append(f"DAILY_REGIME_QUALITY_{quality_status}")
    if dominant_state == "DATA_BLOCKED":
        blockers.append("DAILY_MARKET_REGIME_DATA_BLOCKED")
    if risk_asset_cap is None:
        blockers.append("DAILY_RISK_ASSET_CAP_MISSING")

    if blockers:
        market_action = "WAIT_DATA"
        risk_level = "DATA_BLOCKED"
        reason = "每日市场决策不可用或不完整，禁止用旧市场结论继续持有或加仓"
    elif dominant_state == "EXTREME" or risk_asset_cap <= 0.05:
        market_action = "SELL"
        risk_level = "EXTREME"
        reason = (
            f"每日市场状态为 {dominant_state}，风险资产上限仅 "
            f"{risk_asset_cap:.0%}，持仓进入退出优先模式"
        )
    elif dominant_state in _DEFENSIVE_REGIMES or risk_asset_cap <= 0.30:
        market_action = "REDUCE"
        risk_level = "DEFENSIVE"
        reason = (
            f"每日市场状态为 {dominant_state}，风险资产上限 "
            f"{risk_asset_cap:.0%}，现有持仓先降风险、不再死拿"
        )
    else:
        market_action = "HOLD"
        risk_level = "NORMAL"
        reason = (
            f"每日市场状态为 {dominant_state}，风险资产上限 "
            f"{risk_asset_cap:.0%}；仍须服从个股止损、趋势和事件红线"
        )

    return {
        "status": "READY" if not blockers else "BLOCKED",
        "market_action": market_action,
        "risk_level": risk_level,
        "dominant_state": dominant_state,
        "risk_asset_cap": risk_asset_cap,
        "quality_status": quality_status,
        "run_status": run_status,
        "run_uid": run.get("run_uid"),
        "session_date": session_date or None,
        "data_date": data_date or None,
        "decision_at": run.get("decision_at"),
        "reason": reason,
        "blockers": blockers,
    }


def _parse_timestamp(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return (
            value.astimezone(_SHANGHAI_TZ).replace(tzinfo=None)
            if value.tzinfo is not None
            else value
        )
    raw = str(value).strip()
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(_SHANGHAI_TZ).replace(tzinfo=None)
    return parsed


def _clear_table_columns_cache() -> None:
    with _TABLE_COLUMNS_CACHE_LOCK:
        _TABLE_COLUMNS_CACHE.clear()


def _table_columns(engine: Engine, table_name: str) -> set[str]:
    key = (id(engine), table_name)
    now = monotonic()
    with _TABLE_COLUMNS_CACHE_LOCK:
        cached = _TABLE_COLUMNS_CACHE.get(key)
        if cached is not None:
            cached_at, engine_ref, columns = cached
            if (
                now - cached_at < _TABLE_COLUMNS_CACHE_TTL_SECONDS
                and engine_ref() is engine
            ):
                _TABLE_COLUMNS_CACHE.move_to_end(key)
                return set(columns)
            _TABLE_COLUMNS_CACHE.pop(key, None)
    with engine.connect() as connection:
        rows = connection.execute(
            text(
                """
                SELECT COLUMN_NAME
                FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = :table_name
                """
            ),
            {"table_name": table_name},
        ).fetchall()
    result = frozenset(str(row[0]) for row in rows)
    try:
        engine_ref = weakref.ref(engine)
    except TypeError:
        engine_ref = None
    if engine_ref is not None:
        with _TABLE_COLUMNS_CACHE_LOCK:
            _TABLE_COLUMNS_CACHE[key] = (monotonic(), engine_ref, result)
            _TABLE_COLUMNS_CACHE.move_to_end(key)
            while len(_TABLE_COLUMNS_CACHE) > _TABLE_COLUMNS_CACHE_MAX_ENTRIES:
                _TABLE_COLUMNS_CACHE.popitem(last=False)
    return set(result)


def _acquisition_columns(columns: set[str]) -> list[str]:
    return [
        column
        for column in ("updated_at", "created_at", "etl_sync_at", "received_at")
        if column in columns
    ]


def _effective_acquisition_timestamp(
    row: dict[str, Any],
    acquisition_columns: list[str],
) -> datetime | None:
    timestamps = [
        parsed
        for column in acquisition_columns
        if (parsed := _parse_timestamp(row.get(column))) is not None
    ]
    return max(timestamps) if timestamps else None


def _acquisition_clause(columns: set[str]) -> tuple[str, str]:
    timestamps = _acquisition_columns(columns)
    if not timestamps:
        return "", ""
    coalesced = ", ".join(
        f"COALESCE(`{column}`, '1000-01-01 00:00:00')" for column in timestamps
    )
    any_timestamp = " OR ".join(f"`{column}` IS NOT NULL" for column in timestamps)
    effective = f"GREATEST({coalesced})" if len(timestamps) > 1 else coalesced
    return f"({any_timestamp}) AND {effective} <= :knowledge_cutoff", effective


def _latest_pit_row(
    engine: Engine,
    *,
    table_name: str,
    date_column: str,
    stock_code: str,
    trade_date: str,
    cutoff: datetime,
    fields: tuple[str, ...],
    connection: Connection | None = None,
) -> tuple[dict[str, Any], str]:
    try:
        columns = _table_columns(engine, table_name)
        if not {"stock_code", date_column}.issubset(columns):
            return {}, f"{table_name} is missing required fields"
        cutoff_clause, acquisition_order = _acquisition_clause(columns)
        if not cutoff_clause:
            return {}, f"{table_name} has no acquisition timestamp"
        acquisition_cols = _acquisition_columns(columns)
        selected = [
            column
            for column in dict.fromkeys(("stock_code", date_column, *fields))
            if column in columns
        ]
        query_columns = list(dict.fromkeys((*selected, *acquisition_cols)))
        select_sql = ", ".join(f"`{column}`" for column in query_columns)
        params = {
            "stock_code": stock_code,
            "trade_date": trade_date,
            "knowledge_cutoff": cutoff,
        }
        # Order solely by date_column DESC first so MySQL uses a backward index
        # scan on UNIQUE(stock_code, date_column) instead of filesorting history.
        with (
            nullcontext(connection)
            if connection is not None
            else engine.connect()
        ) as active_conn:
            candidates = active_conn.execute(
                text(
                    f"""
                    SELECT {select_sql}
                    FROM `{table_name}`
                    WHERE stock_code = :stock_code
                      AND `{date_column}` <= :trade_date
                      AND {cutoff_clause}
                    ORDER BY `{date_column}` DESC
                    LIMIT 5
                    """
                ),
                params,
            ).mappings().all()
            if not candidates:
                row = None
            else:
                max_date = str(candidates[0].get(date_column) or "")[:10]
                if (
                    len(candidates) == 5
                    and str(candidates[-1].get(date_column) or "")[:10] == max_date
                ):
                    exact = active_conn.execute(
                        text(
                            f"""
                            SELECT {', '.join(f'`{column}`' for column in selected)}
                            FROM `{table_name}`
                            WHERE stock_code = :stock_code
                              AND `{date_column}` <= :trade_date
                              AND {cutoff_clause}
                            ORDER BY `{date_column}` DESC, {acquisition_order} DESC
                            LIMIT 1
                            """
                        ),
                        params,
                    ).mappings().first()
                    row = dict(exact) if exact is not None else None
                else:
                    tied = [
                        dict(item)
                        for item in candidates
                        if str(item.get(date_column) or "")[:10] == max_date
                    ]
                    best = max(
                        tied,
                        key=lambda item: (
                            _effective_acquisition_timestamp(item, acquisition_cols)
                            or datetime.min
                        ),
                    )
                    row = {column: best.get(column) for column in selected}
    except Exception as error:
        return {}, str(error)
    if row is None:
        return {}, f"no cutoff-eligible {table_name} row"
    return row, ""


def _same_session_quote(
    engine: Engine,
    *,
    stock_code: str,
    trade_date: str,
    cutoff: datetime,
    allow_late_arrival: bool = False,
) -> tuple[dict[str, Any], str]:
    """Read a validated quote observed and acquired before the PIT cutoff."""

    try:
        columns = _table_columns(engine, "sm_stock_current")
        if not {"stock_code", "price"}.issubset(columns):
            return {}, "sm_stock_current is missing required fields"
        observed_columns = [
            column
            for column in ("source_time", "snapshot_at")
            if column in columns
        ]
        if not observed_columns:
            return {}, "sm_stock_current has no observation timestamp"
        observed_at = "COALESCE(" + ", ".join(
            f"`{column}`" for column in observed_columns
        ) + ")"
        cutoff_clause, acquisition_order = _acquisition_clause(columns)
        if not cutoff_clause:
            return {}, "sm_stock_current has no acquisition timestamp"
        selected = [
            column
            for column in (
                "stock_code",
                "price",
                "snapshot_at",
                "source_time",
                "data_source",
                "quality_status",
                "permission_status",
            )
            if column in columns
        ]
        filters = [
            "stock_code = :stock_code",
            "price > 0",
            f"DATE({observed_at}) = :trade_date",
            f"{observed_at} <= :knowledge_cutoff",
        ]
        if not allow_late_arrival:
            filters.append(cutoff_clause)
        if "quality_status" in columns:
            filters.append(
                "UPPER(COALESCE(quality_status, 'VALIDATED')) "
                "NOT IN ('INVALID', 'BLOCKED', 'REJECTED')"
            )
        if "permission_status" in columns:
            filters.append(
                "UPPER(COALESCE(permission_status, 'SUPPORTED')) "
                "NOT IN ('UNSUPPORTED', 'BLOCKED', 'REJECTED')"
            )
        with engine.connect() as connection:
            row = connection.execute(
                text(
                    f"""
                    SELECT {', '.join(f'`{column}`' for column in selected)},
                           {observed_at} AS observed_at
                    FROM sm_stock_current
                    WHERE {' AND '.join(filters)}
                    ORDER BY {observed_at} DESC, {acquisition_order} DESC
                    LIMIT 1
                    """
                ),
                {
                    "stock_code": stock_code,
                    "trade_date": trade_date,
                    "knowledge_cutoff": cutoff,
                },
            ).mappings().first()
    except Exception as error:
        return {}, str(error)
    if row is None:
        return {}, "no cutoff-eligible same-session quote"
    return dict(row), ""


_DEFAULT_SAME_SESSION_QUOTE = _same_session_quote


def prefetch_same_session_quotes(
    engine: Engine,
    *,
    stock_codes: Iterable[str],
    trade_date: str,
    knowledge_cutoff: str | datetime,
) -> dict[str, tuple[dict[str, Any], dict[str, Any], str]]:
    """Read both cutoff-eligible and late-arriving quotes in one indexed query."""
    codes = sorted({
        str(code or "").strip().zfill(6)
        for code in stock_codes
        if _STOCK_CODE_RE.fullmatch(str(code or "").strip().zfill(6))
    })
    if not codes:
        return {}
    cutoff = _cutoff_datetime(knowledge_cutoff)
    try:
        columns = _table_columns(engine, "sm_stock_current")
        if not {"stock_code", "price"}.issubset(columns):
            msg = "sm_stock_current is missing required fields"
            return {code: ({}, {}, msg) for code in codes}
        observed_columns = [
            column
            for column in ("source_time", "snapshot_at")
            if column in columns
        ]
        if not observed_columns:
            msg = "sm_stock_current has no observation timestamp"
            return {code: ({}, {}, msg) for code in codes}
        acquisition_cols = _acquisition_columns(columns)
        if not acquisition_cols:
            msg = "sm_stock_current has no acquisition timestamp"
            return {code: ({}, {}, msg) for code in codes}
        selected = [
            column
            for column in (
                "stock_code",
                "price",
                "snapshot_at",
                "source_time",
                "data_source",
                "quality_status",
                "permission_status",
            )
            if column in columns
        ]
        query_columns = list(dict.fromkeys((*selected, *acquisition_cols)))
        statement = text(
            f"""
            SELECT {', '.join(f'`{column}`' for column in query_columns)}
            FROM sm_stock_current
            WHERE stock_code IN :codes
              AND price > 0
            """
        ).bindparams(bindparam("codes", expanding=True))
        with engine.connect() as connection:
            raw_rows = connection.execute(
                statement,
                {"codes": codes},
            ).mappings().all()
    except Exception as error:
        msg = str(error)
        return {code: ({}, {}, msg) for code in codes}

    eligible_by_code: dict[str, list[tuple[tuple[datetime, datetime], dict[str, Any]]]] = {}
    late_by_code: dict[str, list[tuple[tuple[datetime, datetime], dict[str, Any]]]] = {}
    for raw in raw_rows:
        row = dict(raw)
        code = str(row.get("stock_code") or "").strip().zfill(6)
        if not code:
            continue
        if "quality_status" in columns and str(
            row.get("quality_status") or "VALIDATED"
        ).upper() in {"INVALID", "BLOCKED", "REJECTED"}:
            continue
        if "permission_status" in columns and str(
            row.get("permission_status") or "SUPPORTED"
        ).upper() in {"UNSUPPORTED", "BLOCKED", "REJECTED"}:
            continue
        observed_raw = None
        for col in observed_columns:
            if row.get(col) is not None:
                observed_raw = row.get(col)
                break
        observed_dt = _parse_timestamp(observed_raw)
        if observed_dt is None:
            continue
        if observed_dt.date().isoformat() != trade_date or observed_dt > cutoff:
            continue
        acq_dt = _effective_acquisition_timestamp(row, acquisition_cols)
        projected = {column: row.get(column) for column in selected}
        projected["observed_at"] = observed_raw
        sort_key = (observed_dt, acq_dt or datetime.min)
        late_by_code.setdefault(code, []).append((sort_key, projected))
        if acq_dt is not None and acq_dt <= cutoff:
            eligible_by_code.setdefault(code, []).append((sort_key, projected))

    result: dict[str, tuple[dict[str, Any], dict[str, Any], str]] = {}
    for code in codes:
        eligible = eligible_by_code.get(code)
        if eligible:
            best_quote = max(eligible, key=lambda item: item[0])[1]
            result[code] = (best_quote, {}, "")
        else:
            late_rows = late_by_code.get(code)
            best_late = max(late_rows, key=lambda item: item[0])[1] if late_rows else {}
            result[code] = ({}, best_late, "no cutoff-eligible same-session quote")
    return result


def _daily_price_context(
    engine: Engine,
    *,
    stock_code: str,
    trade_date: str,
    cutoff: datetime,
    current_price: float | None,
    quote_engine: Engine | None = None,
    prefetched_quote_pair: tuple[dict[str, Any], dict[str, Any], str] | None = None,
) -> tuple[dict[str, Any], str]:
    quote_reader = quote_engine or engine
    if prefetched_quote_pair is not None:
        quote, late_quote, quote_error = prefetched_quote_pair
    elif _same_session_quote is _DEFAULT_SAME_SESSION_QUOTE:
        quote, late_quote, quote_error = prefetch_same_session_quotes(
            quote_reader,
            stock_codes=[stock_code],
            trade_date=trade_date,
            knowledge_cutoff=cutoff,
        ).get(stock_code, ({}, {}, "no cutoff-eligible same-session quote"))
    else:
        quote, quote_error = _same_session_quote(
            quote_reader,
            stock_code=stock_code,
            trade_date=trade_date,
            cutoff=cutoff,
        )
        late_quote = {}
        if not quote:
            late_quote, _ = _same_session_quote(
                quote_reader,
                stock_code=stock_code,
                trade_date=trade_date,
                cutoff=cutoff,
                allow_late_arrival=True,
            )
    rows = []
    daily_table = ""
    table_errors = []
    required = {"stock_code", "trade_date", "close"}
    target_day = date.fromisoformat(trade_date)
    recent_start = (target_day - timedelta(days=_RECENT_DAILY_LOOKBACK_DAYS)).isoformat()
    recent_trade_time_start = datetime.combine(
        target_day - timedelta(days=_RECENT_DAILY_LOOKBACK_DAYS + 1),
        datetime.min.time(),
    )
    recent_trade_time_end = datetime.combine(
        target_day + timedelta(days=2),
        datetime.min.time(),
    )
    for table_name in ("qmt_local_stock_kline", "sm_stock_kline", "sm_etf_kline"):
        try:
            columns = _table_columns(engine, table_name)
            code_col = "etf_code" if table_name == "sm_etf_kline" else "stock_code"
            if code_col not in columns or not {"trade_date", "close"}.issubset(columns):
                continue
            cutoff_clause, acquisition_order = _acquisition_clause(columns)
            if not cutoff_clause:
                table_errors.append(f"{table_name} has no acquisition timestamp")
                continue
            filters = [
                f"{code_col} = :stock_code",
                "trade_date <= :trade_date",
                cutoff_clause,
            ]
            if "period" in columns:
                filters.append("period = '1d'")
            if "k_type" in columns:
                filters.append("k_type = 1")
            if "adjust_type" in columns:
                filters.append("adjust_type = 0")
            if "quality_status" in columns:
                filters.append(
                    "UPPER(COALESCE(quality_status, 'VALIDATED')) "
                    "NOT IN ('INVALID', 'BLOCKED', 'REJECTED')"
                )
            if "permission_status" in columns:
                filters.append(
                    "UPPER(COALESCE(permission_status, 'SUPPORTED')) "
                    "NOT IN ('UNSUPPORTED', 'BLOCKED', 'REJECTED')"
                )
            base_params = {
                "stock_code": stock_code,
                "trade_date": trade_date,
                "knowledge_cutoff": cutoff,
            }
            recent_filters = [*filters, "trade_date >= :recent_start"]
            recent_params: dict[str, Any] = {
                **base_params,
                "recent_start": recent_start,
            }
            if table_name == "qmt_local_stock_kline" and "trade_time" in columns:
                # Hit idx_qmt_local_kline_code_time(stock_code, trade_time)
                # instead of reading years of history per holding.
                recent_filters.append("trade_time >= :recent_trade_time_start")
                recent_filters.append("trade_time < :recent_trade_time_end")
                recent_params["recent_trade_time_start"] = recent_trade_time_start
                recent_params["recent_trade_time_end"] = recent_trade_time_end
            with engine.connect() as connection:
                candidate_rows = connection.execute(
                    text(
                        f"""
                        SELECT trade_date, close
                        FROM `{table_name}`
                        WHERE {' AND '.join(recent_filters)}
                        ORDER BY trade_date DESC, {acquisition_order} DESC
                        LIMIT 40
                        """
                    ),
                    recent_params,
                ).mappings().all()
                distinct_recent = {
                    str(row.get("trade_date") or "")[:10]
                    for row in candidate_rows
                    if _number(row.get("close")) is not None
                    and str(row.get("trade_date") or "")[:10]
                }
                if len(distinct_recent) < 20:
                    candidate_rows = connection.execute(
                        text(
                            f"""
                            SELECT trade_date, close
                            FROM `{table_name}`
                            WHERE {' AND '.join(filters)}
                            ORDER BY trade_date DESC, {acquisition_order} DESC
                            LIMIT 40
                            """
                        ),
                        base_params,
                    ).mappings().all()
            if candidate_rows:
                rows = candidate_rows
                daily_table = table_name
                break
        except Exception as error:
            table_errors.append(f"{table_name}: {error}")

    if not rows and table_errors:
        return {}, "; ".join(table_errors)

    closes_by_date: dict[str, float] = {}
    for row in rows:
        key = str(row.get("trade_date") or "")[:10]
        close = _number(row.get("close"))
        if key and close is not None and key not in closes_by_date:
            closes_by_date[key] = close
    ordered_dates = sorted(closes_by_date)
    ordered = [closes_by_date[key] for key in ordered_dates]
    daily_price = ordered[-1] if ordered else None
    daily_trade_date = ordered_dates[-1] if ordered_dates else None
    provided_price = _number(current_price)
    persisted_quote_price = _number(quote.get("price"))
    late_quote_price = _number(late_quote.get("price"))
    same_session_price = provided_price or persisted_quote_price
    ma_series = list(ordered)
    if (
        same_session_price is not None
        and daily_trade_date != trade_date
        and (cutoff.hour, cutoff.minute) >= (15, 0)
    ):
        ma_series.append(same_session_price)
    ma20 = (
        sum(ma_series[-20:]) / 20.0
        if len(ma_series) >= 20
        else None
    )
    latest = same_session_price or daily_price
    price_source = (
        "portfolio_live_snapshot"
        if provided_price is not None
        else "validated_same_session_quote"
        if persisted_quote_price is not None
        else "qmt_canonical_daily"
        if daily_table == "qmt_local_stock_kline"
        else "daily_close"
    )
    price_trade_date = (
        trade_date if same_session_price is not None else daily_trade_date
    )
    mark_price = same_session_price or late_quote_price or latest
    mark_source = (
        price_source
        if same_session_price is not None
        else "late_arriving_same_session_quote"
        if late_quote_price is not None
        else price_source
    )
    return {
        "latest_price": round(latest, 6) if latest is not None else None,
        "price_source": price_source,
        "price_trade_date": price_trade_date,
        "same_session": bool(price_trade_date == trade_date),
        "quote_observed_at": quote.get("observed_at"),
        "quote_data_source": quote.get("data_source"),
        "quote_quality_status": quote.get("quality_status"),
        "mark_price": round(mark_price, 6) if mark_price is not None else None,
        "mark_price_trade_date": trade_date
        if same_session_price is not None or late_quote_price is not None
        else price_trade_date,
        "mark_price_source": mark_source,
        "late_arriving_quote": bool(
            late_quote_price is not None and same_session_price is None
        ),
        "late_quote_observed_at": late_quote.get("observed_at"),
        "late_quote_data_source": late_quote.get("data_source"),
        "ma20": round(ma20, 6) if ma20 is not None else None,
        "daily_session_count": len(ordered),
        "latest_daily_trade_date": daily_trade_date,
        "daily_table": daily_table or None,
    }, quote_error if price_trade_date != trade_date else ""


def load_watchlist_holding_event_batch(
    engine: Engine,
    *,
    stock_codes: Iterable[str],
    trade_date: str,
    knowledge_cutoff: str | datetime,
) -> tuple[Any | None, Exception | None]:
    """Load PIT event facts for all evaluated holdings in a single DB batch."""
    codes = sorted({
        str(code or "").strip().zfill(6)
        for code in stock_codes
        if _STOCK_CODE_RE.fullmatch(str(code or "").strip().zfill(6))
    })
    if not codes:
        return None, None
    cutoff = _cutoff_datetime(knowledge_cutoff)
    start = min(date.fromisoformat(str(trade_date)[:10]), cutoff.date()) - timedelta(days=3)
    try:
        batch = load_event_facts(
            engine,
            codes=codes,
            decision_at=cutoff,
            fact_cutoff_at=cutoff,
            start_date=start,
            end_date=cutoff.date(),
            require_qmt_complete_batch=False,
        )
        return batch, None
    except Exception as exc:
        return None, exc


def _current_event_risk_overlay(
    engine: Engine,
    *,
    stock_code: str,
    trade_date: str,
    cutoff: datetime,
    event_batch: Any | None = None,
    event_batch_error: Exception | None = None,
) -> dict[str, Any]:
    """Read the latest authoritative PIT event facts at the decision cutoff."""

    start = min(
        date.fromisoformat(trade_date),
        cutoff.date(),
    ) - timedelta(days=3)
    try:
        if event_batch_error is not None:
            raise event_batch_error
        batch = (
            event_batch
            if event_batch is not None
            else load_event_facts(
                engine,
                codes=[stock_code],
                decision_at=cutoff,
                fact_cutoff_at=cutoff,
                start_date=start,
                end_date=cutoff.date(),
                require_qmt_complete_batch=False,
            )
        )
        status = batch.status_for(stock_code)
        facts = list(batch.facts.get(stock_code) or [])
        if status != PIT_AVAILABLE:
            return {
                "status": "DATA_BLOCKED",
                "pit_status": status,
                "reason": batch.reason_for(stock_code)
                or "PIT_EVENT_COVERAGE_UNPROVEN",
                "manifest_hash": batch.manifest_hash,
                "event_count": 0,
                "event_risk_level": "UNKNOWN",
                "triggered_events": [],
            }
        risk = EventRiskEngine().analyze({
            "analysis_date": cutoff.date().isoformat(),
            "news": {"notices": facts, "news": []},
        })
        return {
            "status": "AVAILABLE",
            "pit_status": status,
            "reason": batch.reason_for(stock_code) or "",
            "manifest_hash": batch.manifest_hash,
            "event_count": len(facts),
            "event_revision_ids": [
                str(item.get("event_revision_id") or "") for item in facts
            ],
            "event_risk_score": risk["event_risk_score"],
            "event_risk_level": risk["event_risk_level"],
            "triggered_events": risk["triggered_events"],
        }
    except Exception as exc:
        return {
            "status": "DATA_BLOCKED",
            "pit_status": "DATA_BLOCKED",
            "reason": f"PIT_EVENT_OVERLAY_UNAVAILABLE:{type(exc).__name__}",
            "manifest_hash": "",
            "event_count": 0,
            "event_risk_level": "UNKNOWN",
            "triggered_events": [],
        }


def evaluate_watchlist_holding_exit_at_cutoff(
    engine: Engine,
    stock_code: str,
    trade_date: str,
    knowledge_cutoff: str | datetime,
    *,
    current_price: float | None = None,
    cost_price: float | None = None,
    market_context: dict[str, Any] | None = None,
    price_engine: Engine | None = None,
    quote_engine: Engine | None = None,
    event_batch: Any | None = None,
    event_batch_error: Exception | None = None,
    prefetched_quote_pair: tuple[dict[str, Any], dict[str, Any], str] | None = None,
) -> dict[str, Any]:
    """Evaluate one holding using only records acquired by ``knowledge_cutoff``."""
    code = str(stock_code or "").strip().zfill(6)
    target_date = str(trade_date or "")[:10]
    if not _STOCK_CODE_RE.fullmatch(code):
        raise ValueError("stock_code must be a six-digit A-share code")
    if not _DATE_RE.fullmatch(target_date):
        raise ValueError("trade_date must be YYYY-MM-DD")
    cutoff = _cutoff_datetime(knowledge_cutoff)
    if cutoff.date() < date.fromisoformat(target_date):
        raise ValueError("knowledge_cutoff cannot precede trade_date")

    recommendation, recommendation_error = _latest_pit_row(
        engine,
        table_name="st_recommended_stocks",
        date_column="pick_date",
        stock_code=code,
        trade_date=target_date,
        cutoff=cutoff,
        fields=(
            "event_risk_level",
            "signal_status",
            "signal_reason",
            "main_wave_signal",
            "main_wave_reason",
            "entry_price_low",
            "entry_price_high",
            "stop_loss_price",
            "take_profit_1",
            "take_profit_2",
            "resistance_price",
            "trend_stop_price",
            "trend_reduce_price",
            "sell_rules_json",
            "invalidation_reason",
            "recommend_status",
            "model_version",
        ),
    )
    analysis, analysis_error = _latest_pit_row(
        engine,
        table_name="stock_analysis_result",
        date_column="analysis_date",
        stock_code=code,
        trade_date=target_date,
        cutoff=cutoff,
        fields=(
            "event_risk_level",
            "event_risk_detail",
            "recommend_status",
            "recommend_reason",
            "model_version",
        ),
    )
    price_kwargs: dict[str, Any] = {
        "stock_code": code,
        "trade_date": target_date,
        "cutoff": cutoff,
        "current_price": current_price,
        "quote_engine": quote_engine,
    }
    if prefetched_quote_pair is not None:
        price_kwargs["prefetched_quote_pair"] = prefetched_quote_pair
    price, price_error = _daily_price_context(
        price_engine or engine,
        **price_kwargs,
    )
    overlay_kwargs: dict[str, Any] = {
        "stock_code": code,
        "trade_date": target_date,
        "cutoff": cutoff,
    }
    if event_batch is not None:
        overlay_kwargs["event_batch"] = event_batch
    if event_batch_error is not None:
        overlay_kwargs["event_batch_error"] = event_batch_error
    event_overlay = _current_event_risk_overlay(
        engine,
        **overlay_kwargs,
    )

    signals = {
        str(recommendation.get("signal_status") or "").upper(),
        str(recommendation.get("main_wave_signal") or "").upper(),
    }
    latest_price = _number(price.get("latest_price")) or 0.0
    stop_loss = _number(recommendation.get("stop_loss_price")) or 0.0
    trend_stop = _number(recommendation.get("trend_stop_price")) or 0.0
    trend_reduce = _number(recommendation.get("trend_reduce_price")) or 0.0
    ma20 = _number(price.get("ma20")) or 0.0
    computed_trend_stop = ma20 * 0.97 if ma20 > 0 else 0.0
    cost_guard = (_number(cost_price) or 0.0) * 0.95
    recommendation_date = str(recommendation.get("pick_date") or "")[:10]
    analysis_date = str(analysis.get("analysis_date") or "")[:10]
    daily_context = dict(market_context or {})
    decision_data_date = str(daily_context.get("data_date") or "")[:10]
    recommendation_age_days = None
    if _DATE_RE.fullmatch(recommendation_date):
        recommendation_age_days = (
            date.fromisoformat(target_date)
            - date.fromisoformat(recommendation_date)
        ).days
    recommendation_stale = bool(
        recommendation_date
        and (
            (decision_data_date and recommendation_date < decision_data_date)
            or (
                not decision_data_date
                and recommendation_age_days is not None
                and recommendation_age_days > 3
            )
        )
    )
    analysis_stale = bool(
        analysis_date
        and decision_data_date
        and analysis_date < decision_data_date
    )
    same_session_price = price.get("same_session") is True
    market_action = str(daily_context.get("market_action") or "").upper()
    risks = set()
    if not recommendation_stale:
        risks.add(str(recommendation.get("event_risk_level") or "").upper())
    if not analysis_stale:
        risks.add(str(analysis.get("event_risk_level") or "").upper())
    if event_overlay["status"] == "AVAILABLE":
        risks.add(str(event_overlay.get("event_risk_level") or "").upper())
    # Expired recommendations remain evidence to inspect, but cannot issue
    # a new exit action. Current price protection and market risk still apply.
    if recommendation_stale:
        signals = set()
        stop_loss = trend_stop = trend_reduce = 0.0

    intent = "HOLD"
    reason = "cutoff-visible analysis and price do not require an exit"
    explicit = False
    if "SELL_ALERT" in signals:
        intent, reason, explicit = "SELL", "persisted strategy signal is SELL_ALERT", True
    elif "CRITICAL" in risks:
        intent, reason, explicit = "SELL", "cutoff-visible critical event risk requires exit", True
    elif same_session_price and latest_price > 0 and cost_guard > 0 and latest_price <= cost_guard:
        intent, reason, explicit = "SELL", f"最新价 {latest_price:.4f} 跌破持仓成本保护位 {cost_guard:.4f}", True
    elif same_session_price and latest_price > 0 and stop_loss > 0 and latest_price <= stop_loss:
        intent, reason, explicit = "SELL", f"latest price {latest_price:.4f} breached stop loss {stop_loss:.4f}", True
    elif same_session_price and latest_price > 0 and trend_stop > 0 and latest_price <= trend_stop:
        intent, reason, explicit = "SELL", f"latest price {latest_price:.4f} breached trend stop {trend_stop:.4f}", True
    elif same_session_price and latest_price > 0 and computed_trend_stop > 0 and latest_price <= computed_trend_stop:
        intent, reason, explicit = "SELL", f"latest price {latest_price:.4f} invalidated MA20 trend stop {computed_trend_stop:.4f}", True
    elif market_action == "SELL":
        intent, reason, explicit = "SELL", str(
            daily_context.get("reason") or "daily market risk requires exit"
        ), True
    elif "REDUCE" in signals:
        intent, reason, explicit = "REDUCE", "persisted strategy signal is REDUCE", True
    elif "HIGH" in risks:
        intent, reason, explicit = "REDUCE", "cutoff-visible high event risk requires reduction", True
    elif same_session_price and latest_price > 0 and trend_reduce > 0 and latest_price <= trend_reduce:
        intent, reason, explicit = "REDUCE", f"latest price {latest_price:.4f} breached reduction line {trend_reduce:.4f}", True
    elif market_action == "REDUCE":
        intent, reason, explicit = "REDUCE", str(
            daily_context.get("reason") or "daily market risk requires reduction"
        ), True

    if not explicit:
        if event_overlay["status"] != "AVAILABLE":
            intent, reason = (
                "WAIT_DATA",
                "当前公告风险覆盖未证明到本次截止时间，禁止把缺失监控当作安全",
            )
        elif market_context is not None and market_action != "HOLD":
            intent, reason = "WAIT_DATA", str(
                daily_context.get("reason")
                or "daily market context cannot authorize continued holding"
            )
        elif analysis_stale:
            if same_session_price and latest_price > 0 and cost_guard > 0:
                intent, reason = (
                    "HOLD",
                    "个股分析尚未刷新；当前价格和市场批次已核验，"
                    "旧分析不作为动作依据，继续持有但不加仓",
                )
            else:
                intent, reason = (
                    "WAIT_DATA",
                    "个股分析没有更新到最近完整市场数据日，禁止沿用旧分析继续持有",
                )
        elif not recommendation:
            if analysis and same_session_price and cost_guard > 0:
                intent, reason = (
                    "HOLD",
                    "当前没有同日新建议；价格仍在成本/MA20风险保护线上方，"
                    "继续持有但不加仓",
                )
            else:
                intent, reason = "WAIT_DATA", recommendation_error or "no cutoff-eligible recommendation row"
        elif recommendation_stale:
            if analysis and same_session_price and cost_guard > 0:
                intent, reason = (
                    "HOLD",
                    "旧的持有/观察信号已作废；当前价格仍在成本/MA20风险"
                    "保护线上方，继续持有但不加仓",
                )
            else:
                intent, reason = (
                    "WAIT_DATA",
                    "最近持仓建议已经过期；旧的持有/观察信号不能继续授权风险",
                )
        elif not analysis:
            intent, reason = "WAIT_DATA", analysis_error or "no cutoff-eligible analysis row"
        elif latest_price <= 0:
            intent, reason = "WAIT_DATA", price_error or "no cutoff-eligible holding price"
        elif not same_session_price:
            intent, reason = (
                "WAIT_DATA",
                "缺少所选交易日行情；不能把前一日收盘价冒充当天价格",
            )

    evidence = {
        "analysis": analysis,
        "analysis_error": analysis_error or None,
        "recommendation": recommendation,
        "recommendation_error": recommendation_error or None,
        "price": price,
        "price_error": price_error or None,
        "thresholds": {
            "stop_loss_price": stop_loss or None,
            "trend_stop_price": trend_stop or None,
            "trend_reduce_price": trend_reduce or None,
            "computed_ma20_trend_stop": computed_trend_stop or None,
            "cost_guard_price": cost_guard or None,
        },
        "freshness": {
            "recommendation_date": recommendation_date or None,
            "recommendation_age_days": recommendation_age_days,
            "recommendation_stale": recommendation_stale,
            "analysis_date": analysis_date or None,
            "analysis_stale": analysis_stale,
            "decision_data_date": decision_data_date or None,
            "same_session_price": same_session_price,
        },
        "market_context": daily_context or None,
        "current_event_risk": event_overlay,
    }
    hash_payload = json.dumps(
        {"stock_code": code, "trade_date": target_date, "intent": intent, "evidence": evidence},
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    )
    evidence_hash = hashlib.sha256(hash_payload.encode("utf-8")).hexdigest()
    evaluated_at = cutoff.isoformat()
    return {
        "stock_code": code,
        "trade_date": target_date,
        "knowledge_cutoff": evaluated_at,
        "exit_intent": intent,
        "reason": reason,
        "evidence": evidence,
        "evaluated_at": evaluated_at,
        "valid_until": (cutoff + timedelta(seconds=60)).isoformat(),
        "context_hash": evidence_hash,
        "evidence_hash": evidence_hash,
    }


def build_watchlist_holding_strategy(
    portfolio_row: dict[str, Any],
    exit_decision: dict[str, Any],
) -> dict[str, Any]:
    """Turn an exit decision into one concise, advisory-only action row."""
    evidence = dict(exit_decision.get("evidence") or {})
    recommendation = dict(evidence.get("recommendation") or {})
    thresholds = dict(evidence.get("thresholds") or {})
    freshness = dict(evidence.get("freshness") or {})
    market_context = dict(evidence.get("market_context") or {})
    price_evidence = dict(evidence.get("price") or {})
    intent = str(exit_decision.get("exit_intent") or "WAIT_DATA").upper()
    if intent not in {"SELL", "REDUCE", "HOLD", "WAIT_DATA"}:
        intent = "WAIT_DATA"

    latest_price = _number(
        price_evidence.get("mark_price")
        or price_evidence.get("latest_price")
        or portfolio_row.get("cur_price")
        or portfolio_row.get("price")
    )
    cost_price = _number(portfolio_row.get("cost_price"))
    shares = max(0, int(portfolio_row.get("shares") or 0))
    raw_sellable = portfolio_row.get("sellable_shares")
    sellable_shares = min(shares, max(0, int(shares if raw_sellable is None else raw_sellable)))
    position_date = str(portfolio_row.get("position_date") or "")[:10]
    trade_date = str(exit_decision.get("trade_date") or "")[:10]
    t1_blocked = bool(position_date and trade_date and position_date == trade_date)
    if t1_blocked:
        sellable_shares = 0
    sale_blocked = sellable_shares == 0
    recommendation_stale = freshness.get("recommendation_stale") is True
    entry_range = None if recommendation_stale else _range(
        recommendation.get("entry_price_low"),
        recommendation.get("entry_price_high"),
    )
    take_profit_range = None if recommendation_stale else _range(
        recommendation.get("take_profit_1") or recommendation.get("trend_reduce_price"),
        recommendation.get("take_profit_2")
        or recommendation.get("resistance_price")
        or recommendation.get("take_profit_1")
        or recommendation.get("trend_reduce_price"),
    )
    protective_values = [
        None if recommendation_stale else _number(thresholds.get("stop_loss_price")),
        None if recommendation_stale else _number(thresholds.get("trend_stop_price")),
        _number(thresholds.get("computed_ma20_trend_stop")),
    ]
    protective_values = [value for value in protective_values if value is not None]
    if cost_price is not None:
        protective_values.append(round(cost_price * 0.95, 4))
    emergency_exit_price = round(max(protective_values), 4) if protective_values else None
    signal_status = str(recommendation.get("signal_status") or "").upper()
    main_wave_signal = str(recommendation.get("main_wave_signal") or "").upper()
    decision_reason = _first_text(
        exit_decision.get("reason"),
        recommendation.get("signal_reason"),
        recommendation.get("main_wave_reason"),
    )

    if intent == "SELL" and t1_blocked:
        action, priority, urgency = "明日优先卖出（T+1）", 0, "NEXT_SESSION"
        sell_plan = {"mode": "EXIT_PENDING_T1", "range": None, "label": "今日买入不可卖；下一交易日开盘优先退出"}
        next_plan = "下一交易日开盘优先退出，不再等待反弹。"
    elif intent in {"SELL", "REDUCE"} and sale_blocked and not t1_blocked:
        action, priority, urgency = "待可卖后退出" if intent == "SELL" else "待可卖后减仓", 0 if intent == "SELL" else 1, "SELLABILITY_BLOCKED"
        sell_plan = {"mode": "EXIT_PENDING_SELLABLE" if intent == "SELL" else "REDUCE_PENDING_SELLABLE", "range": None, "label": "当前可卖数量为 0；核对持仓冻结或可卖状态后再执行"}
        next_plan = "可卖数量恢复后优先处理风险退出计划；当前不能立即卖出。"
    elif intent == "SELL":
        action, priority, urgency = "立即卖出", 0, "IMMEDIATE"
        sell_plan = {"mode": "IMMEDIATE", "range": _range(latest_price, latest_price), "label": "按当前可成交价尽快退出，不等待目标区间"}
        next_plan = "若今天未完成卖出，下一交易日优先退出，不再等待反弹。"
    elif intent == "REDUCE" and t1_blocked:
        action, priority, urgency = "明日优先减仓（T+1）", 1, "NEXT_SESSION"
        sell_plan = {"mode": "REDUCE_PENDING_T1", "range": None, "label": "今日买入不可卖；下一交易日开盘优先减仓"}
        next_plan = "下一交易日开盘优先降低仓位；若风险升级则直接退出。"
    elif intent == "REDUCE":
        action, priority, urgency = "分批减仓", 1, "HIGH"
        sell_plan = {"mode": "REDUCE_NOW", "range": _range(latest_price, latest_price) or take_profit_range, "label": "先降低仓位；若盘中触发退出线，剩余仓位直接退出"}
        next_plan = "若今天未完成减仓，下一交易日开盘优先处理剩余计划。"
    elif intent == "HOLD":
        action, priority, urgency = "继续持有", 2, "NORMAL"
        sell_plan = {"mode": "PLANNED_RANGE" if take_profit_range else "RECALCULATE_AFTER_CLOSE", "range": take_profit_range, "label": "到达计划区间后分批止盈" if take_profit_range else "收盘后重新计算卖出范围"}
        next_plan = (
            "下一交易日继续持有，不加仓；跌破 "
            f"{emergency_exit_price:.4f} 直接退出，收盘后重算。"
            if emergency_exit_price is not None
            else "下一交易日继续持有但不加仓；保护位缺失时先恢复数据。"
        )
    else:
        action, priority, urgency = "冻结加仓，等待数据", 3, "DATA_BLOCKED"
        sell_plan = {"mode": "RISK_ONLY", "range": None, "label": "证据不完整时不生成正常卖出区间；已知硬止损仍优先"}
        next_plan = "数据恢复前禁止加仓；仅执行已经明确的风险退出条件。"

    t0_alert = dict(portfolio_row.get("t0_pullback_alert") or {})
    if t0_alert.get("triggered") and intent == "HOLD":
        if t0_alert.get("severity") == "HIGH" and not sale_blocked:
            action = str(t0_alert.get("advice") or "先卖做T")
            priority, urgency = 1, "HIGH"
            sell_plan = {
                "mode": "T0_PULLBACK_SELL",
                "range": _range(latest_price, latest_price) or sell_plan.get("range"),
                "label": str(t0_alert.get("buyback_note") or "高开低走/冲高回落触发先卖做T预警"),
            }
            decision_reason = str(t0_alert.get("reason") or decision_reason)
        elif t0_alert.get("severity") == "WATCH" and not sale_blocked:
            action = str(t0_alert.get("advice") or "准备先卖做T")
            priority, urgency = min(priority, 1), "WATCH"
            sell_plan = {
                "mode": "T0_PULLBACK_WATCH",
                "range": _range(latest_price, latest_price) or sell_plan.get("range"),
                "label": str(t0_alert.get("buyback_note") or sell_plan.get("label") or ""),
            }
            decision_reason = str(t0_alert.get("reason") or decision_reason)
        elif t1_blocked:
            next_plan = f"今日已触发冲高回落做T预警（T+1受限不可当日卖出）。{next_plan}"
    elif t0_alert.get("triggered") and intent in {"SELL", "REDUCE"} and t0_alert.get("reason"):
        decision_reason = f"{decision_reason}；另：{t0_alert['reason']}" if decision_reason else str(t0_alert["reason"])

    pnl = pnl_pct = None
    if latest_price is not None and cost_price is not None and shares > 0:
        pnl = round((latest_price - cost_price) * shares, 2)
        pnl_pct = round((latest_price / cost_price - 1.0) * 100.0, 2)
    direct_exit = intent == "SELL" and not sale_blocked
    return {
        "stock_code": str(portfolio_row.get("stock_code") or "").zfill(6),
        "short_name": _first_text(portfolio_row.get("display_name"), portfolio_row.get("short_name"), portfolio_row.get("current_name")),
        "source": "WATCHLIST_HOLDING",
        "position_source": str(portfolio_row.get("position_source") or "manual"),
        "position_date": position_date or None,
        "cost_price": round(cost_price, 4) if cost_price is not None else None,
        "latest_price": round(latest_price, 4) if latest_price is not None else None,
        "decision_price": price_evidence.get("latest_price"),
        "price_source": price_evidence.get("mark_price_source")
        or price_evidence.get("price_source"),
        "price_trade_date": price_evidence.get("mark_price_trade_date")
        or price_evidence.get("price_trade_date"),
        "same_session_price": price_evidence.get("same_session") is True,
        "late_arriving_quote": price_evidence.get("late_arriving_quote") is True,
        "quote_observed_at": price_evidence.get("quote_observed_at")
        or price_evidence.get("late_quote_observed_at"),
        "shares": shares,
        "sellable_shares": sellable_shares,
        "t1_blocked": t1_blocked,
        "pnl": pnl,
        "pnl_pct": pnl_pct,
        "exit_intent": intent,
        "action": action,
        "action_priority": priority,
        "urgency": urgency,
        "direct_exit": direct_exit,
        "reason": decision_reason or "当前没有足够证据形成持仓动作",
        "signal_status": signal_status or None,
        "main_wave_signal": main_wave_signal or None,
        "buy_plan": {"allowed": False, "range": entry_range, "label": "持仓页默认不加仓；买入范围仅供策略池复核"},
        "sell_plan": sell_plan,
        "emergency_exit": {
            "price": emergency_exit_price,
            "direct": direct_exit,
            "label": "今日买入受 T+1 限制；下一交易日优先退出" if t1_blocked and intent == "SELL" else "当前可卖数量为 0，待可卖后处理退出计划" if sale_blocked and intent in {"SELL", "REDUCE"} else "当前风险判断要求退出，按可卖数量处理" if direct_exit else "跌破保护位后复核可卖数量并退出" if emergency_exit_price is not None else "尚无可信保护位，禁止加仓并等待数据",
        },
        "next_session_plan": next_plan,
        "trade_date": trade_date,
        "knowledge_cutoff": exit_decision.get("knowledge_cutoff"),
        "evaluated_at": exit_decision.get("evaluated_at"),
        "valid_until": exit_decision.get("valid_until"),
        "context_hash": exit_decision.get("context_hash"),
        "market_state": market_context.get("dominant_state"),
        "market_risk_asset_cap": market_context.get("risk_asset_cap"),
        "market_context_status": market_context.get("status"),
        "market_context_reason": market_context.get("reason"),
        "market_decision_run_uid": market_context.get("run_uid"),
        "market_data_date": market_context.get("data_date"),
        "t0_pullback_alert": t0_alert if t0_alert else None,
        "execution_authority": "ADVISORY_ONLY",
    }


def summarize_watchlist_holding_strategies(rows: list[dict[str, Any]]) -> dict[str, Any]:
    counts = {"SELL": 0, "REDUCE": 0, "HOLD": 0, "WAIT_DATA": 0}
    for row in rows:
        intent = str(row.get("exit_intent") or "WAIT_DATA").upper()
        counts[intent if intent in counts else "WAIT_DATA"] += 1
    return {
        "holding_count": len(rows),
        "sell_count": counts["SELL"],
        "reduce_count": counts["REDUCE"],
        "hold_count": counts["HOLD"],
        "wait_data_count": counts["WAIT_DATA"],
        "urgent_count": counts["SELL"] + counts["REDUCE"],
    }
