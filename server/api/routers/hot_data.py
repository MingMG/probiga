# -*- coding: utf-8 -*-
"""热门数据查询 API + 首页看板"""
import html as _html
import json
import logging
import math
import os
import re
import time as _time
import uuid as _uuid
from collections import OrderedDict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from socket import gethostname
from statistics import median
from typing import Any

import pandas as pd
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, Response, StreamingResponse
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from server.api.routers._engine import get_engine
from server.api.scheduler_runtime import (
    launch_scheduler_task,
    request_stop_owned_scheduler_task,
)
from server.common.current_data import get_current_engine, should_use_current_engine
from server.common.kline_data import get_kline_engine, should_use_kline_engine
from server.common.minute_data import (
    get_batch_stock_minute_prices,
    get_minute_engine,
    get_stock_minute_prices,
    minute_source_info,
    should_use_capital_flow_engine,
)
from server.common.adata_release import ensure_adata_import_path
from server.common.analysis_pool_receipt import read_persisted_pool_manifest
from server.common.formal_analysis_store import FormalAnalysisStoreError
from server.common.qmt_datadir_daily_coverage import read_verified_daily_display_bars
from server.common.batch_db import quote_identifier, write_frame
from server.common.config import get_api_cache_config, get_settings
from server.common.recommended_run_history_schema import (
    validate_recommended_run_history_schema,
)
from server.common.canonical_decision_bridge import (
    canonical_governance_decision,
)
from server.common.portfolio_schema import validate_portfolio_runtime_schema
from server.common.manual_scheduler_launch import (
    launch_registered_scheduler_task as launch_registered_manual_task,
)
from server.common.sql_reader import bind_sql_connection, read_sql_rows
from server.common.tech_risk import (
    build_tech_risk_signal,
    fetch_tech_risk_signal,
    holding_matches_signal,
    is_tech_exposed,
)
from server.engine.data_loader import StockDataLoader
from server.engine.production_selector import board_limit_trigger_pct
from server.engine.market_trend import DEFAULT_INDEX_NAMES, build_market_trend

logger = logging.getLogger(__name__)
from server.engine.stock_analysis_engine import StockAnalysisEngine
from server.api.routers.portfolio_math import (
    portfolio_calc_next_position,
    portfolio_cost_profit,
    portfolio_recalc_cost_from_history,
    portfolio_should_preserve_existing_position,
    portfolio_trade_fee,
)
from server.api.routers.holding_strategy import (
    build_daily_market_holding_context,
    build_watchlist_holding_strategy,
    evaluate_watchlist_holding_exit_at_cutoff,
    load_watchlist_holding_event_batch,
    prefetch_same_session_quotes,
    summarize_watchlist_holding_strategies,
)

# Chart generation
import sys
from pathlib import Path as _Path
_ROOT = _Path(__file__).resolve().parents[3]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
try:
    from biz.review.charts import (
        chart_market_heat, chart_sector_bars, chart_index_position, chart_volume_tags,
    )
    _CHARTS_AVAILABLE = True
except Exception as exc:
    logger.debug("review chart helpers are unavailable: %s", exc)
    _CHARTS_AVAILABLE = False

router = APIRouter()

PORTFOLIO_LIVE_FRESH_SECONDS = 90
PORTFOLIO_LIVE_STALE_SECONDS = 300
PORTFOLIO_FLOW_FRESH_SECONDS = 180
PORTFOLIO_FLOW_QUOTE_MAX_SKEW_SECONDS = 120
PORTFOLIO_FLOW_ANOMALY_MIN_SAMPLES = 5
PORTFOLIO_FLOW_ANOMALY_Z_THRESHOLD = 2.0
PORTFOLIO_FLOW_5M_BASELINE_MIN_MINUTES = 4.0
PORTFOLIO_FLOW_5M_BASELINE_MAX_MINUTES = 7.0
NEWS_REQUEST_TIMEOUT_SECONDS = 10.0
PORTFOLIO_SNAPSHOT_LOCK_WAIT_SECONDS = 0.5
PORTFOLIO_SNAPSHOT_ERROR_TTL_SECONDS = 3
PORTFOLIO_FORCE_REQUEST_TTL_SECONDS = 120

LIVE_FUSED_SOURCE_LABEL = "东财人气榜 / 同花顺热股（双源校验）"
SINA_HOT_UNAVAILABLE_REASON = "PROVIDER_SEMANTICS_UNVERIFIED"


# ── 内存 TTL 缓存（避免重复请求外部 API / 历史数据） ──
import threading as _threading

_cache_lock = _threading.Lock()
_cache_store: OrderedDict[str, tuple[float, object]] = OrderedDict()
_recommended_cache_versions: dict[str, str] = {}
_MARKET_SENTIMENT_LOCK_STRIPES = tuple(_threading.Lock() for _ in range(64))
_job_lock = _threading.Lock()
_job_running: dict[str, bool] = {
    "recommended_stocks": False,
    "market_refresh": False,
}
_portfolio_snapshot_build_lock = _threading.Lock()
_portfolio_snapshot_generation = 0
_portfolio_completed_force_requests: OrderedDict[str, tuple[int, float]] = OrderedDict()
_fallback_lock = _threading.Lock()
_fallback_events: OrderedDict[str, dict[str, object]] = OrderedDict()
MAX_FALLBACK_EVENTS = 200
_recommended_history_schema_lock = _threading.Lock()
_recommended_history_schema_ready_engines: set[int] = set()


def _record_fallback(context: str, exc: BaseException | None = None) -> None:
    """Record a non-fatal fallback path without changing API behavior."""
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    key = str(context or "unknown")
    error = f"{type(exc).__name__}: {exc}"[:300] if exc is not None else ""
    with _fallback_lock:
        item = _fallback_events.get(key)
        if item is None:
            item = {"context": key, "count": 0, "first_at": now, "last_at": now, "last_error": ""}
            _fallback_events[key] = item
        item["count"] = int(item.get("count") or 0) + 1
        item["last_at"] = now
        item["last_error"] = error
        _fallback_events.move_to_end(key)
        while len(_fallback_events) > MAX_FALLBACK_EVENTS:
            _fallback_events.popitem(last=False)
    if exc is not None:
        logger.debug("hot_data fallback [%s]: %s", key, exc)


def _cache_now() -> float:
    return _time.monotonic()


def _cache_ttl_seconds(value: int) -> int:
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return 60


def _cache_trim_locked() -> None:
    try:
        max_entries = int(get_api_cache_config()["max_entries"])
    except Exception as exc:
        logger.debug("api cache max_entries config invalid, using default: %s", exc)
        max_entries = 512
    max_entries = max(1, max_entries)
    while len(_cache_store) > max_entries:
        _cache_store.popitem(last=False)


def _cache_get(key: str, ttl_seconds: int = 60):
    """获取缓存，未过期返回值，否则返回 None"""
    now = _cache_now()
    ttl_seconds = _cache_ttl_seconds(ttl_seconds)
    with _cache_lock:
        entry = _cache_store.get(key)
        if not entry:
            return None
        if ttl_seconds <= 0 or (now - entry[0]) >= ttl_seconds:
            _cache_store.pop(key, None)
            return None
        _cache_store.move_to_end(key)
        return entry[1]
    return None


def _cache_set(key: str, value):
    """写入缓存"""
    with _cache_lock:
        _cache_store[key] = (_cache_now(), value)
        _cache_store.move_to_end(key)
        _cache_trim_locked()


def _cache_peek(key: str):
    """Return ``(created_at, value)`` without expiring a stale entry."""
    with _cache_lock:
        entry = _cache_store.get(key)
        if not entry:
            return None
        _cache_store.move_to_end(key)
        return entry


def _portfolio_snapshot_cache_publish(
    value: dict,
    *,
    generation: int,
    force_request_id: str = "",
) -> bool:
    """Publish only if no portfolio mutation invalidated this build."""
    with _cache_lock:
        if generation != _portfolio_snapshot_generation:
            return False
        _cache_store["portfolio_snapshot"] = (_cache_now(), value)
        _cache_store.move_to_end("portfolio_snapshot")
        if force_request_id:
            _portfolio_completed_force_requests[force_request_id] = (
                generation,
                _cache_now(),
            )
            _portfolio_completed_force_requests.move_to_end(force_request_id)
            while len(_portfolio_completed_force_requests) > 128:
                _portfolio_completed_force_requests.popitem(last=False)
        _cache_trim_locked()
        return True


def _portfolio_snapshot_entry_is_fresh(entry, ttl_seconds: int) -> bool:
    if entry is None:
        return False
    effective_ttl = _cache_ttl_seconds(ttl_seconds)
    value = entry[1]
    if isinstance(value, dict) and "error" in value:
        effective_ttl = min(effective_ttl, PORTFOLIO_SNAPSHOT_ERROR_TTL_SECONDS)
    return effective_ttl > 0 and (_cache_now() - entry[0]) < effective_ttl


def _portfolio_completed_force_result(force_request_id: str):
    """Return the result of a recently completed idempotent force request."""
    if not force_request_id:
        return None
    with _cache_lock:
        completed = _portfolio_completed_force_requests.get(force_request_id)
        entry = _cache_store.get("portfolio_snapshot")
        if completed is None or entry is None:
            return None
        generation, completed_at = completed
        age_seconds = _cache_now() - completed_at
        value = entry[1]
        if (
            generation != _portfolio_snapshot_generation
            or age_seconds >= PORTFOLIO_FORCE_REQUEST_TTL_SECONDS
            or not isinstance(value, dict)
            or "error" in value
        ):
            _portfolio_completed_force_requests.pop(force_request_id, None)
            return None
        _portfolio_completed_force_requests.move_to_end(force_request_id)
        _cache_store.move_to_end("portfolio_snapshot")
        return value


def _cache_drop(key: str):
    with _cache_lock:
        _cache_store.pop(key, None)


def _cache_drop_prefix(prefix: str):
    with _cache_lock:
        for key in list(_cache_store.keys()):
            if key.startswith(prefix):
                _cache_store.pop(key, None)


def _cache_key_market_sentiment(date_value: str, days: int, top: int) -> str:
    return f"market_sentiment_{date_value}_{days}_{top}"


def _market_sentiment_cache_ttl() -> int:
    return 120 if _is_monitor_trading_time() else 300


def _market_sentiment_key_lock(key: str):
    return _MARKET_SENTIMENT_LOCK_STRIPES[hash(str(key)) % len(_MARKET_SENTIMENT_LOCK_STRIPES)]


def _json_safe_value(value):
    if value is None or value is pd.NaT:
        return None
    if isinstance(value, Decimal):
        value = float(value)
    if isinstance(value, pd.Timestamp):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_safe_value(val) for key, val in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe_value(item) for item in value]
    if hasattr(value, "item"):
        try:
            value = value.item()
        except Exception as exc:
            _record_fallback('_json_safe_value:193', exc)
    if isinstance(value, float):
        import math
        return value if math.isfinite(value) else None
    return value


def _market_sentiment_result(date_value: str, days: int, top: int) -> dict:
    cache_key = _cache_key_market_sentiment(date_value, days, top)
    ttl = _market_sentiment_cache_ttl()
    cached = _cache_get(cache_key, ttl_seconds=ttl)
    if cached is not None:
        return cached

    with _market_sentiment_key_lock(cache_key):
        cached = _cache_get(cache_key, ttl_seconds=ttl)
        if cached is not None:
            return cached

        from tools.market_sentiment import run_full_analysis

        result = run_full_analysis(lookback_days=days, end_date=date_value, top_n=top, engine=get_engine())
        result = _json_safe_value(result)
        if "error" not in result:
            _cache_set(cache_key, result)
        return result


def _retained_market_trend_history(
    date_value: str,
    current_result: dict,
    *,
    limit: int = 20,
) -> tuple[str, list[dict]]:
    """Read original observations retained with existing daily market states."""

    try:
        rows = _read_sql(
            """
            SELECT trade_date, run_uid, created_at, evidence_json
            FROM st_market_state_daily
            WHERE trade_date <= :as_of
            ORDER BY trade_date DESC, id DESC
            LIMIT 80
            """,
            {"as_of": str(date_value)[:10]},
        )
    except Exception:
        return "unavailable", []
    current_by_code = {
        str(item.get("index_code") or ""): item
        for item in current_result.get("indices") or []
    }
    history: list[dict] = []
    seen_dates: set[str] = set()
    for row in rows:
        trade_date_text = str(row.get("trade_date") or "")[:10]
        if not trade_date_text or trade_date_text in seen_dates:
            continue
        evidence = row.get("evidence_json")
        if isinstance(evidence, str):
            try:
                evidence = json.loads(evidence)
            except (TypeError, ValueError):
                continue
        items = evidence if isinstance(evidence, list) else [evidence]
        observation = next(
            (
                item
                for item in items
                if isinstance(item, dict)
                and item.get("evidence_type") == "market_trend_snapshot"
            ),
            None,
        )
        if not observation:
            continue
        retained = {
            **observation,
            "trade_date": trade_date_text,
            "run_uid": str(row.get("run_uid") or ""),
            "retained_at": str(row.get("created_at") or ""),
        }
        for saved_index in retained.get("indices") or []:
            current_index = current_by_code.get(str(saved_index.get("index_code") or "")) or {}
            saved_close = (
                (((saved_index.get("periods") or {}).get("daily") or {}).get("metrics") or {}).get("close")
            )
            current_close = (
                ((((current_index.get("periods") or {}).get("daily") or {}).get("metrics") or {}).get("close"))
            )
            try:
                saved_index["subsequent_change_pct"] = round(
                    (float(current_close) / float(saved_close) - 1.0) * 100.0,
                    2,
                )
            except (TypeError, ValueError, ZeroDivisionError):
                saved_index["subsequent_change_pct"] = None
        history.append(retained)
        seen_dates.add(trade_date_text)
        if len(history) >= max(1, min(int(limit), 60)):
            break
    return ("available" if history else "not_yet_recorded"), history


def _market_trend_result(date_value: str) -> dict:
    """Project existing daily index closes; never starts a collector."""
    normalized_date = str(date_value or date.today().isoformat())[:10]
    cache_key = f"market_trend_{normalized_date}"
    cached = _cache_get(cache_key, ttl_seconds=_market_sentiment_cache_ttl())
    if cached is not None:
        return cached

    with _market_sentiment_key_lock(cache_key):
        cached = _cache_get(cache_key, ttl_seconds=_market_sentiment_cache_ttl())
        if cached is not None:
            return cached
        return _market_trend_result_uncached(normalized_date, cache_key)


def _market_trend_result_uncached(normalized_date: str, cache_key: str) -> dict:
    placeholders, params = _sql_in_params(list(DEFAULT_INDEX_NAMES), "trend_index")
    params["as_of"] = normalized_date
    rows = _read_sql(
        f"""
        SELECT index_code, trade_date, close
        FROM sm_index_kline
        WHERE k_type = 1
          AND trade_date <= :as_of
          AND trade_date >= DATE_SUB(:as_of, INTERVAL 2600 DAY)
          AND index_code IN ({placeholders})
        ORDER BY index_code, trade_date
        """,
        params,
    )
    latest_date = max(
        (str(row.get("trade_date") or "")[:10] for row in rows),
        default="",
    )
    next_trade_date = None
    if latest_date:
        next_rows = _read_sql(
            """
            SELECT MIN(trade_date) AS next_trade_date
            FROM si_trade_calendar
            WHERE trade_status = 1 AND trade_date > :latest_date
            """,
            {"latest_date": latest_date},
        )
        if next_rows and next_rows[0].get("next_trade_date"):
            next_trade_date = str(next_rows[0]["next_trade_date"])[:10]

    now_dt = datetime.now()
    today_text = now_dt.date().isoformat()
    daily_closed = bool(latest_date and latest_date < today_text)
    daily_close_basis = "latest_index_date_before_today" if daily_closed else ""
    requested_session_closed = True
    if normalized_date == today_text:
        expected_trade_date = _market_clock_trade_date_from_calendar(today_text)
        phase, _phase_label, _is_intraday = _market_phase(
            now_dt,
            expected_trade_date == today_text,
        )
        requested_session_closed = phase == "postmarket"
        if latest_date == today_text:
            daily_closed = requested_session_closed
            daily_close_basis = f"market_clock:{phase}"
    elif latest_date == today_text:
        expected_trade_date = _market_clock_trade_date_from_calendar(today_text)
        phase, _phase_label, _is_intraday = _market_phase(
            now_dt,
            expected_trade_date == today_text,
        )
        daily_closed = phase == "postmarket"
        daily_close_basis = f"market_clock:{phase}"
    elif latest_date and normalized_date < today_text:
        daily_closed = True
        daily_close_basis = "historical_daily_close"

    result = build_market_trend(
        rows,
        requested_date=normalized_date,
        generated_at=datetime.now(),
        daily_closed=daily_closed,
        next_trade_date=next_trade_date,
        requested_session_closed=requested_session_closed,
    )
    result["source"]["calendar_table"] = "si_trade_calendar"
    result["source"]["next_effective_trade_date"] = next_trade_date
    result["source"]["daily_close_confirmed"] = daily_closed
    result["source"]["daily_close_basis"] = daily_close_basis or "latest_daily_bar_unconfirmed"
    history_status, retained_history = _retained_market_trend_history(
        normalized_date,
        result,
    )
    result["retained_history_status"] = history_status
    result["retained_history"] = retained_history
    _cache_set(cache_key, result)
    return result


def _invalidate_recommended_stocks_cache() -> None:
    for prefix in (
        "recommended_stocks_",
        "latest_date_st_recommended_stocks_",
        "latest_date_not_after_st_recommended_stocks_",
    ):
        _cache_drop_prefix(prefix)


def _read_recommended_pool_manifest(
    trade_date: str,
    *,
    connection,
) -> dict[str, object]:
    """Recompute the exact persisted pool with the canonical writer algorithm."""

    if connection is None:
        raise RuntimeError("ticket pool publication snapshot is unavailable")
    return dict(read_persisted_pool_manifest(connection, trade_date))


def _recommended_pool_publication_contract(
    *,
    columns: set[str],
    trade_date: str,
    rows: list[dict],
    expected_run_uid: str = "",
    expected_build_sha: str = "",
    expected_pool_sha256: str = "",
    full_pool_response: bool = True,
    connection=None,
) -> dict[str, object]:
    """Bind one exact-date public ticket pool to its immutable publisher."""

    expected_run_uid = str(expected_run_uid or "").strip().lower()
    expected_build_sha = str(expected_build_sha or "").strip().lower()
    expected_pool_sha256 = str(expected_pool_sha256 or "").strip().lower()
    exact_identity_requested = any(
        (expected_run_uid, expected_build_sha, expected_pool_sha256)
    )
    if exact_identity_requested and not (
        re.fullmatch(r"[0-9a-f]{32}", expected_run_uid)
        and re.fullmatch(r"[0-9a-f]{40}", expected_build_sha)
        and expected_build_sha != "0" * 40
        and re.fullmatch(r"[0-9a-f]{64}", expected_pool_sha256)
        and expected_pool_sha256 != "0" * 64
    ):
        raise RuntimeError("ticket pool expected publication identity is invalid")
    if not {"publisher_run_uid", "publication_status"}.issubset(columns):
        if exact_identity_requested:
            raise RuntimeError("ticket pool publication schema is unavailable")
        return {
            "identity_verified": False,
            "data_status": "DATA_BLOCKED",
            "reason_code": "TICKET_POOL_PUBLICATION_SCHEMA_UNAVAILABLE",
            "run_uid": "",
            "build_sha": "",
            "canonical_pool_sha256": "",
            "publication_status": "UNVERIFIED",
        }

    active_groups = _read_sql(
        "SELECT publisher_run_uid, publication_status, COUNT(*) AS active_count "
        "FROM st_recommended_stocks "
        "WHERE pick_date=:trade_date AND publication_status='ACTIVE' "
        "GROUP BY publisher_run_uid, publication_status "
        "ORDER BY publisher_run_uid LIMIT 2",
        {"trade_date": trade_date},
    )
    if len(active_groups) > 1:
        raise RuntimeError("ticket pool active publication identity is ambiguous")
    active_group = active_groups[0] if active_groups else {}
    active_run_uid = str(
        active_group.get("publisher_run_uid") or ""
    ).strip().lower()
    try:
        active_count = int(active_group.get("active_count") or 0)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("ticket pool active publication count is invalid") from exc
    if active_groups and (
        re.fullmatch(r"[0-9a-f]{32}", active_run_uid) is None
        or str(active_group.get("publication_status") or "").upper()
        != "ACTIVE"
        or active_count <= 0
    ):
        raise RuntimeError("ticket pool active publication identity differs")

    row_run_uids = {
        str(row.get("publisher_run_uid") or "").strip().lower()
        for row in rows
    }
    row_statuses = {
        str(row.get("publication_status") or "").strip().upper()
        for row in rows
    }
    if rows and (
        len(row_run_uids) != 1
        or "" in row_run_uids
        or row_statuses != {"ACTIVE"}
        or active_run_uid not in row_run_uids
    ):
        raise RuntimeError("ticket pool active publication identity is ambiguous")
    row_run_uid = next(iter(row_run_uids), "")
    if expected_run_uid and active_run_uid and active_run_uid != expected_run_uid:
        raise RuntimeError("ticket pool publisher run identity differs")
    publisher_run_uid = expected_run_uid or active_run_uid or row_run_uid

    conditions = ["trade_date=:trade_date", "status='done'"]
    params: dict[str, object] = {"trade_date": trade_date}
    if publisher_run_uid:
        conditions.append("run_uid=:run_uid")
        params["run_uid"] = publisher_run_uid
    if expected_build_sha:
        conditions.append("build_sha=:build_sha")
        params["build_sha"] = expected_build_sha
    if expected_pool_sha256:
        conditions.append("canonical_pool_sha256=:pool_sha256")
        params["pool_sha256"] = expected_pool_sha256
    histories = _read_sql(
        "SELECT run_uid, trade_date, status, total, passed, executable_count, "
        "canonical_pool_sha256, build_sha, published_at "
        "FROM st_recommended_run_history WHERE "
        + " AND ".join(conditions)
        + " ORDER BY published_at DESC, id DESC LIMIT 1",
        params,
    )
    if not histories:
        if exact_identity_requested or rows or active_groups:
            raise RuntimeError("ticket pool immutable publication is unavailable")
        return {
            "identity_verified": False,
            "data_status": "DATA_BLOCKED",
            "reason_code": "TICKET_POOL_NOT_PUBLISHED",
            "run_uid": "",
            "build_sha": "",
            "canonical_pool_sha256": "",
            "publication_status": "UNAVAILABLE",
        }
    history = histories[0]
    run_uid = str(history.get("run_uid") or "").strip().lower()
    build_sha = str(history.get("build_sha") or "").strip().lower()
    pool_sha256 = str(
        history.get("canonical_pool_sha256") or ""
    ).strip().lower()
    try:
        analysis_count = int(history.get("total") or 0)
        recommendation_count = int(history.get("passed") or 0)
        executable_count = int(history.get("executable_count") or 0)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("ticket pool immutable counters are invalid") from exc
    if (
        str(history.get("trade_date") or "")[:10] != trade_date
        or str(history.get("status") or "").strip().lower() != "done"
        or history.get("published_at") is None
        or re.fullmatch(r"[0-9a-f]{32}", run_uid) is None
        or re.fullmatch(r"[0-9a-f]{40}", build_sha) is None
        or build_sha == "0" * 40
        or re.fullmatch(r"[0-9a-f]{64}", pool_sha256) is None
        or pool_sha256 == "0" * 64
        or analysis_count <= 0
        or recommendation_count < 0
        or executable_count < 0
        or executable_count > recommendation_count
        or recommendation_count != active_count
        or (full_pool_response and len(rows) != recommendation_count)
        or (row_run_uid and row_run_uid != run_uid)
        or (active_run_uid and active_run_uid != run_uid)
        or (expected_run_uid and run_uid != expected_run_uid)
        or (expected_build_sha and build_sha != expected_build_sha)
        or (expected_pool_sha256 and pool_sha256 != expected_pool_sha256)
    ):
        raise RuntimeError("ticket pool immutable publication differs")
    return {
        "identity_verified": True,
        "data_status": "READY",
        "reason_code": "TICKET_POOL_VERIFIED",
        "run_uid": run_uid,
        "build_sha": build_sha,
        "canonical_pool_sha256": pool_sha256,
        "publication_status": (
            "VERIFIED_EMPTY" if recommendation_count == 0 else "ACTIVE"
        ),
        "analysis_count": analysis_count,
        "published_total": recommendation_count,
        "executable_count": executable_count,
    }


def _job_begin(name: str) -> bool:
    with _job_lock:
        if _job_running.get(name):
            return False
        _job_running[name] = True
        return True


def _job_end(name: str) -> None:
    with _job_lock:
        _job_running[name] = False


def _job_is_running(name: str) -> bool:
    with _job_lock:
        return bool(_job_running.get(name))


def _normalize_db_value(value):
    if value is None or value is pd.NaT:
        return None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if isinstance(value, float) and pd.isna(value):
        return None
    return value


def _read_sql(sql: str, params: dict = None) -> list[dict]:
    if should_use_current_engine(sql):
        engine = get_current_engine()
    elif should_use_capital_flow_engine(sql):
        engine = get_minute_engine()
    else:
        engine = get_kline_engine() if should_use_kline_engine(sql) else get_engine()
    return read_sql_rows(engine, sql, params, context="hot_data")


def _launch_registered_scheduler_task(
    *,
    task_type: str,
    expected_script_path: str,
    run_date: str = "",
    script_args_override: str | None = None,
    validation_profile: str = "",
    scheduler_history_uid: str = "",
) -> dict:
    """Launch one uniquely registered task without mutating its persisted row."""
    normalized_date = (
        datetime.strptime(str(run_date), "%Y-%m-%d").date().isoformat()
        if run_date
        else ""
    )
    rows = _read_sql(
        "SELECT * FROM st_scheduled_tasks "
        "WHERE task_type = :task_type ORDER BY id LIMIT 2",
        {"task_type": task_type},
    )
    if not rows:
        return {
            "accepted": False,
            "status": "task_registration_missing",
            "task_type": task_type,
            "job_id": "",
            "error": f"生产任务未注册: {task_type}",
        }
    if len(rows) != 1:
        return {
            "accepted": False,
            "status": "task_registration_ambiguous",
            "task_type": task_type,
            "job_id": "",
            "error": f"生产任务注册不唯一: {task_type}",
        }

    task = dict(rows[0])
    if str(task.get("script_path") or "") != expected_script_path:
        return {
            "accepted": False,
            "status": "task_contract_mismatch",
            "task_type": task_type,
            "job_id": "",
            "error": f"生产任务脚本合同不匹配: {task_type}",
        }
    task["date_param"] = normalized_date
    if script_args_override is not None:
        task["script_args"] = script_args_override
    if validation_profile:
        if not (
            task_type == "analysis_premarket_external"
            and validation_profile == "analysis_web_manual_v1"
        ):
            raise ValueError("scheduler validation profile is not allowed")
        task["_validation_profile"] = validation_profile
    if scheduler_history_uid:
        if not (
            task_type == "analysis_premarket_external"
            and validation_profile == "analysis_web_manual_v1"
            and re.fullmatch(r"[0-9a-f]{32}", scheduler_history_uid)
        ):
            raise ValueError("scheduler history identity override is not allowed")
        task["_manual_history_run_uid"] = scheduler_history_uid
    result = dict(
        launch_scheduler_task(
            task,
            root=_ROOT,
            engine=get_engine(),
        )
    )
    result.setdefault("accepted", False)
    result.setdefault("job_id", "")
    result.setdefault("task_type", task_type)
    return result


_REALTIME_REFRESH_TASK_CONTRACTS = {
    "portfolio": {
        "task_type": "portfolio_quote_refresh",
        "script_path": "tools/run_portfolio_quote_refresh.py",
        "script_args": "--force",
    },
    "snapshot": {
        "task_type": "intraday_realtime",
        "script_path": "tools/crawl_realtime_batch.py",
        "script_args": (
            "--only snapshot --min-coverage 0.70 "
            "--archive-snapshot --skip-closed --json"
        ),
    },
}


def _table_columns(table_name: str) -> set[str]:
    cache_key = f"table_columns_{table_name}"
    cached = _cache_get(cache_key, ttl_seconds=3600)
    if cached is not None:
        return cached
    try:
        with get_engine().connect() as conn:
            rows = conn.execute(text("""
                SELECT COLUMN_NAME
                FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA = DATABASE()
                  AND TABLE_NAME = :table_name
            """), {"table_name": table_name}).fetchall()
        result = {str(r[0]) for r in rows}
        _cache_set(cache_key, result)
        return result
    except Exception:
        return set()


def _select_col(columns: set[str], column: str, default_sql: str, alias: str | None = None) -> str:
    out_alias = alias or column
    if column in columns:
        return f"r.`{column}` AS `{out_alias}`"
    return f"{default_sql} AS `{out_alias}`"


def _analysis_result_select_list(columns: set[str]) -> str:
    return ",\n                   ".join([
        "r.stock_code",
        "r.stock_name",
        "r.analysis_date",
        "r.last_news_time",
        "r.long_term_score",
        "r.fundamental_score",
        "r.growth_score",
        "r.valuation_score",
        "r.risk_score",
        "r.short_term_score",
        "r.capital_score",
        "r.technical_score",
        "r.sentiment_score",
        "r.event_score",
        "r.event_risk_score",
        "r.event_risk_level",
        "r.event_risk_detail",
        "r.recommend_status",
        "r.recommend_reason",
        "r.summary",
        "r.recommendation",
        "r.strengths",
        "r.risks",
        _select_col(columns, "data_quality_score", "NULL"),
        _select_col(columns, "data_quality_flags", "NULL"),
        _select_col(columns, "flow_trade_date", "NULL"),
        _select_col(columns, "hot_trade_date", "NULL"),
        _select_col(columns, "model_version", "''"),
    ])


def _df_to_records(df: pd.DataFrame) -> list[dict]:
    import numpy as np

    if df is None or df.empty:
        return []
    df = df.replace({np.nan: None, pd.NA: None, pd.NaT: None})
    for c in df.columns:
        if str(df[c].dtype).startswith("datetime64"):
            df[c] = df[c].astype(str)
    return [
        {key: _normalize_db_value(val) for key, val in row.items()}
        for row in df.to_dict(orient="records")
    ]


def _fetch_live_east_rank(top: int = 100) -> pd.DataFrame:
    import requests

    today = date.today().isoformat()
    url = "https://emappdata.eastmoney.com/stockrank/getAllCurrentList"
    headers = {
        "User-Agent": "Mozilla/5.0 ProBigA",
        "Accept": "*/*",
        "Content-Type": "application/json",
        "Origin": "https://guba.eastmoney.com",
        "Referer": "https://guba.eastmoney.com/",
    }
    payload = {
        "appId": "appId01",
        "globalId": "786e4c21-70dc-435a-93bb-38",
        "marketType": "",
        "pageNo": 1,
        "pageSize": top,
        "date": today.replace("-", ""),
    }
    resp = requests.post(url, json=payload, headers=headers, timeout=15)
    resp.raise_for_status()
    data = resp.json().get("data") or []
    rows = []
    for item in data[:top]:
        raw_code = str(item.get("sc", ""))
        stock_code = raw_code[2:] if len(raw_code) > 2 else raw_code
        rank_change = item.get("rc", 0) or 0
        rows.append({
            "rank": int(item.get("rk", 0) or 0),
            "stock_code": stock_code,
            "short_name": "",
            "rank_change": rank_change,
            "his_rank": item.get("hisRc", 0),
            "price": None,
            "price_change": None,
            "change_pct": None,
            "hot_value": round((101 - int(item.get("rk", 100) or 100)) / 100 * 100, 1),
            "pop_tag": "排名上升" if rank_change > 0 else ("排名下降" if rank_change < 0 else "排名持平"),
            "concept_tag": None,
        })
    df = pd.DataFrame(rows)
    if df.empty:
        return df

    codes = [c for c in df["stock_code"].astype(str).tolist() if re.fullmatch(r"\d{6}", c)]
    try:
        if codes:
            ph, code_params = _sql_in_params("ec", codes)
            names = _read_sql(
                f"SELECT stock_code, short_name FROM si_all_code WHERE stock_code IN ({ph})",
                code_params,
            )
            name_map = {str(r["stock_code"]): r.get("short_name") or "" for r in names}
            df["short_name"] = df["stock_code"].map(name_map).fillna("")
    except Exception as exc:
        _record_fallback('_fetch_live_east_rank:392', exc)

    try:
        sina_codes = ",".join([("sh" + c if c.startswith("6") else "sz" + c) for c in codes])
        quote_resp = requests.get(
            f"https://hq.sinajs.cn/list={sina_codes}",
            headers={"User-Agent": "Mozilla/5.0 ProBigA", "Referer": "https://finance.sina.com.cn"},
            timeout=15,
        )
        quote_map = {}
        for line in quote_resp.text.strip().split("\n"):
            if "=" not in line or '""' in line:
                continue
            var_part, val_part = line.split("=", 1)
            code6 = var_part.split("_")[-1][2:]
            fields = val_part.strip('";\r ').split(",")
            if len(fields) >= 4:
                try:
                    prev_close = float(fields[2])
                    current = float(fields[3]) or float(fields[1]) or prev_close
                    price_change = current - prev_close
                    quote_map[code6] = {
                        "price": round(current, 2),
                        "price_change": round(price_change, 2),
                        "change_pct": round(price_change / prev_close * 100, 2) if prev_close else None,
                    }
                except Exception as exc:
                    logger.debug("failed to parse Sina quote line for live rank: %s", exc)
        for col in ("price", "price_change", "change_pct"):
            df[col] = df["stock_code"].map(lambda code: quote_map.get(code, {}).get(col))
    except Exception as exc:
        _record_fallback('_fetch_live_east_rank:423', exc)
    return df


def _fetch_live_ths_rank(top: int = 100) -> pd.DataFrame:
    ensure_adata_import_path(_ROOT)
    from adata.sentiment.hot import Hot

    df = Hot().hot_rank_100_ths()
    if df is None or df.empty:
        return pd.DataFrame()
    return df.head(top).copy()


def _fetch_live_xq_rank(top: int = 100) -> pd.DataFrame:
    from tools.fetch_hot_rank_xq import _fetch_hot_rank_xq, _init_cookie

    _init_cookie()
    df = _fetch_hot_rank_xq()
    if df is None or df.empty:
        return pd.DataFrame()
    return df.head(top).copy()


def _fetch_live_sina_rank(top: int = 100) -> pd.DataFrame:
    del top
    raise RuntimeError(SINA_HOT_UNAVAILABLE_REASON)


def _live_fused_rank(top: int = 100, *, force_refresh: bool = False) -> dict:
    from concurrent.futures import ThreadPoolExecutor, as_completed
    from tools.merge_hot_rank import _attach_industry, _filter_hs_a, _fuse_single_day, _load_industry_map
    from server.common.hot_rank_source_contract import (
        HOT_POP_EAST_TASK_TYPE,
        validate_rank_inventory as validate_exact_rank_inventory,
    )
    from server.common.ths_hot_contract import (
        validate_rank_inventory as validate_ths_rank_inventory,
    )

    # 缓存 60 秒，避免频繁切换页面时重复请求外部 API
    cache_key = f"fused_live_{top}"
    cached = None if force_refresh else _cache_get(cache_key, ttl_seconds=60)
    if cached is not None:
        return cached

    fetched_at = datetime.now().replace(microsecond=0)
    errors: dict[str, str] = {}
    frames: dict[str, pd.DataFrame] = {}
    fetchers = {
        "east": _fetch_live_east_rank,
        "ths": _fetch_live_ths_rank,
    }
    # Only East + THS have independently enforceable semantics here.  XQ is
    # collected separately with type=12, but old type=10 database batches
    # cannot yet be distinguished until a scheduler receipt is bound to the
    # exact batch.  Sina exposes no verifiable attention field at all.
    def _fetch_one(source, fetcher):
        try:
            frame = _filter_hs_a(fetcher(100))
            records = frame.to_dict(orient="records")
            if source == "east":
                validate_exact_rank_inventory(
                    records,
                    task_type=HOT_POP_EAST_TASK_TYPE,
                )
            else:
                validate_ths_rank_inventory(records)
            return source, frame
        except Exception as exc:
            return source, exc

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = {pool.submit(_fetch_one, s, f): s for s, f in fetchers.items()}
        for future in as_completed(futures):
            source, result = future.result()
            if isinstance(result, Exception):
                frames[source] = pd.DataFrame()
                errors[source] = str(result)
            else:
                frames[source] = result

    if set(frames) != set(fetchers) or any(
        frames[source].empty for source in fetchers
    ):
        return {
            "status": "DATA_UNAVAILABLE",
            "reason_code": "TRUSTED_DUAL_SOURCE_INCOMPLETE",
            "date": date.today().isoformat(),
            "data": [],
            "total": 0,
            "live": True,
            "source_label": LIVE_FUSED_SOURCE_LABEL,
            "time": fetched_at.strftime("%H:%M:%S"),
            "fetched_at": fetched_at.isoformat(sep=" "),
            "source_counts": {k: 0 for k in fetchers},
            "errors": errors,
            "error": "东财与同花顺双源校验未全部通过，实时融合榜已关闭",
        }

    result_df = _fuse_single_day(
        frames["east"],
        frames["ths"],
        pd.DataFrame(),
        pd.DataFrame(),
    )
    result_df["fused_rank"] = range(1, len(result_df) + 1)
    result_df["snapshot_date"] = date.today().isoformat()
    result_df["etl_sync_at"] = fetched_at

    try:
        _attach_industry(result_df, _load_industry_map(get_engine()))
    except Exception:
        if "industry_name" not in result_df.columns:
            result_df["industry_name"] = None

    ths_tags = {}
    if not frames["ths"].empty:
        for _, row in frames["ths"].iterrows():
            ths_tags[str(row.get("stock_code", "")).strip()] = {
                "pop_tag": row.get("pop_tag"),
                "concept_tag": row.get("concept_tag"),
            }
    result_df["pop_tag"] = result_df["stock_code"].map(lambda code: ths_tags.get(str(code), {}).get("pop_tag"))
    result_df["concept_tag"] = result_df["stock_code"].map(lambda code: ths_tags.get(str(code), {}).get("concept_tag"))

    top_df = result_df.head(top).copy()
    _result = {
        "date": date.today().isoformat(),
        "data": _df_to_records(top_df),
        "total": len(top_df),
        "live": True,
        "source_label": LIVE_FUSED_SOURCE_LABEL,
        "time": fetched_at.strftime("%H:%M:%S"),
        "fetched_at": fetched_at.isoformat(sep=" "),
        "source_counts": {k: int(len(v)) for k, v in frames.items()},
        "errors": errors,
    }
    _cache_set(cache_key, _result)
    return _result


def _validated_persisted_hot_dual_sources(
    snapshot_date: str,
) -> tuple[dict, dict[str, dict[str, int]]]:
    """Prove the requested date has complete East + THS source batches."""

    from server.common.hot_rank_source_contract import (
        HOT_POP_EAST_TASK_TYPE,
        HOT_RANK_READY_TIMES,
        batch_timestamp as exact_batch_timestamp,
        validate_rank_inventory as validate_exact_rank_inventory,
    )
    from server.common.ths_hot_contract import (
        THS_HOT_RANK_TASK_TYPE,
        THS_HOT_READY_TIMES,
        batch_timestamp as ths_batch_timestamp,
        validate_rank_inventory as validate_ths_rank_inventory,
    )

    open_rows = _read_sql(
        "SELECT COUNT(*) AS n FROM si_trade_calendar "
        "WHERE trade_date=:d AND trade_status=1",
        {"d": snapshot_date},
    )
    if not open_rows or int(open_rows[0].get("n") or 0) != 1:
        raise RuntimeError("REQUEST_DATE_NOT_OPEN_SESSION")

    east = _read_sql(
        """
        SELECT snapshot_date, `rank`, stock_code, short_name, rank_change,
               his_rank, price, price_change, change_pct, hot_value, pop_tag,
               concept_tag, etl_sync_at
          FROM st_hot_pop_rank_east
         WHERE snapshot_date=:d
         ORDER BY `rank`, stock_code
        """,
        {"d": snapshot_date},
    )
    ths = _read_sql(
        """
        SELECT snapshot_date, `rank`, stock_code, short_name, change_pct,
               hot_value, pop_tag, concept_tag, etl_sync_at
          FROM st_hot_rank_ths
         WHERE snapshot_date=:d
         ORDER BY `rank`, stock_code
        """,
        {"d": snapshot_date},
    )
    east_inventory = validate_exact_rank_inventory(
        east,
        task_type=HOT_POP_EAST_TASK_TYPE,
        target_date=snapshot_date,
    )
    ths_inventory = validate_ths_rank_inventory(
        ths,
        target_date=snapshot_date,
    )
    batches = {
        "east": exact_batch_timestamp(east),
        "ths": ths_batch_timestamp(ths),
    }
    ready_times = {
        "east": HOT_RANK_READY_TIMES[HOT_POP_EAST_TASK_TYPE],
        "ths": THS_HOT_READY_TIMES[THS_HOT_RANK_TASK_TYPE],
    }
    for source, batch_text in batches.items():
        batch_at = datetime.fromisoformat(batch_text)
        if (
            batch_at.tzinfo is not None
            or batch_at.date().isoformat() != snapshot_date
            or batch_at.time() < ready_times[source]
        ):
            raise RuntimeError(
                f"{source.upper()}_SAME_DAY_CLOSED_BATCH_UNPROVEN"
            )
    evidence = {
        "east": {
            "rows": int(east_inventory["row_count"]),
            "batch_at": batches["east"],
            "persisted_row_sha256": east_inventory["persisted_row_sha256"],
        },
        "ths": {
            "rows": int(ths_inventory["row_count"]),
            "batch_at": batches["ths"],
            "persisted_row_sha256": ths_inventory["persisted_row_sha256"],
        },
    }
    rank_maps = {
        "east": {
            str(row.get("stock_code") or "").strip().zfill(6): int(
                row.get("rank") or 0
            )
            for row in east
        },
        "ths": {
            str(row.get("stock_code") or "").strip().zfill(6): int(
                row.get("rank") or 0
            )
            for row in ths
        },
    }
    return evidence, rank_maps


def _validate_dual_source_fused_rows(
    rows: list[dict],
    snapshot_date: str,
    source_rank_maps: dict[str, dict[str, int]],
) -> None:
    """Bind every fused row and score to the proven East/THS inventories."""

    if not rows:
        raise RuntimeError("FUSED_BATCH_MISSING")
    ranks = [int(row.get("fused_rank") or 0) for row in rows]
    codes = [str(row.get("stock_code") or "").strip().zfill(6) for row in rows]
    if (
        ranks != list(range(1, len(rows) + 1))
        or len(codes) != len(set(codes))
        or {
            str(row.get("snapshot_date") or "")[:10]
            for row in rows
        } != {snapshot_date}
    ):
        raise RuntimeError("FUSED_BATCH_INVENTORY_INVALID")

    totals: list[float] = []
    for row, code in zip(rows, codes):
        east_rank = (
            int(row["east_rank"])
            if row.get("east_rank") is not None
            else None
        )
        ths_rank = (
            int(row["ths_rank"])
            if row.get("ths_rank") is not None
            else None
        )
        xq_rank = row.get("xq_rank")
        sina_rank = row.get("sina_rank")
        flag = str(row.get("source_flag") or "").strip().lower()
        xq_score = float(row.get("xq_score") or 0)
        sina_score = float(row.get("sina_score") or 0)
        east_score = float(row.get("east_score") or 0)
        ths_score = float(row.get("ths_score") or 0)
        total_score = float(row.get("total_score") or 0)
        expected_east_rank = source_rank_maps["east"].get(code)
        expected_ths_rank = source_rank_maps["ths"].get(code)
        expected_east_score = (
            max(0.0, 101.0 - expected_east_rank)
            if expected_east_rank is not None
            else 0.0
        )
        expected_ths_score = (
            max(0.0, 101.0 - expected_ths_rank)
            if expected_ths_rank is not None
            else 0.0
        )
        expected_flag = (
            "both"
            if expected_east_rank is not None and expected_ths_rank is not None
            else "east_only"
            if expected_east_rank is not None
            else "ths_only"
            if expected_ths_rank is not None
            else ""
        )
        if (
            east_rank != expected_east_rank
            or ths_rank != expected_ths_rank
            or xq_rank is not None
            or sina_rank is not None
            or abs(xq_score) > 1e-9
            or abs(sina_score) > 1e-9
            or flag != expected_flag
            or abs(east_score - expected_east_score) > 1e-6
            or abs(ths_score - expected_ths_score) > 1e-6
            or abs(total_score - east_score - ths_score) > 1e-6
        ):
            raise RuntimeError("FUSED_BATCH_HAS_UNTRUSTED_SOURCE")
        totals.append(total_score)
    if any(left < right for left, right in zip(totals, totals[1:])):
        raise RuntimeError("FUSED_BATCH_RANK_ORDER_INVALID")


# ========== API ==========

@router.get("/hot-data/fallback-health")
def fallback_health():
    with _fallback_lock:
        events = [dict(item) for item in _fallback_events.values()]
    total = sum(int(item.get("count") or 0) for item in events)
    events.sort(key=lambda item: (-int(item.get("count") or 0), str(item.get("context") or "")))
    return {
        "status": "ok" if total == 0 else "observed",
        "total_fallbacks": total,
        "contexts": events[:100],
    }


@router.get("/hot-data/latest-trade-date")
def latest_trade_date():
    today = date.today().isoformat()
    try:
        expected_trade_date = _market_clock_trade_date_from_calendar(today)
        if expected_trade_date == today:
            rows = _read_sql(
                """
                SELECT COUNT(DISTINCT stock_code) AS cnt
                FROM sm_stock_current
                WHERE DATE(snapshot_at) = :today
                """,
                {"today": today},
            )
            if rows and int(rows[0].get("cnt") or 0) >= 3000:
                return {"latest_date": today, "source": "stock_current"}
    except Exception as exc:
        logger.debug("current snapshot latest trade date lookup failed: %s", exc)
    try:
        expected_trade_date = _market_clock_trade_date_from_calendar(today)
        if expected_trade_date == today:
            rows = _read_sql(
                """
                SELECT DATE(MAX(snapshot_at)) AS d
                FROM sm_rt_quote_snapshot
                """,
            )
            if rows and str(rows[0].get("d") or "")[:10] == today:
                return {"latest_date": today, "source": "rt_quote_snapshot"}
    except Exception as exc:
        logger.debug("archived realtime latest trade date lookup failed: %s", exc)
    try:
        expected_trade_date = _market_clock_trade_date_from_calendar(today)
        if expected_trade_date == today:
            rows = _read_sql(
                """
                SELECT COUNT(*) AS cnt
                FROM st_hot_rank_fused
                WHERE snapshot_date = :today
                """,
                {"today": today},
            )
            if rows and int(rows[0].get("cnt") or 0) >= 20:
                return {"latest_date": today, "source": "hot_rank_fused"}
    except Exception as exc:
        logger.debug("hot rank latest trade date lookup failed: %s", exc)
    try:
        rows = _read_sql(
            """
            SELECT trade_date AS d
            FROM sm_market_overview_daily
            WHERE total >= 3000
            ORDER BY trade_date DESC
            LIMIT 1
            """
        )
        if rows and rows[0].get("d"):
            return {"latest_date": str(rows[0]["d"])[:10], "source": "market_overview"}
    except Exception as exc:
        logger.debug("market overview latest trade date lookup failed: %s", exc)
    try:
        rows = _read_sql(
            """
            SELECT trade_date AS d
            FROM (
                SELECT trade_date, COUNT(*) AS cnt
                FROM sm_stock_kline
                WHERE k_type = 1 AND adjust_type = 0
                  AND trade_date BETWEEN DATE_SUB(:today, INTERVAL 45 DAY) AND :today
                GROUP BY trade_date
            ) t
            WHERE cnt >= 3000
            ORDER BY trade_date DESC
            LIMIT 1
            """,
            {"today": today},
        )
        if rows and rows[0].get("d"):
            return {"latest_date": str(rows[0]["d"])[:10], "source": "stock_kline"}
    except Exception as exc:
        logger.debug("kline latest trade date lookup failed: %s", exc)
    try:
        row = _read_sql(
            "SELECT GREATEST("
            "COALESCE((SELECT MAX(snapshot_date) FROM st_hot_rank_fused), '1000-01-01'),"
            "COALESCE((SELECT MAX(snapshot_date) FROM st_hot_concept_ths_daily), '1000-01-01')"
            ") AS d"
        )
        d = row[0]["d"] if row and row[0].get("d") else None
        if d and d > date(1000, 1, 1):
            return {"latest_date": str(d)}
        return {"latest_date": date.today().isoformat()}
    except Exception as exc:
        logger.debug("fallback latest hot-rank date lookup failed: %s", exc)
        return {"latest_date": date.today().isoformat()}


def _market_clock_trade_date_from_calendar(today: str) -> str:
    try:
        row = _read_sql(
            """
            SELECT MAX(trade_date) AS d
            FROM si_trade_calendar
            WHERE trade_status = 1 AND trade_date <= :today
            """,
            {"today": today},
        )
        if row and row[0].get("d"):
            return str(row[0]["d"])[:10]
    except Exception as exc:
        logger.debug("trade calendar lookup failed for market clock: %s", exc)
    return today


def _market_clock_latest_data_date(today: str) -> str:
    try:
        expected_trade_date = _market_clock_trade_date_from_calendar(today)
        if expected_trade_date == today:
            today_start = f"{today} 00:00:00"
            next_day = f"{(date.fromisoformat(today) + timedelta(days=1)).isoformat()} 00:00:00"
            rows = _read_sql(
                """
                SELECT GREATEST(
                    COALESCE((
                        SELECT CASE WHEN COUNT(DISTINCT stock_code) >= 3000 THEN DATE(MAX(snapshot_at)) END
                        FROM sm_stock_current
                        WHERE snapshot_at >= :today_start AND snapshot_at < :next_day
                    ), '1000-01-01'),
                    COALESCE((
                        SELECT CASE WHEN COUNT(*) >= 20 THEN MAX(snapshot_date) END
                        FROM st_hot_rank_fused
                        WHERE snapshot_date = :today
                    ), '1000-01-01'),
                    COALESCE((
                        SELECT CASE WHEN COUNT(*) >= 20 THEN MAX(snapshot_date) END
                        FROM st_hot_concept_ths_daily
                        WHERE snapshot_date = :today
                    ), '1000-01-01')
                ) AS d
                """,
                {"today": today, "today_start": today_start, "next_day": next_day},
            )
            d = str(rows[0].get("d") or "")[:10] if rows else ""
            if d == today:
                return today
    except Exception as exc:
        logger.debug("same-day realtime data-date lookup failed for market clock: %s", exc)
    candidates: list[str] = []
    try:
        row = _read_sql(
            """
            SELECT trade_date AS d
            FROM sm_market_overview_daily
            WHERE total >= 3000
            ORDER BY trade_date DESC
            LIMIT 1
            """
        )
        if row and row[0].get("d"):
            candidates.append(str(row[0]["d"])[:10])
    except Exception as exc:
        logger.debug("market overview data-date lookup failed for market clock: %s", exc)
    try:
        row = _read_sql(
            """
            SELECT trade_date AS d
            FROM (
                SELECT trade_date, COUNT(*) AS cnt
                FROM sm_stock_kline
                WHERE k_type = 1 AND adjust_type = 0
                  AND trade_date BETWEEN DATE_SUB(:today, INTERVAL 45 DAY) AND :today
                GROUP BY trade_date
            ) t
            WHERE cnt >= 3000
            ORDER BY trade_date DESC
            LIMIT 1
            """,
            {"today": today},
        )
        if row and row[0].get("d"):
            candidates.append(str(row[0]["d"])[:10])
    except Exception as exc:
        logger.debug("kline data-date lookup failed for market clock: %s", exc)
    if not candidates:
        try:
            row = _read_sql(
                """
                SELECT GREATEST(
                    COALESCE((SELECT trade_date FROM sm_stock_kline
                              WHERE k_type = 1 ORDER BY trade_date DESC LIMIT 1), '1000-01-01'),
                    COALESCE((SELECT MAX(trade_date) FROM sm_stock_snapshot), '1000-01-01'),
                    COALESCE((SELECT MAX(snapshot_date) FROM st_hot_rank_fused), '1000-01-01'),
                    COALESCE((SELECT MAX(md) FROM (SELECT MAX(trade_date) AS md FROM sm_stock_capital_flow_daily GROUP BY stock_code) _scfd), '1000-01-01')
                ) AS d
                """
            )
            if row and row[0].get("d") and str(row[0]["d"])[:10] > "1000-01-01":
                candidates.append(str(row[0]["d"])[:10])
        except Exception as exc:
            logger.debug("combined data-date lookup failed for market clock: %s", exc)
    if expected_trade_date == today:
        candidates = [candidate for candidate in candidates if candidate < today]
    else:
        candidates = [candidate for candidate in candidates if candidate <= expected_trade_date]
    return max(candidates) if candidates else (expected_trade_date or today)


def _market_clock_recommendation_trade_date(today: str, expected_trade_date: str, latest_data_date: str) -> str:
    if expected_trade_date != today:
        return expected_trade_date or latest_data_date or today
    try:
        row = _read_sql(
            """
            SELECT MAX(trade_date) AS d
            FROM si_trade_calendar
            WHERE trade_status = 1 AND trade_date < :today
            """,
            {"today": today},
        )
        if row and row[0].get("d"):
            return str(row[0]["d"])[:10]
    except Exception as exc:
        logger.debug("recommendation trade-date calendar lookup failed: %s", exc)
    try:
        row = _read_sql(
            """
            SELECT trade_date AS d
            FROM (
                SELECT trade_date, COUNT(*) AS cnt
                FROM sm_stock_kline
                WHERE k_type = 1 AND adjust_type = 0
                  AND trade_date BETWEEN DATE_SUB(:today, INTERVAL 45 DAY) AND DATE_SUB(:today, INTERVAL 1 DAY)
                GROUP BY trade_date
            ) t
            WHERE cnt >= 3000
            ORDER BY trade_date DESC
            LIMIT 1
            """,
            {"today": today},
        )
        if row and row[0].get("d"):
            return str(row[0]["d"])[:10]
    except Exception as exc:
        logger.debug("recommendation trade-date kline lookup failed: %s", exc)
    return latest_data_date or expected_trade_date or today


def _market_phase(now: datetime, is_trade_day: bool) -> tuple[str, str, bool]:
    hhmm = now.hour * 100 + now.minute
    if not is_trade_day:
        return "closed", "非交易日", False
    if hhmm < 925:
        return "premarket", "盘前", False
    if 925 <= hhmm <= 1135:
        return "intraday", "盘中", True
    if 1135 < hhmm < 1255:
        return "midday_break", "午间休市", False
    if 1255 <= hhmm <= 1505:
        return "intraday", "盘中", True
    return "postmarket", "盘后", False


@router.get("/hot-data/market-clock")
def market_clock():
    now = datetime.now()
    today = now.date().isoformat()
    expected_trade_date = _market_clock_trade_date_from_calendar(today)
    latest_data_date = _market_clock_latest_data_date(today)
    is_trade_day = expected_trade_date == today
    phase, phase_label, is_intraday = _market_phase(now, is_trade_day)
    active_trade_date = today if is_trade_day and phase in {"premarket", "intraday", "midday_break", "postmarket"} else expected_trade_date
    data_date = active_trade_date if is_trade_day and phase in {"intraday", "midday_break", "postmarket"} else (latest_data_date or expected_trade_date)
    if data_date > expected_trade_date and not is_trade_day:
        data_date = expected_trade_date
    recommendation_trade_date = _market_clock_recommendation_trade_date(today, expected_trade_date, latest_data_date)
    return {
        "server_time": now.strftime("%Y-%m-%d %H:%M:%S"),
        "today": today,
        "phase": phase,
        "phase_label": phase_label,
        "is_trade_day": is_trade_day,
        "is_intraday": is_intraday,
        "active_trade_date": active_trade_date,
        "recommendation_trade_date": recommendation_trade_date,
        "expected_trade_date": expected_trade_date,
        "latest_data_date": latest_data_date,
        "ui_trade_date": data_date,
        "data_policy": "盘中使用实时行情和当日交易日；盘后/休市使用最新已落库交易日。",
    }


def _fallback_date(table: str, col: str, requested: str) -> str:
    try:
        quoted_table = quote_identifier(table)
        quoted_col = quote_identifier(col)
        rows = _read_sql(
            f"SELECT {quoted_col} AS d FROM {quoted_table} WHERE {quoted_col} <= :d ORDER BY {quoted_col} DESC LIMIT 1",
            {"d": requested},
        )
        if rows and rows[0].get("d"):
            return str(rows[0]["d"])
    except Exception as exc:
        _record_fallback('_fallback_date:793', exc)
    return requested


@router.get("/hot-data/available-dates")
def available_dates():
    result = {}
    for tbl, col in [
        ("st_hot_rank_fused", "snapshot_date"),
        ("st_hot_rank_multi_day", "stat_date"),
        ("st_hot_concept_ths_daily", "snapshot_date"),
        ("st_hot_rank_ths", "snapshot_date"),
        ("st_hot_pop_rank_east", "snapshot_date"),
        ("st_hot_rank_xq", "snapshot_date"),
        ("st_a_list_daily", "trade_date"),
        ("sm_stock_capital_flow_daily", "trade_date"),
    ]:
        try:
            quoted_tbl = quote_identifier(tbl)
            quoted_col = quote_identifier(col)
            rows = _read_sql(f"SELECT DISTINCT {quoted_col} AS d FROM {quoted_tbl} ORDER BY {quoted_col} DESC")
            result[tbl] = [r["d"] for r in rows]
        except Exception:
            result[tbl] = []
    return result


@router.get("/hot-data/fused")
def fused(snapshot_date: str = Query(default_factory=lambda: date.today().isoformat()), top: int = 100):
    try:
        source_evidence, source_rank_maps = (
            _validated_persisted_hot_dual_sources(snapshot_date)
        )
        rows = _read_sql("""
            SELECT f.*, t.pop_tag, t.concept_tag
            FROM st_hot_rank_fused f
            LEFT JOIN st_hot_rank_ths t ON t.stock_code = f.stock_code COLLATE utf8mb4_unicode_ci AND t.snapshot_date = f.snapshot_date
            WHERE f.snapshot_date = :d
            ORDER BY f.fused_rank
        """, {"d": snapshot_date})
        _validate_dual_source_fused_rows(
            rows,
            snapshot_date,
            source_rank_maps,
        )
        selected = rows[:max(0, int(top))]
        return {
            "status": "OK",
            "date": snapshot_date,
            "fallback": False,
            "data": selected,
            "total": len(selected),
            "source_evidence": source_evidence,
        }
    except Exception as e:
        return {
            "status": "DATA_UNAVAILABLE",
            "reason_code": "TRUSTED_DUAL_SOURCE_UNPROVEN",
            "date": snapshot_date,
            "fallback": False,
            "data": [],
            "total": 0,
            "error": str(e),
        }


@router.get("/hot-data/fused-live")
def fused_live(
    top: int = Query(default=100, ge=1, le=200),
    fresh: bool = Query(default=False),
):
    """盘中实时融合榜：仅融合通过库存校验的东财/同花顺双源。"""
    try:
        return _live_fused_rank(top, force_refresh=bool(fresh))
    except Exception as e:
        return {
            "status": "DATA_UNAVAILABLE",
            "reason_code": "TRUSTED_DUAL_SOURCE_ERROR",
            "date": date.today().isoformat(),
            "data": [],
            "total": 0,
            "live": True,
            "source_label": LIVE_FUSED_SOURCE_LABEL,
            "time": datetime.now().strftime("%H:%M:%S"),
            "error": str(e),
        }


@router.get("/hot-data/multi-day")
def multi_day(stat_date: str = Query(default_factory=lambda: date.today().isoformat()), days: int = 3, top: int = 100):
    try:
        rows = _read_sql("""
            SELECT m.*, t.pop_tag, t.concept_tag
            FROM st_hot_rank_multi_day m
            LEFT JOIN st_hot_rank_ths t ON t.stock_code = m.stock_code COLLATE utf8mb4_unicode_ci AND t.snapshot_date = m.stat_date
            WHERE m.stat_date = :d AND m.stat_days = :n
            ORDER BY m.fused_rank LIMIT :t
        """, {"d": stat_date, "n": days, "t": top})
        if not rows:
            fb = _fallback_date("st_hot_rank_multi_day", "stat_date", stat_date)
            if fb != stat_date:
                rows = _read_sql("""
                    SELECT m.*, t.pop_tag, t.concept_tag
                    FROM st_hot_rank_multi_day m
                    LEFT JOIN st_hot_rank_ths t ON t.stock_code = m.stock_code COLLATE utf8mb4_unicode_ci AND t.snapshot_date = m.stat_date
                    WHERE m.stat_date = :d AND m.stat_days = :n
                    ORDER BY m.fused_rank LIMIT :t
                """, {"d": fb, "n": days, "t": top})
                return {"date": fb, "days": days, "fallback": True, "data": rows, "total": len(rows)}
        return {"date": stat_date, "days": days, "data": rows, "total": len(rows)}
    except Exception as e:
        return {"date": stat_date, "days": days, "data": [], "total": 0, "error": str(e)}


@router.get("/hot-data/concept-ths")
def concept_ths(snapshot_date: str = Query(default_factory=lambda: date.today().isoformat())):
    try:
        rows = _read_sql("SELECT * FROM st_hot_concept_ths_daily WHERE snapshot_date = :d ORDER BY plate_type, `rank`", {"d": snapshot_date})
        if not rows:
            fb = _fallback_date("st_hot_concept_ths_daily", "snapshot_date", snapshot_date)
            if fb != snapshot_date:
                rows = _read_sql("SELECT * FROM st_hot_concept_ths_daily WHERE snapshot_date = :d ORDER BY plate_type, `rank`", {"d": fb})
                return {"date": fb, "fallback": True, "data": rows, "total": len(rows)}
        return {"date": snapshot_date, "data": rows, "total": len(rows)}
    except Exception as e:
        return {"date": snapshot_date, "data": [], "total": 0, "error": str(e)}


@router.get("/hot-data/concept-ths-live")
def concept_ths_live():
    """同花顺热门概念/行业TOP20（盘中实时，直接调同花顺API）"""
    # 缓存 60 秒
    cached = _cache_get("concept_ths_live", ttl_seconds=60)
    if cached is not None:
        return cached
    try:
        from concurrent.futures import ThreadPoolExecutor
        from datetime import datetime as _dt
        ensure_adata_import_path(_ROOT)
        from adata.sentiment.hot import Hot
        hot = Hot()
        all_data = []
        ts = _dt.now().strftime("%H:%M")

        # 并行获取概念(1)和行业(2)两种板块类型
        def _fetch_plate(pt):
            df = hot.hot_concept_20_ths(plate_type=pt)
            rows = []
            if df is not None and not df.empty:
                for _, r in df.iterrows():
                    rows.append({
                        "plate_type": pt,
                        "rank": int(r.get("rank", 0)),
                        "concept_code": str(r.get("concept_code", "")),
                        "concept_name": str(r.get("concept_name", "")),
                        "change_pct": float(r["change_pct"]) if r.get("change_pct") else None,
                        "hot_value": float(r["hot_value"]) if r.get("hot_value") else None,
                        "hot_tag": str(r.get("hot_tag", "")) if r.get("hot_tag") else None,
                        "live_time": ts,
                    })
            return rows

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(_fetch_plate, pt) for pt in (1, 2)]
            for f in futures:
                all_data.extend(f.result())

        result = {"data": all_data, "total": len(all_data), "live": True, "time": ts}
        _cache_set("concept_ths_live", result)
        return result
    except Exception as e:
        return {"data": [], "total": 0, "live": True, "error": str(e)}


@router.get("/hot-data/rank-ths")
def rank_ths(snapshot_date: str = Query(default_factory=lambda: date.today().isoformat()), top: int = 100):
    try:
        rows = _read_sql("SELECT * FROM st_hot_rank_ths WHERE snapshot_date = :d ORDER BY `rank` LIMIT :n", {"d": snapshot_date, "n": top})
        if not rows:
            fb = _fallback_date("st_hot_rank_ths", "snapshot_date", snapshot_date)
            if fb != snapshot_date:
                rows = _read_sql("SELECT * FROM st_hot_rank_ths WHERE snapshot_date = :d ORDER BY `rank` LIMIT :n", {"d": fb, "n": top})
                return {"date": fb, "fallback": True, "data": rows, "total": len(rows)}
        return {"date": snapshot_date, "data": rows, "total": len(rows)}
    except Exception as e:
        return {"date": snapshot_date, "data": [], "total": 0, "error": str(e)}


@router.get("/hot-data/pop-rank-east")
def pop_rank_east(snapshot_date: str = Query(default_factory=lambda: date.today().isoformat()), top: int = 100):
    try:
        rows = _read_sql("""
            SELECT e.*,
                    COALESCE(NULLIF(t.pop_tag, ''), NULLIF(e.pop_tag, ''),
                              CASE WHEN e.rank_change > 0 THEN CONCAT('排名上升', e.rank_change)
                                   WHEN e.rank_change < 0 THEN CONCAT('排名下降', ABS(e.rank_change))
                                   ELSE '排名持平' END) AS pop_tag_final
             FROM st_hot_pop_rank_east e
             LEFT JOIN st_hot_rank_ths t ON t.stock_code = e.stock_code COLLATE utf8mb4_unicode_ci AND t.snapshot_date = e.snapshot_date
             WHERE e.snapshot_date = :d
            ORDER BY e.`rank` LIMIT :n
        """, {"d": snapshot_date, "n": top})
        for r in rows:
            r["pop_tag"] = r.pop("pop_tag_final")
        if not rows:
            fb = _fallback_date("st_hot_pop_rank_east", "snapshot_date", snapshot_date)
            if fb != snapshot_date:
                rows = _read_sql("""
                    SELECT e.*,
                           COALESCE(NULLIF(t.pop_tag, ''), NULLIF(e.pop_tag, ''),
                                      CASE WHEN e.rank_change > 0 THEN CONCAT('排名上升', e.rank_change)
                                           WHEN e.rank_change < 0 THEN CONCAT('排名下降', ABS(e.rank_change))
                                           ELSE '排名持平' END) AS pop_tag_final
                     FROM st_hot_pop_rank_east e
                     LEFT JOIN st_hot_rank_ths t ON t.stock_code = e.stock_code COLLATE utf8mb4_unicode_ci AND t.snapshot_date = e.snapshot_date
                     WHERE e.snapshot_date = :d
                    ORDER BY e.`rank` LIMIT :n
                """, {"d": fb, "n": top})
                for r in rows:
                    r["pop_tag"] = r.pop("pop_tag_final")
                return {"date": fb, "fallback": True, "data": rows, "total": len(rows)}
        return {"date": snapshot_date, "data": rows, "total": len(rows)}
    except Exception as e:
        return {"date": snapshot_date, "data": [], "total": 0, "error": str(e)}


@router.get("/hot-data/rank-sina")
def rank_sina(top: int = Query(default=100, ge=1, le=200)):
    """Sina quote inventory is not a verifiable attention ranking."""

    del top
    return {
        "status": "DATA_UNAVAILABLE",
        "reason_code": SINA_HOT_UNAVAILABLE_REASON,
        "date": date.today().isoformat(),
        "data": [],
        "total": 0,
        "error": "新浪行情接口未返回可验证的关注度字段，已停止展示伪热榜",
    }


@router.get("/hot-data/rank-xq")
def rank_xq(snapshot_date: str = Query(default_factory=lambda: date.today().isoformat()), top: int = 100):
    try:
        rows = _read_sql("""
            SELECT x.*, t.pop_tag AS ths_pop_tag, t.concept_tag AS ths_concept_tag
            FROM st_hot_rank_xq x
            LEFT JOIN st_hot_rank_ths t ON t.stock_code = x.stock_code COLLATE utf8mb4_unicode_ci AND t.snapshot_date = x.snapshot_date
            WHERE x.snapshot_date = :d
            ORDER BY x.`rank` LIMIT :n
        """, {"d": snapshot_date, "n": top})
        for r in rows:
            r["pop_tag"] = r.pop("ths_pop_tag")
            r["concept_tag"] = r.pop("ths_concept_tag")
        if not rows:
            fb = _fallback_date("st_hot_rank_xq", "snapshot_date", snapshot_date)
            if fb != snapshot_date:
                rows = _read_sql("""
                    SELECT x.*, t.pop_tag AS ths_pop_tag, t.concept_tag AS ths_concept_tag
                    FROM st_hot_rank_xq x
                    LEFT JOIN st_hot_rank_ths t ON t.stock_code = x.stock_code COLLATE utf8mb4_unicode_ci AND t.snapshot_date = x.snapshot_date
                    WHERE x.snapshot_date = :d
                    ORDER BY x.`rank` LIMIT :n
                """, {"d": fb, "n": top})
                for r in rows:
                    r["pop_tag"] = r.pop("ths_pop_tag")
                    r["concept_tag"] = r.pop("ths_concept_tag")
                return {"date": fb, "fallback": True, "data": rows, "total": len(rows)}
        return {"date": snapshot_date, "data": rows, "total": len(rows)}
    except Exception as e:
        return {"date": snapshot_date, "data": [], "total": 0, "error": str(e)}


@router.get("/hot-data/a-list-daily")
def a_list_daily(trade_date: str = Query(default_factory=lambda: date.today().isoformat())):
    try:
        rows = _read_sql("SELECT id, trade_date, short_name, stock_code, close, change_cpt, turnover_ratio, a_net_amount, a_buy_amount, a_sell_amount, a_amount, amount, net_amount_rate, a_amount_rate, reason FROM st_a_list_daily WHERE trade_date = :d ORDER BY stock_code", {"d": trade_date})
        if not rows:
            fb = _fallback_date("st_a_list_daily", "trade_date", trade_date)
            if fb != trade_date:
                rows = _read_sql("SELECT id, trade_date, short_name, stock_code, close, change_cpt, turnover_ratio, a_net_amount, a_buy_amount, a_sell_amount, a_amount, amount, net_amount_rate, a_amount_rate, reason FROM st_a_list_daily WHERE trade_date = :d ORDER BY stock_code", {"d": fb})
                return {"date": fb, "fallback": True, "data": rows, "total": len(rows)}
        return {"date": trade_date, "data": rows, "total": len(rows)}
    except Exception as e:
        return {"date": trade_date, "data": [], "total": 0, "error": str(e)}


@router.get("/hot-data/a-list-info")
def a_list_info(trade_date: str = Query(), stock_code: str = Query(), reason: str = ""):
    try:
        summary_rows = _read_sql("""
            SELECT trade_date, stock_code, short_name, close, change_cpt, turnover_ratio,
                   a_net_amount, a_buy_amount, a_sell_amount, a_amount, amount,
                   net_amount_rate, a_amount_rate, reason
            FROM st_a_list_daily
            WHERE trade_date = :d AND stock_code = :c
              AND (:reason='' OR reason=:reason)
            LIMIT 1
        """, {"d": trade_date, "c": stock_code, "reason": reason})
        rows = _read_sql("SELECT id, trade_date, stock_code, operate_name, a_net_amount, a_buy_amount, a_sell_amount, a_buy_amount_rate, a_sell_amount_rate, reason FROM st_a_list_info WHERE trade_date = :d AND stock_code = :c AND (:reason='' OR reason=:reason) ORDER BY a_net_amount DESC", {"d": trade_date, "c": stock_code, "reason": reason})
        if rows:
            from biz.review.seat_intelligence import enrich_seat_rows
            rows = enrich_seat_rows(get_engine(), rows, trade_date=trade_date)
        summary = summary_rows[0] if summary_rows else {}
        if not summary:
            buy_sum = sum(float(r.get("a_buy_amount") or 0) for r in rows)
            sell_sum = sum(float(r.get("a_sell_amount") or 0) for r in rows)
            summary = {
                "trade_date": trade_date,
                "stock_code": stock_code,
                "a_buy_amount": buy_sum,
                "a_sell_amount": sell_sum,
                "a_net_amount": buy_sum - sell_sum,
                "reason": rows[0].get("reason") if rows else "",
            }
        return {"date": trade_date, "stock_code": stock_code, "summary": summary, "data": rows, "total": len(rows)}
    except Exception as e:
        return {"date": trade_date, "stock_code": stock_code, "data": [], "total": 0, "error": str(e)}


def _capital_flow_to_float(v):
    if v in (None, "", "-", "--"):
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _fetch_live_capital_flow_rank(sort: str, top: int, stock_code: str = "") -> list[dict]:
    """Fetch Eastmoney real-time A-share capital flow ranking."""
    import requests

    code_kw = stock_code.strip()
    page_size = 6000 if code_kw or top <= 0 else min(max(top, 1), 6000)
    resp = requests.get(
        "https://push2delay.eastmoney.com/api/qt/clist/get",
        params={
            "pn": 1,
            "pz": page_size,
            "po": 1 if sort != "asc" else 0,
            "np": 1,
            "ut": "bd1d9ddb04089700cf9c27f6f7426281",
            "fltt": 2,
            "invt": 2,
            "fid": "f62",
            "fs": "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23",
            "fields": "f12,f14,f2,f3,f62,f66,f72,f78,f84,f184",
        },
        headers={"User-Agent": "Mozilla/5.0 ProBigA", "Referer": "https://data.eastmoney.com/"},
        timeout=15,
    )
    resp.raise_for_status()
    items = ((resp.json().get("data") or {}).get("diff") or [])
    rows = []
    today = date.today().isoformat()
    for item in items:
        code = str(item.get("f12") or "").strip().zfill(6)
        if not code:
            continue
        if code_kw and code_kw not in code:
            continue
        row = {
            "stock_code": code,
            "short_name": item.get("f14") or "",
            "trade_date": today,
            "price": _capital_flow_to_float(item.get("f2")),
            "change_pct": _capital_flow_to_float(item.get("f3")),
            "main_net_inflow": _capital_flow_to_float(item.get("f62")),
            "max_net_inflow": _capital_flow_to_float(item.get("f66")),
            "lg_net_inflow": _capital_flow_to_float(item.get("f72")),
            "mid_net_inflow": _capital_flow_to_float(item.get("f78")),
            "sm_net_inflow": _capital_flow_to_float(item.get("f84")),
            "main_net_rate": _capital_flow_to_float(item.get("f184")),
            "source": "eastmoney_live",
        }
        rows.append(row)
    rows.sort(key=lambda r: r.get("main_net_inflow") or 0, reverse=(sort != "asc"))
    if top > 0:
        rows = rows[:top]
    return rows


def _capital_flow_daily_rows(trade_date: str, sort: str, top: int, stock_code: str = "") -> tuple[list[dict], str, bool]:
    order = "DESC" if sort == "desc" else "ASC"
    used_date = trade_date
    fallback = False
    if not stock_code.strip():
        # Avoid guaranteed-empty scan + second fallback scan when requested date exceeds latest persisted daily flow.
        latest_daily = _latest_date("sm_stock_capital_flow_daily", "trade_date")
        if latest_daily and trade_date > latest_daily:
            used_date = latest_daily
            fallback = True
    params = {"d": used_date}
    where = "f.trade_date = :d"
    if stock_code.strip():
        where += " AND f.stock_code LIKE :c"
        params["c"] = f"%{stock_code.strip()}%"
    # Keep the ownership boundary explicit: flow rows live in the minute/
    # market database, while names/snapshots and K-lines may live elsewhere.
    # A mixed JOIN would be routed to the primary database and silently miss
    # the directly acquired partition.
    sql = f"""
        SELECT f.stock_code, f.trade_date,
               f.main_net_inflow, f.max_net_inflow, f.lg_net_inflow,
               f.mid_net_inflow, f.sm_net_inflow, f.data_source, f.etl_sync_at
        FROM sm_stock_capital_flow_daily f
        WHERE {where}
        ORDER BY f.main_net_inflow {order}
    """
    if top > 0:
        safe_top = min(int(top), 5000)
        sql += f" LIMIT {safe_top}"
    rows = _read_sql(sql, params)
    if not rows and not stock_code.strip() and not fallback:
        fb = _fallback_date("sm_stock_capital_flow_daily", "trade_date", trade_date)
        if fb != used_date:
            params["d"] = fb
            rows = _read_sql(sql, params)
            used_date = fb
            fallback = True

    codes = sorted(
        {
            str(row.get("stock_code") or "").strip()
            for row in rows
            if str(row.get("stock_code") or "").strip()
        }
    )
    if not codes:
        return rows, used_date, fallback

    placeholders, code_params = _sql_in_params(codes, "flow_code_")
    lookup_params = {"d": used_date, **code_params}
    name_rows = _read_sql(
        f"""
        SELECT stock_code, short_name
        FROM si_all_code
        WHERE stock_code IN ({placeholders})
        """,
        code_params,
    )
    snapshot_rows = _read_sql(
        f"""
        SELECT stock_code, short_name, price, change_pct, amount
        FROM sm_stock_snapshot
        WHERE trade_date = :d AND stock_code IN ({placeholders})
        """,
        lookup_params,
    )
    kline_rows = _read_sql(
        f"""
        SELECT stock_code, close, change_pct, amount
        FROM sm_stock_kline
        WHERE trade_date = :d
          AND k_type = 1
          AND adjust_type = 0
          AND stock_code IN ({placeholders})
        """,
        lookup_params,
    )
    names = {
        str(row.get("stock_code") or "").strip(): row.get("short_name") or ""
        for row in name_rows
    }
    snapshots = {
        str(row.get("stock_code") or "").strip(): row
        for row in snapshot_rows
    }
    klines = {
        str(row.get("stock_code") or "").strip(): row
        for row in kline_rows
    }
    for row in rows:
        code = str(row.get("stock_code") or "").strip()
        snapshot = snapshots.get(code, {})
        kline = klines.get(code, {})
        row["short_name"] = snapshot.get("short_name") or names.get(code, "")
        row["price"] = (
            snapshot.get("price")
            if snapshot.get("price") is not None
            else kline.get("close")
        )
        row["change_pct"] = (
            snapshot.get("change_pct")
            if snapshot.get("change_pct") is not None
            else kline.get("change_pct")
        )
        row["amount"] = (
            snapshot.get("amount")
            if snapshot.get("amount") is not None
            else kline.get("amount")
        )
    return rows, used_date, fallback


def _capital_flow_daily_time(trade_date: str) -> str:
    try:
        rows = _read_sql(
            "SELECT MAX(etl_sync_at) AS data_time FROM sm_stock_capital_flow_daily WHERE trade_date = :d",
            {"d": trade_date},
        )
        if rows and rows[0].get("data_time"):
            return str(rows[0]["data_time"])[:19]
    except Exception as exc:
        _record_fallback('_capital_flow_daily_time:1201', exc)
    return f"{trade_date} 15:00:00"


_FLOW_REFRESH_MINUTES = 15


def _capital_flow_intraday_min_rows(
    trade_date: str,
    sort: str,
    top: int,
    stock_code: str = "",
) -> tuple[list[dict], str]:
    """Rank one common fresh minute. A symbol lookup uses its own last completed bar."""
    from bisect import bisect_right
    from tools.crawl_minute_kline import MINUTE_GRID, SOURCE_DELAY_BUDGET_SECONDS

    order = "DESC" if sort != "asc" else "ASC"
    now = _now_shanghai_naive()
    code_kw = stock_code.strip()
    today = trade_date == now.date().isoformat()
    upper = min(f"{trade_date} 15:00:00", now.strftime("%Y-%m-%d %H:%M:00"))
    params = {"d": trade_date, "e": upper}
    filters = "trade_date = :d"
    if code_kw:
        exact = len(code_kw) == 6 and code_kw.isdigit()
        params["c"] = code_kw if exact else f"%{code_kw}%"
        filters += " AND stock_code = :c" if exact else " AND stock_code LIKE :c"
    where = filters + " AND trade_time <= :e"
    if today and not code_kw:
        # A full sweep finishes at different times per stock. Prefer the widest
        # contemporaneous sample inside the same freshness bound as the UI.
        due = bisect_right(MINUTE_GRID, (now-timedelta(seconds=SOURCE_DELAY_BUDGET_SECONDS)).strftime("%H:%M"))
        first = MINUTE_GRID[max(0, due-_FLOW_REFRESH_MINUTES-1)]
        latest_rows = _read_sql(f"""
            SELECT trade_time AS latest_time FROM sm_stock_capital_flow_min
            WHERE {where} AND trade_time >= :first GROUP BY trade_time
            ORDER BY COUNT(DISTINCT stock_code) DESC, trade_time DESC LIMIT 1
        """, {**params, "first": f"{trade_date} {first}:00"})
    else:
        latest_rows = []
    if not latest_rows:
        latest_rows = _read_sql(
            f"SELECT MAX(trade_time) AS latest_time FROM sm_stock_capital_flow_min WHERE {where}", params)
    latest_time = str((latest_rows[0] if latest_rows else {}).get("latest_time") or "")[:19]
    if not latest_time:
        return [], ""
    params["e"] = latest_time
    where = filters + " AND trade_time = :e"
    limit_sql = f" LIMIT {int(top)}" if top > 0 else ""
    rows = _read_sql(
        f"""
        SELECT stock_code, trade_date, trade_time,
               main_net_inflow, max_net_inflow, lg_net_inflow,
               mid_net_inflow, sm_net_inflow, data_source
        FROM sm_stock_capital_flow_min
        WHERE {where}
        ORDER BY main_net_inflow {order}
        {limit_sql}
        """,
        params,
    )
    if not rows:
        return [], ""
    codes = sorted({str(r.get("stock_code") or "").strip() for r in rows if str(r.get("stock_code") or "").strip()})
    placeholders, code_params = _sql_in_params(codes, "rtflow_code_")
    name_rows = _read_sql(
        f"SELECT stock_code, short_name FROM si_all_code WHERE stock_code IN ({placeholders})",
        code_params,
    )
    quote_rows = _read_sql(
        f"SELECT stock_code, short_name, price, change_pct, amount FROM sm_stock_current WHERE stock_code IN ({placeholders})",
        code_params,
    )
    names = {str(r.get("stock_code") or "").strip(): r.get("short_name") or "" for r in name_rows}
    quotes = {str(r.get("stock_code") or "").strip(): r for r in quote_rows}
    for row in rows:
        code = str(row.get("stock_code") or "").strip()
        q = quotes.get(code, {})
        row["short_name"] = q.get("short_name") or names.get(code, "")
        row["price"] = q.get("price")
        row["change_pct"] = q.get("change_pct")
        row["amount"] = q.get("amount")
        row["source"] = row.get("data_source") or "intraday_flow_min"
    return rows, latest_time


def _capital_flow_snapshot_status(stamp: str, now: datetime) -> dict:
    """Count only elapsed A-share bars. A source bar is due after its delay budget."""
    from bisect import bisect_right
    from tools.crawl_minute_kline import MINUTE_GRID, SOURCE_DELAY_BUDGET_SECONDS

    refresh_minutes = _FLOW_REFRESH_MINUTES
    clock = stamp[11:16]
    if (stamp[:10] != now.date().isoformat() or clock not in MINUTE_GRID
            or stamp != f"{stamp[:10]} {clock}:00" or stamp > now.strftime("%Y-%m-%d %H:%M:%S")):
        return {"mode_label": "快照时间异常，无法判断延迟", "flow_status": "unknown",
                "delay_trading_minutes": None}
    seen = bisect_right(MINUTE_GRID, clock)
    age = bisect_right(MINUTE_GRID, now.strftime("%H:%M")) - seen
    cutoff = now - timedelta(seconds=SOURCE_DELAY_BUDGET_SECONDS)
    due = bisect_right(MINUTE_GRID, cutoff.strftime("%H:%M"))
    stale = due - seen > refresh_minutes
    return {
        "mode_label": "资金流快照已过期" if stale else "盘中分钟快照",
        "flow_status": "stale" if stale else "fresh",
        "delay_trading_minutes": age,
        "refresh_minutes": refresh_minutes,
        "source_delay_seconds": SOURCE_DELAY_BUDGET_SECONDS,
        "checked_at": now.strftime("%Y-%m-%d %H:%M:%S"),
    }


@router.get("/hot-data/capital-flow")
def capital_flow(
    trade_date: str = Query(default_factory=lambda: date.today().isoformat()),
    sort: str = Query(default="desc"),
    top: int = Query(default=100),
    stock_code: str = Query(default=""),
):
    try:
        mode = _portfolio_market_mode()
        live_error = ""
        today_str = _now_shanghai_naive().date().isoformat()
        if mode == "intraday" and (not trade_date or str(trade_date)[:10] == today_str):
            try:
                db_rows, db_time = _capital_flow_intraday_min_rows(today_str, sort, top, stock_code)
                if db_rows:
                    return {
                        "date": today_str,
                        "data": db_rows,
                        "total": len(db_rows),
                        "sort": sort,
                        "top": top,
                        "mode": "intraday",
                        **_capital_flow_snapshot_status(db_time, _now_shanghai_naive()),
                        "source": "intraday_flow_min",
                        "snapshot_at": db_time,
                        "data_time": db_time,
                    }
            except Exception as e:
                live_error = str(e)[:200]
            try:
                rows = _fetch_live_capital_flow_rank(sort, top, stock_code)
                if rows:
                    # The rank API returns no source timestamp. Receipt time cannot stand in for it.
                    return {
                        "date": today_str,
                        "data": rows,
                        "total": len(rows),
                        "sort": sort,
                        "top": top,
                        "mode": "intraday",
                        "mode_label": "备用排行，源端时间未知",
                        "flow_status": "unknown",
                        "delay_trading_minutes": None,
                        "source": "eastmoney_live",
                        "received_at": _now_shanghai_naive().strftime("%Y-%m-%d %H:%M:%S"),
                        "snapshot_at": None,
                        "data_time": None,
                    }
            except Exception as e:
                live_error = str(e)[:200]

        target_date = _portfolio_close_trade_date() if mode != "intraday" else trade_date
        cache_key = f"capital_flow:{mode}:{target_date}:{sort}:{int(top)}:{stock_code.strip()}"
        cached = _cache_get(cache_key, ttl_seconds=60)
        if cached is not None:
            return cached
        with _market_sentiment_key_lock(cache_key):
            cached = _cache_get(cache_key, ttl_seconds=60)
            if cached is not None:
                return cached
            latest_daily = _latest_date("sm_stock_capital_flow_daily", "trade_date") if not stock_code.strip() else ""
            if mode != "intraday" and latest_daily and target_date > latest_daily:
                try:
                    min_rows, min_time = _capital_flow_intraday_min_rows(target_date, sort, top, stock_code)
                    if min_rows:
                        result = {
                            "date": target_date,
                            "fallback": False,
                            "data": min_rows,
                            "total": len(min_rows),
                            "sort": sort,
                            "top": top,
                            "mode": "post_close",
                            "mode_label": "盘后分钟快照（日级待入库）",
                            "source": "intraday_flow_min",
                            "snapshot_at": min_time,
                            "data_time": min_time,
                        }
                        _cache_set(cache_key, result)
                        return result
                except Exception as exc:
                    live_error = str(exc)[:200]
            rows, used_date, fallback = _capital_flow_daily_rows(target_date, sort, top, stock_code)
            sync_times = [str(r.get("etl_sync_at") or "")[:19] for r in rows if r.get("etl_sync_at")]
            data_time = max(sync_times) if sync_times else _capital_flow_daily_time(used_date)
            label = "盘后日终" if mode != "intraday" else "实时失败，已回落日级"
            result = {
                "date": used_date,
                "fallback": fallback,
                "data": rows,
                "total": len(rows),
                "sort": sort,
                "top": top,
                "mode": "post_close" if mode != "intraday" else "intraday_fallback",
                "mode_label": label,
                "source": "daily_db",
                "data_time": data_time,
            }
            if live_error:
                result["live_error"] = live_error
            _cache_set(cache_key, result)
            return result
    except Exception as e:
        return {"date": trade_date, "data": [], "total": 0, "error": str(e)}


def _day_time_bounds(day_text: str) -> tuple[str, str]:
    day = date.fromisoformat(str(day_text)[:10])
    return f"{day.isoformat()} 00:00:00", f"{(day + timedelta(days=1)).isoformat()} 00:00:00"


@router.get("/hot-data/capital-flow-realtime")
def capital_flow_realtime(stock_code: str = Query()):
    try:
        code = stock_code.strip().zfill(6)
        qmt_refresh = {"status": "skipped"}
        qmt_rows = []
        if _is_monitor_trading_time():
            qmt_refresh = _portfolio_refresh_qmt_min_flow([code], force=True)
        try:
            today_text = datetime.now().strftime("%Y-%m-%d")
            day_start, day_end = _day_time_bounds(today_text)
            qmt_rows = _read_sql(
                """
                SELECT stock_code, trade_time, main_net_inflow, max_net_inflow,
                       lg_net_inflow, mid_net_inflow, sm_net_inflow, data_source, source_time
                FROM sm_stock_capital_flow_min
                WHERE stock_code = :code
                  AND trade_date = :trade_date
                  AND trade_time >= :day_start
                  AND trade_time < :day_end
                ORDER BY trade_time
                """,
                {"code": code, "trade_date": today_text, "day_start": day_start, "day_end": day_end},
            )
        except Exception:
            qmt_rows = []
        if qmt_rows:
            records = []
            for row in qmt_rows:
                item = dict(row)
                item["trade_time"] = str(item.get("trade_time") or "")[:19]
                records.append(item)
            latest = dict(records[-1])
            latest_source_time = latest.get("source_time")
            if not latest_source_time and latest.get("data_source") != "east_push2delay":
                latest_source_time = latest.get("trade_time")
            age_seconds = _portfolio_time_age_seconds(latest_source_time)
            latest["flow_age_seconds"] = age_seconds
            latest["flow_status"] = (
                "fresh"
                if age_seconds is not None and 0 <= age_seconds <= PORTFOLIO_FLOW_FRESH_SECONDS
                else "stale"
            )
            return {
                "stock_code": code,
                "data": records,
                "latest": latest,
                "total": len(records),
                "source": "qmt_min_flow",
                "refresh": qmt_refresh,
                "flow_status": latest["flow_status"],
                "flow_age_seconds": age_seconds,
            }

        from adata.stock.market.capital_flow.stock_capital_flow import StockCapitalFlow
        cf = StockCapitalFlow()
        df = cf.get_capital_flow_min(stock_code=code)
        if df is None or df.empty:
            return {"stock_code": code, "data": [], "latest": None, "total": 0, "source": "adata", "refresh": qmt_refresh}
        import numpy as np
        df = df.replace({np.nan: None, pd.NaT: None})
        latest = df.iloc[-1].to_dict()
        latest["trade_time"] = str(latest["trade_time"])
        latest["flow_age_seconds"] = _portfolio_time_age_seconds(latest.get("trade_time"))
        latest["flow_status"] = "fresh" if latest["flow_age_seconds"] is not None and 0 <= latest["flow_age_seconds"] <= PORTFOLIO_FLOW_FRESH_SECONDS else "stale"
        records = df.to_dict(orient="records")
        for r in records:
            r["trade_time"] = str(r["trade_time"])
        return {"stock_code": code, "data": records, "latest": latest, "total": len(records), "source": "adata", "refresh": qmt_refresh, "flow_status": latest["flow_status"], "flow_age_seconds": latest["flow_age_seconds"]}
    except Exception as e:
        return {"stock_code": stock_code, "data": [], "latest": None, "total": 0, "error": str(e)}


@router.get("/hot-data/concept-stocks")
def concept_stocks(concept_code: str = Query(), trade_date: str = Query(default_factory=lambda: date.today().isoformat())):
    """Join the requested session's quotes to the exact provider board."""
    try:
        selected = date.fromisoformat(trade_date)
        params = {"code": concept_code}
        if concept_code.startswith("BK"):
            members = _read_sql("""
                SELECT /*+ MAX_EXECUTION_TIME(4000) */ stock_code, MAX(short_name) AS short_name
                FROM si_concept_constituent_east WHERE concept_code=:code
                GROUP BY stock_code LIMIT 7001
            """, params)
        else:
            members = _read_sql("""
                SELECT /*+ MAX_EXECUTION_TIME(4000) */ stock_code, MAX(short_name) AS short_name
                FROM si_concept_constituent_ths
                WHERE query_type IN ('index_code','concept_code','industry_code') AND query_key=:code
                GROUP BY stock_code LIMIT 7001
            """, params)
        if len(members) > 7000:
            raise ValueError("concept constituent scope exceeds limit")
        if members:
            bindings = {f"stock_{i}": member["stock_code"] for i, member in enumerate(members)}
            codes = ",".join(f":{key}" for key in bindings)
            quotes = _read_sql(f"""
                SELECT /*+ MAX_EXECUTION_TIME(8000) INDEX(sm_stock_kline idx_date_ktype) */ stock_code, close AS price,
                       COALESCE(change_pct, ROUND(100 * (close - pre_close) / NULLIF(pre_close, 0), 2)) AS change_pct
                FROM sm_stock_kline WHERE stock_code IN ({codes})
                  AND trade_date=:selected AND k_type=1 AND adjust_type=0
            """, {**bindings, "selected": selected})
            prices = {row["stock_code"]: row for row in quotes}
            if selected == date.today() and _is_monitor_trading_time():
                live = _read_sql(f"""
                    SELECT /*+ MAX_EXECUTION_TIME(4000) */ stock_code, price, change_pct
                    FROM sm_stock_current WHERE stock_code IN ({codes})
                      AND snapshot_at >= :selected AND snapshot_at < :next_day
                      AND snapshot_at >= NOW() - INTERVAL 2 MINUTE
                """, {**bindings, "selected": selected, "next_day": selected + timedelta(days=1)})
                prices.update((row["stock_code"], row) for row in live if row["price"] is not None)
            for member in members:
                quote = prices.get(member["stock_code"], {})
                member["price"] = quote.get("price")
                member["change_pct"] = quote.get("change_pct")
            members.sort(key=lambda row: (row["change_pct"] is None, -(row["change_pct"] or 0), row["stock_code"]))
        return {"concept_code": concept_code, "date": trade_date, "data": members,
                "total": len(members), "membership_scope": "latest_catalog"}
    except (SQLAlchemyError, ValueError, RuntimeError) as exc:
        _record_fallback("concept_stocks", exc)
        return {"concept_code": concept_code, "date": trade_date, "data": [], "total": 0,
                "error": "成分股或所选交易日行情读取失败"}


def _safe_float(value):
    if value is None or value == "":
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    if pd.isna(out):
        return None
    return out


def _aggregate_concept_multi_day_rows(rows: list[dict], days: int) -> list[dict]:
    grouped: dict[tuple[str, str, int], dict] = {}
    for row in rows:
        concept_code = str(row.get("concept_code") or "").strip()
        if not concept_code:
            continue
        concept_name = str(row.get("concept_name") or "").strip()
        plate_type = int(row.get("plate_type") or 0)
        snapshot_date = str(row.get("snapshot_date") or "")[:10]
        key = (concept_code, concept_name, plate_type)
        item = grouped.setdefault(key, {
            "concept_code": concept_code,
            "concept_name": concept_name,
            "plate_type": plate_type,
            "appear_dates": set(),
            "rank_sum": 0.0,
            "rank_count": 0,
            "best_rank": None,
            "change_sum": 0.0,
            "change_count": 0,
            "hot_sum": 0.0,
            "hot_count": 0,
            "last_snapshot_date": "",
            "last_rank": None,
            "last_change_pct": None,
            "last_hot_value": None,
        })
        if snapshot_date:
            item["appear_dates"].add(snapshot_date)

        rank_val = _safe_float(row.get("rank"))
        if rank_val is not None:
            item["rank_sum"] += rank_val
            item["rank_count"] += 1
            item["best_rank"] = rank_val if item["best_rank"] is None else min(item["best_rank"], rank_val)

        change_val = _safe_float(row.get("change_pct"))
        if change_val is not None:
            item["change_sum"] += change_val
            item["change_count"] += 1

        hot_val = _safe_float(row.get("hot_value"))
        if hot_val is not None:
            item["hot_sum"] += hot_val
            item["hot_count"] += 1

        if snapshot_date >= item["last_snapshot_date"]:
            item["last_snapshot_date"] = snapshot_date
            item["last_rank"] = rank_val
            item["last_change_pct"] = change_val
            item["last_hot_value"] = hot_val

    result = []
    for item in grouped.values():
        appear_days = len(item["appear_dates"])
        avg_rank = (item["rank_sum"] / item["rank_count"]) if item["rank_count"] else None
        avg_change_pct = (item["change_sum"] / item["change_count"]) if item["change_count"] else None
        avg_hot_value = (item["hot_sum"] / item["hot_count"]) if item["hot_count"] else None
        result.append({
            "concept_code": item["concept_code"],
            "concept_name": item["concept_name"],
            "plate_type": item["plate_type"],
            "appear_days": appear_days,
            "appear_pct": round(appear_days / max(days, 1) * 100, 1),
            "avg_rank": round(avg_rank, 2) if avg_rank is not None else None,
            "best_rank": round(item["best_rank"], 2) if item["best_rank"] is not None else None,
            "avg_change_pct": round(avg_change_pct, 2) if avg_change_pct is not None else None,
            "avg_hot_value": round(avg_hot_value, 2) if avg_hot_value is not None else None,
            "last_rank": round(item["last_rank"], 2) if item["last_rank"] is not None else None,
            "last_change_pct": round(item["last_change_pct"], 2) if item["last_change_pct"] is not None else None,
            "last_hot_value": round(item["last_hot_value"], 2) if item["last_hot_value"] is not None else None,
        })

    result.sort(key=lambda row: (-int(row["appear_days"]), float(row["avg_rank"]) if row["avg_rank"] is not None else 1e15))
    return result


@router.get("/hot-data/concept-multi-day")
def concept_multi_day(stat_date: str = Query(default_factory=lambda: date.today().isoformat()), days: int = 3, plate_type: int = 0):
    """近N天热门概念/行业聚合"""
    try:
        is_fallback = False
        if days <= 1:
            rows = _read_sql(
                "SELECT * FROM st_hot_concept_ths_daily WHERE snapshot_date = :d" +
                (" AND plate_type = :p" if plate_type > 0 else "") + " ORDER BY plate_type, `rank`",
                {"d": stat_date, "p": plate_type} if plate_type > 0 else {"d": stat_date}
            )
            if not rows:
                fb = _fallback_date("st_hot_concept_ths_daily", "snapshot_date", stat_date)
                if fb != stat_date:
                    rows = _read_sql(
                        "SELECT * FROM st_hot_concept_ths_daily WHERE snapshot_date = :d" +
                        (" AND plate_type = :p" if plate_type > 0 else "") + " ORDER BY plate_type, `rank`",
                        {"d": fb, "p": plate_type} if plate_type > 0 else {"d": fb}
                    )
                    stat_date = fb
                    is_fallback = True
            resp = {"date": stat_date, "days": 1, "data": rows, "total": len(rows)}
            if is_fallback:
                resp["fallback"] = True
            return resp

        from datetime import timedelta, datetime
        dt = datetime.strptime(stat_date, "%Y-%m-%d")
        dates = [(dt - timedelta(days=i)).strftime("%Y-%m-%d") for i in range(days)]

        all_rows = []
        for d in dates:
            params = {"d": d}
            plate_sql = ""
            if plate_type > 0:
                plate_sql = " AND plate_type = :p"
                params["p"] = plate_type
            batch = _read_sql(
                f"SELECT snapshot_date, plate_type, `rank`, concept_code, concept_name, change_pct, hot_value, hot_tag FROM st_hot_concept_ths_daily WHERE snapshot_date = :d{plate_sql}",
                params
            )
            all_rows.extend(batch)

        if not all_rows:
            fb = _fallback_date("st_hot_concept_ths_daily", "snapshot_date", stat_date)
            if fb != stat_date:
                from datetime import timedelta as _td, datetime as _dt
                fb_dt = _dt.strptime(fb, "%Y-%m-%d")
                fb_dates = [(fb_dt - _td(days=i)).strftime("%Y-%m-%d") for i in range(days)]
                for d in fb_dates:
                    params = {"d": d}
                    plate_sql = ""
                    if plate_type > 0:
                        plate_sql = " AND plate_type = :p"
                        params["p"] = plate_type
                    batch = _read_sql(
                        f"SELECT snapshot_date, plate_type, `rank`, concept_code, concept_name, change_pct, hot_value, hot_tag FROM st_hot_concept_ths_daily WHERE snapshot_date = :d{plate_sql}",
                        params
                    )
                    all_rows.extend(batch)
                if all_rows:
                    stat_date = fb
                    is_fallback = True
            if not all_rows:
                return {"date": stat_date, "days": days, "data": [], "total": 0}

        result = _aggregate_concept_multi_day_rows(all_rows, days)

        resp = {"date": stat_date, "days": days, "data": result, "total": len(result)}
        if is_fallback:
            resp["fallback"] = True
        return resp
    except Exception as e:
        return {"date": stat_date, "days": days, "data": [], "total": 0, "error": str(e)}


def _fetch_cls_news(client, pages=2):
    import re as _re
    items = []
    last_time = int(_time.time())
    for _ in range(pages):
        r = client.get(
            "https://www.cls.cn/api/cache",
            params={"rn": 50, "lastTime": last_time, "name": "telegraph"},
            timeout=NEWS_REQUEST_TIMEOUT_SECONDS,
        )
        r.raise_for_status()
        payload = r.json()
        if payload.get("errno") not in (None, 0, "0"):
            raise RuntimeError(f"CLS telegraph API error: {payload.get('errno')}")
        roll_data = (payload.get("data") or {}).get("roll_data") or []
        if not roll_data:
            break
        for it in roll_data:
            stocks = it.get("stock_list") or []
            stock_info = [{"name": s.get("stock_name", ""), "code": s.get("stock_code", "")} for s in stocks[:10] if s.get("stock_name")]
            content = it.get("content") or it.get("brief") or ""
            content_clean = _re.sub(r"<[^>]+>", "", content)
            ts = it.get("ctime") or it.get("modified_time")
            dt_obj = None
            time_str = ""
            if ts:
                from datetime import datetime as _dt
                try:
                    dt_obj = _dt.fromtimestamp(int(ts))
                    time_str = dt_obj.strftime("%Y-%m-%d %H:%M:%S")
                except Exception:
                    time_str = str(ts)
            subjects = it.get("subjects") or []
            items.append({
                "source": "cls",
                "source_id": str(it.get("id") or ""),
                "title": it.get("title") or "",
                "content": content_clean[:800],
                "time": time_str,
                "publish_time": dt_obj,
                "level": it.get("level") or "C",
                "subjects": [{"name": s.get("subject_name", "")} for s in subjects[:5]],
                "stocks": stock_info,
                "reading_num": it.get("reading_num") or 0,
                "is_top": bool(it.get("is_top")),
                "jpush": bool(it.get("jpush")),
                "bold": bool(it.get("bold")),
                "author": it.get("author") or "",
            })
        last_time = roll_data[-1].get("ctime") or 0
        if not last_time:
            break
    return items


def _fetch_eastmoney_news(client, pages=1):
    items = []
    for page in range(1, pages + 1):
        url = f"https://np-listapi.eastmoney.com/comm/web/getFastNewsList?client=web&biz=web_724&fastColumn=102&sortEnd=&pageSize=20&page={page}&req_trace=1"
        r = client.get(url, timeout=NEWS_REQUEST_TIMEOUT_SECONDS)
        r.raise_for_status()
        fl = (r.json().get("data") or {}).get("fastNewsList") or []
        if not fl:
            break
        for it in fl:
            ts_str = it.get("showTime") or ""
            dt_obj = None
            if ts_str:
                from datetime import datetime as _dt
                try:
                    dt_obj = _dt.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
                except Exception as exc:
                    _record_fallback('_fetch_eastmoney_news:1686', exc)
            stock_raw = it.get("stockList") or []
            stock_info = []
            for s in stock_raw:
                if isinstance(s, str) and "." in s:
                    parts = s.split(".")
                    if len(parts) == 2:
                        stock_info.append({"name": "", "code": parts[1]})
            items.append({
                "source": "eastmoney",
                "source_id": str(it.get("code") or ""),
                "title": it.get("title") or "",
                "content": it.get("summary") or "",
                "time": ts_str,
                "publish_time": dt_obj,
                "level": "C",
                "subjects": [],
                "stocks": stock_info,
                "reading_num": 0,
                "is_top": False,
                "jpush": False,
                "bold": False,
                "author": "东方财富",
            })
    return items


def _fetch_sina_news(client, pages=1):
    items = []
    for page in range(1, pages + 1):
        url = f"https://zhibo.sina.com.cn/api/zhibo/feed?page={page}&page_size=20&zhibo_id=152&tag_id=0&type=0"
        r = client.get(url, timeout=NEWS_REQUEST_TIMEOUT_SECONDS)
        r.raise_for_status()
        feed = (r.json().get("result") or {}).get("data") or {}
        lst = (feed.get("feed") or {}).get("list") or []
        if not lst:
            break
        for it in lst:
            ts_str = it.get("create_time") or ""
            dt_obj = None
            if ts_str:
                from datetime import datetime as _dt
                try:
                    dt_obj = _dt.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
                except Exception as exc:
                    _record_fallback('_fetch_sina_news:1731', exc)
            tag_list = it.get("tag") or []
            subjects = [{"name": t.get("name", "")} for t in tag_list if t.get("name")]
            stock_info = []
            ext_raw = it.get("ext") or ""
            if ext_raw:
                import json as _json
                try:
                    ext = _json.loads(ext_raw) if isinstance(ext_raw, str) else ext_raw
                    for s in (ext.get("stocks") or []):
                        if isinstance(s, dict) and s.get("symbol"):
                            stock_info.append({"name": s.get("key", ""), "code": s.get("symbol", "")})
                except Exception as exc:
                    _record_fallback('_fetch_sina_news:1744', exc)
            items.append({
                "source": "sina",
                "source_id": str(it.get("id") or ""),
                "title": "",
                "content": it.get("rich_text") or "",
                "time": ts_str,
                "publish_time": dt_obj,
                "level": "C",
                "subjects": subjects,
                "stocks": stock_info,
                "reading_num": 0,
                "is_top": bool(it.get("top_value")),
                "jpush": False,
                "bold": False,
                "author": "新浪财经",
            })
    return items


def _calc_importance(it: dict) -> int:
    score = 0
    if it.get("level") in ("A", "B"):
        score += 3 if it["level"] == "A" else 2
    if it.get("jpush"):
        score += 2
    if it.get("is_top"):
        score += 1
    if it.get("bold"):
        score += 1
    rn = it.get("reading_num") or 0
    if rn >= 50000:
        score += 2
    elif rn >= 10000:
        score += 1
    text_to_check = ((it.get("title") or "") + (it.get("content") or "")).lower()
    for kw in IMPORTANT_KEYWORDS:
        if kw.lower() in text_to_check:
            score += 1
            break
    if it.get("stocks"):
        score += 1
    return score


IMPORTANT_KEYWORDS = [
    "央行", "降息", "加息", "降准", "LPR", "MLF", "逆回购",
    "中美", "关税", "贸易", "制裁",
    "国务院", "证监会", "发改委", "财政部", "工信部",
    "GDP", "CPI", "PPI", "PMI", "社融", "M2",
    "战争", "冲突", "封锁", "军事",
    "涨停", "跌停", "熔断",
    "退市", "ST", "暴雷", "违约",
    "利率", "汇率", "外汇",
    "重大", "突发", "紧急",
]


_NEWS_SOURCES = frozenset({"all", "cls", "eastmoney", "sina"})


def _decode_news_collection(value) -> list:
    if isinstance(value, list):
        return value
    if not value:
        return []
    try:
        decoded = json.loads(str(value))
    except (TypeError, ValueError, json.JSONDecodeError):
        return []
    return decoded if isinstance(decoded, list) else []


def _persisted_news_rows(source: str, limit: int) -> list[dict]:
    """Read news already published by the scheduler; never crawl or write."""

    normalized_source = str(source or "all").strip().lower()
    if normalized_source not in _NEWS_SOURCES:
        raise ValueError("unsupported news source")
    safe_limit = min(max(1, int(limit)), 500)
    params = {"limit": safe_limit}
    source_clause = ""
    if normalized_source != "all":
        source_clause = " WHERE source=:source"
        params["source"] = normalized_source
    rows = _read_sql(
        "SELECT source, source_id, title, content, publish_time, level, "
        "stocks, subjects, reading_num, is_top, jpush "
        f"FROM st_news_flash{source_clause} "
        "ORDER BY publish_time DESC, id DESC LIMIT :limit",
        params,
    )
    result: list[dict] = []
    for persisted in rows:
        item = dict(persisted)
        item["stocks"] = _decode_news_collection(item.get("stocks"))
        item["subjects"] = _decode_news_collection(item.get("subjects"))
        item["sources"] = [str(item.get("source") or "")]
        published_at = item.pop("publish_time", None)
        item["time"] = str(published_at or "")[:19]
        item["is_top"] = bool(item.get("is_top"))
        item["jpush"] = bool(item.get("jpush"))
        item["bold"] = False
        item["importance_score"] = _calc_importance(item)
        result.append(item)
    return result


@router.get("/hot-data/news-flash")
def news_flash(
    rn: int = Query(default=200),
    pages: int = Query(default=3, ge=1, le=5),
    source: str = Query(default="all"),
):
    """只读返回调度器已落库的多源快讯。"""
    try:
        safe_source = source if isinstance(source, str) else "all"
        safe_limit = rn if isinstance(rn, int) else 200
        result = _persisted_news_rows(safe_source, safe_limit)
        return {"data": result, "total": len(result), "read_only": True}
    except Exception as e:
        return {"data": [], "total": 0, "error": str(e)}


@router.get("/hot-data/news-important")
def news_important(pages: int = Query(default=2, ge=1, le=5)):
    """只读返回调度器已落库的重要快讯。"""
    try:
        important = [
            item
            for item in _persisted_news_rows("all", 500)
            if int(item.get("importance_score") or 0) >= 2
        ]
        return {"data": important, "total": len(important)}
    except Exception as e:
        return {"data": [], "total": 0, "error": str(e)}


@router.get("/hot-data/intraday-alert-feed")
def intraday_alert_feed(
    trade_date: str = Query(default=""),
    limit: int = Query(default=30, ge=1, le=100),
):
    """Read-only projection of the event-driven intraday broadcast ledger."""

    try:
        selected_date = str(trade_date or "")[:10]
        if not selected_date:
            row = _read_sql(
                "SELECT MAX(trade_date) AS trade_date "
                "FROM sm_intraday_alert_observation",
                {},
            )
            selected_date = (
                str(row[0].get("trade_date"))[:10]
                if row and row[0].get("trade_date")
                else date.today().isoformat()
            )
        observations = _read_sql(
            """
            SELECT observation_id, trade_date, source_snapshot_at, observed_at,
                   session_minute, source_provider, expected_count, observed_count,
                   coverage, median_return_pct, equal_weight_return_pct,
                   positive_breadth_pct, total_amount, amount_delta,
                   sector_json, benchmark_json, key_stock_json, quality_status
            FROM sm_intraday_alert_observation
            WHERE trade_date=:trade_date
            ORDER BY observed_at DESC LIMIT 20
            """,
            {"trade_date": selected_date},
        )
        states = _read_sql(
            """
            SELECT event_key, event_type, subject_code, subject_name, direction,
                   state, severity, hit_count, miss_count, first_seen_at,
                   last_seen_at, last_sent_state, last_sent_at, evidence_json
            FROM st_intraday_alert_state
            WHERE trade_date=:trade_date
            ORDER BY last_seen_at DESC LIMIT :row_limit
            """,
            {"trade_date": selected_date, "row_limit": limit},
        )
        outbox = _read_sql(
            """
            SELECT outbox_id, event_key, transition_name, state, mode, status,
                   content_markdown, attempts, created_at, sent_at, error_message, evidence_json
            FROM st_intraday_alert_outbox
            WHERE trade_date=:trade_date
            ORDER BY created_at DESC LIMIT :row_limit
            """,
            {"trade_date": selected_date, "row_limit": limit},
        )
        for row in outbox:
            try:
                audit = json.loads(row.pop("evidence_json", None) or "{}")
            except (TypeError, ValueError):
                audit = {}
            if audit.get("schema_version") == "probiga.intraday-research.v1":
                row["research_status"] = row["status"]
                row["research_progress"] = {key: (audit.get("analysis") or {}).get(key)
                    for key in ("completed_units", "total_units", "current_unit", "last_progress_at")}
                row["formed"] = ((audit.get("research") or {}).get("status") == "COMPLETE"
                                  and row["status"] in {"SHADOW", "PENDING", "SENDING", "SENT", "FAILED"})
                if not row["formed"]:
                    row["content_markdown"] = ""
            else:
                # Preserve historical ledger metadata without presenting old
                # fixed prose as a newly verified dual-model research artifact.
                row.update(formed=False, research_status="LEGACY_UNVERIFIED", content_markdown="")
        for row in observations:
            for field in ("sector_json", "benchmark_json", "key_stock_json"):
                try:
                    row[field] = json.loads(row.get(field) or "{}")
                except (TypeError, ValueError, json.JSONDecodeError):
                    row[field] = {}
        for row in states:
            try:
                row["evidence_json"] = json.loads(row.get("evidence_json") or "{}")
            except (TypeError, ValueError, json.JSONDecodeError):
                row["evidence_json"] = {}
        return {
            "date": selected_date,
            "latest": observations[0] if observations else None,
            "observations": observations,
            "states": states,
            "outbox": outbox,
            "read_only": True,
        }
    except Exception as exc:
        return {
            "date": trade_date,
            "latest": None,
            "observations": [],
            "states": [],
            "outbox": [],
            "read_only": True,
            "error": str(exc),
        }


@router.post("/hot-data/news-flash/refresh")
def refresh_news_flash():
    """Queue the fixed realtime news task; the API process never crawls."""

    result = launch_registered_manual_task(
        get_engine(),
        task_type="news_sync",
        expected_script_path="tools/sync_news_formal.py",
        script_args="--pages 2 --json",
        root=_ROOT,
    )
    return {
        **result,
        "message": (
            "资讯同步任务已提交后台执行"
            if result.get("accepted")
            else str(result.get("error") or result.get("status") or "提交失败")
        ),
    }


@router.get("/hot-data/news-history")
def news_history(source: str = Query(default=""), limit: int = Query(default=200)):
    """查询历史快讯（从数据库）"""
    try:
        if source and source != "all":
            rows = _read_sql(
                "SELECT source, source_id, title, content, publish_time, level, stocks, subjects, reading_num, is_top, jpush "
                "FROM st_news_flash WHERE source = :s ORDER BY publish_time DESC LIMIT :n",
                {"s": source, "n": min(limit, 500)}
            )
        else:
            rows = _read_sql(
                "SELECT source, source_id, title, content, publish_time, level, stocks, subjects, reading_num, is_top, jpush "
                "FROM st_news_flash ORDER BY publish_time DESC LIMIT :n",
                {"n": min(limit, 500)}
            )
        for r in rows:
            r["sources"] = [r.get("source", "")]
        return {"data": rows, "total": len(rows)}
    except Exception as e:
        return {"data": [], "total": 0, "error": str(e)}


@router.get("/hot-data/stock-notices")
def stock_notices(
    stock_code: str = Query(default=""),
    limit: int = Query(default=50),
    include_future: bool = Query(default=False),
):
    """查询个股公告（si_notice_eastmoney）"""
    try:
        future_clause = "" if include_future else " AND notice_date <= CURDATE()"
        try:
            limit_n = min(max(1, int(limit)), 200)
        except Exception:
            limit_n = 50
        if stock_code.strip():
            rows = _read_sql(
                "SELECT stock_code, notice_date, title, column_name, display_time, detail_url "
                f"FROM si_notice_eastmoney WHERE stock_code = :c AND association_validated = 1{future_clause} "
                "ORDER BY notice_date DESC LIMIT :n",
                {"c": stock_code.strip().zfill(6), "n": limit_n}
            )
        else:
            rows = _read_sql(
                "SELECT stock_code, notice_date, title, column_name, display_time, detail_url "
                f"FROM si_notice_eastmoney WHERE association_validated = 1{future_clause} ORDER BY notice_date DESC LIMIT :n",
                {"n": limit_n}
            )
        return {"data": rows, "total": len(rows), "include_future": bool(include_future)}
    except Exception as e:
        return {"data": [], "total": 0, "error": str(e)}


def _compute_indicators(codes: list, td: str) -> dict:
    """批量计算MACD(EMA)+KDJ+MA，返回 {code: {ema12,ema26,dif,dea,hist,k,d,j,ma5,ma10,ma20}}"""
    if not codes:
        return {}
    import math as _math
    engine = get_engine()
    placeholders = ",".join([f":c{i}" for i in range(len(codes))])
    params = {f"c{i}": c for i, c in enumerate(codes)}
    params["d"] = td

    sql = f"""
        SELECT stock_code, trade_date, close, high, low FROM sm_stock_kline
        WHERE stock_code IN ({placeholders}) AND k_type=1 AND adjust_type=0
          AND trade_date BETWEEN DATE_SUB(:d, INTERVAL 80 DAY) AND :d
        ORDER BY stock_code, trade_date
    """
    rows = _read_sql(sql, params)
    by_code = {}
    for r in rows:
        code = str(r["stock_code"])
        by_code.setdefault(code, []).append((str(r["trade_date"]), float(r["close"] or 0), float(r["high"] or 0), float(r["low"] or 0)))

    result = {}
    ema12_k = 2.0 / 13.0
    ema26_k = 2.0 / 27.0
    dea_k = 2.0 / 10.0

    for code, series in by_code.items():
        if len(series) < 26:
            continue
        closes = [s[1] for s in series]
        highs = [s[2] for s in series]
        lows = [s[3] for s in series]
        dates = [s[0] for s in series]

        # Find index of td
        try:
            tdi = dates.index(td)
        except ValueError:
            continue
        if tdi < 26:
            continue

        # EMA12, EMA26
        ema12 = closes[0]
        ema26 = closes[0]
        ema12_prev = ema12
        ema26_prev = ema26
        dea_vals = []
        for i in range(1, tdi + 1):
            ema12 = closes[i] * ema12_k + ema12_prev * (1 - ema12_k)
            ema26 = closes[i] * ema26_k + ema26_prev * (1 - ema26_k)
            ema12_prev = ema12
            ema26_prev = ema26
            dif = ema12 - ema26
            if i == 25:
                dea = dif
            elif i > 25:
                dea = dif * dea_k + dea_vals[-1] * (1 - dea_k)
            else:
                continue
            dea_vals.append(dea)

        dif_now = ema12 - ema26
        dea_now = dea_vals[-1] if dea_vals else dif_now
        hist_now = (dif_now - dea_now) * 2

        # MACD金叉: DIF上穿DEA(前一日DIF<DEA, 今日DIF>DEA)
        if tdi >= 27 and len(dea_vals) >= 2:
            dif_prev = closes[tdi - 1]  # approximate with previous dif
            # recompute prev dif
            ema12_p = closes[0]
            ema26_p = closes[0]
            for i in range(1, tdi):
                ema12_p = closes[i] * ema12_k + ema12_p * (1 - ema12_k)
                ema26_p = closes[i] * ema26_k + ema26_p * (1 - ema26_k)
            dif_prev = ema12_p - ema26_p
            dea_prev = dea_vals[-2] if len(dea_vals) >= 2 else dea_vals[-1]
            golden_cross = dif_prev <= dea_prev and dif_now > dea_now
        else:
            golden_cross = dif_now > dea_now

        # KDJ (9,3,3): compute RSV, then K/D/J with EMA-style smoothing
        kdj_n = 9
        if tdi >= kdj_n:
            rsv_list = []
            for j in range(max(0, tdi - 20), tdi + 1):
                h9j = max(highs[max(0, j - kdj_n + 1):j + 1])
                l9j = min(lows[max(0, j - kdj_n + 1):j + 1])
                rsv_j = (closes[j] - l9j) / (h9j - l9j) * 100 if h9j > l9j else 50.0
                rsv_list.append(rsv_j)
            k_vals = [50.0]
            d_vals = [50.0]
            for rsv_j in rsv_list:
                k_vals.append(2.0/3 * k_vals[-1] + 1.0/3 * rsv_j)
                d_vals.append(2.0/3 * d_vals[-1] + 1.0/3 * k_vals[-1])
            k_val = round(k_vals[-1], 1)
            d_val = round(d_vals[-1], 1)
            j_val = round(3 * k_val - 2 * d_val, 1)
        else:
            k_val = 50.0
            d_val = 50.0
            j_val = 50.0

        # MA5, MA10, MA20
        ma5 = sum(closes[max(0, tdi - 4):tdi + 1]) / min(5, tdi + 1)
        ma10 = sum(closes[max(0, tdi - 9):tdi + 1]) / min(10, tdi + 1)
        ma20 = sum(closes[max(0, tdi - 19):tdi + 1]) / min(20, tdi + 1)

        result[code] = {
            "ema12": round(ema12, 2), "ema26": round(ema26, 2),
            "dif": round(dif_now, 2), "dea": round(dea_now, 2),
            "hist": round(hist_now, 2), "golden_cross": golden_cross,
            "k": round(k_val, 1), "d": round(d_val, 1), "j": round(j_val, 1),
            "ma5": round(ma5, 2), "ma10": round(ma10, 2), "ma20": round(ma20, 2),
            "close": closes[tdi],
        }
    return result


def _latest_date(table: str, col: str = "trade_date") -> str:
    cache_key = f"latest_date_{table}_{col}"
    cached = _cache_get(cache_key, ttl_seconds=300)
    if cached is not None:
        return cached
    with _market_sentiment_key_lock(cache_key):
        cached = _cache_get(cache_key, ttl_seconds=300)
        if cached is not None:
            return cached
        try:
            if table == "sm_stock_capital_flow_daily" and col == "trade_date":
                # Loose index scan on uk_sm_stock_flow_business(stock_code, trade_date) avoids full-table scan.
                sql = (
                    "SELECT MAX(md) AS md FROM ("
                    "SELECT MAX(`trade_date`) AS md FROM `sm_stock_capital_flow_daily` GROUP BY `stock_code`"
                    ") t"
                )
            else:
                sql = f"SELECT MAX({quote_identifier(col)}) AS md FROM {quote_identifier(table)}"
            rows = _read_sql(sql, {})
            if rows and rows[0].get("md"):
                result = str(rows[0]["md"])
                _cache_set(cache_key, result)
                return result
        except Exception as exc:
            logger.debug("failed to enrich live rank short names: %s", exc)
        return date.today().isoformat()


def _latest_date_not_after(table: str, requested: str, col: str = "trade_date") -> str:
    requested = str(requested or "").strip()[:10]
    if not requested:
        return _latest_date(table, col)
    cache_key = f"latest_date_not_after_{table}_{col}_{requested}"
    cached = _cache_get(cache_key, ttl_seconds=300)
    if cached is not None:
        return cached
    try:
        quoted_table = quote_identifier(table)
        quoted_col = quote_identifier(col)
        rows = _read_sql(
            f"SELECT {quoted_col} AS d FROM {quoted_table} WHERE {quoted_col} <= :d ORDER BY {quoted_col} DESC LIMIT 1",
            {"d": requested},
        )
        if rows and rows[0].get("d"):
            result = str(rows[0]["d"])
            _cache_set(cache_key, result)
            return result
    except Exception as exc:
        logger.debug("failed to enrich live rank quotes from Sina: %s", exc)
    return ""


def _latest_market_analysis_date(requested: str = "") -> str:
    """Return the latest available market date across snapshot and daily K-line."""
    requested = str(requested or "").strip()[:10]
    dates: list[str] = []
    for table in ("sm_stock_snapshot", "sm_stock_kline"):
        try:
            d = _latest_date_not_after(table, requested) if requested else _latest_date(table)
        except Exception:
            d = ""
        d = str(d or "")[:10]
        if d:
            dates.append(d)
    return max(dates) if dates else (requested or date.today().isoformat())


def _news_counts_for_codes(codes: list[str], trade_date: str) -> dict[str, int]:
    """Count recent news mentions with one query instead of one query per code."""
    normalized = list(dict.fromkeys(
        str(code or "").strip().zfill(6)
        for code in codes
        if str(code or "").strip()
    ))
    if not normalized:
        return {}
    rows = _read_sql(
        """
        SELECT stocks
        FROM st_news_flash
        WHERE publish_time >= DATE_SUB(:d, INTERVAL 3 DAY)
          AND publish_time < DATE_ADD(:d, INTERVAL 1 DAY)
          AND stocks IS NOT NULL
          AND stocks <> ''
        """,
        {"d": trade_date},
    )
    counts = {code: 0 for code in normalized}
    for row in rows:
        encoded_stocks = str(row.get("stocks") or "")
        for code in normalized:
            if code in encoded_stocks:
                counts[code] += 1
    return counts


@router.get("/hot-data/screen-stocks")
def screen_stocks(
    mode: str = Query(default="lhb"),
    trade_date: str = Query(default_factory=lambda: date.today().isoformat()),
    top: int = Query(default=50, ge=1, le=200),
    min_change: float = Query(default=0, alias="min_chg"),
    max_change: float = Query(default=20, alias="max_chg"),
    min_turnover: float = Query(default=0, alias="min_tor"),
    min_main_flow: float = Query(default=1000000, alias="min_flow"),
    min_boards: int = Query(default=2, alias="min_b"),
    max_boards: int = Query(default=5, alias="max_b"),
    vol_boost: float = Query(default=1.2, alias="vboost"),
    max_from_low: float = Query(default=0.08, alias="max_dist"),
    low_lookback: int = Query(default=20, alias="lookback"),
    min_chg_trend: float = Query(default=-1, alias="min_trend"),
    limit_pct: float = Query(default=9.5, alias="limit"),
    trend_days: int = Query(default=5, alias="t_days", description="[trend_strong] 连续站上MA5最少天数"),
    ma_slope_min: float = Query(default=0.2, alias="slope", description="[trend_strong] MA20斜率下限%"),
    vol_ratio_min: float = Query(default=0.5, alias="vr_min", description="[trend_strong] 量比下限"),
    vol_ratio_max: float = Query(default=3.0, alias="vr_max", description="[trend_strong] 量比上限"),
    max_60d_gain: float = Query(default=200.0, alias="max_gain", description="[trend_strong] 60日最大涨幅%"),
    new_high_pct: float = Query(default=0.90, alias="nh_pct", description="[trend_strong] 距新高比例"),
):
    """选股策略筛选。

    ``trade_date`` is an as-of date: use the latest available data on or
    before the requested date and expose that fallback explicitly.  Older
    versions silently ignored the date picker and always used the global
    latest date, which made historical screening and reproducibility
    impossible.
    """

    requested_date = str(trade_date or "").strip()[:10]

    def screen_date(table: str) -> str:
        # An explicit as-of date must never fall forward to a newer data day.
        # If that table has no data on/before the requested date, keep the
        # empty date so the caller receives an unavailable/empty result.
        if requested_date:
            return _latest_date_not_after(table, requested_date)
        return _latest_date(table)

    try:
        if mode == "lhb":
            td = screen_date("st_a_list_daily")
            if not _read_sql(f"SELECT 1 FROM st_a_list_daily WHERE trade_date=:d LIMIT 1", {"d": td}):
                return {
                    "mode": mode,
                    "date": td,
                    "requested_date": requested_date,
                    "data_date": td,
                    "freshness": "unavailable" if not td else ("exact" if not requested_date or td == requested_date else "fallback"),
                    "data": [],
                    "total": 0,
                    "note": "龙虎榜无数据",
                }
            sql = """
                SELECT d.stock_code, COALESCE(NULLIF(d.short_name,''), c.short_name) AS short_name,
                       d.change_cpt AS change_pct, d.turnover_ratio,
                       d.a_net_amount, d.reason
                FROM st_a_list_daily d LEFT JOIN si_all_code c ON c.stock_code = d.stock_code
                WHERE d.trade_date = :d ORDER BY ABS(d.change_cpt) DESC LIMIT :lim
            """
            rows = _read_sql(sql, {"d": td, "lim": top})
            for row in rows:
                net = float(row.get("a_net_amount") or 0)
                row["lhb_direction"] = (
                    "NET_BUY" if net > 0 else ("NET_SELL" if net < 0 else "NEUTRAL")
                )
                row["lhb_direction_score"] = 100.0 if net > 0 else (0.0 if net < 0 else 50.0)
        elif mode == "flow":
            td = screen_date("sm_stock_capital_flow_daily")
            sql = """
                SELECT f.stock_code, c.short_name, f.main_net_inflow, f.max_net_inflow
                FROM sm_stock_capital_flow_daily f LEFT JOIN si_all_code c ON c.stock_code = f.stock_code
                WHERE f.trade_date = :d AND f.main_net_inflow >= :m
                ORDER BY f.main_net_inflow DESC LIMIT :lim
            """
            rows = _read_sql(sql, {"d": td, "m": min_main_flow, "lim": top})
        elif mode == "k_day":
            td = screen_date("sm_stock_kline")
            sql = """
                SELECT k.stock_code, COALESCE(NULLIF(k.short_name,''), c.short_name) AS short_name,
                       k.change_pct, k.turnover_ratio, k.close, k.amount
                FROM sm_stock_kline k
                LEFT JOIN si_all_code c ON k.stock_code = c.stock_code
                WHERE k.trade_date = :d AND k.k_type=1 AND k.adjust_type=0
                  AND k.change_pct >= :cmin AND k.change_pct <= :cmax
                  AND (k.turnover_ratio IS NULL OR k.turnover_ratio >= :tmin)
                ORDER BY k.change_pct DESC LIMIT :lim
            """
            rows = _read_sql(sql, {"d": td, "cmin": min_change, "cmax": max_change, "tmin": min_turnover, "lim": top})
        elif mode == "low_start":
            td = screen_date("sm_stock_kline")
            sql = f"""
                SELECT k.stock_code, COALESCE(NULLIF(k.short_name,''), c.short_name) AS short_name,
                       k.close, k.change_pct, k.turnover_ratio,
                       ROUND((k.close - hl.min_low_before) / NULLIF(hl.min_low_before, 0) * 100, 2) AS dist_from_low_pct,
                       ROUND(k.volume / NULLIF(hv.avg_vol_20_before, 0), 2) AS vol_ratio
                FROM sm_stock_kline k
                LEFT JOIN si_all_code c ON k.stock_code = c.stock_code
                INNER JOIN (SELECT k1.stock_code, MIN(k1.low) AS min_low_before
                    FROM sm_stock_kline k1 WHERE k1.k_type=1 AND k1.adjust_type=0
                      AND k1.trade_date < :d AND k1.trade_date >= DATE_SUB(:d, INTERVAL {low_lookback} DAY)
                    GROUP BY k1.stock_code) hl ON k.stock_code = hl.stock_code
                INNER JOIN (SELECT k2.stock_code, AVG(k2.volume) AS avg_vol_20_before
                    FROM sm_stock_kline k2 WHERE k2.k_type=1 AND k2.adjust_type=0
                      AND k2.trade_date < :d AND k2.trade_date >= DATE_SUB(:d, INTERVAL 20 DAY)
                    GROUP BY k2.stock_code) hv ON k.stock_code = hv.stock_code
                WHERE k.trade_date = :d AND k.k_type=1 AND k.adjust_type=0
                  AND k.change_pct >= :cmin AND k.change_pct <= :cmax
                  AND (k.close - hl.min_low_before) / NULLIF(hl.min_low_before, 0) <= :mxdist
                  AND k.volume >= :vboost * hv.avg_vol_20_before
                ORDER BY k.change_pct DESC LIMIT :lim
            """
            rows = _read_sql(sql, {"d": td, "cmin": min_change, "cmax": max_change,
                                   "mxdist": max_from_low, "vboost": vol_boost, "lim": top})
        elif mode == "trend":
            td = screen_date("sm_stock_kline")
            sql = """
                SELECT t.stock_code, COALESCE(NULLIF(t.short_name,''), c.short_name) AS short_name,
                       ROUND(t.close,2) AS close, t.change_pct, t.turnover_ratio,
                       ROUND(ma5.avg_c,2) AS ma5_c, ROUND(ma10.avg_c,2) AS ma10_c,
                       ROUND(ma20.avg_c,2) AS ma20_c,
                       ROUND((t.close / NULLIF(ma20.avg_c, 0) - 1) * 100, 2) AS ma_spread_pct
                FROM sm_stock_kline t
                LEFT JOIN si_all_code c ON t.stock_code = c.stock_code
                INNER JOIN (
                  SELECT stock_code, AVG(close) AS avg_c FROM sm_stock_kline
                  WHERE k_type=1 AND adjust_type=0 AND trade_date BETWEEN DATE_SUB(:d, INTERVAL 5 DAY) AND :d
                  GROUP BY stock_code
                ) ma5 ON t.stock_code = ma5.stock_code
                INNER JOIN (
                  SELECT stock_code, AVG(close) AS avg_c FROM sm_stock_kline
                  WHERE k_type=1 AND adjust_type=0 AND trade_date BETWEEN DATE_SUB(:d, INTERVAL 10 DAY) AND :d
                  GROUP BY stock_code
                ) ma10 ON t.stock_code = ma10.stock_code
                INNER JOIN (
                  SELECT stock_code, AVG(close) AS avg_c FROM sm_stock_kline
                  WHERE k_type=1 AND adjust_type=0 AND trade_date BETWEEN DATE_SUB(:d, INTERVAL 20 DAY) AND :d
                  GROUP BY stock_code
                ) ma20 ON t.stock_code = ma20.stock_code
                WHERE t.trade_date = :d AND t.k_type=1 AND t.adjust_type=0
                  AND t.stock_code REGEXP '^(00|30|60|68|92)[0-9]{4}$'
                  AND COALESCE(NULLIF(t.short_name,''), c.short_name) NOT LIKE '%ST%'
                  AND ma5.avg_c > ma10.avg_c AND ma10.avg_c > ma20.avg_c AND t.close > ma5.avg_c
                  AND t.change_pct >= :cmin
                ORDER BY ma_spread_pct DESC LIMIT :lim
            """
            rows = _read_sql(sql, {"d": td, "cmin": min_chg_trend, "lim": top})
        elif mode == "trend_strong":
            td = screen_date("sm_stock_kline")
            # 第一步: SQL筛选四线多头排列 + 基础过滤
            sql = """
                SELECT t.stock_code,
                       COALESCE(NULLIF(t.short_name,''), c.short_name) AS short_name,
                       ROUND(t.close, 2) AS close, t.change_pct, t.turnover_ratio,
                       ROUND(ma5.v, 2) AS ma5, ROUND(ma10.v, 2) AS ma10,
                       ROUND(ma20.v, 2) AS ma20, ROUND(ma60.v, 2) AS ma60
                FROM sm_stock_kline t
                LEFT JOIN si_all_code c ON t.stock_code = c.stock_code
                INNER JOIN (
                    SELECT stock_code, AVG(close) AS v FROM sm_stock_kline
                    WHERE k_type=1 AND adjust_type=0
                      AND trade_date <= :d AND trade_date > DATE_SUB(:d, INTERVAL 5 DAY)
                    GROUP BY stock_code HAVING COUNT(*) >= 4
                ) ma5 ON t.stock_code = ma5.stock_code
                INNER JOIN (
                    SELECT stock_code, AVG(close) AS v FROM sm_stock_kline
                    WHERE k_type=1 AND adjust_type=0
                      AND trade_date <= :d AND trade_date > DATE_SUB(:d, INTERVAL 10 DAY)
                    GROUP BY stock_code HAVING COUNT(*) >= 8
                ) ma10 ON t.stock_code = ma10.stock_code
                INNER JOIN (
                    SELECT stock_code, AVG(close) AS v FROM sm_stock_kline
                    WHERE k_type=1 AND adjust_type=0
                      AND trade_date <= :d AND trade_date > DATE_SUB(:d, INTERVAL 20 DAY)
                    GROUP BY stock_code HAVING COUNT(*) >= 14
                ) ma20 ON t.stock_code = ma20.stock_code
                INNER JOIN (
                    SELECT stock_code, AVG(close) AS v FROM sm_stock_kline
                    WHERE k_type=1 AND adjust_type=0
                      AND trade_date <= :d AND trade_date > DATE_SUB(:d, INTERVAL 60 DAY)
                    GROUP BY stock_code HAVING COUNT(*) >= 30
                ) ma60 ON t.stock_code = ma60.stock_code
                WHERE t.trade_date = :d AND t.k_type=1 AND t.adjust_type=0
                  AND t.stock_code REGEXP '^(00|30|60|68|92)[0-9]{4}$'
                  AND COALESCE(NULLIF(t.short_name,''), c.short_name) NOT LIKE '%%ST%%'
                  AND t.short_name NOT LIKE '%%ST%%'
                  AND ma5.v > ma10.v AND ma10.v > ma20.v AND ma20.v > ma60.v
                  AND t.close > ma5.v
                ORDER BY t.close / NULLIF(ma60.v, 0) DESC
                LIMIT :scan_lim
            """
            raw_rows = _read_sql(sql, {"d": td, "scan_lim": top})
            if not raw_rows:
                rows = []
            else:
                # 第二步: Python批量补算趋势指标
                codes = [str(r["stock_code"]).strip().zfill(6) for r in raw_rows if re.fullmatch(r"\d{6}", str(r["stock_code"]).strip().zfill(6))]
                ph, hist_params = _sql_in_params("ts", codes)
                hist_params["d"] = td
                hist_sql = f"""
                    SELECT stock_code, trade_date, close, high, low, volume
                    FROM sm_stock_kline
                    WHERE stock_code IN ({ph}) AND k_type=1 AND adjust_type=0
                      AND trade_date <= :d AND trade_date > DATE_SUB(:d, INTERVAL 80 DAY)
                    ORDER BY stock_code, trade_date DESC
                """
                hist = _read_sql(hist_sql, hist_params) if codes else []
                from collections import defaultdict
                code_hist = defaultdict(list)
                for h in hist:
                    code_hist[str(h["stock_code"]).strip().zfill(6)].append(h)

                rows = []
                for r in raw_rows:
                    code = str(r["stock_code"]).strip().zfill(6)
                    grp = code_hist.get(code, [])
                    if len(grp) < 20:
                        continue
                    closes = [float(x["close"] or 0) for x in grp]
                    highs = [float(x["high"] or 0) for x in grp]
                    volumes = [float(x["volume"] or 0) for x in grp]

                    # 连续站上MA5天数
                    above_ma5_days = 0
                    for i in range(min(len(closes), 60)):
                        win = closes[i:i + 5]
                        if len(win) < 5:
                            break
                        if closes[i] >= sum(win) / 5:
                            above_ma5_days += 1
                        else:
                            break

                    # 60日指标
                    lb = min(len(closes), 60)
                    high_60 = max(highs[:lb])
                    close_now = closes[0]
                    close_60ago = closes[lb - 1] if lb > 0 else close_now
                    gain_60d = (close_now - close_60ago) / close_60ago * 100 if close_60ago > 0 else 0
                    near_high_pct = close_now / high_60 if high_60 > 0 else 0

                    # 量比
                    vol_5 = sum(volumes[:5]) / min(5, len(volumes[:5])) if volumes[:5] else 0
                    vol_20 = sum(volumes[:20]) / min(20, len(volumes[:20])) if volumes[:20] else 0
                    vol_ratio = vol_5 / vol_20 if vol_20 > 0 else 0

                    # MA20斜率
                    ma20_now_v = sum(closes[:20]) / 20 if len(closes) >= 20 else 0
                    ma20_prev_v = sum(closes[10:30]) / 20 if len(closes) >= 30 else 0
                    ma20_slope = (ma20_now_v - ma20_prev_v) / ma20_prev_v * 100 if ma20_prev_v > 0 else 0

                    # 过滤
                    if above_ma5_days < trend_days:
                        continue
                    if ma20_slope < ma_slope_min:
                        continue
                    if near_high_pct < new_high_pct:
                        continue
                    if vol_ratio < vol_ratio_min or vol_ratio > vol_ratio_max:
                        continue
                    if gain_60d > max_60d_gain or gain_60d <= 0:
                        continue

                    r["above_ma5_days"] = above_ma5_days
                    r["gain_60d"] = round(gain_60d, 2)
                    r["near_high_pct"] = round(near_high_pct * 100, 1)
                    r["vol_ratio"] = round(vol_ratio, 2)
                    r["ma20_slope_pct"] = round(ma20_slope, 2)
                    r["high_60d"] = round(high_60, 2)
                    rows.append(r)

                rows.sort(key=lambda x: (-x["above_ma5_days"], -x["gain_60d"]))
                rows = rows[:top]
        elif mode == "ladder":
            td = screen_date("sm_stock_kline")
            # 第一步: 获取今日涨停股
            today_limit = _read_sql("""
                SELECT t.stock_code, COALESCE(NULLIF(t.short_name,''), c.short_name) AS short_name,
                       ROUND(t.close,2) AS close, t.change_pct, t.turnover_ratio
                FROM sm_stock_kline t
                LEFT JOIN si_all_code c ON t.stock_code = c.stock_code
                WHERE t.trade_date = :d AND t.k_type=1 AND t.adjust_type=0
                  AND t.stock_code REGEXP '^(00|30|60|68|92)[0-9]{4}$'
                  AND t.change_pct >= 4.5
            """, {"d": td})
            tolerance = max(0.8, min(1.0, float(limit_pct) / 10.0))
            today_limit = [
                row
                for row in today_limit
                if float(row.get("change_pct") or 0)
                >= board_limit_trigger_pct(
                    row.get("stock_code"),
                    row.get("short_name"),
                    tolerance=tolerance,
                )
            ]
            if not today_limit:
                rows = []
            else:
                # 第二步: 获取这些股票近20日K线，Python计算连板数
                codes = [str(r["stock_code"]).strip().zfill(6) for r in today_limit if re.fullmatch(r"\d{6}", str(r["stock_code"]).strip().zfill(6))]
                ph, hist_params = _sql_in_params("ld", codes)
                hist_params["d"] = td
                hist = _read_sql(f"""
                    SELECT stock_code, trade_date, change_pct
                    FROM sm_stock_kline
                    WHERE stock_code IN ({ph}) AND k_type=1 AND adjust_type=0
                      AND trade_date BETWEEN DATE_SUB(:d, INTERVAL 30 DAY) AND :d
                    ORDER BY stock_code, trade_date DESC
                """, hist_params) if codes else []
                from collections import defaultdict
                hist_map = defaultdict(list)
                for h in hist:
                    hist_map[str(h["stock_code"])].append(h)

                rows = []
                for r in today_limit:
                    code = str(r["stock_code"])
                    trigger_pct = board_limit_trigger_pct(
                        code, r.get("short_name"), tolerance=tolerance
                    )
                    boards = 1
                    for h in hist_map.get(code, []):
                        if str(h["trade_date"]) == str(td):
                            continue
                        if float(h["change_pct"] or 0) >= trigger_pct:
                            boards += 1
                        else:
                            break
                    if min_boards <= boards <= max_boards:
                        r["boards"] = boards
                        r["limit_trigger_pct"] = trigger_pct
                        rows.append(r)
                rows.sort(key=lambda x: (-x["boards"], -float(x["change_pct"] or 0)))
                rows = rows[:top]
        elif mode == "macd":
            td = screen_date("sm_stock_kline")
            # Use the shared real EMA/MACD/KDJ implementation.  The old
            # endpoint used simple averages for EMA and hard-coded K/D/J=50.
            base_rows = _read_sql(
                """
                SELECT t.stock_code, COALESCE(NULLIF(t.short_name,''), c.short_name) AS short_name,
                       ROUND(t.close,2) AS close, t.change_pct, t.turnover_ratio
                FROM sm_stock_kline t
                LEFT JOIN si_all_code c ON t.stock_code = c.stock_code
                WHERE t.trade_date = :d AND t.k_type=1 AND t.adjust_type=0
                  AND t.stock_code REGEXP '^(00|30|60|68|92)[0-9]{4}$'
                  AND COALESCE(NULLIF(t.short_name,''), c.short_name) NOT LIKE '%ST%'
                  AND COALESCE(NULLIF(t.short_name,''), c.short_name) NOT LIKE '%*ST%'
                ORDER BY t.change_pct DESC
                LIMIT :lim
                """,
                {"d": td, "lim": max(top * 8, 200)},
            )
            indicators = _compute_indicators([str(r["stock_code"]) for r in base_rows], td)
            rows = []
            for r in base_rows:
                ind = indicators.get(str(r["stock_code"]))
                if not ind or not ind.get("golden_cross"):
                    continue
                r.update(ind)
                rows.append(r)
            rows.sort(key=lambda x: (-(float(x.get("hist") or 0)), -(float(x.get("change_pct") or 0))))
            rows = rows[:top]
        elif mode == "startup":
            td = screen_date("sm_stock_kline")
            sql = """
                SELECT t.stock_code, COALESCE(NULLIF(t.short_name,''), c.short_name) AS short_name,
                       ROUND(t.close,2) AS close, t.change_pct, t.turnover_ratio,
                       ROUND(ma20.avg_c,2) AS ma20,
                       ROUND(t.volume / NULLIF(base.avg_vol, 0), 1) AS vol_ratio,
                       ROUND((t.close - base.max_high) / NULLIF(base.max_high, 0) * 100, 1) AS breakout_pct,
                       ROUND((base.max_high - base.min_low) / NULLIF(base.min_low, 0) * 100, 1) AS range_width_pct,
                       COALESCE(f.main_net_inflow, 0) AS main_net_inflow
                FROM sm_stock_kline t
                LEFT JOIN si_all_code c ON t.stock_code = c.stock_code
                LEFT JOIN sm_stock_capital_flow_daily f ON t.stock_code = f.stock_code AND f.trade_date = :d
                INNER JOIN (
                  SELECT stock_code, AVG(close) AS avg_c FROM sm_stock_kline
                  WHERE k_type=1 AND adjust_type=0 AND trade_date BETWEEN DATE_SUB(:d, INTERVAL 20 DAY) AND :d
                  GROUP BY stock_code
                ) ma20 ON t.stock_code = ma20.stock_code
                INNER JOIN (
                  SELECT stock_code, MIN(low) AS min_low, MAX(high) AS max_high, AVG(volume) AS avg_vol
                  FROM sm_stock_kline WHERE k_type=1 AND adjust_type=0
                    AND trade_date BETWEEN DATE_SUB(:d, INTERVAL 15 DAY) AND DATE_SUB(:d, INTERVAL 2 DAY)
                  GROUP BY stock_code
                ) base ON t.stock_code = base.stock_code
                WHERE t.trade_date = :d AND t.k_type=1 AND t.adjust_type=0
                  AND t.stock_code REGEXP '^(00|30|60|68|92)[0-9]{4}$'
                  AND COALESCE(NULLIF(t.short_name,''), c.short_name) NOT LIKE '%ST%'
                  AND COALESCE(NULLIF(t.short_name,''), c.short_name) NOT LIKE '%*ST%'
                  AND t.close > ma20.avg_c
                  AND t.close < ma20.avg_c * 1.2
                  AND t.volume > base.avg_vol * :vboost
                  AND t.close >= base.max_high
                  AND (base.max_high - base.min_low) / NULLIF(base.min_low, 0) < 0.18
                  AND t.change_pct >= :cmin AND t.change_pct <= :cmax
                ORDER BY COALESCE(f.main_net_inflow, 0) DESC, t.volume / NULLIF(base.avg_vol, 0) DESC
                LIMIT :lim
            """
            rows = _read_sql(
                sql,
                {
                    "d": td,
                    "lim": top,
                    "vboost": vol_boost,
                    "cmin": min_change,
                    "cmax": max_change,
                },
            )
            if rows:
                codes = [str(r["stock_code"]).strip().zfill(6) for r in rows]
                inds = _compute_indicators(codes, td)
                try:
                    news_map = _news_counts_for_codes(codes, td)
                except Exception as exc:
                    _record_fallback('screen_stocks:startup_news', exc)
                    news_map = {}
                for r in rows:
                    code = str(r["stock_code"]).strip().zfill(6)
                    ind = inds.get(code, {})
                    r["k"] = ind.get("k", 50)
                    r["d"] = ind.get("d", 50)
                    r["j"] = ind.get("j", 50)
                    r["dif"] = ind.get("dif", 0)
                    r["dea"] = ind.get("dea", 0)
                    r["macd_golden"] = ind.get("golden_cross", False)
                    r["news_count"] = news_map.get(code, 0)
        else:
            return {"mode": mode, "data": [], "total": 0, "error": f"未知模式: {mode}"}

        effective_date = td if "td" in locals() else (requested_date or trade_date)
        return {
            "mode": mode,
            "date": effective_date,
            "requested_date": requested_date,
            "data_date": effective_date,
            "freshness": "unavailable" if not effective_date else ("exact" if not requested_date or effective_date == requested_date else "fallback"),
            "data": rows,
            "total": len(rows),
        }
    except Exception as e:
        return {
            "mode": mode,
            "date": requested_date or trade_date,
            "requested_date": requested_date,
            "data_date": requested_date or trade_date,
            "freshness": "error",
            "data": [],
            "total": 0,
            "error": str(e),
        }


_AI_SCREEN_ALLOWED_TABLES = frozenset({
    "sm_stock_kline",
    "sm_stock_capital_flow_daily",
    "si_concept_constituent_ths",
    "si_concept_code_ths",
    "st_news_flash",
    "si_all_code",
})
_AI_SCREEN_FORBIDDEN_WORDS = frozenset({
    "insert", "update", "delete", "drop", "alter", "create", "truncate",
    "grant", "revoke", "call", "set", "show", "describe", "explain", "load",
    "load_file", "outfile", "dumpfile", "straight_join", "sleep", "benchmark",
    "get_lock", "release_lock", "lock", "information_schema", "mysql",
    "performance_schema", "sys", "union", "into",
})
_AI_SCREEN_FORBIDDEN_FUNCTIONS = frozenset({
    "database", "schema", "version", "user", "current_user", "session_user", "system_user",
})
_AI_SCREEN_FROM_EXPR_FUNCTIONS = frozenset({"extract", "trim", "substring", "substr"})


def _tokenize_ai_screen_sql(sql: str) -> list[tuple[str, str]]:
    """Strict MySQL lexer handling \\\\ escapes, doubled quotes, and rejecting comments/multi-statements."""
    tokens: list[tuple[str, str]] = []
    n = len(sql)
    i = 0
    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
            continue
        if ch in (";", "#", "@"):
            raise ValueError("SQL 包含禁止的关键字、变量、注释或多语句")
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            raise ValueError("SQL 包含禁止的关键字、注释或多语句")
        if (ch == "/" and i + 1 < n and sql[i + 1] == "*") or (ch == "*" and i + 1 < n and sql[i + 1] == "/"):
            raise ValueError("SQL 包含禁止的关键字、注释或多语句")
        if ch in ("'", '"'):
            quote = ch
            i += 1
            closed = False
            while i < n:
                c = sql[i]
                if c == "\\":
                    i += 2
                    continue
                if c == quote:
                    if i + 1 < n and sql[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                i += 1
            if not closed:
                raise ValueError("SQL 存在未闭合的字符串字面量")
            tokens.append(("QUOTED", ""))
            continue
        if ch == "`":
            i += 1
            start = i
            while i < n and sql[i] != "`":
                i += 1
            if i >= n:
                raise ValueError("SQL 存在未闭合的反引号标识符")
            ident = sql[start:i]
            i += 1
            if not re.fullmatch(r"[A-Za-z0-9_]+", ident):
                raise ValueError(f"非法的表或列标识符: {ident}")
            tokens.append(("QIDENT", ident.lower()))
            continue
        if ch.isalpha() or ch == "_":
            start = i
            while i < n and (sql[i].isalnum() or sql[i] == "_"):
                i += 1
            tokens.append(("IDENT", sql[start:i].lower()))
            continue
        if ch.isdigit():
            start = i
            while i < n and (sql[i].isdigit() or sql[i] == "."):
                i += 1
            tokens.append(("NUM", sql[start:i]))
            continue
        tokens.append(("OP", ch))
        i += 1
    return tokens


def _validate_ai_screen_sql(raw_sql: str, *, max_limit: int = 50) -> str:
    """Enforce read-only, single-statement, allowlisted-table SELECT SQL for AI screener."""
    sql = str(raw_sql or "").strip().rstrip(";").strip()
    if not sql:
        raise ValueError("AI 未生成有效 SQL")
    if len(sql) > 6000:
        raise ValueError("AI 生成的 SQL 过长")
    tokens = _tokenize_ai_screen_sql(sql)
    if not tokens or tokens[0] != ("IDENT", "select"):
        raise ValueError("仅允许执行只读 SELECT 查询")
    for idx, (kind, val) in enumerate(tokens):
        if kind == "IDENT":
            if val in _AI_SCREEN_FORBIDDEN_WORDS:
                raise ValueError("SQL 包含禁止的关键字、注释或多语句")
            if val in _AI_SCREEN_FORBIDDEN_FUNCTIONS and (
                val == "current_user"
                or (idx + 1 < len(tokens) and tokens[idx + 1] == ("OP", "("))
            ):
                raise ValueError("SQL 包含禁止的系统信息函数")
            if val == "desc" and idx + 1 < len(tokens) and tokens[idx + 1] == ("IDENT", "table"):
                raise ValueError("SQL 包含禁止的关键字、注释或多语句")

    referenced: set[str] = set()
    in_from_by_depth: dict[int, bool] = {}
    paren_fn_by_depth: dict[int, str] = {}
    depth = 0
    # Only strictly reserved MySQL clause keywords end a FROM-list; never treat
    # unreserved words (like `window`) or backtick QIDENT aliases as clause boundaries.
    clause_terminators = frozenset({"where", "group", "having", "order", "limit"})
    i = 0
    total = len(tokens)
    while i < total:
        kind, val = tokens[i]
        if kind == "OP" and val == "(":
            depth += 1
            if i > 0 and tokens[i - 1][0] == "IDENT":
                paren_fn_by_depth[depth] = tokens[i - 1][1]
            i += 1
            continue
        if kind == "OP" and val == ")":
            in_from_by_depth.pop(depth, None)
            paren_fn_by_depth.pop(depth, None)
            depth = max(0, depth - 1)
            i += 1
            continue
        if (
            kind == "IDENT"
            and val in clause_terminators
            and (i == 0 or tokens[i - 1] not in {("IDENT", "as"), ("OP", ".")})
        ):
            in_from_by_depth[depth] = False
            i += 1
            continue
        if kind == "OP" and val == "," and in_from_by_depth.get(depth):
            raise ValueError("禁止使用逗号联表（请使用显式 JOIN 白名单表）")
        if kind == "IDENT" and val in {"from", "join"}:
            if val == "from" and paren_fn_by_depth.get(depth) in _AI_SCREEN_FROM_EXPR_FUNCTIONS:
                i += 1
                continue
            in_from_by_depth[depth] = True
            if i + 1 >= total:
                raise ValueError("SQL 语法不完整")
            nk, nv = tokens[i + 1]
            if nk == "OP" and nv == "(":
                # Only allow derived subqueries `(SELECT ...)`; reject parenthesized table factors like `JOIN (users)`
                if i + 2 >= total or tokens[i + 2] != ("IDENT", "select"):
                    raise ValueError("禁止括号包裹非子查询表因子")
                i += 1
                continue
            if nk not in {"IDENT", "QIDENT"}:
                raise ValueError("FROM/JOIN 后必须是合法白名单表名")
            if i + 2 < total and tokens[i + 2] == ("OP", "."):
                sec = tokens[i + 3][1] if i + 3 < total else ""
                raise ValueError(f"禁止跨库表引用: {nv}.{sec}")
            referenced.add(nv)
        i += 1

    if not referenced:
        raise ValueError("SQL 必须查询允许的行情表")
    disallowed = referenced - _AI_SCREEN_ALLOWED_TABLES
    if disallowed:
        raise ValueError(f"SQL 引用了未授权表: {', '.join(sorted(disallowed))}")
    bounded_limit = max(1, min(int(max_limit or 20), 50))
    # Enforce outer LIMIT <= bounded_limit using verified tail tokens
    has_outer_limit = False
    if len(tokens) >= 2 and tokens[-2] == ("IDENT", "limit") and tokens[-1][0] == "NUM":
        has_outer_limit = True
        actual = int(float(tokens[-1][1]))
        if actual > bounded_limit:
            sql = re.sub(r"\bLIMIT\s+\d+\s*$", f"LIMIT {bounded_limit}", sql, flags=re.IGNORECASE)
    elif (
        len(tokens) >= 4
        and tokens[-4] == ("IDENT", "limit")
        and tokens[-3][0] == "NUM"
        and tokens[-2] == ("OP", ",")
        and tokens[-1][0] == "NUM"
    ):
        has_outer_limit = True
        actual = int(float(tokens[-1][1]))
        if actual > bounded_limit:
            sql = re.sub(r"\bLIMIT\s+\d+\s*,\s*\d+\s*$", f"LIMIT {bounded_limit}", sql, flags=re.IGNORECASE)
    elif (
        len(tokens) >= 4
        and tokens[-4] == ("IDENT", "limit")
        and tokens[-3][0] == "NUM"
        and tokens[-2] == ("IDENT", "offset")
        and tokens[-1][0] == "NUM"
    ):
        has_outer_limit = True
        actual = int(float(tokens[-3][1]))
        if actual > bounded_limit:
            sql = re.sub(
                r"\bLIMIT\s+\d+\s+OFFSET\s+(\d+)\s*$",
                rf"LIMIT {bounded_limit} OFFSET \1",
                sql,
                flags=re.IGNORECASE,
            )
    if not has_outer_limit:
        sql = f"{sql} LIMIT {bounded_limit}"
    return re.sub(r"^SELECT\b", "SELECT /*+ MAX_EXECUTION_TIME(10000) */", sql, count=1, flags=re.IGNORECASE)


@router.get("/hot-data/ai-screen")
def ai_screen(
    query: str = Query(default="", max_length=300, description="自然语言选股描述"),
    trade_date: str = Query(default_factory=lambda: date.today().isoformat()),
    top: int = Query(default=20, ge=1, le=50),
):
    """AI智能选股：多轮纠错 + 自动重试"""
    if not query.strip():
        return {"data": [], "total": 0, "error": "请输入选股描述"}

    from server.engine.ai_copilot import generate_local_llm_text, is_local_agy_available

    api_key = (os.environ.get("DEEPSEEK_API_KEY", "").strip() or _read_dotenv_key())
    if not api_key and not is_local_agy_available():
        return {"data": [], "total": 0, "error": "未配置本地 AI 或 DeepSeek API Key"}

    import httpx, re as _re

    latest_td = _latest_date_inline("sm_stock_kline")
    req_td = str(trade_date or "").strip()[:10]
    if req_td and _re.fullmatch(r"\d{4}-\d{2}-\d{2}", req_td) and (not latest_td or req_td <= latest_td):
        td = _latest_date_not_after("sm_stock_kline", req_td) or latest_td
    else:
        td = latest_td
    TOP = top

    _SCHEMA_PROMPT = """你是MySQL 5.7专家。生成SQL必须完全用标准MySQL 5.7语法。

【数据库表】
sm_stock_kline: stock_code short_name trade_date open close high low volume amount change_pct turnover_ratio k_type adjust_type
  用途: 个股日K线(必须加 k_type=1 AND adjust_type=0 避免前/后复权重复行)+技术指标计算
sm_stock_capital_flow_daily: stock_code trade_date main_net_inflow lg_net_inflow mid_net_inflow sm_net_inflow
  用途: 个股日度资金流向(主力/大单/中单/小单)
si_concept_constituent_ths: stock_code short_name query_key query_type
si_concept_code_ths: name index_code concept_code source
  用途: 概念成分股。JOIN: ct.query_key=cc.index_code AND ct.query_type='index_code'
st_news_flash: title content publish_time level stocks
  用途: 快讯/新闻
si_all_code: stock_code short_name
  用途: 全量代码表

【技术指标 MySQL 5.7 兼容公式】
MA5: (SELECT AVG(k2.close) FROM sm_stock_kline k2 WHERE k2.stock_code=k.stock_code AND k2.k_type=1 AND k2.adjust_type=0 AND k2.trade_date<=k.trade_date AND k2.trade_date>=DATE_SUB(k.trade_date,INTERVAL 4 DAY))
MA10: 把INTERVAL 4 DAY改成INTERVAL 9 DAY
MA20: 把INTERVAL 4 DAY改成INTERVAL 19 DAY
MA60: 把INTERVAL 4 DAY改成INTERVAL 59 DAY

"近N天站在MA5上方": 窗口用INTERVAL (N+5) DAY覆盖周末。统计每天close>MA5的天数。
(SELECT COUNT(*) FROM sm_stock_kline kd WHERE kd.stock_code=k.stock_code AND kd.k_type=1 AND kd.adjust_type=0 AND kd.trade_date<=k.trade_date AND kd.trade_date>=DATE_SUB(k.trade_date,INTERVAL {N_DAYS} DAY) AND kd.close > (SELECT AVG(kp.close) FROM sm_stock_kline kp WHERE kp.stock_code=kd.stock_code AND kp.k_type=1 AND kp.adjust_type=0 AND kp.trade_date<=kd.trade_date AND kp.trade_date>=DATE_SUB(kd.trade_date,INTERVAL 4 DAY))) AS above_days
N=10时 N_DAYS=15, N=5时 N_DAYS=9, N=20时 N_DAYS=28

"近N天站在MA5上方/下方": HAVING above_days >= N（无结果时用>=N-2）
"MACD金叉": DIF上穿DEA → 当日DIF>DEA 且 前一交易日DIF<=DEA（注意周末/节假日无数据，严禁直接写 kp.trade_date=DATE_SUB(k.trade_date,INTERVAL 1 DAY)，必须用 kp.trade_date < k.trade_date ORDER BY kp.trade_date DESC LIMIT 1 找上一交易日）
  简化: MACD金叉→近期从跌转涨，用 k.change_pct>=3 AND (SELECT kp.change_pct FROM sm_stock_kline kp WHERE kp.stock_code=k.stock_code AND kp.k_type=1 AND kp.adjust_type=0 AND kp.trade_date<k.trade_date ORDER BY kp.trade_date DESC LIMIT 1) <= 0 近似
"放量上涨": volume > (SELECT AVG(k2.volume) FROM sm_stock_kline k2 WHERE k2.stock_code=k.stock_code AND k2.k_type=1 AND k2.adjust_type=0 AND k2.trade_date<k.trade_date AND k2.trade_date>=DATE_SUB(k.trade_date,INTERVAL 7 DAY)) * 1.5 AND k.change_pct > 0
"突破前高": close > (SELECT MAX(k2.high) FROM sm_stock_kline k2 WHERE k2.stock_code=k.stock_code AND k2.k_type=1 AND k2.adjust_type=0 AND k2.trade_date<k.trade_date AND k2.trade_date>=DATE_SUB(k.trade_date,INTERVAL 20 DAY))
"连续上涨": 要求change_pct>0 连续N天:
(SELECT COUNT(*) FROM sm_stock_kline kd WHERE kd.stock_code=k.stock_code AND kd.k_type=1 AND kd.adjust_type=0 AND kd.trade_date<=k.trade_date AND kd.trade_date>=DATE_SUB(k.trade_date,INTERVAL {UP_DAYS_WIN} DAY) AND kd.change_pct>0) AS up_days  HAVING up_days >= N

【概念子查询】(用户提概念/板块才用)
概念筛选: EXISTS(SELECT 1 FROM si_concept_constituent_ths ct JOIN si_concept_code_ths cc ON ct.query_key=cc.index_code AND ct.query_type='index_code' WHERE ct.stock_code=k.stock_code AND cc.name LIKE '%关键词%')
概念列表: (SELECT GROUP_CONCAT(DISTINCT cc.name SEPARATOR ',') FROM si_concept_constituent_ths ct JOIN si_concept_code_ths cc ON ct.query_key=cc.index_code AND ct.query_type='index_code' WHERE ct.stock_code=k.stock_code) AS concept_names

【必须条件】
k.k_type=1 AND k.adjust_type=0 AND k.trade_date=:d
k.stock_code REGEXP '^(0|60)' AND k.short_name NOT LIKE '%ST%'

【输出格式】纯JSON:
{{"sql":"SELECT ...", "reasons":{{"股票代码":"15字原因"}}}}

用户需求: {query}
当前查询交易日: {td}"""

    def _call_deepseek(messages):
        content = ""
        try:
            sys_txt = "\n".join(m["content"] for m in messages if m.get("role") == "system")
            usr_txt = "\n\n".join(
                f"[{m.get('role','')}]\n{m.get('content','')}" for m in messages if m.get("role") != "system"
            )
            content, _src, _mdl = generate_local_llm_text(
                usr_txt,
                system_instruction=sys_txt,
                timeout_sec=45,
                max_tokens=2048,
            )
        except Exception as local_exc:
            if not api_key:
                return None, f"AI调用失败: {local_exc}"
            try:
                resp = httpx.post(
                    "https://api.deepseek.com/v1/chat/completions",
                    json={"model": "deepseek-chat", "messages": messages,
                          "temperature": 0.3, "max_tokens": 2048},
                    headers={"Authorization": f"Bearer {api_key}"},
                    timeout=30,
                )
                if resp.status_code != 200:
                    return None, f"AI调用失败: {resp.status_code}"
                choices = (resp.json() or {}).get("choices") or []
                content = str(((choices[0] or {}).get("message") or {}).get("content") or "") if choices else ""
                if not content.strip():
                    return None, "AI返回空内容"
            except Exception as ds_exc:
                return None, f"DeepSeek调用失败: {type(ds_exc).__name__}"
        content = content.strip()
        if content.startswith("```"):
            content = content.split("```")[1]
            if content.startswith("json"):
                content = content[4:]
            content = content.strip()
        m = _re.search(r'\{[\s\S]*\}', content)
        if not m:
            return None, f"AI返回格式异常: {content[:300]}"
        try:
            parsed = json.loads(m.group(0))
        except json.JSONDecodeError as e:
            return None, f"JSON解析失败: {e}"
        return parsed, ""

    msg_hist = [
        {"role": "system", "content": "你是MySQL 5.7专家，只输出JSON，不解释。SQL要能直接在MySQL 5.7执行。"},
        {"role": "user", "content": _SCHEMA_PROMPT.format(query=query.strip(), N_DAYS="15", N=10, UP_DAYS_WIN="19", td=td)},
    ]

    rows = []
    reasons = {}
    final_sql = ""
    note = ""

    for round_num in range(3):
        parsed, err = _call_deepseek(msg_hist)
        if err:
            return {"data": [], "total": 0, "error": err}

        sql = parsed.get("sql", "")
        reasons = parsed.get("reasons", {})
        if not sql:
            msg_hist.append({"role": "assistant", "content": json.dumps(parsed, ensure_ascii=False)})
            msg_hist.append({"role": "user", "content": "你没生成sql字段，请重新生成包含sql的JSON"})
            continue

        try:
            safe_sql = _validate_ai_screen_sql(sql, max_limit=TOP)
            final_sql = safe_sql
            rows = _read_sql(safe_sql, {"d": td})
        except Exception as e:
            err_msg = str(e)[:300]
            if round_num < 2:
                msg_hist.append({"role": "assistant", "content": json.dumps(parsed, ensure_ascii=False)})
                msg_hist.append({"role": "user", "content": f"SQL校验或执行报错: {err_msg}。请仅生成查询允许行情表的单条只读 MySQL 5.7 SELECT SQL。"})
                continue
            return {"data": [], "total": 0, "error": f"SQL执行失败(已重试{round_num+1}次): {err_msg}"}

        if rows:
            break

        if round_num == 0:
            msg_hist.append({"role": "assistant", "content": json.dumps(parsed, ensure_ascii=False)})
            msg_hist.append({"role": "user", "content": f"SQL执行成功但返回0条结果。请放宽筛选条件（如降低天数阈值、去掉非核心约束、把>=N改为>=N-2），重新生成SQL。"})
            continue
        else:
            note = "已尝试放宽条件仍未找到完全匹配的股票，建议换一种描述方式"
            break

    for r in rows:
        code = str(r.get("stock_code", "")).strip()
        short = str(r.get("short_name", "")).strip()
        reason = reasons.get(code, "")
        if not reason:
            for k in reasons:
                if k in code or code in k or (short and k in short):
                    reason = reasons[k]
                    break
        r["ai_reason"] = reason or "符合条件"

    if not rows and not note:
        note = "当天市场暂无完全匹配的股票，建议放宽条件或换种描述"

    return {"mode": "ai", "date": td, "query": query, "data": rows, "total": len(rows), "sql": final_sql, "note": note}


def _latest_date_inline(table: str, col: str = "trade_date") -> str:
    return _latest_date(table, col)


@router.get("/hot-data/stock-minute")
def stock_minute(stock_code: str = Query(), trade_date: str = Query(default_factory=lambda: date.today().isoformat())):
    """获取个股当天分时走势"""
    try:
        source = minute_source_info()
        rows = get_stock_minute_prices(stock_code, trade_date, trade_date)
        if rows:
            return {"stock_code": stock_code, "date": trade_date, "data": rows, "total": len(rows), "source": source}
        # 如果数据库没有，尝试实时接口
        try:
            from adata.stock.market.stock_market.stock_market import StockMarket
            sm = StockMarket()
            df = sm.get_market_min(stock_code=stock_code)
            if df is not None and not df.empty:
                df = df.replace({np.nan: None, pd.NaT: None})
                for c in df.columns:
                    if df[c].dtype == "datetime64[ns]":
                        df[c] = df[c].astype(str)
                records = df.to_dict(orient="records")
                return {"stock_code": stock_code, "date": trade_date, "data": records, "total": len(records), "source": "api"}
        except Exception as exc:
            _record_fallback('stock_minute:2747', exc)
        return {"stock_code": stock_code, "date": trade_date, "data": [], "total": 0, "source": source}
    except Exception as e:
        return {"stock_code": stock_code, "date": trade_date, "data": [], "total": 0, "error": str(e)}


_SPARKLINE_INDEX_SH = {"000001", "000016", "000300", "000680", "000688", "000852", "000905"}
_SPARKLINE_INDEX_SZ = {"399001", "399006", "399303"}


def _downsample_sparkline_rows(rows: list[dict], max_points: int = 40) -> tuple[list[float], list[str]]:
    cleaned: list[tuple[float, str]] = []
    for row in rows or []:
        try:
            price = float(row.get("price"))
        except (TypeError, ValueError):
            continue
        if not math.isfinite(price) or price <= 0:
            continue
        ts = str(row.get("trade_time") or "")
        hhmm = ts[11:16] if len(ts) >= 16 else ts[:10]
        cleaned.append((round(price, 3), hhmm))
    if not cleaned:
        return [], []
    if len(cleaned) <= max_points:
        return [p for p, _ in cleaned], [t for _, t in cleaned]
    step = (len(cleaned) - 1) / (max_points - 1)
    idxs = sorted({0, len(cleaned) - 1, *(int(round(i * step)) for i in range(max_points))})
    # Keep intraday extreme inflection points so sparkline shape stays truthful.
    min_i = min(range(len(cleaned)), key=lambda i: cleaned[i][0])
    max_i = max(range(len(cleaned)), key=lambda i: cleaned[i][0])
    idxs = sorted(set(idxs) | {min_i, max_i})
    return [cleaned[i][0] for i in idxs], [cleaned[i][1] for i in idxs]


def _eastmoney_secid(raw_key: str) -> tuple[str, str]:
    key = str(raw_key or "").strip().upper()
    if "." in key:
        code, suffix = key.split(".", 1)
        code = code.zfill(6)
        return ("1" if suffix == "SH" else "0") + "." + code, key
    code = key.zfill(6)
    sec_prefix = "1" if code.startswith(("5", "6", "9")) else "0"
    return f"{sec_prefix}.{code}", code


def _fetch_eastmoney_trends(raw_key: str, target_date: str) -> dict | None:
    import requests as _requests
    secid, _ = _eastmoney_secid(raw_key)
    try:
        resp = _requests.get(
            "https://push2.eastmoney.com/api/qt/stock/trends2/get",
            params={
                "fields1": "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13",
                "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "ndays": "1",
                "iscr": "1",
                "iscca": "0",
                "secid": secid,
            },
            timeout=2.5,
        )
        data = (resp.json() or {}).get("data") or {}
        trends = data.get("trends") or []
        pre_close = float(data.get("preClose") or 0)
        if not trends:
            return None
        parsed_rows: list[dict] = []
        trend_date = ""
        for item in trends:
            parts = str(item).split(",")
            if len(parts) < 3:
                continue
            ts = parts[0].strip()
            if not trend_date and len(ts) >= 10:
                trend_date = ts[:10]
            try:
                close_px = float(parts[2])
            except (TypeError, ValueError):
                continue
            if close_px > 0:
                parsed_rows.append({"trade_time": ts, "price": close_px})
        if not parsed_rows:
            return None
        if target_date and trend_date and trend_date != target_date:
            return None
        points, times = _downsample_sparkline_rows(parsed_rows)
        if not points:
            return None
        last_px = points[-1]
        base_px = pre_close if pre_close > 0 else points[0]
        chg_pct = round((last_px - base_px) / base_px * 100.0, 2) if base_px > 0 else None
        return {
            "kind": "intraday",
            "trade_date": trend_date or target_date,
            "pre_close": round(base_px, 3) if base_px > 0 else None,
            "open": points[0],
            "high": max(points),
            "low": min(points),
            "last": last_px,
            "change_pct": chg_pct,
            "points": points,
            "times": times,
            "source": "eastmoney_trends",
        }
    except Exception:
        return None


def _resolve_sparkline_trade_date(requested: str) -> str:
    req = str(requested or "").strip()[:10]
    latest_cur = ""
    latest_kline = ""
    try:
        rows = _read_sql("SELECT MAX(snapshot_at) AS sa FROM sm_stock_current WHERE price > 0")
        latest_cur = str((rows[0] if rows else {}).get("sa") or "")[:10]
    except Exception as exc:
        logger.debug("_resolve_sparkline_trade_date current lookup failed: %s", type(exc).__name__)
    try:
        rows = _read_sql("SELECT MAX(trade_date) AS td FROM sm_market_overview_daily WHERE total >= 3000")
        latest_kline = str((rows[0] if rows else {}).get("td") or "")[:10]
    except Exception as exc:
        logger.debug("_resolve_sparkline_trade_date overview lookup failed: %s", type(exc).__name__)
    latest_avail = max((d for d in (latest_cur, latest_kline) if d), default="")
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", req):
        if not latest_avail or req <= latest_avail:
            try:
                has_day = _read_sql(
                    "SELECT trade_date FROM sm_market_overview_daily WHERE trade_date <= :d AND total >= 3000 ORDER BY trade_date DESC LIMIT 1",
                    {"d": req},
                )
                if has_day and has_day[0].get("trade_date"):
                    resolved = str(has_day[0]["trade_date"])[:10]
                    if latest_cur == req:
                        return req
                    return resolved
            except Exception as exc:
                logger.debug("_resolve_sparkline_trade_date day lookup failed: %s", type(exc).__name__)
            return req
    return latest_avail or date.today().isoformat()


@router.get("/hot-data/stock-sparklines")
def stock_sparklines(
    codes: str = Query(default=""),
    trade_date: str = Query(default=""),
):
    """Return compact intraday line-chart series for a batch of stock/ETF/index keys."""
    raw_keys: list[str] = []
    seen: set[str] = set()
    for part in str(codes or "").split(","):
        cleaned = part.strip().upper()
        if not cleaned:
            continue
        if re.fullmatch(r"\d{1,6}\.(SH|SZ)", cleaned):
            c, ex = cleaned.split(".", 1)
            norm = f"{c.zfill(6)}.{ex}"
        elif re.fullmatch(r"\d{1,6}", cleaned):
            norm = cleaned.zfill(6)
        else:
            continue
        if norm not in seen:
            seen.add(norm)
            raw_keys.append(norm)
        if len(raw_keys) >= 80:
            break
    if not raw_keys:
        return {"trade_date": str(trade_date or "")[:10], "items": {}}

    resolved_date = _resolve_sparkline_trade_date(trade_date)
    cache_key = f"stock_sparklines:{resolved_date}:{','.join(sorted(raw_keys))}"
    ttl = 20 if _is_monitor_trading_time() and resolved_date == date.today().isoformat() else 300
    cached = _cache_get(cache_key, ttl_seconds=ttl)
    if cached is not None:
        return cached

    items: dict[str, dict] = {}
    stock_keys = [k for k in raw_keys if "." not in k]
    index_keys = [k for k in raw_keys if "." in k]

    # 1. Load reference close/pre_close from sm_stock_kline and sm_stock_current
    ref_map: dict[str, dict] = {}
    if stock_keys:
        ph, p_params = _sql_in_params(stock_keys, "sp")
        p_params["td"] = resolved_date
        try:
            krows = read_sql_rows(
                get_kline_engine(),
                f"""
                SELECT stock_code, close, pre_close, change_pct
                FROM sm_stock_kline
                WHERE trade_date = :td AND k_type = 1 AND adjust_type = 0
                  AND stock_code IN ({ph})
                """,
                p_params,
                context="sparkline_kline_ref",
            )
            for r in krows:
                sc = str(r.get("stock_code") or "").zfill(6)
                ref_map[sc] = dict(r)
        except Exception as exc:
            logger.warning("stock_sparklines stock kline ref failed: %s", type(exc).__name__)
        missing_ref = [k for k in stock_keys if k not in ref_map]
        if missing_ref:
            eph, e_params = _sql_in_params(missing_ref, "spe")
            e_params["td"] = resolved_date
            try:
                erows = read_sql_rows(
                    get_kline_engine(),
                    f"""
                    SELECT etf_code AS stock_code, close, pre_close, change_pct
                    FROM sm_etf_kline
                    WHERE trade_date = :td AND k_type = 1 AND adjust_type = 0
                      AND etf_code IN ({eph})
                    """,
                    e_params,
                    context="sparkline_etf_kline_ref",
                )
                for r in erows:
                    sc = str(r.get("stock_code") or "").zfill(6)
                    ref_map[sc] = dict(r)
            except Exception as exc:
                logger.warning("stock_sparklines etf kline ref failed: %s", type(exc).__name__)
        try:
            crows = _read_sql(
                f"SELECT stock_code, price, change_pct, snapshot_at FROM sm_stock_current WHERE price > 0 AND stock_code IN ({ph})",
                {k: v for k, v in p_params.items() if k != "td"},
            )
            for r in crows:
                sc = str(r.get("stock_code") or "").zfill(6)
                snap_d = str(r.get("snapshot_at") or "")[:10]
                if snap_d == resolved_date or sc not in ref_map:
                    cur = ref_map.setdefault(sc, {})
                    px = float(r.get("price") or 0)
                    chg = r.get("change_pct")
                    cur["live_price"] = px
                    if chg is not None:
                        cur["live_change_pct"] = float(chg)
                        if not cur.get("pre_close") and float(chg) > -99:
                            cur["pre_close"] = round(px / (1.0 + float(chg) / 100.0), 3)
        except Exception as exc:
            logger.warning("stock_sparklines current price ref failed: %s", type(exc).__name__)

    # 2. Query sm_stock_minute in batch for stock codes
    if stock_keys:
        try:
            grouped = get_batch_stock_minute_prices(stock_keys, resolved_date)
        except Exception:
            grouped = {}
        for sc, rows in grouped.items():
            points, times = _downsample_sparkline_rows(rows)
            if len(points) < 2:
                continue
            ref = ref_map.get(sc) or {}
            pre_close = ref.get("pre_close")
            if not pre_close or float(pre_close) <= 0:
                chg_ref = ref.get("change_pct") or ref.get("live_change_pct")
                last_ref = ref.get("live_price") or ref.get("close") or points[-1]
                if chg_ref is not None and float(chg_ref) > -99:
                    pre_close = round(float(last_ref) / (1.0 + float(chg_ref) / 100.0), 3)
                else:
                    pre_close = points[0]
            pre_f = float(pre_close)
            last_f = float(ref.get("live_price") or points[-1])
            chg_f = round((last_f - pre_f) / pre_f * 100.0, 2) if pre_f > 0 else None
            items[sc] = {
                "kind": "intraday",
                "trade_date": resolved_date,
                "pre_close": round(pre_f, 3),
                "open": points[0],
                "high": max(points),
                "low": min(points),
                "last": round(last_f, 3),
                "change_pct": chg_f,
                "points": points,
                "times": times,
                "source": "sm_stock_minute",
            }

    # 3. Query sm_index_minute for explicit index keys
    if index_keys:
        idx_codes = [k.split(".", 1)[0] for k in index_keys]
        ph, idx_params = _sql_in_params(idx_codes, "ix")
        idx_params["t0"] = f"{resolved_date} 09:30:00"
        idx_params["t1"] = f"{resolved_date} 15:05:00"
        try:
            irows = read_sql_rows(
                get_minute_engine(),
                f"""
                SELECT index_code, trade_time, close AS price
                FROM sm_index_minute
                WHERE index_code IN ({ph})
                  AND trade_time >= :t0 AND trade_time <= :t1
                  AND close > 0
                ORDER BY index_code ASC, trade_time ASC
                """,
                idx_params,
                context="sparkline_index_minute",
                stringify_datetime=True,
            )
            by_idx: dict[str, list[dict]] = {}
            for r in irows:
                by_idx.setdefault(str(r.get("index_code") or "").zfill(6), []).append(r)
            for key in index_keys:
                ic = key.split(".", 1)[0]
                pts, tms = _downsample_sparkline_rows(by_idx.get(ic) or [])
                if len(pts) >= 2:
                    items[key] = {
                        "kind": "intraday",
                        "trade_date": resolved_date,
                        "pre_close": pts[0],
                        "open": pts[0],
                        "high": max(pts),
                        "low": min(pts),
                        "last": pts[-1],
                        "change_pct": round((pts[-1] - pts[0]) / pts[0] * 100.0, 2) if pts[0] > 0 else None,
                        "points": pts,
                        "times": tms,
                        "source": "sm_index_minute",
                    }
        except Exception as exc:
            logger.warning("stock_sparklines index minute query failed: %s", type(exc).__name__)

    # 4. Concurrent bounded Eastmoney intraday fallback for live session / ETFs / indices missing DB minute bars
    missing_keys = [k for k in raw_keys if k not in items][:24]
    if missing_keys:
        from concurrent.futures import ThreadPoolExecutor

        try:
            with ThreadPoolExecutor(max_workers=6) as pool:
                fetched = list(pool.map(lambda k: (k, _fetch_eastmoney_trends(k, resolved_date)), missing_keys))
            for key, series in fetched:
                if series:
                    items[key] = series
        except Exception as exc:
            logger.warning("stock_sparklines eastmoney fallback failed: %s", type(exc).__name__)

    # 5. Final 10-day close fallback for any stock still missing intraday points
    still_missing_stocks = [k for k in stock_keys if k not in items]
    if still_missing_stocks:
        ph, f_params = _sql_in_params(still_missing_stocks, "sf")
        f_params["td"] = resolved_date
        f_params["td_start"] = (datetime.strptime(resolved_date, "%Y-%m-%d").date() - timedelta(days=25)).isoformat()
        try:
            frows = read_sql_rows(
                get_kline_engine(),
                f"""
                SELECT stock_code, trade_date AS trade_time, close AS price, pre_close
                FROM sm_stock_kline
                WHERE k_type = 1 AND adjust_type = 0
                  AND stock_code IN ({ph})
                  AND trade_date BETWEEN :td_start AND :td
                  AND close > 0
                ORDER BY stock_code ASC, trade_date ASC
                """,
                f_params,
                context="sparkline_daily_fallback",
                stringify_datetime=True,
            )
            by_code: dict[str, list[dict]] = {}
            for r in frows:
                by_code.setdefault(str(r.get("stock_code") or "").zfill(6), []).append(r)
            for sc, rows in by_code.items():
                tail = rows[-10:]
                pts, tms = _downsample_sparkline_rows(tail, max_points=10)
                if len(pts) >= 2:
                    base_px = float(tail[-1].get("pre_close") or pts[0])
                    items[sc] = {
                        "kind": "daily_10d",
                        "trade_date": resolved_date,
                        "pre_close": round(base_px, 3) if base_px > 0 else pts[0],
                        "open": pts[0],
                        "high": max(pts),
                        "low": min(pts),
                        "last": pts[-1],
                        "change_pct": round((pts[-1] - base_px) / base_px * 100.0, 2) if base_px > 0 else None,
                        "points": pts,
                        "times": tms,
                        "source": "sm_stock_kline_10d",
                    }
        except Exception as exc:
            logger.warning("stock_sparklines stock daily_10d fallback failed: %s", type(exc).__name__)
        still_missing_etfs = [k for k in stock_keys if k not in items]
        if still_missing_etfs:
            eph2, ef_params = _sql_in_params(still_missing_etfs, "sfe")
            ef_params["td"] = resolved_date
            ef_params["td_start"] = f_params["td_start"]
            try:
                efrows = read_sql_rows(
                    get_kline_engine(),
                    f"""
                    SELECT etf_code AS stock_code, trade_date AS trade_time, close AS price, pre_close
                    FROM sm_etf_kline
                    WHERE k_type = 1 AND adjust_type = 0
                      AND etf_code IN ({eph2})
                      AND trade_date BETWEEN :td_start AND :td
                      AND close > 0
                    ORDER BY etf_code ASC, trade_date ASC
                    """,
                    ef_params,
                    context="sparkline_etf_daily_fallback",
                    stringify_datetime=True,
                )
                by_etf: dict[str, list[dict]] = {}
                for r in efrows:
                    by_etf.setdefault(str(r.get("stock_code") or "").zfill(6), []).append(r)
                for sc, rows in by_etf.items():
                    tail = rows[-10:]
                    pts, tms = _downsample_sparkline_rows(tail, max_points=10)
                    if len(pts) >= 2:
                        base_px = float(tail[-1].get("pre_close") or pts[0])
                        items[sc] = {
                            "kind": "daily_10d",
                            "trade_date": resolved_date,
                            "pre_close": round(base_px, 3) if base_px > 0 else pts[0],
                            "open": pts[0],
                            "high": max(pts),
                            "low": min(pts),
                            "last": pts[-1],
                            "change_pct": round((pts[-1] - base_px) / base_px * 100.0, 2) if base_px > 0 else None,
                            "points": pts,
                            "times": tms,
                            "source": "sm_etf_kline_10d",
                        }
            except Exception as exc:
                logger.warning("stock_sparklines etf daily_10d fallback failed: %s", type(exc).__name__)

    # 5b. Final 10-day close fallback for any index still missing intraday points
    still_missing_indices = [k for k in index_keys if k not in items]
    if still_missing_indices:
        idx_codes = [k.split(".", 1)[0] for k in still_missing_indices]
        iph, i_params = _sql_in_params(idx_codes, "sfi")
        i_params["td"] = resolved_date
        i_params["td_start"] = (datetime.strptime(resolved_date, "%Y-%m-%d").date() - timedelta(days=25)).isoformat()
        try:
            ifrows = read_sql_rows(
                get_kline_engine(),
                f"""
                SELECT index_code, trade_date AS trade_time, close AS price, change_pct
                FROM sm_index_kline
                WHERE k_type = 1
                  AND index_code IN ({iph})
                  AND trade_date BETWEEN :td_start AND :td
                  AND close > 0
                ORDER BY index_code ASC, trade_date ASC
                """,
                i_params,
                context="sparkline_index_daily_fallback",
                stringify_datetime=True,
            )
            by_idx_daily: dict[str, list[dict]] = {}
            for r in ifrows:
                by_idx_daily.setdefault(str(r.get("index_code") or "").zfill(6), []).append(r)
            for key in still_missing_indices:
                ic = key.split(".", 1)[0]
                tail = (by_idx_daily.get(ic) or [])[-10:]
                pts, tms = _downsample_sparkline_rows(tail, max_points=10)
                if len(pts) >= 2:
                    chg = tail[-1].get("change_pct")
                    base_px = pts[-2]
                    if chg is not None and abs(1.0 + float(chg) / 100.0) > 1e-6:
                        base_px = round(pts[-1] / (1.0 + float(chg) / 100.0), 3)
                    chg_f = round(float(chg), 2) if chg is not None else (
                        round((pts[-1] - base_px) / base_px * 100.0, 2) if base_px > 0 else None
                    )
                    items[key] = {
                        "kind": "daily_10d",
                        "trade_date": resolved_date,
                        "pre_close": round(base_px, 3) if base_px > 0 else pts[0],
                        "open": pts[0],
                        "high": max(pts),
                        "low": min(pts),
                        "last": pts[-1],
                        "change_pct": chg_f,
                        "points": pts,
                        "times": tms,
                        "source": "sm_index_kline_10d",
                    }
        except Exception as exc:
            logger.warning("stock_sparklines index daily_10d fallback failed: %s", type(exc).__name__)

    payload = {"trade_date": resolved_date, "items": items}
    _cache_set(cache_key, payload)
    return payload


@router.get("/hot-data/hunter-watch")
def hunter_watch(trade_date: str = Query(default=""), limit: int = Query(default=12, ge=1, le=30)):
    """Return run summary, latest non-empty pick date, and research-only top scored stocks for Hunter empty state."""
    target = str(trade_date or "").strip()[:10]
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", target):
        try:
            r = _read_sql("SELECT MAX(trade_date) AS td FROM st_recommended_run_history WHERE status='done'")
            target = str((r[0] if r else {}).get("td") or date.today().isoformat())[:10]
        except Exception:
            target = date.today().isoformat()
    run_summary = {}
    try:
        rrows = _read_sql(
            """
            SELECT trade_date, status, done_count, total, passed, market_mood_score, message, published_at
            FROM st_recommended_run_history
            WHERE trade_date = :td
            ORDER BY id DESC LIMIT 1
            """,
            {"td": target},
        )
        if rrows:
            run_summary = _json_safe_value(rrows[0])
    except Exception as exc:
        logger.warning("hunter_watch run_summary query failed: %s", type(exc).__name__)
    latest_nonempty_date = ""
    try:
        lrows = _read_sql(
            "SELECT MAX(trade_date) AS pd FROM st_recommended_run_history WHERE status='done' AND passed > 0"
        )
        latest_nonempty_date = str((lrows[0] if lrows else {}).get("pd") or "")[:10]
    except Exception as exc:
        logger.warning("hunter_watch latest_nonempty_date query failed: %s", type(exc).__name__)
    research_rows: list[dict] = []
    try:
        arows = _read_sql(
            """
            SELECT a.stock_code,
                   COALESCE(NULLIF(a.stock_name, ''), c.short_name, a.stock_code) AS short_name,
                   a.short_term_score, a.capital_score, a.technical_score, a.event_risk_level,
                   a.recommend_status, a.chase_risk_status, a.recommend_reason
            FROM stock_analysis_result a
            LEFT JOIN si_all_code c ON c.stock_code = a.stock_code
            WHERE a.analysis_date = :td
              AND a.stock_code REGEXP '^(00|30|60)[0-9]{4}$'
            ORDER BY (a.recommend_status = 'ALLOW') DESC, a.short_term_score DESC
            LIMIT :lim
            """,
            {"td": target, "lim": int(limit)},
        )
        codes = [str(r.get("stock_code") or "").zfill(6) for r in arows if r.get("stock_code")]
        kline_map: dict[str, dict] = {}
        if codes:
            ph, k_params = _sql_in_params(codes, "hw")
            k_params["td"] = target
            try:
                krows = read_sql_rows(
                    get_kline_engine(),
                    f"""
                    SELECT stock_code, close AS price, change_pct, amount
                    FROM sm_stock_kline
                    WHERE trade_date = :td AND k_type = 1 AND adjust_type = 0
                      AND stock_code IN ({ph})
                    """,
                    k_params,
                    context="hunter_watch_kline",
                )
                for kr in krows:
                    kline_map[str(kr.get("stock_code") or "").zfill(6)] = dict(kr)
            except Exception as exc:
                logger.warning("hunter_watch kline lookup failed: %s", type(exc).__name__)
        for r in arows:
            row = _json_safe_value(r)
            sc = str(row.get("stock_code") or "").zfill(6)
            kr = kline_map.get(sc) or {}
            row["price"] = _json_safe_value(kr.get("price"))
            row["change_pct"] = _json_safe_value(kr.get("change_pct"))
            row["amount"] = _json_safe_value(kr.get("amount"))
            research_rows.append(row)
    except Exception as exc:
        logger.warning("hunter_watch candidates query failed: %s", type(exc).__name__)
    return {
        "trade_date": target,
        "research_only": True,
        "run_summary": run_summary,
        "latest_nonempty_date": latest_nonempty_date,
        "research_candidates": research_rows,
    }


# ═══════════════════════════════════════════
# 全市场股票 API
# ═══════════════════════════════════════════

@router.get("/hot-data/stock-list")
def stock_list(
    keyword: str = Query(default=""),
    price: float = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=10, le=200),
    sort: str = Query(default="change_pct"),
    order: str = Query(default="desc"),
):
    """全市场股票列表，支持关键词搜索和按金额筛选，自选股置顶"""
    try:
        # 排序字段白名单（基于 sm_stock_snapshot 列名）
        sort_map = {
            "change_pct": "s.change_pct",
            "amount": "s.amount",
            "turnover_ratio": "s.turnover_ratio",
            "main_net_inflow": "s.main_net_inflow",
            "market_cap": "s.market_cap",
            "close": "s.price",
            "stock_code": "s.stock_code",
            "short_name": "s.short_name",
            "change_3d": "s.change_3d",
            "change_5d": "s.change_5d",
            "change_10d": "s.change_10d",
        }
        sort_col = sort_map.get(sort, sort_map["change_pct"])
        sort_dir = "DESC" if order.lower() == "desc" else "ASC"

        where_parts = ["1=1"]
        params = {}

        if keyword:
            kw = keyword.strip()
            where_parts.append("(s.stock_code LIKE :kw OR s.short_name LIKE :kw)")
            params["kw"] = f"%{kw}%"

        if price is not None and price > 0:
            where_parts.append("s.close BETWEEN :p_lo AND :p_hi")
            params["p_lo"] = round(price * 0.995, 2)
            params["p_hi"] = round(price * 1.005, 2)

        where_sql = " AND ".join(where_parts)

        # 统计总数
        count_sql = f"SELECT COUNT(*) AS cnt FROM sm_stock_snapshot s WHERE {where_sql}"
        cnt_rows = _read_sql(count_sql, params)
        total = int(cnt_rows[0]["cnt"]) if cnt_rows and cnt_rows[0].get("cnt") else 0

        # 分页查询，自选股置顶
        offset = (page - 1) * page_size
        params["limit"] = page_size
        params["offset"] = offset
        data_sql = f"""
            SELECT
                s.stock_code, s.short_name, s.trade_date,
                s.open, s.close, s.high, s.low, s.pre_close, s.price,
                s.`change`, s.change_pct, s.volume, s.amount, s.turnover_ratio,
                s.main_net_inflow, s.max_net_inflow, s.lg_net_inflow,
                s.mid_net_inflow, s.sm_net_inflow,
                s.change_3d, s.change_5d, s.change_10d,
                s.market_cap, s.industry,
                s.sort_order, s.is_holding
            FROM sm_stock_snapshot s
            WHERE {where_sql}
            ORDER BY s.sort_order IS NULL, s.sort_order ASC, {sort_col} {sort_dir}
            LIMIT :limit OFFSET :offset
        """
        rows = _read_sql(data_sql, params)

        trade_date_rows = _read_sql("SELECT trade_date FROM sm_stock_snapshot LIMIT 1")
        trade_date = str(trade_date_rows[0]["trade_date"]) if trade_date_rows else ""

        return {
            "date": trade_date,
            "page": page,
            "page_size": page_size,
            "total": total,
            "data": rows,
        }
    except Exception as e:
        return {"date": "", "page": page, "page_size": page_size, "total": 0, "data": [], "error": str(e)}


@router.get("/hot-data/analysis-result")
def get_analysis_result(
    stock_code: str = Query(default=""),
    status: str = Query(default=""),
    min_short_score: float = Query(default=0),
    min_long_score: float = Query(default=0),
    sort_by: str = Query(default="short_term_score"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=10, le=200),
):
    """查询统一分析结果"""
    try:
        # 获取最新分析日期
        date_rows = _read_sql("SELECT analysis_date AS d FROM stock_analysis_result ORDER BY analysis_date DESC LIMIT 1")
        analysis_date = date_rows[0]["d"] if date_rows and date_rows[0].get("d") else None

        if not analysis_date:
            return {"date": "", "page": page, "page_size": page_size, "total": 0, "data": []}

        # 构建查询条件
        conditions = ["analysis_date = :date"]
        params = {"date": analysis_date}

        if stock_code:
            code = stock_code.strip().zfill(6)
            conditions.append("(stock_code = :code OR stock_name LIKE :name)")
            params["code"] = code
            params["name"] = f"%{stock_code}%"

        if status:
            conditions.append("recommend_status = :status")
            params["status"] = status

        if min_short_score > 0:
            conditions.append("short_term_score >= :min_st")
            params["min_st"] = min_short_score

        if min_long_score > 0:
            conditions.append("long_term_score >= :min_lt")
            params["min_lt"] = min_long_score

        where_clause = " AND ".join(conditions)

        # 排序
        valid_sort_fields = ["short_term_score", "long_term_score", "event_risk_score", "analysis_date"]
        if sort_by not in valid_sort_fields:
            sort_by = "short_term_score"
        order_clause = f"{sort_by} DESC"

        # 查询总数
        count_sql = f"SELECT COUNT(*) AS total FROM stock_analysis_result WHERE {where_clause}"
        count_rows = _read_sql(count_sql, params)
        total = count_rows[0]["total"] if count_rows else 0

        columns = _table_columns("stock_analysis_result")

        # 分页查询
        offset = (page - 1) * page_size
        query_sql = f"""
            SELECT {_analysis_result_select_list(columns)}
            FROM stock_analysis_result r
            WHERE {where_clause}
            ORDER BY {order_clause}
            LIMIT :limit OFFSET :offset
        """
        params["limit"] = page_size
        params["offset"] = offset

        rows = _read_sql(query_sql, params)

        # 解析JSON字段并清理非有限浮点 (NaN/Inf -> None)，防止 FastAPI JSON 序列化 500
        cleaned_rows: list[dict] = []
        for row in rows:
            parsed = _parse_snapshot_json_fields(
                row,
                ("event_risk_detail", "strengths", "risks", "data_quality_flags"),
            )
            cleaned_rows.append(_json_safe_value(parsed if parsed is not None else row))

        return {
            "date": str(analysis_date),
            "page": page,
            "page_size": page_size,
            "total": total,
            "data": cleaned_rows,
        }
    except Exception as e:
        return {"date": "", "page": page, "page_size": page_size, "total": 0, "data": [], "error": str(e)}


def _stock_detail_portfolio_context(stock_code: str) -> dict:
    """Read the same watchlist truth used by ``/portfolio/live``.

    The legacy stock-detail loader is intentionally broad and may lag the
    lightweight watchlist quote plane.  A watchlist click must not therefore
    lose the current quote, recorded position, or advisory holding strategy.
    Failures stay local to this optional overlay so a general stock detail can
    still load for securities that are not in the watchlist.
    """

    code = str(stock_code or "").strip().zfill(6)
    try:
        snapshot = _get_portfolio_snapshot(live_mode=True)
        if not isinstance(snapshot, dict) or snapshot.get("error"):
            return {
                "unavailable": True,
                "reason_code": "PORTFOLIO_SNAPSHOT_UNAVAILABLE",
            }
        if not isinstance(snapshot.get("data"), list):
            return {
                "unavailable": True,
                "reason_code": "PORTFOLIO_SNAPSHOT_INVALID",
            }
        rows = list((snapshot or {}).get("data") or [])
        row = next(
            (
                dict(item)
                for item in rows
                if str((item or {}).get("stock_code") or "").strip().zfill(6)
                == code
            ),
            None,
        )
        if row is None:
            return {}

        snapshot_stale = bool((snapshot or {}).get("snapshot_stale"))
        quote_status = str(row.get("quote_status") or "").lower()
        quote_verified = not snapshot_stale and quote_status in {
            "fresh",
            "closed",
        }
        strategy_payload = (
            {}
            if quote_verified
            else {
                "status": "error",
                "reason_code": "PORTFOLIO_QUOTE_UNVERIFIED",
                "execution_authority": "ADVISORY_ONLY",
            }
        )
        holding_strategy = None
        if int(row.get("shares") or 0) > 0 and quote_verified:
            strategy_cache_key = "stock_detail_holding_strategy_current"
            strategy_payload = _cache_get(
                strategy_cache_key,
                ttl_seconds=_trading_live_ttl_seconds(
                    60,
                    intraday_seconds=12,
                ),
            )
            if strategy_payload is None:
                strategy_payload = portfolio_holding_strategy("")
                if (
                    isinstance(strategy_payload, dict)
                    and strategy_payload.get("status") == "ok"
                    and not strategy_payload.get("error")
                ):
                    _cache_set(strategy_cache_key, strategy_payload)
            if not isinstance(strategy_payload, dict):
                strategy_payload = {
                    "status": "error",
                    "reason_code": "HOLDING_STRATEGY_INVALID",
                }
            holding_strategy = next(
                (
                    dict(item)
                    for item in (strategy_payload.get("data") or [])
                    if str((item or {}).get("stock_code") or "")
                    .strip()
                    .zfill(6)
                    == code
                ),
                None,
            )
        return {
            "row": row,
            "snapshot_stale": snapshot_stale,
            "holding_strategy": holding_strategy,
            "holding_strategy_context": {
                key: strategy_payload.get(key)
                for key in (
                    "status",
                    "trade_date",
                    "knowledge_cutoff",
                    "historical_read_only",
                    "execution_authority",
                    "decision_run_uid",
                    "decision_data_date",
                    "decision_session_date",
                    "market_context",
                    "reason_code",
                    "error",
                )
                if key in strategy_payload
            },
        }
    except Exception as exc:
        _record_fallback("_stock_detail_portfolio_context", exc)
        return {
            "unavailable": True,
            "reason_code": "PORTFOLIO_CONTEXT_UNAVAILABLE",
        }


def _stock_detail_quote_timestamp(value) -> float | None:
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        moment = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone(timedelta(hours=8)))
    return moment.timestamp()


def _apply_stock_detail_portfolio_context(
    payload: dict,
    context: dict | None,
) -> dict:
    """Overlay newer watchlist quote/position facts without faking missing data."""

    result = dict(payload or {})
    if (context or {}).get("unavailable") is True:
        reason_code = str(
            (context or {}).get("reason_code")
            or "PORTFOLIO_CONTEXT_UNAVAILABLE"
        )
        result["watchlist_member"] = None
        result["portfolio_context_status"] = "unavailable"
        result["portfolio_snapshot_stale"] = True
        result["watch_analysis"] = {}
        result["holding_strategy"] = None
        result["holding"] = None
        result["holding_strategy_context"] = {
            "status": "error",
            "reason_code": reason_code,
            "execution_authority": "ADVISORY_ONLY",
        }
        result["quote_is_stale"] = True
        return result
    row = dict((context or {}).get("row") or {})
    if not row:
        result["watchlist_member"] = False
        result["portfolio_context_status"] = "not_in_watchlist"
        result["watch_analysis"] = {}
        result["holding_strategy"] = None
        result["holding_strategy_context"] = {}
        result["holding"] = None
        return result

    result["watchlist_member"] = True
    result["portfolio_context_status"] = "ready"
    result["portfolio_snapshot_stale"] = bool(
        (context or {}).get("snapshot_stale")
    )
    result["watch_analysis"] = dict(row.get("watch_analysis") or {})
    result["holding_strategy"] = (context or {}).get("holding_strategy")
    result["holding_strategy_context"] = dict(
        (context or {}).get("holding_strategy_context") or {}
    )
    result["holding"] = dict(row) if int(row.get("shares") or 0) > 0 else None

    basic = dict(result.get("basic") or {})
    display_name = (
        row.get("display_name")
        or row.get("current_name")
        or row.get("short_name")
    )
    if display_name:
        basic["short_name"] = display_name
        if "short_name" in result:
            result["short_name"] = display_name
    result["basic"] = basic
    if row.get("industry_name") and not result.get("industry"):
        result["industry"] = row.get("industry_name")

    portfolio_quote_date = str(
        row.get("quote_trade_date") or row.get("quote_snapshot_at") or ""
    )[:10]
    payload_quote_date = str(
        result.get("quote_trade_date") or result.get("trade_date") or ""
    )[:10]
    portfolio_quote_status = str(row.get("quote_status") or "").lower()
    portfolio_quote_verified = (
        not bool((context or {}).get("snapshot_stale"))
        and portfolio_quote_status in {"fresh", "closed"}
    )
    portfolio_quote_moment = _stock_detail_quote_timestamp(
        row.get("quote_snapshot_at")
    )
    payload_quote_moment = _stock_detail_quote_timestamp(
        result.get("quote_snapshot_at")
    )
    portfolio_price = _as_float(row.get("cur_price"))
    portfolio_change = _as_float(row.get("price_change"))
    portfolio_pre_close_fact = _as_float(row.get("quote_prev_close"))
    portfolio_change_pct = _as_float(row.get("change_pct"))
    same_day_moment_is_newer = bool(
        portfolio_quote_date != payload_quote_date
        or portfolio_quote_moment is None
        or payload_quote_moment is None
        or portfolio_quote_moment >= payload_quote_moment
    )
    quote_is_at_least_as_new = bool(
        portfolio_quote_verified
        and portfolio_quote_date
        and (
            not payload_quote_date
            or portfolio_quote_date >= payload_quote_date
        )
        and same_day_moment_is_newer
        and portfolio_price is not None
        and portfolio_price > 0
    )
    if quote_is_at_least_as_new:
        market = dict(result.get("market") or {})
        has_previous_close_evidence = any(
            value is not None
            for value in (
                portfolio_change,
                portfolio_pre_close_fact,
                portfolio_change_pct,
            )
        )
        portfolio_prev_close = (
            _portfolio_prev_close(
                portfolio_price,
                portfolio_change,
                portfolio_pre_close_fact,
                portfolio_change_pct,
            )
            if has_previous_close_evidence
            else None
        )
        quote_fields = {
            "price": portfolio_price,
            "close": portfolio_price,
            "change": portfolio_change,
            "change_pct": portfolio_change_pct,
            "pre_close": portfolio_prev_close,
            "volume": row.get("quote_volume"),
            "amount": row.get("quote_amount"),
        }
        for key, value in quote_fields.items():
            if value is not None:
                market[key] = value
        if portfolio_quote_date > payload_quote_date:
            # The compact quote plane does not publish OHLC/turnover.  Clearing
            # older values is safer than presenting a mixed-date market row.
            for key in (
                "open",
                "high",
                "low",
                "turnover_ratio",
                "pre_close",
            ):
                market[key] = None
            if portfolio_prev_close is not None:
                market["pre_close"] = round(portfolio_prev_close, 4)
            result["technical"] = {}
            result["technical_trade_date"] = payload_quote_date
            result["technical_is_stale"] = True
        price = _as_float(market.get("price"))
        total_shares = _as_float(market.get("total_shares"))
        float_shares = _as_float(market.get("float_shares"))
        if price is not None and total_shares:
            market["market_cap"] = round(price * total_shares, 2)
        if price is not None and float_shares:
            market["float_market_cap"] = round(price * float_shares, 2)
        result["market"] = market
        result["trade_date"] = portfolio_quote_date
        if "date" in result:
            result["date"] = portfolio_quote_date
        result["quote_trade_date"] = portfolio_quote_date
        result["quote_source"] = row.get("quote_source") or "portfolio_snapshot"
        result["quote_status"] = row.get("quote_status") or ""
        result["quote_snapshot_at"] = row.get("quote_snapshot_at") or ""
        result["quote_age_seconds"] = row.get("quote_age_seconds")
        detail_source = str(result.get("detail_source") or "stock_detail")
        overlay_prefix = "portfolio_snapshot_overlay+"
        while detail_source.startswith(overlay_prefix):
            detail_source = detail_source[len(overlay_prefix):]
        result["detail_source"] = overlay_prefix + detail_source

        finance_latest = dict((result.get("finance") or {}).get("latest") or {})
        valuation = dict(result.get("valuation") or {})
        eps = _as_float(finance_latest.get("basic_eps"))
        bvps = _as_float(finance_latest.get("net_asset_ps"))
        if price is not None:
            valuation["pe_ttm"] = (
                round(price / eps, 2) if eps is not None and eps > 0 else None
            )
            valuation["pb"] = (
                round(price / bvps, 2)
                if bvps is not None and bvps > 0
                else None
            )
        result["valuation"] = valuation

    portfolio_flow_date = str(
        row.get("flow_trade_date") or row.get("flow_latest_time") or ""
    )[:10]
    payload_flow_date = str(result.get("flow_trade_date") or "")[:10]
    flow_status = str(row.get("flow_status") or "").lower()
    if (
        not bool((context or {}).get("snapshot_stale"))
        and portfolio_flow_date
        and (not payload_flow_date or portfolio_flow_date >= payload_flow_date)
        and flow_status in {"fresh", "closed"}
    ):
        capital = dict(result.get("capital") or {})
        today = dict(capital.get("today") or {})
        for key in (
            "main_net_inflow",
            "max_net_inflow",
            "lg_net_inflow",
            "mid_net_inflow",
            "sm_net_inflow",
        ):
            today[key] = row.get(key)
        today["data_source"] = row.get("flow_source") or "portfolio_snapshot"
        capital["today"] = today
        if portfolio_flow_date > payload_flow_date:
            for key in ("flow_3d", "flow_5d", "flow_20d"):
                capital[key] = None
        result["capital"] = capital
        result["flow_trade_date"] = portfolio_flow_date
        result["flow_status"] = flow_status
        result["flow_source"] = row.get("flow_source") or ""
        result["flow_latest_time"] = row.get("flow_latest_time") or ""

    return result


def _stock_detail_staleness(result: dict) -> dict:
    output = dict(result or {})
    requested_trade_date = str(output.get("requested_trade_date") or "")[:10]
    quote_trade_date = str(output.get("quote_trade_date") or "")[:10]
    flow_trade_date = str(output.get("flow_trade_date") or "")[:10]
    analysis_trade_date = str(output.get("analysis_trade_date") or "")[:10]
    output["quote_is_stale"] = bool(
        (requested_trade_date and quote_trade_date and quote_trade_date < requested_trade_date)
        or str(output.get("quote_status") or "").lower()
        in {"missing", "stale", "previous_close"}
        or output.get("portfolio_snapshot_stale") is True
    )
    output["flow_is_stale"] = bool(
        (requested_trade_date and flow_trade_date and flow_trade_date < requested_trade_date)
        or str(output.get("flow_status") or "").lower() in {"missing", "stale"}
    )
    output["analysis_is_stale"] = bool(
        requested_trade_date
        and analysis_trade_date
        and analysis_trade_date < requested_trade_date
    )
    return output


def _attach_verified_display_bars(rows: list[dict], trade_date: str) -> None:
    """Expose exact closed bars separately from portfolio and strategy inputs."""
    if not trade_date:
        return
    missing = {}
    for row in rows:
        code = str(row.get("stock_code") or "")
        quote_date = str(row.get("quote_trade_date") or "")[:10]
        if not re.fullmatch(r"[0-9]{6}", code) or quote_date > trade_date:
            continue
        price = (row.get("market") or {}).get("price", row.get("cur_price"))
        observed = _stock_detail_quote_timestamp(row.get("quote_snapshot_at"))
        if not (
            quote_date == trade_date and (_as_float(price) or 0) > 0
            and (observed is None or observed >= _stock_detail_quote_timestamp(trade_date + " 15:00:00"))
            and str(row.get("quote_status") or "") not in {"missing", "stale", "previous_close"}
        ):
            missing[code] = row
    if not missing:
        return
    try:
        bars = read_verified_daily_display_bars(get_engine(), trade_date, list(missing),
                                               decision_known_at=datetime.now(timezone(timedelta(hours=8))))
        display = {}
        for code, bar in bars.items():
            close, previous = Decimal(bar["close"]), Decimal(bar["pre_close"])
            display[code] = {**bar, "change_pct": float(round((close / previous - 1) * 100, 4))}
    except (SQLAlchemyError, FormalAnalysisStoreError, ValueError, KeyError, TypeError, ArithmeticError) as exc:
        _record_fallback("verified_daily_display", exc)
        return
    for code, bar in display.items():
        missing[code]["verified_daily_bar"] = bar


def _stock_detail_display(result: dict, mode: str) -> dict:
    if mode != "post_close":
        return result
    display = dict(result)
    _attach_verified_display_bars([display], str(result.get("requested_trade_date") or "")[:10])
    return display


@router.get("/hot-data/stock-detail")
def stock_detail(stock_code: str = Query(), force: bool = Query(default=False)):
    """个股详情：7大模块投资决策数据"""
    code = stock_code.strip().zfill(6)
    force_refresh = force is True
    mode = _portfolio_market_mode()
    portfolio_context = _stock_detail_portfolio_context(code)
    cache_key = f"stock_detail_{code}_{mode}"
    cached = (
        None
        if force_refresh
        else _cache_get(
            cache_key,
            ttl_seconds=_trading_live_ttl_seconds(60, intraday_seconds=12),
        )
    )
    if cached is not None:
        result = _stock_detail_staleness(
            _apply_stock_detail_portfolio_context(cached, portfolio_context)
        )
        return _stock_detail_display(result, mode)
    try:
        try:
            payload = _load_stock_detail_payload(code, mode=mode, light=True)
        except Exception:
            payload = _load_stock_detail_payload(code, mode=mode, light=False)
        payload = _apply_stock_detail_portfolio_context(
            payload,
            portfolio_context,
        )
        basic = payload.get("basic") or {}
        market = payload.get("market") or {}
        capital = payload.get("capital") or {}
        finance = payload.get("finance") or {}
        valuation = payload.get("valuation") or {}
        technical = payload.get("technical") or {}
        news_module = payload.get("news") or {}
        holder = payload.get("holder") or {}
        holding = payload.get("holding")
        industry = payload.get("industry")
        concepts = payload.get("concepts") or []
        trade_date = str(payload.get("trade_date") or "")
        requested_trade_date = str(payload.get("requested_trade_date") or trade_date or "")
        quote_trade_date = str(payload.get("quote_trade_date") or trade_date or "")
        flow_trade_date = str(payload.get("flow_trade_date") or quote_trade_date or "")
        analysis_snapshot = _load_latest_analysis_snapshot(code, trade_date=trade_date or None)
        recommendation_snapshot = _load_latest_recommendation_snapshot(code, trade_date=trade_date or None)
        ai_analysis = _generate_ai_analysis(
            code,
            basic.get("short_name"),
            market,
            capital,
            finance,
            valuation,
            technical,
            industry,
            concepts,
            holding,
            hot_rank=payload.get("hot_rank"),
            trade_date=trade_date,
            analysis_snapshot=analysis_snapshot,
            prefer_snapshot=True,
            mode=mode,
            force=force_refresh,
        )
        analysis_trade_date = ""
        if isinstance(ai_analysis, dict):
            analysis_trade_date = str(ai_analysis.get("analysis_date") or "")
        if not analysis_trade_date and isinstance(analysis_snapshot, dict):
            analysis_trade_date = str(analysis_snapshot.get("analysis_date") or "")
        data_mode_label = "盘中实时" if mode == "intraday" else "盘后收盘"

        result = {
            "stock_code": code,
            "short_name": basic.get("short_name"),
            "industry": industry,
            "concepts": concepts,
            "exchange": basic.get("exchange"),
            "list_date": str(basic.get("list_date", "")),
            "market": market,
            "capital": capital,
            "finance": finance,
            "valuation": valuation,
            "technical": technical,
            "news": news_module,
            "holder": holder,
            "analysis_snapshot": analysis_snapshot,
            "recommendation_snapshot": recommendation_snapshot,
            "ai_analysis": ai_analysis,
            "holding": holding,
            "watchlist_member": payload.get("watchlist_member"),
            "portfolio_context_status": payload.get(
                "portfolio_context_status"
            ) or "",
            "watch_analysis": payload.get("watch_analysis") or {},
            "holding_strategy": payload.get("holding_strategy"),
            "holding_strategy_context": payload.get(
                "holding_strategy_context"
            ) or {},
            "portfolio_snapshot_stale": bool(
                payload.get("portfolio_snapshot_stale")
            ),
            "mode": mode,
            "data_mode_label": data_mode_label,
            "trade_date": trade_date,
            "date": trade_date,
            "requested_trade_date": requested_trade_date,
            "quote_trade_date": quote_trade_date,
            "flow_trade_date": flow_trade_date,
            "analysis_trade_date": analysis_trade_date,
            "quote_source": payload.get("quote_source") or "",
            "quote_status": payload.get("quote_status") or "",
            "quote_snapshot_at": payload.get("quote_snapshot_at") or "",
            "quote_age_seconds": payload.get("quote_age_seconds"),
            "detail_source": payload.get("detail_source") or "",
            "flow_status": payload.get("flow_status") or "",
            "flow_source": payload.get("flow_source") or "",
            "flow_latest_time": payload.get("flow_latest_time") or "",
            "technical_trade_date": payload.get("technical_trade_date") or "",
            "technical_is_stale": bool(payload.get("technical_is_stale")),
            "quote_is_stale": False,
            "flow_is_stale": False,
            "analysis_is_stale": False,
        }
        result = _stock_detail_staleness(result)
        if not result.get("error"):
            _cache_set(cache_key, result)
        return _stock_detail_display(result, mode)
    except Exception as e:
        return {"stock_code": stock_code, "error": str(e)}


def _compute_technical(kline_data, cur_price):
    """计算技术指标：MA/MACD/KDJ/RSI/BOLL/支撑压力"""
    if not kline_data or len(kline_data) < 20:
        return {}

    # kline_data 按日期倒序，转为正序计算
    rows = list(reversed(kline_data))
    closes = [float(r["close"]) for r in rows]
    highs = [float(r["high"]) for r in rows]
    lows = [float(r["low"]) for r in rows]
    n = len(closes)

    # 均线
    def ma(data, period):
        if len(data) < period:
            return None
        return round(sum(data[-period:]) / period, 2)

    ma5 = ma(closes, 5)
    ma10 = ma(closes, 10)
    ma20 = ma(closes, 20)
    ma60 = ma(closes, 60)
    ma120 = ma(closes, 120)
    ma250 = ma(closes, 250)

    # MACD (12, 26, 9)
    ema12 = closes[0]
    ema26 = closes[0]
    dif_list = []
    dea = 0
    for c in closes:
        ema12 = ema12 * 11 / 13 + c * 2 / 13
        ema26 = ema26 * 25 / 27 + c * 2 / 27
        dif = ema12 - ema26
        dea = dea * 8 / 10 + dif * 2 / 10
        dif_list.append({"dif": round(dif, 4), "dea": round(dea, 4), "hist": round((dif - dea) * 2, 4)})

    macd_cur = dif_list[-1] if dif_list else {}
    macd_prev = dif_list[-2] if len(dif_list) >= 2 else {}
    golden_cross = (macd_prev.get("dif", 0) < macd_prev.get("dea", 0) and
                    macd_cur.get("dif", 0) > macd_cur.get("dea", 0))

    # KDJ (9, 3, 3)
    k, d = 50, 50
    for i in range(8, n):
        period_high = max(highs[i - 8:i + 1])
        period_low = min(lows[i - 8:i + 1])
        if period_high == period_low:
            rsv = 50
        else:
            rsv = (closes[i] - period_low) / (period_high - period_low) * 100
        k = k * 2 / 3 + rsv / 3
        d = d * 2 / 3 + k / 3
    j = 3 * k - 2 * d

    # RSI (6, 12, 24)
    def calc_rsi(data, period):
        if len(data) < period + 1:
            return None
        gains, losses = [], []
        for i in range(len(data) - period, len(data)):
            diff = data[i] - data[i - 1]
            gains.append(max(diff, 0))
            losses.append(max(-diff, 0))
        avg_gain = sum(gains) / period
        avg_loss = sum(losses) / period
        if avg_loss == 0:
            return 100
        rs = avg_gain / avg_loss
        return round(100 - 100 / (1 + rs), 2)

    rsi6 = calc_rsi(closes, 6)
    rsi12 = calc_rsi(closes, 12)
    rsi24 = calc_rsi(closes, 24)

    # BOLL (20, 2)
    if n >= 20:
        boll_mid = sum(closes[-20:]) / 20
        variance = sum((c - boll_mid) ** 2 for c in closes[-20:]) / 20
        std = variance ** 0.5
        boll_upper = round(boll_mid + 2 * std, 2)
        boll_lower = round(boll_mid - 2 * std, 2)
        boll_mid = round(boll_mid, 2)
    else:
        boll_upper = boll_mid = boll_lower = None

    # 支撑位和压力位
    # 短期：近5日最低/最高（适合趋势中的回调/突破判断）
    # 中期：近20日最低/最高（大区间参考）
    recent_lows_5 = lows[-5:] if len(lows) >= 5 else lows
    recent_highs_5 = highs[-5:] if len(highs) >= 5 else highs
    recent_lows_20 = lows[-20:] if len(lows) >= 20 else lows
    recent_highs_20 = highs[-20:] if len(highs) >= 20 else highs
    support = round(min(recent_lows_5), 2)
    resistance = round(max(recent_highs_5), 2)
    support_mid = round(min(recent_lows_20), 2)
    resistance_mid = round(max(recent_highs_20), 2)

    # 趋势判断
    short_trend = "上涨" if ma5 and ma10 and ma5 > ma10 else "下跌" if ma5 and ma10 else "震荡"
    mid_trend = "上涨" if ma20 and ma60 and ma20 > ma60 else "下跌" if ma20 and ma60 else "震荡"
    long_trend = "上涨" if ma120 and ma250 and ma120 > ma250 else "下跌" if ma120 and ma250 else "震荡"

    return {
        "ma": {"ma5": ma5, "ma10": ma10, "ma20": ma20, "ma60": ma60, "ma120": ma120, "ma250": ma250},
        "macd": {**macd_cur, "golden_cross": golden_cross},
        "kdj": {"k": round(k, 2), "d": round(d, 2), "j": round(j, 2)},
        "rsi": {"rsi6": rsi6, "rsi12": rsi12, "rsi24": rsi24},
        "boll": {"upper": boll_upper, "mid": boll_mid, "lower": boll_lower},
        "support": support,
        "resistance": resistance,
        "support_mid": support_mid,
        "resistance_mid": resistance_mid,
        "trend": {"short": short_trend, "mid": mid_trend, "long": long_trend},
    }


def _legacy_capital_view(capital: dict | None) -> dict:
    """Convert loader capital values back to legacy yuan units for existing pages."""
    capital = capital or {}
    out = dict(capital)
    today = dict(out.get("today") or {})
    for key in ("main_net_inflow", "max_net_inflow", "lg_net_inflow", "mid_net_inflow", "sm_net_inflow"):
        if today.get(key) is not None:
            today[key] = float(today[key]) * 10000
    out["today"] = today
    for key in ("flow_3d", "flow_5d", "flow_20d"):
        if out.get(key) is not None:
            out[key] = float(out[key]) * 10000
    return out


def _parse_snapshot_json_fields(row: dict | None, json_fields: tuple[str, ...]) -> dict | None:
    if not row:
        return None
    parsed = dict(row)
    for field in json_fields:
        value = parsed.get(field)
        if isinstance(value, str) and value:
            try:
                value = json.loads(value)
            except ValueError as exc:
                _record_fallback('_parse_snapshot_json_fields:3165', exc)
        if field in parsed:
            parsed[field] = _json_safe_value(value)
    for field in ("analysis_date", "flow_trade_date", "hot_trade_date", "last_news_time"):
        if parsed.get(field) is not None:
            parsed[field] = str(parsed[field])
    return parsed


def _load_latest_analysis_snapshot(stock_code: str, trade_date: str | None = None) -> dict | None:
    columns = _table_columns("stock_analysis_result")
    sql = """
        SELECT {select_list}
        FROM stock_analysis_result r
        WHERE stock_code = :stock_code
    """.format(select_list=_analysis_result_select_list(columns))
    params = {"stock_code": stock_code}
    if trade_date:
        sql += " AND analysis_date <= :trade_date"
        params["trade_date"] = trade_date
    sql += " ORDER BY analysis_date DESC LIMIT 1"
    rows = _read_sql(sql, params)
    if not rows:
        return None
    snapshot = _parse_snapshot_json_fields(
        rows[0],
        ("event_risk_detail", "strengths", "risks", "data_quality_flags"),
    )
    if snapshot and snapshot.get("stock_name") and not snapshot.get("short_name"):
        snapshot["short_name"] = snapshot.get("stock_name")
    return snapshot


def _as_float(value):
    try:
        if value is None or value == "":
            return None
        return float(value)
    except Exception:
        return None


def _load_latest_recommendation_snapshot(stock_code: str, trade_date: str | None = None) -> dict | None:
    columns = _table_columns("st_recommended_stocks")
    if not columns:
        return None
    select_cols = [
        _select_col(columns, "stock_code", "''"),
        _select_col(columns, "short_name", "''"),
        _select_col(columns, "pick_date", "NULL"),
        _select_col(columns, "ai_score", "NULL"),
        _select_col(columns, "final_trade_score", "NULL"),
        _select_col(columns, "quality_score", "NULL"),
        _select_col(columns, "entry_score", "NULL"),
        _select_col(columns, "risk_reward_ratio", "NULL"),
        _select_col(columns, "sector_gate_status", "''"),
        _select_col(columns, "sector_gate_reason", "''"),
        _select_col(columns, "sector_flow_3d", "NULL"),
        _select_col(columns, "sector_width_pct", "NULL"),
        _select_col(columns, "technical_evidence_json", "'{}'"),
        _select_col(columns, "evidence_chain_json", "'[]'"),
        _select_col(columns, "review_1d_pct", "NULL"),
        _select_col(columns, "review_3d_pct", "NULL"),
        _select_col(columns, "review_5d_pct", "NULL"),
        _select_col(columns, "review_10d_pct", "NULL"),
        _select_col(columns, "failure_tags_json", "'[]'"),
        _select_col(columns, "short_term_score", "NULL"),
        _select_col(columns, "long_term_score", "NULL"),
        _select_col(columns, "capital_score", "NULL"),
        _select_col(columns, "chip_capital_score", "NULL"),
        _select_col(columns, "technical", "NULL"),
        _select_col(columns, "signal_status", "''"),
        _select_col(columns, "recommend_status", "''"),
        _select_col(columns, "recommend_reason", "''"),
        _select_col(columns, "investment_rating", "'中性'"),
        _select_col(columns, "rating_reason", "''"),
        _select_col(columns, "primary_strategy", "''"),
        _select_col(columns, "model_version", "''"),
        _select_col(columns, "last_check_time", "NULL"),
        _select_col(columns, "created_at", "NULL"),
    ]
    sql = f"""
        SELECT {", ".join(select_cols)}
        FROM st_recommended_stocks r
        WHERE r.stock_code = :stock_code
    """
    params = {"stock_code": stock_code}
    if trade_date:
        sql += " AND r.pick_date <= :trade_date"
        params["trade_date"] = trade_date
    order_cols = ["r.pick_date DESC"]
    if "last_check_time" in columns:
        order_cols.append("r.last_check_time DESC")
    if "created_at" in columns:
        order_cols.append("r.created_at DESC")
    sql += f" ORDER BY {', '.join(order_cols)} LIMIT 1"
    rows = _read_sql(sql, params)
    if not rows:
        return None
    out = dict(rows[0])
    out = _parse_snapshot_json_fields(
        out,
        ("technical_evidence_json", "evidence_chain_json", "failure_tags_json"),
    ) or out
    for field in ("pick_date", "last_check_time", "created_at"):
        if out.get(field) is not None:
            out[field] = str(out[field])
    final_score = _as_float(out.get("final_trade_score"))
    ai_score = _as_float(out.get("ai_score"))
    out["recommendation_score"] = final_score if final_score is not None else ai_score
    out["recommendation_score_source"] = "final_trade_score" if final_score is not None else "ai_score"
    return out


def _avg_scores(*values):
    numbers = [float(v) for v in values if _as_float(v) is not None]
    if not numbers:
        return None
    return round(sum(numbers) / len(numbers), 1)


def _localize_recommend_status_label(status: str) -> str:
    mapping = {
        "ALLOW": "可跟踪",
        "BLOCK": "回避",
        "SUSPENDED": "观察",
        "WATCH": "观察",
        "CONFIRM": "确认",
        "BUY_READY": "买入就绪",
        "SELL_ALERT": "卖出提醒",
    }
    return mapping.get(str(status or "").upper(), str(status or "-"))


def _localize_risk_level_label(level: str) -> str:
    mapping = {
        "LOW": "低",
        "MEDIUM": "中",
        "HIGH": "高",
        "CRITICAL": "极高",
    }
    return mapping.get(str(level or "").upper(), str(level or "-"))


def _build_snapshot_ai_analysis(
    code,
    name,
    market,
    technical,
    holding=None,
    trade_date: str = "",
    analysis_snapshot: dict | None = None,
    fallback_reason: str = "",
):
    snapshot = analysis_snapshot or {}
    if not snapshot:
        reason = fallback_reason or "未配置 DEEPSEEK_API_KEY，且当前没有可用的综合分析快照。"
        return {
            "source": "snapshot_fallback",
            "analysis_date": trade_date or "",
            "score": None,
            "scores": None,
            "action": "观望",
            "action_reason": reason,
            "conclusion": reason,
        }

    short_score = _as_float(snapshot.get("short_term_score"))
    long_score = _as_float(snapshot.get("long_term_score"))
    event_score = _as_float(snapshot.get("event_risk_score"))
    quality_score = _as_float(snapshot.get("data_quality_score"))
    overall_score = _avg_scores(short_score, long_score)
    if overall_score is None:
        overall_score = _avg_scores(short_score, long_score, event_score, quality_score)

    recommend_status = str(snapshot.get("recommend_status") or "SUSPENDED").upper()
    risk_level = str(snapshot.get("event_risk_level") or "LOW").upper()
    status_label = _localize_recommend_status_label(recommend_status)
    risk_label = _localize_risk_level_label(risk_level)
    has_position = bool(holding and int(holding.get("shares") or 0) > 0)
    if risk_level == "CRITICAL" or recommend_status == "BLOCK":
        action = "减仓" if has_position else "回避"
    elif recommend_status == "ALLOW":
        action = "持有" if has_position else "关注"
    else:
        action = "持有观察" if has_position else "观望"

    action_reason = (
        str(snapshot.get("recommend_reason") or "").strip()
        or str(snapshot.get("recommendation") or "").strip()
        or str(snapshot.get("summary") or "").strip()
        or fallback_reason
        or "当前建议来自综合分析快照回退结果。"
    )
    strengths = [str(item) for item in (snapshot.get("strengths") or []) if str(item).strip()]
    risks = [str(item) for item in (snapshot.get("risks") or []) if str(item).strip()]
    quality_flags = [str(item) for item in (snapshot.get("data_quality_flags") or []) if str(item).strip()]
    analysis_date = str(snapshot.get("analysis_date") or trade_date or "")

    price = _as_float((market or {}).get("price"))
    support = _as_float((technical or {}).get("support"))
    resistance = _as_float((technical or {}).get("resistance"))

    lines = [f"统一分析快照回退，基于 {analysis_date or '最近可用日期'} 的正式分析结果。"]
    if snapshot.get("summary"):
        lines.append(f"摘要：{snapshot.get('summary')}")
    if snapshot.get("recommendation"):
        lines.append(f"建议：{snapshot.get('recommendation')}")
    lines.append(
        "状态："
        f"{status_label}，风险等级 {risk_label}，"
        f"短线 {short_score if short_score is not None else '-'}，"
        f"长线 {long_score if long_score is not None else '-'}，"
        f"事件 {event_score if event_score is not None else '-'}，"
        f"数据质量 {quality_score if quality_score is not None else '-'}。"
    )
    if price is not None or support is not None or resistance is not None:
        lines.append(
            "位置："
            f"现价 {price if price is not None else '-'}，"
            f"支撑 {support if support is not None else '-'}，"
            f"压力 {resistance if resistance is not None else '-'}。"
        )
    if strengths:
        lines.append(f"优势：{'；'.join(strengths[:4])}")
    risk_parts = risks[:4]
    if quality_flags:
        risk_parts.extend([f"数据标记 {flag}" for flag in quality_flags[:3]])
    if risk_parts:
        lines.append(f"风险：{'；'.join(risk_parts)}")
    if has_position:
        shares = int(holding.get("shares") or 0)
        cost = _as_float(holding.get("cost_price"))
        if shares > 0:
            holding_line = f"持仓：{shares}股"
            if cost is not None and price is not None and cost > 0:
                profit_pct = round((price / cost - 1) * 100, 2)
                holding_line += f"，成本 {cost}，现价 {price}，浮盈 {profit_pct}%"
            lines.append(holding_line)
    if fallback_reason:
        lines.append(f"说明：{fallback_reason}")

    return {
        "source": "snapshot_fallback",
        "analysis_date": analysis_date,
        "score": overall_score,
        "scores": {
            "short_term_score": short_score,
            "long_term_score": long_score,
            "event_risk_score": event_score,
            "data_quality_score": quality_score,
        },
        "action": action,
        "action_reason": action_reason,
        "recommend_status": recommend_status,
        "event_risk_level": risk_level,
        "conclusion": "\n".join(line for line in lines if line),
    }


def _fmt_analysis_money_cn(value) -> str:
    n = _as_float(value)
    if n is None:
        return "-"
    sign = "-" if n < 0 else ""
    n = abs(n)
    if n >= 100_000_000:
        return f"{sign}{n / 100_000_000:.2f}亿"
    if n >= 10_000:
        return f"{sign}{n / 10_000:.1f}万"
    return f"{sign}{n:.0f}"


def _fmt_analysis_num(value, digits: int = 2) -> str:
    n = _as_float(value)
    if n is None:
        return "-"
    return f"{n:.{digits}f}"


def _has_portfolio_analysis_sections(text_value: str) -> bool:
    text_value = str(text_value or "")
    return all(label in text_value for label in ("趋势判断", "资金态度", "热度评估", "操作建议", "风险提示"))


def _build_portfolio_section_analysis(
    *,
    market: dict,
    capital: dict,
    technical: dict,
    concepts: list,
    holding: dict | None,
    hot_rank: dict | None,
    ai_result: dict | None,
    analysis_snapshot: dict | None,
    recommendation_snapshot: dict | None,
) -> str:
    market = market or {}
    capital = capital or {}
    technical = technical or {}
    holding = holding or {}
    hot_rank = hot_rank or {}
    ai_result = ai_result or {}
    analysis_snapshot = analysis_snapshot or {}
    recommendation_snapshot = recommendation_snapshot or {}

    price = _as_float(market.get("price") or market.get("close"))
    change_pct = _as_float(market.get("change_pct"))
    ma = technical.get("ma") or {}
    trend = technical.get("trend") or {}
    support = _as_float(technical.get("support"))
    resistance = _as_float(technical.get("resistance"))
    main_flow = _as_float((capital.get("today") or {}).get("main_net_inflow"))
    rank = hot_rank.get("fused_rank") or hot_rank.get("rank") or analysis_snapshot.get("hot_rank")
    strengths = [str(item) for item in (analysis_snapshot.get("strengths") or []) if str(item).strip()]
    risks = [str(item) for item in (analysis_snapshot.get("risks") or []) if str(item).strip()]
    quality_flags = [str(item) for item in (analysis_snapshot.get("data_quality_flags") or []) if str(item).strip()]

    ma_parts = []
    for key in ("ma5", "ma10", "ma20"):
        if ma.get(key) is not None:
            ma_parts.append(f"{key.upper()}（{_fmt_analysis_num(ma.get(key))}）")
    if ma_parts:
        trend_text = f"现价{_fmt_analysis_num(price)}，涨跌幅{_fmt_analysis_num(change_pct)}%，位置参考{'、'.join(ma_parts)}。"
    else:
        trend_text = f"现价{_fmt_analysis_num(price)}，涨跌幅{_fmt_analysis_num(change_pct)}%，均线数据暂缺，先结合价格、资金和正式分析快照判断。"
    if trend:
        trend_text += f" 短期趋势{trend.get('short') or '-'}，中期趋势{trend.get('mid') or '-'}。"
    if support is not None or resistance is not None:
        trend_text += f" 参考支撑{_fmt_analysis_num(support)}，压力{_fmt_analysis_num(resistance)}。"

    if main_flow is not None:
        flow_word = "净流入" if main_flow >= 0 else "净流出"
        funds_text = f"今日主力资金{flow_word}{_fmt_analysis_money_cn(main_flow)}，"
        funds_text += "资金态度偏积极。" if main_flow >= 0 else "资金态度偏谨慎，需观察承接力度。"
    else:
        funds_text = "今日主力资金数据暂缺，资金态度先参考最近快照和盘面表现。"

    heat_bits = []
    if rank:
        heat_bits.append(f"融合热度第{rank}名")
    if concepts:
        heat_bits.append("概念：" + "、".join(str(x) for x in concepts[:4] if x))
    if strengths:
        heat_bits.append("亮点：" + "、".join(strengths[:3]))
    if analysis_snapshot.get("summary"):
        heat_bits.append(str(analysis_snapshot.get("summary")))
    heat_text = "，".join(heat_bits) + "。" if heat_bits else "暂无明确热度标签，按自选股跟踪级别观察。"

    action = str(ai_result.get("action") or "").strip()
    action_reason = (
        str(ai_result.get("action_reason") or "").strip()
        or str(recommendation_snapshot.get("recommend_reason") or "").strip()
        or str(analysis_snapshot.get("recommendation") or analysis_snapshot.get("recommend_reason") or "").strip()
    )
    if not action:
        action = "持有" if int(holding.get("shares") or 0) > 0 else "观望"
    advice_text = f"{action}。"
    shares = int(holding.get("shares") or 0)
    cost = _as_float(holding.get("cost_price"))
    if shares > 0:
        advice_text += f" 当前持有{shares}股"
        if cost is not None and price is not None and cost > 0:
            profit_pct = (price / cost - 1) * 100
            advice_text += f"，成本价{_fmt_analysis_num(cost)}元，现价{_fmt_analysis_num(price)}元，浮盈{profit_pct:.2f}%"
        advice_text += "。"
    if action_reason:
        advice_text += f" {action_reason}"
    elif support is not None:
        advice_text += f" 若跌破支撑{_fmt_analysis_num(support)}且放量，应优先控制仓位。"

    risk_parts = risks[:3]
    if quality_flags:
        risk_parts.extend([f"数据标记：{flag}" for flag in quality_flags[:2]])
    if change_pct is not None and abs(change_pct) >= 5:
        risk_parts.append("短线波动较大")
    if main_flow is not None and main_flow < 0:
        risk_parts.append("主力资金流出")
    if not risk_parts:
        risk_parts = ["短线涨跌幅扩大时注意获利盘或恐慌盘扰动", "若跌破关键均线/支撑位需重新评估"]

    return "\n\n".join([
        "### 趋势判断\n" + trend_text,
        "### 资金态度\n" + funds_text,
        "### 热度评估\n" + heat_text,
        "### 操作建议\n" + advice_text,
        "### 风险提示\n" + "；".join(risk_parts) + "。",
    ])


def _merge_ai_analysis_with_snapshot(
    ai_result: dict | None,
    code,
    name,
    market,
    technical,
    holding=None,
    trade_date: str = "",
    analysis_snapshot: dict | None = None,
):
    result = dict(ai_result or {})
    base = _build_snapshot_ai_analysis(
        code,
        name,
        market,
        technical,
        holding=holding,
        trade_date=trade_date,
        analysis_snapshot=analysis_snapshot,
    )
    if not analysis_snapshot:
        result.setdefault("source", "deepseek")
        result.setdefault("analysis_date", trade_date or "")
        return result
    snap_dt = str(analysis_snapshot.get("analysis_date") or "")[:10]
    target_dt = str(trade_date or result.get("analysis_date") or "")[:10]
    if target_dt and snap_dt and snap_dt != target_dt and str(result.get("conclusion") or "").strip():
        # Never stamp stale-date snapshot action/scores onto today's live AI analysis
        result.setdefault("source", "deepseek")
        result["analysis_date"] = str(result.get("analysis_date") or target_dt)[:10]
        result["snapshot_stale"] = True
        result["snapshot_date"] = snap_dt
        return result
    merged = dict(base)
    merged.update({k: v for k, v in result.items() if v is not None})
    merged["source"] = result.get("source") or "deepseek+snapshot"
    merged["analysis_date"] = result.get("analysis_date") or base.get("analysis_date") or trade_date or ""
    return merged


def _load_stock_detail_payload(stock_code: str, mode: str | None = None, light: bool = False) -> dict:
    mode = mode or _portfolio_market_mode()
    trade_date = None if mode == "intraday" else _portfolio_close_trade_date()
    loader = StockDataLoader()
    if light:
        code = stock_code.strip().zfill(6)
        td = trade_date or _portfolio_close_trade_date()
        snapshot_trade_date = _latest_date_not_after("sm_stock_snapshot", td)
        basic_rows = _read_sql(
            "SELECT stock_code, short_name, exchange, list_date FROM si_all_code WHERE stock_code = :c",
            {"c": code},
        )
        basic = basic_rows[0] if basic_rows else {"stock_code": code, "short_name": code}
        industry_rows = _read_sql(
            "SELECT plate_name FROM si_stock_plate_east WHERE stock_code = :c AND plate_type = '行业' LIMIT 1",
            {"c": code},
        )
        concept_rows = _read_sql(
            "SELECT DISTINCT name FROM si_stock_concept_east WHERE stock_code = :c LIMIT 8",
            {"c": code},
        )
        market_rows = _read_sql(
            "SELECT price, close, change_pct, open, high, low, volume, amount, turnover_ratio, pre_close, "
            "market_cap, main_net_inflow, max_net_inflow, lg_net_inflow, mid_net_inflow, sm_net_inflow "
            "FROM sm_stock_snapshot WHERE stock_code = :c AND trade_date = :td LIMIT 1",
            {"c": code, "td": snapshot_trade_date},
        )
        kline_rows = _read_sql(
            "SELECT trade_date, open, close, high, low, volume, amount, change_pct, turnover_ratio, pre_close "
            "FROM sm_stock_kline WHERE stock_code = :c AND k_type = 1 AND adjust_type = 0 AND trade_date <= :td "
            "ORDER BY trade_date DESC LIMIT 25",
            {"c": code, "td": td},
        )
        share_rows = _read_sql(
            "SELECT total_shares, list_a_shares FROM si_stock_shares "
            "WHERE stock_code = :c ORDER BY change_date DESC, id DESC LIMIT 1",
            {"c": code},
        )
        flow_td_rows = _read_sql(
            "SELECT MAX(trade_date) AS d FROM sm_stock_capital_flow_daily WHERE stock_code = :c AND trade_date <= :td",
            {"c": code, "td": td},
        )
        flow_trade_date = str(flow_td_rows[0]["d"])[:10] if flow_td_rows and flow_td_rows[0].get("d") else td
        flow_rows = _read_sql(
            "SELECT main_net_inflow, max_net_inflow, lg_net_inflow, mid_net_inflow, sm_net_inflow, data_source "
            "FROM sm_stock_capital_flow_daily WHERE stock_code = :c AND trade_date = :td",
            {"c": code, "td": flow_trade_date},
        )
        flow_hist_rows = _read_sql(
            "SELECT main_net_inflow FROM sm_stock_capital_flow_daily "
            "WHERE stock_code = :c AND trade_date <= :td ORDER BY trade_date DESC LIMIT 20",
            {"c": code, "td": flow_trade_date or td},
        )
        fin_rows = _read_sql(
            "SELECT basic_eps, net_asset_ps, roe_wtd, roa_wtd, gross_margin, net_margin, "
            "total_rev, net_profit_attr_sh, total_rev_yoy_gr, net_profit_yoy_gr, report_date "
            "FROM si_stock_finance WHERE stock_code = :c AND report_date <= :td "
            "ORDER BY report_date DESC LIMIT 1",
            {"c": code, "td": td},
        )
        holder_rows = _read_sql(
            "SELECT report_date, holder_num, holder_num_change, pre_holder_num, holder_num_ratio, avg_free_shares "
            "FROM si_stock_holder WHERE stock_code = :c AND report_date <= :td "
            "ORDER BY report_date DESC LIMIT 1",
            {"c": code, "td": td},
        )
        snap_quote = market_rows[0] if market_rows else {}
        latest_kline = kline_rows[0] if kline_rows else {}
        kline_trade_date = str(latest_kline.get("trade_date") or "")[:10] if latest_kline else ""
        requested_td = td
        effective_quote_status = ""
        effective_quote_snapshot_at = ""
        live_cur = None
        if mode == "intraday":
            intraday_today = datetime.now(timezone(timedelta(hours=8))).date().isoformat()
            requested_td = intraday_today
            cur_rows = _read_sql(
                "SELECT price, `change`, change_pct, volume, amount, snapshot_at, etl_sync_at "
                "FROM sm_stock_current WHERE stock_code = :c LIMIT 1",
                {"c": code},
            )
            if cur_rows and cur_rows[0].get("price") is not None and float(cur_rows[0].get("price") or 0) > 0:
                cur_row = cur_rows[0]
                cur_ts = str(cur_row.get("snapshot_at") or cur_row.get("etl_sync_at") or "")
                if cur_ts[:10] == intraday_today:
                    live_cur = cur_row
                    effective_quote_snapshot_at = cur_ts
        if live_cur is not None:
            px_val = float(live_cur["price"])
            chg_raw = live_cur.get("change")
            pre_val = (
                round(px_val - float(chg_raw), 4)
                if chg_raw is not None
                else (latest_kline.get("close") if latest_kline else snap_quote.get("close"))
            )
            same_day_snap = snap_quote if str(snapshot_trade_date or "")[:10] == requested_td else {}
            quote = {
                "price": px_val,
                "close": px_val,
                "change_pct": live_cur.get("change_pct"),
                "open": same_day_snap.get("open"),
                "high": same_day_snap.get("high"),
                "low": same_day_snap.get("low"),
                "volume": live_cur.get("volume"),
                "amount": live_cur.get("amount"),
                "turnover_ratio": same_day_snap.get("turnover_ratio"),
                "pre_close": pre_val,
                "market_cap": same_day_snap.get("market_cap"),
            }
            effective_quote_date = requested_td
            effective_quote_source = "current"
            effective_detail_source = "intraday_light"
            effective_quote_status = "fresh"
        else:
            # Prefer canonical daily kline whenever it is strictly newer than stale sm_stock_snapshot (or snapshot is absent).
            use_kline_quote = bool(
                latest_kline and (not snap_quote or (kline_trade_date and kline_trade_date > str(snapshot_trade_date or "")))
            )
            if use_kline_quote:
                quote = {
                    "price": latest_kline.get("close"),
                    "close": latest_kline.get("close"),
                    "change_pct": latest_kline.get("change_pct"),
                    "open": latest_kline.get("open"),
                    "high": latest_kline.get("high"),
                    "low": latest_kline.get("low"),
                    "volume": latest_kline.get("volume"),
                    "amount": latest_kline.get("amount"),
                    "turnover_ratio": latest_kline.get("turnover_ratio"),
                    "pre_close": latest_kline.get("pre_close"),
                    "market_cap": None,
                }
                effective_quote_date = kline_trade_date or td
                effective_quote_source = "kline"
                effective_detail_source = "kline_light"
            else:
                quote = snap_quote
                effective_quote_date = snapshot_trade_date or td
                effective_quote_source = "snapshot"
                effective_detail_source = "snapshot_light"
            if mode == "intraday":
                effective_quote_status = "previous_close"
        shares = share_rows[0] if share_rows else {}
        fin = fin_rows[0] if fin_rows else {}
        holder = holder_rows[0] if holder_rows else {}
        price_val = float(quote.get("price") or 0)
        eps = float(fin.get("basic_eps") or 0)
        bvps = float(fin.get("net_asset_ps") or 0)
        total_shares = float(shares.get("total_shares") or 0)
        float_shares = float(shares.get("list_a_shares") or 0)
        pe_ttm_val = round(price_val / eps, 2) if eps and eps > 0 and price_val else None
        pb_val = round(price_val / bvps, 2) if bvps and bvps > 0 and price_val else None
        technical_light: dict = {}
        volume_ratio_val = None
        if kline_rows:
            closes = [float(r["close"]) for r in kline_rows if r.get("close") is not None]
            vols = [float(r["volume"]) for r in kline_rows if r.get("volume") is not None]
            lows = [float(r["low"]) for r in kline_rows[:10] if r.get("low") is not None]
            highs = [float(r["high"]) for r in kline_rows[:10] if r.get("high") is not None]
            ma5 = round(sum(closes[:5]) / len(closes[:5]), 2) if len(closes) >= 5 else None
            ma10 = round(sum(closes[:10]) / len(closes[:10]), 2) if len(closes) >= 10 else None
            ma20 = round(sum(closes[:20]) / len(closes[:20]), 2) if len(closes) >= 20 else None
            if len(vols) >= 6:
                avg5_prev = sum(vols[1:6]) / 5.0
                if avg5_prev > 0:
                    volume_ratio_val = round(vols[0] / avg5_prev, 2)
            technical_light = {
                "ma": {"ma5": ma5, "ma10": ma10, "ma20": ma20},
                "support": round(min(lows), 2) if lows else None,
                "resistance": round(max(highs), 2) if highs else None,
                "trend": {
                    "short": ("多头" if (ma5 and price_val >= ma5) else "偏弱") if ma5 else None,
                    "mid": ("多头" if (ma20 and price_val >= ma20) else "偏弱") if ma20 else None,
                    "long": ("多头" if (ma20 and ma5 and ma5 >= ma20) else "震荡") if (ma5 and ma20) else None,
                },
            }
        flow_vals_wan = [float(r.get("main_net_inflow") or 0) / 10000 for r in flow_hist_rows]
        flow_3d_val = round(sum(flow_vals_wan[:3]), 2) if len(flow_vals_wan) >= 3 else None
        flow_5d_val = round(sum(flow_vals_wan[:5]), 2) if len(flow_vals_wan) >= 5 else None
        flow_20d_val = round(sum(flow_vals_wan[:20]), 2) if len(flow_vals_wan) >= 5 else None
        payload = {
            "basic": basic,
            "market": {
                "price": quote.get("price"),
                "change_pct": quote.get("change_pct"),
                "open": quote.get("open"),
                "high": quote.get("high"),
                "low": quote.get("low"),
                "close": quote.get("price"),
                "pre_close": quote.get("pre_close"),
                "volume": quote.get("volume"),
                "amount": quote.get("amount"),
                "turnover_ratio": quote.get("turnover_ratio"),
                "volume_ratio": volume_ratio_val,
                "pe_ttm": pe_ttm_val,
                "pb": pb_val,
                "total_shares": total_shares,
                "float_shares": float_shares,
                "market_cap": quote.get("market_cap") or (round(price_val * total_shares, 2) if price_val and total_shares else None),
                "float_market_cap": round(price_val * float_shares, 2) if price_val and float_shares else None,
            },
            "capital": {
                "today": ({
                    "main_net_inflow": float(flow_rows[0].get("main_net_inflow") or 0) / 10000,
                    "max_net_inflow": float(flow_rows[0].get("max_net_inflow") or 0) / 10000,
                    "lg_net_inflow": float(flow_rows[0].get("lg_net_inflow") or 0) / 10000,
                    "mid_net_inflow": float(flow_rows[0].get("mid_net_inflow") or 0) / 10000,
                    "sm_net_inflow": float(flow_rows[0].get("sm_net_inflow") or 0) / 10000,
                    "data_source": flow_rows[0].get("data_source") or "east",
                } if flow_rows else {}),
                "flow_3d": flow_3d_val,
                "flow_5d": flow_5d_val,
                "flow_20d": flow_20d_val,
                "dragon_tiger": {"count_20d": 0, "inst_net_buy": None, "seats": []},
            },
            "finance": {"latest": fin, "quarters": [fin] if fin else []},
            "valuation": {
                "pe_ttm": pe_ttm_val,
                "pe_percentile": None,
                "pb": pb_val,
                "pb_percentile": None,
                "verdict": None,
            },
            "technical": technical_light,
            "news": {"notices": [], "news": []},
            "holder": holder,
            "holding": None,
            "industry": industry_rows[0].get("plate_name") if industry_rows else None,
            "concepts": [row.get("name") for row in concept_rows if row.get("name")],
            "trade_date": effective_quote_date,
            "requested_trade_date": requested_td,
            "quote_trade_date": effective_quote_date,
            "flow_trade_date": flow_trade_date,
            "quote_source": effective_quote_source,
            "quote_status": effective_quote_status,
            "quote_snapshot_at": effective_quote_snapshot_at,
            "detail_source": effective_detail_source,
            "hot_rank": {},
        }
    else:
        payload = loader.load_full_data(
            stock_code,
            trade_date=trade_date,
            use_realtime=(mode == "intraday"),
        )
    payload["capital"] = _legacy_capital_view(payload.get("capital"))
    return payload


def _generate_ai_analysis(
    code,
    name,
    market,
    capital,
    finance,
    valuation,
    technical,
    industry,
    concepts,
    holding=None,
    hot_rank=None,
    trade_date: str = "",
    analysis_snapshot: dict | None = None,
    prefer_snapshot: bool = False,
    mode: str = "",
    force: bool = False,
):
    """调用本机 Antigravity (Gemini Hydrogen) / DeepSeek 生成 AI 投资分析"""
    try:
        import httpx
        from server.engine.ai_copilot import generate_local_llm_text, is_local_agy_available

        api_key = (os.getenv("DEEPSEEK_API_KEY", "").strip() or _read_dotenv_key())
        if not api_key and not is_local_agy_available():
            return _build_snapshot_ai_analysis(
                code,
                name,
                market,
                technical,
                holding=holding,
                trade_date=trade_date,
                analysis_snapshot=analysis_snapshot,
                fallback_reason="未配置本地 AI 或 DEEPSEEK_API_KEY，当前改用分析快照回退结果。",
            )
        snap_dt = str((analysis_snapshot or {}).get("analysis_date") or "")[:10]
        snap_is_fresh = bool(analysis_snapshot and trade_date and snap_dt == str(trade_date)[:10])
        if prefer_snapshot and snap_is_fresh:
            return _build_snapshot_ai_analysis(
                code,
                name,
                market,
                technical,
                holding=holding,
                trade_date=trade_date,
                analysis_snapshot=analysis_snapshot,
                fallback_reason="已命中当日新鲜 AI 分析快照，秒级返回。",
            )

        # Dedicated AI-analysis cache decouples live 12s quote refreshes from 25-40s LLM calls,
        # keyed by mode so intraday analysis never lingers as post-close conclusion.
        hold_sig = (
            f"{int(holding.get('shares') or 0)}@{round(float(holding.get('cost_price') or 0), 2)}"
            if (holding and int(holding.get("shares") or 0) > 0)
            else "0"
        )
        mode_key = str(mode or _portfolio_market_mode()).strip() or "post_close"
        ai_cache_key = f"stock_detail_ai:{str(code).zfill(6)}:{str(trade_date or '')[:10]}:{mode_key}:{hold_sig}"
        if not force:
            cached_ai = _cache_get(
                ai_cache_key,
                ttl_seconds=_trading_live_ttl_seconds(43200, intraday_seconds=1500),
            )
            if isinstance(cached_ai, dict) and str(cached_ai.get("conclusion") or "").strip():
                return dict(cached_ai)

        # 构建摘要给AI
        summary_parts = []
        summary_parts.append(f"股票：{name}({code})，行业：{industry}，概念：{', '.join(concepts[:5]) if concepts else '无'}")

        if market:
            summary_parts.append(f"现价：{market.get('price')}，涨跌幅：{market.get('change_pct')}%，PE：{market.get('pe_ttm')}，PB：{market.get('pb')}，量比：{market.get('volume_ratio')}")

        if capital.get("today"):
            t = capital["today"]
            summary_parts.append(f"今日主力净流入：{t.get('main_net_inflow')}，大单：{t.get('lg_net_inflow')}，中单：{t.get('mid_net_inflow')}")
        if capital.get("flow_5d"):
            summary_parts.append(f"5日主力净流入：{capital['flow_5d']}，20日：{capital.get('flow_20d')}")
        if capital.get("dragon_tiger", {}).get("count_20d"):
            summary_parts.append(f"近20日龙虎榜：{capital['dragon_tiger']['count_20d']}次")

        latest_fin = finance.get("latest", {})
        if latest_fin:
            summary_parts.append(f"最新报告期：{latest_fin.get('report_date')}，营收同比：{latest_fin.get('total_rev_yoy_gr')}%，净利润同比：{latest_fin.get('net_profit_yoy_gr')}%，ROE：{latest_fin.get('roe_wtd')}%，毛利率：{latest_fin.get('gross_margin')}%")

        if valuation:
            summary_parts.append(f"PE分位：{valuation.get('pe_percentile')}%，PB分位：{valuation.get('pb_percentile')}%，估值：{valuation.get('verdict')}")

        if technical:
            t = technical.get("trend", {})
            summary_parts.append(f"趋势-短期：{t.get('short')}，中期：{t.get('mid')}，长期：{t.get('long')}")
            summary_parts.append(f"支撑位：{technical.get('support')}，压力位：{technical.get('resistance')}")
            rsi = technical.get("rsi", {})
            summary_parts.append(f"RSI6：{rsi.get('rsi6')}，RSI12：{rsi.get('rsi12')}")
            ma = technical.get("ma", {})
            summary_parts.append(f"MA5：{ma.get('ma5')}，MA10：{ma.get('ma10')}，MA20：{ma.get('ma20')}")

        # 热门排名
        try:
            hr = hot_rank or {}
            if (not hr) and trade_date:
                hot_rows = _read_sql("""
                    SELECT fused_rank, east_rank, ths_rank, total_score
                    FROM st_hot_rank_fused
                    WHERE stock_code = :c AND snapshot_date <= :td
                    ORDER BY snapshot_date DESC LIMIT 1
                """, {"c": code, "td": trade_date})
                hr = hot_rows[0] if hot_rows else {}
            if hr:
                summary_parts.append(f"融合热度排名：第{hr.get('fused_rank')}名，东方财富排名：{hr.get('east_rank')}，同花顺排名：{hr.get('ths_rank')}")
        except Exception as exc:
            _record_fallback('_generate_ai_analysis:3799', exc)

        # 持仓信息
        holding_prompt = ""
        if holding and holding.get("shares") and int(holding["shares"]) > 0:
            shares = int(holding["shares"])
            cost = float(holding.get("cost_price") or 0)
            price = float(market.get("price") or 0)
            profit_pct = round((price / cost - 1) * 100, 2) if cost > 0 and price > 0 else 0
            profit_amt = round((price - cost) * shares, 2) if cost > 0 else 0
            holding_prompt = f"""
【持仓信息】该用户当前持有此股票：
- 持仓数量：{shares}股
- 成本价：{cost}元
- 现价：{price}元
- 持仓盈亏：{profit_pct}%（{profit_amt}元）
- 短期支撑位：{technical.get('support')}元
- 短期压力位：{technical.get('resistance')}元

请基于以上所有数据，以一个全球顶尖交易员的视角，给出明确的操作建议：持有、加仓、还是减仓。
考虑因素：当前位置相对成本价的盈亏、估值是否合理、资金面方向、技术面趋势、支撑压力位。
"""

        summary_text = "\n".join(summary_parts)
        prompt = f"""你是一个全球顶尖的A股交易员和投资分析师。请根据以下数据，给出专业投资分析。你的分析要犀利、直接、有判断力，不要模棱两可。

{summary_text}
{holding_prompt}

请严格按照以下格式返回分析文本（不要返回JSON，直接返回文本；每段标题和顺序必须一致）：

### 趋势判断
[结合均线、量能、波动率分析当前走势格局，要引用具体数字如MA5价格、涨跌幅等]

### 资金态度
[分析主力资金流向，引用具体金额如"主力净流入XX亿"，判断资金态度]

### 热度评估
[分析市场关注度、概念热度、排名等]

### 操作建议
[如有持仓，给出详细的持仓操作建议，引用成本价、现价、盈亏比例、支撑压力位；如无持仓，给出买入/观望建议]

### 风险提示
[列出2-3个具体风险点，要具体不要泛泛而谈]"""

        # Local Antigravity first (without remote DeepSeek inside ai_copilot so DeepSeek is attempted at most once).
        content = ""
        ai_src = "antigravity"
        try:
            content, ai_src, _mdl = generate_local_llm_text(
                prompt, timeout_sec=40, allow_remote_fallback=False
            )
        except Exception:
            if not api_key:
                raise
            resp = httpx.post(
                "https://api.deepseek.com/chat/completions",
                headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                json={"model": "deepseek-chat", "messages": [{"role": "user", "content": prompt}], "temperature": 0.3},
                timeout=30,
            )
            content = resp.json()["choices"][0]["message"]["content"].strip()
            ai_src = "deepseek"
        # 清理可能的代码块标记
        if "```" in content:
            content = content.split("```")[1] if content.startswith("```") else content
            content = content.split("```")[0]
        merged_ai = _merge_ai_analysis_with_snapshot(
            {
                "conclusion": content.strip(),
                "source": ai_src,
                "analysis_date": str(trade_date or "")[:10] or None,
            },
            code,
            name,
            market,
            technical,
            holding=holding,
            trade_date=trade_date,
            analysis_snapshot=analysis_snapshot,
        )
        if isinstance(merged_ai, dict) and str(merged_ai.get("conclusion") or "").strip():
            _cache_set(ai_cache_key, merged_ai)
        return merged_ai
    except Exception as e:
        return _build_snapshot_ai_analysis(
            code,
            name,
            market,
            technical,
            holding=holding,
            trade_date=trade_date,
            analysis_snapshot=analysis_snapshot,
            fallback_reason=f"AI 分析请求失败，已切换为快照回退结果：{str(e)}",
        )


# ═══════════════════════════════════════════
# 复盘数据 API
# ═══════════════════════════════════════════

def _digest_as_legacy_review_row(digest: dict, *, pro: bool = False) -> dict:
    """Adapt a ready st_quant_review_digest row for legacy daily-review readers."""
    import json as _json

    def _obj(val: Any) -> dict:
        if isinstance(val, dict):
            return val
        if isinstance(val, str) and val.strip():
            try:
                parsed = _json.loads(val)
                return parsed if isinstance(parsed, dict) else {}
            except ValueError:
                return {}
        return {}

    market = _obj(digest.get("market_structure_json"))
    decision = market.get("decision_facts") if isinstance(market.get("decision_facts"), dict) else {}
    breadth = decision.get("breadth") if isinstance(decision.get("breadth"), dict) else {}
    turnover = decision.get("turnover") if isinstance(decision.get("turnover"), dict) else {}
    rotation = _obj(digest.get("industry_rotation_json"))
    r_date = str(digest.get("review_date") or "")[:10]
    total_amount = turnover.get("total_amount") or market.get("total_amount")
    if pro:
        return {
            "review_date": r_date,
            "up_count": breadth.get("up_count"),
            "down_count": breadth.get("down_count"),
            "flat_count": breadth.get("flat_count"),
            "volume_today": total_amount,
            "limit_up_count": None,
            "limit_down_count": None,
            "touch_limit_up": None,
            "broken_board_count": None,
            "seal_rate": None,
            "broken_rate": None,
            "max_boards": None,
            "breadth_status": market.get("status"),
            "sentiment_cycle": rotation.get("rotation_state") or rotation.get("status"),
            "market_temp_score": round(float(market["up_coverage"]) * 100.0, 1) if market.get("up_coverage") is not None else None,
            "summary": digest.get("compact_review") or "",
            "source": "st_quant_review_digest",
        }
    return {
        "review_date": r_date,
        "summary": digest.get("compact_review") or "",
        "compact_review": digest.get("compact_review") or "",
        "up_count": breadth.get("up_count"),
        "down_count": breadth.get("down_count"),
        "flat_count": breadth.get("flat_count"),
        "total_amount": total_amount,
        "return_median_pct": market.get("return_median_pct"),
        "publish_status": digest.get("publish_status"),
        "source": "st_quant_review_digest",
    }


@router.get("/hot-data/daily-review")
def daily_review(review_date: str = Query(default_factory=lambda: date.today().isoformat())):
    """每日复盘数据（优先返回不早于旧表的已就绪量化复盘摘要）"""
    try:
        rows = _read_sql("SELECT * FROM st_daily_review WHERE review_date = :d", {"d": review_date})
        if rows:
            return {"date": review_date, "data": rows, "total": len(rows)}

        digest_row = None
        try:
            cand, _ = _quant_review_lookup(review_date, 0)
            if cand and str(cand.get("publish_status") or "").lower() == "ready":
                digest_row = cand
        except Exception:
            digest_row = None

        fb = _fallback_date("st_daily_review", "review_date", review_date)
        digest_date = str((digest_row or {}).get("review_date") or "")[:10]
        if digest_row and (fb == review_date or digest_date >= fb):
            mapped = _digest_as_legacy_review_row(digest_row, pro=False)
            return {
                "date": digest_date,
                "fallback": digest_date != review_date,
                "source": "st_quant_review_digest",
                "data": [mapped],
                "total": 1,
            }
        if fb != review_date:
            rows = _read_sql("SELECT * FROM st_daily_review WHERE review_date = :d", {"d": fb})
            return {"date": fb, "fallback": True, "data": rows, "total": len(rows)}
        return {"date": review_date, "data": [], "total": 0}
    except Exception as e:
        return {"date": review_date, "data": [], "total": 0, "error": str(e)}


def _review_date_text(value: object, default: str) -> str:
    """Return a stable YYYY-MM-DD response value for DATE-like database values."""
    if value is None:
        return default
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        try:
            return str(isoformat())[:10]
        except (TypeError, ValueError):
            pass
    return str(value)[:10] or default


def _is_missing_review_table_error(exc: BaseException) -> bool:
    """Distinguish an undeployed digest table from operational DB failures."""
    original = getattr(exc, "orig", None)
    args = getattr(original or exc, "args", ())
    if args and args[0] == 1146:  # MySQL ER_NO_SUCH_TABLE
        return True
    message = str(exc).lower()
    return any(
        marker in message
        for marker in ("doesn't exist", "does not exist", "no such table", "undefined table")
    ) and "st_quant_review_digest" in message


def _quant_review_lookup(review_date: str, adjust_type: int = 0):
    """Atomically resolve an exact digest or the latest earlier ready digest.

    An exact blocked row is intentionally returned as-is.  This keeps a failed
    target-date quality gate from being hidden by older prose.
    """
    # Deferred join: sort only PK columns (review_date, adjust_type) before
    # fetching the ~250KB MEDIUMTEXT/LONGTEXT payload for the single winner row.
    rows = _read_sql(
        """
        SELECT d.*
        FROM st_quant_review_digest AS d
        INNER JOIN (
            SELECT review_date, adjust_type
            FROM st_quant_review_digest
            WHERE adjust_type = :adjust_type
              AND (
                  review_date = :d
                  OR (review_date < :d AND publish_status = 'ready')
              )
            ORDER BY (review_date = :d) DESC, review_date DESC
            LIMIT 1
        ) AS picked
          ON d.review_date = picked.review_date
         AND d.adjust_type = picked.adjust_type
        """,
        {"d": review_date, "adjust_type": adjust_type},
    )
    if not rows:
        return None, False
    row = rows[0]
    resolved_date = _review_date_text(row.get("review_date"), review_date)
    return row, resolved_date != review_date


def _resolve_weekly_strategy_anchor(today: date, now: datetime) -> date:
    """Prefer current week when all its trading sessions have already closed (e.g. Sat/Sun or Fri >=15:00)."""
    this_monday = today - timedelta(days=today.weekday())
    this_sunday = this_monday + timedelta(days=6)
    try:
        cal_rows = _read_sql(
            "SELECT /*+ MAX_EXECUTION_TIME(1500) */ trade_date, trade_status "
            "FROM si_trade_calendar WHERE trade_date BETWEEN :s AND :e ORDER BY trade_date",
            {"s": this_monday, "e": this_sunday},
        )
        sessions = [r["trade_date"] for r in cal_rows if r.get("trade_status") == 1]
        if sessions:
            last_s = sessions[-1]
            if last_s < today or (last_s == today and now.hour >= 15):
                return today
    except Exception as exc:
        logger.debug("_resolve_weekly_strategy_anchor calendar query failed: %s", type(exc).__name__)
    if today.weekday() >= 5:
        return today
    return today - timedelta(days=today.weekday() + 1)


@router.get("/hot-data/weekly-strategy")
def weekly_strategy(week_of: date | None = Query(default=None)):
    """Read one closed calendar week with no prior-date substitution."""
    from biz.review.weekly_strategy import INDEX_NAMES, build_weekly_strategy

    now = datetime.now(timezone(timedelta(hours=8)))
    today = now.date()
    anchor = week_of or _resolve_weekly_strategy_anchor(today, now)
    start = anchor - timedelta(days=anchor.weekday())
    end = start + timedelta(days=6)
    if start > today:
        raise HTTPException(status_code=422, detail="所选自然周尚未开始")
    prior_start = start - timedelta(days=7)
    params = {"prior": prior_start, "start": start, "end": end}
    calendar = _read_sql(
        "SELECT /*+ MAX_EXECUTION_TIME(2500) */ trade_date, trade_status FROM si_trade_calendar "
        "WHERE trade_date BETWEEN :prior AND :end ORDER BY trade_date LIMIT 15", params,
    )
    expected = {prior_start + timedelta(days=index) for index in range(14)}
    if len(calendar) != len(expected) or {row["trade_date"] for row in calendar} != expected:
        raise HTTPException(status_code=503, detail="交易日历不完整，无法确定本周和前周交易日")
    sessions = [row["trade_date"] for row in calendar if row["trade_status"] == 1]
    week_sessions = [day for day in sessions if day >= start]
    if week_sessions:
        last_session = week_sessions[-1]
        if last_session > today or (last_session == today and now.hour < 15):
            raise HTTPException(status_code=409, detail="所选周仍有未收盘交易日")

    errors = {}

    def read_source(stage, sql, bindings):
        try:
            return _read_sql(sql, bindings)
        except Exception:
            logger.exception("Weekly strategy source failed: %s", stage)
            errors[stage] = "读取失败"
            return []

    digests = read_source(
        "review",
        "SELECT /*+ MAX_EXECUTION_TIME(2500) */ review_date, publish_status, data_cutoff_at, generated_at, "
        "market_structure_json, industry_rotation_json FROM st_quant_review_digest "
        "WHERE adjust_type = 0 AND review_date BETWEEN :prior AND :end ORDER BY review_date LIMIT 14",
        params,
    )
    codes = {f"code{index}": code for index, code in enumerate(INDEX_NAMES)}
    placeholders = ", ".join(f":{key}" for key in codes)
    previous_sessions = [day for day in sessions if day < start]
    base = previous_sessions[-1] if previous_sessions else start
    indices = read_source(
        "indices",
        "SELECT /*+ MAX_EXECUTION_TIME(2500) */ index_code, trade_date, MAX(close) AS close FROM sm_index_kline "
        f"WHERE k_type = 1 AND index_code IN ({placeholders}) AND trade_date BETWEEN :base AND :end "
        "GROUP BY index_code, trade_date ORDER BY trade_date, index_code LIMIT 100",
        {**codes, "base": base, "end": end},
    )
    margins = read_source(
        "margin",
        "SELECT /*+ MAX_EXECUTION_TIME(2500) */ trade_date, rzye, etl_sync_at FROM st_securities_margin "
        "WHERE trade_date BETWEEN :start AND :end ORDER BY trade_date LIMIT 7",
        params,
    )
    return build_weekly_strategy(
        week_start=start, calendar=calendar, digests=digests, indices=indices,
        margins=margins, source_errors=errors,
    )


@router.get("/hot-data/daily-review/quant")
def quant_daily_review(
    review_date: str = Query(default_factory=lambda: date.today().isoformat()),
    adjust_type: int = Query(default=0),
):
    """Quality-gated compact quantitative review, with explicit fallback state."""
    try:
        row, fallback = _quant_review_lookup(review_date, adjust_type)
        if row is None:
            return {
                "date": review_date,
                "requested_date": review_date,
                "fallback": False,
                "data": [],
                "total": 0,
            }
        resolved_date = _review_date_text(row.get("review_date"), review_date)
        return {
            "date": resolved_date,
            "requested_date": review_date,
            "fallback": bool(fallback),
            "data": [row],
            "total": 1,
        }
    except Exception as e:
        return {
            "date": review_date,
            "requested_date": review_date,
            "fallback": False,
            "data": [],
            "total": 0,
            "unavailable": _is_missing_review_table_error(e),
            "error": str(e),
        }


import threading

_SECTOR_FLOW_CACHE_LOCK = threading.Lock()
_SECTOR_FLOW_INTRADAY_CACHE: OrderedDict[tuple[str, str], tuple[float | None, dict]] = OrderedDict()
_SW_INDUSTRY_MAP_CACHE: dict[str, tuple[float, dict[str, str], dict[str, list[str]]]] = {}
_SECTOR_FLOW_JOBS_LOCK = threading.Lock()
_SECTOR_FLOW_JOBS: dict[tuple[str, str], dict] = {}
_SECTOR_FLOW_CODE_CHUNK_SIZE = 10


def _sector_flow_sample_times(trade_date: str) -> list[str]:
    times = [f"{trade_date} 09:31:00"]
    for h, m_start, m_end in ((9, 35, 55), (10, 0, 55), (11, 0, 30), (13, 5, 55), (14, 0, 55), (15, 0, 0)):
        for m in range(m_start, m_end + 1, 5):
            times.append(f"{trade_date} {h:02d}:{m:02d}:00")
    return times


def _sector_flow_disk_path(trade_date: str, level_key: str):
    import tempfile
    from pathlib import Path

    safe_date = date.fromisoformat(str(trade_date)[:10]).isoformat()
    safe_level = "sw1" if level_key == "sw1" else "sw2"
    preferred_dir = Path("/var/lib/probiga/cache/sector_flow_intraday_v1")
    try:
        if not (os.path.lexists(preferred_dir) and preferred_dir.is_symlink()):
            preferred_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            if os.access(preferred_dir, os.W_OK):
                return preferred_dir / f"{safe_date}_{safe_level}.json"
    except Exception as exc:
        logger.debug("_sector_flow_disk_path preferred_dir probe failed: %s", type(exc).__name__)
    uid_suffix = getattr(os, "geteuid", lambda: os.getpid())()
    fallback_dir = Path(tempfile.gettempdir()) / f"probiga_sector_flow_cache_v1_{uid_suffix}"
    if os.path.lexists(fallback_dir) and fallback_dir.is_symlink():
        raise RuntimeError("sector flow cache directory must not be a symlink")
    fallback_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    return fallback_dir / f"{safe_date}_{safe_level}.json"


def _compute_sector_flow_intraday(
    engine,
    target: str,
    level_key: str,
    ind_type: str,
    progress_cb=None,
) -> dict:
    import time
    from collections import defaultdict
    from concurrent.futures import ThreadPoolExecutor
    from sqlalchemy import bindparam, text as sa_text

    now_mono = time.monotonic()
    sw_cached = _SW_INDUSTRY_MAP_CACHE.get(ind_type)
    if sw_cached is not None and now_mono < sw_cached[0]:
        code_to_ind, ind_to_codes = sw_cached[1], sw_cached[2]
    else:
        with engine.connect() as conn:
            sw_rows = conn.execute(
                sa_text("SELECT /*+ MAX_EXECUTION_TIME(15000) */ stock_code, industry_name FROM si_industry_sw WHERE industry_type=:t"),
                {"t": ind_type},
            ).fetchall()
        code_to_ind = {}
        ind_to_codes = defaultdict(list)
        for code, ind in sw_rows:
            c_str, i_str = str(code), str(ind)
            code_to_ind[c_str] = i_str
            ind_to_codes[i_str].append(c_str)
        if code_to_ind:
            _SW_INDUSTRY_MAP_CACHE[ind_type] = (now_mono + 3600.0, code_to_ind, dict(ind_to_codes))

    flow_engine = (
        get_minute_engine()
        if getattr(getattr(engine, "dialect", None), "name", "") == "mysql" and engine is get_engine()
        else engine
    )
    with flow_engine.connect() as conn:
        daily_rows = conn.execute(
            sa_text("SELECT /*+ MAX_EXECUTION_TIME(15000) */ stock_code, main_net_inflow FROM sm_stock_capital_flow_daily WHERE trade_date=:d"),
            {"d": target},
        ).fetchall()
    if not daily_rows:
        return {"status": "empty", "trade_date": target, "level": level_key, "level_label": ind_type, "times": [], "series": []}

    ind_totals: dict[str, float] = defaultdict(float)
    for code, val in daily_rows:
        ind = code_to_ind.get(str(code))
        if ind and val is not None:
            ind_totals[ind] += float(val)
    ranked = sorted(ind_totals.items(), key=lambda x: x[1], reverse=True)
    top_in = [x for x in ranked[:8] if x[1] > 0]
    top_out = [x for x in ranked[-5:] if x[1] < 0]
    chosen = [(name, "in", total) for name, total in top_in] + [(name, "out", total) for name, total in reversed(top_out)]
    chosen_with_codes = [(name, direction, ind_to_codes.get(name) or []) for name, direction, _ in chosen if ind_to_codes.get(name)]
    if not chosen_with_codes:
        return {"status": "empty", "trade_date": target, "level": level_key, "level_label": ind_type, "times": [], "series": []}

    total_industries = len(chosen_with_codes)
    if progress_cb is not None:
        progress_cb(0, total_industries)

    allowed_hhmm = {ts[11:16] for ts in _sector_flow_sample_times(target)}
    t_start = f"{target} 09:30:00"
    t_end = f"{target} 15:00:00"
    is_mysql = getattr(getattr(flow_engine, "dialect", None), "name", "") == "mysql"
    index_hint = " FORCE INDEX (idx_scfm_code_time)" if is_mysql else ""
    hhmm_expr = "DATE_FORMAT(trade_time, '%H:%i')" if is_mysql else "SUBSTR(trade_time, 12, 5)"
    stmt = sa_text(
        f"SELECT /*+ MAX_EXECUTION_TIME(25000) */ {hhmm_expr} AS hhmm, "
        "SUM(main_net_inflow) AS net_flow "
        f"FROM sm_stock_capital_flow_min{index_hint} "
        "WHERE stock_code IN :codes AND trade_time >= :t0 AND trade_time <= :t1 "
        "GROUP BY trade_time"
    ).bindparams(bindparam("codes", expanding=True))

    done_lock = threading.Lock()
    done_count = [0]

    def _query_one_industry(item: tuple[str, str, list[str]]) -> tuple[str, str, dict[str, float]]:
        ind_name, direction, codes = item
        totals_by_hhmm: dict[str, float] = defaultdict(float)
        with flow_engine.connect() as conn:
            for offset in range(0, len(codes), _SECTOR_FLOW_CODE_CHUNK_SIZE):
                chunk = codes[offset:offset + _SECTOR_FLOW_CODE_CHUNK_SIZE]
                rows = conn.execute(stmt, {"codes": chunk, "t0": t_start, "t1": t_end}).fetchall()
                for hhmm_raw, net_flow in rows:
                    hhmm = str(hhmm_raw)
                    if hhmm in allowed_hhmm and net_flow is not None:
                        totals_by_hhmm[hhmm] += float(net_flow)
        pts = {hhmm: round(val / 1e8, 2) for hhmm, val in totals_by_hhmm.items()}
        if progress_cb is not None:
            with done_lock:
                done_count[0] += 1
                progress_cb(done_count[0], total_industries)
        return ind_name, direction, pts

    raw_series = [_query_one_industry(item) for item in chosen_with_codes]

    all_hhmm: set[str] = set()
    for _, _, pts in raw_series:
        all_hhmm.update(pts.keys())
    if not all_hhmm:
        return {"status": "empty", "trade_date": target, "level": level_key, "level_label": ind_type, "times": [], "series": []}
    sorted_times = ["09:30"] + sorted(all_hhmm)
    series = []
    for ind_name, direction, pts in raw_series:
        vals = [0.0]
        last = 0.0
        for hhmm in sorted_times[1:]:
            if hhmm in pts:
                last = pts[hhmm]
            vals.append(last)
        am_idx = max((i for i, t in enumerate(sorted_times) if t <= "11:30"), default=0)
        series.append({
            "name": ind_name,
            "direction": direction,
            "final_yi": vals[-1],
            "am_yi": vals[am_idx],
            "values": vals,
        })
    series.sort(key=lambda s: s["final_yi"], reverse=True)
    inflows = [s for s in series if s["final_yi"] > 0]
    outflows = [s for s in series if s["final_yi"] < 0]
    return {
        "status": "ok",
        "trade_date": target,
        "level": level_key,
        "level_label": ind_type,
        "times": sorted_times,
        "series": series,
        "top_in": {"name": inflows[0]["name"], "value_yi": inflows[0]["final_yi"]} if inflows else None,
        "top_out": {"name": outflows[-1]["name"], "value_yi": outflows[-1]["final_yi"]} if outflows else None,
        "top4_in_total_yi": round(sum(s["final_yi"] for s in inflows[:4]), 2) if inflows else 0.0,
    }


def _store_sector_flow_cache(target: str, level_key: str, payload: dict) -> None:
    import json
    import time

    cache_key = (target, level_key)
    times = payload.get("times") or []
    is_ok = payload.get("status") == "ok" and bool(payload.get("series"))
    is_sealed = is_ok and (target < date.today().isoformat() or ("15:00" in times and len(times) >= 45))
    exp_mono = None if is_sealed else time.monotonic() + 180.0
    with _SECTOR_FLOW_CACHE_LOCK:
        _SECTOR_FLOW_INTRADAY_CACHE[cache_key] = (exp_mono, payload)
        _SECTOR_FLOW_INTRADAY_CACHE.move_to_end(cache_key)
        while len(_SECTOR_FLOW_INTRADAY_CACHE) > 32:
            _SECTOR_FLOW_INTRADAY_CACHE.popitem(last=False)
    if is_sealed:
        tmp_path = None
        try:
            disk_path = _sector_flow_disk_path(target, level_key)
            if os.path.lexists(disk_path) and disk_path.is_symlink():
                raise RuntimeError("sector flow cache target must not be a symlink")
            tmp_path = disk_path.with_name(f".{disk_path.name}.{_uuid.uuid4().hex}.tmp")
            tmp_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp_path, disk_path)
            tmp_path = None
        except Exception as exc:
            logger.warning("_store_sector_flow_cache disk write failed: %s", type(exc).__name__)
        finally:
            if tmp_path is not None and tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass


def _start_sector_flow_job(target: str, level_key: str, ind_type: str, force: bool = False) -> dict:
    import time

    cache_key = (target, level_key)
    now_mono = time.monotonic()
    with _SECTOR_FLOW_JOBS_LOCK:
        existing = _SECTOR_FLOW_JOBS.get(cache_key)
        if existing is not None:
            if existing.get("state") == "running":
                return dict(existing)
            if existing.get("state") == "failed" and not force and (now_mono - float(existing.get("updated_at") or 0.0)) < 30.0:
                return dict(existing)
        job = {"state": "running", "done": 0, "total": 13, "error": None, "updated_at": now_mono}
        _SECTOR_FLOW_JOBS[cache_key] = job

    def _progress(done: int, total: int) -> None:
        with _SECTOR_FLOW_JOBS_LOCK:
            cur = _SECTOR_FLOW_JOBS.get(cache_key)
            if cur is not None:
                cur["done"] = done
                cur["total"] = total
                cur["updated_at"] = time.monotonic()

    def _runner() -> None:
        try:
            payload = _compute_sector_flow_intraday(get_engine(), target, level_key, ind_type, progress_cb=_progress)
            _store_sector_flow_cache(target, level_key, payload)
            with _SECTOR_FLOW_JOBS_LOCK:
                _SECTOR_FLOW_JOBS.pop(cache_key, None)
        except Exception as exc:
            logger.exception("sector-flow-intraday build failed for %s %s", target, level_key)
            with _SECTOR_FLOW_JOBS_LOCK:
                _SECTOR_FLOW_JOBS[cache_key] = {
                    "state": "failed",
                    "done": 0,
                    "total": 0,
                    "error": type(exc).__name__,
                    "updated_at": time.monotonic(),
                }

    threading.Thread(target=_runner, name=f"sector-flow-{target}-{level_key}", daemon=True).start()
    return dict(job)


@router.get("/hot-data/daily-review/sector-flow-intraday")
def daily_review_sector_flow_intraday(
    review_date: str = Query(default_factory=lambda: date.today().isoformat()),
    level: str = Query(default="sw2"),
    force: bool = Query(default=False),
):
    """Intraday cumulative main net capital flow curves for top inflow/outflow SW industries."""
    import json
    import time

    target = str(review_date or "")[:10]
    try:
        date.fromisoformat(target)
    except ValueError:
        return {"status": "invalid_date", "trade_date": target, "series": []}
    level_key = "sw1" if level == "sw1" else "sw2"
    ind_type = "申万一级" if level_key == "sw1" else "申万二级"
    cache_key = (target, level_key)
    now_mono = time.monotonic()

    if not force:
        with _SECTOR_FLOW_CACHE_LOCK:
            mem_entry = _SECTOR_FLOW_INTRADAY_CACHE.get(cache_key)
            if mem_entry is not None and (mem_entry[0] is None or now_mono < mem_entry[0]):
                _SECTOR_FLOW_INTRADAY_CACHE.move_to_end(cache_key)
                return mem_entry[1]

        try:
            disk_path = _sector_flow_disk_path(target, level_key)
            if not (os.path.lexists(disk_path) and disk_path.is_symlink()) and disk_path.is_file():
                disk_payload = json.loads(disk_path.read_text(encoding="utf-8"))
                if isinstance(disk_payload, dict) and disk_payload.get("status") == "ok" and disk_payload.get("series"):
                    with _SECTOR_FLOW_CACHE_LOCK:
                        _SECTOR_FLOW_INTRADAY_CACHE[cache_key] = (None, disk_payload)
                        _SECTOR_FLOW_INTRADAY_CACHE.move_to_end(cache_key)
                        while len(_SECTOR_FLOW_INTRADAY_CACHE) > 32:
                            _SECTOR_FLOW_INTRADAY_CACHE.popitem(last=False)
                    return disk_payload
        except Exception as exc:
            logger.debug("daily_review_sector_flow_intraday disk cache read failed: %s", type(exc).__name__)

    job = _start_sector_flow_job(target, level_key, ind_type, force=force)
    if job.get("state") == "failed":
        return {
            "status": "error",
            "trade_date": target,
            "level": level_key,
            "level_label": ind_type,
            "series": [],
            "error": job.get("error") or "BuildFailed",
        }
    return {
        "status": "computing",
        "trade_date": target,
        "level": level_key,
        "level_label": ind_type,
        "progress": {"done": int(job.get("done") or 0), "total": int(job.get("total") or 13)},
        "times": [],
        "series": [],
    }


@router.get("/hot-data/research-radar")
def research_radar(trade_date: str = Query(default=None)):
    """研报/博主/财报趋势雷达，用于网站、早报和晚报统一展示。"""
    try:
        from biz.research_radar.radar import build_research_radar

        return build_research_radar(get_engine(), trade_date)
    except Exception as e:
        return {
            "trade_date": trade_date or date.today().isoformat(),
            "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "source_signals": [],
            "report_sources": [],
            "themes": [],
            "stock_pool": [],
            "quant_research": {
                "status": "DATA_UNAVAILABLE",
                "candidate_count": 0,
                "candidates": [],
                "research_only": True,
                "automatic_real_order_submission": False,
                "real_order_authority": False,
            },
            "quant_research_candidates": [],
            "error": str(e),
        }


@router.get("/hot-data/premarket-theme-forecast")
def premarket_theme_forecast(session_date: str = Query(default=None)):
    """读取已冻结的09:08盘前主题预判，指定日期时仅返回当日批次。"""
    try:
        from biz.premarket.theme_forecast import load_premarket_theme_forecast

        return load_premarket_theme_forecast(
            get_engine(),
            session_date,
            allow_fallback=False,
        )
    except Exception as e:
        return {
            "requested_date": session_date or date.today().isoformat(),
            "session_date": session_date or date.today().isoformat(),
            "stage": "PREMARKET_0908",
            "fallback": False,
            "themes": [],
            "stock_candidates": [],
            "total": 0,
            "error": str(e),
        }


@router.get("/hot-data/daily-review-dates")
def daily_review_dates():
    """复盘数据可用日期列表"""
    dates: set[str] = set()
    errors: list[str] = []
    for table_name in ("st_quant_review_digest", "st_daily_review"):
        try:
            rows = _read_sql(
                f"SELECT DISTINCT review_date AS d FROM {table_name} ORDER BY review_date DESC"
            )
            dates.update(
                _review_date_text(row.get("d"), "")
                for row in rows
                if row.get("d") is not None
            )
        except Exception as exc:
            errors.append(f"{table_name}: {exc}")

    result = {"dates": sorted((item for item in dates if item), reverse=True)}
    if errors:
        result["warnings"] = errors
    return result


@router.post("/hot-data/daily-review/generate")
def generate_daily_review(
    review_date: str = Query(default_factory=lambda: date.today().isoformat()),
    force: bool = False,
):
    """通过生产调度器异步生成复盘数据。"""
    launch_options = {}
    if force:
        from biz.review.research_flow import load_digest
        from server.common.authoritative_market_clock import authoritative_closed_trade_date

        engine = get_engine()
        latest = authoritative_closed_trade_date(engine)
        if not latest:
            raise HTTPException(status_code=503, detail="无法核实最近已收盘交易日")
        if review_date != latest:
            raise HTTPException(status_code=409, detail="强制重算仅限最近已收盘交易日")
        existing = load_digest(engine, review_date, required=False)
        if existing and existing["factor_validation_json"].get("early_briefing"):
            raise HTTPException(status_code=409, detail="后续早报已发布，已保留原复盘及早报")
        launch_options["script_args_override"] = "--force"
    try:
        result = _launch_registered_scheduler_task(
            task_type="daily_review",
            expected_script_path="biz/review/generate.py",
            run_date=review_date,
            **launch_options,
        )
        launch_status = str(result.get("status") or "error")
        accepted = bool(result.get("accepted"))
        return {
            **result,
            "date": review_date,
            "status": launch_status,
            "launch_status": launch_status,
            "duration": 0,
            "output": (
                "复盘生成任务已提交后台执行"
                if accepted
                else str(result.get("error") or launch_status)
            ),
        }
    except Exception as e:
        return {
            "accepted": False,
            "date": review_date,
            "status": "error",
            "launch_status": "error",
            "job_id": "",
            "output": str(e),
        }


@router.get("/hot-data/daily-review/print")
def print_daily_review(review_date: str = Query(default_factory=lambda: date.today().isoformat())):
    """复盘数据打印页 — 含图表"""
    try:
        canonical_date = date.fromisoformat(str(review_date or "").strip()).isoformat()
    except ValueError:
        return Response("<h2>日期参数无效，请使用 YYYY-MM-DD</h2>".encode("utf-8"),
                        status_code=400, media_type="text/html; charset=utf-8")
    esc = lambda v: _html.escape(str(v if v is not None else ""), quote=True)
    try:
        rows = _read_sql("SELECT * FROM st_daily_review WHERE review_date = :d", {"d": canonical_date})
        if rows:
            r = rows[0]
        else:
            digest_row = None
            try:
                cand, _ = _quant_review_lookup(canonical_date, 0)
                if cand and str(cand.get("publish_status") or "").lower() == "ready":
                    digest_row = cand
            except Exception:
                digest_row = None
            if not digest_row:
                return HTMLResponse("<h2>暂无数据</h2>")
            mapped = _digest_as_legacy_review_row(digest_row, pro=False)
            up_cnt = mapped.get("up_count")
            down_cnt = mapped.get("down_count")
            flat_cnt = mapped.get("flat_count")
            total_cnt = (up_cnt or 0) + (down_cnt or 0) + (flat_cnt or 0)
            r = {
                **mapped,
                "review_content": mapped.get("compact_review") or "",
                "market_heat": round(float(up_cnt) * 100.0 / total_cnt, 1) if up_cnt is not None and total_cnt > 0 else 0,
                "market_heat_note": f"上涨{up_cnt} 下跌{down_cnt}" if up_cnt is not None and down_cnt is not None else "",
            }

        def jl(key):
            v = r.get(key)
            if v is None: return []
            if isinstance(v, list): return v
            if isinstance(v, dict): return [v]
            if isinstance(v, str):
                try:
                    return json.loads(v)
                except (TypeError, json.JSONDecodeError) as exc:
                    logger.debug("Failed to parse review sector JSON field %s: %s", key, exc)
                    return []
            return []

        hot = jl("hot_sectors")
        cold = jl("cold_sectors")
        vol_up = jl("volume_up_sectors")
        vol_down = jl("volume_down_sectors")
        idx_a = jl("index_analysis")

        heat_pct = float(r.get("market_heat") or 0)
        total_amt = float(r.get("total_amount") or 0)
        idx_name = str(r.get("index_name") or "中证1000")
        idx_price = float(r.get("index_price") or 0)
        idx_chg = float(r.get("index_change_pct") or 0)
        sideline = float(r.get("sideline_ratio") or 0)

        heat_note = str(r.get("market_heat_note") or "")
        up_count = 0; down_count = 0
        import re as _re
        m = _re.search(r"上涨([\d.]+)", heat_note)
        if m: up_count = int(float(m.group(1)))
        m = _re.search(r"下跌([\d.]+)", heat_note)
        if m: down_count = int(float(m.group(1)))

        charts_html = ""
        if _CHARTS_AVAILABLE:
            try:
                b64 = chart_market_heat(heat_pct, up_count or 500, down_count or 4000, total_amt,
                                        idx_name, idx_price, idx_chg, sideline)
                charts_html += f'<img src="{b64}" style="width:100%;max-width:900px;margin:8px 0">'
            except Exception as e:
                charts_html += f"<!-- market chart err: {e} -->"

            try:
                combined = hot[:8] + cold[:8]
                combined.sort(key=lambda x: float(x.get("change_pct", 0) or 0))
                b64 = chart_sector_bars(hot[:8], cold[:8])
                charts_html += f'<img src="{b64}" style="width:100%;max-width:800px;margin:8px 0">'
            except Exception as e:
                charts_html += f"<!-- sector chart err: {e} -->"

            ia = idx_a[0] if idx_a else {}
            ma20 = float(ia.get("ma20", 0) or 0)
            level = str(ia.get("level") or "均线附近")
            if idx_price > 0 and ma20 > 0:
                try:
                    b64 = chart_index_position(idx_price, ma20, level, idx_name)
                    charts_html += f'<img src="{b64}" style="width:100%;max-width:800px;margin:8px 0">'
                except Exception as e:
                    charts_html += f"<!-- index chart err: {e} -->"

            if vol_up or vol_down:
                try:
                    b64 = chart_volume_tags(vol_up, vol_down)
                    charts_html += f'<img src="{b64}" style="width:100%;max-width:800px;margin:8px 0">'
                except Exception as e:
                    charts_html += f"<!-- volume chart err: {e} -->"

        amt = f"{total_amt/1e8:.0f}亿"
        heat = f"{heat_pct:.1f}%"

        def tag_list(items):
            if not items: return ""
            return " ".join([f"<span class='tag'>{esc(s.get('name','-') if isinstance(s,dict) else s)}</span>" for s in items])

        html = f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>复盘数据 | {esc(canonical_date)}</title>
<style>
*{{margin:0;padding:0;box-sizing:border-box}}
body{{font-family:'Microsoft YaHei','PingFang SC',sans-serif;background:#1a1a2e;padding:16px;color:#e0e0e0}}
.page{{max-width:960px;margin:0 auto;background:#16213e;padding:28px 36px;border-radius:10px;box-shadow:0 2px 16px rgba(0,0,0,.4)}}
h1{{font-size:22px;color:#e0e0e0;margin-bottom:4px;border-bottom:2px solid #1a73e8;padding-bottom:10px}}
.sub{{font-size:12px;color:#888;margin-bottom:20px}}
h2{{font-size:16px;color:#e0e0e0;margin:22px 0 10px;padding-left:8px;border-left:3px solid #1a73e8}}
.cards{{display:flex;flex-wrap:wrap;gap:10px;margin-bottom:10px}}
.card{{flex:1;min-width:100px;background:#1a1a2e;padding:12px 14px;border-radius:6px;text-align:center;border:1px solid #2a2a4e}}
.card .label{{font-size:11px;color:#888;margin-bottom:4px}}
.card .val{{font-size:17px;font-weight:700}}
.val.blue{{color:#1a73e8}}.val.red{{color:#e53935}}.val.green{{color:#43a047}}.val.orange{{color:#ff9800}}
.note{{font-size:13px;color:#aaa;line-height:1.6;margin:8px 0 18px}}
table{{width:100%;border-collapse:collapse;font-size:13px;margin:8px 0 14px}}
th,td{{padding:6px 10px;text-align:left;border-bottom:1px solid #2a2a4e}}
th{{color:#888;font-weight:500;font-size:12px}}
.up{{color:#e53935;font-weight:600}}.down{{color:#43a047;font-weight:600}}
.tag{{display:inline-block;background:#1a1a2e;color:#1a73e8;padding:3px 8px;border-radius:3px;margin:2px;font-size:12px;border:1px solid #2a2a4e}}
.tech{{background:#1a1a2e;padding:10px 14px;border-radius:6px;margin:6px 0;font-size:13px;color:#aaa;border:1px solid #2a2a4e}}
.summary{{background:#1a1a2e;border-left:3px solid #1a73e8;padding:12px 16px;border-radius:4px;margin:12px 0;font-size:13px;color:#aaa;line-height:1.8;white-space:pre-wrap}}
.disclaimer{{font-size:11px;color:#666;margin-top:18px;text-align:center}}
.img-chart{{display:block;width:100%%;max-width:900px;margin:10px auto;border-radius:6px}}
@media print{{
  body{{background:#fff;padding:0;color:#222}}
  .page{{background:#fff;box-shadow:none;border-radius:0;padding:20px 30px;border:1px solid #ddd}}
  .card{{background:#f8f9fc;border:1px solid #e0e0e0}}
  .card .label{{color:#666}}.card .val.blue{{color:#1a73e8}}.card .val.red{{color:#e53935}}.card .val.green{{color:#43a047}}.card .val.orange{{color:#e65100}}
  h1,h2,.note,.tech,.summary{{color:#222}}
  .note{{color:#555}}.tag{{background:#e8f0fe}}.tech,.summary{{color:#555;background:#f8f9fc;border-color:#e0e0e0}}
  th,td{{border-color:#e0e0e0}}th{{color:#666}}
  .disclaimer{{color:#999}}
  .img-chart{{filter:invert(0)}}
  .img-chart img{{background:#fff}}
}}
</style>
</head>
<body>
<div class="page">
<h1>📋 复盘数据 | {esc(canonical_date)}</h1>
<div class="sub">ProBigA 智能生成 · 复盘参考</div>

{charts_html}

<h2>📊 市场总览</h2>
<div class="cards">
<div class="card"><div class="label">市场热度</div><div class="val blue">{esc(heat)}</div></div>
<div class="card"><div class="label">成交额</div><div class="val orange">{esc(amt)}</div></div>
<div class="card"><div class="label">{esc(idx_name)}</div><div class="val">{esc(idx_price)}</div></div>
<div class="card"><div class="label">涨跌幅</div><div class="val {"red" if idx_chg>=0 else "green"}">{idx_chg:+.2f}%</div></div>
<div class="card"><div class="label">量能</div><div class="val">{esc(r.get("total_amount_change","-"))}</div></div>
<div class="card"><div class="label">观望资金</div><div class="val">{sideline:.1f}%</div></div>
</div>
<div class="note">{esc(heat_note)}</div>

<h2>🔥 板块热度</h2>
<table><thead><tr><th style="width:50%">热度上升板块</th><th style="width:20%">涨跌幅</th><th style="width:30%">热度下降板块</th><th style="width:20%">涨跌幅</th></tr></thead><tbody>
"""
        max_len = max(len(hot), len(cold))
        for i in range(max_len):
            h = hot[i] if i < len(hot) else None
            cold_item = cold[i] if i < len(cold) else None
            html += "<tr>"
            if h and isinstance(h, dict):
                chg = float(h.get("change_pct") or 0)
                html += f"<td>{esc(h.get('name','-'))}</td><td class=\"{'up' if chg >= 0 else 'down'}\">{chg:+.2f}%</td>"
            else:
                html += "<td></td><td></td>"
            if cold_item and isinstance(cold_item, dict):
                chg = float(cold_item.get("change_pct") or 0)
                html += f"<td>{esc(cold_item.get('name','-'))}</td><td class=\"{'up' if chg >= 0 else 'down'}\">{chg:+.2f}%</td>"
            else:
                html += "<td></td><td></td>"
            html += "</tr>"
        html += "</tbody></table>"

        if vol_up or vol_down:
            html += "<h2>📈 量能变化</h2>"
            if vol_up:
                html += f"<div style='margin-bottom:6px'><strong style='color:#ff9800'>放量板块:</strong> {tag_list(vol_up)}</div>"
            if vol_down:
                html += f"<div><strong style='color:#1a73e8'>缩量板块:</strong> {tag_list(vol_down)}</div>"

        if idx_a:
            html += "<h2>📐 指数技术分析</h2>"
            for ia in idx_a:
                if isinstance(ia, dict):
                    html += f"<div class='tech'><b>{esc(ia.get('name',''))}</b> ({esc(ia.get('price',''))}) — {esc(ia.get('note',''))} | 均线: {esc(ia.get('ma20','-'))}</div>"

        html += f"<h2>📝 综合结论</h2>"
        html += f"<div class='summary'>{esc(r.get('summary','暂无'))}</div>"
        html += f"<div class='disclaimer'>{esc(r.get('disclaimer','⚠️ 本建议仅供参考，不构成投资建议'))}</div>"
        html += """</div>
</body></html>"""

        return Response(content=html.encode("utf-8"), media_type="text/html; charset=utf-8",
                        headers={"Content-Disposition": f"attachment; filename=\"review_{canonical_date}.html\""})
    except Exception:
        logger.exception("print_daily_review failed for %s", canonical_date)
        return Response("<h2>生成失败，请稍后重试</h2>".encode("utf-8"),
                        status_code=500, media_type="text/html; charset=utf-8")


@router.get("/hot-data/daily-review/export")
def export_daily_review(review_date: str = Query(default_factory=lambda: date.today().isoformat())):
    """导出复盘文本，量化门禁结果优先且 blocked 时禁止旧版回退。"""
    try:
        try:
            quant_row, quant_fallback = _quant_review_lookup(review_date, 0)
        except Exception as exc:
            # A deployment without the new table can still export historical
            # legacy reviews. Operational failures must not silently substitute
            # stale legacy prose for the quality-gated result.
            if _is_missing_review_table_error(exc):
                logger.debug("quant review export table unavailable: %s", exc)
                quant_row, quant_fallback = None, False
            else:
                return {
                    "date": review_date,
                    "publish_status": "error",
                    "error": f"量化复盘查询失败: {exc}",
                }

        if quant_row is not None:
            resolved_date = _review_date_text(quant_row.get("review_date"), review_date)
            status = str(quant_row.get("publish_status") or "").lower()
            quality = quant_row.get("quality_json")
            if isinstance(quality, str):
                try:
                    quality = json.loads(quality)
                except (TypeError, json.JSONDecodeError):
                    quality = {"errors": [quality] if quality else []}
            if not isinstance(quality, dict):
                quality = {}
            if status != "ready":
                return {
                    "date": resolved_date,
                    "requested_date": review_date,
                    "fallback": False,
                    "publish_status": status or "blocked",
                    "error": "量化复盘未通过质量门禁",
                    "quality": quality,
                }
            export_text = str(quant_row.get("compact_review") or "")
            raw_fv = quant_row.get("factor_validation_json")
            if isinstance(raw_fv, str):
                try:
                    raw_fv = json.loads(raw_fv)
                except (TypeError, json.JSONDecodeError):
                    raw_fv = {}
            if isinstance(raw_fv, dict):
                tactical = raw_fv.get("tactical_review")
                if isinstance(tactical, dict) and tactical.get("status") == "READY":
                    tactical_md = str(tactical.get("markdown") or "").strip()
                    if tactical_md and tactical_md not in export_text:
                        export_text = (export_text + "\n\n" + tactical_md).strip()
            return {
                "date": resolved_date,
                "requested_date": review_date,
                "fallback": bool(quant_fallback),
                "publish_status": "ready",
                "text": export_text,
            }

        # The target date has no quant digest (and no earlier ready digest), so
        # preserve access to historical professional/basic review exports.
        pro_rows = _read_sql("SELECT pro_review FROM st_daily_review_pro WHERE review_date = :d", {"d": review_date})
        if pro_rows and pro_rows[0].get("pro_review"):
            return {"date": review_date, "text": pro_rows[0]["pro_review"]}

        rows = _read_sql("SELECT * FROM st_daily_review WHERE review_date = :d", {"d": review_date})
        if not rows:
            return {"error": "无数据"}
        r = rows[0]

        def jl(key):
            v = r.get(key)
            if v is None:
                return []
            if isinstance(v, list):
                return v
            if isinstance(v, dict):
                return [v]
            if isinstance(v, str):
                for parser in [json.loads, __import__('ast').literal_eval]:
                    try:
                        parsed = parser(v)
                        if isinstance(parsed, list):
                            return parsed
                        if isinstance(parsed, dict):
                            return [parsed]
                    except Exception:
                        continue
            return []

        safe_get = lambda k, d='-': str(r.get(k, d) or d)

        text_lines = [f"# 复盘数据 | {review_date}", ""]
        text_lines.append("## 市场总览")
        text_lines.append(f"- 市场热度: {safe_get('market_heat')}%")
        text_lines.append(f"- 热度变化: {safe_get('market_heat_note')}")
        text_lines.append(f"- 情绪周期: {safe_get('sentiment_cycle')} / {safe_get('sentiment_cycle_desc')}")
        text_lines.append(
            f"- 接力环境: 涨停{safe_get('limit_up_count')}家，跌停{safe_get('limit_down_count')}家，"
            f"炸板{safe_get('broken_board_count')}家，炸板率{safe_get('broken_rate')}%，最高{safe_get('max_boards')}板"
        )
        text_lines.append(f"- 成交额: {float(r.get('total_amount', 0)) / 1e8:.0f}亿")
        text_lines.append(f"- 量能变化: {safe_get('total_amount_change')}")
        text_lines.append(f"- 主要指数: {safe_get('index_name')} {safe_get('index_price')} ({safe_get('index_change_pct')}%)")
        text_lines.append(f"- 观望资金: {safe_get('sideline_ratio')}%")
        text_lines.append("")

        for label, key in [("热度上升板块", "hot_sectors"), ("热度下降板块", "cold_sectors")]:
            items = jl(key)
            if items:
                text_lines.append(f"## {label}")
                for s in items:
                    if isinstance(s, dict):
                        text_lines.append(f"- {s.get('name', s)} (涨跌幅: {s.get('change_pct', '-')}%)")
                    else:
                        text_lines.append(f"- {s}")
                text_lines.append("")

        for label, key in [("放量板块", "volume_up_sectors"), ("缩量板块", "volume_down_sectors")]:
            items = jl(key)
            if items:
                text_lines.append(f"## {label}")
                for s in items:
                    text_lines.append(f"- {s.get('name', s) if isinstance(s, dict) else s}")
                text_lines.append("")

        idx_a = jl("index_analysis")
        if idx_a:
            text_lines.append("## 指数技术分析")
            for ia in idx_a:
                if isinstance(ia, dict):
                    text_lines.append(f"- {ia.get('name','')}: {ia.get('note','')}")
                else:
                    text_lines.append(f"- {ia}")
            text_lines.append("")

        text_lines.append("## 综合结论")
        text_lines.append(r.get("summary", ""))
        text_lines.append("")
        text_lines.append(f"> {r.get('disclaimer', '')}")

        return {"date": review_date, "text": "\n".join(text_lines)}
    except Exception as e:
        return {"error": str(e)}


def _canonical_deduction_date(review_date: str) -> str:
    try:
        return date.fromisoformat(str(review_date or "")[:10]).isoformat()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="review_date 格式应为 YYYY-MM-DD") from exc


def _range_mp4_response(request: Request, mp4_path, filename: str) -> Response:
    """Serve MP4 with RFC-7233 single-range 206 support so browsers seek smoothly."""
    file_size = mp4_path.stat().st_size
    range_header = (request.headers.get("range") or "").strip()
    base_headers = {
        "Accept-Ranges": "bytes",
        "Content-Disposition": f'inline; filename="{filename}"',
        "Cache-Control": "no-cache",
    }

    start = 0
    end = max(0, file_size - 1)
    status_code = 200
    if range_header.startswith("bytes="):
        spec = range_header[6:].split(",", 1)[0].strip()
        if "-" not in spec:
            raise HTTPException(status_code=416, detail="Invalid Range header")
        raw_start, raw_end = spec.split("-", 1)
        if not raw_start and not raw_end:
            raise HTTPException(status_code=416, detail="Invalid Range bounds")
        try:
            if not raw_start:
                suffix = int(raw_end)
                if suffix <= 0:
                    raise ValueError
                start = max(0, file_size - suffix)
            else:
                start = int(raw_start)
                end = int(raw_end) if raw_end else file_size - 1
        except ValueError as exc:
            raise HTTPException(status_code=416, detail="Invalid Range bounds") from exc
        if start < 0 or start >= file_size or end < start:
            raise HTTPException(
                status_code=416,
                detail="Requested Range Not Satisfiable",
                headers={"Content-Range": f"bytes */{file_size}"},
            )
        end = min(end, file_size - 1)
        status_code = 206
        base_headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

    content_length = (end - start + 1) if file_size > 0 else 0
    base_headers["Content-Length"] = str(content_length)

    def _iter_range():
        chunk_bytes = 256 * 1024
        with mp4_path.open("rb") as handle:
            handle.seek(start)
            remaining = content_length
            while remaining > 0:
                buf = handle.read(min(chunk_bytes, remaining))
                if not buf:
                    break
                remaining -= len(buf)
                yield buf

    return StreamingResponse(_iter_range(), status_code=status_code, media_type="video/mp4", headers=base_headers)


def _load_or_build_deduction(canonical_date: str, *, refresh: bool = False) -> tuple[dict, str]:
    from biz.review.deduction_data import build_deduction_plan, collect_deduction_data
    from biz.review.deduction_store import (
        deduction_day_dir,
        read_deduction_meta,
        save_html_artifact_cache,
    )
    from biz.review.deduction_studio import render_deduction_html

    day_dir = deduction_day_dir(canonical_date, create=True)
    script_path = day_dir / f"deduction_{canonical_date}_script.json"
    html_path = day_dir / f"deduction_{canonical_date}.html"
    meta = read_deduction_meta(day_dir)

    if not refresh and script_path.is_file() and html_path.is_file():
        try:
            cached_plan = json.loads(script_path.read_text(encoding="utf-8"))
            cached_html = html_path.read_text(encoding="utf-8")
            if isinstance(cached_plan, dict) and cached_plan.get("trade_date") == canonical_date:
                # Re-build automatically if st_quant_review_digest updated after html_updated_at
                rows = _read_sql(
                    "SELECT generated_at FROM st_quant_review_digest WHERE review_date=:d AND adjust_type=0 LIMIT 1",
                    {"d": canonical_date},
                )
                digest_gen = str(rows[0].get("generated_at") or "").replace("T", " ") if rows else ""
                cached_gen = str(meta.get("html_updated_at") or meta.get("committed_at") or "").replace("T", " ")
                if not digest_gen or not cached_gen or digest_gen[:19] <= cached_gen[:19]:
                    return cached_plan, cached_html
        except Exception as exc:
            logger.debug("_load_or_build_deduction cache check failed: %s", type(exc).__name__)

    data = collect_deduction_data(get_engine(), canonical_date)
    plan = build_deduction_plan(data)
    html_text = render_deduction_html(plan)
    save_html_artifact_cache(plan, html_text)
    return plan, html_text


@router.get("/hot-data/daily-review/deduction/dates")
def daily_review_deduction_dates():
    """列出可查看的客观复盘演绎与视频日期。"""
    from biz.review.deduction_store import list_deduction_catalog
    from biz.review.deduction_studio import ffmpeg_available

    return {
        "dates": list_deduction_catalog(get_engine(), limit=30),
        "capabilities": {"can_render_video": ffmpeg_available()},
    }


@router.get("/hot-data/daily-review/deduction")
def daily_review_deduction(
    review_date: str | None = Query(default=None),
    format: str = Query(default="json"),
    refresh: bool = Query(default=False),
):
    """客观复盘演绎看板（方案 A）：返回结构化计划 JSON 或独立交互 HTML。"""
    from biz.review.deduction_data import resolve_deduction_target_date
    from biz.review.deduction_store import day_artifact_status, list_deduction_catalog
    from biz.review.deduction_studio import ffmpeg_available

    requested_clean = _canonical_deduction_date(review_date) if (review_date and review_date.strip()) else None
    engine = get_engine()
    try:
        canonical_date, is_fallback, latest_closed = resolve_deduction_target_date(
            engine, requested_clean, allow_fallback=True
        )
        plan, html_text = _load_or_build_deduction(canonical_date, refresh=refresh)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"生成客观复盘数据失败: {type(exc).__name__}") from exc
    if format.lower() == "html":
        return HTMLResponse(
            content=html_text,
            headers={
                "Content-Security-Policy": "default-src 'self'; script-src 'none'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; object-src 'none'; base-uri 'none'",
                "X-Content-Type-Options": "nosniff",
            },
        )
    return {
        **plan,
        "requested_date": requested_clean or "",
        "trade_date": canonical_date,
        "fallback": is_fallback,
        "latest_closed_date": latest_closed,
        "video": day_artifact_status(canonical_date),
        "available_dates": list_deduction_catalog(engine, limit=20),
        "capabilities": {"can_render_video": ffmpeg_available()},
    }


@router.get("/hot-data/daily-review/deduction/video")
def daily_review_deduction_video(
    request: Request,
    review_date: str | None = Query(default=None),
    force: bool = Query(default=False),
    download: bool = Query(default=False),
):
    """客观复盘自动视频（方案 C）：查询/流式播放 MP4 文件与元信息。"""
    from biz.review.deduction_data import (
        build_deduction_plan,
        collect_deduction_data,
        resolve_deduction_target_date,
    )
    from biz.review.deduction_store import day_artifact_status, deduction_day_dir
    from biz.review.deduction_studio import ffmpeg_available, render_deduction_video

    requested_clean = _canonical_deduction_date(review_date) if (review_date and review_date.strip()) else None
    engine = get_engine()
    try:
        canonical_date, is_fallback, latest_closed = resolve_deduction_target_date(
            engine, requested_clean, allow_fallback=True
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"解析复盘日期失败: {type(exc).__name__}") from exc

    day_dir = deduction_day_dir(canonical_date, create=True)
    mp4_path = day_dir / f"deduction_{canonical_date}.mp4"
    has_video = mp4_path.is_file() and mp4_path.stat().st_size >= 1024

    if force:
        if not ffmpeg_available():
            raise HTTPException(
                status_code=409,
                detail="在线服务器未安装 ffmpeg 编码环境；每日视频由本地视频工位自动合成并上传。",
            )
        try:
            data = collect_deduction_data(engine, canonical_date)
            plan = build_deduction_plan(data)
            render_deduction_video(plan, day_dir)
            has_video = mp4_path.is_file() and mp4_path.stat().st_size >= 1024
        except Exception as exc:
            raise HTTPException(status_code=503, detail=f"生成复盘视频失败: {type(exc).__name__}: {exc}") from exc

    if download:
        if not has_video:
            raise HTTPException(status_code=404, detail="当日视频文件尚未就绪")
        return _range_mp4_response(request, mp4_path, f"deduction_{canonical_date}.mp4")

    return {
        **day_artifact_status(canonical_date),
        "requested_date": requested_clean or "",
        "fallback": is_fallback,
        "latest_closed_date": latest_closed,
        "can_render_video": ffmpeg_available(),
    }


@router.get("/hot-data/daily-review/deduction/srt")
def daily_review_deduction_srt(review_date: str | None = Query(default=None)):
    """获取客观复盘视频配套 SRT 字幕。"""
    from biz.review.deduction_data import resolve_deduction_target_date
    from biz.review.deduction_store import deduction_day_dir

    requested_clean = _canonical_deduction_date(review_date) if (review_date and review_date.strip()) else None
    canonical_date, _, _ = resolve_deduction_target_date(get_engine(), requested_clean, allow_fallback=True)
    srt_path = deduction_day_dir(canonical_date, create=False) / f"deduction_{canonical_date}.srt"
    if not srt_path.is_file():
        raise HTTPException(status_code=404, detail="字幕文件尚未就绪")
    return Response(
        content=srt_path.read_text(encoding="utf-8"),
        media_type="text/plain; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="deduction_{canonical_date}.srt"'},
    )


@router.get("/hot-data/daily-review/pro")
def pro_daily_review(review_date: str = Query(default_factory=lambda: date.today().isoformat())):
    """专业复盘数据（优先返回不早于旧表的已就绪量化复盘摘要）"""
    try:
        rows = _read_sql("SELECT * FROM st_daily_review_pro WHERE review_date = :d", {"d": review_date})
        if rows:
            return {"date": review_date, "data": rows, "total": len(rows)}

        digest_row = None
        try:
            cand, _ = _quant_review_lookup(review_date, 0)
            if cand and str(cand.get("publish_status") or "").lower() == "ready":
                digest_row = cand
        except Exception:
            digest_row = None

        fb = _fallback_date("st_daily_review_pro", "review_date", review_date)
        digest_date = str((digest_row or {}).get("review_date") or "")[:10]
        if digest_row and (fb == review_date or digest_date >= fb):
            mapped = _digest_as_legacy_review_row(digest_row, pro=True)
            return {
                "date": digest_date,
                "fallback": digest_date != review_date,
                "source": "st_quant_review_digest",
                "data": [mapped],
                "total": 1,
            }
        if fb != review_date:
            rows = _read_sql("SELECT * FROM st_daily_review_pro WHERE review_date = :d", {"d": fb})
            return {"date": fb, "fallback": True, "data": rows, "total": len(rows)}
        return {"date": review_date, "data": [], "total": 0}
    except Exception as e:
        return {"date": review_date, "data": [], "total": 0, "error": str(e)}


# ═══════════════════════════════════════════
# 自选股持仓 API
# ═══════════════════════════════════════════

from pydantic import BaseModel


_PORTFOLIO_STOCK_CODE_RE = re.compile(r"^\d{6}$")


def _require_portfolio_stock_code(value: object) -> str:
    """Validate stock codes received from portfolio mutation endpoints."""
    code = str(value or "").strip()
    if not _PORTFOLIO_STOCK_CODE_RE.fullmatch(code):
        raise ValueError("stock_code must be exactly 6 digits")
    return code


def _safe_portfolio_stock_codes(values) -> list[str]:
    """Normalize trusted legacy rows and discard malformed query inputs."""
    clean: list[str] = []
    seen: set[str] = set()
    for value in values:
        raw = str(value or "").strip()
        if not raw:
            continue
        code = raw.zfill(6)
        if not _PORTFOLIO_STOCK_CODE_RE.fullmatch(code) or code in seen:
            continue
        seen.add(code)
        clean.append(code)
    return clean


def _portfolio_stock_code_query(
    values,
    *,
    prefix: str = "portfolio_code",
) -> tuple[list[str], str, dict[str, str]]:
    clean = _safe_portfolio_stock_codes(values)
    placeholders = ", ".join(f":{prefix}_{idx}" for idx, _ in enumerate(clean))
    params = {f"{prefix}_{idx}": code for idx, code in enumerate(clean)}
    return clean, placeholders, params


class PortfolioAdd(BaseModel):
    stock_code: str
    cost_price: float = 0
    shares: int = 0
    notes: str = ""
    is_today_buy: bool = False
    position_date: date | None = None
    watchlist_only: bool = False

class PortfolioTransact(BaseModel):
    stock_code: str = ""
    trans_type: str = "buy"
    price: float = 0
    shares: int = 0


class PortfolioCashUpdate(BaseModel):
    available_cash_yuan: float | None = None
    note: str = ""


def _ensure_portfolio_trans_log_table():
    """Compatibility boundary: validate the prepared schema without DDL."""

    validate_portfolio_runtime_schema(get_engine())


def _ensure_portfolio_position_columns() -> None:
    """Compatibility boundary: validate the prepared schema without DDL."""

    validate_portfolio_runtime_schema(get_engine())


def _portfolio_log_trans(
    code: str,
    trans_type: str,
    price: float,
    shares: int,
    source: str = "trade",
    trans_date: date | str | None = None,
):
    _ensure_portfolio_trans_log_table()
    _exec_sql("""
        INSERT INTO st_portfolio_trans_log (stock_code, trans_type, price, shares, source, trans_date, created_at)
        VALUES (:c, :t, :p, :s, :src, COALESCE(:trans_date, CURDATE()), NOW())
    """, {
        "c": code,
        "t": trans_type,
        "p": price,
        "s": shares,
        "src": source,
        "trans_date": trans_date,
    })


def _watchlist_write_flow(code: str, short_name: str, trans_type: str, price: float, shares: int):
    """自选股手工记账同步写入 st_trade_flow。

    这类记录没有券商成交回报，不能借用表的 ``live`` 默认值冒充
    真实成交。显式使用 ``manual_bookkeeping``，让模拟/live 看板与策略
    执行统计按交易模式天然排除，同时账务事实仍由 st_portfolio_trans_log
    独立保留。
    """
    try:
        from server.api.routers.portfolio_math import portfolio_trade_fee as _fee
        amount = round(price * shares, 2)
        fee = round(_fee(trans_type, price, shares), 2)
        flow_type = "watch_buy" if trans_type == "buy" else "watch_sell"
        _exec_sql("""
            INSERT INTO st_trade_flow
            (stock_code, short_name, flow_type, source, strategy_type, trade_mode, trans_type,
             price, shares, amount, fee, reason, ai_score, trans_date, trans_time)
            VALUES (:code, :name, :ft, 'watchlist', '', :trade_mode, :tt,
                    :price, :shares, :amount, :fee, '自选股操作', 0, CURDATE(), DATE_FORMAT(NOW(), '%H:%i'))
        """, {"code": code, "name": short_name or "", "ft": flow_type, "tt": trans_type,
              "trade_mode": "manual_bookkeeping", "price": price, "shares": shares,
              "amount": amount, "fee": fee})
    except Exception as exc:
        _record_fallback('_watchlist_write_flow:4336', exc)


def _portfolio_cost_profit(shares: int, cur_price: float, cost_price: float) -> float | None:
    return portfolio_cost_profit(shares, cur_price, cost_price)


def _portfolio_quote_trade_date(row: dict | None = None) -> str:
    if _portfolio_market_mode() == "intraday":
        return date.today().isoformat()
    return _portfolio_close_trade_date()


def _portfolio_trade_fee(trans_type: str, price: float, shares: int) -> float:
    return portfolio_trade_fee(trans_type, price, shares)


def _portfolio_calc_next_position(
    trans_type: str,
    old_cost: float,
    old_shares: int,
    price: float,
    shares: int,
) -> dict:
    return portfolio_calc_next_position(trans_type, old_cost, old_shares, price, shares)


def _portfolio_apply_quote(row: dict, quote: dict | None) -> None:
    if not quote or quote.get("price") is None:
        return
    row["cur_price"] = quote.get("price")
    row["live_price"] = quote.get("price")
    if quote.get("change") is not None:
        row["price_change"] = quote.get("change")
    if quote.get("change_pct") is not None:
        row["change_pct"] = quote.get("change_pct")
    if quote.get("short_name"):
        row["current_name"] = quote.get("short_name")
    if quote.get("snapshot_at"):
        row["quote_snapshot_at"] = quote.get("snapshot_at")
        row["quote_trade_date"] = str(quote.get("snapshot_at") or "")[:10]
    if quote.get("source"):
        row["quote_source"] = quote.get("source")
    row["quote_status"] = quote.get("quote_status") or "fresh"
    row["quote_age_seconds"] = quote.get("quote_age_seconds")
    if quote.get("amount") is not None:
        row["quote_amount"] = quote.get("amount")
    if quote.get("volume") is not None:
        row["quote_volume"] = quote.get("volume")


def _portfolio_apply_kline_quote(row: dict, kline: dict | None, *, status: str = "closed") -> None:
    if not kline or kline.get("close") is None:
        return
    row["cur_price"] = kline.get("close")
    row["change_pct"] = kline.get("change_pct")
    if kline.get("short_name"):
        row["current_name"] = kline.get("short_name")
    row["quote_source"] = "daily_kline"
    row["quote_status"] = status
    row["quote_trade_date"] = str(kline.get("trade_date") or "")[:10]
    row["quote_snapshot_at"] = ""
    row["quote_age_seconds"] = None


def _portfolio_rebase_quote_change(
    row: dict,
    kline: dict | None,
    *,
    expected_previous_trade_date: str = "",
) -> None:
    """Recompute intraday change from live price and the latest daily close."""
    if not row or not kline or row.get("cur_price") is None:
        return
    price = _portfolio_num(row.get("cur_price"))
    if price <= 0:
        return
    quote_trade_date = str(row.get("quote_trade_date") or row.get("quote_snapshot_at") or "")[:10]
    kline_trade_date = str(kline.get("trade_date") or "")[:10]
    prev_close = 0.0
    if quote_trade_date and kline_trade_date and quote_trade_date > kline_trade_date:
        # A delayed daily-kline pipeline must not turn an otherwise correct
        # provider day change into a multi-session change.  Only the immediately
        # preceding trading session is a valid base for an intraday/close quote.
        try:
            kline_age_days = (
                date.fromisoformat(quote_trade_date)
                - date.fromisoformat(kline_trade_date)
            ).days
        except ValueError:
            kline_age_days = 0
        if (
            kline_age_days > 3
            or (
                expected_previous_trade_date
                and kline_trade_date != str(expected_previous_trade_date)[:10]
            )
        ):
            return
        prev_close = _portfolio_num(kline.get("close"))
    elif quote_trade_date and kline_trade_date and quote_trade_date == kline_trade_date:
        prev_close = _portfolio_num(kline.get("pre_close"))
    elif str(row.get("quote_source") or "") == "daily_kline":
        prev_close = _portfolio_num(kline.get("pre_close"))
    elif kline_trade_date:
        prev_close = _portfolio_num(kline.get("close"))
    if prev_close <= 0:
        return
    change = price - prev_close
    row["quote_prev_close"] = round(prev_close, 4)
    row["price_change"] = round(change, 2)
    row["change_pct"] = round(change / prev_close * 100, 2)


def _portfolio_flow_attitude(flow_value, amount_value=None) -> dict:
    value = float(flow_value or 0)
    amount = float(amount_value or 0)
    ratio = (value / amount * 100) if amount > 0 else None
    score = ratio if ratio is not None else (value / 1_000_000)
    if score >= 8:
        label, level = "强进", "strong_in"
    elif score >= 3:
        label, level = "流入", "in"
    elif score <= -8:
        label, level = "强出", "strong_out"
    elif score <= -3:
        label, level = "流出", "out"
    else:
        label, level = "中性", "neutral"
    return {
        "label": label,
        "level": level,
        "ratio": round(ratio, 2) if ratio is not None else None,
    }


def _portfolio_num(value, default=0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except Exception:
        return default


def _portfolio_daily_flow_attitude(main_net_inflow, amount_value=None) -> dict:
    value = _portfolio_num(main_net_inflow)
    amount = _portfolio_num(amount_value)
    ratio = (value / amount * 100) if amount > 0 else None
    if ratio is not None:
        return _portfolio_flow_attitude(value, amount)
    abs_value = abs(value)
    if value >= 100_000_000:
        label, level = "强进", "strong_in"
    elif value >= 20_000_000:
        label, level = "流入", "in"
    elif value <= -100_000_000:
        label, level = "强出", "strong_out"
    elif value <= -20_000_000:
        label, level = "流出", "out"
    else:
        label, level = "中性", "neutral"
    return {
        "label": label,
        "level": level,
        "ratio": round(value / 100_000_000, 2) if abs_value else 0,
    }


def _portfolio_time_age_seconds(value) -> int | None:
    dt = None
    if isinstance(value, datetime):
        dt = value.replace(tzinfo=None)
    elif value:
        text_value = str(value).strip()
        for fmt, width in (
            ("%Y-%m-%d %H:%M:%S", 19),
            ("%Y-%m-%d %H:%M", 16),
            ("%Y-%m-%d", 10),
        ):
            try:
                dt = datetime.strptime(text_value[:width], fmt)
                break
            except Exception:
                continue
    if not dt:
        return None
    return int((datetime.now() - dt).total_seconds())


def _portfolio_finite_number(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _portfolio_local_moment(value) -> datetime | None:
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    raw = str(value or "").strip().replace("T", " ")
    if not raw:
        return None
    try:
        return datetime.strptime(raw[:19], "%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError):
        return None


def _portfolio_robust_z(values: list[float]) -> list[float]:
    """Return the same median/MAD cross-sectional score used by the radar."""
    if not values:
        return []
    centre = median(values)
    deviations = [abs(value - centre) for value in values]
    scale = 1.4826 * median(deviations)
    if scale < 1e-12:
        mean = sum(values) / len(values)
        variance = sum((value - mean) ** 2 for value in values) / len(values)
        scale = math.sqrt(variance)
    if scale < 1e-12:
        return [0.0] * len(values)
    return [(value - centre) / scale for value in values]


def _portfolio_apply_flow_anomalies(
    rows: list[dict],
    *,
    expected_trade_date: str,
) -> None:
    """Attach a fail-closed relative five-minute capital-flow signal.

    The comparison is limited to usable rows in the current watchlist.  Raw
    flow amounts are divided by the same-day cumulative turnover before the
    cross-sectional median/MAD score is calculated, so a large-cap stock does
    not become an anomaly merely because its absolute flow is large.
    """
    method = "flow_5m_over_cumulative_amount_cross_section_robust_z"
    threshold = PORTFOLIO_FLOW_ANOMALY_Z_THRESHOLD
    target_date = str(expected_trade_date or "")[:10]
    valid: list[tuple[dict, float, float]] = []

    for row in rows:
        flow_time = str(row.get("flow_latest_time") or "")
        flow_date = str(row.get("flow_trade_date") or flow_time)[:10]
        flow_age = _portfolio_finite_number(row.get("flow_age_seconds"))
        flow_source = str(row.get("flow_source") or "").strip()
        row_target_date = str(row.get("expected_flow_date") or target_date)[:10]
        flow_value = _portfolio_finite_number(row.get("flow_5m"))
        amount_value = (
            row.get("quote_amount")
            if row.get("quote_amount") is not None
            else row.get("amount")
        )
        cumulative_amount = _portfolio_finite_number(amount_value)
        quote_status = str(row.get("quote_status") or "").lower()
        quote_age = _portfolio_finite_number(row.get("quote_age_seconds"))
        quote_time = str(row.get("quote_snapshot_at") or "")
        quote_date = str(
            row.get("quote_trade_date") or quote_time or ""
        )[:10]
        flow_moment = _portfolio_local_moment(flow_time)
        quote_moment = _portfolio_local_moment(quote_time)
        time_skew = (
            abs((flow_moment - quote_moment).total_seconds())
            if flow_moment is not None and quote_moment is not None
            else None
        )
        anomaly = {
            "status": "unavailable",
            "direction": "",
            "method": method,
            "threshold": threshold,
            "sample_size": 0,
            "normalized_value": None,
            "normalized_flow_pct": None,
            "robust_z": None,
            "flow_time": flow_time,
            "flow_date": flow_date,
            "flow_age_seconds": int(flow_age) if flow_age is not None else None,
            "source": flow_source,
            "quote_status": quote_status,
            "quote_time": quote_time,
            "quote_age_seconds": int(quote_age) if quote_age is not None else None,
            "time_skew_seconds": int(time_skew) if time_skew is not None else None,
            "reason": "",
        }
        row["flow_anomaly"] = anomaly

        reason = ""
        if str(row.get("flow_status") or "") != "fresh":
            reason = "资金快照不是当前交易日的新鲜数据"
        elif str(row.get("flow_attitude_basis") or "") != "minute_5m_fresh":
            reason = "尚未形成可比较的5分钟资金基线"
        elif not target_date or row_target_date != target_date:
            reason = "资金目标交易日不一致"
        elif not flow_date or flow_date != target_date:
            reason = "资金数据日期与目标交易日不一致"
        elif not flow_time or flow_time[:10] != flow_date:
            reason = "资金数据时刻缺失或日期不一致"
        elif not quote_date or quote_date != target_date:
            reason = "成交额日期缺失或与资金交易日不一致"
        elif quote_status != "fresh":
            reason = "累计成交额行情不是新鲜快照"
        elif quote_age is None or quote_age < 0 or quote_age > PORTFOLIO_LIVE_FRESH_SECONDS:
            reason = "累计成交额行情已过期或缺少可核验的延迟"
        elif quote_moment is None:
            reason = "累计成交额行情时刻缺失或无法解析"
        elif time_skew is None or time_skew > PORTFOLIO_FLOW_QUOTE_MAX_SKEW_SECONDS:
            reason = "资金与累计成交额快照时刻不一致"
        elif flow_age is None or flow_age < 0 or flow_age > PORTFOLIO_FLOW_FRESH_SECONDS:
            reason = "资金数据已过期或缺少可核验的延迟"
        elif not flow_source:
            reason = "资金来源缺失"
        elif flow_value is None:
            reason = "缺少5分钟资金增量"
        elif cumulative_amount is None or cumulative_amount <= 0:
            reason = "缺少当前交易日累计成交额"

        if reason:
            anomaly["reason"] = reason
            continue

        normalized_value = flow_value / cumulative_amount
        if not math.isfinite(normalized_value):
            anomaly["reason"] = "5分钟资金强度无法计算"
            continue
        anomaly.update(
            {
                "direction": (
                    "inflow" if flow_value > 0 else "outflow" if flow_value < 0 else "neutral"
                ),
                "normalized_value": round(normalized_value, 8),
                "normalized_flow_pct": round(normalized_value * 100.0, 4),
            }
        )
        valid.append((row, normalized_value, flow_value))

    sample_size = len(valid)
    for row in rows:
        anomaly = row.get("flow_anomaly")
        if anomaly:
            anomaly["sample_size"] = sample_size

    if sample_size < PORTFOLIO_FLOW_ANOMALY_MIN_SAMPLES:
        for row, _, _ in valid:
            row["flow_anomaly"].update(
                {
                    "status": "baseline_building",
                    "reason": (
                        f"有效样本仅 {sample_size} 个，至少需要 "
                        f"{PORTFOLIO_FLOW_ANOMALY_MIN_SAMPLES} 个才能比较"
                    ),
                }
            )
        return

    scores = _portfolio_robust_z([item[1] for item in valid])
    for (row, normalized, flow_value), score in zip(valid, scores):
        is_alert = flow_value > 0 and score >= threshold
        row["flow_anomaly"].update(
            {
                "status": "alert" if is_alert else "normal",
                "robust_z": round(score, 4),
                "reason": (
                    f"5分钟净流入占当日累计成交额 {normalized * 100.0:.4f}%，"
                    f"横截面 robust-z {score:.2f}，达到 {threshold:.1f}"
                    if is_alert
                    else f"5分钟资金占当日累计成交额 {normalized * 100.0:.4f}%，"
                    f"横截面 robust-z {score:.2f}，未触发流入异动"
                ),
            }
        )


def _portfolio_build_watch_analysis(row: dict) -> dict:
    """Compact intraday watch analysis for the portfolio table."""
    change_pct = _portfolio_num(row.get("change_pct"))
    price = _portfolio_num(row.get("cur_price"))
    shares = int(row.get("shares") or 0)
    is_holding = bool(row.get("is_holding") or shares > 0)
    reported_main_flow = _portfolio_num(row.get("main_net_inflow"))
    quote_amount = _portfolio_num(row.get("quote_amount") or row.get("amount"))
    minute_level = str(row.get("flow_attitude") or "")
    minute_label = str(row.get("flow_attitude_label") or "")
    flow_status = str(row.get("flow_status") or "")
    flow_usable = flow_status in {"fresh", "closed"} and row.get("main_net_inflow") is not None
    main_flow = reported_main_flow if flow_usable else 0.0
    if flow_status == "fresh" and minute_level and minute_label:
        flow_att = {"level": minute_level, "label": minute_label, "ratio": row.get("flow_attitude_ratio")}
        flow_basis = "minute_5m_fresh"
    elif flow_status == "closed" and flow_usable:
        flow_att = (
            {"level": minute_level, "label": minute_label, "ratio": row.get("flow_attitude_ratio")}
            if minute_level and minute_label
            else _portfolio_daily_flow_attitude(main_flow, quote_amount)
        )
        flow_basis = str(row.get("flow_attitude_basis") or "daily_close")
    else:
        flow_att = {"level": "neutral", "label": "暂无", "ratio": None}
        flow_basis = "unavailable"
    signal_flow = (
        _portfolio_num(row.get("flow_5m"))
        if flow_basis == "minute_5m_fresh" and row.get("flow_5m") is not None
        else main_flow
    )
    flow_level = str(flow_att.get("level") or "neutral")
    flow_label = str(flow_att.get("label") or "中性")
    macro_risk_triggered = bool(row.get("macro_risk_triggered"))
    macro_risk_reason = str(row.get("macro_risk_reason") or "")

    if price <= 0:
        trend = "缺价"
    elif change_pct >= 5:
        trend = "强势"
    elif change_pct >= 1:
        trend = "偏强"
    elif change_pct <= -5:
        trend = "弱势"
    elif change_pct <= -1:
        trend = "偏弱"
    else:
        trend = "震荡"

    heat_score = 50
    if abs(change_pct) >= 7:
        heat_score += 20
    elif abs(change_pct) >= 3:
        heat_score += 10
    if abs(signal_flow) >= 100_000_000:
        heat_score += 20
    elif abs(signal_flow) >= 20_000_000:
        heat_score += 10
    if quote_amount >= 1_000_000_000:
        heat_score += 10
    heat_score = max(0, min(100, heat_score))
    heat = "高" if heat_score >= 75 else "中" if heat_score >= 55 else "低"

    t0_alert = row.get("t0_pullback_alert") if isinstance(row.get("t0_pullback_alert"), dict) else {}
    t0_triggered = bool(is_holding and t0_alert.get("triggered"))
    t0_severity = str(t0_alert.get("severity") or "NONE").upper()

    if price <= 0:
        advice = "等价"
        decision_rule = "实时价格缺失，先不做买卖判断。"
    elif flow_level in {"strong_out", "out"} and change_pct <= -2:
        advice = "先卖做T" if (t0_triggered and t0_severity == "HIGH" and t0_alert.get("can_sell_t0")) else ("控仓" if is_holding else "观望")
        decision_rule = t0_alert.get("reason") if (t0_triggered and t0_severity == "HIGH" and t0_alert.get("reason")) else "资金外流且跌幅超过 2%，优先控制风险。"
    elif t0_triggered and t0_severity == "HIGH" and not macro_risk_triggered:
        advice = str(t0_alert.get("advice") or "先卖做T")
        decision_rule = str(t0_alert.get("reason") or "盘中冲高回落跌破开盘与分时均价，先卖做T。")
    elif flow_level in {"strong_in", "in"} and change_pct >= 1:
        advice = "持有" if is_holding else "关注"
        decision_rule = "资金流入且涨幅超过 1%，说明短线承接偏强。"
    elif change_pct >= 8:
        advice = "防追高" if not is_holding else "盯卖点"
        decision_rule = "涨幅超过 8%，追高风险上升，持仓优先盯卖点。"
    elif is_holding and macro_risk_triggered:
        advice = "先跑"
        decision_rule = "事件/板块风险命中当前持仓，优先降低暴露。"
    elif t0_triggered and t0_severity == "WATCH":
        advice = str(t0_alert.get("advice") or "准备先卖做T")
        decision_rule = str(t0_alert.get("reason") or "早盘冲高转弱，注意做T防深套。")
    elif is_holding and t0_alert.get("buyback_triggered"):
        advice = "低吸接回"
        decision_rule = str(t0_alert.get("buyback_reason") or "盘中跌破后企稳回升，可分批接回做T。")
    elif is_holding and change_pct <= -4:
        advice = "看止损"
        decision_rule = "持仓股跌幅超过 4%，需要复核止损与承接。"
    elif is_holding:
        advice = "持有"
        decision_rule = "仍有持仓且未触发强风险条件，默认继续观察持有。"
    else:
        advice = "观察"
        decision_rule = "未持仓且没有形成明确资金/价格共振，先观察。"

    risk_parts: list[str] = []
    if t0_triggered:
        t0_dd = (t0_alert.get("metrics") or {}).get("drawdown_from_high_pct")
        t0_pat = t0_alert.get("pattern_label") or "冲高回落"
        risk_parts.append(f"{t0_pat}{t0_dd:+.1f}%" if t0_dd is not None else t0_pat)
    if price <= 0:
        risk_parts.append("实时价缺失")
    if row.get("flow_trade_date") and row.get("quote_trade_date") and str(row.get("flow_trade_date"))[:10] < str(row.get("quote_trade_date"))[:10]:
        risk_parts.append("资金滞后")
    if flow_status == "stale":
        risk_parts.append("当日资金滞后")
    elif flow_status == "missing":
        risk_parts.append("当日资金缺失")
    if flow_level in {"strong_out", "out"}:
        risk_parts.append("资金外流")
    if macro_risk_triggered:
        risk_parts.insert(0, "事件风险命中")
    if change_pct >= 9.5:
        risk_parts.append("接近涨停")
    if change_pct <= -7:
        risk_parts.append("跌幅较大")
    if is_holding and row.get("profit_pct") is not None and _portfolio_num(row.get("profit_pct")) <= -5:
        risk_parts.append("持仓亏损扩大")
    if not risk_parts:
        risk_parts.append("暂无明显")

    guard_level = "LOW"
    guard_action = "正常持有" if is_holding else "未持仓观察"
    guard_reason = "暂无明显回撤压力"
    profit_pct = _portfolio_num(row.get("profit_pct")) if row.get("profit_pct") is not None else None
    stop_loss_line = round(float(row.get("cost_price") or 0) * 0.95, 3) if is_holding and _portfolio_num(row.get("cost_price")) > 0 else None
    reduce_line = round(price * 0.97, 3) if is_holding and price > 0 else None

    if price <= 0:
        guard_level = "DATA"
        guard_action = "等行情"
        guard_reason = "实时价缺失，先不做交易判断"
    elif is_holding:
        if macro_risk_triggered:
            guard_level = "HIGH"
            guard_action = "事件先跑"
            guard_reason = macro_risk_reason or "黑天鹅/板块风险命中持仓，优先降仓防守"
        elif profit_pct is not None and (profit_pct <= -8 or (profit_pct <= -5 and (flow_level in {"strong_out", "out"} or change_pct <= -3))):
            guard_level = "HIGH"
            guard_action = "止损复核"
            guard_reason = "持仓亏损已扩大，且价格或资金未确认修复"
        elif change_pct <= -7 or (flow_level == "strong_out" and change_pct <= -4):
            guard_level = "HIGH"
            guard_action = "减仓防守"
            guard_reason = "盘中急跌叠加资金压力，优先控制回撤"
        elif profit_pct is not None and profit_pct >= 20 and change_pct <= -4:
            guard_level = "HIGH"
            guard_action = "止盈保护"
            guard_reason = "盈利较厚但出现明显回吐，先保护利润"
        elif profit_pct is not None and profit_pct >= 10 and flow_level in {"strong_out", "out"} and change_pct <= -2:
            guard_level = "MEDIUM"
            guard_action = "分批止盈"
            guard_reason = "已有利润且资金外流，避免盈利回撤"
        elif profit_pct is not None and profit_pct <= -3 and flow_level in {"strong_out", "out"}:
            guard_level = "MEDIUM"
            guard_action = "降仓观察"
            guard_reason = "小亏叠加资金外流，先降低暴露"
        elif change_pct <= -4:
            guard_level = "MEDIUM"
            guard_action = "看止损线"
            guard_reason = "跌幅偏大，观察是否跌破防守线"
        if t0_triggered and not macro_risk_triggered:
            if t0_severity == "HIGH" and (guard_level != "HIGH" or t0_alert.get("can_sell_t0")):
                guard_level = "HIGH"
                guard_action = str(t0_alert.get("advice_short") or "先卖做T")
                guard_reason = str(t0_alert.get("reason") or guard_reason)
            elif t0_severity == "WATCH" and guard_level == "LOW":
                guard_level = "MEDIUM"
                guard_action = str(t0_alert.get("advice_short") or "预警做T")
                guard_reason = str(t0_alert.get("reason") or guard_reason)

    quote_status_for_label = str(row.get("quote_status") or "")
    if quote_status_for_label == "fresh":
        freshness = "实时"
    elif quote_status_for_label == "closed":
        freshness = "收盘"
    elif quote_status_for_label == "previous_close":
        freshness = "上一收盘"
    elif row.get("quote_snapshot_at") or row.get("live_price") is not None:
        freshness = "快照"
    else:
        freshness = "收盘"
    if flow_status == "fresh":
        freshness += "/分资"
    elif flow_status == "closed":
        freshness += "/收盘资金"
    elif flow_status == "stale":
        freshness += "/资金旧"
    else:
        freshness += "/资金缺"

    confidence = 50
    data_flags: list[str] = []
    if price > 0:
        confidence += 10
    else:
        confidence -= 25
        data_flags.append("实时价缺失")
    if flow_basis == "minute_5m_fresh":
        confidence += 16
    elif flow_status == "closed":
        confidence += 10
        data_flags.append("资金使用当日收盘口径")
    else:
        confidence -= 10
        data_flags.append("当日资金滞后或缺失")
    if row.get("quote_status") == "fresh":
        confidence += 8
    elif row.get("quote_status") == "closed":
        confidence += 6
    elif row.get("quote_status") == "previous_close":
        confidence -= 6
        data_flags.append("行情使用上一交易日收盘")
    elif row.get("quote_status") == "stale":
        confidence -= 8
        data_flags.append("行情可能滞后")
    if flow_status == "stale":
        confidence -= 10
    if macro_risk_triggered:
        confidence += 6
    if risk_parts != ["暂无明显"]:
        confidence -= min(12, len(risk_parts) * 3)
    confidence = int(max(15, min(92, confidence)))
    confidence_label = "高" if confidence >= 75 else "中" if confidence >= 55 else "低"
    if not data_flags:
        data_flags.append("行情/资金数据可用于盘中判断")

    flow_ratio_text = ""
    if flow_att.get("ratio") is not None:
        try:
            ratio_label = (
                "5分钟方向占比"
                if flow_basis == "minute_5m_fresh"
                else "占当日成交额"
            )
            flow_ratio_text = f"，{ratio_label} {float(flow_att.get('ratio')):.1f}%"
        except Exception:
            flow_ratio_text = ""
    evidence_flow = signal_flow if flow_usable else None
    funds_source_label = (
        "近5分钟增量"
        if flow_basis == "minute_5m_fresh"
        else "当日收盘资金"
        if flow_status == "closed"
        else "当日资金不可用"
    )
    evidence = [
        {
            "label": "价格",
            "value": f"现价 {price:.2f}，涨跌 {change_pct:+.2f}%" if price > 0 else "实时价缺失",
            "tone": "good" if change_pct >= 1 else "bad" if change_pct <= -2 else "neutral",
            "explain": f"按涨跌幅分层，当前归类为“{trend}”。",
        },
        {
            "label": "资金",
            "value": (
                f"{flow_label} / {_fmt_analysis_money_cn(evidence_flow)}{flow_ratio_text}"
                if evidence_flow is not None
                else "暂无可用的当日资金数据"
            ),
            "tone": "good" if flow_level in {"strong_in", "in"} else "bad" if flow_level in {"strong_out", "out"} else "neutral",
            "explain": f"资金来源：{funds_source_label}。",
        },
        {
            "label": "热度",
            "value": f"{heat}（{heat_score}/100）",
            "tone": "good" if heat_score >= 75 else "neutral" if heat_score >= 55 else "muted",
            "explain": "由涨跌幅、主力净流、成交额共同加权，不等于买入信号。",
        },
        {
            "label": "持仓",
            "value": f"{shares} 股" if is_holding else "未持仓",
            "tone": "neutral",
            "explain": (
                f"成本 {float(row.get('cost_price') or 0):.2f}，浮盈 {profit_pct:+.2f}%。"
                if is_holding and profit_pct is not None
                else "未持仓时建议偏向观察/关注，不直接给仓位动作。"
            ),
        },
    ]
    if macro_risk_triggered:
        evidence.insert(0, {
            "label": "事件风险",
            "value": "命中",
            "tone": "bad",
            "explain": macro_risk_reason or "当前持仓匹配到事件/板块风险信号。",
        })
    if t0_triggered:
        t0_m = t0_alert.get("metrics") or {}
        evidence.insert(0, {
            "label": "分时做T",
            "value": str(t0_alert.get("action_badge") or t0_alert.get("advice") or "先卖做T"),
            "tone": "bad" if t0_severity == "HIGH" else "neutral",
            "explain": str(t0_alert.get("buyback_note") or t0_alert.get("reason") or f"最高 {t0_m.get('high_price')} 回落 {t0_m.get('drawdown_from_high_pct')}%"),
        })

    next_checks = []
    if t0_triggered and t0_alert.get("buyback_note"):
        next_checks.append(f"做T参考：{t0_alert['buyback_note']}")
    if guard_reason:
        next_checks.append(f"复核回撤守门：{guard_reason}")
    if stop_loss_line:
        next_checks.append(f"若跌破止损线 {stop_loss_line}，优先复核减仓/止损。")
    if reduce_line:
        next_checks.append(f"若跌破减仓观察线 {reduce_line} 且资金继续外流，降低仓位。")
    if flow_level in {"strong_out", "out"}:
        next_checks.append("观察后续 5m/15m 资金能否由流出转为中性或流入。")
    elif flow_level in {"strong_in", "in"}:
        next_checks.append("观察资金流入是否能延续，并避免价格冲高回落。")
    if not next_checks:
        next_checks.append("继续观察价格是否突破压力或跌破支撑，等待资金/价格共振。")

    return {
        "trend": trend,
        "funds": flow_label,
        "funds_level": flow_level,
        "funds_ratio": flow_att.get("ratio"),
        "funds_source": flow_basis,
        "funds_source_label": funds_source_label,
        "funds_latest_time": row.get("flow_latest_time") or row.get("flow_trade_date") or "",
        "funds_age_seconds": row.get("flow_age_seconds"),
        "heat": heat,
        "heat_score": heat_score,
        "operation_advice": advice,
        "risk_tip": "、".join(risk_parts[:3]),
        "drawdown_guard": {
            "level": guard_level,
            "action": guard_action,
            "reason": guard_reason,
            "stop_loss_line": stop_loss_line,
            "reduce_line": reduce_line,
        },
        "freshness": freshness,
        "confidence": {"score": confidence, "label": confidence_label},
        "decision_path": [
            f"结论：{advice}",
            f"触发规则：{decision_rule}",
            f"回撤规则：{guard_action} - {guard_reason}",
        ],
        "evidence": evidence,
        "data_quality": {
            "label": "可用" if confidence >= 55 else "谨慎",
            "flags": data_flags,
            "quote_status": row.get("quote_status") or "missing",
            "flow_status": flow_status or "missing",
            "quote_time": row.get("quote_snapshot_at") or row.get("snapshot_at") or row.get("quote_trade_date") or "",
            "flow_time": row.get("flow_latest_time") or row.get("flow_trade_date") or "",
        },
        "t0_pullback_alert": t0_alert if t0_alert else None,
        "next_checks": next_checks[:4],
    }


def _portfolio_refresh_qmt_min_flow(codes: list[str], *, force: bool = False) -> dict[str, object]:
    clean = _safe_portfolio_stock_codes(codes)
    if not clean:
        return {"status": "empty", "rows": 0}
    cache_key = f"portfolio_qmt_flow_min_{','.join(clean)}"
    if not force:
        cached = _cache_get(cache_key, ttl_seconds=_trading_live_ttl_seconds(60, intraday_seconds=30))
        if cached is not None:
            return cached

    try:
        from integrations.qmt import bridge
        from integrations.qmt.backend import to_qmt_symbol
    except Exception as exc:
        result = {"status": "unavailable", "rows": 0, "error": str(exc)[:160]}
        _cache_set(cache_key, result)
        return result

    qmt_codes = [symbol for symbol in (to_qmt_symbol(code) for code in clean) if symbol]
    if not qmt_codes:
        result = {"status": "empty", "rows": 0}
        _cache_set(cache_key, result)
        return result

    trade_date = date.today().isoformat()
    try:
        df = bridge.flow_min(
            qmt_codes,
            trade_date=trade_date,
            batch_size=80,
            timeout=max(5, int(os.environ.get("QMT_FLOW_MIN_TIMEOUT", "30"))),
        )
    except Exception as exc:
        result = {"status": "error", "rows": 0, "error": str(exc)[:200]}
        _cache_set(cache_key, result)
        return result
    if df is None or df.empty:
        result = {"status": "empty", "rows": 0}
        _cache_set(cache_key, result)
        return result

    now = datetime.now().replace(microsecond=0)
    out = df.copy()
    out["stock_code"] = out["stock_code"].astype(str).str.zfill(6)
    if "qmt_code" not in out.columns:
        out["qmt_code"] = out["stock_code"].map(lambda code: to_qmt_symbol(str(code)) or "")
    out["trade_time"] = pd.to_datetime(out["trade_time"], errors="coerce")
    out = out[out["trade_time"].notna()]
    out = out[out["stock_code"].isin(clean)]
    if out.empty:
        result = {"status": "empty", "rows": 0}
        _cache_set(cache_key, result)
        return result
    out["snapshot_at"] = now
    out["etl_sync_at"] = now
    out["data_source"] = "gj_qmt"
    out["source_time"] = out["trade_time"]
    out["received_at"] = now
    out["batch_id"] = f"qmt_flow_min_{now.strftime('%Y%m%d%H%M%S')}"
    out["quality_status"] = "PENDING"
    out["permission_status"] = "SUPPORTED"
    keep_cols = [
        "stock_code", "trade_time", "main_net_inflow", "max_net_inflow", "lg_net_inflow",
        "mid_net_inflow", "sm_net_inflow", "snapshot_at", "etl_sync_at", "qmt_code",
        "data_source", "source_time", "received_at", "batch_id", "quality_status", "permission_status",
    ]
    out = out[[col for col in keep_cols if col in out.columns]]
    rows = _df_to_records(out)
    if not rows:
        result = {"status": "empty", "rows": 0}
        _cache_set(cache_key, result)
        return result

    flow_engine = get_minute_engine()
    with flow_engine.begin() as conn:
        for chunk_start in range(0, len(rows), 1000):
            chunk = rows[chunk_start : chunk_start + 1000]
            clauses = []
            params = {}
            for idx, row in enumerate(chunk):
                clauses.append(f"(stock_code = :c{idx} AND trade_time = :t{idx})")
                params[f"c{idx}"] = row["stock_code"]
                params[f"t{idx}"] = row["trade_time"]
            if clauses:
                conn.execute(text("DELETE FROM sm_stock_capital_flow_min WHERE " + " OR ".join(clauses)), params)
    write_frame(
        pd.DataFrame(rows),
        "sm_stock_capital_flow_min",
        flow_engine,
        if_exists="append",
        index=False,
        chunksize=1000,
        method="multi",
    )
    result = {"status": "success", "rows": len(rows), "generated_at": now.isoformat(timespec="seconds")}
    _cache_set(cache_key, result)
    return result


def _portfolio_min_flow_summary(
    codes: list[str],
    *,
    trade_date: str | None = None,
    market_mode: str | None = None,
) -> dict[str, dict]:
    """Return one correctly aligned capital-flow snapshot per stock.

    ``sm_stock_capital_flow_min`` stores a cumulative value for the trading
    day.  Window flow therefore has to be calculated as ``latest - baseline``;
    summing rows multiplies the same day-to-date flow several times and can
    even reverse the apparent direction.
    """
    clean = _safe_portfolio_stock_codes(codes)
    if not clean:
        return {}
    mode = str(market_mode or _portfolio_market_mode())
    target_date = str(
        trade_date
        or (date.today().isoformat() if mode == "intraday" else _portfolio_close_trade_date())
    )[:10]
    day_start, day_end = _day_time_bounds(target_date)
    placeholders = ", ".join([f":code_{idx}" for idx, _ in enumerate(clean)])
    params = {f"code_{idx}": code for idx, code in enumerate(clean)}
    params["flow_date"] = target_date
    params["flow_day_start"] = day_start
    params["flow_day_end"] = day_end
    rows = _read_sql(
        f"""
        SELECT stock_code, trade_time, main_net_inflow, max_net_inflow,
               lg_net_inflow, mid_net_inflow, sm_net_inflow, data_source, source_time
        FROM sm_stock_capital_flow_min
        WHERE stock_code IN ({placeholders})
          AND trade_date = :flow_date
          AND trade_time >= :flow_day_start
          AND trade_time < :flow_day_end
        ORDER BY stock_code, trade_time
        """,
        params,
    )

    grouped: dict[str, list[tuple[datetime, dict]]] = {}
    for item in rows:
        code = str(item.get("stock_code") or "").strip().zfill(6)
        # Collector receipt time does not prove that the provider has advanced.
        if item.get("data_source") == "east_push2delay" and not item.get("source_time"):
            continue
        raw_time = item.get("source_time") or item.get("trade_time")
        point_time = raw_time.replace(tzinfo=None) if isinstance(raw_time, datetime) else None
        if point_time is None and raw_time:
            try:
                point_time = datetime.strptime(str(raw_time)[:19], "%Y-%m-%d %H:%M:%S")
            except (TypeError, ValueError):
                continue
        if code and point_time is not None and item.get("main_net_inflow") is not None:
            grouped.setdefault(code, []).append((point_time, item))

    def _window_delta(
        points: list[tuple[datetime, dict]],
        latest_time: datetime,
        latest_value: float,
        minutes: int,
        *,
        minimum_age_minutes: float | None = None,
        maximum_age_minutes: float | None = None,
    ) -> tuple[float | None, float | None]:
        baseline_idx = -1
        if minimum_age_minutes is not None and maximum_age_minutes is not None:
            candidates = []
            for idx, (point_time, _) in enumerate(points):
                age_minutes = (latest_time - point_time).total_seconds() / 60.0
                if minimum_age_minutes <= age_minutes <= maximum_age_minutes:
                    candidates.append((abs(age_minutes - minutes), idx))
            if candidates:
                baseline_idx = min(candidates)[1]
        else:
            cutoff = latest_time - timedelta(minutes=minutes)
            for idx, (point_time, _) in enumerate(points):
                if point_time <= cutoff:
                    baseline_idx = idx
                else:
                    break
        if baseline_idx < 0:
            return None, None
        baseline = _portfolio_num(points[baseline_idx][1].get("main_net_inflow"))
        delta = latest_value - baseline
        absolute_moves = 0.0
        previous = baseline
        for _, point in points[baseline_idx + 1 :]:
            current = _portfolio_num(point.get("main_net_inflow"))
            absolute_moves += abs(current - previous)
            previous = current
        return delta, absolute_moves

    out: dict[str, dict] = {}
    for code, points in grouped.items():
        points.sort(key=lambda pair: pair[0])
        latest_dt, latest = points[-1]
        latest_time = latest_dt.strftime("%Y-%m-%d %H:%M:%S")
        latest_value = _portfolio_num(latest.get("main_net_inflow"))
        flow_1m, _ = _window_delta(points, latest_dt, latest_value, 1)
        flow_5m, flow_5m_abs = _window_delta(
            points,
            latest_dt,
            latest_value,
            5,
            minimum_age_minutes=PORTFOLIO_FLOW_5M_BASELINE_MIN_MINUTES,
            maximum_age_minutes=PORTFOLIO_FLOW_5M_BASELINE_MAX_MINUTES,
        )
        flow_15m, _ = _window_delta(points, latest_dt, latest_value, 15)
        flow_age_seconds = _portfolio_time_age_seconds(latest_dt)
        is_fresh = (
            mode == "intraday"
            and
            flow_age_seconds is not None
            and 0 <= flow_age_seconds <= PORTFOLIO_FLOW_FRESH_SECONDS
            and latest_time[:10] == datetime.now().date().isoformat()
        )
        is_closed = (
            mode != "intraday"
            and latest_time[:10] == target_date
            and (latest_dt.hour, latest_dt.minute) >= (14, 55)
        )
        status = "fresh" if is_fresh else "closed" if is_closed else "stale"
        has_flow_5m = flow_5m is not None
        attitude = (
            _portfolio_flow_attitude(flow_5m, flow_5m_abs)
            if is_fresh and has_flow_5m
            else {
                "level": "neutral",
                "label": "基线建立中",
                "ratio": None,
            }
            if is_fresh
            else {
                "level": "",
                "label": "",
                "ratio": None,
            }
        )
        out[code] = {
            "main_net_inflow": latest.get("main_net_inflow"),
            "max_net_inflow": latest.get("max_net_inflow"),
            "lg_net_inflow": latest.get("lg_net_inflow"),
            "mid_net_inflow": latest.get("mid_net_inflow"),
            "sm_net_inflow": latest.get("sm_net_inflow"),
            "flow_1m": flow_1m,
            "flow_5m": flow_5m,
            "flow_5m_status": (
                "available"
                if is_fresh and has_flow_5m
                else "baseline_building" if is_fresh else "unavailable"
            ),
            "flow_15m": flow_15m,
            "flow_latest_time": latest_time,
            "flow_trade_date": latest_time[:10],
            "flow_age_seconds": flow_age_seconds,
            "flow_status": status,
            "flow_attitude": attitude["level"],
            "flow_attitude_label": attitude["label"],
            "flow_attitude_ratio": attitude["ratio"],
            "flow_attitude_basis": (
                "minute_5m_fresh"
                if is_fresh and has_flow_5m
                else "minute_current_fresh"
                if is_fresh
                else "minute_day_close"
                if is_closed
                else ""
            ),
            "flow_source": latest.get("data_source") or "minute_flow",
            "expected_flow_date": target_date,
        }
    return out


def _portfolio_prev_close(cur_price: float, price_change, pre_close, change_pct) -> float | None:
    """昨收价：优先「现价-涨跌额」(与行情同源)，再日K pre_close，最后涨跌幅反推。"""
    pr = float(cur_price or 0)
    if pr <= 0:
        return None
    if price_change is not None:
        pc = pr - float(price_change)
        if pc > 0:
            return pc
    if pre_close is not None:
        pc = float(pre_close)
        if pc > 0:
            return pc
    chg = float(change_pct or 0)
    if chg == -100:
        return None
    return pr / (1 + chg / 100)


def _portfolio_today_trades(code: str, trade_date: str | None = None) -> list[dict]:
    _ensure_portfolio_trans_log_table()
    try:
        if trade_date:
            return _read_sql("""
                SELECT trans_type, price, shares, source
                FROM st_portfolio_trans_log
                WHERE stock_code = :c AND trans_date = :d
                ORDER BY created_at, id
            """, {"c": code, "d": str(trade_date)[:10]})
        return _read_sql("""
            SELECT trans_type, price, shares, source
            FROM st_portfolio_trans_log
            WHERE stock_code = :c AND trans_date = CURDATE()
            ORDER BY created_at, id
        """, {"c": code})
    except Exception:
        return []


def _portfolio_is_today_buy_position(row: dict | None, trade_date: str | None = None) -> bool:
    if not row:
        return False
    pos_date = str(row.get("position_date") or "")[:10]
    src = str(row.get("position_source") or "").lower()
    target_date = str(trade_date or date.today().isoformat())[:10]
    return src == "today_buy" and pos_date == target_date


def _portfolio_effective_today_trades(
    stock_code: str,
    shares: int,
    cost_price: float,
    position_row: dict | None = None,
    trade_date: str | None = None,
) -> list[dict]:
    trades = _portfolio_today_trades(stock_code, trade_date) if stock_code else []
    if trades:
        return trades
    if _portfolio_is_today_buy_position(position_row, trade_date) and int(shares or 0) > 0 and float(cost_price or 0) > 0:
        return [{
            "trans_type": "buy",
            "price": float(cost_price),
            "shares": int(shares),
            "source": "position_add",
        }]
    return []


def _portfolio_today_trade_state(shares: int, trades: list[dict] | None) -> dict:
    sh = int(shares or 0)
    buy_qty = sell_qty = 0
    buy_amount = sell_amount = 0.0
    for row in trades or []:
        qty = int(row.get("shares") or 0)
        px = float(row.get("price") or 0)
        if qty <= 0:
            continue
        if str(row.get("trans_type", "")).lower() == "sell":
            sell_qty += qty
            sell_amount += max(px, 0) * qty
        else:
            buy_qty += qty
            buy_amount += max(px, 0) * qty

    start_shares = max(0, sh - buy_qty + sell_qty)
    has_today_trade = buy_qty > 0 or sell_qty > 0
    is_today_open = start_shares == 0 and buy_qty > 0 and sh > 0
    is_today_cleared = sh == 0 and sell_qty > 0 and (start_shares > 0 or buy_qty > 0)
    is_today_reopened = start_shares > 0 and buy_qty > 0 and sell_qty >= start_shares and sh > 0

    status = "holding" if sh > 0 else "watch"
    label = ""
    if is_today_cleared:
        status = "today_cleared"
        label = "今日清仓" if start_shares > 0 else "日内清仓"
    elif is_today_reopened:
        status = "today_reopened"
        label = "今日重开"
    elif is_today_open:
        status = "today_open"
        label = "今日开仓"
    elif has_today_trade:
        status = "today_traded"
        label = "今日交易"

    return {
        "today_start_shares": start_shares,
        "today_buy_shares": buy_qty,
        "today_sell_shares": sell_qty,
        "today_buy_amount": round(buy_amount, 2),
        "today_sell_amount": round(sell_amount, 2),
        "has_today_trade": has_today_trade,
        "is_today_open": is_today_open,
        "is_today_cleared": is_today_cleared,
        "is_today_reopened": is_today_reopened,
        "today_position_status": status,
        "today_position_label": label,
    }


def _portfolio_day_profit(
    shares: int,
    cur_price: float,
    live_price,
    price_change,
    pre_close,
    change_pct,
    stock_code: str = "",
    trades: list[dict] | None = None,
    trade_date: str | None = None,
) -> float | None:
    """
    当日盈亏（对齐东方财富常见口径）：
    无当日成交时 ≈ 持股数量 × 涨跌额 = (现价 - 昨收) × 股数；
    有当日成交时按昨日持仓、今日买入、今日卖出逐笔配对，清仓票保留已实现盈亏。
    现价与涨跌额必须同源，禁止「实时价 + 过期日K昨收」混用。
    """
    sh = int(shares or 0)
    pr = float(cur_price or 0)
    if pr <= 0:
        return None
    chg_amt = None
    if price_change is not None:
        chg_amt = float(price_change)
    elif live_price is None and pre_close is not None:
        pc = float(pre_close)
        if pc > 0:
            chg_amt = pr - pc
    if chg_amt is None:
        pc = _portfolio_prev_close(pr, None, pre_close, change_pct)
        if not pc or pc <= 0:
            return None
        chg_amt = pr - pc
    prev_close = pr - chg_amt
    if prev_close <= 0:
        return round(sh * chg_amt, 2)

    trades = list(trades) if trades is not None else (_portfolio_today_trades(stock_code, trade_date) if stock_code else [])
    if sh <= 0 and not trades:
        return None

    buy_qty = 0
    sell_qty = 0
    for row in trades or []:
        qty = int(row.get("shares") or 0)
        if qty <= 0:
            continue
        if str(row.get("trans_type", "")).lower() == "sell":
            sell_qty += qty
        else:
            buy_qty += qty

    start_shares = max(0, sh - buy_qty + sell_qty)
    lots = []
    if start_shares > 0:
        lots.append({"qty": start_shares, "basis": prev_close})

    realized = 0.0
    for row in trades or []:
        px = float(row.get("price") or 0)
        qty = int(row.get("shares") or 0)
        if px <= 0 or qty <= 0:
            continue
        if str(row.get("trans_type", "")).lower() != "sell":
            lots.append({"qty": qty, "basis": px})
            realized -= _portfolio_trade_fee("buy", px, qty)
            continue

        remaining = qty
        realized -= _portfolio_trade_fee("sell", px, qty)
        while remaining > 0 and lots:
            lot = lots[0]
            matched = min(remaining, int(lot["qty"]))
            realized += (px - float(lot["basis"])) * matched
            lot["qty"] -= matched
            remaining -= matched
            if lot["qty"] <= 0:
                lots.pop(0)
        if remaining > 0:
            realized += (px - prev_close) * remaining

    unrealized = sum((pr - float(lot["basis"])) * int(lot["qty"]) for lot in lots if int(lot["qty"]) > 0)
    day_pnl = realized + unrealized
    return round(day_pnl, 2)


def _portfolio_snapshot_ttl_seconds(live_mode: bool) -> int:
    if live_mode:
        # The live page polls frequently, but rebuilding the full portfolio
        # snapshot on every request overloads both MySQL and the QMT bridge.
        # Keep the API responsive while still allowing sub-second UI polling
        # to observe the latest persisted snapshot.
        return _trading_live_ttl_seconds(60, intraday_seconds=3)
    return 30 if _is_monitor_trading_time() else 120


def _portfolio_apply_snapshot_quote(
    row: dict,
    *,
    portfolio_mode: str,
    close_trade_date: str,
    kline: dict | None,
    live_quote: dict | None = None,
    closed_quote: dict | None = None,
    expected_previous_trade_date: str = "",
) -> None:
    """Apply the freshest valid quote for intraday or post-close display."""
    kline = kline or {}
    kline_trade_date = str(kline.get("trade_date") or "")[:10]
    kline_is_close = bool(kline and kline_trade_date == close_trade_date)

    if portfolio_mode == "intraday":
        _portfolio_apply_quote(row, live_quote)
    elif closed_quote and str(closed_quote.get("snapshot_at") or "")[:10] == close_trade_date:
        _portfolio_apply_quote(row, closed_quote)
    elif kline_is_close:
        _portfolio_apply_kline_quote(row, kline, status="closed")
    else:
        _portfolio_apply_kline_quote(row, kline, status="previous_close")

    _portfolio_rebase_quote_change(
        row,
        kline,
        expected_previous_trade_date=expected_previous_trade_date,
    )


def _build_portfolio_snapshot(*, force_live: bool = False) -> dict:
    # Schema maintenance belongs to startup/migration paths.  Doing
    # information_schema checks (and potentially ALTER TABLE) in a hot read
    # endpoint makes a transient database lock visible as a page timeout.
    rows = _read_sql("""
        SELECT p.* FROM st_user_portfolio p
        ORDER BY (p.shares > 0) DESC, p.sort_order, p.id
    """)
    if not rows:
        return {"data": [], "total": 0, "summary": {}}

    codes, placeholders, code_params = _portfolio_stock_code_query(
        (row.get("stock_code") for row in rows),
        prefix="snapshot_code",
    )
    if not codes:
        return {"data": rows, "total": len(rows), "summary": {}}

    kline_map = {}
    try:
        kline_rows = _read_sql(f"""
            SELECT stock_code, trade_date, open, high, low, close, volume, amount,
                   change_pct, short_name, pre_close
            FROM sm_stock_kline
            WHERE k_type = 1 AND stock_code IN ({placeholders})
              AND trade_date >= DATE_SUB(CURDATE(), INTERVAL 10 DAY)
            ORDER BY stock_code, trade_date DESC
        """, code_params)
        for row in kline_rows:
            stock_code = str(row["stock_code"])
            if stock_code not in kline_map:
                kline_map[stock_code] = row
        missing_kline = [c for c in codes if c not in kline_map]
        if missing_kline:
            etf_codes, etf_ph, etf_params = _portfolio_stock_code_query(
                missing_kline,
                prefix="snapshot_etf_code",
            )
            if etf_codes:
                etf_rows = _read_sql(f"""
                    SELECT etf_code AS stock_code, trade_date, open, high, low,
                           close, volume, amount, change_pct, short_name, pre_close
                    FROM sm_etf_kline
                    WHERE k_type = 1 AND adjust_type = 0
                      AND etf_code IN ({etf_ph})
                      AND trade_date >= DATE_SUB(CURDATE(), INTERVAL 10 DAY)
                    ORDER BY etf_code, trade_date DESC
                """, etf_params)
                for row in etf_rows:
                    etf_code = str(row["stock_code"])
                    if etf_code not in kline_map:
                        kline_map[etf_code] = row
    except Exception as exc:
        _record_fallback('_build_portfolio_snapshot:5137', exc)

    portfolio_mode = _portfolio_market_mode()
    close_trade_date = _portfolio_close_trade_date()
    quote_trade_date = date.today().isoformat() if portfolio_mode == "intraday" else close_trade_date
    try:
        expected_previous_trade_date = _portfolio_last_trade_date(
            date.fromisoformat(quote_trade_date) - timedelta(days=1)
        )
    except (TypeError, ValueError):
        expected_previous_trade_date = ""
    flow_target_date = date.today().isoformat() if portfolio_mode == "intraday" else close_trade_date
    closed_quotes = {}
    try:
        # A page read never enters a remote provider.  The independent
        # Sina/Tencent watchlist task publishes a validated snapshot in the
        # background; this read path will not substitute a QMT row when that
        # public quorum is unavailable.
        live_quotes = _portfolio_fetch_live_quotes(codes, force=force_live) if portfolio_mode == "intraday" else {}
        if portfolio_mode != "intraday":
            closed_quotes = _portfolio_fetch_closed_quotes(codes, close_trade_date)
    except Exception:
        live_quotes = {}
        closed_quotes = {}
    fast_overlay = None
    if portfolio_mode == "intraday":
        try:
            from server.common.holding_fast_monitor import get_fast_portfolio_overlay

            fast_overlay = get_fast_portfolio_overlay(quote_trade_date)
            if fast_overlay:
                live_quotes = {**live_quotes, **(fast_overlay.get("quotes") or {})}
        except Exception:
            fast_overlay = None
    # Minute-flow refresh is a provider call plus a write/delete cycle.  It is
    # intentionally excluded from the read path; the scheduler/capital-flow
    # endpoint owns that refresh and this page only reads persisted rows.
    flow_min_refresh = {"status": "cached_only", "rows": 0}
    flow_min_map = _portfolio_min_flow_summary(
        codes,
        trade_date=flow_target_date,
        market_mode=portfolio_mode,
    )

    flow_map: dict[str, dict] = {}
    try:
        flow_rows = _read_sql(f"""
            SELECT f.stock_code, f.trade_date, f.main_net_inflow, f.max_net_inflow,
                   f.lg_net_inflow, f.mid_net_inflow, f.sm_net_inflow, f.data_source
            FROM sm_stock_capital_flow_daily f
            WHERE f.stock_code IN ({placeholders})
              AND f.trade_date = :flow_date
        """, {**code_params, "flow_date": flow_target_date})
        for item in flow_rows:
            flow_map[str(item.get("stock_code") or "").strip().zfill(6)] = item
    except Exception:
        flow_map = {}

    profile_map: dict[str, dict] = {}
    try:
        profile_rows = _read_sql(f"""
            SELECT stock_code, industry AS industry_name
            FROM sm_stock_snapshot
            WHERE stock_code IN ({placeholders})
        """, code_params)
        for item in profile_rows:
            profile_map[str(item.get("stock_code") or "").strip().zfill(6)] = {
                "industry_name": item.get("industry_name") or "",
            }
    except Exception:
        profile_map = {}
    try:
        profile_date = close_trade_date
        concept_rows = _read_sql(f"""
            SELECT stock_code, concept_tag, pop_tag, snapshot_date
            FROM st_hot_rank_ths
            WHERE snapshot_date = :profile_date
              AND stock_code IN ({placeholders})
        """, {**code_params, "profile_date": profile_date})
        for item in concept_rows:
            stock_code = str(item.get("stock_code") or "").strip().zfill(6)
            profile_map.setdefault(stock_code, {})
            profile_map[stock_code]["concept_tag"] = item.get("concept_tag") or ""
            profile_map[stock_code]["pop_tag"] = item.get("pop_tag") or ""
            profile_map[stock_code]["concept_tag_date"] = str(
                item.get("snapshot_date") or ""
            )[:10]
    except Exception as exc:
        _record_fallback('_build_portfolio_snapshot:5196', exc)

    tech_cache_key = "portfolio_tech_risk_signal"
    tech_risk_news_signal = _cache_get(
        tech_cache_key,
        ttl_seconds=_trading_live_ttl_seconds(900, intraday_seconds=900),
    )
    if tech_risk_news_signal is None:
        tech_risk_news_signal = {
            "status": "skipped",
            "triggered": False,
            "headline": "自选股刷新跳过慢风险扫描",
            "summary": "行情刷新优先返回，技术风险信号由独立页面/缓存更新。",
            "generated_at": datetime.now().isoformat(timespec="seconds"),
        }

    today_trades_map = {}
    try:
        all_trades = _read_sql(f"""
            SELECT stock_code, trans_type, price, shares, source
            FROM st_portfolio_trans_log
            WHERE stock_code IN ({placeholders}) AND trans_date = CURDATE()
            ORDER BY stock_code, created_at, id
        """, code_params)
        for row in all_trades:
            stock_code = str(row["stock_code"]).strip().zfill(6)
            today_trades_map.setdefault(stock_code, []).append(row)
    except Exception as exc:
        _record_fallback('_build_portfolio_snapshot:5216', exc)

    holding_intraday_bars: dict[str, dict] = {}
    holding_news_map: dict[str, list[dict]] = {}
    holding_codes = [
        str(row.get("stock_code") or "").strip().zfill(6)
        for row in rows
        if int(row.get("shares") or 0) > 0 and str(row.get("stock_code") or "").strip()
    ]
    if holding_codes:
        try:
            from server.common.holding_t0_alert import load_holding_intraday_bars, load_holding_live_news

            holding_intraday_bars = load_holding_intraday_bars(
                get_engine(),
                get_kline_engine(),
                codes=holding_codes,
                trade_date=quote_trade_date,
            )
            holding_news_map = load_holding_live_news(
                get_engine(),
                rows,
                trade_date=quote_trade_date,
            )
        except Exception as exc:
            logger.warning("holding intraday bar/news load failed: %s", exc)
            holding_intraday_bars = {}
            holding_news_map = {}
        if fast_overlay and isinstance(fast_overlay.get("bars"), dict):
            for _fc, _fb in fast_overlay["bars"].items():
                if not isinstance(_fb, dict) or not _fb.get("bars"):
                    continue
                _prev_bar = holding_intraday_bars.get(_fc)
                if not _prev_bar or str(_fb.get("latest_time") or "") >= str(_prev_bar.get("latest_time") or ""):
                    holding_intraday_bars[_fc] = _fb

    total_hold_profit = 0.0
    today_hold_profit = 0.0
    holding_count = 0
    today_open_count = 0
    today_cleared_count = 0
    watch_advice_counts: dict[str, int] = {}
    drawdown_guard_counts: dict[str, int] = {"HIGH": 0, "MEDIUM": 0, "LOW": 0, "DATA": 0}
    quote_status_counts: dict[str, int] = {}
    quote_source_counts: dict[str, int] = {}
    quote_moments: list[str] = []
    for row in rows:
        stock_code = str(row.get("stock_code") or "").strip().zfill(6)
        profile = profile_map.get(stock_code) or {}
        row["industry_name"] = profile.get("industry_name") or row.get("industry_name") or ""
        row["concept_tag"] = profile.get("concept_tag") or row.get("concept_tag") or ""
        row["pop_tag"] = profile.get("pop_tag") or row.get("pop_tag") or ""
        row["concept_tag_date"] = profile.get("concept_tag_date") or ""
        row["holding_news_hits"] = holding_news_map.get(stock_code, [])
        direct_risk_hit = next(
            (nh for nh in row["holding_news_hits"] if str(nh.get("direction") or "") == "RISK"),
            None,
        )
        row["macro_risk_triggered"] = bool(
            (
                tech_risk_news_signal.get("triggered")
                and int(row.get("shares") or 0) > 0
                and holding_matches_signal(row, tech_risk_news_signal)
            )
            or (int(row.get("shares") or 0) > 0 and direct_risk_hit is not None)
        )
        row["macro_risk_reason"] = (
            tech_risk_news_signal.get("action")
            if (
                tech_risk_news_signal.get("triggered")
                and int(row.get("shares") or 0) > 0
                and holding_matches_signal(row, tech_risk_news_signal)
            )
            else (
                f"[{direct_risk_hit.get('publish_time') or '最新'}] {direct_risk_hit.get('title')}"
                if direct_risk_hit and int(row.get("shares") or 0) > 0
                else ""
            )
        )
        kline = kline_map.get(stock_code, {})
        row["kline_pre_close"] = kline.get("pre_close")
        row["kline_close"] = kline.get("close")
        row["kline_trade_date"] = str(kline.get("trade_date", ""))[:10] if kline.get("trade_date") else None
        target_trade_date = _portfolio_quote_trade_date(row)
        _portfolio_apply_snapshot_quote(
            row,
            portfolio_mode=portfolio_mode,
            close_trade_date=close_trade_date,
            kline=kline,
            live_quote=live_quotes.get(stock_code),
            closed_quote=closed_quotes.get(stock_code),
            expected_previous_trade_date=expected_previous_trade_date,
        )
        flow = flow_map.get(stock_code) or {}
        row["main_net_inflow"] = flow.get("main_net_inflow")
        row["max_net_inflow"] = flow.get("max_net_inflow")
        row["lg_net_inflow"] = flow.get("lg_net_inflow")
        row["mid_net_inflow"] = flow.get("mid_net_inflow")
        row["sm_net_inflow"] = flow.get("sm_net_inflow")
        row["flow_trade_date"] = str(flow.get("trade_date", ""))[:10] if flow.get("trade_date") else ""
        row["flow_source"] = flow.get("data_source") or ""
        row["expected_flow_date"] = flow_target_date
        row["flow_status"] = "closed" if flow and portfolio_mode != "intraday" else "stale" if flow else "missing"
        row["flow_attitude"] = ""
        row["flow_attitude_label"] = ""
        row["flow_attitude_ratio"] = None
        row["flow_attitude_basis"] = ""
        min_flow = flow_min_map.get(stock_code) or {}
        row["flow_1m"] = min_flow.get("flow_1m")
        row["flow_5m"] = min_flow.get("flow_5m")
        row["flow_15m"] = min_flow.get("flow_15m")
        row["flow_latest_time"] = min_flow.get("flow_latest_time") or ""
        row["flow_age_seconds"] = min_flow.get("flow_age_seconds")
        min_status = str(min_flow.get("flow_status") or "")
        if min_status in {"fresh", "closed"}:
            for field in ("main_net_inflow", "max_net_inflow", "lg_net_inflow", "mid_net_inflow", "sm_net_inflow"):
                if min_flow.get(field) is not None:
                    row[field] = min_flow.get(field)
            row["flow_trade_date"] = min_flow.get("flow_trade_date") or row["flow_trade_date"]
            row["flow_source"] = min_flow.get("flow_source") or row["flow_source"]
            row["flow_status"] = min_status
            row["flow_attitude"] = min_flow.get("flow_attitude") or ""
            row["flow_attitude_label"] = min_flow.get("flow_attitude_label") or ""
            row["flow_attitude_ratio"] = min_flow.get("flow_attitude_ratio")
            row["flow_attitude_basis"] = min_flow.get("flow_attitude_basis") or ""
        elif min_flow and not flow:
            # Keep the timestamp for diagnostics, but never turn an incomplete
            # or old snapshot into a current trading signal.
            row["flow_status"] = "stale"
            row["flow_trade_date"] = min_flow.get("flow_trade_date") or ""
            row["flow_source"] = min_flow.get("flow_source") or ""
        if row["flow_status"] == "closed" and row.get("main_net_inflow") is not None:
            daily_attitude = _portfolio_daily_flow_attitude(row.get("main_net_inflow"), row.get("quote_amount") or row.get("amount"))
            row["flow_attitude"] = daily_attitude["level"]
            row["flow_attitude_label"] = daily_attitude["label"]
            row["flow_attitude_ratio"] = daily_attitude["ratio"]
            row["flow_attitude_basis"] = row["flow_attitude_basis"] or "daily_close"
        if row["flow_status"] not in {"fresh", "closed"}:
            for field in (
                "main_net_inflow", "max_net_inflow", "lg_net_inflow",
                "mid_net_inflow", "sm_net_inflow", "flow_1m", "flow_5m", "flow_15m",
            ):
                row[field] = None
        row["flow_is_stale"] = row["flow_status"] in {"stale", "missing"}
        if row.get("cur_price") is None:
            fallback_status = "stale" if portfolio_mode == "intraday" else "previous_close"
            _portfolio_apply_kline_quote(row, kline, status=fallback_status)
        if row.get("change_pct") is None:
            row["change_pct"] = kline.get("change_pct")
        if row.get("current_name") is None:
            row["current_name"] = kline.get("short_name")
        row["quote_status"] = row.get("quote_status") or "missing"
        quote_status = str(row.get("quote_status") or "missing")
        quote_status_counts[quote_status] = quote_status_counts.get(quote_status, 0) + 1
        quote_source = str(row.get("quote_source") or "missing")
        quote_source_counts[quote_source] = quote_source_counts.get(quote_source, 0) + 1
        quote_moment = str(row.get("quote_snapshot_at") or row.get("quote_trade_date") or "")
        if quote_moment:
            quote_moments.append(quote_moment)

        trade_date = str(row.get("quote_trade_date") or target_trade_date or _portfolio_quote_trade_date(row))[:10]
        row["quote_trade_date"] = trade_date
        cost_price = float(row.get("cost_price") or 0)
        current_price = float(row.get("cur_price") or 0) if row.get("cur_price") is not None else 0.0
        shares = int(row.get("shares") or 0)
        trades = today_trades_map.get(stock_code, [])
        if not trades and _portfolio_is_today_buy_position(row, trade_date) and shares > 0 and cost_price > 0:
            trades = [{"trans_type": "buy", "price": cost_price, "shares": shares, "source": "position_add"}]

        trade_state = _portfolio_today_trade_state(shares, trades)
        row.update(trade_state)
        row["is_holding"] = shares > 0
        hold_profit = _portfolio_cost_profit(shares, current_price, cost_price)
        row["profit"] = hold_profit
        row["profit_pct"] = round((current_price / cost_price - 1) * 100, 2) if shares > 0 and current_price > 0 and cost_price > 0 else None
        row["today_profit"] = _portfolio_day_profit(
            shares,
            current_price,
            row.get("live_price"),
            row.get("price_change"),
            row.get("quote_prev_close") or row.get("kline_pre_close"),
            row.get("change_pct"),
            row["stock_code"],
            trades,
            trade_date,
        )
        row["display_name"] = row.get("current_name") or row.get("short_name") or row["stock_code"]
        row["snapshot_at"] = row.get("quote_snapshot_at") or ""
        t1_blocked_today = _portfolio_is_today_buy_position(row, trade_date)
        sellable_shares = (
            0
            if (shares <= 0 or t1_blocked_today)
            else max(0, shares - int(trade_state.get("today_buy_shares") or 0))
        )
        row["sellable_shares"] = sellable_shares
        row["t1_blocked"] = bool(shares > 0 and sellable_shares <= 0)
        if shares > 0:
            try:
                from server.common.holding_t0_alert import evaluate_intraday_t0_pullback

                bar = holding_intraday_bars.get(stock_code) or {}
                live_q = live_quotes.get(stock_code) or {}
                same_day_kline = str(kline.get("trade_date") or "")[:10] == trade_date
                k_open = kline.get("open") if same_day_kline else None
                k_high = kline.get("high") if same_day_kline else None
                k_low = kline.get("low") if same_day_kline else None
                k_vol = kline.get("volume") if same_day_kline else None
                k_amt = kline.get("amount") if same_day_kline else None
                pre_ref = (
                    row.get("quote_prev_close")
                    or bar.get("pre_close")
                    or (kline.get("pre_close") if same_day_kline else kline.get("close"))
                )
                high_cands = [
                    float(v)
                    for v in (bar.get("high"), k_high, current_price if current_price > 0 else None)
                    if v is not None and float(v) > 0
                ]
                today_sold_qty = int(trade_state.get("today_sell_shares") or 0)
                today_sold_amt = float(trade_state.get("today_sell_amount") or 0.0)
                row["t0_pullback_alert"] = evaluate_intraday_t0_pullback(
                    stock_code=stock_code,
                    short_name=row["display_name"],
                    price=current_price or bar.get("close") or (kline.get("close") if same_day_kline else None),
                    open_price=bar.get("open") or k_open,
                    high_price=max(high_cands) if high_cands else None,
                    low_price=bar.get("low") or k_low,
                    pre_close=pre_ref,
                    vwap=bar.get("vwap"),
                    amount=live_q.get("amount") or bar.get("amount") or k_amt,
                    volume=live_q.get("volume") or bar.get("volume") or k_vol,
                    shares=shares,
                    sellable_shares=sellable_shares,
                    t1_blocked=row["t1_blocked"],
                    flow_level=str(row.get("flow_attitude") or ""),
                    cost_price=cost_price,
                    trade_date=trade_date,
                    as_of=bar.get("latest_time") or row["snapshot_at"] or trade_date,
                    peak_time=bar.get("peak_time") or "",
                    minute_bars=bar.get("bars") or (),
                    today_sell_shares=today_sold_qty,
                    today_avg_sell_price=(today_sold_amt / today_sold_qty) if today_sold_qty > 0 and today_sold_amt > 0 else None,
                    news_hits=row.get("holding_news_hits"),
                )
            except Exception as exc:
                logger.warning("holding t0 pullback evaluation failed for %s: %s", stock_code, exc)
                row["t0_pullback_alert"] = {"triggered": False, "severity": "NONE", "status": "ERROR"}
        else:
            row["t0_pullback_alert"] = {"triggered": False, "severity": "NONE", "status": "NONE"}
        row["watch_analysis"] = _portfolio_build_watch_analysis(row)
        advice = str((row["watch_analysis"] or {}).get("operation_advice") or "")
        if advice:
            watch_advice_counts[advice] = watch_advice_counts.get(advice, 0) + 1
        guard_level = str(((row["watch_analysis"] or {}).get("drawdown_guard") or {}).get("level") or "LOW").upper()
        drawdown_guard_counts[guard_level] = drawdown_guard_counts.get(guard_level, 0) + 1

        if row.get("is_today_open") or row.get("is_today_reopened"):
            today_open_count += 1
        if row.get("is_today_cleared"):
            today_cleared_count += 1
        if shares > 0:
            holding_count += 1
            if hold_profit is not None:
                total_hold_profit += hold_profit
        if row["today_profit"] is not None:
            today_hold_profit += row["today_profit"]

    _portfolio_apply_flow_anomalies(
        rows,
        expected_trade_date=flow_target_date,
    )

    tech_risk_signal = dict(tech_risk_news_signal or {})
    exposed_holdings = [
        {
            "stock_code": str(row.get("stock_code") or ""),
            "short_name": row.get("display_name") or row.get("short_name") or "",
            "reason": row.get("macro_risk_reason") or tech_risk_signal.get("headline") or "",
        }
        for row in rows
        if row.get("macro_risk_triggered")
    ]
    tech_risk_signal["exposed_holdings"] = exposed_holdings
    tech_risk_signal["exposed_holding_count"] = len(exposed_holdings)

    if portfolio_mode == "post_close":
        _attach_verified_display_bars(rows, close_trade_date)

    # Attach standardized 5-tier capital flow breakdown (主力/超大/大/中/小) without altering alert semantics
    try:
        from server.engine.market_truth import attach_capital_flow_breakdown, build_capital_flow_breakdown

        missing_cf_rows: list[dict] = []
        for r in rows:
            if r.get("flow_status") in {"fresh", "closed"} and r.get("main_net_inflow") is not None:
                f_time = str(r.get("flow_latest_time") or "")
                if not f_time and r.get("flow_trade_date"):
                    f_time = f"{r['flow_trade_date']} 收盘"
                r["capital_flow_breakdown"] = build_capital_flow_breakdown(
                    main_net=r.get("main_net_inflow"),
                    super_large_net=r.get("max_net_inflow"),
                    large_net=r.get("lg_net_inflow"),
                    medium_net=r.get("mid_net_inflow"),
                    small_net=r.get("sm_net_inflow"),
                    flow_time=f_time,
                    flow_source=str(r.get("flow_source") or ("sm_stock_capital_flow_min" if r.get("flow_status") == "fresh" else "sm_stock_capital_flow_daily")),
                )
            else:
                missing_cf_rows.append(r)
        if missing_cf_rows:
            attach_capital_flow_breakdown(get_engine(), missing_cf_rows, trade_date=flow_target_date)
    except Exception:
        pass

    from server.common.account_cash import read_account_cash

    cash_info = read_account_cash()

    return {
        "data": rows,
        "total": len(rows),
        "summary": {
            "holding_count": holding_count,
            "total_hold_profit": round(total_hold_profit, 2),
            "today_hold_profit": round(today_hold_profit, 2),
            "available_cash_yuan": cash_info.get("available_cash_yuan"),
            "available_cash_source": cash_info.get("source"),
            "today_open_count": today_open_count,
            "today_cleared_count": today_cleared_count,
            "quote_source": (
                next(iter(quote_source_counts))
                if len(quote_source_counts) == 1
                else "mixed"
            ),
            "quote_source_counts": quote_source_counts,
            "quote_generated_at": max(quote_moments) if quote_moments else "",
            "quote_status_counts": quote_status_counts,
            "flow_min_refresh": flow_min_refresh,
            "watch_advice_counts": watch_advice_counts,
            "drawdown_guard_counts": drawdown_guard_counts,
            "drawdown_guard_alerts": int(drawdown_guard_counts.get("HIGH", 0) + drawdown_guard_counts.get("MEDIUM", 0)),
            "tech_risk_signal": tech_risk_signal,
            "tech_risk_alerts": int(tech_risk_signal.get("exposed_holding_count") or 0) if tech_risk_signal.get("triggered") else 0,
            "t0_pullback_alerts": sum(
                1 for r in rows if (r.get("t0_pullback_alert") or {}).get("triggered")
            ),
        },
    }


def _get_portfolio_snapshot(
    live_mode: bool,
    *,
    force_live: bool = False,
    force_request_id: str = "",
) -> dict:
    ttl_seconds = _portfolio_snapshot_ttl_seconds(live_mode)
    cache_key = "portfolio_snapshot"
    force_request_id = str(force_request_id or "").strip()[:128] if force_live else ""
    completed_force = _portfolio_completed_force_result(force_request_id)
    if completed_force is not None:
        if live_mode:
            return {
                **completed_force,
                "live": True,
                "force": True,
                "force_reused": True,
            }
        return completed_force
    entry = _cache_peek(cache_key)
    stale = entry[1] if entry is not None else None
    if not force_live and _portfolio_snapshot_entry_is_fresh(entry, ttl_seconds):
        if live_mode:
            return {**entry[1], "live": True}
        return entry[1]

    # The live page can poll frequently and multiple browser sessions may do so
    # together.  Exactly one request may run the multi-query builder.  Other
    # stale normal reads return immediately.  A cold or forced read may wait a
    # tightly bounded interval so the usual ~100 ms build can finish, but a
    # wedged builder cannot exhaust the FastAPI threadpool.
    if stale is not None and not force_live:
        acquired = _portfolio_snapshot_build_lock.acquire(blocking=False)
    else:
        acquired = _portfolio_snapshot_build_lock.acquire(
            timeout=PORTFOLIO_SNAPSHOT_LOCK_WAIT_SECONDS,
        )
    if not acquired:
        if stale is not None and not force_live and "error" not in stale:
            return {
                **stale,
                **({"live": True} if live_mode else {}),
                "snapshot_stale": True,
                "snapshot_refreshing": True,
            }
        return {
            "data": stale.get("data", []) if isinstance(stale, dict) else [],
            "total": stale.get("total", 0) if isinstance(stale, dict) else 0,
            "summary": stale.get("summary", {}) if isinstance(stale, dict) else {},
            "live": bool(live_mode),
            "error": "portfolio snapshot refresh is already in progress",
            "retryable": True,
            "snapshot_stale": stale is not None,
            "snapshot_refreshing": True,
            "force": force_live,
        }
    try:
        # A same-id force request may have finished while this retry waited for
        # the build lock.  Recheck after acquiring it so the waiter cannot turn
        # a just-completed idempotent refresh into a second full rebuild.
        if force_live and force_request_id:
            completed_force = _portfolio_completed_force_result(force_request_id)
            if completed_force is not None:
                if live_mode:
                    return {
                        **completed_force,
                        "live": True,
                        "force": True,
                        "force_reused": True,
                    }
                return completed_force
        # Recheck after winning the lock because another request may have
        # published between our first cache read and this nonblocking acquire.
        if not force_live:
            refreshed_entry = _cache_peek(cache_key)
            if _portfolio_snapshot_entry_is_fresh(refreshed_entry, ttl_seconds):
                if live_mode:
                    return {**refreshed_entry[1], "live": True}
                return refreshed_entry[1]
        with _cache_lock:
            build_generation = _portfolio_snapshot_generation
        try:
            result = _build_portfolio_snapshot(force_live=force_live)
            if "error" in result:
                result = {**result, "retryable": True}
            if not _portfolio_snapshot_cache_publish(
                result,
                generation=build_generation,
                force_request_id=(
                    force_request_id
                    if force_live and "error" not in result
                    else ""
                ),
            ):
                return {
                    "data": [],
                    "total": 0,
                    "summary": {},
                    "live": bool(live_mode),
                    "error": "portfolio snapshot was invalidated during refresh",
                    "retryable": True,
                    "snapshot_superseded": True,
                    "force": force_live,
                }
            if live_mode:
                return {**result, "live": True, "force": force_live}
            return result
        except Exception as exc:
            with _cache_lock:
                generation_is_current = build_generation == _portfolio_snapshot_generation
            if stale is not None and generation_is_current and "error" not in stale:
                fallback = {
                    **stale,
                    "snapshot_stale": True,
                    "snapshot_error": str(exc)[:200],
                    "retryable": True,
                }
                _portfolio_snapshot_cache_publish(
                    fallback,
                    generation=build_generation,
                )
                response = {
                    **fallback,
                    **({"live": True} if live_mode else {}),
                    "force": force_live,
                }
                if force_live:
                    response["error"] = (
                        "portfolio snapshot refresh failed: " + str(exc)[:160]
                    )
                return response
            failure = {
                "data": [],
                "total": 0,
                "summary": {},
                "error": str(exc)[:200],
                "retryable": True,
            }
            if generation_is_current:
                _portfolio_snapshot_cache_publish(
                    failure,
                    generation=build_generation,
                )
            else:
                failure["snapshot_superseded"] = True
            return failure
    finally:
        _portfolio_snapshot_build_lock.release()


def _invalidate_portfolio_snapshot_cache() -> None:
    global _portfolio_snapshot_generation
    with _cache_lock:
        _portfolio_snapshot_generation += 1
        _cache_store.pop("portfolio_snapshot", None)
        _portfolio_completed_force_requests.clear()
    # Stock-detail results and their short-lived shared holding-strategy overlay
    # must never retain an old position/action after a portfolio mutation.
    _cache_drop_prefix("stock_detail_")
    try:
        from server.engine.solo_cockpit import invalidate_solo_cockpit_cache
        invalidate_solo_cockpit_cache(get_engine())
    except Exception:
        pass


def _invalidate_market_runtime_caches() -> None:
    _cache_drop_prefix("portfolio_live_quotes_")
    _invalidate_portfolio_snapshot_cache()
    _cache_drop_prefix("monitor_data_")
    _cache_drop_prefix("sector_movement_")


@router.get("/portfolio/list")
def portfolio_list():
    """持仓列表（带实时行情）"""
    return _get_portfolio_snapshot(live_mode=False)


@router.get("/portfolio/cash")
def portfolio_get_cash():
    """读取用户录入的券商可用资金（零DDL文件持久化，供复盘硬卡名额使用）"""
    from server.common.account_cash import read_account_cash

    return {"status": "ok", **read_account_cash()}


@router.post("/portfolio/cash")
def portfolio_set_cash(body: PortfolioCashUpdate):
    """更新或清除用户录入的券商可用资金"""
    from server.common.account_cash import write_account_cash

    try:
        saved = write_account_cash(body.available_cash_yuan, note=body.note)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    _invalidate_portfolio_snapshot_cache()
    return {"status": "ok", **saved}


@router.get("/portfolio/codes")
def portfolio_codes():
    """Return the production watchlist used by the external BigQMT collector."""
    rows = _read_sql(
        "SELECT stock_code FROM st_user_portfolio "
        "WHERE stock_code IS NOT NULL AND stock_code <> '' ORDER BY sort_order, id"
    )
    codes = _safe_portfolio_stock_codes(row.get("stock_code") for row in rows)
    return {"data": [{"stock_code": code} for code in codes], "total": len(codes)}


@router.post("/portfolio/add")
def portfolio_add(body: PortfolioAdd):
    """添加自选股"""
    try:
        code = _require_portfolio_stock_code(body.stock_code)
        _ensure_portfolio_position_columns()
        _ensure_portfolio_trans_log_table()
        existing_rows = _read_sql(
            "SELECT * FROM st_user_portfolio WHERE stock_code = :c LIMIT 1",
            {"c": code},
        )
        existing = existing_rows[0] if existing_rows else None
        # get name from si_all_code
        names = _read_sql("SELECT short_name FROM si_all_code WHERE stock_code = :c LIMIT 1", {"c": code})
        name = names[0].get("short_name", code) if names else code
        if existing is None:
            max_order = _read_sql("SELECT COALESCE(MAX(sort_order), -1) + 1 AS next_order FROM st_user_portfolio")
            next_order = int(max_order[0]["next_order"]) if max_order else 0
        else:
            next_order = int(existing.get("sort_order") or 0)

        preserve_position = portfolio_should_preserve_existing_position(
            existing,
            requested_cost=body.cost_price,
            requested_shares=body.shares,
            watchlist_only=body.watchlist_only,
        )
        if preserve_position:
            _exec_sql(
                """
                UPDATE st_user_portfolio
                SET short_name = CASE WHEN short_name = '' THEN :n ELSE short_name END,
                    notes = CASE WHEN :nt <> '' THEN :nt ELSE notes END,
                    is_holding = CASE WHEN shares > 0 THEN 1 ELSE 0 END,
                    etl_sync_at = NOW()
                WHERE stock_code = :c
                """,
                {"c": code, "n": name, "nt": body.notes},
            )
            current_shares = int(existing.get("shares") or 0) if existing else 0
            _exec_sql(
                "UPDATE sm_stock_snapshot SET sort_order = :so, is_holding = :ih WHERE stock_code = :c",
                {"so": next_order, "ih": 1 if current_shares > 0 else 0, "c": code},
            )
            _invalidate_portfolio_snapshot_cache()
            return {
                "status": "ok",
                "stock_code": code,
                "short_name": name,
                "position_preserved": True,
                "cost_price": float(existing.get("cost_price") or 0) if existing else 0,
                "shares": current_shares,
                "position_date": str(existing.get("position_date") or "")[:10] or None,
            }

        position_date = (
            date.today()
            if body.is_today_buy
            else body.position_date
            if body.position_date is not None
            else date.today()
            if body.shares > 0
            else None
        )
        _exec_sql("""
            INSERT INTO st_user_portfolio
                (stock_code, short_name, cost_price, shares, position_source, position_date, add_date, sort_order, notes, is_holding, etl_sync_at)
            VALUES
                (:c, :n, :p, :s, :src, :pd, CURDATE(), :so, :nt, :ih, NOW())
            ON DUPLICATE KEY UPDATE
                cost_price=:p, shares=:s, position_source=:src, position_date=:pd, notes=:nt, is_holding=:ih, etl_sync_at=NOW()
        """, {
            "c": code,
            "n": name,
            "p": body.cost_price,
            "s": body.shares,
            "src": "today_buy" if body.is_today_buy else "manual",
            "pd": position_date,
            "so": next_order,
            "nt": body.notes,
            "ih": 1 if body.shares > 0 else 0,
        })
        _exec_sql("""
            DELETE FROM st_portfolio_trans_log
            WHERE stock_code = :c
              AND source = 'position_add'
              AND trans_date = COALESCE(:pd, CURDATE())
        """, {"c": code, "pd": position_date})
        if body.is_today_buy and body.shares > 0 and body.cost_price > 0:
            _portfolio_log_trans(
                code,
                "buy",
                float(body.cost_price),
                int(body.shares),
                source="position_add",
                trans_date=position_date,
            )
        elif not body.is_today_buy and body.shares > 0 and body.cost_price > 0:
            trade_rows = _read_sql(
                "SELECT trans_type, price, shares FROM st_portfolio_trans_log "
                "WHERE stock_code = :c AND source != 'initial' ORDER BY created_at, id",
                {"c": code},
            )
            net_trade_shares = 0
            net_trade_cost = 0.0
            for tr in trade_rows:
                ts = int(tr.get("shares") or 0)
                tp = float(tr.get("price") or 0)
                if str(tr.get("trans_type") or "").lower() == "buy":
                    net_trade_shares += ts
                    net_trade_cost += tp * ts
                else:
                    net_trade_shares -= ts
                    net_trade_cost -= tp * ts
            init_shares = int(body.shares) - net_trade_shares
            if init_shares > 0 and net_trade_shares != 0:
                init_cost = (float(body.cost_price) * int(body.shares) - net_trade_cost) / init_shares
            else:
                init_shares = int(body.shares)
                init_cost = float(body.cost_price)
            _exec_sql("""
                DELETE FROM st_portfolio_trans_log
                WHERE stock_code = :c AND source = 'initial'
            """, {"c": code})
            _portfolio_log_trans(
                code,
                "buy",
                round(init_cost, 4),
                init_shares,
                source="initial",
                trans_date=position_date,
            )
        # 同步更新快照表自选股排序 + 持仓标记
        is_hold = 1 if body.shares > 0 else 0
        _exec_sql("UPDATE sm_stock_snapshot SET sort_order = :so, is_holding = :ih WHERE stock_code = :c",
                  {"so": next_order, "ih": is_hold, "c": code})
        _invalidate_portfolio_snapshot_cache()
        return {
            "status": "ok",
            "stock_code": code,
            "short_name": name,
            "position_preserved": False,
            "cost_price": float(body.cost_price or 0),
            "shares": int(body.shares or 0),
            "position_date": position_date.isoformat() if position_date else None,
        }
    except Exception as e:
        return {"status": "error", "error": str(e)}


@router.delete("/portfolio/remove/{stock_code}")
def portfolio_remove(stock_code: str):
    """删除自选股"""
    try:
        code = _require_portfolio_stock_code(stock_code)
        rows = _read_sql(
            "SELECT shares FROM st_user_portfolio WHERE stock_code = :c LIMIT 1",
            {"c": code},
        )
        if rows and int(rows[0].get("shares") or 0) > 0:
            return {
                "status": "error",
                "error": "该股票仍有持仓，请先记录卖出；持仓中不能直接移出自选股。",
            }
        _exec_sql("DELETE FROM st_user_portfolio WHERE stock_code = :c", {"c": code})
        # 同步更新快照表：移除自选股排序和持仓标记
        _exec_sql("UPDATE sm_stock_snapshot SET sort_order = NULL, is_holding = 0 WHERE stock_code = :c", {"c": code})
        _invalidate_portfolio_snapshot_cache()
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "error": str(e)}


_STATEMENT_CODE_COLS = ("证券代码", "股票代码", "标的代码", "代码", "stock_code", "code")
_STATEMENT_NAME_COLS = ("证券名称", "股票名称", "名称", "简称", "short_name", "name")
_STATEMENT_HOLD_QTY_COLS = ("股票余额", "持仓数量", "当前持仓", "股份余额", "当前余额", "持仓股数", "持仓", "可用余额", "shares")
_STATEMENT_COST_COLS = ("成本价", "参考成本价", "买入均价", "摊薄成本价", "保本价", "cost_price")
_STATEMENT_DIR_COLS = ("买卖标志", "委托方向", "交易类别", "业务名称", "操作", "方向", "买卖", "交易类型", "trans_type")
_STATEMENT_TRADE_QTY_COLS = ("成交数量", "发生数量", "数量", "成交股数", "股数")
_STATEMENT_TRADE_PRICE_COLS = ("成交均价", "成交价格", "成交价", "价格", "price")
_STATEMENT_DATE_COLS = ("成交日期", "发生日期", "交收日期", "交割日期", "委托日期", "日期", "trans_date")
_STATEMENT_TIME_COLS = ("成交时间", "发生时间", "委托时间", "时间", "trans_time")
_STATEMENT_AMOUNT_COLS = ("成交金额", "发生金额", "金额", "amount")
_STATEMENT_DEAL_ID_COLS = ("成交编号", "成交序号", "合同编号", "deal_id", "trade_id")
_STATEMENT_FEE_COLS = ("手续费", "佣金", "净佣金", "印花税", "过户费", "其他费", "交易规费", "费用", "fee")
_STATEMENT_NON_TRADE_KEYWORDS = (
    "利息归本", "银行转证券", "证券转银行", "红利入账", "股息入账",
    "红利税", "结息", "转存", "托管", "指定交易", "银证转",
)


def _clean_statement_code(raw: Any) -> str:
    s = str(raw or "").strip().strip("'\"=")
    m = re.search(r"(\d{6})", s)
    return m.group(1) if m else ""


def _clean_statement_float(raw: Any) -> float | None:
    s = str(raw or "").strip().replace(",", "").replace("元", "").strip("'\"=")
    if not s or s in ("-", "--", "nan", "None"):
        return None
    try:
        v = float(s)
        return v if math.isfinite(v) else None
    except ValueError:
        return None


def _clean_statement_date(raw: Any) -> str:
    s = str(raw or "").strip().strip("'\"=")
    m = re.search(r"(\d{4})[-/年]?(\d{1,2})[-/月]?(\d{1,2})", s)
    if not m:
        return date.today().isoformat()
    try:
        return date(int(m.group(1)), int(m.group(2)), int(m.group(3))).isoformat()
    except ValueError:
        return date.today().isoformat()


def _parse_statement_table(raw_bytes: bytes, filename: str) -> list[dict[str, str]]:
    import csv
    import io

    lower = (filename or "").lower()
    if lower.endswith((".xlsx", ".xls")):
        try:
            df = pd.read_excel(io.BytesIO(raw_bytes), dtype=str)
            if not df.empty and len(df.columns) >= 2:
                cols = [str(c).strip() for c in df.columns]
                if any(c in _STATEMENT_CODE_COLS for c in cols):
                    return [
                        {cols[i]: ("" if pd.isna(v) else str(v).strip()) for i, v in enumerate(row)}
                        for row in df.itertuples(index=False, name=None)
                    ]
        except Exception as exc:
            # Brokers often export tab-separated GBK text with .xls extension
            logger.debug("_parse_statement_table excel probe failed: %s", type(exc).__name__)

    text_body = ""
    for enc in ("utf-8-sig", "gb18030", "gbk", "utf-8"):
        try:
            text_body = raw_bytes.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    if not text_body:
        raise ValueError("无法识别文件编码，请另存为 UTF-8 或 GBK 格式的 CSV/TXT/XLSX")

    def _norm_hdr(cell: str) -> str:
        return re.sub(r"[↓↑▲▼\s]+$", "", str(cell or "").strip().strip("'\"="))

    lines = [ln for ln in text_body.splitlines() if ln.strip()]
    header_idx = -1
    delimiter: str | None = "\t"
    for idx, ln in enumerate(lines[:30]):
        if "\t" in ln:
            delim: str | None = "\t"
            cells = [_norm_hdr(c) for c in next(csv.reader([ln], delimiter="\t"))]
        elif "," in ln:
            delim = ","
            cells = [_norm_hdr(c) for c in next(csv.reader([ln], delimiter=","))]
        elif ";" in ln:
            delim = ";"
            cells = [_norm_hdr(c) for c in next(csv.reader([ln], delimiter=";"))]
        else:
            delim = None
            cells = [_norm_hdr(c) for c in re.split(r"\s+", ln.strip())]
        if any(c in _STATEMENT_CODE_COLS for c in cells):
            header_idx = idx
            delimiter = delim
            break
    if header_idx < 0:
        raise ValueError("未找到“证券代码/股票代码”表头列，请确认导出的是交割单或持仓表")

    if delimiter is None:
        headers = [_norm_hdr(c) for c in re.split(r"\s+", lines[header_idx].strip())]
        row_iter = [re.split(r"\s+", ln.strip()) for ln in lines[header_idx + 1:]]
    else:
        reader = csv.reader(lines[header_idx:], delimiter=delimiter)
        headers = [_norm_hdr(c) for c in next(reader)]
        row_iter = list(reader)
    records: list[dict[str, str]] = []
    for row in row_iter:
        if not row or not any(str(c).strip() for c in row):
            continue
        rec = {}
        for i, h in enumerate(headers):
            if h and i < len(row):
                rec[h] = row[i].strip().strip("'\"=")
        records.append(rec)
    return records


def _pick_col(headers: set[str], candidates: tuple[str, ...]) -> str | None:
    for c in candidates:
        if c in headers:
            return c
    return None


def _parse_statement_records(records: list[dict[str, str]]) -> dict[str, Any]:
    if not records:
        raise ValueError("文件内没有有效数据行")
    headers = set().union(*(r.keys() for r in records[:10]))
    code_col = _pick_col(headers, _STATEMENT_CODE_COLS)
    if not code_col:
        raise ValueError("缺少证券代码列")
    name_col = _pick_col(headers, _STATEMENT_NAME_COLS)
    dir_col = _pick_col(headers, _STATEMENT_DIR_COLS)
    trade_price_col = _pick_col(headers, _STATEMENT_TRADE_PRICE_COLS)
    trade_qty_col = _pick_col(headers, _STATEMENT_TRADE_QTY_COLS)
    hold_qty_col = _pick_col(headers, _STATEMENT_HOLD_QTY_COLS)
    cost_col = _pick_col(headers, _STATEMENT_COST_COLS)

    if dir_col and trade_price_col and (trade_qty_col or hold_qty_col):
        qty_col = trade_qty_col or hold_qty_col
        date_col = _pick_col(headers, _STATEMENT_DATE_COLS)
        time_col = _pick_col(headers, _STATEMENT_TIME_COLS)
        amount_col = _pick_col(headers, _STATEMENT_AMOUNT_COLS)
        deal_id_col = _pick_col(headers, _STATEMENT_DEAL_ID_COLS)
        fee_cols = [c for c in _STATEMENT_FEE_COLS if c in headers]
        balance_col = hold_qty_col if (hold_qty_col and hold_qty_col != qty_col) else None
        trades: list[dict[str, Any]] = []
        skipped_non_trade = 0
        for row_idx, r in enumerate(records):
            raw_dir = str(r.get(dir_col) or "").strip()
            if any(k in raw_dir for k in _STATEMENT_NON_TRADE_KEYWORDS):
                skipped_non_trade += 1
                continue
            code = _clean_statement_code(r.get(code_col))
            if not code:
                skipped_non_trade += 1
                continue
            if any(k in raw_dir for k in ("买", "BUY", "buy")):
                trans_type = "buy"
            elif any(k in raw_dir for k in ("卖", "SELL", "sell")):
                trans_type = "sell"
            else:
                skipped_non_trade += 1
                continue
            price = _clean_statement_float(r.get(trade_price_col))
            qty_f = _clean_statement_float(r.get(qty_col))
            if price is None or price <= 0 or qty_f is None or int(round(abs(qty_f))) <= 0:
                continue
            shares = int(round(abs(qty_f)))
            amt = _clean_statement_float(r.get(amount_col)) if amount_col else None
            amount = round(abs(amt), 2) if amt is not None and abs(amt) > 0 else round(price * shares, 2)
            fee_sum = sum(abs(_clean_statement_float(r.get(fc)) or 0.0) for fc in fee_cols)
            t_raw = str(r.get(time_col) or "").strip() if time_col else ""
            tm = re.search(r"(\d{1,2}:\d{2}(?::\d{2})?)", t_raw)
            bal_f = _clean_statement_float(r.get(balance_col)) if balance_col else None
            post_balance = max(0, int(round(bal_f))) if bal_f is not None else None
            deal_id = str(r.get(deal_id_col) or "").strip() if deal_id_col else ""
            if deal_id in {"-", "--", "nan", "None"}:
                deal_id = ""
            trades.append({
                "stock_code": code,
                "short_name": str(r.get(name_col) or "").strip() if name_col else "",
                "trans_type": trans_type,
                "price": round(price, 4),
                "shares": shares,
                "amount": amount,
                "fee": round(fee_sum, 2) if fee_cols else None,
                "trans_date": _clean_statement_date(r.get(date_col)) if date_col else date.today().isoformat(),
                "trans_time": tm.group(1)[:8] if tm else "15:00",
                "trans_time_full": tm.group(1) if tm else "15:00:00",
                "deal_id": deal_id,
                "post_balance": post_balance,
                "row_idx": row_idx,
            })
        return {"mode": "trades", "rows": trades, "skipped_non_trade": skipped_non_trade, "has_balance_col": bool(balance_col)}

    if hold_qty_col:
        holdings: list[dict[str, Any]] = []
        for r in records:
            code = _clean_statement_code(r.get(code_col))
            if not code:
                continue
            qty_f = _clean_statement_float(r.get(hold_qty_col))
            if qty_f is None:
                continue
            shares = max(0, int(round(qty_f)))
            cost = _clean_statement_float(r.get(cost_col)) if cost_col else 0.0
            holdings.append({
                "stock_code": code,
                "short_name": str(r.get(name_col) or "").strip() if name_col else "",
                "shares": shares,
                "cost_price": round(max(0.0, cost or 0.0), 4),
            })
        return {"mode": "holdings", "rows": holdings}

    raise ValueError("未能识别为持仓表或交割单：缺少持仓数量或买卖标志/成交价列")


@router.post("/portfolio/import-statement")
async def portfolio_import_statement(
    request: Request,
    filename: str = Query(default=""),
    preview: bool = Query(default=False),
):
    """导入券商（东财/同花顺/QMT等）导出的持仓表或交割单（支持文件上传或直接粘贴文本，支持 preview 预览）"""
    from starlette.concurrency import run_in_threadpool

    raw = await request.body()
    if not raw:
        return {"status": "error", "error": "上传内容为空"}
    if len(raw) > 5 * 1024 * 1024:
        return {"status": "error", "error": "文件超过 5MB 上限"}

    def _run_sync() -> dict[str, Any]:
        return _portfolio_import_statement_sync(raw, filename or "", preview=preview)

    return await run_in_threadpool(_run_sync)


def _is_statement_trade_duplicate(item: dict[str, Any]) -> bool:
    code = item["stock_code"]
    deal_id = str(item.get("deal_id") or "").strip()
    if deal_id:
        dup = _read_sql(
            "SELECT 1 FROM st_trade_flow WHERE stock_code = :c AND source = 'broker_import' "
            "AND reason LIKE :pat LIMIT 1",
            {"c": code, "pat": f"%[deal:{deal_id}]%"},
        )
        return bool(dup)
    dup = _read_sql(
        """
        SELECT 1 FROM st_trade_flow
        WHERE stock_code = :c AND source = 'broker_import'
          AND trans_date = :td AND trans_type = :tt
          AND shares = :sh AND ABS(price - :pr) < 0.001
        LIMIT 1
        """,
        {
            "c": code, "td": item["trans_date"], "tt": item["trans_type"],
            "sh": item["shares"], "pr": item["price"],
        },
    )
    return bool(dup)


def _portfolio_import_statement_sync(raw: bytes, filename: str, *, preview: bool = False) -> dict[str, Any]:
    try:
        records = _parse_statement_table(raw, filename or "")
        parsed = _parse_statement_records(records)
        rows = parsed["rows"]
        if not rows:
            return {"status": "error", "error": "未解析到有效的 A 股持仓或买卖记录"}

        mode = parsed["mode"]
        if preview:
            if mode == "holdings":
                preview_rows = [
                    {
                        "stock_code": item["stock_code"],
                        "short_name": item["short_name"],
                        "shares": item["shares"],
                        "cost_price": item["cost_price"],
                        "duplicate": False,
                    }
                    for item in rows
                ]
                return {
                    "status": "ok",
                    "preview": True,
                    "mode": "holdings",
                    "rows": preview_rows,
                    "new_count": len(preview_rows),
                    "duplicate_count": 0,
                    "skipped_non_trade": 0,
                    "message": f"识别到 {len(preview_rows)} 只持仓记录（预览模式，尚未写入）",
                }
            rows_sorted = sorted(
                rows,
                key=lambda x: (x["trans_date"], x.get("trans_time_full") or x["trans_time"], int(x.get("row_idx") or 0)),
            )
            seen_batch_deals: set[tuple[str, str]] = set()
            preview_rows = []
            dup_cnt = 0
            for item in rows_sorted:
                did = str(item.get("deal_id") or "").strip()
                is_dup = _is_statement_trade_duplicate(item) or (bool(did) and (item["stock_code"], did) in seen_batch_deals)
                if did:
                    seen_batch_deals.add((item["stock_code"], did))
                if is_dup:
                    dup_cnt += 1
                preview_rows.append({
                    "stock_code": item["stock_code"],
                    "short_name": item["short_name"],
                    "trans_type": item["trans_type"],
                    "price": item["price"],
                    "shares": item["shares"],
                    "amount": item["amount"],
                    "trans_date": item["trans_date"],
                    "trans_time": item["trans_time"],
                    "deal_id": did,
                    "duplicate": is_dup,
                })
            new_cnt = len(preview_rows) - dup_cnt
            return {
                "status": "ok",
                "preview": True,
                "mode": "trades",
                "rows": preview_rows,
                "new_count": new_cnt,
                "duplicate_count": dup_cnt,
                "skipped_non_trade": int(parsed.get("skipped_non_trade") or 0),
                "message": f"识别到 {len(preview_rows)} 笔成交（新增 {new_cnt} 笔 · 已导入重复 {dup_cnt} 笔，预览未写入）",
            }

        _ensure_portfolio_position_columns()
        _ensure_portfolio_trans_log_table()
        if mode == "holdings":
            updated = 0
            for item in rows:
                code = item["stock_code"]
                name = item["short_name"]
                if not name:
                    nr = _read_sql("SELECT short_name FROM si_all_code WHERE stock_code = :c LIMIT 1", {"c": code})
                    name = nr[0].get("short_name", code) if nr else code
                existing = _read_sql("SELECT sort_order FROM st_user_portfolio WHERE stock_code = :c LIMIT 1", {"c": code})
                if existing:
                    sort_order = int(existing[0].get("sort_order") or 0)
                else:
                    mo = _read_sql("SELECT COALESCE(MAX(sort_order), -1) + 1 AS next_order FROM st_user_portfolio")
                    sort_order = int(mo[0]["next_order"]) if mo else 0
                is_hold = 1 if item["shares"] > 0 else 0
                _exec_sql("""
                    INSERT INTO st_user_portfolio
                        (stock_code, short_name, cost_price, shares, position_source, position_date, add_date, sort_order, notes, is_holding, etl_sync_at)
                    VALUES
                        (:c, :n, :cp, :sh, 'broker_import', :pd, CURDATE(), :so, '持仓导入', :ih, NOW())
                    ON DUPLICATE KEY UPDATE
                        short_name = CASE WHEN :n <> '' THEN :n ELSE short_name END,
                        cost_price = :cp,
                        shares = :sh,
                        position_source = 'broker_import',
                        is_holding = :ih,
                        etl_sync_at = NOW()
                """, {
                    "c": code, "n": name, "cp": item["cost_price"], "sh": item["shares"],
                    "pd": date.today() if is_hold else None, "so": sort_order, "ih": is_hold,
                })
                _exec_sql(
                    "UPDATE sm_stock_snapshot SET sort_order = :so, is_holding = :ih WHERE stock_code = :c",
                    {"so": sort_order, "ih": is_hold, "c": code},
                )
                updated += 1
            _invalidate_portfolio_snapshot_cache()
            return {
                "status": "ok",
                "mode": "holdings",
                "imported": updated,
                "skipped": 0,
                "holdings_updated": updated,
                "message": f"已同步 {updated} 只持仓到自选股",
            }

        # mode == "trades"
        from server.api.routers.portfolio_math import portfolio_trade_fee as _fee
        imported = 0
        skipped = 0
        touched_codes: set[str] = set()
        rows_sorted = sorted(
            rows,
            key=lambda x: (x["trans_date"], x.get("trans_time_full") or x["trans_time"], int(x.get("row_idx") or 0)),
        )
        # Track latest valid 股份余额 (post_balance) per stock for base-position reconciliation
        latest_balance_by_code: dict[str, dict[str, Any]] = {}
        for item in rows_sorted:
            if item.get("post_balance") is not None:
                latest_balance_by_code[item["stock_code"]] = {
                    "shares": int(item["post_balance"]),
                    "short_name": item.get("short_name") or "",
                    "price": float(item["price"]),
                    "trans_date": item["trans_date"],
                }

        for item in rows_sorted:
            code = item["stock_code"]
            if _is_statement_trade_duplicate(item):
                skipped += 1
                continue
            name = item["short_name"]
            if not name:
                nr = _read_sql("SELECT short_name FROM si_all_code WHERE stock_code = :c LIMIT 1", {"c": code})
                name = nr[0].get("short_name", code) if nr else code
            fee = item["fee"] if item["fee"] is not None else round(_fee(item["trans_type"], item["price"], item["shares"]), 2)
            ft = "watch_buy" if item["trans_type"] == "buy" else "watch_sell"
            deal_id = str(item.get("deal_id") or "").strip()
            reason_txt = f"交割单导入 [deal:{deal_id}]" if deal_id else "交割单导入"
            _exec_sql("""
                INSERT INTO st_trade_flow
                (stock_code, short_name, flow_type, source, strategy_type, trade_mode, trans_type,
                 price, shares, amount, fee, reason, ai_score, trans_date, trans_time)
                VALUES (:c, :n, :ft, 'broker_import', '', 'manual_bookkeeping', :tt,
                        :pr, :sh, :amt, :fee, :rsn, 0, :td, :tm)
            """, {
                "c": code, "n": name, "ft": ft, "tt": item["trans_type"],
                "pr": item["price"], "sh": item["shares"], "amt": item["amount"],
                "fee": fee, "rsn": reason_txt, "td": item["trans_date"], "tm": item["trans_time"],
            })
            try:
                _portfolio_log_trans(
                    code,
                    item["trans_type"],
                    item["price"],
                    item["shares"],
                    source="broker_import",
                    trans_date=item["trans_date"],
                )
            except Exception as exc:
                _record_fallback("portfolio_import_log_trans", exc)
            cur = _read_sql("SELECT shares, cost_price, sort_order FROM st_user_portfolio WHERE stock_code = :c LIMIT 1", {"c": code})
            old_sh = int(cur[0].get("shares") or 0) if cur else 0
            old_cp = float(cur[0].get("cost_price") or 0.0) if cur else 0.0
            if item["trans_type"] == "buy":
                new_sh = old_sh + item["shares"]
                new_cp = round((old_sh * old_cp + item["shares"] * item["price"]) / new_sh, 4) if new_sh > 0 else 0.0
            else:
                new_sh = max(0, old_sh - item["shares"])
                new_cp = old_cp if new_sh > 0 else 0.0
            if cur:
                sort_order = int(cur[0].get("sort_order") or 0)
            else:
                mo = _read_sql("SELECT COALESCE(MAX(sort_order), -1) + 1 AS next_order FROM st_user_portfolio")
                sort_order = int(mo[0]["next_order"]) if mo else 0
            is_hold = 1 if new_sh > 0 else 0
            _exec_sql("""
                INSERT INTO st_user_portfolio
                    (stock_code, short_name, cost_price, shares, position_source, position_date, add_date, sort_order, notes, is_holding, etl_sync_at)
                VALUES
                    (:c, :n, :cp, :sh, 'broker_import', :pd, CURDATE(), :so, '交割单导入', :ih, NOW())
                ON DUPLICATE KEY UPDATE
                    short_name = CASE WHEN :n <> '' THEN :n ELSE short_name END,
                    cost_price = :cp,
                    shares = :sh,
                    position_source = 'broker_import',
                    is_holding = :ih,
                    etl_sync_at = NOW()
            """, {
                "c": code, "n": name, "cp": new_cp, "sh": new_sh,
                "pd": item["trans_date"] if is_hold else None, "so": sort_order, "ih": is_hold,
            })
            _exec_sql(
                "UPDATE sm_stock_snapshot SET sort_order = :so, is_holding = :ih WHERE stock_code = :c",
                {"so": sort_order, "ih": is_hold, "c": code},
            )
            imported += 1
            touched_codes.add(code)

        # Reconcile shares against broker's latest 股份余额 (preserving older base cost estimate)
        reconciled = 0
        for code, bal_info in latest_balance_by_code.items():
            bal_sh = int(bal_info["shares"])
            cur = _read_sql("SELECT shares, cost_price, short_name, sort_order FROM st_user_portfolio WHERE stock_code = :c LIMIT 1", {"c": code})
            old_sh = int(cur[0].get("shares") or 0) if cur else 0
            old_cp = float(cur[0].get("cost_price") or 0.0) if cur else 0.0
            if cur and old_sh == bal_sh and (bal_sh == 0 or old_cp > 0):
                continue
            name = (cur[0].get("short_name") if cur else "") or bal_info["short_name"]
            if not name:
                nr = _read_sql("SELECT short_name FROM si_all_code WHERE stock_code = :c LIMIT 1", {"c": code})
                name = nr[0].get("short_name", code) if nr else code
            if cur:
                sort_order = int(cur[0].get("sort_order") or 0)
            else:
                mo = _read_sql("SELECT COALESCE(MAX(sort_order), -1) + 1 AS next_order FROM st_user_portfolio")
                sort_order = int(mo[0]["next_order"]) if mo else 0
            # Keep existing/older cost estimate when > 0; fallback to latest trade price if cost was 0
            eff_cp = old_cp if (bal_sh > 0 and old_cp > 0) else (round(bal_info["price"], 4) if bal_sh > 0 else 0.0)
            is_hold = 1 if bal_sh > 0 else 0
            _exec_sql("""
                INSERT INTO st_user_portfolio
                    (stock_code, short_name, cost_price, shares, position_source, position_date, add_date, sort_order, notes, is_holding, etl_sync_at)
                VALUES
                    (:c, :n, :cp, :sh, 'broker_import', :pd, CURDATE(), :so, '交割单股份余额校准', :ih, NOW())
                ON DUPLICATE KEY UPDATE
                    short_name = CASE WHEN :n <> '' THEN :n ELSE short_name END,
                    cost_price = :cp,
                    shares = :sh,
                    position_source = 'broker_import',
                    is_holding = :ih,
                    etl_sync_at = NOW()
            """, {
                "c": code, "n": name, "cp": eff_cp, "sh": bal_sh,
                "pd": bal_info["trans_date"] if is_hold else None, "so": sort_order, "ih": is_hold,
            })
            _exec_sql(
                "UPDATE sm_stock_snapshot SET sort_order = :so, is_holding = :ih WHERE stock_code = :c",
                {"so": sort_order, "ih": is_hold, "c": code},
            )
            touched_codes.add(code)
            reconciled += 1

        _invalidate_portfolio_snapshot_cache()
        return {
            "status": "ok",
            "mode": "trades",
            "imported": imported,
            "skipped": skipped,
            "skipped_non_trade": int(parsed.get("skipped_non_trade") or 0),
            "reconciled_from_balance": reconciled,
            "holdings_updated": len(touched_codes),
            "message": f"已导入 {imported} 笔交割记录（跳过重复 {skipped} 笔 / 非买卖流水 {int(parsed.get('skipped_non_trade') or 0)} 笔），按股份余额校准 {reconciled} 只，更新 {len(touched_codes)} 只持仓",
        }
    except ValueError as ve:
        return {"status": "error", "error": str(ve)}
    except Exception as e:
        return {"status": "error", "error": f"导入失败：{e}"}


class PortfolioReorder(BaseModel):
    codes: list[str] = []


@router.post("/portfolio/reorder")
def portfolio_reorder(body: PortfolioReorder):
    """拖拽排序"""
    try:
        clean_codes = [_require_portfolio_stock_code(code) for code in body.codes]
        for i, c in enumerate(clean_codes):
            _exec_sql("UPDATE st_user_portfolio SET sort_order = :o WHERE stock_code = :c",
                      {"o": i, "c": c})
            _exec_sql("UPDATE sm_stock_snapshot SET sort_order = :o WHERE stock_code = :c",
                      {"o": i, "c": c})
        _invalidate_portfolio_snapshot_cache()
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "error": str(e)}


@router.post("/portfolio/transact/{stock_code}")
def portfolio_transact(stock_code: str, body: PortfolioTransact):
    """加仓/减仓（东财算法：先写流水，再从流水全量重算成本价）"""
    try:
        code = _require_portfolio_stock_code(stock_code)
        _ensure_portfolio_position_columns()
        _ensure_portfolio_trans_log_table()
        pf = _read_sql("SELECT * FROM st_user_portfolio WHERE stock_code = :c", {"c": code})
        if not pf:
            if str(body.trans_type or "").strip().lower() == "buy":
                name_rows = _read_sql(
                    "SELECT short_name FROM sm_stock_current WHERE stock_code = :c LIMIT 1",
                    {"c": code},
                ) or _read_sql(
                    "SELECT short_name FROM si_stock_code WHERE stock_code = :c LIMIT 1",
                    {"c": code},
                )
                sname = str((name_rows[0].get("short_name") if name_rows else "") or code)
                _exec_sql(
                    """
                    INSERT INTO st_user_portfolio (stock_code, short_name, cost_price, shares, is_holding, position_source, position_date, etl_sync_at)
                    VALUES (:c, :n, 0, 0, 0, 'today_buy', CURDATE(), NOW())
                    """,
                    {"c": code, "n": sname},
                )
                pf = _read_sql("SELECT * FROM st_user_portfolio WHERE stock_code = :c", {"c": code})
            if not pf:
                return {"status": "error", "error": "持仓不存在，请先添加自选股"}
        old = pf[0]
        old_shares = int(old.get("shares") or 0)
        price = float(body.price or 0)
        shares = int(body.shares or 0)

        next_position = _portfolio_calc_next_position(body.trans_type, 0, old_shares, price, shares)
        if next_position.get("status") != "ok":
            return next_position

        trans_type = next_position["trans_type"]
        trade_shares = int(next_position["trade_shares"])

        _portfolio_log_trans(code, trans_type, price, trade_shares)

        # 同步写入操作流水表(st_trade_flow)
        try:
            _watchlist_write_flow(code, old.get("short_name", ""), trans_type, price, trade_shares)
        except Exception as exc:
            _record_fallback('portfolio_transact:5522', exc)

        recalc = portfolio_recalc_cost_from_history(code, _read_sql)
        if recalc.get("status") != "ok":
            return recalc

        new_shares = int(recalc["new_shares"])
        new_cost = float(recalc["new_cost"])

        if trans_type == "buy":
            position_source = "today_buy" if old_shares <= 0 else (old.get("position_source") or "manual")
            position_date_sql = "CURDATE()" if old_shares <= 0 else "position_date"
        else:
            position_source = old.get("position_source") or "manual"
            position_date_sql = "position_date"

        _exec_sql("""
            UPDATE st_user_portfolio
            SET cost_price=:p,
                shares=:s,
                is_holding=:ih,
                position_source=:src,
                position_date=""" + position_date_sql + """,
                etl_sync_at=NOW()
            WHERE stock_code=:c
        """, {"c": code, "p": new_cost, "s": new_shares, "ih": 1 if new_shares > 0 else 0, "src": position_source})
        _exec_sql(
            "UPDATE sm_stock_snapshot SET is_holding = :ih WHERE stock_code = :c",
            {"ih": 1 if new_shares > 0 else 0, "c": code},
        )
        _invalidate_portfolio_snapshot_cache()
        return {"status": "ok", "cost_price": new_cost, "shares": new_shares}
    except Exception as e:
        return {"status": "error", "error": str(e)}


def _portfolio_is_trading_day(d: date) -> bool:
    try:
        rows = _read_sql(
            "SELECT trade_status FROM si_trade_calendar WHERE trade_date = :d LIMIT 1",
            {"d": d.isoformat()},
        )
        if rows:
            return int(rows[0].get("trade_status") or 0) == 1
    except Exception as exc:
        _record_fallback('_portfolio_is_trading_day:5562', exc)
    return d.weekday() < 5


def _portfolio_last_trade_date(on_or_before: date | None = None) -> str:
    on_or_before = on_or_before or date.today()
    d_str = on_or_before.isoformat()
    try:
        rows = _read_sql(
            "SELECT MAX(trade_date) AS d FROM si_trade_calendar "
            "WHERE trade_status = 1 AND trade_date <= :d",
            {"d": d_str},
        )
        if rows and rows[0].get("d"):
            return str(rows[0]["d"])[:10]
    except Exception as exc:
        _record_fallback('_portfolio_last_trade_date:5578', exc)
    try:
        rows = _read_sql(
            "SELECT trade_date AS d FROM sm_stock_kline "
            "WHERE k_type = 1 AND trade_date <= :d "
            "ORDER BY trade_date DESC LIMIT 1",
            {"d": d_str},
        )
        if rows and rows[0].get("d"):
            return str(rows[0]["d"])[:10]
    except Exception as exc:
        _record_fallback('_portfolio_last_trade_date:5588', exc)
    return d_str


def _now_shanghai_naive():
    from datetime import datetime as _dt, timedelta as _td, timezone as _tz
    return _dt.now(_tz(_td(hours=8))).replace(tzinfo=None)


def _portfolio_market_mode(now=None) -> str:
    """intraday=盘中用现价；post_close=盘后用收盘价"""
    from datetime import time as _time

    now = now or _now_shanghai_naive()
    d = now.date()
    t = now.time()
    if not _portfolio_is_trading_day(d):
        return "post_close"
    if _time(9, 30) <= t < _time(15, 0):
        return "intraday"
    return "post_close"


def _portfolio_close_trade_date(now=None) -> str:
    """盘后分析应对齐的交易日（收盘 bar 的 trade_date）。"""
    from datetime import time as _time, timedelta as _td

    now = now or _now_shanghai_naive()
    d = now.date()
    t = now.time()
    if _portfolio_is_trading_day(d) and t >= _time(15, 0):
        return d.isoformat()
    return _portfolio_last_trade_date(d - _td(days=1))


def _portfolio_kline_bar(code: str, trade_date: str, klines: list | None = None) -> dict | None:
    td = str(trade_date)[:10]
    if klines:
        for k in klines:
            if str(k.get("trade_date", ""))[:10] == td:
                return k
    rows = _read_sql("""
        SELECT trade_date, open, close, high, low, volume, change_pct, turnover_ratio
        FROM sm_stock_kline WHERE stock_code = :c AND k_type = 1 AND trade_date = :d LIMIT 1
    """, {"c": code, "d": td})
    if rows:
        return rows[0]
    try:
        from adata.stock.market.stock_market.stock_market import StockMarket

        df = StockMarket().get_market(
            stock_code=code, start_date=td, end_date=td, k_type=1,
        )
        if df is not None and not df.empty:
            row = df.iloc[-1].to_dict()
            if "trade_date" in row:
                row["trade_date"] = str(row["trade_date"])[:10]
            return row
    except Exception as exc:
        _record_fallback('_portfolio_kline_bar:5642', exc)
    return None


def _portfolio_resolve_quote(code: str, klines: list | None) -> dict:
    """按交易时段选择：盘中现价 / 盘后（或休市）最近有效交易日收盘价。"""
    now = _now_shanghai_naive()
    mode = _portfolio_market_mode(now)
    klines = klines or []

    if mode == "intraday":
        live = None
        try:
            live = _portfolio_fetch_live_quotes([code]).get(code)
        except Exception:
            live = None
        if not live:
            cur_rows = _read_sql("""
                SELECT price, change_pct, snapshot_at
                FROM sm_stock_current WHERE stock_code = :c LIMIT 1
            """, {"c": code})
            if cur_rows and cur_rows[0].get("price") is not None:
                snap = str(cur_rows[0].get("snapshot_at") or "")
                if snap[:10] == now.date().isoformat():
                    live = {**cur_rows[0], "source": "cached"}
        if live and live.get("price") is not None:
            return {
                "mode": "intraday",
                "mode_label": "盘中实时",
                "price": float(live["price"]),
                "change_pct": float(live.get("change_pct") or 0),
                "trade_date": now.date().isoformat(),
                "snapshot_at": live.get("snapshot_at") or now.strftime("%Y-%m-%d %H:%M:%S"),
            }

    target = _portfolio_close_trade_date(now)
    bar = _portfolio_kline_bar(code, target, klines)
    if bar and bar.get("close") is not None:
        return {
            "mode": "post_close",
            "mode_label": "盘后收盘",
            "price": float(bar["close"]),
            "change_pct": float(bar.get("change_pct") or 0),
            "trade_date": str(bar.get("trade_date") or target)[:10],
            "turnover_ratio": bar.get("turnover_ratio"),
        }

    try:
        live = _portfolio_fetch_live_quotes([code]).get(code)
        if live and live.get("price") is not None:
            return {
                "mode": "post_close",
                "mode_label": "盘后收盘(行情补拉)",
                "price": float(live["price"]),
                "change_pct": float(live.get("change_pct") or 0),
                "trade_date": target,
                "snapshot_at": live.get("snapshot_at"),
            }
    except Exception as exc:
        _record_fallback('_portfolio_resolve_quote:5703', exc)

    if klines and klines[0].get("close") is not None:
        return {
            "mode": "post_close",
            "mode_label": "盘后收盘(库内最近)",
            "price": float(klines[0]["close"]),
            "change_pct": float(klines[0].get("change_pct") or 0),
            "trade_date": str(klines[0].get("trade_date", ""))[:10],
            "turnover_ratio": klines[0].get("turnover_ratio"),
        }
    return {"mode": mode, "mode_label": "数据不可用", "price": None, "change_pct": None, "trade_date": target}


def _portfolio_fetch_live_quotes(
    codes: list[str],
    *,
    force: bool = False,
) -> dict[str, dict]:
    """Read the best persisted quote without entering a provider in API workers.

    The watchlist owns a small, independently scheduled Sina/Tencent quorum and
    must not depend on the desktop QMT runtime.  Prefer that audited snapshot,
    then the full-market public quorum, and only then accept a non-QMT current
    table row.  The API remains read-only and fails closed instead of silently
    reintroducing QMT when the public quorum is unavailable.
    """

    clean = _safe_portfolio_stock_codes(codes)
    if not clean:
        return {}
    _cache_key = f"portfolio_live_quotes_{','.join(clean)}"
    if force:
        _cache_drop(_cache_key)
    cached = None if force else _cache_get(_cache_key, ttl_seconds=_trading_live_ttl_seconds(60, intraday_seconds=1))
    if cached is not None:
        return cached
    out = _live_quotes_from_portfolio_public_table(
        clean,
        max_age_seconds=PORTFOLIO_LIVE_FRESH_SECONDS,
    )
    still_missing = [code for code in clean if code not in out]
    if still_missing:
        out.update(
            _live_quotes_from_public_quote_table(
                still_missing,
                max_age_seconds=PORTFOLIO_LIVE_FRESH_SECONDS,
            )
        )
    still_missing = [code for code in clean if code not in out]
    if still_missing:
        current = _live_quotes_from_current_table(
            still_missing,
            max_age_seconds=PORTFOLIO_LIVE_FRESH_SECONDS,
        )
        out.update(
            {
                code: current[code]
                for code in still_missing
                if code in current and not bool(current[code].get("is_qmt"))
            }
        )
    still_missing = [code for code in clean if code not in out]
    if still_missing:
        stale = _live_quotes_from_current_table(
            still_missing,
            max_age_seconds=PORTFOLIO_LIVE_FRESH_SECONDS,
            allow_stale=True,
            max_stale_age_seconds=PORTFOLIO_LIVE_STALE_SECONDS,
        )
        out.update(
            {
                code: stale[code]
                for code in still_missing
                if code in stale and not bool(stale[code].get("is_qmt"))
            }
        )
    _cache_set(_cache_key, out)
    return out


def _portfolio_fetch_closed_quotes(
    codes: list[str],
    trade_date: str,
) -> dict[str, dict]:
    """Read today's verified close without depending on QMT."""

    clean = _safe_portfolio_stock_codes(codes)
    if not clean:
        return {}
    if str(trade_date or "")[:10] != date.today().isoformat():
        return {}
    out = _live_quotes_from_portfolio_public_table(
        clean,
        max_age_seconds=PORTFOLIO_LIVE_FRESH_SECONDS,
    )
    still_missing = [code for code in clean if code not in out]
    if still_missing:
        out.update(
            _live_quotes_from_public_quote_table(
                still_missing,
                max_age_seconds=PORTFOLIO_LIVE_FRESH_SECONDS,
            )
        )
    return out


@router.get("/portfolio/live")
def portfolio_live(force: bool = False, refresh_id: str = ""):
    """自选股实时行情：拉取最新价 + 返回自选股数据（含当日盈亏/持仓盈亏），一次搞定"""
    if force:
        if refresh_id:
            return _get_portfolio_snapshot(
                live_mode=True,
                force_live=True,
                force_request_id=refresh_id,
            )
        return _get_portfolio_snapshot(live_mode=True, force_live=True)
    return _get_portfolio_snapshot(live_mode=True)


@router.get("/portfolio/holding-strategy")
def portfolio_holding_strategy(
    trade_date: str = Query(default=""),
):
    """Return continuous strategy actions for holdings in ``st_user_portfolio``.

    This is advisory-only.  It evaluates every watchlist row with ``shares > 0``
    even when that security is absent from today's candidate pool.
    """
    requested = trade_date.strip() if isinstance(trade_date, str) else ""
    if requested:
        try:
            target_day = date.fromisoformat(requested)
        except ValueError:
            return {"status": "error", "error": "trade_date must be YYYY-MM-DD"}
    else:
        target_day = date.today()
    if target_day > date.today():
        return {"status": "error", "error": "trade_date cannot be in the future"}

    historical = target_day < date.today()
    cutoff = (
        f"{target_day.isoformat()}T23:59:59+08:00"
        if historical
        else datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
    )
    snapshot = _get_portfolio_snapshot(live_mode=not historical)
    snapshot_rows = list((snapshot or {}).get("data") or [])
    strategy_engine = get_engine()
    holding_price_engine = get_kline_engine()
    holding_quote_engine = get_current_engine()
    decision_run = {}
    latest_canonical_projection = False
    try:
        from server.trading_v3.repository import TradingV3Repository

        decision_run = (
            TradingV3Repository(strategy_engine).latest_run_metadata_for_readiness(target_day)
            or {}
        )
    except Exception as error:
        logger.warning(
            "holding strategy decision context unavailable for %s: %s",
            target_day,
            error,
        )
    if not decision_run:
        governance = canonical_governance_decision(
            target_day,
            latest_as_of=True,
        )
        if governance is not None:
            decision_run = governance["run"]
            latest_canonical_projection = bool(
                (governance.get("snapshot") or {}).get("_bridge_is_latest")
            )
    if historical:
        raw_decision_at = str(decision_run.get("decision_at") or "").strip()
        try:
            parsed_decision_at = datetime.fromisoformat(
                raw_decision_at.replace("Z", "+00:00")
            )
            if parsed_decision_at.tzinfo is None:
                parsed_decision_at = parsed_decision_at.replace(
                    tzinfo=timezone(timedelta(hours=8))
                )
            if parsed_decision_at.date() >= target_day:
                cutoff = parsed_decision_at.isoformat(timespec="seconds")
        except (TypeError, ValueError):
            pass
        if not raw_decision_at and latest_canonical_projection:
            # The persisted governance result deliberately omits wall-clock
            # metadata from its immutable result hash.  For the latest batch,
            # this is an operational holding view, so evaluate already stored
            # market evidence as of the actual page read instead of excluding
            # valid T+1-arriving QMT close rows at trade-date midnight.
            cutoff = datetime.now(
                timezone(timedelta(hours=8))
            ).isoformat(timespec="seconds")
    market_context = build_daily_market_holding_context(
        decision_run,
        target_day.isoformat(),
    )
    eligible_rows = []
    for row in snapshot_rows:
        shares = int(row.get("shares") or 0)
        if shares <= 0:
            continue
        position_date = str(row.get("position_date") or "")[:10]
        if position_date and position_date > target_day.isoformat():
            continue
        code = str(row.get("stock_code") or "").strip().zfill(6)
        eligible_rows.append((code, {**row, "is_holding": True}))

    eligible_codes = [code for code, _ in eligible_rows]
    event_batch = None
    event_batch_error = None
    if eligible_codes and hasattr(strategy_engine, "connect"):
        event_batch, event_batch_error = load_watchlist_holding_event_batch(
            strategy_engine,
            stock_codes=eligible_codes,
            trade_date=target_day.isoformat(),
            knowledge_cutoff=cutoff,
        )
    prefetched_quotes = {}
    quote_reader = holding_quote_engine or holding_price_engine
    if eligible_codes and hasattr(quote_reader, "connect"):
        prefetched_quotes = prefetch_same_session_quotes(
            quote_reader,
            stock_codes=eligible_codes,
            trade_date=target_day.isoformat(),
            knowledge_cutoff=cutoff,
        )

    holdings = []
    for code, row in eligible_rows:
        row_quote_date = str(
            row.get("quote_trade_date")
            or row.get("snapshot_at")
            or ""
        )[:10]
        cutoff_current_price = (
            row.get("cur_price")
            if not historical and row_quote_date == target_day.isoformat()
            else None
        )
        extra_kwargs = {}
        if event_batch is not None:
            extra_kwargs["event_batch"] = event_batch
        if event_batch_error is not None:
            extra_kwargs["event_batch_error"] = event_batch_error
        if code in prefetched_quotes:
            extra_kwargs["prefetched_quote_pair"] = prefetched_quotes[code]
        try:
            decision = evaluate_watchlist_holding_exit_at_cutoff(
                strategy_engine,
                code,
                target_day.isoformat(),
                cutoff,
                current_price=cutoff_current_price,
                cost_price=row.get("cost_price"),
                market_context=market_context,
                price_engine=holding_price_engine,
                quote_engine=holding_quote_engine,
                **extra_kwargs,
            )
        except Exception as error:
            logger.warning(
                "watchlist holding strategy failed for %s at %s: %s",
                code,
                cutoff,
                error,
            )
            decision = {
                "stock_code": code,
                "trade_date": target_day.isoformat(),
                "knowledge_cutoff": cutoff,
                "exit_intent": "WAIT_DATA",
                "reason": f"holding strategy unavailable: {error}",
                "evidence": {
                    "price": {
                        "latest_price": row.get("cur_price"),
                        "price_source": row.get("quote_source") or "portfolio_snapshot",
                    },
                    "thresholds": {},
                    "market_context": market_context,
                },
                "evaluated_at": cutoff,
                "valid_until": None,
                "context_hash": None,
            }
        holdings.append(build_watchlist_holding_strategy(row, decision))

    holdings.sort(
        key=lambda item: (
            int(item.get("action_priority") or 0),
            str(item.get("stock_code") or ""),
        )
    )
    summary = summarize_watchlist_holding_strategies(holdings)
    incomplete_positions = sum(
        1
        for row in holdings
        if int(row.get("shares") or 0) > 0 and not row.get("cost_price")
    )
    return {
        "status": "ok",
        "trade_date": target_day.isoformat(),
        "knowledge_cutoff": cutoff,
        "historical_read_only": historical,
        "cutoff_mode": "END_OF_DAY_NEXT_SESSION_PLAN"
        if historical
        else "LIVE_AS_OF_NOW",
        "position_scope": "WATCHLIST_CURRENT_HOLDINGS",
        "execution_authority": "ADVISORY_ONLY",
        "decision_run_uid": decision_run.get("run_uid"),
        "decision_at": decision_run.get("decision_at"),
        "decision_data_date": decision_run.get("trade_date"),
        "decision_session_date": decision_run.get("requested_as_of")
        or target_day.isoformat(),
        "market_context": market_context,
        "summary": {**summary, "incomplete_position_count": incomplete_positions},
        "data": holdings,
    }


@router.post("/portfolio/refresh-prices")
def portfolio_refresh_prices():
    """Force the audited public-provider refresh used by the watchlist.

    The explicit user action must also work after the close.  That is when a
    missing daily-bar publication is most visible, and the audited public
    providers can still supply the final same-day quote.
    """
    try:
        contract = _REALTIME_REFRESH_TASK_CONTRACTS["portfolio"]
        result = _launch_registered_scheduler_task(
            task_type=str(contract["task_type"]),
            expected_script_path=str(contract["script_path"]),
            script_args_override=str(contract["script_args"]),
        )
        return {
            **result,
            "accepted": bool(result.get("accepted")),
            "state": str(result.get("status") or "error"),
            "message": (
                f"新浪、腾讯双源行情任务已提交（{result.get('job_id')}）"
                if result.get("accepted")
                else str(result.get("error") or result.get("status") or "error")
            ),
        }
    except Exception as e:
        logger.error("刷新行情任务提交异常: %s", e, exc_info=True)
        return {
            "accepted": False,
            "status": "error",
            "state": "error",
            "job_id": "",
            "error": str(e)[:200],
        }


@router.get("/portfolio/refresh-prices/status")
def portfolio_refresh_prices_status(job_id: str = Query(default="")):
    """Read the latest exact scheduler audit receipt for quote refresh."""
    try:
        exact_job_id = str(job_id or "").strip().lower()
        if exact_job_id and not re.fullmatch(r"[0-9a-f]{32}", exact_job_id):
            return {
                "status": "invalid_job_id",
                "state": {"state": "unavailable", "job_id": exact_job_id},
            }
        tasks = _read_sql(
            "SELECT id FROM st_scheduled_tasks "
            "WHERE task_type='portfolio_quote_refresh' ORDER BY id LIMIT 2"
        )
        if len(tasks) != 1:
            return {
                "status": "task_registration_missing"
                if not tasks
                else "task_registration_ambiguous",
                "state": {"state": "unavailable", "job_id": ""},
            }
        history_filter = " AND run_uid=:run_uid" if exact_job_id else ""
        history_params = {"task_id": int(tasks[0]["id"])}
        if exact_job_id:
            history_params["run_uid"] = exact_job_id
        rows = _read_sql(f"""
            SELECT run_uid, status, run_at, finished_at, output
            FROM st_scheduled_task_history
            WHERE task_id=:task_id
              {history_filter}
            ORDER BY run_at DESC, id DESC
            LIMIT 1
        """, history_params)
        if not rows:
            return {
                "status": "ok",
                "state": {
                    "state": "queued" if exact_job_id else "idle",
                    "job_id": exact_job_id,
                },
            }
        row = rows[0]
        return {
            "status": "ok",
            "state": {
                "state": str(row.get("status") or "unknown"),
                "job_id": str(row.get("run_uid") or ""),
                "started_at": str(row.get("run_at") or "")[:19],
                "finished_at": str(row.get("finished_at") or "")[:19],
                "error": (
                    str(row.get("output") or "")[-500:]
                    if str(row.get("status") or "")
                    in {"failed", "timeout", "stopped"}
                    else ""
                ),
            },
        }
    except Exception as exc:
        return {
            "status": "error",
            "state": {"state": "unavailable", "job_id": ""},
            "error": str(exc)[:200],
        }


@router.get("/portfolio/analyze/{stock_code}")
def portfolio_analyze(stock_code: str):
    """AI 分析个股 — DeepSeek 生成详细文字分析"""
    try:
        code = stock_code.strip().zfill(6)
        mode = _portfolio_market_mode()
        payload = _load_stock_detail_payload(code, mode=mode, light=True)
        basic = payload.get("basic") or {}
        market = payload.get("market") or {}
        capital = payload.get("capital") or {}
        finance = payload.get("finance") or {}
        valuation = payload.get("valuation") or {}
        technical = payload.get("technical") or {}
        industry = payload.get("industry") or ""
        concepts = payload.get("concepts") or []
        holding = payload.get("holding")
        trade_date = str(payload.get("trade_date") or "")
        requested_trade_date = str(payload.get("requested_trade_date") or trade_date or "")
        quote_trade_date = str(payload.get("quote_trade_date") or trade_date or "")
        flow_trade_date = str(payload.get("flow_trade_date") or quote_trade_date or "")
        price_val = float(market.get("price") or 0)
        quote = market
        analysis_snapshot = _load_latest_analysis_snapshot(code, trade_date=trade_date or None)
        recommendation_snapshot = _load_latest_recommendation_snapshot(code, trade_date=trade_date or None)

        ai_result = _generate_ai_analysis(
            code,
            basic.get("short_name"),
            market,
            capital,
            finance,
            valuation,
            technical,
            industry,
            concepts,
            holding,
            hot_rank=payload.get("hot_rank"),
            trade_date=trade_date,
            analysis_snapshot=analysis_snapshot,
            prefer_snapshot=True,
            mode=mode,
        )

        # 构建返回
        analysis_text = ai_result.get("conclusion", "") if isinstance(ai_result, dict) else str(ai_result)
        if not analysis_text:
            analysis_text = _build_portfolio_section_analysis(
                market=market,
                capital=capital,
                technical=technical,
                concepts=concepts,
                holding=holding,
                hot_rank=payload.get("hot_rank"),
                ai_result=ai_result if isinstance(ai_result, dict) else {},
                analysis_snapshot=analysis_snapshot,
                recommendation_snapshot=recommendation_snapshot,
            )
        data_mode_label = "盘中实时" if mode == "intraday" else "盘后收盘"

        response = {
            "stock_code": code,
            "short_name": basic.get("short_name"),
            "analysis": analysis_text,
            "analysis_time": datetime.now().strftime("%m月%d日 %H:%M"),
            "cur_price": price_val,
            "change_pct": quote.get("change_pct"),
            "data_mode": mode,
            "data_mode_label": data_mode_label,
            "quote_trade_date": quote_trade_date,
            "requested_trade_date": requested_trade_date,
            "flow_trade_date": flow_trade_date,
            "quote_source": payload.get("quote_source") or "",
            "detail_source": payload.get("detail_source") or "",
            "analysis_snapshot": analysis_snapshot,
            "recommendation_snapshot": recommendation_snapshot,
            "ai_source": ai_result.get("source") if isinstance(ai_result, dict) else None,
            "ai_analysis_date": ai_result.get("analysis_date") if isinstance(ai_result, dict) else None,
            "ai_scores": ai_result.get("scores") if isinstance(ai_result, dict) else None,
            "ai_score": ai_result.get("score") if isinstance(ai_result, dict) else None,
            "ai_action": ai_result.get("action") if isinstance(ai_result, dict) else None,
            "ai_action_reason": ai_result.get("action_reason") if isinstance(ai_result, dict) else None,
            "ai_recommend_status": ai_result.get("recommend_status") if isinstance(ai_result, dict) else None,
            "ai_event_risk_level": ai_result.get("event_risk_level") if isinstance(ai_result, dict) else None,
            "quote_is_stale": bool(requested_trade_date and quote_trade_date and quote_trade_date < requested_trade_date),
            "flow_is_stale": bool(requested_trade_date and flow_trade_date and flow_trade_date < requested_trade_date),
            "analysis_is_stale": bool(
                requested_trade_date
                and isinstance(ai_result, dict)
                and str(ai_result.get("analysis_date") or "") < requested_trade_date
            ),
        }

        # 持仓信息
        if holding:
            cost = float(holding.get("cost_price") or 0)
            shares = int(holding.get("shares") or 0)
            if price_val > 0 and cost > 0:
                profit_pct = round((price_val - cost) / cost * 100, 2)
                profit_amount = round((price_val - cost) * shares, 2)
                response["holding"] = {
                    "shares": shares,
                    "cost_price": cost,
                    "cur_price": price_val,
                    "profit_pct": profit_pct,
                    "profit_amount": profit_amount,
                }

        # 存历史记录
        try:
            _exec_sql("""
                INSERT INTO st_portfolio_analysis_log
                (stock_code, stock_name, analysis_text, cost_price, cur_price, change_pct, position_info, created_at)
                VALUES (:c, :n, :a, :cp, :pr, :chg, :pi, NOW())
            """, {"c": code, "n": basic.get("short_name"),
                   "a": analysis_text[:500] if analysis_text else "",
                   "cp": holding.get("cost_price") if holding else None,
                   "pr": price_val,
                   "chg": quote.get("change_pct"),
                   "pi": f"持仓{holding.get('shares')}股" if holding else "无持仓"})
        except Exception as exc:
            _record_fallback('portfolio_analyze:5930', exc)

        return response
    except Exception as e:
        return {"stock_code": stock_code, "error": f"分析异常: {e}"}


@router.get("/portfolio/analysis-history/{stock_code}")
def portfolio_analysis_history(stock_code: str):
    """查看某只股票的历史AI分析记录"""
    try:
        code = stock_code.strip().zfill(6)
        rows = _read_sql("""
            SELECT id, stock_code, stock_name, analysis_text, cost_price, cur_price,
                   change_pct, position_info,
                   DATE_FORMAT(created_at, '%m月%d日 %H:%i') AS analysis_time
            FROM st_portfolio_analysis_log
            WHERE stock_code = :c ORDER BY created_at DESC LIMIT 20
        """, {"c": code})
        return {"stock_code": code, "history": rows}
    except Exception as e:
        return {"stock_code": stock_code, "history": [], "error": str(e)}


# ═══════════════════════════════════════════
# 板块热度矩阵 API
# ═══════════════════════════════════════════

SECTOR_GROUPS = {
    "科技与自主可控": ["电子", "计算机", "传媒", "通信", "国防军工"],
    "复苏线": ["电力设备", "房地产", "建筑装饰", "银行", "非银金融", "医药生物",
              "家用电器", "食品饮料", "汽车", "美容护理", "商贸零售",
              "社会服务", "交通运输", "纺织服饰", "轻工制造", "机械设备"],
    "公共事业": ["公共事业", "环保"],
    "周期品": ["建筑材料", "基础化工", "煤炭", "石油石化", "有色金属", "钢铁", "农林牧渔"],
    "其他": ["综合"],
}

INDUSTRY_TO_GROUP = {}
for _g, _sl in SECTOR_GROUPS.items():
    for _s in _sl:
        INDUSTRY_TO_GROUP[_s] = _g

INDUSTRY_NAME_MAP = {
    "电力": "电力设备", "电力设备": "电力设备",
    "电网设备": "电力设备", "光伏设备": "电力设备",
    "半导体": "电子", "半导体设备": "电子", "消费电子": "电子", "芯片概念": "电子",
    "计算机应用": "计算机", "计算机设备": "计算机", "IT服务": "计算机",
    "文化传媒": "传媒", "广告营销": "传媒", "游戏": "传媒",
    "通信设备": "通信", "通信服务": "通信",
    "国防军工": "国防军工", "地面兵装": "国防军工", "航空装备": "国防军工", "航天装备": "国防军工",
    "建筑装饰": "建筑装饰", "房屋建设": "建筑装饰", "装修装饰": "建筑装饰",
    "银行": "银行",
    "证券": "非银金融", "保险": "非银金融", "多元金融": "非银金融",
    "医药生物": "医药生物", "化学制药": "医药生物", "生物制品": "医药生物",
    "家用电器": "家用电器",
    "食品饮料": "食品饮料", "白酒": "食品饮料", "食品加工": "食品饮料", "饮料乳品": "食品饮料",
    "汽车": "汽车", "汽车零部件": "汽车", "汽车服务": "汽车",
    "美容护理": "美容护理",
    "商贸零售": "商贸零售",
    "社会服务": "社会服务",
    "交通运输": "交通运输", "物流": "交通运输",
    "纺织服饰": "纺织服饰", "服装家纺": "纺织服饰",
    "轻工制造": "轻工制造", "造纸": "轻工制造", "包装印刷": "轻工制造",
    "机械设备": "机械设备", "通用设备": "机械设备", "专用设备": "机械设备", "自动化设备": "机械设备",
    "公共事业": "公共事业",
    "环保": "环保", "环境治理": "环保",
    "建筑材料": "建筑材料", "水泥": "建筑材料", "玻璃玻纤": "建筑材料",
    "基础化工": "基础化工", "化学制品": "基础化工",
    "煤炭": "煤炭", "煤化工": "煤炭",
    "石油石化": "石油石化", "油服工程": "石油石化", "石油开采": "石油石化",
    "有色金属": "有色金属", "能源金属": "有色金属", "工业金属": "有色金属",
    "钢铁": "钢铁", "冶钢原料": "钢铁",
    "农林牧渔": "农林牧渔", "养殖业": "农林牧渔", "种植业": "农林牧渔",
    "综合": "综合",
}

# 东财一级→二级行业映射
EAST_INDUSTRY_MAP = {
    "汽车": ["汽车服务", "汽车零部件", "乘用车", "摩托车及其他", "商用车"],
    "机械设备": ["自动化设备", "通用设备", "工程机械", "专用设备", "轨交设备"],
    "传媒": ["广告营销", "影视院线", "数字媒体", "游戏", "出版", "电视广播"],
    "家用电器": ["其他家电", "小家电", "家电零部件", "白色家电", "厨卫电器", "黑色家电", "照明设备"],
    "煤炭": ["煤炭开采", "焦炭"],
    "基础化工": ["化学原料", "化学制品", "橡胶", "塑料", "化学纤维", "农化制品", "非金属材料"],
    "轻工制造": ["文娱用品", "家居用品", "包装印刷", "造纸"],
    "电子": ["电子化学品", "半导体", "消费电子", "其他电子", "光学光电子", "元件"],
    "社会服务": ["体育", "旅游及景区", "专业服务", "教育", "酒店餐饮"],
    "石油石化": ["油服工程", "油气开采", "炼化及贸易"],
    "纺织服饰": ["服装家纺", "纺织制造", "饰品"],
    "计算机": ["软件开发", "IT服务", "计算机设备"],
    "建筑装饰": ["工程咨询服务", "装修装饰", "专业工程", "房屋建设", "基础建设"],
    "医药生物": ["医疗服务", "化学制药", "中药", "医疗器械", "生物制品", "医药商业"],
    "银行": ["银行"],
    "电力设备": ["电机", "电池", "其他电源设备", "风电设备", "电网设备", "光伏设备"],
    "环保": ["环保设备", "环境治理"],
    "美容护理": ["化妆品", "医疗美容", "个护用品"],
    "房地产": ["房地产开发", "房地产服务"],
    "公用事业": ["燃气", "电力"],
    "交通运输": ["航运港口", "航空机场", "物流", "铁路公路"],
    "综合": ["综合"],
    "通信": ["通信服务", "通信设备"],
    "农林牧渔": ["饲料", "动物保健", "渔业", "林业", "农产品加工", "农业综合", "养殖业", "种植业"],
    "食品饮料": ["休闲食品", "非白酒", "饮料乳品", "调味发酵品", "食品加工", "白酒"],
    "国防军工": ["航海装备", "地面兵装", "航空装备", "军工电子", "航天装备"],
    "商贸零售": ["专业连锁", "互联网电商", "贸易", "一般零售", "旅游零售"],
    "钢铁": ["特钢", "冶钢原料", "普钢"],
    "建筑材料": ["装修建材", "水泥", "玻璃玻纤"],
    "非银金融": ["证券", "保险", "多元金融"],
    "有色金属": ["金属新材料", "能源金属", "小金属", "工业金属", "贵金属"],
}


@router.get("/hot-data/sector-heat-matrix")
def sector_heat_matrix(
    end_date: str = Query(default_factory=lambda: date.today().isoformat()),
    days: int = Query(default=26, ge=1, le=90),
    raw: bool = Query(default=False, description="true=同花顺原始行业名，不分组"),
):
    """板块热度矩阵 - 分两组：行业板块 + 概念板块"""
    from datetime import timedelta
    from collections import defaultdict

    try:
        requested_end_date = end_date
        try:
            fallback_rows = _read_sql(
                """
                SELECT MAX(snapshot_date) AS d
                FROM st_hot_concept_ths_daily
                WHERE snapshot_date <= :d AND plate_type IN (1,2,3,4)
                """,
                {"d": end_date},
            )
            fallback_date = str(fallback_rows[0]["d"])[:10] if fallback_rows and fallback_rows[0].get("d") else ""
            if fallback_date:
                end_date = fallback_date
        except Exception:
            fallback_date = ""
        end_dt = date.fromisoformat(end_date)
        begin = end_dt - timedelta(days=days * 2 + 10)

        today_str = date.today().isoformat()
        all_plate2_rows = []
        all_plate1_rows = []

        try:
            plate2 = _read_sql(
                "SELECT snapshot_date, concept_name, hot_value, plate_type FROM st_hot_concept_ths_daily "
                "WHERE snapshot_date >= :b AND snapshot_date <= :e AND plate_type = 2 "
                "ORDER BY snapshot_date DESC",
                {"b": begin.isoformat(), "e": end_dt.isoformat()},
            )
            all_plate2_rows.extend(plate2)
        except Exception as exc:
            _record_fallback('sector_heat_matrix:6085', exc)

        try:
            plate1 = _read_sql(
                "SELECT snapshot_date, concept_name, hot_value, plate_type FROM st_hot_concept_ths_daily "
                "WHERE snapshot_date >= :b AND snapshot_date <= :e AND plate_type = 1 "
                "ORDER BY snapshot_date DESC",
                {"b": begin.isoformat(), "e": end_dt.isoformat()},
            )
            all_plate1_rows.extend(plate1)
        except Exception as exc:
            _record_fallback('sector_heat_matrix:6096', exc)

        if not any(str(r.get("snapshot_date", "")) == today_str for r in all_plate2_rows):
            pass  # 由定时任务同步

        if not any(str(r.get("snapshot_date", "")) == today_str for r in all_plate1_rows):
            pass  # 由定时任务同步

        # East Money 东财行业(m:90+t:2) - 按映射表分级
        all_plate3_rows = []
        all_plate4_rows = []
        try:
            plate3 = _read_sql(
                "SELECT snapshot_date, concept_name, hot_value, plate_type FROM st_hot_concept_ths_daily "
                "WHERE snapshot_date >= :b AND snapshot_date <= :e AND plate_type = 3 "
                "ORDER BY snapshot_date DESC",
                {"b": begin.isoformat(), "e": end_dt.isoformat()},
            )
            all_plate3_rows.extend(plate3)
            plate4 = _read_sql(
                "SELECT snapshot_date, concept_name, hot_value, plate_type FROM st_hot_concept_ths_daily "
                "WHERE snapshot_date >= :b AND snapshot_date <= :e AND plate_type = 4 "
                "ORDER BY snapshot_date DESC",
                {"b": begin.isoformat(), "e": end_dt.isoformat()},
            )
            all_plate4_rows.extend(plate4)
        except Exception as exc:
            _record_fallback('sector_heat_matrix:6123', exc)

        groups = {}
        data = []
        raw_data = {}

        def _ensure_date_row(date_str: str) -> dict:
            for item in data:
                if item["date"] == date_str:
                    return item
            item = {
                "date": date_str,
                "ths_industry": {},
                "ths_concept": {},
                "east_industry": {},
                "east_industry_sub": {},
            }
            data.append(item)
            return item

        if all_plate2_rows:
            d2 = defaultdict(dict)
            for r in all_plate2_rows:
                d = str(r["snapshot_date"])
                name = str(r["concept_name"] or "").strip()
                val = float(r["hot_value"] or 0)
                d2[d][name] = max(d2[d].get(name, 0), val)

            dates2 = sorted(d2.keys(), reverse=True)[:days]
            names2 = sorted(set(n for dd in dates2 for n in d2[dd]))
            groups["同花顺行业TOP20"] = names2

            for date_str in dates2:
                row = _ensure_date_row(date_str)
                for n, val in d2[date_str].items():
                    row["ths_industry"][n] = round(val, 1)

        if all_plate1_rows:
            d1 = defaultdict(dict)
            for r in all_plate1_rows:
                d = str(r["snapshot_date"])
                name = str(r["concept_name"] or "").strip()
                val = float(r["hot_value"] or 0)
                d1[d][name] = max(d1[d].get(name, 0), val)

            dates1 = sorted(d1.keys(), reverse=True)[:days]
            names1 = sorted(set(n for dd in dates1 for n in d1[dd]))
            groups["同花顺概念板块TOP100"] = names1

            for date_str in dates1:
                row = _ensure_date_row(date_str)
                for n, val in d1[date_str].items():
                    row["ths_concept"][n] = round(val, 1)

        if all_plate3_rows:
            d3 = defaultdict(dict)
            for r in all_plate3_rows:
                d = str(r["snapshot_date"])
                name = str(r["concept_name"] or "").strip()
                val = float(r["hot_value"] or 0)
                d3[d][name] = max(d3[d].get(name, 0), val)
            dates3 = sorted(d3.keys(), reverse=True)[:days]
            names3 = [name for name in EAST_INDUSTRY_MAP if any(name in d3[dd] for dd in dates3)]
            groups["东财一级行业"] = names3
            for date_str in dates3:
                row = _ensure_date_row(date_str)
                for n, val in d3[date_str].items():
                    if n in EAST_INDUSTRY_MAP:
                        row["east_industry"][n] = round(val, 1)

        if all_plate4_rows:
            d4 = defaultdict(dict)
            for r in all_plate4_rows:
                d = str(r["snapshot_date"])
                name = str(r["concept_name"] or "").strip()
                val = float(r["hot_value"] or 0)
                d4[d][name] = max(d4[d].get(name, 0), val)
            dates4 = sorted(d4.keys(), reverse=True)[:days]
            fixed_names4 = [child for children in EAST_INDUSTRY_MAP.values() for child in children]
            names4 = [name for name in fixed_names4 if any(name in d4[dd] for dd in dates4)]
            groups["东财二级行业"] = names4
            for date_str in dates4:
                row = _ensure_date_row(date_str)
                for n, val in d4[date_str].items():
                    if n in fixed_names4:
                        row["east_industry_sub"][n] = round(val, 1)

        data.sort(key=lambda x: x["date"], reverse=True)

        # 只保留真正的交易日（从 si_trade_calendar 查询）
        data = [r for r in data if any(isinstance(r.get(k), dict) and len(r[k]) > 0 for k in ("ths_industry", "ths_concept", "east_industry", "east_industry_sub"))]
        if data:
            all_dates_in_data = sorted({r["date"] for r in data}, reverse=True)
            try:
                trading_dates = _read_sql(
                    "SELECT trade_date FROM si_trade_calendar WHERE trade_date IN :dates AND trade_status = 1",
                    {"dates": tuple(all_dates_in_data)}
                )
                trading_set = {str(r["trade_date"]) for r in trading_dates}
                data = [r for r in data if r["date"] in trading_set]
            except Exception:
                data = [r for r in data if date.fromisoformat(r["date"]).isoweekday() <= 5]

        # Merge rows with same date
        merged = {}
        for row in data:
            d = row["date"]
            if d not in merged:
                merged[d] = {"date": d}
            for k in ("ths_industry", "ths_concept", "east_industry", "east_industry_sub"):
                if k in row:
                    if k not in merged[d]:
                        merged[d][k] = {}
                    merged[d][k].update(row[k])
        data = list(merged.values())
        data.sort(key=lambda x: x["date"], reverse=True)

        # 热度值归一化 → 0~100
        # 所有数据源(东财成交额/THS搜索热度)都用全局log压缩+全局min-max归一化
        # 不同数据源独立归一化，各自内部跨日可比
        import math as _math

        # 1) 先保存原始值到 raw_data
        for row in data:
            d = row["date"]
            raw_data[d] = {}
            for key in ("ths_industry", "ths_concept", "east_industry", "east_industry_sub"):
                obj = row.get(key)
                if obj:
                    raw_data[d][key] = dict(obj)

        # 2) 对每组数据独立做全局log压缩 + 全局min-max归一化
        normalize_keys = ("ths_industry", "ths_concept", "east_industry", "east_industry_sub")
        for key in normalize_keys:
            # 收集该组所有日期的值
            all_log_vals = []
            for row in data:
                obj = row.get(key)
                if obj and len(obj) > 0:
                    for v in obj.values():
                        fv = float(v)
                        if fv > 0:
                            all_log_vals.append(_math.log(fv + 1))

            if not all_log_vals:
                continue

            g_min = min(all_log_vals)
            g_max = max(all_log_vals)
            g_range = g_max - g_min

            # 归一化
            for row in data:
                obj = row.get(key)
                if obj and len(obj) > 0:
                    if g_range > 0:
                        for name in list(obj.keys()):
                            fv = float(obj[name])
                            log_v = _math.log(fv + 1) if fv > 0 else g_min
                            obj[name] = round((log_v - g_min) / g_range * 100, 1)
                    else:
                        for name in obj:
                            obj[name] = 50.0

        # 3) 每日热度汇总（各组平均值，更直观）
        daily_totals = {}
        for row in data:
            d = row["date"]
            daily_totals[d] = {}
            for key in normalize_keys:
                obj = row.get(key)
                if obj and len(obj) > 0:
                    vals = [float(v) for v in obj.values()]
                    daily_totals[d][key] = round(sum(vals) / len(vals), 1)
                else:
                    daily_totals[d][key] = 0

        # Build east_tree with the fixed Eastmoney App level-1/level-2 header order.
        east_tree = {}
        if EAST_INDUSTRY_MAP and (all_plate3_rows or all_plate4_rows):
            visible_l1 = groups.get("东财一级行业") or list(EAST_INDUSTRY_MAP.keys())
            for l1 in visible_l1:
                children = EAST_INDUSTRY_MAP.get(l1)
                if children:
                    east_tree[l1] = list(children)

        warnings = []
        if not groups.get("东财一级行业"):
            warnings.append("东财一级行业热度缺失")
        if not groups.get("东财二级行业"):
            warnings.append("东财二级行业热度缺失")

        return {"date": end_date, "requested_date": requested_end_date, "fallback": end_date != requested_end_date,
                "dates": [r["date"] for r in data],
                "groups": groups, "data": data, "total": len(data), "east_tree": east_tree,
                "daily_totals": daily_totals, "raw_data": raw_data, "warnings": warnings}
    except Exception as e:
        return {"date": end_date, "data": [], "groups": {}, "total": 0, "error": str(e)}


@router.post("/hot-data/sector-heat-upload")
def sector_heat_upload(payload: list[dict]):
    """接收外部推送的板块热度数据（如东财行业数据）"""
    from sqlalchemy import text as _text
    try:
        if not payload:
            return {"status": "error", "message": "空数据"}
        engine3 = get_engine()
        with engine3.begin() as conn:
            for row in payload:
                sd = row.get("snapshot_date", str(date.today()))
                pt = row.get("plate_type", 3)
                rk = row.get("rank", 0)
                cc = str(row.get("concept_code", ""))[:32]
                cn = str(row.get("concept_name", ""))[:64]
                cp = row.get("change_pct")
                hv = float(row.get("hot_value", 0))
                conn.execute(_text(
                    "INSERT INTO st_hot_concept_ths_daily (snapshot_date,plate_type,`rank`,concept_code,concept_name,change_pct,hot_value,hot_tag,etl_sync_at) "
                    "VALUES (:d,:pt,:rk,:cc,:cn,:cp,:hv,'',NOW()) "
                    "ON DUPLICATE KEY UPDATE hot_value=VALUES(hot_value), change_pct=VALUES(change_pct)"
                ), {"d": sd, "pt": pt, "rk": rk, "cc": cc, "cn": cn, "cp": float(cp) if cp else None, "hv": hv})
        return {"status": "ok", "message": f"写入 {len(payload)} 条"}
    except Exception as e:
        return {"status": "error", "message": str(e)}


@router.post("/hot-data/sector-heat-matrix/sync-today")
def sync_sector_heat_today(date: str = Query(default_factory=lambda: date.today().isoformat())):
    """通过生产调度器异步触发东财板块热度同步。"""
    try:
        result = _launch_registered_scheduler_task(
            task_type="sector_heat_east",
            expected_script_path="tools/fetch_sector_heat_east_daily.py",
            run_date=date,
        )
        launch_status = str(result.get("status") or "error")
        accepted = bool(result.get("accepted"))
        return {
            **result,
            "status": launch_status,
            "launch_status": launch_status,
            "date": date,
            "requested_date": date,
            "synced": None,
            "output": (
                "板块热度同步任务已提交后台执行"
                if accepted
                else str(result.get("error") or launch_status)
            ),
            "error": "" if accepted else str(result.get("error") or launch_status),
        }
    except Exception as e:
        return {
            "accepted": False,
            "status": "error",
            "launch_status": "error",
            "date": date,
            "requested_date": date,
            "job_id": "",
            "synced": None,
            "error": str(e),
        }


@router.get("/hot-data/market-sentiment")
def market_sentiment(
    days: int = Query(default=20, ge=1, le=60),
    date: str = Query(default_factory=lambda: date.today().isoformat()),
    top: int = Query(default=5, ge=1, le=15),
    include_signal: bool = Query(default=False),
):
    """市场情绪与风格分析 — 主线/轮动/大小盘"""
    try:
        result = _market_sentiment_result(date, days, top)
        if include_signal and "error" not in result:
            result = dict(result)
            result["style_switch_signal"] = _build_style_switch_signal(date, days, result)
        return result
    except Exception as e:
        return {"error": str(e)}


@router.get("/hot-data/market-trend")
def market_trend(
    date: str = Query(default_factory=lambda: date.today().isoformat()),
):
    """Daily/weekly/monthly trend states from the existing index close table."""
    try:
        return _market_trend_result(date)
    except Exception as exc:
        _record_fallback("market_trend", exc)
        result = build_market_trend([], requested_date=date)
        result["source"]["source_status"] = "error"
        result["source"]["error_code"] = "MARKET_TREND_SOURCE_UNAVAILABLE"
        return result


def _style_switch_signal_from_inputs(
    sentiment: dict,
    news_rows: list[dict],
    *,
    tech_risk_signal: dict | None = None,
) -> dict:
    theme = sentiment.get("theme_analysis") or {}
    style = sentiment.get("style_analysis") or {}
    cap = sentiment.get("capital_analysis") or {}
    try:
        rotation_score = float(theme.get("rotation_score"))
        if not math.isfinite(rotation_score):
            rotation_score = 0.0
    except (TypeError, ValueError):
        rotation_score = 0.0
    risk_off_score = 20.0
    switch_score = 0.0
    evidence: list[str] = []

    phase_desc = str(theme.get("phase_desc") or "")
    style_bias = str(style.get("bias") or "")
    style_desc = str(style.get("bias_desc") or "")
    try:
        small_minus_large = float((style.get("size_style") or {}).get("small_minus_large_pct"))
        if not math.isfinite(small_minus_large):
            small_minus_large = None
    except (TypeError, ValueError):
        small_minus_large = None
    flow_style = str(cap.get("flow_style") or "")
    recent_trend = str(cap.get("recent_trend") or "")

    theme_status = str(theme.get("status") or "").lower()
    size_status = str(((style.get("size_style") or {}).get("status") or style.get("status") or "")).lower()
    capital_status = str(cap.get("status") or "").lower()
    theme_usable = (
        theme_status == "ok"
        and (theme.get("rotation_score") is not None or bool(phase_desc) or bool(theme.get("phase")))
    )
    style_usable = (
        size_status == "available"
        and bool(style_bias)
        and "不可用" not in style_bias
    )
    capital_usable = (
        capital_status == "ok"
        and bool(flow_style or recent_trend)
    )
    if theme_usable:
        switch_score = min(100.0, rotation_score)

    if theme_usable and rotation_score >= 60:
        switch_score += 18
        evidence.append(f"轮动强度{rotation_score:.0f}偏高")
    elif theme_usable and rotation_score >= 40:
        switch_score += 8
        evidence.append(f"轮动强度{rotation_score:.0f}中等")
    if theme_usable and ("轮动" in str(theme.get("phase") or "") or "切换" in phase_desc):
        switch_score += 12
        evidence.append("主线阶段提示轮动/切换")

    large_cap_defensive = (
        style_bias == "大盘占优"
        or (small_minus_large is not None and small_minus_large < -1.0)
        or "核心资产" in style_desc
        or "避险" in style_desc
    )
    if style_usable and large_cap_defensive:
        risk_off_score += 22
        evidence.append("风格偏向大盘/核心资产")
    if capital_usable and ("流出" in flow_style or "流出" in recent_trend):
        risk_off_score += 20
        evidence.append("主力资金偏流出")

    risk_keywords = ["监管", "制裁", "加息", "冲突", "战争", "暴跌", "违约", "退市", "关税", "汇率"]
    policy_keywords = ["降准", "降息", "稳增长", "财政", "专项债", "国常会", "政策", "会议"]
    tech_keywords = ["芯片", "半导体", "AI", "人工智能", "算力", "机器人", "新能源"]
    risk_news = 0
    policy_news = 0
    tech_news = 0
    hot_subjects: dict[str, int] = {}
    for row in news_rows[:80]:
        if not isinstance(row, dict):
            continue
        text_blob = str(row.get("title") or "") + str(row.get("content") or "")
        if any(kw in text_blob for kw in risk_keywords):
            risk_news += 1
        if any(kw in text_blob for kw in policy_keywords):
            policy_news += 1
        if any(kw in text_blob for kw in tech_keywords):
            tech_news += 1
        for item in row.get("subjects") or []:
            name = item.get("name") if isinstance(item, dict) else str(item)
            if name:
                hot_subjects[name] = hot_subjects.get(name, 0) + 1

    if tech_risk_signal is None:
        tech_risk_signal = build_tech_risk_signal(news_rows, [])
    tech_risk_usable = bool(
        isinstance(tech_risk_signal, dict) and tech_risk_signal.get("triggered")
    )
    news_usable = risk_news > 0 or policy_news > 0 or tech_news > 0
    if not (theme_usable or style_usable or capital_usable or news_usable or tech_risk_usable):
        unavailable_radar = (
            tech_risk_signal
            if isinstance(tech_risk_signal, dict)
            else {
                "status": "unavailable",
                "triggered": False,
                "reason": "STYLE_EVIDENCE_MISSING",
            }
        )
        return {
            "status": "unavailable",
            "reason": "STYLE_EVIDENCE_MISSING",
            "summary": "风格切换证据不足，暂不判断。",
            "action": "等待主题、风格、资金或相关市场新闻出现可核验数据。",
            "risk_off_score": None,
            "switch_score": None,
            "defensive_sectors": [],
            "evidence": [],
            "news_counts": {"risk": 0, "policy": 0, "tech": 0},
            "hot_subjects": [],
            "tech_risk_signal": unavailable_radar,
            "decision_radar": unavailable_radar,
        }

    if risk_news > 0:
        risk_off_score += min(24, risk_news * 6)
        evidence.append(f"风险/监管/外部扰动新闻{risk_news}条")
    if policy_news > 0:
        switch_score += min(16, policy_news * 4)
        evidence.append(f"政策类新闻{policy_news}条，可能触发方向切换")
    if tech_news > 0:
        evidence.append(f"科技方向相关新闻{tech_news}条，仅作热度旁证")
    if tech_news >= 3 and risk_news >= 2:
        switch_score += 8
        evidence.append("科技热度高但风险新闻增多，警惕高弹性板块分歧")

    if tech_risk_signal.get("triggered"):
        risk_off_score += min(28, float(tech_risk_signal.get("score") or 0) * 0.28)
        switch_score += 10
        evidence.append(str(tech_risk_signal.get("headline") or "事件/板块风险触发"))

    risk_off_score = round(max(0, min(100, risk_off_score)), 1)
    switch_score = round(max(0, min(100, switch_score)), 1)
    status = "risk_off" if risk_off_score >= 65 else "switching" if switch_score >= 65 else "balanced"
    if status == "risk_off":
        summary = "风险偏好下降，防御/避险方向相对占优"
        action = "后续观察防御方向的资金与宽度是否延续；具体开仓和仓位由策略与账户规则决定。"
    elif status == "switching":
        summary = "板块切换信号增强，旧热点与新流入方向出现分化"
        action = "后续观察新流入板块能否连续出现并扩大市场宽度；具体动作由策略与账户规则决定。"
    else:
        summary = (
            "暂未出现强切换信号，维持主线跟踪"
            if theme_usable
            else "现有证据尚不足以判断市场风格发生切换"
        )
        action = "后续观察资金和情绪方向是否形成连续证据；具体动作由策略与账户规则决定。"

    top_subjects = sorted(hot_subjects.items(), key=lambda kv: kv[1], reverse=True)[:8]
    return {
        "status": status,
        "summary": summary,
        "action": action,
        "risk_off_score": risk_off_score,
        "switch_score": switch_score,
        "defensive_sectors": ["银行", "公用事业", "电力", "煤炭", "石油石化", "贵金属"],
        "evidence": evidence[:8],
        "news_counts": {"risk": risk_news, "policy": policy_news, "tech": tech_news},
        "hot_subjects": [{"name": name, "count": count} for name, count in top_subjects],
        "tech_risk_signal": tech_risk_signal,
        "decision_radar": tech_risk_signal,
    }


def _market_sentiment_news_rows(date_value: str) -> list[dict]:
    try:
        requested_end = datetime.combine(
            date.fromisoformat(str(date_value)[:10]),
            datetime.max.time().replace(microsecond=0),
        )
    except (TypeError, ValueError):
        raise ValueError("date must be YYYY-MM-DD")
    news_end = min(requested_end, datetime.now())
    news_rows = _read_sql(
        """
        SELECT title, content, publish_time, subjects
        FROM st_news_flash
        WHERE publish_time > DATE_SUB(:news_end, INTERVAL 36 HOUR)
          AND publish_time <= :news_end
        ORDER BY publish_time DESC
        LIMIT 120
        """,
        {"news_end": news_end.strftime("%Y-%m-%d %H:%M:%S")},
    )
    for row in news_rows:
        try:
            row["subjects"] = json.loads(row.get("subjects") or "[]")
        except Exception:
            row["subjects"] = []
    return news_rows


def _build_style_switch_signal(date_value: str, days: int, sentiment: dict | None = None) -> dict:
    if sentiment is None:
        sentiment = _market_sentiment_result(date_value, days, 8)
    news_rows = _market_sentiment_news_rows(date_value)
    try:
        tech_risk_signal = fetch_tech_risk_signal(
            _read_sql,
            date_value,
            news_rows=news_rows,
        )
    except Exception as exc:
        _record_fallback("_build_style_switch_signal:tech_risk", exc)
        tech_risk_signal = build_tech_risk_signal(news_rows, [])
    signal = _style_switch_signal_from_inputs(
        sentiment if isinstance(sentiment, dict) else {},
        news_rows,
        tech_risk_signal=tech_risk_signal,
    )
    publish_times = [str(row.get("publish_time") or "") for row in news_rows if row.get("publish_time")]
    signal["news_data_cutoff"] = max(publish_times) if publish_times else None
    signal["news_requested_date"] = str(date_value)[:10]
    return {
        "date": date_value,
        "sentiment_date": sentiment.get("latest_date") if isinstance(sentiment, dict) else "",
        **signal,
    }


@router.get("/hot-data/style-switch-signal")
def style_switch_signal(
    date: str = Query(default_factory=lambda: date.today().isoformat()),
    days: int = Query(default=20, ge=5, le=60),
):
    try:
        return _build_style_switch_signal(date, days)
    except Exception as e:
        return {"date": date, "error": str(e)}


@router.get("/hot-data/tech-risk-signal")
def tech_risk_signal(
    date: str = Query(default_factory=lambda: date.today().isoformat()),
    days: int = Query(default=2, ge=1, le=7),
):
    """兼容旧入口：当前返回通用风险/机会决策雷达。"""
    try:
        return fetch_tech_risk_signal(_read_sql, date, days=days)
    except Exception as e:
        return {"date": date, "status": "error", "triggered": False, "error": str(e)[:200]}


@router.get("/hot-data/decision-radar")
def decision_radar(
    date: str = Query(default_factory=lambda: date.today().isoformat()),
    days: int = Query(default=2, ge=1, le=7),
):
    """风险/机会决策雷达：新闻 + 外围/A股盘面 + 持仓/推荐池。"""
    try:
        return fetch_tech_risk_signal(_read_sql, date, days=days)
    except Exception as e:
        return {"date": date, "status": "error", "triggered": False, "error": str(e)[:200]}


def _exec_sql(sql: str, params: dict = None):
    from server.api.routers._engine import get_engine as _ge
    e = _ge()
    with e.begin() as c:
        result = c.execute(text(sql), params)
    return int(getattr(result, "rowcount", 0) or 0)


def _read_dotenv_key():
    return (get_settings().deepseek_api_key or "").strip()


def _is_monitor_trading_time():
    from datetime import datetime as _dt
    from zoneinfo import ZoneInfo as _ZI
    now = _dt.now(_ZI("Asia/Shanghai"))
    if now.weekday() >= 5:
        return False
    t = now.hour * 100 + now.minute
    return (925 <= t <= 1135) or (1255 <= t <= 1505)


def _market_live_cache_ttl() -> int:
    """Keep full-market views reasonably fresh without pretending they are tick-by-tick."""
    return 10 if _is_monitor_trading_time() else 120


def _trading_live_ttl_seconds(default_off_hours: int = 60, *, intraday_seconds: int = 0) -> int:
    return intraday_seconds if _is_monitor_trading_time() else default_off_hours


def _live_quotes_from_current_table(
    codes: list[str],
    *,
    max_age_seconds: int = 20,
    allow_stale: bool = False,
    max_stale_age_seconds: int = 300,
) -> dict[str, dict]:
    clean = _safe_portfolio_stock_codes(codes)
    if not clean:
        return {}
    placeholders = ", ".join([f":code_{idx}" for idx, _ in enumerate(clean)])
    params = {f"code_{idx}": code for idx, code in enumerate(clean)}
    rows = _read_sql(
        f"""
        SELECT stock_code, short_name, price, `change`, change_pct, volume,
               amount, snapshot_at, data_source
        FROM sm_stock_current
        WHERE stock_code IN ({placeholders})
        """,
        params,
    )
    if not rows:
        return {}
    out: dict[str, dict] = {}
    now = datetime.now()
    today = now.strftime("%Y-%m-%d")
    for row in rows:
        stock_code = str(row.get("stock_code") or "").strip().zfill(6)
        snapshot_at = str(row.get("snapshot_at") or "")
        if not stock_code or not snapshot_at.startswith(today):
            continue
        try:
            age_seconds = (now - datetime.strptime(snapshot_at[:19], "%Y-%m-%d %H:%M:%S")).total_seconds()
        except Exception:
            age_seconds = float(max_age_seconds + 1)
        if age_seconds > max_age_seconds:
            if not allow_stale or age_seconds > max_stale_age_seconds:
                continue
            quote_status = "stale"
        else:
            quote_status = "fresh"
        data_source = str(row.get("data_source") or "").strip().lower()
        is_qmt = "qmt" in data_source
        if is_qmt:
            source = "qmt_live_table" if quote_status == "fresh" else "qmt_live_table_stale"
        elif data_source:
            source = (
                f"market_snapshot:{data_source}"
                if quote_status == "fresh"
                else f"market_snapshot_stale:{data_source}"
            )
        else:
            source = "current_table" if quote_status == "fresh" else "current_table_stale"
        out[stock_code] = {
            "stock_code": stock_code,
            "short_name": row.get("short_name"),
            "price": row.get("price"),
            "change": row.get("change"),
            "change_pct": row.get("change_pct"),
            "volume": row.get("volume"),
            "amount": row.get("amount"),
            "snapshot_at": snapshot_at,
            "source": source,
            "data_source": data_source,
            "is_qmt": is_qmt,
            "quote_status": quote_status,
            "quote_age_seconds": int(max(0, age_seconds)),
        }
    return out


def _live_quotes_from_public_quote_table(
    codes: list[str],
    *,
    max_age_seconds: int = 90,
) -> dict[str, dict]:
    """Load one recent PASS snapshot agreed by at least two public providers."""

    clean, placeholders, params = _portfolio_stock_code_query(
        codes,
        prefix="public_quote_code",
    )
    if not clean:
        return {}
    now = datetime.now()
    cutoff = now - timedelta(seconds=max(1, int(max_age_seconds)))
    try:
        receipts = _read_sql(
            """
            SELECT batch_id, quote_at
            FROM st_public_quote_receipt_v2
            WHERE trade_date = CURDATE()
              AND source_provider = 'PUBLIC_QUOTE_QUORUM_V1'
              AND quality_status = 'PASS'
              AND quote_at BETWEEN :cutoff AND :now
            ORDER BY quote_at DESC, received_at DESC
            LIMIT 1
            """,
            {"cutoff": cutoff, "now": now},
        )
        if not receipts or not receipts[0].get("batch_id"):
            return {}
        batch_id = str(receipts[0]["batch_id"])
        rows = _read_sql(
            f"""
            SELECT stock_code, short_name, price, pre_close, change_pct,
                   volume, amount, quote_at, source_provider, source_count,
                   provider_mask
            FROM st_public_quote_current_v2
            WHERE batch_id = :public_quote_batch_id
              AND quality_status = 'PASS'
              AND source_provider = 'PUBLIC_QUOTE_QUORUM_V1'
              AND source_count >= 2
              AND stock_code IN ({placeholders})
            """,
            {**params, "public_quote_batch_id": batch_id},
        )
    except Exception as exc:
        _record_fallback('_live_quotes_from_public_quote_table', exc)
        return {}

    out: dict[str, dict] = {}
    for row in rows:
        stock_code = str(row.get("stock_code") or "").strip().zfill(6)
        price = _portfolio_num(row.get("price"))
        pre_close = _portfolio_num(row.get("pre_close"))
        quote_at = row.get("quote_at")
        age_seconds = _portfolio_time_age_seconds(quote_at)
        if (
            stock_code not in clean
            or price <= 0
            or pre_close <= 0
            or age_seconds is None
            or age_seconds < 0
            or age_seconds > max_age_seconds
        ):
            continue
        out[stock_code] = {
            "stock_code": stock_code,
            "short_name": row.get("short_name"),
            "price": price,
            "change": round(price - pre_close, 4),
            "change_pct": row.get("change_pct"),
            "volume": row.get("volume"),
            "amount": row.get("amount"),
            "snapshot_at": str(quote_at or "")[:19],
            "source": "public_quote_quorum",
            "data_source": str(row.get("source_provider") or "").lower(),
            "is_qmt": False,
            "quote_status": "fresh",
            "quote_age_seconds": age_seconds,
            "source_count": int(row.get("source_count") or 0),
            "provider_mask": str(row.get("provider_mask") or ""),
        }
    return out


def _live_quotes_from_portfolio_public_table(
    codes: list[str],
    *,
    max_age_seconds: int = 90,
) -> dict[str, dict]:
    """Load intraday or verified same-day close quotes from the watchlist quorum."""

    clean, placeholders, params = _portfolio_stock_code_query(
        codes,
        prefix="portfolio_public_quote_code",
    )
    if not clean:
        return {}
    now = datetime.now()
    cutoff = now - timedelta(seconds=max(1, int(max_age_seconds)))
    close_start = now.replace(hour=15, minute=0, second=0, microsecond=0)
    day_end = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    accept_same_day_close = now >= close_start
    lunch_quote_start = now.replace(hour=11, minute=25, second=0, microsecond=0)
    lunch_start = now.replace(hour=11, minute=30, second=0, microsecond=0)
    lunch_end = now.replace(hour=13, minute=0, second=0, microsecond=0)
    accept_lunch_close = lunch_start <= now < lunch_end
    try:
        rows = _read_sql(
            f"""
            SELECT stock_code, short_name, price, pre_close, change_pct,
                   volume, amount, quote_at, source_provider, source_count,
                   provider_mask
            FROM st_portfolio_public_quote_v1
            WHERE trade_date = CURDATE()
              AND (
                    quote_at BETWEEN :cutoff AND :now
                    OR (
                        :accept_same_day_close = 1
                        AND quote_at >= :close_start
                        AND quote_at < :day_end
                    )
                    OR (
                        :accept_lunch_close = 1
                        AND quote_at >= :lunch_quote_start
                        AND quote_at < :lunch_end
                    )
                  )
              AND quality_status = 'PASS'
              AND source_provider = 'PUBLIC_PORTFOLIO_QUORUM_V1'
              AND source_count >= 2
              AND stock_code IN ({placeholders})
            """,
            {
                **params,
                "cutoff": cutoff,
                "now": now,
                "accept_same_day_close": 1 if accept_same_day_close else 0,
                "close_start": close_start,
                "day_end": day_end,
                "accept_lunch_close": 1 if accept_lunch_close else 0,
                "lunch_quote_start": lunch_quote_start,
                "lunch_end": lunch_end,
            },
        )
    except Exception as exc:
        _record_fallback('_live_quotes_from_portfolio_public_table', exc)
        return {}

    out: dict[str, dict] = {}
    for row in rows:
        stock_code = str(row.get("stock_code") or "").strip().zfill(6)
        price = _portfolio_num(row.get("price"))
        pre_close = _portfolio_num(row.get("pre_close"))
        quote_at = row.get("quote_at")
        age_seconds = _portfolio_time_age_seconds(quote_at)
        try:
            quote_time = (
                quote_at.replace(tzinfo=None)
                if isinstance(quote_at, datetime)
                else datetime.fromisoformat(str(quote_at or "")[:19])
            )
        except (TypeError, ValueError, OverflowError):
            quote_time = None
        is_same_day_close = bool(
            accept_same_day_close
            and quote_time is not None
            and close_start <= quote_time < day_end
        )
        is_lunch_close = bool(
            accept_lunch_close
            and quote_time is not None
            and lunch_quote_start <= quote_time < lunch_end
        )
        if (
            stock_code not in clean
            or price <= 0
            or pre_close <= 0
            or age_seconds is None
            or age_seconds < 0
            or (age_seconds > max_age_seconds and not is_same_day_close and not is_lunch_close)
        ):
            continue
        out[stock_code] = {
            "stock_code": stock_code,
            "short_name": row.get("short_name"),
            "price": price,
            "change": round(price - pre_close, 4),
            "change_pct": row.get("change_pct"),
            "volume": row.get("volume"),
            "amount": row.get("amount"),
            "snapshot_at": str(quote_at or "")[:19],
            "source": "portfolio_public_quote_quorum",
            "data_source": str(row.get("source_provider") or "").lower(),
            "is_qmt": False,
            "quote_status": "closed" if is_same_day_close else "fresh",
            "quote_age_seconds": age_seconds,
            "source_count": int(row.get("source_count") or 0),
            "provider_mask": str(row.get("provider_mask") or ""),
        }
    return out


def _portfolio_verified_close_receipt(trade_date: str) -> dict | None:
    """Return a full-market QMT receipt captured after the target close.

    A same-day timestamp alone does not prove a close: the realtime collector
    can stop in the morning and leave that snapshot in ``sm_stock_current``.
    The bridge publishes the receipt only after atomically replacing the full
    current table, so the receipt plus a 15:00-or-later source timestamp is the
    minimum evidence accepted by the off-hours watchlist.
    """

    td = str(trade_date or "")[:10]
    try:
        day_start = datetime.strptime(td, "%Y-%m-%d")
    except (TypeError, ValueError):
        return None
    close_start = day_start.replace(hour=15)
    day_end = day_start + timedelta(days=1)
    try:
        with get_current_engine().connect() as connection:
            row = connection.execute(
                text(
                    """
                    SELECT receipt_id, expected_count, observed_count, coverage,
                           source_generated_at, published_at, capture_mode
                    FROM st_qmt_realtime_sync_receipt_v2
                    WHERE source_provider='gj_big_qmt_inner'
                      AND quality_status='PASS'
                      AND capture_mode IN ('LIVE_FORWARD','OFF_SESSION_SNAPSHOT')
                      AND source_generated_at >= :close_start
                      AND source_generated_at < :day_end
                      AND published_at >= :close_start
                      AND published_at < :day_end
                    ORDER BY published_at DESC, created_at DESC
                    LIMIT 1
                    """
                ),
                {"close_start": close_start, "day_end": day_end},
            ).mappings().first()
    except Exception as exc:
        _record_fallback('_portfolio_verified_close_receipt', exc)
        return None
    if not row:
        return None
    receipt = dict(row)
    try:
        expected = int(receipt.get("expected_count") or 0)
        observed = int(receipt.get("observed_count") or 0)
        coverage = float(receipt.get("coverage") or 0)
        source_generated_at = receipt.get("source_generated_at")
        published_at = receipt.get("published_at")
        source_time = (
            source_generated_at
            if isinstance(source_generated_at, datetime)
            else datetime.fromisoformat(str(source_generated_at)[:19])
        )
        publish_time = (
            published_at
            if isinstance(published_at, datetime)
            else datetime.fromisoformat(str(published_at)[:19])
        )
    except (TypeError, ValueError, OverflowError):
        return None
    if (
        expected <= 0
        or observed <= 0
        or coverage < 0.95
        or observed / expected < 0.95
        or not close_start <= source_time < day_end
        or not close_start <= publish_time < day_end
    ):
        return None
    return receipt


def _portfolio_closed_quotes_from_current_table(codes: list[str], trade_date: str) -> dict[str, dict]:
    """Return only receipt-backed, 15:00-or-later quotes for one close."""
    clean = _safe_portfolio_stock_codes(codes)
    td = str(trade_date or "")[:10]
    out: dict[str, dict] = {}
    if not clean or not td:
        return out
    try:
        from datetime import datetime as _dt, timedelta as _td

        td_start = _dt.strptime(td, "%Y-%m-%d")
        td_close_start = td_start.replace(hour=15)
        td_end = td_start + _td(days=1)
    except Exception:
        return out
    if _portfolio_verified_close_receipt(td) is None:
        return out
    placeholders = ", ".join([f":code_{idx}" for idx, _ in enumerate(clean)])
    params = {f"code_{idx}": code for idx, code in enumerate(clean)}
    params["td_close_start"] = td_close_start.strftime("%Y-%m-%d %H:%M:%S")
    params["td_end"] = td_end.strftime("%Y-%m-%d %H:%M:%S")

    def _coerce_rows(rows: list[dict], source: str) -> dict[str, dict]:
        out: dict[str, dict] = {}
        for row in rows or []:
            stock_code = str(row.get("stock_code") or "").strip().zfill(6)
            if not stock_code or row.get("price") is None:
                continue
            snapshot_at = str(row.get("snapshot_at") or "")
            try:
                snapshot_time = _dt.strptime(
                    snapshot_at[:19], "%Y-%m-%d %H:%M:%S"
                )
            except (TypeError, ValueError):
                continue
            if not td_close_start <= snapshot_time < td_end:
                continue
            out[stock_code] = {
                "stock_code": stock_code,
                "short_name": row.get("short_name"),
                "price": row.get("price"),
                "change": row.get("change"),
                "change_pct": row.get("change_pct"),
                "volume": row.get("volume"),
                "amount": row.get("amount"),
                "snapshot_at": snapshot_at,
                "source": source,
                "quote_status": "closed",
                "quote_age_seconds": None,
            }
        return out

    try:
        rows = _read_sql(
            f"""
            SELECT stock_code, short_name, price, `change`, change_pct, volume, amount, snapshot_at
            FROM sm_stock_current
            WHERE stock_code IN ({placeholders})
              AND snapshot_at >= :td_close_start AND snapshot_at < :td_end
            """,
            params,
        )
        out = _coerce_rows(rows, "current_close_table")
        if len(out) >= len(clean):
            return out
    except Exception as exc:
        _record_fallback('_portfolio_closed_quotes_from_current_table:6704', exc)

    try:
        rows = _read_sql(
            f"""
            SELECT q.stock_code, q.short_name, q.price, q.`change`, q.change_pct,
                   q.volume, q.amount, q.snapshot_at
            FROM sm_rt_quote_snapshot q
            INNER JOIN (
                SELECT stock_code, MAX(snapshot_at) AS snapshot_at
                FROM sm_rt_quote_snapshot
                WHERE stock_code IN ({placeholders})
                  AND snapshot_at >= :td_close_start AND snapshot_at < :td_end
                GROUP BY stock_code
            ) x ON q.stock_code = x.stock_code AND q.snapshot_at = x.snapshot_at
            """,
            params,
        )
        archived = _coerce_rows(rows, "current_close_archive")
        return {**archived, **out}
    except Exception:
        return out


def _get_realtime_overview(*, allow_close: bool = False):
    aggregate_columns = (
        "SUM(CASE WHEN q.change_pct > 0 THEN 1 ELSE 0 END) AS up_cnt, "
        "SUM(CASE WHEN q.change_pct < 0 THEN 1 ELSE 0 END) AS down_cnt, "
        "SUM(CASE WHEN ABS(q.change_pct) < 1 THEN 1 ELSE 0 END) AS sideline_cnt, "
        "COUNT(*) AS total, COALESCE(SUM(q.amount), 0) AS total_amount, "
        "SUM(CASE WHEN (q.stock_code LIKE '002%%' OR q.stock_code LIKE '300%%' OR q.stock_code LIKE '301%%') "
        "AND q.change_pct > 0 THEN 1 ELSE 0 END) AS small_up_cnt, "
        "SUM(CASE WHEN (q.stock_code LIKE '002%%' OR q.stock_code LIKE '300%%' OR q.stock_code LIKE '301%%') "
        "THEN 1 ELSE 0 END) AS small_total, "
        "AVG(CASE WHEN (q.stock_code LIKE '002%%' OR q.stock_code LIKE '300%%' OR q.stock_code LIKE '301%%') "
        "THEN q.change_pct END) AS small_avg_chg, "
        "MAX(q.snapshot_at) AS data_time, "
        "SUM(CASE WHEN DATE(q.snapshot_at) = CURDATE() THEN 1 ELSE 0 END) AS today_count"
    )
    receipt = None
    try:
        receipt_sql = """
            SELECT expected_count, observed_count, coverage, published_at,
                   source_generated_at, capture_mode
            FROM st_qmt_realtime_sync_receipt_v2
            WHERE source_provider = 'gj_big_qmt_inner'
              AND quality_status = 'PASS'
              AND coverage >= 0.95
        """
        if allow_close:
            receipt_sql += """
              AND capture_mode IN ('LIVE_FORWARD', 'OFF_SESSION_SNAPSHOT')
              AND published_at >= CURDATE()
              AND source_generated_at >= CURDATE()
            """
        else:
            receipt_sql += """
              AND capture_mode = 'LIVE_FORWARD'
              AND published_at >= NOW() - INTERVAL 90 SECOND
              AND source_generated_at >= NOW() - INTERVAL 90 SECOND
            """
        receipt_sql += """
            ORDER BY published_at DESC, created_at DESC
            LIMIT 1
        """
        # The attestation is stored with the quote plane rather than the
        # business ledger, so do not route this query through ``_read_sql``.
        with get_current_engine().connect() as conn:
            receipt_row = conn.execute(text(receipt_sql)).mappings().first()
        receipt = dict(receipt_row) if receipt_row else None
    except Exception as exc:
        _record_fallback('_get_realtime_overview:receipt', exc)

    try:
        # The QMT bridge atomically replaces this table only after full-market
        # coverage passes validation, so it is the authoritative live view.
        rows = _read_sql(
            f"SELECT {aggregate_columns} FROM sm_stock_current q WHERE q.change_pct IS NOT NULL"
        )
        if rows:
            current = rows[0]
            total = int(current.get("total") or 0)
            today_count = int(current.get("today_count") or 0)
            observed = int((receipt or {}).get("observed_count") or 0)
            receipt_matches = bool(receipt and total >= max(3000, int(observed * 0.95)))
            session_rows_match = total >= 3000 and today_count >= int(total * 0.90)
            if receipt_matches and session_rows_match:
                if not allow_close:
                    current["data_time"] = (receipt or {}).get("published_at") or current.get("data_time")
                current["data_source"] = "sm_stock_current"
                current["coverage"] = float((receipt or {}).get("coverage") or 0)
                current["session_coverage"] = round(today_count / max(total, 1), 4)
                current["capture_mode"] = (receipt or {}).get("capture_mode") or ""
                return current
    except Exception as exc:
        _record_fallback('_get_realtime_overview:current', exc)

    if allow_close:
        # Paused/closed sessions must use the attested whole-market batch;
        # a rolling archive can contain newly written but stale cached quotes.
        return None

    try:
        # Archive snapshots are written in rolling batches.  Pick the newest
        # row per stock within the freshness window instead of requiring every
        # stock to share the exact same second.
        rows = _read_sql(
            f"""
            SELECT {aggregate_columns}
            FROM sm_rt_quote_snapshot q
            INNER JOIN (
                SELECT stock_code, MAX(snapshot_at) AS snapshot_at
                FROM sm_rt_quote_snapshot
                WHERE snapshot_at >= NOW() - INTERVAL 5 MINUTE
                GROUP BY stock_code
            ) latest
              ON q.stock_code = latest.stock_code
             AND q.snapshot_at = latest.snapshot_at
            WHERE q.change_pct IS NOT NULL
            """
        )
        if rows and int(rows[0].get("total") or 0) >= 3000:
            rows[0]["data_source"] = "sm_rt_quote_snapshot"
            return rows[0]
    except Exception as exc:
        _record_fallback('_get_realtime_overview:archive', exc)
    return None


def _sql_in_params(values: list[str], prefix: str) -> tuple[str, dict[str, str]]:
    params: dict[str, str] = {}
    placeholders: list[str] = []
    for idx, value in enumerate(values):
        key = f"{prefix}{idx}"
        placeholders.append(f":{key}")
        params[key] = value
    return ",".join(placeholders), params


def _monitor_resolve_trade_date(requested_date: str | None = None) -> str:
    requested = str(requested_date or "").strip() or date.today().isoformat()
    overview_date = ""
    if "trade_date" in _table_columns("sm_market_overview_daily"):
        rows = _read_sql(
            """
            SELECT trade_date AS d
            FROM sm_market_overview_daily
            WHERE total >= 3000 AND trade_date <= :d
            ORDER BY trade_date DESC
            LIMIT 1
            """,
            {"d": requested[:10]},
        )
        if rows and rows[0].get("d"):
            overview_date = str(rows[0]["d"])[:10]
    kline_rows = _read_sql(
        """
        SELECT trade_date AS d
        FROM (
            SELECT trade_date, COUNT(*) AS cnt
            FROM sm_stock_kline
            WHERE k_type = 1 AND adjust_type = 0
              AND trade_date BETWEEN DATE_SUB(:d, INTERVAL 45 DAY) AND :d
            GROUP BY trade_date
        ) t
        WHERE cnt >= 3000
        ORDER BY trade_date DESC
        LIMIT 1
        """,
        {"d": requested[:10]},
    )
    kline_date = str(kline_rows[0]["d"])[:10] if kline_rows and kline_rows[0].get("d") else ""
    resolved = max(overview_date, kline_date)
    if resolved:
        return resolved
    latest_rows = _read_sql(
        """
        SELECT trade_date AS d
        FROM sm_stock_kline
        WHERE k_type = 1 AND adjust_type = 0 AND trade_date <= :d
        ORDER BY trade_date DESC
        LIMIT 1
        """,
        {"d": requested[:10]},
    )
    if latest_rows and latest_rows[0].get("d"):
        return str(latest_rows[0]["d"])[:10]
    return requested[:10]


def _monitor_history_trade_dates(trade_date: str, limit: int = 20) -> list[str]:
    limit = max(1, min(int(limit), 60))
    kline_rows = _read_sql(f"""
        SELECT trade_date
        FROM (
            SELECT trade_date, COUNT(*) AS cnt
            FROM sm_stock_kline
            WHERE k_type = 1 AND adjust_type = 0
              AND trade_date BETWEEN DATE_SUB(:d, INTERVAL 120 DAY) AND :d
            GROUP BY trade_date
            HAVING cnt >= 3000
            ORDER BY trade_date DESC
            LIMIT {limit}
        ) t
        ORDER BY trade_date
    """, {"d": trade_date[:10]})
    kline_result = [str(row.get("trade_date") or "")[:10] for row in kline_rows if row.get("trade_date")]
    if "trade_date" in _table_columns("sm_market_overview_daily"):
        rows = _read_sql(f"""
            SELECT trade_date
            FROM (
                SELECT trade_date
                FROM sm_market_overview_daily
                WHERE total >= 3000 AND trade_date <= :d
                ORDER BY trade_date DESC
                LIMIT {limit}
            ) t
            ORDER BY trade_date
        """, {"d": trade_date[:10]})
        result = [str(row.get("trade_date") or "")[:10] for row in rows if row.get("trade_date")]
        return sorted(set(result + kline_result))[-limit:]
    return sorted(set(kline_result))[-limit:]


def _monitor_overview_map_from_kline(trade_dates: list[str]) -> dict[str, dict]:
    if not trade_dates:
        return {}
    placeholders, params = _sql_in_params(trade_dates, "td")
    rows = _read_sql(f"""
        SELECT trade_date,
               SUM(CASE WHEN change_pct > 0 THEN 1 ELSE 0 END) AS up_cnt,
               SUM(CASE WHEN change_pct < 0 THEN 1 ELSE 0 END) AS down_cnt,
               SUM(CASE WHEN ABS(change_pct) < 1 THEN 1 ELSE 0 END) AS sideline_cnt,
               COUNT(*) AS total,
               COALESCE(SUM(amount), 0) AS total_amount,
               SUM(CASE
                     WHEN (stock_code LIKE '002%%' OR stock_code LIKE '300%%' OR stock_code LIKE '301%%')
                      AND change_pct > 0 THEN 1 ELSE 0
                   END) AS small_up_cnt,
               SUM(CASE
                     WHEN (stock_code LIKE '002%%' OR stock_code LIKE '300%%' OR stock_code LIKE '301%%')
                     THEN 1 ELSE 0
                   END) AS small_total,
               AVG(CASE
                     WHEN (stock_code LIKE '002%%' OR stock_code LIKE '300%%' OR stock_code LIKE '301%%')
                     THEN change_pct
                   END) AS small_avg_chg
        FROM sm_stock_kline
        WHERE k_type = 1 AND adjust_type = 0 AND change_pct IS NOT NULL
          AND trade_date IN ({placeholders})
        GROUP BY trade_date
        ORDER BY trade_date
    """, params)
    return {str(row["trade_date"])[:10]: row for row in rows if row.get("trade_date")}


def _monitor_overview_map(trade_dates: list[str]) -> dict[str, dict]:
    if not trade_dates:
        return {}
    if "trade_date" in _table_columns("sm_market_overview_daily"):
        placeholders, params = _sql_in_params(trade_dates, "mo")
        rows = _read_sql(f"""
            SELECT trade_date,
                   up_cnt,
                   down_cnt,
                   sideline_cnt,
                   total,
                   total_amount,
                   small_up_cnt,
                   small_total,
                   small_avg_chg
            FROM sm_market_overview_daily
            WHERE trade_date IN ({placeholders})
        """, params)
        result = {str(row["trade_date"])[:10]: row for row in rows if row.get("trade_date")}
        missing = [d for d in trade_dates if d not in result]
        if missing:
            result.update(_monitor_overview_map_from_kline(missing))
        return result
    return _monitor_overview_map_from_kline(trade_dates)


def _monitor_qmt_plate_rows(trade_date: str, *, use_current: bool = False) -> list[dict]:
    if not trade_date:
        return []
    live_source = trade_date[:10] == datetime.now(timezone(timedelta(hours=8))).date().isoformat() and use_current
    try:
        if live_source:
            kline_rows = _read_sql("""
                SELECT stock_code, :trade_date AS trade_date, amount, change_pct
                FROM sm_stock_current
            """, {"trade_date": trade_date[:10]})
            if len(kline_rows) < 3000:
                return []
        else:
            kline_rows = _read_sql("""
                SELECT stock_code, trade_date, amount, change_pct
                FROM sm_stock_kline
                WHERE trade_date = :trade_date AND k_type = 1 AND adjust_type = 0
            """, {"trade_date": trade_date})
        plate_rows = _cache_get("monitor_qmt_plate_east_map", ttl_seconds=600)
        if plate_rows is None:
            plate_rows = _read_sql("""
                SELECT stock_code, plate_type, plate_name
                FROM si_stock_plate_east
                WHERE source IN ('qmt', 'gj_big_qmt_inner')
                  AND plate_type IN (:concept_type, :industry_type)
            """, {"concept_type": "\u6982\u5ff5", "industry_type": "\u884c\u4e1a"})
            if plate_rows:
                _cache_set("monitor_qmt_plate_east_map", plate_rows)
    except Exception:
        return []

    if not kline_rows or not plate_rows:
        return []

    kline_df = pd.DataFrame(kline_rows)
    plate_df = pd.DataFrame(plate_rows)
    required_kline = {"stock_code", "trade_date", "amount", "change_pct"}
    required_plate = {"stock_code", "plate_type", "plate_name"}
    if not required_kline.issubset(kline_df.columns) or not required_plate.issubset(plate_df.columns):
        return []

    qmt_type_map = {"\u6982\u5ff5": 1, "\u884c\u4e1a": 3}
    plate_df = plate_df[plate_df["plate_type"].isin(qmt_type_map.keys())].copy()
    if plate_df.empty:
        return []

    kline_df["stock_code"] = kline_df["stock_code"].astype(str)
    plate_df["stock_code"] = plate_df["stock_code"].astype(str)
    merged = kline_df.merge(plate_df, on="stock_code", how="inner")
    if merged.empty:
        return []

    merged["amount"] = pd.to_numeric(merged["amount"], errors="coerce").fillna(0.0)
    merged["change_pct"] = pd.to_numeric(merged["change_pct"], errors="coerce").fillna(0.0)
    merged["plate_name"] = merged["plate_name"].astype(str)
    merged = merged[merged["plate_name"].str.len() > 0].copy()
    if merged.empty:
        return []

    merged["weighted_change"] = merged["amount"] * merged["change_pct"]
    grouped_df = (
        merged.groupby(["trade_date", "plate_type", "plate_name"], dropna=False)
        .agg(
            hot_amount=("amount", "sum"),
            weighted_change=("weighted_change", "sum"),
            avg_change=("change_pct", "mean"),
            stock_count=("stock_code", "nunique"),
        )
        .reset_index()
    )
    grouped_df = grouped_df[grouped_df["stock_count"] >= 2].copy()
    if grouped_df.empty:
        return []

    grouped_df["hot_value"] = (grouped_df["hot_amount"] / 100000000).round(2)
    grouped_df["change_pct"] = grouped_df.apply(
        lambda row: round(
            row["weighted_change"] / row["hot_amount"]
            if float(row["hot_amount"] or 0) > 0
            else row["avg_change"],
            2,
        ),
        axis=1,
    )

    rows: list[dict] = []
    for _, row in grouped_df.iterrows():
        plate_type = qmt_type_map.get(str(row.get("plate_type") or ""))
        if not plate_type:
            continue
        rows.append({
            "snapshot_date": str(row.get("trade_date") or "")[:10],
            "plate_type": int(plate_type),
            "concept_name": str(row.get("plate_name") or ""),
            "hot_value": float(row.get("hot_value") or 0),
            "change_pct": float(row.get("change_pct") or 0),
            "stock_count": int(row.get("stock_count") or 0),
            "data_source": "qmt_current_plate_aggregate" if live_source else "qmt_plate_aggregate",
        })
    rows.sort(key=lambda item: (item["plate_type"], -float(item.get("hot_value") or 0), item.get("concept_name") or ""))
    return rows


def _monitor_hot_rows_map(
    trade_dates: list[str],
    *,
    use_current: bool = False,
) -> dict[tuple[str, int], list[dict]]:
    if not trade_dates:
        return {}
    placeholders, params = _sql_in_params(trade_dates, "hd")
    grouped: dict[tuple[str, int], list[dict]] = {}

    try:
        fallback_rows = _read_sql(f"""
            SELECT snapshot_date, plate_type, concept_name, hot_value, change_pct, 'hot_rank_fallback' AS data_source
            FROM st_hot_concept_ths_daily
            WHERE snapshot_date IN ({placeholders}) AND plate_type IN (1, 2, 3)
            ORDER BY snapshot_date, plate_type, hot_value DESC
        """, params)
    except Exception:
        fallback_rows = []

    for row in fallback_rows:
        snapshot_date = str(row.get("snapshot_date") or "")[:10]
        plate_type = int(row.get("plate_type") or 0)
        grouped.setdefault((snapshot_date, plate_type), []).append(row)

    latest_date = trade_dates[-1]
    qmt_keys: set[tuple[str, int]] = set()
    for row in _monitor_qmt_plate_rows(latest_date, use_current=use_current):
        snapshot_date = str(row.get("snapshot_date") or "")[:10]
        plate_type = int(row.get("plate_type") or 0)
        if snapshot_date and plate_type:
            key = (snapshot_date, plate_type)
            if key not in qmt_keys:
                grouped[key] = []
                qmt_keys.add(key)
            grouped[key].append(row)
    for key, rows in list(grouped.items()):
        rows.sort(key=lambda item: float(item.get("hot_value") or 0), reverse=True)
    return grouped


def _monitor_pick_rows(
    hot_rows_map: dict[tuple[str, int], list[dict]],
    trade_dates: list[str],
    preferred_plate_types: tuple[int, ...],
    limit: int = 10,
) -> list[dict]:
    for trade_date in trade_dates:
        for plate_type in preferred_plate_types:
            rows = hot_rows_map.get((trade_date, plate_type)) or []
            if rows:
                return rows[:limit]
    return []


def _monitor_number(value) -> float | None:
    """Missing evidence must never become a neutral or zero measurement."""
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _monitor_tmt_ratio(industry_rows: list[dict]) -> float | None:
    # Vendor popularity scores and QMT turnover are different measurements.
    # Only the full turnover-ranked industry sample can yield this ratio.
    if not industry_rows or any(
        row.get("data_source") not in {"qmt_plate_aggregate", "qmt_current_plate_aggregate"}
        or _monitor_number(row.get("hot_value")) is None
        or float(row["hot_value"]) < 0
        for row in industry_rows
    ):
        return None
    tmt_children = {
        "电子", "计算机", "通信", "传媒",
        "电子化学品", "半导体", "消费电子", "其他电子", "光学光电子", "元件",
        "软件开发", "IT服务", "计算机设备",
        "通信服务", "通信设备",
        "广告营销", "影视院线", "数字媒体", "游戏", "出版", "电视广播",
    }
    tmt_hot = sum(float(row.get("hot_value") or 0) for row in industry_rows if row.get("concept_name") in tmt_children)
    total_hot = sum(float(row.get("hot_value") or 0) for row in industry_rows)
    if total_hot <= 0:
        return None
    return round(tmt_hot / total_hot * 100, 2)


def _monitor_index_price_map(trade_dates: list[str]) -> dict[str, dict]:
    if not trade_dates:
        return {}
    placeholders, params = _sql_in_params(trade_dates, "idx")
    rows = _read_sql(f"""
        SELECT trade_date, close AS price, change_pct
        FROM sm_index_kline
        WHERE index_code = '000852' AND k_type = 1 AND trade_date IN ({placeholders})
        ORDER BY trade_date
    """, params)
    return {str(row["trade_date"])[:10]: row for row in rows if row.get("trade_date")}


@router.get("/sector/movement")
def sector_movement(group_by: str = Query(default="industry", regex="^(industry|concept|all)$")):
    """板块异动检测 + 龙头识别

    group_by: industry=按行业分组(申万一级), concept=按概念分组, all=同时展示两组
    """
    _ttl = _market_live_cache_ttl()
    _ckey = f"sector_movement_{group_by}"
    cached = _cache_get(_ckey, ttl_seconds=_ttl)
    if cached is not None:
        return cached
    try:
        from collections import defaultdict

        cur_snap = _read_sql("SELECT MAX(snapshot_at) AS sa FROM sm_stock_current WHERE price > 0")
        cur_sa = cur_snap[0].get("sa") if cur_snap else None
        rt_snap = _read_sql("SELECT MAX(snapshot_at) AS sa FROM sm_rt_quote_snapshot")
        rt_sa = rt_snap[0].get("sa") if rt_snap else None
        kline_snap = _read_sql("SELECT MAX(trade_date) AS td FROM sm_market_overview_daily")
        kline_td = str(kline_snap[0].get("td") or "")[:10] if kline_snap else ""

        stock_limit = 1200
        min_abs_change = 0.3
        min_amount = 30_000_000
        has_prev = False
        now_sa = None
        raw: list[dict] = []

        # Prefer freshest source: sm_stock_current > sm_stock_kline > legacy sm_rt_quote_snapshot
        cur_date = str(cur_sa)[:10] if cur_sa else ""
        rt_date = str(rt_sa)[:10] if rt_sa else ""
        if cur_sa and (not rt_sa or str(cur_sa) >= str(rt_sa)) and (not kline_td or cur_date >= kline_td):
            now_sa = cur_sa
            raw = _read_sql("""
                SELECT stock_code, short_name, change_pct AS now_pct, amount AS now_amt
                FROM sm_stock_current
                WHERE snapshot_at >= :cur_start AND snapshot_at <= :cur_end
                  AND price > 0
                  AND (ABS(COALESCE(change_pct, 0)) >= :min_abs_change OR COALESCE(amount, 0) >= :min_amount)
                ORDER BY ABS(COALESCE(change_pct, 0)) DESC, COALESCE(amount, 0) DESC
                LIMIT :stock_limit
            """, {
                "cur_start": f"{cur_date} 00:00:00",
                "cur_end": f"{cur_date} 23:59:59",
                "min_abs_change": min_abs_change,
                "min_amount": min_amount,
                "stock_limit": stock_limit,
            })
            for row in raw:
                row["prev_pct"] = None
        elif kline_td and (not rt_sa or kline_td > rt_date):
            now_sa = kline_td
            raw = _read_sql("""
                SELECT k.stock_code, COALESCE(NULLIF(k.short_name, ''), c.short_name, k.stock_code) AS short_name,
                       k.change_pct AS now_pct, k.amount AS now_amt
                FROM sm_stock_kline k
                LEFT JOIN si_all_code c ON c.stock_code = k.stock_code
                WHERE k.trade_date = :td AND k.k_type = 1 AND k.adjust_type = 0
                  AND (ABS(COALESCE(k.change_pct, 0)) >= :min_abs_change OR COALESCE(k.amount, 0) >= :min_amount)
                ORDER BY ABS(COALESCE(k.change_pct, 0)) DESC, COALESCE(k.amount, 0) DESC
                LIMIT :stock_limit
            """, {"td": kline_td, "min_abs_change": min_abs_change, "min_amount": min_amount, "stock_limit": stock_limit})
            for row in raw:
                row["prev_pct"] = None
        elif rt_sa:
            now_sa = rt_sa
            prev_snap = _read_sql(
                "SELECT MAX(snapshot_at) AS sa FROM sm_rt_quote_snapshot "
                "WHERE snapshot_at <= :t - INTERVAL 2 MINUTE",
                {"t": now_sa},
            )
            has_prev = bool(prev_snap and prev_snap[0].get("sa"))
            prev_sa = prev_snap[0]["sa"] if has_prev else None
            raw = _read_sql("""
                SELECT stock_code, short_name, change_pct AS now_pct, amount AS now_amt
                FROM sm_rt_quote_snapshot
                WHERE snapshot_at = :nsa
                  AND (ABS(COALESCE(change_pct, 0)) >= :min_abs_change OR COALESCE(amount, 0) >= :min_amount)
                ORDER BY ABS(COALESCE(change_pct, 0)) DESC, COALESCE(amount, 0) DESC
                LIMIT :stock_limit
            """, {"nsa": now_sa, "min_abs_change": min_abs_change, "min_amount": min_amount, "stock_limit": stock_limit})
            if has_prev:
                prev_rows = _read_sql("""
                    SELECT stock_code, change_pct AS prev_pct
                    FROM sm_rt_quote_snapshot
                    WHERE snapshot_at = :psa
                """, {"psa": prev_sa})
                prev_pct_map = {str(r["stock_code"]): r.get("prev_pct") for r in prev_rows}
                for row in raw:
                    row["prev_pct"] = prev_pct_map.get(str(row["stock_code"]))
            else:
                for row in raw:
                    row["prev_pct"] = None
        else:
            return {"sectors": [], "error": "无实时数据"}

        codes = [str(r["stock_code"]) for r in raw]
        if not codes:
            return {"sectors": []}

        ph, code_params = _sql_in_params(codes, "mv")
        mapping_source: list[str] = []

        def _load_qmt_plate_map(plate_type: str):
            result_map = defaultdict(set)
            try:
                params = dict(code_params)
                params["pt"] = plate_type
                plate_rows = _read_sql(f"""
                    SELECT stock_code, plate_name
                    FROM si_stock_plate_east
                    WHERE stock_code IN ({ph}) AND plate_type = :pt
                """, params)
                for sr in plate_rows:
                    name = str(sr.get("plate_name") or "").strip()
                    if name:
                        result_map[str(sr["stock_code"])].add(name)
            except Exception:
                return defaultdict(set)
            return result_map

        # 获取概念板块映射
        concept_map = defaultdict(set)
        if group_by in ("concept", "all"):
            concept_map = _load_qmt_plate_map("概念")
            if concept_map:
                mapping_source.append("qmt_concept")
        if group_by in ("concept", "all") and not concept_map:
            try:
                concept_rows = _read_sql(f"""
                    SELECT stock_code, name AS plate_name
                    FROM si_stock_concept_map
                    WHERE stock_code IN ({ph})
                """, code_params)
                for sr in concept_rows:
                    concept_map[str(sr["stock_code"])].add(str(sr["plate_name"]))
            except Exception as exc:
                _record_fallback('sector_movement:7179', exc)

        # 获取行业板块映射（申万一级行业）
        industry_map = defaultdict(set)
        if group_by in ("industry", "all"):
            industry_map = _load_qmt_plate_map("行业")
            if industry_map:
                mapping_source.append("qmt_industry")
        if group_by in ("industry", "all") and not industry_map:
            try:
                industry_rows = _read_sql(f"""
                    SELECT stock_code, industry_name
                    FROM si_industry_sw
                    WHERE stock_code IN ({ph}) AND industry_type = '申万一级'
                """, code_params)
                for sr in industry_rows:
                    name = str(sr["industry_name"] or "").strip()
                    if name:
                        industry_map[str(sr["stock_code"])].add(name)
            except Exception as exc:
                _record_fallback('sector_movement:7199', exc)

        code_data = {}
        for r in raw:
            sc = str(r["stock_code"])
            now_p = float(r["now_pct"] or 0)
            prev_p = float(r["prev_pct"] or 0) if r.get("prev_pct") is not None else now_p
            code_data[sc] = {
                "code": sc,
                "name": str(r["short_name"] or sc),
                "change_pct": now_p,
                "momentum": round(now_p - prev_p, 2),
                "amount": float(r["now_amt"] or 0),
            }

        def _build_sector_list(groups_map):
            """从分组映射构建板块列表"""
            groups = defaultdict(list)
            for sc, plates in groups_map.items():
                if sc not in code_data:
                    continue
                for pn in plates:
                    groups[pn].append(code_data[sc])

            sector_list = []
            for sector, stocks in groups.items():
                if len(stocks) < 2:  # 过滤成分股太少的板块
                    continue
                # 龙头识别：按 成交额 * abs(动量) 综合排序
                stocks.sort(key=lambda s: s["amount"] * max(abs(s["momentum"]), 0.1), reverse=True)
                avg_chg = round(sum(s["change_pct"] for s in stocks) / len(stocks), 2)
                up = sum(1 for s in stocks if s["change_pct"] > 0)
                dn = sum(1 for s in stocks if s["change_pct"] < 0)
                leader = stocks[0] if stocks else None
                sector_list.append({
                    "name": sector,
                    "avg_change": avg_chg,
                    "stock_count": len(stocks),
                    "up_count": up,
                    "down_count": dn,
                    "leader": leader,
                    "top_movers": stocks[:10],
                })

            sector_list.sort(key=lambda s: abs(s["avg_change"]), reverse=True)
            return sector_list

        result = {
            "snapshot_time": str(now_sa),
            "has_momentum": has_prev,
            "group_by": group_by,
            "mapping_source": mapping_source or ["fallback"],
        }

        if group_by == "all":
            result["industry_sectors"] = _build_sector_list(industry_map)
            result["concept_sectors"] = _build_sector_list(concept_map)
            result["sectors"] = result["industry_sectors"]  # 默认展示行业
        elif group_by == "industry":
            result["sectors"] = _build_sector_list(industry_map)
        else:
            result["sectors"] = _build_sector_list(concept_map)

        _cache_set(_ckey, result)
        return result
    except Exception as e:
        return {"sectors": [], "error": str(e)}


@router.get("/monitor/data")
def monitor_data(date: str = Query(default_factory=lambda: datetime.now(timezone(timedelta(hours=8))).date().isoformat())):
    """Read market observations with explicit dates, units and missing evidence."""
    now_dt = datetime.now(timezone(timedelta(hours=8))).replace(tzinfo=None)
    requested_date = str(date or "").strip() or now_dt.strftime("%Y-%m-%d")
    try:
        if datetime.strptime(requested_date, "%Y-%m-%d").strftime("%Y-%m-%d") != requested_date:
            raise ValueError("non-canonical date")
    except ValueError:
        return {"status": "unavailable", "error": "invalid_date", "message": "请选择有效的 YYYY-MM-DD 日期。"}
    _ttl = _market_live_cache_ttl()
    _ckey = f"monitor_data_{requested_date}"
    cached = _cache_get(_ckey, ttl_seconds=_ttl)
    if cached is not None:
        return cached
    try:
        today_text = now_dt.strftime("%Y-%m-%d")
        requests_today = requested_date[:10] == today_text
        today_is_trading_day = requests_today and _portfolio_is_trading_day(now_dt.date())
        clock_minute = now_dt.hour * 60 + now_dt.minute
        wants_realtime = today_is_trading_day and (
            9 * 60 + 25 <= clock_minute <= 11 * 60 + 30
            or 13 * 60 <= clock_minute < 15 * 60
        )
        is_lunch_pause = today_is_trading_day and 11 * 60 + 30 < clock_minute < 13 * 60
        allow_session_snapshot = (
            today_is_trading_day
            and (is_lunch_pause or (now_dt.hour, now_dt.minute) >= (15, 0))
        )
        current_overview = (
            _get_realtime_overview(allow_close=allow_session_snapshot)
            if wants_realtime or allow_session_snapshot
            else None
        )
        resolved_trade_date = _monitor_resolve_trade_date(requested_date)
        daily_history_dates = _monitor_history_trade_dates(resolved_trade_date, limit=20)

        if current_overview:
            # Daily bars may not exist until after the close.  A valid live
            # full-market snapshot is today's point, not yesterday relabelled.
            trade_date = today_text
            daily_history_dates = [item for item in daily_history_dates if item < trade_date]
            history_trade_dates = (daily_history_dates + [trade_date])[-20:]
            overview_map = _monitor_overview_map(daily_history_dates)
            prev_date = daily_history_dates[-1] if daily_history_dates else None
            cur = current_overview
            is_realtime = wants_realtime
        else:
            trade_date = resolved_trade_date
            history_trade_dates = daily_history_dates
            if not history_trade_dates:
                return {"status": "unavailable", "error": "market_data_unavailable", "message": "所选日期没有可验证的交易数据。", "requested_date": requested_date}
            overview_map = _monitor_overview_map(history_trade_dates)
            cur = overview_map.get(trade_date)
            if not cur or int(cur.get("total") or 0) <= 0:
                return {"status": "unavailable", "error": "market_data_unavailable", "message": f"交易日 {trade_date} 无数据。", "requested_date": requested_date}
            prev_date = history_trade_dates[-2] if len(history_trade_dates) >= 2 else None
            is_realtime = False

        counts = [_monitor_number(cur.get(key)) for key in ("up_cnt", "down_cnt", "sideline_cnt", "total")]
        if any(value is None or value < 0 or not value.is_integer() for value in counts):
            return {"status": "unavailable", "error": "market_counts_unavailable", "message": "涨跌家数缺失，暂不能判断市场广度。", "requested_date": requested_date}
        up_cnt, down_cnt, sideline_cnt, total = (int(value) for value in counts)
        if total <= 0 or up_cnt + down_cnt > total or sideline_cnt > total:
            return {"status": "unavailable", "error": "market_counts_invalid", "message": "涨跌统计口径不一致，暂不能判断市场广度。", "requested_date": requested_date}
        flat_cnt = max(0, total - up_cnt - down_cnt)
        total_amount = _monitor_number(cur.get("total_amount"))
        sideline_ratio = round(sideline_cnt / total * 100, 2)
        market_heat = round(up_cnt / total * 1000, 0)
        small_total = int(cur.get("small_total") or 0)
        small_up = _monitor_number(cur.get("small_up_cnt"))
        board_heat = round(small_up / small_total * 1000, 0) if small_total > 0 and small_up is not None and 0 <= small_up <= small_total else None
        board_change = _monitor_number(cur.get("small_avg_chg")) if small_total > 0 else None

        prev_heat = None
        if prev_date:
            prev_overview = overview_map.get(prev_date)
            if prev_overview:
                prev_up = _monitor_number(prev_overview.get("up_cnt"))
                prev_total = _monitor_number(prev_overview.get("total"))
                if prev_up is not None and prev_total is not None and prev_total > 0 and 0 <= prev_up <= prev_total:
                    prev_heat = round(prev_up / prev_total * 1000, 0)

        heat_change = round((market_heat - prev_heat) / prev_heat * 100, 2) if prev_heat is not None and prev_heat > 0 else None
        breadth_change_pp = round((market_heat - prev_heat) / 10, 2) if prev_heat is not None else None

        hot_rows_map = _monitor_hot_rows_map(
            history_trade_dates,
            use_current=bool(current_overview),
        )
        current_hot_dates = [trade_date]
        industry_rows = _monitor_pick_rows(hot_rows_map, current_hot_dates, (3, 2), limit=10)
        concept_rows = _monitor_pick_rows(hot_rows_map, current_hot_dates, (1,), limit=10)
        all_industry_rows = _monitor_pick_rows(hot_rows_map, current_hot_dates, (3, 2), limit=10000)
        tmt_ratio = _monitor_tmt_ratio(all_industry_rows)

        index_price_map = _monitor_index_price_map(history_trade_dates)
        index_row = index_price_map.get(trade_date) or {}
        csi1000_price = _monitor_number(index_row.get("price"))
        csi1000_change = _monitor_number(index_row.get("change_pct"))
        index_data_time = trade_date if csi1000_price is not None else None
        index_source = "sm_index_kline" if csi1000_price is not None else None
        index_status = "close" if csi1000_price is not None else "unavailable"
        if current_overview and (trade_date == today_text or csi1000_price is None):
            try:
                current_index_rows = _read_sql(
                    "SELECT price, change_pct, snapshot_at FROM sm_index_current WHERE index_code = '000852' LIMIT 1"
                )
                if current_index_rows and current_index_rows[0].get("price") is not None:
                    current_index = current_index_rows[0]
                    snapshot_date = str(current_index.get("snapshot_at") or "")[:10]
                    if snapshot_date == trade_date:
                        observed_index_time = str(current_index.get("snapshot_at"))[:19]
                        try:
                            observed_at = datetime.strptime(observed_index_time, "%Y-%m-%d %H:%M:%S")
                            index_age = (now_dt - observed_at).total_seconds()
                        except ValueError:
                            index_age = None
                        if index_age is not None and index_age >= 0:
                            snapshot_status = "stale"
                            if is_realtime and index_age <= 90:
                                snapshot_status = "realtime"
                            elif is_lunch_pause and (observed_at.hour, observed_at.minute) >= (11, 30):
                                snapshot_status = "paused"
                            elif not is_realtime and not is_lunch_pause and (observed_at.hour, observed_at.minute) >= (15, 0):
                                snapshot_status = "close"
                            if snapshot_status != "stale" or csi1000_price is None:
                                csi1000_price = _monitor_number(current_index.get("price"))
                                csi1000_change = _monitor_number(current_index.get("change_pct"))
                                index_data_time = observed_index_time
                                index_source = "sm_index_current"
                                index_status = snapshot_status
            except Exception as exc:
                _record_fallback('monitor_data:7338', exc)

        history_dates = []
        history_heat = []
        history_amount = []
        history_sideline = []
        history_tmt = []
        history_board_heat = []
        history_index_price = []

        for history_date in history_trade_dates:
            history_row = cur if history_date == trade_date else (overview_map.get(history_date) or {})
            history_dates.append(history_date[-5:])
            history_index_price.append(csi1000_price if history_date == trade_date else _monitor_number((index_price_map.get(history_date) or {}).get("price")))
            day_total = _monitor_number(history_row.get("total"))
            day_up = _monitor_number(history_row.get("up_cnt"))
            if day_total is not None and day_total > 0 and day_up is not None and 0 <= day_up <= day_total:
                h = round(day_up / day_total * 1000, 0)
                history_heat.append(h)
                day_amount = _monitor_number(history_row.get("total_amount"))
                history_amount.append(round(day_amount / 1e8, 2) if day_amount is not None else None)
                day_sideline = _monitor_number(history_row.get("sideline_cnt"))
                history_sideline.append(round(day_sideline / day_total * 100, 2) if day_sideline is not None and 0 <= day_sideline <= day_total else None)
                history_tmt.append(_monitor_tmt_ratio(_monitor_pick_rows(hot_rows_map, [history_date], (3, 2), limit=10000)))
                small_day_total = int(history_row.get("small_total") or 0)
                small_day_up = _monitor_number(history_row.get("small_up_cnt"))
                history_board_heat.append(
                    round(small_day_up / small_day_total * 1000, 0)
                    if small_day_total > 0 and small_day_up is not None and 0 <= small_day_up <= small_day_total else None
                )
            else:
                history_heat.append(None)
                history_amount.append(None)
                history_sideline.append(None)
                history_tmt.append(None)
                history_board_heat.append(None)

        def calc_percentile(current, historical):
            valid = [h for h in historical if _monitor_number(h) is not None]
            if not valid:
                return None
            below = sum(1 for h in valid if h < current)
            equal = sum(1 for h in valid if h == current)
            return round((below + equal / 2) / len(valid) * 100, 0)

        comparison_heat = history_heat[:-1]
        heat_percentile = calc_percentile(market_heat, comparison_heat)

        heat_status = "上涨少于四成" if market_heat < 400 else "上涨多于六成" if market_heat > 600 else "涨跌相对均衡"

        def plate_payload(rows):
            result = []
            for r in rows[:10]:
                turnover = r.get("data_source") in {"qmt_plate_aggregate", "qmt_current_plate_aggregate"}
                heat = _monitor_number(r.get("hot_value"))
                change = _monitor_number(r.get("change_pct"))
                result.append({
                    "name": r.get("concept_name", ""),
                    "heat": round(heat, 2) if heat is not None else None,
                    "heat_metric": "turnover" if turnover else "provider_popularity",
                    "heat_unit": "亿元" if turnover else "来源热度分",
                    "change": round(change, 2) if change is not None else None,
                    "change_method": "成交额加权成分股均涨跌" if turnover else "来源板块涨跌幅",
                    "membership_basis": "当前板块映射重建，不代表历史时点成分" if r.get("data_source") == "qmt_plate_aggregate" else "当前板块映射" if turnover else "来源板块口径",
                    "trade_date": str(r.get("snapshot_date") or trade_date)[:10],
                    "data_source": r.get("data_source") or "",
                })
            return result

        top_industries = plate_payload(industry_rows)

        data_time = str(cur.get("data_time") or trade_date)[:19]
        data_source = str(cur.get("data_source") or "daily_close")
        freshness_status = "close" if trade_date == requested_date[:10] else "fallback"
        if current_overview:
            freshness_status = "stale"
            try:
                observed_at = datetime.strptime(data_time, "%Y-%m-%d %H:%M:%S")
                age_seconds = (now_dt - observed_at).total_seconds()
                if age_seconds >= 0 and observed_at.date() == now_dt.date():
                    if wants_realtime and age_seconds <= 90:
                        freshness_status = "realtime"
                    elif is_lunch_pause and (observed_at.hour, observed_at.minute) >= (11, 30):
                        freshness_status = "paused"
                    elif clock_minute >= 15 * 60 and (observed_at.hour, observed_at.minute) >= (15, 0):
                        freshness_status = "close"
            except ValueError:
                pass
            is_realtime = freshness_status == "realtime"

        _result = {
            "status": "available",
            "trade_date": trade_date,
            "requested_date": requested_date[:10],
            "update_time": now_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "timezone": "Asia/Shanghai",
            "data_time": data_time,
            "data_source": data_source,
            "freshness_status": freshness_status,
            "is_realtime": is_realtime,
            "total_count": total,
            "coverage": _monitor_number(cur.get("coverage")),
            "sample_scope": "具有有效涨跌幅的股票样本；历史完整市场覆盖率未提供" if not current_overview else "已验证行情批次中的有效涨跌幅样本",
            "up_count": up_cnt,
            "down_count": down_cnt,
            "flat_count": flat_cnt,
            "sideline_count": sideline_cnt,
            "market_heat": market_heat,
            "heat_change": heat_change,
            "breadth_ratio": round(up_cnt / total * 100, 2),
            "breadth_change_pp": breadth_change_pp,
            "comparison_trade_date": prev_date,
            "heat_metric": "上涨家数 / 有效样本数 × 1000；不代表投资者情绪或未来收益",
            "heat_percentile": heat_percentile,
            "heat_percentile_sample_count": sum(value is not None for value in comparison_heat),
            "heat_percentile_method": "此前最多19个有数据交易日的中位秩；不含当日",
            "heat_status": heat_status,
            "total_amount": total_amount,
            "amount_display": f"{total_amount / 1e8:.0f}亿" if total_amount is not None else "-",
            "sideline_ratio": sideline_ratio,
            "tmt_ratio": tmt_ratio,
            "tmt_ratio_label": "TMT占已映射行业成交额样本的比例；非全市场资金流向",
            "csi1000": {
                "code": "000852", "name": "中证1000",
                "price": csi1000_price,
                "change": csi1000_change,
                "trade_date": trade_date if csi1000_price is not None else None,
                "data_time": index_data_time,
                "data_source": index_source,
                "status": index_status,
            },
            "board_sample": {
                "scope": "002 / 300 / 301 代码样本，不是中证1000成分股",
                "heat": board_heat,
                "change": board_change,
                "count": small_total,
            },
            "top_industries": top_industries,
            "concept_rows": plate_payload(concept_rows),
            "history": {
                "dates": history_dates,
                "trade_dates": history_trade_dates,
                "heat": history_heat,
                "amount": history_amount,
                "sideline": history_sideline,
                "tmt_ratio": history_tmt,
                "board_sample_heat": history_board_heat,
                "csi1000_price": history_index_price,
            },
            "analysis": {
                "market_temp": f"上涨 {up_cnt} / {total} 家，占比 {up_cnt / total * 100:.2f}%。" + (f"较前一有数据交易日变化 {breadth_change_pp:+.2f} 个百分点。" if breadth_change_pp is not None else "缺少前日可比数据。") + (f"历史广度分位 P{heat_percentile:.0f}。" if heat_percentile is not None else "历史分位样本不足。"),
                "industry_focus": f"热门行业：{', '.join(r['name'] for r in top_industries[:5])}" if top_industries else "暂无行业数据",
                "style_judge": (f"中证1000 {csi1000_price:.2f} 点" if csi1000_price is not None else "中证1000行情缺失") + (f"，指数涨跌 {csi1000_change:+.2f}%" if csi1000_change is not None else "；指数涨跌幅缺失"),
                "capital_flow": f"涨跌幅绝对值小于1%的个股占比 {sideline_ratio:.2f}%；该指标不能代表观望资金。" + (f"TMT行业成交额样本占比 {tmt_ratio:.2f}%。" if tmt_ratio is not None else "TMT成交额口径数据不足。"),
                "signal": "市场广度仅描述当日涨跌分布。行业机会需另行验证成交额、持续性和回撤，不能由广度单独推断。",
            },
        }
        _cache_set(_ckey, _result)
        return _result
    except Exception as e:
        logger.warning("Market monitor unavailable: exception_type=%s", type(e).__name__)
        return {"status": "unavailable", "error": "market_monitor_unavailable", "message": "市场观察暂时不可用，请稍后重试。", "requested_date": requested_date}


@router.get("/hot-data/command-monitor")
def command_monitor_data(date: str = Query(default_factory=lambda: datetime.now(timezone(timedelta(hours=8))).date().isoformat())):
    """Fallback market monitor payload for the command dashboard."""
    return monitor_data(date)


@router.post("/strategy/picks/sync")
def strategy_picks_sync(body: dict):
    """接收聚宽策略选股结果（从聚宽调用）"""
    try:
        strategy_name = body.get("strategy_name")
        picks = body.get("picks", [])
        pick_date = body.get("pick_date", datetime.now().strftime("%Y-%m-%d"))
        description = body.get("description", "")

        if not strategy_name or not picks:
            return {"error": "strategy_name 和 picks 不能为空"}

        engine = get_engine()
        with engine.connect() as conn:
            conn.execute(
                text("DELETE FROM jq_strategy_picks WHERE strategy_name = :s AND pick_date = :d"),
                {"s": strategy_name, "d": pick_date},
            )

            for p in picks:
                code = str(p.get("stock_code", "")).strip().zfill(6)
                if not code or len(code) != 6:
                    continue
                conn.execute(
                    text("""
                        INSERT INTO jq_strategy_picks (
                            strategy_name, stock_code, short_name, score, reason,
                            pick_date, created_at
                        )
                        VALUES (:s, :c, :n, :sc, :r, :d, NOW())
                    """),
                    {
                        "s": strategy_name,
                        "c": code,
                        "n": p.get("short_name", ""),
                        "sc": p.get("score"),
                        "r": p.get("reason", ""),
                        "d": pick_date,
                    },
                )

            conn.execute(
                text("""
                    INSERT INTO jq_strategy_meta (
                        strategy_name, description, last_run_date,
                        created_at, updated_at
                    )
                    VALUES (:s, :desc, :d, NOW(), NOW())
                    ON DUPLICATE KEY UPDATE
                        last_run_date = :d,
                        description = IF(:desc != '', :desc, description),
                        updated_at = NOW()
                """),
                {"s": strategy_name, "desc": description, "d": pick_date},
            )
            conn.commit()

        return {"success": True, "count": len(picks), "strategy": strategy_name, "date": pick_date}
    except Exception as e:
        return {"error": str(e)}


@router.get("/strategy/picks/list")
def strategy_picks_list():
    """获取所有策略列表"""
    try:
        rows = _read_sql("""
            SELECT sm.*, 
                   (SELECT COUNT(*) FROM jq_strategy_picks jp WHERE jp.strategy_name = sm.strategy_name AND jp.pick_date = sm.last_run_date) AS last_count
            FROM jq_strategy_meta sm
            ORDER BY sm.updated_at DESC
        """)
        return {"strategies": rows}
    except Exception as e:
        return {"strategies": [], "error": str(e)}


@router.get("/strategy/picks/data")
def strategy_picks_data(
    strategy_name: str = Query(default=None),
    date: str = Query(default=None),
):
    """获取策略选股结果"""
    try:
        if not strategy_name:
            rows = _read_sql("SELECT DISTINCT strategy_name FROM jq_strategy_picks ORDER BY strategy_name")
            if not rows:
                return {"picks": [], "error": "暂无策略数据"}
            strategy_name = str(rows[0]["strategy_name"])

        if not date:
            rows = _read_sql(
                "SELECT MAX(pick_date) AS d FROM jq_strategy_picks WHERE strategy_name = :s",
                {"s": strategy_name},
            )
            date = str(rows[0]["d"])[:10] if rows and rows[0].get("d") else datetime.now().strftime("%Y-%m-%d")

        picks = _read_sql(
            "SELECT stock_code, short_name, score, reason, pick_date FROM jq_strategy_picks WHERE strategy_name = :s AND pick_date = :d ORDER BY score DESC",
            {"s": strategy_name, "d": date},
        )

        codes = [str(p["stock_code"]).zfill(6) for p in picks]
        rt_map = _portfolio_fetch_live_quotes(codes)

        result = []
        for p in picks:
            code = str(p["stock_code"]).zfill(6)
            name = str(p.get("short_name") or code)
            rt = rt_map.get(code, {})
            result.append({
                "stock_code": code,
                "short_name": rt.get("short_name") or name,
                "score": p.get("score"),
                "reason": p.get("reason", ""),
                "price": rt.get("price"),
                "change_pct": rt.get("change_pct"),
                "change_amt": rt.get("change_amt"),
                "amount": rt.get("amount"),
                "turnover_rate": rt.get("turnover_rate"),
            })

        return {
            "strategy_name": strategy_name,
            "date": date,
            "picks": result,
        }
    except Exception as e:
        return {"picks": [], "error": str(e)}


@router.post("/monitor/sync-realtime")
def sync_realtime_data():
    """Compatibility endpoint for the one scheduler-owned quote task."""
    try:
        contract = _REALTIME_REFRESH_TASK_CONTRACTS["snapshot"]
        result = _launch_registered_scheduler_task(
            task_type=str(contract["task_type"]),
            expected_script_path=str(contract["script_path"]),
            script_args_override=str(contract["script_args"]),
        )
        return {
            **result,
            "success": bool(result.get("accepted")),
            "synced": None,
            "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "message": (
                f"全市场行情任务已提交后台执行（{result.get('job_id')}）"
                if result.get("accepted")
                else str(result.get("error") or result.get("status") or "error")
            ),
        }
    except Exception as e:
        return {
            "accepted": False,
            "success": False,
            "status": "error",
            "job_id": "",
            "error": str(e)[:200],
        }


# ═══════════════════════════════════════════
# AI 推荐买入股票
# ═══════════════════════════════════════════

def _recommendation_theme_coverage(rows: list[dict], trade_date: str) -> dict:
    """Attach the full catalyst pool to the stock-level recommendation result.

    Theme coverage and stock admission are intentionally separate: a valid
    theme remains visible even when no stock passes the trading gate.
    """
    try:
        from biz.research_radar.radar import build_research_radar

        radar = build_research_radar(get_engine(), trade_date or None)
    except Exception as exc:
        return {
            "theme_overview": [],
            "theme_coverage": {
                "scanned_theme_count": 0,
                "active_theme_count": 0,
                "represented_theme_count": 0,
                "unrepresented_active_theme_count": 0,
                "error": str(exc),
            },
            "unclassified_catalysts": [],
            "theme_scan_dimensions": [],
            "theme_radar_version": "",
        }

    def _norm(value) -> str:
        return re.sub(r"\s+", "", str(value or "")).lower()

    theme_overview = []
    represented_theme_ids: set[str] = set()
    active_theme_ids: set[str] = set()
    for row in rows:
        row["research_themes"] = []

    for theme in radar.get("themes", []):
        theme_id = str(theme.get("id") or "")
        stock_codes = {
            str(stock.get("code") or "").zfill(6)
            for stock in theme.get("stocks", [])
            if stock.get("code")
        }
        keywords = [_norm(keyword) for keyword in theme.get("keywords", []) if keyword]
        matched_rows = []
        for row in rows:
            code = str(row.get("stock_code") or "").zfill(6)
            evidence_text = _norm(
                " ".join(
                    str(row.get(field) or "")
                    for field in (
                        "reason",
                        "recommend_reason",
                        "signal_reason",
                        "sector_gate_reason",
                        "sources",
                    )
                )
            )
            if code not in stock_codes and not any(keyword in evidence_text for keyword in keywords):
                continue
            matched_rows.append(row)
            row["research_themes"].append(
                {
                    "id": theme_id,
                    "name": theme.get("name"),
                    "score": theme.get("score"),
                    "rank_tier": theme.get("rank_tier"),
                    "status": theme.get("status"),
                }
            )

        if matched_rows:
            represented_theme_ids.add(theme_id)
        if theme.get("active"):
            active_theme_ids.add(theme_id)
        if theme.get("status") == "逻辑转弱":
            coverage_status = "逻辑转弱，仅作风险观察"
        elif matched_rows:
            coverage_status = f"已有 {len(matched_rows)} 只推荐候选"
        elif theme.get("active"):
            coverage_status = "主题成立，暂无股票通过门禁"
        else:
            coverage_status = "常规观察，等待新催化"

        theme_overview.append(
            {
                "rank": theme.get("rank"),
                "id": theme_id,
                "name": theme.get("name"),
                "category": theme.get("category"),
                "score": theme.get("score"),
                "rank_tier": theme.get("rank_tier"),
                "status": theme.get("status"),
                "active": bool(theme.get("active")),
                "trend": theme.get("trend"),
                "logic": theme.get("logic"),
                "verification": theme.get("verification"),
                "risk": theme.get("risk"),
                "trigger_labels": theme.get("trigger_labels") or [],
                "catalysts": [
                    {
                        "title": item.get("title"),
                        "source": item.get("source"),
                        "publish_time": item.get("publish_time"),
                        "direction": item.get("direction"),
                    }
                    for item in (theme.get("news_hits") or [])[:5]
                ],
                "market_hits": (theme.get("market_hits") or [])[:4],
                "stocks": (theme.get("stocks") or [])[:6],
                "candidate_count": len(matched_rows),
                "candidate_codes": [
                    str(row.get("stock_code") or "").zfill(6)
                    for row in matched_rows
                ],
                "candidate_names": [
                    str(row.get("short_name") or row.get("stock_code") or "")
                    for row in matched_rows
                ],
                "coverage_status": coverage_status,
            }
        )

    summary = dict(radar.get("coverage_summary") or {})
    summary.update(
        {
            "represented_theme_count": len(represented_theme_ids),
            "unrepresented_active_theme_count": len(active_theme_ids - represented_theme_ids),
            "radar_trade_date": radar.get("trade_date"),
            "radar_cutoff_at": radar.get("cutoff_at"),
        }
    )
    return {
        "theme_overview": theme_overview,
        "theme_coverage": summary,
        "unclassified_catalysts": radar.get("unclassified_catalysts") or [],
        "theme_scan_dimensions": radar.get("scan_dimensions") or [],
        "theme_radar_version": radar.get("version") or "",
    }


def _overlay_current_recommendation_event_risk(
    rows: list[dict],
    *,
    cutoff: datetime | None = None,
) -> dict[str, object]:
    """Fail closed against official PIT events discovered after publication."""

    from server.common.pit_facts import PIT_AVAILABLE, load_event_facts
    from server.engine.event_risk_engine import EventRiskEngine

    observed = cutoff or datetime.now(timezone(timedelta(hours=8))).replace(
        tzinfo=None
    )
    codes = sorted({
        str(row.get("stock_code") or "").strip().zfill(6)
        for row in rows
        if str(row.get("stock_code") or "").strip()
    })
    if not codes:
        return {
            "status": "AVAILABLE",
            "evaluated_at": observed.isoformat(),
            "candidate_count": 0,
            "available_count": 0,
            "blocked_count": 0,
        }
    try:
        from time import monotonic as _monotonic

        batch = load_event_facts(
            get_engine(),
            codes=codes,
            decision_at=observed,
            fact_cutoff_at=observed,
            start_date=observed.date() - timedelta(days=3),
            end_date=observed.date(),
            require_qmt_complete_batch=False,
            read_deadline=_monotonic() + 3.5,
        )
    except Exception as exc:
        for row in rows:
            row.update({
                "current_event_risk_status": "DATA_BLOCKED",
                "current_event_risk_level": "UNKNOWN",
                "current_event_risk_reason": (
                    f"PIT_EVENT_OVERLAY_UNAVAILABLE:{type(exc).__name__}"
                ),
                "recommend_status": "BLOCK",
                "chase_risk_status": "DATA_BLOCKED",
                "ordinary_buy_eligible": 0,
            })
        return {
            "status": "DATA_BLOCKED",
            "evaluated_at": observed.isoformat(),
            "candidate_count": len(codes),
            "available_count": 0,
            "blocked_count": len(codes),
            "reason": f"PIT_EVENT_OVERLAY_UNAVAILABLE:{type(exc).__name__}",
        }

    evaluator = EventRiskEngine()
    available_count = 0
    blocked_count = 0
    high_count = 0
    critical_count = 0
    for row in rows:
        code = str(row.get("stock_code") or "").strip().zfill(6)
        status = batch.status_for(code)
        facts = list(batch.facts.get(code) or [])
        if status != PIT_AVAILABLE:
            blocked_count += 1
            row.update({
                "current_event_risk_status": "DATA_BLOCKED",
                "current_event_risk_level": "UNKNOWN",
                "current_event_risk_reason": batch.reason_for(code)
                or "PIT_EVENT_COVERAGE_UNPROVEN",
                "current_event_risk_manifest_hash": batch.manifest_hash,
                "recommend_status": "BLOCK",
                "chase_risk_status": "DATA_BLOCKED",
                "ordinary_buy_eligible": 0,
            })
            continue
        available_count += 1
        risk = evaluator.analyze({
            "analysis_date": observed.date().isoformat(),
            "news": {"notices": facts, "news": []},
        })
        level = str(risk.get("event_risk_level") or "LOW").upper()
        row.update({
            "current_event_risk_status": "AVAILABLE",
            "current_event_risk_level": level,
            "current_event_risk_reason": batch.reason_for(code) or "",
            "current_event_risk_manifest_hash": batch.manifest_hash,
            "current_event_risk_events": risk.get("triggered_events") or [],
            "current_event_revision_ids": [
                str(item.get("event_revision_id") or "") for item in facts
            ],
        })
        if level == "CRITICAL":
            critical_count += 1
            row.update({
                "event_risk_level": "CRITICAL",
                "recommend_status": "BLOCK",
                "signal_status": "BLOCK",
                "chase_risk_status": "BLOCK",
                "ordinary_buy_eligible": 0,
                "recommend_reason": "最新官方公告触发重大风险，当前候选已阻断",
            })
        elif level == "HIGH":
            high_count += 1
            row.update({
                "event_risk_level": "HIGH",
                "recommend_status": "SUSPENDED",
                "signal_status": "WATCH",
                "chase_risk_status": "BLOCK",
                "ordinary_buy_eligible": 0,
                "recommend_reason": "最新官方公告触发高风险，当前候选已暂停",
            })
    return {
        "status": "AVAILABLE" if blocked_count == 0 else "PARTIAL_BLOCKED",
        "evaluated_at": observed.isoformat(),
        "candidate_count": len(codes),
        "available_count": available_count,
        "blocked_count": blocked_count,
        "high_count": high_count,
        "critical_count": critical_count,
        "manifest_hash": batch.manifest_hash,
    }


def _recommended_stocks_v2(
    trade_date: str,
    strategy: str = "",
    signal_status: str = "",
    start_date: str = "",
    end_date: str = "",
    allow_previous_snapshot: bool = False,
    expected_run_uid: str = "",
    expected_build_sha: str = "",
    expected_pool_sha256: str = "",
):
    columns = _table_columns("st_recommended_stocks")
    strategy = (strategy or "").strip()
    signal_status = (signal_status or "").strip().upper()

    select_cols = [
        _select_col(columns, "stock_code", "''"),
        _select_col(columns, "short_name", "''"),
        _select_col(columns, "ai_score", "0"),
        _select_col(columns, "fundamental", "0"),
        _select_col(columns, "capital_score", "0"),
        _select_col(columns, "valuation", "0"),
        _select_col(columns, "technical", "0"),
        _select_col(columns, "reason", "''"),
        _select_col(columns, "sources", "''"),
        _select_col(columns, "pick_date", "NULL"),
        _select_col(columns, "long_term_score", "0"),
        _select_col(columns, "short_term_score", "0"),
        _select_col(columns, "recommend_status", "'BLOCK'"),
        _select_col(columns, "recommend_reason", "''"),
        _select_col(columns, "chase_risk_status", "'DATA_BLOCKED'"),
        _select_col(columns, "ordinary_buy_eligible", "0"),
        _select_col(columns, "event_risk_level", "'LOW'"),
        _select_col(columns, "sentiment_score", "0"),
        _select_col(columns, "market_mood_score", "0"),
        _select_col(columns, "event_score", "0"),
        _select_col(columns, "ultra_short_score", "0"),
        _select_col(columns, "swing_score", "0"),
        _select_col(columns, "primary_strategy", "''"),
        _select_col(columns, "strategy_profile", "''"),
        _select_col(columns, "suitable_strategies", "'[]'"),
        _select_col(columns, "signal_status", "'WATCH'"),
        _select_col(columns, "signal_reason", "''"),
        _select_col(columns, "investment_rating", "'中性'"),
        _select_col(columns, "rating_reason", "''"),
        _select_col(columns, "entry_price_low", "NULL"),
        _select_col(columns, "entry_price_high", "NULL"),
        _select_col(columns, "stop_loss_price", "NULL"),
        _select_col(columns, "take_profit_1", "NULL"),
        _select_col(columns, "take_profit_2", "NULL"),
        _select_col(columns, "position_weight", "NULL"),
        _select_col(columns, "max_holding_days", "NULL"),
        _select_col(columns, "entry_conditions_json", "'[]'"),
        _select_col(columns, "sell_rules_json", "'[]'"),
        _select_col(columns, "invalidation_reason", "''"),
        _select_col(columns, "quality_score", "0"),
        _select_col(columns, "entry_score", "0"),
        _select_col(columns, "final_trade_score", "0"),
        _select_col(columns, "expected_return_score", "0"),
        _select_col(columns, "expected_return_pct", "0"),
        _select_col(columns, "risk_reward_ratio", "0"),
        _select_col(columns, "resistance_price", "NULL"),
        _select_col(columns, "sector_gate_status", "'WATCH'"),
        _select_col(columns, "sector_gate_reason", "''"),
        _select_col(columns, "sector_flow_3d", "NULL"),
        _select_col(columns, "sector_width_pct", "NULL"),
        _select_col(columns, "technical_evidence_json", "'{}'"),
        _select_col(columns, "evidence_chain_json", "'[]'"),
        _select_col(columns, "review_1d_pct", "NULL"),
        _select_col(columns, "review_3d_pct", "NULL"),
        _select_col(columns, "review_5d_pct", "NULL"),
        _select_col(columns, "review_10d_pct", "NULL"),
        _select_col(columns, "failure_tags_json", "'[]'"),
        _select_col(columns, "heat_overload_score", "0"),
        _select_col(columns, "confidence_score", "0"),
        _select_col(columns, "chip_capital_score", "0"),
        _select_col(columns, "sector_rotation_score", "0"),
        _select_col(columns, "failure_penalty_score", "0"),
        _select_col(columns, "cooldown_days_left", "0"),
        _select_col(columns, "cooldown_until", "NULL"),
        _select_col(columns, "main_wave_score", "0"),
        _select_col(columns, "trend_hold_score", "0"),
        _select_col(columns, "main_wave_stage", "''"),
        _select_col(columns, "main_wave_signal", "''"),
        _select_col(columns, "main_wave_reason", "''"),
        _select_col(columns, "trend_stop_price", "NULL"),
        _select_col(columns, "trend_reduce_price", "NULL"),
        _select_col(columns, "model_version", "''"),
        _select_col(columns, "publisher_run_uid", "''"),
        _select_col(columns, "publication_status", "'UNVERIFIED'"),
        _select_col(columns, "price", "NULL"),
        _select_col(columns, "change_pct", "NULL"),
        _select_col(columns, "amount", "NULL"),
    ]

    def _order_sql() -> str:
        if "final_trade_score" in columns:
            strategy_score = {
                "ultra_short": "r.ultra_short_score",
                "short_term": "r.short_term_score",
                "swing": "r.swing_score",
                "main_wave": "r.main_wave_score",
            }.get(strategy, "r.final_trade_score")
            return f"{strategy_score} DESC, r.final_trade_score DESC, r.entry_score DESC"
        if strategy == "ultra_short" and "ultra_short_score" in columns:
            return "r.ultra_short_score DESC, r.ai_score DESC"
        if strategy == "swing" and "swing_score" in columns:
            return "r.swing_score DESC, r.ai_score DESC"
        if strategy == "short_term" and "short_term_score" in columns:
            return "r.short_term_score DESC, r.ai_score DESC"
        return "r.ai_score DESC"

    def _add_filters(conditions: list[str], params: dict) -> None:
        if "publication_status" in columns:
            conditions.append("r.publication_status = 'ACTIVE'")
        if expected_run_uid:
            if "publisher_run_uid" not in columns:
                raise RuntimeError("ticket pool publication schema is unavailable")
            conditions.append("r.publisher_run_uid = :expected_run_uid")
            params["expected_run_uid"] = expected_run_uid
        if strategy:
            if "suitable_strategies" in columns:
                conditions.append("r.suitable_strategies LIKE :strategy_like")
                params["strategy_like"] = f"%{strategy}%"
            elif strategy == "ultra_short" and "ultra_short_score" in columns:
                conditions.append("r.ultra_short_score >= 68")
            elif strategy == "swing" and "swing_score" in columns:
                conditions.append("r.swing_score >= 66")
            else:
                conditions.append("r.short_term_score >= 68")
        if signal_status and "signal_status" in columns:
            conditions.append("r.signal_status = :signal_status")
            params["signal_status"] = signal_status

    def _query_for_date(d: str) -> list[dict]:
        conditions = ["r.pick_date = :d"]
        params = {"d": d}
        _add_filters(conditions, params)

        return _read_sql(f"""
            SELECT {", ".join(select_cols)}
            FROM st_recommended_stocks r
            WHERE {" AND ".join(conditions)}
            ORDER BY {_order_sql()}
        """, params)

    def _query_for_range(start: str, end: str) -> list[dict]:
        conditions = ["r.pick_date >= :start_date", "r.pick_date <= :end_date"]
        params = {"start_date": start, "end_date": end}
        _add_filters(conditions, params)
        return _read_sql(f"""
            SELECT {", ".join(select_cols)}
            FROM st_recommended_stocks r
            WHERE {" AND ".join(conditions)}
            ORDER BY r.pick_date DESC, {_order_sql()}
            LIMIT 1000
        """, params)

    def _query_publication(selected_date: str, connection) -> tuple[list[dict], dict[str, object]]:
        rows = _query_for_date(selected_date)
        contract = _recommended_pool_publication_contract(
            columns=columns,
            trade_date=selected_date,
            rows=rows,
            expected_run_uid=expected_run_uid,
            expected_build_sha=expected_build_sha,
            expected_pool_sha256=expected_pool_sha256,
            full_pool_response=not strategy and not signal_status,
            connection=connection,
        )
        return rows, contract

    def _latest_published_date(before: str = "") -> str:
        if not {"publisher_run_uid", "publication_status"}.issubset(columns):
            if before:
                return _latest_date_not_after("st_recommended_stocks", before, "pick_date")
            return _latest_date("st_recommended_stocks", "pick_date")
        date_filter = "AND trade_date < :before" if before else ""
        dates = _read_sql(
            "SELECT trade_date FROM st_recommended_run_history "
            "WHERE status='done' AND published_at IS NOT NULL "
            f"{date_filter} ORDER BY trade_date DESC LIMIT 1",
            {"before": before} if before else {},
        )
        return str(dates[0]["trade_date"])[:10] if dates else ""

    start_date = str(start_date or "").strip()[:10]
    end_date = str(end_date or "").strip()[:10]
    start_date = start_date if isinstance(start_date, str) else ""
    end_date = end_date if isinstance(end_date, str) else ""
    requested_trade_date = str(trade_date or "").strip()[:10]
    publication_contract: dict[str, object] | None = None
    if start_date or end_date:
        if not end_date:
            end_date = start_date
        if not start_date:
            start_date = end_date
        if start_date > end_date:
            start_date, end_date = end_date, start_date
        rows = _query_for_range(start_date, end_date)
        trade_date = end_date
    else:
        # All publication reads share one repeatable-read transaction.  A
        # concurrent PENDING->ACTIVE switch can therefore yield the old or the
        # new publication, but never a mixed rows/count/history/hash identity.
        with get_engine().connect() as publication_connection:
            with publication_connection.begin():
                with bind_sql_connection(publication_connection):
                    trade_date = requested_trade_date or _latest_published_date()
                    rows = []
                    if trade_date:
                        rows, publication_contract = _query_publication(
                            trade_date, publication_connection
                        )
                    if (
                        not rows
                        and (publication_contract or {}).get("identity_verified") is not True
                        and requested_trade_date
                        and allow_previous_snapshot
                    ):
                        fallback = _latest_published_date(before=requested_trade_date)
                        if fallback and fallback != trade_date:
                            trade_date = fallback
                            rows, publication_contract = _query_publication(
                                trade_date, publication_connection
                            )
    def _cached_theme_coverage(target_rows: list[dict], target_day: str) -> dict:
        import copy as _copy
        import hashlib as _hashlib

        pub_uid = str((publication_contract or {}).get("publisher_run_uid") or "")
        row_sig = ",".join(str(r.get("stock_code") or "") for r in target_rows)
        sig_hash = _hashlib.sha256(row_sig.encode("utf-8")).hexdigest()[:16]
        cache_key = f"recommended_stocks_theme:{target_day}:{pub_uid}:{sig_hash}"
        ttl = 120 if target_day == date.today().isoformat() else 600
        cached = _cache_get(cache_key, ttl_seconds=ttl)
        if isinstance(cached, dict) and "payload" in cached:
            for row, themes in zip(target_rows, cached.get("row_themes") or ()):
                row["research_themes"] = _copy.deepcopy(themes)
            return _copy.deepcopy(cached["payload"])
        result = _recommendation_theme_coverage(target_rows, target_day)
        if (
            isinstance(result, dict)
            and result.get("theme_radar_version")
            and not (result.get("theme_coverage") or {}).get("error")
        ):
            _cache_set(cache_key, {
                "payload": _copy.deepcopy(result),
                "row_themes": [
                    _copy.deepcopy(r.get("research_themes", [])) for r in target_rows
                ],
            })
        return result

    if not rows:
        publication_status = str((publication_contract or {}).get("publication_status") or "")
        payload = {
            "date": trade_date,
            "data": [],
            "total": 0,
            "note": "verified empty recommendation pool"
            if publication_status == "VERIFIED_EMPTY" else "no recommendation data",
            "freshness": _recommended_data_freshness(
                requested_date=requested_trade_date,
                result_date=trade_date,
                start_date=start_date,
                end_date=end_date,
                total=0,
                publication_status=publication_status,
            ),
        }
        payload.update(
            _cached_theme_coverage(
                [],
                requested_trade_date or trade_date or date.today().isoformat(),
            )
        )
        if start_date or end_date:
            payload.update({"start_date": start_date, "end_date": end_date, "note": "no recommendation data in date range"})
        elif trade_date:
            payload.update(publication_contract or {})
        return payload

    empty_name_codes = [str(r["stock_code"]).strip() for r in rows if not r.get("short_name") and r.get("stock_code")]
    if empty_name_codes:
        ph, name_params = _sql_in_params(empty_name_codes, "en_")
        name_rows = _read_sql(f"SELECT stock_code, short_name FROM si_all_code WHERE stock_code IN ({ph})", name_params)
        name_map = {nr["stock_code"]: nr["short_name"] for nr in name_rows if nr.get("short_name")}
        for r in rows:
            if not r.get("short_name"):
                r["short_name"] = name_map.get(r["stock_code"]) or r["stock_code"]

    current_quotes = {}
    live_quote_count = 0
    if _is_monitor_trading_time():
        try:
            current_quotes = _portfolio_fetch_live_quotes([r["stock_code"] for r in rows])
        except Exception:
            current_quotes = {}
        for r in rows:
            q = current_quotes.get(r["stock_code"], {})
            if q:
                live_quote_count += 1
                r["price"] = q.get("price")
                r["change_pct"] = q.get("change_pct")
                r["amount"] = q.get("amount")
                if q.get("short_name") and not r.get("short_name"):
                    r["short_name"] = q.get("short_name")

    quote_codes = [
        str(r["stock_code"]).strip().zfill(6)
        for r in rows
        if r.get("stock_code") and re.fullmatch(r"\d{6}", str(r["stock_code"]).strip().zfill(6))
    ]
    if quote_codes:
        placeholders, quote_code_params = _sql_in_params("qc", quote_codes)
        quotes: dict[str, dict] = {}
        try:
            snapshot_date = _latest_date_not_after("sm_stock_snapshot", trade_date) or _latest_date("sm_stock_snapshot")
            if snapshot_date:
                q_rows = _read_sql(f"""
                    SELECT stock_code, price, change_pct, amount, trade_date
                    FROM sm_stock_snapshot
                    WHERE trade_date = :d
                      AND stock_code IN ({placeholders})
                """, {"d": snapshot_date, **quote_code_params})
                for q in q_rows:
                    q["quote_trade_date"] = str(q.get("trade_date") or snapshot_date)[:10]
                    q["quote_source"] = "snapshot"
                    quotes[str(q["stock_code"]).zfill(6)] = q
        except Exception:
            quotes = {}
        try:
            kline_date = _latest_date_not_after("sm_stock_kline", trade_date) or _latest_date("sm_stock_kline")
            if kline_date:
                k_rows = _read_sql(f"""
                    SELECT stock_code, close AS price, change_pct, amount, trade_date
                    FROM sm_stock_kline
                    WHERE k_type = 1
                      AND trade_date = :d
                      AND stock_code IN ({placeholders})
                """, {"d": kline_date, **quote_code_params})
                for q in k_rows:
                    code = str(q["stock_code"]).zfill(6)
                    q["quote_trade_date"] = str(q.get("trade_date") or kline_date)[:10]
                    q["quote_source"] = "daily_kline"
                    old = quotes.get(code)
                    if not old or str(q.get("quote_trade_date") or "") >= str(old.get("quote_trade_date") or ""):
                        quotes[code] = q
        except Exception as exc:
            _record_fallback('strategy_picks_quote_kline:7924', exc)
        for r in rows:
            code = str(r.get("stock_code") or "").zfill(6)
            if code in current_quotes:
                r["quote_source"] = "live"
                r["quote_trade_date"] = date.today().isoformat()
                continue
            q = quotes.get(code, {})
            if q:
                r["price"] = q.get("price")
                r["change_pct"] = q.get("change_pct")
                r["amount"] = q.get("amount")
                r["quote_trade_date"] = q.get("quote_trade_date")
                r["quote_source"] = q.get("quote_source")

    for r in rows:
        parsed = _parse_snapshot_json_fields(
            r,
            ("technical_evidence_json", "evidence_chain_json", "failure_tags_json", "entry_conditions_json", "sell_rules_json"),
        )
        if parsed:
            r.update(parsed)

    if start_date or end_date:
        runtime_event_overlay = {
            "status": "NOT_APPLICABLE_HISTORICAL_RANGE",
            "candidate_count": len(rows),
        }
    else:
        runtime_event_overlay = _overlay_current_recommendation_event_risk(rows)

    theme_payload = _cached_theme_coverage(
        rows,
        requested_trade_date or trade_date or date.today().isoformat(),
    )
    payload = {
        "date": trade_date,
        "data": rows,
        "total": len(rows),
        "strategy": strategy or "all",
        "signal_status": signal_status or "all",
        "model_version": rows[0].get("model_version") if rows else "",
        "runtime_event_overlay": runtime_event_overlay,
        "freshness": _recommended_data_freshness(
            requested_date=requested_trade_date,
            result_date=trade_date,
            start_date=start_date,
            end_date=end_date,
            live_quote_count=live_quote_count,
            total=len(rows),
        ),
    }
    if not (start_date or end_date):
        payload.update(publication_contract or {})
    payload.update(theme_payload)
    if start_date or end_date:
        payload.update({"start_date": start_date, "end_date": end_date})
    return payload


@router.get("/hot-data/recommended-stocks")
def recommended_stocks(
    trade_date: str = Query(default=""),
    strategy: str = Query(default=""),
    signal_status: str = Query(default=""),
    start_date: str = Query(default=""),
    end_date: str = Query(default=""),
    prefer_latest: bool = Query(default=False),
    edition: str = Query(default="auto"),
    expected_run_uid: str = Query(default=""),
    expected_build_sha: str = Query(default=""),
    expected_pool_sha256: str = Query(default=""),
):
    # Direct unit-test calls bypass FastAPI parsing, so Query(default=False)
    # arrives as a Query object rather than a bool.
    prefer_latest = prefer_latest if isinstance(prefer_latest, bool) else False
    """获取 AI 推荐买入股票列表（支持 post_close / premarket / auto 双版本统一出口）"""
    edition = (edition if isinstance(edition, str) else "auto").strip().lower() or "auto"
    start_date = start_date if isinstance(start_date, str) else ""
    end_date = end_date if isinstance(end_date, str) else ""
    expected_run_uid = (
        expected_run_uid if isinstance(expected_run_uid, str) else ""
    ).strip().lower()
    expected_build_sha = (
        expected_build_sha if isinstance(expected_build_sha, str) else ""
    ).strip().lower()
    expected_pool_sha256 = (
        expected_pool_sha256
        if isinstance(expected_pool_sha256, str)
        else ""
    ).strip().lower()
    exact_identity_requested = any(
        (expected_run_uid, expected_build_sha, expected_pool_sha256)
    )
    explicit_trade_date = bool(
        isinstance(trade_date, str) and str(trade_date).strip()
    )
    if exact_identity_requested and (
        not str(trade_date or "").strip()
        or start_date
        or end_date
        or prefer_latest
    ):
        return {
            "date": trade_date,
            "data": [],
            "total": 0,
            "data_status": "DATA_BLOCKED",
            "reason_code": "TICKET_POOL_EXACT_IDENTITY_SCOPE_INVALID",
            "error": "exact ticket-pool identity requires one exact trade_date",
        }
    if start_date or end_date:
        cache_key = f"recommended_stocks_range_{start_date or 'open'}_{end_date or 'open'}_{strategy or 'all'}_{signal_status or 'all'}"
    else:
        ed_suffix = f"_{edition}" if edition and edition != "auto" else ""
        cache_key = f"recommended_stocks_{trade_date or 'latest'}_{strategy or 'all'}_{signal_status or 'all'}{ed_suffix}{'_prefer_latest' if prefer_latest else ''}"
    # A date-scoped result is a publication artifact, not a time-based cache
    # lookup.  Keeping it uncached also makes activation visible immediately
    # across API workers even though the legacy cache is process-local.
    cache_allowed = not exact_identity_requested and not explicit_trade_date
    live_db_ver = ""
    if cache_allowed:
        try:
            from server.engine.market_truth import read_unified_db_version
            live_db_ver = read_unified_db_version(get_engine())
        except Exception:
            live_db_ver = ""
        cached = _cache_get(
            cache_key,
            ttl_seconds=_trading_live_ttl_seconds(300, intraday_seconds=30),
        )
        if cached is not None:
            with _cache_lock:
                cached_ver = _recommended_cache_versions.get(cache_key)
            if not live_db_ver or cached_ver is None or cached_ver == live_db_ver:
                if isinstance(cached, dict) and isinstance(cached.get("data"), list) and cached.get("data"):
                    try:
                        from server.engine.market_truth import (
                            attach_capital_flow_breakdown,
                            build_candidate_window_labels,
                            enrich_candidates_live_news_and_badges,
                            overlay_live_quotes_on_items,
                            resolve_style_bucket,
                        )
                        cloned = dict(cached)
                        cloned_rows = [dict(r) if isinstance(r, dict) else r for r in cached["data"]]
                        lm = overlay_live_quotes_on_items(get_engine(), cloned_rows, pool_trade_date=str(cloned.get("date") or ""))
                        for row_c in cloned_rows:
                            if isinstance(row_c, dict):
                                sb, sb_lbl = resolve_style_bucket(row_c)
                                row_c["style_bucket"] = sb
                                row_c["style_bucket_label"] = sb_lbl
                                row_c.update(
                                    build_candidate_window_labels(
                                        edition=cloned.get("edition"),
                                        stage=row_c.get("stage") or cloned.get("stage"),
                                        lane=row_c.get("lane") or row_c.get("primary_strategy"),
                                        observed_at=cloned.get("observed_at"),
                                        data_cutoff_at=cloned.get("data_cutoff_at"),
                                        close_trade_date=cloned.get("close_trade_date") or cloned.get("date"),
                                        applicable_trade_date=cloned.get("applicable_trade_date"),
                                        premarket_adjustment=row_c.get("premarket_adjustment"),
                                        auction_confirmed_at=cloned.get("auction_confirmed_at"),
                                    )
                                )
                        enrich_candidates_live_news_and_badges(get_engine(), cloned_rows)
                        attach_capital_flow_breakdown(get_engine(), cloned_rows, trade_date=str(cloned.get("close_trade_date") or cloned.get("date") or ""))
                        cloned["data"] = cloned_rows
                        cloned["quote_is_live"] = lm["quote_is_live"]
                        cloned["live_snapshot_at"] = lm["live_snapshot_at"]
                        if isinstance(cloned.get("freshness"), dict):
                            fr = dict(cloned["freshness"])
                            fr["quote_mode"] = f"实时行情 {lm['live_snapshot_at']}" if lm["quote_is_live"] else f"选股日收盘 {cloned.get('date') or ''}"
                            cloned["freshness"] = fr
                        return cloned
                    except Exception:
                        pass
                return cached
            with _cache_lock:
                _cache_store.pop(cache_key, None)
                _recommended_cache_versions.pop(cache_key, None)
    try:
        if start_date or end_date:
            result = _recommended_stocks_v2(trade_date, strategy, signal_status, start_date, end_date)
        elif prefer_latest:
            result = _recommended_stocks_v2(trade_date, strategy, signal_status, allow_previous_snapshot=True)
        elif exact_identity_requested:
            result = _recommended_stocks_v2(
                trade_date,
                strategy,
                signal_status,
                expected_run_uid=expected_run_uid,
                expected_build_sha=expected_build_sha,
                expected_pool_sha256=expected_pool_sha256,
            )
        else:
            result = _recommended_stocks_v2(trade_date, strategy, signal_status)
        if isinstance(result, dict) and not (start_date or end_date) and not exact_identity_requested:
            try:
                from server.common.battle_chain_delivery import build_cash_strategy, build_cool_off_guard
                from server.engine.market_truth import (
                    apply_effective_caps_to_execution_plan,
                    apply_effective_caps_to_policy,
                    attach_capital_flow_breakdown,
                    build_candidate_window_labels,
                    load_market_truth,
                    resolve_effective_position_caps,
                    resolve_next_trade_date,
                    resolve_style_bucket,
                )
                from server.engine.strategy_four_lanes import build_four_lane_pool, load_action_pool

                eng = get_engine()
                req_td = str(trade_date or "").strip()[:10] or None
                mt_doc = None
                ext_gate = None
                try:
                    mt_doc = load_market_truth(eng, trade_date=req_td, auto_build=True)
                    if isinstance(mt_doc, dict) and mt_doc.get("status") == "READY":
                        ext_gate = mt_doc.get("external_gate")
                except Exception:
                    mt_doc = None
                    ext_gate = None
                unified_pool = load_action_pool(eng, trade_date=req_td, edition=edition)
                if (
                    isinstance(mt_doc, dict)
                    and mt_doc.get("status") == "READY"
                    and isinstance(unified_pool, dict)
                    and (
                        unified_pool.get("status") == "UNAVAILABLE"
                        or (
                            unified_pool.get("status") == "READY"
                            and mt_doc.get("truth_hash")
                            and unified_pool.get("truth_hash")
                            and unified_pool.get("truth_hash") != mt_doc.get("truth_hash")
                        )
                    )
                ):
                    unified_pool = build_four_lane_pool(eng, mt_doc, trade_date=mt_doc.get("trade_date"), persist=True, force=True)
                if isinstance(unified_pool, dict) and unified_pool.get("status") == "WAITING_DATA":
                    wait_msg = str(unified_pool.get("reason") or "今日主力资金流尚未写全，暂不选股")
                    result["date"] = str(unified_pool.get("trade_date") or result.get("date") or "")
                    result["data"] = []
                    result["total"] = 0
                    result["publication_status"] = "WAITING_DATA"
                    result["note"] = wait_msg
                    result["verified_strategy_version"] = unified_pool.get("verified_strategy_version")
                    result["decision"] = unified_pool.get("decision") or {}
                    result["flow_coverage"] = unified_pool.get("flow_coverage") or {}
                    result["action_policy"] = unified_pool.get("action_policy") or {}
                    result["effective_position_cap_pct"] = 0
                    result["effective_single_cap_pct"] = 0
                    result["freshness"] = {
                        **(dict(result.get("freshness") or {}) if isinstance(result.get("freshness"), dict) else {}),
                        "status_label": wait_msg,
                        "publication_status": "WAITING_DATA",
                        "is_empty": True,
                        "pool_count": 0,
                        "stage": "WAITING_DATA",
                    }
                elif isinstance(unified_pool, dict) and unified_pool.get("status") == "READY":
                    raw_pol = dict(unified_pool.get("action_policy") or {})
                    if not isinstance(mt_doc, dict) or mt_doc.get("status") != "READY":
                        try:
                            mt_doc = load_market_truth(eng, trade_date=str(unified_pool.get("trade_date") or "") or None, auto_build=False)
                            if isinstance(mt_doc, dict) and mt_doc.get("status") == "READY":
                                ext_gate = mt_doc.get("external_gate")
                        except Exception:
                            ext_gate = None
                            mt_doc = None
                    try:
                        cool_off_guard = build_cool_off_guard(eng)
                    except Exception:
                        cool_off_guard = {"triggered": False, "cap_pct": None}
                    pool_flat = list(unified_pool.get("flat_items") or [])
                    effective_caps = resolve_effective_position_caps(
                        raw_pol,
                        external_gate=None if unified_pool.get("verified_strategy_version") else ext_gate,
                        cool_off_guard=cool_off_guard,
                        has_candidates=bool(pool_flat),
                    )
                    pol = apply_effective_caps_to_policy(raw_pol, effective_caps)
                    act_lvl = str(pol.get("action_level") or "LIGHT_TRIAL")
                    pos_cap = int(effective_caps["effective_position_cap_pct"])
                    single_cap = int(effective_caps["effective_single_cap_pct"])
                    pool_close_td = str((mt_doc or {}).get("close_trade_date") or unified_pool.get("close_trade_date") or unified_pool.get("trade_date") or "")
                    pool_app_td = str((mt_doc or {}).get("applicable_trade_date") or unified_pool.get("applicable_trade_date") or (resolve_next_trade_date(eng, pool_close_td) if pool_close_td else ""))
                    pool_edition = str(unified_pool.get("edition") or "post_close")
                    pool_stage = str(unified_pool.get("stage") or "PRE_AUCTION_WATCH")
                    pool_observed_at = str(unified_pool.get("observed_at") or "")
                    pool_cutoff_at = str(unified_pool.get("data_cutoff_at") or "")
                    pool_auc_at = unified_pool.get("auction_confirmed_at")
                    unified_rows = []
                    for it in pool_flat:
                        lane_k = str(it.get("lane") or "short_term")
                        if strategy and strategy != "all" and lane_k != strategy:
                            continue
                        sc_val = float(it.get("score") or 0.0)
                        vp_it = it.get("verified_plan") if isinstance(it.get("verified_plan"), dict) else None
                        if vp_it:
                            sig_st = (
                                "WATCH" if act_lvl == "WATCH_ONLY"
                                else ("BUY_READY" if vp_it.get("is_primary", True) else "CONFIRM")
                            )
                        else:
                            sig_st = (
                                "WATCH" if act_lvl == "WATCH_ONLY"
                                else ("CONFIRM" if act_lvl in {"LIGHT_TRIAL", "TRIAL", "TRIAL_REPAIR"} and sc_val >= 70.0
                                      else ("BUY_READY" if act_lvl == "EXECUTABLE" and sc_val >= 78.0
                                            else ("CONFIRM" if sc_val >= 66.0 else "WATCH")))
                            )
                        if signal_status and signal_status != "all" and sig_st != signal_status:
                            continue
                        synced_ep = apply_effective_caps_to_execution_plan(it.get("execution_plan"), effective_caps)
                        win_labels = build_candidate_window_labels(
                            edition=pool_edition,
                            stage=it.get("stage") or pool_stage,
                            lane=lane_k,
                            observed_at=pool_observed_at,
                            data_cutoff_at=pool_cutoff_at,
                            close_trade_date=pool_close_td,
                            applicable_trade_date=pool_app_td,
                            premarket_adjustment=it.get("premarket_adjustment"),
                            auction_confirmed_at=pool_auc_at,
                        )
                        sb_k, sb_lbl = resolve_style_bucket(it)
                        unified_rows.append({
                            "stock_code": str(it.get("stock_code") or "").zfill(6),
                            "short_name": str(it.get("stock_name") or ""),
                            "industry": str(it.get("industry") or ""),
                            "mainline_name": str(it.get("mainline_name") or ""),
                            "pick_date": str(unified_pool.get("trade_date") or ""),
                            "selected_window_label": win_labels["selected_window_label"],
                            "watch_window_label": win_labels["watch_window_label"],
                            "watch_status": win_labels["watch_status"],
                            "primary_strategy": lane_k,
                            "lane": lane_k,
                            "lane_name": str(it.get("lane_name") or lane_k),
                            "style_bucket": sb_k,
                            "style_bucket_label": sb_lbl,
                            "strategy_profile": str(it.get("sub_strategy") or lane_k),
                            "sub_strategy_name": str(it.get("sub_strategy_name") or it.get("role") or ""),
                            "ranking_score": round(sc_val, 1),
                            "ai_score": round(float(it.get("ai_score") or sc_val), 1),
                            "short_term_score": round(float(it.get("short_term_score") or sc_val), 1),
                            "long_term_score": round(float(it.get("long_term_score") or sc_val), 1),
                            "capital_score": round(float(it.get("capital_score") or 50.0), 1),
                            "technical": round(float(it.get("technical_score") or 50.0), 1),
                            "fundamental": round(float(it.get("fundamental_score") or 50.0), 1),
                            "valuation": round(float(it.get("valuation_score") or 50.0), 1),
                            "final_trade_score": round(sc_val, 1),
                            "price": it.get("close"),
                            "close": it.get("close"),
                            "change_pct": it.get("change_pct"),
                            "amount": round(float(it.get("amount_yi") or 0.0) * 1e8, 2),
                            "entry_price_low": it.get("entry_price_low"),
                            "entry_price_high": it.get("entry_price_high"),
                            "stop_loss_price": it.get("stop_loss_price") or it.get("hard_stop_price"),
                            "take_profit_1": it.get("take_profit_1"),
                            "take_profit_2": it.get("take_profit_2"),
                            "risk_reward_ratio": it.get("risk_reward_ratio"),
                            "no_chase_price": it.get("no_chase_price"),
                            "invalidation_reason": it.get("invalidation_condition") or "",
                            "recommend_status": "WATCH" if (act_lvl == "WATCH_ONLY" or pos_cap <= 0) else "ALLOW",
                            "chase_risk_status": "ALLOW" if (sig_st in {"BUY_READY", "CONFIRM"} and act_lvl != "WATCH_ONLY" and pos_cap > 0) else "WATCH",
                            "ordinary_buy_eligible": 1 if (sig_st in {"BUY_READY", "CONFIRM"} and act_lvl != "WATCH_ONLY" and pos_cap > 0) else 0,
                            "signal_status": sig_st,
                            "action_level": act_lvl,
                            "action_label": str(pol.get("action_label") or ""),
                            "position_cap_pct": pos_cap,
                            "single_stock_cap_pct": float(vp_it.get("weight_pct")) if vp_it and vp_it.get("weight_pct") is not None else single_cap,
                            "effective_position_cap_pct": pos_cap,
                            "effective_single_cap_pct": float(vp_it.get("weight_pct")) if vp_it and vp_it.get("weight_pct") is not None else single_cap,
                            "position_weight": (
                                0.0
                                if (act_lvl == "WATCH_ONLY" or single_cap <= 0)
                                else (round(float(vp_it["weight_pct"]), 2) if (vp_it and vp_it.get("weight_pct") is not None) else round(min(float(single_cap), max(2.0, float(single_cap) * 0.85)), 2))
                            ),
                            "reason": str(it.get("reason") or ""),
                            "volume_price_tag": str(it.get("volume_price_tag") or "量价均衡"),
                            "volume_price_features": dict(it.get("volume_price_features") or {}),
                            "execution_plan": synced_ep,
                            "lifting_risk": dict(it.get("lifting_risk") or {"has_risk": False}),
                            "regulatory_anomaly_risk": dict(it.get("regulatory_anomaly_risk") or {"has_risk": False}),
                            "history_flaw_risk": dict(it.get("history_flaw_risk") or {"has_risk": False}),
                            "signal_reason": f"{it.get('entry_rule', '')} | {it.get('invalidation_condition', '')}",
                            "sources": f"four_lanes+act:{act_lvl}+cap:{pos_cap}",
                            "premarket_adjustment": str(it.get("premarket_adjustment") or "UNCHANGED"),
                            "premarket_reasons": list(it.get("premarket_reasons") or []),
                            "stage": str(it.get("stage") or unified_pool.get("stage") or "PRE_AUCTION_WATCH"),
                            "auction_status": str(it.get("auction_status") or "PENDING_AUCTION"),
                            "auction_note": str(it.get("auction_note") or ""),
                            "wallet": it.get("wallet"),
                            "wallet_label": it.get("wallet_label"),
                            "strategy_key": it.get("strategy_key"),
                            "strategy_label": it.get("strategy_label"),
                            "verified_plan": it.get("verified_plan"),
                            "model_version": str(unified_pool.get("verified_strategy_version") or unified_pool.get("schema") or "probiga.daily-action-pool.v3"),
                        })
                    result["date"] = str(unified_pool.get("trade_date") or result.get("date") or "")
                    result["close_trade_date"] = pool_close_td or result["date"]
                    result["applicable_trade_date"] = pool_app_td
                    result["observed_at"] = pool_observed_at
                    result["auction_confirmed_at"] = pool_auc_at
                    if isinstance(mt_doc, dict):
                        mt_gate_out = dict(mt_doc.get("no_trade_gate") or {})
                        mt_gate_out["position_cap_pct"] = pos_cap
                        mt_gate_out["single_stock_cap_pct"] = single_cap
                        if unified_pool.get("verified_strategy_version") and isinstance(unified_pool.get("decision"), dict):
                            vdec = unified_pool["decision"]
                            mt_gate_out["no_trade"] = (str(vdec.get("status") or "").upper() != "TRADE") or pos_cap <= 0
                            mt_gate_out["light"] = str(vdec.get("light") or ("GREEN" if not mt_gate_out["no_trade"] else "YELLOW"))
                            if vdec.get("headline"):
                                mt_gate_out["headline"] = str(vdec["headline"])
                        result["no_trade_gate"] = mt_gate_out
                        result["sentiment"] = dict(mt_doc.get("sentiment") or {})
                    live_quote_meta = {"quote_is_live": False, "live_snapshot_at": None, "live_count": 0}
                    try:
                        from server.engine.market_truth import (
                            enrich_candidates_live_news_and_badges,
                            overlay_live_quotes_on_items,
                        )
                        live_quote_meta = overlay_live_quotes_on_items(eng, unified_rows, pool_trade_date=result["date"])
                        enrich_candidates_live_news_and_badges(eng, unified_rows)
                        attach_capital_flow_breakdown(eng, unified_rows, trade_date=result["close_trade_date"] or result["date"])
                    except Exception:
                        pass
                    result["data"] = unified_rows
                    result["total"] = len(unified_rows)
                    result["elastic_ratio_pct"] = pol.get("elastic_ratio_pct")
                    result["steady_ratio_pct"] = pol.get("steady_ratio_pct")
                    result["style_mix_label"] = pol.get("style_mix_label") or unified_pool.get("style_mix_label") or ""
                    result["quote_is_live"] = bool(live_quote_meta.get("quote_is_live"))
                    result["live_snapshot_at"] = live_quote_meta.get("live_snapshot_at")
                    result["edition"] = str(unified_pool.get("edition") or "post_close")
                    result["stage"] = str(unified_pool.get("stage") or "PRE_AUCTION_WATCH")
                    result["data_cutoff_at"] = str(unified_pool.get("data_cutoff_at") or "")
                    result["action_policy"] = pol
                    result["effective_position_cap_pct"] = pos_cap
                    result["effective_single_cap_pct"] = single_cap
                    result["cap_binding_source"] = effective_caps["binding_source"]
                    result["cap_binding_label"] = effective_caps["binding_label"]
                    result["effective_caps"] = effective_caps
                    result["active_styles"] = list(unified_pool.get("active_styles") or pol.get("active_styles") or [])
                    result["dormant_styles"] = list(unified_pool.get("dormant_styles") or pol.get("dormant_styles") or [])
                    result["style_switch_facts"] = unified_pool.get("style_switch_facts") or {}
                    result["sector_concentration_cap_pct"] = int(unified_pool.get("sector_concentration_cap_pct") or 20)
                    result["intraday_time_windows"] = list(unified_pool.get("intraday_time_windows") or [])
                    # Bug 2 Fix: Never leak stale VERIFIED_EMPTY when unified pool has active picks!
                    stage_cn = "待 09:26 竞价检阅" if result["stage"] == "PRE_AUCTION_WATCH" else ("09:26 竞价已确认" if result["stage"] == "AUCTION_CONFIRMED" else result["stage"])
                    if len(unified_rows) > 0:
                        result["publication_status"] = "VERIFIED_ACTIVE"
                        result["note"] = f"已发布 · {len(unified_rows)} 只 · {stage_cn}"
                    else:
                        result["publication_status"] = "VERIFIED_EMPTY"
                        result["note"] = "空仓休息（一级策略）：今日无达标标的，宁缺毋滥"
                    freshness_obj = dict(result.get("freshness") or {}) if isinstance(result.get("freshness"), dict) else {}
                    freshness_obj.update({
                        "status_label": result["note"],
                        "publication_status": result["publication_status"],
                        "is_empty": len(unified_rows) == 0,
                        "pool_count": len(unified_rows),
                        "stage": result["stage"],
                        "data_cutoff_at": result["data_cutoff_at"],
                        "quote_mode": (
                            f"实时行情 {result['live_snapshot_at']}"
                            if result.get("quote_is_live")
                            else f"选股日收盘 {result['date']}"
                        ),
                    })
                    result["freshness"] = freshness_obj
                    try:
                        result["cash_strategy"] = build_cash_strategy(
                            eng,
                            {"action_policy": pol, "style_switch_facts": result["style_switch_facts"], "external_gate": ext_gate},
                            unified_pool,
                            effective_caps=effective_caps,
                            cool_off_guard=cool_off_guard,
                        )
                        result["cool_off_guard"] = cool_off_guard
                    except Exception:
                        pass
                    result["available_editions"] = unified_pool.get("available_editions") or ["post_close"]
                    result["post_close_edition"] = unified_pool.get("post_close_summary")
                    result["premarket_edition"] = unified_pool.get("premarket_summary")
                    result["lanes"] = unified_pool.get("lanes") or {}
                    if unified_pool.get("verified_strategy_version"):
                        result["verified_strategy_version"] = unified_pool.get("verified_strategy_version")
                        result["decision"] = unified_pool.get("decision") or {}
                        result["mainline_radar"] = unified_pool.get("mainline_radar") or {}
                        result["flow_coverage"] = unified_pool.get("flow_coverage") or {}
                        result["overseas_status"] = unified_pool.get("overseas_status")
                        result["overseas_note"] = unified_pool.get("overseas_note")
                    if unified_pool.get("removed_items"):
                        result["removed_items"] = unified_pool.get("removed_items") or []
                    if unified_pool.get("added_items"):
                        result["added_items"] = unified_pool.get("added_items") or []
            except Exception:
                pass
        if (
            cache_allowed
            and isinstance(result, dict)
            and not result.get("error")
        ):
            _cache_set(cache_key, result)
            if live_db_ver:
                with _cache_lock:
                    _recommended_cache_versions[cache_key] = live_db_ver
        return result
    except Exception as e:
        failure = {
            "date": trade_date,
            "data": [],
            "total": 0,
            "error": str(e),
        }
        if exact_identity_requested:
            failure.update({
                "identity_verified": False,
                "data_status": "DATA_BLOCKED",
                "reason_code": "TICKET_POOL_PUBLICATION_IDENTITY_MISMATCH",
                "run_uid": "",
                "build_sha": "",
                "canonical_pool_sha256": "",
                "publication_status": "UNAVAILABLE",
            })
        return failure


def _strategy_runtime_params_snapshot(as_of_date: str = "") -> dict:
    as_of_date = str(as_of_date or "").strip()[:10]
    if not as_of_date:
        try:
            as_of_date = _latest_date("st_recommended_stocks", "pick_date") or date.today().isoformat()
        except Exception:
            as_of_date = date.today().isoformat()
    try:
        from biz.analysis.sync_analysis_fast import DEFAULT_RUNTIME_PARAMS
    except Exception:
        DEFAULT_RUNTIME_PARAMS = {
            "min_risk_reward": 3.0,
            "min_sector_flow_amount_3d": 500_000_000.0,
            "min_sector_rotation_score": 50.0,
            "price_crosscheck_tolerance_pct": 1.0,
        }

    params = {
        key: {
            "param_key": key,
            "param_value": float(value),
            "source": "default",
            "effective_date": "",
            "updated_at": "",
            "metadata": {},
        }
        for key, value in DEFAULT_RUNTIME_PARAMS.items()
    }
    try:
        rows = _read_sql("""
            SELECT param_key, param_value, source, effective_date, updated_at, metadata_json
            FROM st_strategy_runtime_params
            WHERE status = 'active'
              AND (effective_date IS NULL OR effective_date <= :as_of_date)
            ORDER BY effective_date DESC, updated_at DESC
        """, {"as_of_date": as_of_date})
        for row in rows:
            key = str(row.get("param_key") or "")
            if key not in params:
                continue
            metadata = {}
            raw_metadata = row.get("metadata_json")
            if isinstance(raw_metadata, str) and raw_metadata:
                try:
                    metadata = json.loads(raw_metadata)
                except Exception:
                    metadata = {}
            params[key].update({
                "param_value": float(row.get("param_value") or params[key]["param_value"]),
                "source": row.get("source") or "runtime",
                "effective_date": str(row.get("effective_date") or "")[:10],
                "updated_at": str(row.get("updated_at") or ""),
                "metadata": metadata,
            })
    except Exception as exc:
        _record_fallback('_strategy_runtime_params_snapshot:7962', exc)

    calibration = {}
    try:
        cal_rows = _read_sql("""
            SELECT calibration_date, window_days, scope_type, scope_key,
                   sample_count, avg_return_5d, win_rate_5d, suggestion
            FROM st_strategy_threshold_calibration
            WHERE calibration_date <= :as_of_date
            ORDER BY calibration_date DESC, sample_count DESC
            LIMIT 1
        """, {"as_of_date": as_of_date})
        calibration = cal_rows[0] if cal_rows else {}
    except Exception:
        calibration = {}

    return {
        "as_of_date": as_of_date,
        "params": list(params.values()),
        "params_map": {key: item["param_value"] for key, item in params.items()},
        "calibration": calibration,
        "source": "st_strategy_runtime_params",
    }


@router.get("/hot-data/strategy-runtime-params")
def strategy_runtime_params(as_of_date: str = Query(default="")):
    """Return currently active stock strategy runtime thresholds."""
    try:
        return _strategy_runtime_params_snapshot(as_of_date)
    except Exception as e:
        return {"as_of_date": as_of_date, "params": [], "params_map": {}, "error": str(e)}


def _smart_trade_date() -> str:
    """智能判断当前应该使用的交易日期：
    - 盘中（工作日 9:30-15:00）：使用今天日期
    - 盘后/周末：使用最新已有数据的交易日
    """
    from datetime import datetime
    now = datetime.now()
    weekday = now.weekday()  # 0=周一, 6=周日
    hour_min = now.hour * 60 + now.minute
    # 盘中判断：工作日 9:30(570) - 15:00(900)
    is_trading = weekday < 5 and 570 <= hour_min <= 900
    if is_trading:
        return now.strftime("%Y-%m-%d")
    return _latest_date("sm_stock_kline")


def _parse_recommendation_execution_time(execution_time: str = "") -> datetime:
    raw = str(execution_time or "").strip()[:19]
    if not raw:
        return datetime.now().replace(microsecond=0)
    for candidate in (raw.replace("T", " "), raw):
        try:
            return datetime.fromisoformat(candidate)
        except ValueError as exc:
            _record_fallback("_parse_recommendation_execution_time", exc)
    try:
        return datetime.strptime(raw[:19], "%Y-%m-%d %H:%M:%S")
    except Exception:
        return datetime.now().replace(microsecond=0)


def _previous_recommendation_trade_date(engine, execution_time: str, today: str, expected_trade_date: str) -> str:
    try:
        from biz.analysis.sync_analysis_fast import previous_trade_date

        return previous_trade_date(engine, execution_time)
    except Exception as exc:
        _record_fallback("_previous_recommendation_trade_date", exc)
    latest_data_date = ""
    try:
        latest_data_date = _market_clock_latest_data_date(today)
    except Exception:
        latest_data_date = ""
    fallback = _market_clock_recommendation_trade_date(today, expected_trade_date, latest_data_date)
    return fallback or latest_data_date or expected_trade_date or today


def _resolve_recommended_run_context(
    *,
    trade_date: str = "",
    strict_prev_trade_day: bool = False,
    execution_time: str = "",
    refresh_realtime: bool = True,
    date_policy: str = "auto",
) -> dict:
    now_dt = _parse_recommendation_execution_time(execution_time)
    execution_text = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    today = now_dt.date().isoformat()
    requested_trade_date = str(trade_date or "").strip()[:10]
    policy = str(date_policy or "auto").strip().lower()
    if policy not in {"auto", "manual", "explicit", "requested", "request"}:
        policy = "auto"

    expected_trade_date = _market_clock_trade_date_from_calendar(today)
    is_trade_day = expected_trade_date == today
    phase, phase_label, _is_intraday = _market_phase(now_dt, is_trade_day)
    hhmm = now_dt.hour * 100 + now_dt.minute
    use_current_data_window = bool(is_trade_day and 925 <= hhmm <= 1505)
    engine = get_engine()

    if policy != "auto":
        if strict_prev_trade_day:
            resolved_trade_date = _previous_recommendation_trade_date(
                engine,
                execution_text,
                today,
                expected_trade_date,
            )
            resolved_strict = True
            resolved_refresh = False
            use_intraday_current = False
            source = "manual_previous_trade_day"
        else:
            resolved_trade_date = requested_trade_date or _latest_date("sm_stock_kline")
            resolved_strict = False
            use_intraday_current = bool(
                refresh_realtime
                and use_current_data_window
                and resolved_trade_date == today
            )
            resolved_refresh = bool(refresh_realtime and use_intraday_current)
            source = "manual_request"
    elif use_current_data_window:
        resolved_trade_date = today
        resolved_strict = False
        resolved_refresh = True
        use_intraday_current = True
        source = "intraday_current"
    else:
        resolved_trade_date = _previous_recommendation_trade_date(
            engine,
            execution_text,
            today,
            expected_trade_date,
        )
        resolved_strict = True
        resolved_refresh = False
        use_intraday_current = False
        source = "previous_trade_day"

    return {
        "date_policy": "manual" if policy != "auto" else "auto",
        "date_source": source,
        "requested_trade_date": requested_trade_date,
        "trade_date": str(resolved_trade_date or "")[:10],
        "strict_prev_trade_day": bool(resolved_strict),
        "requested_strict_prev_trade_day": bool(strict_prev_trade_day),
        "execution_time": execution_text,
        "refresh_realtime": bool(resolved_refresh),
        "use_intraday_current": bool(use_intraday_current),
        "market_phase": phase,
        "market_phase_label": phase_label,
        "is_trade_day": bool(is_trade_day),
        "expected_trade_date": expected_trade_date,
        "data_cutoff_time": execution_text if use_intraday_current else "",
    }


def _smart_trade_date() -> str:
    return _resolve_recommended_run_context(date_policy="auto")["trade_date"]


def _recommended_data_freshness(
    *,
    requested_date: str = "",
    result_date: str = "",
    start_date: str = "",
    end_date: str = "",
    live_quote_count: int = 0,
    total: int = 0,
    publication_status: str = "",
) -> dict:
    requested_date = str(requested_date or "").strip()[:10]
    result_date = str(result_date or "").strip()[:10]
    start_date = str(start_date or "").strip()[:10]
    end_date = str(end_date or "").strip()[:10]
    reference_date = result_date or end_date or requested_date
    source_defs = [
        ("kline", "K线", "sm_stock_kline", "trade_date"),
        ("snapshot", "行情快照", "sm_stock_snapshot", "trade_date"),
        ("capital_flow", "资金流", "sm_stock_capital_flow_daily", "trade_date"),
        ("hot_rank", "热度榜", "st_hot_rank_fused", "snapshot_date"),
    ]
    sources = []
    stale_sources = []
    for key, label, table, col in source_defs:
        latest = ""
        try:
            latest = str(_latest_date(table, col) or "")[:10]
        except Exception:
            latest = ""
        stale = bool(reference_date and latest and latest < reference_date)
        if stale:
            stale_sources.append(label)
        sources.append({
            "key": key,
            "label": label,
            "table": table,
            "latest_date": latest,
            "stale": stale,
        })
    is_range = bool(start_date or end_date)
    is_fallback_date = bool(requested_date and result_date and result_date != requested_date and not is_range)
    is_missing_date = bool(
        requested_date
        and result_date == requested_date
        and not is_range
        and publication_status not in {"VERIFIED_EMPTY", "ACTIVE"}
        and int(total or 0) == 0
    )
    status = "fresh"
    status_label = "数据日期匹配"
    if is_missing_date:
        status = "missing"
        status_label = "目标日推荐未生成"
    elif publication_status == "VERIFIED_EMPTY":
        status = "fallback" if is_fallback_date else "fresh"
        status_label = "最近已发布票池 · 0 只" if is_fallback_date else "已发布 · 0 只"
    elif stale_sources:
        kline_source = next((s for s in sources if s.get("key") == "kline"), {})
        if stale_sources == ["行情快照"] and reference_date and str(kline_source.get("latest_date") or "") >= reference_date:
            status = "fresh"
            status_label = "日K已补行情"
        else:
            status = "stale"
            status_label = "基础数据滞后"
    elif is_fallback_date:
        status = "fallback"
        status_label = "已回退到最近推荐日"
    return {
        "status": status,
        "status_label": status_label,
        "requested_date": requested_date,
        "result_date": result_date,
        "start_date": start_date,
        "end_date": end_date,
        "is_range": is_range,
        "is_fallback_date": is_fallback_date,
        "is_missing_date": is_missing_date,
        "reference_date": reference_date,
        "sources": sources,
        "stale_sources": stale_sources,
        "live_quote_count": int(live_quote_count or 0),
        "total": int(total or 0),
        "quote_mode": "live" if live_quote_count else "stored",
        "is_intraday": bool(_is_monitor_trading_time()),
    }


def _recommendation_gate_status(
    execution_time: str = "",
    min_kline_coverage: float = 0.80,
    target_trade_date: str = "",
    check_readiness: bool = True,
) -> dict:
    """Return the strict premarket recommendation gate state.

    The morning job must use the previous trading day of the execution date.
    This helper reports that target date and whether local data is fresh enough
    to generate recommendations without silently falling back to older data.
    """
    from biz.analysis.sync_analysis_fast import assert_trade_date_ready, previous_trade_date

    engine = get_engine()
    execution_time = (execution_time or "").strip()
    if not execution_time:
        execution_time = datetime.now().replace(microsecond=0).isoformat(sep=" ")
    min_kline_coverage = max(0.0, min(1.0, float(min_kline_coverage or 0.80)))

    target_trade_date = str(target_trade_date or "").strip()[:10]
    expected_trade_date = target_trade_date or previous_trade_date(engine, execution_time)
    payload = {
        "status": "ok",
        "execution_time": execution_time,
        "expected_trade_date": expected_trade_date,
        "target_source": "request" if target_trade_date else "previous_trade_date",
        "min_kline_coverage": min_kline_coverage,
        "ready": False,
        "ready_source": "",
        "error": "",
    }

    if check_readiness:
        try:
            payload["readiness"] = assert_trade_date_ready(
                engine,
                expected_trade_date,
                min_coverage=min_kline_coverage,
            )
            payload["ready"] = True
            payload["ready_source"] = "strict_readiness"
        except Exception as exc:
            payload["error"] = str(exc)
            payload["readiness"] = {
                "trade_date": expected_trade_date,
                "min_coverage": min_kline_coverage,
            }
    else:
        payload["readiness"] = {
            "trade_date": expected_trade_date,
            "min_coverage": min_kline_coverage,
            "skipped": True,
            "reason": "summary mode",
        }

    try:
        rows = _read_sql("""
            SELECT
                COUNT(*) AS rec_count,
                MAX(created_at) AS latest_created_at,
                SUM(CASE WHEN recommend_status = 'ALLOW'
                              AND chase_risk_status = 'ALLOW'
                              AND ordinary_buy_eligible = 1
                              AND COALESCE(signal_status, '') IN ('BUY_READY', 'CONFIRM')
                         THEN 1 ELSE 0 END) AS actionable_count
            FROM st_recommended_stocks
            WHERE pick_date = :d
        """, {"d": expected_trade_date})
        rec = rows[0] if rows else {}
        payload["recommendation"] = {
            "date": expected_trade_date,
            "count": int(rec.get("rec_count") or 0),
            "actionable_count": int(rec.get("actionable_count") or 0),
            "latest_created_at": str(rec.get("latest_created_at") or ""),
        }
    except Exception as exc:
        payload["recommendation"] = {"date": expected_trade_date, "count": 0, "error": str(exc)}

    try:
        analysis_rows = _read_sql("""
            SELECT COUNT(*) AS analysis_count, MAX(updated_at) AS latest_updated_at
            FROM stock_analysis_result
            WHERE analysis_date = :d
        """, {"d": expected_trade_date})
        ar = analysis_rows[0] if analysis_rows else {}
        payload["analysis"] = {
            "date": expected_trade_date,
            "count": int(ar.get("analysis_count") or 0),
            "latest_updated_at": str(ar.get("latest_updated_at") or ""),
        }
    except Exception as exc:
        payload["analysis"] = {"date": expected_trade_date, "count": 0, "error": str(exc)}

    try:
        news_rows = _read_sql("""
            SELECT COUNT(*) AS news_count, MAX(publish_time) AS latest_news_time
            FROM st_news_flash
            WHERE publish_time >= CONCAT(:d, ' 00:00:00')
              AND publish_time <= :execution_time
        """, {"d": expected_trade_date, "execution_time": execution_time[:19]})
        nr = news_rows[0] if news_rows else {}
        payload["news"] = {
            "from_date": expected_trade_date,
            "cutoff_time": execution_time[:19],
            "count": int(nr.get("news_count") or 0),
            "latest_news_time": str(nr.get("latest_news_time") or ""),
        }
    except Exception as exc:
        payload["news"] = {
            "from_date": expected_trade_date,
            "cutoff_time": execution_time[:19],
            "count": 0,
            "error": str(exc),
        }

    payload["has_recommendation"] = bool((payload.get("recommendation") or {}).get("count"))
    if not check_readiness and payload["has_recommendation"]:
        payload["ready"] = True
        payload["ready_source"] = "existing_recommendation"
    try:
        from tools.repair_recommendation_data import coverage_report

        payload["data_readiness"] = coverage_report(engine, expected_trade_date)
    except Exception as exc:
        payload["data_readiness"] = {
            "status": "unknown",
            "trade_date": expected_trade_date,
            "error": str(exc)[:500],
        }
    payload["strict_ok"] = bool(payload["ready"] and check_readiness)
    return payload


@router.get("/hot-data/recommended-stocks/gate")
def recommended_stocks_gate(
    execution_time: str = Query(default=""),
    min_kline_coverage: float = Query(default=0.80, ge=0, le=1),
    target_trade_date: str = Query(default=""),
    check_readiness: bool = Query(default=True),
):
    """Check the strict previous-trading-day gate for AI recommendations."""
    try:
        return _recommendation_gate_status(
            execution_time=execution_time,
            min_kline_coverage=min_kline_coverage,
            target_trade_date=target_trade_date,
            check_readiness=check_readiness,
        )
    except Exception as e:
        return {
            "status": "error",
            "ready": False,
            "strict_ok": False,
            "error": str(e),
        }


def _set_recommendation_progress(**payload) -> None:
    base = {
        "status": "idle",
        "percent": 0,
        "step": "",
        "total": 0,
        "done": 0,
        "passed": 0,
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    base.update(payload)
    _cache_set("rec_screen_progress", base)


def _ensure_recommended_run_history_table() -> None:
    """Read-only runtime proof; release migration owns every DDL operation."""
    engine = get_engine()
    engine_key = id(engine)
    with _recommended_history_schema_lock:
        if engine_key in _recommended_history_schema_ready_engines:
            return
        validate_recommended_run_history_schema(engine)
        _recommended_history_schema_ready_engines.add(engine_key)


def _recommendation_build_sha() -> str | None:
    value = str(
        os.environ.get("PROBIGA_SCHEDULER_BUILD_SHA")
        or os.environ.get("PROBIGA_BUILD_COMMIT_SHA")
        or os.environ.get("PROBIGA_EXPECTED_GIT_SHA")
        or ""
    ).strip().lower()
    return value if re.fullmatch(r"[0-9a-f]{40}", value) else None


def _recommended_run_history_start(
    *,
    trade_date: str,
    min_score: float,
    top_n: int,
    strict_prev_trade_day: bool,
    execution_time: str,
    message: str = "",
    status: str = "running",
    run_uid: str | None = None,
    trigger_source: str = "scheduled",
    scheduler_job_id: str = "",
) -> str:
    import uuid

    run_uid = str(run_uid or uuid.uuid4().hex).strip().lower()
    if not re.fullmatch(r"[0-9a-f]{32}", run_uid):
        raise ValueError("recommendation run_uid must be 32 lowercase hex characters")
    scheduler_job_id = str(scheduler_job_id or "").strip().lower()
    if scheduler_job_id and (
        not re.fullmatch(r"[0-9a-f]{32}", scheduler_job_id)
        or scheduler_job_id != run_uid
    ):
        raise ValueError(
            "recommendation scheduler_job_id must equal the 32-hex run_uid"
        )
    trigger_source = str(trigger_source or "scheduled").strip().lower()
    if trigger_source not in {"scheduled", "manual"}:
        raise ValueError("recommendation trigger_source is invalid")
    build_sha = _recommendation_build_sha()
    scheduler_env_uid = str(
        os.environ.get("PROBIGA_SCHEDULER_HISTORY_RUN_UID") or ""
    ).strip().lower()
    production = (
        str(os.environ.get("PROBIGA_DEPLOYMENT_MODE") or "").strip().lower()
        == "production"
    )
    if production or scheduler_env_uid:
        if (
            scheduler_env_uid
            and (
                not re.fullmatch(r"[0-9a-f]{32}", scheduler_env_uid)
                or scheduler_env_uid != run_uid
            )
        ):
            raise RuntimeError(
                "recommendation start scheduler environment identity differs"
            )
        if scheduler_job_id != run_uid:
            raise RuntimeError(
                "recommendation start requires the scheduler audit identity"
            )
        if not build_sha:
            raise RuntimeError(
                "recommendation start requires the production build identity"
            )
    _ensure_recommended_run_history_table()
    affected = _exec_sql("""
        INSERT INTO st_recommended_run_history
        (run_uid, trade_date, status, min_score, top_n, strict_prev_trade_day,
         execution_time, started_at, progress_percent, done_count, message,
         trigger_source, scheduler_job_id, host_name, build_sha)
        VALUES (:uid, :trade_date, :status, :min_score, :top_n, :strict_prev,
                :execution_time, NOW(), :progress_percent, 0, :message,
                :trigger_source, :scheduler_job_id, :host_name, :build_sha)
    """, {
        "uid": run_uid,
        "status": status[:20] if status else "running",
        "trade_date": trade_date,
        "min_score": float(min_score),
        "top_n": int(top_n),
        "strict_prev": 1 if strict_prev_trade_day else 0,
        "execution_time": (
            execution_time[:19].replace("T", " ")
            if execution_time
            else None
        ),
        "progress_percent": 5 if status in {"queued", "submitted"} else 0,
        "message": message[:500] if message else "",
        "trigger_source": trigger_source,
        "scheduler_job_id": scheduler_job_id or None,
        "host_name": gethostname()[:128],
        "build_sha": build_sha,
    })
    if affected != 1:
        raise RuntimeError(
            "recommendation history start was not persisted exactly once"
        )
    return run_uid


def _recommended_run_history_update(
    run_uid: str,
    *,
    status: str = "running",
    payload: dict | None = None,
) -> bool:
    if not run_uid:
        return False
    payload = payload or {}
    try:
        _ensure_recommended_run_history_table()
        affected = _exec_sql("""
            UPDATE st_recommended_run_history
            SET status = COALESCE(:status, status),
                progress_percent = COALESCE(:progress_percent, progress_percent),
                done_count = COALESCE(:done_count, done_count),
                total = COALESCE(:total, total),
                passed = COALESCE(:passed, passed),
                flow_date = COALESCE(:flow_date, flow_date),
                hot_date = COALESCE(:hot_date, hot_date),
                market_mood_score = COALESCE(:market_mood_score, market_mood_score),
                message = COALESCE(:message, message),
                error = COALESCE(:error, error),
                scheduler_job_id = COALESCE(:scheduler_job_id, scheduler_job_id)
            WHERE run_uid = :uid
        """, {
            "uid": run_uid,
            "status": status[:20] if status else None,
            "progress_percent": payload.get("progress_percent"),
            "done_count": payload.get("done_count"),
            "total": payload.get("total"),
            "passed": payload.get("passed"),
            "flow_date": str(payload.get("flow_date") or "")[:20] if "flow_date" in payload else None,
            "hot_date": str(payload.get("hot_date") or "")[:20] if "hot_date" in payload else None,
            "market_mood_score": payload.get("market_mood_score"),
            "message": str(payload.get("message") or "")[:500] if "message" in payload else None,
            "error": str(payload.get("error") or "")[:500] if "error" in payload else None,
            "scheduler_job_id": (
                str(payload.get("scheduler_job_id") or "")[:64]
                if "scheduler_job_id" in payload
                else None
            ),
        })
        return affected == 1
    except Exception as exc:
        _record_fallback('_recommended_run_history_update', exc)
        return False


def _recommended_run_history_finish(
    run_uid: str,
    *,
    status: str,
    payload: dict | None = None,
    expected_build_sha: str | None = None,
) -> dict:
    run_uid = str(run_uid or "").strip().lower()
    if not re.fullmatch(r"[0-9a-f]{32}", run_uid):
        raise ValueError("recommendation terminal run_uid is invalid")
    if status not in {"done", "error", "cancelled"}:
        raise ValueError("recommendation terminal status is invalid")
    production = str(os.environ.get("PROBIGA_DEPLOYMENT_MODE") or "").strip().lower() == "production"
    scheduler_env_uid = str(os.environ.get("PROBIGA_SCHEDULER_HISTORY_RUN_UID") or "").strip().lower()
    if scheduler_env_uid and (
        not re.fullmatch(r"[0-9a-f]{32}", scheduler_env_uid) or scheduler_env_uid != run_uid
    ):
        raise RuntimeError("recommendation terminal scheduler environment identity differs")
    # Historical reconciliation is bound to the producing scheduler receipt.
    build_sha = _recommendation_build_sha() if expected_build_sha is None else expected_build_sha
    if expected_build_sha is not None and not re.fullmatch(r"[0-9a-f]{40}", expected_build_sha):
        raise ValueError("recommendation terminal scheduler build identity invalid")
    if production and not build_sha:
        raise RuntimeError("recommendation terminal build identity unavailable")
    payload = payload or {}
    progress_percent = payload.get("progress_percent")
    if progress_percent is None and status == "done":
        progress_percent = 100
    done_count = payload.get("done_count")
    if done_count is None and status == "done":
        done_count = payload.get("total")
    _ensure_recommended_run_history_table()
    affected = _exec_sql("""
        UPDATE st_recommended_run_history
        SET status = :status,
            trade_date = COALESCE(:trade_date, trade_date),
            finished_at = COALESCE(:finished_at, NOW()),
            duration_seconds = TIMESTAMPDIFF(SECOND, started_at, COALESCE(:finished_at, NOW())),
            progress_percent = COALESCE(:progress_percent, progress_percent),
            done_count = COALESCE(:done_count, done_count),
            total = COALESCE(:total, total),
            passed = COALESCE(:passed, passed),
            flow_date = COALESCE(:flow_date, flow_date),
            hot_date = COALESCE(:hot_date, hot_date),
            market_mood_score = COALESCE(:market_mood_score, market_mood_score),
            message = :message,
            error = :error
        WHERE run_uid = :uid
          AND (:build_sha IS NULL OR build_sha = :build_sha)
          AND (:require_scheduler = 0 OR scheduler_job_id = :uid)
    """, {
        "uid": run_uid,
        "status": status,
        "build_sha": build_sha,
        "require_scheduler": int(bool(production or scheduler_env_uid or expected_build_sha)),
        "finished_at": payload.get("finished_at"),
        "trade_date": payload.get("trade_date"),
        "progress_percent": progress_percent,
        "done_count": done_count,
        "total": payload.get("total"),
        "passed": payload.get("passed"),
        "flow_date": str(payload.get("flow_date") or "")[:20] if "flow_date" in payload else None,
        "hot_date": str(payload.get("hot_date") or "")[:20] if "hot_date" in payload else None,
        "market_mood_score": payload.get("market_mood_score"),
        "message": str(payload.get("message") or "")[:500],
        "error": str(payload.get("error") or "")[:500],
    })
    if affected != 1:
        raise RuntimeError(
            "recommendation terminal state was not updated exactly once"
        )
    rows = _read_sql("""
        SELECT run_uid, status, scheduler_job_id, build_sha,
               trigger_source, finished_at
        FROM st_recommended_run_history
        WHERE run_uid=:run_uid
        LIMIT 2
    """, {"run_uid": run_uid})
    if len(rows) != 1:
        raise RuntimeError(
            "recommendation terminal state could not be read back exactly once"
        )
    row = rows[0]
    scheduler_job_id = str(row.get("scheduler_job_id") or "").strip().lower()
    if scheduler_job_id != run_uid and (production or scheduler_env_uid):
        raise RuntimeError(
            "recommendation terminal scheduler identity differs"
        )
    row_build_sha = str(row.get("build_sha") or "").strip().lower()
    if build_sha and row_build_sha != build_sha:
        raise RuntimeError("recommendation terminal build identity differs")
    if (
        str(row.get("run_uid") or "").strip().lower() != run_uid
        or str(row.get("status") or "") != status
        or row.get("finished_at") is None
    ):
        raise RuntimeError("recommendation terminal receipt differs")
    return dict(row)


def _recommended_run_history_reconcile_scheduler_terminal() -> None:
    """Close rows only from the exact scheduler audit terminal receipt."""
    try:
        _ensure_recommended_run_history_table()
        rows = _read_sql("""
            SELECT r.run_uid, r.scheduler_job_id,
                   h.build_sha AS scheduler_build_sha,
                   h.status AS scheduler_status,
                   h.finished_at AS scheduler_finished_at,
                   h.output AS scheduler_output
            FROM st_recommended_run_history r
            JOIN st_scheduled_task_history h
              ON h.run_uid = r.scheduler_job_id
             AND h.run_uid = r.run_uid
            WHERE r.status IN ('running', 'submitted')
              AND h.finished_at IS NOT NULL
              AND h.status IN ('success', 'failed', 'timeout', 'stopped', 'blocked')
            ORDER BY h.finished_at ASC
            LIMIT 20
        """, {})
    except Exception as exc:
        _record_fallback(
            '_recommended_run_history_reconcile_scheduler_terminal',
            exc,
        )
        return
    for row in rows:
        scheduler_status = str(row.get("scheduler_status") or "")
        if scheduler_status == "success":
            status = "done"
            message = "生产调度任务已完成（由调度审计回执收口）"
            error = ""
        elif scheduler_status == "stopped":
            status = "cancelled"
            message = "生产调度任务已停止"
            error = str(row.get("scheduler_output") or "")[-500:]
        else:
            status = "error"
            message = f"生产调度任务终态：{scheduler_status}"
            error = str(row.get("scheduler_output") or "")[-500:]
        _recommended_run_history_finish(
            str(row.get("run_uid") or ""),
            status=status,
            expected_build_sha=str(row.get("scheduler_build_sha") or ""),
            payload={"message": message, "error": error, "finished_at": row.get("scheduler_finished_at")},
        )


def _recommended_history_rows(run_uid: str = "", *, limit: int = 1) -> list[dict]:
    where = "WHERE r.run_uid=:run_uid" if run_uid else ""
    rows = _read_sql(f"""
        SELECT r.id, r.run_uid, r.trade_date, r.status, r.min_score, r.top_n, r.strict_prev_trade_day,
               r.execution_time, r.started_at, r.finished_at, r.duration_seconds,
               r.progress_percent, r.done_count, r.total, r.passed,
               r.flow_date, r.hot_date, r.market_mood_score, r.message, r.error,
               r.trigger_source, r.scheduler_job_id, r.host_name, r.build_sha,
               h.status AS scheduler_status, h.finished_at AS scheduler_finished_at,
               h.duration AS scheduler_duration_seconds,
               SUBSTR(h.output, -500) AS scheduler_output
        FROM st_recommended_run_history r
        LEFT JOIN st_scheduled_task_history h
          ON h.run_uid=r.run_uid AND h.run_uid=r.scheduler_job_id AND h.build_sha=r.build_sha
        {where} ORDER BY r.started_at DESC, r.id DESC LIMIT :limit
    """, {"run_uid": run_uid, "limit": limit})
    for row in rows:
        status = row.pop("scheduler_status", None)
        finished = row.pop("scheduler_finished_at", None)
        duration = row.pop("scheduler_duration_seconds", None)
        output = row.pop("scheduler_output", None)
        if row.get("status") not in {"running", "submitted"} or not finished:
            continue
        if status in {"success", "failed", "timeout", "stopped", "blocked"}:
            row.update(status="done" if status == "success" else "cancelled" if status == "stopped" else "error",
                       finished_at=finished, duration_seconds=duration,
                       message=f"生产调度任务终态：{status}", error="" if status == "success" else str(output or ""))
            if status == "success":
                row["progress_percent"] = 100
    return rows


def _recommended_history_progress(run_uid: str = "") -> dict | None:
    try:
        _ensure_recommended_run_history_table()
        rows = _recommended_history_rows(run_uid)
        if not rows:
            return None
        row = rows[0]
        stored_status = str(row.get("status") or "idle")
        legacy_queued = stored_status == "queued"
        status = "cancelled" if legacy_queued else stored_status
        is_running = status in {"running", "submitted"}
        is_active = is_running
        fallback_percent = 20 if status == "running" else (1 if status == "submitted" else (100 if status == "done" else 0))
        try:
            percent = int(row.get("progress_percent") if row.get("progress_percent") is not None else fallback_percent)
        except (TypeError, ValueError):
            percent = fallback_percent
        percent = max(0, min(100, percent))
        step = (
            "旧版推荐队列已停用；该任务不会自动恢复，请重新提交"
            if legacy_queued
            else str(row.get("message") or row.get("error") or "")
        )
        if not step:
            step = "生产调度推荐任务运行中" if is_running else status
        done_count = row.get("done_count")
        if done_count is None and status == "done":
            done_count = row.get("total")
        return {
            "status": status,
            "percent": percent,
            "step": step,
            "total": int(row.get("total") or 0),
            "done": int(done_count or 0),
            "passed": int(row.get("passed") or 0),
            "trade_date": str(row.get("trade_date") or "")[:10],
            "min_score": float(row.get("min_score") or 0),
            "top_n": int(row.get("top_n") or 0),
            "strict_prev_trade_day": bool(row.get("strict_prev_trade_day")),
            "execution_time": str(row.get("execution_time") or "")[:19],
            "flow_date": str(row.get("flow_date") or ""),
            "hot_date": str(row.get("hot_date") or ""),
            "market_mood_score": row.get("market_mood_score"),
            "run_uid": str(row.get("run_uid") or ""),
            "started_at": str(row.get("started_at") or "")[:19],
            "finished_at": str(row.get("finished_at") or "")[:19],
            "duration_seconds": row.get("duration_seconds"),
            "error": str(row.get("error") or ""),
            "trigger_source": str(row.get("trigger_source") or ""),
            "scheduler_job_id": str(row.get("scheduler_job_id") or ""),
            "host_name": str(row.get("host_name") or ""),
            "build_sha": str(row.get("build_sha") or ""),
            "is_running": is_active,
            "is_active": is_active,
        }
    except Exception as exc:
        _record_fallback('_recommended_history_progress', exc)
        return None


@router.get("/hot-data/recommended-stocks/progress")
def recommended_stocks_progress():
    """查询 AI 推荐筛选进度"""
    cached = _cache_get("rec_screen_progress", ttl_seconds=7200)
    if cached is not None:
        if isinstance(cached, dict) and str(cached.get("status") or "") == "protected":
            return {**cached, "is_running": False}
        cached_run_uid = str(cached.get("run_uid") or "") if isinstance(cached, dict) else ""
        history = _recommended_history_progress(cached_run_uid) if cached_run_uid else None
        latest_history = _recommended_history_progress()
        if (
            latest_history
            and latest_history.get("run_uid")
            and latest_history.get("run_uid") != cached_run_uid
        ):
            return latest_history
        if history and history.get("run_uid"):
            history_status = str(history.get("status") or "")
            cached_status = str(cached.get("status") or "") if isinstance(cached, dict) else ""
            cached_percent = int(cached.get("percent") or 0) if isinstance(cached, dict) else 0
            history_percent = int(history.get("percent") or 0)
            if history_status in {"done", "error", "protected"}:
                return history
            if cached_status != history_status:
                return history
            if history_status == "running" and history_percent >= cached_percent:
                return history
        return {
            **cached,
            "is_running": (
                _job_is_running("recommended_stocks")
                or bool(history and history.get("is_running"))
            ),
        }
    history = _recommended_history_progress()
    if history:
        return history
    return {"status": "idle", "percent": 0, "step": "未启动", "is_running": False}


@router.get("/hot-data/recommended-stocks/run-history")
def recommended_stocks_run_history(limit: int = Query(default=10, ge=1, le=50)):
    """查询 AI 推荐筛选执行历史"""
    try:
        _ensure_recommended_run_history_table()
        rows = _recommended_history_rows(limit=limit)
        return {"status": "READY", "data": rows, "total": len(rows)}
    except Exception as exc:
        _record_fallback("recommended_stocks_run_history", exc)
        return {
            "status": "DATA_UNAVAILABLE",
            "data": [],
            "total": 0,
            "error_code": "recommended_run_history_unavailable",
            "message": "筛选执行记录暂不可用，系统正在修复数据结构。",
        }


def _active_recommended_run() -> dict | None:
    try:
        _recommended_run_history_reconcile_scheduler_terminal()
        _ensure_recommended_run_history_table()
        rows = _read_sql("""
            SELECT run_uid, trade_date, status, min_score, top_n, strict_prev_trade_day,
                   execution_time, started_at, message
            FROM st_recommended_run_history
            WHERE status IN ('running', 'submitted')
              AND started_at >= DATE_SUB(NOW(), INTERVAL 12 HOUR)
            ORDER BY started_at DESC, id DESC
            LIMIT 1
        """, {})
        return rows[0] if rows else None
    except Exception as exc:
        _record_fallback('_active_recommended_run', exc)
        return None


def _manual_recommendation_script_args(
    *,
    trade_date: str,
    min_score: float,
    top_n: int,
    execution_time: str,
    min_kline_coverage: float,
    run_uid: str,
) -> str:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", trade_date):
        raise ValueError("resolved recommendation trade date is invalid")
    if not re.fullmatch(r"[0-9a-f]{32}", run_uid):
        raise ValueError("recommendation run_uid is invalid")
    execution_token = execution_time
    tokens = [
        "--date",
        trade_date,
        "--top-n",
        str(max(20, min(200, int(top_n)))),
        "--min-score",
        format(max(0.0, min(100.0, float(min_score))), ".6g"),
        "--strict-prev-trade-day",
        "--execution-time",
        execution_token,
        "--min-kline-coverage",
        format(max(0.0, min(1.0, float(min_kline_coverage))), ".6g"),
        "--run-uid",
        run_uid,
        "--json",
    ]
    return " ".join(tokens)


def _manual_recommendation_execution_time(value: str) -> str:
    raw = str(value or "").strip()
    if not raw:
        return datetime.now().replace(microsecond=0).isoformat(timespec="seconds")
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError("execution_time must be an ISO local timestamp") from exc
    if parsed.tzinfo is not None:
        raise ValueError("execution_time must not contain a timezone offset")
    return parsed.replace(microsecond=0).isoformat(timespec="seconds")


def _submit_manual_recommended_stocks(
    *,
    trade_date: str,
    min_score: float,
    top_n: int,
    execution_time: str,
    min_kline_coverage: float,
    auto_repair_missing_kline: bool,
    strict_prev_trade_day: bool,
    refresh_realtime: bool,
    date_policy: str,
) -> dict:
    """Reject the retired dynamic-cutoff publisher with a clear contract."""
    import uuid

    # The executable pool is now one fixed daily publication: immutable
    # turnover -> post-close flow -> signed preview -> exact upper-limit
    # evidence -> 22:20 activation.  A button-time cutoff has no matching
    # upper evidence and must never overwrite the verified ACTIVE partition.
    if (
        str(os.environ.get("PROBIGA_DEPLOYMENT_MODE") or "")
        .strip()
        .lower()
        == "production"
    ):
        return {
            "accepted": False,
            "status": "canonical_pool_managed_by_eod_pipeline",
            "date": str(trade_date or "")[:10],
            "job_id": "",
            "run_uid": "",
            "strict_prev_trade_day": True,
            "refresh_realtime": False,
            "use_intraday_current": False,
            "next_refresh_time": "22:20 Asia/Shanghai",
            "error": (
                "正式策略票池由每日22:20固定PIT流水线生成；手动动态截止"
                "重算已停用，以免覆盖已验证票池。"
            ),
        }

    try:
        execution_iso = _manual_recommendation_execution_time(execution_time)
    except ValueError as exc:
        return {
            "accepted": False,
            "status": "invalid_request",
            "job_id": "",
            "run_uid": "",
            "error": str(exc),
        }
    try:
        gate = _recommendation_gate_status(
            execution_time=execution_iso,
            min_kline_coverage=min_kline_coverage,
            target_trade_date="",
            check_readiness=True,
        )
    except Exception as exc:
        return {
            "accepted": False,
            "status": "strict_gate_unavailable",
            "job_id": "",
            "run_uid": "",
            "error": str(exc),
        }
    resolved_trade_date = str(gate.get("expected_trade_date") or "")[:10]
    if not gate.get("ready"):
        return {
            "accepted": False,
            "status": "strict_gate_blocked",
            "date": resolved_trade_date,
            "job_id": "",
            "run_uid": "",
            "strict_prev_trade_day": True,
            "refresh_realtime": False,
            "use_intraday_current": False,
            "gate": gate,
            "error": str(
                gate.get("error")
                or "上一完整交易日数据未通过严格就绪检查"
            ),
        }

    run_uid = uuid.uuid4().hex
    script_args = _manual_recommendation_script_args(
        trade_date=resolved_trade_date,
        min_score=min_score,
        top_n=top_n,
        execution_time=execution_iso,
        min_kline_coverage=min_kline_coverage,
        run_uid=run_uid,
    )
    try:
        _recommended_run_history_start(
            run_uid=run_uid,
            trade_date=resolved_trade_date,
            min_score=min_score,
            top_n=top_n,
            strict_prev_trade_day=True,
            execution_time=execution_iso,
            message="AI 推荐任务待生产调度器接管",
            status="submitted",
            trigger_source="manual",
            scheduler_job_id=run_uid,
        )
    except Exception as exc:
        return {
            "accepted": False,
            "status": "recommendation_audit_unavailable",
            "date": resolved_trade_date,
            "job_id": "",
            "run_uid": run_uid,
            "strict_prev_trade_day": True,
            "refresh_realtime": False,
            "use_intraday_current": False,
            "error": str(exc),
        }

    try:
        launch = _launch_registered_scheduler_task(
            task_type="analysis_premarket_external",
            expected_script_path="tools/run_ai_recommendation_premarket.py",
            script_args_override=script_args,
            validation_profile="analysis_web_manual_v1",
            scheduler_history_uid=run_uid,
        )
    except Exception as exc:
        launch = {
            "accepted": False,
            "status": "scheduler_launch_error",
            "job_id": "",
            "error": str(exc),
        }
    if not launch.get("accepted"):
        _recommended_run_history_finish(
            run_uid,
            status="error",
            payload={
                "trade_date": resolved_trade_date,
                "message": "生产调度器拒绝 AI 推荐任务",
                "error": str(
                    launch.get("error")
                    or launch.get("status")
                    or "scheduler rejected launch"
                ),
            },
        )
        return {
            **launch,
            "accepted": False,
            "date": resolved_trade_date,
            "run_uid": run_uid,
            "strict_prev_trade_day": True,
            "refresh_realtime": False,
            "use_intraday_current": False,
            "gate": gate,
        }

    scheduler_job_id = str(launch.get("job_id") or "")
    if scheduler_job_id != run_uid:
        task_id = launch.get("task_id")
        stop_result: dict = {
            "accepted": False,
            "status": "invalid_task_identity",
            "process_killed": False,
        }
        try:
            if task_id is not None:
                stop_result = dict(
                    request_stop_owned_scheduler_task(int(task_id))
                )
        except Exception as exc:
            stop_result = {
                "accepted": False,
                "status": "stop_failed",
                "process_killed": False,
                "error": str(exc),
            }
        _recommended_run_history_finish(
            run_uid,
            status="error",
            payload={
                "trade_date": resolved_trade_date,
                "message": "生产调度器返回了不同的审计任务编号",
                "error": (
                    f"expected={run_uid}; returned={scheduler_job_id or '<empty>'}; "
                    f"stop_status={stop_result.get('status') or 'unknown'}"
                ),
            },
        )
        stopped_exact_job = bool(
            stop_result.get("accepted")
            and stop_result.get("process_killed")
            and str(stop_result.get("job_id") or "") == scheduler_job_id
        )
        if not stopped_exact_job:
            raise RuntimeError(
                "scheduler returned a different pre-bound audit identity and "
                "the exact child termination was not confirmed"
            )
        return {
            **launch,
            "accepted": False,
            "status": "audit_identity_mismatch",
            "date": resolved_trade_date,
            "run_uid": run_uid,
            "scheduler_job_id": scheduler_job_id,
            "stop": stop_result,
            "error": "scheduler returned a different pre-bound audit identity",
        }
    response = {
        **launch,
        "accepted": True,
        "status": "running",
        "date": resolved_trade_date,
        "run_uid": run_uid,
        "scheduler_job_id": scheduler_job_id,
        "audit_linked": True,
        "strict_prev_trade_day": True,
        "refresh_realtime": False,
        "use_intraday_current": False,
        "gate": gate,
        "ignored_request": {
            "trade_date": str(trade_date or "")[:10],
            "strict_prev_trade_day": bool(strict_prev_trade_day),
            "refresh_realtime": bool(refresh_realtime),
            "date_policy": str(date_policy or ""),
            "auto_repair_missing_kline": bool(auto_repair_missing_kline),
        },
        "note": (
            "已提交生产调度器；仅使用上一完整交易日数据，"
            f"任务编号 {scheduler_job_id}"
        ),
    }
    return response


@router.post("/hot-data/recommended-stocks/run")
def run_recommended_stocks(
    trade_date: str = Query(default=""),
    min_score: float = Query(default=62.0, ge=0, le=100),
    top_n: int = Query(default=80, ge=20, le=200),
    strict_prev_trade_day: bool = Query(default=False),
    execution_time: str = Query(default=""),
    min_kline_coverage: float = Query(default=0.80, ge=0, le=1),
    auto_repair_missing_kline: bool = Query(default=True),
    refresh_realtime: bool = Query(default=True),
    date_policy: str = Query(default="auto"),
):
    """通过唯一生产调度任务运行上一完整交易日 AI 推荐。"""
    return _submit_manual_recommended_stocks(
        trade_date=trade_date,
        min_score=min_score,
        top_n=top_n,
        execution_time=execution_time,
        min_kline_coverage=min_kline_coverage,
        auto_repair_missing_kline=auto_repair_missing_kline,
        strict_prev_trade_day=strict_prev_trade_day,
        refresh_realtime=refresh_realtime,
        date_policy=date_policy,
    )


def _compute_mainforce_behavior_fast(
    stock_code: str,
    trade_date: str = None,
    *,
    resolved_trade_date: str | None = None,
) -> dict:
    """Fast mainforce view based on snapshot + recent capital flow.

    This path avoids sm_stock_kline, which is frequently blocked by metadata locks
    during ingestion and should not sit on the interactive UI critical path.
    """
    requested_trade_date = str(trade_date or date.today().isoformat()).strip()[:10]
    trade_date = resolved_trade_date or _latest_market_analysis_date(requested_trade_date)
    name_rows = _read_sql("SELECT short_name FROM si_all_code WHERE stock_code = :c", {"c": stock_code})
    short_name = name_rows[0]["short_name"] if name_rows else stock_code

    snapshot_rows = _read_sql("""
        SELECT stock_code, short_name, trade_date, price, change_pct, change_3d, change_5d, change_10d,
               turnover_ratio, amount, main_net_inflow, max_net_inflow, lg_net_inflow, mid_net_inflow, sm_net_inflow
        FROM sm_stock_snapshot
        WHERE stock_code = :c AND trade_date = :td
        LIMIT 1
    """, {"c": stock_code, "td": trade_date})
    snapshot = snapshot_rows[0] if snapshot_rows else {}
    if snapshot.get("short_name"):
        short_name = snapshot.get("short_name")

    data_basis = "行情快照"
    if not snapshot:
        kline_rows = _read_sql("""
            SELECT trade_date, close, amount, change_pct, turnover_ratio
            FROM sm_stock_kline
            WHERE stock_code = :c AND k_type = 1 AND trade_date <= :td
            ORDER BY trade_date DESC
            LIMIT 11
        """, {"c": stock_code, "td": trade_date})
        klines = list(reversed(kline_rows)) if kline_rows else []
        if klines:
            latest_k = klines[-1]

            def _period_change(days: int) -> float:
                if len(klines) <= days:
                    return 0.0
                base = float(klines[-1 - days].get("close") or 0)
                close = float(latest_k.get("close") or 0)
                return (close / base - 1.0) * 100 if base > 0 and close > 0 else 0.0

            snapshot = {
                "stock_code": stock_code,
                "short_name": short_name,
                "trade_date": str(latest_k.get("trade_date") or trade_date)[:10],
                "price": latest_k.get("close"),
                "change_pct": latest_k.get("change_pct"),
                "change_3d": _period_change(3),
                "change_5d": _period_change(5),
                "change_10d": _period_change(10),
                "turnover_ratio": latest_k.get("turnover_ratio"),
                "amount": latest_k.get("amount"),
                "main_net_inflow": 0,
                "max_net_inflow": 0,
                "lg_net_inflow": 0,
                "mid_net_inflow": 0,
                "sm_net_inflow": 0,
            }
            trade_date = str(snapshot.get("trade_date") or trade_date)[:10]
            data_basis = "日K线"

    flow_rows = _read_sql("""
        SELECT trade_date, main_net_inflow, max_net_inflow, lg_net_inflow, mid_net_inflow, sm_net_inflow
        FROM sm_stock_capital_flow_daily
        WHERE stock_code = :c AND trade_date <= :td
        ORDER BY trade_date DESC
        LIMIT 20
    """, {"c": stock_code, "td": trade_date})
    flows = list(reversed(flow_rows)) if flow_rows else []
    flow_dates = [str(r["trade_date"])[:10] for r in flows]
    main_flows = [float(r.get("main_net_inflow") or 0) for r in flows]
    sm_flows = [float(r.get("sm_net_inflow") or 0) for r in flows]

    holder_rows = _read_sql("""
        SELECT holder_num, holder_num_change, holder_num_ratio, avg_free_shares
        FROM si_stock_holder WHERE stock_code = :c
        ORDER BY report_date DESC LIMIT 2
    """, {"c": stock_code})
    holder = holder_rows[0] if holder_rows else {}
    holder_change = float(holder.get("holder_num_ratio") or 0) if holder else 0

    lhb_rows = _read_sql("""
        SELECT COUNT(*) AS cnt, SUM(a_net_amount) AS inst_net_buy
        FROM st_a_list_daily
        WHERE stock_code = :c AND trade_date >= DATE_SUB(:td, INTERVAL 30 DAY)
    """, {"c": stock_code, "td": trade_date})
    lhb = lhb_rows[0] if lhb_rows else {}
    lhb_count = int(lhb.get("cnt") or 0)
    lhb_net_buy = float(lhb.get("inst_net_buy") or 0)

    price_chg = float(snapshot.get("change_pct") or 0)
    chg3 = float(snapshot.get("change_3d") or 0)
    chg5 = float(snapshot.get("change_5d") or 0)
    chg10 = float(snapshot.get("change_10d") or 0)
    turnover_ratio = float(snapshot.get("turnover_ratio") or 0)
    amount = float(snapshot.get("amount") or 0)
    day_main_flow = float(snapshot.get("main_net_inflow") or (main_flows[-1] if main_flows else 0))

    vp_score = 50
    vp_direction = "中性"
    if day_main_flow > 0 and -2 <= price_chg <= 4:
        vp_score = 72
        vp_direction = "建仓"
        vp_detail = f"当日主力净流入{day_main_flow/1e8:.2f}亿，股价变动{price_chg:+.1f}%，量价配合偏吸筹"
    elif day_main_flow < 0 and price_chg >= 4:
        vp_score = 30
        vp_direction = "出货"
        vp_detail = f"当日主力净流出{abs(day_main_flow)/1e8:.2f}亿，但股价上涨{price_chg:+.1f}%，高位承接偏弱"
    elif price_chg < 0 and turnover_ratio <= 3:
        vp_score = 61
        vp_direction = "洗盘"
        vp_detail = f"当日回调{price_chg:+.1f}%，换手率{turnover_ratio:.2f}%，缩量震荡偏洗盘"
    elif price_chg > 0 and turnover_ratio >= 5 and amount > 1e8:
        vp_score = 64
        vp_direction = "建仓"
        vp_detail = f"当日上涨{price_chg:+.1f}%，换手率{turnover_ratio:.2f}%，成交额{amount/1e8:.1f}亿"
    else:
        vp_detail = f"当日涨跌{price_chg:+.1f}%，换手率{turnover_ratio:.2f}%，暂无强量价背离"

    cf_score = 50
    cf_direction = "中性"
    flow_5d = sum(main_flows[-5:]) if len(main_flows) >= 5 else sum(main_flows)
    flow_10d = sum(main_flows[-10:]) if len(main_flows) >= 10 else sum(main_flows)
    sm_5d = sum(sm_flows[-5:]) if len(sm_flows) >= 5 else sum(sm_flows)
    consecutive_in = 0
    for flow in main_flows[::-1]:
        if flow > 0:
            consecutive_in += 1
        else:
            break
    consecutive_out = 0
    for flow in main_flows[::-1]:
        if flow < 0:
            consecutive_out += 1
        else:
            break
    if flow_5d > 0 and flow_10d >= 0:
        cf_score = 68 + min(12, consecutive_in * 3)
        cf_direction = "建仓"
        cf_detail = f"5日主力净流入{flow_5d/1e8:.2f}亿，10日净流入{flow_10d/1e8:.2f}亿"
    elif flow_5d < 0 and sm_5d > 0:
        cf_score = 24
        cf_direction = "出货"
        cf_detail = f"5日主力净流出{abs(flow_5d)/1e8:.2f}亿，散户净流入{sm_5d/1e8:.2f}亿"
    elif consecutive_out >= 3:
        cf_score = 28
        cf_direction = "出货"
        cf_detail = f"主力连续{consecutive_out}日净流出"
    elif consecutive_in >= 3:
        cf_score = 76
        cf_direction = "建仓"
        cf_detail = f"主力连续{consecutive_in}日净流入"
    else:
        cf_detail = f"5日主力净流入{flow_5d/1e8:.2f}亿，方向暂不明确"

    kl_score = 50
    kl_direction = "中性"
    momentum = chg10 * 0.25 + chg5 * 0.45 + chg3 * 0.3
    if 3 <= chg5 <= 18 and chg10 > 0:
        kl_score = 66
        kl_direction = "建仓"
        kl_detail = f"3/5/10日涨幅为{chg3:+.1f}% / {chg5:+.1f}% / {chg10:+.1f}%，趋势温和上行"
    elif chg3 < 0 and chg10 > 0:
        kl_score = 60
        kl_direction = "洗盘"
        kl_detail = f"短线3日回调{chg3:+.1f}%，但10日仍上涨{chg10:+.1f}%，偏趋势内洗盘"
    elif chg10 < -8:
        kl_score = 30
        kl_direction = "出货"
        kl_detail = f"10日跌幅{chg10:+.1f}%，趋势明显走弱"
    elif chg5 > 20 and day_main_flow < 0:
        kl_score = 34
        kl_direction = "出货"
        kl_detail = f"5日涨幅{chg5:+.1f}%过快，且资金转弱，警惕冲高派发"
    else:
        kl_detail = f"3/5/10日涨幅为{chg3:+.1f}% / {chg5:+.1f}% / {chg10:+.1f}%"

    chip_score = 50
    chip_direction = "中性"
    if holder_change < -5:
        chip_score = 78
        chip_direction = "建仓"
        chip_detail = f"股东人数减少{abs(holder_change):.1f}%，筹码集中明显"
    elif holder_change > 5:
        chip_score = 28
        chip_direction = "出货"
        chip_detail = f"股东人数增加{holder_change:.1f}%，筹码趋于分散"
    elif turnover_ratio <= 2.5 and chg5 >= 0:
        chip_score = 63
        chip_direction = "建仓"
        chip_detail = f"换手率{turnover_ratio:.2f}%偏低，筹码稳定"
    elif turnover_ratio >= 8 and price_chg > 0:
        chip_score = 36
        chip_direction = "出货"
        chip_detail = f"换手率{turnover_ratio:.2f}%偏高，高位换手较剧烈"
    else:
        chip_detail = f"换手率{turnover_ratio:.2f}%，股东变化{holder_change:+.1f}%"

    inst_score = 50
    inst_direction = "中性"
    if lhb_count > 0 and lhb_net_buy > 0:
        inst_score = 72
        inst_direction = "建仓"
        inst_detail = f"近30日{lhb_count}次龙虎榜，机构净买入{lhb_net_buy/1e8:.2f}亿"
    elif lhb_count > 0 and lhb_net_buy < 0:
        inst_score = 26
        inst_direction = "出货"
        inst_detail = f"近30日{lhb_count}次龙虎榜，机构净卖出{abs(lhb_net_buy)/1e8:.2f}亿"
    else:
        inst_detail = "近30日无显著龙虎榜机构信号"

    evidence: list[dict[str, object]] = []

    def _add_evidence(kind: str, direction: str, strength: int, text: str) -> None:
        evidence.append({
            "kind": kind,
            "direction": direction,
            "strength": max(0, min(100, int(strength))),
            "text": text,
        })

    flow_ratio = (day_main_flow / amount * 100) if amount else 0
    if day_main_flow > 0:
        _add_evidence("当日资金", "建仓", 60 + min(30, abs(flow_ratio) * 2), f"主力净流入{day_main_flow/1e8:.2f}亿，占成交额{flow_ratio:.1f}%")
    elif day_main_flow < 0:
        _add_evidence("当日资金", "出货", 60 + min(30, abs(flow_ratio) * 2), f"主力净流出{abs(day_main_flow)/1e8:.2f}亿，占成交额{abs(flow_ratio):.1f}%")
    if consecutive_in >= 3:
        _add_evidence("连续资金", "建仓", 70 + min(20, consecutive_in * 4), f"主力连续{consecutive_in}日净流入")
    if consecutive_out >= 3:
        _add_evidence("连续资金", "出货", 70 + min(20, consecutive_out * 4), f"主力连续{consecutive_out}日净流出")
    if flow_5d < 0 and sm_5d > 0:
        _add_evidence("对手盘", "出货", 82, f"5日主力流出{abs(flow_5d)/1e8:.2f}亿，散户流入{sm_5d/1e8:.2f}亿")
    if chg3 < 0 and chg10 > 0:
        _add_evidence("趋势回撤", "洗盘", 70, f"3日回调{chg3:+.1f}%，10日仍上涨{chg10:+.1f}%")
    if chg5 > 20 and day_main_flow < 0:
        _add_evidence("冲高派发", "出货", 78, f"5日涨幅{chg5:+.1f}%过快且资金转弱")
    if 3 <= chg5 <= 18 and chg10 > 0 and flow_5d >= 0:
        _add_evidence("温和上行", "建仓", 68, f"5日涨幅{chg5:+.1f}%，10日趋势向上且资金未明显撤退")
    if turnover_ratio >= 8 and price_chg > 0:
        _add_evidence("高换手", "出货", 66, f"换手率{turnover_ratio:.2f}%偏高，上涨中承接压力需观察")
    elif turnover_ratio <= 2.5 and chg5 >= 0:
        _add_evidence("筹码稳定", "建仓", 62, f"换手率{turnover_ratio:.2f}%偏低，筹码相对稳定")
    if holder_change < -5:
        _add_evidence("筹码集中", "建仓", 80, f"股东人数减少{abs(holder_change):.1f}%")
    elif holder_change > 5:
        _add_evidence("筹码分散", "出货", 78, f"股东人数增加{holder_change:.1f}%")
    if lhb_count > 0 and lhb_net_buy > 0:
        _add_evidence("龙虎榜", "建仓", 72, f"近30日机构净买入{lhb_net_buy/1e8:.2f}亿")
    elif lhb_count > 0 and lhb_net_buy < 0:
        _add_evidence("龙虎榜", "出货", 72, f"近30日机构净卖出{abs(lhb_net_buy)/1e8:.2f}亿")

    weights = {"volume_price": 0.25, "capital_flow": 0.30, "kline_pattern": 0.20,
               "chip_concentration": 0.15, "institutional": 0.10}
    scores = {
        "volume_price": vp_score,
        "capital_flow": cf_score,
        "kline_pattern": kl_score,
        "chip_concentration": chip_score,
        "institutional": inst_score,
    }
    total_score = round(sum(scores[k] * weights[k] for k in weights), 1)

    direction_votes = {"建仓": 0, "洗盘": 0, "出货": 0, "中性": 0}
    for name, direction in [("volume_price", vp_direction), ("capital_flow", cf_direction),
                             ("kline_pattern", kl_direction), ("chip_concentration", chip_direction),
                             ("institutional", inst_direction)]:
        direction_votes[direction] += weights[name]
    if total_score >= 62:
        behavior = "建仓"
    elif total_score <= 38:
        behavior = "出货"
    elif total_score >= 55:
        behavior = "洗盘" if direction_votes["洗盘"] > direction_votes["出货"] else "建仓"
    elif total_score <= 45:
        behavior = "洗盘" if direction_votes["洗盘"] > direction_votes["建仓"] else "出货"
    else:
        if direction_votes["洗盘"] >= direction_votes["建仓"] and direction_votes["洗盘"] >= direction_votes["出货"]:
            behavior = "洗盘"
        elif direction_votes["建仓"] > direction_votes["出货"]:
            behavior = "建仓"
        else:
            behavior = "出货"
    max_vote = max(direction_votes["建仓"], direction_votes["洗盘"], direction_votes["出货"])
    confidence = round(min(92, max_vote * 100 + 18))

    history = []
    history_source = flows[-10:] if flows else []
    for row in history_source:
        row_flow = float(row.get("main_net_inflow") or 0)
        row_score = 50
        if row_flow > 0:
            row_score = 64
        elif row_flow < 0:
            row_score = 36
        row_behavior = "建仓" if row_score >= 60 else "出货" if row_score <= 40 else "洗盘"
        history.append({"date": str(row.get("trade_date") or "")[:10], "score": row_score, "behavior": row_behavior})
    if not history and trade_date:
        history.append({"date": trade_date, "score": total_score, "behavior": behavior})

    return {
        "stock_code": stock_code,
        "short_name": short_name,
        "trade_date": trade_date,
        "behavior": behavior,
        "confidence": confidence,
        "score": total_score,
        "signals": {
            "volume_price": {"score": round(vp_score), "direction": vp_direction, "detail": vp_detail},
            "capital_flow": {"score": round(cf_score), "direction": cf_direction, "detail": cf_detail},
            "kline_pattern": {"score": round(kl_score), "direction": kl_direction, "detail": kl_detail},
            "chip_concentration": {"score": round(chip_score), "direction": chip_direction, "detail": chip_detail},
            "institutional": {"score": round(inst_score), "direction": inst_direction, "detail": inst_detail},
        },
        "evidence": sorted(evidence, key=lambda item: int(item.get("strength") or 0), reverse=True)[:8],
        "history": history,
        "source": "snapshot_fast" if data_basis == "行情快照" else "daily_kline_fast",
        "note": f"基于 {trade_date} 的{data_basis}生成主力快速分析，动量合成值 {momentum:+.1f}。",
    }


def _compute_mainforce_behavior(stock_code: str, trade_date: str = None) -> dict:
    """
    综合 K线形态 + 量价关系 + 资金流向 + 筹码变化 + 龙虎榜 五个维度，
    判断主力当前行为：建仓 / 洗盘 / 出货。
    返回每个信号维度的得分(0-100)和综合判断。
    得分越高越倾向"建仓"，越低越倾向"出货"。
    """
    if not trade_date:
        trade_rows = _read_sql(
            "SELECT trade_date AS d FROM sm_stock_kline WHERE k_type=1 "
            "ORDER BY trade_date DESC LIMIT 1"
        )
        trade_date = str(trade_rows[0]["d"]) if trade_rows and trade_rows[0].get("d") else str(date.today())

    # ── 获取股票名称 ──
    name_rows = _read_sql("SELECT short_name FROM si_all_code WHERE stock_code = :c", {"c": stock_code})
    short_name = name_rows[0]["short_name"] if name_rows else stock_code

    # ── 1. 获取近60日K线（正序） ──
    kline_rows = _read_sql("""
        SELECT trade_date, open, close, high, low, volume, amount, change_pct, turnover_ratio
        FROM sm_stock_kline
        WHERE stock_code = :c AND k_type=1 AND adjust_type=0 AND trade_date <= :td
        ORDER BY trade_date DESC LIMIT 60
    """, {"c": stock_code, "td": trade_date})

    if not kline_rows or len(kline_rows) < 10:
        return {"stock_code": stock_code, "short_name": short_name, "behavior": "数据不足",
                "confidence": 0, "score": 50, "signals": {}, "history": []}

    # 转正序
    klines = list(reversed(kline_rows))
    n = len(klines)

    # 基础数组（null 保护：数据库中可能有 NULL 值）
    opens = [float(r["open"] or 0) for r in klines]
    closes = [float(r["close"] or 0) for r in klines]
    highs = [float(r["high"] or 0) for r in klines]
    lows = [float(r["low"] or 0) for r in klines]
    volumes = [float(r["volume"] or 0) for r in klines]
    changes = [float(r["change_pct"] or 0) for r in klines]
    turnover = [float(r["turnover_ratio"] or 0) for r in klines]

    # ── 2. 获取近20日资金流向（正序） ──
    flow_rows = _read_sql("""
        SELECT trade_date, main_net_inflow, max_net_inflow, lg_net_inflow, mid_net_inflow, sm_net_inflow
        FROM sm_stock_capital_flow_daily
        WHERE stock_code = :c AND trade_date <= :td
        ORDER BY trade_date DESC LIMIT 20
    """, {"c": stock_code, "td": trade_date})
    flows = list(reversed(flow_rows)) if flow_rows else []
    flow_dates = [str(r["trade_date"]) for r in flows]
    main_flows = [float(r["main_net_inflow"] or 0) for r in flows]
    sm_flows = [float(r["sm_net_inflow"] or 0) for r in flows]

    # ── 3. 龙虎榜数据 ──
    lhb_rows = _read_sql("""
        SELECT COUNT(*) AS cnt, SUM(a_net_amount) AS inst_net_buy
        FROM st_a_list_daily
        WHERE stock_code = :c AND trade_date >= DATE_SUB(:td, INTERVAL 30 DAY)
    """, {"c": stock_code, "td": trade_date})
    lhb = lhb_rows[0] if lhb_rows else {}
    lhb_count = int(lhb.get("cnt") or 0)
    lhb_net_buy = float(lhb.get("inst_net_buy") or 0)

    # ── 4. 股东人数 ──
    holder_rows = _read_sql("""
        SELECT holder_num, holder_num_change, holder_num_ratio, avg_free_shares
        FROM si_stock_holder WHERE stock_code = :c
        ORDER BY report_date DESC LIMIT 2
    """, {"c": stock_code})
    holder = holder_rows[0] if holder_rows else {}
    holder_change = float(holder.get("holder_num_ratio") or 0) if holder else 0

    # ══════════════════════════════════════════════════════════════
    #  信号维度 1：量价背离信号 (权重 0.25)
    # ══════════════════════════════════════════════════════════════
    # 取近20日数据
    lookback = min(20, n)
    recent_closes = closes[-lookback:]
    recent_volumes = volumes[-lookback:]
    recent_turnover = turnover[-lookback:]

    # 价格变化率
    price_chg_pct = (recent_closes[-1] / recent_closes[0] - 1) * 100 if recent_closes[0] > 0 else 0
    # 成交量变化率
    vol_first_half = sum(recent_volumes[:lookback // 2]) / (lookback // 2) if lookback >= 4 else 1
    vol_second_half = sum(recent_volumes[lookback // 2:]) / (lookback - lookback // 2) if lookback >= 4 else 1
    vol_chg_pct = (vol_second_half / vol_first_half - 1) * 100 if vol_first_half > 0 else 0

    # 量价背离评分
    # 建仓：量增(20-80%) + 价平(-3%~+8%) → 高分
    # 出货：量增(>80%) + 价平/小跌 → 低分
    # 洗盘：量缩 + 价跌(-3%~-10%) → 中高分
    vp_score = 50
    vp_direction = "中性"
    vp_detail = ""

    if vol_chg_pct > 20 and -3 <= price_chg_pct <= 8:
        # 量增价平 → 建仓
        vp_score = 70 + min(15, (vol_chg_pct - 20) / 4)
        vp_direction = "建仓"
        vp_detail = f"近{lookback}日量能放大{vol_chg_pct:.0f}%，价格仅变动{price_chg_pct:+.1f}%，量价背离提示吸筹"
    elif vol_chg_pct > 80 and price_chg_pct <= 3:
        # 巨量价平/小跌 → 出货
        vp_score = 25
        vp_direction = "出货"
        vp_detail = f"近{lookback}日量能暴增{vol_chg_pct:.0f}%但价格仅{price_chg_pct:+.1f}%，高位放量滞涨"
    elif vol_chg_pct < -20 and -10 <= price_chg_pct <= 0:
        # 缩量回调 → 洗盘
        vp_score = 72
        vp_direction = "洗盘"
        vp_detail = f"近{lookback}日量能萎缩{abs(vol_chg_pct):.0f}%，价格小幅回调{price_chg_pct:+.1f}%，缩量洗盘"
    elif vol_chg_pct > 50 and price_chg_pct > 8:
        # 量价齐升但量增过多 → 出货风险
        vp_score = 38
        vp_direction = "出货"
        vp_detail = f"近{lookback}日量价齐升但量能暴增{vol_chg_pct:.0f}%，需警惕拉高出货"
    elif 5 <= vol_chg_pct <= 30 and price_chg_pct > 0:
        # 温和放量上涨 → 偏建仓
        vp_score = 65
        vp_direction = "建仓"
        vp_detail = f"近{lookback}日温和放量{vol_chg_pct:.0f}%，价格上涨{price_chg_pct:+.1f}%，健康上行"
    else:
        vp_detail = f"近{lookback}日量变{vol_chg_pct:+.0f}%，价变{price_chg_pct:+.1f}%，无明显信号"

    # ══════════════════════════════════════════════════════════════
    #  信号维度 2：资金流向信号 (权重 0.30)
    # ══════════════════════════════════════════════════════════════
    cf_score = 50
    cf_direction = "中性"
    cf_detail = ""

    if len(flows) >= 5:
        flow_5d = sum(main_flows[-5:])
        flow_10d = sum(main_flows[-10:]) if len(flows) >= 10 else sum(main_flows)
        flow_20d = sum(main_flows)

        # 散户流向（近5日）
        sm_5d = sum(sm_flows[-5:]) if sm_flows else 0

        # 连续流入天数（近10日）
        consecutive_in = 0
        for f in main_flows[-10:][::-1]:
            if f > 0:
                consecutive_in += 1
            else:
                break

        # 连续流出天数
        consecutive_out = 0
        for f in main_flows[-10:][::-1]:
            if f < 0:
                consecutive_out += 1
            else:
                break

        # 评分逻辑
        if flow_5d > 0 and flow_20d > 0 and price_chg_pct < 10:
            # 持续净流入 + 涨幅不大 → 建仓
            cf_score = 65 + min(20, consecutive_in * 3)
            cf_direction = "建仓"
            cf_detail = f"5日主力净流入{flow_5d/1e8:.2f}亿，20日净流入{flow_20d/1e8:.2f}亿，连续{consecutive_in}日净流入"
        elif flow_5d < 0 and flow_20d < 0 and sm_5d > 0:
            # 主力流出 + 散户流入 → 出货
            cf_score = 22
            cf_direction = "出货"
            cf_detail = f"5日主力净流出{abs(flow_5d)/1e8:.2f}亿，散户净流入{sm_5d/1e8:.2f}亿，筹码转移"
        elif flow_5d < 0 and flow_20d > 0:
            # 短期流出 + 中期流入 → 洗盘
            cf_score = 62
            cf_direction = "洗盘"
            cf_detail = f"5日主力小幅净流出{abs(flow_5d)/1e8:.2f}亿，但20日累计净流入{flow_20d/1e8:.2f}亿，短期洗盘"
        elif flow_5d > 0 and flow_20d < 0:
            # 短期流入 + 中期流出 → 可能反弹出货
            cf_score = 40
            cf_direction = "出货"
            cf_detail = f"5日主力净流入{flow_5d/1e8:.2f}亿，但20日累计净流出{abs(flow_20d)/1e8:.2f}亿，反弹出货可能"
        elif consecutive_out >= 5:
            cf_score = 20
            cf_direction = "出货"
            cf_detail = f"主力连续{consecutive_out}日净流出，持续出货"
        elif consecutive_in >= 5:
            cf_score = 80
            cf_direction = "建仓"
            cf_detail = f"主力连续{consecutive_in}日净流入，持续吸筹"
        else:
            cf_detail = f"5日主力净流入{flow_5d/1e8:.2f}亿，资金方向不明确"
    else:
        cf_detail = "资金流向数据不足"

    # ══════════════════════════════════════════════════════════════
    #  信号维度 3：K线形态信号 (权重 0.20)
    # ══════════════════════════════════════════════════════════════
    kl_score = 50
    kl_direction = "中性"
    kl_detail = ""

    # 近20日K线分析
    kl_lookback = min(20, n)
    kl_opens = opens[-kl_lookback:]
    kl_closes = closes[-kl_lookback:]
    kl_highs = highs[-kl_lookback:]
    kl_lows = lows[-kl_lookback:]

    # 振幅分析（建仓期振幅小）
    amplitudes = [(h - l) / c * 100 for h, l, c in zip(kl_highs, kl_lows, kl_closes) if c > 0]
    avg_amplitude = sum(amplitudes) / len(amplitudes) if amplitudes else 5

    # 阴阳线统计
    yang_count = sum(1 for o, c in zip(kl_opens, kl_closes) if c > o)  # 阳线
    yin_count = sum(1 for o, c in zip(kl_opens, kl_closes) if c < o)   # 阴线

    # 上下影线分析
    upper_shadows = []
    lower_shadows = []
    for o, c, h, l in zip(kl_opens, kl_closes, kl_highs, kl_lows):
        body_top = max(o, c)
        body_bot = min(o, c)
        if h > body_top:
            upper_shadows.append((h - body_top) / (h - l) * 100 if h != l else 0)
        if l < body_bot:
            lower_shadows.append((body_bot - l) / (h - l) * 100 if h != l else 0)
    avg_upper = sum(upper_shadows) / len(upper_shadows) if upper_shadows else 0
    avg_lower = sum(lower_shadows) / len(lower_shadows) if lower_shadows else 0

    # 当前价格在近20日区间的位置
    range_high = max(kl_highs)
    range_low = min(kl_lows)
    range_pos = (kl_closes[-1] - range_low) / (range_high - range_low) * 100 if range_high != range_low else 50

    # 评分
    if avg_amplitude < 3.5 and 35 <= range_pos <= 65:
        # 低振幅 + 中间位置 → 建仓横盘
        kl_score = 75
        kl_direction = "建仓"
        kl_detail = f"近{kl_lookback}日平均振幅{avg_amplitude:.1f}%，价格处于区间中部{range_pos:.0f}%，低位横盘蓄势"
    elif avg_amplitude < 4 and yang_count > yin_count and range_pos > 60:
        # 低振幅偏阳 + 位置偏高 → 偏建仓
        kl_score = 68
        kl_direction = "建仓"
        kl_detail = f"近{kl_lookback}日振幅{avg_amplitude:.1f}%，阳线{yang_count}根多于阴线{yin_count}根，温和上行"
    elif avg_lower > avg_upper * 1.5 and price_chg_pct < -3:
        # 长下影 + 价格回调 → 洗盘
        kl_score = 70
        kl_direction = "洗盘"
        kl_detail = f"近{kl_lookback}日下影线比例{avg_lower:.0f}%显著高于上影线{avg_upper:.0f}%，主力托底洗盘"
    elif avg_upper > avg_lower * 1.8 and range_pos > 70:
        # 长上影 + 高位 → 出货
        kl_score = 28
        kl_direction = "出货"
        kl_detail = f"近{kl_lookback}日上影线比例{avg_upper:.0f}%高于下影线{avg_lower:.0f}%，高位抛压明显"
    elif avg_amplitude > 6 and range_pos > 75:
        # 高振幅 + 高位 → 出货
        kl_score = 30
        kl_direction = "出货"
        kl_detail = f"近{kl_lookback}日平均振幅{avg_amplitude:.1f}%较大，价格处于高位{range_pos:.0f}%，主力活跃出货"
    elif range_pos < 30 and avg_amplitude < 5:
        # 低位 + 低振幅 → 建仓
        kl_score = 73
        kl_direction = "建仓"
        kl_detail = f"价格处于区间低位{range_pos:.0f}%，振幅{avg_amplitude:.1f}%偏小，底部建仓可能"
    else:
        kl_detail = f"近{kl_lookback}日振幅{avg_amplitude:.1f}%，阴阳比{yang_count}:{yin_count}，区间位置{range_pos:.0f}%"

    # ══════════════════════════════════════════════════════════════
    #  信号维度 4：筹码集中信号 (权重 0.15)
    # ══════════════════════════════════════════════════════════════
    chip_score = 50
    chip_direction = "中性"
    chip_detail = ""

    # 换手率趋势
    tr_first = sum(recent_turnover[:lookback // 2]) / (lookback // 2) if lookback >= 4 else 3
    tr_second = sum(recent_turnover[lookback // 2:]) / (lookback - lookback // 2) if lookback >= 4 else 3
    tr_trend = tr_second - tr_first  # 正=换手率上升

    # 股东人数变化
    if holder_change < -5:
        # 股东人数大幅减少 → 筹码集中 → 建仓
        chip_score = 80
        chip_direction = "建仓"
        chip_detail = f"股东人数减少{abs(holder_change):.1f}%，筹码显著集中"
    elif holder_change < -2:
        chip_score = 68
        chip_direction = "建仓"
        chip_detail = f"股东人数减少{abs(holder_change):.1f}%，筹码趋于集中"
    elif holder_change > 5:
        # 股东人数大幅增加 → 筹码分散 → 出货
        chip_score = 25
        chip_direction = "出货"
        chip_detail = f"股东人数增加{holder_change:.1f}%，筹码分散"
    elif holder_change > 2:
        chip_score = 38
        chip_direction = "出货"
        chip_detail = f"股东人数增加{holder_change:.1f}%，筹码趋于分散"
    else:
        # 无股东数据，用换手率趋势辅助判断
        if 3 <= tr_second <= 8 and tr_trend > 0:
            chip_score = 65
            chip_direction = "建仓"
            chip_detail = f"换手率从{tr_first:.1f}%升至{tr_second:.1f}%，温和递增，资金有序介入"
        elif tr_second > 12 and price_chg_pct > 5:
            chip_score = 32
            chip_direction = "出货"
            chip_detail = f"换手率高达{tr_second:.1f}%，高位换手频繁"
        elif tr_second < 3 and price_chg_pct < -3:
            chip_score = 65
            chip_direction = "洗盘"
            chip_detail = f"换手率降至{tr_second:.1f}%，回调中抛压减轻"
        else:
            chip_detail = f"换手率趋势{tr_first:.1f}%→{tr_second:.1f}%，股东数据暂缺"

    # ══════════════════════════════════════════════════════════════
    #  信号维度 5：龙虎榜/机构信号 (权重 0.10)
    # ══════════════════════════════════════════════════════════════
    inst_score = 50
    inst_direction = "中性"
    inst_detail = ""

    if lhb_count > 0:
        if lhb_net_buy > 0:
            inst_score = 70 + min(15, lhb_net_buy / 1e8 * 5)
            inst_direction = "建仓"
            inst_detail = f"近30日{lhb_count}次龙虎榜，机构净买入{lhb_net_buy/1e8:.2f}亿"
        elif lhb_net_buy < 0:
            inst_score = 25
            inst_direction = "出货"
            inst_detail = f"近30日{lhb_count}次龙虎榜，机构净卖出{abs(lhb_net_buy)/1e8:.2f}亿"
        else:
            inst_detail = f"近30日{lhb_count}次龙虎榜，买卖平衡"
    else:
        inst_detail = "近30日无龙虎榜记录"

    # ══════════════════════════════════════════════════════════════
    #  综合评分
    # ══════════════════════════════════════════════════════════════
    weights = {"volume_price": 0.25, "capital_flow": 0.30, "kline_pattern": 0.20,
               "chip_concentration": 0.15, "institutional": 0.10}
    scores = {
        "volume_price": vp_score,
        "capital_flow": cf_score,
        "kline_pattern": kl_score,
        "chip_concentration": chip_score,
        "institutional": inst_score,
    }
    total_score = sum(scores[k] * weights[k] for k in weights)
    total_score = round(total_score, 1)

    # 综合行为判断
    # 收集各维度方向的投票
    direction_votes = {"建仓": 0, "洗盘": 0, "出货": 0, "中性": 0}
    for name, direction in [("volume_price", vp_direction), ("capital_flow", cf_direction),
                             ("kline_pattern", kl_direction), ("chip_concentration", chip_direction),
                             ("institutional", inst_direction)]:
        direction_votes[direction] += weights[name]

    # 根据综合得分和方向投票判断
    if total_score >= 62:
        behavior = "建仓"
    elif total_score <= 38:
        behavior = "出货"
    elif total_score >= 55:
        # 偏建仓但不够强，看投票
        if direction_votes["洗盘"] > direction_votes["出货"]:
            behavior = "洗盘"
        else:
            behavior = "建仓"
    elif total_score <= 45:
        if direction_votes["洗盘"] > direction_votes["建仓"]:
            behavior = "洗盘"
        else:
            behavior = "出货"
    else:
        # 中间区域，看哪个方向票多
        if direction_votes["洗盘"] >= direction_votes["建仓"] and direction_votes["洗盘"] >= direction_votes["出货"]:
            behavior = "洗盘"
        elif direction_votes["建仓"] > direction_votes["出货"]:
            behavior = "建仓"
        else:
            behavior = "出货"

    # 置信度：各维度方向一致性
    max_vote = max(direction_votes["建仓"], direction_votes["洗盘"], direction_votes["出货"])
    confidence = round(min(95, max_vote * 100 + 20))

    # ── 构建逐日得分历史 ──
    history = []
    for i in range(max(0, n - 20), n):
        # 简化：用当日量价和资金流向计算每日得分
        d = str(klines[i]["trade_date"])
        day_c = closes[i]
        day_v = volumes[i]
        day_chg = changes[i]
        day_tr = turnover[i]

        # 当日量价简单评分
        day_vp = 50
        if day_chg > 0 and day_v > (sum(volumes[max(0, i-5):i]) / max(1, min(5, i)) * 1.2):
            day_vp = 65  # 放量上涨
        elif day_chg < 0 and day_v < (sum(volumes[max(0, i-5):i]) / max(1, min(5, i)) * 0.8):
            day_vp = 62  # 缩量下跌（洗盘）
        elif day_chg > 3 and day_v > (sum(volumes[max(0, i-5):i]) / max(1, min(5, i)) * 1.8):
            day_vp = 35  # 暴量上涨（出货风险）

        # 当日资金流向
        day_cf = 50
        if d in flow_dates:
            idx = flow_dates.index(d)
            if main_flows[idx] > 0:
                day_cf = 65
            elif main_flows[idx] < 0:
                day_cf = 35

        day_score = round(day_vp * 0.5 + day_cf * 0.5, 1)
        day_behavior = "建仓" if day_score >= 60 else "出货" if day_score <= 40 else "洗盘"
        history.append({"date": d, "score": day_score, "behavior": day_behavior})

    return {
        "stock_code": stock_code,
        "short_name": short_name,
        "behavior": behavior,
        "confidence": confidence,
        "score": total_score,
        "signals": {
            "volume_price": {"score": round(vp_score), "direction": vp_direction, "detail": vp_detail},
            "capital_flow": {"score": round(cf_score), "direction": cf_direction, "detail": cf_detail},
            "kline_pattern": {"score": round(kl_score), "direction": kl_direction, "detail": kl_detail},
            "chip_concentration": {"score": round(chip_score), "direction": chip_direction, "detail": chip_detail},
            "institutional": {"score": round(inst_score), "direction": inst_direction, "detail": inst_detail},
        },
        "history": history,
    }


@router.get("/hot-data/mainforce-analysis")
def mainforce_analysis(stock_code: str = Query(...), trade_date: str = Query(default=None)):
    """单只股票主力行为分析"""
    trade_date = trade_date if isinstance(trade_date, str) else ""
    if not trade_date:
        trade_date = _latest_market_analysis_date()

    cache_key = f"mainforce_analysis_{stock_code}_{trade_date}"
    cached = _cache_get(cache_key, ttl_seconds=300)
    if cached is not None:
        return cached

    result = _compute_mainforce_behavior_fast(stock_code, trade_date)
    _cache_set(cache_key, result)
    return result


@router.get("/hot-data/mainforce-scan")
def mainforce_scan(trade_date: str = Query(default=None), top: int = Query(default=50, ge=1, le=200)):
    """
    全市场主力行为扫描。
    先从 sm_stock_snapshot 获取活跃股，批量计算主力行为，返回得分排名。
    """
    # 缓存 120 秒（扫描计算量大）
    _ckey = f"mainforce_scan_{trade_date}_{top}"
    cached = _cache_get(_ckey, ttl_seconds=120)
    if cached is not None:
        return cached
    trade_date = trade_date if isinstance(trade_date, str) else ""
    if not trade_date:
        trade_date = _latest_date("sm_stock_snapshot")

    # 取有资金流向数据的活跃股（排除ST，排除北交所）
    candidates = _read_sql(f"""
        SELECT s.stock_code, s.short_name, s.change_pct, s.price, s.main_net_inflow,
               s.turnover_ratio, s.amount
        FROM sm_stock_snapshot s
        WHERE s.trade_date = :td
          AND s.short_name NOT LIKE '%%ST%%'
          AND s.stock_code NOT LIKE '8%%'
          AND s.stock_code NOT LIKE '4%%'
          AND s.amount > 50000000
        ORDER BY ABS(s.main_net_inflow) DESC
        LIMIT :lim
    """, {"td": trade_date, "lim": top * 3})

    if not candidates:
        return {"trade_date": trade_date, "results": [], "summary": {"建仓": 0, "洗盘": 0, "出货": 0}}

    # Bounded concurrency keeps mainforce-scan inside the 4-connection API pool.
    from concurrent.futures import ThreadPoolExecutor, as_completed
    resolved_td = _latest_market_analysis_date(trade_date)

    def _analyze_one(row):
        code = row["stock_code"]
        try:
            analysis = _compute_mainforce_behavior_fast(code, trade_date, resolved_trade_date=resolved_td)
            if analysis.get("behavior") in ("建仓", "洗盘", "出货"):
                return {
                    "stock_code": code,
                    "short_name": row.get("short_name") or analysis.get("short_name"),
                    "price": row.get("price"),
                    "change_pct": row.get("change_pct"),
                    "amount": row.get("amount"),
                    "main_net_inflow": row.get("main_net_inflow"),
                    "behavior": analysis["behavior"],
                    "confidence": analysis["confidence"],
                    "score": analysis["score"],
                    "signals": {k: {"score": v["score"], "direction": v["direction"]}
                                for k, v in analysis.get("signals", {}).items()},
                }
        except Exception as exc:
            _record_fallback('_analyze_one:9411', exc)
        return None

    results = []
    summary = {"建仓": 0, "洗盘": 0, "出货": 0}

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = {pool.submit(_analyze_one, row): row for row in candidates}
        for future in as_completed(futures):
            item = future.result()
            if item:
                results.append(item)
                summary[item["behavior"]] = summary.get(item["behavior"], 0) + 1

    # 按置信度降序排列，取前 top 个
    results.sort(key=lambda x: (-x["confidence"], -x["score"]))
    results = results[:top]

    _result = {"trade_date": trade_date, "results": results, "summary": summary}
    _cache_set(_ckey, _result)
    return _result


# ──────────────────────────────────────────────────────────────────────
#  板块轮动分析（调仓换股决策辅助）
# ──────────────────────────────────────────────────────────────────────

def _sector_rotation_signal(
    rising_sectors: list[dict],
    falling_sectors: list[dict],
    flow_in_top: list[dict],
    flow_out_top: list[dict],
    *,
    flow_snapshot_at: str | None = None,
) -> dict:
    rising = [s for s in (rising_sectors or []) if float(s.get("momentum") or 0) > 3]
    falling = [s for s in (falling_sectors or []) if float(s.get("momentum") or 0) < -3]
    flow_in = [f for f in (flow_in_top or []) if float(f.get("main_net_inflow") or 0) > 0]
    flow_out = [f for f in (flow_out_top or []) if float(f.get("main_net_inflow") or 0) < 0]

    rising_names = {str(s.get("name") or "") for s in rising}
    falling_names = {str(s.get("name") or "") for s in falling}
    to_candidates = [dict(s, flow_match=any(str(f.get("name") or "") == str(s.get("name") or "") for f in flow_in)) for s in rising[:5]]
    from_candidates = [dict(s, flow_match=any(str(f.get("name") or "") == str(s.get("name") or "") for f in flow_out)) for s in falling[:5]]

    fund_in_names = [str(f.get("name") or "") for f in flow_in[:5]]
    fund_out_names = [str(f.get("name") or "") for f in flow_out[:5]]
    aligned_in = [name for name in fund_in_names if name in rising_names]
    aligned_out = [name for name in fund_out_names if name in falling_names]

    if to_candidates and from_candidates and (flow_in or flow_out):
        status = "switching"
        risk_level = "medium"
        summary = f"板块切换中：{from_candidates[0]['name']}等退潮，{to_candidates[0]['name']}等走强"
    elif to_candidates and flow_in:
        status = "inflow"
        risk_level = "low"
        summary = f"资金偏进攻：{to_candidates[0]['name']}等走强，观察能否持续放量"
    elif from_candidates and flow_out:
        status = "outflow"
        risk_level = "high"
        summary = f"资金偏防守：{from_candidates[0]['name']}等退潮，优先控制回撤"
    else:
        status = "balanced"
        risk_level = "low"
        summary = "板块轮动不明显，暂未形成清晰切换方向"

    action = {
        "switching": "从退潮板块降仓，优先观察资金流入且动量上升的板块",
        "inflow": "可跟踪流入板块中的龙头强弱，避免追高一次性满仓",
        "outflow": "优先控制回撤，降低高波动仓位，等资金重新回流后再加仓",
        "balanced": "维持现有仓位，等待主线确认",
    }[status]

    return {
        "status": status,
        "summary": summary,
        "action": action,
        "risk_level": risk_level,
        "to_sectors": to_candidates,
        "from_sectors": from_candidates,
        "fund_in_sectors": flow_in[:5],
        "fund_out_sectors": flow_out[:5],
        "aligned_in": aligned_in,
        "aligned_out": aligned_out,
        "flow_snapshot_at": flow_snapshot_at or "",
    }


@router.get("/hot-data/sector-rotation")
def sector_rotation(trade_date: str = Query(default=None), days: int = Query(default=10, ge=3, le=30)):
    """
    板块轮动分析：告诉你哪些板块在退潮、哪些在崛起，给出调仓换股建议。
    综合三个维度：热度排名变化 + 板块K线动量 + 板块资金流向。
    """
    if not trade_date:
        td_rows = _read_sql(
            "SELECT trade_date AS d FROM sm_stock_kline WHERE k_type=1 "
            "ORDER BY trade_date DESC LIMIT 1"
        )
        trade_date = str(td_rows[0]["d"]) if td_rows and td_rows[0].get("d") else str(date.today())

    _ttl = _market_live_cache_ttl()
    _ckey = f"sector_rotation_{trade_date}_{days}"
    cached = _cache_get(_ckey, ttl_seconds=_ttl)
    if cached is not None:
        return cached

    # ── 1. 获取近 N 天的行业热度排名数据 ──
    # 优先使用东财数据（plate_type=3行业/4二级行业，真实成交额），回退到THS数据（plate_type=1概念/2行业，搜索热度）
    from datetime import timedelta
    td = datetime.strptime(trade_date, "%Y-%m-%d")
    start_date = (td - timedelta(days=days * 2)).strftime("%Y-%m-%d")  # 多取一些天

    # 先查东财行业数据（plate_type=3）是否有足够天数
    east_dates = _read_sql("""
        SELECT DISTINCT snapshot_date FROM st_hot_concept_ths_daily
        WHERE snapshot_date >= :sd AND snapshot_date <= :td AND plate_type = 3
        ORDER BY snapshot_date
    """, {"sd": start_date, "td": trade_date})

    use_east = len(east_dates) >= max(days // 2, 5)  # 东财数据至少需要足够天数才用

    if use_east:
        # 用东财数据：行业用 plate_type=3，概念仍用 plate_type=1
        rank_rows = _read_sql("""
            SELECT snapshot_date, plate_type, `rank`, concept_code, concept_name, change_pct, hot_value
            FROM st_hot_concept_ths_daily
            WHERE snapshot_date >= :sd AND snapshot_date <= :td
              AND (plate_type = 3 OR plate_type = 1)
            ORDER BY snapshot_date, plate_type, `rank`
        """, {"sd": start_date, "td": trade_date})
        data_source = "east"
    else:
        # 回退到THS数据
        rank_rows = _read_sql("""
            SELECT snapshot_date, plate_type, `rank`, concept_code, concept_name, change_pct, hot_value
            FROM st_hot_concept_ths_daily
            WHERE snapshot_date >= :sd AND snapshot_date <= :td AND plate_type IN (1, 2)
            ORDER BY snapshot_date, plate_type, `rank`
        """, {"sd": start_date, "td": trade_date})
        data_source = "ths"

    if not rank_rows:
        result = {"trade_date": trade_date, "error": "暂无板块排名数据"}
        _cache_set(_ckey, result)
        return result

    # 分离行业和概念数据
    industry_data = {}  # {snapshot_date: [{rank, name, change_pct, hot_value}]}
    concept_data = {}
    for r in rank_rows:
        d = str(r["snapshot_date"])
        item = {"rank": r["rank"], "code": r.get("concept_code"), "name": r["concept_name"],
                "change_pct": float(r["change_pct"] or 0), "hot_value": float(r["hot_value"] or 0)}
        pt = r["plate_type"]
        if pt in (2, 3):  # 行业数据：THS(2) 或 东财一级(3)
            industry_data.setdefault(d, []).append(item)
        else:  # 概念数据：THS(1) 或 东财二级(4)
            concept_data.setdefault(d, []).append(item)

    # 排序得到最近的日期列表
    all_dates = sorted(set(str(r["snapshot_date"]) for r in rank_rows))
    recent_dates = all_dates[-days:] if len(all_dates) >= days else all_dates

    if len(recent_dates) < 2:
        result = {"trade_date": trade_date, "error": "数据天数不足"}
        _cache_set(_ckey, result)
        return result

    # ── 2. 分析行业排名变化趋势 ──
    # 对每个行业，计算近 N 天的排名趋势
    def analyze_rank_trends(data_by_date, dates, top_n=15):
        """分析板块排名变化，返回：rising(崛起), falling(退潮), stable(稳定)"""
        sector_trends = {}  # {name: {ranks: [], changes: [], hot_values: [], dates: []}}

        for d in dates:
            items = data_by_date.get(d, [])
            for item in items[:top_n]:  # 只看 TOP N
                name = item["name"]
                if name not in sector_trends:
                    sector_trends[name] = {"ranks": [], "changes": [], "hot_values": [], "dates": []}
                sector_trends[name]["ranks"].append(item["rank"])
                sector_trends[name]["changes"].append(item["change_pct"])
                sector_trends[name]["hot_values"].append(item["hot_value"])
                sector_trends[name]["dates"].append(d)

        results = []
        for name, trend in sector_trends.items():
            if len(trend["ranks"]) < 2:
                continue
            # 排名趋势：最近排名 vs 之前排名（排名数字越小越好）
            recent_ranks = trend["ranks"][-3:] if len(trend["ranks"]) >= 3 else trend["ranks"]
            early_ranks = trend["ranks"][:3] if len(trend["ranks"]) >= 3 else trend["ranks"][:1]
            avg_recent_rank = sum(recent_ranks) / len(recent_ranks)
            avg_early_rank = sum(early_ranks) / len(early_ranks)
            rank_change = avg_early_rank - avg_recent_rank  # 正数=排名上升(好)

            # 涨跌幅趋势
            recent_changes = trend["changes"][-3:] if len(trend["changes"]) >= 3 else trend["changes"]
            early_changes = trend["changes"][:3] if len(trend["changes"]) >= 3 else trend["changes"][:1]
            avg_recent_chg = sum(recent_changes) / len(recent_changes)
            avg_early_chg = sum(early_changes) / len(early_changes)
            chg_trend = avg_recent_chg - avg_early_chg  # 正数=涨势增强

            # 热度趋势（用log压缩消除不同数据源量纲差异）
            import math as _math
            recent_hot = trend["hot_values"][-3:] if len(trend["hot_values"]) >= 3 else trend["hot_values"]
            early_hot = trend["hot_values"][:3] if len(trend["hot_values"]) >= 3 else trend["hot_values"][:1]
            avg_recent_hot = sum(recent_hot) / len(recent_hot)
            avg_early_hot = sum(early_hot) / len(early_hot)
            # log压缩后计算变化率，消除THS(0-100)和东财(成交额)的量纲差异
            log_recent = _math.log(max(avg_recent_hot, 0) + 1)
            log_early = _math.log(max(avg_early_hot, 0) + 1)
            hot_trend = log_recent - log_early  # 正数=热度上升

            # 综合动量得分（三项均为正值=向好）
            momentum = rank_change * 3 + chg_trend * 2 + hot_trend * 15

            results.append({
                "name": name,
                "avg_rank": round(avg_recent_rank, 1),
                "rank_change": round(rank_change, 1),
                "avg_change_pct": round(avg_recent_chg, 2),
                "chg_trend": round(chg_trend, 2),
                "hot_trend": round(hot_trend, 1),
                "momentum": round(momentum, 1),
                "recent_ranks": trend["ranks"][-5:],
                "recent_changes": [round(c, 2) for c in trend["changes"][-5:]],
                "appear_days": len(trend["ranks"]),
            })

        results.sort(key=lambda x: -x["momentum"])
        return results

    industry_trends = analyze_rank_trends(industry_data, recent_dates, top_n=15)
    concept_trends = analyze_rank_trends(concept_data, recent_dates, top_n=15)

    # ── 3. 获取板块资金流向（东财板块资金流） ──
    # 取最近的快照
    flow_snap_rows = _read_sql("""
        SELECT MAX(snapshot_at) AS snap FROM sm_concept_capital_flow_east WHERE days_type = 1
    """)
    flow_snap = flow_snap_rows[0]["snap"] if flow_snap_rows and flow_snap_rows[0].get("snap") else None

    sector_flows = {}  # {index_name: {main_net_inflow, main_net_inflow_rate, ...}}
    if flow_snap:
        flow_rows = _read_sql("""
            SELECT index_name, main_net_inflow, main_net_inflow_rate,
                   max_net_inflow, lg_net_inflow, stock_name
            FROM sm_concept_capital_flow_east
            WHERE days_type = 1 AND snapshot_at = :snap
            ORDER BY main_net_inflow DESC
        """, {"snap": flow_snap})
        for r in flow_rows:
            sector_flows[r["index_name"]] = {
                "main_net_inflow": float(r["main_net_inflow"] or 0),
                "main_net_inflow_rate": float(r["main_net_inflow_rate"] or 0),
                "max_net_inflow": float(r["max_net_inflow"] or 0),
                "lg_net_inflow": float(r["lg_net_inflow"] or 0),
                "leader_stock": r.get("stock_name", ""),
            }

    # ── 4. 宏观板块分组汇总 ──
    # 把行业映射到宏观板块组
    def map_to_group(name):
        """将行业/概念名称映射到宏观板块组"""
        # 先精确匹配
        if name in INDUSTRY_TO_GROUP:
            return INDUSTRY_TO_GROUP[name]
        # 再通过 INDUSTRY_NAME_MAP 转换
        mapped = INDUSTRY_NAME_MAP.get(name)
        if mapped and mapped in INDUSTRY_TO_GROUP:
            return INDUSTRY_TO_GROUP[mapped]
        # 模糊匹配
        for industry, group in INDUSTRY_TO_GROUP.items():
            if industry in name or name in industry:
                return group
        return "其他"

    group_stats = {}  # {group_name: {momentum_sum, count, rising: [], falling: [], ...}}
    for trend in industry_trends:
        group = map_to_group(trend["name"])
        if group not in group_stats:
            group_stats[group] = {"momentum_sum": 0, "count": 0, "rising": [], "falling": [], "sectors": []}
        gs = group_stats[group]
        gs["momentum_sum"] += trend["momentum"]
        gs["count"] += 1
        gs["sectors"].append(trend["name"])
        if trend["momentum"] > 5:
            gs["rising"].append(trend["name"])
        elif trend["momentum"] < -5:
            gs["falling"].append(trend["name"])

    # 计算每组平均动量
    group_momentum = []
    for gname, gs in group_stats.items():
        avg_mom = gs["momentum_sum"] / gs["count"] if gs["count"] > 0 else 0
        group_momentum.append({
            "group": gname,
            "avg_momentum": round(avg_mom, 1),
            "rising_sectors": gs["rising"],
            "falling_sectors": gs["falling"],
            "sector_count": gs["count"],
        })
    group_momentum.sort(key=lambda x: -x["avg_momentum"])

    # ── 5. 生成调仓建议 ──
    rising_groups = [g for g in group_momentum if g["avg_momentum"] > 3]
    falling_groups = [g for g in group_momentum if g["avg_momentum"] < -3]

    advice = []

    # 退潮板块
    if falling_groups:
        for g in falling_groups:
            sectors_str = "、".join(g["falling_sectors"][:3]) if g["falling_sectors"] else "、".join(g["rising_sectors"][:2])
            advice.append({
                "type": "reduce",
                "group": g["group"],
                "text": f"{g['group']}板块整体走弱，{sectors_str}等在回调，建议减仓或观望",
                "momentum": g["avg_momentum"],
                "sectors": g["falling_sectors"] or g["rising_sectors"],
            })

    # 崛起板块
    if rising_groups:
        for g in rising_groups:
            sectors_str = "、".join(g["rising_sectors"][:3]) if g["rising_sectors"] else ""
            advice.append({
                "type": "add",
                "group": g["group"],
                "text": f"{g['group']}板块正在崛起，{sectors_str}等领涨，可考虑加仓布局",
                "momentum": g["avg_momentum"],
                "sectors": g["rising_sectors"],
            })

    # 如果没有明确方向
    if not rising_groups and not falling_groups:
        advice.append({
            "type": "hold",
            "group": "全市场",
            "text": "各板块动量差异不大，市场无明确主线，建议持仓观望",
            "momentum": 0,
            "sectors": [],
        })

    # ── 6. 崛起/退潮行业 TOP 排行 ──
    rising_sectors = [t for t in industry_trends if t["momentum"] > 3][:10]
    falling_sectors = [t for t in industry_trends if t["momentum"] < -3]
    falling_sectors.sort(key=lambda x: x["momentum"])
    falling_sectors = falling_sectors[:10]

    # 概念板块崛起 TOP
    rising_concepts = [t for t in concept_trends if t["momentum"] > 3][:10]

    # ── 7. 资金流入/流出 TOP 行业 ──
    flow_sorted = sorted(sector_flows.items(), key=lambda x: -x[1]["main_net_inflow"])
    flow_in_top = [{"name": k, **v} for k, v in flow_sorted[:10]]
    flow_out_top = [{"name": k, **v} for k, v in flow_sorted[-10:]]
    flow_out_top.reverse()
    rotation_signal = _sector_rotation_signal(
        rising_sectors,
        falling_sectors,
        flow_in_top,
        flow_out_top,
        flow_snapshot_at=str(flow_snap or "")[:19],
    )

    result = {
        "trade_date": trade_date,
        "data_source": data_source,
        "flow_snapshot_at": str(flow_snap or "")[:19],
        "rotation_signal": rotation_signal,
        "lookback_days": len(recent_dates),
        "group_momentum": group_momentum,
        "advice": advice,
        "rising_sectors": rising_sectors,
        "falling_sectors": falling_sectors,
        "rising_concepts": rising_concepts,
        "flow_in_top": flow_in_top,
        "flow_out_top": flow_out_top,
        "industry_trends": industry_trends[:20],
        "concept_trends": concept_trends[:20],
    }
    _cache_set(_ckey, result)
    return result


# ── 盘中实时数据刷新 ──
@router.post("/realtime/refresh")
def realtime_refresh(only: str = Query(default="all", regex="^(all|snapshot|flow|concept|index)$")):
    """通过唯一生产任务异步刷新一个明确归属的数据域。"""
    contract = _REALTIME_REFRESH_TASK_CONTRACTS.get(str(only or ""))
    if contract is None:
        return {
            "accepted": False,
            "success": False,
            "status": "operation_not_registered",
            "operation": only,
            "job_id": "",
            "error": "该刷新范围没有唯一生产任务，已拒绝执行",
        }
    try:
        result = _launch_registered_scheduler_task(
            task_type=str(contract["task_type"]),
            expected_script_path=str(contract["script_path"]),
            script_args_override=str(contract["script_args"]),
        )
        return {
            **result,
            "success": bool(result.get("accepted")),
            "operation": only,
            "output": (
                "实时数据刷新任务已提交后台执行"
                if result.get("accepted")
                else str(result.get("error") or result.get("status") or "error")
            ),
        }
    except Exception as e:
        return {
            "accepted": False,
            "success": False,
            "status": "error",
            "operation": only,
            "job_id": "",
            "error": str(e),
        }


# ── 票池三阶段演进（收盘初版 → 晚间新闻/公告 → 外盘联动·盘前版） ──
_POOL_RISK_KEYWORDS = (
    "减持", "立案", "问询", "处罚", "警示函", "退市", "预亏", "亏损",
    "下修", "违规", "诉讼", "冻结", "终止", "解禁", "质押违约", "ST",
)
_POOL_POSITIVE_KEYWORDS = (
    "中标", "重大合同", "预增", "扭亏", "回购", "增持", "大单", "订单",
    "获批", "战略合作", "投产", "业绩快报", "分红",
)
_EXTERNAL_LINKAGE_KEYS = (
    ("IXIC", "纳斯达克"), ("NDX", "纳指100"), ("SPX", "标普500"), ("DJI", "道琼斯"),
    ("SOX", "费城半导体"), ("HXC", "纳斯达克金龙"), ("YINN", "3倍做多富时中国"),
    ("HSI", "恒生指数"), ("USDCNH", "离岸人民币"), ("GC", "COMEX黄金"), ("CL", "WTI原油"),
)


def _classify_pool_event_title(title: str) -> str:
    text = str(title or "").strip()
    if not text:
        return "info"
    upper = text.upper()
    for kw in _POOL_RISK_KEYWORDS:
        if kw in text or kw in upper:
            return "drop"
    for kw in _POOL_POSITIVE_KEYWORDS:
        if kw in text:
            return "up"
    return "info"


def _normalize_pool_codes(codes: str) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for raw in str(codes or "").split(","):
        c = raw.strip().split(".")[0]
        if len(c) == 6 and c.isdigit() and c != "000000" and c not in seen:
            seen.add(c)
            out.append(c)
            if len(out) >= 120:
                break
    return out


def _build_strategy_pool_evolution(trade_date: str = "", codes: str = "") -> dict:
    from datetime import date as _date, datetime as _dt, timedelta as _td
    from zoneinfo import ZoneInfo

    now_sh = _dt.now(ZoneInfo("Asia/Shanghai")).replace(tzinfo=None)
    today_str = now_sh.strftime("%Y-%m-%d")

    available_dates: list[str] = []
    try:
        date_rows = _read_sql(
            "SELECT DISTINCT CAST(trade_date AS CHAR) AS d FROM st_daily_pool "
            "WHERE trade_date <= :today ORDER BY trade_date DESC LIMIT 15",
            {"today": today_str},
        )
        available_dates = [str(r["d"])[:10] for r in (date_rows or []) if r.get("d")]
    except Exception:
        available_dates = []
    if not available_dates:
        try:
            date_rows = _read_sql(
                "SELECT DISTINCT CAST(review_date AS CHAR) AS d FROM st_daily_review "
                "WHERE review_date <= :today ORDER BY review_date DESC LIMIT 15",
                {"today": today_str},
            )
            available_dates = [str(r["d"])[:10] for r in (date_rows or []) if r.get("d")]
        except Exception:
            available_dates = []

    req_date = str(trade_date or "").strip()[:10]
    try:
        _date.fromisoformat(req_date)
    except ValueError:
        req_date = available_dates[0] if available_dates else today_str

    if req_date not in available_dates and req_date <= today_str:
        available_dates = sorted(set(available_dates + [req_date]), reverse=True)[:15]

    code_list = _normalize_pool_codes(codes)
    if not code_list:
        try:
            pool_rows = _read_sql(
                "SELECT DISTINCT stock_code FROM st_daily_pool WHERE trade_date = :d LIMIT 120",
                {"d": req_date},
            )
            code_list = _normalize_pool_codes(",".join(str(r.get("stock_code") or "") for r in (pool_rows or [])))
        except Exception:
            code_list = []

    next_date = (_date.fromisoformat(req_date) + _td(days=1)).isoformat()
    evening_events: list[dict] = []
    by_code: dict[str, dict] = {}
    evening_latest_at = ""

    # 1) 真实东财公告（收盘后至次日盘前）
    if code_list:
        placeholders = ",".join(f":c{i}" for i in range(len(code_list)))
        params = {f"c{i}": c for i, c in enumerate(code_list)}
        params["d0"] = req_date
        params["d1"] = next_date
        try:
            notice_rows = _read_sql(
                "SELECT stock_code, CAST(notice_date AS CHAR) AS notice_date, title, column_name, "
                "CAST(display_time AS CHAR) AS display_time, detail_url "
                f"FROM si_notice_eastmoney WHERE stock_code IN ({placeholders}) "
                "AND association_validated = 1 AND notice_date BETWEEN :d0 AND :d1 "
                "ORDER BY display_time DESC, notice_date DESC LIMIT 200",
                params,
            )
            for row in notice_rows or []:
                code = str(row.get("stock_code") or "").zfill(6)
                title = str(row.get("title") or "").strip()
                if not title:
                    continue
                ts = str(row.get("display_time") or row.get("notice_date") or "")[:19]
                if ts > evening_latest_at:
                    evening_latest_at = ts
                sig = _classify_pool_event_title(title)
                evening_events.append({
                    "stock_code": code,
                    "signal": sig,
                    "badge": "风险预警" if sig == "drop" else ("晚间催化" if sig == "up" else "公司公告"),
                    "headline": title,
                    "time": ts,
                    "source": "东财公告",
                    "detail_url": str(row.get("detail_url") or ""),
                })
        except Exception as exc:
            logger.warning("_build_strategy_pool_evolution notices query failed: %s", type(exc).__name__)

    # 2) 真实晚间财联社/东财快讯（仅匹配票池代码，绝不臆造）
    if code_list:
        code_set = set(code_list)
        try:
            news_rows = _read_sql(
                "SELECT title, content, CAST(publish_time AS CHAR) AS publish_time, source, stocks "
                "FROM st_news_flash "
                "WHERE publish_time >= :t0 AND publish_time <= :t1 "
                "ORDER BY publish_time DESC LIMIT 300",
                {"t0": f"{req_date} 15:00:00", "t1": f"{next_date} 09:25:00"},
            )
            for row in news_rows or []:
                ts = str(row.get("publish_time") or "")[:19]
                if ts > evening_latest_at:
                    evening_latest_at = ts
                title = str(row.get("title") or "").strip() or str(row.get("content") or "").strip()[:80]
                if not title:
                    continue
                stocks_blob = str(row.get("stocks") or "")
                matched = [c for c in code_set if c in stocks_blob or c in title]
                if not matched:
                    continue
                sig = _classify_pool_event_title(title)
                for c in matched[:3]:
                    evening_events.append({
                        "stock_code": c,
                        "signal": sig,
                        "badge": "风险预警" if sig == "drop" else ("晚间催化" if sig == "up" else "晚间快讯"),
                        "headline": title,
                        "time": ts,
                        "source": str(row.get("source") or "快讯"),
                        "detail_url": "",
                    })
        except Exception as exc:
            logger.warning("_build_strategy_pool_evolution news query failed: %s", type(exc).__name__)

    prio = {"drop": 0, "up": 1, "info": 2}
    evening_events.sort(key=lambda e: (prio.get(e["signal"], 9), e.get("time") or ""))
    for ev in evening_events:
        c = ev["stock_code"]
        cur = by_code.get(c)
        if cur is None or prio.get(ev["signal"], 9) < prio.get(cur["signal"], 9):
            by_code[c] = ev

    drop_count = sum(1 for v in by_code.values() if v["signal"] == "drop")
    up_count = sum(1 for v in by_code.values() if v["signal"] == "up")
    evening_ready = bool(evening_latest_at) or (req_date < today_str) or (req_date == today_str and now_sh.hour >= 20)

    # 3) 外盘联动·盘前版（真实 st_external_market_context 快照）
    global_items: list[dict] = []
    global_known_at = ""
    global_ready = False
    global_note = "外盘尚未收盘或盘前快照尚未采集（待次日 08:30 产出）"
    try:
        from server.api.routers.research_context import build_global_context

        use_mode = "latest" if req_date >= today_str else "history"
        query_day = today_str if use_mode == "latest" else next_date
        gctx = build_global_context(query_day, mode=use_mode)
        known_at = str(gctx.get("known_at") or "")[:19]
        if int(gctx.get("available_count") or 0) > 0 and known_at >= f"{req_date} 15:00:00":
            global_known_at = known_at
            global_ready = True
            rows = [r for r in (gctx.get("rows") or []) if r.get("availability") == "available"]
            key_order = {sym: idx for idx, (sym, _) in enumerate(_EXTERNAL_LINKAGE_KEYS)}
            rows.sort(key=lambda r: key_order.get(str(r.get("symbol") or ""), 999))
            for r in rows[:10]:
                global_items.append({
                    "symbol": str(r.get("symbol") or ""),
                    "name": str(r.get("display_name") or r.get("symbol") or ""),
                    "price": r.get("price"),
                    "change_pct": r.get("change_pct"),
                    "market_time": str(r.get("market_time") or "")[:19],
                })
            strong = [
                f"{it['name']} {'+' if (it['change_pct'] or 0) > 0 else ''}{it['change_pct']:.2f}%"
                for it in global_items
                if it.get("change_pct") is not None and abs(float(it["change_pct"])) >= 1.2
            ]
            global_note = (
                "隔夜显著波动：" + "、".join(strong[:4])
                if strong
                else f"已采集 {len(global_items)} 项外围快照（波动温和，均在 ±1.2% 以内）"
            )
    except Exception as exc:
        logger.warning("_build_strategy_pool_evolution global context failed: %s", type(exc).__name__)

    return {
        "trade_date": req_date,
        "available_dates": available_dates,
        "pool_code_count": len(code_list),
        "stages": {
            "close": {
                "id": "close",
                "label": "① 收盘初版",
                "time_label": f"{req_date} 15:00",
                "status": "READY" if code_list else "PENDING",
                "summary": f"收盘票池 {len(code_list)} 只" if code_list else "当日收盘票池暂未产出",
            },
            "evening": {
                "id": "evening",
                "label": "② 晚间新闻/公告",
                "time_label": evening_latest_at or f"{req_date} 20:00+",
                "status": "READY" if evening_ready else "PENDING",
                "drop_count": drop_count,
                "up_count": up_count,
                "event_count": len(evening_events),
                "summary": (
                    f"风险预警 {drop_count} 只 · 晚间催化 {up_count} 只"
                    if (drop_count or up_count)
                    else ("已扫描晚间公告与快讯，票池暂无异动" if evening_ready else "晚间公告/快讯待产出")
                ),
            },
            "premarket": {
                "id": "premarket",
                "label": "③ 外盘联动·盘前版",
                "time_label": global_known_at or "次日 08:30",
                "status": "READY" if global_ready else "PENDING",
                "summary": global_note,
            },
        },
        "evening_events": evening_events[:40],
        "by_code": by_code,
        "global_market": {
            "ready": global_ready,
            "known_at": global_known_at,
            "summary": global_note,
            "items": global_items,
        },
    }


@router.get("/strategy-pool/evolution")
def strategy_pool_evolution(
    trade_date: str = Query(default=""),
    codes: str = Query(default=""),
):
    """票池三阶段演进（只读真实数据：收盘初版 → 晚间新闻/公告 → 外盘联动盘前版）。"""
    return _build_strategy_pool_evolution(trade_date=trade_date, codes=codes)


@router.get("/hot-data/stock-kline")
def get_stock_kline(
    stock_code: str = Query(..., min_length=6, max_length=12),
    days: int = Query(default=90, ge=10, le=360),
    end_date: str = Query(default=""),
):
    """返回单只股票近期前复权/不复权日线 OHLCV（供内置 K 线弹窗渲染，避免外链 iframe 黑屏）。"""
    code = str(stock_code or "").strip().split(".")[0]
    params: dict = {"c": code, "lim": int(days)}
    date_filter = ""
    if end_date and len(str(end_date).strip()) >= 10:
        params["ed"] = str(end_date).strip()[:10]
        date_filter = " AND trade_date <= :ed"
    rows = _read_sql(
        f"SELECT trade_date, open, high, low, close, volume, amount, change_pct "
        f"FROM sm_stock_kline WHERE stock_code = :c AND k_type = 1{date_filter} "
        f"ORDER BY trade_date DESC LIMIT :lim",
        params,
    )
    bars = []
    for r in reversed(rows or []):
        bars.append({
            "date": str(r.get("trade_date") or "")[:10],
            "open": float(r["open"]) if r.get("open") is not None else None,
            "high": float(r["high"]) if r.get("high") is not None else None,
            "low": float(r["low"]) if r.get("low") is not None else None,
            "close": float(r["close"]) if r.get("close") is not None else None,
            "volume": float(r["volume"]) if r.get("volume") is not None else 0.0,
            "amount": float(r["amount"]) if r.get("amount") is not None else 0.0,
            "change_pct": float(r["change_pct"]) if r.get("change_pct") is not None else None,
        })
    return {"stock_code": code, "count": len(bars), "bars": bars}
