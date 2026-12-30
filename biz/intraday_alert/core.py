# -*- coding: utf-8 -*-
"""Evidence-backed intraday alert pipeline.

The module deliberately separates observation from interpretation and delivery:
QMT is the authority for the full-stock snapshot, public quotes are optional
benchmark evidence, rules are pure functions, and WeCom is only touched while
explicitly running in ``live`` mode.
"""
from __future__ import annotations

import hashlib
import json
import logging
import math
import re
import statistics
import threading
import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Callable, Iterable, Mapping, Sequence
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy import bindparam, text
from sqlalchemy.engine import Connection, Engine

from integrations.wecom.delivery import deliver_markdown
from server.common.config import get_wecom_webhook
from server.common.mysql_lock import mysql_named_lock

from .research_policy import MAX_AGE_SECONDS as RESEARCH_SOURCE_VALIDITY_SECONDS
from .schema import (
    BENCHMARK_TABLE,
    OBSERVATION_TABLE,
    OUTBOX_TABLE,
    STATE_TABLE,
    ensure_intraday_alert_tables,
)


LOGGER = logging.getLogger(__name__)
CN_TZ = ZoneInfo("Asia/Shanghai")
LOCK_NAME = "probiga:intraday_market_alert"
HOLDING_ALERT_LOCK_NAME = "probiga:holding_alert_dispatch"
_HOLDING_ALERT_DISPATCH_LOCK = threading.Lock()
_HOLDING_ALERT_MEM_SENT: dict[tuple[int, str, str], dict[str, Any]] = {}
HOLDING_T0_COOLDOWN_MINUTES = 60
HOLDING_T0_MAX_DAILY_HIGH_ALERTS = 2
_ALERT_STATE_MAX_LEN = 24


def _holding_news_state_sig(direction: Any, title: Any) -> str:
    """Fixed-length (<=17 chars) unique state key for HOLDING_NEWS fitting varchar(24)."""
    dir_prefix = (str(direction or "NEWS").strip().upper()[:4] or "NEWS")
    title_hash = hashlib.sha1(str(title or "").strip().encode("utf-8")).hexdigest()[:12]
    return f"{dir_prefix}:{title_hash}"
CONFIG_VERSION = "intraday_alert_v1"
CONFIG_HASH = hashlib.sha256(CONFIG_VERSION.encode("utf-8")).hexdigest()
MIN_COVERAGE = 0.95
MAX_SOURCE_AGE_SECONDS = 120
COOLDOWN_MINUTES = 15
NORMAL_DAILY_CAP = 7
HARD_DAILY_CAP = 12
ACTIVE_STATES = frozenset({"SUSPECTED", "ENHANCED", "CONFIRMED"})
EMIT_STATES = frozenset({"ENHANCED", "CONFIRMED", "INVALIDATED"})
STATE_RANK = {"SUSPECTED": 1, "ENHANCED": 2, "CONFIRMED": 3}


BENCHMARKS: tuple[dict[str, str], ...] = (
    {"secid": "1.000016", "code": "000016", "name": "上证50", "type": "INDEX"},
    {"secid": "1.000300", "code": "000300", "name": "沪深300", "type": "INDEX"},
    {"secid": "1.000905", "code": "000905", "name": "中证500", "type": "INDEX"},
    {"secid": "1.000852", "code": "000852", "name": "中证1000", "type": "INDEX"},
    {"secid": "0.399303", "code": "399303", "name": "中证2000", "type": "INDEX"},
    {"secid": "0.399006", "code": "399006", "name": "创业板指", "type": "INDEX"},
    {"secid": "1.000688", "code": "000688", "name": "科创50", "type": "INDEX"},
    {"secid": "1.510050", "code": "510050", "name": "上证50ETF", "type": "ETF"},
    {"secid": "1.510300", "code": "510300", "name": "沪深300ETF", "type": "ETF"},
    {"secid": "1.510310", "code": "510310", "name": "沪深300ETF易方达", "type": "ETF"},
    {"secid": "0.159919", "code": "159919", "name": "沪深300ETF", "type": "ETF"},
    {"secid": "1.510500", "code": "510500", "name": "中证500ETF", "type": "ETF"},
    {"secid": "1.512100", "code": "512100", "name": "中证1000ETF", "type": "ETF"},
    {"secid": "0.159915", "code": "159915", "name": "创业板ETF", "type": "ETF"},
    {"secid": "1.510880", "code": "510880", "name": "红利ETF", "type": "ETF"},
)
_BENCHMARK_BY_CODE = {item["code"]: item for item in BENCHMARKS}


class IntradayAlertError(RuntimeError):
    """Base exception whose text is safe for scheduler logs."""


class QualityGateError(IntradayAlertError):
    """Raised when an observation cannot be tied to fresh authoritative data."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class DeliveryDispatchError(IntradayAlertError):
    """A durable outbox delivery failed and should make the process non-zero."""


@dataclass(frozen=True)
class ValidatedSnapshot:
    receipt: dict[str, Any]
    rows: list[dict[str, Any]]
    warnings: tuple[str, ...]


def _json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )


def _json_object(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    if not value:
        return {}
    try:
        parsed = json.loads(str(value))
    except (TypeError, ValueError, json.JSONDecodeError):
        return {}
    return dict(parsed) if isinstance(parsed, Mapping) else {}


def _finite(value: Any, default: float = 0.0) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return default
    return result if math.isfinite(result) else default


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


def china_now() -> datetime:
    return datetime.now(CN_TZ).replace(tzinfo=None)


def session_minute(now: datetime) -> int | None:
    """Return a stable minute number for same-time historical comparisons."""

    minute = now.hour * 60 + now.minute
    if 9 * 60 + 30 <= minute <= 11 * 60 + 30:
        return minute - (9 * 60 + 30)
    if 13 * 60 <= minute <= 15 * 60:
        return 121 + minute - 13 * 60
    return None


def make_observation_id(receipt: Mapping[str, Any]) -> str:
    payload = {
        "receipt_id": str(receipt.get("receipt_id") or ""),
        "source_provider": str(receipt.get("source_provider") or ""),
        "source_snapshot_token": str(receipt.get("source_snapshot_token") or ""),
        "source_generated_at": str(receipt.get("source_generated_at") or ""),
    }
    return hashlib.sha256(_json(payload).encode("utf-8")).hexdigest()


def _evidence_hash(event: Mapping[str, Any]) -> str:
    return hashlib.sha256(
        _json(event.get("evidence") or {}).encode("utf-8")
    ).hexdigest()


def _normalize_event(candidate: Mapping[str, Any]) -> dict[str, Any]:
    event_type = str(candidate.get("event_type") or candidate.get("type") or "MARKET").upper()
    subject_code = str(candidate.get("subject_code") or candidate.get("code") or "MARKET")
    subject_name = str(candidate.get("subject_name") or candidate.get("name") or "全市场")
    direction = str(candidate.get("direction") or "NEUTRAL").upper()
    target_state = str(candidate.get("target_state") or candidate.get("state") or "SUSPECTED").upper()
    if target_state not in ACTIVE_STATES | {"INVALIDATED"}:
        target_state = "SUSPECTED"
    event_key = str(
        candidate.get("event_key")
        or f"{event_type}:{subject_code}:{direction}"
    )[:220]
    event = dict(candidate)
    event.update(
        {
            "event_key": event_key,
            "event_type": event_type[:48],
            "subject_code": subject_code[:160],
            "subject_name": subject_name[:192],
            "direction": direction[:16],
            "target_state": target_state,
            "severity": max(0, min(9, int(_finite(candidate.get("severity"), 1)))),
            "evidence": dict(candidate.get("evidence") or {}),
        }
    )
    event["evidence_hash"] = _evidence_hash(event)
    return event


def _source_age(now: datetime, value: Any) -> float | None:
    parsed = _as_naive_cn(value)
    return None if parsed is None else (now - parsed).total_seconds()


def validate_qmt_snapshot(
    receipt: Mapping[str, Any],
    rows: Sequence[Mapping[str, Any]],
    *,
    now: datetime,
) -> ValidatedSnapshot:
    """Validate one exact full-market receipt/snapshot pair.

    A parsed full-batch id is binding.  Older receipts that do not contain one
    are accepted only with provider/count/time checks and carry an explicit
    warning, so downstream copy cannot describe the batch as verified.
    """

    item = dict(receipt or {})
    if not item:
        raise QualityGateError("receipt_missing", "QMT 实时全量回执缺失")
    if str(item.get("capture_mode") or "").upper() != "LIVE_FORWARD":
        raise QualityGateError("receipt_not_live", "QMT 回执不是 LIVE_FORWARD")
    if str(item.get("quality_status") or "").upper() != "PASS":
        raise QualityGateError("receipt_not_pass", "QMT 实时全量回执未通过质量校验")
    generated_at = _as_naive_cn(item.get("source_generated_at"))
    published_at = _as_naive_cn(item.get("published_at"))
    if generated_at is None or published_at is None:
        raise QualityGateError("receipt_time_missing", "QMT 回执缺少可解析的数据时间")
    if generated_at.date() != now.date() or published_at.date() != now.date():
        raise QualityGateError("receipt_wrong_date", "QMT 回执不是当日实时数据")
    for label, value in (("source", generated_at), ("published", published_at)):
        age = (now - value).total_seconds()
        if age < -30 or age > MAX_SOURCE_AGE_SECONDS:
            raise QualityGateError("receipt_stale", f"QMT {label} 回执已超过 {MAX_SOURCE_AGE_SECONDS} 秒")
    coverage = _finite(item.get("coverage"), -1)
    if coverage < MIN_COVERAGE:
        raise QualityGateError("receipt_low_coverage", "QMT 全量行情覆盖率低于 95%")
    observed = int(_finite(item.get("observed_count"), 0))
    if observed <= 0:
        raise QualityGateError("receipt_empty", "QMT 回执的实收股票数为零")

    deduplicated: dict[str, dict[str, Any]] = {}
    for raw in rows:
        row = dict(raw)
        code = str(row.get("stock_code") or "").strip()
        if code:
            deduplicated[code] = row
    required_count = math.ceil(observed * MIN_COVERAGE)
    if len(deduplicated) < required_count:
        raise QualityGateError(
            "snapshot_row_shortfall",
            f"当前行情仅 {len(deduplicated)} 只，低于回执实收数的 95%",
        )

    provider = str(item.get("source_provider") or "").strip()
    provider_matches = sum(
        1 for row in deduplicated.values()
        if str(row.get("data_source") or "").strip() == provider
    )
    if provider and provider_matches < required_count:
        raise QualityGateError("snapshot_provider_mismatch", "当前行情与 QMT 回执来源不一致")

    evidence = _json_object(item.get("evidence_json"))
    full_batch_id = str(evidence.get("full_batch_id") or "").strip()
    token = str(item.get("source_snapshot_token") or "").strip()
    batch_counts = Counter(
        str(row.get("batch_id") or "").strip() for row in deduplicated.values()
    )
    batch_counts.pop("", None)
    warnings: list[str] = []
    binding_batch = full_batch_id or (token if token in batch_counts else "")
    if binding_batch:
        if batch_counts.get(binding_batch, 0) < required_count:
            raise QualityGateError("snapshot_batch_mismatch", "当前行情批次与 QMT 全量回执不一致")
    else:
        warnings.append("receipt_batch_unverifiable")

    valid_rows: list[dict[str, Any]] = []
    for row in deduplicated.values():
        price = _finite(row.get("price"), -1)
        change_pct = _finite(row.get("change_pct"), float("nan"))
        amount = _finite(row.get("amount"), -1)
        if price <= 0 or not math.isfinite(change_pct) or amount < 0:
            continue
        # Retain first-day listings but reject obvious parsing/unit failures.
        if abs(change_pct) > 100:
            continue
        normalized = dict(row)
        normalized["stock_code"] = str(row.get("stock_code") or "").zfill(6)
        normalized["price"] = price
        normalized["change_pct"] = change_pct
        normalized["amount"] = amount
        valid_rows.append(normalized)
    if len(valid_rows) < required_count:
        raise QualityGateError("snapshot_invalid_rows", "有效股票行情低于回执实收数的 95%")
    return ValidatedSnapshot(item, valid_rows, tuple(warnings))


def load_validated_snapshot(current_engine: Engine, *, now: datetime) -> ValidatedSnapshot:
    with current_engine.connect() as connection:
        # Probe per source_provider so MySQL uses idx_qmt_realtime_source_published
        # instead of scanning the full receipt history table every minute.
        providers = [
            row[0]
            for row in connection.execute(
                text("SELECT DISTINCT source_provider FROM st_qmt_realtime_sync_receipt_v2")
            ).all()
        ]
        receipt = None
        best_order: tuple[str, str] | None = None
        for provider in providers:
            where_clause = "source_provider = :source_provider" if provider is not None else "source_provider IS NULL"
            params = {"source_provider": provider} if provider is not None else {}
            candidate = connection.execute(
                text(
                    f"""
                    SELECT receipt_id, source_provider, source_snapshot_token,
                           source_full_file_token, source_generated_at, heartbeat_at,
                           expected_count, observed_count, coverage, published_at,
                           created_at, capture_mode, quality_status, evidence_json
                    FROM st_qmt_realtime_sync_receipt_v2
                    WHERE {where_clause}
                    ORDER BY published_at DESC, created_at DESC
                    LIMIT 1
                    """
                ),
                params,
            ).mappings().first()
            if candidate is None:
                continue
            order_key = (str(candidate.get("published_at") or ""), str(candidate.get("created_at") or ""))
            if best_order is None or order_key > best_order:
                best_order = order_key
                receipt = dict(candidate)
                receipt.pop("created_at", None)
        rows = connection.execute(
            text(
                """
                SELECT stock_code, short_name, price, change_pct, volume, amount,
                       snapshot_at, data_source, source_time, received_at, batch_id,
                       quality_status, permission_status
                FROM sm_stock_current
                """
            )
        ).mappings().all()
    return validate_qmt_snapshot(dict(receipt or {}), [dict(row) for row in rows], now=now)


def compute_market_metrics(
    rows: Sequence[Mapping[str, Any]],
    previous_market: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    returns = [_finite(row.get("change_pct")) for row in rows]
    amounts = [max(0.0, _finite(row.get("amount"))) for row in rows]
    total_amount = float(sum(amounts))
    previous_amount = _finite((previous_market or {}).get("total_amount"), 0)
    return {
        "stock_count": len(rows),
        "median_return_pct": statistics.median(returns) if returns else 0.0,
        "equal_weight_return_pct": statistics.fmean(returns) if returns else 0.0,
        "positive_breadth_pct": (
            sum(1 for value in returns if value > 0) / len(returns) * 100
            if returns else 0.0
        ),
        "total_amount": total_amount,
        "amount_delta": max(0.0, total_amount - previous_amount),
    }


def _eastmoney_time(value: Any, fallback: datetime) -> datetime | None:
    timestamp = int(_finite(value, 0))
    if timestamp > 1_500_000_000:
        return datetime.fromtimestamp(timestamp, CN_TZ).replace(tzinfo=None)
    return None


def fetch_benchmark_quotes(*, now: datetime, timeout: float = 8.0) -> list[dict[str, Any]]:
    """Fetch multiple broad indexes and ETF products with a Tencent fallback.

    This feed is corroborating evidence only; a failure never weakens the QMT
    full-market quality gate and simply makes benchmark-dependent rules absent.
    """

    endpoint = "https://push2.eastmoney.com/api/qt/ulist.np/get"
    params = {
        "fltt": "2",
        "invt": "2",
        "fields": "f12,f14,f2,f3,f5,f6,f18,f124",
        "secids": ",".join(item["secid"] for item in BENCHMARKS),
    }
    quotes: list[dict[str, Any]] = []
    errors: list[str] = []
    try:
        with httpx.Client(timeout=timeout, trust_env=False) as client:
            response = client.get(endpoint, params=params)
            response.raise_for_status()
            payload = response.json()
        diff = (payload.get("data") or {}).get("diff") or []
        if isinstance(diff, Mapping):
            diff = list(diff.values())
        for raw in diff:
            if not isinstance(raw, Mapping):
                continue
            code = str(raw.get("f12") or "").strip().zfill(6)
            metadata = _BENCHMARK_BY_CODE.get(code)
            price = _finite(raw.get("f2"), -1)
            change_pct = _finite(raw.get("f3"), float("nan"))
            amount = _finite(raw.get("f6"), -1)
            if not metadata or price <= 0 or amount < 0 or not math.isfinite(change_pct):
                continue
            quotes.append({
                "instrument_code": code,
                "instrument_name": str(raw.get("f14") or metadata["name"]),
                "instrument_type": metadata["type"],
                "price": price,
                "change_pct": change_pct,
                "amount": amount,
                "source_provider": "eastmoney_ulist",
                "source_time": _eastmoney_time(raw.get("f124"), now),
                "quality_status": "PASS",
            })
    except Exception as exc:
        errors.append(f"eastmoney: {type(exc).__name__}: {exc}")

    missing = [
        item for item in BENCHMARKS
        if item["code"] not in {quote["instrument_code"] for quote in quotes}
    ]
    if missing:
        try:
            tencent = _fetch_tencent_benchmark_quotes(
                missing,
                observed_at=now,
                timeout=timeout,
            )
            quotes.extend(tencent)
        except Exception as exc:
            errors.append(f"tencent: {type(exc).__name__}: {exc}")
    if not quotes:
        raise RuntimeError("; ".join(errors) or "benchmark sources returned no quotes")
    return quotes


def _fetch_tencent_benchmark_quotes(
    benchmarks: Sequence[Mapping[str, str]],
    *,
    observed_at: datetime,
    timeout: float,
) -> list[dict[str, Any]]:
    code_map = {
        f"{'sz' if str(item['code']).startswith(('159', '399')) else 'sh'}{item['code']}": item
        for item in benchmarks
    }
    url = "https://qt.gtimg.cn/q=" + ",".join(code_map)
    with httpx.Client(timeout=timeout, trust_env=False) as client:
        response = client.get(
            url,
            headers={"Referer": "https://gu.qq.com/", "User-Agent": "Mozilla/5.0"},
        )
        response.raise_for_status()
        text = response.content.decode("gb18030", errors="replace")
    quotes: list[dict[str, Any]] = []
    for line in text.splitlines():
        match = re.match(r'v_([a-z]{2}\d{6})="(.*)";?$', line.strip())
        if not match:
            continue
        metadata = code_map.get(match.group(1))
        parts = match.group(2).split("~")
        if metadata is None or len(parts) < 38:
            continue
        price = _finite(parts[3], -1)
        change_pct = _finite(parts[32], float("nan"))
        amount = _finite(parts[37], -1) * 10_000.0
        try:
            source_time = datetime.strptime(parts[30], "%Y%m%d%H%M%S")
        except (TypeError, ValueError):
            source_time = None
        if price <= 0 or amount < 0 or not math.isfinite(change_pct):
            continue
        quotes.append({
            "instrument_code": str(metadata["code"]),
            "instrument_name": str(parts[1] or metadata["name"]),
            "instrument_type": metadata["type"],
            "price": price,
            "change_pct": change_pct,
            "amount": amount,
            "source_provider": "tencent_qt",
            "source_time": source_time,
            "quality_status": "PASS",
        })
    return quotes


def _median(values: Iterable[Any]) -> float | None:
    normalized = [_finite(value, float("nan")) for value in values]
    normalized = [value for value in normalized if math.isfinite(value)]
    return statistics.median(normalized) if normalized else None


def prepare_benchmark_snapshot(
    connection: Connection,
    quotes: Sequence[Mapping[str, Any]],
    *,
    trade_date: date,
    observed_at: datetime,
    minute_number: int,
) -> dict[str, Any]:
    snapshot_at = observed_at.replace(second=0, microsecond=0)
    items: list[dict[str, Any]] = []
    for raw in quotes:
        item = dict(raw)
        code = str(item.get("instrument_code") or "").zfill(6)
        source_time = _as_naive_cn(item.get("source_time"))
        source_age = _source_age(observed_at, source_time)
        if (
            str(item.get("quality_status") or "").upper() != "PASS"
            or source_time is None
            or source_time.date() != trade_date
            or source_age is None
            or source_age < -30
            or source_age > MAX_SOURCE_AGE_SECONDS
        ):
            continue
        previous = connection.execute(
            text(
                f"""
                SELECT amount
                FROM {BENCHMARK_TABLE}
                WHERE trade_date = :trade_date
                  AND instrument_code = :code
                  AND snapshot_at < :snapshot_at
                ORDER BY snapshot_at DESC
                LIMIT 1
                """
            ),
            {"trade_date": trade_date, "code": code, "snapshot_at": snapshot_at},
        ).scalar()
        amount = max(0.0, _finite(item.get("amount")))
        amount_delta = max(0.0, amount - _finite(previous, amount)) if previous is not None else 0.0
        historical = [
            _finite(row[0])
            for row in connection.execute(
                text(
                    f"""
                    SELECT amount_delta
                    FROM {BENCHMARK_TABLE}
                    WHERE instrument_code = :code
                      AND trade_date < :trade_date
                      AND session_minute = :session_minute
                      AND amount_delta > 0
                    ORDER BY trade_date DESC
                    LIMIT 20
                    """
                ),
                {"code": code, "trade_date": trade_date, "session_minute": minute_number},
            ).fetchall()
        ]
        short = [
            _finite(row[0])
            for row in connection.execute(
                text(
                    f"""
                    SELECT amount_delta
                    FROM {BENCHMARK_TABLE}
                    WHERE instrument_code = :code
                      AND trade_date = :trade_date
                      AND snapshot_at < :snapshot_at
                      AND amount_delta > 0
                    ORDER BY snapshot_at DESC
                    LIMIT 15
                    """
                ),
                {"code": code, "trade_date": trade_date, "snapshot_at": snapshot_at},
            ).fetchall()
        ]
        historical_baseline = _median(historical) if len(historical) >= 10 else None
        short_baseline = _median(short) if len(short) >= 5 else None
        baseline_type = "unavailable"
        baseline_ratio = None
        baseline_samples = 0
        if historical_baseline and historical_baseline > 0:
            baseline_type = "historical_same_minute"
            baseline_ratio = amount_delta / historical_baseline
            baseline_samples = len(historical)
        elif short_baseline and short_baseline > 0:
            baseline_type = "intraday_short"
            baseline_ratio = amount_delta / short_baseline
            baseline_samples = len(short)
        prepared = {
            **item,
            "instrument_code": code,
            "amount": amount,
            "amount_delta": amount_delta,
            "baseline_type": baseline_type,
            "baseline_ratio": baseline_ratio,
            "amount_ratio": baseline_ratio,
            "baseline_samples": baseline_samples,
        }
        items.append(prepared)
        connection.execute(
            text(
                f"""
                INSERT INTO {BENCHMARK_TABLE} (
                    trade_date, snapshot_at, session_minute, instrument_code,
                    instrument_name, instrument_type, price, change_pct, amount,
                    amount_delta, source_provider, source_time, quality_status,
                    created_at
                ) VALUES (
                    :trade_date, :snapshot_at, :session_minute, :instrument_code,
                    :instrument_name, :instrument_type, :price, :change_pct, :amount,
                    :amount_delta, :source_provider, :source_time, :quality_status,
                    :created_at
                ) ON DUPLICATE KEY UPDATE
                    price=VALUES(price), change_pct=VALUES(change_pct),
                    amount=VALUES(amount), amount_delta=VALUES(amount_delta),
                    source_time=VALUES(source_time), quality_status=VALUES(quality_status)
                """
            ),
            {
                **prepared,
                "trade_date": trade_date,
                "snapshot_at": snapshot_at,
                "session_minute": minute_number,
                "created_at": observed_at,
            },
        )
    return {
        "available": bool(items),
        "source_provider": "eastmoney_ulist" if items else None,
        "items": items,
        "by_code": {item["instrument_code"]: item for item in items},
        "historical_claim_ready": any(
            item.get("baseline_type") == "historical_same_minute" for item in items
        ),
    }


def load_sector_membership(
    engine: Engine,
    *,
    trade_date: date,
) -> tuple[dict[str, dict[str, str]], dict[str, Any]]:
    """Load an immutable, receipt-matched QMT_VALIDATED SW-L1 snapshot."""

    try:
        with engine.connect() as connection:
            run = connection.execute(
                text(
                    """
                    SELECT snapshot_date, source, quality_status,
                           industry_relation_count, captured_at
                    FROM qmt_membership_snapshot_run
                    WHERE snapshot_date <= :trade_date
                      AND source = 'gj_big_qmt_inner'
                      AND quality_status = 'QMT_VALIDATED'
                    ORDER BY snapshot_date DESC
                    LIMIT 1
                    """
                ),
                {"trade_date": trade_date},
            ).mappings().first()
            if not run:
                return {}, {"available": False, "reason": "validated_snapshot_missing"}
            params = {"snapshot_date": run["snapshot_date"], "source": run["source"]}
            actual = connection.execute(
                text(
                    """
                    SELECT COUNT(*)
                    FROM qmt_industry_member_snapshot
                    WHERE snapshot_date = :snapshot_date
                      AND source = :source
                      AND quality_status = 'QMT_VALIDATED'
                    """
                ),
                params,
            ).scalar()
            if int(actual or 0) != int(run["industry_relation_count"] or 0):
                return {}, {"available": False, "reason": "snapshot_receipt_mismatch"}
            rows = connection.execute(
                text(
                    """
                    SELECT stock_code, industry_code, industry_name
                    FROM qmt_industry_member_snapshot
                    WHERE snapshot_date = :snapshot_date
                      AND source = :source
                      AND quality_status = 'QMT_VALIDATED'
                      AND industry_type = '申万一级'
                    """
                ),
                params,
            ).mappings().all()
    except Exception as exc:
        LOGGER.warning("intraday sector snapshot unavailable: %s", type(exc).__name__)
        return {}, {"available": False, "reason": "snapshot_query_failed"}
    mapping = {
        str(row["stock_code"]).zfill(6): {
            "industry_code": str(row["industry_code"]),
            "industry_name": str(row["industry_name"]),
        }
        for row in rows
    }
    return mapping, {
        "available": bool(mapping),
        "snapshot_date": str(run["snapshot_date"]),
        "source": str(run["source"]),
        "quality_status": "QMT_VALIDATED",
        "member_count": len(mapping),
    }


def aggregate_sectors(
    rows: Sequence[Mapping[str, Any]],
    membership: Mapping[str, Mapping[str, str]],
    metadata: Mapping[str, Any],
    previous_sector: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    if not membership or not metadata.get("available"):
        return {**dict(metadata), "available": False, "items": []}
    grouped: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    names: dict[str, str] = {}
    for row in rows:
        member = membership.get(str(row.get("stock_code") or "").zfill(6))
        if not member:
            continue
        code = str(member["industry_code"])
        names[code] = str(member["industry_name"])
        grouped[code].append(row)
    previous_items = {
        str(item.get("industry_code")): item
        for item in (previous_sector or {}).get("items", [])
        if isinstance(item, Mapping)
    }
    items: list[dict[str, Any]] = []
    for code, members in grouped.items():
        if len(members) < 5:
            continue
        returns = [_finite(row.get("change_pct")) for row in members]
        amount = sum(max(0.0, _finite(row.get("amount"))) for row in members)
        previous_amount = _finite(previous_items.get(code, {}).get("amount"), amount)
        leaders = sorted(
            members,
            key=lambda row: (_finite(row.get("change_pct")), _finite(row.get("amount"))),
            reverse=True,
        )[:3]
        items.append(
            {
                "industry_code": code,
                "industry_name": names[code],
                "code": code,
                "name": names[code],
                "member_count": len(members),
                "median_return_pct": statistics.median(returns),
                "equal_weight_return_pct": statistics.fmean(returns),
                "positive_breadth_pct": sum(value > 0 for value in returns) / len(returns) * 100,
                "amount": amount,
                "amount_delta": max(0.0, amount - previous_amount),
                "leaders": [
                    {
                        "stock_code": str(row.get("stock_code")),
                        "short_name": str(row.get("short_name") or row.get("stock_code")),
                        "change_pct": _finite(row.get("change_pct")),
                        "price": row.get("price"),
                        "amount": _finite(row.get("amount")),
                    }
                    for row in leaders
                ],
            }
        )
    items.sort(key=lambda item: item["median_return_pct"], reverse=True)
    return {**dict(metadata), "available": bool(items), "items": items}


def build_key_stocks(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    def compact(row: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "stock_code": str(row.get("stock_code") or ""),
            "short_name": str(row.get("short_name") or row.get("stock_code") or ""),
            "price": _finite(row.get("price")),
            "change_pct": _finite(row.get("change_pct")),
            "amount": _finite(row.get("amount")),
        }

    ordinary = [row for row in rows if abs(_finite(row.get("change_pct"))) <= 35]
    return {
        "top_turnover": [compact(row) for row in sorted(ordinary, key=lambda r: _finite(r.get("amount")), reverse=True)[:15]],
        "leaders": [compact(row) for row in sorted(ordinary, key=lambda r: (_finite(r.get("change_pct")), _finite(r.get("amount"))), reverse=True)[:10]],
        "laggards": [compact(row) for row in sorted(ordinary, key=lambda r: (_finite(r.get("change_pct")), -_finite(r.get("amount"))))[:10]],
    }


def compute_style(benchmark: Mapping[str, Any], sectors: Mapping[str, Any]) -> dict[str, Any]:
    by_code = benchmark.get("by_code") or {}

    def changes(codes: Sequence[str]) -> list[float]:
        return [
            _finite(by_code[code].get("change_pct"))
            for code in codes if code in by_code
        ]

    large_values = changes(("000016", "000300"))
    small_values = changes(("000852", "399303"))
    tech_values = changes(("399006", "000688"))
    large = statistics.fmean(large_values) if large_values else None
    small = statistics.fmean(small_values) if small_values else None
    tech = statistics.fmean(tech_values) if tech_values else None
    defensive_values = [
        _finite(item.get("median_return_pct"))
        for item in sectors.get("items", [])
        if any(word in str(item.get("industry_name")) for word in ("银行", "公用事业", "煤炭"))
    ]
    defensive = statistics.fmean(defensive_values) if defensive_values else None
    return {
        "available": large is not None and small is not None,
        "large_cap_return_pct": large,
        "small_cap_return_pct": small,
        "large_small_spread_pct": large - small if large is not None and small is not None else None,
        "tech_return_pct": tech,
        "defensive_return_pct": defensive,
        "tech_defensive_spread_pct": tech - defensive if tech is not None and defensive is not None else None,
        "items": (
            [
                {"code": "large_cap", "name": "大盘权重", "pair_group": "large_small", "opposite_code": "small_cap", "return_pct": large},
                {"code": "small_cap", "name": "小盘宽基", "pair_group": "large_small", "opposite_code": "large_cap", "return_pct": small},
            ]
            if large is not None and small is not None else []
        ) + (
            [
                {"code": "technology", "name": "科技成长", "pair_group": "tech_defensive", "opposite_code": "defensive", "return_pct": tech},
                {"code": "defensive", "name": "防御方向", "pair_group": "tech_defensive", "opposite_code": "technology", "return_pct": defensive},
            ]
            if tech is not None and defensive is not None else []
        ),
    }


def _load_previous_observation(connection: Connection, trade_date: date) -> dict[str, Any] | None:
    row = connection.execute(
        text(
            f"""
            SELECT observed_at, market_json, sector_json, key_stock_json,
                   style_json, benchmark_json
            FROM {OBSERVATION_TABLE}
            WHERE trade_date = :trade_date
            ORDER BY observed_at DESC
            LIMIT 1
            """
        ),
        {"trade_date": trade_date},
    ).mappings().first()
    if not row:
        return None
    return {
        "observed_at": row["observed_at"],
        "market": _json_object(row["market_json"]),
        "sectors": _json_object(row["sector_json"]),
        "key_stocks": _json_object(row["key_stock_json"]),
        "style": _json_object(row["style_json"]),
        "benchmarks": _json_object(row["benchmark_json"]),
    }


def _load_history(connection: Connection, trade_date: date, limit: int = 30) -> list[dict[str, Any]]:
    rows = connection.execute(
        text(
            f"""
            SELECT observation_id, trade_date, source_snapshot_at, observed_at, session_minute,
                   source_provider, source_receipt_id, expected_count, observed_count, coverage,
                   quality_status, market_json, sector_json, key_stock_json, style_json, benchmark_json
            FROM {OBSERVATION_TABLE}
            WHERE trade_date = :trade_date
            ORDER BY observed_at DESC
            LIMIT :row_limit
            """
        ),
        {"trade_date": trade_date, "row_limit": limit},
    ).mappings().all()
    history = [
        {
            "observation_id": row["observation_id"], "trade_date": str(row["trade_date"]),
            "source_snapshot_at": row["source_snapshot_at"], "source_provider": row["source_provider"],
            "expected_count": row["expected_count"], "observed_count": row["observed_count"],
            "coverage": row["coverage"], "quality": {"status": row["quality_status"], "receipt_id": row["source_receipt_id"]},
            "observed_at": row["observed_at"],
            "session_minute": int(row["session_minute"]),
            "market": _json_object(row["market_json"]),
            "sectors": _json_object(row["sector_json"]),
            "key_stocks": _json_object(row["key_stock_json"]),
            "style": _json_object(row["style_json"]),
            "benchmarks": _json_object(row["benchmark_json"]),
        }
        for row in rows
    ]
    history.reverse()
    return history


def advance_states(
    previous_states: Mapping[str, Mapping[str, Any]],
    candidates: Sequence[Mapping[str, Any]],
    *,
    now: datetime,
    emitted_today: int = 0,
    normal_cap: int = NORMAL_DAILY_CAP,
    hard_cap: int = HARD_DAILY_CAP,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Pure state transition used by both production persistence and tests."""

    normalized = {_normalize_event(item)["event_key"]: _normalize_event(item) for item in candidates}
    states: list[dict[str, Any]] = []
    emissions: list[dict[str, Any]] = []
    emitted = emitted_today
    all_keys = set(previous_states) | set(normalized)
    for event_key in sorted(all_keys):
        previous = dict(previous_states.get(event_key) or {})
        event = normalized.get(event_key)
        if event is None:
            if not previous or str(previous.get("state")) not in ACTIVE_STATES:
                continue
            miss_count = int(previous.get("miss_count") or 0) + 1
            updated = {**previous, "miss_count": miss_count, "updated_at": now}
            states.append(updated)
            continue

        target = event["target_state"]
        if target == "INVALIDATED":
            if not previous or str(previous.get("state")) not in ACTIVE_STATES:
                continue
            updated = {
                **previous,
                **event,
                "state": "INVALIDATED",
                "miss_count": 0,
                "last_seen_at": now,
                "updated_at": now,
            }
            if previous.get("last_sent_state") in {
                "SUSPECTED", "ENHANCED", "CONFIRMED"
            } and emitted < hard_cap:
                emissions.append({**updated, "transition_name": "INVALIDATED"})
                emitted += 1
                updated["last_sent_state"] = "INVALIDATED"
                updated["last_sent_at"] = now
                updated["cooldown_until"] = now + timedelta(minutes=COOLDOWN_MINUTES)
            states.append(updated)
            continue
        if not previous or str(previous.get("state")) == "INVALIDATED":
            cycle = int(previous.get("cycle") or 0) + 1
            updated = {
                **event,
                "cycle": cycle,
                "state": target,
                "hit_count": 1,
                "miss_count": 0,
                "first_seen_at": now,
                "last_seen_at": now,
                "last_sent_state": None,
                "last_sent_at": None,
                "cooldown_until": previous.get("cooldown_until"),
                "updated_at": now,
            }
        else:
            previous_state = str(previous.get("state") or "SUSPECTED")
            if STATE_RANK[target] < STATE_RANK.get(previous_state, 1):
                miss_count = int(previous.get("miss_count") or 0) + 1
                updated = {**previous, "miss_count": miss_count, "updated_at": now}
                states.append(updated)
                continue
            updated = {
                **previous,
                **event,
                "state": target,
                "hit_count": int(previous.get("hit_count") or 0) + 1,
                "miss_count": 0,
                "last_seen_at": now,
                "updated_at": now,
            }

        last_sent_state = str(updated.get("last_sent_state") or "")
        cooldown_until = _as_naive_cn(updated.get("cooldown_until"))
        state_changed = last_sent_state != target
        cooldown_ready = cooldown_until is None or now >= cooldown_until
        upgrade = STATE_RANK.get(target, 0) > STATE_RANK.get(last_sent_state, 0) and not previous.get("publication_retry")
        cap = hard_cap if int(event.get("severity") or 0) >= 3 else normal_cap
        first_material_suspected = (
            target == "SUSPECTED"
            and int(updated.get("severity") or 0) >= 2
        )
        if (
            target in {"ENHANCED", "CONFIRMED"}
            or first_material_suspected
        ) and state_changed and (upgrade or cooldown_ready) and emitted < cap:
            emissions.append({**updated, "transition_name": target})
            emitted += 1
            updated["last_sent_state"] = target
            updated["last_sent_at"] = now
            updated["cooldown_until"] = now + timedelta(minutes=COOLDOWN_MINUTES)
        states.append(updated)
    return states, emissions


def _state_rows(connection: Connection, trade_date: date) -> dict[str, dict[str, Any]]:
    rows = connection.execute(
        text(
            f"SELECT * FROM {STATE_TABLE} "
            "WHERE trade_date = :trade_date "
            "AND event_type NOT IN ("
            "'HOLDING_T0_PULLBACK', 'HOLDING_T0_BUYBACK', 'HOLDING_NEWS_ALERT', "
            "'HOLDING_T0_PREMARKET', 'HOLDING_T0_EOD_BUYBACK', "
            "'PATTERN_ALERT_TICK', 'PATTERN_THEME_IGNITE', 'PATTERN_BOTTOM_PROBE', "
            "'PATTERN_CLOSE_SUMMARY', 'PATTERN_EVENT_PREMARKET')"
        ),
        {"trade_date": trade_date},
    ).mappings().all()
    result: dict[str, dict[str, Any]] = {}
    for row in rows:
        item = dict(row)
        item["evidence"] = _json_object(item.pop("evidence_json", None))
        result[str(item["event_key"])] = item
    return result


def publication_reservations(previous_states, ledger, *, rules_sha256):
    """Failed attempts are not sent alerts; never reopen the old business job."""
    states={key:dict(value) for key,value in previous_states.items()}
    used=0;protected=set();failed=[]
    for row in ledger:
        terminal=row['status'] in {'EXPIRED','BLOCKED'}
        if not terminal: used+=max(1,int(row.get('emission_count') or 1))
        events=row.get('source_events') or []
        if isinstance(events,str): events=json.loads(events)
        for event in events:
            marker=(event.get('event_key'),int(event.get('cycle') or 1),event.get('transition_name') or event.get('state'))
            if not terminal:
                protected.add(marker)
            elif row['status']=='EXPIRED' or row.get('rules_sha256') and row['rules_sha256']!=rules_sha256:
                failed.append((marker,_as_naive_cn(row['created_at'])))
    for (key,cycle,target),created in failed:
        state=states.get(key)
        if ((key,cycle,target) not in protected and state and state.get('state') in ACTIVE_STATES
                and int(state.get('cycle') or 1)==cycle and state.get('last_sent_state')==target
                and _as_naive_cn(state.get('last_sent_at'))==created):
            state.update(last_sent_state=None,publication_retry=True)
    return states,used


def _publication_reservations(connection,trade_date,mode,previous_states):
    from biz.review.market_decision import rules_identity
    rows=connection.execute(text(f"""SELECT /*+ MAX_EXECUTION_TIME(15000) */ status,created_at,
        JSON_EXTRACT(evidence_json,'$.source_events') AS source_events,
        JSON_UNQUOTE(JSON_EXTRACT(evidence_json,'$.checkpoint.rules_sha256')) AS rules_sha256,
        CASE WHEN JSON_UNQUOTE(JSON_EXTRACT(evidence_json,'$.schema_version'))='probiga.intraday-research.v1'
        THEN JSON_LENGTH(JSON_EXTRACT(evidence_json,'$.emissions')) ELSE 1 END AS emission_count
        FROM {OUTBOX_TABLE} WHERE trade_date=:day AND mode=:mode ORDER BY created_at LIMIT 201"""),
        {'day':trade_date,'mode':mode}).mappings().all()
    if len(rows)>200:
        raise QualityGateError('publication_ledger_oversized','日内播报台账超过可核验上限')
    return publication_reservations(previous_states,rows,rules_sha256=rules_identity())


def _upsert_state(connection: Connection, trade_date: date, state: Mapping[str, Any]) -> None:
    connection.execute(
        text(
            f"""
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
            ) ON DUPLICATE KEY UPDATE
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
        ),
        {
            "trade_date": trade_date,
            "event_key": state["event_key"],
            "cycle": int(state.get("cycle") or 1),
            "event_type": str(state.get("event_type") or "MARKET")[:48],
            "subject_code": str(state.get("subject_code") or "MARKET")[:160],
            "subject_name": str(state.get("subject_name") or "全市场")[:192],
            "direction": str(state.get("direction") or "NEUTRAL")[:16],
            "state": str(state.get("state") or "SUSPECTED")[:_ALERT_STATE_MAX_LEN],
            "severity": int(state.get("severity") or 0),
            "hit_count": int(state.get("hit_count") or 0),
            "miss_count": int(state.get("miss_count") or 0),
            "first_seen_at": state.get("first_seen_at") or state.get("last_seen_at"),
            "last_seen_at": state.get("last_seen_at"),
            "last_sent_state": (
                str(state["last_sent_state"])[:_ALERT_STATE_MAX_LEN]
                if state.get("last_sent_state") is not None
                else None
            ),
            "last_sent_at": state.get("last_sent_at"),
            "cooldown_until": state.get("cooldown_until"),
            "evidence_hash": state.get("evidence_hash") or _evidence_hash(state),
            "evidence_json": _json(state.get("evidence") or {}),
            "updated_at": state.get("updated_at"),
        },
    )


def _backoff_minutes(attempts: int) -> int:
    return (1, 2, 5, 10, 20, 30)[min(max(0, attempts - 1), 5)]


def drain_outbox(
    engine: Engine,
    *,
    mode: str,
    now: datetime,
    delivery_fn: Callable[..., Any] = deliver_markdown,
    webhook_getter: Callable[..., str] = get_wecom_webhook,
) -> int:
    """Deliver due live rows.  Shadow mode returns before resolving a webhook."""

    if mode != "live":
        return 0
    failures: list[str] = []
    delivered = 0
    # Recover a process that died after claiming but before finalizing.
    with engine.begin() as connection:
        connection.execute(
            text(
                f"""
                UPDATE {OUTBOX_TABLE}
                SET status='FAILED', next_retry_at=:now,
                    error_message='stale delivery claim recovered', updated_at=:now
                WHERE mode='live' AND status='SENDING'
                  AND claimed_at < :stale_before
                """
            ),
            {"now": now, "stale_before": now - timedelta(minutes=5)},
        )
    while True:
        with engine.begin() as connection:
            row = connection.execute(
                text(
                    f"""
                    SELECT outbox_id, content_markdown, attempts, evidence_json, content_sha256
                    FROM {OUTBOX_TABLE}
                    WHERE mode='live' AND status IN ('PENDING','FAILED')
                      AND JSON_UNQUOTE(JSON_EXTRACT(evidence_json,'$.schema_version'))='probiga.intraday-research.v1'
                      AND JSON_UNQUOTE(JSON_EXTRACT(evidence_json,'$.research.status'))='COMPLETE'
                      AND (next_retry_at IS NULL OR next_retry_at <= :now)
                    ORDER BY created_at
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """
                ),
                {"now": now},
            ).mappings().first()
            if not row:
                break
            outbox_id = str(row["outbox_id"])
            attempts = int(row["attempts"] or 0) + 1
            content = str(row["content_markdown"])
            audit = _json_object(row.get("evidence_json"))
            source_at = _as_naive_cn((audit.get("raw_observation") or {}).get("source_snapshot_at"))
            age = (now - source_at).total_seconds() if source_at else None
            if (audit.get("schema_version") != "probiga.intraday-research.v1"
                    or (audit.get("research") or {}).get("status") != "COMPLETE"
                    or hashlib.sha256(content.encode("utf-8")).hexdigest() != row.get("content_sha256")
                    or age is None or not 0 <= age <= RESEARCH_SOURCE_VALIDITY_SECONDS):
                connection.execute(text(f"UPDATE {OUTBOX_TABLE} SET status='EXPIRED',error_message='research validation or source freshness unavailable',updated_at=:now WHERE outbox_id=:outbox_id"), {"now": now, "outbox_id": outbox_id})
                continue
            connection.execute(
                text(
                    f"""
                    UPDATE {OUTBOX_TABLE}
                    SET status='SENDING', attempts=:attempts, claimed_at=:now,
                        updated_at=:now, error_message=NULL
                    WHERE outbox_id=:outbox_id
                    """
                ),
                {"attempts": attempts, "now": now, "outbox_id": outbox_id},
            )
        try:
            from .research import verify_intraday_research
            verify_intraday_research(audit["research"])
            if content != audit["research"].get("content"):
                raise ValueError("published body differs from verified research")
        except Exception:
            with engine.begin() as connection:
                connection.execute(text(f"UPDATE {OUTBOX_TABLE} SET status='BLOCKED',claimed_at=NULL,error_message='automatic research provenance rejected',updated_at=:now WHERE outbox_id=:outbox_id"), {"now": now, "outbox_id": outbox_id})
            failures.append(outbox_id)
            break
        try:
            webhook = webhook_getter("intraday", required=True)
            result = delivery_fn(
                webhook,
                content,
                engine=engine,
                delivery_kind="intraday_market_alert",
                title="盘中关键节点",
                webhook_kind="intraday",
            )
        except Exception as exc:
            safe_error = f"{type(exc).__name__}: intraday delivery failed"[:512]
            with engine.begin() as connection:
                connection.execute(
                    text(
                        f"""
                        UPDATE {OUTBOX_TABLE}
                        SET status='FAILED', next_retry_at=:next_retry_at,
                            claimed_at=NULL, error_message=:error_message,
                            updated_at=:now
                        WHERE outbox_id=:outbox_id
                        """
                    ),
                    {
                        "next_retry_at": now + timedelta(minutes=_backoff_minutes(attempts)),
                        "error_message": safe_error,
                        "now": now,
                        "outbox_id": outbox_id,
                    },
                )
            failures.append(outbox_id)
            break
        with engine.begin() as connection:
            connection.execute(
                text(
                    f"""
                    UPDATE {OUTBOX_TABLE}
                    SET status='SENT', sent_at=:now, claimed_at=NULL,
                        delivery_id=:delivery_id, next_retry_at=NULL,
                        error_message=NULL, updated_at=:now
                    WHERE outbox_id=:outbox_id
                    """
                ),
                {
                    "now": now,
                    "delivery_id": str(getattr(result, "delivery_id", ""))[:36] or None,
                    "outbox_id": outbox_id,
                },
            )
        delivered += 1
    if failures:
        raise DeliveryDispatchError("盘中研究验收或发送失败，详情已持久化到 outbox")
    return delivered


def _persist_observation(
    connection: Connection,
    *,
    observation_id: str,
    snapshot: ValidatedSnapshot,
    current: Mapping[str, Any],
    now: datetime,
    minute_number: int,
) -> None:
    receipt = snapshot.receipt
    market = current["market"]
    connection.execute(
        text(
            f"""
            INSERT INTO {OBSERVATION_TABLE} (
                observation_id, trade_date, source_snapshot_at, observed_at,
                session_minute, source_provider, source_receipt_id,
                expected_count, observed_count, coverage, median_return_pct,
                equal_weight_return_pct, positive_breadth_pct, total_amount,
                amount_delta, market_json, sector_json, key_stock_json,
                style_json, benchmark_json, quality_status, config_version,
                config_hash, created_at
            ) VALUES (
                :observation_id, :trade_date, :source_snapshot_at, :observed_at,
                :session_minute, :source_provider, :source_receipt_id,
                :expected_count, :observed_count, :coverage, :median_return_pct,
                :equal_weight_return_pct, :positive_breadth_pct, :total_amount,
                :amount_delta, :market_json, :sector_json, :key_stock_json,
                :style_json, :benchmark_json, 'PASS', :config_version,
                :config_hash, :created_at
            )
            """
        ),
        {
            "observation_id": observation_id,
            "trade_date": now.date(),
            "source_snapshot_at": _as_naive_cn(receipt["source_generated_at"]),
            "observed_at": now,
            "session_minute": minute_number,
            "source_provider": str(receipt.get("source_provider")),
            "source_receipt_id": str(receipt.get("receipt_id")),
            "expected_count": int(_finite(receipt.get("expected_count"), 0)),
            "observed_count": int(_finite(receipt.get("observed_count"), 0)),
            "coverage": _finite(receipt.get("coverage")),
            "median_return_pct": market["median_return_pct"],
            "equal_weight_return_pct": market["equal_weight_return_pct"],
            "positive_breadth_pct": market["positive_breadth_pct"],
            "total_amount": market["total_amount"],
            "amount_delta": market["amount_delta"],
            "market_json": _json(market),
            "sector_json": _json(current["sectors"]),
            "key_stock_json": _json(current["key_stocks"]),
            "style_json": _json(current["style"]),
            "benchmark_json": _json(current["benchmarks"]),
            "config_version": CONFIG_VERSION,
            "config_hash": CONFIG_HASH,
            "created_at": now,
        },
    )


def _is_trade_day(engine: Engine, target: date) -> bool:
    try:
        with engine.connect() as connection:
            row = connection.execute(
                text(
                    "SELECT trade_status FROM si_trade_calendar "
                    "WHERE trade_date = :trade_date LIMIT 1"
                ),
                {"trade_date": target},
            ).first()
    except Exception as exc:
        raise QualityGateError("trade_calendar_error", "交易日历查询失败，已关闭播报") from exc
    if row is None or row[0] is None:
        raise QualityGateError("trade_calendar_unknown", "交易日历状态未知，已关闭播报")
    return int(row[0]) == 1


def _evaluate(
    current: Mapping[str, Any],
    history: Sequence[Mapping[str, Any]],
    previous_states: Mapping[str, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    from .rules import evaluate_events

    events = evaluate_events(dict(current), list(history), previous_events=previous_states)
    return [dict(event) for event in (events or [])]


def run_intraday_scan(
    main_engine: Engine,
    current_engine: Engine,
    *,
    mode: str = "shadow",
    now: datetime | None = None,
    benchmark_fetcher: Callable[..., list[dict[str, Any]]] = fetch_benchmark_quotes,
    research_generator: Callable | None = None,
) -> dict[str, Any]:
    """Run one source-batch-idempotent scan and optionally drain live outbox."""

    normalized_mode = str(mode or "shadow").strip().lower()
    if normalized_mode not in {"shadow", "live"}:
        raise ValueError("mode must be shadow or live")
    observed_at = _as_naive_cn(now or china_now())
    assert observed_at is not None
    minute_number = session_minute(observed_at)
    if minute_number is None:
        hhmm = observed_at.hour * 60 + observed_at.minute
        pattern_close = None
        holding_premarket = None
        event_premarket = None
        prev_mainline_open = None
        if 9 * 60 + 8 <= hhmm <= 9 * 60 + 29:
            try:
                if _is_trade_day(main_engine, observed_at.date()):
                    ensure_intraday_alert_tables(main_engine)
                    from server.common.pattern_theme_alert import scan_overnight_event_concept_premarket

                    event_premarket = scan_overnight_event_concept_premarket(
                        main_engine,
                        mode=normalized_mode,
                        now=observed_at,
                    )
            except Exception as exc:
                LOGGER.warning("pattern event premarket scan skipped: %s", type(exc).__name__)
        if 9 * 60 + 26 <= hhmm <= 9 * 60 + 29:
            try:
                if _is_trade_day(main_engine, observed_at.date()):
                    ensure_intraday_alert_tables(main_engine)
                    from server.common.pattern_theme_alert import scan_prev_mainline_morning_open_alert

                    prev_mainline_open = scan_prev_mainline_morning_open_alert(
                        main_engine,
                        current_engine,
                        mode=normalized_mode,
                        now=observed_at,
                    )
            except Exception as exc:
                LOGGER.warning("prev mainline morning open scan skipped: %s", type(exc).__name__)
        if 9 * 60 + 25 <= hhmm <= 9 * 60 + 29:
            try:
                if _is_trade_day(main_engine, observed_at.date()):
                    ensure_intraday_alert_tables(main_engine)
                    holding_premarket = scan_holding_t0_premarket_plan(
                        main_engine,
                        main_engine,
                        mode=normalized_mode,
                        now=observed_at,
                    )
            except Exception as exc:
                LOGGER.warning("holding t0 premarket scan skipped: %s", type(exc).__name__)
        if 15 * 60 + 1 <= hhmm <= 15 * 60 + 10:
            try:
                if _is_trade_day(main_engine, observed_at.date()):
                    ensure_intraday_alert_tables(main_engine)
                    from server.common.pattern_theme_alert import scan_pattern_theme_close_alerts

                    pattern_close = scan_pattern_theme_close_alerts(
                        main_engine,
                        current_engine,
                        trade_date=observed_at.date().isoformat(),
                        mode=normalized_mode,
                        now=observed_at,
                    )
            except Exception as exc:
                LOGGER.warning("pattern theme close scan skipped: %s", type(exc).__name__)
        out = {"status": "skipped", "reason": "outside_intraday_window", "mode": normalized_mode}
        if event_premarket is not None:
            out["event_premarket"] = event_premarket
        if prev_mainline_open is not None:
            out["prev_mainline_open"] = prev_mainline_open
        if holding_premarket is not None:
            out["holding_t0_premarket"] = holding_premarket
        if pattern_close is not None:
            out["pattern_theme_close"] = pattern_close
        return out
    if not _is_trade_day(main_engine, observed_at.date()):
        return {"status": "skipped", "reason": "non_trading_day", "mode": normalized_mode}

    ensure_intraday_alert_tables(main_engine)
    from .research import expire_research_batches

    expired_batches = 0
    emissions_count = 0
    research_batch = None
    duplicate = False
    observation_id = ""
    snapshot_receipt_id = ""
    warnings: list[str] = []
    research_result = None
    delivered = 0
    market_error: Exception | None = None
    holding_t0 = {"checked": 0, "triggered": 0, "delivered": 0}
    holding_risk = {"checked": 0, "triggered": 0, "delivered": 0}
    intraday_pulse_alert: dict[str, Any] = {"triggered": 0, "delivered": 0}
    pattern_theme: dict[str, Any] = {"status": "skipped", "delivered": 0}
    try:
        expired_batches = expire_research_batches(main_engine, now=observed_at, limit=10)
        snapshot = _load_validated_snapshot_with_retry(
            current_engine,
            now=observed_at,
        )
        observation_id = make_observation_id(snapshot.receipt)
        snapshot_receipt_id = str(snapshot.receipt.get("receipt_id") or "")
        warnings = list(snapshot.warnings)
        membership, sector_metadata = load_sector_membership(main_engine, trade_date=observed_at.date())
        try:
            benchmark_quotes = benchmark_fetcher(now=observed_at)
        except Exception as exc:
            LOGGER.warning("intraday benchmark source unavailable: %s", type(exc).__name__)
            benchmark_quotes = []
            warnings.append("benchmark_source_unavailable")

        from .research import queue_research_batch, process_research_batch, research_batch_id

        with mysql_named_lock(main_engine, LOCK_NAME, timeout_seconds=0) as connection:
            try:
                existing = connection.execute(
                    text(
                        f"SELECT observation_id FROM {OBSERVATION_TABLE} "
                        "WHERE observation_id = :observation_id LIMIT 1"
                    ),
                    {"observation_id": observation_id},
                ).first()
                if existing:
                    duplicate = True
                    found_batch = connection.execute(text(
                        f"SELECT outbox_id FROM {OUTBOX_TABLE} WHERE outbox_id=:id LIMIT 1"),
                        {"id": research_batch_id(observation_id, normalized_mode)}).first()
                    research_batch = str(found_batch[0]) if found_batch else None
                    connection.commit()
                else:
                    previous = _load_previous_observation(connection, observed_at.date())
                    market = compute_market_metrics(
                        snapshot.rows,
                        (previous or {}).get("market"),
                    )
                    benchmarks = prepare_benchmark_snapshot(
                        connection,
                        benchmark_quotes,
                        trade_date=observed_at.date(),
                        observed_at=observed_at,
                        minute_number=minute_number,
                    )
                    sectors = aggregate_sectors(
                        snapshot.rows,
                        membership,
                        sector_metadata,
                        (previous or {}).get("sectors"),
                    )
                    current = {
                        "observation_id": observation_id,
                        "trade_date": observed_at.date().isoformat(),
                        "source_receipt": dict(snapshot.receipt),
                        "observed_at": observed_at,
                        "source_snapshot_at": _as_naive_cn(snapshot.receipt.get("source_generated_at")),
                        "session_minute": minute_number,
                        "coverage": _finite(snapshot.receipt.get("coverage")),
                        "observed_count": int(_finite(snapshot.receipt.get("observed_count"), 0)),
                        "expected_count": int(_finite(snapshot.receipt.get("expected_count"), 0)),
                        "source_provider": str(snapshot.receipt.get("source_provider") or ""),
                        "market": market,
                        "sectors": sectors,
                        "key_stocks": build_key_stocks(snapshot.rows),
                        "benchmarks": benchmarks,
                        "style": {},
                        "quality": {
                            "status": "PASS",
                            "source_provider": snapshot.receipt.get("source_provider"),
                            "receipt_id": snapshot.receipt.get("receipt_id"),
                            "coverage": _finite(snapshot.receipt.get("coverage")),
                            "batch_verified": "receipt_batch_unverifiable" not in warnings,
                            "warnings": warnings,
                        },
                    }
                    current["style"] = compute_style(benchmarks, sectors)
                    _persist_observation(
                        connection,
                        observation_id=observation_id,
                        snapshot=snapshot,
                        current=current,
                        now=observed_at,
                        minute_number=minute_number,
                    )
                    history = _load_history(connection, observed_at.date())
                    # Exclude the just-persisted current row from the historical window.
                    previous_states = _state_rows(connection, observed_at.date())
                    history = history[:-1]
                    history = [
                        item for item in history
                        if (int(item["session_minute"]) >= 121) == (minute_number >= 121)
                    ]
                    candidates = _evaluate(current, history, previous_states)
                    previous_states,emitted_today=_publication_reservations(connection,observed_at.date(),normalized_mode,previous_states)
                    states, emissions = advance_states(
                        previous_states,
                        candidates,
                        now=observed_at,
                        emitted_today=emitted_today,
                    )
                    for state in states:
                        _upsert_state(connection, observed_at.date(), state)
                    if emissions:
                        research_batch = queue_research_batch(
                            connection, observation=current, history=history,
                            emissions=emissions, mode=normalized_mode, now=observed_at,
                        )
                    emissions_count = len(emissions)
                    connection.commit()
            except Exception:
                connection.rollback()
                raise

        # Both the transaction and named lock have ended before any provider call.
        research_result = process_research_batch(
            main_engine, outbox_id=research_batch, generator=research_generator, now_fn=china_now,
        ) if research_batch else None
        delivered = drain_outbox(main_engine, mode=normalized_mode, now=china_now())
    except Exception as exc:
        market_error = exc
    finally:
        # Holding T+0 and direct news alerts use minute bars + dual-source quotes;
        # keep them running even if full-market QMT breadth snapshot hiccups.
        try:
            holding_t0 = scan_holding_t0_pullback_alerts(
                main_engine,
                current_engine,
                mode=normalized_mode,
                now=china_now(),
            )
        except Exception as exc:
            LOGGER.warning("holding t0 pullback scan skipped: %s", type(exc).__name__)
        try:
            obs_hhmm = observed_at.hour * 60 + observed_at.minute
            if 9 * 60 + 35 <= obs_hhmm <= 14 * 60 + 55:
                holding_risk = scan_holding_risk_discipline_alerts(
                    main_engine,
                    current_engine,
                    mode=normalized_mode,
                    now=observed_at,
                )
        except Exception as exc:
            LOGGER.warning("holding risk discipline scan skipped: %s", type(exc).__name__)
        try:
            obs_hhmm = observed_at.hour * 60 + observed_at.minute
            if (9 * 60 + 35 <= obs_hhmm <= 11 * 60 + 30) or (13 * 60 <= obs_hhmm <= 14 * 60 + 45):
                intraday_pulse_alert = scan_intraday_reversal_radar_alert(
                    main_engine,
                    current_engine,
                    mode=normalized_mode,
                    now=observed_at,
                )
        except Exception as exc:
            LOGGER.warning("intraday reversal/radar pulse scan skipped: %s", type(exc).__name__)
        try:
            obs_hhmm = observed_at.hour * 60 + observed_at.minute
            if 14 * 60 + 45 <= obs_hhmm <= 14 * 60 + 55:
                scan_holding_t0_eod_buyback_decision(
                    main_engine,
                    current_engine,
                    mode=normalized_mode,
                    now=observed_at,
                )
        except Exception as exc:
            LOGGER.warning("holding t0 eod buyback scan skipped: %s", type(exc).__name__)
        try:
            obs_hhmm = observed_at.hour * 60 + observed_at.minute
            if 9 * 60 + 30 <= obs_hhmm <= 9 * 60 + 42:
                from server.common.pattern_theme_alert import scan_prev_mainline_morning_open_alert

                scan_prev_mainline_morning_open_alert(
                    main_engine,
                    current_engine,
                    mode=normalized_mode,
                    now=observed_at,
                )
        except Exception as exc:
            LOGGER.warning("prev mainline morning open intraday fallback skipped: %s", type(exc).__name__)
        try:
            from server.common.pattern_theme_alert import scan_pattern_theme_intraday_alerts

            pattern_theme = scan_pattern_theme_intraday_alerts(
                main_engine,
                current_engine,
                mode=normalized_mode,
                now=observed_at,
            )
        except Exception as exc:
            LOGGER.warning("pattern theme intraday scan skipped: %s", type(exc).__name__)
    if market_error is not None:
        raise market_error
    return {
        "status": "duplicate" if duplicate else "ok",
        "mode": normalized_mode,
        "observation_id": observation_id,
        "source_receipt_id": snapshot_receipt_id,
        "emissions": emissions_count,
        "expired_research_batches": expired_batches,
        "research_batch_id": research_batch,
        "research_status": (research_result or {}).get("status"),
        "delivered": delivered,
        "holding_t0": holding_t0,
        "holding_risk": holding_risk,
        "intraday_pulse_alert": intraday_pulse_alert,
        "pattern_theme": pattern_theme,
        "warnings": warnings,
    }


def dispatch_holding_alert_notifications(
    main_engine: Engine,
    evaluated: Sequence[Mapping[str, Any]],
    *,
    mode: str = "live",
    now: datetime | None = None,
    delivery_fn: Callable[..., Any] | None = None,
    webhook_getter: Callable[..., str] | None = None,
    cooldown_minutes: int = HOLDING_T0_COOLDOWN_MINUTES,
) -> int:
    """Deduplicate, send WeCom notifications for live alerts, and persist state atomically."""
    if not evaluated:
        return 0
    from contextlib import nullcontext
    from server.common.holding_t0_alert import format_holding_t0_wecom_markdown

    observed_at = _as_naive_cn(now or china_now())
    assert observed_at is not None
    trade_day = observed_at.date()
    trade_date = trade_day.isoformat()

    rank = {"WATCH": 1, "HIGH": 2}
    channel_specs: list[tuple[Mapping[str, Any], dict[str, Any]]] = []
    for alert in evaluated:
        code = str(alert["stock_code"])
        if alert.get("triggered"):
            sev = str(alert["severity"])
            channel_specs.append((
                alert,
                {
                    "key": f"HOLDING_T0:{code}",
                    "event_type": "HOLDING_T0_PULLBACK",
                    "direction": "SELL_T0",
                    "state": sev,
                    "severity": 3 if sev == "HIGH" else 2,
                    "escalate_high": True,
                },
            ))
        if alert.get("buyback_triggered"):
            channel_specs.append((
                alert,
                {
                    "key": f"HOLDING_BUYBACK:{code}",
                    "event_type": "HOLDING_T0_BUYBACK",
                    "direction": "BUY_T0",
                    "state": "BUYBACK",
                    "severity": 2,
                    "escalate_high": False,
                },
            ))
        act_news = [
            nh for nh in (alert.get("news_hits") or [])
            if str(nh.get("direction") or "") in {"RISK", "CATALYST"}
        ]
        if act_news:
            top_news = act_news[0]
            news_sig = _holding_news_state_sig(top_news.get("direction"), top_news.get("title"))
            channel_specs.append((
                alert,
                {
                    "key": f"HOLDING_NEWS:{code}",
                    "event_type": "HOLDING_NEWS_ALERT",
                    "direction": str(top_news.get("direction") or "NEWS"),
                    "state": news_sig,
                    "severity": 3 if top_news.get("direction") == "RISK" else 2,
                    "escalate_high": False,
                },
            ))

    if not channel_specs:
        return 0

    is_mysql = getattr(getattr(main_engine, "dialect", None), "name", "") == "mysql"
    lock_cm = mysql_named_lock(main_engine, HOLDING_ALERT_LOCK_NAME, timeout_seconds=1) if is_mysql else nullcontext()
    with _HOLDING_ALERT_DISPATCH_LOCK:
        with lock_cm:
            with main_engine.connect() as conn:
                prev_rows = conn.execute(
                    text(
                        f"SELECT * FROM {STATE_TABLE} WHERE trade_date = :td "
                        "AND event_type IN ('HOLDING_T0_PULLBACK', 'HOLDING_T0_BUYBACK', 'HOLDING_NEWS_ALERT')"
                    ),
                    {"td": trade_day},
                ).mappings().all()
            prev_by_key = {str(r["event_key"]): dict(r) for r in prev_rows}
            engine_tag = id(main_engine)
            # Prune stale dates from process-local fallback cache
            for mk in [k for k in _HOLDING_ALERT_MEM_SENT if k[1] != trade_date]:
                _HOLDING_ALERT_MEM_SENT.pop(mk, None)
            to_notify: list[Mapping[str, Any]] = []
            notified_alert_ids: set[int] = set()
            to_notify_keys: set[str] = set()
            high_count_by_key: dict[str, int] = {}
            for alert, spec in channel_specs:
                key = spec["key"]
                prev = prev_by_key.get(key) or {}
                prev_ev = _json_object(prev.get("evidence_json"))
                mem_prev = _HOLDING_ALERT_MEM_SENT.get((engine_tag, trade_date, key)) or {}
                state_val = str(spec["state"])[:_ALERT_STATE_MAX_LEN]
                db_sent = str(prev.get("last_sent_state") or "")[:_ALERT_STATE_MAX_LEN]
                mem_sent = str(mem_prev.get("last_sent_state") or "")[:_ALERT_STATE_MAX_LEN]
                prev_sent = db_sent or mem_sent
                if db_sent and mem_sent and rank.get(mem_sent, 0) > rank.get(db_sent, 0):
                    prev_sent = mem_sent
                cd_db = _as_naive_cn(prev.get("cooldown_until"))
                cd_mem = _as_naive_cn(mem_prev.get("cooldown_until"))
                cd_until = max((c for c in (cd_db, cd_mem) if c is not None), default=None)
                db_high_cnt = int(prev_ev.get("high_sent_count") or (1 if db_sent == "HIGH" else 0))
                mem_high_cnt = int(mem_prev.get("high_sent_count") or (1 if mem_sent == "HIGH" else 0))
                high_sent_count = max(db_high_cnt, mem_high_cnt)
                high_count_by_key[key] = high_sent_count
                if spec["escalate_high"]:
                    escalated = rank.get(state_val, 0) > rank.get(prev_sent, 0)
                    cd_expired = cd_until is not None and observed_at >= cd_until
                    should_send = (
                        (not prev_sent)
                        or escalated
                        or (
                            state_val == "HIGH"
                            and cd_expired
                            and high_sent_count < HOLDING_T0_MAX_DAILY_HIGH_ALERTS
                        )
                    )
                else:
                    should_send = (not prev_sent) or (prev_sent != state_val)
                if should_send:
                    to_notify_keys.add(key)
                    if id(alert) not in notified_alert_ids:
                        notified_alert_ids.add(id(alert))
                        to_notify.append(alert)

            delivered = 0
            delivered_ok = False
            try:
                if mode == "live" and to_notify:
                    resolve_wh = webhook_getter or get_wecom_webhook
                    send_fn = delivery_fn or deliver_markdown
                    webhook = resolve_wh("holding_t0", required=True)
                    body = format_holding_t0_wecom_markdown(
                        to_notify,
                        trade_date=trade_date,
                        as_of=observed_at.strftime("%H:%M:%S"),
                    )
                    send_fn(
                        webhook,
                        body,
                        engine=main_engine,
                        delivery_kind="intraday_holding_t0_alert",
                        title="持仓盘中做T与消息联动提醒",
                        webhook_kind="holding_t0",
                    )
                    delivered = len(to_notify)
                    delivered_ok = True
                    # Record process-local cooldown immediately so DB write failures can never cause a 10s spam loop
                    for _alert, spec in channel_specs:
                        key = spec["key"]
                        if key in to_notify_keys:
                            st_v = str(spec["state"])[:_ALERT_STATE_MAX_LEN]
                            new_high_cnt = high_count_by_key.get(key, 0) + (1 if st_v == "HIGH" else 0)
                            _HOLDING_ALERT_MEM_SENT[(engine_tag, trade_date, key)] = {
                                "last_sent_state": st_v,
                                "cooldown_until": observed_at + timedelta(minutes=cooldown_minutes),
                                "high_sent_count": new_high_cnt,
                            }
            finally:
                try:
                    with main_engine.begin() as conn:
                        for alert, spec in channel_specs:
                            key = spec["key"]
                            prev = prev_by_key.get(key) or {}
                            prev_ev = _json_object(prev.get("evidence_json"))
                            state_val = str(spec["state"])[:_ALERT_STATE_MAX_LEN]
                            mark_sent = delivered_ok and key in to_notify_keys
                            sent_state = state_val if mark_sent else (
                                str(prev["last_sent_state"])[:_ALERT_STATE_MAX_LEN]
                                if prev.get("last_sent_state") is not None
                                else None
                            )
                            sent_at = observed_at if mark_sent else prev.get("last_sent_at")
                            next_cd = (observed_at + timedelta(minutes=cooldown_minutes)) if mark_sent else prev.get("cooldown_until")
                            ev_payload = dict(alert)
                            if spec["event_type"] == "HOLDING_T0_PULLBACK":
                                init_px = (
                                    prev_ev.get("initial_sell_price")
                                    or alert.get("first_trigger_price")
                                    or alert.get("first_watch_price")
                                    or (alert.get("metrics") or {}).get("price")
                                )
                                init_qty = prev_ev.get("initial_sell_shares") or alert.get("suggested_shares")
                                if init_px is not None:
                                    ev_payload["initial_sell_price"] = init_px
                                if init_qty:
                                    ev_payload["initial_sell_shares"] = int(init_qty)
                                prev_hc = high_count_by_key.get(key, 0)
                                ev_payload["high_sent_count"] = prev_hc + (1 if (mark_sent and state_val == "HIGH") else 0)
                            _upsert_state(
                                conn,
                                trade_day,
                                {
                                    "event_key": key,
                                    "cycle": 1,
                                    "event_type": spec["event_type"],
                                    "subject_code": alert["stock_code"],
                                    "subject_name": alert["short_name"],
                                    "direction": spec["direction"],
                                    "state": state_val,
                                    "severity": spec["severity"],
                                    "hit_count": int(prev.get("hit_count") or 0) + 1,
                                    "miss_count": 0,
                                    "first_seen_at": prev.get("first_seen_at") or observed_at,
                                    "last_seen_at": observed_at,
                                    "last_sent_state": sent_state,
                                    "last_sent_at": sent_at,
                                    "cooldown_until": next_cd,
                                    "evidence": ev_payload,
                                    "updated_at": observed_at,
                                },
                            )
                except Exception:
                    LOGGER.exception("holding alert state upsert failed (in-process cooldown active)")
            return delivered


def scan_candidate_pool_live_alerts(
    main_engine: Engine,
    *,
    mode: str = "live",
    now: datetime | None = None,
    delivery_fn: Callable[..., Any] | None = None,
    webhook_getter: Callable[..., str] | None = None,
) -> dict[str, Any]:
    """Scan active daily action-pool candidates for intraday RISK/CATALYST news & new additions; push WeCom once."""
    from contextlib import nullcontext
    from server.common.holding_t0_alert import load_holding_live_news
    from server.engine.strategy_four_lanes import load_action_pool

    observed_at = _as_naive_cn(now or china_now())
    assert observed_at is not None
    trade_day = observed_at.date()
    trade_date = trade_day.isoformat()

    pool = load_action_pool(main_engine, edition="auto")
    flat_items = [it for it in (pool.get("flat_items") or []) if isinstance(it, Mapping) and str(it.get("stock_code") or "").strip()]
    if not flat_items:
        return {"checked": 0, "triggered": 0, "delivered": 0}

    holders = [
        {
            "stock_code": str(it.get("stock_code") or "").strip().zfill(6),
            "short_name": str(it.get("stock_name") or it.get("short_name") or "").strip(),
        }
        for it in flat_items
    ]
    news_by_code = load_holding_live_news(main_engine, holders, trade_date=trade_date)

    specs: list[dict[str, Any]] = []
    for it in flat_items:
        code = str(it.get("stock_code") or "").strip().zfill(6)
        name = str(it.get("stock_name") or it.get("short_name") or code)
        lane_name = str(it.get("lane_name") or it.get("lane") or "票池")
        pm_adj = str(it.get("premarket_adjustment") or "").strip().upper()
        if pm_adj in {"ADDED_CATALYST", "ADDED_RESONANCE", "ADDED_INTRADAY"}:
            badge_lbl = "盘前新增" if pm_adj in {"ADDED_CATALYST", "ADDED_RESONANCE"} else "盘中新增"
            reason_txt = str((it.get("premarket_reasons") or [""])[0] or it.get("reason") or "")[:80]
            specs.append({
                "key": f"POOL_NEW:{code}",
                "event_type": "POOL_NEW_PICK",
                "direction": "NEW",
                "state": pm_adj[:_ALERT_STATE_MAX_LEN],
                "severity": 2,
                "stock_code": code,
                "short_name": name,
                "lane_name": lane_name,
                "badge": f"🆕 {badge_lbl}",
                "summary": reason_txt or "触发催化新入候选池",
                "advice": "结合 09:26 竞价/分时承接观察，勿盲目追高",
            })
        act_news = [
            nh for nh in (news_by_code.get(code) or [])
            if str(nh.get("direction") or "") in {"RISK", "CATALYST"}
        ]
        act_news.sort(key=lambda x: 0 if str(x.get("direction")) == "RISK" else 1)
        if act_news:
            top = act_news[0]
            direction = str(top.get("direction") or "RISK")
            title = str(top.get("title") or "")
            sig = _holding_news_state_sig(direction, title)
            is_risk = direction == "RISK"
            specs.append({
                "key": f"POOL_NEWS:{code}",
                "event_type": "POOL_NEWS_ALERT",
                "direction": direction[:16],
                "state": sig,
                "severity": 3 if is_risk else 2,
                "stock_code": code,
                "short_name": name,
                "lane_name": lane_name,
                "badge": "⚠️ 突发利空黑天鹅" if is_risk else "🔥 突发利好",
                "summary": f"{title[:80]}（{top.get('publish_time') or ''} {top.get('source') or ''}）",
                "advice": "立即剔除开仓计划、严防踩雷！" if is_risk else "结合竞价与分时承接观察，禁追高一字板",
            })

    if not specs:
        return {"checked": len(flat_items), "triggered": 0, "delivered": 0}

    is_mysql = getattr(getattr(main_engine, "dialect", None), "name", "") == "mysql"
    lock_cm = mysql_named_lock(main_engine, HOLDING_ALERT_LOCK_NAME, timeout_seconds=1) if is_mysql else nullcontext()
    engine_tag = id(main_engine)
    with _HOLDING_ALERT_DISPATCH_LOCK:
        with lock_cm:
            with main_engine.connect() as conn:
                prev_rows = conn.execute(
                    text(
                        f"SELECT * FROM {STATE_TABLE} WHERE trade_date = :td "
                        "AND event_type IN ('POOL_NEWS_ALERT', 'POOL_NEW_PICK')"
                    ),
                    {"td": trade_day},
                ).mappings().all()
            prev_by_key = {str(r["event_key"]): dict(r) for r in prev_rows}
            to_send: list[dict[str, Any]] = []
            for sp in specs:
                key = sp["key"]
                st_val = str(sp["state"])[:_ALERT_STATE_MAX_LEN]
                prev = prev_by_key.get(key) or {}
                mem_prev = _HOLDING_ALERT_MEM_SENT.get((engine_tag, trade_date, key)) or {}
                prev_sent = (str(prev.get("last_sent_state") or "") or str(mem_prev.get("last_sent_state") or ""))[:_ALERT_STATE_MAX_LEN]
                if not prev_sent or prev_sent != st_val:
                    to_send.append(sp)

            if not to_send:
                return {"checked": len(flat_items), "triggered": len(specs), "delivered": 0}

            delivered = 0
            delivered_ok = False
            try:
                if mode == "live":
                    resolve_wh = webhook_getter or get_wecom_webhook
                    send_fn = delivery_fn or deliver_markdown
                    webhook = resolve_wh("holding_t0", required=False) or resolve_wh("intraday", required=False) or resolve_wh("briefing", required=True)
                    lines = [
                        f"### 🚨 今日票池候选·盘中突发预警（{trade_date} {observed_at.strftime('%H:%M:%S')}）",
                        "> 以下为**今日票池候选股**（非持仓）实时利空黑天鹅/利好/新增播报：",
                        "",
                    ]
                    for sp in to_send[:8]:
                        lines.append(
                            f"- **{sp['badge']}**｜`{sp['stock_code']} {sp['short_name']}`（{sp['lane_name']}）\n"
                            f"  - 事件：{sp['summary']}\n"
                            f"  - 应对：{sp['advice']}"
                        )
                    send_fn(
                        webhook,
                        "\n".join(lines),
                        engine=main_engine,
                        delivery_kind="intraday_pool_news_alert",
                        title="今日票池候选突发利空/利好预警",
                        webhook_kind="holding_t0",
                    )
                    delivered = len(to_send)
                    delivered_ok = True
                    for sp in to_send:
                        _HOLDING_ALERT_MEM_SENT[(engine_tag, trade_date, sp["key"])] = {
                            "last_sent_state": str(sp["state"])[:_ALERT_STATE_MAX_LEN],
                            "cooldown_until": observed_at + timedelta(minutes=HOLDING_T0_COOLDOWN_MINUTES),
                            "high_sent_count": 1,
                        }
            finally:
                try:
                    with main_engine.begin() as conn:
                        for sp in specs:
                            key = sp["key"]
                            prev = prev_by_key.get(key) or {}
                            st_val = str(sp["state"])[:_ALERT_STATE_MAX_LEN]
                            mark_sent = delivered_ok and any(x["key"] == key for x in to_send)
                            sent_state = st_val if mark_sent else (
                                str(prev["last_sent_state"])[:_ALERT_STATE_MAX_LEN]
                                if prev.get("last_sent_state") is not None
                                else None
                            )
                            _upsert_state(
                                conn,
                                trade_day,
                                {
                                    "event_key": key,
                                    "cycle": 1,
                                    "event_type": sp["event_type"],
                                    "subject_code": sp["stock_code"],
                                    "subject_name": sp["short_name"],
                                    "direction": sp["direction"],
                                    "state": st_val,
                                    "severity": sp["severity"],
                                    "hit_count": int(prev.get("hit_count") or 0) + 1,
                                    "miss_count": 0,
                                    "first_seen_at": prev.get("first_seen_at") or observed_at,
                                    "last_seen_at": observed_at,
                                    "last_sent_state": sent_state,
                                    "last_sent_at": observed_at if mark_sent else prev.get("last_sent_at"),
                                    "cooldown_until": (observed_at + timedelta(minutes=HOLDING_T0_COOLDOWN_MINUTES)) if mark_sent else prev.get("cooldown_until"),
                                    "evidence": sp,
                                    "updated_at": observed_at,
                                },
                            )
                except Exception:
                    LOGGER.exception("pool news alert state upsert failed (in-process cooldown active)")
            return {"checked": len(flat_items), "triggered": len(specs), "delivered": delivered}


def scan_holding_t0_premarket_plan(
    main_engine: Engine,
    kline_engine: Engine | None = None,
    *,
    mode: str = "shadow",
    now: datetime | None = None,
    delivery_fn: Callable[..., Any] | None = None,
    webhook_getter: Callable[..., str] | None = None,
) -> dict[str, Any]:
    """Send one idempotent pre-market Eastmoney conditional-order card per trading day."""
    from contextlib import nullcontext
    from server.common.holding_t0_alert import (
        build_holding_premarket_t0_plan,
        format_holding_t0_premarket_wecom_markdown,
    )

    observed_at = _as_naive_cn(now or china_now())
    assert observed_at is not None
    trade_day = observed_at.date()
    trade_date = trade_day.isoformat()
    plan_key = f"HOLDING_T0_PREMARKET:{trade_date}"

    is_mysql = getattr(getattr(main_engine, "dialect", None), "name", "") == "mysql"
    lock_cm = mysql_named_lock(main_engine, HOLDING_ALERT_LOCK_NAME, timeout_seconds=1) if is_mysql else nullcontext()
    with _HOLDING_ALERT_DISPATCH_LOCK:
        with lock_cm:
            with main_engine.connect() as conn:
                prev = conn.execute(
                    text(
                        f"SELECT * FROM {STATE_TABLE} WHERE trade_date = :td "
                        "AND event_key = :k LIMIT 1"
                    ),
                    {"td": trade_day, "k": plan_key},
                ).mappings().first()
            prev_dict = dict(prev) if prev else {}
            if str(prev_dict.get("last_sent_state") or "") == "SENT":
                return {"status": "already_sent", "trade_date": trade_date, "delivered": 0}

            plans = build_holding_premarket_t0_plan(main_engine, kline_engine, trade_date=trade_date)
            if not plans:
                return {"status": "empty", "trade_date": trade_date, "delivered": 0}

            body = format_holding_t0_premarket_wecom_markdown(
                plans,
                trade_date=trade_date,
                as_of=observed_at.strftime("%H:%M"),
            )
            delivered = 0
            delivered_ok = False
            try:
                if mode == "live":
                    resolve_wh = webhook_getter or get_wecom_webhook
                    send_fn = delivery_fn or deliver_markdown
                    webhook = resolve_wh("holding_t0", required=True)
                    send_fn(
                        webhook,
                        body,
                        engine=main_engine,
                        delivery_kind="premarket_holding_t0_plan",
                        title="今日东财条件单参数",
                        webhook_kind="holding_t0",
                    )
                    delivered = 1
                    delivered_ok = True
            finally:
                with main_engine.begin() as conn:
                    _upsert_state(
                        conn,
                        trade_day,
                        {
                            "event_key": plan_key,
                            "cycle": 1,
                            "event_type": "HOLDING_T0_PREMARKET",
                            "subject_code": trade_date,
                            "subject_name": "今日东财条件单参数",
                            "direction": "PLAN",
                            "state": "SENT" if delivered_ok else "READY",
                            "severity": 2,
                            "hit_count": int(prev_dict.get("hit_count") or 0) + 1,
                            "miss_count": 0,
                            "first_seen_at": prev_dict.get("first_seen_at") or observed_at,
                            "last_seen_at": observed_at,
                            "last_sent_state": "SENT" if delivered_ok else prev_dict.get("last_sent_state"),
                            "last_sent_at": observed_at if delivered_ok else prev_dict.get("last_sent_at"),
                            "cooldown_until": None,
                            "evidence": {"plans": plans},
                            "updated_at": observed_at,
                        },
                    )
            return {
                "status": "ok",
                "trade_date": trade_date,
                "count": len(plans),
                "delivered": delivered,
                "markdown": body if mode != "live" else "",
            }


def scan_holding_t0_eod_buyback_decision(
    main_engine: Engine,
    current_engine: Engine | None = None,
    *,
    mode: str = "shadow",
    now: datetime | None = None,
    live_quotes: Mapping[str, Mapping[str, Any]] | None = None,
    delivery_fn: Callable[..., Any] | None = None,
    webhook_getter: Callable[..., str] | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Send 14:45 tail buyback decision card for holdings that triggered a T+0 sell earlier today."""
    from contextlib import nullcontext
    from server.common.holding_t0_alert import (
        _pos,
        _round_lot_shares,
        format_holding_t0_eod_buyback_wecom_markdown,
    )

    observed_at = _as_naive_cn(now or china_now())
    assert observed_at is not None
    hhmm = observed_at.hour * 60 + observed_at.minute
    if not force and not (14 * 60 + 45 <= hhmm <= 14 * 60 + 55):
        return {"status": "skipped", "reason": "outside_eod_buyback_window", "delivered": 0}

    trade_day = observed_at.date()
    trade_date = trade_day.isoformat()
    is_mysql = getattr(getattr(main_engine, "dialect", None), "name", "") == "mysql"
    lock_cm = mysql_named_lock(main_engine, HOLDING_ALERT_LOCK_NAME, timeout_seconds=1) if is_mysql else nullcontext()

    with _HOLDING_ALERT_DISPATCH_LOCK:
        with lock_cm:
            with main_engine.connect() as conn:
                holdings = [
                    dict(r)
                    for r in conn.execute(
                        text(
                            "SELECT stock_code, short_name, shares, position_date "
                            "FROM st_user_portfolio WHERE shares > 0 ORDER BY id"
                        )
                    ).mappings().all()
                ]
                if not holdings:
                    return {"status": "empty", "trade_date": trade_date, "delivered": 0}
                st_rows = conn.execute(
                    text(
                        f"SELECT * FROM {STATE_TABLE} WHERE trade_date = :td "
                        "AND event_type IN ('HOLDING_T0_PULLBACK', 'HOLDING_T0_EOD_BUYBACK')"
                    ),
                    {"td": trade_day},
                ).mappings().all()
            st_by_key = {str(r["event_key"]): dict(r) for r in st_rows}

            codes = [str(h["stock_code"]).strip().zfill(6) for h in holdings]
            sold_trades: dict[str, tuple[int, float]] = {}
            try:
                binds = ", ".join(f":es{i}" for i in range(len(codes)))
                params = {f"es{i}": c for i, c in enumerate(codes)}
                params["td"] = trade_date
                with main_engine.connect() as conn:
                    t_rows = conn.execute(
                        text(
                            f"SELECT stock_code, price, shares FROM st_portfolio_trans_log "
                            f"WHERE stock_code IN ({binds}) AND trans_date = :td "
                            "AND LOWER(COALESCE(trans_type, '')) = 'sell'"
                        ),
                        params,
                    ).mappings().all()
                agg: dict[str, list[float]] = {}
                for tr in t_rows:
                    tc = str(tr.get("stock_code") or "").strip().zfill(6)
                    q = int(tr.get("shares") or 0)
                    p = float(tr.get("price") or 0.0)
                    if tc and q > 0:
                        slot = agg.setdefault(tc, [0.0, 0.0])
                        slot[0] += q
                        slot[1] += max(p, 0.0) * q
                for tc, (qt, am) in agg.items():
                    if qt > 0:
                        sold_trades[tc] = (int(qt), round(am / qt, 4) if am > 0 else 0.0)
            except Exception:
                sold_trades = {}

            # Resolve latest prices from live_quotes overlay or DB fallback.
            px_map: dict[str, float] = {}
            for c in codes:
                q_row = (live_quotes or {}).get(c) or {}
                p = _pos(q_row.get("price"))
                if p is not None:
                    px_map[c] = p
            missing = [c for c in codes if c not in px_map]
            if missing:
                m_binds = ", ".join(f":mp{i}" for i in range(len(missing)))
                m_params = {f"mp{i}": c for i, c in enumerate(missing)}
                m_params["td"] = trade_date
                for eng, sql in (
                    (
                        main_engine,
                        f"SELECT stock_code, price FROM st_public_quote_current_v2 "
                        f"WHERE trade_date = :td AND quality_status = 'PASS' AND stock_code IN ({m_binds}) ORDER BY quote_at DESC",
                    ),
                    (
                        current_engine,
                        f"SELECT stock_code, price FROM sm_stock_current WHERE price > 0 AND stock_code IN ({m_binds})",
                    ),
                ):
                    if eng is None or not any(c not in px_map for c in missing):
                        continue
                    try:
                        with eng.connect() as conn:
                            for row in conn.execute(text(sql), m_params).mappings().all():
                                rc = str(row.get("stock_code") or "").strip().zfill(6)
                                rp = _pos(row.get("price"))
                                if rc and rc not in px_map and rp is not None:
                                    px_map[rc] = rp
                    except Exception:
                        continue

            decisions: list[dict[str, Any]] = []
            for h in holdings:
                code = str(h["stock_code"]).strip().zfill(6)
                eod_key = f"HOLDING_T0_EOD_BUYBACK:{code}"
                if str((st_by_key.get(eod_key) or {}).get("last_sent_state") or "") == "SENT":
                    continue
                sell_st = st_by_key.get(f"HOLDING_T0:{code}") or {}
                sold_qty, sold_avg_px = sold_trades.get(code, (0, 0.0))
                has_sell_signal = bool(str(sell_st.get("last_sent_state") or "").strip())
                if not has_sell_signal and sold_qty <= 0:
                    continue
                cur_px = px_map.get(code)
                if cur_px is None:
                    continue
                sell_ev = _json_object(sell_st.get("evidence_json"))
                ref_sell_px = (
                    _pos(sold_avg_px)
                    or _pos(sell_ev.get("initial_sell_price"))
                    or _pos(sell_ev.get("first_trigger_price"))
                    or _pos(sell_ev.get("first_watch_price"))
                    or _pos((sell_ev.get("metrics") or {}).get("price"))
                )
                if ref_sell_px is None:
                    continue
                qty = sold_qty if sold_qty > 0 else int(
                    sell_ev.get("initial_sell_shares")
                    or sell_ev.get("suggested_shares")
                    or _round_lot_shares(int(h.get("shares") or 0), 0.5)
                )
                if qty <= 0:
                    continue
                spread_pct = round((cur_px / ref_sell_px - 1.0) * 100.0, 2)
                est_profit = round((ref_sell_px - cur_px) * qty, 2)
                decisions.append(
                    {
                        "stock_code": code,
                        "short_name": str(h.get("short_name") or code).strip() or code,
                        "ref_sell_price": ref_sell_px,
                        "cur_price": cur_px,
                        "shares": qty,
                        "spread_pct": spread_pct,
                        "est_profit": est_profit,
                    }
                )

            if not decisions:
                return {"status": "empty", "trade_date": trade_date, "delivered": 0}

            body = format_holding_t0_eod_buyback_wecom_markdown(
                decisions,
                trade_date=trade_date,
                as_of=observed_at.strftime("%H:%M"),
            )
            delivered = 0
            delivered_ok = False
            try:
                if mode == "live":
                    resolve_wh = webhook_getter or get_wecom_webhook
                    send_fn = delivery_fn or deliver_markdown
                    webhook = resolve_wh("holding_t0", required=True)
                    send_fn(
                        webhook,
                        body,
                        engine=main_engine,
                        delivery_kind="eod_holding_t0_buyback",
                        title="尾盘做T接回决策",
                        webhook_kind="holding_t0",
                    )
                    delivered = len(decisions)
                    delivered_ok = True
            finally:
                with main_engine.begin() as conn:
                    for d in decisions:
                        eod_key = f"HOLDING_T0_EOD_BUYBACK:{d['stock_code']}"
                        prev = st_by_key.get(eod_key) or {}
                        _upsert_state(
                            conn,
                            trade_day,
                            {
                                "event_key": eod_key,
                                "cycle": 1,
                                "event_type": "HOLDING_T0_EOD_BUYBACK",
                                "subject_code": d["stock_code"],
                                "subject_name": d["short_name"],
                                "direction": "BUY_T0",
                                "state": "SENT" if delivered_ok else "READY",
                                "severity": 2,
                                "hit_count": int(prev.get("hit_count") or 0) + 1,
                                "miss_count": 0,
                                "first_seen_at": prev.get("first_seen_at") or observed_at,
                                "last_seen_at": observed_at,
                                "last_sent_state": "SENT" if delivered_ok else prev.get("last_sent_state"),
                                "last_sent_at": observed_at if delivered_ok else prev.get("last_sent_at"),
                                "cooldown_until": None,
                                "evidence": d,
                                "updated_at": observed_at,
                            },
                        )
            return {
                "status": "ok",
                "trade_date": trade_date,
                "count": len(decisions),
                "delivered": delivered,
                "markdown": body if mode != "live" else "",
            }


def scan_holding_t0_pullback_alerts(
    main_engine: Engine,
    current_engine: Engine,
    *,
    mode: str = "shadow",
    now: datetime | None = None,
    delivery_fn: Callable[..., Any] | None = None,
    webhook_getter: Callable[..., str] | None = None,
    cooldown_minutes: int = HOLDING_T0_COOLDOWN_MINUTES,
) -> dict[str, Any]:
    """Scan held positions for gap-up/fade or surge-pullback T+0 warnings."""
    from server.common.holding_t0_alert import (
        evaluate_intraday_t0_pullback,
        load_holding_intraday_bars,
        load_holding_live_news,
    )

    observed_at = _as_naive_cn(now or china_now())
    trade_day = observed_at.date()
    trade_date = trade_day.isoformat()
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
        return {"checked": 0, "triggered": 0, "delivered": 0, "alerts": []}

    codes = [str(h["stock_code"]).strip().zfill(6) for h in holdings]
    bars = load_holding_intraday_bars(main_engine, current_engine, codes=codes, trade_date=trade_date)
    holding_news = load_holding_live_news(main_engine, holdings, trade_date=trade_date)
    sell_trades: dict[str, tuple[int, float]] = {}
    try:
        b_codes = ", ".join(f":st{i}" for i in range(len(codes)))
        st_params = {f"st{i}": c for i, c in enumerate(codes)}
        st_params["td"] = trade_date
        with main_engine.connect() as conn:
            t_rows = conn.execute(
                text(
                    f"SELECT stock_code, price, shares FROM st_portfolio_trans_log "
                    f"WHERE stock_code IN ({b_codes}) AND trans_date = :td "
                    "AND LOWER(COALESCE(trans_type, '')) = 'sell'"
                ),
                st_params,
            ).mappings().all()
        agg: dict[str, list[float]] = {}
        for tr in t_rows:
            tc = str(tr.get("stock_code") or "").strip().zfill(6)
            qty = int(tr.get("shares") or 0)
            px = float(tr.get("price") or 0)
            if tc and qty > 0:
                slot = agg.setdefault(tc, [0.0, 0.0])
                slot[0] += qty
                slot[1] += max(px, 0.0) * qty
        for tc, (q_tot, amt_tot) in agg.items():
            if q_tot > 0:
                sell_trades[tc] = (int(q_tot), round(amt_tot / q_tot, 4) if amt_tot > 0 else 0.0)
    except Exception:
        sell_trades = {}
    quotes: dict[str, dict[str, Any]] = {}
    binds = ", ".join(f":q{i}" for i in range(len(codes)))
    q_params = {f"q{i}": c for i, c in enumerate(codes)}
    q_params["td"] = trade_date
    for sql in (
        f"SELECT stock_code, price, pre_close, volume, amount, quote_at AS snap_at FROM st_public_quote_current_v2 "
        f"WHERE trade_date = :td AND quality_status = 'PASS' AND source_count >= 2 AND stock_code IN ({binds}) ORDER BY quote_at DESC",
        f"SELECT stock_code, price, pre_close, volume, amount, quote_at AS snap_at FROM st_portfolio_public_quote_v1 "
        f"WHERE trade_date = :td AND quality_status = 'PASS' AND source_count >= 2 AND stock_code IN ({binds}) ORDER BY quote_at DESC",
    ):
        missing_q = [c for c in codes if c not in quotes]
        if not missing_q:
            break
        try:
            with main_engine.connect() as conn:
                for row in conn.execute(text(sql), q_params).mappings().all():
                    c = str(row.get("stock_code") or "").strip().zfill(6)
                    if c not in quotes and row.get("price") is not None:
                        quotes[c] = dict(row)
        except Exception:
            continue

    evaluated: list[dict[str, Any]] = []
    for h in holdings:
        code = str(h["stock_code"]).strip().zfill(6)
        bar = bars.get(code) or {}
        q = quotes.get(code) or {}
        pos_date = str(h.get("position_date") or "")[:10]
        t1_blocked = bool(pos_date and pos_date >= trade_date)
        shares = int(h.get("shares") or 0)
        cur_px = q.get("price") or bar.get("close")
        high_cands = [float(v) for v in (bar.get("high"), cur_px) if v is not None and float(v) > 0]
        sold_qty, sold_avg_px = sell_trades.get(code, (0, 0.0))
        res = evaluate_intraday_t0_pullback(
            stock_code=code,
            short_name=str(h.get("short_name") or bar.get("short_name") or code),
            price=cur_px,
            open_price=bar.get("open"),
            high_price=max(high_cands) if high_cands else None,
            low_price=bar.get("low"),
            pre_close=q.get("pre_close") or bar.get("pre_close"),
            vwap=bar.get("vwap"),
            amount=q.get("amount") or bar.get("amount"),
            volume=q.get("volume") or bar.get("volume"),
            shares=shares,
            sellable_shares=0 if t1_blocked else shares,
            t1_blocked=t1_blocked,
            cost_price=h.get("cost_price"),
            trade_date=trade_date,
            as_of=str(q.get("snap_at") or bar.get("latest_time") or observed_at.strftime("%H:%M")),
            peak_time=bar.get("peak_time") or "",
            minute_bars=bar.get("bars") or (),
            today_sell_shares=sold_qty,
            today_avg_sell_price=sold_avg_px if sold_avg_px > 0 else None,
            news_hits=holding_news.get(code),
        )
        actionable_news = [
            nh for nh in (res.get("news_hits") or [])
            if str(nh.get("direction") or "") in {"RISK", "CATALYST"}
        ]
        if res.get("triggered") or res.get("buyback_triggered") or actionable_news:
            evaluated.append(res)

    if not evaluated:
        return {"checked": len(holdings), "triggered": 0, "delivered": 0, "alerts": []}

    delivered = dispatch_holding_alert_notifications(
        main_engine,
        evaluated,
        mode=mode,
        now=observed_at,
        delivery_fn=delivery_fn,
        webhook_getter=webhook_getter,
        cooldown_minutes=cooldown_minutes,
    )

    return {
        "checked": len(holdings),
        "triggered": len(evaluated),
        "delivered": delivered,
        "alerts": evaluated,
    }


def evaluate_holding_risk_discipline_rules(
    *,
    stock_code: str,
    stock_name: str,
    price: float,
    cost_price: float | None,
    change_pct: float | None,
    high: float | None = None,
    ma5: float | None = None,
    ma10: float | None = None,
    vol_ratio: float | None = None,
    prev_change_pct: float | None = None,
    qty: int | None = None,
    source: str = "USER_MAIN_PORTFOLIO",
) -> list[dict[str, Any]]:
    """Pure intraday risk-discipline checks for real holdings (stop-loss, stall, profit protect)."""
    if price is None or price <= 0:
        return []
    pnl_pct = round((price / cost_price - 1.0) * 100.0, 2) if (cost_price and cost_price > 0) else None
    chg = float(change_pct) if change_pct is not None else 0.0
    pullback_pct = round((price / high - 1.0) * 100.0, 2) if (high and high > 0) else 0.0
    hits: list[dict[str, Any]] = []

    def _hit(rule: str, severity: int, label: str, detail: str) -> None:
        hits.append({
            "stock_code": stock_code,
            "stock_name": stock_name,
            "source": source,
            "rule": rule,
            "event_key": f"HOLDING_RISK:{stock_code}:{rule}",
            "severity": severity,
            "label": label,
            "detail": detail,
            "price": round(price, 4 if price < 5 else 2),
            "cost_price": round(cost_price, 4) if cost_price else None,
            "pnl_pct": pnl_pct,
            "change_pct": round(chg, 2),
            "qty": qty,
        })

    from server.engine.verified_strategy import S4_HARD_STOP_PCT, S4_PARTIAL_TP_PCT

    if pnl_pct is not None and pnl_pct <= S4_HARD_STOP_PCT:
        _hit(
            "HARD_STOP",
            3,
            f"🔴 硬止损红线 ({pnl_pct:+.2f}%)",
            f"浮亏 {pnl_pct:+.2f}% 已破 {S4_HARD_STOP_PCT:.0f}% 硬红线（现价 {price:.2f} / 成本 {cost_price:.2f}），严禁补仓死扛，反抽减仓/果断止损。",
        )
    elif pnl_pct is not None and pnl_pct < 0 and ma10 and price < ma10 * 0.985:
        _hit(
            "BREAK_MA10_LOSS",
            2,
            "🟠 破10日线止损警示",
            f"现价 {price:.2f} 低于 MA10({ma10:.2f}) 且浮亏 {pnl_pct:+.2f}%，反抽减仓控回撤。",
        )

    had_big_gain = (pnl_pct is not None and pnl_pct >= 4.0) or (prev_change_pct is not None and prev_change_pct >= 9.5)
    if had_big_gain and vol_ratio is not None and vol_ratio >= 2.2 and -2.0 <= chg <= 3.0:
        _hit(
            "HIGH_VOL_STALL",
            2,
            f"🟡 高位放量滞涨 (量比{vol_ratio:.1f}x)",
            f"前期大涨/浮盈 {pnl_pct:+.2f}% 但盘中放量 {vol_ratio:.1f}x 滞涨（今日 {chg:+.2f}%），可分批兑现锁定利润。"
            if pnl_pct is not None
            else f"昨涨停/高位放量 {vol_ratio:.1f}x 滞涨（今日 {chg:+.2f}%），注意分批兑现。",
        )
    elif pnl_pct is not None and pnl_pct >= 5.0 and pullback_pct <= -3.5 and chg < 9.5:
        _hit(
            "PROFIT_PROTECT",
            2,
            f"🟡 利润回撤保护 ({pullback_pct:+.1f}%)",
            f"浮盈 {pnl_pct:+.2f}% 但自日内高点回落 {pullback_pct:+.1f}%（现价 {price:.2f}"
            + (f" / MA5 {ma5:.2f}" if ma5 else "")
            + "），逢反抽锁利不坐过山车。",
        )

    if pnl_pct is not None and pnl_pct >= S4_PARTIAL_TP_PCT and chg < 9.5:
        be_px = round(cost_price * 1.003, 2) if cost_price else price
        _hit(
            "PARTIAL_TP_75",
            2,
            f"🟢 达+{S4_PARTIAL_TP_PCT:.1f}%先卖一半提保本 ({pnl_pct:+.2f}%)",
            f"浮盈 {pnl_pct:+.2f}% 已触达 S4 首档兑现位（现价 {price:.2f} / 成本 {cost_price:.2f}），"
            f"按纪律先卖出 50% 锁定安全垫，余仓止损上移至保本({be_px:.2f})，沿 MA5/MA10 拿主升。",
        )
    return hits


def scan_holding_risk_discipline_alerts(
    main_engine: Engine,
    current_engine: Engine | None = None,
    *,
    mode: str = "shadow",
    now: datetime | None = None,
    delivery_fn: Callable[..., Any] | None = None,
    webhook_getter: Callable[..., str] | None = None,
) -> dict[str, Any]:
    """Watch real holdings intraday for hard-stop, MA10 break, high-vol stall, and profit protection.

    Deduplicates once per (trade_date, stock_code, rule) in ``st_intraday_alert_state`` so
    it never spams the same alert repeatedly during the trading session.
    """
    from server.common.battle_chain_delivery import load_merged_real_positions

    observed_at = _as_naive_cn(now or china_now())
    trade_date = observed_at.date().isoformat()
    with main_engine.connect() as conn:
        holdings = load_merged_real_positions(conn)
    if not holdings:
        return {"checked": 0, "triggered": 0, "delivered": 0, "alerts": []}

    codes = sorted({str(h["stock_code"]).strip().zfill(6) for h in holdings if h.get("stock_code")})
    ph = ", ".join(f":c{i}" for i in range(len(codes)))
    c_params = {f"c{i}": c for i, c in enumerate(codes)}

    # 1. Load live intraday quotes: sm_stock_current (real DDL columns) + enrich open/high from sm_stock_snapshot
    live_map: dict[str, dict[str, Any]] = {}
    q_eng = current_engine or main_engine
    try:
        with q_eng.connect() as conn:
            rows = conn.execute(
                text(
                    f"SELECT stock_code, price, `change`, change_pct, volume, amount, snapshot_at "
                    f"FROM sm_stock_current WHERE stock_code IN ({ph})"
                ),
                c_params,
            ).mappings().all()
            for r in rows:
                sc = str(r["stock_code"]).strip().zfill(6)
                px = _finite(r.get("price"), 0.0)
                snap_dt = str(r.get("snapshot_at") or "")[:10]
                if px > 0 and (not snap_dt or snap_dt == trade_date):
                    chg = r.get("change")
                    pre_c = (px - _finite(chg, 0.0)) if chg is not None else 0.0
                    live_map[sc] = {
                        "stock_code": sc,
                        "price": px,
                        "open": None,
                        "high": None,
                        "pre_close": pre_c if pre_c > 0 else None,
                        "change_pct": r.get("change_pct"),
                        "volume": r.get("volume"),
                        "snapshot_at": r.get("snapshot_at"),
                    }
    except Exception as exc:
        LOGGER.debug("holding risk live quote read from sm_stock_current skipped: %s", type(exc).__name__)

    try:
        with main_engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"SELECT stock_code, price, open, high, pre_close, change_pct, volume, trade_date "
                    f"FROM sm_stock_snapshot WHERE stock_code IN ({ph})"
                ),
                c_params,
            ).mappings().all()
            for r in rows:
                sc = str(r["stock_code"]).strip().zfill(6)
                if str(r.get("trade_date") or "")[:10] != trade_date:
                    continue
                if sc in live_map:
                    if r.get("open") is not None:
                        live_map[sc]["open"] = r.get("open")
                    if r.get("high") is not None:
                        live_map[sc]["high"] = r.get("high")
                    if live_map[sc].get("pre_close") is None and r.get("pre_close") is not None:
                        live_map[sc]["pre_close"] = r.get("pre_close")
                elif _finite(r.get("price"), 0.0) > 0:
                    live_map[sc] = dict(r)
    except Exception as exc:
        LOGGER.debug("holding risk snapshot enrich skipped: %s", type(exc).__name__)

    # 2. Load prior <=20 daily closes & 5d avg volume strictly < trade_date (stocks + ETFs)
    start_45d = (observed_at.date() - timedelta(days=45)).isoformat()
    hist_bars: dict[str, list[dict[str, Any]]] = defaultdict(list)
    with main_engine.connect() as conn:
        for tbl, col in (("sm_stock_kline", "stock_code"), ("sm_etf_kline", "etf_code")):
            need = [c for c in codes if c not in hist_bars]
            if not need:
                break
            n_ph = ", ".join(f":h{i}" for i in range(len(need)))
            n_params = {"s": start_45d, "d": trade_date, **{f"h{i}": c for i, c in enumerate(need)}}
            try:
                rows = conn.execute(
                    text(
                        f"SELECT {col} AS stock_code, trade_date, close, volume, change_pct "
                        f"FROM {tbl} WHERE k_type = 1 AND adjust_type = 0 "
                        f"AND {col} IN ({n_ph}) AND trade_date >= :s AND trade_date < :d "
                        f"ORDER BY {col}, trade_date DESC"
                    ),
                    n_params,
                ).mappings().all()
                for r in rows:
                    sc = str(r["stock_code"]).strip().zfill(6)
                    if len(hist_bars[sc]) < 20:
                        hist_bars[sc].append(dict(r))
            except Exception:
                continue

    # 3. Evaluate rules per real holding (dedup by stock_code + rule)
    alerts: list[dict[str, Any]] = []
    seen_event_keys: set[str] = set()
    for h in holdings:
        sc = str(h.get("stock_code") or "").strip().zfill(6)
        q = live_map.get(sc) or {}
        px = _finite(q.get("price"), 0.0) or _finite(h.get("last_price"), 0.0)
        if px <= 0:
            continue
        bars = hist_bars.get(sc) or []
        closes = [_finite(b.get("close"), 0.0) for b in bars if _finite(b.get("close"), 0.0) > 0]
        vols = [_finite(b.get("volume"), 0.0) for b in bars[:5] if _finite(b.get("volume"), 0.0) > 0]
        prev_chg = _finite(bars[0].get("change_pct"), 0.0) if bars else None
        ma5 = round((sum(closes[:4]) + px) / 5.0, 4) if len(closes) >= 4 else None
        ma10 = round((sum(closes[:9]) + px) / 10.0, 4) if len(closes) >= 9 else None
        cur_vol = _finite(q.get("volume"), 0.0)
        avg_v5 = (sum(vols) / len(vols)) if vols else 0.0
        vol_ratio = round(cur_vol / avg_v5, 2) if (cur_vol > 0 and avg_v5 > 0) else None
        pre_close = _finite(q.get("pre_close"), 0.0) or (closes[0] if closes else 0.0)
        chg_pct = q.get("change_pct")
        if chg_pct is None and pre_close > 0:
            chg_pct = (px / pre_close - 1.0) * 100.0
        cost = _finite(h.get("cost_price"), 0.0) or None
        hi = _finite(q.get("high"), 0.0) or None
        for hit in evaluate_holding_risk_discipline_rules(
            stock_code=sc,
            stock_name=str(h.get("short_name") or sc),
            price=px,
            cost_price=cost,
            change_pct=None if chg_pct is None else float(chg_pct),
            high=hi,
            ma5=ma5,
            ma10=ma10,
            vol_ratio=vol_ratio,
            prev_change_pct=prev_chg,
            qty=int(h["qty"]) if h.get("qty") else None,
            source=str(h.get("source") or "USER_MAIN_PORTFOLIO"),
        ):
            if hit["event_key"] not in seen_event_keys:
                seen_event_keys.add(hit["event_key"])
                alerts.append(hit)

    if not alerts:
        return {"checked": len(holdings), "triggered": 0, "delivered": 0, "alerts": []}

    # 4. Daily once-per-(trade_date, event_key) dedup via st_intraday_alert_state
    already_sent: set[str] = set()
    try:
        k_ph = ", ".join(f":k{i}" for i in range(len(alerts)))
        k_params = {"td": trade_date, **{f"k{i}": a["event_key"] for i, a in enumerate(alerts)}}
        with main_engine.connect() as conn:
            sent_rows = conn.execute(
                text(
                    f"SELECT event_key FROM {STATE_TABLE} "
                    f"WHERE trade_date = :td AND event_key IN ({k_ph}) AND last_sent_state = 'SENT'"
                ),
                k_params,
            ).scalars().all()
            already_sent = {str(x) for x in sent_rows}
    except Exception as exc:
        LOGGER.debug("holding risk state lookup skipped: %s", type(exc).__name__)

    fresh = [a for a in alerts if a["event_key"] not in already_sent]
    delivered = 0
    if fresh and str(mode).lower() == "live":
        resolve_wh = webhook_getter or get_wecom_webhook
        webhook = (
            resolve_wh("holding_t0", required=False)
            or resolve_wh("intraday", required=False)
            or resolve_wh("briefing", required=False)
        )
        if webhook:
            lines = [
                f"### 🛡️ ProBigA 盘中实盘持仓风控预警 ({trade_date} {observed_at.strftime('%H:%M')})",
                "> 仅提示风控纪律，不会自动下真实委托。",
            ]
            for a in sorted(fresh, key=lambda x: (-int(x["severity"]), x["stock_code"])):
                qty_txt = f" · {a['qty']}股" if a.get("qty") else ""
                lines.append(
                    f"- **{a['stock_code']} {a['stock_name']}**{qty_txt}｜**{a['label']}**：{a['detail']}"
                )
            send_fn = delivery_fn or deliver_markdown
            res = send_fn(
                webhook,
                "\n".join(lines),
                engine=main_engine,
                delivery_kind="intraday_holding_risk_alert",
                webhook_kind="holding_t0",
                title=f"盘中实盘持仓风控预警 ({trade_date})",
                timeout=10.0,
            )
            if getattr(res, "success", bool(res)):
                delivered = len(fresh)
                try:
                    with main_engine.begin() as conn:
                        for a in fresh:
                            ev_hash = hashlib.sha256(_json(a).encode("utf-8")).hexdigest()
                            conn.execute(
                                text(
                                    f"DELETE FROM {STATE_TABLE} WHERE trade_date = :td AND event_key = :ek"
                                ),
                                {"td": trade_date, "ek": a["event_key"]},
                            )
                            conn.execute(
                                text(
                                    f"""
                                    INSERT INTO {STATE_TABLE} (
                                        trade_date, event_key, cycle, event_type, subject_code, subject_name,
                                        direction, state, severity, hit_count, miss_count,
                                        first_seen_at, last_seen_at, last_sent_state, last_sent_at,
                                        cooldown_until, evidence_hash, evidence_json, updated_at
                                    ) VALUES (
                                        :td, :ek, 1, 'HOLDING_RISK', :sc, :sn,
                                        'DOWN', 'SENT', :sev, 1, 0,
                                        :now, :now, 'SENT', :now,
                                        NULL, :eh, :ej, :now
                                    )
                                    """
                                ),
                                {
                                    "td": trade_date,
                                    "ek": a["event_key"],
                                    "sc": a["stock_code"],
                                    "sn": a["stock_name"][:190],
                                    "sev": int(a["severity"]),
                                    "now": observed_at,
                                    "eh": ev_hash,
                                    "ej": _json(a),
                                },
                            )
                except Exception as exc:
                    LOGGER.warning("holding risk state persist failed: %s", type(exc).__name__)

    return {
        "checked": len(holdings),
        "triggered": len(alerts),
        "fresh": len(fresh),
        "delivered": delivered,
        "alerts": alerts,
    }


def scan_intraday_reversal_radar_alert(
    main_engine: Engine,
    current_engine: Engine | None = None,
    *,
    mode: str = "shadow",
    now: datetime | None = None,
    delivery_fn: Callable[..., Any] | None = None,
    webhook_getter: Callable[..., str] | None = None,
) -> dict[str, Any]:
    """Push a once-per-day WeCom alert when live tape ignites yesterday's radar sector or reverses a CASH plan."""
    from server.engine.intraday_pulse import build_live_intraday_pulse
    from server.engine.strategy_four_lanes import load_action_pool

    observed_at = _as_naive_cn(now or china_now())
    trade_date = observed_at.date().isoformat()
    pool = load_action_pool(main_engine) or {}
    close_td = str(pool.get("close_trade_date") or pool.get("trade_date") or "")[:10]
    pulse = build_live_intraday_pulse(
        main_engine,
        close_trade_date=close_td,
        mainline_radar=pool.get("mainline_radar") or {},
        decision=pool.get("decision") or {},
        current_engine=current_engine,
        include_watch_candidates=True,
        today=trade_date,
    )
    if not pulse.get("active"):
        return {"active": False, "triggered": 0, "fresh": 0, "delivered": 0, "events": []}

    # Autonomously advance Challenger B (intraday reversal) during live trading hours (09:35-14:45)
    try:
        from server.engine.arena_evolution import sync_arena_challengers

        sync_arena_challengers(
            main_engine,
            mode="intraday",
            trade_date=close_td,
            execution_date=trade_date,
            intraday_pulse=pulse,
            now_cn=observed_at,
        )
    except Exception as exc:
        LOGGER.debug("intraday arena challenger sync skipped: %s", type(exc).__name__)

    session_min = int(pulse.get("session_minute") or 0)
    rl = pulse.get("radar_live") or {}
    ignited_secs = [s for s in (rl.get("sectors") or []) if s.get("ignited")]
    events: list[dict[str, Any]] = []
    if session_min >= 5:
        for s in ignited_secs:
            ind = str(s["industry"])
            events.append({
                "event_key": f"INTRADAY_RADAR_IGNITION:{ind}",
                "kind": "RADAR_IGNITION",
                "subject_code": ind[:32],
                "subject_name": ind,
                "label": f"📡 昨日雷达主线【{ind}】盘中点火",
                "detail": (
                    f"{ind} 实时 {s['live_return_pct']:+.2f}%（板块红盘 {s['live_breadth_pct']:.0f}% · "
                    f"行业排名第 {s['live_rank']}）"
                ),
            })
    if session_min >= 15 and pulse.get("regime_code") == "INTRADAY_REVERSAL" and pulse.get("diverged_from_plan"):
        events.append({
            "event_key": "INTRADAY_REGIME_REVERSAL",
            "kind": "INTRADAY_REVERSAL",
            "subject_code": "MARKET",
            "subject_name": "全市场盘中反转",
            "label": "🔥 盘中放量反转（已偏离昨日空仓结论）",
            "detail": str(pulse.get("headline") or ""),
        })

    if not events:
        return {"active": True, "triggered": 0, "fresh": 0, "delivered": 0, "events": [], "regime_code": pulse.get("regime_code")}

    already_sent: set[str] = set()
    try:
        k_ph = ", ".join(f":k{i}" for i in range(len(events)))
        k_params = {"td": trade_date, **{f"k{i}": e["event_key"] for i, e in enumerate(events)}}
        with main_engine.connect() as conn:
            sent_rows = conn.execute(
                text(
                    f"SELECT event_key FROM {STATE_TABLE} "
                    f"WHERE trade_date = :td AND event_key IN ({k_ph}) AND last_sent_state = 'SENT'"
                ),
                k_params,
            ).scalars().all()
            already_sent = {str(x) for x in sent_rows}
    except Exception as exc:
        LOGGER.debug("intraday pulse state lookup skipped: %s", type(exc).__name__)

    fresh = [e for e in events if e["event_key"] not in already_sent]
    delivered = 0
    if fresh and str(mode).lower() == "live":
        resolve_wh = webhook_getter or get_wecom_webhook
        webhook = resolve_wh("intraday", required=False) or resolve_wh("briefing", required=False)
        if webhook:
            m = pulse.get("metrics") or {}
            benches = " · ".join(
                f"{b['name']} {b['change_pct']:+.2f}%" for b in (pulse.get("benchmarks") or [])[:4]
            )
            top_s = " · ".join(
                f"{s['name']}({s['return_pct']:+.2f}%/{s['breadth_pct']:.0f}%红)"
                for s in (pulse.get("top_sectors") or [])[:3]
            )
            est_yi = m.get("est_full_day_amount_yi")
            vs_pct = m.get("amount_vs_prev_pct")
            vol_line = (
                f"实时成交 **{m.get('live_amount_yi', 0):.0f}亿**（预估全天 **{est_yi/10000:.2f}万亿** / 较昨 **{vs_pct:+.0f}%**）"
                if (est_yi and vs_pct is not None)
                else f"实时成交 **{m.get('live_amount_yi', 0):.0f}亿**"
            )
            lines = [
                f"### ⚡ ProBigA 盘中实盘异动与雷达点火 ({trade_date} {observed_at.strftime('%H:%M')})",
                f"> **{pulse.get('regime_label')}**｜红盘 **{m.get('up_pct', 0):.1f}%**（中位数 {m.get('median_pct', 0):+.2f}% · 较早盘低点 +{m.get('rebound_from_low_pct', 0):.1f}%）｜{vol_line}",
            ]
            if benches:
                lines.append(f"- **实时指数**：{benches}")
            if top_s:
                lines.append(f"- **领涨行业**：{top_s}")
            for ev in fresh:
                lines.append(f"- **{ev['label']}**：{ev['detail']}")
            watches = [w for w in (pulse.get("watch_candidates") or []) if w.get("watch_status") == "WATCH_READY"][:4]
            if watches:
                w_txt = "、".join(
                    f"{w['stock_name']}({w['stock_code']} {w['live_change_pct']:+.1f}%/5日净流+{w['cf5_yi']:.2f}亿)"
                    for w in watches
                )
                lines.append(f"- **主线观察参考（5日主力净流入主板·未涨停）**：{w_txt}")
            lines.append(f"> ⚠️ {pulse.get('action_hint') or '仅作盘中观察提示，不改变固定模拟盘规则，严禁追高已涨停前排。'}")

            send_fn = delivery_fn or deliver_markdown
            res = send_fn(
                webhook,
                "\n".join(lines),
                engine=main_engine,
                delivery_kind="intraday_reversal_radar_alert",
                webhook_kind="intraday",
                title=f"盘中异动与雷达点火 ({trade_date})",
                timeout=10.0,
            )
            if getattr(res, "success", bool(res)):
                delivered = len(fresh)
                try:
                    with main_engine.begin() as conn:
                        for ev in fresh:
                            ev_hash = hashlib.sha256(_json(ev).encode("utf-8")).hexdigest()
                            conn.execute(
                                text(f"DELETE FROM {STATE_TABLE} WHERE trade_date = :td AND event_key = :ek"),
                                {"td": trade_date, "ek": ev["event_key"]},
                            )
                            conn.execute(
                                text(
                                    f"""
                                    INSERT INTO {STATE_TABLE} (
                                        trade_date, event_key, cycle, event_type, subject_code, subject_name,
                                        direction, state, severity, hit_count, miss_count,
                                        first_seen_at, last_seen_at, last_sent_state, last_sent_at,
                                        cooldown_until, evidence_hash, evidence_json, updated_at
                                    ) VALUES (
                                        :td, :ek, 1, 'INTRADAY_PULSE', :sc, :sn,
                                        'UP', 'SENT', 2, 1, 0,
                                        :now, :now, 'SENT', :now,
                                        NULL, :eh, :ej, :now
                                    )
                                    """
                                ),
                                {
                                    "td": trade_date,
                                    "ek": ev["event_key"],
                                    "sc": ev["subject_code"],
                                    "sn": ev["subject_name"][:190],
                                    "now": observed_at,
                                    "eh": ev_hash,
                                    "ej": _json(ev),
                                },
                            )
                except Exception as exc:
                    LOGGER.warning("intraday pulse state persist failed: %s", type(exc).__name__)

    return {
        "active": True,
        "regime_code": pulse.get("regime_code"),
        "triggered": len(events),
        "fresh": len(fresh),
        "delivered": delivered,
        "events": events,
    }


def _load_validated_snapshot_with_retry(
    current_engine: Engine,
    *,
    now: datetime,
    loader: Callable[..., ValidatedSnapshot] = load_validated_snapshot,
) -> ValidatedSnapshot:
    """Absorb the short snapshot/receipt publication race without stale reuse."""

    for attempt in range(3):
        try:
            return loader(current_engine, now=now)
        except QualityGateError as exc:
            if exc.code not in {
                "snapshot_batch_mismatch",
                "snapshot_row_shortfall",
                "receipt_stale",
            } or attempt == 2:
                raise
            time.sleep(2)
    raise AssertionError("bounded snapshot retry exhausted")


__all__ = [
    "BENCHMARKS",
    "DeliveryDispatchError",
    "IntradayAlertError",
    "QualityGateError",
    "ValidatedSnapshot",
    "advance_states",
    "aggregate_sectors",
    "compute_market_metrics",
    "compute_style",
    "drain_outbox",
    "fetch_benchmark_quotes",
    "load_validated_snapshot",
    "make_observation_id",
    "prepare_benchmark_snapshot",
    "run_intraday_scan",
    "session_minute",
    "validate_qmt_snapshot",
]
