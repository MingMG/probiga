# -*- coding: utf-8 -*-
"""Post-run validation for scheduler tasks that are expected to write data."""
from __future__ import annotations

import json
import hashlib
import math
import os
import re
import shlex
import zlib
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta
from pathlib import Path
from time import monotonic, sleep
from typing import Any, Mapping

from sqlalchemy import bindparam, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError

from biz.market_context.external_market import (
    PREMARKET_EXTERNAL_CAPTURE_TIME,
    PREMARKET_EXTERNAL_SNAPSHOT_SCHEMA,
    PREMARKET_EXTERNAL_TASK_TYPE,
    load_verified_premarket_external_market_context,
    validate_premarket_external_market_receipt,
)
from server.common.batch_db import quote_identifier, routed_read_engine
from server.common.analysis_pool_receipt import (
    ANALYSIS_POOL_RECEIPT_SCHEMA,
    ANALYSIS_POOL_PUBLISHER_TASK_TYPES,
    canonical_sha256,
    publication_receipt_is_valid,
    read_persisted_pool_manifest,
    research_only_publication_is_safe,
)
from server.common.authoritative_market_clock import (
    DAILY_CLOSE_READY_TIME,
    PRODUCTION_TIMEZONE,
    authoritative_closed_trade_date,
)
from server.common.daily_stock_universe import (
    load_daily_stock_universe,
    validate_daily_stock_coverage,
)
from server.common.finance_coverage import (
    coerce_optional_date,
    finance_disclosure_gate,
    report_period_gate_applies,
)
from server.common.finance_nonfiling_evidence import CNINFO_NONFILING_ISSUERS
from server.common.hot_rank_source_contract import (
    HOT_RANK_SINA_TASK_TYPE,
    HOT_RANK_SOURCE_TASK_TYPES,
    SINA_ATTENTION_DATA_BLOCK_REASON,
    basic_receipt_disposition as hot_rank_receipt_disposition,
    parse_hot_rank_receipt,
    validate_persisted_hot_rank_receipt,
)
from server.common.pit_facts import (
    build_finance_data_exclusion,
    canonical_hash,
    load_finance_atomic_batch_seal,
)
from server.common.qmt_stock_catalog import load_target_stock_catalog
from server.common.release_data_readiness_contract import (
    release_catchup_closed_ready_time,
)
from tools.qmt_announcement_task_contract import PREMARKET_ANNOUNCEMENT_TASK_TYPE


@dataclass(frozen=True)
class TableRequirement:
    table: str
    min_rows: int = 1
    date_col: str | None = None
    target: str = "run_date"
    ready_time: str = "00:00"
    distinct_col: str | None = None
    min_distinct: int = 0
    where_sql: str = ""
    freshness_col: str | None = "etl_sync_at"
    require_fresh: bool = True


@dataclass(frozen=True)
class SchedulerValidationResult:
    checked: bool
    ok: bool
    message: str


TRADING_V3_DECISION_TASK_TYPES = frozenset({
    "trading_v3_close_decision",
    "trading_v3_premarket_review",
})
TRADING_V3_DECISION_RESULT_SCHEMA = (
    "probiga.trading-v3-decision-result.v1"
)
_QMT_INDEX_TASK_DATASETS = {
    "qmt_index_current": "current",
    "qmt_index_kline": "kline",
    "qmt_index_minute": "minute",
}
_EASTMONEY_ALIST_TASK_DATASETS = {
    "alist_daily": "daily",
    "alist_info": "info",
}
_QMT_MINUTE_FLOW_TASK_TYPE = "qmt_stock_minute_flow_canonical"
_QMT_CANONICAL_HISTORY_REPAIR_TASK_TYPE = (
    "qmt_canonical_history_gap_repair"
)
_QMT_CANONICAL_HISTORY_REPAIR_SCHEMA = (
    "probiga.qmt-canonical-history-gap-repair-result.v1"
)
_LINUX_RECENT_DATA_GAP_REPAIR_TASK_TYPE = "linux_recent_data_gap_repair"
_LINUX_RECENT_DATA_GAP_REPAIR_SCHEMA = (
    "probiga.linux-recent-data-gap-repair-result.v1"
)
_NOTICE_PROVIDER_ID = "eastmoney_notice"
_NOTICE_DATA_VERSION = hashlib.sha256(
    b"probiga.eastmoney-notice-exact-association.v2"
).hexdigest()
_NOTICE_QUALITY_STATUS = "SOURCE_IDENTITY_VALIDATED"
_NOTICE_PERMISSION_STATUS = "PUBLIC"
_NOTICE_HISTORY_RESULT_SCHEMA = "probiga.notice-history-repair-result.v1"
_NOTICE_HISTORY_LEDGER_SCHEMA = "probiga.notice-history-repair-ledger.v1"
_NOTICE_HISTORY_TASK_TYPE = "notice_eastmoney_historical_repair"
_NOTICE_HISTORY_DATASET = "notice_eastmoney_full_history"
_NOTICE_HISTORY_UNIVERSE_EVIDENCE = (
    "si_all_code_union_existing_notice_stock_code_frozen_v1"
)
_NOTICE_HISTORY_PAGINATION_EVIDENCE = (
    "eastmoney_exact_stock_total_hits_v1"
)
_NOTICE_HISTORY_REPLACEMENT_SCOPE = "one_stock_full_history"
_CAPITAL_FLOW_BATCH_RESULT_SCHEMA = "probiga.capital-flow-batch-result.v1"
_DIRECT_CAPITAL_FLOW_RESULT_SCHEMA = (
    "probiga.direct-capital-flow-daily-verification.v1"
)
_CAPITAL_FLOW_BATCH_TASK_TYPE = "capital_flow_batch_fast"
_CAPITAL_FLOW_BATCH_DATASET = "stock_capital_flow_daily"
_FREE_STOCK_DAILY_TASK_TYPE = "free_stock_daily_canonical"
_FREE_STOCK_DAILY_RESULT_SCHEMA = "probiga.free-stock-daily-result.v1"
_FREE_INDEX_DAILY_TASK_TYPE = "free_index_daily_canonical"
_FREE_INDEX_DAILY_RESULT_SCHEMA = "probiga.free-index-daily-result.v1"
_FREE_INDEX_DAILY_RECEIPT_SCHEMA = "probiga.free-index-daily-receipt.v1"
_DIRECT_CAPITAL_FLOW_PROVIDER = "gj_big_qmt_inner"
_DIRECT_CAPITAL_FLOW_VERIFICATION_MODE = "direct_qmt_persisted_read_only"
_CAPITAL_FLOW_EXECUTION_VERIFIED_EXISTING = "verified_existing_exact"
_CAPITAL_FLOW_EXECUTION_HISTORICAL_REPAIR = "historical_exact_fallback_repair"
_CAPITAL_FLOW_EXECUTION_CURRENT_LIVE = "current_live_refresh"
from server.common.capital_flow_source_contract import PUBLIC_DAILY_FLOW_SOURCES

_CAPITAL_FLOW_SOURCE_IDS = PUBLIC_DAILY_FLOW_SOURCES
_CAPITAL_FLOW_LIVE_READY_TIME = time(15, 20)
_DIRECT_CAPITAL_FLOW_READY_TIME = time(15, 40)
_TARGET_TURNOVER_TASK_TYPE = "target_turnover_snapshot"
_UPPER_EVIDENCE_TASK_TYPE = "analysis_upper_evidence_prepare"
_QMT_MEMBERSHIP_TASK_TYPE = "qmt_membership_snapshot"
_QMT_MEMBERSHIP_VERIFICATION_SCHEMA = (
    "probiga.qmt-membership-verification.v1"
)
_QMT_MEMBERSHIP_PUBLICATION_SCHEMA = (
    "probiga.qmt-membership-publication.v1"
)
_FINANCE_EXPECTED_UNAVAILABLE_CODES = frozenset({"002731"})
_FINANCE_AUTHORITATIVE_SOURCES = frozenset({
    "adata.finance.core_index",
    "eastmoney.finance.mainfinadata.direct",
})
_FINANCE_LEGAL_EMPTY_RESOLUTION_TYPE = "STATUTORY_NOT_APPLICABLE"
_FINANCE_LEGAL_EMPTY_REASON = "NEW_LISTING_AFTER_DISCLOSURE_DEADLINE"
_RESEARCH_POOL_TASK_TYPE = "trading_v3_research_pool"
_RESEARCH_POOL_TASK_SCHEMA = "probiga.trading-v3-research-pool-task.v1"
_QMT_ANNOUNCEMENT_TASK_TYPE = "qmt_announcement_pit"
_QMT_ANNOUNCEMENT_RECEIPT_TASK_TYPES = {
    _QMT_ANNOUNCEMENT_TASK_TYPE, PREMARKET_ANNOUNCEMENT_TASK_TYPE,
}
_QMT_ANNOUNCEMENT_TASK_SCHEMA = "probiga.qmt-announcement-task-result.v1"


def _single_nested_machine_payload(
    output: str | None,
    *,
    schema: str,
) -> Mapping[str, Any] | None:
    """Extract one exact receipt, including a bridge envelope's stdout tail."""

    candidates: list[Mapping[str, Any]] = []
    visited_strings: set[str] = set()

    def visit(value: Any, depth: int = 0) -> None:
        if depth > 4:
            return
        if isinstance(value, Mapping):
            if value.get("schema") == schema:
                candidates.append(value)
            for nested in value.values():
                if isinstance(nested, (Mapping, list, tuple, str)):
                    visit(nested, depth + 1)
            return
        if isinstance(value, (list, tuple)):
            for nested in value:
                visit(nested, depth + 1)
            return
        if not isinstance(value, str):
            return
        source = value.strip()
        if not source or source in visited_strings:
            return
        visited_strings.add(source)
        for line in source.splitlines():
            candidate = line.strip()
            if not candidate.startswith("{"):
                continue
            try:
                visit(json.loads(candidate), depth + 1)
            except (TypeError, ValueError, json.JSONDecodeError):
                continue

    visit(str(output or ""))
    unique: dict[str, Mapping[str, Any]] = {}
    for payload in candidates:
        key = json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
        unique[key] = payload
    return next(iter(unique.values())) if len(unique) == 1 else None


def _is_hex(value: Any, length: int) -> bool:
    return re.fullmatch(rf"[0-9a-f]{{{length}}}", str(value or "").lower()) is not None


def _receipt_id_is_valid(payload: Mapping[str, Any]) -> bool:
    supplied = str(payload.get("receipt_id") or "").lower()
    unsigned = dict(payload)
    unsigned.pop("receipt_id", None)
    canonical = json.dumps(
        unsigned,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    expected = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return supplied == expected


def _etf_forward_payload(output: str | None) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.etf-forward-daily-receipt.v1",
    )


def _dividend_eastmoney_payload(output: str | None) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.stock-dividend-eastmoney-receipt.v1",
    )


def _notice_eastmoney_payload(output: str | None) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.notice-sync-result.v1",
    )


def _notice_history_repair_payload(
    output: str | None,
) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema=_NOTICE_HISTORY_RESULT_SCHEMA,
    )


def _sim_trade_payload(output: str | None) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.sim-trade-task-result.v1",
    )


def _eastmoney_concept_market_payload(
    output: str | None,
) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.eastmoney-concept-market-result.v1",
    )


def _sector_heat_east_payload(output: str | None) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.sector-heat-east-result.v1",
    )


def _ths_hot_payload(output: str | None) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.ths-hot-result.v1",
    )


def _news_sync_payload(output: str | None) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.news-sync-result.v1",
    )


def _capital_flow_batch_payload(
    output: str | None,
) -> Mapping[str, Any] | None:
    legacy = _single_nested_machine_payload(
        output,
        schema=_CAPITAL_FLOW_BATCH_RESULT_SCHEMA,
    )
    direct = _single_nested_machine_payload(
        output,
        schema=_DIRECT_CAPITAL_FLOW_RESULT_SCHEMA,
    )
    if legacy is not None and direct is not None:
        return None
    return direct or legacy


def _direct_capital_flow_payload_is_valid(
    payload: Mapping[str, Any],
) -> bool:
    if payload.get("schema") != _DIRECT_CAPITAL_FLOW_RESULT_SCHEMA:
        return False
    source_counts = payload.get("source_counts")
    try:
        target = date.fromisoformat(str(payload.get("trade_date") or ""))
        row_count = int(payload.get("row_count"))
        expected_row_count = int(payload.get("expected_row_count"))
        normalized_source_counts = {
            str(source): int(count)
            for source, count in source_counts.items()
        }
    except (AttributeError, TypeError, ValueError, OverflowError):
        return False
    return bool(
        payload.get("status") == "PASS"
        and payload.get("task_type") == _CAPITAL_FLOW_BATCH_TASK_TYPE
        and payload.get("dataset") == _CAPITAL_FLOW_BATCH_DATASET
        and payload.get("provider") == _DIRECT_CAPITAL_FLOW_PROVIDER
        and target.isoformat() == payload.get("trade_date")
        and payload.get("source_trade_date") == target.isoformat()
        and row_count > 0
        and expected_row_count == row_count
        and normalized_source_counts
        == {_DIRECT_CAPITAL_FLOW_PROVIDER: row_count}
        and _is_hex(payload.get("code_set_sha256"), 64)
        and _is_hex(payload.get("partition_sha256"), 64)
        and payload.get("verification_mode")
        == _DIRECT_CAPITAL_FLOW_VERIFICATION_MODE
        and payload.get("read_only") is True
        and payload.get("network_accessed") is False
        and _machine_timestamp(payload.get("verified_at")) is not None
        and _receipt_id_is_valid(payload)
    )


def _capital_flow_execution_payload(
    payload: Mapping[str, Any],
) -> Mapping[str, Any] | None:
    """Validate the signed execution-mode evidence before DB postvalidation."""

    execution = payload.get("execution")
    source_counts = payload.get("source_counts")
    if not isinstance(execution, Mapping) or not isinstance(source_counts, Mapping):
        return None
    try:
        row_count = int(payload.get("row_count"))
        existing_count = int(execution.get("existing_row_count"))
        missing_count = int(execution.get("missing_before_count"))
        rows_written = int(execution.get("rows_written"))
        target_count = int(execution.get("target_code_count"))
        live_count = int(execution.get("live_primary_row_count"))
        fallback_requested = int(execution.get("fallback_requested_count"))
        fallback_returned = int(execution.get("fallback_returned_count"))
        normalized_source_counts = {
            str(source): int(count)
            for source, count in source_counts.items()
        }
    except (TypeError, ValueError, OverflowError):
        return None
    mode = str(execution.get("mode") or "")
    target_kind = str(execution.get("target_kind") or "")
    partition_sha256 = str(payload.get("partition_sha256") or "").lower()
    captured_at = str(payload.get("captured_at") or "")
    if (
        row_count <= 0
        or min(
            existing_count,
            missing_count,
            rows_written,
            target_count,
            live_count,
            fallback_requested,
            fallback_returned,
        )
        < 0
        or target_count != row_count
        or execution.get("partition_verified") is not True
        or not _is_hex(partition_sha256, 64)
        or execution.get("partition_sha256") != partition_sha256
        or payload.get("execution_mode") != mode
        or execution.get("captured_at") != captured_at
        or _machine_timestamp(captured_at) is None
        or execution.get("source_counts") != source_counts
        or not normalized_source_counts
        or set(normalized_source_counts) - _CAPITAL_FLOW_SOURCE_IDS
        or any(count <= 0 for count in normalized_source_counts.values())
        or sum(normalized_source_counts.values()) != row_count
        or execution.get("network_accessed")
        is not bool(
            execution.get("live_source_called") is True
            or execution.get("historical_fallback_called") is True
        )
    ):
        return None
    if mode == _CAPITAL_FLOW_EXECUTION_VERIFIED_EXISTING:
        valid = (
            target_kind == "historical"
            and execution.get("reuse_verified_existing") is True
            and existing_count == row_count
            and missing_count == 0
            and rows_written == 0
            and execution.get("live_source_called") is False
            and execution.get("historical_fallback_called") is False
            and execution.get("network_accessed") is False
            and live_count == fallback_requested == fallback_returned == 0
            and execution.get("partition_replaced") is False
        )
    elif mode == _CAPITAL_FLOW_EXECUTION_HISTORICAL_REPAIR:
        valid = (
            target_kind == "historical"
            and execution.get("reuse_verified_existing") is True
            and existing_count + missing_count == row_count
            and missing_count > 0
            and 0 <= rows_written <= missing_count
            and execution.get("live_source_called") is False
            and execution.get("historical_fallback_called") is True
            and execution.get("network_accessed") is True
            and live_count == 0
            and fallback_requested == missing_count
            and fallback_returned == missing_count
            and execution.get("partition_replaced") is False
        )
    elif mode == _CAPITAL_FLOW_EXECUTION_CURRENT_LIVE:
        valid = (
            target_kind == "current"
            and existing_count == 0
            and missing_count == row_count
            and rows_written == row_count
            and execution.get("live_source_called") is True
            and execution.get("network_accessed") is True
            and live_count + fallback_returned == row_count
            and fallback_requested == fallback_returned
            and execution.get("historical_fallback_called")
            is (fallback_requested > 0)
            and execution.get("partition_replaced") is True
        )
    else:
        valid = False
    return execution if valid else None


def _validate_capital_flow_persisted_receipt(
    engine: Engine,
    payload: Mapping[str, Any],
) -> tuple[bool, str]:
    """Recompute exact partition identity; do not trust receipt counts alone."""

    if payload.get("schema") == _DIRECT_CAPITAL_FLOW_RESULT_SCHEMA:
        try:
            from tools.verify_direct_capital_flow_daily import inspect_partition

            target = str(payload.get("trade_date") or "")
            evidence = inspect_partition(engine, target)
        except Exception as exc:
            return False, (
                "direct QMT capital-flow persisted partition validation failed: "
                f"{exc}"
            )
        evidence_fields = (
            "trade_date",
            "row_count",
            "expected_row_count",
            "code_set_sha256",
            "partition_sha256",
            "source_counts",
        )
        if any(payload.get(field) != evidence[field] for field in evidence_fields):
            return False, (
                "direct QMT capital-flow persisted partition identity differs "
                "from receipt"
            )
        return True, (
            "direct QMT capital-flow exact persisted partition verified: "
            f"date={target} rows={evidence['row_count']} "
            f"sha256={evidence['partition_sha256']}"
        )

    try:
        from tools import crawl_realtime_batch as flow

        target = str(payload.get("trade_date") or "")
        target_codes = flow._read_target_traded_flow_codes(engine, target)
        stored = flow._read_existing_flow_partition(engine, target)
        verified = flow._validate_exact_flow_frame(
            stored,
            trade_date=target,
            target_codes=target_codes,
        )
        partition_sha256 = flow._flow_partition_sha256(verified)
        source_counts = {
            str(source): int(count)
            for source, count in sorted(
                verified["data_source"].astype(str).value_counts().items()
            )
        }
    except Exception as exc:
        return False, f"capital-flow persisted partition validation failed: {exc}"
    if (
        len(verified) != int(payload.get("row_count") or 0)
        or partition_sha256 != str(payload.get("partition_sha256") or "").lower()
        or source_counts != payload.get("source_counts")
    ):
        return False, "capital-flow persisted partition identity differs from receipt"
    return True, (
        "capital-flow exact persisted partition verified: "
        f"date={target} rows={len(verified)} sha256={partition_sha256}"
    )


def _daily_analysis_evidence_identity(
    task: Mapping[str, Any],
) -> tuple[str, datetime, str]:
    target = str(task.get("_scheduler_pipeline_target_date") or "").strip()
    cutoff_raw = str(
        task.get("_scheduler_pipeline_decision_at") or ""
    ).strip()
    build_sha = str(
        task.get("_scheduler_expected_build_sha") or ""
    ).strip().lower()
    try:
        target_date = date.fromisoformat(target)
        cutoff = datetime.fromisoformat(cutoff_raw)
    except ValueError as exc:
        raise ValueError(
            "daily analysis evidence scheduler identity is invalid"
        ) from exc
    if (
        target_date.isoformat() != target
        or cutoff.tzinfo is not None
        or cutoff.microsecond != 0
        or (
            cutoff
            < datetime.combine(target_date, time(15, 10))
        )
        or cutoff_raw != cutoff.isoformat(timespec="seconds")
        or re.fullmatch(r"[0-9a-f]{40}", build_sha) is None
        or build_sha == "0" * 40
    ):
        raise ValueError(
            "daily analysis evidence scheduler identity is invalid"
        )
    return target, cutoff, build_sha


def _validate_target_turnover_scheduler_receipt(
    task: Mapping[str, Any],
    *,
    engine: Engine,
    output: str | None,
) -> tuple[bool, str]:
    from server.common.analysis_pool_receipt import validate_turnover_evidence
    from server.common.turnover_snapshot import (
        MIN_TURNOVER_UNIVERSE_COUNT,
        TURNOVER_SNAPSHOT_VERSION,
        verify_turnover_publication_evidence,
    )

    target, input_cutoff, build_sha = _daily_analysis_evidence_identity(task)
    payload = _single_nested_machine_payload(
        output,
        schema=TURNOVER_SNAPSHOT_VERSION,
    )
    if payload is None:
        return False, "target turnover exact machine receipt is missing"
    try:
        expected_count = int(payload.get("expected_count") or 0)
        promoted_count = int(payload.get("promoted_count") or 0)
        observed_at = datetime.fromisoformat(str(payload.get("decision_at") or ""))
        published_at = datetime.fromisoformat(str(payload.get("published_at") or ""))
    except (TypeError, ValueError, OverflowError):
        return False, "target turnover machine counters or timestamps are invalid"
    checked_at = datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)
    if (
        payload.get("status") != "COMPLETED"
        or str(payload.get("target_date") or "") != target
        or observed_at.tzinfo is not None
        or published_at.tzinfo is not None
        or input_cutoff > checked_at
        or observed_at < datetime.combine(date.fromisoformat(target), time(15, 10))
        or published_at < observed_at
        or published_at > checked_at
        or str(
            (payload.get("validated_by_build_sha") or payload.get("collector_build_sha") or "")
            if payload.get("recovered") is True
            else payload.get("collector_build_sha") or ""
        ).lower()
        != build_sha
        or expected_count < MIN_TURNOVER_UNIVERSE_COUNT
        or promoted_count != expected_count
        or re.fullmatch(
            r"[0-9a-f]{32}", str(payload.get("run_id") or "")
        ) is None
    ):
        return False, "target turnover machine receipt identity differs"
    try:
        evidence = verify_turnover_publication_evidence(
            engine,
            target_date=target,
            decision_at=max(observed_at, published_at),
        )
        if len(evidence) != expected_count:
            return False, "target turnover persisted proof differs from receipt"
        expected_identity = (
            str(payload.get("run_id") or ""),
            str(payload.get("collector_build_sha") or "").lower(),
            str(payload.get("semantic_sha256") or ""),
        )
        for item in evidence.values():
            proof = validate_turnover_evidence(item["turnover_evidence_json"])
            if (
                str(proof.get("snapshot_run_id") or ""),
                str(proof.get("collector_build_sha") or "").lower(),
                str(proof.get("snapshot_semantic_sha256") or ""),
            ) != expected_identity:
                return False, "target turnover persisted proof differs from receipt"
    except Exception as exc:
        return False, f"target turnover persisted receipt is invalid: {exc}"
    return True, (
        "target turnover exact immutable snapshot verified: "
        f"date={target} rows={expected_count} run_id={payload['run_id']}"
    )


def _validate_upper_evidence_scheduler_receipt(
    task: Mapping[str, Any],
    *,
    engine: Engine,
    output: str | None,
) -> tuple[bool, str]:
    from server.common.analysis_pool_receipt import validate_upper_limit_evidence
    from server.common.upper_limit_snapshot import (
        UPPER_LIMIT_EXPECTED_DATE_COUNT,
        UPPER_LIMIT_EXPECTED_STOCK_COUNT,
        UPPER_LIMIT_SNAPSHOT_VERSION,
        load_latest_captured_preliminary_analysis_receipt,
        load_latest_captured_upper_limit_evidence,
    )

    target, cutoff, build_sha = _daily_analysis_evidence_identity(task)
    payload = _single_nested_machine_payload(
        output,
        schema=UPPER_LIMIT_SNAPSHOT_VERSION,
    )
    if payload is None:
        return False, "upper evidence exact machine receipt is missing"
    observed_at = _machine_timestamp(payload.get("decision_at"))
    published_at = _machine_timestamp(payload.get("published_at"))
    captured_at = _machine_timestamp(payload.get("captured_at"))
    preliminary_at = _machine_timestamp(payload.get("preliminary_decision_at"))
    # Daily evidence jobs have no elapsed-time deadline. Validate the frozen
    # input cutoff and actual capture/publication ordering, including future
    # timestamps, rather than requiring an obsolete dispatch-only field.
    checked_at = datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)
    if (
        None in (observed_at, published_at, captured_at, preliminary_at)
        or preliminary_at != cutoff
        or observed_at != captured_at
        or not cutoff <= observed_at <= published_at <= checked_at
    ):
        return False, "upper evidence input/capture/publication times differ"
    preliminary = load_latest_captured_preliminary_analysis_receipt(
        engine, target_date=target, decision_at=published_at,
        collector_build_sha=build_sha,
    )
    if (
        payload.get("status") != "COMPLETED"
        or str(payload.get("target_date") or "") != target
        or not preliminary
        or preliminary.get("decision_at") != cutoff.isoformat(timespec="seconds")
        or str(payload.get("collector_build_sha") or "").lower()
        != build_sha
        or str(payload.get("preliminary_receipt_sha256") or "")
        != preliminary.get("receipt_sha256")
        or int(payload.get("expected_stock_count") or 0)
        != UPPER_LIMIT_EXPECTED_STOCK_COUNT
        or int(payload.get("expected_date_count") or 0)
        != UPPER_LIMIT_EXPECTED_DATE_COUNT
    ):
        return False, "upper evidence machine receipt identity differs"
    evidence = load_latest_captured_upper_limit_evidence(
        engine,
        target_date=target,
        decision_at=published_at,
        stock_codes=preliminary["ordered_stock_codes"],
        preliminary_receipt_sha256=preliminary["receipt_sha256"],
        preliminary_build_sha=build_sha,
    )
    try:
        proofs = [
            validate_upper_limit_evidence(item["upper_limit_evidence_json"])
            for item in evidence.values()
        ]
    except Exception as exc:
        return False, f"upper evidence persisted receipt is invalid: {exc}"
    if len(evidence) != UPPER_LIMIT_EXPECTED_STOCK_COUNT or {
        str(item.get("snapshot_run_id") or "") for item in proofs
    } != {str(payload.get("run_id") or "")} or {
        _machine_timestamp(item.get("captured_at")) for item in proofs
    } != {captured_at} or {
        _machine_timestamp(item.get("published_at")) for item in proofs
    } != {published_at}:
        return False, "upper evidence persisted proof differs from receipt"
    return True, (
        "upper evidence exact immutable snapshot verified: "
        f"date={target} stocks={len(evidence)} run_id={payload['run_id']} "
        f"preview={preliminary['receipt_sha256']}"
    )


def _membership_verification_requested(task: Mapping[str, Any]) -> bool:
    if str(task.get("_trigger_source") or "").strip() == "release_catchup":
        return True
    if task.get("_scheduler_historical_recovery") is not True:
        return False
    raw_target = str(task.get("_scheduler_target_trade_date") or "")
    try:
        target = date.fromisoformat(raw_target)
    except ValueError as exc:
        raise ValueError("membership historical target is unavailable") from exc
    if target.isoformat() != raw_target or tuple(
        task.get("_scheduler_effective_args") or ()
    ) != ("--verify-existing-snapshot", "--snapshot-date", raw_target, "--json"):
        raise ValueError("membership historical invocation differs from target")
    return True


def _qmt_membership_verification_payload(
    output: str | None,
) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema=_QMT_MEMBERSHIP_VERIFICATION_SCHEMA,
    )


def _qmt_membership_publication_payload(
    output: str | None,
) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema=_QMT_MEMBERSHIP_PUBLICATION_SCHEMA,
    )


def _eastmoney_concept_flow_payload(
    output: str | None,
) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.eastmoney-concept-flow-result.v1",
    )


def _result_sha256_is_valid(payload: Mapping[str, Any]) -> bool:
    supplied = str(payload.get("result_sha256") or "").lower()
    if not _is_hex(supplied, 64):
        return False
    unsigned = dict(payload)
    unsigned.pop("result_sha256", None)
    canonical = json.dumps(
        unsigned,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return supplied == hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _machine_timestamp(value: Any) -> datetime | None:
    raw = str(value or "").strip()
    if re.fullmatch(
        r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?",
        raw,
    ) is None:
        return None
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is None else None


def _shanghai_machine_timestamp(value: Any) -> datetime | None:
    raw = str(value or "").strip()
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(hours=8):
        return None
    return parsed.replace(tzinfo=None)


def _notice_code_set_hash(values: Any) -> str:
    normalized = sorted(
        {
            str(value).strip().zfill(6)
            for value in values
            if str(value).strip()
        }
    )
    return hashlib.sha256("\n".join(normalized).encode("ascii")).hexdigest()


def _notice_canonical_timestamp(value: Any) -> str:
    parsed = _coerce_datetime(value)
    if parsed is None:
        return str(value or "").strip()
    return parsed.replace(microsecond=0).isoformat(
        sep=" ", timespec="seconds"
    )


def _notice_canonical_row(row: Mapping[str, Any]) -> dict[str, Any]:
    notice_date = _coerce_date(row.get("notice_date"))
    return {
        "stock_code": str(row.get("stock_code") or "").strip().zfill(6),
        "art_code": str(row.get("art_code") or "").strip(),
        "notice_date": notice_date.isoformat() if notice_date else "",
        "title": str(row.get("title") or "").strip(),
        "column_name": str(row.get("column_name") or "").strip(),
        "display_time": str(row.get("display_time") or "").strip(),
        "detail_url": str(row.get("detail_url") or "").strip(),
        "association_validated": int(
            row.get("association_validated") or 0
        ),
        "qmt_code": str(row.get("qmt_code") or "").strip().upper(),
        "data_source": str(row.get("data_source") or "").strip(),
        "source_time": _notice_canonical_timestamp(row.get("source_time")),
        "received_at": _notice_canonical_timestamp(row.get("received_at")),
        "batch_id": str(row.get("batch_id") or "").strip(),
        "data_version": str(row.get("data_version") or "").strip(),
        "quality_status": str(row.get("quality_status") or "").strip(),
        "permission_status": str(row.get("permission_status") or "").strip(),
    }


def _notice_row_hash(rows: list[Mapping[str, Any]]) -> str:
    canonical = sorted(
        (_notice_canonical_row(row) for row in rows),
        key=lambda row: (row["stock_code"], row["art_code"]),
    )
    payload = json.dumps(
        canonical,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _notice_persisted_manifest_hash(
    rows: list[Mapping[str, Any]],
    *,
    requested_codes: list[str],
) -> str:
    rows_by_code: dict[str, list[Mapping[str, Any]]] = {
        code: [] for code in requested_codes
    }
    for row in rows:
        code = str(row.get("stock_code") or "").strip().zfill(6)
        rows_by_code.setdefault(code, []).append(row)
    manifest = [
        {
            "stock_code": code,
            "row_count": len(rows_by_code.get(code, [])),
            "row_hash": _notice_row_hash(rows_by_code.get(code, [])),
        }
        for code in sorted(requested_codes)
    ]
    payload = json.dumps(
        manifest,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _sim_identity_set_hash(values: Any) -> str:
    normalized = sorted(
        {str(value).strip() for value in values if str(value).strip()}
    )
    payload = json.dumps(
        normalized,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _qmt_datadir_payload(output: str | None) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.qmt-datadir-import-result.v1",
    )


def retryable_qmt_daily_partial(output: str | None, *, target: str) -> bool:
    """Recognize the single ordinary daily import checkpoint for this session."""
    from server.common.qmt_datadir_result import validate_task_result

    payload = _qmt_datadir_payload(output)
    if not payload:
        return False
    build_sha = str(payload.get("build_sha") or "")
    if (payload.get("task_type") != "qmt_stock_daily_canonical" or payload.get("dataset") != "stock_daily"
            or payload.get("provider") != "qmt_datadir" or payload.get("sessions") != [target]
            or payload.get("target_trade_date") != target or payload.get("partitions") != []
            or payload.get("execution") != {"source_kind": "local_qmt_datadir", "network_accessed": False}
            or not _is_hex(build_sha, 40) or build_sha == "0" * 40):
        return False
    if validate_task_result("qmt_stock_daily_canonical", payload, return_code=3, expected_build_sha=build_sha) != "blocked":
        return False
    sessions = payload.get("session_results")
    if not isinstance(sessions, list) or len(sessions) != 1 or not isinstance(sessions[0], dict):
        return False
    partial = sessions[0]
    unresolved = partial.get("unresolved_codes")
    return bool(partial.get("session") == target and partial.get("status") == "BLOCKED"
                and re.fullmatch(r"qdd_[0-9]{14}_[a-f0-9]{8}", str(partial.get("run_id") or ""))
                and type(partial.get("verified_code_count")) is int and partial["verified_code_count"] > 0
                and isinstance(unresolved, dict) and unresolved
                and all(re.fullmatch(r"[0-9]{6}", code) and isinstance(reason, str) and reason.strip()
                        for code, reason in unresolved.items())
                and payload.get("reason_code") ==
                f"QMT_DAILY_COVERAGE_INCOMPLETE target={target} unresolved={len(unresolved)}")


def _qmt_datadir_output_status(
    task_type: str,
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _qmt_datadir_payload(output)
    if payload is None or return_code is None:
        return "failed"
    expected_build = str(
        os.environ.get("PROBIGA_SCHEDULER_BUILD_SHA")
        or os.environ.get("PROBIGA_BUILD_COMMIT_SHA")
        or ""
    ).strip().lower()
    try:
        from server.common.qmt_datadir_result import validate_task_result

        disposition = validate_task_result(
            task_type,
            payload,
            return_code=int(return_code),
            expected_build_sha=expected_build,
        )
    except (ImportError, TypeError, ValueError, OverflowError):
        return "failed"
    if disposition == "complete":
        return "success"
    if disposition == "blocked":
        return "blocked"
    return "failed"


def _qmt_index_edge_payload(output: str | None) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.qmt-index-edge-result.v1",
    )


def _qmt_index_edge_output_status(
    task_type: str,
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _qmt_index_edge_payload(output)
    if payload is None or return_code is None:
        return "failed"
    expected_dataset = _QMT_INDEX_TASK_DATASETS.get(task_type)
    if expected_dataset is None or payload.get("dataset") != expected_dataset:
        return "failed"
    try:
        from tools.sync_qmt_index_edge import validate_task_result

        disposition = validate_task_result(payload, int(return_code))
    except (ImportError, TypeError, ValueError, OverflowError):
        return "failed"
    if disposition == "blocked":
        return "blocked"
    manifest = payload.get("manifest")
    expected_build = str(
        os.environ.get("PROBIGA_SCHEDULER_BUILD_SHA")
        or os.environ.get("PROBIGA_BUILD_COMMIT_SHA")
        or ""
    ).strip().lower()
    if (
        disposition != "complete"
        or not isinstance(manifest, Mapping)
        or not _is_hex(expected_build, 40)
        or expected_build == "0" * 40
        or str(manifest.get("build_sha") or "").lower() != expected_build
    ):
        return "failed"
    return "success"


def _eastmoney_alist_payload(output: str | None) -> Mapping[str, Any] | None:
    return _single_nested_machine_payload(
        output,
        schema="probiga.eastmoney-alist-result.v1",
    )


def _eastmoney_alist_output_status(
    task_type: str,
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _eastmoney_alist_payload(output)
    expected_dataset = _EASTMONEY_ALIST_TASK_DATASETS.get(task_type)
    if payload is None or return_code is None or expected_dataset is None:
        return "failed"
    if (
        payload.get("dataset") != expected_dataset
        or payload.get("task_type") != task_type
        or payload.get("executor_owner") != "linux_provider"
        or payload.get("provider") != "eastmoney_datacenter"
    ):
        return "failed"
    try:
        from tools.sync_eastmoney_alist_exact import validate_task_result

        disposition = validate_task_result(payload, int(return_code))
    except (ImportError, TypeError, ValueError, OverflowError):
        return "failed"
    if disposition == "blocked":
        return "blocked"
    expected_build = str(
        os.environ.get("PROBIGA_SCHEDULER_BUILD_SHA")
        or os.environ.get("PROBIGA_BUILD_COMMIT_SHA")
        or ""
    ).strip().lower()
    return (
        "success"
        if disposition == "complete"
        and _is_hex(expected_build, 40)
        and expected_build != "0" * 40
        and str(payload.get("build_sha") or "").lower() == expected_build
        else "failed"
    )


def _qmt_minute_flow_payload(output: str | None) -> Mapping[str, Any] | None:
    from tools.sync_qmt_minute_flow_exact import RESULT_SCHEMA

    return _single_nested_machine_payload(
        output,
        schema=RESULT_SCHEMA,
    )


def _qmt_canonical_history_repair_payload(
    output: str | None,
) -> Mapping[str, Any] | None:
    if str(output or "").count(_QMT_CANONICAL_HISTORY_REPAIR_SCHEMA) != 1:
        return None
    return _single_nested_machine_payload(
        output,
        schema=_QMT_CANONICAL_HISTORY_REPAIR_SCHEMA,
    )


def _linux_recent_data_gap_repair_payload(
    output: str | None,
) -> Mapping[str, Any] | None:
    if str(output or "").count(_LINUX_RECENT_DATA_GAP_REPAIR_SCHEMA) != 1:
        return None
    return _single_nested_machine_payload(
        output,
        schema=_LINUX_RECENT_DATA_GAP_REPAIR_SCHEMA,
    )


def _qmt_minute_flow_output_status(
    task_type: str,
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _qmt_minute_flow_payload(output)
    if payload is None or return_code is None:
        return "failed"
    if (
        task_type != _QMT_MINUTE_FLOW_TASK_TYPE
        or payload.get("task_type") != task_type
        or payload.get("dataset") != "stock_minute_capital_flow"
        or payload.get("executor_owner") != "qmt_windows_edge"
        or payload.get("provider") != "gj_qmt_transactioncount1m"
    ):
        return "failed"
    try:
        from tools.sync_qmt_minute_flow_exact import validate_task_result

        disposition = validate_task_result(payload, int(return_code))
    except (ImportError, TypeError, ValueError, OverflowError):
        return "failed"
    if disposition == "blocked":
        return "blocked"
    expected_build = str(
        os.environ.get("PROBIGA_SCHEDULER_BUILD_SHA")
        or os.environ.get("PROBIGA_BUILD_COMMIT_SHA")
        or ""
    ).strip().lower()
    return (
        "success"
        if disposition == "complete"
        and _is_hex(expected_build, 40)
        and expected_build != "0" * 40
        and str(payload.get("build_sha") or "").lower() == expected_build
        else "failed"
    )


def _qmt_canonical_history_repair_output_status(
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _qmt_canonical_history_repair_payload(output)
    if payload is None or return_code is None:
        return "failed"
    try:
        from tools.repair_qmt_canonical_history_gaps import (
            validate_task_result,
        )

        disposition = validate_task_result(payload, int(return_code))
    except (ImportError, TypeError, ValueError, OverflowError):
        return "failed"
    expected_build = str(
        os.environ.get("PROBIGA_SCHEDULER_BUILD_SHA")
        or os.environ.get("PROBIGA_BUILD_COMMIT_SHA")
        or ""
    ).strip().lower()
    if (
        not _is_hex(expected_build, 40)
        or expected_build == "0" * 40
        or str(payload.get("build_sha") or "").lower() != expected_build
    ):
        return "failed"
    if disposition == "complete":
        return "success"
    # The repair is interval-driven and explicitly resumable. Persist its
    # incomplete receipt as a retryable scheduler failure, never as success.
    return "failed" if payload.get("retryable") is True else "blocked"


def _linux_recent_data_gap_repair_output_status(
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _linux_recent_data_gap_repair_payload(output)
    if payload is None or return_code is None:
        return "failed"
    try:
        from tools.repair_linux_recent_data_gaps import validate_task_result

        disposition = validate_task_result(payload, int(return_code))
    except (ImportError, TypeError, ValueError, OverflowError):
        return "failed"
    expected_build = str(
        os.environ.get("PROBIGA_SCHEDULER_BUILD_SHA")
        or os.environ.get("PROBIGA_BUILD_COMMIT_SHA")
        or ""
    ).strip().lower()
    if (
        not _is_hex(expected_build, 40)
        or expected_build == "0" * 40
        or str(payload.get("build_sha") or "").lower() != expected_build
    ):
        return "failed"
    if disposition == "complete":
        return "success"
    return "failed" if payload.get("retryable") is True else "blocked"


def _trading_v3_decision_payload(
    output: str | None,
) -> Mapping[str, Any] | None:
    """Extract the one schema-labelled V3 result from mixed process logs."""

    source = str(output or "")
    decoder = json.JSONDecoder()
    candidates: list[Mapping[str, Any]] = []
    for match in re.finditer(r"(?m)^\s*\{", source):
        start = match.start() + len(match.group(0)) - 1
        try:
            payload, _end = decoder.raw_decode(source[start:])
        except (TypeError, ValueError, json.JSONDecodeError):
            continue
        if (
            isinstance(payload, Mapping)
            and payload.get("schema") == TRADING_V3_DECISION_RESULT_SCHEMA
        ):
            candidates.append(payload)
    return candidates[0] if len(candidates) == 1 else None


def _trading_v3_decision_output_status(
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _trading_v3_decision_payload(output)
    if payload is None or return_code is None:
        return "failed"
    run_uid = str(payload.get("run_uid") or "")
    trade_date_raw = str(payload.get("trade_date") or "")
    forecast_count = payload.get("forecast_count")
    target_count = payload.get("target_count")
    try:
        trade_date = datetime.strptime(trade_date_raw, "%Y-%m-%d").date()
    except (TypeError, ValueError):
        return "failed"
    if (
        re.fullmatch(r"[0-9a-f]{32}", run_uid) is None
        or trade_date.isoformat() != trade_date_raw
        or isinstance(forecast_count, bool)
        or not isinstance(forecast_count, int)
        or forecast_count < 0
        or isinstance(target_count, bool)
        or not isinstance(target_count, int)
        or target_count < 0
        or target_count > forecast_count
    ):
        return "failed"
    process_status = str(payload.get("status") or "").lower()
    run_status = str(payload.get("run_status") or "").upper()
    actionable_status = str(
        payload.get("actionable_status") or ""
    ).upper()
    retryable = payload.get("retryable")
    if not isinstance(retryable, bool):
        return "failed"
    if forecast_count == 0:
        return (
            "failed"
            if int(return_code) == 2
            and process_status == "blocked"
            and run_status == "BLOCKED"
            and actionable_status == "DATA_BLOCKED"
            and retryable is True
            else "failed"
        )
    if run_status == "BLOCKED":
        return (
            "failed"
            if int(return_code) == 2
            and process_status == "blocked"
            and actionable_status == "DATA_BLOCKED"
            and retryable is True
            else "failed"
        )
    return (
        "success"
        if int(return_code) == 0
        and process_status == "ok"
        and run_status == "COMPLETED"
        and retryable is False
        and actionable_status
        in {"PAPER_ACTIONABLE", "NO_ACTION", "REPLAY_ONLY"}
        else "failed"
    )


_COLLECTOR_SKIP_CONTRACTS = {
    ("intraday_capital_flow_fast", "tools/crawl_intraday_capital_flow_fast.py"):
        frozenset({"outside_continuous_auction", "not_trade_day"}),
    ("intraday_realtime", "tools/crawl_realtime_batch.py"):
        frozenset({"market_closed"}),
    ("qmt_intraday_realtime", "tools/sync_qmt_realtime.py"):
        frozenset({"market_closed"}),
    ("intraday_minute_kline", "tools/crawl_minute_kline.py"):
        frozenset({"market_closed"}),
    ("jq_minute_gml", "tools/sync_jq_minute_gml.py"):
        frozenset({"market_closed"}),
}


def _collector_machine_payload(output: str | None) -> Mapping[str, Any] | None:
    """Require one top-level result; nested/logged receipts cannot grant a skip."""
    results = []

    def unique_object(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ValueError("duplicate result key")
            value[key] = item
        return value

    for line in str(output or "").splitlines():
        if not line.lstrip().startswith("{"):
            continue
        try:
            value = json.loads(line, object_pairs_hook=unique_object)
        except (TypeError, ValueError):
            return None
        if isinstance(value, Mapping) and "status" in value:
            results.append(value)
    return results[0] if len(results) == 1 else None


def _collector_skip_status(
    task: Mapping[str, Any], output: str | None, return_code: int | None,
) -> str | None:
    payload = _collector_machine_payload(output)
    if payload is None or str(payload.get("status") or "").lower() != "skipped":
        return None
    identity = (
        str(task.get("task_type") or "").strip(),
        str(task.get("script_path") or "").replace("\\", "/").strip(),
    )
    reasons = _COLLECTOR_SKIP_CONTRACTS.get(identity, ())
    return (
        "skipped"
        if return_code == 0
        and payload.get("status") == "skipped"
        and isinstance(payload.get("reason"), str)
        and payload.get("reason") in reasons
        and set(payload) <= {"status", "reason", "now", "generated_at", "table"}
        else "failed"
    )


_PUBLIC_MINUTE_TASKS = {
    "intraday_minute_kline": "stock", "intraday_minute_flow": "flow",
    "stock_minute": "stock", "stock_minute_flow": "flow",
}
_PUBLIC_STOCK_MINUTE_SCHEMA = "probiga.public-stock-minute-result.v1"
_PUBLIC_MINUTE_SOURCE_NAMES = {
    "sina_public_1m",
    "tencent_minute_verified",
}


def _minute_reuse_payload(task, output, return_code):
    from server.common.minute_acquisition_reuse import SCHEMA, TASK_DATASETS, validate_result

    payload = _collector_machine_payload(output)
    if payload is None or payload.get("schema") != SCHEMA:
        return None
    task_type = str(task.get("task_type") or "")
    scripts = {
        "qmt_stock_minute_canonical": "tools/sync_qmt_stock_edge.py",
        "qmt_stock_minute_flow_canonical": "tools/sync_qmt_minute_flow_exact.py",
    }
    expected_script = scripts.get(task_type, "tools/crawl_minute_kline.py")
    if (return_code != 0 or task_type not in TASK_DATASETS
            or str(task.get("script_path") or "").replace("\\", "/") != expected_script):
        raise ValueError("minute reuse task binding differs")
    validate_result(payload, task_type=task_type)
    for key, private in (("build_sha", "_scheduler_expected_build_sha"),
                         ("run_uid", "_scheduler_history_run_uid")):
        if task.get(private) and payload.get(key) != task[private]:
            raise ValueError("minute reuse execution binding differs")
    dates = [part["trade_date"] for part in payload["partitions"]]
    target = task.get("_scheduler_target_trade_date")
    if target and dates != [str(target)]:
        raise ValueError("minute reuse release target differs")
    if task_type in _PUBLIC_MINUTE_TASKS:
        options = _public_minute_options(task)
        expected_date = options.trade_date or str(payload["started_at"])[:10]
        if options.limit < 0 or dates != [expected_date]:
            raise ValueError("minute reuse public request differs")
    else:
        options = _minute_reuse_qmt_options(task)
        if not options.apply or (options.expected_build_sha and options.expected_build_sha != payload["build_sha"]):
            raise ValueError("minute reuse QMT invocation differs")
        if task_type == "qmt_stock_minute_canonical":
            if options.dataset != "minute":
                raise ValueError("minute reuse QMT dataset differs")
            if not options.latest_session and (not options.end_date or dates[0] < options.start_date or dates[-1] > options.end_date):
                raise ValueError("minute reuse QMT dates differ")
        elif not options.latest_session and dates != [options.trade_date]:
            raise ValueError("minute reuse QMT flow date differs")
    return payload


def _minute_reuse_qmt_options(task):
    from tools import sync_qmt_stock_edge, sync_qmt_minute_flow_exact

    module = sync_qmt_stock_edge if task["task_type"] == "qmt_stock_minute_canonical" else sync_qmt_minute_flow_exact
    arguments = task.get("_scheduler_effective_args")
    if arguments is None:
        arguments = shlex.split(str(task.get("script_args") or ""), posix=os.name != "nt")
    try:
        return module._build_parser().parse_args(list(arguments))
    except SystemExit as exc:
        raise ValueError("minute reuse QMT arguments are invalid") from exc


def _validate_minute_reuse(task, *, engine, started_at, now, output):
    try:
        from server.common.minute_acquisition_reuse import replay_result

        payload = _minute_reuse_payload(task, output, 0)
        if payload is None or _fresh_receipt_window(payload, started_at=started_at, now=now) is None:
            raise ValueError("minute reuse execution window differs")
        dates = [part["trade_date"] for part in payload["partitions"]]
        if task["task_type"] not in _PUBLIC_MINUTE_TASKS:
            from tools import sync_qmt_stock_edge, sync_qmt_minute_flow_exact

            options = _minute_reuse_qmt_options(task)
            decision = datetime.fromisoformat(payload["started_at"])
            if task["task_type"] == "qmt_stock_minute_canonical":
                _, expected_dates = sync_qmt_stock_edge._sessions(engine, dataset="minute",
                    latest_session=options.latest_session, start_date=options.start_date,
                    end_date=options.end_date, now=decision)
            else:
                expected_dates = [sync_qmt_minute_flow_exact.resolve_requested_trade_date(engine,
                    trade_date=options.trade_date, latest_session=options.latest_session, now=decision)]
            if dates != expected_dates:
                raise ValueError("minute reuse target calendar differs")
        replay_result(payload, engine, now=now)
        count = sum(part["row_count"] for part in payload["partitions"])
        return SchedulerValidationResult(checked=True, ok=True,
            message=f"complete minute acquisition: {count} rows; captured sessions={len(payload['captured_sessions'])}; stored values and sources replayed")
    except Exception as exc:
        return SchedulerValidationResult(checked=True, ok=False,
            message=f"minute reuse replay failed: {type(exc).__name__}")


def _public_minute_options(task):
    from tools.crawl_minute_kline import _build_parser

    kind = _PUBLIC_MINUTE_TASKS.get(str(task.get("task_type") or ""))
    if (kind is None or str(task.get("script_path") or "").replace("\\", "/").strip()
            != "tools/crawl_minute_kline.py"):
        raise ValueError("public minute task identity differs")
    arguments = task.get("_scheduler_effective_args")
    if arguments is None:
        arguments = shlex.split(str(task.get("script_args") or ""), posix=os.name != "nt")
    try:
        options = _build_parser().parse_args(list(arguments))
    except SystemExit as exc:
        raise ValueError("public minute arguments are invalid") from exc
    if options.type != kind:
        raise ValueError("public minute task dataset differs")
    return options


def _is_imported_public_stock_minute(task):
    return (
        str(task.get("task_type") or "") == "stock_minute"
        and str(task.get("script_path") or "").replace("\\", "/").strip()
        == "tools/crawl_minute_kline.py"
    )


def _public_stock_minute_payload(task, output, return_code):
    if not _is_imported_public_stock_minute(task) or return_code != 0:
        return None
    payload = _single_nested_machine_payload(
        output,
        schema=_PUBLIC_STOCK_MINUTE_SCHEMA,
    )
    if payload is None:
        return None
    options = _public_minute_options(task)
    target = (
        task.get("_scheduler_target_trade_date")
        or payload.get("trade_date")
    )
    expected = payload.get("expected_codes")
    tradable = payload.get("tradable_codes")
    no_trade = payload.get("no_trade_count")
    complete = payload.get("complete_codes")
    failed = payload.get("failed_codes")
    row_count = payload.get("row_count")
    written = payload.get("written_rows")
    readback_rows = payload.get("readback_rows")
    readback_codes = payload.get("readback_codes")
    source_counts = payload.get("source_counts")
    no_trade_codes = payload.get("no_trade_codes")
    if (
        payload.get("status") != "PASS"
        or payload.get("trade_date") != target
        or payload.get("minutes_per_code") != 238
        or type(expected) is not int
        or type(tradable) is not int
        or type(no_trade) is not int
        or type(complete) is not int
        or type(failed) is not int
        or not (0 < tradable <= expected <= 10000)
        or no_trade < 0
        or complete < 0
        or failed < 0
        or tradable + no_trade != expected
        or complete + failed != tradable
        or type(row_count) is not int
        or row_count != complete * 238
        or written != row_count
        or readback_rows != row_count
        or readback_codes != complete
        or payload.get("content_sha256")
        != payload.get("readback_sha256")
        or _is_hex(payload.get("receipt_id"), 64) is False
        or not isinstance(no_trade_codes, list)
        or len(no_trade_codes) != no_trade
        or no_trade_codes != sorted(set(no_trade_codes))
        or any(
            not isinstance(code, str)
            or len(code) != 6
            or not code.isdigit()
            for code in no_trade_codes
        )
        or not isinstance(source_counts, dict)
        or not source_counts
        or not set(source_counts) <= _PUBLIC_MINUTE_SOURCE_NAMES
        or any(type(value) is not int or value <= 0 for value in source_counts.values())
        or sum(source_counts.values()) != row_count
    ):
        raise ValueError("public stock minute receipt differs")
    coverage = float(payload.get("coverage") or 0.0)
    minimum = float(payload.get("minimum_coverage") or 0.0)
    if (
        not math.isfinite(coverage)
        or not math.isfinite(minimum)
        or options.trade_date != target
        or abs(
            coverage - (complete + no_trade) / expected
        )
        > 1e-8
        or coverage < max(options.min_coverage, minimum)
        or payload.get("acquisition_status")
        != ("COMPLETE" if failed == 0 else "PARTIAL")
    ):
        raise ValueError("public stock minute coverage differs")
    return payload


def _public_minute_output_status(task, output, return_code):
    if _is_imported_public_stock_minute(task):
        try:
            options = _public_minute_options(task)
            result = _collector_machine_payload(output)
            if (
                return_code == 0
                and result is not None
                and result.get("status") == "skipped"
                and options.skip_closed
                and options.trade_date is None
                and result.get("reason") == "market_closed"
                and set(result) == {"status", "reason", "now"}
            ):
                datetime.strptime(result["now"], "%Y-%m-%d %H:%M:%S")
                return "skipped"
            payload = _public_stock_minute_payload(
                task,
                output,
                return_code,
            )
            if payload is None:
                return "failed"
            return (
                "success"
                if payload.get("acquisition_status") == "COMPLETE"
                else "degraded"
            )
        except (KeyError, TypeError, ValueError, OverflowError):
            return "failed"
    try:
        from tools.crawl_minute_kline import validate_result

        options = _public_minute_options(task)
        result = _collector_machine_payload(output)
        if return_code != 0 or result is None:
            raise ValueError("public minute result is missing")
        if result.get("status") == "skipped":
            if (not options.skip_closed or options.trade_date is not None
                    or result.get("reason") != "market_closed"
                    or set(result) != {"status", "reason", "now"}):
                raise ValueError("public minute skip is invalid")
            datetime.strptime(result["now"], "%Y-%m-%d %H:%M:%S")
            return "skipped"
        disposition = validate_result(dict(result))
        started = datetime.fromisoformat(result["started_at"])
        if (result["dataset"] != options.type or result["min_coverage"] != options.min_coverage
                or result["requested_limit"] != options.limit
                or result["requested_trade_date"] != options.trade_date
                or result["trade_date"] != (options.trade_date or started.date().isoformat())):
            raise ValueError("public minute request differs")
        for key, private in (("build_sha", "_scheduler_expected_build_sha"),
                             ("run_uid", "_scheduler_history_run_uid")):
            if task.get(private) and result[key] != task[private]:
                raise ValueError("public minute execution identity differs")
        return disposition
    except (ImportError, KeyError, TypeError, ValueError, OverflowError):
        return "failed"


def _validate_public_minute_result(task, *, engine, started_at, now, output):
    if _is_imported_public_stock_minute(task):
        try:
            payload = _public_stock_minute_payload(task, output, 0)
            target = payload["trade_date"]
            source_counts = payload["source_counts"]
            source_tokens = {
                f"source_{index}": source
                for index, source in enumerate(sorted(source_counts))
            }
            with engine.connect() as connection:
                actual = connection.execute(
                    text(
                        "SELECT COUNT(*) AS row_count,"
                        "COUNT(DISTINCT stock_code) AS code_count,"
                        "MIN(trade_time) AS first_trade_time,"
                        "MAX(trade_time) AS last_trade_time "
                        "FROM sm_stock_minute "
                        "WHERE trade_date=:target "
                        "AND data_source IN ("
                        + ",".join(f":{name}" for name in source_tokens)
                        + ")"
                    ),
                    {"target": target, **source_tokens},
                ).mappings().one()
                persisted_counts = {
                    str(row["data_source"]): int(row["row_count"])
                    for row in connection.execute(
                        text(
                            "SELECT data_source, COUNT(*) AS row_count "
                            "FROM sm_stock_minute "
                            "WHERE trade_date=:target "
                            "AND data_source IN ("
                            + ",".join(f":{name}" for name in source_tokens)
                            + ") GROUP BY data_source"
                        ),
                        {"target": target, **source_tokens},
                    ).mappings()
                }
                receipt = connection.execute(
                    text(
                        "SELECT trade_date, expected_count, observed_count, "
                        "row_count, source_provider, quality_status "
                        "FROM st_qmt_minute_sync_receipt_v2 "
                        "WHERE receipt_id=:receipt_id"
                    ),
                    {"receipt_id": payload["receipt_id"]},
                ).mappings().one_or_none()
            expected_first = datetime.fromisoformat(f"{target} 09:31:00")
            expected_last = datetime.fromisoformat(f"{target} 15:00:00")
            if (
                int(actual["row_count"] or 0) != payload["row_count"]
                or int(actual["code_count"] or 0)
                != payload["complete_codes"]
                or actual["first_trade_time"] != expected_first
                or actual["last_trade_time"] != expected_last
                or persisted_counts != source_counts
                or receipt is None
                or str(receipt["trade_date"]) != target
                or int(receipt["expected_count"] or 0)
                != payload["tradable_codes"]
                or int(receipt["observed_count"] or 0)
                != payload["complete_codes"]
                or int(receipt["row_count"] or 0) != payload["row_count"]
                or receipt["quality_status"] != "PASS"
                or receipt["source_provider"]
                != (
                    "sina_public_1m+tencent_minute_verified"
                    if "tencent_minute_verified" in source_counts
                    else "sina_public_1m"
                )
            ):
                raise ValueError("public stock minute database readback differs")
            return SchedulerValidationResult(
                checked=True,
                ok=True,
                message=(
                    "public stock minute receipt and persisted partition "
                    f"verified: date={target} rows={payload['row_count']} "
                    f"codes={payload['complete_codes']} "
                    f"no_trade={payload['no_trade_count']} "
                    f"status={payload['acquisition_status']}"
                ),
            )
        except Exception as exc:
            return SchedulerValidationResult(
                checked=True,
                ok=False,
                message=(
                    "public stock minute validation failed: "
                    + type(exc).__name__
                ),
            )
    try:
        from tools.crawl_minute_kline import replay_result

        if _public_minute_output_status(task, output, 0) not in {"success", "degraded"}:
            raise ValueError("public minute result is invalid")
        result = dict(_collector_machine_payload(output))
        disposition = replay_result(result, engine, started_at=started_at, now=now)
        return SchedulerValidationResult(
            checked=True, ok=True,
            message=f"public minute {disposition}: {result['collected_count']}/{result['expected_count']} collected; "
                    f"{result['no_trade_count']} native no-trade; {result['missing_count']} missing; exact values replayed",
        )
    except Exception as exc:
        return SchedulerValidationResult(
            checked=True, ok=False,
            message=f"public minute replay failed: {type(exc).__name__}",
        )


def _intraday_flow_output_status(
    task: Mapping[str, Any], output: str | None, return_code: int | None,
) -> str:
    payload = _collector_machine_payload(output)
    if (
        str(task.get("script_path") or "").replace("\\", "/").strip()
        != "tools/crawl_intraday_capital_flow_fast.py"
        or return_code != 0
        or payload is None
        or payload.get("schema") != "probiga.intraday-capital-flow-result.v1"
        or payload.get("status") != "written"
    ):
        return "failed"
    counts = {
        key: payload.get(key)
        for key in ("expected_codes", "selected_codes", "written_rows", "active_codes", "extra_codes")
    }
    if any(type(value) is not int or value < 0 for value in counts.values()):
        return "failed"
    expected, selected = counts["expected_codes"], counts["selected_codes"]
    missing = payload.get("missing_codes")
    coverage, minimum = payload.get("coverage"), payload.get("min_coverage")
    try:
        trade_time = datetime.strptime(str(payload["trade_time"]), "%Y-%m-%d %H:%M")
        captured = datetime.strptime(str(payload["catalog_captured_at"]), "%Y-%m-%d %H:%M:%S")
    except (KeyError, TypeError, ValueError):
        return "failed"
    valid = bool(
        0 < selected <= expected <= 10000
        and 0 < counts["active_codes"] <= expected
        and expected <= counts["active_codes"] + counts["extra_codes"]
        and counts["written_rows"] == selected
        and isinstance(missing, list)
        and all(isinstance(code, str) and re.fullmatch(r"[0-9]{6}", code) for code in missing)
        and missing == sorted(set(missing))
        and len(missing) == expected - selected
        and type(coverage) in (int, float)
        and type(minimum) in (int, float)
        and 0.98 <= minimum <= coverage <= 1.0
        and abs(coverage - selected / expected) < 1e-12
        and payload.get("acquisition_status") == ("PARTIAL" if missing else "COMPLETE")
        and isinstance(payload.get("catalog_batch_id"), str)
        and 0 < len(payload["catalog_batch_id"].strip()) <= 64
        and _is_hex(payload.get("catalog_manifest_hash"), 64)
        and captured < trade_time + timedelta(minutes=1)
    )
    return ("degraded" if missing else "success") if valid else "failed"


def _validate_intraday_flow_result(
    task: Mapping[str, Any], *, engine: Engine, started_at: datetime,
    now: datetime, output: str | None,
) -> SchedulerValidationResult:
    """Read back the exact catalog and minute partition, including partial writes."""
    try:
        if _intraday_flow_output_status(task, output, 0) not in {"success", "degraded"}:
            raise ValueError("machine result is invalid")
        payload = _collector_machine_payload(output)
        trade_time = datetime.strptime(payload["trade_time"], "%Y-%m-%d %H:%M")
        if not started_at.replace(second=0, microsecond=0) <= trade_time <= now:
            raise ValueError("minute is outside this execution")
        # Reuse the collector's argument parser and code normalization so explicit
        # extras have one permanent meaning at collection and validation.
        from tools.crawl_intraday_capital_flow_fast import _build_parser, parse_extra_codes

        args = task.get("_scheduler_effective_args")
        if args is None:
            args = shlex.split(str(task.get("script_args") or ""), posix=os.name != "nt")
        try:
            options = _build_parser().parse_args(list(args))
        except SystemExit as exc:
            raise ValueError("collector arguments are invalid") from exc
        if options.dry_run or float(options.min_coverage) != payload["min_coverage"]:
            raise ValueError("collection mode or coverage gate differs")
        catalog, codes = load_target_stock_catalog(
            engine, target_date=trade_time.date().isoformat(),
            decision_known_at=now, batch_id=payload["catalog_batch_id"],
        )
        extras = parse_extra_codes(options.extra_code)
        expected = set(codes) | extras
        missing = set(payload["missing_codes"])
        if (
            catalog.batch_id != payload["catalog_batch_id"]
            or catalog.manifest_hash != payload["catalog_manifest_hash"]
            or catalog.captured_at != payload["catalog_captured_at"]
            or len(set(codes)) != payload["active_codes"]
            or len(extras) != payload["extra_codes"]
            or len(expected) != payload["expected_codes"]
            or not missing <= expected
        ):
            raise ValueError("catalog or target universe differs")
        query = text(
            "SELECT stock_code, source_time, received_at, etl_sync_at, data_source "
            "FROM sm_stock_capital_flow_min "
            "WHERE trade_date = :trade_date "
            "AND trade_time >= :minute_start AND trade_time < :minute_end "
            "LIMIT :row_limit"
        )
        with routed_read_engine(query, engine).connect() as connection:
            rows = connection.execute(query, {
                "minute_start": trade_time,
                "minute_end": trade_time + timedelta(minutes=1),
                "trade_date": trade_time.date().isoformat(),
                "row_limit": len(expected) + 1,
            }).mappings().all()
        if (
            len(rows) != payload["written_rows"]
            or {str(row["stock_code"]) for row in rows} != expected - missing
        ):
            raise ValueError("persisted minute code set differs")
        for row in rows:
            source = datetime.fromisoformat(str(row["source_time"]))
            received = datetime.fromisoformat(str(row["received_at"]))
            synced = datetime.fromisoformat(str(row["etl_sync_at"]))
            if (
                row["data_source"] != "east_push2delay"
                or source.date() != trade_time.date()
                or not 0 <= (received - source).total_seconds() <= 180
                or not started_at - timedelta(seconds=1) <= received <= now
                or synced != received
            ):
                raise ValueError("persisted minute freshness or source differs")
        return SchedulerValidationResult(
            checked=True, ok=True,
            message=f"intraday capital flow verified: {len(rows)}/{len(expected)} codes",
        )
    except Exception as exc:
        return SchedulerValidationResult(
            checked=True, ok=False,
            message=f"intraday capital flow validation failed: {type(exc).__name__}",
        )


def _etf_forward_output_status(
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _etf_forward_payload(output)
    if payload is None or return_code is None:
        return "failed"
    if int(return_code) != 0 or payload.get("status") != "PASS":
        # QMT data availability can recover after the strategy/client is
        # refreshed. Keep a same-day retry eligible instead of terminally
        # suppressing the forward-data task.
        return "failed"
    try:
        trade_date = date.fromisoformat(str(payload.get("trade_date") or ""))
        market = payload["market_data"]
        forward = payload["forward_ledger"]
        groups = market["groups"]
        database = market["database"]
        universe = market["universe"]
        identity = market["source_identity"]
        expected_build = str(os.environ.get("PROBIGA_BUILD_COMMIT_SHA") or "").lower()
        universe_hash = str(universe["code_set_hash"])
        group_hashes = database["group_hashes"]
    except (KeyError, TypeError, ValueError):
        return "failed"
    forward_status = str(forward.get("status") or "")
    forward_passed = (
        forward_status == "PASS"
        and forward.get("data_date") == trade_date.isoformat()
        and forward.get("write_status") in {"CREATED", "ALREADY_RECORDED"}
    )
    forward_historical_skip = (
        forward_status == "NOT_RUN_HISTORICAL_BACKFILL_PROHIBITED"
        and forward.get("data_date") == trade_date.isoformat()
        and not any(
            key in forward
            for key in (
                "write_status",
                "strategy_version",
                "config_hash",
                "input_hash",
                "signal_type",
            )
        )
    )
    if (
        trade_date.isoformat() != str(payload.get("trade_date"))
        or payload.get("provider") != "gj_big_qmt_inner"
        or payload.get("executor_owner") != "qmt_windows_edge"
        or payload.get("automatic_order_submission") is not False
        or market.get("status") != "PASS"
        or market.get("trade_date") != trade_date.isoformat()
        or int(universe.get("count") or 0) != 14
        or not _is_hex(universe_hash, 64)
        or int(database.get("row_count") or 0) != 28
        or not _is_hex(database.get("row_hash"), 64)
        or not _is_hex(expected_build, 40)
        or expected_build == "0" * 40
        or not (
            identity.get("strategy_build_sha") == expected_build
            or (
                identity.get("compatible_app_build_sha") == expected_build
                and identity.get("strategy_compatibility_status") == "CONTENT_COMPATIBLE"
                and _is_hex(identity.get("strategy_build_sha"), 40)
                and identity.get("strategy_build_sha") != "0" * 40
                and _is_hex(identity.get("strategy_git_blob"), 40)
                and all(_is_hex(identity.get(field), 64) for field in (
                    "strategy_source_sha256", "strategy_artifact_sha256",
                    "strategy_loaded_identity_sha256",
                ))
            )
        )
        or identity.get("strategy_identity_frozen") is not True
        or not (forward_passed or forward_historical_skip)
        or payload.get("automatic_order_submission") is not False
        or not _receipt_id_is_valid(payload)
    ):
        return "failed"
    for dividend_type, adjust_type in (("none", 0), ("front", 1)):
        group = groups.get(dividend_type)
        if (
            not isinstance(group, Mapping)
            or group.get("adjust_type") != adjust_type
            or int(group.get("requested_code_count") or 0) != 14
            or int(group.get("responded_code_count") or 0) != 14
            or group.get("requested_code_set_hash") != universe_hash
            or group.get("responded_code_set_hash") != universe_hash
            or not _is_hex(group.get("source_row_hash"), 64)
            or not str(group.get("request_id") or "")
            or not _is_hex(group_hashes.get(dividend_type), 64)
        ):
            return "failed"
    return "success"


def _dividend_eastmoney_output_status(
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _dividend_eastmoney_payload(output)
    if payload is None or return_code is None:
        return "failed"
    if int(return_code) != 0 or payload.get("status") != "PASS":
        # Provider/coverage blocks are transient acquisition failures. The
        # cron retry window must remain open until an exact full-market batch
        # can be published.
        return "failed"
    try:
        from biz.stock_market.sync_dividend_eastmoney import SOURCE_IDENTITY, validate_receipt_source_proof
        validate_receipt_source_proof(payload)
        sync_date = date.fromisoformat(str(payload.get("sync_date") or ""))
        collection = payload["collection"]
        catalog = payload["catalog"]
        database = payload["database"]
        identity = payload["source_identity"]
        requested = int(collection["requested_code_count"])
        responded = int(collection["responded_code_count"])
        failures = int(collection["failure_count"])
        nonempty = int(collection["nonempty_code_count"])
        authoritative_empty = int(collection["authoritative_empty_code_count"])
        ratio = float(collection["nonempty_code_ratio"])
        row_count = int(collection["row_count"])
    except (KeyError, TypeError, ValueError, OverflowError, RuntimeError):
        return "failed"
    requested_hash = collection.get("requested_code_set_hash")
    if (
        sync_date.isoformat() != str(payload.get("sync_date"))
        or payload.get("provider") != "eastmoney_stock_dividend"
        or payload.get("executor_owner") != "linux_provider"
        or requested <= 0
        or responded != requested
        or failures != 0
        or nonempty < 0
        or authoritative_empty < 0
        or nonempty + authoritative_empty != requested
        or ratio < 0.2
        or row_count <= 0
        or collection.get("responded_code_set_hash") != requested_hash
        or not _is_hex(requested_hash, 64)
        or not _is_hex(collection.get("response_status_manifest_hash"), 64)
        or not _is_hex(collection.get("nonempty_code_set_hash"), 64)
        or not _is_hex(
            collection.get("authoritative_empty_code_set_hash"), 64
        )
        or not _is_hex(collection.get("row_hash"), 64)
        or not str(catalog.get("batch_id") or "")
        or not _is_hex(catalog.get("manifest_hash"), 64)
        or not _is_hex(catalog.get("member_set_hash"), 64)
        or not str(catalog.get("captured_at") or "")
        or catalog.get("target_code_set_hash") != requested_hash
        or int(database.get("row_count") or 0) != row_count
        or database.get("row_hash") != collection.get("row_hash")
        or int(database.get("scope_code_count") or 0) != requested
        or database.get("scope_code_set_hash") != requested_hash
        or identity != SOURCE_IDENTITY
        or abs(ratio - nonempty / requested) > 1e-12
        or not _receipt_id_is_valid(payload)
    ):
        return "failed"
    return "success"


def _notice_eastmoney_output_status(
    task: Mapping[str, Any],
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    return _notice_eastmoney_receipt_status(
        task, _notice_eastmoney_payload(output), return_code=return_code,
    )


def _notice_eastmoney_receipt_status(
    task: Mapping[str, Any], payload: Mapping[str, Any] | None,
    *, return_code: int | None,
) -> str:
    if payload is None or return_code is None:
        return "failed"
    try:
        raw_counts = {
            key: payload[key]
            for key in (
                "requested_code_count",
                "succeeded_code_count",
                "nonempty_code_count",
                "authoritative_empty_code_count",
                "failed_code_count",
                "pagination_exhausted_code_count",
                "written_notice_count",
                "replaced_existing_notice_count",
            )
        }
        requested = int(raw_counts["requested_code_count"])
        succeeded = int(raw_counts["succeeded_code_count"])
        nonempty = int(raw_counts["nonempty_code_count"])
        authoritative_empty = int(
            raw_counts["authoritative_empty_code_count"]
        )
        failed = int(raw_counts["failed_code_count"])
        exhausted = int(raw_counts["pagination_exhausted_code_count"])
        written = int(raw_counts["written_notice_count"])
        replaced = int(raw_counts["replaced_existing_notice_count"])
        request_coverage = float(payload["request_coverage"])
        row_coverage = float(payload["row_coverage"])
        minimum_request_coverage = float(
            payload["minimum_request_coverage"]
        )
        minimum_row_coverage = float(payload["minimum_row_coverage"])
        started_at = _machine_timestamp(payload.get("started_at"))
        finished_at = _machine_timestamp(payload.get("finished_at"))
        request_window_start = date.fromisoformat(
            str(payload["request_window_start"])
        )
        request_window_end = date.fromisoformat(
            str(payload["request_window_end"])
        )
        scheduler_target_raw = str(
            task.get("_scheduler_target_trade_date") or ""
        ).strip()
        receipt_target_raw = str(
            payload.get("target_trade_date") or ""
        ).strip()
        target_raw = scheduler_target_raw or receipt_target_raw
        target_trade_date = (
            date.fromisoformat(target_raw)
            if target_raw
            else started_at.date() if started_at is not None else None
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        return "failed"
    hashes = (
        payload.get("requested_code_set_hash"),
        payload.get("succeeded_code_set_hash"),
        payload.get("nonempty_code_set_hash"),
        payload.get("authoritative_empty_code_set_hash"),
        payload.get("failed_code_set_hash"),
        payload.get("pagination_exhausted_code_set_hash"),
    )
    expected_empty_hash = _notice_code_set_hash([])
    exact_row_coverage = (
        float(nonempty) / float(requested) if requested > 0 else 0.0
    )
    valid = bool(
        int(return_code) == 0
        and payload.get("status") == "PASS"
        and not any(isinstance(value, bool) for value in raw_counts.values())
        and _is_hex(payload.get("receipt_id"), 32)
        and requested > 0
        and succeeded == requested
        and failed == 0
        and exhausted == requested
        and nonempty >= 0
        and authoritative_empty >= 0
        and nonempty + authoritative_empty == requested
        and written >= nonempty
        and replaced >= 0
        and request_coverage == 1.0
        and abs(row_coverage - exact_row_coverage) <= 1e-12
        and minimum_request_coverage == 1.0
        and minimum_row_coverage == 0.0
        and payload.get("succeeded_code_set_hash")
        == payload.get("requested_code_set_hash")
        and payload.get("failed_code_set_hash") == expected_empty_hash
        and payload.get("pagination_exhausted_code_set_hash")
        == payload.get("requested_code_set_hash")
        and all(_is_hex(value, 64) for value in hashes)
        and payload.get("failure_sample") == []
        and payload.get("pagination_evidence")
        == "eastmoney_exact_stock_total_hits_v1"
        and payload.get("empty_result_evidence")
        == "eastmoney_exact_stock_total_hits_v1"
        and payload.get("sync_mode") == "incremental"
        and payload.get("request_scope_evidence")
        == "eastmoney_stock_date_window_v1"
        and request_window_start <= request_window_end
        and started_at is not None
        and finished_at is not None
        and started_at <= finished_at
        and target_trade_date is not None
        and (
            not scheduler_target_raw
            or date.fromisoformat(scheduler_target_raw).isoformat()
            == scheduler_target_raw
        )
        and (
            not receipt_target_raw
            or date.fromisoformat(receipt_target_raw).isoformat()
            == receipt_target_raw
        )
        and (
            not scheduler_target_raw
            or not receipt_target_raw
            or scheduler_target_raw == receipt_target_raw
        )
        and request_window_start
        == target_trade_date - timedelta(days=45)
        and request_window_end
        == target_trade_date + timedelta(days=1)
        and _is_hex(payload.get("source_manifest_sha256"), 64)
        and _is_hex(payload.get("persisted_manifest_sha256"), 64)
        and _is_hex(payload.get("batch_id"), 64)
        and not isinstance(payload.get("association_validated"), bool)
        and payload.get("association_validated") == 1
        and payload.get("data_source") == _NOTICE_PROVIDER_ID
        and payload.get("data_version") == _NOTICE_DATA_VERSION
        and payload.get("quality_status") == _NOTICE_QUALITY_STATUS
        and payload.get("permission_status") == _NOTICE_PERMISSION_STATUS
        and _result_sha256_is_valid(payload)
    )
    return "success" if valid else "failed"


def _validated_notice_history_repair_payload(
    output: str | None,
) -> Mapping[str, Any] | None:
    payload = _notice_history_repair_payload(output)
    if payload is None:
        return None
    count_keys = (
        "requested_code_count",
        "completed_code_count",
        "remaining_code_count",
        "processed_code_count_this_run",
    )
    try:
        raw_counts = {key: payload[key] for key in count_keys}
        counts = {key: int(value) for key, value in raw_counts.items()}
        ledger_generation = int(payload.get("ledger_generation"))
        inherited_entry_count = int(payload.get("inherited_entry_count"))
        started_at = _machine_timestamp(payload.get("started_at"))
        finished_at = _machine_timestamp(payload.get("finished_at"))
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    requested = counts["requested_code_count"]
    completed = counts["completed_code_count"]
    remaining = counts["remaining_code_count"]
    processed = counts["processed_code_count_this_run"]
    retryable = payload.get("retryable")
    common_valid = bool(
        not any(isinstance(value, bool) for value in raw_counts.values())
        and payload.get("task_type") == _NOTICE_HISTORY_TASK_TYPE
        and payload.get("dataset") == _NOTICE_HISTORY_DATASET
        and payload.get("executor_owner") == "linux_provider"
        and payload.get("provider") == _NOTICE_PROVIDER_ID
        and isinstance(retryable, bool)
        and _is_hex(payload.get("receipt_id"), 32)
        and requested >= 0
        and 0 <= completed <= requested
        and remaining == requested - completed
        and 0 <= processed <= requested
        and ledger_generation >= 0
        and 0 <= inherited_entry_count <= completed
        and _is_hex(payload.get("requested_code_set_hash"), 64)
        and _is_hex(payload.get("ordered_code_sha256"), 64)
        and _is_hex(payload.get("completed_code_set_hash"), 64)
        and payload.get("ledger_schema") == _NOTICE_HISTORY_LEDGER_SCHEMA
        and payload.get("pagination_evidence")
        == _NOTICE_HISTORY_PAGINATION_EVIDENCE
        and payload.get("replacement_scope")
        == _NOTICE_HISTORY_REPLACEMENT_SCOPE
        and payload.get("universe_evidence")
        == _NOTICE_HISTORY_UNIVERSE_EVIDENCE
        and started_at is not None
        and finished_at is not None
        and started_at <= finished_at
        and _result_sha256_is_valid(payload)
    )
    return payload if common_valid else None


def notice_history_repair_progress_receipt(
    output: str | None, *, return_code: int | None,
) -> Mapping[str, Any] | None:
    """Recognize productive continuation without granting terminal success."""
    payload = _validated_notice_history_repair_payload(output)
    if payload is None or return_code != 2:
        return None
    generation = int(payload["ledger_generation"])
    inherited = int(payload["inherited_entry_count"])
    if not (
        payload.get("status") == "PROGRESS"
        and _is_hex(payload.get("scheduler_run_uid"), 32)
        and all(type(payload.get(key)) is int for key in (
            "requested_code_count", "completed_code_count", "remaining_code_count",
            "processed_code_count_this_run", "ledger_generation", "inherited_entry_count",
        ))
        and payload.get("retryable") is True
        and payload.get("ledger_status") == "PROGRESS"
        and 0 < int(payload["processed_code_count_this_run"])
        <= int(payload["completed_code_count"]) < int(payload["requested_code_count"])
        and int(payload["remaining_code_count"]) > 0
        and generation >= 1
        and (
            generation == 1 and not payload.get("parent_ledger_sha256") and inherited == 0
            or generation > 1 and _is_hex(payload.get("parent_ledger_sha256"), 64)
            and inherited > 0
        )
        and all(_is_hex(payload.get(key), 64) for key in (
            "batch_id", "ledger_sha256", "evidence_chain_sha256",
        ))
        and not any(payload.get(key) for key in ("failed_code", "failure_type", "error"))
    ):
        return None
    return payload


def _notice_history_repair_output_status(
    output: str | None, *, return_code: int | None,
) -> str:
    payload = _validated_notice_history_repair_payload(output)
    if payload is None or return_code is None:
        return "failed"
    requested = int(payload["requested_code_count"])
    completed = int(payload["completed_code_count"])
    remaining = int(payload["remaining_code_count"])
    ledger_generation = int(payload["ledger_generation"])
    inherited_entry_count = int(payload["inherited_entry_count"])
    status = str(payload.get("status") or "")
    retryable = payload.get("retryable")
    ledger_status = str(payload.get("ledger_status") or "")
    failed_code = str(payload.get("failed_code") or "")
    failure_type = str(payload.get("failure_type") or "")
    has_ledger_proof = bool(
        _is_hex(payload.get("batch_id"), 64)
        and _is_hex(payload.get("ledger_sha256"), 64)
        and _is_hex(payload.get("evidence_chain_sha256"), 64)
    )
    if status == "PASS":
        valid = bool(
            int(return_code) == 0
            and retryable is False
            and requested > 0
            and completed == requested
            and remaining == 0
            and ledger_status == "COMPLETE"
            and ledger_generation >= 1
            and (
                ledger_generation == 1
                and payload.get("parent_ledger_sha256") in {None, ""}
                and inherited_entry_count == 0
                or ledger_generation > 1
                and _is_hex(payload.get("parent_ledger_sha256"), 64)
                and inherited_entry_count > 0
            )
            and has_ledger_proof
            and not failed_code
            and not failure_type
            and not str(payload.get("error") or "")
        )
        return "success" if valid else "failed"
    if status == "PROGRESS":
        # Incomplete shards are an expected, retryable non-success.  They must
        # never create a terminal success row or bypass the PASS postvalidator.
        return "failed"
    if status != "DATA_BLOCKED" or int(return_code) != 2:
        return "failed"
    available_failure = bool(
        requested > 0
        and completed < requested
        and remaining > 0
        and ledger_status == "PROGRESS"
        and has_ledger_proof
        and re.fullmatch(r"\d{6}", failed_code) is not None
        and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.]{0,127}", failure_type)
        is not None
    )
    unavailable_failure = bool(
        ledger_status == "UNAVAILABLE"
        and ledger_generation == 0
        and inherited_entry_count == 0
        and payload.get("parent_ledger_sha256") in {None, ""}
        and not str(payload.get("batch_id") or "")
        and not str(payload.get("ledger_sha256") or "")
        and not str(payload.get("evidence_chain_sha256") or "")
        and not failed_code
        and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.]{0,127}", failure_type)
        is not None
        and str(payload.get("error") or "").strip()
    )
    if not (available_failure or unavailable_failure):
        return "failed"
    return "failed" if retryable is True else "blocked"


def _sim_trade_output_status(
    task_type: str,
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _sim_trade_payload(output)
    if payload is None or return_code is None:
        return "failed"
    expected_mode = (
        "prepare_signals"
        if task_type == "sim_trade_signal_prepare"
        else "tick"
    )
    try:
        raw_counts = {
            key: payload[key]
            for key in (
                "recommendation_count",
                "total_recommendations",
                "recommendation_code_count",
                "strategy_count",
                "signal_count",
                "allowed_count",
                "rejected_count",
                "signal_identity_count",
                "buy_order_count",
                "buy_fill_count",
                "sell_fill_count",
            )
        }
        trade_date_raw = str(payload["trade_date"])
        parsed_trade_date = date.fromisoformat(trade_date_raw)
        started_at = _machine_timestamp(payload.get("started_at"))
        finished_at = _machine_timestamp(payload.get("finished_at"))
        counts = {
            key: int(value) for key, value in raw_counts.items()
        }
    except (KeyError, TypeError, ValueError, OverflowError):
        return "failed"
    if (
        parsed_trade_date.isoformat() != trade_date_raw
        or payload.get("task_mode") != expected_mode
        or not _is_hex(payload.get("receipt_id"), 32)
        or not _result_sha256_is_valid(payload)
        or started_at is None
        or finished_at is None
        or started_at > finished_at
        or any(isinstance(value, bool) for value in raw_counts.values())
        or any(value < 0 for value in counts.values())
        or not _is_hex(payload.get("recommendation_code_set_hash"), 64)
        or not _is_hex(payload.get("signal_identity_hash"), 64)
    ):
        return "failed"

    status = str(payload.get("status") or "").upper()
    if status == "SKIPPED":
        return "success" if int(return_code) == 0 else "failed"
    if status != "PASS" or int(return_code) != 0:
        # Signal preparation failures must remain retryable within the same
        # morning instead of being persisted as a terminal capability block.
        return "failed"
    if expected_mode == "tick":
        return "success"

    signal_date_raw = str(payload.get("signal_date") or "")
    try:
        parsed_signal_date = date.fromisoformat(signal_date_raw)
    except ValueError:
        return "failed"
    expected_decisions = (
        counts["total_recommendations"] * counts["strategy_count"]
    )
    valid_prepare = bool(
        parsed_signal_date.isoformat() == signal_date_raw
        and counts["recommendation_count"]
        == counts["total_recommendations"]
        == counts["recommendation_code_count"]
        and counts["recommendation_count"] > 0
        and counts["strategy_count"] > 0
        and counts["allowed_count"] + counts["rejected_count"]
        == expected_decisions
        and counts["signal_count"]
        == counts["signal_identity_count"]
        == counts["allowed_count"]
    )
    return "success" if valid_prepare else "failed"


_EASTMONEY_CONCEPT_TASK_DATASETS = {
    "eastmoney_concept_current": "current",
    "eastmoney_concept_kline": "kline",
    "eastmoney_concept_minute": "minute",
}


def _canonical_mapping_hash(value: Any) -> str:
    payload = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _eastmoney_concept_market_output_status(
    task_type: str,
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _eastmoney_concept_market_payload(output)
    dataset = _EASTMONEY_CONCEPT_TASK_DATASETS.get(task_type)
    if payload is None or dataset is None or return_code is None:
        return "failed"
    try:
        target = date.fromisoformat(str(payload["target_trade_date"]))
        range_start = date.fromisoformat(str(payload["range_start"]))
        range_end = date.fromisoformat(str(payload["range_end"]))
        directory_count = int(payload["directory_count"])
        open_date_count = int(payload["open_date_count"])
        started_at = _shanghai_machine_timestamp(payload.get("started_at"))
        finished_at = _shanghai_machine_timestamp(payload.get("finished_at"))
        directory = payload["directory"]
        first_source_time = _shanghai_machine_timestamp(
            directory["first_source_time"]
        )
        last_source_time = _shanghai_machine_timestamp(
            directory["last_source_time"]
        )
        dataset_result = payload["dataset_results"][dataset]
        database = payload["db_metrics"][dataset]
        row_count = int(dataset_result["row_count"])
        code_count = int(dataset_result["code_count"])
        date_count = int(dataset_result["date_count"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return "failed"
    coverage = directory.get("session_coverage")
    eligible_count = directory_count
    eligible_hash = directory.get("code_set_sha256")
    source_first = directory.get("first_source_time")
    source_last = directory.get("last_source_time")
    if coverage is not None:
        from tools.sync_eastmoney_concept_market import DAILY_URLS

        if not isinstance(coverage, Mapping):
            return "failed"
        exclusions = coverage.get("exclusions")
        eligible_count = coverage.get("eligible_count")
        eligible_hash = coverage.get("eligible_code_set_sha256")
        source_first = coverage.get("first_eligible_source_time")
        source_last = coverage.get("last_eligible_source_time")
        eligible_first = _shanghai_machine_timestamp(source_first)
        eligible_last = _shanghai_machine_timestamp(source_last)
        if (
            dataset not in {"current", "kline"}
            or payload.get("reason") != "NATIVE_DAILY_BAR_UNAVAILABLE"
            or coverage.get("schema") != "probiga.eastmoney-concept-session-coverage.v1"
            or type(eligible_count) is not int or not 100 <= eligible_count < directory_count
            or not _is_hex(eligible_hash, 64)
            or not isinstance(exclusions, list) or len(exclusions) != directory_count - eligible_count
            or coverage.get("excluded_count") != len(exclusions)
            or first_source_time is None or first_source_time.time() != datetime.min.time()
            or eligible_first is None or eligible_last is None
            or eligible_first.date() != target or eligible_last.date() != target
            or eligible_first.hour < 15 or not eligible_first <= eligible_last == last_source_time
        ):
            return "failed"
        excluded_codes = []
        for item in exclusions:
            if not isinstance(item, Mapping):
                return "failed"
            stamp = _shanghai_machine_timestamp(item.get("source_time"))
            code = item.get("code")
            if (
                not isinstance(code, str) or re.fullmatch(r"BK\d+", code) is None
                or stamp is None or stamp.date() != target or stamp.time() != datetime.min.time()
                or item.get("reason") != "NATIVE_DAILY_BAR_UNAVAILABLE"
                or item.get("history_url") not in DAILY_URLS
                or not _is_hex(item.get("history_response_sha256"), 64)
            ):
                return "failed"
            excluded_codes.append(code)
        if len(set(excluded_codes)) != len(excluded_codes) or (
            _notice_code_set_hash(excluded_codes) != coverage.get("excluded_code_set_sha256")
        ):
            return "failed"
    expected_rows = eligible_count * (240 if dataset == "minute" else 1)
    expected_table = {
        "current": "sm_concept_east_current",
        "kline": "sm_concept_east_kline",
        "minute": "sm_concept_east_minute",
    }[dataset]
    directory_unsigned = dict(directory) if isinstance(directory, Mapping) else {}
    directory_manifest = directory_unsigned.pop("manifest_sha256", None)
    if dataset == "kline":
        from tools.sync_eastmoney_concept_market import (
            CLOSED_DAILY_FIELD_MAP, CLOSED_DAILY_SOURCE_SCHEMA,
            DIRECTORY_FILTER, DIRECTORY_URL,
        )
        source = dataset_result.get("source_evidence")
        if not isinstance(source, Mapping) or (
            dataset_result.get("source_url") != DIRECTORY_URL
            or source.get("schema") != CLOSED_DAILY_SOURCE_SCHEMA
            or source.get("source_url") != DIRECTORY_URL
            or source.get("source_filter") != DIRECTORY_FILTER
            or source.get("field_map") != CLOSED_DAILY_FIELD_MAP
            or source.get("source_date") != target.isoformat()
            or source.get("first_source_time") != source_first
            or source.get("last_source_time") != source_last
            or source.get("directory_manifest_sha256") != directory_manifest
            or not _is_hex(source.get("raw_quote_rows_sha256"), 64)
        ):
            return "failed"
    valid = bool(
        int(return_code) == 0
        and payload.get("status") == ("DEGRADED" if coverage is not None else "PASS")
        and payload.get("provider") == "eastmoney_public_market"
        and payload.get("datasets") == [dataset]
        and payload.get("requested_trade_date")
        in (None, target.isoformat())
        and payload.get("requested_start_date") is None
        and payload.get("requested_end_date") is None
        and payload.get("published") is True
        and _is_hex(payload.get("receipt_id"), 32)
        and _result_sha256_is_valid(payload)
        and started_at is not None
        and finished_at is not None
        and started_at <= finished_at
        and target == range_start == range_end
        and directory_count >= 100
        and open_date_count == 1
        and payload.get("open_dates_sha256")
        == _canonical_mapping_hash([target.isoformat()])
        and isinstance(directory, Mapping)
        and directory.get("schema")
        == "probiga.eastmoney-concept-directory.v1"
        and directory.get("provider") == "eastmoney_public_market"
        and directory.get("pagination_complete") is True
        and int(directory.get("reported_count") or 0) == directory_count
        and int(directory.get("observed_count") or 0) == directory_count
        and int(directory.get("pages_expected") or 0)
        == int(directory.get("pages_fetched") or -1)
        and directory.get("source_dates") == [target.isoformat()]
        and first_source_time is not None
        and last_source_time is not None
        and first_source_time.date() == target
        and last_source_time.date() == target
        and (coverage is not None or first_source_time.time() >= datetime.strptime(
            "15:00", "%H:%M"
        ).time())
        and first_source_time <= last_source_time
        and last_source_time <= finished_at + timedelta(minutes=5)
        and _is_hex(directory.get("code_set_sha256"), 64)
        and directory_manifest == _canonical_mapping_hash(directory_unsigned)
        and dataset_result.get("dataset") == dataset
        and dataset_result.get("table") == expected_table
        and dataset_result.get("provider") == "eastmoney_public_market"
        and code_count == eligible_count
        and date_count == 1
        and row_count == expected_rows
        and dataset_result.get("first_date") == target.isoformat()
        and dataset_result.get("last_date") == target.isoformat()
        and dataset_result.get("code_set_sha256") == eligible_hash
        and _is_hex(dataset_result.get("content_sha256"), 64)
        and int(database.get("row_count") or -1) == row_count
        and int(database.get("code_count") or -1) == code_count
        and int(database.get("date_count") or -1) == date_count
    )
    return ("degraded" if coverage is not None else "success") if valid else "failed"


def _sector_heat_east_output_status(
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    return _sector_heat_east_receipt_status(
        _sector_heat_east_payload(output), return_code=return_code,
    )


def _sector_heat_east_receipt_status(
    payload: Mapping[str, Any] | None, *, return_code: int | None,
) -> str:
    if payload is None or return_code is None:
        return "failed"
    try:
        requested = date.fromisoformat(str(payload["requested_date"]))
        data_date = date.fromisoformat(str(payload["data_date"]))
        started_at = _machine_timestamp(payload.get("started_at"))
        finished_at = _machine_timestamp(payload.get("finished_at"))
        evidence = payload["evidence"]
        counts = {
            key: int(evidence[key])
            for key in (
                "raw_count",
                "expected_l1_count",
                "expected_l2_count",
                "l1_count",
                "l2_count",
                "row_count",
            )
        }
        coverage = float(evidence["coverage"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return "failed"
    valid = bool(
        int(return_code) == 0
        and payload.get("status") == "PASS"
        and payload.get("source") == "eastmoney.push2.industry"
        and payload.get("published") is True
        and requested == data_date
        and started_at is not None
        and finished_at is not None
        and started_at <= finished_at
        and _is_hex(payload.get("receipt_id"), 64)
        and _receipt_id_is_valid(payload)
        and counts["raw_count"] >= 128
        and counts["expected_l1_count"] == counts["l1_count"] == 31
        and counts["expected_l2_count"] == counts["l2_count"] == 128
        and counts["row_count"] == 159
        and coverage == 1.0
        and _is_hex(evidence.get("row_hash"), 64)
    )
    return "success" if valid else "failed"


def _ths_hot_output_status(
    task_type: str,
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    payload = _ths_hot_payload(output)
    if payload is None or return_code is None:
        return "failed"
    try:
        from server.common.ths_hot_contract import basic_receipt_disposition

        return basic_receipt_disposition(
            payload,
            task_type=task_type,
            return_code=int(return_code),
        )
    except (ImportError, TypeError, ValueError, OverflowError):
        return "failed"


def _news_sync_output_status(
    output: str | None,
    *,
    return_code: int | None,
) -> str:
    return _news_sync_receipt_status(_news_sync_payload(output), return_code=return_code)


def _news_sync_receipt_status(
    payload: Mapping[str, Any] | None,
    *,
    return_code: int | None,
    archive_rows_by_source: dict[str, list] | None = None,
) -> str:
    if payload is None or return_code is None:
        return "failed"
    required_sources = ["cls", "eastmoney", "federal_reserve", "sina"]
    try:
        started_at = _machine_timestamp(payload.get("batch_started_at"))
        finished_at = _machine_timestamp(payload.get("batch_finished_at"))
        pages = int(payload["requested_pages"])
        evidence = payload["evidence"]
        persisted_count = int(evidence["persisted_count"])
        latest_publish = datetime.fromisoformat(
            str(evidence["latest_publish_time"])
        ).replace(tzinfo=None)
        source_results = payload["source_results"]
    except (KeyError, TypeError, ValueError, OverflowError):
        return "failed"
    if not isinstance(source_results, Mapping):
        return "failed"
    expected_sources = sorted(required_sources)
    if set(source_results) != set(expected_sources):
        return "failed"
    successful: list[str] = []
    nonempty: list[str] = []
    empty: list[str] = []
    failed: list[str] = []
    fetched_total = 0
    for source in expected_sources:
        result = source_results.get(source)
        if not isinstance(result, Mapping):
            return "failed"
        try:
            requested_pages = int(result["requested_pages"])
            fetched_count = int(result["fetched_count"])
        except (KeyError, TypeError, ValueError, OverflowError):
            return "failed"
        if requested_pages != (pages if source == "cls" else max(1, pages // 2)):
            return "failed"
        if fetched_count < 0:
            return "failed"
        status = str(result.get("status") or "")
        outcome = str(result.get("outcome") or "")
        if status == "SUCCESS":
            archive_rows = None
            if source == "federal_reserve":
                try:
                    from server.common.federal_reserve_news_coverage import (
                        validate_federal_reserve_news_coverage,
                    )

                    archive_rows = validate_federal_reserve_news_coverage(
                        result.get("archive_coverage"),
                        batch_started_at=started_at, batch_finished_at=finished_at,
                    )
                    if (
                        type(result["fetched_count"]) is not int
                        or fetched_count != len(archive_rows)
                        or result.get("health_schema") != "probiga.news-source-health.v1"
                        or result.get("max_age_seconds") != 86400
                        or (archive_rows and result.get("latest_publish_time")
                            != max(row["publish_time"] for row in archive_rows))
                    ):
                        return "failed"
                    if archive_rows_by_source is not None:
                        archive_rows_by_source[source] = archive_rows
                except (ImportError, KeyError, TypeError, ValueError, OSError, OverflowError):
                    return "failed"
            successful.append(source)
            if outcome == "NONEMPTY" and fetched_count > 0:
                try:
                    published = datetime.fromisoformat(str(result["latest_publish_time"]))
                    age = float(result["latest_age_seconds"])
                    measured_age = (started_at - published).total_seconds()
                except (KeyError, TypeError, ValueError, AttributeError):
                    return "failed"
                if (
                    result.get("health_schema") != "probiga.news-source-health.v1"
                    or result.get("max_age_seconds") != 86400
                    or not -300 <= age <= 86400
                    or abs(measured_age - age) > 1
                ):
                    return "failed"
                nonempty.append(source)
                fetched_total += fetched_count
            elif (
                outcome == "EMPTY" and source == "federal_reserve"
                and archive_rows == [] and fetched_count == 0
                and result.get("latest_publish_time") is None
                and result.get("latest_age_seconds") is None
            ):
                empty.append(source)
            else:
                return "failed"
        elif status == "FAILED" and fetched_count == 0:
            failed.append(source)
        else:
            return "failed"
    valid = bool(
        int(return_code) == (1 if failed else 0)
        and payload.get("status") == ("PARTIAL" if failed else "PASS")
        and payload.get("attempted_sources") == expected_sources
        and payload.get("successful_sources") == successful
        and payload.get("nonempty_sources") == nonempty
        and payload.get("empty_sources") == empty
        and payload.get("failed_sources") == failed
        and successful
        and nonempty
        and persisted_count == fetched_total > 0
        and pages == 2
        and payload.get("delivery_attempted") is False
        and started_at is not None
        and finished_at is not None
        and started_at <= finished_at
        and latest_publish <= finished_at + timedelta(minutes=5)
        and _is_hex(evidence.get("row_hash"), 64)
        and _is_hex(payload.get("receipt_id"), 64)
        and _receipt_id_is_valid(payload)
    )
    return ("degraded" if failed else "success") if valid else "failed"


def _validate_qmt_announcement_scheduler_receipt(
    task: Mapping[str, Any],
    payload: Mapping[str, Any],
    process_exit: int,
    *,
    started_at: datetime | None = None,
    now: datetime | None = None,
    engine: Engine | None = None,
) -> str:
    """Replay the existing capture/reconstruction receipt for its exact target."""

    from server.common.qmt_announcement_pit import validate_task_result

    if task.get("task_type") == PREMARKET_ANNOUNCEMENT_TASK_TYPE:
        from tools.sync_qmt_announcement_pit import validate_premarket_source_task_result

        target = str(task.get("_scheduler_target_trade_date") or "")
        build = str(task.get("_scheduler_expected_build_sha") or "")
        parent = None
        if engine is not None and process_exit == 0:
            from server.common.component_release import runtime_contract_build_sha
            from server.common.daily_delivery_control import load_frozen_initial_announcement_parent

            parent = load_frozen_initial_announcement_parent(
                engine, trade_date=target,
                release_id=runtime_contract_build_sha(expected_build_sha=build),
            )
            if not parent:
                raise ValueError("premarket announcement initial source is unavailable")
        return validate_premarket_source_task_result(
            dict(payload), process_exit,
            expected_trade_date=target,
            expected_source_cutoff=str(task.get("_scheduler_premarket_source_cutoff") or ""),
            expected_decision_cutoff=str(task.get("_scheduler_premarket_decision_cutoff") or ""),
            expected_scheduler_run_uid=str(task.get("_scheduler_history_run_uid") or ""),
            expected_build_sha=build, started_at=started_at, finished_at=now,
            expected_parent=parent,
        )
    release_catchup = str(task.get("_trigger_source") or "").strip() == "release_catchup"
    if not release_catchup:
        return validate_task_result(dict(payload), process_exit)
    target = _release_target_date_from_task(task)
    if target is None:
        raise ValueError("qmt_announcement_pit: release target is unavailable")
    if payload.get("mode"):
        from tools.sync_qmt_announcement_pit import validate_existing_task_result

        return validate_existing_task_result(
            dict(payload),
            process_exit,
            expected_trade_date=target.isoformat(),
            expected_scheduler_run_uid=str(task.get("_scheduler_history_run_uid") or ""),
            expected_build_sha=str(task.get("_scheduler_expected_build_sha") or ""),
        )
    disposition = validate_task_result(dict(payload), process_exit)
    if disposition != "complete":
        return disposition

    def shanghai(value: object) -> datetime:
        parsed = datetime.fromisoformat(str(value))
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
        return parsed

    cutoff = shanghai(payload.get("fact_cutoff_at"))
    received = shanghai(payload.get("received_at"))
    execution = task.get("_scheduler_execution_time")
    # Same-day post-close checkpoint resume legitimately carries an earlier
    # same-day capture received_at than this retry attempt's started_at.
    if (
        payload.get("window_end") != target.isoformat()
        or payload.get("window_start") != (target - timedelta(days=30)).isoformat()
        or cutoff.date() != target
        or cutoff.time() < DAILY_CLOSE_READY_TIME
        or received < cutoff
        or (execution and shanghai(execution).date() != target)
        or (started_at is not None and shanghai(started_at).date() != target)
        or (now is not None and received > shanghai(now))
    ):
        raise ValueError("qmt_announcement_pit: capture target or time differs")
    return disposition


def scheduler_output_status(
    task: Mapping[str, Any],
    output: str | None,
    *,
    return_code: int | None = None,
) -> str | None:
    """Map a task's machine-readable result to scheduler semantics.

    Level-1 validation returning BLOCK means the validator ran correctly but
    the capability is unavailable.  Persisting that as ``success`` hides a
    production prerequisite; treating it as ``failed`` would cause needless
    same-day retries.  ``blocked`` accurately represents both conditions.
    """
    task_type = str(task.get("task_type") or "").strip()
    if (task_type == "trading_v3_premarket_review"
            and task.get("script_path") == "tools/run_trading_v3_decision.py"):
        from server.trading_v3.premarket_deadline import SCHEMA, valid_premarket_deadline_receipt

        receipt = _single_nested_machine_payload(output, schema=SCHEMA)
        if receipt is not None:
            return "blocked" if return_code == 2 and valid_premarket_deadline_receipt(receipt) else "failed"
    if task_type == "analysis_fast" and _single_nested_machine_payload(
        output, schema="probiga.formal-initial-score-blocked.v1",
    ) and return_code != 0:
        return "blocked"
    if task_type == "strategy_external_overlay":
        from server.common.frozen_strategy_pool_work import PREMARKET_POOL_WORK_REF_SCHEMA

        if return_code == 0:
            return "success" if _single_nested_machine_payload(output, schema=PREMARKET_POOL_WORK_REF_SCHEMA) else "failed"
        blocked = _single_nested_machine_payload(output, schema="probiga.premarket-pool-skipped.v1")
        return "blocked" if blocked and blocked.get("status") == "blocked" else "failed"
    if task_type == PREMARKET_EXTERNAL_TASK_TYPE:
        receipt = _single_nested_machine_payload(output, schema=PREMARKET_EXTERNAL_SNAPSHOT_SCHEMA)
        if return_code != 0 or receipt is None or task.get("script_path") != "tools/refresh_external_market_context.py":
            return "failed"
        try:
            validate_premarket_external_market_receipt(
                receipt, expected_execution_session=task.get("_scheduler_premarket_execution_session"),
            )
        except (TypeError, ValueError, OverflowError):
            return "failed"
        return "success"
    if (task_type == "analysis_premarket_external"
            and task.get("script_path") == "tools/run_premarket_theme_forecast.py"):
        from biz.premarket.theme_forecast import PREMARKET_PUBLICATION_SCHEMA

        receipt = _single_nested_machine_payload(output, schema=PREMARKET_PUBLICATION_SCHEMA)
        return "success" if return_code == 0 and receipt and receipt.get("status") == "COMPLETE" else "failed"
    if task_type == "market_overview_daily" and task.get("_limit_ladder_only") is True:
        from server.common.market_close_ladder import CAPTURE_SCHEMA

        receipt = _single_nested_machine_payload(output, schema=CAPTURE_SCHEMA)
        return (
            "success"
            if return_code == 0 and receipt is not None and receipt.get("status") == "COMPLETE"
            else "failed"
        )
    if task_type == _FREE_INDEX_DAILY_TASK_TYPE:
        from server.common.index_daily_publication import FREE_INDEX_RESULT_SCHEMA

        payload = _single_nested_machine_payload(
            output,
            schema=FREE_INDEX_RESULT_SCHEMA,
        )
        if payload is not None:
            return (
                "success"
                if return_code == 0
                and payload.get("status") == "COMPLETE"
                and payload.get("missing_codes") == []
                and payload.get("qmt_attestation_claimed") is False
                and isinstance(payload.get("database_writes"), bool)
                else "failed"
            )
        payload = _single_nested_machine_payload(
            output, schema=_FREE_INDEX_DAILY_RESULT_SCHEMA,
        )
        return (
            "success"
            if return_code == 0
            and payload is not None
            and payload.get("status") == "COMPLETE"
            and payload.get("missing_codes") == []
            and payload.get("qmt_attestation_claimed") is False
            and payload.get("database_writes") is True
            else "failed"
        )
    if task_type == "north_flow_daily":
        from server.common.northbound_disclosure import (
            NORTHBOUND_DAILY_NET_DISCLOSURE_END,
            NORTHBOUND_DAILY_RESULT_SCHEMA,
            NORTHBOUND_NET_NOT_DISCLOSED,
        )

        receipt = _collector_machine_payload(output)
        if return_code != 0 or not receipt:
            return "failed"
        target = receipt.get("target_date")
        expected_target = task.get("_scheduler_target_trade_date")
        try:
            closed_date = date.fromisoformat(str(target)).isoformat()
        except ValueError:
            return "failed"
        return (
            "degraded"
            if task.get("script_path") == "tools/sync_north_flow_daily.py"
            and receipt.get("schema") == NORTHBOUND_DAILY_RESULT_SCHEMA
            and receipt.get("status") == "NOT_DISCLOSED"
            and receipt.get("reason_code") == NORTHBOUND_NET_NOT_DISCLOSED
            and receipt.get("database_writes") is False
            and target == closed_date >= NORTHBOUND_DAILY_NET_DISCLOSURE_END
            and (not expected_target or target == expected_target)
            else "failed"
        )
    if task_type == _FREE_STOCK_DAILY_TASK_TYPE:
        payload = _single_nested_machine_payload(
            output,
            schema=_FREE_STOCK_DAILY_RESULT_SCHEMA,
        )
        return (
            "success"
            if return_code == 0
            and payload is not None
            and payload.get("status") == "COMPLETE"
            and payload.get("qmt_attestation_claimed") is False
            and payload.get("database_writes") is True
            else "failed"
        )
    try:
        if _minute_reuse_payload(task, output, return_code) is not None:
            return "success"
    except (TypeError, ValueError, KeyError, OverflowError):
        return "failed"
    if task_type in _PUBLIC_MINUTE_TASKS:
        return _public_minute_output_status(task, output, return_code)
    if task_type in {identity[0] for identity in _COLLECTOR_SKIP_CONTRACTS}:
        collector_skip = _collector_skip_status(task, output, return_code)
        if collector_skip is not None:
            return collector_skip
    if task_type == "intraday_capital_flow_fast":
        return _intraday_flow_output_status(task, output, return_code)
    if task_type == _QMT_MEMBERSHIP_TASK_TYPE:
        try:
            release_verification = _membership_verification_requested(task)
        except (ValueError, TypeError):
            return "failed"
        payload = (
            _qmt_membership_verification_payload(output)
            if release_verification
            else _qmt_membership_publication_payload(output)
        )
        if payload is None:
            return "failed"
        if return_code is None:
            return "failed"
        try:
            from tools.sync_bigqmt_reference import (
                validate_membership_publication_receipt,
                validate_membership_verification_receipt,
            )

            disposition = (
                validate_membership_verification_receipt(
                    dict(payload),
                    int(return_code),
                )
                if release_verification
                else validate_membership_publication_receipt(
                    dict(payload),
                    int(return_code),
                )
            )
        except (ImportError, TypeError, ValueError, OverflowError):
            return "failed"
        if disposition == "blocked":
            return "blocked"
        return "success" if disposition == "complete" else "failed"
    if task_type == _CAPITAL_FLOW_BATCH_TASK_TYPE:
        payload = _capital_flow_batch_payload(output)
        if payload is None or return_code is None:
            return "failed"
        if payload.get("schema") == _DIRECT_CAPITAL_FLOW_RESULT_SCHEMA:
            build_sha = str(payload.get("build_sha") or "").strip().lower()
            expected_build = str(
                task.get("_scheduler_expected_build_sha") or ""
            ).strip().lower()
            return (
                "success"
                if int(return_code) == 0
                and _is_hex(build_sha, 40)
                and build_sha != "0" * 40
                and (not expected_build or build_sha == expected_build)
                and _direct_capital_flow_payload_is_valid(payload)
                else "failed"
            )
        try:
            target = date.fromisoformat(str(payload.get("trade_date") or ""))
            row_count = int(payload.get("row_count") or 0)
        except (TypeError, ValueError, OverflowError):
            return "failed"
        build_sha = str(payload.get("build_sha") or "").strip().lower()
        expected_build = str(
            task.get("_scheduler_expected_build_sha") or ""
        ).strip().lower()
        return (
            "success"
            if int(return_code) == 0
            and payload.get("status") == "PASS"
            and payload.get("task_type") == _CAPITAL_FLOW_BATCH_TASK_TYPE
            and payload.get("dataset") == _CAPITAL_FLOW_BATCH_DATASET
            and target.isoformat() == payload.get("trade_date")
            and payload.get("source_trade_date") == target.isoformat()
            and payload.get("source_timestamp_required") is True
            and row_count > 0
            and _is_hex(build_sha, 40)
            and build_sha != "0" * 40
            and (not expected_build or build_sha == expected_build)
            and _capital_flow_execution_payload(payload) is not None
            and _receipt_id_is_valid(payload)
            else "failed"
        )
    if task_type in {
        "qmt_stock_daily_canonical",
        "qmt_stock_minute_canonical",
    }:
        return _qmt_datadir_output_status(
            task_type,
            output,
            return_code=return_code,
        )
    if task_type in _EASTMONEY_ALIST_TASK_DATASETS:
        return _eastmoney_alist_output_status(
            task_type,
            output,
            return_code=return_code,
        )
    if task_type == _QMT_MINUTE_FLOW_TASK_TYPE:
        return _qmt_minute_flow_output_status(
            task_type,
            output,
            return_code=return_code,
        )
    if task_type == _QMT_CANONICAL_HISTORY_REPAIR_TASK_TYPE:
        return _qmt_canonical_history_repair_output_status(
            output,
            return_code=return_code,
        )
    if task_type == _LINUX_RECENT_DATA_GAP_REPAIR_TASK_TYPE:
        return _linux_recent_data_gap_repair_output_status(
            output,
            return_code=return_code,
        )
    if task_type == "etf_forward_daily":
        return _etf_forward_output_status(output, return_code=return_code)
    if task_type == "stock_dividend_eastmoney":
        return _dividend_eastmoney_output_status(output, return_code=return_code)
    if task_type == "notice_eastmoney":
        return _notice_eastmoney_output_status(
            task,
            output,
            return_code=return_code,
        )
    if task_type == _NOTICE_HISTORY_TASK_TYPE:
        return _notice_history_repair_output_status(
            output,
            return_code=return_code,
        )
    if task_type in {"sim_trade", "sim_trade_signal_prepare"}:
        return _sim_trade_output_status(
            task_type,
            output,
            return_code=return_code,
        )
    if task_type in _EASTMONEY_CONCEPT_TASK_DATASETS:
        return _eastmoney_concept_market_output_status(
            task_type,
            output,
            return_code=return_code,
        )
    if task_type in HOT_RANK_SOURCE_TASK_TYPES:
        payload = parse_hot_rank_receipt(output)
        if payload is None or return_code is None:
            return "failed"
        if task_type == HOT_RANK_SINA_TASK_TYPE and (
            payload.get("status") != "DATA_BLOCKED"
            or payload.get("reason") != SINA_ATTENTION_DATA_BLOCK_REASON
        ):
            # Do not let a locally self-signed PASS (or an unrelated block)
            # turn the provider's unverifiable code ordering into readiness.
            return "failed"
        return hot_rank_receipt_disposition(
            payload,
            task_type=task_type,
            return_code=int(return_code),
        )
    if task_type in {"hot_rank_ths", "hot_concept"}:
        return _ths_hot_output_status(
            task_type,
            output,
            return_code=return_code,
        )
    if task_type == "sector_heat_east":
        return _sector_heat_east_output_status(
            output,
            return_code=return_code,
        )
    if task_type == "news_sync":
        return _news_sync_output_status(
            output,
            return_code=return_code,
        )
    if task_type in TRADING_V3_DECISION_TASK_TYPES:
        return _trading_v3_decision_output_status(
            output,
            return_code=return_code,
        )
    if task_type == "stock_finance":
        candidates: list[Mapping[str, Any]] = []
        v2_candidates: list[Mapping[str, Any]] = []
        seal_candidates: list[Mapping[str, Any]] = []
        for line in str(output or "").splitlines():
            candidate = line.strip()
            if not candidate.startswith("{"):
                continue
            try:
                payload = json.loads(candidate)
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if (
                isinstance(payload, Mapping)
                and payload.get("schema") == "probiga.finance-sync-result.v1"
            ):
                candidates.append(payload)
            if (
                isinstance(payload, Mapping)
                and payload.get("schema") == "probiga.finance-sync-result.v2"
            ):
                v2_candidates.append(payload)
            if (
                isinstance(payload, Mapping)
                and payload.get("schema")
                == "probiga.finance-atomic-batch-result.v1"
            ):
                seal_candidates.append(payload)
        if v2_candidates:
            if (
                len(v2_candidates) != 1
                or candidates
                or seal_candidates
                or return_code is None
            ):
                return "failed"
            payload = v2_candidates[0]
            try:
                requested = int(payload.get("requested_code_count"))
                fetched = int(payload.get("provider_fetch_code_count"))
                reused = int(payload.get("reused_immutable_code_count"))
                resumed = int(payload.get("checkpoint_resumed_code_count"))
                nonempty = int(payload.get("nonempty_code_count"))
                unavailable = int(
                    payload.get("expected_unavailable_code_count") or 0
                )
                legal_empty = int(
                    payload.get("legal_empty_new_listing_code_count") or 0
                )
                resolved = int(payload.get("resolved_code_count"))
                written = int(payload.get("written_report_count"))
                failures = int(payload.get("failure_count"))
                coverage = float(payload.get("nonempty_code_coverage"))
                resolution_coverage = float(payload.get("resolution_coverage"))
                excluded = int(payload.get("data_excluded_count"))
                disposition_count = int(payload.get("disposition_code_count"))
                disposition_coverage = float(payload.get("disposition_coverage"))
                shared_failures = int(payload.get("shared_failure_count"))
                datetime.strptime(str(payload.get("as_of")), "%Y-%m-%d")
                minimum_report = datetime.strptime(
                    str(payload.get("minimum_report_date")), "%Y-%m-%d"
                ).date()
                disclosure_deadline = datetime.strptime(
                    str(payload.get("minimum_report_disclosure_deadline")),
                    "%Y-%m-%d",
                ).date()
            except (TypeError, ValueError, OverflowError):
                return "failed"
            unavailable_sample = payload.get(
                "expected_unavailable_code_sample", {}
            )
            legal_empty_sample = payload.get(
                "legal_empty_new_listing_code_sample", []
            )
            failure_sample = payload.get("failure_sample", [])
            atomic_batch = payload.get("atomic_batch")
            discovery_id = str(
                payload.get("incremental_discovery_coverage_id") or ""
            )
            execution_mode = str(payload.get("execution_mode") or "").strip()
            exclusions = payload.get("data_exclusions")
            excluded_codes = payload.get("data_excluded_codes")
            excluded_reasons = payload.get("data_excluded_reasons")
            try:
                completed = _coerce_datetime((atomic_batch or {}).get("completed_known_at"))
                if not isinstance(exclusions, list) or completed is None:
                    return "failed"
                for item in exclusions:
                    if not isinstance(item, Mapping) or dict(item) != build_finance_data_exclusion(**{
                        key: item.get(key) for key in (
                            "stock_code", "target_date", "observed_at", "source",
                            "reason_code", "error_detail",
                        )
                    }) or item.get("target_date") != payload.get("as_of"):
                        return "failed"
                    if _coerce_datetime(item.get("observed_at")) > completed:
                        return "failed"
            except (TypeError, ValueError, AttributeError):
                return "failed"
            return (
                ("degraded" if excluded else "success")
                if int(return_code) == 0
                and payload.get("status") == ("DEGRADED" if excluded else "PASS")
                and requested > 0
                and min(fetched, reused, resumed, nonempty, unavailable,
                        legal_empty, resolved, written, failures, excluded) >= 0
                and fetched + reused + resumed == requested
                and nonempty + unavailable + legal_empty == resolved
                and resolved + excluded == disposition_count == requested
                and coverage == nonempty / requested
                and resolution_coverage == resolved / requested
                and disposition_coverage == 1.0
                and failures == excluded
                and shared_failures == 0
                and isinstance(failure_sample, list)
                and len(failure_sample) == min(failures, 20)
                and len(exclusions) == excluded
                and excluded_codes == sorted({item["stock_code"] for item in exclusions})
                and len(excluded_codes) == excluded
                and excluded_reasons == {
                    item["stock_code"]: item["reason_code"] for item in exclusions
                }
                and all(isinstance(item, Mapping) and item.get("stock_code") in excluded_codes
                        for item in failure_sample)
                and isinstance(unavailable_sample, Mapping)
                and len(unavailable_sample) == unavailable
                and set(map(str, unavailable_sample))
                <= CNINFO_NONFILING_ISSUERS.keys()
                and isinstance(legal_empty_sample, list)
                and len(legal_empty_sample) <= min(legal_empty, 20)
                and disclosure_deadline >= minimum_report
                and execution_mode in {
                    "INCREMENTAL_DISCOVERY",
                    "FULL_PRIMARY_FALLBACK",
                    "EXACT_REUSE_AND_TARGETED_REFRESH",
                    "EXPLICIT_SCOPE_FULL_PRIMARY",
                }
                and (
                    execution_mode != "INCREMENTAL_DISCOVERY"
                    or _is_hex(discovery_id, 64)
                )
                and _is_hex(payload.get("candidate_input_root_sha256"), 64)
                and isinstance(atomic_batch, Mapping)
                and atomic_batch.get("schema")
                == "probiga.pit-finance-atomic-batch.v2"
                and _is_hex(atomic_batch.get("seal_coverage_id"), 64)
                and _is_hex(atomic_batch.get("batch_root_sha256"), 64)
                and atomic_batch.get("as_of_date") == payload.get("as_of")
                and atomic_batch.get("eligible_code_count") == requested
                and atomic_batch.get("data_exclusions") == exclusions
                and atomic_batch.get("data_excluded_count") == excluded
                else "failed"
            )
        if len(seal_candidates) == 1 and not candidates and return_code is not None:
            seal = seal_candidates[0]
            try:
                eligible = int(seal.get("eligible_code_count"))
                unavailable = int(seal.get("expected_unavailable_count") or 0)
                catalog_members = int(seal.get("catalog_member_count"))
            except (TypeError, ValueError, OverflowError):
                return "failed"
            return (
                "success"
                if int(return_code) == 0
                and seal.get("status") == "PASS"
                and seal.get("seal_schema")
                == "probiga.pit-finance-atomic-batch.v2"
                and eligible >= 1000
                and catalog_members >= eligible
                and 0 <= unavailable <= eligible
                and all(
                    _is_hex(seal.get(field), 64)
                    for field in (
                        "eligible_code_set_hash",
                        "coverage_root_sha256",
                        "batch_root_sha256",
                        "seal_coverage_id",
                    )
                )
                else "failed"
            )
        if len(candidates) != 1 or return_code is None:
            return "failed"
        payload = candidates[0]
        try:
            requested = int(payload.get("requested_code_count"))
            nonempty = int(payload.get("nonempty_code_count"))
            unavailable = int(
                payload.get("expected_unavailable_code_count") or 0
            )
            resolved = int(
                payload.get("resolved_code_count")
                if payload.get("resolved_code_count") is not None
                else nonempty + unavailable
            )
            written = int(payload.get("written_report_count"))
            failures = int(payload.get("failure_count"))
            coverage = float(payload.get("nonempty_code_coverage"))
            resolution_coverage = float(
                payload.get("resolution_coverage")
                if payload.get("resolution_coverage") is not None
                else coverage
            )
            applicable = int(payload.get("report_period_applicable_code_count"))
            exempt = int(payload.get("new_listing_period_exempt_code_count"))
            unavailable_sample = payload.get(
                "expected_unavailable_code_sample", {}
            )
            minimum_report = datetime.strptime(
                str(payload.get("minimum_report_date")), "%Y-%m-%d"
            ).date()
            disclosure_deadline = datetime.strptime(
                str(payload.get("minimum_report_disclosure_deadline")),
                "%Y-%m-%d",
            ).date()
            oldest_applicable_raw = payload.get(
                "oldest_latest_applicable_report_date"
            )
            oldest_applicable = (
                datetime.strptime(str(oldest_applicable_raw), "%Y-%m-%d").date()
                if oldest_applicable_raw is not None
                else None
            )
        except (TypeError, ValueError, OverflowError):
            return "failed"
        return (
            "success"
            if int(return_code) == 0
            and payload.get("status") == "PASS"
            and requested > 0
            and nonempty + unavailable == requested
            and resolved == requested
            and resolution_coverage == 1.0
            and written >= nonempty
            and failures == 0
            and applicable + exempt + unavailable == requested
            and isinstance(unavailable_sample, Mapping)
            and len(unavailable_sample) == unavailable
            and set(map(str, unavailable_sample))
            <= _FINANCE_EXPECTED_UNAVAILABLE_CODES
            and disclosure_deadline >= minimum_report
            and (
                applicable == 0
                or oldest_applicable is not None
                and oldest_applicable >= minimum_report
            )
            else "failed"
        )
    if task_type in _QMT_ANNOUNCEMENT_RECEIPT_TASK_TYPES:
        candidates: list[Mapping[str, Any]] = []
        compact_refs: list[Mapping[str, Any]] = []
        for line in str(output or "").splitlines():
            candidate = line.strip()
            if not candidate.startswith("{"):
                continue
            try:
                payload = json.loads(candidate)
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if not isinstance(payload, Mapping):
                continue
            if payload.get("schema") == "probiga.qmt-announcement-task-result.v1":
                candidates.append(payload)
            elif payload.get("schema") == "probiga.qmt-announcement-task-result-ref.v1":
                compact_refs.append(payload)
        if not candidates and len(compact_refs) == 1 and return_code is not None:
            ref = compact_refs[0]
            receipt_hash = str(ref.get("receipt_sha256") or "")
            if (
                ref.get("source_schema") == "probiga.qmt-announcement-task-result.v1"
                and len(receipt_hash) == 64
                and all(ch in "0123456789abcdef" for ch in receipt_hash)
            ):
                ref_status = str(ref.get("status") or "")
                if (
                    int(return_code) == 0
                    and ref_status == "COMPLETE"
                    and bool(ref.get("batch_id"))
                    and bool(ref.get("batch_root_hash"))
                    and bool(ref.get("trade_date"))
                ):
                    return "success"
                if ref_status == "DATA_BLOCKED":
                    return "blocked"
            return "failed"
        if len(candidates) != 1 or return_code is None:
            return "failed"
        try:
            disposition = _validate_qmt_announcement_scheduler_receipt(
                task, candidates[0], int(return_code)
            )
        except (
            ImportError,
            TypeError,
            ValueError,
            OverflowError,
            RuntimeError,
        ):
            return "failed"
        return "success" if disposition == "complete" else "blocked"
    if task_type == "qmt_index_current":
        return _qmt_index_edge_output_status(
            task_type,
            output,
            return_code=return_code,
        )
    if task_type in {"qmt_index_kline", "qmt_index_minute"}:
        return _qmt_datadir_output_status(
            task_type,
            output,
            return_code=return_code,
        )
    if task_type == "eastmoney_concept_flow_snapshot":
        payload = _eastmoney_concept_flow_payload(output)
        if payload is None or return_code is None:
            return "failed"
        try:
            from tools.fetch_concept_flow_datacenter import validate_task_result

            disposition = validate_task_result(dict(payload), int(return_code))
        except (ImportError, TypeError, ValueError, OverflowError):
            return "failed"
        if disposition == "degraded":
            return "degraded"
        return "success" if disposition == "complete" else "blocked"
    if task_type == "strategy_governance_daily":
        # Use the exact same completed/not-due/blocked contract as the deploy
        # validator.  A zero process exit alone is not evidence of a safe
        # governance close: weights, dates and every nested real-order flag
        # still have to pass the canonical validator.
        nonempty_lines = [
            line.strip()
            for line in str(output or "").splitlines()
            if line.strip()
        ]
        if len(nonempty_lines) != 1:
            return "failed"
        try:
            payload = json.loads(nonempty_lines[0])
        except (TypeError, ValueError, json.JSONDecodeError):
            return "failed"
        if return_code is None:
            return "failed"
        try:
            from tools.run_strategy_governance_daily import validate_cli_result

            disposition = validate_cli_result(payload, int(return_code))
        except (ImportError, TypeError, ValueError, OverflowError):
            return "failed"
        if disposition in {"completed", "not_due"}:
            return "success"
        if disposition == "not_ready":
            return "blocked"
        return "failed"
    if task_type == "final_pool_wecom_delivery":
        nonempty_lines = [
            line.strip()
            for line in str(output or "").splitlines()
            if line.strip()
        ]
        if len(nonempty_lines) != 1 or return_code is None:
            return "failed"
        try:
            payload = json.loads(nonempty_lines[0])
            from tools.send_final_pool_wecom import validate_cli_result

            disposition = validate_cli_result(payload, int(return_code))
        except (
            ImportError,
            TypeError,
            ValueError,
            OverflowError,
            json.JSONDecodeError,
        ):
            return "failed"
        if disposition == "completed":
            return "success"
        if disposition == "not_ready":
            return "blocked"
        return "failed"
    # Existing schema-specific validators above retain their complete contracts.
    # An unrecognised plain "skipped" result is never a successful generic job.
    collector_skip = _collector_skip_status(task, output, return_code)
    if collector_skip is not None:
        return collector_skip
    if task_type not in {
        "trading_v2_level1_validation",
        "concept_constituent_east",
    }:
        return None
    for line in str(output or "").splitlines():
        candidate = line.strip()
        if not candidate.startswith("{"):
            continue
        try:
            payload = json.loads(candidate)
        except (TypeError, ValueError, json.JSONDecodeError):
            continue
        if not isinstance(payload, Mapping):
            continue
        capability_status = str(payload.get("status") or "").upper()
        if capability_status == "PASS":
            return "success"
        if task_type == "concept_constituent_east" and capability_status == "SUCCESS":
            return "success"
        if capability_status == "BLOCK":
            return "blocked"
    return None


TASK_OUTPUT_REQUIREMENTS: dict[str, tuple[TableRequirement, ...]] = {
    "all_code": (
        TableRequirement("si_all_code", min_rows=1000, distinct_col="stock_code", min_distinct=1000, require_fresh=False),
    ),
    "all_index_code": (
        TableRequirement("si_all_index_code", min_rows=50, require_fresh=False),
    ),
    "stock_finance": (
        TableRequirement(
            "st_pit_source_coverage",
            min_rows=1,
            where_sql=(
                "fact_kind = 'finance' AND source IN "
                "('adata.finance.core_index', "
                "'eastmoney.finance.mainfinadata.direct') "
                "AND coverage_status = 'COMPLETE' AND result_count > 0"
            ),
            freshness_col="known_at",
        ),
    ),
    "index_constituent": (
        TableRequirement("si_index_constituent", min_rows=5000, require_fresh=False),
    ),
    "concept_code_east": (
        TableRequirement("si_concept_code_east", min_rows=100, require_fresh=False),
    ),
    "concept_constituent_east": (
        TableRequirement("si_concept_constituent_east", min_rows=1000, require_fresh=False),
    ),
    "stock_relations_qmt": (
        TableRequirement("si_stock_plate_east", min_rows=1000, require_fresh=False),
    ),
    "sector_heat_east": (
        TableRequirement(
            "st_hot_concept_ths_daily",
            min_rows=50,
            date_col="snapshot_date",
            target="output_date",
            distinct_col="concept_code",
            min_distinct=50,
            where_sql="plate_type IN (3, 4)",
        ),
    ),
    "hot_concept": (
        TableRequirement(
            "st_hot_concept_ths_daily",
            min_rows=20,
            date_col="snapshot_date",
            where_sql="plate_type IN (1, 2)",
        ),
    ),
    "hot_rank_ths": (
        TableRequirement("st_hot_rank_ths", min_rows=50, date_col="snapshot_date"),
    ),
    "hot_pop_east": (
        TableRequirement("st_hot_pop_rank_east", min_rows=50, date_col="snapshot_date"),
    ),
    "fetch_hot_rank_xq": (
        TableRequirement("st_hot_rank_xq", min_rows=50, date_col="snapshot_date"),
    ),
    "hot_rank_sina": (
        TableRequirement("st_hot_rank_sina", min_rows=50, date_col="snapshot_date"),
    ),
    "hot_fused": (
        TableRequirement("st_hot_rank_fused", min_rows=20, date_col="snapshot_date"),
    ),
    "hot_fused_3": (
        TableRequirement(
            "st_hot_rank_multi_day",
            min_rows=20,
            date_col="stat_date",
            target="output_date",
            where_sql="stat_days = 3",
        ),
    ),
    "hot_fused_5": (
        TableRequirement(
            "st_hot_rank_multi_day",
            min_rows=20,
            date_col="stat_date",
            target="output_date",
            where_sql="stat_days = 5",
        ),
    ),
    "alist_daily": (
        TableRequirement("st_a_list_daily", min_rows=1, date_col="trade_date"),
    ),
    "alist_info": (
        TableRequirement("st_a_list_info", min_rows=1, date_col="trade_date"),
    ),
    "sync_concept_ths": (
        TableRequirement("si_concept_code_ths", min_rows=100, require_fresh=False),
        TableRequirement("si_concept_constituent_ths", min_rows=50000, require_fresh=False),
    ),
    "capital_flow": (
        TableRequirement(
            "sm_stock_capital_flow_daily",
            min_rows=5000,
            date_col="trade_date",
            target="latest_trade_date",
            ready_time="15:20",
            distinct_col="stock_code",
            min_distinct=5000,
        ),
    ),
    "capital_flow_batch_fast": (
        TableRequirement(
            "sm_stock_capital_flow_daily",
            min_rows=5000,
            date_col="trade_date",
            target="latest_trade_date",
            ready_time="15:20",
            distinct_col="stock_code",
            min_distinct=5000,
        ),
    ),
    "stock_current": (
        TableRequirement(
            "sm_stock_current",
            min_rows=3000,
            date_col="snapshot_at",
            distinct_col="stock_code",
            # Suspended/delisted symbols are not present in the live quote
            # universe.  Production currently has 5,280 valid A-share quotes;
            # 5,000 still enforces broad-market coverage without a false fail.
            min_distinct=5000,
        ),
    ),
    "stock_kline": (
        TableRequirement(
            "sm_stock_kline",
            min_rows=3000,
            date_col="trade_date",
            target="latest_trade_date",
            ready_time="15:20",
            distinct_col="stock_code",
            min_distinct=3000,
        ),
    ),
    "stock_minute": (
        TableRequirement(
            "sm_stock_minute",
            min_rows=100000,
            date_col="trade_date",
            target="latest_trade_date",
            ready_time="15:30",
            distinct_col="stock_code",
            min_distinct=3000,
        ),
    ),
    "stock_minute_flow": (
        TableRequirement(
            "sm_stock_capital_flow_min",
            min_rows=100000,
            date_col="trade_date",
            target="latest_trade_date",
            ready_time="15:30",
            distinct_col="stock_code",
            min_distinct=4500,
        ),
    ),
    "concept_east_current": (
        TableRequirement(
            "sm_concept_east_current",
            min_rows=100,
            date_col="trade_date",
            distinct_col="index_code",
            min_distinct=100,
        ),
    ),
    "concept_ths_current": (
        TableRequirement(
            "sm_concept_ths_current",
            min_rows=100,
            date_col="trade_date",
            distinct_col="index_code",
            min_distinct=100,
        ),
    ),
    "concept_ths_minute": (
        TableRequirement(
            "sm_concept_ths_minute",
            min_rows=1000,
            date_col="trade_date",
            distinct_col="index_code",
            min_distinct=100,
        ),
    ),
    "concept_flow": (
        TableRequirement(
            "sm_concept_capital_flow_east",
            min_rows=100,
            date_col="snapshot_at",
            ready_time="19:30",
            distinct_col="index_code",
            min_distinct=100,
        ),
    ),
    "index_current": (
        TableRequirement(
            "sm_index_current",
            min_rows=50,
            date_col="trade_date",
            target="latest_trade_date",
            distinct_col="index_code",
            min_distinct=50,
        ),
    ),
    "index_kline": (
        TableRequirement(
            "sm_index_kline",
            min_rows=50,
            date_col="trade_date",
            target="latest_trade_date",
            ready_time="15:20",
            distinct_col="index_code",
            min_distinct=50,
        ),
    ),
    "index_minute": (
        TableRequirement(
            "sm_index_minute",
            min_rows=1000,
            date_col="trade_date",
            target="latest_trade_date",
            ready_time="15:30",
            distinct_col="index_code",
            min_distinct=20,
        ),
    ),
    "intraday_realtime": (
        TableRequirement(
            "sm_stock_current",
            min_rows=3000,
            date_col="snapshot_at",
            distinct_col="stock_code",
            min_distinct=5000,
        ),
    ),
    "intraday_minute_kline": (
        TableRequirement(
            "sm_stock_minute",
            # Intraday runs begin shortly after the open.  A fixed full-day
            # row threshold falsely fails early runs even when nearly every
            # stock has already produced bars; coverage is enforced below.
            min_rows=5000,
            date_col="trade_date",
            distinct_col="stock_code",
            min_distinct=5000,
        ),
    ),
    "intraday_minute_flow": (
        TableRequirement(
            "sm_stock_capital_flow_min",
            # The first 09:40 run has only a few bars per stock. Distinct
            # stock coverage is the useful early-session completeness gate.
            min_rows=5000,
            date_col="trade_date",
            distinct_col="stock_code",
            min_distinct=5000,
        ),
    ),
    "market_overview_daily": (
        TableRequirement(
            "sm_market_overview_daily",
            min_rows=1,
            date_col="trade_date",
            target="output_date",
            freshness_col="updated_at",
        ),
    ),
    "strategy_governance_daily": (
        TableRequirement(
            "st_strategy_governance_run",
            min_rows=1,
            date_col="trade_date",
            target="latest_kline_date",
            where_sql="status = 'COMPLETED'",
            freshness_col="finished_at",
        ),
    ),
    "stock_snapshot_daily": (
        TableRequirement(
            "sm_stock_snapshot",
            min_rows=1000,
            date_col="trade_date",
            target="output_date",
            distinct_col="stock_code",
            min_distinct=1000,
        ),
    ),
    "analysis_fast": (
        TableRequirement(
            "stock_analysis_result",
            min_rows=1000,
            date_col="analysis_date",
            target="latest_kline_date",
            distinct_col="stock_code",
            min_distinct=1000,
            where_sql="recommend_status IS NOT NULL AND TRIM(recommend_status) <> ''",
            freshness_col="updated_at",
        ),
    ),
    "analysis_morning_strict": (
        TableRequirement(
            "stock_analysis_result",
            min_rows=1000,
            date_col="analysis_date",
            target="previous_trade_date",
            distinct_col="stock_code",
            min_distinct=1000,
            where_sql="recommend_status IS NOT NULL AND TRIM(recommend_status) <> ''",
            freshness_col="updated_at",
        ),
    ),
    "analysis_premarket_external": (
        TableRequirement(
            "stock_analysis_result",
            min_rows=1000,
            date_col="analysis_date",
            target="previous_trade_date",
            distinct_col="stock_code",
            min_distinct=1000,
            where_sql="recommend_status IS NOT NULL AND TRIM(recommend_status) <> ''",
            freshness_col="updated_at",
        ),
        TableRequirement(
            "st_premarket_theme_forecast_run",
            min_rows=1,
            date_col="session_date",
            target="run_date",
            where_sql="stage = 'PREMARKET_0908' AND status = 'COMPLETED' AND delivery_status = 'SUCCESS'",
            freshness_col="updated_at",
        ),
    ),
}


def _analysis_web_manual_profile_is_exact(task: Mapping[str, Any]) -> bool:
    """Recognize the one fixed no-theme Web recommendation invocation."""
    if str(task.get("task_type") or "").strip() != "analysis_premarket_external":
        return False
    if str(task.get("_trigger_source") or "").strip() != "manual":
        return False
    if str(task.get("_validation_profile") or "").strip() != "analysis_web_manual_v1":
        return False
    try:
        tokens = shlex.split(str(task.get("script_args") or ""), posix=True)
    except ValueError:
        return False
    value_flags = {
        "--date",
        "--top-n",
        "--min-score",
        "--execution-time",
        "--min-kline-coverage",
        "--run-uid",
    }
    bool_flags = {
        "--strict-prev-trade-day",
        "--json",
    }
    values: dict[str, str] = {}
    booleans: set[str] = set()
    index = 0
    while index < len(tokens):
        flag = tokens[index]
        if flag in value_flags:
            if flag in values or index + 1 >= len(tokens):
                return False
            value = tokens[index + 1]
            if value.startswith("--"):
                return False
            values[flag] = value
            index += 2
            continue
        if flag in bool_flags:
            if flag in booleans:
                return False
            booleans.add(flag)
            index += 1
            continue
        return False
    if set(values) != value_flags:
        return False
    if not {"--strict-prev-trade-day", "--json"}.issubset(booleans):
        return False
    if not re.fullmatch(r"[0-9a-f]{32}", values["--run-uid"]):
        return False
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", values["--date"]):
        return False
    if not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}",
        values["--execution-time"],
    ):
        return False
    try:
        top_n = int(values["--top-n"])
        min_score = float(values["--min-score"])
        min_coverage = float(values["--min-kline-coverage"])
    except (TypeError, ValueError):
        return False
    return (
        20 <= top_n <= 200
        and 0.0 <= min_score <= 100.0
        and 0.0 <= min_coverage <= 1.0
    )


def _validate_analysis_strategy_pool(
    engine: Engine,
    *,
    target_date: date,
    started_at: datetime,
    now: datetime,
    scheduler_run_uid: str,
    expected_build_sha: str,
    output: str | None,
    expected_initial_cutoff: str | None = None,
) -> tuple[bool, str]:
    """Verify the latest exact-build canonical producer of the daily pool."""
    from server.common.analysis_pool_receipt import publication_is_complete_empty
    from server.common.daily_delivery_control import load_published_analysis_receipt

    target = target_date.isoformat()
    run_uid = str(scheduler_run_uid or "").strip().lower()
    build_sha = str(expected_build_sha or "").strip().lower()
    if re.fullmatch(r"[0-9a-f]{32}", run_uid) is None:
        return False, "analysis strategy pool scheduler run identity is unavailable"
    if (
        re.fullmatch(r"[0-9a-f]{40}", build_sha) is None
        or build_sha == "0" * 40
    ):
        return False, "analysis strategy pool build identity is unavailable"
    current_receipt = _single_nested_machine_payload(
        output,
        schema=ANALYSIS_POOL_RECEIPT_SCHEMA,
    )
    if current_receipt is None:
        reference = _single_nested_machine_payload(output, schema="probiga.analysis-publication-reference.v1")
        if reference is not None:
            try:
                current_receipt = load_published_analysis_receipt(engine, target, run_uid=str(reference.get("run_uid") or ""))
                if canonical_sha256(current_receipt) != reference.get("receipt_sha256"):
                    return False, "analysis publication reference hash differs"
            except Exception:
                return False, "analysis publication reference is unavailable"
        elif expected_initial_cutoff:
            from server.common.formal_analysis_store import FormalAnalysisStore, FormalAnalysisStoreError
            from server.common.formal_score_publication import FORMAL_SCORE_WORK_SCHEMA, verify_initial_selection

            prepared = _single_nested_machine_payload(output, schema=FORMAL_SCORE_WORK_SCHEMA)
            try:
                if not prepared:
                    raise ValueError("prepared score reference is missing")
                selection = verify_initial_selection(
                    FormalAnalysisStore(engine), prepared, run_uid=run_uid, build_sha=build_sha, trade_date=target,
                )
                if (
                    prepared.get("decision_at") != expected_initial_cutoff
                    or selection["score_snapshot"]["build_sha"] != build_sha
                ):
                    from server.common.formal_score_recovery import verify_recovered_initial_selection

                    verify_recovered_initial_selection(engine, prepared, proposed_cutoff=expected_initial_cutoff)
            except (ValueError, KeyError, FormalAnalysisStoreError) as exc:
                return False, f"initial strategy score could not be verified: {exc}"
            return True, f"durable formal scores sealed: date={target} stocks={prepared['analysis_count']}"
    if (
        current_receipt is None
        or not publication_receipt_is_valid(current_receipt, engine=engine)
    ):
        return False, "analysis strategy pool exact publication receipt is missing"

    with engine.connect() as connection:
        history_rows = connection.execute(text("""
            SELECT id, run_uid, scheduler_job_id, trade_date, status, build_sha,
                   total, passed, started_at, finished_at,
                   publisher_task_type, canonical_pool_sha256, published_at,
                   executable_count, membership_snapshot_date,
                   membership_snapshot_source, membership_proof_sha256
            FROM st_recommended_run_history
            WHERE run_uid=:run_uid
            LIMIT 2
        """), {"run_uid": run_uid}).mappings().all()
        if len(history_rows) != 1:
            return (
                False,
                "analysis strategy pool recommendation history is unavailable "
                f"or ambiguous: run_uid={run_uid}",
            )
        history = dict(history_rows[0])
        history_started_at = _coerce_datetime(history.get("started_at"))
        history_finished_at = _coerce_datetime(history.get("finished_at"))
        history_published_at = _coerce_datetime(history.get("published_at"))
        try:
            history_total = int(history.get("total"))
            history_passed = int(history.get("passed"))
            history_executable = int(history.get("executable_count"))
        except (TypeError, ValueError):
            history_total = history_passed = history_executable = -1
        current_task_type = str(
            history.get("publisher_task_type") or ""
        ).strip()
        history_membership = {
            "snapshot_date": str(
                history.get("membership_snapshot_date") or ""
            )[:10],
            "source": str(
                history.get("membership_snapshot_source") or ""
            ).strip(),
            "proof_sha256": str(
                history.get("membership_proof_sha256") or ""
            ).strip().lower(),
        }
        if (
            str(history.get("run_uid") or "").strip().lower() != run_uid
            or str(history.get("scheduler_job_id") or "").strip().lower()
            != run_uid
            or str(history.get("trade_date") or "")[:10] != target
            or str(history.get("status") or "").strip().lower() != "done"
            or str(history.get("build_sha") or "").strip().lower() != build_sha
            or current_task_type not in ANALYSIS_POOL_PUBLISHER_TASK_TYPES
            or re.fullmatch(
                r"[0-9a-f]{64}",
                str(history.get("canonical_pool_sha256") or "").lower(),
            ) is None
            or history_total <= 0
            or history_passed < 0
            or history_passed > history_total
            or history_executable < 0
            or history_executable > history_passed
            or (
                history_executable == 0
                and not research_only_publication_is_safe(current_receipt)
                and not publication_is_complete_empty(current_receipt)
            )
            or history_started_at is None
            or history_finished_at is None
            or history_published_at is None
            or history_started_at < started_at - timedelta(minutes=5)
            or history_started_at > now + timedelta(minutes=5)
            or history_finished_at < history_started_at
            or history_published_at < history_started_at
            or history_published_at > history_finished_at
            or history_finished_at > now + timedelta(minutes=5)
            or history_membership["snapshot_date"] != target
            or history_membership["source"] != "gj_big_qmt_inner"
            or re.fullmatch(
                r"[0-9a-f]{64}", history_membership["proof_sha256"]
            ) is None
        ):
            return (
                False,
                "analysis strategy pool recommendation history differs from "
                f"the current scheduler run: run_uid={run_uid} date={target} "
                f"status={history.get('status')} total={history_total} "
                f"passed={history_passed} executable={history_executable}",
            )

        receipt_published_at = _coerce_datetime(
            current_receipt.get("published_at")
        )
        if (
            str(current_receipt.get("run_uid") or "").lower() != run_uid
            or str(current_receipt.get("build_sha") or "").lower() != build_sha
            or str(current_receipt.get("publisher_task_type") or "")
            != current_task_type
            or str(current_receipt.get("trade_date") or "") != target
            or str(current_receipt.get("canonical_pool_sha256") or "").lower()
            != str(history.get("canonical_pool_sha256") or "").lower()
            or int(current_receipt.get("analysis_count") or -1)
            != history_total
            or int(current_receipt.get("recommendation_count", -1))
            != history_passed
            or int(
                current_receipt.get("executable_count")
                if current_receipt.get("executable_count") is not None
                else -1
            )
            != history_executable
            or receipt_published_at != history_published_at
            or current_receipt.get("membership_proofs")
            != [history_membership]
        ):
            return False, "analysis strategy pool scheduler receipt differs from run history"

        producer_rows = connection.execute(text("""
            SELECT id, run_uid, scheduler_job_id, trade_date, status, build_sha,
                   total, passed, started_at, finished_at,
                   publisher_task_type, canonical_pool_sha256, published_at,
                   executable_count, membership_snapshot_date,
                   membership_snapshot_source, membership_proof_sha256
            FROM st_recommended_run_history
            WHERE trade_date=:trade_date
              AND build_sha=:build_sha
              AND status='done'
              AND published_at IS NOT NULL
            ORDER BY published_at DESC, id DESC
            LIMIT 2
        """), {
            "trade_date": target,
            "build_sha": build_sha,
        }).mappings().all()
        if not producer_rows:
            return False, "analysis strategy pool has no completed canonical producer"
        producer = dict(producer_rows[0])
        producer_uid = str(producer.get("run_uid") or "").strip().lower()
        producer_task_type = str(
            producer.get("publisher_task_type") or ""
        ).strip()
        producer_started_at = _coerce_datetime(producer.get("started_at"))
        producer_finished_at = _coerce_datetime(producer.get("finished_at"))
        producer_published_at = _coerce_datetime(producer.get("published_at"))
        try:
            producer_total = int(producer.get("total"))
            producer_passed = int(producer.get("passed"))
            producer_executable = int(producer.get("executable_count"))
        except (TypeError, ValueError):
            producer_total = producer_passed = producer_executable = -1
        producer_hash = str(
            producer.get("canonical_pool_sha256") or ""
        ).strip().lower()
        producer_membership = {
            "snapshot_date": str(
                producer.get("membership_snapshot_date") or ""
            )[:10],
            "source": str(
                producer.get("membership_snapshot_source") or ""
            ).strip(),
            "proof_sha256": str(
                producer.get("membership_proof_sha256") or ""
            ).strip().lower(),
        }
        if (
            re.fullmatch(r"[0-9a-f]{32}", producer_uid) is None
            or str(producer.get("scheduler_job_id") or "").strip().lower()
            != producer_uid
            or producer_task_type not in ANALYSIS_POOL_PUBLISHER_TASK_TYPES
            or re.fullmatch(r"[0-9a-f]{64}", producer_hash) is None
            or producer_total <= 0
            or producer_passed < 0
            or producer_passed > producer_total
            or producer_executable < 0
            or producer_executable > producer_passed
            or producer_started_at is None
            or producer_finished_at is None
            or producer_published_at is None
            or producer_published_at < producer_started_at
            or producer_published_at > producer_finished_at
            or producer_finished_at > now + timedelta(minutes=5)
            or producer_membership["snapshot_date"] != target
            or producer_membership["source"] != "gj_big_qmt_inner"
            or re.fullmatch(
                r"[0-9a-f]{64}", producer_membership["proof_sha256"]
            ) is None
        ):
            return False, "analysis strategy pool latest producer receipt is invalid"

        from server.engine.strategy_industry_history import (
            resolve_analysis_industry_membership_binding,
        )

        producer_receipt = (
            current_receipt if producer_uid == run_uid
            else load_published_analysis_receipt(engine, target, run_uid=producer_uid)
        )
        try:
            membership_binding = resolve_analysis_industry_membership_binding(
                engine,
                trade_date=target,
                decision_known_at=producer_receipt["score_snapshot"]["decision_at"],
                expected_proof_sha256=producer_membership["proof_sha256"],
            )
        except Exception as exc:
            return (
                False,
                "analysis strategy pool membership proof is unavailable: "
                f"{type(exc).__name__}",
            )
        if (
            membership_binding.get("snapshot_date") != target
            or membership_binding.get("source")
            != producer_membership["source"]
            or membership_binding.get("proof_sha256")
            != producer_membership["proof_sha256"]
        ):
            return False, "analysis strategy pool membership proof differs"
        manifest = read_persisted_pool_manifest(connection, target, score_snapshot=producer_receipt["score_snapshot"])
    if (
        int(manifest["analysis_count"]) != producer_total
        or int(manifest["recommendation_count"]) != producer_passed
        or int(manifest["executable_count"]) != producer_executable
        or (
            int(manifest["executable_count"]) == 0
            and not research_only_publication_is_safe(manifest)
            and not publication_is_complete_empty(manifest)
        )
        or str(manifest["canonical_pool_sha256"]).lower() != producer_hash
        or manifest.get("publisher_run_uids") != [producer_uid]
        or (manifest.get("publication_statuses") not in (["PENDING"], ["ACTIVE"]) and not publication_is_complete_empty(manifest))
        or manifest.get("live_gate_alignment") is not True
        or manifest.get("membership_proofs") != [producer_membership]
    ):
        return (
            False,
            "analysis strategy pool mutable partition differs from latest "
            f"canonical producer: producer_run_uid={producer_uid} date={target} "
            f"analysis={manifest['analysis_count']}/{producer_total} "
            f"picks={manifest['recommendation_count']}/{producer_passed} "
            f"executable={manifest['executable_count']}/{producer_executable}",
        )
    return (
        True,
        "analysis strategy pool verified: "
        f"validated_run_uid={run_uid} producer_run_uid={producer_uid} "
        f"producer_task_type={producer_task_type} build={build_sha} "
        f"date={target} analysis={manifest['analysis_count']} "
        f"picks={manifest['recommendation_count']} "
        f"executable={manifest['executable_count']} "
        f"membership_source_date={membership_binding['source_snapshot_date']} "
        f"canonical_pool_sha256={producer_hash}",
    )


def _validate_qmt_simulation_result(task, *, engine, output, started_at, now):
    """A worker print is not completion: bind it to the saved issued/result fact."""
    from server.api.qmt_strategy_results import read_strategy_run
    from server.common.qmt_linux_ingest_protocol import canonical_sha256

    receipt = _collector_machine_payload(output)
    try:
        if (not isinstance(receipt, dict)
                or receipt.get("schema") != "probiga.qmt-strategy-worker-receipt.v1"
                or receipt.get("status") != "completed"
                or receipt.get("simulation_only") is not True
                or receipt.get("automatic_real_order_submission") is not False
                or re.fullmatch(r"[0-9a-f]{32}", str(receipt.get("run_uid") or "")) is None
                or receipt.get("run_uid") != receipt.get("snapshot_id")):
            raise ValueError("worker receipt is unavailable or unsafe")
        detail = read_strategy_run(receipt["run_uid"], engine=engine)
        result = detail.get("result")
        execution = detail.get("execution") or {}
        expected_build = str(task.get("_scheduler_expected_build_sha") or "")
        if (not expected_build or detail.get("edge_build_sha") != expected_build
                or not isinstance(result, dict)
                or detail.get("result_hash") != receipt.get("result_hash")
                or canonical_sha256(result) != receipt.get("result_hash")
                or detail.get("trade_date") != receipt.get("trade_date")
                or detail.get("trade_date") != authoritative_closed_trade_date(engine, now=now)
                or detail.get("simulation_only") is not True
                or detail.get("real_order_allowed") is not False
                or detail.get("run_mode") != "DAILY"
                or result.get("simulation_only") is not True
                or result.get("real_order_allowed") is not False
                or execution.get("origin") != "WINDOWS_DAILY"):
            raise ValueError("persisted result/build/session differs")
        captured = datetime.fromisoformat(execution["started_at"])
        if captured.tzinfo is None:
            raise ValueError("execution timezone is missing")
        started = started_at if started_at.tzinfo else started_at.replace(tzinfo=PRODUCTION_TIMEZONE)
        current = now if now.tzinfo else now.replace(tzinfo=PRODUCTION_TIMEZONE)
        if captured < started - timedelta(seconds=10) or captured > current + timedelta(seconds=5):
            raise ValueError("result belongs to a previous execution")
        return SchedulerValidationResult(
            checked=True, ok=True,
            message=("QMT simulation persisted: " + str(detail["status"])
                     + "; selected=" + str(detail["selected_count"])
                     + "; blocked=" + str(detail["blocked_count"])
                     + "; no real orders; run=" + receipt["run_uid"]),
        )
    except Exception as exc:
        return SchedulerValidationResult(checked=True, ok=False,
                                         message="QMT simulation receipt validation failed: " + type(exc).__name__)


def _validate_free_stock_daily_result(
    task: Mapping[str, Any],
    *,
    engine: Engine,
    started_at: datetime,
    now: datetime,
    output: str | None,
) -> SchedulerValidationResult:
    try:
        from server.common.verified_daily_market_truth import (
            FREE_DAILY_PROVIDERS,
            load_verified_daily_market_truth,
        )

        payload = _single_nested_machine_payload(
            output,
            schema=_FREE_STOCK_DAILY_RESULT_SCHEMA,
        )
        if payload is None:
            raise ValueError("free daily receipt is missing")
        target = str(payload.get("target_date") or "")
        expected_target = str(
            task.get("_scheduler_target_trade_date") or target
        )
        if (
            payload.get("status") != "COMPLETE"
            or payload.get("source") not in FREE_DAILY_PROVIDERS
            or payload.get("qmt_attestation_claimed") is not False
            or payload.get("database_writes") is not True
            or target != expected_target
            or _is_hex(payload.get("row_hash"), 64) is False
            or _is_hex(payload.get("receipt_id"), 64) is False
        ):
            raise ValueError("free daily receipt identity differs")
        if target != authoritative_closed_trade_date(engine, now=now):
            raise ValueError("free daily target differs from closed session")
        with engine.connect() as connection:
            truth = load_verified_daily_market_truth(
                connection,
                start_date=target,
                end_date=target,
                decision_known_at=now,
            )
        if (
            truth.provider != payload["source"]
            or truth.receipt_id != payload["receipt_id"]
            or truth.target_date != target
            or truth.row_hash != payload["row_hash"]
            or truth.row_count != int(payload["row_count"])
            or truth.code_count != int(payload["code_count"])
        ):
            raise ValueError("free daily persisted readback differs")
        return SchedulerValidationResult(
            checked=True,
            ok=True,
            message=(
                "free daily receipt and persisted partition verified: "
                f"date={target} rows={truth.row_count} "
                f"codes={truth.code_count} source={truth.provider}"
            ),
        )
    except Exception as exc:
        return SchedulerValidationResult(
            checked=True,
            ok=False,
            message=(
                "free daily collection validation failed: "
                + type(exc).__name__
            ),
        )


def _validate_free_index_daily_result(
    task: Mapping[str, Any],
    *,
    engine: Engine,
    started_at: datetime,
    now: datetime,
    output: str | None,
) -> SchedulerValidationResult:
    try:
        from server.common.index_daily_publication import (
            FREE_INDEX_RESULT_SCHEMA,
            PUBLIC_INDEX_DAILY_CODES,
            index_scope_fingerprint,
            load_verified_index_daily_bars,
        )
        from server.common.kline_data import get_kline_engine

        current = _single_nested_machine_payload(output, schema=FREE_INDEX_RESULT_SCHEMA)
        if current is not None:
            target = str(current.get("target_date") or "")
            latest = authoritative_closed_trade_date(
                engine, now=started_at, close_ready_time=time(15, 35),
            )
            expected_target = str(task.get("_scheduler_target_trade_date") or latest or "")
            repair_codes = task.get("_index_repair_codes")
            if repair_codes:
                if (
                    task.get("_trigger_source") != "manual"
                    or not set(repair_codes).issubset(PUBLIC_INDEX_DAILY_CODES)
                    or not latest or target > latest
                ):
                    raise ValueError("invalid exact index recovery scope")
                expected = sorted(set(repair_codes))
            else:
                expected = sorted(PUBLIC_INDEX_DAILY_CODES)
                if expected_target != latest:
                    raise ValueError("invalid scheduled index target")
            if (
                target != expected_target
                or current.get("status") != "COMPLETE"
                or current.get("provider") != "tencent_east_verified"
                or current.get("qmt_attestation_claimed") is not False
                or not isinstance(current.get("database_writes"), bool)
                or current.get("missing_codes") != []
                or current.get("requested_codes") != expected
                or current.get("verified_codes") != expected
            ):
                raise ValueError("index coverage differs from dispatch")
            bars = load_verified_index_daily_bars(
                engine, get_kline_engine(), sessions=[target], codes=expected,
                as_of=now, deadline=monotonic() + 15,
            )
            if (sorted(bar["index_code"] for bar in bars) != expected
                    or index_scope_fingerprint(bars) != current.get("proof_sha256")):
                raise ValueError("persisted index coverage differs")
            return SchedulerValidationResult(
                checked=True, ok=True,
                message=f"verified index coverage: date={target} codes={len(bars)}",
            )
        payload = _single_nested_machine_payload(
            output,
            schema=_FREE_INDEX_DAILY_RESULT_SCHEMA,
        )
        if payload is None:
            raise ValueError("free index receipt is missing")
        target = str(payload.get("target_date") or "")
        expected_target = str(
            task.get("_scheduler_target_trade_date") or target
        )
        if (
            payload.get("status") != "COMPLETE"
            or payload.get("provider") != "tencent_east_verified"
            or payload.get("qmt_attestation_claimed") is not False
            or payload.get("database_writes") is not True
            or payload.get("missing_codes") != []
            or target != expected_target
            or target
            != authoritative_closed_trade_date(engine, now=now)
            or int(payload.get("expected_count") or 0)
            != int(payload.get("code_count") or 0)
            or _is_hex(payload.get("receipt_id"), 64) is False
        ):
            raise ValueError("free index receipt identity differs")
        with engine.connect() as connection:
            actual = connection.execute(
                text(
                    "SELECT COUNT(*) AS row_count,"
                    "COUNT(DISTINCT index_code) AS code_count "
                    "FROM sm_index_kline "
                    "WHERE trade_date=:target AND k_type=1"
                ),
                {"target": target},
            ).mappings().one()
            persisted = connection.execute(
                text(
                    "SELECT status,detail_json FROM "
                    "acquisition_partition_state "
                    "WHERE dataset='index_daily' "
                    "AND source='tencent_east_verified' "
                    "AND target_date=:target "
                    "AND partition_key='__index_daily_partition__'"
                ),
                {"target": target},
            ).mappings().one_or_none()
            if persisted is None or persisted["status"] != "complete":
                raise ValueError("free index partition receipt is missing")
            detail = json.loads(str(persisted["detail_json"] or ""))
        unsigned = dict(detail)
        receipt_id = str(unsigned.pop("receipt_id") or "")
        if (
            detail.get("schema") != _FREE_INDEX_DAILY_RECEIPT_SCHEMA
            or receipt_id != canonical_sha256(unsigned)
            or receipt_id != payload["receipt_id"]
            or detail.get("status") != "complete"
            or int(detail.get("row_count") or 0)
            != int(actual["row_count"] or 0)
            or int(detail.get("code_count") or 0)
            != int(actual["code_count"] or 0)
        ):
            raise ValueError("free index persisted readback differs")
        return SchedulerValidationResult(
            checked=True,
            ok=True,
            message=(
                "free index receipt and persisted partition verified: "
                f"date={target} rows={actual['row_count']} "
                f"codes={actual['code_count']}"
            ),
        )
    except Exception as exc:
        return SchedulerValidationResult(
            checked=True,
            ok=False,
            message=(
                "free index collection validation failed: "
                + type(exc).__name__
            ),
        )


def validate_scheduler_task_result(
    task: Mapping[str, Any],
    *,
    engine: Engine,
    started_at: datetime | None = None,
    now: datetime | None = None,
    output: str | None = None,
) -> SchedulerValidationResult:
    task_type = str(task.get("task_type") or "").strip()
    if (task_type == "trading_v3_premarket_review"
            and task.get("script_path") == "tools/run_trading_v3_decision.py"):
        from server.trading_v3.premarket_deadline import SCHEMA, valid_premarket_deadline_receipt

        receipt = _single_nested_machine_payload(output, schema=SCHEMA)
        if receipt is not None:
            started = started_at
            if started is not None and started.tzinfo is not None:
                started = started.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
            ok = valid_premarket_deadline_receipt(receipt)
            if ok:
                observed = datetime.fromisoformat(receipt["observed_at"])
                ok = started is not None and started.date() == observed.date() and started <= observed
            return SchedulerValidationResult(True, ok, "premarket cutoff control receipt checked")
    if task_type == "strategy_external_overlay":
        from server.common.frozen_strategy_pool_work import PREMARKET_POOL_WORK_REF_SCHEMA

        item = _single_nested_machine_payload(output, schema=PREMARKET_POOL_WORK_REF_SCHEMA) or {}
        ok = (
            task.get("script_path") == "tools/run_strategy_external_overlay.py"
            and item.get("run_uid") == task.get("_scheduler_history_run_uid")
            and item.get("build_sha") == task.get("_scheduler_expected_build_sha")
            and item.get("trade_date") == task.get("_scheduler_target_trade_date")
            and re.fullmatch(r"[0-9a-f]{64}", str(item.get("sha256") or "")) is not None
            and type(item.get("bytes")) is int and item["bytes"] > 0
            and item.get("automatic_real_order_submission") is False
            and item.get("real_order_authority") is False
        )
        return SchedulerValidationResult(True, ok, "premarket score work reference checked")
    if task_type == PREMARKET_EXTERNAL_TASK_TYPE:
        from server.common.authoritative_market_clock import (
            STRATEGY_POOL_PREMARKET_REVISION_TIME, resolve_strategy_pool_decision_slot,
        )

        try:
            receipt = _single_nested_machine_payload(output, schema=PREMARKET_EXTERNAL_SNAPSHOT_SCHEMA)
            if receipt is None or task.get("script_path") != "tools/refresh_external_market_context.py":
                raise ValueError("external market scheduler receipt is missing")
            captured_at, _report = validate_premarket_external_market_receipt(
                receipt, expected_execution_session=task.get("_scheduler_premarket_execution_session"),
            )
            decision = datetime.combine(captured_at.date(), STRATEGY_POOL_PREMARKET_REVISION_TIME)
            current = now or datetime.now(PRODUCTION_TIMEZONE)
            started = (
                started_at.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
                if started_at is not None and started_at.tzinfo is not None else started_at
            )
            capture_start = datetime.combine(captured_at.date(), PREMARKET_EXTERNAL_CAPTURE_TIME)
            if started is None or not capture_start <= started <= captured_at:
                raise ValueError("external market scheduler start time differs")
            slot = resolve_strategy_pool_decision_slot(
                engine, data_trade_date=str(task.get("_scheduler_target_trade_date") or ""),
                phase="PREMARKET_REVISION", evaluated_at=decision,
            )
            if slot.scheduled_at.replace(tzinfo=None) != decision:
                raise ValueError("external market scheduler execution session differs")
            verified = load_verified_premarket_external_market_context(
                engine, receipt=receipt, cutoff=decision, finished_at=current,
            )
            return SchedulerValidationResult(
                checked=True, ok=True, message=f"external market snapshot verified: {verified['snapshot_id']}",
            )
        except Exception as exc:
            return SchedulerValidationResult(
                checked=True, ok=False, message=f"external market snapshot validation failed: {type(exc).__name__}",
            )
    if (task_type == "analysis_premarket_external"
            and task.get("script_path") == "tools/run_premarket_theme_forecast.py"):
        from biz.premarket.theme_forecast import (
            PREMARKET_CUTOFF, PREMARKET_DEADLINE, PREMARKET_PUBLICATION_SCHEMA,
            premarket_theme_publication_receipt,
        )
        from server.common.authoritative_market_clock import authoritative_elapsed_trade_date
        from server.common.qmt_datadir_daily_coverage import load_daily_manifest

        try:
            current = now or datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)
            started = started_at or current
            if current.tzinfo:
                current = current.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
            if started.tzinfo:
                started = started.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
            session = started.date().isoformat()
            if (task.get("_scheduler_target_trade_date") != session
                    or not PREMARKET_CUTOFF <= started.time() < PREMARKET_DEADLINE):
                raise ValueError("09:08 dispatch clock differs")
            source = authoritative_elapsed_trade_date(engine, now=started)
            receipt = _single_nested_machine_payload(output, schema=PREMARKET_PUBLICATION_SCHEMA)
            persisted = premarket_theme_publication_receipt(
                engine, session_date=session, source_trade_date=source, now=current,
            )
            if receipt != persisted:
                raise ValueError("09:08 durable forecast receipt differs")
            manifest = load_daily_manifest(
                engine, source, decision_known_at=datetime.combine(started.date(), PREMARKET_CUTOFF),
                manifest_hash=persisted["source_daily_manifest_hash"], verify_rows=False,
            )
            if not manifest:
                raise ValueError("09:08 daily manifest identity is unavailable")
            return SchedulerValidationResult(checked=True, ok=True,
                message=f"verified 09:08 browser publication: date={session} themes={persisted['theme_count']}")
        except Exception as exc:
            return SchedulerValidationResult(checked=True, ok=False,
                message=f"09:08 browser publication validation failed: {type(exc).__name__}")
    if task_type == "market_overview_daily" and task.get("_limit_ladder_only") is True:
        from server.common.kline_data import get_kline_engine
        from server.common.market_close_ladder import CAPTURE_SCHEMA, verify_market_close_ladder_capture

        try:
            target = date.fromisoformat(str(task.get("_scheduler_target_trade_date") or ""))
            current = now or datetime.now(PRODUCTION_TIMEZONE)
            receipt = _single_nested_machine_payload(output, schema=CAPTURE_SCHEMA)
            if (task.get("_trigger_source") != "manual_ladder" or not receipt
                    or receipt.get("status") != "COMPLETE"
                    or type(receipt.get("reused")) is not bool
                    or receipt.get("trade_date") != target.isoformat()):
                raise ValueError("close-pool output does not match exact manual scope")
            persisted = verify_market_close_ladder_capture(get_kline_engine(), target, now=current)
            if any(receipt.get(key) != value for key, value in persisted.items()):
                raise ValueError("close-pool capture differs from durable receipt")
            return SchedulerValidationResult(
                checked=True, ok=True,
                message=f"verified close ladder: date={target} sample_count={persisted['sample_count']}",
            )
        except Exception as exc:
            return SchedulerValidationResult(checked=True, ok=False,
                message=f"close ladder capture validation failed: {type(exc).__name__}")
    if task_type == _FREE_INDEX_DAILY_TASK_TYPE:
        current = now or datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)
        return _validate_free_index_daily_result(
            task,
            engine=engine,
            started_at=started_at or current,
            now=current,
            output=output,
        )
    if task_type == _FREE_STOCK_DAILY_TASK_TYPE:
        current = now or datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)
        return _validate_free_stock_daily_result(
            task,
            engine=engine,
            started_at=started_at or current,
            now=current,
            output=output,
        )
    if task_type == "qmt_strategy_simulation_daily":
        current = now or datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)
        return _validate_qmt_simulation_result(
            task, engine=engine, output=output,
            started_at=started_at or current, now=current,
        )
    candidate = _collector_machine_payload(output)
    if candidate and candidate.get("schema") == "probiga.minute-acquisition-result.v1":
        current = now or datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)
        return _validate_minute_reuse(task, engine=engine, started_at=started_at or current,
                                      now=current, output=output)
    if task_type in _PUBLIC_MINUTE_TASKS:
        current = now or datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)
        return _validate_public_minute_result(
            task, engine=engine, started_at=started_at or current, now=current, output=output,
        )
    if task_type == "intraday_capital_flow_fast":
        current = now or datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)
        return _validate_intraday_flow_result(
            task, engine=engine, started_at=started_at or current,
            now=current, output=output,
        )
    requirements = TASK_OUTPUT_REQUIREMENTS.get(task_type)
    exact_v3_receipt = task_type in TRADING_V3_DECISION_TASK_TYPES
    exact_research_receipt = task_type == _RESEARCH_POOL_TASK_TYPE
    exact_qmt_announcement_receipt = task_type in _QMT_ANNOUNCEMENT_RECEIPT_TASK_TYPES
    exact_membership_receipt = task_type == _QMT_MEMBERSHIP_TASK_TYPE
    exact_analysis_evidence = task_type in {
        _TARGET_TURNOVER_TASK_TYPE,
        _UPPER_EVIDENCE_TASK_TYPE,
    }
    exact_provider_receipt = task_type in HOT_RANK_SOURCE_TASK_TYPES or task_type in {
        "etf_forward_daily",
        "stock_dividend_eastmoney",
        "notice_eastmoney",
        _NOTICE_HISTORY_TASK_TYPE,
        "sim_trade_signal_prepare",
        "eastmoney_concept_current",
        "eastmoney_concept_kline",
        "eastmoney_concept_minute",
        "hot_rank_ths",
        "hot_concept",
        "sector_heat_east",
        "news_sync",
        "qmt_stock_daily_canonical",
        "qmt_stock_minute_canonical",
        "qmt_index_current",
        "qmt_index_kline",
        "qmt_index_minute",
        "alist_daily",
        "alist_info",
        "qmt_stock_minute_flow_canonical",
        _QMT_CANONICAL_HISTORY_REPAIR_TASK_TYPE,
        _LINUX_RECENT_DATA_GAP_REPAIR_TASK_TYPE,
        "eastmoney_concept_flow_snapshot",
        _CAPITAL_FLOW_BATCH_TASK_TYPE,
    }
    if task_type == "sector_heat_east":
        # The formal sector receipt replaces the legacy DATE= marker and
        # validates the exact 31+128 fixed provider inventory below.
        requirements = ()
    if task_type in {"hot_rank_ths", "hot_concept"}:
        # The formal receipt verifies the exact provider payload, atomic batch,
        # per-source inventory and persisted row hash below.
        requirements = ()
    if task_type in HOT_RANK_SOURCE_TASK_TYPES:
        # These source-specific receipts prove exact Top100 ranks, date-source
        # capability, one atomic batch and an independent persisted readback.
        requirements = ()
    if task_type in _EASTMONEY_ALIST_TASK_DATASETS:
        # Exact provider receipts support an authoritative empty session and
        # replace the legacy non-empty table threshold.
        requirements = ()
    if _analysis_web_manual_profile_is_exact(task):
        requirements = TASK_OUTPUT_REQUIREMENTS["analysis_morning_strict"]
    if (
        not requirements
        and not exact_v3_receipt
        and not exact_research_receipt
        and not exact_qmt_announcement_receipt
        and not exact_provider_receipt
        and not exact_membership_receipt
        and not exact_analysis_evidence
    ):
        return SchedulerValidationResult(checked=False, ok=True, message="no data validation configured")

    shanghai_now = datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)
    started_at = started_at or shanghai_now
    now = now or shanghai_now
    messages: list[str] = []
    try:
        if task_type == _TARGET_TURNOVER_TASK_TYPE:
            ok, message = _validate_target_turnover_scheduler_receipt(
                task,
                engine=engine,
                output=output,
            )
            return SchedulerValidationResult(
                checked=True,
                ok=ok,
                message=message,
            )
        if task_type == _UPPER_EVIDENCE_TASK_TYPE:
            ok, message = _validate_upper_evidence_scheduler_receipt(
                task,
                engine=engine,
                output=output,
            )
            return SchedulerValidationResult(
                checked=True,
                ok=ok,
                message=message,
            )
        release_target_date = _release_target_date_from_task(task)
        flow_target_date = release_target_date
        if (
            task_type == _CAPITAL_FLOW_BATCH_TASK_TYPE
            and task.get("_trigger_source") == "scheduled"
            and task.get("_scheduler_target_available") is True
            and task.get("_scheduler_historical_recovery") is True
        ):
            raw_target = str(task.get("_scheduler_target_trade_date") or "")
            flow_target_date = date.fromisoformat(raw_target)
            if flow_target_date.isoformat() != raw_target or flow_target_date >= started_at.date():
                raise ValueError("capital_flow_batch_fast: scheduled historical target is invalid")
        capital_flow_payload = (
            _capital_flow_batch_payload(output)
            if task_type == _CAPITAL_FLOW_BATCH_TASK_TYPE
            else None
        )
        capital_flow_execution = (
            _capital_flow_execution_payload(capital_flow_payload)
            if isinstance(capital_flow_payload, Mapping)
            else None
        )
        direct_flow_receipt = bool(
            isinstance(capital_flow_payload, Mapping)
            and capital_flow_payload.get("schema")
            == _DIRECT_CAPITAL_FLOW_RESULT_SCHEMA
        )
        historical_flow_receipt = bool(
            isinstance(capital_flow_execution, Mapping)
            and capital_flow_execution.get("target_kind") == "historical"
            and capital_flow_execution.get("mode")
            in {
                _CAPITAL_FLOW_EXECUTION_VERIFIED_EXISTING,
                _CAPITAL_FLOW_EXECUTION_HISTORICAL_REPAIR,
            }
            or direct_flow_receipt
            and release_target_date is not None
        )
        staged_initial = None
        if task_type == "analysis_fast" and task.get("_scheduler_pipeline_phase") == "INITIAL":
            from server.common.formal_score_publication import FORMAL_SCORE_WORK_SCHEMA

            staged_initial = _single_nested_machine_payload(output, schema=FORMAL_SCORE_WORK_SCHEMA)
            if staged_initial is not None and (
                type(staged_initial.get("analysis_count")) is not int
                or staged_initial["analysis_count"] < requirements[0].min_rows
            ):
                raise ValueError("prepared analysis score universe is incomplete")
        governance_replay = None
        if task_type == "strategy_governance_daily":
            from tools.run_strategy_governance_daily import validated_canonical_governance_replay

            output_lines = str(output or "").strip().splitlines()
            if len(output_lines) == 1:
                try:
                    governance_output = json.loads(output_lines[0])
                except ValueError:
                    governance_output = None
                if isinstance(governance_output, dict):
                    governance_replay = validated_canonical_governance_replay(governance_output)
            if governance_replay is not None:
                if (
                    governance_replay["build_commit_sha"] != task.get("_scheduler_expected_build_sha")
                    or governance_replay["trade_date"] != task.get("_scheduler_target_trade_date")
                ):
                    raise ValueError("canonical governance replay differs from the scheduled scope")
                flow_target_date = date.fromisoformat(governance_replay["trade_date"])
        # Staged scores and finance seals are verified by their exact readers
        # below; an unrelated history scan cannot prove their completeness.
        for requirement in (() if staged_initial is not None or task_type == "stock_finance" else requirements or ()):
            effective_requirement = (
                replace(requirement, require_fresh=False)
                if (
                    governance_replay is not None
                    or task_type == _CAPITAL_FLOW_BATCH_TASK_TYPE
                    and (historical_flow_receipt or direct_flow_receipt)
                )
                else requirement
            )
            ok, message = _validate_requirement(
                engine,
                effective_requirement,
                started_at=started_at,
                now=now,
                output=output,
                target_date_override=flow_target_date,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(checked=True, ok=False, message=message)
        if exact_membership_receipt:
            release_verification = _membership_verification_requested(task)
            if release_verification:
                if str(task.get("_trigger_source") or "") == "release_catchup":
                    target = release_target_date
                else:
                    target = date.fromisoformat(str(task["_scheduler_target_trade_date"]))
                    if target >= started_at.date():
                        raise ValueError("membership historical target is not before execution")
                if target is None:
                    raise ValueError(
                        "qmt_membership_snapshot: release target date is missing"
                    )
                payload = _qmt_membership_verification_payload(output)
                receipt_time_field = "verified_at"
            else:
                raw_target = authoritative_closed_trade_date(
                    engine,
                    now=now,
                    close_ready_time=time(15, 10),
                )
                try:
                    target = date.fromisoformat(raw_target)
                except ValueError as exc:
                    raise ValueError(
                        "qmt_membership_snapshot: authoritative publication "
                        "target is unavailable"
                    ) from exc
                if target.isoformat() != raw_target:
                    raise ValueError(
                        "qmt_membership_snapshot: authoritative publication "
                        "target is invalid"
                    )
                payload = _qmt_membership_publication_payload(output)
                receipt_time_field = "published_at"
            if payload is None:
                raise ValueError(
                    "qmt_membership_snapshot: exact persisted receipt is missing"
                )
            from integrations.bigqmt.membership_snapshot import (
                verify_existing_membership_snapshot,
            )
            from tools.sync_bigqmt_reference import (
                validate_membership_publication_receipt,
                validate_membership_verification_receipt,
            )

            disposition = (
                validate_membership_verification_receipt(
                    dict(payload),
                    0,
                    expected_snapshot_date=target.isoformat(),
                )
                if release_verification
                else validate_membership_publication_receipt(
                    dict(payload),
                    0,
                    expected_snapshot_date=target.isoformat(),
                )
            )
            if disposition != "complete":
                raise ValueError(
                    "qmt_membership_snapshot: exact persisted receipt is incomplete"
                )
            verified_at = _machine_timestamp(payload.get(receipt_time_field))
            if (
                verified_at is None
                or verified_at < started_at - timedelta(minutes=5)
                or verified_at > now + timedelta(minutes=5)
            ):
                raise ValueError(
                    "qmt_membership_snapshot: verification receipt is not fresh"
                )
            proof = verify_existing_membership_snapshot(
                engine,
                snapshot_date=target,
                decision_known_at=now,
            )
            if payload.get("proof") != proof:
                raise ValueError(
                    "qmt_membership_snapshot: persisted exact proof differs from receipt"
                )
            messages.append(
                "qmt_membership_snapshot exact immutable snapshot verified: "
                f"date={target.isoformat()} "
                f"concept_relations={int(proof['concept_relation_count'])} "
                f"industry_relations={int(proof['industry_relation_count'])}"
            )
        if task_type == _CAPITAL_FLOW_BATCH_TASK_TYPE:
            payload = capital_flow_payload
            if payload is None or scheduler_output_status(
                task,
                output,
                return_code=0,
            ) != "success":
                raise ValueError(
                    "capital_flow_batch_fast: exact machine receipt is invalid"
                )
            target_date = date.fromisoformat(str(payload["trade_date"]))
            if (
                flow_target_date is not None
                and target_date != flow_target_date
            ):
                raise ValueError(
                    "capital_flow_batch_fast: receipt date differs from scheduler target"
                )
            expected_build_sha = str(
                task.get("_scheduler_expected_build_sha") or ""
            ).strip().lower()
            if (
                not _is_hex(expected_build_sha, 40)
                or expected_build_sha == "0" * 40
                or str(payload.get("build_sha") or "").strip().lower()
                != expected_build_sha
            ):
                raise ValueError(
                    "capital_flow_batch_fast: receipt build differs from scheduler"
                )
            if direct_flow_receipt:
                verified_at = _machine_timestamp(payload.get("verified_at"))
                if (
                    verified_at is None
                    or verified_at < started_at - timedelta(minutes=5)
                    or verified_at > now + timedelta(minutes=5)
                ):
                    raise ValueError(
                        "capital_flow_batch_fast: direct QMT receipt is not fresh "
                        "for this scheduler run"
                    )
                mode = str(payload.get("verification_mode") or "")
            else:
                generated_at = _machine_timestamp(payload.get("generated_at"))
                captured_at = _machine_timestamp(payload.get("captured_at"))
                if (
                    generated_at is None
                    or captured_at is None
                    or generated_at < started_at - timedelta(minutes=5)
                    or generated_at > now + timedelta(minutes=5)
                    or captured_at < started_at - timedelta(minutes=5)
                    or captured_at > now + timedelta(minutes=5)
                ):
                    raise ValueError(
                        "capital_flow_batch_fast: receipt is not fresh for this "
                        "scheduler run"
                    )
                mode = str(payload.get("execution_mode") or "")
            trigger_source = str(task.get("_trigger_source") or "").strip()
            if direct_flow_receipt and target_date == now.date():
                if now.time() < _DIRECT_CAPITAL_FLOW_READY_TIME:
                    raise ValueError(
                        "capital_flow_batch_fast: direct QMT target is not close-ready"
                    )
            elif direct_flow_receipt and target_date < now.date():
                if trigger_source != "release_catchup":
                    raise ValueError(
                        "capital_flow_batch_fast: historical direct QMT target "
                        "requires release verification"
                    )
            elif direct_flow_receipt:
                raise ValueError(
                    "capital_flow_batch_fast: receipt target is newer than scheduler date"
                )
            elif target_date == now.date():
                if (
                    now.time() < _CAPITAL_FLOW_LIVE_READY_TIME
                    or mode != _CAPITAL_FLOW_EXECUTION_CURRENT_LIVE
                ):
                    raise ValueError(
                        "capital_flow_batch_fast: latest target requires current live refresh"
                    )
            elif target_date < now.date():
                if (
                    flow_target_date is None
                    or mode
                    not in {
                        _CAPITAL_FLOW_EXECUTION_VERIFIED_EXISTING,
                        _CAPITAL_FLOW_EXECUTION_HISTORICAL_REPAIR,
                    }
                ):
                    raise ValueError(
                        "capital_flow_batch_fast: historical target requires scheduler-bound reuse"
                    )
            else:
                raise ValueError(
                    "capital_flow_batch_fast: receipt target is newer than scheduler date"
                )
            persisted_ok, persisted_message = (
                _validate_capital_flow_persisted_receipt(engine, payload)
            )
            if not persisted_ok:
                raise ValueError(persisted_message)
            messages.append(persisted_message)
            messages.append(
                "capital_flow_batch_fast exact partition receipt verified: "
                f"date={target_date.isoformat()} rows={int(payload['row_count'])} "
                f"mode={mode}"
            )
        if task_type in (
            {"capital_flow_batch_fast"}
            | ANALYSIS_POOL_PUBLISHER_TASK_TYPES
        ):
            target_requirement = (requirements or ())[0]
            target_date = flow_target_date or _resolve_target_date(
                engine,
                target_requirement,
                started_at=started_at,
                now=now,
                output=output,
            )
            ok, message = _validate_daily_universe_coverage(
                engine,
                task_type=task_type,
                target_date=target_date,
                decision_known_at=now,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type in ANALYSIS_POOL_PUBLISHER_TASK_TYPES:
            target_requirement = (requirements or ())[0]
            target_date = release_target_date or _resolve_target_date(
                engine,
                target_requirement,
                started_at=started_at,
                now=now,
                output=output,
            )
            # Verify membership once against the sealed score's original
            # decision time, even if the target-day capture arrives later.
            ok, message = _validate_analysis_strategy_pool(
                engine,
                target_date=target_date,
                started_at=started_at,
                now=now,
                scheduler_run_uid=str(
                    task.get("_scheduler_history_run_uid") or ""
                ),
                expected_build_sha=str(
                    task.get("_scheduler_expected_build_sha") or ""
                ),
                output=output,
                expected_initial_cutoff=(
                    task.get("_scheduler_pipeline_decision_at")
                    if task.get("_scheduler_pipeline_phase") == "INITIAL" else None
                ),
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type in {"stock_snapshot_daily", "market_overview_daily"}:
            target_date = _extract_output_date(output)
            if target_date is None:
                raise ValueError(
                    f"{task_type}: task output is missing one unambiguous "
                    "DATE=YYYY-MM-DD marker"
                )
            if (
                release_target_date is not None
                and target_date != release_target_date
            ):
                raise ValueError(
                    f"{task_type}: output date differs from release target"
                )
            ok, message = _validate_daily_universe_coverage(
                engine,
                task_type=task_type,
                target_date=target_date,
                decision_known_at=now,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type == "stock_finance":
            ok, message = _validate_finance_scheduler_coverage(
                engine,
                started_at=started_at,
                now=now,
                target_date=release_target_date,
                output=output,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if exact_qmt_announcement_receipt:
            payload = _single_nested_machine_payload(
                output,
                schema=_QMT_ANNOUNCEMENT_TASK_SCHEMA,
            )
            if payload is None:
                raise ValueError(
                    f"{task_type}: exact task receipt is missing"
                )
            disposition = _validate_qmt_announcement_scheduler_receipt(
                task, payload, 0, started_at=started_at, now=now, engine=engine,
            )
            if disposition != "complete":
                raise ValueError(
                    f"{task_type}: exact task receipt is incomplete"
                )
            messages.append(
                f"{task_type} exact publication verified: "
                f"date={payload.get('trade_date') or payload.get('coverage_target_date') or payload.get('window_end')}"
            )
        if exact_research_receipt:
            payload = _single_nested_machine_payload(
                output,
                schema=_RESEARCH_POOL_TASK_SCHEMA,
            )
            target_text = str(
                task.get("_scheduler_target_trade_date") or ""
            ).strip()
            try:
                target_date = date.fromisoformat(target_text)
            except ValueError as exc:
                raise ValueError(
                    "trading_v3_research_pool: scheduler target is invalid"
                ) from exc
            if (
                payload is None
                or payload.get("status") != "completed"
                or str(
                    payload.get("target_trade_date")
                    or payload.get("trade_date")
                    or ""
                )
                != target_date.isoformat()
            ):
                raise ValueError(
                    "trading_v3_research_pool: exact task receipt is invalid"
                )
            from server.trading_v3.research_pool import read_research_pool

            pool = read_research_pool(target_date, now=now)
            readback = payload.get("readback")
            if not isinstance(readback, Mapping):
                raise ValueError(
                    "trading_v3_research_pool: readback receipt is missing"
                )
            fingerprint = str(payload.get("input_fingerprint") or "").lower()
            if (
                pool.get("pool_readable") is not True
                or pool.get("status") not in {"READY", "EMPTY"}
                or pool.get("trade_date") != target_date.isoformat()
                or not _is_hex(fingerprint, 64)
                or pool.get("input_fingerprint") != fingerprint
                or readback.get("input_fingerprint") != fingerprint
                or readback.get("artifact_sha256") != pool.get("artifact_sha256")
                or readback.get("payload_file_sha256")
                != pool.get("payload_file_sha256")
                or readback.get("status") != pool.get("status")
            ):
                raise ValueError(
                    "trading_v3_research_pool: exact publication readback differs"
                )
            messages.append(
                "trading_v3_research_pool exact publication verified: "
                f"date={target_date.isoformat()} status={pool['status']} "
                f"input_fingerprint={fingerprint}"
            )
        if exact_v3_receipt:
            ok, message = _validate_trading_v3_decision_receipt(
                engine,
                output=output,
                started_at=started_at,
                release_target_date=release_target_date,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type == "etf_forward_daily":
            ok, message = _validate_etf_forward_receipt(
                engine,
                output=output,
                now=now,
                release_target_date=release_target_date,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type == "stock_dividend_eastmoney":
            ok, message = _validate_dividend_eastmoney_receipt(
                engine,
                output=output,
                now=now,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type == "notice_eastmoney":
            ok, message = _validate_notice_eastmoney_receipt(
                engine,
                task=task,
                output=output,
                started_at=started_at,
                now=now,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type == _NOTICE_HISTORY_TASK_TYPE:
            ok, message = _validate_notice_history_repair_receipt(
                task,
                engine=engine,
                output=output,
                started_at=started_at,
                now=now,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type == "sim_trade_signal_prepare":
            ok, message = _validate_sim_trade_prepare_receipt(
                engine,
                output=output,
                started_at=started_at,
                now=now,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type in _EASTMONEY_CONCEPT_TASK_DATASETS:
            ok, message = _validate_eastmoney_concept_market_receipt(
                engine,
                task_type=task_type,
                output=output,
                started_at=started_at,
                now=now,
                release_target_date=release_target_date,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type == "eastmoney_concept_flow_snapshot":
            payload = _eastmoney_concept_flow_payload(output)
            try:
                from server.common.qmt_attestation_contract import canonical_digest
                from tools.fetch_concept_flow_datacenter import (
                    read_native_concept_flow,
                    read_persisted_concept_flow_codes,
                    validate_task_result,
                )

                disposition = validate_task_result(
                    dict(payload),
                    0,
                    expected_session=(
                        release_target_date.isoformat()
                        if release_target_date is not None
                        else ""
                    ),
                ) if payload is not None else None
                if disposition not in {"complete", "degraded"}:
                    raise ValueError("exact concept-flow receipt is missing")
                manifest = payload.get("manifest")
                if not isinstance(manifest, Mapping):
                    raise ValueError("result manifest is missing")
                captured_at = _machine_timestamp(manifest.get("captured_at"))
                if (
                    captured_at is None
                    or captured_at < started_at - timedelta(minutes=5)
                    or captured_at > now + timedelta(minutes=5)
                ):
                    raise ValueError("receipt is not fresh for this scheduler run")
                source_date = date.fromisoformat(str(manifest.get("source_date") or ""))
                if (
                    release_target_date is not None
                    and (
                        source_date != release_target_date
                        or payload.get("source_date")
                        != release_target_date.isoformat()
                    )
                ):
                    raise ValueError(
                        "receipt/source date differs from release target"
                    )
                expected_count = int(manifest["row_count"])
                if disposition == "degraded":
                    from tools.eastmoney_concept_flow_history import content_hash, published_roster

                    native = manifest["native_history"]
                    roster, roster_content_hash, roster_receipt = published_roster(
                        engine, source_date.isoformat(), now, history_id=native["roster_receipt"]["history_id"],
                    )
                    with engine.connect() as connection:
                        rows = read_native_concept_flow(
                            connection, source_date=source_date, expected_count=expected_count,
                        )
                    codes = [row["index_code"] for row in rows]
                    missing = {row["code"] for row in native["missing"]}
                    if (
                        canonical_digest(roster) != native["roster_code_set_hash"]
                        or roster_content_hash != native["roster_content_hash"]
                        or roster_receipt != native["roster_receipt"]
                        or set(roster) != set(codes) | missing or set(codes) & missing
                        or any(row["stock_code"] or row["stock_name"] for row in rows)
                        or content_hash(rows) != native["database_content_hash"]
                    ):
                        raise ValueError("persisted native concept-flow evidence differs")
                else:
                    codes = read_persisted_concept_flow_codes(
                        engine, source_date=source_date, expected_count=expected_count,
                    )
                if (
                    len(codes) != expected_count
                    or len(codes) != len(set(codes))
                    or any(not code for code in codes)
                    or codes != sorted(codes)
                    or canonical_digest(codes) != manifest.get("code_set_hash")
                ):
                    raise ValueError("persisted concept-flow snapshot differs")
            except Exception as exc:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=(
                        "eastmoney_concept_flow_snapshot: persisted exact "
                        f"coverage invalid: {exc}"
                    ),
                )
            messages.append(
                "eastmoney_concept_flow_snapshot exact persisted coverage "
                f"verified: date={source_date.isoformat()} rows={len(codes)}"
            )
        if task_type in {"hot_rank_ths", "hot_concept"}:
            ok, message = _validate_ths_hot_receipt(
                engine,
                task_type=task_type,
                output=output,
                started_at=started_at,
                now=now,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type == HOT_RANK_SINA_TASK_TYPE:
            return SchedulerValidationResult(
                checked=True,
                ok=False,
                message=(
                    "hot_rank_sina: provider attention semantics are "
                    f"unverifiable ({SINA_ATTENTION_DATA_BLOCK_REASON}); "
                    "PASS/readiness validation is prohibited"
                ),
            )
        if task_type in HOT_RANK_SOURCE_TASK_TYPES:
            payload = parse_hot_rank_receipt(output)
            try:
                if payload is None or hot_rank_receipt_disposition(
                    payload,
                    task_type=task_type,
                    return_code=0,
                ) != "success":
                    raise ValueError("exact PASS receipt is missing")
                inventory = validate_persisted_hot_rank_receipt(
                    engine,
                    payload,
                    started_at,
                    now,
                    expected_target_date=(
                        release_target_date.isoformat()
                        if release_target_date is not None
                        else None
                    ),
                )
            except Exception as exc:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=(
                        f"{task_type}: exact persisted source receipt invalid: "
                        f"{exc}"
                    ),
                )
            messages.append(
                (f"{task_type} exact native Top100 A-share projection verified: "
                 if task_type == "fetch_hot_rank_xq" else f"{task_type} exact persisted Top100 verified: ") +
                f"date={payload['requested_date']} "
                f"rows={int(inventory['row_count'])}" +
                (f" source_rows={payload['source_row_count']} excluded_funds={payload['excluded_security_count']}"
                 if task_type == "fetch_hot_rank_xq" else "")
            )
        if task_type == "sector_heat_east":
            ok, message = _validate_sector_heat_east_receipt(
                engine,
                output=output,
                started_at=started_at,
                now=now,
                release_target_date=release_target_date,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type == "news_sync":
            ok, message = _validate_news_sync_receipt(
                engine,
                output=output,
                started_at=started_at,
                now=now,
            )
            messages.append(message)
            if not ok:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=message,
                )
        if task_type in {
            "qmt_stock_daily_canonical",
            "qmt_stock_minute_canonical",
        }:
            payload = _qmt_datadir_payload(output)
            if payload is None:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: exact machine receipt is missing",
                )
            if payload.get("task_type") != task_type:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt dataset differs from task identity",
                )
            if (
                release_target_date is not None
                and payload.get("sessions")
                != [release_target_date.isoformat()]
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt session differs from release target",
                )
            try:
                from server.common.qmt_datadir_result import (
                    validate_persisted_result,
                )

                proof = validate_persisted_result(
                    engine,
                    task_type=task_type,
                    payload=payload,
                    expected_session=(
                        release_target_date.isoformat()
                        if release_target_date is not None
                        else ""
                    ),
                )
            except Exception as exc:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: persisted exact coverage invalid: {exc}",
                )
            messages.append(
                f"{task_type} exact persisted coverage verified: "
                f"sessions={len(proof['sessions'])} rows={proof['row_count']}"
            )
        if task_type == "qmt_index_current":
            payload = _qmt_index_edge_payload(output)
            if payload is None:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: exact machine receipt is missing",
                )
            if payload.get("dataset") != _QMT_INDEX_TASK_DATASETS[task_type]:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt dataset differs from task identity",
                )
            manifest = payload.get("manifest")
            if (
                release_target_date is not None
                and (
                    not isinstance(manifest, Mapping)
                    or manifest.get("sessions")
                    != [release_target_date.isoformat()]
                )
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt session differs from release target",
                )
            captured_at = (
                _machine_timestamp(manifest.get("captured_at"))
                if isinstance(manifest, Mapping)
                else None
            )
            if (
                captured_at is None
                or captured_at < started_at - timedelta(minutes=5)
                or captured_at > now + timedelta(minutes=5)
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt is not fresh for this scheduler run",
                )
            try:
                from tools.sync_qmt_index_edge import validate_persisted_result

                proof = validate_persisted_result(
                    engine,
                    payload,
                    now=now,
                    expected_session=(
                        release_target_date.isoformat()
                        if release_target_date is not None
                        else ""
                    ),
                )
            except Exception as exc:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: persisted exact coverage invalid: {exc}",
                )
            messages.append(
                f"{task_type} exact persisted coverage verified: "
                f"sessions={len(proof['sessions'])} rows={proof['row_count']}"
            )
        if task_type in {"qmt_index_kline", "qmt_index_minute"}:
            payload = _qmt_datadir_payload(output)
            if payload is None:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: exact machine receipt is missing",
                )
            if (
                release_target_date is not None
                and payload.get("sessions") != [release_target_date.isoformat()]
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt session differs from release target",
                )
            try:
                from server.common.qmt_datadir_result import (
                    validate_persisted_result as validate_datadir_result,
                )

                proof = validate_datadir_result(
                    engine,
                    task_type=task_type,
                    payload=payload,
                    expected_session=(
                        release_target_date.isoformat()
                        if release_target_date is not None
                        else ""
                    ),
                )
            except Exception as exc:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: persisted exact coverage invalid: {exc}",
                )
            messages.append(
                f"{task_type} exact persisted coverage verified: "
                f"sessions={len(proof['sessions'])} rows={proof['row_count']}"
            )
        if task_type in _EASTMONEY_ALIST_TASK_DATASETS:
            payload = _eastmoney_alist_payload(output)
            if payload is None:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: exact machine receipt is missing",
                )
            if (
                payload.get("dataset")
                != _EASTMONEY_ALIST_TASK_DATASETS[task_type]
                or payload.get("task_type") != task_type
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt dataset differs from task identity",
                )
            if (
                release_target_date is not None
                and payload.get("trade_date")
                != release_target_date.isoformat()
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt session differs from release target",
                )
            finished_at = _shanghai_machine_timestamp(payload.get("finished_at"))
            if (
                finished_at is None
                or finished_at < started_at - timedelta(minutes=5)
                or finished_at > now + timedelta(minutes=5)
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt is not fresh for this scheduler run",
                )
            try:
                from tools.sync_eastmoney_alist_exact import validate_persisted_result

                proof = validate_persisted_result(
                    engine,
                    payload,
                    now=now,
                    expected_session=(
                        release_target_date.isoformat()
                        if release_target_date is not None
                        else ""
                    ),
                )
            except Exception as exc:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: persisted exact coverage invalid: {exc}",
                )
            messages.append(
                f"{task_type} exact persisted coverage verified: "
                f"date={proof['trade_date']} rows={proof['row_count']} "
                f"codes={proof['code_count']}"
            )
        if task_type == _QMT_MINUTE_FLOW_TASK_TYPE:
            payload = _qmt_minute_flow_payload(output)
            if payload is None:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: exact machine receipt is missing",
                )
            if (
                payload.get("task_type") != task_type
                or payload.get("dataset") != "stock_minute_capital_flow"
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt dataset differs from task identity",
                )
            if (
                release_target_date is not None
                and payload.get("trade_date")
                != release_target_date.isoformat()
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt session differs from release target",
                )
            finished_at = _shanghai_machine_timestamp(payload.get("finished_at"))
            if (
                finished_at is None
                or finished_at < started_at - timedelta(minutes=5)
                or finished_at > now + timedelta(minutes=5)
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt is not fresh for this scheduler run",
                )
            try:
                from tools.sync_qmt_minute_flow_exact import validate_persisted_result

                proof = validate_persisted_result(
                    engine,
                    payload,
                    now=now,
                    expected_session=(
                        release_target_date.isoformat()
                        if release_target_date is not None
                        else ""
                    ),
                )
            except Exception as exc:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: persisted exact coverage invalid: {exc}",
                )
            messages.append(
                f"{task_type} exact persisted coverage verified: "
                f"date={proof['trade_date']} rows={proof['row_count']} "
                f"codes={proof['code_count']}"
            )
        if task_type == _QMT_CANONICAL_HISTORY_REPAIR_TASK_TYPE:
            payload = _qmt_canonical_history_repair_payload(output)
            if payload is None:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: exact machine receipt is missing",
                )
            receipt_started = _shanghai_machine_timestamp(
                payload.get("started_at")
            )
            receipt_finished = _shanghai_machine_timestamp(
                payload.get("finished_at")
            )
            if (
                receipt_started is None
                or receipt_finished is None
                or receipt_started > receipt_finished
                or receipt_started < started_at - timedelta(minutes=5)
                or receipt_finished > now + timedelta(minutes=5)
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt is not fresh for this scheduler run",
                )
            try:
                from tools.repair_qmt_canonical_history_gaps import (
                    validate_persisted_result,
                )

                proof = validate_persisted_result(engine, payload, now=now)
            except Exception as exc:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: persisted exact window invalid: {exc}",
                )
            messages.append(
                f"{task_type} exact persisted window verified: "
                f"sessions={len(proof['sessions'])} "
                f"partitions={proof['partition_count']}"
            )
        if task_type == _LINUX_RECENT_DATA_GAP_REPAIR_TASK_TYPE:
            payload = _linux_recent_data_gap_repair_payload(output)
            if payload is None:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: exact machine receipt is missing",
                )
            receipt_started = _shanghai_machine_timestamp(
                payload.get("started_at")
            )
            receipt_finished = _shanghai_machine_timestamp(
                payload.get("finished_at")
            )
            if (
                receipt_started is None
                or receipt_finished is None
                or receipt_started > receipt_finished
                or receipt_started < started_at - timedelta(minutes=5)
                or receipt_finished > now + timedelta(minutes=5)
            ):
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: receipt is not fresh for this scheduler run",
                )
            try:
                from tools.repair_linux_recent_data_gaps import (
                    validate_persisted_result,
                )

                proof = validate_persisted_result(engine, payload, now=now)
            except Exception as exc:
                return SchedulerValidationResult(
                    checked=True,
                    ok=False,
                    message=f"{task_type}: persisted exact window invalid: {exc}",
                )
            messages.append(
                f"{task_type} exact persisted window verified: "
                f"sessions={len(proof['sessions'])} "
                f"partitions={proof['partition_count']}"
            )
    except Exception as exc:  # pylint: disable=broad-except
        return SchedulerValidationResult(checked=True, ok=False, message=f"validation error: {exc}")
    return SchedulerValidationResult(checked=True, ok=True, message="; ".join(messages))


def _fresh_receipt_window(
    payload: Mapping[str, Any],
    *,
    started_at: datetime,
    now: datetime,
) -> tuple[datetime, datetime] | None:
    receipt_started = _machine_timestamp(payload.get("started_at"))
    receipt_finished = _machine_timestamp(payload.get("finished_at"))
    if receipt_started is None or receipt_finished is None:
        return None
    if receipt_started > receipt_finished:
        return None
    if receipt_started < started_at - timedelta(minutes=5):
        return None
    if receipt_started > now + timedelta(minutes=5):
        return None
    if receipt_finished > now + timedelta(minutes=5):
        return None
    return receipt_started, receipt_finished


def _validate_eastmoney_concept_market_receipt(
    engine: Engine,
    *,
    task_type: str,
    output: str | None,
    started_at: datetime,
    now: datetime,
    release_target_date: date | None = None,
) -> tuple[bool, str]:
    payload = _eastmoney_concept_market_payload(output)
    dataset = _EASTMONEY_CONCEPT_TASK_DATASETS.get(task_type)
    if (
        payload is None
        or dataset is None
        or _eastmoney_concept_market_output_status(
            task_type,
            output,
            return_code=0,
        )
        not in {"success", "degraded"}
    ):
        return False, f"{task_type}: exact PASS receipt is missing or invalid"
    receipt_started = _shanghai_machine_timestamp(payload.get("started_at"))
    receipt_finished = _shanghai_machine_timestamp(payload.get("finished_at"))
    if (
        receipt_started is None
        or receipt_finished is None
        or receipt_started < started_at - timedelta(minutes=5)
        or receipt_started > receipt_finished
        or receipt_finished > now + timedelta(minutes=5)
    ):
        return False, f"{task_type}: receipt execution window is stale or invalid"
    target = date.fromisoformat(str(payload["target_trade_date"]))
    if release_target_date is not None and target != release_target_date:
        return False, f"{task_type}: receipt date differs from release target"
    ready_time = release_catchup_closed_ready_time(task_type).strftime("%H:%M")
    authoritative = _latest_trade_date(
        engine,
        now=now,
        ready_time=ready_time,
    )
    if authoritative is None or target != authoritative:
        return False, f"{task_type}: target is not the authoritative closed session"

    table = {
        "current": "sm_concept_east_current",
        "kline": "sm_concept_east_kline",
        "minute": "sm_concept_east_minute",
    }[dataset]
    numeric_columns = {
        "current": "`open`,price,high,low,volume,amount",
        "kline": "`open`,`close`,high,low,volume,amount,`change`,change_pct,k_type",
        "minute": "price,avg_price,volume,amount",
    }[dataset]
    where_sql = ""
    params: dict[str, Any] = {}
    if dataset != "current":
        where_sql = "WHERE trade_date=:target_date"
        params["target_date"] = target.isoformat()
        if dataset == "kline":
            where_sql += " AND k_type=1"
    rows = _read_all(
        engine,
        f"""
        SELECT index_code, trade_date, trade_time, etl_sync_at,
               {numeric_columns}
        FROM {quote_identifier(table)}
        {where_sql}
        ORDER BY index_code, trade_time
        """,
        params,
    )
    expected = payload["dataset_results"][dataset]
    expected_count = int(expected["row_count"])
    if len(rows) != expected_count:
        return False, f"{task_type}: persisted row count differs from receipt"
    if dataset == "kline":
        from tools.sync_eastmoney_concept_market import daily_content_hash
        try:
            if daily_content_hash(rows) != expected.get("content_sha256"):
                return False, f"{task_type}: persisted daily values differ from source receipt"
        except (KeyError, TypeError, ValueError, OverflowError):
            return False, f"{task_type}: persisted daily content is invalid"
    codes = sorted(
        {str(row.get("index_code") or "").strip().upper() for row in rows}
    )
    dates = sorted({str(row.get("trade_date") or "")[:10] for row in rows})
    if (
        len(codes) != int(expected["code_count"])
        or dates != [target.isoformat()]
        or _notice_code_set_hash(codes) != expected.get("code_set_sha256")
    ):
        # Both providers deliberately use the same newline-delimited set hash.
        return False, f"{task_type}: persisted code/date set differs from receipt"
    directory = payload["directory"]
    coverage = directory.get("session_coverage")
    if coverage is None:
        full_codes = codes
    else:
        excluded_codes = {item["code"] for item in coverage["exclusions"]}
        if set(codes) & excluded_codes:
            return False, f"{task_type}: excluded source rows were persisted"
        full_codes = sorted(set(codes) | excluded_codes)
    if _notice_code_set_hash(full_codes) != directory.get("code_set_sha256"):
        return False, f"{task_type}: dataset and directory identities differ"
    for row in rows:
        etl_sync_at = _coerce_datetime(row.get("etl_sync_at"))
        trade_time = _coerce_datetime(row.get("trade_time"))
        if (
            etl_sync_at is None
            or etl_sync_at < receipt_started - timedelta(minutes=5)
            or etl_sync_at > receipt_finished + timedelta(minutes=5)
            or trade_time is None
        ):
            return False, f"{task_type}: persisted timestamps are invalid"
        try:
            price = float(
                row.get("price")
                if dataset != "kline"
                else row.get("close")
            )
            volume = float(row.get("volume"))
            amount = float(row.get("amount"))
        except (TypeError, ValueError, OverflowError):
            return False, f"{task_type}: persisted numeric values are malformed"
        if price <= 0 or volume < 0 or amount < 0:
            return False, f"{task_type}: persisted numeric values are out of range"

    if dataset == "current":
        if any(
            _coerce_datetime(row.get("trade_time")).date() != target
            or _coerce_datetime(row.get("trade_time")).hour < 15
            for row in rows
        ):
            return False, f"{task_type}: current source timestamps are not post-close"
    elif dataset == "minute":
        # Eastmoney minute bars are stamped 09:31..11:30 and 13:01..15:00.
        expected_grid: set[str] = set()
        for start_hour, start_minute, end_hour, end_minute in (
            (9, 31, 11, 30),
            (13, 1, 15, 0),
        ):
            cursor = datetime(
                target.year,
                target.month,
                target.day,
                start_hour,
                start_minute,
            )
            stop = datetime(
                target.year,
                target.month,
                target.day,
                end_hour,
                end_minute,
            )
            while cursor <= stop:
                expected_grid.add(cursor.strftime("%H:%M"))
                cursor += timedelta(minutes=1)
        observed_by_code: dict[str, set[str]] = {}
        for row in rows:
            code = str(row.get("index_code") or "").strip().upper()
            observed_by_code.setdefault(code, set()).add(
                _coerce_datetime(row.get("trade_time")).strftime("%H:%M")
            )
        if len(expected_grid) != 240 or any(
            minutes != expected_grid for minutes in observed_by_code.values()
        ):
            return False, f"{task_type}: persisted minute grid is incomplete"
    database = payload["db_metrics"][dataset]
    if (
        int(database["row_count"]) != len(rows)
        or int(database["code_count"]) != len(codes)
        or int(database["date_count"]) != len(dates)
    ):
        return False, f"{task_type}: database metrics differ from receipt"
    return (
        True,
        f"{task_type} exact Eastmoney matrix verified: "
        f"date={target.isoformat()} codes={len(codes)} rows={len(rows)}",
    )


def _validate_ths_hot_receipt(
    engine: Engine,
    *,
    task_type: str,
    output: str | None,
    started_at: datetime,
    now: datetime,
) -> tuple[bool, str]:
    payload = _ths_hot_payload(output)
    if (
        payload is None
        or _ths_hot_output_status(task_type, output, return_code=0)
        != "success"
    ):
        return False, f"{task_type}: exact PASS receipt is missing or invalid"
    try:
        from server.common.ths_hot_contract import (
            THS_HOT_CONCEPT_MIN_ROWS_PER_TYPE,
            THS_HOT_CONCEPT_TASK_TYPE,
            THS_HOT_RANK_MIN_ROWS,
            THS_HOT_RANK_TASK_TYPE,
            batch_timestamp,
            canonical_hash,
            require_capture_window,
            validate_concept_inventory,
            validate_rank_inventory,
        )

        requested = date.fromisoformat(str(payload.get("requested_date") or ""))
        data_date = date.fromisoformat(str(payload.get("data_date") or ""))
        receipt_started = _machine_timestamp(payload.get("started_at"))
        captured_at = _machine_timestamp(payload.get("captured_at"))
        batch_at = _machine_timestamp(payload.get("batch_at"))
        published_at = _machine_timestamp(payload.get("published_at"))
        if (
            requested != data_date
            or receipt_started is None
            or captured_at is None
            or batch_at is None
            or published_at is None
            or receipt_started < started_at - timedelta(minutes=5)
            or receipt_started > now + timedelta(minutes=5)
            or not (
                receipt_started <= captured_at <= batch_at <= published_at
                <= now + timedelta(minutes=5)
            )
        ):
            raise ValueError("receipt execution window differs")
        require_capture_window(
            engine,
            task_type=task_type,
            requested_date=requested.isoformat(),
            now=receipt_started,
        )
        expected_batch_id = canonical_hash({
            "task_type": task_type,
            "requested_date": requested.isoformat(),
            "started_at": receipt_started.isoformat(sep=" "),
            "batch_at": batch_at.isoformat(sep=" "),
            "provider_payload_sha256": payload.get(
                "provider_payload_sha256"
            ),
        })
        if payload.get("batch_id") != expected_batch_id:
            raise ValueError("receipt batch identity differs")

        if task_type == THS_HOT_RANK_TASK_TYPE:
            rows = _read_all(
                engine,
                """
                SELECT snapshot_date, `rank`, stock_code, short_name,
                       change_pct, hot_value, pop_tag, concept_tag, etl_sync_at
                  FROM st_hot_rank_ths
                 WHERE snapshot_date=:target_date
                 ORDER BY `rank`, stock_code
                """,
                {"target_date": requested.isoformat()},
            )
            actual = validate_rank_inventory(
                rows,
                target_date=requested.isoformat(),
                minimum=THS_HOT_RANK_MIN_ROWS,
            )
            expected_fields = (
                "row_count",
                "provider_payload_sha256",
                "persisted_row_sha256",
                "code_set_sha256",
                "rank_set_sha256",
            )
            inventory_note = f"rows={actual['row_count']}"
        elif task_type == THS_HOT_CONCEPT_TASK_TYPE:
            rows = _read_all(
                engine,
                """
                SELECT snapshot_date, plate_type, `rank`, concept_code,
                       concept_name, change_pct, hot_value, hot_tag, etl_sync_at
                  FROM st_hot_concept_ths_daily
                 WHERE snapshot_date=:target_date AND plate_type IN (1,2)
                 ORDER BY plate_type, `rank`, concept_code
                """,
                {"target_date": requested.isoformat()},
            )
            actual = validate_concept_inventory(
                rows,
                target_date=requested.isoformat(),
                minimum_per_type=THS_HOT_CONCEPT_MIN_ROWS_PER_TYPE,
            )
            expected_fields = (
                "row_count",
                "plate_type_counts",
                "provider_payload_sha256",
                "persisted_row_sha256",
                "identity_set_sha256",
            )
            inventory_note = (
                f"plate_type_counts={actual['plate_type_counts']} "
                f"rows={actual['row_count']}"
            )
        else:
            raise ValueError("unknown THS hot task type")
        if any(payload.get(field) != actual.get(field) for field in expected_fields):
            raise ValueError("persisted inventory/hash differs from receipt")
        persisted_batch = batch_timestamp(rows)
        if persisted_batch != batch_at.isoformat(sep=" "):
            raise ValueError("persisted atomic batch differs from receipt")
    except Exception as exc:
        return False, f"{task_type}: persisted exact THS receipt invalid: {exc}"
    return (
        True,
        f"{task_type} exact THS current snapshot verified: "
        f"date={requested.isoformat()} {inventory_note}",
    )


def _validate_sector_heat_east_receipt(
    engine: Engine,
    *,
    output: str | None,
    started_at: datetime,
    now: datetime,
    release_target_date: date | None = None,
) -> tuple[bool, str]:
    payload = _sector_heat_east_payload(output)
    if (
        payload is None
        or _sector_heat_east_receipt_status(payload, return_code=0)
        != "success"
    ):
        return False, "sector_heat_east: exact PASS receipt is missing or invalid"
    receipt_window = _fresh_receipt_window(
        payload,
        started_at=started_at,
        now=now,
    )
    if receipt_window is None:
        return False, "sector_heat_east: receipt execution window is stale or invalid"
    target = date.fromisoformat(str(payload["data_date"]))
    requested = date.fromisoformat(str(payload["requested_date"]))
    if requested != target:
        return False, "sector_heat_east: receipt requested/data dates differ"
    if release_target_date is not None and target != release_target_date:
        return False, "sector_heat_east: receipt date differs from release target"
    authoritative = _latest_trade_date(
        engine,
        now=now,
        ready_time=release_catchup_closed_ready_time(
            "sector_heat_east"
        ).strftime("%H:%M"),
    )
    if authoritative is None or target != authoritative:
        return False, "sector_heat_east: data date is not the latest closed session"
    rows = _read_all(
        engine,
        """
        SELECT snapshot_date, plate_type, `rank`, concept_code,
               concept_name, change_pct, hot_value, hot_tag
        FROM st_hot_concept_ths_daily
        WHERE snapshot_date=:target_date AND plate_type IN (3,4)
        ORDER BY plate_type, `rank`, concept_code
        """,
        {"target_date": target.isoformat()},
    )
    try:
        from tools.fetch_sector_heat_east_daily import (
            validate_formal_sector_rows,
        )

        actual = validate_formal_sector_rows(
            rows,
            target_date=target.isoformat(),
            raw_count=int(payload["evidence"]["raw_count"]),
        )
    except Exception as exc:
        return False, f"sector_heat_east: persisted fixed inventory invalid: {exc}"
    if actual != dict(payload["evidence"]):
        return False, "sector_heat_east: persisted row hash differs from receipt"
    return (
        True,
        "sector_heat_east fixed inventory verified: "
        f"date={target.isoformat()} l1={actual['l1_count']} "
        f"l2={actual['l2_count']} rows={actual['row_count']}",
    )


def _validate_news_sync_receipt(
    engine: Engine,
    *,
    output: str | None,
    started_at: datetime,
    now: datetime,
) -> tuple[bool, str]:
    payload = _news_sync_payload(output)
    process_exit = 1 if payload and payload.get("status") == "PARTIAL" else 0
    archive_rows_by_source: dict[str, list] = {}
    if payload is None or _news_sync_receipt_status(
        payload, return_code=process_exit, archive_rows_by_source=archive_rows_by_source,
    ) not in {"success", "degraded"}:
        return False, "news_sync: exact source-health receipt is missing or invalid"
    synthetic_window = {
        "started_at": payload.get("batch_started_at"),
        "finished_at": payload.get("batch_finished_at"),
    }
    receipt_window = _fresh_receipt_window(
        synthetic_window,
        started_at=started_at,
        now=now,
    )
    if receipt_window is None:
        return False, "news_sync: receipt execution window is stale or invalid"
    receipt_started, receipt_finished = receipt_window
    rows = _read_all(
        engine,
        """
        SELECT source, source_id, title, content, publish_time, level,
               stocks, subjects, reading_num, is_top, jpush
        FROM st_news_flash
        WHERE etl_sync_at >= :receipt_started
          AND etl_sync_at <= :receipt_finished
        ORDER BY source, source_id
        """,
        {
            "receipt_started": receipt_started,
            "receipt_finished": receipt_finished,
        },
    )
    if any(
        not str(row.get("title") or "").strip()
        and not str(row.get("content") or "").strip()
        for row in rows
    ):
        return False, "news_sync: persisted batch contains content-free rows"
    try:
        from tools.sync_news_formal import canonical_news_items, news_row_hash

        canonical = canonical_news_items(rows)
    except Exception as exc:
        return False, f"news_sync: persisted batch is malformed: {exc}"
    evidence = payload["evidence"]
    if (
        len(canonical) != int(evidence["persisted_count"])
        or news_row_hash(canonical) != evidence.get("row_hash")
    ):
        return False, "news_sync: persisted batch differs from receipt"
    actual_sources = sorted({row["source"] for row in canonical})
    if actual_sources != payload["nonempty_sources"]:
        return False, "news_sync: persisted source identities differ"
    for source in actual_sources:
        source_rows = [row for row in canonical if row["source"] == source]
        submitted = payload["source_results"][source]
        if (
            len(source_rows) != submitted["fetched_count"]
            or max(row["publish_time"] for row in source_rows)
            != submitted["latest_publish_time"]
        ):
            return False, "news_sync: persisted per-source health evidence differs"
    if "federal_reserve" in payload["successful_sources"]:
        try:
            source_fed_rows = archive_rows_by_source["federal_reserve"]
            persisted_fed_rows = [row for row in canonical if row["source"] == "federal_reserve"]
            if news_row_hash(persisted_fed_rows) != news_row_hash(source_fed_rows):
                return False, "news_sync: persisted Federal Reserve rows differ from exact archive coverage"
        except (ImportError, KeyError, TypeError, ValueError, OSError, OverflowError) as exc:
            return False, f"news_sync: Federal Reserve archive coverage invalid: {exc}"
    latest_publish = max(
        datetime.fromisoformat(str(row["publish_time"])) for row in canonical
    ).replace(tzinfo=None)
    if (
        latest_publish.isoformat(timespec="seconds")
        != str(evidence["latest_publish_time"])
        or latest_publish < receipt_started - timedelta(hours=24)
        or latest_publish > receipt_finished + timedelta(minutes=5)
    ):
        return False, "news_sync: latest publication time is stale or invalid"
    return (
        True,
        "news_sync persisted batch verified: "
        f"sources={payload['nonempty_sources']} rows={len(canonical)} "
        f"latest={latest_publish.isoformat(timespec='seconds')}",
    )


_NOTICE_READBACK_FIELDS = (
    "stock_code", "art_code", "notice_date", "title", "column_name", "display_time",
    "detail_url", "association_validated", "etl_sync_at", "qmt_code", "data_source",
    "source_time", "received_at", "batch_id", "data_version", "quality_status", "permission_status",
)
_NOTICE_READBACK_MAX_JSON_BYTES = 4 * 1024 * 1024
_NOTICE_READBACK_MAX_PACKAGE_BYTES = _NOTICE_READBACK_MAX_JSON_BYTES + 65536


def _decode_notice_readback_group(group, *, expected_codes):
    """Decode the bounded MySQL COMPRESS frame, never a partial row package."""
    code, count, packed = group.get("stock_code"), group.get("row_count"), group.get("packed_rows")
    if (not isinstance(code, str) or code not in expected_codes
            or re.fullmatch(r"[0-9]{6}", code) is None
            or type(count) is not int or not 0 < count <= 10000
            or not isinstance(packed, (bytes, bytearray, memoryview))):
        raise RuntimeError("notice_readback: compressed group identity/type differs")
    packed = bytes(packed)
    if not 4 < len(packed) <= _NOTICE_READBACK_MAX_PACKAGE_BYTES:
        raise RuntimeError("notice_readback: compressed package size exceeds budget or is truncated")
    # MySQL 8.4 stores the uncompressed length little-endian, then a zlib
    # stream. It appends exactly '.' only when that stream ends in byte 0x20.
    declared = int.from_bytes(packed[:4], "little")
    if not 0 < declared <= _NOTICE_READBACK_MAX_JSON_BYTES:
        raise RuntimeError("notice_readback: declared decompressed size exceeds budget")
    try:
        decoder = zlib.decompressobj()
        raw = decoder.decompress(packed[4:], _NOTICE_READBACK_MAX_JSON_BYTES + 1)
    except zlib.error as exc:
        raise RuntimeError("notice_readback: invalid MySQL zlib package") from exc
    if (len(raw) > _NOTICE_READBACK_MAX_JSON_BYTES or decoder.unconsumed_tail
            or not decoder.eof or len(raw) != declared):
        raise RuntimeError("notice_readback: compressed length, inflation limit or stream boundary differs")
    tail = decoder.unused_data
    if (tail not in (b"", b".") or (tail == b"." and packed[-2] != 0x20)
            or (not tail and packed[-1] == 0x20)):
        raise RuntimeError("notice_readback: invalid MySQL compressed trailing bytes")

    def object_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result

    def invalid_constant(_value):
        raise ValueError("non-finite JSON constant")

    try:
        rows = json.loads(raw.decode("utf-8"), object_pairs_hook=object_pairs,
                          parse_constant=invalid_constant)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise RuntimeError("notice_readback: malformed compressed JSON") from exc
    if not isinstance(rows, list) or len(rows) != count:
        raise RuntimeError("notice_readback: compressed JSON row count differs")
    seen = set()
    for row in rows:
        if (not isinstance(row, dict) or set(row) != set(_NOTICE_READBACK_FIELDS)
                or row.get("stock_code") != code
                or not isinstance(row.get("art_code"), str) or not row["art_code"].strip()
                or row["art_code"] in seen
                or any(row[field] is not None and not isinstance(row[field], str)
                       for field in _NOTICE_READBACK_FIELDS if field != "association_validated")
                or (row["association_validated"] is not None
                    and type(row["association_validated"]) is not int)):
            raise RuntimeError("notice_readback: compressed JSON row fields/security identity differ")
        seen.add(row["art_code"])
    # DATE/DATETIME JSON strings intentionally retain their full SQL values.
    # The existing validator normalizes date/time for provenance and hashing;
    # display_time is VARCHAR and must remain byte-for-byte unchanged here.
    return rows


def _read_notice_validation_window(engine, *, codes, window_start, window_end):
    """Read exact full rows in batches, grouping MySQL wire packages per stock.

    Production measurements distinguish the fast indexed query from the slow
    uncompressed full result. Per-stock JSON compression retains every field
    while avoiding the expensive single whole-window JSON aggregate.
    """
    deadline = monotonic() + 900.0
    rows = []
    mysql = getattr(getattr(engine, "dialect", None), "name", None) == "mysql"
    index_hint = " FORCE INDEX (idx_notice_stock_date)" if mysql else ""
    for offset in range(0, len(codes), 50):
        if monotonic() >= deadline:
            raise RuntimeError("notice_readback: total deadline exceeded")
        batch = codes[offset:offset + 50]
        params = {f"code_{index}": code for index, code in enumerate(batch)}
        params.update(request_window_start=window_start, request_window_end=window_end)
        placeholders = ",".join(f":code_{index}" for index in range(len(batch)))
        columns = ",".join("notice." + field for field in _NOTICE_READBACK_FIELDS)
        if mysql:
            fields = ",".join(f"'{field}',notice.{field}" for field in _NOTICE_READBACK_FIELDS)
            selection = ("notice.stock_code,COUNT(*) AS row_count,"
                         f"COMPRESS(CAST(JSON_ARRAYAGG(JSON_OBJECT({fields})) "
                         "AS CHAR CHARACTER SET utf8mb4)) AS packed_rows")
            ordering = "GROUP BY notice.stock_code"
        else:
            selection, ordering = columns, "ORDER BY notice.stock_code, notice.art_code"
        statement = f"""
            SELECT /*+ MAX_EXECUTION_TIME(15000) */ {selection}
              FROM si_notice_eastmoney AS notice{index_hint}
             WHERE notice.stock_code IN ({placeholders})
               AND notice.notice_date >= :request_window_start
               AND notice.notice_date <= :request_window_end
             {ordering}
        """
        for attempt in range(3):
            try:
                fetched = _read_all(engine, statement, params)
                break
            except OperationalError as exc:
                error_code = exc.orig.args[0] if exc.orig.args else None
                if error_code not in {1205, 1213, 2006, 2013, 3024} or attempt == 2:
                    raise
                delay = 0.25 * (attempt + 1)
                if monotonic() + delay >= deadline:
                    raise RuntimeError("notice_readback: total deadline exceeded") from exc
                sleep(delay)
        if mysql:
            seen_groups = set()
            if len(fetched) > len(batch):
                raise RuntimeError("notice_readback: compressed group count exceeds requested stocks")
            for group in fetched:
                code = group.get("stock_code")
                if code in seen_groups:
                    raise RuntimeError("notice_readback: duplicate compressed stock group")
                seen_groups.add(code)
                rows.extend(_decode_notice_readback_group(group, expected_codes=set(batch)))
        else:
            rows.extend(fetched)
        if monotonic() >= deadline:
            raise RuntimeError("notice_readback: total deadline exceeded")
    return sorted(rows, key=lambda row: (row["stock_code"], row["art_code"]))


def _validate_notice_eastmoney_receipt(
    engine: Engine,
    *,
    task: Mapping[str, Any] | None = None,
    output: str | None,
    started_at: datetime,
    now: datetime,
) -> tuple[bool, str]:
    payload = _notice_eastmoney_payload(output)
    if (
        payload is None
        or _notice_eastmoney_receipt_status(
            task or {},
            payload,
            return_code=0,
        )
        != "success"
    ):
        return False, "notice_eastmoney: exact PASS receipt is missing or invalid"
    receipt_window = _fresh_receipt_window(
        payload,
        started_at=started_at,
        now=now,
    )
    if receipt_window is None:
        return False, "notice_eastmoney: receipt execution window is stale or invalid"
    _receipt_started, receipt_finished = receipt_window
    request_window_start = date.fromisoformat(
        str(payload["request_window_start"])
    )
    request_window_end = date.fromisoformat(
        str(payload["request_window_end"])
    )
    batch_id = str(payload["batch_id"])

    expected_rows = _read_all(
        engine,
        """
        SELECT stock_code
        FROM si_all_code
        ORDER BY stock_code
        """,
    )
    expected_codes = [
        str(row.get("stock_code") or "").strip().zfill(6)
        for row in expected_rows
    ]
    if (
        not expected_codes
        or len(expected_codes) != len(set(expected_codes))
        or any(re.fullmatch(r"\d{6}", code) is None for code in expected_codes)
    ):
        return False, "notice_eastmoney: authoritative stock universe is empty or invalid"
    expected_hash = _notice_code_set_hash(expected_codes)
    if (
        int(payload["requested_code_count"]) != len(expected_codes)
        or payload.get("requested_code_set_hash") != expected_hash
        or payload.get("succeeded_code_set_hash") != expected_hash
    ):
        return False, "notice_eastmoney: requested universe differs from si_all_code"

    # A source checkpoint and its matching database publication outlive scheduler
    # attempts. Read every row in the exact window before replaying the source so
    # the content roots include each partition's real batch, including old ones.
    fresh_rows = _read_notice_validation_window(
        engine, codes=expected_codes,
        window_start=request_window_start, window_end=request_window_end,
    )
    rows_by_code: dict[str, list[Mapping[str, Any]]] = {}
    for row in fresh_rows:
        code = str(row.get("stock_code") or "").strip().zfill(6)
        rows_by_code.setdefault(code, []).append(row)
    from biz.notice.sync_notice_em import (
        _notice_incremental_shards, _reuse_notice_publication, _sha256,
    )
    source_manifest: list[dict[str, Any]] = []
    source_persisted_manifest: list[dict[str, Any]] = []
    replay_deadline = monotonic() + 60.0
    try:
        shards = _notice_incremental_shards(
            window_start=request_window_start, window_end=request_window_end,
            target_trade_date=request_window_end - timedelta(days=1),
            create=False,
        )
        for code in expected_codes:
            if monotonic() >= replay_deadline:
                raise ValueError("source checkpoint replay deadline exceeded")
            replay = _reuse_notice_publication(
                code, shards.load(code), rows_by_code.get(code, []),
                window_start=request_window_start,
                window_end=request_window_end, batch_id=batch_id,
                finished_at=receipt_finished,
            )
            if replay is None:
                raise ValueError(
                    "persisted content hash differs from source or publication bounds"
                )
            fetch, _rows, entry = replay
            source_manifest.append(entry)
            source_persisted_manifest.append({
                "stock_code": code, "row_count": fetch.total_hits,
                "row_hash": entry["row_hash"],
            })
        if (
            _sha256(source_manifest) != payload.get("source_manifest_sha256")
            or _sha256(source_persisted_manifest) != payload.get("persisted_manifest_sha256")
            or sum(entry["total_hits"] for entry in source_manifest)
            != int(payload["written_notice_count"])
        ):
            raise ValueError("source checkpoint root differs from receipt")
    except (KeyError, TypeError, ValueError, OverflowError, OSError) as exc:
        return False, f"notice_eastmoney: source checkpoint proof invalid: {exc}"

    from integrations.qmt.backend import to_qmt_symbol

    identities: set[tuple[str, str]] = set()
    malformed: list[Mapping[str, Any]] = []
    for row in fresh_rows:
        code = str(row.get("stock_code") or "").strip().zfill(6)
        art_code = str(row.get("art_code") or "").strip()
        identity = (code, art_code)
        notice_date = _coerce_date(row.get("notice_date"))
        source_time = _coerce_datetime(row.get("source_time"))
        received_at = _coerce_datetime(row.get("received_at"))
        etl_sync_at = _coerce_datetime(row.get("etl_sync_at"))
        association_raw = row.get("association_validated")
        try:
            association_validated = (
                not isinstance(association_raw, bool)
                and int(association_raw or 0) == 1
            )
        except (TypeError, ValueError, OverflowError):
            association_validated = False
        valid = bool(
            code in expected_codes
            and re.fullmatch(r"\d{6}", code) is not None
            and art_code
            and identity not in identities
            and notice_date is not None
            and request_window_start <= notice_date <= request_window_end
            and str(row.get("title") or "").strip()
            and association_validated
            and str(row.get("qmt_code") or "").strip().upper()
            == to_qmt_symbol(code)
            and str(row.get("data_source") or "").strip()
            == _NOTICE_PROVIDER_ID
            and source_time is not None
            and received_at is not None
            and etl_sync_at is not None
            and source_time <= received_at
            and etl_sync_at <= receipt_finished.replace(microsecond=0)
            and received_at <= etl_sync_at
            and _is_hex(str(row.get("batch_id") or "").strip(), 64)
            and str(row.get("data_version") or "").strip()
            == _NOTICE_DATA_VERSION
            and str(row.get("quality_status") or "").strip()
            == _NOTICE_QUALITY_STATUS
            and str(row.get("permission_status") or "").strip()
            == _NOTICE_PERMISSION_STATUS
        )
        if not valid:
            malformed.append(row)
        identities.add(identity)
    if malformed:
        return (
            False,
            "notice_eastmoney: persisted window contains invalid association "
            "or provenance",
        )
    written = int(payload["written_notice_count"])
    if len(fresh_rows) != written:
        return (
            False,
            "notice_eastmoney: persisted fresh row count differs from receipt: "
            f"database={len(fresh_rows)} receipt={written}",
        )
    if (
        _notice_persisted_manifest_hash(
            fresh_rows,
            requested_codes=expected_codes,
        )
        != payload.get("persisted_manifest_sha256")
    ):
        return False, "notice_eastmoney: persisted content hash differs from receipt"
    actual_nonempty_codes = sorted(
        {
            str(row.get("stock_code") or "").strip().zfill(6)
            for row in fresh_rows
        }
    )
    expected_set = set(expected_codes)
    if not set(actual_nonempty_codes).issubset(expected_set):
        return False, "notice_eastmoney: fresh rows contain codes outside si_all_code"
    if (
        len(actual_nonempty_codes) != int(payload["nonempty_code_count"])
        or _notice_code_set_hash(actual_nonempty_codes)
        != payload.get("nonempty_code_set_hash")
    ):
        return False, "notice_eastmoney: non-empty code set differs from receipt"
    actual_empty_codes = sorted(expected_set - set(actual_nonempty_codes))
    if (
        len(actual_empty_codes)
        != int(payload["authoritative_empty_code_count"])
        or _notice_code_set_hash(actual_empty_codes)
        != payload.get("authoritative_empty_code_set_hash")
    ):
        return False, "notice_eastmoney: authoritative-empty code set differs from receipt"
    return (
        True,
        "notice_eastmoney full-market receipt verified: "
        f"codes={len(expected_codes)} nonempty={len(actual_nonempty_codes)} "
        f"authoritative_empty={len(actual_empty_codes)} rows={len(fresh_rows)}",
    )


def _notice_history_ledger_path(task: Mapping[str, Any]) -> Path:
    if (
        str(task.get("script_path") or "").replace("\\", "/").strip()
        != "biz/notice/sync_notice_em.py"
    ):
        raise ValueError("notice history task script identity differs")
    try:
        tokens = shlex.split(
            str(task.get("script_args") or ""),
            posix=os.name != "nt",
        )
    except ValueError as exc:
        raise ValueError("notice history task arguments are malformed") from exc

    def option_values(option: str) -> list[str]:
        values: list[str] = []
        for index, token in enumerate(tokens):
            if token == option:
                if index + 1 >= len(tokens) or tokens[index + 1].startswith("--"):
                    raise ValueError(f"notice history task {option} lacks a value")
                values.append(tokens[index + 1])
            elif token.startswith(option + "="):
                values.append(token.split("=", 1)[1])
        return values

    modes = option_values("--mode")
    limits = option_values("--limit")
    paths = option_values("--history-state-file")
    if (
        modes != ["historical-repair"]
        or limits != ["0"]
        or tokens.count("--from-si-all-code") != 1
        or len(paths) != 1
    ):
        raise ValueError("notice history task arguments do not select the full universe")
    path = Path(paths[0])
    if not path.is_absolute():
        raise ValueError("notice history ledger path is not absolute")
    return path


def _notice_history_strict_object(
    pairs: list[tuple[str, Any]],
) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key in notice history ledger: {key}")
        result[key] = value
    return result


def _load_notice_history_ledger(
    task: Mapping[str, Any],
    *,
    payload: Mapping[str, Any],
) -> dict[str, Any]:
    from biz.notice import sync_notice_em

    base_path = _notice_history_ledger_path(task)
    generations = sync_notice_em._load_history_generations(base_path)
    if not generations:
        raise ValueError("notice history ledger generation is missing")
    matches = [
        ledger
        for _path, ledger in generations
        if ledger.get("ledger_sha256") == payload.get("ledger_sha256")
        and ledger.get("batch_id") == payload.get("batch_id")
        and ledger.get("requested_code_set_hash")
        == payload.get("requested_code_set_hash")
        and int(ledger.get("generation") or 1)
        == int(payload.get("ledger_generation") or 0)
    ]
    if len(matches) != 1:
        raise ValueError("notice history receipt does not select one generation")
    selected = matches[0]
    latest_generation = max(
        int(ledger.get("generation") or 1) for _path, ledger in generations
    )
    if int(selected.get("generation") or 1) != latest_generation:
        raise ValueError("notice history receipt does not select the latest generation")
    return selected


def _validate_notice_history_repair_receipt(
    task: Mapping[str, Any],
    *,
    engine: Engine,
    output: str | None,
    started_at: datetime,
    now: datetime,
) -> tuple[bool, str]:
    payload = _notice_history_repair_payload(output)
    if (
        payload is None
        or _notice_history_repair_output_status(output, return_code=0)
        != "success"
    ):
        return False, "notice history: exact COMPLETE receipt is missing or invalid"
    receipt_window = _fresh_receipt_window(
        payload,
        started_at=started_at,
        now=now,
    )
    if receipt_window is None:
        return False, "notice history: receipt execution window is stale or invalid"
    _receipt_started, receipt_finished = receipt_window
    try:
        ledger = _load_notice_history_ledger(task, payload=payload)
    except Exception as exc:
        return False, f"notice history: protected COMPLETE ledger is invalid: {exc}"
    requested_codes = [str(code) for code in ledger["requested_codes"]]
    entries = list(ledger["completed_entries"])
    entry_by_code = {
        str(entry["stock_code"]): entry for entry in entries
    }
    completed_at = _machine_timestamp(ledger.get("completed_at"))
    created_at = _machine_timestamp(ledger.get("created_at"))
    updated_at = _machine_timestamp(ledger.get("updated_at"))
    captured_times = [
        _machine_timestamp(entry.get("captured_at")) for entry in entries
    ]
    inherited_entry_count = int(ledger.get("inherited_entry_count") or 0)
    expected_ordered_hash = hashlib.sha256(
        "\n".join(requested_codes).encode("ascii")
    ).hexdigest()
    if (
        ledger.get("status") != "COMPLETE"
        or ledger.get("last_failure") is not None
        or int(ledger["next_offset"]) != len(requested_codes)
        or len(entries) != len(requested_codes)
        or list(entry_by_code) != requested_codes
        or int(payload["requested_code_count"]) != len(requested_codes)
        or int(payload["completed_code_count"]) != len(requested_codes)
        or int(payload["remaining_code_count"]) != 0
        or payload.get("batch_id") != ledger.get("batch_id")
        or payload.get("requested_code_set_hash")
        != _notice_code_set_hash(requested_codes)
        or payload.get("ordered_code_sha256") != expected_ordered_hash
        or payload.get("completed_code_set_hash")
        != ledger.get("completed_code_set_hash")
        or payload.get("ledger_sha256") != ledger.get("ledger_sha256")
        or int(payload.get("ledger_generation") or 0)
        != int(ledger.get("generation") or 1)
        or int(payload.get("inherited_entry_count") or 0)
        != inherited_entry_count
        or payload.get("parent_ledger_sha256")
        != ledger.get("parent_ledger_sha256")
        or payload.get("evidence_chain_sha256")
        != ledger.get("evidence_chain_sha256")
        or created_at is None
        or completed_at is None
        or updated_at != completed_at
        or created_at > completed_at
        or completed_at > receipt_finished + timedelta(minutes=5)
        or any(
            captured is None
            or captured > completed_at
            or index >= inherited_entry_count and captured < created_at
            for index, captured in enumerate(captured_times)
        )
    ):
        return False, "notice history: receipt and COMPLETE ledger differ"

    read_engine = routed_read_engine(
        "SELECT stock_code FROM si_notice_eastmoney",
        engine,
    )
    try:
        from integrations.qmt.backend import to_qmt_symbol

        with read_engine.connect() as connection:
            with connection.begin():
                catalog_rows = connection.execute(text("""
                    SELECT stock_code
                      FROM si_all_code
                     ORDER BY stock_code
                """)).mappings().all()
                distinct_code_rows = connection.execute(text("""
                    SELECT DISTINCT stock_code
                      FROM si_notice_eastmoney
                     ORDER BY stock_code
                """)).mappings().all()

                catalog_codes = [
                    str(row.get("stock_code") or "").strip().zfill(6)
                    for row in catalog_rows
                ]
                if (
                    not catalog_codes
                    or catalog_codes != sorted(set(catalog_codes))
                    or any(
                        re.fullmatch(r"\d{6}", code) is None
                        for code in catalog_codes
                    )
                ):
                    return False, "notice history: current catalog is invalid"
                requested_set = set(requested_codes)
                catalog_set = set(catalog_codes)
                if not catalog_set.issubset(requested_set):
                    return False, "notice history: frozen universe misses current catalog codes"

                # Aggregate si_notice_eastmoney in SQL per small indexed stock_code chunk
                # so the scheduler daemon never loads 200k+ historical rows (~650 MiB) into RAM.
                raw_persisted_codes = [
                    str(row.get("stock_code") or "")
                    for row in distinct_code_rows
                ]
                norm_by_raw: dict[str, str] = {}
                raws_by_norm: dict[str, list[str]] = {}
                for raw_code in raw_persisted_codes:
                    norm_code = raw_code.strip().zfill(6)
                    if (
                        re.fullmatch(r"\d{6}", norm_code) is None
                        or norm_code not in requested_set
                    ):
                        return False, "notice history: persisted code or QMT identity is invalid"
                    norm_by_raw[raw_code] = norm_code
                    raws_by_norm.setdefault(norm_code, []).append(raw_code)
                counts_by_code: dict[str, int] = {}
                current_codes: set[str] = set()
                total_scanned = 0
                invalid_row_count = 0
                has_duplicate = False
                invalid_batch_id = False
                is_mysql = connection.dialect.name == "mysql"
                if is_mysql:
                    # Scan si_notice_eastmoney sequentially by clustered PRIMARY KEY (id)
                    # rather than 279 random stock_code IN (...) lookups across 8M+ rows,
                    # and check TRIM(art_code) uniqueness via covering uk_notice_stock_art.
                    id_bounds = connection.execute(
                        text("SELECT MIN(id) AS min_id, MAX(id) AS max_id FROM si_notice_eastmoney")
                    ).mappings().first()
                    min_id = id_bounds.get("min_id") if id_bounds else None
                    max_id = id_bounds.get("max_id") if id_bounds else None
                    if min_id is not None and max_id is not None:
                        id_step = 500_000
                        scan_sql = text(
                            "SELECT stock_code, "
                            "COUNT(*) AS row_count, "
                            "MIN(UPPER(TRIM(qmt_code))) AS min_qmt_code, "
                            "MAX(UPPER(TRIM(qmt_code))) AS max_qmt_code, "
                            "SUM(CASE WHEN qmt_code IS NULL THEN 1 ELSE 0 END) AS null_qmt_count, "
                            "SUM(CASE WHEN "
                            "association_validated IS NULL OR association_validated != 1 "
                            "OR notice_date IS NULL "
                            "OR art_code IS NULL OR TRIM(art_code) = '' "
                            "OR title IS NULL OR TRIM(title) = '' "
                            "OR data_source IS NULL OR TRIM(data_source) != :provider_id "
                            "OR source_time IS NULL "
                            "OR received_at IS NULL "
                            "OR etl_sync_at IS NULL "
                            "OR source_time > received_at "
                            "OR received_at != etl_sync_at "
                            "OR batch_id IS NULL OR TRIM(batch_id) = '' "
                            "OR data_version IS NULL OR TRIM(data_version) != :data_version "
                            "OR quality_status IS NULL OR TRIM(quality_status) != :quality_status "
                            "OR permission_status IS NULL OR TRIM(permission_status) != :permission_status "
                            "THEN 1 ELSE 0 END) AS invalid_row_count, "
                            "SUM(CASE WHEN batch_id IS NULL OR LENGTH(TRIM(batch_id)) != 64 "
                            "OR LOWER(TRIM(batch_id)) NOT REGEXP '^[0-9a-f]{64}$' "
                            "THEN 1 ELSE 0 END) AS invalid_batch_count "
                            "FROM si_notice_eastmoney "
                            "WHERE id >= :id_lo AND id < :id_hi "
                            "GROUP BY stock_code"
                        )
                        base_params = {
                            "provider_id": _NOTICE_PROVIDER_ID,
                            "data_version": _NOTICE_DATA_VERSION,
                            "quality_status": _NOTICE_QUALITY_STATUS,
                            "permission_status": _NOTICE_PERMISSION_STATUS,
                        }
                        for id_lo in range(int(min_id), int(max_id) + 1, id_step):
                            agg_rows = connection.execute(
                                scan_sql,
                                {**base_params, "id_lo": id_lo, "id_hi": id_lo + id_step},
                            ).mappings().all()
                            for agg in agg_rows:
                                raw_code = str(agg.get("stock_code") or "")
                                if raw_code not in norm_by_raw:
                                    return False, "notice history: persisted code or QMT identity is invalid"
                                norm_code = norm_by_raw[raw_code]
                                expected_qmt = to_qmt_symbol(norm_code)
                                row_count = int(agg.get("row_count") or 0)
                                min_qmt_code = str(agg.get("min_qmt_code") or "")
                                max_qmt_code = str(agg.get("max_qmt_code") or "")
                                null_qmt_count = int(agg.get("null_qmt_count") or 0)
                                if (
                                    null_qmt_count > 0
                                    or min_qmt_code != expected_qmt
                                    or max_qmt_code != expected_qmt
                                ):
                                    return False, "notice history: persisted code or QMT identity is invalid"
                                total_scanned += row_count
                                counts_by_code[norm_code] = counts_by_code.get(norm_code, 0) + row_count
                                current_codes.add(norm_code)
                                invalid_row_count += int(agg.get("invalid_row_count") or 0)
                                if int(agg.get("invalid_batch_count") or 0) > 0:
                                    invalid_batch_id = True
                    for offset in range(0, len(raw_persisted_codes), 200):
                        chunk = raw_persisted_codes[offset:offset + 200]
                        placeholders = ", ".join(f":sc_{idx}" for idx in range(len(chunk)))
                        dup_rows = connection.execute(
                            text(
                                "SELECT stock_code, COUNT(*) AS row_count, "
                                "COUNT(DISTINCT TRIM(art_code)) AS distinct_art_count "
                                "FROM si_notice_eastmoney FORCE INDEX (uk_notice_stock_art) "
                                f"WHERE stock_code IN ({placeholders}) "
                                "GROUP BY stock_code"
                            ),
                            {f"sc_{idx}": code for idx, code in enumerate(chunk)},
                        ).mappings().all()
                        for dup in dup_rows:
                            if int(dup.get("distinct_art_count") or 0) != int(dup.get("row_count") or 0):
                                has_duplicate = True
                else:
                    for offset in range(0, len(raw_persisted_codes), 100):
                        chunk = raw_persisted_codes[offset:offset + 100]
                        placeholders = ", ".join(f":sc_{idx}" for idx in range(len(chunk)))
                        params: dict[str, Any] = {
                            f"sc_{idx}": code for idx, code in enumerate(chunk)
                        }
                        params.update({
                            "provider_id": _NOTICE_PROVIDER_ID,
                            "data_version": _NOTICE_DATA_VERSION,
                            "quality_status": _NOTICE_QUALITY_STATUS,
                            "permission_status": _NOTICE_PERMISSION_STATUS,
                        })
                        agg_rows = connection.execute(
                            text(
                                "SELECT stock_code, "
                                "COUNT(*) AS row_count, "
                                "COUNT(DISTINCT TRIM(art_code)) AS distinct_art_count, "
                                "COUNT(DISTINCT UPPER(TRIM(qmt_code))) AS distinct_qmt_count, "
                                "MIN(UPPER(TRIM(qmt_code))) AS min_qmt_code, "
                                "SUM(CASE WHEN qmt_code IS NULL THEN 1 ELSE 0 END) AS null_qmt_count, "
                                "SUM(CASE WHEN "
                                "association_validated IS NULL OR association_validated != 1 "
                                "OR notice_date IS NULL "
                                "OR art_code IS NULL OR TRIM(art_code) = '' "
                                "OR title IS NULL OR TRIM(title) = '' "
                                "OR data_source IS NULL OR TRIM(data_source) != :provider_id "
                                "OR source_time IS NULL "
                                "OR received_at IS NULL "
                                "OR etl_sync_at IS NULL "
                                "OR source_time > received_at "
                                "OR received_at != etl_sync_at "
                                "OR batch_id IS NULL OR TRIM(batch_id) = '' "
                                "OR data_version IS NULL OR TRIM(data_version) != :data_version "
                                "OR quality_status IS NULL OR TRIM(quality_status) != :quality_status "
                                "OR permission_status IS NULL OR TRIM(permission_status) != :permission_status "
                                "THEN 1 ELSE 0 END) AS invalid_row_count "
                                "FROM si_notice_eastmoney "
                                f"WHERE stock_code IN ({placeholders}) "
                                "GROUP BY stock_code"
                            ),
                            params,
                        ).mappings().all()
                        for agg in agg_rows:
                            raw_code = str(agg.get("stock_code") or "")
                            norm_code = norm_by_raw.get(raw_code, raw_code.strip().zfill(6))
                            row_count = int(agg.get("row_count") or 0)
                            distinct_art_count = int(agg.get("distinct_art_count") or 0)
                            distinct_qmt_count = int(agg.get("distinct_qmt_count") or 0)
                            min_qmt_code = str(agg.get("min_qmt_code") or "")
                            null_qmt_count = int(agg.get("null_qmt_count") or 0)
                            if (
                                null_qmt_count > 0
                                or distinct_qmt_count != 1
                                or min_qmt_code != to_qmt_symbol(norm_code)
                            ):
                                return False, "notice history: persisted code or QMT identity is invalid"
                            total_scanned += row_count
                            counts_by_code[norm_code] = counts_by_code.get(norm_code, 0) + row_count
                            current_codes.add(norm_code)
                            if distinct_art_count != row_count:
                                has_duplicate = True
                            invalid_row_count += int(agg.get("invalid_row_count") or 0)
                        batch_rows = connection.execute(
                            text(
                                "SELECT DISTINCT batch_id FROM si_notice_eastmoney "
                                f"WHERE stock_code IN ({placeholders})"
                            ),
                            {f"sc_{idx}": code for idx, code in enumerate(chunk)},
                        ).scalars().all()
                        if any(not _is_hex(str(val or "").strip(), 64) for val in batch_rows):
                            invalid_batch_id = True
                for norm_code, colliding_raws in raws_by_norm.items():
                    if len(colliding_raws) > 1:
                        ph = ", ".join(f":cr_{i}" for i in range(len(colliding_raws)))
                        index_hint = " FORCE INDEX (uk_notice_stock_art)" if is_mysql else ""
                        distinct_cnt = int(
                            connection.execute(
                                text(
                                    "SELECT COUNT(DISTINCT TRIM(art_code)) FROM si_notice_eastmoney"
                                    f"{index_hint} WHERE stock_code IN ({ph})"
                                ),
                                {f"cr_{i}": code for i, code in enumerate(colliding_raws)},
                            ).scalar()
                            or 0
                        )
                        if distinct_cnt != counts_by_code.get(norm_code, 0):
                            has_duplicate = True
                current_row_count = sum(counts_by_code.values())
                if (
                    current_row_count <= 0
                    or current_row_count != total_scanned
                    or invalid_row_count != 0
                    or has_duplicate
                    or invalid_batch_id
                ):
                    return False, "notice history: full table provenance or identity is invalid"

                legacy_codes = sorted(requested_set - catalog_set)
                for code in legacy_codes:
                    entry = entry_by_code[code]
                    expected_count = int(entry["persisted_count"])
                    actual_count = counts_by_code.get(code, 0)
                    if actual_count != expected_count:
                        return False, (
                            "notice history: legacy association cleanup differs "
                            f"for {code}"
                        )
                    if expected_count == 0:
                        continue
                    legacy_rows = [
                        dict(row)
                        for row in connection.execute(text("""
                            SELECT stock_code, art_code, notice_date, title,
                                   column_name, display_time, detail_url,
                                   association_validated, qmt_code, data_source,
                                   source_time, received_at, batch_id,
                                   data_version, quality_status,
                                   permission_status
                              FROM si_notice_eastmoney
                             WHERE stock_code=:stock_code
                             ORDER BY stock_code, art_code
                        """), {"stock_code": code}).mappings().all()
                    ]
                    if _notice_row_hash(legacy_rows) != entry.get(
                        "persisted_row_hash"
                    ):
                        return False, (
                            "notice history: legacy persisted content hash "
                            f"differs for {code}"
                        )
    except Exception as exc:
        return False, f"notice history: full-table readback failed: {exc}"

    legacy_empty_codes = {
        code
        for code in requested_codes
        if code not in catalog_set
        and int(entry_by_code[code]["persisted_count"]) == 0
    }
    reconstructed = sorted(catalog_set | current_codes | legacy_empty_codes)
    if (
        set(reconstructed) != set(requested_codes)
        or _notice_code_set_hash(reconstructed)
        != payload.get("requested_code_set_hash")
    ):
        return False, "notice history: reconstructed full-universe hash differs"
    provider_row_count = sum(
        int(entry["persisted_count"]) for entry in entries
    )
    if provider_row_count <= 0:
        return False, "notice history: COMPLETE ledger has no provider rows"
    return (
        True,
        "notice history COMPLETE ledger and full table verified: "
        f"codes={len(requested_codes)} catalog={len(catalog_codes)} "
        f"legacy={len(requested_codes) - len(catalog_codes)} "
        f"rows={current_row_count} ledger={ledger['ledger_sha256']}",
    )


def _validate_sim_trade_prepare_receipt(
    engine: Engine,
    *,
    output: str | None,
    started_at: datetime,
    now: datetime,
) -> tuple[bool, str]:
    payload = _sim_trade_payload(output)
    if (
        payload is None
        or _sim_trade_output_status(
            "sim_trade_signal_prepare",
            output,
            return_code=0,
        )
        != "success"
    ):
        return False, "sim_trade_signal_prepare: exact receipt is missing or invalid"
    receipt_window = _fresh_receipt_window(
        payload,
        started_at=started_at,
        now=now,
    )
    if receipt_window is None:
        return False, "sim_trade_signal_prepare: receipt execution window is stale or invalid"
    receipt_started, receipt_finished = receipt_window
    trade_date = date.fromisoformat(str(payload["trade_date"]))
    if trade_date != now.date():
        return False, "sim_trade_signal_prepare: receipt trade date is not today"
    calendar_row = _read_one(
        engine,
        """
        SELECT trade_status
        FROM si_trade_calendar
        WHERE trade_date=:trade_date
        LIMIT 1
        """,
        {"trade_date": trade_date.isoformat()},
    )
    is_open = bool(calendar_row and int(calendar_row.get("trade_status") or 0) == 1)
    if str(payload.get("status") or "").upper() == "SKIPPED":
        if is_open:
            return False, "sim_trade_signal_prepare: open trade date cannot be skipped"
        return True, "sim_trade_signal_prepare verified market-closed skip"
    if not is_open:
        return False, "sim_trade_signal_prepare: PASS receipt date is not an open session"

    previous_row = _read_one(
        engine,
        """
        SELECT MAX(trade_date) AS trade_date
        FROM si_trade_calendar
        WHERE trade_status=1 AND trade_date < :trade_date
        """,
        {"trade_date": trade_date.isoformat()},
    )
    previous_open = _coerce_date(previous_row.get("trade_date"))
    signal_date = date.fromisoformat(str(payload.get("signal_date") or ""))
    if previous_open is None or signal_date != previous_open:
        return False, "sim_trade_signal_prepare: signal date is not the previous open session"

    recommendation_rows = _read_all(
        engine,
        """
        SELECT stock_code
        FROM st_recommended_stocks
        WHERE pick_date=:signal_date
          AND (recommend_status IS NULL OR recommend_status='ALLOW')
        ORDER BY stock_code
        """,
        {"signal_date": signal_date.isoformat()},
    )
    recommendation_codes = [
        str(row.get("stock_code") or "").strip().zfill(6)
        for row in recommendation_rows
    ]
    if (
        not recommendation_codes
        or len(recommendation_codes) != len(set(recommendation_codes))
        or any(
            re.fullmatch(r"\d{6}", code) is None
            for code in recommendation_codes
        )
    ):
        return False, "sim_trade_signal_prepare: recommendation identity set is empty or invalid"
    if (
        len(recommendation_codes) != int(payload["recommendation_count"])
        or len(recommendation_codes)
        != int(payload["recommendation_code_count"])
        or _sim_identity_set_hash(recommendation_codes)
        != payload.get("recommendation_code_set_hash")
    ):
        return False, "sim_trade_signal_prepare: recommendation set differs from receipt"

    try:
        from server.engine.sim_trade_engine import STRATEGY_CONFIG
    except ImportError:
        return False, "sim_trade_signal_prepare: strategy catalog is unavailable"
    strategy_keys = set(STRATEGY_CONFIG)
    if int(payload["strategy_count"]) != len(strategy_keys) or not strategy_keys:
        return False, "sim_trade_signal_prepare: strategy catalog differs from receipt"

    signal_rows = _read_all(
        engine,
        """
        SELECT stock_code, strategy_type, updated_at
        FROM st_sim_signal
        WHERE trade_mode='live'
          AND signal_date=:signal_date
          AND trade_date=:trade_date
        ORDER BY stock_code, strategy_type
        """,
        {
            "signal_date": signal_date.isoformat(),
            "trade_date": trade_date.isoformat(),
        },
    )
    identities = [
        f"{str(row.get('stock_code') or '').strip().zfill(6)}:"
        f"{str(row.get('strategy_type') or '').strip()}"
        for row in signal_rows
    ]
    if len(identities) != len(set(identities)):
        return False, "sim_trade_signal_prepare: persisted signal identities are duplicated"
    recommendation_set = set(recommendation_codes)
    for row, identity in zip(signal_rows, identities):
        code, strategy_key = identity.split(":", 1)
        updated_at = _coerce_datetime(row.get("updated_at"))
        if (
            code not in recommendation_set
            or strategy_key not in strategy_keys
            or updated_at is None
            or updated_at < receipt_started - timedelta(minutes=5)
            or updated_at > receipt_finished + timedelta(minutes=5)
        ):
            return False, "sim_trade_signal_prepare: persisted signal scope or freshness is invalid"
    if not (
        len(signal_rows)
        == int(payload["signal_count"])
        == int(payload["signal_identity_count"])
        == int(payload["allowed_count"])
    ) or (
        _sim_identity_set_hash(identities)
        != payload.get("signal_identity_hash")
    ):
        return False, "sim_trade_signal_prepare: persisted signal set differs from receipt"
    expected_decisions = len(recommendation_codes) * len(strategy_keys)
    if (
        int(payload["allowed_count"])
        + int(payload["rejected_count"])
        != expected_decisions
    ):
        return False, "sim_trade_signal_prepare: decision accounting is incomplete"
    return (
        True,
        "sim_trade_signal_prepare exact pool verified: "
        f"recommendations={len(recommendation_codes)} "
        f"strategies={len(strategy_keys)} signals={len(signal_rows)}",
    )


def _validate_etf_forward_receipt(
    engine: Engine,
    *,
    output: str | None,
    now: datetime,
    release_target_date: date | None = None,
) -> tuple[bool, str]:
    payload = _etf_forward_payload(output)
    if payload is None or _etf_forward_output_status(output, return_code=0) != "success":
        return False, "etf_forward_daily: exact PASS receipt is missing or invalid"
    trade_date = str(payload["trade_date"])
    if (
        release_target_date is not None
        and trade_date != release_target_date.isoformat()
    ):
        return False, "etf_forward_daily: receipt date differs from release target"
    try:
        from tools.run_etf_forward_daily import ETF_CLOSE_READY_TIME

        authoritative = authoritative_closed_trade_date(
            engine,
            now=now,
            close_ready_time=ETF_CLOSE_READY_TIME,
        )
    except Exception as exc:
        return False, f"etf_forward_daily: closed-session calendar unavailable: {exc}"
    if not authoritative or trade_date != authoritative:
        return False, (
            "etf_forward_daily: receipt is not for the authoritative latest "
            "closed session"
        )
    market = payload["market_data"]
    expected_database = market["database"]
    try:
        from tools.sync_etf_bigqmt_daily import validate_partition_rows

        with engine.connect() as connection:
            rows = connection.execute(
                text(
                    """
                    SELECT etf_code,trade_time,trade_date,k_type,adjust_type,
                           `open`,`close`,high,low,volume,amount,pre_close,
                           `change`,change_pct,data_source,validation_source,
                           validation_status,batch_id,data_version,
                           quality_status,permission_status
                      FROM sm_etf_kline
                     WHERE trade_date=:trade_date
                       AND k_type=1 AND adjust_type IN (0,1)
                     ORDER BY adjust_type,etf_code
                    """
                ),
                {"trade_date": trade_date},
            ).mappings().all()
        actual = validate_partition_rows(rows, trade_date=trade_date)
    except Exception as exc:  # fail closed on missing schema or malformed rows
        return False, f"etf_forward_daily: database partition invalid: {exc}"
    if actual != expected_database:
        return False, "etf_forward_daily: database partition differs from receipt"

    forward = payload["forward_ledger"]
    if trade_date != now.date().isoformat():
        if (
            forward.get("status")
            != "NOT_RUN_HISTORICAL_BACKFILL_PROHIBITED"
            or forward.get("data_date") != trade_date
        ):
            return False, (
                "etf_forward_daily: prior closed session must not append a "
                "forward observation"
            )
        return (
            True,
            "etf_forward_daily exact 28-row prior closed partition verified: "
            f"{trade_date}",
        )
    if forward.get("status") != "PASS":
        return False, (
            "etf_forward_daily: current closed session lacks its forward observation"
        )
    try:
        with engine.connect() as connection:
            observations = connection.execute(
                text(
                    """
                    SELECT strategy_version,data_date,config_hash,input_hash,
                           signal_type
                      FROM st_etf_forward_observation
                     WHERE strategy_version=:strategy_version
                       AND data_date=:data_date
                    """
                ),
                {
                    "strategy_version": forward["strategy_version"],
                    "data_date": trade_date,
                },
            ).mappings().all()
    except Exception as exc:
        return False, f"etf_forward_daily: forward ledger unavailable: {exc}"
    if len(observations) != 1:
        return False, "etf_forward_daily: exact forward observation is missing or duplicated"
    observation = observations[0]
    if (
        str(observation.get("data_date"))[:10] != trade_date
        or observation.get("config_hash") != forward.get("config_hash")
        or observation.get("input_hash") != forward.get("input_hash")
        or observation.get("signal_type") != forward.get("signal_type")
    ):
        return False, "etf_forward_daily: persisted observation differs from receipt"
    return True, f"etf_forward_daily exact 28-row partition and observation verified: {trade_date}"


def _validate_dividend_eastmoney_receipt(
    engine: Engine, *, output: str | None, now: datetime,
) -> tuple[bool, str]:
    payload = _dividend_eastmoney_payload(output)
    if payload is None or _dividend_eastmoney_output_status(output, return_code=0) != "success":
        return False, "stock_dividend_eastmoney: exact acquisition receipt is invalid"
    if payload["sync_date"] != now.date().isoformat():
        return False, "stock_dividend_eastmoney: stale or future receipt date"
    try:
        from biz.stock_market.sync_dividend_eastmoney import (
            _validate_persisted_batch, load_authoritative_universe, pagination_summary, SHANGHAI,
        )
        with engine.connect() as connection:
            manifest = _validate_persisted_batch(
                connection, payload["database"]["batch_id"], payload["collection"], verify_rows=False,
            )
        observed_at = datetime.fromisoformat(manifest["observed_at"])
        if observed_at.tzinfo is not None:
            observed_at = observed_at.astimezone(SHANGHAI).replace(tzinfo=None)
        comparison_now = now
        if comparison_now.tzinfo is not None:
            comparison_now = comparison_now.astimezone(SHANGHAI).replace(tzinfo=None)
        if observed_at.date().isoformat() != payload["sync_date"] or observed_at > comparison_now:
            raise RuntimeError("source observation time differs")
        universe = load_authoritative_universe(engine, as_of=payload["sync_date"], known_at=observed_at)
        expected_catalog = {"batch_id": universe.catalog_batch_id, "manifest_hash": universe.catalog_manifest_hash,
                            "member_set_hash": universe.catalog_member_set_hash, "captured_at": universe.catalog_captured_at,
                            "target_code_set_hash": universe.code_set_hash}
        if payload["catalog"] != expected_catalog:
            raise RuntimeError("catalog frozen identity differs")
        if (manifest["requested_codes"] != list(universe.codes)
            or pagination_summary(manifest["pagination"]) != payload["pagination_summary"]):
            raise RuntimeError("persisted full pagination or source scope differs")
    except Exception as exc:
        return False, f"stock_dividend_eastmoney: persisted source validation failed: {type(exc).__name__}"
    return True, ("stock_dividend_eastmoney acquisition complete: "
                  f"codes={len(universe.codes)} events={payload['collection']['row_count']}; "
                  f"future_events_retained={payload['collection']['deferred_event_count']}; "
                  f"source_fields_missing={payload['source_quality']['missing_event_count']}")



def _validate_trading_v3_decision_receipt(
    engine: Engine,
    *,
    output: str | None,
    started_at: datetime,
    release_target_date: date | None = None,
) -> tuple[bool, str]:
    """Bind scheduler success/block to one exact persisted decision run."""

    payload = _trading_v3_decision_payload(output)
    if payload is None:
        return False, "trading_v3: exact decision result payload is missing"
    run_uid = str(payload.get("run_uid") or "")
    trade_date_raw = str(payload.get("trade_date") or "")
    forecast_count = payload.get("forecast_count")
    target_count = payload.get("target_count")
    if (
        re.fullmatch(r"[0-9a-f]{32}", run_uid) is None
        or not isinstance(forecast_count, int)
        or isinstance(forecast_count, bool)
        or forecast_count < 0
        or not isinstance(target_count, int)
        or isinstance(target_count, bool)
        or target_count < 0
        or target_count > forecast_count
    ):
        return False, "trading_v3: result identity/count contract is invalid"
    if release_target_date is not None:
        expected_decision_at = datetime.combine(
            release_target_date,
            time(16, 5),
        )
        receipt_decision_at = _coerce_datetime(payload.get("decision_at"))
        if (
            trade_date_raw != release_target_date.isoformat()
            or receipt_decision_at != expected_decision_at
            or str(payload.get("mode") or "") != "close"
            or payload.get("execution_enabled") is not False
            or str(payload.get("actionable_status") or "").upper()
            != "REPLAY_ONLY"
            or int(payload.get("paper_order_count") or 0) != 0
            or int(payload.get("real_order_count") or 0) != 0
            or int(payload.get("position_state_updates") or 0) != 0
            or list(payload.get("paper_orders") or [])
        ):
            return False, (
                "trading_v3: release replay date/safety contract differs: "
                f"expected_date={release_target_date.isoformat()} "
                f"output_date={trade_date_raw}"
            )
    rows = _read_all(
        engine,
        """
        SELECT run_uid, trade_date, status, forecast_count, target_count,
               regime_json, portfolio_json, result_hash, completed_at,
               (SELECT COUNT(*) FROM st_alpha_forecast_v3
                WHERE run_uid=:run_uid) AS actual_forecast_count,
               (SELECT COUNT(*) FROM st_target_portfolio_v3
                WHERE run_uid=:run_uid) AS actual_target_count,
               (SELECT COUNT(*) FROM st_theme_signal_v3
                WHERE run_uid=:run_uid) AS actual_theme_signal_count,
               (SELECT COUNT(*) FROM st_trade_hypothesis_v3
                WHERE run_uid=:run_uid) AS actual_hypothesis_count
        FROM st_decision_run_v3
        WHERE run_uid=:run_uid
        """,
        {"run_uid": run_uid},
    )
    if len(rows) != 1:
        return False, (
            "trading_v3: exact persisted run is missing or duplicated: "
            f"run_uid={run_uid} rows={len(rows)}"
        )
    row = rows[0]
    persisted_trade_date = _coerce_date(row.get("trade_date"))
    persisted_status = str(row.get("status") or "").upper()
    persisted_count = int(row.get("forecast_count") or 0)
    persisted_target_count = int(row.get("target_count") or 0)
    actual_forecast_count = int(row.get("actual_forecast_count") or 0)
    actual_target_count = int(row.get("actual_target_count") or 0)
    actual_theme_signal_count = int(
        row.get("actual_theme_signal_count") or 0
    )
    actual_hypothesis_count = int(row.get("actual_hypothesis_count") or 0)
    completed_at = _coerce_datetime(row.get("completed_at"))
    expected_status = str(payload.get("run_status") or "").upper()
    if (
        persisted_trade_date is None
        or persisted_trade_date.isoformat() != trade_date_raw
        or persisted_status != expected_status
        or persisted_count != forecast_count
        or persisted_target_count != target_count
        or actual_forecast_count != forecast_count
        or actual_target_count != target_count
        or completed_at is None
        or completed_at < started_at - timedelta(minutes=5)
    ):
        return False, (
            "trading_v3: persisted receipt differs from process result: "
            f"run_uid={run_uid} output_date={trade_date_raw} "
            f"db_date={persisted_trade_date} output_status={expected_status} "
            f"db_status={persisted_status} output_forecasts={forecast_count} "
            f"db_forecasts={persisted_count} "
            f"actual_forecasts={actual_forecast_count} "
            f"output_targets={target_count} "
            f"db_targets={persisted_target_count} "
            f"actual_targets={actual_target_count} "
            f"completed_at={completed_at}"
        )
    if persisted_status == "COMPLETED" and persisted_count <= 0:
        return False, (
            "trading_v3: COMPLETED run has an empty forecast ledger: "
            f"run_uid={run_uid}"
        )
    if persisted_count == 0 and persisted_status != "BLOCKED":
        return False, (
            "trading_v3: empty forecast ledger is not BLOCKED: "
            f"run_uid={run_uid} status={persisted_status}"
        )
    try:
        from server.trading_v3.decision_truth import (
            DECISION_INTEGRITY_SCHEMA_VERSION,
            FORECAST_LEDGER_SQL_COLUMNS,
            canonical_forecast_ledger,
            canonical_hash,
            canonical_target_ledger,
            decision_result_hash,
        )

        def _json_object(value: Any) -> dict[str, Any]:
            if isinstance(value, Mapping):
                return dict(value)
            parsed = json.loads(str(value or "{}"))
            if not isinstance(parsed, Mapping):
                raise ValueError("persisted JSON is not an object")
            return dict(parsed)

        portfolio = _json_object(row.get("portfolio_json"))
        regime = _json_object(row.get("regime_json"))
        integrity = dict(portfolio.get("decision_integrity") or {})
        forecast_rows = _read_all(
            engine,
            f"""
            SELECT {FORECAST_LEDGER_SQL_COLUMNS}
            FROM st_alpha_forecast_v3
            WHERE run_uid=:run_uid
            ORDER BY rank_no, stock_code, strategy_key, forecast_id
            """,
            {"run_uid": run_uid},
        )
        target_rows = _read_all(
            engine,
            """
            SELECT *
            FROM st_target_portfolio_v3
            WHERE run_uid=:run_uid
            ORDER BY rank_no, stock_code
            """,
            {"run_uid": run_uid},
        )
        if persisted_trade_date is None:
            raise ValueError("persisted trade date is missing")
        target_ledger = canonical_target_ledger(
            target_rows,
            run_uid=run_uid,
            trade_date=persisted_trade_date,
            persisted=True,
        )
        forecast_ledger = canonical_forecast_ledger(forecast_rows)
        integrity_checks = (
            str(integrity.get("schema_version") or "")
            == DECISION_INTEGRITY_SCHEMA_VERSION,
            int(integrity.get("forecast_count") or 0)
            == actual_forecast_count,
            len(forecast_rows) == actual_forecast_count,
            canonical_hash(forecast_ledger)
            == str(integrity.get("forecast_ledger_hash") or ""),
            int(integrity.get("target_count") or 0)
            == actual_target_count,
            int(integrity.get("persisted_theme_signal_count") or 0)
            == actual_theme_signal_count,
            int(integrity.get("hypothesis_count") or 0)
            == actual_hypothesis_count,
            canonical_hash(target_ledger)
            == str(integrity.get("target_ledger_hash") or ""),
            decision_result_hash(
                regime=regime,
                portfolio=portfolio,
                forecast_count=actual_forecast_count,
                theme_signal_count=int(
                    integrity.get("raw_theme_signal_count") or 0
                ),
                hypothesis_count=actual_hypothesis_count,
            )
            == str(row.get("result_hash") or ""),
        )
    except (
        ArithmeticError,
        AttributeError,
        TypeError,
        ValueError,
        json.JSONDecodeError,
    ) as exc:
        return False, (
            "trading_v3: persisted decision integrity is unreadable: "
            f"run_uid={run_uid} error={exc}"
        )
    if not all(integrity_checks):
        return False, (
            "trading_v3: persisted decision integrity or forecast/target ledger "
            f"differs from receipt: run_uid={run_uid}"
        )
    return True, (
        "trading_v3 exact decision receipt verified: "
        f"run_uid={run_uid} trade_date={trade_date_raw} "
        f"forecast_count={persisted_count} "
        f"target_count={persisted_target_count} status={persisted_status}"
    )


def _validate_daily_universe_coverage(
    engine: Engine,
    *,
    task_type: str,
    target_date: date,
    decision_known_at: datetime,
) -> tuple[bool, str]:
    """Reconcile derived daily outputs with one immutable catalog manifest."""

    target = target_date.isoformat()
    universe = load_daily_stock_universe(
        engine,
        target,
        decision_known_at=decision_known_at,
    )
    kline_rows = _read_all(
        engine,
        """
        SELECT stock_code, volume, amount
        FROM sm_stock_kline
        WHERE trade_date=:target_date AND k_type=1 AND adjust_type=0
        ORDER BY stock_code
        """,
        {"target_date": target},
    )
    if task_type == "market_overview_daily":
        audit = validate_daily_stock_coverage(
            universe,
            kline_rows=kline_rows,
        )
        overview = _read_one(
            engine,
            """
            SELECT total
            FROM sm_market_overview_daily
            WHERE trade_date=:target_date
            """,
            {"target_date": target},
        )
        total = int(overview.get("total") or 0)
        if total != universe.expected_count:
            return (
                False,
                "sm_market_overview_daily catalog coverage differs: "
                f"date={target} total={total} expected={universe.expected_count} "
                f"catalog_hash={universe.expected_code_set_hash}",
            )
        return (
            True,
            "sm_market_overview_daily catalog coverage verified: "
            f"date={target} count={audit['kline_count']} "
            f"catalog_hash={universe.expected_code_set_hash}",
        )

    flow_rows = _read_all(
        engine,
        """
        SELECT stock_code
        FROM sm_stock_capital_flow_daily
        WHERE trade_date=:target_date
        ORDER BY stock_code
        """,
        {"target_date": target},
    )
    audit = validate_daily_stock_coverage(
        universe,
        kline_rows=kline_rows,
        flow_rows=flow_rows,
    )
    if task_type in {
        "capital_flow_batch_fast",
        "analysis_fast",
        "analysis_morning_strict",
        "analysis_premarket_external",
    }:
        return (
            True,
            f"{task_type} exact capital-flow/catalog coverage verified: "
            f"date={target} expected={audit['expected_count']} "
            f"traded={audit['traded_count']} flow={audit['flow_count']} "
            f"catalog_hash={universe.expected_code_set_hash}",
        )
    snapshot_rows = _read_all(
        engine,
        """
        SELECT stock_code, volume, amount
        FROM sm_stock_snapshot
        WHERE trade_date=:target_date
        ORDER BY stock_code
        """,
        {"target_date": target},
    )
    validate_daily_stock_coverage(universe, kline_rows=snapshot_rows)
    return (
        True,
        "sm_stock_snapshot source/catalog coverage verified: "
        f"date={target} expected={audit['expected_count']} "
        f"traded={audit['traded_count']} suspended={audit['suspended_count']} "
        f"flow={audit['flow_count']} catalog_hash={universe.expected_code_set_hash}",
    )


def _minimum_expected_finance_report_date(as_of: date) -> date:
    return finance_disclosure_gate(as_of).minimum_report_date


def _finance_empty_source_receipt_valid(
    value: Any,
    *,
    stock_code: str,
    source: str,
    known_at: datetime,
) -> bool:
    if not isinstance(value, Mapping):
        return False
    sweeps = value.get("sweeps")
    try:
        sweep_count = int(value.get("stable_sweep_count"))
    except (TypeError, ValueError, OverflowError):
        return False
    stable_hash = str(value.get("stable_content_sha256") or "")
    expected_stable_hash = canonical_hash({
        "schema": "probiga.eastmoney-finance-issuer-response.v1",
        "stock_code": stock_code,
        "rows": [],
    })
    captured_at = _coerce_datetime(value.get("captured_at"))
    if (
        value.get("schema")
        != "probiga.eastmoney-finance-issuer-capture.v1"
        or str(value.get("source") or "") != source
        or value.get("endpoint")
        != "https://datacenter.eastmoney.com/securities/api/data/get"
        or str(value.get("stock_code") or "").zfill(6) != stock_code
        or value.get("stability_status") != "STABLE_DOUBLE_SWEEP"
        or sweep_count != 2
        or stable_hash != expected_stable_hash
        or captured_at is None
        or captured_at > known_at
        or not isinstance(sweeps, list)
        or len(sweeps) != sweep_count
    ):
        return False
    for sweep_no, sweep in enumerate(sweeps, start=1):
        if not isinstance(sweep, Mapping):
            return False
        try:
            page_count = int(sweep.get("page_count"))
            total_count = int(sweep.get("total_count"))
            row_count = int(sweep.get("row_count"))
        except (TypeError, ValueError, OverflowError):
            return False
        raw_hashes = sweep.get("page_raw_sha256")
        content_hashes = sweep.get("page_content_sha256")
        page_row_counts = sweep.get("page_row_counts")
        if (
            int(sweep.get("sweep_no") or 0) != sweep_no
            or page_count < 1
            or total_count != 0
            or row_count != 0
            or str(sweep.get("content_sha256") or "") != stable_hash
            or not isinstance(raw_hashes, list)
            or not isinstance(content_hashes, list)
            or not isinstance(page_row_counts, list)
            or len(raw_hashes) != page_count
            or len(content_hashes) != page_count
            or len(page_row_counts) != page_count
            or any(not _is_hex(item, 64) for item in raw_hashes)
            or any(not _is_hex(item, 64) for item in content_hashes)
            or any(type(item) is not int or item != 0 for item in page_row_counts)
        ):
            return False
    return True


def _validate_finance_scheduler_coverage(
    engine: Engine,
    *,
    started_at: datetime,
    now: datetime,
    target_date: date | None = None,
    output: str | None = None,
) -> tuple[bool, str]:
    """Verify this run's immutable full-catalog disposition seal."""

    payloads = []
    for line in str(output or "").splitlines():
        try:
            item = json.loads(line.strip())
        except (TypeError, ValueError):
            continue
        if isinstance(item, Mapping) and item.get("schema") in {
            "probiga.finance-sync-result.v2", "probiga.finance-atomic-batch-result.v1",
        }:
            payloads.append(item)
    if len(payloads) != 1 or scheduler_output_status(
        {"task_type": "stock_finance"}, output, return_code=0,
    ) not in {"success", "degraded"}:
        return False, "stock_finance: current run's valid atomic seal receipt is required"
    payload = payloads[0]
    submitted = (
        payload.get("atomic_batch")
        if payload.get("schema") == "probiga.finance-sync-result.v2"
        else payload
    )
    if not isinstance(submitted, Mapping):
        return False, "stock_finance: output atomic seal is missing"
    target = target_date or now.date()
    if submitted.get("as_of_date") != target.isoformat():
        return False, "stock_finance: output atomic seal target differs"
    catalog, eligible_codes = load_target_stock_catalog(
        engine, target_date=target.isoformat(), decision_known_at=now,
    )
    expected_codes = set(eligible_codes)
    if not expected_codes or len(expected_codes) != len(eligible_codes):
        return False, "stock_finance: authoritative QMT stock universe is empty or inconsistent"
    try:
        atomic_seal = load_finance_atomic_batch_seal(
            engine, codes=sorted(expected_codes), decision_at=now,
            as_of_date=target,
            seal_coverage_id=str(submitted.get("seal_coverage_id") or ""),
            verify_source_rows=False,
        )
    except Exception as exc:
        return False, f"stock_finance: output atomic seal validation failed: {type(exc).__name__}:{exc}"
    completed = _coerce_datetime(atomic_seal.get("completed_known_at"))
    members = atomic_seal.get("members")
    if (
        not atomic_seal
        or completed is None
        or not (started_at - timedelta(minutes=5) <= completed <= now)
        or atomic_seal.get("as_of_date") != target.isoformat()
        or atomic_seal.get("seal_coverage_id") != submitted.get("seal_coverage_id")
        or atomic_seal.get("batch_root_sha256") != submitted.get("batch_root_sha256")
        or int(atomic_seal.get("eligible_code_count") or 0) != len(expected_codes)
        or not isinstance(members, Mapping)
        or set(members) != expected_codes
        or any(
            atomic_seal.get(field) != submitted.get(field)
            for field in (
                "data_excluded_count", "available_code_count", "data_excluded_codes",
                "data_excluded_reasons", "data_exclusions",
            )
        )
    ):
        return False, "stock_finance: output seal identity, full catalog or exclusions differ"
    excluded = int(atomic_seal["data_excluded_count"])
    if payload.get("status") != ("DEGRADED" if excluded else "PASS"):
        return False, "stock_finance: output disposition status differs"
    return (
        True,
        "stock_finance current-run full-market PIT seal verified: "
        f"codes={len(expected_codes)} available={len(expected_codes) - excluded} "
        f"data_excluded={excluded} seal={atomic_seal['seal_coverage_id']}",
    )


def _validate_requirement(
    engine: Engine,
    requirement: TableRequirement,
    *,
    started_at: datetime,
    now: datetime,
    output: str | None = None,
    target_date_override: date | None = None,
) -> tuple[bool, str]:
    columns = _table_columns(engine, requirement.table)
    if not columns:
        return False, f"{requirement.table}: target table does not exist"

    target_date = target_date_override or _resolve_target_date(
        engine,
        requirement,
        started_at=started_at,
        now=now,
        output=output,
    )
    where_parts: list[str] = []
    params: dict[str, Any] = {}
    if requirement.where_sql:
        where_parts.append(f"({requirement.where_sql})")
    if requirement.date_col:
        if requirement.date_col not in columns:
            return False, f"{requirement.table}: date column {requirement.date_col} does not exist"
        start_date = target_date.isoformat()
        end_date = (target_date + timedelta(days=1)).isoformat()
        where_parts.append(f"{quote_identifier(requirement.date_col)} >= :target_start")
        where_parts.append(f"{quote_identifier(requirement.date_col)} < :target_end")
        params.update({"target_start": start_date, "target_end": end_date})

    where_sql = " WHERE " + " AND ".join(where_parts) if where_parts else ""
    if (
        requirement.min_rows == 1
        and not requirement.distinct_col
        and not requirement.date_col
        and not requirement.require_fresh
        and requirement.where_sql
    ):
        # This threshold only asks whether a qualifying row exists. Counting the
        # entire history (or computing its latest timestamp) cannot establish
        # the current run's coverage; the task-specific receipt below does that.
        row = _read_one(
            engine,
            f"SELECT /*+ MAX_EXECUTION_TIME(3500) */ 1 AS found "
            f"FROM {quote_identifier(requirement.table)}{where_sql} LIMIT 1",
            params,
        )
        if not row.get("found"):
            return False, f"{requirement.table}: only 0 rows, expected >= 1"
        return True, f"{requirement.table}: at least one qualifying row"

    select_parts = ["COUNT(*) AS row_count"]
    if requirement.distinct_col:
        if requirement.distinct_col not in columns:
            return False, f"{requirement.table}: distinct column {requirement.distinct_col} does not exist"
        select_parts.append(f"COUNT(DISTINCT {quote_identifier(requirement.distinct_col)}) AS distinct_count")
    freshness_col = requirement.freshness_col if requirement.freshness_col in columns else None
    if freshness_col:
        select_parts.append(f"MAX({quote_identifier(freshness_col)}) AS max_freshness")
    if requirement.date_col:
        select_parts.append(f"MAX({quote_identifier(requirement.date_col)}) AS max_data_time")

    row = _read_one(
        engine,
        f"SELECT {', '.join(select_parts)} FROM {quote_identifier(requirement.table)}{where_sql}",
        params,
    )
    row_count = int(row.get("row_count") or 0)
    if row_count < requirement.min_rows:
        date_note = f" for {target_date.isoformat()}" if requirement.date_col else ""
        return (
            False,
            f"{requirement.table}{date_note}: only {row_count} rows, expected >= {requirement.min_rows}",
        )

    distinct_count = int(row.get("distinct_count") or 0)
    if requirement.distinct_col and distinct_count < requirement.min_distinct:
        date_note = f" for {target_date.isoformat()}" if requirement.date_col else ""
        return (
            False,
            f"{requirement.table}{date_note}: only {distinct_count} distinct {requirement.distinct_col}, "
            f"expected >= {requirement.min_distinct}",
        )

    if requirement.require_fresh and freshness_col:
        max_freshness = _coerce_datetime(row.get("max_freshness"))
        fresh_after = started_at - timedelta(minutes=5)
        if not max_freshness or max_freshness < fresh_after:
            return (
                False,
                f"{requirement.table}: data exists but was not refreshed by this run "
                f"(max {freshness_col}={row.get('max_freshness')})",
            )

    target_note = f" date={target_date.isoformat()}" if requirement.date_col else ""
    distinct_note = f" distinct_{requirement.distinct_col}={distinct_count}" if requirement.distinct_col else ""
    return True, f"{requirement.table}{target_note} rows={row_count}{distinct_note}"


def _release_target_date_from_task(task: Mapping[str, Any]) -> date | None:
    """Read the scheduler-bound release target; reject unaudited injection."""

    raw = str(task.get("_release_target_date") or "").strip()
    if not raw:
        return None
    if str(task.get("_trigger_source") or "").strip() != "release_catchup":
        raise ValueError("release validation target has no catch-up authority")
    try:
        parsed = date.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError("release validation target date is invalid") from exc
    if parsed.isoformat() != raw:
        raise ValueError("release validation target date is invalid")
    return parsed


def _table_columns(engine: Engine, table_name: str) -> set[str]:
    # The information_schema query does not contain the target table in its
    # FROM clause, so route explicitly before inspecting external tables.
    metadata_engine = routed_read_engine(
        f"SELECT * FROM {quote_identifier(table_name)}",
        engine,
    )
    rows = _read_all(
        metadata_engine,
        """
        SELECT COLUMN_NAME
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = :table_name
        """,
        {"table_name": table_name},
    )
    return {str(row.get("COLUMN_NAME")) for row in rows}


def _read_one(engine: Engine, sql: str, params: Mapping[str, Any] | None = None) -> dict[str, Any]:
    rows = _read_all(engine, sql, params)
    return rows[0] if rows else {}


def _read_all(engine: Engine, sql: str, params: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
    read_engine = routed_read_engine(sql, engine)
    with read_engine.connect() as conn:
        result = conn.execute(text(sql), dict(params or {}))
        return [dict(row) for row in result.mappings().all()]


def _resolve_target_date(
    engine: Engine,
    requirement: TableRequirement,
    *,
    started_at: datetime,
    now: datetime,
    output: str | None = None,
) -> date:
    if requirement.target == "output_date":
        output_date = _extract_output_date(output)
        if output_date is None:
            raise ValueError(
                f"{requirement.table}: task output is missing one unambiguous DATE=YYYY-MM-DD marker"
            )
        return output_date
    if requirement.target == "latest_trade_date":
        return _latest_trade_date(engine, now=now, ready_time=requirement.ready_time) or started_at.date()
    if requirement.target == "previous_trade_date":
        return _previous_trade_date(engine, ref_date=started_at.date()) or started_at.date()
    if requirement.target == "latest_kline_date":
        return _latest_kline_date(engine) or _latest_trade_date(engine, now=now, ready_time=requirement.ready_time) or started_at.date()
    return started_at.date()


def _extract_output_date(output: str | None) -> date | None:
    """Return the one exact data-date marker emitted by a provider task."""

    candidates = {
        match.group(1)
        for line in str(output or "").splitlines()
        if (match := re.fullmatch(r"\s*DATE=(\d{4}-\d{2}-\d{2})\s*", line))
    }
    if len(candidates) != 1:
        return None
    candidate = next(iter(candidates))
    try:
        parsed = datetime.strptime(candidate, "%Y-%m-%d").date()
    except ValueError:
        return None
    return parsed if parsed.isoformat() == candidate else None


def _latest_trade_date(engine: Engine, *, now: datetime, ready_time: str) -> date | None:
    comparator = "<=" if _time_reached(now, ready_time) else "<"
    row = _read_one(
        engine,
        f"""
        SELECT MAX(trade_date) AS trade_date
        FROM si_trade_calendar
        WHERE trade_status = 1
          AND trade_date {comparator} :today
        """,
        {"today": now.date().isoformat()},
    )
    return _coerce_date(row.get("trade_date"))


def _previous_trade_date(engine: Engine, *, ref_date: date) -> date | None:
    row = _read_one(
        engine,
        """
        SELECT MAX(trade_date) AS trade_date
        FROM si_trade_calendar
        WHERE trade_status = 1
          AND trade_date < :ref_date
        """,
        {"ref_date": ref_date.isoformat()},
    )
    return _coerce_date(row.get("trade_date")) or _latest_kline_date(engine)


def _latest_kline_date(engine: Engine) -> date | None:
    # 反向扫描而不是 MAX()：idx_date_ktype 以 trade_date 打头，k_type 的等值
    # 条件挡不住 MIN/MAX 优化，MAX() 会扫完 700 万行索引（实测 3.1 秒）；
    # 反向扫描命中第一行就停，答案相同。
    row = _read_one(
        engine,
        """
        SELECT trade_date AS trade_date
        FROM sm_stock_kline
        WHERE k_type = 1
        ORDER BY trade_date DESC
        LIMIT 1
        """,
    )
    return _coerce_date(row.get("trade_date"))


def _time_reached(now: datetime, hhmm: str) -> bool:
    try:
        hour, minute = str(hhmm or "00:00").split(":", 1)
        return now.hour * 60 + now.minute >= int(hour) * 60 + int(minute)
    except Exception:
        return True


def _coerce_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    parsed = _coerce_datetime(value)
    return parsed.date() if parsed else None


def _coerce_datetime(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    text_value = str(value).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(text_value[: len(fmt)], fmt)
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(text_value.replace("Z", "+00:00")).replace(tzinfo=None)
    except Exception:
        return None
