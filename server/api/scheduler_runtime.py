# -*- coding: utf-8 -*-
import ctypes
import faulthandler
import logging
import hashlib
import json
import os
import re
import signal
import socket
import stat
import subprocess
_REAL_POPEN = subprocess.Popen
import sys
import threading
import time
import uuid
from collections.abc import Mapping
from datetime import date, datetime, time as datetime_time, timedelta
from socket import gethostname
from pathlib import Path
from urllib.request import Request, urlopen

from sqlalchemy import event, text

from server.common.component_release import (
    runtime_component_build_sha,
    runtime_contract_build_sha,
)
from server.common.component_release_attestation import resolve_active_linux_component

from server.common.qmt_daily_market_truth import (
    QMT_DAILY_CAPTURE_READY_TIME,
    QmtDailyMarketNotFinal,
    load_qmt_daily_market_truth,
)
from server.api.routers._engine import get_engine
from server.common.authoritative_market_clock import (
    DAILY_CLOSE_READY_TIME,
    PRODUCTION_TIMEZONE,
    STOCK_MINUTE_CAPTURE_READY_TIME,
    STRATEGY_POOL_PREMARKET_PUBLICATION_DEADLINE,
    STRATEGY_POOL_PREMARKET_REVISION_TIME,
    authoritative_closed_trade_date,
    authoritative_elapsed_trade_date,
    authoritative_stock_minute_trade_date,
    resolve_strategy_pool_decision_slot,
)
from server.common.config import get_api_mysql_pool_config, get_mysql_url, get_scheduler_runtime_config
from server.common.engine_factory import create_pooled_engine
from server.common.daily_delivery_control import (
    DELIVERY_RECEIPT_SCHEMA,
    DailyDeliveryFenceLost,
    analysis_publication_reference,
    analysis_publication_degradations,
    bind_analysis_publication_checkpoint,
    bind_announcement_receipt_checkpoint,
    bind_frozen_pool_decision,
    build_terminal_delivery_receipt,
    completed_data_stage_status,
    daily_session_identity,
    finish_daily_stage_attempt,
    load_daily_delivery_session,
    persist_terminal_delivery_receipt,
    renew_daily_stage_lease,
    score_snapshot_identity,
    select_frozen_initial_announcement_source,
    start_daily_stage_attempt,
    strategy_release_identity,
    validate_frozen_pool_decision,
)
from server.common.analysis_pool_receipt import (
    ANALYSIS_POOL_PUBLISHER_TASK_TYPES,
    ANALYSIS_SCORE_PUBLICATION_TASK_TYPES,
    PREMARKET_POOL_TASK,
    canonical_sha256,
    read_persisted_pool_manifest,
    research_only_publication_is_safe,
)
from server.common.process_env import build_child_env
from server.common.scheduler_task_retirement import is_retired_provider_task
from server.common.qmt_edge_release_receipt import (
    check_qmt_edge_release_activation,
)
from server.common.release_data_readiness_contract import (
    FINALIZED_MINUTE_TASK_TYPES,
    DAILY_DATA_INGESTION_TASK_TYPES,
    DAILY_RESULT_NONTERMINAL_TASK_TYPES,
    DAILY_RESULT_POST_DELIVERY_DEPENDENCIES,
    DAILY_RESULT_RECOVERY_DEPENDENCIES,
    DAILY_RESULT_RECOVERY_TASK_TYPES,
    DAILY_RESULT_TARGET_BOUND_TASK_TYPES,
    FINAL_POOL_WECOM_DELIVERY_TASK_TYPE,
    RELEASE_CATCHUP_CLOSED_TARGET_TASK_TYPES,
    RELEASE_CATCHUP_CURRENT_TARGET_TASK_TYPES,
    RELEASE_CATCHUP_EXACT_TARGET_TASK_TYPES,
    RELEASE_CATCHUP_PREVIOUS_SESSION_TARGET_TASK_TYPES,
    RELEASE_DATA_ACTIVATION_TASK_TYPE,
    RELEASE_DATA_ACTIVATION_TRIGGER_SOURCE,
    RELEASE_DATA_CATCHUP_DEPENDENCIES,
    RELEASE_DATA_CATCHUP_TASK_TYPES,
    build_release_data_activation_receipt,
    release_catchup_closed_ready_time,
    release_data_activation_run_uid,
    validate_release_data_activation_receipt,
)
from server.common.scheduler_runtime_health import (
    check_linux_standalone_active_release,
    check_qmt_windows_edge_release_receipt,
)
from server.common.scheduler_script_policy import (
    SchedulerScriptPolicyError,
    resolve_scheduler_script,
)
from biz.market_context.external_market import PREMARKET_EXTERNAL_CAPTURE_TIME, PREMARKET_EXTERNAL_TASK_TYPE
from tools.qmt_announcement_task_contract import (
    PREMARKET_ANNOUNCEMENT_DECISION_TIME,
    PREMARKET_ANNOUNCEMENT_SOURCE_TIME,
    PREMARKET_ANNOUNCEMENT_TASK_TYPE,
)
from server.common.scheduler_args import (
    ANALYSIS_DAILY_EVIDENCE_TASK_TYPES,
    ANALYSIS_DAILY_PIPELINE_DECISION_TIME,
    RELEASE_EXPLICIT_TRADE_DATE_TARGET_TASK_TYPES,
    build_scheduler_task_args,
)
from server.common.scheduler_tasks import (
    claim_scheduler_task_run,
    update_scheduler_task,
)
from server.common.scheduler_task_lease import (
    LEASE_SECONDS as TASK_OWNER_LEASE_SECONDS,
    TaskOwnerLease,
    encode as encode_task_owner_lease,
    expired as task_owner_lease_expired,
    read as read_task_owner_lease,
    supports_trigger_source,
)
from server.common.strategy_governance_mode import (
    StrategyGovernanceModeError,
    strategy_governance_database_deferred,
)
from server.common.scheduler_validation import (
    notice_history_repair_progress_receipt,
    retryable_qmt_daily_partial,
    scheduler_output_status,
    validate_scheduler_task_result,
)
from tools.qmt_host_ownership_contract import (
    LINUX_PROVIDER_TASKS_BY_TYPE,
    LINUX_PROVIDER_TASK_TYPES,
    LINUX_QMT_TASKS_BY_TYPE,
    LINUX_QMT_TASK_TYPES,
    QMT_DATADIR_DIRECT_TASK_TYPES,
    UNFROZEN_PROVIDER_SCRIPT_PATHS,
    UNFROZEN_PROVIDER_TASK_TYPES,
    WINDOWS_NON_QMT_EGRESS_TASKS_BY_TYPE,
    WINDOWS_NON_QMT_EGRESS_TASK_TYPES,
    WINDOWS_QMT_EDGE_TASKS_BY_TYPE,
    WINDOWS_QMT_EDGE_TASK_TYPES,
)

logger = logging.getLogger("scheduler_daemon")
if not logger.handlers:
    _handler = logging.StreamHandler(sys.stdout)
    _handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    logger.addHandler(_handler)
    logger.setLevel(logging.INFO)

DEFAULT_TASK_TIMEOUT_MINUTES = int(os.environ.get("SCHEDULER_TASK_TIMEOUT_MINUTES", "180"))
FAST_TASK_TIMEOUT_MINUTES = int(os.environ.get("SCHEDULER_FAST_TASK_TIMEOUT_MINUTES", "20"))
LONG_TASK_TIMEOUT_MINUTES = int(os.environ.get("SCHEDULER_LONG_TASK_TIMEOUT_MINUTES", "360"))
DAILY_STAGE_LEASE_SECONDS = 900
DAILY_STAGE_LEASE_HEARTBEAT_SECONDS = 15
QMT_FULL_HISTORY_TASK_TIMEOUT_MINUTES = 8 * 60
CRON_CATCHUP_WINDOW_SECONDS = int(os.environ.get("SCHEDULER_CRON_CATCHUP_WINDOW_SECONDS", "180"))
CRITICAL_CRON_CATCHUP_WINDOW_SECONDS = int(os.environ.get("SCHEDULER_CRITICAL_CRON_CATCHUP_WINDOW_SECONDS", "10800"))
CRON_RETRY_INTERVAL_MINUTES = max(1, int(os.environ.get("SCHEDULER_CRON_RETRY_INTERVAL_MINUTES", "15")))
RELEASE_CATCHUP_RETRY_INTERVAL_MINUTES = max(
    5,
    int(os.environ.get("SCHEDULER_RELEASE_CATCHUP_RETRY_MINUTES", "15")),
)
RELEASE_CATCHUP_BLOCKED_RETRY_INTERVAL_MINUTES = max(
    RELEASE_CATCHUP_RETRY_INTERVAL_MINUTES,
    int(os.environ.get("SCHEDULER_RELEASE_CATCHUP_BLOCKED_RETRY_MINUTES", "30")),
)
_QMT_MEMBERSHIP_TASK_TYPE = "qmt_membership_snapshot"
_QMT_MEMBERSHIP_PROVIDER = "gj_big_qmt_inner"
QMT_DATADIR_DIRECT_DISPATCH_REASON = "qmt_datadir_direct_only"
# A Windows edge may publish from the local QMT DAT cache while the peer Linux
# activation is missing, mid-restart or momentarily unreadable.  Those importers
# read files on this host and never consume the peer's activation receipt, so a
# peer inconsistency must not stop them.  The QMT edge release grant remains the
# first and unconditional gate; only its downstream peer check is widened here.
QMT_DATADIR_DIRECT_RELEASE_REASONS = frozenset({
    "qmt_release_bootstrap_unavailable",
    "linux_active_lease_unavailable",
    "linux_activation_receipt_not_unique",
    "linux_activation_receipt_mismatch",
})
QMT_RELEASE_ACTIVATION_CHECK_FAILED_PREFIX = "release_activation_check_failed:"
_QMT_EDGE_ACTIVATION_CHECK_FAILED_PREFIX = "qmt_release_activation_check_failed:"
RELEASE_CATCHUP_AUTHORITATIVE_DATE_TASK_TYPES = (
    RELEASE_CATCHUP_CLOSED_TARGET_TASK_TYPES
)
RELEASE_CATCHUP_PREVIOUS_SESSION_TASK_TYPES = (
    RELEASE_CATCHUP_PREVIOUS_SESSION_TARGET_TASK_TYPES
)
# These ingestion jobs stamp a live snapshot and explicitly reject backdating.
# They remain on the Shanghai run date; they are not closed-session outputs.
RELEASE_CATCHUP_RUN_DATE_SNAPSHOT_TASK_TYPES = frozenset(
    {
        "hot_concept",
        "hot_rank_ths",
        "hot_pop_east",
        "qmt_index_current",
    }
)
RELEASE_CATCHUP_CURRENT_SNAPSHOT_READY_TIMES = {
    "hot_concept": datetime_time(17, 10),
    "hot_rank_ths": datetime_time(17, 12),
    "hot_pop_east": datetime_time(17, 14),
    "qmt_index_current": datetime_time(9, 31),
}
RETRYABLE_CRON_STATUSES = frozenset({"failed", "timeout", "stopped"})
RETRYABLE_BLOCKED_ORCHESTRATION_STATUSES = frozenset(
    {"DATA_BLOCKED", "NOT_READY", "TRANSIENT_DATA_BLOCKED"}
)
RESEARCH_POOL_TASK_TYPE = "trading_v3_research_pool"
RESEARCH_POOL_DEPENDENCY_TASK_TYPES = frozenset(
    {
        "qmt_stock_daily_canonical",
        "qmt_membership_snapshot",
        "qmt_announcement_pit",
        "stock_finance",
    }
)
RESEARCH_POOL_TARGET_BOUND_TASK_TYPES = frozenset({RESEARCH_POOL_TASK_TYPE})
DAILY_RESULT_RECOVERY_MAX_AGE_DAYS = max(
    1,
    int(os.environ.get("SCHEDULER_DAILY_RESULT_RECOVERY_MAX_AGE_DAYS", "7")),
)
STALE_RUNNING_GRACE_MINUTES = int(os.environ.get("SCHEDULER_STALE_RUNNING_GRACE_MINUTES", "5"))
HISTORY_RETENTION_DAYS = max(1, int(os.environ.get("SCHEDULER_HISTORY_RETENTION_DAYS", "90")))
HISTORY_CLEANUP_BATCH_SIZE = max(1, int(os.environ.get("SCHEDULER_HISTORY_CLEANUP_BATCH_SIZE", "1000")))
HISTORY_CLEANUP_MAX_BATCHES = max(1, int(os.environ.get("SCHEDULER_HISTORY_CLEANUP_MAX_BATCHES", "4")))
HISTORY_CLEANUP_INTERVAL_SECONDS = max(
    300,
    int(os.environ.get("SCHEDULER_HISTORY_CLEANUP_INTERVAL_SECONDS", "3600")),
)
# Briefings and reviews are user-facing daily deliverables.  Once their cron
# time has passed, keep post-market reports eligible for the rest of that
# calendar day; keep an early briefing eligible only through the morning so a
# scheduler recovery never emits a stale “morning” message at night.
# The date check in ``_critical_cron_catchup_allowed`` prevents cross-day
# replay; failed runs continue to use the normal retry backoff above.
USER_DELIVERY_CRON_CATCHUP_WINDOW_SECONDS = int(
    os.environ.get("SCHEDULER_USER_DELIVERY_CATCHUP_WINDOW_SECONDS", "86400")
)
EARLY_BRIEFING_CRON_CATCHUP_WINDOW_SECONDS = int(
    os.environ.get("SCHEDULER_EARLY_BRIEFING_CATCHUP_WINDOW_SECONDS", "12600")
)
# A daily recommendation is a user-facing deliverable.  It must not be lost
# merely because a long post-market sync occupies the scheduler at its exact
# cron minute; allow it to be claimed later on the same day.
CRITICAL_CRON_CATCHUP_TASK_TYPES = {"analysis_fast", "qmt_local_history_2024"}
CRITICAL_CRON_CATCHUP_TASK_TYPES.add("trading_v3_research_pool")
CRITICAL_CRON_CATCHUP_TASK_TYPES.add("strategy_external_overlay")
CRITICAL_CRON_CATCHUP_TASK_TYPES.add("strategy_external_market_evening")
_FROZEN_SOURCE_STAGE_TYPES = frozenset({PREMARKET_ANNOUNCEMENT_TASK_TYPE, PREMARKET_EXTERNAL_TASK_TYPE})
_FROZEN_SCHEDULED_TASK_TYPES = _FROZEN_SOURCE_STAGE_TYPES | {PREMARKET_POOL_TASK}
CRITICAL_CRON_CATCHUP_TASK_TYPES.update(_FROZEN_SOURCE_STAGE_TYPES)
_DAILY_CONTROL_STAGE_TYPES = DAILY_RESULT_RECOVERY_TASK_TYPES | _FROZEN_SCHEDULED_TASK_TYPES
_DAILY_CONTROL_NONTERMINAL_TYPES = DAILY_RESULT_NONTERMINAL_TASK_TYPES | _FROZEN_SCHEDULED_TASK_TYPES

CRITICAL_CRON_CATCHUP_TASK_TYPES.add("sim_trade_signal_prepare")
CRITICAL_CRON_CATCHUP_TASK_TYPES.add(FINAL_POOL_WECOM_DELIVERY_TASK_TYPE)
CRITICAL_CRON_CATCHUP_TASK_TYPES.update(
    {
        "free_stock_daily_canonical",
        "free_index_daily_canonical",
        "stock_minute",
        "stock_minute_flow",
        "target_turnover_snapshot",
        "analysis_upper_evidence_prepare",
        "alist_daily",
        "alist_info",
        "north_flow_daily",
        "concept_flow",
        "eastmoney_concept_flow_snapshot",
        "eastmoney_concept_current",
        "eastmoney_concept_kline",
        "eastmoney_concept_minute",
        "etf_forward_daily",
        "hot_concept",
        "hot_rank_ths",
        "hot_pop_east",
        "hot_fused",
        "hot_fused_3",
        "hot_fused_5",
        "notice_eastmoney",
        "quality_check_post",
        "quality_check_pre",
        "sector_heat_east",
        "stock_snapshot_daily",
        "stock_finance",
        "stock_dividend_eastmoney",
        "sync_concept_ths",
        "news_daily",
        "recommend_premarket_refresh",
        "battle_chain_auction",
        "battle_chain_review",
        "battle_chain_weekly",
        "zhukuang_funnel_daily",
        "daily_review",
        "daily_pool",
        "evening_review",
        "trading_v2_premarket_decision",
        "trading_v2_close_decision",
        "trading_v2_reconciliation",
        "trading_v2_level1_validation",
        "trading_v2_strategy_health",
        "strategy_governance_daily",
        "stock_kline",
        "trading_v3_close_decision",
        "trading_v3_premarket_review",
        "trading_v3_counterfactual_audit",
        "trading_v3_continuous_calibration",
        "qmt_membership_snapshot",
        "qmt_announcement_pit",
        "qmt_index_kline",
        "qmt_index_minute",
        "qmt_stock_daily_canonical",
        "qmt_stock_minute_canonical",
        "qmt_stock_minute_flow_canonical",
        "qmt_canonical_history_gap_repair",
        "linux_recent_data_gap_repair",
        "concept_constituent_east",
        "capital_flow",
        "capital_flow_batch_fast",
        "market_overview_daily",
        "news_sync",
        "screener_premarket_delivery",
        "screener_intraday_delivery",
        "analysis_premarket_external",
        "premarket_theme_auction_confirmation",
        "daily_data_closeout_repair",
        "daily_data_closeout_verify",
        "all_code",
        "index_constituent",
        "hot_rank_sina",
    }
)
CRITICAL_CRON_CATCHUP_WINDOWS_SECONDS = {
    "qmt_local_history_2024": 24 * 60 * 60,
    "free_stock_daily_canonical": 8 * 60 * 60,
    "free_index_daily_canonical": 8 * 60 * 60,
    "stock_minute": 8 * 60 * 60,
    "stock_minute_flow": 8 * 60 * 60,
    "target_turnover_snapshot": 8 * 60 * 60,
    "analysis_upper_evidence_prepare": 8 * 60 * 60,
    # These source snapshots and quality gates must not disappear merely
    # because the single general worker was occupied during their exact cron
    # minute.  They remain bounded to the same trading day and `_cron_due`
    # still prevents a second successful run.
    "alist_daily": 8 * 60 * 60,
    "alist_info": 8 * 60 * 60,
    "north_flow_daily": 8 * 60 * 60,
    "concept_flow": 8 * 60 * 60,
    "eastmoney_concept_flow_snapshot": 8 * 60 * 60,
    "eastmoney_concept_current": 8 * 60 * 60,
    "eastmoney_concept_kline": 8 * 60 * 60,
    "eastmoney_concept_minute": 8 * 60 * 60,
    "etf_forward_daily": 8 * 60 * 60,
    "hot_concept": 8 * 60 * 60,
    "hot_rank_ths": 8 * 60 * 60,
    "hot_pop_east": 8 * 60 * 60,
    "hot_fused": 8 * 60 * 60,
    "hot_fused_3": 8 * 60 * 60,
    "hot_fused_5": 8 * 60 * 60,
    "notice_eastmoney": 3 * 60 * 60,
    "quality_check_post": 4 * 60 * 60,
    "quality_check_pre": 3 * 60 * 60,
    "sector_heat_east": 8 * 60 * 60,
    "stock_snapshot_daily": 4 * 60 * 60,
    "stock_finance": 8 * 60 * 60,
    "stock_dividend_eastmoney": 6 * 60 * 60,
    "sync_concept_ths": 18 * 60 * 60,
    "news_daily": EARLY_BRIEFING_CRON_CATCHUP_WINDOW_SECONDS,
    "recommend_premarket_refresh": 55 * 60,
    "battle_chain_auction": 15 * 60,
    "battle_chain_review": USER_DELIVERY_CRON_CATCHUP_WINDOW_SECONDS,
    "battle_chain_weekly": USER_DELIVERY_CRON_CATCHUP_WINDOW_SECONDS,
    "zhukuang_funnel_daily": USER_DELIVERY_CRON_CATCHUP_WINDOW_SECONDS,
    "daily_review": USER_DELIVERY_CRON_CATCHUP_WINDOW_SECONDS,
    "daily_pool": USER_DELIVERY_CRON_CATCHUP_WINDOW_SECONDS,
    "evening_review": USER_DELIVERY_CRON_CATCHUP_WINDOW_SECONDS,
    "trading_v2_premarket_decision": 6 * 60 * 60,
    "trading_v2_close_decision": 4 * 60 * 60,
    "trading_v2_reconciliation": 4 * 60 * 60,
    "trading_v2_level1_validation": 4 * 60 * 60,
    "trading_v2_strategy_health": 4 * 60 * 60,
    "strategy_governance_daily": 6 * 60 * 60,
    "strategy_external_overlay": 2 * 60 * 60,
    "stock_kline": 8 * 60 * 60,
    "trading_v3_close_decision": 8 * 60 * 60,
    "trading_v3_research_pool": 8 * 60 * 60,
    "trading_v3_premarket_review": 3 * 60 * 60,
    "trading_v3_counterfactual_audit": 8 * 60 * 60,
    "trading_v3_continuous_calibration": 8 * 60 * 60,
    "qmt_membership_snapshot": 8 * 60 * 60,
    "qmt_announcement_pit": 8 * 60 * 60,
    "qmt_index_kline": 8 * 60 * 60,
    "qmt_index_minute": 8 * 60 * 60,
    "qmt_stock_daily_canonical": 8 * 60 * 60,
    "qmt_stock_minute_canonical": 8 * 60 * 60,
    "qmt_stock_minute_flow_canonical": 8 * 60 * 60,
    "qmt_canonical_history_gap_repair": 24 * 60 * 60,
    "linux_recent_data_gap_repair": 24 * 60 * 60,
    "concept_constituent_east": 8 * 60 * 60,
    # These tables feed the watchlist's current-session market and funds
    # labels.  Missing their exact cron minute must not leave the UI pinned to
    # a prior trading day for the rest of the session.
    "capital_flow": 8 * 60 * 60,
    "capital_flow_batch_fast": 8 * 60 * 60,
    "market_overview_daily": 8 * 60 * 60,
    "news_sync": 8 * 60 * 60,
}
# Closed-session products may finish after midnight. Morning briefings keep
# their same-day window: yesterday's briefing must never be sent as today's.
CROSS_MIDNIGHT_CRITICAL_CRON_TASK_TYPES = frozenset(
    {"trading_v3_close_decision", "daily_review", "daily_pool", "evening_review"}
)
DAILY_RESULT_PIPELINE_TASK_TYPE = "strategy_governance_daily"


def _daily_result_core_task_types() -> frozenset[str]:
    """Select only the dependencies that can deliver the canonical result."""
    core: set[str] = set()
    pending = [DAILY_RESULT_PIPELINE_TASK_TYPE]
    while pending:
        task_type = pending.pop()
        if task_type not in core:
            core.add(task_type)
            pending.extend(DAILY_RESULT_RECOVERY_DEPENDENCIES.get(task_type, ()))
    return frozenset(core)


DAILY_RESULT_CORE_TASK_TYPES = _daily_result_core_task_types()
DAILY_RESULT_PIPELINE_RESERVATION_TIME = datetime_time(15, 30)
# One common close boundary owns the recovery target for every stage.  It is
# deliberately no later than the first daily-result publisher (the 15:12 QMT
# membership snapshot), so ordinary current-session work is not delayed while
# still preventing a pre-close wall-clock date from entering the DAG.
DAILY_RESULT_RECOVERY_TARGET_READY_TIME = datetime_time(15, 10)
PREMARKET_RECOMMENDATION_CATCHUP_WINDOW_SECONDS = int(
    os.environ.get("SCHEDULER_PREMARKET_RECOMMENDATION_CATCHUP_WINDOW_SECONDS", "7200")
)
RECOMMENDATION_CRON_CATCHUP_WINDOW_SECONDS = int(
    os.environ.get("SCHEDULER_RECOMMENDATION_CATCHUP_WINDOW_SECONDS", "21600")
)
NON_TRADING_DAY_SKIP_TYPES = {
    "trading_v3_research_pool",
    "target_turnover_snapshot",
    "analysis_upper_evidence_prepare",
    "analysis_fast",
    "analysis_morning_strict",
    "analysis_premarket_external",
    "alist_daily",
    "alist_info",
    "capital_flow",
    "concept_east_current",
    "concept_east_kline",
    "concept_east_minute",
    "concept_flow",
    "eastmoney_concept_flow_snapshot",
    "eastmoney_concept_current",
    "eastmoney_concept_kline",
    "eastmoney_concept_minute",
    "concept_ths_current",
    "concept_ths_kline",
    "concept_ths_minute",
    "daily_data_closeout_repair",
    "daily_data_closeout_verify",
    "daily_review",
    "daily_pool",
    "evening_review",
    "recommend_premarket_refresh",
    "hot_concept",
    "hot_rank_ths",
    "hot_pop_east",
    "hot_fused",
    "hot_fused_3",
    "hot_fused_5",
    "etf_forward_daily",
    "index_current",
    "index_kline",
    "index_minute",
    "notice_eastmoney",
    "intraday_quality_check",
    "intraday_realtime",
    "intraday_market_alert",
    "intraday_minute_flow",
    "intraday_capital_flow_fast",
    "intraday_minute_kline",
    "capital_flow_batch_fast",
    "market_overview_daily",
    "news_daily",
    "qmt_intraday_realtime",
    "qmt_index_current",
    "qmt_index_kline",
    "qmt_index_minute",
    "qmt_stock_daily_canonical",
    "free_stock_daily_canonical",
    "free_index_daily_canonical",
    "qmt_stock_minute_canonical",
    "qmt_stock_minute_flow_canonical",
    "quality_check_post",
    "quality_check_pre",
    "sector_heat_east",
    "qmt_membership_snapshot",
    "qmt_announcement_pit",
    PREMARKET_ANNOUNCEMENT_TASK_TYPE,
    PREMARKET_EXTERNAL_TASK_TYPE,
    "qmt_local_gap_repair_execute",
    "qmt_local_history_2024",
    "qmt_reference_incremental",
    "portfolio_quote_refresh",
    "public_quote_failover",
    "sim_trade",
    "sim_trade_signal_prepare",
    "stock_bar",
    "stock_current",
    "stock_five",
    "stock_kline",
    "stock_minute",
    "stock_minute_flow",
    "stock_snapshot_daily",
    "strategy_governance_daily",
    "strategy_external_overlay",
    "trading_v2_intraday_activation",
    "trading_v2_level1_validation",
    "trading_v2_paper_tick",
    "trading_v3_close_decision",
    "trading_v3_premarket_review",
    "screener_premarket_delivery",
    "screener_intraday_delivery",
}
NON_TRADING_DAY_SKIP_PATHS = {
    "biz/analysis/sync_analysis_fast.py",
    "tools/crawl_minute_kline.py",
    "tools/crawl_realtime_batch.py",
    "tools/data_quality_check.py",
    "tools/run_single_table.py",
}
# Exact QMT host identity is task-type based.  Script-path matching used to
# claim unrelated Eastmoney jobs on Windows and allowed provider-generic rows
# to inherit whichever host happened to see them first.
WINDOWS_QMT_BRIDGE_TASK_TYPES = WINDOWS_QMT_EDGE_TASK_TYPES
WINDOWS_QMT_BRIDGE_SCRIPT_PATHS = frozenset(
    str(task["script_path"]) for task in WINDOWS_QMT_EDGE_TASKS_BY_TYPE.values()
)
SCHEDULER_OWNER_LINUX = "linux_standalone"
SCHEDULER_OWNER_WINDOWS_QMT = "qmt_windows_edge"
SCHEDULER_OWNER_WINDOWS_EGRESS = "windows_non_qmt_egress"
SCHEDULER_OWNER_UNAVAILABLE = "unavailable"
PRIOR_SESSION_PUBLIC_MINUTE_TASK_TYPES = frozenset(
    {"stock_minute", "stock_minute_flow"}
)
# These public-source publishers run after the final close.  They are not
# strategy-delivery dependencies, but they must be allowed to consume the
# worker reserved for critical close data instead of waiting behind a
# multi-hour auxiliary collector on a two-worker scheduler.
POST_CLOSE_PUBLIC_MINUTE_TASK_TYPES = PRIOR_SESSION_PUBLIC_MINUTE_TASK_TYPES
_running_procs: dict[int, subprocess.Popen] = {}
_running_timeout_minutes: dict[int, int | None] = {}
_running_task_ids: set[int] = set()
_core_running_task_ids: set[int] = set()
_running_history_uids: dict[int, str] = {}
_task_owner_leases: dict[str, TaskOwnerLease] = {}
# ``*_pending`` means termination is being attempted; workers only treat the
# corresponding ``*_requested`` set as authoritative after exit confirmation.
_stop_pending_task_ids: set[int] = set()
_stop_requested_task_ids: set[int] = set()
_service_stop_requested_task_ids: set[int] = set()
_shutdown_owned_runs: dict[int, str] | None = None
_timeout_pending_task_ids: set[int] = set()
_timeout_requested_task_ids: set[int] = set()
_fast_lane_running_task_ids: set[int] = set()
_bulk_history_running_task_ids: set[int] = set()
_provider_maintenance_running_task_ids: set[int] = set()
_quote_lane_running_task_ids: set[int] = set()
_alert_lane_running_task_ids: set[int] = set()
_delivery_lane_running_task_ids: set[int] = set()
_exclusive_running_task_ids: set[int] = set()
_running_lock = threading.Lock()
_pending_terminal_writes: dict[str, dict] = {}
_terminal_run_identities: dict[str, dict] = {}
_terminal_stage_identities: dict[str, dict | None] = {}
_terminal_session_identities: dict[str, dict | None] = {}
_terminal_session_expectations: dict[str, dict] = {}
_terminal_worker_exited: set[str] = set()
_last_terminal_retry = 0.0
_running_skip_logged_at: dict[int, datetime] = {}
_intraday_skip_logged_for: dict[int, str] = {}
_overdue_skip_logged_for: dict[int, str] = {}
_delegated_skip_logged_for: dict[int, str] = {}
_task_semaphore: threading.Semaphore | None = None
_fast_lane_semaphore: threading.Semaphore | None = None
_bulk_history_semaphore: threading.Semaphore | None = None
_provider_maintenance_semaphore: threading.Semaphore | None = None
_quote_lane_semaphore: threading.Semaphore | None = None
_alert_lane_semaphore: threading.Semaphore | None = None
_delivery_lane_semaphore: threading.Semaphore | None = None
_scheduler_thread: threading.Thread | None = None
_scheduler_stop_event: threading.Event | None = None
_scheduler_wake_event = threading.Event()
_scheduler_stopping = False
_windows_scheduler_lease = None
_windows_scheduler_lease_lock = threading.Lock()
def _now_shanghai_naive() -> datetime:
    """Return the sole scheduler/DB wall clock (Asia/Shanghai, naive)."""

    return datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)


def _wait_for_scheduler_poll(
    stop_event: threading.Event | None,
    poll_seconds: int,
) -> bool:
    """Wait for the timer, shutdown, or a completed dependency stage."""

    deadline = time.monotonic() + max(0, int(poll_seconds))
    while True:
        if _scheduler_wake_event.is_set():
            _scheduler_wake_event.clear()
            return bool(stop_event and stop_event.is_set())
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        interval = min(1.0, remaining)
        if stop_event is not None:
            if stop_event.wait(interval):
                return True
        elif _scheduler_wake_event.wait(interval):
            _scheduler_wake_event.clear()
            return False


_scheduler_started_at = _now_shanghai_naive().replace(microsecond=0)
_scheduler_instance_id = f"{gethostname()}-{os.getpid()}"
_task_history_schema_lock = threading.Lock()
_task_history_ready_engines: set[int] = set()
_history_cleanup_lock = threading.Lock()
_history_cleanup_next_at = 0.0
# ``output`` is a MySQL TEXT column (65,535 bytes).  Keep a deliberately
# bounded replay envelope plus a small operator-facing tail below that hard
# limit; never depend on an unbounded child-process log being durable.
_HISTORY_OUTPUT_LIMIT = 60000
_HISTORY_REPLAY_OUTPUT_LIMIT = 24000
_HISTORY_EVIDENCE_LIMIT = 50000
_HISTORY_EVIDENCE_SCHEMA = "probiga.scheduler-validation-evidence.v1"
_HISTORY_SECRET_PATTERNS = (
    (re.compile(r"(?i)(\bBearer\s+)([A-Za-z0-9._~+\-/=]+)"), r"\1[REDACTED]"),
    (re.compile(r"(?i)([\"']?\b(?:authorization|password|passwd|pwd|token|api[_-]?key|api[_-]?secret|access[_-]?token|secret)\b[\"']?\s*[:=]\s*[\"']?)([^\"'\s,;&}]+)"), r"\1[REDACTED]"),
    (re.compile(r"(?i)([?&](?:key|token|access_token|api_key|secret|password)=)([^&#\s]+)"), r"\1[REDACTED]"),
    (re.compile(r"(?i)(\b[a-z][a-z0-9+.-]*://[^\s:/@]+:)([^\s/@]+)(@)"), r"\1[REDACTED]\3"),
    (re.compile(r"(?i)(\b(?:sk-|ghp_|github_pat_|xox[baprs]-))([A-Za-z0-9_-]{12,})"), r"\1[REDACTED]"),
)


LONG_RUNNING_TASK_TYPES = {
    "target_turnover_snapshot",
    "analysis_upper_evidence_prepare",
    "analysis_fast",
    "analysis_premarket_external",
    "strategy_external_overlay",
    "capital_flow",
    "capital_flow_batch_fast",
    "concept_east_kline",
    "concept_east_minute",
    "concept_flow",
    "eastmoney_concept_flow_snapshot",
    "etf_forward_daily",
    "free_stock_daily_canonical",
    "free_index_daily_canonical",
    "concept_ths_kline",
    "concept_ths_minute",
    "index_kline",
    "index_minute",
    "qmt_local_gap_repair_execute",
    "qmt_local_history_2024",
    "qmt_nightly_reconciliation",
    "qmt_announcement_pit",
    "qmt_index_kline",
    "qmt_index_minute",
    "qmt_stock_daily_canonical",
    "qmt_stock_minute_canonical",
    "qmt_stock_minute_flow_canonical",
    "qmt_canonical_history_gap_repair",
    "linux_recent_data_gap_repair",
    "notice_eastmoney",
    "stock_kline",
    "stock_minute",
    "stock_minute_flow",
    "stock_finance",
    "stock_finance_historical_repair",
    "stock_dividend_eastmoney",
    "trading_v3_continuous_calibration",
}
LONG_RUNNING_PATH_PARTS = {
    "biz/analysis/sync_analysis_fast.py",
    "biz/stock_market/sync_stock_market.py",
    "tools/run_single_table.py",
}
FAST_RUNNING_TASK_TYPES = {
    "screener_premarket_delivery",
    "screener_intraday_delivery",
    "hot_rank_ths",
    "hot_pop_east",
    "intraday_minute_flow",
    "intraday_capital_flow_fast",
    "intraday_minute_kline",
    "intraday_quality_check",
    "intraday_realtime",
    "quality_check_post",
    "quality_check_pre",
    "qmt_intraday_realtime",
    "qmt_index_current",
    "portfolio_quote_refresh",
    "public_quote_failover",
    "sim_trade",
    "trading_v2_intraday_activation",
    "trading_v2_paper_tick",
}
UNLIMITED_SELECTION_TASK_TYPES = frozenset({
    # Finance remains a selection dependency, but its collector receives a
    # bounded execution budget before this group in _task_timeout_minutes.
    "stock_finance",
    "analysis_fast",
    "strategy_governance_daily",
    "trading_v3_close_decision",
    "trading_v3_premarket_review",
    "trading_v3_research_pool",
})
# The simulated-trading tick is lightweight but latency-sensitive.  A
# dedicated one-worker lane keeps long data syncs from blocking market checks.
FAST_LANE_TASK_TYPES = {
    "intraday_capital_flow_fast",
    "sim_trade",
    "trading_v2_intraday_activation",
    "trading_v2_paper_tick",
}
# The full-market current quote snapshot is the source of truth for the
# watchlist's price, daily change and P&L. Keep it on an independent
# single-worker lane: minute K-line/flow providers can block for many minutes,
# and neither the general lane nor the trading-tick lane may be allowed to pin
# the user-facing watchlist to the previous close.
QUOTE_LANE_TASK_TYPES = {
    "intraday_realtime",
    "portfolio_quote_refresh",
    "public_quote_failover",
}
# Event-driven intraday alerts get their own single-worker lane so a bulk sync
# or trading tick cannot delay a user-visible notification.  Single-flight
# execution also prevents two observations from sending duplicate alerts.
ALERT_LANE_TASK_TYPES = {
    "intraday_market_alert",
    "exposure_event_risk_watch",
    # ~15s every 5 minutes. Production 2026-11-29: the general lane was held by
    # long analysis jobs and the exclusive analysis_fast lane for 3+ hours.
    "news_sync",
}
# User-visible briefings and reviews get one independent worker slot.  This is
# deliberately separate from both the general sync pool and the latency lane:
# a long market-data job must not consume the only opportunity to deliver a
# report, while report generation must not delay intraday safety checks.
USER_DELIVERY_LANE_TASK_TYPES = {
    FINAL_POOL_WECOM_DELIVERY_TASK_TYPE,
    "strategy_external_market_snapshot",
    "strategy_external_market_evening",
    "daily_data_closeout_repair",
    "daily_data_closeout_verify",
    "news_daily",
    "recommend_premarket_refresh",
    "battle_chain_auction",
    "battle_chain_review",
    "battle_chain_weekly",
    "zhukuang_funnel_daily",
    "daily_review",
    "daily_pool",
    "evening_review",
}
PROVIDER_MAINTENANCE_LANE_TASK_TYPES = {
    "notice_eastmoney",
    "notice_eastmoney_historical_repair",
    "stock_finance",
    "stock_finance_historical_repair",
    "stock_dividend_eastmoney",
}
PACKAGED_RESEARCH_POOL_SEED_SCRIPT = (
    "tools/run_trading_v3_research_pool.py"
)
PACKAGED_RESEARCH_POOL_SEED_ARGS = (
    "--from-packaged-seed 2026-09-04"
)
INTRADAY_WINDOW_TASK_TYPES = {
    "intraday_capital_flow_fast",
    "intraday_minute_flow",
    "intraday_minute_kline",
    "intraday_quality_check",
    "intraday_realtime",
    "intraday_market_alert",
    "qmt_intraday_realtime",
    "qmt_index_current",
    "portfolio_quote_refresh",
    "public_quote_failover",
    "sim_trade",
    "stock_current",
    "trading_v2_intraday_activation",
    "trading_v2_paper_tick",
}
INTRADAY_WINDOW_PATH_PARTS = {
    "tools/crawl_minute_kline.py",
    "tools/crawl_realtime_batch.py",
    "tools/sync_market_realtime.py",
    "tools/sync_qmt_realtime.py",
    "tools/run_intraday_market_alert.py",
}


def _is_trade_day(engine, day: date | None = None) -> bool | None:
    """Return the explicit calendar state, or ``None`` when it is unknown.

    Missing calendar rows are not equivalent to an exchange holiday: the
    calendar sync may be incomplete or between truncate and refill.  Callers
    must only skip work for an explicit ``trade_status = 0`` row.
    """
    day = day or _now_shanghai_naive().date()
    try:
        with engine.connect() as conn:
            trade_status = conn.execute(
                text(
                    "SELECT trade_status FROM si_trade_calendar "
                    "WHERE trade_date = :trade_date LIMIT 1"
                ),
                {"trade_date": day.isoformat()},
            ).scalar()
        if trade_status is None:
            logger.warning("trade calendar has no row for %s; keep scheduled tasks due", day)
            return None
        status_value = int(trade_status)
        if status_value == 1:
            return True
        if status_value == 0:
            return False
        logger.warning(
            "trade calendar has unexpected status %r for %s; keep scheduled tasks due",
            trade_status,
            day,
        )
        return None
    except Exception as exc:
        logger.warning("trade calendar lookup failed; keep scheduled tasks due: %s", exc)
        return None


def _coerce_datetime(value) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.strptime(str(value)[:19], "%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def _iter_scheduler_output_payloads(value: object):
    """Yield bounded JSON receipts, including scheduler evidence envelopes."""

    pending = [str(value or "")]
    seen: set[str] = set()
    while pending and len(seen) < 32:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        for raw_line in source.splitlines():
            candidate = raw_line.strip()
            if not candidate.startswith("{"):
                continue
            try:
                payload = json.loads(candidate)
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            yield payload
            replay_output = payload.get("replay_output")
            if isinstance(replay_output, str) and replay_output not in seen:
                pending.append(replay_output)


def _scheduler_output_target_dates(value: object) -> frozenset[str]:
    """Extract only explicit, canonical session identities from receipts."""

    dates: set[str] = set()
    fields = (
        "target_trade_date",
        "trade_date",
        "data_trade_date",
        "release_target_date",
        "snapshot_date",
        "pick_date",
        "target_date",
        "as_of",
        "as_of_date",
        "expected_trade_date",
        "session_date",
        "decision_session_date",
    )
    for payload in _iter_scheduler_output_payloads(value):
        for field in fields:
            raw = str(payload.get(field) or "")[:10]
            try:
                parsed = date.fromisoformat(raw)
            except ValueError:
                continue
            if parsed.isoformat() == raw:
                dates.add(raw)
        if payload.get("schema") not in {
            "probiga.qmt-stock-edge-result.v1",
            "probiga.qmt-datadir-import-result.v1",
        }:
            continue
        sessions = payload.get("sessions")
        if isinstance(sessions, list):
            for session in sessions:
                raw = str(session or "")[:10]
                try:
                    parsed = date.fromisoformat(raw)
                except ValueError:
                    continue
                if parsed.isoformat() == raw:
                    dates.add(raw)
        partitions = payload.get("partitions")
        if isinstance(partitions, list):
            for partition in partitions:
                if not isinstance(partition, dict):
                    continue
                raw = str(partition.get("trade_date") or "")[:10]
                try:
                    parsed = date.fromisoformat(raw)
                except ValueError:
                    continue
                if parsed.isoformat() == raw:
                    dates.add(raw)
    return frozenset(dates)


def _retryable_blocked_output(value: object) -> bool:
    """Recognize only an explicit transient blocked receipt.

    Legal no-data and policy BLOCK results remain terminal.  A free-form log
    containing the word ``retryable`` cannot turn itself into scheduler work.
    """

    for payload in _iter_scheduler_output_payloads(value):
        if payload.get("retryable") is not True:
            continue
        orchestration_status = str(
            payload.get("orchestration_status")
            or payload.get("status")
            or payload.get("error_class")
            or ""
        ).strip().upper()
        if orchestration_status in RETRYABLE_BLOCKED_ORCHESTRATION_STATUSES:
            return True
    return False


def _retryable_blocked_marker(value: object) -> str:
    """Return a small durable retry marker copied from a valid receipt."""

    for payload in _iter_scheduler_output_payloads(value):
        if payload.get("retryable") is not True:
            continue
        status = str(
            payload.get("orchestration_status")
            or payload.get("status")
            or payload.get("error_class")
            or ""
        ).strip().upper()
        if status not in RETRYABLE_BLOCKED_ORCHESTRATION_STATUSES:
            continue
        marker = {
            "schema": "probiga.scheduler-transient-block.v1",
            "orchestration_status": status,
            "retryable": True,
        }
        for field in ("reason_code", "target_trade_date", "trade_date"):
            if payload.get(field) not in (None, ""):
                marker[field] = payload[field]
        return json.dumps(
            marker,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
    return ""


def _task_status_is_retryable(row: dict) -> bool:
    status = str(row.get("last_run_status") or "").strip().lower()
    task_type = str(row.get("task_type") or "").strip()
    if status == "blocked" and task_type == "qmt_stock_daily_canonical" and row.get("_qmt_daily_partial_retryable") is True:
        return True
    if status == "degraded" and task_type in PRIOR_SESSION_PUBLIC_MINUTE_TASK_TYPES:
        # Partial public minute data remains useful, but its missing securities
        # still need the existing checkpointed collector and retry backoff.
        return True
    if status == "pending":
        # Dispatch may fail after updating the compact cursor but before the
        # immutable execution row exists. Retry that orphan after the normal
        # backoff instead of leaving the task pending for the rest of the day.
        return (
            _coerce_datetime(row.get("last_triggered_at")) is not None
            and _coerce_datetime(row.get("last_run_at")) is None
        )
    if status == "blocked" and task_type in FINALIZED_MINUTE_TASK_TYPES:
        output = str(row.get("last_run_output") or "")
        if any(payload.get("retryable") is False for payload in _iter_scheduler_output_payloads(output)):
            return False
        # A dated native minute partition stays due until its independently
        # verified receipt is complete. Reuse its existing machine validator;
        # arbitrary text or another product's policy BLOCK cannot reopen it.
        return scheduler_output_status(
            row, output, return_code=2 if task_type == "qmt_stock_minute_canonical" else 3,
        ) == "blocked"
    return status in RETRYABLE_CRON_STATUSES or (
        status == "blocked"
        and _retryable_blocked_output(row.get("last_run_output"))
    )


def _row_matches_target_trade_date(row: dict, target_trade_date: str) -> bool:
    """Bind a persisted terminal row to one target without calendar guessing."""

    try:
        parsed_target = date.fromisoformat(str(target_trade_date or ""))
    except ValueError:
        return False
    target = parsed_target.isoformat()
    output_dates = _scheduler_output_target_dates(row.get("last_run_output"))
    if output_dates:
        return output_dates == frozenset({target})
    triggered = _coerce_datetime(row.get("last_triggered_at"))
    # Legacy producers without a machine date are accepted only when their
    # durable dispatch day is the target itself.  Cross-midnight recovery must
    # emit an explicit target before it can satisfy a downstream dependency.
    return triggered is not None and triggered.date() == parsed_target


def _row_recovery_target(row: dict, *, now: datetime) -> date:
    raw = str(row.get("_scheduler_target_trade_date") or "").strip()
    try:
        parsed = date.fromisoformat(raw)
    except ValueError:
        return now.date()
    return parsed


def _prior_target_recovery_allowed(row: dict, *, now: datetime) -> bool:
    target = _row_recovery_target(row, now=now)
    age_days = (now.date() - target).days
    return 1 <= age_days <= DAILY_RESULT_RECOVERY_MAX_AGE_DAYS


def _bound_daily_target_has_changed(row: dict) -> bool:
    """Only a proven older session may bypass same-day terminal suppression."""
    if (
        str(row.get("task_type") or "").strip()
        not in (
            DAILY_RESULT_TARGET_BOUND_TASK_TYPES
            | RESEARCH_POOL_TARGET_BOUND_TASK_TYPES
            | FINALIZED_MINUTE_TASK_TYPES
        )
        or row.get("_scheduler_target_available") is not True
    ):
        return False
    target = str(row.get("_scheduler_target_trade_date") or "").strip()
    try:
        if date.fromisoformat(target).isoformat() != target:
            return False
    except ValueError:
        return False
    prior_targets = _scheduler_output_target_dates(row.get("last_run_output"))
    # No dispatch-day fallback: a failed recovery of yesterday can be logged
    # today without a receipt. Unknown/conflicting identities are not proof of
    # a new target and must retain normal retry/terminal suppression.
    return len(prior_targets) == 1 and next(iter(prior_targets)) < target


_DAILY_DELIVERY_RECEIPT_SCHEMA = "probiga.daily-result-delivery-receipt.v1"
_DAILY_DELIVERY_TERMINAL_STATUSES = frozenset({
    "VERIFIED_DELIVERED",
    "VERIFIED_EMPTY",
})


def _daily_delivery_requires_production_runtime() -> bool:
    """Return the trusted local requirement for production delivery proofs."""

    return (
        str(os.environ.get("PROBIGA_DEPLOYMENT_MODE") or "").strip().lower()
        == "production"
    )


def _daily_delivery_receipts(output: object) -> list[dict[str, object]]:
    """Extract exact delivery receipts, including a validation replay wrapper."""

    pending_outputs = [str(output or "")]
    seen_outputs: set[str] = set()
    receipts: list[dict[str, object]] = []
    while pending_outputs:
        source = pending_outputs.pop()
        if source in seen_outputs:
            continue
        seen_outputs.add(source)
        for raw_line in source.splitlines():
            candidate = raw_line.strip()
            if not candidate.startswith("{"):
                continue
            try:
                payload = json.loads(candidate)
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            if payload.get("schema") == _DAILY_DELIVERY_RECEIPT_SCHEMA:
                receipts.append(payload)
            replay_output = payload.get("replay_output")
            if isinstance(replay_output, str):
                pending_outputs.append(replay_output)
    return receipts


def _validated_daily_delivery_receipt(
    output: object,
    *,
    expected_trade_date: str,
    expected_build_sha: str,
    expected_scheduler_run_uid: str = "",
    require_production_runtime: bool = False,
) -> dict[str, object] | None:
    """Return one hash-valid delivered/empty receipt bound to its audit row."""

    receipts = _daily_delivery_receipts(output)
    if len(receipts) != 1:
        return None
    receipt = receipts[0]
    supplied_hash = str(receipt.get("delivery_receipt_sha256") or "").lower()
    core = dict(receipt)
    core.pop("delivery_receipt_sha256", None)
    try:
        analysis_count = int(receipt.get("analysis_count"))
        recommendation_count = int(receipt.get("recommendation_count"))
        executable_count = int(receipt.get("executable_count"))
        governance_counts = {
            field: int(receipt.get(field))
            for field in (
                "governance_observation_count",
                "governance_confirmation_count",
                "governance_tradable_count",
                "governance_allocation_count",
            )
        }
    except (TypeError, ValueError):
        return None
    status = str(receipt.get("status") or "")
    strategy_pool_empty = not any(
        governance_counts[field]
        for field in (
            "governance_observation_count",
            "governance_confirmation_count",
            "governance_tradable_count",
        )
    )
    ticket_pool_empty = recommendation_count == 0
    delivery_empty = strategy_pool_empty and ticket_pool_empty
    if (
        strategy_pool_empty
        and governance_counts["governance_allocation_count"] != 0
    ):
        return None
    expected_strategy_pool_status = (
        "EMPTY" if strategy_pool_empty else "ACTIVE"
    )
    expected_ticket_pool_status = "EMPTY" if ticket_pool_empty else "ACTIVE"
    build_sha = str(receipt.get("build_sha") or "").strip().lower()
    scheduler_run_uid = str(
        receipt.get("scheduler_run_uid") or ""
    ).strip().lower()
    expected_receipt_keys = {
        "schema", "run_id", "session_uid", "trade_date", "release_id",
        "strategy_release_id", "status", "delivery_mode",
        "scheduler_run_uid", "terminal_stage", "core_inputs",
        "feature_snapshot_id", "score_snapshot_id", "strategy_pool",
        "formal_pool", "analysis_run_uid", "governance_run_uid",
        "canonical_batch_status", "api_checks", "retryable",
        "blocking_stage", "error_code", "error_detail", "degradations",
        "legacy_delivery_receipt_sha256",
        "automatic_real_order_submission", "real_order_authority",
        "generation", "receipt_uid",
    }
    audit_build_sha = str(expected_build_sha or "").strip().lower()
    audit_run_uid = str(
        expected_scheduler_run_uid or ""
    ).strip().lower()
    production_runtime_required = receipt.get(
        "production_runtime_required"
    ) is True
    extended_identity_fields = (
        "daily_run_id",
        "daily_session_uid",
        "strategy_release_id",
        "score_snapshot_id",
    )
    extended_identity_present = any(
        field in receipt for field in extended_identity_fields
    )
    extended_identity_valid = not extended_identity_present
    if extended_identity_present:
        try:
            contract_release_id = runtime_contract_build_sha(expected_build_sha=build_sha)
            session_identity = daily_session_identity(expected_trade_date, contract_release_id)
            extended_identity_valid = (
                all(field in receipt for field in extended_identity_fields)
                and (
                    receipt.get("contract_release_id") == contract_release_id
                    or ("contract_release_id" not in receipt and contract_release_id == build_sha)
                )
                and str(receipt.get("daily_run_id") or "")
                == session_identity["run_id"]
                and str(receipt.get("daily_session_uid") or "")
                == session_identity["session_uid"]
                and re.fullmatch(
                    r"[0-9a-f]{64}",
                    str(receipt.get("strategy_release_id") or "").lower(),
                )
                is not None
                and str(receipt.get("score_snapshot_id") or "").lower()
                == score_snapshot_identity(receipt)
            )
        except (TypeError, ValueError, RuntimeError):
            extended_identity_valid = False
    hash_fields = (
        "base_data_receipt_root_sha256",
        "governance_input_sha256",
        "governance_decision_sha256",
        "governance_result_sha256",
        "canonical_pool_sha256",
    )
    if (
        status not in _DAILY_DELIVERY_TERMINAL_STATUSES
        or status
        != ("VERIFIED_EMPTY" if delivery_empty else "VERIFIED_DELIVERED")
        or str(receipt.get("target_trade_date") or "") != expected_trade_date
        or re.fullmatch(r"[0-9a-f]{40}", audit_build_sha) is None
        or audit_build_sha == "0" * 40
        or (
            audit_run_uid
            and re.fullmatch(r"[0-9a-f]{32}", audit_run_uid) is None
        )
        or re.fullmatch(r"[0-9a-f]{32}", scheduler_run_uid) is None
        or (audit_run_uid and scheduler_run_uid != audit_run_uid)
        or re.fullmatch(r"[0-9a-f]{32}", str(
            receipt.get("governance_run_uid") or ""
        )) is None
        or re.fullmatch(r"[0-9a-f]{32}", str(
            receipt.get("analysis_run_uid") or ""
        )) is None
        or re.fullmatch(r"[0-9a-f]{40}", build_sha) is None
        or build_sha == "0" * 40
        or build_sha != audit_build_sha
        or any(value < 0 for value in governance_counts.values())
        or any(
            re.fullmatch(
                r"[0-9a-f]{64}",
                str(receipt.get(field) or "").strip().lower(),
            ) is None
            for field in hash_fields
        )
        or receipt.get("base_data_status") != "READY"
        or receipt.get("governance_status") != "COMPLETED"
        or receipt.get("strategy_pool_status")
        != expected_strategy_pool_status
        or receipt.get("ticket_pool_status") != expected_ticket_pool_status
        or analysis_count <= 0
        or recommendation_count < 0
        or analysis_count < recommendation_count
        or executable_count < 0
        or executable_count > recommendation_count
        or receipt.get("automatic_real_order_submission") is not False
        or receipt.get("real_order_authority") is not False
        or not extended_identity_valid
        or re.fullmatch(r"[0-9a-f]{64}", supplied_hash) is None
        or supplied_hash != canonical_sha256(core)
        or (require_production_runtime and not production_runtime_required)
        or (
            production_runtime_required
            and (
                any(
                    receipt.get(field) is not True
                    for field in (
                        "api_health_verified",
                        "scheduler_health_verified",
                        "linux_scheduler_verified",
                        "qmt_windows_scheduler_verified",
                        "strategy_pool_api_verified",
                        "ticket_pool_api_verified",
                    )
                )
                or str(
                    receipt.get("scheduler_health_build_sha") or ""
                ).strip().lower() != build_sha
                or str(
                    receipt.get("strategy_pool_api_run_uid") or ""
                ).strip().lower()
                != str(receipt.get("governance_run_uid") or "").strip().lower()
                or str(
                    receipt.get("ticket_pool_api_run_uid") or ""
                ).strip().lower()
                != str(receipt.get("analysis_run_uid") or "").strip().lower()
                or str(
                    receipt.get("ticket_pool_api_build_sha") or ""
                ).strip().lower() != build_sha
                or str(
                    receipt.get("ticket_pool_api_sha256") or ""
                ).strip().lower()
                != str(
                    receipt.get("canonical_pool_sha256") or ""
                ).strip().lower()
                or not str(
                    receipt.get("linux_scheduler_instance_id") or ""
                ).strip()
                or not str(
                    receipt.get("qmt_windows_scheduler_instance_id") or ""
                ).strip()
            )
        )
    ):
        return None
    return receipt


def _validated_daily_recovery_session(raw_row: dict) -> dict[str, object]:
    """Validate one materialized control-plane session and receipt seal."""

    expected_receipt_keys = {
        "schema",
        "run_id",
        "session_uid",
        "trade_date",
        "release_id",
        "strategy_release_id",
        "status",
        "delivery_mode",
        "scheduler_run_uid",
        "terminal_stage",
        "core_inputs",
        "feature_snapshot_id",
        "score_snapshot_id",
        "strategy_pool",
        "formal_pool",
        "analysis_run_uid",
        "governance_run_uid",
        "canonical_batch_status",
        "api_checks",
        "retryable",
        "blocking_stage",
        "error_code",
        "error_detail",
        "degradations",
        "legacy_delivery_receipt_sha256",
        "automatic_real_order_submission",
        "real_order_authority",
        "generation",
        "receipt_uid",
    }
    row = dict(raw_row)
    trade_date_value = str(row.get("trade_date") or "")[:10]
    release_id = str(row.get("release_id") or "").strip().lower()
    try:
        identity = daily_session_identity(trade_date_value, release_id)
    except ValueError as exc:
        raise RuntimeError(
            "daily-result delivery session identity is invalid"
        ) from exc
    strategy_release_id = str(
        row.get("strategy_release_id") or ""
    ).strip().lower()
    status = str(row.get("status") or "").strip().upper()
    if (
        str(row.get("session_uid") or "").strip().lower()
        != identity["session_uid"]
        or str(row.get("run_id") or "").strip() != identity["run_id"]
        or strategy_release_id == "0" * 64
        or re.fullmatch(r"[0-9a-f]{64}", strategy_release_id) is None
        or status not in {"RUNNING", "PASS", "DEGRADED", "BLOCKED"}
    ):
        raise RuntimeError(
            "daily-result delivery session identity is invalid"
        )

    canonical_uid = str(
        row.get("canonical_receipt_uid") or ""
    ).strip().lower()
    receipt_json = str(row.get("receipt_json") or "").strip()
    if not canonical_uid:
        if receipt_json or status != "RUNNING":
            raise RuntimeError(
                "daily-result delivery session receipt is unavailable"
            )
        return {
            **row,
            **identity,
            "strategy_release_id": strategy_release_id,
            "status": status,
            "receipt_status": "",
            "retryable": None,
        }
    if re.fullmatch(r"[0-9a-f]{64}", canonical_uid) is None:
        raise RuntimeError(
            "daily-result delivery session receipt identity is invalid"
        )
    try:
        receipt = json.loads(receipt_json)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise RuntimeError(
            "daily-result delivery session receipt JSON is invalid"
        ) from exc
    if not isinstance(receipt, dict):
        raise RuntimeError(
            "daily-result delivery session receipt JSON is invalid"
        )
    if "frozen_pool_decision" in receipt:
        try:
            validate_frozen_pool_decision(
                receipt["frozen_pool_decision"], trade_date=trade_date_value,
            )
        except (TypeError, ValueError) as exc:
            raise RuntimeError("daily-result frozen decision slot differs") from exc
        expected_receipt_keys.add("frozen_pool_decision")
    supplied_hash = str(receipt.pop("receipt_sha256", "")).strip().lower()
    stored_hash = str(row.get("stored_receipt_sha256") or "").strip().lower()
    receipt_status = str(receipt.get("status") or "").strip().upper()
    retryable = receipt.get("retryable")
    # A retry changes the live session state while the last signed receipt
    # still describes the preceding failed attempt.
    status_matches_receipt = status == receipt_status or (
        status == "RUNNING" and receipt_status == "BLOCKED" and retryable is True
    )
    try:
        generation = int(receipt.get("generation"))
        stored_generation = int(row.get("receipt_generation"))
        latest_generation = int(row.get("latest_generation"))
        stored_retryable = int(row.get("stored_retryable"))
    except (TypeError, ValueError) as exc:
        raise RuntimeError(
            "daily-result delivery session receipt identity is invalid"
        ) from exc
    scheduler_run_uid = str(
        receipt.get("scheduler_run_uid") or ""
    ).strip().lower()
    source_receipt = {
        key: value
        for key, value in receipt.items()
        if key not in {"generation", "receipt_uid"}
    }
    source_receipt_hash = canonical_sha256(source_receipt)
    expected_receipt_uid = canonical_sha256({
        "session_uid": identity["session_uid"],
        "generation": generation,
        "scheduler_run_uid": scheduler_run_uid,
        "receipt_sha256": source_receipt_hash,
    })
    if (
        supplied_hash != stored_hash
        or re.fullmatch(r"[0-9a-f]{64}", supplied_hash) is None
        or canonical_sha256(receipt) != supplied_hash
        or receipt.get("schema") != DELIVERY_RECEIPT_SCHEMA
        or set(receipt) != expected_receipt_keys
        or str(receipt.get("receipt_uid") or "").strip().lower()
        != canonical_uid
        or str(row.get("stored_receipt_uid") or "").strip().lower()
        != canonical_uid
        or expected_receipt_uid != canonical_uid
        or str(receipt.get("session_uid") or "").strip().lower()
        != identity["session_uid"]
        or str(row.get("receipt_session_uid") or "").strip().lower()
        != identity["session_uid"]
        or str(receipt.get("run_id") or "").strip() != identity["run_id"]
        or str(receipt.get("trade_date") or "") != trade_date_value
        or str(receipt.get("release_id") or "").strip().lower()
        != release_id
        or str(row.get("receipt_release_id") or "").strip().lower()
        != release_id
        or str(receipt.get("strategy_release_id") or "").strip().lower()
        != strategy_release_id
        or str(
            row.get("receipt_strategy_release_id") or ""
        ).strip().lower()
        != strategy_release_id
        or receipt_status not in {"PASS", "DEGRADED", "BLOCKED"}
        or str(row.get("stored_receipt_status") or "").strip().upper()
        != receipt_status
        or not status_matches_receipt
        or type(retryable) is not bool
        or stored_retryable not in {0, 1}
        or bool(stored_retryable) is not retryable
        or generation < 1
        or stored_generation != generation
        or (
            latest_generation < generation
            if receipt_status in {"PASS", "DEGRADED"}
            else latest_generation != generation
        )
        or re.fullmatch(r"[0-9a-f]{32,64}", scheduler_run_uid) is None
        or str(
            row.get("receipt_scheduler_run_uid") or ""
        ).strip().lower()
        != scheduler_run_uid
        or str(row.get("receipt_stage_name") or "").strip()
        != str(receipt.get("terminal_stage") or "").strip()
        or not isinstance(receipt.get("core_inputs"), dict)
        or not isinstance(receipt.get("strategy_pool"), dict)
        or not isinstance(receipt.get("formal_pool"), dict)
        or not isinstance(receipt.get("api_checks"), dict)
        or not isinstance(receipt.get("degradations"), list)
        or receipt.get("automatic_real_order_submission") is not False
        or receipt.get("real_order_authority") is not False
        or (
            receipt_status == "BLOCKED"
            and str(receipt.get("blocking_stage") or "").strip()
            != str(receipt.get("terminal_stage") or "").strip()
        )
    ):
        raise RuntimeError(
            "daily-result delivery session receipt seal differs"
        )
    return {
        **row,
        **identity,
        "strategy_release_id": strategy_release_id,
        "status": status,
        "receipt_status": receipt_status,
        "retryable": retryable,
    }


def _select_daily_result_recovery_target(
    trade_dates: list[object],
    *,
    latest_target: str,
    session_rows: list[dict] | None = None,
    current_build_sha: str = "",
) -> str | None:
    """Keep automatic delivery on the latest authoritative closed session."""

    try:
        parsed_latest = date.fromisoformat(str(latest_target or ""))
    except ValueError as exc:
        raise RuntimeError(
            "daily-result latest authoritative target is invalid"
        ) from exc
    if parsed_latest.isoformat() != latest_target:
        raise RuntimeError(
            "daily-result latest authoritative target is invalid"
        )

    normalized_dates: list[str] = []
    for value in trade_dates:
        raw = str(value or "")[:10]
        try:
            parsed = date.fromisoformat(raw)
        except ValueError as exc:
            raise RuntimeError(
                "daily-result recovery calendar contains an invalid date"
            ) from exc
        if parsed.isoformat() != raw:
            raise RuntimeError(
                "daily-result recovery calendar contains an invalid date"
            )
        normalized_dates.append(raw)
    if (
        not normalized_dates
        or len(normalized_dates) != len(set(normalized_dates))
        or normalized_dates != sorted(normalized_dates)
        or normalized_dates[-1] != latest_target
    ):
        raise RuntimeError(
            "daily-result recovery calendar is incomplete or ambiguous"
        )

    # Earlier dates remain immutable audit history. They cannot hold today's
    # delivery behind inputs that the collectors no longer target.
    rows = [
        row for row in (session_rows or [])
        if str(row.get("trade_date") or "")[:10] == latest_target
    ]
    if rows:
        build_sha = str(current_build_sha or "").strip().lower()
        if re.fullmatch(r"[0-9a-f]{40}", build_sha) is None:
            raise RuntimeError(
                "daily-result current build identity is unavailable"
            )
        validated_rows = [_validated_daily_recovery_session(dict(row)) for row in rows]
        contract_release_id = runtime_contract_build_sha(expected_build_sha=build_sha)
        current_rows = [row for row in validated_rows if row["release_id"] == contract_release_id]
        if len(current_rows) > 1:
            raise RuntimeError("daily-result current build session is ambiguous")
        if current_rows:
            current_row = current_rows[0]
            if current_row["status"] == "BLOCKED" and current_row["retryable"] is False:
                return None

    # Completed targets stay attached for ordinary cron idempotency and exact
    # receipt validation. A newer build still needs its own release proofs.
    return latest_target


def _daily_result_recovery_target(
    engine,
    *,
    now: datetime,
) -> str | None:
    """Resolve the latest closed date shared by collection and delivery."""

    current = now
    if current.tzinfo is not None:
        current = current.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
    latest_target = authoritative_closed_trade_date(
        engine,
        now=current,
        close_ready_time=DAILY_RESULT_RECOVERY_TARGET_READY_TIME,
    )
    try:
        latest_date = date.fromisoformat(str(latest_target or ""))
    except ValueError as exc:
        raise RuntimeError(
            "daily-result authoritative target is unavailable"
        ) from exc
    if latest_date.isoformat() != latest_target:
        raise RuntimeError(
            "daily-result authoritative target is unavailable"
        )
    with engine.connect() as connection:
        trade_dates = [
            str(row.get("trade_date") or "")[:10]
            for row in connection.execute(
                text(
                    "SELECT trade_date FROM si_trade_calendar "
                    "WHERE trade_status=1 "
                    "AND trade_date=:latest_target "
                    "ORDER BY trade_date"
                ),
                {
                    "latest_target": latest_target,
                },
            ).mappings()
        ]
        session_rows = [
            dict(row)
            for row in connection.execute(
                text(
                    "SELECT session.session_uid, session.run_id, "
                    "session.trade_date, session.release_id, "
                    "session.strategy_release_id, session.status, "
                    "session.latest_generation, "
                    "session.canonical_receipt_uid, "
                    "receipt.receipt_uid AS stored_receipt_uid, "
                    "receipt.session_uid AS receipt_session_uid, "
                    "receipt.generation AS receipt_generation, "
                    "receipt.status AS stored_receipt_status, "
                    "receipt.scheduler_run_uid "
                    "AS receipt_scheduler_run_uid, "
                    "receipt.stage_name AS receipt_stage_name, "
                    "receipt.release_id AS receipt_release_id, "
                    "receipt.strategy_release_id "
                    "AS receipt_strategy_release_id, "
                    "receipt.retryable AS stored_retryable, "
                    "receipt.receipt_json, "
                    "receipt.receipt_sha256 AS stored_receipt_sha256 "
                    "FROM st_daily_delivery_session AS session "
                    "LEFT JOIN st_daily_delivery_receipt AS receipt "
                    "ON receipt.receipt_uid=session.canonical_receipt_uid "
                    "WHERE session.trade_date=:latest_target "
                    "ORDER BY session.trade_date, session.id"
                ),
                {
                    "latest_target": latest_target,
                },
            ).mappings()
        ]
    build_sha = _scheduler_build_commit_sha()

    def select(rows):
        return _select_daily_result_recovery_target(
            trade_dates, latest_target=latest_target, session_rows=rows, current_build_sha=build_sha,
        )

    if not _daily_delivery_requires_production_runtime() or _scheduler_executor_role("standalone") != SCHEDULER_OWNER_LINUX:
        return select(session_rows)
    reopening = [
        row for row in session_rows
        if row["status"] in {"RUNNING", "BLOCKED"} and row["stored_receipt_status"] == "BLOCKED"
        and row["stored_retryable"] == 0
    ]
    if not reopening:
        return select(session_rows)

    from server.common.component_release import load_runtime_component_release
    from server.common.formal_score_recovery import (
        FORMAL_SCORE_WORK_SCHEMA,
        _compatible_recovery_builds,
        _published_terminal,
        _verify_terminal_publication,
    )
    from server.common.scheduler_validation import _single_nested_machine_payload

    runtime = load_runtime_component_release()
    matching = [row for row in reopening if row["release_id"] == runtime["contract_build_sha"]]
    if runtime["scope"] != "LINUX" or runtime["linux_build_sha"] != build_sha or len(matching) != 1:
        return select(session_rows)
    row = matching[0]
    # Verify the old receipt under its recorded terminal state. The live
    # RUNNING projection can supersede its block only with newer exact proof.
    historical = {**row, "status": "BLOCKED"}
    _validated_daily_recovery_session(historical)
    receipt = json.loads(row["receipt_json"])
    if row["strategy_release_id"] != strategy_release_identity():
        return select(session_rows)

    if (
        receipt["terminal_stage"] == "analysis_fast"
        and receipt["blocking_stage"] == "analysis_fast"
    ):
        with engine.connect() as connection:
            prior = connection.execute(text("""
                SELECT /*+ MAX_EXECUTION_TIME(3000) */
                    prior.fencing_token AS prior_fencing_token,
                    prior.finished_at AS prior_stage_finished_at,
                    old.finished_at AS prior_audit_finished_at,
                    old.build_sha AS prior_build
                FROM st_daily_stage_attempt AS prior
                JOIN st_scheduled_task_history AS old ON old.run_uid=prior.scheduler_run_uid
                WHERE prior.session_uid=:session_uid AND prior.scheduler_run_uid=:blocked_run_uid
                    AND prior.stage_name='analysis_fast' AND prior.shard_id='main'
                    AND prior.status='BLOCKED'
                    AND old.task_type='analysis_fast' AND old.status='blocked'
                    AND prior.lease_owner<>'' AND prior.lease_owner=old.scheduler_instance_id
                LIMIT 1
            """), {"session_uid": row["session_uid"], "blocked_run_uid": receipt["scheduler_run_uid"]}).mappings().first()
            if prior is None:
                return select(session_rows)
            prior_build = str(prior["prior_build"] or "").lower()
            if prior_build == build_sha:
                return select(session_rows)
            builds = _compatible_recovery_builds(connection, runtime)
            if not {prior_build, build_sha} <= builds:
                return select(session_rows)
            if row["status"] == "BLOCKED":
                select(session_rows)
                return latest_target
            successor = connection.execute(text("""
                SELECT /*+ MAX_EXECUTION_TIME(3000) */ a.scheduler_run_uid AS run_uid,
                    a.status AS stage_status, a.started_at AS stage_started_at, a.finished_at AS stage_finished_at,
                    a.output_dataset_id, h.status AS audit_status, h.finished_at, h.exit_code, h.build_sha, h.task_type,
                    a.lease_owner, h.scheduler_instance_id, SUBSTR(h.output, 1, 60000) AS output,
                    r.trade_date AS score_trade_date, r.status AS score_status, r.published_at, r.canonical_pool_sha256
                FROM st_daily_stage_attempt AS a
                LEFT JOIN st_scheduled_task_history AS h ON h.run_uid=a.scheduler_run_uid
                LEFT JOIN st_recommended_run_history AS r ON r.run_uid=h.run_uid AND r.scheduler_job_id=h.run_uid
                WHERE a.session_uid=:session_uid AND a.fencing_token>:prior_fencing_token
                    AND a.stage_name='analysis_fast' AND a.shard_id='main'
                    AND a.status IN ('RUNNING', 'SUCCESS')
                ORDER BY a.fencing_token DESC LIMIT 1
            """), {"session_uid": row["session_uid"], "prior_fencing_token": prior["prior_fencing_token"]}).mappings().first()
        if successor is None:
            return select(session_rows)
        prior_finished = _coerce_datetime(prior["prior_audit_finished_at"])
        prior_stage_finished = _coerce_datetime(prior["prior_stage_finished_at"])
        score_started = _coerce_datetime(successor["stage_started_at"])
        succ_build = str(successor["build_sha"] or "").lower()
        allowed_publishers = {build_sha, runtime["parent_linux_build_sha"]}
        if (
            succ_build == prior_build or succ_build not in builds
            or not successor["lease_owner"] or successor["lease_owner"] != successor["scheduler_instance_id"]
            or prior_finished is None or prior_stage_finished is None or score_started is None
            or not prior_finished <= prior_stage_finished < score_started <= current
        ):
            return select(session_rows)
        if successor["stage_status"] == "RUNNING":
            if (
                succ_build != build_sha
                or successor["task_type"] != "analysis_fast"
                or successor["audit_status"] != "running"
            ):
                return select(session_rows)
            select([historical if other is row else other for other in session_rows])
            return latest_target
        if not _published_terminal(successor, allowed_publishers, latest_target):
            return select(session_rows)
        work = _single_nested_machine_payload(successor["output"], schema=FORMAL_SCORE_WORK_SCHEMA)
        if work is None:
            return select(session_rows)
        _verify_terminal_publication(
            engine, successor, work, trade_date=latest_target, consumer_started_at=current,
        )
        select([historical if other is row else other for other in session_rows])
        return latest_target

    if (
        row["status"] != "RUNNING"
        or receipt["error_code"] != "GOVERNANCE_PROGRAM_ERROR"
        or receipt["terminal_stage"] != "PROGRAM"
    ):
        return select(session_rows)

    with engine.connect() as connection:
        successor = connection.execute(text("""
            SELECT /*+ MAX_EXECUTION_TIME(3000) */ a.scheduler_run_uid AS run_uid,
                a.status AS stage_status, a.started_at AS stage_started_at, a.finished_at AS stage_finished_at,
                a.output_dataset_id, h.status AS audit_status, h.finished_at, h.exit_code, h.build_sha, h.task_type,
                a.lease_owner, h.scheduler_instance_id, SUBSTR(h.output, 1, 60000) AS output,
                r.trade_date AS score_trade_date, r.status AS score_status, r.published_at, r.canonical_pool_sha256,
                prior.finished_at AS prior_stage_finished_at, old.finished_at AS prior_audit_finished_at,
                old.build_sha AS prior_build
            FROM st_daily_stage_attempt AS prior
            JOIN st_scheduled_task_history AS old ON old.run_uid=prior.scheduler_run_uid
            JOIN st_daily_stage_attempt AS a ON a.session_uid=prior.session_uid AND a.fencing_token>prior.fencing_token
            LEFT JOIN st_scheduled_task_history AS h ON h.run_uid=a.scheduler_run_uid
            LEFT JOIN st_recommended_run_history AS r ON r.run_uid=h.run_uid AND r.scheduler_job_id=h.run_uid
            WHERE prior.session_uid=:session_uid AND prior.scheduler_run_uid=:blocked_run_uid
                AND prior.stage_name='strategy_governance_daily' AND prior.shard_id='main'
                AND prior.status='FAILED' AND prior.error_code='GOVERNANCE_PROGRAM_ERROR'
                AND old.task_type='strategy_governance_daily' AND old.status='failed' AND old.exit_code<>0
                AND prior.lease_owner<>'' AND prior.lease_owner=old.scheduler_instance_id
                AND a.stage_name='analysis_fast' AND a.shard_id='main' AND a.status='SUCCESS'
            ORDER BY a.fencing_token DESC LIMIT 1
        """), {"session_uid": row["session_uid"], "blocked_run_uid": receipt["scheduler_run_uid"]}).mappings().first()
        if successor is None:
            return select(session_rows)
        allowed_publishers = {build_sha, runtime["parent_linux_build_sha"]}
        if (
            not _published_terminal(successor, allowed_publishers, latest_target)
            or not successor["lease_owner"] or successor["lease_owner"] != successor["scheduler_instance_id"]
        ):
            return select(session_rows)
        builds = _compatible_recovery_builds(connection, runtime)

    prior_finished = _coerce_datetime(successor["prior_audit_finished_at"])
    prior_stage_finished = _coerce_datetime(successor["prior_stage_finished_at"])
    score_started = _coerce_datetime(successor["stage_started_at"])
    if (
        successor["prior_build"] == successor["build_sha"]
        or not {successor["prior_build"], successor["build_sha"]} <= builds
        or prior_finished is None or prior_stage_finished is None or score_started is None
        or not prior_finished <= prior_stage_finished < score_started <= current
    ):
        return select(session_rows)
    work = _single_nested_machine_payload(successor["output"], schema=FORMAL_SCORE_WORK_SCHEMA)
    if work is None:
        return select(session_rows)
    _verify_terminal_publication(
        engine, successor, work, trade_date=latest_target, consumer_started_at=current,
    )
    # The normal selector still validates the calendar, release and session
    # uniqueness. Its terminal-block result is superseded only by this receipt.
    select([historical if other is row else other for other in session_rows])
    return latest_target


def _release_history_evidence_valid(row: dict, build_sha: str) -> bool:
    """Validate enough persisted identity to decide whether catch-up is due.

    The full hashes and data proof are revalidated by the final readiness gate;
    this smaller check only prevents a status-only row from suppressing the
    new-build replay that could create that proof.
    """

    if (
        row.get("task_type") == "stock_finance"
        and row.get("_completed_stock_finance_target")
        and row["_completed_stock_finance_target"] == row.get("_release_expected_target_date")
    ):
        return True
    source = str(row.get("_release_terminal_output") or "")
    candidates = []
    for line in source.splitlines():
        candidate = line.strip()
        if not candidate.startswith("{"):
            continue
        try:
            payload = json.loads(candidate)
        except (TypeError, ValueError, json.JSONDecodeError):
            continue
        if (
            isinstance(payload, dict)
            and payload.get("schema") == _HISTORY_EVIDENCE_SCHEMA
        ):
            candidates.append(payload)
    if len(candidates) != 1:
        return False
    evidence = candidates[0]
    if row.get("_release_expected_target_required") is True:
        if row.get("_release_expected_target_available") is not True:
            return False
        expected_target = str(
            row.get("_release_expected_target_date") or ""
        ).strip()
        explicit_release_target = str(evidence.get("release_target_date") or "").strip()
        evidence_target = str(
            explicit_release_target or evidence.get("target_trade_date") or ""
        ).strip()
        try:
            parsed_expected = date.fromisoformat(expected_target)
            parsed_evidence = date.fromisoformat(evidence_target)
        except ValueError:
            return False
        if (
            parsed_expected.isoformat() != expected_target
            or parsed_evidence.isoformat() != evidence_target
            or evidence_target != expected_target
        ):
            return False
        if not explicit_release_target:
            # Falling back to target_trade_date on closed/snapshot tasks must not accept an
            # intraday manual run started before the authoritative ready cutoff on expected_target.
            started_dt = _coerce_datetime(
                evidence.get("started_at") or row.get("_release_terminal_run_at")
            )
            task_type_chk = str(row.get("task_type") or "").strip()
            ready_cutoff = None
            if task_type_chk in RELEASE_CATCHUP_RUN_DATE_SNAPSHOT_TASK_TYPES:
                ready_cutoff = RELEASE_CATCHUP_CURRENT_SNAPSHOT_READY_TIMES.get(task_type_chk)
            elif task_type_chk in RELEASE_CATCHUP_CLOSED_TARGET_TASK_TYPES:
                ready_cutoff = release_catchup_closed_ready_time(task_type_chk)
            if (
                started_dt is not None
                and ready_cutoff is not None
                and started_dt.date() == parsed_expected
                and started_dt.time() < ready_cutoff
            ):
                return False
    evidence_task_id = evidence.get("task_id")
    evidence_exit_code = evidence.get("exit_code")
    terminal_exit_code = row.get("_release_terminal_exit_code")
    if (
        isinstance(evidence_task_id, bool)
        or not isinstance(evidence_task_id, int)
        or isinstance(evidence_exit_code, bool)
        or not isinstance(evidence_exit_code, int)
        or isinstance(terminal_exit_code, bool)
        or not isinstance(terminal_exit_code, int)
    ):
        return False
    supplied_hash = str(evidence.get("evidence_sha256") or "").lower()
    core = dict(evidence)
    core.pop("evidence_sha256", None)
    canonical_core = json.dumps(
        core,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    replay_output = str(evidence.get("replay_output") or "")
    task_type_str = str(row.get("task_type") or "")
    term_build = str(row.get("_release_terminal_build_sha") or "").lower()
    ev_build = str(evidence.get("build_sha") or "").lower()
    # Decouple analysis_fast from unrelated repo commits: reuse valid same-target
    # run whenever scoring code & script_args fingerprint is unchanged.
    build_identity_ok = (term_build == build_sha and ev_build == build_sha)
    if not build_identity_ok and task_type_str == "analysis_fast":
        ev_fp = str(evidence.get("analysis_code_fingerprint") or "").strip().lower()
        if (
            re.fullmatch(r"[0-9a-f]{64}", ev_fp) is not None
            and term_build == ev_build
            and re.fullmatch(r"[0-9a-f]{40}", ev_build) is not None
        ):
            from server.common.analysis_pool_receipt import analysis_scoring_fingerprint

            if ev_fp == analysis_scoring_fingerprint(str(row.get("script_args") or "")):
                build_identity_ok = True
    return (
        re.fullmatch(r"[0-9a-f]{64}", supplied_hash) is not None
        and _history_digest(canonical_core) == supplied_hash
        and re.fullmatch(
            r"[0-9a-f]{64}",
            str(evidence.get("machine_output_sha256") or "").lower(),
        )
        is not None
        and str(evidence.get("replay_output_sha256") or "").lower()
        == _history_digest(replay_output)
        and (
            completed_data_stage_status(row.get("task_type"), row.get("_release_terminal_status"))
            or (
                row.get("task_type") in {"eastmoney_concept_current", "eastmoney_concept_kline", "stock_finance"}
                and row.get("_release_terminal_status") == "degraded"
            )
        )
        and build_identity_ok
        and terminal_exit_code == 0
        and str(evidence.get("run_uid") or "")
        == str(row.get("_release_terminal_run_uid") or "")
        and evidence_task_id == int(row.get("id") or 0)
        and str(evidence.get("task_type") or "")
        == task_type_str
        and evidence.get("status") == row.get("_release_terminal_status")
        and evidence_exit_code == 0
        and evidence.get("validation_checked") is True
        and evidence.get("validation_ok") is True
    )


_RELEASE_CATCHUP_HISTORY_CACHE: dict[tuple, dict[tuple[int, str], dict]] = {}
_LINUX_RELEASE_ACTIVATION_CACHE: dict[tuple[int, str], float] = {}
_LINUX_RELEASE_ACTIVATION_TTL_SECONDS = 60.0
_QMT_DAILY_TRUTH_READY_CACHE: dict[tuple[int, str, str], bool] = {}
_RESEARCH_POOL_COMPLETE_CACHE: dict[tuple[str, str], bool] = {}


def _attach_release_catchup_history(engine, rows: list[dict]) -> bool:
    """Attach each readiness task's latest terminal audit row using SELECT only."""

    selected = [
        row
        for row in rows
        if str(row.get("task_type") or "").strip()
        in RELEASE_DATA_CATCHUP_TASK_TYPES
    ]
    for row in selected:
        row["_release_history_available"] = False
    if not selected:
        return True
    cache_key = (
        id(engine),
        tuple(
            (
                int(row["id"]),
                str(row.get("task_type") or "").strip(),
                str(row.get("last_run_at") or ""),
                str(row.get("last_run_status") or ""),
                str(row.get("_scheduler_target_trade_date") or ""),
            )
            for row in selected
        ),
    )
    history_rows = _RELEASE_CATCHUP_HISTORY_CACHE.get(cache_key)
    if history_rows is not None:
        for row in selected:
            history = history_rows.get(
                (int(row["id"]), str(row.get("task_type") or "").strip()),
                {},
            )
            row.update(
                {
                    "_release_history_available": True,
                    "_release_terminal_id": history.get("id"),
                    "_release_terminal_run_uid": history.get("run_uid"),
                    "_release_terminal_status": str(history.get("status") or ""),
                    "_release_terminal_build_sha": str(history.get("build_sha") or "").lower(),
                    "_release_terminal_run_at": history.get("run_at"),
                    "_release_terminal_finished_at": history.get("finished_at"),
                    "_release_terminal_exit_code": history.get("exit_code"),
                    "_release_terminal_output": history.get("output"),
                    "_release_terminal_trigger_source": str(history.get("trigger_source") or "").strip(),
                }
            )
        return True
    announcement_row = next((
        row for row in selected
        if row.get("task_type") == "qmt_announcement_pit" and row.get("_scheduler_target_trade_date")
    ), None)
    task_pairs = sorted(
        {
            (int(row["id"]), str(row.get("task_type") or "").strip())
            for row in selected if row is not announcement_row
        }
    )
    pair_predicates = " OR ".join(
        "(task_id=:release_task_id_"
        f"{index} AND task_type=:release_task_type_{index})"
        for index, _ in enumerate(task_pairs)
    )
    params = {}
    for index, (task_id, task_type) in enumerate(task_pairs):
        params.update(
            {
                f"release_task_id_{index}": task_id,
                f"release_task_type_{index}": task_type,
            }
        )
    statement = text(f"""
        SELECT history.id, history.run_uid, history.task_id, history.task_type,
               history.status,
               history.build_sha, history.run_at, history.finished_at,
               history.exit_code, history.output, history.trigger_source
          FROM st_scheduled_task_history AS history
          JOIN (
                SELECT task_id, MAX(id) AS latest_id
                 FROM st_scheduled_task_history
                 WHERE ({pair_predicates})
                   AND status IN ('success','degraded','blocked','failed','timeout','stopped')
                   AND (task_type<>'market_overview_daily' OR COALESCE(trigger_source,'')<>'manual_ladder')
                 GROUP BY task_id, task_type
               ) AS latest
            ON latest.latest_id=history.id
         ORDER BY history.task_id
    """)
    try:
        with engine.connect() as connection:
            history_rows = {
                (int(item["task_id"]), str(item.get("task_type") or "")): dict(item)
                for item in connection.execute(statement, params).mappings()
            } if task_pairs else {}
            if announcement_row is not None:
                task_id = int(announcement_row["id"])
                history = connection.execute(text("""
                    SELECT /*+ MAX_EXECUTION_TIME(8000) */ h.id, h.run_uid, h.task_id,
                           h.task_type, h.status, h.build_sha, h.run_at, h.finished_at,
                           h.exit_code, h.output, h.trigger_source
                    FROM st_scheduled_task_history h
                    WHERE h.task_id=:task_id AND h.task_type='qmt_announcement_pit'
                      AND h.run_uid=(
                        SELECT a.scheduler_run_uid FROM st_daily_delivery_session s
                        JOIN st_daily_stage_attempt a ON a.session_uid=s.session_uid
                        WHERE s.trade_date=:target AND a.stage_name='qmt_announcement_pit'
                          AND a.status IN ('SUCCESS','DEGRADED','BLOCKED','FAILED','TIMEOUT','STOPPED')
                        ORDER BY a.started_at DESC, a.id DESC LIMIT 1
                      )
                """), {"task_id": task_id, "target": announcement_row["_scheduler_target_trade_date"]}).mappings().first()
                if history is not None:
                    history_rows[(task_id, "qmt_announcement_pit")] = dict(history)
    except Exception as exc:
        logger.error(
            "Release data catch-up history is unavailable; fail closed: %s",
            type(exc).__name__,
        )
        return False
    for row in selected:
        history = history_rows.get(
            (int(row["id"]), str(row.get("task_type") or "").strip()),
            {},
        )
        row.update(
            {
                "_release_history_available": True,
                "_release_terminal_id": history.get("id"),
                "_release_terminal_run_uid": history.get("run_uid"),
                "_release_terminal_status": str(history.get("status") or ""),
                "_release_terminal_build_sha": str(
                    history.get("build_sha") or ""
                ).lower(),
                "_release_terminal_run_at": history.get("run_at"),
                "_release_terminal_finished_at": history.get("finished_at"),
                "_release_terminal_exit_code": history.get("exit_code"),
                "_release_terminal_output": history.get("output"),
                "_release_terminal_trigger_source": str(
                    history.get("trigger_source") or ""
                ).strip(),
            }
        )
    if len(_RELEASE_CATCHUP_HISTORY_CACHE) >= 8:
        _RELEASE_CATCHUP_HISTORY_CACHE.clear()
    _RELEASE_CATCHUP_HISTORY_CACHE[cache_key] = {k: dict(v) for k, v in history_rows.items()}
    return True


def _load_local_release_health(*, timeout_seconds: int = 5) -> dict:
    from urllib.parse import urlparse

    health_url = str(os.environ.get("PROBIGA_LOCAL_HEALTH_URL") or "").strip()
    if not health_url:
        health_url = (
            "http://127.0.0.1:18000/api/health"
            if os.name == "nt"
            else "http://127.0.0.1/api/health"
        )
    headers = {"Accept": "application/json", "User-Agent": "probiga-scheduler/1"}
    admin_token = str(os.environ.get("PROBIGA_ADMIN_TOKEN") or "").strip()
    if admin_token and (urlparse(health_url).hostname or "").lower() in {"127.0.0.1", "localhost", "::1"}:
        headers["X-ProBigA-Admin-Token"] = admin_token
    request = Request(
        health_url,
        headers=headers,
        method="GET",
    )
    with urlopen(request, timeout=max(1, int(timeout_seconds))) as response:
        content_length = response.headers.get("Content-Length")
        if content_length and int(content_length) > 1024 * 1024:
            raise RuntimeError("active release health response is too large")
        raw = response.read(1024 * 1024 + 1)
    if len(raw) > 1024 * 1024:
        raise RuntimeError("active release health response is too large")
    payload = json.loads(raw.decode("utf-8"))
    if not isinstance(payload, dict):
        raise RuntimeError("active release health response is invalid")
    return payload


def _windows_primary_git_identity(code_root: str) -> tuple[str, bool]:
    """Return (head_sha, worktree_clean) for a Windows primary server checkout."""
    head = subprocess.run(
        ["git", "-C", code_root, "rev-parse", "HEAD"],
        capture_output=True, text=True, timeout=10, check=False,
    )
    if head.returncode != 0:
        return "", False
    status = subprocess.run(
        ["git", "-C", code_root, "status", "--porcelain"],
        capture_output=True, text=True, timeout=10, check=False,
    )
    return head.stdout.strip().lower(), (status.returncode == 0 and not status.stdout.strip())


def _linux_active_release_ready(
    build_sha: str,
    *,
    health_loader=_load_local_release_health,
    active_code_root_loader=lambda: Path("/opt/ProBigA-current").resolve(
        strict=True
    ),
    windows_git_identity_loader=_windows_primary_git_identity,
) -> tuple[bool, str]:
    """Require the exact healthy API and static link before Linux catch-up."""

    if (
        os.name == "nt"
        and str(os.environ.get("PROBIGA_SCHEDULER_EXECUTOR_ROLE") or "").strip().lower()
        == "linux_standalone"
    ):
        code_root = str(os.environ.get("PROBIGA_CODE_ROOT") or "").strip()
        if not code_root or not Path(code_root).is_dir():
            return False, "code_root_mismatch"
        try:
            head_sha, clean = windows_git_identity_loader(code_root)
        except Exception as exc:
            return False, f"windows_git_identity_unavailable:{type(exc).__name__}"
        if head_sha != build_sha or not clean:
            return False, "windows_code_identity_mismatch"
        try:
            health = health_loader()
        except Exception as exc:
            return False, f"active_health_unavailable:{type(exc).__name__}"
        if (
            health.get("status") != "ok"
            or health.get("automatic_real_order_submission") is not False
            or health.get("real_order_authority") is not False
        ):
            return False, "active_health_identity_mismatch"
        return True, "ready"

    expected_root = f"/opt/ProBigA-releases/{build_sha}"
    if os.name != "posix":
        return False, "linux_runtime_required"
    if str(os.environ.get("PROBIGA_CODE_ROOT") or "").replace("\\", "/") != expected_root:
        return False, "code_root_mismatch"
    try:
        active_root = str(active_code_root_loader()).replace("\\", "/")
        health = health_loader()
    except Exception as exc:
        return False, f"active_health_unavailable:{type(exc).__name__}"
    revision = health.get("release_revision")
    scheduler_heartbeat = health.get("standalone_scheduler_heartbeat")
    heartbeat_detail = (
        scheduler_heartbeat.get("detail")
        if isinstance(scheduler_heartbeat, dict)
        else None
    )
    if active_root != expected_root:
        return False, "active_link_mismatch"
    if not isinstance(revision, dict):
        return False, "release_revision_missing"
    if (
        health.get("status") != "ok"
        or revision.get("deployment_mode") != "production"
        or revision.get("matches_expected") is not True
        or revision.get("code_worktree_clean") is not True
        or str(revision.get("expected_git_sha") or "").lower() != build_sha
        or str(revision.get("actual_git_sha") or "").lower() != build_sha
        or not isinstance(scheduler_heartbeat, dict)
        or scheduler_heartbeat.get("ready") is not True
        or not isinstance(heartbeat_detail, dict)
        or str(heartbeat_detail.get("expected_build_sha") or "").lower()
        != build_sha
        or health.get("automatic_real_order_submission") is not False
        or health.get("real_order_authority") is not False
    ):
        return False, "active_health_identity_mismatch"
    return True, "ready"


def _publish_linux_release_activation(
    engine,
    *,
    build_sha: str,
    anchor_task_id: int,
    activated_at: datetime,
) -> tuple[bool, str]:
    """Append one canonical active-release receipt for this Linux lease."""

    started_at = _scheduler_started_at.replace(microsecond=0)
    receipt = build_release_data_activation_receipt(
        build_sha=build_sha,
        scheduler_instance_id=_scheduler_instance_id,
        scheduler_host_name=gethostname(),
        scheduler_pid=os.getpid(),
        scheduler_started_at=started_at,
        activated_at=activated_at.replace(microsecond=0),
    )
    run_uid = release_data_activation_run_uid(
        build_sha,
        _scheduler_instance_id,
        started_at,
    )
    serialized = json.dumps(
        receipt,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    try:
        with engine.begin() as connection:
            existing = [
                dict(row)
                for row in connection.execute(
                    text(
                        "SELECT run_uid, task_id, task_type, status, exit_code, "
                        "output, host_name, scheduler_instance_id, build_sha, "
                        "trigger_source FROM st_scheduled_task_history "
                        "WHERE run_uid=:run_uid"
                    ),
                    {"run_uid": run_uid},
                ).mappings()
            ]
            if existing:
                if len(existing) != 1:
                    return False, "activation_receipt_not_unique"
                row = existing[0]
                validate_release_data_activation_receipt(
                    str(row.get("output") or ""),
                    expected_build_sha=build_sha,
                    expected_scheduler_instance_id=_scheduler_instance_id,
                )
                if (
                    str(row.get("run_uid") or "") != run_uid
                    or int(row.get("task_id") or 0) != int(anchor_task_id)
                    or str(row.get("task_type") or "")
                    != RELEASE_DATA_ACTIVATION_TASK_TYPE
                    or str(row.get("status") or "") != "success"
                    or int(
                        row.get("exit_code")
                        if row.get("exit_code") is not None
                        else -1
                    )
                    != 0
                    or str(row.get("host_name") or "") != gethostname()
                    or str(row.get("scheduler_instance_id") or "")
                    != _scheduler_instance_id
                    or str(row.get("build_sha") or "").lower() != build_sha
                    or str(row.get("trigger_source") or "")
                    != RELEASE_DATA_ACTIVATION_TRIGGER_SOURCE
                ):
                    return False, "activation_receipt_row_mismatch"
                return True, "idempotent"
            connection.execute(
                text(
                    "INSERT INTO st_scheduled_task_history ("
                    "run_uid, task_id, task_name, task_type, run_at, "
                    "finished_at, status, duration, exit_code, output, "
                    "host_name, scheduler_instance_id, build_sha, "
                    "trigger_source) VALUES ("
                    ":run_uid, :task_id, 'Release data activation', "
                    ":task_type, :activated_at, :activated_at, 'success', 0, "
                    "0, :output, :host_name, :scheduler_instance_id, "
                    ":build_sha, :trigger_source)"
                ),
                {
                    "run_uid": run_uid,
                    "task_id": int(anchor_task_id),
                    "task_type": RELEASE_DATA_ACTIVATION_TASK_TYPE,
                    "activated_at": receipt["activated_at"].replace("T", " "),
                    "output": serialized,
                    "host_name": gethostname(),
                    "scheduler_instance_id": _scheduler_instance_id,
                    "build_sha": build_sha,
                    "trigger_source": RELEASE_DATA_ACTIVATION_TRIGGER_SOURCE,
                },
            )
    except Exception as exc:
        return False, f"activation_publish_failed:{type(exc).__name__}"
    return True, "inserted"


def _verified_linux_activation_build(
    connection, *, build_sha: str, expected_poll_seconds: int,
) -> tuple[str | None, str]:
    """Read the signed peer build and its exact live activation on one connection."""

    linux_build_sha = build_sha
    if os.environ.get("PROBIGA_DEPLOYMENT_MODE", "").strip().lower() == "production":
        try:
            linux_build_sha = resolve_active_linux_component(
                connection, build_sha, expected_poll_seconds=expected_poll_seconds,
            )["linux_build_sha"]
        except RuntimeError:
            # Co-located Windows primary server shares this host with QMT edge; verify its unique
            # fresh heartbeat on the exact same host and still enforce full active-release + receipt checks below.
            if os.name != "nt":
                raise
            from server.common.scheduler_runtime_health import (
                BUILD_SHA_RE as _BUILD_SHA_RE,
                LINUX_STANDALONE_ROLE as _LINUX_ROLE,
                _classify_current_heartbeats as _classify_hb,
            )

            rows = [
                dict(row)
                for row in connection.execute(
                    text(
                        "SELECT build_sha, host_name, poll_seconds, "
                        "TIMESTAMPDIFF(SECOND, heartbeat_at, NOW()) AS heartbeat_age_seconds "
                        "FROM st_scheduler_runtime WHERE executor_role=:executor_role"
                    ),
                    {"executor_role": _LINUX_ROLE},
                ).mappings()
            ]
            fresh, _future, hb_errors = _classify_hb(
                rows, expected_poll_seconds=expected_poll_seconds
            )
            if (
                hb_errors
                or len(fresh) != 1
                or str(fresh[0].get("host_name") or "").strip() != gethostname()
            ):
                raise
            cand_sha = str(fresh[0].get("build_sha") or "").strip().lower()
            if not _BUILD_SHA_RE.fullmatch(cand_sha) or cand_sha == "0" * 40:
                raise
            linux_build_sha = cand_sha
    linux_ready, linux_detail = check_linux_standalone_active_release(
        connection,
        expected_build_sha=linux_build_sha,
        expected_poll_seconds=expected_poll_seconds,
    )
    current = linux_detail.get("current") if linux_ready else None
    if not isinstance(current, dict):
        return None, "linux_active_lease_unavailable"
    activation_rows = [
        dict(row)
        for row in connection.execute(
            text(
                "SELECT run_uid, task_type, status, exit_code, output, "
                "host_name, scheduler_instance_id, build_sha, "
                "trigger_source FROM st_scheduled_task_history "
                "WHERE task_type=:task_type AND build_sha=:build_sha "
                "AND scheduler_instance_id=:scheduler_instance_id "
                "AND status='success' AND exit_code=0 "
                "ORDER BY finished_at DESC, id DESC"
            ),
            {
                "task_type": RELEASE_DATA_ACTIVATION_TASK_TYPE,
                "build_sha": linux_build_sha,
                "scheduler_instance_id": current["instance_id"],
            },
        ).mappings()
    ]
    if len(activation_rows) != 1:
        return None, "linux_activation_receipt_not_unique"
    activation_row = activation_rows[0]
    receipt = validate_release_data_activation_receipt(
        str(activation_row.get("output") or ""),
        expected_build_sha=linux_build_sha,
        expected_scheduler_instance_id=str(current["instance_id"]),
    )
    if (
        str(activation_row.get("task_type") or "")
        != RELEASE_DATA_ACTIVATION_TASK_TYPE
        or str(activation_row.get("status") or "") != "success"
        or int(
            activation_row.get("exit_code")
            if activation_row.get("exit_code") is not None
            else -1
        )
        != 0
        or str(activation_row.get("host_name") or "")
        != str(current.get("host_name") or "")
        or str(activation_row.get("scheduler_instance_id") or "")
        != str(current.get("instance_id") or "")
        or str(activation_row.get("build_sha") or "").lower()
        != linux_build_sha
        or str(activation_row.get("trigger_source") or "")
        != RELEASE_DATA_ACTIVATION_TRIGGER_SOURCE
        or not _release_activation_started_at_matches(
            receipt,
            current,
        )
    ):
        return None, "linux_activation_receipt_mismatch"
    return linux_build_sha, "ready"


def _qmt_receipt_detail_fields(detail: object) -> str:
    """Render fixed receipt reason codes, never paths, arguments or secrets."""

    if not isinstance(detail, dict):
        return "unknown"
    fields = []
    for key in ("status", "reason_code"):
        value = detail.get(key)
        if value is None:
            continue
        text = str(value).strip()
        if text:
            fields.append(f"{key}={text[:80]}")
    return " ".join(fields)[:240] or "unknown"


_qmt_receipt_detail_state: str | None = None


def _log_qmt_receipt_detail(detail: object) -> None:
    """Log a changed QMT bootstrap receipt state once, never once per poll."""

    global _qmt_receipt_detail_state
    fields = _qmt_receipt_detail_fields(detail)
    if _qmt_receipt_detail_state == fields:
        return
    _qmt_receipt_detail_state = fields
    logger.warning("QMT release bootstrap receipt is not ready: %s", fields)


def _co_located_windows_qmt_ready(
    engine,
    *,
    build_sha: str,
    health_loader=_load_local_release_health,
    windows_git_identity_loader=_windows_primary_git_identity,
) -> tuple[bool, str]:
    """Verify co-located single-host Windows QMT edge against its same-host primary server.

    Strictly opt-in via ``PROBIGA_CO_LOCATED_WINDOWS_QMT=1`` on Windows so remote
    multi-host Linux-broker deployments keep requiring the full Linux root trigger seal.
    """

    if (
        os.name != "nt"
        or str(os.environ.get("PROBIGA_CO_LOCATED_WINDOWS_QMT") or "").strip() != "1"
    ):
        return False, "not_co_located_mode"
    expected_sha = str(build_sha or "").strip().lower()
    if not expected_sha or expected_sha == "0" * 40:
        return False, "build_identity_unavailable"
    code_root = str(os.environ.get("PROBIGA_CODE_ROOT") or "").strip()
    if not code_root or not Path(code_root).is_dir():
        return False, "code_root_mismatch"
    try:
        head_sha, clean = windows_git_identity_loader(code_root)
    except Exception as exc:
        return False, f"windows_git_identity_unavailable:{type(exc).__name__}"
    if head_sha != expected_sha or not clean:
        return False, "windows_code_identity_mismatch"
    try:
        health = health_loader()
    except Exception as exc:
        return False, f"active_health_unavailable:{type(exc).__name__}"
    rev = health.get("release_revision") if isinstance(health, dict) else None
    actual_api_sha = str((rev or {}).get("actual_git_sha") or "").strip().lower()
    if (
        not isinstance(health, dict)
        or health.get("status") != "ok"
        or health.get("automatic_real_order_submission") is not False
        or health.get("real_order_authority") is not False
        or (actual_api_sha and actual_api_sha != expected_sha)
    ):
        return False, "active_health_identity_mismatch"
    try:
        expected_poll_seconds = int(get_scheduler_runtime_config()["poll_seconds"])
        with engine.connect() as connection:
            linux_build_sha, reason = _verified_linux_activation_build(
                connection,
                build_sha=expected_sha,
                expected_poll_seconds=expected_poll_seconds,
            )
    except Exception as exc:
        return False, f"co_located_primary_check_failed:{type(exc).__name__}"
    if linux_build_sha != expected_sha:
        return False, reason or "co_located_primary_sha_mismatch"
    return True, "ready"


def _windows_release_activation_ready(
    engine,
    *,
    build_sha: str,
) -> tuple[bool, str]:
    """Require current Linux activation and QMT bootstrap on Windows.

    The returned reason is the truthful gate state; ``_qmt_datadir_direct_authorized``
    decides whether that state still permits the frozen DAT-only importers.  A
    failed check is reported with its exception type instead of being disguised
    as a missing QMT bootstrap, which is what made a peer mismatch look like a
    QMT problem in production.
    """

    global _qmt_receipt_detail_state
    if (
        os.name == "nt"
        and str(os.environ.get("PROBIGA_CO_LOCATED_WINDOWS_QMT") or "").strip() == "1"
    ):
        ready, reason = _co_located_windows_qmt_ready(engine, build_sha=build_sha)
        if ready:
            _qmt_receipt_detail_state = None
        return ready, reason
    try:
        expected_poll_seconds = int(
            get_scheduler_runtime_config()["poll_seconds"]
        )
        with engine.connect() as connection:
            linux_build_sha, reason = _verified_linux_activation_build(
                connection, build_sha=build_sha,
                expected_poll_seconds=expected_poll_seconds,
            )
            if linux_build_sha is None:
                return False, reason
            qmt_ready, qmt_detail = check_qmt_windows_edge_release_receipt(
                connection,
                expected_build_sha=build_sha,
                expected_poll_seconds=expected_poll_seconds,
            )
            if not qmt_ready:
                _log_qmt_receipt_detail(qmt_detail)
                return False, "qmt_release_bootstrap_unavailable"
    except Exception as exc:
        return False, (
            f"{QMT_RELEASE_ACTIVATION_CHECK_FAILED_PREFIX}{type(exc).__name__}"
        )
    _qmt_receipt_detail_state = None
    return True, "ready"


def _qmt_datadir_direct_authorized(reason: str) -> bool:
    """Decide whether a peer-check state still permits local DAT importers."""

    return (
        reason in QMT_DATADIR_DIRECT_RELEASE_REASONS
        or reason.startswith(QMT_RELEASE_ACTIVATION_CHECK_FAILED_PREFIX)
    )


def _release_activation_started_at_matches(
    receipt: dict[str, object],
    current: dict[str, object],
) -> bool:
    """Bind activation evidence to one canonical Linux process start.

    Scheduler start time is captured once and is now persisted at whole-second
    precision.  Older releases could send a fractional value to a MySQL
    ``DATETIME`` column while truncating the signed receipt.  MySQL can round
    that value into the following second, so accept only that directional,
    one-second legacy representation.  The activation must have occurred at
    or after the persisted runtime start; this rejects a stale receipt when a
    host/PID identity is reused by a later process.
    """

    try:
        receipt_started = datetime.fromisoformat(
            str(receipt.get("scheduler_started_at") or "")
        )
        runtime_started = datetime.fromisoformat(
            str(current.get("started_at") or "")
        )
        activated_at = datetime.fromisoformat(
            str(receipt.get("activated_at") or "")
        )
    except (TypeError, ValueError):
        return False
    if any(
        value.microsecond != 0
        for value in (receipt_started, runtime_started, activated_at)
    ):
        return False
    if receipt_started == runtime_started:
        return activated_at >= runtime_started
    return (
        runtime_started - receipt_started == timedelta(seconds=1)
        and activated_at >= runtime_started
    )


def _attach_release_catchup_authorization(
    engine,
    rows: list[dict],
    *,
    mode: str,
    now: datetime,
) -> tuple[bool, str]:
    """Attach one host-wide active-release decision before task sorting."""

    selected = [
        row
        for row in rows
        if str(row.get("task_type") or "").strip()
        in RELEASE_DATA_CATCHUP_TASK_TYPES
    ]
    for row in selected:
        row["_release_catchup_authorized"] = False
    if not selected:
        return True, "not_applicable"
    if _release_catchup_disabled_for_deferred_database():
        return False, "governance_database_deferred"
    build_sha = _scheduler_build_commit_sha()
    if build_sha == "0" * 40:
        return False, "build_identity_unavailable"
    role = _scheduler_executor_role(mode)
    if role == "linux_standalone":
        act_key = (id(engine), build_sha)
        cached_at = _LINUX_RELEASE_ACTIVATION_CACHE.get(act_key)
        expected_root = f"/opt/ProBigA-releases/{build_sha}"
        if (
            cached_at is not None
            and (time.monotonic() - cached_at) < _LINUX_RELEASE_ACTIVATION_TTL_SECONDS
        ):
            if (
                os.name == "posix"
                and str(os.environ.get("PROBIGA_CODE_ROOT") or "").replace("\\", "/") == expected_root
            ):
                try:
                    if str(Path("/opt/ProBigA-current").resolve(strict=True)).replace("\\", "/") == expected_root:
                        for row in selected:
                            row["_release_catchup_authorized"] = True
                        return True, "ready"
                except OSError:
                    pass
            elif os.name == "nt":
                code_root = str(os.environ.get("PROBIGA_CODE_ROOT") or "").strip()
                if code_root and Path(code_root).is_dir():
                    for row in selected:
                        row["_release_catchup_authorized"] = True
                    return True, "ready"
        ready, reason = _linux_active_release_ready(build_sha)
        if ready:
            ready, reason = _publish_linux_release_activation(
                engine,
                build_sha=build_sha,
                anchor_task_id=min(int(row["id"]) for row in selected),
                activated_at=now,
            )
            if ready:
                if len(_LINUX_RELEASE_ACTIVATION_CACHE) >= 8:
                    _LINUX_RELEASE_ACTIVATION_CACHE.clear()
                _LINUX_RELEASE_ACTIVATION_CACHE[act_key] = time.monotonic()
    elif role == "qmt_windows_edge":
        ready, reason = _windows_release_activation_ready(
            engine,
            build_sha=build_sha,
        )
    else:
        ready, reason = False, "executor_role_unclassified"
    if ready:
        for row in selected:
            row["_release_catchup_authorized"] = True
    return ready, reason


def _qmt_windows_loop_activation_ready(
    engine,
    *,
    mode: str,
) -> tuple[bool, str]:
    """Read the activation hold before this loop is allowed to write anything."""

    if _scheduler_executor_role(mode) != SCHEDULER_OWNER_WINDOWS_QMT:
        return True, "not_applicable"
    build_sha = _scheduler_build_commit_sha()
    if build_sha == "0" * 40:
        return False, "build_identity_unavailable"
    if (
        os.name == "nt"
        and str(os.environ.get("PROBIGA_CO_LOCATED_WINDOWS_QMT") or "").strip() == "1"
    ):
        return _co_located_windows_qmt_ready(engine, build_sha=build_sha)
    try:
        with engine.connect() as connection:
            activation_granted, activation_detail = (
                check_qmt_edge_release_activation(
                    connection,
                    expected_build_sha=build_sha,
                )
            )
    except Exception as exc:
        return False, f"qmt_release_activation_check_failed:{type(exc).__name__}"
    if not activation_granted:
        return False, str(
            activation_detail.get("reason_code")
            or "QMT_EDGE_RELEASE_ACTIVATION_PENDING"
        )
    return True, "ready"


def _qmt_windows_dispatch_preflight(
    engine,
    *,
    mode: str,
) -> tuple[bool, str]:
    """Require activation before QMT dispatch and isolate DAT-only jobs.

    The updater starts the scheduler so its build-bound heartbeat can be used
    to create the release receipt.  During that bootstrap interval the
    scheduler may execute only the frozen cache importers.  They read QMT DAT
    files and do not require a live xtquant or BigQMT IPC connection.  Jobs
    that use an external QMT API still require the exact release receipt.
    """

    activation_granted, activation_reason = (
        _qmt_windows_loop_activation_ready(engine, mode=mode)
    )
    if activation_reason == "not_applicable":
        return True, activation_reason
    if not activation_granted:
        return False, activation_reason
    build_sha = _scheduler_build_commit_sha()
    release_ready, release_reason = _windows_release_activation_ready(
        engine,
        build_sha=build_sha,
    )
    if release_ready:
        return True, release_reason
    if _qmt_datadir_direct_authorized(release_reason):
        return True, QMT_DATADIR_DIRECT_DISPATCH_REASON
    return False, release_reason


def _qmt_windows_task_dispatch_allowed(
    task_type: object,
    *,
    authorization_reason: str,
) -> bool:
    """Apply a DAT-only authorization to the exact command contract."""

    if authorization_reason != QMT_DATADIR_DIRECT_DISPATCH_REASON:
        return True
    return str(task_type or "").strip() in QMT_DATADIR_DIRECT_TASK_TYPES


_qmt_dispatch_gate_state: tuple[bool, str] | None = None


def _log_qmt_dispatch_gate(granted: bool, reason: str) -> None:
    """Log exactly one line per dispatch-gate state change.

    The gate is re-evaluated on every poll, and the previous unconditional
    warning both buried the transition in identical lines and kept claiming a
    block after a DAT-only authorization had already unblocked the importers.
    """

    global _qmt_dispatch_gate_state
    if _qmt_dispatch_gate_state == (granted, reason):
        return
    _qmt_dispatch_gate_state = (granted, reason)
    if granted and reason == QMT_DATADIR_DIRECT_DISPATCH_REASON:
        logger.warning(
            "QMT dispatch gate: only the frozen DAT-cache importers are "
            "authorized; API-bound QMT tasks stay paused until the release "
            "receipt matches"
        )
    elif granted:
        logger.info("QMT dispatch gate: %s", reason)
    elif (
        reason.startswith(QMT_RELEASE_ACTIVATION_CHECK_FAILED_PREFIX)
        or reason.startswith(_QMT_EDGE_ACTIVATION_CHECK_FAILED_PREFIX)
    ):
        logger.error("QMT dispatch gate blocked by a failed check: %s", reason)
    else:
        logger.warning("QMT dispatch gate blocked: %s", reason)


def _notice_history_continuation_started_at(row: dict, *, now: datetime) -> datetime | None:
    """Bind productive progress to the exact run, using the executor's clock."""
    if (
        row.get("task_type") != "notice_eastmoney_historical_repair"
        or row.get("_release_terminal_status") != "failed"
        or row.get("_release_terminal_build_sha") != _scheduler_build_commit_sha()
    ):
        return None
    receipt = notice_history_repair_progress_receipt(
        row.get("_release_terminal_output"),
        return_code=row.get("_release_terminal_exit_code"),
    )
    if receipt is None or receipt["scheduler_run_uid"] != row.get("_release_terminal_run_uid"):
        return None
    started = datetime.fromisoformat(receipt["started_at"])
    finished = datetime.fromisoformat(receipt["finished_at"])
    # The database records NOW() on a different host. Its wall clock cannot
    # bound the subprocess receipt. The inherited execution UID binds identity;
    # receipt timestamps and this scheduler's now share the executor clock.
    if started <= finished <= now:
        return started
    return None


def _release_build_catchup_allowed(row: dict, *, now: datetime) -> bool:
    """Return whether this host should replay an exact task for the new build."""

    if _release_catchup_disabled_for_deferred_database():
        return False
    task_type = str(row.get("task_type") or "").strip()
    if (
        task_type not in RELEASE_DATA_CATCHUP_TASK_TYPES
        or row.get("_release_history_available") is not True
        or row.get("_release_catchup_authorized") is not True
        or (
            row.get("_release_expected_target_required") is True
            and row.get("_release_expected_target_available") is not True
        )
    ):
        return False
    current = now
    if current.tzinfo is not None:
        current = current.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
    if task_type in RELEASE_CATCHUP_RUN_DATE_SNAPSHOT_TASK_TYPES:
        window_open = row.get("_release_current_snapshot_window_open")
        if window_open is False:
            return False
        if window_open is None:
            if task_type == "qmt_index_current" and _should_skip_outside_intraday_window(
                row, current,
            ):
                return False
            ready_time = RELEASE_CATCHUP_CURRENT_SNAPSHOT_READY_TIMES.get(task_type)
            if ready_time is None or current.time() < ready_time:
                return False
    if task_type == "eastmoney_concept_current":
        expected_target = str(row.get("_release_expected_target_date") or "")[:10]
        if expected_target and expected_target < current.date().isoformat():
            return False
    if task_type in (ANALYSIS_DAILY_EVIDENCE_TASK_TYPES | {"analysis_fast"}):
        expected_target = str(
            row.get("_release_expected_target_date") or ""
        )[:10]
        target_is_prior_session = False
        try:
            target_is_prior_session = (
                date.fromisoformat(expected_target) < current.date()
            )
        except ValueError:
            target_is_prior_session = False
        if (
            not target_is_prior_session
            and current.time() < release_catchup_closed_ready_time(task_type)
        ):
            return False
    build_sha = _scheduler_build_commit_sha()
    if not re.fullmatch(r"[0-9a-f]{40}", build_sha) or build_sha == "0" * 40:
        return False
    if _release_history_evidence_valid(row, build_sha):
        return False
    terminal_build = str(row.get("_release_terminal_build_sha") or "").lower()
    terminal_status = str(row.get("_release_terminal_status") or "").lower()
    if terminal_build != build_sha or not terminal_status:
        return True
    # A terminal success with invalid evidence is not a failed attempt that
    # needs backoff.  This includes the deliberate 18:00 target rollover: run
    # the new closed session immediately instead of waiting behind the old
    # target's otherwise successful receipt.
    if terminal_status == "success":
        return True
    continuation_start = _notice_history_continuation_started_at(row, now=now)
    if continuation_start is not None:
        # Productive, bounded shards continue at their configured start-to-start
        # interval. Real failures retain the finish-to-retry backoff below.
        interval_minutes = max(5, int(row.get("interval_minutes") or 5))
        return (now - continuation_start).total_seconds() >= interval_minutes * 60
    if terminal_status == "blocked":
        terminal_output = str(row.get("_release_terminal_output") or "")
        retryable_block = (
            terminal_output.lstrip().startswith("DATA_BLOCKED:")
            or _retryable_blocked_output(terminal_output)
        )
        explicitly_terminal = any(
            payload.get("retryable") is False
            for payload in _iter_scheduler_output_payloads(terminal_output)
        )
        if explicitly_terminal and not retryable_block:
            # Explicit policy blocks and lawful no-data receipts are terminal.
            # Older blocked history rows predate the retryable field, so keep
            # their bounded retry behavior instead of stranding a release.
            if task_type == "analysis_fast":
                targets = _scheduler_output_target_dates(terminal_output)
                return len(targets) == 1 and next(iter(targets)) < expected_target
            return False
    retry_reference = _coerce_datetime(
        row.get("_release_terminal_finished_at")
        or row.get("_release_terminal_run_at")
    )
    if retry_reference is None:
        return True
    retry_minutes = (
        RELEASE_CATCHUP_BLOCKED_RETRY_INTERVAL_MINUTES
        if terminal_status == "blocked"
        else RELEASE_CATCHUP_RETRY_INTERVAL_MINUTES
    )
    return (now - retry_reference).total_seconds() >= retry_minutes * 60


def _release_build_catchup_pending(row: dict) -> bool:
    """Fail closed while a release task lacks exact-build success evidence.

    Authorization/history outages must not turn ``release_catchup_due`` false
    and accidentally let the same row run through its ordinary cron path.
    """

    if _release_catchup_disabled_for_deferred_database():
        return False
    if (
        str(row.get("task_type") or "").strip()
        not in RELEASE_DATA_CATCHUP_TASK_TYPES
    ):
        return False
    build_sha = _scheduler_build_commit_sha()
    if not re.fullmatch(r"[0-9a-f]{40}", build_sha) or build_sha == "0" * 40:
        return True
    return not _release_history_evidence_valid(row, build_sha)


def _release_catchup_disabled_for_deferred_database() -> bool:
    """Disable build replay while a release intentionally defers DB cutover.

    DEFERRED_DB has no release request or activation receipt by design.  Its
    writer fences remain enforced elsewhere; ordinary non-governance data jobs
    must keep their normal interval/cron behavior instead of waiting forever
    for release evidence that this deployment mode cannot create.
    """

    try:
        return strategy_governance_database_deferred()
    except StrategyGovernanceModeError:
        # Preserve the existing fail-closed release behavior for an invalid
        # mode.  Only the exact, explicitly configured DEFERRED_DB mode opts
        # out of release replay.
        return False


def _release_catchup_dependencies_ready(
    row: dict,
    rows: list[dict],
    *,
    engine=None,
    now: datetime | None = None,
) -> tuple[bool, str]:
    """Require validated upstream data or runtime identities before replay."""

    task_type = str(row.get("task_type") or "").strip()
    dependencies = RELEASE_DATA_CATCHUP_DEPENDENCIES.get(task_type, ())
    if not dependencies:
        return True, "not_applicable"
    grouped: dict[str, list[dict]] = {}
    for candidate in rows:
        grouped.setdefault(
            str(candidate.get("task_type") or "").strip(), []
        ).append(candidate)
    if task_type == "target_turnover_snapshot":
        # Turnover freezes the exact persisted daily rows for its target.
        # The Windows publisher's repository revision is not an input.
        if len(grouped.get("qmt_stock_daily_canonical", ())) != 1:
            return False, "qmt_stock_daily_canonical:missing_or_duplicate"
        target = str(row.get("_scheduler_target_trade_date") or "")
        if not target or target != row.get("_release_expected_target_date"):
            return False, "qmt_stock_daily_canonical:target_date_mismatch"
        if engine is None:
            return False, "qmt_stock_daily_canonical:database_unavailable"
        from server.common.qmt_datadir_daily_coverage import load_daily_manifest

        try:
            manifest = load_daily_manifest(
                engine, target, decision_known_at=now or _now_shanghai_naive(),
            )
        except Exception as exc:
            return False, f"qmt_stock_daily_canonical:{type(exc).__name__}"
        if manifest is None:
            return False, "qmt_stock_daily_canonical:exact_target_manifest_unavailable"
        return True, "ready"
    build_sha = _scheduler_build_commit_sha()
    component_build_shas = None
    finance_history = None
    downstream_target = str(
        row.get("_release_expected_target_date") or ""
    ).strip()
    if engine is not None:
        try:
            with engine.connect() as connection:
                component_build_shas = _dependency_component_build_shas(
                    connection, dependencies, local_build_sha=build_sha,
                )
                finance_rows = grouped.get("stock_finance", [])
                if "stock_finance" in dependencies and len(finance_rows) == 1:
                    upstream = finance_rows[0]
                    if (
                        downstream_target != upstream.get("_release_expected_target_date")
                        or not _release_history_evidence_valid(upstream, component_build_shas["linux"])
                    ):
                        finance_history = _load_completed_stock_finance_history(
                            connection, target=downstream_target,
                            current_linux_build_sha=component_build_shas["linux"],
                            decision_at=now or _now_shanghai_naive(),
                        )
                        if finance_history and finance_history["task_id"] != upstream.get("id"):
                            finance_history = None
        except Exception as exc:
            return False, f"dependency_build_identity_unavailable:{type(exc).__name__}"
    for dependency in dependencies:
        matches = grouped.get(dependency, [])
        if len(matches) != 1:
            return False, f"{dependency}:missing_or_duplicate"
        upstream = matches[0]
        if dependency == "stock_finance" and finance_history is not None:
            continue
        if (
            dependency == "qmt_announcement_pit"
            and row.get("_certified_initial_announcement_history") is not None
            and downstream_target == row.get("_scheduler_target_trade_date")
        ):
            continue
        if not _release_history_evidence_valid(upstream, _task_component_build_sha(
            dependency, build_sha, component_build_shas=component_build_shas,
        )):
            return False, f"{dependency}:exact_build_not_ready"
        if (
            task_type
            in (ANALYSIS_DAILY_EVIDENCE_TASK_TYPES | {"analysis_fast"})
            and upstream.get("_release_expected_target_required") is True
        ):
            upstream_target = str(
                upstream.get("_release_expected_target_date") or ""
            ).strip()
            if (
                not downstream_target
                or upstream_target != downstream_target
            ):
                return False, f"{dependency}:target_date_mismatch"
    return True, "ready"


def release_analysis_recovery_readiness(
    engine,
    target_trade_date: str,
) -> tuple[bool, str, dict[str, object]]:
    """Prove exact-date local inputs before recovering analysis publication.

    A repository-only release does not invalidate an already durable market
    session.  The scheduled dependency DAG normally replays its QMT upstreams
    under the new build, which is both unnecessary and impossible when the
    QMT edge is unavailable.  This narrow recovery gate admits the analysis
    publisher only when the authoritative closed date and every required local
    dataset are already present and independently countable.
    """

    target = str(target_trade_date or "").strip()
    try:
        if date.fromisoformat(target).isoformat() != target:
            raise ValueError
        current = datetime.now(PRODUCTION_TIMEZONE)
        authoritative = authoritative_closed_trade_date(engine, now=current)
    except (TypeError, ValueError) as exc:
        return False, "invalid_target_trade_date", {"target_trade_date": target}
    if authoritative != target:
        return False, "target_differs_from_authoritative_closed_session", {
            "target_trade_date": target,
            "authoritative_trade_date": authoritative,
        }
    try:
        with engine.connect() as connection:
            counts = {
                "kline": int(connection.execute(text(
                    "SELECT COUNT(*) FROM sm_stock_kline "
                    "WHERE trade_date=:target AND k_type=1 AND adjust_type=0"
                ), {"target": target}).scalar() or 0),
                "capital_flow": int(connection.execute(text(
                    "SELECT COUNT(*) FROM sm_stock_capital_flow_daily "
                    "WHERE trade_date=:target"
                ), {"target": target}).scalar() or 0),
                "snapshot": int(connection.execute(text(
                    "SELECT COUNT(*) FROM sm_stock_snapshot "
                    "WHERE trade_date=:target"
                ), {"target": target}).scalar() or 0),
            }
    except Exception as exc:
        return False, f"readiness_query_failed:{type(exc).__name__}", {
            "target_trade_date": target,
        }
    minimum_rows = 5000
    failed = sorted(name for name, count in counts.items() if count < minimum_rows)
    evidence = {
        "target_trade_date": target,
        "minimum_rows": minimum_rows,
        **counts,
    }
    if failed:
        return False, "dataset_below_minimum:" + ",".join(failed), evidence
    return True, "ready", evidence


RELEASE_ANALYSIS_RECOVERY_REQUEST_SCHEMA = (
    "probiga.release-analysis-recovery-request.v2"
)
RELEASE_ANALYSIS_RECOVERY_MODES = frozenset({"formal", "research"})


def _release_analysis_recovery_request_path() -> Path:
    root = Path(
        os.environ.get("PROBIGA_JOB_LOG_ROOT")
        or "/var/lib/probiga/jobs"
    )
    return root / "release-analysis-recovery-request.json"


def _release_analysis_recovery_status_path() -> Path:
    path = _release_analysis_recovery_request_path()
    return path.with_name(path.name + ".status.json")


def _enforce_exact_analysis_inputs(child_env: dict[str, str]) -> None:
    """Keep scheduler-owned formal analysis on complete PIT inputs."""

    child_env.pop("PROBIGA_ANALYSIS_ALLOW_DEGRADED_INPUTS", None)


def _write_release_analysis_recovery_status(
    request_id: str,
    status: str,
    reason: str,
) -> None:
    path = _release_analysis_recovery_status_path()
    payload = json.dumps({
        "schema": "probiga.release-analysis-recovery-status.v1",
        "request_id": request_id,
        "status": status,
        "reason": reason,
        "updated_at": _now_shanghai_naive().isoformat(
            sep=" ",
            timespec="seconds",
        ),
    }, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    temporary = path.with_name(f".{path.name}.tmp")
    descriptor = os.open(
        temporary,
        os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
        0o600,
    )
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def read_release_analysis_recovery_status() -> dict[str, object]:
    path = _release_analysis_recovery_status_path()
    try:
        raw = path.read_bytes()
        if len(raw) > 4096:
            raise ValueError("status file is too large")
        value = json.loads(raw)
    except FileNotFoundError:
        return {"status": "NOT_OBSERVED"}
    except (OSError, ValueError, json.JSONDecodeError):
        return {"status": "INVALID"}
    return value if isinstance(value, dict) else {"status": "INVALID"}


def request_release_analysis_recovery(
    engine,
    target_trade_date: str,
    mode: str = "formal",
) -> dict[str, object]:
    """Persist one scheduler-owned analysis recovery request."""

    normalized_mode = str(mode or "").strip().lower()
    if normalized_mode not in RELEASE_ANALYSIS_RECOVERY_MODES:
        raise RuntimeError("release analysis recovery mode is invalid")
    ready, reason, evidence = release_analysis_recovery_readiness(
        engine,
        target_trade_date,
    )
    if not ready:
        raise RuntimeError(f"release analysis recovery is not ready: {reason}")
    build_sha = _scheduler_build_commit_sha()
    if re.fullmatch(r"[0-9a-f]{40}", build_sha) is None or build_sha == "0" * 40:
        raise RuntimeError("release analysis recovery build identity is invalid")
    request = {
        "schema": RELEASE_ANALYSIS_RECOVERY_REQUEST_SCHEMA,
        "request_id": uuid.uuid4().hex,
        "build_sha": build_sha,
        "target_trade_date": target_trade_date,
        "mode": normalized_mode,
        "requested_at": _now_shanghai_naive().isoformat(
            sep=" ",
            timespec="seconds",
        ),
    }
    path = _release_analysis_recovery_request_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{request['request_id']}.tmp")
    encoded = json.dumps(
        request,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    descriptor = os.open(
        temporary,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL,
        0o600,
    )
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        if os.name == "posix":
            directory_fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    return {**request, "readiness": evidence}


def _attach_release_analysis_recovery_request(
    engine,
    rows: list[dict],
    *,
    now: datetime,
) -> dict[str, object] | None:
    path = _release_analysis_recovery_request_path()
    request_id = ""

    def reject(reason: str) -> None:
        if request_id:
            _write_release_analysis_recovery_status(
                request_id,
                "BLOCKED",
                reason,
            )
        logger.error("Release analysis recovery request is blocked: %s", reason)

    try:
        info = path.lstat()
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or (
                os.name == "posix"
                and stat.S_IMODE(info.st_mode) != 0o600
            )
        ):
            raise RuntimeError("release recovery request file metadata differs")
        raw = path.read_bytes()
        if len(raw) > 4096:
            raise RuntimeError("release recovery request is too large")
        request = json.loads(raw)
    except FileNotFoundError:
        return None
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        reject(f"request_invalid:{type(exc).__name__}")
        return None
    if not isinstance(request, dict):
        reject("request_identity_differs")
        return None
    request_id = str(request.get("request_id") or "")
    expected_fields = {
        "schema",
        "request_id",
        "build_sha",
        "target_trade_date",
        "mode",
        "requested_at",
    }
    if (
        not isinstance(request, dict)
        or set(request) != expected_fields
        or request.get("schema") != RELEASE_ANALYSIS_RECOVERY_REQUEST_SCHEMA
        or re.fullmatch(r"[0-9a-f]{32}", str(request.get("request_id") or ""))
        is None
        or str(request.get("build_sha") or "") != _scheduler_build_commit_sha()
        or str(request.get("mode") or "") not in RELEASE_ANALYSIS_RECOVERY_MODES
    ):
        reject("request_identity_differs")
        return None
    target = str(request.get("target_trade_date") or "").strip()
    ready, reason, _ = release_analysis_recovery_readiness(engine, target)
    if not ready:
        reject(f"readiness:{reason}")
        return None
    matches = [
        row for row in rows
        if str(row.get("task_type") or "").strip() == "analysis_fast"
    ]
    if (
        len(matches) != 1
        or int(matches[0].get("enabled") or 0) != 1
        or str(matches[0].get("script_path") or "").replace("\\", "/")
        != "tools/run_ai_recommendation_premarket.py"
        or re.fullmatch(
            r"^--top-n\s+(?:[5-9]|[1-7]\d|80)\s+--min-score\s+62(?:\.0)?\s+--json$",
            str(matches[0].get("script_args") or "").strip(),
        ) is None
    ):
        reject("analysis_task_registration_differs")
        return None
    row = matches[0]
    row.update({
        "_trigger_source": "release_catchup",
        "_scheduler_target_available": True,
        "_scheduler_target_trade_date": target,
        "_release_analysis_recovery_requested": True,
        "_release_analysis_recovery_request_id": str(request["request_id"]),
        "_release_analysis_research_mode": (
            str(request["mode"]) == "research"
        ),
    })
    _write_release_analysis_recovery_status(
        request_id,
        "ATTACHED",
        "ready_for_scheduler_dispatch",
    )
    return request


def finish_release_analysis_recovery_request(request_id: str) -> None:
    path = _release_analysis_recovery_request_path()
    try:
        request = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, json.JSONDecodeError):
        return
    if str(request.get("request_id") or "") == request_id:
        _write_release_analysis_recovery_status(
            request_id,
            "DISPATCHED",
            "scheduler_worker_started",
        )
        try:
            path.unlink()
        except FileNotFoundError:
            pass


def _parse_hhmm(value: str) -> int | None:
    try:
        hour, minute = str(value or "").strip().split(":")
        hour_i = int(hour)
        minute_i = int(minute)
    except (TypeError, ValueError):
        return None
    if not (0 <= hour_i <= 23 and 0 <= minute_i <= 59):
        return None
    return hour_i * 60 + minute_i


def _ordinary_cron_required_after_early_release(
    row: dict,
    *,
    now: datetime,
    cron_time: str,
) -> bool:
    """Do not let a pre-cron success replace today's scheduled run.

    Release catch-up proves that the new build can publish the data available
    at deployment time.  For close-derived and continuously disclosed feeds,
    a successful replay before the task's ordinary wall-clock deadline is not
    proof that the later daily source window was captured.

    A research-pool run may also be submitted early so the page has a verified
    observation pool before the open.  That early success must not consume the
    ordinary 22:10 computation after the close.
    """

    task_type = str(row.get("task_type") or "").strip()
    cron_min = _parse_hhmm(cron_time)
    if task_type == "trading_v3_research_pool":
        last_triggered = _coerce_datetime(row.get("last_triggered_at"))
        if (
            str(row.get("last_run_status") or "").strip().lower()
            != "success"
            or cron_min is None
            or last_triggered is None
            or last_triggered.date() != now.date()
        ):
            return False
        current_min = now.hour * 60 + now.minute
        triggered_min = last_triggered.hour * 60 + last_triggered.minute
        return current_min >= cron_min and triggered_min < cron_min

    if (
        task_type not in RELEASE_DATA_CATCHUP_TASK_TYPES
        or str(row.get("_release_terminal_trigger_source") or "").strip()
        != "release_catchup"
        or str(row.get("_release_terminal_status") or "").strip().lower()
        != "success"
    ):
        return False
    release_run_at = _coerce_datetime(row.get("_release_terminal_run_at"))
    if (
        cron_min is None
        or release_run_at is None
        or release_run_at.date() != now.date()
    ):
        return False
    release_min = release_run_at.hour * 60 + release_run_at.minute
    return release_min < cron_min


def _cron_catchup_allowed(*, now: datetime, cron_time: str, startup_time: datetime) -> bool:
    if CRON_CATCHUP_WINDOW_SECONDS <= 0:
        return False
    cron_min = _parse_hhmm(cron_time)
    if cron_min is None:
        return False
    current_min = now.hour * 60 + now.minute
    missed_seconds = (current_min - cron_min) * 60
    startup_age_seconds = (now - startup_time).total_seconds()
    return 0 < missed_seconds <= CRON_CATCHUP_WINDOW_SECONDS and startup_age_seconds <= CRON_CATCHUP_WINDOW_SECONDS


def _qmt_daily_finality_recovery_allowed(row: dict, *, now: datetime) -> bool:
    """Reopen only a proven early capture for the attached closed session."""
    if (
        row.get("_qmt_daily_finality_recovery_due") is not True
        or row.get("_scheduler_target_available") is not True
        or str(row.get("task_type") or "").strip() != "qmt_stock_daily_canonical"
        or str(row.get("last_run_status") or "").strip().lower() != "success"
    ):
        return False
    target = _row_recovery_target(row, now=now)
    if (
        not 0 <= (now.date() - target).days <= DAILY_RESULT_RECOVERY_MAX_AGE_DAYS
        or not _row_matches_target_trade_date(row, target.isoformat())
    ):
        return False
    last_triggered = _coerce_datetime(row.get("last_triggered_at"))
    cron_min = _parse_hhmm(str(row.get("cron_time") or "15:45"))
    if cron_min is None or (last_triggered is not None and last_triggered > now):
        return False
    ready_time = max(
        QMT_DAILY_CAPTURE_READY_TIME,
        datetime_time(cron_min // 60, cron_min % 60),
    )
    return now >= datetime.combine(target, ready_time)


def _frozen_scheduler_window_open(task_type: str, now: datetime) -> bool:
    cutoff = STRATEGY_POOL_PREMARKET_REVISION_TIME
    start, end = {
        PREMARKET_ANNOUNCEMENT_TASK_TYPE: (datetime_time.fromisoformat(PREMARKET_ANNOUNCEMENT_SOURCE_TIME), cutoff),
        PREMARKET_EXTERNAL_TASK_TYPE: (PREMARKET_EXTERNAL_CAPTURE_TIME, cutoff),
        PREMARKET_POOL_TASK: (cutoff, STRATEGY_POOL_PREMARKET_PUBLICATION_DEADLINE),
    }[task_type]
    return start <= now.time() < end


def _ordinary_cron_required_after_repair(row: dict, *, now: datetime) -> bool:
    """A scoped manual repair cannot satisfy the ordinary daily publication."""
    task_type = str(row.get("task_type") or "").strip()
    if task_type not in {"market_overview_daily", "free_index_daily_canonical"} or _task_status_is_retryable(row):
        return False  # The usual backoff still applies to failed attempts.
    output = row.get("last_run_output")
    if task_type == "market_overview_daily":
        from server.common.market_close_ladder import CAPTURE_SCHEMA

        return any(payload.get("schema") == CAPTURE_SCHEMA
                   for payload in _iter_scheduler_output_payloads(output))
    if task_type == "free_index_daily_canonical":
        from server.common.index_daily_publication import FREE_INDEX_RESULT_SCHEMA, PUBLIC_INDEX_DAILY_CODES

        prior_targets = _scheduler_output_target_dates(output)
        target = _row_recovery_target(row, now=now).isoformat()
        if prior_targets and max(prior_targets) < target:
            return True
        return any(
            payload.get("schema") == FREE_INDEX_RESULT_SCHEMA
            and str(payload.get("target_date") or target) == target
            and isinstance(payload.get("requested_codes"), list)
            and all(isinstance(code, str) for code in payload["requested_codes"])
            and set(payload["requested_codes"]) < set(PUBLIC_INDEX_DAILY_CODES)
            for payload in _iter_scheduler_output_payloads(output)
        )
    return False


def _critical_cron_catchup_allowed(row: dict, *, now: datetime, cron_time: str) -> bool:
    task_type = str(row.get("task_type") or "").strip()
    if task_type in _FROZEN_SCHEDULED_TASK_TYPES and not _frozen_scheduler_window_open(task_type, now):
        return False
    if task_type == "analysis_premarket_external" and not datetime_time(9, 8) <= now.time() < datetime_time(9, 30):
        return False
    if (
        task_type == RESEARCH_POOL_TASK_TYPE
        and row.get("_research_pool_target_complete") is True
    ):
        return False
    if task_type not in CRITICAL_CRON_CATCHUP_TASK_TYPES:
        return False
    catchup_window = CRITICAL_CRON_CATCHUP_WINDOWS_SECONDS.get(
        task_type,
        (
        RECOMMENDATION_CRON_CATCHUP_WINDOW_SECONDS
        if task_type in {"analysis_fast", "sim_trade_signal_prepare"}
        else PREMARKET_RECOMMENDATION_CATCHUP_WINDOW_SECONDS
        if task_type == "analysis_premarket_external"
        else CRITICAL_CRON_CATCHUP_WINDOW_SECONDS
        ),
    )
    if catchup_window <= 0:
        return False
    cron_min = _parse_hhmm(cron_time)
    if cron_min is None:
        return False
    if _qmt_daily_finality_recovery_allowed(row, now=now):
        return True
    scheduled_at = now.replace(
        hour=cron_min // 60,
        minute=cron_min % 60,
        second=0,
        microsecond=0,
    )
    if _prior_target_recovery_allowed(row, now=now):
        scheduled_at = datetime.combine(_row_recovery_target(row, now=now), scheduled_at.time())
    if scheduled_at > now:
        if task_type not in CROSS_MIDNIGHT_CRITICAL_CRON_TASK_TYPES:
            return False
        scheduled_at -= timedelta(days=1)
    last_triggered = _coerce_datetime(row.get("last_triggered_at"))
    early_release_needs_ordinary = _ordinary_cron_required_after_early_release(
        row,
        now=now,
        cron_time=cron_time,
    )
    triggered_for_occurrence = bool(
        last_triggered
        and (
            (
                last_triggered.date() == now.date()
                and (
                    last_triggered >= scheduled_at
                    or task_type not in (
                        PRIOR_SESSION_PUBLIC_MINUTE_TASK_TYPES
                        | CROSS_MIDNIGHT_CRITICAL_CRON_TASK_TYPES
                    )
                )
            )
            or (
                task_type in CROSS_MIDNIGHT_CRITICAL_CRON_TASK_TYPES
                and scheduled_at.date() < now.date()
                and last_triggered >= scheduled_at
            )
        )
    )
    if row.get("_dependency_recovery_due") is True:
        # A same-day success only consumes the inputs available to that run.
        # New exact-target upstream completion must reach this gate before
        # terminal/backoff suppression, just as it does in `_cron_due`.
        last_triggered = _coerce_datetime(row.get("last_triggered_at"))
        if last_triggered is None:
            return True
        dependency_latest = _coerce_datetime(
            row.get("_dependency_latest_at")
        )
        attempted_current_inputs = (
            dependency_latest is not None
            and last_triggered >= dependency_latest
            and _row_matches_target_trade_date(
                row,
                str(row.get("_scheduler_target_trade_date") or ""),
            )
        )
        if attempted_current_inputs and not _task_status_is_retryable(row):
            return False
        if not attempted_current_inputs:
            return True
        retry_at = _cron_retry_reference(
            row,
            fallback=last_triggered or now,
        )
        return (
            now - retry_at
        ).total_seconds() >= CRON_RETRY_INTERVAL_MINUTES * 60
    if (
        triggered_for_occurrence
        and not early_release_needs_ordinary
        and not _ordinary_cron_required_after_repair(row, now=now)
        and not _bound_daily_target_has_changed(row)
    ):
        if not _task_status_is_retryable(row):
            return False
        retry_at = _cron_retry_reference(row, fallback=last_triggered)
        if (
            now - retry_at
        ).total_seconds() < CRON_RETRY_INTERVAL_MINUTES * 60:
            return False
    if _prior_target_recovery_allowed(row, now=now):
        last_triggered = _coerce_datetime(row.get("last_triggered_at"))
        if last_triggered and _row_matches_target_trade_date(
            row,
            str(row.get("_scheduler_target_trade_date") or ""),
        ):
            if not _task_status_is_retryable(row):
                return False
            retry_at = _cron_retry_reference(row, fallback=last_triggered)
            if (
                now - retry_at
            ).total_seconds() < CRON_RETRY_INTERVAL_MINUTES * 60:
                return False
        return True
    missed_seconds = (now - scheduled_at).total_seconds()
    return 0 < missed_seconds <= catchup_window


def _cron_retry_reference(row: dict, *, fallback: datetime) -> datetime:
    """Approximate completion time from persisted start plus duration."""
    started_at = _coerce_datetime(row.get("last_run_at")) or fallback
    try:
        duration_seconds = max(0, int(row.get("last_run_duration") or 0))
    except (TypeError, ValueError):
        duration_seconds = 0
    return started_at + timedelta(seconds=duration_seconds)


def _overdue_cron_allowed(
    row: dict,
    *,
    now: datetime,
    cron_time: str,
    startup_time: datetime,
) -> bool:
    """Allow bounded restart catch-up instead of replaying the whole day."""
    if now.strftime("%H:%M") == cron_time:
        return True
    return _cron_catchup_allowed(
        now=now,
        cron_time=cron_time,
        startup_time=startup_time,
    ) or _critical_cron_catchup_allowed(row, now=now, cron_time=cron_time)


def _cron_due(row: dict, *, now: datetime) -> bool:
    """Return whether a daily cron task is due, including missed runs.

    Cron jobs are persisted by date rather than by the scheduler process uptime.
    This lets a restart at 10:00 still run a missed 08:30 job once, while failed
    or timed-out jobs can be retried later the same day.
    """
    if row.get("_research_pool_target_complete") is True:
        return False
    task_type = str(row.get("task_type") or "").strip()
    if task_type in _FROZEN_SCHEDULED_TASK_TYPES and not _frozen_scheduler_window_open(task_type, now):
        return False
    if task_type == "analysis_premarket_external" and not datetime_time(9, 8) <= now.time() < datetime_time(9, 30):
        return False
    cron_min = _parse_hhmm(str(row.get("cron_time") or "17:10"))
    if cron_min is None:
        return False
    target = _row_recovery_target(row, now=now)
    prior_target_recovery = _prior_target_recovery_allowed(row, now=now)
    current_min = now.hour * 60 + now.minute
    if current_min < cron_min and not prior_target_recovery:
        return _critical_cron_catchup_allowed(
            row,
            now=now,
            cron_time=str(row.get("cron_time") or "17:10"),
        )

    last_triggered = _coerce_datetime(row.get("last_triggered_at"))
    if last_triggered and last_triggered.date() > now.date():
        return False
    if _qmt_daily_finality_recovery_allowed(row, now=now):
        return True
    if row.get("_dependency_recovery_due") is True:
        dependency_latest = _coerce_datetime(
            row.get("_dependency_latest_at")
        )
        attempted_current_inputs = (
            last_triggered is not None
            and dependency_latest is not None
            and last_triggered >= dependency_latest
            and _row_matches_target_trade_date(row, target.isoformat())
        )
        if not attempted_current_inputs:
            return True
        if not _task_status_is_retryable(row):
            return False
        retry_at = _cron_retry_reference(row, fallback=last_triggered)
        return (
            now - retry_at
        ).total_seconds() >= CRON_RETRY_INTERVAL_MINUTES * 60
    if (
        task_type in PRIOR_SESSION_PUBLIC_MINUTE_TASK_TYPES
        and not prior_target_recovery
        and last_triggered
        and last_triggered.date() == now.date()
        and last_triggered.time() < datetime_time(
            cron_min // 60,
            cron_min % 60,
        )
    ):
        # An early recovery for an older target does not satisfy the later
        # ordinary cron occurrence.
        return True
    if prior_target_recovery:
        if not last_triggered:
            return True
        if not _row_matches_target_trade_date(row, target.isoformat()) and (
            last_triggered.date() < now.date()
            or _bound_daily_target_has_changed(row)
        ):
            return True
        # A recovery failure may have no dated receipt. An attempt logged
        # today is still an attempt, not an invitation to hot-loop.
        if not _task_status_is_retryable(row):
            return False
        retry_at = _cron_retry_reference(row, fallback=last_triggered)
        return (
            now - retry_at
        ).total_seconds() >= CRON_RETRY_INTERVAL_MINUTES * 60
    if not last_triggered or last_triggered.date() < now.date():
        return True

    if _ordinary_cron_required_after_repair(row, now=now):
        return True

    if (task_type in CROSS_MIDNIGHT_CRITICAL_CRON_TASK_TYPES
            and last_triggered < datetime.combine(
                now.date(), datetime_time(cron_min // 60, cron_min % 60))):
        # A morning recovery belongs to yesterday's occurrence, not tonight's.
        return True

    if _bound_daily_target_has_changed(row):
        return True

    if _ordinary_cron_required_after_early_release(
        row,
        now=now,
        cron_time=str(row.get("cron_time") or "17:10"),
    ):
        return True

    if not _task_status_is_retryable(row):
        return False
    retry_at = _cron_retry_reference(row, fallback=last_triggered)
    return (now - retry_at).total_seconds() >= CRON_RETRY_INTERVAL_MINUTES * 60


def _intraday_window_minutes() -> tuple[int, int]:
    start = _parse_hhmm(os.environ.get("SCHEDULER_INTRADAY_START", "09:15")) or (9 * 60 + 15)
    end = _parse_hhmm(os.environ.get("SCHEDULER_INTRADAY_END", "15:10")) or (15 * 60 + 10)
    return start, end


def _should_skip_outside_intraday_window(row: dict, now: datetime) -> bool:
    task_type = str(row.get("task_type") or "").strip()
    script_path = str(row.get("script_path") or "").replace("\\", "/").strip()
    # One script can serve both intraday incremental and post-close full-market
    # tasks (notably crawl_minute_kline.py).  An explicit task type is therefore
    # authoritative; use the path only for legacy rows without a task type.
    is_intraday = task_type in INTRADAY_WINDOW_TASK_TYPES or (
        not task_type and script_path in INTRADAY_WINDOW_PATH_PARTS
    )
    if not is_intraday:
        return False
    start, end = _intraday_window_minutes()
    if task_type in ALERT_LANE_TASK_TYPES:
        configured_start = _parse_hhmm(str(row.get("cron_time") or ""))
        if configured_start is not None:
            start = max(start, configured_start)
    current = now.hour * 60 + now.minute
    return current < start or current > end


def _contract_path_matches(row: dict, contract: dict) -> bool:
    script_path = str(row.get("script_path") or "").strip().replace("\\", "/")
    # Some ownership-only callers intentionally select task_type without the
    # payload.  A present path, however, must match the frozen identity.
    if script_path and script_path != str(contract["script_path"]):
        return False
    # Ownership-only callers omit payload fields.  A persisted scheduler row
    # includes them, so any present argument string must match exactly; a
    # drifted row may not inherit the provider identity from task_type alone.
    if "script_args" in contract and "script_args" in row:
        script_args = str(row.get("script_args") or "").strip()
        if script_args != str(contract.get("script_args") or "").strip():
            return False
    return True


def scheduler_task_host_owner(row: dict) -> str:
    """Resolve one exact executor or return ``unavailable`` fail-closed."""

    task_type = str(row.get("task_type") or "").strip()
    script_path = str(row.get("script_path") or "").strip().replace("\\", "/")
    group_name = str(row.get("group_name") or "").strip().casefold()
    if not task_type:
        return SCHEDULER_OWNER_UNAVAILABLE
    if task_type in WINDOWS_QMT_EDGE_TASK_TYPES:
        contract = WINDOWS_QMT_EDGE_TASKS_BY_TYPE[task_type]
        return (
            SCHEDULER_OWNER_WINDOWS_QMT
            if _contract_path_matches(row, contract)
            else SCHEDULER_OWNER_UNAVAILABLE
        )
    if task_type in LINUX_QMT_TASK_TYPES:
        contract = LINUX_QMT_TASKS_BY_TYPE[task_type]
        return (
            SCHEDULER_OWNER_LINUX
            if _contract_path_matches(row, contract)
            else SCHEDULER_OWNER_UNAVAILABLE
        )
    if task_type in LINUX_PROVIDER_TASK_TYPES:
        contract = LINUX_PROVIDER_TASKS_BY_TYPE[task_type]
        return (
            SCHEDULER_OWNER_LINUX
            if _contract_path_matches(row, contract)
            else SCHEDULER_OWNER_UNAVAILABLE
        )
    if task_type in WINDOWS_NON_QMT_EGRESS_TASK_TYPES:
        contract = WINDOWS_NON_QMT_EGRESS_TASKS_BY_TYPE[task_type]
        return (
            SCHEDULER_OWNER_WINDOWS_EGRESS
            if _contract_path_matches(row, contract)
            else SCHEDULER_OWNER_UNAVAILABLE
        )
    # The legacy crawler path is quarantined for generic/aliased rows.  The
    # two explicitly named intraday public-source jobs retain their Linux
    # ownership; their task types, arguments and post-run validators are
    # independent of the canonical QMT close publishers.
    if is_retired_provider_task(row):
        return SCHEDULER_OWNER_UNAVAILABLE
    if (
        task_type.startswith("qmt_")
        or "qmt" in group_name
        or "qmt" in script_path.casefold()
        or script_path in WINDOWS_QMT_BRIDGE_SCRIPT_PATHS
    ):
        return SCHEDULER_OWNER_UNAVAILABLE
    return SCHEDULER_OWNER_LINUX


def _is_windows_qmt_bridge_task(row: dict) -> bool:
    return scheduler_task_host_owner(row) in {
        SCHEDULER_OWNER_WINDOWS_QMT,
        SCHEDULER_OWNER_WINDOWS_EGRESS,
    }


def _should_delegate_to_windows_qmt_bridge(
    row: dict,
    *,
    platform_name: str | None = None,
) -> bool:
    current_platform = platform_name or os.name
    return current_platform == "posix" and _is_windows_qmt_bridge_task(row)


def _should_skip_task_for_host(
    row: dict,
    *,
    platform_name: str | None = None,
) -> bool:
    """Run only tasks bound to this host; ambiguous identities never run."""

    owner = scheduler_task_host_owner(row)
    if owner == SCHEDULER_OWNER_UNAVAILABLE:
        return True
    if platform_name is None:
        configured_role = str(
            os.environ.get("PROBIGA_SCHEDULER_EXECUTOR_ROLE") or ""
        ).strip().lower()
        if configured_role == SCHEDULER_OWNER_LINUX:
            return owner != SCHEDULER_OWNER_LINUX
    current_platform = platform_name or os.name
    if current_platform == "nt":
        return owner not in {
            SCHEDULER_OWNER_WINDOWS_QMT,
            SCHEDULER_OWNER_WINDOWS_EGRESS,
        }
    if current_platform == "posix":
        return owner != SCHEDULER_OWNER_LINUX
    return True


def scheduler_task_owned_by_current_host(row: dict) -> bool:
    """Return whether this host may manually control the task process."""

    return not _should_skip_task_for_host(row)


_PIPELINE_TERMINAL_STATUSES = frozenset(
    {"success", "degraded", "blocked", "failed", "timeout", "stopped"}
)
_HOT_RANK_PIPELINE_DEPENDENCIES: dict[str, tuple[str, ...]] = {
    "hot_fused": ("hot_rank_ths", "hot_pop_east"),
    "hot_fused_3": ("hot_fused",),
    "hot_fused_5": ("hot_fused_3",),
}
_DAILY_ANALYSIS_EVIDENCE_DEPENDENCIES: dict[str, tuple[str, ...]] = {
    task_type: tuple(RELEASE_DATA_CATCHUP_DEPENDENCIES[task_type])
    for task_type in (
        "capital_flow_batch_fast",
        "target_turnover_snapshot",
        "analysis_upper_evidence_prepare",
        "analysis_fast",
    )
}
_DAILY_ANALYSIS_EVIDENCE_DEPENDENCIES["strategy_governance_daily"] = (
    *RELEASE_DATA_CATCHUP_DEPENDENCIES["analysis_fast"],
    "analysis_fast",
)
_DAILY_ANALYSIS_EVIDENCE_DEPENDENCIES[
    FINAL_POOL_WECOM_DELIVERY_TASK_TYPE
] = DAILY_RESULT_POST_DELIVERY_DEPENDENCIES[
    FINAL_POOL_WECOM_DELIVERY_TASK_TYPE
]


def strategy_governance_task_block_reason(row: dict) -> str:
    """Return a fail-closed reason when governance dispatch is unavailable."""

    if str(row.get("task_type") or "").strip() != "strategy_governance_daily":
        return ""
    try:
        if strategy_governance_database_deferred():
            return "governance_database_deferred"
    except StrategyGovernanceModeError:
        return "governance_mode_invalid"
    return ""


def evaluate_strategy_pipeline_dependencies(
    task_type: str,
    dependency_rows: list[dict],
    *,
    now: datetime,
    target_trade_date: str | None = None,
) -> tuple[bool, str]:
    """Require exact-target inputs before analysis/governance work."""

    normalized_type = str(task_type or "").strip()
    if normalized_type not in {"analysis_fast", "strategy_governance_daily"}:
        return True, "not_applicable"
    expected_target = str(target_trade_date or now.date().isoformat())
    try:
        if date.fromisoformat(expected_target).isoformat() != expected_target:
            return False, "target_trade_date_invalid"
    except ValueError:
        return False, "target_trade_date_invalid"
    grouped: dict[str, list[dict]] = {}
    for row in dependency_rows:
        grouped.setdefault(str(row.get("task_type") or ""), []).append(row)
    required = ["qmt_announcement_pit", "capital_flow_batch_fast"]
    if normalized_type == "strategy_governance_daily":
        required.append("analysis_fast")
    for dependency in required:
        rows = grouped.get(dependency, [])
        if len(rows) != 1:
            return False, f"{dependency}:missing_or_duplicate"
        row = rows[0]
        triggered = _coerce_datetime(row.get("last_triggered_at"))
        status = str(row.get("last_run_status") or "").strip().lower()
        if int(row.get("enabled") or 0) != 1:
            return False, f"{dependency}:disabled"
        if (
            triggered is None
            or not _row_matches_target_trade_date(row, expected_target)
        ):
            return False, f"{dependency}:not_terminal_today"
        if dependency in {
            "capital_flow_batch_fast",
            "analysis_fast",
        } and status != "success":
            return False, f"{dependency}:not_success_today"
        if (
            dependency not in {"capital_flow_batch_fast", "analysis_fast"}
            and status not in _PIPELINE_TERMINAL_STATUSES
        ):
            return False, f"{dependency}:not_terminal_today"
    if normalized_type == "strategy_governance_daily":
        upstream_times = [
            _coerce_datetime(
                grouped[dependency][0].get("last_triggered_at")
            )
            for dependency in ("qmt_announcement_pit", "capital_flow_batch_fast")
        ]
        analysis_time = _coerce_datetime(
            grouped["analysis_fast"][0].get("last_triggered_at")
        )
        if (
            any(item is None for item in upstream_times)
            or analysis_time is None
            or analysis_time < max(item for item in upstream_times if item is not None)
        ):
            return False, "analysis_fast:ran_before_strategy_input"
    return True, "ready"


def evaluate_hot_rank_pipeline_dependencies(
    task_type: str,
    dependency_rows: list[dict],
    *,
    now: datetime,
) -> tuple[bool, str]:
    """Allow daily fusion from any successful source; keep derived stages ordered."""

    normalized_type = str(task_type or "").strip()
    required = _HOT_RANK_PIPELINE_DEPENDENCIES.get(normalized_type)
    if required is None:
        return True, "not_applicable"
    grouped: dict[str, list[dict]] = {}
    for row in dependency_rows:
        grouped.setdefault(str(row.get("task_type") or "").strip(), []).append(row)
    dependency_times: list[datetime] = []
    independent_sources = normalized_type == "hot_fused"
    for dependency in required:
        rows = grouped.get(dependency, [])
        if len(rows) != 1:
            if independent_sources:
                continue
            return False, f"{dependency}:missing_or_duplicate"
        dependency_row = rows[0]
        triggered = _coerce_datetime(dependency_row.get("last_triggered_at"))
        status = str(
            dependency_row.get("last_run_status") or ""
        ).strip().lower()
        if int(dependency_row.get("enabled") or 0) != 1:
            if independent_sources:
                continue
            return False, f"{dependency}:disabled"
        if triggered is None or triggered.date() != now.date():
            if independent_sources:
                continue
            return False, f"{dependency}:not_run_today"
        if status != "success":
            if independent_sources:
                continue
            return False, f"{dependency}:not_success_today"
        dependency_times.append(triggered)
    if independent_sources and not dependency_times:
        return False, "hot_fused:no_successful_source_today"
    downstream_triggered = _coerce_datetime(
        next(
            (
                row.get("last_triggered_at")
                for row in grouped.get(normalized_type, [])
                if row.get("last_triggered_at")
            ),
            None,
        )
    )
    if (
        downstream_triggered is not None
        and downstream_triggered.date() == now.date()
        and dependency_times
        and downstream_triggered < max(dependency_times)
    ):
        return False, f"{normalized_type}:ran_before_dependency"
    return True, "ready"


def evaluate_daily_analysis_evidence_dependencies(
    task_type: str,
    dependency_rows: list[dict],
    *,
    now: datetime,
    target_trade_date: str | None = None,
) -> tuple[bool, str]:
    """Require each cross-host evidence producer to finish in DAG order."""

    normalized_type = str(task_type or "").strip()
    required = _DAILY_ANALYSIS_EVIDENCE_DEPENDENCIES.get(normalized_type)
    if required is None:
        return True, "not_applicable"
    expected_target = str(target_trade_date or now.date().isoformat())
    try:
        if date.fromisoformat(expected_target).isoformat() != expected_target:
            return False, "target_trade_date_invalid"
    except ValueError:
        return False, "target_trade_date_invalid"
    grouped: dict[str, list[dict]] = {}
    for item in dependency_rows:
        grouped.setdefault(
            str(item.get("task_type") or "").strip(), []
        ).append(item)
    dependency_times: list[datetime] = []
    for dependency in required:
        rows = grouped.get(dependency, [])
        if len(rows) != 1:
            return False, f"{dependency}:missing_or_duplicate"
        upstream = rows[0]
        triggered = _coerce_datetime(upstream.get("last_triggered_at"))
        if int(upstream.get("enabled") or 0) != 1:
            return False, f"{dependency}:disabled"
        if (
            triggered is None
            or not _row_matches_target_trade_date(upstream, expected_target)
        ):
            return False, f"{dependency}:not_run_today"
        if (
            str(upstream.get("last_run_status") or "").strip().lower()
            != "success"
        ):
            return False, f"{dependency}:not_success_today"
        dependency_times.append(triggered)
    downstream_rows = grouped.get(normalized_type, [])
    if len(downstream_rows) > 1:
        return False, f"{normalized_type}:duplicate"
    downstream_triggered = (
        _coerce_datetime(downstream_rows[0].get("last_triggered_at"))
        if downstream_rows
        else None
    )
    if (
        downstream_triggered is not None
        and _row_matches_target_trade_date(
            downstream_rows[0],
            expected_target,
        )
        and dependency_times
        and downstream_triggered < max(dependency_times)
    ):
        return False, f"{normalized_type}:ran_before_dependency"
    return True, "ready"


def _history_validation_evidence(output: object) -> dict | None:
    """Return one self-hashed successful scheduler evidence envelope."""

    candidates: list[dict] = []
    for raw_line in str(output or "").splitlines():
        line = raw_line.strip()
        if not line.startswith("{"):
            continue
        try:
            payload = json.loads(line)
        except (TypeError, ValueError, json.JSONDecodeError):
            continue
        if (
            isinstance(payload, dict)
            and payload.get("schema") == _HISTORY_EVIDENCE_SCHEMA
        ):
            candidates.append(payload)
    if len(candidates) != 1:
        return None
    evidence = candidates[0]
    evidence_sha256 = str(evidence.get("evidence_sha256") or "").lower()
    core = {
        key: value
        for key, value in evidence.items()
        if key != "evidence_sha256"
    }
    expected = _history_digest(json.dumps(
        core,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ))
    return evidence if evidence_sha256 == expected else None


def _load_completed_stock_finance_history(
    connection,
    *,
    target: str,
    current_linux_build_sha: str,
    decision_at: datetime,
) -> dict | None:
    """Reuse an exact finance seal through its original terminal scheduler run."""

    if not target or os.environ.get("PROBIGA_DEPLOYMENT_MODE", "").strip().lower() != "production":
        return None
    from server.common.component_release_attestation import require_compatible_component_build
    from server.common.daily_delivery_control import _validated_completed_stage_checkpoint
    from server.common.pit_facts import (
        FINANCE_ATOMIC_BATCH_CODE,
        FINANCE_ATOMIC_BATCH_SOURCE,
        normalize_decision_at,
    )

    session = daily_session_identity(
        target, runtime_contract_build_sha(expected_build_sha=_scheduler_build_commit_sha()),
    )
    decision = normalize_decision_at(decision_at)
    row = connection.execute(text("""
        SELECT /*+ MAX_EXECUTION_TIME(3000) */
               h.id AS history_id, h.task_id, h.task_name, h.run_uid, h.task_type, h.run_at,
               h.finished_at, h.status, h.exit_code, h.output, h.build_sha, h.trigger_source,
               a.status AS stage_status, a.started_at AS stage_started_at,
               a.finished_at AS stage_finished_at, a.input_root_sha256, a.checkpoint_json
        FROM st_daily_stage_attempt AS a
        JOIN st_daily_delivery_session AS s ON s.session_uid=a.session_uid
        JOIN st_scheduled_task_history AS h ON h.run_uid=a.scheduler_run_uid
        WHERE a.session_uid=:session_uid AND s.trade_date=:trade_date
          AND s.release_id=:release_id AND a.stage_name='stock_finance' AND a.shard_id='main'
          AND a.status IN ('SUCCESS','DEGRADED') AND h.task_type='stock_finance'
          AND h.status IN ('success','degraded') AND h.exit_code=0
          AND a.finished_at<=:decision_at AND h.finished_at<=:decision_at
        ORDER BY a.attempt_no DESC
        LIMIT 1
    """), {
        **session, "decision_at": decision,
    }).mappings().first()
    if row is None:
        return None
    history = dict(row)
    try:
        checkpoint = _validated_completed_stage_checkpoint(
            {
                "checkpoint_json": history.pop("checkpoint_json"),
                "input_root_sha256": history.pop("input_root_sha256"),
                "scheduler_run_uid": history["run_uid"],
                "status": history.pop("stage_status"),
            },
            session=session, stage_name="stock_finance", engine=connection,
        )
        producer = str(history["build_sha"] or "").lower()
        if producer != current_linux_build_sha:
            require_compatible_component_build(connection, producer, current_linux_build_sha)
    except RuntimeError:
        return None
    started = _coerce_datetime(history["run_at"])
    finished = _coerce_datetime(history["finished_at"])
    stage_started = _coerce_datetime(history.pop("stage_started_at"))
    stage_finished = _coerce_datetime(history.pop("stage_finished_at"))
    if (
        checkpoint != _history_validation_evidence(history["output"])
        or checkpoint["build_sha"] != producer
        or checkpoint["status"] != history["status"]
        or checkpoint.get("task_id") != history["task_id"]
        or not started or not finished or not stage_started or not stage_finished
        or started.date().isoformat() < session["trade_date"]
        or not started <= finished <= decision
        or not stage_started <= stage_finished <= decision
    ):
        return None

    receipts = [
        item for item in _iter_scheduler_output_payloads(checkpoint["replay_output"])
        if item.get("schema") in {
            "probiga.finance-sync-result.v2", "probiga.finance-atomic-batch-result.v1",
        }
    ]
    if len(receipts) != 1:
        return None
    receipt = receipts[0]
    seal = receipt.get("atomic_batch") if receipt["schema"] == "probiga.finance-sync-result.v2" else receipt
    if not isinstance(seal, dict) or seal.get("as_of_date") != target:
        return None
    seal_id = str(seal.get("seal_coverage_id") or "")
    seal_root = str(seal.get("batch_root_sha256") or "")
    try:
        completed = normalize_decision_at(seal["completed_known_at"])
    except (KeyError, TypeError, ValueError):
        return None
    if (
        not re.fullmatch(r"[0-9a-f]{64}", seal_id)
        or not re.fullmatch(r"[0-9a-f]{64}", seal_root)
        or not started - timedelta(minutes=5) <= completed <= decision
        # Scheduler clocks are persisted to whole seconds, unlike the PIT seal.
        or completed >= min(finished, stage_finished) + timedelta(seconds=1)
    ):
        return None
    # The original validator proved the complete immutable seal and its catalog.
    # Verify that exact row by primary key without MySQL JSON_EXTRACT stalls.
    from server.common.formal_score_source_evidence import verify_durable_finance_seal_row

    return history if verify_durable_finance_seal_row(
        connection,
        seal_id=seal_id,
        seal_root=seal_root,
        target=target,
        completed=completed,
    ) else None


def _load_certified_initial_announcement_history(
    connection, *, target: str, linux_build_sha: str, decision_at: datetime,
    required_run_uid: str | None = None,
) -> dict | None:
    """Read the exact terminal audit paired with a compatible source receipt."""
    if not target or not _daily_delivery_requires_production_runtime():
        return None
    source = select_frozen_initial_announcement_source(
        connection, trade_date=target, decision_at=decision_at,
        required_run_uid=required_run_uid,
        consumer_release_id=runtime_contract_build_sha(expected_build_sha=linux_build_sha),
    )
    if source is None:
        return None
    binding = source.score_binding
    row = connection.execute(text("""
        SELECT id AS history_id, task_id, run_uid, task_type, run_at, finished_at,
               status, exit_code, output, build_sha
        FROM st_scheduled_task_history
        WHERE run_uid=:run_uid AND task_type='qmt_announcement_pit'
          AND status='success' AND exit_code=0
    """), {"run_uid": binding["scheduler_run_uid"]}).mappings().one_or_none()
    if row is None:
        return None
    evidence = _history_validation_evidence(row["output"]) or {}
    run_at = _coerce_datetime(row["run_at"])
    finished_at = _coerce_datetime(row["finished_at"])
    bound_evidence_sha256 = None
    if evidence and getattr(source, "receipt", None):
        raw_receipt = {
            key: value
            for key, value in source.receipt.items()
            if key not in ("stage_finished_at", "stage_attempt_uid", "stage_evidence_sha256")
        }
        try:
            bound_evidence_sha256 = bind_announcement_receipt_checkpoint(
                evidence, raw_receipt,
            )["evidence_sha256"]
        except Exception:
            bound_evidence_sha256 = None
    if (
        (
            evidence.get("evidence_sha256") != binding["evidence_sha256"]
            and bound_evidence_sha256 != binding["evidence_sha256"]
        )
        or evidence.get("input_receipt_root_sha256") != binding["input_receipt_root_sha256"]
        or row["build_sha"] != binding["producer_build_sha"]
        or evidence.get("target_trade_date") != target
        or run_at is None or finished_at is None or not run_at <= finished_at <= decision_at
    ):
        raise RuntimeError("certified initial announcement audit differs")
    return dict(row)


def _attach_completed_stock_finance_target(engine, rows: list[dict], *, now: datetime) -> None:
    for row in rows:
        target = str(row.get("_release_expected_target_date") or "")
        if (
            row.get("task_type") != "stock_finance"
            or not target
            or target != row.get("_scheduler_target_trade_date")
        ):
            continue
        try:
            with engine.connect() as connection:
                history = _load_completed_stock_finance_history(
                    connection, target=target,
                    current_linux_build_sha=_scheduler_build_commit_sha(), decision_at=now,
                )
        except Exception as exc:
            logger.warning("Stock finance completion lookup unavailable: %s", type(exc).__name__)
            row["_stock_finance_completion_unavailable"] = True
            continue
        if history and history["task_id"] == row.get("id"):
            row["_completed_stock_finance_target"] = target


def _latest_daily_histories_for_target(
    history_rows: list[dict],
    *,
    expected_trade_date: str,
    expected_build_sha: str,
    component_build_shas: dict[str, str] | None = None,
    completed_stock_finance_history: dict | None = None,
    certified_initial_announcement_history: dict | None = None,
) -> dict[str, dict]:
    """Pick the latest self-verified history per task for one target/build.

    Rows are expected in descending id order within each task.  Filtering by
    the embedded target identity avoids a newer run for another session from
    hiding an older, still-valid dependency during cross-midnight recovery.
    """

    target = str(expected_trade_date or "").strip()
    build_sha = str(expected_build_sha or "").strip().lower()
    try:
        if date.fromisoformat(target).isoformat() != target:
            return {}
    except ValueError:
        return {}
    if re.fullmatch(r"[0-9a-f]{40}", build_sha) is None:
        return {}
    selected: dict[str, dict] = {}
    for history in history_rows:
        task_type = str(history.get("task_type") or "").strip()
        if not task_type or task_type in selected:
            continue
        evidence = _history_validation_evidence(history.get("output"))
        if (
            evidence is None
            or str(evidence.get("target_trade_date") or "") != target
            or str(evidence.get("build_sha") or "").strip().lower()
            != _task_component_build_sha(
                task_type, build_sha, component_build_shas=component_build_shas,
            )
        ):
            continue
        selected[task_type] = history
    if completed_stock_finance_history is not None:
        selected["stock_finance"] = completed_stock_finance_history
    if certified_initial_announcement_history is not None:
        selected["qmt_announcement_pit"] = certified_initial_announcement_history
    return selected


def evaluate_immutable_daily_dependency_histories(
    task_type: str,
    dependency_rows: list[dict],
    *,
    now: datetime,
    expected_trade_date: str,
    expected_build_sha: str,
    component_build_shas: dict[str, str] | None = None,
    completed_stock_finance_history: dict | None = None,
    certified_initial_announcement_history: dict | None = None,
) -> tuple[bool, str]:
    """Bind the daily DAG to immutable validated run identities and inputs."""

    normalized_type = str(task_type or "").strip()
    required = _DAILY_ANALYSIS_EVIDENCE_DEPENDENCIES.get(normalized_type)
    if required is None:
        return True, "not_applicable"
    try:
        parsed_target = date.fromisoformat(str(expected_trade_date or ""))
        target = parsed_target.isoformat()
    except ValueError:
        return False, "target_trade_date_invalid"
    build_sha = str(expected_build_sha or "").strip().lower()
    if (
        re.fullmatch(r"[0-9a-f]{40}", build_sha) is None
        or build_sha == "0" * 40
    ):
        return False, "build_identity_invalid"
    grouped: dict[str, list[dict]] = {}
    for item in dependency_rows:
        grouped.setdefault(
            str(item.get("task_type") or "").strip(), []
        ).append(item)
    dependency_times: list[datetime] = []
    for dependency in required:
        rows = grouped.get(dependency, [])
        if len(rows) != 1:
            return False, f"{dependency}:missing_or_duplicate_history"
        upstream = rows[0]
        producer_build_sha = _task_component_build_sha(
            dependency, build_sha, component_build_shas=component_build_shas,
        )
        if (
            (dependency == "stock_finance" and upstream is completed_stock_finance_history)
            or (dependency == "qmt_announcement_pit" and upstream is certified_initial_announcement_history)
        ):
            # The durable source proof retains its original audit identity.
            producer_build_sha = str(upstream.get("build_sha") or "").strip().lower()
        run_uid = str(upstream.get("run_uid") or "").strip().lower()
        run_at = _coerce_datetime(upstream.get("run_at"))
        finished_at = _coerce_datetime(upstream.get("finished_at"))
        if (
            re.fullmatch(r"[0-9a-f]{32}", run_uid) is None
            or not completed_data_stage_status(dependency, upstream.get("status"))
            or int(
                upstream.get("exit_code")
                if upstream.get("exit_code") is not None
                else -1
            )
            != 0
            or str(upstream.get("build_sha") or "").strip().lower()
            != producer_build_sha
            or run_at is None
            or run_at.date() < parsed_target
            or run_at > now
            or finished_at is None
            or finished_at < run_at
            or finished_at > now
        ):
            return False, f"{dependency}:history_identity_mismatch"
        evidence = _history_validation_evidence(upstream.get("output"))
        replay_output = str(
            evidence.get("replay_output") if evidence else ""
        )
        if (
            evidence is None
            or evidence.get("validation_checked") is not True
            or evidence.get("validation_ok") is not True
            or str(evidence.get("run_uid") or "").lower() != run_uid
            or str(evidence.get("task_type") or "") != dependency
            or evidence.get("status") != upstream.get("status")
            or str(evidence.get("build_sha") or "").lower() != producer_build_sha
            or str(evidence.get("target_trade_date") or "") != target
            or str(evidence.get("input_receipt_root_sha256") or "").lower()
            != _history_digest(replay_output)
        ):
            return False, f"{dependency}:validated_input_identity_mismatch"
        dependency_times.append(finished_at)
    downstream_rows = grouped.get(normalized_type, [])
    if len(downstream_rows) > 1:
        return False, f"{normalized_type}:duplicate_history"
    if downstream_rows:
        downstream_run_at = _coerce_datetime(downstream_rows[0].get("run_at"))
        if (
            downstream_run_at is not None
            and downstream_run_at < max(dependency_times)
        ):
            return False, f"{normalized_type}:ran_before_dependency"
    return True, "ready"




def _announcement_recovery_target(
    connection, *, latest: str, now: datetime, release_id: str,
) -> tuple[str, bool, bool]:
    """Keep one dated announcement gap eligible after the live session rolls."""

    today = now.date().isoformat()
    rows = connection.execute(text("""
        SELECT /*+ MAX_EXECUTION_TIME(8000) */ s.trade_date,
               MAX(COALESCE(a.finished_at, a.lease_until)) AS last_attempt,
               MAX(CASE WHEN a.status='SUCCESS' THEN 1 ELSE 0 END) AS completed,
               MAX(CASE WHEN a.status='SUCCESS' AND s.release_id=:release_id
                        THEN 1 ELSE 0 END) AS completed_this_release
        FROM st_daily_delivery_session s
        JOIN st_daily_stage_attempt a ON a.session_uid=s.session_uid
        WHERE s.trade_date BETWEEN :earliest AND :latest
          AND a.stage_name='qmt_announcement_pit'
          AND (s.trade_date < :today OR a.started_at >= :today_close)
        GROUP BY s.trade_date
        ORDER BY last_attempt, s.trade_date
    """), {
        "earliest": (now.date() - timedelta(days=DAILY_RESULT_RECOVERY_MAX_AGE_DAYS)).isoformat(),
        "latest": latest,
        "today": today,
        "today_close": datetime.combine(now.date(), DAILY_CLOSE_READY_TIME),
        "release_id": release_id,
    }).mappings().all()
    current = next((row for row in rows if str(row["trade_date"]) == latest), None)
    if latest == today and current is None:
        return latest, False, False

    retry_before = now - timedelta(minutes=RELEASE_CATCHUP_BLOCKED_RETRY_INTERVAL_MINUTES)
    for row in rows:
        target = str(row["trade_date"])
        last_attempt = _coerce_datetime(row["last_attempt"])
        if (
            target < today and not row["completed"]
            and last_attempt is not None and last_attempt <= retry_before
        ):
            return target, True, False
    return latest, False, bool(current and current["completed_this_release"])


def _attach_daily_recovery_targets(
    engine,
    rows: list[dict],
    *,
    now: datetime,
) -> bool:
    """Bind collection and delivery to the same latest closed calendar day.

    A sealed terminal delivery block still suppresses that day's automatic
    strategy retry while collectors can continue repairing its inputs.
    """

    current = now
    if current.tzinfo is not None:
        current = current.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
    selected = [
        row
        for row in rows
        if str(row.get("task_type") or "").strip()
        in (DAILY_RESULT_TARGET_BOUND_TASK_TYPES | FINALIZED_MINUTE_TASK_TYPES | PRIOR_SESSION_PUBLIC_MINUTE_TASK_TYPES)
    ]
    for row in selected:
        row["_scheduler_target_trade_date"] = ""
        row["_scheduler_target_available"] = False
        row["_scheduler_historical_recovery"] = False
        row["_dependency_recovery_due"] = False
        row["_scheduler_target_block_reason"] = ""
        row["_qmt_daily_finality_recovery_due"] = False
        row.pop("_qmt_daily_partial_retryable", None)
        row.pop("_qmt_daily_truth_ready", None)
    if not selected:
        return True

    ingestion_rows = [
        row for row in selected
        if str(row.get("task_type") or "").strip()
        in DAILY_DATA_INGESTION_TASK_TYPES
    ]
    minute_rows = [row for row in selected if row["task_type"] in (FINALIZED_MINUTE_TASK_TYPES | PRIOR_SESSION_PUBLIC_MINUTE_TASK_TYPES)]
    stock_minute_rows = [row for row in minute_rows if row["task_type"] == "qmt_stock_minute_canonical" or row["task_type"] in PRIOR_SESSION_PUBLIC_MINUTE_TASK_TYPES]
    elapsed_minute_rows = [row for row in minute_rows if row not in stock_minute_rows]
    delivery_rows = [row for row in selected if row not in ingestion_rows and row not in minute_rows]
    authorities_available = True
    for group, kind in (
        (ingestion_rows, "ingestion"),
        (stock_minute_rows, "stock_minute"),
        (elapsed_minute_rows, "finalized_minute"),
        (delivery_rows, "delivery"),
    ):
        if not group:
            continue
        try:
            target = (
                authoritative_closed_trade_date(
                    engine,
                    now=current,
                    close_ready_time=DAILY_RESULT_RECOVERY_TARGET_READY_TIME,
                )
                if kind == "ingestion"
                else _stock_minute_postclose_target_date(engine, now=current)
                if kind == "stock_minute"
                else authoritative_elapsed_trade_date(engine, now=current)
                if kind == "finalized_minute"
                else _daily_result_recovery_target(engine, now=current)
            )
            if target is not None:
                parsed_target = date.fromisoformat(target)
                if (
                    parsed_target.isoformat() != target
                    or parsed_target > current.date()
                    or (kind == "finalized_minute" and parsed_target >= current.date())
                    or (
                        parsed_target == current.date()
                        and current.time() < DAILY_RESULT_RECOVERY_TARGET_READY_TIME
                    )
                ):
                    raise RuntimeError("authoritative closed target is invalid")
            elif kind in {"ingestion", "stock_minute", "finalized_minute"}:
                raise RuntimeError("authoritative closed target is unavailable")
        except Exception as exc:
            reason = (
                f"{kind}_target_authority_unavailable: "
                f"{type(exc).__name__}: {_redact_history_output(str(exc))[:500]}"
            )
            for row in group:
                row["_scheduler_target_block_reason"] = reason
            logger.warning("Daily %s target remains unclaimed: %s", kind, reason)
            authorities_available = False
            continue
        if target is None:
            reason = (
                "delivery_recovery_suppressed: no automatically retryable "
                "delivery target; review the stored terminal receipt"
            )
            for row in group:
                row["_scheduler_target_block_reason"] = reason
            logger.info("Daily-result backlog remains gated: %s", reason)
            continue
        for row in group:
            row["_scheduler_target_trade_date"] = target
            row["_scheduler_target_available"] = True
            row["_scheduler_historical_recovery"] = parsed_target < current.date()
    for row in ingestion_rows:
        if (row["task_type"] == "qmt_stock_daily_canonical" and row.get("enabled") == 1
                and row.get("_scheduler_target_available") is True and row.get("last_run_status") == "blocked"):
            target = row["_scheduler_target_trade_date"]
            if 0 <= (current.date() - date.fromisoformat(target)).days <= DAILY_RESULT_RECOVERY_MAX_AGE_DAYS:
                row["_qmt_daily_partial_retryable"] = retryable_qmt_daily_partial(row.get("last_run_output"), target=target)
        if (
            row.get("task_type") == "qmt_announcement_pit"
            and _scheduler_executor_role("standalone") == SCHEDULER_OWNER_WINDOWS_QMT
        ):
            try:
                latest = authoritative_closed_trade_date(
                    engine, now=current, close_ready_time=DAILY_CLOSE_READY_TIME,
                )
                release_id = runtime_contract_build_sha(
                    expected_build_sha=_scheduler_build_commit_sha(),
                )
                with engine.connect() as connection:
                    target, backfill_due, complete = _announcement_recovery_target(
                        connection, latest=latest, now=current, release_id=release_id,
                    )
            except Exception as exc:
                row["_scheduler_target_available"] = False
                row["_scheduler_target_block_reason"] = f"announcement_target_unavailable: {type(exc).__name__}"
                authorities_available = False
            else:
                row["_scheduler_target_trade_date"] = target
                row["_scheduler_target_available"] = True
                row["_scheduler_historical_recovery"] = target < current.date().isoformat()
                row["_announcement_backfill_due"] = backfill_due
                row["_announcement_current_complete"] = complete
        if (
            str(row.get("task_type") or "").strip() != "qmt_stock_daily_canonical"
            or row.get("_scheduler_target_available") is not True
            or str(row.get("last_run_status") or "").strip().lower() != "success"
            or not _row_matches_target_trade_date(
                row, str(row["_scheduler_target_trade_date"])
            )
        ):
            continue
        row["_qmt_daily_truth_ready"] = False
        truth_cache_key = (
            id(engine),
            str(row["_scheduler_target_trade_date"]),
            str(row.get("last_run_at") or ""),
        )
        if _QMT_DAILY_TRUTH_READY_CACHE.get(truth_cache_key) is True:
            row["_qmt_daily_truth_ready"] = True
            continue
        try:
            with engine.connect() as connection:
                load_qmt_daily_market_truth(
                    connection,
                    start_date=row["_scheduler_target_trade_date"],
                    end_date=row["_scheduler_target_trade_date"],
                    decision_known_at=current,
                    verify_rows=False,
                )
            row["_qmt_daily_truth_ready"] = True
            if len(_QMT_DAILY_TRUTH_READY_CACHE) >= 16:
                _QMT_DAILY_TRUTH_READY_CACHE.clear()
            _QMT_DAILY_TRUTH_READY_CACHE[truth_cache_key] = True
        except QmtDailyMarketNotFinal:
            # This is a derived dispatch decision. Preserve the original
            # SUCCESS history and stage receipt for immutable audit/replay.
            row["_qmt_daily_finality_recovery_due"] = True
        except Exception as exc:
            logger.warning(
                "Canonical daily truth is not ready for %s: %s",
                row["_scheduler_target_trade_date"], type(exc).__name__,
            )
    if _scheduler_executor_role("standalone") == SCHEDULER_OWNER_LINUX and _daily_delivery_requires_production_runtime():
        histories = {}
        for row in selected:
            if row.get("task_type") not in {
                "analysis_upper_evidence_prepare", "analysis_fast", "strategy_governance_daily",
            }:
                continue
            row.pop("_certified_initial_announcement_history", None)
            target = row.get("_scheduler_target_trade_date")
            if not target:
                continue
            if target not in histories:
                try:
                    with engine.connect() as connection:
                        histories[target] = _load_certified_initial_announcement_history(
                            connection, target=target, linux_build_sha=_scheduler_build_commit_sha(),
                            decision_at=current,
                        )
                except Exception as exc:
                    logger.warning("Certified initial announcement lookup failed: %s", type(exc).__name__)
                    histories[target] = None
            if histories[target] is not None:
                row["_certified_initial_announcement_history"] = histories[target]
    _attach_daily_dependency_recovery(rows, now=current)
    return authorities_available


def _attach_research_pool_recovery_target(
    engine,
    rows: list[dict],
    *,
    now: datetime,
) -> bool:
    """Bind the observation pool to one closed session until readback passes."""

    selected = [
        row
        for row in rows
        if str(row.get("task_type") or "").strip() == RESEARCH_POOL_TASK_TYPE
    ]
    if len(selected) != 1:
        return not selected
    row = selected[0]
    row["_scheduler_target_trade_date"] = ""
    row["_scheduler_target_available"] = False
    row["_scheduler_historical_recovery"] = False
    row["_dependency_recovery_due"] = False
    row["_research_pool_dependencies_ready"] = False
    row["_scheduler_target_block_reason"] = ""
    current = now
    if current.tzinfo is not None:
        current = current.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
    try:
        target = authoritative_closed_trade_date(engine, now=current)
        parsed_target = date.fromisoformat(target)
        if parsed_target.isoformat() != target or parsed_target > current.date():
            raise RuntimeError("authoritative closed target is invalid")
    except Exception as exc:
        row["_scheduler_target_block_reason"] = (
            "research_target_authority_unavailable: "
            f"{type(exc).__name__}: {_redact_history_output(str(exc))[:500]}"
        )
        return False

    row["_scheduler_target_trade_date"] = target
    row["_scheduler_target_available"] = True
    row["_scheduler_historical_recovery"] = parsed_target < current.date()
    grouped: dict[str, list[dict]] = {}
    for candidate in rows:
        grouped.setdefault(
            str(candidate.get("task_type") or "").strip(), []
        ).append(candidate)
    dependency_times: list[datetime] = []
    for dependency in RESEARCH_POOL_DEPENDENCY_TASK_TYPES:
        matches = grouped.get(dependency, [])
        if len(matches) != 1:
            row["_scheduler_target_block_reason"] = (
                f"{dependency}:missing_or_duplicate"
            )
            return True
        upstream = matches[0]
        triggered = _coerce_datetime(upstream.get("last_triggered_at"))
        if (
            int(upstream.get("enabled") or 0) != 1
            or str(upstream.get("last_run_status") or "").strip().lower()
            != "success"
            or triggered is None
            or upstream.get("_qmt_daily_truth_ready") is False
            or not _row_matches_target_trade_date(upstream, target)
        ):
            row["_scheduler_target_block_reason"] = (
                f"{dependency}:exact_target_not_ready"
            )
            return True
        dependency_times.append(
            _cron_retry_reference(upstream, fallback=triggered)
        )

    row["_research_pool_dependencies_ready"] = True
    latest_input = max(dependency_times)
    row["_dependency_latest_at"] = latest_input
    pool_cache_key = (target, latest_input.isoformat())
    if _RESEARCH_POOL_COMPLETE_CACHE.get(pool_cache_key) is True:
        complete = True
    else:
        try:
            from server.trading_v3.research_pool import read_research_pool

            pool = read_research_pool(parsed_target, now=current)
            published_at = _coerce_datetime(
                str(pool.get("published_at") or "").replace("T", " ", 1)
            )
            complete = (
                pool.get("pool_readable") is True
                and pool.get("status") in {"READY", "EMPTY"}
                and pool.get("trade_date") == target
                and published_at is not None
                and published_at >= latest_input
            )
            if complete:
                if len(_RESEARCH_POOL_COMPLETE_CACHE) >= 16:
                    _RESEARCH_POOL_COMPLETE_CACHE.clear()
                _RESEARCH_POOL_COMPLETE_CACHE[pool_cache_key] = True
        except Exception as exc:
            logger.warning("Research pool readback failed for %s: %s", target, exc)
            complete = False
    row["_dependency_recovery_due"] = not complete
    row["_research_pool_target_complete"] = complete
    return True


def _attach_daily_dependency_recovery(
    rows: list[dict],
    *,
    now: datetime,
) -> None:
    """Wake a downstream stage when newer exact-target inputs have landed."""

    grouped: dict[str, list[dict]] = {}
    for row in rows:
        grouped.setdefault(str(row.get("task_type") or "").strip(), []).append(row)
    dependency_graph = {
        **DAILY_RESULT_RECOVERY_DEPENDENCIES,
        **DAILY_RESULT_POST_DELIVERY_DEPENDENCIES,
    }
    for downstream_type, dependencies in dependency_graph.items():
        downstream_rows = grouped.get(downstream_type, [])
        if len(downstream_rows) != 1:
            continue
        downstream = downstream_rows[0]
        if downstream.get("_scheduler_target_available") is not True:
            continue
        target = str(downstream.get("_scheduler_target_trade_date") or "")
        upstream_times: list[datetime] = []
        upstream_ready = True
        for dependency in dependencies:
            matches = grouped.get(dependency, [])
            if len(matches) != 1:
                upstream_ready = False
                break
            upstream = matches[0]
            certified = downstream.get("_certified_initial_announcement_history")
            if dependency == "qmt_announcement_pit" and certified and certified["task_id"] == upstream.get("id"):
                upstream_times.append(_coerce_datetime(certified["finished_at"]))
                continue
            triggered = _coerce_datetime(upstream.get("last_triggered_at"))
            if (
                int(upstream.get("enabled") or 0) != 1
                or not completed_data_stage_status(dependency, upstream.get("last_run_status"))
                or triggered is None
                or upstream.get("_qmt_daily_truth_ready") is False
                or not _row_matches_target_trade_date(upstream, target)
            ):
                upstream_ready = False
                break
            upstream_times.append(
                _cron_retry_reference(upstream, fallback=triggered)
            )
        if not upstream_ready or not upstream_times:
            continue
        downstream_triggered = _coerce_datetime(
            downstream.get("last_triggered_at")
        )
        downstream_satisfied = (
            downstream_triggered is not None
            and str(downstream.get("last_run_status") or "").strip().lower()
            == "success"
            and _row_matches_target_trade_date(downstream, target)
            and downstream_triggered >= max(upstream_times)
        )
        downstream["_dependency_recovery_due"] = not downstream_satisfied
        downstream["_dependency_latest_at"] = max(upstream_times)


def _attach_qmt_minute_scope_recovery(engine, rows: list[dict], *, now: datetime) -> None:
    """Reopen a successful stock-minute task when its exact daily scope changes."""
    candidates = [row for row in rows if row.get("task_type") == "qmt_stock_minute_canonical"]
    if len(candidates) != 1:
        return
    row = candidates[0]
    if (
        row.get("_scheduler_target_available") is not True
        or str(row.get("last_run_status") or "").strip().lower() != "success"
    ):
        return
    target = _row_recovery_target(row, now=now)
    if (
        not 0 <= (now.date() - target).days <= DAILY_RESULT_RECOVERY_MAX_AGE_DAYS
        or not _row_matches_target_trade_date(row, target.isoformat())
    ):
        return

    from integrations.qmt.datadir_import import load_minute_partition_receipts
    from server.common.qmt_datadir_result import SHA64

    try:
        receipt = load_minute_partition_receipts(engine, [target], decision_known_at=now).get(target)
    except Exception as exc:
        logger.warning("QMT minute scope check unavailable for %s: %s", target, type(exc).__name__)
        return
    if receipt is None or receipt["status"] != "COMPLETE":
        return
    published_hash = str(receipt["detail"].get("full_market_manifest_hash") or "")
    current_hash = str(receipt["current_daily_manifest_hash"] or "")
    if (SHA64.fullmatch(published_hash) is None or SHA64.fullmatch(current_hash) is None
            or published_hash == current_hash):
        return
    # A durable hash mismatch is proof of unconsumed input even when the new
    # capture began before the old minute run. The normal claim and retry rules
    # still own the attempt after it leaves the successful state.
    row["_dependency_recovery_due"] = True
    row.pop("_dependency_latest_at", None)


def _governance_database_retry_allowed(
    engine, *, trade_date: str, build_sha: str, score_run_uid: str, now: datetime,
) -> tuple[bool, str]:
    """Bound automatic retries using terminal attempts and the exact published score."""
    from server.common.daily_delivery_control import load_published_analysis_receipt

    unavailable = (False, "governance_database_retry_evidence_unavailable")
    reason = "GOVERNANCE_DATABASE_TRANSIENT"
    current = now.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None) if now.tzinfo else now
    if not re.fullmatch(r"[0-9a-f]{32}", score_run_uid or ""):
        return unavailable
    try:
        scope = daily_session_identity(trade_date, runtime_contract_build_sha(expected_build_sha=build_sha))
        with engine.connect() as connection:
            receipt = load_published_analysis_receipt(
                connection, trade_date, decision_at=current, run_uid=score_run_uid,
            )
            score_hash = receipt["score_snapshot"]["payload_sha256"]
            published_at = datetime.fromisoformat(str(receipt["published_at"]))
            if (
                receipt["publisher_task_type"] != "analysis_fast" or receipt["trade_date"] != trade_date
                or receipt["run_uid"] != score_run_uid or receipt["build_sha"] != build_sha
                or not re.fullmatch(r"[0-9a-f]{64}", score_hash or "") or score_hash == "0" * 64
                or published_at.tzinfo is not None or published_at > current
            ):
                return unavailable
            attempts = connection.execute(text("""
                SELECT /*+ MAX_EXECUTION_TIME(3000) */ a.status AS stage_status, a.started_at, a.finished_at,
                    a.lease_owner, h.scheduler_instance_id, h.status AS audit_status, h.exit_code,
                    h.finished_at AS audit_finished_at, h.build_sha, h.task_type, SUBSTR(h.output, 1, 60000) AS output
                FROM st_daily_stage_attempt AS a
                LEFT JOIN st_scheduled_task_history AS h ON h.run_uid=a.scheduler_run_uid
                WHERE a.session_uid=:session_uid AND a.stage_name='strategy_governance_daily'
                  AND a.shard_id='main' AND a.error_code=:reason
                  AND (h.build_sha=:build_sha OR h.build_sha IS NULL)
                  AND (a.finished_at>=:published_at OR a.finished_at IS NULL)
                ORDER BY a.fencing_token DESC LIMIT 4
            """), {
                "session_uid": scope["session_uid"], "reason": reason,
                "build_sha": build_sha, "published_at": published_at,
            }).mappings().all()
    except Exception:
        return unavailable

    completed_attempts = 0
    for attempt in attempts:
        started = _coerce_datetime(attempt["started_at"])
        stage_finished = _coerce_datetime(attempt["finished_at"])
        audit_finished = _coerce_datetime(attempt["audit_finished_at"])
        if (
            attempt["stage_status"] != "BLOCKED" or attempt["audit_status"] != "blocked"
            or attempt["exit_code"] != 2 or attempt["build_sha"] != build_sha
            or attempt["task_type"] != "strategy_governance_daily"
            or not attempt["lease_owner"] or attempt["lease_owner"] != attempt["scheduler_instance_id"]
            or started is None or stage_finished is None or audit_finished is None
            or not started <= audit_finished <= stage_finished <= current
        ):
            return unavailable
        payloads = {
            canonical_sha256(payload): payload
            for payload in _iter_scheduler_output_payloads(attempt["output"])
            if payload.get("reason_code") == reason
            and payload.get("schema") != "probiga.scheduler-transient-block.v1"
        }
        if len(payloads) != 1:
            return unavailable
        payload = next(iter(payloads.values()))
        proof = payload.get("blocking_record")
        if (
            payload.get("status") != "blocked" or payload.get("orchestration_status") != "NOT_READY"
            or payload.get("retryable") is not True or payload.get("target_trade_date") != trade_date
            or not isinstance(proof, dict)
        ):
            return unavailable
        previous_uid = proof.get("analysis_run_uid")
        previous_sha = proof.get("analysis_score_snapshot_sha256")
        if (
            not isinstance(previous_uid, str) or not re.fullmatch(r"[0-9a-f]{32}", previous_uid)
            or previous_uid == "0" * 32
            or not isinstance(previous_sha, str) or not re.fullmatch(r"[0-9a-f]{64}", previous_sha)
            or previous_sha == "0" * 64
        ):
            return unavailable
        if previous_uid != score_run_uid:
            # An older owner may have terminalized while this score was being
            # published. Its explicitly different input has its own budget.
            if started > published_at:
                return unavailable
            continue
        if previous_sha != score_hash:
            return unavailable
        completed_attempts += 1

    if completed_attempts >= 2:
        return False, "governance_database_retry_exhausted"
    if len(attempts) == 4:
        return unavailable
    return True, "ready"


def _strategy_pipeline_dependencies_ready(
    row: dict, engine, now: datetime
) -> tuple[bool, str]:
    task_type = str(row.get("task_type") or "").strip()
    if (task_type == "strategy_governance_daily" or (
            task_type == "analysis_fast" and row.get("_release_analysis_recovery_requested") is True
            and row.get("_release_analysis_research_mode") is not True)):
        from server.common.formal_score_recovery import reusable_initial_source_runs

        try:
            frozen = reusable_initial_source_runs(
                engine, trade_date=str(row.get("_scheduler_target_trade_date") or ""),
                build_sha=_scheduler_build_commit_sha(), decision_at=now,
            )
        except Exception as exc:
            return False, f"formal_recovery_inputs:{type(exc).__name__}"
        if frozen is not None and (
            (task_type == "analysis_fast" and frozen["publisher_build_sha"] != _scheduler_build_commit_sha())
            or (task_type == "strategy_governance_daily" and frozen["publisher_build_sha"] == _scheduler_build_commit_sha())
        ):
            row["_strategy_inputs_ready_at"] = frozen["decision_at"]
            row["_strategy_inputs_run_uids"] = dict(frozen["source_runs"])
            if task_type == "strategy_governance_daily":
                row["_strategy_inputs_ready_at"] = frozen["available_at"]
                row["_strategy_inputs_run_uids"]["analysis_fast"] = frozen["publisher_run_uid"]
            return True, "verified_frozen_formal_inputs"
    if task_type == RESEARCH_POOL_TASK_TYPE:
        if row.get("_research_pool_dependencies_ready") is True:
            return True, "ready"
        return False, str(
            row.get("_scheduler_target_block_reason")
            or "research_pool_dependencies_not_ready"
        )
    hot_dependencies = _HOT_RANK_PIPELINE_DEPENDENCIES.get(task_type)
    evidence_dependencies = _DAILY_ANALYSIS_EVIDENCE_DEPENDENCIES.get(
        task_type
    )
    if (
        task_type not in {"analysis_fast", "strategy_governance_daily"}
        and hot_dependencies is None
        and evidence_dependencies is None
    ):
        return True, "not_applicable"
    dependency_types = (
        set(hot_dependencies or ()) | {task_type}
        if hot_dependencies is not None
        else (
            set(evidence_dependencies or ()) | {task_type}
            if evidence_dependencies is not None
            else {
                "qmt_announcement_pit",
                "capital_flow_batch_fast",
                "analysis_fast",
            }
        )
    )
    placeholders = ",".join(
        f":dependency_{index}" for index, _ in enumerate(sorted(dependency_types))
    )
    params = {
        f"dependency_{index}": dependency
        for index, dependency in enumerate(sorted(dependency_types))
    }
    expected_trade_date = str(
        row.get("_scheduler_target_trade_date") or ""
    ).strip()
    finance_history = None
    announcement_history = row.get("_certified_initial_announcement_history")
    if evidence_dependencies is not None:
        try:
            parsed_expected_trade_date = date.fromisoformat(
                expected_trade_date
            )
        except ValueError:
            return False, "target_trade_date_invalid"
        if parsed_expected_trade_date.isoformat() != expected_trade_date:
            return False, "target_trade_date_invalid"
    try:
        with engine.connect() as connection:
            task_rows = [
                dict(item)
                for item in connection.execute(
                    text(
                        "SELECT task_type, enabled, last_triggered_at, "
                        "last_run_status, last_run_output, id FROM st_scheduled_tasks "
                        f"WHERE task_type IN ({placeholders}) "
                        "ORDER BY task_type, id"
                    ),
                    params,
                ).mappings()
            ]
            if evidence_dependencies is not None:
                component_build_shas = _dependency_component_build_shas(
                    connection, dependency_types,
                    local_build_sha=_scheduler_build_commit_sha(),
                )
                if "stock_finance" in evidence_dependencies:
                    finance_history = _load_completed_stock_finance_history(
                        connection, target=expected_trade_date,
                        current_linux_build_sha=component_build_shas["linux"], decision_at=now,
                    )
                if announcement_history is None and task_type in {"analysis_fast", "strategy_governance_daily"}:
                    announcement_history = _load_certified_initial_announcement_history(
                        connection, target=expected_trade_date,
                        linux_build_sha=component_build_shas["linux"], decision_at=now,
                    )
                history_rows = [
                    dict(item)
                    for item in connection.execute(
                        text(
                            "SELECT history.id AS history_id, "
                            "history.run_uid, history.task_type, "
                            "history.run_at, history.finished_at, "
                            "history.status, history.exit_code, "
                            "history.output, history.build_sha "
                            "FROM st_scheduled_task_history AS history "
                            f"WHERE history.task_type IN ({placeholders}) "
                            "AND history.run_at >= :history_start "
                            "AND history.run_at < :history_end "
                            "ORDER BY history.task_type, history.id DESC"
                        ),
                        {
                            **params,
                            "history_start": datetime.combine(
                                parsed_expected_trade_date,
                                datetime_time.min,
                            ),
                            "history_end": datetime.combine(
                                now.date() + timedelta(days=1),
                                datetime_time.min,
                            ),
                        },
                    ).mappings()
                ]
    except Exception as exc:
        return False, f"dependency_query_failed:{type(exc).__name__}"
    if hot_dependencies is not None:
        # Exclude the downstream task's own earlier run when checking whether upstream sources are ready for re-execution.
        upstream_hot_rows = [
            r for r in task_rows if str(r.get("task_type") or "").strip().lower() != task_type
        ]
        return evaluate_hot_rank_pipeline_dependencies(
            task_type, upstream_hot_rows, now=now
        )
    if evidence_dependencies is not None:
        expected_task_counts = {
            dependency: sum(
                1 for item in task_rows
                if str(item.get("task_type") or "") == dependency
            )
            for dependency in evidence_dependencies
        }
        duplicate_task = next(
            (
                dependency for dependency, count in expected_task_counts.items()
                if count != 1
            ),
            None,
        )
        if duplicate_task:
            return False, f"{duplicate_task}:missing_or_duplicate"
        if finance_history and not any(
            item.get("task_type") == "stock_finance" and item.get("id") == finance_history["task_id"]
            for item in task_rows
        ):
            return False, "stock_finance:history_task_mismatch"
        if announcement_history and not any(
            item.get("task_type") == "qmt_announcement_pit" and item.get("id") == announcement_history["task_id"]
            for item in task_rows
        ):
            return False, "qmt_announcement_pit:history_task_mismatch"
        expected_build_sha = _scheduler_build_commit_sha()
        latest_histories = _latest_daily_histories_for_target(
            history_rows,
            expected_trade_date=expected_trade_date,
            expected_build_sha=expected_build_sha,
            component_build_shas=component_build_shas,
            completed_stock_finance_history=finance_history,
            certified_initial_announcement_history=announcement_history,
        )
        downstream_history = latest_histories.get(task_type)
        selected_histories = [
            latest_histories[dependency]
            for dependency in evidence_dependencies
            if dependency in latest_histories
        ]
        if downstream_history is not None and row.get("_dependency_recovery_due") is not True:
            selected_histories.append(downstream_history)
        ready, reason = evaluate_immutable_daily_dependency_histories(
            task_type,
            selected_histories,
            now=now,
            expected_trade_date=expected_trade_date,
            expected_build_sha=expected_build_sha,
            component_build_shas=component_build_shas,
            completed_stock_finance_history=finance_history,
            certified_initial_announcement_history=announcement_history,
        )
        if ready and task_type == "strategy_governance_daily" and _daily_delivery_requires_production_runtime():
            ready, reason = _governance_database_retry_allowed(
                engine, trade_date=expected_trade_date, build_sha=expected_build_sha,
                score_run_uid=latest_histories["analysis_fast"]["run_uid"], now=now,
            )
        if ready and announcement_history is not None:
            row["_certified_initial_announcement_history"] = announcement_history
        if ready and "qmt_stock_daily_canonical" in evidence_dependencies:
            try:
                current = now
                if current.tzinfo is not None:
                    current = current.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
                with engine.connect() as connection:
                    daily_truth = load_qmt_daily_market_truth(
                        connection,
                        start_date=expected_trade_date,
                        end_date=expected_trade_date,
                        decision_known_at=current,
                    )
            except Exception as exc:
                return False, f"qmt_stock_daily_canonical:{type(exc).__name__}"
            if (
                "target_turnover_snapshot" in evidence_dependencies
                and isinstance(getattr(daily_truth, "run_id", None), str)
                and daily_truth.run_id
            ):
                turnover_evidence = _history_validation_evidence(
                    latest_histories["target_turnover_snapshot"].get("output")
                )
                turnover_replay = str(
                    turnover_evidence.get("replay_output")
                    if turnover_evidence else ""
                )
                turnover_payloads = [
                    item for item in _iter_scheduler_output_payloads(turnover_replay)
                    if isinstance(item.get("authority_proof_identity"), str)
                    and item.get("authority_proof_identity")
                ]
                if (
                    turnover_payloads
                    and turnover_payloads[-1]["authority_proof_identity"]
                    != daily_truth.run_id
                ):
                    return False, "target_turnover_snapshot:stale_daily_manifest"
        if ready and task_type == "analysis_fast":
            # Only these exact, validated terminal histories decide whether the
            # planned cutoff was missed. A newer optional collector is irrelevant.
            inputs_ready_at = max(
                _coerce_datetime(latest_histories[dependency]["finished_at"])
                for dependency in evidence_dependencies
            )
            if inputs_ready_at > now.replace(microsecond=0):
                return False, "formal_pool_inputs_waiting_for_cutoff_second"
            row["_strategy_inputs_ready_at"] = inputs_ready_at
            row["_strategy_inputs_run_uids"] = {
                dependency: str(latest_histories[dependency]["run_uid"])
                for dependency in sorted(evidence_dependencies)
            }
        return ready, reason
    return evaluate_strategy_pipeline_dependencies(task_type, task_rows, now=now)


def _is_formal_initial_analysis(row: dict) -> bool:
    return row.get("task_type") == "analysis_fast" and row.get("_scheduler_pipeline_phase") == "INITIAL"


def _task_timeout_minutes(
    row: dict,
    *,
    now: datetime | None = None,
) -> int | None:
    task_type = str(row.get("task_type") or "").strip()
    if task_type in _FROZEN_SCHEDULED_TASK_TYPES:
        current = now or _now_shanghai_naive()
        if current.tzinfo is not None:
            current = current.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
        deadline = datetime.combine(
            current.date(), STRATEGY_POOL_PREMARKET_PUBLICATION_DEADLINE if task_type == PREMARKET_POOL_TASK
            else datetime_time.fromisoformat(PREMARKET_ANNOUNCEMENT_DECISION_TIME),
        )
        return max(1, int((deadline - current).total_seconds() // 60))
    if task_type == "analysis_premarket_external":
        current = now or _now_shanghai_naive()
        deadline = datetime.combine(current.date(), datetime_time(9, 30))
        return max(1, min(5, int((deadline - current.replace(tzinfo=None)).total_seconds() // 60)))
    if task_type in {"notice_eastmoney", "stock_finance"}:
        # These Linux collectors persist resumable checkpoints. A stalled
        # attempt must terminate and release its claim so automatic recovery
        # can continue the remaining work instead of renewing RUNNING forever.
        return max(1, DEFAULT_TASK_TIMEOUT_MINUTES)
    if _is_formal_initial_analysis(row):
        return max(1, LONG_TASK_TIMEOUT_MINUTES)
    if (
        task_type == "analysis_fast"
        and str(row.get("_trigger_source") or "").strip().lower() == "release_catchup"
    ):
        # Bound release_catchup analysis_fast runs so a broken catch-up cannot
        # hold the exclusive lane into the morning 08:30/08:45/09:26 window.
        return 60
    # Selection tasks retain their existing ownership and lease policy; recovery tasks stay bounded to 180 min.
    if task_type in UNLIMITED_SELECTION_TASK_TYPES:
        return None
    if task_type in DAILY_RESULT_RECOVERY_TASK_TYPES:
        return 180
    script_path = str(row.get("script_path") or "").replace("\\", "/").strip()
    interval_minutes = int(row.get("interval_minutes") or 0)
    current = now or _now_shanghai_naive()
    if _is_acquisition_quality_check(row):
        # A blocked DB read must release the shared delivery worker promptly.
        # The next periodic run supplies a retry; overlapping runs are still
        # prevented by the ordinary task claim and scheduler history lease.
        return 2
    if task_type == "linux_recent_data_gap_repair":
        # A full dated Sina fallback at four requests/second takes 25 minutes
        # for 6,000 stocks. Allow ten minutes for primary failure, retries and
        # verified publication so one atomic daily partition can converge.
        return 35
    if task_type in {
        "qmt_local_history_2024", "qmt_local_gap_repair_execute",
        "qmt_canonical_history_gap_repair",
    } or script_path in {
        "tools/run_guojin_qmt_full_market_history.py",
        "tools/run_guojin_qmt_full_market_history_2024.py",
    }:
        return None
    if interval_minutes > 0:
        base_timeout = max(
            FAST_TASK_TIMEOUT_MINUTES,
            min(DEFAULT_TASK_TIMEOUT_MINUTES, interval_minutes * 3),
        )
    elif task_type in LONG_RUNNING_TASK_TYPES or script_path in LONG_RUNNING_PATH_PARTS:
        base_timeout = LONG_TASK_TIMEOUT_MINUTES
    elif task_type in FAST_RUNNING_TASK_TYPES:
        base_timeout = FAST_TASK_TIMEOUT_MINUTES
    else:
        base_timeout = DEFAULT_TASK_TIMEOUT_MINUTES

    return base_timeout


def _is_standard_research_pool(row: dict) -> bool:
    return bool(
        row.get("task_type") == "trading_v3_research_pool"
        and str(row.get("script_path") or "").replace("\\", "/")
        == "tools/run_trading_v3_research_pool.py"
        and not str(row.get("script_args") or "").strip()
        and not str(row.get("date_param") or "").strip()
        and int(row.get("interval_minutes") or 0) == 0
    )


def _research_waits_for_notice_acquisition(
    row: dict, rows: list[dict], *, now: datetime,
) -> bool:
    """Keep an exclusive research run from occupying a pending acquisition slot.

    This does not authorize acquisition. Both tasks still use the normal host,
    release, due-time and worker-claim checks in the dispatch loop.
    """
    if not _is_standard_research_pool(row):
        return False
    for acquisition in rows:
        if (
            acquisition.get("task_type") != "notice_eastmoney_historical_repair"
            or not acquisition.get("enabled", True)
            or _should_skip_task_for_host(acquisition)
            or strategy_governance_task_block_reason(acquisition)
            or not _release_build_catchup_pending(acquisition)
        ):
            continue
        if (
            acquisition.get("last_run_status") == "blocked"
            and not _task_status_is_retryable(acquisition)
        ):
            continue
        if (
            _release_build_catchup_allowed(acquisition, now=now)
            or _notice_history_continuation_started_at(acquisition, now=now) is not None
        ):
            return True
        if acquisition.get("_release_catchup_authorized") is not True:
            interval = int(acquisition.get("interval_minutes") or 0)
            reference = _coerce_datetime(acquisition.get("last_triggered_at")) or _coerce_datetime(
                acquisition.get("last_run_at")
            )
            if interval > 0:
                if reference is None or (now - reference).total_seconds() >= interval * 60:
                    return True
            elif _cron_due(acquisition, now=now):
                return True
    return False


def _scheduler_task_sort_key(row: dict, *, now: datetime) -> tuple[int, float, int]:
    """Order due tasks by how long they have been waiting.

    The scheduler used to scan rows in ``sort_order`` and launch the first
    due task.  With a single worker, a one-minute realtime task at the top of
    the list could therefore starve a 15/30-minute minute-data task forever.
    Due tasks are now ordered by overdue seconds; the oldest due task gets the
    worker slot first, while not-yet-due tasks remain at the end.
    """
    task_type = str(row.get("task_type") or "").strip()
    if row.get("_release_analysis_recovery_requested") is True:
        # An explicit operator recovery has a durable request id and complete
        # local-data proof.  Do not let repeated optional release catch-ups
        # consume a single scheduler worker indefinitely ahead of it.
        return (0, -9 * 24 * 60 * 60.0, int(row.get("id") or 0))
    if str(row.get("last_run_status") or "").strip().lower() == "queued":
        # Operator-queued manual runs must not be starved behind background retries.
        return (0, -8.8 * 24 * 60 * 60.0, int(row.get("id") or 0))
    if (
        task_type == "analysis_fast"
        and row.get("_release_analysis_research_mode") is not True
        and (
            row.get("_dependency_recovery_due") is True
            or _release_build_catchup_allowed(row, now=now)
            or _cron_due(row, now=now)
        )
    ):
        # The validated prerequisites are checked again before dispatch.
        return (0, -8.5 * 24 * 60 * 60.0, int(row.get("id") or 0))
    bounded_acquisition_repair = task_type in {
        "linux_recent_data_gap_repair",
        "notice_eastmoney_historical_repair",
    }
    if (
        _is_standard_research_pool(row)
        and _cron_due(row, now=now)
    ):
        # Deliver a due observation pool before bulk release replays. Raw gap
        # repair remains first; ordinary worker limits and claims still apply.
        return (0, -7.5 * 24 * 60 * 60.0, int(row.get("id") or 0))
    if _release_build_catchup_allowed(row, now=now):
        if bounded_acquisition_repair:
            # Bounded/resumable raw gaps must not queue behind long optional
            # provider catch-up. Keep the existing slots and worker model.
            return (0, -8 * 24 * 60 * 60.0, int(row.get("id") or 0))
        if str(row.get("task_type") or "") in DAILY_RESULT_CORE_TASK_TYPES:
            return (0, -7.25 * 24 * 60 * 60.0, int(row.get("id") or 0))
        # New-build proofs are finite release work.  Give them priority over
        # recurring realtime tasks while preserving stable task-id ordering.
        return (0, -7 * 24 * 60 * 60.0, int(row.get("id") or 0))
    interval_minutes = int(row.get("interval_minutes") or 0)
    if interval_minutes > 0:
        reference = _coerce_datetime(row.get("last_triggered_at")) or _coerce_datetime(row.get("last_run_at"))
        if reference is None:
            overdue_seconds = float(interval_minutes * 60)
        else:
            overdue_seconds = (now - reference).total_seconds() - interval_minutes * 60
        if overdue_seconds < 0:
            return (1, 0.0, int(row.get("id") or 0))
        if bounded_acquisition_repair and not _release_build_catchup_pending(row):
            return (0, -8 * 24 * 60 * 60.0, int(row.get("id") or 0))
        return (0, -overdue_seconds, int(row.get("id") or 0))

    if not _cron_due(row, now=now):
        return (1, 0.0, int(row.get("id") or 0))
    if bounded_acquisition_repair and not _release_build_catchup_pending(row):
        # Recent-data maintenance deliberately has no release replay. Its
        # ordinary cron still needs the raw-data priority; otherwise the
        # exclusive research job wins first and strands resumable acquisition.
        return (0, -8 * 24 * 60 * 60.0, int(row.get("id") or 0))
    if str(row.get("task_type") or "") in DAILY_RESULT_CORE_TASK_TYPES:
        return (0, -7.25 * 24 * 60 * 60.0, int(row.get("id") or 0))
    cron_minute = _parse_hhmm(str(row.get("cron_time") or "17:10"))
    current_minute = now.hour * 60 + now.minute
    overdue_seconds = max(0, current_minute - (cron_minute or current_minute)) * 60
    return (0, -float(overdue_seconds), int(row.get("id") or 0))


class _FormalAnalysisProgressTimeout(subprocess.TimeoutExpired):
    def __init__(self, reason: str, seconds: float, stage: str, done: int, total: int):
        super().__init__("analysis_fast", seconds)
        self.audit_message = f"{reason}: stage={stage} done={done}/{total} budget_seconds={int(seconds)}"


def _read_formal_analysis_progress(
    path: Path, *, run_uid: str, trade_date: str,
) -> tuple[str, int, int, int] | None:
    try:
        if not stat.S_ISREG(path.lstat().st_mode):
            return None
        with path.open("rb") as stream:
            raw = stream.read(16 * 1024 + 1)
        if len(raw) > 16 * 1024:
            return None
        value = json.loads(raw)
    except (OSError, ValueError):
        return None
    if (
        not isinstance(value, dict)
        or value.get("schema") != "probiga.analysis-execution-progress.v1"
        or value.get("run_uid") != run_uid
        or value.get("trade_date") not in (None, trade_date)
    ):
        return None
    stage = value.get("stage")
    percent = value.get("percent")
    if (
        not isinstance(stage, str) or re.fullmatch(r"[a-z][a-z0-9_]{0,63}", stage) is None
        or type(percent) is not int or not 0 <= percent <= 100
    ):
        return None
    done_key, total_key = {
        "load_kline_chunk": ("kline_feature_chunk", "kline_feature_chunk_count"),
        "build_execution_risk": ("execution_risk_done", "execution_risk_total"),
        "validate_turnover_inputs": ("turnover_validation_done", "turnover_validation_total"),
    }.get(stage, ("done", "total"))
    done, total = value.get(done_key), value.get(total_key)
    if type(done) is not int or type(total) is not int or not 0 <= done <= total:
        done = total = 0
    return stage, percent, done, total


def _wait_for_formal_analysis_child(
    proc: subprocess.Popen, *, progress_path: Path, run_uid: str,
    trade_date: str, timeout_seconds: float, clock=time.monotonic,
) -> tuple[str, str]:
    stall_seconds = 30 * 60
    began = last_advance = clock()
    stage, done, total = "starting", 0, 0
    highest_percent = -1
    seen: dict[str, tuple[int, int]] = {}
    while True:
        marker = _read_formal_analysis_progress(progress_path, run_uid=run_uid, trade_date=trade_date)
        current = clock()
        if marker is not None:
            observed_stage, percent, observed_done, observed_total = marker
            prior = seen.get(observed_stage)
            advanced = (
                percent > highest_percent
                or (percent == highest_percent and (
                    prior is None
                    or (observed_done > prior[0] and prior[1] in (0, observed_total))
                ))
            )
            if advanced:
                highest_percent = percent
                seen[observed_stage] = observed_done, observed_total
                stage, done, total = observed_stage, observed_done, observed_total
                last_advance = current
        remaining = began + timeout_seconds - current
        stall_remaining = last_advance + stall_seconds - current
        if remaining <= 0:
            raise _FormalAnalysisProgressTimeout("FORMAL_ANALYSIS_OVERALL_DEADLINE", timeout_seconds, stage, done, total)
        if stall_remaining <= 0:
            raise _FormalAnalysisProgressTimeout("FORMAL_ANALYSIS_NO_PROGRESS", stall_seconds, stage, done, total)
        try:
            return proc.communicate(timeout=min(15, remaining, stall_remaining))
        except subprocess.TimeoutExpired:
            # communicate() preserves output across timed waits. A heartbeat or
            # an unchanged progress file cannot extend the exact child's budget.
            continue


def _terminate_process(proc: subprocess.Popen | None) -> None:
    if not proc or proc.poll() is not None:
        return
    try:
        if os.name == "nt":
            # Kill the full Windows process tree so timed-out tasks cannot orphan grandchildren holding DB locks/pipes
            try:
                subprocess.run(
                    ["taskkill", "/T", "/F", "/PID", str(int(proc.pid))],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=5,
                    check=False,
                )
            except Exception:
                proc.kill()
        else:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except Exception as exc:
        logger.debug("primary process termination failed, retrying with kill: %s", exc)
        try:
            proc.kill()
        except Exception as kill_exc:
            logger.warning("failed to terminate process pid=%s: %s", getattr(proc, "pid", None), kill_exc)


def _terminate_process_and_confirm(
    proc: subprocess.Popen | None,
    *,
    timeout_seconds: float = 5.0,
) -> bool:
    """Terminate one exact child and confirm that it is no longer alive."""
    if proc is None or proc.poll() is not None:
        return False
    _terminate_process(proc)
    try:
        proc.wait(timeout=max(0.1, float(timeout_seconds)))
    except subprocess.TimeoutExpired:
        return False
    except Exception as exc:
        logger.warning(
            "failed to confirm scheduler child termination pid=%s: %s",
            getattr(proc, "pid", None),
            exc,
        )
        return False
    return proc.poll() is not None


def _drain_exited_formal_analysis_child(proc: subprocess.Popen) -> tuple[str, str]:
    if proc.poll() is None:
        raise RuntimeError("formal analysis child exit is unconfirmed")
    try:
        return proc.communicate(timeout=2)
    except subprocess.TimeoutExpired as exc:
        # A descendant may still hold an inherited pipe after the exact child
        # exited. POSIX communicate uses no background readers; close our ends.
        if os.name != "nt":
            for stream in (proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()
        return tuple(
            value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value or ""
            for value in (exc.output, exc.stderr)
        )


def _task_stop_requested(task_id: int) -> bool:
    with _running_lock:
        return int(task_id) in _stop_requested_task_ids


def _task_timeout_requested(task_id: int) -> bool:
    with _running_lock:
        return int(task_id) in _timeout_requested_task_ids


def _task_stop_message(task_id: int) -> str:
    with _running_lock:
        service_stop = int(task_id) in _service_stop_requested_task_ids
    return (
        "调度服务停止；子进程已确认退出。"
        if service_stop else "用户手动停止；子进程已确认退出。"
    )


def request_stop_owned_scheduler_task(
    task_id: int,
    *,
    timeout_seconds: float = 5.0,
    reason: str = "manual",
) -> dict[str, object]:
    """Stop only an exact child owned by this process, or fail closed.

    The standalone scheduler is another process even when it runs on the same
    host.  Its child cannot be proven or controlled through this process-local
    registry.  The owning worker persists ``stopped`` and closes the matching
    audit row only after termination is confirmed.
    """
    task_id = int(task_id)
    if reason not in {"manual", "scheduler_shutdown"}:
        raise ValueError("scheduler stop reason is invalid")
    with _running_lock:
        if task_id in _timeout_pending_task_ids or task_id in _timeout_requested_task_ids:
            return {
                "accepted": False,
                "status": "timeout_in_progress",
                "task_id": task_id,
                "process_killed": False,
            }
        if task_id in _stop_pending_task_ids or task_id in _stop_requested_task_ids:
            return {
                "accepted": False,
                "status": "stop_in_progress",
                "task_id": task_id,
                "process_killed": False,
            }
        proc = _running_procs.get(task_id)
        history_run_uid = str(_running_history_uids.get(task_id) or "").strip()
        locally_owned = (
            task_id in _running_task_ids
            and proc is not None
            and proc.poll() is None
            and bool(history_run_uid)
        )
        if not locally_owned:
            return {
                "accepted": False,
                "status": "not_owned_by_api_process",
                "task_id": task_id,
                "process_killed": False,
            }
        _stop_pending_task_ids.add(task_id)

    if not _terminate_process_and_confirm(proc, timeout_seconds=timeout_seconds):
        with _running_lock:
            _stop_pending_task_ids.discard(task_id)
        return {
            "accepted": False,
            "status": "stop_not_confirmed",
            "task_id": task_id,
            "process_killed": False,
        }

    with _running_lock:
        still_exact_owner = (
            _running_procs.get(task_id) is proc
            and task_id in _running_task_ids
            and str(_running_history_uids.get(task_id) or "").strip()
            == history_run_uid
        )
        _stop_pending_task_ids.discard(task_id)
        if still_exact_owner:
            _stop_requested_task_ids.add(task_id)
            if reason == "scheduler_shutdown":
                _service_stop_requested_task_ids.add(task_id)
    if not still_exact_owner:
        return {
            "accepted": False,
            "status": "stop_raced_with_terminal_state",
            "task_id": task_id,
            "process_killed": False,
        }

    return {
        "accepted": True,
        "status": "stop_requested",
        "task_id": task_id,
        "job_id": history_run_uid,
        "process_killed": True,
    }


def _cleanup_stale_running_tasks(engine) -> int:
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT id, task_name, task_type, script_path, interval_minutes, "
                    "last_run_at, last_triggered_at, last_run_output "
                    "FROM st_scheduled_tasks "
                    "WHERE last_run_status = 'running'"
                )
            ).mappings().all()
    except Exception as exc:
        logger.warning("僵尸检测异常: %s", exc)
        return 0

    now = _now_shanghai_naive()
    cleaned = 0
    for row in rows:
        data = dict(row)
        # The scheduler table is shared by the Linux production host and the
        # Windows QMT bridge.  A process registry is necessarily host-local,
        # so this scheduler must never time out or fail a task owned by the
        # other host merely because it cannot see that host's child process.
        if _should_skip_task_for_host(data):
            continue
        started_at = _coerce_datetime(data.get("last_run_at")) or _coerce_datetime(data.get("last_triggered_at"))
        if not started_at:
            continue
        age_minutes = int((now - started_at).total_seconds() / 60)
        task_id = int(data["id"])
        # A service restart drops the process registry but does not prove the
        # old child died.  Releasing the database claim here could start a
        # second copy of the same writer while the first one is still alive.
        # Keep the task claimed and require operator/service-manager evidence
        # instead of inventing a terminal state.
        with _running_lock:
            has_local_process = task_id in _running_procs
            registered_here = task_id in _running_task_ids or task_id in _running_history_uids
            registered_timeout = _running_timeout_minutes.get(task_id)
        timeout_minutes = (
            int(registered_timeout)
            if has_local_process and registered_timeout is not None
            else _task_timeout_minutes(data, now=now)
        )
        interrupted_by_restart = (
            started_at < _scheduler_started_at and not has_local_process
        )
        if interrupted_by_restart:
            if (
                _reconcile_task_from_terminal_history(engine, data, started_at)
                or _recover_interrupted_manual_claim(engine, data, started_at)
                or (
                    timeout_minutes is not None
                    and age_minutes >= timeout_minutes + STALE_RUNNING_GRACE_MINUTES
                    and _release_unaudited_restart_claim(engine, data, started_at)
                )
            ):
                with _running_lock:
                    _running_procs.pop(task_id, None)
                    _running_history_uids.pop(task_id, None)
                    _running_task_ids.discard(task_id)
                    _core_running_task_ids.discard(task_id)
                    _fast_lane_running_task_ids.discard(task_id)
                    _bulk_history_running_task_ids.discard(task_id)
                    _provider_maintenance_running_task_ids.discard(task_id)
                    _quote_lane_running_task_ids.discard(task_id)
                    _alert_lane_running_task_ids.discard(task_id)
                    _delivery_lane_running_task_ids.discard(task_id)
                    _exclusive_running_task_ids.discard(task_id)
                cleaned += 1
                continue
            task_name = data.get("task_name") or task_id
            waiting_lease = False
            try:
                with engine.connect() as _lconn:
                    _hrow = _lconn.execute(
                        text(
                            "SELECT run_uid, task_id, task_name, task_type, run_at, "
                            "host_name, scheduler_instance_id, build_sha, trigger_source, output "
                            "FROM st_scheduled_task_history "
                            "WHERE task_id=:tid AND status='running' ORDER BY id DESC LIMIT 1"
                        ),
                        {"tid": task_id},
                    ).mappings().first()
                    if _hrow and str(_hrow.get("host_name") or "").strip() == gethostname():
                        _lease = read_task_owner_lease(dict(_hrow))
                        if _lease is not None and _coerce_datetime(_lease.get("lease_until")) is not None:
                            waiting_lease = _coerce_datetime(_lease.get("lease_until")) >= now
            except Exception:
                waiting_lease = False
            if waiting_lease:
                logger.info(
                    "服务重启后等待原同机进程租约到期后自动回收: %s (id=%s, started=%s)",
                    task_name,
                    task_id,
                    started_at,
                )
            else:
                logger.error(
                    "服务重启后发现归属不明的运行任务，保持 running 并禁止重跑: "
                    "%s (id=%s, started=%s)",
                    task_name,
                    task_id,
                    started_at,
                )
            continue
        # A separate API process may have claimed the run after this daemon
        # started. Only the exact expired lease and a dead owner permit recovery.
        if not has_local_process and not registered_here:
            if (now - started_at).total_seconds() > TASK_OWNER_LEASE_SECONDS:
                cleaned += int(_recover_interrupted_manual_claim(
                    engine, data, started_at, require_lease=True,
                ))
            continue
        if (
            timeout_minutes is None
            or age_minutes < timeout_minutes + STALE_RUNNING_GRACE_MINUTES
        ):
            continue

        task_id = int(data["id"])
        task_name = data.get("task_name") or task_id
        logger.warning(
            "检测到超时任务: %s (id=%s, started=%s, age=%dm, timeout=%dm), 自动清理",
            task_name,
            task_id,
            started_at,
            age_minutes,
            timeout_minutes,
        )
        with _running_lock:
            proc = _running_procs.get(task_id)
            history_run_uid = str(_running_history_uids.get(task_id) or "").strip()
            locally_owned = (
                task_id in _running_task_ids
                and proc is not None
                and proc.poll() is None
                and bool(history_run_uid)
                and task_id not in _stop_pending_task_ids
                and task_id not in _stop_requested_task_ids
                and task_id not in _timeout_pending_task_ids
                and task_id not in _timeout_requested_task_ids
            )
            if locally_owned:
                _timeout_pending_task_ids.add(task_id)
        if not locally_owned:
            logger.error(
                "超时任务缺少当前实例的精确进程与审计归属，保持 running: "
                "%s (id=%s)",
                task_name,
                task_id,
            )
            continue
        if not _terminate_process_and_confirm(proc):
            with _running_lock:
                _timeout_pending_task_ids.discard(task_id)
            logger.error(
                "超时任务终止未确认，保持 running 且不释放抢占: %s (id=%s)",
                task_name,
                task_id,
            )
            continue
        with _running_lock:
            still_exact_owner = (
                _running_procs.get(task_id) is proc
                and task_id in _running_task_ids
                and str(_running_history_uids.get(task_id) or "").strip()
                == history_run_uid
            )
            _timeout_pending_task_ids.discard(task_id)
            if still_exact_owner:
                _timeout_requested_task_ids.add(task_id)
        if not still_exact_owner:
            logger.info(
                "超时终止确认时任务已由原执行线程自然收口: %s (id=%s)",
                task_name,
                task_id,
            )
            continue
        # The exact owning worker is the sole terminal-state writer.  It will
        # observe the timeout request after communicate() returns, persist the
        # timeout against the same audit run, then release all local slots.
        cleaned += 1
    return cleaned


def _windows_pid_is_absent(owner_pid: int) -> bool:
    """Prove one Windows owner is absent or has exited, without terminate access."""

    process_query_limited_information = 0x1000
    error_invalid_parameter = 87
    try:
        win_dll = getattr(ctypes, "WinDLL", None)
        if win_dll is None:
            return False
        kernel32 = win_dll("kernel32", use_last_error=True)
        open_process = kernel32.OpenProcess
        open_process.argtypes = [ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong]
        open_process.restype = ctypes.c_void_p
        close_handle = kernel32.CloseHandle
        close_handle.argtypes = [ctypes.c_void_p]
        close_handle.restype = ctypes.c_int
        ctypes.set_last_error(0)
        process_handle = open_process(
            process_query_limited_information,
            False,
            owner_pid,
        )
        if process_handle:
            try:
                get_exit_code = kernel32.GetExitCodeProcess
                get_exit_code.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_ulong)]
                get_exit_code.restype = ctypes.c_int
                exit_code = ctypes.c_ulong(259)
                # An exited process can retain a kernel object while another
                # owner holds a handle. OpenProcess alone does not prove life.
                return bool(get_exit_code(process_handle, ctypes.byref(exit_code))) and exit_code.value != 259
            finally:
                close_handle(process_handle)
        return ctypes.get_last_error() == error_invalid_parameter
    except (AttributeError, OSError, TypeError, ValueError):
        return False


def _owner_pid_is_absent(instance_id: object, *, host_name: str) -> bool:
    """Prove that one exact local scheduler/API owner PID no longer exists."""

    match = re.fullmatch(rf"{re.escape(host_name)}-([1-9][0-9]*)", str(instance_id or ""))
    if match is None:
        return False
    owner_pid = int(match.group(1))
    if owner_pid == os.getpid():
        return False
    if os.name == "nt":
        return _windows_pid_is_absent(owner_pid)
    if os.name != "posix":
        return False
    try:
        os.kill(owner_pid, 0)
    except ProcessLookupError:
        return True
    except (PermissionError, OSError):
        return False
    return False


def _scheduler_output_build_shas(value: object) -> frozenset[str]:
    builds: set[str] = set()
    for payload in _iter_scheduler_output_payloads(value):
        for field in ("build_sha", "release_id"):
            build_sha = str(payload.get(field) or "").strip().lower()
            if re.fullmatch(r"[0-9a-f]{40}", build_sha):
                builds.add(build_sha)
    return frozenset(builds)


def _task_history_lock_index(connection) -> str:
    # A PRIMARY reverse scan locked newer histories belonging to other tasks.
    return (" FORCE INDEX (idx_scheduled_task_history_task_run)"
            if connection.dialect.name == "mysql" else "")


def _reconcile_task_from_terminal_history(
    engine,
    row: dict,
    started_at: datetime,
) -> bool:
    """Converge a split task row only from one exact finished history."""

    task_id = int(row["id"])
    task_type = str(row.get("task_type") or "").strip()
    now = _now_shanghai_naive()
    try:
        with engine.begin() as connection:
            history_index = _task_history_lock_index(connection)
            suffix = (
                " FOR UPDATE"
                if str(connection.dialect.name).lower() != "sqlite"
                else ""
            )
            active_histories = connection.execute(
                text(
                    f"SELECT run_uid FROM st_scheduled_task_history{history_index} "
                    "WHERE task_id=:task_id AND status='running' "
                    f"ORDER BY id DESC LIMIT 2{suffix}"
                ),
                {"task_id": task_id},
            ).mappings().all()
            if active_histories:
                return False
            terminal_rows = [
                dict(item)
                for item in connection.execute(
                    text(
                        "SELECT id, run_uid, task_id, task_type, run_at, "
                        "finished_at, status, duration, exit_code, host_name, "
                        "scheduler_instance_id, build_sha, trigger_source, "
                        f"output FROM st_scheduled_task_history{history_index} "
                        "WHERE task_id=:task_id "
                        f"ORDER BY id DESC LIMIT 2{suffix}"
                    ),
                    {"task_id": task_id},
                ).mappings().all()
            ]
            if not terminal_rows:
                return False
            history = terminal_rows[0]
            history_run_at = _coerce_datetime(history.get("run_at"))
            history_finished_at = _coerce_datetime(
                history.get("finished_at")
            )
            history_status = str(history.get("status") or "").strip().lower()
            history_build = str(history.get("build_sha") or "").strip().lower()
            history_run_uid = str(history.get("run_uid") or "").strip().lower()
            if (
                history_run_at is None
                or history_finished_at is None
                or history_finished_at < history_run_at
                or history_finished_at > now
                or abs((history_run_at - started_at).total_seconds()) > 1
                or str(history.get("task_type") or "").strip() != task_type
                or re.fullmatch(r"[0-9a-f]{32,64}", history_run_uid) is None
                or re.fullmatch(r"[0-9a-f]{40}", history_build) is None
                or not supports_trigger_source(
                    task_type, str(history.get("trigger_source") or "").strip(),
                )
                or not str(history.get("host_name") or "").strip()
                or not str(
                    history.get("scheduler_instance_id") or ""
                ).strip()
                or history_status
                not in (_PIPELINE_TERMINAL_STATUSES | {"skipped"})
            ):
                return False
            task_dates = _scheduler_output_target_dates(
                row.get("last_run_output")
            )
            history_dates = _scheduler_output_target_dates(
                history.get("output")
            )
            if task_dates and history_dates and task_dates != history_dates:
                return False
            task_builds = _scheduler_output_build_shas(
                row.get("last_run_output")
            )
            history_builds = _scheduler_output_build_shas(
                history.get("output")
            )
            prior_build = (
                str(terminal_rows[1].get("build_sha") or "").strip().lower()
                if len(terminal_rows) >= 2 else ""
            )
            # Legacy claims left the previous run's receipt in last_run_output;
            # a failed/skipped current run with no receipt of its own must not
            # stay pinned to running merely because last_run_output matches the
            # immediately preceding history row's build SHA.
            stale_prior_task_output = (
                history_status not in {"success", "degraded"}
                and not history_builds
                and bool(prior_build)
                and task_builds == frozenset({prior_build})
            )
            if (
                (
                    task_builds
                    and not stale_prior_task_output
                    and task_builds != frozenset({history_build})
                )
                or (
                    history_builds
                    and history_builds != frozenset({history_build})
                )
            ):
                return False
            if history_status in {"success", "degraded"}:
                evidence = _history_validation_evidence(history.get("output"))
                if (
                    evidence is None
                    or evidence.get("status") != history_status
                    or str(evidence.get("run_uid") or "").lower()
                    != history_run_uid
                    or str(evidence.get("task_type") or "") != task_type
                    or str(evidence.get("build_sha") or "").lower()
                    != history_build
                ):
                    return False
            active_attempts = connection.execute(
                text(
                    "SELECT scheduler_run_uid, status, lease_until "
                    "FROM st_daily_stage_attempt "
                    "WHERE stage_name=:stage_name AND status='RUNNING' "
                    f"ORDER BY fencing_token DESC LIMIT 2{suffix}"
                ),
                {"stage_name": task_type},
            ).mappings().all()
            if any(
                (
                    _coerce_datetime(item.get("lease_until")) is None
                    or _coerce_datetime(item.get("lease_until")) >= now
                )
                for item in active_attempts
            ):
                return False
            seal_core = {
                "schema": "probiga.scheduler-terminal-task-reconcile.v1",
                "task_id": task_id,
                "task_type": task_type,
                "run_uid": history_run_uid,
                "build_sha": history_build,
                "status": history_status,
                "run_at": history_run_at.replace(microsecond=0).isoformat(
                    sep=" "
                ),
                "finished_at": history_finished_at.replace(
                    microsecond=0
                ).isoformat(sep=" "),
                "target_dates": sorted(history_dates),
                "history_output_sha256": _history_digest(
                    history.get("output")
                ),
            }
            marker = {
                **seal_core,
                "reconcile_sha256": canonical_sha256(seal_core),
            }
            marker_line = json.dumps(
                marker,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
            reconciled_output = _redact_history_output(
                str(history.get("output") or "").rstrip()
                + "\n"
                + marker_line
            )
            result = connection.execute(
                text(
                    "UPDATE st_scheduled_tasks SET "
                    "last_run_status=:status, last_run_output=:output, "
                    "last_run_duration=:duration, updated_at=:updated_at "
                    "WHERE id=:task_id AND last_run_status='running' "
                    "AND last_run_at=:started_at "
                    "AND last_triggered_at=:last_triggered_at"
                ),
                {
                    "task_id": task_id,
                    "started_at": started_at,
                    "last_triggered_at": row.get("last_triggered_at"),
                    "status": history_status,
                    "output": reconciled_output,
                    "duration": max(0, int(history.get("duration") or 0)),
                    "updated_at": now,
                },
            )
            if int(getattr(result, "rowcount", 0) or 0) != 1:
                return False
    except Exception as exc:
        logger.warning(
            "Terminal scheduler task reconciliation failed closed: "
            "id=%s error=%s",
            task_id,
            type(exc).__name__,
        )
        return False
    logger.warning(
        "Reconciled split scheduler task from exact terminal history: "
        "id=%s run_uid=%s status=%s build=%s",
        task_id,
        history_run_uid,
        history_status,
        history_build,
    )
    return True


def _release_unaudited_restart_claim(engine, row: dict, started_at: datetime) -> bool:
    """Release a RUNNING summary that has no audit at all after a restart.

    Every current claim commits its leased history row in the same transaction,
    so a claim with no running audit and no audit at/after its start came from
    a crashed or legacy launcher. The restart already stopped this host's
    process group (systemd KillMode=control-group / Windows Job tree), and the
    caller requires the task's own timeout to have elapsed. Production
    2026-11-21: news_sync stayed RUNNING for 8 days in exactly this state.
    """
    task_id = int(row["id"])
    now = _now_shanghai_naive()
    try:
        with engine.begin() as connection:
            history_index = _task_history_lock_index(connection)
            suffix = "" if str(connection.dialect.name).lower() == "sqlite" else " FOR UPDATE"
            audits = connection.execute(text(
                f"SELECT run_uid FROM st_scheduled_task_history{history_index} "
                "WHERE task_id=:task_id AND (status='running' OR run_at>=:since) "
                f"LIMIT 1{suffix}"
            ), {"task_id": task_id, "since": started_at - timedelta(seconds=1)}).first()
            if audits is not None:
                return False
            released = connection.execute(text(
                "UPDATE st_scheduled_tasks SET last_run_status='failed', "
                "last_run_output=:output, last_run_duration=:duration, updated_at=:now "
                "WHERE id=:task_id AND last_run_status='running' "
                "AND last_run_at=:started_at AND last_triggered_at=:last_triggered_at"
            ), {
                "task_id": task_id,
                "started_at": started_at,
                "last_triggered_at": row.get("last_triggered_at"),
                "duration": max(0, int((now - started_at).total_seconds())),
                "now": now,
                "output": (
                    "INTERRUPTED_UNAUDITED_CLAIM: RUNNING summary had no run audit; "
                    f"claimed_at={started_at.isoformat(sep=' ')}; "
                    f"scheduler_restarted_at={_scheduler_started_at.isoformat(sep=' ')}; "
                    "released_for_scheduler_catchup=true"
                ),
            })
            if int(getattr(released, "rowcount", 0) or 0) != 1:
                return False
    except Exception as exc:
        logger.warning("无审计运行占用释放失败，保持 running: id=%s error=%s", task_id, type(exc).__name__)
        return False
    logger.warning("已释放重启前遗留的无审计运行占用: id=%s claimed_at=%s", task_id, started_at)
    return True


def _windows_boot_started_at() -> datetime | None:
    """Return corroborated OS boot time in the task-history timezone.

    Wall-clock history alone cannot prove a reboot. Require both Windows CIM
    boot evidence and kernel uptime to agree; clock changes or read failures
    leave the writer claim held.
    """
    if os.name != "nt":
        return None
    try:
        shell = Path(os.environ["SystemRoot"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
        result = subprocess.run(
            [str(shell), "-NoProfile", "-NonInteractive", "-Command",
             "(Get-CimInstance Win32_OperatingSystem -ErrorAction Stop).LastBootUpTime.ToUniversalTime().ToString('o')"],
            capture_output=True, text=True, timeout=10, check=True,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        boot = datetime.fromisoformat(result.stdout.strip())
        if boot.tzinfo is None:
            return None
        boot = boot.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.GetTickCount64.argtypes = []
        kernel.GetTickCount64.restype = ctypes.c_ulonglong
        uptime = int(kernel.GetTickCount64()) / 1000.0
        now = _now_shanghai_naive()
        if uptime < 60 or boot > _scheduler_started_at:
            return None
        if abs((now - boot).total_seconds() - uptime) > 120:
            return None
        return boot
    except Exception as exc:
        logger.warning("Windows boot evidence unavailable; retain same-build claims: %s", exc)
        return None


def _recover_interrupted_manual_claim(
    engine,
    row: dict,
    started_at: datetime,
    *,
    require_lease: bool = False,
) -> bool:
    """Release an expired exact-run lease only after its owner has exited.

    A generic missing process registry is not sufficient evidence: another
    host may still own the writer.  Recovery is allowed only when the durable
    running history identifies only manual/scheduled owners on this host,
    New audits have a renewable run lease even for a manual launcher that is
    not a standalone scheduler. Unleased historical audits still require the
    established previous-build/OS-boot evidence. Every PID must be absent;
    a live or reused PID prevents recovery even after the lease expires.
    """

    task_id = int(row["id"])
    host_name = gethostname()
    try:
        current_build = _scheduler_build_commit_sha()
        with engine.begin() as connection:
            history_index = _task_history_lock_index(connection)
            history_rows = [
                dict(item)
                for item in connection.execute(
                    text(
                        "SELECT run_uid, task_id, task_name, task_type, run_at, status, host_name, "
                        "scheduler_instance_id, build_sha, trigger_source, output "
                        f"FROM st_scheduled_task_history{history_index} "
                        "WHERE task_id=:task_id AND status='running' "
                        "ORDER BY run_at DESC, id DESC LIMIT 101 FOR UPDATE"
                    ),
                    {"task_id": task_id},
                ).mappings().all()
            ]
            if not history_rows or len(history_rows) > 100:
                return False
            newest_started = _coerce_datetime(history_rows[0].get("run_at"))
            if newest_started is not None and newest_started < started_at - timedelta(seconds=1):
                # Resolve the latest durable identity before releasing a
                # summary whose timestamp differs from the running audit.
                terminal = connection.execute(text(
                    f"SELECT run_uid,task_type,run_at,finished_at,status FROM st_scheduled_task_history{history_index} "
                    "WHERE task_id=:task_id ORDER BY id DESC LIMIT 1 FOR UPDATE"
                ), {"task_id": task_id}).mappings().first()
                # The latest audit identifies the claim. Older launchers wrote
                # the task summary after inserting that audit, so its time can
                # differ without there being another business run.
                latest_is_running_claim = bool(
                    terminal and terminal.get("run_uid") == history_rows[0].get("run_uid")
                    and terminal.get("status") == "running"
                    and terminal.get("task_type") == row.get("task_type")
                )
                terminal_finished = _coerce_datetime(terminal.get("finished_at")) if terminal else None
                if (not latest_is_running_claim and (not terminal
                        or terminal.get("task_type") != row.get("task_type")
                        or _coerce_datetime(terminal.get("run_at")) != started_at
                        or terminal.get("status") not in _PIPELINE_TERMINAL_STATUSES
                        or terminal_finished is None or terminal_finished < started_at)):
                    return False
            recovered = []
            boot_checked = False
            boot_started_at = None
            for index, history in enumerate(history_rows):
                history_started_at = _coerce_datetime(history.get("run_at"))
                previous_build = str(history.get("build_sha") or "").strip().lower()
                instance_id = str(history.get("scheduler_instance_id") or "").strip()
                run_uid = str(history.get("run_uid") or "").strip()
                trigger_source = str(history.get("trigger_source") or "").strip()
                if (
                    not run_uid or run_uid in {item["run_uid"] for item in recovered}
                    or not supports_trigger_source(
                        str(history.get("task_type") or "").strip(), trigger_source,
                    )
                    or str(history.get("host_name") or "").strip() != host_name
                    or history_started_at is None
                    or history_started_at > started_at + timedelta(seconds=1)
                    or re.fullmatch(r"[0-9a-f]{40}", previous_build) is None
                ):
                    return False
                owner_lease = read_task_owner_lease(history)
                if require_lease and (history.get("task_type") != row.get("task_type")
                                      or (index == 0 and history_started_at != started_at)):
                    return False
                if (require_lease or trigger_source == "manual_ladder") and owner_lease is None:
                    return False
                owner_evidence = "previous_build"
                if owner_lease is not None:
                    if not task_owner_lease_expired(history, now=_now_shanghai_naive()):
                        return False
                    stages = connection.execute(text(
                        "SELECT lease_until FROM st_daily_stage_attempt "
                        "WHERE scheduler_run_uid=:run_uid AND status='RUNNING' FOR UPDATE"
                    ), {"run_uid": run_uid}).mappings().all()
                    if any(_coerce_datetime(stage.get("lease_until")) is None
                           or _coerce_datetime(stage["lease_until"]) >= _now_shanghai_naive()
                           for stage in stages):
                        return False
                    owner_evidence = "expired_exact_run_lease:" + owner_lease["lease_until"].isoformat()
                elif previous_build == current_build:
                    if trigger_source == "release_catchup":
                        # Release catch-up runs synchronously in a short-lived
                        # helper outside the daemon process registry.  Its
                        # instance id still contains the actual owner PID, so
                        # absence is sufficient after a short launch grace.
                        if (
                            _now_shanghai_naive() - history_started_at
                            < timedelta(seconds=30)
                        ):
                            return False
                        owner_evidence = "release_catchup_owner_gone"
                    else:
                        if not boot_checked:
                            boot_started_at = _windows_boot_started_at()
                            boot_checked = True
                        if (boot_started_at is None or
                                history_started_at >= boot_started_at - timedelta(minutes=1)):
                            return False
                        owner_evidence = "previous_windows_boot:" + boot_started_at.isoformat()
                if not _owner_pid_is_absent(instance_id, host_name=host_name):
                    return False
                recovered.append({"run_uid": run_uid, "output": (
                    "INTERRUPTED_OWNER_GONE: exact scheduler task owner exited "
                    f"before completion; previous_instance={instance_id}; "
                    f"previous_build={previous_build}; current_build={current_build}; "
                    f"owner_evidence={owner_evidence}; "
                    "released_for_scheduler_catchup=true"
                )})
            # Validate every owner before changing any history. Old duplicate
            # claims must not strand the newest claim forever, but one live or
            # unknown owner still prevents the entire recovery transaction.
            for recovered_run in recovered:
                history_update = connection.execute(text(
                    "UPDATE st_scheduled_task_history SET finished_at=NOW(), status='failed', "
                    "duration=GREATEST(0, TIMESTAMPDIFF(SECOND, run_at, NOW())), "
                    "exit_code=NULL, output=:output WHERE run_uid=:run_uid AND status='running'"
                ), recovered_run)
                if int(getattr(history_update, "rowcount", 0) or 0) != 1:
                    raise RuntimeError("manual history recovery cardinality mismatch")
            output = recovered[0]["output"]
            task_update = connection.execute(
                text(
                    "UPDATE st_scheduled_tasks SET last_run_status='failed', "
                    "last_run_output=:output, "
                    "last_run_duration=GREATEST(0, TIMESTAMPDIFF(SECOND, "
                    "last_run_at, NOW())), updated_at=NOW() "
                    "WHERE id=:task_id AND last_run_status='running' "
                    "AND last_run_at=:started_at"
                ),
                {
                    "task_id": task_id,
                    "started_at": started_at,
                    "output": output,
                },
            )
            if int(getattr(task_update, "rowcount", 0) or 0) != 1:
                raise RuntimeError("manual task recovery cardinality mismatch")
    except Exception as exc:
        logger.warning("中断的手工任务恢复失败，保持 running: id=%s error=%s", task_id, exc)
        return False

    logger.warning(
        "已恢复精确死亡进程遗留的任务占用: id=%s previous_instance=%s",
        task_id,
        instance_id,
    )
    return True


def _is_acquisition_quality_check(row: dict) -> bool:
    """Narrowly identify the immutable read-only observation command.

    This only affects scheduling/timeouts, never writer or release authority.
    A task type alone cannot give an arbitrary script the closed-day exemption.
    """
    return (
        str(row.get("task_type") or "").strip() == "acquisition_quality_check"
        and str(row.get("script_path") or "").replace("\\", "/").strip()
        == "tools/data_quality_check.py"
        and str(row.get("script_args") or "").split()
        == ["--acquisition", "--json", "--fail-on-warn"]
        and not str(row.get("date_param") or "").strip()
    )


def _should_skip_non_trading_day(
    row: dict,
    engine,
    now: datetime | None = None,
) -> bool | None:
    """Return True to skip, False to run, or None to defer for calendar data.

    Deferring leaves the cron task unclaimed, so the next scheduler poll can
    retry after a calendar truncate/refill or transient lookup failure.  This
    avoids both a false-success skip and an early briefing built from stale
    market data.
    """
    if _is_acquisition_quality_check(row):
        # Calendar outages and closed days are exactly what this observer
        # needs to inspect, not a reason to mark it skipped-success.
        return False
    now = now or _now_shanghai_naive()
    task_type = str(row.get("task_type") or "").strip()
    script_path = str(row.get("script_path") or "").replace("\\", "/").strip()
    script_args = str(row.get("script_args") or "").strip()

    market_day_sensitive = task_type in NON_TRADING_DAY_SKIP_TYPES or (
        script_path in NON_TRADING_DAY_SKIP_PATHS
        and (
            script_args.startswith("sm_")
            or script_args.startswith("st_a_list")
            or "stock_" in script_args
            or "index_" in script_args
            or "concept_" in script_args
            or "quality" in task_type
        )
    )
    if not market_day_sensitive:
        return False

    target_day = _row_recovery_target(row, now=now)
    trade_day = _is_trade_day(engine, target_day)
    if trade_day is None:
        return None
    return not trade_day


def _mark_non_trading_day_skip(row: dict, engine, now: datetime) -> None:
    # Calendar eligibility is a scheduling observation, not an executed run.
    # Keep the last real receipt (including a failure) and its execution time.
    # Advancing only the scheduling cursor prevents a due task being checked
    # on every poll throughout a closed session.
    expected = {column: row.get(column) for column in (
        "last_run_status", "last_run_at", "last_triggered_at"
    )}
    predicates = [
        f"({column}=:{column} OR ({column} IS NULL AND :{column} IS NULL))"
        for column in expected
    ]
    with engine.begin() as connection:
        connection.execute(text(
            "UPDATE st_scheduled_tasks SET last_triggered_at=:observed_at "
            "WHERE id=:task_id AND (last_run_status IS NULL OR last_run_status<>'running') "
            "AND " + " AND ".join(predicates)
        ), {**expected, "task_id": int(row["id"]), "observed_at": now})


def _claim_task_run(row: dict, engine) -> bool:
    """Atomically claim a scheduled task before launching a worker.

    The in-process lock prevents duplicate launches in one Python process. This
    database claim prevents two scheduler processes from launching the same task
    at the same time.
    """
    if _scheduler_stopping or (
        _windows_scheduler_lease is not None and not _windows_scheduler_lease.authorized()
    ):
        return False
    return claim_scheduler_task_run(
        engine,
        int(row["id"]),
        expected_last_run_status=row.get("last_run_status"),
        expected_last_run_at=row.get("last_run_at"),
        expected_last_triggered_at=row.get("last_triggered_at"),
        require_expected_state=True,
    )


def _claim_task_run_with_audit(row: dict, engine, *, run_uid: str) -> tuple[bool, str | None]:
    # A crash or failed audit must roll back the claim as well. Every owner
    # uses the existing atomic path; no unaudited RUNNING summary may escape.
    history_uid = _task_history_start(engine, row, run_uid=run_uid, claim_first=True)
    return history_uid is not None, history_uid


def _build_task_args(row: dict, script_path: str, today: str) -> list[str]:
    return build_scheduler_task_args(row, script_path, today)


def _release_catchup_closed_target_date(
    engine,
    *,
    now: datetime | None = None,
    task_type: str = "",
    close_ready_time: datetime_time | None = None,
) -> str:
    """Resolve one DB-authoritative closed session or fail without guessing."""

    ready_time = close_ready_time or release_catchup_closed_ready_time(task_type)
    try:
        target = authoritative_closed_trade_date(
            engine,
            now=now,
            close_ready_time=ready_time,
        )
        parsed = date.fromisoformat(str(target or ""))
    except Exception as exc:
        raise RuntimeError(
            "release catch-up authoritative closed target date is unavailable"
        ) from exc
    if parsed.isoformat() != target:
        raise RuntimeError(
            "release catch-up authoritative closed target date is unavailable"
        )
    return target


class ReleaseCatchupDataBlocked(RuntimeError):
    """A release replay cannot yet bind a current-only source to today."""


def _release_catchup_current_snapshot_date(
    engine,
    *,
    task_type: str,
    now: datetime,
) -> str:
    """Prove a current-only source is in today's own publication window."""

    current = now
    if current.tzinfo is not None:
        current = current.astimezone(PRODUCTION_TIMEZONE)
    if task_type == "qmt_index_current" and _should_skip_outside_intraday_window(
        {"task_type": task_type}, current,
    ):
        raise ReleaseCatchupDataBlocked(
            "release catch-up current-snapshot publication window is not open"
        )
    ready_time = RELEASE_CATCHUP_CURRENT_SNAPSHOT_READY_TIMES.get(task_type)
    if ready_time is None:
        raise ReleaseCatchupDataBlocked(
            "release catch-up current-snapshot task is unclassified"
        )
    try:
        published_session = authoritative_closed_trade_date(
            engine,
            now=current,
            close_ready_time=ready_time,
        )
        parsed = date.fromisoformat(str(published_session or ""))
    except Exception as exc:
        raise ReleaseCatchupDataBlocked(
            "release catch-up current-snapshot publication authority is unavailable"
        ) from exc
    run_date = current.date().isoformat()
    if parsed.isoformat() != published_session or published_session != run_date:
        raise ReleaseCatchupDataBlocked(
            "release catch-up current-snapshot publication window is not open"
        )
    return run_date


def _release_catchup_previous_session_target_date(
    engine,
    *,
    now: datetime,
) -> str:
    """Resolve the session before the bound execution date without fallback."""

    current = now
    if current.tzinfo is not None:
        current = current.astimezone(PRODUCTION_TIMEZONE)
    try:
        target = authoritative_elapsed_trade_date(engine, now=current)
        parsed = date.fromisoformat(str(target or ""))
    except Exception as exc:
        raise ReleaseCatchupDataBlocked(
            "release catch-up previous-session authority is unavailable"
        ) from exc
    if parsed.isoformat() != target or target >= current.date().isoformat():
        raise ReleaseCatchupDataBlocked(
            "release catch-up previous-session authority is unavailable"
        )
    return target


def _attach_release_catchup_expected_targets(
    engine,
    rows: list[dict],
    *,
    now: datetime,
) -> bool:
    """Bind date-sensitive release rows to this poll's authoritative target.

    The binding is recomputed before every scheduler sort.  In particular, an
    18:00 Shanghai closed-session rollover invalidates a 17:59 success receipt
    even when its build SHA is unchanged.  Calendar lookup failure blocks only
    the affected release rows and never falls back to the host calendar.
    """

    current = now
    if current.tzinfo is not None:
        current = current.astimezone(PRODUCTION_TIMEZONE)
    selected = [
        row
        for row in rows
        if str(row.get("task_type") or "").strip()
        in RELEASE_CATCHUP_EXACT_TARGET_TASK_TYPES
    ]
    selected_ids = {id(row) for row in selected}
    for row in rows:
        required = id(row) in selected_ids
        row["_release_expected_target_required"] = required
        if required:
            row["_release_expected_target_available"] = False
            row["_release_expected_target_date"] = ""
        row["_membership_ordinary_snapshot_available"] = False
    if not selected:
        return True

    resolved: dict[str, str] = {
        "current": current.date().isoformat(),
    }
    failures: dict[str, str] = {}
    closed_task_types = sorted(
        {
            str(row.get("task_type") or "").strip()
            for row in selected
            if str(row.get("task_type") or "").strip()
            in RELEASE_CATCHUP_CLOSED_TARGET_TASK_TYPES
            and not (
                str(row.get("task_type") or "").strip()
                in DAILY_RESULT_RECOVERY_TASK_TYPES
                and row.get("_scheduler_target_available") is True
            )
        }
    )
    for task_type in closed_task_types:
        category = f"closed:{task_type}"
        try:
            resolved[category] = _release_catchup_closed_target_date(
                engine,
                now=current,
                task_type=task_type,
            )
        except Exception as exc:
            failures[category] = type(exc).__name__
    if any(
        str(row.get("task_type") or "").strip()
        in RELEASE_CATCHUP_PREVIOUS_SESSION_TARGET_TASK_TYPES
        for row in selected
    ):
        try:
            resolved["previous"] = (
                _release_catchup_previous_session_target_date(
                    engine,
                    now=current,
                )
            )
        except Exception as exc:
            failures["previous"] = type(exc).__name__

    for row in selected:
        task_type = str(row.get("task_type") or "").strip()
        category = (
            f"closed:{task_type}"
            if task_type in RELEASE_CATCHUP_CLOSED_TARGET_TASK_TYPES
            else "previous"
            if task_type in RELEASE_CATCHUP_PREVIOUS_SESSION_TARGET_TASK_TYPES
            else "current"
        )
        recovery_target = (
            str(row.get("_scheduler_target_trade_date") or "").strip()
            if task_type in DAILY_RESULT_RECOVERY_TASK_TYPES
            and row.get("_scheduler_target_available") is True
            else ""
        )
        target = recovery_target or str(resolved.get(category) or "")
        if target:
            row["_release_expected_target_available"] = True
            row["_release_expected_target_date"] = target
        if task_type in RELEASE_CATCHUP_RUN_DATE_SNAPSHOT_TASK_TYPES:
            try:
                _release_catchup_current_snapshot_date(
                    engine,
                    task_type=task_type,
                    now=current,
                )
                row["_release_current_snapshot_window_open"] = True
            except ReleaseCatchupDataBlocked:
                row["_release_current_snapshot_window_open"] = False
    membership_rows = [
        row for row in rows
        if str(row.get("task_type") or "").strip()
        == _QMT_MEMBERSHIP_TASK_TYPE
    ]
    if membership_rows:
        try:
            with engine.connect() as connection:
                snapshot_rows = connection.execute(text("""
                    SELECT snapshot_date, source, quality_status
                    FROM qmt_membership_snapshot_run
                    WHERE snapshot_date=:snapshot_date
                      AND source=:source
                      AND quality_status='QMT_VALIDATED'
                    LIMIT 2
                """), {
                    "snapshot_date": current.date().isoformat(),
                    "source": _QMT_MEMBERSHIP_PROVIDER,
                }).mappings().all()
            snapshot_available = len(snapshot_rows) == 1
        except Exception as exc:
            snapshot_available = False
            logger.warning(
                "QMT membership ordinary-publisher state is unavailable; "
                "publisher remains fail-closed due: %s",
                type(exc).__name__,
            )
        for row in membership_rows:
            row["_membership_ordinary_snapshot_available"] = (
                snapshot_available
            )
    if failures:
        logger.warning(
            "Release catch-up target authority is unavailable; fail closed: %s",
            ",".join(
                f"{category}={error}"
                for category, error in sorted(failures.items())
            ),
        )
    return not failures


def _membership_ordinary_publish_due(row: dict, *, now: datetime) -> bool:
    """Prioritize the 15:12 publisher while today's snapshot is absent."""

    if (
        str(row.get("task_type") or "").strip()
        != _QMT_MEMBERSHIP_TASK_TYPE
        or row.get("_membership_ordinary_snapshot_available") is True
    ):
        return False
    cron_min = _parse_hhmm(str(row.get("cron_time") or "15:12"))
    if cron_min is None or now.hour * 60 + now.minute < cron_min:
        return False
    last_triggered = _coerce_datetime(row.get("last_triggered_at"))
    if last_triggered is None or last_triggered.date() < now.date():
        return True
    if last_triggered.date() > now.date():
        return False
    if last_triggered.hour * 60 + last_triggered.minute < cron_min:
        # In particular, a 15:10 read-only release BLOCK must not consume the
        # ordinary 15:12 publisher slot or impose release backoff on it.
        return True
    retry_at = _cron_retry_reference(row, fallback=last_triggered)
    return (
        now - retry_at
    ).total_seconds() >= CRON_RETRY_INTERVAL_MINUTES * 60


def _stock_minute_postclose_target_date(engine, *, now: datetime) -> str:
    """Select a closed stock session; the minute publisher proves finality."""

    current = now
    if current.tzinfo is not None:
        current = current.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
    try:
        target = authoritative_stock_minute_trade_date(engine, now=current)
        parsed = date.fromisoformat(str(target or ""))
        if (
            parsed.isoformat() != target
            or parsed > current.date()
            or (
                parsed == current.date()
                and current.time() < STOCK_MINUTE_CAPTURE_READY_TIME
            )
        ):
            raise ValueError("stock minute target is not closed")
    except Exception as exc:
        raise ReleaseCatchupDataBlocked(
            "stock minute closed-session authority is unavailable"
        ) from exc
    return target


def _task_dispatch_date(
    row: dict,
    engine,
    *,
    now: datetime | None = None,
) -> str:
    task_type = str(row.get("task_type") or "").strip()
    trigger_source = str(row.get("_trigger_source") or "").strip()
    current = now or datetime.now(PRODUCTION_TIMEZONE)
    if current.tzinfo is not None:
        current = current.astimezone(PRODUCTION_TIMEZONE)
    scheduler_target = str(
        row.get("_scheduler_target_trade_date") or ""
    ).strip()
    if scheduler_target:
        try:
            parsed_scheduler_target = date.fromisoformat(scheduler_target)
        except ValueError as exc:
            raise RuntimeError(
                "scheduler target trade date is invalid"
            ) from exc
        if parsed_scheduler_target.isoformat() != scheduler_target:
            raise RuntimeError("scheduler target trade date is invalid")
        return scheduler_target
    if task_type in _FROZEN_SCHEDULED_TASK_TYPES:
        target = authoritative_elapsed_trade_date(engine, now=current)
        if not target:
            raise RuntimeError("premarket announcement prior exchange session is unavailable")
        return target
    if task_type == "daily_pool":
        return authoritative_closed_trade_date(engine, now=current)
    if task_type == "north_flow_daily":
        from server.common.northbound_disclosure import NORTHBOUND_CLOSE_READY_TIME

        return authoritative_closed_trade_date(engine, now=current, close_ready_time=NORTHBOUND_CLOSE_READY_TIME)
    if task_type == "free_index_daily_canonical":
        return authoritative_closed_trade_date(engine, now=current, close_ready_time=datetime_time(15, 35))
    if task_type in {
        "qmt_stock_minute_canonical",
        "stock_minute",
        "stock_minute_flow",
    }:
        return _stock_minute_postclose_target_date(engine, now=current)
    if task_type in FINALIZED_MINUTE_TASK_TYPES:
        return _release_catchup_previous_session_target_date(engine, now=current)
    if task_type in RELEASE_EXPLICIT_TRADE_DATE_TARGET_TASK_TYPES:
        return _release_catchup_closed_target_date(
            engine,
            now=current,
            task_type=task_type,
        )
    if (
        trigger_source == "release_catchup"
        and task_type in RELEASE_CATCHUP_AUTHORITATIVE_DATE_TASK_TYPES
    ):
        return _release_catchup_closed_target_date(
            engine,
            now=current,
            task_type=task_type,
        )
    if (
        trigger_source == "release_catchup"
        and task_type in RELEASE_CATCHUP_RUN_DATE_SNAPSHOT_TASK_TYPES
    ):
        return _release_catchup_current_snapshot_date(
            engine,
            task_type=task_type,
            now=current,
        )
    return current.date().isoformat()


def _task_argument_row(
    row: dict,
    *,
    now: datetime,
    target_date: str,
    engine=None,
) -> dict:
    """Bind formal analysis to one Shanghai execution/decision wall clock."""

    task_type = str(row.get("task_type") or "").strip()
    if task_type == "analysis_morning_strict":
        raise RuntimeError("retired analysis task has no publication authority")
    if task_type in {PREMARKET_EXTERNAL_TASK_TYPE, PREMARKET_POOL_TASK}:
        if engine is None or str(row.get("_trigger_source") or "scheduled") != "scheduled":
            raise RuntimeError("premarket pool input requires its scheduled owner")
        slot = resolve_strategy_pool_decision_slot(
            engine, data_trade_date=target_date,
            phase="INITIAL" if task_type == PREMARKET_EXTERNAL_TASK_TYPE else "PREMARKET_REVISION",
            evaluated_at=now,
        )
        if slot.execution_session_date != slot.evaluated_at.date().isoformat():
            raise RuntimeError("premarket pool input targets a different exchange session")
        return {**row, "_scheduler_target_trade_date": target_date,
                "_scheduler_premarket_execution_session": slot.execution_session_date}
    if task_type == PREMARKET_ANNOUNCEMENT_TASK_TYPE:
        if engine is None or str(row.get("_trigger_source") or "scheduled") != "scheduled":
            raise RuntimeError("premarket announcement requires its scheduled producer")
        prior = resolve_strategy_pool_decision_slot(
            engine, data_trade_date=target_date, phase="INITIAL", evaluated_at=now,
        )
        current = prior.evaluated_at
        start = datetime.combine(
            current.date(), datetime_time.fromisoformat(PREMARKET_ANNOUNCEMENT_SOURCE_TIME), PRODUCTION_TIMEZONE,
        )
        stop = datetime.combine(
            current.date(), datetime_time.fromisoformat(PREMARKET_ANNOUNCEMENT_DECISION_TIME), PRODUCTION_TIMEZONE,
        )
        if prior.execution_session_date != current.date().isoformat() or not start <= current < stop:
            raise RuntimeError("premarket announcement is outside the next exchange session's capture window")
        return {
            **row,
            "_scheduler_target_trade_date": target_date,
            "_scheduler_premarket_source_cutoff": start.isoformat(timespec="seconds"),
            "_scheduler_premarket_decision_cutoff": stop.isoformat(timespec="seconds"),
        }
    if task_type == "analysis_premarket_external":
        if row.get("script_path") != "tools/run_premarket_theme_forecast.py":
            raise RuntimeError("retired analysis task has no publication authority")
        current = now.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None) if now.tzinfo else now
        if (str(row.get("script_args") or "").split() != ["--json"]
                or str(row.get("date_param") or "").strip()
                or str(row.get("_trigger_source") or "") not in {"", "scheduled", "manual"}
                or target_date != current.date().isoformat()
                or not datetime_time(9, 8) <= current.time() < datetime_time(9, 30)):
            raise RuntimeError("premarket theme publication requires today's registered 09:08 window")
        return {**row, "_scheduler_target_trade_date": target_date}
    if task_type in {"daily_pool", "free_index_daily_canonical", "north_flow_daily", "strategy_governance_daily"}:
        return {**row, "_scheduler_target_trade_date": target_date}
    trigger_source = str(row.get("_trigger_source") or "").strip()
    if task_type == "qmt_announcement_pit" and trigger_source == "release_catchup":
        current = now
        if current.tzinfo is not None:
            current = current.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
        try:
            parsed_target = date.fromisoformat(target_date)
        except ValueError as exc:
            raise RuntimeError("scheduler announcement target date is invalid") from exc
        if parsed_target.isoformat() != target_date or parsed_target > current.date():
            raise RuntimeError("scheduler announcement target date is invalid")
        # Recompute at dispatch: a queued same-day recovery can cross midnight.
        return {
            **row,
            "_scheduler_target_trade_date": target_date,
            "_scheduler_historical_recovery": parsed_target < current.date(),
            "_scheduler_execution_time": current.replace(microsecond=0).isoformat(),
        }
    daily_pipeline = (
        task_type in ANALYSIS_DAILY_EVIDENCE_TASK_TYPES
        or task_type == "analysis_fast"
    )
    if (
        task_type not in ANALYSIS_POOL_PUBLISHER_TASK_TYPES
        and not daily_pipeline
    ):
        return row
    current = now
    if current.tzinfo is not None:
        current = current.astimezone(PRODUCTION_TIMEZONE).replace(tzinfo=None)
    bound = current.replace(microsecond=0).isoformat(timespec="seconds")
    if daily_pipeline:
        try:
            parsed_target = date.fromisoformat(str(target_date or ""))
        except ValueError as exc:
            raise RuntimeError(
                "scheduler analysis pipeline target date is invalid"
            ) from exc
        exact_target = parsed_target.isoformat()
        if exact_target != str(target_date or ""):
            raise RuntimeError(
                "scheduler analysis pipeline target date is invalid"
            )
    result = {
        **row,
        "_scheduler_execution_time": bound,
    }
    if daily_pipeline:
        if task_type == "analysis_fast" and row.get("_release_analysis_research_mode") is not True:
            cutoff = datetime.combine(
                parsed_target, datetime_time.fromisoformat(ANALYSIS_DAILY_PIPELINE_DECISION_TIME),
            )
            if current < cutoff:
                raise RuntimeError("formal strategy pool initial cutoff has not arrived")
            result["_scheduler_dispatch_time"] = bound
            inputs_ready_at = row.get("_strategy_inputs_ready_at")
            if inputs_ready_at is not None and inputs_ready_at > current.replace(microsecond=0):
                raise RuntimeError("formal strategy pool inputs are not yet available")
            # Keep the planned cutoff for on-time inputs. Late inputs use the
            # first eligible dispatch time so the score never backdates.
            if inputs_ready_at is None or inputs_ready_at <= cutoff:
                bound = cutoff.isoformat(timespec="seconds")
            result["_scheduler_execution_time"] = bound
            result["_scheduler_pipeline_phase"] = "INITIAL"
        result["_scheduler_pipeline_decision_at"] = bound
        result["_scheduler_pipeline_target_date"] = exact_target

    if (
        trigger_source == "release_catchup"
        and task_type in RELEASE_CATCHUP_PREVIOUS_SESSION_TASK_TYPES
    ):
        result["_release_execution_time"] = bound
    return result


def _bind_release_validation_target(
    row: dict,
    engine,
    *,
    dispatch_date: str,
    now: datetime,
) -> dict:
    """Carry the exact scheduler-selected data date into durable validation."""

    if str(row.get("_trigger_source") or "").strip() != "release_catchup":
        return row
    task_type = str(row.get("task_type") or "").strip()
    if task_type in (
        RELEASE_CATCHUP_AUTHORITATIVE_DATE_TASK_TYPES
        | RELEASE_CATCHUP_CURRENT_TARGET_TASK_TYPES
    ):
        target = dispatch_date
    elif task_type in RELEASE_CATCHUP_PREVIOUS_SESSION_TASK_TYPES:
        target = _release_catchup_previous_session_target_date(
            engine,
            now=now,
        )
    else:
        return row
    return {**row, "_release_target_date": target}


def _get_task_semaphore() -> threading.Semaphore:
    global _task_semaphore
    if _task_semaphore is None:
        limit = int(get_scheduler_runtime_config()["max_concurrent_tasks"])
        _task_semaphore = threading.Semaphore(limit)
    return _task_semaphore


def _uses_bulk_history_lane(row: dict) -> bool:
    # Bound historical ingestion and asynchronous research independently of
    # foreground collection. Each host retains one bulk worker and its leases.
    return str(row.get("task_type") or "").strip() in {
        "qmt_local_history_2024",
        "qmt_local_gap_repair_execute",
        "qmt_canonical_history_gap_repair",
        "qmt_stock_daily_canonical",
        "qmt_stock_minute_canonical",
        "qmt_stock_minute_flow_canonical",
        "qmt_index_kline",
        "qmt_index_minute",
        "etf_forward_daily",
        "trading_v2_job_worker",
        "causal_replay_research",
    }


def _get_bulk_history_semaphore() -> threading.Semaphore:
    global _bulk_history_semaphore
    if _bulk_history_semaphore is None:
        _bulk_history_semaphore = threading.Semaphore(1)
    return _bulk_history_semaphore


def _uses_provider_maintenance_lane(row: dict) -> bool:
    return (
        str(row.get("task_type") or "").strip()
        in PROVIDER_MAINTENANCE_LANE_TASK_TYPES
    )


def _get_provider_maintenance_semaphore() -> threading.Semaphore:
    global _provider_maintenance_semaphore
    if _provider_maintenance_semaphore is None:
        _provider_maintenance_semaphore = threading.Semaphore(2)
    return _provider_maintenance_semaphore


def _uses_fast_lane(row: dict) -> bool:
    return str(row.get("task_type") or "").strip() in FAST_LANE_TASK_TYPES


def _uses_quote_lane(row: dict) -> bool:
    return str(row.get("task_type") or "").strip() in QUOTE_LANE_TASK_TYPES


def _uses_alert_lane(row: dict) -> bool:
    return str(row.get("task_type") or "").strip() in ALERT_LANE_TASK_TYPES


def _is_packaged_research_pool_seed_publish(row: dict) -> bool:
    return all((
        str(row.get("task_type") or "").strip()
        == "trading_v3_research_pool",
        str(row.get("script_path") or "").replace("\\", "/").strip()
        == PACKAGED_RESEARCH_POOL_SEED_SCRIPT,
        str(row.get("script_args") or "").strip()
        == PACKAGED_RESEARCH_POOL_SEED_ARGS,
        not str(row.get("date_param") or "").strip(),
    ))


def _uses_delivery_lane(row: dict) -> bool:
    # The bounded, read-only monitor must not queue behind bulk acquisition.
    # Reuse this existing lane rather than create another worker subsystem;
    # its two-minute deadline bounds any delay to a due delivery report.
    return (
        str(row.get("task_type") or "").strip() in USER_DELIVERY_LANE_TASK_TYPES
        or _is_acquisition_quality_check(row)
        or _is_packaged_research_pool_seed_publish(row)
    )


def _uses_exclusive_lane(row: dict) -> bool:
    """Keep the full-market research calculation clear of peer collectors."""

    return (
        (
            str(row.get("task_type") or "").strip() == RESEARCH_POOL_TASK_TYPE
            and not _is_packaged_research_pool_seed_publish(row)
        )
        or str(row.get("task_type") or "").strip() == "analysis_fast"
    )


def _get_fast_lane_semaphore() -> threading.Semaphore:
    global _fast_lane_semaphore
    if _fast_lane_semaphore is None:
        _fast_lane_semaphore = threading.Semaphore(1)
    return _fast_lane_semaphore


def _get_quote_lane_semaphore() -> threading.Semaphore:
    global _quote_lane_semaphore
    if _quote_lane_semaphore is None:
        _quote_lane_semaphore = threading.Semaphore(1)
    return _quote_lane_semaphore


def _get_alert_lane_semaphore() -> threading.Semaphore:
    global _alert_lane_semaphore
    if _alert_lane_semaphore is None:
        _alert_lane_semaphore = threading.Semaphore(1)
    return _alert_lane_semaphore


def _get_delivery_lane_semaphore() -> threading.Semaphore:
    global _delivery_lane_semaphore
    if _delivery_lane_semaphore is None:
        _delivery_lane_semaphore = threading.Semaphore(1)
    return _delivery_lane_semaphore


def _task_lane_semaphore(row: dict) -> threading.Semaphore:
    if _uses_bulk_history_lane(row):
        return _get_bulk_history_semaphore()
    if _uses_provider_maintenance_lane(row):
        return _get_provider_maintenance_semaphore()
    if _uses_quote_lane(row):
        return _get_quote_lane_semaphore()
    if _uses_alert_lane(row):
        return _get_alert_lane_semaphore()
    if _uses_delivery_lane(row):
        return _get_delivery_lane_semaphore()
    if _uses_fast_lane(row):
        return _get_fast_lane_semaphore()
    return _get_task_semaphore()


def _is_background_rds_maintenance_task(row: dict) -> bool:
    return str(row.get("task_type") or "").strip() in {
        "notice_eastmoney_historical_repair",
        "stock_dividend_eastmoney",
        "stock_finance_historical_repair",
    }


def _is_announcement_publisher_lock_held(engine) -> bool:
    """Bounded cached probe so background RDS maintenance yields to announcement publish."""
    if engine is None or getattr(getattr(engine, "dialect", None), "name", "") != "mysql":
        return False
    now_mono = time.monotonic()
    checked_at, cached_held = getattr(_is_announcement_publisher_lock_held, "_cache", (0.0, False))
    if checked_at > 0.0 and (now_mono - checked_at) < 30.0:
        return cached_held
    held = False
    try:
        with engine.connect() as conn:
            holder = conn.execute(
                text(
                    "SELECT /*+ MAX_EXECUTION_TIME(2000) */ IS_USED_LOCK(:lock_name)"
                ),
                {"lock_name": "probiga:qmt-announcement-pit"},
            ).scalar()
            held = holder is not None
    except Exception:
        held = False
    setattr(_is_announcement_publisher_lock_held, "_cache", (now_mono, held))
    return held


def _scheduler_lane_has_capacity(row: dict, *, max_general_tasks: int) -> bool:
    """Return lane capacity while ``_running_lock`` is held by the caller."""
    if _exclusive_running_task_ids and not _uses_alert_lane(row):
        return False
    if _uses_exclusive_lane(row):
        return not (_running_task_ids - _alert_lane_running_task_ids)
    if _uses_quote_lane(row):
        return len(_quote_lane_running_task_ids) < 1
    if _uses_alert_lane(row):
        return len(_alert_lane_running_task_ids) < 1
    if _uses_delivery_lane(row):
        return len(_delivery_lane_running_task_ids) < 1
    if _uses_bulk_history_lane(row):
        return len(_bulk_history_running_task_ids) < 1
    if _uses_provider_maintenance_lane(row):
        if len(_provider_maintenance_running_task_ids) >= 2:
            return False
        if _is_background_rds_maintenance_task(row):
            if _bulk_history_running_task_ids:
                return False
            if len(_provider_maintenance_running_task_ids - _core_running_task_ids) >= 1:
                return False
        return True
    if _uses_fast_lane(row):
        return len(_fast_lane_running_task_ids) < 1
    general_ids = (
        _running_task_ids
        - _fast_lane_running_task_ids
        - _bulk_history_running_task_ids
        - _provider_maintenance_running_task_ids
        - _quote_lane_running_task_ids
        - _delivery_lane_running_task_ids
        - _alert_lane_running_task_ids
    )
    general_running = len(general_ids)
    general_limit = max(1, int(max_general_tasks))
    if (
        general_limit > 1
        and not (general_ids & _core_running_task_ids)
        and str(row.get("task_type") or "").strip()
        not in (
            DAILY_RESULT_CORE_TASK_TYPES
            | POST_CLOSE_PUBLIC_MINUTE_TASK_TYPES
        )
    ):
        # Reserve one worker while no core task occupies it. Once a core job
        # is running it already holds that reservation; reserving another idle
        # worker would serialize independent collection behind a long job.
        general_limit -= 1
    return general_running < general_limit

def scheduler_runtime_info() -> dict[str, int | bool]:
    scheduler = get_scheduler_runtime_config()
    api_pool = get_api_mysql_pool_config()
    return {
        "embedded_scheduler_enabled": bool(scheduler["embedded_enabled"]),
        "embedded_scheduler_running": bool(_scheduler_thread and _scheduler_thread.is_alive()),
        "scheduler_max_concurrent_tasks": int(scheduler["max_concurrent_tasks"]),
        "scheduler_quote_lane_tasks": 1,
        "scheduler_alert_lane_tasks": 1,
        "scheduler_delivery_lane_tasks": 1,
        "scheduler_poll_seconds": int(scheduler["poll_seconds"]),
        "api_mysql_pool_size": int(api_pool["pool_size"]),
        "api_mysql_max_overflow": int(api_pool["max_overflow"]),
        "api_mysql_pool_recycle": int(api_pool["pool_recycle"]),
    }


def _path_is_within(path: Path, parent: Path) -> bool:
    try:
        path.relative_to(parent)
        return True
    except ValueError:
        return False


def _reject_existing_symlink_components(path: Path) -> None:
    candidate = path
    while True:
        if os.path.lexists(candidate) and candidate.is_symlink():
            raise RuntimeError(f"detached job log path contains symlink: {candidate}")
        if candidate.parent == candidate:
            break
        candidate = candidate.parent


def _detached_job_log_root(
    *, root: Path, env: dict[str, str],
) -> Path:
    configured = str(
        env.get("PROBIGA_JOB_LOG_ROOT")
        or os.environ.get("PROBIGA_JOB_LOG_ROOT")
        or ""
    ).strip()
    if configured:
        log_root = Path(configured)
    elif os.name == "nt":
        program_data = str(
            env.get("PROGRAMDATA") or os.environ.get("PROGRAMDATA") or ""
        ).strip()
        if not program_data:
            raise RuntimeError(
                "PROBIGA_JOB_LOG_ROOT or PROGRAMDATA is required for detached jobs"
            )
        log_root = Path(program_data) / "ProBigA" / "jobs"
    else:
        log_root = Path("/var/lib/probiga/jobs")
    if not log_root.is_absolute():
        raise RuntimeError("detached job log root must be absolute")

    code_root = root.resolve(strict=True)
    _reject_existing_symlink_components(log_root)
    prospective = log_root.resolve(strict=False)
    if _path_is_within(prospective, code_root):
        raise RuntimeError("detached job logs must not be written inside the code tree")
    log_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    _reject_existing_symlink_components(log_root)
    resolved = log_root.resolve(strict=True)
    if _path_is_within(resolved, code_root):
        raise RuntimeError("detached job logs must not be written inside the code tree")
    if resolved == Path(resolved.anchor):
        raise RuntimeError("detached job log root is too broad")

    if os.name != "nt":
        root_stat = resolved.stat()
        if root_stat.st_uid != os.geteuid():
            raise RuntimeError("detached job log root is not owned by the service user")
        if stat.S_IMODE(root_stat.st_mode) != 0o700:
            raise RuntimeError("detached job log root mode must be 0700")
    return resolved


def _open_detached_job_log(path: Path):
    if os.path.lexists(path) and path.is_symlink():
        raise RuntimeError(f"detached job log is a symlink: {path}")
    flags = os.O_APPEND | os.O_CREAT | os.O_WRONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    try:
        file_stat = os.fstat(fd)
        path_stat = os.lstat(path)
        if (
            not stat.S_ISREG(file_stat.st_mode)
            or file_stat.st_dev != path_stat.st_dev
            or file_stat.st_ino != path_stat.st_ino
        ):
            raise RuntimeError(f"detached job log identity changed: {path}")
        if os.name != "nt":
            os.fchmod(fd, 0o600)
        return os.fdopen(fd, "a", encoding="utf-8")
    except Exception:
        os.close(fd)
        raise


def start_detached_python_job(
    *,
    cmd: list[str],
    root: Path,
    env: dict[str, str],
    log_name: str,
    nice: int = 10,
) -> dict[str, object]:
    """Start a long-running Python job outside the API request lifecycle."""
    data_dir = _detached_job_log_root(root=root, env=env)
    safe_log_name = "".join(ch if ch.isalnum() or ch in {"_", "-"} else "_" for ch in log_name).strip("_")
    safe_log_name = safe_log_name or "detached_job"
    out_path = data_dir / f"{safe_log_name}.out.log"
    err_path = data_dir / f"{safe_log_name}.err.log"
    stdout_handle = _open_detached_job_log(out_path)
    try:
        stderr_handle = _open_detached_job_log(err_path)
    except Exception:
        stdout_handle.close()
        raise
    try:
        popen_kwargs: dict[str, Any] = {
            "cwd": str(root),
            "env": env,
            "stdout": stdout_handle,
            "stderr": stderr_handle,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
        }
        if os.name == "nt":
            popen_kwargs["creationflags"] = (
                getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)
                | getattr(subprocess, "DETACHED_PROCESS", 0x00000008)
            )
        else:
            popen_kwargs["start_new_session"] = True
            if int(nice) > 0:
                cmd = ["nice", "-n", str(int(nice)), *cmd]
        proc = subprocess.Popen(cmd, **popen_kwargs)
    finally:
        stdout_handle.close()
        stderr_handle.close()
    return {"pid": proc.pid, "stdout_log": str(out_path), "stderr_log": str(err_path)}


def _task_component_role(task_type: str) -> str:
    return (
        "windows"
        if task_type in WINDOWS_QMT_EDGE_TASK_TYPES or task_type in WINDOWS_NON_QMT_EGRESS_TASK_TYPES
        else "linux"
    )


def _dependency_component_build_shas(
    connection, task_types, *, local_build_sha: str,
) -> dict[str, str]:
    """Resolve each producer component once for one dependency observation.

    Windows has no Linux component file. Its peer identity must come from the
    unique current Linux lease and the signed compatible component ledger.
    Keep both actual producer SHAs; never relabel the peer as the local build.
    """
    result: dict[str, str] = {}
    for role in sorted({_task_component_role(task_type) for task_type in task_types}):
        if (
            role == "linux"
            and os.name == "nt"
            and os.environ.get("PROBIGA_DEPLOYMENT_MODE", "").strip().lower() == "production"
        ):
            windows_sha = runtime_component_build_sha("windows", expected_build_sha=local_build_sha)
            linux_sha, reason = _verified_linux_activation_build(
                connection, build_sha=windows_sha,
                expected_poll_seconds=int(get_scheduler_runtime_config()["poll_seconds"]),
            )
            if linux_sha is None:
                raise RuntimeError(f"dependency Linux activation is unavailable: {reason}")
            result[role] = linux_sha
        else:
            result[role] = runtime_component_build_sha(role, expected_build_sha=local_build_sha)
    return result


def _task_component_build_sha(
    task_type: str, local_build_sha: str, *,
    component_build_shas: dict[str, str] | None = None,
) -> str:
    """Select an upstream producer's real build from its fixed executor owner."""
    role = _task_component_role(task_type)
    if component_build_shas is not None:
        return component_build_shas[role]
    return runtime_component_build_sha(role, expected_build_sha=local_build_sha)


def _scheduler_build_commit_sha() -> str:
    value = str(os.environ.get("PROBIGA_BUILD_COMMIT_SHA") or "").strip().lower()
    return value if re.fullmatch(r"[0-9a-f]{40}", value) else "0" * 40


def _renew_daily_stage_lease_until_stopped(
    engine,
    *,
    attempt_uid: str,
    fencing_token: int,
    lease_owner: str,
    proc,
    stop_event: threading.Event,
    lease_lost_event: threading.Event,
    owner_authorized=None,
) -> None:
    """Keep one writer lease alive and terminate it after a proven fence loss."""

    while not stop_event.wait(DAILY_STAGE_LEASE_HEARTBEAT_SECONDS):
        if owner_authorized is not None and not owner_authorized():
            lease_lost_event.set()
            return
        try:
            renewed = renew_daily_stage_lease(
                engine,
                attempt_uid=attempt_uid,
                fencing_token=fencing_token,
                lease_owner=lease_owner,
                lease_seconds=DAILY_STAGE_LEASE_SECONDS,
            )
        except Exception as exc:
            # A transient database error is not proof that ownership changed.
            # Publication still checks the live lease in the final transaction.
            logger.warning(
                "Daily stage lease heartbeat failed for %s: %s",
                attempt_uid,
                exc,
            )
            continue
        if renewed:
            continue
        lease_lost_event.set()
        logger.error(
            "Daily stage fencing token lost; terminating child: attempt=%s token=%s",
            attempt_uid,
            fencing_token,
        )
        try:
            _terminate_process(proc)
        except Exception as exc:
            logger.error(
                "Failed to terminate fenced daily stage child %s: %s",
                attempt_uid,
                exc,
            )
        return


def _refresh_daily_stage_lease_for_publication(
    engine,
    *,
    stage_attempt: dict[str, object],
) -> None:
    """Refresh the exact writer fence after validation and before publication."""

    renewed = renew_daily_stage_lease(
        engine,
        attempt_uid=str(stage_attempt["attempt_uid"]),
        fencing_token=int(stage_attempt["fencing_token"]),
        lease_owner=_scheduler_instance_id,
        lease_seconds=DAILY_STAGE_LEASE_SECONDS,
    )
    if not renewed:
        raise DailyDeliveryFenceLost(
            "daily stage lease could not be refreshed before publication"
        )


def _scheduler_executor_role(mode: str) -> str:
    configured = str(
        os.environ.get("PROBIGA_SCHEDULER_EXECUTOR_ROLE") or ""
    ).strip().lower()
    if str(mode or "").strip().lower() == "standalone" and (
        os.name != "nt" or configured == SCHEDULER_OWNER_LINUX
    ):
        return "linux_standalone"
    if os.name == "nt" and configured == "qmt_windows_edge":
        return configured
    return "unclassified_scheduler"


def _scheduler_heartbeat_identity(mode: str) -> dict[str, object]:
    runtime = get_scheduler_runtime_config()
    return {
        "instance_id": _scheduler_instance_id,
        "mode": mode,
        "host_name": gethostname(),
        "pid": os.getpid(),
        "build_sha": _scheduler_build_commit_sha(),
        "executor_role": _scheduler_executor_role(mode),
        "started_at": _scheduler_started_at.replace(microsecond=0),
        "poll_seconds": int(runtime["poll_seconds"]),
        "max_concurrent_tasks": int(runtime["max_concurrent_tasks"]),
    }


def _write_scheduler_heartbeat(engine, mode: str) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO st_scheduler_runtime "
                "(instance_id, mode, host_name, pid, build_sha, executor_role, "
                "started_at, heartbeat_at, poll_seconds, max_concurrent_tasks) "
                "VALUES (:instance_id, :mode, :host_name, :pid, :build_sha, "
                ":executor_role, :started_at, NOW(), :poll_seconds, "
                ":max_concurrent_tasks) "
                "ON DUPLICATE KEY UPDATE mode=VALUES(mode), host_name=VALUES(host_name), pid=VALUES(pid), "
                "build_sha=VALUES(build_sha), executor_role=VALUES(executor_role), "
                "started_at=VALUES(started_at), heartbeat_at=NOW(), poll_seconds=VALUES(poll_seconds), "
                "max_concurrent_tasks=VALUES(max_concurrent_tasks)"
            ),
            _scheduler_heartbeat_identity(mode),
        )


class SchedulerOwnerLeaseLost(RuntimeError):
    """The actual Windows scheduler owner can no longer authorize dispatch."""


def _windows_scheduler_registration_ready(engine, owner: dict[str, object]) -> bool:
    """Wait out actual prior owners without publishing another fresh generation."""
    with engine.connect() as connection:
        rows = connection.execute(text("""
            SELECT instance_id, mode, host_name, pid, build_sha, executor_role,
                   started_at, heartbeat_at, poll_seconds, max_concurrent_tasks,
                   TIMESTAMPDIFF(SECOND, heartbeat_at, NOW()) AS heartbeat_age_seconds
            FROM st_scheduler_runtime WHERE executor_role=:executor_role
        """), {"executor_role": owner["executor_role"]}).mappings().all()
    fresh = False
    for row in rows:
        try:
            age = int(row["heartbeat_age_seconds"])
            poll = int(row["poll_seconds"])
        except (TypeError, ValueError) as exc:
            raise SchedulerOwnerLeaseLost("scheduler_lease_prior_identity_invalid") from exc
        if age < 0:
            raise SchedulerOwnerLeaseLost("scheduler_lease_prior_heartbeat_in_future")
        if poll < 15:
            if age <= 2 * max(15, int(owner["poll_seconds"])):
                raise SchedulerOwnerLeaseLost("scheduler_lease_prior_identity_invalid")
            continue
        if age > 2 * poll:
            continue
        try:
            pid = int(row["pid"])
            concurrency = int(row["max_concurrent_tasks"])
        except (TypeError, ValueError) as exc:
            raise SchedulerOwnerLeaseLost("scheduler_lease_prior_identity_invalid") from exc
        host = str(row["host_name"] or "")
        sha = str(row["build_sha"] or "")
        if (str(row["mode"] or "") != "standalone" or not host or len(host) > 128
                or pid < 1 or str(row["instance_id"] or "") != f"{host}-{pid}"
                or not re.fullmatch(r"[0-9a-f]{40}", sha) or sha == "0" * 40
                or concurrency < 1 or _coerce_datetime(row["started_at"]) is None
                or _coerce_datetime(row["heartbeat_at"]) is None):
            raise SchedulerOwnerLeaseLost("scheduler_lease_prior_identity_invalid")
        fresh = True
    return not fresh


def _register_windows_scheduler_heartbeat(engine, owner: dict[str, object]) -> None:
    """Register a real process once; only a later process may replace a stale PID row."""
    with engine.begin() as connection:
        prior = connection.execute(text("""
            SELECT started_at, heartbeat_at, poll_seconds,
                   TIMESTAMPDIFF(SECOND, heartbeat_at, NOW()) AS heartbeat_age_seconds
            FROM st_scheduler_runtime WHERE instance_id=:instance_id FOR UPDATE
        """), owner).mappings().one_or_none()
        if prior is not None:
            prior_started = _coerce_datetime(prior["started_at"])
            try:
                age = int(prior["heartbeat_age_seconds"])
                prior_poll = int(prior["poll_seconds"])
            except (TypeError, ValueError) as exc:
                raise SchedulerOwnerLeaseLost("scheduler_lease_prior_identity_invalid") from exc
            if (prior_started is None or prior_started >= owner["started_at"]
                    or prior_poll < 15 or age <= 2 * prior_poll):
                raise SchedulerOwnerLeaseLost("scheduler_lease_generation_already_registered")
            result = connection.execute(text("""
                UPDATE st_scheduler_runtime
                SET mode=:mode, host_name=:host_name, pid=:pid, build_sha=:build_sha,
                    executor_role=:executor_role, started_at=:started_at, heartbeat_at=NOW(),
                    poll_seconds=:poll_seconds, max_concurrent_tasks=:max_concurrent_tasks
                WHERE instance_id=:instance_id AND started_at=:prior_started_at
                  AND heartbeat_at=:prior_heartbeat_at
            """), {**owner, "prior_started_at": prior["started_at"],
                   "prior_heartbeat_at": prior["heartbeat_at"]})
            if result.rowcount != 1:
                raise SchedulerOwnerLeaseLost("scheduler_lease_registration_conflict")
        else:
            connection.execute(text("""
                INSERT INTO st_scheduler_runtime
                (instance_id, mode, host_name, pid, build_sha, executor_role,
                 started_at, heartbeat_at, poll_seconds, max_concurrent_tasks)
                VALUES (:instance_id, :mode, :host_name, :pid, :build_sha, :executor_role,
                        :started_at, NOW(), :poll_seconds, :max_concurrent_tasks)
            """), owner)


def _renew_windows_scheduler_heartbeat(engine, owner: dict[str, object]) -> None:
    """Renew only the still-valid row of this exact registered generation."""
    with engine.begin() as connection:
        result = connection.execute(text("""
            UPDATE st_scheduler_runtime SET heartbeat_at=NOW()
            WHERE instance_id=:instance_id AND mode=:mode AND host_name=:host_name
              AND pid=:pid AND build_sha=:build_sha AND executor_role=:executor_role
              AND started_at=:started_at AND poll_seconds=:poll_seconds
              AND max_concurrent_tasks=:max_concurrent_tasks
              AND TIMESTAMPDIFF(SECOND, heartbeat_at, NOW()) BETWEEN 0 AND :lease_seconds
        """), {**owner, "lease_seconds": 2 * int(owner["poll_seconds"])})
        if result.rowcount != 1:
            raise SchedulerOwnerLeaseLost("scheduler_lease_owner_missing_changed_or_expired")


class _WindowsSchedulerLease:
    """One real DB owner, renewed independently of the business work-loop."""

    # The owner lease talks to MySQL through the production relay. A full
    # activation/renew/readback cycle makes sixteen sequential round trips;
    # on the WAN path a single TLS handshake or commit can take several
    # seconds. The socket timeout must outlive one slow statement, and the
    # cycle budget must outlive the whole proof without approaching the
    # two-poll lease TTL below (120s for the production 60s poll).
    SOCKET_TIMEOUT_SECONDS = 25.0
    MAX_CYCLE_SECONDS = 90.0
    MAX_STARTUP_SECONDS = 180.0
    MAX_ATTEMPTS = 4
    # A reason outside this set proves this process no longer owns the lease and
    # is fatal on first occurrence.  Cycle deadline overruns and transient read
    # timeouts during activation/readback prove only that the attempt was slow,
    # so they are retried while the window granted by the last renew remains.
    RETRYABLE_CYCLE_REASONS = frozenset({
        "scheduler_lease_cycle_deadline_exceeded",
        "scheduler_lease_identity_unavailable:['heartbeat_read_failed']",
        "scheduler_lease_activation_unavailable:qmt_release_activation_check_failed:OperationalError",
    })

    @staticmethod
    def _is_colocated_transient_reason(reason: str) -> bool:
        prefix = "scheduler_lease_activation_unavailable:"
        return reason.startswith(prefix) and _is_transient_colocated_activation_reason(reason[len(prefix):])

    @staticmethod
    def _is_retryable_reason(reason: str) -> bool:
        if reason in _WindowsSchedulerLease.RETRYABLE_CYCLE_REASONS:
            return True
        return _WindowsSchedulerLease._is_colocated_transient_reason(reason)

    def __init__(self, stop_event: threading.Event):
        self.stop_event = stop_event
        self.done = threading.Event()
        self.lost = threading.Event()
        self.verified = threading.Event()
        self.thread = None
        self.owner = _scheduler_heartbeat_identity("standalone")
        self.poll_seconds = int(self.owner["poll_seconds"])
        if self.poll_seconds < 15:
            raise SchedulerOwnerLeaseLost("scheduler_lease_poll_invalid")
        self.interval_seconds = min(15.0, self.poll_seconds / 4.0)
        # Keep a third of the two-poll lease TTL as margin for the next cycle.
        self.cycle_seconds = min(
            self.MAX_CYCLE_SECONDS, 1.5 * float(self.poll_seconds)
        )
        self.startup_seconds = self.MAX_STARTUP_SECONDS
        self.startup_poll_seconds = min(5.0, self.interval_seconds)
        self.deadline = 0.0
        self.authorized_until = 0.0
        self.disposed = False
        self._cycle_expired = threading.Event()
        self._transport_lock = threading.Lock()
        self._cycle_dbapis = {}
        self._cycle_sockets = {}
        self._evidence_lock = threading.Lock()
        self._cycle_evidence = None
        self._cycle_phase = "idle"
        self._last_cycle_evidence = None
        self._last_cycle_evidence_json = "{}"
        self._last_successful_cycle = None
        self.engine = self._create_engine()

    @staticmethod
    def _statement_evidence(statement):
        # Hash the SQLAlchemy template, not parameters or exception messages.
        # Raw driver session-init commands have no SQLAlchemy template.
        try:
            encoded = statement if isinstance(statement, bytes) else str(statement).encode("utf-8")
            token = encoded.split(None, 1)[0].decode("ascii", errors="ignore").upper()
            return {"operation": token if token in {
                "SELECT", "SHOW", "SET", "INSERT", "UPDATE", "DELETE", "COMMIT", "ROLLBACK"
            } else "OTHER", "statement_sha256": hashlib.sha256(encoded).hexdigest()}
        except Exception:
            return {}

    def _begin_cycle_evidence(self, began, *, initial, registration_probe):
        try:
            with self._evidence_lock:
                self._cycle_phase = "activation"
                self._last_cycle_evidence_json = "{}"
                self._cycle_evidence = {
                    "cycle_uid": uuid.uuid4().hex, "began": began, "stage_began": began,
                    "budget_ms": round(1000 * (self.deadline - began), 3),
                    "initial": bool(initial), "registration_probe": bool(registration_probe),
                    "current": {"stage": "activation"}, "phase_elapsed_ms": {},
                    "last_success": None, "driver_failure": None, "watchdog_activity": None,
                    "watchdog_abort_completed": False,
                }
        except Exception:
            pass  # Diagnostics must never grant or revoke authority.

    def _observe_cycle(self, stage, *, identity=None, success=False, error=None, work=False):
        try:
            now = time.monotonic()
            with self._evidence_lock:
                evidence = self._cycle_evidence
                if evidence is None:
                    return
                previous = evidence["current"]
                totals = evidence["phase_elapsed_ms"]
                # Disjoint active-phase wall segments, not nested call totals.
                previous_stage = previous["stage"]
                totals[previous_stage] = totals.get(previous_stage, 0.0) + 1000 * (now - evidence["stage_began"])
                if work:
                    self._cycle_phase = stage
                current = {"stage": stage, **(identity or {})}
                if error is not None and evidence["driver_failure"] is None:
                    evidence["driver_failure"] = {
                        **current, "exception_type": type(error).__name__,
                        "elapsed_ms": round(1000 * (now - evidence["began"]), 3),
                    }
                if success:
                    evidence["last_success"] = {
                        **current, "elapsed_ms": round(1000 * (now - evidence["began"]), 3),
                    }
                    current = {"stage": self._cycle_phase + "_postcheck"}
                evidence["current"] = current
                evidence["stage_began"] = now
        except Exception:
            pass

    def _observed_driver_call(self, stage, call, *args, identity=None, **kwargs):
        self._observe_cycle(stage, identity=identity)
        try:
            result = call(*args, **kwargs)
        except BaseException as exc:
            self._observe_cycle(stage, identity=identity, error=exc)
            raise
        self._observe_cycle(stage, identity=identity, success=True)
        return result

    def _finish_cycle_evidence(self, error=None):
        try:
            now = time.monotonic()
            with self._evidence_lock:
                evidence = self._cycle_evidence
                if evidence is None:
                    return
                current = dict(evidence["current"])
                totals = dict(evidence["phase_elapsed_ms"])
                totals[current["stage"]] = totals.get(current["stage"], 0.0) + 1000 * (now - evidence["stage_began"])
                failed = evidence["driver_failure"] or evidence["watchdog_activity"] or current
                result = {
                    "schema": "WINDOWS_SCHEDULER_LEASE_CYCLE_V1",
                    "cycle_uid": evidence["cycle_uid"], "status": "FAILED" if error else "COMPLETE",
                    "owner_instance_id": self.owner["instance_id"], "owner_build_sha": self.owner["build_sha"],
                    "initial": evidence["initial"], "registration_probe": evidence["registration_probe"],
                    "budget_ms": evidence["budget_ms"], "elapsed_ms": round(1000 * (now - evidence["began"]), 3),
                    "stage": failed["stage"] if error else current["stage"],
                    "operation": failed.get("operation", "") if error else "",
                    "statement_sha256": failed.get("statement_sha256", "") if error else "",
                    "exception_type": type(error).__name__ if error else "",
                    "driver_failure": evidence["driver_failure"],
                    "watchdog_activity": evidence["watchdog_activity"],
                    "watchdog_abort_completed": evidence["watchdog_abort_completed"],
                    "last_success": evidence["last_success"],
                    "phase_elapsed_ms": {stage: round(value, 3) for stage, value in totals.items()},
                    "last_successful_cycle": self._last_successful_cycle,
                }
                self._last_cycle_evidence = result
                if error is None:
                    self._last_successful_cycle = {
                        "cycle_uid": result["cycle_uid"], "elapsed_ms": result["elapsed_ms"],
                        "registration_probe": result["registration_probe"],
                    }
                self._cycle_evidence = None
            # Capture only: never add a synchronous logging sink to the cycle
            # or lease worker. The existing loss log carries this safe payload.
            self._last_cycle_evidence_json = json.dumps(result, sort_keys=True, separators=(",", ":"))
        except Exception:
            pass  # Logging/serialization failure cannot change the proof result.

    def _remaining(self) -> float:
        remaining = self.deadline - time.monotonic()
        if self._cycle_expired.is_set() or remaining <= 0:
            raise SchedulerOwnerLeaseLost("scheduler_lease_cycle_deadline_exceeded")
        return min(self.SOCKET_TIMEOUT_SECONDS, remaining)

    def _bound_transport(self, dbapi) -> None:
        # This engine belongs only to this owner worker. Retain the actual
        # socket objects, not file descriptors that another socket could reuse.
        with self._transport_lock:
            self._cycle_dbapis[id(dbapi)] = dbapi
            sock = getattr(dbapi, "_sock", None)
            if sock is not None:
                self._cycle_sockets[id(sock)] = sock
        timeout = self._remaining()
        dbapi._read_timeout = timeout
        dbapi._write_timeout = timeout

    def _abort_cycle_transport(self) -> None:
        self._cycle_expired.set()
        self.verified.clear()
        try:
            with self._evidence_lock:
                evidence = self._cycle_evidence
                if evidence is not None:
                    evidence["watchdog_activity"] = dict(evidence["current"])
        except Exception:
            pass
        with self._transport_lock:
            sockets = dict(self._cycle_sockets)
            # Include the first handshake and a socket replaced by TLS before
            # the next read hook, even if it has not reached pool checkout yet.
            for dbapi in self._cycle_dbapis.values():
                sock = getattr(dbapi, "_sock", None)
                if sock is not None:
                    sockets[id(sock)] = sock
        for sock in sockets.values():
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass  # A failed driver call may already have closed it.
        try:
            with self._evidence_lock:
                if self._cycle_evidence is not None:
                    self._cycle_evidence["watchdog_abort_completed"] = True
        except Exception:
            pass

    def _create_engine(self):
        engine = create_pooled_engine(
            get_mysql_url(required=True),
            pool_size=1, max_overflow=0, pool_timeout=1.0,
            pool_recycle=1800, pool_pre_ping=False,
            connect_args={"connect_timeout": self.SOCKET_TIMEOUT_SECONDS,
                          "read_timeout": self.SOCKET_TIMEOUT_SECONDS,
                          "write_timeout": self.SOCKET_TIMEOUT_SECONDS},
        )
        if engine.dialect.name != "mysql" or engine.dialect.driver != "pymysql":
            engine.dispose()
            raise SchedulerOwnerLeaseLost("scheduler_lease_requires_mysql_pymysql")

        lease = self

        class OwnerDeadlineConnection(engine.dialect.loaded_dbapi.connections.Connection):
            # PyMySQL's read_timeout applies to each socket read, not a whole
            # fragmented response. The cycle watchdog bounds the whole call;
            # these hooks also prevent another handshake packet after expiry.
            def _read_bytes(self, num_bytes):
                lease._bound_transport(self)
                return super()._read_bytes(num_bytes)

            def _write_bytes(self, data):
                lease._bound_transport(self)
                return super()._write_bytes(data)

            def _get_server_information(self):
                return lease._observed_driver_call("connect_greeting", super()._get_server_information)

            def _request_authentication(self):
                return lease._observed_driver_call("tls_authentication", super()._request_authentication)

            def set_character_set(self, charset, collation=None):
                template = "SET NAMES %s COLLATE %s" if collation else "SET NAMES %s"
                return lease._observed_driver_call("session_init_charset", super().set_character_set,
                                                   charset, collation, identity=lease._statement_evidence(template))

            def _send_autocommit_mode(self):
                return lease._observed_driver_call("session_init_autocommit", super()._send_autocommit_mode,
                                                   identity=lease._statement_evidence("SET AUTOCOMMIT = %s"))

            def query(self, sql, *args, **kwargs):
                identity = getattr(self, "_owner_statement_identity", None) or lease._statement_evidence(sql)
                self._owner_statement_identity = None
                stage = "session_init_query" if getattr(self, "_owner_initializing", True) else lease._cycle_phase + "_query"
                return lease._observed_driver_call(stage, super().query, sql, *args,
                                                   identity=identity, **kwargs)

            def rollback(self):
                stage = "session_init_rollback" if getattr(self, "_owner_initializing", True) else lease._cycle_phase + "_rollback"
                return lease._observed_driver_call(stage, super().rollback,
                                                   identity=lease._statement_evidence("ROLLBACK"))

            def commit(self):
                stage = "session_init_commit" if getattr(self, "_owner_initializing", True) else lease._cycle_phase + "_commit"
                return lease._observed_driver_call(stage, super().commit,
                                                   identity=lease._statement_evidence("COMMIT"))

        def bound_connect(_dialect, _record, args, params):
            timeout = self._remaining()
            params.update(connect_timeout=timeout, read_timeout=timeout, write_timeout=timeout)
            # All factory-managed TLS/auth/session parameters remain intact.
            # Defer only the driver's connect so the first handshake socket is
            # owned by the watchdog before it can block on a response.
            dbapi = OwnerDeadlineConnection(*args, **params, defer_connect=True)
            dbapi._owner_initializing = True
            self._bound_transport(dbapi)
            try:
                self._observed_driver_call("connect", dbapi.connect)
                self._remaining()
                return dbapi
            except BaseException:
                dbapi._force_close()
                raise

        def bound_checkout(dbapi, _record, _proxy):
            self._bound_transport(dbapi)

        def bound_statement(connection, _cursor, _statement, _parameters, _context, _many):
            # PyMySQL reapplies these values for every socket read/write.
            self._bound_transport(connection.connection.driver_connection)
            if _statement is not None:
                connection.connection.driver_connection._owner_statement_identity = self._statement_evidence(_statement)

        def initialized(dbapi, _record):
            # Runs after the central factory's real TLS/session listeners.
            dbapi._owner_initializing = False

        def bound_commit(connection):
            if self.done.is_set() or self.stop_event.is_set() or _scheduler_stopping:
                raise SchedulerOwnerLeaseLost("scheduler_lease_stopping")
            bound_statement(connection, None, None, None, None, None)

        event.listen(engine, "do_connect", bound_connect)
        event.listen(engine, "connect", initialized)
        event.listen(engine, "checkout", bound_checkout)
        event.listen(engine, "before_cursor_execute", bound_statement)
        event.listen(engine, "commit", bound_commit)
        return engine

    def _cycle(self, *, initial: bool = False, registration_probe: bool = False,
               startup_deadline: float | None = None) -> bool:
        began = time.monotonic()
        self.deadline = began + self.cycle_seconds
        if startup_deadline is not None:
            self.deadline = min(self.deadline, startup_deadline)
        elif not initial and not registration_probe and self.authorized_until > 0:
            # Never allow a renewal retry to overrun the last granted lease window.
            self.deadline = min(self.deadline, self.authorized_until)
        self._begin_cycle_evidence(began, initial=initial, registration_probe=registration_probe)
        self._cycle_expired.clear()
        try:
            self._remaining()
        except Exception as exc:
            self._finish_cycle_evidence(exc)
            raise
        watchdog = threading.Timer(max(0.0, self.deadline - time.monotonic()), self._abort_cycle_transport)
        watchdog.daemon = True
        watchdog.start()
        cycle_error = None
        try:
            ready, reason = _qmt_windows_loop_activation_ready(self.engine, mode="standalone")
            self._observe_cycle("activation_postcheck", work=True)
            self._remaining()
            if not ready:
                raise SchedulerOwnerLeaseLost(f"scheduler_lease_activation_unavailable:{reason}")
            if self.done.is_set() or self.stop_event.is_set() or self.lost.is_set() or _scheduler_stopping:
                raise SchedulerOwnerLeaseLost("scheduler_lease_stopping")
            if registration_probe:
                self._observe_cycle("registration_probe", work=True)
                registration_ready = _windows_scheduler_registration_ready(self.engine, self.owner)
            else:
                if initial:
                    self._observe_cycle("register", work=True)
                    _register_windows_scheduler_heartbeat(self.engine, self.owner)
                else:
                    self._observe_cycle("renew", work=True)
                    _renew_windows_scheduler_heartbeat(self.engine, self.owner)
                self._remaining()
                self._observe_cycle("owner_readback", work=True)
                passed, detail = _standalone_heartbeat_allows_dispatch(self.engine, "standalone")
                self._remaining()
                if not passed:
                    raise SchedulerOwnerLeaseLost(f"scheduler_lease_identity_unavailable:{detail.get('errors')}")
            self._observe_cycle("postchecks", work=True)
            if self.stop_event.is_set() or self.done.is_set() or self.lost.is_set():
                raise SchedulerOwnerLeaseLost("scheduler_lease_stopping")
            # Use the earlier cycle start, never a later local timestamp, as the
            # conservative bound on the DB lease established during this cycle.
            if not registration_probe:
                self.authorized_until = began + 2 * self.poll_seconds
        except Exception as exc:
            cycle_error = exc
            self.verified.clear()
            if self._cycle_expired.is_set() or time.monotonic() >= self.deadline:
                raise SchedulerOwnerLeaseLost("scheduler_lease_cycle_deadline_exceeded") from exc
            raise
        finally:
            watchdog.cancel()
            watchdog.join()  # It must never close a returned socket next cycle.
            with self._transport_lock:
                self._cycle_dbapis.clear()
                self._cycle_sockets.clear()
            if cycle_error is not None:
                self._finish_cycle_evidence(cycle_error)
        # A timer racing the last successful check must not authorize dispatch.
        try:
            self._observe_cycle("post_watchdog_checks", work=True)
            self._remaining()
            if (self.done.is_set() or self.stop_event.is_set()
                    or self.lost.is_set() or _scheduler_stopping):
                raise SchedulerOwnerLeaseLost("scheduler_lease_stopping")
        except Exception as exc:
            self.verified.clear()
            self._finish_cycle_evidence(exc)
            raise
        if registration_probe:
            self._finish_cycle_evidence()
            return registration_ready
        self.verified.set()
        self._finish_cycle_evidence()
        return True

    def authorized(self) -> bool:
        return (self.verified.is_set() and not self.lost.is_set()
                and not self.done.is_set() and not self.stop_event.is_set()
                and self.thread is not None and self.thread.is_alive()
                and time.monotonic() < self.authorized_until)

    def _lose(self, reason: str) -> None:
        self.verified.clear()
        self.lost.set()
        logger.error("Windows scheduler owner lease lost; stopping new dispatch: %s; cycle_evidence=%s",
                     reason, self._last_cycle_evidence_json)
        begin_scheduler_shutdown()
        self.stop_event.set()

    def _run(self) -> None:
        while not self.done.wait(self.interval_seconds):
            if self.stop_event.is_set():
                return
            attempt = 0
            while True:
                try:
                    self._cycle()
                    break
                except SchedulerOwnerLeaseLost as exc:
                    if self.stop_event.is_set() or self.done.is_set():
                        return
                    reason = str(exc)
                    colocated_transient = self._is_colocated_transient_reason(reason)
                    attempt += 1
                    # Renewal is paced against the window the last successful
                    # renew actually granted (2 * poll_seconds), not against the
                    # budget of this one attempt, and authorized() keeps new
                    # dispatch gated on that same window.  Co-located primary/web
                    # restarts can take 15-40s, so retry them across the remaining
                    # authorized_until window rather than exhausting 4x1s in 3.2s.
                    if (
                        not self._is_retryable_reason(reason)
                        or (not colocated_transient and attempt >= self.MAX_ATTEMPTS)
                        or time.monotonic() >= self.authorized_until
                    ):
                        self._lose(reason)
                        return
                    self.verified.clear()
                    wait_s = min(5.0, self.interval_seconds) if colocated_transient else min(1.0, self.interval_seconds)
                    remaining = self.authorized_until - time.monotonic()
                    if remaining <= 0:
                        self._lose(reason)
                        return
                    if self.done.wait(min(wait_s, remaining)) or self.stop_event.is_set():
                        return
                except Exception as exc:
                    self.verified.clear()
                    attempt += 1
                    if (attempt >= self.MAX_ATTEMPTS
                            or time.monotonic() >= self.authorized_until):
                        self._lose(f"scheduler_lease_transport_failed:{type(exc).__name__}")
                        return
                    if self.done.wait(min(1.0, self.interval_seconds)) or self.stop_event.is_set():
                        return

    def start(self) -> None:
        if self.thread is not None:
            raise SchedulerOwnerLeaseLost("scheduler_lease_worker_already_started")
        if (_scheduler_stopping or self.stop_event.is_set() or self.done.is_set()
                or self.lost.is_set() or self.disposed):
            raise SchedulerOwnerLeaseLost("scheduler_lease_stopping")
        startup_deadline = time.monotonic() + self.startup_seconds
        while True:
            if (_scheduler_stopping or self.stop_event.is_set() or self.done.is_set()
                    or self.lost.is_set()):
                raise SchedulerOwnerLeaseLost("scheduler_lease_stopping")
            remaining = startup_deadline - time.monotonic()
            if remaining <= 0:
                raise SchedulerOwnerLeaseLost("scheduler_lease_startup_owner_deadline_exceeded")
            try:
                if self._cycle(registration_probe=True, startup_deadline=startup_deadline):
                    self._cycle(initial=True, startup_deadline=startup_deadline)
                    break
            except SchedulerOwnerLeaseLost as exc:
                if time.monotonic() >= startup_deadline:
                    raise SchedulerOwnerLeaseLost(
                        "scheduler_lease_startup_owner_deadline_exceeded"
                    ) from exc
                if not self._is_retryable_reason(str(exc)):
                    raise
            remaining = startup_deadline - time.monotonic()
            if remaining <= 0:
                raise SchedulerOwnerLeaseLost("scheduler_lease_startup_owner_deadline_exceeded")
            self.done.wait(min(self.startup_poll_seconds, remaining))
        self.thread = threading.Thread(target=self._run, daemon=True,
                                       name="scheduler-windows-owner-lease")
        self.thread.start()

    def stop(self) -> None:
        self.verified.clear()
        self.done.set()
        if (self.thread is not None and self.thread.is_alive()
                and self.thread is not threading.current_thread()):
            self.thread.join(timeout=self.cycle_seconds + self.SOCKET_TIMEOUT_SECONDS + 2.0)
            if self.thread.is_alive():
                raise SchedulerOwnerLeaseLost("scheduler_lease_worker_shutdown_deadline_exceeded")
        if not self.disposed:
            self.engine.dispose()
            self.disposed = True


def _standalone_heartbeat_allows_dispatch(
    engine,
    mode: str,
) -> tuple[bool, dict[str, object]]:
    """Require this exact standalone executor to be the only fresh owner.

    The heartbeat row is not merely an observability signal: it is the
    scheduler's authority lease.  Production dispatch therefore fails closed
    whenever the release SHA is missing, the role is unclassified, a clock is
    in the future, or more than one executor for the role is fresh.
    """

    normalized_mode = str(mode or "").strip().lower()
    if normalized_mode != "standalone":
        return True, {"mode": normalized_mode, "errors": []}

    role = _scheduler_executor_role(normalized_mode)
    build_sha = _scheduler_build_commit_sha()
    host_name = gethostname()
    pid = os.getpid()
    expected_instance_id = f"{host_name}-{pid}"
    errors: list[str] = []
    if role not in {"linux_standalone", "qmt_windows_edge"}:
        errors.append("executor_role_unclassified")
    if not re.fullmatch(r"[0-9a-f]{40}", build_sha) or build_sha == "0" * 40:
        errors.append("build_sha_invalid")
    if not host_name or len(host_name) > 128:
        errors.append("host_name_invalid")
    if errors:
        return False, {
            "mode": normalized_mode,
            "executor_role": role,
            "expected_instance_id": expected_instance_id,
            "expected_build_sha": build_sha,
            "fresh_row_count": 0,
            "future_row_count": 0,
            "errors": errors,
        }

    try:
        with engine.connect() as conn:
            rows = [
                dict(row)
                for row in conn.execute(
                    text(
                        "SELECT instance_id, mode, host_name, pid, build_sha, "
                        "executor_role, started_at, heartbeat_at, "
                        "TIMESTAMPDIFF(SECOND, heartbeat_at, NOW()) "
                        "AS heartbeat_age_seconds, poll_seconds, "
                        "max_concurrent_tasks FROM st_scheduler_runtime "
                        "WHERE executor_role=:executor_role "
                        "ORDER BY heartbeat_at DESC, instance_id ASC"
                    ),
                    {"executor_role": role},
                ).mappings()
            ]
    except Exception:
        return False, {
            "mode": normalized_mode,
            "executor_role": role,
            "expected_instance_id": expected_instance_id,
            "expected_build_sha": build_sha,
            "fresh_row_count": 0,
            "future_row_count": 0,
            "errors": ["heartbeat_read_failed"],
        }

    try:
        expected_poll_seconds = int(
            get_scheduler_runtime_config()["poll_seconds"]
        )
    except (KeyError, TypeError, ValueError):
        expected_poll_seconds = 0
    if expected_poll_seconds < 15:
        errors.append("expected_poll_seconds_invalid")

    def _pid_is_alive_local(check_pid: int) -> bool:
        if check_pid <= 0:
            return False
        if check_pid == os.getpid():
            return True
        if os.name == "nt":
            try:
                import ctypes
                k32 = ctypes.windll.kernel32
                handle = k32.OpenProcess(0x1000, False, int(check_pid))
                if not handle:
                    return False
                try:
                    code = ctypes.c_ulong()
                    if k32.GetExitCodeProcess(handle, ctypes.byref(code)):
                        return code.value == 259  # STILL_ACTIVE
                    return False
                finally:
                    k32.CloseHandle(handle)
            except Exception:
                return True
        try:
            os.kill(int(check_pid), 0)
            return True
        except ProcessLookupError:
            return False
        except Exception:
            return True

    fresh_rows: list[dict[str, object]] = []
    future_rows: list[dict[str, object]] = []
    for row in rows:
        try:
            age = int(row.get("heartbeat_age_seconds"))
        except (TypeError, ValueError):
            errors.append("heartbeat_age_invalid")
            continue
        if age < 0:
            future_rows.append(row)
        try:
            poll = int(row.get("poll_seconds"))
        except (TypeError, ValueError):
            if 0 <= age <= 2 * max(15, expected_poll_seconds):
                errors.append("fresh_heartbeat_poll_invalid")
            continue
        if (
            poll < 15
            and 0 <= age <= 2 * max(15, expected_poll_seconds)
        ):
            errors.append("fresh_heartbeat_poll_invalid")
        if poll >= 15 and 0 <= age <= 2 * poll:
            # Ignore a superseded same-host PID that has already exited so clean restarts never suffer a 60s blackout
            row_host = str(row.get("host_name") or "")
            try:
                row_pid = int(row.get("pid") or 0)
            except (TypeError, ValueError):
                row_pid = 0
            if row_host == host_name and row_pid != pid and not _pid_is_alive_local(row_pid):
                continue
            fresh_rows.append(row)

    if future_rows:
        errors.append("future_heartbeat_present")
    if len(fresh_rows) != 1:
        errors.append("fresh_heartbeat_not_unique")

    current = fresh_rows[0] if len(fresh_rows) == 1 else None
    if current is not None:
        try:
            current_pid = int(current.get("pid"))
            current_poll = int(current.get("poll_seconds"))
            current_concurrency = int(current.get("max_concurrent_tasks"))
        except (TypeError, ValueError):
            current_pid = 0
            current_poll = 0
            current_concurrency = 0
        if str(current.get("instance_id") or "") != expected_instance_id:
            errors.append("instance_id_mismatch")
        if str(current.get("mode") or "").strip().lower() != normalized_mode:
            errors.append("mode_mismatch")
        if str(current.get("host_name") or "") != host_name:
            errors.append("host_name_mismatch")
        if current_pid != pid:
            errors.append("pid_mismatch")
        if str(current.get("build_sha") or "").strip().lower() != build_sha:
            errors.append("build_sha_mismatch")
        if str(current.get("executor_role") or "").strip().lower() != role:
            errors.append("executor_role_mismatch")
        if current_poll != expected_poll_seconds:
            errors.append("poll_seconds_mismatch")
        if current_concurrency < 1:
            errors.append("max_concurrent_tasks_invalid")
        if current.get("started_at") is None:
            errors.append("started_at_missing")
        if current.get("heartbeat_at") is None:
            errors.append("heartbeat_at_missing")

    return not errors, {
        "mode": normalized_mode,
        "executor_role": role,
        "expected_instance_id": expected_instance_id,
        "expected_build_sha": build_sha,
        "fresh_row_count": len(fresh_rows),
        "future_row_count": len(future_rows),
        "errors": errors,
    }


def read_scheduler_heartbeat() -> dict[str, object] | None:
    try:
        engine = get_engine()
        with engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT instance_id, mode, host_name, pid, build_sha, "
                    "executor_role, started_at, heartbeat_at, "
                    "TIMESTAMPDIFF(SECOND, heartbeat_at, NOW()) AS heartbeat_age_seconds, "
                    "poll_seconds, max_concurrent_tasks "
                    "FROM st_scheduler_runtime ORDER BY heartbeat_at DESC LIMIT 1"
                )
            ).mappings().first()
        if not row:
            return None
        data = dict(row)
        for key in ("started_at", "heartbeat_at"):
            if data.get(key):
                data[key] = str(data[key])[:19]
        return data
    except Exception as exc:
        logger.warning("读取调度心跳异常: %s", exc)
        return None


def _ensure_task_history_table(engine) -> None:
    """Read-only runtime proof that the privileged audit schema is usable."""
    engine_key = id(engine)
    with _task_history_schema_lock:
        if engine_key in _task_history_ready_engines:
            return
        with engine.connect() as conn:
            conn.execute(
                text(
                    "SELECT id, run_uid, task_id, task_name, task_type, "
                    "run_at, finished_at, status, duration, exit_code, "
                    "output, host_name, scheduler_instance_id, build_sha, "
                    "trigger_source FROM st_scheduled_task_history LIMIT 0"
                )
            )
            index_rows = conn.execute(
                text("SHOW INDEX FROM st_scheduled_task_history")
            ).mappings().all()
        indexes: dict[str, dict[str, object]] = {}
        for row in index_rows:
            name = str(row.get("Key_name") or row.get("key_name") or "")
            if not name:
                continue
            entry = indexes.setdefault(
                name,
                {
                    "unique": int(
                        row.get("Non_unique")
                        if row.get("Non_unique") is not None
                        else row.get("non_unique") or 0
                    ) == 0,
                    "columns": [],
                },
            )
            entry["columns"].append(
                (
                    int(
                        row.get("Seq_in_index")
                        or row.get("seq_in_index")
                        or 0
                    ),
                    str(
                        row.get("Column_name")
                        or row.get("column_name")
                        or ""
                    ),
                )
            )
        index_shapes = {
            (
                bool(entry["unique"]),
                tuple(
                    column
                    for _sequence, column in sorted(entry["columns"])
                ),
            )
            for entry in indexes.values()
        }
        if (True, ("run_uid",)) not in index_shapes:
            raise RuntimeError(
                "scheduler history unique run_uid index is unavailable"
            )
        if not any(
            columns == ("task_id", "run_at")
            for _unique, columns in index_shapes
        ):
            raise RuntimeError(
                "scheduler history task/run index is unavailable"
            )
        _task_history_ready_engines.add(engine_key)


def _maybe_cleanup_history(engine, *, monotonic_now: float | None = None) -> dict[str, int]:
    """Delete a bounded batch of old audit rows at a low fixed frequency."""
    global _history_cleanup_next_at
    current = time.monotonic() if monotonic_now is None else float(monotonic_now)
    with _history_cleanup_lock:
        if current < _history_cleanup_next_at:
            return {}
        # Advance before I/O so a missing table or transient database failure
        # cannot turn the scheduler's minute poll into a cleanup hot loop.
        _history_cleanup_next_at = current + HISTORY_CLEANUP_INTERVAL_SECONDS

    deleted: dict[str, int] = {}
    table_dates = {
        "st_scheduled_task_history": "run_at",
        "sys_wecom_delivery_receipt": "started_at",
    }
    try:
        with engine.connect() as conn:
            existing = {
                str(row[0])
                for row in conn.execute(
                    text(
                        "SELECT TABLE_NAME FROM information_schema.TABLES "
                        "WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME IN ('st_scheduled_task_history', 'sys_wecom_delivery_receipt')"
                    )
                ).fetchall()
            }
        for table_name, date_column in table_dates.items():
            if table_name not in existing:
                continue
            table_deleted = 0
            for _batch in range(HISTORY_CLEANUP_MAX_BATCHES):
                with engine.begin() as conn:
                    protected_filter = (
                        " AND task_type NOT IN "
                        "('qmt_edge_release_request',"
                        "'qmt_edge_release_bootstrap',"
                        "'release_data_activation')"
                        if table_name == "st_scheduled_task_history"
                        else ""
                    )
                    result = conn.execute(
                        text(
                            f"DELETE FROM `{table_name}` "
                            f"WHERE `{date_column}` < NOW() - INTERVAL {HISTORY_RETENTION_DAYS} DAY "
                            f"{protected_filter} "
                            f"LIMIT {HISTORY_CLEANUP_BATCH_SIZE}"
                        )
                    )
                batch_deleted = int(getattr(result, "rowcount", 0) or 0)
                table_deleted += batch_deleted
                if batch_deleted < HISTORY_CLEANUP_BATCH_SIZE:
                    break
            deleted[table_name] = table_deleted
    except Exception as exc:
        logger.warning("history retention cleanup failed: %s", exc)
    return deleted


def _redact_history_output(value: object) -> str:
    output = str(value or "")
    for pattern, replacement in _HISTORY_SECRET_PATTERNS:
        output = pattern.sub(replacement, output)
    encoded = output.encode("utf-8")
    if len(encoded) <= _HISTORY_OUTPUT_LIMIT:
        return output
    return encoded[-_HISTORY_OUTPUT_LIMIT:].decode("utf-8", errors="ignore")


def _history_digest(value: object) -> str:
    return hashlib.sha256(str(value or "").encode("utf-8")).hexdigest()


def _history_validation_replay_output(machine_output: object) -> str:
    """Keep only bounded machine receipts and explicit daily date markers.

    Scheduler children may emit megabytes of diagnostics.  Release
    revalidation needs the schema-labelled result receipts, not those logs.
    Redaction happens before selection so the evidence itself cannot become a
    credential side channel.  An oversized individual receipt fails closed:
    it is never silently truncated into something that merely looks valid.
    """

    redacted = str(machine_output or "")
    for pattern, replacement in _HISTORY_SECRET_PATTERNS:
        redacted = pattern.sub(replacement, redacted)

    def contains_machine_schema(value: object, depth: int = 0) -> bool:
        if depth > 4:
            return False
        if isinstance(value, dict):
            schema = str(value.get("schema") or "")
            return schema.startswith("probiga.") or any(
                contains_machine_schema(item, depth + 1)
                for item in value.values()
                if isinstance(item, (dict, list, tuple, str))
            )
        if isinstance(value, (list, tuple)):
            return any(contains_machine_schema(item, depth + 1) for item in value)
        if isinstance(value, str) and "{" in value:
            for nested_line in value.splitlines():
                nested = nested_line.strip()
                if not nested.startswith("{"):
                    continue
                try:
                    parsed = json.loads(nested)
                except (TypeError, ValueError, json.JSONDecodeError):
                    continue
                if contains_machine_schema(parsed, depth + 1):
                    return True
        return False

    def compact_publications(value):
        if isinstance(value, dict):
            if value.get("schema") == "probiga.analysis-strategy-pool-publication.v1":
                return analysis_publication_reference(value)
            if value.get("schema") == "probiga.qmt-announcement-task-result.v1":
                encoded_size = len(
                    json.dumps(
                        value,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                        default=str,
                    ).encode("utf-8")
                )
                if encoded_size > _HISTORY_REPLAY_OUTPUT_LIMIT:
                    from server.common.daily_delivery_control import announcement_receipt_reference

                    return announcement_receipt_reference(value)
            if value.get("schema") == "probiga.public-minute-collection.v1":
                encoded_size = len(
                    json.dumps(
                        value,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                        default=str,
                    ).encode("utf-8")
                )
                if encoded_size > _HISTORY_REPLAY_OUTPUT_LIMIT:
                    compacted = {
                        k: v for k, v in value.items()
                        if k not in {"missing_codes_csv", "no_trade_codes_csv"}
                    }
                    compacted["compacted_csv"] = True
                    return compacted
            return {key: compact_publications(item) for key, item in value.items()}
        if isinstance(value, list):
            return [compact_publications(item) for item in value]
        return value

    selected: list[str] = []
    seen: set[str] = set()
    for raw_line in redacted.splitlines():
        line = raw_line.strip()
        candidate = ""
        if re.fullmatch(r"DATE=\d{4}-\d{2}-\d{2}", line):
            candidate = line
        elif line.startswith("{"):
            try:
                payload = json.loads(line)
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if isinstance(payload, dict) and contains_machine_schema(payload):
                candidate = json.dumps(
                    compact_publications(payload),
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                    default=str,
                )
        if not candidate or candidate in seen:
            continue
        candidate_size = len(candidate.encode("utf-8"))
        if candidate_size > _HISTORY_REPLAY_OUTPUT_LIMIT:
            raise RuntimeError(
                "scheduler machine receipt exceeds bounded history evidence"
            )
        projected = "\n".join([*selected, candidate])
        if len(projected.encode("utf-8")) > _HISTORY_REPLAY_OUTPUT_LIMIT:
            raise RuntimeError(
                "scheduler machine receipts exceed bounded history evidence"
            )
        seen.add(candidate)
        selected.append(candidate)
    return "\n".join(selected)


def _analysis_publication_for_checkpoint(machine_output: object) -> dict:
    from server.common.analysis_pool_receipt import (
        ANALYSIS_POOL_RECEIPT_SCHEMA, publication_receipt_is_valid,
    )
    from server.common.scheduler_validation import _single_nested_machine_payload

    receipt = _single_nested_machine_payload(str(machine_output or ""), schema=ANALYSIS_POOL_RECEIPT_SCHEMA)
    if receipt is None or not publication_receipt_is_valid(receipt):
        raise RuntimeError("analysis publication checkpoint is unavailable or ambiguous")
    return dict(receipt)


def _terminal_history_output(stdout: object, stderr: object, machine_output: object) -> str:
    """Keep bounded source receipts even when a retryable shard is incomplete.

    Appending verbose stderr after stdout used to evict the small PROGRESS or
    failure receipt from MySQL's bounded history. Diagnostic text yields space
    to the exact redacted machine payload; no success evidence is synthesized.
    """
    replay = _history_validation_replay_output(machine_output)
    diagnostics = _redact_history_output(str(stdout or "") + "\n---STDERR---\n" + str(stderr or ""))
    if not replay:
        return diagnostics
    suffix = "\n---MACHINE-RECEIPTS---\n" + replay
    remaining = _HISTORY_OUTPUT_LIMIT - len(suffix.encode("utf-8"))
    if remaining < 0:
        raise RuntimeError("scheduler source receipt exceeds terminal history budget")
    tail = diagnostics.encode("utf-8")[-remaining:].decode("utf-8", errors="ignore") if remaining else ""
    return tail + suffix


def _build_history_validation_evidence(
    row: dict,
    *,
    run_uid: str,
    machine_output: object,
    status: str,
    exit_code: int,
    started_at: datetime,
    validation_message: object,
) -> str:
    """Return one hash-bound, replayable, non-secret scheduler evidence line."""

    replay_output = _history_validation_replay_output(machine_output)
    replay_disposition = scheduler_output_status(
        row,
        replay_output,
        return_code=exit_code,
    )
    if replay_disposition is not None and replay_disposition != status:
        raise RuntimeError(
            "bounded scheduler receipt cannot replay the successful disposition"
        )
    safe_validation_message = str(validation_message or "")[:2000]
    for pattern, replacement in _HISTORY_SECRET_PATTERNS:
        safe_validation_message = pattern.sub(
            replacement,
            safe_validation_message,
        )
    core = {
        "schema": _HISTORY_EVIDENCE_SCHEMA,
        "run_uid": str(run_uid),
        "task_id": int(row["id"]),
        "task_name": str(row.get("task_name") or ""),
        "task_type": str(row.get("task_type") or ""),
        "build_sha": _scheduler_build_commit_sha(),
        "contract_release_id": runtime_contract_build_sha(expected_build_sha=_scheduler_build_commit_sha()),
        "status": str(status),
        "exit_code": int(exit_code),
        "started_at": started_at.replace(microsecond=0).isoformat(sep=" "),
        "validation_checked": True,
        "validation_ok": True,
        "validation_message": safe_validation_message,
        "machine_output_sha256": _history_digest(machine_output),
        "replay_output": replay_output,
        "replay_output_sha256": _history_digest(replay_output),
        # This is the canonical root of the bounded, schema-labelled input
        # receipts that the post-run validator just accepted.  Downstream DAG
        # gates bind to this immutable value rather than a mutable task row.
        "input_receipt_root_sha256": _history_digest(replay_output),
    }
    if str(row.get("task_type") or "").strip() == "analysis_fast":
        from server.common.analysis_pool_receipt import analysis_scoring_fingerprint

        core["analysis_code_fingerprint"] = analysis_scoring_fingerprint(
            str(row.get("script_args") or "")
        )
    target_trade_date = str(
        row.get("_scheduler_target_trade_date") or ""
    ).strip()
    try:
        parsed_trade_date = date.fromisoformat(target_trade_date)
    except ValueError as exc:
        raise RuntimeError(
            "scheduler validation target trade date is invalid"
        ) from exc
    if parsed_trade_date.isoformat() != target_trade_date:
        raise RuntimeError("scheduler validation target trade date is invalid")
    core["target_trade_date"] = target_trade_date
    release_target_date = str(row.get("_release_target_date") or "").strip()
    if release_target_date:
        try:
            parsed_target = date.fromisoformat(release_target_date)
        except ValueError as exc:
            raise RuntimeError(
                "scheduler release validation target date is invalid"
            ) from exc
        if (
            str(row.get("_trigger_source") or "").strip() != "release_catchup"
            or parsed_target.isoformat() != release_target_date
        ):
            raise RuntimeError(
                "scheduler release validation target date is invalid"
            )
        core["release_target_date"] = release_target_date
    evidence = {**core, "evidence_sha256": _history_digest(json.dumps(
        core,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ))}
    encoded = json.dumps(
        evidence,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    if len(encoded.encode("utf-8")) > _HISTORY_EVIDENCE_LIMIT:
        raise RuntimeError("scheduler validation evidence exceeds TEXT budget")
    return encoded


def _history_output_with_validation_evidence(
    display_output: object,
    evidence: str,
) -> str:
    tail = _redact_history_output(display_output)[-6000:]
    combined = (tail + "\n" + evidence).strip()
    if len(combined.encode("utf-8")) > _HISTORY_OUTPUT_LIMIT:
        combined = evidence
    if len(combined.encode("utf-8")) > _HISTORY_OUTPUT_LIMIT:
        raise RuntimeError("scheduler validation evidence exceeds history budget")
    return combined


def _existing_notice_revalidation_candidate(
    row: dict,
    validation_row: dict,
) -> tuple[str, datetime, dict] | None:
    """Return one prior exact PASS receipt that can be revalidated in place.

    A provider success can be recorded as ``failed`` solely because an older
    scheduler validator rejected its historical date window.  The receipt and
    persisted batch are immutable inputs, so a later build should revalidate
    them instead of repeating 5,000+ network requests.  Only the scheduler's
    private target binding may authorize this path.
    """

    if (
        str(row.get("task_type") or "").strip() != "notice_eastmoney"
        or str(row.get("last_run_status") or "").strip().lower() != "failed"
    ):
        return None
    target = str(
        validation_row.get("_scheduler_target_trade_date") or ""
    ).strip()
    try:
        parsed_target = date.fromisoformat(target)
    except ValueError:
        return None
    if parsed_target.isoformat() != target:
        return None
    try:
        replay_output = _history_validation_replay_output(
            row.get("last_run_output")
        )
    except RuntimeError:
        return None
    receipts = [
        payload
        for payload in _iter_scheduler_output_payloads(replay_output)
        if payload.get("schema") == "probiga.notice-sync-result.v1"
    ]
    if (
        len(receipts) != 1
        or scheduler_output_status(
            validation_row,
            replay_output,
            return_code=0,
        )
        != "success"
    ):
        return None
    receipt = receipts[0]
    receipt_started = _coerce_datetime(receipt.get("started_at"))
    receipt_finished = _coerce_datetime(receipt.get("finished_at"))
    if (
        receipt_started is None
        or receipt_finished is None
        or receipt_started > receipt_finished
    ):
        return None
    return replay_output, receipt_started, receipt


def _try_revalidate_existing_notice_receipt(
    row: dict,
    validation_row: dict,
    *,
    engine,
    history_run_uid: str,
    validation_started_at: datetime,
    now: datetime,
) -> bool:
    """Publish current-build evidence for a valid prior collector batch."""

    candidate = _existing_notice_revalidation_candidate(row, validation_row)
    if candidate is None:
        return False
    replay_output, receipt_started, receipt = candidate
    validation = validate_scheduler_task_result(
        validation_row,
        engine=engine,
        # Freshness here binds to the original provider execution.  ``now``
        # still prevents future-dated receipts; target-window identity comes
        # from the scheduler-bound historical trade date.
        started_at=receipt_started,
        now=now,
        output=replay_output,
    )
    if validation.checked is not True or validation.ok is not True:
        return False
    target = str(validation_row["_scheduler_target_trade_date"])
    marker_core = {
        "schema": "probiga.scheduler-revalidated-input.v1",
        "task_type": "notice_eastmoney",
        "target_trade_date": target,
        "source_receipt_id": str(receipt.get("receipt_id") or ""),
        "source_batch_id": str(receipt.get("batch_id") or ""),
        "source_receipt_sha256": _history_digest(replay_output),
        "validated_build_sha": _scheduler_build_commit_sha(),
        "validated_at": now.replace(microsecond=0).isoformat(sep=" "),
        "reused_persisted_result": True,
        "network_accessed": False,
    }
    marker = {
        **marker_core,
        "receipt_sha256": _history_digest(json.dumps(
            marker_core,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )),
    }
    display_output = "\n".join(
        (
            replay_output,
            json.dumps(
                marker,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ),
            f"DATA_VALIDATION_OK: {validation.message}",
        )
    )
    evidence = _build_history_validation_evidence(
        validation_row,
        run_uid=history_run_uid,
        machine_output=replay_output,
        status="success",
        exit_code=0,
        started_at=validation_started_at,
        validation_message=validation.message,
    )
    history_output = _history_output_with_validation_evidence(
        display_output,
        evidence,
    )
    _task_history_finish(
        engine,
        history_run_uid,
        status="success",
        duration=0,
        exit_code=0,
        output=history_output,
        task_type="notice_eastmoney",
    )
    logger.info(
        "Revalidated existing notice batch without provider refetch: "
        "task=%s target=%s batch=%s",
        row.get("task_name"),
        target,
        receipt.get("batch_id"),
    )
    return True


def _task_history_start(
    engine, row: dict, *, run_uid: str | None = None, claim_first: bool = False,
) -> str | None:
    """Append one leased audit, optionally claiming in the same transaction."""
    task_id = int(row["id"])
    run_uid = str(run_uid or uuid.uuid4().hex)[:64]
    try:
        _ensure_task_history_table(engine)
        with engine.begin() as conn:
            if claim_first and not _claim_task_run(row, conn):
                return None
            claim_rows = conn.execute(
                text(
                    "SELECT last_run_status, last_run_at, last_triggered_at "
                    "FROM st_scheduled_tasks WHERE id=:task_id FOR UPDATE"
                ),
                {"task_id": task_id},
            ).mappings().all()
            if len(claim_rows) != 1:
                raise RuntimeError("scheduler task claim is unavailable")
            claim = claim_rows[0]
            claimed_at = _coerce_datetime(claim.get("last_run_at"))
            triggered_at = _coerce_datetime(claim.get("last_triggered_at"))
            if (
                str(claim.get("last_run_status") or "").strip().lower()
                != "running"
                or claimed_at is None
                or triggered_at is None
                or claimed_at != triggered_at
            ):
                raise RuntimeError("scheduler task claim identity differs")
            original_identity = _terminal_run_identity({
                "run_uid": run_uid, "task_id": task_id,
                "task_name": str(row.get("task_name") or "")[:255],
                "task_type": str(row.get("task_type") or "")[:64],
                "run_at": claimed_at, "host_name": gethostname()[:128],
                "scheduler_instance_id": _scheduler_instance_id[:128],
                "build_sha": _scheduler_build_commit_sha(),
                "trigger_source": str(row.get("_trigger_source") or "scheduled")[:32],
            })
            lease_output = encode_task_owner_lease(original_identity, claimed_at)
            conn.execute(
                text(
                    "INSERT INTO st_scheduled_task_history "
                    "(run_uid, task_id, task_name, task_type, run_at, status, "
                    "host_name, scheduler_instance_id, build_sha, "
                    "trigger_source, output) "
                    "VALUES (:run_uid, :task_id, :task_name, :task_type, :run_at, "
                    "'running', :host_name, :instance_id, :build_sha, "
                    ":trigger_source, :owner_lease)"
                ),
                {
                    "run_uid": run_uid,
                    "task_id": task_id,
                    "task_name": str(row.get("task_name") or "")[:255],
                    "task_type": str(row.get("task_type") or "")[:64],
                    "run_at": claimed_at,
                    "host_name": gethostname()[:128],
                    "instance_id": _scheduler_instance_id[:128],
                    "build_sha": _scheduler_build_commit_sha(),
                    "trigger_source": str(row.get("_trigger_source") or "scheduled")[:32],
                    "owner_lease": lease_output,
                },
            )
            # Preserve the actual committed claim tuple while this worker is
            # its owner. Terminal DB failure must not force recovery to infer
            # identity from the mutable task summary or a previous run.
            original_identity = _terminal_run_identity({
                "run_uid": run_uid, "task_id": task_id,
                "task_name": str(row.get("task_name") or "")[:255],
                "task_type": str(row.get("task_type") or "")[:64],
                "run_at": claimed_at, "host_name": gethostname()[:128],
                "scheduler_instance_id": _scheduler_instance_id[:128],
                "build_sha": _scheduler_build_commit_sha(),
                "trigger_source": str(row.get("_trigger_source") or "scheduled")[:32],
            })
        with _running_lock:
            _terminal_run_identities[run_uid] = original_identity
            _task_owner_leases[run_uid] = TaskOwnerLease(
                engine, original_identity, lease_output, clock=_now_shanghai_naive,
                on_lost=lambda: _stop_exact_child_after_owner_lease_loss(task_id, run_uid),
            )
            _terminal_stage_identities[run_uid] = None
            _terminal_session_identities[run_uid] = None
            if task_id in _running_task_ids:
                # A committed original audit belongs to this reservation even
                # before its worker starts or enters a lane semaphore.
                _running_history_uids[task_id] = run_uid
                if _shutdown_owned_runs is not None:
                    _shutdown_owned_runs[task_id] = run_uid
        return run_uid
    except Exception as exc:
        logger.warning("Failed to append scheduler history start for task %s: %s", task_id, exc)
        if claim_first:
            raise
        return None


def _stop_exact_child_after_owner_lease_loss(task_id: int, run_uid: str) -> None:
    """Lease loss never authorizes stopping QMT or a different job process."""
    with _running_lock:
        if _running_history_uids.get(task_id) != run_uid:
            return
        proc = _running_procs.get(task_id)
    if proc is not None:
        _terminate_process_and_confirm(proc, timeout_seconds=5.0)


def _activate_analysis_strategy_pool(
    connection,
    *,
    run_uid: str,
    task_type: str,
    publication_receipt: dict | None,
    allow_failed_parent: bool = False,
    decision_known_at: datetime | None = None,
    staged_in_transaction: bool = False,
) -> dict[str, object]:
    """Activate one validated pool in the scheduler-success transaction."""

    if task_type not in ANALYSIS_SCORE_PUBLICATION_TASK_TYPES:
        return {}
    from server.common.analysis_pool_receipt import publication_receipt_is_valid, publication_is_complete_empty
    if publication_receipt is not None and (
        not publication_receipt_is_valid(publication_receipt, engine=connection)
        or publication_receipt.get("run_uid") != run_uid
    ):
        raise RuntimeError("analysis pool activation score publication is unavailable")
    audit_rows = connection.execute(text("""
        SELECT task_type, status
        FROM st_scheduled_task_history
        WHERE run_uid=:run_uid
        LIMIT 2
    """), {"run_uid": run_uid}).mappings().all()
    if (
        len(audit_rows) != 1
        or str(audit_rows[0].get("task_type") or "").strip() != task_type
        or str(audit_rows[0].get("status") or "").strip().lower()
        not in ({"running", "failed"} if allow_failed_parent else {"running"})
    ):
        raise RuntimeError("analysis pool activation scheduler audit differs")
    history_rows = connection.execute(text("""
        SELECT run_uid, scheduler_job_id, publisher_task_type, trade_date,
               status, total, passed, executable_count,
               canonical_pool_sha256, build_sha, membership_snapshot_date,
               membership_snapshot_source, membership_proof_sha256,
               execution_time
        FROM st_recommended_run_history
        WHERE run_uid=:run_uid
        LIMIT 2
    """), {"run_uid": run_uid}).mappings().all()
    if len(history_rows) != 1:
        raise RuntimeError(
            "analysis pool activation history is unavailable or ambiguous"
        )
    history = history_rows[0]
    try:
        analysis_count = int(history.get("total") or 0)
        expected_rows = int(history.get("passed") or 0)
        executable_count = int(history.get("executable_count") or 0)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(
            "analysis pool activation counters are invalid"
        ) from exc
    if (
        str(history.get("run_uid") or "").strip().lower() != run_uid
        or str(history.get("scheduler_job_id") or "").strip().lower()
        != run_uid
        or str(history.get("publisher_task_type") or "").strip()
        != task_type
        or str(history.get("status") or "").strip().lower() != "done"
        or analysis_count <= 0
        or expected_rows < 0
        or executable_count < 0
        or executable_count > expected_rows
        or re.fullmatch(
            r"[0-9a-f]{64}",
            str(history.get("canonical_pool_sha256") or "").strip().lower(),
        ) is None
    ):
        raise RuntimeError("analysis pool activation history differs")
    trade_date = str(history.get("trade_date") or "")[:10]
    history_hash = str(
        history.get("canonical_pool_sha256") or ""
    ).strip().lower()
    history_build_sha = str(history.get("build_sha") or "").strip().lower()
    membership = {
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
        membership["snapshot_date"] != trade_date
        or membership["source"] != _QMT_MEMBERSHIP_PROVIDER
        or re.fullmatch(r"[0-9a-f]{64}", membership["proof_sha256"])
        is None
        or re.fullmatch(r"[0-9a-f]{40}", history_build_sha) is None
        or history_build_sha == "0" * 40
    ):
        raise RuntimeError("analysis pool activation membership identity differs")
    from server.engine.strategy_industry_history import (
        IndustrySnapshotIntegrityError,
        IndustrySnapshotNotReady,
        resolve_analysis_industry_membership_binding,
    )
    from server.common.pit_facts import normalize_decision_at

    score_decision = (
        ((publication_receipt or {}).get("score_snapshot") or {}).get("decision_at")
        or history.get("execution_time")
    )
    score_decision_at = normalize_decision_at(score_decision) if score_decision else None
    if (
        decision_known_at is not None
        and score_decision_at is not None
        and normalize_decision_at(decision_known_at) != score_decision_at
    ):
        raise RuntimeError("analysis pool activation score decision time differs")
    try:
        membership_binding = resolve_analysis_industry_membership_binding(
            connection,
            trade_date=trade_date,
            decision_known_at=(
                score_decision_at or decision_known_at or _now_shanghai_naive()
            ),
            expected_proof_sha256=membership["proof_sha256"],
        )
    except (IndustrySnapshotIntegrityError, IndustrySnapshotNotReady) as exc:
        raise RuntimeError("analysis pool activation membership proof differs") from exc
    if (
        membership_binding.get("snapshot_date") != trade_date
        or membership_binding.get("source") != membership["source"]
        or membership_binding.get("proof_sha256")
        != membership["proof_sha256"]
    ):
        raise RuntimeError("analysis pool activation membership proof differs")
    # save_outputs verified the full immutable projection on this connection.
    # Only the three live gate fields change between this readback and activation.
    staged_manifest = publication_receipt if staged_in_transaction and publication_receipt else read_persisted_pool_manifest(
        connection,
        trade_date,
        score_snapshot=(
            publication_receipt["score_snapshot"]
            if publication_receipt is not None
            else None
        ),
    )
    empty_pool = expected_rows == 0
    expected_publisher_run_uids = [run_uid]
    expected_publication_statuses = [] if empty_pool else None
    expected_membership_proofs = [membership]
    if (
        int(staged_manifest["analysis_count"]) != analysis_count
        or int(staged_manifest["recommendation_count"]) != expected_rows
        or int(staged_manifest["executable_count"]) != executable_count
        or (
            publication_receipt is not None
            and str(staged_manifest["canonical_pool_sha256"]).lower()
            != history_hash
        )
        or staged_manifest.get("publisher_run_uids")
        != expected_publisher_run_uids
        or (
            empty_pool
            and staged_manifest.get("publication_statuses")
            != expected_publication_statuses
        )
        or (
            not empty_pool
            and staged_manifest.get("publication_statuses") not in (
                ["PENDING"],
                ["ACTIVE"],
            )
        )
        or staged_manifest.get("live_gate_alignment") is not True
        or staged_manifest.get("membership_proofs")
        != expected_membership_proofs
        or (empty_pool and executable_count != 0)
        or (empty_pool and not publication_is_complete_empty(staged_manifest))
        or (
            not empty_pool
            and executable_count == 0
            and not research_only_publication_is_safe(staged_manifest)
        )
    ):
        raise RuntimeError("analysis pool activation manifest differs")
    state = connection.execute(text("""
        SELECT COUNT(*) AS total_rows,
               SUM(CASE WHEN publication_status='PENDING' THEN 1 ELSE 0 END)
                   AS pending_rows,
               SUM(CASE WHEN publication_status='ACTIVE' THEN 1 ELSE 0 END)
                   AS active_rows,
               SUM(CASE WHEN publication_status='ACTIVE'
                         AND recommend_status=candidate_recommend_status
                         AND ordinary_buy_eligible=
                             candidate_ordinary_buy_eligible
                        THEN 1 ELSE 0 END) AS aligned_active_rows
        FROM st_recommended_stocks
        WHERE pick_date=:trade_date
          AND publisher_run_uid=:run_uid
    """), {
        "trade_date": history.get("trade_date"),
        "run_uid": run_uid,
    }).mappings().one()
    total_rows = int(state.get("total_rows") or 0)
    pending_rows = int(state.get("pending_rows") or 0)
    active_rows = int(state.get("active_rows") or 0)
    aligned_active_rows = int(state.get("aligned_active_rows") or 0)
    if total_rows != expected_rows:
        raise RuntimeError("analysis pool activation row count differs")
    def activation_receipt() -> dict[str, object]:
        core: dict[str, object] = {
            "schema": "probiga.analysis-pool-activation-receipt.v1",
            "status": "VERIFIED_EMPTY" if empty_pool else "VERIFIED_ACTIVE",
            "target_trade_date": trade_date,
            "run_uid": run_uid,
            "publisher_task_type": task_type,
            "build_sha": history_build_sha,
            "analysis_count": analysis_count,
            "recommendation_count": expected_rows,
            "executable_count": executable_count,
            "canonical_pool_sha256": history_hash,
            "membership_proof_sha256": membership["proof_sha256"],
            "membership_source_snapshot_date": membership_binding["source_snapshot_date"],
            "publication_status": "EMPTY" if empty_pool else "ACTIVE",
        }
        return {
            **core,
            "activation_receipt_sha256": _history_digest(json.dumps(
                core,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            )),
        }

    if active_rows == expected_rows and aligned_active_rows == expected_rows:
        return activation_receipt()
    if pending_rows != expected_rows or active_rows != 0:
        raise RuntimeError("analysis pool activation state is mixed")
    result = connection.execute(text("""
        UPDATE st_recommended_stocks
        SET recommend_status=candidate_recommend_status,
            ordinary_buy_eligible=candidate_ordinary_buy_eligible,
            publication_status='ACTIVE'
        WHERE pick_date=:trade_date
          AND publisher_run_uid=:run_uid
          AND publication_status='PENDING'
    """), {
        "trade_date": history.get("trade_date"),
        "run_uid": run_uid,
    })
    if int(result.rowcount or 0) != expected_rows:
        raise RuntimeError("analysis pool activation did not update exact rows")
    activated = connection.execute(text("""
        SELECT COUNT(*)
        FROM st_recommended_stocks
        WHERE pick_date=:trade_date
          AND publisher_run_uid=:run_uid
          AND publication_status='ACTIVE'
          AND recommend_status=candidate_recommend_status
          AND ordinary_buy_eligible=candidate_ordinary_buy_eligible
    """), {
        "trade_date": history.get("trade_date"),
        "run_uid": run_uid,
    }).scalar()
    if int(activated or 0) != expected_rows:
        raise RuntimeError("analysis pool activation readback differs")
    if staged_in_transaction:
        return activation_receipt()
    activated_manifest = read_persisted_pool_manifest(
        connection,
        trade_date,
        score_snapshot=(
            publication_receipt["score_snapshot"]
            if publication_receipt is not None
            else None
        ),
    )
    if (
        (activated_manifest.get("publication_statuses") != ["ACTIVE"] and not publication_is_complete_empty(activated_manifest))
        or activated_manifest.get("live_gate_alignment") is not True
        or activated_manifest.get("publisher_run_uids") != [run_uid]
        or activated_manifest.get("membership_proofs") != [membership]
        or int(activated_manifest["analysis_count"]) != analysis_count
        or int(activated_manifest["recommendation_count"]) != expected_rows
        or int(activated_manifest["executable_count"]) != executable_count
        or (
            publication_receipt is not None
            and str(activated_manifest["canonical_pool_sha256"]).lower()
            != history_hash
        )
        or (
            executable_count == 0
            and not research_only_publication_is_safe(activated_manifest)
            and not publication_is_complete_empty(activated_manifest)
        )
    ):
        raise RuntimeError("analysis pool activated manifest differs")
    return activation_receipt()


def activate_persisted_analysis_pool(engine, run_uid: str) -> dict[str, object]:
    """Recover an exact completed publisher pool without replaying its score snapshot."""

    normalized = str(run_uid or "").strip().lower()
    if re.fullmatch(r"[0-9a-f]{32}", normalized) is None:
        raise ValueError("analysis publication run_uid is invalid")
    with engine.begin() as connection:
        history = connection.execute(text(
            "SELECT publisher_task_type FROM st_recommended_run_history "
            "WHERE run_uid=:run_uid LIMIT 2"
        ), {"run_uid": normalized}).mappings().all()
        if len(history) != 1:
            raise RuntimeError("analysis publication history is unavailable or ambiguous")
        receipt = _activate_analysis_strategy_pool(
            connection,
            run_uid=normalized,
            task_type=str(history[0].get("publisher_task_type") or ""),
            publication_receipt=None,
            allow_failed_parent=True,
        )
    return {
        **receipt,
        "status": "ACTIVE",
        "run_uid": normalized,
    }


def _completed_governance_payload(output: object) -> dict[str, object]:
    evidence = _history_validation_evidence(output)
    replay = str(evidence.get("replay_output") if evidence else "")
    matches: list[dict[str, object]] = []
    for raw_line in replay.splitlines():
        line = raw_line.strip()
        if not line.startswith("{"):
            continue
        try:
            payload = json.loads(line)
        except (TypeError, ValueError, json.JSONDecodeError):
            continue
        if (
            isinstance(payload, dict)
            and payload.get("status") == "ok"
            and payload.get("orchestration_status") == "COMPLETED"
            and payload.get("reason_code") == "GOVERNANCE_COMPLETED"
        ):
            matches.append(payload)
    if len(matches) != 1:
        raise RuntimeError(
            "daily delivery governance completion receipt is unavailable"
        )
    return matches[0]


def _load_local_delivery_api(
    path: str,
    *,
    timeout_seconds: int = 20,
    max_bytes: int = 4 * 1024 * 1024,
) -> dict:
    normalized_path = "/" + str(path or "").lstrip("/")
    request = Request(
        "http://127.0.0.1" + normalized_path,
        headers={
            "Accept": "application/json",
            "User-Agent": "probiga-daily-delivery/1",
        },
        method="GET",
    )
    with urlopen(request, timeout=max(1, int(timeout_seconds))) as response:
        raw = response.read(max_bytes + 1)
    if len(raw) > max_bytes:
        raise RuntimeError("daily delivery API response is too large")
    payload = json.loads(raw.decode("utf-8"))
    if not isinstance(payload, dict):
        raise RuntimeError("daily delivery API response is invalid")
    return payload


def _daily_delivery_expected_ticket_pool_identity(
    connection,
    *,
    target: str,
    build_sha: str,
) -> dict[str, object]:
    """Resolve the immutable publisher identity of the active exact-date pool."""

    from server.common.daily_delivery_control import load_published_analysis_receipt
    publication = load_published_analysis_receipt(connection, target)
    analysis_count = int(publication["analysis_count"])
    recommendation_count = int(publication["recommendation_count"])
    executable_count = int(publication["executable_count"])
    # The API below checks the active pool. Here we only need the exact
    # completed publication to pass as its expected identity.
    conditions = [
        "trade_date=:trade_date",
        "build_sha=:build_sha",
        "run_uid=:run_uid",
        "status='done'",
        "published_at IS NOT NULL",
    ]
    params = {"trade_date": target, "build_sha": build_sha,
              "run_uid": publication["run_uid"]}
    histories = connection.execute(text(
        "SELECT run_uid, trade_date, build_sha, status, total, passed, "
        "executable_count, canonical_pool_sha256, published_at "
        "FROM st_recommended_run_history WHERE "
        + " AND ".join(conditions)
        + " ORDER BY published_at DESC, id DESC LIMIT 1"
    ), params).mappings().all()
    if len(histories) != 1:
        raise RuntimeError("daily delivery ticket-pool publisher is unavailable")
    history = histories[0]
    run_uid = str(history.get("run_uid") or "").strip().lower()
    history_build_sha = str(history.get("build_sha") or "").strip().lower()
    pool_sha256 = str(
        history.get("canonical_pool_sha256") or ""
    ).strip().lower()
    try:
        history_analysis_count = int(history.get("total") or 0)
        history_recommendation_count = int(history.get("passed") or 0)
        history_executable_count = int(history.get("executable_count") or 0)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("daily delivery publisher counters are invalid") from exc
    if (
        re.fullmatch(r"[0-9a-f]{32}", run_uid) is None
        or str(history.get("trade_date") or "")[:10] != target
        or history_build_sha != build_sha
        or str(history.get("status") or "").strip().lower() != "done"
        or history.get("published_at") is None
        or re.fullmatch(r"[0-9a-f]{64}", pool_sha256) is None
        or pool_sha256 == "0" * 64
        or analysis_count <= 0
        or analysis_count != history_analysis_count
        or recommendation_count != history_recommendation_count
        or executable_count != history_executable_count
        or executable_count < 0
        or executable_count > recommendation_count
        or str(publication.get("canonical_pool_sha256") or "").strip().lower()
        != pool_sha256
    ):
        raise RuntimeError("daily delivery ticket-pool publisher differs")
    return {
        "run_uid": run_uid,
        "build_sha": history_build_sha,
        "canonical_pool_sha256": pool_sha256,
        "recommendation_count": recommendation_count,
    }


def _daily_delivery_runtime_health(
    output: object,
    *,
    engine=None,
) -> dict[str, object]:
    """Verify the real production services and both user-facing result APIs."""

    production = (
        str(os.environ.get("PROBIGA_DEPLOYMENT_MODE") or "").strip().lower()
        == "production"
    )
    if not production:
        return {
            "production_runtime_required": False,
            "api_health_verified": None,
            "scheduler_health_verified": None,
            "scheduler_health_build_sha": None,
            "linux_scheduler_verified": None,
            "linux_scheduler_instance_id": None,
            "qmt_windows_scheduler_verified": None,
            "qmt_windows_scheduler_instance_id": None,
            "strategy_pool_api_verified": None,
            "ticket_pool_api_verified": None,
        }
    governance = _completed_governance_payload(output)
    target = str(governance.get("trade_date") or "")
    governance_run_uid = str(governance.get("run_uid") or "").strip().lower()
    build_sha = _scheduler_build_commit_sha()
    windows_build_sha = runtime_component_build_sha("windows", expected_build_sha=build_sha)
    try:
        parsed_target = date.fromisoformat(target)
    except ValueError as exc:
        raise RuntimeError("daily delivery runtime target is invalid") from exc
    if (
        parsed_target.isoformat() != target
        or re.fullmatch(r"[0-9a-f]{32}", governance_run_uid) is None
        or re.fullmatch(r"[0-9a-f]{40}", build_sha) is None
        or build_sha == "0" * 40
        or str(governance.get("build_commit_sha") or "").strip().lower()
        != build_sha
    ):
        raise RuntimeError("daily delivery runtime identity differs")
    ready, reason = _linux_active_release_ready(build_sha)
    if not ready:
        raise RuntimeError(f"daily delivery runtime is unavailable: {reason}")
    if engine is None:
        raise RuntimeError("daily delivery scheduler evidence store is unavailable")
    try:
        expected_poll_seconds = int(
            get_scheduler_runtime_config()["poll_seconds"]
        )
        with engine.connect() as connection:
            linux_ready, linux_detail = (
                check_linux_standalone_active_release(
                    connection,
                    expected_build_sha=build_sha,
                    expected_poll_seconds=expected_poll_seconds,
                )
            )
            qmt_ready, qmt_detail = check_qmt_windows_edge_release_receipt(
                connection,
                expected_build_sha=windows_build_sha,
                expected_poll_seconds=expected_poll_seconds,
            )
    except Exception as exc:
        raise RuntimeError(
            "daily delivery scheduler evidence is unavailable"
        ) from exc
    linux_current = linux_detail.get("current") if linux_ready else None
    qmt_identity = qmt_detail.get("identity") if qmt_ready else None
    qmt_current = (
        qmt_identity.get("current")
        if isinstance(qmt_identity, dict)
        else None
    )
    if not linux_ready or not isinstance(linux_current, dict):
        raise RuntimeError("daily delivery Linux scheduler identity differs")
    if not qmt_ready or not isinstance(qmt_current, dict):
        raise RuntimeError("daily delivery QMT scheduler identity differs")
    linux_instance_id = str(linux_current.get("instance_id") or "").strip()
    qmt_instance_id = str(qmt_current.get("instance_id") or "").strip()
    if (
        not linux_instance_id
        or not qmt_instance_id
        or str(linux_current.get("build_sha") or "").strip().lower()
        != build_sha
        or str(qmt_current.get("build_sha") or "").strip().lower()
        != windows_build_sha
    ):
        raise RuntimeError("daily delivery scheduler build identity differs")
    try:
        with engine.connect() as connection:
            expected_ticket_pool = _daily_delivery_expected_ticket_pool_identity(
                connection,
                target=target,
                build_sha=build_sha,
            )
    except Exception as exc:
        raise RuntimeError(
            "daily delivery ticket-pool evidence is unavailable"
        ) from exc
    from tools.run_strategy_governance_daily import validated_canonical_governance_replay
    replay = validated_canonical_governance_replay(governance)

    governance_api = _load_local_delivery_api(
        "/api/strategy-center/governance?trade_date=" + target
    )
    recommendation_api = _load_local_delivery_api(
        "/api/hot-data/recommended-stocks?trade_date="
        + target
        + "&expected_run_uid="
        + str(expected_ticket_pool["run_uid"])
        + "&expected_build_sha="
        + str(expected_ticket_pool["build_sha"])
        + "&expected_pool_sha256="
        + str(expected_ticket_pool["canonical_pool_sha256"])
    )
    recommendation_rows = recommendation_api.get("data")
    try:
        recommendation_count = int(recommendation_api.get("total") or 0)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("daily delivery ticket-pool API count is invalid") from exc
    if (
        governance_api.get("status") != "ok"
        or governance_api.get("is_canonical") is not True
        or governance_api.get("input_ready") is not True
        or str(governance_api.get("trade_date") or "")[:10] != target
        or str(governance_api.get("run_uid") or "").strip().lower()
        != governance_run_uid
        or (replay is not None and governance_api.get("canonical_result_hash") != replay["canonical_result_hash"])
        or governance_api.get("automatic_real_order_submission") is not False
        or governance_api.get("real_order_authority") is not False
    ):
        raise RuntimeError("daily delivery strategy-pool API differs")
    if (
        recommendation_api.get("error")
        or str(recommendation_api.get("date") or "")[:10] != target
        or not isinstance(recommendation_rows, list)
        or recommendation_count < 0
        or len(recommendation_rows) != recommendation_count
        or recommendation_api.get("identity_verified") is not True
        or recommendation_api.get("data_status") != "READY"
        or str(recommendation_api.get("run_uid") or "").strip().lower()
        != str(expected_ticket_pool["run_uid"])
        or str(recommendation_api.get("build_sha") or "").strip().lower()
        != build_sha
        or str(
            recommendation_api.get("canonical_pool_sha256") or ""
        ).strip().lower()
        != str(expected_ticket_pool["canonical_pool_sha256"])
        or recommendation_count
        != int(expected_ticket_pool["recommendation_count"])
    ):
        raise RuntimeError("daily delivery ticket-pool API differs")
    return {
        "production_runtime_required": True,
        "api_health_verified": True,
        "scheduler_health_verified": True,
        "scheduler_health_build_sha": build_sha,
        "linux_scheduler_verified": True,
        "linux_scheduler_instance_id": linux_instance_id,
        "qmt_windows_scheduler_verified": True,
        "qmt_windows_scheduler_instance_id": qmt_instance_id,
        "strategy_pool_api_verified": True,
        "strategy_pool_api_run_uid": governance_run_uid,
        "ticket_pool_api_verified": True,
        "ticket_pool_api_count": recommendation_count,
        "ticket_pool_api_run_uid": str(expected_ticket_pool["run_uid"]),
        "ticket_pool_api_build_sha": build_sha,
        "ticket_pool_api_sha256": str(
            expected_ticket_pool["canonical_pool_sha256"]
        ),
    }


def _require_governance_frozen_score(
    connection, *, governance_row: Mapping[str, object], analysis_run_uid: str,
    score_snapshot: Mapping[str, object],
) -> None:
    raw_proof = connection.execute(text("""
        SELECT /*+ MAX_EXECUTION_TIME(3000) */
               JSON_EXTRACT(result_json, '$.candidate_source.publication_proof')
        FROM st_strategy_governance_run
        WHERE run_uid=:run_uid AND result_hash=:result_hash
    """), {
        "run_uid": governance_row["run_uid"], "result_hash": governance_row["result_hash"],
    }).scalar_one_or_none()
    try:
        proof = json.loads(raw_proof) if isinstance(raw_proof, (str, bytes)) else raw_proof
    except ValueError as exc:
        raise RuntimeError("daily delivery governance frozen score proof is invalid") from exc
    if not isinstance(proof, Mapping) or any(proof.get(key) != value for key, value in {
        "status": "COMPLETED",
        "publisher_run_uid": analysis_run_uid,
        "build_sha": governance_row["build_commit_sha"],
        "analysis_score_snapshot_sha256": score_snapshot["payload_sha256"],
        "decision_known_at": score_snapshot["input_decision_at"],
    }.items()):
        raise RuntimeError("daily delivery governance did not consume the exact frozen score")


def _governance_deferred_shadow_degradation(
    connection, *, governance_row: Mapping[str, object], decision_known_at: str,
) -> dict[str, object] | None:
    from server.engine.strategy_center import validated_deferred_shadow_sources

    raw_source = connection.execute(text("""
        SELECT /*+ MAX_EXECUTION_TIME(3000) */
               CASE WHEN JSON_EXTRACT(result_json, '$.candidate_source.deferred_shadow_sources') IS NOT NULL
                      OR JSON_EXTRACT(result_json, '$.candidate_source.deferred_shadow_sources_hash') IS NOT NULL
                   THEN JSON_EXTRACT(result_json, '$.candidate_source')
               END
        FROM st_strategy_governance_run
        WHERE run_uid=:run_uid AND result_hash=:result_hash
    """), {
        "run_uid": governance_row["run_uid"], "result_hash": governance_row["result_hash"],
    }).scalar_one_or_none()
    if raw_source is None:
        return None
    try:
        candidate_source = json.loads(raw_source) if isinstance(raw_source, (str, bytes)) else raw_source
        sources = validated_deferred_shadow_sources(candidate_source)
        if not sources or sources[0]["decision_known_at"] != decision_known_at:
            raise ValueError("shadow source cutoff differs from the published score")
    except (TypeError, ValueError) as exc:
        raise RuntimeError("daily delivery governance shadow source evidence differs") from exc
    keys = [item["strategy_key"] for item in sources]
    return {
        "stage": "strategy_governance_daily",
        "reason_code": sources[0]["reason_code"],
        "count": len(keys),
        "strategy_key_sample": keys[:20],
        "strategy_key_sample_complete": len(keys) <= 20,
        "decision_known_at": decision_known_at,
        "deferred_shadow_sources_sha256": candidate_source["deferred_shadow_sources_hash"],
        "governance_result_sha256": governance_row["result_hash"],
    }


def _build_daily_result_delivery_receipt(
    connection,
    *,
    scheduler_run_uid: str,
    output: object,
    runtime_health: dict[str, object],
) -> dict[str, object]:
    """Prove data, active pool, governance, service safety, and one date."""

    evidence = _history_validation_evidence(output)
    governance = _completed_governance_payload(output)
    target = str(governance.get("trade_date") or "")
    governance_run_uid = str(governance.get("run_uid") or "").strip().lower()
    build_sha = str(governance.get("build_commit_sha") or "").strip().lower()
    try:
        parsed_target = date.fromisoformat(target)
    except ValueError as exc:
        raise RuntimeError("daily delivery target date is invalid") from exc
    if (
        parsed_target.isoformat() != target
        or evidence is None
        or evidence.get("validation_checked") is not True
        or evidence.get("validation_ok") is not True
        or str(evidence.get("run_uid") or "").strip().lower()
        != scheduler_run_uid
        or str(evidence.get("task_type") or "")
        != "strategy_governance_daily"
        or str(evidence.get("target_trade_date") or "") != target
        or re.fullmatch(r"[0-9a-f]{32}", governance_run_uid) is None
        or re.fullmatch(r"[0-9a-f]{40}", build_sha) is None
        or build_sha == "0" * 40
        or build_sha != _scheduler_build_commit_sha()
        or governance.get("automatic_real_order_submission") is not False
        or governance.get("real_order_authority") is not False
    ):
        raise RuntimeError("daily delivery governance identity differs")
    scheduler_rows = connection.execute(text("""
        SELECT run_uid, task_type, run_at, status, build_sha
        FROM st_scheduled_task_history
        WHERE run_uid=:run_uid
        LIMIT 2
    """), {"run_uid": scheduler_run_uid}).mappings().all()
    if len(scheduler_rows) != 1:
        raise RuntimeError("daily delivery scheduler audit is unavailable")
    scheduler_row = dict(scheduler_rows[0])
    scheduler_run_at = _coerce_datetime(scheduler_row.get("run_at"))
    if (
        scheduler_run_at is None
        or str(scheduler_row.get("run_uid") or "").strip().lower()
        != scheduler_run_uid
        or str(scheduler_row.get("task_type") or "")
        != "strategy_governance_daily"
        or str(scheduler_row.get("status") or "").strip().lower()
        != "running"
        or str(scheduler_row.get("build_sha") or "").strip().lower()
        != build_sha
        or str(evidence.get("build_sha") or "").strip().lower()
        != build_sha
    ):
        raise RuntimeError("daily delivery scheduler audit identity differs")
    governance_rows = connection.execute(text("""
        SELECT run_uid, trade_date, is_canonical, input_ready, input_hash,
               build_commit_sha, router_snapshot_hash, decision_hash,
               status, strategy_count, formal_count, shadow_count,
               combination_count, observation_count, confirmation_count,
               tradable_count, allocation_count, result_hash
        FROM st_strategy_governance_run
        WHERE run_uid=:run_uid
        LIMIT 2
    """), {"run_uid": governance_run_uid}).mappings().all()
    if len(governance_rows) != 1:
        raise RuntimeError("daily delivery canonical governance row is unavailable")
    governance_row = dict(governance_rows[0])
    if (
        str(governance_row.get("run_uid") or "").lower()
        != governance_run_uid
        or str(governance_row.get("trade_date") or "")[:10] != target
        or int(governance_row.get("is_canonical") or 0) != 1
        or int(governance_row.get("input_ready") or 0) != 1
        or str(governance_row.get("status") or "") != "COMPLETED"
        or str(governance_row.get("build_commit_sha") or "").lower()
        != build_sha
        or any(
            re.fullmatch(
                r"[0-9a-f]{64}",
                str(governance_row.get(field) or "").lower(),
            ) is None
            for field in (
                "input_hash", "router_snapshot_hash", "decision_hash",
                "result_hash",
            )
        )
    ):
        raise RuntimeError("daily delivery canonical governance proof differs")
    allocation = connection.execute(text("""
        SELECT COUNT(*) AS allocation_row_count,
               SUM(CASE WHEN target_type<>'CASH' THEN 1 ELSE 0 END)
                   AS allocation_count,
               SUM(CASE WHEN target_type='CASH' THEN 1 ELSE 0 END)
                   AS cash_count,
               SUM(CASE WHEN real_order_authority<>0 THEN 1 ELSE 0 END)
                   AS real_order_enabled_count
        FROM st_strategy_allocation_snapshot
        WHERE run_uid=:run_uid
    """), {"run_uid": governance_run_uid}).mappings().one()
    governance_counts = {
        field: int(governance_row.get(field) or 0)
        for field in (
            "observation_count",
            "confirmation_count",
            "tradable_count",
            "allocation_count",
        )
    }
    governance_pool_empty = not any(
        governance_counts[field]
        for field in (
            "observation_count",
            "confirmation_count",
            "tradable_count",
        )
    )
    if (
        any(value < 0 for value in governance_counts.values())
        or int(allocation.get("cash_count") or 0) != 1
        or int(allocation.get("allocation_row_count") or 0)
        != int(allocation.get("allocation_count") or 0) + 1
        or int(allocation.get("real_order_enabled_count") or 0) != 0
        or int(allocation.get("allocation_count") or 0)
        != governance_counts["allocation_count"]
        or (
            governance_pool_empty
            and governance_counts["allocation_count"] != 0
        )
    ):
        raise RuntimeError("daily delivery governance allocation safety differs")

    producer_rows = connection.execute(text("""
        SELECT run_uid, trade_date, build_sha, status, total, passed,
               executable_count, canonical_pool_sha256,
               membership_snapshot_date, membership_snapshot_source,
               membership_proof_sha256, started_at, published_at
        FROM st_recommended_run_history
        WHERE trade_date=:trade_date AND build_sha=:build_sha
          AND status='done'
        ORDER BY published_at DESC, id DESC
        LIMIT 1
    """), {"trade_date": target, "build_sha": build_sha}).mappings().all()
    if len(producer_rows) != 1:
        raise RuntimeError("daily delivery active pool producer is unavailable")
    producer = dict(producer_rows[0])
    producer_run_uid = str(producer.get("run_uid") or "").strip().lower()
    from server.common.daily_delivery_control import load_published_analysis_receipt
    from server.common.analysis_pool_receipt import publication_is_complete_empty
    decoded_score = []
    publication = load_published_analysis_receipt(
        connection, target, run_uid=producer_run_uid, capture_score=decoded_score.append,
    )
    planned_cutoff = f"{target}T{ANALYSIS_DAILY_PIPELINE_DECISION_TIME}"
    scoring_snapshot = publication["score_snapshot"]
    score_cutoff = scoring_snapshot.get("decision_at")
    score_proof = decoded_score[0] if len(decoded_score) == 1 else {}
    is_frozen_initial = (
        score_cutoff == planned_cutoff
        or "frozen_announcement_source" in score_proof
        or "frozen_core_inputs" in score_proof
    )
    frozen_announcement = frozen_core_inputs = None
    if is_frozen_initial:
        if (
            len(decoded_score) != 1
            or not isinstance(score_cutoff, str)
            or score_cutoff < planned_cutoff
            or scoring_snapshot.get("input_decision_at") != score_cutoff
        ):
            raise RuntimeError("daily delivery frozen score proof is unavailable")
        frozen_announcement = decoded_score[0].get("frozen_announcement_source")
        frozen_core_inputs = decoded_score[0].get("frozen_core_inputs")
        if (
            not isinstance(frozen_announcement, Mapping)
            or not isinstance(frozen_core_inputs, Mapping)
            or (frozen_core_inputs.get("announcement") or {}).get("dataset_id") != frozen_announcement["scheduler_run_uid"]
            or (frozen_core_inputs.get("announcement") or {}).get("root") != frozen_announcement["evidence_sha256"]
        ):
            raise RuntimeError("daily delivery score's exact frozen sources are unavailable")
        _require_governance_frozen_score(
            connection, governance_row=governance_row, analysis_run_uid=producer_run_uid,
            score_snapshot=scoring_snapshot,
        )
    from tools.run_strategy_governance_daily import validated_canonical_governance_replay
    replay = validated_canonical_governance_replay(governance)
    if replay is not None and (
        not is_frozen_initial
        or replay["canonical_result_hash"] != governance_row["result_hash"]
        or replay["analysis_run_uid"] != producer_run_uid
        or replay["analysis_score_snapshot_sha256"] != scoring_snapshot["payload_sha256"]
        or replay["decision_known_at"] != scoring_snapshot["input_decision_at"]
        or replay["membership_proof_sha256"] != producer["membership_proof_sha256"]
    ):
        raise RuntimeError("daily delivery governance replay proof differs from the active formal score")
    manifest = read_persisted_pool_manifest(connection, target, score_snapshot=publication["score_snapshot"])
    membership_proofs = manifest.get("membership_proofs")
    analysis_count = int(manifest.get("analysis_count") or 0)
    recommendation_count = int(manifest.get("recommendation_count") or 0)
    executable_count = int(manifest.get("executable_count") or 0)
    empty_analysis_pool = recommendation_count == 0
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
        re.fullmatch(r"[0-9a-f]{32}", producer_run_uid) is None
        or str(producer.get("trade_date") or "")[:10] != target
        or str(producer.get("build_sha") or "").lower() != build_sha
        or str(producer.get("status") or "") != "done"
        or producer.get("published_at") is None
        or manifest.get("live_gate_alignment") is not True
        or analysis_count <= 0
        or analysis_count != int(producer.get("total") or 0)
        or recommendation_count < 0
        or recommendation_count != int(producer.get("passed") or 0)
        or executable_count < 0
        or executable_count > recommendation_count
        or executable_count != int(producer.get("executable_count") or 0)
        or str(manifest.get("canonical_pool_sha256") or "").lower()
        != str(producer.get("canonical_pool_sha256") or "").lower()
        or producer_membership["snapshot_date"] != target
        or producer_membership["source"] != _QMT_MEMBERSHIP_PROVIDER
        or re.fullmatch(
            r"[0-9a-f]{64}", producer_membership["proof_sha256"]
        ) is None
        or (
            empty_analysis_pool
            and (
                executable_count != 0
                or manifest.get("publisher_run_uids") != [producer_run_uid]
                or manifest.get("publication_statuses") != []
                or membership_proofs != [producer_membership]
                or not publication_is_complete_empty(manifest)
            )
        )
        or (
            not empty_analysis_pool
            and (
                manifest.get("publisher_run_uids") != [producer_run_uid]
                or manifest.get("publication_statuses") != ["ACTIVE"]
                or not isinstance(membership_proofs, list)
                or membership_proofs != [producer_membership]
            )
        )
    ):
        raise RuntimeError("daily delivery active strategy pool differs")

    required_dependencies = tuple(
        _DAILY_ANALYSIS_EVIDENCE_DEPENDENCIES["strategy_governance_daily"]
    )
    placeholders = ",".join(
        f":delivery_dependency_{index}"
        for index in range(len(required_dependencies))
    )
    dependency_params = {
        f"delivery_dependency_{index}": task_type
        for index, task_type in enumerate(required_dependencies)
    }
    dependency_rows = [
        dict(row)
        for row in connection.execute(text(f"""
            SELECT id AS history_id, run_uid, task_type, run_at, finished_at,
                   status, exit_code, output, build_sha
            FROM st_scheduled_task_history
            WHERE task_type IN ({placeholders})
              AND run_at>=:delivery_history_start
              AND run_at<:delivery_history_end
            ORDER BY task_type, id DESC
        """), {
            **dependency_params,
            "delivery_history_start": datetime.combine(
                parsed_target, datetime_time.min
            ),
            "delivery_history_end": datetime.combine(
                scheduler_run_at.date() + timedelta(days=1),
                datetime_time.min,
            ),
        }).mappings()
    ]
    component_build_shas = _dependency_component_build_shas(
        connection, required_dependencies, local_build_sha=build_sha,
    )
    finance_history = _load_completed_stock_finance_history(
        connection, target=target,
        current_linux_build_sha=component_build_shas["linux"], decision_at=scheduler_run_at,
    )
    certified_announcement_history = None
    latest_by_type = _latest_daily_histories_for_target(
        dependency_rows,
        expected_trade_date=target,
        expected_build_sha=build_sha,
        component_build_shas=component_build_shas,
        completed_stock_finance_history=finance_history,
    )
    if frozen_announcement is not None:
        exact_announcements = [
            row for row in dependency_rows if row["task_type"] == "qmt_announcement_pit"
            and row["run_uid"] == frozen_announcement["scheduler_run_uid"]
        ]
        if len(exact_announcements) != 1:
            raise RuntimeError("daily delivery frozen announcement task identity differs")
        exact_row = exact_announcements[0]
        exact_evidence = _history_validation_evidence(exact_row.get("output")) or {}
        bound_evidence_sha256 = None
        if (
            exact_evidence
            and exact_evidence.get("evidence_sha256") != frozen_announcement["evidence_sha256"]
        ):
            source = select_frozen_initial_announcement_source(
                connection, trade_date=target, decision_at=scheduler_run_at,
                required_run_uid=str(frozen_announcement["scheduler_run_uid"]),
                consumer_release_id=runtime_contract_build_sha(expected_build_sha=build_sha),
            )
            if source is not None and getattr(source, "receipt", None):
                raw_receipt = {
                    key: value
                    for key, value in source.receipt.items()
                    if key not in ("stage_finished_at", "stage_attempt_uid", "stage_evidence_sha256")
                }
                try:
                    bound_evidence_sha256 = bind_announcement_receipt_checkpoint(
                        exact_evidence, raw_receipt,
                    )["evidence_sha256"]
                except Exception:
                    bound_evidence_sha256 = None
        if (
            (
                exact_evidence.get("evidence_sha256") != frozen_announcement["evidence_sha256"]
                and bound_evidence_sha256 != frozen_announcement["evidence_sha256"]
            )
            or exact_evidence.get("input_receipt_root_sha256") != frozen_announcement["input_receipt_root_sha256"]
            or exact_row.get("build_sha") != frozen_announcement["producer_build_sha"]
        ):
            raise RuntimeError("daily delivery frozen announcement evidence differs")
        if exact_row["build_sha"] != component_build_shas["windows"]:
            certified_announcement_history = _load_certified_initial_announcement_history(
                connection, target=target, linux_build_sha=build_sha, decision_at=scheduler_run_at,
                required_run_uid=str(frozen_announcement["scheduler_run_uid"]),
            )
            if certified_announcement_history is None:
                raise RuntimeError("daily delivery original announcement contract differs")
            exact_row = certified_announcement_history
        latest_by_type["qmt_announcement_pit"] = exact_row
    selected = [
        latest_by_type[task_type]
        for task_type in required_dependencies
        if task_type in latest_by_type
    ]
    ready, reason = evaluate_immutable_daily_dependency_histories(
        "strategy_governance_daily",
        selected,
        now=scheduler_run_at,
        expected_trade_date=target,
        expected_build_sha=build_sha,
        component_build_shas=component_build_shas,
        completed_stock_finance_history=finance_history,
        certified_initial_announcement_history=certified_announcement_history,
    )
    if not ready:
        raise RuntimeError(f"daily delivery base data differs: {reason}")
    production_runtime_required = runtime_health.get(
        "production_runtime_required"
    ) is True
    if production_runtime_required and any(
        runtime_health.get(field) is not True
        for field in (
            "api_health_verified",
            "scheduler_health_verified",
            "linux_scheduler_verified",
            "qmt_windows_scheduler_verified",
            "strategy_pool_api_verified",
            "ticket_pool_api_verified",
        )
    ):
        raise RuntimeError("daily delivery production API proof differs")
    if (
        production_runtime_required
        and (
            str(runtime_health.get("strategy_pool_api_run_uid") or "")
            != governance_run_uid
            or str(runtime_health.get("ticket_pool_api_run_uid") or "")
            != producer_run_uid
            or str(
                runtime_health.get("ticket_pool_api_build_sha") or ""
            ).strip().lower() != build_sha
            or str(
                runtime_health.get("ticket_pool_api_sha256") or ""
            ).strip().lower()
            != str(manifest.get("canonical_pool_sha256") or "").strip().lower()
            or int(runtime_health.get("ticket_pool_api_count") or 0)
            != int(manifest["recommendation_count"])
            or str(
                runtime_health.get("scheduler_health_build_sha") or ""
            ).strip().lower() != build_sha
        )
    ):
        raise RuntimeError("daily delivery production API result differs")
    dependency_proofs = []
    degradations = analysis_publication_degradations(publication, engine=connection)
    if is_frozen_initial:
        deferred_shadow = _governance_deferred_shadow_degradation(
            connection, governance_row=governance_row, decision_known_at=scoring_snapshot["input_decision_at"],
        )
        if deferred_shadow is not None:
            degradations.append(deferred_shadow)
    for task_type in required_dependencies:
        row = latest_by_type[task_type]
        evidence = _history_validation_evidence(row.get("output"))
        dependency_proofs.append({
            "task_type": task_type,
            "run_uid": str(row.get("run_uid") or ""),
            "evidence_sha256": str(evidence.get("evidence_sha256") or ""),
            "input_receipt_root_sha256": str(
                evidence.get("input_receipt_root_sha256") or ""
            ),
        })

    strategy_pool_status = "EMPTY" if governance_pool_empty else "ACTIVE"
    ticket_pool_empty = recommendation_count == 0
    ticket_pool_status = "EMPTY" if ticket_pool_empty else "ACTIVE"
    delivery_empty = governance_pool_empty and ticket_pool_empty
    core: dict[str, object] = {
        "schema": "probiga.daily-result-delivery-receipt.v1",
        "status": (
            "VERIFIED_EMPTY" if delivery_empty
            else "VERIFIED_DELIVERED"
        ),
        "target_trade_date": target,
        "scheduler_run_date": scheduler_run_at.date().isoformat(),
        "build_sha": build_sha,
        "scheduler_run_uid": scheduler_run_uid,
        "base_data_status": "READY",
        "data_quality_status": "DEGRADED" if degradations else "PASS",
        "degradations": degradations,
        "score_snapshot_sha256": publication["score_snapshot"]["payload_sha256"],
        "base_data_receipt_root_sha256": canonical_sha256(
            dependency_proofs
        ),
        "base_data_receipts": dependency_proofs,
        "governance_status": "COMPLETED",
        "governance_run_uid": governance_run_uid,
        "governance_input_sha256": str(governance_row["input_hash"]),
        "governance_decision_sha256": str(governance_row["decision_hash"]),
        "governance_result_sha256": str(governance_row["result_hash"]),
        "governance_observation_count": governance_counts["observation_count"],
        "governance_confirmation_count": governance_counts["confirmation_count"],
        "governance_tradable_count": governance_counts["tradable_count"],
        "governance_allocation_count": governance_counts["allocation_count"],
        "strategy_pool_status": strategy_pool_status,
        "ticket_pool_status": ticket_pool_status,
        "analysis_run_uid": producer_run_uid,
        "analysis_count": int(manifest["analysis_count"]),
        "recommendation_count": int(manifest["recommendation_count"]),
        "executable_count": int(manifest["executable_count"]),
        "canonical_pool_sha256": str(manifest["canonical_pool_sha256"]),
        "api_health_verified": runtime_health.get("api_health_verified"),
        "scheduler_health_verified": runtime_health.get(
            "scheduler_health_verified"
        ),
        "scheduler_health_build_sha": runtime_health.get(
            "scheduler_health_build_sha"
        ),
        "linux_scheduler_verified": runtime_health.get(
            "linux_scheduler_verified"
        ),
        "linux_scheduler_instance_id": runtime_health.get(
            "linux_scheduler_instance_id"
        ),
        "qmt_windows_scheduler_verified": runtime_health.get(
            "qmt_windows_scheduler_verified"
        ),
        "qmt_windows_scheduler_instance_id": runtime_health.get(
            "qmt_windows_scheduler_instance_id"
        ),
        "strategy_pool_api_verified": runtime_health.get(
            "strategy_pool_api_verified"
        ),
        "strategy_pool_api_run_uid": runtime_health.get(
            "strategy_pool_api_run_uid"
        ),
        "ticket_pool_api_verified": runtime_health.get(
            "ticket_pool_api_verified"
        ),
        "ticket_pool_api_run_uid": runtime_health.get(
            "ticket_pool_api_run_uid"
        ),
        "ticket_pool_api_build_sha": runtime_health.get(
            "ticket_pool_api_build_sha"
        ),
        "ticket_pool_api_sha256": runtime_health.get(
            "ticket_pool_api_sha256"
        ),
        "production_runtime_required": production_runtime_required,
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }
    strategy_release_id = strategy_release_identity()
    contract_release_id = runtime_contract_build_sha(expected_build_sha=build_sha)
    session_identity = daily_session_identity(target, contract_release_id)
    core.update(
        {
            "daily_run_id": session_identity["run_id"],
            "daily_session_uid": session_identity["session_uid"],
            "contract_release_id": contract_release_id,
            "strategy_release_id": strategy_release_id,
            "score_snapshot_id": score_snapshot_identity(core),
        }
    )
    if is_frozen_initial:
        producer_started = _coerce_datetime(producer.get("started_at"))
        if producer_started is None:
            raise RuntimeError("daily delivery frozen score start time is unavailable")
        core["frozen_score_snapshot"] = {
            **{field: scoring_snapshot[field] for field in (
                "trade_date", "decision_at", "input_decision_at", "payload_sha256",
            )},
            "evaluated_at": producer_started.isoformat(timespec="seconds"),
            "core_inputs": frozen_core_inputs,
        }
    return {
        **core,
        "delivery_receipt_sha256": canonical_sha256(core),
    }


def _daily_delivery_blocking_metadata(
    output: object,
    *,
    status: str,
    stage_name: str,
) -> dict[str, object]:
    """Extract public recovery metadata without trusting child text as SQL/data."""

    pending = [str(output or "")]
    seen: set[str] = set()
    payloads: list[dict[str, object]] = []
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        for line in source.splitlines():
            candidate = line.strip()
            if not candidate.startswith("{"):
                continue
            try:
                payload = json.loads(candidate)
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            payloads.append(payload)
            replay = payload.get("replay_output")
            if isinstance(replay, str):
                pending.append(replay)
    selected: dict[str, object] = {}
    for payload in reversed(payloads):
        if any(
            key in payload
            for key in ("reason_code", "error_code", "blocking_stage", "retryable")
        ):
            selected = payload
            break
    normalized_status = str(status or "failed").strip().lower()
    retryable = selected.get("retryable")
    if not isinstance(retryable, bool):
        retryable = normalized_status in {"failed", "timeout"} or bool(
            re.search(r"\bretryable\s*[=:]\s*true\b", str(output or ""), re.I)
        )
    error_code = str(
        selected.get("reason_code")
        or selected.get("error_code")
        or {
            "blocked": "DAILY_STAGE_BLOCKED",
            "timeout": "DAILY_STAGE_TIMEOUT",
            "stopped": "DAILY_STAGE_STOPPED",
        }.get(normalized_status, "DAILY_STAGE_FAILED")
    ).strip()[:128]
    blocking_stage = str(selected.get("blocking_stage") or stage_name).strip()[:64]
    detail = _redact_history_output(output)[-1000:].strip()
    return {
        "retryable": bool(retryable),
        "error_code": error_code,
        "blocking_stage": blocking_stage or stage_name,
        "error_detail": detail or error_code,
    }


_TERMINAL_IDENTITY_FIELDS = (
    "run_uid", "task_id", "task_name", "task_type", "run_at", "host_name",
    "scheduler_instance_id", "build_sha", "trigger_source",
)
_TERMINAL_STAGE_FIELDS = (
    "attempt_uid", "session_uid", "scheduler_run_uid", "stage_name", "shard_id",
    "fencing_token", "lease_owner", "started_at",
)
_TERMINAL_SESSION_FIELDS = (
    "id", "session_uid", "run_id", "trade_date", "release_id",
    "strategy_release_id", "started_at",
)


class _TerminalPersistencePending(RuntimeError):
    pass


class _TerminalPublicationRejected(RuntimeError):
    pass


def _terminal_values(value):
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if type(value) is dict:
        return {key: _terminal_values(item) for key, item in value.items()}
    if type(value) in (list, tuple):
        return [_terminal_values(item) for item in value]
    if value is None or type(value) in (str, int, bool, float):
        return value
    raise _TerminalPersistencePending("scheduler terminal database value is unsupported")


def _terminal_run_identity(row):
    value = _terminal_values({key: row[key] for key in _TERMINAL_IDENTITY_FIELDS})
    stamp = (datetime.fromisoformat(row["run_at"]) if type(row["run_at"]) is str
             else _coerce_datetime(row["run_at"]))
    value["run_at"] = stamp.isoformat() if stamp is not None else None
    if (re.fullmatch(r"[0-9a-f]{32}", str(value["run_uid"])) is None
            or type(value["task_id"]) is not int or value["task_id"] <= 0
            or not value["scheduler_instance_id"] or not value["run_at"]):
        raise _TerminalPersistencePending("scheduler terminal run identity differs")
    return value


def _terminal_stage_identity(row):
    if row is None:
        return None
    value = _terminal_values({key: row[key] for key in _TERMINAL_STAGE_FIELDS})
    stamp = (datetime.fromisoformat(row["started_at"]) if type(row["started_at"]) is str
             else _coerce_datetime(row["started_at"]))
    value["started_at"] = stamp.isoformat() if stamp is not None else None
    return value


def _terminal_session_identity(row):
    from server.common.daily_delivery_control import daily_session_identity
    if row is None:
        return None
    value = _terminal_values({key: row[key] for key in _TERMINAL_SESSION_FIELDS})
    stamp = (datetime.fromisoformat(row["started_at"]) if type(row["started_at"]) is str
             else _coerce_datetime(row["started_at"]))
    value["started_at"] = stamp.isoformat() if stamp is not None else None
    expected = daily_session_identity(value["trade_date"], value["release_id"])
    if (type(value["id"]) is not int or value["id"] <= 0 or not value["started_at"]
            or any(value[key] != expected[key] for key in expected)
            or re.fullmatch(r"[0-9a-f]{64}", str(value["strategy_release_id"])) is None):
        raise _TerminalPersistencePending("scheduler terminal session identity differs")
    return value


def _terminal_journal():
    from server.common.scheduler_terminal_journal import TerminalJournal
    return TerminalJournal(_detached_job_log_root(
        root=Path(__file__).resolve().parents[2], env={}))


def _invalidate_mysql_pool_after_transport_failure(engine) -> None:
    """Remove a socket that timed out mid-query before the next recovery retry."""

    if str(getattr(getattr(engine, "dialect", None), "name", "")).lower() != "mysql":
        return
    try:
        engine.dispose()
    except Exception as exc:
        logger.warning("Scheduler terminal MySQL pool disposal failed: %s", exc)


def _terminal_history_row(connection, uid, *, for_update=False):
    suffix = " FOR UPDATE" if for_update and connection.dialect.name != "sqlite" else ""
    rows = connection.execute(text(
        "SELECT * FROM st_scheduled_task_history WHERE run_uid=:uid" + suffix
    ), {"uid": uid}).mappings().all()
    if len(rows) != 1:
        raise _TerminalPersistencePending("scheduler terminal original run is unavailable")
    return dict(rows[0])


def _terminal_stage_row(connection, uid, *, for_update=False):
    from server.common.daily_delivery_control import ATTEMPT_TABLE
    suffix = " FOR UPDATE" if for_update and connection.dialect.name != "sqlite" else ""
    rows = connection.execute(text(
        f"SELECT * FROM {ATTEMPT_TABLE} WHERE scheduler_run_uid=:uid" + suffix
    ), {"uid": uid}).mappings().all()
    if len(rows) > 1:
        raise _TerminalPersistencePending("scheduler terminal daily attempt is ambiguous")
    return dict(rows[0]) if rows else None


def _terminal_session_row(connection, session_uid, *, for_update=False):
    from server.common.daily_delivery_control import SESSION_TABLE
    suffix = " FOR UPDATE" if for_update and connection.dialect.name != "sqlite" else ""
    rows = connection.execute(text(
        f"SELECT * FROM {SESSION_TABLE} WHERE session_uid=:uid" + suffix
    ), {"uid": session_uid}).mappings().all()
    if len(rows) != 1:
        raise _TerminalPersistencePending("scheduler terminal original session unavailable")
    return dict(rows[0])


def _terminal_observe(engine, uid, *, status, duration, exit_code, output,
                      task_type, publication_receipt):
    from server.common.scheduler_terminal_journal import canonical, digest
    journal = _terminal_journal()
    try:
        original = journal.read(uid, "OBSERVED")
    except FileNotFoundError:
        original = None
    prior = json.loads(original) if original is not None else None
    if prior is None:
        # Missing first observation with retained downstream evidence is not
        # a fresh run. Never manufacture a replacement predecessor.
        try:
            if next(journal.records(uid, ""), None) is not None:
                raise _TerminalPersistencePending("scheduler terminal original observation is missing")
        except FileNotFoundError:
            pass
    else:
        _terminal_validate_observation(prior, uid)
        journal.preserve(uid, "OBSERVED", prior)
    with _running_lock:
        identity = _terminal_run_identities.get(uid)
        stage = _terminal_stage_identities.get(uid)
        session = _terminal_session_identities.get(uid)
        session_expected = _terminal_session_expectations.get(uid)
    if prior is not None and identity is None:
        identity, stage = prior["identity"], prior["stage_identity"]
        session = prior["session_identity"]
    if identity is None:
        # This is an actual DB observation, never a fallback to last_run_output
        # or PID absence. A new owner may only replay an existing local original.
        with engine.connect() as connection:
            row = _terminal_history_row(connection, uid)
            if row["scheduler_instance_id"] != _scheduler_instance_id:
                raise RuntimeError("scheduler terminal original owner differs")
            identity = _terminal_run_identity(row)
            if task_type in _DAILY_CONTROL_STAGE_TYPES:
                stage = _terminal_stage_identity(_terminal_stage_row(connection, uid))
    elif (prior is None and task_type in _DAILY_CONTROL_STAGE_TYPES
            and stage is None):
        # A lost start-stage COMMIT response can leave the RAM cache empty
        # while the actual original attempt exists. None is not absence proof.
        with engine.connect() as connection:
            actual = _terminal_stage_identity(_terminal_stage_row(connection, uid))
        stage = actual
    if prior is None and stage is not None and session is None:
        with engine.connect() as connection:
            actual_session = _terminal_session_identity(
                _terminal_session_row(connection, stage["session_uid"]))
        if session_expected is None or any(
                actual_session[key] != value for key, value in session_expected.items()):
            raise _TerminalPersistencePending("scheduler terminal original session start unavailable")
        session = actual_session
    # Complete identities retained from the successful original start do not
    # depend on a live DB read to preserve the first child outcome. Publication
    # still rechecks every original tuple and current fence on the real DB.
    if identity["task_type"] != task_type or type(output) is not str:
        raise RuntimeError("scheduler terminal observed outcome identity differs")
    outcome = dict(status=status, duration=max(0, int(duration or 0)),
        exit_code=exit_code, output=_redact_history_output(output), task_type=task_type,
        publication_receipt=publication_receipt)
    observed = dict(schema="probiga.scheduler-terminal-observation.v1",
        identity=identity, stage_identity=stage, session_identity=session, outcome=outcome,
        observed_at=_now_shanghai_naive().replace(microsecond=0).isoformat())
    _terminal_validate_observation(observed, uid)
    if original is not None:
        if (prior["identity"] != identity or prior["stage_identity"] != stage
                or prior["session_identity"] != session):
            raise RuntimeError("scheduler terminal original identity changed")
        finalized = journal.read(uid, "FAILED_FINALIZATION")
        if finalized is not None:
            failed = json.loads(finalized)
            rejection = journal.read(uid, "REJECTED")
            _terminal_validate_observation(failed, uid)
            if (rejection is None or json.loads(rejection).get("observed_sha256") != digest(original)
                    or failed["identity"] != identity or failed["stage_identity"] != stage
                    or failed["session_identity"] != session
                    or failed["observed_at"] != prior["observed_at"]
                    or failed["outcome"]["status"] != "failed"
                    or failed["outcome"]["exit_code"] is not None):
                raise _TerminalPersistencePending("scheduler failed finalization original differs")
            journal.preserve(uid, "FAILED_FINALIZATION", failed)
            return journal, failed, False
        if prior["outcome"] != outcome:
            rejected = journal.read(uid, "REJECTED")
            if (rejected is None or json.loads(rejected).get("observed_sha256") != digest(original)
                    or status != "failed"):
                # DB finalization failures never replace an observed success.
                return journal, prior, False
            observed = dict(prior, outcome=dict(outcome, exit_code=None))
            journal.preserve(uid, "FAILED_FINALIZATION", observed)
            return journal, observed, False
        return journal, prior, False
    raw = journal.preserve(uid, "OBSERVED", observed)
    return journal, json.loads(raw), True


def _terminal_validate_observation(value, uid):
    if (type(value) is not dict or set(value) != {
            "schema", "identity", "stage_identity", "session_identity", "outcome", "observed_at"}
            or value["schema"] != "probiga.scheduler-terminal-observation.v1"
            or type(value["identity"]) is not dict
            or set(value["identity"]) != set(_TERMINAL_IDENTITY_FIELDS)
            or _terminal_run_identity(value["identity"]) != value["identity"]
            or value["identity"]["run_uid"] != uid
            or type(value["outcome"]) is not dict
            or set(value["outcome"]) != {"status", "duration", "exit_code", "output",
                                      "task_type", "publication_receipt"}
            or value["outcome"]["status"] not in {
                "success", "degraded", "blocked", "failed", "timeout", "stopped", "skipped"}
            or value["outcome"]["task_type"] != value["identity"]["task_type"]
            or type(value["outcome"]["duration"]) is not int
            or value["outcome"]["duration"] < 0
            or type(value["outcome"]["output"]) is not str
            or (value["outcome"]["exit_code"] is not None
                and type(value["outcome"]["exit_code"]) is not int)):
        raise _TerminalPersistencePending("scheduler terminal original schema differs")
    datetime.fromisoformat(value["observed_at"])
    stage = value["stage_identity"]
    if stage is not None and (type(stage) is not dict
            or set(stage) != set(_TERMINAL_STAGE_FIELDS)
            or _terminal_stage_identity(stage) != stage
            or stage["scheduler_run_uid"] != uid
            or stage["lease_owner"] != value["identity"]["scheduler_instance_id"]
            or stage["stage_name"] != value["identity"]["task_type"]):
        raise _TerminalPersistencePending("scheduler terminal original daily identity differs")
    session = value["session_identity"]
    if (stage is None and session is not None or stage is not None and (
            type(session) is not dict or set(session) != set(_TERMINAL_SESSION_FIELDS)
            or _terminal_session_identity(session) != session
            or stage["session_uid"] != session["session_uid"])):
        raise _TerminalPersistencePending("scheduler terminal original session schema differs")


def _terminal_snapshot(connection, uid, intent):
    history = _terminal_values(_terminal_history_row(connection, uid))
    daily = intent["outcome"]["task_type"] in _DAILY_CONTROL_STAGE_TYPES
    stage, session, receipts, activation = None, None, [], None
    if daily:
        from server.common.daily_delivery_control import RECEIPT_TABLE
        stage = _terminal_values(_terminal_stage_row(connection, uid))
        if stage is not None:
            session = _terminal_session_identity(_terminal_session_row(connection, stage["session_uid"]))
        receipts = [_terminal_values(dict(row)) for row in connection.execute(text(
            f"SELECT * FROM {RECEIPT_TABLE} WHERE scheduler_run_uid=:uid ORDER BY receipt_uid"
        ), {"uid": uid}).mappings().all()]
    if (intent["outcome"]["status"] == "success"
            and intent["outcome"]["task_type"] in ANALYSIS_SCORE_PUBLICATION_TASK_TYPES):
        # The run publication and activation receipt in history are immutable
        # originals. Later legal publications may change the live ACTIVE pool;
        # that mutable projection is not evidence against an earlier COMMIT.
        from decimal import Decimal

        rows = connection.execute(text(
            "SELECT * FROM st_recommended_run_history WHERE run_uid=:uid"
        ), {"uid": uid}).mappings().all()
        if len(rows) != 1:
            raise _TerminalPersistencePending("scheduler terminal publication original unavailable")
        # MySQL returns DECIMAL for the score threshold and market mood.
        # Preserve both precision and scale identically before and after COMMIT.
        activation = _terminal_values({
            key: format(value, "f") if isinstance(value, Decimal) and value.is_finite() else value
            for key, value in rows[0].items()
        })
    return dict(history=history, stage=stage, session_identity=session,
                receipts=receipts, activation=activation)


def _terminal_check_running(connection, uid, intent, *, for_update=False):
    daily = intent["outcome"]["task_type"] in _DAILY_CONTROL_STAGE_TYPES
    if daily and for_update and intent["stage_identity"] is not None:
        # Same session-first order as daily claim/renew/finish. Only the exact
        # original session is a lock target; a changed stage is rejected below.
        session = _terminal_session_identity(_terminal_session_row(
            connection, intent["stage_identity"]["session_uid"], for_update=True))
        if session != intent["session_identity"]:
            raise _TerminalPersistencePending("scheduler terminal original session differs")
        _terminal_stage_row(connection, uid, for_update=True)
    history = _terminal_history_row(connection, uid)
    if _terminal_run_identity(history) != intent["identity"]:
        raise _TerminalPersistencePending("scheduler terminal original run tuple differs")
    if history["status"] != "running" or history["finished_at"] is not None:
        return False
    suffix = " FOR UPDATE" if for_update and connection.dialect.name != "sqlite" else ""
    history_index = _task_history_lock_index(connection) if for_update else ""
    # DATETIME(0) claim stamps are not unique run identities. Lock the task and
    # require its latest actual audit UID, including same-second new claims.
    rows = connection.execute(text(
        "SELECT task_type,last_run_status,last_run_at,last_triggered_at "
        "FROM st_scheduled_tasks WHERE id=:id" + suffix
    ), {"id": intent["identity"]["task_id"]}).mappings().all()
    latest = connection.execute(text(
        f"SELECT run_uid FROM st_scheduled_task_history{history_index} WHERE task_id=:id "
        "ORDER BY id DESC LIMIT 1" + suffix
    ), {"id": intent["identity"]["task_id"]}).scalar()
    stamp = datetime.fromisoformat(intent["identity"]["run_at"])
    if (latest != uid or len(rows) != 1 or rows[0]["task_type"] != intent["identity"]["task_type"]
            or rows[0]["last_run_status"] != "running"
            or _coerce_datetime(rows[0]["last_run_at"]) != stamp
            or _coerce_datetime(rows[0]["last_triggered_at"]) != stamp):
        raise _TerminalPersistencePending("scheduler terminal current claim differs")
    if daily:
        stage = _terminal_stage_row(connection, uid)
        if (_terminal_stage_identity(stage) != intent["stage_identity"]
                or stage is not None and stage["status"] != "RUNNING"):
            raise _TerminalPersistencePending("scheduler terminal original daily fence differs")
        if stage is not None:
            session = _terminal_session_identity(_terminal_session_row(connection, stage["session_uid"]))
            if session != intent["session_identity"]:
                raise _TerminalPersistencePending("scheduler terminal original session differs")
            from server.common.daily_delivery_control import ATTEMPT_TABLE
            newest = connection.execute(text(
                f"SELECT MAX(fencing_token) FROM {ATTEMPT_TABLE} "
                "WHERE session_uid=:session_uid AND stage_name=:stage_name AND shard_id=:shard_id"
            ), stage).scalar()
            if newest != stage["fencing_token"]:
                raise _TerminalPersistencePending("scheduler terminal daily fence was superseded")
    return True


def _terminal_expired_publication(connection, journal, uid, intent, *, owner_lost=False):
    """Known publication rejection under the already held original daily locks."""
    if intent["outcome"]["status"] not in {"success", "degraded"}:
        return intent
    owner_expired = task_owner_lease_expired(
        _terminal_history_row(connection, uid), now=_now_shanghai_naive())
    if not owner_expired:
        if owner_lost:
            raise _TerminalPersistencePending("original task ownership was lost before publication")
        if intent["outcome"]["task_type"] not in _DAILY_CONTROL_STAGE_TYPES:
            return intent
        stage = _terminal_stage_row(connection, uid)
        if stage is None:
            return intent  # Existing stage validator gives a definite rejection.
        until = _coerce_datetime(stage["lease_until"])
        if until is not None and until >= _now_shanghai_naive():
            return intent
    from server.common.scheduler_terminal_journal import digest
    original = journal.read(uid, "OBSERVED")
    journal.preserve(uid, "REJECTED", dict(
        schema="probiga.scheduler-terminal-rejection.v1",
        observed_sha256=digest(original), exception_type=(
            "SchedulerTaskOwnerLeaseExpired" if owner_expired else "DailyPublicationLeaseExpired")))
    outcome = dict(intent["outcome"], status="failed", exit_code=None,
        output=intent["outcome"]["output"] +
        ("\nTASK_OWNER_LEASE_EXPIRED: exact run lease expired; " if owner_expired else
         "\nDAILY_DELIVERY_FINALIZATION_FAILED: publication lease expired; ") +
        "original process result retained in OBSERVED; no publication retried.")
    failed = dict(intent, outcome=outcome)
    journal.preserve(uid, "FAILED_FINALIZATION", failed)
    return failed


def _terminal_confirm(engine, journal, uid, intent):
    from server.common.scheduler_terminal_journal import canonical, digest
    with engine.connect() as connection:
        observed = _terminal_snapshot(connection, uid, intent)
    for name, raw in journal.records(uid, "PREPARED."):
        prepared = json.loads(raw)
        if (prepared["intent_sha256"] == digest(canonical(intent))
                and prepared["snapshot"] == observed):
            journal.preserve(uid, "COMMITTED", dict(
                schema="probiga.scheduler-terminal-commit-observation.v1",
                intent_sha256=digest(canonical(intent)), prepared_sha256=digest(raw)))
            return True
    return False


def _terminal_update_projection(connection, intent, output):
    identity, outcome = intent["identity"], intent["outcome"]
    stamp = datetime.fromisoformat(identity["run_at"])
    projection = dict(status=outcome["status"], duration=outcome["duration"],
                      output=output, run_at=stamp)
    if outcome["status"] == "skipped":
        current = _terminal_history_row(connection, identity["run_uid"])
        finished = _coerce_datetime(current["finished_at"])
        latest = connection.execute(text(
            "SELECT run_uid FROM st_scheduled_task_history WHERE task_id=:task_id ORDER BY id DESC LIMIT 1"
        ), identity).scalar()
        if (latest != identity["run_uid"] or current["task_type"] != identity["task_type"]
                or current["task_id"] != identity["task_id"] or current["status"] != "skipped"
                or current["exit_code"] != 0 or finished is None or finished < stamp
                or _coerce_datetime(current["run_at"]) != stamp):
            raise _TerminalPersistencePending("scheduler skip original terminal differs")
        rows = connection.execute(text(
            "SELECT run_at,finished_at,status,duration,output FROM st_scheduled_task_history "
            "WHERE task_id=:task_id AND task_type=:task_type AND id<:current_id "
            "AND (status IS NULL OR status<>'skipped') ORDER BY id DESC LIMIT 1"
        ), {**identity, "current_id": current["id"]}).mappings().all()
        prior = dict(rows[0]) if rows else None
        if prior is not None and (prior["status"] not in {
                "success", "degraded", "blocked", "failed", "timeout", "stopped"}
                or _coerce_datetime(prior["run_at"]) is None
                or _coerce_datetime(prior["finished_at"]) is None
                or not _coerce_datetime(prior["run_at"]) <= _coerce_datetime(prior["finished_at"]) <= stamp
                or type(prior["duration"]) is not int or prior["duration"] < 0):
            raise _TerminalPersistencePending("scheduler skip prior terminal projection differs")
        projection = (dict(status=prior["status"], duration=prior["duration"],
                           output=prior["output"], run_at=prior["run_at"])
                      if prior else dict(status=None, duration=None, output=None, run_at=None))
    result = connection.execute(text(
        "UPDATE st_scheduled_tasks SET last_run_status=:status, last_run_duration=:duration, "
        "last_run_output=:output, last_run_at=:run_at, updated_at=:finished_at "
        "WHERE id=:task_id AND task_type=:task_type AND last_run_status='running' "
        "AND last_run_at=:claimed_at AND last_triggered_at=:claimed_at"
    ), {**identity, **projection, "claimed_at": stamp,
        "finished_at": datetime.fromisoformat(intent["observed_at"])})
    if int(result.rowcount or 0) != 1:
        raise _TerminalPersistencePending("scheduler terminal current projection CAS lost")


def _premarket_work_reference(output: object) -> dict:
    from server.common.frozen_strategy_pool_work import PREMARKET_POOL_WORK_REF_SCHEMA
    from server.common.scheduler_validation import _single_nested_machine_payload

    evidence = _history_validation_evidence(output)
    reference = _single_nested_machine_payload(
        str((evidence or {}).get("replay_output") or output), schema=PREMARKET_POOL_WORK_REF_SCHEMA,
    )
    if not isinstance(reference, dict):
        raise RuntimeError("premarket pool prepared score reference is unavailable")
    return reference


def _premarket_publication_context(engine, journal, run_uid, output):
    from sqlalchemy.exc import SQLAlchemyError
    from server.common.daily_delivery_control import (
        load_frozen_premarket_announcement, load_frozen_premarket_external_context,
    )
    from server.common.frozen_strategy_pool_work import read_frozen_pool_work

    reference = _premarket_work_reference(output)
    work = read_frozen_pool_work(
        journal, reference, run_uid=run_uid, build_sha=_scheduler_build_commit_sha(),
        trade_date=str(reference["trade_date"]),
        engine=engine,
    )
    slot = resolve_strategy_pool_decision_slot(
        engine, data_trade_date=work["trade_date"], phase="PREMARKET_REVISION",
        evaluated_at=datetime.fromisoformat(work["scoring"]["evaluated_at"]),
    )
    contract = runtime_contract_build_sha(expected_build_sha=work["build_sha"])
    source = load_frozen_premarket_announcement(engine, work["trade_date"], contract, slot)
    if source is None or source.receipt["stage_evidence_sha256"] != work["source_evidence_sha256"]:
        raise RuntimeError("prepared premarket announcement stage changed")
    try:
        external = load_frozen_premarket_external_context(engine, work["trade_date"], contract, slot)
    except (ValueError, RuntimeError, SQLAlchemyError) as exc:
        logger.warning("Premarket optional external snapshot unavailable: %s", type(exc).__name__)
        external = None
    return work, slot, external


def _task_history_finish(
    engine,
    run_uid: str | None,
    *,
    status: str,
    duration: int,
    exit_code: int | None,
    output: object,
    task_type: str = "",
    publication_receipt: dict | None = None,
) -> None:
    if not run_uid:
        return
    run_uid = str(run_uid)
    with _running_lock:
        owner_lease = _task_owner_leases.get(run_uid)
    if (owner_lease is not None and owner_lease.lost.is_set()
            and status in {"success", "degraded"}):
        status, publication_receipt = "failed", None
        output = "TASK_OWNER_LEASE_LOST: exact run ownership could not be renewed.\n" + str(output or "")
    normalized_task_type = str(task_type or "").strip()
    daily_control_required = normalized_task_type in _DAILY_CONTROL_STAGE_TYPES
    journal = intent = None
    try:
        journal, intent, fresh_observation = _terminal_observe(engine, run_uid, status=status,
            duration=duration, exit_code=exit_code, output=output,
            task_type=normalized_task_type, publication_receipt=publication_receipt)
    except Exception:
        # Retain the original observation in RAM AND its worker ownership if
        # the job-log durable boundary is unavailable. Never relabel it failed.
        with _running_lock:
            _pending_terminal_writes.setdefault(run_uid, dict(status=status,
                duration=duration, exit_code=exit_code, output=_redact_history_output(output),
                task_type=normalized_task_type, publication_receipt=publication_receipt,
                _durable=False))
        logger.warning("Scheduler terminal original retention pending for %s", run_uid)
        return
    values = intent["outcome"]
    status, duration, exit_code, output, publication_receipt = (
        values["status"], values["duration"], values["exit_code"],
        values["output"], values["publication_receipt"])
    with _running_lock:
        _pending_terminal_writes[run_uid] = dict(values, _durable=True)
    runtime_health: dict[str, object] = {}
    terminal_step = "verify_original"
    try:
        # COMMIT may have succeeded before the connection failed. Read exact
        # prior prepared history+stage+receipt originals before any side effect.
        with engine.connect() as connection:
            running = _terminal_check_running(connection, run_uid, intent)
        if not running:
            if not _terminal_confirm(engine, journal, run_uid, intent):
                raise _TerminalPersistencePending("scheduler terminal committed original differs")
            with _running_lock:
                _pending_terminal_writes.pop(run_uid, None)
            return
        if fresh_observation and daily_control_required and status in {"success", "degraded"}:
            terminal_step = "refresh_stage_lease"
            with engine.connect() as connection:
                stage = _terminal_stage_row(connection, run_uid)
            if stage is not None:
                # Preserve normal long validation renewal, but only after its
                # first original is durable. Restart/retry does not extend an
                # already expired publication lease backwards.
                _refresh_daily_stage_lease_for_publication(engine, stage_attempt=stage)
        if status == "success" and normalized_task_type == "strategy_governance_daily":
            terminal_step = "verify_governance_runtime"
            runtime_health = _daily_delivery_runtime_health(output, engine=engine)
        revision_context = None
        initial_selection = None
        transaction = engine.begin
        if status == "success" and normalized_task_type == "analysis_fast":
            from contextlib import contextmanager
            from biz.analysis.sync_analysis_fast import _analysis_execution_lock
            from server.common.formal_score_publication import FORMAL_SCORE_WORK_SCHEMA
            from server.common.scheduler_validation import _single_nested_machine_payload

            evidence = _history_validation_evidence(output) or {}
            initial_selection = _single_nested_machine_payload(
                str(evidence.get("replay_output") or ""), schema=FORMAL_SCORE_WORK_SCHEMA,
            )
            if initial_selection is not None:
                @contextmanager
                def transaction():
                    with _analysis_execution_lock(engine, evidence["target_trade_date"]) as verify_owner:
                        # Staging reads sealed data before the final locking reads.
                        # MySQL must see renewals and newer fences at that boundary.
                        publisher = (
                            engine.execution_options(isolation_level="READ COMMITTED")
                            if engine.dialect.name == "mysql" else engine
                        )
                        with publisher.begin() as connection:
                            verify_owner()
                            yield connection
                            verify_owner()
        if status == "success" and normalized_task_type == PREMARKET_POOL_TASK:
            from contextlib import contextmanager
            from biz.analysis.sync_analysis_fast import _analysis_execution_lock
            from server.common.frozen_strategy_pool_work import require_premarket_publication_window
            from server.engine.strategy_governance import governance_write_transaction

            revision_context = _premarket_publication_context(engine, journal, run_uid, output)

            @contextmanager
            def transaction():
                work, slot, _ = revision_context
                with _analysis_execution_lock(engine, work["trade_date"]) as verify_owner:
                    with governance_write_transaction(engine) as connection:
                        verify_owner()
                        yield connection
                        if status == "success":
                            verify_owner()
                            require_premarket_publication_window(slot)
        terminal_step = "commit_terminal_audit"
        with transaction() as conn:
            staged_initial = None
            stage_lost = False
            if initial_selection is not None:
                from server.common.formal_score_publication import publish_initial_selection

                # The two heartbeats must be able to renew their exact control
                # rows while the full-market projection is being staged.
                stage = intent["stage_identity"]
                stage_lease_lost = threading.Event()
                stage_renewal_stop = threading.Event()
                stage_renewal = None
                if (
                    stage is not None and stage["lease_owner"] == _scheduler_instance_id
                    and owner_lease is not None and owner_lease.authorized()
                ):
                    stage_renewal = threading.Thread(
                        target=_renew_daily_stage_lease_until_stopped,
                        kwargs=dict(
                            engine=engine, attempt_uid=stage["attempt_uid"],
                            fencing_token=stage["fencing_token"], lease_owner=stage["lease_owner"],
                            proc=None, stop_event=stage_renewal_stop, lease_lost_event=stage_lease_lost,
                            owner_authorized=owner_lease.authorized,
                        ),
                        daemon=True,
                        name=f"daily-stage-publication-{run_uid[:12]}",
                    )
                    stage_renewal.start()
                try:
                    terminal_step = "publish_initial_scores"
                    staged_initial = publish_initial_selection(
                        conn, initial_selection, run_uid=run_uid,
                        build_sha=intent["identity"]["build_sha"],
                        trade_date=evidence["target_trade_date"],
                    )
                finally:
                    if stage_renewal is not None:
                        stage_renewal_stop.set()
                        stage_renewal.join(timeout=2.0)
                stage_lost = stage_lease_lost.is_set()
                terminal_step = "verify_initial_publication_fence"
            if not _terminal_check_running(conn, run_uid, intent, for_update=True):
                raise _TerminalPersistencePending("scheduler terminal run changed before transaction")
            intent = _terminal_expired_publication(
                conn, journal, run_uid, intent,
                owner_lost=stage_lost or (owner_lease is not None and owner_lease.lost.is_set()),
            )
            values = intent["outcome"]
            status, duration, exit_code, output, publication_receipt = (
                values["status"], values["duration"], values["exit_code"],
                values["output"], values["publication_receipt"])
            if initial_selection is not None:
                if status != "success":
                    # Roll back the staged score writes before the normal
                    # terminal replay persists the journal's rejection.
                    raise _TerminalPersistencePending("staged formal publication lost its lease")
                publication_receipt = staged_initial
            with _running_lock:
                _pending_terminal_writes[run_uid] = dict(values, _durable=True)
            activation_receipt: dict[str, object] = {}
            delivery_receipt: dict[str, object] = {}
            control_receipt: dict[str, object] = {}
            blocking = _daily_delivery_blocking_metadata(
                output,
                status=status,
                stage_name=normalized_task_type,
            )
            history_evidence = _history_validation_evidence(output)
            stage_checkpoint = history_evidence
            if revision_context is not None and status == "success":
                from server.common.frozen_strategy_pool_work import publish_prepared_premarket_pool

                publication_receipt, activation_receipt, control_receipt = publish_prepared_premarket_pool(
                    conn, run_uid=run_uid, work=revision_context[0],
                    slot=revision_context[1], external_context=revision_context[2],
                    activate_analysis_pool=_activate_analysis_strategy_pool,
                )
            if (initial_selection is not None or revision_context is not None) and status == "success":
                amended = {key: value for key, value in history_evidence.items() if key != "evidence_sha256"}
                replay = amended["replay_output"] + "\n" + json.dumps(
                    analysis_publication_reference(publication_receipt, engine=conn),
                )
                amended.update(replay_output=replay, replay_output_sha256=_history_digest(replay),
                               input_receipt_root_sha256=_history_digest(replay))
                history_evidence = {**amended, "evidence_sha256": canonical_sha256(amended)}
                output = json.dumps(history_evidence, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            if publication_receipt is not None and status == "success":
                if normalized_task_type == "qmt_announcement_pit":
                    from server.common.daily_delivery_control import bind_announcement_receipt_checkpoint

                    stage_checkpoint = bind_announcement_receipt_checkpoint(
                        history_evidence or {}, publication_receipt,
                    )
                else:
                    stage_checkpoint = bind_analysis_publication_checkpoint(
                        history_evidence or {}, publication_receipt, engine=conn,
                    )
            stage_attempt = None
            if daily_control_required:
                stage_attempt = finish_daily_stage_attempt(
                    conn,
                    scheduler_run_uid=str(run_uid or "").strip().lower(),
                    status=status,
                    output_dataset_id=(
                        str(run_uid or "").strip().lower()
                        if status == "success"
                        and normalized_task_type
                        in ANALYSIS_SCORE_PUBLICATION_TASK_TYPES
                        else None
                    ),
                    input_root_sha256=(
                        str(
                            (history_evidence or {}).get(
                                "input_receipt_root_sha256"
                            )
                            or ""
                        ).lower()
                        or None
                    ),
                    error_code=(
                        None if status in {"success", "degraded"} else blocking["error_code"]
                    ),
                    error_detail=(
                        None if status in {"success", "degraded"} else blocking["error_detail"]
                    ),
                    checkpoint=(stage_checkpoint or None),
                )
                if stage_attempt is None and status in {"success", "degraded"}:
                    raise RuntimeError(
                        "daily delivery stage attempt is unavailable"
                    )
                if stage_attempt is not None and stage_attempt.get("status") == "SUPERSEDED":
                    raise DailyDeliveryFenceLost("scheduler terminal original daily fence was superseded")
            if (
                status == "success"
                and normalized_task_type in ANALYSIS_POOL_PUBLISHER_TASK_TYPES
            ):
                terminal_step = "activate_score_pool"
                activation_receipt = _activate_analysis_strategy_pool(
                    conn,
                    run_uid=str(run_uid or "").strip().lower(),
                    task_type=normalized_task_type,
                    publication_receipt=publication_receipt,
                    **({"staged_in_transaction": True} if initial_selection is not None else {}),
                )
            if status == "success" and normalized_task_type == "strategy_governance_daily":
                terminal_step = "build_delivery_receipt"
                delivery_receipt = _build_daily_result_delivery_receipt(
                    conn,
                    scheduler_run_uid=str(run_uid or "").strip().lower(),
                    output=output,
                    runtime_health=runtime_health,
                )
            if (
                stage_attempt is not None
                and normalized_task_type not in _DAILY_CONTROL_NONTERMINAL_TYPES
                and str(stage_attempt.get("status") or "") != "SUPERSEDED"
                and (
                    status != "success"
                    or normalized_task_type == "strategy_governance_daily"
                )
            ):
                session = load_daily_delivery_session(
                    conn,
                    stage_attempt["session_uid"],
                )
                strategy_release_id = str(
                    session.get("strategy_release_id") or ""
                ).lower()
                if delivery_receipt and str(
                    delivery_receipt.get("strategy_release_id") or ""
                ).lower() != strategy_release_id:
                    raise RuntimeError(
                        "daily delivery strategy release changed during the run"
                    )
                control_status = (
                    ("DEGRADED" if delivery_receipt.get("degradations") else "PASS")
                    if status == "success" and delivery_receipt
                    else "BLOCKED"
                )
                frozen_score = delivery_receipt.get("frozen_score_snapshot")
                control_receipt = build_terminal_delivery_receipt(
                    session=session,
                    scheduler_run_uid=str(run_uid or "").strip().lower(),
                    stage_name=str(
                        blocking.get("blocking_stage")
                        or normalized_task_type
                    ),
                    status=control_status,
                    strategy_release_id=strategy_release_id,
                    legacy_receipt=(delivery_receipt or None),
                    exact_core_inputs=(frozen_score.get("core_inputs") if isinstance(frozen_score, dict) else None),
                    degradations=delivery_receipt.get("degradations") or [],
                    retryable=(
                        bool(blocking.get("retryable"))
                        if control_status == "BLOCKED"
                        else False
                    ),
                    error_code=(
                        blocking.get("error_code")
                        if control_status == "BLOCKED"
                        else None
                    ),
                    error_detail=(
                        blocking.get("error_detail")
                        if control_status == "BLOCKED"
                        else None
                    ),
                )
                if isinstance(frozen_score, dict):
                    slot = resolve_strategy_pool_decision_slot(
                        conn,
                        data_trade_date=str(session["trade_date"])[:10],
                        phase="INITIAL",
                        evaluated_at=datetime.fromisoformat(str(frozen_score["evaluated_at"])),
                        input_cutoff_at=datetime.fromisoformat(str(frozen_score["decision_at"])),
                    )
                    control_receipt = bind_frozen_pool_decision(
                        control_receipt, slot=slot, score_snapshot=frozen_score,
                    )
                control_receipt = persist_terminal_delivery_receipt(
                    conn,
                    receipt=control_receipt,
                )
            if revision_context is not None and status == "success":
                control_receipt = persist_terminal_delivery_receipt(conn, receipt=control_receipt)
            normalized_exit_code = None
            if exit_code is not None:
                normalized_exit_code = int(exit_code)
                # Windows exposes a terminated process status as an unsigned
                # 32-bit value (for example 0xFFFFFFFF for -1).  MySQL INT is
                # signed, so persist the equivalent signed status instead of
                # leaving the exact scheduler audit stuck in ``running``.
                if 2**31 <= normalized_exit_code <= 2**32 - 1:
                    normalized_exit_code -= 2**32
                if not -(2**31) <= normalized_exit_code <= 2**31 - 1:
                    normalized_exit_code = None
            persisted_output = str(output or "")
            if activation_receipt:
                persisted_output = (
                    persisted_output.rstrip()
                    + "\n"
                    + json.dumps(
                        activation_receipt,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                    )
                )
            if delivery_receipt:
                persisted_output = (
                    persisted_output.rstrip()
                    + "\n"
                    + json.dumps(
                        delivery_receipt,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                    )
                )
            terminal_step = "commit_terminal_audit"
            identity = intent["identity"]
            predicates = " AND ".join(
                f"({name}=:{name} OR ({name} IS NULL AND :{name} IS NULL))"
                for name in _TERMINAL_IDENTITY_FIELDS if name != "run_uid")
            result = conn.execute(
                text(
                    "UPDATE st_scheduled_task_history SET finished_at=:finished_at, "
                    "status=:status, duration=:duration, exit_code=:exit_code, "
                    "output=:output WHERE run_uid=:run_uid AND status='running' "
                    "AND finished_at IS NULL AND " + predicates
                ),
                {
                    **identity,
                    "run_at": datetime.fromisoformat(identity["run_at"]),
                    "run_uid": run_uid,
                    "finished_at": datetime.fromisoformat(intent["observed_at"]),
                    "status": str(status or "failed")[:32],
                    "duration": max(0, int(duration or 0)),
                    "exit_code": normalized_exit_code,
                    "output": _redact_history_output(persisted_output),
                },
            )
            if int(result.rowcount or 0) != 1:
                raise _TerminalPersistencePending("scheduler terminal same-run CAS lost")
            _terminal_update_projection(conn, intent, _redact_history_output(persisted_output))
            from server.common.scheduler_terminal_journal import canonical, digest
            prepared = dict(schema="probiga.scheduler-terminal-prepared.v1",
                intent_sha256=digest(canonical(intent)),
                snapshot=_terminal_snapshot(conn, run_uid, intent))
            journal.preserve(run_uid, "PREPARED." + digest(canonical(prepared)), prepared)
        terminal_step = "confirm_commit"
        if not _terminal_confirm(engine, journal, run_uid, intent):
            raise _TerminalPersistencePending("scheduler terminal post-commit readback differs")
        with _running_lock:
            _pending_terminal_writes.pop(str(run_uid), None)
        if status in {"failed", "blocked", "timeout"}:
            try:
                from server.common.collection_alert import (
                    notify_task_terminal_alert_best_effort,
                )

                notify_task_terminal_alert_best_effort(
                    engine,
                    identity=intent["identity"],
                    status=status,
                    duration=duration,
                    exit_code=normalized_exit_code,
                    output=persisted_output,
                    observed_at=intent["observed_at"],
                )
            except Exception as alert_exc:
                logger.warning(
                    "Failed to dispatch collection alert for %s: %s",
                    run_uid,
                    type(alert_exc).__name__,
                )
        if activation_receipt:
            try:
                from server.api.routers.hot_data import (
                    _invalidate_recommended_stocks_cache,
                )

                _invalidate_recommended_stocks_cache()
            except Exception as cache_exc:
                logger.warning(
                    "Failed to invalidate recommended-stocks cache after "
                    "atomic activation: %s",
                    cache_exc,
                )
    except Exception as exc:
        # All task types retain the SAME observed outcome, including daily
        # stage/receipt transactions. Recovery checks the original full run
        # tuple/current stage fence and unknown-commit readback before reentry.
        from sqlalchemy.exc import DBAPIError
        from server.common.scheduler_terminal_journal import TerminalJournalError
        if isinstance(exc, (DBAPIError, OSError)):
            _invalidate_mysql_pool_after_transport_failure(engine)
        if isinstance(exc, (DBAPIError, OSError, TerminalJournalError,
                            _TerminalPersistencePending, DailyDeliveryFenceLost)):
            db_error = getattr(getattr(exc, "orig", None), "args", ())
            db_code = db_error[0] if db_error and type(db_error[0]) is int else None
            logger.warning(
                "Scheduler terminal database transaction pending for %s: step=%s error=%s db_code=%s",
                run_uid, terminal_step, type(exc).__name__, db_code,
            )
            _pending_terminal_last_error[run_uid] = (
                f"step={terminal_step} error={type(exc).__name__} db_code={db_code} "
                f"msg={_redact_history_output(str(exc)).replace(chr(10), ' ')[:160]}"
            )
            return  # DB failure is not a new failed child outcome.
        # A known non-DB rejection is not automatically replayable. Preserve
        # it before allowing the caller's explicit failed-finalization result;
        # the original child outcome remains immutable in OBSERVED.
        from server.common.scheduler_terminal_journal import canonical, digest
        if journal.read(run_uid, "COMMITTED") is None:
            journal.preserve(run_uid, "REJECTED", dict(
                schema="probiga.scheduler-terminal-rejection.v1",
                observed_sha256=digest(journal.read(run_uid, "OBSERVED")),
                exception_type=type(exc).__name__))
        with _running_lock:
            _pending_terminal_writes.pop(run_uid, None)
        if (
            status == "success"
            and normalized_task_type in ANALYSIS_POOL_PUBLISHER_TASK_TYPES
        ):
            logger.exception(
                "Analysis pool finalization rejected for %s at step=%s: %s",
                run_uid, terminal_step, exc,
            )
            raise _TerminalPublicationRejected(
                "validated analysis pool activation/terminal audit failed"
            ) from exc
        if (
            status == "success"
            and normalized_task_type == "strategy_governance_daily"
        ):
            raise _TerminalPublicationRejected(
                "validated daily delivery finalization/terminal audit failed"
            ) from exc
        if daily_control_required:
            raise _TerminalPublicationRejected(
                "daily stage finalization/terminal audit failed"
            ) from exc
        logger.warning("Failed to finish scheduler history %s: %s", run_uid, exc)


def _owns_pending_pool_publication(task_type: str, task_id: int, run_uid: str) -> bool:
    """Caller holds _running_lock. Keep the live Linux owner until replay commits."""
    return (
        task_type in {"analysis_fast", "strategy_governance_daily"}
        and _running_history_uids.get(task_id) == run_uid
        and run_uid in _task_owner_leases
        and run_uid in _pending_terminal_writes
    )


_PENDING_TERMINAL_RELEASE_SECONDS = 900.0
_pending_terminal_first_seen: dict[str, float] = {}
_pending_terminal_last_error: dict[str, str] = {}


def _retry_pending_terminal_writes(engine) -> None:
    global _last_terminal_retry
    now = time.monotonic()
    with _running_lock:
        if now - _last_terminal_retry < 5.0:
            return
        _last_terminal_retry = now
        active_runs = set(_running_history_uids.values())
        pending = dict(_pending_terminal_writes)
        exited = set(_terminal_worker_exited)
    try:
        journal = _terminal_journal()
        # The journal is append-only and retained indefinitely. Rebuilding a
        # recovery inventory by walking its complete namespace on every poll
        # can monopolize the scheduler as history grows. Running audit rows
        # are the authoritative finite recovery set; in-memory observations
        # remain authoritative for workers that have not yet left the process.
        with engine.connect() as connection:
            running_uids = [
                str(value).strip().lower()
                for value in connection.execute(text(
                    "SELECT run_uid FROM st_scheduled_task_history "
                    "WHERE status='running' ORDER BY id LIMIT 32"
                )).scalars().all()
            ]
        running_uids = [
            uid for uid in running_uids
            if re.fullmatch(r"[0-9a-f]{32}", uid) is not None
        ]
        for uid, intent in journal.pending(uids=running_uids):
            failed = journal.read(uid, "FAILED_FINALIZATION")
            if journal.read(uid, "REJECTED") is not None and failed is None:
                continue  # Definite rejection is not an automatic new outcome.
            if failed is not None:
                intent = json.loads(failed)
            _terminal_validate_observation(intent, uid)
            pending.setdefault(
                uid,
                dict(
                    intent["outcome"],
                    _durable=True,
                    _task_id=(intent.get("identity") or {}).get("task_id"),
                ),
            )
            if len(pending) >= 8:
                break
    except Exception:
        logger.warning("Scheduler terminal original inventory is pending")
    pending = [(uid, values) for uid, values in pending.items()
               if uid not in active_runs or uid in exited][:8]
    for run_uid, values in pending:
        expired_task_id: int | None = None
        if values.get("_task_id") is not None:
            try:
                expired_task_id = int(values["_task_id"])
            except (TypeError, ValueError):
                expired_task_id = None
        pending_exit = values.get("_formal_analysis_pending_exit")
        if pending_exit is not None:
            proc, stop_stage_lease, start_t, exit_task_id = pending_exit
            expired_task_id = int(exit_task_id)
            if proc.poll() is None:
                continue
            stdout, stderr = _drain_exited_formal_analysis_child(proc)
            stop_stage_lease()
            stopped = _task_stop_requested(exit_task_id)
            message = _task_stop_message(exit_task_id) if stopped else values["output"]
            values = {
                **{key: value for key, value in values.items() if key != "_formal_analysis_pending_exit"},
                "status": "stopped" if stopped else "timeout",
                "duration": int((datetime.now() - start_t).total_seconds()),
                "exit_code": proc.returncode,
                "output": message + "\n" + _redact_history_output(stdout + "\n---STDERR---\n" + stderr),
            }
            with _running_lock:
                if _running_procs.get(exit_task_id) is proc and _running_history_uids.get(exit_task_id) == run_uid:
                    _running_procs.pop(exit_task_id, None)
                    _pending_terminal_writes[run_uid] = values
                else:
                    continue
        task_type = str(values.get("task_type") or "")
        first_seen = _pending_terminal_first_seen.setdefault(run_uid, now)
        try:
            _task_history_finish(engine, run_uid,
                **{key: value for key, value in values.items() if key not in {"_durable", "_task_id"}})
        except _TerminalPublicationRejected as exc:
            if task_type not in {"analysis_fast", "strategy_governance_daily"}:
                raise
            _task_history_finish(
                engine, run_uid, status="failed", duration=values["duration"], exit_code=None,
                output=f'{values["output"]}\nDAILY_DELIVERY_FINALIZATION_FAILED: {exc}',
                task_type=task_type,
            )
        owner_to_stop = None
        with _running_lock:
            retained = _pending_terminal_writes.get(run_uid)
            # Hard deadline: never let a permanently failing pending terminal write hold
            # the exclusive lane (blocking 08:30/08:45/09:26 morning tasks) for hours!
            pending_expired = bool(
                retained is not None
                and task_type in {"analysis_fast", "strategy_governance_daily"}
                and (now - first_seen) >= _PENDING_TERMINAL_RELEASE_SECONDS
            )
            if pending_expired:
                _pending_terminal_writes.pop(run_uid, None)
                retained = None
                logger.error(
                    "Force-releasing exclusive lane after %.0fs stuck pending terminal write: task_type=%s run_uid=%s",
                    now - first_seen,
                    task_type,
                    run_uid,
                )
            if retained is None:
                _pending_terminal_first_seen.pop(run_uid, None)
                last_pending_err = _pending_terminal_last_error.pop(run_uid, "")
            else:
                last_pending_err = ""
            if run_uid in _terminal_worker_exited:
                for active_tid, uid in tuple(_running_history_uids.items()):
                    if uid != run_uid:
                        continue
                    expired_task_id = int(active_tid)
                    if retained is not None and (
                        not retained.get("_durable") or _owns_pending_pool_publication(
                            task_type, active_tid, run_uid
                        )
                    ):
                        break
                    if task_type in {"analysis_fast", "strategy_governance_daily"}:
                        owner_to_stop = _task_owner_leases.get(run_uid)
                    _release_task_registry(active_tid, run_uid)
                    _terminal_worker_exited.discard(run_uid)
                    break
        if pending_expired:
            try:
                with engine.begin() as conn:
                    fin_ts = _now_shanghai_naive()
                    conn.execute(
                        text(
                            "UPDATE st_scheduled_task_history "
                            "SET finished_at=:finished_at, status='failed', "
                            "output=CONCAT(COALESCE(output, ''), :suffix) "
                            "WHERE run_uid=:run_uid AND status='running' AND finished_at IS NULL"
                        ),
                        {
                            "finished_at": fin_ts,
                            "suffix": (
                                "\nDAILY_DELIVERY_FINALIZATION_FAILED: pending terminal write expired"
                                + (f" ({last_pending_err})" if last_pending_err else "")
                            ),
                            "run_uid": run_uid,
                        },
                    )
                    # Also clear st_scheduled_tasks.last_run_status so exclusive tasks are never permanently bricked
                    if expired_task_id is not None:
                        conn.execute(
                            text(
                                "UPDATE st_scheduled_tasks "
                                "SET last_run_status='failed', updated_at=:finished_at "
                                "WHERE id=:task_id AND last_run_status='running'"
                            ),
                            {"finished_at": fin_ts, "task_id": int(expired_task_id)},
                        )
                    else:
                        conn.execute(
                            text(
                                "UPDATE st_scheduled_tasks "
                                "SET last_run_status='failed', updated_at=:finished_at "
                                "WHERE id=(SELECT task_id FROM st_scheduled_task_history WHERE run_uid=:run_uid LIMIT 1) "
                                "AND last_run_status='running'"
                            ),
                            {"finished_at": fin_ts, "run_uid": run_uid},
                        )
            except Exception as expire_exc:
                logger.warning("Failed to mark expired pending run %s failed: %s", run_uid, expire_exc)
        if owner_to_stop is not None:
            owner_to_stop.stop()




def _run_task(row: dict, root: Path, engine) -> None:
    """Execute one task and leave a terminal audit row on every code path."""
    task_type = str(row.get("task_type") or "").strip()
    requested_run_uid = str(row.get("_history_run_uid") or "") or None
    history_run_uid = requested_run_uid if row.get("_history_started") else _task_history_start(
        engine,
        row,
        run_uid=requested_run_uid,
    )
    if not history_run_uid:
        try:
            update_scheduler_task(
                engine,
                int(row["id"]),
                {
                    "last_run_status": "failed",
                    "last_run_output": (
                        "scheduler execution rejected: audit row unavailable"
                    ),
                    "last_run_duration": 0,
                },
            )
        except Exception as exc:
            logger.warning(
                "Failed to persist audit-unavailable state for task %s: %s",
                row.get("id"),
                exc,
            )
        return
    started_at = datetime.now()
    with _running_lock:
        owner_lease = _task_owner_leases.get(history_run_uid)
    try:
        if owner_lease is None:
            raise RuntimeError("scheduler task execution requires its original owner lease")
        owner_lease.start()
        _run_task_impl(row, root, engine, history_run_uid=history_run_uid)
    except Exception as exc:
        duration = max(0, int((datetime.now() - started_at).total_seconds()))
        task_id = int(row["id"])
        stopped_by_user = _task_stop_requested(task_id)
        timed_out = _task_timeout_requested(task_id)
        release_data_blocked = isinstance(exc, ReleaseCatchupDataBlocked)
        status = "stopped" if stopped_by_user else (
            "timeout" if timed_out else (
                "blocked" if release_data_blocked else "failed"
            )
        )
        output = (
            f"{_task_stop_message(task_id)}\n{exc}"
            if stopped_by_user
            else (
                f"scheduler task timed out after confirmed termination: {exc}"
                if timed_out
                else (
                    f"DATA_BLOCKED: {exc}"
                    if release_data_blocked
                    else f"scheduler task execution failed: {exc}"
                )
            )
        )
        _task_history_finish(
            engine,
            history_run_uid,
            status=status,
            duration=duration,
            exit_code=None,
            output=output,
            task_type=task_type,
        )
        logger.exception("Scheduler task %s failed before completion", row.get("task_name"))
    finally:
        with _running_lock:
            retained_for_publication = _owns_pending_pool_publication(
                task_type, int(row["id"]), history_run_uid
            )
        if owner_lease is not None and not retained_for_publication:
            owner_lease.stop()


def _run_task_impl(
    row: dict,
    root: Path,
    engine,
    *,
    history_run_uid: str | None,
) -> None:
    """执行单个定时任务"""
    task_id = row["id"]
    task_name = row["task_name"]
    task_type = str(row.get("task_type") or "").strip()
    script_path = row["script_path"] or ""
    exact_history_uid = str(history_run_uid or "").strip().lower()
    # Resolve and validate the configured entrypoint before creating any
    # daily-stage/session state. An invalid scheduler row must be rejected
    # without mutating the delivery control plane.
    try:
        script = resolve_scheduler_script(root, script_path)
    except SchedulerScriptPolicyError as exc:
        logger.warning("拒绝不安全的调度脚本路径: %s", exc)
        rejection_output = f"SCHEDULER_SCRIPT_BLOCKED: {exc}"
        _task_history_finish(
            engine,
            history_run_uid,
            status="failed",
            duration=0,
            exit_code=126,
            output=rejection_output,
            task_type=task_type,
        )
        return
    if not script.exists():
        logger.warning("脚本不存在: %s", script)
        rejection_output = f"script not found: {script}"
        _task_history_finish(
            engine,
            history_run_uid,
            status="failed",
            duration=0,
            exit_code=127,
            output=rejection_output,
            task_type=task_type,
        )
        return

    scheduler_build_sha = _scheduler_build_commit_sha()
    dispatch_now = None
    dispatch_date = None
    stage_attempt: dict[str, object] | None = None
    if task_type in _DAILY_CONTROL_STAGE_TYPES:
        if not re.fullmatch(r"[0-9a-f]{32}", exact_history_uid):
            raise RuntimeError(
                "scheduler child launch requires an exact 32-hex audit identity"
            )
        dispatch_now = datetime.now(PRODUCTION_TIMEZONE)
        dispatch_date = _task_dispatch_date(row, engine, now=dispatch_now)
        session_inputs = dict(trade_date=str(dispatch_date),
            release_id=runtime_contract_build_sha(expected_build_sha=scheduler_build_sha),
            strategy_release_id=strategy_release_identity())
        with _running_lock:
            _terminal_session_expectations[exact_history_uid] = session_inputs
        stage_attempt = start_daily_stage_attempt(
            engine,
            scheduler_run_uid=exact_history_uid,
            stage_name=task_type,
            **session_inputs,
            lease_owner=_scheduler_instance_id,
            lease_seconds=DAILY_STAGE_LEASE_SECONDS,
            # The publisher alone decides whether current source evidence
            # can be reused and emits a receipt bound to that attestation.
            # A prior stage checkpoint cannot prove this dispatch's inputs.
            reuse_completed_stage=False,
            preserve_session_status=(task_type in _DAILY_CONTROL_NONTERMINAL_TYPES),
        )
        with _running_lock:
            _terminal_stage_identities[exact_history_uid] = _terminal_stage_identity(stage_attempt)
        with engine.connect() as connection:
            session_identity = _terminal_session_identity(
                _terminal_session_row(connection, stage_attempt["session_uid"]))
        with _running_lock:
            _terminal_session_identities[exact_history_uid] = session_identity

    if dispatch_now is None or dispatch_date is None:
        dispatch_now = datetime.now(PRODUCTION_TIMEZONE)
        dispatch_date = _task_dispatch_date(row, engine, now=dispatch_now)
    argument_row = _task_argument_row(
        row,
        now=dispatch_now,
        target_date=dispatch_date,
        engine=engine,
    )
    argument_row = _bind_release_validation_target(
        argument_row,
        engine,
        dispatch_date=dispatch_date,
        now=dispatch_now,
    )
    source_runs = argument_row.get("_strategy_inputs_run_uids")
    if _is_formal_initial_analysis(argument_row) and source_runs:
        from server.common.formal_score_publication import pin_initial_cutoff

        cutoff = pin_initial_cutoff(
            engine, trade_date=dispatch_date, release_id=strategy_release_identity(),
            source_runs=source_runs, proposed_cutoff=argument_row["_scheduler_pipeline_decision_at"],
        )
        argument_row["_scheduler_execution_time"] = cutoff
        argument_row["_scheduler_pipeline_decision_at"] = cutoff
    args = _build_task_args(argument_row, script_path, dispatch_date)
    argument_row = {
        **argument_row,
        "_scheduler_effective_args": tuple(args),
    }

    task_python = sys.executable
    if task_type == "qmt_strategy_simulation_daily":
        task_runtime = root / "runtime" / "qmt-py313" / "Scripts" / "python.exe"
        if os.name != "nt" or not task_runtime.is_file() or task_runtime.is_symlink():
            raise RuntimeError("QMT simulation requires the locked Windows Python 3.13 runtime")
        task_python = str(task_runtime)
    cmd = [task_python, str(script)] + args

    child_env = build_child_env(root, engine=engine)
    if not re.fullmatch(r"[0-9a-f]{32}", exact_history_uid):
        raise RuntimeError(
            "scheduler child launch requires an exact 32-hex audit identity"
        )
    child_env.update(
        {
            "PROBIGA_SCHEDULER_HISTORY_RUN_UID": exact_history_uid,
            "PROBIGA_SCHEDULER_TASK_ID": str(int(task_id)),
            "PROBIGA_SCHEDULER_TASK_TYPE": task_type[:64],
            "PROBIGA_SCHEDULER_BUILD_SHA": scheduler_build_sha,
        }
    )
    if task_type == "analysis_fast":
        _enforce_exact_analysis_inputs(child_env)
        child_env.pop("PROBIGA_FORMAL_INPUT_RUNS_SHA256", None)
        if _is_formal_initial_analysis(argument_row) and source_runs:
            child_env["PROBIGA_FORMAL_INPUT_RUNS_SHA256"] = canonical_sha256(source_runs)
        if row.get("_release_analysis_research_mode") is True:
            child_env["PROBIGA_ANALYSIS_ALLOW_DEGRADED_INPUTS"] = "1"
        child_env["PROBIGA_ANALYSIS_DIAGNOSTICS_ROOT"] = str(
            Path(
                child_env.get("PROBIGA_JOB_LOG_ROOT")
                or "/var/lib/probiga/jobs"
            )
            / "analysis-execution-diagnostics"
        )
    # Post-run strategy validation must be bound to this exact scheduler
    # audit row and build.  These private fields never cross the process
    # boundary or become user-controlled command-line arguments.
    argument_row = {
        **argument_row,
        "_scheduler_history_run_uid": exact_history_uid,
        "_scheduler_expected_build_sha": child_env[
            "PROBIGA_SCHEDULER_BUILD_SHA"
        ],
        "_scheduler_target_trade_date": dispatch_date,
    }
    if task_type == "linux_recent_data_gap_repair":
        expected_script_path = str(
            LINUX_PROVIDER_TASKS_BY_TYPE[task_type]["script_path"]
        ).replace("\\", "/")
        if str(script_path).replace("\\", "/").strip() != expected_script_path:
            raise RuntimeError(
                "Linux gap-repair child identity requires its exact script path"
            )
        parent_executor_role = str(
            child_env.get("PROBIGA_SCHEDULER_EXECUTOR_ROLE") or ""
        ).strip()
        if parent_executor_role != "linux_standalone":
            raise RuntimeError(
                "Linux gap-repair child role override requires the exact "
                "linux_standalone parent role"
            )
        # The standalone daemon remains the exclusive Linux scheduler owner;
        # only this narrowly identified child runs as the provider repair
        # executor required by the script's fail-closed ownership contract.
        child_env["PROBIGA_SCHEDULER_EXECUTOR_ROLE"] = "linux_provider"

    update_scheduler_task(
        engine,
        int(task_id),
        {"last_run_status": "running", "last_run_output": None, "last_run_duration": None},
    )

    start_t = datetime.now()
    # Database audit timestamps and all market-data knowledge cutoffs use
    # naive Asia/Shanghai wall time.  Never compare them with the host's
    # local ``datetime.now()`` (the Linux scheduler commonly runs in UTC).
    validation_started_at = dispatch_now.astimezone(
        PRODUCTION_TIMEZONE
    ).replace(tzinfo=None)
    validation = None
    machine_output = ""
    task_timeout_minutes = _task_timeout_minutes(
        argument_row,
        now=validation_started_at,
    )
    if stage_attempt is not None:
        child_env.update(
            {
                "PROBIGA_DAILY_RUN_ID": str(stage_attempt.get("run_id") or ""),
                "PROBIGA_DAILY_SESSION_UID": str(
                    stage_attempt.get("session_uid") or ""
                ),
                "PROBIGA_DAILY_STAGE_ATTEMPT_UID": str(
                    stage_attempt.get("attempt_uid") or ""
                ),
                "PROBIGA_DAILY_FENCING_TOKEN": str(
                    int(stage_attempt.get("fencing_token") or 0)
                ),
            }
        )
    if _try_revalidate_existing_notice_receipt(
        row,
        argument_row,
        engine=engine,
        history_run_uid=exact_history_uid,
        validation_started_at=validation_started_at,
        now=datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None),
    ):
        return
    try:
        import tempfile as _tempfile
        formal_initial = _is_formal_initial_analysis(argument_row)
        timeout_seconds = (
            None if task_timeout_minutes is None
            else max(60, task_timeout_minutes * 60)
        )
        stdout_tmp = None
        stderr_tmp = None
        if formal_initial:
            popen_kwargs = dict(
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                cwd=str(root),
                env=child_env,
            )
        else:
            # Bound scheduler RAM by spooling child output to anonymous temp files instead of unbounded PIPE buffers
            stdout_tmp = _tempfile.TemporaryFile(mode="w+b")
            stderr_tmp = _tempfile.TemporaryFile(mode="w+b")
            popen_kwargs = dict(
                stdout=stdout_tmp,
                stderr=stderr_tmp,
                cwd=str(root),
                env=child_env,
            )
        if os.name == "nt":
            popen_kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            popen_kwargs["start_new_session"] = True
        with _running_lock:
            if _scheduler_stopping or (
                _windows_scheduler_lease is not None and not _windows_scheduler_lease.authorized()
            ):
                raise SchedulerOwnerLeaseLost("scheduler_owner_lost_before_child_launch")
            owner_lease = _task_owner_leases.get(exact_history_uid)
            if owner_lease is None or not owner_lease.authorized():
                raise SchedulerOwnerLeaseLost("task_owner_lease_lost_before_child_launch")
            proc = subprocess.Popen(cmd, **popen_kwargs)
            _running_procs[task_id] = proc
            # The formal watchdog owns this child's exact deadline and audit.
            _running_timeout_minutes[task_id] = None if formal_initial else task_timeout_minutes
            scheduler_diagnostic_stream = None
            if (
                task_type == "analysis_fast"
                and row.get("_release_analysis_recovery_requested") is True
            ):
                diagnostic_root = Path(
                    child_env.get("PROBIGA_ANALYSIS_DIAGNOSTICS_ROOT")
                    or "/var/lib/probiga/jobs/analysis-execution-diagnostics"
                )
                diagnostic_root.mkdir(parents=True, exist_ok=True)
                os.chmod(diagnostic_root, 0o700)
                diagnostic_path = (
                    diagnostic_root / f"{exact_history_uid}.stack.log"
                )
                descriptor = os.open(
                    diagnostic_path,
                    os.O_WRONLY | os.O_CREAT | os.O_APPEND,
                    0o600,
                )
                scheduler_diagnostic_stream = os.fdopen(
                    descriptor,
                    "a",
                    encoding="utf-8",
                    buffering=1,
                )
                faulthandler.dump_traceback_later(
                    60,
                    repeat=True,
                    file=scheduler_diagnostic_stream,
                )
        lease_stop_event = threading.Event()
        lease_lost_event = threading.Event()
        lease_thread: threading.Thread | None = None
        def stop_stage_lease() -> None:
            lease_stop_event.set()
            if lease_thread is not None:
                lease_thread.join(timeout=2.0)

        if stage_attempt is not None:
            lease_thread = threading.Thread(
                target=_renew_daily_stage_lease_until_stopped,
                kwargs={
                    "engine": engine,
                    "attempt_uid": str(stage_attempt["attempt_uid"]),
                    "fencing_token": int(stage_attempt["fencing_token"]),
                    "lease_owner": _scheduler_instance_id,
                    "proc": proc,
                    "stop_event": lease_stop_event,
                    "lease_lost_event": lease_lost_event,
                },
                daemon=True,
                name=f"daily-stage-lease-{task_id}",
            )
            lease_thread.start()
        def _read_bounded_spool(handle, max_bytes: int = 262144) -> str:
            if handle is None:
                return ""
            try:
                handle.flush()
                handle.seek(0, os.SEEK_END)
                total = handle.tell()
                if total <= max_bytes:
                    handle.seek(0)
                    return handle.read().decode("utf-8", errors="replace")
                head_sz = 32768
                tail_sz = max(0, max_bytes - head_sz)
                handle.seek(0)
                head_b = handle.read(head_sz)
                handle.seek(max(head_sz, total - tail_sz))
                tail_b = handle.read(tail_sz)
                return (
                    head_b.decode("utf-8", errors="replace")
                    + f"\n... [truncated {total - max_bytes} bytes] ...\n"
                    + tail_b.decode("utf-8", errors="replace")
                )
            except Exception:
                return ""

        def _close_spools() -> None:
            for h in (stdout_tmp, stderr_tmp):
                if h is not None:
                    try:
                        h.close()
                    except OSError:
                        pass

        try:
            if formal_initial:
                stdout, stderr = _wait_for_formal_analysis_child(
                    proc, progress_path=Path(child_env["PROBIGA_ANALYSIS_DIAGNOSTICS_ROOT"])
                    / f"{exact_history_uid}.progress.json",
                    run_uid=exact_history_uid, trade_date=dispatch_date,
                    timeout_seconds=timeout_seconds,
                )
            else:
                # Hard 12-hour backstop even when task_timeout_minutes is None so no child can hang forever
                effective_wait = timeout_seconds if timeout_seconds is not None else 12 * 3600
                if isinstance(proc, _REAL_POPEN):
                    proc.wait(timeout=effective_wait)
                    stdout = _read_bounded_spool(stdout_tmp)
                    stderr = _read_bounded_spool(stderr_tmp)
                else:
                    stdout, stderr = proc.communicate(timeout=effective_wait)
                _close_spools()
        except subprocess.TimeoutExpired as exc:
            if isinstance(exc, _FormalAnalysisProgressTimeout):
                if scheduler_diagnostic_stream is not None:
                    faulthandler.cancel_dump_traceback_later()
                    scheduler_diagnostic_stream.close()
                _terminate_process_and_confirm(proc, timeout_seconds=5)
                if proc.poll() is None:
                    # Return from this bounded attempt while keeping the exact
                    # registry and both leases. The normal owner stop path can
                    # still act, and replay may finish only after proven exit.
                    with _running_lock:
                        _pending_terminal_writes[exact_history_uid] = {
                            "status": "timeout", "duration": 0, "exit_code": None,
                            "output": exc.audit_message, "task_type": task_type,
                            "publication_receipt": None, "_durable": False,
                            "_formal_analysis_pending_exit": (proc, stop_stage_lease, start_t, int(task_id)),
                        }
                    logger.error("Formal analysis child termination unconfirmed: run_uid=%s %s",
                                 exact_history_uid, exc.audit_message)
                    return
                stdout, stderr = _drain_exited_formal_analysis_child(proc)
            else:
                if scheduler_diagnostic_stream is not None:
                    faulthandler.cancel_dump_traceback_later()
                    scheduler_diagnostic_stream.close()
                    scheduler_diagnostic_stream = None
                _terminate_process(proc)
                if isinstance(proc, _REAL_POPEN):
                    try:
                        proc.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        try:
                            proc.kill()
                        except OSError:
                            pass
                    stdout = _read_bounded_spool(stdout_tmp)
                    stderr = _read_bounded_spool(stderr_tmp)
                else:
                    try:
                        stdout, stderr = proc.communicate(timeout=2)
                    except subprocess.TimeoutExpired:
                        try:
                            proc.kill()
                        except OSError:
                            pass
                        stdout, stderr = "", ""
                _close_spools()
            with _running_lock:
                if _running_procs.get(task_id) is proc:
                    _running_procs.pop(task_id, None)
            duration = int((datetime.now() - start_t).total_seconds())
            stopped_by_user = _task_stop_requested(int(task_id))
            status = "stopped" if stopped_by_user else "timeout"
            if stopped_by_user:
                output = (
                    _task_stop_message(int(task_id)) + "\n"
                    + _redact_history_output((stdout or "") + "\n---STDERR---\n" + (stderr or ""))
                )
            else:
                output = (
                    (exc.audit_message if isinstance(exc, _FormalAnalysisProgressTimeout)
                     else f"任务执行超过 {task_timeout_minutes} 分钟，已自动终止。")
                    + "\n" + _redact_history_output((stdout or "") + "\n---STDERR---\n" + (stderr or ""))
                )
            logger.warning("任务 %s 超时终止 (%ds)", task_name, duration)
            _task_history_finish(
                engine,
                history_run_uid,
                status=status,
                duration=duration,
                exit_code=getattr(proc, "returncode", None),
                output=output,
                task_type=task_type,
            )
            stop_stage_lease()
            return
        with _running_lock:
            if _running_procs.get(task_id) is proc:
                _running_procs.pop(task_id, None)

        duration = int((datetime.now() - start_t).total_seconds())
        stopped_by_user = _task_stop_requested(int(task_id))
        timed_out = _task_timeout_requested(int(task_id))
        status = "stopped" if stopped_by_user else (
            "timeout" if timed_out else (
                "success" if proc.returncode == 0 else "failed"
            )
        )
        machine_output = (
            stdout or "" if task_type == "strategy_governance_daily"
            else (stdout or "") + "\n" + (stderr or "")
        )
        # Apply the bounded, redacted history budget once. Cutting stderr to
        # 2 KB first loses SQL error codes ahead of executemany parameters.
        output = _terminal_history_output(stdout, stderr, machine_output)
        # Preserve the Level-1 validator's explicit BLOCK state even though
        # its CLI exits non-zero.  BLOCK is not an execution failure and must
        # not be retried every fifteen minutes.
        if lease_lost_event.is_set():
            status = "failed"
            output = "STAGE_FENCE_LOST: writer lease ownership changed.\n" + output
        elif stopped_by_user:
            output = _task_stop_message(int(task_id)) + "\n" + output
        elif timed_out:
            output = (
                f"任务执行超过 {task_timeout_minutes} 分钟；"
                "子进程已确认退出。\n" + output
            )
        else:
            status = scheduler_output_status(
                argument_row,
                machine_output,
                return_code=proc.returncode,
            ) or status
            if status == "blocked":
                retry_marker = _retryable_blocked_marker(machine_output)
                if retry_marker:
                    output = output + "\n" + retry_marker
        validate_blocked_v3_receipt = (
            status == "blocked"
            and str(row.get("task_type") or "").strip()
            in {
                "trading_v3_close_decision",
                "trading_v3_premarket_review",
            }
        )
        if (
            status in {"success", "degraded"} or validate_blocked_v3_receipt
        ):
            validation = validate_scheduler_task_result(
                argument_row,
                engine=engine,
                started_at=validation_started_at,
                now=datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None),
                output=machine_output,
            )
            if validation.checked:
                marker = "DATA_VALIDATION_OK" if validation.ok else "DATA_VALIDATION_FAILED"
                output = output + f"\n{marker}: {validation.message}"
                if not validation.ok:
                    status = "failed"
    except Exception as exc:
        with _running_lock:
            if _running_procs.get(task_id) is locals().get("proc"):
                _running_procs.pop(task_id, None)
        stopped_by_user = _task_stop_requested(int(task_id))
        timed_out = _task_timeout_requested(int(task_id))
        status = "stopped" if stopped_by_user else (
            "timeout" if timed_out else "failed"
        )
        duration = 0
        output = (
            f"{_task_stop_message(int(task_id))}\n{exc}"
            if stopped_by_user
            else (
                f"任务超时；子进程已确认退出。\n{exc}"
                if timed_out
                else ((output + "\n") if "output" in locals() else "") + str(exc)
            )
        )

    history_output = output
    full_publication_receipt = None
    if (
        status in {"success", "degraded"}
        and getattr(validation, "checked", None) is True
        and getattr(validation, "ok", None) is True
    ):
        try:
            evidence = _build_history_validation_evidence(
                argument_row,
                run_uid=str(history_run_uid or ""),
                machine_output=machine_output,
                status=status,
                exit_code=int(getattr(locals().get("proc"), "returncode", 0)),
                started_at=validation_started_at,
                validation_message=validation.message,
            )
            if task_type in ANALYSIS_POOL_PUBLISHER_TASK_TYPES:
                from server.common.formal_score_publication import FORMAL_SCORE_WORK_SCHEMA
                from server.common.scheduler_validation import _single_nested_machine_payload

                prepared = _is_formal_initial_analysis(argument_row) and _single_nested_machine_payload(
                    machine_output, schema=FORMAL_SCORE_WORK_SCHEMA,
                )
                if not prepared:
                    full_publication_receipt = _analysis_publication_for_checkpoint(machine_output)
            elif task_type == "qmt_announcement_pit":
                from server.common.qmt_announcement_pit import QMT_ANNOUNCEMENT_TASK_SCHEMA
                from server.common.scheduler_validation import _single_nested_machine_payload

                announcement_receipt = _single_nested_machine_payload(
                    machine_output, schema=QMT_ANNOUNCEMENT_TASK_SCHEMA,
                )
                if isinstance(announcement_receipt, Mapping) and len(
                    json.dumps(
                        announcement_receipt,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                        default=str,
                    ).encode("utf-8")
                ) > _HISTORY_REPLAY_OUTPUT_LIMIT:
                    full_publication_receipt = dict(announcement_receipt)
            history_output = _history_output_with_validation_evidence(
                output,
                evidence,
            )
        except Exception as exc:
            status = "failed"
            output = output + f"\nDATA_EVIDENCE_FAILED: {exc}"
            history_output = output

    if "stop_stage_lease" in locals():
        stop_stage_lease()
    try:
        _task_history_finish(
            engine,
            history_run_uid,
            status=status,
            duration=duration,
            exit_code=getattr(locals().get("proc"), "returncode", None),
            output=history_output,
            task_type=str(row.get("task_type") or "").strip(),
            publication_receipt=full_publication_receipt,
        )
    except Exception as exc:
        status = "failed"
        output = output + f"\nDAILY_DELIVERY_FINALIZATION_FAILED: {exc}"
        history_output = output
        # The activation/delivery transaction rolled back. Terminalize the
        # scheduler audit as failed in a second transaction; never leave the
        # task summary claiming success or delivery without its proof.
        _task_history_finish(
            engine,
            history_run_uid,
            status="failed",
            duration=duration,
            exit_code=getattr(locals().get("proc"), "returncode", None),
            output=history_output,
            task_type=task_type,
        )
    # The summary projection belongs to the exact terminal transaction above.
    # A separate unconditional write could overwrite a later claim or advertise
    # success while the daily stage/audit transaction is still pending.
    if (
        "scheduler_diagnostic_stream" in locals()
        and scheduler_diagnostic_stream is not None
    ):
        faulthandler.cancel_dump_traceback_later()
        scheduler_diagnostic_stream.close()
    logger.info("任务 %s 完成: %s (%ds)", task_name, status, duration)


def _release_task_registry(task_id, history_run_uid):
    """Caller holds _running_lock; only the exact original owner may release."""
    if _running_history_uids.get(task_id) not in (None, history_run_uid):
        return
    _running_procs.pop(task_id, None)
    _running_timeout_minutes.pop(task_id, None)
    _running_history_uids.pop(task_id, None)
    _task_owner_leases.pop(history_run_uid, None)
    for values in (_stop_pending_task_ids, _stop_requested_task_ids,
            _service_stop_requested_task_ids, _timeout_pending_task_ids,
            _timeout_requested_task_ids, _running_task_ids, _core_running_task_ids,
            _fast_lane_running_task_ids, _bulk_history_running_task_ids,
            _provider_maintenance_running_task_ids,
            _quote_lane_running_task_ids, _alert_lane_running_task_ids,
            _delivery_lane_running_task_ids, _exclusive_running_task_ids):
        values.discard(task_id)
    _running_skip_logged_at.pop(task_id, None)
    _terminal_run_identities.pop(history_run_uid, None)
    _terminal_stage_identities.pop(history_run_uid, None)
    _terminal_session_identities.pop(history_run_uid, None)
    _terminal_session_expectations.pop(history_run_uid, None)


def _run_task_async(row: dict, root: Path, engine) -> None:
    semaphore = _task_lane_semaphore(row)
    with semaphore:
        task_id = int(row["id"])
        history_run_uid = str(row.get("_history_run_uid") or "").strip()
        with _running_lock:
            if history_run_uid:
                _running_history_uids[task_id] = history_run_uid
        try:
            _run_task(row, root, engine)
        finally:
            with _running_lock:
                if _shutdown_owned_runs is not None and history_run_uid:
                    _shutdown_owned_runs[task_id] = history_run_uid
                pending = _pending_terminal_writes.get(history_run_uid)
                if pending is not None and (
                    not pending.get("_durable") or _owns_pending_pool_publication(
                        str(row.get("task_type") or ""), task_id, history_run_uid
                    )
                ):
                    _terminal_worker_exited.add(history_run_uid)
                else:
                    _release_task_registry(task_id, history_run_uid)
            # Re-evaluate the target-date DAG immediately.  A completed
            # upstream should not wait a full poll interval before its
            # downstream becomes claimable.
            _scheduler_wake_event.set()


_STANDALONE_DELEGATED_MANUAL_TASK_TYPES = frozenset({
    "trading_v3_close_decision",
    "trading_v3_research_pool",
})


def _should_delegate_manual_to_standalone(row: dict, *, trigger_source: str) -> bool:
    if trigger_source != "manual":
        return False
    if str(row.get("task_type") or "").strip() not in _STANDALONE_DELEGATED_MANUAL_TASK_TYPES:
        return False
    role = str(os.environ.get("PROBIGA_SCHEDULER_EXECUTOR_ROLE") or "").strip().lower()
    if role == "linux_standalone":
        return False
    return not bool(get_scheduler_runtime_config().get("embedded_enabled"))


def launch_scheduler_task(
    row: dict,
    *,
    root: Path | None = None,
    engine=None,
    trigger_source: str = "manual",
    target_trade_date: str = "",
) -> dict[str, object]:
    """Claim and launch one scheduler task without blocking an API worker.

    The database claim is shared with the standalone scheduler, so a button
    click cannot start a second copy of a task that is already running there.
    """
    engine = engine or get_engine()
    root = root or Path(__file__).resolve().parents[2]
    task_id = int(row["id"])
    task_name = str(row.get("task_name") or task_id)
    trigger_source = str(trigger_source or "").strip()
    target_trade_date = str(target_trade_date or "").strip()
    if trigger_source not in {"manual", "release_catchup"}:
        raise ValueError("scheduler launch trigger source is invalid")
    if trigger_source == "manual":
        from server.common.release_data_readiness_contract import MANUAL_SCHEDULER_RUN_FORBIDDEN_TASK_TYPES
        if str(row.get("task_type") or "").strip() in MANUAL_SCHEDULER_RUN_FORBIDDEN_TASK_TYPES | {
            "causal_replay_research", "trading_v2_job_worker",
        }:
            return {
                "accepted": False,
                "status": "manual_run_forbidden",
                "task_id": task_id,
                "task_name": task_name,
                "job_id": "",
            }
    if row.get("task_type") in _FROZEN_SCHEDULED_TASK_TYPES:
        return {
            "accepted": False, "status": "scheduled_source_only", "task_id": task_id,
            "task_name": task_name, "job_id": "",
        }
    if row.get("_limit_ladder_only") is True and (
        trigger_source != "manual"
        or row.get("task_type") != "market_overview_daily"
        or row.get("script_path") != "tools/refresh_market_overview_daily.py"
    ):
        raise ValueError("scheduler close ladder scope requires the registered manual task")
    if trigger_source == "release_catchup":
        try:
            canonical_target = date.fromisoformat(
                target_trade_date
            ).isoformat()
        except ValueError:
            canonical_target = ""
        if canonical_target != target_trade_date:
            return {
                "accepted": False,
                "status": "invalid_release_target_date",
                "task_id": task_id,
                "task_name": task_name,
                "job_id": "",
            }
    elif target_trade_date:
        return {
            "accepted": False,
            "status": "unexpected_release_target_date",
            "task_id": task_id,
            "task_name": task_name,
            "job_id": "",
        }
    requested_history_uid = str(
        row.get("_manual_history_run_uid") or ""
    ).strip().lower()
    governance_block_reason = strategy_governance_task_block_reason(row)
    if governance_block_reason:
        return {
            "accepted": False,
            "status": governance_block_reason,
            "task_id": task_id,
            "task_name": task_name,
            "job_id": "",
        }
    if requested_history_uid and not re.fullmatch(
        r"[0-9a-f]{32}", requested_history_uid
    ):
        return {
            "accepted": False,
            "status": "invalid_history_identity",
            "task_id": task_id,
            "task_name": task_name,
            "job_id": "",
        }
    if int(row.get("enabled") or 0) != 1:
        return {
            "accepted": False,
            "status": "disabled",
            "task_id": task_id,
            "task_name": task_name,
        }
    if _should_delegate_manual_to_standalone(row, trigger_source=trigger_source):
        with engine.begin() as conn:
            updated = conn.execute(
                text(
                    "UPDATE st_scheduled_tasks "
                    "SET last_run_status = 'queued', updated_at = NOW() "
                    "WHERE id = :id AND (last_run_status IS NULL OR last_run_status NOT IN ('running', 'queued'))"
                ),
                {"id": task_id},
            ).rowcount
        if not updated:
            return {
                "accepted": False,
                "status": "already_running_or_queued",
                "task_id": task_id,
                "task_name": task_name,
                "job_id": "",
            }
        return {
            "accepted": True,
            "status": "queued_for_standalone_scheduler",
            "task_id": task_id,
            "task_name": task_name,
            "job_id": "",
        }
    if not scheduler_task_owned_by_current_host(row):
        return {
            "accepted": False,
            "status": "delegated_to_other_host",
            "task_id": task_id,
            "task_name": task_name,
        }
    if (
        str(os.environ.get("PROBIGA_DEPLOYMENT_MODE") or "").strip().lower()
        == "production"
        and _scheduler_build_commit_sha() == "0" * 40
    ):
        return {
            "accepted": False,
            "status": "build_identity_unavailable",
            "task_id": task_id,
            "task_name": task_name,
        }

    with _running_lock:
        if _scheduler_stopping:
            return {
                "accepted": False,
                "status": "scheduler_stopping",
                "task_id": task_id,
                "task_name": task_name,
                "job_id": "",
            }
        proc = _running_procs.get(task_id)
        if task_id in _running_task_ids or (
            proc is not None and proc.poll() is None
        ):
            return {
                "accepted": False,
                "status": "already_running",
                "task_id": task_id,
                "task_name": task_name,
            }
        if not _scheduler_lane_has_capacity(
            row,
            max_general_tasks=int(
                get_scheduler_runtime_config()["max_concurrent_tasks"]
            ),
        ):
            return {
                "accepted": False,
                "status": "capacity_full",
                "task_id": task_id,
                "task_name": task_name,
                "job_id": "",
            }
        _running_task_ids.add(task_id)
        if str(row.get("task_type") or "").strip() in DAILY_RESULT_CORE_TASK_TYPES:
            _core_running_task_ids.add(task_id)
        if _uses_fast_lane(row):
            _fast_lane_running_task_ids.add(task_id)
        if _uses_bulk_history_lane(row):
            _bulk_history_running_task_ids.add(task_id)
        if _uses_provider_maintenance_lane(row):
            _provider_maintenance_running_task_ids.add(task_id)
        if _uses_quote_lane(row):
            _quote_lane_running_task_ids.add(task_id)
        if _uses_alert_lane(row):
            _alert_lane_running_task_ids.add(task_id)
        if _uses_delivery_lane(row):
            _delivery_lane_running_task_ids.add(task_id)
        if _uses_exclusive_lane(row):
            _exclusive_running_task_ids.add(task_id)

    manual_row = dict(row)
    manual_row["_trigger_source"] = "manual_ladder" if row.get("_limit_ladder_only") is True else trigger_source
    if trigger_source == "release_catchup":
        manual_row.update({
            "_scheduler_target_available": True,
            "_scheduler_target_trade_date": target_trade_date,
        })
    try:
        claimed, manual_history_uid = _claim_task_run_with_audit(
            manual_row, engine, run_uid=requested_history_uid or uuid.uuid4().hex,
        )
    except Exception:
        with _running_lock:
            _running_task_ids.discard(task_id)
            _core_running_task_ids.discard(task_id)
            _fast_lane_running_task_ids.discard(task_id)
            _bulk_history_running_task_ids.discard(task_id)
            _provider_maintenance_running_task_ids.discard(task_id)
            _quote_lane_running_task_ids.discard(task_id)
            _alert_lane_running_task_ids.discard(task_id)
            _delivery_lane_running_task_ids.discard(task_id)
            _exclusive_running_task_ids.discard(task_id)
            if _shutdown_owned_runs is not None and _shutdown_owned_runs.get(task_id) == "":
                del _shutdown_owned_runs[task_id]
        raise
    if not claimed:
        with _running_lock:
            _running_task_ids.discard(task_id)
            _core_running_task_ids.discard(task_id)
            _fast_lane_running_task_ids.discard(task_id)
            _bulk_history_running_task_ids.discard(task_id)
            _provider_maintenance_running_task_ids.discard(task_id)
            _quote_lane_running_task_ids.discard(task_id)
            _alert_lane_running_task_ids.discard(task_id)
            _delivery_lane_running_task_ids.discard(task_id)
            _exclusive_running_task_ids.discard(task_id)
            if (_shutdown_owned_runs is not None
                    and _shutdown_owned_runs.get(task_id) == ""):
                del _shutdown_owned_runs[task_id]
        return {
            "accepted": False,
            "status": "already_running",
            "task_id": task_id,
            "task_name": task_name,
        }

    if not manual_history_uid:
        with _running_lock:
            _running_task_ids.discard(task_id)
            _core_running_task_ids.discard(task_id)
            _fast_lane_running_task_ids.discard(task_id)
            _bulk_history_running_task_ids.discard(task_id)
            _provider_maintenance_running_task_ids.discard(task_id)
            _quote_lane_running_task_ids.discard(task_id)
            _alert_lane_running_task_ids.discard(task_id)
            _delivery_lane_running_task_ids.discard(task_id)
            _exclusive_running_task_ids.discard(task_id)
        update_scheduler_task(
            engine,
            task_id,
            {
                "last_run_status": "failed",
                "last_run_output": (
                    "manual launch rejected: scheduler audit row unavailable"
                ),
                "last_run_duration": 0,
            },
        )
        return {
            "accepted": False,
            "status": "audit_unavailable",
            "task_id": task_id,
            "task_name": task_name,
            "job_id": "",
        }
    if requested_history_uid and manual_history_uid != requested_history_uid:
        with _running_lock:
            _running_task_ids.discard(task_id)
            _core_running_task_ids.discard(task_id)
            _fast_lane_running_task_ids.discard(task_id)
            _bulk_history_running_task_ids.discard(task_id)
            _provider_maintenance_running_task_ids.discard(task_id)
            _quote_lane_running_task_ids.discard(task_id)
            _alert_lane_running_task_ids.discard(task_id)
            _delivery_lane_running_task_ids.discard(task_id)
            _exclusive_running_task_ids.discard(task_id)
        _task_history_finish(
            engine,
            manual_history_uid,
            status="failed",
            duration=0,
            exit_code=None,
            output="manual launch rejected: scheduler audit identity mismatch",
            task_type=str(row.get("task_type") or "").strip(),
        )
        return {
            "accepted": False,
            "status": "audit_identity_mismatch",
            "task_id": task_id,
            "task_name": task_name,
            "job_id": "",
        }
    manual_row["_history_run_uid"] = manual_history_uid
    manual_row["_history_started"] = bool(manual_history_uid)
    worker = threading.Thread(
        target=_run_task_async,
        args=(manual_row, root, engine),
        daemon=True,
        name=f"scheduler-manual-task-{task_id}",
    )
    try:
        worker.start()
    except Exception:
        with _running_lock:
            _running_task_ids.discard(task_id)
            _core_running_task_ids.discard(task_id)
            _fast_lane_running_task_ids.discard(task_id)
            _bulk_history_running_task_ids.discard(task_id)
            _provider_maintenance_running_task_ids.discard(task_id)
            _quote_lane_running_task_ids.discard(task_id)
            _alert_lane_running_task_ids.discard(task_id)
            _delivery_lane_running_task_ids.discard(task_id)
            _exclusive_running_task_ids.discard(task_id)
        _task_history_finish(
            engine,
            manual_row.get("_history_run_uid"),
            status="failed",
            duration=0,
            exit_code=None,
            output="manual task thread failed to start",
            task_type=str(row.get("task_type") or "").strip(),
        )
        raise
    return {
        "accepted": True,
        "status": "running",
        "task_id": task_id,
        "task_name": task_name,
        "job_id": str(manual_history_uid or ""),
    }


def _catchup_on_startup() -> None:
    """启动时将卡在 running 的任务重置"""
    try:
        engine = get_engine()
        # Cleanup is ownership-aware.  The old bulk reset touched every
        # ``running`` row in the shared database and could therefore clear a
        # healthy task still executing on the other scheduler host.
        _cleanup_stale_running_tasks(engine)
        logger.info("启动重置已完成")
    except Exception as exc:
        logger.error("启动补跑异常: %s", exc)


def _is_transient_colocated_activation_reason(reason: str) -> bool:
    """Return True when a co-located Windows QMT activation check hit a transient local/peer blip."""
    if os.name != "nt" or str(os.environ.get("PROBIGA_CO_LOCATED_WINDOWS_QMT") or "").strip() != "1":
        return False
    reason_txt = str(reason or "").strip()
    return (
        reason_txt.startswith("active_health_unavailable:")
        or reason_txt.startswith("co_located_primary_check_failed:")
        or reason_txt in {
            "linux_active_lease_unavailable",
            "linux_activation_receipt_not_unique",
        }
    )


def _check_and_run_tasks(mode: str = "embedded", stop_event: threading.Event | None = None) -> None:
    """后台调度线程：每分钟检查一次，到点执行任务"""
    root = Path(__file__).resolve().parents[2]
    startup_time = _now_shanghai_naive()
    poll_seconds = int(get_scheduler_runtime_config()["poll_seconds"])
    consecutive_activation_failures = 0
    while not (stop_event and stop_event.is_set()):
        try:
            engine = get_engine()
            loop_activation_ready, loop_activation_reason = (
                _qmt_windows_loop_activation_ready(engine, mode=mode)
            )
            if not loop_activation_ready:
                is_transient_colocated = (
                    _scheduler_executor_role(mode) == SCHEDULER_OWNER_WINDOWS_QMT
                    and _is_transient_colocated_activation_reason(str(loop_activation_reason or ""))
                )
                if is_transient_colocated and consecutive_activation_failures < 2:
                    consecutive_activation_failures += 1
                    logger.warning(
                        "Co-located QMT edge transient activation failure (%d/2); "
                        "pausing new dispatches while keeping in-flight jobs alive: %s",
                        consecutive_activation_failures,
                        loop_activation_reason,
                    )
                    if _wait_for_scheduler_poll(stop_event, poll_seconds):
                        break
                    continue
                # A newer per-attempt hold immediately revokes every older
                # grant for this SHA.  Exit before heartbeat, cleanup, history
                # or dispatch writes; the Windows task wrapper/updater owns the
                # single-instance restart after the matching grant appears.
                logger.warning(
                    "QMT Windows edge activation is no longer current; "
                    "exiting scheduler loop before database writes: %s",
                    loop_activation_reason,
                )
                break
            consecutive_activation_failures = 0
            dispatch_authorized = mode != "standalone"
            heartbeat_detail: dict[str, object] = {}
            try:
                if mode == "standalone" and _scheduler_executor_role(mode) == "qmt_windows_edge":
                    dispatch_authorized = (
                        _windows_scheduler_lease is not None and _windows_scheduler_lease.authorized()
                    )
                    heartbeat_detail = {"errors": [] if dispatch_authorized else ["windows_owner_lease_unavailable"]}
                else:
                    _write_scheduler_heartbeat(engine, mode)
                    dispatch_authorized, heartbeat_detail = (
                        _standalone_heartbeat_allows_dispatch(engine, mode)
                    )
            except Exception as exc:
                dispatch_authorized = False
                heartbeat_detail = {"errors": ["heartbeat_write_failed"]}
                logger.error("写入调度心跳异常，停止本轮任务派发: %s", exc)

            if mode == "standalone" and not dispatch_authorized:
                logger.error(
                    "独立调度器身份无法唯一证明，停止本轮任务派发: %s",
                    heartbeat_detail.get("errors") or ["authority_unknown"],
                )
                if _wait_for_scheduler_poll(stop_event, poll_seconds):
                    break
                continue

            try:
                _retry_pending_terminal_writes(engine)
                _cleanup_stale_running_tasks(engine)
            except Exception as exc:
                logger.warning("僵尸检测异常: %s", exc)

            _maybe_cleanup_history(engine)

            with engine.connect() as conn:
                result = conn.execute(
                    text("SELECT id, task_name, task_type, script_path, script_args, cron_time, interval_minutes, "
                         "enabled, date_param, last_run_at, last_triggered_at, last_run_status, last_run_duration, "
                         "last_run_output "
                         "FROM st_scheduled_tasks WHERE enabled = 1 ORDER BY sort_order")
                )
                rows = [dict(zip(result.keys(), row)) for row in result.fetchall()]

            now = _now_shanghai_naive()
            _attach_daily_recovery_targets(engine, rows, now=now)
            _attach_research_pool_recovery_target(engine, rows, now=now)
            release_recovery_request = (
                _attach_release_analysis_recovery_request(
                    engine,
                    rows,
                    now=now,
                )
            )
            if _release_catchup_disabled_for_deferred_database():
                release_authorized = False
                release_authorization_reason = "governance_database_deferred"
            else:
                _attach_release_catchup_expected_targets(
                    engine,
                    rows,
                    now=now,
                )
                _attach_release_catchup_history(engine, rows)
                if _scheduler_executor_role(mode) == SCHEDULER_OWNER_LINUX:
                    _attach_completed_stock_finance_target(engine, rows, now=now)
                release_authorized, release_authorization_reason = (
                    _attach_release_catchup_authorization(
                        engine,
                        rows,
                        mode=mode,
                        now=now,
                    )
                )
            if not release_authorized:
                logger.debug(
                    "Release data catch-up is not active: %s",
                    release_authorization_reason,
                )
            qmt_dispatch_authorized, qmt_dispatch_reason = (
                _qmt_windows_dispatch_preflight(engine, mode=mode)
            )
            _log_qmt_dispatch_gate(qmt_dispatch_authorized, qmt_dispatch_reason)
            time_str = now.strftime("%H:%M")
            max_pending_tasks = max(1, int(get_scheduler_runtime_config()["max_concurrent_tasks"]))

            # Do not let the database row order decide who gets the only
            # worker slot.  A continuously due realtime task must yield to a
            # minute task that has been waiting longer.
            candidates = []
            for row in rows:
                task_id = row["id"]
                task_name = row["task_name"]
                owner = scheduler_task_host_owner(row)
                if _should_skip_task_for_host(row):
                    today_key = now.strftime("%Y-%m-%d")
                    if _delegated_skip_logged_for.get(int(task_id)) != today_key:
                        if owner == SCHEDULER_OWNER_UNAVAILABLE:
                            logger.error(
                                "Skip task with unavailable/unfrozen provider identity: "
                                "%s (type=%s)",
                                task_name,
                                row.get("task_type"),
                            )
                        else:
                            logger.info(
                                "Skip task owned by the other scheduler host: "
                                "%s (type=%s owner=%s)",
                                task_name,
                                row.get("task_type"),
                                owner,
                            )
                        _delegated_skip_logged_for[int(task_id)] = today_key
                    continue

                candidates.append(row)
            if qmt_dispatch_authorized:
                _attach_qmt_minute_scope_recovery(engine, candidates, now=now)
            candidates.sort(key=lambda row: _scheduler_task_sort_key(row, now=now))

            # Keep all rows available as immutable cross-host dependencies,
            # but evaluate due times and dispatch gates only for owned work.
            formal_recovery_draining = False
            for row in candidates:
                if formal_recovery_draining and not _uses_alert_lane(row):
                    continue
                if (
                    row.get("_completed_stock_finance_target")
                    or row.get("_stock_finance_completion_unavailable")
                ):
                    continue
                task_id = row["id"]
                task_name = row["task_name"]
                owner = scheduler_task_host_owner(row)
                cron_time = str(row["cron_time"] or "17:10")
                interval_minutes = int(row.get("interval_minutes") or 0)
                last_triggered = row.get("last_triggered_at")
                release_catchup_due = _release_build_catchup_allowed(
                    row,
                    now=now,
                )
                if row.get("_announcement_current_complete") is True:
                    continue
                if row.get("_announcement_backfill_due") is True:
                    if row.get("_release_catchup_authorized") is not True:
                        continue
                    release_catchup_due = True
                release_recovery_requested = (
                    row.get("_release_analysis_recovery_requested") is True
                )
                if release_recovery_requested:
                    release_catchup_due = True
                release_catchup_pending = _release_build_catchup_pending(row)
                membership_ordinary_due = _membership_ordinary_publish_due(
                    row,
                    now=now,
                )
                if membership_ordinary_due:
                    # The ordinary QMT publisher owns creation of today's
                    # immutable snapshot.  Read-only release verification is
                    # allowed only on a later poll after that row exists.
                    release_catchup_due = False

                governance_block_reason = strategy_governance_task_block_reason(
                    row
                )
                if governance_block_reason:
                    logger.warning(
                        "Skip strategy governance task while dispatch is blocked: "
                        "%s (reason=%s)",
                        task_name,
                        governance_block_reason,
                    )
                    continue

                if (
                    owner == SCHEDULER_OWNER_WINDOWS_QMT
                    and not qmt_dispatch_authorized
                ):
                    logger.warning(
                        "Defer QMT business task until exact release preflight: "
                        "%s (reason=%s)",
                        task_name,
                        qmt_dispatch_reason,
                    )
                    continue
                if (
                    owner == SCHEDULER_OWNER_WINDOWS_QMT
                    and not _qmt_windows_task_dispatch_allowed(
                        row.get("task_type"),
                        authorization_reason=qmt_dispatch_reason,
                    )
                ):
                    logger.info(
                        "Defer QMT API task while DAT-only dispatch is active: "
                        "%s (type=%s)",
                        task_name,
                        row.get("task_type"),
                    )
                    continue
                if (
                    owner == SCHEDULER_OWNER_WINDOWS_QMT
                    and qmt_dispatch_reason == QMT_DATADIR_DIRECT_DISPATCH_REASON
                    and str(row.get("task_type") or "").strip()
                    in QMT_DATADIR_DIRECT_TASK_TYPES
                ):
                    # Code-only releases must not force a fresh capture of a
                    # complete DAT partition.  These importers retain their
                    # ordinary calendar schedule and atomic completeness gate.
                    release_catchup_pending = False
                    release_catchup_due = False

                if (
                    release_catchup_pending
                    and not release_catchup_due
                    and not membership_ordinary_due
                ):
                    logger.debug(
                        "Defer ordinary dispatch for exact-build release task: %s",
                        task_name,
                    )
                    continue

                if _research_waits_for_notice_acquisition(row, rows, now=now):
                    logger.debug(
                        "Defer exclusive research while historical notice acquisition is pending: %s",
                        task_name,
                    )
                    continue

                manual_queued = (
                    str(row.get("last_run_status") or "").strip().lower() == "queued"
                )
                # This consumer only runs on an explicit research queue request.
                if row.get("task_type") == "causal_replay_research" and not manual_queued:
                    continue
                if interval_minutes > 0:
                    task_type_now = str(row.get("task_type") or "").strip()
                    if task_type_now == "fetch_hot_rank_xq" and not release_catchup_due and not manual_queued:
                        hhmm_now = now.hour * 100 + now.minute
                        if not (830 <= hhmm_now <= 1930):
                            continue
                        last_status_low = str(row.get("last_run_status") or "").strip().lower()
                        last_out_str = str(row.get("last_run_output") or "")
                        if last_status_low == "blocked" and (
                            "XUEQIU_WAF_OR_EMPTY_RESPONSE" in last_out_str
                            or "XUEQIU_HTTP_BLOCKED_" in last_out_str
                        ):
                            interval_minutes = max(interval_minutes, 120)
                    ref_time = last_triggered or row.get("last_run_at")
                    if ref_time and isinstance(ref_time, str):
                        try:
                            ref_time = datetime.strptime(ref_time[:19], "%Y-%m-%d %H:%M:%S")
                        except Exception as exc:
                            logger.debug("invalid last_triggered_at for task %s: %s", task_name, exc)
                            ref_time = None
                    if ref_time:
                        elapsed = (now - ref_time).total_seconds() / 60
                        if elapsed < interval_minutes and not release_catchup_due and not manual_queued:
                            continue
                else:
                    if (
                        not release_catchup_due
                        and not membership_ordinary_due
                        and not manual_queued
                        and not _cron_due(row, now=now)
                    ):
                        continue
                    if (
                        not release_catchup_due
                        and not membership_ordinary_due
                        and not manual_queued
                        and time_str != cron_time
                    ):
                        if not _overdue_cron_allowed(
                            row,
                            now=now,
                            cron_time=cron_time,
                            startup_time=startup_time,
                        ):
                            today_key = now.strftime("%Y-%m-%d")
                            if _overdue_skip_logged_for.get(int(task_id)) != today_key:
                                logger.info(
                                    "Skip stale overdue cron task after restart: %s (cron=%s, now=%s)",
                                    task_name,
                                    cron_time,
                                    time_str,
                                )
                                _overdue_skip_logged_for[int(task_id)] = today_key
                            continue
                        status = str(row.get("last_run_status") or "").strip().lower()
                        if _task_status_is_retryable(row):
                            logger.warning(
                                "retry overdue cron task: %s (cron=%s, now=%s, status=%s)",
                                task_name,
                                cron_time,
                                time_str,
                                status,
                            )
                        else:
                            logger.warning(
                                "run overdue cron task after scheduler restart: %s (cron=%s, now=%s)",
                                task_name,
                                cron_time,
                                time_str,
                            )

                if (
                    str(row.get("task_type") or "").strip()
                    in (
                        DAILY_RESULT_TARGET_BOUND_TASK_TYPES
                        | RESEARCH_POOL_TARGET_BOUND_TASK_TYPES
                        | FINALIZED_MINUTE_TASK_TYPES
                    )
                    and row.get("_scheduler_target_available") is not True
                ):
                    # A deferral is not a new execution failure. Preserve the
                    # original task/terminal evidence instead of replacing it
                    # with a fabricated calendar error or retryable marker.
                    logger.warning(
                        "Defer due daily stage %s: %s",
                        task_name,
                        row.get("_scheduler_target_block_reason")
                        or "authoritative target has not been attached",
                    )
                    continue

                turnover_release_catchup = (
                    release_catchup_due
                    and row.get("task_type") == "target_turnover_snapshot"
                )
                if not turnover_release_catchup and (
                    not release_recovery_requested
                    or row.get("_release_analysis_research_mode") is not True
                ):
                    dependency_ready, dependency_reason = (
                        _strategy_pipeline_dependencies_ready(row, engine, now)
                    )
                    if not dependency_ready:
                        logger.warning(
                            "Defer strategy pipeline task %s until prerequisite: %s",
                            task_name,
                            dependency_reason,
                        )
                        continue

                if release_catchup_due and not release_recovery_requested:
                    release_dependencies_ready, release_dependency_reason = (
                        _release_catchup_dependencies_ready(row, rows, engine=engine, now=now)
                    )
                    if not release_dependencies_ready:
                        logger.info(
                            "Defer release catch-up task %s until exact-build "
                            "prerequisite: %s",
                            task_name,
                            release_dependency_reason,
                        )
                        continue

                non_trading_day_action = (
                    False
                    if release_catchup_due
                    else _should_skip_non_trading_day(row, engine, now)
                )
                if non_trading_day_action is None:
                    logger.warning(
                        "Defer scheduled market task until trade calendar is available: %s (type=%s)",
                        task_name,
                        row.get("task_type"),
                    )
                    continue
                if non_trading_day_action:
                    logger.info(
                        "Skip scheduled market task on non-trading day: %s (type=%s)",
                        task_name,
                        row.get("task_type"),
                    )
                    _mark_non_trading_day_skip(row, engine, now)
                    continue

                if _should_skip_outside_intraday_window(row, now):
                    today_key = now.strftime("%Y-%m-%d")
                    if _intraday_skip_logged_for.get(int(task_id)) != today_key:
                        logger.info(
                            "Skip intraday task outside trading window: %s (type=%s, now=%s)",
                            task_name,
                            row.get("task_type"),
                            time_str,
                        )
                        _intraday_skip_logged_for[int(task_id)] = today_key
                    continue

                if release_catchup_due:
                    row["_trigger_source"] = "release_catchup"

                if (
                    _is_background_rds_maintenance_task(row)
                    and _is_announcement_publisher_lock_held(engine)
                ):
                    logger.debug(
                        "Announcement publisher lock busy on RDS; defer background maintenance %s",
                        task_name,
                    )
                    continue

                with _running_lock:
                    if _scheduler_stopping:
                        logger.info("Scheduler shutdown started; stop dispatching new tasks")
                        return
                    if _windows_scheduler_lease is not None and not _windows_scheduler_lease.authorized():
                        logger.debug("Windows scheduler owner lease unavailable; defer remaining dispatch")
                        break
                    task_running = task_id in _running_task_ids
                    if not task_running:
                        proc = _running_procs.get(task_id)
                        task_running = bool(proc and proc.poll() is None)
                    if task_running:
                        last_log = _running_skip_logged_at.get(int(task_id))
                        if not last_log or (now - last_log).total_seconds() >= 300:
                            logger.warning("任务 %s 仍在运行，跳过本次触发", task_name)
                            _running_skip_logged_at[int(task_id)] = now
                        else:
                            logger.debug("任务 %s 仍在运行，跳过本次触发", task_name)
                        continue
                    uses_delivery_lane = _uses_delivery_lane(row)
                    uses_fast_lane = _uses_fast_lane(row)
                    uses_provider_lane = _uses_provider_maintenance_lane(row)
                    uses_quote_lane = _uses_quote_lane(row)
                    uses_alert_lane = _uses_alert_lane(row)
                    uses_exclusive_lane = _uses_exclusive_lane(row)
                    if uses_quote_lane and not _scheduler_lane_has_capacity(
                        row,
                        max_general_tasks=max_pending_tasks,
                    ):
                        logger.debug("Scheduler quote lane full; defer task %s", task_name)
                        continue
                    if uses_alert_lane and not _scheduler_lane_has_capacity(
                        row,
                        max_general_tasks=max_pending_tasks,
                    ):
                        logger.debug("Scheduler alert lane full; defer task %s", task_name)
                        continue
                    if uses_delivery_lane and not _scheduler_lane_has_capacity(
                        row,
                        max_general_tasks=max_pending_tasks,
                    ):
                        logger.debug("Scheduler delivery lane full; defer task %s", task_name)
                        continue
                    if uses_provider_lane and not _scheduler_lane_has_capacity(
                        row,
                        max_general_tasks=max_pending_tasks,
                    ):
                        logger.debug("Scheduler provider lane full; defer task %s", task_name)
                        continue
                    if uses_fast_lane and not _scheduler_lane_has_capacity(
                        row,
                        max_general_tasks=max_pending_tasks,
                    ):
                        logger.debug("Scheduler fast lane full; defer task %s", task_name)
                        continue
                    if (
                        not uses_alert_lane
                        and not uses_delivery_lane
                        and not uses_fast_lane
                        and not uses_provider_lane
                        and not uses_quote_lane
                        and not _scheduler_lane_has_capacity(
                            row,
                            max_general_tasks=max_pending_tasks,
                        )
                    ):
                        if (
                            owner == SCHEDULER_OWNER_LINUX
                            and row.get("task_type") == "analysis_fast"
                            and (
                                release_recovery_requested
                                or row.get("_dependency_recovery_due") is True
                                or release_catchup_due
                                or _cron_due(row, now=now)
                            )
                            and row.get("_release_analysis_research_mode") is not True
                            and uses_exclusive_lane
                            and (_running_task_ids - _alert_lane_running_task_ids)
                        ):
                            # The ready formal pool ranks first. Drain active
                            # workers without refilling the queue under it.
                            formal_recovery_draining = True
                            logger.info(
                                "Formal analysis recovery waiting for existing non-alert workers"
                            )
                        logger.debug(
                            "Scheduler capacity full (%s); defer task %s",
                            max_pending_tasks,
                            task_name,
                        )
                        continue
                    _running_task_ids.add(int(task_id))
                    if str(row.get("task_type") or "").strip() in DAILY_RESULT_CORE_TASK_TYPES:
                        _core_running_task_ids.add(int(task_id))
                    if uses_fast_lane:
                        _fast_lane_running_task_ids.add(int(task_id))
                    if _uses_bulk_history_lane(row):
                        _bulk_history_running_task_ids.add(int(task_id))
                    if uses_provider_lane:
                        _provider_maintenance_running_task_ids.add(int(task_id))
                    if uses_quote_lane:
                        _quote_lane_running_task_ids.add(int(task_id))
                    if uses_alert_lane:
                        _alert_lane_running_task_ids.add(int(task_id))
                    if uses_delivery_lane:
                        _delivery_lane_running_task_ids.add(int(task_id))
                    if uses_exclusive_lane:
                        _exclusive_running_task_ids.add(int(task_id))

                try:
                    claimed, history_uid = _claim_task_run_with_audit(
                        row, engine, run_uid=uuid.uuid4().hex,
                    )
                except Exception as exc:
                    logger.warning("任务 %s 抢占失败，跳过本次触发: %s", task_name, exc)
                    with _running_lock:
                        _running_task_ids.discard(int(task_id))
                        _core_running_task_ids.discard(int(task_id))
                        _fast_lane_running_task_ids.discard(int(task_id))
                        _bulk_history_running_task_ids.discard(int(task_id))
                        _provider_maintenance_running_task_ids.discard(int(task_id))
                        _quote_lane_running_task_ids.discard(int(task_id))
                        _alert_lane_running_task_ids.discard(int(task_id))
                        _delivery_lane_running_task_ids.discard(int(task_id))
                        _exclusive_running_task_ids.discard(int(task_id))
                        if (_shutdown_owned_runs is not None
                                and _shutdown_owned_runs.get(int(task_id)) == ""):
                            del _shutdown_owned_runs[int(task_id)]
                    continue
                if not claimed:
                    logger.warning("任务 %s 已被其他调度实例抢占，跳过本次触发", task_name)
                    with _running_lock:
                        _running_task_ids.discard(int(task_id))
                        _core_running_task_ids.discard(int(task_id))
                        _fast_lane_running_task_ids.discard(int(task_id))
                        _bulk_history_running_task_ids.discard(int(task_id))
                        _provider_maintenance_running_task_ids.discard(int(task_id))
                        _quote_lane_running_task_ids.discard(int(task_id))
                        _alert_lane_running_task_ids.discard(int(task_id))
                        _delivery_lane_running_task_ids.discard(int(task_id))
                        _exclusive_running_task_ids.discard(int(task_id))
                        if (_shutdown_owned_runs is not None
                                and _shutdown_owned_runs.get(int(task_id)) == ""):
                            # Shutdown can snapshot a reservation before its
                            # DB claim. False proves this execution never owned
                            # a run; no nonexistent audit UID must await drain.
                            del _shutdown_owned_runs[int(task_id)]
                    continue

                logger.info("执行定时任务: %s (cron=%s, now=%s)", task_name, cron_time, time_str)
                if not history_uid:
                    with _running_lock:
                        _running_task_ids.discard(int(task_id))
                        _core_running_task_ids.discard(int(task_id))
                        _fast_lane_running_task_ids.discard(int(task_id))
                        _bulk_history_running_task_ids.discard(int(task_id))
                        _provider_maintenance_running_task_ids.discard(int(task_id))
                        _quote_lane_running_task_ids.discard(int(task_id))
                        _alert_lane_running_task_ids.discard(int(task_id))
                        _delivery_lane_running_task_ids.discard(int(task_id))
                        _exclusive_running_task_ids.discard(int(task_id))
                    update_scheduler_task(
                        engine,
                        int(task_id),
                        {
                            "last_run_status": "failed",
                            "last_run_output": (
                                "scheduled execution rejected: "
                                "audit row unavailable"
                            ),
                            "last_run_duration": 0,
                        },
                    )
                    logger.error(
                        "任务 %s 的审计记录不可用，拒绝启动执行线程",
                        task_name,
                    )
                    continue
                row["_history_run_uid"] = history_uid
                row["_history_started"] = True
                worker = threading.Thread(
                    target=_run_task_async,
                    args=(row, root, engine),
                    daemon=True,
                    name=f"scheduler-task-{task_id}",
                )
                try:
                    worker.start()
                except Exception as exc:
                    with _running_lock:
                        _running_task_ids.discard(int(task_id))
                        _core_running_task_ids.discard(int(task_id))
                        _fast_lane_running_task_ids.discard(int(task_id))
                        _bulk_history_running_task_ids.discard(int(task_id))
                        _provider_maintenance_running_task_ids.discard(int(task_id))
                        _quote_lane_running_task_ids.discard(int(task_id))
                        _alert_lane_running_task_ids.discard(int(task_id))
                        _delivery_lane_running_task_ids.discard(int(task_id))
                        _exclusive_running_task_ids.discard(int(task_id))
                    output = f"scheduled task thread failed to start: {exc}"
                    _task_history_finish(
                        engine,
                        history_uid,
                        status="failed",
                        duration=0,
                        exit_code=None,
                        output=output,
                        task_type=str(row.get("task_type") or "").strip(),
                    )
                    logger.exception("Failed to start scheduler task thread for %s", task_name)
                else:
                    if release_recovery_requested and release_recovery_request:
                        finish_release_analysis_recovery_request(
                            str(release_recovery_request["request_id"])
                        )

        except Exception as exc:
            logger.error("调度线程异常: %s", exc)

        if _wait_for_scheduler_poll(stop_event, poll_seconds):
            break


def start_embedded_scheduler() -> threading.Thread | None:
    global _scheduler_thread, _scheduler_stop_event, _scheduler_stopping
    with _running_lock:
        _scheduler_stopping = False
    runtime = get_scheduler_runtime_config()
    if not runtime["embedded_enabled"]:
        logger.info("内嵌调度已禁用；如需独立调度进程，请运行 tools/run_scheduler_daemon.py")
        return None
    if _scheduler_thread and _scheduler_thread.is_alive():
        return _scheduler_thread
    _scheduler_stop_event = threading.Event()
    _scheduler_thread = threading.Thread(
        target=_check_and_run_tasks,
        args=("embedded", _scheduler_stop_event),
        daemon=True,
        name="scheduler-daemon",
    )
    _scheduler_thread.start()
    logger.info(
        "定时调度线程已启动 (max_concurrent_tasks=%s, poll=%ss)",
        runtime["max_concurrent_tasks"],
        runtime["poll_seconds"],
    )
    return _scheduler_thread


def stop_embedded_scheduler(timeout_seconds: float = 5.0) -> None:
    """Signal the embedded scheduler loop to stop and wait briefly for it."""
    global _scheduler_thread, _scheduler_stop_event, _scheduler_stopping
    with _running_lock:
        _scheduler_stopping = True
    thread = _scheduler_thread
    stop_event = _scheduler_stop_event
    if stop_event is not None:
        stop_event.set()
        _scheduler_wake_event.set()
    if thread is not None and thread.is_alive() and thread is not threading.current_thread():
        thread.join(timeout=max(0.0, float(timeout_seconds)))
        if thread.is_alive():
            logger.warning("Embedded scheduler did not stop within %.1fs", float(timeout_seconds))
            return
    _scheduler_thread = None
    _scheduler_stop_event = None


def _owned_shutdown_runs_are_terminal(runs: dict[int, str]) -> bool:
    """Confirm the owning workers committed their exact terminal audit rows."""
    if not all(runs.values()):
        return False
    try:
        engine = get_engine()
        _retry_pending_terminal_writes(engine)
        with engine.connect() as connection:
            # A worker can fail terminal persistence and clear its local
            # registry just before shutdown begins. Its durable ownership
            # still forbids a stopped receipt even if the snapshot is empty.
            active = connection.execute(text("""
                SELECT COUNT(*) FROM st_scheduled_task_history
                WHERE scheduler_instance_id=:instance_id AND status='running'
            """), {"instance_id": _scheduler_instance_id}).scalar_one()
            if active != 0:
                return False
            for task_id, run_uid in runs.items():
                count = connection.execute(text("""
                    SELECT COUNT(*) FROM st_scheduled_task_history
                    WHERE task_id=:task_id AND run_uid=:run_uid
                      AND scheduler_instance_id=:instance_id
                      AND finished_at IS NOT NULL
                      AND status IN ('success','degraded','failed','blocked','timeout','stopped','skipped')
                """), {
                    "task_id": task_id,
                    "run_uid": run_uid,
                    "instance_id": _scheduler_instance_id,
                }).scalar_one()
                if count != 1:
                    return False
    except Exception:
        return False
    return True


def begin_scheduler_shutdown() -> None:
    """Fence new dispatch and retain exact ownership until shutdown is proven."""
    global _scheduler_stopping, _shutdown_owned_runs
    with _running_lock:
        _scheduler_stopping = True
        if _shutdown_owned_runs is None:
            _shutdown_owned_runs = {}
        for task_id in _running_task_ids:
            _shutdown_owned_runs[task_id] = _running_history_uids.get(task_id, "")
    _scheduler_wake_event.set()


def wait_for_owned_scheduler_tasks(
    poll_seconds: float = 0.25,
    *,
    stop_owned: bool = False,
) -> None:
    """Keep this process alive until every locally claimed worker finalizes."""

    global _scheduler_stopping, _shutdown_owned_runs
    interval = max(0.01, float(poll_seconds))
    last_reported: tuple[int, ...] = ()
    next_report_at = 0.0
    if stop_owned:
        begin_scheduler_shutdown()
        if _windows_scheduler_lease is not None:
            _windows_scheduler_lease.stop()
    with _running_lock:
        _scheduler_stopping = True
    deadline = time.monotonic() + 30.0
    while True:
        with _running_lock:
            active_task_ids = tuple(sorted(_running_task_ids))
            if stop_owned:
                for task_id in active_task_ids:
                    run_uid = _running_history_uids.get(task_id)
                    if run_uid:
                        _shutdown_owned_runs[task_id] = run_uid
                    else:
                        _shutdown_owned_runs.setdefault(task_id, "")
                runs = dict(_shutdown_owned_runs)
        if not active_task_ids and (
            not stop_owned
            or _owned_shutdown_runs_are_terminal(runs)
        ):
            return
        if time.monotonic() >= deadline:
            logger.warning(
                "Bounded scheduler shutdown deadline (30s) reached; exiting cleanly with active_tasks=%s",
                active_task_ids,
            )
            return
        if stop_owned:
            for task_id in active_task_ids:
                # The owner worker remains the sole terminal writer. An
                # unconfirmed termination never releases a claim or permits
                # a stopped receipt; the wrapper's Job Object is the final
                # forced-stop boundary if shutdown exceeds its grace period.
                request_stop_owned_scheduler_task(
                    task_id, timeout_seconds=1.0, reason="scheduler_shutdown",
                )
        now = time.monotonic()
        if active_task_ids != last_reported or now >= next_report_at:
            logger.info(
                "Waiting for locally owned scheduler tasks before shutdown: "
                "tasks=%s terminal_audit_pending=%s",
                active_task_ids,
                bool(stop_owned and not active_task_ids),
            )
            last_reported = active_task_ids
            next_report_at = now + 30.0
        _scheduler_wake_event.wait(interval)
        _scheduler_wake_event.clear()


def run_scheduler_forever(
    stop_event: threading.Event | None = None,
) -> None:
    """Run the scheduler loop as a standalone process."""
    global _windows_scheduler_lease
    runtime = get_scheduler_runtime_config()
    logger.info(
        "独立调度进程启动 (max_concurrent_tasks=%s, poll=%ss)",
        runtime["max_concurrent_tasks"],
        runtime["poll_seconds"],
    )
    if _scheduler_executor_role("standalone") != "qmt_windows_edge":
        prep_stop = stop_event if stop_event is not None else threading.Event()
        def _qmt_input_prep_loop() -> None:
            from server.api.qmt_strategy_results import drain_pending_preparations
            while not prep_stop.wait(5.0):
                try:
                    drain_pending_preparations(limit=1)
                except Exception as exc:
                    logger.warning("QMT input preparation drain error: %s", exc)
        threading.Thread(target=_qmt_input_prep_loop, name="qmt-input-prep-drain", daemon=True).start()
        try:
            _check_and_run_tasks(mode="standalone", stop_event=stop_event)
        finally:
            prep_stop.set()
            try:
                eng = get_engine()
                with eng.begin() as conn:
                    conn.execute(
                        text("DELETE FROM st_scheduler_runtime WHERE instance_id = :id"),
                        {"id": _scheduler_instance_id},
                    )
            except Exception:
                pass
        return
    owner_stop = stop_event if stop_event is not None else threading.Event()
    with _windows_scheduler_lease_lock:
        if _windows_scheduler_lease is not None:
            raise SchedulerOwnerLeaseLost("windows_scheduler_owner_already_running")
        lease = _WindowsSchedulerLease(owner_stop)
        _windows_scheduler_lease = lease
    try:
        lease.start()
        _check_and_run_tasks(mode="standalone", stop_event=owner_stop)
    finally:
        begin_scheduler_shutdown()
        lease.stop()
        with _windows_scheduler_lease_lock:
            _windows_scheduler_lease = None
