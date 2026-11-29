from __future__ import annotations

from datetime import datetime
from contextlib import contextmanager
from decimal import Decimal
import json
import re
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, event, text

from server.api import scheduler_runtime
from server.common import scheduler_validation
from server.common.daily_stock_universe import DailyStockUniverse
from tools import repair_linux_recent_data_gaps as repair
from tools import sync_eastmoney_alist_exact as alist
from tools.qmt_host_ownership_contract import LINUX_PROVIDER_TASKS_BY_TYPE


SHANGHAI = ZoneInfo("Asia/Shanghai")
NOW = datetime(2026, 8, 27, 1, 30, tzinfo=SHANGHAI)
BUILD_SHA = "a" * 40


def test_concept_publisher_binds_same_history_database_as_inspector(monkeypatch):
    from tools import sync_eastmoney_concept_market as concept
    primary, history, minute = object(), object(), object()
    seen = {}
    def publish(engine, provider, **kwargs):
        assert engine is primary
        assert kwargs["history_engine"] is history
        seen.update(kwargs)
        return {}
    monkeypatch.setattr(concept, "run_publisher", publish)
    monkeypatch.setattr(concept, "build_receipt", lambda **_kwargs: {
        "result_sha256": "a" * 64, "status": "DEGRADED",
    })
    publisher = repair.ProductionPartitionPublisher(
        primary, history, minute, expected_build_sha=BUILD_SHA, now=NOW,
    )
    result = publisher(repair.PartitionRef("2026-08-26", "concept_kline"))
    assert seen["datasets"] == ("kline",)
    assert result["source_status"] == "DEGRADED"


def test_gap_inspector_does_not_report_partial_close_receipt_as_full():
    from tools import sync_eastmoney_concept_market as concept
    from tests.test_sync_eastmoney_concept_market import _atomic_engine

    engine = _atomic_engine()
    with engine.begin() as connection:
        connection.execute(text("UPDATE sm_concept_east_kline SET index_code='BK0001'"))
        row = dict(connection.execute(text("SELECT * FROM sm_concept_east_kline")).mappings().one())
    inspector = repair.ProductionPartitionInspector(
        engine, engine, minute_engine=engine, decision_time=NOW, expected_build_sha=BUILD_SHA,
    )
    partition = repair.PartitionRef("2026-08-26", "concept_kline")
    eligible = concept._code_set_hash(["BK0001"])
    receipt = {
        "status": "DEGRADED", "result_sha256": "a" * 64,
        "directory": {
            "observed_count": 2, "code_set_sha256": concept._code_set_hash(["BK0001", "BK0002"]),
            "session_coverage": {
                "eligible_count": 1, "eligible_code_set_sha256": eligible,
                "exclusions": [{"code": "BK0002"}],
            },
        },
        "dataset_results": {"kline": {
            "row_count": 1, "code_count": 1, "code_set_sha256": eligible,
            "content_sha256": concept.daily_content_hash([row]),
        }},
    }
    inspector.record_concept_receipt(partition, receipt)
    with pytest.raises(repair.LinuxGapRepairBlocked, match="verified=1, NATIVE_DAILY_BAR_UNAVAILABLE=1"):
        inspector._concept_kline(partition)
    engine.dispose()


def _window(*sessions: str) -> repair.AuthorityWindow:
    return repair.AuthorityWindow(
        sessions=tuple(sessions),
        batch_id="qmt_rel_" + "b" * 40,
        manifest_hash="c" * 64,
        source_session_set_hash="d" * 64,
    )


def _proof(partition: repair.PartitionRef) -> dict[str, object]:
    authority = {
        "calendar": "immutable",
        "partition_id": partition.partition_id,
    }
    return {
        "dataset": partition.dataset,
        "trade_date": partition.trade_date,
        "row_count": 1,
        "row_hash": repair._digest([partition.partition_id, "canonical"]),
        "authority": authority,
        "authority_sha256": repair._digest(authority),
    }


class _State:
    def __init__(self, exact: set[str]) -> None:
        self.exact = set(exact)
        self.published: list[str] = []

    def inspect(self, partition: repair.PartitionRef) -> dict[str, object]:
        if partition.partition_id not in self.exact:
            raise repair.LinuxGapRepairBlocked("partition missing")
        return _proof(partition)

    def publish(self, partition: repair.PartitionRef) -> dict[str, object]:
        self.published.append(partition.partition_id)
        self.exact.add(partition.partition_id)
        return {
            "source_schema": "test.exact-publisher.v1",
            "source_status": "PASS",
            "source_receipt_sha256": repair._digest(partition.partition_id),
            "automatic_order_submission": False,
        }


def _run(
    state: _State,
    *,
    datasets=("stock_daily_flow", "market_overview"),
    sessions=("2026-08-25", "2026-08-26"),
    budget=20,
    apply=True,
    publisher=None,
) -> dict[str, object]:
    return repair.repair_recent_partitions(
        expected_build_sha=BUILD_SHA,
        datasets=datasets,
        lookback_sessions=len(sessions),
        max_repairs_per_run=budget,
        apply=apply,
        now=NOW,
        window=_window(*sessions),
        inspect_partition=state.inspect,
        publish_partition=publisher or state.publish,
    )


def test_known_august_gap_window_and_latest_snapshot_plan_are_exact() -> None:
    sessions = (
        "2026-08-20",
        "2026-08-21",
        "2026-08-24",
        "2026-08-25",
        "2026-08-26",
    )
    plan = repair.build_plan(
        _window(*sessions),
        ("stock_daily_flow", "market_overview", "stock_snapshot"),
    )

    assert [item.partition_id for item in plan] == [
        value
        for day in sessions
        for value in (
            f"stock_daily_flow:{day}",
            f"market_overview:{day}",
        )
    ] + ["stock_snapshot:2026-08-26"]


def test_concept_kline_repairs_only_latest_closed_directory_partition() -> None:
    sessions = (
        "2026-08-20",
        "2026-08-21",
        "2026-08-24",
        "2026-08-25",
        "2026-08-26",
    )

    plan = repair.build_plan(_window(*sessions), ("concept_kline",))

    assert [item.partition_id for item in plan] == [
        "concept_kline:2026-08-26"
    ]
    assert repair.CAPABILITY_POLICY["concept_kline"]["mode"] == (
        "LATEST_CLOSED_ONLY_WITH_EXACT_DIRECTORY"
    )


def test_default_release_scope_excludes_unrecoverable_point_in_time_replays() -> None:
    assert "analysis_recommendations" in repair.DATASET_ORDER
    assert "trading_v3_replay" in repair.DATASET_ORDER
    assert "analysis_recommendations" not in repair.DEFAULT_DATASET_ORDER
    assert "trading_v3_replay" not in repair.DEFAULT_DATASET_ORDER
    assert repair.build_plan(
        _window("2026-08-25", "2026-08-26"),
        repair.DEFAULT_DATASET_ORDER,
    ) == [
        repair.PartitionRef(day, dataset)
        for day in ("2026-08-25", "2026-08-26")
        for dataset in (
            "stock_daily_flow",
            "sector_heat",
            "alist_daily",
            "alist_info",
            "market_overview",
        )
    ] + [
        repair.PartitionRef("2026-08-26", "concept_kline"),
        repair.PartitionRef("2026-08-26", "stock_snapshot"),
    ]


def test_full_five_session_receipt_stays_below_scheduler_history_limit() -> None:
    sessions = (
        "2026-08-20",
        "2026-08-21",
        "2026-08-24",
        "2026-08-25",
        "2026-08-26",
    )
    window = _window(*sessions)
    plan = repair.build_plan(window, repair.DATASET_ORDER)
    large_directory = [
        {
            "code": f"BK{index:04d}",
            "name": f"provider-directory-sector-{index:04d}",
        }
        for index in range(300)
    ]

    def inspect(partition: repair.PartitionRef) -> dict[str, object]:
        authority = {
            "partition_id": partition.partition_id,
            "upstream_directory_receipt": large_directory,
        }
        return {
            "dataset": partition.dataset,
            "trade_date": partition.trade_date,
            "row_count": 5_500,
            "row_hash": repair._digest([partition.partition_id, "rows"]),
            "authority": authority,
            "authority_sha256": repair._digest(authority),
        }

    full_proofs = {item.partition_id: inspect(item) for item in plan}
    assert len(plan) == 37
    assert (
        len(repair._canonical_json(full_proofs).encode("utf-8"))
        > repair.SCHEDULER_REPLAY_RECEIPT_LIMIT_BYTES
    )

    result = repair.repair_recent_partitions(
        expected_build_sha=BUILD_SHA,
        datasets=repair.DATASET_ORDER,
        lookback_sessions=len(sessions),
        max_repairs_per_run=20,
        apply=True,
        now=NOW,
        window=window,
        inspect_partition=inspect,
        publish_partition=lambda _partition: pytest.fail(
            "an exact partition must not be republished"
        ),
    )

    proof_hashes = result["exact_partition_proof_hashes"]
    assert "exact_partition_proofs" not in result
    assert set(proof_hashes) == {item.partition_id for item in plan}
    assert all(repair.SHA64.fullmatch(value) for value in proof_hashes.values())
    assert (
        len(repair._canonical_json(result).encode("utf-8"))
        < repair.SCHEDULER_REPLAY_RECEIPT_LIMIT_BYTES
    )
    assert repair.validate_task_result(result, 0) == "complete"


def test_exact_partitions_are_never_republished_and_second_run_is_idempotent() -> None:
    state = _State(
        {
            "stock_daily_flow:2026-08-25",
            "market_overview:2026-08-26",
        }
    )

    first = _run(state)
    assert first["status"] == "COMPLETE"
    assert state.published == [
        "stock_daily_flow:2026-08-26",
        "market_overview:2026-08-25",
    ]
    assert first["repaired_count"] == 2
    assert repair.validate_task_result(first, 0) == "complete"

    state.published.clear()
    second = _run(state)
    assert second["status"] == "COMPLETE"
    assert second["publish_attempt_count"] == 0
    assert state.published == []


def test_default_market_repair_persists_newest_date_before_oldest_gap() -> None:
    state = _State(set())
    persisted: list[str] = []
    persisted_before_oldest_failure: list[str] = []
    sessions = (
        "2026-08-31",
        "2026-09-01",
        "2026-09-02",
        "2026-09-03",
        "2026-09-04",
    )

    def publish(partition: repair.PartitionRef) -> dict[str, object]:
        if partition.partition_id == "sector_heat:2026-08-31":
            persisted_before_oldest_failure.extend(persisted)
            raise repair.LinuxGapRepairBlocked("oldest sector provider stalled")
        return state.publish(partition)

    result = repair.repair_recent_partitions(
        expected_build_sha=BUILD_SHA,
        datasets=("sector_heat", "market_overview"),
        lookback_sessions=5,
        max_repairs_per_run=20,
        apply=True,
        now=NOW,
        window=_window(*sessions),
        inspect_partition=state.inspect,
        publish_partition=publish,
        persist_repaired_proof=lambda partition, _proof: persisted.append(
            partition.partition_id
        ),
    )

    expected_recent = [
        f"{dataset}:{trade_date}"
        for trade_date in reversed(sessions[1:])
        for dataset in ("sector_heat", "market_overview")
    ]
    assert result["plan_partition_count"] == 10
    assert result["remaining_partition_ids"] == ["sector_heat:2026-08-31"]
    assert persisted_before_oldest_failure == expected_recent
    assert persisted[: len(expected_recent)] == expected_recent


def test_explicit_replay_keeps_strict_oldest_to_newest_dependency_order() -> None:
    state = _State(set())

    result = _run(
        state,
        datasets=("trading_v3_replay",),
        sessions=("2026-08-31", "2026-09-01"),
    )

    assert result["status"] == "COMPLETE"
    assert state.published == [
        f"{dataset}:{trade_date}"
        for trade_date in ("2026-08-31", "2026-09-01")
        for dataset in (
            "stock_daily_flow",
            "sector_heat",
            "analysis_recommendations",
            "trading_v3_replay",
        )
    ]


def test_latest_materialization_stays_after_every_historical_partition() -> None:
    state = _State(set())

    result = _run(
        state,
        datasets=("market_overview", "stock_snapshot"),
        sessions=("2026-08-31", "2026-09-01"),
    )

    assert result["status"] == "COMPLETE"
    assert state.published == [
        "stock_daily_flow:2026-09-01",
        "market_overview:2026-09-01",
        "stock_daily_flow:2026-08-31",
        "market_overview:2026-08-31",
        "stock_snapshot:2026-09-01",
    ]


def test_dependency_order_prevents_analysis_and_v3_from_running_on_missing_inputs() -> None:
    datasets = (
        "stock_daily_flow",
        "sector_heat",
        "analysis_recommendations",
        "trading_v3_replay",
    )
    state = _State(set())

    def publish(partition: repair.PartitionRef):
        if partition.dataset == "stock_daily_flow":
            raise repair.LinuxGapRepairBlocked("native minute flow pending")
        return state.publish(partition)

    result = _run(
        state,
        datasets=datasets,
        sessions=("2026-08-26",),
        publisher=publish,
    )

    assert state.published == ["sector_heat:2026-08-26"]
    assert [item["status"] for item in result["attempts"]] == [
        "DATA_BLOCKED",
        "REPAIRED",
        "DEPENDENCY_BLOCKED",
        "DEPENDENCY_BLOCKED",
    ]
    assert result["remaining_partition_ids"] == [
        "analysis_recommendations:2026-08-26",
        "stock_daily_flow:2026-08-26",
        "trading_v3_replay:2026-08-26",
    ]
    assert result["retryable"] is True
    assert repair.validate_task_result(result, 2) == "blocked"


def test_pit_terminal_block_is_not_misrepresented_as_retryable() -> None:
    state = _State(
        {
            "stock_daily_flow:2026-08-26",
            "sector_heat:2026-08-26",
        }
    )

    def blocked(_partition: repair.PartitionRef):
        raise repair.LinuxGapRepairBlocked(
            "official historical QMT announcement PIT unavailable",
            retryable=False,
        )

    result = _run(
        state,
        datasets=("analysis_recommendations",),
        sessions=("2026-08-26",),
        publisher=blocked,
    )

    assert result["status"] == "DATA_BLOCKED"
    assert result["retryable"] is False
    assert result["blocked_reason"] == "historical_reconstruction_not_provable"
    assert repair.scheduler_output_status(
        repair._canonical_json(result), return_code=2
    ) == "blocked"


def test_budget_is_bounded_and_next_run_resumes_only_remaining_partitions() -> None:
    state = _State(set())
    first = _run(
        state,
        datasets=("stock_daily_flow", "market_overview"),
        sessions=("2026-08-26",),
        budget=1,
    )

    assert first["status"] == "DATA_BLOCKED"
    assert first["publish_attempt_count"] == 1
    assert first["blocked_reason"] == "repair_budget_exhausted"
    assert state.published == ["stock_daily_flow:2026-08-26"]

    state.published.clear()
    second = _run(
        state,
        datasets=("stock_daily_flow", "market_overview"),
        sessions=("2026-08-26",),
        budget=1,
    )
    assert second["status"] == "COMPLETE"
    assert state.published == ["market_overview:2026-08-26"]


def test_dry_run_is_read_only_and_reports_every_gap() -> None:
    state = _State(set())

    def forbidden(_partition):
        raise AssertionError("dry-run called publisher")

    result = _run(
        state,
        sessions=("2026-08-26",),
        apply=False,
        publisher=forbidden,
    )

    assert result["status"] == "DATA_BLOCKED"
    assert result["blocked_reason"] == "dry_run_missing_partitions"
    assert result["publish_attempt_count"] == 0
    assert state.exact == set()


def test_receipt_tampering_duplicate_machine_output_and_wrong_exit_are_rejected() -> None:
    state = _State(
        {
            "stock_daily_flow:2026-08-26",
            "market_overview:2026-08-26",
        }
    )
    result = _run(state, sessions=("2026-08-26",))
    tampered = dict(result)
    tampered["exact_after_count"] = 1

    with pytest.raises(ValueError, match="hash differs"):
        repair.validate_task_result(tampered, 0)
    with pytest.raises(ValueError, match="COMPLETE"):
        repair.validate_task_result(result, 2)

    output = "provider noise\n" + repair._canonical_json(result) + "\n"
    assert repair.parse_result(output) == result
    assert repair.scheduler_output_status(output, return_code=0) == "success"
    with pytest.raises(ValueError, match="exactly one"):
        repair.parse_result(output + repair._canonical_json(result))


def test_retryable_precondition_failure_is_a_valid_failed_scheduler_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PROBIGA_SCHEDULER_BUILD_SHA", raising=False)
    monkeypatch.delenv("PROBIGA_BUILD_COMMIT_SHA", raising=False)
    result = repair._failure_result(
        datasets=("stock_daily_flow",),
        lookback_sessions=5,
        max_repairs_per_run=20,
        apply=True,
        build_sha=BUILD_SHA,
        started_at=datetime.now(SHANGHAI),
        error=RuntimeError("provider unavailable"),
    )

    assert result["remaining_count"] == 0
    assert result["retryable"] is True
    assert repair.validate_task_result(result, 2) == "blocked"
    assert repair.scheduler_output_status(
        repair._canonical_json(result), return_code=2
    ) == "failed"


def test_terminal_precondition_failure_is_strictly_validated_and_blocked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PROBIGA_SCHEDULER_BUILD_SHA", raising=False)
    monkeypatch.delenv("PROBIGA_BUILD_COMMIT_SHA", raising=False)
    result = repair._failure_result(
        datasets=("analysis_recommendations",),
        lookback_sessions=5,
        max_repairs_per_run=20,
        apply=False,
        build_sha="",
        started_at=datetime.now(SHANGHAI),
        error=repair.LinuxGapRepairBlocked(
            "executor ownership differs",
            retryable=False,
        ),
    )

    assert result["build_sha"] is None
    assert result["retryable"] is False
    assert repair.validate_task_result(result, 2) == "blocked"
    assert repair.scheduler_output_status(
        repair._canonical_json(result), return_code=2
    ) == "blocked"

    malformed = dict(result)
    malformed.pop("result_sha256")
    malformed["remaining_count"] = 1
    malformed = repair._signed(malformed)
    with pytest.raises(ValueError, match="precondition result contract differs"):
        repair.validate_task_result(malformed, 2)


def test_capability_policy_forbids_observation_time_historical_relabelling() -> None:
    assert repair.CAPABILITY_POLICY["stock_daily_flow"]["mode"] == "EXACT_HISTORICAL"
    assert repair.CAPABILITY_POLICY["sector_heat"]["mode"] == "EXACT_HISTORICAL"
    assert repair.CAPABILITY_POLICY["alist_daily"]["mode"] == "EXACT_HISTORICAL"
    assert repair.CAPABILITY_POLICY["analysis_recommendations"]["mode"] == (
        "CANONICAL_ANALYSIS_PUBLISHER_ONLY"
    )
    assert repair.CAPABILITY_POLICY["analysis_recommendations"]["safe"] is False
    for dataset in (
        "concept_current",
        "concept_minute",
        "hot_ths",
        "news",
        "finance",
        "dividend",
        "sim_signal_prepare",
    ):
        assert repair.CAPABILITY_POLICY[dataset]["safe"] is False


def test_native_minute_close_to_daily_flow_requires_exact_identity_and_accounting() -> None:
    rows = [
        {
            "stock_code": "000001",
            "trade_time": "2026-08-26 15:00:00",
            "main_net_inflow": Decimal("30"),
            "max_net_inflow": Decimal("10"),
            "lg_net_inflow": Decimal("20"),
            "mid_net_inflow": Decimal("-15"),
            "sm_net_inflow": Decimal("-15"),
            "data_source": "gj_qmt_transactioncount1m",
            "quality_status": "QMT_NATIVE_EXACT",
            "permission_status": "SUPPORTED",
        },
        {
            "stock_code": "000002",
            "trade_time": "2026-08-26 15:00:00",
            "main_net_inflow": Decimal("-12"),
            "max_net_inflow": Decimal("-7"),
            "lg_net_inflow": Decimal("-5"),
            "mid_net_inflow": Decimal("8"),
            "sm_net_inflow": Decimal("4"),
            "data_source": "gj_qmt_transactioncount1m",
            "quality_status": "QMT_NATIVE_EXACT",
            "permission_status": "SUPPORTED",
        },
    ]

    result = repair._daily_flow_rows_from_minute_close(
        rows,
        trade_date="2026-08-26",
        traded_codes=("000001", "000002"),
        etl_sync_at=NOW,
    )
    assert [row["stock_code"] for row in result] == ["000001", "000002"]
    assert {row["data_source"] for row in result} == {
        "gj_qmt_transactioncount1m_close"
    }

    bad = [dict(rows[0], main_net_inflow=999), rows[1]]
    with pytest.raises(repair.LinuxGapRepairBlocked, match="accounting differs"):
        repair._daily_flow_rows_from_minute_close(
            bad,
            trade_date="2026-08-26",
            traded_codes=("000001", "000002"),
            etl_sync_at=NOW,
        )

    with pytest.raises(repair.LinuxGapRepairBlocked, match="close set differs"):
        repair._daily_flow_rows_from_minute_close(
            rows[:1],
            trade_date="2026-08-26",
            traded_codes=("000001", "000002"),
            etl_sync_at=NOW,
        )

    unsupported = [dict(rows[0], permission_status="UNSUPPORTED"), rows[1]]
    with pytest.raises(repair.LinuxGapRepairBlocked, match="provenance"):
        repair._daily_flow_rows_from_minute_close(
            unsupported,
            trade_date="2026-08-26",
            traded_codes=("000001", "000002"),
            etl_sync_at=NOW,
        )


def test_executor_is_strictly_linux_provider_owned() -> None:
    repair.validate_executor(
        platform_name="posix",
        executor_role=repair.EXECUTOR_OWNER,
        task_type=repair.TASK_TYPE,
    )
    with pytest.raises(repair.LinuxGapRepairBlocked):
        repair.validate_executor(
            platform_name="nt",
            executor_role=repair.EXECUTOR_OWNER,
            task_type=repair.TASK_TYPE,
        )
    with pytest.raises(repair.LinuxGapRepairBlocked):
        repair.validate_executor(
            platform_name="posix",
            executor_role="qmt_windows_edge",
            task_type=repair.TASK_TYPE,
        )


def test_formal_task_is_linux_owned_long_running_and_retryable_all_day() -> None:
    task = dict(LINUX_PROVIDER_TASKS_BY_TYPE[repair.TASK_TYPE])

    assert task["script_path"] == "tools/repair_linux_recent_data_gaps.py"
    assert "--lookback-sessions 5" in task["script_args"]
    assert "--max-repairs-per-run 20" in task["script_args"]
    assert scheduler_runtime.scheduler_task_host_owner(task) == "linux_standalone"
    assert repair.TASK_TYPE in scheduler_runtime.CRITICAL_CRON_CATCHUP_TASK_TYPES
    assert (
        scheduler_runtime.CRITICAL_CRON_CATCHUP_WINDOWS_SECONDS[repair.TASK_TYPE]
        == 24 * 60 * 60
    )
    assert repair.TASK_TYPE in scheduler_runtime.LONG_RUNNING_TASK_TYPES
    assert scheduler_runtime._task_timeout_minutes(task) == 35
    assert repair.TASK_TYPE not in scheduler_runtime.NON_TRADING_DAY_SKIP_TYPES


def test_scheduler_replays_single_build_bound_receipt_and_postvalidates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _State(
        {
            "stock_daily_flow:2026-08-25",
            "market_overview:2026-08-25",
            "stock_daily_flow:2026-08-26",
            "market_overview:2026-08-26",
        }
    )
    result = _run(state)
    output = repair._canonical_json(result)
    task = dict(LINUX_PROVIDER_TASKS_BY_TYPE[repair.TASK_TYPE])
    started_at = datetime.fromisoformat(str(result["started_at"])).replace(
        tzinfo=None
    )
    finished_at = datetime.fromisoformat(str(result["finished_at"])).replace(
        tzinfo=None
    )
    monkeypatch.setenv("PROBIGA_BUILD_COMMIT_SHA", BUILD_SHA)

    assert scheduler_validation.scheduler_output_status(
        task,
        output,
        return_code=0,
    ) == "success"
    assert scheduler_validation.scheduler_output_status(
        task,
        output + "\n" + output,
        return_code=0,
    ) == "failed"

    monkeypatch.setattr(
        repair,
        "validate_persisted_result",
        lambda _engine, _payload, **_kwargs: {
            "sessions": ["2026-08-25", "2026-08-26"],
            "partition_count": 4,
        },
    )
    validation = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=object(),
        started_at=started_at,
        now=finished_at,
        output=output,
    )
    assert validation.checked is True
    assert validation.ok is True
    assert "partitions=4" in validation.message


def test_proof_ledger_is_atomic_hash_bound_and_detects_tampering(tmp_path) -> None:
    path = tmp_path / "repair-ledger.json"
    ledger = repair.ProofLedger(path)
    partition = repair.PartitionRef("2026-08-26", "concept_kline")
    proof = _proof(partition)

    assert ledger.load() == {}
    ledger.record(partition, proof, now=NOW)
    assert repair.ProofLedger(path).load() == {partition.partition_id: proof}

    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["entries"][partition.partition_id]["row_count"] = 2
    path.write_text(json.dumps(payload), encoding="utf-8")
    if repair.os.name != "nt":
        path.chmod(0o600)
    with pytest.raises(repair.LinuxGapRepairBlocked, match="hash/counters differ"):
        repair.ProofLedger(path).load()


def _authoritative_empty_alist_receipt(*, dataset: str = "daily") -> dict:
    daily = alist.ReportEvidence(
        report=alist.DAILY_REPORT,
        trade_date="2026-08-26",
        rows=(),
        declared_count=0,
        declared_pages=0,
        fetched_pages=1,
        authoritative_empty=True,
        response_hash="1" * 64,
    )
    details = tuple(
        alist.ReportEvidence(
            report=report,
            trade_date="2026-08-26",
            rows=(),
            declared_count=0,
            declared_pages=0,
            fetched_pages=1,
            authoritative_empty=True,
            response_hash=str(index) * 64,
        )
        for index, report in enumerate(alist.DETAIL_REPORTS, start=2)
    )
    rows: list[dict] = []
    return alist._signed(
        {
            "schema": alist.RESULT_SCHEMA,
            "status": "PASS",
            "dataset": dataset,
            "task_type": alist.TASK_TYPES[dataset],
            "executor_owner": alist.EXECUTOR_OWNER,
            "provider": alist.PROVIDER_ID,
            "trade_date": "2026-08-26",
            "build_sha": BUILD_SHA,
            "started_at": "2026-08-26T17:40:00+08:00",
            "finished_at": "2026-08-26T17:40:00+08:00",
            "collection": alist._source_receipt(
                daily_report=daily,
                daily_rows=rows,
                detail_reports=details if dataset == "info" else (),
                detail_rows=rows,
            ),
            "database": alist.database_proof(rows, dataset=dataset),
        }
    )


def _install_empty_alist_replay(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PROBIGA_BUILD_COMMIT_SHA", BUILD_SHA)
    monkeypatch.delenv("PROBIGA_SCHEDULER_BUILD_SHA", raising=False)
    monkeypatch.setattr(alist, "_git_head", lambda: BUILD_SHA)
    monkeypatch.setattr(alist, "validate_runtime_schema", lambda _engine: {})
    monkeypatch.setattr(alist, "_read_partition", lambda *_args, **_kwargs: [])


@pytest.mark.parametrize(
    ("partition_dataset", "receipt_dataset"),
    (("alist_daily", "daily"), ("alist_info", "info")),
)
def test_authoritative_empty_alist_receipt_converges_and_replays_from_ledger(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
    partition_dataset: str,
    receipt_dataset: str,
) -> None:
    _install_empty_alist_replay(monkeypatch)
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    partition = repair.PartitionRef("2026-08-26", partition_dataset)
    receipts = {
        name: _authoritative_empty_alist_receipt(dataset=name)
        for name in ("daily", "info")
    }
    receipt = receipts[receipt_dataset]
    assert alist.validate_task_result(receipt, 0) == "complete"
    ledger = repair.ProofLedger(tmp_path / "repair-ledger.json")
    inspector = repair.ProductionPartitionInspector(
        engine,
        engine,
        decision_time=NOW,
        expected_build_sha=BUILD_SHA,
        prior_proofs=ledger.load(),
    )
    publisher = repair.ProductionPartitionPublisher(
        engine,
        engine,
        object(),
        expected_build_sha=BUILD_SHA,
        now=NOW,
        alist_receipt_sink=inspector.record_alist_receipt,
    )
    monkeypatch.setattr(
        alist,
        "run_sync",
        lambda *_args, **kwargs: receipts[str(kwargs["dataset"])],
    )

    result = repair.repair_recent_partitions(
        expected_build_sha=BUILD_SHA,
        datasets=(partition_dataset,),
        lookback_sessions=1,
        max_repairs_per_run=2,
        apply=True,
        now=NOW,
        window=_window("2026-08-26"),
        inspect_partition=inspector,
        publish_partition=publisher,
        persist_repaired_proof=lambda item, proof: ledger.record(
            item, proof, now=NOW
        ),
    )

    assert result["status"] == "COMPLETE"
    assert result["repaired_count"] == (1 if receipt_dataset == "daily" else 2)
    stored = repair.ProofLedger(ledger.path).load()
    proof = stored[partition.partition_id]
    assert proof["authority"]["source_receipt_sha256"] == receipt["receipt_id"]
    assert proof["authority"]["authoritative_empty_receipt"] == receipt
    assert repair._validate_partition_proof(partition, proof) == proof

    replay = repair.ProductionPartitionInspector(
        engine,
        engine,
        decision_time=NOW,
        expected_build_sha=BUILD_SHA,
        prior_proofs=stored,
    )
    second = repair.repair_recent_partitions(
        expected_build_sha=BUILD_SHA,
        datasets=(partition_dataset,),
        lookback_sessions=1,
        max_repairs_per_run=2,
        apply=True,
        now=NOW,
        window=_window("2026-08-26"),
        inspect_partition=replay,
        publish_partition=lambda _partition: pytest.fail(
            "a persisted authoritative-empty receipt must avoid republishing"
        ),
    )
    assert second["status"] == "COMPLETE"
    assert second["candidate_before_count"] == 0


def test_empty_alist_receipt_uses_validation_time_after_slow_collection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_empty_alist_replay(monkeypatch)
    receipt = _authoritative_empty_alist_receipt()
    partition = repair.PartitionRef("2026-08-26", "alist_daily")
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    inspector = repair.ProductionPartitionInspector(
        engine,
        engine,
        decision_time=datetime(2026, 8, 26, 17, 30, tzinfo=SHANGHAI),
        expected_build_sha=BUILD_SHA,
        prior_proofs={},
    )
    inspector.record_alist_receipt(partition, receipt)

    proof = inspector(partition)

    assert proof["authority"]["source_receipt_sha256"] == receipt["receipt_id"]


@pytest.mark.parametrize("partition_dataset", ("alist_daily", "alist_info"))
def test_empty_alist_without_exact_receipt_remains_blocked(
    monkeypatch: pytest.MonkeyPatch,
    partition_dataset: str,
) -> None:
    _install_empty_alist_replay(monkeypatch)
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    inspector = repair.ProductionPartitionInspector(
        engine,
        engine,
        decision_time=NOW,
        expected_build_sha=BUILD_SHA,
        prior_proofs={},
    )
    with pytest.raises(repair.LinuxGapRepairBlocked, match="authoritative-empty"):
        inspector(repair.PartitionRef("2026-08-26", partition_dataset))


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("dataset", "info"),
        ("trade_date", "2026-08-25"),
        ("build_sha", "b" * 40),
        ("provider", "untrusted"),
    ),
)
def test_empty_alist_rejects_mismatched_signed_receipt(
    monkeypatch: pytest.MonkeyPatch,
    field: str,
    value: str,
) -> None:
    _install_empty_alist_replay(monkeypatch)
    receipt = _authoritative_empty_alist_receipt()
    receipt.pop("receipt_id")
    receipt[field] = value
    if field == "dataset":
        receipt["task_type"] = alist.TASK_TYPES[value]
        receipt["collection"] = _authoritative_empty_alist_receipt(
            dataset=value
        )["collection"]
        receipt["database"] = alist.database_proof([], dataset=value)
    receipt = alist._signed(receipt)
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    partition = repair.PartitionRef("2026-08-26", "alist_daily")
    inspector = repair.ProductionPartitionInspector(
        engine,
        engine,
        decision_time=NOW,
        expected_build_sha=BUILD_SHA,
        prior_proofs={},
    )
    inspector.record_alist_receipt(partition, receipt)
    with pytest.raises(repair.LinuxGapRepairBlocked, match="authoritative-empty"):
        inspector(partition)


def test_nonempty_alist_proof_hashes_its_complete_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    monkeypatch.setattr(alist, "_read_partition", lambda *_args, **_kwargs: [{}])
    database_proof = {
        "row_count": 1,
        "row_hash": "6" * 64,
        "code_count": 1,
        "code_set_hash": "7" * 64,
        "authoritative_empty": False,
    }
    monkeypatch.setattr(
        alist,
        "partition_proof",
        lambda *_args, **_kwargs: dict(database_proof),
    )
    partition = repair.PartitionRef("2026-08-26", "alist_daily")
    inspector = repair.ProductionPartitionInspector(
        engine,
        engine,
        decision_time=NOW,
        expected_build_sha=BUILD_SHA,
    )
    proof = inspector(partition)
    assert proof["authority"]["database_proof"] == database_proof
    assert proof["authority_sha256"] == repair._digest(proof["authority"])
    assert repair._validate_partition_proof(partition, proof) == proof


def test_complete_receipt_is_replayed_against_persisted_partition_hashes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _State(
        {
            "stock_daily_flow:2026-08-25",
            "market_overview:2026-08-25",
            "stock_daily_flow:2026-08-26",
            "market_overview:2026-08-26",
        }
    )
    result = _run(state)
    checked_at = datetime.fromisoformat(str(result["finished_at"]))
    monkeypatch.delenv("PROBIGA_SCHEDULER_BUILD_SHA", raising=False)
    monkeypatch.delenv("PROBIGA_BUILD_COMMIT_SHA", raising=False)

    proof = repair.validate_persisted_result(
        object(),
        result,
        now=checked_at,
        window_loader=lambda _engine, **_kwargs: _window(
            "2026-08-25", "2026-08-26"
        ),
        inspect_partition=state.inspect,
    )

    assert proof["status"] == "COMPLETE"
    assert proof["partition_count"] == 4
    assert proof["exact_partition_root_sha256"] == result[
        "exact_partition_root_sha256"
    ]

    state.exact.remove("market_overview:2026-08-26")
    with pytest.raises(
        repair.LinuxGapRepairBlocked,
        match="persisted window differs",
    ):
        repair.validate_persisted_result(
            object(),
            result,
            now=checked_at,
            window_loader=lambda _engine, **_kwargs: _window(
                "2026-08-25", "2026-08-26"
            ),
            inspect_partition=state.inspect,
        )


def test_trading_v3_publisher_is_always_replay_only(monkeypatch: pytest.MonkeyPatch) -> None:
    observed: dict[str, object] = {}

    def fake_run(_engine, **kwargs):
        observed.update(kwargs)
        return {
            "schema": "probiga.trading-v3-decision-result.v1",
            "status": "ok",
            "run_status": "COMPLETED",
            "actionable_status": "REPLAY_ONLY",
            "paper_order_count": 0,
            "real_trading_enabled": False,
        }

    import server.trading_v3.decision_worker as worker

    monkeypatch.setattr(worker, "run_daily_decision_v3", fake_run)
    publisher = repair.ProductionPartitionPublisher(
        object(),
        object(),
        object(),
        expected_build_sha=BUILD_SHA,
        now=NOW,
    )
    result = publisher(repair.PartitionRef("2026-08-26", "trading_v3_replay"))

    assert observed["execution_enabled"] is False
    assert observed["as_of"].isoformat() == "2026-08-26"
    assert result["automatic_order_submission"] is False
    assert len(result["source_receipt_sha256"]) == 64


def _historical_flow_fixture(monkeypatch, tmp_path, *, rows=(), missing_bars=False):
    from tools import backfill_screener_history_inputs as backfill
    from tools import crawl_realtime_batch as flow
    from server.common import batch_db, minute_data
    import pandas as pd

    engine = create_engine("sqlite:///:memory:")

    # Execute the production writer against a real transactional DB while
    # translating only MySQL's upsert syntax, not its filtering or readback.
    @event.listens_for(engine, "before_cursor_execute", retval=True)
    def sqlite_upsert(_connection, _cursor, statement, parameters, _context, _many):
        if "ON DUPLICATE KEY UPDATE" in statement:
            statement = statement.replace(
                "ON DUPLICATE KEY UPDATE", "ON CONFLICT(stock_code,trade_date) DO UPDATE SET",
            )
            statement = re.sub(r"VALUES\((\w+)\)", r"excluded.\1", statement)
        def bind(row):
            return tuple(value.to_pydatetime() if isinstance(value, pd.Timestamp) else value for value in row)
        parameters = [bind(row) for row in parameters] if _many else bind(parameters)
        return statement, parameters

    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INTEGER)"))
        connection.execute(text("INSERT INTO si_trade_calendar VALUES ('2026-09-03', 1)"))
        connection.execute(text("""CREATE TABLE sm_stock_kline (
            stock_code TEXT, trade_date TEXT, k_type INTEGER,
            adjust_type INTEGER, volume REAL, amount REAL
        )"""))
        if not missing_bars:
            for code in ("000001", "600000", "920001"):
                connection.execute(text("INSERT INTO sm_stock_kline VALUES (:code, '2026-09-03', 1, 0, 100, 1000)"), {"code": code})
        connection.execute(text("""CREATE TABLE sm_stock_capital_flow_daily (
            stock_code TEXT, trade_date TEXT, main_net_inflow REAL,
            max_net_inflow REAL, lg_net_inflow REAL, mid_net_inflow REAL,
            sm_net_inflow REAL, data_source TEXT, etl_sync_at TIMESTAMP,
            PRIMARY KEY(stock_code,trade_date)
        )"""))
        for row in rows:
            connection.execute(text("""INSERT INTO sm_stock_capital_flow_daily
                (stock_code,trade_date,main_net_inflow,max_net_inflow,lg_net_inflow,
                 mid_net_inflow,sm_net_inflow,data_source)
                VALUES (:stock_code,:trade_date,:main_net_inflow,:max_net_inflow,
                        :lg_net_inflow,:mid_net_inflow,:sm_net_inflow,:data_source)
            """), row)
    universe = DailyStockUniverse(
        target_date="2026-09-03", catalog_batch_id="catalog", catalog_manifest_hash="1" * 64,
        catalog_member_set_hash="2" * 64, expected_codes=("000001", "600000", "920001"),
        expected_code_set_hash="3" * 64,
    )
    monkeypatch.setattr(repair, "load_daily_stock_universe", lambda *_args, **_kwargs: universe)

    @contextmanager
    def local_lock(locked_engine, *_args, **_kwargs):
        with locked_engine.connect() as connection:
            yield connection

    monkeypatch.setattr(backfill, "mysql_named_lock", local_lock)
    monkeypatch.setattr(flow, "mysql_named_lock", local_lock)
    monkeypatch.setattr(flow, "get_minute_engine", lambda: engine)
    monkeypatch.setattr(minute_data, "get_minute_engine", lambda: engine)
    monkeypatch.setattr(batch_db, "get_kline_engine", lambda: engine)
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_args: "2026-09-03")
    def unavailable(*_args, **_kwargs):
        raise RuntimeError("dated provider unavailable")
    monkeypatch.setattr(flow, "_fetch_missing_flow_rows", unavailable)
    monkeypatch.setattr(repair, "publish_daily_flow_from_exact_minute", lambda *_args, **_kwargs: pytest.fail("must not replace Eastmoney with QMT minute semantics"))
    publisher = repair.ProductionPartitionPublisher(
        engine, engine, engine, expected_build_sha=BUILD_SHA,
        now=datetime(2026, 9, 5, 12, tzinfo=SHANGHAI), flow_evidence_root=tmp_path,
    )
    return engine, publisher, backfill


def _historical_flow_row(code="000001", *, day="2026-09-03", source="push2hist"):
    return {
        "stock_code": code, "trade_date": day,
        "main_net_inflow": 30, "max_net_inflow": 10, "lg_net_inflow": 20,
        "mid_net_inflow": -15, "sm_net_inflow": -15, "data_source": source,
    }


def _read_historical_flow(engine):
    with engine.connect() as connection:
        return repair._daily_flow_database_rows(connection, "2026-09-03")


def test_scheduled_repair_uses_dated_collector_and_preserves_complete_rows(monkeypatch, tmp_path):
    from tools import crawl_realtime_batch as flow
    import pandas as pd
    good = _historical_flow_row(source="east_push2delay")
    engine, publisher, backfill = _historical_flow_fixture(monkeypatch, tmp_path, rows=[good])
    requested = []
    def fetch(codes, *, trade_date):
        requested.append((set(codes), trade_date))
        return pd.DataFrame([_historical_flow_row(code, day=trade_date, source="east_push2delay") for code in codes])
    monkeypatch.setattr(flow, "_fetch_missing_flow_rows", fetch)
    monkeypatch.setattr(backfill, "backfill_flow", lambda *_args, **_kwargs: pytest.fail("unmanaged writer must not run"))
    partition = repair.PartitionRef("2026-09-03", "stock_daily_flow")
    receipt = publisher(partition)
    assert receipt["source_status"] == "PASS"
    assert receipt["reused_existing"] is False
    assert requested == [({"600000", "920001"}, "2026-09-03")]
    assert _read_historical_flow(engine)[0] == good
    assert len(_read_historical_flow(engine)) == 3
    assert publisher(partition)["reused_existing"] is True
    assert len(requested) == 1


def test_scheduled_repair_keeps_provider_failure_without_unmanaged_fallback(monkeypatch, tmp_path):
    engine, publisher, backfill = _historical_flow_fixture(monkeypatch, tmp_path)
    monkeypatch.setattr(backfill, "_fetch_flow_code", lambda *_args: pytest.fail("unmanaged provider must not run"))
    monkeypatch.setattr(backfill, "backfill_flow", lambda *_args, **_kwargs: pytest.fail("unmanaged writer must not run"))
    with pytest.raises(repair.LinuxGapRepairBlocked, match="exact historical"):
        publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert _read_historical_flow(engine) == []
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("source", ["east_push2delay", "push2hist", "baidu"])
def test_complete_historical_flow_reuses_without_network_and_keeps_beijing_rows(monkeypatch, tmp_path, source):
    rows = [_historical_flow_row(code, source=source) for code in ("000001", "600000", "920001")]
    engine, publisher, backfill = _historical_flow_fixture(monkeypatch, tmp_path, rows=rows)
    monkeypatch.setattr(backfill, "_fetch_flow_code", lambda *_args: pytest.fail("complete partition must remain offline"))
    receipt = publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert receipt["reused_existing"] is True
    assert len(_read_historical_flow(engine)) == 3
    assert list(tmp_path.iterdir()) == []


def _split_historical_flow_fixture(monkeypatch, tmp_path, *, rows):
    from tools import crawl_realtime_batch as flow
    from server.common import batch_db, minute_data
    primary, _publisher, _backfill = _historical_flow_fixture(monkeypatch, tmp_path, rows=rows)
    history, minute = create_engine("sqlite://"), create_engine("sqlite://")
    for table, target in (("sm_stock_kline", history), ("sm_stock_capital_flow_daily", minute)):
        with primary.connect() as source:
            ddl = source.execute(text("SELECT sql FROM sqlite_master WHERE name=:name"), {"name": table}).scalar_one()
            records = source.execute(text(f"SELECT * FROM {table}")).mappings().all()
        with target.begin() as connection:
            connection.execute(text(ddl))
            for record in records:
                columns = list(record)
                connection.execute(text(f"INSERT INTO {table} ({','.join(columns)}) VALUES ({','.join(':'+column for column in columns)})"), dict(record))
        with primary.begin() as connection:
            connection.execute(text(f"DROP TABLE {table}"))
    publisher = repair.ProductionPartitionPublisher(
        primary, history, minute, expected_build_sha=BUILD_SHA,
        now=datetime(2026, 9, 5, 12, tzinfo=SHANGHAI), flow_evidence_root=tmp_path,
    )
    monkeypatch.setattr(flow, "get_minute_engine", lambda: minute)
    monkeypatch.setattr(minute_data, "get_minute_engine", lambda: minute)
    monkeypatch.setattr(batch_db, "get_kline_engine", lambda: history)
    inspector = repair.ProductionPartitionInspector(
        primary, history, minute_engine=minute, expected_build_sha=BUILD_SHA,
        decision_time=publisher.now,
    )
    return primary, history, minute, publisher, inspector


@pytest.mark.parametrize("beijing_day", [None, "2026-09-04", "2026-09-03"])
def test_daily_flow_repair_requires_beijing_on_exact_target_in_real_split_databases(monkeypatch, tmp_path, beijing_day):
    rows = [_historical_flow_row(code) for code in ("000001", "600000")]
    if beijing_day:
        rows.append(_historical_flow_row("920001", day=beijing_day))
    primary, history, minute, publisher, inspector = _split_historical_flow_fixture(monkeypatch, tmp_path, rows=rows)
    partition = repair.PartitionRef("2026-09-03", "stock_daily_flow")
    try:
        if beijing_day == "2026-09-03":
            proof = inspector(partition)
            assert proof["row_count"] == proof["authority"]["traded_code_count"] == 3
            assert proof["authority"]["traded_code_set_hash"] == repair._code_set_hash(("000001", "600000", "920001"))
            assert "provider_supported_prefixes" not in proof["authority"]
            result = publisher(partition)
            assert result["reused_existing"] is True
            assert result["source_receipt_sha256"] == repair._digest(proof)
        else:
            with pytest.raises(repair.LinuxGapRepairBlocked, match="target-date traded universe"):
                inspector(partition)
            with pytest.raises(repair.LinuxGapRepairBlocked, match="exact historical"):
                publisher(partition)
        with minute.connect() as connection:
            assert connection.execute(text("SELECT COUNT(*) FROM sm_stock_capital_flow_daily")).scalar_one() == len(rows)
        # Neither a newer day nor a source row can change the historical target.
        with primary.connect() as connection:
            assert connection.execute(text("SELECT COUNT(*) FROM sqlite_master WHERE name IN ('sm_stock_kline','sm_stock_capital_flow_daily')")).scalar_one() == 0
    finally:
        for engine in (primary, history, minute):
            engine.dispose()


def test_legacy_sh_sz_only_flow_ledger_cannot_authorize_current_complete_replay(monkeypatch, tmp_path):
    rows = [_historical_flow_row(code) for code in ("000001", "600000")]
    primary, history, minute, publisher, inspector = _split_historical_flow_fixture(monkeypatch, tmp_path, rows=rows)
    partition = repair.PartitionRef("2026-09-03", "stock_daily_flow")
    window = _window(partition.trade_date)
    columns = tuple(rows[0])
    old_authority = {
        **inspector._daily_authority(inspector._daily(partition.trade_date)),
        "provider_supported_traded_code_count": 2,
        "provider_supported_traded_code_set_hash": repair._code_set_hash(("000001", "600000")),
        "provider_supported_prefixes": ["00", "30", "60", "68"],
        "excluded_beijing_traded_code_count": 1,
    }
    old_proof = repair._proof(partition, rows, columns=columns, authority=old_authority)
    ledger = repair.ProofLedger(tmp_path / "legacy-proof.json")
    ledger.record(partition, old_proof, now=publisher.now)
    original_ledger = ledger.path.read_bytes()
    old_result = repair.repair_recent_partitions(
        expected_build_sha=BUILD_SHA, datasets=("stock_daily_flow",), lookback_sessions=1,
        max_repairs_per_run=1, apply=True, now=publisher.now, window=window,
        inspect_partition=lambda _partition: old_proof,
        publish_partition=lambda _partition: pytest.fail("existing proof needs no publication"),
    )
    assert repair.validate_task_result(old_result, 0) == "complete"
    try:
        with pytest.raises(repair.LinuxGapRepairBlocked, match="persisted window differs"):
            repair.validate_persisted_result(
                primary, old_result, history_engine=history, minute_engine=minute,
                now=repair._parse_timestamp(old_result["finished_at"], field="finished_at"),
                state_file=ledger.path,
                window_loader=lambda *_args, **_kwargs: window,
            )
        result = repair.repair_recent_partitions(
            expected_build_sha=BUILD_SHA, datasets=("stock_daily_flow",), lookback_sessions=1,
            max_repairs_per_run=1, apply=True, now=publisher.now, window=window,
            inspect_partition=inspector, publish_partition=publisher,
        )
        assert result["remaining_partition_ids"] == [partition.partition_id]
        assert result["exact_after_count"] == 0
        assert ledger.path.read_bytes() == original_ledger
    finally:
        for engine in (primary, history, minute):
            engine.dispose()


def test_partial_other_provider_waits_for_exact_eastmoney_without_mixing(monkeypatch, tmp_path):
    rows = [_historical_flow_row(source="baidu")]
    engine, publisher, backfill = _historical_flow_fixture(monkeypatch, tmp_path, rows=rows)
    monkeypatch.setattr(backfill, "_fetch_flow_code", lambda *_args: pytest.fail("provider selection requires explicit policy"))
    with pytest.raises(repair.LinuxGapRepairBlocked, match="exact historical"):
        publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert _read_historical_flow(engine) == rows


def test_unknown_historical_flow_source_stays_unchanged_when_provider_fails(monkeypatch, tmp_path):
    rows = [
        _historical_flow_row(code, source="unknown")
        for code in ("000001", "600000", "920001")
    ]
    engine, publisher, backfill = _historical_flow_fixture(
        monkeypatch, tmp_path, rows=rows
    )
    monkeypatch.setattr(
        backfill,
        "_fetch_flow_code",
        lambda *_args: pytest.fail("unknown persisted source must remain offline"),
    )
    with pytest.raises(repair.LinuxGapRepairBlocked, match="exact historical"):
        publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert _read_historical_flow(engine) == rows


def test_unknown_historical_source_recaptures_only_invalid_identity(monkeypatch, tmp_path):
    from tools import crawl_realtime_batch as flow
    import pandas as pd

    rows = [
        _historical_flow_row("000001", source="east_batch"),
        _historical_flow_row("600000", source="baidu"),
        _historical_flow_row("920001", source="sina_l1"),
    ]
    engine, publisher, _ = _historical_flow_fixture(monkeypatch, tmp_path, rows=rows)
    requested = []

    def fetch(codes, *, trade_date):
        requested.append((set(codes), trade_date))
        return pd.DataFrame([_historical_flow_row("000001", day=trade_date, source="sina_l1")])

    monkeypatch.setattr(flow, "_fetch_missing_flow_rows", fetch)
    partition = repair.PartitionRef("2026-09-03", "stock_daily_flow")
    result = publisher(partition)
    assert result["source_status"] == "PASS"
    assert result["reused_existing"] is False
    assert requested == [({"000001"}, "2026-09-03")]
    assert _read_historical_flow(engine) == [
        _historical_flow_row("000001", source="sina_l1"), *rows[1:],
    ]
    assert publisher(partition)["reused_existing"] is True
    assert len(requested) == 1


@pytest.mark.parametrize("failure", ["unknown_source", "wrong_date", "false_success"])
def test_unknown_flow_repair_requires_fresh_validated_observation(monkeypatch, tmp_path, failure):
    from tools import crawl_realtime_batch as flow
    import pandas as pd

    rows = [
        _historical_flow_row("000001", source="east_batch"),
        _historical_flow_row("600000", source="baidu"),
        _historical_flow_row("920001", source="sina_l1"),
    ]
    engine, publisher, _ = _historical_flow_fixture(monkeypatch, tmp_path, rows=rows)
    if failure == "false_success":
        def false_success(*_args, execution_evidence, **_kwargs):
            execution_evidence.update(partition_verified=True, rows_written=1)
            return 3
        monkeypatch.setattr(flow, "refresh_flow", false_success)
    else:
        replacement = _historical_flow_row(
            "000001", source="east_batch" if failure == "unknown_source" else "sina_l1",
            day="2026-09-04" if failure == "wrong_date" else "2026-09-03",
        )
        monkeypatch.setattr(flow, "_fetch_missing_flow_rows", lambda *_args, **_kwargs: pd.DataFrame([replacement]))
    with pytest.raises(repair.LinuxGapRepairBlocked):
        publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert _read_historical_flow(engine) == rows


def test_east_push2delay_bucket_mismatch_remains_blocked(monkeypatch, tmp_path):
    rows = [
        _historical_flow_row(code, source="east_push2delay")
        for code in ("000001", "600000", "920001")
    ]
    rows[0]["main_net_inflow"] = 2_000_000
    engine, publisher, backfill = _historical_flow_fixture(
        monkeypatch, tmp_path, rows=rows
    )
    monkeypatch.setattr(
        backfill,
        "_fetch_flow_code",
        lambda *_args: pytest.fail("invalid persisted buckets must remain offline"),
    )
    with pytest.raises(repair.LinuxGapRepairBlocked, match="exact historical"):
        publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert _read_historical_flow(engine) == rows


def test_mixed_historical_flow_preserves_source_per_stock_date(monkeypatch, tmp_path):
    rows = [
        _historical_flow_row("000001", source="east_push2delay"),
        _historical_flow_row("600000", source="baidu"),
        _historical_flow_row("920001", source="east_push2delay"),
    ]
    engine, publisher, backfill = _historical_flow_fixture(
        monkeypatch, tmp_path, rows=rows
    )
    monkeypatch.setattr(
        backfill,
        "_fetch_flow_code",
        lambda *_args: pytest.fail("mixed persisted sources must remain offline"),
    )
    receipt = publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert receipt["reused_existing"] is True
    assert _read_historical_flow(engine) == rows


@pytest.mark.parametrize("source", ["east", "east_min_close", "baidu"])
def test_alternate_backfill_only_inserts_missing_rows_and_preserves_original_sources(monkeypatch, tmp_path, source):
    from tools import crawl_realtime_batch as flow
    import pandas as pd
    good = _historical_flow_row(source=source)
    engine, publisher, _ = _historical_flow_fixture(monkeypatch, tmp_path, rows=[good])
    requested = []
    def alternate(codes, *, trade_date):
        requested.append(set(codes))
        return pd.DataFrame([_historical_flow_row(code, day=trade_date, source="sina_l1") for code in sorted(codes)])
    monkeypatch.setattr(flow, "_fetch_missing_flow_rows", alternate)
    receipt = publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert receipt["source_status"] == "PASS"
    assert requested == [{"600000", "920001"}]
    assert _read_historical_flow(engine)[0] == good
    assert {r["data_source"] for r in _read_historical_flow(engine)} == {source, "sina_l1"}
    assert publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))["reused_existing"] is True
    assert len(requested) == 1


def test_historical_b_shares_do_not_block_or_get_deleted_by_a_share_repair(monkeypatch, tmp_path):
    from tools import crawl_realtime_batch as flow
    import pandas as pd
    old = [_historical_flow_row("000001"), _historical_flow_row("200011", source="east")]
    engine, publisher, _ = _historical_flow_fixture(monkeypatch, tmp_path, rows=old)
    def alternate(codes, *, trade_date):
        assert codes == {"600000", "920001"}
        return pd.DataFrame([_historical_flow_row(code, day=trade_date, source="sina_l1") for code in sorted(codes)])
    monkeypatch.setattr(flow, "_fetch_missing_flow_rows", alternate)
    assert publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))["source_status"] == "PASS"
    stored = {row["stock_code"]: row for row in _read_historical_flow(engine)}
    assert len(stored) == 4
    assert all(stored[row["stock_code"]] == row for row in old)


def test_known_bad_main_bucket_is_refetched_without_touching_valid_neighbors(monkeypatch, tmp_path):
    from tools import crawl_realtime_batch as flow
    import pandas as pd
    rows = [_historical_flow_row(code, source="east") for code in ("000001", "600000", "920001")]
    rows[1]["main_net_inflow"] = 2_000_000
    engine, publisher, _ = _historical_flow_fixture(monkeypatch, tmp_path, rows=rows)
    def alternate(codes, *, trade_date):
        assert codes == {"600000"}
        return pd.DataFrame([_historical_flow_row("600000", day=trade_date, source="sina_l1")])
    monkeypatch.setattr(flow, "_fetch_missing_flow_rows", alternate)
    assert publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))["source_status"] == "PASS"
    stored = _read_historical_flow(engine)
    assert stored[0] == rows[0] and stored[2] == rows[2]
    assert stored[1]["main_net_inflow"] == 30 and stored[1]["data_source"] == "sina_l1"


def test_new_bad_main_bucket_never_reaches_database(monkeypatch, tmp_path):
    from tools import crawl_realtime_batch as flow
    import pandas as pd
    good = _historical_flow_row("000001", source="east")
    engine, publisher, _ = _historical_flow_fixture(monkeypatch, tmp_path, rows=[good])
    def alternate(codes, *, trade_date):
        rows = [_historical_flow_row(code, day=trade_date, source="east") for code in sorted(codes)]
        rows[0]["main_net_inflow"] = 93_417_016
        rows[0]["max_net_inflow"] = -92_396_276
        rows[0]["lg_net_inflow"] = -1_020_736
        return pd.DataFrame(rows)
    monkeypatch.setattr(flow, "_fetch_missing_flow_rows", alternate)
    with pytest.raises(repair.LinuxGapRepairBlocked, match="exact historical"):
        publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert _read_historical_flow(engine) == [good]


def test_native_eastmoney_hosts_preserve_nonzero_bucket_totals(monkeypatch, tmp_path):
    rows = [_historical_flow_row(code, source=source) for code, source in (
        ("000001", "east_push2delay"), ("600000", "push2hist"), ("920001", "push2his")
    )]
    # Observed native Beijing history: the main bucket still equals the large
    # and superlarge buckets, but all reported net buckets can be negative.
    rows[-1].update(main_net_inflow=-7575265, lg_net_inflow=-6059684,
                    max_net_inflow=-1515581, mid_net_inflow=-5939504,
                    sm_net_inflow=-1673435)
    engine, publisher, _backfill = _historical_flow_fixture(monkeypatch, tmp_path, rows=rows)
    receipt = publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert receipt["reused_existing"] is True
    assert _read_historical_flow(engine) == rows


@pytest.mark.parametrize("wrong_date", [False, True])
def test_provider_failure_or_wrong_date_never_overwrites_good_rows(monkeypatch, tmp_path, wrong_date):
    rows = [_historical_flow_row()]
    engine, publisher, backfill = _historical_flow_fixture(monkeypatch, tmp_path, rows=rows)
    monkeypatch.setattr(backfill, "_fetch_flow_code", lambda code, dates: (
        code, ([_historical_flow_row(code, day="2026-09-04")] if wrong_date else []), "push2delay",
    ))
    with pytest.raises(repair.LinuxGapRepairBlocked):
        publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert _read_historical_flow(engine) == rows
    with engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM sm_stock_capital_flow_daily")).scalar() == 1


def test_missing_canonical_daily_universe_cannot_produce_zero_row_success(monkeypatch, tmp_path):
    engine, publisher, backfill = _historical_flow_fixture(monkeypatch, tmp_path, missing_bars=True)
    monkeypatch.setattr(backfill, "_fetch_flow_code", lambda *_args: pytest.fail("no independent daily prerequisite"))
    with pytest.raises(RuntimeError, match="DATA_BLOCKED"):
        publisher(repair.PartitionRef("2026-09-03", "stock_daily_flow"))
    assert _read_historical_flow(engine) == []


def test_failure_reason_is_readable_without_exposing_driver_text(capsys):
    cause = RuntimeError("DATA_BLOCKED: target-date daily K-line set differs: expected=5")
    blocked = repair.LinuxGapRepairBlocked("DATA_BLOCKED: wrapped")
    blocked.__cause__ = cause
    failure = repair._inspection_failure(blocked)
    repair._inspection_failure(ConnectionError("mysql://user:secret@db/x refused"))
    err = capsys.readouterr().err
    assert "DATA_BLOCKED: wrapped <- DATA_BLOCKED: target-date daily K-line set differs" in err
    assert "gap-error: ConnectionError" in err and "secret" not in err
    assert set(failure) == {"error_type", "error_sha256", "retryable"}
