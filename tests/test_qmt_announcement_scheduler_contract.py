from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

import integrations.qmt.runtime as qmt_runtime
import tools.env_config as env_config
import tools.sync_qmt_announcement_pit as announcement_tool
from server.common import daily_delivery_control
from tools.check_strategy_governance_health import (
    _qmt_announcement_scheduler_checks,
)

from server.api.scheduler_runtime import (
    WINDOWS_QMT_BRIDGE_TASK_TYPES,
    _announcement_recovery_target,
    _attach_release_catchup_history,
    _should_skip_task_for_host,
    _task_argument_row,
    evaluate_strategy_pipeline_dependencies,
)
from server.common.scheduler_args import build_scheduler_task_args
from server.common.scheduler_validation import (
    scheduler_output_status,
    validate_scheduler_task_result,
)
from server.common.qmt_announcement_pit import (
    ANNOUNCEMENT_FALLBACK_REASON_CODES as CORE_FALLBACK_REASON_CODES,
    QMT_ANNOUNCEMENT_TASK_SCHEMA,
    validate_task_result,
)
from tools.ensure_quality_gate import TASKS
from tools.add_qmt_announcement_task import (
    _require_unique_operation_tasks,
    _require_unique_task,
    _restore_snapshot,
    _verify_snapshot,
    _write_snapshot,
    install,
)
from tools.qmt_announcement_task_contract import (
    ANALYSIS_FAST_CRON,
    ANALYSIS_UPPER_EVIDENCE_CRON,
    MIN_ANALYSIS_GOVERNANCE_GAP_MINUTES,
    PREMARKET_ANNOUNCEMENT_TASK,
    PREMARKET_ANNOUNCEMENT_TASK_TYPE,
    QMT_ANNOUNCEMENT_CHECKPOINT_DIR,
    QMT_ANNOUNCEMENT_FALLBACK_EGRESS_CONTRACT,
    QMT_ANNOUNCEMENT_FALLBACK_PROVIDER,
    QMT_ANNOUNCEMENT_FALLBACK_REASON_CODES,
    QMT_ANNOUNCEMENT_FALLBACK_SOURCE,
    QMT_ANNOUNCEMENT_PRIMARY_SOURCE,
    STRATEGY_GOVERNANCE_CRON,
    TASK,
    validate_pipeline_order,
)
from tools.qmt_operations_task_contract import TASKS as QMT_OPERATIONS_TASKS
from tools.sync_qmt_announcement_pit import (
    BigQmtAnnouncementAdapter,
    _announcement_capture_options,
    _announcement_data_adapter,
    _checkpoint_root,
)
from tools.strategy_governance_task_contract import TASK as GOVERNANCE_TASK


def _result(status="COMPLETE"):
    complete = status == "COMPLETE"
    return {
        "schema": QMT_ANNOUNCEMENT_TASK_SCHEMA,
        "status": status,
        "reason_code": (
            "QMT_ANNOUNCEMENT_FULL_MARKET_COMPLETE"
            if complete else "QMT_ANNOUNCEMENT_NO_PERMISSION_OR_QUERY_FAILED"
        ),
        "detail": "",
        "batch_id": "qmt-ann-20260825T182000-contract" if complete else "",
        "batch_root_hash": "a" * 64 if complete else "",
        "catalog_batch_id": "catalog",
        "catalog_manifest_hash": "b" * 64,
        "catalog_member_set_hash": "c" * 64,
        "stock_count": 5500 if complete else 0,
        "coverage_count": 5500 if complete else 0,
        "event_count": 100,
        "empty_stock_count": 5400,
        "fact_cutoff_at": "2026-08-25T18:20:00.000000",
        "decision_at": "2026-08-25T18:25:00.000000",
        "received_at": "2026-08-25T18:25:00.000000",
        "capture_seconds": 300,
        "window_start": "2026-07-26",
        "window_end": "2026-08-25",
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }


def _dependency(task_type, at, status="success"):
    return {
        "task_type": task_type,
        "enabled": 1,
        "last_triggered_at": at,
        "last_run_status": status,
    }


def test_premarket_announcement_scheduler_uses_one_signed_parent_across_holiday(
    monkeypatch, tmp_path, capsys,
):
    engine = create_engine(f"sqlite:///{tmp_path / 'premarket.db'}")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INTEGER)"
        ))
        connection.execute(text(
            "INSERT INTO si_trade_calendar VALUES "
            "('2026-09-30',1),('2026-10-01',0),('2026-10-08',1)"
        ))
        connection.execute(text(
            "CREATE TABLE st_scheduled_task_history (run_uid TEXT, task_id INTEGER, "
            "task_type TEXT, run_at TEXT, build_sha TEXT, host_name TEXT, "
            "status TEXT, trigger_source TEXT)"
        ))
        connection.execute(text(
            "INSERT INTO st_scheduled_task_history VALUES "
            "(:uid, 128, :task, '2026-10-08 07:00:03', :build, :host, 'running', 'scheduled')"
        ), {
            "uid": "a" * 32, "build": "b" * 40, "task": PREMARKET_ANNOUNCEMENT_TASK_TYPE,
            "host": announcement_tool.gethostname()[:128],
        })

    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            value = cls(2026, 10, 8, 7, 41)
            return value.replace(tzinfo=tz)

    for key, value in {
        "HISTORY_RUN_UID": "a" * 32,
        "BUILD_SHA": "b" * 40,
        "TASK_ID": "128",
        "TASK_TYPE": PREMARKET_ANNOUNCEMENT_TASK_TYPE,
        "EXECUTOR_ROLE": "qmt_windows_edge",
    }.items():
        monkeypatch.setenv(f"PROBIGA_SCHEDULER_{key}", value)
    monkeypatch.setattr(announcement_tool, "datetime", FixedClock)
    monkeypatch.setattr(env_config, "load_project_env", lambda: None)
    monkeypatch.setattr(env_config, "create_tool_engine", lambda **_kwargs: engine)
    monkeypatch.setattr(announcement_tool, "_checkpoint_root", lambda _path: tmp_path)
    monkeypatch.setattr(
        announcement_tool, "runtime_contract_build_sha",
        lambda *, expected_build_sha: "c" * 40,
    )
    reason = "QMT_ANNOUNCEMENT_API_UNAVAILABLE"
    parent = {
        "batch_id": "cninfo-ann-signed-first", "batch_root_hash": "d" * 64,
        "source": "cninfo.announcement", "fallback_reason": reason,
        "window_start": "2026-08-31", "window_end": "2026-09-30",
        "received_at": "2026-09-30T21:00:00", "fact_cutoff_at": "2026-09-30T18:20:00",
    }
    parent_calls = []

    def load_parent(_engine, *, trade_date, release_id):
        parent_calls.append((trade_date, release_id))
        return parent

    monkeypatch.setattr(daily_delivery_control, "load_frozen_initial_announcement_parent", load_parent)
    monkeypatch.setattr(
        announcement_tool, "_announcement_data_adapter",
        lambda _mode: pytest.fail("signed CNINFO lineage must avoid a second native capture"),
    )
    adapter = type("Fallback", (), {
        "source": "cninfo.announcement", "force_fresh_capture": True, "resumable_capture": True,
    })()
    monkeypatch.setattr(announcement_tool, "_fallback_announcement_adapter", lambda _mode: adapter)
    captures = []

    def synchronize(_engine, **kwargs):
        captures.append(kwargs)
        return {
            **_result(), "batch_id": "cninfo-ann-premarket-next",
            "source": adapter.source, "primary_source": "qmt.announcement",
            "fallback_reason": reason, "coverage_target_date": "2026-09-30",
            "parent_batch_id": parent["batch_id"], "parent_batch_root_hash": parent["batch_root_hash"],
            "incremental_chain_root_hash": "f" * 64,
            "window_start": "2026-08-31", "window_end": "2026-10-08",
            "fact_cutoff_at": "2026-10-08T07:00:00",
            "received_at": "2026-10-08T07:40:00", "decision_at": "2026-10-08T07:40:00",
            "publish_completed_at": "2026-10-08T07:40:30",
            "capture_seconds": 2400, "event_count": 0, "empty_stock_count": 5500,
        }

    monkeypatch.setattr(announcement_tool, "synchronize_qmt_announcements", synchronize)
    task = {
        **PREMARKET_ANNOUNCEMENT_TASK,
        "_trigger_source": "scheduled",
        "_scheduler_target_trade_date": "2026-09-30",
        "_scheduler_premarket_source_cutoff": "2026-10-08T07:00:00",
        "_scheduler_premarket_decision_cutoff": "2026-10-08T08:30:00",
        "_scheduler_history_run_uid": "a" * 32, "_scheduler_expected_build_sha": "b" * 40,
    }
    args = build_scheduler_task_args(task, task["script_path"], "2026-09-30")
    assert announcement_tool.main(args, premarket_source=True) == 0
    result = json.loads(capsys.readouterr().out)
    assert parent_calls == [("2026-09-30", "c" * 40)]
    assert len(captures) == 1
    assert captures[0]["required_incremental_parent"] == parent
    assert captures[0]["coverage_target_date"] == "2026-09-30"
    assert captures[0]["capture_fact_cutoff_at"] == "2026-10-08T07:00:00.000000"
    assert captures[0]["completion_deadline_at"] == "2026-10-08T08:30:00.000000"
    assert captures[0]["require_exact_capture_cutoff"] is True
    assert "primary_attempt_status" not in result
    assert scheduler_output_status(task, json.dumps(result), return_code=0) == "success"
    assert scheduler_output_status(
        {**task, "_scheduler_history_run_uid": "f" * 32}, json.dumps(result), return_code=0,
    ) == "failed"
    assert scheduler_output_status(
        task, json.dumps({**result, "coverage_target_date": "2026-10-08"}), return_code=0,
    ) == "failed"
    assert scheduler_output_status(
        task, json.dumps({**result, "publish_completed_at": "2026-10-08T08:30:00.000001"}),
        return_code=0,
    ) == "failed"

    from server.common import component_release

    monkeypatch.setattr(
        component_release, "runtime_contract_build_sha",
        lambda *, expected_build_sha: "c" * 40,
    )
    postrun = {
        "engine": engine, "started_at": datetime(2026, 10, 8, 7, 0, 3),
        "output": json.dumps(result),
    }
    assert validate_scheduler_task_result(
        task, now=datetime(2026, 10, 8, 8, 30), **postrun,
    ).ok
    assert not validate_scheduler_task_result(
        task, now=datetime(2026, 10, 8, 8, 30, 0, 1), **postrun,
    ).ok
    result["premarket_source"]["parent_batch_root_hash"] = "e" * 64
    result["parent_batch_root_hash"] = "e" * 64
    assert not validate_scheduler_task_result(
        task, now=datetime(2026, 10, 8, 8, 30),
        **{**postrun, "output": json.dumps(result)},
    ).ok

    monkeypatch.setattr(daily_delivery_control, "load_frozen_initial_announcement_parent", lambda *_a, **_k: None)
    assert announcement_tool.main(args, premarket_source=True) == 2
    assert json.loads(capsys.readouterr().out)["reason_code"] == "QMT_ANNOUNCEMENT_PREMARKET_PARENT_UNAVAILABLE"
    assert len(captures) == 1
    for invalid in ({**task, "_trigger_source": "manual"}, {**task, "_scheduler_premarket_source_cutoff": ""}):
        with pytest.raises(ValueError, match="premarket announcement scheduler contract"):
            build_scheduler_task_args(invalid, task["script_path"], "2026-09-30")


def test_frozen_cross_host_pipeline_order_is_qmt_then_analysis_then_governance():
    order = validate_pipeline_order(governance_cron=GOVERNANCE_TASK["cron_time"])
    assert order == {
        "qmt_announcement_minutes": 18 * 60 + 20,
        "upper_evidence_minutes": 22 * 60 + 10,
        "analysis_minutes": 22 * 60 + 20,
        "governance_minutes": 22 * 60 + 35,
    }
    assert order["governance_minutes"] - order["analysis_minutes"] >= (
        MIN_ANALYSIS_GOVERNANCE_GAP_MINUTES
    )
    # The collector's 30-minute bound limits its own capture duration; it does
    # not force analysis to start before later finance/notice evidence exists.
    assert order["analysis_minutes"] - order["qmt_announcement_minutes"] > 30
    with pytest.raises(ValueError, match="order is invalid"):
        validate_pipeline_order(upper_evidence_cron="22:21")
    with pytest.raises(ValueError, match="at least 10 minutes"):
        validate_pipeline_order(governance_cron="22:29")


def test_task_is_installed_by_quality_gate_and_owned_only_by_windows_qmt_host():
    installed = [item for item in TASKS if item["task_type"] == TASK["task_type"]]
    assert installed == [TASK]
    assert TASK["task_type"] in WINDOWS_QMT_BRIDGE_TASK_TYPES
    row = {"task_type": TASK["task_type"], "script_path": TASK["script_path"]}
    assert _should_skip_task_for_host(row, platform_name="nt") is False
    assert _should_skip_task_for_host(row, platform_name="posix") is True
    assert build_scheduler_task_args(
        TASK, TASK["script_path"], "2026-08-25"
    ) == [
        "--window-days",
        "30",
        "--overlap-days",
        "3",
        "--batch-size",
        "100",
        "--fallback-provider",
        QMT_ANNOUNCEMENT_FALLBACK_PROVIDER,
        "--checkpoint-dir",
        QMT_ANNOUNCEMENT_CHECKPOINT_DIR,
    ]


def test_release_recovery_rewrites_capture_to_historical_recovery():
    row = {
        **TASK,
        "_trigger_source": "release_catchup",
        "_scheduler_target_trade_date": "2026-09-01",
    }

    assert build_scheduler_task_args(
        row, TASK["script_path"], "2026-09-01"
    ) == [
        "--recover-missing-historical",
        "--window-days",
        "30",
        "--expected-trade-date",
        "2026-09-01",
    ]


def test_announcement_recovery_keeps_prior_gap_after_current_session_rolls():
    engine = create_engine("sqlite://")
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE st_daily_delivery_session (session_uid TEXT, trade_date DATE, release_id TEXT)
        """))
        connection.execute(text("""
            CREATE TABLE st_daily_stage_attempt (session_uid TEXT, stage_name TEXT,
                status TEXT, started_at DATETIME, finished_at DATETIME, lease_until DATETIME,
                scheduler_run_uid TEXT, id INTEGER PRIMARY KEY)
        """))
        connection.execute(text("""
            INSERT INTO st_daily_delivery_session VALUES
                ('older', '2026-11-16', 'old-release'),
                ('gap', '2026-11-17', 'old-release'),
                ('current', '2026-11-18', 'active-release')
        """))
        connection.execute(text("""
            INSERT INTO st_daily_stage_attempt VALUES
                ('older', 'qmt_announcement_pit', 'SUCCESS', '2026-11-16 18:20:00', '2026-11-16 18:30:00', NULL, 'older', 1),
                ('gap', 'qmt_announcement_pit', 'BLOCKED', '2026-11-18 14:42:10', '2026-11-18 14:42:34', NULL, 'gap-first', 2),
                ('current', 'qmt_announcement_pit', 'BLOCKED', '2026-11-18 16:21:44', '2026-11-18 16:30:00', NULL, 'wrong-date', 3)
        """))

        def select(latest, now):
            return _announcement_recovery_target(
                connection, latest=latest, now=now, release_id="active-release",
            )

        assert select("2026-11-17", datetime(2026, 11, 18, 16, 30)) == ("2026-11-17", True, False)
        now = datetime(2026, 11, 18, 19, 40)
        assert select("2026-11-18", now) == ("2026-11-18", False, False)
        connection.execute(text("""
            INSERT INTO st_daily_stage_attempt VALUES
                ('current', 'qmt_announcement_pit', 'SUCCESS', '2026-11-18 18:20:00', '2026-11-18 19:30:00', NULL, 'live', 4)
        """))
        assert select("2026-11-18", now) == ("2026-11-17", True, False)
        connection.execute(text("""
            INSERT INTO st_daily_stage_attempt VALUES
                ('gap', 'qmt_announcement_pit', 'BLOCKED', '2026-11-18 19:35:00', '2026-11-18 19:39:00', NULL, 'gap-retry', 5)
        """))
        assert select("2026-11-18", now) == ("2026-11-18", False, True)
        connection.execute(text("""
            INSERT INTO st_daily_stage_attempt VALUES
                ('gap', 'qmt_announcement_pit', 'SUCCESS', '2026-11-18 20:00:00', '2026-11-18 20:10:00', NULL, 'gap-repaired', 6)
        """))
        assert select("2026-11-18", datetime(2026, 11, 18, 21)) == ("2026-11-18", False, True)
        connection.execute(text("""
            CREATE TABLE st_scheduled_task_history (id INTEGER PRIMARY KEY, run_uid TEXT,
                task_id INTEGER, task_type TEXT, status TEXT, build_sha TEXT, run_at DATETIME,
                finished_at DATETIME, exit_code INTEGER, output TEXT, trigger_source TEXT)
        """))
        connection.execute(text("""
            INSERT INTO st_scheduled_task_history VALUES
                (1, 'live', 127, 'qmt_announcement_pit', 'success', 'build', NULL, NULL, 0, '', 'release_catchup'),
                (2, 'gap-repaired', 127, 'qmt_announcement_pit', 'success', 'build', NULL, NULL, 0, '', 'release_catchup')
        """))
    row = {**TASK, "id": 127, "_scheduler_target_trade_date": "2026-11-18"}
    assert _attach_release_catchup_history(engine, [row])
    assert row["_release_terminal_run_uid"] == "live"


@pytest.mark.parametrize(
    ("dispatch_now", "stale_historical", "historical"),
    [
        (datetime(2026, 9, 9, 23, 20), True, False),
        (datetime(2026, 9, 10, 0, 1), False, True),
        (datetime(2026, 9, 9, 16, 1, tzinfo=timezone.utc), False, True),
    ],
)
def test_release_announcement_uses_actual_dispatch_day(
    dispatch_now, stale_historical, historical
):
    row = {
        **TASK,
        "_trigger_source": "release_catchup",
        "_scheduler_target_trade_date": "2026-09-09",
        "_scheduler_historical_recovery": stale_historical,
    }
    bound = _task_argument_row(
        row, now=dispatch_now, target_date="2026-09-09"
    )
    assert bound["_scheduler_historical_recovery"] is historical
    args = build_scheduler_task_args(bound, TASK["script_path"], "2026-09-09")
    assert args == (
        ["--recover-missing-historical", "--window-days", "30",
         "--expected-trade-date", "2026-09-09"]
        if historical else TASK["script_args"].split()
    )
    assert row["_scheduler_historical_recovery"] is stale_historical


@pytest.mark.parametrize("target", ["2026-09-10", "20260909", "invalid"])
def test_release_announcement_rejects_future_or_inexact_dispatch_target(target):
    with pytest.raises(RuntimeError, match="announcement target date is invalid"):
        _task_argument_row(
            {**TASK, "_trigger_source": "release_catchup"},
            now=datetime(2026, 9, 9, 23, 20),
            target_date=target,
        )


def test_release_recovery_rejects_missing_target_and_task_contract_drift():
    with pytest.raises(ValueError, match="target is unavailable"):
        build_scheduler_task_args(
            {**TASK, "_trigger_source": "release_catchup"},
            TASK["script_path"],
            "2026-09-01",
        )

    base = {
        **TASK,
        "_trigger_source": "release_catchup",
        "_scheduler_target_trade_date": "2026-09-01",
    }
    for drifted in (
        {**base, "script_args": TASK["script_args"] + " --no-resume"},
        {**base, "script_args": TASK["script_args"].replace("30", "31", 1)},
    ):
        with pytest.raises(ValueError, match="frozen task"):
            build_scheduler_task_args(
                drifted, TASK["script_path"], "2026-09-01"
            )
    with pytest.raises(ValueError, match="frozen task"):
        build_scheduler_task_args(
            base, "tools/other.py", "2026-09-01"
        )


def test_scheduler_bound_ordinary_announcement_remains_capture_only():
    row = {
        **TASK,
        "_trigger_source": "scheduled",
        "_scheduler_target_trade_date": "2026-09-01",
    }
    args = build_scheduler_task_args(
        row, TASK["script_path"], "2026-09-01"
    )
    assert args == TASK["script_args"].split()
    assert "--validate-existing-complete-batch" not in args
    assert "--recover-missing-historical" not in args
    assert "--expected-trade-date" not in args


def test_qmt_first_cninfo_fallback_egress_identity_is_frozen():
    assert QMT_ANNOUNCEMENT_FALLBACK_EGRESS_CONTRACT == {
        "schema": "probiga.qmt-announcement-fallback-egress.v1",
        "owner": "qmt_windows_edge",
        "primary_source": QMT_ANNOUNCEMENT_PRIMARY_SOURCE,
        "fallback_provider": QMT_ANNOUNCEMENT_FALLBACK_PROVIDER,
        "fallback_source": QMT_ANNOUNCEMENT_FALLBACK_SOURCE,
        "activation": "frozen-primary-unavailability-only",
        "eligible_reason_codes": tuple(
            sorted(QMT_ANNOUNCEMENT_FALLBACK_REASON_CODES)
        ),
    }
    assert QMT_ANNOUNCEMENT_PRIMARY_SOURCE == "qmt.announcement"
    assert QMT_ANNOUNCEMENT_FALLBACK_PROVIDER == "cninfo"
    assert QMT_ANNOUNCEMENT_FALLBACK_SOURCE == "cninfo.announcement"
    assert (
        "QMT_ANNOUNCEMENT_TERMINAL_DEPENDENCY_UNAVAILABLE"
        in QMT_ANNOUNCEMENT_FALLBACK_REASON_CODES
    )
    assert {
        "QMT_ANNOUNCEMENT_API_UNAVAILABLE",
        "QMT_ANNOUNCEMENT_PROVIDER_TIMEOUT",
    } <= QMT_ANNOUNCEMENT_FALLBACK_REASON_CODES
    assert QMT_ANNOUNCEMENT_FALLBACK_REASON_CODES == CORE_FALLBACK_REASON_CODES
    assert "ModuleNotFoundError" not in QMT_ANNOUNCEMENT_FALLBACK_REASON_CODES
    assert "--fallback-provider cninfo" in TASK["script_args"]
    assert "仅在QMT返回冻结的不可用理由后" in TASK["description"]


def test_five_frozen_qmt_operations_tasks_are_installed_and_host_owned():
    installed = {
        item["task_type"]: item
        for item in TASKS
        if item["task_type"] in {
            task["task_type"] for task in QMT_OPERATIONS_TASKS
        }
    }

    assert installed == {
        task["task_type"]: task for task in QMT_OPERATIONS_TASKS
    }
    for task_type in (
        "qmt_local_gap_repair_execute",
        "qmt_local_history_2024",
        "qmt_reference_incremental",
    ):
        assert task_type in WINDOWS_QMT_BRIDGE_TASK_TYPES
        assert _should_skip_task_for_host(
            {"task_type": task_type}, platform_name="posix"
        ) is True
        assert _should_skip_task_for_host(
            {"task_type": task_type}, platform_name="nt"
        ) is False


def test_production_deploy_prepares_state_roots_and_upserts_before_health():
    deploy = (
        Path(__file__).resolve().parents[1] / "deploy" / "production_deploy.sh"
    ).read_text(encoding="utf-8")

    assert (
        "QMT_FULL_MARKET_HISTORY_STATE_ROOT="
        "/var/lib/probiga/qmt-full-market-history"
    ) in deploy
    assert (
        "QMT_LOCAL_GAP_REPAIR_STATE_ROOT="
        "/var/lib/probiga/qmt-local-gap-repair"
    ) in deploy
    assert "prepare_qmt_full_market_history_state_root" in deploy
    assert "prepare_qmt_local_gap_repair_state_root" in deploy
    disabled = deploy.index("CUTOVER_STEP=install_qmt_operations_tasks_disabled")
    normalize = deploy.index(
        "CUTOVER_STEP=normalize_daily_strategy_pipeline_schedule"
    )
    restored_policy = deploy.index("CUTOVER_STEP=restore_qmt_user_enabled_policy")
    new_snapshot = deploy.index(
        "CUTOVER_STEP=capture_qmt_announcement_task_after_policy_restore"
    )
    strict_health = deploy.index("CUTOVER_STEP=verify_strategy_governance_before_start")
    assert disabled < normalize < restored_policy < new_snapshot < strict_health
    assert "--task-type analysis_upper_evidence_prepare" in deploy[
        normalize:restored_policy
    ]
    assert "--task-type analysis_fast" in deploy[normalize:restored_policy]
    assert (
        '"$PREPARED_CODE_ROOT/tools/add_qmt_operations_tasks.py" --disabled'
        in deploy[disabled:restored_policy]
    )
    assert "prepared_qmt_announcement_snapshot restore-enabled-policy" in deploy[
        restored_policy:new_snapshot
    ]
    assert (
        '"script_args": "--window-days 30 --overlap-days 3 --batch-size 100 '
        '--fallback-provider cninfo --checkpoint-dir '
        '/var/lib/probiga/qmt-announcement-checkpoints"'
        in deploy
    )
    assert 'qmt_announcement_source in authoritative_announcement_sources' in deploy
    assert 'qmt_announcement_source_valid' in deploy
    assert 'qmt_announcement_detail.get("primary_source")' in deploy
    assert 'qmt_announcement_detail.get("fallback_reason")' in deploy
    assert (
        '"QMT_ANNOUNCEMENT_TERMINAL_DEPENDENCY_UNAVAILABLE"' in deploy
    )


def test_qmt_task_install_stages_old_schedule_disabled_then_requires_normalized_dag(
    monkeypatch,
):
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE st_scheduled_tasks (
                id INTEGER PRIMARY KEY,
                task_type TEXT NOT NULL,
                script_path TEXT NOT NULL DEFAULT '',
                cron_time TEXT NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1
            )
        """))
        for identifier, task_type, cron_time in (
            (1, "analysis_upper_evidence_prepare", "23:40"),
            (2, "analysis_fast", "23:56"),
            (3, "strategy_governance_daily", STRATEGY_GOVERNANCE_CRON),
        ):
            connection.execute(
                text(
                    "INSERT INTO st_scheduled_tasks "
                    "(id, task_type, cron_time) "
                    "VALUES (:id, :task_type, :cron_time)"
                ),
                {
                    "id": identifier,
                    "task_type": task_type,
                    "cron_time": cron_time,
                },
            )
    monkeypatch.setattr(
        "tools.add_qmt_announcement_task.upsert_scheduler_task",
        lambda *_args, **_kwargs: {"action": "stubbed"},
    )

    staged = install(engine, disabled=True)
    assert staged["pipeline_schedule"]["validated"] is False
    with pytest.raises(RuntimeError, match="scheduler contract differs"):
        install(engine)

    with engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE st_scheduled_tasks SET cron_time=:cron_time "
                "WHERE task_type='analysis_upper_evidence_prepare'"
            ),
            {"cron_time": ANALYSIS_UPPER_EVIDENCE_CRON},
        )
        connection.execute(
            text(
                "UPDATE st_scheduled_tasks SET cron_time=:cron_time "
                "WHERE task_type='analysis_fast'"
            ),
            {"cron_time": ANALYSIS_FAST_CRON},
        )
    installed = install(engine)
    assert installed["pipeline_schedule"]["validated"] is True
    assert installed["pipeline_schedule"]["observed_before_install"] == {
        "analysis_fast": ANALYSIS_FAST_CRON,
        "analysis_upper_evidence_prepare": ANALYSIS_UPPER_EVIDENCE_CRON,
        "strategy_governance_daily": STRATEGY_GOVERNANCE_CRON,
    }


def test_governance_health_reads_and_rejects_real_pipeline_cron_drift():
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE st_scheduled_tasks (
                id INTEGER PRIMARY KEY,
                task_name TEXT NOT NULL DEFAULT '',
                task_type TEXT NOT NULL,
                group_name TEXT NOT NULL DEFAULT '',
                script_path TEXT NOT NULL DEFAULT '',
                script_args TEXT NOT NULL DEFAULT '',
                cron_time TEXT NOT NULL,
                interval_minutes INTEGER NOT NULL DEFAULT 0,
                date_param TEXT NOT NULL DEFAULT '',
                enabled INTEGER NOT NULL DEFAULT 1
            )
        """))
        connection.execute(
            text("""
                INSERT INTO st_scheduled_tasks
                (id, task_name, task_type, group_name, script_path,
                 script_args, cron_time, interval_minutes, date_param, enabled)
                VALUES
                (1, :task_name, :task_type, :group_name, :script_path,
                 :script_args, :cron_time, :interval_minutes, :date_param,
                 :enabled)
            """),
            TASK,
        )
        for identifier, task_type, cron_time in (
            (2, "analysis_upper_evidence_prepare", ANALYSIS_UPPER_EVIDENCE_CRON),
            (3, "analysis_fast", ANALYSIS_FAST_CRON),
            (4, "strategy_governance_daily", STRATEGY_GOVERNANCE_CRON),
        ):
            connection.execute(
                text(
                    "INSERT INTO st_scheduled_tasks "
                    "(id, task_type, cron_time) "
                    "VALUES (:id, :task_type, :cron_time)"
                ),
                {
                    "id": identifier,
                    "task_type": task_type,
                    "cron_time": cron_time,
                },
            )

    def check() -> tuple[bool, dict]:
        observed = {}
        with engine.connect() as connection:
            passed = _qmt_announcement_scheduler_checks(
                connection,
                {"st_scheduled_tasks"},
                lambda name, ok, detail, **_kwargs: observed.update(
                    {name: {"passed": ok, "detail": detail}}
                ),
            )
        return passed, observed

    passed, observed = check()
    assert passed
    assert observed["qmt_announcement_scheduler_task_contract"]["passed"]

    with engine.begin() as connection:
        connection.execute(text(
            "UPDATE st_scheduled_tasks SET cron_time='23:56' "
            "WHERE task_type='analysis_fast'"
        ))
    passed, observed = check()
    assert not passed
    assert not observed["qmt_announcement_scheduler_task_contract"]["passed"]


def test_checkpoint_root_rejects_relative_and_descendant_symlink(
    monkeypatch, tmp_path
):
    monkeypatch.delenv("PROBIGA_DEPLOYMENT_MODE", raising=False)
    with pytest.raises(Exception, match="CHECKPOINT_ROOT_INVALID"):
        _checkpoint_root("relative/checkpoints")

    root = tmp_path / "checkpoints"
    root.mkdir(mode=0o700)
    target = tmp_path / "outside.json"
    target.write_text("{}", encoding="utf-8")
    link = root / "escaped.json"
    try:
        link.symlink_to(target)
    except OSError:
        pytest.skip("symlink creation is unavailable")
    with pytest.raises(Exception, match="CHECKPOINT_ROOT_INVALID"):
        _checkpoint_root(str(root))


def test_historical_checkpoint_ignores_unrelated_access_denial(monkeypatch, tmp_path):
    monkeypatch.delenv("PROBIGA_DEPLOYMENT_MODE", raising=False)
    target = datetime(2026, 11, 3).date()
    old = tmp_path / "cninfo-ann-20260901"
    selected = tmp_path / "cninfo-ann-reconstruction-scope-20261103-abc"
    old.mkdir()
    selected.mkdir()
    original = os.scandir
    denied = {old}

    def scandir(path):
        if Path(path) in denied:
            raise PermissionError(str(path))
        return original(path)

    monkeypatch.setattr(os, "scandir", scandir)
    assert _checkpoint_root(str(tmp_path), target) == tmp_path
    denied.add(selected)
    with pytest.raises(Exception, match="PermissionError"):
        _checkpoint_root(str(tmp_path), target)


def test_production_checkpoint_root_is_frozen_and_must_preexist(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    with pytest.raises(Exception, match="CHECKPOINT_ROOT_INVALID"):
        _checkpoint_root(str(tmp_path / "mutable-other-root"))


def test_windows_default_checkpoint_root_uses_authorized_scheduler_child(
    monkeypatch, tmp_path
):
    if os.name != "nt":
        pytest.skip("Windows ProgramData mapping is Windows-only")
    monkeypatch.delenv("PROBIGA_DEPLOYMENT_MODE", raising=False)
    monkeypatch.delenv("QMT_ANNOUNCEMENT_CHECKPOINT_DIR", raising=False)
    monkeypatch.setenv("PROGRAMDATA", str(tmp_path))

    root = _checkpoint_root(QMT_ANNOUNCEMENT_CHECKPOINT_DIR)

    assert root == (
        tmp_path
        / "ProBigA"
        / "scheduler"
        / "qmt-announcement-checkpoints"
    )
    assert root.is_dir()


def test_read_only_cli_does_not_touch_checkpoint_or_import_xtdata(
    monkeypatch, capsys
):
    payload = {
        **_result(),
        "mode": "validate-existing-complete-batch",
        "trade_date": "2026-08-25",
        "source": "qmt.announcement",
        "funding_eligible": True,
        "calendar_batch_id": "calendar-20260825",
        "calendar_manifest_hash": "d" * 64,
        "validation_run_uid": "1" * 32,
        "validation_build_sha": "2" * 40,
        "database_writes": False,
    }
    observed = {}

    class Engine:
        def dispose(self):
            observed["disposed"] = True

    monkeypatch.setattr(env_config, "load_project_env", lambda: None)
    monkeypatch.setattr(env_config, "create_tool_engine", Engine)
    monkeypatch.setenv("PROBIGA_SCHEDULER_HISTORY_RUN_UID", "1" * 32)
    monkeypatch.setenv("PROBIGA_SCHEDULER_BUILD_SHA", "2" * 40)
    monkeypatch.setattr(
        announcement_tool,
        "_checkpoint_root",
        lambda *_args, **_kwargs: pytest.fail(
            "read-only validation touched checkpoint state"
        ),
    )
    monkeypatch.setattr(
        qmt_runtime,
        "import_xtdata",
        lambda: pytest.fail("read-only validation imported xtdata"),
    )

    def validate(_engine, **kwargs):
        observed["kwargs"] = kwargs
        return payload

    monkeypatch.setattr(
        announcement_tool,
        "validate_existing_complete_qmt_announcement_batch",
        validate,
    )

    exit_code = announcement_tool.main([
        "--validate-existing-complete-batch",
        "--window-days", "30",
        "--expected-trade-date", "2026-08-25",
    ])

    assert exit_code == 0
    assert observed == {
        "kwargs": {
            "window_days": 30,
            "expected_trade_date": "2026-08-25",
            "validation_run_uid": "1" * 32,
            "validation_build_sha": "2" * 40,
        },
        "disposed": True,
    }
    assert json.loads(capsys.readouterr().out) == payload


def test_historical_recovery_reuses_exact_existing_batch_without_provider_io(
    monkeypatch, capsys,
):
    payload = {
        **_result(),
        "mode": "validate-existing-complete-batch",
        "trade_date": "2026-09-01",
        "source": "qmt.announcement",
        "funding_eligible": True,
        "calendar_batch_id": "calendar-20260901",
        "calendar_manifest_hash": "d" * 64,
        "database_writes": False,
    }
    observed = {}

    class Engine:
        def dispose(self):
            observed["disposed"] = True

    monkeypatch.setattr(env_config, "load_project_env", lambda: None)
    monkeypatch.setattr(env_config, "create_tool_engine", lambda **_kwargs: Engine())
    monkeypatch.setattr(
        announcement_tool,
        "validate_existing_complete_qmt_announcement_batch",
        lambda _engine, **kwargs: observed.setdefault("payload", payload),
    )
    monkeypatch.setattr(
        announcement_tool,
        "_fallback_announcement_adapter",
        lambda *_args, **_kwargs: pytest.fail(
            "an exact existing batch must not access CNINFO"
        ),
    )
    monkeypatch.setattr(
        announcement_tool,
        "_checkpoint_root",
        lambda *_args, **_kwargs: pytest.fail(
            "an exact existing batch must not touch reconstruction checkpoint"
        ),
    )

    exit_code = announcement_tool.main([
        "--recover-missing-historical",
        "--window-days", "30",
        "--expected-trade-date", "2026-09-01",
    ])

    assert exit_code == 0
    assert observed["disposed"] is True
    assert json.loads(capsys.readouterr().out) == payload


def test_latest_closed_missing_batch_runs_explicit_historical_reconstruction(
    monkeypatch, capsys,
):
    observed = {}

    class Engine:
        def dispose(self):
            observed["disposed"] = True

    class Adapter:
        def close(self):
            observed["closed"] = True

    catalog = object()
    payload = {
        "schema": "probiga.qmt-announcement-task-result.v1",
        "status": "COMPLETE",
    }
    monkeypatch.setattr(env_config, "load_project_env", lambda: None)
    monkeypatch.setattr(env_config, "create_tool_engine", lambda **_kwargs: Engine())
    monkeypatch.setenv("PROBIGA_SCHEDULER_HISTORY_RUN_UID", "1" * 32)
    monkeypatch.setenv("PROBIGA_SCHEDULER_BUILD_SHA", "2" * 40)

    def missing(*_args, **_kwargs):
        raise announcement_tool.QMTAnnouncementBlocked(
            "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND", "no-common-batch"
        )

    monkeypatch.setattr(
        announcement_tool,
        "validate_existing_complete_qmt_announcement_batch",
        missing,
    )
    monkeypatch.setattr(
        announcement_tool,
        "_load_historical_reconstruction_authority",
        lambda *_args, **_kwargs: (catalog, {"authority": True}),
    )
    monkeypatch.setattr(
        announcement_tool, "_checkpoint_root", lambda *_args: Path("checkpoint")
    )
    monkeypatch.setattr(
        announcement_tool, "_fallback_announcement_adapter", lambda *_args: Adapter()
    )

    def reconstruct(_engine, **kwargs):
        observed["context"] = kwargs["context"]
        return dict(payload)

    monkeypatch.setattr(
        announcement_tool,
        "synchronize_historical_cninfo_announcements",
        reconstruct,
    )
    monkeypatch.setattr(
        announcement_tool, "validate_task_result", lambda *_args: "complete"
    )

    assert announcement_tool.main([
        "--recover-missing-historical",
        "--expected-trade-date", "2026-09-02",
    ]) == 0
    assert observed["context"].target_trade_date.isoformat() == "2026-09-02"
    assert observed["context"].scheduler_run_uid == "1" * 32
    assert observed["context"].build_sha == "2" * 40
    assert observed["closed"] is observed["disposed"] is True
    emitted = json.loads(capsys.readouterr().out)
    assert emitted["validation_run_uid"] == "1" * 32
    assert emitted["validation_build_sha"] == "2" * 40


@pytest.mark.parametrize("reason,uses_fallback", [
    ("QMT_ANNOUNCEMENT_API_UNAVAILABLE", True),
    ("QMT_ANNOUNCEMENT_PROVIDER_TIMEOUT", True),
    ("QMT_ANNOUNCEMENT_CAPTURE_RUNTIME_FAILED", False),
    ("QMT_ANNOUNCEMENT_RESPONSE_MISSING_STOCK", False),
    ("QMT_ANNOUNCEMENT_PREPARED_ROOT_MISMATCH", False),
])
def test_live_qmt_availability_fallback_preserves_cutoff_and_integrity_failures(
    monkeypatch, capsys, reason, uses_fallback,
):
    observed = []
    primary = object()

    class Engine:
        def dispose(self):
            observed.append("disposed")

    class Fallback:
        source = "cninfo.announcement"

        def close(self):
            observed.append("closed")

    fallback = Fallback()
    blocked = {**_result("DATA_BLOCKED"), "reason_code": reason}
    monkeypatch.setattr(env_config, "load_project_env", lambda: None)
    monkeypatch.setattr(env_config, "create_tool_engine", Engine)
    monkeypatch.setattr(announcement_tool, "_checkpoint_root", lambda *_args: Path("checkpoint"))
    monkeypatch.setattr(announcement_tool, "_announcement_data_adapter", lambda *_args: primary)
    monkeypatch.setattr(announcement_tool, "_announcement_capture_options", lambda *_args, **_kwargs: {})

    def select_fallback(provider):
        assert uses_fallback
        assert provider == "cninfo"
        observed.append("cninfo")
        return fallback

    def capture(_engine, *, xtdata, **kwargs):
        if xtdata is primary:
            observed.append("qmt")
            return blocked
        assert xtdata is fallback
        assert kwargs["capture_fact_cutoff_at"] == blocked["fact_cutoff_at"]
        assert kwargs["fallback_reason"] == reason
        return {
            **_result(),
            "batch_id": "cninfo-ann-20260825T182000-contract",
            "reason_code": "ANNOUNCEMENT_FALLBACK_FULL_MARKET_COMPLETE",
            "source": fallback.source,
            "primary_source": "qmt.announcement",
            "fallback_reason": reason,
        }

    monkeypatch.setattr(announcement_tool, "_fallback_announcement_adapter", select_fallback)
    monkeypatch.setattr(announcement_tool, "synchronize_qmt_announcements", capture)
    assert announcement_tool.main([]) == (0 if uses_fallback else 2)
    payload = json.loads(capsys.readouterr().out)
    if uses_fallback:
        assert observed == ["qmt", "cninfo", "closed", "disposed"]
        assert payload["source"] == "cninfo.announcement"
        assert payload["primary_attempt_reason_code"] == reason
    else:
        assert observed == ["qmt", "disposed"]
        assert payload["reason_code"] == reason


@pytest.mark.parametrize("historical", [True, False])
@pytest.mark.parametrize("controlled", [True, False])
def test_capture_failure_preserves_only_controlled_integrity_detail(
    monkeypatch, capsys, historical, controlled,
):
    observed = {}

    class Engine:
        def dispose(self):
            observed["disposed"] = True

    class Adapter:
        source = "cninfo.announcement"

        def close(self):
            observed["closed"] = True

    monkeypatch.setattr(env_config, "load_project_env", lambda: None)
    monkeypatch.setattr(env_config, "create_tool_engine", lambda **_kwargs: Engine())
    monkeypatch.setenv("PROBIGA_SCHEDULER_HISTORY_RUN_UID", "1" * 32)
    monkeypatch.setenv("PROBIGA_SCHEDULER_BUILD_SHA", "2" * 40)
    monkeypatch.setattr(
        announcement_tool, "_checkpoint_root", lambda *_args: Path("checkpoint")
    )
    adapter = Adapter()
    monkeypatch.setattr(
        announcement_tool, "_fallback_announcement_adapter", lambda *_args: adapter
    )
    detail = "stock=002731,stable-date-shard-sweeps-unavailable"

    def fail_capture(*_args, **_kwargs):
        if controlled:
            raise announcement_tool.QMTAnnouncementBlocked(
                "ANNOUNCEMENT_FALLBACK_PAGINATION_CHANGED", detail
            )
        raise RuntimeError("private-provider-token-must-not-be-emitted")

    if historical:
        def missing(*_args, **_kwargs):
            raise announcement_tool.QMTAnnouncementBlocked(
                "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND", "no-common-batch"
            )

        monkeypatch.setattr(
            announcement_tool, "validate_existing_complete_qmt_announcement_batch",
            missing,
        )
        monkeypatch.setattr(
            announcement_tool, "_load_historical_reconstruction_authority",
            lambda *_args, **_kwargs: (object(), {"authority": True}),
        )
        monkeypatch.setattr(
            announcement_tool, "synchronize_historical_cninfo_announcements",
            fail_capture,
        )
        args = [
            "--recover-missing-historical", "--expected-trade-date", "2026-09-09"
        ]
    else:
        primary = object()
        monkeypatch.setattr(
            announcement_tool, "_announcement_data_adapter", lambda *_args: primary
        )
        monkeypatch.setattr(
            announcement_tool, "_announcement_capture_options",
            lambda *_args, **_kwargs: {},
        )

        def capture(_engine, *, xtdata, **kwargs):
            if xtdata is adapter:
                return fail_capture()
            assert xtdata is primary
            return announcement_tool._blocked(
                "QMT_ANNOUNCEMENT_NO_PERMISSION_OR_QUERY_FAILED"
            )

        monkeypatch.setattr(
            announcement_tool, "synchronize_qmt_announcements", capture
        )
        args = ["--fallback-provider", "cninfo"]

    assert announcement_tool.main(args) == 2
    emitted = capsys.readouterr().out
    payload = json.loads(emitted)
    assert payload["status"] == "DATA_BLOCKED"
    assert payload["detail"] == (detail if controlled else "RuntimeError")
    assert "private-provider-token-must-not-be-emitted" not in emitted
    assert payload["real_order_authority"] is False
    if controlled:
        assert payload["reason_code"] == "ANNOUNCEMENT_FALLBACK_PAGINATION_CHANGED"
    if historical:
        assert payload["mode"] == "HISTORICAL_RECONSTRUCTION_RECOVERY"
        assert payload["trade_date"] == "2026-09-09"
        assert payload["database_writes"] is False
    assert observed == {"closed": True, "disposed": True}


def test_release_catchup_builds_postrun_evidence_for_existing_batch(monkeypatch):
    run_uid = "1" * 32
    build_sha = "2" * 40
    payload = {
        "schema": "probiga.qmt-announcement-task-result.v1",
        "status": "COMPLETE",
        "mode": "validate-existing-complete-batch",
        "trade_date": "2026-09-07",
    }
    observed = {}

    def validate_existing(value, process_exit, **kwargs):
        observed.update(kwargs)
        assert value == payload
        assert process_exit == 0
        return "complete"

    monkeypatch.setattr(
        announcement_tool,
        "validate_existing_task_result",
        validate_existing,
    )
    result = validate_scheduler_task_result(
        {
            "task_type": "qmt_announcement_pit",
            "_trigger_source": "release_catchup",
            "_release_target_date": "2026-09-07",
            "_scheduler_target_trade_date": "2026-09-07",
            "_scheduler_history_run_uid": run_uid,
            "_scheduler_expected_build_sha": build_sha,
        },
        engine=object(),
        started_at=datetime(2026, 9, 8, 3, 50),
        now=datetime(2026, 9, 8, 3, 51),
        output=json.dumps(payload),
    )

    assert result.checked and result.ok
    assert observed == {
        "expected_trade_date": "2026-09-07",
        "expected_scheduler_run_uid": run_uid,
        "expected_build_sha": build_sha,
    }


def test_historical_recovery_does_not_fallback_on_existing_batch_drift(
    monkeypatch,
):
    class Engine:
        def dispose(self):
            return None

    monkeypatch.setattr(env_config, "load_project_env", lambda: None)
    monkeypatch.setattr(env_config, "create_tool_engine", lambda **_kwargs: Engine())

    def drift(*_args, **_kwargs):
        raise announcement_tool.QMTAnnouncementBlocked(
            "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND", "ValueError"
        )

    monkeypatch.setattr(
        announcement_tool,
        "validate_existing_complete_qmt_announcement_batch",
        drift,
    )
    monkeypatch.setattr(
        announcement_tool,
        "_fallback_announcement_adapter",
        lambda *_args: pytest.fail("drift may not authorize provider I/O"),
    )
    assert announcement_tool.main([
        "--recover-missing-historical",
        "--expected-trade-date", "2026-09-02",
    ]) == 2


def test_manual_research_recovery_uses_distinct_identity(
    monkeypatch, capsys,
):
    observed = {}

    class Engine:
        def dispose(self):
            observed["disposed"] = True

    class Adapter:
        def close(self):
            observed["closed"] = True

    class RunId:
        hex = "3" * 32

    monkeypatch.setattr(env_config, "load_project_env", lambda: None)
    monkeypatch.setattr(env_config, "create_tool_engine", lambda **_kwargs: Engine())
    monkeypatch.setenv("PROBIGA_SCHEDULER_HISTORY_RUN_UID", "9" * 32)
    monkeypatch.setenv("PROBIGA_SCHEDULER_BUILD_SHA", "8" * 40)
    monkeypatch.setattr(announcement_tool.uuid, "uuid4", lambda: RunId())
    monkeypatch.setattr(
        announcement_tool,
        "_manual_research_build_sha",
        lambda value: observed.setdefault("build", value),
    )

    def missing(*_args, **_kwargs):
        raise announcement_tool.QMTAnnouncementBlocked(
            "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND", "no-common-batch"
        )

    monkeypatch.setattr(
        announcement_tool,
        "validate_existing_complete_qmt_announcement_batch",
        missing,
    )

    def load_authority(*_args, **kwargs):
        observed["authority_origin"] = kwargs["execution_origin"]
        return object(), {"authority": True}

    monkeypatch.setattr(
        announcement_tool,
        "_load_historical_reconstruction_authority",
        load_authority,
    )
    monkeypatch.setattr(
        announcement_tool, "_checkpoint_root", lambda *_args: Path("checkpoint")
    )
    monkeypatch.setattr(
        announcement_tool, "_fallback_announcement_adapter", lambda *_args: Adapter()
    )

    def reconstruct(_engine, **kwargs):
        observed["context"] = kwargs["context"]
        return {
            "schema": "probiga.qmt-announcement-task-result.v1",
            "status": "COMPLETE",
        }

    monkeypatch.setattr(
        announcement_tool,
        "synchronize_historical_cninfo_announcements",
        reconstruct,
    )
    monkeypatch.setattr(
        announcement_tool, "validate_task_result", lambda *_args: "complete"
    )

    expected_build = "2" * 40
    assert announcement_tool.main([
        "--research-recover-date", "2026-09-03",
        "--expected-build-sha", expected_build,
    ]) == 0

    context = observed["context"]
    assert context.scheduler_run_uid == "3" * 32
    assert context.scheduler_run_uid != "9" * 32
    assert context.build_sha == expected_build
    assert context.execution_origin == "MANUAL_RESEARCH_RECOVERY"
    assert observed["authority_origin"] == "MANUAL_RESEARCH_RECOVERY"
    emitted = json.loads(capsys.readouterr().out)
    assert emitted["execution_origin"] == "MANUAL_RESEARCH_RECOVERY"
    assert emitted["research_run_uid"] == "3" * 32
    assert emitted["validation_run_uid"] == "3" * 32
    assert observed["closed"] is observed["disposed"] is True


def test_manual_research_retry_reuses_complete_batch_without_writing(
    monkeypatch, capsys,
):
    observed = {}

    class Engine:
        def dispose(self):
            observed["disposed"] = True

    class RunId:
        hex = "4" * 32

    original_research_uid = "3" * 32
    existing = {
        "schema": "probiga.qmt-announcement-task-result.v1",
        "status": "COMPLETE",
        "mode": "HISTORICAL_RECONSTRUCTION_EXISTING",
        "database_writes": False,
        "reconstruction_provenance": {
            "execution_origin": "MANUAL_RESEARCH_RECOVERY",
            "scheduler_run_uid": original_research_uid,
        },
        "validation_run_uid": "4" * 32,
        "validation_build_sha": "2" * 40,
    }
    monkeypatch.setattr(env_config, "load_project_env", lambda: None)
    monkeypatch.setattr(env_config, "create_tool_engine", lambda **_kwargs: Engine())
    monkeypatch.setattr(announcement_tool.uuid, "uuid4", lambda: RunId())
    monkeypatch.setattr(
        announcement_tool,
        "_manual_research_build_sha",
        lambda value: value,
    )
    monkeypatch.setattr(
        announcement_tool,
        "validate_existing_complete_qmt_announcement_batch",
        lambda *_args, **_kwargs: dict(existing),
    )
    monkeypatch.setattr(
        announcement_tool,
        "_fallback_announcement_adapter",
        lambda *_args: pytest.fail("complete retry may not access provider"),
    )

    def validate(payload, process_exit):
        observed["validated"] = dict(payload)
        assert process_exit == 0
        assert payload["database_writes"] is False
        assert payload["execution_origin"] == "MANUAL_RESEARCH_RECOVERY"
        assert payload["research_run_uid"] == original_research_uid
        assert payload["validation_run_uid"] == "4" * 32
        assert payload["validation_run_uid"] != payload["research_run_uid"]
        return "complete"

    monkeypatch.setattr(announcement_tool, "validate_task_result", validate)
    assert announcement_tool.main([
        "--research-recover-date", "2026-09-03",
        "--expected-build-sha", "2" * 40,
    ]) == 0
    assert json.loads(capsys.readouterr().out) == observed["validated"]
    assert observed["disposed"] is True


def test_manual_research_build_requires_exact_deployed_main(monkeypatch):
    expected = "2" * 40
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setenv("PROBIGA_BUILD_COMMIT_SHA", expected)
    monkeypatch.setenv("PROBIGA_CODE_ROOT", str(announcement_tool.ROOT))
    monkeypatch.setattr(
        announcement_tool,
        "_git_revision",
        lambda _ref: expected,
    )
    monkeypatch.setattr(announcement_tool, "_git_branch", lambda: "main")
    monkeypatch.setattr(announcement_tool, "_git_tracked_status", lambda: "")
    assert announcement_tool._manual_research_build_sha(expected) == expected

    monkeypatch.setattr(
        announcement_tool,
        "_git_revision",
        lambda ref: expected if ref == "HEAD" else "4" * 40,
    )
    with pytest.raises(
        announcement_tool.QMTAnnouncementBlocked,
        match="RESEARCH_RELEASE_IDENTITY_INVALID",
    ):
        announcement_tool._manual_research_build_sha(expected)

    monkeypatch.setattr(
        announcement_tool,
        "_git_revision",
        lambda _ref: expected,
    )
    monkeypatch.setattr(
        announcement_tool,
        "_git_tracked_status",
        lambda: " M tools/sync_qmt_announcement_pit.py",
    )
    with pytest.raises(
        announcement_tool.QMTAnnouncementBlocked,
        match="RESEARCH_RELEASE_IDENTITY_INVALID",
    ):
        announcement_tool._manual_research_build_sha(expected)


def test_manual_research_identity_fails_before_database_or_provider(
    monkeypatch, capsys,
):
    monkeypatch.setattr(env_config, "load_project_env", lambda: None)
    monkeypatch.setattr(
        env_config,
        "create_tool_engine",
        lambda: pytest.fail("release identity must be checked before database"),
    )
    monkeypatch.setattr(
        announcement_tool,
        "_fallback_announcement_adapter",
        lambda *_args: pytest.fail("invalid release may not access provider"),
    )

    def blocked(_value):
        raise announcement_tool.QMTAnnouncementBlocked(
            "QMT_ANNOUNCEMENT_RESEARCH_RELEASE_IDENTITY_INVALID"
        )

    monkeypatch.setattr(
        announcement_tool, "_manual_research_build_sha", blocked
    )
    assert announcement_tool.main([
        "--research-recover-date", "2026-09-03",
        "--expected-build-sha", "2" * 40,
    ]) == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["reason_code"] == (
        "QMT_ANNOUNCEMENT_RESEARCH_RELEASE_IDENTITY_INVALID"
    )
    assert payload["execution_origin"] == "MANUAL_RESEARCH_RECOVERY"


def _bigqmt_capabilities():
    payload = {
        "status": "ok",
        "source": "gj_big_qmt_inner",
        "bridge_version": "bigqmt_inner_v2",
        "actions": ["announcement"],
        "strategy_identity_frozen": True,
        "strategy_identity_status": "BOUND",
    }
    for field in announcement_tool._BIGQMT_IDENTITY_FIELDS:
        payload.setdefault(field, f"proof-{field}")
    payload["strategy_identity_frozen"] = True
    payload["strategy_identity_status"] = "BOUND"
    return payload


def test_windows_auto_announcement_adapter_selects_bigqmt(monkeypatch):
    sentinel = object()
    monkeypatch.setattr(
        announcement_tool, "BigQmtAnnouncementAdapter", lambda: sentinel
    )
    assert _announcement_data_adapter("auto", platform_name="nt") is sentinel
    assert _announcement_data_adapter("bigqmt", platform_name="posix") is sentinel


def test_bigqmt_capture_forces_fresh_checkpoint_and_closed_session(monkeypatch):
    monkeypatch.setattr(
        announcement_tool,
        "authoritative_closed_trade_date",
        lambda _engine: "2026-08-28",
    )
    adapter = type("Adapter", (), {"force_fresh_capture": True})()

    assert _announcement_capture_options(
        adapter, engine=object(), no_resume=False
    ) == {
        "resume": False,
        "coverage_target_date": "2026-08-28",
    }


def test_bigqmt_announcement_adapter_preserves_xtdata_full_scope_contract(
    monkeypatch,
):
    capabilities = _bigqmt_capabilities()
    release_proof = {
        field: capabilities[field]
        for field in announcement_tool._BIGQMT_IDENTITY_FIELDS
    }

    class Bridge:
        calls = []

        @staticmethod
        def capabilities(*, timeout):
            Bridge.calls.append(("capabilities", timeout))
            return capabilities

        @staticmethod
        def announcement_capture(codes, **kwargs):
            Bridge.calls.append(("announcement", codes, kwargs))
            capture = {
                **capabilities,
                "action": "announcement",
                "source_method": "ContextInfo.get_market_data_ex_ori",
                "period": "announcement",
                "count": -1,
                "dividend_type": "none",
                "fill_data": False,
                "subscribe": False,
                "download_history": True,
                "requested_start_time": "20260801000000",
                "requested_end_time": "20260828210000",
                "requested_stock_count": 2,
                "requested_stock_set_sha256": (
                    announcement_tool._announcement_stock_set_sha256(codes)
                ),
                "observed_stock_count": 2,
                "observed_stock_set_sha256": (
                    announcement_tool._announcement_stock_set_sha256(codes)
                ),
                "observed_row_count": 0,
                "estimated_uncompressed_bytes": 0,
                "frames": {},
            }
            receipt = {
                field: capture.get(field)
                for field in announcement_tool._ANNOUNCEMENT_RECEIPT_FIELDS
            }
            capture["capture_receipt_sha256"] = __import__("hashlib").sha256(
                json.dumps(
                    receipt,
                    ensure_ascii=True,
                    sort_keys=True,
                    separators=(",", ":"),
                    allow_nan=False,
                ).encode("utf-8")
            ).hexdigest()
            return capture

        @staticmethod
        def announcement_frames(_capture):
            return {"000001.SZ": object(), "600000.SH": object()}

    adapter = BigQmtAnnouncementAdapter(
        bridge=Bridge,
        timeout=23,
        expected_build_sha="a" * 40,
        release_validator=lambda *_args, **_kwargs: release_proof,
    )
    adapter.connect_announcement_transport()
    for code in ("000001.SZ", "600000.SH"):
        adapter.download_history_data(
            code,
            period="announcement",
            start_time="20260801000000",
            end_time="20260828210000",
        )
    frames = adapter.get_market_data_ex(
        field_list=[],
        stock_list=["000001.SZ", "600000.SH"],
        period="announcement",
        start_time="20260801000000",
        end_time="20260828210000",
        count=-1,
        dividend_type="none",
        fill_data=False,
    )

    assert set(frames) == {"000001.SZ", "600000.SH"}
    assert Bridge.calls == [
        ("capabilities", 23),
        (
            "announcement",
            ["000001.SZ", "600000.SH"],
            {
                "start_date": "20260801000000",
                "end_date": "20260828210000",
                "download_history": True,
                "timeout": 23,
            },
        ),
    ]

    monkeypatch.setattr(
        Bridge,
        "announcement_frames",
        staticmethod(lambda _capture: {"000001.SZ": object()}),
    )
    partial = BigQmtAnnouncementAdapter(
        bridge=Bridge,
        timeout=23,
        expected_build_sha="a" * 40,
        release_validator=lambda *_args, **_kwargs: release_proof,
    )
    partial.connect_announcement_transport()
    for code in ("000001.SZ", "600000.SH"):
        partial.download_history_data(
            code,
            period="announcement",
            start_time="20260801000000",
            end_time="20260828210000",
        )
    with pytest.raises(RuntimeError, match="stock scope differs"):
        partial.get_market_data_ex(
            field_list=[],
            stock_list=["000001.SZ", "600000.SH"],
            period="announcement",
            start_time="20260801000000",
            end_time="20260828210000",
            count=-1,
            dividend_type="none",
            fill_data=False,
        )


@pytest.mark.parametrize("valid_identity", [True, False])
def test_bigqmt_missing_announcement_capability_requires_valid_release_identity(
    valid_identity,
):
    capabilities = {**_bigqmt_capabilities(), "actions": ["trading_calendar"]}
    validated = []

    class Bridge:
        @staticmethod
        def capabilities(*, timeout):
            return capabilities

    def validate(payload, **kwargs):
        validated.append(payload)
        if not valid_identity:
            raise RuntimeError("release identity differs")
        return dict(payload)

    adapter = BigQmtAnnouncementAdapter(
        bridge=Bridge, expected_build_sha="a" * 40, release_validator=validate,
    )
    assert not hasattr(adapter, "connect")
    with pytest.raises(RuntimeError) as exc:
        adapter.connect_announcement_transport()
    assert validated == [capabilities]
    assert announcement_tool._explicit_qmt_unavailability_reason(exc.value) == (
        "QMT_ANNOUNCEMENT_API_UNAVAILABLE" if valid_identity else ""
    )


@pytest.mark.parametrize("operation", ["capabilities", "announcement_capture"])
@pytest.mark.parametrize("typed_timeout", [True, False])
def test_bigqmt_only_actual_transport_timeout_authorizes_fallback(
    operation, typed_timeout,
):
    capabilities = _bigqmt_capabilities()

    def fail():
        error_type = TimeoutError if typed_timeout else RuntimeError
        raise error_type("transport timeout")

    class Bridge:
        @staticmethod
        def capabilities(*, timeout):
            if operation == "capabilities":
                fail()
            return capabilities

        @staticmethod
        def announcement_capture(*args, **kwargs):
            fail()

    adapter = BigQmtAnnouncementAdapter(
        bridge=Bridge, expected_build_sha="a" * 40,
        release_validator=lambda *_args, **_kwargs: capabilities,
    )
    with pytest.raises(RuntimeError if not typed_timeout else announcement_tool.QMTAnnouncementBlocked) as exc:
        adapter.connect_announcement_transport()
        adapter.download_history_data(
            "000001.SZ", period="announcement",
            start_time="20260801000000", end_time="20260828210000",
        )
        adapter.get_market_data_ex(
            field_list=[], stock_list=["000001.SZ"], period="announcement",
            start_time="20260801000000", end_time="20260828210000",
            count=-1, dividend_type="none", fill_data=False,
        )
    assert announcement_tool._explicit_qmt_unavailability_reason(exc.value) == (
        "QMT_ANNOUNCEMENT_PROVIDER_TIMEOUT" if typed_timeout else ""
    )


def test_bigqmt_release_validation_timeout_is_not_channel_unavailability():
    from server.common.qmt_announcement_pit import _connect_announcement_transport

    class Bridge:
        @staticmethod
        def capabilities(*, timeout):
            return {**_bigqmt_capabilities(), "actions": ["trading_calendar"]}

    def validate(*args, **kwargs):
        raise TimeoutError("release identity read timed out")

    adapter = BigQmtAnnouncementAdapter(
        bridge=Bridge, expected_build_sha="a" * 40, release_validator=validate,
    )
    with pytest.raises(TimeoutError) as exc:
        _connect_announcement_transport(adapter)
    assert announcement_tool._explicit_qmt_unavailability_reason(exc.value) == ""


def test_analysis_requires_exact_successful_capital_flow_and_terminal_qmt_task():
    now = datetime(2026, 8, 25, 18, 50)
    ready, reason = evaluate_strategy_pipeline_dependencies(
        "analysis_fast", [], now=now
    )
    assert ready is False
    assert reason == "qmt_announcement_pit:missing_or_duplicate"

    ready, reason = evaluate_strategy_pipeline_dependencies(
        "analysis_fast",
        [
            _dependency("qmt_announcement_pit", datetime(2026, 8, 25, 18, 20), "blocked"),
            _dependency("capital_flow_batch_fast", datetime(2026, 8, 25, 15, 20)),
        ],
        now=now,
    )
    assert ready is True
    assert reason == "ready"

    ready, reason = evaluate_strategy_pipeline_dependencies(
        "analysis_fast",
        [
            _dependency("qmt_announcement_pit", datetime(2026, 8, 25, 18, 20)),
            _dependency(
                "capital_flow_batch_fast",
                datetime(2026, 8, 25, 15, 20),
                "blocked",
            ),
        ],
        now=now,
    )
    assert ready is False
    assert reason == "capital_flow_batch_fast:not_success_today"


def test_governance_requires_analysis_to_have_run_after_qmt_terminal():
    now = datetime(2026, 8, 25, 22, 35)
    rows = [
        _dependency("qmt_announcement_pit", datetime(2026, 8, 25, 18, 20)),
        _dependency("capital_flow_batch_fast", datetime(2026, 8, 25, 15, 20)),
        _dependency("analysis_fast", datetime(2026, 8, 25, 18, 50)),
    ]
    assert evaluate_strategy_pipeline_dependencies(
        "strategy_governance_daily", rows, now=now
    ) == (True, "ready")
    rows[2]["last_triggered_at"] = datetime(2026, 8, 25, 18, 10)
    assert evaluate_strategy_pipeline_dependencies(
        "strategy_governance_daily", rows, now=now
    )[0] is False


@pytest.mark.parametrize("status", ("blocked", "failed", "timeout", "stopped"))
def test_governance_requires_successful_analysis_not_only_terminal(status):
    now = datetime(2026, 8, 25, 22, 35)
    rows = [
        _dependency("qmt_announcement_pit", datetime(2026, 8, 25, 18, 20)),
        _dependency("capital_flow_batch_fast", datetime(2026, 8, 25, 15, 20)),
        _dependency(
            "analysis_fast",
            datetime(2026, 8, 25, 22, 20),
            status,
        ),
    ]

    assert evaluate_strategy_pipeline_dependencies(
        "strategy_governance_daily", rows, now=now
    ) == (False, "analysis_fast:not_success_today")


def test_scheduler_maps_machine_complete_and_data_blocked_without_false_success():
    complete = json.dumps(_result(), ensure_ascii=False)
    blocked = json.dumps(_result("DATA_BLOCKED"), ensure_ascii=False)
    assert validate_task_result(json.loads(complete), 0) == "complete"
    assert validate_task_result(json.loads(blocked), 2) == "data_blocked"
    assert scheduler_output_status(TASK, complete, return_code=0) == "success"
    assert scheduler_output_status(TASK, blocked, return_code=2) == "blocked"
    assert scheduler_output_status(
        TASK, complete + "\n" + complete, return_code=0
    ) == "failed"
    assert scheduler_output_status(TASK, complete, return_code=2) == "failed"


def test_release_scheduler_requires_exact_target_bound_receipt():
    target = "2026-08-25"
    payload = {
        **_result(),
        "reason_code": "QMT_ANNOUNCEMENT_EXISTING_FULL_MARKET_COMPLETE",
        "mode": "validate-existing-complete-batch",
        "trade_date": target,
        "source": "qmt.announcement",
        "funding_eligible": True,
        "calendar_batch_id": "calendar-20260825",
        "calendar_manifest_hash": "d" * 64,
        "validation_run_uid": "1" * 32,
        "validation_build_sha": "2" * 40,
        "database_writes": False,
    }
    task = {
        **TASK,
        "_trigger_source": "release_catchup",
        "_release_target_date": target,
        "_scheduler_history_run_uid": "1" * 32,
        "_scheduler_expected_build_sha": "2" * 40,
    }
    output = json.dumps(payload, ensure_ascii=False)

    assert scheduler_output_status(task, output, return_code=0) == "success"
    assert scheduler_output_status(
        {**task, "_release_target_date": "2026-08-26"},
        output,
        return_code=0,
    ) == "failed"
    assert scheduler_output_status(
        {key: value for key, value in task.items() if key != "_release_target_date"},
        output,
        return_code=0,
    ) == "failed"
    assert scheduler_output_status(
        task,
        json.dumps(_result(), ensure_ascii=False),
        return_code=0,
    ) == "success"
    assert scheduler_output_status(
        task,
        json.dumps({**payload, "window_start": "invalid"}),
        return_code=0,
    ) == "failed"
    assert scheduler_output_status(
        task,
        json.dumps({**payload, "validation_build_sha": "3" * 40}),
        return_code=0,
    ) == "failed"


def test_same_day_release_capture_is_verified_and_replayable_next_day():
    task = {
        **TASK,
        "_trigger_source": "release_catchup",
        "_release_target_date": "2026-08-25",
    }
    output = json.dumps(_result())
    assert scheduler_output_status(task, output, return_code=0) == "success"
    for validation_time in (
        datetime(2026, 8, 25, 18, 26),
        datetime(2026, 8, 26, 3, 0),
    ):
        result = validate_scheduler_task_result(
            task,
            engine=object(),
            started_at=datetime(2026, 8, 25, 18, 20),
            now=validation_time,
            output=output,
        )
        assert result.checked and result.ok, result.message


@pytest.mark.parametrize(
    "mutation",
    [
        {"window_end": "2026-08-24"},
        {"window_start": "2026-07-25"},
        {"mode": "UNKNOWN_CAPTURE"},
        {"fact_cutoff_at": "2026-08-25T17:59:00",
         "received_at": "2026-08-25T18:04:00",
         "decision_at": "2026-08-25T18:04:00"},
        {"fact_cutoff_at": "2026-08-26T18:20:00",
         "received_at": "2026-08-26T18:25:00",
         "decision_at": "2026-08-26T18:25:00"},
    ],
)
def test_same_day_release_capture_rejects_window_and_cutoff_drift(mutation):
    task = {
        **TASK,
        "_trigger_source": "release_catchup",
        "_release_target_date": "2026-08-25",
    }
    output = json.dumps({**_result(), **mutation})
    assert scheduler_output_status(task, output, return_code=0) == "failed"
    result = validate_scheduler_task_result(
        task,
        engine=object(),
        started_at=datetime(2026, 8, 25, 18, 20),
        now=datetime(2026, 8, 26, 20),
        output=output,
    )
    assert result.checked and not result.ok


@pytest.mark.parametrize(
    ("started_at", "validation_time"),
    [
        (datetime(2026, 8, 26, 18, 20), datetime(2026, 8, 26, 18, 26)),
        (datetime(2026, 8, 25, 18, 20), datetime(2026, 8, 25, 18, 24)),
    ],
)
def test_release_capture_rejects_historical_execution_and_future_receipts(
    started_at, validation_time
):
    result = validate_scheduler_task_result(
        {**TASK, "_trigger_source": "release_catchup",
         "_release_target_date": "2026-08-25"},
        engine=object(),
        started_at=started_at,
        now=validation_time,
        output=json.dumps(_result()),
    )
    assert result.checked and not result.ok
    assert "capture target or time differs" in result.message


def test_same_day_postclose_checkpoint_resume_before_retry_start_is_accepted():
    """Reproduces 2026-12-08 #129467: checkpoint captured post-close, resumed later same day."""
    task = {
        **TASK,
        "_trigger_source": "release_catchup",
        "_release_target_date": "2026-08-25",
    }
    resumed = _result()  # fact_cutoff_at=18:20:00, received_at=18:25:00
    result = validate_scheduler_task_result(
        task,
        engine=object(),
        started_at=datetime(2026, 8, 25, 20, 12, 44),
        now=datetime(2026, 8, 25, 23, 30, 20),
        output=json.dumps(resumed),
    )
    assert result.checked and result.ok, result.message

    # Pre-close checkpoint capture must still fail closed even when resumed post-close.
    preclose = {
        **resumed,
        "batch_id": "qmt-ann-20260825T145500-contract",
        "fact_cutoff_at": "2026-08-25T14:55:00",
        "received_at": "2026-08-25T14:59:00",
        "decision_at": "2026-08-25T14:59:00",
        "capture_seconds": 240,
    }
    rejected = validate_scheduler_task_result(
        task,
        engine=object(),
        started_at=datetime(2026, 8, 25, 20, 12, 44),
        now=datetime(2026, 8, 25, 23, 30, 20),
        output=json.dumps(preclose),
    )
    assert rejected.checked and not rejected.ok
    assert "capture target or time differs" in rejected.message

    # Late-night same-day capture finishing after midnight (23:45 -> 00:05) must also pass.
    midnight_wrap = {
        **resumed,
        "batch_id": "qmt-ann-20260825T234600-contract",
        "fact_cutoff_at": "2026-08-25T23:46:00",
        "received_at": "2026-08-26T00:05:00",
        "decision_at": "2026-08-26T00:05:00",
        "capture_seconds": 1140,
    }
    wrapped = validate_scheduler_task_result(
        task,
        engine=object(),
        started_at=datetime(2026, 8, 25, 23, 45, 0),
        now=datetime(2026, 8, 26, 0, 30, 0),
        output=json.dumps(midnight_wrap),
    )
    assert wrapped.checked and wrapped.ok, wrapped.message


def test_historical_scheduler_keeps_exact_unknown_commit_blocked():
    target = "2026-11-06"
    task = {**TASK, "_trigger_source": "release_catchup", "_release_target_date": target}
    payload = {
        **announcement_tool._blocked(
            announcement_tool.PUBLISH_COMMIT_UNKNOWN,
            "db_phase=commit;error_type=OperationalError;mysql_errno=2013;"
            "connection_invalidated=true;commit_state=unknown",
        ),
        "mode": "HISTORICAL_RECONSTRUCTION_RECOVERY",
        "trade_date": target,
    }
    assert payload["database_writes"] is None
    assert scheduler_output_status(task, json.dumps(payload), return_code=2) == "blocked"
    assert scheduler_output_status(task, json.dumps(payload), return_code=0) == "failed"
    for altered in (
        {**payload, "trade_date": "2026-11-05"},
        {**payload, "mode": "validate-existing-complete-batch"},
        {**payload, "database_writes": False},
        {**payload, "database_writes": True},
        {**payload, "reason_code": "QMT_ANNOUNCEMENT_PUBLISH_DATABASE_ERROR"},
        {key: value for key, value in payload.items() if key != "database_writes"},
    ):
        assert scheduler_output_status(task, json.dumps(altered), return_code=2) == "failed"

    rolled_back = {
        **payload,
        "reason_code": "QMT_ANNOUNCEMENT_PUBLISH_DATABASE_ERROR",
        "database_writes": False,
    }
    assert scheduler_output_status(task, json.dumps(rolled_back), return_code=2) == "blocked"


def test_same_day_release_capture_does_not_promote_data_blocked():
    payload = {**_result("DATA_BLOCKED"), "window_start": "", "window_end": ""}
    task = {**TASK, "_trigger_source": "release_catchup",
            "_release_target_date": "2026-08-25"}
    assert scheduler_output_status(task, json.dumps(payload), return_code=2) == "blocked"


def test_scheduler_task_snapshot_restores_exact_predeploy_row(
    monkeypatch, tmp_path
):
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE st_scheduled_tasks (
                id INTEGER PRIMARY KEY,
                task_type TEXT NOT NULL,
                script_path TEXT NOT NULL,
                cron_time TEXT NOT NULL,
                enabled INTEGER NOT NULL
            )
        """))
        connection.execute(
            text("""
                INSERT INTO st_scheduled_tasks
                (id, task_type, script_path, cron_time, enabled)
                VALUES (7, :task_type, :script_path, '18:10', 0)
            """),
            {
                "task_type": TASK["task_type"],
                "script_path": TASK["script_path"],
            },
        )
    snapshot = tmp_path / "qmt-task-before.json"
    _write_snapshot(snapshot, _require_unique_task(engine))
    with engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE st_scheduled_tasks SET cron_time='18:20', enabled=1 "
                "WHERE id=7"
            )
        )
    with pytest.raises(RuntimeError, match="differs from sealed snapshot"):
        _verify_snapshot(engine, snapshot)
    monkeypatch.setattr(
        "tools.add_qmt_announcement_task.table_columns",
        lambda _engine: {"id", "task_type", "script_path", "cron_time", "enabled"},
    )
    assert _restore_snapshot(engine, snapshot)["action"] == (
        "restored_existing_task"
    )
    assert _verify_snapshot(engine, snapshot) == {
        "verified": True,
        "row_count": 1,
        "operation_row_count": 0,
    }


def test_qmt_cutover_snapshot_atomically_covers_all_five_operations_tasks(
    monkeypatch,
    tmp_path,
):
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE st_scheduled_tasks (
                id INTEGER PRIMARY KEY,
                task_type TEXT NOT NULL,
                script_path TEXT NOT NULL,
                cron_time TEXT NOT NULL,
                enabled INTEGER NOT NULL
            )
        """))
        connection.execute(
            text(
                "INSERT INTO st_scheduled_tasks "
                "(id, task_type, script_path, cron_time, enabled) "
                "VALUES (7, :task_type, :script_path, '18:10', 0)"
            ),
            {
                "task_type": TASK["task_type"],
                "script_path": TASK["script_path"],
            },
        )
        for index, task in enumerate(QMT_OPERATIONS_TASKS, 20):
            connection.execute(
                text(
                    "INSERT INTO st_scheduled_tasks "
                    "(id, task_type, script_path, cron_time, enabled) "
                    "VALUES (:id, :task_type, :script_path, :cron_time, 0)"
                ),
                {
                    "id": index,
                    "task_type": task["task_type"],
                    "script_path": task["script_path"],
                    "cron_time": task["cron_time"],
                },
            )
    snapshot = tmp_path / "all-qmt-tasks-before.json"
    _write_snapshot(
        snapshot,
        _require_unique_task(engine),
        _require_unique_operation_tasks(engine),
    )
    with engine.begin() as connection:
        connection.execute(
            text("UPDATE st_scheduled_tasks SET enabled=1, cron_time='23:59'")
        )
    monkeypatch.setattr(
        "tools.add_qmt_announcement_task.table_columns",
        lambda _engine: {
            "id", "task_type", "script_path", "cron_time", "enabled",
        },
    )

    restored = _restore_snapshot(engine, snapshot)

    assert restored["operation_row_count"] == 5
    assert set(restored["actions"]) == {
        TASK["task_type"],
        *(task["task_type"] for task in QMT_OPERATIONS_TASKS),
    }
    assert _verify_snapshot(engine, snapshot) == {
        "verified": True,
        "row_count": 1,
        "operation_row_count": 5,
    }
