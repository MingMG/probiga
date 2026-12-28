# -*- coding: utf-8 -*-
import hashlib
import inspect
import json
import threading
import tempfile
import unittest
from contextlib import ExitStack, contextmanager
from unittest.mock import MagicMock, patch
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, event, text as sql_text

from biz.notice import sync_notice_em
from server.api import scheduler_runtime
from server.api.routers import scheduler as scheduler_router
from server.common import release_data_readiness_contract as readiness_contract
from server.common import qmt_edge_release_receipt as qmt_release_coordination
from server.common.scheduler_validation import SchedulerValidationResult
from tools.qmt_announcement_task_contract import (
    TASK as QMT_ANNOUNCEMENT_TASK,
)


@pytest.fixture(autouse=True)
def _isolate_task_owner_lease_boundary(monkeypatch):
    """These worker tests mock audit/SQL; lease SQL has real-DB tests of its own."""
    class Leases(dict):
        def get(self, key, default=None):
            if key not in self:
                lease = MagicMock()
                lease.authorized.return_value = True
                lease.lost.is_set.return_value = False
                self[key] = lease
            return self[key]

    monkeypatch.setattr(scheduler_runtime, "_task_owner_leases", Leases())


def test_expired_exact_owner_lease_preserves_success_but_finishes_failed():
    """A dead/late owner must leave a terminal audit, never another phantom run."""
    uid = "d" * 32
    claimed_at = datetime(2026, 11, 1, 14, 36, 19)
    with _terminal_history_case(uid, now=claimed_at) as engine:
        with engine.begin() as connection:
            connection.execute(sql_text("UPDATE st_scheduled_task_history SET host_name=:host"),
                {"host": scheduler_runtime.gethostname()})
            original = scheduler_runtime._terminal_history_row(connection, uid)
            marker = scheduler_runtime.encode_task_owner_lease(original, claimed_at)
            connection.execute(sql_text("UPDATE st_scheduled_task_history SET output=:marker"),
                {"marker": marker})
        with patch.object(scheduler_runtime, "_now_shanghai_naive",
                return_value=claimed_at + timedelta(minutes=16)):
            scheduler_runtime._task_history_finish(engine, uid, status="success", duration=1,
                exit_code=0, output="source data was written", task_type="news_daily")
        with engine.connect() as connection:
            actual = scheduler_runtime._terminal_history_row(connection, uid)
            task_status = connection.execute(sql_text(
                "SELECT last_run_status FROM st_scheduled_tasks WHERE id=75")).scalar()
        assert actual["status"] == task_status == "failed"
        assert actual["finished_at"] is not None
        assert "TASK_OWNER_LEASE_EXPIRED" in actual["output"]
        journal = scheduler_runtime._terminal_journal()
        assert json.loads(journal.read(uid, "OBSERVED"))["outcome"]["status"] == "success"
        assert json.loads(journal.read(uid, "FAILED_FINALIZATION"))["outcome"]["status"] == "failed"
        assert journal.read(uid, "COMMITTED") is not None


@contextmanager
def _terminal_history_case(run_uid, *, task_id=75, task_type="news_daily", now=None,
                           daily_target=None):
    """Real SQLite claim/current-run CAS and private ordinary-user job logs."""
    from server.common import daily_delivery_control as control

    now = now or datetime(2026, 9, 7, 10, 23, 10)
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    event.listen(engine, "connect", lambda db, _: db.create_function(
        "NOW", 0, lambda: now.isoformat(" ")))
    control.privileged_migrate_daily_delivery_schema(engine)
    with engine.begin() as conn:
        conn.execute(sql_text("""CREATE TABLE st_scheduled_tasks (
            id INTEGER PRIMARY KEY,task_name TEXT,task_type TEXT,last_run_status TEXT,
            last_run_at DATETIME,last_triggered_at DATETIME,last_run_output TEXT,
            last_run_duration INTEGER,updated_at DATETIME)"""))
        conn.execute(sql_text("""CREATE TABLE st_scheduled_task_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,run_uid TEXT UNIQUE NOT NULL,
            task_id INTEGER,task_name TEXT,task_type TEXT,run_at DATETIME,
            finished_at DATETIME,status TEXT,duration INTEGER,exit_code INTEGER,
            host_name TEXT,scheduler_instance_id TEXT,build_sha TEXT,
            trigger_source TEXT,output TEXT)"""))
        values = dict(uid=run_uid, now=now, owner=scheduler_runtime._scheduler_instance_id,
                      task_id=task_id, task_type=task_type)
        conn.execute(sql_text("""INSERT INTO st_scheduled_tasks VALUES
            (:task_id,'briefing',:task_type,'running',:now,:now,NULL,NULL,:now)"""), values)
        conn.execute(sql_text("""INSERT INTO st_scheduled_task_history
            (run_uid,task_id,task_name,task_type,run_at,status,host_name,
             scheduler_instance_id,build_sha,trigger_source)
            VALUES (:uid,:task_id,'briefing',:task_type,:now,'running','MODEL-HOST',
                    :owner,'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','scheduled')"""), values)
    try:
        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            stack.enter_context(patch.dict("os.environ", {
                "PROBIGA_JOB_LOG_ROOT": directory, "PROBIGA_DEPLOYMENT_MODE": "development"}))
            stack.enter_context(patch.object(scheduler_runtime, "_now_shanghai_naive", return_value=now))
            for name in ("_pending_terminal_writes", "_terminal_run_identities",
                         "_terminal_stage_identities", "_terminal_session_identities",
                         "_terminal_session_expectations"):
                stack.enter_context(patch.object(scheduler_runtime, name, {}))
            if daily_target is not None:
                stack.enter_context(patch.object(control, "_control_now", return_value=now))
                attempt = control.start_daily_stage_attempt(
                    engine, scheduler_run_uid=run_uid, stage_name=task_type,
                    trade_date=daily_target, release_id="a" * 40,
                    strategy_release_id="b" * 64,
                    lease_owner=scheduler_runtime._scheduler_instance_id,
                )
                scheduler_runtime._terminal_stage_identities[run_uid] = (
                    scheduler_runtime._terminal_stage_identity(attempt))
                with engine.connect() as connection:
                    scheduler_runtime._terminal_session_identities[run_uid] = (
                        scheduler_runtime._terminal_session_identity(
                            scheduler_runtime._terminal_session_row(
                                connection, attempt["session_uid"])))
            yield engine
    finally:
        engine.dispose()


def _mock_daily_session(trade_date, *, release_id="a" * 40):
    from server.common.daily_delivery_control import daily_session_identity

    return {**daily_session_identity(trade_date, release_id), "id": 1,
            "strategy_release_id": "b" * 64, "started_at": f"{trade_date} 20:00:00"}


def _governance_not_ready_payload() -> dict:
    return {
        "status": "blocked",
        "orchestration_status": "NOT_READY",
        "reason_code": "INPUT_NOT_READY",
        "error_class": "NOT_READY",
        "retryable": True,
        "input_ready": False,
        "reason": "权威交易日数据尚未就绪",
        "blocking_stage": "input_readiness",
        "target_trade_date": "2026-08-21",
        "requested_trade_date": "",
        "input_trade_date": "2026-08-20",
        "allocations": [{
            "target_type": "CASH",
            "simulated_weight_pct": 100.0,
            "real_order_authority": False,
        }],
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }


def _terminal_reconcile_engine(
    *,
    task_output: str = "",
    history_output: str = "",
    active_history: bool = False,
    active_lease: bool = False,
):
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    started_at = datetime(2026, 9, 2, 0, 15, 52)
    with engine.begin() as connection:
        connection.execute(sql_text("""
            CREATE TABLE st_scheduled_tasks (
                id INTEGER PRIMARY KEY,
                task_type TEXT NOT NULL,
                last_run_status TEXT,
                last_run_at DATETIME,
                last_triggered_at DATETIME,
                last_run_output TEXT,
                last_run_duration INTEGER,
                updated_at DATETIME
            )
        """))
        connection.execute(sql_text("""
            CREATE TABLE st_scheduled_task_history (
                id INTEGER PRIMARY KEY,
                run_uid TEXT NOT NULL,
                task_id INTEGER NOT NULL,
                task_type TEXT NOT NULL,
                run_at DATETIME NOT NULL,
                finished_at DATETIME,
                status TEXT NOT NULL,
                duration INTEGER,
                exit_code INTEGER,
                host_name TEXT,
                scheduler_instance_id TEXT,
                build_sha TEXT,
                trigger_source TEXT,
                output TEXT
            )
        """))
        connection.execute(sql_text("""
            CREATE TABLE st_daily_delivery_session (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_uid TEXT NOT NULL,
                run_id TEXT NOT NULL,
                trade_date TEXT NOT NULL,
                release_id TEXT NOT NULL,
                strategy_release_id TEXT NOT NULL,
                status TEXT NOT NULL,
                latest_generation INTEGER NOT NULL DEFAULT 0,
                canonical_receipt_uid TEXT
            )
        """))
        connection.execute(sql_text("""
            CREATE TABLE st_daily_delivery_receipt (
                receipt_uid TEXT PRIMARY KEY,
                session_uid TEXT NOT NULL,
                generation INTEGER NOT NULL,
                status TEXT NOT NULL,
                scheduler_run_uid TEXT NOT NULL,
                stage_name TEXT NOT NULL,
                release_id TEXT NOT NULL,
                strategy_release_id TEXT NOT NULL,
                retryable INTEGER NOT NULL,
                receipt_json TEXT NOT NULL,
                receipt_sha256 TEXT NOT NULL
            )
        """))
        connection.execute(sql_text("""
            CREATE TABLE st_daily_stage_attempt (
                scheduler_run_uid TEXT,
                stage_name TEXT,
                status TEXT,
                lease_until DATETIME,
                fencing_token INTEGER
            )
        """))
        connection.execute(sql_text("""
            INSERT INTO st_scheduled_tasks
                (id,task_type,last_run_status,last_run_at,last_triggered_at,
                 last_run_output,last_run_duration,updated_at)
            VALUES
                (127,'qmt_announcement_pit','running',:started,:started,
                 :output,924,:started)
        """), {"started": started_at, "output": task_output})
        connection.execute(sql_text("""
            INSERT INTO st_scheduled_task_history
                (id,run_uid,task_id,task_type,run_at,finished_at,status,
                 duration,exit_code,host_name,scheduler_instance_id,
                 build_sha,trigger_source,output)
            VALUES
                (1,:run_uid,127,'qmt_announcement_pit',:started,:finished,
                 'blocked',905,2,'WIN','WIN-41816',:build,
                 'release_catchup',:output)
        """), {
            "run_uid": "c" * 32,
            "started": started_at,
            "finished": started_at + timedelta(minutes=15),
            "build": "a" * 40,
            "output": history_output,
        })
        if active_history:
            connection.execute(sql_text("""
                INSERT INTO st_scheduled_task_history
                    (id,run_uid,task_id,task_type,run_at,status,host_name,
                     scheduler_instance_id,build_sha,trigger_source,output)
                VALUES
                    (2,:run_uid,127,'qmt_announcement_pit',:started,'running',
                     'WIN','WIN-50000',:build,'scheduled','')
            """), {
                "run_uid": "d" * 32,
                "started": started_at + timedelta(days=1),
                "build": "b" * 40,
            })
        if active_lease:
            connection.execute(sql_text("""
                INSERT INTO st_daily_stage_attempt
                    (scheduler_run_uid,stage_name,status,lease_until,
                     fencing_token)
                VALUES
                    (:run_uid,'qmt_announcement_pit','RUNNING',:lease_until,9)
            """), {
                "run_uid": "e" * 32,
                "lease_until": datetime(2099, 1, 1),
            })
    row = {
        "id": 127,
        "task_type": "qmt_announcement_pit",
        "last_run_status": "running",
        "last_run_at": started_at,
        "last_triggered_at": started_at,
        "last_run_output": task_output,
    }
    return engine, row, started_at


class SchedulerRuntimeTest(unittest.TestCase):
    def tearDown(self):
        scheduler_runtime._scheduler_thread = None
        scheduler_runtime._scheduler_stop_event = None
        scheduler_runtime._task_semaphore = None
        scheduler_runtime._fast_lane_semaphore = None
        scheduler_runtime._bulk_history_semaphore = None
        scheduler_runtime._provider_maintenance_semaphore = None
        scheduler_runtime._quote_lane_semaphore = None
        scheduler_runtime._alert_lane_semaphore = None
        scheduler_runtime._delivery_lane_semaphore = None
        scheduler_runtime._running_procs.clear()
        scheduler_runtime._running_timeout_minutes.clear()
        scheduler_runtime._running_task_ids.clear()
        scheduler_runtime._core_running_task_ids.clear()
        scheduler_runtime._running_history_uids.clear()
        scheduler_runtime._pending_terminal_writes.clear()
        scheduler_runtime._terminal_run_identities.clear()
        scheduler_runtime._terminal_stage_identities.clear()
        scheduler_runtime._terminal_session_identities.clear()
        scheduler_runtime._terminal_session_expectations.clear()
        scheduler_runtime._terminal_worker_exited.clear()
        scheduler_runtime._stop_pending_task_ids.clear()
        scheduler_runtime._stop_requested_task_ids.clear()
        scheduler_runtime._service_stop_requested_task_ids.clear()
        scheduler_runtime._shutdown_owned_runs = None
        scheduler_runtime._scheduler_stopping = False
        scheduler_runtime._timeout_pending_task_ids.clear()
        scheduler_runtime._timeout_requested_task_ids.clear()
        scheduler_runtime._fast_lane_running_task_ids.clear()
        scheduler_runtime._bulk_history_running_task_ids.clear()
        scheduler_runtime._provider_maintenance_running_task_ids.clear()
        scheduler_runtime._quote_lane_running_task_ids.clear()
        scheduler_runtime._alert_lane_running_task_ids.clear()
        scheduler_runtime._delivery_lane_running_task_ids.clear()
        scheduler_runtime._exclusive_running_task_ids.clear()
        scheduler_runtime._task_history_ready_engines.clear()
        scheduler_runtime._history_cleanup_next_at = 0.0
        scheduler_router._quality_cache.clear()

    def test_start_embedded_scheduler_skips_when_disabled(self):
        with patch("server.api.scheduler_runtime.get_scheduler_runtime_config", return_value={
            "embedded_enabled": False,
            "max_concurrent_tasks": 1,
            "poll_seconds": 60,
        }), patch("server.api.scheduler_runtime.threading.Thread") as thread_cls:
            self.assertIsNone(scheduler_runtime.start_embedded_scheduler())

        thread_cls.assert_not_called()

    def test_failed_notice_collector_receipt_is_revalidated_without_refetch(self):
        target = "2026-09-01"
        receipt = sync_notice_em._notice_sync_result(
            started_at=datetime(2026, 9, 3, 0, 57, 27),
            finished_at=datetime(2026, 9, 3, 1, 30, 15),
            codes=["000001"],
            succeeded_codes=["000001"],
            nonempty_codes=[],
            failed_codes=[],
            failure_sample=[],
            written_rows=0,
            minimum_coverage=1.0,
            minimum_row_coverage=0.0,
            request_window_start=datetime(2026, 7, 18).date(),
            request_window_end=datetime(2026, 9, 2).date(),
            target_trade_date=datetime(2026, 9, 1).date(),
            batch_id="b" * 64,
        )
        receipt.pop("target_trade_date")
        receipt["result_sha256"] = sync_notice_em._sha256({
            key: value
            for key, value in receipt.items()
            if key != "result_sha256"
        })
        replay = json.dumps(receipt, ensure_ascii=False, sort_keys=True)
        row = {
            "id": 63,
            "task_name": "东财个股公告同步",
            "task_type": "notice_eastmoney",
            "last_run_status": "failed",
            "last_run_output": replay,
        }
        validation_row = {
            **row,
            "_scheduler_target_trade_date": target,
            "_scheduler_expected_build_sha": "a" * 40,
        }
        validated = SchedulerValidationResult(
            checked=True,
            ok=True,
            message="notice persisted batch verified",
        )
        uid = "9" * 32
        with _terminal_history_case(
            uid, task_id=63, task_type="notice_eastmoney",
            now=datetime(2026, 9, 3, 2, 0), daily_target=target,
        ) as engine, patch(
            "server.api.scheduler_runtime.validate_scheduler_task_result",
            return_value=validated,
        ) as validate, patch(
            "server.api.scheduler_runtime._scheduler_build_commit_sha",
            return_value="a" * 40,
        ), patch(
            "server.api.scheduler_runtime._task_history_finish",
            wraps=scheduler_runtime._task_history_finish,
        ) as history_finish, patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ) as update_task, patch(
            "server.api.scheduler_runtime.subprocess.Popen",
            side_effect=AssertionError("persisted receipt must not refetch"),
        ) as provider_child:
            mutations = []
            event.listen(engine, "before_cursor_execute", lambda connection, cursor, statement, *rest:
                         mutations.append((id(connection), statement))
                         if statement.startswith("UPDATE st_scheduled_task") else None)
            reused = scheduler_runtime._try_revalidate_existing_notice_receipt(
                row,
                validation_row,
                engine=engine,
                history_run_uid=uid,
                validation_started_at=datetime(2026, 9, 3, 2, 0),
                now=datetime(2026, 9, 3, 2, 0, 1),
            )
            with engine.connect() as connection:
                history = dict(connection.execute(sql_text(
                    "SELECT * FROM st_scheduled_task_history WHERE run_uid=:uid"
                ), {"uid": uid}).mappings().one())
                projection = connection.execute(sql_text(
                    "SELECT last_run_status,last_run_output FROM st_scheduled_tasks WHERE id=63"
                )).mappings().one()
            self.assertEqual(history["status"], "success")
            self.assertEqual(history["exit_code"], 0)
            self.assertIsNotNone(history["finished_at"])
            self.assertEqual(projection["last_run_status"], "success")
            self.assertEqual(projection["last_run_output"], history["output"])
            self.assertEqual(len(mutations), 2)
            self.assertEqual(mutations[0][0], mutations[1][0])
            self.assertIsNotNone(scheduler_runtime._terminal_journal().read(uid, "COMMITTED"))

        self.assertTrue(reused)
        provider_child.assert_not_called()
        update_task.assert_not_called()
        self.assertEqual(
            validate.call_args.kwargs["started_at"],
            datetime(2026, 9, 3, 0, 57, 27),
        )
        self.assertEqual(
            json.loads(validate.call_args.kwargs["output"]),
            receipt,
        )
        history_finish.assert_called_once()
        self.assertEqual(history_finish.call_args.args, (engine, uid))
        self.assertEqual(history_finish.call_args.kwargs["task_type"], "notice_eastmoney")
        self.assertEqual(history_finish.call_args.kwargs["duration"], 0)
        self.assertEqual(history_finish.call_args.kwargs["status"], "success")
        self.assertEqual(history_finish.call_args.kwargs["exit_code"], 0)
        history_output = history_finish.call_args.kwargs["output"]
        self.assertIn("probiga.scheduler-revalidated-input.v1", history_output)
        self.assertIn('"network_accessed":false', history_output)
        self.assertIn('"reused_persisted_result":true', history_output)
        self.assertEqual(history["output"], history_output)
        evidence = scheduler_runtime._history_validation_evidence(history_output)
        self.assertEqual(json.loads(evidence["replay_output"]), receipt)
        self.assertEqual(evidence["run_uid"], uid)
        self.assertEqual(evidence["build_sha"], "a" * 40)

        drifted = {
            **validation_row,
            "_scheduler_target_trade_date": "2026-09-02",
        }
        self.assertIsNone(
            scheduler_runtime._existing_notice_revalidation_candidate(
                row,
                drifted,
            )
        )

    def test_start_embedded_scheduler_starts_only_once(self):
        fake_thread = MagicMock()
        fake_thread.is_alive.return_value = True
        with patch("server.api.scheduler_runtime.get_scheduler_runtime_config", return_value={
            "embedded_enabled": True,
            "max_concurrent_tasks": 1,
            "poll_seconds": 60,
        }), patch("server.api.scheduler_runtime.threading.Thread", return_value=fake_thread) as thread_cls:
            first = scheduler_runtime.start_embedded_scheduler()
            second = scheduler_runtime.start_embedded_scheduler()

        self.assertIs(first, fake_thread)
        self.assertIs(second, fake_thread)
        thread_cls.assert_called_once()
        thread_kwargs = thread_cls.call_args.kwargs
        self.assertEqual(thread_kwargs["target"], scheduler_runtime._check_and_run_tasks)
        self.assertEqual(thread_kwargs["args"][0], "embedded")
        self.assertIs(thread_kwargs["args"][1], scheduler_runtime._scheduler_stop_event)
        self.assertTrue(thread_kwargs["daemon"])
        self.assertEqual(thread_kwargs["name"], "scheduler-daemon")
        fake_thread.start.assert_called_once()

    def test_stop_embedded_scheduler_signals_and_joins_thread(self):
        fake_thread = MagicMock()
        fake_thread.is_alive.side_effect = [True, False]
        stop_event = threading.Event()
        scheduler_runtime._scheduler_thread = fake_thread
        scheduler_runtime._scheduler_stop_event = stop_event

        try:
            scheduler_runtime.stop_embedded_scheduler(timeout_seconds=0.2)

            self.assertTrue(stop_event.is_set())
            fake_thread.join.assert_called_once_with(timeout=0.2)
            self.assertIsNone(scheduler_runtime._scheduler_thread)
            self.assertIsNone(scheduler_runtime._scheduler_stop_event)
            self.assertTrue(scheduler_runtime._scheduler_stopping)
        finally:
            with scheduler_runtime._running_lock:
                scheduler_runtime._scheduler_stopping = False

    def test_embedded_loop_does_not_claim_after_shutdown_starts(self):
        stop_event = MagicMock()
        stop_event.is_set.return_value = False
        engine = MagicMock()
        result = MagicMock()
        result.keys.return_value = [
            "id", "task_name", "task_type", "script_path", "script_args",
            "cron_time", "interval_minutes", "enabled", "date_param",
            "last_run_at", "last_triggered_at", "last_run_status",
            "last_run_duration", "last_run_output",
        ]
        result.fetchall.return_value = [(
            809, "due task", "news_daily", "biz/news/sync_news.py", "",
            "00:00", 1, 1, "", None, None, "", 0, "",
        )]
        engine.connect.return_value.__enter__.return_value.execute.return_value = result
        with scheduler_runtime._running_lock:
            scheduler_runtime._scheduler_stopping = True
        try:
            with patch(
                "server.api.scheduler_runtime.get_engine", return_value=engine,
            ), patch(
                "server.api.scheduler_runtime.get_scheduler_runtime_config",
                return_value={"poll_seconds": 15, "max_concurrent_tasks": 1},
            ), patch(
                "server.api.scheduler_runtime._qmt_windows_loop_activation_ready",
                return_value=(True, "ready"),
            ), patch(
                "server.api.scheduler_runtime._write_scheduler_heartbeat",
            ), patch(
                "server.api.scheduler_runtime._standalone_heartbeat_allows_dispatch",
                return_value=(True, {"errors": []}),
            ), patch(
                "server.api.scheduler_runtime._cleanup_stale_running_tasks",
            ), patch(
                "server.api.scheduler_runtime._maybe_cleanup_history",
            ), patch(
                "server.api.scheduler_runtime._attach_daily_recovery_targets",
            ), patch(
                "server.api.scheduler_runtime._release_catchup_disabled_for_deferred_database",
                return_value=True,
            ), patch(
                "server.api.scheduler_runtime._qmt_windows_dispatch_preflight",
                return_value=(True, "ready"),
            ), patch(
                "server.api.scheduler_runtime._release_build_catchup_allowed",
                return_value=False,
            ), patch(
                "server.api.scheduler_runtime._release_build_catchup_pending",
                return_value=False,
            ), patch(
                "server.api.scheduler_runtime._should_skip_task_for_host",
                return_value=False,
            ), patch(
                "server.api.scheduler_runtime._strategy_pipeline_dependencies_ready",
                return_value=(True, "ready"),
            ), patch(
                "server.api.scheduler_runtime._should_skip_non_trading_day",
                return_value=False,
            ), patch(
                "server.api.scheduler_runtime._should_skip_outside_intraday_window",
                return_value=False,
            ), patch(
                "server.api.scheduler_runtime._claim_task_run",
            ) as claim, patch(
                "server.api.scheduler_runtime._task_history_start",
            ) as history_start, patch(
                "server.api.scheduler_runtime.threading.Thread",
            ) as thread_cls:
                scheduler_runtime._check_and_run_tasks(
                    mode="embedded", stop_event=stop_event,
                )
        finally:
            with scheduler_runtime._running_lock:
                scheduler_runtime._scheduler_stopping = False

        claim.assert_not_called()
        history_start.assert_not_called()
        thread_cls.assert_not_called()

    def test_standalone_scheduler_accepts_external_stop_event(self):
        stop_event = threading.Event()
        with patch(
            "server.api.scheduler_runtime.get_scheduler_runtime_config",
            return_value={"max_concurrent_tasks": 1, "poll_seconds": 60},
        ), patch(
            "server.api.scheduler_runtime._check_and_run_tasks"
        ) as scheduler_loop:
            scheduler_runtime.run_scheduler_forever(stop_event=stop_event)

        scheduler_loop.assert_called_once_with(
            mode="standalone",
            stop_event=stop_event,
        )

    def test_scheduler_runtime_info_reports_runtime_limits(self):
        fake_thread = MagicMock()
        fake_thread.is_alive.return_value = True
        scheduler_runtime._scheduler_thread = fake_thread
        with patch("server.api.scheduler_runtime.get_scheduler_runtime_config", return_value={
            "embedded_enabled": True,
            "max_concurrent_tasks": 2,
            "poll_seconds": 45,
        }), patch("server.api.scheduler_runtime.get_api_mysql_pool_config", return_value={
            "pool_size": 3,
            "max_overflow": 1,
            "pool_recycle": 1800,
        }):
            self.assertEqual(
                scheduler_runtime.scheduler_runtime_info(),
                {
                    "embedded_scheduler_enabled": True,
                    "embedded_scheduler_running": True,
                    "scheduler_max_concurrent_tasks": 2,
                    "scheduler_quote_lane_tasks": 1,
                    "scheduler_alert_lane_tasks": 1,
                    "scheduler_delivery_lane_tasks": 1,
                    "scheduler_poll_seconds": 45,
                    "api_mysql_pool_size": 3,
                    "api_mysql_max_overflow": 1,
                    "api_mysql_pool_recycle": 1800,
                },
            )

    def test_linux_scheduler_heartbeat_binds_build_and_executor_role(self):
        engine = MagicMock()
        connection = engine.begin.return_value.__enter__.return_value
        build_sha = "a" * 40
        with patch(
            "server.api.scheduler_runtime.get_scheduler_runtime_config",
            return_value={"poll_seconds": 30, "max_concurrent_tasks": 2},
        ), patch(
            "server.api.scheduler_runtime.os.name", "posix"
        ), patch.dict(
            "server.api.scheduler_runtime.os.environ",
            {"PROBIGA_BUILD_COMMIT_SHA": build_sha},
            clear=False,
        ):
            scheduler_runtime._write_scheduler_heartbeat(engine, "standalone")

        sql = str(connection.execute.call_args.args[0])
        params = connection.execute.call_args.args[1]
        self.assertIn("build_sha", sql)
        self.assertIn("executor_role", sql)
        self.assertEqual(params["build_sha"], build_sha)
        self.assertEqual(params["executor_role"], "linux_standalone")
        self.assertNotIn("CREATE TABLE", sql.upper())

    def test_standalone_dispatch_authority_rejects_duplicate_fresh_executors(self):
        engine = MagicMock()
        connection = engine.connect.return_value.__enter__.return_value
        build_sha = "a" * 40
        common = {
            "mode": "standalone",
            "host_name": "scheduler-host",
            "build_sha": build_sha,
            "executor_role": "linux_standalone",
            "started_at": datetime(2026, 8, 25, 9, 0),
            "heartbeat_at": datetime(2026, 8, 25, 9, 1),
            "heartbeat_age_seconds": 1,
            "poll_seconds": 30,
            "max_concurrent_tasks": 2,
        }
        connection.execute.return_value.mappings.return_value = [
            {
                **common,
                "instance_id": "scheduler-host-123",
                "pid": 123,
            },
            {
                **common,
                "instance_id": "scheduler-host-456",
                "pid": 456,
            },
        ]
        with patch(
            "server.api.scheduler_runtime.os.name", "posix"
        ), patch(
            "server.api.scheduler_runtime.os.getpid", return_value=123
        ), patch(
            "server.api.scheduler_runtime.gethostname",
            return_value="scheduler-host",
        ), patch.dict(
            "server.api.scheduler_runtime.os.environ",
            {"PROBIGA_BUILD_COMMIT_SHA": build_sha},
            clear=False,
        ):
            passed, detail = scheduler_runtime._standalone_heartbeat_allows_dispatch(
                engine,
                "standalone",
            )

        self.assertFalse(passed)
        self.assertIn("fresh_heartbeat_not_unique", detail["errors"])
        self.assertEqual(detail["fresh_row_count"], 2)

    def test_standalone_heartbeat_write_failure_prevents_all_dispatch(self):
        stop_event = MagicMock()
        stop_event.is_set.return_value = False
        stop_event.wait.return_value = True
        engine = MagicMock()
        with patch(
            "server.api.scheduler_runtime._catchup_on_startup"
        ), patch(
            "server.api.scheduler_runtime.get_engine", return_value=engine
        ), patch(
            "server.api.scheduler_runtime.get_scheduler_runtime_config",
            return_value={"poll_seconds": 15, "max_concurrent_tasks": 1},
        ), patch(
            "server.api.scheduler_runtime._write_scheduler_heartbeat",
            side_effect=RuntimeError("heartbeat unavailable"),
        ), patch(
            "server.api.scheduler_runtime._cleanup_stale_running_tasks"
        ) as stale_cleanup, patch(
            "server.api.scheduler_runtime._maybe_cleanup_history"
        ) as cleanup_history, patch(
            "server.api.scheduler_runtime._claim_task_run"
        ) as claim, patch(
            "server.api.scheduler_runtime.threading.Thread"
        ) as thread_cls:
            scheduler_runtime._check_and_run_tasks(
                mode="standalone",
                stop_event=stop_event,
            )

        cleanup_history.assert_not_called()
        stale_cleanup.assert_not_called()
        claim.assert_not_called()
        thread_cls.assert_not_called()
        engine.connect.assert_not_called()

    def test_standalone_duplicate_identity_prevents_claim_and_worker(self):
        stop_event = MagicMock()
        stop_event.is_set.return_value = False
        stop_event.wait.return_value = True
        engine = MagicMock()
        with patch(
            "server.api.scheduler_runtime._catchup_on_startup"
        ), patch(
            "server.api.scheduler_runtime.get_engine", return_value=engine
        ), patch(
            "server.api.scheduler_runtime.get_scheduler_runtime_config",
            return_value={"poll_seconds": 15, "max_concurrent_tasks": 1},
        ), patch(
            "server.api.scheduler_runtime._write_scheduler_heartbeat"
        ), patch(
            "server.api.scheduler_runtime._standalone_heartbeat_allows_dispatch",
            return_value=(
                False,
                {"errors": ["fresh_heartbeat_not_unique"]},
            ),
        ), patch(
            "server.api.scheduler_runtime._cleanup_stale_running_tasks"
        ) as stale_cleanup, patch(
            "server.api.scheduler_runtime._maybe_cleanup_history"
        ) as cleanup_history, patch(
            "server.api.scheduler_runtime._claim_task_run"
        ) as claim, patch(
            "server.api.scheduler_runtime.threading.Thread"
        ) as thread_cls:
            scheduler_runtime._check_and_run_tasks(
                mode="standalone",
                stop_event=stop_event,
            )

        cleanup_history.assert_not_called()
        stale_cleanup.assert_not_called()
        claim.assert_not_called()
        thread_cls.assert_not_called()
        engine.connect.assert_not_called()

    def test_standalone_authority_rejects_malformed_future_heartbeat(self):
        engine = MagicMock()
        connection = engine.connect.return_value.__enter__.return_value
        build_sha = "a" * 40
        common = {
            "mode": "standalone",
            "host_name": "scheduler-host",
            "build_sha": build_sha,
            "executor_role": "linux_standalone",
            "started_at": datetime(2026, 8, 25, 9, 0),
            "heartbeat_at": datetime(2026, 8, 25, 9, 1),
            "poll_seconds": 30,
            "max_concurrent_tasks": 2,
        }
        connection.execute.return_value.mappings.return_value = [
            {
                **common,
                "instance_id": "scheduler-host-123",
                "pid": 123,
                "heartbeat_age_seconds": 1,
            },
            {
                **common,
                "instance_id": "other-host-456",
                "host_name": "other-host",
                "pid": 456,
                "heartbeat_age_seconds": -60,
                "poll_seconds": None,
            },
        ]
        with patch(
            "server.api.scheduler_runtime.os.name", "posix"
        ), patch(
            "server.api.scheduler_runtime.os.getpid", return_value=123
        ), patch(
            "server.api.scheduler_runtime.gethostname",
            return_value="scheduler-host",
        ), patch(
            "server.api.scheduler_runtime.get_scheduler_runtime_config",
            return_value={"poll_seconds": 30, "max_concurrent_tasks": 2},
        ), patch.dict(
            "server.api.scheduler_runtime.os.environ",
            {"PROBIGA_BUILD_COMMIT_SHA": build_sha},
            clear=False,
        ):
            passed, detail = scheduler_runtime._standalone_heartbeat_allows_dispatch(
                engine,
                "standalone",
            )

        self.assertFalse(passed)
        self.assertIn("future_heartbeat_present", detail["errors"])
        self.assertEqual(detail["future_row_count"], 1)

    def test_standalone_authority_requires_exact_configured_poll(self):
        engine = MagicMock()
        connection = engine.connect.return_value.__enter__.return_value
        build_sha = "a" * 40
        row = {
            "instance_id": "scheduler-host-123",
            "mode": "standalone",
            "host_name": "scheduler-host",
            "pid": 123,
            "build_sha": build_sha,
            "executor_role": "linux_standalone",
            "started_at": datetime(2026, 8, 25, 9, 0),
            "heartbeat_at": datetime(2026, 8, 25, 9, 1),
            "heartbeat_age_seconds": 1,
            "poll_seconds": 30,
            "max_concurrent_tasks": 2,
        }
        connection.execute.return_value.mappings.return_value = [row]
        with patch(
            "server.api.scheduler_runtime.os.name", "posix"
        ), patch(
            "server.api.scheduler_runtime.os.getpid", return_value=123
        ), patch(
            "server.api.scheduler_runtime.gethostname",
            return_value="scheduler-host",
        ), patch(
            "server.api.scheduler_runtime.get_scheduler_runtime_config",
            return_value={"poll_seconds": 30, "max_concurrent_tasks": 2},
        ), patch.dict(
            "server.api.scheduler_runtime.os.environ",
            {"PROBIGA_BUILD_COMMIT_SHA": build_sha},
            clear=False,
        ):
            passed, detail = scheduler_runtime._standalone_heartbeat_allows_dispatch(
                engine,
                "standalone",
            )
            row["poll_seconds"] = 60
            rejected, mismatch = (
                scheduler_runtime._standalone_heartbeat_allows_dispatch(
                    engine,
                    "standalone",
                )
            )

        self.assertTrue(passed, detail)
        self.assertFalse(rejected)
        self.assertIn("poll_seconds_mismatch", mismatch["errors"])

    def test_scheduled_claim_without_audit_row_never_starts_worker(self):
        def attach_target(_engine, rows, *, now):
            for row in rows:
                row["_scheduler_target_available"] = True
                row["_scheduler_target_trade_date"] = (now - timedelta(days=1)).date().isoformat()
            return True

        stop_event = MagicMock()
        stop_event.is_set.return_value = False
        stop_event.wait.return_value = True
        engine = MagicMock()
        result = MagicMock()
        result.keys.return_value = [
            "id",
            "task_name",
            "task_type",
            "script_path",
            "script_args",
            "cron_time",
            "interval_minutes",
            "enabled",
            "date_param",
            "last_run_at",
            "last_triggered_at",
            "last_run_status",
            "last_run_duration",
        ]
        result.fetchall.return_value = [
            (
                901,
                "audited task",
                "analysis_fast",
                "biz/analysis/sync_analysis_fast.py",
                "",
                "00:00",
                1,
                1,
                "",
                None,
                None,
                "",
                0,
            )
        ]
        engine.connect.return_value.__enter__.return_value.execute.return_value = result
        with patch(
            "server.api.scheduler_runtime.get_engine", return_value=engine
        ), patch(
            "server.api.scheduler_runtime._attach_daily_recovery_targets",
            side_effect=attach_target,
        ), patch(
            "server.api.scheduler_runtime.get_scheduler_runtime_config",
            return_value={"poll_seconds": 15, "max_concurrent_tasks": 1},
        ), patch(
            "server.api.scheduler_runtime._write_scheduler_heartbeat"
        ), patch(
            "server.api.scheduler_runtime._standalone_heartbeat_allows_dispatch",
            return_value=(True, {"errors": []}),
        ), patch(
            "server.api.scheduler_runtime._cleanup_stale_running_tasks"
        ), patch(
            "server.api.scheduler_runtime._maybe_cleanup_history"
        ), patch(
            "server.api.scheduler_runtime._should_skip_task_for_host",
            return_value=False,
        ), patch(
            "server.api.scheduler_runtime._strategy_pipeline_dependencies_ready",
            return_value=(True, "ready"),
        ), patch(
            "server.api.scheduler_runtime._release_build_catchup_pending",
            return_value=False,
        ), patch(
            "server.api.scheduler_runtime._should_skip_non_trading_day",
            return_value=False,
        ), patch(
            "server.api.scheduler_runtime._should_skip_outside_intraday_window",
            return_value=False,
        ), patch(
            "server.api.scheduler_runtime._scheduler_lane_has_capacity",
            return_value=True,
        ), patch(
            "server.api.scheduler_runtime._claim_task_run",
            return_value=True,
        ), patch(
            "server.api.scheduler_runtime._task_history_start",
            return_value=None,
        ), patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ) as update_task, patch(
            "server.api.scheduler_runtime.threading.Thread"
        ) as thread_cls:
            scheduler_runtime._check_and_run_tasks(
                mode="standalone",
                stop_event=stop_event,
            )

        thread_cls.assert_not_called()
        self.assertEqual(
            update_task.call_args.args[2]["last_run_status"],
            "failed",
        )
        self.assertNotIn(901, scheduler_runtime._running_task_ids)

    def test_scheduler_heartbeat_never_labels_unconfigured_windows_as_qmt_edge(self):
        with patch(
            "server.api.scheduler_runtime.os.name", "nt"
        ), patch.dict(
            "server.api.scheduler_runtime.os.environ", {}, clear=True
        ):
            self.assertEqual(
                scheduler_runtime._scheduler_executor_role("standalone"),
                "unclassified_scheduler",
            )
            self.assertEqual(
                scheduler_runtime._scheduler_build_commit_sha(), "0" * 40
            )

    def test_manual_launch_rejects_task_owned_by_other_host_before_claim(self):
        row = {
            "id": 801,
            "task_name": "Windows QMT task",
            "task_type": "qmt_local_history_2024",
            "enabled": 1,
        }
        with patch(
            "server.api.scheduler_runtime._should_skip_task_for_host",
            return_value=True,
        ), patch(
            "server.api.scheduler_runtime._claim_task_run"
        ) as claim, patch(
            "server.api.scheduler_runtime.threading.Thread"
        ) as thread_cls:
            result = scheduler_runtime.launch_scheduler_task(
                row,
                root=Path("E:/fake"),
                engine=MagicMock(),
            )

        self.assertEqual(result["status"], "delegated_to_other_host")
        self.assertFalse(result["accepted"])
        claim.assert_not_called()
        thread_cls.assert_not_called()

    def test_production_manual_launch_requires_release_build_identity(self):
        row = {
            "id": 802,
            "task_name": "Linux task",
            "task_type": "analysis_fast",
            "enabled": 1,
        }
        with patch(
            "server.api.scheduler_runtime._should_skip_task_for_host",
            return_value=False,
        ), patch.dict(
            "server.api.scheduler_runtime.os.environ",
            {"PROBIGA_DEPLOYMENT_MODE": "production"},
            clear=True,
        ), patch(
            "server.api.scheduler_runtime._claim_task_run"
        ) as claim:
            result = scheduler_runtime.launch_scheduler_task(
                row,
                root=Path("E:/fake"),
                engine=MagicMock(),
            )

        self.assertEqual(result["status"], "build_identity_unavailable")
        self.assertFalse(result["accepted"])
        claim.assert_not_called()

    def test_manual_launch_rejects_shutdown_before_claim(self):
        row = {
            "id": 807,
            "task_name": "manual task",
            "task_type": "trading_v3_research_pool",
            "enabled": 1,
        }
        with scheduler_runtime._running_lock:
            scheduler_runtime._scheduler_stopping = True
        try:
            with patch(
                "server.api.scheduler_runtime._should_skip_task_for_host",
                return_value=False,
            ), patch(
                "server.api.scheduler_runtime._claim_task_run",
            ) as claim, patch(
                "server.api.scheduler_runtime._task_history_start",
            ) as history_start:
                result = scheduler_runtime.launch_scheduler_task(
                    row,
                    root=Path("E:/fake"),
                    engine=MagicMock(),
                )
        finally:
            with scheduler_runtime._running_lock:
                scheduler_runtime._scheduler_stopping = False

        self.assertEqual(result["status"], "scheduler_stopping")
        self.assertFalse(result["accepted"])
        claim.assert_not_called()
        history_start.assert_not_called()

    def test_manual_launch_cannot_consume_reserved_core_capacity(self):
        row = {
            "id": 34,
            "task_name": "sector heat",
            "task_type": "sector_heat_east",
            "enabled": 1,
        }
        scheduler_runtime._running_task_ids.add(63)
        with patch(
            "server.api.scheduler_runtime.scheduler_task_owned_by_current_host",
            return_value=True,
        ), patch.dict(
            "server.api.scheduler_runtime.os.environ", {}, clear=True,
        ), patch(
            "server.api.scheduler_runtime.get_scheduler_runtime_config",
            return_value={"max_concurrent_tasks": 2},
        ), patch(
            "server.api.scheduler_runtime._claim_task_run",
        ) as claim, patch(
            "server.api.scheduler_runtime._task_history_start",
        ) as history_start, patch(
            "server.api.scheduler_runtime.threading.Thread",
        ) as thread_cls:
            result = scheduler_runtime.launch_scheduler_task(
                row, root=Path("E:/fake"), engine=MagicMock(),
            )

        self.assertEqual(result, {
            "accepted": False,
            "status": "capacity_full",
            "task_id": 34,
            "task_name": "sector heat",
            "job_id": "",
        })
        self.assertEqual(scheduler_runtime._running_task_ids, {63})
        claim.assert_not_called()
        history_start.assert_not_called()
        thread_cls.assert_not_called()

    def test_scheduler_run_api_uses_claimed_audited_launcher(self):
        row = {
            "id": 803,
            "task_name": "audited task",
            "task_type": "news_daily",
            "enabled": 1,
        }
        expected = {
            "accepted": True,
            "status": "running",
            "task_id": 803,
        }
        engine = MagicMock()
        with patch.object(
            scheduler_router,
            "_read_sql",
            return_value=[row],
        ), patch.object(
            scheduler_router,
            "get_engine",
            return_value=engine,
        ), patch.object(
            scheduler_router,
            "launch_scheduler_task",
            return_value=expected,
        ) as launch:
            result = scheduler_router.run_task_now(803)

        self.assertEqual(result, expected)
        self.assertEqual(launch.call_args.args[0], row)
        self.assertIs(launch.call_args.kwargs["engine"], engine)

    def test_scheduler_run_api_rejects_automatic_daily_result_tasks(self):
        for task_type in ("analysis_fast", "final_pool_wecom_delivery"):
            row = {
                "id": 806,
                "task_name": "automatic daily task",
                "task_type": task_type,
                "enabled": 1,
            }
            with patch.object(
                scheduler_router,
                "_read_sql",
                return_value=[row],
            ), patch.object(
                scheduler_router,
                "launch_scheduler_task",
            ) as launch:
                with self.assertRaisesRegex(Exception, "禁止手工运行"):
                    scheduler_router.run_task_now(806)
            launch.assert_not_called()

    def test_scheduler_stop_api_cannot_mutate_other_host_task(self):
        row = {
            "id": 804,
            "task_name": "Windows QMT task",
            "task_type": "qmt_local_history_2024",
            "script_path": "tools/run_guojin_qmt_full_market_history.py",
            "last_run_status": "running",
        }
        with patch.object(
            scheduler_router,
            "_read_sql",
            return_value=[row],
        ), patch.object(
            scheduler_router,
            "scheduler_task_owned_by_current_host",
            return_value=False,
        ), patch.object(
            scheduler_router,
            "update_scheduler_task",
        ) as update_task:
            result = scheduler_router.stop_task(804)

        self.assertEqual(result["status"], "delegated_to_other_host")
        self.assertFalse(result["process_killed"])
        update_task.assert_not_called()

    def test_scheduler_stop_api_refuses_same_host_foreign_process(self):
        row = {
            "id": 805,
            "task_name": "standalone-owned task",
            "task_type": "analysis_fast",
            "script_path": "tools/run_analysis_fast.py",
            "last_run_status": "running",
        }
        expected = {
            "accepted": False,
            "status": "not_owned_by_api_process",
            "task_id": 805,
            "process_killed": False,
        }
        with patch.object(
            scheduler_router, "_read_sql", return_value=[row]
        ), patch.object(
            scheduler_router,
            "scheduler_task_owned_by_current_host",
            return_value=True,
        ), patch.object(
            scheduler_router,
            "request_stop_owned_scheduler_task",
            return_value=expected,
        ) as request_stop, patch.object(
            scheduler_router, "update_scheduler_task"
        ) as update_task:
            result = scheduler_router.stop_task(805)

        self.assertEqual(result["status"], "not_owned_by_api_process")
        self.assertFalse(result["accepted"])
        request_stop.assert_called_once_with(805)
        update_task.assert_not_called()

    def test_stop_request_requires_exact_live_api_child_and_audit_uid(self):
        scheduler_runtime._running_task_ids.add(806)

        result = scheduler_runtime.request_stop_owned_scheduler_task(806)

        self.assertEqual(result["status"], "not_owned_by_api_process")
        self.assertFalse(result["accepted"])
        self.assertNotIn(806, scheduler_runtime._stop_requested_task_ids)

    def test_stop_request_kill_failure_keeps_owner_state_and_clears_request(self):
        task_id = 807
        proc = MagicMock()
        proc.poll.return_value = None
        scheduler_runtime._running_task_ids.add(task_id)
        scheduler_runtime._running_procs[task_id] = proc
        scheduler_runtime._running_history_uids[task_id] = "run-807"

        with patch(
            "server.api.scheduler_runtime._terminate_process_and_confirm",
            return_value=False,
        ):
            result = scheduler_runtime.request_stop_owned_scheduler_task(task_id)

        self.assertEqual(result["status"], "stop_not_confirmed")
        self.assertFalse(result["accepted"])
        self.assertIs(scheduler_runtime._running_procs[task_id], proc)
        self.assertIn(task_id, scheduler_runtime._running_task_ids)
        self.assertNotIn(task_id, scheduler_runtime._stop_pending_task_ids)
        self.assertNotIn(task_id, scheduler_runtime._stop_requested_task_ids)

    def test_stop_request_confirmed_keeps_worker_as_terminal_state_writer(self):
        task_id = 808
        proc = MagicMock()
        proc.poll.return_value = None
        scheduler_runtime._running_task_ids.add(task_id)
        scheduler_runtime._running_procs[task_id] = proc
        scheduler_runtime._running_history_uids[task_id] = "run-808"

        with patch(
            "server.api.scheduler_runtime._terminate_process_and_confirm",
            return_value=True,
        ) as terminate:
            result = scheduler_runtime.request_stop_owned_scheduler_task(task_id)

        self.assertEqual(result["status"], "stop_requested")
        self.assertTrue(result["accepted"])
        self.assertEqual(result["job_id"], "run-808")
        self.assertTrue(result["process_killed"])
        self.assertIn(task_id, scheduler_runtime._stop_requested_task_ids)
        self.assertIs(scheduler_runtime._running_procs[task_id], proc)
        terminate.assert_called_once_with(proc, timeout_seconds=5.0)

    def test_stop_confirmation_race_does_not_relabel_natural_completion(self):
        task_id = 811
        proc = MagicMock()
        proc.poll.return_value = None
        scheduler_runtime._running_task_ids.add(task_id)
        scheduler_runtime._running_procs[task_id] = proc
        scheduler_runtime._running_history_uids[task_id] = "run-811"

        def finish_naturally(_proc, *, timeout_seconds):
            self.assertIs(_proc, proc)
            self.assertEqual(timeout_seconds, 5.0)
            with scheduler_runtime._running_lock:
                scheduler_runtime._running_procs.pop(task_id, None)
                scheduler_runtime._running_history_uids.pop(task_id, None)
                scheduler_runtime._running_task_ids.discard(task_id)
            return True

        with patch(
            "server.api.scheduler_runtime._terminate_process_and_confirm",
            side_effect=finish_naturally,
        ):
            result = scheduler_runtime.request_stop_owned_scheduler_task(task_id)

        self.assertEqual(result["status"], "stop_raced_with_terminal_state")
        self.assertFalse(result["accepted"])
        self.assertNotIn(task_id, scheduler_runtime._stop_pending_task_ids)
        self.assertNotIn(task_id, scheduler_runtime._stop_requested_task_ids)

    def test_sim_trade_uses_dedicated_fast_lane(self):
        self.assertTrue(scheduler_runtime._uses_fast_lane({"task_type": "sim_trade"}))
        self.assertFalse(scheduler_runtime._uses_fast_lane({"task_type": "stock_minute"}))

    def test_core_capacity_covers_only_canonical_delivery_dependencies(self):
        self.assertEqual(scheduler_runtime.DAILY_RESULT_CORE_TASK_TYPES, {
            "qmt_stock_daily_canonical",
            "qmt_announcement_pit",
            "stock_finance",
            "capital_flow_batch_fast",
            "target_turnover_snapshot",
            "analysis_fast",
            "strategy_governance_daily",
        })

    def test_auxiliary_jobs_leave_capacity_while_core_waits_for_dependencies(self):
        provider = {"task_type": "stock_finance"}
        for limit in (2, 4):
            with self.subTest(limit=limit):
                scheduler_runtime._running_task_ids.clear()
                scheduler_runtime._running_task_ids.update(range(limit - 1))
                self.assertTrue(scheduler_runtime._scheduler_lane_has_capacity(
                    provider, max_general_tasks=limit,
                ))
                scheduler_runtime._running_task_ids.add(limit - 1)
                self.assertFalse(scheduler_runtime._scheduler_lane_has_capacity(
                    {"task_type": "sector_heat_east"},
                    max_general_tasks=limit,
                ))
                self.assertTrue(scheduler_runtime._scheduler_lane_has_capacity(
                    provider, max_general_tasks=limit,
                ))

    def test_core_tasks_can_use_existing_full_general_capacity(self):
        scheduler_runtime._running_task_ids.add(123)
        self.assertTrue(scheduler_runtime._scheduler_lane_has_capacity(
            {"task_type": "capital_flow_batch_fast"}, max_general_tasks=2,
        ))
        self.assertTrue(scheduler_runtime._scheduler_lane_has_capacity(
            {"task_type": "notice_eastmoney"}, max_general_tasks=2,
        ))
        scheduler_runtime._running_task_ids.add(76)
        self.assertFalse(scheduler_runtime._scheduler_lane_has_capacity(
            {"task_type": "analysis_fast"}, max_general_tasks=2,
        ))

    def test_post_close_public_minute_uses_reserved_worker_behind_notice(self):
        scheduler_runtime._running_task_ids.add(63)

        for task_type in ("stock_minute", "stock_minute_flow"):
            with self.subTest(task_type=task_type):
                self.assertTrue(
                    scheduler_runtime._scheduler_lane_has_capacity(
                        {"task_type": task_type},
                        max_general_tasks=2,
                    )
                )

        scheduler_runtime._running_task_ids.add(15)
        self.assertFalse(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "stock_minute_flow"},
                max_general_tasks=2,
            )
        )

    def test_running_finance_holds_reservation_without_blocking_independent_collection(self):
        scheduler_runtime._running_task_ids.add(123)
        scheduler_runtime._core_running_task_ids.add(123)
        scheduler_runtime._provider_maintenance_running_task_ids.add(123)
        for task_type in (
            "sync_concept_ths",
            "stock_dividend_eastmoney",
            "notice_eastmoney_historical_repair",
        ):
            self.assertTrue(scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": task_type}, max_general_tasks=2,
            ))
        scheduler_runtime._running_task_ids.update({27, 28})
        self.assertFalse(scheduler_runtime._scheduler_lane_has_capacity(
            {"task_type": "analysis_fast"}, max_general_tasks=2,
        ))
        self.assertTrue(scheduler_runtime._scheduler_lane_has_capacity(
            {"task_type": "notice_eastmoney"}, max_general_tasks=2,
        ))

    def test_single_general_worker_retains_serial_core_and_auxiliary_execution(self):
        for task_type in ("stock_finance", "notice_eastmoney"):
            with self.subTest(task_type=task_type):
                scheduler_runtime._running_task_ids.clear()
                self.assertTrue(scheduler_runtime._scheduler_lane_has_capacity(
                    {"task_type": task_type}, max_general_tasks=1,
                ))
                scheduler_runtime._running_task_ids.add(501)
                self.assertTrue(scheduler_runtime._scheduler_lane_has_capacity(
                    {"task_type": task_type}, max_general_tasks=1,
                ))
        scheduler_runtime._running_task_ids.clear()
        scheduler_runtime._running_task_ids.add(501)
        self.assertFalse(scheduler_runtime._scheduler_lane_has_capacity(
            {"task_type": "sector_heat_east"}, max_general_tasks=1,
        ))

    def test_due_core_delivery_precedes_auxiliary_release_replays(self):
        now = datetime(2026, 9, 10, 10, 0)
        rows = [
            {"id": 34, "task_type": "sector_heat_east"},
            {"id": 63, "task_type": "notice_eastmoney"},
            {"id": 123, "task_type": "stock_finance"},
            {"id": 85, "task_type": "strategy_governance_daily"},
        ]
        with patch(
            "server.api.scheduler_runtime._release_build_catchup_allowed",
            side_effect=lambda row, **_: row["task_type"] != "strategy_governance_daily",
        ), patch(
            "server.api.scheduler_runtime._cron_due", return_value=True,
        ):
            ordered = sorted(rows, key=lambda row: scheduler_runtime._scheduler_task_sort_key(
                row, now=now,
            ))
        self.assertEqual([row["id"] for row in ordered], [85, 123, 34, 63])

    def test_core_priority_does_not_make_not_due_task_eligible(self):
        now = datetime(2026, 9, 10, 10, 0)
        with patch(
            "server.api.scheduler_runtime._release_build_catchup_allowed", return_value=False,
        ), patch(
            "server.api.scheduler_runtime._cron_due", return_value=False,
        ):
            key = scheduler_runtime._scheduler_task_sort_key(
                {"id": 123, "task_type": "stock_finance"}, now=now,
            )
        self.assertEqual(key, (1, 0.0, 123))

    def test_intraday_realtime_uses_independent_quote_lane(self):
        quote = {"task_type": "intraday_realtime"}
        failover = {"task_type": "public_quote_failover"}
        general = {"task_type": "intraday_minute_flow"}
        fast = {"task_type": "intraday_capital_flow_fast"}

        self.assertTrue(scheduler_runtime._uses_quote_lane(quote))
        self.assertTrue(scheduler_runtime._uses_quote_lane(failover))
        self.assertFalse(scheduler_runtime._uses_fast_lane(quote))
        semaphore = scheduler_runtime._task_lane_semaphore(quote)
        self.assertIs(semaphore, scheduler_runtime._get_quote_lane_semaphore())
        self.assertIsNot(semaphore, scheduler_runtime._task_lane_semaphore(general))
        self.assertIsNot(semaphore, scheduler_runtime._task_lane_semaphore(fast))

    def test_research_worker_runs_behind_collectors_with_one_bulk_owner(self):
        # Production task45 and115 held both general slots while task70 was due.
        scheduler_runtime._running_task_ids.update({45, 115})
        scheduler_runtime._core_running_task_ids.update({45, 115})
        worker = {"task_type": "trading_v2_job_worker"}
        auxiliary = {"task_type": "sector_heat_east"}
        self.assertTrue(scheduler_runtime._scheduler_lane_has_capacity(worker, max_general_tasks=2))
        self.assertFalse(scheduler_runtime._scheduler_lane_has_capacity(auxiliary, max_general_tasks=2))
        semaphore = scheduler_runtime._task_lane_semaphore(worker)
        self.assertIs(semaphore, scheduler_runtime._get_bulk_history_semaphore())
        self.assertIsNot(semaphore, scheduler_runtime._task_lane_semaphore(auxiliary))
        self.assertTrue(semaphore.acquire(blocking=False))
        try:
            self.assertFalse(semaphore.acquire(blocking=False))
        finally:
            semaphore.release()
        scheduler_runtime._running_task_ids.add(70)
        scheduler_runtime._bulk_history_running_task_ids.add(70)
        self.assertFalse(scheduler_runtime._scheduler_lane_has_capacity(worker, max_general_tasks=2))
        self.assertFalse(scheduler_runtime._scheduler_lane_has_capacity(auxiliary, max_general_tasks=2))
        scheduler_runtime._bulk_history_running_task_ids.clear()
        scheduler_runtime._exclusive_running_task_ids.add(85)
        self.assertFalse(scheduler_runtime._scheduler_lane_has_capacity(worker, max_general_tasks=2))

    def test_quote_lane_stays_available_when_general_and_fast_lanes_are_full(self):
        scheduler_runtime._running_task_ids.update({701, 702})
        scheduler_runtime._fast_lane_running_task_ids.add(702)

        self.assertFalse(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "intraday_minute_flow"},
                max_general_tasks=1,
            )
        )
        self.assertFalse(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "intraday_capital_flow_fast"},
                max_general_tasks=1,
            )
        )
        self.assertTrue(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "intraday_realtime"},
                max_general_tasks=1,
            )
        )

        scheduler_runtime._running_task_ids.add(703)
        scheduler_runtime._quote_lane_running_task_ids.add(703)
        self.assertFalse(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "public_quote_failover"},
                max_general_tasks=1,
            )
        )

    def test_intraday_alert_uses_independent_single_worker_lane(self):
        alert = {"task_type": "intraday_market_alert"}
        general = {"task_type": "stock_minute"}
        fast = {"task_type": "sim_trade"}

        self.assertTrue(scheduler_runtime._uses_alert_lane(alert))
        self.assertFalse(scheduler_runtime._uses_fast_lane(alert))
        semaphore = scheduler_runtime._task_lane_semaphore(alert)
        self.assertIs(semaphore, scheduler_runtime._get_alert_lane_semaphore())
        self.assertIsNot(semaphore, scheduler_runtime._task_lane_semaphore(general))
        self.assertIsNot(semaphore, scheduler_runtime._task_lane_semaphore(fast))

        scheduler_runtime._running_task_ids.add(604)
        scheduler_runtime._alert_lane_running_task_ids.add(604)
        self.assertEqual(len(scheduler_runtime._alert_lane_running_task_ids), 1)

    def test_intraday_alert_is_linux_owned_and_market_hours_only(self):
        row = {
            "task_type": "intraday_market_alert",
            "script_path": "tools/run_intraday_market_alert.py",
            "cron_time": "09:25",
        }
        self.assertFalse(
            scheduler_runtime._should_skip_task_for_host(row, platform_name="posix")
        )
        self.assertTrue(
            scheduler_runtime._should_skip_task_for_host(row, platform_name="nt")
        )
        self.assertTrue(
            scheduler_runtime._should_skip_outside_intraday_window(
                row,
                datetime(2026, 8, 12, 9, 24),
            )
        )
        self.assertFalse(
            scheduler_runtime._should_skip_outside_intraday_window(
                row,
                datetime(2026, 8, 12, 9, 25),
            )
        )
        self.assertTrue(
            scheduler_runtime._should_skip_outside_intraday_window(
                row,
                datetime(2026, 8, 12, 15, 11),
            )
        )
        with patch("server.api.scheduler_runtime._is_trade_day", return_value=False):
            self.assertTrue(
                scheduler_runtime._should_skip_non_trading_day(row, MagicMock())
            )

    def test_user_deliverables_use_dedicated_delivery_lane(self):
        for task_type in ("news_daily", "daily_review", "evening_review"):
            with self.subTest(task_type=task_type):
                row = {"task_type": task_type}
                self.assertTrue(scheduler_runtime._uses_delivery_lane(row))
                self.assertFalse(scheduler_runtime._uses_fast_lane(row))
        self.assertFalse(
            scheduler_runtime._uses_delivery_lane({"task_type": "stock_minute"})
        )

    def test_delivery_lane_semaphore_is_independent_from_general_and_fast_lanes(self):
        delivery = scheduler_runtime._task_lane_semaphore({"task_type": "news_daily"})
        general = scheduler_runtime._task_lane_semaphore({"task_type": "stock_minute"})
        fast = scheduler_runtime._task_lane_semaphore({"task_type": "sim_trade"})

        self.assertIs(delivery, scheduler_runtime._get_delivery_lane_semaphore())
        self.assertIsNot(delivery, general)
        self.assertIsNot(delivery, fast)

    def test_delivery_lane_still_has_capacity_when_general_worker_is_full(self):
        scheduler_runtime._running_task_ids.add(501)

        self.assertFalse(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "stock_minute"},
                max_general_tasks=1,
            )
        )
        self.assertTrue(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "news_daily"},
                max_general_tasks=1,
            )
        )

        scheduler_runtime._running_task_ids.add(502)
        scheduler_runtime._delivery_lane_running_task_ids.add(502)
        self.assertFalse(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "evening_review"},
                max_general_tasks=1,
            )
        )

    def test_long_provider_syncs_cannot_consume_general_data_slots(self):
        provider = {"task_type": "stock_finance"}
        general = {"task_type": "qmt_stock_daily_canonical"}

        self.assertTrue(
            scheduler_runtime._uses_provider_maintenance_lane(provider)
        )
        self.assertIs(
            scheduler_runtime._task_lane_semaphore(provider),
            scheduler_runtime._get_provider_maintenance_semaphore(),
        )
        self.assertIsNot(
            scheduler_runtime._task_lane_semaphore(provider),
            scheduler_runtime._task_lane_semaphore(general),
        )
        scheduler_runtime._running_task_ids.update({601, 602})
        scheduler_runtime._provider_maintenance_running_task_ids.update(
            {601, 602}
        )

        self.assertFalse(
            scheduler_runtime._scheduler_lane_has_capacity(
                provider,
                max_general_tasks=2,
            )
        )
        self.assertTrue(
            scheduler_runtime._scheduler_lane_has_capacity(
                general,
                max_general_tasks=2,
            )
        )

    def test_background_rds_maintenance_serializes_and_yields_to_bulk_history(self):
        notice_repair = {"task_type": "notice_eastmoney_historical_repair"}
        dividend = {"task_type": "stock_dividend_eastmoney"}

        # A running non-core provider maintenance task blocks a second background scan.
        scheduler_runtime._running_task_ids.add(121)
        scheduler_runtime._provider_maintenance_running_task_ids.add(121)
        self.assertFalse(
            scheduler_runtime._scheduler_lane_has_capacity(
                notice_repair, max_general_tasks=2
            )
        )
        # Core daily stock_finance still retains the second provider slot.
        self.assertTrue(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "stock_finance"}, max_general_tasks=2
            )
        )

        # An active bulk history worker (e.g. trading_v2_job_worker) defers background scans.
        scheduler_runtime._provider_maintenance_running_task_ids.clear()
        scheduler_runtime._running_task_ids.clear()
        scheduler_runtime._running_task_ids.add(70)
        scheduler_runtime._bulk_history_running_task_ids.add(70)
        self.assertFalse(
            scheduler_runtime._scheduler_lane_has_capacity(
                dividend, max_general_tasks=2
            )
        )
        self.assertTrue(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "stock_finance"}, max_general_tasks=2
            )
        )

    def test_research_pool_runs_exclusively_except_for_safety_alerts(self):
        research = {"task_type": "trading_v3_research_pool"}
        self.assertTrue(scheduler_runtime._uses_exclusive_lane(research))
        self.assertTrue(
            scheduler_runtime._scheduler_lane_has_capacity(
                research,
                max_general_tasks=4,
            )
        )

        scheduler_runtime._running_task_ids.add(501)
        self.assertFalse(
            scheduler_runtime._scheduler_lane_has_capacity(
                research,
                max_general_tasks=4,
            )
        )

        scheduler_runtime._running_task_ids.clear()
        scheduler_runtime._running_task_ids.add(134)
        scheduler_runtime._exclusive_running_task_ids.add(134)
        for task_type in (
            "stock_minute",
            "sim_trade",
            "intraday_realtime",
            "news_daily",
        ):
            with self.subTest(task_type=task_type):
                self.assertFalse(
                    scheduler_runtime._scheduler_lane_has_capacity(
                        {"task_type": task_type},
                        max_general_tasks=4,
                    )
                )
        self.assertTrue(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "intraday_market_alert"},
                max_general_tasks=4,
            )
        )

    def test_exact_packaged_research_seed_uses_delivery_lane_without_runtime_limit(self):
        row = {
            "task_type": "trading_v3_research_pool",
            "script_path": "tools/run_trading_v3_research_pool.py",
            "script_args": "--from-packaged-seed 2026-09-04",
            "date_param": "",
            "interval_minutes": 0,
        }

        self.assertTrue(scheduler_runtime._uses_delivery_lane(row))
        self.assertIsNone(scheduler_runtime._task_timeout_minutes(row))
        self.assertIs(
            scheduler_runtime._task_lane_semaphore(row),
            scheduler_runtime._get_delivery_lane_semaphore(),
        )

    def test_other_research_pool_commands_stay_on_general_lane(self):
        exact = {
            "task_type": "trading_v3_research_pool",
            "script_path": "tools/run_trading_v3_research_pool.py",
            "script_args": "--from-packaged-seed 2026-09-04",
            "date_param": "",
            "interval_minutes": 0,
        }
        for mutation in (
            {"script_args": ""},
            {"script_args": "--from-packaged-seed 2026-09-04 --json"},
            {"script_args": "--from-packaged-seed 2026-09-03"},
            {"script_path": "tools/publish_trading_v3_research_pool.py"},
            {"task_type": "analysis_fast"},
            {"date_param": "--json"},
        ):
            with self.subTest(mutation=mutation):
                row = {**exact, **mutation}
                self.assertFalse(scheduler_runtime._uses_delivery_lane(row))
                self.assertNotEqual(
                    scheduler_runtime._task_timeout_minutes(row),
                    2,
                )

    def test_general_lane_saturation_does_not_block_exact_packaged_seed(self):
        row = {
            "task_type": "trading_v3_research_pool",
            "script_path": "tools/run_trading_v3_research_pool.py",
            "script_args": "--from-packaged-seed 2026-09-04",
            "date_param": "",
        }
        scheduler_runtime._running_task_ids.update({501, 502})

        self.assertFalse(
            scheduler_runtime._scheduler_lane_has_capacity(
                {"task_type": "stock_minute"},
                max_general_tasks=2,
            )
        )
        self.assertTrue(
            scheduler_runtime._scheduler_lane_has_capacity(
                row,
                max_general_tasks=2,
            )
        )

    def test_intraday_capital_flow_fast_is_latency_sensitive_and_linux_owned(self):
        row = {"task_type": "intraday_capital_flow_fast"}

        self.assertTrue(scheduler_runtime._uses_fast_lane(row))
        self.assertFalse(
            scheduler_runtime._should_skip_outside_intraday_window(
                row,
                datetime(2026, 8, 11, 9, 31),
            )
        )
        self.assertTrue(
            scheduler_runtime._should_skip_outside_intraday_window(
                row,
                datetime(2026, 8, 11, 15, 11),
            )
        )
        self.assertFalse(
            scheduler_runtime._should_delegate_to_windows_qmt_bridge(
                row,
                platform_name="posix",
            )
        )
        self.assertFalse(
            scheduler_runtime._should_delegate_to_windows_qmt_bridge(
                row,
                platform_name="nt",
            )
        )

    def test_qmt_desktop_tasks_are_delegated_only_on_non_windows_host(self):
        for task_type in (
            "qmt_catalog_capability_refresh",
            "qmt_intraday_realtime",
            "qmt_membership_snapshot",
            "qmt_announcement_pit",
            "qmt_local_gap_repair_execute",
            "qmt_local_history_2024",
            "qmt_reference_incremental",
        ):
            row = {"task_type": task_type}
            self.assertTrue(
                scheduler_runtime._should_delegate_to_windows_qmt_bridge(
                    row,
                    platform_name="posix",
                )
            )
            self.assertFalse(
                scheduler_runtime._should_delegate_to_windows_qmt_bridge(
                    row,
                    platform_name="nt",
                )
            )
        self.assertFalse(
            scheduler_runtime._should_delegate_to_windows_qmt_bridge(
                {"task_type": "intraday_realtime"},
                platform_name="posix",
            )
        )

    def test_scheduler_host_ownership_prevents_cross_host_execution(self):
        qmt_task = {"task_type": "qmt_membership_snapshot"}
        linux_task = {"task_type": "analysis_fast"}
        unfrozen_task = {"task_type": "stock_kline"}
        self.assertTrue(
            scheduler_runtime._should_skip_task_for_host(qmt_task, platform_name="posix")
        )
        self.assertFalse(
            scheduler_runtime._should_skip_task_for_host(linux_task, platform_name="posix")
        )
        self.assertFalse(
            scheduler_runtime._should_skip_task_for_host(qmt_task, platform_name="nt")
        )
        self.assertTrue(
            scheduler_runtime._should_skip_task_for_host(linux_task, platform_name="nt")
        )
        self.assertTrue(
            scheduler_runtime._should_skip_task_for_host(
                unfrozen_task, platform_name="posix"
            )
        )
        self.assertTrue(
            scheduler_runtime._should_skip_task_for_host(
                unfrozen_task, platform_name="nt"
            )
        )

    def test_market_tasks_skip_on_non_trading_day(self):
        row = {
            "task_type": "stock_minute",
            "script_path": "tools/run_single_table.py",
            "script_args": "sm_stock_minute",
        }
        with patch("server.api.scheduler_runtime._is_trade_day", return_value=False):
            self.assertTrue(scheduler_runtime._should_skip_non_trading_day(row, MagicMock()))

    def test_qmt_membership_snapshot_skips_on_non_trading_day(self):
        row = {
            "task_type": "qmt_membership_snapshot",
            "script_path": "tools/sync_bigqmt_reference.py",
            "script_args": "--apply --force-reference-refresh --json",
        }
        with patch("server.api.scheduler_runtime._is_trade_day", return_value=False):
            self.assertTrue(
                scheduler_runtime._should_skip_non_trading_day(
                    row,
                    MagicMock(),
                )
            )

    def test_free_daily_market_skips_on_non_trading_day(self):
        row = {
            "task_type": "free_stock_daily_canonical",
            "script_path": "tools/sync_free_stock_daily.py",
            "script_args": "--date latest --json",
        }
        with patch(
            "server.api.scheduler_runtime._is_trade_day",
            return_value=False,
        ):
            self.assertTrue(
                scheduler_runtime._should_skip_non_trading_day(
                    row,
                    MagicMock(),
                )
            )

    def test_news_tasks_do_not_skip_on_non_trading_day(self):
        row = {
            "task_type": "news_sync",
            "script_path": "tools/sync_news_formal.py",
            "script_args": "--pages 2 --json",
        }
        with patch("server.api.scheduler_runtime._is_trade_day", return_value=False):
            self.assertFalse(scheduler_runtime._should_skip_non_trading_day(row, MagicMock()))

    def test_daily_user_deliverables_skip_on_non_trading_day(self):
        with patch("server.api.scheduler_runtime._is_trade_day", return_value=False):
            for task_type in ("news_daily", "daily_review", "evening_review"):
                with self.subTest(task_type=task_type):
                    self.assertTrue(
                        scheduler_runtime._should_skip_non_trading_day(
                            {"task_type": task_type, "script_path": "", "script_args": ""},
                            MagicMock(),
                        )
                    )

    def test_missing_trade_calendar_row_keeps_user_deliverable_due(self):
        engine = MagicMock()
        engine.connect.return_value.__enter__.return_value.execute.return_value.scalar.return_value = None
        row = {"task_type": "news_daily", "script_path": "", "script_args": ""}

        self.assertIsNone(
            scheduler_runtime._is_trade_day(engine, datetime(2026, 8, 12).date())
        )
        self.assertIsNone(
            scheduler_runtime._should_skip_non_trading_day(
                row,
                engine,
                datetime(2026, 8, 12, 8, 30),
            )
        )

    def test_trade_calendar_failure_keeps_user_deliverable_due(self):
        engine = MagicMock()
        engine.connect.side_effect = RuntimeError("calendar unavailable")
        row = {"task_type": "daily_review", "script_path": "", "script_args": ""}

        self.assertIsNone(
            scheduler_runtime._should_skip_non_trading_day(
                row,
                engine,
                datetime(2026, 8, 12, 18, 0),
            )
        )

    def test_explicit_closed_calendar_row_skips_user_deliverable(self):
        engine = MagicMock()
        engine.connect.return_value.__enter__.return_value.execute.return_value.scalar.return_value = 0

        self.assertTrue(
            scheduler_runtime._should_skip_non_trading_day(
                {"task_type": "evening_review", "script_path": "", "script_args": ""},
                engine,
                datetime(2026, 8, 15, 20, 0),
            )
        )

    def test_unknown_trade_calendar_status_keeps_user_deliverable_due(self):
        engine = MagicMock()
        engine.connect.return_value.__enter__.return_value.execute.return_value.scalar.return_value = 2

        self.assertIsNone(
            scheduler_runtime._should_skip_non_trading_day(
                {"task_type": "news_daily", "script_path": "", "script_args": ""},
                engine,
                datetime(2026, 8, 12, 8, 30),
            )
        )

    def test_counterfactual_drain_runs_on_non_trading_day(self):
        row = {
            "task_type": "trading_v3_counterfactual_audit",
            "script_path": "tools/run_trading_v3_counterfactual.py",
            "script_args": "--limit 10000 --max-batches 10",
        }
        with patch(
            "server.api.scheduler_runtime._is_trade_day",
            return_value=False,
        ):
            self.assertFalse(
                scheduler_runtime._should_skip_non_trading_day(
                    row,
                    MagicMock(),
                )
            )
        self.assertEqual(
            scheduler_runtime._build_task_args(
                row,
                row["script_path"],
                "2026-08-16",
            ),
            ["--limit", "10000", "--max-batches", "10"],
        )

    def test_briefing_tasks_do_not_receive_default_date_arg(self):
        today = "2026-07-01"
        early = {"task_type": "news_daily", "script_args": "", "date_param": ""}
        evening = {"task_type": "evening_review", "script_args": "", "date_param": ""}

        self.assertEqual(
            scheduler_runtime._build_task_args(early, "biz/early_briefing/generate.py", today),
            [],
        )
        self.assertEqual(
            scheduler_runtime._build_task_args(evening, "biz/evening_review/generate.py", today),
            [],
        )

    def test_daily_derived_tasks_receive_strict_scheduler_target_date(self):
        today = "2026-07-01"
        snapshot = {"task_type": "stock_snapshot_daily", "script_args": "", "date_param": ""}
        overview = {"task_type": "market_overview_daily", "script_args": "", "date_param": ""}

        self.assertEqual(
            scheduler_runtime._build_task_args(snapshot, "biz/stock_market/sync_stock_snapshot.py", today),
            ["--date", today],
        )
        self.assertEqual(
            scheduler_runtime._build_task_args(overview, "tools/refresh_market_overview_daily.py", today),
            [today],
        )

    def test_intraday_alert_keeps_explicit_mode_without_default_date_arg(self):
        row = {
            "task_type": "intraday_market_alert",
            "script_args": "--mode shadow --json",
            "date_param": "",
        }
        self.assertEqual(
            scheduler_runtime._build_task_args(
                row,
                "tools/run_intraday_market_alert.py",
                "2026-08-12",
            ),
            ["--mode", "shadow", "--json"],
        )

    def test_regular_tasks_receive_default_date_arg(self):
        row = {"task_type": "daily_review", "script_args": "", "date_param": ""}

        self.assertEqual(
            scheduler_runtime._build_task_args(row, "biz/review/generate.py", "2026-07-01"),
            ["2026-07-01"],
        )

    def test_v2_runtime_tasks_do_not_receive_unsupported_default_date_arg(self):
        today = "2026-07-27"
        tasks = {
            "trading_v2_intraday_activation": "tools/run_trading_v2_intraday_activation.py",
            "trading_v2_job_worker": "tools/run_trading_v2_job_worker.py",
            "trading_v2_level1_validation": "tools/validate_trading_v2_level1.py",
            "trading_v2_paper_tick": "tools/run_trading_v2_paper_tick.py",
            "trading_v2_reconciliation": "tools/run_trading_v2_reconciliation.py",
            "trading_v2_strategy_health": "tools/run_trading_v2_health.py",
        }

        for task_type, script_path in tasks.items():
            row = {
                "task_type": task_type,
                "script_args": "",
                "date_param": "",
            }
            self.assertEqual(
                scheduler_runtime._build_task_args(row, script_path, today),
                [],
            )

    def test_script_args_and_date_param_are_combined(self):
        row = {"task_type": "stock_minute", "script_args": "sm_stock_minute", "date_param": "2026-07-01"}

        self.assertEqual(
            scheduler_runtime._build_task_args(row, "tools/run_single_table.py", "2026-07-05"),
            ["sm_stock_minute", "2026-07-01"],
        )

    def test_date_param_range_is_split_for_scheduler_args(self):
        row = {"task_type": "capital_flow", "script_args": "--repair", "date_param": "2026-07-01:2026-07-03"}

        self.assertEqual(
            scheduler_runtime._build_task_args(row, "tools/backfill_capital_flow.py", "2026-07-05"),
            ["--repair", "2026-07-01", "2026-07-03"],
        )

    def test_run_single_table_with_only_table_arg_receives_default_date(self):
        row = {"task_type": "all_code", "script_args": "si_all_code", "date_param": ""}

        self.assertEqual(
            scheduler_runtime._build_task_args(row, "tools/run_single_table.py", "2026-07-05"),
            ["si_all_code", "2026-07-05"],
        )

    def test_task_timeout_uses_interval_for_fast_tasks(self):
        row = {"task_type": "intraday_realtime", "script_path": "tools/live.py", "interval_minutes": 5}

        self.assertEqual(scheduler_runtime._task_timeout_minutes(row), 20)

    def test_task_timeout_allows_long_market_sync(self):
        row = {"task_type": "stock_minute", "script_path": "tools/run_single_table.py", "interval_minutes": 0}

        self.assertEqual(
            scheduler_runtime._task_timeout_minutes(row),
            scheduler_runtime.LONG_TASK_TIMEOUT_MINUTES,
        )

    def test_selection_has_no_deadline_even_after_daily_recovery_window(self):
        now = datetime(2026, 9, 14, 23, 59)
        for task_type in scheduler_runtime.UNLIMITED_SELECTION_TASK_TYPES:
            if task_type == "stock_finance":
                continue  # The resumable collector has its own bounded budget.
            with self.subTest(task_type=task_type):
                row = {"task_type": task_type, "cron_time": "22:20",
                       "_scheduler_target_trade_date": "2026-09-14"}
                self.assertIsNone(scheduler_runtime._task_timeout_minutes(row, now=now))
                self.assertEqual(scheduler_runtime.scheduler_task_host_owner(row),
                                 scheduler_runtime.SCHEDULER_OWNER_LINUX)

    def test_cleanup_does_not_kill_selection_after_days(self):
        started = datetime.now() - timedelta(days=3)
        task_id = 991
        proc = MagicMock()
        proc.poll.return_value = None
        engine = MagicMock()
        engine.connect.return_value.__enter__.return_value.execute.return_value.mappings.return_value.all.return_value = [{
            "id": task_id, "task_type": "analysis_fast", "last_run_at": started,
        }]
        with patch.dict(scheduler_runtime._running_procs, {task_id: proc}), patch.dict(
            scheduler_runtime._running_timeout_minutes, {task_id: None}
        ), patch.object(scheduler_runtime, "_scheduler_started_at", started - timedelta(minutes=1)), patch.object(
            scheduler_runtime, "_should_skip_task_for_host", return_value=False
        ), patch.object(scheduler_runtime, "_terminate_process_and_confirm") as terminate, patch.object(
            scheduler_runtime, "update_scheduler_task"
        ) as update:
            self.assertEqual(scheduler_runtime._cleanup_stale_running_tasks(engine), 0)
        terminate.assert_not_called()
        update.assert_not_called()

    def test_finance_atomic_scan_has_bounded_attempt_after_catchup_window(self):
        self.assertEqual(scheduler_runtime._task_timeout_minutes({
            "task_type": "stock_finance",
            "script_path": "biz/stock_finance/sync_finance.py",
            "_scheduler_target_trade_date": "2026-09-14",
            "_trigger_source": "release_catchup",
        }, now=datetime(2026, 9, 15, 8, 0)), max(1, scheduler_runtime.DEFAULT_TASK_TIMEOUT_MINUTES))

    def test_unlimited_child_still_requires_successful_data_validation(self):
        with patch.object(scheduler_runtime, "_task_timeout_minutes", return_value=None):
            self.test_run_task_marks_success_failed_when_data_validation_fails()

    def test_daily_pipeline_preserves_selection_and_bounds_resumable_collectors(self):
        for task_type in scheduler_runtime.DAILY_RESULT_RECOVERY_TASK_TYPES:
            with self.subTest(task_type=task_type):
                budget = scheduler_runtime._task_timeout_minutes({
                    "task_type": task_type, "cron_time": "18:00",
                    "_scheduler_target_trade_date": "2026-09-14",
                }, now=datetime(2026, 9, 14, 23, 59))
                if task_type in {"notice_eastmoney", "stock_finance"}:
                    self.assertEqual(budget, max(1, scheduler_runtime.DEFAULT_TASK_TIMEOUT_MINUTES))
                else:
                    self.assertIsNone(budget)

    def test_historical_announcement_recovery_has_no_batch_deadline(self):
        now = datetime(2026, 9, 3, 13, 0)
        historical = {
            "task_type": "qmt_announcement_pit",
            "script_path": "tools/sync_qmt_announcement_pit.py",
            "interval_minutes": 0,
            "_trigger_source": "release_catchup",
            "_scheduler_target_trade_date": "2026-09-01",
            "_scheduler_effective_args": (
                "--recover-missing-historical",
                "--window-days",
                "30",
                "--expected-trade-date",
                "2026-09-01",
            ),
        }
        self.assertEqual(
            scheduler_runtime._task_timeout_minutes(historical, now=now),
            None,
        )
        for changed in (
            {"_trigger_source": "scheduled"},
            {"_scheduler_effective_args": ("--json",)},
            {"_scheduler_target_trade_date": "2026-09-03"},
        ):
            with self.subTest(changed=changed):
                row = {**historical, **changed}
                self.assertEqual(
                    scheduler_runtime._task_timeout_minutes(row, now=now),
                    None,
                )

    def test_task_timeout_allows_long_qmt_gap_repair(self):
        row = {
            "task_type": "qmt_local_gap_repair_execute",
            "script_path": "tools/backfill_guojin_qmt_local_history.py",
            "interval_minutes": 0,
        }

        self.assertEqual(
            scheduler_runtime._task_timeout_minutes(row),
            None,
        )

    def test_full_qmt_history_has_no_overall_timeout(self):
        for row in (
            {
                "task_type": "qmt_local_history_2024",
                "script_path": "tools/run_guojin_qmt_full_market_history.py",
                "interval_minutes": 0,
            },
            {
                "task_type": "legacy_name",
                "script_path": (
                    "tools/run_guojin_qmt_full_market_history_2024.py"
                ),
                "interval_minutes": 0,
            },
        ):
            self.assertEqual(
                scheduler_runtime._task_timeout_minutes(row),
                None,
            )

    def test_detached_job_logs_use_external_protected_runtime_root(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            base = Path(temp_dir)
            code_root = base / "sealed-release"
            log_root = base / "state" / "jobs"
            code_root.mkdir()
            proc = MagicMock(pid=4321)
            with patch(
                "server.api.scheduler_runtime.subprocess.Popen",
                return_value=proc,
            ) as popen:
                result = scheduler_runtime.start_detached_python_job(
                    cmd=["python", "worker.py"],
                    root=code_root,
                    env={"PROBIGA_JOB_LOG_ROOT": str(log_root)},
                    log_name="recommended/queue",
                )

            self.assertEqual(result["pid"], 4321)
            self.assertEqual(
                Path(result["stdout_log"]).resolve(),
                (log_root / "recommended_queue.out.log").resolve(),
            )
            self.assertEqual(
                Path(result["stderr_log"]).resolve(),
                (log_root / "recommended_queue.err.log").resolve(),
            )
            self.assertFalse((code_root / "data").exists())
            self.assertTrue(Path(result["stdout_log"]).is_file())
            self.assertTrue(Path(result["stderr_log"]).is_file())
            self.assertEqual(popen.call_args.kwargs["cwd"], str(code_root))

    def test_detached_job_log_root_rejects_relative_or_code_tree_paths(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            code_root = Path(temp_dir) / "release"
            code_root.mkdir()
            for configured in ("data/jobs", str(code_root / "data" / "jobs")):
                with self.assertRaises(RuntimeError):
                    scheduler_runtime.start_detached_python_job(
                        cmd=["python", "worker.py"],
                        root=code_root,
                        env={"PROBIGA_JOB_LOG_ROOT": configured},
                        log_name="recommended",
                    )
            self.assertFalse((code_root / "data").exists())

    def test_scheduler_prioritizes_older_interval_task_over_realtime_poll(self):
        now = datetime(2026, 7, 20, 10, 0, 0)
        realtime = {
            "id": 39,
            "task_type": "intraday_realtime",
            "interval_minutes": 1,
            "last_triggered_at": "2026-07-20 09:59:20",
        }
        minute = {
            "id": 41,
            "task_type": "intraday_minute_kline",
            "interval_minutes": 15,
            "last_triggered_at": "2026-07-20 09:40:00",
        }

        ordered = sorted(
            [realtime, minute],
            key=lambda row: scheduler_runtime._scheduler_task_sort_key(row, now=now),
        )

        self.assertEqual(ordered[0]["task_type"], "intraday_minute_kline")

    def test_scheduler_keeps_not_due_tasks_after_due_tasks(self):
        now = datetime(2026, 7, 20, 10, 0, 0)
        due = {
            "id": 41,
            "task_type": "intraday_minute_kline",
            "interval_minutes": 15,
            "last_triggered_at": "2026-07-20 09:40:00",
        }
        not_due = {
            "id": 39,
            "task_type": "intraday_realtime",
            "interval_minutes": 1,
            "last_triggered_at": "2026-07-20 09:59:30",
        }

        ordered = sorted(
            [not_due, due],
            key=lambda row: scheduler_runtime._scheduler_task_sort_key(row, now=now),
        )

        self.assertEqual(ordered[0]["task_type"], "intraday_minute_kline")
        self.assertEqual(ordered[1]["task_type"], "intraday_realtime")

    def test_cleanup_after_restart_keeps_unknown_process_claimed(self):
        started_at = datetime.now() - timedelta(minutes=2)
        original_started_at = scheduler_runtime._scheduler_started_at
        original_running_procs = scheduler_runtime._running_procs
        original_running_task_ids = scheduler_runtime._running_task_ids
        scheduler_runtime._scheduler_started_at = datetime.now()
        scheduler_runtime._running_procs = {}
        scheduler_runtime._running_task_ids = {39}
        updates = []

        class FakeConnection:
            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def execute(self, *_args, **_kwargs):
                class Result:
                    def mappings(self):
                        return self

                    def all(self):
                        return [{
                            "id": 39,
                            "task_name": "盘中实时行情同步",
                            "task_type": "intraday_realtime",
                            "script_path": "tools/sync_qmt_primary.py",
                            "interval_minutes": 1,
                            "last_run_at": started_at,
                            "last_triggered_at": started_at,
                        }]

                return Result()

        class FakeEngine:
            def connect(self):
                return FakeConnection()

        original_update = scheduler_runtime.update_scheduler_task
        scheduler_runtime.update_scheduler_task = lambda *args: updates.append(args)
        remaining_ids = None
        try:
            with patch(
                "server.api.scheduler_runtime._should_skip_task_for_host",
                return_value=False,
            ):
                cleaned = scheduler_runtime._cleanup_stale_running_tasks(FakeEngine())
            remaining_ids = set(scheduler_runtime._running_task_ids)
        finally:
            scheduler_runtime.update_scheduler_task = original_update
            scheduler_runtime._scheduler_started_at = original_started_at
            scheduler_runtime._running_procs = original_running_procs
            scheduler_runtime._running_task_ids = original_running_task_ids

        self.assertEqual(cleaned, 0)
        self.assertEqual(updates, [])
        self.assertIn(39, remaining_ids)

    def test_terminal_history_reconciles_split_running_task_without_live_lease(self):
        engine, row, started_at = _terminal_reconcile_engine(
            history_output=json.dumps({
                "schema": "test.blocked.v1",
                "target_trade_date": "2026-09-01",
                "retryable": True,
            })
        )

        self.assertTrue(
            scheduler_runtime._reconcile_task_from_terminal_history(
                engine,
                row,
                started_at,
            )
        )
        with engine.connect() as connection:
            task = connection.execute(sql_text(
                "SELECT last_run_status,last_run_duration,last_run_output "
                "FROM st_scheduled_tasks WHERE id=127"
            )).mappings().one()
        self.assertEqual(task["last_run_status"], "blocked")
        self.assertEqual(int(task["last_run_duration"]), 905)
        self.assertIn(
            "probiga.scheduler-terminal-task-reconcile.v1",
            task["last_run_output"],
        )

    def test_terminal_history_reconcile_rejects_active_history_or_lease(self):
        for active_history, active_lease in ((True, False), (False, True)):
            with self.subTest(
                active_history=active_history,
                active_lease=active_lease,
            ):
                engine, row, started_at = _terminal_reconcile_engine(
                    active_history=active_history,
                    active_lease=active_lease,
                )
                self.assertFalse(
                    scheduler_runtime._reconcile_task_from_terminal_history(
                        engine,
                        row,
                        started_at,
                    )
                )
                with engine.connect() as connection:
                    status = connection.execute(sql_text(
                        "SELECT last_run_status FROM st_scheduled_tasks "
                        "WHERE id=127"
                    )).scalar_one()
                self.assertEqual(status, "running")

    def test_terminal_history_reconcile_rejects_target_or_build_drift(self):
        drift_pairs = (
            (
                json.dumps({"target_trade_date": "2026-09-01"}),
                json.dumps({"target_trade_date": "2026-09-02"}),
            ),
            (
                json.dumps({"build_sha": "b" * 40}),
                json.dumps({"build_sha": "a" * 40}),
            ),
        )
        for task_output, history_output in drift_pairs:
            with self.subTest(task_output=task_output):
                engine, row, started_at = _terminal_reconcile_engine(
                    task_output=task_output,
                    history_output=history_output,
                )
                self.assertFalse(
                    scheduler_runtime._reconcile_task_from_terminal_history(
                        engine,
                        row,
                        started_at,
                    )
                )

    def test_recover_interrupted_manual_claim_requires_previous_build_dead_owner(self):
        started_at = datetime(2026, 8, 31, 20, 7, 0)
        history_result = MagicMock()
        history_result.mappings.return_value.all.return_value = [{
            "run_uid": "manual-run-41",
            "run_at": started_at,
            "status": "running",
            "host_name": "prod-host",
            "scheduler_instance_id": "prod-host-1234",
            "build_sha": "a" * 40,
            "trigger_source": "manual",
        }]
        history_update = MagicMock(rowcount=1)
        task_update = MagicMock(rowcount=1)
        connection = MagicMock()
        connection.execute.side_effect = [history_result, history_update, task_update]
        engine = MagicMock()
        engine.begin.return_value.__enter__.return_value = connection

        with patch(
            "server.api.scheduler_runtime.gethostname",
            return_value="prod-host",
        ), patch(
            "server.api.scheduler_runtime._scheduler_build_commit_sha",
            return_value="b" * 40,
        ), patch(
            "server.api.scheduler_runtime._owner_pid_is_absent",
            return_value=True,
        ) as owner_absent:
            recovered = scheduler_runtime._recover_interrupted_manual_claim(
                engine,
                {"id": 41},
                started_at,
            )

        self.assertTrue(recovered)
        owner_absent.assert_called_once_with(
            "prod-host-1234",
            host_name="prod-host",
        )
        self.assertEqual(connection.execute.call_count, 3)
        self.assertIn(
            "INTERRUPTED_OWNER_GONE",
            connection.execute.call_args_list[1].args[1]["output"],
        )

    def test_owner_pid_is_absent_windows_accepts_only_missing_pid(self):
        with patch(
            "server.api.scheduler_runtime.os.name",
            "nt",
        ), patch(
            "server.api.scheduler_runtime.os.getpid",
            return_value=4321,
        ), patch(
            "server.api.scheduler_runtime._windows_pid_is_absent",
            return_value=True,
        ) as windows_absent:
            self.assertTrue(scheduler_runtime._owner_pid_is_absent(
                "WIN-20260322RGF-69756",
                host_name="WIN-20260322RGF",
            ))

        windows_absent.assert_called_once_with(69756)

    def test_owner_pid_is_absent_rejects_self_and_malformed_identity(self):
        with patch(
            "server.api.scheduler_runtime.os.name",
            "nt",
        ), patch(
            "server.api.scheduler_runtime.os.getpid",
            return_value=4876,
        ), patch(
            "server.api.scheduler_runtime._windows_pid_is_absent",
        ) as windows_absent:
            self.assertFalse(scheduler_runtime._owner_pid_is_absent(
                "WIN-20260322RGF-4876",
                host_name="WIN-20260322RGF",
            ))
            self.assertFalse(scheduler_runtime._owner_pid_is_absent(
                "OTHER-HOST-69756",
                host_name="WIN-20260322RGF",
            ))
            self.assertFalse(scheduler_runtime._owner_pid_is_absent(
                "WIN-20260322RGF-not-a-pid",
                host_name="WIN-20260322RGF",
            ))

        windows_absent.assert_not_called()

    def test_windows_pid_absence_probe_keeps_live_or_reused_pid(self):
        kernel32 = MagicMock()
        kernel32.OpenProcess.return_value = 9876
        with patch(
            "server.api.scheduler_runtime.ctypes.WinDLL",
            return_value=kernel32,
            create=True,
        ), patch(
            "server.api.scheduler_runtime.ctypes.set_last_error",
            create=True,
        ), patch(
            "server.api.scheduler_runtime.ctypes.get_last_error",
            create=True,
        ) as get_last_error:
            self.assertFalse(scheduler_runtime._windows_pid_is_absent(69756))

        kernel32.OpenProcess.assert_called_once_with(0x1000, False, 69756)
        kernel32.CloseHandle.assert_called_once_with(9876)
        get_last_error.assert_not_called()

    def test_windows_pid_probe_accepts_exited_retained_handle_only(self):
        for query_ok, exit_code, expected in ((1, 0, True), (1, 1, True), (1, 259, False), (0, 0, False)):
            with self.subTest(query_ok=query_ok, exit_code=exit_code):
                kernel32 = MagicMock()
                kernel32.OpenProcess.return_value = 9876
                def query(_handle, pointer):
                    pointer._obj.value = exit_code
                    return query_ok
                kernel32.GetExitCodeProcess.side_effect = query
                with patch("server.api.scheduler_runtime.ctypes.WinDLL", return_value=kernel32, create=True), patch("server.api.scheduler_runtime.ctypes.set_last_error", create=True):
                    self.assertEqual(scheduler_runtime._windows_pid_is_absent(69756), expected)
                kernel32.CloseHandle.assert_called_once_with(9876)

    def test_windows_pid_absence_probe_accepts_invalid_parameter_only(self):
        kernel32 = MagicMock()
        kernel32.OpenProcess.return_value = 0
        with patch(
            "server.api.scheduler_runtime.ctypes.WinDLL",
            return_value=kernel32,
            create=True,
        ), patch(
            "server.api.scheduler_runtime.ctypes.set_last_error",
            create=True,
        ), patch(
            "server.api.scheduler_runtime.ctypes.get_last_error",
            return_value=87,
            create=True,
        ):
            self.assertTrue(scheduler_runtime._windows_pid_is_absent(69756))

        kernel32.CloseHandle.assert_not_called()

    def test_windows_pid_absence_probe_fails_closed_for_other_errors(self):
        for windows_error in (5, 123):
            with self.subTest(windows_error=windows_error):
                kernel32 = MagicMock()
                kernel32.OpenProcess.return_value = 0
                with patch(
                    "server.api.scheduler_runtime.ctypes.WinDLL",
                    return_value=kernel32,
                    create=True,
                ), patch(
                    "server.api.scheduler_runtime.ctypes.set_last_error",
                    create=True,
                ), patch(
                    "server.api.scheduler_runtime.ctypes.get_last_error",
                    return_value=windows_error,
                    create=True,
                ):
                    self.assertFalse(
                        scheduler_runtime._windows_pid_is_absent(69756)
                    )

    def test_owner_pid_is_absent_posix_behavior_is_unchanged(self):
        with patch(
            "server.api.scheduler_runtime.os.name",
            "posix",
        ), patch(
            "server.api.scheduler_runtime.os.getpid",
            return_value=4321,
        ), patch(
            "server.api.scheduler_runtime.os.kill",
            side_effect=ProcessLookupError,
        ) as kill:
            self.assertTrue(scheduler_runtime._owner_pid_is_absent(
                "prod-host-69756",
                host_name="prod-host",
            ))

        kill.assert_called_once_with(69756, 0)

    def test_recover_interrupted_manual_claim_rejects_same_build(self):
        self.addCleanup(patch.stopall)
        patch("server.api.scheduler_runtime._windows_boot_started_at", return_value=None).start()
        started_at = datetime(2026, 8, 31, 20, 7, 0)
        history_result = MagicMock()
        history_result.mappings.return_value.all.return_value = [{
            "run_uid": "manual-run-42",
            "run_at": started_at,
            "status": "running",
            "host_name": "prod-host",
            "scheduler_instance_id": "prod-host-1234",
            "build_sha": "b" * 40,
            "trigger_source": "manual",
        }]
        connection = MagicMock()
        connection.execute.return_value = history_result
        engine = MagicMock()
        engine.begin.return_value.__enter__.return_value = connection

        with patch(
            "server.api.scheduler_runtime.gethostname",
            return_value="prod-host",
        ), patch(
            "server.api.scheduler_runtime._scheduler_build_commit_sha",
            return_value="b" * 40,
        ), patch(
            "server.api.scheduler_runtime._owner_pid_is_absent",
        ) as owner_absent:
            recovered = scheduler_runtime._recover_interrupted_manual_claim(
                engine,
                {"id": 42},
                started_at,
            )

        self.assertFalse(recovered)
        owner_absent.assert_not_called()
        connection.execute.assert_called_once()

    def test_recover_interrupted_release_catchup_same_build_requires_dead_owner(
        self,
    ) -> None:
        for owner_absent, expected in ((True, True), (False, False)):
            with self.subTest(owner_absent=owner_absent):
                self._assert_release_catchup_recovery(owner_absent, expected)

    def _assert_release_catchup_recovery(
        self, owner_absent: bool, expected: bool,
    ) -> None:
        started_at = datetime(2026, 8, 31, 20, 7, 0)
        history_result = MagicMock()
        history_result.mappings.return_value.all.return_value = [{
            "run_uid": "release-run-43",
            "run_at": started_at,
            "status": "running",
            "host_name": "prod-host",
            "scheduler_instance_id": "prod-host-1234",
            "build_sha": "b" * 40,
            "trigger_source": "release_catchup",
        }]
        history_update = MagicMock(rowcount=1)
        task_update = MagicMock(rowcount=1)
        connection = MagicMock()
        connection.execute.side_effect = [
            history_result, history_update, task_update,
        ]
        engine = MagicMock()
        engine.begin.return_value.__enter__.return_value = connection

        with patch(
            "server.api.scheduler_runtime.gethostname",
            return_value="prod-host",
        ), patch(
            "server.api.scheduler_runtime._scheduler_build_commit_sha",
            return_value="b" * 40,
        ), patch(
            "server.api.scheduler_runtime._owner_pid_is_absent",
            return_value=owner_absent,
        ):
            recovered = scheduler_runtime._recover_interrupted_manual_claim(
                engine,
                {"id": 43},
                started_at,
            )

        self.assertIs(recovered, expected)
        if expected:
            self.assertIn(
                "release_catchup_owner_gone",
                connection.execute.call_args_list[1].args[1]["output"],
            )
        else:
            self.assertEqual(connection.execute.call_count, 1)

    def test_cleanup_releases_proven_interrupted_manual_claim(self):
        started_at = datetime.now() - timedelta(minutes=2)
        task_id = 44
        engine = MagicMock()
        result = MagicMock()
        result.mappings.return_value.all.return_value = [{
            "id": task_id,
            "task_name": "manual analysis",
            "task_type": "analysis_fast",
            "script_path": "biz/analysis/sync_analysis_fast.py",
            "interval_minutes": 0,
            "last_run_at": started_at,
            "last_triggered_at": started_at,
        }]
        engine.connect.return_value.__enter__.return_value.execute.return_value = result
        scheduler_runtime._running_task_ids.add(task_id)
        scheduler_runtime._running_history_uids[task_id] = "manual-run-44"

        with patch(
            "server.api.scheduler_runtime._scheduler_started_at",
            datetime.now(),
        ), patch(
            "server.api.scheduler_runtime._should_skip_task_for_host",
            return_value=False,
        ), patch(
            "server.api.scheduler_runtime._recover_interrupted_manual_claim",
            return_value=True,
        ) as recover:
            cleaned = scheduler_runtime._cleanup_stale_running_tasks(engine)

        self.assertEqual(cleaned, 1)
        recover.assert_called_once()
        self.assertIs(recover.call_args.args[0], engine)
        self.assertEqual(recover.call_args.args[1]["id"], task_id)
        self.assertEqual(recover.call_args.args[2], started_at)
        self.assertNotIn(task_id, scheduler_runtime._running_task_ids)
        self.assertNotIn(task_id, scheduler_runtime._running_history_uids)

    def test_cleanup_timeout_kill_failure_keeps_claim_and_owner_state(self):
        started_at = datetime.now() - timedelta(hours=8)
        task_id = 40
        proc = MagicMock()
        proc.poll.return_value = None
        scheduler_runtime._running_procs[task_id] = proc
        scheduler_runtime._running_task_ids.add(task_id)
        scheduler_runtime._running_history_uids[task_id] = "run-40"

        engine = MagicMock()
        result = MagicMock()
        result.mappings.return_value.all.return_value = [{
            "id": task_id,
            "task_name": "stale local writer",
            "task_type": "stock_kline",
            "script_path": "biz/analysis/sync_analysis_fast.py",
            "interval_minutes": 0,
            "last_run_at": started_at,
            "last_triggered_at": started_at,
        }]
        engine.connect.return_value.__enter__.return_value.execute.return_value = result

        with patch(
            "server.api.scheduler_runtime._scheduler_started_at",
            started_at - timedelta(minutes=1),
        ), patch(
            "server.api.scheduler_runtime._should_skip_task_for_host",
            return_value=False,
        ), patch(
            "server.api.scheduler_runtime._terminate_process_and_confirm",
            return_value=False,
        ) as terminate, patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ) as update_task:
            cleaned = scheduler_runtime._cleanup_stale_running_tasks(engine)

        self.assertEqual(cleaned, 0)
        terminate.assert_called_once_with(proc)
        update_task.assert_not_called()
        self.assertIs(scheduler_runtime._running_procs[task_id], proc)
        self.assertIn(task_id, scheduler_runtime._running_task_ids)
        self.assertNotIn(task_id, scheduler_runtime._timeout_pending_task_ids)
        self.assertNotIn(task_id, scheduler_runtime._timeout_requested_task_ids)

    def test_cleanup_confirmed_timeout_leaves_terminal_write_to_exact_owner(self):
        started_at = datetime.now() - timedelta(hours=8)
        task_id = 41
        proc = MagicMock()
        proc.poll.return_value = None
        scheduler_runtime._running_procs[task_id] = proc
        scheduler_runtime._running_task_ids.add(task_id)
        scheduler_runtime._running_history_uids[task_id] = "run-41"

        engine = MagicMock()
        result = MagicMock()
        result.mappings.return_value.all.return_value = [{
            "id": task_id,
            "task_name": "stale owned writer",
            "task_type": "stock_kline",
            "script_path": "biz/analysis/sync_analysis_fast.py",
            "interval_minutes": 0,
            "last_run_at": started_at,
            "last_triggered_at": started_at,
        }]
        engine.connect.return_value.__enter__.return_value.execute.return_value = result

        with patch(
            "server.api.scheduler_runtime._scheduler_started_at",
            started_at - timedelta(minutes=1),
        ), patch(
            "server.api.scheduler_runtime._should_skip_task_for_host",
            return_value=False,
        ), patch(
            "server.api.scheduler_runtime._terminate_process_and_confirm",
            return_value=True,
        ), patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ) as update_task:
            cleaned = scheduler_runtime._cleanup_stale_running_tasks(engine)

        self.assertEqual(cleaned, 1)
        update_task.assert_not_called()
        self.assertIn(task_id, scheduler_runtime._timeout_requested_task_ids)
        self.assertIn(task_id, scheduler_runtime._running_task_ids)
        self.assertIs(scheduler_runtime._running_procs[task_id], proc)

    def test_cleanup_timeout_confirmation_race_keeps_natural_terminal_state(self):
        started_at = datetime.now() - timedelta(hours=8)
        task_id = 43
        proc = MagicMock()
        proc.poll.return_value = None
        scheduler_runtime._running_procs[task_id] = proc
        scheduler_runtime._running_task_ids.add(task_id)
        scheduler_runtime._running_history_uids[task_id] = "run-43"
        engine = MagicMock()
        result = MagicMock()
        result.mappings.return_value.all.return_value = [{
            "id": task_id,
            "task_name": "naturally completed writer",
            "task_type": "stock_kline",
            "script_path": "biz/analysis/sync_analysis_fast.py",
            "interval_minutes": 0,
            "last_run_at": started_at,
            "last_triggered_at": started_at,
        }]
        engine.connect.return_value.__enter__.return_value.execute.return_value = result

        def finish_naturally(_proc):
            self.assertIs(_proc, proc)
            with scheduler_runtime._running_lock:
                scheduler_runtime._running_procs.pop(task_id, None)
                scheduler_runtime._running_history_uids.pop(task_id, None)
                scheduler_runtime._running_task_ids.discard(task_id)
            return True

        with patch(
            "server.api.scheduler_runtime._scheduler_started_at",
            started_at - timedelta(minutes=1),
        ), patch(
            "server.api.scheduler_runtime._should_skip_task_for_host",
            return_value=False,
        ), patch(
            "server.api.scheduler_runtime._terminate_process_and_confirm",
            side_effect=finish_naturally,
        ), patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ) as update_task:
            cleaned = scheduler_runtime._cleanup_stale_running_tasks(engine)

        self.assertEqual(cleaned, 0)
        update_task.assert_not_called()
        self.assertNotIn(task_id, scheduler_runtime._timeout_pending_task_ids)
        self.assertNotIn(task_id, scheduler_runtime._timeout_requested_task_ids)

    def test_cleanup_does_not_touch_task_owned_by_other_host(self):
        started_at = datetime.now() - timedelta(hours=2)
        scheduler_runtime._running_procs.clear()
        updates = []

        class FakeConnection:
            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def execute(self, *_args, **_kwargs):
                class Result:
                    def mappings(self):
                        return self

                    def all(self):
                        return [{
                            "id": 42,
                            "task_name": "Windows-owned minute sync",
                            "task_type": "intraday_minute_kline",
                            "script_path": "tools/sync_qmt_primary.py",
                            "interval_minutes": 15,
                            "last_run_at": started_at,
                            "last_triggered_at": started_at,
                        }]

                return Result()

        class FakeEngine:
            def connect(self):
                return FakeConnection()

        with patch(
            "server.api.scheduler_runtime._should_skip_task_for_host",
            return_value=True,
        ), patch(
            "server.api.scheduler_runtime.update_scheduler_task",
            side_effect=lambda *args: updates.append(args),
        ):
            cleaned = scheduler_runtime._cleanup_stale_running_tasks(FakeEngine())

        self.assertEqual(cleaned, 0)
        self.assertEqual(updates, [])

    def test_startup_cleanup_uses_host_aware_cleanup(self):
        engine = MagicMock()
        with patch("server.api.scheduler_runtime.get_engine", return_value=engine), patch(
            "server.api.scheduler_runtime._cleanup_stale_running_tasks",
            return_value=0,
        ) as cleanup:
            scheduler_runtime._catchup_on_startup()

        cleanup.assert_called_once_with(engine)

    def test_cron_catchup_allows_only_recent_missed_tasks(self):
        now = datetime(2026, 7, 6, 9, 26, 30)
        startup = now - timedelta(seconds=30)

        self.assertTrue(
            scheduler_runtime._cron_catchup_allowed(now=now, cron_time="09:25", startup_time=startup)
        )

    def test_cron_catchup_skips_old_missed_tasks(self):
        now = datetime(2026, 7, 6, 21, 22, 30)
        startup = now - timedelta(seconds=30)

        self.assertFalse(
            scheduler_runtime._cron_catchup_allowed(now=now, cron_time="09:25", startup_time=startup)
        )

    def test_cron_catchup_skips_when_scheduler_has_been_running(self):
        now = datetime(2026, 7, 6, 9, 26, 30)
        startup = now - timedelta(minutes=10)

        self.assertFalse(
            scheduler_runtime._cron_catchup_allowed(now=now, cron_time="09:25", startup_time=startup)
        )

    def test_critical_cron_catchup_does_not_restore_retired_morning_publisher(self):
        row = {"task_type": "analysis_morning_strict", "last_triggered_at": "2026-07-07 08:30:00"}
        now = datetime(2026, 7, 8, 11, 12, 0)

        self.assertFalse(
            scheduler_runtime._critical_cron_catchup_allowed(row, now=now, cron_time="08:30")
        )

    def test_critical_cron_catchup_skips_already_triggered_today(self):
        row = {"task_type": "analysis_morning_strict", "last_triggered_at": "2026-07-08 08:30:00"}
        now = datetime(2026, 7, 8, 11, 12, 0)

        self.assertFalse(
            scheduler_runtime._critical_cron_catchup_allowed(row, now=now, cron_time="08:30")
        )

    def test_critical_cron_catchup_retries_failed_task_after_backoff(self):
        row = {
            "task_type": "stock_kline",
            "last_triggered_at": "2026-07-28 15:05:00",
            "last_run_at": "2026-07-28 15:06:00",
            "last_run_status": "failed",
        }
        now = datetime(2026, 7, 28, 15, 25, 0)

        self.assertTrue(
            scheduler_runtime._critical_cron_catchup_allowed(
                row,
                now=now,
                cron_time="15:05",
            )
        )

    def test_stock_kline_and_v3_close_can_catch_up_after_busy_slot(self):
        now = datetime(2026, 7, 28, 19, 0, 0)
        for task_type, cron_time in (
            ("stock_kline", "15:05"),
            ("trading_v3_close_decision", "16:05"),
        ):
            with self.subTest(task_type=task_type):
                self.assertTrue(
                    scheduler_runtime._critical_cron_catchup_allowed(
                        {
                            "task_type": task_type,
                            "last_triggered_at": "2026-07-27 16:05:00",
                        },
                        now=now,
                        cron_time=cron_time,
                    )
                )

    def test_v3_close_catches_up_across_midnight_within_declared_window(self):
        row = {
            "task_type": "trading_v3_close_decision",
            "cron_time": "22:05",
            "last_triggered_at": "2026-09-08 22:05:00",
            "last_run_status": "success",
        }
        now = datetime(2026, 9, 10, 2, 5, 0)

        self.assertTrue(
            scheduler_runtime._critical_cron_catchup_allowed(
                row,
                now=now,
                cron_time="22:05",
            )
        )
        self.assertTrue(scheduler_runtime._cron_due(row, now=now))

    def test_v3_close_cross_midnight_catchup_is_bounded_and_idempotent(self):
        missed = {
            "task_type": "trading_v3_close_decision",
            "cron_time": "22:05",
            "last_triggered_at": "2026-09-08 22:05:00",
            "last_run_status": "success",
        }
        completed = {
            **missed,
            "last_triggered_at": "2026-09-10 00:15:00",
        }

        self.assertFalse(
            scheduler_runtime._cron_due(
                missed,
                now=datetime(2026, 9, 10, 6, 6, 0),
            )
        )
        self.assertFalse(
            scheduler_runtime._cron_due(
                completed,
                now=datetime(2026, 9, 10, 2, 5, 0),
            )
        )

    def test_same_day_delivery_does_not_gain_cross_midnight_replay(self):
        row = {
            "task_type": "daily_review",
            "cron_time": "20:00",
            "last_triggered_at": "2026-09-08 20:00:00",
            "last_run_status": "success",
        }

        self.assertFalse(
            scheduler_runtime._cron_due(
                row,
                now=datetime(2026, 9, 10, 2, 5, 0),
            )
        )

    def test_critical_cron_market_overview_and_capital_flow_can_catch_up_after_busy_slot(self):
        now = datetime(2026, 8, 6, 20, 0, 0)
        for task_type, cron_time in (
            ("capital_flow", "17:30"),
            ("capital_flow_batch_fast", "15:20"),
            ("market_overview_daily", "18:20"),
        ):
            with self.subTest(task_type=task_type):
                self.assertTrue(
                    scheduler_runtime._critical_cron_catchup_allowed(
                        {
                            "task_type": task_type,
                            "last_triggered_at": "2026-08-05 18:20:00",
                        },
                        now=now,
                        cron_time=cron_time,
                    )
                )

    def test_postmarket_source_tasks_catch_up_after_busy_worker_slot(self):
        now = datetime(2026, 8, 26, 20, 35, 0)
        for task_type, cron_time in (
            ("sector_heat_east", "17:08"),
            ("alist_daily", "17:40"),
            ("alist_info", "17:45"),
            ("concept_flow", "19:30"),
            ("notice_eastmoney", "20:15"),
            ("stock_snapshot_daily", "18:25"),
            ("quality_check_post", "19:30"),
        ):
            with self.subTest(task_type=task_type):
                self.assertTrue(
                    scheduler_runtime._critical_cron_catchup_allowed(
                        {
                            "task_type": task_type,
                            "last_triggered_at": "2026-08-25 20:15:00",
                            "last_run_status": "success",
                        },
                        now=now,
                        cron_time=cron_time,
                    )
                )

    def test_critical_cron_catchup_allows_missed_daily_recommendation_task(self):
        row = {"task_type": "analysis_fast", "last_triggered_at": "2026-07-07 18:50:00"}
        now = datetime(2026, 7, 8, 21, 0, 0)

        self.assertTrue(
            scheduler_runtime._critical_cron_catchup_allowed(row, now=now, cron_time="18:50")
        )

    def test_critical_cron_catchup_recovers_missed_signal_prepare_same_day(self):
        row = {"task_type": "sim_trade_signal_prepare", "last_triggered_at": "2026-07-22 09:20:00"}
        now = datetime(2026, 7, 23, 14, 10, 0)

        self.assertTrue(
            scheduler_runtime._critical_cron_catchup_allowed(row, now=now, cron_time="09:20")
        )

    def test_critical_cron_catchup_recovers_missed_v2_premarket_plan(self):
        row = {
            "task_type": "trading_v2_premarket_decision",
            "last_triggered_at": "2026-07-24 09:20:00",
        }
        now = datetime(2026, 7, 27, 9, 22, 0)

        self.assertTrue(
            scheduler_runtime._critical_cron_catchup_allowed(
                row,
                now=now,
                cron_time="09:20",
            )
        )

    def test_v2_intraday_activation_uses_latency_sensitive_lane(self):
        row = {
            "task_type": "trading_v2_intraday_activation",
            "script_path": "tools/run_trading_v2_intraday_activation.py",
        }

        self.assertTrue(scheduler_runtime._uses_fast_lane(row))
        self.assertFalse(
            scheduler_runtime._should_skip_outside_intraday_window(
                row,
                datetime(2026, 7, 27, 10, 30),
            )
        )
        self.assertTrue(
            scheduler_runtime._should_skip_outside_intraday_window(
                row,
                datetime(2026, 7, 27, 21, 0),
            )
        )

    def test_overdue_cron_allows_daily_review_for_rest_of_same_day(self):
        now = datetime(2026, 7, 8, 23, 59, 0)
        startup = now - timedelta(seconds=30)
        row = {"task_type": "daily_review", "last_triggered_at": "2026-07-07 18:00:00"}

        self.assertTrue(
            scheduler_runtime._overdue_cron_allowed(
                row,
                now=now,
                cron_time="18:00",
                startup_time=startup,
            )
        )

    def test_user_deliverables_catch_up_after_busy_slot_same_day(self):
        now = datetime(2026, 8, 12, 23, 59, 0)

        for task_type, cron_time in (
            ("daily_review", "18:00"),
            ("evening_review", "20:00"),
        ):
            with self.subTest(task_type=task_type):
                self.assertTrue(
                    scheduler_runtime._critical_cron_catchup_allowed(
                        {
                            "task_type": task_type,
                            "last_triggered_at": "2026-08-11 20:00:00",
                            "last_run_status": "success",
                        },
                        now=now,
                        cron_time=cron_time,
                    )
                )

    def test_early_briefing_catches_up_only_during_the_morning(self):
        row = {
            "task_type": "news_daily",
            "last_triggered_at": "2026-08-11 08:30:00",
            "last_run_status": "success",
        }

        self.assertTrue(
            scheduler_runtime._critical_cron_catchup_allowed(
                row,
                now=datetime(2026, 8, 12, 11, 59, 0),
                cron_time="08:30",
            )
        )
        self.assertFalse(
            scheduler_runtime._critical_cron_catchup_allowed(
                row,
                now=datetime(2026, 8, 12, 12, 1, 0),
                cron_time="08:30",
            )
        )

    def test_user_deliverable_failed_run_retries_after_completion_backoff(self):
        row = {
            "task_type": "news_daily",
            "last_triggered_at": "2026-08-12 08:30:00",
            "last_run_at": "2026-08-12 08:30:00",
            "last_run_duration": 17 * 60,
            "last_run_status": "failed",
        }

        self.assertFalse(
            scheduler_runtime._critical_cron_catchup_allowed(
                row,
                now=datetime(2026, 8, 12, 9, 1, 0),
                cron_time="08:30",
            )
        )
        self.assertTrue(
            scheduler_runtime._critical_cron_catchup_allowed(
                row,
                now=datetime(2026, 8, 12, 9, 2, 0),
                cron_time="08:30",
            )
        )

    def test_overdue_cron_allows_recent_restart_catchup(self):
        now = datetime(2026, 7, 8, 9, 26, 0)
        startup = now - timedelta(seconds=30)
        row = {"task_type": "intraday_realtime", "last_triggered_at": "2026-07-07 09:25:00"}

        self.assertTrue(
            scheduler_runtime._overdue_cron_allowed(
                row,
                now=now,
                cron_time="09:25",
                startup_time=startup,
            )
        )

    def test_cron_due_runs_missed_task_after_scheduler_restart(self):
        row = {
            "cron_time": "08:30",
            "last_triggered_at": "2026-07-07 08:30:00",
            "last_run_status": "success",
        }

        self.assertTrue(scheduler_runtime._cron_due(row, now=datetime(2026, 7, 8, 10, 0)))

    def test_cron_due_waits_until_scheduled_time(self):
        row = {"cron_time": "08:30", "last_triggered_at": "2026-07-07 08:30:00"}

        self.assertFalse(scheduler_runtime._cron_due(row, now=datetime(2026, 7, 8, 8, 29)))

    def test_cron_due_retries_failed_task_after_backoff(self):
        row = {
            "cron_time": "08:30",
            "last_triggered_at": "2026-07-08 08:30:00",
            "last_run_at": "2026-07-08 08:40:00",
            "last_run_status": "failed",
        }

        self.assertFalse(scheduler_runtime._cron_due(row, now=datetime(2026, 7, 8, 8, 54)))
        self.assertTrue(scheduler_runtime._cron_due(row, now=datetime(2026, 7, 8, 8, 55)))

    def test_cron_due_does_not_retry_terminal_blocked_task(self):
        row = {
            "cron_time": "15:45",
            "last_triggered_at": "2026-07-08 15:45:00",
            "last_run_at": "2026-07-08 15:46:00",
            "last_run_status": "blocked",
        }

        self.assertFalse(
            scheduler_runtime._cron_due(
                row,
                now=datetime(2026, 7, 8, 16, 0),
            )
        )
        self.assertFalse(
            scheduler_runtime._cron_due(
                row,
                now=datetime(2026, 7, 8, 16, 1),
            )
        )

    def test_critical_catchup_does_not_retry_terminal_blocked_qmt_task(self):
        row = {
            "task_type": "qmt_stock_daily_canonical",
            "last_triggered_at": "2026-07-08 15:45:00",
            "last_run_at": "2026-07-08 15:46:00",
            "last_run_status": "blocked",
        }

        self.assertFalse(
            scheduler_runtime._critical_cron_catchup_allowed(
                row,
                now=datetime(2026, 7, 8, 16, 1),
                cron_time="15:45",
            )
        )

    def test_cron_due_does_not_repeat_successful_task_same_day(self):
        row = {
            "cron_time": "08:30",
            "last_triggered_at": "2026-07-08 08:30:00",
            "last_run_status": "success",
        }

        self.assertFalse(scheduler_runtime._cron_due(row, now=datetime(2026, 7, 8, 10, 0)))

    def test_research_pool_early_success_does_not_consume_ordinary_cron(self):
        row = {
            "task_type": "trading_v3_research_pool",
            "cron_time": "22:10",
            "last_triggered_at": "2026-09-07 08:04:00",
            "last_run_status": "success",
        }

        now = datetime(2026, 9, 7, 22, 10)
        self.assertTrue(scheduler_runtime._cron_due(row, now=now))
        self.assertTrue(
            scheduler_runtime._critical_cron_catchup_allowed(
                row,
                now=datetime(2026, 9, 7, 22, 11),
                cron_time="22:10",
            )
        )

    def test_research_pool_success_at_ordinary_slot_does_not_repeat(self):
        row = {
            "task_type": "trading_v3_research_pool",
            "cron_time": "22:10",
            "last_triggered_at": "2026-09-07 22:10:00",
            "last_run_status": "success",
        }

        now = datetime(2026, 9, 7, 22, 11)
        self.assertFalse(scheduler_runtime._cron_due(row, now=now))
        self.assertFalse(
            scheduler_runtime._critical_cron_catchup_allowed(
                row,
                now=now,
                cron_time="22:10",
            )
        )

    def test_research_pool_early_failure_keeps_retry_backoff(self):
        row = {
            "task_type": "trading_v3_research_pool",
            "cron_time": "22:10",
            "last_triggered_at": "2026-09-07 22:05:00",
            "last_run_at": "2026-09-07 22:05:00",
            "last_run_status": "failed",
        }

        self.assertFalse(
            scheduler_runtime._cron_due(
                row,
                now=datetime(2026, 9, 7, 22, 19),
            )
        )
        self.assertTrue(
            scheduler_runtime._cron_due(
                row,
                now=datetime(2026, 9, 7, 22, 20),
            )
        )

    def test_research_pool_early_success_waits_for_ordinary_cron(self):
        row = {
            "task_type": "trading_v3_research_pool",
            "cron_time": "22:10",
            "last_triggered_at": "2026-09-07 08:04:00",
            "last_run_status": "success",
        }

        self.assertFalse(
            scheduler_runtime._cron_due(
                row,
                now=datetime(2026, 9, 7, 22, 9),
            )
        )

    def test_precron_release_success_never_replaces_daily_ordinary_run(self):
        task_crons = {
            "etf_forward_daily": "15:20",
            "alist_daily": "17:40",
            "alist_info": "17:45",
            "sector_heat_east": "17:08",
            "eastmoney_concept_current": "18:05",
            "eastmoney_concept_kline": "18:10",
            "eastmoney_concept_minute": "18:15",
            "eastmoney_concept_flow_snapshot": "19:30",
            "notice_eastmoney": "20:15",
            "stock_finance": "21:00",
            "stock_dividend_eastmoney": "22:00",
            "news_sync": "00:05",
        }
        self.assertTrue(
            set(task_crons).issubset(
                scheduler_runtime.CRITICAL_CRON_CATCHUP_TASK_TYPES
            )
        )
        for task_type, cron_time in task_crons.items():
            hour, minute = (int(part) for part in cron_time.split(":"))
            row = {
                "task_type": task_type,
                "cron_time": cron_time,
                "last_triggered_at": "2026-08-27 00:01:00",
                "last_run_status": "success",
                "_release_terminal_status": "success",
                "_release_terminal_trigger_source": "release_catchup",
                "_release_terminal_run_at": "2026-08-27 00:01:00",
            }
            with self.subTest(task_type=task_type):
                self.assertFalse(
                    scheduler_runtime._cron_due(
                        row,
                        now=datetime(2026, 8, 27, hour, minute)
                        - timedelta(minutes=1),
                    )
                )
                self.assertTrue(
                    scheduler_runtime._cron_due(
                        row,
                        now=datetime(2026, 8, 27, hour, minute),
                    )
                )

    def test_release_started_at_or_after_cron_can_satisfy_daily_run(self):
        base = {
            "task_type": "notice_eastmoney",
            "cron_time": "20:15",
            "last_run_status": "success",
            "_release_terminal_status": "success",
            "_release_terminal_trigger_source": "release_catchup",
        }
        for run_at in ("2026-08-27 20:15:00", "2026-08-27 21:00:00"):
            row = {
                **base,
                "last_triggered_at": run_at,
                "_release_terminal_run_at": run_at,
            }
            with self.subTest(run_at=run_at):
                self.assertFalse(
                    scheduler_runtime._cron_due(
                        row,
                        now=datetime(2026, 8, 27, 21, 5),
                    )
                )

    def test_completed_scheduled_run_still_suppresses_same_day_duplicate(self):
        row = {
            "task_type": "notice_eastmoney",
            "cron_time": "20:15",
            "last_triggered_at": "2026-08-27 20:15:00",
            "last_run_status": "success",
            "_release_terminal_status": "success",
            "_release_terminal_trigger_source": "scheduled",
            "_release_terminal_run_at": "2026-08-27 20:15:00",
        }

        self.assertFalse(
            scheduler_runtime._cron_due(
                row,
                now=datetime(2026, 8, 27, 20, 30),
            )
        )

    def test_precron_release_success_keeps_critical_overdue_catchup_eligible(self):
        row = {
            "task_type": "notice_eastmoney",
            "cron_time": "20:15",
            "last_triggered_at": "2026-08-27 03:00:00",
            "last_run_status": "success",
            "_release_terminal_status": "success",
            "_release_terminal_trigger_source": "release_catchup",
            "_release_terminal_run_at": "2026-08-27 03:00:00",
        }

        self.assertTrue(
            scheduler_runtime._critical_cron_catchup_allowed(
                row,
                now=datetime(2026, 8, 27, 20, 16),
                cron_time="20:15",
            )
        )

    def test_intraday_task_skips_outside_trading_window(self):
        row = {"task_type": "intraday_realtime", "script_path": "tools/crawl_realtime_batch.py"}

        self.assertTrue(
            scheduler_runtime._should_skip_outside_intraday_window(row, datetime(2026, 7, 6, 21, 22))
        )

    def test_intraday_task_runs_inside_trading_window(self):
        row = {"task_type": "intraday_realtime", "script_path": "tools/crawl_realtime_batch.py"}

        self.assertFalse(
            scheduler_runtime._should_skip_outside_intraday_window(row, datetime(2026, 7, 6, 10, 30))
        )

    def test_post_close_stock_minute_is_not_misclassified_by_shared_script_path(self):
        row = {"task_type": "stock_minute", "script_path": "tools/crawl_minute_kline.py"}

        self.assertFalse(
            scheduler_runtime._should_skip_outside_intraday_window(row, datetime(2026, 7, 6, 15, 30))
        )

    def test_legacy_intraday_row_without_type_still_uses_script_path(self):
        row = {"task_type": "", "script_path": "tools/crawl_minute_kline.py"}

        self.assertTrue(
            scheduler_runtime._should_skip_outside_intraday_window(row, datetime(2026, 7, 6, 21, 22))
        )

    def test_claim_task_run_marks_running_atomically(self):
        conn = MagicMock()
        conn.execute.return_value.rowcount = 1
        ctx = MagicMock()
        ctx.__enter__.return_value = conn
        engine = MagicMock()
        engine.begin.return_value = ctx

        snapshot_time = datetime(2026, 9, 3, 10, 55, 27)
        claimed = scheduler_runtime._claim_task_run(
            {
                "id": 12,
                "last_run_status": "success",
                "last_run_at": snapshot_time,
                "last_triggered_at": snapshot_time,
            },
            engine,
        )

        self.assertTrue(claimed)
        sql = str(conn.execute.call_args.args[0])
        params = conn.execute.call_args.args[1]
        self.assertIn("last_run_status='running'", sql)
        self.assertIn("last_run_status <> 'running'", sql)
        self.assertIn("`last_run_status`=:expected_last_run_status", sql)
        self.assertIn("`last_run_at`=:expected_last_run_at", sql)
        self.assertIn("`last_triggered_at`=:expected_last_triggered_at", sql)
        self.assertEqual(params["id"], 12)
        self.assertEqual(params["expected_last_run_status"], "success")
        self.assertEqual(params["expected_last_run_at"], snapshot_time)
        self.assertEqual(params["expected_last_triggered_at"], snapshot_time)

    def test_claim_task_run_returns_false_when_already_claimed(self):
        conn = MagicMock()
        conn.execute.return_value.rowcount = 0
        ctx = MagicMock()
        ctx.__enter__.return_value = conn
        engine = MagicMock()
        engine.begin.return_value = ctx

        self.assertFalse(scheduler_runtime._claim_task_run({"id": 12}, engine))

    def test_prior_target_qmt_receipt_is_not_dispatched_twice(self):
        receipt = json.dumps({
            "schema": "probiga.qmt-stock-edge-result.v1",
            "status": "PASS",
            "dataset": "daily",
            "sessions": ["2026-09-01"],
            "partitions": [{"trade_date": "2026-09-01"}],
        })
        row = {
            "task_type": "qmt_stock_daily_canonical",
            "cron_time": "15:45",
            "last_triggered_at": "2026-09-03 10:55:27",
            "last_run_at": "2026-09-03 10:55:27",
            "last_run_status": "success",
            "last_run_output": receipt,
            "_scheduler_target_trade_date": "2026-09-01",
        }

        self.assertTrue(
            scheduler_runtime._row_matches_target_trade_date(
                row,
                "2026-09-01",
            )
        )
        self.assertFalse(
            scheduler_runtime._cron_due(
                row,
                now=datetime(2026, 9, 3, 10, 55, 40),
            )
        )
        ambiguous = {
            **row,
            "last_run_output": json.dumps({
                "schema": "probiga.qmt-stock-edge-result.v1",
                "sessions": ["2026-09-01", "2026-09-02"],
                "partitions": [
                    {"trade_date": "2026-09-01"},
                    {"trade_date": "2026-09-02"},
                ],
            }),
        }
        self.assertFalse(
            scheduler_runtime._row_matches_target_trade_date(
                ambiguous,
                "2026-09-01",
            )
        )
        unrelated_window = {
            **row,
            "last_run_output": json.dumps({
                "schema": "probiga.analysis-window.v1",
                "target_trade_date": "2026-09-01",
                "sessions": ["2026-08-31", "2026-09-01"],
            }),
        }
        self.assertTrue(
            scheduler_runtime._row_matches_target_trade_date(
                unrelated_window,
                "2026-09-01",
            )
        )

    def test_dispatched_daily_always_runs_publisher_with_a_fresh_stage_receipt(self):
        row = {
            "id": 111,
            "task_name": "canonical daily",
            "task_type": "qmt_stock_daily_canonical",
            "script_path": "tools/sync_qmt_stock_edge.py",
            "last_run_status": "success",
            "last_run_output": "old-early-attestation-checkpoint",
        }
        attempt = {
            "run_id": "20260910-aaaaaaaaaaaa",
            "session_uid": _mock_daily_session("2026-09-10")["session_uid"],
            "attempt_uid": "c" * 64,
            "scheduler_run_uid": "2" * 32,
            "status": "RUNNING",
            "fencing_token": 4,
            "trade_date": "2026-09-10",
            "stage_name": "qmt_stock_daily_canonical",
            "shard_id": "main",
            "lease_owner": scheduler_runtime._scheduler_instance_id,
            "started_at": "2026-09-10 20:00:00",
        }
        publisher_output = json.dumps({
            "target_trade_date": "2026-09-10",
            "attestation_run_id": "current-mature-attestation",
            "execution": {"network_accessed": False},
        })
        proc = MagicMock()
        proc.returncode = 0
        proc.communicate.return_value = (publisher_output, "")
        engine = MagicMock()
        with patch(
            "server.api.scheduler_runtime.load_qmt_daily_market_truth",
            side_effect=AssertionError("publisher owns reuse verification"),
        ) as verify_daily, patch(
            "server.api.scheduler_runtime._scheduler_build_commit_sha",
            return_value="a" * 40,
        ), patch(
            "server.api.scheduler_runtime.strategy_release_identity",
            return_value="b" * 64,
        ), patch(
            "server.api.scheduler_runtime._task_dispatch_date",
            return_value="2026-09-10",
        ), patch(
            "server.api.scheduler_runtime.start_daily_stage_attempt",
            return_value=attempt,
        ) as start_attempt, patch(
            "server.api.scheduler_runtime._terminal_session_row",
            return_value=_mock_daily_session("2026-09-10"),
        ), patch(
            "server.api.scheduler_runtime.resolve_scheduler_script",
            return_value=Path("E:/fake/tools/sync_qmt_stock_edge.py"),
        ), patch.object(Path, "exists", return_value=True), patch(
            "server.api.scheduler_runtime._task_argument_row", return_value=row,
        ), patch(
            "server.api.scheduler_runtime._bind_release_validation_target", return_value=row,
        ), patch(
            "server.api.scheduler_runtime._build_task_args",
            return_value=["--dataset", "daily", "--start-date", "2026-09-10"],
        ), patch(
            "server.api.scheduler_runtime.build_child_env", return_value={},
        ), patch(
            "server.api.scheduler_runtime.subprocess.Popen", return_value=proc,
        ) as popen, patch(
            "server.api.scheduler_runtime._renew_daily_stage_lease_until_stopped",
        ), patch(
            "server.api.scheduler_runtime._refresh_daily_stage_lease_for_publication",
        ), patch(
            "server.api.scheduler_runtime.scheduler_output_status", return_value="success",
        ), patch(
            "server.api.scheduler_runtime.validate_scheduler_task_result",
            return_value=SchedulerValidationResult(checked=True, ok=True, message="current attestation verified"),
        ), patch(
            "server.api.scheduler_runtime._build_history_validation_evidence", return_value=publisher_output,
        ), patch(
            "server.api.scheduler_runtime._task_history_finish",
        ) as finish_history, patch(
            "server.api.scheduler_runtime.update_scheduler_task",
        ):
            scheduler_runtime._run_task_impl(
                row, Path("E:/fake"), engine, history_run_uid="2" * 32,
            )
        verify_daily.assert_not_called()
        self.assertFalse(start_attempt.call_args.kwargs["reuse_completed_stage"])
        popen.assert_called_once()
        self.assertIn("sync_qmt_stock_edge.py", popen.call_args.args[0][1])
        self.assertEqual(popen.call_args.kwargs["env"]["PROBIGA_DAILY_STAGE_ATTEMPT_UID"], "c" * 64)
        self.assertEqual(finish_history.call_args.kwargs["status"], "success")
        self.assertIn("current-mature-attestation", finish_history.call_args.kwargs["output"])
        self.assertNotIn("old-early-attestation-checkpoint", finish_history.call_args.kwargs["output"])
        engine.dispose.assert_called_once_with()

    def test_run_task_marks_missing_script_failed(self):
        engine = MagicMock()
        row = {"id": 7, "task_name": "missing", "script_path": "tools/missing.py"}

        with patch(
            "server.api.scheduler_runtime._task_history_start",
            return_value="00000000000000000000000000000007",
        ), patch(
            "server.api.scheduler_runtime.resolve_scheduler_script",
            return_value=scheduler_runtime.Path(
                "E:/definitely_missing_probiga_root/tools/missing.py"
            ),
        ), patch("server.api.scheduler_runtime.update_scheduler_task") as update_task, patch(
            "server.api.scheduler_runtime._task_history_finish",
        ) as history_finish:
            scheduler_runtime._run_task(row, scheduler_runtime.Path("E:/definitely_missing_probiga_root"), engine)

        update_task.assert_not_called()
        history_finish.assert_called_once()
        self.assertEqual(history_finish.call_args.args, (engine, "00000000000000000000000000000007"))
        values = history_finish.call_args.kwargs
        self.assertEqual(values["status"], "failed")
        self.assertEqual(values["duration"], 0)
        self.assertEqual(values["exit_code"], 127)
        self.assertIn("missing.py", values["output"])

    def test_run_task_never_executes_without_an_audit_row(self):
        engine = MagicMock()
        row = {
            "id": 69,
            "task_name": "must be audited",
            "task_type": "daily_review",
            "script_path": "biz/review/generate.py",
        }
        with patch(
            "server.api.scheduler_runtime._task_history_start",
            return_value=None,
        ), patch(
            "server.api.scheduler_runtime._run_task_impl"
        ) as implementation, patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ) as update_task:
            scheduler_runtime._run_task(row, Path("E:/fake"), engine)

        implementation.assert_not_called()
        self.assertEqual(
            update_task.call_args.args[2]["last_run_status"],
            "failed",
        )
        self.assertIn(
            "audit row unavailable",
            update_task.call_args.args[2]["last_run_output"],
        )

    def test_run_task_finishes_history_when_script_policy_rejects(self):
        engine = MagicMock()
        row = {
            "id": 70,
            "task_name": "unsafe",
            "task_type": "daily_review",
            "script_path": "../outside.py",
        }

        with patch(
            "server.api.scheduler_runtime._task_history_start",
            return_value="00000000000000000000000000000070",
        ), patch(
            "server.api.scheduler_runtime._task_history_finish"
        ) as history_finish, patch(
            "server.api.scheduler_runtime.resolve_scheduler_script",
            side_effect=scheduler_runtime.SchedulerScriptPolicyError("outside root"),
        ), patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ) as update_task:
            scheduler_runtime._run_task(row, Path("E:/fake"), engine)

        update_task.assert_not_called()
        history_finish.assert_called_once()
        self.assertEqual(history_finish.call_args.kwargs["status"], "failed")
        self.assertEqual(history_finish.call_args.kwargs["exit_code"], 126)
        self.assertIn("SCHEDULER_SCRIPT_BLOCKED", history_finish.call_args.kwargs["output"])

    def test_history_output_redacts_secrets_before_truncating(self):
        output = (
            "prefix "
            + "x" * 5100
            + " password=hunter2 token:abc123 "
            + "Authorization: Bearer secret-token "
            + "mysql://alice:dbpass@db.example/probiga "
            + "https://example.test/?api_key=query-secret"
        )

        redacted = scheduler_runtime._redact_history_output(output)

        self.assertLessEqual(len(redacted), scheduler_runtime._HISTORY_OUTPUT_LIMIT)
        for secret in ("hunter2", "abc123", "secret-token", "dbpass", "query-secret"):
            self.assertNotIn(secret, redacted)
        self.assertIn("[REDACTED]", redacted)

    def test_history_start_records_metadata_without_task_arguments(self):
        engine = MagicMock()
        conn = MagicMock()
        ctx = MagicMock()
        ctx.__enter__.return_value = conn
        engine.begin.return_value = ctx
        claim_result = MagicMock()
        claim_result.mappings.return_value.all.return_value = [
            {
                "last_run_status": "running",
                "last_run_at": datetime(2026, 9, 7, 10, 23, 10),
                "last_triggered_at": datetime(2026, 9, 7, 10, 23, 10),
            }
        ]
        conn.execute.side_effect = [claim_result, MagicMock()]
        row = {
            "id": 74,
            "task_name": "early briefing",
            "task_type": "news_daily",
            "script_args": "--token should-not-be-stored",
            "_trigger_source": "scheduled",
        }

        with patch("server.api.scheduler_runtime._ensure_task_history_table"):
            run_uid = scheduler_runtime._task_history_start(
                engine,
                row,
                run_uid="00000000000000000000000000000074",
            )

        self.assertEqual(run_uid, "00000000000000000000000000000074")
        params = conn.execute.call_args_list[1].args[1]
        self.assertEqual(params["task_id"], 74)
        self.assertEqual(params["task_type"], "news_daily")
        self.assertEqual(params["trigger_source"], "scheduled")
        self.assertEqual(params["run_at"], datetime(2026, 9, 7, 10, 23, 10))
        self.assertIn("build_sha", params)
        self.assertNotIn("script_args", params)
        self.assertNotIn("should-not-be-stored", str(params))

    def test_wait_for_owned_scheduler_tasks_blocks_until_worker_finalizes(self):
        task_id = 808
        entered = threading.Event()
        finished = threading.Event()
        with scheduler_runtime._running_lock:
            scheduler_runtime._running_task_ids.add(task_id)
            scheduler_runtime._scheduler_stopping = False

        def wait_for_tasks():
            entered.set()
            scheduler_runtime.wait_for_owned_scheduler_tasks(poll_seconds=0.01)
            finished.set()

        waiter = threading.Thread(target=wait_for_tasks)
        waiter.start()
        self.assertTrue(entered.wait(1))
        self.assertFalse(finished.wait(0.05))
        with scheduler_runtime._running_lock:
            scheduler_runtime._running_task_ids.discard(task_id)
        scheduler_runtime._scheduler_wake_event.set()
        waiter.join(timeout=1)
        try:
            self.assertTrue(finished.is_set())
        finally:
            with scheduler_runtime._running_lock:
                scheduler_runtime._scheduler_stopping = False

    def test_service_stop_is_distinct_from_manual_stop_and_remains_retryable(self):
        task_id = 818
        proc = MagicMock()
        proc.poll.return_value = None
        scheduler_runtime._running_task_ids.add(task_id)
        scheduler_runtime._running_procs[task_id] = proc
        scheduler_runtime._running_history_uids[task_id] = "a" * 32
        with patch.object(scheduler_runtime, "_terminate_process_and_confirm", return_value=True):
            result = scheduler_runtime.request_stop_owned_scheduler_task(
                task_id, reason="scheduler_shutdown",
            )
        self.assertTrue(result["accepted"])
        self.assertIn("调度服务停止", scheduler_runtime._task_stop_message(task_id))
        self.assertIn("用户手动停止", scheduler_runtime._task_stop_message(819))
        row = {
            "task_type": "qmt_stock_daily_canonical", "cron_time": "15:45",
            "last_run_status": "stopped",
            "last_triggered_at": datetime(2026, 9, 10, 23, 0),
            "last_run_at": datetime(2026, 9, 10, 23, 0), "last_run_duration": 60,
        }
        self.assertFalse(scheduler_runtime._cron_due(row, now=datetime(2026, 9, 10, 23, 15)))
        self.assertTrue(scheduler_runtime._cron_due(row, now=datetime(2026, 9, 10, 23, 16)))
        self.assertTrue(scheduler_runtime._critical_cron_catchup_allowed(
            row, now=datetime(2026, 9, 10, 23, 16), cron_time="15:45",
        ))

    def test_service_shutdown_waits_for_owner_terminal_after_confirmed_stop(self):
        task_id = 820
        run_uid = "b" * 32
        proc = MagicMock()
        proc.poll.return_value = None
        scheduler_runtime._running_task_ids.add(task_id)
        scheduler_runtime._running_procs[task_id] = proc
        scheduler_runtime._running_history_uids[task_id] = run_uid
        entered = threading.Event()
        terminal = threading.Event()
        finished = threading.Event()
        release_worker = threading.Event()

        def owner_body(*_args):
            entered.set()
            release_worker.wait(2)
            terminal.set()

        def drain():
            scheduler_runtime.wait_for_owned_scheduler_tasks(poll_seconds=0.01, stop_owned=True)
            finished.set()

        row = {"id": task_id, "_history_run_uid": run_uid}
        with patch.object(scheduler_runtime, "_run_task", side_effect=owner_body), patch.object(
            scheduler_runtime, "_terminate_process_and_confirm", return_value=True,
        ), patch.object(
            scheduler_runtime, "_owned_shutdown_runs_are_terminal",
            side_effect=lambda runs: terminal.is_set() and runs == {task_id: run_uid},
        ) as verify:
            owner = threading.Thread(target=scheduler_runtime._run_task_async, args=(row, Path("E:/fake"), None))
            owner.start()
            self.assertTrue(entered.wait(1))
            waiter = threading.Thread(target=drain)
            waiter.start()
            self.assertFalse(finished.wait(0.05))
            self.assertTrue(scheduler_runtime._task_stop_requested(task_id))
            self.assertIn(task_id, scheduler_runtime._running_task_ids)
            release_worker.set()
            owner.join(1)
            waiter.join(1)
            self.assertTrue(finished.is_set())
            self.assertFalse(scheduler_runtime._running_task_ids)
            verify.assert_called_with({task_id: run_uid})

    def test_unconfirmed_service_stop_keeps_claim_and_blocks_shutdown(self):
        task_id = 821
        run_uid = "c" * 32
        proc = MagicMock()
        proc.poll.return_value = None
        scheduler_runtime._running_task_ids.add(task_id)
        scheduler_runtime._running_procs[task_id] = proc
        scheduler_runtime._running_history_uids[task_id] = run_uid
        def wrapper_forced_boundary(_interval):
            self.assertIn(task_id, scheduler_runtime._running_task_ids)
            self.assertIs(scheduler_runtime._running_procs[task_id], proc)
            self.assertFalse(scheduler_runtime._task_stop_requested(task_id))
            raise RuntimeError("wrapper grace expired")
        with patch.object(scheduler_runtime, "_terminate_process_and_confirm", return_value=False), patch.object(
            scheduler_runtime, "_owned_shutdown_runs_are_terminal",
        ) as verify, patch.object(
            scheduler_runtime._scheduler_wake_event, "wait", side_effect=wrapper_forced_boundary,
        ):
            with self.assertRaisesRegex(RuntimeError, "wrapper grace expired"):
                scheduler_runtime.wait_for_owned_scheduler_tasks(stop_owned=True)
        verify.assert_not_called()
        self.assertIn(task_id, scheduler_runtime._running_task_ids)

    def test_shutdown_checks_durable_owner_even_after_failed_worker_cleared_registry(self):
        engine = create_engine("sqlite+pysqlite:///:memory:")
        with engine.begin() as connection:
            connection.execute(sql_text("CREATE TABLE st_scheduled_task_history (task_id INTEGER, run_uid TEXT, scheduler_instance_id TEXT, status TEXT, finished_at TEXT)"))
            connection.execute(sql_text("INSERT INTO st_scheduled_task_history VALUES (822,:uid,:owner,'running',NULL)"),
                               {"uid": "d" * 32, "owner": scheduler_runtime._scheduler_instance_id})
        self.assertFalse(scheduler_runtime._running_task_ids)
        with patch.object(scheduler_runtime, "get_engine", return_value=engine):
            self.assertFalse(scheduler_runtime._owned_shutdown_runs_are_terminal({}))
            with engine.begin() as connection:
                connection.execute(sql_text("UPDATE st_scheduled_task_history SET status='stopped', finished_at='2026-09-10 23:30:00'"))
                connection.execute(sql_text("INSERT INTO st_scheduled_task_history VALUES (823,'other-run','other-instance','running',NULL)"))
            self.assertTrue(scheduler_runtime._owned_shutdown_runs_are_terminal({822: "d" * 32}))
            with engine.begin() as connection:
                connection.execute(sql_text("UPDATE st_scheduled_task_history SET status='degraded' WHERE task_id=822"))
            self.assertTrue(scheduler_runtime._owned_shutdown_runs_are_terminal({822: "d" * 32}))
            self.assertFalse(scheduler_runtime._owned_shutdown_runs_are_terminal({822: "e" * 32}))
        engine.dispose()

    def test_runtime_history_schema_check_is_read_only(self):
        engine = MagicMock()
        conn = MagicMock()
        engine.connect.return_value.__enter__.return_value = conn
        index_result = MagicMock()
        index_result.mappings.return_value.all.return_value = [
            {"Key_name": "run_uid_custom", "Non_unique": 0, "Seq_in_index": 1, "Column_name": "run_uid"},
            {"Key_name": "task_run_custom", "Non_unique": 1, "Seq_in_index": 1, "Column_name": "task_id"},
            {"Key_name": "task_run_custom", "Non_unique": 1, "Seq_in_index": 2, "Column_name": "run_at"},
        ]
        conn.execute.side_effect = [MagicMock(), index_result]

        scheduler_runtime._ensure_task_history_table(engine)

        statements = [str(call.args[0]) for call in conn.execute.call_args_list]
        self.assertTrue(any("LIMIT 0" in sql for sql in statements))
        self.assertFalse(any("CREATE " in sql.upper() for sql in statements))
        self.assertFalse(any("ALTER " in sql.upper() for sql in statements))
        engine.begin.assert_not_called()

    def test_runtime_history_schema_check_rejects_missing_indexes(self):
        engine = MagicMock()
        conn = MagicMock()
        engine.connect.return_value.__enter__.return_value = conn
        index_result = MagicMock()
        index_result.mappings.return_value.all.return_value = [
            {"Key_name": "PRIMARY", "Non_unique": 0, "Seq_in_index": 1, "Column_name": "id"},
        ]
        conn.execute.side_effect = [MagicMock(), index_result]

        with self.assertRaisesRegex(RuntimeError, "unique run_uid"):
            scheduler_runtime._ensure_task_history_table(engine)
        engine.begin.assert_not_called()

    def test_history_retention_cleanup_is_bounded_and_throttled(self):
        engine = MagicMock()
        read_conn = MagicMock()
        table_result = MagicMock()
        table_result.fetchall.return_value = [
            ("st_scheduled_task_history",),
            ("sys_wecom_delivery_receipt",),
        ]
        read_conn.execute.return_value = table_result
        engine.connect.return_value.__enter__.return_value = read_conn
        delete_conn = MagicMock()
        delete_conn.execute.side_effect = [
            MagicMock(rowcount=12),
            MagicMock(rowcount=7),
        ]
        engine.begin.return_value.__enter__.return_value = delete_conn

        first = scheduler_runtime._maybe_cleanup_history(engine, monotonic_now=100.0)
        second = scheduler_runtime._maybe_cleanup_history(engine, monotonic_now=101.0)

        self.assertEqual(
            first,
            {"st_scheduled_task_history": 12, "sys_wecom_delivery_receipt": 7},
        )
        self.assertEqual(second, {})
        self.assertEqual(delete_conn.execute.call_count, 2)
        for call in delete_conn.execute.call_args_list:
            sql = str(call.args[0])
            self.assertIn(f"INTERVAL {scheduler_runtime.HISTORY_RETENTION_DAYS} DAY", sql)
            self.assertIn(f"LIMIT {scheduler_runtime.HISTORY_CLEANUP_BATCH_SIZE}", sql)

    def test_history_cleanup_failure_is_throttled(self):
        engine = MagicMock()
        engine.connect.side_effect = RuntimeError("database unavailable")

        self.assertEqual(
            scheduler_runtime._maybe_cleanup_history(engine, monotonic_now=200.0),
            {},
        )
        self.assertEqual(
            scheduler_runtime._maybe_cleanup_history(engine, monotonic_now=201.0),
            {},
        )
        self.assertEqual(engine.connect.call_count, 1)

    def test_history_finish_persists_redacted_terminal_summary(self):
        uid = "00000000000000000000000000000075"
        with _terminal_history_case(uid) as engine:
            scheduler_runtime._task_history_finish(
                engine, uid, task_type="news_daily", status="failed", duration=22,
                exit_code=1, output="request failed token=private-token",
            )
            with engine.connect() as conn:
                params = dict(conn.execute(sql_text(
                    "SELECT * FROM st_scheduled_task_history WHERE run_uid=:uid"
                ), {"uid": uid}).mappings().one())
                projection = conn.execute(sql_text(
                    "SELECT last_run_status,last_run_output,last_run_duration FROM st_scheduled_tasks WHERE id=75"
                )).mappings().one()
            self.assertEqual(projection["last_run_status"], "failed")
            self.assertEqual(projection["last_run_output"], params["output"])
            self.assertEqual(projection["last_run_duration"], 22)
            self.assertIsNotNone(scheduler_runtime._terminal_journal().read(uid, "COMMITTED"))
        self.assertEqual(params["run_uid"], uid)
        self.assertEqual(params["status"], "failed")
        self.assertEqual(params["duration"], 22)
        self.assertEqual(params["exit_code"], 1)
        self.assertNotIn("private-token", params["output"])
        self.assertIn("[REDACTED]", params["output"])

    def test_history_finish_normalizes_unsigned_windows_termination_code(self):
        uid = "00000000000000000000000000000076"
        with _terminal_history_case(uid) as engine:
            scheduler_runtime._task_history_finish(
                engine, uid, task_type="news_daily", status="failed", duration=240,
                exit_code=0xFFFFFFFF, output="terminated",
            )
            with engine.connect() as conn:
                params = dict(conn.execute(sql_text(
                    "SELECT * FROM st_scheduled_task_history WHERE run_uid=:uid"
                ), {"uid": uid}).mappings().one())
            self.assertEqual(params["status"], "failed")
            self.assertIsNotNone(scheduler_runtime._terminal_journal().read(uid, "COMMITTED"))
        self.assertEqual(params["exit_code"], -1)

    def test_run_task_finishes_history_on_success(self):
        engine = MagicMock()
        row = {
            "id": 71,
            "task_name": "early briefing",
            "task_type": "news_daily",
            "script_path": "biz/early_briefing/generate.py",
            "script_args": "",
            "date_param": "",
            "interval_minutes": 0,
        }
        fake_proc = MagicMock()
        fake_proc.communicate.return_value = ("sent", "")
        fake_proc.returncode = 0

        with patch(
            "server.api.scheduler_runtime._task_history_start",
            return_value="00000000000000000000000000000071",
        ) as history_start, patch(
            "server.api.scheduler_runtime._task_history_finish"
        ) as history_finish, patch(
            "server.api.scheduler_runtime.resolve_scheduler_script",
            return_value=Path("E:/fake/generate.py"),
        ), patch.object(
            Path,
            "exists",
            return_value=True,
        ), patch(
            "server.api.scheduler_runtime.build_child_env",
            return_value={},
        ), patch(
            "server.api.scheduler_runtime._build_task_args",
            return_value=[],
        ), patch(
            "server.api.scheduler_runtime.subprocess.Popen",
            return_value=fake_proc,
        ), patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ):
            scheduler_runtime._run_task(row, Path("E:/fake"), engine)

        history_start.assert_called_once_with(engine, row, run_uid=None)
        history_finish.assert_called_once()
        self.assertEqual(
            history_finish.call_args.args[:2],
            (engine, "00000000000000000000000000000071"),
        )
        self.assertEqual(history_finish.call_args.kwargs["status"], "success")
        self.assertEqual(history_finish.call_args.kwargs["exit_code"], 0)
        self.assertIn("sent", history_finish.call_args.kwargs["output"])

    def test_linux_gap_repair_child_gets_narrow_provider_role_from_standalone_parent(self):
        engine = MagicMock()
        row = {
            "id": 713,
            "task_name": "recent Linux data repair",
            "task_type": "linux_recent_data_gap_repair",
            "script_path": "tools/repair_linux_recent_data_gaps.py",
            "script_args": "--apply --json",
            "date_param": "",
            "interval_minutes": 0,
        }
        fake_proc = MagicMock()
        fake_proc.communicate.return_value = ("{}", "")
        fake_proc.returncode = 0
        validate_result = MagicMock(
            return_value=SchedulerValidationResult(
                checked=True,
                ok=True,
                message="exact repair receipt verified",
            )
        )
        build_sha = "7" * 40

        with patch(
            "server.api.scheduler_runtime._task_history_start",
            return_value="00000000000000000000000000000713",
        ), patch(
            "server.api.scheduler_runtime.os.name",
            "posix",
        ), patch(
            "server.api.scheduler_runtime.os.setsid",
            create=True,
        ), patch(
            "server.api.scheduler_runtime._task_history_finish"
        ), patch(
            "server.api.scheduler_runtime.resolve_scheduler_script",
            return_value=Path("E:/fake/repair_linux_recent_data_gaps.py"),
        ), patch.object(
            Path,
            "exists",
            return_value=True,
        ), patch(
            "server.api.scheduler_runtime.build_child_env",
            return_value={
                "PROBIGA_SCHEDULER_EXECUTOR_ROLE": "linux_standalone",
            },
        ), patch(
            "server.api.scheduler_runtime._build_task_args",
            return_value=["--apply", "--json"],
        ), patch(
            "server.api.scheduler_runtime.subprocess.Popen",
            return_value=fake_proc,
        ) as popen, patch(
            "server.api.scheduler_runtime.validate_scheduler_task_result",
            validate_result,
        ), patch(
            "server.api.scheduler_runtime.scheduler_output_status",
            return_value="success",
        ), patch(
            "server.api.scheduler_runtime._scheduler_build_commit_sha",
            return_value=build_sha,
        ), patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ):
            scheduler_runtime._run_task(row, Path("E:/fake"), engine)

        child_env = popen.call_args.kwargs["env"]
        self.assertEqual(
            child_env["PROBIGA_SCHEDULER_EXECUTOR_ROLE"],
            "linux_provider",
        )
        self.assertEqual(
            child_env["PROBIGA_SCHEDULER_TASK_TYPE"],
            "linux_recent_data_gap_repair",
        )
        self.assertEqual(
            child_env["PROBIGA_SCHEDULER_HISTORY_RUN_UID"],
            "00000000000000000000000000000713",
        )
        validated_task = validate_result.call_args.args[0]
        self.assertEqual(
            validated_task["_scheduler_history_run_uid"],
            "00000000000000000000000000000713",
        )
        self.assertEqual(
            validated_task["_scheduler_expected_build_sha"],
            build_sha,
        )

    def test_linux_provider_child_role_rejects_task_script_identity_mismatch(self):
        row = {
            "id": 714,
            "task_name": "misbound provider repair",
            "task_type": "linux_recent_data_gap_repair",
            "script_path": "tools/sync_news_formal.py",
            "script_args": "--json",
            "date_param": "",
            "interval_minutes": 0,
        }

        with patch(
            "server.api.scheduler_runtime.resolve_scheduler_script",
            return_value=Path("E:/fake/sync_news_formal.py"),
        ), patch.object(
            Path,
            "exists",
            return_value=True,
        ), patch(
            "server.api.scheduler_runtime.build_child_env",
            return_value={
                "PROBIGA_SCHEDULER_EXECUTOR_ROLE": "linux_standalone",
            },
        ), patch(
            "server.api.scheduler_runtime._build_task_args",
            return_value=["--json"],
        ), patch(
            "server.api.scheduler_runtime.subprocess.Popen",
        ) as popen:
            with self.assertRaisesRegex(RuntimeError, "exact script path"):
                scheduler_runtime._run_task_impl(
                    row,
                    Path("E:/fake"),
                    MagicMock(),
                    history_run_uid="00000000000000000000000000000714",
                )

        popen.assert_not_called()

    def test_linux_provider_child_role_requires_posix_standalone_parent(self):
        row = {
            "id": 715,
            "task_name": "recent Linux data repair",
            "task_type": "linux_recent_data_gap_repair",
            "script_path": "tools/repair_linux_recent_data_gaps.py",
            "script_args": "--apply --json",
            "date_param": "",
            "interval_minutes": 0,
        }
        cases = (
            ("nt", "linux_standalone", "requires a POSIX host"),
            ("posix", "linux_provider", "exact linux_standalone parent"),
            ("posix", "", "exact linux_standalone parent"),
        )
        for host_kind, parent_role, message in cases:
            with self.subTest(host_kind=host_kind, parent_role=parent_role):
                with patch(
                    "server.api.scheduler_runtime.os.name",
                    host_kind,
                ), patch(
                    "server.api.scheduler_runtime.resolve_scheduler_script",
                    return_value=Path(
                        "E:/fake/repair_linux_recent_data_gaps.py"
                    ),
                ), patch.object(
                    Path,
                    "exists",
                    return_value=True,
                ), patch(
                    "server.api.scheduler_runtime.build_child_env",
                    return_value={
                        "PROBIGA_SCHEDULER_EXECUTOR_ROLE": parent_role,
                    },
                ), patch(
                    "server.api.scheduler_runtime._build_task_args",
                    return_value=["--apply", "--json"],
                ), patch(
                    "server.api.scheduler_runtime.subprocess.Popen",
                ) as popen:
                    with self.assertRaisesRegex(RuntimeError, message):
                        scheduler_runtime._run_task_impl(
                            row,
                            Path("E:/fake"),
                            MagicMock(),
                            history_run_uid=(
                                "00000000000000000000000000000715"
                            ),
                        )

                popen.assert_not_called()

    def test_confirmed_user_stop_is_persisted_by_owner_with_same_audit_uid(self):
        engine = MagicMock()
        row = {
            "id": 809,
            "task_name": "manually stopped",
            "task_type": "news_daily",
            "script_path": "biz/early_briefing/generate.py",
            "script_args": "",
            "date_param": "",
            "interval_minutes": 0,
            "_history_run_uid": "00000000000000000000000000000809",
            "_history_started": True,
        }
        fake_proc = MagicMock()
        fake_proc.communicate.return_value = ("partial", "killed")
        fake_proc.returncode = -9
        scheduler_runtime._stop_requested_task_ids.add(809)

        with patch(
            "server.api.scheduler_runtime._task_history_finish"
        ) as history_finish, patch(
            "server.api.scheduler_runtime.resolve_scheduler_script",
            return_value=Path("E:/fake/generate.py"),
        ), patch.object(
            Path, "exists", return_value=True
        ), patch(
            "server.api.scheduler_runtime.build_child_env", return_value={}
        ), patch(
            "server.api.scheduler_runtime._build_task_args", return_value=[]
        ), patch(
            "server.api.scheduler_runtime.subprocess.Popen", return_value=fake_proc
        ), patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ) as update_task, patch(
            "server.api.scheduler_runtime.validate_scheduler_task_result"
        ) as validate_result:
            scheduler_runtime._run_task(row, Path("E:/fake"), engine)

        self.assertEqual([call.args[2]["last_run_status"]
                          for call in update_task.call_args_list], ["running"])
        history_finish.assert_called_once()
        self.assertEqual(
            history_finish.call_args.args[:2],
            (engine, "00000000000000000000000000000809"),
        )
        self.assertEqual(history_finish.call_args.kwargs["status"], "stopped")
        self.assertIn("用户手动停止", history_finish.call_args.kwargs["output"])
        validate_result.assert_not_called()

    def test_publication_refreshes_the_exact_daily_stage_fence(self):
        engine = MagicMock()
        stage_attempt = {
            "attempt_uid": "c" * 64,
            "fencing_token": 7,
        }
        with patch(
            "server.api.scheduler_runtime.renew_daily_stage_lease",
            return_value=True,
        ) as renew:
            scheduler_runtime._refresh_daily_stage_lease_for_publication(
                engine,
                stage_attempt=stage_attempt,
            )

        renew.assert_called_once_with(
            engine,
            attempt_uid="c" * 64,
            fencing_token=7,
            lease_owner=scheduler_runtime._scheduler_instance_id,
            lease_seconds=scheduler_runtime.DAILY_STAGE_LEASE_SECONDS,
        )

    def test_publication_fails_closed_when_daily_stage_fence_changed(self):
        with patch(
            "server.api.scheduler_runtime.renew_daily_stage_lease",
            return_value=False,
        ), pytest.raises(
            scheduler_runtime.DailyDeliveryFenceLost,
            match="could not be refreshed",
        ):
            scheduler_runtime._refresh_daily_stage_lease_for_publication(
                MagicMock(),
                stage_attempt={
                    "attempt_uid": "d" * 64,
                    "fencing_token": 8,
                },
            )

    def test_confirmed_stale_timeout_is_persisted_by_exact_owner(self):
        engine = MagicMock()
        row = {
            "id": 810,
            "task_name": "timed out writer",
            "task_type": "analysis_fast",
            "script_path": "biz/analysis/sync_analysis_fast.py",
            "script_args": "",
            "date_param": "",
            "interval_minutes": 0,
            "_history_run_uid": "00000000000000000000000000000810",
            "_history_started": True,
        }
        fake_proc = MagicMock()
        fake_proc.communicate.return_value = ("partial", "killed")
        fake_proc.returncode = -9
        scheduler_runtime._timeout_requested_task_ids.add(810)
        argument_row = scheduler_runtime._task_argument_row

        def after_initial_cutoff(row, **kwargs):
            return argument_row(row, **{
                **kwargs,
                "now": datetime.fromisoformat(f"{kwargs['target_date']}T23:00:00"),
            })

        with patch(
            "server.api.scheduler_runtime._task_argument_row", side_effect=after_initial_cutoff,
        ), patch(
            "server.api.scheduler_runtime._task_history_finish"
        ) as history_finish, patch(
            "server.api.scheduler_runtime.resolve_scheduler_script",
            return_value=Path("E:/fake/sync_analysis_fast.py"),
        ), patch.object(
            Path, "exists", return_value=True
        ), patch(
            "server.api.scheduler_runtime.build_child_env", return_value={}
        ), patch(
            "server.api.scheduler_runtime._build_task_args", return_value=[]
        ), patch(
            "server.api.scheduler_runtime._scheduler_build_commit_sha",
            return_value="a" * 40,
        ), patch(
            "server.api.scheduler_runtime.start_daily_stage_attempt",
            return_value={
                "run_id": "20260902-aaaaaaaaaaaa",
                "session_uid": _mock_daily_session("2026-09-02")["session_uid"],
                "attempt_uid": "c" * 64,
                "fencing_token": 1,
                "scheduler_run_uid": "00000000000000000000000000000810",
                "stage_name": "analysis_fast", "shard_id": "main",
                "lease_owner": scheduler_runtime._scheduler_instance_id,
                "started_at": "2026-09-02 20:00:00",
            },
        ), patch(
            "server.api.scheduler_runtime._terminal_session_row",
            return_value=_mock_daily_session("2026-09-02"),
        ), patch(
            "server.api.scheduler_runtime._renew_daily_stage_lease_until_stopped",
        ), patch(
            "server.api.scheduler_runtime.subprocess.Popen", return_value=fake_proc
        ), patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ) as update_task, patch(
            "server.api.scheduler_runtime.validate_scheduler_task_result"
        ) as validate_result:
            scheduler_runtime._run_task(row, Path("E:/fake"), engine)

        self.assertEqual([call.args[2]["last_run_status"]
                          for call in update_task.call_args_list], ["running"])
        history_finish.assert_called_once()
        self.assertEqual(
            history_finish.call_args.args[:2],
            (engine, "00000000000000000000000000000810"),
        )
        self.assertEqual(history_finish.call_args.kwargs["status"], "timeout")
        self.assertIn("子进程已确认退出", history_finish.call_args.kwargs["output"])
        validate_result.assert_not_called()

    def test_run_task_finishes_history_before_timeout_return(self):
        engine = MagicMock()
        row = {
            "id": 72,
            "task_name": "evening briefing",
            "task_type": "evening_review",
            "script_path": "biz/evening_review/generate.py",
            "script_args": "",
            "date_param": "",
            "interval_minutes": 0,
        }
        fake_proc = MagicMock()
        fake_proc.communicate.side_effect = [
            scheduler_runtime.subprocess.TimeoutExpired("cmd", 60),
            ("partial", "timed out"),
        ]
        fake_proc.returncode = -9

        with patch(
            "server.api.scheduler_runtime._task_history_start",
            return_value="00000000000000000000000000000072",
        ), patch(
            "server.api.scheduler_runtime._task_history_finish"
        ) as history_finish, patch(
            "server.api.scheduler_runtime.resolve_scheduler_script",
            return_value=Path("E:/fake/generate.py"),
        ), patch.object(
            Path,
            "exists",
            return_value=True,
        ), patch(
            "server.api.scheduler_runtime.build_child_env",
            return_value={},
        ), patch(
            "server.api.scheduler_runtime._build_task_args",
            return_value=[],
        ), patch(
            "server.api.scheduler_runtime.subprocess.Popen",
            return_value=fake_proc,
        ), patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ):
            scheduler_runtime._run_task(row, Path("E:/fake"), engine)

        history_finish.assert_called_once()
        self.assertEqual(history_finish.call_args.kwargs["status"], "timeout")
        self.assertEqual(history_finish.call_args.kwargs["exit_code"], -9)
        self.assertIn("partial", history_finish.call_args.kwargs["output"])

    def test_run_task_finishes_history_when_setup_raises(self):
        engine = MagicMock()
        row = {
            "id": 73,
            "task_name": "daily review",
            "task_type": "daily_review",
            "script_path": "biz/review/generate.py",
            "script_args": "",
            "date_param": "",
            "interval_minutes": 0,
        }

        with patch(
            "server.api.scheduler_runtime._task_history_start",
            return_value="00000000000000000000000000000073",
        ), patch(
            "server.api.scheduler_runtime._task_history_finish"
        ) as history_finish, patch(
            "server.api.scheduler_runtime.resolve_scheduler_script",
            side_effect=RuntimeError("resolver unavailable"),
        ), patch(
            "server.api.scheduler_runtime.update_scheduler_task"
        ) as update_task:
            scheduler_runtime._run_task(row, Path("E:/fake"), engine)

        update_task.assert_not_called()
        history_finish.assert_called_once()
        self.assertEqual(history_finish.call_args.kwargs["status"], "failed")
        self.assertIsNone(history_finish.call_args.kwargs["exit_code"])
        self.assertIn("resolver unavailable", history_finish.call_args.kwargs["output"])

    def test_run_task_marks_success_failed_when_data_validation_fails(self):
        engine = MagicMock()
        row = {
            "id": 7,
            "task_name": "daily kline",
            "task_type": "stock_kline",
            "script_path": "tools/job.py",
            "script_args": "",
            "date_param": "",
            "interval_minutes": 0,
        }
        fake_proc = MagicMock()
        fake_proc.communicate.return_value = ("ok", "")
        fake_proc.returncode = 0

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            script = root / "tools" / "job.py"
            script.parent.mkdir(parents=True)
            script.write_text("print('ok')", encoding="utf-8")
            with patch(
                "server.api.scheduler_runtime._task_history_start",
                return_value="00000000000000000000000000000007",
            ), patch("server.api.scheduler_runtime._task_history_finish") as history_finish, patch(
                "server.api.scheduler_runtime.update_scheduler_task",
            ) as update_task, patch(
                "server.api.scheduler_runtime.resolve_scheduler_script",
                return_value=script,
            ), patch(
                "server.api.scheduler_runtime.build_child_env",
                return_value={"MYSQL_URL": "mysql://example"},
            ), patch(
                "server.api.scheduler_runtime._build_task_args",
                return_value=[],
            ), patch("server.api.scheduler_runtime.subprocess.Popen", return_value=fake_proc), patch(
                "server.api.scheduler_runtime.validate_scheduler_task_result",
                return_value=SchedulerValidationResult(checked=True, ok=False, message="sm_stock_kline: only 0 rows"),
            ):
                scheduler_runtime._run_task(row, root, engine)

        self.assertEqual([call.args[2]["last_run_status"]
                          for call in update_task.call_args_list], ["running"])
        history_finish.assert_called_once()
        self.assertEqual(history_finish.call_args.kwargs["status"], "failed")
        self.assertIn("DATA_VALIDATION_FAILED: sm_stock_kline: only 0 rows", history_finish.call_args.kwargs["output"])
        if scheduler_runtime._task_timeout_minutes(row) is None:
            fake_proc.communicate.assert_called_once_with(timeout=None)

    def test_run_task_preserves_nonzero_level1_block_state(self):
        engine = MagicMock()
        row = {
            "id": 67,
            "task_name": "Level1 continuity",
            "task_type": "trading_v2_level1_validation",
            "script_path": "tools/validate_trading_v2_level1.py",
            "script_args": "",
            "date_param": "",
            "interval_minutes": 0,
        }
        fake_proc = MagicMock()
        fake_proc.communicate.return_value = (
            json.dumps({
                "status": "BLOCK",
                "consecutive_trade_days": 0,
                "evidence": {"details": "x" * 6000},
            }),
            "",
        )
        fake_proc.returncode = 3

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            script = root / "tools" / "validate_trading_v2_level1.py"
            script.parent.mkdir(parents=True)
            script.write_text("print('BLOCK')", encoding="utf-8")
            with patch(
                "server.api.scheduler_runtime._task_history_start",
                return_value="00000000000000000000000000000067",
            ), patch(
                "server.api.scheduler_runtime._task_history_finish",
            ) as history_finish, patch(
                "server.api.scheduler_runtime.update_scheduler_task"
            ) as update_task, patch(
                "server.api.scheduler_runtime.resolve_scheduler_script",
                return_value=script,
            ), patch(
                "server.api.scheduler_runtime.build_child_env",
                return_value={"MYSQL_URL": "mysql://example"},
            ), patch(
                "server.api.scheduler_runtime._build_task_args",
                return_value=[],
            ), patch(
                "server.api.scheduler_runtime.subprocess.Popen",
                return_value=fake_proc,
            ), patch(
                "server.api.scheduler_runtime.validate_scheduler_task_result"
            ) as validate_result:
                scheduler_runtime._run_task(row, root, engine)

        self.assertEqual([call.args[2]["last_run_status"]
                          for call in update_task.call_args_list], ["running"])
        history_finish.assert_called_once()
        self.assertEqual(history_finish.call_args.kwargs["status"], "blocked")
        validate_result.assert_not_called()

    def test_concept_source_block_is_not_recorded_as_success_or_failure(self):
        from server.common.scheduler_validation import scheduler_output_status

        status = scheduler_output_status(
            {"task_type": "concept_constituent_east"},
            json.dumps({
                "status": "BLOCK",
                "reason": "external_concept_source_unavailable",
            }),
        )

        self.assertEqual(status, "blocked")

    def test_strategy_governance_blocked_output_requires_exact_exit_two_contract(self):
        from server.common.scheduler_validation import scheduler_output_status

        payload = _governance_not_ready_payload()
        task = {"task_type": "strategy_governance_daily"}
        output = json.dumps(payload, ensure_ascii=False)
        self.assertEqual(
            scheduler_output_status(task, output, return_code=2),
            "blocked",
        )
        self.assertEqual(
            scheduler_output_status(task, output, return_code=0),
            "failed",
        )
        self.assertEqual(
            scheduler_output_status(
                task, output + "\nunexpected log", return_code=2
            ),
            "failed",
        )

    def test_strategy_governance_blocked_output_rejects_forged_fields(self):
        from server.common.scheduler_validation import scheduler_output_status

        task = {"task_type": "strategy_governance_daily"}
        invalid_payloads = []
        for key, value in (
            ("reason", ""),
            ("target_trade_date", "bad-date"),
            ("automatic_real_order_submission", True),
            ("real_order_authority", True),
            ("retryable", False),
        ):
            forged = _governance_not_ready_payload()
            forged[key] = value
            invalid_payloads.append(forged)
        forged_weight = _governance_not_ready_payload()
        forged_weight["allocations"][0]["simulated_weight_pct"] = 99.0
        invalid_payloads.append(forged_weight)
        for payload in invalid_payloads:
            with self.subTest(payload=payload):
                self.assertEqual(
                    scheduler_output_status(
                        task,
                        json.dumps(payload, ensure_ascii=False),
                        return_code=2,
                    ),
                    "failed",
                )

    def test_strategy_governance_completed_output_is_revalidated(self):
        from server.common.scheduler_validation import scheduler_output_status

        payload = {
            "status": "ok",
            "orchestration_status": "COMPLETED",
            "reason_code": "GOVERNANCE_COMPLETED",
            "run_uid": "a" * 32,
            "trade_date": "2026-08-21",
            "summary": {},
            "build_commit_sha": "b" * 40,
            "allocations": [{
                "target_type": "CASH",
                "simulated_weight_pct": 100.0,
                "real_order_authority": False,
            }],
            "automatic_real_order_submission": False,
            "real_order_authority": False,
        }
        task = {"task_type": "strategy_governance_daily"}
        self.assertEqual(
            scheduler_output_status(
                task, json.dumps(payload), return_code=0
            ),
            "success",
        )
        payload["automatic_real_order_submission"] = True
        self.assertEqual(
            scheduler_output_status(
                task, json.dumps(payload), return_code=0
            ),
            "failed",
        )

    def test_scheduler_quality_uses_cache_unless_forced(self):
        reports = [
            {"status": "PASS", "trade_date": "2026-07-01", "checks": []},
            {"status": "WARN", "trade_date": "2026-07-01", "checks": []},
        ]
        with patch("server.api.routers.scheduler.get_engine", return_value=object()), patch(
            "tools.data_quality_check.run_checks",
            side_effect=reports,
        ) as run_checks:
            first = scheduler_router.scheduler_quality(trade_date="2026-07-01", fast=False)
            second = scheduler_router.scheduler_quality(trade_date="2026-07-01", fast=False)
            forced = scheduler_router.scheduler_quality(trade_date="2026-07-01", force=True, fast=False)

        self.assertFalse(first["cached"])
        self.assertTrue(second["cached"])
        self.assertEqual(second["status"], "PASS")
        self.assertFalse(forced["cached"])
        self.assertEqual(forced["status"], "WARN")
        self.assertEqual(run_checks.call_count, 2)

    def test_scheduler_quality_defaults_to_fast_mode(self):
        with patch("server.api.routers.scheduler.get_engine", return_value=object()), patch(
            "server.api.routers.scheduler._scheduler_quality_fast",
            return_value={"status": "PASS", "trade_date": "2026-07-01", "checks": [], "mode": "fast"},
        ) as fast_quality, patch("tools.data_quality_check.run_checks") as run_checks:
            payload = scheduler_router.scheduler_quality(trade_date="2026-07-01")

        self.assertEqual(payload["mode"], "fast")
        self.assertFalse(payload["cached"])
        fast_quality.assert_called_once()
        run_checks.assert_not_called()

    def test_scheduler_tasks_payload_reports_restart_safe_runtime(self):
        with patch("server.api.routers.scheduler._read_sql", return_value=[]), patch(
            "server.api.routers.scheduler.scheduler_runtime_info",
            return_value={
                "embedded_scheduler_enabled": False,
                "embedded_scheduler_running": False,
                "scheduler_max_concurrent_tasks": 1,
                "scheduler_poll_seconds": 60,
                "api_mysql_pool_size": 2,
                "api_mysql_max_overflow": 1,
                "api_mysql_pool_recycle": 1800,
            },
        ), patch(
            "server.api.routers.scheduler.read_scheduler_heartbeat",
            return_value={
                "instance_id": "host-123",
                "mode": "standalone",
                "host_name": "host",
                "pid": 123,
                "heartbeat_at": "2026-06-28 09:31:00",
                "heartbeat_age_seconds": 10,
            },
        ):
            payload = scheduler_router.list_tasks()

        self.assertEqual(payload["data"], [])
        self.assertTrue(payload["runtime"]["standalone_scheduler_online"])
        self.assertTrue(payload["runtime"]["api_restart_safe"])
        self.assertIn("重启 API 服务不会中断", payload["runtime"]["status_text"])

    def test_managed_contract_reconcile_is_exactly_validated(self):
        engine = object()
        with patch(
            "server.api.routers.scheduler.get_engine",
            return_value=engine,
        ), patch(
            "tools.ensure_quality_gate.run",
            return_value={"每日数据闭环自动补采": "inserted"},
        ) as run, patch(
            "tools.ensure_quality_gate.quarantine_legacy_canonical_market_writers",
            return_value=0,
        ) as quarantine, patch(
            "tools.ensure_quality_gate.validate_managed_task_contracts",
            return_value={"daily_data_closeout_repair": "validated"},
        ) as validate_managed, patch(
            "tools.ensure_quality_gate.validate_required_task_contracts",
            return_value={},
        ) as validate_required:
            result = scheduler_router.reconcile_managed_contracts()

        self.assertEqual(result["status"], "PASS")
        run.assert_called_once_with(engine)
        quarantine.assert_called_once_with(engine)
        validate_managed.assert_called_once_with(engine)
        validate_required.assert_called_once_with(engine)

    def test_scheduler_runtime_preflight_returns_checked_payload(self):
        completed = type(
            "Completed",
            (),
            {
                "returncode": 0,
                "stdout": json.dumps({"status": "PASS"}),
                "stderr": "",
            },
        )()
        with patch(
            "server.api.routers.scheduler.subprocess.run",
            return_value=completed,
        ) as run:
            result = scheduler_router.scheduler_runtime_preflight()

        self.assertEqual(result, {"status": "PASS"})
        command = run.call_args.args[0]
        self.assertEqual(command[-1], "--check-runtime")

    def test_scheduler_tasks_payload_warns_when_embedded_scheduler_runs(self):
        with patch("server.api.routers.scheduler._read_sql", return_value=[]), patch(
            "server.api.routers.scheduler.scheduler_runtime_info",
            return_value={
                "embedded_scheduler_enabled": True,
                "embedded_scheduler_running": True,
                "scheduler_max_concurrent_tasks": 1,
                "scheduler_poll_seconds": 60,
                "api_mysql_pool_size": 2,
                "api_mysql_max_overflow": 1,
                "api_mysql_pool_recycle": 1800,
            },
        ), patch("server.api.routers.scheduler.read_scheduler_heartbeat", return_value=None):
            payload = scheduler_router.list_tasks()

        self.assertFalse(payload["runtime"]["api_restart_safe"])
        self.assertIn("重启 API 会中断", payload["runtime"]["status_text"])


def _release_terminal_row(
    task_type: str,
    *,
    task_id: int,
    build_sha: str,
    status: str = "success",
    finished_at: datetime | None = None,
    valid_evidence: bool = True,
    target_date: str | None = None,
) -> dict:
    run_uid = f"{task_id:032x}"[-32:]
    replay_output = ""
    core = {
        "schema": "probiga.scheduler-validation-evidence.v1",
        "run_uid": run_uid,
        "task_id": task_id,
        "task_name": task_type,
        "task_type": task_type,
        "build_sha": build_sha,
        "status": "success",
        "exit_code": 0,
        "started_at": (finished_at or datetime(2026, 8, 27, 1, 0)).isoformat(
            sep=" ", timespec="seconds"
        ),
        "validation_checked": True,
        "validation_ok": True,
        "validation_message": "ok",
        "machine_output_sha256": hashlib.sha256(b"").hexdigest(),
        "replay_output": replay_output,
        "replay_output_sha256": hashlib.sha256(
            replay_output.encode("utf-8")
        ).hexdigest(),
    }
    if not valid_evidence:
        core["validation_ok"] = False
    if target_date is not None:
        core["release_target_date"] = target_date
    evidence = {
        **core,
        "evidence_sha256": hashlib.sha256(
            json.dumps(
                core,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest(),
    }
    return {
        "id": task_id,
        "task_type": task_type,
        "_release_history_available": True,
        "_release_catchup_authorized": True,
        "_release_terminal_run_uid": run_uid,
        "_release_terminal_status": status,
        "_release_terminal_build_sha": build_sha,
        "_release_terminal_finished_at": finished_at,
        "_release_terminal_exit_code": 0 if status == "success" else 2,
        "_release_terminal_output": json.dumps(evidence, sort_keys=True),
    }


def test_release_catchup_replays_old_build_and_suppresses_exact_valid_success():
    build_sha = "c" * 40
    now = datetime(2026, 8, 27, 1, 0)
    old = _release_terminal_row(
        "stock_finance",
        task_id=901,
        build_sha="b" * 40,
        finished_at=now,
    )
    exact = _release_terminal_row(
        "stock_finance",
        task_id=901,
        build_sha=build_sha,
        finished_at=now,
    )
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ):
        assert scheduler_runtime._release_build_catchup_allowed(old, now=now)
        assert not scheduler_runtime._release_build_catchup_allowed(exact, now=now)

    old["_release_catchup_authorized"] = False
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ):
        assert not scheduler_runtime._release_build_catchup_allowed(old, now=now)


def test_release_catchup_retries_failed_and_blocked_rows_after_bounded_backoff():
    build_sha = "c" * 40
    now = datetime(2026, 8, 27, 6, 0)
    failed = _release_terminal_row(
        "stock_finance",
        task_id=902,
        build_sha=build_sha,
        status="failed",
        finished_at=now - timedelta(
            minutes=scheduler_runtime.RELEASE_CATCHUP_RETRY_INTERVAL_MINUTES
        ),
        valid_evidence=False,
    )
    blocked = _release_terminal_row(
        "notice_eastmoney",
        task_id=903,
        build_sha=build_sha,
        status="blocked",
        finished_at=now - timedelta(
            minutes=(
                scheduler_runtime.RELEASE_CATCHUP_BLOCKED_RETRY_INTERVAL_MINUTES
                - 1
            )
        ),
        valid_evidence=False,
    )
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ):
        assert scheduler_runtime._release_build_catchup_allowed(failed, now=now)
        assert not scheduler_runtime._release_build_catchup_allowed(
            blocked,
            now=now,
        )
        blocked["_release_terminal_finished_at"] = now - timedelta(
            minutes=scheduler_runtime.RELEASE_CATCHUP_BLOCKED_RETRY_INTERVAL_MINUTES
        )
        assert scheduler_runtime._release_build_catchup_allowed(blocked, now=now)


def test_formal_terminal_block_only_suppresses_its_own_release_target(monkeypatch):
    build_sha = "a" * 40
    now = datetime(2026, 11, 27, 2)
    monkeypatch.setattr(scheduler_runtime, "_scheduler_build_commit_sha", lambda: build_sha)
    row = _release_terminal_row("analysis_fast", task_id=37, build_sha=build_sha, status="blocked")
    row.update(_release_expected_target_required=True, _release_expected_target_available=True,
        _release_expected_target_date="2026-11-25", _release_terminal_output=json.dumps({
            "schema": "probiga.formal-initial-score-blocked.v1", "trade_date": "2026-11-25",
            "status": "blocked", "retryable": False,
        }))
    assert not scheduler_runtime._release_build_catchup_allowed(row, now=now)
    assert scheduler_runtime._release_build_catchup_allowed(
        {**row, "_release_expected_target_date": "2026-11-26"}, now=now,
    )


def test_release_catchup_dependency_graph_is_acyclic_and_never_holds_worker_lane():
    graph = readiness_contract.RELEASE_DATA_CATCHUP_DEPENDENCIES
    nodes = readiness_contract.RELEASE_DATA_CATCHUP_TASK_TYPES
    morning_dependencies = {
        "capital_flow_batch_fast",
        "qmt_announcement_pit",
        "qmt_stock_daily_canonical",
        "stock_finance",
    }
    fast_dependencies = morning_dependencies | {
        "target_turnover_snapshot",
    }
    assert set(graph["analysis_fast"]) == fast_dependencies
    assert tuple(
        scheduler_runtime._DAILY_ANALYSIS_EVIDENCE_DEPENDENCIES[
            "analysis_fast"
        ]
    ) == tuple(graph["analysis_fast"])
    assert "analysis_morning_strict" not in graph
    assert graph["target_turnover_snapshot"] == ("qmt_stock_daily_canonical",)
    assert set(graph["analysis_upper_evidence_prepare"]) == {
        "target_turnover_snapshot",
        "capital_flow_batch_fast",
        "qmt_announcement_pit",
        "qmt_stock_daily_canonical",
        "stock_finance",
    }
    assert (
        "analysis_morning_strict"
        not in readiness_contract.RELEASE_DATA_CATCHUP_SUPPORT_TASK_TYPES
    )
    assert (
        "analysis_morning_strict"
        not in readiness_contract.RELEASE_DATA_READINESS_TASK_TYPES
    )
    assert (
        "qmt_membership_snapshot"
        in readiness_contract.RELEASE_DATA_CATCHUP_SUPPORT_TASK_TYPES
    )
    assert (
        "qmt_membership_snapshot"
        not in readiness_contract.RELEASE_DATA_READINESS_TASK_TYPES
    )
    assert readiness_contract.DAILY_RESULT_RECOVERY_DEPENDENCIES[
        "qmt_membership_snapshot"
    ] == ()
    assert "analysis_morning_strict" not in nodes
    assert {
        "target_turnover_snapshot",
        "analysis_upper_evidence_prepare",
    } <= readiness_contract.RELEASE_DATA_CATCHUP_SUPPORT_TASK_TYPES
    assert set(graph).issubset(nodes)
    assert {
        dependency for dependencies in graph.values() for dependency in dependencies
    }.issubset(nodes)
    assert not (
        nodes & readiness_contract.RELEASE_CATCHUP_FORBIDDEN_EXECUTION_TASK_TYPES
    )

    visited: set[str] = set()
    active: set[str] = set()

    def visit(node: str) -> None:
        assert node not in active, f"release catch-up dependency cycle at {node}"
        if node in visited:
            return
        active.add(node)
        for dependency in graph.get(node, ()):
            visit(dependency)
        active.remove(node)
        visited.add(node)

    for task_type in nodes:
        visit(task_type)
    assert visited == set(nodes)

    loop_source = inspect.getsource(scheduler_runtime._check_and_run_tasks)
    assert "and not membership_ordinary_due" in loop_source
    assert "and not _cron_due(row, now=now)" in loop_source
    assert "elapsed < interval_minutes and not release_catchup_due" in loop_source
    dependency_gate = loop_source.index("_release_catchup_dependencies_ready")
    pending_gate = loop_source.index(
        "release_catchup_pending\n"
    )
    normal_schedule_gate = loop_source.index("if interval_minutes > 0")
    running_lock = loop_source.index("with _running_lock:", dependency_gate)
    claim = loop_source.index("_claim_task_run", running_lock)
    assert pending_gate < normal_schedule_gate
    assert dependency_gate < running_lock < claim


def test_release_catchup_requires_exact_build_evidence_for_dependencies():
    build_sha = "c" * 40
    downstream = {"id": 905, "task_type": "capital_flow_batch_fast"}
    dependency = _release_terminal_row(
        "qmt_stock_daily_canonical",
        task_id=904,
        build_sha="b" * 40,
        finished_at=datetime(2026, 8, 27, 2, 0),
    )
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ):
        ready, reason = scheduler_runtime._release_catchup_dependencies_ready(
            downstream,
            [downstream, dependency],
        )
        assert not ready
        assert reason.endswith(":exact_build_not_ready")

        dependency = _release_terminal_row(
            "qmt_stock_daily_canonical",
            task_id=904,
            build_sha=build_sha,
            finished_at=datetime(2026, 8, 27, 2, 0),
        )
        ready, reason = scheduler_runtime._release_catchup_dependencies_ready(
            downstream,
            [downstream, dependency],
        )
        assert ready
        assert reason == "ready"


def test_analysis_fast_owns_the_exclusive_full_market_lane():
    assert scheduler_runtime._uses_exclusive_lane({
        "task_type": "analysis_fast",
        "script_path": "tools/run_ai_recommendation_premarket.py",
    })
    normal = {"id": 3, "task_type": "daily_review"}
    recovery = {
        "id": 37,
        "task_type": "analysis_fast",
        "_release_analysis_recovery_requested": True,
    }
    now = datetime(2026, 10, 25, 0, 30)
    assert scheduler_runtime._scheduler_task_sort_key(
        recovery,
        now=now,
    ) < scheduler_runtime._scheduler_task_sort_key(normal, now=now)


def test_formal_analysis_child_cannot_inherit_degraded_inputs() -> None:
    environment = {
        "PROBIGA_ANALYSIS_ALLOW_DEGRADED_INPUTS": "1",
        "UNCHANGED": "value",
    }

    scheduler_runtime._enforce_exact_analysis_inputs(environment)

    assert environment == {"UNCHANGED": "value"}



def test_release_analysis_recovery_uses_complete_local_exact_date_data():
    engine = MagicMock()
    connection = engine.connect.return_value.__enter__.return_value
    connection.execute.return_value.scalar.return_value = 5570
    with patch.object(
        scheduler_runtime,
        "authoritative_closed_trade_date",
        return_value="2026-10-23",
    ):
        ready, reason, evidence = (
            scheduler_runtime.release_analysis_recovery_readiness(
                engine,
                "2026-10-23",
            )
        )
    assert ready, reason
    assert reason == "ready"
    assert evidence == {
        "target_trade_date": "2026-10-23",
        "minimum_rows": 5000,
        "kline": 5570,
        "capital_flow": 5570,
        "snapshot": 5570,
    }


def test_release_analysis_recovery_rejects_incomplete_or_wrong_session():
    engine = MagicMock()
    connection = engine.connect.return_value.__enter__.return_value
    connection.execute.return_value.scalar.side_effect = [5570, 4999, 5570]
    with patch.object(
        scheduler_runtime,
        "authoritative_closed_trade_date",
        return_value="2026-10-23",
    ):
        ready, reason, evidence = (
            scheduler_runtime.release_analysis_recovery_readiness(
                engine,
                "2026-10-23",
            )
        )
    assert not ready
    assert reason == "dataset_below_minimum:capital_flow"
    assert evidence["capital_flow"] == 4999

    with patch.object(
        scheduler_runtime,
        "authoritative_closed_trade_date",
        return_value="2026-10-24",
    ):
        ready, reason, _ = (
            scheduler_runtime.release_analysis_recovery_readiness(
                engine,
                "2026-10-23",
            )
        )
    assert not ready
    assert reason == "target_differs_from_authoritative_closed_session"


def test_release_analysis_recovery_route_queues_scheduler_owned_request():
    row = {
        "id": 37,
        "enabled": 1,
        "script_path": "tools/run_ai_recommendation_premarket.py",
        "script_args": "--top-n 80 --min-score 62 --json",
    }
    evidence = {"target_trade_date": "2026-10-23"}
    with (
        patch.object(scheduler_router, "_read_sql", return_value=[row]),
        patch.object(scheduler_router, "get_engine", return_value=MagicMock()),
        patch.object(
            scheduler_router,
            "release_analysis_recovery_readiness",
            return_value=(True, "ready", evidence),
        ),
        patch.object(
            scheduler_router,
            "request_release_analysis_recovery",
            return_value={
                "request_id": "d" * 32,
                "readiness": evidence,
            },
        ) as request,
    ):
        result = scheduler_router.recover_release_analysis("2026-10-23")
    assert result["status"] == "queued"
    assert result["trigger_source"] == "release_catchup"
    assert result["target_trade_date"] == "2026-10-23"
    assert result["readiness"] == evidence
    assert result["request_id"] == "d" * 32
    request.assert_called_once()


def test_release_analysis_recovery_request_is_claimed_and_removed(
    tmp_path: Path,
) -> None:
    request_path = tmp_path / "release-analysis-recovery-request.json"
    row = {
        "id": 37,
        "task_type": "analysis_fast",
        "enabled": 1,
        "script_path": "tools/run_ai_recommendation_premarket.py",
        "script_args": "--top-n 80 --min-score 62 --json",
    }
    evidence = {"target_trade_date": "2026-10-23"}
    with (
        patch.object(
            scheduler_runtime,
            "_release_analysis_recovery_request_path",
            return_value=request_path,
        ),
        patch.object(
            scheduler_runtime,
            "_scheduler_build_commit_sha",
            return_value="a" * 40,
        ),
        patch.object(
            scheduler_runtime,
            "release_analysis_recovery_readiness",
            return_value=(True, "ready", evidence),
        ),
    ):
        request = scheduler_runtime.request_release_analysis_recovery(
            MagicMock(),
            "2026-10-23",
        )
        attached = scheduler_runtime._attach_release_analysis_recovery_request(
            MagicMock(),
            [row],
            now=datetime(2026, 10, 24, 23),
        )
        assert attached["request_id"] == request["request_id"]
        assert row["_trigger_source"] == "release_catchup"
        assert row["_scheduler_target_trade_date"] == "2026-10-23"
        assert row["_release_analysis_research_mode"] is False
        assert scheduler_runtime.read_release_analysis_recovery_status()[
            "status"
        ] == "ATTACHED"
        scheduler_runtime.finish_release_analysis_recovery_request(
            request["request_id"]
        )
        assert scheduler_runtime.read_release_analysis_recovery_status()[
            "status"
        ] == "DISPATCHED"
    assert not request_path.exists()


@pytest.mark.parametrize("mode", ["formal", "research"])
def test_formal_analysis_drains_existing_workers_without_blocking_alerts(tmp_path, monkeypatch, mode):
    target = "2026-11-09"
    now = datetime(2026, 11, 10, 11, 21)
    request_path = tmp_path / "release-analysis-recovery-request.json"
    analysis_id, notice_id, concept_id, alert_id = 37, 62, 64, 141
    engine = MagicMock()
    rows = engine.connect.return_value.__enter__.return_value.execute.return_value
    rows.keys.return_value = [
        "id", "task_name", "task_type", "script_path", "script_args", "cron_time",
        "interval_minutes", "enabled", "date_param", "last_run_at", "last_triggered_at",
        "last_run_status", "last_run_duration", "last_run_output",
    ]
    rows.fetchall.return_value = [
        (analysis_id, "analysis", "analysis_fast", "tools/run_ai_recommendation_premarket.py",
         "--top-n 80 --min-score 62 --json", "22:20",
         0, 1, "", None, None, "", 0, ""),
        (concept_id, "concept", "eastmoney_concept_current", "tools/sync_eastmoney_concept_market.py",
         "--dataset current --json", "00:00", 1, 1, "", None, None, "", 0, ""),
        (alert_id, "alert", "intraday_market_alert", "tools/run_intraday_market_alert.py",
         "", "00:00", 1, 1, "", None, None, "", 0, ""),
    ]
    monkeypatch.setattr(scheduler_runtime, "get_engine", lambda: engine)
    monkeypatch.setattr(scheduler_runtime, "_scheduler_executor_role", lambda _mode: "linux_standalone")
    monkeypatch.setattr(scheduler_runtime, "_now_shanghai_naive", lambda: now)
    monkeypatch.setattr(scheduler_runtime, "_scheduler_build_commit_sha", lambda: "a" * 40)
    monkeypatch.setattr(scheduler_runtime, "get_scheduler_runtime_config", lambda: {
        "poll_seconds": 15, "max_concurrent_tasks": 4,
    })
    monkeypatch.setattr(scheduler_runtime, "_release_analysis_recovery_request_path", lambda: request_path)
    monkeypatch.setattr(scheduler_runtime, "release_analysis_recovery_readiness", lambda *_: (
        True, "ready", {"target_trade_date": target},
    ))
    monkeypatch.setattr(scheduler_runtime, "_standalone_heartbeat_allows_dispatch", lambda *_: (True, {}))
    for name in ("_write_scheduler_heartbeat", "_cleanup_stale_running_tasks", "_maybe_cleanup_history",
                 "_retry_pending_terminal_writes"):
        monkeypatch.setattr(scheduler_runtime, name, lambda *_: None)
    monkeypatch.setattr(scheduler_runtime, "_release_catchup_disabled_for_deferred_database", lambda: True)
    monkeypatch.setattr(scheduler_runtime, "_strategy_pipeline_dependencies_ready", lambda *_: (True, "ready"))
    monkeypatch.setattr(scheduler_runtime, "_should_skip_non_trading_day", lambda *_: False)
    host_filter = scheduler_runtime._should_skip_task_for_host
    monkeypatch.setattr(scheduler_runtime, "_should_skip_task_for_host",
                        lambda row: host_filter(row, platform_name="posix"))

    monkeypatch.setattr(scheduler_runtime, "_attach_daily_recovery_targets", lambda *_, **__: None)
    monkeypatch.setattr(scheduler_runtime, "_scheduler_stopping", False)
    monkeypatch.setattr(scheduler_runtime, "_windows_scheduler_lease", None)
    monkeypatch.setattr(scheduler_runtime, "_running_procs", {})
    for lane in ("core", "fast_lane", "bulk_history", "provider_maintenance", "quote_lane",
                 "alert_lane", "delivery_lane", "exclusive"):
        monkeypatch.setattr(scheduler_runtime, f"_{lane}_running_task_ids", set())
    active = {notice_id}
    monkeypatch.setattr(scheduler_runtime, "_running_task_ids", active)

    requested = scheduler_runtime.request_release_analysis_recovery(engine, target, mode=mode)
    claims = []
    polls = []

    def claim(row, _engine, *, run_uid):
        claims.append((row["id"], row.get("_scheduler_target_trade_date")))
        return True, run_uid

    monkeypatch.setattr(scheduler_runtime, "_claim_task_run_with_audit", claim)
    worker = MagicMock()
    monkeypatch.setattr(scheduler_runtime.threading, "Thread", worker)

    def finish_poll(_stop_event, _poll_seconds):
        polls.append(list(claims))
        claims.clear()
        if len(polls) == 1:
            active.discard(notice_id)
        elif len(polls) == 2:
            active.discard(concept_id)
            active.discard(analysis_id)
            scheduler_runtime._exclusive_running_task_ids.discard(analysis_id)
        return len(polls) == 3

    monkeypatch.setattr(scheduler_runtime, "_wait_for_scheduler_poll", finish_poll)
    scheduler_runtime._check_and_run_tasks(mode="standalone")

    if mode == "formal":
        assert polls == [[(alert_id, None)], [(analysis_id, target)], [(concept_id, None)]]
    else:
        assert polls == [[(concept_id, None), (alert_id, None)], [], [(analysis_id, target)]]
    assert worker.return_value.start.call_count == 3
    status = scheduler_runtime.read_release_analysis_recovery_status()
    assert status["request_id"] == requested["request_id"] and status["status"] == "DISPATCHED"
    assert not request_path.exists()


def test_research_recovery_request_is_explicit_and_isolated(
    tmp_path: Path,
) -> None:
    request_path = tmp_path / "release-analysis-recovery-request.json"
    row = {
        "id": 37,
        "task_type": "analysis_fast",
        "enabled": 1,
        "script_path": "tools/run_ai_recommendation_premarket.py",
        "script_args": "--top-n 80 --min-score 62 --json",
    }
    with (
        patch.object(
            scheduler_runtime,
            "_release_analysis_recovery_request_path",
            return_value=request_path,
        ),
        patch.object(
            scheduler_runtime,
            "_scheduler_build_commit_sha",
            return_value="a" * 40,
        ),
        patch.object(
            scheduler_runtime,
            "release_analysis_recovery_readiness",
            return_value=(True, "ready", {"target_trade_date": "2026-10-23"}),
        ),
    ):
        request = scheduler_runtime.request_release_analysis_recovery(
            MagicMock(),
            "2026-10-23",
            mode="research",
        )
        attached = scheduler_runtime._attach_release_analysis_recovery_request(
            MagicMock(),
            [row],
            now=datetime(2026, 10, 24, 23),
        )

    assert request["mode"] == "research"
    assert attached["mode"] == "research"
    assert row["_release_analysis_research_mode"] is True


def test_release_dependency_rejects_exact_build_receipt_for_old_target_date():
    build_sha = "c" * 40
    downstream = {"id": 905, "task_type": "hot_fused"}
    dependencies = []
    for index, task_type in enumerate(
        readiness_contract.RELEASE_DATA_CATCHUP_DEPENDENCIES["hot_fused"]
    ):
        target_date = "2026-08-26" if index == 0 else "2026-08-27"
        dependency = _release_terminal_row(
            task_type,
            task_id=910 + index,
            build_sha=build_sha,
            target_date=target_date,
        )
        dependency.update(
            {
                "_release_expected_target_required": True,
                "_release_expected_target_available": True,
                "_release_expected_target_date": "2026-08-27",
            }
        )
        dependencies.append(dependency)
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ):
        ready, reason = scheduler_runtime._release_catchup_dependencies_ready(
            downstream,
            [downstream, *dependencies],
        )
    assert not ready
    assert reason == "hot_rank_ths:exact_build_not_ready"


def test_release_analysis_pools_wait_for_every_exact_build_market_input():
    build_sha = "c" * 40
    for downstream_type in ("analysis_upper_evidence_prepare", "analysis_fast"):
        dependencies = readiness_contract.RELEASE_DATA_CATCHUP_DEPENDENCIES[
            downstream_type
        ]
        downstream = {"id": 950, "task_type": downstream_type}
        exact_rows = [
            _release_terminal_row(
                dependency,
                task_id=951 + index,
                build_sha=build_sha,
                finished_at=datetime(2026, 8, 27, 2, 0),
            )
            for index, dependency in enumerate(dependencies)
        ]
        with patch(
            "server.api.scheduler_runtime._scheduler_build_commit_sha",
            return_value=build_sha,
        ):
            ready, reason = scheduler_runtime._release_catchup_dependencies_ready(
                downstream,
                [downstream, *exact_rows],
            )
            assert ready, reason

            # An unavailable mutable notice collector cannot veto complete
            # strategy inputs, including the atomic announcement receipt.
            for notice_status in ("failed", "running"):
                notice = _release_terminal_row(
                    "notice_eastmoney",
                    task_id=970,
                    build_sha=build_sha,
                    status=notice_status,
                    valid_evidence=False,
                )
                ready, reason = scheduler_runtime._release_catchup_dependencies_ready(
                    downstream,
                    [downstream, *exact_rows, notice],
                )
                assert ready, reason

            missing_announcement = [
                item for item in exact_rows
                if item["task_type"] != "qmt_announcement_pit"
            ]
            ready, reason = scheduler_runtime._release_catchup_dependencies_ready(
                downstream,
                [downstream, *missing_announcement],
            )
            assert not ready
            assert reason == "qmt_announcement_pit:missing_or_duplicate"

            for dependency_row in exact_rows:
                original_build = dependency_row["_release_terminal_build_sha"]
                dependency_row["_release_terminal_build_sha"] = "b" * 40
                ready, reason = (
                    scheduler_runtime._release_catchup_dependencies_ready(
                        downstream,
                        [downstream, *exact_rows],
                    )
                )
                assert not ready
                assert reason == (
                    f"{dependency_row['task_type']}:exact_build_not_ready"
                )
                dependency_row["_release_terminal_build_sha"] = original_build


def test_release_catchup_history_attachment_is_select_only():
    source = inspect.getsource(scheduler_runtime._attach_release_catchup_history).upper()
    assert "SELECT HISTORY.ID" in source
    assert "HISTORY.TRIGGER_SOURCE" in source
    assert "_RELEASE_TERMINAL_TRIGGER_SOURCE" in source
    assert "GROUP BY TASK_ID, TASK_TYPE" in source
    assert "TASK_ID=:RELEASE_TASK_ID_" in source
    assert "TASK_TYPE=:RELEASE_TASK_TYPE_" in source
    for token in ("INSERT ", "UPDATE ", "DELETE ", "ALTER ", "CREATE "):
        assert token not in source


def test_release_catchup_rejects_hash_drift_and_malformed_evidence_fail_closed():
    build_sha = "c" * 40
    row = _release_terminal_row(
        "stock_finance",
        task_id=906,
        build_sha=build_sha,
        finished_at=datetime(2026, 8, 27, 2, 0),
    )
    assert scheduler_runtime._release_history_evidence_valid(row, build_sha)

    evidence = json.loads(row["_release_terminal_output"])
    evidence["validation_message"] = "drifted after hashing"
    row["_release_terminal_output"] = json.dumps(evidence, sort_keys=True)
    assert not scheduler_runtime._release_history_evidence_valid(row, build_sha)

    evidence["task_id"] = {"unexpected": True}
    row["_release_terminal_output"] = json.dumps(evidence, sort_keys=True)
    assert not scheduler_runtime._release_history_evidence_valid(row, build_sha)


def test_release_pending_gate_prevents_ordinary_cron_bypass_without_authority():
    build_sha = "c" * 40
    old = _release_terminal_row(
        "analysis_fast",
        task_id=907,
        build_sha="b" * 40,
        finished_at=datetime(2026, 8, 27, 8, 30),
    )
    old["_release_catchup_authorized"] = False
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ):
        assert scheduler_runtime._release_build_catchup_pending(old)
        assert not scheduler_runtime._release_build_catchup_allowed(
            old,
            now=datetime(2026, 8, 27, 8, 31),
        )

        exact = _release_terminal_row(
            "analysis_fast",
            task_id=907,
            build_sha=build_sha,
            finished_at=datetime(2026, 8, 27, 8, 30),
        )
        assert not scheduler_runtime._release_build_catchup_pending(exact)


def _daily_recovery_engine():
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with engine.begin() as connection:
        connection.execute(sql_text("""
            CREATE TABLE si_trade_calendar (
                trade_date TEXT PRIMARY KEY,
                trade_status INTEGER NOT NULL
            )
        """))
        connection.execute(sql_text("""
            CREATE TABLE st_strategy_governance_run (
                run_uid TEXT NOT NULL,
                trade_date TEXT NOT NULL,
                run_revision INTEGER NOT NULL,
                is_canonical INTEGER NOT NULL,
                status TEXT NOT NULL,
                result_hash TEXT NOT NULL,
                created_at TEXT NOT NULL,
                finished_at TEXT
            )
        """))
        connection.execute(sql_text("""
            CREATE TABLE st_scheduled_task_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_uid TEXT NOT NULL,
                task_type TEXT NOT NULL,
                run_at TEXT NOT NULL,
                finished_at TEXT,
                status TEXT NOT NULL,
                exit_code INTEGER,
                output TEXT,
                build_sha TEXT
            )
        """))
        connection.execute(sql_text("""
            CREATE TABLE st_daily_delivery_session (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_uid TEXT NOT NULL,
                run_id TEXT NOT NULL,
                trade_date TEXT NOT NULL,
                release_id TEXT NOT NULL,
                strategy_release_id TEXT NOT NULL,
                status TEXT NOT NULL,
                latest_generation INTEGER NOT NULL DEFAULT 0,
                canonical_receipt_uid TEXT
            )
        """))
        connection.execute(sql_text("""
            CREATE TABLE st_daily_delivery_receipt (
                receipt_uid TEXT PRIMARY KEY,
                session_uid TEXT NOT NULL,
                generation INTEGER NOT NULL,
                status TEXT NOT NULL,
                scheduler_run_uid TEXT NOT NULL,
                stage_name TEXT NOT NULL,
                release_id TEXT NOT NULL,
                strategy_release_id TEXT NOT NULL,
                retryable INTEGER NOT NULL,
                receipt_json TEXT NOT NULL,
                receipt_sha256 TEXT NOT NULL
            )
        """))
        connection.execute(
            sql_text(
                "INSERT INTO si_trade_calendar (trade_date, trade_status) "
                "VALUES (:watermark, 1), (:first, 1), (:second, 1)"
            ),
            {
                "watermark": "2026-08-31",
                "first": "2026-09-01",
                "second": "2026-09-02",
            },
        )
        connection.execute(
            sql_text("""
                INSERT INTO st_strategy_governance_run
                (run_uid, trade_date, run_revision, is_canonical, status,
                 result_hash, created_at, finished_at)
                VALUES (:run_uid, '2026-08-31', 1, 1, 'COMPLETED',
                        :result_hash, '2026-08-31 22:35:00',
                        '2026-08-31 22:35:00')
            """),
            {"run_uid": "c" * 32, "result_hash": "c" * 64},
        )
    _insert_completed_delivery(engine, "2026-08-31", "8")
    return engine


def _insert_completed_governance(engine, trade_date: str, token: str) -> None:
    with engine.begin() as connection:
        connection.execute(sql_text("""
            INSERT INTO st_strategy_governance_run
            (run_uid, trade_date, run_revision, is_canonical, status,
             result_hash, created_at, finished_at)
            VALUES (:run_uid, :trade_date, 1, 1, 'COMPLETED',
                    :result_hash, :created_at, :created_at)
        """), {
            "run_uid": token * 32,
            "trade_date": trade_date,
            "result_hash": token * 64,
            "created_at": f"{trade_date} 22:35:00",
        })


def _insert_completed_delivery(engine, trade_date: str, token: str) -> None:
    receipt = _daily_delivery_receipt(trade_date)
    receipt["scheduler_run_uid"] = token * 32
    core = dict(receipt)
    core.pop("delivery_receipt_sha256", None)
    receipt["delivery_receipt_sha256"] = scheduler_runtime.canonical_sha256(core)
    with engine.begin() as connection:
        connection.execute(sql_text("""
            INSERT INTO st_scheduled_task_history
                (run_uid, task_type, run_at, finished_at, status, exit_code,
                 output, build_sha)
            VALUES (:run_uid, 'strategy_governance_daily', :run_at, :finished_at,
                    'success', 0, :output, :build_sha)
        """), {
            "run_uid": receipt["scheduler_run_uid"],
            "run_at": f"{trade_date} 22:35:00",
            "finished_at": f"{trade_date} 22:36:00",
            "output": json.dumps(receipt),
            "build_sha": receipt["build_sha"],
        })


def _blocked_daily_session_row(
    trade_date: str,
    release_id: str,
    *,
    retryable: bool = False,
) -> dict[str, object]:
    identity = scheduler_runtime.daily_session_identity(trade_date, release_id)
    strategy_release_id = "d" * 64
    scheduler_run_uid = "e" * 32
    receipt = scheduler_runtime.build_terminal_delivery_receipt(
        session={
            **identity,
            "strategy_release_id": strategy_release_id,
        },
        scheduler_run_uid=scheduler_run_uid,
        stage_name="qmt_announcement_pit",
        status="BLOCKED",
        strategy_release_id=strategy_release_id,
        retryable=retryable,
        error_code="TEST_BLOCKED",
        error_detail="sealed test block",
    )
    source_receipt_hash = receipt.pop("receipt_sha256")
    generation = 1
    receipt_uid = scheduler_runtime.canonical_sha256({
        "session_uid": identity["session_uid"],
        "generation": generation,
        "scheduler_run_uid": scheduler_run_uid,
        "receipt_sha256": source_receipt_hash,
    })
    stored = {
        **receipt,
        "generation": generation,
        "receipt_uid": receipt_uid,
    }
    stored_hash = scheduler_runtime.canonical_sha256(stored)
    stored["receipt_sha256"] = stored_hash
    return {
        **identity,
        "strategy_release_id": strategy_release_id,
        "status": "BLOCKED",
        "latest_generation": generation,
        "canonical_receipt_uid": receipt_uid,
        "stored_receipt_uid": receipt_uid,
        "receipt_session_uid": identity["session_uid"],
        "receipt_generation": generation,
        "stored_receipt_status": "BLOCKED",
        "receipt_scheduler_run_uid": scheduler_run_uid,
        "receipt_stage_name": "qmt_announcement_pit",
        "receipt_release_id": release_id,
        "receipt_strategy_release_id": strategy_release_id,
        "stored_retryable": 1 if retryable else 0,
        "receipt_json": json.dumps(
            stored,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ),
        "stored_receipt_sha256": stored_hash,
    }


def _insert_blocked_daily_session(
    engine,
    trade_date: str,
    release_id: str,
    *,
    retryable: bool = False,
) -> dict[str, object]:
    row = _blocked_daily_session_row(
        trade_date,
        release_id,
        retryable=retryable,
    )
    with engine.begin() as connection:
        connection.execute(sql_text("""
            INSERT INTO st_daily_delivery_session
                (session_uid, run_id, trade_date, release_id,
                 strategy_release_id, status, latest_generation,
                 canonical_receipt_uid)
            VALUES
                (:session_uid, :run_id, :trade_date, :release_id,
                 :strategy_release_id, :status, :latest_generation,
                 :canonical_receipt_uid)
        """), row)
        connection.execute(sql_text("""
            INSERT INTO st_daily_delivery_receipt
                (receipt_uid, session_uid, generation, status,
                 scheduler_run_uid, stage_name, release_id,
                 strategy_release_id, retryable, receipt_json,
                 receipt_sha256)
            VALUES
                (:stored_receipt_uid, :receipt_session_uid,
                 :receipt_generation, :stored_receipt_status,
                 :receipt_scheduler_run_uid, :receipt_stage_name,
                 :receipt_release_id, :receipt_strategy_release_id,
                 :stored_retryable, :receipt_json,
                 :stored_receipt_sha256)
        """), row)
    return row


def test_daily_recovery_dag_uses_latest_closed_session_across_cutoff_and_midnight():
    engine = _daily_recovery_engine()
    rows = [
        {"task_type": task_type}
        for task_type in sorted(
            readiness_contract.DAILY_RESULT_RECOVERY_TASK_TYPES
            - readiness_contract.DAILY_DATA_INGESTION_TASK_TYPES
        )
    ]

    # All daily stages advance when the next session closes, regardless of
    # whether an earlier day has a terminal receipt.
    assert scheduler_runtime._attach_daily_recovery_targets(
        engine,
        rows,
        now=datetime(2026, 9, 2, 15, 9),
    )
    assert {
        row["_scheduler_target_trade_date"] for row in rows
    } == {"2026-09-01"}

    assert scheduler_runtime._attach_daily_recovery_targets(
        engine,
        rows,
        now=datetime(2026, 9, 2, 15, 10),
    )
    assert {
        row["_scheduler_target_trade_date"] for row in rows
    } == {"2026-09-02"}

    assert scheduler_runtime._attach_daily_recovery_targets(
        engine,
        rows,
        now=datetime(2026, 9, 2, 22, 25),
    )
    assert {
        row["_scheduler_target_trade_date"] for row in rows
    } == {"2026-09-02"}

    assert scheduler_runtime._attach_daily_recovery_targets(
        engine,
        rows,
        now=datetime(2026, 9, 3, 1, 5),
    )
    assert {
        row["_scheduler_target_trade_date"] for row in rows
    } == {"2026-09-02"}

    # Completing old governance cannot change the latest calendar target.
    _insert_completed_governance(engine, "2026-09-01", "a")
    assert scheduler_runtime._attach_daily_recovery_targets(
        engine,
        rows,
        now=datetime(2026, 9, 3, 1, 6),
    )
    assert {
        row["_scheduler_target_trade_date"] for row in rows
    } == {"2026-09-02"}

    # An old final receipt likewise stays audit history.
    _insert_completed_delivery(engine, "2026-09-01", "9")
    assert scheduler_runtime._attach_daily_recovery_targets(
        engine,
        rows,
        now=datetime(2026, 9, 3, 1, 7),
    )
    assert {
        row["_scheduler_target_trade_date"] for row in rows
    } == {"2026-09-02"}
    engine.dispose()


def test_ingestion_advances_daily_while_prior_delivery_remains_blocked():
    engine = _daily_recovery_engine()
    _insert_blocked_daily_session(engine, "2026-09-01", "b" * 40)
    _insert_blocked_daily_session(engine, "2026-09-02", "b" * 40)
    rows = [
        {"task_type": task_type}
        for task_type in sorted(readiness_contract.DAILY_DATA_INGESTION_TASK_TYPES)
    ] + [{"task_type": "analysis_fast"}]
    with patch.object(scheduler_runtime, "_scheduler_build_commit_sha", return_value="b" * 40):
        assert scheduler_runtime._attach_daily_recovery_targets(
            engine, rows, now=datetime(2026, 9, 2, 22, 25)
        )
        assert all(row["_scheduler_target_trade_date"] == "2026-09-02" for row in rows[:-1])
        assert rows[-1]["_scheduler_target_available"] is False
        assert rows[-1]["_scheduler_target_block_reason"].startswith("delivery_recovery_suppressed:")
        with engine.begin() as connection:
            connection.execute(sql_text(
                "INSERT INTO si_trade_calendar VALUES ('2026-09-03', 1), ('2026-09-04', 1)"
            ))
        assert scheduler_runtime._attach_daily_recovery_targets(
            engine, rows, now=datetime(2026, 9, 3, 15, 9)
        )
        assert all(row["_scheduler_target_trade_date"] == "2026-09-02" for row in rows[:-1])
        assert scheduler_runtime._attach_daily_recovery_targets(
            engine, rows, now=datetime(2026, 9, 3, 15, 10)
        )
        assert all(row["_scheduler_target_trade_date"] == "2026-09-03" for row in rows[:-1])
        # Tomorrow's calendar row is known but cannot become today's target.
        assert all(row["_scheduler_target_trade_date"] != "2026-09-04" for row in rows)
    engine.dispose()


def test_ingestion_survives_delivery_receipt_error_but_not_calendar_error():
    engine = _daily_recovery_engine()
    rows = [{"task_type": "qmt_stock_daily_canonical"}, {"task_type": "analysis_fast"}]
    with patch.object(
        scheduler_runtime, "_daily_result_recovery_target",
        side_effect=RuntimeError("delivery receipt seal differs"),
    ):
        assert not scheduler_runtime._attach_daily_recovery_targets(
            engine, rows, now=datetime(2026, 9, 2, 22, 25)
        )
    assert rows[0]["_scheduler_target_trade_date"] == "2026-09-02"
    assert "delivery receipt seal differs" in rows[1]["_scheduler_target_block_reason"]
    with patch.object(
        scheduler_runtime, "authoritative_closed_trade_date",
        side_effect=RuntimeError("calendar query failed"),
    ):
        assert not scheduler_runtime._attach_daily_recovery_targets(
            engine, rows, now=datetime(2026, 9, 2, 22, 25)
        )
    assert not any(row["_scheduler_target_available"] for row in rows)
    assert "calendar query failed" in rows[0]["_scheduler_target_block_reason"]
    engine.dispose()


@pytest.mark.parametrize("target", ["", "invalid", "2026-09-03", "2026-09-02"])
def test_ingestion_rejects_invalid_future_and_preclose_targets(target):
    rows = [{"task_type": "qmt_stock_daily_canonical"}]
    with patch.object(scheduler_runtime, "authoritative_closed_trade_date", return_value=target):
        assert not scheduler_runtime._attach_daily_recovery_targets(
            None, rows, now=datetime(2026, 9, 2, 15, 9)
        )
    assert rows[0]["_scheduler_target_available"] is False


def test_recent_source_repair_is_not_gated_by_strategy_delivery():
    loop = inspect.getsource(scheduler_runtime._check_and_run_tasks)
    assert "_daily_result_pipeline_gate(" not in loop
    assert "_qmt_windows_dispatch_preflight(" in loop
    assert "_strategy_pipeline_dependencies_ready(" in loop
    assert not readiness_contract.DAILY_DATA_INGESTION_TASK_TYPES & {
        "analysis_fast", "analysis_upper_evidence_prepare", "strategy_governance_daily",
        "final_pool_wecom_delivery", "trading_v3_close_decision",
    }


def test_notice_collection_keeps_independent_daily_recovery():
    engine = _daily_recovery_engine()
    notice = {
        "task_type": "notice_eastmoney",
        "enabled": 1,
        "cron_time": "20:15",
        "last_triggered_at": None,
        "last_run_status": None,
    }
    now = datetime(2026, 9, 2, 22, 25)
    assert readiness_contract.DAILY_RESULT_RECOVERY_DEPENDENCIES[
        "notice_eastmoney"
    ] == ()
    assert "notice_eastmoney" in readiness_contract.DAILY_DATA_INGESTION_TASK_TYPES
    assert "notice_eastmoney" in readiness_contract.MANUAL_SCHEDULER_RUN_FORBIDDEN_TASK_TYPES
    assert scheduler_runtime._task_timeout_minutes({"task_type": "notice_eastmoney"}) == max(
        1, scheduler_runtime.DEFAULT_TASK_TIMEOUT_MINUTES
    )
    assert scheduler_runtime._attach_daily_recovery_targets(
        engine, [notice], now=now
    )
    assert notice["_scheduler_target_trade_date"] == "2026-09-02"
    assert scheduler_runtime._strategy_pipeline_dependencies_ready(
        notice, engine, now
    ) == (True, "not_applicable")
    assert scheduler_runtime._release_catchup_dependencies_ready(
        notice, [notice]
    ) == (True, "not_applicable")
    assert scheduler_runtime._cron_due(notice, now=now)
    engine.dispose()


def test_acquisition_monitor_runs_closed_days_with_bounded_existing_lane():
    from tools.ensure_quality_gate import TASKS

    row = next(item for item in TASKS if item["task_type"] == "acquisition_quality_check")
    with patch.object(scheduler_runtime, "_is_trade_day", side_effect=AssertionError("observer must inspect calendar failures")):
        assert scheduler_runtime._should_skip_non_trading_day(row, None, datetime(2026, 9, 5)) is False
    assert scheduler_runtime._task_timeout_minutes(row) == 2
    assert scheduler_runtime._uses_delivery_lane(row)
    assert scheduler_runtime.scheduler_task_host_owner(row) == scheduler_runtime.SCHEDULER_OWNER_LINUX
    assert row["task_type"] not in readiness_contract.DAILY_RESULT_TARGET_BOUND_TASK_TYPES
    assert row["task_type"] not in readiness_contract.RELEASE_DATA_CATCHUP_TASK_TYPES
    for mutation in (
        {"script_path": "tools/run_single_table.py"},
        {"script_args": "--apply --acquisition --json --fail-on-warn"},
        {"date_param": "2026-09-01"},
    ):
        changed = {**row, **mutation}
        assert not scheduler_runtime._is_acquisition_quality_check(changed)
        assert not scheduler_runtime._uses_delivery_lane(changed)


def test_daily_and_release_capital_flow_wait_for_exact_daily_input():
    for graph in (
        readiness_contract.RELEASE_DATA_CATCHUP_DEPENDENCIES,
        readiness_contract.DAILY_RESULT_RECOVERY_DEPENDENCIES,
        scheduler_runtime._DAILY_ANALYSIS_EVIDENCE_DEPENDENCIES,
    ):
        assert graph["capital_flow_batch_fast"] == ("qmt_stock_daily_canonical",)


@pytest.mark.parametrize("now,expected_due", [
    (datetime(2026, 9, 2, 15, 34), False),
    (datetime(2026, 9, 2, 15, 44), False),
    (datetime(2026, 9, 2, 15, 45), True),
    (datetime(2026, 9, 2, 23, 59), True),
    (datetime(2026, 9, 3, 1, 5), True),
])
def test_early_successful_daily_capture_reopens_after_maturity_without_rewriting_history(
    now, expected_due,
):
    from server.common.qmt_daily_market_truth import QmtDailyMarketNotFinal

    engine = _daily_recovery_engine()
    daily = {
        "task_type": "qmt_stock_daily_canonical", "enabled": 1,
        "cron_time": "15:45", "last_run_status": "success",
        "last_triggered_at": datetime(2026, 9, 2, 15, 10),
        "last_run_at": datetime(2026, 9, 2, 15, 10),
        "last_run_duration": 780,
        "last_run_output": json.dumps({"target_trade_date": "2026-09-02"}),
    }
    original = dict(daily)
    turnover = {"task_type": "target_turnover_snapshot", "enabled": 1}
    with patch.object(
        scheduler_runtime, "load_qmt_daily_market_truth",
        side_effect=QmtDailyMarketNotFinal("captured before final close"),
    ) as verify:
        assert scheduler_runtime._attach_daily_recovery_targets(
            engine, [daily, turnover], now=now,
        )
    assert verify.call_args.kwargs == {
        "start_date": "2026-09-02", "end_date": "2026-09-02",
        "decision_known_at": now,
    }
    assert {key: daily[key] for key in original} == original
    assert daily["_qmt_daily_truth_ready"] is False
    assert daily["_qmt_daily_finality_recovery_due"] is True
    assert turnover["_dependency_recovery_due"] is False
    assert scheduler_runtime._cron_due(daily, now=now) is expected_due
    assert scheduler_runtime._overdue_cron_allowed(
        daily, now=now, cron_time="15:45",
        startup_time=datetime(2026, 9, 2, 9, 0),
    ) is expected_due
    engine.dispose()


@pytest.mark.parametrize("error", [None, RuntimeError("attested row fingerprint differs")])
def test_mature_or_corrupt_daily_success_cannot_trigger_early_capture_repair(error):
    engine = _daily_recovery_engine()
    now = datetime(2026, 9, 2, 22, 25)
    daily = {
        "task_type": "qmt_stock_daily_canonical", "enabled": 1,
        "cron_time": "15:45", "last_run_status": "success",
        "last_triggered_at": datetime(2026, 9, 2, 15, 45),
        "last_run_output": json.dumps({"target_trade_date": "2026-09-02"}),
        "_qmt_daily_finality_recovery_due": True,
    }
    turnover = {"task_type": "target_turnover_snapshot", "enabled": 1}
    with patch.object(
        scheduler_runtime, "load_qmt_daily_market_truth", side_effect=error,
    ):
        assert scheduler_runtime._attach_daily_recovery_targets(
            engine, [daily, turnover], now=now,
        )
    assert daily["_qmt_daily_finality_recovery_due"] is False
    assert daily["_qmt_daily_truth_ready"] is (error is None)
    assert turnover["_dependency_recovery_due"] is (error is None)
    assert not scheduler_runtime._cron_due(daily, now=now)
    assert not scheduler_runtime._overdue_cron_allowed(
        daily, now=now, cron_time="15:45",
        startup_time=datetime(2026, 9, 2, 9, 0),
    )
    engine.dispose()


def test_failed_daily_recapture_retains_completion_based_retry_throttle():
    engine = _daily_recovery_engine()
    daily = {
        "task_type": "qmt_stock_daily_canonical", "enabled": 1,
        "cron_time": "15:45", "last_run_status": "failed",
        "last_triggered_at": datetime(2026, 9, 2, 22, 0),
        "last_run_at": datetime(2026, 9, 2, 22, 0),
        "last_run_duration": 60,
        "last_run_output": json.dumps({"target_trade_date": "2026-09-02"}),
        "_qmt_daily_finality_recovery_due": True,
    }
    with patch.object(scheduler_runtime, "load_qmt_daily_market_truth") as verify:
        assert scheduler_runtime._attach_daily_recovery_targets(
            engine, [daily], now=datetime(2026, 9, 2, 22, 2),
        )
    verify.assert_not_called()
    assert daily["_qmt_daily_finality_recovery_due"] is False
    for minute, expected_due in ((15, False), (16, True)):
        now = datetime(2026, 9, 2, 22, minute)
        assert scheduler_runtime._cron_due(daily, now=now) is expected_due
        assert scheduler_runtime._critical_cron_catchup_allowed(
            daily, now=now, cron_time="15:45",
        ) is expected_due
    engine.dispose()


def test_research_pool_does_not_accept_successful_daily_with_unready_truth():
    now = datetime(2026, 9, 2, 22, 25)
    rows = [{
        "task_type": task_type, "enabled": 1,
        "last_run_status": "success",
        "last_triggered_at": datetime(2026, 9, 2, 18, 30),
        "last_run_output": json.dumps({"target_trade_date": "2026-09-02"}),
        **({"_qmt_daily_truth_ready": False} if task_type == "qmt_stock_daily_canonical" else {}),
    } for task_type in scheduler_runtime.RESEARCH_POOL_DEPENDENCY_TASK_TYPES]
    research = {"task_type": scheduler_runtime.RESEARCH_POOL_TASK_TYPE}
    with patch.object(
        scheduler_runtime, "authoritative_closed_trade_date", return_value="2026-09-02",
    ):
        assert scheduler_runtime._attach_research_pool_recovery_target(
            None, [*rows, research], now=now,
        )
    assert research["_research_pool_dependencies_ready"] is False
    assert research["_scheduler_target_block_reason"] == "qmt_stock_daily_canonical:exact_target_not_ready"
    assert scheduler_runtime._strategy_pipeline_dependencies_ready(
        research, None, now,
    ) == (False, "qmt_stock_daily_canonical:exact_target_not_ready")


@pytest.mark.parametrize("error", [
    None,
    scheduler_runtime.QmtDailyMarketNotFinal("captured before final close"),
    RuntimeError("attested row fingerprint differs"),
])
def test_daily_dependency_dispatch_rechecks_truth_after_successful_immutable_history(error):
    now = datetime(2026, 9, 2, 22, 25)
    engine = MagicMock()
    connection = engine.connect.return_value.__enter__.return_value
    connection.execute.return_value.mappings.side_effect = [
        [{"task_type": "qmt_stock_daily_canonical", "enabled": 1}], [],
    ]
    row = {
        "task_type": "target_turnover_snapshot",
        "_scheduler_target_trade_date": "2026-09-02",
    }
    with patch.object(
        scheduler_runtime, "_scheduler_build_commit_sha", return_value="a" * 40,
    ), patch.object(
        scheduler_runtime, "evaluate_immutable_daily_dependency_histories",
        return_value=(True, "ready"),
    ), patch.object(
        scheduler_runtime, "load_qmt_daily_market_truth", side_effect=error,
    ) as verify:
        ready, reason = scheduler_runtime._strategy_pipeline_dependencies_ready(
            row, engine, now,
        )
    assert ready is (error is None)
    assert reason == ("ready" if error is None else f"qmt_stock_daily_canonical:{type(error).__name__}")
    assert verify.call_args.kwargs == {
        "start_date": "2026-09-02", "end_date": "2026-09-02",
        "decision_known_at": now,
    }


@pytest.mark.parametrize("status", ["success", "blocked", "failed"])
def test_morning_prior_session_attempt_does_not_suppress_new_close_target(status):
    row = {
        "task_type": "qmt_stock_daily_canonical", "cron_time": "15:45",
        "_scheduler_target_available": True,
        "_scheduler_target_trade_date": "2026-09-04",
        "last_triggered_at": datetime(2026, 9, 4, 9, 0),
        "last_run_at": datetime(2026, 9, 4, 9, 0),
        "last_run_status": status,
        "last_run_output": json.dumps({"target_trade_date": "2026-09-03", "retryable": False}),
    }
    assert not scheduler_runtime._cron_due(row, now=datetime(2026, 9, 4, 15, 44))
    assert scheduler_runtime._cron_due(row, now=datetime(2026, 9, 4, 15, 46))
    assert scheduler_runtime._critical_cron_catchup_allowed(
        row, now=datetime(2026, 9, 4, 15, 46), cron_time="15:45"
    )
    if status != "failed":
        same_target = {**row, "last_run_output": json.dumps({
            "target_trade_date": "2026-09-04", "retryable": False,
        })}
        assert not scheduler_runtime._cron_due(same_target, now=datetime(2026, 9, 4, 15, 46))
        assert not scheduler_runtime._critical_cron_catchup_allowed(
            same_target, now=datetime(2026, 9, 4, 15, 46), cron_time="15:45"
        )


@pytest.mark.parametrize("output", [
    "", "provider request failed", "{malformed json}",
    json.dumps({"target_trade_date": "not-a-date"}),
    json.dumps({"target_trade_date": "2026-09-02", "trade_date": "2026-09-03"}),
    json.dumps({"target_trade_date": "2026-09-04"}),
])
@pytest.mark.parametrize("status", ["success", "blocked", "failed"])
def test_unproven_or_newer_previous_target_cannot_bypass_same_day_suppression(output, status):
    row = {
        "task_type": "qmt_stock_daily_canonical", "cron_time": "15:45",
        "_scheduler_target_available": True,
        "_scheduler_target_trade_date": "2026-09-03",
        "last_triggered_at": datetime(2026, 9, 4, 15, 45),
        "last_run_at": datetime(2026, 9, 4, 15, 45),
        "last_run_status": status,
        "last_run_output": output,
    }
    assert not scheduler_runtime._bound_daily_target_has_changed(row)
    assert not scheduler_runtime._cron_due(row, now=datetime(2026, 9, 4, 15, 46))
    if status != "failed":
        assert not scheduler_runtime._critical_cron_catchup_allowed(
            row, now=datetime(2026, 9, 4, 15, 46), cron_time="15:45"
        )


@pytest.mark.parametrize(
    "now", [datetime(2026, 9, 9, 23, 55), datetime(2026, 9, 10, 0, 5)]
)
def test_all_daily_stages_use_latest_session_without_changing_old_audit(now):
    engine = _daily_recovery_engine()
    with engine.begin() as connection:
        connection.execute(sql_text(
            "INSERT INTO si_trade_calendar (trade_date, trade_status) "
            "VALUES ('2026-09-05', 0), ('2026-09-09', 1)"
        ))
    _insert_blocked_daily_session(engine, "2026-09-02", "b" * 40)
    _insert_blocked_daily_session(engine, "2026-09-05", "a" * 40)

    def audit_rows():
        with engine.connect() as connection:
            return {
                table: [dict(row) for row in connection.execute(sql_text(
                    f"SELECT * FROM {table} ORDER BY {key}"
                )).mappings()]
                for table, key in (
                    ("st_daily_delivery_session", "session_uid"),
                    ("st_daily_delivery_receipt", "receipt_uid"),
                    ("st_scheduled_task_history", "run_uid"),
                )
            }

    before = audit_rows()
    rows = [{"task_type": task_type} for task_type in sorted(
        readiness_contract.DAILY_RESULT_RECOVERY_TASK_TYPES
    )]
    with patch.object(scheduler_runtime, "_scheduler_build_commit_sha", return_value="b" * 40):
        assert scheduler_runtime._attach_daily_recovery_targets(engine, rows, now=now)
        assert scheduler_runtime._attach_release_catchup_expected_targets(engine, rows, now=now)
    assert all(row["_scheduler_target_available"] for row in rows)
    assert {row["_scheduler_target_trade_date"] for row in rows} == {"2026-09-09"}
    assert {
        row["_release_expected_target_date"] for row in rows
        if row.get("_release_expected_target_required")
    } == {"2026-09-09"}
    assert audit_rows() == before
    engine.dispose()


@pytest.mark.parametrize("calendar_status", [None, 0, 2])
def test_latest_daily_recovery_rejects_missing_or_invalid_calendar_authority(calendar_status):
    engine = _daily_recovery_engine()
    with engine.begin() as connection:
        connection.execute(sql_text("DELETE FROM si_trade_calendar WHERE trade_date='2026-09-02'"))
        if calendar_status is not None:
            connection.execute(sql_text(
                "INSERT INTO si_trade_calendar (trade_date, trade_status) "
                "VALUES ('2026-09-02', :status)"
            ), {"status": calendar_status})
    _insert_blocked_daily_session(engine, "2026-09-02", "a" * 40)
    with patch.object(scheduler_runtime, "authoritative_closed_trade_date", return_value="2026-09-02"):
        with pytest.raises(RuntimeError, match="calendar is incomplete or ambiguous"):
            scheduler_runtime._daily_result_recovery_target(
                engine, now=datetime(2026, 9, 2, 23, 55)
            )
    engine.dispose()


def test_latest_current_build_terminal_block_is_not_overridden_by_old_history():
    engine = _daily_recovery_engine()
    with engine.begin() as connection:
        connection.execute(sql_text(
            "INSERT INTO si_trade_calendar (trade_date, trade_status) "
            "VALUES ('2026-08-30', 0)"
        ))
    _insert_blocked_daily_session(engine, "2026-08-30", "a" * 40)
    for trade_date in ("2026-09-01", "2026-09-02"):
        _insert_blocked_daily_session(engine, trade_date, "b" * 40, retryable=False)
    _insert_completed_delivery(engine, "2026-09-02", "a")
    with patch.object(scheduler_runtime, "_scheduler_build_commit_sha", return_value="b" * 40):
        assert scheduler_runtime._daily_result_recovery_target(
            engine, now=datetime(2026, 9, 2, 23, 55)
        ) is None
    engine.dispose()


def test_daily_recovery_leaves_prior_release_session_in_history_after_next_close():
    engine = _daily_recovery_engine()
    with engine.begin() as connection:
        connection.execute(sql_text(
            "INSERT INTO si_trade_calendar (trade_date, trade_status) "
            "VALUES ('2026-09-03', 1)"
        ))
    _insert_blocked_daily_session(
        engine,
        "2026-09-01",
        "a" * 40,
    )
    rows = [{"task_type": "analysis_fast"}]

    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value="b" * 40,
    ):
        assert scheduler_runtime._attach_daily_recovery_targets(
            engine,
            rows,
            now=datetime(2026, 9, 3, 17, 33),
        )

    assert rows[0]["_scheduler_target_trade_date"] == "2026-09-03"
    assert rows[0]["_scheduler_historical_recovery"] is False
    engine.dispose()


def test_daily_recovery_old_nonretryable_block_does_not_block_new_close():
    assert scheduler_runtime._select_daily_result_recovery_target(
        ["2026-09-01", "2026-09-02", "2026-09-03"],
        latest_target="2026-09-03",
        current_build_sha="b" * 40,
        session_rows=[_blocked_daily_session_row(
            "2026-09-02",
            "b" * 40,
        )],
    ) == "2026-09-03"


def test_daily_recovery_current_nonretryable_block_supersedes_old_session():
    assert scheduler_runtime._select_daily_result_recovery_target(
        ["2026-09-01", "2026-09-02", "2026-09-03"],
        latest_target="2026-09-03",
        current_build_sha="b" * 40,
        session_rows=[
            _blocked_daily_session_row("2026-09-03", "a" * 40),
            _blocked_daily_session_row("2026-09-03", "b" * 40),
        ],
    ) is None


def test_daily_recovery_all_current_candidates_suppressed_has_no_target():
    assert scheduler_runtime._select_daily_result_recovery_target(
        ["2026-09-01", "2026-09-02", "2026-09-03"],
        latest_target="2026-09-03",
        current_build_sha="b" * 40,
        session_rows=[
            _blocked_daily_session_row("2026-09-02", "b" * 40),
            _blocked_daily_session_row("2026-09-03", "b" * 40),
        ],
    ) is None


@pytest.mark.parametrize(
    ("blocked_build", "retryable"), [("a" * 40, False), ("b" * 40, True)]
)
def test_latest_delivery_allows_new_build_or_retryable_recovery(blocked_build, retryable):
    assert scheduler_runtime._select_daily_result_recovery_target(
        ["2026-09-03"],
        latest_target="2026-09-03",
        current_build_sha="b" * 40,
        session_rows=[_blocked_daily_session_row(
            "2026-09-03", blocked_build, retryable=retryable
        )],
    ) == "2026-09-03"


def test_daily_recovery_retains_retryable_receipt_after_actual_stage_retry(monkeypatch):
    from server.common import daily_delivery_control as control

    target = "2026-11-06"
    now = datetime(2026, 11, 9, 8, 20)
    first_uid = "1" * 32
    retry_uid = "2" * 32
    first_build = "a" * 40
    next_build = "b" * 40
    strategy_release_id = "c" * 64
    stage_name = "analysis_upper_evidence_prepare"
    session_args = {
        "trade_date": target,
        "release_id": first_build,
        "strategy_release_id": strategy_release_id,
    }
    attempt_args = {
        **session_args,
        "stage_name": stage_name,
        "lease_owner": "windows-edge",
    }
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "development")
    for name in ("PROBIGA_BUILD_COMMIT_SHA", "PROBIGA_EXPECTED_GIT_SHA", "EXPECTED_GIT_SHA"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(control, "_control_now", lambda: now)
    monkeypatch.setattr(scheduler_runtime, "authoritative_closed_trade_date", lambda *_a, **_kw: target)
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    control.privileged_migrate_daily_delivery_schema(engine)
    with engine.begin() as connection:
        connection.execute(sql_text(
            "CREATE TABLE si_trade_calendar (trade_date TEXT PRIMARY KEY, trade_status INTEGER NOT NULL)"
        ))
        connection.execute(sql_text(
            "INSERT INTO si_trade_calendar VALUES (:target, 1)"
        ), {"target": target})

    first = control.start_daily_stage_attempt(
        engine, scheduler_run_uid=first_uid, **attempt_args,
    )
    assert first["attempt_no"] == 1
    with engine.begin() as connection:
        blocked = control.finish_daily_stage_attempt(
            connection, scheduler_run_uid=first_uid, status="blocked",
            error_code="INPUT_NOT_READY", now=now,
        )
        assert blocked["status"] == "BLOCKED"
        session = control.ensure_daily_delivery_session(connection, **session_args)
        receipt = control.persist_terminal_delivery_receipt(
            connection, now=now, receipt=control.build_terminal_delivery_receipt(
                session=session,
                scheduler_run_uid=first_uid,
                stage_name=stage_name,
                status="BLOCKED",
                strategy_release_id=strategy_release_id,
                retryable=True,
                error_code="INPUT_NOT_READY",
            ),
        )
    assert receipt["generation"] == 1

    retry = control.start_daily_stage_attempt(
        engine, scheduler_run_uid=retry_uid, **attempt_args,
    )
    assert retry["attempt_no"] == 2
    assert retry["status"] == "RUNNING"

    def assert_retry_target():
        for build in (first_build, next_build):
            with patch.object(scheduler_runtime, "_scheduler_build_commit_sha", return_value=build):
                assert scheduler_runtime._daily_result_recovery_target(engine, now=now) == target

    assert_retry_target()
    with engine.begin() as connection:
        finished = control.finish_daily_stage_attempt(
            connection, scheduler_run_uid=retry_uid, status="success", now=now,
        )
        assert finished["status"] == "SUCCESS"
        persisted = connection.execute(sql_text(
            "SELECT status, latest_generation, canonical_receipt_uid "
            "FROM st_daily_delivery_session WHERE session_uid=:session_uid"
        ), {"session_uid": first["session_uid"]}).one()
        assert tuple(persisted) == ("RUNNING", 1, receipt["receipt_uid"])
        stored_json = connection.execute(sql_text(
            "SELECT receipt_json FROM st_daily_delivery_receipt WHERE receipt_uid=:receipt_uid"
        ), {"receipt_uid": receipt["receipt_uid"]}).scalar_one()
        assert json.loads(stored_json) == receipt
    assert_retry_target()

    with engine.begin() as connection:
        connection.execute(sql_text(
            "UPDATE st_daily_delivery_receipt SET receipt_json=:payload WHERE receipt_uid=:uid"
        ), {
            "payload": json.dumps({**receipt, "error_code": "TAMPERED"}),
            "uid": receipt["receipt_uid"],
        })
    for build in (first_build, next_build):
        with patch.object(scheduler_runtime, "_scheduler_build_commit_sha", return_value=build):
            with pytest.raises(RuntimeError, match="receipt seal"):
                scheduler_runtime._daily_result_recovery_target(engine, now=now)
    engine.dispose()


def test_latest_delivery_rejects_duplicate_current_build_sessions():
    row = _blocked_daily_session_row("2026-09-03", "b" * 40)
    with pytest.raises(RuntimeError, match="current build session is ambiguous"):
        scheduler_runtime._select_daily_result_recovery_target(
            ["2026-09-03"],
            latest_target="2026-09-03",
            current_build_sha="b" * 40,
            session_rows=[row, dict(row)],
        )


def test_daily_recovery_session_identity_drift_fails_closed():
    drifted = _blocked_daily_session_row("2026-09-03", "b" * 40)
    drifted["session_uid"] = "f" * 64
    with pytest.raises(RuntimeError, match="session identity"):
        scheduler_runtime._select_daily_result_recovery_target(
            ["2026-09-01", "2026-09-02", "2026-09-03"],
            latest_target="2026-09-03",
            current_build_sha="b" * 40,
            session_rows=[drifted],
        )


def test_daily_recovery_receipt_seal_drift_fails_closed():
    drifted = _blocked_daily_session_row("2026-09-03", "b" * 40)
    payload = json.loads(str(drifted["receipt_json"]))
    payload["retryable"] = True
    drifted["receipt_json"] = json.dumps(payload)

    with pytest.raises(RuntimeError, match="receipt seal"):
        scheduler_runtime._select_daily_result_recovery_target(
            ["2026-09-01", "2026-09-02", "2026-09-03"],
            latest_target="2026-09-03",
            current_build_sha="b" * 40,
            session_rows=[drifted],
        )


def test_daily_recovery_nonretryable_receipt_rejects_running_session_status():
    drifted = _blocked_daily_session_row("2026-09-03", "b" * 40)
    drifted["status"] = "RUNNING"

    with pytest.raises(RuntimeError, match="receipt seal"):
        scheduler_runtime._validated_daily_recovery_session(drifted)
    with pytest.raises(RuntimeError, match="receipt seal"):
        scheduler_runtime._select_daily_result_recovery_target(
            ["2026-09-01", "2026-09-02", "2026-09-03"],
            latest_target="2026-09-03",
            current_build_sha="b" * 40,
            session_rows=[drifted],
        )


def test_daily_recovery_accepts_preserved_degraded_receipt_with_newer_latest_generation():
    preserved = _blocked_daily_session_row("2026-09-03", "b" * 40)
    payload = json.loads(str(preserved["receipt_json"]))
    payload.pop("receipt_sha256")
    payload.update({
        "status": "DEGRADED",
        "retryable": False,
        "blocking_stage": None,
        "error_code": None,
        "error_detail": None,
        "degradations": [{"reason_code": "STOCK_FINANCE_DATA_EXCLUDED", "count": 1}],
        "generation": 4,
    })
    source_receipt = {
        key: value for key, value in payload.items()
        if key not in {"generation", "receipt_uid"}
    }
    receipt_uid = scheduler_runtime.canonical_sha256({
        "session_uid": preserved["session_uid"],
        "generation": 4,
        "scheduler_run_uid": payload["scheduler_run_uid"],
        "receipt_sha256": scheduler_runtime.canonical_sha256(source_receipt),
    })
    payload["receipt_uid"] = receipt_uid
    final_sha = scheduler_runtime.canonical_sha256(payload)
    preserved.update({
        "status": "DEGRADED",
        "latest_generation": 5,
        "canonical_receipt_uid": receipt_uid,
        "stored_receipt_uid": receipt_uid,
        "receipt_generation": 4,
        "stored_receipt_status": "DEGRADED",
        "stored_retryable": 0,
        "receipt_json": json.dumps({**payload, "receipt_sha256": final_sha}),
        "stored_receipt_sha256": final_sha,
    })
    validated = scheduler_runtime._validated_daily_recovery_session(preserved)
    assert validated["status"] == "DEGRADED"
    assert scheduler_runtime._select_daily_result_recovery_target(
        ["2026-09-01", "2026-09-02", "2026-09-03"],
        latest_target="2026-09-03",
        current_build_sha="b" * 40,
        session_rows=[preserved],
    ) == "2026-09-03"

    regressed = {**preserved, "latest_generation": 3}
    with pytest.raises(RuntimeError, match="receipt seal"):
        scheduler_runtime._validated_daily_recovery_session(regressed)


def test_daily_recovery_receipt_rejects_hash_valid_trade_date_suffix():
    drifted = _blocked_daily_session_row("2026-09-03", "b" * 40)
    payload = json.loads(str(drifted["receipt_json"]))
    payload.pop("receipt_sha256")
    payload["trade_date"] = "2026-09-03T23:59:59"
    source_receipt = {
        key: value for key, value in payload.items()
        if key not in {"generation", "receipt_uid"}
    }
    receipt_uid = scheduler_runtime.canonical_sha256({
        "session_uid": drifted["session_uid"],
        "generation": payload["generation"],
        "scheduler_run_uid": payload["scheduler_run_uid"],
        "receipt_sha256": scheduler_runtime.canonical_sha256(source_receipt),
    })
    payload["receipt_uid"] = receipt_uid
    stored_hash = scheduler_runtime.canonical_sha256(payload)
    payload["receipt_sha256"] = stored_hash
    drifted.update({
        "canonical_receipt_uid": receipt_uid,
        "stored_receipt_uid": receipt_uid,
        "receipt_json": json.dumps(payload),
        "stored_receipt_sha256": stored_hash,
    })

    with pytest.raises(RuntimeError, match="receipt seal"):
        scheduler_runtime._select_daily_result_recovery_target(
            ["2026-09-01", "2026-09-02", "2026-09-03"],
            latest_target="2026-09-03",
            current_build_sha="b" * 40,
            session_rows=[drifted],
        )


def test_daily_dependency_recovery_uses_upstream_completion_not_start_time():
    target = "2026-09-01"
    receipt = json.dumps({"target_trade_date": target})
    upstream = {
        "task_type": "qmt_stock_daily_canonical",
        "enabled": 1,
        "last_triggered_at": datetime(2026, 9, 1, 22, 0),
        "last_run_at": datetime(2026, 9, 1, 22, 0),
        "last_run_duration": 600,
        "last_run_status": "success",
        "last_run_output": receipt,
    }
    downstream = {
        "task_type": "target_turnover_snapshot",
        "enabled": 1,
        "_scheduler_target_available": True,
        "_scheduler_target_trade_date": target,
        "last_triggered_at": datetime(2026, 9, 1, 22, 5),
        "last_run_at": datetime(2026, 9, 1, 22, 5),
        "last_run_duration": 60,
        "last_run_status": "success",
        "last_run_output": receipt,
    }

    scheduler_runtime._attach_daily_dependency_recovery(
        [upstream, downstream],
        now=datetime(2026, 9, 2, 1, 0),
    )
    assert downstream["_dependency_latest_at"] == datetime(
        2026, 9, 1, 22, 10
    )
    assert downstream["_dependency_recovery_due"] is True

    downstream["last_triggered_at"] = datetime(2026, 9, 1, 22, 11)
    downstream["last_run_at"] = datetime(2026, 9, 1, 22, 11)
    scheduler_runtime._attach_daily_dependency_recovery(
        [upstream, downstream],
        now=datetime(2026, 9, 2, 1, 0),
    )
    assert downstream["_dependency_recovery_due"] is False


def test_initial_recovery_uses_certified_original_announcement_after_recheck_blocked():
    target = "2026-11-12"
    now = datetime(2026, 11, 13, 6, 35)
    finished = datetime(2026, 11, 13, 4, 4)
    upstreams = [
        {"id": index, "task_type": kind, "enabled": 1,
         "last_triggered_at": finished, "last_run_status": "success",
         "last_run_output": json.dumps({"target_trade_date": target})}
        for index, kind in enumerate(readiness_contract.DAILY_RESULT_RECOVERY_DEPENDENCIES["analysis_fast"], 1)
    ]
    announcement = next(item for item in upstreams if item["task_type"] == "qmt_announcement_pit")
    announcement.update(last_run_status="blocked", last_triggered_at=datetime(2026, 11, 13, 6, 33))
    downstream = {"task_type": "analysis_fast", "_scheduler_target_available": True,
                  "_scheduler_target_trade_date": target, "last_run_status": "failed"}

    scheduler_runtime._attach_daily_dependency_recovery([*upstreams, downstream], now=now)
    assert not downstream.get("_dependency_recovery_due")

    downstream["_certified_initial_announcement_history"] = {"task_id": announcement["id"], "finished_at": finished}
    scheduler_runtime._attach_daily_dependency_recovery([*upstreams, downstream], now=now)
    assert downstream["_dependency_recovery_due"] is True
    assert downstream["_dependency_latest_at"] == finished


def test_formal_analysis_can_recover_while_target_membership_capture_is_blocked():
    target = "2026-11-13"
    now = datetime(2026, 11, 15, 15, 5)
    upstreams = [
        {
            "id": index,
            "task_type": task_type,
            "enabled": 1,
            "last_run_status": "success",
            "last_triggered_at": now - timedelta(minutes=5),
            "last_run_output": json.dumps({"target_trade_date": target}),
        }
        for index, task_type in enumerate((
            "target_turnover_snapshot",
            "qmt_announcement_pit",
            "qmt_stock_daily_canonical",
            "capital_flow_batch_fast",
            "stock_finance",
        ), 1)
    ]
    membership = {
        "task_type": "qmt_membership_snapshot",
        "enabled": 1,
        "last_run_status": "blocked",
        "last_triggered_at": now - timedelta(minutes=1),
        "last_run_output": json.dumps({"target_trade_date": target}),
    }
    analysis = {
        "task_type": "analysis_fast",
        "_scheduler_target_available": True,
        "_scheduler_target_trade_date": target,
        "last_run_status": "blocked",
    }

    scheduler_runtime._attach_daily_dependency_recovery(
        [*upstreams, membership, analysis], now=now,
    )

    assert analysis["_dependency_recovery_due"] is True
    assert analysis["_dependency_latest_at"] == now - timedelta(minutes=5)


def test_final_pool_sender_is_target_bound_and_wakes_only_after_governance():
    target = "2026-09-02"
    receipt = json.dumps({"target_trade_date": target})
    governance = {
        "task_type": "strategy_governance_daily",
        "enabled": 1,
        "last_triggered_at": datetime(2026, 9, 3, 1, 10),
        "last_run_at": datetime(2026, 9, 3, 1, 10),
        "last_run_duration": 60,
        "last_run_status": "success",
        "last_run_output": receipt,
    }
    sender = {
        "task_type": "final_pool_wecom_delivery",
        "enabled": 1,
        "_scheduler_target_available": True,
        "_scheduler_target_trade_date": target,
        "last_triggered_at": datetime(2026, 9, 3, 1, 0),
        "last_run_at": datetime(2026, 9, 3, 1, 0),
        "last_run_duration": 30,
        "last_run_status": "success",
        "last_run_output": receipt,
    }

    scheduler_runtime._attach_daily_dependency_recovery(
        [governance, sender],
        now=datetime(2026, 9, 3, 1, 12),
    )

    assert "final_pool_wecom_delivery" not in (
        readiness_contract.DAILY_RESULT_RECOVERY_TASK_TYPES
    )
    assert "final_pool_wecom_delivery" in (
        readiness_contract.DAILY_RESULT_TARGET_BOUND_TASK_TYPES
    )
    assert sender["_dependency_recovery_due"] is True
    assert scheduler_runtime._cron_due(
        sender,
        now=datetime(2026, 9, 3, 1, 12),
    )


def test_final_pool_sender_dispatch_defers_until_exact_governance_history():
    target = "2026-09-02"
    now = datetime(2026, 9, 3, 1, 12)
    build_sha = "a" * 40
    ready, reason = (
        scheduler_runtime.evaluate_immutable_daily_dependency_histories(
            "final_pool_wecom_delivery",
            [],
            now=now,
            expected_trade_date=target,
            expected_build_sha=build_sha,
        )
    )
    assert not ready
    assert reason == "strategy_governance_daily:missing_or_duplicate_history"

    run_uid = "1" * 32
    replay = json.dumps({
        "schema": "probiga.test-governance-receipt.v1",
        "target_trade_date": target,
    })
    core = {
        "schema": scheduler_runtime._HISTORY_EVIDENCE_SCHEMA,
        "run_uid": run_uid,
        "task_id": 85,
        "task_name": "strategy governance",
        "task_type": "strategy_governance_daily",
        "build_sha": build_sha,
        "status": "success",
        "exit_code": 0,
        "started_at": "2026-09-03 01:10:00",
        "validation_checked": True,
        "validation_ok": True,
        "validation_message": "canonical governance completed",
        "machine_output_sha256": hashlib.sha256(
            replay.encode("utf-8")
        ).hexdigest(),
        "replay_output": replay,
        "replay_output_sha256": hashlib.sha256(
            replay.encode("utf-8")
        ).hexdigest(),
        "input_receipt_root_sha256": hashlib.sha256(
            replay.encode("utf-8")
        ).hexdigest(),
        "target_trade_date": target,
    }
    evidence = json.dumps({
        **core,
        "evidence_sha256": hashlib.sha256(json.dumps(
            core,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        ).encode("utf-8")).hexdigest(),
    })
    governance = {
        "run_uid": run_uid,
        "task_type": "strategy_governance_daily",
        "run_at": datetime(2026, 9, 3, 1, 10),
        "finished_at": datetime(2026, 9, 3, 1, 11),
        "status": "success",
        "exit_code": 0,
        "build_sha": build_sha,
        "output": evidence,
    }

    ready, reason = (
        scheduler_runtime.evaluate_immutable_daily_dependency_histories(
            "final_pool_wecom_delivery",
            [governance],
            now=now,
            expected_trade_date=target,
            expected_build_sha=build_sha,
        )
    )
    assert ready, reason


def test_prior_date_finance_retry_uses_as_of_receipt_and_bounded_backoff():
    row = {
        "task_type": "stock_finance",
        "cron_time": "17:10",
        "_scheduler_target_trade_date": "2026-09-01",
        "last_triggered_at": datetime(2026, 9, 2, 1, 0),
        "last_run_at": datetime(2026, 9, 2, 1, 0),
        "last_run_duration": 60,
        "last_run_status": "failed",
        "last_run_output": json.dumps({"as_of": "2026-09-01"}),
    }

    assert scheduler_runtime._row_matches_target_trade_date(
        row,
        "2026-09-01",
    )
    assert not scheduler_runtime._cron_due(
        row,
        now=datetime(2026, 9, 2, 1, 10),
    )
    assert scheduler_runtime._cron_due(
        row,
        now=datetime(2026, 9, 2, 1, 16),
    )


def test_release_catchup_uses_the_same_daily_backlog_target():
    row = {
        "task_type": "analysis_fast",
        "_scheduler_target_available": True,
        "_scheduler_target_trade_date": "2026-09-01",
    }
    with patch(
        "server.api.scheduler_runtime._release_catchup_closed_target_date",
        side_effect=AssertionError("stage-specific date must not be resolved"),
    ):
        assert scheduler_runtime._attach_release_catchup_expected_targets(
            object(),
            [row],
            now=datetime(2026, 9, 2, 22, 25),
        )
    assert row["_release_expected_target_available"] is True
    assert row["_release_expected_target_date"] == "2026-09-01"


def test_release_announcement_split_reconcile_keeps_exact_recovery_target():
    row = {
        "task_type": "qmt_announcement_pit",
        "script_path": "tools/sync_qmt_announcement_pit.py",
        "script_args": QMT_ANNOUNCEMENT_TASK["script_args"],
        "date_param": "",
        "_trigger_source": "release_catchup",
        "_scheduler_target_available": True,
        "_scheduler_target_trade_date": "2026-09-01",
        # These terminal fields are attached after task/history split repair.
        "_release_terminal_status": "blocked",
        "_release_terminal_build_sha": "a" * 40,
    }

    assert scheduler_runtime._attach_release_catchup_expected_targets(
        object(), [row], now=datetime(2026, 9, 3, 12, 30)
    )
    assert row["_release_expected_target_required"] is True
    assert row["_release_expected_target_date"] == "2026-09-01"
    bound = scheduler_runtime._bind_release_validation_target(
        row,
        object(),
        dispatch_date="2026-09-01",
        now=datetime(2026, 9, 3, 12, 30),
    )
    assert bound["_release_target_date"] == "2026-09-01"
    assert scheduler_runtime._build_task_args(
        bound,
        row["script_path"],
        "2026-09-01",
    ) == [
        "--recover-missing-historical",
        "--window-days",
        "30",
        "--expected-trade-date",
        "2026-09-01",
    ]


class _ClosedDateResult:
    def __init__(self, value):
        self.value = value

    def scalar(self):
        return self.value


class _ClosedDateConnection:
    def __init__(self, value):
        self.value = value
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, statement, params):
        self.calls.append((str(statement), dict(params)))
        return _ClosedDateResult(self.value)


class _ClosedDateEngine:
    def __init__(self, value):
        self.connection = _ClosedDateConnection(value)

    def connect(self):
        return self.connection


def test_release_closed_target_uses_calendar_for_overnight_preclose_and_closed_days():
    shanghai = ZoneInfo("Asia/Shanghai")
    cases = (
        (datetime(2026, 8, 27, 3, 5, tzinfo=shanghai), "2026-08-26", "<"),
        (datetime(2026, 8, 27, 17, 59, tzinfo=shanghai), "2026-08-26", "<"),
        (datetime(2026, 8, 27, 18, 50, tzinfo=shanghai), "2026-08-27", "<="),
        (datetime(2026, 8, 29, 10, 0, tzinfo=shanghai), "2026-08-28", "<"),
        (datetime(2026, 10, 5, 10, 0, tzinfo=shanghai), "2026-09-30", "<"),
    )
    for now, expected, comparator in cases:
        engine = _ClosedDateEngine(expected)
        assert (
            scheduler_runtime._release_catchup_closed_target_date(
                engine,
                now=now,
            )
            == expected
        )
        sql, params = engine.connection.calls[-1]
        assert f"trade_date {comparator} :today" in sql
        assert params == {"today": now.date().isoformat()}


def test_release_expected_target_rollover_waits_for_formal_analysis_cutoff():
    build_sha = "c" * 40
    row = _release_terminal_row(
        "analysis_fast",
        task_id=990,
        build_sha=build_sha,
        finished_at=datetime(2026, 8, 27, 17, 59),
        target_date="2026-08-26",
    )
    row.update(
        {
            "_release_expected_target_required": True,
            "_release_expected_target_available": True,
            "_release_expected_target_date": "2026-08-26",
        }
    )
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ):
        assert not scheduler_runtime._release_build_catchup_allowed(
            row,
            now=datetime(2026, 8, 27, 17, 59),
        )
        assert not scheduler_runtime._release_build_catchup_pending(row)

        row["_release_expected_target_date"] = "2026-08-27"
        assert not scheduler_runtime._release_build_catchup_allowed(
            row,
            now=datetime(2026, 8, 27, 18, 0),
        )
        assert scheduler_runtime._release_build_catchup_pending(row)
        assert scheduler_runtime._release_build_catchup_allowed(
            row,
            now=datetime(2026, 8, 27, 23, 55),
        )


def test_release_daily_analysis_dag_obeys_each_immutable_capture_window():
    active_build = "c" * 40

    def due_row(task_type: str, task_id: int) -> dict:
        row = _release_terminal_row(
            task_type,
            task_id=task_id,
            build_sha="b" * 40,
            target_date="2026-08-27",
        )
        row.update(
            {
                "_release_expected_target_required": True,
                "_release_expected_target_available": True,
                "_release_expected_target_date": "2026-08-27",
            }
        )
        return row

    turnover = due_row("target_turnover_snapshot", 991)
    upper = due_row("analysis_upper_evidence_prepare", 992)
    analysis = due_row("analysis_fast", 993)
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=active_build,
    ):
        assert scheduler_runtime._release_build_catchup_allowed(
            turnover, now=datetime(2026, 8, 27, 19, 0)
        )
        assert not scheduler_runtime._release_build_catchup_allowed(
            upper, now=datetime(2026, 8, 27, 19, 0)
        )
        assert not scheduler_runtime._release_build_catchup_allowed(
            analysis, now=datetime(2026, 8, 27, 19, 0)
        )
        assert scheduler_runtime._release_build_catchup_allowed(
            upper, now=datetime(2026, 8, 27, 22, 10)
        )
        assert not scheduler_runtime._release_build_catchup_allowed(
            analysis, now=datetime(2026, 8, 27, 22, 10)
        )
        assert scheduler_runtime._release_build_catchup_allowed(
            analysis, now=datetime(2026, 8, 27, 22, 20)
        )


def test_release_daily_analysis_prior_session_catchup_is_morning_eligible():
    active_build = "c" * 40
    rows = []
    for task_id, task_type in enumerate((
        "target_turnover_snapshot",
        "analysis_upper_evidence_prepare",
        "analysis_fast",
    ), start=991):
        row = _release_terminal_row(
            task_type,
            task_id=task_id,
            build_sha="b" * 40,
            target_date="2026-08-31",
        )
        row.update({
            "_release_expected_target_required": True,
            "_release_expected_target_available": True,
            "_release_expected_target_date": "2026-08-31",
        })
        rows.append(row)

    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=active_build,
    ):
        assert all(
            scheduler_runtime._release_build_catchup_allowed(
                row,
                now=datetime(2026, 9, 1, 8, 30),
            )
            for row in rows
        )


def test_release_daily_analysis_rejects_exact_build_dependency_for_other_date():
    build_sha = "c" * 40
    downstream = {
        "id": 994,
        "task_type": "analysis_fast",
        "_release_expected_target_required": True,
        "_release_expected_target_available": True,
        "_release_expected_target_date": "2026-08-27",
    }
    turnover = _release_terminal_row(
        "target_turnover_snapshot",
        task_id=995,
        build_sha=build_sha,
        target_date="2026-08-26",
    )
    turnover.update(
        {
            "_release_expected_target_required": True,
            "_release_expected_target_available": True,
            "_release_expected_target_date": "2026-08-26",
        }
    )
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ):
        ready, reason = scheduler_runtime._release_catchup_dependencies_ready(
            downstream,
            [downstream, turnover],
        )
    assert not ready
    assert reason == "target_turnover_snapshot:target_date_mismatch"


@pytest.mark.parametrize(
    "task_type",
    (
        "qmt_stock_daily_canonical",
        "qmt_index_kline",
        "qmt_index_minute",
    ),
)
def test_release_qmt_closed_evidence_rolls_over_exactly_at_1800(task_type):
    build_sha = "c" * 40
    row = _release_terminal_row(
        task_type,
        task_id=993,
        build_sha=build_sha,
        finished_at=datetime(2026, 8, 27, 17, 59),
        target_date="2026-08-26",
    )
    shanghai = ZoneInfo("Asia/Shanghai")
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ):
        assert scheduler_runtime._attach_release_catchup_expected_targets(
            _ClosedDateEngine("2026-08-26"),
            [row],
            now=datetime(2026, 8, 27, 17, 59, tzinfo=shanghai),
        )
        assert row["_release_expected_target_date"] == "2026-08-26"
        assert not scheduler_runtime._release_build_catchup_allowed(
            row,
            now=datetime(2026, 8, 27, 17, 59),
        )

        after_target = "2026-08-26" if task_type == "qmt_index_minute" else "2026-08-27"
        assert scheduler_runtime._attach_release_catchup_expected_targets(
            _ClosedDateEngine(after_target),
            [row],
            now=datetime(2026, 8, 27, 18, 0, tzinfo=shanghai),
        )
        assert row["_release_expected_target_date"] == after_target
        assert scheduler_runtime._release_build_catchup_allowed(
            row,
            now=datetime(2026, 8, 27, 18, 0),
        ) is (task_type != "qmt_index_minute")


def test_release_membership_evidence_rolls_over_exactly_at_1510():
    build_sha = "c" * 40
    row = _release_terminal_row(
        "qmt_membership_snapshot",
        task_id=994,
        build_sha=build_sha,
        finished_at=datetime(2026, 8, 27, 15, 9),
        target_date="2026-08-26",
    )
    shanghai = ZoneInfo("Asia/Shanghai")
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ):
        assert scheduler_runtime._attach_release_catchup_expected_targets(
            _ClosedDateEngine("2026-08-26"),
            [row],
            now=datetime(2026, 8, 27, 15, 9, tzinfo=shanghai),
        )
        assert not scheduler_runtime._release_build_catchup_pending(row)

        assert scheduler_runtime._attach_release_catchup_expected_targets(
            _ClosedDateEngine("2026-08-27"),
            [row],
            now=datetime(2026, 8, 27, 15, 10, tzinfo=shanghai),
        )
        assert row["_release_expected_target_date"] == "2026-08-27"
        assert scheduler_runtime._release_build_catchup_pending(row)
        assert scheduler_runtime._release_build_catchup_allowed(
            row,
            now=datetime(2026, 8, 27, 15, 10),
        )


def test_release_expected_targets_use_closed_and_current_clocks_excluding_retired_publisher():
    rows = [
        {"task_type": "analysis_fast"},
        {"task_type": "analysis_morning_strict"},
        {"task_type": "qmt_membership_snapshot"},
        {"task_type": "hot_fused"},
        {"task_type": "sim_trade_signal_prepare"},
        {"task_type": "stock_finance"},
    ]
    shanghai = ZoneInfo("Asia/Shanghai")
    for now, closed_target in (
        (datetime(2026, 8, 27, 17, 59, tzinfo=shanghai), "2026-08-26"),
        (datetime(2026, 8, 27, 18, 0, tzinfo=shanghai), "2026-08-27"),
    ):
        with patch(
            "server.api.scheduler_runtime._release_catchup_closed_target_date",
            return_value=closed_target,
        ), patch(
            "server.api.scheduler_runtime._release_catchup_previous_session_target_date",
            return_value="2026-08-26",
        ):
            assert scheduler_runtime._attach_release_catchup_expected_targets(
                object(),
                rows,
                now=now,
            )
        by_type = {row["task_type"]: row for row in rows}
        assert by_type["analysis_fast"]["_release_expected_target_date"] == closed_target
        assert not by_type["analysis_morning_strict"].get("_release_expected_target_required")
        assert (
            by_type["qmt_membership_snapshot"][
                "_release_expected_target_date"
            ]
            == closed_target
        )
        assert by_type["hot_fused"]["_release_expected_target_date"] == "2026-08-27"
        assert by_type["sim_trade_signal_prepare"]["_release_expected_target_date"] == "2026-08-27"
        assert by_type["stock_finance"]["_release_expected_target_required"] is True
        assert (
            by_type["stock_finance"]["_release_expected_target_date"]
            == closed_target
        )


def test_release_target_authority_outage_blocks_date_sensitive_catchup():
    build_sha = "c" * 40
    row = _release_terminal_row(
        "analysis_fast",
        task_id=991,
        build_sha="b" * 40,
        finished_at=datetime(2026, 8, 27, 3, 0),
    )
    with patch(
        "server.api.scheduler_runtime._release_catchup_closed_target_date",
        side_effect=RuntimeError("calendar unavailable"),
    ):
        assert not scheduler_runtime._attach_release_catchup_expected_targets(
            object(),
            [row],
            now=datetime(2026, 8, 27, 3, 5),
        )
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ):
        assert not scheduler_runtime._release_build_catchup_allowed(
            row,
            now=datetime(2026, 8, 27, 3, 5),
        )
        assert scheduler_runtime._release_build_catchup_pending(row)


def test_release_closed_target_and_worker_launch_fail_closed_without_calendar():
    now = datetime(2026, 8, 27, 3, 5, tzinfo=ZoneInfo("Asia/Shanghai"))
    with unittest.TestCase().assertRaisesRegex(RuntimeError, "is unavailable"):
        scheduler_runtime._release_catchup_closed_target_date(
            _ClosedDateEngine(None),
            now=now,
        )

    row = {
        "id": 991,
        "task_name": "release analysis",
        "task_type": "analysis_fast",
        "script_path": "tools/run_ai_recommendation_premarket.py",
        "script_args": "--json",
        "date_param": "",
        "_trigger_source": "release_catchup",
    }
    with patch(
        "server.api.scheduler_runtime.resolve_scheduler_script",
        return_value=Path(__file__),
    ), patch(
        "server.api.scheduler_runtime.authoritative_closed_trade_date",
        side_effect=RuntimeError("calendar source down"),
    ), patch("server.api.scheduler_runtime.subprocess.Popen") as popen:
        with unittest.TestCase().assertRaisesRegex(RuntimeError, "is unavailable"):
            scheduler_runtime._run_task_impl(
                row,
                Path.cwd(),
                object(),
                history_run_uid="a" * 32,
            )
    popen.assert_not_called()


def test_release_morning_previous_session_target_uses_calendar_without_fallback():
    shanghai = ZoneInfo("Asia/Shanghai")
    cases = (
        (datetime(2026, 8, 27, 3, 5, tzinfo=shanghai), "2026-08-26"),
        (datetime(2026, 8, 27, 17, 59, tzinfo=shanghai), "2026-08-26"),
        (datetime(2026, 8, 27, 18, 50, tzinfo=shanghai), "2026-08-26"),
        (datetime(2026, 8, 29, 10, 0, tzinfo=shanghai), "2026-08-28"),
        (datetime(2026, 10, 5, 10, 0, tzinfo=shanghai), "2026-09-30"),
    )
    for now, expected in cases:
        engine = _ClosedDateEngine(expected)
        assert scheduler_runtime._release_catchup_previous_session_target_date(
            engine,
            now=now,
        ) == expected
        sql, params = engine.connection.calls[-1]
        assert "trade_date < :today" in sql
        assert params == {"today": now.date().isoformat()}

    with unittest.TestCase().assertRaisesRegex(
        scheduler_runtime.ReleaseCatchupDataBlocked,
        "authority is unavailable",
    ):
        scheduler_runtime._release_catchup_previous_session_target_date(
            _ClosedDateEngine(None),
            now=datetime(2026, 8, 27, 3, 5, tzinfo=shanghai),
        )


def test_release_date_dispatch_preserves_ordinary_and_live_snapshot_semantics():
    shanghai = ZoneInfo("Asia/Shanghai")

    class NoUpperRows:
        def mappings(self):
            return self

        def all(self):
            return []

    class NoUpperConnection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, *_args, **_kwargs):
            return NoUpperRows()

    class NoUpperEngine:
        def connect(self):
            return NoUpperConnection()

    ordinary = {"task_type": "analysis_fast", "_trigger_source": "scheduled"}
    assert scheduler_runtime._task_dispatch_date(
        ordinary,
        object(),
        now=datetime(2026, 8, 27, 18, 50, tzinfo=shanghai),
    ) == "2026-08-27"
    with pytest.raises(RuntimeError, match="initial cutoff has not arrived"):
        scheduler_runtime._task_argument_row(
            ordinary,
            now=datetime(2026, 8, 27, 10, 50, tzinfo=ZoneInfo("UTC")),
            target_date="2026-08-27",
        )
    utc_bound = scheduler_runtime._task_argument_row(
        ordinary,
        now=datetime(2026, 8, 27, 14, 50, tzinfo=ZoneInfo("UTC")),
        target_date="2026-08-27",
    )
    assert utc_bound["_scheduler_dispatch_time"] == "2026-08-27T22:50:00"
    assert utc_bound["_scheduler_execution_time"] == "2026-08-27T22:20:00"
    assert utc_bound["_scheduler_pipeline_decision_at"] == "2026-08-27T22:20:00"
    assert utc_bound["_scheduler_pipeline_phase"] == "INITIAL"

    recovery_upper = scheduler_runtime._task_argument_row(
        {
            "task_type": "analysis_upper_evidence_prepare",
            "_trigger_source": "release_catchup",
        },
        now=datetime(2026, 8, 30, 2, 0, tzinfo=shanghai),
        target_date="2026-08-28",
    )
    assert recovery_upper["_scheduler_pipeline_decision_at"] == (
        "2026-08-30T02:00:00"
    )
    recovery_turnover = scheduler_runtime._task_argument_row(
        {
            "task_type": "target_turnover_snapshot",
            "_trigger_source": "release_catchup",
        },
        now=datetime(2026, 8, 30, 2, 0, tzinfo=shanghai),
        target_date="2026-08-28",
    )
    assert recovery_turnover["_scheduler_pipeline_decision_at"] == (
        "2026-08-30T02:00:00"
    )

    recovery_analysis = scheduler_runtime._task_argument_row(
        {
            "task_type": "analysis_fast",
            "_trigger_source": "release_catchup",
        },
        now=datetime(2026, 8, 30, 2, 0, tzinfo=shanghai),
        target_date="2026-08-28",
        engine=NoUpperEngine(),
    )
    assert recovery_analysis["_scheduler_dispatch_time"] == "2026-08-30T02:00:00"
    assert recovery_analysis["_scheduler_pipeline_decision_at"] == "2026-08-28T22:20:00"

    live_snapshot = {
        "task_type": "hot_rank_ths",
        "_trigger_source": "release_catchup",
    }
    engine = _ClosedDateEngine("2026-08-27")
    assert scheduler_runtime._task_dispatch_date(
        live_snapshot,
        engine,
        now=datetime(2026, 8, 27, 17, 12, tzinfo=shanghai),
    ) == "2026-08-27"
    sql, params = engine.connection.calls[-1]
    assert "trade_date <= :today" in sql
    assert params == {"today": "2026-08-27"}

    for retired in ("analysis_morning_strict", "analysis_premarket_external"):
        with unittest.TestCase().assertRaisesRegex(RuntimeError, "no publication authority"):
            scheduler_runtime._task_argument_row(
                {"task_type": retired, "_trigger_source": "release_catchup"},
                now=datetime(2026, 8, 27, 18, 50, tzinfo=shanghai),
                target_date="2026-08-27",
            )


def test_release_current_snapshot_dispatch_blocks_before_publish_and_closed_days():
    shanghai = ZoneInfo("Asia/Shanghai")
    row = {"task_type": "hot_rank_ths", "_trigger_source": "release_catchup"}
    cases = (
        (datetime(2026, 8, 27, 3, 5, tzinfo=shanghai), "2026-08-26"),
        (datetime(2026, 8, 27, 17, 11, tzinfo=shanghai), "2026-08-26"),
        (datetime(2026, 8, 29, 18, 0, tzinfo=shanghai), "2026-08-28"),
        (datetime(2026, 10, 5, 18, 0, tzinfo=shanghai), "2026-09-30"),
    )
    for now, calendar_date in cases:
        with unittest.TestCase().assertRaisesRegex(
            scheduler_runtime.ReleaseCatchupDataBlocked,
            "publication window is not open",
        ):
            scheduler_runtime._task_dispatch_date(
                row,
                _ClosedDateEngine(calendar_date),
                now=now,
            )

    with unittest.TestCase().assertRaisesRegex(
        scheduler_runtime.ReleaseCatchupDataBlocked,
        "authority is unavailable",
    ):
        scheduler_runtime._task_dispatch_date(
            row,
            _ClosedDateEngine(None),
            now=datetime(2026, 8, 27, 17, 12, tzinfo=shanghai),
        )


def test_release_index_current_uses_live_session_window_and_real_calendar(monkeypatch):
    shanghai = ZoneInfo("Asia/Shanghai")
    monkeypatch.delenv("SCHEDULER_INTRADAY_START", raising=False)
    monkeypatch.delenv("SCHEDULER_INTRADAY_END", raising=False)
    row = {
        "task_type": "qmt_index_current",
        "_trigger_source": "release_catchup",
    }
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(sql_text(
            "CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INTEGER)"
        ))
        connection.execute(sql_text(
            "INSERT INTO si_trade_calendar VALUES "
            "('2026-08-26', 1), ('2026-08-27', 1), ('2026-08-29', 0)"
        ))
    try:
        for hour, minute in ((9, 31), (14, 46), (15, 10)):
            assert scheduler_runtime._task_dispatch_date(
                row, engine,
                now=datetime(2026, 8, 27, hour, minute, tzinfo=shanghai),
            ) == "2026-08-27"
        assert scheduler_runtime._task_dispatch_date(
            row, engine, now=datetime(2026, 8, 27, 6, 46, tzinfo=ZoneInfo("UTC")),
        ) == "2026-08-27"
        for current in (
            datetime(2026, 8, 27, 9, 30, tzinfo=shanghai),
            datetime(2026, 8, 27, 15, 11, tzinfo=shanghai),
            datetime(2026, 8, 29, 14, 46, tzinfo=shanghai),
        ):
            with unittest.TestCase().assertRaisesRegex(
                scheduler_runtime.ReleaseCatchupDataBlocked,
                "publication window is not open",
            ):
                scheduler_runtime._task_dispatch_date(row, engine, now=current)
    finally:
        engine.dispose()


def test_release_current_snapshot_prelaunch_block_is_retryable_blocked_history():
    row = {"id": 992, "task_name": "release hot", "task_type": "hot_rank_ths"}
    error = scheduler_runtime.ReleaseCatchupDataBlocked(
        "release catch-up current-snapshot publication window is not open"
    )
    with patch(
        "server.api.scheduler_runtime._task_history_start",
        return_value="b" * 32,
    ), patch(
        "server.api.scheduler_runtime._run_task_impl",
        side_effect=error,
    ), patch(
        "server.api.scheduler_runtime.update_scheduler_task",
    ) as update_task, patch(
        "server.api.scheduler_runtime._task_history_finish",
    ) as history_finish:
        scheduler_runtime._run_task(row, Path.cwd(), object())

    update_task.assert_not_called()
    assert history_finish.call_args.kwargs["output"].startswith(
        "DATA_BLOCKED:"
    )
    assert history_finish.call_args.kwargs["status"] == "blocked"


def test_formal_pool_claim_uses_late_ready_inputs_without_backdating():
    import pytest

    target = "2026-11-11"
    row = {
        "task_type": "analysis_fast",
        "script_path": "tools/run_ai_recommendation_premarket.py",
        "script_args": "--top-n 80 --min-score 62 --json",
        "_trigger_source": "scheduled",
        "_scheduler_target_trade_date": target,
        "_dependency_recovery_due": True,
        "_strategy_inputs_ready_at": datetime(2026, 11, 12, 0, 7, 31, 250000),
    }
    with pytest.raises(RuntimeError, match="inputs are not yet available"):
        scheduler_runtime._task_argument_row(
            row, now=datetime(2026, 11, 12, 0, 7, 31, 500000), target_date=target,
        )

    claim = datetime(2026, 11, 12, 0, 7, 34)
    bound = scheduler_runtime._task_argument_row(row, now=claim, target_date=target)
    args = scheduler_runtime._build_task_args(bound, row["script_path"], target)
    assert args[args.index("--date") + 1] == target
    assert args[args.index("--execution-time") + 1] == "2026-11-12T00:07:34"
    assert args[args.index("--pool-decision-phase") + 1] == "INITIAL"
    assert scheduler_runtime._scheduler_task_sort_key(row, now=claim) < (
        scheduler_runtime._scheduler_task_sort_key(
            {"task_type": "health_check", "interval_minutes": 1}, now=claim,
        )
    )


def test_release_date_bound_task_inventory_is_explicit_and_complete():
    from tools.ensure_quality_gate import TASKS, TRADING_V3_TASKS

    assert "stock_finance" in (
        readiness_contract.RELEASE_CATCHUP_CLOSED_TARGET_TASK_TYPES
    )

    definitions = {
        str(row.get("task_type") or ""): dict(row)
        for row in (*TASKS, *TRADING_V3_TASKS)
        if str(row.get("task_type") or "")
        in readiness_contract.RELEASE_DATA_CATCHUP_TASK_TYPES
    }
    date_sensitive = set()
    for task_type, row in definitions.items():
        release_row = {**row, "_trigger_source": "release_catchup"}
        if task_type in (
            scheduler_runtime.ANALYSIS_DAILY_EVIDENCE_TASK_TYPES
            | {"analysis_fast"}
        ):
            release_row.update(
                {
                    "_scheduler_execution_time": "2026-08-26T22:20:00",
                    "_scheduler_pipeline_decision_at": "2026-08-26T22:20:00",
                    "_scheduler_pipeline_target_date": "2026-08-26",
                }
            )
        elif task_type in scheduler_runtime.ANALYSIS_POOL_PUBLISHER_TASK_TYPES:
            release_row["_scheduler_execution_time"] = (
                "2026-08-26T03:05:00"
            )
        if task_type in scheduler_runtime.RELEASE_CATCHUP_PREVIOUS_SESSION_TASK_TYPES:
            release_row["_release_execution_time"] = "2026-08-26T03:05:00"
        if task_type == "qmt_announcement_pit":
            release_row["_scheduler_target_trade_date"] = "2026-08-26"
        args_26 = scheduler_runtime._build_task_args(
            release_row,
            str(row.get("script_path") or ""),
            "2026-08-26",
        )
        if task_type in (
            scheduler_runtime.ANALYSIS_DAILY_EVIDENCE_TASK_TYPES
            | {"analysis_fast"}
        ):
            release_row.update(
                {
                    "_scheduler_execution_time": "2026-08-27T22:20:00",
                    "_scheduler_pipeline_decision_at": "2026-08-27T22:20:00",
                    "_scheduler_pipeline_target_date": "2026-08-27",
                }
            )
        elif task_type in scheduler_runtime.ANALYSIS_POOL_PUBLISHER_TASK_TYPES:
            release_row["_scheduler_execution_time"] = (
                "2026-08-27T03:05:00"
            )
        if task_type in scheduler_runtime.RELEASE_CATCHUP_PREVIOUS_SESSION_TASK_TYPES:
            release_row["_release_execution_time"] = "2026-08-27T03:05:00"
        if task_type == "qmt_announcement_pit":
            release_row["_scheduler_target_trade_date"] = "2026-08-27"
        args_27 = scheduler_runtime._build_task_args(
            release_row,
            str(row.get("script_path") or ""),
            "2026-08-27",
        )
        if args_26 != args_27:
            date_sensitive.add(task_type)
    assert date_sensitive == set(
        readiness_contract.RELEASE_CATCHUP_EXACT_TARGET_TASK_TYPES
    )
    classified = (
        readiness_contract.RELEASE_CATCHUP_CLOSED_TARGET_TASK_TYPES,
        readiness_contract.RELEASE_CATCHUP_CURRENT_TARGET_TASK_TYPES,
        readiness_contract.RELEASE_CATCHUP_PREVIOUS_SESSION_TARGET_TASK_TYPES,
    )
    assert all(
        not left & right
        for index, left in enumerate(classified)
        for right in classified[index + 1 :]
    )
    assert set(scheduler_runtime.RELEASE_CATCHUP_CURRENT_SNAPSHOT_READY_TIMES) == set(
        scheduler_runtime.RELEASE_CATCHUP_RUN_DATE_SNAPSHOT_TASK_TYPES
    )

def test_linux_release_catchup_waits_for_exact_health_and_active_link(monkeypatch):
    build_sha = "c" * 40
    expected_root = f"/opt/ProBigA-releases/{build_sha}"
    health = {
        "status": "ok",
        "automatic_real_order_submission": False,
        "real_order_authority": False,
        "release_revision": {
            "deployment_mode": "production",
            "matches_expected": True,
            "code_worktree_clean": True,
            "expected_git_sha": build_sha,
            "actual_git_sha": build_sha,
        },
        "standalone_scheduler_heartbeat": {
            "ready": True,
            "detail": {"expected_build_sha": build_sha},
        },
    }
    monkeypatch.setattr(
        scheduler_runtime,
        "os",
        SimpleNamespace(
            name="posix",
            environ={"PROBIGA_CODE_ROOT": expected_root},
        ),
    )
    ready, reason = scheduler_runtime._linux_active_release_ready(
        build_sha,
        health_loader=lambda: health,
        active_code_root_loader=lambda: expected_root,
    )
    assert ready
    assert reason == "ready"

    ready, reason = scheduler_runtime._linux_active_release_ready(
        build_sha,
        health_loader=lambda: health,
        active_code_root_loader=lambda: "/opt/ProBigA-releases/" + "b" * 40,
    )
    assert not ready
    assert reason == "active_link_mismatch"

    health["release_revision"]["actual_git_sha"] = "b" * 40
    ready, reason = scheduler_runtime._linux_active_release_ready(
        build_sha,
        health_loader=lambda: health,
        active_code_root_loader=lambda: expected_root,
    )
    assert not ready
    assert reason == "active_health_identity_mismatch"


def test_linux_active_release_ready_supports_windows_primary_host(tmp_path, monkeypatch):
    build_sha = "d" * 40
    win_health = {
        "status": "ok",
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }
    monkeypatch.setattr(
        scheduler_runtime,
        "os",
        SimpleNamespace(
            name="nt",
            environ={
                "PROBIGA_CODE_ROOT": str(tmp_path),
                "PROBIGA_SCHEDULER_EXECUTOR_ROLE": "linux_standalone",
            },
        ),
    )
    ready, reason = scheduler_runtime._linux_active_release_ready(
        build_sha,
        health_loader=lambda: win_health,
        windows_git_identity_loader=lambda _root: (build_sha, True),
    )
    assert ready
    assert reason == "ready"

    ready, reason = scheduler_runtime._linux_active_release_ready(
        build_sha,
        health_loader=lambda: win_health,
        windows_git_identity_loader=lambda _root: (build_sha, False),
    )
    assert not ready
    assert reason == "windows_code_identity_mismatch"

    ready, reason = scheduler_runtime._linux_active_release_ready(
        build_sha,
        health_loader=lambda: {**win_health, "real_order_authority": True},
        windows_git_identity_loader=lambda _root: (build_sha, True),
    )
    assert not ready
    assert reason == "active_health_identity_mismatch"


def test_linux_authorization_never_publishes_before_active_health():
    rows = [{"id": 910, "task_type": "stock_finance"}]
    with patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value="c" * 40,
    ), patch(
        "server.api.scheduler_runtime._scheduler_executor_role",
        return_value="linux_standalone",
    ), patch(
        "server.api.scheduler_runtime._linux_active_release_ready",
        return_value=(False, "active_link_mismatch"),
    ), patch(
        "server.api.scheduler_runtime._publish_linux_release_activation"
    ) as publish:
        ready, reason = scheduler_runtime._attach_release_catchup_authorization(
            object(),
            rows,
            mode="standalone",
            now=datetime(2026, 8, 27, 7, 0),
        )
    assert not ready
    assert reason == "active_link_mismatch"
    assert rows[0]["_release_catchup_authorized"] is False
    publish.assert_not_called()


def test_windows_catchup_requires_current_linux_activation_and_qmt_bootstrap():
    build_sha = "c" * 40
    instance_id = "linux-prod-4321"
    started_at = "2026-08-27T07:00:00"
    receipt = readiness_contract.build_release_data_activation_receipt(
        build_sha=build_sha,
        scheduler_instance_id=instance_id,
        scheduler_host_name="linux-prod",
        scheduler_pid=4321,
        scheduler_started_at=started_at,
        activated_at="2026-08-27T07:02:00",
    )
    activation_row = {
        "run_uid": readiness_contract.release_data_activation_run_uid(
            build_sha,
            instance_id,
            started_at,
        ),
        "task_type": readiness_contract.RELEASE_DATA_ACTIVATION_TASK_TYPE,
        "status": "success",
        "exit_code": 0,
        "output": json.dumps(receipt, sort_keys=True, separators=(",", ":")),
        "host_name": "linux-prod",
        "scheduler_instance_id": instance_id,
        "build_sha": build_sha,
        "trigger_source": (
            readiness_contract.RELEASE_DATA_ACTIVATION_TRIGGER_SOURCE
        ),
    }
    connection = MagicMock()
    connection.execute.return_value.mappings.return_value = []
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = connection
    linux_detail = {
        "current": {
            "instance_id": instance_id,
            "host_name": "linux-prod",
            "pid": 4321,
            "started_at": started_at,
        }
    }
    with patch(
        "server.api.scheduler_runtime.get_scheduler_runtime_config",
        return_value={"poll_seconds": 60},
    ), patch(
        "server.api.scheduler_runtime.check_linux_standalone_active_release",
        return_value=(True, linux_detail),
    ), patch(
        "server.api.scheduler_runtime.check_qmt_windows_edge_release_receipt",
        return_value=(True, {}),
    ) as qmt_check:
        ready, reason = scheduler_runtime._windows_release_activation_ready(
            engine,
            build_sha=build_sha,
        )
        assert not ready
        assert reason == "linux_activation_receipt_not_unique"
        qmt_check.assert_not_called()

        connection.execute.return_value.mappings.return_value = [activation_row]
        ready, reason = scheduler_runtime._windows_release_activation_ready(
            engine,
            build_sha=build_sha,
        )
        assert ready
        assert reason == "ready"
        qmt_check.assert_called_once()

        qmt_check.reset_mock()
        linux_detail["current"]["started_at"] = "2026-08-27T07:00:01"
        ready, reason = scheduler_runtime._windows_release_activation_ready(
            engine,
            build_sha=build_sha,
        )
        assert ready
        assert reason == "ready"
        qmt_check.assert_called_once()

        qmt_check.reset_mock()
        linux_detail["current"]["started_at"] = started_at
        qmt_check.return_value = (False, {"errors": ["receipt_missing"]})
        ready, reason = scheduler_runtime._windows_release_activation_ready(
            engine,
            build_sha=build_sha,
        )
        assert not ready
        assert reason == "qmt_release_bootstrap_unavailable"


def test_windows_activation_accepts_only_proven_mysql_rounding_skew():
    receipt = {
        "scheduler_started_at": "2026-09-03T10:29:22",
        "activated_at": "2026-09-03T10:29:24",
    }

    assert scheduler_runtime._release_activation_started_at_matches(
        receipt,
        {"started_at": "2026-09-03T10:29:22"},
    )
    assert scheduler_runtime._release_activation_started_at_matches(
        receipt,
        {"started_at": "2026-09-03T10:29:23"},
    )
    assert not scheduler_runtime._release_activation_started_at_matches(
        receipt,
        {"started_at": "2026-09-03T10:29:24"},
    )
    assert not scheduler_runtime._release_activation_started_at_matches(
        {
            **receipt,
            "activated_at": "2026-09-03T10:29:22",
        },
        {"started_at": "2026-09-03T10:29:23"},
    )


def test_windows_activation_rejects_real_linux_instance_drift():
    build_sha = "c" * 40
    receipt_instance = "linux-prod-4321"
    runtime_instance = "linux-prod-9876"
    started_at = "2026-09-03T10:29:22"
    receipt = readiness_contract.build_release_data_activation_receipt(
        build_sha=build_sha,
        scheduler_instance_id=receipt_instance,
        scheduler_host_name="linux-prod",
        scheduler_pid=4321,
        scheduler_started_at=started_at,
        activated_at="2026-09-03T10:30:00",
    )
    activation_row = {
        "run_uid": readiness_contract.release_data_activation_run_uid(
            build_sha,
            receipt_instance,
            started_at,
        ),
        "task_type": readiness_contract.RELEASE_DATA_ACTIVATION_TASK_TYPE,
        "status": "success",
        "exit_code": 0,
        "output": json.dumps(receipt, sort_keys=True, separators=(",", ":")),
        "host_name": "linux-prod",
        "scheduler_instance_id": receipt_instance,
        "build_sha": build_sha,
        "trigger_source": (
            readiness_contract.RELEASE_DATA_ACTIVATION_TRIGGER_SOURCE
        ),
    }
    connection = MagicMock()
    connection.execute.return_value.mappings.return_value = [activation_row]
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = connection
    linux_detail = {
        "current": {
            "instance_id": runtime_instance,
            "host_name": "linux-prod",
            "pid": 9876,
            "started_at": "2026-09-03T10:29:23",
        }
    }
    with patch(
        "server.api.scheduler_runtime.get_scheduler_runtime_config",
        return_value={"poll_seconds": 60},
    ), patch(
        "server.api.scheduler_runtime.check_linux_standalone_active_release",
        return_value=(True, linux_detail),
    ), patch(
        "server.api.scheduler_runtime.check_qmt_windows_edge_release_receipt",
        return_value=(True, {}),
    ) as qmt_check:
        ready, reason = scheduler_runtime._windows_release_activation_ready(
            engine,
            build_sha=build_sha,
        )

    assert not ready
    assert reason == "release_activation_check_failed:ValueError"
    qmt_check.assert_not_called()


def test_scheduler_heartbeat_persists_canonical_start_timestamp():
    engine = MagicMock()
    connection = engine.begin.return_value.__enter__.return_value
    sampled = datetime(2026, 9, 3, 10, 29, 22, 999999)

    with patch.object(scheduler_runtime, "_scheduler_started_at", sampled), patch(
        "server.api.scheduler_runtime.get_scheduler_runtime_config",
        return_value={"poll_seconds": 60, "max_concurrent_tasks": 2},
    ), patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value="c" * 40,
    ), patch(
        "server.api.scheduler_runtime._scheduler_executor_role",
        return_value="linux_standalone",
    ):
        scheduler_runtime._write_scheduler_heartbeat(engine, "standalone")

    parameters = connection.execute.call_args.args[1]
    assert parameters["started_at"] == datetime(2026, 9, 3, 10, 29, 22)


if __name__ == "__main__":
    unittest.main()


def test_non_trading_day_skips_all_intraday_and_postmarket_heavy_tasks():
    task_types = {
        "intraday_realtime",
        "intraday_quality_check",
        "qmt_intraday_realtime",
        "sim_trade",
        "sim_trade_signal_prepare",
        "capital_flow_batch_fast",
        "stock_minute_flow",
        "stock_snapshot_daily",
        "market_overview_daily",
        "analysis_fast",
        "trading_v2_level1_validation",
    }
    with patch("server.api.scheduler_runtime._is_trade_day", return_value=False):
        for task_type in task_types:
            assert scheduler_runtime._should_skip_non_trading_day(
                {"task_type": task_type, "script_path": "", "script_args": ""},
                object(),
                datetime(2026, 7, 18, 10, 0),
            )


def test_scheduler_cron_wall_clock_is_shanghai_when_host_clock_is_utc(
    monkeypatch,
) -> None:
    class UtcHostDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            current = datetime(
                2026, 8, 27, 7, 50, tzinfo=ZoneInfo("UTC")
            )
            if tz is None:
                return current.replace(tzinfo=None)
            return current.astimezone(tz)

    monkeypatch.setattr(scheduler_runtime, "datetime", UtcHostDateTime)

    shanghai_now = scheduler_runtime._now_shanghai_naive()
    assert shanghai_now == datetime(2026, 8, 27, 15, 50)
    assert scheduler_runtime._cron_due(
        {
            "task_type": "target_turnover_snapshot",
            "cron_time": "15:50",
            "last_triggered_at": None,
            "last_run_status": None,
        },
        now=shanghai_now,
    )
    assert not scheduler_runtime._cron_due(
        {
            "task_type": "analysis_upper_evidence_prepare",
            "cron_time": "22:10",
            "last_triggered_at": None,
            "last_run_status": None,
        },
        now=shanghai_now,
    )
    assert "_now_shanghai_naive()" in inspect.getsource(
        scheduler_runtime._cleanup_stale_running_tasks
    )
    assert "startup_time = _now_shanghai_naive()" in inspect.getsource(
        scheduler_runtime._check_and_run_tasks
    )


def test_daily_analysis_evidence_dag_requires_same_day_ordered_success() -> None:
    now = datetime(2026, 8, 27, 23, 40)

    def row(task_type: str, minute: int) -> dict:
        return {
            "task_type": task_type,
            "enabled": 1,
            "last_triggered_at": datetime(2026, 8, 27, 15, minute),
            "last_run_status": "success",
        }

    upper_rows = [
        row("target_turnover_snapshot", 50),
        row("capital_flow_batch_fast", 24),
        row("qmt_membership_snapshot", 12),
        row("qmt_stock_daily_canonical", 45),
        row("qmt_announcement_pit", 30),
        row("stock_finance", 20),
        row("notice_eastmoney", 15),
        {
            **row("analysis_upper_evidence_prepare", 55),
            "last_triggered_at": None,
            "last_run_status": None,
        },
    ]
    ready, reason = (
        scheduler_runtime.evaluate_daily_analysis_evidence_dependencies(
            "analysis_upper_evidence_prepare", upper_rows, now=now
        )
    )
    assert ready, reason

    missing_flow = [
        item for item in upper_rows
        if item["task_type"] != "capital_flow_batch_fast"
    ]
    ready, reason = (
        scheduler_runtime.evaluate_daily_analysis_evidence_dependencies(
            "analysis_upper_evidence_prepare", missing_flow, now=now
        )
    )
    assert not ready
    assert reason == "capital_flow_batch_fast:missing_or_duplicate"

    analysis_rows = [
        row("analysis_upper_evidence_prepare", 56),
        row("target_turnover_snapshot", 50),
        row("capital_flow_batch_fast", 24),
        row("qmt_membership_snapshot", 12),
        row("qmt_stock_daily_canonical", 45),
        row("qmt_announcement_pit", 30),
        row("stock_finance", 20),
        row("notice_eastmoney", 15),
        {
            **row("analysis_fast", 57),
            "last_triggered_at": datetime(2026, 8, 27, 15, 40),
        },
    ]
    ready, reason = (
        scheduler_runtime.evaluate_daily_analysis_evidence_dependencies(
            "analysis_fast", analysis_rows, now=now
        )
    )
    assert not ready
    assert reason == "analysis_fast:ran_before_dependency"


@pytest.mark.parametrize("downstream_type", [
    "analysis_upper_evidence_prepare", "analysis_fast", "strategy_governance_daily",
])
def test_daily_analysis_dag_binds_immutable_run_build_date_and_input_root(
    downstream_type,
) -> None:
    now = datetime(2026, 8, 27, 23, 40)
    build_sha = "a" * 40
    required = scheduler_runtime._DAILY_ANALYSIS_EVIDENCE_DEPENDENCIES[
        downstream_type
    ]
    histories = []
    for index, task_type in enumerate(required, start=1):
        run_uid = f"{index:032x}"
        replay = json.dumps({
            "schema": "probiga.test-input-receipt.v1",
            "task_type": task_type,
            "input_root_sha256": hashlib.sha256(
                task_type.encode("utf-8")
            ).hexdigest(),
        })
        core = {
            "schema": scheduler_runtime._HISTORY_EVIDENCE_SCHEMA,
            "run_uid": run_uid,
            "task_id": index,
            "task_name": task_type,
            "task_type": task_type,
            "build_sha": build_sha,
            "status": "success",
            "exit_code": 0,
            "started_at": datetime(2026, 8, 27, 15, index).isoformat(
                sep=" "
            ),
            "validation_checked": True,
            "validation_ok": True,
            "validation_message": "exact input verified",
            "machine_output_sha256": hashlib.sha256(
                replay.encode("utf-8")
            ).hexdigest(),
            "replay_output": replay,
            "replay_output_sha256": hashlib.sha256(
                replay.encode("utf-8")
            ).hexdigest(),
            "input_receipt_root_sha256": hashlib.sha256(
                replay.encode("utf-8")
            ).hexdigest(),
            "target_trade_date": "2026-08-27",
        }
        evidence = json.dumps({
            **core,
            "evidence_sha256": hashlib.sha256(json.dumps(
                core,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            ).encode("utf-8")).hexdigest(),
        })
        histories.append({
            "run_uid": run_uid,
            "task_type": task_type,
            "run_at": datetime(2026, 8, 27, 15, index),
            "finished_at": datetime(2026, 8, 27, 15, index, 30),
            "status": "success",
            "exit_code": 0,
            "build_sha": build_sha,
            "output": evidence,
        })

    daily_history = next(
        item for item in histories if item["task_type"] == "qmt_stock_daily_canonical"
    )
    for inputs, expected_ready in (
        ([daily_history], True),
        ([], False),
        ([daily_history, daily_history], False),
        ([{**daily_history, "build_sha": "b" * 40}], False),
        ([{**daily_history, "status": "failed"}], False),
    ):
        flow_ready, _ = scheduler_runtime.evaluate_immutable_daily_dependency_histories(
            "capital_flow_batch_fast", inputs, now=now,
            expected_trade_date="2026-08-27", expected_build_sha=build_sha,
        )
        assert flow_ready is expected_ready

    ready, reason = (
        scheduler_runtime.evaluate_immutable_daily_dependency_histories(
            downstream_type,
            histories,
            now=now,
            expected_trade_date="2026-08-27",
            expected_build_sha=build_sha,
        )
    )
    assert ready, reason

    if downstream_type in {"analysis_fast", "strategy_governance_daily"}:
        failed_upper = {
            "task_type": "analysis_upper_evidence_prepare",
            "status": "failed",
            "output": "MyQuant evidence unavailable",
        }
        ready, reason = scheduler_runtime.evaluate_immutable_daily_dependency_histories(
            downstream_type, [*histories, failed_upper], now=now,
            expected_trade_date="2026-08-27", expected_build_sha=build_sha,
        )
        assert ready, reason

        announcement = next(item for item in histories if item["task_type"] == "qmt_announcement_pit")
        original_core = json.loads(announcement["output"])
        original_core.pop("evidence_sha256")
        original_core["build_sha"] = "b" * 40
        old_history = {**announcement, "build_sha": original_core["build_sha"], "output": json.dumps({
            **original_core, "evidence_sha256": scheduler_runtime._history_digest(json.dumps(
                original_core, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str,
            )),
        })}
        options = dict(now=now, expected_trade_date="2026-08-27", expected_build_sha=build_sha)
        selected = [old_history if item is announcement else item for item in histories]
        assert scheduler_runtime.evaluate_immutable_daily_dependency_histories(
            downstream_type, selected, **options,
        ) == (False, "qmt_announcement_pit:history_identity_mismatch")
        assert scheduler_runtime.evaluate_immutable_daily_dependency_histories(
            downstream_type, selected, certified_initial_announcement_history=old_history, **options,
        ) == (True, "ready")

    for notice_status in ("failed", "running"):
        notice = {
            "task_type": "notice_eastmoney",
            "status": notice_status,
            "output": "unavailable mutable notice cache",
        }
        ready, reason = scheduler_runtime.evaluate_immutable_daily_dependency_histories(
            downstream_type,
            [*histories, notice],
            now=now,
            expected_trade_date="2026-08-27",
            expected_build_sha=build_sha,
        )
        assert ready, reason

    for required_source in ("qmt_announcement_pit", "stock_finance"):
        ready, reason = scheduler_runtime.evaluate_immutable_daily_dependency_histories(
            downstream_type,
            [item for item in histories if item["task_type"] != required_source],
            now=now,
            expected_trade_date="2026-08-27",
            expected_build_sha=build_sha,
        )
        assert not ready
        assert reason == f"{required_source}:missing_or_duplicate_history"

    # A recovery target does not expire at midnight.  The immutable target
    # identity, build and finished time keep yesterday's completed upstream
    # usable while the remaining DAG stages continue after midnight.
    ready, reason = (
        scheduler_runtime.evaluate_immutable_daily_dependency_histories(
            downstream_type,
            histories,
            now=datetime(2026, 8, 28, 0, 5),
            expected_trade_date="2026-08-27",
            expected_build_sha=build_sha,
        )
    )
    assert ready, reason

    # A newer history for another target must not hide the exact backlog
    # receipt selected for this session.
    newer_other_target = dict(histories[0])
    newer_other_target["run_uid"] = "f" * 32
    newer_other_target["run_at"] = datetime(2026, 8, 28, 0, 1)
    newer_other_target["finished_at"] = datetime(2026, 8, 28, 0, 2)
    other_evidence = json.loads(newer_other_target["output"])
    other_core = {
        **{
            key: value
            for key, value in other_evidence.items()
            if key != "evidence_sha256"
        },
        "run_uid": newer_other_target["run_uid"],
        "target_trade_date": "2026-08-28",
    }
    newer_other_target["output"] = json.dumps({
        **other_core,
        "evidence_sha256": hashlib.sha256(json.dumps(
            other_core,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        ).encode("utf-8")).hexdigest(),
    })
    selected = scheduler_runtime._latest_daily_histories_for_target(
        [newer_other_target, *histories],
        expected_trade_date="2026-08-27",
        expected_build_sha=build_sha,
    )
    assert selected[histories[0]["task_type"]]["run_uid"] == histories[0][
        "run_uid"
    ]

    for field, value, expected_reason in (
        ("run_uid", "not-a-run", "history_identity_mismatch"),
        ("build_sha", "b" * 40, "history_identity_mismatch"),
        ("output", "{}", "validated_input_identity_mismatch"),
    ):
        changed = [dict(item) for item in histories]
        changed[0][field] = value
        ready, reason = (
            scheduler_runtime.evaluate_immutable_daily_dependency_histories(
                downstream_type,
                changed,
                now=now,
                expected_trade_date="2026-08-27",
                expected_build_sha=build_sha,
            )
        )
        assert not ready
        assert reason.endswith(expected_reason)


def _daily_delivery_receipt(
    target: str,
    *,
    empty: bool = False,
    strategy_empty: bool | None = None,
    ticket_empty: bool | None = None,
) -> dict:
    strategy_empty = empty if strategy_empty is None else strategy_empty
    ticket_empty = empty if ticket_empty is None else ticket_empty
    delivery_empty = strategy_empty and ticket_empty
    core = {
        "schema": "probiga.daily-result-delivery-receipt.v1",
        "status": "VERIFIED_EMPTY" if delivery_empty else "VERIFIED_DELIVERED",
        "target_trade_date": target,
        "scheduler_run_date": target,
        "build_sha": "a" * 40,
        "scheduler_run_uid": "1" * 32,
        "base_data_status": "READY",
        "base_data_receipt_root_sha256": "2" * 64,
        "base_data_receipts": [],
        "governance_status": "COMPLETED",
        "governance_run_uid": "3" * 32,
        "governance_input_sha256": "4" * 64,
        "governance_decision_sha256": "5" * 64,
        "governance_result_sha256": "6" * 64,
        "governance_observation_count": 0 if strategy_empty else 4,
        "governance_confirmation_count": 0 if strategy_empty else 2,
        "governance_tradable_count": 0 if strategy_empty else 1,
        "governance_allocation_count": 0 if strategy_empty else 1,
        "strategy_pool_status": "EMPTY" if strategy_empty else "ACTIVE",
        "ticket_pool_status": "EMPTY" if ticket_empty else "ACTIVE",
        "analysis_run_uid": "7" * 32,
        "analysis_count": 5205,
        "recommendation_count": 0 if ticket_empty else 80,
        "executable_count": 0 if ticket_empty else 12,
        "canonical_pool_sha256": "8" * 64,
        "api_health_verified": True,
        "scheduler_health_verified": True,
        "scheduler_health_build_sha": "a" * 40,
        "linux_scheduler_verified": True,
        "linux_scheduler_instance_id": "linux-100",
        "qmt_windows_scheduler_verified": True,
        "qmt_windows_scheduler_instance_id": "windows-200",
        "strategy_pool_api_verified": True,
        "strategy_pool_api_run_uid": "3" * 32,
        "ticket_pool_api_verified": True,
        "ticket_pool_api_run_uid": "7" * 32,
        "ticket_pool_api_build_sha": "a" * 40,
        "ticket_pool_api_sha256": "8" * 64,
        "production_runtime_required": True,
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }
    return {
        **core,
        "delivery_receipt_sha256": scheduler_runtime.canonical_sha256(core),
    }




def test_qmt_loop_exits_without_writer_calls_when_new_hold_revokes_old_grant(
) -> None:
    build_sha = "c" * 40
    attempt_a = "a" * 32
    attempt_b = "b" * 32
    requested_at = datetime(2026, 9, 4, 9, 0, 0)
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with engine.begin() as connection:
        connection.execute(sql_text(
            "CREATE TABLE st_scheduled_tasks ("
            "id INTEGER PRIMARY KEY, task_type VARCHAR(64) NOT NULL)"
        ))
        connection.execute(sql_text(
            "INSERT INTO st_scheduled_tasks (id, task_type) "
            "VALUES (7, 'qmt_reference_incremental')"
        ))
        connection.execute(sql_text(
            "CREATE TABLE st_scheduled_task_history ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "run_uid VARCHAR(64) NOT NULL UNIQUE, "
            "task_id INTEGER NOT NULL, task_name VARCHAR(255), "
            "task_type VARCHAR(64), run_at DATETIME NOT NULL, "
            "finished_at DATETIME, status VARCHAR(32) NOT NULL, "
            "duration INTEGER NOT NULL, exit_code INTEGER, output TEXT, "
            "host_name VARCHAR(128), scheduler_instance_id VARCHAR(128), "
            "build_sha CHAR(40), trigger_source VARCHAR(32) NOT NULL)"
        ))
        hold_a = qmt_release_coordination.build_qmt_edge_release_quiescence_hold(
            build_sha=build_sha,
            deployment_attempt_id=attempt_a,
            requested_at=requested_at,
        )
        qmt_release_coordination.insert_qmt_edge_release_quiescence_hold(
            connection,
            hold_a,
        )
        qmt_release_coordination.insert_qmt_edge_release_request(
            connection,
            qmt_release_coordination.build_qmt_edge_release_request(
                build_sha=build_sha,
                requested_at=requested_at,
            ),
        )
        qmt_release_coordination.insert_qmt_edge_release_activation_grant(
            connection,
            qmt_release_coordination.build_qmt_edge_release_activation_grant(
                hold=hold_a,
                granted_at=requested_at + timedelta(minutes=1),
            ),
        )
        hold_b = qmt_release_coordination.build_qmt_edge_release_quiescence_hold(
            build_sha=build_sha,
            deployment_attempt_id=attempt_b,
            requested_at=requested_at + timedelta(minutes=2),
        )
        qmt_release_coordination.insert_qmt_edge_release_quiescence_hold(
            connection,
            hold_b,
        )

    observed_sql: list[str] = []

    def record_sql(
        _connection,
        _cursor,
        statement,
        _parameters,
        _context,
        _executemany,
    ) -> None:
        observed_sql.append(str(statement).strip())

    event.listen(engine, "before_cursor_execute", record_sql)
    stop_event = threading.Event()
    with patch(
        "server.common.qmt_edge_release_receipt."
        "_validate_qmt_edge_release_activation_trigger_seal",
        return_value={
            "attested_build_sha": build_sha,
            "authority": "PRIVILEGED_CUTOVER_TABLE_METADATA_SEAL",
        },
    ), patch(
        "server.api.scheduler_runtime.get_engine",
        return_value=engine,
    ), patch(
        "server.api.scheduler_runtime.get_scheduler_runtime_config",
        return_value={"poll_seconds": 15, "max_concurrent_tasks": 1},
    ), patch(
        "server.api.scheduler_runtime.os.name",
        "nt",
    ), patch.dict(
        "server.api.scheduler_runtime.os.environ",
        {
            "PROBIGA_BUILD_COMMIT_SHA": build_sha,
            "PROBIGA_SCHEDULER_EXECUTOR_ROLE": "qmt_windows_edge",
        },
        clear=False,
    ), patch(
        "server.api.scheduler_runtime._write_scheduler_heartbeat",
    ) as heartbeat, patch(
        "server.api.scheduler_runtime._cleanup_stale_running_tasks",
    ) as stale_cleanup, patch(
        "server.api.scheduler_runtime._maybe_cleanup_history",
    ) as history_cleanup, patch(
        "server.api.scheduler_runtime._task_history_start",
    ) as history_start, patch(
        "server.api.scheduler_runtime._claim_task_run",
    ) as claim, patch(
        "server.api.scheduler_runtime.threading.Thread",
    ) as thread_cls:
        scheduler_runtime._check_and_run_tasks(
            mode="standalone",
            stop_event=stop_event,
        )

    event.remove(engine, "before_cursor_execute", record_sql)
    assert observed_sql
    assert all(statement.upper().startswith("SELECT ") for statement in observed_sql)
    heartbeat.assert_not_called()
    stale_cleanup.assert_not_called()
    history_cleanup.assert_not_called()
    history_start.assert_not_called()
    claim.assert_not_called()
    thread_cls.assert_not_called()


def test_qmt_business_dispatch_preflight_requires_exact_release_activation() -> None:
    with patch(
        "server.api.scheduler_runtime._scheduler_executor_role",
        return_value=scheduler_runtime.SCHEDULER_OWNER_LINUX,
    ), patch(
        "server.api.scheduler_runtime._windows_release_activation_ready"
    ) as release_ready:
        assert scheduler_runtime._qmt_windows_dispatch_preflight(
            object(), mode="standalone"
        ) == (True, "not_applicable")
        release_ready.assert_not_called()

    build_sha = "c" * 40
    engine = MagicMock()
    connection = engine.connect.return_value.__enter__.return_value
    with patch(
        "server.api.scheduler_runtime._scheduler_executor_role",
        return_value=scheduler_runtime.SCHEDULER_OWNER_WINDOWS_QMT,
    ), patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ), patch(
        "server.api.scheduler_runtime.check_qmt_edge_release_activation",
        return_value=(True, {
            "status": "READY",
            "reason_code": "",
        }),
    ) as activation_ready, patch(
        "server.api.scheduler_runtime._windows_release_activation_ready",
        return_value=(False, "qmt_release_bootstrap_unavailable"),
    ) as release_ready:
        assert scheduler_runtime._qmt_windows_dispatch_preflight(
            engine, mode="standalone"
        ) == (True, scheduler_runtime.QMT_DATADIR_DIRECT_DISPATCH_REASON)
        activation_ready.assert_called_once_with(
            connection,
            expected_build_sha=build_sha,
        )
        release_ready.assert_called_once_with(engine, build_sha=build_sha)

    with patch(
        "server.api.scheduler_runtime._scheduler_executor_role",
        return_value=scheduler_runtime.SCHEDULER_OWNER_WINDOWS_QMT,
    ), patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ), patch(
        "server.api.scheduler_runtime.check_qmt_edge_release_activation",
        return_value=(False, {
            "status": "PENDING",
            "reason_code": "QMT_EDGE_RELEASE_ACTIVATION_PENDING",
        }),
    ), patch(
        "server.api.scheduler_runtime._windows_release_activation_ready",
    ) as release_ready:
        assert scheduler_runtime._qmt_windows_dispatch_preflight(
            engine, mode="standalone"
        ) == (False, "QMT_EDGE_RELEASE_ACTIVATION_PENDING")
        release_ready.assert_not_called()


def test_qmt_runtime_preflight_failure_falls_back_to_dat_only() -> None:
    build_sha = "c" * 40
    engine = MagicMock()
    with patch(
        "server.api.scheduler_runtime._scheduler_executor_role",
        return_value=scheduler_runtime.SCHEDULER_OWNER_WINDOWS_QMT,
    ), patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ), patch(
        "server.api.scheduler_runtime.check_qmt_edge_release_activation",
        return_value=(True, {"status": "READY", "reason_code": ""}),
    ), patch(
        "server.api.scheduler_runtime._windows_release_activation_ready",
        return_value=(False, "qmt_release_bootstrap_unavailable"),
    ):
        assert scheduler_runtime._qmt_windows_dispatch_preflight(
            engine,
            mode="standalone",
        ) == (
            True,
            scheduler_runtime.QMT_DATADIR_DIRECT_DISPATCH_REASON,
        )


def test_windows_peer_runtime_failure_is_reported_as_a_check_failure() -> None:
    # Regression: this exact state used to be reported as a missing QMT
    # bootstrap, so a peer-side RuntimeError looked like a QMT problem and hid
    # which endpoint was actually inconsistent.
    with patch(
        "server.api.scheduler_runtime.get_scheduler_runtime_config",
        return_value={"poll_seconds": 60},
    ), patch(
        "server.api.scheduler_runtime._verified_linux_activation_build",
        side_effect=RuntimeError("peer component manifest mismatch"),
    ):
        ready, reason = scheduler_runtime._windows_release_activation_ready(
            MagicMock(),
            build_sha="c" * 40,
        )

    assert not ready
    assert reason == "release_activation_check_failed:RuntimeError"
    assert reason != "qmt_release_bootstrap_unavailable"
    assert scheduler_runtime._qmt_datadir_direct_authorized(reason)


@pytest.mark.parametrize("reason", [
    "qmt_release_bootstrap_unavailable",
    "linux_active_lease_unavailable",
    "linux_activation_receipt_not_unique",
    "linux_activation_receipt_mismatch",
    "release_activation_check_failed:RuntimeError",
])
def test_windows_peer_activation_reasons_allow_datadir_direct_dispatch(reason) -> None:
    build_sha = "c" * 40
    engine = MagicMock()
    with patch(
        "server.api.scheduler_runtime._scheduler_executor_role",
        return_value=scheduler_runtime.SCHEDULER_OWNER_WINDOWS_QMT,
    ), patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ), patch(
        "server.api.scheduler_runtime.check_qmt_edge_release_activation",
        return_value=(True, {"status": "READY", "reason_code": ""}),
    ), patch(
        "server.api.scheduler_runtime._windows_release_activation_ready",
        return_value=(False, reason),
    ):
        assert scheduler_runtime._qmt_windows_dispatch_preflight(
            engine, mode="standalone"
        ) == (True, scheduler_runtime.QMT_DATADIR_DIRECT_DISPATCH_REASON)


@pytest.mark.parametrize("reason", [
    "executor_role_unclassified",
    "build_identity_unavailable",
    "release_activation_check_failed",
])
def test_unknown_peer_reasons_do_not_authorize_datadir_direct(reason) -> None:
    assert not scheduler_runtime._qmt_datadir_direct_authorized(reason)


def test_loop_grant_still_blocks_dat_only_dispatch() -> None:
    # The QMT edge grant is the first and unconditional gate: a peer problem
    # must never be able to bypass it, not even for the frozen DAT importers.
    build_sha = "c" * 40
    engine = MagicMock()
    with patch(
        "server.api.scheduler_runtime._scheduler_executor_role",
        return_value=scheduler_runtime.SCHEDULER_OWNER_WINDOWS_QMT,
    ), patch(
        "server.api.scheduler_runtime._scheduler_build_commit_sha",
        return_value=build_sha,
    ), patch(
        "server.api.scheduler_runtime.check_qmt_edge_release_activation",
        return_value=(False, {
            "status": "PENDING",
            "reason_code": "QMT_EDGE_RELEASE_ACTIVATION_PENDING",
        }),
    ), patch(
        "server.api.scheduler_runtime._windows_release_activation_ready",
    ) as release_ready:
        assert scheduler_runtime._qmt_windows_dispatch_preflight(
            engine, mode="standalone"
        ) == (False, "QMT_EDGE_RELEASE_ACTIVATION_PENDING")
        release_ready.assert_not_called()


def test_qmt_receipt_failure_keeps_bootstrap_reason_and_logs_detail(
    caplog, monkeypatch,
) -> None:
    monkeypatch.setattr(scheduler_runtime, "_qmt_receipt_detail_state", None)
    build_sha = "c" * 40
    engine = MagicMock()
    connection = engine.connect.return_value.__enter__.return_value
    with caplog.at_level("WARNING"), patch(
        "server.api.scheduler_runtime.get_scheduler_runtime_config",
        return_value={"poll_seconds": 60},
    ), patch(
        "server.api.scheduler_runtime._verified_linux_activation_build",
        return_value=(build_sha, "ready"),
    ), patch(
        "server.api.scheduler_runtime.check_qmt_windows_edge_release_receipt",
        return_value=(False, {
            "status": "PENDING",
            "reason_code": "QMT_EDGE_RELEASE_BOOTSTRAP_PENDING",
        }),
    ) as receipt:
        ready, reason = scheduler_runtime._windows_release_activation_ready(
            engine, build_sha=build_sha,
        )
        receipt.assert_called_once_with(
            connection,
            expected_build_sha=build_sha,
            expected_poll_seconds=60,
        )

    assert not ready
    assert reason == "qmt_release_bootstrap_unavailable"
    assert "QMT_EDGE_RELEASE_BOOTSTRAP_PENDING" in caplog.text


def test_qmt_dispatch_gate_logs_once_per_state_change(caplog, monkeypatch) -> None:
    monkeypatch.setattr(scheduler_runtime, "_qmt_dispatch_gate_state", None)
    with caplog.at_level("INFO"):
        scheduler_runtime._log_qmt_dispatch_gate(True, "not_applicable")
        scheduler_runtime._log_qmt_dispatch_gate(True, "not_applicable")
        blocked = "release_activation_check_failed:OperationalError"
        scheduler_runtime._log_qmt_dispatch_gate(False, blocked)
        scheduler_runtime._log_qmt_dispatch_gate(False, blocked)
        scheduler_runtime._log_qmt_dispatch_gate(
            True, scheduler_runtime.QMT_DATADIR_DIRECT_DISPATCH_REASON,
        )

    messages = [record.getMessage() for record in caplog.records]
    assert len(messages) == 3
    assert messages[0].startswith("QMT dispatch gate: not_applicable")
    assert messages[1].startswith("QMT dispatch gate blocked by a failed check")
    assert "frozen DAT-cache importers" in messages[2]
    assert [record.levelname for record in caplog.records] == [
        "INFO", "ERROR", "WARNING",
    ]


def test_qmt_datadir_direct_dispatch_is_limited_to_frozen_cache_importers() -> None:
    reason = scheduler_runtime.QMT_DATADIR_DIRECT_DISPATCH_REASON
    for task_type in scheduler_runtime.QMT_DATADIR_DIRECT_TASK_TYPES:
        assert scheduler_runtime._qmt_windows_task_dispatch_allowed(
            task_type,
            authorization_reason=reason,
        )
    for task_type in (
        "qmt_index_current",
        "qmt_membership_snapshot",
        "qmt_announcement_pit",
        "qmt_intraday_realtime",
    ):
        assert not scheduler_runtime._qmt_windows_task_dispatch_allowed(
            task_type,
            authorization_reason=reason,
        )
    assert scheduler_runtime._qmt_windows_task_dispatch_allowed(
        "qmt_index_current",
        authorization_reason="ready",
    )


def test_analysis_fast_waits_for_full_release_dag_then_catches_up() -> None:
    now = datetime(2026, 8, 27, 22, 26)
    dependencies = []
    for task_type in readiness_contract.RELEASE_DATA_CATCHUP_DEPENDENCIES[
        "analysis_fast"
    ]:
        triggered_at = datetime(2026, 8, 27, 22, 5)
        if task_type == "stock_finance":
            triggered_at = datetime(2026, 8, 27, 22, 24)
        dependencies.append({
            "task_type": task_type,
            "enabled": 1,
            "last_triggered_at": triggered_at,
            "last_run_status": "success",
        })
    pending_analysis = {
        "task_type": "analysis_fast",
        "cron_time": "22:20",
        "enabled": 1,
        "last_triggered_at": None,
        "last_run_status": None,
    }

    unfinished = [dict(item) for item in dependencies]
    next(
        item for item in unfinished if item["task_type"] == "stock_finance"
    )["last_run_status"] = "running"
    ready, reason = (
        scheduler_runtime.evaluate_daily_analysis_evidence_dependencies(
            "analysis_fast", [*unfinished, pending_analysis], now=now
        )
    )
    assert not ready
    assert reason == "stock_finance:not_success_today"

    ready, reason = (
        scheduler_runtime.evaluate_daily_analysis_evidence_dependencies(
            "analysis_fast", [*dependencies, pending_analysis], now=now
        )
    )
    assert ready, reason
    assert scheduler_runtime._cron_due(pending_analysis, now=now)
    assert scheduler_runtime._overdue_cron_allowed(
        pending_analysis,
        now=now,
        cron_time="22:20",
        startup_time=datetime(2026, 8, 27, 22, 25),
    )

    stale_analysis = {
        **pending_analysis,
        "last_triggered_at": datetime(2026, 8, 27, 22, 20),
        "last_run_status": "success",
    }
    ready, reason = (
        scheduler_runtime.evaluate_daily_analysis_evidence_dependencies(
            "analysis_fast", [*dependencies, stale_analysis], now=now
        )
    )
    assert not ready
    assert reason == "analysis_fast:ran_before_dependency"
def test_research_pool_recovery_uses_publication_readback_as_terminal(monkeypatch):
    from server.api import scheduler_runtime
    from server.trading_v3 import research_pool

    target = "2026-09-07"
    dependency_time = datetime(2026, 9, 8, 0, 10)
    rows = [
        {
            "task_type": dependency,
            "enabled": 1,
            "last_run_status": "success",
            "last_triggered_at": dependency_time,
            "last_run_duration": 0,
            "last_run_output": json.dumps({"trade_date": target}),
        }
        for dependency in scheduler_runtime.RESEARCH_POOL_DEPENDENCY_TASK_TYPES
    ]
    research_row = {
        "task_type": scheduler_runtime.RESEARCH_POOL_TASK_TYPE,
        "enabled": 1,
        "last_run_status": "failed",
        "last_triggered_at": datetime(2026, 9, 8, 0, 3),
        "last_run_output": json.dumps({"trade_date": target}),
    }
    rows.append(research_row)
    monkeypatch.setattr(
        scheduler_runtime,
        "authoritative_closed_trade_date",
        lambda *args, **kwargs: target,
    )
    monkeypatch.setattr(
        research_pool,
        "read_research_pool",
        lambda *args, **kwargs: {
            "pool_readable": True,
            "status": "EMPTY",
            "trade_date": target,
            "published_at": "2026-09-08T00:20:00+08:00",
        },
    )

    assert scheduler_runtime._attach_research_pool_recovery_target(
        object(),
        rows,
        now=datetime(2026, 9, 8, 1),
    )
    assert research_row["_scheduler_target_trade_date"] == target
    assert research_row["_research_pool_dependencies_ready"] is True
    assert research_row["_research_pool_target_complete"] is True
    assert research_row["_dependency_recovery_due"] is False
    assert not scheduler_runtime._cron_due(
        research_row,
        now=datetime(2026, 9, 8, 1),
    )


def test_historical_backfill_catches_up_after_release_and_does_not_repeat_success():
    now = datetime(2026, 9, 16, 1, 0)
    row = {"task_type": "qmt_local_history_2024", "last_run_status": "failed", "last_triggered_at": datetime(2026, 9, 14)}
    assert scheduler_runtime._critical_cron_catchup_allowed(row, now=now, cron_time="00:00")
    row.update(last_run_status="success", last_triggered_at=datetime(2026, 9, 16, 0, 30))
    assert not scheduler_runtime._critical_cron_catchup_allowed(row, now=now, cron_time="00:00")


def test_unlimited_bulk_history_does_not_occupy_ordinary_collection_slot():
    with patch.object(scheduler_runtime, "_running_task_ids", {55}), patch.object(scheduler_runtime, "_bulk_history_running_task_ids", {55}), patch.object(scheduler_runtime, "_exclusive_running_task_ids", set()):
        assert scheduler_runtime._scheduler_lane_has_capacity({"task_type": "qmt_reference_incremental"}, max_general_tasks=1)
        assert not scheduler_runtime._scheduler_lane_has_capacity({"task_type": "qmt_local_history_2024"}, max_general_tasks=1)
    assert scheduler_runtime._task_lane_semaphore({"task_type": "qmt_local_history_2024"}) is not scheduler_runtime._task_lane_semaphore({"task_type": "qmt_reference_incremental"})


@pytest.mark.parametrize(
    ("task_type", "cron_time"),
    [
        ("stock_minute", "17:30"),
        ("stock_minute_flow", "18:30"),
    ],
)
def test_early_prior_session_minute_run_does_not_consume_evening_cron(
    task_type,
    cron_time,
):
    row = {
        "task_type": task_type,
        "cron_time": cron_time,
        "last_triggered_at": datetime(2026, 10, 27, 5, 59, 45),
        "last_run_status": "success",
    }
    now = datetime(2026, 10, 27, 20, 0)
    assert scheduler_runtime._cron_due(row, now=now)
    assert scheduler_runtime._critical_cron_catchup_allowed(
        row,
        now=now,
        cron_time=cron_time,
    )


@pytest.mark.parametrize("task_type", [
    "qmt_local_history_2024", "qmt_local_gap_repair_execute",
    "qmt_canonical_history_gap_repair", "qmt_stock_daily_canonical",
    "qmt_stock_minute_canonical", "qmt_stock_minute_flow_canonical",
    "qmt_index_kline", "qmt_index_minute", "etf_forward_daily",
])
def test_qmt_native_history_publishers_share_one_exclusive_worker(task_type):
    active = {55}
    row = {"task_type": task_type}
    with patch.object(scheduler_runtime, "_running_task_ids", active), \
         patch.object(scheduler_runtime, "_bulk_history_running_task_ids", active), \
         patch.object(scheduler_runtime, "_exclusive_running_task_ids", set()), \
         patch.object(scheduler_runtime, "_quote_lane_running_task_ids", set()):
        assert not scheduler_runtime._scheduler_lane_has_capacity(
            row, max_general_tasks=4,
        )
        assert scheduler_runtime._scheduler_lane_has_capacity(
            {"task_type": "qmt_intraday_realtime"}, max_general_tasks=4,
        )
        assert scheduler_runtime._scheduler_lane_has_capacity(
            {"task_type": "qmt_index_current"}, max_general_tasks=4,
        )
    lane = scheduler_runtime._task_lane_semaphore(row)
    assert lane is scheduler_runtime._task_lane_semaphore(
        {"task_type": "qmt_canonical_history_gap_repair"},
    )
    assert lane is not scheduler_runtime._task_lane_semaphore(
        {"task_type": "qmt_intraday_realtime"},
    )


def _unaudited_claim_engine(claimed_at, *, history_rows=()):
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with engine.begin() as conn:
        conn.execute(sql_text("""CREATE TABLE st_scheduled_tasks (
            id INTEGER PRIMARY KEY,task_name TEXT,task_type TEXT,script_path TEXT,
            interval_minutes INTEGER,last_run_status TEXT,last_run_at DATETIME,
            last_triggered_at DATETIME,last_run_output TEXT,last_run_duration INTEGER,
            updated_at DATETIME)"""))
        conn.execute(sql_text("""CREATE TABLE st_scheduled_task_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,run_uid TEXT,task_id INTEGER,
            run_at DATETIME,status TEXT)"""))
        conn.execute(sql_text("""INSERT INTO st_scheduled_tasks VALUES
            (28,'news','news_sync','tools/sync_news_formal.py',5,'running',:at,:at,NULL,NULL,:at)"""),
            {"at": claimed_at})
        for uid, run_at, status in history_rows:
            conn.execute(sql_text("INSERT INTO st_scheduled_task_history (run_uid,task_id,run_at,status) "
                                  "VALUES (:uid,28,:run_at,:status)"),
                         {"uid": uid, "run_at": run_at, "status": status})
    return engine


@pytest.mark.parametrize("history_rows,age,released", [
    # Production 2026-11-21: summary RUNNING, newest audit is an earlier success.
    ([("a" * 32, datetime(2026, 11, 21, 18, 17, 19), "success")], timedelta(days=8), True),
    # A running audit has an owner protocol of its own; never release here.
    ([("b" * 32, datetime(2026, 11, 21, 18, 23, 7), "running")], timedelta(days=8), False),
    # Inside the task's own timeout the claim is kept even without an audit.
    ([], timedelta(minutes=3), False),
])
def test_restart_releases_only_expired_unaudited_running_claim(history_rows, age, released):
    claimed_at = datetime(2026, 11, 21, 18, 23, 7)
    engine = _unaudited_claim_engine(claimed_at, history_rows=history_rows)
    with patch.object(scheduler_runtime, "_now_shanghai_naive", return_value=claimed_at + age), \
            patch.object(scheduler_runtime, "_scheduler_started_at", claimed_at + age), \
            patch.object(scheduler_runtime, "_should_skip_task_for_host", return_value=False), \
            patch.object(scheduler_runtime, "_reconcile_task_from_terminal_history", return_value=False), \
            patch.object(scheduler_runtime, "_recover_interrupted_manual_claim", return_value=False):
        cleaned = scheduler_runtime._cleanup_stale_running_tasks(engine)
    with engine.connect() as conn:
        status, output = conn.execute(sql_text(
            "SELECT last_run_status,last_run_output FROM st_scheduled_tasks WHERE id=28")).one()
    assert cleaned == int(released)
    assert status == ("failed" if released else "running")
    assert ("INTERRUPTED_UNAUDITED_CLAIM" in (output or "")) is released


def test_news_sync_runs_while_long_general_and_exclusive_jobs_hold_their_lanes():
    """Production 2026-11-29: news_sync waited 3+ hours behind analysis jobs."""
    row = {"task_type": "news_sync"}
    with patch.object(scheduler_runtime, "_running_task_ids", {101, 70, 37}), \
            patch.object(scheduler_runtime, "_exclusive_running_task_ids", {37}), \
            patch.object(scheduler_runtime, "_alert_lane_running_task_ids", set()):
        assert scheduler_runtime._scheduler_lane_has_capacity(row, max_general_tasks=2)


def test_terminal_history_reconcile_handles_skipped_and_legacy_prior_build_output():
    """Production 2026-09-18/19: skipped intraday tasks and failed dividend task."""
    prior_build = "5" * 40
    current_build = "a" * 40

    # 1) Skipped terminal history (Tasks 41, 75, 43) reconciles cleanly.
    engine, row, run_at = _terminal_reconcile_engine(
        task_output=json.dumps({"build_sha": current_build}),
        history_output='{"status":"skipped","reason":"market_closed"}',
    )
    with engine.begin() as conn:
        conn.execute(sql_text("UPDATE st_scheduled_task_history SET status='skipped'"))
    assert scheduler_runtime._reconcile_task_from_terminal_history(engine, row, run_at)
    with engine.connect() as conn:
        assert conn.execute(sql_text(
            "SELECT last_run_status FROM st_scheduled_tasks WHERE id=127"
        )).scalar_one() == "skipped"

    # 2) Failed history whose task row still holds the immediately prior run's
    #    build_sha in last_run_output (Task 121) reconciles, while an unrelated
    #    build_sha still fails closed.
    for prior_in_history, expected in ((prior_build, True), ("9" * 40, False)):
        eng, task_row, claim_at = _terminal_reconcile_engine(
            task_output=json.dumps({"build_sha": prior_build}),
            history_output="scheduler task execution failed: Connection refused",
        )
        with eng.begin() as conn:
            conn.execute(sql_text(
                "UPDATE st_scheduled_task_history SET id=2, status='failed' WHERE id=1"
            ))
            conn.execute(sql_text(
                "INSERT INTO st_scheduled_task_history "
                "(id, run_uid, task_id, task_type, run_at, finished_at, "
                "status, duration, exit_code, host_name, scheduler_instance_id, "
                "build_sha, trigger_source, output) "
                "VALUES (1, :uid, 127, :tt, :ra, :fa, 'success', 10, 0, "
                "'h', 'h-1', :bsha, 'scheduled', 'ok')"
            ), {
                "uid": "e" * 32, "tt": task_row["task_type"],
                "ra": claim_at - timedelta(hours=16),
                "fa": claim_at - timedelta(hours=15),
                "bsha": prior_in_history,
            })
        assert scheduler_runtime._reconcile_task_from_terminal_history(
            eng, task_row, claim_at
        ) is expected
