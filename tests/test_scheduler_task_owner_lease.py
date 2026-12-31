"""Lease and orphan recovery regressions using persisted audit/task rows."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import json
import subprocess
import sys
import threading
import time
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.exc import IntegrityError

from server.api import scheduler_runtime as runtime
from server.common import scheduler_task_lease as lease
from server.common.scheduler_tasks import claim_scheduler_task_run


@pytest.fixture
def case(tmp_path):
    clock = [datetime(2026, 11, 1, 14, 36, 19)]
    engine = create_engine("sqlite:///" + str(tmp_path / "leases.sqlite"),
        connect_args={"check_same_thread": False, "timeout": 2})

    @event.listens_for(engine, "connect")
    def functions(db, _):
        db.create_function("NOW", 0, lambda: clock[0].isoformat(sep=" "))
        db.create_function("GREATEST", -1, max)
        db.create_function("TIMESTAMPDIFF", 3, lambda unit, start, end:
            int((datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()))

    @event.listens_for(engine, "before_cursor_execute", retval=True)
    def mysql_statement_boundary(conn, cursor, sql, params, ctx, many):
        return sql.replace(" FOR UPDATE", "").replace(
            "TIMESTAMPDIFF(SECOND,", "TIMESTAMPDIFF('SECOND',"), params

    original = dict(run_uid="a" * 32, task_id=112, task_name="stock minutes",
        task_type="qmt_stock_minute_canonical", run_at=clock[0].isoformat(sep=" "),
        host_name="windows-host", scheduler_instance_id="windows-host-58860",
        build_sha="c" * 40, trigger_source="manual")
    marker = lease.encode(original, clock[0])
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE st_scheduled_task_history (
          id INTEGER PRIMARY KEY,run_uid TEXT UNIQUE,task_id INTEGER,task_name TEXT,
          task_type TEXT,run_at DATETIME,finished_at DATETIME,status TEXT,duration INTEGER,
          exit_code INTEGER,host_name TEXT,scheduler_instance_id TEXT,build_sha TEXT,
          trigger_source TEXT,output TEXT)"""))
        c.execute(text("""CREATE TABLE st_scheduled_tasks (
          id INTEGER PRIMARY KEY,enabled INTEGER,task_name TEXT,task_type TEXT,
          last_run_status TEXT,last_run_at DATETIME,last_triggered_at DATETIME,
          last_run_output TEXT,last_run_duration INTEGER,updated_at DATETIME)"""))
        c.execute(text("""CREATE TABLE st_daily_stage_attempt (
          scheduler_run_uid TEXT,status TEXT,lease_until DATETIME)"""))
        c.execute(text("""INSERT INTO st_scheduled_task_history
          (id,run_uid,task_id,task_name,task_type,run_at,status,host_name,
           scheduler_instance_id,build_sha,trigger_source,output)
          VALUES (79494,:run_uid,:task_id,:task_name,:task_type,:run_at,'running',
                  :host_name,:scheduler_instance_id,:build_sha,:trigger_source,:output)"""),
          {**original, "output": marker})
        c.execute(text("""INSERT INTO st_scheduled_tasks VALUES
          (112,1,'stock minutes','qmt_stock_minute_canonical','running',:at,:at,NULL,NULL,:at)"""),
          {"at": original["run_at"]})
    yield engine, clock, original, marker
    engine.dispose()


def _history(engine):
    with engine.connect() as c:
        return dict(c.execute(text("SELECT * FROM st_scheduled_task_history WHERE id=79494")).mappings().one())


@pytest.mark.parametrize("owner_absent", [True, False])
def test_latest_audit_recovers_summary_written_two_seconds_later(case, monkeypatch, owner_absent):
    engine, clock, original, _ = case
    started = clock[0] + timedelta(seconds=2)
    with engine.begin() as c:
        c.execute(text("UPDATE st_scheduled_task_history SET output='',build_sha=:old,trigger_source='scheduled'"), {"old": "b" * 40})
        c.execute(text("UPDATE st_scheduled_tasks SET last_run_at=:at,last_triggered_at=:at"), {"at": started})
    clock[0] += timedelta(days=1)
    monkeypatch.setattr(runtime, "gethostname", lambda: "windows-host")
    monkeypatch.setattr(runtime, "_scheduler_build_commit_sha", lambda: "d" * 40)
    monkeypatch.setattr(runtime, "_owner_pid_is_absent", lambda *a, **kw: owner_absent)
    monkeypatch.setattr(runtime, "_now_shanghai_naive", lambda: clock[0])
    assert runtime._recover_interrupted_manual_claim(engine,
        {"id": 112, "task_type": original["task_type"]}, started) is owner_absent
    assert _history(engine)["status"] == ("failed" if owner_absent else "running")
    with engine.connect() as c:
        status = c.execute(text("SELECT last_run_status FROM st_scheduled_tasks WHERE id=112")).scalar_one()
    assert status == ("failed" if owner_absent else "running")


def test_renew_updates_exact_running_audit_and_extends_expiry(case):
    engine, clock, original, marker = case
    owner = lease.TaskOwnerLease(engine, original, marker, clock=lambda: clock[0], on_lost=lambda: None)
    clock[0] += timedelta(seconds=30)
    assert owner.renew()
    persisted = lease.read(_history(engine))
    assert persisted["renewed_at"] == clock[0]
    assert persisted["lease_until"] == clock[0] + timedelta(seconds=lease.LEASE_SECONDS)
    assert owner.authorized()


def test_terminal_receipt_wins_renew_race_and_is_not_overwritten(case):
    engine, clock, original, marker = case
    owner = lease.TaskOwnerLease(engine, original, marker, clock=lambda: clock[0], on_lost=lambda: None)
    with engine.begin() as c:
        c.execute(text("UPDATE st_scheduled_task_history SET status='success',finished_at=:at,output='business-receipt'"),
                  {"at": clock[0]})
    assert not owner.renew()
    assert _history(engine)["output"] == "business-receipt"


def test_exact_market_ladder_claim_inserts_renews_and_recovers_its_audit(case, monkeypatch):
    engine, clock, _, _ = case
    target = {"id": 112, "task_name": "market overview", "task_type": "market_overview_daily",
              "_trigger_source": "manual_ladder"}
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM st_scheduled_task_history"))
        conn.execute(text("UPDATE st_scheduled_tasks SET task_name=:task_name,task_type=:task_type"), target)
    monkeypatch.setattr(runtime, "_ensure_task_history_table", lambda engine: None)
    monkeypatch.setattr(runtime, "gethostname", lambda: "linux-host")
    monkeypatch.setattr(runtime, "_scheduler_instance_id", "linux-host-58860")
    monkeypatch.setattr(runtime, "_scheduler_build_commit_sha", lambda: "c" * 40)
    monkeypatch.setattr(runtime, "_now_shanghai_naive", lambda: clock[0])
    monkeypatch.setattr(runtime, "_task_owner_leases", {})
    monkeypatch.setattr(runtime, "_terminal_run_identities", {})
    monkeypatch.setattr(runtime, "_terminal_stage_identities", {})
    monkeypatch.setattr(runtime, "_terminal_session_identities", {})
    monkeypatch.setattr(runtime, "_running_task_ids", set())
    absent = MagicMock(return_value=True)
    monkeypatch.setattr(runtime, "_owner_pid_is_absent", absent)
    started = clock[0]
    run_uid = "e" * 32

    assert runtime._task_history_start(engine, target, run_uid=run_uid) == run_uid
    owner = runtime._task_owner_leases[run_uid]
    clock[0] += timedelta(seconds=30)
    assert owner.renew() and owner.authorized()
    with engine.connect() as conn:
        running = dict(conn.execute(text("SELECT * FROM st_scheduled_task_history")).mappings().one())
    assert running["trigger_source"] == "manual_ladder"
    assert lease.read(running)["renewed_at"] == clock[0]
    with pytest.raises(ValueError, match="identity differs"):
        lease.encode({**running, "task_type": "qmt_stock_minute_canonical"}, clock[0])

    assert not runtime._recover_interrupted_manual_claim(engine, target, started)
    absent.assert_not_called()
    clock[0] += timedelta(seconds=lease.LEASE_SECONDS + 1)
    assert runtime._recover_interrupted_manual_claim(engine, target, started)
    absent.assert_called_once_with("linux-host-58860", host_name="linux-host")
    with engine.connect() as conn:
        terminal = dict(conn.execute(text("SELECT * FROM st_scheduled_task_history")).mappings().one())
    assert terminal["status"] == "failed"
    assert "expired_exact_run_lease" in terminal["output"]
    assert not owner.renew()


@pytest.fixture(params=[
    (140, "intraday alert", "intraday_market_alert", "manual"),
    (37, "formal analysis", "analysis_fast", "release_catchup"),
    (70, "research worker", "trading_v2_job_worker", "manual"),
], ids=["intraday-alert", "formal-analysis", "research-worker"])
def atomic_claim(case, monkeypatch, request):
    engine, clock, _, _ = case
    task_id, task_name, task_type, explicit_trigger = request.param
    prior_time = "2026-11-01 14:35:00"
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM st_scheduled_task_history"))
        conn.execute(text("""UPDATE st_scheduled_tasks SET id=:task_id, task_name=:task_name,
            task_type=:task_type, last_run_status='success', last_run_at=:prior,
            last_triggered_at=:prior, last_run_output='previous receipt', last_run_duration=7,
            updated_at=:prior"""), {
                "task_id": task_id, "task_name": task_name, "task_type": task_type, "prior": prior_time,
            })
    monkeypatch.setattr(runtime, "_ensure_task_history_table", lambda engine: None)
    monkeypatch.setattr(runtime, "gethostname", lambda: "linux-host")
    monkeypatch.setattr(runtime, "_scheduler_instance_id", "linux-host-58860")
    monkeypatch.setattr(runtime, "_scheduler_build_commit_sha", lambda: "c" * 40)
    monkeypatch.setattr(runtime, "_now_shanghai_naive", lambda: clock[0])
    monkeypatch.setattr(runtime, "_task_owner_leases", {})
    monkeypatch.setattr(runtime, "_terminal_run_identities", {})
    monkeypatch.setattr(runtime, "_terminal_stage_identities", {})
    monkeypatch.setattr(runtime, "_terminal_session_identities", {})
    monkeypatch.setattr(runtime, "_running_task_ids", set())
    with engine.connect() as conn:
        task = dict(conn.execute(
            text("SELECT * FROM st_scheduled_tasks WHERE id=:task_id"), {"task_id": task_id},
        ).mappings().one())
    return engine, clock, task, explicit_trigger


def test_audit_insert_failure_rolls_back_claim_and_keeps_previous_result(atomic_claim):
    engine, _, task, explicit_trigger = atomic_claim
    request = {**task, "_trigger_source": explicit_trigger}
    with engine.begin() as conn:
        conn.execute(text("""CREATE TRIGGER reject_initial_audit
            BEFORE INSERT ON st_scheduled_task_history
            BEGIN SELECT RAISE(ABORT,'initial audit unavailable'); END"""))

    failure = None
    try:
        runtime._claim_task_run_with_audit(request, engine, run_uid="e" * 32)
    except IntegrityError as exc:
        failure = exc

    with engine.connect() as conn:
        projection = dict(conn.execute(
            text("SELECT * FROM st_scheduled_tasks WHERE id=:task_id"), {"task_id": task["id"]},
        ).mappings().one())
        assert projection == task
        assert conn.execute(text("SELECT COUNT(*) FROM st_scheduled_task_history")).scalar_one() == 0
    assert not runtime._task_owner_leases
    assert failure is not None and "initial audit unavailable" in str(failure)

    with engine.begin() as conn:
        conn.execute(text("DROP TRIGGER reject_initial_audit"))
    assert runtime._claim_task_run_with_audit(request, engine, run_uid="f" * 32) == (True, "f" * 32)


def test_explicit_and_scheduled_claims_create_one_running_audit(atomic_claim):
    engine, clock, task, explicit_trigger = atomic_claim
    barrier = threading.Barrier(2)

    def claim(trigger, run_uid):
        barrier.wait(timeout=3)
        return runtime._claim_task_run_with_audit({**task, "_trigger_source": trigger}, engine, run_uid=run_uid)

    with ThreadPoolExecutor(max_workers=2) as workers:
        explicit = workers.submit(claim, explicit_trigger, "e" * 32)
        scheduled = workers.submit(claim, "scheduled", "f" * 32)
        results = [explicit.result(timeout=5), scheduled.result(timeout=5)]

    assert results.count((False, None)) == 1
    (winner,) = [run_uid for claimed, run_uid in results if claimed]
    params = {"task_id": task["id"]}
    with engine.connect() as conn:
        projection = conn.execute(
            text("SELECT last_run_status,last_run_at FROM st_scheduled_tasks WHERE id=:task_id"), params,
        ).one()
        audit = dict(conn.execute(
            text("SELECT * FROM st_scheduled_task_history WHERE task_id=:task_id"), params,
        ).mappings().one())
    assert (projection.last_run_status, projection.last_run_at) == ("running", audit["run_at"])
    assert audit["run_uid"] == winner
    assert audit["trigger_source"] == (explicit_trigger if winner == "e" * 32 else "scheduled")
    assert lease.read(audit)["identity"]["run_uid"] == winner
    clock[0] += timedelta(seconds=30)
    owner = runtime._task_owner_leases[winner]
    assert owner.renew() and owner.authorized()


@pytest.mark.parametrize("mutation", ["identity", "output", "missing", "expired"])
def test_renew_cannot_resurrect_changed_or_expired_audit(case, mutation):
    engine, clock, original, marker = case
    owner = lease.TaskOwnerLease(engine, original, marker, clock=lambda: clock[0], on_lost=lambda: None)
    with engine.begin() as c:
        if mutation == "identity":
            c.execute(text("UPDATE st_scheduled_task_history SET scheduler_instance_id='windows-host-12345'"))
        elif mutation == "output":
            c.execute(text("UPDATE st_scheduled_task_history SET output='changed'"))
        elif mutation == "missing":
            c.execute(text("DELETE FROM st_scheduled_task_history"))
        else:
            clock[0] += timedelta(seconds=lease.LEASE_SECONDS + 1)
    with pytest.raises(RuntimeError):
        owner.renew()


@pytest.mark.parametrize("expired,absent,stage_live,expected", [
    (True, True, False, True), (False, True, False, False),
    (True, False, False, False), (True, True, True, False),
])
def test_same_build_manual_orphan_recovery_needs_expired_lease_and_absent_owner(
        case, monkeypatch, expired, absent, stage_live, expected):
    engine, clock, original, marker = case
    started = clock[0]
    clock[0] += timedelta(seconds=lease.LEASE_SECONDS + 1 if expired else 30)
    monkeypatch.setattr(runtime, "gethostname", lambda: "windows-host")
    monkeypatch.setattr(runtime, "_scheduler_build_commit_sha", lambda: "c" * 40)
    monkeypatch.setattr(runtime, "_now_shanghai_naive", lambda: clock[0])
    monkeypatch.setattr(runtime, "_windows_boot_started_at", lambda: datetime(2026, 10, 6))
    monkeypatch.setattr(runtime, "_owner_pid_is_absent", lambda *a, **kw: absent)
    if stage_live:
        with engine.begin() as c:
            c.execute(text("INSERT INTO st_daily_stage_attempt VALUES (:uid,'RUNNING',:until)"),
                dict(uid=original["run_uid"], until=clock[0] + timedelta(minutes=1)))
    assert not claim_scheduler_task_run(engine, 112)
    with engine.begin() as c:
        c.execute(text("ALTER TABLE st_scheduled_tasks ADD COLUMN script_path TEXT"))
        c.execute(text("ALTER TABLE st_scheduled_tasks ADD COLUMN interval_minutes INTEGER"))
    monkeypatch.setattr(runtime, "_scheduler_started_at", started - timedelta(hours=4))
    monkeypatch.setattr(runtime, "_should_skip_task_for_host", lambda row: False)
    assert runtime._cleanup_stale_running_tasks(engine) == int(expected)
    history = _history(engine)
    assert history["status"] == ("failed" if expected else "running")
    if expected:
        assert "expired_exact_run_lease" in history["output"]
        assert claim_scheduler_task_run(engine, 112)
    else:
        assert history["output"] == marker


def test_invalid_lease_identity_is_not_downgraded_to_unleased_recovery(case, monkeypatch):
    engine, clock, original, marker = case
    changed = json.loads(marker)
    changed["identity"]["run_uid"] = "b" * 32
    with engine.begin() as c:
        c.execute(text("UPDATE st_scheduled_task_history SET output=:marker,build_sha=:build"),
            dict(marker=json.dumps(changed), build="d" * 40))
    monkeypatch.setattr(runtime, "gethostname", lambda: "windows-host")
    monkeypatch.setattr(runtime, "_scheduler_build_commit_sha", lambda: "c" * 40)
    absent = MagicMock(return_value=True)
    monkeypatch.setattr(runtime, "_owner_pid_is_absent", absent)
    assert not runtime._recover_interrupted_manual_claim(engine, {"id": 112}, clock[0])
    absent.assert_not_called()
    assert _history(engine)["status"] == "running"


def test_lease_loss_stops_only_child_owned_by_exact_run(monkeypatch):
    old, current = MagicMock(), MagicMock()
    monkeypatch.setattr(runtime, "_running_history_uids", {112: "new-run"})
    monkeypatch.setattr(runtime, "_running_procs", {112: current, 999: old})
    terminate = MagicMock(return_value=True)
    monkeypatch.setattr(runtime, "_terminate_process_and_confirm", terminate)
    runtime._stop_exact_child_after_owner_lease_loss(112, "old-run")
    terminate.assert_not_called()
    runtime._stop_exact_child_after_owner_lease_loss(112, "new-run")
    terminate.assert_called_once_with(current, timeout_seconds=5.0)


def test_renewal_failure_has_bounded_stop_of_its_own_live_child(case, monkeypatch):
    engine, clock, original, marker = case
    process = subprocess.Popen([sys.executable, "-B", "-c", "import time;time.sleep(20)"])
    stopped = threading.Event()
    try:
        def stop_child():
            process.terminate()
            process.wait(timeout=3)
            stopped.set()
        owner = lease.TaskOwnerLease(engine, original, marker, clock=lambda: clock[0], on_lost=stop_child)
        monkeypatch.setattr(lease, "RENEW_SECONDS", 0.01)
        owner.start()
        monkeypatch.setattr(owner, "renew", MagicMock(side_effect=RuntimeError("database unavailable")))
        assert stopped.wait(timeout=3)
        assert owner.lost.is_set() and process.poll() is not None
        assert owner.renew.call_count == 2
        owner.stop()
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=3)


def test_mysql_renew_uses_db_clock_when_host_clock_lags(case, monkeypatch):
    engine, clock, original, marker = case
    db_now = clock[0]
    host_now = db_now - timedelta(seconds=2)
    owner = lease.TaskOwnerLease(engine, original, marker, clock=lambda: host_now, on_lost=lambda: None)
    monkeypatch.setattr(engine.dialect, "name", "mysql")
    assert owner.renew()
    assert owner.authorized()
    assert owner._clock_offset == timedelta(seconds=2)
