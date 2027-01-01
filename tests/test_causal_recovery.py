"""Business checkpoints belong to the exact scheduler run, never to elapsed time."""
import sys
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, event, text

from server.common.scheduler_tasks import DEFAULT_SCHEDULER_COLUMNS
from tools import run_causal_research as research


REQUEST = {"start": "2026-01-01", "end": "2026-12-30", "capital": 50000}
UID = "a" * 32


@pytest.mark.skipif(research.os.name != "nt", reason="Windows read sharing violation")
def test_reader_survives_exclusive_open_of_progress_receipt(tmp_path):
    import ctypes
    import json
    from threading import Timer
    from ctypes import wintypes
    assert research._progress_text(tmp_path) == ""
    path = tmp_path / "progress.json"
    research.save(path, dict(completed=179))
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel.CreateFileW
    create.restype = wintypes.HANDLE
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                       wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = create(str(path), 0x80000000, 0, None, 3, 0, None)
    assert handle != wintypes.HANDLE(-1).value
    release = Timer(.15, kernel.CloseHandle, [handle])
    try:
        with pytest.raises(PermissionError):
            path.read_text(encoding="utf8")
        release.start()
        assert json.loads(research._progress_text(tmp_path)) == {"completed": 179}
    finally:
        if release.ident is None:
            kernel.CloseHandle(handle)
        else:
            release.join(timeout=1)


def test_progress_io_propagates_errors_at_deadline(monkeypatch):
    def denied():
        raise PermissionError("progress.json")
    times = iter([0., 3.])
    monkeypatch.setattr(research.time, "monotonic", lambda: next(times))
    with pytest.raises(PermissionError, match="progress.json"):
        research._receipt_io(denied)


@pytest.fixture
def queue():
    engine = create_engine("sqlite://")

    @event.listens_for(engine, "before_cursor_execute", retval=True)
    def sqlite_syntax(conn, cursor, statement, params, context, many):
        statement = statement.replace("NOW() - INTERVAL 5 MINUTE", "datetime('now','-5 minutes')")
        statement = statement.replace(" FOR UPDATE", "").replace("NOW()", "CURRENT_TIMESTAMP")
        return statement.replace("LAST_INSERT_ID()", "last_insert_rowid()"), params

    with engine.begin() as conn:
        cols = ",".join(f"{k} {v}" for k, v in DEFAULT_SCHEDULER_COLUMNS.items())
        conn.exec_driver_sql(f"""CREATE TABLE st_scheduled_tasks(
            id INTEGER PRIMARY KEY, task_name TEXT, script_path TEXT, cron_time TEXT, enabled INTEGER,
            last_run_status TEXT, last_run_at TEXT, created_at TEXT, {cols})""")
        conn.exec_driver_sql("""CREATE TABLE st_scheduled_task_history(
            run_uid TEXT PRIMARY KEY,task_id INTEGER,task_name TEXT,task_type TEXT,run_at TEXT,host_name TEXT,
            scheduler_instance_id TEXT,build_sha TEXT,trigger_source TEXT,status TEXT,finished_at TEXT,
            exit_code INTEGER,output TEXT)""")
        conn.exec_driver_sql("""CREATE TABLE st_job_v2(
            job_id TEXT PRIMARY KEY,job_type TEXT,idempotency_key TEXT,request_json TEXT,
            status TEXT,requested_by TEXT,requested_at TEXT,started_at TEXT,finished_at TEXT,
            scheduler_run_uid TEXT,error_code TEXT,error_message TEXT,result_ref TEXT,next_run_at TEXT)""")
    job_id = research.enqueue(engine, REQUEST)
    with engine.begin() as conn:
        conn.execute(text("""UPDATE st_job_v2 SET status='RUNNING',scheduler_run_uid=:uid,
            started_at='2026-12-31 11:30:01'"""), {"uid": UID})
        conn.execute(text("UPDATE st_scheduled_tasks SET last_run_status='timeout'"))
        conn.execute(text("""INSERT INTO st_scheduled_task_history VALUES
            (:uid,1,'research',:kind,'2026-12-31 11:30:00','host','host-111',:sha,'scheduled',
             'timeout','2026-12-31 11:45:00',-9,'timeout')"""), dict(uid=UID, kind=research.TASK, sha="f" * 40))
    yield engine, job_id
    engine.dispose()


def state(engine):
    with engine.connect() as conn:
        return tuple(conn.execute(text("""SELECT status,scheduler_run_uid,last_run_status
            FROM st_job_v2 CROSS JOIN st_scheduled_tasks""")).one())


def test_recover_confirmed_timeout_once_with_same_job_id(queue):
    engine, job_id = queue
    assert research.enqueue(engine, REQUEST) == research.enqueue(engine, REQUEST) == job_id
    assert state(engine) == ("PENDING", None, "queued")


def test_leave_running_scheduler_in_charge_even_if_old(queue):
    engine, job_id = queue
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE st_scheduled_task_history SET status='running',finished_at=NULL,exit_code=NULL")
        conn.exec_driver_sql("UPDATE st_scheduled_tasks SET last_run_status='running'")
    assert research.enqueue(engine, REQUEST) == job_id
    assert state(engine) == ("RUNNING", UID, "running")


@pytest.mark.parametrize("change", [
    "run_uid='other'", "task_type='other'", "task_id=2", "trigger_source='manual'",
    "exit_code=NULL", "status='success'", "finished_at=NULL", "finished_at='2026-12-31 11:29:59'",
])
def test_unrelated_or_uncertain_history_cannot_unlock_the_job(queue, change):
    engine, _ = queue
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE st_scheduled_task_history SET " + change)
    with pytest.raises(RuntimeError, match="termination not confirmed"):
        research.enqueue(engine, REQUEST)
    assert state(engine) == ("RUNNING", UID, "timeout")


@pytest.fixture
def shared_slot(queue, monkeypatch, tmp_path):
    engine, _ = queue
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path))
    monkeypatch.setenv("PROBIGA_SCHEDULER_HISTORY_RUN_UID", UID)
    monkeypatch.setenv("PROBIGA_SCHEDULER_TASK_TYPE", research.TASK)
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE st_job_v2 SET status='COMPLETED',finished_at='2026-12-31 11:45:00'")
        conn.exec_driver_sql("""CREATE TABLE st_scheduler_runtime AS
            SELECT scheduler_instance_id instance_id,build_sha,'linux_standalone' executor_role,
                   'standalone' mode,CURRENT_TIMESTAMP heartbeat_at FROM st_scheduled_task_history""")
        conn.exec_driver_sql("UPDATE st_scheduled_task_history SET status='running',finished_at=NULL")
    def validate(request):
        if request.get("capital") != 50000:
            raise ValueError("invalid capital")
    module = SimpleNamespace(validate_request=validate, run=lambda *_: "b" * 64)
    monkeypatch.setitem(sys.modules, "server.engine.universe_replay", module)
    monkeypatch.setattr(research, "run", lambda *_: "c" * 64)
    return engine


@pytest.mark.parametrize("universe", [True, False])
def test_two_research_types_share_one_slot_and_keep_distinct_receipts(shared_slot, universe):
    legacy = research.request_for("2024-01-02", "2024-12-31", "2024-12-10")
    wide = dict(study=research.UNIVERSE, capital=50000)
    first, other = (wide, legacy) if universe else (legacy, wide)
    job = research.enqueue(shared_slot, first)
    assert job == research.enqueue(shared_slot, first)
    with pytest.raises(RuntimeError, match="another research scope"):
        research.enqueue(shared_slot, other)
    result = research.worker(shared_slot)
    assert result["job_id"] == job and result["result_ref"] == ("b" if universe else "c") * 64
    assert research.enqueue(shared_slot, first) == job
    with shared_slot.connect() as conn:
        assert conn.execute(text("SELECT job_type FROM st_job_v2 WHERE job_id=:id"),
                            {"id":job}).scalar_one() == (research.UNIVERSE if universe else research.JOB)
        assert conn.exec_driver_sql("""SELECT COUNT(*) FROM st_job_v2
            WHERE job_type='CAUSAL_REPLAY' AND status='COMPLETED'""").scalar_one() == (1 if universe else 2)
    assert research.enqueue(shared_slot, other) != job


def test_universe_rejects_bad_request_and_stored_type_change(shared_slot):
    with pytest.raises(ValueError, match="invalid capital"):
        research.enqueue(shared_slot, dict(study=research.UNIVERSE, capital=1))
    job = research.enqueue(shared_slot, dict(study=research.UNIVERSE, capital=50000))
    with shared_slot.begin() as conn:
        conn.execute(text("UPDATE st_job_v2 SET job_type='CAUSAL_REPLAY' WHERE job_id=:id"), {"id":job})
    with pytest.raises(ValueError, match="identity mismatch"):
        research.worker(shared_slot)
    with shared_slot.connect() as conn:
        assert conn.execute(text("SELECT status FROM st_job_v2 WHERE job_id=:id"), {"id":job}).scalar_one() == "FAILED"


def test_generic_worker_cannot_claim_or_reclaim_universe(shared_slot):
    from server.trading_v2.job_worker import _claim_job
    job = research.enqueue(shared_slot, dict(study=research.UNIVERSE, capital=50000))
    with shared_slot.begin() as conn:
        db = conn.connection.driver_connection
        db.create_function("GET_LOCK", 2, lambda *_: 1)
        db.create_function("RELEASE_LOCK", 1, lambda *_: 1)
    assert _claim_job(shared_slot) is None
    with shared_slot.begin() as conn:
        conn.execute(text("UPDATE st_job_v2 SET status='RUNNING',started_at='2000-01-01' WHERE job_id=:id"), {"id":job})
    assert _claim_job(shared_slot) is None
    with shared_slot.connect() as conn:
        assert conn.execute(text("SELECT status FROM st_job_v2 WHERE job_id=:id"), {"id":job}).scalar_one() == "RUNNING"
