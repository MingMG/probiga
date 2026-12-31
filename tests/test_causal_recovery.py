"""Business checkpoints belong to the exact scheduler run, never to elapsed time."""
import pytest
from sqlalchemy import create_engine, event, text

from server.common.scheduler_tasks import DEFAULT_SCHEDULER_COLUMNS
from tools import run_causal_research as research


REQUEST = {"start": "2026-01-01", "end": "2026-12-30", "capital": 50000}
UID = "a" * 32


@pytest.fixture
def queue():
    engine = create_engine("sqlite://")

    @event.listens_for(engine, "before_cursor_execute", retval=True)
    def sqlite_syntax(conn, cursor, statement, params, context, many):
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
            scheduler_run_uid TEXT,error_code TEXT,error_message TEXT)""")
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
