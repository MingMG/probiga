"""Real SQLite daily DDL and ordinary-user job-log recovery, never production."""
from contextlib import contextmanager, nullcontext
from datetime import datetime, timedelta
from decimal import Decimal
import json
import sqlite3
import threading
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.exc import OperationalError

from server.api import scheduler_runtime as runtime
from server.common import daily_delivery_control as daily
from server.common.scheduler_tasks import claim_scheduler_task_run


def test_terminal_snapshot_preserves_database_decimal_before_and_after_commit(monkeypatch):
    sqlite3.register_converter("PROBIGA_TEST_DECIMAL", lambda raw: Decimal(raw.decode("ascii")))
    engine = create_engine("sqlite://", connect_args={"detect_types": sqlite3.PARSE_DECLTYPES})
    monkeypatch.setattr(runtime, "_terminal_history_row", lambda _conn, uid: {"run_uid": uid})
    monkeypatch.setattr(runtime, "_terminal_stage_row", lambda _conn, _uid: None)
    uid = "a" * 32
    intent = {"outcome": {"status": "success", "task_type": "analysis_fast"}}
    try:
        with engine.begin() as conn:
            conn.exec_driver_sql(f"CREATE TABLE {daily.RECEIPT_TABLE} (receipt_uid TEXT, scheduler_run_uid TEXT)")
            conn.exec_driver_sql("""
                CREATE TABLE st_recommended_run_history (
                    run_uid TEXT, min_score PROBIGA_TEST_DECIMAL TEXT,
                    market_mood_score PROBIGA_TEST_DECIMAL TEXT
                )
            """)
            conn.exec_driver_sql("INSERT INTO st_recommended_run_history VALUES (?, ?, ?)", (uid, "62.00", "69.70"))
            exact = conn.exec_driver_sql("SELECT min_score FROM st_recommended_run_history").scalar_one()
            assert type(exact) is Decimal and exact.as_tuple().exponent == -2
            before_commit = runtime._terminal_snapshot(conn, uid, intent)
        with engine.connect() as conn:
            assert runtime._terminal_snapshot(conn, uid, intent) == before_commit
        assert before_commit["activation"] == {
            "run_uid": uid, "min_score": "62.00", "market_mood_score": "69.70",
        }
    finally:
        engine.dispose()


@pytest.fixture
def case(tmp_path, monkeypatch):
    now = datetime(2026, 10, 9, 8, 0, 0)
    monkeypatch.setattr(runtime, "_now_shanghai_naive", lambda: now)
    monkeypatch.setattr(daily, "_control_now", lambda: now)
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "development")
    jobs = tmp_path / "jobs"
    jobs.mkdir(mode=0o700)
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(jobs))
    for name in ("_pending_terminal_writes", "_terminal_run_identities",
                 "_terminal_stage_identities", "_terminal_session_identities",
                 "_terminal_session_expectations", "_running_history_uids", "_running_procs"):
        monkeypatch.setattr(runtime, name, {})
    monkeypatch.setattr(runtime, "_terminal_worker_exited", set())
    monkeypatch.setattr(runtime, "_last_terminal_retry", 0.0)
    database = tmp_path / "scheduler-terminal.sqlite3"
    engine = create_engine(f"sqlite+pysqlite:///{database}")
    event.listen(engine, "connect", lambda db, _: db.create_function("NOW", 0, lambda: now.isoformat(" ")))
    daily.privileged_migrate_daily_delivery_schema(engine)
    with engine.begin() as conn:
        conn.execute(text("""CREATE TABLE st_scheduled_tasks (
            id INTEGER PRIMARY KEY,task_name TEXT,task_type TEXT,enabled INTEGER,
            last_run_status TEXT,last_run_at DATETIME,last_triggered_at DATETIME,
            last_run_output TEXT,last_run_duration INTEGER,updated_at DATETIME)"""))
        conn.execute(text("""CREATE TABLE st_scheduled_task_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,run_uid TEXT UNIQUE NOT NULL,
            task_id INTEGER,task_name TEXT,task_type TEXT,run_at DATETIME,
            finished_at DATETIME,status TEXT,duration INTEGER,exit_code INTEGER,
            host_name TEXT,scheduler_instance_id TEXT,build_sha TEXT,trigger_source TEXT,output TEXT)"""))
    data = SimpleNamespace(engine=engine, now=now, jobs=jobs, uid="a"*32,
                           task_id=127, task_type="qmt_announcement_pit")

    def start(*, task_type="qmt_announcement_pit", uid="a"*32, stage=True):
        data.uid, data.task_type = uid, task_type
        identity = dict(run_uid=uid,task_id=127,task_name=task_type,task_type=task_type,
            run_at=now.isoformat(),host_name="MODEL-WIN",
            scheduler_instance_id=runtime._scheduler_instance_id,build_sha="b"*40,
            trigger_source="scheduled")
        with engine.begin() as conn:
            conn.execute(text("INSERT INTO st_scheduled_tasks VALUES "
                "(127,:task_type,:task_type,1,'running',:now,:now,'OLD COMPLETE',99,:now)"),
                {"task_type":task_type,"now":now})
            conn.execute(text("INSERT INTO st_scheduled_task_history "
                "(run_uid,task_id,task_name,task_type,run_at,status,host_name,scheduler_instance_id,build_sha,trigger_source) "
                "VALUES (:run_uid,:task_id,:task_name,:task_type,:run_at,'running',:host_name,:scheduler_instance_id,:build_sha,:trigger_source)"),
                {**identity,"run_at":now})
        runtime._terminal_run_identities[uid] = identity
        runtime._terminal_stage_identities[uid] = None
        if stage:
            attempt = daily.start_daily_stage_attempt(engine,scheduler_run_uid=uid,
                stage_name=task_type,trade_date="2026-09-30",release_id="b"*40,
                strategy_release_id="c"*64,lease_owner=runtime._scheduler_instance_id,
                lease_seconds=90,preserve_session_status=True)
            runtime._terminal_stage_identities[uid] = runtime._terminal_stage_identity(attempt)
            with engine.connect() as conn:
                runtime._terminal_session_identities[uid] = runtime._terminal_session_identity(
                    runtime._terminal_session_row(conn,attempt["session_uid"]))
            runtime._terminal_session_expectations[uid] = dict(trade_date="2026-09-30",
                release_id="b"*40,strategy_release_id="c"*64)
        return data

    data.start = start
    yield data
    engine.dispose()


def finish(case, **overrides):
    runtime._task_history_finish(case.engine,case.uid,**dict(
        dict(status="success",duration=61,exit_code=0,output="ORIGINAL RESULT",
             task_type=case.task_type),**overrides))


def rows(case):
    with case.engine.connect() as conn:
        history = dict(conn.execute(text("SELECT * FROM st_scheduled_task_history WHERE run_uid=:uid"),{"uid":case.uid}).mappings().one())
        stage = conn.execute(text(f"SELECT * FROM {daily.ATTEMPT_TABLE} WHERE scheduler_run_uid=:uid"),{"uid":case.uid}).mappings().first()
        task = dict(conn.execute(text("SELECT * FROM st_scheduled_tasks WHERE id=127")).mappings().one())
    return history,dict(stage) if stage else None,task


def disconnect_begin(monkeypatch, engine):
    original = engine.begin
    @contextmanager
    def broken():
        raise OperationalError("terminal MODEL",{},ConnectionError("MySQL 2013 MODEL"))
        yield
    monkeypatch.setattr(engine,"begin",broken)
    return original


def test_mysql_transport_failure_invalidates_pool_before_retry(case,monkeypatch):
    case.start()
    disposed=[]
    monkeypatch.setattr(case.engine.dialect,"name","mysql")
    monkeypatch.setattr(case.engine,"dispose",lambda:disposed.append(True))
    disconnect_begin(monkeypatch,case.engine)
    finish(case,output="ORIGINAL")
    assert disposed==[True]
    assert case.uid in runtime._pending_terminal_writes


@pytest.mark.parametrize("status", ["success","failed","blocked","timeout","stopped"])
def test_daily_db_failure_preserves_first_outcome_then_atomic_retry(case,monkeypatch,status):
    case.start()
    original = disconnect_begin(monkeypatch,case.engine)
    finish(case,status=status,output="ORIGINAL token=secret-value",exit_code=0xFFFFFFFF)
    history,stage,task = rows(case)
    assert (history["status"],stage["status"],task["last_run_status"]) == ("running","RUNNING","running")
    journal = runtime._terminal_journal()
    observed = journal.read(case.uid,"OBSERVED")
    assert b"secret-value" not in observed
    assert "secret-value" not in runtime._pending_terminal_writes[case.uid]["output"]
    # A DB error is not a second child failure.
    finish(case,status="failed",output="MUST NOT REPLACE")
    assert journal.read(case.uid,"OBSERVED") == observed
    monkeypatch.setattr(case.engine,"begin",original)
    runtime._retry_pending_terminal_writes(case.engine)
    history,stage,task = rows(case)
    assert history["status"] == task["last_run_status"] == status
    assert stage["status"] == {"success":"SUCCESS","failed":"FAILED","blocked":"BLOCKED","timeout":"TIMEOUT","stopped":"STOPPED"}[status]
    assert history["exit_code"] == -1
    assert "ORIGINAL" in history["output"] and "MUST NOT REPLACE" not in history["output"]
    assert journal.read(case.uid,"COMMITTED") is not None
    assert case.uid not in runtime._pending_terminal_writes


def test_unknown_commit_readback_never_repeats_stage_or_publication(case,monkeypatch):
    case.start()
    begin = case.engine.begin
    @contextmanager
    def commit_then_disconnect():
        with begin() as conn:
            yield conn
        if rows(case)[0]["status"] != "running":
            raise OperationalError("COMMIT MODEL",{},ConnectionError("response lost"))
    monkeypatch.setattr(case.engine,"begin",commit_then_disconnect)
    finish(case)
    assert rows(case)[0]["status"] == "success"
    assert case.uid in runtime._pending_terminal_writes
    monkeypatch.setattr(case.engine,"begin",begin)
    monkeypatch.setattr(runtime,"finish_daily_stage_attempt",lambda *a,**k:pytest.fail("repeated stage side effect"))
    monkeypatch.setattr(runtime,"_daily_delivery_runtime_health",lambda *a,**k:pytest.fail("health before exact readback"))
    runtime._retry_pending_terminal_writes(case.engine)
    assert case.uid not in runtime._pending_terminal_writes
    assert runtime._terminal_journal().read(case.uid,"COMMITTED") is not None


def test_restart_replays_original_old_owner_not_new_owner(case,monkeypatch):
    case.start()
    begin = disconnect_begin(monkeypatch,case.engine)
    finish(case)
    original = runtime._terminal_journal().read(case.uid,"OBSERVED")
    monkeypatch.setattr(case.engine,"begin",begin)
    runtime._pending_terminal_writes.clear()
    runtime._terminal_run_identities.clear()
    runtime._terminal_stage_identities.clear()
    runtime._terminal_session_identities.clear()
    runtime._terminal_session_expectations.clear()
    monkeypatch.setattr(runtime,"_scheduler_instance_id","NEW-DAEMON")
    runtime._retry_pending_terminal_writes(case.engine)
    assert rows(case)[0]["status"] == "success"
    assert runtime._terminal_journal().read(case.uid,"OBSERVED") == original


def test_complete_cached_start_survives_total_database_outage_then_restart(case,monkeypatch):
    case.start()
    connect,begin=case.engine.connect,case.engine.begin
    def disconnected(*a,**k):
        raise OperationalError("MODEL all reads and writes",{},ConnectionError("MySQL 2013 MODEL"))
    monkeypatch.setattr(case.engine,"connect",disconnected)
    monkeypatch.setattr(case.engine,"begin",disconnected)
    finish(case,output="ORIGINAL RESULT token=secret-value")
    journal=runtime._terminal_journal()
    original=journal.read(case.uid,"OBSERVED")
    assert json.loads(original)["outcome"]["status"]=="success"
    assert b"secret-value" not in original
    assert runtime._pending_terminal_writes[case.uid]["_durable"]
    # The first outcome, not a newly invented daemon result, survives restart.
    for name in ("_pending_terminal_writes","_terminal_run_identities",
                 "_terminal_stage_identities","_terminal_session_identities",
                 "_terminal_session_expectations"):
        getattr(runtime,name).clear()
    monkeypatch.setattr(runtime,"_scheduler_instance_id","RESTARTED-DAEMON")
    monkeypatch.setattr(case.engine,"connect",connect)
    monkeypatch.setattr(case.engine,"begin",begin)
    runtime._retry_pending_terminal_writes(case.engine)
    assert rows(case)[0]["status"]=="success" and rows(case)[1]["status"]=="SUCCESS"
    assert journal.read(case.uid,"OBSERVED")==original
    assert journal.read(case.uid,"COMMITTED") is not None


def test_unknown_start_stage_during_read_outage_does_not_invent_absence(case,monkeypatch):
    case.start()
    runtime._terminal_stage_identities[case.uid]=None
    runtime._terminal_session_identities[case.uid]=None
    def disconnected(*a,**k):
        raise OperationalError("MODEL unknown start read",{},ConnectionError("MySQL 2013 MODEL"))
    monkeypatch.setattr(case.engine,"connect",disconnected)
    monkeypatch.setattr(case.engine,"begin",disconnected)
    finish(case)
    assert not (case.jobs/"scheduler-terminal"/case.uid/"OBSERVED").exists()
    assert not runtime._pending_terminal_writes[case.uid]["_durable"]
    assert runtime._pending_terminal_writes[case.uid]["output"]=="ORIGINAL RESULT"


def test_old_owner_without_original_cannot_invent_terminal(case,monkeypatch):
    case.start()
    runtime._terminal_run_identities.clear()
    runtime._terminal_stage_identities.clear()
    monkeypatch.setattr(runtime,"_scheduler_instance_id","NEW-DAEMON")
    finish(case)
    assert rows(case)[0]["status"] == "running"
    assert not (case.jobs/"scheduler-terminal"/case.uid/"OBSERVED").exists()


def test_stage_start_commit_unknown_reads_actual_stage_before_first_observation(case,monkeypatch):
    case.start()
    runtime._terminal_stage_identities[case.uid] = None
    runtime._terminal_session_identities[case.uid] = None
    finish(case)
    value = json.loads(runtime._terminal_journal().read(case.uid,"OBSERVED"))
    assert value["stage_identity"]["attempt_uid"] == rows(case)[1]["attempt_uid"]
    assert rows(case)[1]["status"] == "SUCCESS"


@pytest.mark.parametrize("field,value", [
    ("lease_owner","FOREIGN"),("fencing_token",999),("attempt_uid","f"*32),
    ("session_uid","f"*32),("stage_name","foreign"),("shard_id","foreign")])
def test_changed_original_stage_is_pending_not_overwritten(case,monkeypatch,field,value):
    case.start()
    begin = disconnect_begin(monkeypatch,case.engine)
    finish(case)
    monkeypatch.setattr(case.engine,"begin",begin)
    with case.engine.begin() as conn:
        conn.execute(text(f"UPDATE {daily.ATTEMPT_TABLE} SET {field}=:value WHERE scheduler_run_uid=:uid"),{"value":value,"uid":case.uid})
    finish(case)
    assert rows(case)[0]["status"] == "running"
    assert rows(case)[1]["status"] == "RUNNING"
    assert runtime._terminal_journal().read(case.uid,"FAILED_FINALIZATION") is None


def test_same_second_new_uid_does_not_alias_current_claim(case,monkeypatch):
    case.start()
    begin = disconnect_begin(monkeypatch,case.engine)
    finish(case)
    monkeypatch.setattr(case.engine,"begin",begin)
    with case.engine.begin() as conn:
        conn.execute(text("INSERT INTO st_scheduled_task_history "
            "(run_uid,task_id,task_name,task_type,run_at,status,host_name,scheduler_instance_id,build_sha,trigger_source) "
            "SELECT :next,task_id,task_name,task_type,run_at,'running',host_name,scheduler_instance_id,build_sha,trigger_source "
            "FROM st_scheduled_task_history WHERE run_uid=:uid"),{"next":"b"*32,"uid":case.uid})
    finish(case)
    assert rows(case)[0]["status"] == "running" and rows(case)[2]["last_run_status"] == "running"


def test_expired_original_lease_preserves_child_success_and_finalizes_failed(case,monkeypatch):
    case.start()
    begin = disconnect_begin(monkeypatch,case.engine)
    finish(case)
    journal = runtime._terminal_journal()
    original = journal.read(case.uid,"OBSERVED")
    monkeypatch.setattr(case.engine,"begin",begin)
    with case.engine.begin() as conn:
        conn.execute(text(f"UPDATE {daily.ATTEMPT_TABLE} SET lease_until=:expired"),{"expired":case.now-timedelta(seconds=1)})
    finish(case)
    history,stage,task = rows(case)
    assert journal.read(case.uid,"OBSERVED") == original
    assert json.loads(original)["outcome"]["status"] == "success"
    assert json.loads(original)["outcome"]["exit_code"] == 0
    assert history["status"] == task["last_run_status"] == "failed"
    assert history["exit_code"] is None and stage["status"] == "FAILED"
    assert "publication lease expired" in history["output"]
    assert journal.read(case.uid,"FAILED_FINALIZATION") is not None


def test_superseding_fence_never_gets_expired_failed_finalization(case,monkeypatch):
    case.start()
    begin = disconnect_begin(monkeypatch,case.engine)
    finish(case)
    monkeypatch.setattr(case.engine,"begin",begin)
    with case.engine.begin() as conn:
        conn.execute(text(f"UPDATE {daily.ATTEMPT_TABLE} SET lease_until=:expired"),{"expired":case.now-timedelta(seconds=1)})
    daily.start_daily_stage_attempt(case.engine,scheduler_run_uid="b"*32,
        stage_name=case.task_type,trade_date="2026-09-30",release_id="b"*40,
        strategy_release_id="c"*64,lease_owner="NEW-OWNER",lease_seconds=90)
    finish(case)
    assert rows(case)[0]["status"] == "running" and rows(case)[1]["status"] == "SUPERSEDED"
    assert runtime._terminal_journal().read(case.uid,"FAILED_FINALIZATION") is None


@pytest.mark.parametrize("expires", [False, True], ids=["live-owner", "expired-owner"])
def test_initial_score_stages_before_terminal_locks_and_rolls_back_on_lease_loss(case, monkeypatch, expires):
    from server.common import formal_score_publication, scheduler_task_lease
    from tests.score_snapshot_helpers import scored_publication

    case.start(task_type="analysis_fast")
    target = "2026-09-30"
    identity = {**runtime._terminal_run_identities[case.uid], "host_name": runtime.gethostname()}
    runtime._terminal_run_identities[case.uid] = identity
    marker = scheduler_task_lease.encode(identity, case.now)
    now = case.now
    monkeypatch.setattr(runtime, "_now_shanghai_naive", lambda: now)
    monkeypatch.setattr(daily, "_control_now", lambda: now)
    monkeypatch.setattr(runtime, "_scheduler_build_commit_sha", lambda: identity["build_sha"])
    monkeypatch.setattr(runtime, "runtime_contract_build_sha", lambda **_: identity["build_sha"])
    with case.engine.begin() as conn:
        conn.execute(text("""
            UPDATE st_scheduled_task_history SET host_name=:host,output=:marker WHERE run_uid=:uid
        """), {"host": identity["host_name"], "marker": marker, "uid": case.uid})
        conn.exec_driver_sql("""
            CREATE TABLE st_recommended_run_history (run_uid TEXT PRIMARY KEY, publication_state TEXT)
        """)
        conn.execute(text("INSERT INTO st_recommended_run_history VALUES (:uid,'STAGED')"), {"uid": case.uid})
    receipt = scored_publication(trade_date=target, run_uid=case.uid, build_sha=identity["build_sha"])
    reference = {"schema": formal_score_publication.FORMAL_SCORE_WORK_SCHEMA, "run_uid": case.uid}
    evidence = runtime._build_history_validation_evidence(
        dict(id=case.task_id, task_type="analysis_fast", _scheduler_target_trade_date=target),
        run_uid=case.uid, machine_output=json.dumps(reference), status="success", exit_code=0,
        started_at=case.now, validation_message="DATA_VALIDATION_OK",
    )
    daily_renewed = threading.Event()
    task_owner = None
    if not expires:
        task_owner = scheduler_task_lease.TaskOwnerLease(
            case.engine, identity, marker, clock=lambda: now, on_lost=lambda: None,
        )
        monkeypatch.setattr(runtime, "_task_owner_leases", {case.uid: task_owner})
        monkeypatch.setattr(runtime, "DAILY_STAGE_LEASE_HEARTBEAT_SECONDS", 0.01)
        renew_daily = runtime.renew_daily_stage_lease

        def observe_renewal(*args, **kwargs):
            renewed = renew_daily(*args, **kwargs)
            if renewed and threading.current_thread().name.startswith("daily-stage-publication-"):
                daily_renewed.set()
            return renewed

        monkeypatch.setattr(runtime, "renew_daily_stage_lease", observe_renewal)
    order = []
    check_running = runtime._terminal_check_running

    def lock_fence(conn, uid, intent, *, for_update=False):
        if for_update:
            order.append("lock fence")
        return check_running(conn, uid, intent, for_update=for_update)

    def prepare(conn, score, *, run_uid, build_sha, trade_date):
        nonlocal now
        assert score == reference and run_uid == case.uid and build_sha == identity["build_sha"] and trade_date == target
        assert conn.in_transaction()
        if task_owner is not None:
            assert daily_renewed.wait(timeout=2)
            now += timedelta(seconds=1)
            assert task_owner.renew()
        assert conn.execute(text("""
            UPDATE st_recommended_run_history SET publication_state='WRITTEN' WHERE run_uid=:uid
        """), {"uid": run_uid}).rowcount == 1
        order.append("write scores")
        if expires:
            now += timedelta(seconds=scheduler_task_lease.LEASE_SECONDS + 1)
        return receipt

    def activate(conn, *, run_uid, task_type, publication_receipt, staged_in_transaction):
        assert staged_in_transaction is True and publication_receipt == receipt and task_type == "analysis_fast"
        assert conn.execute(text("""
            UPDATE st_recommended_run_history SET publication_state='ACTIVE'
            WHERE run_uid=:uid AND publication_state='WRITTEN'
        """), {"uid": run_uid}).rowcount == 1
        order.append("activate")
        return {"schema": "MODEL-activation-receipt", "run_uid": run_uid}

    def business_projection():
        with case.engine.connect() as conn:
            return conn.execute(text("SELECT publication_state FROM st_recommended_run_history")).scalar_one()

    monkeypatch.setattr(runtime, "_terminal_check_running", lock_fence)
    monkeypatch.setattr(runtime, "_activate_analysis_strategy_pool", activate)
    monkeypatch.setattr(formal_score_publication, "publish_initial_selection", prepare)
    finish(case, output=evidence)

    if expires:
        assert order == ["write scores", "lock fence"]
        assert business_projection() == "STAGED"
        history, stage, task = rows(case)
        assert (history["status"], stage["status"], task["last_run_status"]) == ("running", "RUNNING", "running")
        journal = runtime._terminal_journal()
        rejected = json.loads(journal.read(case.uid, "FAILED_FINALIZATION"))
        assert "TASK_OWNER_LEASE_EXPIRED" in rejected["outcome"]["output"]
        assert json.loads(journal.read(case.uid, "OBSERVED"))["outcome"]["exit_code"] == 0
        finish(case, output=evidence)
        assert order == ["write scores", "lock fence", "lock fence"]
        assert business_projection() == "STAGED"
        history, stage, task = rows(case)
        assert (history["status"], stage["status"], task["last_run_status"]) == ("failed", "FAILED", "failed")
    else:
        assert order == ["write scores", "lock fence", "activate"]
        assert business_projection() == "ACTIVE"
        history, stage, task = rows(case)
        assert (history["status"], stage["status"], task["last_run_status"]) == ("success", "SUCCESS", "success")


@pytest.mark.parametrize("missing",["OBSERVED","prepared"])
def test_committed_downstream_does_not_rebuild_missing_predecessor(case,missing):
    case.start()
    finish(case)
    directory=case.jobs/"scheduler-terminal"/case.uid
    path=directory/"OBSERVED" if missing=="OBSERVED" else next(directory.glob("PREPARED.*"))
    path.unlink()  # Isolated fault injection only, never production cleanup.
    finish(case)
    assert not path.exists()
    assert rows(case)[0]["status"] == "success"
    assert case.uid in runtime._pending_terminal_writes


def test_projection_cas_failure_rolls_back_daily_and_audit(case,monkeypatch):
    case.start()
    def fail(*a,**k):
        raise runtime._TerminalPersistencePending("MODEL lost projection CAS")
    monkeypatch.setattr(runtime,"_terminal_update_projection",fail)
    finish(case)
    assert (rows(case)[0]["status"],rows(case)[1]["status"]) == ("running","RUNNING")


def test_claim_clears_previous_output_not_history(case):
    case.start(task_type="model_task",stage=False)
    with case.engine.begin() as conn:
        conn.execute(text("UPDATE st_scheduled_tasks SET last_run_status='success'"))
    assert claim_scheduler_task_run(case.engine,127)
    history,_,task=rows(case)
    assert task["last_run_status"] == "running" and task["last_run_output"] is None
    assert task["last_run_duration"] is None and history["status"] == "running"


def test_raw_retention_failure_keeps_worker_ownership(case,monkeypatch):
    case.start()
    runtime._running_history_uids[127]=case.uid
    runtime._running_task_ids.add(127)
    monkeypatch.setattr(runtime,"_task_lane_semaphore",lambda row:__import__("contextlib").nullcontext())
    monkeypatch.setattr(runtime,"_run_task",lambda *a:finish(case))
    monkeypatch.setattr(runtime,"_terminal_journal",lambda:(_ for _ in ()).throw(OSError("MODEL fsync failed")))
    runtime._run_task_async({"id":127,"_history_run_uid":case.uid},case.jobs,case.engine)
    assert runtime._running_history_uids[127] == case.uid
    assert case.uid in runtime._terminal_worker_exited
    assert not runtime._pending_terminal_writes[case.uid]["_durable"]
    runtime._running_task_ids.discard(127)


@pytest.mark.parametrize("reject_activation", [False, True], ids=["success", "definite-rejection"])
def test_validated_analysis_keeps_owner_until_same_run_terminal_retry(case, monkeypatch, reject_activation):
    from server.common import scheduler_task_lease
    from tests.score_snapshot_helpers import scored_publication

    case.start(task_type="analysis_fast")
    identity = {**runtime._terminal_run_identities[case.uid], "host_name": runtime.gethostname()}
    marker = scheduler_task_lease.encode(identity, case.now)
    with case.engine.begin() as conn:
        conn.execute(text("""
            UPDATE st_scheduled_task_history SET host_name=:host, output=:marker
            WHERE run_uid=:uid
        """), {"host": identity["host_name"], "marker": marker, "uid": case.uid})
        conn.execute(text("""
            CREATE TABLE st_recommended_run_history (run_uid TEXT PRIMARY KEY, publication_state TEXT)
        """))
        conn.execute(text("INSERT INTO st_recommended_run_history VALUES (:uid, 'STAGED')"), {"uid": case.uid})
    runtime._terminal_run_identities[case.uid] = identity

    now = case.now
    owner_losses = []
    owner = scheduler_task_lease.TaskOwnerLease(
        case.engine, identity, marker, clock=lambda: now, on_lost=lambda: owner_losses.append(case.uid),
    )
    monkeypatch.setattr(runtime, "_task_owner_leases", {case.uid: owner})
    monkeypatch.setattr(runtime, "_running_task_ids", {case.task_id})
    monkeypatch.setattr(runtime, "_task_lane_semaphore", lambda _row: nullcontext())

    monkeypatch.setattr(runtime, "_scheduler_build_commit_sha", lambda: identity["build_sha"])
    monkeypatch.setattr(runtime, "runtime_contract_build_sha", lambda **_: identity["build_sha"])
    row = dict(id=case.task_id, task_name="analysis_fast", task_type="analysis_fast",
               _history_started=True, _history_run_uid=case.uid, _scheduler_target_trade_date="2026-09-30")
    receipt = scored_publication(trade_date="2026-09-30", run_uid=case.uid, build_sha=identity["build_sha"])
    evidence = runtime._build_history_validation_evidence(
        row, run_uid=case.uid, machine_output=json.dumps(receipt), status="success", exit_code=0,
        started_at=case.now, validation_message="DATA_VALIDATION_OK",
    )
    validated_runs = []

    def successful_analysis(_row, _root, _engine, *, history_run_uid):
        validated_runs.append(history_run_uid)
        finish(case, output=evidence, publication_receipt=receipt)

    monkeypatch.setattr(runtime, "_run_task_impl", successful_analysis)
    activation_attempts = []

    def activate(conn, *, run_uid, task_type, publication_receipt):
        assert run_uid == case.uid and task_type == "analysis_fast" and publication_receipt == receipt
        activation_attempts.append(run_uid)
        if reject_activation and len(activation_attempts) == 2:
            raise ValueError("MODEL exact activation evidence rejected")
        changed = conn.execute(text("""
            UPDATE st_recommended_run_history SET publication_state='SUCCESS'
            WHERE run_uid=:uid AND publication_state='STAGED'
        """), {"uid": run_uid})
        assert changed.rowcount == 1
        return {"schema": "MODEL-activation-receipt", "run_uid": run_uid}

    monkeypatch.setattr(runtime, "_activate_analysis_strategy_pool", activate)
    transient_failures = []

    def disconnect_terminal_update(_conn, _cursor, statement, parameters, _context, _many):
        if statement.startswith("UPDATE st_scheduled_task_history SET finished_at=") and len(transient_failures) < 2:
            transient_failures.append(parameters)
            raise OperationalError("terminal MODEL", {}, ConnectionError("MySQL 2013 MODEL"))

    def candidate_state():
        with case.engine.connect() as conn:
            return conn.execute(text("""
                SELECT publication_state FROM st_recommended_run_history WHERE run_uid=:uid
            """), {"uid": case.uid}).scalar_one()

    event.listen(case.engine, "before_cursor_execute", disconnect_terminal_update)
    try:
        runtime._run_task_async(row, case.jobs, case.engine)

        journal = runtime._terminal_journal()
        original = journal.read(case.uid, "OBSERVED")
        assert original is not None and json.loads(original)["outcome"]["status"] == "success"
        for expected_failures in (1, 2):
            assert len(transient_failures) == expected_failures
            pending = runtime._pending_terminal_writes[case.uid]
            assert pending["_durable"]
            if reject_activation and expected_failures == 2:
                assert pending["status"] == "failed"
                assert journal.read(case.uid, "REJECTED") is not None
                assert journal.read(case.uid, "FAILED_FINALIZATION") is not None
            else:
                assert pending["status"] == "success"
            assert runtime._running_history_uids == {case.task_id: case.uid}
            assert runtime._running_task_ids == {case.task_id}
            assert runtime._task_owner_leases[case.uid] is owner
            assert owner.thread.is_alive() and not owner.stop_event.is_set()
            assert rows(case)[0]["status"] == "running" and rows(case)[1]["status"] == "RUNNING"
            assert candidate_state() == "STAGED"
            assert journal.read(case.uid, "OBSERVED") == original
            assert journal.read(case.uid, "COMMITTED") is None

            now += timedelta(seconds=10)
            previous = owner.output
            assert owner.renew() and owner.output != previous and owner.authorized()
            assert rows(case)[0]["output"] == owner.output
            monkeypatch.setattr(runtime, "_last_terminal_retry", 0.0)
            runtime._retry_pending_terminal_writes(case.engine)

        history, stage, task = rows(case)
        assert validated_runs == [case.uid]
        assert history["run_uid"] == case.uid
        if reject_activation:
            assert activation_attempts == [case.uid, case.uid]
            assert (history["status"], stage["status"], task["last_run_status"]) == ("failed", "FAILED", "failed")
            assert stage["output_dataset_id"] is None
            assert candidate_state() == "STAGED"
            assert "MODEL-activation-receipt" not in history["output"]
        else:
            assert activation_attempts == [case.uid, case.uid, case.uid]
            assert (history["status"], stage["status"], task["last_run_status"]) == ("success", "SUCCESS", "success")
            assert stage["output_dataset_id"] == case.uid
            assert "DATA_VALIDATION_OK" in history["output"] and "MODEL-activation-receipt" in history["output"]
            assert candidate_state() == "SUCCESS"
        assert journal.read(case.uid, "OBSERVED") == original and journal.read(case.uid, "COMMITTED") is not None
        assert case.uid not in runtime._pending_terminal_writes
        assert case.uid not in runtime._task_owner_leases
        assert case.task_id not in runtime._running_history_uids and case.task_id not in runtime._running_task_ids
        assert owner.stop_event.is_set() and not owner.thread.is_alive() and not owner_losses
    finally:
        owner.stop()
        event.remove(case.engine, "before_cursor_execute", disconnect_terminal_update)


@pytest.mark.parametrize("path",["outer","script_policy","missing_script"])
def test_error_paths_do_not_publish_summary_before_terminal_transaction(case,monkeypatch,path):
    case.start(task_type="model_task",stage=False)
    row=dict(id=127,task_name="model_task",task_type=case.task_type,
             script_path="tools/model.py",_history_started=True,_history_run_uid=case.uid)
    disconnect_begin(monkeypatch,case.engine)
    monkeypatch.setattr(runtime,"_scheduler_build_commit_sha",lambda:"b"*40)
    if path=="outer":
        monkeypatch.setattr(runtime,"_run_task_impl",lambda *a,**k:(_ for _ in ()).throw(ValueError("MODEL launch")))
        runtime._run_task(row,case.jobs,case.engine)
    else:
        if path=="script_policy":
            monkeypatch.setattr(runtime,"resolve_scheduler_script",lambda *a:(_ for _ in ()).throw(runtime.SchedulerScriptPolicyError("MODEL denied")))
        else:
            monkeypatch.setattr(runtime,"resolve_scheduler_script",lambda *a:case.jobs/"missing.py")
        runtime._run_task_impl(row,case.jobs,case.engine,history_run_uid=case.uid)
    assert rows(case)[0]["status"]==rows(case)[2]["last_run_status"]=="running"
    assert json.loads(runtime._terminal_journal().read(case.uid,"OBSERVED"))["outcome"]["status"]=="failed"


@pytest.mark.parametrize("timeout",[False,True])
def test_normal_and_timeout_outputs_survive_terminal_database_failure(case,monkeypatch,timeout):
    from server.common.scheduler_validation import SchedulerValidationResult
    case.start(task_type="model_task",stage=False)
    # This test injects only the terminal transaction failure. The independent
    # owner-lease boundary is verified against real audit rows in its own suite.
    from unittest.mock import MagicMock
    owner_lease = MagicMock()
    owner_lease.authorized.return_value = True
    owner_lease.lost.is_set.return_value = False
    monkeypatch.setattr(runtime, "_task_owner_leases", {case.uid: owner_lease})
    row=dict(id=127,task_name="model_task",task_type=case.task_type,script_path="tools/model.py")
    script=case.jobs/"model.py"
    script.touch()
    monkeypatch.setattr(runtime,"_scheduler_build_commit_sha",lambda:"b"*40)
    monkeypatch.setattr(runtime,"resolve_scheduler_script",lambda *a:script)
    monkeypatch.setattr(runtime,"_task_dispatch_date",lambda *a,**k:"2026-09-30")
    monkeypatch.setattr(runtime,"_task_argument_row",lambda row,**k:row)
    monkeypatch.setattr(runtime,"_bind_release_validation_target",lambda row,*a,**k:row)
    monkeypatch.setattr(runtime,"_build_task_args",lambda *a:[])
    monkeypatch.setattr(runtime,"build_child_env",lambda *a,**k:{})
    monkeypatch.setattr(runtime,"_try_revalidate_existing_notice_receipt",lambda *a,**k:False)
    monkeypatch.setattr(runtime,"_task_timeout_minutes",lambda *a,**k:1)
    monkeypatch.setattr(runtime,"_terminate_process",lambda proc:None)
    monkeypatch.setattr(runtime,"scheduler_output_status",lambda *a,**k:None)
    monkeypatch.setattr(runtime,"validate_scheduler_task_result",lambda *a,**k:SchedulerValidationResult(checked=False,ok=False,message="MODEL"))
    calls=[]
    class Process:
        returncode=0
        def communicate(self,**kwargs):
            calls.append(kwargs)
            if timeout and len(calls)==1:
                raise runtime.subprocess.TimeoutExpired("MODEL",1)
            return "ORIGINAL STDOUT","ORIGINAL STDERR"
    def spawn(*a,**k):
        disconnect_begin(monkeypatch,case.engine)
        return Process()
    monkeypatch.setattr(runtime.subprocess,"Popen",spawn)
    runtime._run_task_impl(row,case.jobs,case.engine,history_run_uid=case.uid)
    intent=json.loads(runtime._terminal_journal().read(case.uid,"OBSERVED"))
    assert intent["outcome"]["status"]==("timeout" if timeout else "success")
    assert "ORIGINAL STDOUT" in intent["outcome"]["output"]
    assert "ORIGINAL STDERR" in intent["outcome"]["output"]
    assert rows(case)[0]["status"]==rows(case)[2]["last_run_status"]=="running"


@pytest.mark.parametrize("task_type", ["notice_eastmoney", "stock_finance"])
@pytest.mark.parametrize("configured", [180, 0, -5])
def test_resumable_linux_collector_always_has_a_positive_attempt_budget(
    monkeypatch, task_type, configured,
):
    monkeypatch.setattr(runtime, "DEFAULT_TASK_TIMEOUT_MINUTES", configured)
    assert runtime._task_timeout_minutes({"task_type": task_type}) == max(1, configured)


@pytest.mark.parametrize(("task_type", "termination"), [
    ("notice_eastmoney", "confirmed"),
    ("stock_finance", "confirmed"),
    ("analysis_fast", "confirmed"),
    ("analysis_fast", "inherited_pipes"),
    ("analysis_fast", "deferred_confirmation"),
])
def test_timeout_terminates_real_child_and_releases_only_its_exact_run(
    case, monkeypatch, task_type, termination,
):
    """Scale only the wait; exercise the real kill, lease and terminal writes."""
    import subprocess
    import threading
    from unittest.mock import MagicMock
    from server.common import scheduler_task_lease

    case.start(task_type=task_type)
    stage = rows(case)[1]
    other_uid = "d" * 32
    other = daily.start_daily_stage_attempt(
        case.engine, scheduler_run_uid=other_uid,
        stage_name="capital_flow_batch_fast", trade_date="2026-09-30",
        release_id="b" * 40, strategy_release_id="c" * 64,
        lease_owner=runtime._scheduler_instance_id, lease_seconds=90,
        preserve_session_status=True,
    )
    identity = dict(runtime._terminal_run_identities[case.uid])
    identity["host_name"] = runtime.gethostname()
    marker = scheduler_task_lease.encode(identity, case.now)
    with case.engine.begin() as conn:
        conn.execute(text("UPDATE st_scheduled_task_history SET host_name=:host,output=:output "
                          "WHERE run_uid=:uid"),
                     {"host": identity["host_name"], "output": marker, "uid": case.uid})
    runtime._terminal_run_identities[case.uid] = identity
    owner = scheduler_task_lease.TaskOwnerLease(
        case.engine, identity, marker, clock=lambda: case.now, on_lost=lambda: None,
    )
    unrelated_owner = MagicMock()
    monkeypatch.setattr(runtime, "_task_owner_leases", {case.uid: owner, other_uid: unrelated_owner})
    monkeypatch.setattr(runtime, "_running_history_uids", {127: case.uid, 999: other_uid})
    monkeypatch.setattr(runtime, "_running_task_ids", {127, 999})
    monkeypatch.setattr(runtime, "_scheduler_stopping", False)
    monkeypatch.setattr(runtime, "_windows_scheduler_lease", None)
    monkeypatch.setattr(runtime, "DEFAULT_TASK_TIMEOUT_MINUTES", 180)
    monkeypatch.setattr(runtime, "_task_lane_semaphore", lambda row: threading.Semaphore(1))
    monkeypatch.setattr(runtime, "_scheduler_build_commit_sha", lambda: "b" * 40)
    monkeypatch.setattr(runtime, "runtime_contract_build_sha", lambda **kw: "b" * 40)
    monkeypatch.setattr(runtime, "strategy_release_identity", lambda: "c" * 64)
    monkeypatch.setattr(runtime, "start_daily_stage_attempt", lambda *a, **kw: stage)
    monkeypatch.setattr(runtime, "_task_dispatch_date", lambda *a, **kw: "2026-09-30")
    monkeypatch.setattr(runtime, "_task_argument_row", lambda row, **kw: row)
    monkeypatch.setattr(runtime, "_bind_release_validation_target", lambda row, *a, **kw: row)
    monkeypatch.setattr(runtime, "_build_task_args", lambda *a: [])
    monkeypatch.setattr(runtime, "build_child_env", lambda *a, **kw: {"PROBIGA_JOB_LOG_ROOT": str(case.jobs)})
    monkeypatch.setattr(runtime, "_try_revalidate_existing_notice_receipt", lambda *a, **kw: False)
    monkeypatch.setattr(runtime, "_renew_daily_stage_lease_until_stopped", lambda **kw: kw["stop_event"].wait(2))
    validate = MagicMock(side_effect=AssertionError("a timed-out child cannot publish success"))
    monkeypatch.setattr(runtime, "validate_scheduler_task_result", validate)
    observe, observation_errors = runtime._terminal_observe, []

    def observe_terminal(*args, **kwargs):
        try:
            return observe(*args, **kwargs)
        except Exception as exc:
            observation_errors.append(repr(exc))
            raise

    monkeypatch.setattr(runtime, "_terminal_observe", observe_terminal)

    # Both real checkpoint formats survive the scheduler's terminal cleanup.
    if task_type == "notice_eastmoney":
        from biz.notice import sync_notice_em as collector
        from datetime import date
        checkpoint = collector._notice_incremental_shards(
            window_start=date(2026, 8, 16), window_end=date(2026, 10, 1),
            target_trade_date=date(2026, 9, 30),
        )
        saved = dict(rows=[], captured_at="2026-09-30T18:05:00", page_count=1, total_hits=0)
        checkpoint.save("000001", saved)
        checkpoint_path = checkpoint._path("000001")
    elif task_type == "analysis_fast":
        from tools.run_ai_recommendation_premarket import _write_analysis_progress

        diagnostic_root = case.jobs / "analysis-execution-diagnostics"
        monkeypatch.setenv("PROBIGA_ANALYSIS_DIAGNOSTICS_ROOT", str(diagnostic_root))
        checkpoint_path = diagnostic_root / f"{case.uid}.progress.json"
        _write_analysis_progress(case.uid, {"stage": "load_kline", "percent": 5, "trade_date": "2026-09-30"})
    else:
        from biz.stock_finance import sync_finance as collector
        checkpoint_path = case.jobs / "stock-finance-daily-v2.json"
        saved = dict(as_of="2026-09-30", input_root_sha256="f" * 64,
                     completed_codes=["000001"], unresolved_codes=["000002"])
        collector._write_checkpoint(checkpoint_path, saved)
    original_checkpoint = checkpoint_path.read_bytes()

    script = case.jobs / "blocked_collector.py"
    script.write_text("import time\ntime.sleep(20)\n", encoding="utf-8")
    monkeypatch.setattr(runtime, "resolve_scheduler_script", lambda *a: script)
    spawn = subprocess.Popen
    children, budgets = [], []
    formal = task_type == "analysis_fast"
    elapsed = 0
    if formal:
        wait = runtime._wait_for_formal_analysis_child
        monkeypatch.setattr(runtime, "_wait_for_formal_analysis_child",
                            lambda *args, **kwargs: wait(*args, **kwargs, clock=lambda: elapsed))
    if termination == "deferred_confirmation":
        monkeypatch.setattr(runtime, "_terminate_process_and_confirm", lambda *a, **kw: False)

    class ScaledDeadline:
        def __init__(self, proc):
            self.proc = proc

        def __getattr__(self, name):
            return getattr(self.proc, name)

        def communicate(self, timeout=None):
            nonlocal elapsed
            if not budgets:
                budgets.append(timeout)
                assert timeout == (15 if formal else 180 * 60)
                try:
                    return self.proc.communicate(timeout=0.05)
                finally:
                    elapsed = 30 * 60
            if termination == "inherited_pipes":
                assert timeout == 2 and self.proc.poll() is not None
                raise runtime.subprocess.TimeoutExpired(
                    "inherited pipe", timeout, output=b"ORIGINAL PARTIAL STDOUT", stderr=b"ORIGINAL PARTIAL STDERR",
                )
            return self.proc.communicate(timeout=5)

    def launch(*args, **kwargs):
        child = spawn(*args, **kwargs)
        children.append(child)
        return ScaledDeadline(child)

    monkeypatch.setattr(runtime.subprocess, "Popen", launch)
    row = dict(id=127, task_name=task_type, task_type=task_type,
               script_path="tools/blocked_collector.py", _history_started=True,
               _history_run_uid=case.uid)
    if formal:
        row["_scheduler_pipeline_phase"] = "INITIAL"
    try:
        runtime._run_task_async(row, case.jobs, case.engine)
        if termination == "deferred_confirmation":
            assert children[0].poll() is None
            assert case.uid in runtime._pending_terminal_writes and case.uid in runtime._terminal_worker_exited
            assert runtime._running_history_uids[case.task_id] == case.uid
            assert runtime._task_owner_leases[case.uid] is owner and owner.authorized()
            assert rows(case)[0]["status"] == "running" and rows(case)[1]["status"] == "RUNNING"
            monkeypatch.setattr(runtime, "_last_terminal_retry", 0.0)
            runtime._retry_pending_terminal_writes(case.engine)
            assert rows(case)[0]["status"] == "running"
            children[0].kill()
            children[0].wait(timeout=5)
            monkeypatch.setattr(runtime, "_last_terminal_retry", 0.0)
            runtime._retry_pending_terminal_writes(case.engine)
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=5)
        owner.stop()

    assert observation_errors == []
    history, finished_stage, task = rows(case)
    assert history["status"] == task["last_run_status"] == "timeout"
    assert history["run_uid"] == case.uid and finished_stage["status"] == "TIMEOUT"
    assert history["finished_at"] is not None and history["exit_code"] != 0
    assert children and all(child.poll() is not None for child in children)
    assert owner.stop_event.is_set() and not owner.thread.is_alive()
    assert case.uid not in runtime._task_owner_leases
    assert 127 not in runtime._running_task_ids and runtime._running_history_uids == {999: other_uid}
    assert runtime._task_owner_leases[other_uid] is unrelated_owner
    unrelated_owner.stop.assert_not_called()
    with case.engine.connect() as conn:
        assert conn.execute(text("SELECT status FROM st_daily_stage_attempt WHERE attempt_uid=:uid"),
                            {"uid": other["attempt_uid"]}).scalar_one() == "RUNNING"
    validate.assert_not_called()
    assert checkpoint_path.read_bytes() == original_checkpoint
    if task_type == "notice_eastmoney":
        # The next attempt uses the real source-snapshot reader, accepting an
        # older authoritative empty response without replacing its timestamp.
        restored, restored_rows, _ = collector._notice_source_snapshot(
            "000001", checkpoint.load("000001"), window_start=date(2026, 8, 16),
            window_end=date(2026, 10, 1), batch_id="e" * 64, finished_at=case.now,
        )
        assert restored.captured_at == datetime(2026, 9, 30, 18, 5) and restored_rows == []
    elif formal:
        assert "FORMAL_ANALYSIS_NO_PROGRESS: stage=load_kline done=0/0 budget_seconds=1800" in history["output"]
        if termination == "inherited_pipes":
            assert "ORIGINAL PARTIAL STDOUT" in history["output"]
            assert "ORIGINAL PARTIAL STDERR" in history["output"]
    else:
        assert collector._checkpoint_payload(checkpoint_path) == saved


@pytest.mark.parametrize("overall", [False, True], ids=["repeated_progress", "overall_deadline"])
def test_formal_analysis_progress_counts_real_steps_but_has_an_overall_deadline(
    tmp_path, monkeypatch, overall,
):
    from tools.run_ai_recommendation_premarket import _write_analysis_progress

    uid = "f" * 32
    target = "2026-09-30"
    monkeypatch.setenv("PROBIGA_ANALYSIS_DIAGNOSTICS_ROOT", str(tmp_path))
    path = tmp_path / f"{uid}.progress.json"
    elapsed = 0
    completed = 0
    _write_analysis_progress(uid, {"stage": "load_kline", "percent": 5, "trade_date": target})

    class StillRunning:
        def communicate(self, timeout):
            nonlocal elapsed, completed
            elapsed += timeout
            if elapsed in (900, 1770) or (overall and elapsed % 60 == 0):
                completed += 1
            if completed:
                # The writer replaces the file each time. Only advancing a
                # real chunk, even at the same percent, should reset the clock.
                _write_analysis_progress(uid, {
                    "stage": "load_kline_chunk", "percent": 5, "trade_date": target,
                    "kline_feature_chunk": completed, "kline_feature_chunk_count": 100,
                })
            raise runtime.subprocess.TimeoutExpired("analysis_fast", timeout)

    budget = 2000 if overall else 360 * 60
    with pytest.raises(runtime._FormalAnalysisProgressTimeout) as stopped:
        runtime._wait_for_formal_analysis_child(
            StillRunning(), progress_path=path, run_uid=uid, trade_date=target,
            timeout_seconds=budget, clock=lambda: elapsed,
        )
    assert elapsed == (2000 if overall else 1770 + 1800)
    assert stopped.value.audit_message.startswith(
        "FORMAL_ANALYSIS_OVERALL_DEADLINE:" if overall else "FORMAL_ANALYSIS_NO_PROGRESS:"
    )
    assert f"stage=load_kline_chunk done={completed}/100" in stopped.value.audit_message


def test_late_terminal_wall_clock_does_not_replace_original_claim_stamp(case,monkeypatch):
    case.start()
    monkeypatch.setattr(runtime,"_now_shanghai_naive",lambda:case.now+timedelta(seconds=10))
    finish(case)
    history,stage,task=rows(case)
    assert history["status"]=="success" and stage["status"]=="SUCCESS"
    assert runtime._coerce_datetime(history["run_at"])==case.now
    assert runtime._coerce_datetime(history["finished_at"])==case.now+timedelta(seconds=10)


def test_normal_long_validation_refresh_happens_after_original_durable(case,monkeypatch):
    case.start()
    late=case.now+timedelta(seconds=120)
    monkeypatch.setattr(runtime,"_now_shanghai_naive",lambda:late)
    monkeypatch.setattr(daily,"_control_now",lambda:late)
    original=runtime._refresh_daily_stage_lease_for_publication
    called=[]
    def refresh(*a,**k):
        assert runtime._terminal_journal().read(case.uid,"OBSERVED") is not None
        called.append(True)
        return original(*a,**k)
    monkeypatch.setattr(runtime,"_refresh_daily_stage_lease_for_publication",refresh)
    finish(case)
    assert called==[True]
    assert rows(case)[0]["status"]=="success" and rows(case)[1]["status"]=="SUCCESS"
    assert runtime._terminal_journal().read(case.uid,"FAILED_FINALIZATION") is None


@pytest.mark.parametrize("field,value",[
    ("id",99),("run_id","foreign"),("trade_date","2026-09-29"),
    ("release_id","d"*40),("strategy_release_id","d"*64),
    ("started_at","2026-10-09 07:00:00")])
def test_session_immutable_drift_never_commits_old_observation(case,monkeypatch,field,value):
    case.start()
    begin=disconnect_begin(monkeypatch,case.engine)
    finish(case)
    original=runtime._terminal_journal().read(case.uid,"OBSERVED")
    monkeypatch.setattr(case.engine,"begin",begin)
    with case.engine.begin() as conn:
        conn.execute(text(f"UPDATE {daily.SESSION_TABLE} SET {field}=:value"),{"value":value})
    finish(case)
    assert rows(case)[0]["status"]=="running" and rows(case)[1]["status"]=="RUNNING"
    assert runtime._terminal_journal().read(case.uid,"OBSERVED")==original
    assert runtime._terminal_journal().read(case.uid,"COMMITTED") is None


def test_session_mutable_progress_is_not_an_identity_drift(case,monkeypatch):
    case.start()
    begin=disconnect_begin(monkeypatch,case.engine)
    finish(case)
    monkeypatch.setattr(case.engine,"begin",begin)
    with case.engine.begin() as conn:
        conn.execute(text(f"UPDATE {daily.SESSION_TABLE} SET latest_generation=7,updated_at=:later"),{"later":case.now+timedelta(seconds=1)})
    finish(case)
    assert rows(case)[0]["status"]=="success"


def test_missing_original_history_never_creates_failed_finalization(case,monkeypatch):
    case.start()
    begin=disconnect_begin(monkeypatch,case.engine)
    finish(case)
    journal=runtime._terminal_journal()
    original=journal.read(case.uid,"OBSERVED")
    monkeypatch.setattr(case.engine,"begin",begin)
    with case.engine.begin() as conn:
        conn.execute(text("DELETE FROM st_scheduled_task_history WHERE run_uid=:uid"),{"uid":case.uid})
    finish(case)
    assert journal.read(case.uid,"OBSERVED")==original
    assert journal.read(case.uid,"REJECTED") is None
    assert journal.read(case.uid,"FAILED_FINALIZATION") is None
    assert case.uid in runtime._pending_terminal_writes


def test_unknown_activation_commit_reads_original_run_after_live_pool_changes(case,monkeypatch):
    case.start(task_type=sorted(runtime.ANALYSIS_POOL_PUBLISHER_TASK_TYPES)[0])
    with case.engine.begin() as conn:
        conn.execute(text("CREATE TABLE st_recommended_run_history "
                          "(run_uid TEXT PRIMARY KEY,publication_state TEXT,output_dataset_id TEXT)"))
        conn.execute(text("CREATE TABLE st_recommended_stocks (stock_code TEXT,run_uid TEXT,pool_state TEXT)"))
    activated=[]
    def activate(connection,*,run_uid,**kwargs):
        activated.append(run_uid)
        connection.execute(text("INSERT INTO st_recommended_run_history VALUES (:uid,'SUCCESS',:uid)"),{"uid":run_uid})
        connection.execute(text("INSERT INTO st_recommended_stocks VALUES ('MODEL',:uid,'ACTIVE')"),{"uid":run_uid})
        return {"schema":"MODEL-activation-receipt","run_uid":run_uid}
    monkeypatch.setattr(runtime,"_activate_analysis_strategy_pool",activate)
    begin=case.engine.begin
    @contextmanager
    def commit_then_disconnect():
        with begin() as conn:
            yield conn
        if rows(case)[0]["status"]!="running":
            raise OperationalError("COMMIT MODEL",{},ConnectionError("response lost"))
    monkeypatch.setattr(case.engine,"begin",commit_then_disconnect)
    finish(case)
    assert activated==[case.uid] and rows(case)[0]["status"]=="success"
    original_output=rows(case)[0]["output"]
    assert "MODEL-activation-receipt" in original_output
    assert case.uid in runtime._pending_terminal_writes
    monkeypatch.setattr(case.engine,"begin",begin)
    # A subsequent legal publisher can replace its date-scoped ACTIVE rows.
    with begin() as conn:
        conn.execute(text("DELETE FROM st_recommended_stocks"))
        conn.execute(text("INSERT INTO st_recommended_stocks VALUES ('LATER',:uid,'ACTIVE')"),{"uid":"d"*32})
    monkeypatch.setattr(runtime,"_activate_analysis_strategy_pool",lambda *a,**k:pytest.fail("repeated activation"))
    runtime._retry_pending_terminal_writes(case.engine)
    assert case.uid not in runtime._pending_terminal_writes
    assert runtime._terminal_journal().read(case.uid,"COMMITTED") is not None
    assert rows(case)[0]["output"]==original_output


def test_terminal_journal_prune_committed_only_deletes_expired_committed(tmp_path):
    import os
    from server.common.scheduler_terminal_journal import TerminalJournal

    journal = TerminalJournal(tmp_path)
    old_committed = "a" * 32
    fresh_committed = "b" * 32
    old_uncommitted = "c" * 32
    for uid in (old_committed, fresh_committed, old_uncommitted):
        journal.preserve(uid, "OBSERVED", {"uid": uid})
    journal.preserve(old_committed, "COMMITTED", {"uid": old_committed})
    journal.preserve(fresh_committed, "COMMITTED", {"uid": fresh_committed})

    now_ts = 1_800_000_000.0
    old_ts = now_ts - 10 * 86400.0
    fresh_ts = now_ts - 2 * 86400.0
    os.utime(tmp_path / "scheduler-terminal" / old_committed / "COMMITTED", (old_ts, old_ts))
    os.utime(tmp_path / "scheduler-terminal" / fresh_committed / "COMMITTED", (fresh_ts, fresh_ts))
    os.utime(tmp_path / "scheduler-terminal" / old_uncommitted / "OBSERVED", (old_ts, old_ts))

    removed = journal.prune_committed(max_age_days=7.0, max_delete=10, now=now_ts)
    assert removed == 1
    assert not (tmp_path / "scheduler-terminal" / old_committed).exists()
    assert (tmp_path / "scheduler-terminal" / fresh_committed).exists()
    assert (tmp_path / "scheduler-terminal" / old_uncommitted).exists()
