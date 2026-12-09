"""Real durable snapshots, failed captures and read-only HTTP consumers."""
from datetime import datetime, timedelta
import os

import pytest

from server.common import market_dashboard_store as store
from server.common.market_dashboard_worker import _publish_board

NOW = datetime(2026, 11, 23, 10, 30)
DAY = NOW.date().isoformat()
TOKEN = "test-owner"


@pytest.fixture
def snapshots(tmp_path, monkeypatch):
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path))
    original_clock = store.clock
    monkeypatch.setattr(store, "clock", lambda value=None: original_clock(value or NOW))
    store.initialize()
    with store.database(write=True) as db, db:
        db.execute("""INSERT INTO dashboard_owner (slot,token,pid,child_pid,lease_until,run_id,completed_units)
            VALUES (1,?,?,?,?,?,0)""", (TOKEN, os.getpid(), os.getpid(), store.iso(NOW+timedelta(seconds=30)), "run1"))
    return tmp_path


def board_value():
    return {"status": "available", "trade_date": DAY, "source": "sm_stock_current",
            "as_of": store.iso(NOW), "as_of_basis": "qmt_snapshot", "sample_size": 10,
            "market_overview": {"status": "available", "trade_date": DAY, "total_count": 10,
                "up_count": 6, "flat_count": 1, "down_count": 3, "is_realtime": True,
                "data_time": store.iso(NOW), "data_source": "sm_stock_current"},
            "rankings": {"gainers": [], "losers": [], "amount": [], "turnover": []},
            "indices": [{"index_code": "000001.SH", "trade_date": DAY, "price": 4000,
                         "as_of": store.iso(NOW), "source": "public.index"}]}


def test_liquidity_capture_persists_structured_failure_without_private_fields(snapshots, monkeypatch):
    import json
    from fastapi import HTTPException
    from server.api.routers import market_home
    from server.common import market_dashboard_worker as worker

    def unavailable(_day):
        raise HTTPException(status_code=503, detail={
            'error': 'intraday_liquidity_unavailable', 'stage': 'liquidity_snapshot',
            'type': 'RuntimeError', 'code': 'RuntimeError',
            'reason': 'liquidity_live: missing pages [17]; completed pages checkpointed',
            'password': 'must-not-publish', 'sql': 'must-not-publish'})

    monkeypatch.setattr(worker, '_target', lambda: (DAY, NOW, True, NOW+timedelta(days=1)))
    for name in ('build_market_board', 'build_sector_heatmap', 'read_live_turnover', 'capture_live_ladder'):
        monkeypatch.setattr(market_home, name, lambda *a, **kw: {})
    monkeypatch.setattr(market_home, 'read_live_indices', lambda *a, **kw: [])
    monkeypatch.setattr(market_home, '_breadth_history', lambda *a: [])
    monkeypatch.setattr(market_home, '_read_event_page', lambda *a: {'requested_date': DAY, 'events': []})
    monkeypatch.setattr(market_home, '_capture_liquidity', unavailable)
    worker.capture_once(TOKEN)
    error = store.read(DAY)[1]['liquidity']['error']
    detail = json.loads(error)
    assert detail['stage'] == 'liquidity_snapshot'
    assert detail['reason'].startswith('liquidity_live: missing pages [17]')
    assert 'must-not-publish' not in error


def test_failed_capture_retains_durable_data_identity_and_time(snapshots):
    store.start_component(DAY, "board", "run1", TOKEN)
    _publish_board(DAY, board_value(), TOKEN, closed=False)
    store.finish_component(DAY, "board", "run1", TOKEN, published=2)
    first = store.board(DAY)
    with store.database(write=True) as db, db:
        db.execute("UPDATE dashboard_owner SET run_id='run2'")
    store.start_component(DAY, "board", "run2", TOKEN)
    store.finish_component(DAY, "board", "run2", TOKEN, published=0, error="source_deadline_exceeded")
    retained = store.board(DAY)
    assert retained["version"] == first["version"]
    assert retained["as_of"] == first["as_of"] == store.iso(NOW)
    assert retained["sample_size"] == 10
    assert retained["observation"]["last_error"] == "source_deadline_exceeded"
    assert retained["source_errors"]["board"]["status"] == "FAILED"


def test_expired_source_is_reference_and_is_not_relabelled_realtime(snapshots):
    _publish_board(DAY, board_value(), TOKEN, closed=False)
    value = store.board(DAY, now=NOW+timedelta(seconds=61))
    assert value["status"] == "stale"
    assert value["observation"]["state"] == "expired"
    assert value["observation"]["age_seconds"] == 61
    assert value["market_overview"]["is_realtime"] is False
    assert value["market_overview"]["freshness_status"] == "stale"
    assert value["sample_size"] == 10
    assert value["as_of"] == store.iso(NOW)


def test_liquidity_observation_keeps_source_range_and_original_capture_on_republication(snapshots, monkeypatch):
    source = store.iso(NOW-timedelta(seconds=59))
    payload = {"trade_date": DAY, "as_of": source, "captured_at": store.iso(NOW),
               "source_time_min": source, "source_time_max": store.iso(NOW), "turnover_median_pct": 2.5}
    store.publish(DAY, "liquidity", payload, source_at=source, basis="observation", token=TOKEN)
    first = store.component(DAY, "liquidity", now=NOW+timedelta(seconds=19))
    assert first["observation"]["state"] == "fresh"
    assert first["observation"]["age_seconds"] == 19
    assert first["observation"]["source_at"] == source == first["as_of"]
    assert first["observation"]["observation_at"] == payload["captured_at"]
    with store.database(write=True) as db, db:
        db.execute("UPDATE dashboard_owner SET lease_until=?", (store.iso(NOW+timedelta(seconds=120)),))
    original_clock = store.clock
    monkeypatch.setattr(store, "clock", lambda value=None: original_clock(value or NOW+timedelta(seconds=31)))
    store.publish(DAY, "liquidity", payload, source_at=source, basis="observation", token=TOKEN)
    later = store.component(DAY, "liquidity", now=NOW+timedelta(seconds=61))
    assert later["version"] == first["version"]
    assert later["observation"]["received_at"] == store.iso(NOW+timedelta(seconds=31))
    assert later["observation"]["state"] == "expired"
    assert later["observation"]["age_seconds"] == 61


def test_market_observation_order_uses_capture_not_oldest_constituent(snapshots):
    source = store.iso(NOW-timedelta(seconds=20))
    payload = {"trade_date": DAY, "captured_at": store.iso(NOW-timedelta(seconds=10))}
    store.publish(DAY, "liquidity", payload, source_at=source, basis="observation", token=TOKEN)
    newer = {**payload, "captured_at": store.iso(NOW)}
    store.publish(DAY, "liquidity", newer, source_at=store.iso(NOW-timedelta(seconds=59)), basis="observation", token=TOKEN)
    with pytest.raises(ValueError, match="capture observation moved backwards"):
        store.publish(DAY, "liquidity", payload, source_at=source, basis="observation", token=TOKEN)
    with pytest.raises(ValueError, match="capture time differs"):
        store.publish(DAY, "liquidity", {**payload, "captured_at": store.iso(NOW+timedelta(seconds=1))},
                      source_at=source, basis="observation", token=TOKEN)


def test_missing_ladder_does_not_prevent_new_quote_publication(snapshots):
    _publish_board(DAY, board_value(), TOKEN, closed=False)
    next_value = board_value()
    next_value["market_overview"]["up_count"] = 7
    next_value["market_overview"]["down_count"] = 2
    _publish_board(DAY, next_value, TOKEN, closed=False)
    result = store.board(DAY)
    assert result["market_overview"]["up_count"] == 7
    assert result["indices"][0]["price"] == 4000
    assert "limit_ladder" in result["unavailable_fields"]


def test_missing_amount_remains_explicit_in_published_quote(snapshots):
    value = board_value()
    value["unavailable_fields"] = ["rankings.amount", "indices", "limit_ladder"]
    value["market_overview"]["total_amount"] = None
    _publish_board(DAY, value, TOKEN, closed=False)
    result = store.board(DAY)
    assert "rankings.amount" in result["unavailable_fields"]
    assert result["market_overview"]["total_amount"] is None


def test_digest_corruption_and_expired_ownership_fail_closed(snapshots):
    _publish_board(DAY, board_value(), TOKEN, closed=False)
    with store.database(write=True) as db, db:
        db.execute("UPDATE dashboard_observation SET payload='{}' WHERE component='quotes'")
    with pytest.raises(ValueError, match="digest"):
        store.board(DAY)
    with store.database(write=True) as db, db:
        db.execute("UPDATE dashboard_owner SET lease_until=?", (store.iso(NOW-timedelta(seconds=1)),))
    with pytest.raises(RuntimeError, match="lease"):
        _publish_board(DAY, board_value(), TOKEN, closed=False)


def test_current_http_routes_read_only_published_snapshots(snapshots, monkeypatch):
    from server.api.routers import market_home
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW.replace(tzinfo=tz)
    monkeypatch.setattr(market_home, "datetime", Clock)
    def forbidden(*args, **kwargs):
        raise AssertionError("HTTP read triggered source acquisition or SQL")
    for name in ("get_engine", "get_current_engine", "get_kline_engine", "read_live_indices",
                 "read_live_turnover", "read_live_liquidity", "build_market_board", "build_sector_heatmap", "_read_event_page"):
        monkeypatch.setattr(market_home, name, forbidden)
    _publish_board(DAY, board_value(), TOKEN, closed=False)
    for kind in ("concept", "industry"):
        for mode in ("change", "net_inflow", "five_day_return"):
            store.publish(DAY, f"heat:{kind}:{mode}", {"status": "available", "rows": []},
                          source_at=store.iso(NOW), basis="source", token=TOKEN)
    store.publish(DAY, "events", {"requested_date": DAY, "events": [], "next_cursor": None},
                  source_at=None, basis="received", token=TOKEN)
    store.publish(DAY, "liquidity", {"status": "available", "trade_date": DAY, "turnover_median_pct": 2},
                  source_at=store.iso(NOW), basis="source", token=TOKEN)
    path = store._path()
    before = path.read_bytes()
    assert market_home.market_board(DAY)["sample_size"] == 10
    assert market_home.sector_heatmap(DAY)["concept"]["change"]["status"] == "available"
    assert market_home.market_liquidity(DAY)["turnover_median_pct"] == 2
    assert market_home.monitor_events(DAY, before=None)["events"] == []
    assert path.read_bytes() == before


def test_receipt_time_is_explicit_when_vendor_source_time_is_unknown(snapshots):
    store.publish(DAY, "ladder", {"trade_date": DAY, "limit_up_count": 0},
                  source_at=None, basis="received", token=TOKEN)
    _, meta = store.read(DAY)[0]["ladder"]
    assert meta["source_at"] is None
    assert meta["age_basis"] == "received"
    assert meta["received_at"] == store.iso(NOW)


def test_quotes_publish_before_slow_independent_index_capture(snapshots, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from server.api.routers import market_home
    from server.common import market_dashboard_worker as worker
    held, release = Event(), Event()
    def indices(*args, **kwargs):
        held.set()
        assert release.wait(3), "index test deadline"
        return []
    monkeypatch.setattr(worker, "_target", lambda: (DAY, NOW, True, NOW+timedelta(days=1)))
    monkeypatch.setattr(market_home, "_live_quotes", lambda *a: ([], None))
    monkeypatch.setattr(market_home, "build_market_board", lambda *a, **kw: board_value())
    monkeypatch.setattr(market_home, "read_live_indices", indices)
    monkeypatch.setattr(market_home, "read_live_turnover", lambda *a, **kw: None)
    monkeypatch.setattr(market_home, "capture_live_ladder", lambda *a, **kw: None)
    monkeypatch.setattr(market_home, "build_sector_heatmap", lambda *a, **kw: {})
    monkeypatch.setattr(market_home, "_capture_liquidity", lambda *a: {})
    monkeypatch.setattr(market_home, "_breadth_history", lambda *a: [])
    monkeypatch.setattr(market_home, "_read_event_page", lambda *a: {"requested_date": DAY, "events": []})
    from time import monotonic, sleep
    with ThreadPoolExecutor(max_workers=1) as pool:
        running = pool.submit(worker.capture_once, TOKEN)
        try:
            assert held.wait(1)
            deadline = monotonic()+2
            while not store.read(DAY)[0].get("quotes") and monotonic() < deadline:
                sleep(.01)
            assert store.board(DAY)["sample_size"] == 10
            assert not running.done(), "slow domain did not remain isolated"
        finally:
            release.set()
        running.result(timeout=3)
    assert store.runtime()["completed_units"] == store.runtime()["total_units"] == 8


def test_wrong_payload_date_and_future_time_are_rejected(snapshots):
    with pytest.raises(ValueError, match="session"):
        store.publish(DAY, "events", {"requested_date": "2026-11-20"}, source_at=None, basis="received", token=TOKEN)
    with pytest.raises(ValueError, match="future"):
        store.publish(DAY, "quotes", {}, source_at=store.iso(NOW+timedelta(seconds=1)), basis="source", token=TOKEN)


def test_lunch_reuses_morning_observation_and_expires_after_reopen(snapshots):
    store.publish(DAY, "events", {"events": []}, source_at=None, basis="received", token=TOKEN)
    with store.database(write=True) as db, db:
        db.execute("UPDATE dashboard_observation SET captured_at=?", (DAY+"T11:30:00+08:00",))
    assert store.component(DAY, "events", now=NOW.replace(hour=12))["observation"]["state"] == "paused"
    assert store.component(DAY, "events", now=NOW.replace(hour=13))["observation"]["state"] == "expired"


def test_websocket_real_handshake_readback_reconnect_and_origin(snapshots, monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from starlette.websockets import WebSocketDisconnect
    from server.api import market_dashboard_stream as stream
    monkeypatch.setattr(stream, "hub", stream.SnapshotHub(interval=.01, heartbeat=.02))
    monkeypatch.setattr(stream, "validate_admin_request", lambda request: None)
    _publish_board(DAY, board_value(), TOKEN, closed=False)
    app = FastAPI()
    app.include_router(stream.router, prefix="/api")
    with TestClient(app) as client:
        with client.websocket_connect("/api/monitor/stream?date="+DAY) as socket:
            message = socket.receive_json()
            assert message["initial"] is True
            assert message["components"]["snapshot"]["sample_size"] == 10
            version = message["components"]["snapshot"]["version"]
            assert socket.receive_json()["type"] == "heartbeat"
        with client.websocket_connect("/api/monitor/stream?date="+DAY) as socket:
            assert socket.receive_json()["components"]["snapshot"]["version"] == version
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/api/monitor/stream?date="+DAY, headers={"origin": "https://untrusted.example"}):
                pass


def test_bounded_stream_queue_merges_unread_components():
    import asyncio
    from server.api.market_dashboard_stream import SnapshotHub
    queue = asyncio.Queue(maxsize=1)
    SnapshotHub.offer(queue, {"components": {"snapshot": {"version": "a"}}})
    SnapshotHub.offer(queue, {"components": {"heatmap": {"version": "b"}}})
    SnapshotHub.offer(queue, {"components": {"snapshot": {"version": "c"}}})
    assert queue.qsize() == 1
    assert queue.get_nowait()["components"] == {"snapshot": {"version": "c"}, "heatmap": {"version": "b"}}


def test_snapshot_hub_single_flights_slow_bundle_across_timeouts(monkeypatch):
    import asyncio
    import threading
    from server.api import market_dashboard_stream as stream

    started = threading.Event()
    release = threading.Event()
    calls = 0
    in_flight = 0
    max_concurrent = 0

    def slow_bundle(day):
        nonlocal calls, in_flight, max_concurrent
        calls += 1
        in_flight += 1
        max_concurrent = max(max_concurrent, in_flight)
        try:
            started.set()
            assert release.wait(5), "slow bundle release deadline"
            return {"snapshot": None, "heatmap": None, "liquidity": None, "events": None}, {"state": "COMPLETE"}
        finally:
            in_flight -= 1

    monkeypatch.setattr(stream, "bundle", slow_bundle)
    real_wait_for = asyncio.wait_for
    monkeypatch.setattr(stream.asyncio, "wait_for", lambda aw, timeout=5: real_wait_for(aw, timeout=0.02))

    async def exercise():
        hub = stream.SnapshotHub(interval=0.01, heartbeat=10)
        queue = hub.subscribe(DAY)
        try:
            err1 = await real_wait_for(queue.get(), timeout=1.0)
            err2 = await real_wait_for(queue.get(), timeout=1.0)
            assert err1["error"] == "TimeoutError"
            assert err2["error"] == "TimeoutError"
            assert started.is_set()
            assert calls == 1
            release.set()
            msg = await real_wait_for(queue.get(), timeout=1.0)
            assert msg["type"] == "update"
            assert max_concurrent == 1
        finally:
            release.set()
            await hub.unsubscribe(DAY, queue)
            await hub.stop()

    asyncio.run(exercise())


def test_external_observation_publishes_its_own_receipt_without_main_calendar(snapshots, monkeypatch):
    from types import SimpleNamespace
    from server.common import market_dashboard_worker as worker
    from tools import env_config, refresh_external_market_context as capture
    monkeypatch.setattr(env_config, "load_project_env", lambda: None)
    monkeypatch.setattr(env_config, "create_tool_engine", lambda **kw: SimpleNamespace(dispose=lambda: None))
    def forbidden():
        raise AssertionError("external capture waited for the A-share calendar")
    monkeypatch.setattr(worker, "_target", forbidden)
    monkeypatch.setattr(capture, "capture_current_observation", lambda engine: {
        "context_date": DAY, "snapshot_id": "verified-external-batch", "available_count": 41,
        "expected_count": 41, "status": "COMPLETE", "persisted_sha256": "a"*64})
    worker.capture_external(TOKEN)
    worker._terminal(TOKEN)
    assert store.runtime()["total_units"] == store.runtime()["completed_units"] == 1
    assert store.runtime()["state"] == "COMPLETE"
    assert store.component(DAY, "external")["snapshot_id"] == "verified-external-batch"
    assert store.runtime()["current_units"][0]["published"] == 41


def test_supervisor_control_recovers_real_sqlite_lock_without_restarting_owner(snapshots):
    import sqlite3
    import threading
    from server.common import market_dashboard_worker as worker
    path = store._path()
    locked = threading.Event()
    release = threading.Event()
    def hold():
        with sqlite3.connect(path) as db:
            db.execute('BEGIN IMMEDIATE')
            locked.set()
            assert release.wait(5), 'SQLite contention release deadline'
    thread = threading.Thread(target=hold)
    thread.start()
    assert locked.wait(1)
    attempts = []
    def renew_same_owner():
        attempts.append(TOKEN)
        try:
            worker.renew(TOKEN)
        except sqlite3.OperationalError:
            release.set()
            raise
    try:
        worker._retry_control(renew_same_owner)
    finally:
        release.set()
        thread.join(timeout=1)
    assert attempts == [TOKEN, TOKEN]
    with store.database() as db:
        owner = db.execute('SELECT token,pid,renewed_at FROM dashboard_owner').fetchone()
        assert tuple(owner) == (TOKEN, os.getpid(), store.iso(NOW))


def test_supervisor_real_sqlite_lock_has_bounded_exhaustion(tmp_path):
    import sqlite3
    from time import monotonic
    from server.common import market_dashboard_worker as worker
    path = tmp_path / 'persistent-lock.sqlite3'
    owner = sqlite3.connect(path)
    owner.execute('CREATE TABLE value (n INTEGER)')
    owner.commit()
    owner.execute('BEGIN IMMEDIATE')
    attempts = []
    def blocked():
        attempts.append(TOKEN)
        with sqlite3.connect(path, timeout=.02) as db:
            db.execute('INSERT INTO value VALUES (1)')
    started = monotonic()
    try:
        with pytest.raises(sqlite3.OperationalError):
            worker._retry_control(blocked)
    finally:
        owner.close()
    assert len(attempts) == 3
    assert monotonic()-started < 5


def test_supervisor_failure_is_durable_and_recovers_only_after_successful_cycle(snapshots):
    import json
    from server.common import market_dashboard_worker as worker
    store.start_component(DAY, 'quotes', 'run1', TOKEN)
    store.finish_component(DAY, 'quotes', 'run1', TOKEN, published=1)
    with store.database(write=True) as db, db:
        db.execute('UPDATE dashboard_owner SET total_units=1')
    reason = worker._control_error('renew', OSError(5, 'private SQL/password must not be copied'))
    worker._record_supervisor_failure(TOKEN, reason)
    runtime = store.runtime()
    assert runtime['total_units'] == runtime['completed_units'] == 2
    assert store.read(DAY)[1]['quotes']['status'] == 'COMPLETE'
    failure = store.read(DAY)[1]['supervisor']
    assert json.loads(failure['error']) == {'stage': 'renew', 'type': 'OSError', 'errno': 5}
    assert 'private' not in failure['error']
    with store.database(write=True) as db, db:
        db.execute("UPDATE dashboard_owner SET run_id='run2',total_units=1,completed_units=0")
    store.start_component(DAY, 'quotes', 'run2', TOKEN)
    assert store.read(DAY)[1]['supervisor']['status'] == 'FAILED'
    assert all(unit['component'] != 'supervisor' for unit in store.runtime()['current_units'])
    store.finish_component(DAY, 'quotes', 'run2', TOKEN, published=1)
    worker._terminal(TOKEN)
    recovered = store.read(DAY)[1]['supervisor']
    assert recovered['status'] == 'COMPLETE'
    assert json.loads(recovered['error'])['recovered_by_run_id'] == 'run2'


def test_terminate_reaps_real_child_that_exits_between_poll_and_group_lookup(monkeypatch):
    import errno
    import subprocess
    import sys
    from server.common import market_dashboard_worker as worker
    child = subprocess.Popen([sys.executable, '-c', 'pass'], start_new_session=True)
    class ExitedBetweenChecks:
        pid = child.pid
        def poll(self):
            child.wait(timeout=3)
            return None
        def wait(self, timeout):
            return child.wait(timeout=timeout)
    monkeypatch.setattr(worker.os, 'getpgid', lambda pid: (_ for _ in ()).throw(
        ProcessLookupError(errno.ESRCH, 'child already exited')), raising=False)
    # The process/wait is real; Windows cannot exercise POSIX process groups.
    monkeypatch.setattr(worker.os, 'name', 'posix')
    worker._terminate(ExitedBetweenChecks())
    assert child.returncode == 0


@pytest.mark.skipif(os.name != 'posix', reason='requires actual POSIX process groups')
def test_terminate_handles_actual_posix_exit_race():
    import subprocess
    import sys
    from server.common import market_dashboard_worker as worker
    child = subprocess.Popen([sys.executable, '-c', 'pass'], start_new_session=True)
    class ExitedBetweenChecks:
        pid = child.pid
        def poll(self):
            child.wait(timeout=3)
            return None
        def wait(self, timeout):
            return child.wait(timeout=timeout)
    # A reaped real PID makes getpgid raise ESRCH on Linux without mocking it.
    worker._terminate(ExitedBetweenChecks())
    assert child.returncode == 0


def test_supervisor_keeps_unproven_child_running_and_does_not_recover_on_failed_cycle(snapshots):
    from server.common import market_dashboard_worker as worker
    store.start_component(DAY, 'quotes', 'run1', TOKEN)
    with store.database(write=True) as db, db:
        db.execute('UPDATE dashboard_owner SET total_units=1')
    worker._record_supervisor_failure(TOKEN, worker._control_error('terminate', TimeoutError()), child_terminal=False)
    assert store.read(DAY)[1]['quotes']['status'] == 'RUNNING'
    assert store.runtime()['completed_units'] == 1
    assert store.runtime()['total_units'] == 2
    with store.database(write=True) as db, db:
        db.execute("UPDATE dashboard_owner SET run_id='run2',total_units=1,completed_units=0")
    store.start_component(DAY, 'quotes', 'run2', TOKEN)
    store.finish_component(DAY, 'quotes', 'run2', TOKEN, published=0, error='source_failure')
    worker._terminal(TOKEN)
    assert store.read(DAY)[1]['supervisor']['status'] == 'FAILED'


def test_successful_cycle_does_not_clear_prior_day_or_clear_without_target_evidence(snapshots):
    from server.common import market_dashboard_worker as worker
    store.start_component(DAY, 'quotes', 'run1', TOKEN)
    worker._record_supervisor_failure(TOKEN, worker._control_error('renew', OSError(5, 'unavailable')))
    next_day = (NOW+timedelta(days=1)).date().isoformat()
    with store.database(write=True) as db, db:
        db.execute("UPDATE dashboard_owner SET run_id='run2',total_units=0,completed_units=0")
    worker._terminal(TOKEN)
    assert store.read(DAY)[1]['supervisor']['status'] == 'FAILED'
    worker.renew(TOKEN, child_pid=os.getpid())
    with store.database(write=True) as db, db:
        db.execute('UPDATE dashboard_owner SET total_units=1')
    store.start_component(next_day, 'quotes', 'run2', TOKEN)
    store.finish_component(next_day, 'quotes', 'run2', TOKEN, published=1)
    worker._terminal(TOKEN)
    assert store.runtime()['state'] == 'COMPLETE'
    assert store.read(DAY)[1]['supervisor']['status'] == 'FAILED'


def test_stream_bundle_enriches_stored_ladder_members_and_heatmap_series(snapshots, monkeypatch):
    from server.api import market_dashboard_stream as stream
    from server.api.routers import market_home
    value = board_value()
    value['limit_ladder'] = {'trade_date': DAY, 'limit_up_count': 1, 'max_streak': 2, 'rows': [{'streak': 2, 'count': 1, 'stocks': ['样本甲']}]}
    _publish_board(DAY, value, TOKEN, closed=False)
    store.publish(DAY, 'heat:concept:change', {'status': 'available', 'rows': [{'code': 'BK0477', 'name': '酿酒概念', 'value': 1.2}]},
                  source_at=store.iso(NOW), basis='source', token=TOKEN)
    monkeypatch.setattr(market_home, '_attach_limit_ladder_members', lambda sel, lad, now: lad.update({'streak_members': {'2': [{'stock_code': '000001', 'short_name': '样本甲'}]}}))
    monkeypatch.setattr(market_home, '_backfill_stored_heatmap_series', lambda hm, sel, now: hm['concept']['change']['rows'][0].update({'series': [0.0, 1.2], 'series_label': '近 5 个交易日'}))
    data, _ = stream.bundle(DAY)
    assert data['snapshot']['limit_ladder']['streak_members'] == {'2': [{'stock_code': '000001', 'short_name': '样本甲'}]}
    assert data['heatmap']['concept']['change']['rows'][0]['series'] == [0.0, 1.2]
    assert 'portfolio_alerts' not in data


def test_stream_bundle_includes_fresh_fast_portfolio_alerts_and_skips_stale(snapshots):
    from datetime import timedelta
    from server.api import market_dashboard_stream as stream
    from server.common import holding_fast_monitor as fast_mon

    fast_mon.reset_fast_monitor_memory()
    try:
        fast_mon._LATEST_SNAPSHOT = {
            "trade_date": DAY,
            "captured_at": NOW.replace(tzinfo=None),
            "quotes": {},
            "bars": {},
            "component": {
                "requested_date": DAY,
                "trade_date": DAY,
                "version": "fast-v1",
                "observation": {"source_at": store.iso(NOW), "state": "fresh", "cycle_seconds": 10},
                "portfolio": {"holdingCount": 1, "data": [], "risks": []},
            },
        }
        data, _ = stream.bundle(DAY)
        assert data["portfolio_alerts"]["version"] == "fast-v1"

        orig_clock = store.clock
        store.clock = lambda value=None: orig_clock(value or (NOW + timedelta(seconds=31)))
        stale_data, _ = stream.bundle(DAY)
        assert "portfolio_alerts" not in stale_data
    finally:
        fast_mon.reset_fast_monitor_memory()


def test_initialize_enables_wal_and_supervise_recovers_after_transient_error(snapshots, monkeypatch):
    import sqlite3
    import sys
    import types
    from server.common import market_dashboard_worker as worker

    with store.database() as db:
        mode = db.execute("PRAGMA journal_mode").fetchone()[0]
    assert str(mode).lower() == "wal"

    with store.database(write=True) as db, db:
        db.execute("DELETE FROM dashboard_owner")

    wait_calls = {"count": 0}

    def _bounded_wait(_sec=0):
        wait_calls["count"] += 1
        assert wait_calls["count"] <= 25, "supervise test loop exceeded bounded iterations"
        return worker._stop._stopped

    fake_fcntl = types.SimpleNamespace(LOCK_EX=2, LOCK_NB=4, flock=lambda _fd, _flags: None)
    monkeypatch.setitem(sys.modules, "fcntl", fake_fcntl)
    monkeypatch.setattr(worker, "_stop", types.SimpleNamespace(
        _stopped=False,
        is_set=lambda: worker._stop._stopped,
        set=lambda: setattr(worker._stop, "_stopped", True),
        clear=lambda: setattr(worker._stop, "_stopped", False),
        wait=_bounded_wait,
    ))
    monkeypatch.setattr(worker, "O_NOFOLLOW", 0, raising=False)

    # Allow os.O_NOFOLLOW fallback on Windows if referenced inside _supervise_once
    if not hasattr(worker.os, "O_NOFOLLOW"):
        monkeypatch.setattr(worker.os, "O_NOFOLLOW", 0, raising=False)

    class _FakeChild:
        def __init__(self, rc=0):
            self.pid = os.getpid()
            self._rc = rc

        def poll(self):
            return self._rc

        def wait(self, timeout=3):
            return self._rc

    sessions = {"count": 0}
    real_renew = worker.renew

    def flaky_renew(token, *, child_pid=None):
        if child_pid is not None and sessions["count"] == 1:
            raise sqlite3.OperationalError("database is locked")
        return real_renew(token, child_pid=child_pid)

    def fake_popen(*_args, **_kwargs):
        sessions["count"] += 1
        return _FakeChild(0)

    def fake_terminal(token, reason=None):
        if sessions["count"] >= 2:
            worker._stop.set()
        return

    monkeypatch.setattr(worker, "renew", flaky_renew)
    monkeypatch.setattr(worker.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(worker, "_terminal", fake_terminal)
    monkeypatch.setattr(worker, "monotonic", lambda: 0.0)

    # Simulate cycle=2 finishing cleanly without running full capture subprocess
    worker._supervise()
    assert sessions["count"] >= 2

    # External supervisor must keep retrying across > 3 exits until stopped.
    ext_runs = {"count": 0}

    def fake_ext_popen(*_a, **_kw):
        ext_runs["count"] += 1
        if ext_runs["count"] >= 4:
            worker._stop.set()
        return _FakeChild(1)

    worker._stop.clear()
    monkeypatch.setattr(worker.subprocess, "Popen", fake_ext_popen)
    monkeypatch.setattr(worker, "os", worker.os)
    monkeypatch.setattr("server.common.trading_day_store.journal_runtime_root", lambda: snapshots)
    if os.name == "posix":
        snapshots.chmod(0o700)
        (snapshots / "external-market").mkdir(exist_ok=True)
        (snapshots / "external-market").chmod(0o700)
        worker._supervise_external_process()
        assert ext_runs["count"] >= 4
