"""Ordinary post-close dependency recovery must pass both dispatch gates."""

from datetime import datetime, timedelta
import json

import pytest

from server.api import scheduler_runtime as runtime
from server.common.qmt_attestation_contract import canonical_digest
from server.common.qmt_datadir_result import build_unavailable_result
from tools.qmt_host_ownership_contract import QMT_STOCK_DAILY_CANONICAL_TASK


def _stages(*, task_type, status, target, upstream_finished, downstream_started):
    receipt = json.dumps({"target_trade_date": target})
    upstream = {
        "task_type": "qmt_stock_daily_canonical",
        "enabled": 1,
        "last_triggered_at": upstream_finished - timedelta(minutes=10),
        "last_run_at": upstream_finished - timedelta(minutes=10),
        "last_run_duration": 600,
        "last_run_status": "success",
        "last_run_output": receipt,
    }
    downstream = {
        "task_type": task_type,
        "cron_time": "15:20" if task_type == "capital_flow_batch_fast" else "15:50",
        "enabled": 1,
        "_scheduler_target_available": True,
        "_scheduler_target_trade_date": target,
        "last_triggered_at": downstream_started,
        "last_run_at": downstream_started,
        "last_run_duration": 60,
        "last_run_status": status,
        "last_run_output": receipt,
    }
    return upstream, downstream


def _dispatch_gates(row, *, now):
    # A long-lived daemon cannot use the restart grace period to hide an
    # inconsistent critical-cron decision.
    return (
        runtime._cron_due(row, now=now),
        runtime._overdue_cron_allowed(
            row,
            now=now,
            cron_time=row["cron_time"],
            startup_time=datetime(2026, 9, 20, 8),
        ),
    )


@pytest.mark.parametrize("task_type", ["capital_flow_batch_fast", "target_turnover_snapshot"])
@pytest.mark.parametrize("status", ["success", "blocked", "failed", "timeout", "stopped"])
@pytest.mark.parametrize("now", [datetime(2026, 9, 21, 18), datetime(2026, 9, 22, 0, 5)])
def test_new_exact_target_input_wakes_a_completed_ordinary_attempt(task_type, status, now):
    upstream, downstream = _stages(
        task_type=task_type,
        status=status,
        target="2026-09-21",
        upstream_finished=now - timedelta(minutes=1),
        downstream_started=now - timedelta(minutes=3),
    )

    runtime._attach_daily_dependency_recovery([upstream, downstream], now=now)

    assert downstream["_dependency_recovery_due"] is True
    assert _dispatch_gates(downstream, now=now) == (True, True)


@pytest.mark.parametrize("status", ["success", "blocked"])
def test_same_input_does_not_reopen_a_terminal_attempt(status):
    now = datetime(2026, 9, 21, 18)
    upstream, downstream = _stages(
        task_type="capital_flow_batch_fast",
        status=status,
        target="2026-09-21",
        upstream_finished=now - timedelta(minutes=30),
        downstream_started=now - timedelta(minutes=20),
    )

    runtime._attach_daily_dependency_recovery([upstream, downstream], now=now)

    assert _dispatch_gates(downstream, now=now) == (False, False)


@pytest.mark.parametrize("status", ["failed", "timeout", "stopped"])
def test_current_input_retry_waits_from_completion_not_start(status, monkeypatch):
    monkeypatch.setattr(runtime, "CRON_RETRY_INTERVAL_MINUTES", 15)
    started = datetime(2026, 9, 21, 17)
    upstream, downstream = _stages(
        task_type="capital_flow_batch_fast",
        status=status,
        target="2026-09-21",
        upstream_finished=started - timedelta(minutes=1),
        downstream_started=started,
    )
    downstream["last_run_duration"] = 20 * 60
    before_retry = started + timedelta(minutes=34, seconds=59)

    runtime._attach_daily_dependency_recovery([upstream, downstream], now=before_retry)

    assert downstream["_dependency_recovery_due"] is True
    assert _dispatch_gates(downstream, now=before_retry) == (False, False)
    assert _dispatch_gates(
        downstream, now=started + timedelta(minutes=35)
    ) == (True, True)


@pytest.mark.parametrize("upstream_patch", [
    {"last_run_status": "failed"},
    {"last_run_output": json.dumps({"target_trade_date": "2026-09-18"})},
    {"_qmt_daily_truth_ready": False},
    {"enabled": 0},
])
def test_unready_or_wrong_target_input_does_not_reopen_success(upstream_patch):
    now = datetime(2026, 9, 21, 18)
    upstream, downstream = _stages(
        task_type="capital_flow_batch_fast",
        status="success",
        target="2026-09-21",
        upstream_finished=now - timedelta(minutes=1),
        downstream_started=now - timedelta(minutes=3),
    )
    upstream.update(upstream_patch)

    runtime._attach_daily_dependency_recovery([upstream, downstream], now=now)

    assert downstream.get("_dependency_recovery_due") is not True
    assert _dispatch_gates(downstream, now=now) == (False, False)


def _partial_daily_attempt(target="2026-11-27"):
    payload = build_unavailable_result(dataset="stock_daily", sessions=[target], build_sha="3"*40,
                                       reason=f"QMT_DAILY_COVERAGE_INCOMPLETE target={target} unresolved=2")
    payload["session_results"] = [{
        "session": target, "status": "BLOCKED", "run_id": "qdd_20261127234017_b9c89d5a",
        "verified_code_count": 5580,
        "unresolved_codes": dict.fromkeys(("301661", "600381"), "OFFICIAL_LISTING_EVIDENCE_FAILED: stage=worker"),
    }]
    return payload


def _daily_row(monkeypatch, now, payload, *, finished, target="2026-11-27", corrupt=False, enabled=1):
    payload.pop("receipt_id", None)
    payload["receipt_id"] = "a"*64 if corrupt else canonical_digest(payload)
    out = json.dumps(payload)
    row = {**QMT_STOCK_DAILY_CANONICAL_TASK, "enabled": enabled, "last_run_status": "blocked",
           "last_triggered_at": finished - timedelta(seconds=52), "last_run_at": finished - timedelta(seconds=52),
           "last_run_duration": 52, "last_run_output": out + "\n---MACHINE-RECEIPTS---\n" + out}
    monkeypatch.setattr(runtime, "authoritative_closed_trade_date", lambda *a, **kw: target)
    runtime._attach_daily_recovery_targets(None, [row], now=now)
    return row


@pytest.mark.parametrize(("finished", "now", "expected"), [
    ("2026-11-27 16:10:09", "2026-11-27 16:25:08", False),
    ("2026-11-27 16:10:09", "2026-11-27 16:25:09", True),
    ("2026-11-27 23:55:00", "2026-11-28 00:08:00", False),
    ("2026-11-27 23:40:56", "2026-11-28 00:08:00", True),
])
def test_ordinary_daily_partial_resumes_through_existing_backoff(monkeypatch, finished, now, expected):
    from server.common.scheduler_args import build_scheduler_task_args

    monkeypatch.setattr(runtime, "CRON_RETRY_INTERVAL_MINUTES", 15)
    now = datetime.fromisoformat(now)
    row = _daily_row(monkeypatch, now, _partial_daily_attempt(), finished=datetime.fromisoformat(finished))
    assert _dispatch_gates(row, now=now) == (expected, expected)
    assert build_scheduler_task_args(row, row["script_path"], row["_scheduler_target_trade_date"])[-4:] == [
        "--start", "2026-11-27", "--end", "2026-11-27",
    ]


@pytest.mark.parametrize("case", ["tampered", "other_day", "other_task", "other_provider", "nonretryable",
                                  "zero_build", "no_checkpoint", "wrong_inner_day", "no_gaps", "disabled", "expired"])
def test_daily_partial_rejects_unrelated_or_unverified_receipts(monkeypatch, case):
    now = datetime(2026, 11, 28, 0, 8) if case != "expired" else datetime(2026, 12, 6, 0, 8)
    payload = _partial_daily_attempt(target="2026-11-26" if case == "other_day" else "2026-11-27")
    if case == "other_task":
        payload["task_type"] = "qmt_stock_minute_canonical"
        payload["dataset"] = "stock_minute"
    if case == "other_provider":
        payload["provider"] = "another"
    if case == "nonretryable":
        payload["retryable"] = False
    if case == "zero_build":
        payload["build_sha"] = "0"*40
    if case == "no_checkpoint":
        del payload["session_results"]
    if case == "wrong_inner_day":
        payload["session_results"][0]["session"] = "2026-11-26"
    if case == "no_gaps":
        payload["session_results"][0]["unresolved_codes"] = {}
    row = _daily_row(monkeypatch, now, payload, finished=datetime(2026, 11, 27, 23, 40, 56),
                     corrupt=case == "tampered", enabled=int(case != "disabled"))
    assert not runtime._task_status_is_retryable(row)


def test_ready_formal_analysis_catchup_and_cron_rank_first_and_drain(monkeypatch):
    now = datetime(2026, 12, 3, 1, 36, 51)
    analysis_catchup = {
        "id": 37,
        "task_name": "盘后快速分析",
        "task_type": "analysis_fast",
        "script_path": "biz/analysis/sync_analysis_fast.py",
        "script_args": "",
        "cron_time": "22:20",
        "interval_minutes": 0,
        "enabled": 1,
        "last_run_status": "failed",
        "last_run_at": datetime(2026, 12, 3, 0, 1, 59),
        "last_triggered_at": datetime(2026, 12, 3, 0, 1, 59),
        "_release_catchup_authorized": True,
        "_release_expected_target_required": True,
        "_release_expected_target_available": True,
        "_release_expected_target_date": "2026-12-02",
        "_release_history_available": True,
        "_release_terminal_build_sha": "0" * 40,
        "_scheduler_target_trade_date": "2026-12-02",
        "_scheduler_target_available": True,
    }
    analysis_cron = {
        **analysis_catchup,
        "_release_catchup_authorized": False,
        "last_run_at": datetime(2026, 12, 1, 22, 20, 0),
        "last_triggered_at": datetime(2026, 12, 1, 22, 20, 0),
    }
    minute_flow = {
        "id": 73,
        "task_type": "stock_minute_flow",
        "interval_minutes": 15,
        "last_triggered_at": datetime(2026, 12, 3, 0, 0, 47),
    }
    repair = {
        "id": 99,
        "task_type": "linux_recent_data_gap_repair",
        "interval_minutes": 30,
        "last_triggered_at": datetime(2026, 12, 2, 20, 0, 0),
    }
    monkeypatch.setattr(runtime, "_scheduler_build_commit_sha", lambda: "a" * 40)
    assert runtime._scheduler_task_sort_key(analysis_catchup, now=now) < (
        runtime._scheduler_task_sort_key(repair, now=now)
    )
    assert runtime._scheduler_task_sort_key(analysis_catchup, now=now) < (
        runtime._scheduler_task_sort_key(minute_flow, now=now)
    )
    assert runtime._scheduler_task_sort_key(analysis_cron, now=now) < (
        runtime._scheduler_task_sort_key(minute_flow, now=now)
    )

    launched = []
    monkeypatch.setattr(runtime, "_now_shanghai_naive", lambda: now)
    monkeypatch.setattr(runtime, "_write_scheduler_heartbeat", lambda _e, _m: None)
    monkeypatch.setattr(runtime, "_standalone_heartbeat_allows_dispatch", lambda _e, _m: (True, {}))
    monkeypatch.setattr(runtime, "_retry_pending_terminal_writes", lambda _e: None)
    monkeypatch.setattr(runtime, "_cleanup_stale_running_tasks", lambda _e: None)
    monkeypatch.setattr(runtime, "_maybe_cleanup_history", lambda _e: None)
    monkeypatch.setattr(runtime, "_attach_daily_recovery_targets", lambda *a, **kw: None)
    monkeypatch.setattr(runtime, "_attach_research_pool_recovery_target", lambda *a, **kw: None)
    monkeypatch.setattr(runtime, "_attach_release_analysis_recovery_request", lambda *a, **kw: None)
    monkeypatch.setattr(runtime, "_attach_release_catchup_expected_targets", lambda *a, **kw: None)
    monkeypatch.setattr(runtime, "_attach_release_catchup_history", lambda *a, **kw: None)
    monkeypatch.setattr(runtime, "_attach_completed_stock_finance_target", lambda *a, **kw: None)
    monkeypatch.setattr(runtime, "_attach_release_catchup_authorization", lambda *a, **kw: (True, "active"))
    monkeypatch.setattr(runtime, "_qmt_windows_dispatch_preflight", lambda *a, **kw: (False, "linux_only"))
    monkeypatch.setattr(runtime, "_should_skip_task_for_host", lambda _r: False)
    monkeypatch.setattr(runtime, "scheduler_task_host_owner", lambda _r: runtime.SCHEDULER_OWNER_LINUX)
    monkeypatch.setattr(runtime, "_strategy_pipeline_dependencies_ready", lambda *a, **kw: (True, "ready"))
    monkeypatch.setattr(runtime, "_release_catchup_dependencies_ready", lambda *a, **kw: (True, "ready"))
    monkeypatch.setattr(runtime, "_should_skip_non_trading_day", lambda *a, **kw: False)
    monkeypatch.setattr(runtime, "_should_skip_outside_intraday_window", lambda *a, **kw: False)
    monkeypatch.setattr(runtime, "_release_build_catchup_allowed", lambda row, now: row["task_type"] == "analysis_fast")
    monkeypatch.setattr(runtime, "_release_build_catchup_pending", lambda _r: False)
    monkeypatch.setattr(
        runtime,
        "_claim_task_run_with_audit",
        lambda row, _e, **_kw: (launched.append(row["task_type"]) or False, ""),
    )
    monkeypatch.setattr(runtime, "_wait_for_scheduler_poll", lambda _ev, _sec: True)

    rows = [
        analysis_catchup,
        {
            "id": 73,
            "task_name": "公开源全市场分钟资金流",
            "task_type": "stock_minute_flow",
            "script_path": "tools/collect_public_stock_minute_flow.py",
            "script_args": "",
            "cron_time": "",
            "interval_minutes": 15,
            "enabled": 1,
            "date_param": "",
            "last_run_at": datetime(2026, 12, 3, 0, 0, 47),
            "last_triggered_at": datetime(2026, 12, 3, 0, 0, 47),
            "last_run_status": "failed",
            "last_run_duration": 10,
            "last_run_output": "",
        },
        {
            "id": 10,
            "task_name": "多源财经快讯同步",
            "task_type": "news_sync",
            "script_path": "tools/sync_news.py",
            "script_args": "",
            "cron_time": "",
            "interval_minutes": 5,
            "enabled": 1,
            "date_param": "",
            "last_run_at": datetime(2026, 12, 3, 1, 20, 0),
            "last_triggered_at": datetime(2026, 12, 3, 1, 20, 0),
            "last_run_status": "success",
            "last_run_duration": 8,
            "last_run_output": "",
        },
    ]

    class _FakeResult:
        def keys(self):
            return list(rows[0].keys())
        def fetchall(self):
            return [tuple(r.get(k) for k in self.keys()) for r in rows]

    class _FakeConn:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False
        def execute(self, *_a, **_kw):
            return _FakeResult()

    class _FakeEngine:
        def connect(self):
            return _FakeConn()

    monkeypatch.setattr(runtime, "get_engine", lambda: _FakeEngine())
    monkeypatch.setattr(runtime, "_running_task_ids", {999})
    monkeypatch.setattr(runtime, "_alert_lane_running_task_ids", set())
    monkeypatch.setattr(runtime, "_exclusive_running_task_ids", set())
    monkeypatch.setattr(runtime, "_scheduler_stopping", False)

    class _StopAfterOne:
        def __init__(self):
            self.calls = 0
        def is_set(self):
            return self.calls > 0
        def wait(self, _timeout=None):
            self.calls += 1
            return True

    runtime._check_and_run_tasks(mode="standalone", stop_event=_StopAfterOne())
    assert "stock_minute_flow" not in launched
    assert "analysis_fast" not in launched
    assert launched == ["news_sync"]


def test_dependency_recovery_unblocks_turnover_rerun_and_blocks_stale_analysis_manifest(
    monkeypatch,
):
    import hashlib

    now = datetime(2026, 12, 3, 3, 25, 0)
    build_sha = "5" * 40
    target = "2026-12-02"

    def _hist(task_type, run_at, finished_at, payload, *, idx, status="success"):
        replay = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        run_uid = f"{idx:032x}"
        core = {
            "schema": runtime._HISTORY_EVIDENCE_SCHEMA,
            "run_uid": run_uid,
            "task_id": idx,
            "task_name": task_type,
            "task_type": task_type,
            "build_sha": build_sha,
            "status": status,
            "exit_code": 0,
            "started_at": run_at.isoformat(sep=" "),
            "validation_checked": True,
            "validation_ok": True,
            "validation_message": "ok",
            "machine_output_sha256": hashlib.sha256(replay.encode("utf-8")).hexdigest(),
            "replay_output": replay,
            "replay_output_sha256": hashlib.sha256(replay.encode("utf-8")).hexdigest(),
            "input_receipt_root_sha256": hashlib.sha256(replay.encode("utf-8")).hexdigest(),
            "target_trade_date": target,
        }
        evidence = json.dumps({
            **core,
            "evidence_sha256": hashlib.sha256(
                json.dumps(core, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
            ).hexdigest(),
        })
        return {
            "history_id": idx,
            "run_uid": run_uid,
            "task_type": task_type,
            "run_at": run_at,
            "finished_at": finished_at,
            "status": status,
            "exit_code": 0,
            "output": f"{replay}\n---SCHEDULER-VALIDATION---\n{evidence}",
            "build_sha": build_sha,
        }

    stale_turnover = _hist(
        "target_turnover_snapshot",
        datetime(2026, 12, 3, 2, 33, 17),
        datetime(2026, 12, 3, 2, 34, 36),
        {"authority_proof_identity": "qdd_old_184018", "target_trade_date": target},
        idx=1,
    )
    fresh_daily = _hist(
        "qmt_stock_daily_canonical",
        datetime(2026, 12, 3, 2, 39, 22),
        datetime(2026, 12, 3, 2, 57, 35),
        {"run_id": "qdd_new_024104", "target_trade_date": target},
        idx=2,
    )
    all_histories = [
        stale_turnover,
        fresh_daily,
        _hist("qmt_announcement_pit", datetime(2026, 12, 2, 18, 3, 27), datetime(2026, 12, 2, 21, 59, 6), {"target_trade_date": target}, idx=3),
        _hist("capital_flow_batch_fast", datetime(2026, 12, 3, 3, 0, 37), datetime(2026, 12, 3, 3, 1, 23), {"target_trade_date": target}, idx=4),
        _hist("stock_finance", datetime(2026, 12, 3, 2, 33, 18), datetime(2026, 12, 3, 3, 0, 36), {"target_trade_date": target}, idx=5, status="degraded"),
    ]
    task_rows = [
        {"task_type": h["task_type"], "enabled": 1, "last_triggered_at": h["run_at"], "last_run_status": h["status"], "last_run_output": h["output"], "id": h["history_id"]}
        for h in all_histories
    ] + [
        {"task_type": "analysis_fast", "enabled": 1, "last_triggered_at": datetime(2026, 12, 3, 3, 3, 53), "last_run_status": "failed", "last_run_output": "", "id": 37},
    ]

    class _MapResult:
        def __init__(self, items):
            self._items = items
        def mappings(self):
            return self._items

    class _FakeConn:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False
        def execute(self, stmt, params=None):
            sql = str(stmt)
            if "FROM st_scheduled_tasks" in sql:
                wanted = {v for k, v in (params or {}).items() if k.startswith("dependency_")}
                return _MapResult([r for r in task_rows if r["task_type"] in wanted])
            if "FROM st_scheduled_task_history" in sql:
                wanted = {v for k, v in (params or {}).items() if k.startswith("dependency_")}
                return _MapResult([h for h in all_histories if h["task_type"] in wanted])
            return _MapResult([])

    class _FakeEngine:
        def connect(self):
            return _FakeConn()

    class _Truth:
        run_id = "qdd_new_024104"

    monkeypatch.setattr(runtime, "_scheduler_build_commit_sha", lambda: build_sha)
    monkeypatch.setattr(runtime, "_dependency_component_build_shas", lambda *_a, **_kw: {"linux": build_sha, "windows": build_sha})
    monkeypatch.setattr(runtime, "_load_completed_stock_finance_history", lambda *_a, **_kw: None)
    monkeypatch.setattr(runtime, "_load_certified_initial_announcement_history", lambda *_a, **_kw: None)
    monkeypatch.setattr(runtime, "load_qmt_daily_market_truth", lambda *_a, **_kw: _Truth())

    # 1. Stale turnover with _dependency_recovery_due=True is unblocked to re-run.
    turnover_row = {
        "task_type": "target_turnover_snapshot",
        "_scheduler_target_trade_date": target,
        "_dependency_recovery_due": True,
    }
    assert runtime._strategy_pipeline_dependencies_ready(turnover_row, _FakeEngine(), now) == (True, "ready")

    # 2. analysis_fast refuses stale turnover whose authority_proof_identity differs from live daily truth.
    analysis_row = {
        "task_type": "analysis_fast",
        "_scheduler_target_trade_date": target,
    }
    assert runtime._strategy_pipeline_dependencies_ready(analysis_row, _FakeEngine(), now) == (
        False,
        "target_turnover_snapshot:stale_daily_manifest",
    )

    # 3. Once turnover re-runs with matching authority_proof_identity, analysis_fast is ready.
    all_histories[0] = _hist(
        "target_turnover_snapshot",
        datetime(2026, 12, 3, 3, 20, 0),
        datetime(2026, 12, 3, 3, 21, 0),
        {"authority_proof_identity": "qdd_new_024104", "target_trade_date": target},
        idx=11,
    )
    assert runtime._strategy_pipeline_dependencies_ready(analysis_row, _FakeEngine(), now) == (True, "ready")


def test_load_certified_initial_announcement_history_accepts_bound_receipt_evidence(monkeypatch):
    from types import SimpleNamespace
    from server.common.daily_delivery_control import (
        announcement_receipt_reference,
        bind_announcement_receipt_checkpoint,
    )

    target = "2026-12-18"
    build_sha = "c" * 40
    run_uid = "e3b0b736e93b4895873a11bf2f0a3cb8"
    receipt = {
        "schema": "probiga.qmt-announcement-task-result.v1",
        "batch_id": "cninfo-ann-20261218-test",
        "batch_root_hash": "a" * 64,
        "source": "cninfo.announcement",
        "window_end": target,
    }
    replay_output = json.dumps(announcement_receipt_reference(receipt), ensure_ascii=False)
    ev_core = {
        "schema": runtime._HISTORY_EVIDENCE_SCHEMA,
        "task_type": "qmt_announcement_pit",
        "run_uid": run_uid,
        "build_sha": build_sha,
        "target_trade_date": target,
        "input_receipt_root_sha256": "b" * 64,
        "replay_output": replay_output,
        "status": "success",
        "exit_code": 0,
    }
    ev_core["evidence_sha256"] = runtime._history_digest(
        json.dumps(ev_core, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    )
    bound_sha = bind_announcement_receipt_checkpoint(ev_core, receipt)["evidence_sha256"]
    assert bound_sha != ev_core["evidence_sha256"]

    fake_source = SimpleNamespace(
        receipt={**receipt, "stage_finished_at": "2026-12-19T11:09:17+08:00", "stage_attempt_uid": "att1", "stage_evidence_sha256": bound_sha},
        score_binding={
            "scheduler_run_uid": run_uid,
            "evidence_sha256": bound_sha,
            "input_receipt_root_sha256": "b" * 64,
            "producer_build_sha": build_sha,
        },
    )
    history_row = {
        "history_id": 150090,
        "task_id": 127,
        "run_uid": run_uid,
        "task_type": "qmt_announcement_pit",
        "run_at": datetime(2026, 12, 19, 11, 6, 35),
        "finished_at": datetime(2026, 12, 19, 11, 9, 17),
        "status": "success",
        "exit_code": 0,
        "output": json.dumps(ev_core, ensure_ascii=False),
        "build_sha": build_sha,
    }

    class _Res:
        def mappings(self): return self
        def one_or_none(self): return history_row

    class _Conn:
        def execute(self, *_a, **_kw): return _Res()

    monkeypatch.setattr(runtime, "_daily_delivery_requires_production_runtime", lambda: True)
    monkeypatch.setattr(runtime, "runtime_contract_build_sha", lambda **_kw: build_sha)
    monkeypatch.setattr(runtime, "select_frozen_initial_announcement_source", lambda *_a, **_kw: fake_source)

    loaded = runtime._load_certified_initial_announcement_history(
        _Conn(), target=target, linux_build_sha=build_sha, decision_at=datetime(2026, 12, 19, 13, 50, 0),
    )
    assert loaded is not None and loaded["run_uid"] == run_uid

    # Tampered binding sha must still fail closed.
    fake_source.score_binding["evidence_sha256"] = "0" * 64
    with pytest.raises(RuntimeError, match="certified initial announcement audit differs"):
        runtime._load_certified_initial_announcement_history(
            _Conn(), target=target, linux_build_sha=build_sha, decision_at=datetime(2026, 12, 19, 13, 50, 0),
        )


def test_bound_announcement_receipt_checkpoint_strips_stage_metadata():
    from server.common.daily_delivery_control import (
        announcement_receipt_reference,
        bind_announcement_receipt_checkpoint,
    )

    receipt = {
        "schema": "probiga.qmt-announcement-task-result.v1",
        "batch_id": "cninfo-ann-20261218-delivery-test",
        "batch_root_hash": "d" * 64,
        "source": "cninfo.announcement",
        "window_end": "2026-12-18",
    }
    ev_core = {
        "schema": runtime._HISTORY_EVIDENCE_SCHEMA,
        "task_type": "qmt_announcement_pit",
        "run_uid": "f" * 32,
        "build_sha": "e" * 40,
        "target_trade_date": "2026-12-18",
        "input_receipt_root_sha256": "c" * 64,
        "replay_output": json.dumps(announcement_receipt_reference(receipt), ensure_ascii=False),
        "status": "success",
        "exit_code": 0,
    }
    ev_core["evidence_sha256"] = runtime._history_digest(
        json.dumps(ev_core, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    )
    source_receipt = {
        **receipt,
        "stage_finished_at": "2026-12-19T18:22:57+08:00",
        "stage_attempt_uid": "att-delivery",
        "stage_evidence_sha256": "0" * 64,
    }
    raw_receipt = {
        k: v for k, v in source_receipt.items()
        if k not in ("stage_finished_at", "stage_attempt_uid", "stage_evidence_sha256")
    }
    assert (
        bind_announcement_receipt_checkpoint(ev_core, raw_receipt)["evidence_sha256"]
        == bind_announcement_receipt_checkpoint(ev_core, receipt)["evidence_sha256"]
    )
