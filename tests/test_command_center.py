# -*- coding: utf-8 -*-
"""Deterministic regression tests for ProBigA Panoramic Command Center."""
from __future__ import annotations

import sqlite3
import time

from fastapi.testclient import TestClient
import pytest

from server.api.main import app
from server.command_center import aggregator, store
from server.common.config import Settings, get_settings
from tools.run_command_center_bridge import (
    _verify_managed_write_worktree,
    collect_antigravity_local_usage,
    collect_cc_switch_usage,
    collect_codex_local_usage,
    collect_desktop_sessions,
    parse_aliyun_probe_output,
    parse_structured_reply,
)


@pytest.fixture()
def cc_env(tmp_path, monkeypatch):
    db_file = tmp_path / "command-center-test.sqlite3"
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "development")
    monkeypatch.setenv("PROBIGA_COMMAND_CENTER_DB", str(db_file))
    monkeypatch.setenv("PROBIGA_AI_BRIDGE_TOKEN", "test-bridge-token-999")
    monkeypatch.delenv("PROBIGA_ADMIN_TOKEN", raising=False)
    monkeypatch.setenv("PROBIGA_ADMIN_AUTH_ENABLED", "false")
    monkeypatch.setitem(Settings.model_config, "env_file", None)
    get_settings.cache_clear()
    aggregator.invalidate_overview_cache()
    store.initialize(db_file)
    yield db_file
    get_settings.cache_clear()
    aggregator.invalidate_overview_cache()


def _mock_fast_probes(monkeypatch):
    monkeypatch.setattr(aggregator, "_probe_linux_health", lambda: {
        "ok": True, "deployment_mode": "production", "version_sha": "c473099d",
        "version_match": True, "database_ok": True, "scheduler_active": True,
        "scheduler_heartbeat_ready": True, "scheduler_heartbeat_age": 3.0,
    })
    monkeypatch.setattr(aggregator, "_probe_daily_delivery", lambda: {
        "available": True, "trade_date": "2027-01-01", "status": "COMPLETE",
        "stages": [{"label": "日线采集", "status": "COMPLETE", "detail": "5384/5384"}],
    })
    monkeypatch.setattr(aggregator, "_probe_qmt_bridge", lambda: {
        "available": True, "status": "ok", "healthy": True, "stock_status": "ok",
        "heartbeat_age_seconds": 4.0, "row_count": 5384, "model_instance_id": "mdl-test-1",
        "automatic_real_order_submission": False, "real_order_authority": False,
    })
    monkeypatch.setattr(aggregator, "_probe_project_workflow", lambda: [])


def test_multi_host_staleness_never_seen_and_online_biz_alert(cc_env, monkeypatch):
    _mock_fast_probes(monkeypatch)
    now = time.time()

    # Newly registered host without heartbeat must remain NEVER_SEEN (not ONLINE!)
    store.register_host_node(
        cc_env, host_id="aliyun-extra-new", display_name="新登记节点", role="回测", platform="linux",
    )
    reg_host = next(h for h in store.list_hosts(cc_env, now=now) if h["host_id"] == "aliyun-extra-new")
    assert reg_host["connection_state"] == "NEVER_SEEN"
    assert reg_host["last_heartbeat_at"] is None

    # Fresh Windows host with OK status
    store.upsert_host_heartbeat(cc_env, {
        "host_id": "windows-local",
        "display_name": "我的电脑（Windows）",
        "role": "QMT + 双AI",
        "platform": "windows",
        "biz_status": "OK",
        "biz_summary": "5/5 正常",
        "cpu_pct": 35.0,
        "mem_pct": 62.0,
        "disk_free_gb": 180.0,
        "processes": [{"name": "QMT 客户端", "running": True, "detail": "在线"}],
    }, now=now)
    win = next(h for h in store.list_hosts(cc_env, now=now + 5) if h["host_id"] == "windows-local")
    assert win["connection_state"] == "ONLINE"
    assert win["biz_status"] == "OK"

    # 45s remains ONLINE (tolerates slow SSH/usage jitter without flapping); >75s -> STALE; >180s -> OFFLINE
    win_ok = next(h for h in store.list_hosts(cc_env, now=now + 45) if h["host_id"] == "windows-local")
    assert win_ok["connection_state"] == "ONLINE"
    win_stale = next(h for h in store.list_hosts(cc_env, now=now + 80) if h["host_id"] == "windows-local")
    assert win_stale["connection_state"] == "STALE"
    assert win_stale["biz_status"] == "ERROR"
    win_off = next(h for h in store.list_hosts(cc_env, now=now + 200) if h["host_id"] == "windows-local")
    assert win_off["connection_state"] == "OFFLINE"

    # Online host with WARN biz_status -> host_biz_alert surfaces in overview actions
    store.upsert_host_heartbeat(cc_env, {
        "host_id": "aliyun-extra",
        "display_name": "扩展算力机",
        "role": "策略回测",
        "platform": "linux",
        "biz_status": "WARN",
        "biz_summary": "回测进程 12 分钟无进展",
    }, now=now)
    ov = aggregator.build_overview(cc_env, bypass_cache=True)
    assert any(a["kind"] == "host_biz_alert" and a["host_id"] == "aliyun-extra" for a in ov["actions"])
    assert ov["automatic_real_order_submission"] is False
    assert ov["real_order_authority"] is False


def test_dual_ai_share_no_double_counting_and_unknown_total_preserved(cc_env):
    sess = store.create_session(
        cc_env,
        title="量价策略样本外研究",
        goal="筛选量价因子并防泄漏审计",
        mode="both",
        known_total=True,
        checklist=[
            {"title": "确定口径", "owner": "joint", "state": "DONE"},
            {"title": "因子筛选", "owner": "gpt", "state": "DONE"},
            {"title": "批量回测", "owner": "gpt", "state": "DONE"},
            {"title": "回撤验证", "owner": "gpt", "state": "DONE"},
            {"title": "未来函数审查", "owner": "gemini", "state": "DONE"},
            {"title": "样本外复跑", "owner": "gpt", "state": "ACTIVE"},
            {"title": "终审", "owner": "gemini", "state": "PENDING"},
            {"title": "人工入池", "owner": "joint", "state": "PENDING"},
        ],
    )
    m = sess["metrics"]
    assert m["known_total"] is True
    assert m["total_items"] == 8 and m["done_items"] == 5 and m["remaining_items"] == 3
    ds = m["deliverable_share"]
    assert (ds["gpt_done"], ds["gemini_done"], ds["joint_done"]) == (3, 1, 1)
    assert ds["gpt_pct"] + ds["gemini_pct"] + ds["joint_pct"] == 100

    # Open-ended exploration session -> adding one checklist note must NOT flip known_total to True!
    explore = store.create_session(cc_env, title="延迟排障探索", goal="定位延迟环节", mode="both", known_total=False)
    assert explore["metrics"]["known_total"] is False
    updated = store.update_checklist(cc_env, session_id=explore["id"], action="add", title="核对源端时间戳", owner="gemini")
    assert updated["metrics"]["known_total"] is False
    assert updated["metrics"]["percentage_allowed"] is False


def test_worktree_strict_locking_and_bridge_branch_guard(cc_env, tmp_path):
    # P0-1: write_owner without worktree_path must be rejected
    with pytest.raises(ValueError, match="requires an explicit dedicated worktree_path"):
        store.create_session(cc_env, title="空路径写", goal="test", mode="gpt", write_owner="gpt", worktree_path=None)

    wt_dir = tmp_path / "wt-ModuleA"
    wt_dir.mkdir()
    store.create_session(
        cc_env, title="任务A", goal="修改模块A", mode="both", write_owner="gpt", worktree_path=str(wt_dir),
    )
    # Case-variant path must still trigger conflict!
    with pytest.raises(ValueError, match="worktree write conflict"):
        store.create_session(
            cc_env, title="任务B", goal="大小写绕过", mode="both", write_owner="gemini",
            worktree_path=str(wt_dir).upper(),
        )
    # Bridge refuses repo root, repo subdir, or non-codex branch for write mode
    with pytest.raises(RuntimeError, match="不能是主仓库目录"):
        _verify_managed_write_worktree(str(tmp_path), tmp_path)
    with pytest.raises(RuntimeError, match="有效|codex/\\*"):
        _verify_managed_write_worktree(str(wt_dir), tmp_path)

    # Paused session must keep worktree lock (cannot start a second concurrent writer!)
    s_first = store.list_sessions(cc_env)[0]
    store.configure_auto_continue(cc_env, session_id=s_first["id"], enabled=False)
    with pytest.raises(ValueError, match="worktree write conflict"):
        store.create_session(
            cc_env, title="任务C", goal="趁暂停抢写锁", mode="gpt", write_owner="gpt",
            worktree_path=str(wt_dir),
        )


def test_lease_expiry_fail_closed_auto_continue_gates_and_manual_stop(cc_env):
    now = time.time()
    s1 = store.create_session(cc_env, title="研究任务", goal="策略因子", mode="both", now=now)

    # Idempotent send to both creates 2 independent deliveries once
    m1 = store.post_message(cc_env, session_id=s1["id"], content="开始", target="both", idempotency_key="idem-001", now=now)
    m1_dup = store.post_message(cc_env, session_id=s1["id"], content="开始", target="both", idempotency_key="idem-001", now=now)
    assert m1["id"] == m1_dup["id"] and len(m1["deliveries"]) == 2

    # Claim gpt, move to RUNNING, then let lease expire -> stale complete rejected & RUNNING expires to FAILED (no duplicate claim!)
    c_gpt = store.claim_next_delivery(cc_env, worker_id="w-1", providers=["gpt"], lease_seconds=60, now=now)
    assert c_gpt is not None
    assert store.update_delivery_progress(
        cc_env, delivery_id=c_gpt["delivery_id"], worker_id="w-1", generation=c_gpt["generation"],
        progress_text="执行中", lease_seconds=60, now=now + 5,
    ) is True
    # After lease expires at now + 100, stale worker complete MUST return None
    assert store.complete_delivery(
        cc_env, delivery_id=c_gpt["delivery_id"], worker_id="w-1", generation=c_gpt["generation"],
        status="completed", reply_text="late reply", now=now + 100,
    ) is None
    # Another worker claiming after expiry sees FAILED (not re-queued!) so double execution cannot occur
    assert store.claim_next_delivery(cc_env, worker_id="w-2", providers=["gpt"], lease_seconds=60, now=now + 101) is None

    # Drain s1's gemini delivery before testing s2
    c_s1_gem = store.claim_next_delivery(cc_env, worker_id="w-1", providers=["gemini"], lease_seconds=60, now=now)
    assert c_s1_gem is not None and c_s1_gem["session_id"] == s1["id"]
    store.complete_delivery(
        cc_env, delivery_id=c_s1_gem["delivery_id"], worker_id="w-1", generation=c_s1_gem["generation"],
        status="completed", reply_text="s1 gemini ok", now=now + 1,
    )

    # P1-2: Missing stop_reason must fail closed (never auto-continue when stop_reason is None!)
    s2 = store.create_session(cc_env, title="自动续推门禁", goal="测试门禁", mode="both", now=now + 2)
    store.configure_auto_continue(cc_env, session_id=s2["id"], enabled=True, max_rounds=3, budget_minutes=30, now=now + 2)
    store.post_message(cc_env, session_id=s2["id"], content="双发任务", target="both", idempotency_key="idem-s2", now=now + 2)
    cg = store.claim_next_delivery(cc_env, worker_id="w-1", providers=["gemini"], lease_seconds=120, now=now + 2)
    assert cg is not None and cg["session_id"] == s2["id"]
    store.complete_delivery(
        cc_env, delivery_id=cg["delivery_id"], worker_id="w-1", generation=cg["generation"],
        status="completed", reply_text="有建议但缺少安全标记",
        next_action_suggestion="继续下一步", requires_decision=False, stop_reason=None, now=now + 3,
    )
    d2 = store.get_session_detail(cc_env, s2["id"])
    assert d2["auto_continue"]["enabled"] is False
    assert d2["status"] == "WAITING_USER"
    # While session is WAITING_USER, queued GPT delivery must NOT be claimed!
    assert store.claim_next_delivery(cc_env, worker_id="w-1", providers=["gpt"], lease_seconds=120, now=now + 2) is None

    # Manual emergency stop cancels queued auto-continue deliveries AND late completion must not unpause!
    s3 = store.create_session(cc_env, title="急停测试", goal="急停", mode="gpt", now=now)
    store.configure_auto_continue(cc_env, session_id=s3["id"], enabled=True, max_rounds=3, budget_minutes=30, now=now)
    store.post_message(cc_env, session_id=s3["id"], content="第1轮", target="gpt", idempotency_key="idem-s3", now=now)
    c3 = store.claim_next_delivery(cc_env, worker_id="w-1", providers=["gpt"], lease_seconds=120, now=now)
    res3 = store.complete_delivery(
        cc_env, delivery_id=c3["delivery_id"], worker_id="w-1", generation=c3["generation"],
        status="completed", reply_text="第1轮完成",
        next_action_suggestion="第2轮建议", requires_decision=False, stop_reason="continue_safe", now=now + 1,
    )
    # Manual continue using same deterministic key as auto-continue must deduplicate (zero duplicate!)
    dup_manual = store.post_message(
        cc_env, session_id=s3["id"], content="第2轮建议", target="gpt",
        is_continue_suggestion=True, idempotency_key=f"cont-{res3['reply_message_id']}-gpt", now=now + 1.5,
    )
    d3_mid = store.get_session_detail(cc_env, s3["id"])
    assert sum(1 for m in d3_mid["messages"] if m["content"] == "第2轮建议") == 1
    assert dup_manual["content"] == "第2轮建议"

    store.configure_auto_continue(cc_env, session_id=s3["id"], enabled=False, now=now + 2)
    assert store.claim_next_delivery(cc_env, worker_id="w-1", providers=["gpt"], lease_seconds=120, now=now + 3) is None

    # Late completion on an already PAUSED session keeps status PAUSED
    s4 = store.create_session(cc_env, title="迟到回执测试", goal="pause guard", mode="gpt", now=now)
    store.post_message(cc_env, session_id=s4["id"], content="跑一轮", target="gpt", idempotency_key="idem-s4", now=now)
    c4 = store.claim_next_delivery(cc_env, worker_id="w-1", providers=["gpt"], lease_seconds=120, now=now)
    store.configure_auto_continue(cc_env, session_id=s4["id"], enabled=False, now=now + 1)
    store.complete_delivery(
        cc_env, delivery_id=c4["delivery_id"], worker_id="w-1", generation=c4["generation"],
        status="completed", reply_text="迟到回复", next_action_suggestion="别唤醒", stop_reason="continue_safe", now=now + 2,
    )
    assert store.get_session_detail(cc_env, s4["id"])["status"] == "PAUSED"


def test_real_upstream_contracts_xss_sanitization_and_auth(cc_env, monkeypatch):
    # Test real health_qmt_bridge error shape -> overall MUST be ERROR (never OK!)
    qmt_err = aggregator._build_qmt_summary(
        True,
        {"available": True, "status": "error", "stock_status": "error", "status_reason": "DB timeout",
         "automatic_real_order_submission": False, "real_order_authority": False},
        None,
    )
    assert qmt_err["overall"] == "ERROR"

    # Test real daily_delivery_control shape with FAILED attempt -> has_issue MUST be True
    pipes = aggregator._build_pipelines(
        True,
        {
            "available": True, "trade_date": "2027-01-01", "status": "FAILED",
            "stages": [{"label": "minute_ingest", "status": "FAILED", "detail": "missing_3_shards"}],
        },
        [],
        [],
    )
    assert pipes[0]["has_issue"] is True
    assert pipes[0]["nodes"][0]["state"] == "warn"

    # Overflow timestamp (including 401-digit huge int!) rejected with ValueError instead of OverflowError
    with pytest.raises(ValueError, match="timestamp out of valid range"):
        store.upsert_usage_snapshot(cc_env, source_key="bad-ts", snapshot={"collected_at": 10**401})
    assert store.iso_ts(1e18) is None

    # TIMEOUT / STOPPED shards must surface as warn (never masked by sibling SUCCESS)
    pipes_timeout = aggregator._build_pipelines(
        True,
        {
            "available": True, "trade_date": "2027-01-01", "status": "RUNNING",
            "stages": [{"label": "minute_ingest", "status": "TIMEOUT", "detail": "1/2 分片异常：TIMEOUT"}],
        },
        [],
        [],
    )
    assert pipes_timeout[0]["has_issue"] is True
    assert pipes_timeout[0]["nodes"][0]["state"] == "warn"

    # Verbose duplicated machine-receipt JSON in pipeline_issue is summarized into plain Chinese + actionable fields
    dup_err = (
        '{"proof":{},"read_only":true,"reason":"DATA_BLOCKED: RuntimeError: QMT membership exact target snapshot is unavailable",'
        '"snapshot_date":"2026-12-31","status":"DATA_BLOCKED","task_type":"qmt_membership_snapshot"} '
        '---STDERR--- ---MACHINE-RECEIPTS--- {"status":"DATA_BLOCKED"}'
    )
    summary, raw_clean = aggregator._summarize_stage_error(dup_err, fallback_status="DATA_BLOCKED")
    assert "2026-12-31" in summary and "QMT 板块成分快照" in summary and "---STDERR---" not in summary
    assert "---STDERR---" not in raw_clean
    acts = aggregator._build_actions(
        [],
        [],
        [{
            "id": "pipeline-daily-delivery",
            "name": "日常数据采集与每日交付（2026-12-31）",
            "has_issue": True,
            "nodes": [{"label": "qmt_membership_snapshot", "state": "warn", "detail": summary, "raw_detail": raw_clean}],
        }],
    )
    assert len(acts) == 1 and acts[0]["target_tab"] == "scheduler"
    assert acts[0]["stage_name"] == "qmt_membership_snapshot"
    assert "qmt_membership_snapshot" in acts[0]["suggested_prompt"]
    assert acts[0]["raw_detail"] == raw_clean

    # Test XSS payload in usage snapshot numeric fields is rejected/nullified at store boundary
    store.upsert_usage_snapshot(
        cc_env,
        source_key="windows-local",
        snapshot={
            "summary": {"avg_cache_hit_pct": "<img src=x onerror=alert(1)>", "total_requests": "100"},
            "models": [{"model": "m1", "cache_hit_pct": "<svg/onload=1>", "requests": 5, "tokens": 1000}],
        },
    )
    snap = store.get_usage_snapshot(cc_env)
    assert snap["summary"]["avg_cache_hit_pct"] is None
    assert snap["models"][0]["cache_hit_pct"] is None

    # Auth boundary & secret redaction via FastAPI
    _mock_fast_probes(monkeypatch)
    monkeypatch.setattr(aggregator, "_probe_daily_delivery", lambda: (_ for _ in ()).throw(RuntimeError("db_slow")))
    monkeypatch.setenv("PROBIGA_ADMIN_AUTH_ENABLED", "true")
    monkeypatch.setenv("PROBIGA_ADMIN_TOKEN", "operator-secret-abc")
    get_settings.cache_clear()

    client = TestClient(app)
    assert client.get("/api/command-center/overview").status_code == 401
    assert client.post("/api/command-center/worker/heartbeat", json={
        "host_id": "windows-local", "display_name": "PC", "role": "QMT", "platform": "windows",
    }).status_code == 401

    ok_hb = client.post(
        "/api/command-center/worker/heartbeat",
        json={
            "host_id": "windows-local", "display_name": "我的电脑", "role": "QMT",
            "platform": "windows", "biz_status": "OK",
            "biz_summary": "token=sk-1234567890abcdef1234567890",
        },
        headers={"X-ProBigA-AI-Bridge-Token": "test-bridge-token-999"},
    )
    assert ok_hb.status_code == 200

    op_headers = {"X-ProBigA-Admin-Token": "operator-secret-abc"}
    ov_resp = client.get("/api/command-center/overview", headers=op_headers)
    assert ov_resp.status_code == 200
    assert "sk-1234567890abcdef" not in ov_resp.text
    assert "[REDACTED]" in ov_resp.text


def test_cc_switch_ro_collector_and_meta_parser(tmp_path):
    db = tmp_path / "cc-switch.db"
    con = sqlite3.connect(str(db))
    con.execute("""
        CREATE TABLE proxy_request_logs (
            request_id TEXT, app_type TEXT, model TEXT, request_model TEXT,
            input_tokens INT, output_tokens INT, cache_read_tokens INT, cache_creation_tokens INT,
            total_cost_usd REAL, first_token_ms REAL, duration_ms REAL, status_code INT, created_at REAL
        )
    """)
    now = time.time()
    con.execute(
        "INSERT INTO proxy_request_logs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        ("r1", "gemini", "gemini-4-neon", "gemini-4-neon", 1000, 500, 9000, 0, 1.25, 2500.0, 5000.0, 200, now),
    )
    con.commit()
    con.close()

    daily, models, meta = collect_cc_switch_usage(db)
    assert meta["ok"] is True and daily[0]["gemini"] == 10500
    assert models[0]["cache_hit_pct"] == 90.0 and models[0]["avg_ttft_sec"] == 2.5

    raw = (
        "已完成因子 IC 检验。\n\n"
        "```probiga-cc-meta\n"
        '{"next_action_suggestion": "继续跑样本外分层回测", "requires_decision": false, "stop_reason": "continue_safe"}\n'
        "```"
    )
    clean, sug, dec, sr = parse_structured_reply(raw)
    assert clean == "已完成因子 IC 检验。" and sug == "继续跑样本外分层回测" and dec is False and sr == "continue_safe"


def test_aliyun_edge_probe_parser_and_windows_hosted_overview(cc_env, monkeypatch):
    ok_raw = (
        "HOST=iZwz9byapurj\n"
        "LOAD=0.36 2\n"
        "MEM=3664773120 2487222272\n"
        "DISK=42949672960 17179869184\n"
        "NGINX=active\n"
        "PORTS=127.0.0.1:18000 127.0.0.1:18090 0.0.0.0:80 0.0.0.0:443\n"
    )
    parsed = parse_aliyun_probe_output(ok_raw, ssh_host="47.113.123.190")
    assert parsed is not None
    assert parsed["host_id"] == "aliyun-prod"
    assert parsed["biz_status"] == "OK"
    assert parsed["cpu_pct"] == 18.0
    assert parsed["disk_free_gb"] == 16.0
    assert all(p["running"] for p in parsed["processes"])

    broken = parse_aliyun_probe_output(ok_raw.replace("127.0.0.1:18000 ", ""), ssh_host="47.113.123.190")
    assert broken is not None and broken["biz_status"] == "ERROR"

    store.upsert_host_heartbeat(cc_env, parsed)
    store.upsert_host_heartbeat(cc_env, {
        "host_id": "windows-local",
        "display_name": "我的电脑（Windows 主机）",
        "role": "主站 + QMT",
        "platform": "windows",
        "biz_status": "OK",
        "cpu_pct": 12.0,
        "mem_pct": 45.0,
        "processes": [{"name": "QMT 客户端", "running": True, "detail": "在线"}],
    })
    monkeypatch.setattr(aggregator, "_probe_linux_health", lambda: {
        "ok": True, "deployment_mode": "production", "version_sha": "ade1b370",
        "version_match": True, "database_ok": True,
    })
    monkeypatch.setattr(aggregator, "_probe_daily_delivery", lambda: {"available": False})
    monkeypatch.setattr(aggregator, "_probe_qmt_bridge", lambda: {"available": False})
    monkeypatch.setattr(aggregator, "_probe_project_workflow", lambda: [])
    monkeypatch.setattr(aggregator.os, "name", "nt")

    ov = aggregator.build_overview(db_path=cc_env, bypass_cache=True)
    aliyun = next(h for h in ov["hosts"] if h["host_id"] == "aliyun-prod")
    win = next(h for h in ov["hosts"] if h["host_id"] == "windows-local")
    assert aliyun["cpu_pct"] == 18.0 and aliyun["disk_free_gb"] == 16.0
    assert aliyun["platform"] == "linux"
    assert win["version_sha"] == "ade1b370"
    assert any("Web API" in p["name"] for p in win["processes"])


def test_real_7d_usage_excludes_stale_cc_switch_and_splits_live_models(tmp_path):
    from datetime import datetime, timedelta, timezone

    # 1. Stale CC Switch (>7 days old, e.g. 49 days old gpt-6.1-sol) must NOT pollute 7d usage
    stale_db = tmp_path / "stale-cc.db"
    con = sqlite3.connect(str(stale_db))
    con.execute("""
        CREATE TABLE proxy_request_logs (
            request_id TEXT, app_type TEXT, model TEXT, request_model TEXT,
            input_tokens INT, output_tokens INT, cache_read_tokens INT, cache_creation_tokens INT,
            total_cost_usd REAL, first_token_ms REAL, duration_ms REAL, status_code INT, created_at REAL
        )
    """)
    old_ts = time.time() - 49 * 86400
    con.execute(
        "INSERT INTO proxy_request_logs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        ("old1", "codex", "gpt-6.1-sol", "gpt-6.1-sol", 10000, 500, 5000, 0, 5.0, 2000.0, 4000.0, 200, old_ts),
    )
    con.commit()
    con.close()
    s_daily, s_models, s_meta = collect_cc_switch_usage(stale_db)
    assert s_meta["ok"] is True and "近7日无记录" in str(s_meta["as_of"])
    assert s_daily == [] and s_models == []

    # 2. Codex per-model token_usage_record splits gpt-6.3-astra accurately
    china = timezone(timedelta(hours=8))
    now_cn = datetime.now(china)
    day_dir = tmp_path / "codex_sessions" / f"{now_cn.year:04d}" / f"{now_cn.month:02d}" / f"{now_cn.day:02d}"
    day_dir.mkdir(parents=True)
    ts_iso = now_cn.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    (day_dir / "s1.jsonl").write_text(
        '{"timestamp":"' + ts_iso + '","type":"token_usage_record","payload":{"model":"gpt-6.3-astra","usage":{"input_tokens":100000,"cached_input_tokens":98000,"output_tokens":500,"total_tokens":100500}}}\n',
        encoding="utf-8",
    )
    c_daily, c_models, c_meta = collect_codex_local_usage(tmp_path / "codex_sessions")
    assert c_meta["ok"] is True and len(c_models) == 1
    assert c_models[0]["model"] == "gpt-6.3-astra" and c_models[0]["cache_hit_pct"] == 98.0
    assert c_daily[now_cn.strftime("%Y-%m-%d")]["codex"] == 100500

    # 3. Antigravity transcripts split Gemini and Claude models cleanly
    ag_dir = tmp_path / "brain" / "conv-1" / ".system_generated" / "logs"
    ag_dir.mkdir(parents=True)
    (ag_dir / "transcript.jsonl").write_text(
        '{"type":"PLANNER_RESPONSE","created_at":"' + ts_iso + '","model":"gemini-4-neon-xhigh","input_tokens":4000,"output_tokens":1000,"cache_read_tokens":96000}\n'
        '{"type":"PLANNER_RESPONSE","created_at":"' + ts_iso + '","model":"claude-opus-5-5-high","input_tokens":1000,"output_tokens":500,"cache_read_tokens":19000}\n',
        encoding="utf-8",
    )
    a_daily, a_models, a_meta = collect_antigravity_local_usage(tmp_path / "brain")
    assert a_meta["ok"] is True and len(a_models) == 2
    by_m = {m["model"]: m for m in a_models}
    assert by_m["gemini-4-neon-xhigh"]["group"] == "gemini" and by_m["gemini-4-neon-xhigh"]["cache_hit_pct"] == 96.0
    assert by_m["claude-opus-5-5-high"]["group"] == "claude" and by_m["claude-opus-5-5-high"]["cache_hit_pct"] == 95.0
    assert a_daily[now_cn.strftime("%Y-%m-%d")]["gemini"] == 101000
    assert a_daily[now_cn.strftime("%Y-%m-%d")]["claude"] == 20500


def test_qmt_holiday_calendar_fast_diagnostics_and_clarity(monkeypatch):
    from datetime import datetime
    from sqlalchemy import create_engine, text
    from integrations.qmt import diagnostics as qmt_diag
    from server.api.routers import health as health_router

    # 1. Trading calendar distinguishes Friday holiday (2027-01-01) vs trading day (2027-01-04)
    cal_engine = create_engine("sqlite+pysqlite:///:memory:")
    with cal_engine.begin() as conn:
        conn.execute(text("CREATE TABLE si_trade_calendar (trade_date TEXT PRIMARY KEY, trade_status INT)"))
        conn.execute(text("INSERT INTO si_trade_calendar VALUES ('2027-01-01', 0), ('2027-01-04', 1)"))
    monkeypatch.setattr(health_router, "get_engine", lambda: cal_engine)
    assert health_router._is_trading_time(datetime(2027, 1, 1, 13, 10)) is False
    assert health_router._is_trading_time(datetime(2027, 1, 4, 10, 0)) is True
    cal_engine.dispose()

    # 2. diagnostics() skips 8s bridge.ping() timeout on Windows when XtMiniQmt.exe is not running
    ping_called = []
    monkeypatch.setattr(qmt_diag.os, "name", "nt")
    monkeypatch.setattr(qmt_diag, "client_status", lambda: {
        "provider": "gj_qmt", "installed": True, "client_path": r"D:\QMT\XtMiniQmt.exe",
        "client_version": "2.1.19.0", "running": False, "processes": [],
    })
    monkeypatch.setattr(qmt_diag.bridge, "is_configured", lambda: True)
    monkeypatch.setattr(qmt_diag.bridge, "ping", lambda **kw: ping_called.append(kw))
    res = qmt_diag.diagnostics(force=True)
    assert ping_called == []
    assert res["sdk"]["error_code"] == "CLIENT_NOT_RUNNING"

    # 3. Holiday off-market QMT summary reports IDLE with concrete Chinese details (never false WARN/UNKNOWN)
    qmt_idle = aggregator._build_qmt_summary(
        True,
        {
            "available": True, "status": "warn", "collector_mode": "local_sdk_probe",
            "is_trading_day": False, "trading_now": False, "stock_status": "ok",
            "row_count": 0, "total_rows": 5182, "client_installed": True,
            "client_version": "2.1.19.0", "client_running": False,
            "sdk_configured": True, "sdk_connected": False, "sdk_error_code": "CLIENT_NOT_RUNNING",
            "big_qmt_enabled": False, "model_instance_id": None,
            "automatic_real_order_submission": False, "real_order_authority": False,
        },
        {"connection_state": "ONLINE", "processes": [{"name": "QMT 客户端", "running": False, "detail": "未检测到客户端进程"}]},
    )
    assert qmt_idle["overall"] == "IDLE"
    assert all(c["state"] in ("PASS", "IDLE") for c in qmt_idle["checks"])
    assert "5,182" in qmt_idle["checks"][2]["detail"]
    assert "MiniQMT SDK" in qmt_idle["checks"][3]["detail"]

    # 4. Real trading hours with QMT not running MUST still fire WARN
    qmt_trading_warn = aggregator._build_qmt_summary(
        True,
        {
            "available": True, "status": "warn", "collector_mode": "local_sdk_probe",
            "is_trading_day": True, "trading_now": True, "stock_status": "warn",
            "row_count": 0, "total_rows": 5182, "client_installed": True,
            "client_version": "2.1.19.0", "client_running": False,
            "sdk_configured": True, "sdk_connected": False, "sdk_error_code": "CLIENT_NOT_RUNNING",
            "big_qmt_enabled": False, "model_instance_id": None,
            "automatic_real_order_submission": False, "real_order_authority": False,
        },
        {"connection_state": "ONLINE", "processes": [{"name": "QMT 客户端", "running": False, "detail": "未检测到客户端进程"}]},
    )
    assert qmt_trading_warn["overall"] == "WARN"
    assert qmt_trading_warn["checks"][0]["state"] == "WARN"
    assert qmt_trading_warn["checks"][2]["state"] == "WARN"

    # 5. Holiday with Big-QMT (XtItClient.exe) open while XtMiniQmt.exe is stopped -> PASS + IDLE (no contradiction!)
    qmt_big_holiday = aggregator._build_qmt_summary(
        True,
        {
            "available": True, "status": "warn", "collector_mode": "local_sdk_probe",
            "is_trading_day": False, "trading_now": False, "stock_status": "ok",
            "row_count": 0, "total_rows": 5182, "client_installed": True,
            "client_version": "2.1.19.0", "client_running": False,
            "sdk_configured": True, "sdk_connected": False, "sdk_error_code": "CLIENT_NOT_RUNNING",
            "big_qmt_enabled": False, "model_instance_id": None,
            "automatic_real_order_submission": False, "real_order_authority": False,
        },
        {"connection_state": "ONLINE", "processes": [{"name": "QMT 客户端", "running": True, "detail": "大 QMT (XtItClient.exe) 进程在线"}]},
    )
    assert qmt_big_holiday["overall"] == "IDLE"
    assert qmt_big_holiday["checks"][0]["state"] == "PASS" and "XtItClient" in qmt_big_holiday["checks"][0]["detail"]
    assert qmt_big_holiday["checks"][1]["state"] == "IDLE" and "大 QMT" in qmt_big_holiday["checks"][1]["detail"]

    # 6. Big-QMT live relay ONLINE -> all 5 QMT checks PASS and overall == OK (zero account balance leakage)
    qmt_live_ok = aggregator._build_qmt_summary(
        True,
        {
            "available": True, "status": "warn", "collector_mode": "local_sdk_probe",
            "is_trading_day": False, "trading_now": False, "stock_status": "ok",
            "row_count": 0, "total_rows": 5182, "client_installed": True,
            "client_version": "2.1.19.0", "client_running": False,
            "sdk_configured": True, "sdk_connected": False, "sdk_error_code": "CLIENT_NOT_RUNNING",
            "big_qmt_enabled": False, "live_broker_online": True, "live_broker_status": "ONLINE",
            "live_broker_mode": "READONLY_SYNC", "live_broker_heartbeat_at": "2027-01-01 13:35:00",
            "live_switch_enabled": False, "model_instance_id": None,
            "automatic_real_order_submission": False, "real_order_authority": False,
        },
        {"connection_state": "ONLINE", "processes": [{"name": "QMT 客户端", "running": True, "detail": "大 QMT (XtItClient.exe) 进程在线"}]},
    )
    assert qmt_live_ok["overall"] == "OK"
    assert all(c["state"] == "PASS" for c in qmt_live_ok["checks"])
    assert "READONLY_SYNC" in qmt_live_ok["checks"][1]["detail"]
    assert "实盘开关=关" in qmt_live_ok["checks"][3]["detail"]


def test_auto_continue_enable_immediately_fires_pending_and_desktop_sync_attach(cc_env, tmp_path):
    now = 1_798_780_000.0
    # 1. Enabling bounded auto-continue while ALREADY in WAITING_CONTINUE must immediately enqueue Round 1/5
    sess = store.create_session(cc_env, title="自动续跑立即点火", goal="auto fire", mode="gpt", now=now)
    store.post_message(cc_env, session_id=sess["id"], content="跑第一轮", target="gpt", idempotency_key="af-1", now=now)
    c1 = store.claim_next_delivery(cc_env, worker_id="w-1", providers=["gpt"], lease_seconds=120, now=now + 1)
    store.complete_delivery(
        cc_env, delivery_id=c1["delivery_id"], worker_id="w-1", generation=c1["generation"],
        status="completed", reply_text="第一轮结束", next_action_suggestion="继续第二轮验证",
        stop_reason="continue_safe", provider_session_id="tid-auto-1", now=now + 2,
    )
    assert store.get_session_detail(cc_env, sess["id"])["status"] == "WAITING_CONTINUE"

    enabled_det = store.configure_auto_continue(cc_env, session_id=sess["id"], enabled=True, max_rounds=5, now=now + 5)
    assert enabled_det["auto_continue"]["enabled"] is True
    assert enabled_det["auto_continue"]["used_rounds"] == 1
    c2 = store.claim_next_delivery(cc_env, worker_id="w-1", providers=["gpt"], lease_seconds=120, now=now + 6)
    assert c2 is not None and c2["content"] == "继续第二轮验证" and c2["provider_session_id"] == "tid-auto-1"

    # 2. Desktop Codex + Antigravity session discovery & 1-click attach + resume
    codex_dir = tmp_path / ".codex"
    (codex_dir / "sqlite").mkdir(parents=True)
    rollout = codex_dir / "rollout-test.jsonl"
    rollout.write_text(
        '{"timestamp":"2027-01-01T06:00:00Z","type":"event_msg","payload":{"type":"task_complete","last_agent_message":"这轮跑完了。\\n下一步最值得研究的方向\\n1. 对比09:45与首次回踩买点。\\n2. 核查高波动减仓影响。"}}\n',
        encoding="utf-8",
    )
    con5 = sqlite3.connect(str(codex_dir / "state_5.sqlite"))
    con5.execute(
        "CREATE TABLE threads (id TEXT PRIMARY KEY, name TEXT, title TEXT, source TEXT, model TEXT, "
        "updated_at REAL, tokens_used INT, cwd TEXT, archived INT, attached_thread_parent_id TEXT, rollout_path TEXT)"
    )
    con5.execute(
        "INSERT INTO threads VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        ("01a2ca25-test-tid", "系统研究和自动审查", "raw", "vscode", "gpt-6.3-astra", now, 500000, str(tmp_path), 0, None, str(rollout)),
    )
    con5.commit()
    con5.close()
    conc = sqlite3.connect(str(codex_dir / "sqlite" / "codex.db"))
    conc.execute("CREATE TABLE local_thread_catalog (thread_id TEXT, display_title TEXT)")
    conc.execute("INSERT INTO local_thread_catalog VALUES ('01a2ca25-test-tid', '系统研究和自动审查')")
    conc.execute("CREATE TABLE active_chat_turns (thread_id TEXT)")
    conc.commit()
    conc.close()

    snap = collect_desktop_sessions(codex_root=codex_dir, agy_brain_root=tmp_path / "no-agy")
    assert len(snap["sessions"]) == 1
    item = snap["sessions"][0]
    assert item["title"] == "系统研究和自动审查" and item["state"] == "WAITING_CONTINUE"
    assert "09:45" in item["suggested_next"]

    store.upsert_desktop_snapshot(cc_env, source_key="windows-local", snapshot=snap, now=now)
    attached = store.attach_desktop_session(
        cc_env, source="codex", external_id="01a2ca25-test-tid", title=item["title"],
        cwd=item["cwd"], last_reply=item["last_reply"], suggested_next=item["suggested_next"],
        mode="gpt", auto_continue=True, auto_max_rounds=5, now=now + 10,
    )
    assert attached["agents"]["gpt"]["provider_session_id"] == "01a2ca25-test-tid"
    assert attached["auto_continue"]["enabled"] is True and attached["auto_continue"]["used_rounds"] == 1
    c_desk = store.claim_next_delivery(cc_env, worker_id="w-desk", providers=["gpt"], lease_seconds=120, now=now + 11)
    assert c_desk is not None and c_desk["is_desktop_attached"] is True and c_desk["provider_session_id"] == "01a2ca25-test-tid"
    snap_after = store.get_desktop_snapshot(cc_env, now=now + 12)
    assert snap_after["sessions"][0]["attached_session_id"] == attached["id"]

    # 3. Regression: words ending in "sk-" (e.g. "desk-<timestamp>-<rand>" idempotency_key) must NOT be corrupted by _SECRET_RE,
    # while standalone "sk-..." API keys are still redacted; and attach(initial_prompt + auto_continue=True) sends exact prompt once.
    assert store.redact_text("desk-1798784600-abcdef123456") == "desk-1798784600-abcdef123456"
    assert "[REDACTED]" in store.redact_text("Bearer key sk-1234567890abcdef123456")
    # Finish in-flight delivery first so re-attach with edited prompt + auto_continue=True queues cleanly
    store.complete_delivery(
        cc_env, delivery_id=c_desk["delivery_id"], worker_id="w-desk", generation=c_desk["generation"],
        status="completed", reply_text="已跑完", next_action_suggestion="旧建议",
        requires_decision=True, stop_reason="awaiting_user_decision", provider_session_id="01a2ca25-test-tid", now=now + 15,
    )
    reattached = store.attach_desktop_session(
        cc_env, source="codex", external_id="01a2ca25-test-tid", title=item["title"],
        cwd=item["cwd"], mode="gpt", initial_prompt="用户改写后的新指令",
        auto_continue=True, auto_max_rounds=5, idempotency_key="desk-1798784600-abcdef123456", now=now + 20,
    )
    assert reattached["id"] == attached["id"]
    assert reattached["auto_continue"]["enabled"] is True
    c_re = store.claim_next_delivery(cc_env, worker_id="w-desk", providers=["gpt"], lease_seconds=120, now=now + 21)
    assert c_re is not None and c_re["content"] == "用户改写后的新指令"
    assert store.claim_next_delivery(cc_env, worker_id="w-desk", providers=["gpt"], lease_seconds=120, now=now + 22) is None

    # 4. Regression: when Codex Desktop holds active-writer lock and bridge forks into fork_tid,
    # store rebinds gpt_thread_id -> fork_tid while preserving source_external_id -> original desktop card stays linked
    # and subsequent rounds resume fork_tid directly without re-forking.
    assert store.update_delivery_progress(
        cc_env, delivery_id=c_re["delivery_id"], worker_id="w-desk", generation=c_re["generation"],
        progress_text="已自动分叉续跑", step_label="已自动分叉全量上下文续跑线程",
        provider_session_id="01a2fork-new-tid", now=now + 23,
    ) is True
    store.complete_delivery(
        cc_env, delivery_id=c_re["delivery_id"], worker_id="w-desk", generation=c_re["generation"],
        status="completed", reply_text="分叉续跑成功", next_action_suggestion="继续第三轮",
        stop_reason="continue_safe", provider_session_id="01a2fork-new-tid", now=now + 24,
    )
    snap_forked = store.get_desktop_snapshot(cc_env, now=now + 25)
    assert snap_forked["sessions"][0]["attached_session_id"] == attached["id"]
    # Auto-continue Round 2 must target the new fork_tid directly (never the locked original thread!)
    c_next = store.claim_next_delivery(cc_env, worker_id="w-desk", providers=["gpt"], lease_seconds=120, now=now + 26)
    assert c_next is not None and c_next["provider_session_id"] == "01a2fork-new-tid"
    # Clicking the original desktop card again reuses the same session and its bound fork_tid
    reattached2 = store.attach_desktop_session(
        cc_env, source="codex", external_id="01a2ca25-test-tid", title=item["title"],
        cwd=item["cwd"], mode="gpt", now=now + 27,
    )
    assert reattached2["id"] == attached["id"]
    assert reattached2["agents"]["gpt"]["provider_session_id"] == "01a2fork-new-tid"


def test_run_gpt_delivery_auto_forks_on_active_writer_conflict(monkeypatch, tmp_path):
    from tools import run_command_center_bridge as bridge

    calls: list[list[str]] = []
    progress_steps: list[tuple[str | None, str | None]] = []

    def fake_exec(cmd, *, cwd, prompt, initial_tid, timeout_seconds, on_progress):
        calls.append(list(cmd))
        if len(calls) == 1:
            return (
                1,
                initial_tid,
                "",
                {},
                "Error: thread/resume failed: thread 01a2ca25-locked already has an active writer (code -32600)",
                120,
            )
        return (
            0,
            "01a2fork-9999",
            '已在分叉线程完成本轮。\n```probiga-cc-meta\n{"next_action_suggestion":"下一轮","requires_decision":false,"stop_reason":"continue_safe"}\n```',
            {"input_tokens": 100, "output_tokens": 20},
            "",
            350,
        )

    fork_calls: list[str] = []

    def fake_fork(exe, source_tid, *, cwd, title, timeout_seconds=60.0):
        fork_calls.append(source_tid)
        return "01a2fork-9999"

    monkeypatch.setattr(bridge, "_find_codex_executable", lambda: tmp_path / "codex.exe")
    monkeypatch.setattr(bridge, "_is_codex_desktop_thread_busy", lambda tid: False)
    monkeypatch.setattr(bridge, "_exec_codex_turn", fake_exec)
    monkeypatch.setattr(bridge, "_fork_codex_thread", fake_fork)

    def fake_progress(text, step_label, psid, turn_id, required=False):
        progress_steps.append((step_label, psid))
        return True

    res = bridge.run_gpt_delivery(
        {
            "provider": "gpt",
            "provider_session_id": "01a2ca25-locked",
            "is_desktop_attached": True,
            "desktop_cwd": str(tmp_path),
            "session_title": "系统研究和自动审查",
            "session_goal": "继续研究",
            "role": "桌面原生研究线程",
            "write_owner": "none",
            "content": "换新思路继续跑",
        },
        fake_progress,
        repo_root=tmp_path,
    )
    assert fork_calls == ["01a2ca25-locked"]
    assert len(calls) == 2 and "01a2ca25-locked" in calls[0] and "01a2fork-9999" in calls[1]
    assert res["provider_session_id"] == "01a2fork-9999"
    assert res["stop_reason"] == "continue_safe"
    assert ("已自动分叉全量上下文续跑线程", "01a2fork-9999") in progress_steps


def test_parallel_session_claims_and_cancel_queued_delivery(cc_env):
    now = 1_798_781_000.0
    s1 = store.create_session(cc_env, title="会话一", goal="g1", mode="gpt", now=now)
    s2 = store.create_session(cc_env, title="会话二", goal="g2", mode="gpt", now=now)
    store.post_message(cc_env, session_id=s1["id"], content="任务1A", target="gpt", idempotency_key="p-1a", now=now)
    m1b = store.post_message(cc_env, session_id=s1["id"], content="任务1B", target="gpt", idempotency_key="p-1b", now=now + 1)
    store.post_message(cc_env, session_id=s2["id"], content="任务2A", target="gpt", idempotency_key="p-2a", now=now + 2)

    # Worker 1 claims s1, Worker 2 immediately claims s2 in parallel (no head-of-line blocking!),
    # while s1's second message stays single-flight QUEUED.
    c1 = store.claim_next_delivery(cc_env, worker_id="w-gpt-1", providers=["gpt"], lease_seconds=120, now=now + 3)
    c2 = store.claim_next_delivery(cc_env, worker_id="w-gpt-2", providers=["gpt"], lease_seconds=120, now=now + 3)
    c3 = store.claim_next_delivery(cc_env, worker_id="w-gpt-3", providers=["gpt"], lease_seconds=120, now=now + 3)
    assert c1 is not None and c1["session_id"] == s1["id"]
    assert c2 is not None and c2["session_id"] == s2["id"]
    assert c3 is None  # s1 already has an active delivery

    # User cancels the duplicate QUEUED delivery in s1 cleanly; cannot cancel an already-CLAIMED one.
    queued_dlv_id = m1b["deliveries"][0]["id"]
    det = store.cancel_delivery(cc_env, delivery_id=queued_dlv_id, now=now + 4)
    assert det["messages"][-1]["deliveries"][0]["status"] == "CANCELED"
    with pytest.raises(ValueError):
        store.cancel_delivery(cc_env, delivery_id=c1["delivery_id"], now=now + 5)

    # Anti-double-click dedup: sending identical content while already CLAIMED/RUNNING returns existing message
    m_dup = store.post_message(cc_env, session_id=s1["id"], content="任务1A", target="gpt", idempotency_key="p-1a-dup", now=now + 6)
    assert len(store.get_session_detail(cc_env, s1["id"])["messages"]) == 2 and m_dup["content"] == "任务1A"

    # RUNNING delivery takes precedence over a newer QUEUED delivery in agent live state
    store.update_delivery_progress(
        cc_env, delivery_id=c1["delivery_id"], worker_id="w-gpt-1", generation=c1["generation"],
        progress_text="GPT 正在本机执行命令：pytest", now=now + 7,
    )
    store.post_message(cc_env, session_id=s1["id"], content="任务1C不同内容", target="gpt", idempotency_key="p-1c", now=now + 8)
    s1_det = store.get_session_detail(cc_env, s1["id"])
    assert s1_det["agents"]["gpt"]["state"] == "RUNNING"
    assert "pytest" in s1_det["agents"]["gpt"]["detail"]

    # Desktop snapshot merges forked continuation card into original card (no duplicate) and surfaces attached_running
    desk = store.attach_desktop_session(
        cc_env, source="codex", external_id="orig-tid-1", title="策略研究",
        mode="gpt", initial_prompt="继续跑", now=now + 9,
    )
    cd = store.claim_next_delivery(cc_env, worker_id="w-gpt-4", providers=["gpt"], lease_seconds=120, now=now + 10)
    store.update_delivery_progress(
        cc_env, delivery_id=cd["delivery_id"], worker_id="w-gpt-4", generation=cd["generation"],
        progress_text="GPT 正在本机执行命令：backtest.py", provider_session_id="fork-tid-1", now=now + 11,
    )
    store.upsert_desktop_snapshot(
        cc_env,
        source_key="windows-local",
        snapshot={
            "collected_at": now + 12,
            "sessions": [
                {"source": "codex", "external_id": "orig-tid-1", "title": "策略研究", "state": "WAITING_CONTINUE", "updated_at_epoch": now + 5, "last_reply": "旧结论"},
                {"source": "codex", "external_id": "fork-tid-1", "title": "策略研究 · 网页续跑", "state": "RUNNING", "updated_at_epoch": now + 12, "last_reply": "新结论"},
            ],
        },
        now=now + 12,
    )
    merged_snap = store.get_desktop_snapshot(cc_env, now=now + 12)
    assert len(merged_snap["sessions"]) == 1
    assert merged_snap["sessions"][0]["external_id"] == "orig-tid-1"
    assert merged_snap["sessions"][0]["attached_running"] is True
    assert "backtest.py" in merged_snap["sessions"][0]["attached_progress"]
    assert merged_snap["sessions"][0]["last_reply"] == "新结论"

    # Inline Chinese comma next-step paragraph extraction (no numbered list) must not fall back to generic text
    from tools.run_command_center_bridge import _extract_next_step_from_reply
    inline_sug = _extract_next_step_from_reply(
        "本轮结论。\n\n下一步最有价值的方向，是研究如何保留强势股的盈利空间，同时限制预警解除后的仓位放大。\n\n本轮完整成果"
    )
    assert "保留强势股的盈利空间" in inline_sug and "限制预警解除后的仓位放大" in inline_sug


def test_command_center_humanizes_webhook_heartbeat_and_markdown_safely():
    """Command-center cards must turn webhook URLs, <heartbeat> XML, and raw markdown tables into clean XSS-safe Chinese."""
    import shutil
    import subprocess
    from pathlib import Path

    if not shutil.which("node"):
        pytest.skip("Node.js unavailable")
    js_path = Path(__file__).resolve().parents[1] / "server/static/js/command-center.js"
    script = (
        "const assert = require('node:assert/strict');\n"
        f"const cc = require({repr(str(js_path))});\n"
        r"""
assert.equal(cc.humanizeTitle('https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=[REDACTED]'), '企微机器人推送任务');
assert.equal(cc.humanizeTitle('## **策略研究**'), '策略研究');

const hb = '<heartbeat> <automation_id>0a3133f7</automation_id> <decision>DONT_NOTIFY</decision> <message>今日休市，模拟盘正常。</message> </heartbeat>';
const hbHtml = cc.renderHumanHtml(hb);
assert.equal(hbHtml, '巡检静默：今日休市，模拟盘正常。');
assert.ok(!hbHtml.includes('<heartbeat>'));

const md = '已完成。**核心结论明确** ## 一、回测结果 | 策略 | 收益 | |---|---| | 主线 | +18% | <script>alert(1)</script>';
const mdHtml = cc.renderHumanHtml(md);
assert.ok(mdHtml.includes('<strong>核心结论明确</strong>'));
assert.ok(mdHtml.includes('【一、回测结果】'));
assert.ok(!mdHtml.includes('|---|'));
assert.ok(!mdHtml.includes('<script>'));
assert.ok(mdHtml.includes('&lt;script&gt;'));
"""
    )
    res = subprocess.run([shutil.which("node"), "-"], input=script, text=True, encoding="utf-8", capture_output=True, timeout=15)
    assert res.returncode == 0, res.stdout + res.stderr
