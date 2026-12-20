"""Regression tests for 2026-12-20 Stage A system optimizations (A1/A2/A4)."""
from __future__ import annotations

import logging
import os
from pathlib import Path
import subprocess
import sys
import time

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, text

from server.api.routers import auth as auth_router
from server.api.routers import strategy_center


# ---------------------------------------------------------------------------
# A1 (F3): Cross-process lock for strategy_center.start_background_warmup
# ---------------------------------------------------------------------------

def test_strategy_center_warmup_skips_when_another_process_holds_lock(tmp_path, monkeypatch, caplog):
    monkeypatch.setenv("PROBIGA_DATA_ACCEPTANCE_DIR", str(tmp_path))
    build_calls: list[tuple[str, int]] = []

    def fake_build(trade_date: str = "", limit: int = 200):
        build_calls.append((trade_date, limit))
        return {"status": "ok", "items": []}

    monkeypatch.setattr(strategy_center, "build_strategy_center_snapshot", fake_build)
    monkeypatch.setattr(strategy_center, "_snapshot_cache_stamp", lambda: ("2026-12-18", 1, 1, "t", "t"))

    # Hold the cross-process lock in an independent child process.
    holder_code = (
        "import os, sys, time\n"
        "from server.api.routers import strategy_center\n"
        "fd = strategy_center._acquire_warmup_lock()\n"
        "assert fd is not None, 'child failed to acquire warmup lock'\n"
        "print('LOCKED', flush=True)\n"
        "sys.stdin.readline()\n"
        "strategy_center._release_warmup_lock(fd)\n"
    )
    env = {**os.environ, "PROBIGA_DATA_ACCEPTANCE_DIR": str(tmp_path)}
    proc = subprocess.Popen(
        [sys.executable, "-c", holder_code],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        cwd=str(Path(__file__).resolve().parents[1]),
    )
    try:
        ready = proc.stdout.readline().strip()
        assert ready == "LOCKED", f"holder stderr={proc.stderr.read()}"
        with caplog.at_level(logging.INFO, logger=strategy_center.__name__):
            started = strategy_center.start_background_warmup()
        assert started is False
        assert build_calls == []
        assert any("locked by another worker" in rec.message for rec in caplog.records)
    finally:
        if proc.stdin:
            try:
                proc.stdin.write("release\n")
                proc.stdin.flush()
            except OSError:
                pass
        proc.wait(timeout=10)


def test_strategy_center_warmup_two_processes_run_build_once(tmp_path):
    marker_file = tmp_path / "warmup_runs.log"
    worker_code = (
        "import os, sys, time\n"
        "from pathlib import Path\n"
        "from server.api.routers import strategy_center\n"
        "marker = Path(os.environ['TEST_WARMUP_MARKER'])\n"
        "def fake_build(trade_date='', limit=200):\n"
        "    time.sleep(0.35)\n"
        "    with marker.open('a', encoding='utf-8') as f:\n"
        "        f.write(f'{os.getpid()}\\n')\n"
        "    return {'status': 'ok', 'pid': os.getpid()}\n"
        "strategy_center.build_strategy_center_snapshot = fake_build\n"
        "strategy_center._snapshot_cache_stamp = lambda: ('2026-12-18', 7, 7, 'r', 'c')\n"
        "started = strategy_center.start_background_warmup()\n"
        "if started:\n"
        "    deadline = time.monotonic() + 5.0\n"
        "    while time.monotonic() < deadline:\n"
        "        with strategy_center._SNAPSHOT_CACHE_LOCK:\n"
        "            if ('', 200) not in strategy_center._SNAPSHOT_INFLIGHT:\n"
        "                break\n"
        "        time.sleep(0.05)\n"
        "print('STARTED' if started else 'SKIPPED', flush=True)\n"
    )
    env = {
        **os.environ,
        "PROBIGA_DATA_ACCEPTANCE_DIR": str(tmp_path),
        "TEST_WARMUP_MARKER": str(marker_file),
    }
    cwd = str(Path(__file__).resolve().parents[1])
    p1 = subprocess.Popen(
        [sys.executable, "-c", worker_code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        cwd=cwd,
    )
    p2 = subprocess.Popen(
        [sys.executable, "-c", worker_code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        cwd=cwd,
    )
    out1, err1 = p1.communicate(timeout=15)
    out2, err2 = p2.communicate(timeout=15)
    assert p1.returncode == 0, err1
    assert p2.returncode == 0, err2
    outcomes = sorted([out1.strip(), out2.strip()])
    assert outcomes == ["SKIPPED", "STARTED"], f"unexpected outcomes: {outcomes}"
    lines = [ln for ln in marker_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(lines) == 1, f"expected 1 warmup build across 2 processes, got {len(lines)}"


def test_strategy_center_warmup_logs_warning_on_error(tmp_path, monkeypatch, caplog):
    monkeypatch.setenv("PROBIGA_DATA_ACCEPTANCE_DIR", str(tmp_path))

    def broken_stamp():
        raise RuntimeError("boom")

    monkeypatch.setattr(strategy_center, "_snapshot_cache_stamp", broken_stamp)
    with caplog.at_level(logging.WARNING, logger=strategy_center.__name__):
        started = strategy_center.start_background_warmup()
    assert started is False
    assert any(
        rec.levelno == logging.WARNING and "RuntimeError" in rec.message
        for rec in caplog.records
    )


# ---------------------------------------------------------------------------
# A2 (F5): Per-IP login rate limit & unforgeable proxy IP extraction
# ---------------------------------------------------------------------------

def _make_auth_client(client_host: str = "127.0.0.1") -> TestClient:
    app = FastAPI()
    app.include_router(auth_router.router, prefix="/api")
    return TestClient(app, client=(client_host, 50000))


def test_login_rate_limit_counts_locks_expires_and_resets_on_success(monkeypatch):
    auth_router.reset_login_rate_limiter()
    monkeypatch.setenv("PROBIGA_ADMIN_AUTH_ENABLED", "true")
    monkeypatch.setenv("PROBIGA_ADMIN_TOKEN", "correct-secret-token")

    clock = [1000.0]
    monkeypatch.setattr(auth_router.time, "monotonic", lambda: clock[0])

    client = _make_auth_client()
    ip_headers = {"X-Forwarded-For": "198.51.100.10, 127.0.0.1"}

    # 9 failures -> still 401; then a successful login resets the counter.
    for _ in range(9):
        resp = client.post("/api/auth/login", json={"token": "wrong"}, headers=ip_headers)
        assert resp.status_code == 401
    ok = client.post("/api/auth/login", json={"token": "correct-secret-token"}, headers=ip_headers)
    assert ok.status_code == 200

    # After reset, 10 more failures are allowed before lockout engages.
    for _ in range(10):
        resp = client.post("/api/auth/login", json={"token": "wrong"}, headers=ip_headers)
        assert resp.status_code == 401

    # 11th attempt (even with the valid token!) is locked with 429 + Retry-After.
    locked = client.post("/api/auth/login", json={"token": "correct-secret-token"}, headers=ip_headers)
    assert locked.status_code == 429
    assert locked.json()["error"] == "too_many_login_attempts"
    assert int(locked.headers["Retry-After"]) >= 590

    # Another IP is unaffected.
    other_ok = client.post(
        "/api/auth/login",
        json={"token": "correct-secret-token"},
        headers={"X-Forwarded-For": "198.51.100.20, 127.0.0.1"},
    )
    assert other_ok.status_code == 200

    # Once lockout expires (10 minutes), login succeeds again.
    clock[0] += auth_router._LOGIN_LOCKOUT_SECONDS + 1.0
    after_unlock = client.post("/api/auth/login", json={"token": "correct-secret-token"}, headers=ip_headers)
    assert after_unlock.status_code == 200
    auth_router.reset_login_rate_limiter()


def test_login_rate_limit_cannot_be_bypassed_by_spoofed_xff(monkeypatch):
    auth_router.reset_login_rate_limiter()
    monkeypatch.setenv("PROBIGA_ADMIN_AUTH_ENABLED", "true")
    monkeypatch.setenv("PROBIGA_ADMIN_TOKEN", "correct-secret-token")

    # Starlette TestClient sets request.client.host = "testclient", so force loopback peer
    # to simulate local nginx forwarding to 127.0.0.1:8000.
    client = _make_auth_client()

    class _LoopbackClient:
        host = "127.0.0.1"

    orig_client_ip = auth_router._client_ip

    def _with_loopback_peer(request):
        request.scope["client"] = ("127.0.0.1", 50000)
        return orig_client_ip(request)

    monkeypatch.setattr(auth_router, "_client_ip", _with_loopback_peer)

    # Attacker spoofs a different leftmost X-Forwarded-For on every attempt,
    # while edge nginx appends real client IP 203.0.113.42 and local nginx appends 127.0.0.1.
    for idx in range(10):
        resp = client.post(
            "/api/auth/login",
            json={"token": "wrong"},
            headers={"X-Forwarded-For": f"10.0.0.{idx}, 203.0.113.42, 127.0.0.1"},
        )
        assert resp.status_code == 401

    locked = client.post(
        "/api/auth/login",
        json={"token": "wrong"},
        headers={"X-Forwarded-For": "9.9.9.9, 203.0.113.42, 127.0.0.1"},
    )
    assert locked.status_code == 429

    # Direct non-loopback peer ignores X-Forwarded-For completely.
    def _with_public_peer(request):
        request.scope["client"] = ("198.51.100.77", 50000)
        return orig_client_ip(request)

    monkeypatch.setattr(auth_router, "_client_ip", _with_public_peer)
    for idx in range(10):
        resp = client.post(
            "/api/auth/login",
            json={"token": "wrong"},
            headers={"X-Forwarded-For": f"203.0.113.{idx + 1}"},
        )
        assert resp.status_code == 401
    assert client.post(
        "/api/auth/login",
        json={"token": "wrong"},
        headers={"X-Forwarded-For": "8.8.8.8"},
    ).status_code == 429
    auth_router.reset_login_rate_limiter()


# ---------------------------------------------------------------------------
# A4: sync_news.save_to_db must not silently forge success when all writes fail
# ---------------------------------------------------------------------------

def test_sync_news_save_to_db_raises_when_all_writes_fail(caplog):
    from biz.news import sync_news

    engine = create_engine("sqlite:///:memory:")
    items = [
        {"source": "cls", "source_id": "1", "title": "t1", "content": "c1"},
        {"source": "cls", "source_id": "2", "title": "t2", "content": "c2"},
    ]
    # Table st_news_flash does not exist -> every insert fails; must raise instead of returning 0.
    with caplog.at_level(logging.WARNING, logger="sync_news"):
        with pytest.raises(RuntimeError, match="failed for all 2"):
            sync_news.save_to_db(engine, items)
    assert any("save_to_db item failed" in rec.message for rec in caplog.records)
