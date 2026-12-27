# -*- coding: utf-8 -*-
"""Run the ProBigA primary server scheduler on Windows alongside QMT edge.

Physically isolated from ``ProBigA QMT Windows Edge Scheduler``:
  - Uses its own named Windows mutex (``Global\\ProBigA.PrimaryServerScheduler``).
  - Sets ``PROBIGA_SCHEDULER_EXECUTOR_ROLE=linux_standalone`` so it claims ONLY
    primary non-QMT server tasks (08:15 external market, 08:30 premarket refresh,
    08:45 briefing, 09:26 auction, 15:20/17:30 capital flow, 18:15 review, etc.)
    and never competes with ``qmt_windows_edge``.
"""
from __future__ import annotations

import ctypes
import os
import signal
import subprocess
import sys
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

_PRIMARY_MUTEX_NAME = "Global\\ProBigA.PrimaryServerScheduler"
_ERROR_ALREADY_EXISTS = 183


def _acquire_mutex():
    if os.name != "nt":
        return None
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.CreateMutexW.argtypes = [wintypes.LPVOID, wintypes.BOOL, wintypes.LPCWSTR]
    kernel32.CreateMutexW.restype = wintypes.HANDLE
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL
    handle = kernel32.CreateMutexW(None, False, _PRIMARY_MUTEX_NAME)
    if not handle:
        raise RuntimeError(f"CreateMutexW failed: {ctypes.get_last_error()}")
    if ctypes.get_last_error() == _ERROR_ALREADY_EXISTS:
        kernel32.CloseHandle(handle)
        raise SystemExit(0)
    return handle


def _release_mutex(handle) -> None:
    if handle is None or os.name != "nt":
        return
    try:
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        kernel32.CloseHandle(handle)
    except Exception:
        pass


def _load_env() -> str:
    env_path = ROOT / ".env"
    if env_path.is_file():
        for raw in env_path.read_text(encoding="utf-8-sig").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            if k:
                os.environ.setdefault(k, v)
    sha = ""
    try:
        cp = subprocess.run(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"],
            capture_output=True, text=True, timeout=10, check=False,
        )
        if cp.returncode == 0:
            sha = cp.stdout.strip().lower()
    except Exception:
        pass
    os.environ["PROBIGA_SCHEDULER_EXECUTOR_ROLE"] = "linux_standalone"
    os.environ["API_EMBEDDED_SCHEDULER_ENABLED"] = "false"
    os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
    os.environ.setdefault("API_SCHEDULER_MAX_CONCURRENT_TASKS", "2")
    os.environ.setdefault("API_SCHEDULER_POLL_SECONDS", "30")
    os.environ["PROBIGA_CODE_ROOT"] = str(ROOT)
    if sha:
        os.environ["PROBIGA_BUILD_COMMIT_SHA"] = sha
        os.environ["PROBIGA_EXPECTED_GIT_SHA"] = sha
    local_app = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
    job_root = Path(local_app) / "ProBigA" / "server-runtime" / "jobs"
    job_root.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("PROBIGA_JOB_LOG_ROOT", str(job_root))
    return sha


def main() -> int:
    mutex = _acquire_mutex()
    try:
        sha = _load_env()
        from server.api.scheduler_runtime import (
            begin_scheduler_shutdown,
            run_scheduler_forever,
            scheduler_runtime_info,
            wait_for_owned_scheduler_tasks,
        )

        stop_event = threading.Event()

        def _handle_stop(_signum, _frame):
            begin_scheduler_shutdown()
            stop_event.set()

        sigs = [signal.SIGINT, signal.SIGTERM]
        if hasattr(signal, "SIGBREAK"):
            sigs.append(signal.SIGBREAK)
        for sig in sigs:
            try:
                signal.signal(sig, _handle_stop)
            except Exception:
                pass

        info = scheduler_runtime_info()
        print(
            f"ProBigA primary scheduler starting (sha={sha[:8]}, "
            f"role={os.environ.get('PROBIGA_SCHEDULER_EXECUTOR_ROLE')}, "
            f"max_concurrent={info['scheduler_max_concurrent_tasks']}, "
            f"poll={info['scheduler_poll_seconds']}s)",
            flush=True,
        )
        run_scheduler_forever(stop_event=stop_event)
        return 0
    finally:
        try:
            from server.api.scheduler_runtime import wait_for_owned_scheduler_tasks
            wait_for_owned_scheduler_tasks(stop_owned=True)
        except Exception:
            pass
        _release_mutex(mutex)


if __name__ == "__main__":
    raise SystemExit(main())
