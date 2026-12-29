from __future__ import annotations

"""Consume standard QMT built-in-Python snapshots into ProBigA.

The producer runs inside the desktop QMT process.  This consumer writes the
watchlist contract, validates snapshot coverage and publishes rows to
``sm_stock_current`` without importing or connecting to miniQMT/xtquant.
"""

import argparse
import ast
import hashlib
import json
import os
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import bindparam, text

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.env_config import load_project_env

load_project_env()

from integrations.bigqmt.spool import (
    LEGACY_STRATEGY_FILE_NAMES,
    PROVIDER_ID,
    STRATEGY_FILE_NAME,
    bridge_paths,
    install_qmt_strategy,
    merge_snapshot_frames,
    read_json,
    read_snapshot,
    resolve_big_qmt_home,
)
from integrations.bigqmt.release_identity import (
    STRATEGY_RELEASE_MANIFEST_NAME,
    build_strategy_release_manifest,
    git_strategy_artifact,
    render_strategy_artifact,
)
from integrations.bigqmt.bridge import (
    NATIVE_EVENT_MAX_AGE_SECONDS,
    SNAPSHOT_FRESHNESS_WINDOW_HHMM,
    level1_snapshot,
    native_snapshot_frame,
    session_freshness_reference,
)
from server.trading_v2.quotes import persist_quote_events
from integrations.qmt.backend import to_qmt_symbol
from server.common.batch_db import create_batch_engine, quote_identifier
from server.common.auxiliary_runtime_schema import (
    validate_qmt_realtime_sync_receipt_runtime_schema,
)
from server.common.mysql_lock import mysql_named_lock
from server.common.limit_up_event_schema import validate_limit_up_event_runtime
from server.common.limit_up_events import derive_limit_up_events, event_insert_sql
from server.common.qmt_stock_catalog import load_target_stock_catalog
from server.common.scheduler_tasks import (
    claim_scheduler_task_run,
    update_scheduler_task,
)
from tools.remote_support import remote_host


_last_remote_portfolio_codes: list[str] = []
_trade_day_cache: dict[str, bool] = {}
_maintenance_process_lock = threading.Lock()
_maintenance_processes: set[subprocess.Popen] = set()
_limit_state_trade_date: date | None = None
_limit_event_states: dict[str, dict[str, Any]] = {}
_limit_event_schema_checked = False
MEMBERSHIP_SNAPSHOT_TASK_TYPE = "qmt_membership_snapshot"
ETF_FORWARD_TASK_TYPE = "etf_forward_daily"
ETF_FORWARD_RETRY_MINUTES = 10
STRATEGY_SOURCE_PATH = (
    ROOT
    / "integrations"
    / "bigqmt"
    / "qmt_strategy"
    / "probiga_big_qmt_bridge.py"
)
DIRECT_MODEL_SOURCE_PATH = ROOT / "acquisition" / "qmt_model.py"
DIRECT_MODEL_HASH_CONSTANT = "DIRECT_ACQUISITION_MODEL_SHA256"
DIRECT_MODEL_FILE_PREFIX = "probiga_direct_acquisition_"


class BigQmtDataQualityError(RuntimeError):
    def __init__(self, message: str, *, details: dict[str, Any]):
        super().__init__(message)
        self.details = details


FORBIDDEN_QMT_ORDER_CALLS = frozenset({
    "algo_passorder",
    "cancel_order",
    "cancelorder",
    "order",
    "order_stock",
    "order_target",
    "order_target_percent",
    "order_target_value",
    "passorder",
    "submit_order",
})


def validate_read_only_strategy_source(source_bytes: bytes) -> dict[str, Any]:
    """Fail installation if the built-in bridge contains an order API call."""

    source_text = source_bytes.decode("utf-8")
    tree = ast.parse(source_text)
    calls: set[str] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        if isinstance(node.func, ast.Name):
            calls.add(node.func.id.lower())
        elif isinstance(node.func, ast.Attribute):
            calls.add(node.func.attr.lower())
    string_references = {
        str(node.value).strip().lower()
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    }
    forbidden = sorted(
        (calls | string_references) & FORBIDDEN_QMT_ORDER_CALLS
    )
    if forbidden:
        raise RuntimeError(
            "BigQMT bridge contains forbidden order calls: "
            + ",".join(forbidden)
        )
    return {
        "status": "PASS",
        "forbidden_order_call_count": 0,
        "source_sha256": hashlib.sha256(source_bytes).hexdigest(),
    }

ACTIVE_UNIVERSE_SQL = """
SELECT member.stock_code, COALESCE(detail.short_name, '') AS short_name
  FROM qmt_stock_catalog_member AS member
  JOIN qmt_stock_catalog_batch AS batch
    ON batch.batch_id=member.batch_id
   AND batch.status='COMPLETE'
  LEFT JOIN qmt_instrument_detail AS detail
    ON detail.qmt_code COLLATE utf8mb4_unicode_ci=member.qmt_code
 WHERE member.batch_id=:batch_id
   AND member.list_date <= :target_date
   AND (member.expire_date IS NULL OR member.expire_date >= :target_date)
 ORDER BY member.stock_code
"""


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _file_sha256(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def _direct_model_hash_from_strategy(source_bytes: bytes) -> str:
    tree = ast.parse(source_bytes.decode("utf-8"))
    values: list[str] = []
    for node in tree.body:
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if (
            isinstance(target, ast.Name)
            and target.id == DIRECT_MODEL_HASH_CONSTANT
            and isinstance(node.value, ast.Constant)
            and isinstance(node.value.value, str)
        ):
            values.append(node.value.value.strip().lower())
    if len(values) != 1 or len(values[0]) != 64 or any(
        character not in "0123456789abcdef" for character in values[0]
    ):
        raise RuntimeError("BigQMT direct model hash binding is invalid")
    return values[0]


def _install_content_addressed_direct_model(
    *,
    qmt_home: Path,
    source_bytes: bytes,
    source_sha256: str,
) -> Path:
    target_root = qmt_home / "python"
    target_root.mkdir(parents=True, exist_ok=True)
    target = target_root / (
        DIRECT_MODEL_FILE_PREFIX + source_sha256 + ".py"
    )
    if target.exists() or target.is_symlink():
        info = os.lstat(target)
        if stat.S_ISLNK(info.st_mode) or (
            getattr(info, "st_file_attributes", 0) & 0x400
        ):
            raise RuntimeError("BigQMT direct model target cannot be a link")
        if not stat.S_ISREG(info.st_mode):
            raise RuntimeError("BigQMT direct model target is not a file")
        if _file_sha256(target) != source_sha256:
            raise RuntimeError("BigQMT direct model content-address collision")
        return target
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            prefix=".probiga_direct_acquisition_",
            suffix=".tmp",
            dir=target_root,
            delete=False,
        ) as handle:
            handle.write(source_bytes)
            handle.flush()
            os.fsync(handle.fileno())
            temporary = Path(handle.name)
        _replace_with_retry(temporary, target)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    if _file_sha256(target) != source_sha256:
        raise RuntimeError("BigQMT direct model install hash differs")
    return target


def _git_head(root: Path = ROOT) -> str:
    completed = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="strict",
        check=True,
        timeout=30,
    )
    return completed.stdout.strip().lower()


def install_strategy_release(
    *,
    qmt_home: Path,
    expected_build_sha: str,
    git_head: str | None = None,
) -> dict[str, Any]:
    """Install exact Git-blob bytes plus a load-time identity manifest."""
    expected_sha = str(expected_build_sha or "").strip().lower()
    if (
        len(expected_sha) != 40
        or expected_sha == "0" * 40
        or any(character not in "0123456789abcdef" for character in expected_sha)
    ):
        raise RuntimeError("BigQMT strategy release build SHA is invalid")
    environment_sha = os.environ.get("PROBIGA_BUILD_COMMIT_SHA", "").strip().lower()
    if environment_sha and environment_sha != expected_sha:
        raise RuntimeError("BigQMT strategy release environment SHA differs")
    observed_sha = str(git_head or _git_head()).strip().lower()
    if observed_sha != expected_sha:
        raise RuntimeError("BigQMT strategy source checkout differs from requested build")
    if not STRATEGY_SOURCE_PATH.is_file():
        raise RuntimeError("BigQMT strategy release source is unavailable")
    if not DIRECT_MODEL_SOURCE_PATH.is_file():
        raise RuntimeError("BigQMT direct model release source is unavailable")

    artifact = git_strategy_artifact(
        root=ROOT,
        source_path=STRATEGY_SOURCE_PATH,
        build_sha=expected_sha,
    )
    direct_artifact = git_strategy_artifact(
        root=ROOT,
        source_path=DIRECT_MODEL_SOURCE_PATH,
        build_sha=expected_sha,
    )
    safety_scan = validate_read_only_strategy_source(artifact["source_bytes"])
    direct_safety_scan = validate_read_only_strategy_source(
        direct_artifact["source_bytes"]
    )
    direct_source_hash = str(direct_artifact["source_sha256"])
    if _direct_model_hash_from_strategy(
        artifact["source_bytes"]
    ) != direct_source_hash:
        raise RuntimeError("BigQMT strategy direct model hash binding differs")
    direct_model_path = _install_content_addressed_direct_model(
        qmt_home=Path(qmt_home),
        source_bytes=direct_artifact["source_bytes"],
        source_sha256=direct_source_hash,
    )
    source_hash = str(artifact["source_sha256"])
    rendered = render_strategy_artifact(
        artifact["source_bytes"],
        build_sha=expected_sha,
        git_blob=str(artifact["git_blob"]),
        source_sha256=source_hash,
    )
    artifact_hash = str(rendered["artifact_sha256"])
    temporary_source: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            prefix="probiga_big_qmt_bridge_",
            suffix=".py",
            delete=False,
        ) as handle:
            handle.write(rendered["source_bytes"])
            handle.flush()
            os.fsync(handle.fileno())
            temporary_source = Path(handle.name)
        installed_path = install_qmt_strategy(
            qmt_home=qmt_home,
            source_path=temporary_source,
        )
    finally:
        if temporary_source is not None:
            temporary_source.unlink(missing_ok=True)
    required_alias_names = {
        name.casefold() for name in (STRATEGY_FILE_NAME, *LEGACY_STRATEGY_FILE_NAMES)
    }
    installed_paths = sorted(
        (
            path
            for path in installed_path.parent.iterdir()
            if path.name.casefold() in required_alias_names
        ),
        key=lambda path: str(path).casefold(),
    )
    if {path.name.casefold() for path in installed_paths} != required_alias_names:
        raise RuntimeError("BigQMT strategy release install is missing a registered alias")
    if any(not path.is_file() or path.is_symlink() for path in installed_paths):
        raise RuntimeError("BigQMT installed strategy alias is not an ordinary file")
    installed_hashes = {
        str(path): _file_sha256(path) for path in installed_paths
    }
    if any(value != artifact_hash for value in installed_hashes.values()):
        raise RuntimeError("BigQMT installed strategy aliases differ from exact source")
    manifest = build_strategy_release_manifest(
        build_sha=expected_sha,
        git_blob=str(artifact["git_blob"]),
        source_sha256=source_hash,
        artifact_sha256=artifact_hash,
        identity_sha256=str(rendered["identity_sha256"]),
    )
    manifest_path = installed_path.parent / STRATEGY_RELEASE_MANIFEST_NAME
    manifest_temporary = manifest_path.with_name(
        f".{manifest_path.name}.{os.getpid()}.tmp"
    )
    with manifest_temporary.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(
            manifest,
            handle,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        )
        handle.flush()
        os.fsync(handle.fileno())
    _replace_with_retry(manifest_temporary, manifest_path)
    if json.loads(manifest_path.read_text(encoding="utf-8")) != manifest:
        raise RuntimeError("BigQMT strategy release manifest verification failed")
    return {
        "schema": "probiga.bigqmt-strategy-install.v1",
        "status": "installed",
        "build_sha": expected_sha,
        "strategy_git_blob": artifact["git_blob"],
        "strategy_source_sha256": source_hash,
        "strategy_artifact_sha256": artifact_hash,
        "strategy_loaded_identity_sha256": rendered["identity_sha256"],
        "strategy_release_manifest": str(manifest_path),
        "installed_paths": [str(path) for path in installed_paths],
        "installed_hashes": installed_hashes,
        "direct_model_path": str(direct_model_path),
        "direct_model_git_blob": direct_artifact["git_blob"],
        "direct_model_source_sha256": direct_source_hash,
        "database_writes": False,
        "simulation_only": True,
        "automatic_order_submission": False,
        "automatic_real_order_submission": False,
        "real_order_authority": False,
        "safety_scan": safety_scan,
        "direct_model_safety_scan": direct_safety_scan,
    }


def _is_live_market_window(
    now: datetime,
    *,
    is_trade_day: bool,
) -> bool:
    """Require the snapshot pipeline to keep producing from auction to tail.

    This window is contiguous, so it spans the intervals in which the exchange
    cannot print. Requiring the pipeline to produce across them is intended --
    the closing print is the data those intervals carry -- but the staleness
    limit must not be measured against the wall clock there, or it expires that
    print part-way through the interval it exists to cover. Which instant to
    measure against is ``session_freshness_reference``'s decision, and the
    intervals it anchors are the ones where measuring against the clock drops
    every row.
    """
    if not is_trade_day:
        return False
    opens, closes = SNAPSHOT_FRESHNESS_WINDOW_HHMM
    hhmm = now.hour * 100 + now.minute
    return opens <= hhmm <= closes


def _snapshot_freshness_reference(
    *,
    now: datetime | None = None,
) -> datetime:
    return session_freshness_reference(now or datetime.now())


def _snapshot_freshness_required(
    engine,
    *,
    now: datetime | None = None,
) -> bool:
    current = now or datetime.now()
    day_text = current.date().isoformat()
    is_trade_day = _trade_day_cache.get(day_text)
    if is_trade_day is None:
        with engine.connect() as conn:
            count = conn.execute(
                text(
                    """
                    SELECT COUNT(*)
                      FROM si_trade_calendar
                     WHERE trade_date = :trade_date
                       AND trade_status = 1
                    """
                ),
                {"trade_date": current.date()},
            ).scalar()
        is_trade_day = bool(int(count or 0))
        _trade_day_cache.clear()
        _trade_day_cache[day_text] = is_trade_day
    return _is_live_market_window(
        current,
        is_trade_day=is_trade_day,
    )


def _membership_snapshot_task(engine) -> dict[str, Any] | None:
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT id, task_name, task_type, cron_time, enabled,
                       last_run_at, last_triggered_at, last_run_status,
                       last_run_duration, last_run_output
                  FROM st_scheduled_tasks
                 WHERE task_type = :task_type
                 LIMIT 1
                """
            ),
            {"task_type": MEMBERSHIP_SNAPSHOT_TASK_TYPE},
        ).mappings().first()
    return dict(row) if row else None


def _etf_forward_task(engine) -> dict[str, Any] | None:
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT id, task_name, task_type, cron_time, enabled,
                       last_run_at, last_triggered_at, last_run_status,
                       last_run_duration, last_run_output
                  FROM st_scheduled_tasks
                 WHERE task_type = :task_type
                 LIMIT 1
                """
            ),
            {"task_type": ETF_FORWARD_TASK_TYPE},
        ).mappings().first()
    return dict(row) if row else None


def _coerce_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value)[:19])
    except ValueError:
        return None


def _process_identity(pid: int) -> tuple[bool, str]:
    """Return whether a process exists and a PID-reuse-resistant start token."""
    if int(pid) <= 0:
        return False, ""
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        open_process = kernel32.OpenProcess
        open_process.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        open_process.restype = wintypes.HANDLE
        get_process_times = kernel32.GetProcessTimes
        get_process_times.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
        ]
        get_process_times.restype = wintypes.BOOL
        get_exit_code = kernel32.GetExitCodeProcess
        get_exit_code.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        get_exit_code.restype = wintypes.BOOL
        close_handle = kernel32.CloseHandle
        close_handle.argtypes = [wintypes.HANDLE]
        close_handle.restype = wintypes.BOOL

        handle = open_process(0x1000, False, int(pid))
        if not handle:
            # ERROR_INVALID_PARAMETER means the PID does not exist.  Access
            # denied is treated as alive/unknown so recovery stays fail-closed.
            return ctypes.get_last_error() not in {87, 1168}, ""
        try:
            exit_code = wintypes.DWORD()
            if not get_exit_code(handle, ctypes.byref(exit_code)):
                return True, ""
            if int(exit_code.value) != 259:  # STILL_ACTIVE
                return False, ""
            created = wintypes.FILETIME()
            exited = wintypes.FILETIME()
            kernel = wintypes.FILETIME()
            user = wintypes.FILETIME()
            if not get_process_times(
                handle,
                ctypes.byref(created),
                ctypes.byref(exited),
                ctypes.byref(kernel),
                ctypes.byref(user),
            ):
                return True, ""
            token = (int(created.dwHighDateTime) << 32) | int(
                created.dwLowDateTime
            )
            return True, str(token)
        finally:
            close_handle(handle)

    proc_path = Path(f"/proc/{int(pid)}")
    try:
        return True, str(proc_path.stat().st_ctime_ns)
    except FileNotFoundError:
        return False, ""
    except OSError:
        return True, ""


def _bridge_task_owner() -> dict[str, Any]:
    alive, start_token = _process_identity(os.getpid())
    if not alive:
        start_token = ""
    return {
        "executor": "windows_big_qmt_bridge",
        "lease_version": 1,
        "host": socket.gethostname().casefold(),
        "pid": os.getpid(),
        "process_start_token": start_token,
        "claimed_at": datetime.now().isoformat(timespec="seconds"),
    }


def _parse_bridge_task_owner(value: Any) -> dict[str, Any] | None:
    try:
        payload = json.loads(str(value or ""))
    except (TypeError, ValueError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    try:
        lease_version = int(payload.get("lease_version") or 0)
        owner_pid = int(payload.get("pid") or 0)
    except (TypeError, ValueError, OverflowError):
        return None
    if (
        payload.get("executor") != "windows_big_qmt_bridge"
        or lease_version != 1
        or owner_pid <= 0
    ):
        return None
    return payload


def _bridge_task_owner_is_alive(owner: dict[str, Any]) -> bool:
    owner_host = str(owner.get("host") or "").casefold()
    if owner_host and owner_host != socket.gethostname().casefold():
        # A different QMT host cannot be inspected locally.  Never steal its
        # lease; this remains fail-closed even if the topology changes later.
        return True
    alive, actual_start = _process_identity(int(owner.get("pid") or 0))
    if not alive:
        return False
    expected_start = str(owner.get("process_start_token") or "")
    return not expected_start or not actual_start or expected_start == actual_start


def _bridge_task_lease_seconds(
    task: dict[str, Any],
    *,
    task_type: str,
) -> float:
    if task_type == ETF_FORWARD_TASK_TYPE:
        env_name = "BIG_QMT_ETF_FORWARD_LEASE_SECONDS"
        default_seconds = 1800.0
        minimum_seconds = 1500.0
    else:
        env_name = "BIG_QMT_MEMBERSHIP_LEASE_SECONDS"
        default_seconds = 14400.0
        minimum_seconds = 1800.0
    try:
        configured = float(os.environ.get(env_name, str(default_seconds)))
    except (TypeError, ValueError):
        configured = default_seconds
    try:
        previous_duration = max(0.0, float(task.get("last_run_duration") or 0))
    except (TypeError, ValueError):
        previous_duration = 0.0
    return max(minimum_seconds, configured, previous_duration * 2.0)


def _recover_abandoned_bridge_task(
    engine,
    task: dict[str, Any],
    *,
    task_type: str,
    now: datetime | None = None,
) -> bool:
    """CAS-reset a dead owner or an expired legacy maintenance lease."""
    if str(task.get("last_run_status") or "").lower() != "running":
        return False

    owner = _parse_bridge_task_owner(task.get("last_run_output"))
    reason = "owner process exited"
    if owner is not None:
        if _bridge_task_owner_is_alive(owner):
            return False
    else:
        reference = _coerce_datetime(task.get("last_run_at")) or _coerce_datetime(
            task.get("last_triggered_at")
        )
        lease_seconds = _bridge_task_lease_seconds(task, task_type=task_type)
        if reference is not None:
            age_seconds = max(
                0.0,
                ((now or datetime.now()) - reference).total_seconds(),
            )
            if age_seconds < lease_seconds:
                return False
        reason = "legacy maintenance lease expired"

    with engine.begin() as conn:
        result = conn.execute(
            text(
                """
                UPDATE st_scheduled_tasks
                   SET last_run_status = 'failed',
                       last_run_output = :output,
                       last_run_duration = GREATEST(
                           0,
                           TIMESTAMPDIFF(
                               SECOND,
                               COALESCE(last_run_at, last_triggered_at),
                               NOW()
                           )
                       ),
                       updated_at = NOW()
                 WHERE id = :id
                   AND last_run_status = 'running'
                   AND last_run_at <=> :last_run_at
                   AND last_triggered_at <=> :last_triggered_at
                """
            ),
            {
                "id": int(task["id"]),
                "last_run_at": task.get("last_run_at"),
                "last_triggered_at": task.get("last_triggered_at"),
                "output": (
                    "executor=windows_big_qmt_bridge\n"
                    f"recovered_at={datetime.now().isoformat(timespec='seconds')}\n"
                    f"reason={reason}"
                ),
            },
        )
    return int(getattr(result, "rowcount", 0) or 0) > 0


def _claim_bridge_task_run(
    engine,
    task: dict[str, Any],
    *,
    task_type: str,
) -> bool:
    if str(task.get("last_run_status") or "").lower() == "running":
        if not _recover_abandoned_bridge_task(
            engine,
            task,
            task_type=task_type,
        ):
            return False
    task_id = int(task["id"])
    if not claim_scheduler_task_run(engine, task_id):
        return False
    update_scheduler_task(
        engine,
        task_id,
        {
            "last_run_output": json.dumps(
                _bridge_task_owner(),
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
        },
    )
    return True


def _calendar_trade_day(engine, current: datetime) -> bool:
    with engine.connect() as conn:
        count = conn.execute(
            text(
                """
                SELECT COUNT(*)
                  FROM si_trade_calendar
                 WHERE trade_date = :trade_date
                   AND trade_status = 1
                """
            ),
            {"trade_date": current.date()},
        ).scalar()
    return bool(int(count or 0))


def _terminate_maintenance_process_tree(process: subprocess.Popen) -> None:
    if process.poll() is not None:
        return
    if os.name == "nt":
        try:
            subprocess.run(
                ["taskkill.exe", "/PID", str(process.pid), "/T", "/F"],
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            pass
    else:
        try:
            os.killpg(os.getpgid(process.pid), signal.SIGKILL)
        except (OSError, ProcessLookupError):
            pass
    if process.poll() is None:
        try:
            process.kill()
        except OSError:
            pass


def _terminate_active_maintenance_processes() -> None:
    with _maintenance_process_lock:
        processes = list(_maintenance_processes)
    for process in processes:
        _terminate_maintenance_process_tree(process)


def _run_etf_forward_command() -> dict[str, Any]:
    popen_kwargs: dict[str, Any] = {
        "cwd": ROOT,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
    }
    if os.name != "nt":
        popen_kwargs["start_new_session"] = True
    daily = subprocess.Popen(
        [
            sys.executable,
            str(ROOT / "tools" / "run_etf_forward_daily.py"),
            "--execute",
        ],
        **popen_kwargs,
    )
    with _maintenance_process_lock:
        _maintenance_processes.add(daily)
    try:
        stdout, stderr = daily.communicate(timeout=1200)
    except subprocess.TimeoutExpired:
        _terminate_maintenance_process_tree(daily)
        raise
    finally:
        with _maintenance_process_lock:
            _maintenance_processes.discard(daily)
    from server.common.scheduler_validation import _etf_forward_payload

    machine_receipt = _etf_forward_payload(stdout)
    if machine_receipt is None:
        raise RuntimeError(
            "ETF daily command did not emit exactly one machine receipt"
        )
    return {
        "returncode": int(daily.returncode),
        "machine_receipt": dict(machine_receipt),
        "daily_stdout_tail": stdout.strip()[-1000:],
        "daily_stderr_tail": stderr.strip()[-1500:],
        "delivery_mode": "CONFIGURED_DATABASE_DIRECT",
        "promotion_stdout_tail": "",
        "promotion_stderr_tail": "",
    }


def maybe_run_etf_forward_daily(
    engine,
    *,
    now: datetime | None = None,
    runner=None,
) -> dict[str, Any]:
    """Run the delegated post-close ETF task on the QMT-owning Windows host."""
    current = now or datetime.now()
    task = _etf_forward_task(engine)
    if not task or not bool(task.get("enabled")):
        return {"status": "disabled_or_missing"}

    cron_text = str(task.get("cron_time") or "15:20")
    try:
        cron_hour, cron_minute = (
            int(part) for part in cron_text.split(":", 1)
        )
    except (TypeError, ValueError):
        cron_hour, cron_minute = 15, 20
    if (current.hour, current.minute) < (cron_hour, cron_minute):
        return {"status": "not_due"}
    if not _calendar_trade_day(engine, current):
        return {"status": "not_trade_day"}

    last_triggered = _coerce_datetime(task.get("last_triggered_at"))
    last_run = _coerce_datetime(task.get("last_run_at")) or last_triggered
    last_status = str(task.get("last_run_status") or "").lower()
    if last_triggered and last_triggered.date() == current.date():
        if last_status == "success":
            return {"status": "current"}
        if (
            last_status in {"failed", "timeout", "stopped"}
            and last_run
            and (current - last_run).total_seconds()
            < ETF_FORWARD_RETRY_MINUTES * 60
        ):
            return {"status": "retry_wait"}

    task_id = int(task["id"])
    if not _claim_bridge_task_run(
        engine,
        task,
        task_type=ETF_FORWARD_TASK_TYPE,
    ):
        return {"status": "already_running"}

    started = time.monotonic()
    started_at = datetime.now()
    execute = runner or _run_etf_forward_command
    try:
        command_result = execute()
        duration = int(time.monotonic() - started)
        envelope = {
            "executor": "windows_big_qmt_bridge",
            "trade_date": current.date().isoformat(),
            **command_result,
        }
        output = json.dumps(
            envelope,
            ensure_ascii=False,
            default=str,
        )
        from server.common.scheduler_validation import (
            scheduler_output_status,
            validate_scheduler_task_result,
        )

        status = scheduler_output_status(
            {"task_type": ETF_FORWARD_TASK_TYPE},
            output,
            return_code=int(command_result.get("returncode") or 0),
        ) or "failed"
        validation_message = ""
        if status == "success":
            validation = validate_scheduler_task_result(
                {"task_type": ETF_FORWARD_TASK_TYPE},
                engine=engine,
                started_at=started_at,
                now=current,
                output=output,
            )
            validation_message = validation.message
            if not validation.checked or not validation.ok:
                status = "failed"
        envelope["machine_receipt_status"] = status
        if validation_message:
            envelope["database_validation"] = validation_message
        output = json.dumps(envelope, ensure_ascii=False, default=str)
        update_scheduler_task(
            engine,
            task_id,
            {
                "last_run_status": status,
                "last_run_output": output[-5000:],
                "last_run_duration": duration,
            },
        )
        return {
            "status": status,
            "trade_date": current.date().isoformat(),
            "duration_seconds": duration,
            **command_result,
        }
    except Exception as exc:
        duration = int(time.monotonic() - started)
        update_scheduler_task(
            engine,
            task_id,
            {
                "last_run_status": "failed",
                "last_run_output": (
                    "executor=windows_big_qmt_bridge\n"
                    f"trade_date={current.date().isoformat()}\n"
                    f"error={exc}"
                )[-5000:],
                "last_run_duration": duration,
            },
        )
        return {
            "status": "error",
            "trade_date": current.date().isoformat(),
            "duration_seconds": duration,
            "error": str(exc),
        }


def _membership_snapshot_exists(
    engine, snapshot_date, *, decision_known_at: datetime | None = None,
) -> bool:
    if not _table_exists(engine, "qmt_membership_snapshot_run"):
        return False
    with engine.connect() as conn:
        count = conn.execute(
            text(
                """
                SELECT COUNT(*)
                  FROM qmt_membership_snapshot_run
                 WHERE snapshot_date = :snapshot_date
                   AND source = :source
                """
            ),
            {"snapshot_date": snapshot_date, "source": PROVIDER_ID},
        ).scalar()
    if not int(count or 0):
        return False
    from integrations.bigqmt.membership_snapshot import (
        verify_existing_membership_snapshot,
    )

    # A run marker alone does not prove that its immutable rows are intact.
    # Invalid rows must block the day, never trigger a mutable replacement.
    verify_existing_membership_snapshot(
        engine, snapshot_date=snapshot_date, decision_known_at=decision_known_at,
    )
    return True


def _freeze_reference_build(expected_build_sha: str = "") -> str:
    """Bind this consumer at startup; later HEAD changes cannot relabel it."""
    from integrations.bigqmt.reference import resolve_reference_build_sha

    checkout_sha = _git_head()
    build_sha = resolve_reference_build_sha(expected_build_sha or checkout_sha)
    if checkout_sha != build_sha:
        raise RuntimeError("QMT_REFERENCE_CHECKOUT_BUILD_CHANGED")
    return build_sha


def _assert_membership_runtime(engine, build_sha: str) -> None:
    from integrations.bigqmt.reference import resolve_reference_build_sha
    from server.common.qmt_edge_release_receipt import check_qmt_edge_release_activation
    from server.common.scheduler_runtime_health import check_qmt_windows_edge_identity

    expected = resolve_reference_build_sha(build_sha)
    if _git_head() != expected:
        raise RuntimeError("QMT_REFERENCE_CHECKOUT_BUILD_CHANGED")
    if (
        os.name == "nt"
        and str(os.environ.get("PROBIGA_CO_LOCATED_WINDOWS_QMT") or "").strip() == "1"
    ):
        from server.api.scheduler_runtime import _co_located_windows_qmt_ready

        co_ok, _co_reason = _co_located_windows_qmt_ready(engine, build_sha=expected)
        if not co_ok:
            raise RuntimeError("QMT_REFERENCE_RELEASE_NOT_ACTIVE")
        with engine.connect() as connection:
            ready, identity = check_qmt_windows_edge_identity(
                connection, expected_build_sha=expected,
            )
    else:
        with engine.connect() as connection:
            activated, _activation = check_qmt_edge_release_activation(
                connection, expected_build_sha=expected,
            )
            if not activated:
                raise RuntimeError("QMT_REFERENCE_RELEASE_NOT_ACTIVE")
            ready, identity = check_qmt_windows_edge_identity(
                connection, expected_build_sha=expected,
            )
    current = identity.get("current") or {}
    if not ready or str(current.get("host_name") or "").casefold() != socket.gethostname().casefold():
        raise RuntimeError("QMT_REFERENCE_EXECUTOR_IDENTITY_UNAVAILABLE")


def _run_membership_snapshot(engine, snapshot_date, *, expected_build_sha: str) -> dict[str, Any]:
    # Lazy import keeps the quote bridge's market-session startup light and
    # makes the QMT reference collector active only after the close.
    from integrations.bigqmt.membership_checkpoint import MembershipCaptureStore
    from tools.sync_bigqmt_reference import capture_to_store, publish_verified_capture

    with MembershipCaptureStore().locked() as store:
        _assert_membership_runtime(engine, expected_build_sha)
        capture = store.load(snapshot_date, expected_build_sha=expected_build_sha)
        if capture is None:
            capture = capture_to_store(
                engine, store=store, snapshot_date=snapshot_date,
                expected_build_sha=expected_build_sha,
            )
        _assert_membership_runtime(engine, expected_build_sha)
        result = publish_verified_capture(engine, capture, expected_build_sha=expected_build_sha)
        store.complete(capture, result["membership_publication_receipt"])
        return result


def _membership_pending_dates():
    from integrations.bigqmt.membership_checkpoint import MembershipCaptureStore

    return MembershipCaptureStore().pending_dates()


def maybe_sync_membership_snapshot(
    engine,
    *,
    expected_build_sha: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Capture today's immutable membership snapshot on the QMT-owning host."""
    from tools.sync_bigqmt_reference import (
        MEMBERSHIP_CLOSE_READY_TIME, _membership_decision_time,
        authoritative_closed_trade_date,
    )

    current = _membership_decision_time(now)
    task = _membership_snapshot_task(engine)
    if not task or not bool(task.get("enabled")):
        return {"status": "disabled_or_missing"}

    cron_text = str(task.get("cron_time") or "15:12")
    try:
        cron_hour, cron_minute = (int(part) for part in cron_text.split(":", 1))
    except (TypeError, ValueError):
        cron_hour, cron_minute = 15, 12
    target = authoritative_closed_trade_date(
        engine, now=current, close_ready_time=MEMBERSHIP_CLOSE_READY_TIME,
    )
    if not target:
        return {"status": "error", "error": "membership closed session is unavailable"}
    snapshot_date = datetime.strptime(target, "%Y-%m-%d").date()
    discovery_error = None
    try:
        pending = _membership_pending_dates()
    except Exception as exc:
        pending = []
        discovery_error = {"status": "error", "error": f"DATA_BLOCKED: pending membership inventory: {exc}"}
    # Older sessions can only be verified from their immutable capture. QMT's
    # current membership view cannot supply a missed historical partition.
    if (
        snapshot_date == current.date()
        and (current.hour, current.minute) < (cron_hour, cron_minute)
    ):
        return {"status": "not_due"}

    # A corrupt or incompatible old capture must remain visible without
    # consuming the only opportunity to observe today's mutable membership.
    targets = list(dict.fromkeys([snapshot_date, *pending]))
    results = []
    run_state = {"claimed": False}
    for target_date in targets:
        try:
            results.append(_sync_membership_snapshot_date(
                engine, task=task, snapshot_date=target_date, current=current,
                has_capture=target_date in pending, expected_build_sha=expected_build_sha,
                run_state=run_state,
            ))
            if not run_state["claimed"] and results[-1].get("status") == "already_running":
                return results[-1]
        except Exception as exc:
            results.append({"status": "error", "snapshot_date": target_date.isoformat(), "error": str(exc)})
    if discovery_error is not None:
        results.append(discovery_error)
    failed = any(item.get("status") == "error" for item in results)
    aggregate = results[0] if len(results) == 1 else {
        "status": "error" if failed else results[0]["status"],
        "snapshot_date": snapshot_date.isoformat(), "results": results,
        "backlog_status": "BLOCKED" if failed else "COMPLETE",
        "error": "one or more membership captures remain blocked" if failed else "",
    }
    # One lease covers every date, and is released only with this final compact
    # result. A completed old replay never opens a gap for a competing owner.
    if run_state["claimed"]:
        primary_status = results[0].get("status")
        backlog_errors = [item for item in results[1:] if item.get("status") == "error"]
        compact = {
            "executor": "windows_big_qmt_bridge", "snapshot_date": snapshot_date.isoformat(),
            "primary": results[0], "backlog_status": "BLOCKED" if backlog_errors else "COMPLETE",
            "backlog_failure_count": len(backlog_errors),
            "backlog_error_sample": [{"snapshot_date": item.get("snapshot_date"),
                                       "error": str(item.get("error") or "")[:160]}
                                      for item in backlog_errors[:6]],
        }
        update_scheduler_task(engine, int(task["id"]), {
            "last_run_status": "success" if primary_status in {"success", "current"} else "failed",
            "last_run_output": json.dumps(compact, ensure_ascii=False, default=str)[-5000:],
            "last_run_duration": sum(int(item.get("duration_seconds") or 0) for item in results),
        })
    return aggregate


def _sync_membership_snapshot_date(
    engine, *, task, snapshot_date, current, has_capture: bool, expected_build_sha: str,
    run_state: dict[str, bool],
) -> dict[str, Any]:
    """The single capture/replay path, independently fenced for each day."""

    with engine.connect() as conn:
        is_trade_day = conn.execute(
            text(
                """
                SELECT COUNT(*)
                  FROM si_trade_calendar
                 WHERE trade_date = :trade_date
                   AND trade_status = 1
                """
            ),
            {"trade_date": snapshot_date},
        ).scalar()
    if not bool(int(is_trade_day or 0)):
        return {"status": "not_trade_day"}
    validation_error = None
    try:
        if not has_capture and _membership_snapshot_exists(
            engine, snapshot_date, decision_known_at=current,
        ):
            return {
                "status": "current",
                "snapshot_date": snapshot_date.isoformat(),
            }
    except Exception as exc:
        validation_error = exc

    if not run_state["claimed"]:
        if not _claim_bridge_task_run(engine, task, task_type=MEMBERSHIP_SNAPSHOT_TASK_TYPE):
            return {"status": "already_running", "snapshot_date": snapshot_date.isoformat()}
        run_state["claimed"] = True

    started = time.monotonic()
    try:
        if validation_error is not None:
            raise RuntimeError(
                "DATA_BLOCKED: existing QMT membership snapshot failed "
                f"verification: {validation_error}"
            ) from validation_error
        if snapshot_date != current.date() and not has_capture:
            raise RuntimeError(
                "DATA_BLOCKED: QMT membership capture window is closed; "
                f"immutable snapshot {snapshot_date.isoformat()} is unavailable "
                "and current reference data cannot reconstruct it"
            )
        result = _run_membership_snapshot(
            engine, snapshot_date, expected_build_sha=expected_build_sha,
        )
        duration = int(time.monotonic() - started)
        return {
            "status": "success",
            "snapshot_date": snapshot_date.isoformat(),
            "duration_seconds": duration,
            **result,
        }
    except Exception as exc:
        duration = int(time.monotonic() - started)
        return {
            "status": "error",
            "snapshot_date": snapshot_date.isoformat(),
            "duration_seconds": duration,
            "error": str(exc),
        }


def _read_universe(engine) -> tuple[list[str], dict[str, str]]:
    target_date = datetime.now().date().isoformat()
    catalog, expected_codes = load_target_stock_catalog(
        engine,
        target_date=target_date,
        decision_known_at=datetime.now().replace(microsecond=0),
    )
    with engine.connect() as conn:
        rows = conn.execute(
            text(ACTIVE_UNIVERSE_SQL),
            {"batch_id": catalog.batch_id, "target_date": target_date},
        ).fetchall()
    codes: list[str] = []
    names: dict[str, str] = {}
    for raw_code, raw_name in rows:
        code = str(raw_code or "").strip().zfill(6)
        if not to_qmt_symbol(code):
            continue
        codes.append(code)
        names[code] = str(raw_name or "").strip()
    codes = list(dict.fromkeys(codes))
    if codes != expected_codes:
        raise RuntimeError(
            "BigQMT active universe differs from frozen independent QMT catalog"
        )
    return codes, names


def _read_tracked_codes(engine, limit: int) -> list[str]:
    queries: list[tuple[str, dict[str, Any]]] = [
        (
            "SELECT DISTINCT stock_code FROM st_user_portfolio "
            "WHERE stock_code IS NOT NULL AND stock_code <> '' ORDER BY stock_code",
            {},
        ),
        (
            "SELECT DISTINCT stock_code FROM st_sim_position "
            "WHERE status = 'holding' AND stock_code IS NOT NULL AND stock_code <> '' "
            "ORDER BY stock_code",
            {},
        ),
        (
            "SELECT stock_code FROM st_recommended_stocks "
            "WHERE pick_date = (SELECT MAX(pick_date) FROM st_recommended_stocks) "
            "AND stock_code IS NOT NULL AND stock_code <> '' LIMIT :limit",
            {"limit": max(20, int(limit))},
        ),
    ]
    result: list[str] = []
    for sql, params in queries:
        try:
            with engine.connect() as conn:
                rows = conn.execute(text(sql), params).fetchall()
        except Exception:
            continue
        for row in rows:
            code = str(row[0] or "").strip().zfill(6)
            if to_qmt_symbol(code):
                result.append(code)
    return list(dict.fromkeys(result))[: max(1, min(280, int(limit)))]


def _production_portfolio_url() -> str:
    explicit = os.environ.get("BIG_QMT_PORTFOLIO_CODES_URL", "").strip()
    if explicit:
        return explicit
    base = (
        os.environ.get("PROBIGA_PRODUCTION_BASE_URL", "").strip()
        or os.environ.get("PROBIGA_BASE_URL", "").strip()
    )
    if not base:
        host = remote_host()
        base = host if "://" in host else f"http://{host}"
    return f"{base.rstrip('/')}/api/portfolio/codes"


def _read_remote_portfolio_codes(limit: int) -> list[str]:
    """Keep production watchlist codes in the priority QMT snapshot rotation."""
    global _last_remote_portfolio_codes
    if not _env_bool("BIG_QMT_REMOTE_PORTFOLIO_ENABLED", True):
        return []
    request = urllib.request.Request(
        _production_portfolio_url(),
        headers={"Accept": "application/json", "User-Agent": "ProBigA-BigQMT-Bridge/1"},
    )
    timeout = max(1.0, float(os.environ.get("BIG_QMT_REMOTE_PORTFOLIO_TIMEOUT_SECONDS", "5")))
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            payload = json.loads(response.read().decode("utf-8"))
        raw_rows = payload.get("data", []) if isinstance(payload, dict) else []
        codes: list[str] = []
        for item in raw_rows:
            raw_code = item.get("stock_code") if isinstance(item, dict) else item
            code = str(raw_code or "").strip().zfill(6)
            if to_qmt_symbol(code):
                codes.append(code)
        _last_remote_portfolio_codes = list(dict.fromkeys(codes))[: max(1, min(280, int(limit)))]
    except Exception:
        # A temporary production/network failure must not drop previously
        # tracked production watchlist codes from the polling rotation.
        return list(_last_remote_portfolio_codes)
    return list(_last_remote_portfolio_codes)


def refresh_watchlist(engine, *, qmt_home: Path, tracked_limit: int) -> dict[str, Any]:
    universe, names = _read_universe(engine)
    remote_portfolio = _read_remote_portfolio_codes(tracked_limit)
    local_tracked = _read_tracked_codes(engine, tracked_limit)
    tracked = list(dict.fromkeys([*remote_portfolio, *local_tracked]))[
        : max(1, min(280, int(tracked_limit)))
    ]
    return {
        "universe": universe,
        "tracked": tracked,
        "remote_portfolio": remote_portfolio,
        "short_name_map": names,
    }


def _table_columns(engine, table_name: str) -> list[str]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = :table_name "
                "ORDER BY ORDINAL_POSITION"
            ),
            {"table_name": table_name},
        ).fetchall()
    return [str(row[0]) for row in rows]


def _table_exists(engine, table_name: str) -> bool:
    return bool(_table_columns(engine, table_name))


def _database_frame(engine, frame: pd.DataFrame) -> pd.DataFrame:
    with engine.connect() as conn:
        metadata = conn.execute(text(
            "SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE "
            "FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'sm_stock_current' "
            "ORDER BY ORDINAL_POSITION"
        )).mappings().all()
        unique_stock_key = conn.execute(text(
            "SELECT INDEX_NAME FROM information_schema.STATISTICS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'sm_stock_current' "
            "AND NON_UNIQUE = 0 GROUP BY INDEX_NAME "
            "HAVING COUNT(*) = 1 AND MIN(COLUMN_NAME) = 'stock_code' "
            "AND COUNT(SUB_PART) = 0"
        )).first()
    columns = [row["COLUMN_NAME"] for row in metadata if row["COLUMN_NAME"] != "id"]
    if not columns:
        raise RuntimeError("sm_stock_current does not exist")
    if not unique_stock_key:
        raise RuntimeError("sm_stock_current requires a unique full stock_code key")
    selected = [column for column in columns if column in frame.columns]
    required = {"stock_code", "price", "snapshot_at", "etl_sync_at"}
    if not required.issubset(selected):
        raise RuntimeError(f"sm_stock_current is missing required bridge columns: {sorted(required - set(selected))}")
    out = frame[selected].copy()
    if (
        out["stock_code"].isna().any()
        or not out["stock_code"].astype(str).str.fullmatch(r"[0-9]{6}").all()
        or out["stock_code"].duplicated().any()
    ):
        raise ValueError("QMT snapshot requires unique six-digit stock codes")
    # The production quote contract is DECIMAL(50,6). Bind exact decimal
    # values instead of binary-float artifacts such as 3.55e-15. The observed
    # Windows MySQL crash stack passes through decimal conversion warnings.
    column_contracts = {row["COLUMN_NAME"]: row for row in metadata}
    for column in ("price", "change", "change_pct", "volume", "amount"):
        if column in out:
            contract = column_contracts[column]
            if (contract["DATA_TYPE"], contract["NUMERIC_PRECISION"], contract["NUMERIC_SCALE"]) != ("decimal", 50, 6):
                raise RuntimeError(f"QMT quote column requires DECIMAL(50,6): {column}")
            out[column] = out[column].map(
                lambda value, field=column: _quote_decimal(value, field)
            )
    return out.astype(object).where(pd.notna(out), None)


def _quote_decimal(value: Any, field: str) -> Decimal:
    if isinstance(value, bool) or value is None:
        raise ValueError(f"invalid QMT quote numeric field: {field}")
    try:
        with localcontext() as context:
            context.prec = 60
            number = Decimal(str(value))
            if not number.is_finite() or abs(number) >= Decimal("1e44"):
                raise ValueError(f"QMT quote exceeds DECIMAL(50,6): {field}")
            if (field == "price" and number <= 0) or (
                field in {"volume", "amount"} and number < 0
            ):
                raise ValueError(f"invalid QMT quote numeric field: {field}")
            number = number.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)
            if field == "price" and number <= 0:
                raise ValueError("QMT quote price is below stored precision")
            if abs(number) >= Decimal("1e44"):
                raise ValueError(f"QMT quote exceeds DECIMAL(50,6): {field}")
            return abs(number) if not number else number
    except InvalidOperation as exc:
        raise ValueError(f"invalid QMT quote numeric field: {field}") from exc


def _upsert_current_rows(connection, frame: pd.DataFrame) -> None:
    """Update the unique stock key without deleting/recreating live rows."""
    columns = list(frame.columns)
    quoted = [quote_identifier(column) for column in columns]
    assignments = ",".join(
        f"{name}=incoming.{name}" for name, column in zip(quoted, columns)
        if column != "stock_code"
    )
    records = frame.to_dict(orient="records")
    for offset in range(0, len(records), 250):
        parameters = {}
        values = []
        for index, record in enumerate(records[offset:offset + 250]):
            binds = []
            for position, column in enumerate(columns):
                key = f"r{index}_c{position}"
                parameters[key] = record[column]
                binds.append(":" + key)
            values.append("(" + ",".join(binds) + ")")
        # Row aliases avoid MySQL's deprecated VALUES(column) warning path.
        statement = (
            "INSERT INTO sm_stock_current (" + ",".join(quoted) + ") VALUES "
            + ",".join(values) + " AS incoming ON DUPLICATE KEY UPDATE "
            + assignments
        )
        connection.execute(text(statement), parameters)


def _capture_limit_up_events(
    engine,
    frame: pd.DataFrame,
    *,
    now: datetime,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Derive event candidates from one validated live full-market snapshot."""

    global _limit_event_schema_checked, _limit_state_trade_date

    if not _limit_event_schema_checked:
        validate_limit_up_event_runtime(engine)
        _limit_event_schema_checked = True
    if _limit_state_trade_date != now.date():
        _limit_event_states.clear()
        _limit_event_states.update(
            _load_limit_event_states(engine, now.date())
        )
        _limit_state_trade_date = now.date()

    events: list[dict[str, Any]] = []
    next_states: dict[str, dict[str, Any]] = {}
    for row in frame.to_dict(orient="records"):
        code = str(row.get("stock_code") or "").strip().zfill(6)
        source_time = pd.to_datetime(row.get("source_time"), errors="coerce")
        if pd.isna(source_time):
            continue
        quote = {
            "stock_code": code,
            "short_name": str(row.get("short_name") or code),
            "snapshot_dt": source_time.to_pydatetime(),
            "qmt_timetag": source_time.strftime("%Y-%m-%d %H:%M:%S"),
            "price": row.get("price"),
            "pre_close": row.get("pre_close"),
            "bid_price": [row.get("bid1")],
            "bid_vol": [row.get("bid1_volume")],
            "ask_price": [row.get("ask1")],
            "ask_vol": [row.get("ask1_volume")],
            "stale": 0,
            "data_source": PROVIDER_ID,
        }
        derived, next_state = derive_limit_up_events(
            quote,
            _limit_event_states.get(code),
            now=now,
        )
        if next_state is not None:
            next_states[code] = next_state
        events.extend(derived)
    return events, next_states


def _load_limit_event_states(
    engine,
    trade_date: date,
) -> dict[str, dict[str, Any]]:
    """Recover the last observable lifecycle state after a bridge restart."""

    with engine.connect() as connection:
        rows = connection.execute(
            text(
                """
                WITH ranked AS (
                    SELECT
                        stock_code,
                        event_type,
                        event_at,
                        bid1_volume_raw,
                        ROW_NUMBER() OVER (
                          PARTITION BY stock_code
                          ORDER BY event_at DESC, event_id DESC
                        ) AS rn
                    FROM sm_limit_up_event
                    WHERE trade_date = :trade_date
                ),
                sealed_history AS (
                    SELECT stock_code, 1 AS ever_sealed
                    FROM sm_limit_up_event
                    WHERE trade_date = :trade_date
                      AND event_type IN ('SEAL', 'RESEAL')
                    GROUP BY stock_code
                )
                SELECT
                    latest.stock_code,
                    latest.event_type,
                    latest.event_at,
                    latest.bid1_volume_raw,
                    COALESCE(history.ever_sealed, 0) AS ever_sealed
                FROM ranked latest
                LEFT JOIN sealed_history history
                  ON history.stock_code = latest.stock_code
                WHERE latest.rn = 1
                LIMIT 1000
                """
            ),
            {"trade_date": trade_date},
        ).mappings().all()
    result = {}
    for row in rows:
        event_type = str(row.get("event_type") or "")
        sealed = event_type in {"SEAL", "RESEAL", "QUEUE_SNAPSHOT"}
        result[str(row.get("stock_code") or "").zfill(6)] = {
            "at_limit": event_type != "BREAK",
            "sealed": sealed,
            "ever_sealed": bool(row.get("ever_sealed")) or sealed,
            "bid1_volume_raw": row.get("bid1_volume_raw"),
            "last_queue_event_at": (
                row.get("event_at") if sealed else None
            ),
        }
    return result


def _insert_limit_up_events(connection, events: list[dict[str, Any]]) -> None:
    if not events:
        return
    statement = text(event_insert_sql())
    for offset in range(0, len(events), 500):
        connection.execute(
            statement,
            [dict(item) for item in events[offset : offset + 500]],
        )


def _replace_full_snapshot(
    connection,
    frame: pd.DataFrame,
    *,
    universe: list[str],
    limit_up_events: list[dict[str, Any]] | None = None,
) -> int:
    """Write FULL rows/events inside the caller's receipt publication transaction."""
    if frame.empty:
        raise ValueError("Big QMT full snapshot is empty")
    codes = frame["stock_code"].astype(str).drop_duplicates().tolist()
    if not set(codes) <= set(universe) or not connection.in_transaction():
        raise ValueError("Big QMT full publication requires its universe and transaction")
    delete_sql = text(
        "DELETE FROM sm_stock_current WHERE stock_code IN :universe AND stock_code NOT IN :stock_codes"
    ).bindparams(bindparam("universe", expanding=True), bindparam("stock_codes", expanding=True))
    _upsert_current_rows(connection, frame)
    connection.execute(delete_sql, {"universe": universe, "stock_codes": codes})
    _insert_limit_up_events(connection, limit_up_events or [])
    return int(len(frame))


def _replace_tracked_subset(engine, frame: pd.DataFrame, *, universe: list[str]) -> int:
    # A tracked observation cannot replace a row bound to a different FULL
    # receipt, or borrow that receipt's batch id for its newer values.
    if not frame.empty:
        frame = frame.loc[~frame['stock_code'].astype(str).isin(set(universe))].copy()
    if frame.empty:
        return 0
    frame = _database_frame(engine, frame)
    with engine.connect() as connection:
        with mysql_named_lock(engine, "probiga:stock_current", timeout_seconds=1, connection=connection):
            connection.commit()
            with connection.begin():
                _upsert_current_rows(connection, frame)
    return int(len(frame))


def _snapshot_token(payload: dict[str, Any]) -> str:
    return str(payload.get("generated_ts") or payload.get("generated_at") or payload.get("batch_id") or "")


def _read_snapshot_if_changed(
    kind: str,
    *,
    qmt_home: Path,
    max_age_seconds: float | None,
    tokens: dict[str, str],
) -> tuple[dict[str, Any], str]:
    path = bridge_paths(qmt_home)[kind]
    if not path.is_file():
        return {}, ""
    stat = path.stat()
    age = max(0.0, time.time() - stat.st_mtime)
    if max_age_seconds is not None and age > max_age_seconds:
        raise RuntimeError(f"Big QMT bridge file is stale: {path} age={age:.1f}s")
    file_token = f"{stat.st_mtime_ns}:{stat.st_size}"
    if tokens.get(f"{kind}_file") == file_token:
        return {}, file_token
    return read_snapshot(kind, qmt_home=qmt_home, max_age_seconds=max_age_seconds), file_token


def _replace_with_retry(
    temporary: Path,
    path: Path,
    *,
    retry_seconds: float = 2.0,
    retry_interval: float = 0.02,
) -> None:
    deadline = time.monotonic() + max(0.0, float(retry_seconds))
    while True:
        try:
            os.replace(temporary, path)
            return
        except OSError as exc:
            transient = isinstance(exc, PermissionError) or getattr(exc, "winerror", None) in {5, 32, 33}
            if not transient or time.monotonic() >= deadline:
                raise
            time.sleep(max(0.01, float(retry_interval)))


def _write_status(qmt_home: Path, payload: dict[str, Any]) -> None:
    payload = {
        **payload,
        "generated_ts": time.time(),
    }
    path = bridge_paths(qmt_home)["consumer_status"]
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, ensure_ascii=False, default=str, separators=(",", ":"))
        handle.flush()
        os.fsync(handle.fileno())
    _replace_with_retry(temporary, path)


def _timestamp_datetime(value: Any) -> datetime | None:
    try:
        return datetime.fromtimestamp(float(value)).replace(microsecond=0)
    except (TypeError, ValueError, OSError):
        return None


def _record_realtime_sync_receipt(
    connection,
    *,
    full_payload: dict[str, Any],
    full_file_token: str,
    heartbeat: dict[str, Any],
    expected_count: int,
    observed_count: int,
    coverage: float,
    published_at: datetime,
    capture_mode: str,
) -> dict[str, Any]:
    """Persist proof that the exact QMT file reached the current-quote table."""
    if not connection.in_transaction():
        raise RuntimeError("Big QMT receipt requires its FULL publication transaction")

    source_generated_at = _timestamp_datetime(
        full_payload.get("generated_ts")
    )
    heartbeat_at = _timestamp_datetime(heartbeat.get("updated_ts"))
    heartbeat_age = (
        max(0.0, (published_at - heartbeat_at).total_seconds())
        if heartbeat_at is not None
        else None
    )
    quality_status = (
        "PASS"
        if (
            source_generated_at is not None
            and heartbeat_at is not None
            and heartbeat_age is not None
            and heartbeat_age <= 30
            and str(heartbeat.get("status") or "").lower()
            in {"running", "busy"}
            and coverage >= float(
                os.environ.get("BIG_QMT_MIN_FULL_COVERAGE", "0.95")
            )
            and observed_count > 0
        )
        else "BLOCK"
    )
    source_snapshot_token = _snapshot_token(full_payload)
    receipt_payload = {
        "source_provider": PROVIDER_ID,
        "source_snapshot_token": source_snapshot_token,
        "source_full_file_token": full_file_token,
        "source_generated_at": source_generated_at,
        "heartbeat_at": heartbeat_at,
        "expected_count": expected_count,
        "observed_count": observed_count,
        "coverage": round(float(coverage), 8),
        "published_at": published_at,
        "capture_mode": capture_mode,
        "quality_status": quality_status,
    }
    receipt_id = hashlib.sha256(
        json.dumps(
            receipt_payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        ).encode("utf-8")
    ).hexdigest()[:32]
    evidence = {
        "strategy_status": heartbeat.get("status"),
        "heartbeat_age_seconds": heartbeat_age,
        "full_batch_id": full_payload.get("batch_id"),
        "full_quote_count": full_payload.get("quote_count"),
        "source_full_file_token": full_file_token,
    }
    connection.execute(
        text(
            """
            INSERT INTO st_qmt_realtime_sync_receipt_v2 (
                receipt_id, source_provider, source_snapshot_token,
                source_full_file_token, source_generated_at, heartbeat_at,
                expected_count, observed_count, coverage, published_at,
                capture_mode, quality_status, evidence_json, created_at
            )
            VALUES (
                :receipt_id, :source_provider, :source_snapshot_token,
                :source_full_file_token, :source_generated_at, :heartbeat_at,
                :expected_count, :observed_count, :coverage, :published_at,
                :capture_mode, :quality_status, :evidence_json, :created_at
            )
            ON DUPLICATE KEY UPDATE
                source_full_file_token=VALUES(source_full_file_token),
                heartbeat_at=VALUES(heartbeat_at),
                expected_count=VALUES(expected_count),
                observed_count=VALUES(observed_count),
                coverage=VALUES(coverage),
                published_at=VALUES(published_at),
                capture_mode=VALUES(capture_mode),
                quality_status=VALUES(quality_status),
                evidence_json=VALUES(evidence_json)
            """
        ),
        {
            "receipt_id": receipt_id,
            **receipt_payload,
            "evidence_json": json.dumps(
                evidence,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            ),
            "created_at": published_at,
        },
    )
    # Replaying the same source token updates the existing unique row without
    # replacing its primary key. Return that persisted identity, not a new hash.
    receipt_id = connection.execute(text(
        "SELECT receipt_id FROM st_qmt_realtime_sync_receipt_v2 "
        "WHERE source_provider=:source AND source_snapshot_token=:token"
    ), {"source": PROVIDER_ID, "token": source_snapshot_token}).scalar_one()
    return {
        "receipt_id": receipt_id,
        "source_batch_id": str(full_payload.get("batch_id") or ""),
        "source_snapshot_token": source_snapshot_token,
        "source_full_file_token": full_file_token,
        "source_generated_at": (
            source_generated_at.isoformat(sep=" ")
            if source_generated_at is not None
            else None
        ),
        "heartbeat_at": (
            heartbeat_at.isoformat(sep=" ")
            if heartbeat_at is not None
            else None
        ),
        "expected_count": expected_count,
        "observed_count": observed_count,
        "coverage": round(float(coverage), 8),
        "published_at": published_at.isoformat(sep=" "),
        "capture_mode": capture_mode,
        "quality_status": quality_status,
    }


def _publish_full_snapshot(engine, frame, *, universe, full_payload, full_file_token,
                           heartbeat, expected_count, observed_count, coverage, limit_up_events):
    """Make the FULL rows, events and exact receipt visible in one commit."""
    frame = _database_frame(engine, frame)
    validate_qmt_realtime_sync_receipt_runtime_schema(engine)
    with engine.connect() as connection:
        with mysql_named_lock(engine, "probiga:stock_current", timeout_seconds=1, connection=connection):
            connection.commit()
            with connection.begin():
                count = _replace_full_snapshot(connection, frame, universe=universe,
                                               limit_up_events=limit_up_events)
                # Sample after row DML, immediately before the receipt INSERT.
                # Success is confirmed only when the surrounding commit returns.
                receipt = _record_realtime_sync_receipt(connection,
                    full_payload=full_payload, full_file_token=full_file_token, heartbeat=heartbeat,
                    expected_count=expected_count, observed_count=observed_count, coverage=coverage,
                    published_at=datetime.now().replace(microsecond=0), capture_mode="LIVE_FORWARD")
    return count, receipt


def ingest_once(
    engine,
    *,
    qmt_home: Path,
    universe: list[str],
    tracked: list[str],
    short_name_map: dict[str, str],
    last_tokens: dict[str, Any] | None = None,
) -> dict[str, Any]:
    tokens = last_tokens if last_tokens is not None else {}
    max_age = float(os.environ.get("BIG_QMT_SNAPSHOT_MAX_AGE_SECONDS", "75"))
    freshness_required = _snapshot_freshness_required(engine)
    effective_max_age = max_age if freshness_required else None
    result: dict[str, Any] = {
        "status": "waiting_for_qmt_strategy",
        "source": PROVIDER_ID,
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "full_rows": 0,
        "tracked_rows": 0,
        "market_session": (
            "active" if freshness_required else "off_session"
        ),
        "freshness_required": freshness_required,
    }
    heartbeat = read_json(bridge_paths(qmt_home)["heartbeat"])

    full_payload, full_file_token = _read_snapshot_if_changed(
        "full",
        qmt_home=qmt_home,
        max_age_seconds=effective_max_age,
        tokens=tokens,
    )
    tracked_payload, tracked_file_token = _read_snapshot_if_changed(
        "tracked",
        qmt_home=qmt_home,
        max_age_seconds=effective_max_age,
        tokens=tokens,
    )
    universe_set = set(universe)
    tracked_set = set(tracked)

    # Validate both native envelopes before either publication can write data.
    # Old callback spool files must never enter the polling acquisition path.
    event_reference = _snapshot_freshness_reference() if freshness_required else None
    full_frame = native_snapshot_frame(
        full_payload, short_name_map=short_name_map,
        max_event_age_seconds=NATIVE_EVENT_MAX_AGE_SECONDS if freshness_required else None,
        freshness_reference=event_reference,
    )
    tracked_frame = native_snapshot_frame(
        tracked_payload, short_name_map=short_name_map,
        max_event_age_seconds=NATIVE_EVENT_MAX_AGE_SECONDS if freshness_required else None,
        freshness_reference=event_reference,
    )

    full_token = _snapshot_token(full_payload)
    if freshness_required and full_payload and full_token and full_token != tokens.get("full"):
        if universe_set and not full_frame.empty:
            full_frame = full_frame.loc[full_frame["stock_code"].isin(universe_set)].copy()
        expected = len(universe_set)
        actual = int(full_frame["stock_code"].nunique()) if not full_frame.empty else 0
        raw_quotes = full_payload.get("quotes")
        raw_codes = {
            str(code).strip().upper().split(".", 1)[0].zfill(6)
            for code in (raw_quotes if isinstance(raw_quotes, dict) else {})
        } & universe_set
        published_codes = (
            set(full_frame["stock_code"].astype(str))
            if not full_frame.empty
            else set()
        )
        # Only an explicitly observed native zero price is unpriced. Dropped
        # positive-price rows (bad provenance, timestamps or quantities) stay
        # in the eligible denominator instead of borrowing the suspension
        # allowance and inflating the coverage receipt.
        native_unpriced_codes = set()
        for symbol, tick in (raw_quotes.items() if isinstance(raw_quotes, dict) else ()):
            if not isinstance(tick, dict):
                continue
            raw_price = tick.get("lastPrice", tick.get("close"))
            if isinstance(raw_price, bool):
                continue
            try:
                native_price = Decimal(str(raw_price))
                observed_at = datetime.fromisoformat(str(tick.get("_probiga_observed_at") or ""))
                observed_before_publication = (
                    observed_at.tzinfo is None
                    and observed_at.timestamp() <= min(float(full_payload["generated_ts"]), time.time()) + 2.0
                )
            except (InvalidOperation, TypeError, ValueError, OSError, OverflowError):
                continue
            if (native_price.is_finite() and native_price == 0
                    and tick.get("_probiga_acquisition_method") == "ContextInfo.get_full_tick"
                    and observed_before_publication):
                native_unpriced_codes.add(str(symbol).strip().upper().split(".", 1)[0].zfill(6))
        unpriced_codes = sorted((raw_codes - published_codes) & native_unpriced_codes)
        invalid_codes = sorted(raw_codes - published_codes - set(unpriced_codes))
        missing_codes = sorted(universe_set - raw_codes)
        eligible_expected = max(0, expected - len(unpriced_codes))
        coverage = actual / max(eligible_expected, 1)
        unpriced_ratio = len(unpriced_codes) / max(expected, 1)
        required = min(1.0, max(0.50, float(os.environ.get("BIG_QMT_MIN_FULL_COVERAGE", "0.95"))))
        max_unpriced_ratio = min(
            0.25,
            max(
                0.0,
                float(os.environ.get("BIG_QMT_MAX_UNPRICED_RATIO", "0.10")),
            ),
        )
        coverage_details = {
            "full_received": actual,
            "full_expected": expected,
            "full_expected_catalog": expected,
            "full_expected_eligible": eligible_expected,
            "full_transport_received": len(raw_codes),
            "full_unpriced_count": len(unpriced_codes),
            "full_invalid_count": len(invalid_codes),
            "full_missing_transport_count": len(missing_codes),
            "full_unpriced_ratio": round(unpriced_ratio, 4),
            "full_coverage": round(coverage, 4),
            "full_unpriced_sample": unpriced_codes[:20],
            "full_invalid_sample": invalid_codes[:20],
            "full_missing_transport_sample": missing_codes[:20],
        }
        result.update(coverage_details)
        if expected <= 0:
            raise RuntimeError("cannot publish Big QMT snapshot because si_all_code is empty")
        if coverage < required or unpriced_ratio > max_unpriced_ratio:
            raise BigQmtDataQualityError(
                "Big QMT eligible snapshot coverage blocked: "
                f"{actual}/{eligible_expected} ({coverage:.1%}), "
                f"unpriced={len(unpriced_codes)}/{expected} "
                f"({unpriced_ratio:.1%})",
                details=coverage_details | {
                    "required_eligible_coverage": required,
                    "maximum_unpriced_ratio": max_unpriced_ratio,
                },
            )
        captured_at = datetime.now().replace(microsecond=0)
        limit_up_events, next_limit_states = _capture_limit_up_events(
            engine,
            full_frame,
            now=captured_at,
        )
        result["full_rows"], sync_receipt = _publish_full_snapshot(
            engine,
            full_frame,
            universe=universe,
            limit_up_events=limit_up_events,
            full_payload=full_payload,
            full_file_token=full_file_token,
            heartbeat=heartbeat,
            expected_count=eligible_expected,
            observed_count=actual,
            coverage=coverage,
        )
        _limit_event_states.update(next_limit_states)
        result["limit_up_event_rows"] = len(limit_up_events)
        tokens["full"] = full_token
        tokens["full_file"] = full_file_token
        tokens["full_sync_receipt"] = sync_receipt
        result["full_sync_receipt"] = sync_receipt
        result["status"] = "success"

    tracked_token = _snapshot_token(tracked_payload)
    if tracked_payload and tracked_token and tracked_token != tokens.get("tracked"):
        if tracked_set and not tracked_frame.empty:
            tracked_frame = tracked_frame.loc[tracked_frame["stock_code"].isin(tracked_set)].copy()
        # A cached post-close snapshot must not create fresh current rows or
        # Level-1 evidence. Repeated off-session restarts must perform no writes.
        if freshness_required and _table_exists(engine, "st_quote_event_v2"):
            live_frame, level1_receipt = level1_snapshot(
                tracked,
                qmt_home=qmt_home,
                now=datetime.now(),
                heartbeat_max_age_seconds=float(
                    os.environ.get("BIG_QMT_HEARTBEAT_MAX_AGE_SECONDS", "30")
                ),
                snapshot_max_age_seconds=float(
                    os.environ.get("BIG_QMT_LEVEL1_SNAPSHOT_MAX_AGE_SECONDS", "15")
                ),
                event_max_age_seconds=float(
                    os.environ.get("BIG_QMT_LEVEL1_EVENT_MAX_AGE_SECONDS", "15")
                ),
                max_ingress_seconds=float(
                    os.environ.get("BIG_QMT_LEVEL1_MAX_INGRESS_SECONDS", "15")
                ),
            )
            result["level1_receipt"] = level1_receipt
            quote_result = (
                persist_quote_events(
                    engine,
                    live_frame.to_dict(orient="records"),
                )
                if level1_receipt.get("status") == "PASS"
                and not live_frame.empty
                else {"received": 0, "inserted": 0}
            )
            result["quote_events_received"] = quote_result["received"]
            result["quote_events_inserted"] = quote_result["inserted"]
        elif not freshness_required:
            result["quote_events_skipped_off_session"] = int(len(tracked_frame))
        if freshness_required:
            result["tracked_rows"] = _replace_tracked_subset(engine, tracked_frame, universe=universe)
        tokens["tracked"] = tracked_token
        tokens["tracked_file"] = tracked_file_token
        result["status"] = "success"

    if (
        "full_sync_receipt" not in result
        and isinstance(tokens.get("full_sync_receipt"), dict)
    ):
        result["full_sync_receipt"] = dict(
            tokens["full_sync_receipt"]
        )
    if heartbeat:
        result["qmt_strategy_status"] = heartbeat.get("status")
        result["qmt_strategy_updated_at"] = heartbeat.get("updated_at")
        result["qmt_strategy_error"] = heartbeat.get("last_error") or ""
        heartbeat_ts = heartbeat.get("updated_ts")
        try:
            result["qmt_strategy_heartbeat_age_seconds"] = round(
                max(0.0, time.time() - float(heartbeat_ts)),
                1,
            )
        except (TypeError, ValueError):
            pass
    if result["status"] == "waiting_for_qmt_strategy" and (full_file_token or tracked_file_token):
        result["status"] = "idle"
    if not freshness_required and (full_file_token or tracked_file_token):
        result["status"] = "idle_market_closed"
    _write_status(qmt_home, result)
    return result


def sync_big_qmt_realtime(
    *,
    engine=None,
    codes: list[str] | None = None,
    tracked_limit: int = 280,
) -> dict[str, Any]:
    """Synchronously publish the latest standard-QMT spool snapshot.

    Explicit codes use a transactional subset replacement for low-latency UI
    refreshes.  An empty code list validates coverage and replaces the full
    market snapshot atomically.
    """
    engine = engine or create_batch_engine(future=True)
    qmt_home = resolve_big_qmt_home(required=True)
    assert qmt_home is not None
    watchlist = refresh_watchlist(engine, qmt_home=qmt_home, tracked_limit=tracked_limit)
    clean_codes = list(
        dict.fromkeys(
            str(code).strip().split(".", 1)[0].zfill(6)
            for code in (codes or [])
            if to_qmt_symbol(str(code).strip())
        )
    )
    if not clean_codes:
        return ingest_once(
            engine,
            qmt_home=qmt_home,
            universe=watchlist["universe"],
            tracked=watchlist["tracked"],
            short_name_map=watchlist["short_name_map"],
        )

    max_age = float(os.environ.get("BIG_QMT_SNAPSHOT_MAX_AGE_SECONDS", "75"))
    freshness_required = _snapshot_freshness_required(engine)
    effective_max_age = max_age if freshness_required else None
    full_payload = read_snapshot(
        "full",
        qmt_home=qmt_home,
        max_age_seconds=effective_max_age,
    )
    tracked_payload = read_snapshot(
        "tracked",
        qmt_home=qmt_home,
        max_age_seconds=effective_max_age,
    )
    event_reference = _snapshot_freshness_reference() if freshness_required else None
    frame = merge_snapshot_frames(
        native_snapshot_frame(
            full_payload, short_name_map=watchlist["short_name_map"],
            max_event_age_seconds=NATIVE_EVENT_MAX_AGE_SECONDS if freshness_required else None,
            freshness_reference=event_reference,
        ),
        native_snapshot_frame(
            tracked_payload, short_name_map=watchlist["short_name_map"],
            max_event_age_seconds=NATIVE_EVENT_MAX_AGE_SECONDS if freshness_required else None,
            freshness_reference=event_reference,
        ),
        prefer_latest_source_time=True,
    )
    frame = frame.loc[frame["stock_code"].isin(set(clean_codes))].copy() if not frame.empty else frame
    if frame.empty:
        raise RuntimeError("standard QMT bridge has no fresh quotes for the requested stocks")
    level1_receipt: dict[str, Any] | None = None
    if freshness_required and _table_exists(engine, "st_quote_event_v2"):
        live_frame, level1_receipt = level1_snapshot(
            clean_codes,
            qmt_home=qmt_home,
            now=datetime.now(),
        )
        if level1_receipt.get("status") == "PASS" and not live_frame.empty:
            persist_quote_events(
                engine,
                live_frame.to_dict(orient="records"),
            )
    written = _replace_tracked_subset(engine, frame, universe=watchlist['universe']) if freshness_required else 0
    result = {
        "status": "success" if freshness_required else "idle_market_closed",
        "source": PROVIDER_ID,
        "tracked_rows": written,
        "requested": len(clean_codes),
        "received": int(frame["stock_code"].nunique()),
        "market_session": "active" if freshness_required else "off_session",
        "quote_events_skipped_off_session": (
            0 if freshness_required else int(len(frame))
        ),
        "generated_at": datetime.now().isoformat(timespec="seconds"),
    }
    if level1_receipt is not None:
        result["level1_receipt"] = level1_receipt
    _write_status(qmt_home, result)
    return result


def _launch_maintenance_job(
    state: dict[str, Any],
    *,
    name: str,
    runner,
) -> bool:
    """Run one slow maintenance job without blocking quote ingestion.

    ETF and membership maintenance can take minutes.  They used to execute in
    the quote-consumer loop, leaving the sync receipt stale and prompting the
    supervisor to recycle an otherwise healthy bridge.  Keep a single daemon
    slot so those heavy jobs remain serialized while quote receipts continue.
    """
    existing = state.get("thread")
    if isinstance(existing, threading.Thread) and existing.is_alive():
        return False

    results = state.setdefault("results", {})
    results[name] = {
        "status": "running",
        "started_at": datetime.now().isoformat(timespec="seconds"),
    }

    def target() -> None:
        try:
            result = runner()
            if not isinstance(result, dict):
                result = {
                    "status": "error",
                    "error": "maintenance runner returned a non-object result",
                }
        except Exception as exc:
            result = {"status": "error", "error": str(exc)}
        results[name] = result
        state["active_name"] = None
        if result.get("status") in {"success", "failed", "error"}:
            print(
                json.dumps({name: result}, ensure_ascii=False, default=str),
                flush=True,
            )

    thread = threading.Thread(
        target=target,
        name=f"big-qmt-{name}",
        daemon=True,
    )
    state["thread"] = thread
    state["active_name"] = name
    try:
        thread.start()
    except Exception as exc:
        state["thread"] = None
        state["active_name"] = None
        results[name] = {"status": "error", "error": str(exc)}
        return False
    return True


def _run_maintenance_with_fresh_engine(runner) -> dict[str, Any]:
    """Give a background maintenance job an isolated SQLAlchemy pool."""
    maintenance_engine = create_batch_engine(future=True)
    try:
        return runner(maintenance_engine)
    finally:
        dispose = getattr(maintenance_engine, "dispose", None)
        if callable(dispose):
            dispose()


def _launch_due_maintenance_jobs(
    state: dict[str, Any],
    *,
    last_checks: dict[str, float],
    jobs: list[tuple[str, float, Any]],
    now: float,
) -> None:
    """Offer the single worker to the longest-waiting due job first.

    A slow ETF attempt can exceed its own polling interval. Fixed ETF-first
    ordering would then reclaim the worker on every completion and prevent
    the time-sensitive membership snapshot from ever starting.
    """
    for name, interval, runner in sorted(
        jobs, key=lambda item: last_checks.get(item[0], 0.0),
    ):
        if now - last_checks.get(name, 0.0) < interval:
            continue
        if _launch_maintenance_job(state, name=name, runner=runner):
            last_checks[name] = now


def _shutdown_maintenance_job(
    state: dict[str, Any],
    *,
    wait_seconds: float = 15.0,
) -> None:
    _terminate_active_maintenance_processes()
    thread = state.get("thread")
    if isinstance(thread, threading.Thread) and thread.is_alive():
        thread.join(max(0.0, float(wait_seconds)))


def run_daemon(*, qmt_home: Path, poll_seconds: float, tracked_limit: int,
               expected_build_sha: str = "") -> int:
    reference_build_sha = _freeze_reference_build(expected_build_sha)
    engine = create_batch_engine(future=True)
    stopped = False

    def request_stop(_signum, _frame):
        nonlocal stopped
        stopped = True

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, request_stop)

    watchlist = refresh_watchlist(engine, qmt_home=qmt_home, tracked_limit=tracked_limit)
    last_watchlist_refresh = time.monotonic()
    last_membership_result: dict[str, Any] = {}
    last_etf_forward_result: dict[str, Any] = {}
    maintenance_state: dict[str, Any] = {"results": {}}
    last_maintenance_checks: dict[str, float] = {}
    last_tokens: dict[str, str] = {}
    while not stopped:
        try:
            interval = max(10.0, float(os.environ.get("BIG_QMT_WATCHLIST_REFRESH_SECONDS", "30")))
            if time.monotonic() - last_watchlist_refresh >= interval:
                watchlist = refresh_watchlist(engine, qmt_home=qmt_home, tracked_limit=tracked_limit)
                last_watchlist_refresh = time.monotonic()
            result = ingest_once(
                engine,
                qmt_home=qmt_home,
                universe=watchlist["universe"],
                tracked=watchlist["tracked"],
                short_name_map=watchlist["short_name_map"],
                last_tokens=last_tokens,
            )
            if result.get("freshness_required"):
                _live_frame, level1_receipt = level1_snapshot(
                    watchlist["tracked"],
                    qmt_home=qmt_home,
                    now=datetime.now(),
                )
                result["level1_receipt"] = level1_receipt
            # Publish the first quote receipt before any optional slow job.
            # A post-close ETF run can take several minutes; running it before
            # ingest made a healthy cold consumer look dead to the supervisor.
            etf_check_seconds = max(
                30.0,
                float(
                    os.environ.get(
                        "BIG_QMT_ETF_FORWARD_CHECK_SECONDS",
                        "60",
                    )
                ),
            )
            membership_check_seconds = max(
                60.0,
                float(os.environ.get("BIG_QMT_MEMBERSHIP_CHECK_SECONDS", "300")),
            )
            _launch_due_maintenance_jobs(
                maintenance_state,
                last_checks=last_maintenance_checks,
                now=time.monotonic(),
                jobs=[
                    (
                        "etf_forward_daily", etf_check_seconds,
                        lambda: _run_maintenance_with_fresh_engine(
                            maybe_run_etf_forward_daily,
                        ),
                    ),
                    (
                        "membership_snapshot", membership_check_seconds,
                        lambda: _run_maintenance_with_fresh_engine(
                            lambda maintenance_engine: maybe_sync_membership_snapshot(
                                maintenance_engine,
                                expected_build_sha=reference_build_sha,
                            ),
                        ),
                    ),
                ],
            )
            maintenance_results = maintenance_state.get("results", {})
            if isinstance(maintenance_results, dict):
                last_etf_forward_result = dict(
                    maintenance_results.get("etf_forward_daily") or {}
                )
                last_membership_result = dict(
                    maintenance_results.get("membership_snapshot") or {}
                )
            if last_membership_result:
                result["membership_snapshot"] = last_membership_result
            if last_etf_forward_result:
                result["etf_forward_daily"] = last_etf_forward_result
            if last_membership_result or last_etf_forward_result:
                _write_status(qmt_home, result)
            if result.get("status") == "success":
                print(json.dumps(result, ensure_ascii=False, default=str), flush=True)
        except BigQmtDataQualityError as exc:
            error = {
                "status": "data_quality_block",
                "quality_status": "BLOCK",
                "recovery_owner": "DATA_QUALITY",
                "source": PROVIDER_ID,
                "error": str(exc),
                "coverage": exc.details,
                "generated_at": datetime.now().isoformat(timespec="seconds"),
            }
            _write_status(qmt_home, error)
            print(json.dumps(error, ensure_ascii=False), file=sys.stderr, flush=True)
        except Exception as exc:
            error = {
                "status": "error",
                "source": PROVIDER_ID,
                "error": str(exc),
                "generated_at": datetime.now().isoformat(timespec="seconds"),
            }
            _write_status(qmt_home, error)
            print(json.dumps(error, ensure_ascii=False), file=sys.stderr, flush=True)
        time.sleep(max(0.2, poll_seconds))
    _shutdown_maintenance_job(maintenance_state)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the standard QMT quote bridge consumer")
    parser.add_argument("--install-strategy", action="store_true")
    parser.add_argument(
        "--install-only",
        action="store_true",
        help="Install and hash-verify the exact strategy source, then exit.",
    )
    parser.add_argument("--expected-build-sha", default="")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--poll-seconds", type=float, default=1.0)
    parser.add_argument("--tracked-limit", type=int, default=280)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    if args.install_only and not args.install_strategy:
        parser.error("--install-only requires --install-strategy")
    if args.install_only and not args.expected_build_sha:
        parser.error("--install-only requires --expected-build-sha")

    qmt_home = resolve_big_qmt_home(required=True)
    assert qmt_home is not None
    installed_path = None
    if args.install_only:
        result = install_strategy_release(
            qmt_home=qmt_home,
            expected_build_sha=args.expected_build_sha,
        )
        print(
            # Windows PowerShell 5 decodes captured native stdout with its
            # legacy console code page.  Keep this machine-readable release
            # receipt ASCII-only so a Chinese QMT installation path cannot be
            # corrupted before the atomic UI reloader validates it.
            json.dumps(result, ensure_ascii=True, sort_keys=True)
            if args.json
            else result,
            flush=True,
        )
        return 0
    if args.install_strategy:
        installed_path = install_qmt_strategy(qmt_home=qmt_home)

    if args.once:
        engine = create_batch_engine(future=True)
        watchlist = refresh_watchlist(
            engine,
            qmt_home=qmt_home,
            tracked_limit=args.tracked_limit,
        )
        result = ingest_once(
            engine,
            qmt_home=qmt_home,
            universe=watchlist["universe"],
            tracked=watchlist["tracked"],
            short_name_map=watchlist["short_name_map"],
        )
        if installed_path:
            result["installed_strategy"] = str(installed_path)
        print(json.dumps(result, ensure_ascii=False, default=str) if args.json else result)
        return 0

    if installed_path:
        print(f"Installed QMT strategy: {installed_path}", flush=True)
    try:
        return run_daemon(
            qmt_home=qmt_home,
            poll_seconds=max(0.2, args.poll_seconds),
            tracked_limit=max(1, min(280, args.tracked_limit)),
            expected_build_sha=args.expected_build_sha,
        )
    finally:
        _terminate_active_maintenance_processes()


if __name__ == "__main__":
    raise SystemExit(main())
