# -*- coding: utf-8 -*-
"""Transactional SQLite WAL store for ProBigA Panoramic Command Center.

Stores multi-host telemetry, sanitized AI usage rollups, managed single/dual-AI
sessions, verifiable checklists, unified messages, and per-provider delivery
receipts without requiring privileged MySQL DDL at runtime.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from typing import Any
import uuid

from server.common.trading_day_store import journal_runtime_root


CHINA = timezone(timedelta(hours=8))
_DB_FILENAME = "command-center-v1.sqlite3"
_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,96}$")
_MAX_EVENTS = 2000
_MAX_HOSTS = 32
_MAX_JSON_BYTES = 128_000
_HOST_STALE_SECONDS = 75.0
_HOST_OFFLINE_SECONDS = 180.0

VALID_MODES = frozenset({"both", "gemini", "gpt"})
VALID_PROVIDERS = frozenset({"gemini", "gpt"})
VALID_TARGETS = frozenset({"gemini", "gpt", "both"})
VALID_OWNERS = frozenset({"gpt", "gemini", "joint"})
VALID_CHECKLIST_STATES = frozenset({"PENDING", "ACTIVE", "DONE", "BLOCKED"})
VALID_WRITE_OWNERS = frozenset({"none", "gemini", "gpt"})
VALID_BIZ_STATUSES = frozenset({"OK", "WARN", "ERROR", "UNKNOWN"})

# Secret scrubber applied to all persisted summaries/quotes/suggestions.
_SECRET_RE = re.compile(
    r"-----BEGIN [\w ]*PRIVATE KEY-----"
    r"|(?<![A-Za-z0-9_])(?:gh[pousr]_|github_pat_|AIza|sk-)[\w-]{16,}"
    r"|://[^/\s:@]+:[^/\s@]+@"
    r"|bearer\s+[\w./+=-]{8,}"
    r"|(?:password|passwd|api_key|token|client_secret)['\"]?\s*[:=]\s*['\"]?"
    r"(?!os\.(?:environ|getenv)\b)[\w./+=-]{8,}",
    re.I,
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS cc_host (
    host_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    role TEXT NOT NULL,
    platform TEXT NOT NULL DEFAULT 'linux',
    biz_status TEXT NOT NULL DEFAULT 'UNKNOWN',
    biz_summary TEXT NOT NULL DEFAULT '',
    cpu_pct REAL,
    mem_pct REAL,
    disk_free_gb REAL,
    disk_used_pct REAL,
    version_sha TEXT,
    version_match INTEGER,
    processes_json TEXT NOT NULL DEFAULT '[]',
    worktrees_json TEXT NOT NULL DEFAULT '[]',
    meta_json TEXT NOT NULL DEFAULT '{}',
    last_heartbeat_at REAL NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS cc_usage_snapshot (
    source_key TEXT PRIMARY KEY,
    collected_at REAL NOT NULL,
    sources_json TEXT NOT NULL DEFAULT '[]',
    quotas_json TEXT NOT NULL DEFAULT '[]',
    daily_tokens_json TEXT NOT NULL DEFAULT '[]',
    models_json TEXT NOT NULL DEFAULT '[]',
    summary_json TEXT NOT NULL DEFAULT '{}',
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS cc_desktop_snapshot (
    source_key TEXT PRIMARY KEY,
    collected_at REAL NOT NULL,
    sessions_json TEXT NOT NULL DEFAULT '[]',
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS cc_session (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    goal TEXT NOT NULL,
    mode TEXT NOT NULL,
    known_total INTEGER NOT NULL DEFAULT 0,
    stage_text TEXT NOT NULL DEFAULT '已创建',
    status TEXT NOT NULL DEFAULT 'ACTIVE',
    gemini_session_id TEXT,
    gpt_thread_id TEXT,
    source_external_id TEXT,
    gemini_session_mode TEXT NOT NULL DEFAULT 'managed',
    gpt_session_mode TEXT NOT NULL DEFAULT 'managed',
    gemini_role TEXT NOT NULL DEFAULT '独立分析与审查',
    gpt_role TEXT NOT NULL DEFAULT '执行与验证',
    write_owner TEXT NOT NULL DEFAULT 'none',
    worktree_path TEXT,
    auto_continue_enabled INTEGER NOT NULL DEFAULT 0,
    auto_max_rounds INTEGER NOT NULL DEFAULT 5,
    auto_used_rounds INTEGER NOT NULL DEFAULT 0,
    auto_budget_minutes INTEGER NOT NULL DEFAULT 30,
    auto_started_at REAL,
    auto_stop_reason TEXT,
    scope_changes_json TEXT NOT NULL DEFAULT '[]',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS cc_checklist_item (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES cc_session(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    title TEXT NOT NULL,
    owner TEXT NOT NULL DEFAULT 'joint',
    state TEXT NOT NULL DEFAULT 'PENDING',
    evidence_note TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_cc_checklist_session ON cc_checklist_item(session_id, ordinal);

CREATE TABLE IF NOT EXISTS cc_message (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES cc_session(id) ON DELETE CASCADE,
    sender TEXT NOT NULL,
    target TEXT,
    content TEXT NOT NULL,
    tag TEXT NOT NULL DEFAULT '',
    quote_message_id TEXT,
    quote_preview TEXT,
    is_continue_suggestion INTEGER NOT NULL DEFAULT 0,
    next_action_suggestion TEXT,
    requires_decision INTEGER NOT NULL DEFAULT 0,
    stop_reason TEXT,
    idempotency_key TEXT UNIQUE,
    tokens_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_cc_message_session ON cc_message(session_id, created_at);

CREATE TABLE IF NOT EXISTS cc_delivery (
    id TEXT PRIMARY KEY,
    message_id TEXT NOT NULL REFERENCES cc_message(id) ON DELETE CASCADE,
    session_id TEXT NOT NULL REFERENCES cc_session(id) ON DELETE CASCADE,
    provider TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'QUEUED',
    generation INTEGER NOT NULL DEFAULT 0,
    worker_id TEXT,
    lease_expires_at REAL NOT NULL DEFAULT 0,
    provider_session_id TEXT,
    turn_id TEXT,
    progress_text TEXT NOT NULL DEFAULT '',
    steps_json TEXT NOT NULL DEFAULT '[]',
    reply_message_id TEXT,
    error_message TEXT,
    elapsed_ms INTEGER,
    created_at REAL NOT NULL,
    started_at REAL,
    completed_at REAL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_cc_delivery_queue ON cc_delivery(status, provider, created_at);
CREATE INDEX IF NOT EXISTS ix_cc_delivery_session ON cc_delivery(session_id, provider, status);
CREATE UNIQUE INDEX IF NOT EXISTS ux_cc_delivery_msg_provider ON cc_delivery(message_id, provider);

CREATE TABLE IF NOT EXISTS cc_event (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL,
    session_id TEXT,
    provider TEXT,
    host_id TEXT,
    payload_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);
"""


def redact_text(value: str | None, limit: int = 8000) -> str:
    if not value:
        return ""
    cleaned = _SECRET_RE.sub("[REDACTED]", str(value))
    return cleaned[:limit]


def _pack(value: Any, *, max_bytes: int = _MAX_JSON_BYTES) -> str:
    raw = json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    if len(raw.encode("utf-8")) > max_bytes:
        raise ValueError("payload exceeds maximum serialized size")
    return raw


def _unpack(value: str | None, default: Any) -> Any:
    if not value:
        return default
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return default


def _valid_id(value: str, label: str = "identifier") -> str:
    if not isinstance(value, str) or not _ID_RE.fullmatch(value):
        raise ValueError(f"invalid {label}")
    return value


def _clean_text(value: Any, limit: int, *, required: bool = False) -> str:
    text_val = redact_text(str(value or "").strip(), limit)
    if required and not text_val:
        raise ValueError("required text field cannot be blank")
    return text_val


_MAX_EPOCH = 4_102_444_800.0  # 2100-01-01T00:00:00Z


def _safe_epoch(raw: Any, fallback: float) -> float:
    if raw is None or raw == "" or isinstance(raw, bool):
        return fallback
    try:
        val = float(raw)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("timestamp out of valid range [0, 2100-01-01]") from exc
    if not math.isfinite(val) or not (0.0 <= val <= _MAX_EPOCH):
        raise ValueError("timestamp out of valid range [0, 2100-01-01]")
    return val


def iso_ts(epoch: float | None) -> str | None:
    if epoch is None:
        return None
    try:
        val = float(epoch)
        if not (0.0 < val <= _MAX_EPOCH):
            return None
        return datetime.fromtimestamp(val, tz=CHINA).isoformat(timespec="seconds")
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def resolve_db_path(explicit: str | Path | None = None) -> Path:
    if explicit is not None:
        path = Path(explicit).expanduser().resolve()
    else:
        configured = os.environ.get("PROBIGA_COMMAND_CENTER_DB", "").strip()
        if configured:
            path = Path(configured).expanduser().resolve()
        else:
            root = journal_runtime_root()
            path = root / _DB_FILENAME
    path.parent.mkdir(parents=True, exist_ok=True)
    if os.name != "nt":
        try:
            os.chmod(path.parent, 0o700)
        except OSError:
            pass
    return path


def _ensure_private_file(path: Path) -> None:
    if path.is_symlink():
        raise OSError("command center database must not be a symlink")
    if not path.exists():
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(path, flags, 0o600)
        except FileExistsError:
            pass
        else:
            os.close(fd)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise OSError("command center database must be a regular single-link file")


@contextmanager
def _connect(path: str | Path | None = None, *, write: bool = False):
    db_path = resolve_db_path(path)
    if write or not db_path.is_file():
        _ensure_private_file(db_path)
    con = sqlite3.connect(str(db_path), timeout=5.0)
    con.row_factory = sqlite3.Row
    try:
        con.execute("PRAGMA foreign_keys=ON")
        if write:
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("PRAGMA synchronous=FULL")
            con.execute("BEGIN IMMEDIATE")
        else:
            con.execute("BEGIN")
        yield con
        con.commit()
    except BaseException:
        con.rollback()
        raise
    finally:
        con.close()


def initialize(path: str | Path | None = None) -> Path:
    db_path = resolve_db_path(path)
    _ensure_private_file(db_path)
    con = sqlite3.connect(str(db_path), timeout=5.0)
    try:
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA synchronous=FULL")
        con.execute("PRAGMA foreign_keys=ON")
        con.executescript(_SCHEMA)
        cols = {r[1] for r in con.execute("PRAGMA table_info(cc_session)").fetchall()}
        if "source_external_id" not in cols:
            con.execute("ALTER TABLE cc_session ADD COLUMN source_external_id TEXT")
        con.execute(
            "UPDATE cc_session SET source_external_id=gpt_thread_id "
            "WHERE source_external_id IS NULL AND gpt_session_mode='desktop_attached' AND gpt_thread_id IS NOT NULL"
        )
        con.commit()
    finally:
        con.close()
    return db_path


def _emit(
    con: sqlite3.Connection,
    event_type: str,
    *,
    session_id: str | None = None,
    provider: str | None = None,
    host_id: str | None = None,
    payload: dict[str, Any] | None = None,
    now: float | None = None,
) -> int:
    ts = now if now is not None else time.time()
    cur = con.execute(
        "INSERT INTO cc_event(event_type, session_id, provider, host_id, payload_json, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (event_type, session_id, provider, host_id, _pack(payload or {}), ts),
    )
    seq = int(cur.lastrowid or 0)
    if seq > _MAX_EVENTS and seq % 100 == 0:
        con.execute("DELETE FROM cc_event WHERE seq <= ?", (seq - _MAX_EVENTS,))
    return seq


# ---------------------------------------------------------------------------
# Host Telemetry & Usage Snapshots
# ---------------------------------------------------------------------------


def upsert_host_heartbeat(
    path: str | Path | None,
    payload: dict[str, Any],
    *,
    now: float | None = None,
) -> dict[str, Any]:
    initialize(path)
    ts = now if now is not None else time.time()
    host_id = _valid_id(str(payload.get("host_id") or "").strip(), "host_id")
    display_name = _clean_text(payload.get("display_name") or host_id, 120, required=True)
    role = _clean_text(payload.get("role") or "未分配角色", 160, required=True)
    platform = _clean_text(payload.get("platform") or "linux", 32) or "linux"
    biz_status = str(payload.get("biz_status") or "UNKNOWN").upper()
    if biz_status not in VALID_BIZ_STATUSES:
        biz_status = "UNKNOWN"
    biz_summary = _clean_text(payload.get("biz_summary") or "", 400)

    def _opt_float(key: str, low: float = 0.0, high: float = 1e9) -> float | None:
        raw = payload.get(key)
        if raw is None or raw == "":
            return None
        val = float(raw)
        if not (low <= val <= high):
            raise ValueError(f"{key} out of bounds")
        return round(val, 2)

    cpu_pct = _opt_float("cpu_pct", 0.0, 100.0)
    mem_pct = _opt_float("mem_pct", 0.0, 100.0)
    disk_free_gb = _opt_float("disk_free_gb", 0.0, 1_000_000.0)
    disk_used_pct = _opt_float("disk_used_pct", 0.0, 100.0)
    version_sha = _clean_text(payload.get("version_sha") or "", 64) or None
    vm = payload.get("version_match")
    version_match = None if vm is None else (1 if bool(vm) else 0)

    processes = payload.get("processes") if isinstance(payload.get("processes"), list) else []
    safe_processes = [
        {
            "name": _clean_text(p.get("name"), 80),
            "running": bool(p.get("running")),
            "detail": _clean_text(p.get("detail"), 200),
        }
        for p in processes[:20]
        if isinstance(p, dict) and p.get("name")
    ]
    worktrees = payload.get("worktrees") if isinstance(payload.get("worktrees"), list) else []
    safe_worktrees = [
        {
            "name": _clean_text(w.get("name"), 120),
            "branch": _clean_text(w.get("branch"), 120),
            "dirty": bool(w.get("dirty")),
            "owner": _clean_text(w.get("owner"), 40),
        }
        for w in worktrees[:24]
        if isinstance(w, dict) and w.get("name")
    ]
    meta = payload.get("meta") if isinstance(payload.get("meta"), dict) else {}
    safe_meta = {
        _clean_text(k, 60): _clean_text(v, 240)
        for k, v in list(meta.items())[:20]
    }
    raw_hb = payload.get("heartbeat_at")
    heartbeat_at = _safe_epoch(raw_hb, ts)
    if heartbeat_at > ts + 120:
        heartbeat_at = ts

    with _connect(path, write=True) as con:
        existing = con.execute("SELECT COUNT(*) FROM cc_host").fetchone()[0]
        is_known = con.execute("SELECT 1 FROM cc_host WHERE host_id=?", (host_id,)).fetchone()
        if not is_known and existing >= _MAX_HOSTS:
            raise ValueError("host registry limit reached")
        con.execute(
            """
            INSERT INTO cc_host (
                host_id, display_name, role, platform, biz_status, biz_summary,
                cpu_pct, mem_pct, disk_free_gb, disk_used_pct, version_sha, version_match,
                processes_json, worktrees_json, meta_json, last_heartbeat_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(host_id) DO UPDATE SET
                display_name=excluded.display_name,
                role=excluded.role,
                platform=excluded.platform,
                biz_status=excluded.biz_status,
                biz_summary=excluded.biz_summary,
                cpu_pct=excluded.cpu_pct,
                mem_pct=excluded.mem_pct,
                disk_free_gb=excluded.disk_free_gb,
                disk_used_pct=excluded.disk_used_pct,
                version_sha=excluded.version_sha,
                version_match=excluded.version_match,
                processes_json=excluded.processes_json,
                worktrees_json=excluded.worktrees_json,
                meta_json=excluded.meta_json,
                last_heartbeat_at=CASE
                    WHEN excluded.last_heartbeat_at > 0 THEN excluded.last_heartbeat_at
                    ELSE cc_host.last_heartbeat_at
                END,
                updated_at=excluded.updated_at
            """,
            (
                host_id, display_name, role, platform, biz_status, biz_summary,
                cpu_pct, mem_pct, disk_free_gb, disk_used_pct, version_sha, version_match,
                _pack(safe_processes), _pack(safe_worktrees), _pack(safe_meta),
                heartbeat_at, ts,
            ),
        )
        if biz_status in ("WARN", "ERROR"):
            _emit(
                con,
                "host_biz_alert",
                host_id=host_id,
                payload={"biz_status": biz_status, "biz_summary": biz_summary},
                now=ts,
            )
    return {"host_id": host_id, "updated_at": iso_ts(ts)}


def register_host_node(
    path: str | Path | None,
    *,
    host_id: str,
    display_name: str,
    role: str,
    platform: str = "linux",
) -> dict[str, Any]:
    return upsert_host_heartbeat(
        path,
        {
            "host_id": host_id,
            "display_name": display_name,
            "role": role,
            "platform": platform,
            "biz_status": "UNKNOWN",
            "biz_summary": "已登记节点，等待首次心跳上报",
            "heartbeat_at": 0.0,
        },
    )


def list_hosts(path: str | Path | None, *, now: float | None = None) -> list[dict[str, Any]]:
    initialize(path)
    ts = now if now is not None else time.time()
    with _connect(path) as con:
        rows = con.execute("SELECT * FROM cc_host ORDER BY host_id").fetchall()
    result: list[dict[str, Any]] = []
    for row in rows:
        hb = float(row["last_heartbeat_at"] or 0.0)
        age = max(0.0, ts - hb) if hb > 0 else None
        if age is None:
            conn_state = "NEVER_SEEN"
        elif age <= _HOST_STALE_SECONDS:
            conn_state = "ONLINE"
        elif age <= _HOST_OFFLINE_SECONDS:
            conn_state = "STALE"
        else:
            conn_state = "OFFLINE"
        result.append(
            {
                "host_id": row["host_id"],
                "display_name": row["display_name"],
                "role": row["role"],
                "platform": row["platform"],
                "connection_state": conn_state,
                "heartbeat_age_seconds": round(age, 1) if age is not None else None,
                "last_heartbeat_at": iso_ts(hb),
                "biz_status": row["biz_status"] if conn_state == "ONLINE" else (
                    "UNKNOWN" if conn_state == "NEVER_SEEN" else "ERROR"
                ),
                "raw_biz_status": row["biz_status"],
                "biz_summary": row["biz_summary"],
                "cpu_pct": row["cpu_pct"],
                "mem_pct": row["mem_pct"],
                "disk_free_gb": row["disk_free_gb"],
                "disk_used_pct": row["disk_used_pct"],
                "version_sha": row["version_sha"],
                "version_match": None if row["version_match"] is None else bool(row["version_match"]),
                "processes": _unpack(row["processes_json"], []),
                "worktrees": _unpack(row["worktrees_json"], []),
                "meta": _unpack(row["meta_json"], {}),
            }
        )
    return result


def _opt_num(val: Any, *, integer: bool = False, low: float = -1e15, high: float = 1e15) -> int | float | None:
    if val is None or val == "" or isinstance(val, bool):
        return None
    try:
        num = int(val) if integer else round(float(val), 4)
    except (TypeError, ValueError, OverflowError):
        return None
    if not isinstance(num, int) and not math.isfinite(num):
        return None
    if not (low <= num <= high):
        return None
    return num


def _norm_worktree_key(path_text: str) -> str:
    return str(Path(path_text).expanduser().resolve()).replace("\\", "/").casefold()


def upsert_usage_snapshot(
    path: str | Path | None,
    *,
    source_key: str,
    snapshot: dict[str, Any],
    now: float | None = None,
) -> dict[str, Any]:
    initialize(path)
    ts = now if now is not None else time.time()
    skey = _valid_id(source_key, "source_key")
    collected_at = _safe_epoch(snapshot.get("collected_at"), ts)
    if collected_at > ts + 120:
        collected_at = ts

    raw_sources = snapshot.get("sources") if isinstance(snapshot.get("sources"), list) else []
    sources = [
        {
            "name": _clean_text(s.get("name"), 60),
            "ok": bool(s.get("ok")),
            "as_of": _clean_text(s.get("as_of"), 60) or None,
            "error": _clean_text(s.get("error"), 80) or None,
        }
        for s in raw_sources[:12] if isinstance(s, dict)
    ]
    raw_quotas = snapshot.get("quotas") if isinstance(snapshot.get("quotas"), list) else []
    quotas = [
        {
            "group": _clean_text(q.get("group"), 80),
            "id": _clean_text(q.get("id"), 60),
            "name": _clean_text(q.get("name"), 80),
            "window": _clean_text(q.get("window"), 32),
            "remaining_pct": _opt_num(q.get("remaining_pct"), low=0.0, high=100.0),
            "disabled": bool(q.get("disabled", False)),
            "reset_time": _clean_text(q.get("reset_time"), 60) or None,
            "description": _clean_text(q.get("description"), 180),
        }
        for q in raw_quotas[:12] if isinstance(q, dict)
    ]
    raw_daily = snapshot.get("daily_tokens") if isinstance(snapshot.get("daily_tokens"), list) else []
    daily = [
        {
            "day": _clean_text(d.get("day"), 16),
            "date": _clean_text(d.get("date"), 16),
            "all": _opt_num(d.get("all"), integer=True, low=0) or 0,
            "gemini": _opt_num(d.get("gemini"), integer=True, low=0) or 0,
            "codex": _opt_num(d.get("codex"), integer=True, low=0) or 0,
            "claude": _opt_num(d.get("claude"), integer=True, low=0) or 0,
            "reqs": _opt_num(d.get("reqs"), integer=True, low=0) or 0,
        }
        for d in raw_daily[:31] if isinstance(d, dict)
    ]
    raw_models = snapshot.get("models") if isinstance(snapshot.get("models"), list) else []
    models = [
        {
            "group": _clean_text(m.get("group"), 24) or "other",
            "model": _clean_text(m.get("model"), 120),
            "source": _clean_text(m.get("source"), 40),
            "requests": _opt_num(m.get("requests"), integer=True, low=0) or 0,
            "success_pct": _opt_num(m.get("success_pct"), low=0.0, high=100.0),
            "equivalent_cost_usd": _opt_num(m.get("equivalent_cost_usd"), low=0.0),
            "tokens": _opt_num(m.get("tokens"), integer=True, low=0) or 0,
            "cache_hit_pct": _opt_num(m.get("cache_hit_pct"), low=0.0, high=100.0),
            "avg_tps": _opt_num(m.get("avg_tps"), low=0.0),
            "avg_ttft_sec": _opt_num(m.get("avg_ttft_sec"), low=0.0),
        }
        for m in raw_models[:40] if isinstance(m, dict)
    ]
    raw_sum = snapshot.get("summary") if isinstance(snapshot.get("summary"), dict) else {}
    summary = {
        "total_requests": _opt_num(raw_sum.get("total_requests"), integer=True, low=0) or 0,
        "total_tokens": _opt_num(raw_sum.get("total_tokens"), integer=True, low=0) or 0,
        "equivalent_cost_usd": _opt_num(raw_sum.get("equivalent_cost_usd"), low=0.0),
        "avg_cache_hit_pct": _opt_num(raw_sum.get("avg_cache_hit_pct"), low=0.0, high=100.0),
        "cc_switch_as_of": _clean_text(raw_sum.get("cc_switch_as_of"), 60) or None,
        "codex_as_of": _clean_text(raw_sum.get("codex_as_of"), 60) or None,
    }

    with _connect(path, write=True) as con:
        con.execute(
            """
            INSERT INTO cc_usage_snapshot (
                source_key, collected_at, sources_json, quotas_json,
                daily_tokens_json, models_json, summary_json, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_key) DO UPDATE SET
                collected_at=excluded.collected_at,
                sources_json=excluded.sources_json,
                quotas_json=excluded.quotas_json,
                daily_tokens_json=excluded.daily_tokens_json,
                models_json=excluded.models_json,
                summary_json=excluded.summary_json,
                updated_at=excluded.updated_at
            """,
            (
                skey, collected_at, _pack(sources), _pack(quotas),
                _pack(daily), _pack(models), _pack(summary), ts,
            ),
        )
    return {"source_key": skey, "collected_at": iso_ts(collected_at)}


def get_usage_snapshot(path: str | Path | None, *, now: float | None = None) -> dict[str, Any] | None:
    initialize(path)
    ts = now if now is not None else time.time()
    with _connect(path) as con:
        row = con.execute(
            "SELECT * FROM cc_usage_snapshot ORDER BY collected_at DESC LIMIT 1"
        ).fetchone()
    if not row:
        return None
    collected = float(row["collected_at"] or 0.0)
    age = max(0.0, ts - collected) if collected > 0 else None
    return {
        "source_key": row["source_key"],
        "collected_at": iso_ts(collected),
        "age_seconds": round(age, 1) if age is not None else None,
        "stale": bool(age is None or age > 300.0),
        "sources": _unpack(row["sources_json"], []),
        "quotas": _unpack(row["quotas_json"], []),
        "daily_tokens": _unpack(row["daily_tokens_json"], []),
        "models": _unpack(row["models_json"], []),
        "summary": _unpack(row["summary_json"], {}),
    }


def upsert_desktop_snapshot(
    path: str | Path | None,
    *,
    source_key: str,
    snapshot: dict[str, Any],
    now: float | None = None,
) -> dict[str, Any]:
    initialize(path)
    ts = now if now is not None else time.time()
    skey = _valid_id(source_key, "source_key")
    collected_at = _safe_epoch(snapshot.get("collected_at"), ts)
    raw_items = snapshot.get("sessions") if isinstance(snapshot.get("sessions"), list) else []
    clean_items: list[dict[str, Any]] = []
    for item in raw_items[:24]:
        if not isinstance(item, dict):
            continue
        src = str(item.get("source") or "").lower()
        if src not in ("codex", "antigravity"):
            continue
        ext_id = _clean_text(item.get("external_id"), 128)
        if not ext_id:
            continue
        st = str(item.get("state") or "IDLE").upper()
        if st not in ("RUNNING", "WAITING_CONTINUE", "IDLE"):
            st = "IDLE"
        upd_epoch = _safe_epoch(item.get("updated_at_epoch"), 0.0) if item.get("updated_at_epoch") else 0.0
        clean_items.append({
            "source": src,
            "external_id": ext_id,
            "title": _clean_text(item.get("title") or ext_id[:12], 140),
            "cwd": _clean_text(item.get("cwd") or "", 260) or None,
            "model": _clean_text(item.get("model") or "", 80) or None,
            "state": st,
            "updated_at": _clean_text(item.get("updated_at") or "", 40) or (iso_ts(upd_epoch) if upd_epoch > 0 else None),
            "updated_at_epoch": upd_epoch,
            "tokens_used": int(_opt_num(item.get("tokens_used")) or 0),
            "subagent_count": int(_opt_num(item.get("subagent_count")) or 0),
            "has_dual_ai": bool(item.get("has_dual_ai", False)),
            "last_reply": _clean_text(item.get("last_reply") or "", 800),
            "suggested_next": _clean_text(item.get("suggested_next") or "", 600),
            "can_resume": bool(item.get("can_resume", src == "codex")),
        })
    with _connect(path, write=True) as con:
        con.execute(
            """
            INSERT INTO cc_desktop_snapshot (source_key, collected_at, sessions_json, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(source_key) DO UPDATE SET
                collected_at=excluded.collected_at,
                sessions_json=excluded.sessions_json,
                updated_at=excluded.updated_at
            """,
            (skey, collected_at, _pack(clean_items), ts),
        )
    return {"source_key": skey, "count": len(clean_items), "collected_at": iso_ts(collected_at)}


def get_desktop_snapshot(path: str | Path | None, *, now: float | None = None) -> dict[str, Any]:
    initialize(path)
    ts = now if now is not None else time.time()
    with _connect(path) as con:
        row = con.execute(
            "SELECT * FROM cc_desktop_snapshot ORDER BY collected_at DESC LIMIT 1"
        ).fetchone()
        attached_rows = con.execute(
            "SELECT id, gpt_thread_id, source_external_id, status, auto_continue_enabled, auto_used_rounds, auto_max_rounds "
            "FROM cc_session WHERE gpt_thread_id IS NOT NULL OR source_external_id IS NOT NULL"
        ).fetchall()
        active_dlv_rows = con.execute(
            "SELECT session_id, status, progress_text, updated_at FROM cc_delivery "
            "WHERE provider='gpt' AND status IN ('RUNNING','CLAIMED','QUEUED') "
            "ORDER BY CASE status WHEN 'RUNNING' THEN 0 WHEN 'CLAIMED' THEN 1 ELSE 2 END, updated_at DESC"
        ).fetchall()
    active_by_session: dict[str, dict[str, Any]] = {}
    for dr in active_dlv_rows:
        sid_k = str(dr["session_id"])
        if sid_k not in active_by_session:
            active_by_session[sid_k] = {
                "status": str(dr["status"]),
                "progress_text": str(dr["progress_text"] or ""),
            }
    attached_map: dict[str, dict[str, Any]] = {}
    fork_to_source: dict[str, str] = {}
    for r in attached_rows:
        act = active_by_session.get(str(r["id"]))
        info = {
            "session_id": r["id"],
            "status": r["status"],
            "auto_continue_enabled": bool(r["auto_continue_enabled"]),
            "auto_used_rounds": int(r["auto_used_rounds"]),
            "auto_max_rounds": int(r["auto_max_rounds"]),
            "running": bool(act and act["status"] in ("RUNNING", "CLAIMED")),
            "queued": bool(act and act["status"] == "QUEUED"),
            "progress_text": act["progress_text"] if act else "",
            "active_thread_id": str(r["gpt_thread_id"] or ""),
        }
        if r["gpt_thread_id"]:
            attached_map[str(r["gpt_thread_id"])] = info
        if r["source_external_id"]:
            attached_map[str(r["source_external_id"])] = info
        if r["gpt_thread_id"] and r["source_external_id"] and str(r["gpt_thread_id"]) != str(r["source_external_id"]):
            fork_to_source[str(r["gpt_thread_id"])] = str(r["source_external_id"])
    if not row:
        return {"collected_at": None, "stale": True, "sessions": []}
    collected = float(row["collected_at"] or 0.0)
    age = max(0.0, ts - collected) if collected > 0 else None
    items = _unpack(row["sessions_json"], [])
    # Index forked continuation threads so we merge their fresher status/reply onto the original card without duplicating cards.
    fork_items_by_source: dict[str, dict[str, Any]] = {}
    present_ids = {str(it.get("external_id") or "") for it in items if isinstance(it, dict)}
    for it in items:
        if not isinstance(it, dict) or it.get("source") != "codex":
            continue
        eid = str(it.get("external_id") or "")
        src_id = fork_to_source.get(eid)
        if src_id and src_id in present_ids:
            fork_items_by_source[src_id] = it
    enriched: list[dict[str, Any]] = []
    for it in items:
        if not isinstance(it, dict):
            continue
        eid = str(it.get("external_id") or "")
        if it.get("source") == "codex" and eid in fork_to_source and fork_to_source[eid] in present_ids:
            continue  # Merged into the original desktop card below
        merged = dict(it)
        fork_it = fork_items_by_source.get(eid)
        if fork_it:
            if fork_it.get("state") == "RUNNING":
                merged["state"] = "RUNNING"
            if float(fork_it.get("updated_at_epoch") or 0) > float(merged.get("updated_at_epoch") or 0):
                merged["updated_at"] = fork_it.get("updated_at") or merged.get("updated_at")
                merged["updated_at_epoch"] = fork_it.get("updated_at_epoch") or merged.get("updated_at_epoch")
                if fork_it.get("last_reply"):
                    merged["last_reply"] = fork_it["last_reply"]
                if fork_it.get("suggested_next"):
                    merged["suggested_next"] = fork_it["suggested_next"]
            if int(fork_it.get("tokens_used") or 0) > int(merged.get("tokens_used") or 0):
                merged["tokens_used"] = fork_it["tokens_used"]
        att = attached_map.get(eid) if merged.get("source") == "codex" else None
        if att and att["running"]:
            merged["state"] = "RUNNING"
        enriched.append({
            **merged,
            "attached_session_id": att["session_id"] if att else None,
            "attached_status": att["status"] if att else None,
            "attached_auto_continue": att["auto_continue_enabled"] if att else False,
            "attached_auto_rounds": f"{att['auto_used_rounds']}/{att['auto_max_rounds']}" if att else None,
            "attached_running": bool(att["running"]) if att else False,
            "attached_queued": bool(att["queued"]) if att else False,
            "attached_progress": att["progress_text"] if att else "",
        })
    return {
        "source_key": row["source_key"],
        "collected_at": iso_ts(collected),
        "age_seconds": round(age, 1) if age is not None else None,
        "stale": bool(age is None or age > 120.0),
        "sessions": enriched,
    }


def attach_desktop_session(
    path: str | Path | None,
    *,
    source: str,
    external_id: str,
    title: str,
    cwd: str | None = None,
    last_reply: str | None = None,
    suggested_next: str | None = None,
    mode: str = "gpt",
    initial_prompt: str | None = None,
    auto_continue: bool = False,
    auto_max_rounds: int = 5,
    auto_budget_minutes: int = 60,
    idempotency_key: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    initialize(path)
    ts = now if now is not None else time.time()
    src = str(source or "codex").lower()
    if src not in ("codex", "antigravity"):
        raise ValueError("source must be codex or antigravity")
    ext_id = _clean_text(external_id, 128, required=True)
    clean_title = _clean_text(title or ext_id[:12], 160, required=True)
    clean_cwd = _clean_text(cwd or "", 260) or None
    clean_reply = _clean_text(last_reply or "", 8000) or None
    clean_sug = _clean_text(suggested_next or "", 2000) or None
    clean_prompt = _clean_text(initial_prompt or "", 20000) or None
    mode_val = str(mode or ("gpt" if src == "codex" else "both")).lower()
    if mode_val not in VALID_MODES:
        mode_val = "gpt" if src == "codex" else "both"
    max_r = max(1, min(int(auto_max_rounds), 10))
    budget_m = max(5, min(int(auto_budget_minutes), 120))

    session_id: str | None = None
    with _connect(path, write=True) as con:
        if src == "codex":
            existing = con.execute(
                "SELECT id FROM cc_session WHERE gpt_thread_id=? OR source_external_id=? ORDER BY updated_at DESC LIMIT 1",
                (ext_id, ext_id),
            ).fetchone()
            if existing:
                session_id = str(existing["id"])
                con.execute(
                    "UPDATE cc_session SET title=?, worktree_path=COALESCE(?, worktree_path), "
                    "source_external_id=COALESCE(source_external_id, ?), "
                    "gpt_session_mode='desktop_attached', updated_at=? WHERE id=?",
                    (clean_title, clean_cwd, ext_id, ts, session_id),
                )
        if session_id is None:
            session_id = "cc-" + uuid.uuid4().hex[:12]
            goal_txt = f"接管桌面 {('Codex' if src == 'codex' else 'Antigravity')} 原生会话（{ext_id[:8]}）继续推进"
            g_role = "独立分析与双AI审查" if mode_val == "both" else "桌面结论续接分析"
            c_role = "桌面原生研究线程（可继续执行脚本/回测/双AI审查）" if src == "codex" else "执行与验证"
            con.execute(
                """
                INSERT INTO cc_session (
                    id, title, goal, mode, known_total, stage_text, status,
                    gemini_role, gpt_role, gemini_session_mode, gpt_session_mode,
                    gemini_session_id, gpt_thread_id, source_external_id, write_owner, worktree_path,
                    auto_continue_enabled, auto_max_rounds, auto_used_rounds, auto_budget_minutes,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, 0, ?, ?, ?, ?, 'managed', ?, NULL, ?, ?, 'none', ?, 0, ?, 0, ?, ?, ?)
                """,
                (
                    session_id,
                    clean_title,
                    goal_txt,
                    mode_val,
                    "已接管桌面原线程" if src == "codex" else "已带入桌面上下文",
                    "WAITING_CONTINUE" if clean_sug else "ACTIVE",
                    g_role,
                    c_role,
                    "desktop_attached" if src == "codex" else "managed",
                    ext_id if src == "codex" else None,
                    ext_id if src == "codex" else None,
                    clean_cwd,
                    max_r,
                    budget_m,
                    ts,
                    ts,
                ),
            )
            if clean_reply:
                seed_msg_id = "msg-" + uuid.uuid4().hex[:12]
                con.execute(
                    """
                    INSERT INTO cc_message (
                        id, session_id, sender, target, content, tag,
                        is_continue_suggestion, next_action_suggestion,
                        requires_decision, stop_reason, tokens_json, created_at
                    ) VALUES (?, ?, ?, NULL, ?, ?, ?, ?, 0, ?, '{}', ?)
                    """,
                    (
                        seed_msg_id,
                        session_id,
                        "gpt" if src == "codex" else "gemini",
                        clean_reply,
                        "桌面最新结论同步",
                        1 if clean_sug else 0,
                        clean_sug,
                        "continue_safe" if clean_sug else None,
                        ts,
                    ),
                )
            _emit(con, "session_created", session_id=session_id, payload={"title": clean_title, "mode": mode_val, "attached_source": src}, now=ts)

        if clean_prompt:
            target = "gpt" if (src == "codex" and mode_val == "gpt") else mode_val
            _insert_user_message_locked(
                con,
                session_id=session_id,
                content=clean_prompt,
                target=target,
                tag="网页直发桌面原线程" if src == "codex" else "桌面上下文续接",
                quote_message_id=None,
                is_continue_suggestion=True,
                idempotency_key=(str(idempotency_key).strip() or None) if idempotency_key is not None else None,
                now=ts + 0.001,
            )
        detail = _session_detail_locked(con, session_id)

    if auto_continue:
        detail = configure_auto_continue(
            path,
            session_id=session_id,
            enabled=True,
            max_rounds=max_r,
            budget_minutes=budget_m,
            now=ts + 0.002,
        )
    return detail


# ---------------------------------------------------------------------------
# Managed Dual-AI / Single-AI Sessions, Checklists, Messages & Deliveries
# ---------------------------------------------------------------------------


def create_session(
    path: str | Path | None,
    *,
    title: str,
    goal: str,
    mode: str = "both",
    known_total: bool = False,
    checklist: list[dict[str, Any]] | None = None,
    initial_prompt: str | None = None,
    gemini_role: str | None = None,
    gpt_role: str | None = None,
    write_owner: str = "none",
    worktree_path: str | None = None,
    auto_max_rounds: int = 5,
    auto_budget_minutes: int = 30,
    idempotency_key: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    initialize(path)
    ts = now if now is not None else time.time()
    mode_val = str(mode or "both").lower()
    if mode_val not in VALID_MODES:
        raise ValueError("mode must be one of both, gemini, gpt")
    wo = str(write_owner or "none").lower()
    if wo not in VALID_WRITE_OWNERS:
        raise ValueError("invalid write_owner")
    clean_title = _clean_text(title, 160, required=True)
    clean_goal = _clean_text(goal or title, 4000, required=True)
    session_id = "cc-" + uuid.uuid4().hex[:12]

    items = checklist if isinstance(checklist, list) else []
    if len(items) > 32:
        raise ValueError("checklist cannot exceed 32 items")

    max_r = max(1, min(int(auto_max_rounds), 10))
    budget_m = max(5, min(int(auto_budget_minutes), 120))
    g_role = _clean_text(gemini_role or ("独立分析与审查" if mode_val == "both" else "对话与研究"), 100)
    c_role = _clean_text(gpt_role or ("执行与验证" if mode_val == "both" else "对话与执行"), 100)
    wt = _clean_text(worktree_path or "", 260) or None
    if wo in ("gemini", "gpt") and not wt:
        raise ValueError("write_owner requires an explicit dedicated worktree_path")
    if wt:
        wt_norm = str(Path(wt).expanduser().resolve())
        wt_key = _norm_worktree_key(wt_norm)
    else:
        wt_norm = None
        wt_key = None

    with _connect(path, write=True) as con:
        # Enforce case-insensitive canonical worktree single-writer invariant across all non-COMPLETE sessions (including PAUSED).
        if wt_key and wo in ("gemini", "gpt"):
            active_writers = con.execute(
                "SELECT id, write_owner, worktree_path FROM cc_session "
                "WHERE worktree_path IS NOT NULL AND write_owner IN ('gemini','gpt') AND status != 'COMPLETE'"
            ).fetchall()
            for existing in active_writers:
                if _norm_worktree_key(existing["worktree_path"]) == wt_key:
                    raise ValueError(
                        f"worktree write conflict: {wt_norm} is already owned by {existing['write_owner']} in session {existing['id']}"
                    )
        stage_text = (
            "双AI新对话 · 托管双向直控" if mode_val == "both"
            else ("单AI新对话（仅 Gemini）" if mode_val == "gemini" else "单AI新对话（仅 GPT）")
        )
        con.execute(
            """
            INSERT INTO cc_session (
                id, title, goal, mode, known_total, stage_text, status,
                gemini_session_mode, gpt_session_mode, gemini_role, gpt_role,
                write_owner, worktree_path, auto_continue_enabled,
                auto_max_rounds, auto_used_rounds, auto_budget_minutes,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, 'ACTIVE', 'managed', 'managed', ?, ?, ?, ?, 0, ?, 0, ?, ?, ?)
            """,
            (
                session_id, clean_title, clean_goal, mode_val,
                1 if (known_total and len(items) > 0) else 0,
                stage_text, g_role, c_role, wo, wt_norm, max_r, budget_m, ts, ts,
            ),
        )
        for idx, raw in enumerate(items):
            if not isinstance(raw, dict):
                continue
            item_title = _clean_text(raw.get("title"), 240, required=True)
            owner = str(raw.get("owner") or ("joint" if mode_val == "both" else mode_val)).lower()
            if owner not in VALID_OWNERS:
                owner = "joint"
            state = str(raw.get("state") or ("ACTIVE" if idx == 0 else "PENDING")).upper()
            if state not in VALID_CHECKLIST_STATES:
                state = "PENDING"
            con.execute(
                "INSERT INTO cc_checklist_item(id, session_id, ordinal, title, owner, state, evidence_note, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                ("chk-" + uuid.uuid4().hex[:10], session_id, idx, item_title, owner, state, "", ts),
            )
        _emit(
            con,
            "session_created",
            session_id=session_id,
            payload={"title": clean_title, "mode": mode_val},
            now=ts,
        )
        if initial_prompt and str(initial_prompt).strip():
            _insert_user_message_locked(
                con,
                session_id=session_id,
                content=str(initial_prompt),
                target=mode_val,
                tag="新建托管对话",
                quote_message_id=None,
                is_continue_suggestion=False,
                idempotency_key=idempotency_key,
                now=ts,
            )
        return _session_detail_locked(con, session_id)


def _insert_user_message_locked(
    con: sqlite3.Connection,
    *,
    session_id: str,
    content: str,
    target: str,
    tag: str,
    quote_message_id: str | None,
    is_continue_suggestion: bool,
    idempotency_key: str | None,
    now: float,
    sender: str = "user",
) -> dict[str, Any]:
    sess = con.execute("SELECT * FROM cc_session WHERE id=?", (session_id,)).fetchone()
    if not sess:
        raise KeyError("session not found")
    clean_content = _clean_text(content, 12_000, required=True)
    clean_tag = _clean_text(tag, 80)

    if idempotency_key:
        ikey = _valid_id(idempotency_key, "idempotency_key")
        existing = con.execute("SELECT * FROM cc_message WHERE idempotency_key=?", (ikey,)).fetchone()
        if existing:
            if existing["session_id"] != session_id:
                raise ValueError("idempotency_key belongs to another session")
            return _message_view_locked(con, existing)
    else:
        ikey = None

    tgt = str(target or sess["mode"]).lower()
    if tgt not in VALID_TARGETS:
        raise ValueError("target must be gemini, gpt, or both")
    if sess["mode"] == "gemini" and tgt != "gemini":
        raise ValueError("single-AI Gemini session only accepts target=gemini")
    if sess["mode"] == "gpt" and tgt != "gpt":
        raise ValueError("single-AI GPT session only accepts target=gpt")

    # Prevent accidental double-click duplicate sends while an identical prompt is already QUEUED/RUNNING in this session.
    if sender == "user":
        dup = con.execute(
            """
            SELECT m.* FROM cc_message m
            JOIN cc_delivery d ON d.message_id = m.id
            WHERE m.session_id=? AND m.sender='user' AND m.target=? AND m.content=?
              AND d.status IN ('QUEUED','CLAIMED','RUNNING')
            ORDER BY m.created_at DESC LIMIT 1
            """,
            (session_id, tgt, clean_content),
        ).fetchone()
        if dup:
            return _message_view_locked(con, dup)

    quote_preview = None
    if quote_message_id:
        qrow = con.execute(
            "SELECT sender, content FROM cc_message WHERE id=? AND session_id=?",
            (quote_message_id, session_id),
        ).fetchone()
        if not qrow:
            raise ValueError("quoted message not found in session")
        quote_preview = redact_text(f"[{qrow['sender']}] {qrow['content']}", 600)

    msg_id = "msg-" + uuid.uuid4().hex[:12]
    con.execute(
        """
        INSERT INTO cc_message (
            id, session_id, sender, target, content, tag,
            quote_message_id, quote_preview, is_continue_suggestion,
            idempotency_key, tokens_json, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '{}', ?)
        """,
        (
            msg_id, session_id, sender, tgt, clean_content, clean_tag,
            quote_message_id, quote_preview, 1 if is_continue_suggestion else 0,
            ikey, now,
        ),
    )

    providers = ["gemini", "gpt"] if tgt == "both" else [tgt]
    for prov in providers:
        did = "dlv-" + uuid.uuid4().hex[:12]
        bound_id = sess["gemini_session_id"] if prov == "gemini" else sess["gpt_thread_id"]
        steps = ["网站已接收（幂等键已锁）"]
        busy = con.execute(
            "SELECT 1 FROM cc_delivery WHERE session_id=? AND provider=? AND status IN ('CLAIMED','RUNNING')",
            (session_id, prov),
        ).fetchone()
        if busy:
            steps.append("当前轮次执行中 · 已排队等待本轮结束")
        con.execute(
            """
            INSERT INTO cc_delivery (
                id, message_id, session_id, provider, status, generation,
                provider_session_id, progress_text, steps_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, 'QUEUED', 0, ?, ?, ?, ?, ?)
            """,
            (
                did, msg_id, session_id, prov, bound_id,
                "排队等待本机桥接领取" if not busy else "当前轮次执行中，已排队",
                _pack(steps), now, now,
            ),
        )

    con.execute(
        "UPDATE cc_session SET status='ACTIVE', updated_at=? WHERE id=?",
        (now, session_id),
    )
    _emit(
        con,
        "message_queued",
        session_id=session_id,
        payload={"message_id": msg_id, "target": tgt, "providers": providers, "is_continue": is_continue_suggestion},
        now=now,
    )
    row = con.execute("SELECT * FROM cc_message WHERE id=?", (msg_id,)).fetchone()
    return _message_view_locked(con, row)


def post_message(
    path: str | Path | None,
    *,
    session_id: str,
    content: str,
    target: str | None = None,
    tag: str = "网页直发",
    quote_message_id: str | None = None,
    is_continue_suggestion: bool = False,
    idempotency_key: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    initialize(path)
    ts = now if now is not None else time.time()
    with _connect(path, write=True) as con:
        return _insert_user_message_locked(
            con,
            session_id=session_id,
            content=content,
            target=target or "",
            tag=tag,
            quote_message_id=quote_message_id,
            is_continue_suggestion=is_continue_suggestion,
            idempotency_key=idempotency_key,
            now=ts,
        )


def configure_auto_continue(
    path: str | Path | None,
    *,
    session_id: str,
    enabled: bool,
    max_rounds: int | None = None,
    budget_minutes: int | None = None,
    stop_reason: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    initialize(path)
    ts = now if now is not None else time.time()
    with _connect(path, write=True) as con:
        sess = con.execute("SELECT * FROM cc_session WHERE id=?", (session_id,)).fetchone()
        if not sess:
            raise KeyError("session not found")
        new_max = max(1, min(int(max_rounds), 10)) if max_rounds is not None else int(sess["auto_max_rounds"])
        new_budget = max(5, min(int(budget_minutes), 120)) if budget_minutes is not None else int(sess["auto_budget_minutes"])
        if enabled:
            started_at = ts
            used_rounds = 0 if int(sess["auto_used_rounds"]) >= new_max else int(sess["auto_used_rounds"])
            reason = None
            new_status = "ACTIVE" if sess["status"] == "PAUSED" else sess["status"]
        else:
            started_at = sess["auto_started_at"]
            used_rounds = int(sess["auto_used_rounds"])
            reason = _clean_text(stop_reason or "用户手动急停/关闭自动续推", 200)
            new_status = "PAUSED"
            # Cancel any still-queued auto-continue deliveries so manual stop takes effect immediately.
            con.execute(
                """
                UPDATE cc_delivery
                SET status='CANCELED', progress_text='已被手动急停取消', updated_at=?
                WHERE session_id=? AND status='QUEUED'
                  AND message_id IN (SELECT id FROM cc_message WHERE session_id=? AND is_continue_suggestion=1)
                """,
                (ts, session_id, session_id),
            )
        con.execute(
            """
            UPDATE cc_session
            SET auto_continue_enabled=?, auto_max_rounds=?, auto_used_rounds=?,
                auto_budget_minutes=?, auto_started_at=?, auto_stop_reason=?, status=?, updated_at=?
            WHERE id=?
            """,
            (1 if enabled else 0, new_max, used_rounds, new_budget, started_at, reason, new_status, ts, session_id),
        )
        # If enabling auto-continue while already waiting on a safe next-step suggestion (and no in-flight delivery),
        # kick off the next round immediately instead of sitting idle at 0/N rounds!
        if enabled and used_rounds < new_max:
            inflight = con.execute(
                "SELECT 1 FROM cc_delivery WHERE session_id=? AND status IN ('QUEUED','CLAIMED','RUNNING') LIMIT 1",
                (session_id,),
            ).fetchone()
            pending = _pending_continue_locked(con, session_id) if not inflight else None
            if (
                pending
                and not pending.get("requires_decision")
                and pending.get("next_action_suggestion")
                and pending.get("stop_reason") in ("continue_safe", "ready_next_step")
            ):
                new_used = used_rounds + 1
                con.execute(
                    "UPDATE cc_session SET auto_used_rounds=?, status='ACTIVE', updated_at=? WHERE id=?",
                    (new_used, ts, session_id),
                )
                _insert_user_message_locked(
                    con,
                    session_id=session_id,
                    content=pending["next_action_suggestion"],
                    target=pending["provider"],
                    tag=f"有界自动续推 ({new_used}/{new_max})",
                    quote_message_id=None,
                    is_continue_suggestion=True,
                    idempotency_key=f"cont-{pending['message_id']}-{pending['provider']}",
                    now=ts + 0.001,
                    sender="user",
                )
        _emit(
            con,
            "auto_continue_updated",
            session_id=session_id,
            payload={"enabled": bool(enabled), "max_rounds": new_max, "budget_minutes": new_budget, "stop_reason": reason},
            now=ts,
        )
        return _session_detail_locked(con, session_id)


def cancel_delivery(
    path: str | Path | None,
    *,
    delivery_id: str,
    now: float | None = None,
) -> dict[str, Any]:
    """Cancel a QUEUED delivery cleanly so accidental duplicates or unwanted queued turns stop immediately."""
    initialize(path)
    ts = now if now is not None else time.time()
    did = _valid_id(delivery_id, "delivery_id")
    with _connect(path, write=True) as con:
        row = con.execute("SELECT * FROM cc_delivery WHERE id=?", (did,)).fetchone()
        if not row:
            raise KeyError("delivery not found")
        if row["status"] != "QUEUED":
            raise ValueError("仅排队中的任务可取消；已在执行中的轮次请等待结束或点击立即急停")
        steps = _unpack(row["steps_json"], [])
        steps.append("用户已取消排队")
        con.execute(
            "UPDATE cc_delivery SET status='CANCELED', progress_text='已手动取消排队', "
            "steps_json=?, completed_at=?, updated_at=? WHERE id=? AND status='QUEUED'",
            (_pack(steps[-12:]), ts, ts, did),
        )
        _emit(
            con,
            "delivery_canceled",
            session_id=row["session_id"],
            provider=row["provider"],
            payload={"delivery_id": did},
            now=ts,
        )
        return _session_detail_locked(con, row["session_id"])


def update_checklist(
    path: str | Path | None,
    *,
    session_id: str,
    action: str,
    item_id: str | None = None,
    title: str | None = None,
    owner: str | None = None,
    state: str | None = None,
    evidence_note: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    initialize(path)
    ts = now if now is not None else time.time()
    with _connect(path, write=True) as con:
        sess = con.execute("SELECT * FROM cc_session WHERE id=?", (session_id,)).fetchone()
        if not sess:
            raise KeyError("session not found")
        changes = _unpack(sess["scope_changes_json"], [])
        if action == "add":
            cnt = con.execute("SELECT COUNT(*) FROM cc_checklist_item WHERE session_id=?", (session_id,)).fetchone()[0]
            if cnt >= 32:
                raise ValueError("checklist cannot exceed 32 items")
            clean_t = _clean_text(title, 240, required=True)
            own = str(owner or "joint").lower()
            if own not in VALID_OWNERS:
                raise ValueError("invalid checklist owner")
            cid = "chk-" + uuid.uuid4().hex[:10]
            con.execute(
                "INSERT INTO cc_checklist_item(id, session_id, ordinal, title, owner, state, evidence_note, updated_at) "
                "VALUES (?, ?, ?, ?, ?, 'PENDING', '', ?)",
                (cid, session_id, cnt, clean_t, own, ts),
            )
            changes.append({"at": iso_ts(ts), "action": "add", "title": clean_t, "total": cnt + 1})
            con.execute(
                "UPDATE cc_session SET scope_changes_json=?, updated_at=? WHERE id=?",
                (_pack(changes[-20:]), ts, session_id),
            )
        elif action == "update":
            if not item_id:
                raise ValueError("item_id is required")
            row = con.execute(
                "SELECT * FROM cc_checklist_item WHERE id=? AND session_id=?",
                (item_id, session_id),
            ).fetchone()
            if not row:
                raise KeyError("checklist item not found")
            new_title = _clean_text(title, 240, required=True) if title is not None else row["title"]
            new_owner = str(owner).lower() if owner is not None else row["owner"]
            if new_owner not in VALID_OWNERS:
                raise ValueError("invalid checklist owner")
            new_state = str(state).upper() if state is not None else row["state"]
            if new_state not in VALID_CHECKLIST_STATES:
                raise ValueError("invalid checklist state")
            new_ev = _clean_text(evidence_note, 400) if evidence_note is not None else row["evidence_note"]
            con.execute(
                "UPDATE cc_checklist_item SET title=?, owner=?, state=?, evidence_note=?, updated_at=? WHERE id=?",
                (new_title, new_owner, new_state, new_ev, ts, item_id),
            )
            con.execute("UPDATE cc_session SET updated_at=? WHERE id=?", (ts, session_id))
        else:
            raise ValueError("action must be add or update")
        _emit(con, "checklist_updated", session_id=session_id, payload={"action": action, "item_id": item_id}, now=ts)
        return _session_detail_locked(con, session_id)


# ---------------------------------------------------------------------------
# Worker Claim / Progress / Complete (Leased, Fenced, Single-Flight)
# ---------------------------------------------------------------------------


def claim_next_delivery(
    path: str | Path | None,
    *,
    worker_id: str,
    providers: list[str] | None = None,
    lease_seconds: int = 300,
    now: float | None = None,
) -> dict[str, Any] | None:
    initialize(path)
    ts = now if now is not None else time.time()
    wid = _clean_text(worker_id, 120, required=True)
    provs = [p for p in (providers or ["gemini", "gpt"]) if p in VALID_PROVIDERS]
    if not provs:
        return None
    lease_sec = max(30, min(int(lease_seconds), 1800))

    with _connect(path, write=True) as con:
        # Expire timed-out leases: never blindly re-queue an already-RUNNING turn to a second worker.
        expired = con.execute(
            "SELECT id, session_id, provider, status, steps_json FROM cc_delivery "
            "WHERE status IN ('CLAIMED','RUNNING') AND lease_expires_at > 0 AND lease_expires_at <= ?",
            (ts,),
        ).fetchall()
        for row in expired:
            steps = _unpack(row["steps_json"], [])
            if row["status"] == "RUNNING":
                steps.append("执行租约过期 · 已熔断防重复执行（需人工核对后重试）")
                con.execute(
                    "UPDATE cc_delivery SET status='FAILED', worker_id=NULL, lease_expires_at=0, "
                    "progress_text='原执行租约过期，已停止自动重发以防重复执行', "
                    "error_message='execution_lease_expired_reconcile_required', steps_json=?, completed_at=?, updated_at=? WHERE id=?",
                    (_pack(steps[-12:]), ts, ts, row["id"]),
                )
            else:
                steps.append("认领未启动即超时 · 已重新排队")
                con.execute(
                    "UPDATE cc_delivery SET status='QUEUED', worker_id=NULL, lease_expires_at=0, "
                    "progress_text='认领超时未执行，重新排队', steps_json=?, updated_at=? WHERE id=?",
                    (_pack(steps[-12:]), ts, row["id"]),
                )
            _emit(
                con,
                "delivery_lease_expired",
                session_id=row["session_id"],
                provider=row["provider"],
                payload={"delivery_id": row["id"], "prior_status": row["status"]},
                now=ts,
            )

        placeholders = ",".join("?" for _ in provs)
        candidates = con.execute(
            f"SELECT d.* FROM cc_delivery d "
            "JOIN cc_session s ON s.id = d.session_id "
            f"WHERE d.status='QUEUED' AND d.provider IN ({placeholders}) "
            "AND s.status NOT IN ('WAITING_USER','PAUSED','COMPLETE') "
            "ORDER BY d.created_at ASC LIMIT 20",
            provs,
        ).fetchall()

        chosen = None
        for cand in candidates:
            # Strict single-flight per (session_id, provider): never launch a second writer/turn.
            busy = con.execute(
                "SELECT 1 FROM cc_delivery WHERE session_id=? AND provider=? AND status IN ('CLAIMED','RUNNING') AND id != ?",
                (cand["session_id"], cand["provider"], cand["id"]),
            ).fetchone()
            if not busy:
                chosen = cand
                break

        if chosen is None:
            return None

        new_gen = int(chosen["generation"]) + 1
        steps = _unpack(chosen["steps_json"], [])
        if "Windows 桥接已领取" not in steps:
            steps.append("Windows 桥接已领取")
        con.execute(
            """
            UPDATE cc_delivery
            SET status='CLAIMED', generation=?, worker_id=?, lease_expires_at=?,
                progress_text='本机桥接已领取，准备注入目标会话', steps_json=?,
                started_at=COALESCE(started_at, ?), updated_at=?
            WHERE id=? AND status='QUEUED'
            """,
            (new_gen, wid, ts + lease_sec, _pack(steps[-12:]), ts, ts, chosen["id"]),
        )
        sess = con.execute("SELECT * FROM cc_session WHERE id=?", (chosen["session_id"],)).fetchone()
        msg = con.execute("SELECT * FROM cc_message WHERE id=?", (chosen["message_id"],)).fetchone()
        bound_id = sess["gemini_session_id"] if chosen["provider"] == "gemini" else sess["gpt_thread_id"]
        _emit(
            con,
            "delivery_claimed",
            session_id=chosen["session_id"],
            provider=chosen["provider"],
            payload={"delivery_id": chosen["id"], "generation": new_gen, "worker_id": wid},
            now=ts,
        )
        return {
            "delivery_id": chosen["id"],
            "message_id": chosen["message_id"],
            "session_id": chosen["session_id"],
            "provider": chosen["provider"],
            "generation": new_gen,
            "provider_session_id": bound_id,
            "session_title": sess["title"],
            "session_goal": sess["goal"],
            "session_mode": sess["mode"],
            "write_owner": sess["write_owner"],
            "worktree_path": sess["worktree_path"],
            "is_desktop_attached": bool(sess["gpt_session_mode"] == "desktop_attached" and chosen["provider"] == "gpt"),
            "desktop_cwd": sess["worktree_path"],
            "role": sess["gemini_role"] if chosen["provider"] == "gemini" else sess["gpt_role"],
            "content": msg["content"],
            "quote_preview": msg["quote_preview"],
            "is_continue_suggestion": bool(msg["is_continue_suggestion"]),
            "auto_continue_enabled": bool(sess["auto_continue_enabled"]),
        }


def update_delivery_progress(
    path: str | Path | None,
    *,
    delivery_id: str,
    worker_id: str,
    generation: int,
    progress_text: str,
    step_label: str | None = None,
    provider_session_id: str | None = None,
    turn_id: str | None = None,
    lease_seconds: int = 300,
    now: float | None = None,
) -> bool:
    initialize(path)
    ts = now if now is not None else time.time()
    lease_sec = max(30, min(int(lease_seconds), 1800))
    with _connect(path, write=True) as con:
        row = con.execute(
            "SELECT * FROM cc_delivery WHERE id=? AND worker_id=? AND generation=? "
            "AND status IN ('CLAIMED','RUNNING') AND lease_expires_at > ?",
            (delivery_id, worker_id, int(generation), ts),
        ).fetchone()
        if not row:
            return False
        steps = _unpack(row["steps_json"], [])
        if step_label:
            clean_step = _clean_text(step_label, 120)
            if clean_step and (not steps or steps[-1] != clean_step):
                steps.append(clean_step)
        psid = _clean_text(provider_session_id, 128) or row["provider_session_id"]
        tid = _clean_text(turn_id, 128) or row["turn_id"]
        con.execute(
            """
            UPDATE cc_delivery
            SET status='RUNNING', lease_expires_at=?, progress_text=?,
                steps_json=?, provider_session_id=?, turn_id=?, updated_at=?
            WHERE id=?
            """,
            (ts + lease_sec, _clean_text(progress_text, 400), _pack(steps[-12:]), psid, tid, ts, delivery_id),
        )
        if psid:
            col = "gemini_session_id" if row["provider"] == "gemini" else "gpt_thread_id"
            con.execute(
                f"UPDATE cc_session SET {col}=?, updated_at=? WHERE id=?",
                (psid, ts, row["session_id"]),
            )
        _emit(
            con,
            "delivery_progress",
            session_id=row["session_id"],
            provider=row["provider"],
            payload={"delivery_id": delivery_id, "progress_text": _clean_text(progress_text, 240)},
            now=ts,
        )
        return True


def complete_delivery(
    path: str | Path | None,
    *,
    delivery_id: str,
    worker_id: str,
    generation: int,
    status: str,
    reply_text: str | None = None,
    next_action_suggestion: str | None = None,
    requires_decision: bool = False,
    stop_reason: str | None = None,
    provider_session_id: str | None = None,
    turn_id: str | None = None,
    tokens: dict[str, Any] | None = None,
    elapsed_ms: int | None = None,
    error_message: str | None = None,
    now: float | None = None,
) -> dict[str, Any] | None:
    initialize(path)
    ts = now if now is not None else time.time()
    final_status = "COMPLETED" if str(status).lower() in ("completed", "complete", "success") else "FAILED"

    with _connect(path, write=True) as con:
        row = con.execute(
            "SELECT * FROM cc_delivery WHERE id=? AND worker_id=? AND generation=? "
            "AND status IN ('CLAIMED','RUNNING') AND lease_expires_at > ?",
            (delivery_id, worker_id, int(generation), ts),
        ).fetchone()
        if not row:
            return None

        sess = con.execute("SELECT * FROM cc_session WHERE id=?", (row["session_id"],)).fetchone()
        steps = _unpack(row["steps_json"], [])
        psid = _clean_text(provider_session_id, 128) or row["provider_session_id"]
        tid = _clean_text(turn_id, 128) or row["turn_id"]
        reply_msg_id = None
        clean_next = _clean_text(next_action_suggestion or "", 2000) or None
        clean_stop = _clean_text(stop_reason or "", 200) or None
        safe_tokens = tokens if isinstance(tokens, dict) else {}

        if final_status == "COMPLETED":
            clean_reply = _clean_text(reply_text or "", 40_000, required=True)
            steps.append("已完成回复并同步回网页")
            reply_msg_id = "msg-" + uuid.uuid4().hex[:12]
            tag = "等待你拍板" if requires_decision else ("待续推（Tab+发送）" if clean_next else "托管会话回复")
            con.execute(
                """
                INSERT INTO cc_message (
                    id, session_id, sender, target, content, tag,
                    is_continue_suggestion, next_action_suggestion,
                    requires_decision, stop_reason, tokens_json, created_at
                ) VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    reply_msg_id, row["session_id"], row["provider"], clean_reply, tag,
                    1 if clean_next else 0, clean_next,
                    1 if requires_decision else 0, clean_stop, _pack(safe_tokens), ts,
                ),
            )
            con.execute(
                """
                UPDATE cc_delivery
                SET status='COMPLETED', progress_text='已完成并同步回复', steps_json=?,
                    provider_session_id=?, turn_id=?, reply_message_id=?,
                    error_message=NULL, elapsed_ms=?, completed_at=?, updated_at=?
                WHERE id=?
                """,
                (_pack(steps[-12:]), psid, tid, reply_msg_id, elapsed_ms, ts, ts, delivery_id),
            )
            if psid:
                col = "gemini_session_id" if row["provider"] == "gemini" else "gpt_thread_id"
                con.execute(
                    f"UPDATE cc_session SET {col}=COALESCE({col}, ?), updated_at=? WHERE id=?",
                    (psid, ts, row["session_id"]),
                )

            # Bounded Auto-Continue evaluation with strict safety gates.
            # Never reactivate a PAUSED session from a late completion!
            if sess and sess["status"] == "PAUSED":
                con.execute("UPDATE cc_session SET updated_at=? WHERE id=?", (ts, row["session_id"]))
            elif sess and int(sess["auto_continue_enabled"]) == 1:
                used = int(sess["auto_used_rounds"])
                max_r = int(sess["auto_max_rounds"])
                started = float(sess["auto_started_at"] or ts)
                budget_sec = int(sess["auto_budget_minutes"]) * 60
                if requires_decision:
                    con.execute(
                        "UPDATE cc_session SET auto_continue_enabled=0, auto_stop_reason=?, status='WAITING_USER', updated_at=? WHERE id=?",
                        ("AI 提出需人工拍板问题，已按安全门禁停下", ts, row["session_id"]),
                    )
                elif clean_stop not in ("continue_safe", "ready_next_step"):
                    con.execute(
                        "UPDATE cc_session SET auto_continue_enabled=0, auto_stop_reason=?, status='WAITING_USER', updated_at=? WHERE id=?",
                        (f"未满足明确安全续推标记（stop_reason={clean_stop or 'missing'}），已按门禁停下", ts, row["session_id"]),
                    )
                elif not clean_next:
                    con.execute(
                        "UPDATE cc_session SET auto_continue_enabled=0, auto_stop_reason=?, status='ACTIVE', updated_at=? WHERE id=?",
                        ("本轮无待续推建议，自动连续推进结束", ts, row["session_id"]),
                    )
                elif used >= max_r:
                    con.execute(
                        "UPDATE cc_session SET auto_continue_enabled=0, auto_stop_reason=?, status='WAITING_CONTINUE', updated_at=? WHERE id=?",
                        (f"已达最大自动轮数上限（{max_r} 轮），等待人工确认", ts, row["session_id"]),
                    )
                elif (ts - started) >= budget_sec:
                    con.execute(
                        "UPDATE cc_session SET auto_continue_enabled=0, auto_stop_reason=?, status='WAITING_CONTINUE', updated_at=? WHERE id=?",
                        (f"已达自动推进时间预算（{sess['auto_budget_minutes']} 分钟），等待人工确认", ts, row["session_id"]),
                    )
                else:
                    new_used = used + 1
                    con.execute(
                        "UPDATE cc_session SET auto_used_rounds=?, status='ACTIVE', updated_at=? WHERE id=?",
                        (new_used, ts, row["session_id"]),
                    )
                    # Same deterministic idempotency key as frontend sendContinueAction -> zero auto/manual duplicate!
                    _insert_user_message_locked(
                        con,
                        session_id=row["session_id"],
                        content=clean_next,
                        target=row["provider"],
                        tag=f"有界自动续推 ({new_used}/{max_r})",
                        quote_message_id=None,
                        is_continue_suggestion=True,
                        idempotency_key=f"cont-{reply_msg_id}-{row['provider']}",
                        now=ts + 0.001,
                        sender="user",
                    )
            else:
                next_session_status = "WAITING_USER" if requires_decision else ("WAITING_CONTINUE" if clean_next else "ACTIVE")
                con.execute(
                    "UPDATE cc_session SET status=?, updated_at=? WHERE id=?",
                    (next_session_status, ts, row["session_id"]),
                )
        else:
            clean_err = _clean_text(error_message or "执行失败", 800)
            steps.append(f"执行失败：{clean_err[:80]}")
            con.execute(
                """
                UPDATE cc_delivery
                SET status='FAILED', progress_text=?, steps_json=?,
                    error_message=?, elapsed_ms=?, completed_at=?, updated_at=?
                WHERE id=?
                """,
                (clean_err[:240], _pack(steps[-12:]), clean_err, elapsed_ms, ts, ts, delivery_id),
            )
            if sess and int(sess["auto_continue_enabled"]) == 1:
                con.execute(
                    "UPDATE cc_session SET auto_continue_enabled=0, auto_stop_reason=?, status='WAITING_USER', updated_at=? WHERE id=?",
                    (f"执行报错触发自动急停：{clean_err[:120]}", ts, row["session_id"]),
                )

        _emit(
            con,
            "delivery_" + final_status.lower(),
            session_id=row["session_id"],
            provider=row["provider"],
            payload={"delivery_id": delivery_id, "reply_message_id": reply_msg_id, "requires_decision": requires_decision},
            now=ts,
        )
        return {"delivery_id": delivery_id, "status": final_status, "reply_message_id": reply_msg_id}


# ---------------------------------------------------------------------------
# Read Views (Zero Double-Counting Share + Events Feed)
# ---------------------------------------------------------------------------


def _message_view_locked(con: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    deliveries = con.execute(
        "SELECT * FROM cc_delivery WHERE message_id=? ORDER BY provider",
        (row["id"],),
    ).fetchall()
    return {
        "id": row["id"],
        "session_id": row["session_id"],
        "sender": row["sender"],
        "target": row["target"],
        "content": row["content"],
        "tag": row["tag"],
        "quote_message_id": row["quote_message_id"],
        "quote_preview": row["quote_preview"],
        "is_continue_suggestion": bool(row["is_continue_suggestion"]),
        "next_action_suggestion": row["next_action_suggestion"],
        "requires_decision": bool(row["requires_decision"]),
        "stop_reason": row["stop_reason"],
        "tokens": _unpack(row["tokens_json"], {}),
        "created_at": iso_ts(row["created_at"]),
        "deliveries": [
            {
                "id": d["id"],
                "provider": d["provider"],
                "status": d["status"],
                "provider_session_id": d["provider_session_id"],
                "turn_id": d["turn_id"],
                "progress_text": d["progress_text"],
                "steps": _unpack(d["steps_json"], []),
                "reply_message_id": d["reply_message_id"],
                "error_message": d["error_message"],
                "elapsed_ms": d["elapsed_ms"],
                "updated_at": iso_ts(d["updated_at"]),
            }
            for d in deliveries
        ],
    }


def _compute_metrics_locked(con: sqlite3.Connection, sess: sqlite3.Row) -> dict[str, Any]:
    items = con.execute(
        "SELECT owner, state FROM cc_checklist_item WHERE session_id=? ORDER BY ordinal",
        (sess["id"],),
    ).fetchall()
    total = len(items)
    done_items = [i for i in items if i["state"] == "DONE"]
    done_count = len(done_items)
    known_total = bool(sess["known_total"]) and total > 0

    gpt_done = sum(1 for i in done_items if i["owner"] == "gpt")
    gem_done = sum(1 for i in done_items if i["owner"] == "gemini")
    joint_done = sum(1 for i in done_items if i["owner"] == "joint")

    # Zero double-counting: joint deliverables are counted once in their own bucket.
    if done_count > 0:
        gpt_pct = round(gpt_done * 100 / done_count)
        gem_pct = round(gem_done * 100 / done_count)
        joint_pct = max(0, 100 - gpt_pct - gem_pct)
    else:
        gpt_pct = gem_pct = joint_pct = 0

    # Activity stats kept strictly separate from verified deliverable share.
    act_rows = con.execute(
        "SELECT provider, COUNT(*) AS turns, COALESCE(SUM(elapsed_ms), 0) AS total_ms "
        "FROM cc_delivery WHERE session_id=? AND status='COMPLETED' GROUP BY provider",
        (sess["id"],),
    ).fetchall()
    activity = {
        "gpt": {"turns": 0, "elapsed_seconds": 0.0},
        "gemini": {"turns": 0, "elapsed_seconds": 0.0},
    }
    for r in act_rows:
        if r["provider"] in activity:
            activity[r["provider"]] = {
                "turns": int(r["turns"]),
                "elapsed_seconds": round(float(r["total_ms"] or 0) / 1000.0, 1),
            }

    return {
        "known_total": known_total,
        "percentage_allowed": known_total,
        "total_items": total,
        "done_items": done_count,
        "remaining_items": max(0, total - done_count),
        "deliverable_share": {
            "gpt_done": gpt_done,
            "gemini_done": gem_done,
            "joint_done": joint_done,
            "gpt_pct": gpt_pct,
            "gemini_pct": gem_pct,
            "joint_pct": joint_pct,
        },
        "activity_stats": activity,
    }


def _pending_continue_locked(con: sqlite3.Connection, session_id: str) -> dict[str, Any] | None:
    row = con.execute(
        """
        SELECT id, sender, content, next_action_suggestion, requires_decision, stop_reason, created_at
        FROM cc_message
        WHERE session_id=? AND sender IN ('gemini','gpt')
          AND (next_action_suggestion IS NOT NULL OR requires_decision=1)
        ORDER BY created_at DESC LIMIT 1
        """,
        (session_id,),
    ).fetchone()
    if not row:
        return None
    # Check if user already sent a newer message after this suggestion.
    newer_user = con.execute(
        "SELECT 1 FROM cc_message WHERE session_id=? AND sender='user' AND created_at > ?",
        (session_id, row["created_at"]),
    ).fetchone()
    if newer_user:
        return None
    return {
        "message_id": row["id"],
        "provider": row["sender"],
        "summary": row["content"][:280],
        "next_action_suggestion": row["next_action_suggestion"],
        "requires_decision": bool(row["requires_decision"]),
        "stop_reason": row["stop_reason"],
        "created_at": iso_ts(row["created_at"]),
    }


def _agent_live_state_locked(con: sqlite3.Connection, sess: sqlite3.Row, provider: str) -> dict[str, Any] | None:
    if sess["mode"] != "both" and sess["mode"] != provider:
        return None
    latest_dlv = con.execute(
        "SELECT * FROM cc_delivery WHERE session_id=? AND provider=? "
        "ORDER BY CASE status WHEN 'RUNNING' THEN 0 WHEN 'CLAIMED' THEN 1 WHEN 'QUEUED' THEN 2 ELSE 3 END, "
        "created_at DESC LIMIT 1",
        (sess["id"], provider),
    ).fetchone()
    latest_reply = con.execute(
        "SELECT content, created_at, next_action_suggestion, requires_decision FROM cc_message "
        "WHERE session_id=? AND sender=? ORDER BY created_at DESC LIMIT 1",
        (sess["id"], provider),
    ).fetchone()
    if latest_dlv and latest_dlv["status"] in ("QUEUED", "CLAIMED", "RUNNING"):
        state = latest_dlv["status"]
        detail = latest_dlv["progress_text"] or "处理中"
    elif latest_dlv and latest_dlv["status"] == "FAILED":
        state = "FAILED"
        detail = latest_dlv["error_message"] or "执行失败"
    elif latest_reply and latest_reply["requires_decision"]:
        state = "WAITING_USER"
        detail = "等待你拍板"
    elif latest_reply and latest_reply["next_action_suggestion"]:
        state = "WAITING_CONTINUE"
        detail = "本轮完成 · 待续推 (Tab+发送)"
    else:
        state = "IDLE"
        detail = "空闲就绪"

    return {
        "provider": provider,
        "role": sess["gemini_role"] if provider == "gemini" else sess["gpt_role"],
        "session_mode": sess["gemini_session_mode"] if provider == "gemini" else sess["gpt_session_mode"],
        "provider_session_id": sess["gemini_session_id"] if provider == "gemini" else sess["gpt_thread_id"],
        "has_write_lock": sess["write_owner"] == provider,
        "state": state,
        "detail": detail,
        "last_reply_preview": (latest_reply["content"][:320] if latest_reply else ""),
        "last_updated_at": iso_ts(
            latest_dlv["updated_at"] if latest_dlv else (latest_reply["created_at"] if latest_reply else sess["updated_at"])
        ),
    }


def _session_summary_locked(con: sqlite3.Connection, sess: sqlite3.Row) -> dict[str, Any]:
    metrics = _compute_metrics_locked(con, sess)
    pending_continue = _pending_continue_locked(con, sess["id"])
    return {
        "id": sess["id"],
        "title": sess["title"],
        "goal": sess["goal"],
        "mode": sess["mode"],
        "stage_text": sess["stage_text"],
        "status": sess["status"],
        "write_owner": sess["write_owner"],
        "worktree_path": sess["worktree_path"],
        "auto_continue": {
            "enabled": bool(sess["auto_continue_enabled"]),
            "max_rounds": int(sess["auto_max_rounds"]),
            "used_rounds": int(sess["auto_used_rounds"]),
            "budget_minutes": int(sess["auto_budget_minutes"]),
            "started_at": iso_ts(sess["auto_started_at"]),
            "stop_reason": sess["auto_stop_reason"],
        },
        "metrics": metrics,
        "pending_continue": pending_continue,
        "agents": {
            "gemini": _agent_live_state_locked(con, sess, "gemini"),
            "gpt": _agent_live_state_locked(con, sess, "gpt"),
        },
        "scope_changes": _unpack(sess["scope_changes_json"], []),
        "created_at": iso_ts(sess["created_at"]),
        "updated_at": iso_ts(sess["updated_at"]),
    }


def _session_detail_locked(con: sqlite3.Connection, session_id: str) -> dict[str, Any]:
    sess = con.execute("SELECT * FROM cc_session WHERE id=?", (session_id,)).fetchone()
    if not sess:
        raise KeyError("session not found")
    summary = _session_summary_locked(con, sess)
    checklist_rows = con.execute(
        "SELECT * FROM cc_checklist_item WHERE session_id=? ORDER BY ordinal",
        (session_id,),
    ).fetchall()
    msg_rows = con.execute(
        "SELECT * FROM cc_message WHERE session_id=? ORDER BY created_at ASC LIMIT 200",
        (session_id,),
    ).fetchall()
    summary["checklist"] = [
        {
            "id": r["id"],
            "ordinal": int(r["ordinal"]),
            "title": r["title"],
            "owner": r["owner"],
            "state": r["state"],
            "evidence_note": r["evidence_note"],
            "updated_at": iso_ts(r["updated_at"]),
        }
        for r in checklist_rows
    ]
    summary["messages"] = [_message_view_locked(con, m) for m in msg_rows]
    return summary


def list_sessions(path: str | Path | None, *, limit: int = 30) -> list[dict[str, Any]]:
    initialize(path)
    with _connect(path) as con:
        rows = con.execute(
            "SELECT * FROM cc_session ORDER BY updated_at DESC LIMIT ?",
            (max(1, min(int(limit), 100)),),
        ).fetchall()
        return [_session_summary_locked(con, r) for r in rows]


def get_session_detail(path: str | Path | None, session_id: str) -> dict[str, Any] | None:
    initialize(path)
    with _connect(path) as con:
        try:
            return _session_detail_locked(con, session_id)
        except KeyError:
            return None


def list_events(
    path: str | Path | None,
    *,
    after_seq: int = 0,
    limit: int = 100,
) -> dict[str, Any]:
    initialize(path)
    cap = max(1, min(int(limit), 200))
    with _connect(path) as con:
        rows = con.execute(
            "SELECT * FROM cc_event WHERE seq > ? ORDER BY seq ASC LIMIT ?",
            (max(0, int(after_seq)), cap),
        ).fetchall()
        latest = con.execute("SELECT COALESCE(MAX(seq), 0) FROM cc_event").fetchone()[0]
    return {
        "latest_seq": int(latest or 0),
        "events": [
            {
                "seq": int(r["seq"]),
                "event_type": r["event_type"],
                "session_id": r["session_id"],
                "provider": r["provider"],
                "host_id": r["host_id"],
                "payload": _unpack(r["payload_json"], {}),
                "created_at": iso_ts(r["created_at"]),
            }
            for r in rows
        ],
    }
