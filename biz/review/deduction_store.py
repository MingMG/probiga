# -*- coding: utf-8 -*-
"""Release-independent storage, checkpointing, and HMAC chunked sync for daily deduction artifacts."""
from __future__ import annotations

import base64
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import tempfile
from typing import Any, Mapping
import uuid

import httpx
from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.common.qmt_linux_ingest_protocol import (
    QmtLinuxIngestProtocolError,
    new_request_headers,
    validate_sha256,
    verify_signed_response,
)

CHINA_TZ = timezone(timedelta(hours=8))
ROOT_DIR = Path(__file__).resolve().parents[2]
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_UPLOAD_ID_RE = re.compile(r"^[0-9a-f]{16,64}$")
ACTIVE_HTML_RE = re.compile(r"(?i)<script\b|javascript\s*:|\bon[a-z]+\s*=")
CHUNK_SCHEMA = "probiga.deduction-artifact-chunk.v1"
COMMIT_SCHEMA = "probiga.deduction-artifact-commit.v1"
DEFAULT_UPLOAD_CHUNK_BYTES = 3 * 1024 * 1024  # ~4.1 MB base64 JSON, well under nginx 10m limit
MAX_CHUNK_RAW_BYTES = 4 * 1024 * 1024
MAX_HTML_BYTES = 8 * 1024 * 1024
MAX_MP4_BYTES = 160 * 1024 * 1024


class DeductionStoreError(RuntimeError):
    """Raised when deduction artifact storage or verification fails."""


def canonical_trade_date(value: object) -> str:
    text_val = str(value or "").strip()[:10]
    if not _DATE_RE.fullmatch(text_val):
        raise ValueError("trade_date 格式应为 YYYY-MM-DD")
    return date.fromisoformat(text_val).isoformat()


def deduction_runtime_root() -> Path:
    """Resolve persistent storage outside immutable release checkouts and audited job logs."""
    explicit = os.environ.get("PROBIGA_DEDUCTION_DIR", "").strip()
    if explicit:
        return Path(explicit)
    data_acc = os.environ.get("PROBIGA_DATA_ACCEPTANCE_ROOT", "").strip()
    if data_acc:
        return Path(data_acc) / "deduction_studio"
    if os.name != "nt":
        linux_acc = Path("/var/lib/probiga/data-acceptance")
        if linux_acc.is_dir() and os.access(linux_acc, os.W_OK | os.X_OK):
            return linux_acc / "deduction_studio"
    return ROOT_DIR / "data" / "deduction_studio"


def deduction_day_dir(trade_date: str, *, create: bool = True) -> Path:
    canonical = canonical_trade_date(trade_date)
    day_dir = deduction_runtime_root() / canonical
    if create:
        day_dir.mkdir(parents=True, exist_ok=True)
    return day_dir


def _atomic_write_bytes(target: Path, data: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", dir=str(target.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _atomic_write_text(target: Path, text_val: str) -> None:
    _atomic_write_bytes(target, str(text_val).encode("utf-8"))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def plan_source_digest(plan: Mapping[str, Any]) -> str:
    """Compute a stable SHA-256 over factual plan contents (ignoring volatile wall-clock fields)."""
    stable = {
        "trade_date": plan.get("trade_date"),
        "prev_trade_date": plan.get("prev_trade_date"),
        "summary": plan.get("summary"),
        "slides": plan.get("slides"),
        "scenarios": plan.get("scenarios"),
        "watch_items": plan.get("watch_items"),
        "counter_evidence": plan.get("counter_evidence"),
    }
    raw = json.dumps(stable, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def read_deduction_meta(day_dir: Path) -> dict[str, Any]:
    meta_path = day_dir / "meta.json"
    if not meta_path.is_file():
        return {}
    try:
        parsed = json.loads(meta_path.read_text(encoding="utf-8"))
        return dict(parsed) if isinstance(parsed, Mapping) else {}
    except (OSError, ValueError, json.JSONDecodeError):
        return {}


def write_deduction_meta(day_dir: Path, payload: Mapping[str, Any]) -> dict[str, Any]:
    record = dict(payload)
    record.setdefault("updated_at", datetime.now(CHINA_TZ).isoformat(timespec="seconds"))
    _atomic_write_text(day_dir / "meta.json", json.dumps(record, ensure_ascii=False, indent=2, default=str))
    return record


def save_html_artifact_cache(plan: Mapping[str, Any], html_text: str) -> Path:
    """Persist Option A plan + HTML without clobbering any ready Option C video metadata."""
    canonical = canonical_trade_date(plan.get("trade_date"))
    day_dir = deduction_day_dir(canonical, create=True)
    html_path = day_dir / f"deduction_{canonical}.html"
    script_path = day_dir / f"deduction_{canonical}_script.json"
    _atomic_write_text(html_path, html_text)
    _atomic_write_text(script_path, json.dumps(plan, ensure_ascii=False, indent=2, default=str))

    meta = read_deduction_meta(day_dir)
    mp4_path = day_dir / f"deduction_{canonical}.mp4"
    has_video = mp4_path.is_file() and mp4_path.stat().st_size >= 1024
    meta.update(
        {
            "trade_date": canonical,
            "title": str(plan.get("title") or f"{canonical} 客观复盘演绎"),
            "source_sha256": plan_source_digest(plan),
            "html_cached": True,
            "status": "ready" if has_video else "html_only",
            "html_updated_at": datetime.now(CHINA_TZ).isoformat(timespec="seconds"),
        }
    )
    if has_video:
        meta["mp4_bytes"] = int(mp4_path.stat().st_size)
    write_deduction_meta(day_dir, meta)
    return html_path


def day_artifact_status(canonical_date: str) -> dict[str, Any]:
    """Inspect cached HTML/MP4/SRT status for one date without throwing."""
    canonical = canonical_trade_date(canonical_date)
    day_dir = deduction_day_dir(canonical, create=False)
    mp4_path = day_dir / f"deduction_{canonical}.mp4"
    html_path = day_dir / f"deduction_{canonical}.html"
    srt_path = day_dir / f"deduction_{canonical}.srt"
    script_path = day_dir / f"deduction_{canonical}_script.json"
    meta = read_deduction_meta(day_dir)
    has_video = mp4_path.is_file() and mp4_path.stat().st_size >= 1024
    mp4_bytes = int(mp4_path.stat().st_size) if has_video else 0
    return {
        "trade_date": canonical,
        "status": "ready" if has_video else ("html_only" if html_path.is_file() else "pending"),
        "has_video": has_video,
        "mp4_bytes": mp4_bytes,
        "duration_seconds": meta.get("duration_seconds"),
        "video_sha256": str(meta.get("video_sha256") or ""),
        "source_sha256": str(meta.get("source_sha256") or ""),
        "voice": str(meta.get("voice") or ""),
        "generator_host": str(meta.get("generator_host") or ""),
        "generated_at": str(meta.get("video_generated_at") or meta.get("generated_at") or meta.get("updated_at") or ""),
        "has_srt": srt_path.is_file(),
        "has_script": script_path.is_file(),
        "html_cached": html_path.is_file(),
        "html_url": f"/api/hot-data/daily-review/deduction?review_date={canonical}&format=html",
        "video_url": f"/api/hot-data/daily-review/deduction/video?review_date={canonical}&download=true",
        "srt_url": f"/api/hot-data/daily-review/deduction/srt?review_date={canonical}",
    }


def list_deduction_catalog(engine: Engine | None = None, *, limit: int = 30) -> list[dict[str, Any]]:
    """Return available closed sessions + cached video/dashboard readiness, newest first."""
    candidates: set[str] = set()
    root = deduction_runtime_root()
    if root.is_dir():
        for child in root.iterdir():
            if child.is_dir() and _DATE_RE.fullmatch(child.name):
                candidates.add(child.name)
    if engine is not None:
        try:
            with engine.connect() as conn:
                rows = conn.execute(
                    text(
                        "SELECT DISTINCT DATE_FORMAT(review_date, '%Y-%m-%d') AS d "
                        "FROM st_quant_review_digest WHERE adjust_type=0 ORDER BY d DESC LIMIT :lim"
                    ),
                    {"lim": int(limit)},
                ).fetchall()
            for row in rows:
                if row[0]:
                    candidates.add(str(row[0]))
        except Exception:
            pass
    ordered = sorted(candidates, reverse=True)[:limit]
    return [day_artifact_status(d) for d in ordered]


def prune_old_deduction_videos(*, keep_days: int = 45) -> list[str]:
    """Delete old MP4 binaries beyond retention while preserving lightweight HTML/JSON."""
    root = deduction_runtime_root()
    if not root.is_dir():
        return []
    video_dirs: list[tuple[str, Path]] = []
    for child in root.iterdir():
        if child.is_dir() and _DATE_RE.fullmatch(child.name):
            mp4 = child / f"deduction_{child.name}.mp4"
            if mp4.is_file():
                video_dirs.append((child.name, mp4))
    video_dirs.sort(key=lambda item: item[0], reverse=True)
    removed: list[str] = []
    for d, mp4 in video_dirs[max(1, int(keep_days)) :]:
        mp4.unlink(missing_ok=True)
        removed.append(d)
    return removed


def _validate_upload_id(upload_id: object) -> str:
    val = str(upload_id or "").strip().lower()
    if not _UPLOAD_ID_RE.fullmatch(val):
        raise DeductionStoreError("upload_id 格式非法")
    return val


def stage_deduction_chunk(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Verify and store one signed MP4 chunk inside a private staging directory."""
    if payload.get("schema") != CHUNK_SCHEMA:
        raise DeductionStoreError("deduction chunk schema differs")
    trade_date = canonical_trade_date(payload.get("trade_date"))
    upload_id = _validate_upload_id(payload.get("upload_id"))
    chunk_index = int(payload.get("chunk_index", -1))
    total_chunks = int(payload.get("total_chunks", 0))
    if total_chunks < 1 or total_chunks > 128 or chunk_index < 0 or chunk_index >= total_chunks:
        raise DeductionStoreError("chunk index out of range")
    expected_sha = validate_sha256(payload.get("chunk_sha256"), field="chunk_sha256")
    try:
        raw = base64.b64decode(str(payload.get("chunk_b64") or ""), validate=True)
    except Exception as exc:
        raise DeductionStoreError("chunk_b64 decode failed") from exc
    if not raw or len(raw) > MAX_CHUNK_RAW_BYTES:
        raise DeductionStoreError("chunk size out of bounds")
    if hashlib.sha256(raw).hexdigest() != expected_sha:
        raise DeductionStoreError("chunk SHA-256 mismatch")

    stage_dir = deduction_runtime_root() / ".staging" / f"{trade_date}_{upload_id}"
    stage_dir.mkdir(parents=True, exist_ok=True)
    part_path = stage_dir / f"part_{chunk_index:04d}.bin"
    _atomic_write_bytes(part_path, raw)
    return {
        "status": "staged",
        "trade_date": trade_date,
        "upload_id": upload_id,
        "chunk_index": chunk_index,
        "chunk_bytes": len(raw),
    }


def commit_deduction_artifact(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Assemble staged chunks, validate ISO-BMFF MP4 + SHA-256, and commit atomically."""
    if payload.get("schema") != COMMIT_SCHEMA:
        raise DeductionStoreError("deduction commit schema differs")
    trade_date = canonical_trade_date(payload.get("trade_date"))
    upload_id = _validate_upload_id(payload.get("upload_id"))
    total_chunks = int(payload.get("total_chunks", 0))
    expected_bytes = int(payload.get("mp4_bytes", 0))
    expected_sha = validate_sha256(payload.get("mp4_sha256"), field="mp4_sha256")
    if total_chunks < 1 or expected_bytes < 1024 or expected_bytes > MAX_MP4_BYTES:
        raise DeductionStoreError("invalid committed MP4 bounds")

    stage_dir = deduction_runtime_root() / ".staging" / f"{trade_date}_{upload_id}"
    if not stage_dir.is_dir():
        raise DeductionStoreError("staging upload missing")

    assembled = bytearray()
    for idx in range(total_chunks):
        part_path = stage_dir / f"part_{idx:04d}.bin"
        if not part_path.is_file():
            raise DeductionStoreError(f"missing staged chunk {idx}")
        assembled.extend(part_path.read_bytes())

    mp4_bytes = bytes(assembled)
    if len(mp4_bytes) != expected_bytes:
        raise DeductionStoreError("assembled MP4 size mismatch")
    if hashlib.sha256(mp4_bytes).hexdigest() != expected_sha:
        raise DeductionStoreError("assembled MP4 SHA-256 mismatch")
    if mp4_bytes[4:8] != b"ftyp":
        raise DeductionStoreError("assembled payload is not a valid MP4 container")

    html_text = str(payload.get("html_text") or "")
    srt_text = str(payload.get("srt_text") or "")
    script_text = str(payload.get("script_json_text") or "")
    if len(html_text.encode("utf-8")) > MAX_HTML_BYTES or len(script_text.encode("utf-8")) > MAX_HTML_BYTES:
        raise DeductionStoreError("companion text artifact exceeds size bound")

    day_dir = deduction_day_dir(trade_date, create=True)
    if html_text.strip():
        if ACTIVE_HTML_RE.search(html_text):
            raise DeductionStoreError("html_text contains active script content and is rejected")
        _atomic_write_text(day_dir / f"deduction_{trade_date}.html", html_text)
    if srt_text.strip():
        _atomic_write_text(day_dir / f"deduction_{trade_date}.srt", srt_text)
    if script_text.strip():
        _atomic_write_text(day_dir / f"deduction_{trade_date}_script.json", script_text)

    mp4_target = day_dir / f"deduction_{trade_date}.mp4"
    _atomic_write_bytes(mp4_target, mp4_bytes)

    meta_in = payload.get("meta") if isinstance(payload.get("meta"), Mapping) else {}
    committed_meta = {
        **(dict(meta_in)),
        "trade_date": trade_date,
        "status": "ready",
        "mp4_bytes": len(mp4_bytes),
        "video_sha256": expected_sha,
        "html_cached": bool(html_text.strip()) or (day_dir / f"deduction_{trade_date}.html").is_file(),
        "committed_at": datetime.now(CHINA_TZ).isoformat(timespec="seconds"),
    }
    write_deduction_meta(day_dir, committed_meta)

    for item in stage_dir.iterdir():
        item.unlink(missing_ok=True)
    stage_dir.rmdir()
    prune_old_deduction_videos()

    return {
        "status": "ready",
        "trade_date": trade_date,
        "mp4_bytes": len(mp4_bytes),
        "video_sha256": expected_sha,
    }


def upload_deduction_artifacts(
    day_dir: Path,
    trade_date: str,
    *,
    server_url: str,
    secret: str,
    timeout: float = 90.0,
) -> dict[str, Any]:
    """Push rendered local MP4 + companion dashboard files to production using signed chunks."""
    canonical = canonical_trade_date(trade_date)
    if not str(secret or "").strip():
        raise DeductionStoreError("PROBIGA_AI_BRIDGE_TOKEN is required for deduction upload")
    mp4_path = day_dir / f"deduction_{canonical}.mp4"
    if not mp4_path.is_file():
        raise DeductionStoreError(f"MP4 file missing: {mp4_path}")
    mp4_raw = mp4_path.read_bytes()
    mp4_sha = hashlib.sha256(mp4_raw).hexdigest()
    html_path = day_dir / f"deduction_{canonical}.html"
    srt_path = day_dir / f"deduction_{canonical}.srt"
    script_path = day_dir / f"deduction_{canonical}_script.json"
    meta = read_deduction_meta(day_dir)
    if not meta.get("generator_host"):
        meta["generator_host"] = socket.gethostname()

    upload_id = uuid.uuid4().hex
    chunks = [
        mp4_raw[pos : pos + DEFAULT_UPLOAD_CHUNK_BYTES]
        for pos in range(0, len(mp4_raw), DEFAULT_UPLOAD_CHUNK_BYTES)
    ]
    total_chunks = len(chunks)
    base = str(server_url).rstrip("/")

    with httpx.Client(timeout=timeout, trust_env=False) as client:
        for idx, chunk in enumerate(chunks):
            body = {
                "schema": CHUNK_SCHEMA,
                "upload_id": upload_id,
                "trade_date": canonical,
                "chunk_index": idx,
                "total_chunks": total_chunks,
                "chunk_sha256": hashlib.sha256(chunk).hexdigest(),
                "chunk_b64": base64.b64encode(chunk).decode("ascii"),
            }
            headers = {
                **new_request_headers(secret, body),
                "Content-Type": "application/json",
            }
            resp = client.post(
                f"{base}/api/qmt-ingest/deduction-artifact/chunk",
                content=json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8"),
                headers=headers,
            )
            if resp.status_code != 200:
                raise DeductionStoreError(f"chunk {idx} upload HTTP {resp.status_code}: {resp.text[:300]}")
            verify_signed_response(secret, resp.json())

        commit_body = {
            "schema": COMMIT_SCHEMA,
            "upload_id": upload_id,
            "trade_date": canonical,
            "total_chunks": total_chunks,
            "mp4_bytes": len(mp4_raw),
            "mp4_sha256": mp4_sha,
            "html_text": html_path.read_text(encoding="utf-8") if html_path.is_file() else "",
            "srt_text": srt_path.read_text(encoding="utf-8") if srt_path.is_file() else "",
            "script_json_text": script_path.read_text(encoding="utf-8") if script_path.is_file() else "",
            "meta": meta,
        }
        commit_headers = {
            **new_request_headers(secret, commit_body),
            "Content-Type": "application/json",
        }
        commit_resp = client.post(
            f"{base}/api/qmt-ingest/deduction-artifact/commit",
            content=json.dumps(
                commit_body, ensure_ascii=False, sort_keys=True, separators=(",", ":")
            ).encode("utf-8"),
            headers=commit_headers,
        )
        if commit_resp.status_code != 200:
            raise DeductionStoreError(
                f"commit upload HTTP {commit_resp.status_code}: {commit_resp.text[:300]}"
            )
        verified = verify_signed_response(secret, commit_resp.json())
        if verified.get("video_sha256") != mp4_sha:
            raise DeductionStoreError("server readback video_sha256 mismatch")
        return verified
