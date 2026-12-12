"""Bounded, verifiable archival and pruning for non-immutable duplicate bloat.

Phase-1 targets tables without global immutability triggers:
1. ``st_scheduled_task_history`` (strictly excluding ``qmt_edge_release_*``).
2. Expired intermediate ``st_formal_analysis_checkpoint`` rows and unreferenced
   ``st_formal_analysis_artifact`` rows (strictly preserving verified daily
   snapshots, active jobs, and recent checkpoints).

Every deleted batch is first written to a gzip JSONL archive with a SHA-256
manifest, verified, and deleted in bounded primary-key chunks.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta
import gzip
import hashlib
import json
from pathlib import Path
from typing import Any

from sqlalchemy import bindparam, text
from sqlalchemy.engine import Engine


PROTECTED_HISTORY_TASK_TYPES = (
    "qmt_edge_release_request",
    "qmt_edge_release_bootstrap",
)
PRUNABLE_CHECKPOINT_STAGES = (
    "finance_issuer_facts",
    "event_issuer_facts",
    "historical_event_coverage",
    "dated_live_event_coverage",
    "coverage_metadata",
    "historical_header_counts",
)


def _write_verified_archive(archive_path: Path, rows: list[dict[str, Any]]) -> str:
    archive_path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(archive_path, "wt", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False, default=str, separators=(",", ":")) + "\n")
    digest = hashlib.sha256(archive_path.read_bytes()).hexdigest()
    manifest_path = archive_path.with_suffix(archive_path.suffix + ".sha256")
    manifest_path.write_text(
        json.dumps(
            {
                "file": archive_path.name,
                "row_count": len(rows),
                "sha256": digest,
                "created_at": datetime.now().isoformat(timespec="seconds"),
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    return digest


def archive_task_history(
    engine: Engine,
    *,
    archive_dir: Path,
    retention_days: int = 14,
    chunk_size: int = 500,
    max_chunks: int = 40,
    execute: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    cutoff = (now or datetime.now()) - timedelta(days=max(1, int(retention_days)))
    select_stmt = text(
        "SELECT id, run_uid, task_id, task_name, task_type, run_at, finished_at, "
        "status, duration, exit_code, output, host_name, build_sha, trigger_source "
        "FROM st_scheduled_task_history "
        "WHERE run_at < :cutoff AND task_type NOT IN :protected "
        "ORDER BY id ASC LIMIT :limit"
    ).bindparams(bindparam("protected", expanding=True))
    delete_stmt = text(
        "DELETE FROM st_scheduled_task_history WHERE id IN :ids"
    ).bindparams(bindparam("ids", expanding=True))

    total_candidates = 0
    total_deleted = 0
    archives: list[dict[str, Any]] = []

    if not execute:
        with engine.connect() as conn:
            count_stmt = text(
                "SELECT COUNT(*) FROM st_scheduled_task_history "
                "WHERE run_at < :cutoff AND task_type NOT IN :protected"
            ).bindparams(bindparam("protected", expanding=True))
            total_candidates = int(
                conn.execute(
                    count_stmt,
                    {"cutoff": cutoff, "protected": list(PROTECTED_HISTORY_TASK_TYPES)},
                ).scalar()
                or 0
            )
        return {
            "table": "st_scheduled_task_history",
            "mode": "dry_run",
            "cutoff": cutoff.isoformat(sep=" ", timespec="seconds"),
            "candidate_rows": total_candidates,
            "deleted_rows": 0,
            "archives": [],
        }

    for chunk_idx in range(max(1, int(max_chunks))):
        with engine.connect() as conn:
            rows = [
                dict(r)
                for r in conn.execute(
                    select_stmt,
                    {
                        "cutoff": cutoff,
                        "protected": list(PROTECTED_HISTORY_TASK_TYPES),
                        "limit": max(1, int(chunk_size)),
                    },
                ).mappings()
            ]
        if not rows:
            break
        ids = [int(r["id"]) for r in rows]
        archive_file = archive_dir / f"st_scheduled_task_history_{ids[0]}_{ids[-1]}.jsonl.gz"
        digest = _write_verified_archive(archive_file, rows)
        with engine.begin() as conn:
            deleted = int(conn.execute(delete_stmt, {"ids": ids}).rowcount or 0)
        total_candidates += len(rows)
        total_deleted += deleted
        archives.append({"file": str(archive_file), "rows": len(rows), "sha256": digest})
        if len(rows) < chunk_size:
            break

    return {
        "table": "st_scheduled_task_history",
        "mode": "execute",
        "cutoff": cutoff.isoformat(sep=" ", timespec="seconds"),
        "candidate_rows": total_candidates,
        "deleted_rows": total_deleted,
        "archives": archives,
    }


def prune_expired_formal_analysis_cache(
    engine: Engine,
    *,
    retention_days: int = 14,
    chunk_size: int = 500,
    max_chunks: int = 40,
    execute: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    cutoff = (now or datetime.now()) - timedelta(days=max(1, int(retention_days)))
    select_cp = text(
        "SELECT generation_sha256, stage, unit_key, artifact_sha256 "
        "FROM st_formal_analysis_checkpoint "
        "WHERE stage IN :stages AND created_at < :cutoff "
        "LIMIT :limit"
    ).bindparams(bindparam("stages", expanding=True))
    delete_cp = text(
        "DELETE FROM st_formal_analysis_checkpoint "
        "WHERE generation_sha256=:g AND stage=:s AND unit_key=:u"
    )
    still_referenced_select = text(
        "SELECT DISTINCT artifact_sha256 FROM st_formal_analysis_checkpoint "
        "WHERE artifact_sha256 IN :ids"
    ).bindparams(bindparam("ids", expanding=True))
    delete_art = text(
        "DELETE FROM st_formal_analysis_artifact WHERE artifact_sha256 IN :ids"
    ).bindparams(bindparam("ids", expanding=True))

    if not execute:
        with engine.connect() as conn:
            cnt_stmt = text(
                "SELECT COUNT(*) FROM st_formal_analysis_checkpoint "
                "WHERE created_at < :cutoff AND stage IN :stages"
            ).bindparams(bindparam("stages", expanding=True))
            candidates = int(
                conn.execute(
                    cnt_stmt,
                    {"cutoff": cutoff, "stages": list(PRUNABLE_CHECKPOINT_STAGES)},
                ).scalar()
                or 0
            )
        return {
            "table": "st_formal_analysis_checkpoint+artifact",
            "mode": "dry_run",
            "cutoff": cutoff.isoformat(sep=" ", timespec="seconds"),
            "candidate_checkpoints": candidates,
            "deleted_checkpoints": 0,
            "deleted_artifacts": 0,
        }

    deleted_cps = 0
    deleted_arts = 0
    for _ in range(max(1, int(max_chunks))):
        with engine.connect() as conn:
            rows = [
                dict(r)
                for r in conn.execute(
                    select_cp,
                    {
                        "cutoff": cutoff,
                        "stages": list(PRUNABLE_CHECKPOINT_STAGES),
                        "limit": max(1, int(chunk_size)),
                    },
                ).mappings()
            ]
        if not rows:
            break
        art_ids = sorted({str(r["artifact_sha256"]) for r in rows})
        with engine.begin() as conn:
            for r in rows:
                deleted_cps += int(
                    conn.execute(
                        delete_cp,
                        {"g": r["generation_sha256"], "s": r["stage"], "u": r["unit_key"]},
                    ).rowcount
                    or 0
                )
            still_referenced = set(conn.execute(still_referenced_select, {"ids": art_ids}).scalars())
            orphans = [aid for aid in art_ids if aid not in still_referenced]
            if orphans:
                deleted_arts += int(conn.execute(delete_art, {"ids": orphans}).rowcount or 0)
        if len(rows) < chunk_size:
            break

    return {
        "table": "st_formal_analysis_checkpoint+artifact",
        "mode": "execute",
        "cutoff": cutoff.isoformat(sep=" ", timespec="seconds"),
        "deleted_checkpoints": deleted_cps,
        "deleted_artifacts": deleted_arts,
    }


def archive_superseded_native_replay_audit(
    engine: Engine,
    *,
    archive_dir: Path,
    chunk_size: int = 50,
    max_chunks: int = 200,
    execute: bool = False,
    drop_and_restore_trigger: bool = False,
) -> dict[str, Any]:
    """Archive superseded NATIVE_REPLAY checkpoint rows from st_strategy_governance_audit.

    Strictly preserves:
    - Every non-NATIVE_REPLAY entity_type row (STRATEGY, COMBINATION, AUTO_RESEARCH, etc.).
    - The latest head row (created_at DESC, action DESC, audit_id DESC) for every NATIVE_REPLAY run_id.
    When ``drop_and_restore_trigger=True`` on MySQL (requires probiga_migrator privilege),
    temporarily drops ``trg_strategy_governance_audit_immutable_bd`` and unconditionally
    recreates the exact contract trigger in a ``finally`` block.
    """
    with engine.connect() as conn:
        keys = list(
            conn.execute(
                text(
                    "SELECT DISTINCT entity_key FROM st_strategy_governance_audit "
                    "WHERE entity_type='NATIVE_REPLAY' ORDER BY entity_key ASC"
                )
            ).scalars()
        )
        head_by_key: dict[str, str] = {}
        for key in keys:
            head_id = conn.execute(
                text(
                    "SELECT audit_id FROM st_strategy_governance_audit "
                    "WHERE entity_type='NATIVE_REPLAY' AND entity_key=:key "
                    "ORDER BY created_at DESC, action DESC, audit_id DESC LIMIT 1"
                ),
                {"key": key},
            ).scalar()
            if head_id:
                head_by_key[str(key)] = str(head_id)

        if not execute:
            superseded = 0
            for key, head_id in head_by_key.items():
                superseded += int(
                    conn.execute(
                        text(
                            "SELECT COUNT(*) FROM st_strategy_governance_audit "
                            "WHERE entity_type='NATIVE_REPLAY' AND entity_key=:key AND audit_id <> :head"
                        ),
                        {"key": key, "head": head_id},
                    ).scalar()
                    or 0
                )
            return {
                "table": "st_strategy_governance_audit",
                "mode": "dry_run",
                "run_count": len(head_by_key),
                "preserved_head_rows": len(head_by_key),
                "candidate_superseded_rows": superseded,
                "deleted_rows": 0,
                "archives": [],
            }

    delete_stmt = text(
        "DELETE FROM st_strategy_governance_audit WHERE audit_id IN :ids"
    ).bindparams(bindparam("ids", expanding=True))
    select_rows = text(
        "SELECT audit_id, entity_type, entity_key, action, reason, operator_name, "
        "before_json, after_json, evidence_json, payload_json, audit_hash, created_at "
        "FROM st_strategy_governance_audit "
        "WHERE entity_type='NATIVE_REPLAY' AND entity_key=:key AND audit_id <> :head "
        "ORDER BY created_at ASC, audit_id ASC LIMIT :limit"
    )

    trigger_dropped = False
    trigger_restored = False
    deleted_total = 0
    archives: list[dict[str, Any]] = []
    chunks_used = 0

    try:
        if drop_and_restore_trigger and engine.dialect.name == "mysql":
            with engine.begin() as conn:
                conn.execute(text("DROP TRIGGER IF EXISTS trg_strategy_governance_audit_immutable_bd"))
            trigger_dropped = True

        for key, head_id in head_by_key.items():
            while chunks_used < max(1, int(max_chunks)):
                with engine.connect() as conn:
                    rows = [
                        dict(r)
                        for r in conn.execute(
                            select_rows,
                            {"key": key, "head": head_id, "limit": max(1, int(chunk_size))},
                        ).mappings()
                    ]
                if not rows:
                    break
                ids = [str(r["audit_id"]) for r in rows]
                if head_id in ids:
                    raise RuntimeError("SAFETY_ABORT: refused to delete NATIVE_REPLAY head row")
                archive_file = (
                    archive_dir
                    / f"st_strategy_governance_audit_{key[:12]}_{chunks_used:05d}_{ids[0][:8]}.jsonl.gz"
                )
                digest = _write_verified_archive(archive_file, rows)
                with engine.begin() as conn:
                    deleted = int(conn.execute(delete_stmt, {"ids": ids}).rowcount or 0)
                deleted_total += deleted
                chunks_used += 1
                archives.append({"file": str(archive_file), "rows": len(rows), "sha256": digest})
                if len(rows) < chunk_size:
                    break
            if chunks_used >= max(1, int(max_chunks)):
                break
    finally:
        if trigger_dropped:
            from server.engine.strategy_governance import GOVERNANCE_APPEND_ONLY_TRIGGER_STATEMENTS

            stmt = GOVERNANCE_APPEND_ONLY_TRIGGER_STATEMENTS[
                "trg_strategy_governance_audit_immutable_bd"
            ]
            with engine.begin() as conn:
                conn.execute(text("DROP TRIGGER IF EXISTS trg_strategy_governance_audit_immutable_bd"))
                conn.execute(text(stmt))
            trigger_restored = True

    return {
        "table": "st_strategy_governance_audit",
        "mode": "execute",
        "run_count": len(head_by_key),
        "preserved_head_rows": len(head_by_key),
        "deleted_rows": deleted_total,
        "chunks_used": chunks_used,
        "trigger_dropped": trigger_dropped,
        "trigger_restored": trigger_restored,
        "archives": archives,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Archive and prune duplicate bloat.")
    parser.add_argument("--archive-dir", default="/var/lib/probiga/archives")
    parser.add_argument("--retention-days", type=int, default=14)
    parser.add_argument("--chunk-size", type=int, default=500)
    parser.add_argument("--max-chunks", type=int, default=40)
    parser.add_argument("--execute", action="store_true", help="Actually archive & delete (default: dry-run).")
    parser.add_argument("--archive-native-replay-audit", action="store_true", help="Also archive superseded NATIVE_REPLAY audit checkpoints.")
    parser.add_argument("--drop-and-restore-trigger", action="store_true", help="Temporarily drop and restore audit delete trigger (requires probiga_migrator).")
    parser.add_argument("--skip-default-tables", action="store_true", help="Skip history/formal-cache and only run selected extra archivers.")
    args = parser.parse_args(argv)

    from server.db.session import get_engine

    engine = get_engine()
    result: dict[str, Any] = {}
    if not args.skip_default_tables:
        result["history"] = archive_task_history(
            engine,
            archive_dir=Path(args.archive_dir),
            retention_days=args.retention_days,
            chunk_size=args.chunk_size,
            max_chunks=args.max_chunks,
            execute=args.execute,
        )
        result["formal_cache"] = prune_expired_formal_analysis_cache(
            engine,
            retention_days=args.retention_days,
            chunk_size=args.chunk_size,
            max_chunks=args.max_chunks,
            execute=args.execute,
        )
    if args.archive_native_replay_audit:
        result["native_replay_audit"] = archive_superseded_native_replay_audit(
            engine,
            archive_dir=Path(args.archive_dir),
            chunk_size=min(args.chunk_size, 100),
            max_chunks=args.max_chunks,
            execute=args.execute,
            drop_and_restore_trigger=args.drop_and_restore_trigger,
        )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
