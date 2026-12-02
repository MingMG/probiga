#!/usr/bin/env python3
"""Bounded, resumable RDS bloat pruner for non-immutable staging & snapshot tables.

1. ``qmt_datadir_minute_stage``: reuses ``integrations.qmt.datadir_import.drop_staged``
   to purge only ``(run_id, trade_date)`` partitions already proven ``COMPLETE`` in
   ``qmt_datadir_import_receipt``.
2. ``sm_rt_quote_snapshot``: prunes rows older than ``--rt-retain-days`` strictly in
   bounded primary-key windows so InnoDB undo logs and the 3 GiB buffer pool stay calm.

Never touches immutable PIT/audit tables (``st_pit_*``, ``st_strategy_governance_audit``).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import text

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

ANNOUNCEMENT_PUBLISHER_LOCK = "probiga:qmt-announcement-pit"


def _announcement_lock_holder(engine: Any) -> Any:
    if getattr(getattr(engine, "dialect", None), "name", "") != "mysql":
        return None
    with engine.connect() as conn:
        return conn.execute(
            text("SELECT /*+ MAX_EXECUTION_TIME(2000) */ IS_USED_LOCK(:name)"),
            {"name": ANNOUNCEMENT_PUBLISHER_LOCK},
        ).scalar()


def _parse_date(val: Any) -> date:
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    return date.fromisoformat(str(val)[:10])


def prune_completed_minute_stage(
    engine: Any,
    *,
    deadline: float,
    batch_rows: int = 5000,
    sleep_ms: int = 100,
    dry_run: bool = False,
    defer_if_locked: bool = True,
) -> dict[str, Any]:
    from integrations.qmt.datadir_import import (
        ATTEMPT_DATASET,
        DATASET,
        RECEIPT_TABLE,
        STAGE_CLEANUP_BATCH_ROWS,
        STAGE_TABLE,
        drop_staged,
    )

    capped_batch = max(1, min(int(batch_rows), int(STAGE_CLEANUP_BATCH_ROWS)))
    hint = "/*+ MAX_EXECUTION_TIME(10000) */ " if getattr(getattr(engine, "dialect", None), "name", "") == "mysql" else ""
    result: dict[str, Any] = {
        "table": STAGE_TABLE,
        "status": "COMPLETE",
        "eligible_scopes": 0,
        "cleaned_scopes": 0,
        "deleted_rows": 0,
        "dry_run": dry_run,
    }
    if defer_if_locked and _announcement_lock_holder(engine) is not None:
        result["status"] = "DEFERRED_RDS_LOCKED"
        return result

    with engine.connect() as conn:
        # Join the tiny receipt table first to find committed runs that still have staged rows.
        scopes = conn.execute(
            text(
                f"SELECT {hint}r.run_id, r.trade_date FROM `{RECEIPT_TABLE}` AS r "
                "WHERE r.dataset = :dataset AND r.status = 'COMPLETE' AND r.finished_at IS NOT NULL "
                f"AND NOT EXISTS (SELECT 1 FROM `{RECEIPT_TABLE}` AS a "
                "WHERE a.dataset = :attempt AND a.trade_date = r.trade_date AND a.run_id = r.run_id "
                "AND a.status IN ('RUNNING', 'FAILED')) "
                f"AND EXISTS (SELECT 1 FROM `{STAGE_TABLE}` AS s "
                "WHERE s.run_id = r.run_id AND s.trade_date = r.trade_date) "
                "ORDER BY r.trade_date ASC, r.run_id ASC"
            ),
            {"dataset": DATASET, "attempt": ATTEMPT_DATASET},
        ).fetchall()

    result["eligible_scopes"] = len(scopes)
    if dry_run or not scopes:
        return result

    for run_id, trade_date_val in scopes:
        if time.monotonic() >= deadline:
            result["status"] = "PARTIAL_DEADLINE"
            break
        if defer_if_locked and _announcement_lock_holder(engine) is not None:
            result["status"] = "DEFERRED_RDS_LOCKED"
            break
        session_day = _parse_date(trade_date_val)
        outcome = drop_staged(
            engine,
            str(run_id),
            session=session_day,
            deadline=deadline,
            batch_rows=capped_batch,
        )
        result["deleted_rows"] += int(outcome.get("deleted_rows") or 0)
        if outcome.get("status") == "COMPLETE":
            result["cleaned_scopes"] += 1
        elif outcome.get("status") in {"DEFERRED", "PARTIAL"}:
            result["status"] = "PARTIAL_DEADLINE"
            break
        else:
            result["status"] = str(outcome.get("status") or "FAILED")
            result["detail"] = outcome
            break
        if sleep_ms > 0:
            time.sleep(sleep_ms / 1000.0)
    return result


def prune_stale_rt_quote_snapshots(
    engine: Any,
    *,
    retain_days: int = 14,
    deadline: float,
    pk_window: int = 10000,
    sleep_ms: int = 100,
    dry_run: bool = False,
    defer_if_locked: bool = True,
    now_fn=datetime.now,
) -> dict[str, Any]:
    cutoff = (now_fn() - timedelta(days=max(1, int(retain_days)))).replace(microsecond=0)
    is_mysql = getattr(getattr(engine, "dialect", None), "name", "") == "mysql"
    hint = "/*+ MAX_EXECUTION_TIME(10000) */ " if is_mysql else ""
    result: dict[str, Any] = {
        "table": "sm_rt_quote_snapshot",
        "status": "COMPLETE",
        "cutoff": cutoff.isoformat(sep=" "),
        "batches": 0,
        "deleted_rows": 0,
        "dry_run": dry_run,
    }
    if defer_if_locked and _announcement_lock_holder(engine) is not None:
        result["status"] = "DEFERRED_RDS_LOCKED"
        return result

    with engine.connect() as conn:
        bounds = conn.execute(
            text(f"SELECT {hint}MIN(id), MAX(id) FROM sm_rt_quote_snapshot")
        ).fetchone()
    if not bounds or bounds[0] is None or bounds[1] is None:
        return result

    min_id, max_id = int(bounds[0]), int(bounds[1])
    with engine.connect() as conn:
        oldest_ts = conn.execute(
            text("SELECT snapshot_at FROM sm_rt_quote_snapshot WHERE id = :id"),
            {"id": min_id},
        ).scalar()
    if oldest_ts is not None and str(oldest_ts) >= result["cutoff"]:
        return result

    result["min_id"] = min_id
    result["max_id"] = max_id
    if dry_run:
        return result

    window = max(500, int(pk_window))
    cursor_id = min_id
    while cursor_id <= max_id:
        if time.monotonic() >= deadline:
            result["status"] = "PARTIAL_DEADLINE"
            result["next_id"] = cursor_id
            break
        if defer_if_locked and _announcement_lock_holder(engine) is not None:
            result["status"] = "DEFERRED_RDS_LOCKED"
            result["next_id"] = cursor_id
            break
        hi_id = cursor_id + window
        with engine.begin() as conn:
            deleted = conn.execute(
                text(
                    "DELETE FROM sm_rt_quote_snapshot "
                    "WHERE id >= :lo AND id < :hi AND snapshot_at < :cutoff"
                ),
                {"lo": cursor_id, "hi": hi_id, "cutoff": result["cutoff"]},
            ).rowcount
        result["batches"] += 1
        result["deleted_rows"] += int(deleted or 0)
        cursor_id = hi_id
        # Stop early once a window has zero rows older than cutoff and its last row is >= cutoff.
        if deleted == 0:
            with engine.connect() as conn:
                probe_ts = conn.execute(
                    text("SELECT snapshot_at FROM sm_rt_quote_snapshot WHERE id >= :id ORDER BY id ASC LIMIT 1"),
                    {"id": cursor_id},
                ).scalar()
            if probe_ts is None or str(probe_ts) >= result["cutoff"]:
                break
        if sleep_ms > 0:
            time.sleep(sleep_ms / 1000.0)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="Bounded RDS bloat pruner for staging and rt snapshot tables")
    parser.add_argument("--env-file", default="", help="Optional .env file path")
    parser.add_argument("--max-seconds", type=int, default=180, help="Total time budget in seconds")
    parser.add_argument("--rt-retain-days", type=int, default=14, help="Days of sm_rt_quote_snapshot to keep")
    parser.add_argument("--stage-batch-rows", type=int, default=5000, help="Rows per qmt_datadir_minute_stage DELETE")
    parser.add_argument("--rt-pk-window", type=int, default=10000, help="Primary-key window size per rt snapshot DELETE")
    parser.add_argument("--sleep-ms", type=int, default=100, help="Polite sleep between batches (ms)")
    parser.add_argument("--skip-stage", action="store_true", help="Skip qmt_datadir_minute_stage cleanup")
    parser.add_argument("--skip-rt", action="store_true", help="Skip sm_rt_quote_snapshot cleanup")
    parser.add_argument("--dry-run", action="store_true", help="Inspect eligible work without deleting")
    parser.add_argument("--force", action="store_true", help="Ignore announcement publisher lock check")
    args = parser.parse_args()

    from tools.env_config import create_tool_engine, load_project_env

    load_project_env(args.env_file or None)
    engine = create_tool_engine(connect_args={"connect_timeout": 8, "read_timeout": 30, "write_timeout": 30})
    deadline = time.monotonic() + max(5, int(args.max_seconds))
    output: dict[str, Any] = {}
    if not args.skip_stage:
        output["qmt_datadir_minute_stage"] = prune_completed_minute_stage(
            engine,
            deadline=deadline,
            batch_rows=args.stage_batch_rows,
            sleep_ms=args.sleep_ms,
            dry_run=args.dry_run,
            defer_if_locked=not args.force,
        )
    if not args.skip_rt:
        output["sm_rt_quote_snapshot"] = prune_stale_rt_quote_snapshots(
            engine,
            retain_days=args.rt_retain_days,
            deadline=deadline,
            pk_window=args.rt_pk_window,
            sleep_ms=args.sleep_ms,
            dry_run=args.dry_run,
            defer_if_locked=not args.force,
        )
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
