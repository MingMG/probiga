#!/usr/bin/env python3
"""Refresh native THS directory and independently verified member partitions."""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

from contextlib import nullcontext
from sqlalchemy import text

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.common.acquisition_shards import AcquisitionShards
from server.common.batch_db import create_batch_engine
from server.common.mysql_lock import mysql_named_lock
from biz.stock_info.sync_stock_info import sync_concept_code_ths
from biz.stock_info.ths_members import RESULT_SCHEMA, result_hash, sync_member_partitions, validate_collection
from server.common.batch_db import read_frame
from server.common.authoritative_market_clock import authoritative_closed_trade_date

THS_RUN_LOCK_NAME = "probiga.ths.members.run"


def history_receipt(result):
    """Keep resumable partition identities in history and archive oversized evidence."""
    def wire(value):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))

    raw = wire(result)
    if len(raw.encode("utf-8")) <= 24_000:
        return raw
    details = dict(result)
    digest = details.pop("result_sha256")
    if digest != result_hash(details):
        raise ValueError("THS member receipt checksum mismatch")
    shards = AcquisitionShards("ths_native_members", {
        "source_trade_date": details["source_trade_date"], "catalog_sha256": details["catalog_sha256"]})
    shards.save(digest, result)
    if shards.load(digest) != result:
        raise RuntimeError("THS member receipt archive readback mismatch")
    for key in ("duplicate_indices", "reused_indices", "reused_published_indices", "source_proven_indices"):
        details[key + "_count"] = len(details.pop(key))
    details["failed_indices"] = [{"index_code": row["index_code"]} for row in details["failed_indices"]]
    details["full_receipt_sha256"] = digest
    compact = wire({**details, "result_sha256": result_hash(details)})
    if len(compact.encode("utf-8")) > 24_000:
        raise RuntimeError("THS member partition identities exceed scheduler history limit")
    return compact


def resume_catalog(engine):
    """Reuse the catalog already bound by this trade date's member run."""
    as_of = authoritative_closed_trade_date(engine)
    catalog = read_frame(text(
        "SELECT index_code,concept_code,name,etl_sync_at FROM si_concept_code_ths ORDER BY index_code"
    ), engine)
    if not as_of or catalog.empty:
        return None
    records = catalog.to_dict("records")
    now = datetime.now().replace(microsecond=0)
    try:
        stamps = [datetime.fromisoformat(str(row["etl_sync_at"])) for row in records]
        if any(stamp.tzinfo or not as_of <= stamp.date().isoformat() or stamp > now for stamp in stamps):
            return None
        identities = [[str(row["index_code"]), str(row["concept_code"])] for row in records]
        if len({row[0] for row in identities}) != len(records) or len({row[1] for row in identities}) != len(records):
            return None
        digest = result_hash(identities)
        expected = {row[0] for row in identities}
        with engine.connect() as connection:
            task_ids = connection.execute(text(
                "SELECT id FROM st_scheduled_tasks WHERE script_path='tools/sync_concept_ths.py' LIMIT 2"
            )).scalars().all()
            if len(task_ids) != 1:
                return None
            outputs = connection.execute(text(
                "SELECT output FROM st_scheduled_task_history WHERE task_id=:task_id "
                "AND task_type='sync_concept_ths' AND finished_at IS NOT NULL "
                "ORDER BY id DESC LIMIT 10"
            ), {"task_id": task_ids[0]}).scalars().all()
        for output in outputs:
            for line in str(output or "").splitlines():
                try:
                    receipt = json.loads(line)
                    supplied = receipt.pop("result_sha256", None)
                    if (receipt.get("schema") == RESULT_SCHEMA and supplied == result_hash(receipt)
                            and receipt.get("provider") == "ths_native_members"
                            and receipt.get("status") in {"PARTIAL", "COMPLETE"}
                            and receipt.get("source_trade_date") == as_of
                            and receipt.get("catalog_count") == len(records)
                            and receipt.get("catalog_sha256") == digest
                            and set(receipt["completed_indices"]) | {r["index_code"] for r in receipt["failed_indices"]} == expected):
                        return catalog
                except (ValueError, TypeError, KeyError, AttributeError):
                    continue
        # If an interrupted run already persisted verified member shards for this exact
        # (source_trade_date, catalog_sha256), reuse the fresh catalog instead of re-crawling 390+ pages.
        shards = AcquisitionShards(
            "ths_native_members",
            {"source_trade_date": as_of, "catalog_sha256": digest},
            create=False,
        )
        if shards.root.is_dir():
            for row in records:
                idx = str(row["index_code"])
                col = shards.load(idx)
                if isinstance(col, dict) and col.get("index_code") == idx and col.get("source_trade_date") == as_of:
                    try:
                        validate_collection(col)
                        return catalog
                    except (ValueError, RuntimeError, KeyError, TypeError):
                        continue
    except (ValueError, TypeError):
        return None
    return None

def run_sync(engine):
    catalog = resume_catalog(engine)
    if catalog is None:
        catalog = sync_concept_code_ths(engine, None)
    return sync_member_partitions(engine, catalog)

def main():
    engine = create_batch_engine()
    try:
        # Prevent overlapping sync_concept_ths processes from colliding on THS rate limits.
        lock_ctx = (
            mysql_named_lock(engine, THS_RUN_LOCK_NAME, timeout_seconds=0)
            if getattr(getattr(engine, "dialect", None), "name", "") == "mysql"
            else nullcontext()
        )
        with lock_ctx:
            result = run_sync(engine)
        print(history_receipt(result), flush=True)
        return 0 if result["status"] == "COMPLETE" else 2
    except TimeoutError:
        print(f"THS acquisition skipped: another instance holds {THS_RUN_LOCK_NAME}", file=sys.stderr, flush=True)
        return 2
    except Exception as exc:
        reason = str(exc)[:1200] if isinstance(exc, RuntimeError) and str(exc).startswith("THS ") else type(exc).__name__
        print(f"THS acquisition failed: {reason}", file=sys.stderr, flush=True)
        return 2
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
