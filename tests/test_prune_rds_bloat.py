from __future__ import annotations

import time
from datetime import datetime

from sqlalchemy import create_engine, text

from tools import prune_rds_bloat as pruner


def test_prune_completed_minute_stage_deletes_only_complete_runs():
    eng = create_engine("sqlite+pysqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE qmt_datadir_import_partition (
                dataset TEXT, trade_date TEXT, run_id TEXT,
                status TEXT, finished_at TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE qmt_datadir_minute_stage (
                run_id TEXT, trade_date TEXT, stock_code TEXT, trade_time TEXT
            )
        """))
        conn.execute(text("""
            INSERT INTO qmt_datadir_import_partition VALUES
            ('stock_minute', '2026-11-10', 'run_done', 'COMPLETE', '2026-11-10 16:30:00'),
            ('stock_minute', '2026-11-11', 'run_live', 'RUNNING', NULL)
        """))
        conn.execute(text("""
            INSERT INTO qmt_datadir_minute_stage VALUES
            ('run_done', '2026-11-10', '000001', '09:30:00'),
            ('run_done', '2026-11-10', '000001', '09:31:00'),
            ('run_live', '2026-11-11', '000001', '09:30:00')
        """))

    dry = pruner.prune_completed_minute_stage(
        eng, deadline=time.monotonic() + 30, sleep_ms=0, dry_run=True
    )
    assert dry["eligible_scopes"] == 1
    assert dry["deleted_rows"] == 0

    res = pruner.prune_completed_minute_stage(
        eng, deadline=time.monotonic() + 30, batch_rows=1, sleep_ms=0, dry_run=False
    )
    assert res["status"] == "COMPLETE"
    assert res["cleaned_scopes"] == 1
    assert res["deleted_rows"] == 2

    with eng.connect() as conn:
        remaining = conn.execute(text("SELECT run_id FROM qmt_datadir_minute_stage")).fetchall()
    assert remaining == [("run_live",)]


def test_prune_stale_rt_quote_snapshots_keeps_recent_rows():
    eng = create_engine("sqlite+pysqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE sm_rt_quote_snapshot (
                id INTEGER PRIMARY KEY, stock_code TEXT, snapshot_at TEXT
            )
        """))
        conn.execute(text("""
            INSERT INTO sm_rt_quote_snapshot VALUES
            (1, '000001', '2026-09-01 09:30:00'),
            (2, '000001', '2026-09-18 11:34:26'),
            (3, '000001', '2026-12-01 14:55:00')
        """))

    res = pruner.prune_stale_rt_quote_snapshots(
        eng,
        retain_days=14,
        deadline=time.monotonic() + 30,
        pk_window=2,
        sleep_ms=0,
        now_fn=lambda: datetime(2026, 12, 2, 12, 0, 0),
    )
    assert res["status"] == "COMPLETE"
    assert res["deleted_rows"] == 2
    with eng.connect() as conn:
        remaining = conn.execute(text("SELECT id FROM sm_rt_quote_snapshot")).fetchall()
    assert remaining == [(3,)]
