"""Tests for bounded archival and pruning of non-immutable bloat."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from sqlalchemy import create_engine, text

from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema
from tools.archive_duplicate_bloat import (
    archive_task_history,
    prune_expired_formal_analysis_cache,
)


def test_archive_task_history_preserves_qmt_release_and_verifies_gzip(tmp_path: Path):
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_scheduled_task_history (
                id INTEGER PRIMARY KEY,
                run_uid TEXT, task_id INTEGER, task_name TEXT, task_type TEXT,
                run_at DATETIME, finished_at DATETIME, status TEXT, duration INTEGER,
                exit_code INTEGER, output TEXT, host_name TEXT, build_sha TEXT, trigger_source TEXT
            )
        """))
        old = datetime(2026, 11, 1, 12, 0, 0)
        recent = datetime(2026, 12, 9, 12, 0, 0)
        conn.execute(text("""
            INSERT INTO st_scheduled_task_history (id, run_uid, task_id, task_name, task_type, run_at, status)
            VALUES
              (1, 'u1', 28, 'news', 'news_sync', :old, 'success'),
              (2, 'u2', 99, 'qmt_rel', 'qmt_edge_release_request', :old, 'success'),
              (3, 'u3', 28, 'news', 'news_sync', :recent, 'success')
        """), {"old": old, "recent": recent})

    now = datetime(2026, 12, 10, 23, 0, 0)
    dry = archive_task_history(engine, archive_dir=tmp_path, retention_days=14, execute=False, now=now)
    assert dry["candidate_rows"] == 1

    res = archive_task_history(engine, archive_dir=tmp_path, retention_days=14, execute=True, now=now)
    assert res["deleted_rows"] == 1
    assert len(res["archives"]) == 1
    assert Path(res["archives"][0]["file"]).exists()

    with engine.connect() as conn:
        remaining = list(conn.execute(text("SELECT id FROM st_scheduled_task_history ORDER BY id")).scalars())
    assert remaining == [2, 3]


def test_prune_expired_formal_cache_preserves_verified_daily_snapshots():
    engine = create_engine("sqlite:///:memory:")
    privileged_migrate_formal_analysis_schema(engine)
    old = datetime(2026, 11, 1, 12, 0, 0)
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO st_formal_analysis_artifact (artifact_sha256, payload_bytes, payload_zlib, created_at)
            VALUES (:a1, 4, X'01020304', :old), (:a2, 4, X'01020304', :old)
        """), {"a1": "1" * 64, "a2": "2" * 64, "old": old})
        conn.execute(text("""
            INSERT INTO st_formal_analysis_checkpoint (generation_sha256, stage, unit_key, artifact_sha256, created_at)
            VALUES
              (:g1, 'finance_issuer_facts', 'k1', :a1, :old),
              (:g2, 'pit_verified_daily_finance_v1', 'manifest', :a2, :old)
        """), {"g1": "a" * 64, "g2": "b" * 64, "a1": "1" * 64, "a2": "2" * 64, "old": old})

    now = datetime(2026, 12, 10, 23, 0, 0)
    res = prune_expired_formal_analysis_cache(engine, retention_days=14, execute=True, now=now)
    assert res["deleted_checkpoints"] == 1
    assert res["deleted_artifacts"] == 1

    with engine.connect() as conn:
        remaining = list(conn.execute(text("SELECT stage FROM st_formal_analysis_checkpoint")).scalars())
    assert remaining == ["pit_verified_daily_finance_v1"]
