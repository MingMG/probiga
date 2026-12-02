from __future__ import annotations

import sqlite3
from pathlib import Path

from sqlalchemy import create_engine, text

from tools import sync_local_research_mirror as mirror


def _seed_source_db():
    eng = create_engine("sqlite+pysqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INTEGER)"))
        conn.execute(text("CREATE TABLE si_all_code (stock_code TEXT, short_name TEXT, exchange TEXT, list_date TEXT)"))
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code TEXT, short_name TEXT, trade_date TEXT,
                k_type INTEGER, adjust_type INTEGER,
                open REAL, close REAL, high REAL, low REAL,
                pre_close REAL, amount REAL, turnover_ratio REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE qmt_industry_member_snapshot (
                snapshot_date TEXT, stock_code TEXT, industry_name TEXT,
                source TEXT, quality_status TEXT, industry_type TEXT
            )
        """))
        conn.execute(text("""
            INSERT INTO si_trade_calendar VALUES
            ('2026-11-27', 1), ('2026-11-30', 1), ('2026-12-01', 1)
        """))
        conn.execute(text("""
            INSERT INTO si_all_code VALUES
            ('000001', '平安银行', 'SZ', '1991-04-03'),
            ('600519', '贵州茅台', 'SH', '2001-08-27')
        """))
        conn.execute(text("""
            INSERT INTO sm_stock_kline VALUES
            ('000001', '平安银行', '2026-11-27', 1, 0, 10.0, 10.5, 10.6, 9.9, 10.0, 1e9, 1.2),
            ('000001', '平安银行', '2026-11-30', 1, 0, 10.5, 10.8, 10.9, 10.4, 10.5, 1.1e9, 1.3),
            ('600519', '贵州茅台', '2026-11-27', 1, 0, 1500.0, 1510.0, 1520.0, 1495.0, 1500.0, 5e9, 0.3)
        """))
        conn.execute(text("""
            INSERT INTO qmt_industry_member_snapshot VALUES
            ('2026-11-03', '000001', '银行', 'gj_big_qmt_inner', 'QMT_VALIDATED', '申万一级'),
            ('2026-12-01', '600519', '食品饮料', 'gj_big_qmt_inner', 'QMT_VALIDATED', '申万一级')
        """))
    return eng


def test_local_research_mirror_syncs_incrementally_and_is_idempotent(tmp_path: Path):
    source = _seed_source_db()
    target = tmp_path / "mirror.sqlite"

    first = mirror.sync_local_research_mirror(
        source,
        target,
        start_date="2026-11-27",
        end_date="2026-11-30",
        chunk_days=1,
        sleep_ms=0,
    )
    assert first["status"] == "COMPLETE"
    assert first["chunks_synced"] == 2
    assert first["rows_written"] == 3
    assert first["datasets"]["sm_stock_kline"]["row_count"] == 3

    # Re-running the same range skips already-synced dates with zero RDS kline reads.
    repeat = mirror.sync_local_research_mirror(
        source,
        target,
        start_date="2026-11-27",
        end_date="2026-11-30",
        chunk_days=1,
        sleep_ms=0,
    )
    assert repeat["status"] == "COMPLETE"
    assert repeat["chunks_synced"] == 0
    assert repeat["rows_written"] == 0

    # Adding a new trading day only fetches that new day.
    with source.begin() as conn:
        conn.execute(text("""
            INSERT INTO sm_stock_kline VALUES
            ('000001', '平安银行', '2026-12-01', 1, 0, 10.8, 11.0, 11.1, 10.7, 10.8, 1.2e9, 1.4)
        """))
    inc = mirror.sync_local_research_mirror(
        source,
        target,
        start_date="2026-11-27",
        end_date="2026-12-01",
        chunk_days=2,
        sleep_ms=0,
    )
    assert inc["status"] == "COMPLETE"
    assert inc["chunks_synced"] == 1
    assert inc["rows_written"] == 1
    assert inc["datasets"]["sm_stock_kline"]["max_date"] == "2026-12-01"

    with sqlite3.connect(str(target)) as local:
        assert local.execute("SELECT COUNT(*) FROM sm_stock_kline").fetchone()[0] == 4
        assert local.execute("SELECT COUNT(*) FROM qmt_industry_member_snapshot").fetchone()[0] == 2


def test_local_research_mirror_defers_when_announcement_lock_is_busy(monkeypatch, tmp_path: Path):
    source = _seed_source_db()
    target = tmp_path / "mirror_locked.sqlite"
    monkeypatch.setattr(mirror, "_announcement_lock_holder", lambda _eng: 334883)

    res = mirror.sync_local_research_mirror(
        source,
        target,
        start_date="2026-11-27",
        end_date="2026-12-01",
        sleep_ms=0,
        defer_if_locked=True,
    )
    assert res["status"] == "DEFERRED_RDS_LOCKED"
    assert res["lock_holder"] == 334883
    assert res["chunks_synced"] == 0
