"""Tests for compact verified daily PIT snapshots and look-ahead bounds."""

from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import create_engine

from server.common.pit_daily_snapshot import (
    load_verified_daily_event_snapshot,
    load_verified_daily_finance_snapshot,
    save_verified_daily_event_snapshot,
    save_verified_daily_finance_snapshot,
)
from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema


def _memory_engine():
    engine = create_engine("sqlite:///:memory:")
    privileged_migrate_formal_analysis_schema(engine)
    return engine


def test_finance_daily_snapshot_reuses_across_decisions_and_blocks_lookahead():
    engine = _memory_engine()
    seal_id = "a" * 64
    batch_root = "b" * 64
    save_verified_daily_finance_snapshot(
        engine,
        as_of_date=date(2026, 9, 17),
        seal_id=seal_id,
        batch_root_sha256=batch_root,
        known_at=datetime(2026, 9, 17, 19, 30, 0),
        fact_cutoff_at=datetime(2026, 9, 17, 19, 30, 0),
        facts={"000001": {"roe": 12.5, "finance_revision_id": "r1", "finance_decision_at": "2026-09-17 19:30:00", "finance_fact_cutoff_at": "2026-09-17 19:30:00"}},
        coverage={"000002": {"coverage_id": "c2", "decision_at": "2026-09-17 19:30:00", "fact_cutoff_at": "2026-09-17 19:30:00"}},
        statuses={"000001": "AVAILABLE", "000002": "AVAILABLE"},
        reasons={"000001": "", "000002": "PIT_FINANCE_EXPECTED_UNAVAILABLE"},
    )

    # Later decision_at (different backtest run) reuses snapshot and stamps caller clocks.
    hit = load_verified_daily_finance_snapshot(
        engine,
        as_of_date=date(2026, 9, 17),
        seal_id=seal_id,
        batch_root_sha256=batch_root,
        codes=["000001", "000002"],
        decision_at=datetime(2026, 12, 10, 12, 23, 6),
        fact_cutoff_at=datetime(2026, 9, 17, 19, 30, 0),
    )
    assert hit is not None
    assert hit["facts"]["000001"]["roe"] == 12.5
    assert hit["facts"]["000001"]["finance_decision_at"].startswith("2026-12-10")
    assert hit["coverage"]["000002"]["decision_at"].startswith("2026-12-10")

    # Look-ahead guard: earlier decision_at MUST miss.
    miss = load_verified_daily_finance_snapshot(
        engine,
        as_of_date=date(2026, 9, 17),
        seal_id=seal_id,
        batch_root_sha256=batch_root,
        codes=["000001"],
        decision_at=datetime(2026, 9, 17, 15, 0, 0),
        fact_cutoff_at=datetime(2026, 9, 17, 19, 30, 0),
    )
    assert miss is None


def test_event_daily_snapshot_reuses_across_decisions_and_blocks_lookahead():
    engine = _memory_engine()
    batch = {
        "source": "cninfo.announcement",
        "batch_id": "batch-20260917",
        "batch_root_hash": "c" * 64,
    }
    save_verified_daily_event_snapshot(
        engine,
        batch=batch,
        window_start=date(2026, 8, 28),
        window_end=date(2026, 9, 17),
        received_at=datetime(2026, 9, 17, 20, 0, 0),
        fact_cutoff_at=datetime(2026, 9, 17, 20, 0, 0),
        facts={"000001": [{"event_revision_id": "e1", "title": "业绩预告"}]},
        coverage_by_code={"000001": {"coverage_id": "cov1"}},
        status_by_code={"000001": "AVAILABLE"},
        reason_by_code={"000001": ""},
    )

    hit = load_verified_daily_event_snapshot(
        engine,
        batch=batch,
        window_start=date(2026, 8, 28),
        window_end=date(2026, 9, 17),
        codes=["000001"],
        decision_at=datetime(2026, 12, 10, 12, 23, 6),
        fact_cutoff_at=datetime(2026, 9, 17, 20, 0, 0),
    )
    assert hit is not None
    assert hit["facts"]["000001"][0]["title"] == "业绩预告"

    # Look-ahead guard: earlier decision_at MUST miss.
    miss = load_verified_daily_event_snapshot(
        engine,
        batch=batch,
        window_start=date(2026, 8, 28),
        window_end=date(2026, 9, 17),
        codes=["000001"],
        decision_at=datetime(2026, 9, 17, 19, 0, 0),
        fact_cutoff_at=datetime(2026, 9, 17, 20, 0, 0),
    )
    assert miss is None
