"""Regression tests for bit-identical append-only PIT replay equivalence."""
from __future__ import annotations

import json
from datetime import date, datetime
from time import monotonic

import pytest
from sqlalchemy import create_engine, text

from server.common.pit_facts import (
    _coverage_rows_bit_identical,
    _dt_text,
    _row_datetime,
    _source_coverage_scope_hash,
    _validate_coverage_chain,
    canonical_hash,
    canonical_json,
)
from server.common.qmt_announcement_pit import (
    CNINFO_ANNOUNCEMENT_SOURCE,
    _load_live_announcement_batch_inventory,
)
from tools.sync_qmt_announcement_pit import _deduplicate_identical_batch_envelope


def _build_signed_coverage_row(
    *,
    stock_code: str,
    batch_id: str,
    revision_no: int,
    supersedes_coverage_id: str | None,
    known_at: str,
    covered_through_at: str,
    window_start: str,
    window_end: str,
    source_rows: list[dict],
) -> dict:
    fact_kind = "event"
    source = CNINFO_ANNOUNCEMENT_SOURCE
    known_text = _dt_text(_row_datetime(known_at))
    covered_text = _dt_text(_row_datetime(covered_through_at))
    response_hash = canonical_hash(
        {"schema": "probiga.pit-event-source-response.v1", "rows": source_rows}
    )
    bindings = [
        {"fact_id": canonical_hash({"stock_code": stock_code, "idx": i, "row": r})}
        for i, r in enumerate(source_rows)
    ]
    fact_set_hash = canonical_hash(
        {"schema": "probiga.pit-event-fact-set.v1", "bindings": bindings}
    )
    watermark = {
        "schema": "probiga.pit-source-watermark.v1",
        "kind": "CAPTURED_AT",
        "covered_through_at": covered_text,
        "source_response_hash": response_hash,
        "evidence": {"captured_at": known_text},
    }
    watermark_hash = canonical_hash(watermark)
    payload = {
        "schema": "probiga.pit-source-coverage-payload.v1",
        "fact_kind": fact_kind,
        "stock_code": stock_code,
        "window_start": window_start,
        "window_end": window_end,
        "known_at": known_text,
        "received_at": known_text,
        "covered_through_at": covered_text,
        "result_count": len(source_rows),
        "source_response_hash": response_hash,
        "fact_set_hash": fact_set_hash,
        "source_rows": source_rows,
        "fact_bindings": bindings,
        "watermark": watermark,
    }
    scope_hash = _source_coverage_scope_hash(fact_kind, stock_code, source)
    fingerprint = canonical_hash(
        {
            "schema": "probiga.pit-source-coverage-fingerprint.v1",
            "scope_hash": scope_hash,
            "payload": payload,
            "supersedes_coverage_id": supersedes_coverage_id,
        }
    )
    coverage_id = canonical_hash(
        {
            "schema": "probiga.pit-source-coverage-id.v1",
            "scope_hash": scope_hash,
            "coverage_fingerprint_hash": fingerprint,
        }
    )
    return {
        "coverage_id": coverage_id,
        "scope_hash": scope_hash,
        "fact_kind": fact_kind,
        "stock_code": stock_code,
        "window_start": window_start,
        "window_end": window_end,
        "known_at": known_at,
        "received_at": known_at,
        "covered_through_at": covered_through_at,
        "watermark_kind": "CAPTURED_AT",
        "watermark_hash": watermark_hash,
        "coverage_status": "COMPLETE",
        "result_count": len(source_rows),
        "source_response_hash": response_hash,
        "fact_set_hash": fact_set_hash,
        "revision_no": revision_no,
        "supersedes_coverage_id": supersedes_coverage_id,
        "source": source,
        "batch_id": batch_id,
        "coverage_fingerprint_hash": fingerprint,
        "payload_json": canonical_json(payload),
    }


def test_validate_coverage_chain_accepts_bit_identical_replay_and_rejects_tampered_backward():
    rows_a = [{"title": "ann-1"}]
    r1 = _build_signed_coverage_row(
        stock_code="002507",
        batch_id="cninfo-ann-20261229T205849-test",
        revision_no=1,
        supersedes_coverage_id=None,
        known_at="2026-12-29 22:04:51.000000",
        covered_through_at="2026-12-29 22:04:51.000000",
        window_start="2026-11-29",
        window_end="2026-12-29",
        source_rows=rows_a,
    )
    r2 = _build_signed_coverage_row(
        stock_code="002507",
        batch_id="exposure-risk-interleave",
        revision_no=2,
        supersedes_coverage_id=r1["coverage_id"],
        known_at="2026-12-29 22:18:56.000000",
        covered_through_at="2026-12-29 22:18:56.000000",
        window_start="2026-12-26",
        window_end="2026-12-29",
        source_rows=[],
    )
    r3_replay = _build_signed_coverage_row(
        stock_code="002507",
        batch_id="cninfo-ann-20261229T205849-test",
        revision_no=3,
        supersedes_coverage_id=r2["coverage_id"],
        known_at="2026-12-29 22:04:51.000000",
        covered_through_at="2026-12-29 22:04:51.000000",
        window_start="2026-11-29",
        window_end="2026-12-29",
        source_rows=rows_a,
    )
    r4 = _build_signed_coverage_row(
        stock_code="002507",
        batch_id="exposure-risk-after",
        revision_no=4,
        supersedes_coverage_id=r3_replay["coverage_id"],
        known_at="2026-12-29 23:19:19.000000",
        covered_through_at="2026-12-29 23:19:19.000000",
        window_start="2026-12-26",
        window_end="2026-12-29",
        source_rows=[],
    )

    assert _coverage_rows_bit_identical((r1, r3_replay))
    _validate_coverage_chain([r1, r2, r3_replay, r4])

    # High-water mark must stay at r2 (22:18:56), so a non-replay 22:10:00 row after r3 must fail.
    r4_regress = _build_signed_coverage_row(
        stock_code="002507",
        batch_id="exposure-risk-regressed",
        revision_no=4,
        supersedes_coverage_id=r3_replay["coverage_id"],
        known_at="2026-12-29 22:10:00.000000",
        covered_through_at="2026-12-29 22:10:00.000000",
        window_start="2026-12-26",
        window_end="2026-12-29",
        source_rows=[],
    )
    with pytest.raises(ValueError, match="knowledge/watermark chain is invalid"):
        _validate_coverage_chain([r1, r2, r3_replay, r4_regress])

    # A backward row with even 1 changed event title is NOT a bit-identical replay and must fail.
    r3_tampered = _build_signed_coverage_row(
        stock_code="002507",
        batch_id="cninfo-ann-20261229T205849-test",
        revision_no=3,
        supersedes_coverage_id=r2["coverage_id"],
        known_at="2026-12-29 22:04:51.000000",
        covered_through_at="2026-12-29 22:04:51.000000",
        window_start="2026-11-29",
        window_end="2026-12-29",
        source_rows=[{"title": "ann-tampered"}],
    )
    assert not _coverage_rows_bit_identical((r1, r3_tampered))
    with pytest.raises(ValueError, match="knowledge/watermark chain is invalid"):
        _validate_coverage_chain([r1, r2, r3_tampered])


def test_announcement_inventory_and_envelope_collapse_bit_identical_replays_only():
    engine = create_engine("sqlite://")
    batch = "cninfo-ann-20261229T205849-test"
    cols = (
        "coverage_id,scope_hash,fact_kind,stock_code,window_start,window_end,"
        "known_at,received_at,covered_through_at,watermark_kind,watermark_hash,"
        "coverage_status,result_count,source_response_hash,fact_set_hash,"
        "revision_no,supersedes_coverage_id,source,batch_id,coverage_fingerprint_hash,payload_json"
    )
    placeholders = ",".join(f":{c}" for c in cols.split(","))
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE st_pit_source_coverage ("
            "coverage_id TEXT PRIMARY KEY, scope_hash TEXT, fact_kind TEXT, stock_code TEXT, "
            "window_start TEXT, window_end TEXT, known_at TEXT, received_at TEXT, "
            "covered_through_at TEXT, watermark_kind TEXT, watermark_hash TEXT, "
            "coverage_status TEXT, result_count INTEGER, source_response_hash TEXT, "
            "fact_set_hash TEXT, revision_no INTEGER, supersedes_coverage_id TEXT, "
            "source TEXT, batch_id TEXT, coverage_fingerprint_hash TEXT, payload_json TEXT)"
        )
        c1 = _build_signed_coverage_row(
            stock_code="000001", batch_id=batch, revision_no=1, supersedes_coverage_id=None,
            known_at="2026-12-29 22:04:51.000000", covered_through_at="2026-12-29 22:04:51.000000",
            window_start="2026-11-29", window_end="2026-12-29", source_rows=[],
        )
        r1 = _build_signed_coverage_row(
            stock_code="002507", batch_id=batch, revision_no=124, supersedes_coverage_id=None,
            known_at="2026-12-29 22:04:51.000000", covered_through_at="2026-12-29 22:04:51.000000",
            window_start="2026-11-29", window_end="2026-12-29", source_rows=[{"title": "a"}, {"title": "b"}],
        )
        r2 = _build_signed_coverage_row(
            stock_code="002507", batch_id=batch, revision_no=126, supersedes_coverage_id=r1["coverage_id"],
            known_at="2026-12-29 22:04:51.000000", covered_through_at="2026-12-29 22:04:51.000000",
            window_start="2026-11-29", window_end="2026-12-29", source_rows=[{"title": "a"}, {"title": "b"}],
        )
        r3 = _build_signed_coverage_row(
            stock_code="002507", batch_id=batch, revision_no=128, supersedes_coverage_id=r2["coverage_id"],
            known_at="2026-12-29 22:04:51.000000", covered_through_at="2026-12-29 22:04:51.000000",
            window_start="2026-11-29", window_end="2026-12-29", source_rows=[{"title": "a"}, {"title": "b"}],
        )
        conn.execute(text(f"INSERT INTO st_pit_source_coverage ({cols}) VALUES ({placeholders})"), [c1, r1, r2, r3])

        keys = _load_live_announcement_batch_inventory(
            conn, source=CNINFO_ANNOUNCEMENT_SOURCE, batch_id=batch,
            catalog_codes=["000001", "002507"], deadline=monotonic() + 5,
        )
        assert keys == [(c1["coverage_id"], "000001"), (r1["coverage_id"], "002507")]
        assert _deduplicate_identical_batch_envelope(
            conn, source=CNINFO_ANNOUNCEMENT_SOURCE, batch_id=batch
        ) == (2, 4, 0)

        # Insert a non-identical duplicate for 000001 -> BOTH inventory and envelope must fail closed.
        c1_conflict = _build_signed_coverage_row(
            stock_code="000001", batch_id=batch, revision_no=2, supersedes_coverage_id=c1["coverage_id"],
            known_at="2026-12-29 22:04:51.000000", covered_through_at="2026-12-29 22:04:51.000000",
            window_start="2026-11-29", window_end="2026-12-29", source_rows=[{"title": "conflict"}],
        )
        conn.execute(text(f"INSERT INTO st_pit_source_coverage ({cols}) VALUES ({placeholders})"), [c1_conflict])
        assert _deduplicate_identical_batch_envelope(
            conn, source=CNINFO_ANNOUNCEMENT_SOURCE, batch_id=batch
        ) is None
        with pytest.raises(ValueError, match="batch stock set differs from catalog"):
            _load_live_announcement_batch_inventory(
                conn, source=CNINFO_ANNOUNCEMENT_SOURCE, batch_id=batch,
                catalog_codes=["000001", "002507"], deadline=monotonic() + 5,
            )
    engine.dispose()


def test_four_lanes_sub_strategies_fit_st_recommended_stocks_varchar20_contract(monkeypatch):
    from contextlib import nullcontext
    from biz.analysis import sync_analysis_fast
    from server.engine.strategy_four_lanes import SUB_STRATEGY_REGISTRY

    long_keys = [k for k in SUB_STRATEGY_REGISTRY if len(k) > 20]
    assert "sw_shrink_pullback_ma" in long_keys
    assert "st_defensive_resilient" in long_keys
    assert "ml_core_leader_midcap" in long_keys

    captured: list[dict] = []

    class _FakeEngine:
        def begin(self):
            return nullcontext(object())

    monkeypatch.setattr(sync_analysis_fast, "validate_analysis_output_schema", lambda _e: None)
    monkeypatch.setattr(sync_analysis_fast, "_delete_scope_rows", lambda *a, **k: None)

    def _capture_batches(_conn, sql, rows):
        if "st_recommended_stocks" in sql:
            for row in rows:
                assert len(str(row["primary_strategy"])) <= 20
                assert len(str(row["strategy_profile"])) <= 20
                captured.append(row)

    monkeypatch.setattr(sync_analysis_fast, "_execute_batches", _capture_batches)

    rec_rows = [
        {
            "stock_code": f"00000{i}",
            "primary_strategy": meta["lane"],
            "strategy_profile": sub_key,
            "recommend_status": "WATCH",
        }
        for i, (sub_key, meta) in enumerate(SUB_STRATEGY_REGISTRY.items(), start=1)
    ]
    sync_analysis_fast.save_outputs(_FakeEngine(), [], rec_rows, "2026-12-29")
    assert len(captured) == len(SUB_STRATEGY_REGISTRY)
    assert all(len(r["strategy_profile"]) <= 20 for r in captured)
    assert all(
        r["strategy_profile"].startswith(orig[:3])
        for r, orig in zip(captured, SUB_STRATEGY_REGISTRY)
    )

