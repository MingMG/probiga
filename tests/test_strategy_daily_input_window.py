from datetime import datetime, timedelta
from unittest.mock import MagicMock

import pytest

from server.common import qmt_daily_market_truth, qmt_trade_calendar
from server.common import strategy_daily_input_window as window
from server.common import verified_daily_market_truth
from server.common.qmt_daily_market_truth import QmtDailyMarketTruth
from server.common.qmt_trade_calendar import QmtTradeCalendarReceipt


def _sessions(count=75):
    days = [datetime(2026, 9, 18) - timedelta(days=offset) for offset in reversed(range(150))]
    return [day.date().isoformat() for day in days if day.weekday() < 5][-count:]


def _calendar(days, batch="calendar"):
    return QmtTradeCalendarReceipt(
        batch_id=batch, source_batch_id="source", known_at="2026-09-18 16:00:00",
        start_date=days[0], end_date=days[-1], session_count=len(days),
        session_set_hash="a" * 64, manifest_hash="b" * 64, sessions=tuple(days),
    )


def _truth(day, cutoff, rows=5550):
    return QmtDailyMarketTruth(
        run_id=f"daily-{day}", run_start_date=day, run_end_date=day,
        run_finished_at=f"{day} 17:00:00", decision_known_at=str(cutoff),
        catalog_batch_id=f"catalog-{day}", catalog_manifest_hash="a" * 64,
        catalog_member_set_hash="b" * 64, calendar_batch_id="calendar",
        calendar_manifest_hash="c" * 64, calendar_session_set_hash="d" * 64,
        attested_row_count=rows, requested_sessions=(day,), truth_hash="e" * 64,
    )


def test_recent_narrow_calendar_does_not_hide_known_complete_window(monkeypatch):
    days = _sessions()
    connection = MagicMock()
    del connection.connect
    connection.execute.return_value.mappings.return_value.all.return_value = [
        {"batch_id": "narrow", "start_date": days[-5]},
        {"batch_id": "complete", "start_date": days[0]},
    ]
    calls = []

    def load(_connection, *, batch_id, **kwargs):
        calls.append((batch_id, kwargs["decision_known_at"]))
        return _calendar(days[-5:] if batch_id == "narrow" else days, batch_id)

    monkeypatch.setattr(qmt_trade_calendar, "load_trade_calendar_receipt", load)
    assert window.resolve_daily_input_sessions(
        connection, target_trade_date=days[-1], session_count=70,
        decision_known_at=datetime(2026, 9, 18, 18),
    ) == days[-70:]
    assert [batch for batch, _cutoff in calls] == ["narrow", "complete"]
    assert all(cutoff == "2026-09-18 18:00:00" for _batch, cutoff in calls)


def test_job_validates_each_calendar_partition_once_and_retains_listing_scope(monkeypatch):
    days = _sessions(70)
    connection = MagicMock()
    # Treat this object as an already-open SQL connection, not a fake Engine.
    del connection.connect
    monkeypatch.setattr(qmt_trade_calendar, "load_trade_calendar_window_receipt", lambda *_a, **_k: _calendar(days))
    calls = []

    def load_truth(
        _connection, *, start_date, end_date, decision_known_at, **_kwargs
    ):
        assert start_date == end_date
        calls.append(start_date)
        return _truth(start_date, decision_known_at, rows=5000 if start_date == days[0] else 5550)

    monkeypatch.setattr(qmt_daily_market_truth, "load_qmt_daily_market_truth", load_truth)
    proof = window.load_daily_input_window(
        connection, target_trade_date=days[-1], session_count=70,
        decision_known_at=datetime(2026, 9, 18, 18),
    )
    assert calls == days
    assert proof["session_count"] == 70
    assert proof["daily_attested_row_count"] == 5000 + 69 * 5550
    assert proof["catalog_batches_by_session"][days[0]] == f"catalog-{days[0]}"
    assert len(proof["daily_partition_roots"]) == 70


def test_missing_old_consumed_day_cannot_be_replaced_with_older_observation(monkeypatch):
    days = _sessions(70)
    missing = days[8]
    calls = []

    def load_truth(_connection, *, start_date, decision_known_at, **_kwargs):
        calls.append(start_date)
        if start_date == missing:
            raise RuntimeError("no completed QMT daily attestation")
        return _truth(start_date, decision_known_at)

    monkeypatch.setattr(qmt_daily_market_truth, "load_qmt_daily_market_truth", load_truth)
    with pytest.raises(RuntimeError, match=missing):
        window.validate_daily_input_sessions(
            object(), sessions=days, decision_known_at=datetime(2026, 9, 18, 18),
        )
    assert calls == days[:9]


def test_partition_roots_survive_clock_change_but_not_changed_native_run(monkeypatch):
    days = _sessions(2)
    altered = [False]

    def load_truth(_connection, *, start_date, decision_known_at, **_kwargs):
        truth = _truth(start_date, decision_known_at)
        if altered[0] and start_date == days[0]:
            return QmtDailyMarketTruth(**{**truth.__dict__, "run_id": "repaired-run"})
        return truth

    monkeypatch.setattr(qmt_daily_market_truth, "load_qmt_daily_market_truth", load_truth)
    first = window.validate_daily_input_sessions(object(), sessions=days, decision_known_at=datetime(2026, 9, 18, 18))
    second = window.validate_daily_input_sessions(object(), sessions=days, decision_known_at=datetime(2026, 9, 18, 19))
    assert first["daily_partition_roots"] == second["daily_partition_roots"]
    altered[0] = True
    repaired = window.validate_daily_input_sessions(object(), sessions=days, decision_known_at=datetime(2026, 9, 18, 19))
    assert first["daily_partition_roots"][days[0]] != repaired["daily_partition_roots"][days[0]]
    assert first["daily_partition_roots"][days[1]] == repaired["daily_partition_roots"][days[1]]


def test_daily_truth_after_knowledge_cutoff_blocks_the_job(monkeypatch):
    def blocked(_connection, **_kwargs):
        raise qmt_daily_market_truth.QmtDailySourceAfterCutoff("source capture crossed attestation cutoff")

    monkeypatch.setattr(qmt_daily_market_truth, "load_qmt_daily_market_truth", blocked)
    with pytest.raises(RuntimeError, match="2026-09-18.*cutoff"):
        window.validate_daily_input_sessions(
            object(), sessions=["2026-09-18"], decision_known_at=datetime(2026, 9, 18, 18),
        )


def test_strategy_window_accepts_verified_free_daily_source(monkeypatch):
    days = _sessions(2)
    monkeypatch.setattr(
        qmt_daily_market_truth,
        "load_qmt_daily_market_truth",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            RuntimeError("QMT unavailable")
        ),
    )

    class FreeTruth:
        provider = "tencent_qt"
        row_count = 5500
        catalog_batch_id = "catalog-free"
        target_date = ""

        def as_dict(self):
            return {
                "schema": "probiga.daily-market-consumer-truth.v1",
                "provider": self.provider,
                "target_date": self.target_date,
                "run_id": f"free-{self.target_date}",
                "run_start_date": self.target_date,
                "run_end_date": self.target_date,
                "run_finished_at": f"{self.target_date} 16:20:00",
                "decision_known_at": "2026-09-18 18:00:00",
                "catalog_batch_id": self.catalog_batch_id,
                "catalog_manifest_hash": "a" * 64,
                "catalog_member_set_hash": "b" * 64,
                "attested_row_count": self.row_count,
                "requested_sessions": [self.target_date],
                "truth_hash": "c" * 64,
            }

    def load_free(_connection, *, start_date, **_kwargs):
        truth = FreeTruth()
        truth.target_date = start_date
        return truth

    monkeypatch.setattr(
        verified_daily_market_truth,
        "load_verified_daily_market_truth",
        load_free,
    )
    proof = window.validate_daily_input_sessions(
        object(),
        sessions=days,
        decision_known_at=datetime(2026, 9, 18, 18),
    )
    assert proof["daily_providers_by_session"] == {
        day: "tencent_qt" for day in days
    }
    assert proof["latest_daily_truth"]["schema"] == (
        "probiga.daily-market-consumer-truth.v1"
    )
    assert proof["daily_attested_row_count"] == 11_000


def test_analysis_chase_dates_come_from_the_authoritative_calendar(monkeypatch):
    from biz.analysis import sync_analysis_fast as analysis
    days = _sessions(21)
    monkeypatch.setattr(qmt_trade_calendar, "load_trade_calendar_window_receipt", lambda *_a, **_k: _calendar(days))
    assert analysis._recent_dates(
        object(), "sm_stock_kline", "trade_date", days[-1], 21,
        decision_known_at=datetime(2026, 9, 18, 18),
    ) == list(reversed(days))


def test_preliminary_snapshot_reuse_does_not_skip_current_window_validation(monkeypatch):
    from biz.analysis import sync_analysis_fast as analysis

    def blocked(*_args, **_kwargs):
        raise RuntimeError("missing canonical daily partition")

    monkeypatch.setattr(analysis, "load_daily_input_window", blocked)
    monkeypatch.setattr(analysis, "load_latest_preliminary_analysis_receipt", lambda *_a, **_k: pytest.fail("invalid input window reached snapshot reuse"))
    with pytest.raises(RuntimeError, match="missing canonical daily partition"):
        analysis._prepare_batch_outputs(
            object(), "2026-09-18", 62, 80, reuse_preliminary_snapshot=True,
            publisher_build_sha="a" * 40, news_cutoff_time="2026-09-18T22:00:00",
        )


def test_missing_preliminary_snapshot_falls_back_to_full_analysis(monkeypatch):
    from biz.analysis import sync_analysis_fast as analysis

    monkeypatch.setattr(analysis, "load_daily_input_window", lambda *_a, **_k: {})
    monkeypatch.setattr(
        analysis,
        "load_latest_preliminary_analysis_receipt",
        lambda *_a, **_k: None,
    )

    def normal_full_path(*_args, **_kwargs):
        raise RuntimeError("normal full analysis path reached")

    monkeypatch.setattr(analysis, "load_kline_features", normal_full_path)
    with pytest.raises(RuntimeError, match="normal full analysis path reached"):
        analysis._prepare_batch_outputs(
            object(),
            "2026-09-18",
            62,
            80,
            reuse_preliminary_snapshot=True,
            publisher_build_sha="a" * 40,
            news_cutoff_time="2026-09-18T22:00:00",
        )


def test_retained_qmt_daily_truth_accepts_completed_qmt_datadir_partition(monkeypatch):
    from types import SimpleNamespace
    from server.common import qmt_datadir_daily_coverage, qmt_datadir_result

    connection = MagicMock()
    connection.execute.return_value.mappings.return_value.one_or_none.return_value = None
    manifest_hash = "1" * 64
    row_hash = "2" * 64
    catalog = SimpleNamespace(
        batch_id="cat-1127",
        manifest_hash="3" * 64,
        member_set_hash="4" * 64,
        eligible_codes=lambda _day: ["000001", "600000"],
    )
    monkeypatch.setattr(verified_daily_market_truth, "load_stock_catalog", lambda *_a, **_k: catalog)
    monkeypatch.setattr(
        qmt_datadir_daily_coverage,
        "load_daily_manifest",
        lambda *_a, **_k: {
            "run_id": "qdd_20261128000812_1aa90e3e",
            "manifest_hash": manifest_hash,
            "catalog_batch_id": "cat-1127",
        },
    )
    monkeypatch.setattr(
        qmt_datadir_result,
        "load_receipt",
        lambda *_a, **_k: {
            "dataset": "stock_daily",
            "trade_date": "2026-11-27",
            "status": "COMPLETE",
            "source_root": "D:\\datadir",
            "run_id": "qdd_20261128000812_1aa90e3e",
            "row_count": 5576,
            "code_count": 5576,
            "content_sha256": "5" * 64,
            "finished_at": datetime(2026, 11, 28, 0, 28, 31),
            "detail": {
                "row_hash": row_hash,
                "eligible_code_count": 5582,
                "coverage": 1.0,
                "readback_rows": 5576,
                "readback_codes": 5576,
                "full_market_manifest_hash": manifest_hash,
            },
        },
    )
    truth = verified_daily_market_truth.load_retained_qmt_daily_market_truth(
        connection,
        start_date="2026-11-27",
        end_date="2026-11-27",
        decision_known_at=datetime(2026, 11, 29, 23, 50, 0),
    )
    assert truth.provider == "qmt_datadir"
    assert truth.row_count == 5576
    assert truth.code_count == 5576
    assert truth.catalog_batch_id == "cat-1127"


def test_retained_qmt_daily_truth_rejects_mismatched_qmt_datadir_manifest(monkeypatch):
    from types import SimpleNamespace
    from server.common import qmt_datadir_daily_coverage, qmt_datadir_result

    connection = MagicMock()
    connection.execute.return_value.mappings.return_value.one_or_none.return_value = None
    catalog = SimpleNamespace(
        batch_id="cat-1127",
        manifest_hash="3" * 64,
        member_set_hash="4" * 64,
        eligible_codes=lambda _day: ["000001"],
    )
    monkeypatch.setattr(verified_daily_market_truth, "load_stock_catalog", lambda *_a, **_k: catalog)
    monkeypatch.setattr(
        qmt_datadir_daily_coverage,
        "load_daily_manifest",
        lambda *_a, **_k: {
            "run_id": "qdd_1",
            "manifest_hash": "1" * 64,
            "catalog_batch_id": "cat-1127",
        },
    )
    monkeypatch.setattr(
        qmt_datadir_result,
        "load_receipt",
        lambda *_a, **_k: {
            "dataset": "stock_daily",
            "trade_date": "2026-11-27",
            "status": "COMPLETE",
            "source_root": "D:\\datadir",
            "run_id": "qdd_1",
            "row_count": 5576,
            "code_count": 5576,
            "content_sha256": "5" * 64,
            "finished_at": datetime(2026, 11, 28, 0, 28, 31),
            "detail": {
                "row_hash": "2" * 64,
                "eligible_code_count": 5582,
                "coverage": 1.0,
                "readback_rows": 5576,
                "readback_codes": 5576,
                "full_market_manifest_hash": "9" * 64,
            },
        },
    )
    with pytest.raises(verified_daily_market_truth.VerifiedDailyMarketBlocked):
        verified_daily_market_truth.load_retained_qmt_daily_market_truth(
            connection,
            start_date="2026-11-27",
            end_date="2026-11-27",
            decision_known_at=datetime(2026, 11, 29, 23, 50, 0),
        )


def test_retained_qmt_daily_truth_accepts_native_evidence_archive(monkeypatch):
    from types import SimpleNamespace
    from server.common import qmt_datadir_daily_coverage

    connection = MagicMock()
    connection.execute.return_value.mappings.return_value.one_or_none.return_value = None
    manifest_hash = "a" * 64
    row_hash = "b" * 64
    catalog = SimpleNamespace(
        batch_id="cat-0929",
        manifest_hash="c" * 64,
        member_set_hash="d" * 64,
        eligible_codes=lambda _day: ["000001", "600000"],
    )
    monkeypatch.setattr(verified_daily_market_truth, "load_stock_catalog", lambda *_a, **_k: catalog)
    monkeypatch.setattr(qmt_datadir_daily_coverage, "load_daily_manifest", lambda *_a, **_k: None)
    monkeypatch.setattr(
        qmt_datadir_daily_coverage,
        "load_daily_native_evidence",
        lambda *_a, **_k: (
            {
                "run_id": "qdd_native_0929",
                "manifest_hash": manifest_hash,
                "catalog_batch_id": "cat-0929",
            },
            {
                "dataset": "stock_daily_native_evidence",
                "trade_date": "2026-09-29",
                "status": "COMPLETE",
                "source_root": "D:\\datadir",
                "run_id": "qdd_native_0929",
                "row_count": 5559,
                "code_count": 5559,
                "content_sha256": "e" * 64,
                "finished_at": datetime(2026, 11, 19, 9, 19, 16),
                "detail": {
                    "row_hash": row_hash,
                    "eligible_code_count": 5559,
                    "coverage": 1.0,
                    "readback_rows": 5559,
                    "readback_codes": 5559,
                    "full_market_manifest_hash": manifest_hash,
                },
            },
        ),
    )
    truth = verified_daily_market_truth.load_retained_qmt_daily_market_truth(
        connection,
        start_date="2026-09-29",
        end_date="2026-09-29",
        decision_known_at=datetime(2026, 11, 30, 9, 27, 0),
    )
    assert truth.provider == "qmt_datadir"
    assert truth.row_count == 5559
    assert truth.catalog_batch_id == "cat-0929"
