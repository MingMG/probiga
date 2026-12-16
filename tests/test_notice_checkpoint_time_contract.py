"""Cross-attempt source reuse must retain independently replayable provenance."""
from datetime import date, datetime, timedelta
import json
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, text

from biz.notice import sync_notice_em as notice
from server.common import scheduler_validation as validation


@pytest.fixture
def resumed_notice(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path))
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE si_all_code (stock_code TEXT PRIMARY KEY)"))
        connection.execute(text("INSERT INTO si_all_code VALUES ('000001'),('000002')"))
        connection.execute(text("""CREATE TABLE si_notice_eastmoney (
            stock_code TEXT, art_code TEXT, notice_date DATE, title TEXT, column_name TEXT,
            display_time TEXT, detail_url TEXT, association_validated INTEGER, etl_sync_at DATETIME,
            qmt_code TEXT, data_source TEXT, source_time DATETIME, received_at DATETIME,
            batch_id TEXT, data_version TEXT, quality_status TEXT, permission_status TEXT,
            PRIMARY KEY(stock_code,art_code))"""))
        connection.execute(text("CREATE INDEX idx_notice_stock_date "
                                "ON si_notice_eastmoney(stock_code,notice_date)"))
    monkeypatch.setattr(notice, "UPSERT_SQL", text(
        str(notice.UPSERT_SQL).split("ON DUPLICATE KEY UPDATE")[0]))
    captured = datetime(2026, 11, 2, 18, 5, 17)
    clock = [datetime(2026, 11, 2, 18, 6)]
    monkeypatch.setattr(notice, "_shanghai_now", lambda: clock[0])
    fetched = []

    def fetch(_client, code, **kwargs):
        fetched.append(code)
        rows = [{"art_code": "AN-1", "title": "独立原始来源内容",
                 "notice_date": "2026-11-02", "display_time": "2026-11-02 18:01:00",
                 "codes": [{"stock_code": code}]}] if code == "000001" else []
        return notice.NoticeFetchResult(rows=rows, captured_at=captured,
            window_start=kwargs["begin_date"], window_end=kwargs["end_date"],
            exhausted=True, bounded=True, page_count=1, total_hits=len(rows))

    monkeypatch.setattr(notice, "fetch_pages", fetch)

    def run(started):
        assert notice._run_incremental(engine=engine, codes=["000001", "000002"],
            started_at=started, window_start=date(2026, 9, 18), window_end=date(2026, 11, 3),
            target_trade_date=date(2026, 11, 2), page_size=100, max_pages=100,
            sleep_seconds=0, minimum_coverage=1, minimum_row_coverage=0) == 0
        return json.loads(capsys.readouterr().out.strip().splitlines()[-1])

    first = run(datetime(2026, 11, 2, 18))
    assert fetched == ["000001", "000002"]
    fetched.clear()
    clock[0] = datetime(2026, 11, 2, 22, 1)
    started = datetime(2026, 11, 2, 22)
    receipt = run(started)
    assert fetched == [], "verified nonempty and authoritative-empty shards must both resume"
    case = SimpleNamespace(engine=engine, root=tmp_path, first=first, receipt=receipt,
        captured=captured, started=started, finished=clock[0], run=run, clock=clock,
        fetched=fetched)
    yield case
    engine.dispose()


def _db_rows(case):
    with case.engine.connect() as connection:
        return [dict(row) for row in connection.execute(text(
            "SELECT * FROM si_notice_eastmoney ORDER BY stock_code,art_code")).mappings()]


def _validate(case, receipt=None):
    return validation._validate_notice_eastmoney_receipt(case.engine,
        task={"task_type": "notice_eastmoney"}, output=json.dumps(receipt or case.receipt),
        started_at=case.started, now=case.finished)


def _resign_with_current_database_hash(case):
    receipt = dict(case.receipt)
    receipt["persisted_manifest_sha256"] = validation._notice_persisted_manifest_hash(
        _db_rows(case), requested_codes=["000001", "000002"])
    receipt["result_sha256"] = notice._sha256({key: value for key, value in receipt.items()
                                               if key != "result_sha256"})
    return receipt


def test_cross_attempt_resume_preserves_source_and_publication_before_attempt(resumed_notice):
    case = resumed_notice
    row, = _db_rows(case)
    assert validation._coerce_datetime(row["source_time"]) == datetime(2026, 11, 2, 18, 1)
    assert validation._coerce_datetime(row["received_at"]) == case.captured < case.started
    assert case.captured <= validation._coerce_datetime(row["etl_sync_at"]) < case.started
    assert row["batch_id"] == case.first["batch_id"] != case.receipt["batch_id"]
    assert case.receipt["written_notice_count"] == 1
    assert case.receipt["authoritative_empty_code_count"] == 1
    ok, message = _validate(case)
    assert ok, message


@pytest.mark.parametrize("value", [datetime(2026, 11, 2, 18, 5, 16),
                                    datetime(2026, 11, 2, 22, 2)])
def test_publication_cannot_precede_capture_or_exceed_receipt_finish(resumed_notice, value):
    case = resumed_notice
    with case.engine.begin() as connection:
        connection.execute(text("UPDATE si_notice_eastmoney SET etl_sync_at=:value"),
                           {"value": value})
    ok, _message = _validate(case)
    assert not ok


def test_source_time_cannot_exceed_received_at(resumed_notice):
    case = resumed_notice
    with case.engine.begin() as connection:
        connection.execute(text("UPDATE si_notice_eastmoney SET source_time='2026-11-02 18:06:00'"))
    ok, message = _validate(case)
    assert not ok and "invalid association or provenance" in message


def test_validator_does_not_require_replaying_local_source_shards(resumed_notice):
    from server.common.acquisition_shards import AcquisitionShards

    case = resumed_notice
    shards = AcquisitionShards("eastmoney-notice-incremental", {
        "window_start": "2026-09-18", "window_end": "2026-11-03",
        "target": "2026-11-02", "data_version": notice.NOTICE_DATA_VERSION,
    }, create=False)
    for code in ("000001", "000002"):
        assert shards.load(code) is not None
        shards._path(code).unlink()
    ok, message = _validate(case)
    assert ok, message


def test_validator_rejects_malformed_manifest_digest_in_receipt(resumed_notice):
    case = resumed_notice
    receipt = dict(case.receipt)
    receipt["source_manifest_sha256"] = "not-a-sha256"
    receipt["result_sha256"] = notice._sha256({
        key: value for key, value in receipt.items() if key != "result_sha256"
    })
    ok, _message = _validate(case, receipt)
    assert not ok


@pytest.mark.parametrize("start_us,finish_us", [(100000, 200000), (500000, 600000)])
def test_prior_second_precision_publication_survives_fractional_attempt_clock(
    resumed_notice, start_us, finish_us,
):
    case = resumed_notice
    # Existing MySQL DATETIME(0) values remain valid even when a new attempt's
    # local clock has fractions; resuming must not rewrite those old values.
    case.started = datetime(2026, 11, 2, 22, 2, 0, start_us)
    case.finished = datetime(2026, 11, 2, 22, 2, 0, finish_us)
    case.clock[0] = case.finished
    case.receipt = case.run(case.started)
    assert case.fetched == []
    row, = _db_rows(case)
    assert validation._coerce_datetime(row["etl_sync_at"]) == datetime(2026, 11, 2, 18, 6)
    ok, message = _validate(case)
    assert ok, message
