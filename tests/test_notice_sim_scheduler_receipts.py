from __future__ import annotations

import json
from datetime import datetime, timedelta

import pytest
from sqlalchemy import create_engine, text

from biz.analysis import sync_sim_trade
from biz.notice import sync_notice_em
from server.common import scheduler_validation
from server.api import scheduler_runtime
from server.engine.sim_trade_engine import STRATEGY_CONFIG


def _engine():
    return create_engine("sqlite+pysqlite:///:memory:")


def _retain_incremental_sources(monkeypatch, tmp_path, *, rows_by_code, captured,
                                window_start, window_end, target, batch_id):
    """Use the same durable source proof that the real incremental job retains."""
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path))
    shards = sync_notice_em._notice_incremental_shards(window_start=window_start,
        window_end=window_end, target_trade_date=target)
    manifest = []
    for code, rows in rows_by_code.items():
        raw_rows = [{"art_code": row["art_code"], "title": row["title"],
                     "notice_date": str(row["notice_date"]),
                     "display_time": row["display_time"],
                     "columns": [{"column_name": row["column_name"]}],
                     "codes": [{"stock_code": code}]} for row in rows]
        saved = {"rows": raw_rows, "captured_at": captured.isoformat(),
                 "page_count": 1, "total_hits": len(raw_rows)}
        shards.save(code, saved)
        _fetch, parsed, entry = sync_notice_em._notice_source_snapshot(code, saved,
            window_start=window_start, window_end=window_end, batch_id=batch_id,
            finished_at=captured)
        for row, actual in zip(rows, parsed, strict=True):
            row.update(actual)
        manifest.append(entry)
    return manifest


def test_notice_scheduler_requires_exact_full_universe_receipt_and_readback(monkeypatch, tmp_path):
    engine = _engine()
    captured = datetime(2026, 8, 26, 20, 15, 30)
    persisted_row = {
        "stock_code": "000001",
        "art_code": "AN-1",
        "notice_date": datetime(2026, 8, 26).date(),
        "title": "公告",
        "column_name": "公司公告",
        "display_time": "2026-08-26 20:10:00",
        "detail_url": "https://data.eastmoney.com/notices/detail/000001/AN-1.html",
        "association_validated": 1,
        "qmt_code": "000001.SZ",
        "data_source": sync_notice_em.NOTICE_PROVIDER_ID,
        "source_time": captured,
        "received_at": captured,
        "batch_id": "c" * 64,
        "data_version": sync_notice_em.NOTICE_DATA_VERSION,
        "quality_status": sync_notice_em.NOTICE_QUALITY_STATUS,
        "permission_status": "PUBLIC",
    }
    source_manifest = _retain_incremental_sources(monkeypatch, tmp_path,
        rows_by_code={"000001": [persisted_row], "000002": []}, captured=captured,
        window_start=datetime(2026, 7, 12).date(), window_end=datetime(2026, 8, 27).date(),
        target=datetime(2026, 8, 26).date(), batch_id="c" * 64)
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE si_all_code (stock_code TEXT)"))
        connection.execute(
            text(
                """
                CREATE TABLE si_notice_eastmoney (
                    stock_code TEXT, art_code TEXT, notice_date DATE,
                    title TEXT, column_name TEXT, display_time TEXT,
                    detail_url TEXT, etl_sync_at DATETIME,
                    association_validated INTEGER, qmt_code TEXT,
                    data_source TEXT, source_time DATETIME,
                    received_at DATETIME, batch_id TEXT, data_version TEXT,
                    quality_status TEXT, permission_status TEXT
                )
                """
            )
        )
        connection.execute(
            text("INSERT INTO si_all_code(stock_code) VALUES ('000001'),('000002')")
        )
        connection.execute(
            text(
                """
                INSERT INTO si_notice_eastmoney
                    (stock_code,art_code,notice_date,title,column_name,
                     display_time,detail_url,etl_sync_at,
                     association_validated,qmt_code,data_source,source_time,
                     received_at,batch_id,data_version,quality_status,
                     permission_status)
                VALUES (:stock_code,:art_code,:notice_date,:title,:column_name,
                        :display_time,:detail_url,:captured,
                        :association_validated,:qmt_code,:data_source,
                        :source_time,:received_at,:batch_id,:data_version,
                        :quality_status,:permission_status)
                """
            ),
            {
                "captured": captured,
                **persisted_row,
            },
        )
    receipt = sync_notice_em._notice_sync_result(
        started_at=datetime(2026, 8, 26, 20, 15),
        finished_at=datetime(2026, 8, 26, 20, 16),
        codes=["000001", "000002"],
        succeeded_codes=["000001", "000002"],
        nonempty_codes=["000001"],
        failed_codes=[],
        failure_sample=[],
        written_rows=1,
        minimum_coverage=1.0,
        minimum_row_coverage=0.0,
        request_window_start=datetime(2026, 7, 12).date(),
        request_window_end=datetime(2026, 8, 27).date(),
        batch_id="c" * 64,
        source_manifest=source_manifest,
        persisted_manifest=[
            {
                "stock_code": "000001",
                "row_count": 1,
                "row_hash": sync_notice_em._notice_row_hash(
                    [persisted_row]
                ),
            },
            {
                "stock_code": "000002",
                "row_count": 0,
                "row_hash": sync_notice_em._notice_row_hash([]),
            },
        ],
    )
    output = json.dumps(receipt, ensure_ascii=False, sort_keys=True)
    task = {"task_type": "notice_eastmoney"}

    assert (
        scheduler_validation.scheduler_output_status(
            task,
            output,
            return_code=0,
        )
        == "success"
    )
    result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=engine,
        output=output,
        started_at=datetime(2026, 8, 26, 20, 15),
        now=datetime(2026, 8, 26, 20, 16, 5),
    )
    assert result.checked is True
    assert result.ok is True
    assert "codes=2" in result.message


def test_notice_historical_recovery_uses_bound_target_not_execution_day(monkeypatch, tmp_path):
    """Reproduce the 2026-09-01 recovery that finished after midnight."""

    engine = _engine()
    captured = datetime(2026, 9, 3, 1, 12, 30)
    persisted_row = {
        "stock_code": "000001",
        "art_code": "AN-0901",
        "notice_date": datetime(2026, 9, 1).date(),
        "title": "历史恢复公告",
        "column_name": "公司公告",
        "display_time": "2026-09-01 20:10:00",
        "detail_url": (
            "https://data.eastmoney.com/notices/detail/000001/AN-0901.html"
        ),
        "association_validated": 1,
        "qmt_code": "000001.SZ",
        "data_source": sync_notice_em.NOTICE_PROVIDER_ID,
        "source_time": captured,
        "received_at": captured,
        "batch_id": "e" * 64,
        "data_version": sync_notice_em.NOTICE_DATA_VERSION,
        "quality_status": sync_notice_em.NOTICE_QUALITY_STATUS,
        "permission_status": "PUBLIC",
    }
    source_manifest = _retain_incremental_sources(monkeypatch, tmp_path,
        rows_by_code={"000001": [persisted_row]}, captured=captured,
        window_start=datetime(2026, 7, 18).date(), window_end=datetime(2026, 9, 2).date(),
        target=datetime(2026, 9, 1).date(), batch_id="e" * 64)
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE si_all_code (stock_code TEXT)"))
        connection.execute(text("INSERT INTO si_all_code VALUES ('000001')"))
        connection.execute(text("""
            CREATE TABLE si_notice_eastmoney (
                stock_code TEXT, art_code TEXT, notice_date DATE,
                title TEXT, column_name TEXT, display_time TEXT,
                detail_url TEXT, etl_sync_at DATETIME,
                association_validated INTEGER, qmt_code TEXT,
                data_source TEXT, source_time DATETIME,
                received_at DATETIME, batch_id TEXT, data_version TEXT,
                quality_status TEXT, permission_status TEXT
            )
        """))
        connection.execute(text("""
            INSERT INTO si_notice_eastmoney
                (stock_code, art_code, notice_date, title, column_name,
                 display_time, detail_url, etl_sync_at,
                 association_validated, qmt_code, data_source, source_time,
                 received_at, batch_id, data_version, quality_status,
                 permission_status)
            VALUES
                (:stock_code, :art_code, :notice_date, :title, :column_name,
                 :display_time, :detail_url, :received_at,
                 :association_validated, :qmt_code, :data_source, :source_time,
                 :received_at, :batch_id, :data_version, :quality_status,
                 :permission_status)
        """), persisted_row)
    receipt = sync_notice_em._notice_sync_result(
        started_at=datetime(2026, 9, 3, 0, 57, 27),
        finished_at=datetime(2026, 9, 3, 1, 30, 15),
        codes=["000001"],
        succeeded_codes=["000001"],
        nonempty_codes=["000001"],
        failed_codes=[],
        failure_sample=[],
        written_rows=1,
        minimum_coverage=1.0,
        minimum_row_coverage=0.0,
        request_window_start=datetime(2026, 7, 18).date(),
        request_window_end=datetime(2026, 9, 2).date(),
        target_trade_date=datetime(2026, 9, 1).date(),
        batch_id="e" * 64,
        source_manifest=source_manifest,
        persisted_manifest=[{
            "stock_code": "000001",
            "row_count": 1,
            "row_hash": sync_notice_em._notice_row_hash([persisted_row]),
        }],
    )
    # The production b507 collector predates the explicit receipt field.  Its
    # scheduler-private target still has to make the immutable receipt usable.
    receipt.pop("target_trade_date")
    receipt["result_sha256"] = sync_notice_em._sha256({
        key: value
        for key, value in receipt.items()
        if key != "result_sha256"
    })
    output = json.dumps(receipt, ensure_ascii=False, sort_keys=True)
    task = {
        "task_type": "notice_eastmoney",
        "_scheduler_target_trade_date": "2026-09-01",
    }

    assert scheduler_validation.scheduler_output_status(
        task,
        output,
        return_code=0,
    ) == "success"
    result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=engine,
        output=output,
        started_at=datetime(2026, 9, 3, 0, 57, 27),
        now=datetime(2026, 9, 3, 1, 30, 16),
    )
    assert result.checked is True
    assert result.ok is True
    assert "rows=1" in result.message

    wrong_target = {
        **task,
        "_scheduler_target_trade_date": "2026-09-02",
    }
    assert scheduler_validation.scheduler_output_status(
        wrong_target,
        output,
        return_code=0,
    ) == "failed"


@pytest.mark.parametrize(
    "field,value,message",
    (
        ("association_validated", 0, "invalid association or provenance"),
        ("data_source", "legacy_unverified", "invalid association or provenance"),
        ("batch_id", "short-batch", "invalid association or provenance"),
        ("title", "   ", "invalid association or provenance"),
        ("qmt_code", "999999.SZ", "invalid association or provenance"),
    ),
)
def test_notice_scheduler_rejects_unvalidated_provenance_or_content(
    monkeypatch, tmp_path, field, value, message
):
    engine = _engine()
    captured = datetime(2026, 8, 26, 20, 15, 30)
    persisted_row = {
        "stock_code": "000001",
        "art_code": "AN-1",
        "notice_date": datetime(2026, 8, 26).date(),
        "title": "公告",
        "column_name": "公司公告",
        "display_time": "2026-08-26 20:10:00",
        "detail_url": "https://data.eastmoney.com/notices/detail/000001/AN-1.html",
        "association_validated": 1,
        "etl_sync_at": captured,
        "qmt_code": "000001.SZ",
        "data_source": sync_notice_em.NOTICE_PROVIDER_ID,
        "source_time": captured,
        "received_at": captured,
        "batch_id": "c" * 64,
        "data_version": sync_notice_em.NOTICE_DATA_VERSION,
        "quality_status": sync_notice_em.NOTICE_QUALITY_STATUS,
        "permission_status": "PUBLIC",
    }
    source_manifest = _retain_incremental_sources(monkeypatch, tmp_path,
        rows_by_code={"000001": [persisted_row]}, captured=captured,
        window_start=datetime(2026, 7, 12).date(), window_end=datetime(2026, 8, 27).date(),
        target=datetime(2026, 8, 26).date(), batch_id="c" * 64)
    receipt = sync_notice_em._notice_sync_result(
        started_at=datetime(2026, 8, 26, 20, 15),
        finished_at=datetime(2026, 8, 26, 20, 16),
        codes=["000001"],
        succeeded_codes=["000001"],
        nonempty_codes=["000001"],
        failed_codes=[],
        failure_sample=[],
        written_rows=1,
        minimum_coverage=1.0,
        minimum_row_coverage=0.0,
        request_window_start=datetime(2026, 7, 12).date(),
        request_window_end=datetime(2026, 8, 27).date(),
        batch_id="c" * 64,
        source_manifest=source_manifest,
        persisted_manifest=[
            {
                "stock_code": "000001",
                "row_count": 1,
                "row_hash": sync_notice_em._notice_row_hash(
                    [persisted_row]
                ),
            }
        ],
    )
    altered_row = {**persisted_row, field: value}
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE si_all_code (stock_code TEXT)"))
        connection.execute(text("INSERT INTO si_all_code(stock_code) VALUES ('000001')"))
        connection.execute(text("""
            CREATE TABLE si_notice_eastmoney (
                stock_code TEXT, art_code TEXT, notice_date DATE,
                title TEXT, column_name TEXT, display_time TEXT,
                detail_url TEXT, etl_sync_at DATETIME,
                association_validated INTEGER, qmt_code TEXT,
                data_source TEXT, source_time DATETIME,
                received_at DATETIME, batch_id TEXT, data_version TEXT,
                quality_status TEXT, permission_status TEXT
            )
        """))
        connection.execute(text("""
            INSERT INTO si_notice_eastmoney
                (stock_code, art_code, notice_date, title, column_name,
                 display_time, detail_url, etl_sync_at,
                 association_validated, qmt_code, data_source, source_time,
                 received_at, batch_id, data_version, quality_status,
                 permission_status)
            VALUES
                (:stock_code, :art_code, :notice_date, :title, :column_name,
                 :display_time, :detail_url, :etl_sync_at,
                 :association_validated, :qmt_code, :data_source, :source_time,
                 :received_at, :batch_id, :data_version, :quality_status,
                 :permission_status)
        """), altered_row)

    ok, actual = scheduler_validation._validate_notice_eastmoney_receipt(
        engine,
        output=json.dumps(receipt, ensure_ascii=False, sort_keys=True),
        started_at=datetime(2026, 8, 26, 20, 15),
        now=datetime(2026, 8, 26, 20, 16, 5),
    )

    assert ok is False
    assert message in actual


def test_notice_scheduler_rejects_tampered_receipt_even_with_zero_exit():
    receipt = sync_notice_em._notice_sync_result(
        started_at=datetime(2026, 8, 26, 20, 15),
        finished_at=datetime(2026, 8, 26, 20, 16),
        codes=["000001"],
        succeeded_codes=["000001"],
        nonempty_codes=["000001"],
        failed_codes=[],
        failure_sample=[],
        written_rows=1,
        minimum_coverage=1.0,
        minimum_row_coverage=0.0,
        request_window_start=datetime(2026, 7, 12).date(),
        request_window_end=datetime(2026, 8, 27).date(),
        batch_id="c" * 64,
    )
    receipt["written_notice_count"] = 2

    assert (
        scheduler_validation.scheduler_output_status(
            {"task_type": "notice_eastmoney"},
            json.dumps(receipt),
            return_code=0,
        )
        == "failed"
    )


def _history_scheduler_fixture(tmp_path, monkeypatch):
    monkeypatch.setenv("PROBIGA_SCHEDULER_HISTORY_RUN_UID", "d" * 32)
    monkeypatch.delenv("PROBIGA_DEPLOYMENT_MODE", raising=False)
    monkeypatch.delenv("PROBIGA_JOB_LOG_ROOT", raising=False)
    engine = _engine()
    requested_codes = ["000001", "000002", "000003", "000004"]
    catalog_codes = ["000001", "000002"]
    created_at = datetime(2026, 8, 25, 19, 0)
    captured_at = datetime(2026, 8, 26, 20, 0)
    ledger_path = tmp_path / "notice-history-ledger.json"
    ledger = sync_notice_em._new_history_ledger(
        requested_codes,
        now=created_at,
    )

    def persisted_row(code, art_code, title):
        return {
            "stock_code": code,
            "art_code": art_code,
            "notice_date": datetime(2026, 8, 26).date(),
            "title": title,
            "column_name": "公司公告",
            "display_time": "2026-08-26 19:58:00",
            "detail_url": (
                "https://data.eastmoney.com/notices/detail/"
                f"{code}/{art_code}.html"
            ),
            "association_validated": 1,
            "qmt_code": sync_notice_em.to_qmt_symbol(code),
            "data_source": sync_notice_em.NOTICE_PROVIDER_ID,
            "source_time": captured_at,
            "received_at": captured_at,
            "batch_id": ledger["batch_id"],
            "data_version": sync_notice_em.NOTICE_DATA_VERSION,
            "quality_status": sync_notice_em.NOTICE_QUALITY_STATUS,
            "permission_status": sync_notice_em.NOTICE_PERMISSION_STATUS,
        }

    rows_by_code = {
        "000001": [persisted_row("000001", "AN-1", "目录股票公告")],
        "000002": [],
        "000003": [persisted_row("000003", "AN-3", "遗留股票公告")],
        "000004": [],
    }
    entries = []
    for code in requested_codes:
        rows = rows_by_code[code]
        row_hash = sync_notice_em._notice_row_hash(rows)
        entries.append(
            {
                "stock_code": code,
                "captured_at": captured_at.isoformat(
                    sep=" ", timespec="microseconds"
                ),
                "total_hits": len(rows),
                "page_count": 1,
                "written_count": len(rows),
                "deleted_count": 1,
                "persisted_count": len(rows),
                "source_row_hash": row_hash,
                "persisted_row_hash": row_hash,
            }
        )
    ledger = sync_notice_em._atomic_write_history_ledger(
        ledger_path,
        {
            **ledger,
            "status": "COMPLETE",
            "updated_at": captured_at.isoformat(
                sep=" ", timespec="microseconds"
            ),
            "completed_at": captured_at.isoformat(
                sep=" ", timespec="microseconds"
            ),
            "next_offset": len(requested_codes),
            "completed_code_count": len(requested_codes),
            "completed_code_set_hash": sync_notice_em._code_set_hash(
                requested_codes
            ),
            "completed_entries": entries,
            "evidence_chain_sha256": sync_notice_em._history_entry_chain(
                entries
            ),
            "last_failure": None,
        },
    )
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE si_all_code (stock_code TEXT)"))
        connection.execute(text("""
            CREATE TABLE si_notice_eastmoney (
                stock_code TEXT, art_code TEXT, notice_date DATE,
                title TEXT, column_name TEXT, display_time TEXT,
                detail_url TEXT, etl_sync_at DATETIME,
                association_validated INTEGER, qmt_code TEXT,
                data_source TEXT, source_time DATETIME,
                received_at DATETIME, batch_id TEXT, data_version TEXT,
                quality_status TEXT, permission_status TEXT
            )
        """))
        connection.execute(
            text("INSERT INTO si_all_code(stock_code) VALUES (:code)"),
            [{"code": code} for code in catalog_codes],
        )
        all_rows = [row for rows in rows_by_code.values() for row in rows]
        connection.execute(text("""
            INSERT INTO si_notice_eastmoney
                (stock_code, art_code, notice_date, title, column_name,
                 display_time, detail_url, etl_sync_at,
                 association_validated, qmt_code, data_source, source_time,
                 received_at, batch_id, data_version, quality_status,
                 permission_status)
            VALUES
                (:stock_code, :art_code, :notice_date, :title, :column_name,
                 :display_time, :detail_url, :received_at,
                 :association_validated, :qmt_code, :data_source, :source_time,
                 :received_at, :batch_id, :data_version, :quality_status,
                 :permission_status)
        """), all_rows)
    started_at = datetime(2026, 8, 27, 0, 5)
    finished_at = datetime(2026, 8, 27, 0, 5, 1)
    receipt = sync_notice_em._history_repair_result(
        started_at=started_at,
        finished_at=finished_at,
        codes=requested_codes,
        ledger=ledger,
        processed_this_run=0,
    )
    task = {
        "task_type": sync_notice_em.HISTORY_TASK_TYPE,
        "script_path": "biz/notice/sync_notice_em.py",
        "script_args": (
            "--mode historical-repair --from-si-all-code --limit 0 "
            f"--history-state-file {ledger_path}"
        ),
    }
    return engine, task, receipt, ledger_path, started_at, finished_at


def test_notice_history_complete_replay_validates_ledger_full_pool_and_legacy(
    tmp_path, monkeypatch
):
    engine, task, receipt, _path, started_at, finished_at = (
        _history_scheduler_fixture(tmp_path, monkeypatch)
    )
    output = json.dumps(receipt, ensure_ascii=False, sort_keys=True)

    assert (
        scheduler_validation.scheduler_output_status(
            task,
            output,
            return_code=0,
        )
        == "success"
    )
    result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=engine,
        output=output,
        started_at=started_at,
        now=finished_at,
    )
    assert result.checked is True
    assert result.ok is True
    assert "codes=4" in result.message
    assert "legacy=2" in result.message


def test_notice_history_validator_selects_latest_complete_current_generation(
    tmp_path, monkeypatch
) -> None:
    engine, task, old_receipt, base_path, old_started, old_finished = (
        _history_scheduler_fixture(tmp_path, monkeypatch)
    )
    parent = sync_notice_em._read_history_ledger(base_path, codes=None)
    frozen_parent = base_path.read_bytes()
    child_codes = [*parent["requested_codes"], "000005"]
    created_at = datetime(2026, 8, 27, 0, 6)
    completed_at = datetime(2026, 8, 27, 0, 7)
    child = sync_notice_em._new_history_generation_ledger(
        parent,
        child_codes,
        now=created_at,
    )
    empty_hash = sync_notice_em._notice_row_hash([])
    new_entry = {
        "stock_code": "000005",
        "captured_at": completed_at.isoformat(
            sep=" ", timespec="microseconds"
        ),
        "total_hits": 0,
        "page_count": 1,
        "written_count": 0,
        "deleted_count": 0,
        "persisted_count": 0,
        "source_row_hash": empty_hash,
        "persisted_row_hash": empty_hash,
    }
    entries = [*child["completed_entries"], new_entry]
    child_path = sync_notice_em._history_generation_path(base_path, child_codes)
    child = sync_notice_em._atomic_write_history_ledger(
        child_path,
        {
            **child,
            "status": "COMPLETE",
            "updated_at": completed_at.isoformat(
                sep=" ", timespec="microseconds"
            ),
            "completed_at": completed_at.isoformat(
                sep=" ", timespec="microseconds"
            ),
            "next_offset": len(child_codes),
            "completed_code_count": len(child_codes),
            "completed_code_set_hash": sync_notice_em._code_set_hash(child_codes),
            "completed_entries": entries,
            "evidence_chain_sha256": sync_notice_em._history_entry_chain(entries),
            "last_failure": None,
        },
    )
    with engine.begin() as connection:
        connection.execute(
            text("INSERT INTO si_all_code(stock_code) VALUES ('000005')")
        )
    started_at = datetime(2026, 8, 27, 0, 8)
    finished_at = datetime(2026, 8, 27, 0, 8, 1)
    receipt = sync_notice_em._history_repair_result(
        started_at=started_at,
        finished_at=finished_at,
        codes=child_codes,
        ledger=child,
        processed_this_run=0,
    )

    result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=engine,
        output=json.dumps(receipt, ensure_ascii=False, sort_keys=True),
        started_at=started_at,
        now=finished_at,
    )
    assert result.checked is True
    assert result.ok is True
    assert "codes=5" in result.message
    assert base_path.read_bytes() == frozen_parent

    stale = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=engine,
        output=json.dumps(old_receipt, ensure_ascii=False, sort_keys=True),
        started_at=old_started,
        now=old_finished,
    )
    assert stale.ok is False
    assert "latest generation" in stale.message


def test_notice_history_progress_and_failures_never_report_success(
    tmp_path, monkeypatch
):
    _engine_value, task, passing, _path, _started, _finished = (
        _history_scheduler_fixture(tmp_path, monkeypatch)
    )
    progress = {
        **passing,
        "status": "PROGRESS",
        "retryable": True,
        "completed_code_count": 3,
        "remaining_code_count": 1,
        "processed_code_count_this_run": 1,
        "ledger_status": "PROGRESS",
    }
    progress["result_sha256"] = sync_notice_em._sha256(
        {
            key: value
            for key, value in progress.items()
            if key != "result_sha256"
        }
    )
    transient = sync_notice_em._history_failure_result(
        started_at=datetime(2026, 8, 27, 0, 5),
        finished_at=datetime(2026, 8, 27, 0, 5, 1),
        error=RuntimeError("Eastmoney request failed"),
        codes=["000001"],
    )
    terminal = sync_notice_em._history_failure_result(
        started_at=datetime(2026, 8, 27, 0, 5),
        finished_at=datetime(2026, 8, 27, 0, 5, 1),
        error=ValueError("history ledger checksum differs"),
        codes=["000001"],
    )

    assert scheduler_validation.scheduler_output_status(
        task, json.dumps(progress), return_code=2
    ) == "failed"
    assert scheduler_validation.scheduler_output_status(
        task, json.dumps(transient), return_code=2
    ) == "failed"
    assert scheduler_validation.scheduler_output_status(
        task, json.dumps(terminal), return_code=2
    ) == "blocked"
    assert scheduler_validation.scheduler_output_status(
        task, json.dumps(passing), return_code=2
    ) == "failed"

    assert scheduler_validation.notice_history_repair_progress_receipt(
        json.dumps(progress), return_code=2
    ) == progress
    for changes in (
        {"processed_code_count_this_run": 0},
        {"processed_code_count_this_run": 4},
        {"processed_code_count_this_run": 1.5},
        {"remaining_code_count": 2},
        {"provider": "untrusted"},
        {"ledger_sha256": ""},
        {"ledger_generation": True},
        {"ledger_generation": 2, "parent_ledger_sha256": None},
        {"failed_code": "000001"},
        {"failure_type": "TimeoutError"},
        {"retryable": False},
        {"scheduler_run_uid": ""},
        {"scheduler_run_uid": "not-a-run"},
        {"ledger_status": "COMPLETE"},
    ):
        invalid = {**progress, **changes}
        invalid["result_sha256"] = sync_notice_em._sha256({
            key: value for key, value in invalid.items() if key != "result_sha256"
        })
        assert scheduler_validation.notice_history_repair_progress_receipt(
            json.dumps(invalid), return_code=2
        ) is None
    for receipt in (passing, transient, terminal, {**progress, "result_sha256": "0" * 64}):
        assert scheduler_validation.notice_history_repair_progress_receipt(
            json.dumps(receipt), return_code=2
        ) is None
    assert scheduler_validation.notice_history_repair_progress_receipt(
        json.dumps(progress), return_code=0
    ) is None


def test_productive_notice_shards_continue_without_failure_backoff(tmp_path, monkeypatch):
    _engine_value, _task, passing, _path, started, _finished = (
        _history_scheduler_fixture(tmp_path, monkeypatch)
    )
    now = started + timedelta(minutes=8)
    progress = {
        **passing, "status": "PROGRESS", "retryable": True,
        "completed_code_count": 3, "remaining_code_count": 1,
        "processed_code_count_this_run": 1, "ledger_status": "PROGRESS",
        "finished_at": now.isoformat(sep=" "),
    }
    progress["result_sha256"] = sync_notice_em._sha256({
        key: value for key, value in progress.items() if key != "result_sha256"
    })
    monkeypatch.setattr(scheduler_runtime, "_scheduler_build_commit_sha", lambda: "c" * 40)
    monkeypatch.setattr(scheduler_runtime, "_release_catchup_disabled_for_deferred_database", lambda: False)
    row = {
        "id": 122, "task_type": "notice_eastmoney_historical_repair",
        "interval_minutes": 5, "_release_history_available": True,
        "_release_catchup_authorized": True, "_release_terminal_status": "failed",
        "_release_terminal_build_sha": "c" * 40, "_release_terminal_exit_code": 2,
        "_release_terminal_run_uid": "d" * 32,
        "_release_terminal_run_at": started, "_release_terminal_finished_at": now,
        "_release_terminal_output": json.dumps(progress),
    }
    assert scheduler_runtime._release_build_catchup_allowed(row, now=now)
    for changes in (
        {"_release_catchup_authorized": False},
        {"_release_history_available": False},
        {"_release_terminal_output": "source failed"},
        {"_release_terminal_exit_code": 0},
        {"_release_terminal_run_uid": "e" * 32},
        {"_release_terminal_run_uid": None},
        {"interval_minutes": 10},
    ):
        assert not scheduler_runtime._release_build_catchup_allowed({**row, **changes}, now=now)
    # DB NOW() may precede or follow the executor clock. Exact run identity,
    # not an arbitrary clock-skew allowance, binds the native receipt.
    for skew in (-120, -2, 2, 120):
        assert scheduler_runtime._release_build_catchup_allowed({
            **row,
            "_release_terminal_run_at": started + timedelta(seconds=skew),
            "_release_terminal_finished_at": now + timedelta(seconds=skew),
        }, now=now)
    assert scheduler_runtime._notice_history_continuation_started_at(
        row, now=now - timedelta(seconds=1),
    ) is None
    # A genuine error still retries after the existing bounded failure delay.
    assert scheduler_runtime._release_build_catchup_allowed(
        {**row, "_release_terminal_output": "source failed"},
        now=now + timedelta(minutes=scheduler_runtime.RELEASE_CATCHUP_RETRY_INTERVAL_MINUTES),
    )


@pytest.mark.parametrize(
    ("statement", "message"),
    (
        (
            "UPDATE si_notice_eastmoney SET association_validated=0 "
            "WHERE stock_code='000001'",
            "provenance",
        ),
        (
            "UPDATE si_notice_eastmoney SET title='篡改' "
            "WHERE stock_code='000003'",
            "content hash",
        ),
        (
            "UPDATE si_notice_eastmoney "
            "SET stock_code='000004', qmt_code='000004.SZ' "
            "WHERE stock_code='000003'",
            "legacy association cleanup",
        ),
    ),
)
def test_notice_history_rejects_wrong_provenance_content_or_legacy_cleanup(
    tmp_path, monkeypatch, statement, message
):
    engine, task, receipt, _path, started_at, finished_at = (
        _history_scheduler_fixture(tmp_path, monkeypatch)
    )
    with engine.begin() as connection:
        connection.execute(text(statement))
    result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=engine,
        output=json.dumps(receipt, ensure_ascii=False, sort_keys=True),
        started_at=started_at,
        now=finished_at,
    )
    assert result.checked is True
    assert result.ok is False
    assert message in result.message


def test_notice_history_rejects_tampered_protected_ledger(
    tmp_path, monkeypatch
):
    engine, task, receipt, ledger_path, started_at, finished_at = (
        _history_scheduler_fixture(tmp_path, monkeypatch)
    )
    ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
    ledger["next_offset"] = 1
    ledger_path.write_text(json.dumps(ledger), encoding="utf-8")

    result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=engine,
        output=json.dumps(receipt, ensure_ascii=False, sort_keys=True),
        started_at=started_at,
        now=finished_at,
    )
    assert result.checked is True
    assert result.ok is False
    assert "protected COMPLETE ledger is invalid" in result.message


def test_notice_history_validation_aggregates_in_sql_without_row_pull(tmp_path, monkeypatch):
    from sqlalchemy import event

    engine, task, receipt, _ledger_path, started_at, finished_at = (
        _history_scheduler_fixture(tmp_path, monkeypatch)
    )
    executed_sql: list[str] = []

    @event.listens_for(engine, "before_cursor_execute")
    def _record(_conn, _cursor, statement, _params, _ctx, _many):
        executed_sql.append(statement)

    result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=engine,
        output=json.dumps(receipt, ensure_ascii=False, sort_keys=True),
        started_at=started_at,
        now=finished_at,
    )
    assert result.checked is True
    assert result.ok is True
    notice_queries = [sql for sql in executed_sql if "si_notice_eastmoney" in sql]
    assert any("GROUP BY stock_code" in sql and "COUNT(*)" in sql for sql in notice_queries)
    assert not any("SELECT stock_code, qmt_code, art_code, notice_date, title" in sql for sql in notice_queries)


def test_notice_history_validation_mysql_uses_index_only_counts_without_full_scan(tmp_path, monkeypatch):
    engine, task, receipt, _ledger_path, started_at, finished_at = (
        _history_scheduler_fixture(tmp_path, monkeypatch)
    )
    executed_sql: list[str] = []

    class _FakeDialect:
        name = "mysql"

    class _MysqlAdapterConn:
        dialect = _FakeDialect()

        def __init__(self, inner):
            self._inner = inner

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def begin(self):
            return self._inner.begin()

        def execute(self, statement, params=None):
            sql = str(statement)
            executed_sql.append(sql)
            return self._inner.execute(text(sql), params or {})

    class _MysqlAdapterEngine:
        def connect(self):
            raw = engine.connect()
            adapter = _MysqlAdapterConn(raw)

            class _Ctx:
                def __enter__(self):
                    return adapter

                def __exit__(self, exc_type, exc, tb):
                    raw.close()
                    return False

            return _Ctx()

    monkeypatch.setattr(
        scheduler_validation,
        "routed_read_engine",
        lambda _sql, _eng: _MysqlAdapterEngine(),
    )
    result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=engine,
        output=json.dumps(receipt, ensure_ascii=False, sort_keys=True),
        started_at=started_at,
        now=finished_at,
    )
    assert result.checked is True
    assert result.ok is True, result.message
    assert any("GROUP BY stock_code" in s and "COUNT(*) AS row_count" in s for s in executed_sql)
    assert any("association_validated IS NULL" in s and "LIMIT 1" in s for s in executed_sql)
    assert not any("MIN(id)" in s or "NOT REGEXP" in s or "FORCE INDEX (uk_notice_stock_art)" in s for s in executed_sql)

    # Confirm MySQL path still rejects unvalidated rows and out-of-universe stock_code.
    with engine.begin() as connection:
        connection.execute(text("UPDATE si_notice_eastmoney SET association_validated=0 WHERE stock_code='000001'"))
    bad = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=engine,
        output=json.dumps(receipt, ensure_ascii=False, sort_keys=True),
        started_at=started_at,
        now=finished_at,
    )
    assert bad.checked is True and bad.ok is False and "provenance" in bad.message


def _sim_engine():
    engine = _engine()
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE si_trade_calendar "
                "(trade_date DATE, trade_status INTEGER)"
            )
        )
        connection.execute(
            text(
                "CREATE TABLE st_recommended_stocks "
                "(pick_date DATE, stock_code TEXT, recommend_status TEXT)"
            )
        )
        connection.execute(
            text(
                """
                CREATE TABLE st_sim_signal (
                    trade_mode TEXT, signal_date DATE, trade_date DATE,
                    stock_code TEXT, strategy_type TEXT, updated_at DATETIME
                )
                """
            )
        )
        connection.execute(
            text(
                "INSERT INTO si_trade_calendar VALUES "
                "('2026-08-25',1),('2026-08-26',1)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO st_recommended_stocks VALUES "
                "('2026-08-25','000001','ALLOW'),"
                "('2026-08-25','000002',NULL)"
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO st_sim_signal VALUES
                ('live','2026-08-25','2026-08-26','000001',
                 'ultra_short','2026-08-26 09:20:20')
                """
            )
        )
    return engine


def _sim_receipt() -> dict:
    recommendation_codes = ["000001", "000002"]
    identities = ["000001:ultra_short"]
    strategy_count = len(STRATEGY_CONFIG)
    return sync_sim_trade.build_task_receipt(
        {
            "status": "ok",
            "trade_date": "2026-08-26",
            "signal_date": "2026-08-25",
            "total_recommendations": len(recommendation_codes),
            "recommendation_code_count": len(recommendation_codes),
            "recommendation_code_set_hash": (
                scheduler_validation._sim_identity_set_hash(
                    recommendation_codes
                )
            ),
            "strategy_count": strategy_count,
            "allowed_count": len(identities),
            "rejected_count": len(recommendation_codes) * strategy_count
            - len(identities),
            "signal_identity_count": len(identities),
            "signal_identity_hash": (
                scheduler_validation._sim_identity_set_hash(identities)
            ),
            "counts": {"NEW": 1, "total": 1},
            "recommendation_prerequisite": {
                "status": "exists",
                "signal_date": "2026-08-25",
                "count": len(recommendation_codes),
                "read_only": True,
            },
        },
        task_mode="prepare_signals",
        requested_trade_date="2026-08-26",
        requested_signal_date="2026-08-25",
        started_at=datetime(2026, 8, 26, 9, 20),
        finished_at=datetime(2026, 8, 26, 9, 20, 30),
    )


def test_sim_prepare_scheduler_reconciles_recommendations_and_signal_identities():
    engine = _sim_engine()
    receipt = _sim_receipt()
    output = json.dumps(receipt, ensure_ascii=False, sort_keys=True)
    task = {"task_type": "sim_trade_signal_prepare"}

    assert (
        scheduler_validation.scheduler_output_status(
            task,
            output,
            return_code=0,
        )
        == "success"
    )
    result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=engine,
        output=output,
        started_at=datetime(2026, 8, 26, 9, 20),
        now=datetime(2026, 8, 26, 9, 20, 40),
    )
    assert result.checked is True
    assert result.ok is True
    assert "recommendations=2" in result.message
    assert "signals=1" in result.message


def test_sim_prepare_data_blocked_receipt_remains_retryable_failure():
    receipt = sync_sim_trade.build_task_receipt(
        {
            "status": "error",
            "trade_date": "2026-08-26",
            "signal_date": "2026-08-25",
            "error": "recommendations missing",
            "recommendation_prerequisite": {
                "count": 0,
                "signal_date": "2026-08-25",
            },
        },
        task_mode="prepare_signals",
        requested_trade_date="2026-08-26",
        requested_signal_date="2026-08-25",
        started_at=datetime(2026, 8, 26, 9, 20),
        finished_at=datetime(2026, 8, 26, 9, 20, 1),
    )

    assert receipt["status"] == "DATA_BLOCKED"
    assert (
        scheduler_validation.scheduler_output_status(
            {"task_type": "sim_trade_signal_prepare"},
            json.dumps(receipt),
            return_code=2,
        )
        == "failed"
    )
