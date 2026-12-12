from __future__ import annotations

from datetime import date, datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
from time import monotonic
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.exc import OperationalError

from server.common.pit_facts import (
    EVENT_REVISION_TABLE,
    SOURCE_COVERAGE_TABLE,
    ensure_pit_fact_schema,
    load_event_facts,
    append_event_revision,
    append_source_coverage,
    resolve_common_fact_cutoff,
)
from server.common.qmt_announcement_pit import (
    AnnouncementCatalog,
    AnnouncementCheckpoint,
    CNINFO_ANNOUNCEMENT_SOURCE,
    EASTMONEY_ANNOUNCEMENT_SOURCE,
    QMTAnnouncementBlocked,
    QMT_ANNOUNCEMENT_SOURCE,
    _assert_pit_fact_schema_prepared,
    parse_qmt_announcement_frame,
    parse_qmt_publication_time,
    synchronize_qmt_announcements,
    validate_complete_announcement_batch,
    validate_complete_historical_reconstruction_batch,
    validate_complete_qmt_announcement_batch,
)
from server.common.qmt_stock_catalog import (
    StockCatalogBatch,
    build_catalog_discovery,
    build_catalog_manifest,
)
from server.common.qmt_attestation_contract import canonical_digest
from server.common.qmt_trade_calendar import (
    build_calendar_manifest,
    calendar_source_batch_id,
)
from tools.sync_qmt_announcement_pit import (
    _build_historical_catalog_reconciliation,
    validate_existing_complete_qmt_announcement_batch,
    validate_existing_task_result,
)


@pytest.fixture(autouse=True)
def _component_contract_environment(monkeypatch):
    # These tests isolate trigger proof validation; file/DB component authority
    # is exercised by the component and runtime seal suites.
    import os
    from server.common import component_release
    monkeypatch.setattr(
        component_release, "runtime_contract_build_sha",
        lambda **_kwargs: os.environ.get("PROBIGA_EXPECTED_GIT_SHA", ""),
    )


HASH_A = "a" * 64
HASH_B = "b" * 64


def _engine():
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    ensure_pit_fact_schema(engine)
    return engine


def _catalog(*codes: tuple[str, str]) -> AnnouncementCatalog:
    mapping = dict(codes)
    return AnnouncementCatalog(
        batch_id="catalog-20260825",
        manifest_hash=HASH_A,
        member_set_hash=HASH_B,
        codes=tuple(sorted(mapping)),
        qmt_by_code={key: mapping[key] for key in sorted(mapping)},
    )


def _stock_catalog(
    batch_id: str,
    *members: tuple[str, str],
) -> StockCatalogBatch:
    rows = tuple({
        "stock_code": code,
        "qmt_code": f"{code}.SZ",
        "list_date": list_date,
        "expire_date": None,
        "instrument_batch_id": f"instrument-{batch_id}",
        "instrument_type": "STOCK",
    } for code, list_date in members)
    return StockCatalogBatch(
        batch_id=batch_id,
        captured_at="2026-09-03 13:00:00",
        history_complete_from="1990-01-01",
        member_count=len(rows),
        member_set_hash=canonical_digest(list(rows)),
        manifest_hash=canonical_digest({"batch_id": batch_id}),
        native_sectors=("沪深A股",),
        members=rows,
    )


def test_historical_catalog_reconciliation_explains_post_target_listing():
    authority = _stock_catalog(
        "authority",
        ("000001", "1991-04-03"),
        ("000002", "1991-01-29"),
        ("301688", "2026-09-02"),
    )
    prior = _stock_catalog(
        "prior",
        ("000001", "1991-04-03"),
        ("000002", "1991-01-29"),
        ("301688", "2026-09-01"),
    )

    codes, proof = _build_historical_catalog_reconciliation(
        target_trade_date=date(2026, 9, 1),
        authority_catalog=authority,
        prior_catalog=prior,
        attested_daily_count=1,
        no_trade_codes=["000002"],
    )

    assert codes == ["000001", "000002"]
    assert proof["authority_eligible_count"] == 2
    assert proof["attested_daily_count"] == 1
    assert proof["native_no_trade_codes"] == ["000002"]
    assert proof["excluded_from_prior"] == [{
        "stock_code": "301688",
        "reason": "LISTED_AFTER_TARGET",
        "list_date": "2026-09-02",
        "expire_date": "",
        "authority_instrument_batch_id": "instrument-authority",
    }]
    assert proof["added_to_prior"] == []


def test_historical_catalog_reconciliation_rejects_unexplained_addition():
    authority = _stock_catalog(
        "authority",
        ("000001", "1991-04-03"),
        ("000002", "1991-01-29"),
    )
    prior = _stock_catalog("prior", ("000001", "1991-04-03"))

    with pytest.raises(QMTAnnouncementBlocked) as exc:
        _build_historical_catalog_reconciliation(
            target_trade_date=date(2026, 9, 1),
            authority_catalog=authority,
            prior_catalog=prior,
            attested_daily_count=2,
            no_trade_codes=[],
        )

    assert exc.value.reason_code == (
        "QMT_ANNOUNCEMENT_RECONSTRUCTION_CATALOG_DIFF_UNEXPLAINED"
    )
    assert exc.value.detail == "000002"


def test_historical_catalog_allows_exact_native_traded_bse_listing_with_official_evidence(monkeypatch):
    from server.common import qmt_announcement_pit as core
    from server.common.official_listing_evidence import SCHEMA as LISTING_SCHEMA
    from server.common.qmt_datadir_daily_coverage import canonical_bar
    from tools import sync_qmt_announcement_pit as tool

    target = date(2026, 11, 6)
    current = _stock_catalog("current", ("000001", "1991-04-03"), ("920085", target.isoformat()))
    current.members[-1]["qmt_code"] = "920085.BJ"
    prior = _stock_catalog("prior", ("000001", "1991-04-03"))
    truth = {"schema": "probiga.qmt-daily-market-consumer-truth.v1", "provider": "qmt_datadir",
             "requested_sessions": [target.isoformat()], "catalog_batch_id": current.batch_id,
             "catalog_manifest_hash": current.manifest_hash, "catalog_member_set_hash": current.member_set_hash,
             "attested_row_count": 2, "truth_hash": "e" * 64}
    entity = {"stock_code": "920085", "classification": "TRADED",
              "evidence": canonical_bar({"stock_code": "920085", "trade_date": target, "open": 26,
                                         "close": 27, "high": 30, "low": 25, "volume": 100, "amount": 2700,
                                         "pre_close": "17.79"})}
    entity["row_hash"] = canonical_digest(entity)
    document = ("向不特定合格投资者公开发行股票并在北京证券交易所上市提示性公告\n"
                "本公司股票将于2026年11月6日在北京证券交易所上市。证券代码：920085")
    official = {"schema": LISTING_SCHEMA, "stock_code": "920085", "listing_date": target.isoformat(),
                "source_url": "https://static.cninfo.com.cn/finalpage/2026-11-04/1225658087.PDF",
                "source_text": document, "source_text_sha256": sha256(document.encode()).hexdigest(),
                "official_document_sha256": "a" * 64, "publication_date": "2026-11-04",
                "captured_at": "2026-11-07T03:30:00+08:00"}
    monkeypatch.setattr(tool, "load_qmt_daily_market_truth", lambda *a, **k: SimpleNamespace(
        **{**truth, "requested_sessions": (target.isoformat(),)}, as_dict=lambda: truth))
    monkeypatch.setattr(tool, "load_stock_catalog", lambda *a, **k: current if k.get("batch_id") else prior)
    monkeypatch.setattr(tool, "_load_datadir_reconstruction_scope", lambda *a, **k: ([], [], {"920085": entity}))
    monkeypatch.setattr(tool, "retained_listing_evidence", lambda *a, **k: {})
    calls = []

    def listing(codes, *, target_date):
        assert codes == ["920085"] and target_date == "2026-11-05"
        calls.append(codes)
        return {"920085": official}

    monkeypatch.setattr(tool, "load_official_listing_evidence", listing)
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    decision = datetime(2026, 11, 7, 3, 29)
    catalog, _ = tool._load_historical_reconstruction_authority(engine, target_trade_date=target,
                                                                decision_known_at=decision, existing_batch_only=True)
    assert catalog.codes == ("000001", "920085") and calls == []
    catalog, authority = tool._load_historical_reconstruction_authority(engine, target_trade_date=target,
                                                                        decision_known_at=decision)
    assert calls == [["920085"]]
    assert authority["reconciliation"]["added_to_prior"][0]["native_daily_entity"] == entity
    assert core._reconstruction_authority_matches(authority, target_trade_date=target, catalog=catalog,
                                                  known_at=datetime(2026, 11, 7, 3, 31))
    assert not core._reconstruction_authority_matches(authority, target_trade_date=target, catalog=catalog,
                                                      known_at=decision)


@pytest.mark.parametrize("daily_evidence", [
    "legacy", "datadir", "mismatched_receipt", "late_receipt", "unproven_prelisting", "not_listed", "delisted",
])
def test_historical_authority_loader_emits_v3_without_membership(
    monkeypatch, daily_evidence,
):
    from server.common.qmt_announcement_pit import (
        HistoricalReconstructionContext,
        QMT_ANNOUNCEMENT_RECONSTRUCTION_AUTHORITY_V3_SCHEMA,
        QMT_ANNOUNCEMENT_RECONSTRUCTION_STOCK_SCOPE,
        QMT_ANNOUNCEMENT_SCHEDULER_RECOVERY_ORIGIN,
        _validate_reconstruction_context,
    )
    from server.common.official_historical_daily_evidence import official_daily_delisting_evidence
    from server.common.qmt_daily_market_truth import QmtDailyMarketTruth
    from tools import sync_qmt_announcement_pit as announcement_tool

    target = date(2026, 9, 3)
    members = [("000001", "1991-04-03"), ("000002", "1991-01-29")]
    prelisting_entity = None
    if daily_evidence == "not_listed":
        from server.common.official_listing_evidence import SCHEMA
        from server.common.qmt_datadir_daily_coverage import listing_evidence

        code = "301661"
        members.append((code, target.isoformat()))
        body = "证券代码：301661。首次公开发行股票并在创业板上市之上市公告书。股票将于2026年9月7日在深圳证券交易所上市。"
        proof = {"schema": SCHEMA, "stock_code": code, "source_text": body,
                 "source_url": "https://static.cninfo.com.cn/finalpage/2026-09-03/1225646928.PDF",
                 "source_text_sha256": sha256(body.encode()).hexdigest(), "official_document_sha256": "f" * 64,
                 "listing_date": "2026-09-07", "publication_date": target.isoformat(), "captured_at": "2026-09-03 18:30:00"}
        prelisting_entity = {"stock_code": code, "classification": "NOT_LISTED",
                             "evidence": listing_evidence(proof, code, target.isoformat(), cutoff=datetime(2026, 9, 5, 12))}
        prelisting_entity["row_hash"] = canonical_digest(prelisting_entity)
    delisted_entity = None
    if daily_evidence == "delisted":
        code = "002731"
        members.append((code, "2015-01-22"))
        body = (
            "证券代码：002731。公司股票终止上市暨摘牌公告。"
            "公司股票将于2026年9月3日终止上市并摘牌。摘牌日期：2026年9月3日。"
        )
        disclosure = {
            "source_url": "https://static.cninfo.com.cn/finalpage/2026-09-03/1225646928.PDF",
            "observed_at": "2026-09-05T10:00:00+08:00",
            "announcement_id": "1225646928",
            "announcement_time_ms": int(datetime(2026, 9, 3, 9, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000),
            "source_text": body,
            "source_text_sha256": sha256(body.encode()).hexdigest(),
            "official_document_sha256": "a" * 64,
            "source_row_sha256": "b" * 64,
        }
        delisted_entity = {
            "stock_code": code,
            "classification": "DELISTED",
            "evidence": official_daily_delisting_evidence(
                [disclosure], stock_code=code, day=target.isoformat(), cutoff=datetime(2026, 9, 5, 12),
            ),
        }
        delisted_entity["row_hash"] = canonical_digest(delisted_entity)
    authority_catalog = _stock_catalog("catalog-20260903", *members)
    prior_catalog = _stock_catalog("catalog-prior-20260903", *members)
    truth = QmtDailyMarketTruth(
        run_id="truth-run-20260903",
        run_start_date=target.isoformat(),
        run_end_date=target.isoformat(),
        run_finished_at="2026-09-05 12:00:00",
        decision_known_at="2026-09-05 12:00:00",
        catalog_batch_id=authority_catalog.batch_id,
        catalog_manifest_hash=authority_catalog.manifest_hash,
        catalog_member_set_hash=authority_catalog.member_set_hash,
        calendar_batch_id="calendar-20260903",
        calendar_manifest_hash="c" * 64,
        calendar_session_set_hash="d" * 64,
        attested_row_count=1,
        requested_sessions=(target.isoformat(),),
        truth_hash="e" * 64,
        provider="gj_big_qmt_inner" if daily_evidence == "legacy" else "qmt_datadir",
    )
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    if daily_evidence == "legacy":
        with engine.begin() as connection:
            connection.execute(text(
                "CREATE TABLE qmt_kline_attestation_run ("
                "run_id TEXT,status TEXT,start_date TEXT,end_date TEXT,"
                "tolerance_json TEXT)"
            ))
            connection.execute(text(
                "INSERT INTO qmt_kline_attestation_run "
                "(run_id,status,start_date,end_date,tolerance_json) VALUES "
                "(:run_id,'COMPLETED',:target,:target,'{}')"
            ), {"run_id": truth.run_id, "target": target.isoformat()})
    else:
        def load_manifest(_connection, day, *, decision_known_at, manifest_hash, verify_rows):
            assert day == target.isoformat()
            assert decision_known_at == datetime(2026, 9, 5, 13, 0)
            assert manifest_hash == truth.truth_hash and verify_rows is False
            return {
                "run_id": truth.run_id,
                "manifest_hash": manifest_hash,
                "captured_at": "2026-09-05 12:00:00",
                "entities": [
                    {"stock_code": "000001", "classification": "TRADED"},
                    {"stock_code": "000002", "classification": (
                        "NOT_LISTED" if daily_evidence == "unproven_prelisting" else "NO_TRADE"
                    )},
                    *([prelisting_entity] if prelisting_entity else []),
                    *([delisted_entity] if delisted_entity else []),
                ],
            }

        monkeypatch.setattr(announcement_tool, "load_daily_manifest", load_manifest)
        monkeypatch.setattr(announcement_tool, "load_receipt", lambda *_args, **kwargs: {
            **kwargs,
            "status": "COMPLETE",
            "run_id": truth.run_id,
            "row_count": 1,
            "code_count": 1,
            "started_at": "2026-09-05 12:01:00",
            "finished_at": (
                "2026-09-05 13:00:01" if daily_evidence == "late_receipt"
                else "2026-09-05 12:02:00"
            ),
            "detail": {
                "coverage": 1.0,
                "readback_rows": 1,
                "readback_codes": 1,
                "full_market_manifest_hash": (
                    "f" * 64 if daily_evidence == "mismatched_receipt" else truth.truth_hash
                ),
            },
        })

    monkeypatch.setattr(
        announcement_tool,
        "load_qmt_daily_market_truth",
        lambda *_args, **_kwargs: truth,
    )
    monkeypatch.setattr(
        announcement_tool,
        "load_stock_catalog",
        lambda *_args, **kwargs: (
            authority_catalog if kwargs.get("batch_id") else prior_catalog
        ),
    )
    monkeypatch.setattr(
        announcement_tool,
        "validated_no_row_exception_contract",
        lambda *_args, **_kwargs: {"entities": [{
            "stock_code": "000002",
            "affected_trade_dates": [target.isoformat()],
        }]},
    )

    args = {"target_trade_date": target, "decision_known_at": datetime(2026, 9, 5, 13, 0)}
    if daily_evidence in {"mismatched_receipt", "late_receipt", "unproven_prelisting"}:
        with pytest.raises(QMTAnnouncementBlocked) as exc:
            announcement_tool._load_historical_reconstruction_authority(engine, **args)
        assert exc.value.reason_code == (
            "QMT_ANNOUNCEMENT_RECONSTRUCTION_DAILY_AUTHORITY_DIFFERS"
            if daily_evidence == "unproven_prelisting" else
            "QMT_ANNOUNCEMENT_RECONSTRUCTION_DATADIR_PUBLICATION_DIFFERS"
        )
        return

    catalog, authority = announcement_tool._load_historical_reconstruction_authority(
        engine, **args,
    )

    assert catalog.codes == tuple(code for code, _ in members)
    assert authority["schema"] == (
        QMT_ANNOUNCEMENT_RECONSTRUCTION_AUTHORITY_V3_SCHEMA
    )
    assert authority["stock_scope_authority"] == (
        QMT_ANNOUNCEMENT_RECONSTRUCTION_STOCK_SCOPE
    )
    assert authority["execution_origin"] == (
        QMT_ANNOUNCEMENT_SCHEDULER_RECOVERY_ORIGIN
    )
    assert "membership_snapshot" not in authority
    assert "membership_snapshot_sha256" not in authority
    assert authority["reconciliation"]["native_no_trade_codes"] == ["000002"]
    if prelisting_entity:
        assert authority["reconciliation"]["official_prelisting_entities"] == [prelisting_entity]
        assert prelisting_entity["stock_code"] in catalog.codes
    if delisted_entity:
        assert authority["reconciliation"]["official_delisted_entities"] == [delisted_entity]
        assert catalog.qmt_by_code[delisted_entity["stock_code"]] == "002731.SZ"
    else:
        assert "official_delisted_entities" not in authority["reconciliation"]
    _validate_reconstruction_context(
        HistoricalReconstructionContext(
            target_trade_date=target,
            source_query_cutoff_at=datetime.combine(target, datetime.max.time()),
            reconstruction_started_at=datetime(2026, 9, 5, 13, 0),
            scheduler_run_uid="1" * 32,
            build_sha="2" * 40,
            authority=authority,
        ),
        catalog=catalog,
    )


def test_date_only_source_publication_requires_full_day_cutoff():
    from server.common.qmt_announcement_pit import (
        _source_publication_within_window,
    )

    date_only = {
        "event_date": "2026-09-03",
        "published_at": None,
    }
    assert not _source_publication_within_window(
        date_only,
        window_start=date(2026, 8, 4),
        fact_cutoff_at=datetime(2026, 9, 3, 18, 0),
    )
    assert _source_publication_within_window(
        date_only,
        window_start=date(2026, 8, 4),
        fact_cutoff_at=datetime.combine(date(2026, 9, 3), datetime.max.time()),
    )
    assert not _source_publication_within_window(
        {
            "event_date": "2026-09-03",
            "published_at": "2026-09-02 18:00:00",
        },
        window_start=date(2026, 8, 4),
        fact_cutoff_at=datetime.combine(date(2026, 9, 3), datetime.max.time()),
    )


def _frame(code: str, when: str = "2026-08-25 18:10:00"):
    return pd.DataFrame(
        [{
            "time": when,
            "title": f"{code}公告",
            "announcement_id": f"A-{code}",
            "stock_code": code,
        }]
    )


class _Clock:
    def __init__(self, *values: datetime):
        self.values = list(values)
        self.last = values[-1]

    def __call__(self):
        if self.values:
            self.last = self.values.pop(0)
        return self.last


class _XtData:
    def __init__(self, frames, *, missing=(), fail_download=False):
        self.frames = dict(frames)
        self.missing = set(missing)
        self.fail_download = fail_download
        self.downloads = []
        self.reads = []
        self.connected_ports = []

    def connect(self, *, port, remember_if_success):
        assert remember_if_success is False
        self.connected_ports.append(port)
        return None

    def download_history_data(self, code, **kwargs):
        self.downloads.append((code, kwargs))
        if self.fail_download:
            raise PermissionError("VIP announcement unavailable")

    def get_market_data_ex(self, **kwargs):
        self.reads.append(kwargs)
        return {
            code: self.frames[code]
            for code in kwargs["stock_list"]
            if code not in self.missing
        }


def _patch_catalog(monkeypatch, catalog):
    monkeypatch.setattr(
        "server.common.qmt_announcement_pit._load_catalog",
        lambda _engine, _cutoff: catalog,
    )


def test_missing_pit_schema_blocks_before_any_provider_io(tmp_path):
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    adapter = _XtData({})

    with pytest.raises(QMTAnnouncementBlocked) as exc:
        synchronize_qmt_announcements(
            engine,
            xtdata=adapter,
            checkpoint_root=tmp_path,
            now_fn=lambda: datetime(2026, 8, 25, 18, 20),
        )

    assert exc.value.reason_code == "QMT_ANNOUNCEMENT_PIT_SCHEMA_NOT_PREPARED"
    assert adapter.connected_ports == []
    assert adapter.downloads == []
    assert adapter.reads == []


def _runtime_hidden_trigger_health():
    from server.engine.strategy_governance import (
        PRIVILEGED_PIT_FACT_SCHEMA_CONTRACT_HASH,
    )
    from server.common.pit_facts import PIT_FACT_TRIGGER_STATEMENTS

    return {
        "schema": "probiga.pit-fact-schema-health.v1",
        "status": "NOT_READY",
        "valid": False,
        "table_count": 3,
        "trigger_count": 0,
        "missing_tables": [],
        "missing_columns": {},
        "missing_triggers": sorted(PIT_FACT_TRIGGER_STATEMENTS),
        "contract_hash": PRIVILEGED_PIT_FACT_SCHEMA_CONTRACT_HASH,
    }


def _runtime_trigger_seal(build_sha: str):
    from server.engine.strategy_governance import (
        PRIVILEGED_FULL_TRIGGER_NAMESET_HASH,
        PRIVILEGED_MANAGED_TRIGGER_NAMESET_HASH,
        PRIVILEGED_MANAGED_TRIGGER_SOURCE_CONTRACT_HASH,
        PRIVILEGED_PIT_FACT_SCHEMA_CONTRACT_HASH,
        PRIVILEGED_SUPPORTING_TRIGGER_NAMESET_HASH,
        PRIVILEGED_SUPPORTING_TRIGGER_SOURCE_CONTRACT_HASH,
        PRIVILEGED_V2_TRIGGER_SOURCE_CONTRACT_HASH,
        privileged_trigger_inventory_seal_identity,
    )

    inventory = privileged_trigger_inventory_seal_identity(
        build_sha,
        server_uuid="11111111-2222-4333-8444-555555555555",
        database_name="probiga",
    )

    return {
        "schema": "probiga.privileged-trigger-migration-seal.v1",
        "authority": "PRIVILEGED_CUTOVER_TABLE_METADATA_SEAL",
        "attested_build_sha": build_sha,
        "trigger_inventory_seal_schema": inventory["schema"],
        "trigger_inventory_seal_database": inventory["database_name"],
        "trigger_inventory_seal_table": inventory["seal_table"],
        "trigger_inventory_server_uuid": inventory["server_uuid"],
        "trigger_inventory_contract_hash": inventory["contract_hash"],
        "trigger_inventory_table_comment": inventory["table_comment"],
        "trigger_inventory_candidate_build_sha": build_sha,
        "trigger_inventory_rollback_build_sha": "",
        "trigger_inventory_entry_count": 1,
        "live_trigger_metadata_checked": False,
        "supporting_trigger_count": 82,
        "managed_trigger_count": 102,
        "managed_trigger_source_contract_hash": (
            PRIVILEGED_MANAGED_TRIGGER_SOURCE_CONTRACT_HASH
        ),
        "managed_trigger_nameset_hash": (
            PRIVILEGED_MANAGED_TRIGGER_NAMESET_HASH
        ),
        "v2_trigger_source_contract_hash": (
            PRIVILEGED_V2_TRIGGER_SOURCE_CONTRACT_HASH
        ),
        "v2_trigger_count": 41,
        "optional_v4_trigger_count": 32,
        "full_trigger_count": 175,
        "supporting_trigger_source_contract_hash": (
            PRIVILEGED_SUPPORTING_TRIGGER_SOURCE_CONTRACT_HASH
        ),
        "supporting_trigger_nameset_hash": (
            PRIVILEGED_SUPPORTING_TRIGGER_NAMESET_HASH
        ),
        "full_trigger_nameset_hash": PRIVILEGED_FULL_TRIGGER_NAMESET_HASH,
        "pit_fact_table_count": 3,
        "pit_fact_trigger_count": 6,
        "pit_fact_schema_contract_hash": (
            PRIVILEGED_PIT_FACT_SCHEMA_CONTRACT_HASH
        ),
        "permission_audit_status": "SKIPPED_BY_USER_AUTHORIZATION",
        "permission_audit_verified": False,
        "runtime_least_privilege_verified": False,
        "runtime_trigger_metadata_visible": None,
        "runtime_trigger_ddl_authority": None,
        "runtime_database_identity": "probiga_runtime@127.0.0.1",
        "runtime_current_user": "probiga_runtime@127.0.0.1",
        "runtime_session_user": "probiga_runtime@127.0.0.1",
        "runtime_tls_verified": True,
        "runtime_grant_count": None,
        "grant_contract_hash": "",
        "routine_inventory_audit_status": "SKIPPED_BY_USER_AUTHORIZATION",
        "runtime_self_definer_routine_count": None,
        "migrator_self_definer_routine_count": None,
        "runtime_definer_routine_count": None,
        "runtime_definer_routine_inventory_verified": False,
        "runtime_definer_routine_inventory_complete": False,
        "runtime_definer_routine_inventory_authority": "",
        "runtime_definer_routine_inventory_schemas": [],
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }


def test_production_runtime_accepts_exact_privileged_pit_trigger_seal(
    monkeypatch,
):
    engine = _engine()
    build_sha = "a" * 40
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setenv("PROBIGA_EXPECTED_GIT_SHA", build_sha)
    monkeypatch.setenv("PROBIGA_BUILD_COMMIT_SHA", build_sha)
    monkeypatch.setattr(
        "server.common.pit_facts.pit_fact_schema_health",
        lambda _engine: _runtime_hidden_trigger_health(),
    )
    monkeypatch.setattr(
        "server.engine.strategy_governance."
        "validate_privileged_trigger_migration_seal",
        lambda _connection: _runtime_trigger_seal(build_sha),
    )

    _assert_pit_fact_schema_prepared(engine)
    engine.dispose()


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("attested_build_sha", "b" * 40),
        ("supporting_trigger_count", 80),
        ("managed_trigger_count", 100),
        ("managed_trigger_source_contract_hash", "c" * 64),
        ("managed_trigger_nameset_hash", "c" * 64),
        ("v2_trigger_source_contract_hash", "c" * 64),
        ("full_trigger_count", 173),
        ("supporting_trigger_source_contract_hash", "c" * 64),
        ("supporting_trigger_nameset_hash", "c" * 64),
        ("full_trigger_nameset_hash", "c" * 64),
        ("pit_fact_trigger_count", 5),
        ("pit_fact_schema_contract_hash", "c" * 64),
        ("permission_audit_status", "VERIFIED"),
        ("permission_audit_verified", True),
        ("runtime_least_privilege_verified", True),
        ("runtime_trigger_metadata_visible", False),
        ("runtime_trigger_ddl_authority", False),
        ("runtime_current_user", "other@%"),
        ("runtime_session_user", "other@%"),
        ("runtime_tls_verified", False),
        ("runtime_grant_count", 4),
        ("grant_contract_hash", "c" * 64),
        ("routine_inventory_audit_status", "VERIFIED"),
        ("runtime_self_definer_routine_count", 0),
        ("migrator_self_definer_routine_count", 0),
        ("runtime_definer_routine_count", 0),
        ("runtime_definer_routine_inventory_verified", True),
        ("trigger_inventory_server_uuid", "bad-server"),
        ("trigger_inventory_table_comment", "old-build"),
        ("automatic_real_order_submission", True),
        ("real_order_authority", True),
    ),
)
def test_production_runtime_rejects_drifted_pit_trigger_seal(
    monkeypatch,
    field,
    value,
):
    engine = _engine()
    build_sha = "a" * 40
    seal = _runtime_trigger_seal(build_sha)
    seal[field] = value
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setenv("PROBIGA_EXPECTED_GIT_SHA", build_sha)
    monkeypatch.setenv("PROBIGA_BUILD_COMMIT_SHA", build_sha)
    monkeypatch.setattr(
        "server.common.pit_facts.pit_fact_schema_health",
        lambda _engine: _runtime_hidden_trigger_health(),
    )
    monkeypatch.setattr(
        "server.engine.strategy_governance."
        "validate_privileged_trigger_migration_seal",
        lambda _connection: seal,
    )

    with pytest.raises(QMTAnnouncementBlocked) as exc:
        _assert_pit_fact_schema_prepared(engine)

    assert exc.value.reason_code == "QMT_ANNOUNCEMENT_PIT_SCHEMA_NOT_PREPARED"
    engine.dispose()


def test_production_runtime_rejects_partial_pit_trigger_visibility(monkeypatch):
    engine = _engine()
    health = _runtime_hidden_trigger_health()
    health["trigger_count"] = 1
    health["missing_triggers"] = health["missing_triggers"][1:]
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setattr(
        "server.common.pit_facts.pit_fact_schema_health",
        lambda _engine: health,
    )
    monkeypatch.setattr(
        "server.engine.strategy_governance."
        "validate_privileged_trigger_migration_seal",
        lambda _connection: (_ for _ in ()).throw(
            AssertionError("partial metadata may not use the seal")
        ),
    )

    with pytest.raises(QMTAnnouncementBlocked):
        _assert_pit_fact_schema_prepared(engine)
    engine.dispose()


def test_production_runtime_accepts_exact_visible_triggers_with_seal(
    monkeypatch,
):
    engine = _engine()
    build_sha = "a" * 40
    health = _runtime_hidden_trigger_health()
    health.update({
        "status": "HEALTHY",
        "valid": True,
        "trigger_count": 6,
        "missing_triggers": [],
    })
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setenv("PROBIGA_EXPECTED_GIT_SHA", build_sha)
    monkeypatch.setenv("PROBIGA_BUILD_COMMIT_SHA", build_sha)
    monkeypatch.setattr(
        "server.common.pit_facts.pit_fact_schema_health",
        lambda _engine: health,
    )
    monkeypatch.setattr(
        "server.engine.strategy_governance."
        "validate_privileged_trigger_migration_seal",
        lambda _connection: _runtime_trigger_seal(build_sha),
    )

    _assert_pit_fact_schema_prepared(engine)
    engine.dispose()


def test_production_runtime_rejects_missing_privileged_pit_trigger_seal(
    monkeypatch,
):
    engine = _engine()
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setattr(
        "server.common.pit_facts.pit_fact_schema_health",
        lambda _engine: _runtime_hidden_trigger_health(),
    )
    monkeypatch.setattr(
        "server.engine.strategy_governance."
        "validate_privileged_trigger_migration_seal",
        lambda _connection: (_ for _ in ()).throw(RuntimeError("missing")),
    )

    with pytest.raises(QMTAnnouncementBlocked):
        _assert_pit_fact_schema_prepared(engine)
    engine.dispose()


def test_production_runtime_rejects_pit_health_change_during_seal_check(
    monkeypatch,
):
    engine = _engine()
    build_sha = "a" * 40
    health = _runtime_hidden_trigger_health()
    changed = {**health, "table_count": 2}
    observed = iter((health, changed))
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setenv("PROBIGA_EXPECTED_GIT_SHA", build_sha)
    monkeypatch.setenv("PROBIGA_BUILD_COMMIT_SHA", build_sha)
    monkeypatch.setattr(
        "server.common.pit_facts.pit_fact_schema_health",
        lambda _connection: next(observed),
    )
    monkeypatch.setattr(
        "server.engine.strategy_governance."
        "validate_privileged_trigger_migration_seal",
        lambda _connection: _runtime_trigger_seal(build_sha),
    )

    with pytest.raises(QMTAnnouncementBlocked):
        _assert_pit_fact_schema_prepared(engine)
    engine.dispose()


def test_publication_parser_requires_real_time_and_rejects_date_only():
    assert parse_qmt_publication_time("20260825181030") == datetime(
        2026, 8, 25, 18, 10, 30
    )
    assert parse_qmt_publication_time(1787652630000).tzinfo is None
    with pytest.raises(ValueError, match="exact timestamp"):
        parse_qmt_publication_time("2026-08-25")
    with pytest.raises(ValueError, match="near-midnight date marker"):
        parse_qmt_publication_time("2026-08-25 00:00:00")
    with pytest.raises(ValueError, match="near-midnight date marker"):
        # Official documentation sample.  It decodes to 00:00:15.674 in
        # Shanghai and is a daily marker, not proven publication time.
        parse_qmt_publication_time(1720195215674)


def test_official_chinese_announcement_columns_and_numpy_epoch_are_supported():
    published = datetime(
        2026, 8, 25, 18, 10, 30, tzinfo=ZoneInfo("Asia/Shanghai")
    )
    epoch_ms = int(published.timestamp() * 1000)
    frame = pd.DataFrame(
        [{
            "time": epoch_ms,
            "证券": "600050.SH",
            "主题": "中国联通董事会决议公告",
            "摘要": "",
            "格式": "TXT",
            "内容": "https://static.sse.com.cn/example.txt",
            "级别": 0,
            "类型 0-其他 1-财报类": 0,
        }]
    )
    events = parse_qmt_announcement_frame(
        stock_code="600050",
        qmt_code="600050.SH",
        frame=frame,
        fact_cutoff_at=datetime(2026, 8, 25, 18, 20),
        window_start=datetime(2026, 8, 1).date(),
    )
    assert len(events) == 1
    assert events[0]["title"] == "中国联通董事会决议公告"
    assert events[0]["published_at"] == "2026-08-25T18:10:30.000000"
    assert events[0]["source_fields"]["主题"] == "中国联通董事会决议公告"


def _native_daily_bar_frame():
    # Exact column/index shape captured from the production full-QMT
    # announcement request on 2026-09-10; quote values are synthetic.
    return pd.DataFrame([{
        "time": 1787587200000,
        "stime": "20260825",
        "open": 10.0,
        "high": 10.5,
        "low": 9.5,
        "close": 10.1,
        "volume": 100,
        "amount": 100000.0,
        "settelementPrice": 0.0,
        "openInterest": 15,
        "preClose": 10.0,
        "suspendFlag": 0,
    }], index=pd.Index(["20260825"], name="stime"))


def test_qmt_daily_bars_returned_for_announcement_are_api_unavailability(
    monkeypatch, tmp_path,
):
    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"), ("000002", "000002.SZ"))
    _patch_catalog(monkeypatch, catalog)
    result = synchronize_qmt_announcements(
        engine,
        xtdata=_XtData({
            "000001.SZ": _frame("000001"),
            "000002.SZ": _native_daily_bar_frame(),
        }),
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 25, 18, 20),
            datetime(2026, 8, 25, 18, 21),
        ),
    )

    assert result["status"] == "DATA_BLOCKED"
    assert result["reason_code"] == "QMT_ANNOUNCEMENT_API_UNAVAILABLE"
    assert result["detail"] == (
        "000002.SZ:announcement_period_returned_native_daily_bars"
    )
    assert result["fact_cutoff_at"] == "2026-08-25T18:20:00.000000"
    with engine.connect() as connection:
        assert connection.execute(
            text(f"SELECT COUNT(*) FROM {SOURCE_COVERAGE_TABLE}")
        ).scalar_one() == 0
        assert connection.execute(
            text(f"SELECT COUNT(*) FROM {EVENT_REVISION_TABLE}")
        ).scalar_one() == 0
    engine.dispose()


@pytest.mark.parametrize("alteration", ["missing_bar_field", "announcement_title"])
def test_only_exact_native_daily_bar_schema_authorizes_api_unavailability(
    alteration,
):
    frame = _native_daily_bar_frame()
    if alteration == "missing_bar_field":
        frame = frame.drop(columns=["suspendFlag"])
    else:
        frame["title"] = "公告日期标记仍不可作为精确发布时间"

    with pytest.raises(ValueError, match="near-midnight date marker"):
        parse_qmt_announcement_frame(
            stock_code="000001",
            qmt_code="000001.SZ",
            frame=frame,
            fact_cutoff_at=datetime(2026, 8, 25, 18, 20),
            window_start=date(2026, 8, 1),
        )


def test_empty_native_daily_bar_frame_does_not_prove_api_unavailability():
    assert parse_qmt_announcement_frame(
        stock_code="000001",
        qmt_code="000001.SZ",
        frame=_native_daily_bar_frame().iloc[:0],
        fact_cutoff_at=datetime(2026, 8, 25, 18, 20),
        window_start=date(2026, 8, 1),
    ) == []


def test_future_qmt_publication_blocks_instead_of_being_silently_dropped():
    with pytest.raises(QMTAnnouncementBlocked) as exc:
        parse_qmt_announcement_frame(
            stock_code="000001",
            qmt_code="000001.SZ",
            frame=_frame("000001", "2026-08-25 18:20:01"),
            fact_cutoff_at=datetime(2026, 8, 25, 18, 20),
            window_start=datetime(2026, 8, 1).date(),
        )
    assert exc.value.reason_code == "QMT_ANNOUNCEMENT_FUTURE_PUBLICATION"


def test_official_near_midnight_marker_blocks_batch_and_publishes_nothing(
    monkeypatch, tmp_path
):
    engine = _engine()
    catalog = _catalog(("600050", "600050.SH"))
    _patch_catalog(monkeypatch, catalog)
    frame = pd.DataFrame(
        [{
            "time": 1720195215674,
            "证券": "600050.SH",
            "主题": "官方样例中的日期标记不得伪装成精确发布时间",
            "格式": "TXT",
            "内容": "https://static.sse.com.cn/example.txt",
        }]
    )
    result = synchronize_qmt_announcements(
        engine,
        xtdata=_XtData({"600050.SH": frame}),
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 25, 18, 20),
            datetime(2026, 8, 25, 18, 21),
        ),
    )
    assert result["status"] == "DATA_BLOCKED"
    assert result["reason_code"] == "QMT_ANNOUNCEMENT_ROW_INVALID"
    with engine.connect() as connection:
        assert connection.execute(
            text(f"SELECT COUNT(*) FROM {SOURCE_COVERAGE_TABLE}")
        ).scalar_one() == 0
        assert connection.execute(
            text(f"SELECT COUNT(*) FROM {EVENT_REVISION_TABLE}")
        ).scalar_one() == 0


def test_full_catalog_batch_writes_events_and_authoritative_empty_for_beijing(
    monkeypatch, tmp_path: Path
):
    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"), ("430001", "430001.BJ"))
    _patch_catalog(monkeypatch, catalog)
    xtdata = _XtData(
        {
            "000001.SZ": _frame("000001"),
            "430001.BJ": pd.DataFrame(
                columns=["time", "title", "announcement_id", "stock_code"]
            ),
        }
    )
    result = synchronize_qmt_announcements(
        engine,
        xtdata=xtdata,
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 25, 18, 20),
            datetime(2026, 8, 25, 18, 25),
        ),
        batch_size=2,
    )
    assert result["status"] == "COMPLETE"
    assert result["stock_count"] == result["coverage_count"] == 2
    assert result["event_count"] == 1
    assert result["empty_stock_count"] == 1
    with engine.connect() as connection:
        assert connection.execute(
            text(f"SELECT COUNT(*) FROM {EVENT_REVISION_TABLE}")
        ).scalar_one() == 1
        rows = connection.execute(
            text(
                f"SELECT stock_code, result_count, source, batch_id "
                f"FROM {SOURCE_COVERAGE_TABLE} ORDER BY stock_code"
            )
        ).mappings().all()
    assert [row["stock_code"] for row in rows] == ["000001", "430001"]
    assert [row["result_count"] for row in rows] == [1, 0]
    assert {row["source"] for row in rows} == {QMT_ANNOUNCEMENT_SOURCE}
    assert len({row["batch_id"] for row in rows}) == 1

    second = synchronize_qmt_announcements(
        engine,
        xtdata=xtdata,
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 25, 18, 30),
            datetime(2026, 8, 25, 18, 35),
        ),
        batch_size=2,
    )
    assert second["status"] == "COMPLETE"
    replay = load_event_facts(
        engine,
        codes=["430001"],
        decision_at="2026-08-25 18:35:00",
        fact_cutoff_at="2026-08-25 18:30:00",
        start_date="2026-08-01",
        end_date="2026-08-25",
    )
    assert replay.status_for("430001") == "AVAILABLE"
    assert replay.facts["430001"] == []


def test_next_daily_batch_reuses_validated_baseline_and_queries_short_overlap(
    tmp_path: Path
):
    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"), ("430001", "430001.BJ"))
    _install_catalog(engine, catalog)
    xtdata = _XtData({
        "000001.SZ": pd.concat([
            _frame("000001", "2026-07-26 10:00:00").assign(announcement_id="A-expired"),
            _frame("000001", "2026-07-30 10:00:00"),
            _frame("000001", "2026-08-23 10:00:00").assign(announcement_id="A-overlap"),
        ], ignore_index=True),
        "430001.BJ": pd.DataFrame(),
    })
    first = synchronize_qmt_announcements(
        engine,
        xtdata=xtdata,
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 25, 18, 20),
            datetime(2026, 8, 25, 18, 25),
        ),
        batch_size=2,
    )
    assert first["status"] == "COMPLETE", first
    assert first["event_count"] == 3

    prior_payload_batch_sizes = []
    unbounded_baseline_queries = []

    def reject_second_parent_read(_connection, _cursor, statement, parameters, _context, _executemany):
        normalized = " ".join(statement.lower().split())
        if normalized.startswith("select stock_code, payload_json from st_pit_source_coverage"):
            unbounded_baseline_queries.append(statement)
            raise OperationalError(statement, parameters, TimeoutError("unbounded parent reply"))
        if (normalized.startswith("select * from st_pit_source_coverage")
                and "coverage_id in (" in normalized and first["batch_id"] in parameters):
            prior_payload_batch_sizes.append(len(parameters) - 2)

    event.listen(engine, "before_cursor_execute", reject_second_parent_read)
    xtdata.frames["000001.SZ"] = pd.DataFrame([{
        "time": "2026-08-26 17:50:00",
        "title": "000001新公告",
        "announcement_id": "A-000001-NEW",
        "stock_code": "000001",
    }])
    xtdata.reads.clear()
    second = synchronize_qmt_announcements(
        engine,
        xtdata=xtdata,
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 26, 18, 20),
            datetime(2026, 8, 26, 18, 25),
        ),
        batch_size=2,
    )

    assert second["status"] == "COMPLETE", second
    assert not unbounded_baseline_queries, "the validator already read these parent payloads"
    assert second["parent_batch_id"] == first["batch_id"]
    assert second["parent_batch_root_hash"] == first["batch_root_hash"]
    assert prior_payload_batch_sizes == [1, 2]  # First-member probe, then one bounded member read.
    assert second["capture_window_start"] == "2026-08-23"
    assert xtdata.reads[0]["start_time"] == "20260823000000"
    assert second["event_count"] == 1  # v2 DELTA_ONLY persists only the new delta event.
    proof = validate_complete_qmt_announcement_batch(
        engine,
        codes=["000001"],
        decision_at="2026-08-26 18:25:00",
        fact_cutoff_at="2026-08-26 18:20:00",
        window_start="2026-07-27",
        window_end="2026-08-26",
    )
    assert proof["incremental_chain_root_hash"] == second[
        "incremental_chain_root_hash"
    ]


@pytest.mark.parametrize("late_at_write", [False, True])
def test_premarket_announcement_uses_exact_signed_parent_and_cutoff(
    monkeypatch, tmp_path, late_at_write,
):
    from server.common import qmt_announcement_pit as core

    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"))
    _install_catalog(engine, catalog)
    original = _XtData({"000001.SZ": _frame("000001", "2026-08-21 10:00:00")})
    parent = synchronize_qmt_announcements(
        engine, xtdata=original, checkpoint_root=tmp_path,
        now_fn=_Clock(datetime(2026, 8, 25, 18, 20), datetime(2026, 8, 25, 18, 25)),
    )
    assert parent["status"] == "COMPLETE"
    signed_parent = {key: parent[key] for key in (
        "batch_id", "batch_root_hash", "source", "fallback_reason", "received_at",
        "window_start", "window_end", "fact_cutoff_at",
    )}

    # A later complete result from the same source is not the signed parent.
    other = synchronize_qmt_announcements(
        engine, xtdata=_XtData({"000001.SZ": pd.DataFrame()}), checkpoint_root=tmp_path,
        now_fn=_Clock(datetime(2026, 8, 25, 21, 20), datetime(2026, 8, 25, 21, 25)),
    )
    assert other["status"] == "COMPLETE" and other["batch_id"] != parent["batch_id"]

    def reject_ordinary_resume(*_args, **_kwargs):
        pytest.fail("exact premarket must not select a checkpoint from another capture cutoff")

    monkeypatch.setattr(core, "_find_resumable_checkpoint", reject_ordinary_resume)
    xtdata = _XtData({"000001.SZ": _frame(
        "000001", "2026-08-26 06:59:59",
    ).assign(announcement_id="A-premarket")})
    cutoff = datetime(2026, 8, 26, 7)
    deadline = datetime(2026, 8, 26, 8, 30)
    clock = _Clock(datetime(2026, 8, 26, 7, 5))
    options = {
        "xtdata": xtdata, "checkpoint_root": tmp_path, "now_fn": clock,
        "coverage_target_date": "2026-08-25", "capture_fact_cutoff_at": cutoff,
        "require_exact_capture_cutoff": True, "completion_deadline_at": deadline,
    }
    with pytest.raises(QMTAnnouncementBlocked, match="PREMARKET_SIGNED_PARENT_UNAVAILABLE"):
        synchronize_qmt_announcements(
            engine, required_incremental_parent={**signed_parent, "batch_root_hash": "f" * 64}, **options,
        )
    assert not xtdata.connected_ports and not xtdata.reads

    def cross_deadline_during_coverage(_connection, _cursor, statement, _params, _context, _many):
        if statement.lstrip().upper().startswith("INSERT INTO ST_PIT_SOURCE_COVERAGE"):
            clock.last = deadline + timedelta(seconds=1)

    if late_at_write:
        event.listen(engine, "before_cursor_execute", cross_deadline_during_coverage)
    result = synchronize_qmt_announcements(engine, required_incremental_parent=signed_parent, **options)
    assert result["coverage_target_date"] == "2026-08-25"
    assert result["window_end"] == "2026-08-26"
    assert result["fact_cutoff_at"] == "2026-08-26T07:00:00.000000"
    assert result["parent_batch_id"] == parent["batch_id"]
    assert result["parent_batch_root_hash"] == parent["batch_root_hash"]
    assert xtdata.reads[0]["start_time"] == "20260822000000"
    assert xtdata.reads[0]["end_time"] == "20260826070000"
    with engine.connect() as connection:
        persisted = connection.execute(text("SELECT COUNT(*) FROM st_pit_source_coverage WHERE batch_id=:batch"),
            {"batch": result["batch_id"]}).scalar_one()
        persisted_events = connection.execute(text("SELECT COUNT(*) FROM st_pit_event_revision WHERE batch_id=:batch"),
            {"batch": result["batch_id"]}).scalar_one()
    if late_at_write:
        assert result["status"] == "DATA_BLOCKED"
        assert result["reason_code"] == "QMT_ANNOUNCEMENT_PREMARKET_PUBLISH_DEADLINE"
        assert persisted == persisted_events == 0
    else:
        assert result["status"] == "COMPLETE"
        assert result["publish_completed_at"] == "2026-08-26T07:05:00.000000"
        assert result["event_count"] == 1  # v2 DELTA_ONLY persists only the new premarket event.
        assert persisted == 1 and persisted_events == 1  # The prefix revision is reused from its parent.
        facts = load_event_facts(
            engine, codes=["000001"], decision_at=datetime(2026, 8, 26, 7, 5),
            fact_cutoff_at=cutoff, start_date="2026-07-26", end_date="2026-08-26",
            require_qmt_complete_batch=True,
        )
        assert {item["event_key"] for item in facts.facts["000001"]} == {"qmt:A-000001", "qmt:A-premarket"}
    engine.dispose()


def test_weekend_capture_covers_full_friday_window_through_real_saturday_cutoff(
    monkeypatch, tmp_path,
):
    engine = _engine()
    _install_catalog(
        engine,
        _catalog(("000001", "000001.SZ"), ("430001", "430001.BJ")),
        captured_at="2026-08-29 18:00:00",
    )
    _install_authoritative_calendar(
        engine, target_date="2026-08-28", start_date="2026-07-29"
    )
    xtdata = _XtData({
        "000001.SZ": _frame("000001", "2026-08-29 17:50:00"),
        "430001.BJ": pd.DataFrame(
            columns=["time", "title", "announcement_id", "stock_code"]
        ),
    })

    result = synchronize_qmt_announcements(
        engine,
        xtdata=xtdata,
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 29, 18, 20),
            datetime(2026, 8, 29, 18, 25),
        ),
        batch_size=2,
        resume=False,
        coverage_target_date="2026-08-28",
    )

    assert result["status"] == "COMPLETE"
    assert result["window_start"] == "2026-07-29"
    assert result["window_end"] == "2026-08-29"
    assert xtdata.reads[0]["start_time"] == "20260729000000"
    assert xtdata.reads[0]["end_time"] == "20260829182000"
    proof = validate_existing_complete_qmt_announcement_batch(
        engine,
        window_days=30,
        now=datetime(2026, 8, 29, 18, 30),
        expected_trade_date="2026-08-28",
    )
    assert proof["trade_date"] == "2026-08-28"
    assert proof["window_start"] == "2026-07-29"
    assert proof["window_end"] == "2026-08-29"


def test_missing_one_catalog_stock_publishes_nothing(monkeypatch, tmp_path):
    monkeypatch.delenv("QMT_PORT", raising=False)
    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"), ("600000", "600000.SH"))
    _patch_catalog(monkeypatch, catalog)
    xtdata = _XtData(
        {"000001.SZ": _frame("000001"), "600000.SH": _frame("600000")},
        missing={"600000.SH"},
    )
    result = synchronize_qmt_announcements(
        engine,
        xtdata=xtdata,
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 25, 18, 20),
            datetime(2026, 8, 25, 18, 21),
        ),
        batch_size=2,
    )
    assert result["status"] == "DATA_BLOCKED"
    assert result["reason_code"] == "QMT_ANNOUNCEMENT_RESPONSE_MISSING_STOCK"
    assert xtdata.connected_ports == [58610]
    with engine.connect() as connection:
        assert connection.execute(
            text(f"SELECT COUNT(*) FROM {SOURCE_COVERAGE_TABLE}")
        ).scalar_one() == 0
        assert connection.execute(
            text(f"SELECT COUNT(*) FROM {EVENT_REVISION_TABLE}")
        ).scalar_one() == 0


@pytest.mark.parametrize("retry_hour", [18, 23])
def test_restart_resumes_only_same_t_checkpoint_and_skips_completed_codes(
    monkeypatch, tmp_path, retry_hour
):
    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"), ("600000", "600000.SH"))
    _patch_catalog(monkeypatch, catalog)
    xtdata = _XtData(
        {"000001.SZ": _frame("000001"), "600000.SH": _frame("600000")},
        missing={"600000.SH"},
    )
    first = synchronize_qmt_announcements(
        engine,
        xtdata=xtdata,
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 25, 18, 20),
            datetime(2026, 8, 25, 18, 21),
        ),
        batch_size=1,
    )
    assert first["status"] == "DATA_BLOCKED"
    assert [item[0] for item in xtdata.downloads] == [
        "000001.SZ", "600000.SH"
    ]

    xtdata.missing.clear()
    xtdata.downloads.clear()
    second = synchronize_qmt_announcements(
        engine,
        xtdata=xtdata,
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 25, retry_hour, 22),
            datetime(2026, 8, 25, retry_hour, 25),
        ),
        batch_size=1,
    )
    assert second["status"] == "COMPLETE"
    assert second["fact_cutoff_at"] == "2026-08-25T18:20:00.000000"
    assert [item[0] for item in xtdata.downloads] == ["600000.SH"]


def test_retry_after_complete_marker_failure_reuses_frozen_e_and_is_idempotent(
    monkeypatch, tmp_path
):
    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"), ("600000", "600000.SH"))
    _patch_catalog(monkeypatch, catalog)
    xtdata = _XtData(
        {"000001.SZ": _frame("000001"), "600000.SH": _frame("600000")}
    )
    original = AnnouncementCheckpoint.mark_complete
    attempts = 0

    def flaky_marker(self, *, batch_root_hash, received_at):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OSError("checkpoint volume unavailable")
        return original(
            self,
            batch_root_hash=batch_root_hash,
            received_at=received_at,
        )

    monkeypatch.setattr(AnnouncementCheckpoint, "mark_complete", flaky_marker)
    first = synchronize_qmt_announcements(
        engine,
        xtdata=xtdata,
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 25, 18, 20),
            datetime(2026, 8, 25, 18, 25),
        ),
        batch_size=2,
    )
    assert first["status"] == "COMPLETE"
    xtdata.downloads.clear()

    second = synchronize_qmt_announcements(
        engine,
        xtdata=xtdata,
        checkpoint_root=tmp_path,
        now_fn=_Clock(datetime(2026, 8, 25, 18, 26)),
        batch_size=2,
    )
    assert second["status"] == "COMPLETE"
    assert second["fact_cutoff_at"] == first["fact_cutoff_at"]
    assert second["received_at"] == first["received_at"]
    assert second["batch_root_hash"] == first["batch_root_hash"]
    assert xtdata.downloads == []
    with engine.connect() as connection:
        assert connection.execute(
            text(f"SELECT COUNT(*) FROM {SOURCE_COVERAGE_TABLE}")
        ).scalar_one() == 2
        assert connection.execute(
            text(f"SELECT COUNT(*) FROM {EVENT_REVISION_TABLE}")
        ).scalar_one() == 2


def test_unstructured_qmt_runtime_error_cannot_authorize_fallback(
    monkeypatch, tmp_path
):
    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"))
    _patch_catalog(monkeypatch, catalog)
    result = synchronize_qmt_announcements(
        engine,
        xtdata=_XtData({"000001.SZ": _frame("000001")}, fail_download=True),
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 25, 18, 20),
            datetime(2026, 8, 25, 18, 20, 1),
        ),
    )
    assert result["status"] == "DATA_BLOCKED"
    assert result["reason_code"] == "QMT_ANNOUNCEMENT_CAPTURE_RUNTIME_FAILED"
    assert result["coverage_count"] == 0


@pytest.mark.parametrize("operation", ["connect", "download_history_data", "get_market_data_ex"])
def test_qmt_transport_timeout_is_fallback_eligible_without_partial_publication(
    monkeypatch, tmp_path, operation,
):
    from server.common.qmt_announcement_pit import ANNOUNCEMENT_FALLBACK_REASON_CODES

    engine = _engine()
    _patch_catalog(monkeypatch, _catalog(("000001", "000001.SZ")))
    adapter = _XtData({"000001.SZ": _frame("000001")})
    calls = []

    def timed_out(*args, **kwargs):
        calls.append(kwargs)
        raise TimeoutError("provider transport timed out")

    monkeypatch.setattr(adapter, operation, timed_out)
    monkeypatch.setattr(
        "integrations.qmt.runtime.qmt_connection_port_candidates",
        lambda *_args: [58610, 58670],
    )
    result = synchronize_qmt_announcements(
        engine, xtdata=adapter, checkpoint_root=tmp_path,
        now_fn=_Clock(datetime(2026, 8, 25, 18, 20), datetime(2026, 8, 25, 18, 21)),
    )

    assert result["reason_code"] == "QMT_ANNOUNCEMENT_PROVIDER_TIMEOUT"
    assert result["reason_code"] in ANNOUNCEMENT_FALLBACK_REASON_CODES
    assert result["detail"] == f"{operation}:TimeoutError"
    assert result["status"] == "DATA_BLOCKED"
    assert result["fact_cutoff_at"] == "2026-08-25T18:20:00.000000"
    if operation == "connect":
        assert [call["port"] for call in calls] == [58610, 58670]
    else:
        assert len(calls) == 1
    with engine.connect() as connection:
        assert connection.execute(text(f"SELECT COUNT(*) FROM {SOURCE_COVERAGE_TABLE}")).scalar_one() == 0
        assert connection.execute(text(f"SELECT COUNT(*) FROM {EVENT_REVISION_TABLE}")).scalar_one() == 0


@pytest.mark.parametrize("times_out", [False, True])
def test_spool_announcement_transport_connects_once_with_original_deadline(
    monkeypatch, tmp_path, times_out,
):
    engine = _engine()
    _patch_catalog(monkeypatch, _catalog(("000001", "000001.SZ")))

    class SpoolAdapter(_XtData):
        transport_calls = 0
        deadline = None

        def bind_capture_deadline(self, **kwargs):
            self.deadline = kwargs

        def connect_announcement_transport(self):
            self.transport_calls += 1
            if times_out:
                raise QMTAnnouncementBlocked(
                    "QMT_ANNOUNCEMENT_PROVIDER_TIMEOUT", "capabilities:TimeoutError"
                )

        def connect(self, **kwargs):
            pytest.fail("spool connection must not iterate native QMT ports")

    adapter = SpoolAdapter({"000001.SZ": _frame("000001")})
    cutoff = datetime(2026, 8, 25, 18, 20)
    result = synchronize_qmt_announcements(
        engine, xtdata=adapter, checkpoint_root=tmp_path,
        now_fn=_Clock(cutoff, datetime(2026, 8, 25, 18, 25)),
    )

    assert adapter.transport_calls == 1
    assert adapter.deadline is None
    assert result["status"] == ("DATA_BLOCKED" if times_out else "COMPLETE")
    if times_out:
        assert result["reason_code"] == "QMT_ANNOUNCEMENT_PROVIDER_TIMEOUT"


@pytest.mark.parametrize("operation", ["connect", "download_history_data", "get_market_data_ex"])
def test_missing_qmt_api_has_explicit_fallback_reason(monkeypatch, tmp_path, operation):
    from server.common.pit_facts import EVENT_FALLBACK_REASON_CODES
    from server.common.qmt_announcement_pit import ANNOUNCEMENT_FALLBACK_REASON_CODES

    engine = _engine()
    _patch_catalog(monkeypatch, _catalog(("000001", "000001.SZ")))
    adapter = _XtData({"000001.SZ": _frame("000001")})
    monkeypatch.setattr(adapter, operation, None)
    result = synchronize_qmt_announcements(
        engine, xtdata=adapter, checkpoint_root=tmp_path,
        now_fn=_Clock(datetime(2026, 8, 25, 18, 20)),
    )

    assert result["status"] == "DATA_BLOCKED"
    assert result["reason_code"] == "QMT_ANNOUNCEMENT_API_UNAVAILABLE"
    assert result["reason_code"] in ANNOUNCEMENT_FALLBACK_REASON_CODES
    assert result["reason_code"] in EVENT_FALLBACK_REASON_CODES
    assert "QMT_ANNOUNCEMENT_PROVIDER_TIMEOUT" in EVENT_FALLBACK_REASON_CODES
    assert result["coverage_count"] == 0


@pytest.mark.parametrize("boundary", ["_assert_pit_fact_schema_prepared", "_load_catalog", "_publish_batch"])
def test_database_timeout_does_not_become_qmt_provider_unavailability(
    monkeypatch, tmp_path, boundary,
):
    from server.common.qmt_announcement_pit import _explicit_qmt_unavailability_reason

    engine = _engine()
    _patch_catalog(monkeypatch, _catalog(("000001", "000001.SZ")))

    def database_timed_out(*args, **kwargs):
        raise TimeoutError("database operation timed out")

    monkeypatch.setattr(f"server.common.qmt_announcement_pit.{boundary}", database_timed_out)
    with pytest.raises(TimeoutError) as exc:
        synchronize_qmt_announcements(
            engine, xtdata=_XtData({"000001.SZ": _frame("000001")}),
            checkpoint_root=tmp_path,
            now_fn=_Clock(datetime(2026, 8, 25, 18, 20), datetime(2026, 8, 25, 18, 25)),
        )
    assert _explicit_qmt_unavailability_reason(exc.value) == ""


@pytest.mark.parametrize("source", [QMT_ANNOUNCEMENT_SOURCE, CNINFO_ANNOUNCEMENT_SOURCE])
def test_explicit_adapter_timeout_does_not_gain_transport_authority(source):
    from server.common.qmt_announcement_pit import (
        _connect_announcement_transport,
        _explicit_qmt_unavailability_reason,
    )

    class Provider:
        def connect_announcement_transport(self):
            raise TimeoutError("adapter identity validation timed out")

    with pytest.raises(TimeoutError) as exc:
        _connect_announcement_transport(Provider(), source=source)
    assert _explicit_qmt_unavailability_reason(exc.value) == ""


def test_capture_over_30_minutes_keeps_staged_checkpoint_but_no_database_batch(
    monkeypatch, tmp_path
):
    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"))
    _patch_catalog(monkeypatch, catalog)
    result = synchronize_qmt_announcements(
        engine,
        xtdata=_XtData({"000001.SZ": _frame("000001")}),
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            datetime(2026, 8, 25, 18, 20),
            datetime(2026, 8, 25, 18, 50, 1),
            datetime(2026, 8, 25, 18, 50, 1),
        ),
    )
    assert result["status"] == "COMPLETE"
    with engine.connect() as connection:
        assert connection.execute(
            text(f"SELECT COUNT(*) FROM {SOURCE_COVERAGE_TABLE}")
        ).scalar_one() == 1


def test_database_publish_wall_time_is_inside_30_minute_sla(
    monkeypatch, tmp_path
):
    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"))
    _patch_catalog(monkeypatch, catalog)
    cutoff = datetime(2026, 8, 25, 18, 20)
    result = synchronize_qmt_announcements(
        engine,
        xtdata=_XtData({"000001.SZ": _frame("000001")}),
        checkpoint_root=tmp_path,
        now_fn=_Clock(
            cutoff,
            cutoff + timedelta(seconds=1),
            cutoff + timedelta(seconds=2),
            cutoff + timedelta(seconds=3),
            cutoff + timedelta(minutes=30, seconds=1),
        ),
        batch_size=1,
    )

    assert result["status"] == "COMPLETE"
    assert result["coverage_count"] == 1


def test_checkpoint_refuses_mixed_fact_cutoff_or_catalog(tmp_path):
    catalog = _catalog(("000001", "000001.SZ"))
    first = AnnouncementCheckpoint.open(
        tmp_path,
        batch_id="qmt-ann-fixed",
        fact_cutoff_at=datetime(2026, 8, 25, 18, 20),
        window_start=datetime(2026, 7, 26).date(),
        window_end=datetime(2026, 8, 25).date(),
        catalog=catalog,
        resume=True,
    )
    first.save("000001", [])
    with pytest.raises(QMTAnnouncementBlocked) as exc:
        AnnouncementCheckpoint.open(
            tmp_path,
            batch_id="qmt-ann-fixed",
            fact_cutoff_at=datetime(2026, 8, 25, 18, 21),
            window_start=datetime(2026, 7, 26).date(),
            window_end=datetime(2026, 8, 25).date(),
            catalog=catalog,
            resume=True,
        )
    assert exc.value.reason_code == (
        "QMT_ANNOUNCEMENT_CHECKPOINT_MIXED_CUTOFF_OR_CATALOG"
    )


def test_checkpoint_result_hash_prevents_cross_batch_file_splice(tmp_path):
    catalog = _catalog(("000001", "000001.SZ"))
    checkpoint = AnnouncementCheckpoint.open(
        tmp_path,
        batch_id="qmt-ann-fixed",
        fact_cutoff_at=datetime(2026, 8, 25, 18, 20),
        window_start=datetime(2026, 7, 26).date(),
        window_end=datetime(2026, 8, 25).date(),
        catalog=catalog,
        resume=True,
    )
    checkpoint.save("000001", [])
    path = checkpoint.root / "results" / "000001.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["fact_cutoff_at"] = "2026-08-25T18:21:00.000000"
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(QMTAnnouncementBlocked) as exc:
        checkpoint.load("000001")
    assert exc.value.reason_code == (
        "QMT_ANNOUNCEMENT_CHECKPOINT_RESULT_MIXED_OR_TAMPERED"
    )


def _install_catalog(
    engine,
    catalog: AnnouncementCatalog,
    *,
    captured_at: str = "2026-08-25 18:00:00",
):
    members = [
        {
            "qmt_code": qmt_code,
            "stock_code": stock_code,
            "list_date": "2020-01-01",
            "expire_date": None,
            "instrument_batch_id": "instrument-proof",
            "instrument_type": "STOCK",
        }
        for stock_code, qmt_code in catalog.qmt_by_code.items()
    ]
    sector_by_suffix = {"SH": "上证A股", "SZ": "深证A股", "BJ": "京市A股"}
    discovery = build_catalog_discovery(
        current_sectors=("上证A股", "深证A股", "京市A股"),
        expired_sectors=(),
        sector_members=[
            {
                "sector_name": sector_by_suffix[qmt_code[-2:]],
                "qmt_code": qmt_code,
            }
            for qmt_code in catalog.qmt_by_code.values()
        ],
    )
    manifest, normalized = build_catalog_manifest(
        batch_id=catalog.batch_id,
        captured_at=captured_at,
        history_complete_from="2020-01-01",
        members=members,
        discovery=discovery,
    )
    # Use the real validated hashes instead of the simple fake fixture hashes.
    catalog = AnnouncementCatalog(
        batch_id=catalog.batch_id,
        manifest_hash=canonical_digest(manifest),
        member_set_hash=manifest["member_set_hash"],
        codes=catalog.codes,
        qmt_by_code=catalog.qmt_by_code,
    )
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE qmt_stock_catalog_batch (
                batch_id TEXT PRIMARY KEY, captured_at DATETIME NOT NULL,
                history_complete_from DATE NOT NULL, status TEXT NOT NULL,
                member_count INTEGER NOT NULL, member_set_hash TEXT NOT NULL,
                manifest_json TEXT NOT NULL, manifest_hash TEXT NOT NULL,
                created_at DATETIME NOT NULL
            )
        """))
        connection.execute(text("""
            CREATE TABLE qmt_stock_catalog_member (
                batch_id TEXT NOT NULL, qmt_code TEXT NOT NULL,
                stock_code TEXT NOT NULL, list_date DATE NOT NULL,
                expire_date DATE NULL, instrument_batch_id TEXT NOT NULL,
                instrument_type TEXT NOT NULL, created_at DATETIME NOT NULL,
                PRIMARY KEY (batch_id, qmt_code)
            )
        """))
        connection.execute(
            text("""
                INSERT INTO qmt_stock_catalog_batch
                (batch_id,captured_at,history_complete_from,status,member_count,
                 member_set_hash,manifest_json,manifest_hash,created_at)
                VALUES (:batch_id,:captured_at,:history_complete_from,'COMPLETE',
                        :member_count,:member_set_hash,:manifest_json,
                        :manifest_hash,:captured_at)
            """),
            {
                "batch_id": catalog.batch_id,
                "captured_at": captured_at,
                "history_complete_from": "2020-01-01",
                "member_count": len(normalized),
                "member_set_hash": catalog.member_set_hash,
                "manifest_json": json.dumps(
                    manifest, ensure_ascii=False, sort_keys=True,
                    separators=(",", ":"),
                ),
                "manifest_hash": catalog.manifest_hash,
            },
        )
        connection.execute(
            text("""
                INSERT INTO qmt_stock_catalog_member
                (batch_id,qmt_code,stock_code,list_date,expire_date,
                 instrument_batch_id,instrument_type,created_at)
                VALUES (:batch_id,:qmt_code,:stock_code,:list_date,:expire_date,
                        :instrument_batch_id,:instrument_type,
                        :created_at)
            """),
            [
                {
                    "batch_id": catalog.batch_id,
                    "created_at": captured_at,
                    **member,
                }
                for member in normalized
            ],
        )
    return catalog


def _install_authoritative_calendar(
    engine,
    *,
    target_date: str = "2026-08-25",
    start_date: str = "2026-07-26",
    sessions: tuple[str, ...] | None = None,
):
    exact_sessions = tuple(sorted(set(sessions or (target_date,))))
    source_batch_id = calendar_source_batch_id(
        start_date=start_date,
        end_date=target_date,
        sessions=exact_sessions,
    )
    manifest, sessions = build_calendar_manifest(
        batch_id=f"calendar-{target_date.replace('-', '')}",
        source_batch_id=source_batch_id,
        known_at=f"{target_date} 18:00:00",
        start_date=start_date,
        end_date=target_date,
        sessions=exact_sessions,
    )
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE si_trade_calendar (
                trade_date DATE PRIMARY KEY, trade_status INTEGER NOT NULL
            )
        """))
        connection.execute(
            text(
                "INSERT INTO si_trade_calendar (trade_date, trade_status) "
                "VALUES (:trade_date, 1)"
            ),
            [{"trade_date": session} for session in exact_sessions],
        )
        connection.execute(text("""
            CREATE TABLE qmt_trade_calendar_batch (
                batch_id TEXT PRIMARY KEY, source_batch_id TEXT NOT NULL,
                known_at DATETIME NOT NULL, start_date DATE NOT NULL,
                end_date DATE NOT NULL, status TEXT NOT NULL,
                session_count INTEGER NOT NULL, session_set_hash TEXT NOT NULL,
                manifest_json TEXT NOT NULL, manifest_hash TEXT NOT NULL,
                created_at DATETIME NOT NULL
            )
        """))
        connection.execute(text("""
            CREATE TABLE qmt_trade_calendar_session (
                batch_id TEXT NOT NULL, trade_date DATE NOT NULL,
                created_at DATETIME NOT NULL,
                PRIMARY KEY (batch_id, trade_date)
            )
        """))
        connection.execute(
            text("""
                INSERT INTO qmt_trade_calendar_batch
                (batch_id,source_batch_id,known_at,start_date,end_date,status,
                 session_count,session_set_hash,manifest_json,manifest_hash,
                 created_at)
                VALUES
                (:batch_id,:source_batch_id,:known_at,:start_date,:end_date,
                 'COMPLETE',:session_count,:session_set_hash,:manifest_json,
                 :manifest_hash,:known_at)
            """),
            {
                **manifest,
                "manifest_json": json.dumps(
                    manifest, ensure_ascii=False, sort_keys=True,
                    separators=(",", ":"),
                ),
                "manifest_hash": canonical_digest(manifest),
            },
        )
        connection.execute(
            text("""
                INSERT INTO qmt_trade_calendar_session
                (batch_id,trade_date,created_at)
                VALUES (:batch_id,:trade_date,:created_at)
            """),
            [
                {
                    "batch_id": manifest["batch_id"],
                    "trade_date": session,
                    "created_at": manifest["known_at"],
                }
                for session in sessions
            ],
        )
    return manifest


def _insert_existing_coverage_envelope(
    engine,
    *,
    source: str,
    batch_id: str,
    codes: tuple[str, ...],
    fact_cutoff_at: datetime,
    received_at: datetime,
    window_start,
    window_end,
    event_count: int,
) -> None:
    """Install aggregate-shaped rows; strict proof is supplied by each test."""

    statement = text(f"""
        INSERT INTO {SOURCE_COVERAGE_TABLE}
        (coverage_id, scope_hash, fact_kind, stock_code, window_start,
         window_end, known_at, received_at, covered_through_at,
         watermark_kind, watermark_hash, coverage_status, result_count,
         source_response_hash, fact_set_hash, revision_no,
         supersedes_coverage_id, source, batch_id,
         coverage_fingerprint_hash, payload_json, created_at)
        VALUES
        (:coverage_id, :scope_hash, 'event', :stock_code, :window_start,
         :window_end, :received_at, :received_at, :fact_cutoff_at,
         'QUERY_CUTOFF', :watermark_hash, 'COMPLETE', :result_count,
         :source_response_hash, :fact_set_hash, 1, NULL, :source,
         :batch_id, :coverage_fingerprint_hash, '{{}}', :received_at)
    """)
    with engine.begin() as connection:
        for index, code in enumerate(codes):
            identity = {
                "source": source,
                "batch_id": batch_id,
                "stock_code": code,
            }
            connection.execute(statement, {
                "coverage_id": canonical_digest({**identity, "id": "coverage"}),
                "scope_hash": canonical_digest({**identity, "id": "scope"}),
                "stock_code": code,
                "window_start": window_start,
                "window_end": window_end,
                "received_at": received_at,
                "fact_cutoff_at": fact_cutoff_at,
                "watermark_hash": canonical_digest({**identity, "id": "watermark"}),
                "result_count": 1 if index < int(event_count) else 0,
                "source_response_hash": canonical_digest({**identity, "id": "response"}),
                "fact_set_hash": canonical_digest({**identity, "id": "facts"}),
                "source": source,
                "batch_id": batch_id,
                "coverage_fingerprint_hash": canonical_digest({
                    **identity, "id": "fingerprint"
                }),
            })


def _install_legacy_empty_qmt_with_candidate_cninfo(engine):
    from server.common.qmt_announcement_pit import (
        _publish_batch,
        build_batch_root,
    )

    target = datetime(2026, 8, 25).date()
    window_start = target - timedelta(days=30)
    qmt_cutoff = datetime(2026, 8, 25, 18, 20)
    qmt_received = datetime(2026, 8, 25, 18, 24)
    cninfo_received = datetime(2026, 8, 25, 18, 25)
    code_pairs = tuple(
        (f"{index:06d}", f"{index:06d}.SZ")
        for index in range(1, 101)
    )
    catalog = _install_catalog(engine, _catalog(*code_pairs))
    _install_authoritative_calendar(engine)
    results = {code: [] for code in catalog.codes}
    qmt_batch_id = "qmt-ann-20260825T182000-legacy-empty-existing"
    root, entries = build_batch_root(
        batch_id=qmt_batch_id,
        fact_cutoff_at=qmt_cutoff,
        received_at=qmt_received,
        window_start=window_start,
        window_end=target,
        catalog=catalog,
        results=results,
    )
    _publish_batch(
        engine,
        batch_id=qmt_batch_id,
        batch_root_hash=root,
        entries=entries,
        fact_cutoff_at=qmt_cutoff,
        received_at=qmt_received,
        window_start=window_start,
        window_end=target,
        catalog=catalog,
        results=results,
    )
    cninfo_batch_id = "cninfo-ann-20260825T182000-existing"
    _insert_existing_coverage_envelope(
        engine,
        source=CNINFO_ANNOUNCEMENT_SOURCE,
        batch_id=cninfo_batch_id,
        codes=catalog.codes,
        fact_cutoff_at=qmt_cutoff,
        received_at=cninfo_received,
        window_start=window_start,
        window_end=target,
        event_count=1,
    )
    return {
        "target": target,
        "window_start": window_start,
        "fact_cutoff_at": qmt_cutoff,
        "received_at": cninfo_received,
        "catalog": catalog,
        "batch_id": cninfo_batch_id,
    }


def test_database_validator_proves_global_root_and_exact_catalog_binding():
    from server.common.qmt_announcement_pit import (
        _publish_batch,
        build_batch_root,
    )

    engine = _engine()
    catalog = _install_catalog(
        engine,
        _catalog(("000001", "000001.SZ"), ("430001", "430001.BJ")),
    )
    cutoff = datetime(2026, 8, 25, 18, 20)
    received = datetime(2026, 8, 25, 18, 25)
    results = {
        "000001": parse_qmt_announcement_frame(
            stock_code="000001", qmt_code="000001.SZ",
            frame=_frame("000001"), fact_cutoff_at=cutoff,
            window_start=datetime(2026, 7, 26).date(),
        ),
        "430001": [],
    }
    batch_id = "qmt-ann-20260825T182000-validator"
    root, entries = build_batch_root(
        batch_id=batch_id,
        fact_cutoff_at=cutoff,
        received_at=received,
        window_start=datetime(2026, 7, 26).date(),
        window_end=datetime(2026, 8, 25).date(),
        catalog=catalog,
        results=results,
    )
    append_event_revision(
        engine,
        {
            "stock_code": "000001",
            "event_key": "eastmoney-display-only",
            "event_date": "2026-08-25",
            "published_at": "2026-08-25 18:05:00",
            "title": "东财轮转子集不得进入策略",
        },
        known_at="2026-08-25 18:06:00",
        source="eastmoney.notice",
        batch_id="eastmoney-display",
    )
    _publish_batch(
        engine,
        batch_id=batch_id,
        batch_root_hash=root,
        entries=entries,
        fact_cutoff_at=cutoff,
        received_at=received,
        window_start=datetime(2026, 7, 26).date(),
        window_end=datetime(2026, 8, 25).date(),
        catalog=catalog,
        results=results,
    )
    proof = validate_complete_qmt_announcement_batch(
        engine,
        codes=["430001"],
        decision_at="2026-08-25 18:30:00",
        fact_cutoff_at="2026-08-25 18:20:00",
        window_start="2026-08-01",
        window_end="2026-08-25",
    )
    assert proof["batch_root_hash"] == root
    assert proof["catalog_member_count"] == 2
    loaded = load_event_facts(
        engine,
        codes=["000001", "430001"],
        decision_at="2026-08-25 18:30:00",
        fact_cutoff_at="2026-08-25 18:20:00",
        start_date="2026-08-01",
        end_date="2026-08-25",
        require_qmt_complete_batch=True,
    )
    assert loaded.status_for("000001") == "AVAILABLE"
    assert loaded.status_for("430001") == "AVAILABLE"
    assert loaded.facts["430001"] == []
    assert [item["title"] for item in loaded.facts["000001"]] == [
        "000001公告"
    ]

    # A catalog row mutation makes its immutable manifest unverifiable and the
    # event batch is rejected instead of silently reinterpreting membership.
    with engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE qmt_stock_catalog_member SET stock_code='430002' "
                "WHERE stock_code='430001'"
            )
        )
    with pytest.raises(QMTAnnouncementBlocked):
        validate_complete_qmt_announcement_batch(
            engine,
            codes=["000001"],
            decision_at="2026-08-25 18:30:00",
            window_start="2026-08-01",
            window_end="2026-08-25",
        )


@pytest.mark.parametrize("source", [QMT_ANNOUNCEMENT_SOURCE, CNINFO_ANNOUNCEMENT_SOURCE])
@pytest.mark.parametrize(
    "inventory_damage", [
        None, "extra-below", "extra-gap", "extra-above", "duplicate", "missing",
        "inventory-timeout", "candidate-timeout", "deadline", "byte-limit", "size-mismatch",
    ],
)
def test_live_batch_validates_full_inventory_with_bounded_compressed_primary_key_reads(
    monkeypatch, tmp_path, source, inventory_damage,
):
    from server.common.announcement_provider import CninfoMarketAnnouncementProvider, ProviderBackedAnnouncementAdapter
    from server.common.qmt_announcement_pit import (
        LIVE_ANNOUNCEMENT_BATCH_VALIDATION_BUDGET_SECONDS,
        _publish_batch,
        _read_live_announcement_payload_sizes,
        build_batch_root,
    )
    from tests.test_announcement_provider_fallback import _Client, _master, _row_at
    from tests.test_pit_finance_event_facts import _mysql_seal_transport

    engine = _engine()
    catalog = _install_catalog(engine, _catalog(*(
        (f"{index:06d}", f"{index:06d}.SZ") for index in range(2, 91, 2)
    )))
    first_code = catalog.codes[0]
    cutoff = datetime(2026, 8, 25, 18, 20)
    received = cutoff + timedelta(minutes=5)
    start = cutoff.date() - timedelta(days=30)
    if source == CNINFO_ANNOUNCEMENT_SOURCE:
        master = _master(*catalog.codes)
        client = _Client(masters=[master, master], rows_by_code={first_code: [
            _row_at(first_code, 0, cutoff),
            _row_at(first_code, 1, cutoff + timedelta(minutes=1)),
        ]})
        provider = CninfoMarketAnnouncementProvider(
            client=client, minimum_request_interval=0, now_fn=lambda: received,
        )
        monkeypatch.setattr("server.common.qmt_announcement_pit._load_catalog", lambda *_: catalog)
        publication = synchronize_qmt_announcements(
            engine, xtdata=ProviderBackedAnnouncementAdapter(provider), checkpoint_root=tmp_path,
            capture_fact_cutoff_at=cutoff, now_fn=lambda: received, source=source,
            fallback_reason="QMT_ANNOUNCEMENT_TERMINAL_DEPENDENCY_UNAVAILABLE",
        )
        assert publication["status"] == "COMPLETE" and publication["event_count"] == 1
        batch_id, root = publication["batch_id"], publication["batch_root_hash"]
    else:
        results = {code: [] for code in catalog.codes}
        results[first_code] = parse_qmt_announcement_frame(
            stock_code=first_code, qmt_code=catalog.qmt_by_code[first_code],
            frame=_frame(first_code, "2026-08-25 17:50:00"), fact_cutoff_at=cutoff, window_start=start,
        )
        batch_id = "qmt-ann-20260825T182000-bounded-read"
        root, entries = build_batch_root(
            batch_id=batch_id, fact_cutoff_at=cutoff, received_at=received,
            window_start=start, window_end=cutoff.date(), catalog=catalog, results=results,
        )
        _publish_batch(
            engine, batch_id=batch_id, batch_root_hash=root, entries=entries,
            fact_cutoff_at=cutoff, received_at=received,
            window_start=start, window_end=cutoff.date(), catalog=catalog, results=results,
        )
    options = dict(
        codes=catalog.codes if inventory_damage in (None,"candidate-timeout") else [catalog.codes[-1]],
        decision_at=received, fact_cutoff_at=cutoff,
        window_start=start, window_end=cutoff.date(), source=source,
    )
    expected = validate_complete_qmt_announcement_batch(engine, **options)
    assert expected["batch_root_hash"] == root
    assert expected["catalog_member_count"] == 45
    with engine.connect() as connection:
        raw_sizes = dict(connection.execute(text(
            f"SELECT coverage_id, LENGTH(CAST(payload_json AS BLOB)) FROM {SOURCE_COVERAGE_TABLE}"
        )).tuples().all())
        if inventory_damage is None:
            coverage_id = next(iter(raw_sizes))
            size_args = dict(coverage_ids=[coverage_id], deadline=monotonic() + 5, stage="test-scope")
            assert _read_live_announcement_payload_sizes(connection, source=source, **size_args) == {
                coverage_id: raw_sizes[coverage_id],
            }
            with pytest.raises(ValueError, match="coverage sizes differ"):
                _read_live_announcement_payload_sizes(
                    connection, source=source, batch_id="different-batch", **size_args,
                )
    byte_limit = min(raw_sizes.values()) * 2
    monkeypatch.setattr("server.common.qmt_announcement_pit.VALIDATION_INVENTORY_CODE_LIMIT", 20)
    if inventory_damage == "byte-limit":
        monkeypatch.setattr("server.common.qmt_announcement_pit.VALIDATION_READ_PAYLOAD_BYTES", byte_limit)
    bad_code_by_damage = {
        "extra-below": "000001", "extra-gap": "000063", "extra-above": "000099",
        "duplicate": catalog.codes[20],
    }
    if inventory_damage in bad_code_by_damage:
        with engine.begin() as connection:
            row = dict(connection.execute(text(
                f"SELECT * FROM {SOURCE_COVERAGE_TABLE} WHERE stock_code=:code"
            ), {"code": first_code}).mappings().one())
            row.update(
                coverage_id="c" * 64, scope_hash="d" * 64, coverage_fingerprint_hash="e" * 64,
                stock_code=bad_code_by_damage[inventory_damage],
                known_at="2026-08-26 19:00:00",
                # The below-minimum row also becomes the initial header. Keep
                # its header parseable so this case reaches the inventory gate.
                watermark_kind="QUERY_CUTOFF" if inventory_damage == "extra-below" else "CAPTURED_AT",
            )
            connection.execute(text(
                f"INSERT INTO {SOURCE_COVERAGE_TABLE} ({','.join(row)}) "
                f"VALUES ({','.join(':' + column for column in row)})"
            ), row)
    if inventory_damage == "missing":
        with engine.begin() as connection:
            connection.execute(text("DROP TRIGGER trg_pit_source_coverage_immutable_bd"))
            connection.execute(text(
                f"DELETE FROM {SOURCE_COVERAGE_TABLE} WHERE stock_code=:code"
            ), {"code": catalog.codes[20]})
    mysql_reader = _mysql_seal_transport(engine)

    class InventoryMysqlConnection(mysql_reader.connect):
        def execute(self, statement, params):
            if "coverage_id, stock_code" in str(statement) or "batch_id, stock_code, known_at" in str(statement):
                return self.connection.execute(statement, params)
            return super().execute(statement, params)

    mysql_reader.connect = InventoryMysqlConnection
    reads = []
    elapsed = [0.0]
    if inventory_damage == "deadline":
        monkeypatch.setattr("server.common.qmt_announcement_pit.monotonic", lambda: elapsed[0])
        monkeypatch.setattr("server.common.bounded_read.monotonic", lambda: elapsed[0])

    def record(connection, _cursor, sql, parameters, context, _many):
        if f"FROM {SOURCE_COVERAGE_TABLE}" in sql:
            bindings = context.compiled_parameters[0]
            reads.append((connection.get_transaction(), sql, bindings, context.execution_options))
            if inventory_damage == "candidate-timeout" and "batch_id, stock_code, known_at" in sql:
                raise OperationalError(sql, parameters, Exception(3024, "execution deadline"))
            if (
                inventory_damage == "inventory-timeout" and "coverage_id, stock_code" in sql
                and bindings.get("lower_code") == catalog.codes[20]
            ):
                raise OperationalError(sql, parameters, Exception(3024, "execution deadline"))
            if "COMPRESS(payload_json)" in sql and inventory_damage == "deadline" and sum(
                key.startswith("coverage_ids_") for key in bindings
            ) == 40:
                elapsed[0] = LIVE_ANNOUNCEMENT_BATCH_VALIDATION_BUDGET_SECONDS + 1
            if inventory_damage == "size-mismatch":
                sql = sql.replace(
                    "coverage_id, OCTET_LENGTH(payload_json)",
                    "coverage_id, OCTET_LENGTH(payload_json) + 1",
                )
        return sql.replace(" FORCE INDEX (PRIMARY)", "").replace(
            " FORCE INDEX (idx_pit_coverage_batch_stock)", "",
        ).replace(
            " FORCE INDEX (idx_pit_coverage_source_known_batch)", "",
        ), parameters

    event.listen(engine, "before_cursor_execute", record, retval=True)
    try:
        if inventory_damage == "deadline":
            with pytest.raises(QMTAnnouncementBlocked, match="LIVE_BATCH_VALIDATION_DEADLINE:batch-payload:0"):
                validate_complete_qmt_announcement_batch(mysql_reader, **options)
        elif inventory_damage == "candidate-timeout":
            with pytest.raises(QMTAnnouncementBlocked, match="LIVE_BATCH_REPLY_DEADLINE:candidate-discovery"):
                validate_complete_qmt_announcement_batch(mysql_reader, **options)
        elif inventory_damage == "inventory-timeout":
            with pytest.raises(QMTAnnouncementBlocked, match="LIVE_BATCH_REPLY_DEADLINE:batch-inventory:20"):
                validate_complete_qmt_announcement_batch(mysql_reader, **options)
        elif inventory_damage in {*bad_code_by_damage, "missing", "size-mismatch"}:
            with pytest.raises(QMTAnnouncementBlocked, match="COMPLETE_BATCH_NOT_FOUND"):
                validate_complete_qmt_announcement_batch(mysql_reader, **options)
        else:
            assert validate_complete_qmt_announcement_batch(mysql_reader, **options) == expected
    finally:
        event.remove(engine, "before_cursor_execute", record)
    discovery = [
        (sql, params, execution)
        for _, sql, params, execution in reads if "batch_id, stock_code, known_at" in sql
    ]
    assert len(discovery) == 1
    assert all(
        "FORCE INDEX (idx_pit_coverage_source_known_batch)" in sql
        and "MAX_EXECUTION_TIME(60000)" in sql
        and "known_at>=" in sql
        and params.get("known_from") == cutoff
        and "stock_code IN" not in sql
        and execution["stream_results"]
        for sql, params, execution in discovery
    )
    if inventory_damage == "candidate-timeout":
        return
    inventory = [(sql, params) for _, sql, params, _ in reads if "coverage_id, stock_code" in sql]
    inventory_ranges = [
        (None, catalog.codes[20], 21), (catalog.codes[20], catalog.codes[40], 21),
        (catalog.codes[40], None, 6),
    ]
    stopped_range_count = {
        "extra-below": 1, "extra-gap": 2, "duplicate": 2, "missing": 2, "inventory-timeout": 2,
    }.get(inventory_damage, 3)
    assert [
        (params.get("lower_code"), params.get("upper_code"), params["inventory_limit"])
        for _, params in inventory
    ] == inventory_ranges[:stopped_range_count]
    assert all(
        "FORCE INDEX (idx_pit_coverage_batch_stock)" in sql and "MAX_EXECUTION_TIME" in sql
        and "known_at" not in sql and "stock_code IN" not in sql
        and ("stock_code>=" in sql) == ("lower_code" in params)
        and ("stock_code<" in sql) == ("upper_code" in params)
        for sql, params in inventory
    )
    assert reads[0][0] is not None and all(transaction is reads[0][0] for transaction, *_ in reads)
    size_reads = [
        (sql, params) for _, sql, params, _ in reads
        if "coverage_id, OCTET_LENGTH(payload_json)" in sql
    ]
    expected_size_chunks = [40, 5]
    inventory_failures = {*bad_code_by_damage, "missing", "inventory-timeout"}
    if inventory_damage in inventory_failures:
        expected_size_chunks = []
    elif inventory_damage in {"deadline", "size-mismatch"}:
        expected_size_chunks = [40]
    assert [sum(key.startswith("coverage_ids_") for key in params) for _, params in size_reads] == expected_size_chunks
    assert all("FORCE INDEX (PRIMARY)" in sql and "ORDER BY" not in sql for sql, _ in size_reads)
    pk_reads = [
        (sql, params, execution) for _, sql, params, execution in reads
        if "COMPRESS(payload_json)" in sql
    ]
    payload_id_chunks = [
        [value for key, value in params.items() if key.startswith("coverage_ids_")]
        for _, params, _ in pk_reads
    ]
    if inventory_damage == "byte-limit":
        assert len(payload_id_chunks[0]) == 1
        assert sorted(coverage_id for chunk in payload_id_chunks[1:] for coverage_id in chunk) == sorted(raw_sizes)
        assert max(map(len, payload_id_chunks)) <= 2
        assert all(len(chunk) == 1 or sum(raw_sizes[key] for key in chunk) <= byte_limit for chunk in payload_id_chunks)
    else:
        expected_chunks = {None: [1, 40, 5], "candidate-timeout": [1,40,5], "deadline": [1, 40], "size-mismatch": [1, 40]}
        expected_chunks.update(dict.fromkeys(inventory_failures, [1]))
        assert list(map(len, payload_id_chunks)) == expected_chunks[inventory_damage]
    assert all(
        "COMPRESS(payload_json)" in sql and "FORCE INDEX (PRIMARY)" in sql
        and "MAX_EXECUTION_TIME(60000)" in sql and execution["stream_results"]
        for sql, _, execution in pk_reads
    )
    engine.dispose()


def test_announcement_payload_batches_isolate_oversized_rows_without_dropping_keys():
    from server.common.qmt_announcement_pit import (
        VALIDATION_READ_PAYLOAD_BYTES,
        _bounded_announcement_payload_keys,
    )

    cap = VALIDATION_READ_PAYLOAD_BYTES
    keys = [("a", 1), ("b", cap - 1), ("c", 1), ("d", cap + 1), ("e", 1), ("f", 2), ("g", 3)]
    assert list(_bounded_announcement_payload_keys(keys, max_rows=2)) == [
        keys[:2], [keys[2]], [keys[3]], keys[4:6], [keys[6]],
    ]


def test_live_batch_reply_watchdog_interrupts_fetch_and_invalidates_the_checkout(monkeypatch):
    import socket
    from time import monotonic

    from server.common import qmt_announcement_pit as announcement

    monkeypatch.setattr(announcement, "LIVE_ANNOUNCEMENT_BATCH_QUERY_TIMEOUT_MS", 75)
    local, peer = socket.socketpair()
    with local, peer, local.makefile("rb") as buffered_reply:
        local.settimeout(2.0)
        dbapi = SimpleNamespace(_sock=local, _read_timeout=None, _write_timeout=1.0)
        trace = []

        class FragmentedReply:
            def __enter__(self):
                return self

            def __exit__(self, *_exc):
                trace.append("result-closed")

            def mappings(self):
                return self

            def all(self):
                trace.append("fetch")
                assert dbapi._read_timeout == dbapi._write_timeout == 0.075
                buffered_reply.read(1)
                return []

        class CheckedOutConnection:
            dialect = SimpleNamespace(name="mysql")
            connection = SimpleNamespace(dbapi_connection=dbapi)
            invalidated = False

            def execute(self, statement, _parameters):
                assert "MAX_EXECUTION_TIME(75)" in str(statement)
                trace.append("execute")
                return FragmentedReply()

            def invalidate(self):
                self.invalidated = True
                trace.append("invalidated")

        connection = CheckedOutConnection()
        started = monotonic()
        with pytest.raises(QMTAnnouncementBlocked, match="LIVE_BATCH_REPLY_DEADLINE:batch-payload:40"):
            announcement._read_live_announcement_payload_rows(
                connection, source=CNINFO_ANNOUNCEMENT_SOURCE, batch_id="batch",
                coverage_ids=["a" * 64], deadline=started + 5.0, stage="batch-payload:40",
            )
        assert monotonic() - started < 1.5
        assert trace == ["execute", "fetch", "result-closed", "invalidated"]
        assert connection.invalidated
        assert local.fileno() == -1
        assert (dbapi._read_timeout, dbapi._write_timeout) == (None, 1.0)


def test_strict_reader_rejects_legacy_full_market_all_empty_qmt_batch():
    from server.common.qmt_announcement_pit import (
        _publish_batch,
        build_batch_root,
    )

    engine = _engine()
    code_pairs = tuple(
        (f"{index:06d}", f"{index:06d}.SZ")
        for index in range(1, 101)
    )
    catalog = _install_catalog(engine, _catalog(*code_pairs))
    cutoff = datetime(2026, 8, 25, 18, 20)
    received = datetime(2026, 8, 25, 18, 25)
    window_start = datetime(2026, 7, 26).date()
    window_end = datetime(2026, 8, 25).date()
    results = {code: [] for code in catalog.codes}
    batch_id = "qmt-ann-20260825T182000-legacy-all-empty"
    root, entries = build_batch_root(
        batch_id=batch_id,
        fact_cutoff_at=cutoff,
        received_at=received,
        window_start=window_start,
        window_end=window_end,
        catalog=catalog,
        results=results,
    )
    # Reproduce a legacy rowset written before the live publisher acquired its
    # full-market all-empty guard.
    _publish_batch(
        engine,
        batch_id=batch_id,
        batch_root_hash=root,
        entries=entries,
        fact_cutoff_at=cutoff,
        received_at=received,
        window_start=window_start,
        window_end=window_end,
        catalog=catalog,
        results=results,
    )

    with pytest.raises(QMTAnnouncementBlocked) as exc:
        validate_complete_qmt_announcement_batch(
            engine,
            codes=["000001"],
            decision_at="2026-08-25 18:30:00",
            fact_cutoff_at=cutoff,
            window_start="2026-08-01",
            window_end=window_end,
        )

    assert exc.value.reason_code == (
        "QMT_ANNOUNCEMENT_FULL_MARKET_ALL_EMPTY_UNPROVEN"
    )
    assert exc.value.detail == "legacy-complete-batch"


def test_authoritative_reader_uses_cninfo_after_isolating_legacy_empty_qmt(
    monkeypatch,
):
    from server.common import qmt_announcement_pit as module

    calls = []
    fallback_proof = {
        "schema": "probiga.qmt-announcement-batch.v1",
        "status": "COMPLETE",
        "source": module.CNINFO_ANNOUNCEMENT_SOURCE,
        "primary_source": QMT_ANNOUNCEMENT_SOURCE,
        "fallback_reason": "QMT_ANNOUNCEMENT_FULL_MARKET_ALL_EMPTY_UNPROVEN",
    }

    def validate(_engine, *, source, **_kwargs):
        calls.append(source)
        if source == QMT_ANNOUNCEMENT_SOURCE:
            raise QMTAnnouncementBlocked(
                "QMT_ANNOUNCEMENT_FULL_MARKET_ALL_EMPTY_UNPROVEN",
                "legacy-complete-batch",
            )
        if source == module.CNINFO_ANNOUNCEMENT_SOURCE:
            return fallback_proof
        raise AssertionError("Eastmoney must not be consulted after CNInfo")

    monkeypatch.setattr(
        module, "validate_complete_qmt_announcement_batch", validate
    )

    captured = []
    assert validate_complete_announcement_batch(
        object(), capture_live_reuse=lambda: captured.append(True),
    ) == fallback_proof
    assert captured == []
    assert calls == [
        QMT_ANNOUNCEMENT_SOURCE,
        module.CNINFO_ANNOUNCEMENT_SOURCE,
    ]


@pytest.mark.parametrize(
    "winner",
    [QMT_ANNOUNCEMENT_SOURCE, CNINFO_ANNOUNCEMENT_SOURCE, "historical", EASTMONEY_ANNOUNCEMENT_SOURCE],
)
def test_authoritative_reader_marks_only_successful_live_proof_reusable(monkeypatch, winner):
    from server.common import qmt_announcement_pit as module

    proof = {"source": winner}
    captures = []

    def validate_live(_engine, *, source):
        if source == winner:
            return proof
        raise QMTAnnouncementBlocked(
            "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND", "no-common-batch",
        )

    def validate_historical(_engine, *, capture_historical_selection, **_kwargs):
        if winner == "historical":
            capture_historical_selection(winner)
            return proof
        raise QMTAnnouncementBlocked(
            "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND", "no-common-batch",
        )

    monkeypatch.setattr(module, "validate_complete_qmt_announcement_batch", validate_live)
    monkeypatch.setattr(module, "validate_complete_historical_reconstruction_batch", validate_historical)
    assert validate_complete_announcement_batch(
        object(),
        capture_live_reuse=lambda: captures.append("live"),
        capture_historical_selection=captures.append,
    ) is proof
    assert captures == ["historical" if winner == "historical" else "live"]


def test_authoritative_reader_does_not_hide_other_malformed_qmt_batches(
    monkeypatch,
):
    from server.common import qmt_announcement_pit as module

    calls = []

    def validate(_engine, *, source, **_kwargs):
        calls.append(source)
        raise QMTAnnouncementBlocked(
            "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND", "ValueError"
        )

    monkeypatch.setattr(
        module, "validate_complete_qmt_announcement_batch", validate
    )

    with pytest.raises(QMTAnnouncementBlocked) as exc:
        validate_complete_announcement_batch(object())
    assert exc.value.detail == "ValueError"
    assert calls == [QMT_ANNOUNCEMENT_SOURCE]


def _install_complete_announcement_batch(
    engine,
    *,
    target_date: str = "2026-08-25",
    authoritative_target_date: str = "",
    coverage_target_date: str = "",
):
    from server.common.qmt_announcement_pit import (
        _publish_batch,
        build_batch_root,
    )

    target = datetime.fromisoformat(target_date).date()
    coverage_target = datetime.fromisoformat(
        coverage_target_date or target_date
    ).date()
    window_start = coverage_target - timedelta(days=30)
    catalog = _install_catalog(
        engine,
        _catalog(("000001", "000001.SZ"), ("430001", "430001.BJ")),
        captured_at=f"{target.isoformat()} 18:00:00",
    )
    authoritative_target = datetime.fromisoformat(
        authoritative_target_date or target_date
    ).date()
    _install_authoritative_calendar(
        engine,
        target_date=authoritative_target.isoformat(),
        start_date=min(
            authoritative_target - timedelta(days=30),
            coverage_target - timedelta(days=30),
        ).isoformat(),
        sessions=tuple(
            sorted(
                {
                    coverage_target.isoformat(),
                    authoritative_target.isoformat(),
                }
            )
        ),
    )
    cutoff = datetime.combine(target, datetime.min.time()).replace(
        hour=18, minute=20
    )
    received = cutoff.replace(minute=25)
    window_end = target
    results = {
        "000001": parse_qmt_announcement_frame(
            stock_code="000001",
            qmt_code="000001.SZ",
            frame=_frame("000001", f"{target.isoformat()} 17:50:00"),
            fact_cutoff_at=cutoff,
            window_start=window_start,
        ),
        "430001": [],
    }
    batch_id = f"qmt-ann-{target.strftime('%Y%m%d')}T182000-existing"
    root, entries = build_batch_root(
        batch_id=batch_id,
        fact_cutoff_at=cutoff,
        received_at=received,
        window_start=window_start,
        window_end=window_end,
        catalog=catalog,
        results=results,
    )
    _publish_batch(
        engine,
        batch_id=batch_id,
        batch_root_hash=root,
        entries=entries,
        fact_cutoff_at=cutoff,
        received_at=received,
        window_start=window_start,
        window_end=window_end,
        catalog=catalog,
        results=results,
    )
    return batch_id, root


@pytest.mark.parametrize(
    ("decision_at", "available"),
    [
        ("2026-08-25 22:20:00", True),
        ("2026-08-25 18:24:00", False),
    ],
)
def test_reader_time_does_not_expire_a_timely_complete_announcement_capture(
    decision_at, available,
):
    engine = _engine()
    batch_id, root = _install_complete_announcement_batch(engine)
    options = {
        "codes": ["000001", "430001"],
        "decision_at": decision_at,
        "window_start": "2026-08-11",
        "window_end": "2026-08-25",
    }
    if not available:
        with pytest.raises(QMTAnnouncementBlocked):
            validate_complete_qmt_announcement_batch(engine, **options)
        return

    proof = validate_complete_qmt_announcement_batch(engine, **options)
    assert proof["batch_id"] == batch_id
    assert proof["batch_root_hash"] == root
    for code in options["codes"]:
        append_source_coverage(
            engine,
            fact_kind="finance",
            stock_code=code,
            window_start="1900-01-01",
            window_end="2026-08-25",
            known_at="2026-08-25 18:24:00",
            covered_through_at="2026-08-25 18:24:00",
            watermark_kind="CAPTURED_AT",
            watermark_evidence={"provider": "test.finance"},
            source_rows=[],
            fact_bindings=[],
            source="test.finance",
            batch_id="finance-20260825",
        )
    common = resolve_common_fact_cutoff(
        engine,
        codes=options["codes"],
        decision_at=decision_at,
        finance_start_date="1900-01-01",
        finance_end_date="2026-08-25",
        event_start_date=options["window_start"],
        event_end_date=options["window_end"],
        require_qmt_event_batch=True,
    )
    assert common["status"] == "AVAILABLE", common.get("reason")
    events = load_event_facts(
        engine,
        codes=options["codes"],
        decision_at=decision_at,
        fact_cutoff_at=common["fact_cutoff_at"],
        start_date=options["window_start"],
        end_date=options["window_end"],
        require_qmt_complete_batch=True,
    )
    assert events.status_for("000001") == "AVAILABLE"
    assert events.status_for("430001") == "AVAILABLE"
    assert len(events.facts["000001"]) == 1
    assert events.facts["430001"] == []
    with pytest.raises(QMTAnnouncementBlocked):
        validate_complete_qmt_announcement_batch(
            engine,
            **{**options, "decision_at": "2026-08-26 22:20:00", "window_end": "2026-08-26"},
        )


def test_deploy_read_only_mode_validates_existing_closed_day_batch():
    engine = _engine()
    batch_id, root = _install_complete_announcement_batch(engine)
    with engine.connect() as connection:
        before = connection.execute(
            text(f"SELECT COUNT(*) FROM {SOURCE_COVERAGE_TABLE}")
        ).scalar_one()

    observed_statements = []

    def observe(_conn, _cursor, statement, _params, _context, _many):
        observed_statements.append(str(statement).strip())

    event.listen(engine, "before_cursor_execute", observe)
    try:
        proof = validate_existing_complete_qmt_announcement_batch(
            engine,
            window_days=30,
            now=datetime(2026, 8, 25, 18, 30),
            expected_trade_date="2026-08-25",
            validation_run_uid="1" * 32,
            validation_build_sha="2" * 40,
        )
    finally:
        event.remove(engine, "before_cursor_execute", observe)

    with engine.connect() as connection:
        after = connection.execute(
            text(f"SELECT COUNT(*) FROM {SOURCE_COVERAGE_TABLE}")
        ).scalar_one()
    assert before == after == 2
    assert observed_statements
    assert all(
        statement.upper().startswith("SELECT")
        for statement in observed_statements
    )
    assert proof["status"] == "COMPLETE"
    assert proof["mode"] == "validate-existing-complete-batch"
    assert proof["trade_date"] == "2026-08-25"
    assert proof["window_start"] == "2026-07-26"
    assert proof["window_end"] == "2026-08-25"
    assert proof["batch_id"] == batch_id
    assert proof["batch_root_hash"] == root
    assert proof["source"] == "qmt.announcement"
    assert proof["funding_eligible"] is True
    assert proof["stock_count"] == proof["coverage_count"] == 2
    assert proof["database_writes"] is False
    assert proof["automatic_real_order_submission"] is False
    assert proof["real_order_authority"] is False
    assert validate_existing_task_result(
        proof,
        0,
        expected_trade_date="2026-08-25",
        expected_scheduler_run_uid="1" * 32,
        expected_build_sha="2" * 40,
    ) == "complete"
    with pytest.raises(ValueError, match="read-only result mode differs"):
        validate_existing_task_result(
            {**proof, "database_writes": True},
            0,
            expected_trade_date="2026-08-25",
        )
    with pytest.raises(ValueError, match="COMPLETE result differs"):
        validate_existing_task_result(
            {**proof, "stock_count": True, "coverage_count": True},
            0,
            expected_trade_date="2026-08-25",
        )
    with pytest.raises(ValueError, match="COMPLETE result differs"):
        validate_existing_task_result(
            {**proof, "calendar_batch_id": 20260825},
            0,
            expected_trade_date="2026-08-25",
        )


def test_read_only_recovery_accepts_exact_older_authoritative_session():
    engine = _engine()
    batch_id, root = _install_complete_announcement_batch(
        engine,
        target_date="2026-08-25",
        authoritative_target_date="2026-08-26",
    )

    proof = validate_existing_complete_qmt_announcement_batch(
        engine,
        window_days=30,
        now=datetime(2026, 8, 26, 18, 30),
        expected_trade_date="2026-08-25",
    )

    assert proof["trade_date"] == "2026-08-25"
    assert proof["batch_id"] == batch_id
    assert proof["batch_root_hash"] == root
    assert proof["window_start"] == "2026-07-26"
    assert proof["window_end"] == "2026-08-25"
    assert proof["database_writes"] is False


def test_read_only_recovery_rejects_unproven_historical_session():
    engine = _engine()
    _install_complete_announcement_batch(engine, target_date="2026-08-25")

    with pytest.raises(QMTAnnouncementBlocked) as exc:
        validate_existing_complete_qmt_announcement_batch(
            engine,
            window_days=30,
            now=datetime(2026, 8, 25, 18, 30),
            expected_trade_date="2026-08-23",
        )
    assert exc.value.reason_code == (
        "QMT_ANNOUNCEMENT_AUTHORITATIVE_CALENDAR_UNAVAILABLE"
    )


def test_validate_existing_uses_cninfo_after_proven_legacy_empty_qmt(
    monkeypatch,
):
    from tools import sync_qmt_announcement_pit as sync_tool

    engine = _engine()
    fixture = _install_legacy_empty_qmt_with_candidate_cninfo(engine)
    strict_validator = sync_tool.validate_complete_qmt_announcement_batch
    calls: list[str] = []

    def validate(_engine, *, source, **kwargs):
        calls.append(source)
        if source == QMT_ANNOUNCEMENT_SOURCE:
            return strict_validator(_engine, source=source, **kwargs)
        assert source == CNINFO_ANNOUNCEMENT_SOURCE
        return {
            "status": "COMPLETE",
            "source": source,
            "primary_source": QMT_ANNOUNCEMENT_SOURCE,
            "fallback_reason": (
                "QMT_ANNOUNCEMENT_FULL_MARKET_ALL_EMPTY_UNPROVEN"
            ),
            "batch_id": fixture["batch_id"],
            "catalog_batch_id": fixture["catalog"].batch_id,
            "catalog_manifest_hash": fixture["catalog"].manifest_hash,
            "catalog_member_set_hash": fixture["catalog"].member_set_hash,
            "catalog_member_count": len(fixture["catalog"].codes),
            "window_start": fixture["window_start"].isoformat(),
            "window_end": fixture["target"].isoformat(),
            "fact_cutoff_at": fixture["fact_cutoff_at"].isoformat(),
            "decision_at": fixture["received_at"].isoformat(),
            "received_at": fixture["received_at"].isoformat(),
            "batch_root_hash": "e" * 64,
        }

    monkeypatch.setattr(
        sync_tool, "validate_complete_qmt_announcement_batch", validate
    )

    proof = validate_existing_complete_qmt_announcement_batch(
        engine,
        window_days=30,
        now=datetime(2026, 8, 25, 18, 30),
        expected_trade_date="2026-08-25",
    )

    assert calls == [QMT_ANNOUNCEMENT_SOURCE, CNINFO_ANNOUNCEMENT_SOURCE]
    assert proof["source"] == CNINFO_ANNOUNCEMENT_SOURCE
    assert proof["batch_id"] == fixture["batch_id"]
    assert proof["fallback_reason"] == (
        "QMT_ANNOUNCEMENT_FULL_MARKET_ALL_EMPTY_UNPROVEN"
    )


def test_validate_existing_does_not_hide_other_malformed_empty_qmt(
    monkeypatch,
):
    from tools import sync_qmt_announcement_pit as sync_tool

    engine = _engine()
    _install_legacy_empty_qmt_with_candidate_cninfo(engine)
    calls: list[str] = []

    def validate(_engine, *, source, **_kwargs):
        calls.append(source)
        raise QMTAnnouncementBlocked(
            "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND", "ValueError"
        )

    monkeypatch.setattr(
        sync_tool, "validate_complete_qmt_announcement_batch", validate
    )

    with pytest.raises(QMTAnnouncementBlocked) as exc:
        validate_existing_complete_qmt_announcement_batch(
            engine,
            window_days=30,
            now=datetime(2026, 8, 25, 18, 30),
            expected_trade_date="2026-08-25",
        )

    assert exc.value.reason_code == "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND"
    assert exc.value.detail == "ValueError"
    assert calls == [QMT_ANNOUNCEMENT_SOURCE]


def test_deploy_read_only_mode_rejects_batch_from_previous_date():
    engine = _engine()
    _install_complete_announcement_batch(
        engine,
        target_date="2026-08-24",
        authoritative_target_date="2026-08-25",
    )

    with pytest.raises(QMTAnnouncementBlocked) as exc:
        validate_existing_complete_qmt_announcement_batch(
            engine,
            window_days=30,
            now=datetime(2026, 8, 25, 18, 30),
            expected_trade_date="2026-08-25",
        )
    assert exc.value.reason_code == (
        "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND"
    )


@pytest.mark.parametrize("has_exposure_risk_batch", [False, True])
def test_latest_closed_target_missing_batch_enters_historical_lookup(
    monkeypatch, has_exposure_risk_batch,
):
    from tools import sync_qmt_announcement_pit as announcement_tool

    engine = _engine()
    _install_authoritative_calendar(
        engine,
        target_date="2026-09-02",
        start_date="2026-08-03",
    )
    if has_exposure_risk_batch:
        _insert_existing_coverage_envelope(
            engine,
            source=CNINFO_ANNOUNCEMENT_SOURCE,
            batch_id="exposure-risk-" + "c" * 48,
            codes=("000001",),
            fact_cutoff_at=datetime(2026, 9, 3, 1, 30),
            received_at=datetime(2026, 9, 3, 1, 31),
            window_start=date(2026, 8, 31),
            window_end=date(2026, 9, 3),
            event_count=1,
        )
    catalog = AnnouncementCatalog(
        batch_id="catalog-20260902",
        manifest_hash="1" * 64,
        member_set_hash="2" * 64,
        codes=("000001",),
        qmt_by_code={"000001": "000001.SZ"},
    )
    observed = []
    monkeypatch.setattr(
        announcement_tool,
        "_load_historical_reconstruction_authority",
        lambda *_args, **_kwargs: (catalog, {}),
    )

    def historical(*_args, **_kwargs):
        observed.append(_kwargs["expected_trade_date"])
        raise QMTAnnouncementBlocked(
            "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND", "no-common-batch"
        )

    monkeypatch.setattr(
        announcement_tool,
        "validate_complete_historical_reconstruction_batch",
        historical,
    )
    with pytest.raises(QMTAnnouncementBlocked) as exc:
        validate_existing_complete_qmt_announcement_batch(
            engine,
            window_days=30,
            now=datetime(2026, 9, 3, 13, 0),
            expected_trade_date="2026-09-02",
        )
    assert exc.value.detail == "no-common-batch"
    assert observed == [date(2026, 9, 2)]


def test_missing_historical_batch_skips_unrelated_live_coverage_payloads():
    engine = _engine()
    _insert_existing_coverage_envelope(
        engine,
        source=CNINFO_ANNOUNCEMENT_SOURCE,
        batch_id="exposure-risk-" + "c" * 48,
        codes=("000001", "000002"),
        fact_cutoff_at=datetime(2026, 11, 7, 1, 30),
        received_at=datetime(2026, 11, 7, 1, 31),
        window_start=date(2026, 11, 4),
        window_end=date(2026, 11, 7),
        event_count=1,
    )
    coverage_reads = []

    def observe(_conn, _cursor, statement, _params, _context, _many):
        if SOURCE_COVERAGE_TABLE in statement:
            coverage_reads.append(statement)

    event.listen(engine, "before_cursor_execute", observe)
    with pytest.raises(QMTAnnouncementBlocked) as exc:
        validate_complete_historical_reconstruction_batch(
            engine,
            codes=("000001", "000002"),
            decision_at=datetime(2026, 11, 7, 1, 40),
            window_start=date(2026, 10, 7),
            window_end=date(2026, 11, 6),
        )

    assert exc.value.reason_code == "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND"
    assert exc.value.detail == "no-common-batch"
    assert len(coverage_reads) == 1
    assert "SELECT *" not in coverage_reads[0]


def test_full_market_publish_batches_empty_coverage_and_preserves_revision_chain(monkeypatch):
    from server.common import qmt_announcement_pit
    from server.common.qmt_announcement_pit import _publish_batch, build_batch_root

    engine = _engine()
    codes = [f"{number:06d}" for number in range(1, 206)]
    catalog = _catalog(*[(code, f"{code}.SZ") for code in codes])
    results = {code: [] for code in codes}
    first_cutoff = datetime(2026, 9, 2, 18, 20)
    coverage_reads = []
    coverage_inserts = []
    # A fixed remote round-trip budget is enough for these batches, but not for
    # one SELECT and one INSERT per security as in the former publisher.
    def clock():
        return len(coverage_reads) + len(coverage_inserts)

    monkeypatch.setattr(qmt_announcement_pit, "monotonic", clock)

    @event.listens_for(engine, "before_cursor_execute")
    def observe(connection, cursor, statement, parameters, context, executemany):
        if "st_pit_source_coverage" in statement:
            if statement.startswith("SELECT"):
                coverage_reads.append(statement)
            if statement.startswith("INSERT"):
                coverage_inserts.append(len(parameters) if executemany else 1)

    def publish(cutoff, *, round_trip_budget=24):
        batch_id = f"qmt-ann-{cutoff:%Y%m%dT%H%M%S}-bulk"
        arguments = dict(
            batch_id=batch_id, fact_cutoff_at=cutoff,
            received_at=cutoff + timedelta(minutes=1),
            window_start=date(2026, 8, 3), window_end=date(2026, 9, 2),
            catalog=catalog, results=results,
        )
        root, entries = build_batch_root(**arguments)
        return _publish_batch(
            engine, batch_root_hash=root, entries=entries,
            deadline_monotonic=clock() + round_trip_budget, **arguments,
        )[0]

    with pytest.raises(QMTAnnouncementBlocked, match="db-"):
        publish(first_cutoff, round_trip_budget=4)
    assert coverage_inserts, "the deadline must interrupt a partially written transaction"
    with engine.connect() as connection:
        assert connection.execute(text(f"SELECT COUNT(*) FROM {SOURCE_COVERAGE_TABLE}")).scalar_one() == 0
    coverage_reads.clear()
    coverage_inserts.clear()
    first = publish(first_cutoff)
    assert len(first) == len(codes)
    assert coverage_inserts == [100, 100, 5]
    assert len(coverage_reads) == 6
    coverage_reads.clear()
    coverage_inserts.clear()
    assert publish(first_cutoff) == first
    assert coverage_inserts == []
    assert len(coverage_reads) == 6

    second = publish(first_cutoff + timedelta(minutes=5))
    assert second != first
    with engine.connect() as connection:
        rows = connection.execute(text(
            "SELECT stock_code, coverage_id, supersedes_coverage_id, result_count "
            "FROM st_pit_source_coverage WHERE revision_no = 2 ORDER BY stock_code"
        )).all()
    assert rows == list(zip(codes, second, first, [0] * len(codes), strict=True))


def test_atomic_publish_never_reports_false_no_write_after_commit():
    from server.common.qmt_announcement_pit import _publish_batch, build_batch_root

    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"), ("430001", "430001.BJ"))
    results = {code: [] for code in catalog.codes}
    cutoff = datetime(2026, 9, 2, 18, 20)
    received = datetime(2026, 9, 2, 18, 21)
    batch_id = "qmt-ann-20260902T182000-postcommit"
    root, entries = build_batch_root(
        batch_id=batch_id,
        fact_cutoff_at=cutoff,
        received_at=received,
        window_start=date(2026, 8, 3),
        window_end=date(2026, 9, 2),
        catalog=catalog,
        results=results,
    )
    checks = iter((received, received, received))

    def now_fn():
        try:
            return next(checks)
        except StopIteration as exc:
            raise AssertionError("postcommit deadline check is unsafe") from exc

    coverage_ids, publish_checked_at = _publish_batch(
        engine,
        batch_id=batch_id,
        batch_root_hash=root,
        entries=entries,
        fact_cutoff_at=cutoff,
        received_at=received,
        window_start=date(2026, 8, 3),
        window_end=date(2026, 9, 2),
        catalog=catalog,
        results=results,
        deadline_at=received + timedelta(seconds=1),
        now_fn=now_fn,
    )
    assert len(coverage_ids) == len(catalog.codes)
    assert publish_checked_at == received


@pytest.mark.parametrize("failure_phase", ["coverage_write", "commit", None])
def test_publisher_cleanup_preserves_write_failure_and_commit_outcome(
    monkeypatch, failure_phase,
):
    from sqlalchemy.exc import OperationalError

    from server.common import pit_facts, qmt_announcement_pit as announcement

    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"))
    results = {"000001": []}
    cutoff = datetime(2026, 11, 6, 18, 20)
    received = cutoff + timedelta(minutes=1)
    start, end = date(2026, 10, 7), cutoff.date()
    batch_id = "qmt-ann-publish-failure"
    root, entries = announcement.build_batch_root(
        batch_id=batch_id, fact_cutoff_at=cutoff, received_at=received,
        window_start=start, window_end=end, catalog=catalog, results=results,
    )

    cleanup_calls = []
    append_coverages = pit_facts.append_source_coverages
    append_events = pit_facts.append_event_revisions

    def db_error(errno):
        return OperationalError("untrusted statement", {}, Exception(errno, "private details"))

    def append_coverage_then_maybe_fail(connection, arguments):
        receipts = append_coverages(connection.native, arguments)
        if failure_phase == "coverage_write":
            raise db_error(1213)
        return receipts

    class CommitAcknowledgementLost:
        def __init__(self, transaction):
            self.transaction = transaction

        def __getattr__(self, name):
            return getattr(self.transaction, name)

        def __enter__(self):
            self.transaction.__enter__()
            return self

        def __exit__(self, exc_type, exc, traceback):
            if exc_type is not None:
                return self.transaction.__exit__(exc_type, exc, traceback)
            self.commit()

        def commit(self):
            self.transaction.commit()
            raise db_error(2013)

    class MysqlSession:
        dialect = SimpleNamespace(name="mysql")

        def __init__(self, native):
            self.native = native
            self.invalidated = False

        def __getattr__(self, name):
            return getattr(self.native, name)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return self.native.__exit__(*exc)

        def begin(self):
            transaction = self.native.begin()
            if failure_phase == "commit":
                return CommitAcknowledgementLost(transaction)
            return transaction

        def execute(self, statement):
            if "GET_LOCK" in str(statement):
                return self.native.execute(text("SELECT 1"))
            assert "RELEASE_LOCK" in str(statement)
            cleanup_calls.append("release")
            raise db_error(2006)

        def invalidate(self):
            self.invalidated = True
            cleanup_calls.append("invalidate")

    monkeypatch.setattr(announcement, "_assert_pit_fact_schema_prepared", lambda _engine: None)
    monkeypatch.setattr(pit_facts, "append_source_coverages", append_coverage_then_maybe_fail)
    monkeypatch.setattr(
        pit_facts, "append_event_revisions",
        lambda connection, *args, **kwargs: append_events(connection.native, *args, **kwargs),
    )
    publication_engine = SimpleNamespace(connect=lambda: MysqlSession(engine.connect()))
    arguments = dict(
        batch_id=batch_id, batch_root_hash=root, entries=entries,
        fact_cutoff_at=cutoff, received_at=received, window_start=start, window_end=end,
        catalog=catalog, results=results, now_fn=lambda: received,
    )

    if failure_phase is None:
        coverage_ids, _ = announcement._publish_batch(publication_engine, **arguments)
        assert len(coverage_ids) == 1
    else:
        with pytest.raises(QMTAnnouncementBlocked) as caught:
            announcement._publish_batch(publication_engine, **arguments)
        detail = caught.value.detail
        assert f"db_phase={failure_phase}" in detail
        if failure_phase == "coverage_write":
            assert caught.value.reason_code == "QMT_ANNOUNCEMENT_PUBLISH_DATABASE_ERROR"
            assert "mysql_errno=1213" in detail
            assert "commit_state=not_committed" in detail
        else:
            assert caught.value.reason_code == "QMT_ANNOUNCEMENT_PUBLISH_COMMIT_UNKNOWN"
            assert "mysql_errno=2013" in detail
            assert "commit_state=unknown" in detail
        assert "private details" not in detail
        assert "untrusted statement" not in detail

    assert cleanup_calls == ["release", "invalidate"]
    with engine.connect() as connection:
        coverage_count = connection.execute(
            text(f"SELECT COUNT(*) FROM {SOURCE_COVERAGE_TABLE} WHERE batch_id=:batch"),
            {"batch": batch_id},
        ).scalar_one()
    assert coverage_count == (0 if failure_phase == "coverage_write" else 1)


@pytest.mark.parametrize("publish_delay_seconds", [2, 1501])
def test_live_capture_receipt_stays_valid_when_database_publication_takes_time(
    monkeypatch, tmp_path, publish_delay_seconds,
):
    from server.common.qmt_announcement_pit import validate_task_result

    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"))
    _patch_catalog(monkeypatch, catalog)
    cutoff = datetime(2026, 8, 25, 18, 20)
    received = cutoff + timedelta(minutes=5)
    clock = _Clock(cutoff, received)
    writes_observed = []

    def advance_publication_clock(
        connection, cursor, statement, parameters, context, executemany,
    ):
        if (
            statement.lstrip().upper().startswith("INSERT")
            and SOURCE_COVERAGE_TABLE in statement
        ):
            writes_observed.append(statement)
            clock.last = received + timedelta(seconds=publish_delay_seconds)

    event.listen(engine, "after_cursor_execute", advance_publication_clock)
    try:
        result = synchronize_qmt_announcements(
            engine,
            xtdata=_XtData({"000001.SZ": _frame("000001")}),
            checkpoint_root=tmp_path,
            now_fn=clock,
        )
    finally:
        event.remove(engine, "after_cursor_execute", advance_publication_clock)

    assert writes_observed
    with engine.connect() as connection:
        coverage = connection.execute(text(
            f"SELECT known_at, received_at FROM {SOURCE_COVERAGE_TABLE}"
        )).mappings().all()
        event_count = connection.execute(text(
            f"SELECT COUNT(*) FROM {EVENT_REVISION_TABLE}"
        )).scalar_one()

    assert validate_task_result(result, 0) == "complete"
    assert result["capture_seconds"] == 300
    assert datetime.fromisoformat(result["received_at"]) == received
    assert len(coverage) == event_count == 1
    assert datetime.fromisoformat(str(coverage[0]["known_at"])) == received
    assert datetime.fromisoformat(str(coverage[0]["received_at"])) == received


def test_deploy_read_only_mode_maps_weekend_to_frozen_friday():
    engine = _engine()
    batch_id, _ = _install_complete_announcement_batch(
        engine, target_date="2026-08-28"
    )

    proof = validate_existing_complete_qmt_announcement_batch(
        engine,
        window_days=30,
        now=datetime(2026, 8, 29, 9, 30),
        expected_trade_date="2026-08-28",
    )

    assert proof["trade_date"] == "2026-08-28"
    assert proof["batch_id"] == batch_id
    assert proof["database_writes"] is False


def test_weekend_recovery_keeps_friday_trade_date_and_real_saturday_batch_time():
    engine = _engine()
    batch_id, _ = _install_complete_announcement_batch(
        engine,
        target_date="2026-08-29",
        authoritative_target_date="2026-08-28",
        coverage_target_date="2026-08-28",
    )

    proof = validate_existing_complete_qmt_announcement_batch(
        engine,
        window_days=30,
        now=datetime(2026, 8, 29, 18, 30),
        expected_trade_date="2026-08-28",
        validation_run_uid="1" * 32,
        validation_build_sha="2" * 40,
    )

    assert proof["trade_date"] == "2026-08-28"
    assert proof["batch_id"] == batch_id
    assert proof["fact_cutoff_at"].startswith("2026-08-29T18:20:00")
    assert proof["received_at"].startswith("2026-08-29T18:25:00")
    assert proof["window_start"] == "2026-07-29"
    assert proof["window_end"] == "2026-08-29"
    assert validate_existing_task_result(
        proof,
        0,
        expected_trade_date="2026-08-28",
        expected_scheduler_run_uid="1" * 32,
        expected_build_sha="2" * 40,
    ) == "complete"

    with pytest.raises(QMTAnnouncementBlocked):
        validate_complete_qmt_announcement_batch(
            engine,
            codes=["000001", "430001"],
            decision_at="2026-08-28 16:05:00",
            fact_cutoff_at="2026-08-28 16:05:00",
            window_start="2026-07-29",
            window_end="2026-08-28",
        )


def test_second_daily_qmt_batch_validates_the_complete_coverage_chain():
    from server.common.qmt_announcement_pit import (
        _publish_batch,
        build_batch_root,
    )

    engine = _engine()
    catalog = _install_catalog(
        engine,
        _catalog(("000001", "000001.SZ")),
    )
    window_start = datetime(2026, 7, 26).date()
    window_end = datetime(2026, 8, 25).date()
    results = {
        "000001": parse_qmt_announcement_frame(
            stock_code="000001",
            qmt_code="000001.SZ",
            frame=_frame("000001", "2026-08-25 17:50:00"),
            fact_cutoff_at=datetime(2026, 8, 25, 18, 0),
            window_start=window_start,
        )
    }
    for suffix, cutoff, received in (
        ("first", datetime(2026, 8, 25, 18, 0), datetime(2026, 8, 25, 18, 5)),
        ("second", datetime(2026, 8, 25, 18, 20), datetime(2026, 8, 25, 18, 25)),
    ):
        batch_id = f"qmt-ann-20260825-{suffix}"
        root, entries = build_batch_root(
            batch_id=batch_id,
            fact_cutoff_at=cutoff,
            received_at=received,
            window_start=window_start,
            window_end=window_end,
            catalog=catalog,
            results=results,
        )
        _publish_batch(
            engine,
            batch_id=batch_id,
            batch_root_hash=root,
            entries=entries,
            fact_cutoff_at=cutoff,
            received_at=received,
            window_start=window_start,
            window_end=window_end,
            catalog=catalog,
            results=results,
        )
    append_source_coverage(
        engine,
        fact_kind="finance",
        stock_code="000001",
        window_start="1900-01-01",
        window_end="2026-08-25",
        known_at="2026-08-25 18:24:00",
        covered_through_at="2026-08-25 18:24:00",
        watermark_kind="CAPTURED_AT",
        watermark_evidence={"provider": "test.finance"},
        source_rows=[],
        fact_bindings=[],
        source="test.finance",
        batch_id="finance-20260825",
    )

    resolved = resolve_common_fact_cutoff(
        engine,
        codes=["000001"],
        decision_at="2026-08-25 18:30:00",
        finance_start_date="1900-01-01",
        finance_end_date="2026-08-25",
        event_start_date="2026-08-11",
        event_end_date="2026-08-25",
        require_qmt_event_batch=True,
    )
    assert resolved["status"] == "AVAILABLE"
    event_receipt = next(
        item for item in resolved["receipts"]
        if item["fact_kind"] == "event"
    )
    assert event_receipt["batch_id"] == "qmt-ann-20260825-second"


def test_candidate_discovery_bounds_known_at_below_to_avoid_full_history_scan():
    """Reproduce production candidate-discovery timeout when prior batches fill the covering index."""
    from server.common.pit_source_coverage_index import PIT_SOURCE_COVERAGE_DATE_INDEX_NAME
    from server.common.qmt_announcement_pit import _publish_batch, build_batch_root

    engine = _engine()
    catalog = _install_catalog(engine, _catalog(("000001", "000001.SZ"), ("600519", "600519.SH")))
    cutoff = datetime(2026, 8, 25, 18, 20)
    received = cutoff + timedelta(minutes=5)
    start = cutoff.date() - timedelta(days=30)
    results = {
        "000001": parse_qmt_announcement_frame(
            stock_code="000001", qmt_code="000001.SZ",
            frame=_frame("000001", "2026-08-25 17:50:00"), fact_cutoff_at=cutoff, window_start=start,
        ),
        "600519": [],
    }
    batch_id = "qmt-ann-20260825T182000-bounded-lower"
    root, entries = build_batch_root(
        batch_id=batch_id, fact_cutoff_at=cutoff, received_at=received,
        window_start=start, window_end=cutoff.date(), catalog=catalog, results=results,
    )
    _publish_batch(
        engine, batch_id=batch_id, batch_root_hash=root, entries=entries,
        fact_cutoff_at=cutoff, received_at=received,
        window_start=start, window_end=cutoff.date(), catalog=catalog, results=results,
    )
    # Seed 4,000 historical QUERY_CUTOFF rows before target date and build the
    # exact covering index; an unbounded known_at<=:decision_at scan visits all of them.
    with engine.begin() as connection:
        connection.execute(text(
            f"CREATE INDEX IF NOT EXISTS {PIT_SOURCE_COVERAGE_DATE_INDEX_NAME} "
            f"ON {SOURCE_COVERAGE_TABLE} "
            "(fact_kind,source,watermark_kind,known_at,batch_id,stock_code,"
            "received_at,covered_through_at,window_start,window_end,coverage_status,result_count)"
        ))
        template = dict(connection.execute(text(
            f"SELECT * FROM {SOURCE_COVERAGE_TABLE} LIMIT 1"
        )).mappings().one())
        old_rows = [
            {
                **template,
                "coverage_id": f"{i:064x}",
                "scope_hash": f"1{i:063x}",
                "coverage_fingerprint_hash": f"2{i:063x}",
                "batch_id": f"qmt-ann-old-{i // 2}",
                "stock_code": "000001" if i % 2 == 0 else "600519",
                "known_at": f"2026-08-{(i % 20) + 1:02d} 18:00:00",
                "received_at": f"2026-08-{(i % 20) + 1:02d} 18:00:00",
                "covered_through_at": f"2026-08-{(i % 20) + 1:02d} 17:55:00",
                "window_start": "2026-07-01",
                "window_end": "2026-08-20",
                "result_count": 0,
                "payload_json": "{}",
            }
            for i in range(4000)
        ]
        cols = ",".join(template)
        vals = ",".join(":" + c for c in template)
        connection.execute(text(
            f"INSERT INTO {SOURCE_COVERAGE_TABLE} ({cols}) VALUES ({vals})"
        ), old_rows)

    def _run_with_step_counter(sql_text, params):
        with engine.connect() as conn:
            dbapi = conn.connection.driver_connection
            steps = {"n": 0}
            def _count():
                steps["n"] += 1
                return 0
            dbapi.set_progress_handler(_count, 1)
            try:
                rows = conn.execute(text(sql_text), params).tuples().all()
            finally:
                dbapi.set_progress_handler(None, 0)
            return rows, steps["n"]

    unbounded_rows, unbounded_steps = _run_with_step_counter(
        f"SELECT batch_id, stock_code, known_at FROM {SOURCE_COVERAGE_TABLE} "
        f"INDEXED BY {PIT_SOURCE_COVERAGE_DATE_INDEX_NAME} "
        "WHERE fact_kind='event' AND source=:source AND watermark_kind='QUERY_CUTOFF' "
        "AND known_at<=:decision_at AND received_at<=:decision_at "
        "AND coverage_status='COMPLETE' AND window_start<=:window_start AND window_end>=:window_end",
        {"source": QMT_ANNOUNCEMENT_SOURCE, "decision_at": received, "window_start": start, "window_end": cutoff.date()},
    )
    bounded_rows, bounded_steps = _run_with_step_counter(
        f"SELECT batch_id, stock_code, known_at FROM {SOURCE_COVERAGE_TABLE} "
        f"INDEXED BY {PIT_SOURCE_COVERAGE_DATE_INDEX_NAME} "
        "WHERE fact_kind='event' AND source=:source AND watermark_kind='QUERY_CUTOFF' "
        "AND known_at>=:known_from AND known_at<=:decision_at AND received_at<=:decision_at "
        "AND coverage_status='COMPLETE' AND window_start<=:window_start AND window_end>=:window_end",
        {"source": QMT_ANNOUNCEMENT_SOURCE, "known_from": cutoff, "decision_at": received, "window_start": start, "window_end": cutoff.date()},
    )
    assert len(unbounded_rows) == 2 and len(bounded_rows) == 2
    assert unbounded_steps > bounded_steps * 50

    seen_known_from = []
    def _record(_conn, _cursor, sql, params, context, _many):
        if "batch_id, stock_code, known_at" in sql:
            seen_known_from.append(context.compiled_parameters[0].get("known_from"))
    event.listen(engine, "before_cursor_execute", _record)
    try:
        proof_with_cutoff = validate_complete_qmt_announcement_batch(
            engine, codes=catalog.codes, decision_at=received, fact_cutoff_at=cutoff,
            window_start=start, window_end=cutoff.date(), source=QMT_ANNOUNCEMENT_SOURCE,
        )
        proof_without_cutoff = validate_complete_qmt_announcement_batch(
            engine, codes=catalog.codes, decision_at=received, fact_cutoff_at=None,
            window_start=start, window_end=cutoff.date(), source=QMT_ANNOUNCEMENT_SOURCE,
        )
    finally:
        event.remove(engine, "before_cursor_execute", _record)
    assert proof_with_cutoff["batch_id"] == batch_id
    assert proof_without_cutoff["batch_id"] == batch_id
    assert seen_known_from == [cutoff, datetime.combine(cutoff.date(), datetime.min.time())]


def test_validate_complete_qmt_announcement_batch_uses_pk_order_and_bounded_batch(
    monkeypatch, tmp_path,
):
    from server.common import qmt_announcement_pit as qap

    engine = _engine()
    catalog = _install_catalog(engine, _catalog(
        ("000001", "000001.SZ"),
        ("000002", "000002.SZ"),
        ("600000", "600000.SH"),
    ))
    _patch_catalog(monkeypatch, catalog)
    cutoff = datetime(2026, 8, 25, 18, 20)
    received = datetime(2026, 8, 25, 18, 21)
    sync_result = synchronize_qmt_announcements(
        engine,
        xtdata=_XtData({
            "000001.SZ": _frame("000001"),
            "000002.SZ": _frame("000002"),
            "600000.SH": _frame("600000"),
        }),
        checkpoint_root=tmp_path,
        now_fn=_Clock(cutoff, received),
    )
    assert sync_result["status"] == "COMPLETE"

    observed = []
    original_loader = qap._load_live_announcement_batch_rows

    def _recording_loader(*args, **kwargs):
        observed.append((kwargs.get("order_by_primary_key"), kwargs.get("batch_size")))
        yield from original_loader(*args, **kwargs)

    monkeypatch.setattr(qap, "_load_live_announcement_batch_rows", _recording_loader)
    proof = validate_complete_qmt_announcement_batch(
        engine,
        codes=catalog.codes,
        decision_at=received,
        fact_cutoff_at=cutoff,
        window_start=date(2026, 8, 1),
        window_end=cutoff.date(),
        source=QMT_ANNOUNCEMENT_SOURCE,
    )
    assert proof["batch_id"] == sync_result["batch_id"]
    assert proof["batch_root_hash"] == sync_result["batch_root_hash"]
    assert observed == [(True, None)]
    engine.dispose()


def test_uncommitted_prepared_retry_reseals_after_newer_interleaved_coverage(
    monkeypatch, tmp_path,
):
    from server.common import qmt_announcement_pit as qap

    engine = _engine()
    catalog = _install_catalog(engine, _catalog(
        ("000001", "000001.SZ"),
        ("000002", "000002.SZ"),
    ))
    _patch_catalog(monkeypatch, catalog)
    cutoff = datetime(2026, 8, 25, 18, 20)
    stale_received = datetime(2026, 8, 25, 18, 30)
    interleaved_known = datetime(2026, 8, 25, 22, 12)
    retry_received = datetime(2026, 8, 26, 0, 15)
    frames = {
        "000001.SZ": _frame("000001"),
        "000002.SZ": _frame("000002"),
    }

    def fail_before_commit(*_args, **_kwargs):
        raise QMTAnnouncementBlocked("QMT_ANNOUNCEMENT_PUBLISH_DATABASE_ERROR", "simulated-precommit-failure")

    with monkeypatch.context() as first_attempt:
        first_attempt.setattr(qap, "_publish_batch", fail_before_commit)
        first = synchronize_qmt_announcements(
            engine, xtdata=_XtData(frames), checkpoint_root=tmp_path,
            now_fn=_Clock(cutoff, stale_received),
        )
    assert first["status"] == "DATA_BLOCKED"
    assert first["reason_code"] == "QMT_ANNOUNCEMENT_PUBLISH_DATABASE_ERROR"

    # Interleaved watch appends a newer known_at before the full-market retry runs.
    _insert_existing_coverage_envelope(
        engine,
        source=QMT_ANNOUNCEMENT_SOURCE,
        batch_id="exposure-risk-" + "d" * 48,
        codes=("000001",),
        fact_cutoff_at=datetime(2026, 8, 25, 22, 10),
        received_at=interleaved_known,
        window_start=date(2026, 8, 1),
        window_end=date(2026, 8, 25),
        event_count=1,
    )

    retried = synchronize_qmt_announcements(
        engine, xtdata=_XtData(frames), checkpoint_root=tmp_path,
        now_fn=_Clock(retry_received, retry_received),
    )
    assert retried["status"] == "COMPLETE"
    assert retried["received_at"] == retry_received.isoformat(timespec="microseconds")
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT revision_no, known_at FROM st_pit_source_coverage
            WHERE fact_kind='event' AND stock_code='000001'
            ORDER BY revision_no
        """)).all()
    assert len(rows) == 2
    assert rows[0][1] <= rows[1][1]
    engine.dispose()


def test_v2_delta_only_chain_resets_to_full_baseline_at_max_depth(monkeypatch, tmp_path: Path):
    from server.common import qmt_announcement_pit as core

    engine = _engine()
    catalog = _catalog(("000001", "000001.SZ"))
    _install_catalog(engine, catalog, captured_at="2026-08-24 18:00:00")
    monkeypatch.setattr(core, "ANNOUNCEMENT_INCREMENTAL_MAX_CHAIN_DEPTH", 2)

    day1 = _XtData({"000001.SZ": _frame("000001", "2026-08-20 10:00:00").assign(announcement_id="A-d1")})
    first = synchronize_qmt_announcements(
        engine, xtdata=day1, checkpoint_root=tmp_path / "d1",
        now_fn=_Clock(datetime(2026, 8, 24, 18, 20), datetime(2026, 8, 24, 18, 22)),
    )
    assert first["status"] == "COMPLETE" and first["parent_batch_id"] == ""

    day2 = _XtData({"000001.SZ": _frame("000001", "2026-08-25 10:00:00").assign(announcement_id="A-d2")})
    second = synchronize_qmt_announcements(
        engine, xtdata=day2, checkpoint_root=tmp_path / "d2",
        now_fn=_Clock(datetime(2026, 8, 25, 18, 20), datetime(2026, 8, 25, 18, 22)),
    )
    assert second["status"] == "COMPLETE" and second["parent_batch_id"] == first["batch_id"]
    assert second["event_count"] == 1

    # On 2026-08-28 (overlap_days=3 -> capture_start=2026-08-25), day1 (08-24) is outside
    # the overlap window and day2 (08-25) reaches max chain depth (1 + 1 >= 2),
    # so publisher must anchor a fresh FULL_BASELINE.
    day3 = _XtData({"000001.SZ": pd.concat([
        _frame("000001", "2026-08-20 10:00:00").assign(announcement_id="A-d1"),
        _frame("000001", "2026-08-25 10:00:00").assign(announcement_id="A-d2"),
        _frame("000001", "2026-08-28 10:00:00").assign(announcement_id="A-d3"),
    ], ignore_index=True)})
    third = synchronize_qmt_announcements(
        engine, xtdata=day3, checkpoint_root=tmp_path / "d3",
        now_fn=_Clock(datetime(2026, 8, 28, 18, 20), datetime(2026, 8, 28, 18, 22)),
    )
    assert third["status"] == "COMPLETE" and third["parent_batch_id"] == ""
    assert third["event_count"] == 3
    engine.dispose()
