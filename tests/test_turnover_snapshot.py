from __future__ import annotations

import json
import os
import stat
from dataclasses import replace
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from threading import Barrier, Lock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine, text

from server.common import turnover_snapshot as turnover_module
from server.common import production_runtime_schema_bundle as bundle
from server.common.analysis_pool_receipt import (
    build_pool_manifest,
    build_turnover_evidence,
    build_upper_limit_evidence,
    validate_turnover_evidence,
)
from server.common.qmt_attestation_contract import expected_stock_set_contract
from server.common.turnover_snapshot import (
    TURNOVER_SNAPSHOT_VERSION,
    PinnedCurlEastmoneyTurnoverCollector,
    TurnoverSnapshotBlocked,
    TurnoverTransportError,
    TurnoverUniverseAuthority,
    build_capture_run,
    collect_turnover_snapshot,
    freeze_qmt_turnover_targets,
    verify_turnover_publication_evidence,
    _historical_qmt_row_matches_capture,
    _revalidate_replayable_turnover_authority,
    load_turnover_universe_authority,
    parse_eastmoney_turnover_response,
    publish_turnover_snapshot,
    recover_completed_turnover_receipt,
    recover_retained_turnover_rows,
)
from server.common.turnover_snapshot_schema import (
    TURNOVER_SNAPSHOT_ROW_TABLE,
    TURNOVER_SNAPSHOT_RUN_TABLE,
    TURNOVER_SNAPSHOT_SCHEMA,
    _expected_trigger_contracts,
    market_field_capture_trigger_ddl_statements,
    privileged_migrate_market_field_capture_schema,
    validate_market_field_capture_immutability,
)
from tools import sync_target_turnover_snapshot as turnover_command


ROOT = Path(__file__).resolve().parents[1]
TARGET_DATE = "2026-08-21"
DECISION_AT = datetime(2026, 8, 27, 18, 50)
CAPTURED_AT = datetime(2026, 8, 27, 18, 40)
HTTP_DATE = "Thu, 27 Aug 2026 10:39:00 GMT"
BUILD_SHA = "a" * 40
BINARY_SHA = "b" * 64


class _OneMappingResult:
    def __init__(self, row):
        self._row = row

    def mappings(self):
        return self

    def one_or_none(self):
        return self._row


class _AuthorityConnection:
    dialect = SimpleNamespace(name="sqlite")

    def __init__(self, row):
        self.row = row

    def execute(self, _statement, _params=None):
        return _OneMappingResult(self.row)


def test_turnover_authority_reuses_attested_no_row_projection(monkeypatch) -> None:
    truth = SimpleNamespace(
        run_id="attestation-run-1",
        run_start_date="2026-03-06",
        run_end_date="2026-08-28",
        catalog_batch_id="catalog-1",
        calendar_batch_id="calendar-1",
        catalog_manifest_hash="1" * 64,
        catalog_member_set_hash="2" * 64,
        requested_sessions=("2026-08-28",),
        attested_row_count=2,
        truth_hash="3" * 64,
        no_row_exception_proof_sha256="4" * 64,
    )
    catalog = SimpleNamespace(
        manifest_hash="1" * 64,
        member_set_hash="2" * 64,
        eligible_codes=lambda _day: ["000001", "301688", "600000"]
    )
    no_row_contract = {"proof_sha256": "4" * 64}
    observed = {}

    monkeypatch.setattr(
        turnover_module, "load_qmt_daily_market_truth", lambda *_a, **_k: truth
    )
    monkeypatch.setattr(
        turnover_module, "load_stock_catalog", lambda *_a, **_k: catalog
    )
    monkeypatch.setattr(
        turnover_module,
        "validated_no_row_exception_contract",
        lambda *_a, **_k: no_row_contract,
    )
    monkeypatch.setattr(
        turnover_module,
        "load_trade_calendar_receipt",
        lambda *_a, **_k: SimpleNamespace(batch_id="calendar-1"),
    )

    def project(**kwargs):
        observed.update(kwargs)
        return {"2026-08-28": ["000001", "600000"]}

    monkeypatch.setattr(turnover_module, "project_catalog_daily_codes", project)
    connection = _AuthorityConnection({
            "start_date": "2026-03-06",
            "end_date": "2026-08-28",
            "tolerance_json": "sealed-manifest",
        })
    connection.dialect = SimpleNamespace(name="mysql")
    catalog_guard = MagicMock()
    calendar_guard = MagicMock()
    monkeypatch.setattr(
        turnover_module, "validate_stock_catalog_immutability", catalog_guard
    )
    monkeypatch.setattr(
        turnover_module, "validate_trade_calendar_immutability", calendar_guard
    )
    authority = load_turnover_universe_authority(
        connection,
        target_date="2026-08-28",
        decision_at="2026-08-30 09:00:00",
        require_triggers=False,
    )

    assert authority.expected_codes == ("000001", "600000")
    assert authority.stock_set_sha256 == expected_stock_set_contract(
        "2026-08-28", authority.expected_codes
    )["stock_set_hash"]
    assert observed["contract"] is no_row_contract
    catalog_guard.assert_not_called()
    calendar_guard.assert_not_called()


def test_turnover_authority_rejects_no_row_proof_relabel(monkeypatch) -> None:
    truth = SimpleNamespace(
        run_id="attestation-run-1",
        run_start_date="2026-03-06",
        run_end_date="2026-08-28",
        catalog_batch_id="catalog-1",
        calendar_batch_id="calendar-1",
        catalog_manifest_hash="1" * 64,
        catalog_member_set_hash="2" * 64,
        requested_sessions=("2026-08-28",),
        attested_row_count=2,
        truth_hash="3" * 64,
        no_row_exception_proof_sha256="4" * 64,
    )
    monkeypatch.setattr(
        turnover_module, "load_qmt_daily_market_truth", lambda *_a, **_k: truth
    )
    monkeypatch.setattr(
        turnover_module,
        "load_stock_catalog",
        lambda *_a, **_k: SimpleNamespace(eligible_codes=lambda _day: []),
    )
    monkeypatch.setattr(
        turnover_module,
        "validated_no_row_exception_contract",
        lambda *_a, **_k: {"proof_sha256": "5" * 64},
    )

    with pytest.raises(TurnoverSnapshotBlocked, match="no-row authority differs"):
        load_turnover_universe_authority(
            _AuthorityConnection({
                "start_date": "2026-03-06",
                "end_date": "2026-08-28",
                "tolerance_json": "tampered-manifest",
            }),
            target_date="2026-08-28",
            decision_at="2026-08-30 09:00:00",
        )


class _TriggerRows:
    def __init__(self, rows):
        self._rows = rows

    def mappings(self):
        return self

    def all(self):
        return list(self._rows)


class _TriggerConnection:
    def __init__(self, rows):
        self.rows = rows

    def execute(self, _statement, _params):
        return _TriggerRows(self.rows)


def _valid_field_capture_trigger_rows():
    return [
        {
            "TRIGGER_NAME": name,
            "EVENT_OBJECT_TABLE": table_name,
            "EVENT_MANIPULATION": event,
            "ACTION_TIMING": "BEFORE",
            "ACTION_STATEMENT": body,
        }
        for name, (table_name, event, body)
        in _expected_trigger_contracts().items()
    ]


def test_market_field_capture_trigger_attestation_is_exact() -> None:
    rows = _valid_field_capture_trigger_rows()
    validate_market_field_capture_immutability(_TriggerConnection(rows))

    with pytest.raises(RuntimeError, match="inventory differs"):
        validate_market_field_capture_immutability(
            _TriggerConnection(rows[:-1])
        )

    changed = [dict(row) for row in rows]
    changed[0]["ACTION_STATEMENT"] = (
        "BEGIN SET NEW.status='COMPLETED'; END"
    )
    with pytest.raises(RuntimeError, match="contract differs"):
        validate_market_field_capture_immutability(
            _TriggerConnection(changed)
        )


def test_market_field_capture_trigger_attestation_uses_behavior_when_hidden(
    monkeypatch,
) -> None:
    connection = _TriggerConnection([])
    calls = []
    monkeypatch.setattr(
        "server.common.turnover_snapshot_schema."
        "_validate_market_field_capture_trigger_behavior",
        lambda received: calls.append(received),
    )

    validate_market_field_capture_immutability(connection)

    assert calls == [connection]


def test_market_field_capture_migration_never_runs_trigger_ddl(
    monkeypatch,
) -> None:
    statements: list[str] = []

    class _Rows:
        def mappings(self):
            return self

        def all(self):
            return []

    class _Connection:
        def execute(self, statement, _params=None):
            statements.append(str(statement))
            return _Rows()

    class _Context:
        def __enter__(self):
            return _Connection()

        def __exit__(self, *_args):
            return False

    class _Engine:
        dialect = type("Dialect", (), {"name": "mysql"})()

        def begin(self):
            return _Context()

    validator_calls: list[bool] = []
    monkeypatch.setattr(
        "server.common.turnover_snapshot_schema.privileged_normalize_mysql_storage",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        "server.common.turnover_snapshot_schema.validate_market_field_capture_runtime",
        lambda _engine, *, connection, require_triggers: (
            validator_calls.append(require_triggers)
        ),
    )

    result = privileged_migrate_market_field_capture_schema(_Engine())

    normalized = [statement.lstrip().upper() for statement in statements]
    assert not any(statement.startswith("DROP TRIGGER") for statement in normalized)
    assert not any(statement.startswith("CREATE TRIGGER") for statement in normalized)
    assert validator_calls == [False]
    assert result["triggers_installed"] is False
    assert len(market_field_capture_trigger_ddl_statements()) == 5

    with pytest.raises(RuntimeError, match="frozen release broker"):
        privileged_migrate_market_field_capture_schema(
            _Engine(),
            install_triggers=True,
        )


def _create_tables(engine) -> None:
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE sm_stock_kline (
              id INTEGER PRIMARY KEY,
              stock_code TEXT NOT NULL,
              trade_date TEXT NOT NULL,
              k_type INTEGER NOT NULL,
              adjust_type INTEGER NOT NULL,
              open NUMERIC NOT NULL,
              high NUMERIC NOT NULL,
              low NUMERIC NOT NULL,
              close NUMERIC NOT NULL,
              volume NUMERIC NOT NULL,
              amount NUMERIC NOT NULL,
              turnover_ratio NUMERIC,
              received_at TEXT NOT NULL,
              data_source TEXT NOT NULL,
              batch_id TEXT NOT NULL,
              data_version TEXT NOT NULL,
              quality_status TEXT NOT NULL,
              permission_status TEXT NOT NULL
            )
        """))
        for table_name, contract in TURNOVER_SNAPSHOT_SCHEMA.items():
            definitions = []
            for column, spec in contract.columns.items():
                sqlite_type = "BLOB" if spec.data_type.endswith("blob") else "TEXT"
                definitions.append(f'"{column}" {sqlite_type}')
            primary = (
                ', PRIMARY KEY ("run_id")'
                if table_name == TURNOVER_SNAPSHOT_RUN_TABLE
                else ', PRIMARY KEY ("run_id","stock_code","trade_date","k_type","adjust_type")'
            )
            connection.execute(text(
                f'CREATE TABLE "{table_name}" ('
                + ",".join(definitions)
                + primary
                + ")"
            ))


def _engine():
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    _create_tables(engine)
    with engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO sm_stock_kline (
              id,stock_code,trade_date,k_type,adjust_type,
              open,high,low,close,volume,amount,turnover_ratio,
              received_at,data_source,batch_id,data_version,
              quality_status,permission_status
            ) VALUES
              (1,'000001',:target,1,0,10,10.5,9.8,10.2,1000,10000,NULL,
               '2026-08-23 08:00:00','gj_big_qmt_inner','batch-1','version-1',
               'QMT_ATTESTED','SUPPORTED'),
              (2,'600000',:target,1,0,8,8.3,7.9,8.1,2000,20000,NULL,
               '2026-08-23 08:00:01','gj_big_qmt_inner','batch-2','version-2',
               'QMT_ATTESTED','SUPPORTED')
        """), {"target": TARGET_DATE})
    return engine


def _raw_payload(code: str) -> bytes:
    if code == "000001":
        line = f"{TARGET_DATE},10,10.2,10.5,9.8,10,10000,7,2,0.2,0.45"
    else:
        # f59/f60 are signed provider fields and must accept a down day.
        line = f"{TARGET_DATE},8,8.1,8.3,7.9,20,20000,5,-1.25,-0.1,0.15"
    return json.dumps(
        {"rc": 0, "data": {"code": code, "klines": [line]}},
        separators=(",", ":"),
    ).encode("utf-8")


def _targets(engine):
    with engine.connect() as connection:
        return freeze_qmt_turnover_targets(
            connection,
            target_date=TARGET_DATE,
            decision_at=DECISION_AT,
            authority=_authority(),
            min_expected_count=2,
        )


def _authority() -> TurnoverUniverseAuthority:
    codes = ("000001", "600000")
    return TurnoverUniverseAuthority(
        target_date=date.fromisoformat(TARGET_DATE),
        decision_at=DECISION_AT,
        truth_run_id="qmt-truth-run-1",
        truth_sha256="c" * 64,
        stock_set_sha256=expected_stock_set_contract(
            TARGET_DATE, codes
        )["stock_set_hash"],
        expected_codes=codes,
    )


def _capture(engine):
    targets = _targets(engine)
    rows = tuple(
        parse_eastmoney_turnover_response(
            target=target,
            raw_payload=_raw_payload(target.stock_code),
            provider_http_date=HTTP_DATE,
            captured_at=CAPTURED_AT,
            decision_at=DECISION_AT,
        )
        for target in targets
    )
    return build_capture_run(
        targets=targets,
        rows=rows,
        target_date=TARGET_DATE,
        decision_at=DECISION_AT,
        collector_build_sha=BUILD_SHA,
        collector_binary_sha256=BINARY_SHA,
        authority=_authority(),
        request_started_at=datetime(2026, 8, 27, 18, 39),
        run_id="1" * 32,
    )


def _clone_completed_turnover_run(engine, *, value_root: str | None = None) -> None:
    run_columns = tuple(TURNOVER_SNAPSHOT_SCHEMA[TURNOVER_SNAPSHOT_RUN_TABLE].columns)
    row_columns = tuple(TURNOVER_SNAPSHOT_SCHEMA[TURNOVER_SNAPSHOT_ROW_TABLE].columns)
    with engine.begin() as connection:
        persisted_run = dict(connection.execute(text(
            f"SELECT * FROM {TURNOVER_SNAPSHOT_RUN_TABLE} "
            "WHERE run_id='11111111111111111111111111111111'"
        )).mappings().one())
        persisted_run["run_id"] = "2" * 32
        persisted_run["decision_at"] = "2026-08-27 18:49:00.000000"
        if value_root is not None:
            persisted_run["field_value_root_sha256"] = value_root
        connection.execute(text(
            f"INSERT INTO {TURNOVER_SNAPSHOT_RUN_TABLE} ("
            + ",".join(f'`{column}`' for column in run_columns)
            + ") VALUES ("
            + ",".join(f":{column}" for column in run_columns)
            + ")"
        ), persisted_run)
        persisted_rows = connection.execute(text(
            f"SELECT * FROM {TURNOVER_SNAPSHOT_ROW_TABLE} "
            "WHERE run_id='11111111111111111111111111111111'"
        )).mappings().all()
        for raw in persisted_rows:
            cloned = dict(raw)
            cloned["run_id"] = "2" * 32
            connection.execute(text(
                f"INSERT INTO {TURNOVER_SNAPSHOT_ROW_TABLE} ("
                + ",".join(f'`{column}`' for column in row_columns)
                + ") VALUES ("
                + ",".join(f":{column}" for column in row_columns)
                + ")"
            ), cloned)
def test_parse_f61_retains_raw_payload_and_matches_qmt_fingerprint() -> None:
    engine = _engine()
    target = _targets(engine)[0]

    row = parse_eastmoney_turnover_response(
        target=target,
        raw_payload=_raw_payload(target.stock_code),
        provider_http_date=HTTP_DATE,
        captured_at=CAPTURED_AT,
        decision_at=DECISION_AT,
    )

    assert str(row.turnover_percent) == "0.45"
    assert row.source_volume_shares == target.volume_shares
    assert row.raw_payload == _raw_payload(target.stock_code)
    assert len(row.raw_payload_sha256) == 64
    assert len(row.snapshot_row_sha256) == 64


def test_turnover_volume_matches_exactly_at_provider_lot_precision() -> None:
    target = replace(
        _targets(_engine())[0],
        volume_shares=Decimal("1040"),
    )

    row = parse_eastmoney_turnover_response(
        target=target,
        raw_payload=_raw_payload(target.stock_code),
        provider_http_date=HTTP_DATE,
        captured_at=CAPTURED_AT,
        decision_at=DECISION_AT,
    )

    assert row.source_volume_shares == Decimal("1000")
    assert row.target.volume_shares == Decimal("1040")


def test_turnover_preserves_qmt_volume_on_provider_scope_difference() -> None:
    # The 2026-09-10 source responses have identical prices. QMT's 15:00
    # daily bar has 18,894 lots, while the provider's final row has 19,294.
    target = replace(
        _targets(_engine())[0],
        stock_code="920045",
        trade_date=date(2026, 9, 10),
        open=Decimal("507.62"),
        high=Decimal("558"),
        low=Decimal("500"),
        close=Decimal("531.10"),
        volume_shares=Decimal("1889400"),
    )
    raw = json.dumps({
        "rc": 0,
        "data": {
            "code": "920045",
            "klines": [
                "2026-09-10,507.62,531.10,558.00,500.00,19294,"
                "1035489812.01,11.13,1.94,10.10,6.85"
            ],
        },
    }).encode("utf-8")

    row = parse_eastmoney_turnover_response(
        target=target, raw_payload=raw,
        provider_http_date="Thu, 10 Sep 2026 14:30:14 GMT",
        captured_at=datetime(2026, 9, 10, 22, 30, 15),
        decision_at=datetime(2026, 9, 10, 22, 31),
    )
    assert row.target.volume_shares == Decimal("1889400")
    assert row.source_volume_shares == Decimal("1929400")
    assert row.turnover_percent == Decimal("6.85")


def test_turnover_keeps_qmt_prices_and_raw_provider_observation():
    target = replace(_targets(_engine())[0], open=Decimal("10.01"), close=Decimal("10.21"))
    row = parse_eastmoney_turnover_response(
        target=target, raw_payload=_raw_payload(target.stock_code),
        provider_http_date=HTTP_DATE, captured_at=CAPTURED_AT, decision_at=DECISION_AT,
    )
    assert row.target.open == Decimal("10.01")
    assert row.target.close == Decimal("10.21")
    assert row.source_open == Decimal("10")
    assert row.source_close == Decimal("10.2")


def test_qmt_authority_turnover_publication_roundtrip():
    engine = _engine()
    with engine.begin() as connection:
        connection.execute(text("UPDATE sm_stock_kline SET volume=1100 WHERE stock_code='000001'"))
    run = _capture(engine)
    published_at = DECISION_AT + timedelta(seconds=1)
    publish_turnover_snapshot(engine, run, min_expected_count=2, published_at=published_at)
    evidence = verify_turnover_publication_evidence(
        engine, target_date=TARGET_DATE, decision_at=published_at, min_expected_count=2,
    )
    proof = validate_turnover_evidence(evidence["000001"]["turnover_evidence_json"])
    assert proof["market_data_authority"] == "QMT"
    assert Decimal(proof["volume"]) == Decimal("1100")
    assert Decimal(proof["source_volume_shares"]) == Decimal("1000")


def test_completed_turnover_authority_survives_next_session_projection(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        "server.common.turnover_snapshot.load_turnover_universe_authority",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            RuntimeError("current QMT target rows/attestations are incomplete")
        ),
    )

    result = _revalidate_replayable_turnover_authority(
        object(),
        target_date=date.fromisoformat(TARGET_DATE),
        decision_at=DECISION_AT,
    )

    assert result is None


def test_completed_turnover_replays_immutable_capture_after_same_value_refresh(monkeypatch):
    engine = _engine()
    run = _capture(engine)
    publish_turnover_snapshot(
        engine, run, min_expected_count=2,
        published_at=datetime(2026, 8, 27, 18, 45),
    )
    with engine.begin() as connection:
        connection.execute(text(
            "UPDATE sm_stock_kline SET received_at='2026-08-28 08:00:00'"
        ))
    monkeypatch.setattr(
        turnover_module, "load_turnover_universe_authority",
        lambda *_a, **_k: (_ for _ in ()).throw(
            turnover_module.QmtDailySourceAfterCutoff(
                "QMT daily source capture crossed attestation cutoff"
            )
        ),
    )
    evidence = verify_turnover_publication_evidence(
        engine, target_date=TARGET_DATE, decision_at=DECISION_AT,
        min_expected_count=2,
    )
    assert set(evidence) == {"000001", "600000"}
    with engine.begin() as connection:
        connection.execute(text(
            "UPDATE sm_stock_kline SET volume=1100 WHERE stock_code='000001'"
        ))
    with pytest.raises(TurnoverSnapshotBlocked):
        verify_turnover_publication_evidence(
            engine, target_date=TARGET_DATE, decision_at=DECISION_AT,
            min_expected_count=2,
        )


def test_completed_turnover_authority_survives_source_refresh_after_cutoff(
    monkeypatch,
) -> None:
    connection = object()
    target = date.fromisoformat(TARGET_DATE)
    live_authority = MagicMock(
        side_effect=turnover_module.QmtDailySourceAfterCutoff(
            "QMT daily source capture crossed attestation cutoff"
        )
    )
    monkeypatch.setattr(
        turnover_module, "load_turnover_universe_authority", live_authority,
    )

    result = _revalidate_replayable_turnover_authority(
        connection, target_date=target, decision_at=DECISION_AT,
    )

    assert result is None
    live_authority.assert_called_once_with(
        connection, target_date=target, decision_at=DECISION_AT,
        require_triggers=False,
    )


def test_completed_turnover_does_not_bypass_pre_final_source_failure(monkeypatch):
    from server.common.qmt_daily_market_truth import QmtDailyMarketNotFinal
    monkeypatch.setattr(
        turnover_module, "load_turnover_universe_authority",
        lambda *_a, **_k: (_ for _ in ()).throw(
            QmtDailyMarketNotFinal("source captured before final close")
        ),
    )
    with pytest.raises(QmtDailyMarketNotFinal):
        _revalidate_replayable_turnover_authority(
            object(), target_date=date.fromisoformat(TARGET_DATE),
            decision_at=DECISION_AT,
        )


def test_completed_turnover_replay_ignores_replaced_row_identity() -> None:
    engine = _engine()
    target = _targets(engine)[0]
    capture = parse_eastmoney_turnover_response(
        target=target,
        raw_payload=_raw_payload(target.stock_code),
        provider_http_date=HTTP_DATE,
        captured_at=CAPTURED_AT,
        decision_at=DECISION_AT,
    )
    refreshed = {
        "id": target.target_row_id + 10,
        "stock_code": target.stock_code,
        "trade_date": target.trade_date,
        "k_type": target.k_type,
        "adjust_type": target.adjust_type,
        "open": target.open,
        "high": target.high,
        "low": target.low,
        "close": target.close,
        "volume": target.volume_shares,
        "amount": target.amount,
        "turnover_ratio": None,
        "received_at": DECISION_AT,
        "data_source": target.data_source,
        "batch_id": "next-session-refresh",
        "data_version": "next-session-version",
        "quality_status": target.quality_status,
        "permission_status": target.permission_status,
    }

    assert _historical_qmt_row_matches_capture(refreshed, capture) is True
    assert _historical_qmt_row_matches_capture(
        {**refreshed, "close": target.close + Decimal("0.01")},
        capture,
    ) is False


def test_turnover_completed_replays_converge_only_on_exact_value_roots() -> None:
    engine = _engine()
    run = _capture(engine)
    publish_turnover_snapshot(
        engine, run, min_expected_count=2,
        published_at=datetime(2026, 8, 27, 18, 45),
    )
    _clone_completed_turnover_run(engine)
    evidence = verify_turnover_publication_evidence(
        engine, target_date=TARGET_DATE, decision_at=DECISION_AT,
        min_expected_count=2,
    )
    assert set(evidence) == {"000001", "600000"}

    engine = _engine()
    run = _capture(engine)
    publish_turnover_snapshot(
        engine, run, min_expected_count=2,
        published_at=datetime(2026, 8, 27, 18, 45),
    )
    _clone_completed_turnover_run(engine, value_root="f" * 64)
    with pytest.raises(TurnoverSnapshotBlocked, match="replays disagree"):
        verify_turnover_publication_evidence(
            engine, target_date=TARGET_DATE, decision_at=DECISION_AT,
            min_expected_count=2,
        )


def test_turnover_readback_uses_latest_qmt_publication_without_comparing_superseded_values():
    engine = _engine()
    run = _capture(engine)
    publish_turnover_snapshot(engine, run, min_expected_count=2,
                              published_at=datetime(2026, 8, 27, 18, 45))
    _clone_completed_turnover_run(engine)
    with engine.begin() as c:
        c.execute(text(f"UPDATE {TURNOVER_SNAPSHOT_RUN_TABLE} SET decision_at='2026-08-27 18:48:00.000000',authority_proof_identity='superseded-qmt-daily',"
                       "authority_proof_sha256=:hash,field_value_root_sha256=:old_root WHERE run_id=:id"),
                  {"hash": "d" * 64, "old_root": "f" * 64, "id": "1" * 32})
    evidence = verify_turnover_publication_evidence(engine, target_date=TARGET_DATE,
                                                   decision_at=DECISION_AT, min_expected_count=2)
    assert {json.loads(row["turnover_evidence_json"])["snapshot_run_id"] for row in evidence.values()} == {"2" * 32}
    engine.dispose()


def test_pinned_curl_transport_keeps_tls_verification_and_exact_raw_body(
    monkeypatch,
) -> None:
    engine = _engine()
    target = _targets(engine)[0]
    raw = _raw_payload(target.stock_code)
    observed: dict[str, object] = {}

    class Completed:
        returncode = 0
        stdout = (
            b"HTTP/1.1 200 OK\r\n"
            + f"Date: {HTTP_DATE}\r\n".encode("ascii")
            + b"Content-Type: application/json\r\n\r\n"
            + raw
        )
        stderr = b""

    def fake_run(command, **kwargs):
        observed["command"] = list(command)
        observed["kwargs"] = dict(kwargs)
        return Completed()

    monkeypatch.setattr(
        "server.common.turnover_snapshot.subprocess.run",
        fake_run,
    )
    collector = PinnedCurlEastmoneyTurnoverCollector(
        curl_binary="curl",
        now=lambda: CAPTURED_AT,
    )
    row = collector.fetch(target, decision_at=DECISION_AT)

    command = observed["command"]
    assert "--resolve" in command
    assert "push2his.eastmoney.com:443:61.129.129.48" in command
    assert "--insecure" not in command
    assert "-k" not in command
    assert "--location" not in command
    assert row.raw_payload == raw


def test_full_market_collector_retries_only_transport_failures() -> None:
    engine = _engine()
    targets = _targets(engine)
    captured = {
        target.stock_code: parse_eastmoney_turnover_response(
            target=target,
            raw_payload=_raw_payload(target.stock_code),
            provider_http_date=HTTP_DATE,
            captured_at=CAPTURED_AT,
            decision_at=DECISION_AT,
        )
        for target in targets
    }
    calls: dict[str, int] = {}
    sleeps: list[float] = []

    class FlakyTransport:
        transport_contract = "HTTPS_TLS_VERIFIED_PINNED_RESOLVE_V1"
        resolved_endpoint = "push2his.eastmoney.com:443:61.129.129.48"
        now = staticmethod(lambda: CAPTURED_AT)

        def fetch(self, target, *, decision_at):
            calls[target.stock_code] = calls.get(target.stock_code, 0) + 1
            if target.stock_code == "000001" and calls[target.stock_code] < 3:
                raise TurnoverTransportError("DATA_BLOCKED: transient curl failure")
            return captured[target.stock_code]

    run = collect_turnover_snapshot(
        targets=targets,
        target_date=TARGET_DATE,

        collector_build_sha=BUILD_SHA,
        collector_binary_sha256=BINARY_SHA,
        authority=_authority(),
        authority_loader=lambda known: replace(_authority(), decision_at=known),
        collector=FlakyTransport(),
        delay_seconds=0,
        batch_pause_seconds=0,
        transport_attempts=3,
        transport_backoff_seconds=0.5,
        sleep=sleeps.append,
    )

    assert len(run.rows) == 2
    assert calls == {"000001": 3, "600000": 1}
    assert sleeps == [0.5, 1.0]

    class SemanticDrift(FlakyTransport):
        def fetch(self, target, *, decision_at):
            calls[target.stock_code] = calls.get(target.stock_code, 0) + 1
            raise TurnoverSnapshotBlocked("DATA_BLOCKED: OHLCV differs")

    calls.clear()
    with pytest.raises(TurnoverSnapshotBlocked, match="OHLCV differs"):
        collect_turnover_snapshot(
            targets=targets,
            target_date=TARGET_DATE,

            collector_build_sha=BUILD_SHA,
            collector_binary_sha256=BINARY_SHA,
            authority=_authority(),
            authority_loader=lambda known: replace(_authority(), decision_at=known),
            collector=SemanticDrift(),
            delay_seconds=0,
            batch_pause_seconds=0,
            transport_attempts=3,
            sleep=lambda _seconds: None,
        )
    assert calls == {"000001": 1, "600000": 1}


def test_full_market_collector_parallelizes_without_reordering_frozen_rows() -> None:
    engine = _engine()
    targets = _targets(engine)
    captured = {
        target.stock_code: parse_eastmoney_turnover_response(
            target=target,
            raw_payload=_raw_payload(target.stock_code),
            provider_http_date=HTTP_DATE,
            captured_at=CAPTURED_AT,
            decision_at=DECISION_AT,
        )
        for target in targets
    }
    rendezvous = Barrier(2, timeout=2)
    lock = Lock()
    active = 0
    peak = 0

    class ParallelTransport:
        transport_contract = "HTTPS_TLS_VERIFIED_PINNED_RESOLVE_V1"
        resolved_endpoint = "push2his.eastmoney.com:443:61.129.129.48"
        now = staticmethod(lambda: CAPTURED_AT)

        def fetch(self, target, *, decision_at):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            rendezvous.wait()
            with lock:
                active -= 1
            return captured[target.stock_code]

    run = collect_turnover_snapshot(
        targets=targets,
        target_date=TARGET_DATE,

        collector_build_sha=BUILD_SHA,
        collector_binary_sha256=BINARY_SHA,
        authority=_authority(),
        authority_loader=lambda known: replace(_authority(), decision_at=known),
        collector=ParallelTransport(),
        workers=2,
        delay_seconds=0,
        batch_pause_seconds=0,
    )

    assert peak == 2
    assert [row.target.stock_code for row in run.rows] == [
        row.stock_code for row in targets
    ]


def test_turnover_retry_fetches_only_the_failed_stock_shard() -> None:
    engine = _engine()
    targets = _targets(engine)
    captured = {
        target.stock_code: parse_eastmoney_turnover_response(
            target=target,
            raw_payload=_raw_payload(target.stock_code),
            provider_http_date=HTTP_DATE,
            captured_at=CAPTURED_AT,
            decision_at=DECISION_AT,
        )
        for target in targets
    }
    saved = {}
    first_calls = []

    class PartialTransport:
        transport_contract = "HTTPS_TLS_VERIFIED_PINNED_RESOLVE_V1"
        resolved_endpoint = "push2his.eastmoney.com:443:61.129.129.48"
        now = staticmethod(lambda: CAPTURED_AT)

        def fetch(self, target, *, decision_at):
            first_calls.append(target.stock_code)
            if target.stock_code == "000001":
                raise TurnoverTransportError("DATA_BLOCKED: one failed shard")
            return captured[target.stock_code]

    def checkpoint(rows):
        saved.clear()
        saved.update({row.target.stock_code: row for row in rows})

    with pytest.raises(TurnoverTransportError, match="failed shard"):
        collect_turnover_snapshot(
            targets=targets,
            target_date=TARGET_DATE,

            collector_build_sha=BUILD_SHA,
            collector_binary_sha256=BINARY_SHA,
            authority=_authority(),
            authority_loader=lambda known: replace(_authority(), decision_at=known),
            collector=PartialTransport(),
            workers=2,
            batch_every=2,
            delay_seconds=0,
            batch_pause_seconds=0,
            transport_attempts=1,
            checkpoint_callback=checkpoint,
        )

    assert sorted(first_calls) == ["000001", "600000"]
    assert set(saved) == {"600000"}
    retry_calls = []

    class RetryTransport(PartialTransport):
        def fetch(self, target, *, decision_at):
            retry_calls.append(target.stock_code)
            return captured[target.stock_code]

    run = collect_turnover_snapshot(
        targets=targets,
        target_date=TARGET_DATE,

        collector_build_sha=BUILD_SHA,
        collector_binary_sha256=BINARY_SHA,
        authority=_authority(),
        authority_loader=lambda known: replace(_authority(), decision_at=known),
        collector=RetryTransport(),
        workers=2,
        batch_every=2,
        delay_seconds=0,
        batch_pause_seconds=0,
        completed_rows=saved,
        checkpoint_callback=checkpoint,
        request_started_at=datetime(2026, 8, 27, 18, 39),
    )

    assert retry_calls == ["000001"]
    assert [row.target.stock_code for row in run.rows] == [
        "000001", "600000",
    ]


@pytest.mark.parametrize(
    "mutation",
    (
        lambda raw: raw.replace(b"10.2,10.5", b"NaN,10.5"),
        lambda raw: raw.replace(b",0.45\"]", b",-\"]"),
        lambda raw: raw.replace(TARGET_DATE.encode(), b"2026-08-20"),
    ),
)
def test_parse_f61_fails_closed_on_ohlcv_schema_or_date_drift(mutation) -> None:
    engine = _engine()
    target = _targets(engine)[0]

    with pytest.raises(TurnoverSnapshotBlocked, match="DATA_BLOCKED"):
        parse_eastmoney_turnover_response(
            target=target,
            raw_payload=mutation(_raw_payload(target.stock_code)),
            provider_http_date=HTTP_DATE,
            captured_at=CAPTURED_AT,
            decision_at=DECISION_AT,
        )


def test_capture_requires_exact_frozen_universe_and_recomputes_hashes() -> None:
    engine = _engine()
    run = _capture(engine)

    with pytest.raises(TurnoverSnapshotBlocked, match="full-universe coverage"):
        build_capture_run(
            targets=_targets(engine),
            rows=run.rows[:1],
            target_date=TARGET_DATE,
            decision_at=DECISION_AT,
            collector_build_sha=BUILD_SHA,
            collector_binary_sha256=BINARY_SHA,
            authority=_authority(),
            request_started_at=datetime(2026, 8, 27, 18, 39),
        )

    tampered = replace(run.rows[0], raw_payload=run.rows[0].raw_payload + b" ")
    with pytest.raises(TurnoverSnapshotBlocked, match="raw payload changed"):
        build_capture_run(
            targets=_targets(engine),
            rows=(tampered, run.rows[1]),
            target_date=TARGET_DATE,
            decision_at=DECISION_AT,
            collector_build_sha=BUILD_SHA,
            collector_binary_sha256=BINARY_SHA,
            authority=_authority(),
            request_started_at=datetime(2026, 8, 27, 18, 39),
        )


def test_capture_deadline_does_not_become_future_knowledge_and_publication_is_visible() -> None:
    engine = _engine()
    targets = _targets(engine)
    input_time = CAPTURED_AT - timedelta(minutes=10)
    authority = replace(_authority(), decision_at=input_time)
    deadline = CAPTURED_AT + timedelta(minutes=40)
    knowledge_times = []

    def load_authority(known):
        knowledge_times.append(known)
        # The QMT truth digest includes decision_known_at even if its source
        # attestation and stock set did not change during collection.
        return replace(authority, decision_at=known, truth_sha256="d" * 64)

    class Transport:
        transport_contract = "HTTPS_TLS_VERIFIED_PINNED_RESOLVE_V1"
        resolved_endpoint = "push2his.eastmoney.com:443:61.129.129.48"
        now = staticmethod(lambda: CAPTURED_AT)

        def fetch(self, target, *, decision_at):
            assert decision_at is None
            return parse_eastmoney_turnover_response(
                target=target, raw_payload=_raw_payload(target.stock_code),
                provider_http_date=HTTP_DATE, captured_at=CAPTURED_AT,
                decision_at=decision_at or CAPTURED_AT,
            )

    run = collect_turnover_snapshot(
        targets=targets, target_date=TARGET_DATE,
        collector_build_sha=BUILD_SHA, collector_binary_sha256=BINARY_SHA,
        authority=authority, collector=Transport(), request_started_at=input_time,
        authority_loader=load_authority,
        delay_seconds=0, batch_pause_seconds=0,
    )
    assert run.decision_at == CAPTURED_AT < deadline
    assert knowledge_times == [CAPTURED_AT]
    assert run.authority_truth_sha256 == "d" * 64 != authority.truth_sha256
    assert turnover_module._authority_from_run(run) == load_authority(run.decision_at)
    # Completing after the former five-minute lead remains valid.
    assert run.decision_at > input_time + timedelta(minutes=5)
    published = CAPTURED_AT + timedelta(seconds=2)
    receipt = publish_turnover_snapshot(engine, run, min_expected_count=2, published_at=published)
    assert datetime.fromisoformat(receipt["published_at"]) == published
    assert verify_turnover_publication_evidence(
        engine, target_date=TARGET_DATE, decision_at=CAPTURED_AT,
        min_expected_count=2,
    ) == {}
    assert len(verify_turnover_publication_evidence(
        engine, target_date=TARGET_DATE, decision_at=published,
        min_expected_count=2,
    )) == 2


@pytest.mark.parametrize("changed_field", ["truth_run_id", "stock_set_sha256", "expected_codes"])
def test_capture_rejects_changed_authority_at_completion(changed_field) -> None:
    engine = _engine()
    targets = _targets(engine)
    authority = replace(_authority(), decision_at=CAPTURED_AT - timedelta(minutes=10))
    changes = {
        "truth_run_id": "new-attestation-run",
        "stock_set_sha256": "e" * 64,
        "expected_codes": ("000001",),
    }

    class Transport:
        transport_contract = "HTTPS_TLS_VERIFIED_PINNED_RESOLVE_V1"
        resolved_endpoint = "push2his.eastmoney.com:443:61.129.129.48"
        now = staticmethod(lambda: CAPTURED_AT)

        def fetch(self, target, *, decision_at):
            return parse_eastmoney_turnover_response(
                target=target, raw_payload=_raw_payload(target.stock_code),
                provider_http_date=HTTP_DATE, captured_at=CAPTURED_AT,
                decision_at=decision_at or CAPTURED_AT,
            )

    def changed_authority(known):
        return replace(
            authority, decision_at=known, truth_sha256="d" * 64,
            **{changed_field: changes[changed_field]},
        )

    with pytest.raises(TurnoverSnapshotBlocked, match="authority changed during capture"):
        collect_turnover_snapshot(
            targets=targets, target_date=TARGET_DATE,
            collector_build_sha=BUILD_SHA, collector_binary_sha256=BINARY_SHA,
            authority=authority, authority_loader=changed_authority,
            collector=Transport(), request_started_at=authority.decision_at,
            delay_seconds=0, batch_pause_seconds=0,
        )


def test_resumed_capture_reuses_only_the_same_frozen_inputs() -> None:
    engine = _engine()
    targets = _targets(engine)
    first_known = CAPTURED_AT - timedelta(minutes=10)
    retry_known = CAPTURED_AT + timedelta(minutes=10)

    def root(known, *, truth="c" * 64):
        return turnover_module.turnover_capture_input_sha256(
            targets=targets, target_date=TARGET_DATE, decision_at=known,
            collector_build_sha=BUILD_SHA, collector_binary_sha256=BINARY_SHA,
            authority=replace(_authority(), decision_at=known, truth_sha256=truth),
            transport_contract="HTTPS_TLS_VERIFIED_PINNED_RESOLVE_V1",
            resolved_endpoint="push2his.eastmoney.com:443:61.129.129.48",
        )

    assert root(first_known) == root(retry_known)
    assert root(first_known) == root(retry_known, truth="d" * 64)


def test_strategy_turnover_reader_requires_completed_stage_after_publication(monkeypatch) -> None:
    from server.common import daily_delivery_control
    engine = _engine()
    run = _capture(engine)
    receipt = publish_turnover_snapshot(
        engine, run, min_expected_count=2, published_at=CAPTURED_AT + timedelta(minutes=5),
    )
    def unavailable(*_args, **_kwargs):
        raise daily_delivery_control.DailyDeliveryControlError("MARKET_CAPTURE_COMPLETION_UNAVAILABLE")
    monkeypatch.setattr(daily_delivery_control, "load_completed_market_capture_receipt", unavailable)
    with pytest.raises(daily_delivery_control.DailyDeliveryControlError, match="COMPLETION_UNAVAILABLE"):
        turnover_module.load_verified_turnover_evidence(
            engine, target_date=TARGET_DATE, decision_at=DECISION_AT, min_expected_count=2,
        )
    completed = {
        "receipt": receipt, "known_at": DECISION_AT,
        "attempt_uid": "d" * 32, "evidence_sha256": "e" * 64,
    }
    monkeypatch.setattr(daily_delivery_control, "load_completed_market_capture_receipt", lambda *_a, **_k: completed)
    evidence = turnover_module.load_verified_turnover_evidence(
        engine, target_date=TARGET_DATE, decision_at=DECISION_AT, min_expected_count=2,
    )
    proof = json.loads(evidence["000001"]["turnover_evidence_json"])
    assert datetime.fromisoformat(proof["stage_known_at"]) == DECISION_AT
    assert proof["stage_evidence_sha256"] == "e" * 64
    completed["known_at"] = DECISION_AT + timedelta(seconds=1)
    with pytest.raises(TurnoverSnapshotBlocked, match="completed stage differs"):
        turnover_module.load_verified_turnover_evidence(
            engine, target_date=TARGET_DATE, decision_at=DECISION_AT, min_expected_count=2,
        )


def test_turnover_universe_must_match_catalog_bound_daily_truth() -> None:
    engine = _engine()
    incomplete_codes = ("000001",)
    incomplete_authority = replace(
        _authority(),
        expected_codes=incomplete_codes,
        stock_set_sha256=expected_stock_set_contract(
            TARGET_DATE, incomplete_codes
        )["stock_set_hash"],
    )

    with engine.connect() as connection, pytest.raises(
        TurnoverSnapshotBlocked, match="universe authority differs"
    ):
        freeze_qmt_turnover_targets(
            connection,
            target_date=TARGET_DATE,
            decision_at=DECISION_AT,
            authority=incomplete_authority,
            min_expected_count=2,
        )


def test_verified_tencent_daily_row_can_be_frozen_as_turnover_target() -> None:
    engine = _engine()
    with engine.begin() as connection:
        connection.execute(text("""
            UPDATE sm_stock_kline
            SET stock_code='920000',
                data_source='tencent_qt',
                quality_status='SOURCE_VERIFIED',
                permission_status='SUPPORTED'
            WHERE stock_code='600000'
        """))
    codes = ("000001", "920000")
    authority = replace(
        _authority(),
        expected_codes=codes,
        stock_set_sha256=expected_stock_set_contract(
            TARGET_DATE, codes
        )["stock_set_hash"],
    )

    with engine.connect() as connection:
        targets = freeze_qmt_turnover_targets(
            connection,
            target_date=TARGET_DATE,
            decision_at=DECISION_AT,
            authority=authority,
            min_expected_count=2,
        )

    assert [target.stock_code for target in targets] == list(codes)
    assert targets[1].data_source == "tencent_qt"


def test_verified_qmt_datadir_daily_rows_complete_turnover_publication(monkeypatch) -> None:
    from functools import partial
    from server.common.scheduler_validation import _validate_target_turnover_scheduler_receipt

    engine = _engine()
    with engine.begin() as connection:
        connection.execute(text("""
            UPDATE sm_stock_kline
            SET data_source='qmt_datadir', quality_status='VERIFIED',
                permission_status='SUPPORTED'
        """))

    run = _capture(engine)
    assert all(row.target.data_source == "qmt_datadir" for row in run.rows)
    published_at = DECISION_AT + timedelta(seconds=1)
    receipt = publish_turnover_snapshot(
        engine, run, min_expected_count=2,
        published_at=published_at,
    )
    evidence = verify_turnover_publication_evidence(
        engine, target_date=TARGET_DATE, decision_at=published_at,
        min_expected_count=2,
    )

    assert receipt["expected_count"] == receipt["promoted_count"] == 2
    assert set(evidence) == {"000001", "600000"}
    proof = validate_turnover_evidence(evidence["000001"]["turnover_evidence_json"])
    assert proof["snapshot_run_id"] == receipt["run_id"]
    for field, invalid in (("qmt_quality_status", "QMT_ATTESTED"),
                           ("qmt_permission_status", "NO_TRADE")):
        with pytest.raises(ValueError, match="direct turnover snapshot proof differs"):
            validate_turnover_evidence(build_turnover_evidence({**proof, field: invalid}))
    monkeypatch.setattr(turnover_module, "MIN_TURNOVER_UNIVERSE_COUNT", 2)
    monkeypatch.setattr(turnover_module, "verify_turnover_publication_evidence",
                        partial(verify_turnover_publication_evidence, min_expected_count=2))
    valid, message = _validate_target_turnover_scheduler_receipt({
        "_scheduler_pipeline_target_date": TARGET_DATE,
        "_scheduler_pipeline_decision_at": DECISION_AT.isoformat(timespec="seconds"),
        "_scheduler_expected_build_sha": BUILD_SHA,
    }, engine=engine, output=json.dumps(receipt))
    assert valid, message
    with engine.connect() as connection:
        values = connection.execute(text(
            "SELECT stock_code,turnover_ratio FROM sm_stock_kline ORDER BY stock_code"
        )).all()
    assert [(row[0], float(row[1])) for row in values] == [
        ("000001", 0.45), ("600000", 0.15),
    ]


@pytest.mark.parametrize("changed", [
    {"data_source": "unverified_qmt_datadir"},
    {"quality_status": "QMT_ATTESTED"},
    {"quality_status": ""},
    {"permission_status": ""},
    {"batch_id": ""},
    {"data_version": ""},
])
def test_qmt_datadir_turnover_target_requires_exact_verified_contract(changed) -> None:
    engine = _engine()
    fields = {
        "data_source": "qmt_datadir", "quality_status": "VERIFIED",
        "permission_status": "SUPPORTED", "batch_id": "local-cache-batch",
        "data_version": "local-cache-version", **changed,
    }
    with engine.begin() as connection:
        connection.execute(text("""
            UPDATE sm_stock_kline
            SET data_source=:data_source, quality_status=:quality_status,
                permission_status=:permission_status, batch_id=:batch_id,
                data_version=:data_version
            WHERE stock_code='000001'
        """), fields)

    with pytest.raises(TurnoverSnapshotBlocked, match="target contract differs for 000001"):
        _targets(engine)


def test_atomic_null_only_promotion_and_verified_proof_round_trip() -> None:
    engine = _engine()
    run = _capture(engine)

    receipt = publish_turnover_snapshot(
        engine,
        run,
        min_expected_count=2,
        published_at=datetime(2026, 8, 27, 18, 45),
    )

    assert receipt["schema"] == TURNOVER_SNAPSHOT_VERSION
    assert receipt["expected_count"] == receipt["promoted_count"] == 2
    with engine.connect() as connection:
        values = connection.execute(text(
            "SELECT stock_code,turnover_ratio FROM sm_stock_kline ORDER BY stock_code"
        )).fetchall()
        assert [(row[0], float(row[1])) for row in values] == [
            ("000001", 0.45),
            ("600000", 0.15),
        ]
        assert connection.execute(text(
            f"SELECT COUNT(*) FROM {TURNOVER_SNAPSHOT_RUN_TABLE}"
        )).scalar() == 1
        assert connection.execute(text(
            f"SELECT COUNT(*) FROM {TURNOVER_SNAPSHOT_ROW_TABLE}"
        )).scalar() == 2

    evidence = verify_turnover_publication_evidence(
        engine,
        target_date=TARGET_DATE,
        decision_at=DECISION_AT,
        min_expected_count=2,
    )
    assert set(evidence) == {"000001", "600000"}
    proof = validate_turnover_evidence(evidence["000001"]["turnover_evidence_json"])
    assert proof["status"] == "PASS"
    assert proof["unit"] == "PERCENT"
    assert proof["snapshot_run_id"] == run.run_id
    assert proof["snapshot_semantic_sha256"] == run.semantic_sha256
    assert proof["collector_build_sha"] == BUILD_SHA
    assert proof["collector_binary_sha256"] == BINARY_SHA
    assert proof["authority_proof_identity"] == _authority().truth_run_id


def test_mysql_turnover_promotion_is_one_exact_update_join() -> None:
    run = _capture(_engine())

    class Connection:
        dialect = SimpleNamespace(name="mysql")

        def __init__(self) -> None:
            self.calls = []

        def execute(self, statement, params):
            self.calls.append((str(statement), dict(params)))
            return SimpleNamespace(rowcount=len(run.rows))

    connection = Connection()
    turnover_module._promote_turnover_rows(connection, run)

    assert len(connection.calls) == 1
    statement, params = connection.calls[0]
    normalized = " ".join(statement.upper().split())
    assert normalized.startswith("UPDATE SM_STOCK_KLINE AS TARGET INNER JOIN")
    assert "ST_MARKET_FIELD_CAPTURE_ROW AS CAPTURED" in normalized
    assert "TARGET.TURNOVER_RATIO=CAPTURED.FIELD_VALUE_DECIMAL" in normalized
    assert "CAPTURED.FIELD_VALUE_DECIMAL" in normalized
    assert params == {
        "run_id": run.run_id,
        "target_date": TARGET_DATE,
    }


def test_turnover_set_promotion_requires_exact_rowcount() -> None:
    run = _capture(_engine())

    class Connection:
        dialect = SimpleNamespace(name="mysql")

        def execute(self, _statement, _params):
            return SimpleNamespace(rowcount=len(run.rows) - 1)

    with pytest.raises(TurnoverSnapshotBlocked, match="changed 1 rows, expected 2"):
        turnover_module._promote_turnover_rows(Connection(), run)


def test_completed_turnover_publish_and_process_retry_are_idempotent() -> None:
    engine = _engine()
    run = _capture(engine)
    first = publish_turnover_snapshot(
        engine,
        run,
        min_expected_count=2,
        published_at=datetime(2026, 8, 27, 18, 45),
    )

    same_process = publish_turnover_snapshot(
        engine,
        run,
        min_expected_count=2,
        published_at=datetime(2026, 8, 27, 18, 46),
    )
    restarted = recover_completed_turnover_receipt(
        engine,
        target_date=TARGET_DATE,
        decision_at=DECISION_AT,
        collector_build_sha=BUILD_SHA,
        collector_binary_sha256=BINARY_SHA,
        authority=_authority(),
        min_expected_count=2,
    )

    assert same_process == first
    assert restarted is not None
    assert restarted["run_id"] == first["run_id"]
    assert restarted["recovered"] is True
    assert restarted["decision_at"] == DECISION_AT.isoformat(timespec="seconds")
    with engine.connect() as connection:
        assert connection.execute(text(
            f"SELECT COUNT(*) FROM {TURNOVER_SNAPSHOT_RUN_TABLE}"
        )).scalar() == 1
        assert connection.execute(text(
            f"SELECT COUNT(*) FROM {TURNOVER_SNAPSHOT_ROW_TABLE}"
        )).scalar() == 2


def test_turnover_default_clock_is_explicit_shanghai_time(monkeypatch) -> None:
    engine = _engine()
    run = _capture(engine)
    monkeypatch.setattr(
        turnover_module,
        "_now_shanghai",
        lambda: datetime(2026, 8, 27, 18, 45),
    )

    receipt = publish_turnover_snapshot(engine, run, min_expected_count=2)

    assert receipt["status"] == "COMPLETED"


def test_turnover_new_release_reuses_verified_prior_values_without_rewriting():
    engine = _engine()
    run = _capture(engine)
    original = publish_turnover_snapshot(
        engine, run, min_expected_count=2,
        published_at=datetime(2026, 8, 27, 18, 45),
    )
    recovered = recover_completed_turnover_receipt(
        engine, target_date=TARGET_DATE, decision_at=DECISION_AT,
        collector_build_sha="f" * 40, collector_binary_sha256="e" * 64,
        authority=_authority(), min_expected_count=2,
    )
    assert recovered["run_id"] == original["run_id"]
    assert recovered["collector_build_sha"] == BUILD_SHA
    assert recovered["validated_by_build_sha"] == "f" * 40
    with engine.connect() as c:
        assert c.execute(text(f"SELECT COUNT(*) FROM {TURNOVER_SNAPSHOT_RUN_TABLE}")).scalar() == 1
    engine.dispose()


def test_turnover_recovery_does_not_reuse_superseded_qmt_daily_publication(monkeypatch):
    engine = _engine()
    run = _capture(engine)
    publish_turnover_snapshot(engine, run, min_expected_count=2,
                              published_at=datetime(2026, 8, 27, 18, 45))
    revised = replace(_authority(), truth_run_id="revised-qmt-daily", truth_sha256="d" * 64)
    def old_manifest_no_longer_matches(*args, **kwargs):
        raise ValueError("daily database bars differ from full-market proof")
    monkeypatch.setattr(turnover_module, "verify_turnover_publication_evidence", old_manifest_no_longer_matches)
    assert recover_completed_turnover_receipt(
        engine, target_date=TARGET_DATE, decision_at=DECISION_AT,
        collector_build_sha=BUILD_SHA, collector_binary_sha256=BINARY_SHA,
        authority=revised, min_expected_count=2,
    ) is None
    engine.dispose()


def _revised_turnover_scope(engine, *, revised_amount=10000.99):
    with engine.begin() as conn:
        # The Eastmoney source used 1,000 shares. The original QMT row had an
        # older volume, while the other stock has a persistent source amount difference.
        conn.execute(text("UPDATE sm_stock_kline SET volume=1100 WHERE stock_code='000001'"))
        conn.execute(text("UPDATE sm_stock_kline SET amount=4294987296 WHERE stock_code='600000'"))
    original = _capture(engine)
    publish_turnover_snapshot(engine, original, min_expected_count=2,
                              published_at=datetime(2026, 8, 27, 18, 45))
    next_cutoff = DECISION_AT + timedelta(hours=8)
    with engine.begin() as conn:
        conn.execute(text("UPDATE sm_stock_kline SET volume=1000,amount=:amount WHERE stock_code='000001'"),
                     {"amount": revised_amount})
        conn.execute(text("UPDATE sm_stock_kline SET received_at=:at,batch_id='revised'"),
                     {"at": next_cutoff.isoformat(sep=" ")})
    authority = replace(_authority(), truth_run_id="revised-qmt", truth_sha256="d" * 64,
                        decision_at=next_cutoff)
    with engine.connect() as conn:
        targets = freeze_qmt_turnover_targets(conn, target_date=TARGET_DATE, decision_at=next_cutoff,
                                             authority=authority, min_expected_count=2)
    return original, authority, targets


def test_turnover_cli_reseals_verified_raw_under_corrected_qmt_without_refetch(
    tmp_path, monkeypatch, capsys,
):
    engine = _engine()
    original, authority, targets = _revised_turnover_scope(engine)
    cutoff = authority.decision_at

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cutoff.replace(tzinfo=tz)

    class LocalTransport:
        transport_contract = original.transport_contract
        resolved_endpoint = original.resolved_endpoint
        now = staticmethod(lambda: cutoff)

        def fetch(self, *args, **kwargs):
            pytest.fail("full retained source coverage must avoid refetch")

    monkeypatch.setattr(turnover_command, "datetime", Clock)
    monkeypatch.setattr(turnover_command, "load_project_env", lambda: None)
    monkeypatch.setattr(turnover_command, "create_tool_engine", lambda: engine)
    monkeypatch.setattr(turnover_command, "validate_market_field_capture_runtime", lambda *_: None)
    monkeypatch.setattr(turnover_command, "_require_open_closed_target", lambda *_a, **_k: None)
    monkeypatch.setattr(turnover_command, "resolve_build_sha", lambda _: "f" * 40)
    monkeypatch.setattr(turnover_command, "collector_bundle_sha256", lambda: "e" * 64)
    monkeypatch.setattr(turnover_command, "load_turnover_universe_authority",
                        lambda *_a, decision_at, **_k: replace(authority, decision_at=decision_at))
    monkeypatch.setattr(turnover_command, "freeze_qmt_turnover_targets", lambda *_a, **_k: targets)
    monkeypatch.setattr(turnover_command, "PinnedCurlEastmoneyTurnoverCollector", lambda **_: LocalTransport())
    publish = turnover_command.publish_turnover_snapshot
    monkeypatch.setattr(turnover_command, "publish_turnover_snapshot",
                        lambda engine, run: publish(engine, run, min_expected_count=2, published_at=cutoff))

    checkpoint = tmp_path / "turnover.json"
    assert turnover_command.main(["--target-date", TARGET_DATE, "--checkpoint-file", str(checkpoint)]) == 0
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["status"] == "COMPLETED" and receipt["run_id"] != original.run_id
    assert receipt["decision_at"] == cutoff.isoformat()
    assert receipt["authority_proof_identity"] == authority.truth_run_id
    assert receipt["raw_payload_root_sha256"] == original.raw_payload_root_sha256
    assert receipt["target_fingerprint_root_sha256"] != original.qmt_fingerprint_root_sha256
    persisted = turnover_command._read_checkpoint(checkpoint)
    assert persisted["completed_code_count"] == 2
    assert persisted["request_started_at"] == original.request_started_at.isoformat(timespec="microseconds")
    for row in original.rows:
        shard = persisted["shards"][row.target.stock_code]
        assert shard["raw_payload_sha256"] == row.raw_payload_sha256
        assert shard["provider_http_date"] == row.provider_http_date
        assert datetime.fromisoformat(shard["captured_at"]) == row.captured_at
        assert datetime.fromisoformat(shard["provider_http_at"]) == row.provider_http_at
    result = verify_turnover_publication_evidence(
        engine, target_date=TARGET_DATE, decision_at=cutoff, min_expected_count=2,
    )
    assert set(result) == {"000001", "600000"}
    assert json.loads(result["000001"]["turnover_evidence_json"])["snapshot_run_id"] == receipt["run_id"]
    engine.dispose()


def test_retained_turnover_defers_changed_source_mismatch_and_rejects_broken_old_proof():
    engine = _engine()
    original, authority, targets = _revised_turnover_scope(engine, revised_amount=10001.01)
    options = {"targets": targets, "decision_at": authority.decision_at,
               "transport_contract": original.transport_contract, "resolved_endpoint": original.resolved_endpoint}
    started, retained = recover_retained_turnover_rows(engine, **options)
    assert started == original.request_started_at and set(retained) == {"600000"}
    assert recover_retained_turnover_rows(engine, **options, completed_codes={"600000"}) == (None, {})
    with engine.begin() as conn:
        conn.execute(text(f"UPDATE {TURNOVER_SNAPSHOT_ROW_TABLE} SET raw_payload_sha256=:hash WHERE stock_code='000001'"),
                     {"hash": "a" * 64})
    assert recover_retained_turnover_rows(engine, **options) == (None, {})
    engine.dispose()


def test_turnover_build_identity_rejects_dirty_checkout(monkeypatch) -> None:
    monkeypatch.setattr(turnover_command, "_git_head", lambda: BUILD_SHA)
    monkeypatch.setattr(
        turnover_command, "_git_status_porcelain", lambda: " M collector.py"
    )
    monkeypatch.delenv("PROBIGA_SCHEDULER_BUILD_SHA", raising=False)
    monkeypatch.delenv("PROBIGA_BUILD_COMMIT_SHA", raising=False)
    monkeypatch.delenv("PROBIGA_DEPLOYMENT_MODE", raising=False)
    monkeypatch.delenv("PROBIGA_CODE_ROOT", raising=False)

    with pytest.raises(RuntimeError, match="checkout is dirty"):
        turnover_command.resolve_build_sha(BUILD_SHA)

    monkeypatch.setattr(turnover_command, "_git_status_porcelain", lambda: "")
    assert turnover_command.resolve_build_sha(BUILD_SHA) == BUILD_SHA
    assert len(turnover_command.collector_bundle_sha256()) == 64


def test_turnover_build_identity_accepts_exact_artifact_release_without_git(
    monkeypatch,
) -> None:
    release_root = Path(f"/opt/ProBigA-releases/{BUILD_SHA}")
    monkeypatch.setattr(turnover_command, "ROOT", release_root)
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setenv("PROBIGA_CODE_ROOT", release_root.as_posix())
    monkeypatch.setenv("PROBIGA_SCHEDULER_BUILD_SHA", BUILD_SHA)
    monkeypatch.setattr(
        turnover_command,
        "_git_head",
        lambda: pytest.fail("immutable artifact releases must not invoke git"),
    )
    monkeypatch.setattr(
        turnover_command,
        "_git_status_porcelain",
        lambda: pytest.fail("immutable artifact releases must not invoke git"),
    )

    assert turnover_command.resolve_build_sha(BUILD_SHA) == BUILD_SHA


def test_turnover_build_identity_rejects_unbound_production_artifact(
    monkeypatch,
) -> None:
    release_root = Path(f"/opt/ProBigA-releases/{BUILD_SHA}")
    monkeypatch.setattr(turnover_command, "ROOT", release_root)
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setenv("PROBIGA_CODE_ROOT", "/opt/ProBigA-releases/" + "b" * 40)
    monkeypatch.setenv("PROBIGA_SCHEDULER_BUILD_SHA", BUILD_SHA)

    with pytest.raises(RuntimeError, match="production release identity differs"):
        turnover_command.resolve_build_sha(BUILD_SHA)


def _windows_build_identity(monkeypatch, **overrides) -> None:
    release_root = Path("E:/My Code/ProBigA-qmt-production")
    environment = {
        "PROBIGA_DEPLOYMENT_MODE": "production",
        "PROBIGA_CODE_ROOT": str(release_root),
        "PROBIGA_SCHEDULER_BUILD_SHA": BUILD_SHA,
        "PROBIGA_SCHEDULER_EXECUTOR_ROLE": "qmt_windows_edge",
    }
    environment.update(overrides)
    monkeypatch.setattr(turnover_command, "ROOT", release_root)
    # Keep the simulated platform local to this module; pathlib and pytest
    # must retain the host's actual os.name on both Windows and Linux.
    monkeypatch.setattr(
        turnover_command, "os", SimpleNamespace(name="nt", environ=environment)
    )


def test_turnover_build_identity_accepts_exact_clean_windows_qmt_checkout(
    monkeypatch,
) -> None:
    _windows_build_identity(monkeypatch)
    git_head = MagicMock(return_value=BUILD_SHA)
    git_status = MagicMock(return_value="")
    monkeypatch.setattr(turnover_command, "_git_head", git_head)
    monkeypatch.setattr(turnover_command, "_git_status_porcelain", git_status)

    assert turnover_command.resolve_build_sha(BUILD_SHA) == BUILD_SHA
    git_head.assert_called_once_with()
    git_status.assert_called_once_with()


@pytest.mark.parametrize(
    ("head", "status", "error"),
    [
        ("b" * 40, "", "checkout differs from build"),
        (BUILD_SHA, " M tools/sync_upper_limit_snapshot.py", "checkout is dirty"),
        (BUILD_SHA, "M  tools/sync_upper_limit_snapshot.py", "checkout is dirty"),
        (BUILD_SHA, "?? untracked.py", "checkout is dirty"),
    ],
)
def test_turnover_build_identity_rejects_windows_checkout_drift(
    monkeypatch, head, status, error,
) -> None:
    _windows_build_identity(monkeypatch)
    monkeypatch.setattr(turnover_command, "_git_head", lambda: head)
    monkeypatch.setattr(turnover_command, "_git_status_porcelain", lambda: status)

    with pytest.raises(RuntimeError, match=error):
        turnover_command.resolve_build_sha(BUILD_SHA)


@pytest.mark.parametrize(
    "environment",
    [
        {"PROBIGA_CODE_ROOT": ""},
        {"PROBIGA_CODE_ROOT": "E:/My Code/ProBigA"},
        {"PROBIGA_SCHEDULER_BUILD_SHA": ""},
        {"PROBIGA_SCHEDULER_EXECUTOR_ROLE": ""},
        {"PROBIGA_SCHEDULER_EXECUTOR_ROLE": "linux_server"},
    ],
)
def test_turnover_build_identity_rejects_unbound_windows_runtime(
    monkeypatch, environment,
) -> None:
    _windows_build_identity(monkeypatch, **environment)
    monkeypatch.setattr(
        turnover_command, "_git_head",
        lambda: pytest.fail("unbound runtime must fail before Git validation"),
    )

    with pytest.raises(RuntimeError, match="production release identity differs"):
        turnover_command.resolve_build_sha(BUILD_SHA)


def test_turnover_build_identity_rejects_windows_scheduler_sha_mismatch(
    monkeypatch,
) -> None:
    _windows_build_identity(monkeypatch, PROBIGA_SCHEDULER_BUILD_SHA="b" * 40)

    with pytest.raises(RuntimeError, match="scheduler build SHA differs"):
        turnover_command.resolve_build_sha(BUILD_SHA)


def test_turnover_build_identity_windows_role_cannot_bypass_linux_release_root(
    monkeypatch,
) -> None:
    _windows_build_identity(monkeypatch)
    monkeypatch.setattr(turnover_command.os, "name", "posix")
    monkeypatch.setattr(
        turnover_command, "_git_head",
        lambda: pytest.fail("Linux artifact identity must not use Windows Git path"),
    )

    with pytest.raises(RuntimeError, match="production release identity differs"):
        turnover_command.resolve_build_sha(BUILD_SHA)


def test_turnover_target_uses_source_specific_postclose_readiness(
    monkeypatch,
) -> None:
    engine = _engine()
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE si_trade_calendar ("
            "trade_date TEXT PRIMARY KEY, trade_status INTEGER NOT NULL)"
        ))
        connection.execute(text(
            "INSERT INTO si_trade_calendar VALUES (:target, 1)"
        ), {"target": TARGET_DATE})
    observed = {}

    def closed(_engine, *, now, close_ready_time):
        observed["now"] = now
        observed["close_ready_time"] = close_ready_time
        return TARGET_DATE

    monkeypatch.setattr(
        turnover_command, "authoritative_closed_trade_date", closed
    )
    turnover_command._require_open_closed_target(
        engine,
        TARGET_DATE,
        now=datetime(2026, 8, 21, 15, 50),
    )

    assert observed["close_ready_time"] == turnover_command.time(15, 30)


def test_turnover_cli_after_cutoff_only_recovers_and_never_collects(
    monkeypatch, capsys,
) -> None:
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = object()
    authority = _authority()
    recovered = {
        "schema": TURNOVER_SNAPSHOT_VERSION,
        "status": "COMPLETED",
        "run_id": "f" * 32,
        "target_date": TARGET_DATE,
        "decision_at": datetime(2026, 8, 21, 23, 55).isoformat(
            timespec="seconds"
        ),
        "expected_count": 5205,
        "promoted_count": 5205,
        "collector_build_sha": BUILD_SHA,
        "collector_binary_sha256": BINARY_SHA,
        "recovered": True,
    }
    monkeypatch.setattr(turnover_command, "load_project_env", lambda: None)
    monkeypatch.setattr(turnover_command, "create_tool_engine", lambda: engine)
    monkeypatch.setattr(
        turnover_command,
        "validate_market_field_capture_runtime",
        lambda _engine: None,
    )
    monkeypatch.setattr(
        turnover_command, "_require_open_closed_target", lambda *_a, **_k: None
    )
    monkeypatch.setattr(
        turnover_command, "resolve_build_sha", lambda _value: BUILD_SHA
    )
    monkeypatch.setattr(
        turnover_command, "collector_bundle_sha256", lambda: BINARY_SHA
    )
    monkeypatch.setattr(
        turnover_command,
        "load_turnover_universe_authority",
        lambda *_a, **_k: authority,
    )
    recovery = MagicMock(return_value=recovered)
    monkeypatch.setattr(
        turnover_command, "recover_completed_turnover_receipt", recovery
    )
    frozen = MagicMock(side_effect=AssertionError("must not freeze after cutoff"))
    monkeypatch.setattr(turnover_command, "freeze_qmt_turnover_targets", frozen)

    argv = [
        "--target-date", TARGET_DATE,

    ]
    assert turnover_command.main(argv) == 0
    assert '"recovered":true' in capsys.readouterr().out
    frozen.assert_not_called()

    recovery.return_value = None
    frozen.side_effect = RuntimeError("freeze reached")
    with pytest.raises(RuntimeError, match="freeze reached"):
        turnover_command.main(argv)
    frozen.assert_called_once()


@pytest.mark.parametrize("change", ["none", "endpoint", "transport", "authority", "bad_shard", "zero_build", "zero_bundle"])
def test_turnover_cli_revalidates_old_build_checkpoint(tmp_path, monkeypatch, change):
    engine = _engine()
    targets = _targets(engine)
    authority = _authority()
    old_build = "d" * 40 if change != "zero_build" else "0" * 40
    old_bundle = "e" * 64 if change != "zero_bundle" else "0" * 64
    endpoint = "push2his.eastmoney.com:443:61.129.129.48"
    transport = "HTTPS_TLS_VERIFIED_PINNED_RESOLVE_V1"
    old_start = CAPTURED_AT - timedelta(minutes=2)
    previous = parse_eastmoney_turnover_response(
        target=targets[0], raw_payload=_raw_payload(targets[0].stock_code),
        provider_http_date=HTTP_DATE, captured_at=CAPTURED_AT, decision_at=DECISION_AT,
    )
    shard = turnover_module.serialize_turnover_checkpoint_row(previous)
    if change == "bad_shard":
        shard["raw_payload_sha256"] = "0" * 64
    root = turnover_module.turnover_capture_input_sha256(
        targets=targets, target_date=TARGET_DATE, decision_at=DECISION_AT,
        collector_build_sha=old_build, collector_binary_sha256=old_bundle,
        authority=replace(authority, truth_run_id="old-authority") if change == "authority" else authority,
        transport_contract="old-transport" if change == "transport" else transport,
        resolved_endpoint="old-endpoint" if change == "endpoint" else endpoint,
    )
    checkpoint = tmp_path / "turnover.json"
    turnover_command._write_checkpoint(checkpoint, {
        "schema": "probiga.turnover-capture-checkpoint.v1",
        "target_date": TARGET_DATE,
        "collector_build_sha": old_build,
        "collector_binary_sha256": old_bundle,
        "request_started_at": old_start.isoformat(),
        "input_root_sha256": root,
        "shards": {previous.target.stock_code: shard},
    })

    calls = []

    class LocalTransport:
        transport_contract = transport
        resolved_endpoint = endpoint
        now = staticmethod(lambda: DECISION_AT)

        def fetch(self, target, *, decision_at):
            calls.append(target.stock_code)
            return parse_eastmoney_turnover_response(
                target=target, raw_payload=_raw_payload(target.stock_code),
                provider_http_date=HTTP_DATE, captured_at=DECISION_AT,
                decision_at=decision_at or DECISION_AT,
            )

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return DECISION_AT.replace(tzinfo=tz)

    monkeypatch.setattr(turnover_command, "datetime", Clock)
    monkeypatch.setattr(turnover_command, "load_project_env", lambda: None)
    monkeypatch.setattr(turnover_command, "create_tool_engine", lambda: engine)
    monkeypatch.setattr(turnover_command, "validate_market_field_capture_runtime", lambda *_: None)
    monkeypatch.setattr(turnover_command, "_require_open_closed_target", lambda *_a, **_k: None)
    monkeypatch.setattr(turnover_command, "resolve_build_sha", lambda _: BUILD_SHA)
    monkeypatch.setattr(turnover_command, "collector_bundle_sha256", lambda: BINARY_SHA)
    monkeypatch.setattr(turnover_command, "load_turnover_universe_authority",
                        lambda *_a, decision_at, **_k: replace(authority, decision_at=decision_at))
    monkeypatch.setattr(turnover_command, "recover_completed_turnover_receipt", lambda *_a, **_k: None)
    monkeypatch.setattr(turnover_command, "freeze_qmt_turnover_targets", lambda *_a, **_k: targets)
    monkeypatch.setattr(turnover_command, "PinnedCurlEastmoneyTurnoverCollector", lambda **_: LocalTransport())
    publish = MagicMock(return_value={"status": "COMPLETE"})
    monkeypatch.setattr(turnover_command, "publish_turnover_snapshot", publish)
    argv = ["--target-date", TARGET_DATE, "--checkpoint-file", str(checkpoint),
            "--workers", "1", "--delay-seconds", "0", "--batch-pause-seconds", "0"]
    if change == "bad_shard":
        old_bytes = checkpoint.read_bytes()
        with pytest.raises(TurnoverSnapshotBlocked, match="checkpoint shard hash differs"):
            turnover_command.main(argv)
        assert checkpoint.read_bytes() == old_bytes
        assert not calls
        publish.assert_not_called()
        return

    assert turnover_command.main(argv) == 0
    assert calls == [target.stock_code for target in targets
                     if change != "none" or target != previous.target]
    run = publish.call_args.args[1]
    assert run.collector_build_sha == BUILD_SHA
    assert run.collector_binary_sha256 == BINARY_SHA
    saved = turnover_command._read_checkpoint(checkpoint)
    assert saved["collector_build_sha"] == BUILD_SHA
    assert saved["collector_binary_sha256"] == BINARY_SHA
    if change == "none":
        assert saved["shards"][previous.target.stock_code] == shard
        assert datetime.fromisoformat(saved["request_started_at"]) == old_start


def test_pool_receipt_hash_binds_generic_field_capture_root() -> None:
    engine = _engine()
    run = _capture(engine)
    publish_turnover_snapshot(
        engine,
        run,
        min_expected_count=2,
        published_at=datetime(2026, 8, 27, 18, 45),
    )
    evidence = verify_turnover_publication_evidence(
        engine,
        target_date=TARGET_DATE,
        decision_at=DECISION_AT,
        min_expected_count=2,
    )["000001"]["turnover_evidence_json"]
    proof = validate_turnover_evidence(evidence)
    changed = dict(proof)
    changed.pop("proof_sha256")
    changed["snapshot_semantic_sha256"] = "f" * 64
    changed_evidence = build_turnover_evidence(changed)
    recommendation = {
        "stock_code": "000001",
        "pick_date": TARGET_DATE,
        "turnover_evidence_json": evidence,
        "upper_limit_evidence_json": build_upper_limit_evidence({
            "status": "DATA_BLOCKED",
            "stock_code": "000001",
            "trade_date": TARGET_DATE,
            "decision_known_at": "2026-08-27 18:50:00",
            "source_table": "st_market_field_capture_row",
            "reason": "DATA_BLOCKED: upper-limit evidence unavailable",
        }),
        "chase_risk_status": "DATA_BLOCKED",
        "candidate_recommend_status": "BLOCK",
        "candidate_ordinary_buy_eligible": 0,
        "recommend_status": "PENDING",
        "ordinary_buy_eligible": 0,
        "publication_status": "PENDING",
    }
    first = build_pool_manifest(
        trade_date=TARGET_DATE,
        analysis_rows=[{"stock_code": "000001", "analysis_date": TARGET_DATE}],
        recommendation_rows=[recommendation],
    )
    second = build_pool_manifest(
        trade_date=TARGET_DATE,
        analysis_rows=[{"stock_code": "000001", "analysis_date": TARGET_DATE}],
        recommendation_rows=[
            {**recommendation, "turnover_evidence_json": changed_evidence}
        ],
    )

    assert first["canonical_pool_sha256"] != second["canonical_pool_sha256"]


def test_qmt_drift_before_publish_rolls_back_run_rows_and_promotion() -> None:
    engine = _engine()
    run = _capture(engine)
    with engine.begin() as connection:
        connection.execute(text(
            "UPDATE sm_stock_kline SET close=10.3 WHERE stock_code='000001'"
        ))

    with pytest.raises(TurnoverSnapshotBlocked, match="QMT target universe changed"):
        publish_turnover_snapshot(
            engine,
            run,
            min_expected_count=2,
            published_at=datetime(2026, 8, 27, 18, 45),
        )

    with engine.connect() as connection:
        assert connection.execute(text(
            f"SELECT COUNT(*) FROM {TURNOVER_SNAPSHOT_RUN_TABLE}"
        )).scalar() == 0
        assert connection.execute(text(
            f"SELECT COUNT(*) FROM {TURNOVER_SNAPSHOT_ROW_TABLE}"
        )).scalar() == 0
        assert connection.execute(text(
            "SELECT COUNT(*) FROM sm_stock_kline WHERE turnover_ratio IS NOT NULL"
        )).scalar() == 0


def test_nonnull_legacy_turnover_is_replaced_by_verified_snapshot() -> None:
    engine = _engine()
    run = _capture(engine)
    with engine.begin() as connection:
        connection.execute(text(
            "UPDATE sm_stock_kline SET turnover_ratio=9.99 WHERE stock_code='000001'"
        ))

    publish_turnover_snapshot(
        engine,
        run,
        min_expected_count=2,
        published_at=datetime(2026, 8, 27, 18, 45),
    )

    with engine.connect() as connection:
        assert float(connection.execute(text(
            "SELECT turnover_ratio FROM sm_stock_kline WHERE stock_code='000001'"
        )).scalar()) == 0.45
        assert connection.execute(text(
            f"SELECT COUNT(*) FROM {TURNOVER_SNAPSHOT_RUN_TABLE}"
        )).scalar() == 1


def test_persisted_raw_payload_tamper_is_rejected() -> None:
    engine = _engine()
    run = _capture(engine)
    publish_turnover_snapshot(
        engine,
        run,
        min_expected_count=2,
        published_at=datetime(2026, 8, 27, 18, 45),
    )
    with engine.begin() as connection:
        connection.execute(text(
            f"UPDATE {TURNOVER_SNAPSHOT_ROW_TABLE} SET raw_payload=:payload "
            "WHERE stock_code='000001'"
        ), {"payload": b"{}"})

    with pytest.raises(TurnoverSnapshotBlocked, match="raw payload|JSON|response status"):
        verify_turnover_publication_evidence(
            engine,
            target_date=TARGET_DATE,
            decision_at=DECISION_AT,
            min_expected_count=2,
        )


def test_turnover_schema_is_privileged_and_collector_has_no_runtime_ddl() -> None:
    assert "market_field_capture" in [name for name, _ in bundle._MIGRATIONS]
    assert "market_field_capture" in [name for name, _ in bundle._VALIDATORS]
    schema_source = (
        ROOT / "server/common/turnover_snapshot_schema.py"
    ).read_text(encoding="utf-8")
    collector_source = (
        ROOT / "tools/sync_target_turnover_snapshot.py"
    ).read_text(encoding="utf-8").upper()
    assert "BEFORE UPDATE" in schema_source
    assert "BEFORE DELETE" in schema_source
    assert TURNOVER_SNAPSHOT_RUN_TABLE == "st_market_field_capture_run"
    assert TURNOVER_SNAPSHOT_ROW_TABLE == "st_market_field_capture_row"
    row_contract = TURNOVER_SNAPSHOT_SCHEMA[TURNOVER_SNAPSHOT_ROW_TABLE]
    assert row_contract.columns["field_value_decimal"].nullable is False
    assert row_contract.columns["source_open"].nullable is True
    run_contract = TURNOVER_SNAPSHOT_SCHEMA[TURNOVER_SNAPSHOT_RUN_TABLE]
    assert {
        "capture_kind",
        "window_start_date",
        "window_end_date",
        "transport_contract",
        "expected_keyset_sha256",
        "target_fingerprint_root_sha256",
    } <= set(run_contract.columns)
    assert "CREATE TABLE" not in collector_source
    assert "ALTER TABLE" not in collector_source
    assert "OS.O_EXCL" in collector_source
    assert "OS.O_NOFOLLOW" in collector_source
    assert "OS.O_DIRECTORY" in collector_source
    assert "OS.LSTAT(PATH.NAME, DIR_FD=DIRECTORY_DESCRIPTOR)" in collector_source
    assert "OS.FSTAT(PUBLISHED_DESCRIPTOR)" in collector_source
    assert "OS.FSYNC(DESCRIPTOR)" in collector_source
    assert "OS.FSYNC(DIRECTORY_DESCRIPTOR)" in collector_source


@pytest.mark.skipif(os.name != "posix", reason="Linux openat contract")
def test_turnover_checkpoint_writer_is_secure_and_rolls_back(
    tmp_path, monkeypatch
) -> None:
    checkpoint = tmp_path / "turnover.json"
    turnover_command._write_checkpoint(checkpoint, {"status": "OLD"})
    old_payload = checkpoint.read_bytes()
    assert stat.S_IMODE(checkpoint.stat().st_mode) == 0o600

    real_fsync = os.fsync

    def fail_directory_fsync(descriptor: int) -> None:
        if stat.S_ISDIR(os.fstat(descriptor).st_mode):
            raise OSError("injected directory fsync failure")
        real_fsync(descriptor)

    monkeypatch.setattr(turnover_command.os, "fsync", fail_directory_fsync)
    with pytest.raises(OSError, match="directory fsync"):
        turnover_command._write_checkpoint(checkpoint, {"status": "NEW"})
    assert checkpoint.read_bytes() == old_payload
    assert stat.S_IMODE(checkpoint.stat().st_mode) == 0o600


@pytest.mark.skipif(os.name != "posix", reason="Linux openat contract")
def test_turnover_checkpoint_writer_rejects_symlink_and_hardlink(tmp_path) -> None:
    target = tmp_path / "target.json"
    target.write_text("target", encoding="utf-8")
    target.chmod(0o600)
    symlink = tmp_path / "symlink.json"
    symlink.symlink_to(target)
    with pytest.raises(RuntimeError, match="not regular"):
        turnover_command._write_checkpoint(symlink, {"status": "NEW"})
    assert target.read_text(encoding="utf-8") == "target"

    hardlink = tmp_path / "hardlink.json"
    os.link(target, hardlink)
    with pytest.raises(RuntimeError, match="hard-linked"):
        turnover_command._write_checkpoint(hardlink, {"status": "NEW"})
    assert target.read_text(encoding="utf-8") == "target"


def test_eastmoney_secid_keeps_beijing_920_symbols_on_market_zero() -> None:
    assert turnover_module._eastmoney_secid("600000") == "1.600000"
    assert turnover_module._eastmoney_secid("000001") == "0.000001"
    assert turnover_module._eastmoney_secid("920000") == "0.920000"


def test_turnover_checkpoints_once_per_batch_not_per_stock() -> None:
    engine = _engine()
    targets = _targets(engine)
    captured = {
        target.stock_code: parse_eastmoney_turnover_response(
            target=target,
            raw_payload=_raw_payload(target.stock_code),
            provider_http_date=HTTP_DATE,
            captured_at=CAPTURED_AT,
            decision_at=DECISION_AT,
        )
        for target in targets
    }
    checkpoint_counts: list[int] = []

    class FastTransport:
        transport_contract = "HTTPS_TLS_VERIFIED_PINNED_RESOLVE_V1"
        resolved_endpoint = "push2his.eastmoney.com:443:61.129.129.48"
        now = staticmethod(lambda: CAPTURED_AT)

        def fetch(self, target, *, decision_at):
            return captured[target.stock_code]

    for workers in (1, 2):
        checkpoint_counts.clear()
        run = collect_turnover_snapshot(
            targets=targets,
            target_date=TARGET_DATE,
            collector_build_sha=BUILD_SHA,
            collector_binary_sha256=BINARY_SHA,
            authority=_authority(),
            authority_loader=lambda known: replace(_authority(), decision_at=known),
            collector=FastTransport(),
            workers=workers,
            batch_every=len(targets),
            delay_seconds=0,
            batch_pause_seconds=0,
            checkpoint_callback=lambda rows: checkpoint_counts.append(len(rows)),
        )
        assert len(run.rows) == len(targets)
        assert checkpoint_counts == [len(targets)]


def test_turnover_live_fetch_tolerates_bounded_http_clock_skew_and_blocks_excess(monkeypatch) -> None:
    engine = _engine()
    target = _targets(engine)[0]
    raw_body = _raw_payload(target.stock_code)
    local_now = datetime(2026, 8, 27, 18, 40, 0, 500000)

    def make_collector(http_date_header: str):
        header = f"HTTP/1.1 200 OK\r\nDate: {http_date_header}\r\n\r\n".encode("iso-8859-1")

        def fake_run(*_args, **_kwargs):
            return SimpleNamespace(returncode=0, stdout=header + raw_body, stderr=b"")

        monkeypatch.setattr(turnover_module.subprocess, "run", fake_run)
        return turnover_module.PinnedCurlEastmoneyTurnoverCollector(
            now=lambda: local_now,
        )

    # 1s ahead HTTP Date on live capture (decision_at=None) succeeds and keeps exact provider_http_at.
    collector_1s = make_collector("Thu, 27 Aug 2026 10:40:01 GMT")
    row = collector_1s.fetch(target, decision_at=None)
    assert row.provider_http_at == datetime(2026, 8, 27, 18, 40, 1)
    assert row.captured_at == local_now

    # Explicit decision_at still fails closed on the same 1s future HTTP Date.
    with pytest.raises(TurnoverSnapshotBlocked, match="captured after decision cutoff"):
        collector_1s.fetch(target, decision_at=local_now)

    # Excessive skew (>5s) still fails closed even on live capture.
    collector_10s = make_collector("Thu, 27 Aug 2026 10:40:10 GMT")
    with pytest.raises(TurnoverSnapshotBlocked, match="captured after decision cutoff"):
        collector_10s.fetch(target, decision_at=None)
