from __future__ import annotations

import json
from datetime import datetime, timedelta

import pytest

from biz.intraday_alert.core import (
    DeliveryDispatchError,
    QualityGateError,
    advance_states,
    publication_reservations,
    drain_outbox,
    make_observation_id,
    prepare_benchmark_snapshot,
    validate_qmt_snapshot,
    _fetch_tencent_benchmark_quotes,
    _load_validated_snapshot_with_retry,
)


NOW = datetime(2026, 8, 13, 10, 15, 30)


def test_real_failed_batches_do_not_consume_delivery_cap_and_retry_respects_cooldown():
    from pathlib import Path
    from copy import deepcopy
    ledger=json.loads((Path(__file__).parent/'fixtures/failed_intraday_publications_20261102.json').read_text(encoding='utf-8'))
    assert sum(x['emission_count'] for x in ledger)==12
    row=ledger[-1];event=json.loads(row['source_events'])[0] if isinstance(row['source_events'],str) else row['source_events'][0]
    created=datetime.fromisoformat(row['created_at'])
    target=event['transition_name'];key=event['event_key']
    previous={key:{**event,'state':target,'last_sent_state':target,'last_sent_at':created,'cooldown_until':created+timedelta(minutes=15)}}
    current,used=publication_reservations(previous,ledger,rules_sha256='new-rules')
    assert used==0 and current[key]['publication_retry']
    candidate={**event,'target_state':target,'severity':max(2,int(event.get('severity') or 0))}
    # Detector candidates do not carry the persistence fields added at emission.
    for field in ('cooldown_until','last_sent_state','last_sent_at'):
        candidate.pop(field,None)
    assert advance_states(current,[candidate],now=created+timedelta(minutes=14),emitted_today=used)[1]==[]
    assert len(advance_states(current,[candidate],now=created+timedelta(minutes=16),emitted_today=used)[1])==1
    protected=deepcopy(row);protected['status']='ANALYZING'
    current,used=publication_reservations(previous,[*ledger,protected],rules_sha256='new-rules')
    assert used==row['emission_count'] and not current[key].get('publication_retry')
    protected['status']='SENT'
    assert not publication_reservations(previous,[*ledger,protected],rules_sha256='new-rules')[0][key].get('publication_retry')


def _receipt(**overrides):
    value = {
        "receipt_id": "receipt-a",
        "source_provider": "gj_big_qmt_inner",
        "source_snapshot_token": "1723515330",
        "source_generated_at": datetime(2026, 8, 13, 10, 15, 0),
        "published_at": datetime(2026, 8, 13, 10, 15, 10),
        "capture_mode": "LIVE_FORWARD",
        "quality_status": "PASS",
        "expected_count": 100,
        "observed_count": 100,
        "coverage": 1.0,
        "evidence_json": json.dumps({"full_batch_id": "batch-a"}),
    }
    value.update(overrides)
    return value


def _rows(count=100, batch="batch-a"):
    return [
        {
            "stock_code": f"{index:06d}",
            "short_name": f"股票{index}",
            "price": 10.0,
            "change_pct": (index % 10) / 10,
            "amount": 1_000_000 + index,
            "data_source": "gj_big_qmt_inner",
            "batch_id": batch,
        }
        for index in range(count)
    ]


def _event(state="ENHANCED"):
    return {
        "event_key": "MARKET:breadth:UP",
        "event_type": "MARKET_STATE",
        "subject_code": "breadth",
        "subject_name": "全市场广度",
        "direction": "UP",
        "target_state": state,
        "severity": 2,
        "evidence": {"breadth": 72.0},
    }


def test_quality_gate_accepts_exact_fresh_full_batch():
    result = validate_qmt_snapshot(_receipt(), _rows(), now=NOW)
    assert len(result.rows) == 100
    assert result.warnings == ()


@pytest.mark.parametrize(
    ("receipt", "rows", "code"),
    [
        (_receipt(coverage=0.94), _rows(), "receipt_low_coverage"),
        (_receipt(source_generated_at=datetime(2026, 8, 13, 10, 12)), _rows(), "receipt_stale"),
        (_receipt(), _rows(94), "snapshot_row_shortfall"),
        (_receipt(), _rows(batch="other-batch"), "snapshot_batch_mismatch"),
    ],
)
def test_quality_gate_fails_closed(receipt, rows, code):
    with pytest.raises(QualityGateError) as captured:
        validate_qmt_snapshot(receipt, rows, now=NOW)
    assert captured.value.code == code


def test_unparseable_batch_is_explicit_warning_not_false_verification():
    receipt = _receipt(evidence_json="{}", source_snapshot_token="timestamp-token")
    result = validate_qmt_snapshot(receipt, _rows(), now=NOW)
    assert result.warnings == ("receipt_batch_unverifiable",)


def test_same_source_receipt_is_idempotent_observation_id():
    first = make_observation_id(_receipt())
    second = make_observation_id({**_receipt(), "published_at": NOW})
    assert first == second
    assert first != make_observation_id(_receipt(receipt_id="receipt-b"))


def test_state_emits_transition_once_and_absence_does_not_claim_invalidation():
    states, emissions = advance_states({}, [_event()], now=NOW)
    assert [item["transition_name"] for item in emissions] == ["ENHANCED"]
    previous = {states[0]["event_key"]: states[0]}

    states, emissions = advance_states(previous, [_event()], now=NOW)
    assert emissions == []
    previous = {states[0]["event_key"]: states[0]}

    states, emissions = advance_states(previous, [], now=NOW)
    assert states[0]["state"] == "ENHANCED"
    assert emissions == []


def test_material_suspected_event_is_sent_once_before_confirmation():
    states, emissions = advance_states({}, [_event("SUSPECTED")], now=NOW)

    assert [item["transition_name"] for item in emissions] == ["SUSPECTED"]
    previous = {states[0]["event_key"]: states[0]}
    _, emissions = advance_states(previous, [_event("SUSPECTED")], now=NOW)
    assert emissions == []


def test_explicit_opposite_evidence_invalidates_and_upgrade_bypasses_cooldown():
    states, _ = advance_states({}, [_event()], now=NOW)
    previous = {states[0]["event_key"]: states[0]}
    confirmed = _event("CONFIRMED")
    states, emissions = advance_states(previous, [confirmed], now=NOW)
    assert [item["transition_name"] for item in emissions] == ["CONFIRMED"]
    previous = {states[0]["event_key"]: states[0]}
    invalidated = {**_event("INVALIDATED"), "facts": ["反向量价证据已出现"]}
    states, emissions = advance_states(previous, [invalidated], now=NOW)
    assert states[0]["state"] == "INVALIDATED"
    assert [item["transition_name"] for item in emissions] == ["INVALIDATED"]


def test_shadow_mode_never_resolves_webhook_or_calls_http():
    called = []

    def forbidden(*args, **kwargs):
        called.append((args, kwargs))
        raise AssertionError("must not be called")

    assert drain_outbox(
        object(),
        mode="shadow",
        now=NOW,
        delivery_fn=forbidden,
        webhook_getter=forbidden,
    ) == 0
    assert called == []


class _Result:
    def __init__(self, row=None):
        self.row = row

    def mappings(self):
        return self

    def first(self):
        return self.row


class _Connection:
    def __init__(self):
        self.claimed = False
        self.statements = []

    def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        self.statements.append((sql, dict(params or {})))
        if "SELECT outbox_id, content_markdown, attempts" in sql:
            if self.claimed:
                return _Result(None)
            self.claimed = True
            return _Result({"outbox_id": "outbox-a", "content_markdown": "消息", "attempts": 0,
                "evidence_json": json.dumps({"schema_version": "probiga.intraday-research.v1",
                    "research": {"status": "COMPLETE", "content": "消息"}, "raw_observation": {"source_snapshot_at": NOW.isoformat()}}),
                "content_sha256": __import__("hashlib").sha256("消息".encode()).hexdigest()})
        return _Result()


class _Begin:
    def __init__(self, connection):
        self.connection = connection

    def __enter__(self):
        return self.connection

    def __exit__(self, exc_type, exc, tb):
        return False


class _Engine:
    def __init__(self):
        self.connection = _Connection()

    def begin(self):
        return _Begin(self.connection)


class _BenchmarkConnection:
    def __init__(self):
        self.inserts = []

    def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        if sql.startswith("SELECT amount"):
            return _ScalarResult(None)
        if sql.startswith("SELECT amount_delta"):
            return _RowsResult([])
        if sql.startswith("INSERT INTO"):
            self.inserts.append(dict(params or {}))
            return _Result()
        raise AssertionError(sql)


class _ScalarResult:
    def __init__(self, value):
        self.value = value

    def scalar(self):
        return self.value


class _RowsResult:
    def __init__(self, rows):
        self.rows = rows

    def fetchall(self):
        return self.rows


def test_stale_benchmark_quote_is_excluded():
    connection = _BenchmarkConnection()
    result = prepare_benchmark_snapshot(
        connection,
        [
            {
                "instrument_code": "510300",
                "instrument_name": "沪深300ETF",
                "instrument_type": "ETF",
                "price": 4.0,
                "change_pct": 0.2,
                "amount": 10_000,
                "source_provider": "eastmoney_ulist",
                "source_time": datetime(2026, 8, 13, 10, 10),
                "quality_status": "PASS",
            }
        ],
        trade_date=NOW.date(),
        observed_at=NOW,
        minute_number=45,
    )
    assert result["available"] is False
    assert connection.inserts == []


def test_tencent_benchmark_fallback_returns_exact_intraday_evidence(monkeypatch):
    parts = ["0"] * 40
    parts[0] = "1"
    parts[1] = "沪深300"
    parts[2] = "000300"
    parts[3] = "4033.55"
    parts[4] = "4083.87"
    parts[30] = "20260813101500"
    parts[32] = "-1.23"
    parts[37] = "16095233"
    payload = f'v_sh000300="{"~".join(parts)}";'.encode("gb18030")

    class Response:
        content = payload

        def raise_for_status(self):
            return None

    class Client:
        def __init__(self, **_kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def get(self, *_args, **_kwargs):
            return Response()

    monkeypatch.setattr("biz.intraday_alert.core.httpx.Client", Client)

    quotes = _fetch_tencent_benchmark_quotes(
        [{"code": "000300", "name": "沪深300", "type": "INDEX"}],
        observed_at=NOW,
        timeout=2,
    )

    assert len(quotes) == 1
    assert quotes[0]["instrument_code"] == "000300"
    assert quotes[0]["change_pct"] == -1.23
    assert quotes[0]["amount"] == 160_952_330_000
    assert quotes[0]["source_time"] == NOW.replace(second=0)


def test_snapshot_publication_race_is_retried_within_bound(monkeypatch):
    expected = object()
    calls = []

    def loader(_engine, *, now):
        calls.append(now)
        if len(calls) < 3:
            raise QualityGateError("snapshot_batch_mismatch", "race")
        return expected

    monkeypatch.setattr("biz.intraday_alert.core.time.sleep", lambda _seconds: None)

    result = _load_validated_snapshot_with_retry(
        object(),
        now=NOW,
        loader=loader,
    )

    assert result is expected
    assert calls == [NOW, NOW, NOW]


def test_live_failure_is_durable_and_nonzero(monkeypatch):
    monkeypatch.setattr("biz.review.market_decision.verify_automatic_research", lambda report: None)
    engine = _Engine()

    def fail_delivery(*args, **kwargs):
        raise RuntimeError("transport failed")

    with pytest.raises(DeliveryDispatchError):
        drain_outbox(
            engine,
            mode="live",
            now=NOW,
            delivery_fn=fail_delivery,
            webhook_getter=lambda *args, **kwargs: "configured-secret-not-stored",
        )
    failed_updates = [
        params for sql, params in engine.connection.statements
        if "SET status='FAILED', next_retry_at" in sql and params.get("outbox_id") == "outbox-a"
    ]
    assert failed_updates
    assert failed_updates[0]["next_retry_at"] > NOW


def test_live_drain_revalidates_untouched_provider_provenance_before_resolving_webhook():
    engine = _Engine()
    called = []
    with pytest.raises(DeliveryDispatchError):
        drain_outbox(engine, mode="live", now=NOW,
                     delivery_fn=lambda *a, **k: called.append("delivery"),
                     webhook_getter=lambda *a, **k: called.append("webhook"))
    assert called == []
    assert any("SET status='BLOCKED'" in sql for sql, _ in engine.connection.statements)


@pytest.mark.parametrize("source_age,expected", [(240, 1), (300, 1), (301, 0)])
def test_delivery_uses_five_minute_source_freshness_before_webhook(monkeypatch, source_age, expected):
    from biz.review import market_decision
    engine, sent = _Engine(), []
    original = engine.connection.execute
    def execute(statement, params=None):
        result = original(statement, params)
        if result.row and "evidence_json" in result.row:
            evidence = json.loads(result.row["evidence_json"])
            evidence["raw_observation"]["source_snapshot_at"] = (NOW - timedelta(seconds=source_age)).isoformat()
            result.row["evidence_json"] = json.dumps(evidence)
        return result
    engine.connection.execute = execute
    monkeypatch.setattr(market_decision, "verify_automatic_research", lambda value: None)
    delivered = drain_outbox(engine, mode="live", now=NOW,
        delivery_fn=lambda *a, **k: sent.append("mock delivery"),
        webhook_getter=lambda *a, **k: "unused mock webhook")
    assert delivered == expected and len(sent) == expected
    assert any("SET status='EXPIRED'" in sql for sql, _ in engine.connection.statements) is (expected == 0)


def test_sector_leaders_keep_the_verified_current_price_for_research_conditions():
    from biz.intraday_alert.core import aggregate_sectors
    rows = [{"stock_code": str(600000+i), "short_name": "sample", "change_pct": i, "price": 10+i, "amount": 100} for i in range(5)]
    members = {row["stock_code"]: {"industry_code": "sector", "industry_name": "sample"} for row in rows}
    result = aggregate_sectors(rows, members, {"available": True})
    assert [row["price"] for row in result["items"][0]["leaders"]] == [14, 13, 12]


def test_load_validated_snapshot_scopes_latest_receipt_by_source_provider_index():
    from sqlalchemy import create_engine, event, text
    from biz.intraday_alert.core import load_validated_snapshot

    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.exec_driver_sql(
            """
            CREATE TABLE st_qmt_realtime_sync_receipt_v2 (
                receipt_id TEXT PRIMARY KEY, source_provider TEXT, source_snapshot_token TEXT,
                source_full_file_token TEXT, source_generated_at TEXT, heartbeat_at TEXT,
                expected_count INT, observed_count INT, coverage REAL, published_at TEXT,
                created_at TEXT, capture_mode TEXT, quality_status TEXT, evidence_json TEXT
            )
            """
        )
        conn.exec_driver_sql(
            """
            CREATE TABLE sm_stock_current (
                stock_code TEXT, short_name TEXT, price REAL, change_pct REAL, volume REAL,
                amount REAL, snapshot_at TEXT, data_source TEXT, source_time TEXT,
                received_at TEXT, batch_id TEXT, quality_status TEXT, permission_status TEXT
            )
            """
        )
        conn.execute(
            text(
                "INSERT INTO st_qmt_realtime_sync_receipt_v2 VALUES "
                "(:id,:sp,:tok,:ftok,:gen,:hb,100,100,1.0,:pub,:cre,'LIVE_FORWARD','PASS',:ev)"
            ),
            [
                {
                    "id": "old-r", "sp": "other_provider", "tok": "1", "ftok": "1",
                    "gen": "2026-08-13 10:14:00", "hb": "2026-08-13 10:14:05",
                    "pub": "2026-08-13 10:14:10", "cre": "2026-08-13 10:14:10",
                    "ev": json.dumps({"full_batch_id": "batch-old"}),
                },
                {
                    "id": "new-r", "sp": "gj_big_qmt_inner", "tok": "2", "ftok": "2",
                    "gen": "2026-08-13 10:15:00", "hb": "2026-08-13 10:15:05",
                    "pub": "2026-08-13 10:15:10", "cre": "2026-08-13 10:15:10",
                    "ev": json.dumps({"full_batch_id": "batch-new"}),
                },
            ],
        )
        conn.execute(
            text(
                "INSERT INTO sm_stock_current VALUES "
                "(:code,'股票',10.0,1.0,1000,1000000,'2026-08-13 10:15:00','gj_big_qmt_inner',"
                "'2026-08-13 10:15:00','2026-08-13 10:15:05','batch-new','PASS','ALLOWED')"
            ),
            [{"code": f"{i:06d}"} for i in range(100)],
        )

    sqls = []
    event.listen(eng, "before_cursor_execute", lambda _c, _cur, stmt, *_a: sqls.append(stmt))
    snapshot = load_validated_snapshot(eng, now=NOW)
    assert snapshot.receipt["receipt_id"] == "new-r"
    assert len(snapshot.rows) == 100
    assert any("SELECT DISTINCT source_provider" in s for s in sqls)
    assert any("WHERE source_provider = " in s for s in sqls)


def test_expire_research_batches_timeout_does_not_block_pattern_or_holding_scans(monkeypatch):
    from biz.intraday_alert import core as alert_core
    from biz.intraday_alert import research as alert_research
    from server.common import pattern_theme_alert as pta

    called: list[str] = []
    monkeypatch.setattr(alert_core, "_is_trade_day", lambda *_a, **_k: True)
    monkeypatch.setattr(alert_core, "ensure_intraday_alert_tables", lambda *_a, **_k: None)

    def _boom_expire(*_a, **_k):
        raise RuntimeError("Lost connection to MySQL server during query (2013)")

    monkeypatch.setattr(alert_research, "expire_research_batches", _boom_expire)
    monkeypatch.setattr(
        alert_core,
        "scan_holding_t0_pullback_alerts",
        lambda *_a, **_k: called.append("holding_t0") or {"checked": 1, "triggered": 0, "delivered": 0},
    )
    monkeypatch.setattr(
        pta,
        "scan_pattern_theme_intraday_alerts",
        lambda *_a, **_k: called.append("pattern_theme") or {"status": "ok", "delivered": 1},
    )

    with pytest.raises(RuntimeError, match="2013"):
        alert_core.run_intraday_scan(object(), object(), mode="shadow", now=datetime(2026, 12, 11, 9, 45))

    assert called == ["holding_t0", "pattern_theme"]


def test_expire_research_batches_idle_skips_write_transaction():
    from sqlalchemy import create_engine, event
    from biz.intraday_alert import research as alert_research

    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.exec_driver_sql(
            f"CREATE TABLE {alert_research.OUTBOX_TABLE} ("
            "outbox_id TEXT PRIMARY KEY, status TEXT, evidence_json TEXT, "
            "claimed_at TEXT, error_message TEXT, created_at TEXT, updated_at TEXT)"
        )
        conn.exec_driver_sql(
            f"INSERT INTO {alert_research.OUTBOX_TABLE} VALUES "
            "('ob-1', 'SENT', '{}', NULL, NULL, '2026-12-11 09:30:00', '2026-12-11 09:30:00')"
        )
    stmts: list[str] = []
    event.listen(eng, "before_cursor_execute", lambda _c, _cur, stmt, *_a: stmts.append(stmt))
    try:
        assert alert_research.expire_research_batches(eng, now=datetime(2026, 12, 11, 9, 45)) == 0
        assert len(stmts) == 1
        assert "SELECT" in stmts[0].upper()
        assert "FOR UPDATE" not in stmts[0].upper()
    finally:
        eng.dispose()
