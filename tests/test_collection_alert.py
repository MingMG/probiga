# -*- coding: utf-8 -*-
from __future__ import annotations

import json
from types import SimpleNamespace

from sqlalchemy import create_engine, text

from server.common.announcement_provider import CNINFO_PROVIDER_RECEIPT_SCHEMA, CNINFO_SOURCE
from server.common.collection_alert import (
    build_alert_idempotency_key,
    extract_alert_summary,
    notify_task_terminal_alert_best_effort,
    send_task_terminal_alert,
)
from server.common.qmt_announcement_pit import canonical_hash, load_verified_cninfo_org_ids


def test_extract_alert_summary_prefers_machine_receipt_fields():
    output = (
        "some progress line\n"
        + json.dumps(
            {
                "status": "DATA_BLOCKED",
                "reason_code": "ANNOUNCEMENT_FALLBACK_SECURITY_MASTER_INCOMPLETE",
                "detail": "000698",
            }
        )
    )
    summary = extract_alert_summary(output)
    assert "DATA_BLOCKED" in summary
    assert "ANNOUNCEMENT_FALLBACK_SECURITY_MASTER_INCOMPLETE" in summary
    assert "000698" in summary


def test_alert_idempotency_key_deduplicates_volatile_tokens():
    k1 = build_alert_idempotency_key(
        observed_at="2026-12-01T22:44:01",
        task_type="qmt_announcement_pit",
        status="blocked",
        summary="2026-12-01 22:44:01 run 115900 blocked detail=000698",
    )
    k2 = build_alert_idempotency_key(
        observed_at="2026-12-01T23:10:55",
        task_type="qmt_announcement_pit",
        status="blocked",
        summary="2026-12-01 23:10:55 run 115999 blocked detail=000698",
    )
    k3 = build_alert_idempotency_key(
        observed_at="2026-12-01T23:10:55",
        task_type="qmt_announcement_pit",
        status="blocked",
        summary="2026-12-01 23:10:55 run 115999 blocked detail=301661",
    )
    assert k1 == k2
    assert k1 != k3


def test_send_task_terminal_alert_routes_to_collection_alert_and_skips_success(monkeypatch):
    engine = create_engine("sqlite:///:memory:")
    delivered = []
    monkeypatch.setattr(
        "server.common.collection_alert.get_wecom_webhook",
        lambda kind, required=False: "https://example.invalid/collection-alert"
        if kind == "collection_alert"
        else "",
    )
    monkeypatch.setattr(
        "server.common.collection_alert.deliver_markdown",
        lambda *args, **kwargs: (
            delivered.append((args, kwargs)),
            SimpleNamespace(delivery_id="d1", delivered_count=1, segment_count=1),
        )[1],
    )
    identity = {
        "task_id": 127,
        "task_name": "国金QMT全市场公告PIT同步",
        "task_type": "qmt_announcement_pit",
        "host_name": "WIN-20260322RGF",
        "run_uid": "run-123",
    }
    assert not send_task_terminal_alert(
        engine,
        identity=identity,
        status="success",
        duration=10,
        exit_code=0,
        output="ok",
        observed_at="2026-12-01T22:45:00",
    )
    assert delivered == []

    assert send_task_terminal_alert(
        engine,
        identity=identity,
        status="blocked",
        duration=35,
        exit_code=2,
        output='{"status":"DATA_BLOCKED","reason_code":"ANNOUNCEMENT_FALLBACK_SECURITY_MASTER_INCOMPLETE","detail":"000698"}',
        observed_at="2026-12-01T22:45:00",
    )
    assert len(delivered) == 1
    args, kwargs = delivered[0]
    assert args[0] == "https://example.invalid/collection-alert"
    assert "000698" in args[1]
    assert kwargs["webhook_kind"] == "collection_alert"
    assert kwargs["delivery_kind"] == "collection_task_alert"
    assert kwargs["idempotency_key"].startswith("collection-task-alert:2026-12-01:qmt_announcement_pit:blocked:")


def test_notify_task_terminal_alert_best_effort_swallows_delivery_errors(monkeypatch):
    engine = create_engine("sqlite:///:memory:")
    monkeypatch.setattr(
        "server.common.collection_alert.get_wecom_webhook",
        lambda kind, required=False: "https://example.invalid/collection-alert",
    )

    def boom(*_args, **_kwargs):
        raise RuntimeError("wecom down")

    monkeypatch.setattr("server.common.collection_alert.deliver_markdown", boom)
    notify_task_terminal_alert_best_effort(
        engine,
        identity={"task_id": 1, "task_name": "t", "task_type": "x", "host_name": "h", "run_uid": "u"},
        status="failed",
        duration=5,
        exit_code=1,
        output="ERROR: boom",
        observed_at="2026-12-01T22:50:00",
    )


def test_load_verified_cninfo_org_ids_reads_only_valid_complete_receipts():
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE st_pit_source_coverage (
                    fact_kind VARCHAR(32),
                    source VARCHAR(64),
                    watermark_kind VARCHAR(64),
                    coverage_status VARCHAR(32),
                    known_at VARCHAR(32),
                    batch_id VARCHAR(128),
                    stock_code VARCHAR(16),
                    payload_json TEXT
                )
                """
            )
        )
        valid_receipt = {
            "schema": CNINFO_PROVIDER_RECEIPT_SCHEMA,
            "status": "COMPLETE",
            "source": CNINFO_SOURCE,
            "stock_code": "000698",
            "org_id": "gssz0000698",
            "query_stock_identity": "000698,gssz0000698",
        }
        tampered_receipt = {
            "schema": CNINFO_PROVIDER_RECEIPT_SCHEMA,
            "status": "COMPLETE",
            "source": CNINFO_SOURCE,
            "stock_code": "000002",
            "org_id": "gssz0000002",
            "query_stock_identity": "000002,gssz0000002",
        }
        conn.execute(
            text(
                "INSERT INTO st_pit_source_coverage VALUES "
                "('event', :source, 'QUERY_CUTOFF', 'COMPLETE', '2026-11-30 20:00:00', 'b1', '000698', :p1), "
                "('event', :source, 'QUERY_CUTOFF', 'COMPLETE', '2026-11-30 20:00:00', 'b1', '000002', :p2)"
            ),
            {
                "source": CNINFO_SOURCE,
                "p1": json.dumps(
                    {
                        "evidence": {
                            "provider_receipt": valid_receipt,
                            "provider_receipt_hash": canonical_hash(valid_receipt),
                        }
                    }
                ),
                "p2": json.dumps(
                    {
                        "evidence": {
                            "provider_receipt": tampered_receipt,
                            "provider_receipt_hash": "0" * 64,
                        }
                    }
                ),
            },
        )
    resolved = load_verified_cninfo_org_ids(engine, ["000698", "000002", "999999"])
    assert resolved == {"000698": "gssz0000698"}


def test_send_task_terminal_alert_suppresses_benign_non_window_deferral(monkeypatch):
    engine = create_engine("sqlite:///:memory:")
    delivered = []
    monkeypatch.setattr(
        "server.common.collection_alert.get_wecom_webhook",
        lambda kind, required=False: "https://example.invalid/collection-alert",
    )
    monkeypatch.setattr(
        "server.common.collection_alert.deliver_markdown",
        lambda *args, **kwargs: delivered.append((args, kwargs)),
    )
    sent = send_task_terminal_alert(
        engine,
        identity={"task_id": 4, "task_name": "同花顺热门概念", "task_type": "hot_concept", "host_name": "h", "run_uid": "u"},
        status="blocked",
        duration=1,
        exit_code=None,
        output="DATA_BLOCKED: release catch-up current-snapshot publication window is not open",
        observed_at="2026-12-01T09:00:00",
    )
    assert sent is False
    assert delivered == []


def test_build_exposure_catalog_excludes_non_stock_etf_codes(monkeypatch):
    from datetime import datetime
    from biz.intelligence import exposure_risk_watch

    fake_catalog = SimpleNamespace(
        batch_id="cat-1",
        manifest_hash="a" * 64,
        member_set_hash="b" * 64,
        members=[{"stock_code": "000001", "qmt_code": "000001.SZ"}],
        eligible_codes=lambda _target: ["000001"],
    )
    monkeypatch.setattr(
        exposure_risk_watch,
        "load_stock_catalog",
        lambda _conn, decision_known_at: fake_catalog,
    )
    engine = create_engine("sqlite:///:memory:")
    catalog, scope = exposure_risk_watch.build_exposure_catalog(
        engine,
        exposure_sources={"000001": ["USER_HOLDING"], "159915": ["USER_WATCHLIST"]},
        decision_at=datetime(2026, 12, 1, 22, 56, 0),
    )
    assert catalog.codes == ("000001",)
    assert scope["excluded_non_stock_codes"] == ["159915"]


def test_intraday_capital_flow_retry_forces_fresh_connection():
    import requests
    from tools.crawl_intraday_capital_flow_fast import _request_page

    calls = []

    class _FakeResp:
        def raise_for_status(self):
            return None

        def json(self):
            return {"data": {"total": 1, "diff": []}}

    class _FakeSession:
        def get(self, url, params=None, timeout=None, headers=None):
            calls.append(headers)
            if len(calls) == 1:
                raise requests.ConnectionError("RemoteDisconnected")
            return _FakeResp()

    payload = _request_page(
        _FakeSession(),
        page=1,
        page_size=100,
        timeout=5.0,
        attempts=3,
        retry_delay=0.0,
        sleep=lambda _s: None,
    )
    assert payload["data"]["total"] == 1
    assert calls == [None, {"Connection": "close"}]
