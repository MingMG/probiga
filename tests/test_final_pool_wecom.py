from __future__ import annotations

from datetime import datetime

import pytest
from sqlalchemy import create_engine, text

from biz.analysis import final_pool_wecom as sender
from integrations.wecom import delivery as wecom_delivery
from integrations.wecom.delivery import DeliveryResult


def _engine():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE si_trade_calendar (trade_date DATE, trade_status INT)"
        ))
        connection.execute(text(
            "INSERT INTO si_trade_calendar (trade_date, trade_status) VALUES "
            "('2026-08-31', 1), ('2026-09-01', 1), "
            "('2026-09-02', 1), ('2026-09-03', 1)"
        ))
    return engine


def _receipt(day: str):
    return {
        "session": {"trade_date": day, "status": "PASS"},
        "receipt": {
            "trade_date": day,
            "status": "PASS",
            "release_id": "c" * 40,
            "governance_run_uid": ("a" if day.endswith("01") else "b") * 32,
            "analysis_run_uid": ("d" if day.endswith("01") else "e") * 32,
            "canonical_batch_status": "COMPLETED",
            "strategy_pool": {"status": "ACTIVE", "count": 1, "root": "f" * 64},
            "formal_pool": {"status": "ACTIVE", "count": 1, "root": "9" * 64},
            "api_checks": {"strategy_pool": "PASS", "formal_pool": "PASS"},
            "automatic_real_order_submission": False,
            "real_order_authority": False,
        },
    }


def _canonical(day: str):
    run_uid = ("a" if day.endswith("01") else "b") * 32
    item = {
        "stock_code": "000001",
        "stock_name": "平安银行",
        "rank_no": 1,
        "is_strategy_candidate": True,
        "dynamic_role": "LEADER",
        "primary_theme": "银行",
        "valid_until": "2026-09-03 09:25:59",
        "reasons": ["盘后证据通过"],
        "action_plan": {
            "label": "回踩区间且承接确认",
            "buy_range": {"low": 10.1, "high": 10.3},
            "protective_stop": 9.8,
        },
        "target": {"reference_price": 10.2},
    }
    return {
        "context": {
            "run_status": "COMPLETED",
            "decision_integrity_verified": True,
            "evidence_as_of": f"{day} 22:35:00",
            "knowledge_cutoff_at": f"{day} 22:20:00",
        },
        "run": {"status": "COMPLETED"},
        "pool": {
            "run_uid": run_uid,
            "trade_date": day,
            "run_status": "COMPLETED",
            "pool_readable": True,
            "decision_integrity_verified": True,
            "build_commit_sha": "c" * 40,
            "canonical_result_hash": "f" * 64,
            "items": [item],
            "automatic_real_order_submission": False,
            "real_order_authority": False,
        },
    }


def _historical_canonical(day: str):
    result = _canonical(day)
    reconstructed_at = "2026-09-03T13:00:20.000000"
    core = {
        "schema": "probiga.qmt-announcement-historical-reconstruction.v2",
        "mode": "HISTORICAL_RECONSTRUCTION",
        "target_trade_date": day,
        "source_query_cutoff_at": f"{day}T23:59:59.999999",
        "reconstructed_at": reconstructed_at,
        "known_at": reconstructed_at,
        "provider": "cninfo.announcement",
        "source": "cninfo.announcement",
        "scheduler_run_uid": "1" * 32,
        "build_sha": "2" * 40,
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }
    provenance = {
        **core,
        "reconstruction_sha256": sender._canonical_hash(core),
    }
    result["context"].update({
        "evidence_as_of": "2026-09-03T13:01:00.000000",
        "knowledge_cutoff_at": "2026-09-03T13:01:00.000000",
        "retrospective_reconstruction": True,
        "reconstruction_mode": "HISTORICAL_RECONSTRUCTION",
        "reconstruction_sha256": provenance["reconstruction_sha256"],
        "reconstructed_at": reconstructed_at,
        "reconstruction_provenance": provenance,
    })
    return result


def _ticket(day: str, run_uid: str, build_sha: str, pool_hash: str):
    return {
        "date": day,
        "data": [{"stock_code": "000001"}],
        "total": 1,
        "identity_verified": True,
        "data_status": "READY",
        "run_uid": run_uid,
        "build_sha": build_sha,
        "canonical_pool_sha256": pool_hash,
    }


def _gate(_engine, pool, *, execution_session: str, now: datetime):
    del _engine, now
    return {
        "status": "COMPLETED",
        "session_date": execution_session,
        "cutoff_at": f"{execution_session} 09:25:59",
        "source_run_uid": pool["run_uid"],
        "gate_hash": "8" * 64,
        "assessments": [{
            "stock_code": "000001",
            "decision_rank": 1,
            "gate_status": "CONFIRMED",
            "advisory_action": "BUY_CANDIDATE",
            "quote_at": f"{execution_session} 09:25:30",
            "reasons": ["竞价价格与承接通过"],
            "alternative_set": [{
                "stock_code": "000002",
                "stock_name": "万科A",
                "relation": "OTHER_SCENARIO",
            }],
        }],
        "automatic_substitution": False,
        "order_authority": False,
    }


def test_final_pool_uses_attested_actual_producer_build_after_linux_release(monkeypatch):
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    observed = []
    def compatible(connection, producer, anchor):
        observed.append((producer, anchor))
        return {"contract_build_sha": "c" * 40}
    def canonical(day):
        payload = _canonical(day)
        payload["pool"]["build_commit_sha"] = "7" * 40
        return payload
    def ticket(day, run_uid, build_sha, pool_hash):
        assert build_sha == "7" * 40
        return _ticket(day, run_uid, build_sha, pool_hash)
    monkeypatch.setattr(sender, "require_compatible_component_build", compatible)
    prepared = sender._validated_pool(
        _engine(), "2026-09-01", now=datetime(2026, 9, 4, 1, 0),
        receipt_loader=lambda _engine, *, trade_date: _receipt(trade_date),
        canonical_loader=canonical, ticket_loader=ticket, gate_loader=_gate,
    )
    assert observed == [("7" * 40, "c" * 40)]
    assert prepared["identity"]["build_sha"] == "7" * 40
    assert prepared["identity"]["contract_release_id"] == "c" * 40
    monkeypatch.setattr(sender, "require_compatible_component_build", lambda *args: {"contract_build_sha": "9" * 40})
    with pytest.raises(sender.FinalPoolDeliveryBlocked, match="component identity"):
        sender._validated_pool(
            _engine(), "2026-09-01", now=datetime(2026, 9, 4, 1, 0),
            receipt_loader=lambda _engine, *, trade_date: _receipt(trade_date),
            canonical_loader=canonical, ticket_loader=ticket, gate_loader=_gate,
        )


def test_target_session_is_validated_and_delivered_without_prior_day_blocker():
    engine = _engine()
    calls = []

    def deliver(_url, content, **kwargs):
        calls.append((content, kwargs))
        return DeliveryResult(
            delivery_id=f"delivery-{len(calls)}",
            success=True,
            segment_count=1,
            delivered_count=1,
            content_sha256=str(len(calls)) * 64,
        )

    def receipt_loader(_engine, *, trade_date: str):
        if trade_date == "2026-09-01":
            return {"session": {"trade_date": trade_date, "status": "RUNNING"}, "receipt": None}
        return _receipt(trade_date)

    result = sender.send_final_pool_batch(
        engine,
        target_trade_date="2026-09-02",
        now=datetime(2026, 9, 4, 1, 0),
        receipt_loader=receipt_loader,
        canonical_loader=_canonical,
        ticket_loader=_ticket,
        gate_loader=_gate,
        delivery_fn=deliver,
        webhook_url="https://example.invalid/webhook",
    )

    assert result["status"] == "SUCCEEDED"
    assert result["covered_trade_dates"] == ["2026-09-02"]
    assert result["delivery_count"] == 1
    assert len(calls) == 1
    content, kwargs = calls[0]
    for required in (
        "盘后 #1", "竞价 #1", "dynamic_role=LEADER", "theme=银行",
        "buy_range=10.1~10.3", "reference=10.2", "protective_stop=9.8",
        "valid_until=2026-09-03 09:25:59", "gate=CONFIRMED",
        "action=BUY_CANDIDATE", "quote_at=2026-09-03 09:25:30",
        "alternative_set=[000002 万科A(OTHER_SCENARIO)]",
        "automatic_substitution=false",
    ):
        assert required in content
    identity = kwargs["audit_identity"]
    assert identity["governance_run_uid"] == "b" * 32
    assert identity["analysis_run_uid"] == "e" * 32
    assert identity["build_sha"] == "c" * 40
    assert identity["canonical_pool_sha256"] == "9" * 64
    assert identity["gate_hash"] == "8" * 64
    assert identity["delivery_status"] == "PASS"
    assert identity["pool_status"] == "ACTIVE"
    assert kwargs["idempotency_key"]


def test_sender_batch_replay_is_idempotent_across_calls(monkeypatch):
    engine = _engine()
    wecom_delivery.privileged_migrate_delivery_receipt_table(engine)
    outbound = []

    class Response:
        status_code = 200

        @staticmethod
        def json():
            return {"errcode": 0, "errmsg": "ok"}

    class Client:
        def __init__(self, *, timeout):
            del timeout

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def post(self, url, *, json, timeout):
            outbound.append((url, json, timeout))
            return Response()

    monkeypatch.setattr(wecom_delivery.httpx, "Client", Client)
    kwargs = {
        "target_trade_date": "2026-09-02",
        "now": datetime(2026, 9, 4, 1, 0),
        "receipt_loader": lambda _engine, *, trade_date: _receipt(trade_date),
        "canonical_loader": _canonical,
        "ticket_loader": _ticket,
        "gate_loader": _gate,
        "delivery_fn": wecom_delivery.deliver_markdown,
        "webhook_url": "https://example.invalid/webhook",
    }

    first = sender.send_final_pool_batch(engine, **kwargs)
    second = sender.send_final_pool_batch(engine, **kwargs)

    assert len(outbound) == 1
    assert [item["delivery_id"] for item in first["deliveries"]] == [
        item["delivery_id"] for item in second["deliveries"]
    ]
    assert all(item["idempotent_replay"] is False for item in first["deliveries"])
    assert all(item["idempotent_replay"] is True for item in second["deliveries"])
    with engine.connect() as connection:
        assert connection.execute(text(
            "SELECT COUNT(*) FROM sys_wecom_delivery_receipt "
            "WHERE delivery_kind='final_pool' AND status='SUCCEEDED'"
        )).scalar_one() == 1


def test_reconstructed_pool_is_explicitly_marked_and_bound_to_receipt():
    engine = _engine()
    calls = []

    def deliver(_url, content, **kwargs):
        calls.append((content, kwargs))
        return DeliveryResult(
            delivery_id=f"historical-{len(calls)}",
            success=True,
            segment_count=1,
            delivered_count=1,
            content_sha256="7" * 64,
        )

    result = sender.send_final_pool_batch(
        engine,
        target_trade_date="2026-09-02",
        now=datetime(2026, 9, 4, 1, 0),
        receipt_loader=lambda _engine, *, trade_date: _receipt(trade_date),
        canonical_loader=_historical_canonical,
        ticket_loader=_ticket,
        gate_loader=_gate,
        delivery_fn=deliver,
        webhook_url="https://example.invalid/webhook",
    )

    assert len(calls) == 1
    assert all("历史重建证据，不代表目标日实时产出" in call[0] for call in calls)
    assert all(
        delivery["retrospective_reconstruction"] is True
        and delivery["reconstruction_mode"] == "HISTORICAL_RECONSTRUCTION"
        and len(delivery["reconstruction_sha256"]) == 64
        and delivery["reconstruction_provenance"]["provider"]
        == "cninfo.announcement"
        for delivery in result["deliveries"]
    )


def test_reconstructed_pool_before_actual_known_time_never_sends():
    engine = _engine()
    calls = []

    def canonical(day: str):
        result = _historical_canonical(day)
        if day == "2026-09-02":
            result["context"]["evidence_as_of"] = (
                "2026-09-03T12:59:59.000000"
            )
        return result

    with pytest.raises(sender.FinalPoolDeliveryBlocked, match="drifted"):
        sender.send_final_pool_batch(
            engine,
            target_trade_date="2026-09-02",
            now=datetime(2026, 9, 4, 1, 0),
            receipt_loader=lambda _engine, *, trade_date: _receipt(trade_date),
            canonical_loader=canonical,
            ticket_loader=_ticket,
            gate_loader=_gate,
            delivery_fn=lambda *_args, **_kwargs: calls.append(True),
            webhook_url="https://example.invalid/webhook",
        )
    assert calls == []


@pytest.mark.parametrize("drift", ["governance_run", "governance_hash", "ticket_run"])
def test_hash_or_run_identity_drift_rejects_all_outbound_delivery(drift):
    engine = _engine()
    calls = []

    def canonical(day: str):
        result = _canonical(day)
        if drift == "governance_run" and day == "2026-09-02":
            result["pool"]["run_uid"] = "0" * 32
        if drift == "governance_hash" and day == "2026-09-02":
            result["pool"]["canonical_result_hash"] = "0" * 64
        return result

    def ticket(day: str, run_uid: str, build_sha: str, pool_hash: str):
        result = _ticket(day, run_uid, build_sha, pool_hash)
        if drift == "ticket_run" and day == "2026-09-02":
            result["run_uid"] = "0" * 32
        return result

    with pytest.raises(sender.FinalPoolDeliveryBlocked, match="drifted"):
        sender.send_final_pool_batch(
            engine,
            target_trade_date="2026-09-02",
            now=datetime(2026, 9, 4, 1, 0),
            receipt_loader=lambda _engine, *, trade_date: _receipt(trade_date),
            canonical_loader=canonical,
            ticket_loader=ticket,
            gate_loader=_gate,
            delivery_fn=lambda *_args, **_kwargs: calls.append(True),
            webhook_url="https://example.invalid/webhook",
        )
    assert calls == []


@pytest.mark.parametrize("mode", ["empty", "unfinished", "receipt_blocked"])
def test_empty_or_unfinished_canonical_pool_never_sends(mode):
    engine = _engine()
    calls = []

    def receipt_loader(_engine, *, trade_date: str):
        result = _receipt(trade_date)
        if mode == "receipt_blocked" and trade_date == "2026-09-02":
            result["session"]["status"] = "BLOCKED"
            result["receipt"]["status"] = "BLOCKED"
        return result

    def canonical(day: str):
        result = _canonical(day)
        if day == "2026-09-02" and mode == "empty":
            result["pool"]["items"] = []
        if day == "2026-09-02" and mode == "unfinished":
            result["run"]["status"] = "RUNNING"
        return result

    with pytest.raises(sender.FinalPoolDeliveryBlocked):
        sender.send_final_pool_batch(
            engine,
            target_trade_date="2026-09-02",
            now=datetime(2026, 9, 4, 1, 0),
            receipt_loader=receipt_loader,
            canonical_loader=canonical,
            ticket_loader=_ticket,
            gate_loader=_gate,
            delivery_fn=lambda *_args, **_kwargs: calls.append(True),
            webhook_url="https://example.invalid/webhook",
        )
    assert calls == []


def test_degraded_verified_empty_defensive_pool_delivers_cleanly_and_checks_ticket_status():
    engine = _engine()
    calls = []

    def degraded_empty_receipt(_engine, *, trade_date: str):
        rec = _receipt(trade_date)
        rec["session"]["status"] = "DEGRADED"
        rec["receipt"]["status"] = "DEGRADED"
        rec["receipt"]["strategy_pool"] = {"status": "EMPTY", "count": 0, "root": "f" * 64}
        rec["receipt"]["formal_pool"] = {"status": "EMPTY", "count": 0, "root": "9" * 64}
        rec["receipt"]["degradations"] = [{"reason_code": "STOCK_FINANCE_DATA_EXCLUDED", "count": 1}]
        return rec

    def empty_canonical(day: str):
        payload = _canonical(day)
        payload["context"]["decision_status"] = "EMPTY"
        payload["run"]["dominant_regime"] = "extreme_event"
        payload["run"]["risk_asset_cap"] = 0.0
        payload["pool"]["items"] = []
        return payload

    def empty_ticket(day: str, run_uid: str, build_sha: str, pool_hash: str):
        return {
            "date": day,
            "data": [],
            "total": 0,
            "identity_verified": True,
            "data_status": "READY",
            "publication_status": "VERIFIED_EMPTY",
            "run_uid": run_uid,
            "build_sha": build_sha,
            "canonical_pool_sha256": pool_hash,
        }

    def empty_gate(_engine, pool, *, execution_session: str, now: datetime):
        gate = _gate(_engine, pool, execution_session=execution_session, now=now)
        gate["assessments"] = []
        return gate

    def deliver(_url, content, **kwargs):
        calls.append((content, kwargs))
        return DeliveryResult(
            delivery_id="delivery-empty-1",
            success=True,
            segment_count=1,
            delivered_count=1,
            content_sha256="5" * 64,
        )

    result = sender.send_final_pool_batch(
        engine,
        target_trade_date="2026-09-02",
        now=datetime(2026, 9, 4, 1, 0),
        receipt_loader=degraded_empty_receipt,
        canonical_loader=empty_canonical,
        ticket_loader=empty_ticket,
        gate_loader=empty_gate,
        delivery_fn=deliver,
        webhook_url="https://example.invalid/webhook",
    )
    assert result["status"] == "SUCCEEDED"
    assert result["delivery_count"] == 1
    assert result["deliveries"][0]["delivery_status"] == "DEGRADED"
    assert result["deliveries"][0]["pool_status"] == "EMPTY"
    content = calls[0][0]
    assert "交付状态=DEGRADED" in content
    assert "STOCK_FINANCE_DATA_EXCLUDED(1)" in content
    assert "今日已验证空仓（0 只候选）" in content
    assert "dominant_regime=extreme_event" in content

    def unverified_empty_ticket(day: str, run_uid: str, build_sha: str, pool_hash: str):
        payload = empty_ticket(day, run_uid, build_sha, pool_hash)
        payload["publication_status"] = "UNAVAILABLE"
        return payload

    with pytest.raises(sender.FinalPoolDeliveryBlocked):
        sender.send_final_pool_batch(
            engine,
            target_trade_date="2026-09-02",
            now=datetime(2026, 9, 4, 1, 0),
            receipt_loader=degraded_empty_receipt,
            canonical_loader=empty_canonical,
            ticket_loader=unverified_empty_ticket,
            gate_loader=empty_gate,
            delivery_fn=deliver,
            webhook_url="https://example.invalid/webhook",
        )
