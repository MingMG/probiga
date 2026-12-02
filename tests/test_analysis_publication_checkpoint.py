import hashlib
import json
from datetime import datetime
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, text

from server.api import scheduler_runtime
from server.common import daily_delivery_control as control
from tests.score_snapshot_helpers import scored_publication
from server.common.analysis_pool_receipt import build_publication_receipt, publication_receipt_is_valid


def _publish(engine, receipt):
    started = datetime(2026, 9, 8, 19)
    run_uid = receipt["run_uid"]
    with patch.object(control, "_control_now", return_value=started):
        control.start_daily_stage_attempt(engine, scheduler_run_uid=run_uid, stage_name="analysis_fast",
            trade_date="2026-09-08", release_id=receipt["build_sha"], strategy_release_id="b" * 64,
            lease_owner="test", lease_seconds=3600)
    output = json.dumps({"trade_date": "2026-09-08", "stock_count": receipt["analysis_count"],
                        "publication_receipt": receipt}, separators=(",", ":"))
    receipt = scheduler_runtime._analysis_publication_for_checkpoint(output)
    replay = scheduler_runtime._history_validation_replay_output(output)
    root = hashlib.sha256(replay.encode()).hexdigest()
    evidence = dict(schema=control.SCHEDULER_VALIDATION_EVIDENCE_SCHEMA,
        run_uid=run_uid, task_type="analysis_fast", build_sha=receipt["build_sha"],
        target_trade_date="2026-09-08", status="success", exit_code=0,
        validation_checked=True, validation_ok=True, replay_output=replay,
        replay_output_sha256=root, input_receipt_root_sha256=root)
    evidence["evidence_sha256"] = control.canonical_sha256(evidence)
    checkpoint = control.bind_analysis_publication_checkpoint(evidence, receipt)
    with engine.begin() as connection:
        control.finish_daily_stage_attempt(connection, scheduler_run_uid=run_uid,
            status="success", input_root_sha256=root, output_dataset_id=run_uid,
            checkpoint=checkpoint, now=datetime(2026, 9, 8, 19, 2))
    return replay


def test_full_snapshot_survives_bounded_history_and_loads_without_governance():
    engine = create_engine("sqlite:///:memory:")
    control.privileged_migrate_daily_delivery_schema(engine)
    receipt = scored_publication([{"stock_code": str(600000 + i)} for i in range(1000)])
    assert len(json.dumps(receipt)) > scheduler_runtime._HISTORY_REPLAY_OUTPUT_LIMIT
    replay = _publish(engine, receipt)
    assert len(replay) < scheduler_runtime._HISTORY_REPLAY_OUTPUT_LIMIT
    assert "payload_base64" not in replay
    actual = control.load_published_analysis_receipt(engine, "2026-09-08", datetime(2026, 9, 9, 9, 30))
    assert actual == receipt
    with pytest.raises(control.DailyDeliveryControlError, match="UNAVAILABLE"):
        control.load_published_analysis_receipt(engine, "2026-09-08", datetime(2026, 9, 8, 19))


def test_original_run_remains_addressable_after_same_day_republication():
    engine = create_engine("sqlite:///:memory:")
    control.privileged_migrate_daily_delivery_schema(engine)
    first, second = scored_publication(), scored_publication(run_uid="3" * 32)
    _publish(engine, first)
    _publish(engine, second)
    assert control.load_published_analysis_receipt(engine, "2026-09-08")["run_uid"] == second["run_uid"]
    assert control.load_published_analysis_receipt(engine, "2026-09-08", run_uid=first["run_uid"]) == first


def test_tampered_checkpoint_fails_without_falling_back_to_older_success():
    engine = create_engine("sqlite:///:memory:")
    control.privileged_migrate_daily_delivery_schema(engine)
    _publish(engine, scored_publication())
    _publish(engine, scored_publication(run_uid="3" * 32))
    with engine.begin() as connection:
        connection.execute(text("UPDATE st_daily_stage_attempt SET checkpoint_json='{}' WHERE scheduler_run_uid=:uid"), {"uid": "3" * 32})
    with pytest.raises(control.DailyDeliveryControlError, match="INVALID"):
        control.load_published_analysis_receipt(engine, "2026-09-08")


def test_disabled_morning_publishers_cannot_replace_the_canonical_pool():
    receipt = scored_publication()
    for publisher in ("analysis_morning_strict", "analysis_premarket_external"):
        with pytest.raises(ValueError, match="CANONICAL_PUBLISHER"):
            build_publication_receipt(manifest=receipt, score_snapshot=receipt["score_snapshot"],
                run_uid=receipt["run_uid"], build_sha=receipt["build_sha"],
                publisher_task_type=publisher, published_at=receipt["published_at"])
        forged = dict(receipt, publisher_task_type=publisher)
        forged["receipt_id"] = control.canonical_sha256({key: value for key, value in forged.items() if key != "receipt_id"})
        assert not publication_receipt_is_valid(forged)


def test_oversized_announcement_receipt_compacts_for_history_and_reloads_from_checkpoint():
    from server.common.qmt_announcement_pit import QMT_ANNOUNCEMENT_SCHEDULER_RECOVERY_ORIGIN

    engine = create_engine("sqlite:///:memory:")
    control.privileged_migrate_daily_delivery_schema(engine)
    run_uid = "a" * 32
    build_sha = "b" * 40
    large_notice = "招股意向书及发行公告全文" * 3000
    receipt = {
        "schema": "probiga.qmt-announcement-task-result.v1",
        "status": "COMPLETE",
        "mode": "HISTORICAL_RECONSTRUCTION_EXISTING",
        "reason_code": "QMT_ANNOUNCEMENT_EXISTING_HISTORICAL_RECONSTRUCTION_COMPLETE",
        "trade_date": "2026-12-01",
        "source": "cninfo.announcement",
        "batch_id": "cninfo-ann-reconstruction-20261201-test",
        "batch_root_hash": "c" * 64,
        "reconstruction_sha256": "d" * 64,
        "fact_cutoff_at": "2026-12-01T23:59:59.999999",
        "decision_at": "2026-12-02T08:18:19.464913",
        "received_at": "2026-12-02T08:18:19.464913",
        "source_query_cutoff_at": "2026-12-01T23:59:59.999999",
        "window_start": "2026-11-01",
        "window_end": "2026-12-01",
        "catalog_batch_id": "cat-20261201",
        "catalog_manifest_hash": "e" * 64,
        "catalog_member_set_hash": "f" * 64,
        "stock_count": 5582,
        "coverage_count": 5582,
        "event_count": 100,
        "empty_stock_count": 5482,
        "capture_seconds": 10,
        "execution_origin": QMT_ANNOUNCEMENT_SCHEDULER_RECOVERY_ORIGIN,
        "validation_run_uid": run_uid,
        "validation_build_sha": build_sha,
        "automatic_real_order_submission": False,
        "real_order_authority": False,
        "reconstruction_provenance": {
            "execution_origin": QMT_ANNOUNCEMENT_SCHEDULER_RECOVERY_ORIGIN,
            "authority": {"reconciliation": {"official_prelisting_entities": [{"stock_code": "301661", "text": large_notice}]}},
        },
    }
    raw_output = json.dumps(receipt, ensure_ascii=False, separators=(",", ":"))
    assert len(raw_output.encode("utf-8")) > scheduler_runtime._HISTORY_REPLAY_OUTPUT_LIMIT

    replay = scheduler_runtime._history_validation_replay_output(raw_output)
    assert len(replay.encode("utf-8")) < scheduler_runtime._HISTORY_REPLAY_OUTPUT_LIMIT
    assert large_notice not in replay
    assert scheduler_runtime.scheduler_output_status(
        {"task_type": "qmt_announcement_pit"}, replay, return_code=0,
    ) == "success"

    root = hashlib.sha256(replay.encode()).hexdigest()
    evidence = dict(
        schema=control.SCHEDULER_VALIDATION_EVIDENCE_SCHEMA,
        run_uid=run_uid, task_type="qmt_announcement_pit", build_sha=build_sha,
        target_trade_date="2026-12-01", status="success", exit_code=0,
        validation_checked=True, validation_ok=True, replay_output=replay,
        replay_output_sha256=root, input_receipt_root_sha256=root,
    )
    evidence["evidence_sha256"] = control.canonical_sha256(evidence)
    bound = control.bind_announcement_receipt_checkpoint(evidence, receipt)
    assert bound["announcement_receipt"] == receipt

    tampered = dict(receipt, batch_root_hash="0" * 64)
    with pytest.raises(control.DailyDeliveryControlError, match="announcement receipt differs"):
        control.bind_announcement_receipt_checkpoint(evidence, tampered)

    started = datetime(2026, 12, 2, 16, 26, 56)
    finished = datetime(2026, 12, 2, 17, 21, 34)
    with patch.object(control, "_control_now", return_value=started):
        control.start_daily_stage_attempt(
            engine, scheduler_run_uid=run_uid, stage_name="qmt_announcement_pit",
            trade_date="2026-12-01", release_id=build_sha, strategy_release_id="b" * 64,
            lease_owner="test", lease_seconds=3600,
        )
    with engine.begin() as connection:
        control.finish_daily_stage_attempt(
            connection, scheduler_run_uid=run_uid, status="success",
            input_root_sha256=root, checkpoint=bound, now=finished,
        )
    with patch("server.common.qmt_announcement_pit.validate_task_result", return_value="complete"):
        loaded = control.select_frozen_initial_announcement_source(
            engine, trade_date="2026-12-01", decision_at=datetime(2026, 12, 2, 17, 25, 0),
        )
    assert loaded is not None
    assert loaded.receipt["batch_id"] == receipt["batch_id"]
    assert loaded.receipt["reconstruction_provenance"] == receipt["reconstruction_provenance"]


def test_checkpoint_extractor_rejects_multiple_nested_publications():
    output = "\n".join(json.dumps({"publication_receipt": receipt}) for receipt in
                       (scored_publication(), scored_publication(run_uid="3" * 32)))
    with pytest.raises(RuntimeError, match="ambiguous"):
        scheduler_runtime._analysis_publication_for_checkpoint(output)


@pytest.mark.parametrize("validator_build", ["3" * 40, "4" * 40])
def test_capture_availability_requires_completed_validator_stage_not_transaction_start(validator_build):
    engine = create_engine("sqlite:///:memory:")
    control.privileged_migrate_daily_delivery_schema(engine)
    run_uid, capture_uid, build = "1" * 32, "2" * 32, "3" * 40
    payload = dict(schema="probiga.market-field-capture.v1", status="COMPLETED", run_id=capture_uid,
        target_date="2026-09-08", collector_build_sha=build, published_at="2026-09-08T19:00:00")
    payload["validated_by_build_sha"] = validator_build
    replay = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    root = hashlib.sha256(replay.encode()).hexdigest()
    evidence = dict(schema=control.SCHEDULER_VALIDATION_EVIDENCE_SCHEMA,
        run_uid=run_uid, task_type="analysis_upper_evidence_prepare", build_sha=validator_build,
        target_trade_date="2026-09-08", status="success", exit_code=0,
        validation_checked=True, validation_ok=True, replay_output=replay,
        replay_output_sha256=root, input_receipt_root_sha256=root)
    evidence["evidence_sha256"] = control.canonical_sha256(evidence)
    with patch.object(control, "_control_now", return_value=datetime(2026, 9, 8, 19)):
        control.start_daily_stage_attempt(engine, scheduler_run_uid=run_uid,
            stage_name="analysis_upper_evidence_prepare", trade_date="2026-09-08",
            release_id=validator_build, strategy_release_id="b" * 64, lease_owner="test", lease_seconds=3600)
    with engine.begin() as connection:
        control.finish_daily_stage_attempt(connection, scheduler_run_uid=run_uid, status="success",
            input_root_sha256=root, checkpoint=evidence, now=datetime(2026, 9, 8, 19, 2))
    args = dict(raw_run_id=capture_uid, stage_name="analysis_upper_evidence_prepare",
                target_date="2026-09-08", build_sha=build)
    with pytest.raises(control.DailyDeliveryControlError, match="COMPLETION_UNAVAILABLE"):
        control.load_completed_market_capture_receipt(engine, decision_at=datetime(2026, 9, 8, 19, 1), **args)
    actual = control.load_completed_market_capture_receipt(engine, decision_at=datetime(2026, 9, 8, 19, 3), **args)
    assert actual["known_at"] == datetime(2026, 9, 8, 19, 2)
    assert actual["receipt"] == payload
    assert actual["validated_by_build_sha"] == validator_build
    with pytest.raises(control.DailyDeliveryControlError, match="COMPLETION_BINDING_INVALID"):
        control.load_completed_market_capture_receipt(engine,
            decision_at=datetime(2026, 9, 8, 19, 3), **{**args, "build_sha": "5" * 40})
