import json

import pytest

from server.api.scheduler_runtime import _history_validation_replay_output, _HISTORY_REPLAY_OUTPUT_LIMIT
from tools.sync_concept_ths import AcquisitionShards, RESULT_SCHEMA, history_receipt, result_hash


@pytest.mark.parametrize("completed", [0, 98, 390])
def test_oversize_ths_receipt_survives_scheduler_and_preserves_partition_proofs(tmp_path, monkeypatch, completed):
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path))
    indices = [str(885001 + i) for i in range(390)]
    done = indices[:completed]
    scope = dict(source_trade_date="2026-12-31", catalog_sha256="c" * 64)
    receipt = dict(**scope, schema=RESULT_SCHEMA, provider="ths_native_members",
                   status="COMPLETE" if completed == 390 else "PARTIAL",
                   completed_indices=done, empty_indices=[], reused_indices=done,
                   reused_published_indices=[], source_proven_indices=done,
                   duplicate_indices=[[i, 25, 24, 1, "a" * 64] for i in done],
                   failed_indices=[dict(index_code=i, error="THS member sync deadline exceeded")
                                   for i in indices[completed:]])
    receipt["result_sha256"] = result_hash(receipt)
    raw = json.dumps(receipt, separators=(",", ":"))
    assert len(raw.encode()) > _HISTORY_REPLAY_OUTPUT_LIMIT
    with pytest.raises(RuntimeError, match="exceeds bounded history"):
        _history_validation_replay_output(raw)
    stored = _history_validation_replay_output(history_receipt(receipt))
    assert len(stored.encode()) <= _HISTORY_REPLAY_OUTPUT_LIMIT
    replay = json.loads(stored)
    assert replay.pop("result_sha256") == result_hash(replay)
    assert replay["completed_indices"] == done
    assert [r["index_code"] for r in replay["failed_indices"]] == indices[completed:]
    assert AcquisitionShards("ths_native_members", scope).load(replay["full_receipt_sha256"]) == receipt
    receipt["status"] = "tampered"
    with pytest.raises(ValueError, match="checksum"):
        history_receipt(receipt)
