"""A failed minute-flow sweep must reach scheduler history with its actual cause."""
from contextlib import nullcontext
from datetime import datetime

import pytest

from server.api import scheduler_runtime
from server.common.scheduler_validation import _single_nested_machine_payload, scheduler_output_status
from tests.test_intraday_capital_flow import _context
from tools import crawl_minute_kline as collector


def _failed_sweep(monkeypatch, size):
    now = datetime(2026, 9, 11, 13, 36)
    monkeypatch.setattr(collector, "_now", lambda: now)
    monkeypatch.setattr(collector, "_create_flow_stage", lambda engine: ("stage", object()))
    monkeypatch.setattr(collector, "_drop_flow_stage", lambda *args: None)
    monkeypatch.setattr(collector, "_publish_flow_stage", lambda *a, **kw: pytest.fail("published failed sweep"))
    codes = [(f"{i:06d}", 0) for i in range(1, size+1)]
    no_trade = {codes[-1][0]}

    def unavailable(pending, fetch, workers):
        return nullcontext((code, collector.MinuteSourceError("SOURCE_UNAVAILABLE"), now)
                           for code, market in pending)

    monkeypatch.setattr(collector, "_minute_fetch_workers", unavailable)
    receipt = collector._collect_minutes(object(), codes, kind="flow", table=collector.FLOW_TABLE,
        trade_date="2026-09-11", min_coverage=.50, context=_context(clock="13:36:00"), no_trade_codes=no_trade)
    return receipt, [c for c, _ in codes if c not in no_trade], sorted(no_trade)


def test_full_market_failure_is_replayable_and_cannot_become_success(monkeypatch):
    receipt, missing, no_trade = _failed_sweep(monkeypatch, 5400)
    previous = {k:v for k,v in receipt.items() if not k.endswith("_sample") and k != "compacted_csv"}
    previous.update(missing_codes_csv=collector._codes_csv(missing), no_trade_codes_csv=collector._codes_csv(no_trade))
    oversized = collector._result_json(collector._seal_result(previous))
    with pytest.raises(RuntimeError, match="machine receipt exceeds bounded history evidence"):
        scheduler_runtime._terminal_history_output(oversized, "", oversized)

    assert receipt["status"] == "coverage_failed" and receipt["acquisition_status"] == "FAILED"
    assert receipt["written_rows"] == 0 and receipt["compacted_csv"]
    assert receipt["failure_reason_counts"] == {"SOURCE_UNAVAILABLE": len(missing)}
    for group, codes in (("missing", missing), ("no_trade", no_trade)):
        assert receipt[group + "_count"] == len(codes)
        assert receipt[group + "_codes_sha256"] == collector._digest(codes)
        assert receipt[group + "_codes_sample"] == codes[:20]
        assert group + "_codes_csv" not in receipt
    assert collector._seal_result(receipt) == receipt
    stdout = collector._result_json(receipt)
    assert len(stdout.encode()) <= collector.RESULT_REPLAY_BUDGET
    history = scheduler_runtime._terminal_history_output(stdout, "采集失败" * 20000, stdout)
    assert _single_nested_machine_payload(history, schema=collector.RESULT_SCHEMA) == receipt
    task = dict(task_type="intraday_minute_flow", script_path="tools/crawl_minute_kline.py",
                script_args="--type flow --min-coverage 0.50 --skip-closed")
    for code in (0, 2):
        assert scheduler_output_status(task, stdout, return_code=code) == "failed"
    with pytest.raises(ValueError, match="invalid collection identity"):
        collector.validate_result(receipt)


def test_small_failure_and_written_receipts_keep_full_code_sets(monkeypatch):
    receipt, missing, no_trade = _failed_sweep(monkeypatch, 5)
    assert "compacted_csv" not in receipt
    assert receipt["missing_codes_csv"] == collector._codes_csv(missing)
    assert receipt["no_trade_codes_csv"] == collector._codes_csv(no_trade)
    large = dict(receipt, status="written", missing_codes_csv="000123," * 5000)
    assert collector._seal_failure(large) == collector._seal_result(large)
    with pytest.raises(ValueError, match="receipt budget"):
        collector.validate_result(collector._seal_result(large))
