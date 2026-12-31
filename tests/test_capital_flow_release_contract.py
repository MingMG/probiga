from __future__ import annotations

from contextlib import nullcontext
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
import json
import threading
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from server.api import scheduler_runtime
from server.common import release_data_readiness_contract as readiness
from server.common import scheduler_validation
from server.common.scheduler_args import build_scheduler_task_args
from tools import crawl_realtime_batch as flow
from tools import verify_direct_capital_flow_daily as direct_flow


TARGET = "2026-08-26"
LATEST = "2026-08-27"
BUILD_SHA = "a" * 40


@pytest.mark.parametrize("broken", [None, "short", "disconnected", "changed_total"])
def test_close_batch_survives_disconnected_default_route_without_partial_pages(monkeypatch, broken):
    import subprocess
    from urllib.parse import parse_qs, urlsplit
    import requests

    def disconnected(*args, **kwargs):
        raise requests.ConnectionError("Remote end closed connection without response")

    pages = []
    def edge(command, **kwargs):
        assert "--resolve" in command and "--max-time" in command and "--max-filesize" in command
        assert 0 < kwargs["timeout"] <= 15
        url = urlsplit(command[-1])
        assert url.hostname == "push2delay.eastmoney.com" and url.path == "/api/qt/clist/get"
        pn = int(parse_qs(url.query)["pn"][0])
        pages.append(pn)
        if broken == "disconnected" and pn == 2:
            return subprocess.CompletedProcess(command, 52, stdout=b"")
        items = [_item(TARGET, f"{pn:06d}")]
        if broken == "short":
            items = []
        data = {"total": 3 if broken == "changed_total" and pn == 2 else 2, "diff": items}
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps({"rc": 0, "data": data}).encode())

    monkeypatch.setattr(flow.SESSION, "get", disconnected)
    monkeypatch.setattr(subprocess, "run", edge)
    monkeypatch.setattr(flow.time, "sleep", lambda *_: None)
    def batch():
        return flow.fetch_batch(flow.CAPITAL_FLOW_MARKETS, "f12,f14,f62,f66,f72,f78,f84,f124",
                                page_size=1, fid="f12", po="0")
    if broken:
        with pytest.raises(RuntimeError, match="capital-flow page"):
            batch()
        assert len(pages) <= 3
    else:
        rows = batch()
        assert pages == [1, 2]
        assert [r["f12"] for r in rows] == ["000001", "000002"]
        assert all(r["f124"] == _timestamp(TARGET) for r in rows)


def test_failed_flow_request_cancels_queued_network_work(monkeypatch):
    submitted = threading.Event()
    exiting = threading.Event()
    started = []

    class ProviderPool(ThreadPoolExecutor):
        def shutdown(self, *args, **kwargs):
            # Let the already in-flight provider finish when collection exits.
            # Use real executor queues so this catches the former full drain.
            exiting.set()
            return super().shutdown(*args, **kwargs)

    def completed(futures):
        submitted.set()
        yield from as_completed(futures)

    def provider(code, target):
        started.append(code)
        assert submitted.wait(5)
        if code == "920000":
            raise RuntimeError("native source unavailable")
        assert exiting.wait(5)
        return None

    monkeypatch.setenv("FLOW_FALLBACK_WORKERS", "1")
    monkeypatch.setattr(flow, "ThreadPoolExecutor", ProviderPool)
    monkeypatch.setattr(flow, "as_completed", completed)
    monkeypatch.setattr(flow, "_fetch_exact_eastmoney_flow_row", provider)
    with pytest.raises(RuntimeError, match="exact historical capital-flow fallback failed"):
        flow._fetch_missing_flow_rows({f"920{i:03d}" for i in range(80)}, trade_date=TARGET)
    assert started[0] == "920000"
    assert len(started) <= 2


@pytest.fixture(autouse=True)
def isolated_flow_engine(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 8, 27, 16, tzinfo=tz)

    monkeypatch.setattr(flow, "datetime", Clock)
    engine = MagicMock(name="minute_data_engine")
    monkeypatch.setattr(flow, "get_minute_engine", lambda: engine)
    return engine


def test_daily_flow_universe_requires_every_traded_market_including_bse(monkeypatch):
    engine = MagicMock()
    monkeypatch.setattr(flow, "routed_read_engine", lambda _sql, _engine: engine)
    engine.connect.return_value.__enter__.return_value.execute.return_value.mappings.return_value.all.return_value = [
        {"stock_code": code, "volume": 100, "amount": 1000}
        for code in ("000001", "600000", "830799", "920071")
    ]
    assert flow._read_target_flow_codes(engine, TARGET) == ({
        "000001", "600000", "830799", "920071",
    }, set())


def test_existing_backfill_source_is_reused_without_relabeling():
    frame = _flow_frame("600000", source="push2hist")
    verified, missing, optional_count = flow._inspect_reusable_flow_partition(
        frame, trade_date=TARGET, target_codes={"600000"})
    assert not missing
    assert optional_count == 0
    assert verified["data_source"].tolist() == ["push2hist"]


def test_optional_historical_flow_does_not_hide_missing_traded_rows_or_wrong_dates():
    rows = _flow_frame("600000", "830799")
    scope = dict(trade_date=TARGET, target_codes={"600000", "920001"}, optional_codes={"830799"})
    verified, missing, count = flow._inspect_reusable_flow_partition(rows, **scope)
    assert list(verified.stock_code) == ["600000"] and missing == {"920001"} and count == 1
    rows.loc[rows.stock_code == "830799", "trade_date"] = LATEST
    with pytest.raises(RuntimeError, match="another date"):
        flow._inspect_reusable_flow_partition(rows, **scope)


def test_provider_task_cannot_certify_a_partition_missing_bse_flow(monkeypatch):
    universe = MagicMock(expected_code_set_hash="catalog-hash")
    monkeypatch.setattr(scheduler_validation, "load_daily_stock_universe", lambda *_a, **_k: universe)
    monkeypatch.setattr(scheduler_validation, "_read_all", lambda *_a, **_k: [])
    calls = []
    def coverage(_universe, **kwargs):
        calls.append(kwargs)
        if "flow_rows" in kwargs:
            raise RuntimeError("missing BSE flow")
        return {"kline_count": 5546}
    monkeypatch.setattr(scheduler_validation, "validate_daily_stock_coverage", coverage)
    kwargs = dict(target_date=datetime.fromisoformat(TARGET).date(), decision_known_at=datetime.fromisoformat(LATEST))
    with pytest.raises(RuntimeError, match="missing BSE"):
        scheduler_validation._validate_daily_universe_coverage(object(), task_type="capital_flow_batch_fast", **kwargs)
    assert "flow_rows" in calls[-1]
    with pytest.raises(RuntimeError, match="missing BSE"):
        scheduler_validation._validate_daily_universe_coverage(object(), task_type="analysis_fast", **kwargs)


def test_bounded_raw_gap_repair_gets_release_slot_before_long_provider_jobs(monkeypatch):
    monkeypatch.setattr(scheduler_runtime, "_release_build_catchup_allowed", lambda *_a, **_k: True)
    now = datetime(2026, 9, 5, 19)
    repair = {"id": 116, "task_type": "linux_recent_data_gap_repair"}
    other = {"id": 45, "task_type": "capital_flow_batch_fast"}
    assert scheduler_runtime._scheduler_task_sort_key(repair, now=now) < scheduler_runtime._scheduler_task_sort_key(other, now=now)


def _timestamp(day: str, hour: int = 15) -> int:
    parsed = datetime.fromisoformat(f"{day}T{hour:02d}:00:00").replace(
        tzinfo=flow.SHANGHAI
    )
    return int(parsed.timestamp())


def _item(day: str, code: str = "600000") -> dict:
    return {
        "f12": code,
        "f14": "test",
        "f62": 100,
        "f66": 40,
        "f72": 30,
        "f78": 20,
        "f84": 10,
        "f124": _timestamp(day),
    }


def _flow_frame(*codes: str, day: str = TARGET, source: str = "east_push2delay"):
    return pd.DataFrame([
        {
            "stock_code": code,
            "trade_date": day,
            "main_net_inflow": 100,
            "max_net_inflow": 40,
            "lg_net_inflow": 30,
            "mid_net_inflow": 20,
            "sm_net_inflow": 10,
            "data_source": source,
        }
        for code in codes
    ])


def _receipt(day: str = TARGET, *, generated_at: str | None = None) -> dict:
    captured_at = generated_at or f"{day}T15:21:00"
    partition_sha256 = "b" * 64
    source_counts = {"east_push2delay": 5000}
    execution = {
        "mode": flow.CAPITAL_FLOW_EXECUTION_VERIFIED_EXISTING,
        "target_kind": "historical",
        "captured_at": captured_at,
        "reuse_verified_existing": True,
        "existing_row_count": 5000,
        "missing_before_count": 0,
        "rows_written": 0,
        "live_source_called": False,
        "historical_fallback_called": False,
        "network_accessed": False,
        "target_code_count": 5000,
        "live_primary_row_count": 0,
        "fallback_requested_count": 0,
        "fallback_returned_count": 0,
        "partition_replaced": False,
        "partition_verified": True,
        "partition_sha256": partition_sha256,
        "source_counts": source_counts,
    }
    return flow._signed_receipt(
        {
            "schema": flow.CAPITAL_FLOW_RESULT_SCHEMA,
            "status": "PASS",
            "task_type": flow.CAPITAL_FLOW_TASK_TYPE,
            "dataset": flow.CAPITAL_FLOW_DATASET,
            "build_sha": BUILD_SHA,
            "trade_date": day,
            "source_trade_date": day,
            "source_timestamp_required": True,
            "row_count": 5000,
            "execution_mode": execution["mode"],
            "captured_at": captured_at,
            "partition_sha256": partition_sha256,
            "source_counts": source_counts,
            "execution": execution,
            "elapsed_seconds": 1.0,
            "generated_at": captured_at,
        }
    )


def _direct_receipt(
    day: str = TARGET,
    *,
    verified_at: str | None = None,
) -> dict:
    verified_at = verified_at or f"{day}T15:45:00"
    return direct_flow.sign_receipt({
        "schema": direct_flow.RECEIPT_SCHEMA,
        "status": "PASS",
        "task_type": direct_flow.TASK_TYPE,
        "dataset": direct_flow.DATASET,
        "provider": direct_flow.PROVIDER,
        "build_sha": BUILD_SHA,
        "trade_date": day,
        "source_trade_date": day,
        "row_count": 5000,
        "expected_row_count": 5000,
        "code_set_sha256": "d" * 64,
        "partition_sha256": "e" * 64,
        "source_counts": {direct_flow.PROVIDER: 5000},
        "verification_mode": "direct_qmt_persisted_read_only",
        "read_only": True,
        "network_accessed": False,
        "verified_at": verified_at,
    })


def _current_receipt(
    day: str = LATEST,
    *,
    generated_at: str | None = None,
) -> dict:
    captured_at = generated_at or f"{day}T15:21:00"
    partition_sha256 = "c" * 64
    source_counts = {"east_push2delay": 5000}
    execution = {
        "mode": flow.CAPITAL_FLOW_EXECUTION_CURRENT_LIVE,
        "target_kind": "current",
        "captured_at": captured_at,
        "reuse_verified_existing": True,
        "existing_row_count": 0,
        "missing_before_count": 5000,
        "rows_written": 5000,
        "live_source_called": True,
        "historical_fallback_called": False,
        "network_accessed": True,
        "target_code_count": 5000,
        "live_primary_row_count": 5000,
        "live_primary_first_at": f"{day}T15:00:00+08:00",
        "live_primary_last_at": f"{day}T15:12:00+08:00",
        "fallback_requested_count": 0,
        "fallback_returned_count": 0,
        "partition_replaced": True,
        "partition_verified": True,
        "partition_sha256": partition_sha256,
        "source_counts": source_counts,
    }
    return flow._signed_receipt({
        "schema": flow.CAPITAL_FLOW_RESULT_SCHEMA,
        "status": "PASS",
        "task_type": flow.CAPITAL_FLOW_TASK_TYPE,
        "dataset": flow.CAPITAL_FLOW_DATASET,
        "build_sha": BUILD_SHA,
        "trade_date": day,
        "source_trade_date": day,
        "source_timestamp_required": True,
        "row_count": 5000,
        "execution_mode": execution["mode"],
        "captured_at": captured_at,
        "partition_sha256": partition_sha256,
        "source_counts": source_counts,
        "execution": execution,
        "elapsed_seconds": 1.0,
        "generated_at": captured_at,
    })


def test_release_capital_flow_is_closed_target_and_analysis_prerequisite():
    assert (
        "capital_flow_batch_fast"
        in readiness.RELEASE_CATCHUP_CLOSED_TARGET_TASK_TYPES
    )
    assert "capital_flow_batch_fast" in readiness.RELEASE_DATA_CATCHUP_DEPENDENCIES["analysis_fast"]
    for task_type in ("analysis_morning_strict", "analysis_premarket_external"):
        assert task_type not in readiness.RELEASE_DATA_CATCHUP_DEPENDENCIES


def test_release_capital_flow_args_bind_exact_closed_date_without_changing_cron():
    row = {
        "task_type": "capital_flow_batch_fast",
        "script_args": "--only flow --min-coverage 0.70 --json",
        "date_param": "",
    }
    assert build_scheduler_task_args(
        row,
        "tools/crawl_realtime_batch.py",
        "2026-08-27",
    ) == ["--only", "flow", "--min-coverage", "0.70", "--json"]
    release_args = build_scheduler_task_args(
        {**row, "_trigger_source": "release_catchup"},
        "tools/crawl_realtime_batch.py",
        TARGET,
    )
    assert release_args[-3:] == [
        "--trade-date",
        TARGET,
        "--reuse-verified-existing",
    ]
    assert release_args.count("--reuse-verified-existing") == 1

    explicit = build_scheduler_task_args(
        {
            **row,
            "script_args": row["script_args"] + " --reuse-verified-existing",
            "_trigger_source": "release_catchup",
        },
        "tools/crawl_realtime_batch.py",
        TARGET,
    )
    assert explicit.count("--reuse-verified-existing") == 1

    with pytest.raises(ValueError, match="duplicated"):
        build_scheduler_task_args(
            {
                **row,
                "script_args": (
                    row["script_args"]
                    + " --reuse-verified-existing --reuse-verified-existing"
                ),
                "_trigger_source": "release_catchup",
            },
            "tools/crawl_realtime_batch.py",
            TARGET,
        )

    with pytest.raises(ValueError, match="conflicts"):
        build_scheduler_task_args(
            {
                **row,
                "script_args": row["script_args"] + " --reuse-verified-existing=false",
                "_trigger_source": "release_catchup",
            },
            "tools/crawl_realtime_batch.py",
            TARGET,
        )

    with pytest.raises(ValueError, match="authoritative target"):
        build_scheduler_task_args(
            {
                **row,
                "script_args": (
                    "--only flow --min-coverage 0.70 --json "
                    "--trade-date 2026-08-25"
                ),
                "_trigger_source": "release_catchup",
            },
            "tools/crawl_realtime_batch.py",
            TARGET,
        )


def test_direct_qmt_verifier_args_bind_exact_date_without_legacy_reuse_flag():
    row = {
        "task_type": "capital_flow_batch_fast",
        "script_args": "--json",
        "date_param": "",
    }
    assert build_scheduler_task_args(
        row,
        "tools/verify_direct_capital_flow_daily.py",
        LATEST,
    ) == ["--json"]
    assert build_scheduler_task_args(
        {
            **row,
            "_trigger_source": "release_catchup",
            "_scheduler_target_trade_date": TARGET,
        },
        "tools/verify_direct_capital_flow_daily.py",
        TARGET,
    ) == ["--json", "--trade-date", TARGET]


def test_release_capital_flow_target_rolls_over_at_1800():
    row = {"task_type": "capital_flow_batch_fast"}
    with patch(
        "server.api.scheduler_runtime._release_catchup_closed_target_date",
        return_value=TARGET,
    ):
        assert scheduler_runtime._attach_release_catchup_expected_targets(
            object(),
            [row],
            now=datetime(2026, 8, 27, 17, 59),
        )
    assert row["_release_expected_target_date"] == TARGET

    with patch(
        "server.api.scheduler_runtime._release_catchup_closed_target_date",
        return_value="2026-08-27",
    ):
        assert scheduler_runtime._attach_release_catchup_expected_targets(
            object(),
            [row],
            now=datetime(2026, 8, 27, 18, 0),
        )
    assert row["_release_expected_target_date"] == "2026-08-27"


def test_ordinary_1520_then_release_retry_never_backlabels_and_converges(
    monkeypatch,
):
    build_sha = "c" * 40
    row = {
        "id": 884,
        "task_type": "capital_flow_batch_fast",
        "_release_history_available": True,
        "_release_catchup_authorized": True,
        "_release_expected_target_required": True,
        "_release_expected_target_available": True,
        "_release_expected_target_date": TARGET,
        # A successful ordinary 15:20 run deliberately has no hash-bound
        # release target and therefore cannot satisfy release readiness.
        "_release_terminal_status": "success",
        "_release_terminal_build_sha": build_sha,
        "_release_terminal_exit_code": 0,
        "_release_terminal_output": "ordinary cron success",
    }
    monkeypatch.setattr(
        scheduler_runtime,
        "_scheduler_build_commit_sha",
        lambda: build_sha,
    )
    assert scheduler_runtime._release_build_catchup_allowed(
        row,
        now=datetime(2026, 8, 27, 15, 21),
    )

    monkeypatch.setattr(flow, "_require_open_trade_date", lambda *_args: None)
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_args: LATEST)
    live = MagicMock(return_value=[_item(LATEST)])
    monkeypatch.setattr(
        flow,
        "fetch_batch",
        live,
    )
    with pytest.raises(RuntimeError, match="requires explicit"):
        flow.refresh_flow(
            object(),
            trade_date=TARGET,
            min_coverage=0.7,
            require_source_date=True,
        )
    live.assert_not_called()

    # A failed pre-rollover attempt retains bounded retry backoff.  Once that
    # backoff expires after the 18:00 target rollover, today's exact snapshot
    # is eligible and the same source-date guard admits it.
    row.update(
        {
            "_release_expected_target_date": "2026-08-27",
            "_release_terminal_status": "failed",
            "_release_terminal_finished_at": datetime(2026, 8, 27, 17, 59),
            "_release_terminal_exit_code": 1,
        }
    )
    assert not scheduler_runtime._release_build_catchup_allowed(
        row,
        now=datetime(2026, 8, 27, 18, 0),
    )
    retry_at = datetime(2026, 8, 27, 17, 59) + timedelta(
        minutes=scheduler_runtime.RELEASE_CATCHUP_RETRY_INTERVAL_MINUTES
    )
    assert scheduler_runtime._release_build_catchup_allowed(row, now=retry_at)
    assert flow._exact_flow_source_items(
        [_item(LATEST)],
        trade_date=LATEST,
    ) == [(_item(LATEST), datetime(2026, 8, 27, 15, tzinfo=flow.SHANGHAI))]


def test_historical_complete_partition_reuses_without_network_or_write(monkeypatch):
    target_codes = {"600000", "920001"}
    evidence = {}
    monkeypatch.setattr(flow, "_require_open_trade_date", lambda *_args: None)
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_args: LATEST)
    monkeypatch.setattr(
        flow,
        "_read_target_flow_codes",
        lambda *_args: (target_codes, set()),
    )
    monkeypatch.setattr(
        flow,
        "_read_existing_flow_partition",
        lambda *_args: _flow_frame("600000", "920001"),
    )
    for name in (
        "fetch_batch",
        "_fetch_missing_flow_rows",
        "_replace_table_rows_flow_partition_exact",
        "_upsert_flow_partition_delta_exact",
    ):
        monkeypatch.setattr(
            flow,
            name,
            lambda *_args, _name=name, **_kwargs: pytest.fail(
                f"historical complete fast-path called {_name}"
            ),
        )

    result = flow.refresh_flow(
        object(),
        trade_date=TARGET,
        require_source_date=True,
        reuse_verified_existing=True,
        execution_evidence=evidence,
    )

    assert type(result) is int
    assert result == 2
    assert evidence["mode"] == flow.CAPITAL_FLOW_EXECUTION_VERIFIED_EXISTING
    assert evidence["target_kind"] == "historical"
    assert evidence["network_accessed"] is False
    assert evidence["live_source_called"] is False
    assert evidence["rows_written"] == 0
    assert evidence["partition_replaced"] is False
    assert evidence["partition_verified"] is True
    assert len(evidence["partition_sha256"]) == 64
    assert evidence["source_counts"] == {"east_push2delay": 2}


def test_historical_partial_fetches_only_exact_missing_codes_and_never_live(
    monkeypatch, isolated_flow_engine,
):
    target_codes = {"600000", "920001"}
    evidence = {}
    observed = {}
    monkeypatch.setattr(flow, "_require_open_trade_date", lambda *_args: None)
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_args: LATEST)
    monkeypatch.setattr(
        flow,
        "_read_target_flow_codes",
        lambda *_args: (target_codes, set()),
    )
    monkeypatch.setattr(
        flow,
        "_read_existing_flow_partition",
        lambda *_args: _flow_frame("600000"),
    )
    monkeypatch.setattr(
        flow,
        "fetch_batch",
        lambda *_args, **_kwargs: pytest.fail("historical target called live source"),
    )

    def fetch_missing(codes, *, trade_date):
        observed["fallback"] = (set(codes), trade_date)
        return _flow_frame("920001", day=trade_date, source="push2his")

    def write_delta(engine, frame, *, trade_date, expected_codes, optional_codes):
        observed["write"] = (
            engine,
            frame.copy(),
            trade_date,
            set(expected_codes),
        )
        return _flow_frame(
            "600000",
            "920001",
            day=trade_date,
        ).assign(
            data_source=["east_push2delay", "push2his"]
        ), 1

    monkeypatch.setattr(flow, "_fetch_missing_flow_rows", fetch_missing)
    monkeypatch.setattr(flow, "_upsert_flow_partition_delta_exact", write_delta)
    monkeypatch.setattr(
        flow,
        "_replace_table_rows_flow_partition_exact",
        lambda *_args, **_kwargs: pytest.fail("historical gap replaced partition"),
    )
    engine = object()

    result = flow.refresh_flow(
        engine,
        trade_date=TARGET,
        require_source_date=True,
        reuse_verified_existing=True,
        execution_evidence=evidence,
    )

    assert type(result) is int
    assert result == 2
    assert observed["fallback"] == ({"920001"}, TARGET)
    assert observed["write"][0] is isolated_flow_engine
    assert observed["write"][1]["stock_code"].tolist() == ["920001"]
    assert observed["write"][2:] == (TARGET, target_codes)
    assert evidence["mode"] == flow.CAPITAL_FLOW_EXECUTION_HISTORICAL_REPAIR
    assert evidence["live_source_called"] is False
    assert evidence["historical_fallback_called"] is True
    assert evidence["missing_before_count"] == evidence["rows_written"] == 1
    assert evidence["partition_replaced"] is False
    assert evidence["source_counts"] == {
        "east_push2delay": 1,
        "push2his": 1,
    }


def test_historical_invalid_row_is_repaired_without_refetching_verified_row(
    monkeypatch,
):
    target_codes = {"600000", "920001"}
    existing = _flow_frame("600000", "920001")
    existing.loc[existing["stock_code"] == "920001", "main_net_inflow"] = float("nan")
    evidence = {}
    observed = {}
    monkeypatch.setattr(flow, "_require_open_trade_date", lambda *_args: None)
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_args: LATEST)
    monkeypatch.setattr(
        flow,
        "_read_target_flow_codes",
        lambda *_args: (target_codes, set()),
    )
    monkeypatch.setattr(
        flow,
        "_read_existing_flow_partition",
        lambda *_args: existing.copy(),
    )
    monkeypatch.setattr(
        flow,
        "fetch_batch",
        lambda *_args, **_kwargs: pytest.fail("historical target called live source"),
    )

    def fetch_missing(codes, *, trade_date):
        observed["fallback"] = (set(codes), trade_date)
        return _flow_frame("920001", day=trade_date, source="push2his")

    def write_delta(engine, frame, *, trade_date, expected_codes, optional_codes):
        observed["write_codes"] = set(frame["stock_code"])
        good = existing[existing["stock_code"] == "600000"].copy()
        repaired = pd.concat([good, frame], ignore_index=True)
        return repaired, 1

    monkeypatch.setattr(flow, "_fetch_missing_flow_rows", fetch_missing)
    monkeypatch.setattr(flow, "_upsert_flow_partition_delta_exact", write_delta)
    monkeypatch.setattr(
        flow,
        "_replace_table_rows_flow_partition_exact",
        lambda *_args, **_kwargs: pytest.fail("historical repair replaced partition"),
    )

    assert flow.refresh_flow(
        object(),
        trade_date=TARGET,
        require_source_date=True,
        reuse_verified_existing=True,
        execution_evidence=evidence,
    ) == 2

    assert observed["fallback"] == ({"920001"}, TARGET)
    assert observed["write_codes"] == {"920001"}
    assert evidence["existing_row_count"] == 1
    assert evidence["missing_before_count"] == 1
    assert evidence["repair"]["row_count"] == 1
    assert evidence["repair"]["source_counts"] == {"push2his": 1}
    assert evidence["repair"]["captured_at"] == evidence["captured_at"]
    assert len(evidence["repair"]["row_sha256"]) == 64
    assert len(evidence["verified_existing_sha256"]) == 64


def test_historical_invalid_row_targeted_upsert_preserves_verified_row(
    monkeypatch,
):
    good = _flow_frame("600000").iloc[0].to_dict()
    good.update({
        "main_net_inflow": 601,
        "max_net_inflow": 602,
        "lg_net_inflow": 603,
        "mid_net_inflow": 604,
        "sm_net_inflow": 605,
    })
    bad = _flow_frame("920001").iloc[0].to_dict()
    bad["data_source"] = "unverified_legacy"
    store = {row["stock_code"]: dict(row) for row in (good, bad)}

    class Result:
        def __init__(self, rows=()):
            self.rows = [dict(row) for row in rows]

        def mappings(self):
            return self

        def all(self):
            return [dict(row) for row in self.rows]

    class Connection:
        def __init__(self):
            self.written_codes = []
            self.statements = []

        def in_transaction(self):
            return False

        def commit(self):
            pytest.fail("clean test connection should not need a pre-commit")

        def begin(self):
            return nullcontext()

        def execute(self, statement, params=None):
            sql = str(statement)
            self.statements.append(sql)
            if sql.lstrip().upper().startswith("SELECT"):
                return Result(store.values())
            assert "ON DUPLICATE KEY UPDATE" in sql
            for row in params:
                code = row["stock_code"]
                self.written_codes.append(code)
                store[code] = {
                    key: row[key]
                    for key in (
                        "stock_code",
                        "trade_date",
                        *flow.CAPITAL_FLOW_FIELDS,
                        "data_source",
                    )
                }
                store[code]["etl_sync_at"] = row["etl_sync_at"]
            return Result()

    connection = Connection()
    monkeypatch.setattr(
        flow,
        "mysql_named_lock",
        lambda *_args, **_kwargs: nullcontext(connection),
    )
    original_good = dict(store["600000"])
    replacement = _flow_frame("920001", source="push2his")

    stored, written = flow._upsert_flow_partition_delta_exact(
        object(),
        replacement,
        trade_date=TARGET,
        expected_codes={"600000", "920001"},
    )

    assert written == 1
    assert connection.written_codes == ["920001"]
    assert store["600000"] == original_good
    assert store["920001"]["data_source"] == "push2his"
    assert isinstance(store["920001"]["etl_sync_at"], datetime)
    assert set(stored["stock_code"]) == {"600000", "920001"}


def test_historical_invalid_row_fallback_failure_is_data_blocked(monkeypatch):
    target_codes = {"600000", "920001"}
    existing = _flow_frame("600000", "920001")
    existing.loc[existing["stock_code"] == "920001", "data_source"] = "unknown"
    writer = MagicMock()
    monkeypatch.setattr(flow, "_require_open_trade_date", lambda *_args: None)
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_args: LATEST)
    monkeypatch.setattr(
        flow,
        "_read_target_flow_codes",
        lambda *_args: (target_codes, set()),
    )
    monkeypatch.setattr(
        flow,
        "_read_existing_flow_partition",
        lambda *_args: existing.copy(),
    )
    monkeypatch.setattr(
        flow,
        "_fetch_missing_flow_rows",
        lambda codes, **_kwargs: pd.DataFrame(),
    )
    monkeypatch.setattr(flow, "_upsert_flow_partition_delta_exact", writer)

    with pytest.raises(RuntimeError, match="DATA_BLOCKED:.*fallback"):
        flow.refresh_flow(
            object(),
            trade_date=TARGET,
            require_source_date=True,
            reuse_verified_existing=True,
        )
    writer.assert_not_called()


def test_historical_fallback_provider_exception_names_exact_blocked_identity(
    monkeypatch,
):
    def fail_provider(stock_code, trade_date):
        raise OSError(f"provider unavailable for {stock_code} on {trade_date}")

    monkeypatch.setattr(flow, "_fetch_exact_eastmoney_flow_row", fail_provider)

    with pytest.raises(
        RuntimeError,
        match=(
            "DATA_BLOCKED: exact historical capital-flow fallback failed: "
            f"stock_code=920001 trade_date={TARGET} error_type=OSError"
        ),
    ):
        flow._fetch_missing_flow_rows({"920001"}, trade_date=TARGET)


@pytest.mark.parametrize("batch_unavailable", [False, True])
def test_current_target_still_live_refreshes_when_reuse_flag_is_forced(monkeypatch, isolated_flow_engine, batch_unavailable):
    target_codes = {"600000", "920001"}
    evidence = {}
    published = []
    monkeypatch.setattr(flow, "_require_open_trade_date", lambda *_args: None)
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_args: LATEST)
    monkeypatch.setattr(flow, "_capital_flow_target_kind", lambda *_args: "current")
    monkeypatch.setattr(
        flow,
        "_read_target_flow_codes",
        lambda *_args: (target_codes, set()),
    )
    monkeypatch.setattr(
        flow,
        "_read_existing_flow_partition",
        lambda *_args, **_kwargs: pytest.fail("current target reused persisted rows"),
    )
    monkeypatch.setattr(
        flow,
        "fetch_batch",
        lambda *_args, **_kwargs: [] if batch_unavailable else [
            _item(LATEST, "600000"),
            _item(LATEST, "920001"),
        ],
    )
    monkeypatch.setattr(
        flow,
        "_fetch_missing_flow_rows",
        lambda codes, **_kwargs: (
            _flow_frame(*sorted(codes), day=LATEST, source="sina_l1")
            if batch_unavailable and codes == target_codes
            else pd.DataFrame()
            if not codes
            else pytest.fail(f"unexpected current fallback: {codes}")
        ),
    )
    monkeypatch.setattr(
        flow,
        "_upsert_flow_partition_delta_exact",
        lambda *_args, **_kwargs: pytest.fail("current target used gap writer"),
    )
    monkeypatch.setattr(
        flow,
        "_replace_table_rows_flow_partition_exact",
        lambda engine, frame, **kwargs: published.append(
            (engine, frame.copy(), kwargs)
        ) or len(frame),
    )
    engine = object()

    assert flow.refresh_flow(
        engine,
        trade_date=LATEST,
        require_source_date=True,
        reuse_verified_existing=True,
        execution_evidence=evidence,
    ) == 2

    assert published[0][0] is isolated_flow_engine
    assert set(published[0][1]["stock_code"]) == target_codes
    assert evidence["mode"] == flow.CAPITAL_FLOW_EXECUTION_CURRENT_LIVE
    assert evidence["target_kind"] == "current"
    assert evidence["live_source_called"] is True
    assert evidence["partition_replaced"] is True
    assert evidence["rows_written"] == 2
    assert evidence["live_primary_row_count"] == (0 if batch_unavailable else 2)
    assert evidence["fallback_returned_count"] == (2 if batch_unavailable else 0)
    if batch_unavailable:
        assert set(published[0][1]["data_source"]) == {"sina_l1"}


def test_market_wide_intraday_snapshot_neither_publishes_nor_fans_out(monkeypatch):
    codes = {str(600000 + index) for index in range(flow.BATCH_PAGE_SIZE + 1)}
    items = [dict(_item(LATEST, code), f124=_timestamp(LATEST, 10) + 600) for code in codes]
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_a: LATEST)
    monkeypatch.setattr(flow, "_read_target_flow_codes", lambda *_a: (codes, set()))
    monkeypatch.setattr(flow, "fetch_batch", lambda *_a, **_k: items)
    for name in ("_fetch_missing_flow_rows", "_replace_table_rows_flow_partition_exact"):
        monkeypatch.setattr(flow, name, lambda *_a, **_k: pytest.fail("stale batch used"))
    with pytest.raises(RuntimeError, match=f"close evidence missing.*missing_count={len(codes)}"):
        flow.refresh_flow(object(), trade_date=LATEST)


@pytest.mark.parametrize("first_at", [None, "10:10:00", "15:15:00"])
def test_current_receipt_rejects_missing_intraday_or_inverted_source_range(first_at):
    receipt = _current_receipt()
    receipt["execution"]["live_primary_first_at"] = first_at and f"{LATEST}T{first_at}+08:00"
    assert scheduler_validation._capital_flow_execution_payload(receipt) is None


@pytest.mark.parametrize("last_at", ["15:21:01+08:00", "15:12:00+00:00", "15:12:00"])
def test_current_receipt_rejects_future_or_ambiguous_source_clock(last_at):
    receipt = _current_receipt()
    receipt["execution"]["live_primary_last_at"] = f"{LATEST}T{last_at}"
    assert scheduler_validation._capital_flow_execution_payload(receipt) is None


def test_exact_source_date_guard_runs_before_any_capital_flow_write(monkeypatch):
    replace = MagicMock()
    monkeypatch.setattr(flow, "_replace_table_rows_flow_partition_exact", replace)
    monkeypatch.setattr(flow, "_require_open_trade_date", lambda *_args: None)
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_args: TARGET)
    monkeypatch.setattr(flow, "_capital_flow_target_kind", lambda *_args: "current")
    monkeypatch.setattr(flow, "_latest_stock_universe_count", lambda _engine: 1)
    monkeypatch.setattr(
        flow,
        "_read_target_flow_codes",
        lambda *_args: ({"600000"}, set()),
    )
    monkeypatch.setattr(
        flow,
        "fetch_batch",
        lambda *_args, **_kwargs: [_item("2026-08-27")],
    )

    with pytest.raises(RuntimeError, match="newer than target"):
        flow.refresh_flow(
            object(),
            trade_date=TARGET,
            min_coverage=0.7,
            require_source_date=True,
        )
    replace.assert_not_called()


def test_exact_source_date_guard_drops_old_rows_and_publishes_only_target(
    monkeypatch,
):
    published = []

    def replace(engine, frame, *, trade_date, expected_codes):
        published.append((engine, frame.copy(), trade_date, expected_codes))
        return len(frame)

    monkeypatch.setattr(flow, "_replace_table_rows_flow_partition_exact", replace)
    monkeypatch.setattr(flow, "_require_open_trade_date", lambda *_args: None)
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_args: TARGET)
    monkeypatch.setattr(flow, "_capital_flow_target_kind", lambda *_args: "current")
    monkeypatch.setattr(
        flow,
        "_read_target_flow_codes",
        lambda _engine, _day: ({"600000"}, set()),
    )
    monkeypatch.setattr(
        flow,
        "fetch_batch",
        lambda *_args, **_kwargs: [
            _item("2026-08-25", "000001"),
            _item(TARGET),
        ],
    )

    assert flow.refresh_flow(
        object(),
        trade_date=TARGET,
        min_coverage=0.7,
        require_source_date=True,
    ) == 1
    frame = published[0][1]
    assert frame["stock_code"].tolist() == ["600000"]
    assert frame["trade_date"].tolist() == [TARGET]
    assert frame["data_source"].tolist() == ["east_push2delay"]
    assert published[0][2:] == (TARGET, {"600000"})


def test_exact_flow_includes_new_bse_selector_and_keeps_real_provider_sources(
    monkeypatch,
):
    assert "m:0+t:81+s:2048" in flow.CAPITAL_FLOW_MARKETS
    captured = []
    monkeypatch.setattr(flow, "_require_open_trade_date", lambda *_args: None)
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_args: TARGET)
    monkeypatch.setattr(flow, "_capital_flow_target_kind", lambda *_args: "current")
    monkeypatch.setattr(
        flow,
        "fetch_batch",
        lambda fs, fields, **kwargs: (
            captured.append((fs, fields, kwargs))
            or [_item(TARGET, "600000")]
        ),
    )
    monkeypatch.setattr(
        flow,
        "_read_target_flow_codes",
        lambda *_args: ({"600000", "920001"}, set()),
    )
    monkeypatch.setattr(
        flow,
        "_fetch_missing_flow_rows",
        lambda codes, *, trade_date: pd.DataFrame(
            [
                {
                    "stock_code": "920001",
                    "trade_date": trade_date,
                    "main_net_inflow": 1,
                    "max_net_inflow": 2,
                    "lg_net_inflow": 3,
                    "mid_net_inflow": 4,
                    "sm_net_inflow": 5,
                    "data_source": "push2his",
                }
            ]
        )
        if codes == {"920001"}
        else pytest.fail(f"unexpected fallback codes: {codes}"),
    )
    published = []
    monkeypatch.setattr(
        flow,
        "_replace_table_rows_flow_partition_exact",
        lambda engine, frame, **kwargs: published.append(frame.copy()) or len(frame),
    )

    assert flow.refresh_flow(
        object(),
        trade_date=TARGET,
        require_source_date=True,
    ) == 2
    assert captured[0][2] == {"fid": "f12", "po": "0"}
    frame = published[0].set_index("stock_code")
    assert frame.loc["600000", "data_source"] == "east_push2delay"
    assert frame.loc["920001", "data_source"] == "push2his"


def test_unresolved_target_code_blocks_before_any_flow_publication(monkeypatch):
    monkeypatch.setattr(flow, "_require_open_trade_date", lambda *_args: None)
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda *_args: TARGET)
    monkeypatch.setattr(flow, "_capital_flow_target_kind", lambda *_args: "current")
    monkeypatch.setattr(flow, "fetch_batch", lambda *_args, **_kwargs: [_item(TARGET)])
    monkeypatch.setattr(
        flow,
        "_read_target_flow_codes",
        lambda *_args: ({"600000", "920001"}, set()),
    )
    monkeypatch.setattr(
        flow,
        "_fetch_missing_flow_rows",
        lambda *_args, **_kwargs: pd.DataFrame(),
    )
    publish = MagicMock()
    monkeypatch.setattr(
        flow,
        "_replace_table_rows_flow_partition_exact",
        publish,
    )

    with pytest.raises(RuntimeError, match="missing_count=1"):
        flow.refresh_flow(
            object(),
            trade_date=TARGET,
            require_source_date=True,
        )
    publish.assert_not_called()


def test_fallback_row_rejects_unproven_ths_date_and_missing_components():
    base = {
        "stock_code": "920001",
        "trade_date": TARGET,
        "main_net_inflow": 1,
        "max_net_inflow": 2,
        "lg_net_inflow": 3,
        "mid_net_inflow": 4,
        "sm_net_inflow": 5,
        "data_source": "push2his",
    }
    assert flow._validated_fallback_row(
        pd.DataFrame([base]),
        stock_code="920001",
        trade_date=TARGET,
    )["data_source"] == "push2his"
    assert flow._validated_fallback_row(
        pd.DataFrame([{**base, "data_source": "baidu"}]),
        stock_code="920001",
        trade_date=TARGET,
    ) is None
    assert flow._validated_fallback_row(
        pd.DataFrame([{**base, "data_source": "ths"}]),
        stock_code="920001",
        trade_date=TARGET,
    ) is None
    assert flow._validated_fallback_row(
        pd.DataFrame([{**base, "trade_date": "2026-08-25"}]),
        stock_code="920001",
        trade_date=TARGET,
    ) is None
    assert flow._validated_fallback_row(
        pd.DataFrame([{**base, "max_net_inflow": "--"}]),
        stock_code="920001",
        trade_date=TARGET,
    ) is None


def test_missing_code_fallback_uses_only_strict_source_identity_parser(
    monkeypatch,
):
    calls = []

    def fetch_one(code, trade_date):
        calls.append((code, trade_date))
        return {
            "stock_code": code,
            "trade_date": trade_date,
            "main_net_inflow": 1,
            "max_net_inflow": 2,
            "lg_net_inflow": 3,
            "mid_net_inflow": 4,
            "sm_net_inflow": 5,
            "data_source": "push2his",
        }

    monkeypatch.setattr(flow, "_fetch_exact_eastmoney_flow_row", fetch_one)
    result = flow._fetch_missing_flow_rows(
        {"430001", "830001", "920001"},
        trade_date=TARGET,
    )

    assert set(calls) == {
        ("430001", TARGET),
        ("830001", TARGET),
        ("920001", TARGET),
    }
    assert set(result["stock_code"]) == {"430001", "830001", "920001"}
    assert set(result["trade_date"]) == {TARGET}
    assert set(result["data_source"]) == {"push2his"}


class _FlowResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class _FlowClient:
    def __init__(self, payload):
        self.payload = payload
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return _FlowResponse(self.payload)


def test_dated_flow_uses_second_source_after_transport_failure():
    client = MagicMock()
    client.get.side_effect = [
        flow.requests.ConnectionError("source unreachable"),
        _FlowResponse(_push2his_payload()),
    ]
    row = flow._fetch_exact_eastmoney_flow_row("920001", TARGET, client=client)
    assert row["stock_code"] == "920001"
    assert row["trade_date"] == TARGET
    assert row["data_source"] == "push2his"
    assert [call.args[0] for call in client.get.call_args_list] == [
        endpoint for _, endpoint in flow.CAPITAL_FLOW_DATED_ENDPOINTS
    ]


def test_dated_flow_never_accepts_latest_row_for_an_older_target():
    client = _FlowClient(_push2his_payload(line=f"{LATEST},1,2,3,4,5"))
    assert flow._fetch_exact_eastmoney_flow_row("920001", TARGET, client=client) is None
    assert len(client.calls) == 2


def test_dated_flow_identity_error_cannot_trigger_source_failover():
    client = _FlowClient(_push2his_payload(code="920002"))
    with pytest.raises(RuntimeError, match="response identity differs"):
        flow._fetch_exact_eastmoney_flow_row("920001", TARGET, client=client)
    assert len(client.calls) == 1


def _push2his_payload(
    *,
    code: str = "920001",
    market: int = 0,
    line: str = f"{TARGET},1,2,3,4,5,6,7,8,9,10",
):
    return {
        "rc": 0,
        "data": {
            "code": code,
            "market": market,
            "klines": [line],
        },
    }


def test_strict_push2his_fallback_binds_source_code_market_date_and_fields():
    client = _FlowClient(_push2his_payload())

    row = flow._fetch_exact_eastmoney_flow_row(
        "920001", TARGET, client=client
    )

    assert row == {
        "stock_code": "920001",
        "trade_date": TARGET,
        "main_net_inflow": 1.0,
        "sm_net_inflow": 2.0,
        "mid_net_inflow": 3.0,
        "lg_net_inflow": 4.0,
        "max_net_inflow": 5.0,
        "data_source": "east_push2delay",
    }
    assert client.calls[0][1]["params"]["secid"] == "0.920001"


@pytest.mark.parametrize(
    "payload",
    (
        _push2his_payload(code="920002"),
        _push2his_payload(market=1),
    ),
)
def test_strict_push2his_fallback_rejects_request_identity_backfill(payload):
    with pytest.raises(RuntimeError, match="response identity differs"):
        flow._fetch_exact_eastmoney_flow_row(
            "920001", TARGET, client=_FlowClient(payload)
        )


@pytest.mark.parametrize(
    "line",
    (
        f"{TARGET},1,--,3,4,5,6,7,8,9,10",
        f"{TARGET},1,2,3,4",
        f"{TARGET},1,2,NaN,4,5,6,7,8,9,10",
    ),
)
def test_strict_push2his_fallback_never_coerces_missing_components_to_zero(line):
    with pytest.raises((RuntimeError, ValueError)):
        flow._fetch_exact_eastmoney_flow_row(
            "920001",
            TARGET,
            client=_FlowClient(_push2his_payload(line=line)),
        )


@pytest.mark.parametrize("source", ["east_push2delay", "push2his", "push2hist"])
def test_capital_flow_machine_receipt_and_release_target_are_strict(monkeypatch, source):
    freshness_modes = []
    receipt = _receipt(TARGET, generated_at="2026-08-27T03:06:00")
    receipt.pop("receipt_id")
    receipt["source_counts"] = {source: 5000}
    receipt["execution"]["source_counts"] = receipt["source_counts"]
    output = json.dumps(
        flow._signed_receipt(receipt),
        sort_keys=True,
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_validate_requirement",
        lambda _engine, requirement, **_kwargs: (
            freshness_modes.append(requirement.require_fresh)
            or (True, "target table verified")
        ),
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_validate_daily_universe_coverage",
        lambda *_args, **_kwargs: (True, "full universe verified"),
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_validate_capital_flow_persisted_receipt",
        lambda *_args, **_kwargs: (True, "partition hash verified"),
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_resolve_target_date",
        lambda *_args, **_kwargs: datetime.fromisoformat(LATEST).date(),
    )
    task = {
        "task_type": "capital_flow_batch_fast",
        "_trigger_source": "release_catchup",
        "_release_target_date": TARGET,
        "_scheduler_expected_build_sha": BUILD_SHA,
    }

    assert scheduler_validation.scheduler_output_status(
        task,
        output,
        return_code=0,
    ) == "success"
    validated = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=object(),
        output=output,
        started_at=datetime(2026, 8, 27, 3, 5),
        now=datetime(2026, 8, 27, 3, 7),
    )
    assert validated.checked and validated.ok
    assert freshness_modes == [False]

    scheduled = {
        "task_type": "capital_flow_batch_fast",
        "_trigger_source": "scheduled",
        "_scheduler_target_available": True,
        "_scheduler_historical_recovery": True,
        "_scheduler_target_trade_date": TARGET,
        "_scheduler_expected_build_sha": BUILD_SHA,
    }
    validation_args = {
        "engine": object(),
        "output": output,
        "started_at": datetime(2026, 8, 27, 3, 5),
        "now": datetime(2026, 8, 27, 3, 7),
    }
    assert scheduler_validation.validate_scheduler_task_result(scheduled, **validation_args).ok
    for denied in (
        {**scheduled, "_trigger_source": "manual"},
        {**scheduled, "_scheduler_target_available": False},
        {**scheduled, "_scheduler_target_trade_date": "2026-08-25"},
    ):
        assert not scheduler_validation.validate_scheduler_task_result(denied, **validation_args).ok

    mismatch = scheduler_validation.validate_scheduler_task_result(
        {**task, "_release_target_date": "2026-08-27"},
        engine=object(),
        output=output,
        started_at=datetime(2026, 8, 27, 18, 0),
        now=datetime(2026, 8, 27, 18, 1),
    )
    assert mismatch.checked and not mismatch.ok
    assert "receipt date differs" in mismatch.message

    tampered = json.loads(output)
    tampered["trade_date"] = "2026-08-27"
    assert scheduler_validation.scheduler_output_status(
        task,
        json.dumps(tampered),
        return_code=0,
    ) == "failed"

    unknown = json.loads(output)
    unknown.pop("receipt_id")
    unknown["source_counts"] = {"unknown_provider": 5000}
    unknown["execution"]["source_counts"] = unknown["source_counts"]
    assert scheduler_validation.scheduler_output_status(
        task, json.dumps(flow._signed_receipt(unknown)), return_code=0,
    ) == "failed"


def test_direct_qmt_machine_receipt_is_accepted_without_weakening_legacy_receipts():
    task = {
        "task_type": "capital_flow_batch_fast",
        "_scheduler_expected_build_sha": BUILD_SHA,
    }
    receipt = _direct_receipt(LATEST, verified_at=f"{LATEST}T15:45:10")

    assert scheduler_validation.scheduler_output_status(
        task,
        json.dumps(receipt),
        return_code=0,
    ) == "success"
    tampered = dict(receipt)
    tampered["provider"] = "eastmoney"
    assert scheduler_validation.scheduler_output_status(
        task,
        json.dumps(tampered),
        return_code=0,
    ) == "failed"
    assert scheduler_validation.scheduler_output_status(
        task,
        json.dumps(_receipt()),
        return_code=0,
    ) == "success"


def test_current_direct_qmt_receipt_replays_exact_partition_read_only(monkeypatch):
    freshness_modes = []
    output = json.dumps(
        _direct_receipt(LATEST, verified_at=f"{LATEST}T15:45:10"),
        sort_keys=True,
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_validate_requirement",
        lambda _engine, requirement, **_kwargs: (
            freshness_modes.append(requirement.require_fresh)
            or (True, "target table verified")
        ),
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_validate_daily_universe_coverage",
        lambda *_args, **_kwargs: (True, "full universe verified"),
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_validate_capital_flow_persisted_receipt",
        lambda *_args, **_kwargs: (True, "direct QMT partition hash verified"),
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_resolve_target_date",
        lambda *_args, **_kwargs: datetime.fromisoformat(LATEST).date(),
    )
    task = {
        "task_type": "capital_flow_batch_fast",
        "_scheduler_expected_build_sha": BUILD_SHA,
    }

    result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=object(),
        output=output,
        started_at=datetime.fromisoformat(f"{LATEST}T15:45:00"),
        now=datetime.fromisoformat(f"{LATEST}T15:46:00"),
    )

    assert result.checked and result.ok
    assert freshness_modes == [False]
    assert "direct_qmt_persisted_read_only" in result.message


def test_current_flow_receipt_keeps_db_freshness_and_requires_live_mode(monkeypatch):
    freshness_modes = []
    output = json.dumps(
        _current_receipt(generated_at=f"{LATEST}T15:21:00"),
        sort_keys=True,
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_validate_requirement",
        lambda _engine, requirement, **_kwargs: (
            freshness_modes.append(requirement.require_fresh)
            or (True, "target table verified")
        ),
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_validate_daily_universe_coverage",
        lambda *_args, **_kwargs: (True, "full universe verified"),
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_validate_capital_flow_persisted_receipt",
        lambda *_args, **_kwargs: (True, "partition hash verified"),
    )
    monkeypatch.setattr(
        scheduler_validation,
        "_resolve_target_date",
        lambda *_args, **_kwargs: datetime.fromisoformat(LATEST).date(),
    )
    task = {
        "task_type": "capital_flow_batch_fast",
        "_scheduler_expected_build_sha": BUILD_SHA,
    }

    result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=object(),
        output=output,
        started_at=datetime.fromisoformat(f"{LATEST}T15:20:00"),
        now=datetime.fromisoformat(f"{LATEST}T15:22:00"),
    )

    assert result.checked and result.ok
    assert freshness_modes == [True]

    disguised = _receipt(LATEST, generated_at=f"{LATEST}T15:21:00")
    disguised_result = scheduler_validation.validate_scheduler_task_result(
        task,
        engine=object(),
        output=json.dumps(disguised),
        started_at=datetime.fromisoformat(f"{LATEST}T15:20:00"),
        now=datetime.fromisoformat(f"{LATEST}T15:22:00"),
    )
    assert disguised_result.checked and not disguised_result.ok
    assert "latest target requires current live refresh" in disguised_result.message


def test_flow_receipt_rejects_build_and_execution_counter_contradictions():
    task = {
        "task_type": "capital_flow_batch_fast",
        "_scheduler_expected_build_sha": BUILD_SHA,
    }
    wrong_build = _receipt()
    wrong_build.pop("receipt_id")
    wrong_build["build_sha"] = "d" * 40
    wrong_build = flow._signed_receipt(wrong_build)
    assert scheduler_validation.scheduler_output_status(
        task,
        json.dumps(wrong_build),
        return_code=0,
    ) == "failed"

    contradictory = _receipt()
    contradictory.pop("receipt_id")
    contradictory["execution"]["network_accessed"] = True
    contradictory = flow._signed_receipt(contradictory)
    assert scheduler_validation.scheduler_output_status(
        task,
        json.dumps(contradictory),
        return_code=0,
    ) == "failed"


def test_flow_only_cli_emits_signed_target_bound_receipt(monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(flow, "create_batch_engine", lambda: object())
    monkeypatch.setattr(flow, "_latest_open_trade_date", lambda _engine: TARGET)
    monkeypatch.setenv("PROBIGA_SCHEDULER_BUILD_SHA", BUILD_SHA)

    def fake_refresh(*_args, **kwargs):
        evidence = kwargs["execution_evidence"]
        evidence.update({
            "mode": flow.CAPITAL_FLOW_EXECUTION_CURRENT_LIVE,
            "target_kind": "current",
            "captured_at": f"{TARGET}T15:21:00",
            "reuse_verified_existing": False,
            "existing_row_count": 0,
            "missing_before_count": 5000,
            "rows_written": 5000,
            "live_source_called": True,
            "historical_fallback_called": False,
            "network_accessed": True,
            "target_code_count": 5000,
            "live_primary_row_count": 5000,
            "live_primary_first_at": f"{TARGET}T15:00:00+08:00",
            "live_primary_last_at": f"{TARGET}T15:10:00+08:00",
            "fallback_requested_count": 0,
            "fallback_returned_count": 0,
            "partition_replaced": True,
            "partition_verified": True,
            "partition_sha256": "b" * 64,
            "source_counts": {"east_push2delay": 5000},
        })
        calls.append({key: value for key, value in kwargs.items() if key != "execution_evidence"})
        return 5000

    monkeypatch.setattr(
        flow,
        "refresh_flow",
        fake_refresh,
    )
    monkeypatch.setattr(
        flow.sys,
        "argv",
        ["crawl_realtime_batch.py", "--only", "flow", "--json"],
    )

    assert flow.main() == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["schema"] == flow.CAPITAL_FLOW_RESULT_SCHEMA
    assert payload["trade_date"] == payload["source_trade_date"] == TARGET
    assert payload["source_timestamp_required"] is True
    assert payload["build_sha"] == BUILD_SHA
    assert payload["execution_mode"] == flow.CAPITAL_FLOW_EXECUTION_CURRENT_LIVE
    assert payload["captured_at"] == payload["execution"]["captured_at"]
    assert payload["partition_sha256"] == payload["execution"]["partition_sha256"]
    assert payload["source_counts"] == {"east_push2delay": 5000}
    assert scheduler_validation.scheduler_output_status(
        {
            "task_type": "capital_flow_batch_fast",
            "_scheduler_expected_build_sha": BUILD_SHA,
        },
        json.dumps(payload),
        return_code=0,
    ) == "success"
    assert calls == [
        {
            "trade_date": TARGET,
            "min_coverage": 0.0,
            "require_source_date": True,
            "reuse_verified_existing": False,
        }
    ]
