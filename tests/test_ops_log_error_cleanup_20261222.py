"""Regression tests for 2026-12-22 daily-ops-log high-frequency error fixes."""
from __future__ import annotations

from datetime import date, datetime, timedelta
import json
from types import MappingProxyType
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from biz.intraday_alert import research as intraday_research
from biz.stock_market import sync_stock_market
from integrations.bigqmt.spool import BigQmtResourceBlocked
from server.api import scheduler_runtime
from server.common import battle_chain_delivery, pit_facts
from server.trading_v2 import public_quote_failover
from tools import data_quality_check, sync_eastmoney_alist_exact, sync_etf_bigqmt_daily, sync_qmt_realtime

SHANGHAI = ZoneInfo("Asia/Shanghai")


def test_task140_deterministic_intraday_research_works_without_deepseek(monkeypatch):
    """Item 1: Task 140 uses deterministic rules and never calls DeepSeek API."""
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    from biz.review import market_decision
    monkeypatch.setattr(
        market_decision,
        "_call_deepseek",
        lambda *a, **k: pytest.fail("DeepSeek must not be called in Task 140"),
    )
    digest = {"review_date": "2026-12-22", "data_cutoff_at": "2026-12-22T14:30:00+08:00"}
    context = {
        "cutoff_at": "2026-12-22T14:30:00+08:00",
        "intraday_observation": {
            "market": {
                "up_coverage": 0.25,
                "return_median_pct": -1.35,
                "sample_count": 5500,
                "indices": [{"code": "000300", "name": "沪深300", "change_pct": -0.82}],
            },
            "sectors": [{"name": "半导体", "change_pct": 2.4}],
            "key_stocks": [{"stock_code": "300502", "short_name": "新易盛", "change_pct": 5.1}],
        },
        "intraday_events": [
            {"event_key": "MARKET:WEAK", "direction": "DOWN", "transition_name": "ENHANCED"}
        ],
    }
    res = intraday_research.generate_deterministic_intraday_research(
        digest, next_trade_date="2026-12-22", context=context,
        now=datetime(2026, 12, 22, 14, 30, tzinfo=SHANGHAI),
    )
    assert res["schema_version"] == intraday_research.DETERMINISTIC_RESEARCH_SCHEMA
    assert res["status"] == "COMPLETE"
    assert "红盘率 25.0%" in res["content"]
    assert "MARKET:WEAK" in res["content"]
    intraday_research.verify_intraday_research(res)
    assert intraday_research._verified_research_units(res) == 1
    assert battle_chain_delivery._optional_deepseek_playbook_note(
        trade_date="2026-12-22", metrics={}, facts={}, scenarios=[]
    ) == ""


def test_task134_subset_signed_live_event_selection_subsets_bindings():
    """Item 2a: subset_historical_event_read subsets _SignedLiveEventSelection.bindings."""
    now = datetime(2026, 12, 22, 18, 5, 0)
    sel = pit_facts._SignedLiveEventSelection(
        engine=object(),
        decision_at=now,
        window_start=date(2026, 12, 2),
        window_end=date(2026, 12, 22),
        batch=MappingProxyType({"source": pit_facts.CNINFO_EVENT_SOURCE}),
        members=MappingProxyType({
            "000001": (MappingProxyType({}), True),
            "000002": (MappingProxyType({}), True),
        }),
        completion_at=now,
        bindings=MappingProxyType({
            "000001": (),
            "000002": (),
        }),
    )
    read = pit_facts.HistoricalEventRead(selection=sel, fact_cutoff_at=now)
    sub = pit_facts.subset_historical_event_read(read, ["000001"])
    assert set(sub.selection.members) == {"000001"}
    assert set(sub.selection.bindings) == {"000001"}


def test_task4_5_6_and_118_release_catchup_skips_closed_windows(monkeypatch):
    """Items 3 & 7: release_catchup skips Tasks 4/5/6 before ready time and Task 118 for D-1."""
    monkeypatch.setattr(scheduler_runtime, "_release_catchup_disabled_for_deferred_database", lambda: False)
    monkeypatch.setattr(scheduler_runtime, "_scheduler_build_commit_sha", lambda: "a" * 40)
    monkeypatch.setattr(scheduler_runtime, "_release_history_evidence_valid", lambda row, sha: False)

    for task_type in ("hot_concept", "hot_rank_ths", "hot_pop_east"):
        row = {
            "task_type": task_type,
            "_release_history_available": True,
            "_release_catchup_authorized": True,
            "_release_expected_target_required": False,
            "_release_current_snapshot_window_open": False,
        }
        assert scheduler_runtime._release_build_catchup_allowed(
            row, now=datetime(2026, 12, 22, 16, 42, tzinfo=SHANGHAI)
        ) is False
        row["_release_current_snapshot_window_open"] = True
        assert scheduler_runtime._release_build_catchup_allowed(
            row, now=datetime(2026, 12, 22, 17, 15, tzinfo=SHANGHAI)
        ) is True

    row118 = {
        "task_type": "eastmoney_concept_current",
        "_release_history_available": True,
        "_release_catchup_authorized": True,
        "_release_expected_target_required": True,
        "_release_expected_target_available": True,
        "_release_expected_target_date": "2026-12-21",
    }
    assert scheduler_runtime._release_build_catchup_allowed(
        row118, now=datetime(2026, 12, 22, 17, 48, tzinfo=SHANGHAI)
    ) is False
    row118["_release_expected_target_date"] = "2026-12-22"
    assert scheduler_runtime._release_build_catchup_allowed(
        row118, now=datetime(2026, 12, 22, 18, 5, tzinfo=SHANGHAI)
    ) is True


def test_task52_qmt_realtime_tight_window_skips_lunch_and_postclose():
    """Item 5a: Task 52 excludes 12:55-12:59 lunch break and 15:02-15:05 post-close."""
    with patch("tools.crawl_realtime_batch._is_trade_day", return_value=True):
        assert sync_qmt_realtime._is_qmt_live_tick_window(object(), datetime(2026, 12, 22, 9, 30)) is True
        assert sync_qmt_realtime._is_qmt_live_tick_window(object(), datetime(2026, 12, 22, 11, 31)) is True
        assert sync_qmt_realtime._is_qmt_live_tick_window(object(), datetime(2026, 12, 22, 12, 58)) is False
        assert sync_qmt_realtime._is_qmt_live_tick_window(object(), datetime(2026, 12, 22, 12, 59)) is False
        assert sync_qmt_realtime._is_qmt_live_tick_window(object(), datetime(2026, 12, 22, 13, 0)) is True
        assert sync_qmt_realtime._is_qmt_live_tick_window(object(), datetime(2026, 12, 22, 15, 1)) is True
        assert sync_qmt_realtime._is_qmt_live_tick_window(object(), datetime(2026, 12, 22, 15, 2)) is False
        assert sync_qmt_realtime._is_qmt_live_tick_window(object(), datetime(2026, 12, 22, 15, 3)) is False


def test_task139_index_kline_allows_szse_volume_convention_delta(monkeypatch):
    """Item 8: 399006 exact OHLC with ~6% Tencent/Eastmoney volume difference passes cross-check."""
    td = pd.Timestamp("2026-12-22")
    tencent_df = pd.DataFrame([{
        "index_code": "399006", "trade_time": td + pd.Timedelta(hours=15), "trade_date": td,
        "k_type": 1, "open": 2360.03, "close": 2284.84, "high": 2380.04, "low": 2284.84,
        "volume": 153956179.0, "amount": None, "change": -80.48, "change_pct": -3.40,
    }])
    east_df = pd.DataFrame([{
        "index_code": "399006", "trade_time": td + pd.Timedelta(hours=15), "trade_date": td,
        "k_type": 1, "open": 2360.03, "close": 2284.84, "high": 2380.04, "low": 2284.84,
        "volume": 163803824.0, "amount": 367079310100.59, "change": -80.48, "change_pct": -3.40,
    }])
    monkeypatch.setattr(sync_stock_market, "_fetch_cnindex_index_kline", lambda *a, **k: pd.DataFrame())
    monkeypatch.setattr(sync_stock_market, "_fetch_tencent_index_kline", lambda *a, **k: tencent_df)
    monkeypatch.setattr(sync_stock_market, "_fetch_east_index_kline", lambda *a, **k: east_df)
    monkeypatch.setattr(sync_stock_market, "_fill_index_close_quote", lambda df, code, end: df)

    frame, variant = sync_stock_market._fetch_verified_external_index_kline("399006", "2026-12-22", "2026-12-22")
    assert variant == "cross_checked"
    assert len(frame) == 1
    assert float(frame.iloc[0]["close"]) == 2284.84


def test_task130_etf_5xx_prefix_maps_to_sh():
    """Item 9: Shanghai ETFs 562500/588000 map to sh and secid 1.xxxxxx."""
    assert public_quote_failover._market_prefix("562500") == "sh"
    assert public_quote_failover._market_prefix("588000") == "sh"
    assert public_quote_failover._market_prefix("603667") == "sh"
    assert public_quote_failover._market_prefix("300115") == "sz"
    assert public_quote_failover._market_prefix("159915") == "sz"
    assert public_quote_failover._eastmoney_secid("562500") == "1.562500"
    assert public_quote_failover._eastmoney_secid("588000") == "1.588000"
    assert public_quote_failover._eastmoney_secid("300115") == "0.300115"


def test_task64_etf_sync_falls_back_to_local_cache_on_resource_pressure(monkeypatch):
    """Item 10: Task 64 retries with download_history=False on BigQmtResourceBlocked."""
    calls = []

    def fake_capture(symbols, **kwargs):
        calls.append((kwargs["dividend_type"], kwargs["download_history"]))
        if kwargs["download_history"]:
            raise BigQmtResourceBlocked("QMT_HISTORY_RESOURCE_PRESSURE: AVAILABLE_PHYSICAL")
        return {"request_id": f"req-{kwargs['dividend_type']}", "rows": []}

    monkeypatch.setattr(sync_etf_bigqmt_daily, "validate_runtime_schema", lambda eng: {"schema_hash": "h"})
    monkeypatch.setattr(sync_etf_bigqmt_daily, "validate_reference_universe", lambda eng: {"count": 14})
    monkeypatch.setattr(sync_etf_bigqmt_daily, "_is_trade_day", lambda eng, td: True)
    monkeypatch.setattr(sync_etf_bigqmt_daily, "validate_strategy_release_payload", lambda *a, **k: {"ok": True})
    monkeypatch.setattr(sync_etf_bigqmt_daily, "_normalized_source_rows", lambda *a, **k: [{"etf_code": c, "close": 1.0} for c in sync_etf_bigqmt_daily.ETF_CODES])
    monkeypatch.setattr(sync_etf_bigqmt_daily, "_canonical_partition_row", lambda r: r)
    monkeypatch.setattr(sync_etf_bigqmt_daily, "replace_daily_partition", lambda *a, **k: {"rows": 28})

    res = sync_etf_bigqmt_daily.run_sync(
        object(),
        trade_date="2026-12-21",
        expected_build_sha="a" * 40,
        now=datetime(2026, 12, 22, 3, 13, tzinfo=SHANGHAI),
        capabilities_runner=lambda **k: {"ok": True},
        capture_runner=fake_capture,
    )
    assert res["status"] == "PASS"
    assert ("none", True) in calls and ("none", False) in calls
    assert ("front", True) in calls and ("front", False) in calls


def test_task40_intraday_task_types_excluded_after_close():
    """Item 11: Intraday-only tasks are classified in INTRADAY_SCHEDULER_TASK_TYPES."""
    for tt in (
        "intraday_market_alert",
        "public_quote_failover",
        "trading_v2_paper_tick",
        "portfolio_quote_refresh",
        "intraday_capital_flow_fast",
    ):
        assert tt in data_quality_check.INTRADAY_SCHEDULER_TASK_TYPES


def test_task43_oversized_minute_collection_receipt_is_compacted():
    """Item 12b: Oversized probiga.public-minute-collection.v1 receipt is compacted below 24KB."""
    huge_csv = ",".join(f"{i:06d}" for i in range(4000))
    payload = {
        "schema": "probiga.public-minute-collection.v1",
        "status": "coverage_failed",
        "missing_count": 4000,
        "missing_codes_csv": huge_csv,
        "missing_codes_sha256": "b" * 64,
        "no_trade_codes_csv": "",
        "no_trade_codes_sha256": "c" * 64,
        "coverage": 0.28,
    }
    raw = json.dumps(payload, separators=(",", ":"))
    assert len(raw.encode("utf-8")) > scheduler_runtime._HISTORY_REPLAY_OUTPUT_LIMIT
    extracted = scheduler_runtime._history_validation_replay_output(raw)
    parsed = json.loads(extracted)
    assert parsed["compacted_csv"] is True
    assert "missing_codes_csv" not in parsed
    assert parsed["missing_codes_sha256"] == "b" * 64
    assert len(extracted.encode("utf-8")) < scheduler_runtime._HISTORY_REPLAY_OUTPUT_LIMIT


def test_task11_alist_info_auto_refreshes_stale_daily_partition(monkeypatch):
    """Item 12c: alist_info with apply=True refreshes daily partition if Eastmoney updated report."""
    daily_rows = [{"stock_code": "000001", "trade_date": "2026-12-22"}]
    published_datasets = []
    state = {"daily": []}

    class DummyConn:
        def __enter__(self): return self
        def __exit__(self, *a): return False

    class DummyEngine:
        def connect(self): return DummyConn()

    class DummyProvider:
        def fetch_report(self, report, target):
            return {"report": report, "target": target}
        def close(self): pass

    monkeypatch.setattr(sync_eastmoney_alist_exact, "resolve_build_sha", lambda s: "a" * 40)
    monkeypatch.setattr(sync_eastmoney_alist_exact, "validate_runtime_schema", lambda e: {"schema_hash": "h" * 64})
    monkeypatch.setattr(sync_eastmoney_alist_exact, "require_trade_session", lambda *a, **k: None)
    monkeypatch.setattr(sync_eastmoney_alist_exact, "normalize_daily", lambda *a, **k: daily_rows)
    monkeypatch.setattr(sync_eastmoney_alist_exact, "normalize_info", lambda *a, **k: [{"stock_code": "000001"}])
    monkeypatch.setattr(sync_eastmoney_alist_exact, "partition_proof", lambda rows, dataset: {"n": len(rows)})
    monkeypatch.setattr(sync_eastmoney_alist_exact, "_proof_equal", lambda a, b: a == b)
    monkeypatch.setattr(sync_eastmoney_alist_exact, "_read_partition", lambda conn, dataset, trade_date: list(state["daily"]))
    monkeypatch.setattr(sync_eastmoney_alist_exact, "_source_receipt", lambda **k: {"ok": True})
    monkeypatch.setattr(sync_eastmoney_alist_exact, "database_proof", lambda rows, dataset: {"n": len(rows)})

    def fake_publish(engine, *, dataset, trade_date, rows):
        published_datasets.append(dataset)
        if dataset == "daily":
            state["daily"] = list(rows)
        return {"rows": len(rows)}

    monkeypatch.setattr(sync_eastmoney_alist_exact, "publish_partition", fake_publish)

    res = sync_eastmoney_alist_exact.run_sync(
        DummyEngine(),
        dataset="info",
        trade_date="2026-12-22",
        apply=True,
        provider=DummyProvider(),
        now=datetime(2026, 12, 22, 20, 0, tzinfo=SHANGHAI),
    )
    assert res["status"] == "PASS"
    assert published_datasets == ["daily", "info"]


def test_task134_research_pool_accepts_post_close_evidence_cutoff_next_day():
    """Item 2 follow-up: validate_research_payload accepts post-15:00 PIT cutoffs next day."""
    import hashlib
    from server.trading_v3.research_pool import (
        ResearchPoolValidationError,
        validate_research_payload,
    )

    def make_payload(cutoff_at: str, known_at: str) -> dict:
        artifact = {
            "schema": "probiga.trading-v3-retrospective-research.v1",
            "research_run_uid": "research-20261222",
            "requested_as_of": "2026-12-22",
            "trade_date": "2026-12-22",
            "historical_fact_cutoff_at": cutoff_at,
            "research_known_at": known_at,
            "interpretation": "CURRENT_CODE_AND_MODEL_APPLIED_TO_HISTORICAL_FACTS",
            "historical_production_decision": False,
            "canonical_eligible": False,
            "competition_eligible": False,
            "order_authority": False,
            "notification_eligible": False,
            "persisted": False,
            "model_evaluation": {
                "strategy_version": "v3-test",
                "historical_model_identity_proven": False,
            },
            "research_assumptions": {
                "account_snapshot_consumed": False,
                "position_state_consumed": False,
                "open_order_state_consumed": False,
                "paper_learning_consumed": False,
                "portfolio_allocation_computed": False,
            },
            "data_snapshot_hash": "d" * 64,
            "pit_evidence": {
                "fact_cutoff_at": cutoff_at.replace(" ", "T"),
                "decision_known_at": known_at.replace(" ", "T"),
            },
            "regime": {},
            "strategy_weights": {},
            "consensus": [],
            "forecasts": [],
        }
        artifact["artifact_sha256"] = hashlib.sha256(
            json.dumps(artifact, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        return {
            "schema": "probiga.trading-v3-retrospective-research.v1",
            "status": "ok",
            "run_status": "COMPLETED",
            "actionable_status": "REPLAY_ONLY",
            "result_scope": "RETROSPECTIVE_RESEARCH",
            "persisted": False,
            "canonical_eligible": False,
            "competition_eligible": False,
            "order_authority": False,
            "notification_eligible": False,
            "execution_enabled": False,
            "real_trading_enabled": False,
            "real_order_count": 0,
            "target_count": 0,
            "portfolio_status": "RESEARCH_ONLY",
            "paper_order_count": 0,
            "position_state_updates": 0,
            "paper_orders": [],
            "superseded_paper_orders": [],
            "superseded_partial_paper_orders": [],
            "superseded_execution_plans": [],
            "premarket_frozen_paper_orders": [],
            "premarket_frozen_execution_plans": [],
            "notification": {"status": "suppressed", "reason": "RETROSPECTIVE_RESEARCH"},
            "trade_date": "2026-12-22",
            "decision_at": cutoff_at,
            "research_run_uid": "research-20261222",
            "forecast_count": 0,
            "validated_count": 0,
            "research_artifact": artifact,
        }

    # Next-day evaluation of 2026-12-22 with real post-close PIT cutoff (15:15:00)
    verified = validate_research_payload(
        make_payload("2026-12-22 15:15:00", "2026-12-23 00:08:11"),
        expected_date=date(2026, 12, 22),
        now=datetime(2026, 12, 23, 0, 10, tzinfo=SHANGHAI),
    )
    assert verified["fact_cutoff_at"] == datetime(2026, 12, 22, 15, 15, 0)

    # Pre-close cutoff (14:59:59) is still strictly rejected even next day
    with pytest.raises(ResearchPoolValidationError, match="closed session"):
        validate_research_payload(
            make_payload("2026-12-22 14:59:59", "2026-12-23 00:08:11"),
            expected_date=date(2026, 12, 22),
            now=datetime(2026, 12, 23, 0, 10, tzinfo=SHANGHAI),
        )


def test_task101_live_preliminary_snapshot_above_12mib_fits_mediumblob_contract():
    """Item 6 follow-up: live >12 MiB preliminary snapshot fits within 14.5 MiB / MEDIUMBLOB."""
    import base64
    from random import Random
    from server.common.analysis_pool_receipt import (
        PRELIMINARY_ANALYSIS_SNAPSHOT_MAX_BYTES,
        build_preliminary_analysis_snapshot,
        decode_preliminary_analysis_snapshot,
    )

    # ~10.0 MB incompressible blob -> ~13.3 MB base64 (matches real 2026-12-22 13.54 MB size)
    blob = base64.b64encode(Random(20261222).randbytes(10_000_000)).decode("ascii")
    row = {"stock_code": "000001", "event_risk_detail": blob}
    snap = build_preliminary_analysis_snapshot(
        analysis_rows=[row],
        candidate_rows=[row],
        scored_rows=[row],
        market_mood_score=50.0,
        flow_date="2026-12-22",
        hot_date="2026-12-22",
    )
    encoded_len = len(snap["payload_base64"].encode("ascii"))
    assert 12 * 1024 * 1024 < encoded_len <= PRELIMINARY_ANALYSIS_SNAPSHOT_MAX_BYTES < 16 * 1024 * 1024
    decoded = decode_preliminary_analysis_snapshot(snap)
    assert decoded["analysis_rows"][0]["stock_code"] == "000001"


def test_task101_load_latest_captured_upper_limit_supports_fewer_than_80_candidates():
    """Item 6 follow-up: 8-stock (DEFAULT_RECOMMEND_TOP_N) upper-limit run validates cleanly on readback."""
    import hashlib
    from decimal import Decimal
    from integrations.myquant.bridge import (
        UPPER_LIMIT_HISTORY_ACTION,
        UPPER_LIMIT_HISTORY_COLUMNS,
        UPPER_LIMIT_HISTORY_FIELDS,
    )
    from tests.test_upper_limit_snapshot import (
        BUILD_SHA,
        CAPTURED_AT,
        DECISION_AT,
        INPUT_CUTOFF,
        RUN_ID,
        TARGET_DATE,
        _dates,
        _engine,
    )
    from server.common.upper_limit_snapshot import (
        build_upper_limit_capture_run,
        build_upper_limit_subject,
        load_latest_captured_upper_limit_evidence,
        publish_upper_limit_snapshot,
    )

    engine = _engine()
    weak_codes = [f"{i:06d}" for i in range(1, 9)]
    subject = build_upper_limit_subject(
        target_date=TARGET_DATE,
        stock_codes=weak_codes,
        trade_dates=_dates(),
        expected_stock_count=len(weak_codes),
        calendar_batch_id="cal-batch-weak",
        calendar_manifest_sha256="a" * 64,
        calendar_session_set_sha256="b" * 64,
    )
    symbols = [("SHSE." if c.startswith("6") else "SZSE.") + c for c in subject.stock_codes]
    rows = []
    for ci, symbol in enumerate(symbols):
        for di, sess in enumerate(subject.trade_dates):
            pre = Decimal("10.00") + Decimal(ci) + Decimal(di) / 100
            rows.append({
                "symbol": symbol,
                "trade_date": sess.isoformat() + "T00:00:00+08:00",
                "pre_close": float(pre),
                "upper_limit": float((pre * Decimal("1.10")).quantize(Decimal("0.01"))),
                "lower_limit": float((pre * Decimal("0.90")).quantize(Decimal("0.01"))),
                "is_suspended": 0,
            })
    worker_result = {
        "ok": True,
        "action": UPPER_LIMIT_HISTORY_ACTION,
        "fields": UPPER_LIMIT_HISTORY_FIELDS,
        "columns": list(UPPER_LIMIT_HISTORY_COLUMNS),
        "requested_symbols": symbols,
        "start_date": subject.trade_dates[0].isoformat(),
        "end_date": subject.target_date.isoformat(),
        "request_started_at": "2026-08-27T13:06:30+08:00",
        "captured_at": CAPTURED_AT,
        "timezone": "Asia/Shanghai",
        "sdk_version": "3.0.114",
        "python_version": "3.6.8",
        "entitlement_status": "SUPPORTED",
        "rows": rows,
        "errors": {},
    }
    raw = json.dumps(worker_result, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    request = json.dumps({
        "action": UPPER_LIMIT_HISTORY_ACTION,
        "symbols": symbols,
        "start_date": subject.trade_dates[0].isoformat(),
        "end_date": subject.target_date.isoformat(),
    }, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    bridge_result = {
        **worker_result,
        "raw_stdout": raw,
        "raw_stdout_sha256": hashlib.sha256(raw.encode("utf-8")).hexdigest(),
        "canonical_request_json": request,
        "canonical_request_sha256": hashlib.sha256(request.encode("utf-8")).hexdigest(),
        "worker_sha256": "b" * 64,
    }
    run = build_upper_limit_capture_run(
        subject=subject,
        bridge_result=bridge_result,
        decision_at=INPUT_CUTOFF,
        collector_build_sha=BUILD_SHA,
        run_id=RUN_ID,
    )
    publish_upper_limit_snapshot(engine, run, published_at=datetime(2026, 8, 27, 13, 7))
    evidence = load_latest_captured_upper_limit_evidence(
        engine,
        target_date=TARGET_DATE,
        decision_at=DECISION_AT,
        stock_codes=weak_codes,
    )
    assert sorted(evidence) == weak_codes
