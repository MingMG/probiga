from __future__ import annotations

from datetime import date

from server.api.routers import trading_v3
from server.api.routers.holding_strategy import (
    build_daily_market_holding_context,
)
from server.common import canonical_decision_bridge as bridge


def _snapshot(*, targets=None):
    targets = list(targets or [])
    plan_hash = "c" * 64
    return {
        "status": "ok",
        "run_uid": "a" * 32,
        "build_commit_sha": "d" * 40,
        "canonical_result_hash": "b" * 64,
        "trade_date": "2026-08-28",
        "finished_at": "2026-08-28T16:00:00+08:00",
        "result_mode": "CANONICAL_PERSISTED",
        "is_canonical": True,
        "input_ready": True,
        "summary": {
            "tradable_count": len(targets),
            "market_risk_cap_pct": 20.0,
        },
        "trading_gate": {
            "market_state": "risk_declining",
            "market_risk_cap_pct": 20.0,
        },
        "pools": {
            "observation": [],
            "confirmation": [],
            "tradable": [],
        },
        "paper_execution_plan_hash": plan_hash,
        "paper_execution_plan": {
            "schema": "probiga.governance-paper-execution-plan.v1",
            "trade_date": "2026-08-28",
            "plan_hash": plan_hash,
            "policy": {"reference_capital_cny": 1_000_000},
            "targets": targets,
            "exit_targets": [],
            "target_count": len(targets),
            "invested_bp": sum(int(row["target_bp"]) for row in targets),
            "cash_bp": 10_000 - sum(
                int(row["target_bp"]) for row in targets
            ),
            "automatic_real_order_submission": False,
            "real_order_authority": False,
        },
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }


def test_canonical_empty_batch_is_a_verified_cash_decision(monkeypatch):
    bridge._SNAPSHOT_CACHE.clear()
    monkeypatch.setattr(
        bridge, "load_canonical_governance_snapshot", lambda **_kwargs: _snapshot()
    )

    projected = bridge.canonical_governance_decision("2026-08-28")

    assert projected is not None
    assert projected["context"]["decision_status"] == "EMPTY"
    assert projected["context"]["data_status"] == "READY"
    assert projected["context"]["decision_integrity_verified"] is True
    assert projected["context"]["target_count"] == 0
    assert projected["pool"]["pool_status"] == "EMPTY"
    assert projected["pool"]["pool_readable"] is True
    assert projected["context"]["build_commit_sha"] == "d" * 40
    assert projected["run"]["build_commit_sha"] == "d" * 40
    assert projected["pool"]["build_commit_sha"] == "d" * 40
    assert projected["lineage"]["summary"]["target_count"] == 0
    assert projected["run"]["portfolio"]["targets"] == []

    holding_context = build_daily_market_holding_context(
        projected["run"], "2026-08-28"
    )
    assert holding_context["status"] == "READY"
    assert holding_context["market_action"] == "REDUCE"
    assert holding_context["blockers"] == []


def test_canonical_targets_are_projected_without_order_authority(monkeypatch):
    bridge._SNAPSHOT_CACHE.clear()
    target = {
        "stock_code": "000001",
        "stock_name": "平安银行",
        "strategy_key": "quality_momentum",
        "target_bp": 500,
        "reference_capital_cny": 1_000_000,
        "reference_price": 10.0,
        "reference_board_lot_quantity": 5000,
        "real_order_authority": False,
    }
    snapshot = _snapshot(targets=[target])
    snapshot["pools"]["tradable"] = [{
        "stock_code": "000001",
        "stock_name": "平安银行",
        "strategies": ["quality_momentum"],
        "dominant_strategy": "quality_momentum",
        "opportunity_score": 0.8,
    }]
    monkeypatch.setattr(
        bridge, "load_canonical_governance_snapshot", lambda **_kwargs: snapshot
    )

    projected = bridge.canonical_governance_decision("2026-08-28")

    assert projected is not None
    assert projected["context"]["decision_status"] == "CANDIDATE_AVAILABLE"
    assert projected["context"]["paper_order_authority"] == "NONE"
    assert projected["targets"][0]["target_weight"] == 0.05
    assert projected["targets"][0]["new_buy_eligible"] is False
    assert projected["pool"]["items"][0]["actionability"] == "PAPER_ONLY"
    assert projected["lineage"]["orders"] == []
    assert projected["lineage"]["real_order_authority"] is False


def test_canonical_observation_pool_is_not_reported_as_false_empty(monkeypatch):
    bridge._SNAPSHOT_CACHE.clear()
    snapshot = _snapshot()
    snapshot["pools"]["observation"] = [{
        "stock_code": "000002",
        "stock_name": "观察候选",
        "strategies": ["theme_diffusion"],
        "dominant_strategy": "theme_diffusion",
        "opportunity_score": 0.62,
        "reason": "主线扩散仍需确认",
    }]
    snapshot["strategies"] = [{
        "strategy_key": "theme_diffusion",
        "strategy_name": "板块扩散",
        "current_status": "SHADOW",
    }]
    monkeypatch.setattr(
        bridge, "load_canonical_governance_snapshot", lambda **_kwargs: snapshot
    )

    projected = bridge.canonical_governance_decision("2026-08-28")

    assert projected is not None
    assert projected["context"]["decision_status"] == "CANDIDATE_AVAILABLE"
    assert projected["context"]["target_count"] == 0
    assert projected["pool"]["pool_status"] == "READY"
    assert projected["pool"]["summary"]["strategy_candidate_count"] == 1
    assert projected["pool"]["items"][0]["actionability"] == "RESEARCH_ONLY"
    assert projected["pool"]["strategy_execution"]["strategies"][0][
        "status"
    ] == "COMPLETED_WITH_CANDIDATES"


def test_bridge_rejects_wrong_date_or_open_real_order_boundary(monkeypatch):
    snapshot = _snapshot()
    monkeypatch.setattr(
        bridge, "load_canonical_governance_snapshot", lambda **_kwargs: snapshot
    )
    assert bridge.canonical_governance_decision("2026-08-27") is None

    snapshot["real_order_authority"] = True
    bridge._SNAPSHOT_CACHE.clear()
    assert bridge.canonical_governance_decision("2026-08-28") is None


def test_latest_canonical_batch_can_be_read_as_of_a_later_session(monkeypatch):
    snapshot = _snapshot()

    def load_snapshot(*, trade_date=""):
        return None if str(trade_date or "") else snapshot

    bridge._SNAPSHOT_CACHE.clear()
    monkeypatch.setattr(
        bridge, "load_canonical_governance_snapshot", load_snapshot
    )

    projected = bridge.canonical_governance_decision(
        "2026-08-31", latest_as_of=True
    )

    assert projected is not None
    assert projected["context"]["requested_date"] == "2026-08-31"
    assert projected["context"]["decision_date"] == "2026-08-28"
    assert projected["context"]["decision_session_date"] == "2026-08-28"
    assert projected["context"]["data_date"] == "2026-08-28"
    assert projected["context"]["context_date_matches"] is True
    assert projected["context"]["historical_read_only"] is False
    assert projected["context"]["is_as_of_fallback"] is True
    assert projected["run"]["requested_as_of"] == "2026-08-31"
    assert projected["run"]["decision_date"] == "2026-08-28"
    assert projected["run"]["decision_session_date"] == "2026-08-28"
    assert projected["run"]["trade_date"] == "2026-08-28"
    assert projected["pool"]["requested_trade_date"] == "2026-08-31"
    assert projected["pool"]["decision_date"] == "2026-08-28"
    assert projected["pool"]["decision_session_date"] == "2026-08-28"
    assert projected["pool"]["is_as_of_fallback"] is True

    holding_context = build_daily_market_holding_context(
        projected["run"], "2026-08-31"
    )
    assert holding_context["status"] == "READY"
    assert holding_context["market_action"] != "WAIT_DATA"
    assert holding_context["blockers"] == []


def test_latest_as_of_never_leaks_a_future_batch(monkeypatch):
    bridge._SNAPSHOT_CACHE.clear()
    monkeypatch.setattr(
        bridge,
        "load_canonical_governance_snapshot",
        lambda **_kwargs: _snapshot(),
    )


def test_canonical_bridge_marks_reconstruction_and_enforces_knowledge_time(
    monkeypatch,
):
    snapshot = _snapshot()
    core = {
        "schema": "probiga.qmt-announcement-historical-reconstruction.v2",
        "mode": "HISTORICAL_RECONSTRUCTION",
        "target_trade_date": "2026-08-28",
        "source_query_cutoff_at": "2026-08-28T23:59:59.999999",
        "reconstructed_at": "2026-08-30T12:00:00.000000",
        "known_at": "2026-08-30T12:00:00.000000",
        "provider": "cninfo.announcement",
        "source": "cninfo.announcement",
        "scheduler_run_uid": "1" * 32,
        "build_sha": "2" * 40,
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }
    provenance = {**core, "reconstruction_sha256": bridge._digest(core)}
    snapshot["candidate_source"] = {
        "pit_reconstruction": {
            "schema": "probiga.strategy-candidate-reconstruction.v1",
            "mode": "HISTORICAL_RECONSTRUCTION",
            "trade_date": "2026-08-28",
            "reconstruction_sha256": provenance["reconstruction_sha256"],
            "reconstructed_at": provenance["reconstructed_at"],
            "known_at": provenance["known_at"],
            "provenance": provenance,
        }
    }
    snapshot["finished_at"] = "2026-08-30T12:01:00+08:00"
    bridge._SNAPSHOT_CACHE.clear()
    monkeypatch.setattr(
        bridge, "load_canonical_governance_snapshot", lambda **_kwargs: snapshot
    )

    projected = bridge.canonical_governance_decision("2026-08-28")

    assert projected is not None
    assert projected["context"]["retrospective_reconstruction"] is True
    assert projected["context"]["reconstruction_provenance"] == provenance

    snapshot["finished_at"] = "2026-08-30T11:59:59+08:00"
    bridge._SNAPSHOT_CACHE.clear()
    assert bridge.canonical_governance_decision("2026-08-28") is None

    assert (
        bridge.canonical_governance_decision(
            "2026-08-27", latest_as_of=True
        )
        is None
    )


def test_trading_pages_use_the_real_market_clock_route():
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    app = (root / "server/static/js/app.js").read_text(encoding="utf-8")
    v3 = (root / "server/static/js/trading-v3.js").read_text(encoding="utf-8")

    assert "var API_BASE = '/api/hot-data'" in app
    assert "/api/hot-data/market-clock" in v3
    assert "fetchJsonWithTimeout('/market-clock'" in app
    assert "fetchJsonWithTimeout('/api/hot-data/market-clock'" not in app
    assert "fetchJson('/market-clock')" not in v3
    assert "function normalizedTradingRouteDate(routeDate, tabId)" in app
    assert "routeDate > localToday || isWeekend" in app
    assert "routeDate > latest" not in app


def test_v3_context_uses_canonical_batch_when_legacy_run_is_missing(
    monkeypatch,
):
    class Repository:
        @staticmethod
        def latest_run_metadata(_trade_date):
            return None

    canonical = {
        "context": {
            "run_uid": "a" * 32,
            "decision_status": "EMPTY",
            "data_status": "READY",
            "target_count": 0,
        }
    }
    monkeypatch.setattr(trading_v3, "_repo", lambda: Repository())
    calls = []

    def canonical_projection(day, **kwargs):
        calls.append((day, kwargs))
        return canonical

    monkeypatch.setattr(
        trading_v3, "canonical_governance_decision", canonical_projection
    )

    response = trading_v3.decision_context(date(2026, 8, 28))

    assert response["status"] == "ok"
    assert response["data"] == canonical["context"]
    assert calls == [(date(2026, 8, 28), {"latest_as_of": True})]


def test_canonical_bridge_enriches_code_only_stock_names(monkeypatch):
    from sqlalchemy import create_engine, text
    from sqlalchemy.pool import StaticPool
    from server.api.routers import _engine as router_engine

    engine = create_engine("sqlite+pysqlite://", poolclass=StaticPool)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE si_all_code (stock_code TEXT, short_name TEXT)"))
        conn.execute(text("CREATE TABLE sm_stock_current (stock_code TEXT, short_name TEXT)"))
        conn.execute(text("INSERT INTO si_all_code VALUES ('000895', '双汇发展')"))
        conn.execute(text("INSERT INTO sm_stock_current VALUES ('001872', '招商港口')"))

    bridge._SNAPSHOT_CACHE.clear()
    bridge._STOCK_NAME_CACHE.clear()
    snapshot = _snapshot()
    snapshot["pools"]["observation"] = [
        {"stock_code": "000895", "strategies": ["auto_b34cfcefc4e4464b2bed99e7"]},
        {"stock_code": "001872", "stock_name": "001872", "strategies": ["auto_b34cfcefc4e4464b2bed99e7"]},
    ]
    monkeypatch.setattr(
        bridge, "load_canonical_governance_snapshot", lambda **_kwargs: snapshot
    )
    monkeypatch.setattr(router_engine, "get_engine", lambda: engine)

    projected = bridge.canonical_governance_decision("2026-08-28")
    assert projected is not None
    by_code = {row["stock_code"]: row["stock_name"] for row in projected["pool"]["items"]}
    assert by_code == {"000895": "双汇发展", "001872": "招商港口"}
    engine.dispose()


def test_canonical_governance_decision_caches_projection_and_isolates_copies(monkeypatch):
    bridge._SNAPSHOT_CACHE.clear()
    snapshot = _snapshot()
    snapshot["pools"]["observation"] = [{
        "stock_code": "000002",
        "stock_name": "万科A",
        "strategies": ["theme_diffusion"],
        "dominant_strategy": "theme_diffusion",
        "opportunity_score": 0.65,
    }]
    enrich_calls = []
    real_enrich = bridge.enrich_candidate_dynamics

    def tracked_enrich(items, **kwargs):
        enrich_calls.append(len(list(items)))
        return real_enrich(items, **kwargs)

    monkeypatch.setattr(
        bridge, "load_canonical_governance_snapshot", lambda **_kwargs: snapshot
    )
    monkeypatch.setattr(bridge, "enrich_candidate_dynamics", tracked_enrich)

    first = bridge.canonical_governance_decision("2026-08-28")
    assert first is not None
    first["run"]["dominant_regime"] = "MUTATED_BY_CALLER"

    second = bridge.canonical_governance_decision("2026-08-28")
    assert second is not None
    assert second["run"]["dominant_regime"] == "risk_declining"
    assert len(enrich_calls) == 1

    bridge._SNAPSHOT_CACHE.clear()
    third = bridge.canonical_governance_decision("2026-08-28")
    assert third is not None
    assert len(enrich_calls) == 2


def test_canonical_governance_row_preserves_db_timestamps_for_bridge(monkeypatch):
    from datetime import datetime
    import hashlib
    import json
    from server.engine import strategy_governance as gov

    raw_result = {
        "run_uid": "a" * 32,
        "trade_date": "2026-12-04",
        "input_hash": "1" * 64,
        "decision_hash": "2" * 64,
        "is_canonical": True,
        "result_mode": "CANONICAL_PERSISTED",
        "summary": {},
        "pools": {"observation": [], "confirmation": [], "tradable": []},
    }
    raw_json = json.dumps(raw_result)
    monkeypatch.setattr(gov, "_validate_canonical_governance_result", lambda _r: None)
    loaded = gov._canonical_governance_result_from_row({
        "run_uid": "a" * 32,
        "trade_date": "2026-12-04",
        "input_hash": "1" * 64,
        "decision_hash": "2" * 64,
        "result_json": raw_json,
        "result_hash": hashlib.sha256(raw_json.encode("utf-8")).hexdigest(),
        "created_at": datetime(2026, 12, 5, 18, 16, 11),
        "finished_at": datetime(2026, 12, 5, 18, 16, 12),
    })
    assert loaded["created_at"] == "2026-12-05 18:16:11"
    assert loaded["finished_at"] == "2026-12-05 18:16:12"
