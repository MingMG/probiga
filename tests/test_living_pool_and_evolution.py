"""Regression tests for Living Pool, Calibrated A/B/C Scenario Probabilities, and Bounded Self-Evolution."""

from __future__ import annotations

from unittest.mock import patch

from server.common.battle_chain_delivery import _build_playbook_scenarios
from server.engine.strategy_evolution import (
    AUTO_ROLLBACK_STREAK,
    LANES,
    WEIGHT_MAX,
    WEIGHT_MIN,
    compute_scenario_probabilities,
    evaluate_and_evolve_daily,
    rollback_evolution_weights,
)


def test_scenario_probabilities_sum_to_100_and_label_samples():
    # 1. Prior only (0 samples)
    res0 = compute_scenario_probabilities(
        cycle="START",
        metrics={"up_coverage_pct": 62.0},
        facts={"rotation_chaos": False, "huddle_collapse": False},
        mainlines_count=2,
        history_by_date={},
    )
    assert sum(res0["probs"].values()) == 100
    assert set(res0["roles"].values()) == {"主推", "次选", "防守"}
    assert res0["calibration_status"] == "PRIOR_ONLY"
    assert res0["sample_count"] == 0

    # 2. Calibrated with 22 historical same-cycle samples (mostly C)
    hist = {}
    for i in range(1, 24):
        d = f"2026-11-{i:02d}"
        hist[d] = {
            "cycle": "EBB",
            "postmortem": {"matched_scenario": "C" if i % 4 != 0 else "B"},
        }
    res22 = compute_scenario_probabilities(
        cycle="EBB",
        metrics={"up_coverage_pct": 25.0},
        facts={"rotation_chaos": True, "huddle_collapse": False},
        mainlines_count=0,
        history_by_date=hist,
    )
    assert sum(res22["probs"].values()) == 100
    assert res22["calibration_status"] == "CALIBRATED"
    assert res22["sample_count"] == 22
    assert res22["roles"]["C"] == "主推"
    assert res22["probs"]["C"] > res22["probs"]["A"]


def test_playbook_scenarios_embed_probabilities():
    prob = compute_scenario_probabilities(
        cycle="FERMENT",
        metrics={"up_coverage_pct": 68.0},
        facts={},
        mainlines_count=2,
        history_by_date={},
    )
    scs = _build_playbook_scenarios(
        effective_caps={"effective_position_cap_pct": 30, "effective_single_cap_pct": 10, "binding_label": ""},
        ml_names=["AI算力"],
        top_watch=["002463 沪电股份"],
        cat_watch=[],
        p0_p1_titles=[],
        scenario_probs=prob,
    )
    assert len(scs) == 3
    assert sum(s["probability_pct"] for s in scs) == 100
    assert any("主推" in s["title"] for s in scs)


def test_evolution_fast_decay_bounded_and_shadow_auto_rollback():
    store: dict[str, dict] = {
        "_daily_action_pool": {
            "by_date": {
                "2026-12-23": {
                    "post_close": {
                        "flat_items": [
                            {"stock_code": "000001", "stock_name": "测试一", "lane": "short_term", "close": 10.0, "volume_price_tag": "高开缩量"},
                            {"stock_code": "000002", "stock_name": "测试二", "lane": "short_term", "close": 20.0, "volume_price_tag": "高开缩量"},
                            {"stock_code": "000003", "stock_name": "测试三", "lane": "swing", "close": 15.0, "volume_price_tag": "缩量回踩"},
                        ]
                    }
                }
            }
        },
        "_daily_playbook_history": {
            "by_date": {
                "2026-12-23": {"cycle": "START", "scenario_probabilities": {"probs": {"A": 50, "B": 30, "C": 20}}},
                "2026-12-24": {"cycle": "START", "postmortem": {"matched_scenario": "A"}},
            }
        },
        "_strategy_evolution_state": {
            "schema": "probiga.strategy-evolution.v1",
            "lane_weights": {k: 1.0 for k in LANES},
            "pitfall_tags": {},
            "shadow_baseline": {
                "evolved_nav": 0.9900,
                "baseline_nav": 1.0100,
                "underperform_streak": AUTO_ROLLBACK_STREAK - 1,
                "auto_rollbacks": 0,
                "curve": [],
            },
            "by_date": {},
            "versions": [],
        },
    }

    def fake_kv_read(_eng, k):
        return store.get(k)

    def fake_kv_write(_eng, k, payload, **_kw):
        store[k] = payload

    fake_bars = {
        "000001": {"open": 10.0, "high": 10.1, "low": 9.5, "close": 9.6, "change_pct": -4.0},
        "000002": {"open": 20.0, "high": 20.1, "low": 19.2, "close": 19.4, "change_pct": -3.0},
        "000003": {"open": 15.0, "high": 15.6, "low": 14.9, "close": 15.5, "change_pct": 3.33},
    }

    with (
        patch("server.engine.strategy_evolution._kv_read", side_effect=fake_kv_read),
        patch("server.engine.strategy_evolution._kv_write", side_effect=fake_kv_write),
        patch("server.engine.strategy_evolution._fetch_kline_bars_for_date", return_value=fake_bars),
        patch("server.engine.strategy_evolution._evaluate_human_vs_pool", return_value={"status": "NO_TRADES", "by_lane": {}, "summary": "ok"}),
    ):
        state = evaluate_and_evolve_daily(None, "2026-12-24", persist=True)
        # Fast decay alert fired for short_term (-3.5% avg, 0% win rate)
        assert any("短线" in a for a in state["fast_alerts"])
        # Auto-rollback triggered on 10th consecutive underperform day -> all weights reset to 1.0
        assert state["shadow_baseline"]["auto_rollbacks"] == 1
        for lane in LANES:
            assert WEIGHT_MIN <= state["lane_weights"][lane] <= WEIGHT_MAX
            assert state["lane_weights"][lane] == 1.0

        # Manual rollback endpoint helper also works cleanly
        rb = rollback_evolution_weights(None, reason="manual test")
        assert rb["status"] == "ok"
        assert all(v == 1.0 for v in rb["lane_weights"].values())


def test_zero_mainline_start_brake_caps_elastic_ratio():
    from server.engine.market_truth import evaluate_no_trade_gate

    gate_no_ml = evaluate_no_trade_gate(
        sentiment={"cycle": "START", "label": "启动修复期", "reasons": []},
        metrics={"up_coverage_pct": 58.0, "limit_up_count": 70, "non_st_limit_down_count": 4, "total_amount_yi": 12000.0},
        mainlines=[],
        style_switch_facts={"rotation_chaos": True},
    )
    assert gate_no_ml["elastic_ratio_pct"] == 25
    assert gate_no_ml["steady_ratio_pct"] == 75
    assert gate_no_ml["position_cap_pct"] <= 25
    assert "无主线" in gate_no_ml["headline"]

    gate_with_ml = evaluate_no_trade_gate(
        sentiment={"cycle": "START", "label": "启动修复期", "reasons": []},
        metrics={"up_coverage_pct": 62.0, "limit_up_count": 85, "non_st_limit_down_count": 2, "total_amount_yi": 15000.0},
        mainlines=[{"name": "AI算力", "stage": "START"}],
        style_switch_facts={"rotation_chaos": False},
    )
    assert gate_with_ml["elastic_ratio_pct"] == 55
    assert gate_with_ml["steady_ratio_pct"] == 45

