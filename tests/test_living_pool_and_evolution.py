"""Regression tests for Living Pool, Calibrated A/B/C Scenario Probabilities, and Bounded Self-Evolution."""

from __future__ import annotations

from tests.test_unified_paper_causality import seed_paper_minutes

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


def test_fast_ebb_trigger_for_weak_breadth_and_median():
    """Regression for 2026-12-25 (up=24.8%, med=-1.31%, prev_up=80%): MUST classify EBB, not CLIMAX."""
    from server.engine.market_truth import classify_sentiment_cycle

    sent = classify_sentiment_cycle(
        {
            "up_coverage_pct": 24.8,
            "prev_up_coverage_pct": 80.2,
            "return_median_pct": -1.31,
            "limit_up_count": 48,
            "limit_down_count": 14,
            "non_st_limit_down_count": 11,
            "max_boards": 4,
            "broken_rate_pct": 31.0,
        },
        mainline_count=0,
    )
    assert sent["cycle"] == "EBB"


def test_20d_trend_master_gate_and_defensive_etfs():
    """Verify backward-looking 20d market trend gate & all-weather defensive ETF rotation."""
    from datetime import date, timedelta
    from sqlalchemy import create_engine, text
    from sqlalchemy.pool import StaticPool
    from server.engine.market_truth import (
        compute_market_trend_and_defensive_etfs,
        derive_unified_market_decision,
    )

    eng = create_engine("sqlite:///:memory:", future=True, connect_args={"check_same_thread": False}, poolclass=StaticPool)
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE si_trade_calendar (trade_date VARCHAR(10) PRIMARY KEY, trade_status INTEGER)"))
        conn.execute(text(
            "CREATE TABLE sm_stock_kline (stock_code VARCHAR(16), trade_date VARCHAR(10), k_type INT, adjust_type INT, "
            "open REAL, high REAL, low REAL, close REAL, change_pct REAL, volume REAL, amount REAL)"
        ))
        conn.execute(text(
            "CREATE TABLE sm_etf_kline (etf_code VARCHAR(16), short_name VARCHAR(64), trade_date VARCHAR(10), "
            "k_type INT, adjust_type INT, close REAL, change_pct REAL)"
        ))
        start = date(2026, 11, 2)
        days = []
        cur = start
        while len(days) < 25:
            if cur.weekday() < 5:
                days.append(cur.isoformat())
                conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": cur.isoformat()})
            cur += timedelta(days=1)

        for i, d in enumerate(days):
            # Market drifts down over last 10 days -> clearly below MA20 on day 25
            mkt_chg = 0.5 if i < 12 else -1.1
            for sc in ("000001", "000002", "000003", "000004"):
                conn.execute(
                    text("INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,10,10.2,9.8,10,:chg,1000,10000)"),
                    {"c": sc, "d": d, "chg": mkt_chg},
                )
            # 513100 Nasdaq ETF & 512890 Dividend Low-Vol ETF rise smoothly above MA20; 518880 Gold falls
            conn.execute(text("INSERT INTO sm_etf_kline VALUES ('513100','纳指ETF',:d,1,0,:cl,0.6)"), {"d": d, "cl": 1.80 + i * 0.015})
            conn.execute(text("INSERT INTO sm_etf_kline VALUES ('512890','红利低波ETF',:d,1,0,:cl,0.3)"), {"d": d, "cl": 1.15 + i * 0.005})
            conn.execute(text("INSERT INTO sm_etf_kline VALUES ('518880','黄金ETF',:d,1,0,:cl,-0.5)"), {"d": d, "cl": 10.0 - i * 0.05})
            conn.execute(text("INSERT INTO sm_etf_kline VALUES ('511880','银华日利ETF',:d,1,0,:cl,0.01)"), {"d": d, "cl": 100.0 + i * 0.01})

    trend, detf = compute_market_trend_and_defensive_etfs(eng, days[-1])
    assert trend["status"] == "READY"
    assert trend["above_ma20"] is False
    assert trend["bear_gate_active"] is True
    assert detf["status"] == "READY"
    assert detf["mode"] == "DEFENSIVE_ETF_ROTATION"
    codes = [it["code"] for it in detf["items"]]
    assert set(codes) == {"513100", "512890"}
    assert "518880" not in codes

    # Bear 20d gate MUST override a 1-day START bounce -> YELLOW, pos_cap <= 15%, steady >= 80%
    dec = derive_unified_market_decision(
        {"up_coverage_pct": 65.0, "return_median_pct": 1.1, "limit_up_count": 70, "non_st_limit_down_count": 3},
        sentiment={"cycle": "START", "label": "启动修复期", "reasons": []},
        mainlines=[{"name": "算力", "stage": "START"}],
        market_trend_20d=trend,
    )
    assert dec["no_trade_gate"]["light"] == "YELLOW"
    assert dec["no_trade_gate"]["position_cap_pct"] <= 15
    assert dec["no_trade_gate"]["steady_ratio_pct"] >= 80
    assert dec["action_policy"]["bear_gate_active"] is True

    # Unconfirmed 1-day bull streak (<3d) caps aggressive FERMENT to <= 30%
    dec_unconf = derive_unified_market_decision(
        {"up_coverage_pct": 70.0, "return_median_pct": 1.5, "limit_up_count": 90, "non_st_limit_down_count": 1},
        sentiment={"cycle": "FERMENT", "label": "发酵主升期", "reasons": []},
        mainlines=[{"name": "算力", "stage": "FERMENT"}],
        market_trend_20d={"status": "READY", "above_ma20": True, "bull_streak": 1, "dist_ma20_pct": 0.4},
    )
    assert dec_unconf["no_trade_gate"]["position_cap_pct"] <= 30


def test_zero_mainline_isolated_limit_up_chaser_filtered():
    """In 0-mainline defensive mode, lone-wolf limit-up chasers (theme_lu=1) must be rejected."""
    import pandas as pd
    from server.engine.strategy_four_lanes import score_four_lanes_frame

    rows = [
        # Lone-wolf limit-up in isolated industry -> MUST be rejected in 0-mainline defensive mode
        {
            "stock_code": "002991", "short_name": "孤狼涨停", "industry": "冷门概念",
            "open": 10.1, "high": 11.0, "low": 10.0, "close": 11.0, "change_pct": 10.0,
            "amount": 3.0e8, "turnover_ratio": 8.0, "ma5": 10.0, "ma10": 9.8, "ma20": 9.5, "ma60": 9.0,
            "amount_ma5": 1.5e8, "amount_ma20": 1.4e8, "pct_5": 11.0, "ret_10d_prev": 3.0, "prior_lu_10d": 0.0,
            "volatility_20": 3.5, "high_20": 11.0, "high_60": 11.2, "low_20": 9.0,
            "main_net_inflow": 5e7, "flow_5d": 6e7, "flow_20d": 8e7, "zt_5d": 1.0,
        },
        # Low-vol capital-inflow steady pullback -> MUST pass
        {
            "stock_code": "600881", "short_name": "低波稳健", "industry": "公用事业",
            "open": 15.0, "high": 15.3, "low": 14.9, "close": 15.2, "change_pct": 1.3,
            "amount": 3.5e8, "turnover_ratio": 2.1, "ma5": 15.0, "ma10": 14.9, "ma20": 14.6, "ma60": 13.8,
            "amount_ma5": 4.2e8, "amount_ma20": 4.0e8, "pct_5": 2.0, "ret_10d_prev": 3.0, "prior_lu_10d": 0.0,
            "volatility_20": 1.9, "high_20": 15.5, "high_60": 15.8, "low_20": 14.2,
            "main_net_inflow": 4.5e7, "flow_5d": 1.1e8, "flow_20d": 2.2e8, "zt_5d": 0.0,
        },
    ]
    pol = {
        "action_level": "LIGHT_TRIAL", "light": "YELLOW", "no_trade": False, "is_defensive": True,
        "position_cap_pct": 15, "single_stock_cap_pct": 5, "elastic_ratio_pct": 20, "steady_ratio_pct": 80,
        "active_styles": ["swing", "short_term"], "frozen_lanes": ["main_wave", "mainline"],
    }
    res = score_four_lanes_frame(pd.DataFrame(rows), action_policy=pol, mainline_code_to_name={}, trade_date="2026-12-25", min_quality_score=50.0)
    picked = {it["stock_code"] for it in res["flat_items"]}
    assert "002991" not in picked
    assert "600881" in picked


def test_paper_ledger_washout_hold_vs_heavy_vol_dump_and_trailing_lock():
    """Verify sync_unified_paper_ledger distinguishes shrink-vol washout from heavy-vol dump & locks profit."""
    import json
    from datetime import date, timedelta
    from sqlalchemy import create_engine, text
    from sqlalchemy.pool import StaticPool
    from server.engine.solo_risk_guard import KEY_UNIFIED_PAPER_LEDGER, sync_unified_paper_ledger

    eng = create_engine("sqlite:///:memory:", future=True, connect_args={"check_same_thread": False}, poolclass=StaticPool)
    with eng.begin() as conn:
        conn.execute(text(
            "CREATE TABLE st_strategy_center_config (strategy_key VARCHAR(120) PRIMARY KEY, enabled INT DEFAULT 0, "
            "base_weight REAL DEFAULT 0, config_json TEXT, version INT DEFAULT 1, updated_by VARCHAR(80), updated_at TEXT)"
        ))
        conn.execute(text(
            "CREATE TABLE sm_stock_kline (stock_code VARCHAR(16), trade_date VARCHAR(10), k_type INT, adjust_type INT, "
            "open REAL, high REAL, low REAL, close REAL, volume REAL, amount REAL, change_pct REAL)"
        ))
        start = date(2026, 11, 20)
        days = []
        cur = start
        while len(days) < 22:
            if cur.weekday() < 5:
                days.append(cur.isoformat())
            cur += timedelta(days=1)

        # Build 21 prior baseline bars (MA20 ~ 10.0, avg vol = 1000) for 3 held positions
        for d in days[:-1]:
            for sc in ("600001", "600002", "600003"):
                conn.execute(
                    text("INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,10.0,10.2,9.9,10.0,1000,10000,0.0)"),
                    {"c": sc, "d": d},
                )
        td = days[-1]
        # 600001: Shrink-volume washout (-1.5%, vol=600 -> vol_ratio=0.6, close=10.1 >= MA20=10.0, above stop=9.4) -> HOLD!
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600001',:d,1,0,10.2,10.25,10.0,10.1,600,6060,-1.5)"), {"d": td})
        # 600002: Heavy-volume dump (-4.2%, vol=2200 -> vol_ratio=2.2, cls_pnl<0, still above hard stop=9.2) -> EXIT HEAVY_VOL_DUMP!
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600002',:d,1,0,10.0,10.05,9.55,9.58,2200,21076,-4.2)"), {"d": td})
        # 600003: Surged +10% intraday -> raises trailing hard_stop/stop_price to >= entry*1.01 and stays open
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600003',:d,1,0,10.2,11.0,10.2,10.9,1400,15260,9.0)"), {"d": td})

        init_state = {
            "schema": "probiga.unified-four-lane-paper-ledger.v1",
            "initial_capital": 100000.0,
            "cash": 70000.0,
            "open_positions": [
                {"stock_code": "600001", "stock_name": "洗盘标", "lane": "swing", "entry_date": days[-3], "last_mark_date": days[-2], "entry_price": 10.2, "shares": 1000, "cost_amount": 10200.0, "hard_stop": 9.4, "take_profit_1": 12.5, "holding_days": 1},
                {"stock_code": "600002", "stock_name": "出货标", "lane": "swing", "entry_date": days[-3], "last_mark_date": days[-2], "entry_price": 10.0, "shares": 1000, "cost_amount": 10000.0, "hard_stop": 9.2, "take_profit_1": 12.5, "holding_days": 1},
                {"stock_code": "600003", "stock_name": "主升标", "lane": "swing", "entry_date": days[-3], "last_mark_date": days[-2], "entry_price": 10.0, "shares": 1000, "cost_amount": 10000.0, "hard_stop": 9.4, "take_profit_1": 12.5, "holding_days": 1},
            ],
            "closed_trades": [],
            "equity_curve": [],
        }
        conn.execute(
            text("INSERT INTO st_strategy_center_config (strategy_key, config_json) VALUES (:k, :v)"),
            {"k": KEY_UNIFIED_PAPER_LEDGER, "v": json.dumps(init_state, ensure_ascii=False)},
        )

    seed_paper_minutes(eng, {
        ("600001", td): (10.25, [10.2, 10.1]), ("600002", td): (10, [10, 9.58]),
        ("600003", td): (10, [10.2, 11, 10.9]),
    })
    res = sync_unified_paper_ledger(
        eng,
        market_truth={"trade_date": td, "no_trade_gate": {"no_trade": False}, "metrics": {"return_median_pct": 0.2}},
        action_pool={"trade_date": td, "flat_items": []},
        effective_caps={"effective_position_cap_pct": 30, "effective_single_cap_pct": 10},
        mode="review",
    )
    open_by_c = {p["stock_code"]: p for p in res["open_positions"]}
    closed_by_c = {t["stock_code"]: t for t in res["recent_closed_trades"]}
    assert "600001" in open_by_c, "Shrink-volume washout above MA20 must NOT be shaken out"
    assert "缩量洗盘" in open_by_c["600001"]["last_diagnosis"]
    assert open_by_c["600001"]["stop_price"] == open_by_c["600001"]["hard_stop"] == 9.4
    assert not closed_by_c
    assert open_by_c["600002"]["pending_exit"]["reason"] == "HEAVY_VOL_DUMP"
    assert "600003" in open_by_c and open_by_c["600003"]["hard_stop"] >= 10.1 and open_by_c["600003"]["stop_price"] >= 10.1


