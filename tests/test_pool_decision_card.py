"""Tests for unified pool decision cards and dynamic sizing."""

from __future__ import annotations

from biz.analysis.final_pool_wecom import build_final_pool_markdown
from server.common.pool_decision_card import (
    build_pool_decision_card,
    format_decision_card_markdown,
)


def test_matched_calibrated_candidate_computes_dynamic_position_without_hard_cap():
    tight_stop = build_pool_decision_card(
        {
            "stock_code": "000001",
            "stock_name": "平安银行",
            "primary_theme": "大金融",
            "strategy_keys": ["right_side_trend", "event_drift"],
            "change_pct": 3.5,
            "close_position": 0.88,
            "amount_ratio_1_20": 1.65,
            "main_net_inflow": 1.2e8,
            "amount": 1.5e9,
            "recommend_status": "ALLOW",
            "signal_status": "BUY_READY",
            "sample_count": 60,
            "probability_positive": 0.68,
            "expected_return_net_pct": 3.2,
            "payoff_ratio": 2.2,
            "entry_price_high": 10.0,
            "stop_loss_price": 9.6,
            "correlation_cluster_size": 1,
        },
        market_risk_cap=0.80,
        market_state="BULL_TREND",
        reference_capital_cny=1_000_000.0,
    )
    wide_stop = build_pool_decision_card(
        {
            "stock_code": "000001",
            "stock_name": "平安银行",
            "primary_theme": "大金融",
            "strategy_keys": ["right_side_trend", "event_drift"],
            "change_pct": 3.5,
            "close_position": 0.88,
            "amount_ratio_1_20": 1.65,
            "main_net_inflow": 1.2e8,
            "amount": 1.5e9,
            "recommend_status": "ALLOW",
            "signal_status": "BUY_READY",
            "sample_count": 60,
            "probability_positive": 0.68,
            "expected_return_net_pct": 3.2,
            "payoff_ratio": 2.2,
            "entry_price_high": 10.0,
            "stop_loss_price": 8.8,
            "correlation_cluster_size": 4,
        },
        market_risk_cap=0.80,
        market_state="BULL_TREND",
        reference_capital_cny=1_000_000.0,
    )

    assert tight_stop["logic_price_match"]["status"] == "MATCHED"
    assert tight_stop["verdict"] == "TRADEABLE"
    assert tight_stop["worth_tracking"] is True
    assert tight_stop["worth_trading"] is True
    assert tight_stop["calibration_status"] == "CALIBRATED"
    assert tight_stop["suggested_position_pct"] > 8.0
    assert 0.0 < wide_stop["suggested_position_pct"] < tight_stop["suggested_position_pct"]
    assert tight_stop["automatic_real_order_submission"] is False


def test_divergent_or_defensive_market_sets_zero_position():
    divergent = build_pool_decision_card(
        {
            "stock_code": "300750",
            "stock_name": "宁德时代",
            "primary_theme": "锂电",
            "strategy_keys": ["event_drift"],
            "change_pct": 5.0,
            "distance_ma20_pct": 18.0,
            "sector_crowding": 0.82,
            "recommend_status": "ALLOW",
            "signal_status": "BUY_READY",
            "entry_price_high": 200.0,
            "stop_loss_price": 190.0,
        },
        market_risk_cap=0.60,
    )
    assert divergent["logic_price_match"]["status"] == "DIVERGENT"
    assert divergent["worth_trading"] is False
    assert divergent["suggested_position_pct"] == 0.0

    defensive = build_pool_decision_card(
        {
            "stock_code": "000001",
            "stock_name": "平安银行",
            "primary_theme": "大金融",
            "strategy_keys": ["right_side_trend"],
            "change_pct": 3.0,
            "close_position": 0.9,
            "amount_ratio_1_20": 1.5,
            "recommend_status": "ALLOW",
            "signal_status": "BUY_READY",
            "entry_price_high": 10.0,
            "stop_loss_price": 9.5,
        },
        market_risk_cap=0.0,
    )
    assert defensive["worth_trading"] is False
    assert defensive["suggested_position_pct"] == 0.0


def test_daily_pool_pv_only_row_marks_uncalibrated_watch():
    card = build_pool_decision_card(
        {
            "stock_code": "600519",
            "stock_name": "贵州茅台",
            "payload": {
                "change_pct": 3.2,
                "close_position": 0.85,
                "amount": 3.2e9,
                "main_net_inflow": 2.4e8,
            },
        }
    )
    assert card["logic"]["catalyst_status"] == "UNKNOWN"
    assert card["logic_price_match"]["status"] == "NO_LOGIC_ONLY_PV"
    assert card["verdict"] == "WATCH"
    assert card["worth_tracking"] is True
    assert card["worth_trading"] is False
    assert card["calibration_status"] == "UNCALIBRATED_PRIOR"
    assert card["suggested_position_pct"] == 0.0


def test_wecom_markdown_renders_decision_card_sections():
    prepared = {
        "identity": {
            "trade_date": "2026-12-10",
            "governance_run_uid": "g1",
            "analysis_run_uid": "a1",
            "build_sha": "31f839e2",
            "canonical_pool_sha256": "p1",
            "governance_result_sha256": "r1",
            "evidence_as_of": "2026-12-10 18:00:00",
            "knowledge_cutoff_at": "2026-12-10 18:00:00",
            "gate_hash": "h1",
            "delivery_status": "READY",
        },
        "ticket_total": 1,
        "run": {"dominant_regime": "BULL_TREND", "risk_asset_cap": 0.6},
        "gate": {"status": "WAITING_FOR_SESSION", "assessments": []},
        "items": [
            {
                "rank_no": 1,
                "stock_code": "000001",
                "stock_name": "平安银行",
                "primary_theme": "大金融",
                "strategy_keys": ["right_side_trend"],
                "change_pct": 2.8,
                "close_position": 0.85,
                "amount_ratio_1_20": 1.5,
                "action_plan": {"label": "模拟目标", "protective_stop": 9.5},
                "target": {"reference_price": 10.0, "stop_loss_price": 9.5, "target_bp": 500},
                "reasons": ["趋势确认"],
            }
        ],
    }
    md = build_final_pool_markdown(prepared)
    assert "- 逻辑：" in md
    assert "- 量价：" in md
    assert "- 逻辑与量价匹配：" in md
    assert "- 结论：" in md
    assert "- 建议仓位：" in md
    assert "- 触发条件：" in md
    assert "- 失效条件：" in md
    assert any("未校准先验" in line for line in format_decision_card_markdown(build_pool_decision_card(prepared["items"][0])))


def test_pool_decision_card_upgrades_to_calibrated_from_active_calibration_table():
    from server.trading_v3.calibration import CalibrationBucket, CalibrationTable

    table = CalibrationTable(
        strategy_key="right_side_trend",
        model_version="v3-test",
        dataset_hash="a" * 64,
        buckets=(
            CalibrationBucket(
                lower_score=0.5,
                upper_score=1.0,
                sample_count=35,
                expected_return_net_pct=2.4,
                q10_pct=-3.0,
                q50_pct=2.1,
                q90_pct=8.5,
                probability_positive=0.68,
                expected_mae_pct=-2.2,
                expected_mfe_pct=6.1,
                profit_factor=2.3,
                payoff_ratio=2.1,
            ),
        ),
    )
    item = {
        "stock_code": "000001",
        "stock_name": "平安银行",
        "primary_theme": "大金融",
        "strategy_keys": ["right_side_trend"],
        "raw_score": 0.78,
        "change_pct": 2.8,
        "close_position": 0.85,
        "amount_ratio_1_20": 1.5,
        "recommend_status": "ALLOW",
        "signal_status": "BUY_READY",
        "entry_price_high": 10.0,
        "stop_loss_price": 9.5,
    }
    uncalibrated = build_pool_decision_card(item, market_risk_cap=0.6)
    calibrated = build_pool_decision_card(item, market_risk_cap=0.6, calibrations={"right_side_trend": table})
    assert uncalibrated["calibration_status"] == "UNCALIBRATED_PRIOR"
    assert calibrated["calibration_status"] == "CALIBRATED"
    assert calibrated["suggested_position_pct"] > uncalibrated["suggested_position_pct"]
    assert "半凯利" in calibrated["position_sizing"]["reason"]
