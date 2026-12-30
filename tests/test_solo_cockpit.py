"""Unit tests for the solo-trader A-share cockpit & holding guard engine."""

from server.engine.solo_cockpit import BACKTEST_SCORECARD_2Y, diagnose_holding_bar, evaluate_auction_light


def test_diagnose_holding_limit_up_locks():
    r = diagnose_holding_bar(
        close=14.32, open_px=13.20, high=14.32, change_pct=9.98,
        ma5=12.65, ma20=11.98, vol_ratio_5d=4.46, turnover_ratio=10.94,
    )
    assert r["state"] == "HOLD_ACCELERATE"
    assert r["severity"] == "safe"


def test_diagnose_holding_high_open_low_close_alerts():
    r = diagnose_holding_bar(
        close=10.00, open_px=10.50, high=10.60, change_pct=-1.0,
        ma5=10.10, ma20=9.80, vol_ratio_5d=2.8, turnover_ratio=12.0,
    )
    assert r["state"] == "WARN_REDUCE_T0"
    assert r["severity"] == "danger"
    assert any("高开低走" in a for a in r["alerts"])


def test_diagnose_holding_dead_hold_below_ma20():
    r = diagnose_holding_bar(
        close=17.80, open_px=18.00, high=18.10, change_pct=-1.1,
        ma5=18.25, ma20=18.27, vol_ratio_5d=0.60, turnover_ratio=0.55,
    )
    assert r["state"] == "RISK_DEAD_HOLD"
    assert r["severity"] == "danger"


def test_diagnose_holding_healthy_shrink_vol_pullback():
    r = diagnose_holding_bar(
        close=56.62, open_px=56.80, high=57.10, change_pct=-0.61,
        ma5=57.04, ma20=55.06, vol_ratio_5d=0.63, turnover_ratio=0.81,
    )
    assert r["state"] == "HOLD_HEALTHY"
    assert r["severity"] == "safe"


def test_auction_light_rules():
    assert evaluate_auction_light(track="DRAGON", prev_close=10.0, live_open=10.3, live_price=10.3, is_same_day_live=True)["code"] == "GREEN"
    assert evaluate_auction_light(track="DRAGON", prev_close=10.0, live_open=9.7, live_price=9.7, is_same_day_live=True)["code"] == "RED"
    assert evaluate_auction_light(track="PULLBACK", prev_close=10.0, live_open=10.1, live_price=10.1, is_same_day_live=True)["code"] == "GREEN"
    assert evaluate_auction_light(track="PULLBACK", prev_close=10.0, live_open=10.5, live_price=10.5, is_same_day_live=True)["code"] == "RED"
    assert evaluate_auction_light(track="DRAGON", prev_close=10.0, live_open=None, live_price=None, is_same_day_live=False)["code"] == "STANDBY"
    # Verified mode aligns strictly with verified_strategy.auction_gate [-3.5%, +4.0%)
    assert evaluate_auction_light(track="DRAGON", prev_close=10.0, live_open=10.45, live_price=10.45, is_same_day_live=True, verified=True)["code"] == "RED"
    assert evaluate_auction_light(track="DRAGON", prev_close=10.0, live_open=9.80, live_price=9.80, is_same_day_live=True, verified=True)["code"] == "GREEN"


def test_backtest_scorecard_2y_contains_verified_and_retired():
    rows = BACKTEST_SCORECARD_2Y["rows"]
    keys = {r["key"] for r in rows}
    assert {"planb_max2_5w_verified", "retired_raw_pb", "benchmark_eq_a"} <= keys
    assert BACKTEST_SCORECARD_2Y["trading_days"] >= 240


def test_atr_sizing_scales_with_volatility_and_governor():
    from server.engine.solo_risk_guard import compute_atr_sizing

    high_vol = compute_atr_sizing([11.5] * 20, [9.5] * 20, [10.0] * 20, hard_stop=9.4, max_risk_pct=1.2, max_single_pct=15.0)
    low_vol = compute_atr_sizing([10.2] * 20, [9.9] * 20, [10.0] * 20, hard_stop=9.6, max_risk_pct=1.2, max_single_pct=15.0)
    assert low_vol["rec_pos_pct"] > high_vol["rec_pos_pct"]
    halved = compute_atr_sizing([10.2] * 20, [9.9] * 20, [10.0] * 20, hard_stop=9.6, max_risk_pct=1.2, max_single_pct=15.0, governor_scale=0.5)
    assert halved["rec_pos_pct"] <= low_vol["rec_pos_pct"]
