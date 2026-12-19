"""Unit tests for the 2-year verified all-weather dual-engine alpha module."""

from server.engine.all_weather_alpha import evaluate_regime


def test_evaluate_regime_bear_cash_protect():
    a1, a2 = evaluate_regime(
        dict(
            eq_idx=880.1,
            eq_ma10=878.7,
            eq_ma20=865.7,
            eq_ma60=919.8,
            breadth=0.296,
            prev_breadth=0.500,
            breadth_3d=0.356,
        )
    )
    assert (a1, a2) == (False, False)


def test_evaluate_regime_icepoint_reversal_in_bear():
    a1, a2 = evaluate_regime(
        dict(
            eq_idx=850.0,
            eq_ma10=860.0,
            eq_ma20=880.0,
            eq_ma60=920.0,
            breadth=0.45,
            prev_breadth=0.16,
            breadth_3d=0.25,
        )
    )
    assert (a1, a2) == (False, True)


def test_evaluate_regime_bull_trend():
    a1, a2 = evaluate_regime(
        dict(
            eq_idx=1050.0,
            eq_ma10=1030.0,
            eq_ma20=1010.0,
            eq_ma60=980.0,
            breadth=0.58,
            prev_breadth=0.52,
            breadth_3d=0.55,
        )
    )
    assert (a1, a2) == (True, False)
