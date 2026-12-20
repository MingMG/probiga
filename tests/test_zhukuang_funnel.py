# -*- coding: utf-8 -*-
"""Deterministic unit tests for standalone Zhukuang Blind Trend Funnel engine."""
from __future__ import annotations

from datetime import date, timedelta
import numpy as np
import pytest

from server.engine.zhukuang_funnel import (
    MarketHistoryPanel,
    SectorCausalTracker,
    _compute_causal_adjusted_prices,
    _normalize_turnover_matrix,
    analyze_resonance,
    build_cold_pool,
    compute_causal_indicators,
    compute_reverse_sort_review,
    run_blind_funnel,
    run_single_day_funnel,
    select_focus_4d,
)
from tools.backtest_zhukuang_funnel import (
    _classify_next_day_entry,
    evaluate_admission_gates,
)


def _make_synthetic_panel(
    n_days: int = 420,
    n_stocks: int = 12,
    *,
    perturb_future_after: int | None = None,
) -> MarketHistoryPanel:
    """Create a realistic synthetic multi-year trading panel (weekdays only)."""
    dates: list[str] = []
    cur = date(2024, 1, 2)
    while len(dates) < n_days:
        if cur.weekday() < 5:
            dates.append(cur.isoformat())
        cur += timedelta(days=1)

    codes = [f"0000{i:02d}" if i < 9 else f"3000{i:02d}" for i in range(n_stocks)]
    code_to_idx = {c: i for i, c in enumerate(codes)}
    t_len = len(dates)

    raw_o = np.zeros((t_len, n_stocks), dtype=np.float64)
    raw_h = np.zeros((t_len, n_stocks), dtype=np.float64)
    raw_l = np.zeros((t_len, n_stocks), dtype=np.float64)
    raw_c = np.zeros((t_len, n_stocks), dtype=np.float64)
    pre_c = np.zeros((t_len, n_stocks), dtype=np.float64)
    chg = np.zeros((t_len, n_stocks), dtype=np.float64)
    vol = np.full((t_len, n_stocks), 1_000_000.0, dtype=np.float64)
    amt = np.full((t_len, n_stocks), 2.5e8, dtype=np.float64)
    turn_raw = np.full((t_len, n_stocks), 1.5, dtype=np.float64)  # 1.5%
    is_st = np.zeros((t_len, n_stocks), dtype=bool)
    flow_net = np.full((t_len, n_stocks), 1.5e7, dtype=np.float64)

    for s in range(n_stocks):
        # First 250 days: gentle down-then-base so 3-year high is higher than current (mid-low pos <= 0.65)
        prices = np.empty(t_len, dtype=np.float64)
        for t in range(t_len):
            if t < 60:
                prices[t] = 20.0 - 0.12 * t  # high peak at 20.0 -> down to 12.8
            elif t < 320:
                prices[t] = 10.0 + 0.004 * (t - 60)  # long base around 10..11
            else:
                # Steady gentle uptrend from 11 -> ~14.5 (monthly pos ~0.45, above WMA10/20 & MA20)
                prices[t] = 11.0 + 0.032 * (t - 320) + 0.01 * s

        # Inject one clean limit-up 40 days ago so stock enters Cold Pool
        lu_day = t_len - 40
        if lu_day > 0:
            prices[lu_day:] *= 1.10

        # Inject a clean 3-day shrink-volume pullback onto rising MA20 right at t_eval=400 (t_len-20)
        t_eval_pb = t_len - 20
        prices[t_eval_pb - 2] = prices[t_eval_pb - 3] * 0.99
        prices[t_eval_pb - 1] = prices[t_eval_pb - 2] * 0.988
        prices[t_eval_pb] = prices[t_eval_pb - 1] * 0.992

        for t in range(t_len):
            c = prices[t]
            pc = prices[t - 1] if t > 0 else c
            # Simulate a 2-for-1 stock split on day 200 for stock 0
            if s == 0 and t >= 200:
                c_raw = c * 0.5
                pc_raw = pc * 0.5 if t > 200 else pc * 0.5
            else:
                c_raw = c
                pc_raw = pc
            raw_c[t, s] = c_raw
            pre_c[t, s] = pc_raw
            raw_o[t, s] = c_raw * 1.003
            raw_h[t, s] = c_raw * 1.008
            raw_l[t, s] = c_raw * 0.992
            chg[t, s] = (c_raw / pc_raw - 1.0) * 100.0 if pc_raw > 0 else 0.0

        # Ensure exact limit-up pct on lu_day
        if lu_day > 0:
            chg[lu_day, s] = 20.0 if codes[s].startswith("30") else 10.0

        # Shrink volume (0.65x) on target test day (squat pullback!)
        vol[t_eval_pb, s] = 650_000.0
        vol[t_len - 1, s] = 650_000.0

    # Make stock 1 ST, stock 2 hyper-speculative >3 limit-ups妖股, stock 3 low liquidity, stock 9 volume-chasing spike
    is_st[:, 1] = True
    chg[t_len - 60 : t_len - 55, 2] = 10.0  # 5 limit-ups in 120d -> excluded from clean Cold Pool
    amt[:, 3] = 2.0e7  # 2000万 < 8000万
    vol[t_len - 20, 9] = 2_200_000.0  # volume expansion -> rejected by shrink-vol squat filter
    chg[t_len - 20, 9] = 4.5

    # Optional future perturbation strictly AFTER `perturb_future_after` to prove zero look-ahead
    if perturb_future_after is not None and perturb_future_after + 1 < t_len:
        raw_c[perturb_future_after + 1 :, :] *= 3.5
        raw_h[perturb_future_after + 1 :, :] *= 4.0
        raw_l[perturb_future_after + 1 :, :] *= 0.2
        chg[perturb_future_after + 1 :, :] = 9.9
        vol[perturb_future_after + 1 :, :] *= 9.0

    traded = np.isfinite(raw_c) & (raw_c > 0) & (vol > 0)
    turn_pct = _normalize_turnover_matrix(turn_raw, traded)
    float_cap_yi = amt / (turn_pct / 100.0) / 1e8
    adj_o, adj_h, adj_l, adj_c = _compute_causal_adjusted_prices(
        raw_o, raw_h, raw_l, raw_c, pre_c, traded
    )

    # Assign stocks 0,4,5,6,7 to same thematic sector "半导体设备"
    stock_sectors = {}
    sector_members: dict[str, list[int]] = {"半导体设备": [], "机器人": []}
    for i, c in enumerate(codes):
        if i in {0, 4, 5, 6, 7}:
            stock_sectors[c] = ["半导体设备"]
            sector_members["半导体设备"].append(i)
        else:
            stock_sectors[c] = ["机器人"]
            sector_members["机器人"].append(i)

    panel = MarketHistoryPanel(
        dates=dates,
        codes=codes,
        code_to_idx=code_to_idx,
        is_20cm=np.asarray([c.startswith(("30", "68")) for c in codes], dtype=bool),
        raw_open=raw_o,
        raw_high=raw_h,
        raw_low=raw_l,
        raw_close=raw_c,
        pre_close=pre_c,
        change_pct=chg,
        volume=vol,
        amount=amt,
        turnover_pct=turn_pct,
        adj_open=adj_o,
        adj_high=adj_h,
        adj_low=adj_l,
        adj_close=adj_c,
        is_st=is_st,
        traded=traded,
        float_cap_yi=float_cap_yi,
        flow_net=flow_net,
        names_by_code={c: f"测试股{i}" for i, c in enumerate(codes)},
        risk_notice_dates={codes[8]: [dates[t_len - 25]]},  # stock 8 has recent risk notice
        stock_sectors=stock_sectors,
        stock_industry={c: "电子" for c in codes},
        sector_members=sector_members,
    )
    return compute_causal_indicators(panel)


def test_strict_zero_lookahead_invariance():
    """Perturbing all bars after day t must NOT change ANY output on day t."""
    t_eval = 400
    p_base = _make_synthetic_panel(n_days=420, perturb_future_after=None)
    p_pert = _make_synthetic_panel(n_days=420, perturb_future_after=t_eval)

    cp_base = build_cold_pool(p_base, t_eval)
    cp_pert = build_cold_pool(p_pert, t_eval)
    assert cp_base["codes"] == cp_pert["codes"]

    out_base = run_single_day_funnel(
        p_base, t_eval, cp_base, [], SectorCausalTracker(p_base)
    )
    out_pert = run_single_day_funnel(
        p_pert, t_eval, cp_pert, [], SectorCausalTracker(p_pert)
    )
    assert out_base["backup"] == out_pert["backup"]
    assert out_base["focus"] == out_pert["focus"]
    assert out_base["market_gate"] == out_pert["market_gate"]
    assert out_base["reverse_sort_review"] == out_pert["reverse_sort_review"]


def test_cold_pool_and_blind_funnel_exclusions_and_daily_reset():
    """ST, low-liquidity, recent risk-notice, and accelerated vertical spikes are excluded; daily reset has no anchor."""
    t_eval = 400
    panel = _make_synthetic_panel(n_days=420)
    cp = build_cold_pool(panel, t_eval)
    cp_codes = set(cp["codes"])
    assert panel.codes[1] not in cp_codes  # ST excluded
    assert panel.codes[2] not in cp_codes  # >3 limit-up妖股 excluded from clean Cold Pool
    assert panel.codes[3] not in cp_codes  # low liquidity (<8000万) excluded
    assert panel.codes[8] not in cp_codes  # recent 30d risk notice excluded
    assert panel.codes[0] in cp_codes      # clean recognizable stock (even with historical 2:1 split!)

    funnel = run_blind_funnel(panel, t_eval, cp["indices"])
    backup_codes = {b["stock_code"] for b in funnel["backup"]}
    assert panel.codes[9] not in backup_codes  # volume-expansion chase rejected by squat filter
    assert panel.codes[0] in backup_codes      # split-adjusted shrink-vol pullback passes cleanly

    # Daily reset check: blind funnel output must be identical regardless of prior history
    tracker = SectorCausalTracker(panel)
    out_no_hist = run_single_day_funnel(panel, t_eval, cp, [], tracker)
    out_with_hist = run_single_day_funnel(panel, t_eval, cp, [[panel.codes[4], panel.codes[5]]], tracker)
    assert [b["stock_code"] for b in out_no_hist["backup"]] == [b["stock_code"] for b in out_with_hist["backup"]]
    assert [b["health_score"] for b in out_no_hist["backup"]] == [b["health_score"] for b in out_with_hist["backup"]]
    # Vertical repeat tracking SHOULD record the repeated hits in resonance
    assert out_with_hist["resonance"]["persistent_cores"]


def test_turnover_normalization_2025_fraction_vs_2026_percent():
    """2025 fraction turnover (0.015) and 2026 percent turnover (1.5) normalize to identical 1.5%."""
    tr = np.ones((2, 4), dtype=bool)
    raw = np.array([[0.005, 0.015, 0.025, 0.035], [0.5, 1.5, 2.5, 3.5]], dtype=np.float64)
    norm = _normalize_turnover_matrix(raw, tr)
    np.testing.assert_allclose(norm[0], norm[1], rtol=1e-6)


def test_reverse_sort_modes_and_unfillable_veto():
    """Reverse-sort switches cleanly between broad rally & broad selloff; chase/ZT opens are vetoed."""
    panel = _make_synthetic_panel(n_days=420)
    t_eval = 400
    all_idx = list(range(len(panel.codes)))

    # Force broad rally (>80% up) with stock 4 gently pulling back onto MA10 on shrink vol
    panel.change_pct[t_eval, :] = 2.0
    panel.change_pct[t_eval, 4] = -1.8
    panel.vol_ratio_5d[t_eval, 4] = 0.72
    panel.adj_close[t_eval, 4] = max(panel.ma10[t_eval, 4], panel.ma20[t_eval, 4]) * 1.005
    rev_rally = compute_reverse_sort_review(panel, t_eval, all_idx)
    assert rev_rally["mode"] == "BROAD_RALLY"
    assert any(x["stock_code"] == panel.codes[4] for x in rev_rally["pullback_top"])
    assert rev_rally["resilient_top"] == []

    # Force broad selloff (<=30% up) with stock 5 resilient green
    panel.change_pct[t_eval, :] = -3.0
    panel.change_pct[t_eval, 5] = 2.4
    panel.vol_ratio_5d[t_eval, 5] = 1.25
    rev_drop = compute_reverse_sort_review(panel, t_eval, all_idx)
    assert rev_drop["mode"] == "BROAD_SELLOFF"
    assert any(x["stock_code"] == panel.codes[5] for x in rev_drop["resilient_top"])
    assert rev_drop["pullback_top"] == []

    # Test next-day unfillable / chase veto classification
    # 1) One-word ZT on 10cm stock 0
    pc = panel.pre_close[t_eval + 1, 0]
    panel.raw_open[t_eval + 1, 0] = pc * 1.10
    panel.raw_high[t_eval + 1, 0] = pc * 1.10
    panel.raw_low[t_eval + 1, 0] = pc * 1.10
    st_zt, _, _, _ = _classify_next_day_entry(panel, t_eval, 0)
    assert st_zt == "ONE_WORD_ZT"

    # 2) Open chase >= +5% on 10cm stock 4
    pc4 = panel.pre_close[t_eval + 1, 4]
    panel.raw_open[t_eval + 1, 4] = pc4 * 1.06
    panel.raw_low[t_eval + 1, 4] = pc4 * 1.03
    st_chase, _, _, _ = _classify_next_day_entry(panel, t_eval, 4)
    assert st_chase == "OPEN_CHASE_VETO"

    # 3) Clean fillable open +1.0% on stock 5
    pc5 = panel.pre_close[t_eval + 1, 5]
    panel.raw_open[t_eval + 1, 5] = pc5 * 1.01
    st_ok, open_pct, ao, _ = _classify_next_day_entry(panel, t_eval, 5)
    assert st_ok == "FILLABLE_OPEN"
    assert open_pct == pytest.approx(1.0, abs=0.05)
    assert ao is not None


def test_admission_gate_evaluator():
    """Verify all 4 OOS hard gates must pass for PASS verdict."""
    passing_oos = {
        "signal_counts": {"fillable_open": 85},
        "forward_fillable": {
            "5d": {"mean_pct": 1.2, "excess_pct": 0.6},
            "10d": {"mean_pct": 2.1, "excess_pct": 1.0},
        },
        "portfolio": {"win_rate_pct": 52.0, "profit_loss_ratio": 1.4, "max_drawdown_pct": -9.5, "closed_trades": 60},
    }
    assert evaluate_admission_gates(passing_oos)["passed"] is True

    failing_oos = {
        "signal_counts": {"fillable_open": 85},
        "forward_fillable": {
            "5d": {"mean_pct": -0.4, "excess_pct": -0.9},
            "10d": {"mean_pct": -0.8, "excess_pct": -1.5},
        },
        "portfolio": {"win_rate_pct": 44.0, "profit_loss_ratio": 1.1, "max_drawdown_pct": -18.0, "closed_trades": 60},
    }
    res = evaluate_admission_gates(failing_oos)
    assert res["passed"] is False
    assert res["verdict"] == "FAIL"


def test_zhukuang_api_route_and_paper_scorecard(monkeypatch):
    """GET /api/strategy-center/zhukuang-funnel serves persisted view & paper scorecard read-only."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from sqlalchemy import create_engine, text
    from sqlalchemy.pool import StaticPool

    from server.api.routers import strategy_center as sc_router
    from server.engine.market_truth import _kv_write
    from server.engine.zhukuang_funnel import (
        COLD_POOL_KEY,
        FUNNEL_DAILY_KEY,
        SCHEMA,
        update_zhukuang_paper_scorecard,
    )

    eng = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with eng.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE st_strategy_center_config ("
                "strategy_key TEXT PRIMARY KEY, enabled INTEGER, base_weight REAL, "
                "config_json TEXT, version INTEGER, updated_by TEXT, updated_at TEXT)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE sm_stock_kline ("
                "stock_code TEXT, short_name TEXT, trade_date TEXT, k_type INTEGER, adjust_type INTEGER, "
                "open REAL, high REAL, low REAL, close REAL, pre_close REAL, change_pct REAL, volume REAL)"
            )
        )
        # Insert 3 trading days for 000001
        for td, op, hi, lo, cl, pc, pct in [
            ("2026-12-16", 10.0, 10.2, 9.9, 10.0, 10.1, -1.0),
            ("2026-12-17", 10.05, 10.4, 10.0, 10.3, 10.0, 3.0),
            ("2026-12-18", 10.3, 10.7, 10.25, 10.6, 10.3, 2.91),
        ]:
            conn.execute(
                text(
                    "INSERT INTO sm_stock_kline VALUES "
                    "('000001','平安银行',:td,1,0,:op,:hi,:lo,:cl,:pc,:pct,100000)"
                ),
                {"td": td, "op": op, "hi": hi, "lo": lo, "cl": cl, "pc": pc, "pct": pct},
            )

    _kv_write(
        eng,
        COLD_POOL_KEY,
        {"schema": SCHEMA, "refreshed_date": "2026-12-16", "size": 1, "codes": ["000001"]},
        updated_by="test",
    )
    _kv_write(
        eng,
        FUNNEL_DAILY_KEY,
        {
            "schema": SCHEMA,
            "latest_date": "2026-12-16",
            "by_date": {
                "2026-12-16": {
                    "trade_date": "2026-12-16",
                    "cold_pool_size": 1,
                    "market_gate": {"light": "GREEN", "no_trade": False, "strategy_position_cap_pct": 45.0},
                    "funnel_counts": {"cold_pool": 1, "pass_daily": 1, "pass_weekly": 1, "pass_monthly": 1, "backup": 1},
                    "reverse_sort_review": {"mode": "NORMAL_DIVERGENCE", "pullback_top": [], "resilient_top": []},
                    "resonance": {"mainline_resonance_count": 0, "resonance_sectors": [], "persistent_cores": []},
                    "backup": [{"stock_code": "000001", "stock_name": "平安银行"}],
                    "focus": [{"stock_code": "000001", "stock_name": "平安银行", "score_4d": 76.0, "primary_sector": "银行"}],
                }
            },
        },
        updated_by="test",
    )

    sc = update_zhukuang_paper_scorecard(eng, as_of_date="2026-12-18", persist=True)
    assert sc["wecom_push_enabled"] is False
    assert sc["tracked_days"] == 1
    assert sc["fillable_signals"] == 1
    assert sc["horizons_fillable"]["1d"]["n"] == 1
    assert sc["horizons_fillable"]["1d"]["mean_pct"] > 5.0  # 10.6 / 10.05 - 1 - 0.15%

    monkeypatch.setattr(sc_router, "get_engine", lambda: eng)
    app = FastAPI()
    app.include_router(sc_router.router, prefix="/api")
    client = TestClient(app)
    resp = client.get("/api/strategy-center/zhukuang-funnel")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["mode"] == "PAPER_TRACKING_ONLY"
    assert body["wecom_push_enabled"] is False
    assert body["trade_date"] == "2026-12-16"
    assert body["scorecard"]["tracked_days"] == 1
    eng.dispose()
