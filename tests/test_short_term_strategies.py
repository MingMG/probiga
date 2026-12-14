# -*- coding: utf-8 -*-
"""Deterministic tests for formal short-term strategies, honest OOS gating, and account cash API."""
from __future__ import annotations

from datetime import date, timedelta
import json

from fastapi import HTTPException
import pytest
from sqlalchemy import create_engine, text

from server.api.routers import hot_data
from server.common.account_cash import read_account_cash, write_account_cash
from server.engine.short_term_strategies import (
    BACKTEST_AUDITS_2026,
    CAPACITY_HUGGING_SPEC,
    LOW_CHASE_COIL_SPEC,
    PULLBACK_WEAK_TO_STRONG_SPEC,
    build_trailing_features,
    persist_short_term_strategy_pool,
    run_short_term_backtest,
    select_capacity_hugging_live,
    select_low_chase_coil_flow,
    select_pullback_weak_to_strong,
)


def _make_history(code: str, name: str, prices: list[tuple[str, float, float, float, float, float, float]]):
    """Build bar list: (date, open, high, low, close, change_pct, amount)."""
    bars = []
    for idx, (d, o, h, l, c, chg, amt) in enumerate(prices):
        pc = prices[idx - 1][4] if idx > 0 else round(c / (1.0 + chg / 100.0), 3)
        bars.append(
            {
                "stock_code": code,
                "short_name": name,
                "trade_date": d,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "pre_close": pc,
                "change_pct": chg,
                "amount": amt,
            }
        )
    return bars


def test_build_trailing_features_is_strictly_pit_and_selectors_differentiate_archetypes():
    days = [(date(2026, 11, 1) + timedelta(days=i)).isoformat() for i in range(12)]
    target = days[10]
    future = days[11]

    # 1) Low-chase coil + strong main flow (flat 10d, today +2.5%, amount 12e8, flow +2.2e8)
    coil_bars = [(d, 10.0, 10.1, 9.9, 10.0, 0.0, 9e8) for d in days[:10]]
    coil_bars.append((target, 10.05, 10.30, 10.02, 10.25, 2.5, 12e8))
    coil_bars.append((future, 99.0, 99.0, 99.0, 99.0, 99.0, 99e8))  # future MUST be ignored!

    # 2) Capacity hugging leader (10d +30%, today +7.2% surge > pullback band, amount 30e8, close near high)
    hug_bars = [(d, 10.0 + i * 0.3, 10.2 + i * 0.3, 9.9 + i * 0.3, 10.0 + i * 0.3, 2.5, 20e8) for i, d in enumerate(days[:10])]
    hug_bars.append((target, 13.0, 13.7, 12.95, 13.65, 7.2, 30e8))

    # 3) Break-board divergence (limit-up 2 days ago, today flat +1.0% with strong lower shadow)
    div_bars = [(d, 10.0, 10.1, 9.9, 10.0, 0.0, 9e8) for d in days[:8]]
    div_bars.append((days[8], 10.1, 11.0, 10.0, 11.0, 10.0, 15e8))
    div_bars.append((days[9], 11.1, 12.1, 11.0, 12.1, 10.0, 18e8))
    div_bars.append((target, 11.9, 12.4, 11.6, 12.22, 1.0, 16e8))

    history = {
        "600101": _make_history("600101", "温和吸筹", coil_bars),
        "000202": _make_history("000202", "容量抱团", hug_bars),
        "002303": _make_history("002303", "断板承接", div_bars),
    }
    flows = {"600101": 2.2e8, "000202": 3.5e8, "002303": 0.5e8}
    feats, mkt = build_trailing_features(history, target, flows)
    by_code = {f["stock_code"]: f for f in feats}
    assert by_code["600101"]["close"] == 10.25  # future 99.0 ignored!

    coil_picks = select_low_chase_coil_flow(feats, mkt)
    hug_picks = select_capacity_hugging_live(feats, mkt)
    div_picks = select_pullback_weak_to_strong(feats, mkt)

    assert [p["stock_code"] for p in coil_picks] == ["600101"]
    assert coil_picks[0]["live_eligible"] is True
    assert [p["stock_code"] for p in hug_picks] == ["000202"]
    assert [p["stock_code"] for p in div_picks] == ["002303"]


def test_backtest_models_t1_open_fills_limit_up_unfillable_and_fees():
    sessions = [(date(2026, 8, 1) + timedelta(days=i)).isoformat() for i in range(18)]
    bars_by_day: dict[str, dict[str, dict]] = {}
    flows_by_day: dict[str, dict[str, float]] = {}

    for idx, d in enumerate(sessions):
        bars_by_day[d] = {}
        flows_by_day[d] = {}
        # Stock A: triggers coil on day 10, opens +1% on day 11 (fillable), rises cleanly, exits by TIME_EXIT on day 17 open
        if idx < 10:
            c = 10.0
            bars_by_day[d]["600010"] = {"short_name": "可成交股", "open": 10.0, "high": 10.1, "low": 9.9, "close": c, "pre_close": 10.0, "change_pct": 0.0, "amount": 10e8, "volume": 1e6}
        elif idx == 10:
            bars_by_day[d]["600010"] = {"short_name": "可成交股", "open": 10.0, "high": 10.3, "low": 10.0, "close": 10.25, "pre_close": 10.0, "change_pct": 2.5, "amount": 12e8, "volume": 1.2e6}
            flows_by_day[d]["600010"] = 2.5e8
        else:
            px = round(10.35 + (idx - 11) * 0.2, 2)
            bars_by_day[d]["600010"] = {"short_name": "可成交股", "open": px, "high": px + 0.15, "low": px - 0.1, "close": px + 0.05, "pre_close": px - 0.1, "change_pct": 1.5, "amount": 12e8, "volume": 1.2e6}

        # Stock B: triggers coil on day 10, but opens ONE-WORD LIMIT-UP on day 11 (unfillable!)
        if idx < 10:
            bars_by_day[d]["600020"] = {"short_name": "一字买不到", "open": 10.0, "high": 10.1, "low": 9.9, "close": 10.0, "pre_close": 10.0, "change_pct": 0.0, "amount": 10e8, "volume": 1e6}
        elif idx == 10:
            bars_by_day[d]["600020"] = {"short_name": "一字买不到", "open": 10.0, "high": 10.3, "low": 10.0, "close": 10.25, "pre_close": 10.0, "change_pct": 2.5, "amount": 15e8, "volume": 1.5e6}
            flows_by_day[d]["600020"] = 3.0e8
        elif idx == 11:
            bars_by_day[d]["600020"] = {"short_name": "一字买不到", "open": 11.28, "high": 11.28, "low": 11.28, "close": 11.28, "pre_close": 10.25, "change_pct": 10.05, "amount": 2e8, "volume": 1.8e5}
        else:
            bars_by_day[d]["600020"] = {"short_name": "一字买不到", "open": 11.3, "high": 11.5, "low": 11.2, "close": 11.4, "pre_close": 11.28, "change_pct": 1.0, "amount": 10e8, "volume": 9e5}

    res = run_short_term_backtest(
        LOW_CHASE_COIL_SPEC,
        sessions,
        bars_by_day,
        flows_by_day=flows_by_day,
        evaluation_start=sessions[10],
    )
    assert res["unfilled_limit_up"] >= 1
    assert res["trade_count"] == 1
    t = res["recent_trades"][0]
    assert t["stock_code"] == "600010"
    assert t["entry_date"] == sessions[11]
    assert t["exit_reason"] == "TIME_EXIT"
    assert t["net_pnl_cny"] > 0


def test_persist_short_term_strategy_pool_enforces_honest_oos_gate_and_varchar_limits():
    assert LOW_CHASE_COIL_SPEC.live_eligible is True
    assert CAPACITY_HUGGING_SPEC.live_eligible is False
    assert PULLBACK_WEAK_TO_STRONG_SPEC.live_eligible is False
    assert BACKTEST_AUDITS_2026["capacity_hugging_live"]["oos_net_return_pct"] < 0
    assert BACKTEST_AUDITS_2026["pullback_weak_to_strong"]["oos_net_return_pct"] < 0
    assert BACKTEST_AUDITS_2026["low_chase_coil_flow"]["oos_net_return_pct"] > 0

    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.exec_driver_sql(
            """
            CREATE TABLE st_screener_candidate_pool (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                stock_code TEXT NOT NULL,
                stock_name TEXT NOT NULL,
                source TEXT NOT NULL,
                screen_name TEXT NOT NULL,
                score REAL,
                as_of_date TEXT,
                status TEXT NOT NULL,
                reason TEXT,
                payload_json TEXT,
                UNIQUE (stock_code, source, as_of_date)
            )
            """
        )
        # Pre-existing daily_pool row for same stock MUST NOT collide or be deleted!
        conn.exec_driver_sql(
            "INSERT INTO st_screener_candidate_pool (stock_code, stock_name, source, screen_name, score, as_of_date, status, reason, payload_json) "
            "VALUES ('300124', '汇川技术', 'daily_pool', 'close_strength_liquidity', 0.69, '2026-12-14', 'PUBLISHED', 'daily', '{}')"
        )

    candidates = [
        {"strategy_key": "low_chase_coil_flow", "stock_code": "300124", "stock_name": "汇川技术", "score": 0.78, "reason": "低位吸筹"},
        # Even if caller passes live_eligible=True on a failed strategy, spec gate MUST force BACKTEST_WATCH!
        {"strategy_key": "capacity_hugging_live", "stock_code": "000158", "stock_name": "常山北明", "score": 0.91, "reason": "抱团", "live_eligible": True},
        {"strategy_key": "pullback_weak_to_strong", "stock_code": "000158", "stock_name": "常山北明", "score": 0.72, "reason": "分歧", "live_eligible": True},
    ]
    r1 = persist_short_term_strategy_pool(eng, run_uid="run1", pool_date="2026-12-14", data_date="2026-12-14", candidates=candidates)
    r2 = persist_short_term_strategy_pool(eng, run_uid="run2", pool_date="2026-12-14", data_date="2026-12-14", candidates=candidates)
    assert r1["published_count"] == 1 and r1["watch_only_count"] == 2
    assert r2["published_count"] == 1 and r2["watch_only_count"] == 2

    with eng.connect() as conn:
        rows = conn.execute(
            text("SELECT stock_code, source, status, payload_json FROM st_screener_candidate_pool ORDER BY source, stock_code")
        ).fetchall()
    by_src = {(r[0], r[1]): (r[2], json.loads(r[3])) for r in rows}
    assert by_src[("300124", "daily_pool")][0] == "PUBLISHED"
    assert by_src[("300124", "low_chase_coil_flow")][0] == "PUBLISHED"
    assert by_src[("000158", "capacity_hugging_live")][0] == "BACKTEST_WATCH"
    assert by_src[("000158", "pullback_weak_to_strong")][0] == "BACKTEST_WATCH"
    for (_c, src), (status, payload) in by_src.items():
        assert len(src) <= 40
        assert len(status) <= 20
        if src == "capacity_hugging_live":
            assert payload["live_eligible"] is False
            assert payload["backtest_audit"]["oos_net_return_pct"] == BACKTEST_AUDITS_2026["capacity_hugging_live"]["oos_net_return_pct"]


def test_account_cash_zero_ddl_file_and_api_roundtrip(tmp_path, monkeypatch):
    cash_file = tmp_path / "portfolio_account_cash.json"
    monkeypatch.delenv("PROBIGA_ACCOUNT_CASH", raising=False)
    monkeypatch.setenv("PROBIGA_ACCOUNT_CASH_PATH", str(cash_file))

    assert read_account_cash()["available_cash_yuan"] is None
    assert hot_data.portfolio_get_cash()["available_cash_yuan"] is None

    saved = hot_data.portfolio_set_cash(hot_data.PortfolioCashUpdate(available_cash_yuan=47200.5, note="东财收盘"))
    assert saved["status"] == "ok"
    assert saved["available_cash_yuan"] == 47200.5
    assert saved["source"] == "file"
    assert hot_data.portfolio_get_cash()["available_cash_yuan"] == 47200.5

    # Env override takes precedence when set
    monkeypatch.setenv("PROBIGA_ACCOUNT_CASH", "88000")
    assert read_account_cash()["available_cash_yuan"] == 88000.0
    assert read_account_cash()["source"] == "env"
    monkeypatch.delenv("PROBIGA_ACCOUNT_CASH", raising=False)

    # Negative values rejected with HTTP 400
    with pytest.raises(HTTPException) as exc:
        hot_data.portfolio_set_cash(hot_data.PortfolioCashUpdate(available_cash_yuan=-100))
    assert exc.value.status_code == 400

    # Clear cash via None
    cleared = write_account_cash(None)
    assert cleared["available_cash_yuan"] is None
    assert not cash_file.exists()


def test_account_cash_prefers_data_acceptance_root_over_immutable_release_dir(tmp_path, monkeypatch):
    from server.common import account_cash

    monkeypatch.delenv("PROBIGA_ACCOUNT_CASH", raising=False)
    monkeypatch.delenv("PROBIGA_ACCOUNT_CASH_PATH", raising=False)
    monkeypatch.setenv("PROBIGA_DATA_ACCEPTANCE_ROOT", str(tmp_path))

    saved = write_account_cash(47200.0, note="prod_writable")
    expected_file = tmp_path / "portfolio_account_cash.json"
    assert expected_file.is_file()
    assert saved["available_cash_yuan"] == 47200.0
    assert read_account_cash()["available_cash_yuan"] == 47200.0
    assert account_cash._cash_path() == expected_file
