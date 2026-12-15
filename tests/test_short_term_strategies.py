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
    MIDCAP_FIRST_BOARD_SPEC,
    PULLBACK_WEAK_TO_STRONG_SPEC,
    build_trailing_features,
    persist_short_term_strategy_pool,
    run_short_term_backtest,
    select_capacity_hugging_live,
    select_low_chase_coil_flow,
    select_midcap_first_board_relay,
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


def test_midcap_first_board_relay_selector_excludes_mega_oneword_secondboard_and_banks():
    days = [(date(2026, 11, 1) + timedelta(days=i)).isoformat() for i in range(11)]
    target = days[-1]

    # 1) Valid midcap non-one-word first limit-up (3.5亿, robotics/auto parts)
    valid_bars = [(d, 10.0, 10.2, 9.9, 10.0, 0.0, 1.8e8) for d in days[:-1]]
    valid_bars.append((target, 10.1, 11.0, 10.0, 11.0, 10.0, 3.5e8))

    # 2) Over-cap > 7亿 -> excluded
    overcap_bars = [(d, 10.0, 10.2, 9.9, 10.0, 0.0, 4.0e8) for d in days[:-1]]
    overcap_bars.append((target, 10.1, 11.0, 10.0, 11.0, 10.0, 9.5e8))

    # 3) One-word limit-up -> excluded
    oneword_bars = [(d, 10.0, 10.2, 9.9, 10.0, 0.0, 2.0e8) for d in days[:-1]]
    oneword_bars.append((target, 11.0, 11.0, 11.0, 11.0, 10.0, 3.0e8))

    # 4) 2nd board (already had limit-up 2 days ago) -> excluded
    second_bars = [(d, 10.0, 10.2, 9.9, 10.0, 0.0, 2.0e8) for d in days[:-3]]
    second_bars.append((days[-3], 10.1, 11.0, 10.0, 11.0, 10.0, 3.0e8))
    second_bars.append((days[-2], 11.0, 11.2, 10.8, 11.0, 0.0, 3.0e8))
    second_bars.append((target, 11.1, 12.1, 11.0, 12.1, 10.0, 3.5e8))

    # 5) Defensive turtle bank/utility -> excluded
    bank_bars = [(d, 6.0, 6.1, 5.9, 6.0, 0.0, 2.0e8) for d in days[:-1]]
    bank_bars.append((target, 6.05, 6.60, 6.02, 6.60, 10.0, 4.0e8))

    history = {
        "002555": _make_history("002555", "机器人精工", valid_bars),
        "002666": _make_history("002666", "超大成交首板", overcap_bars),
        "002777": _make_history("002777", "一字首板", oneword_bars),
        "002888": _make_history("002888", "连板二板", second_bars),
        "601398": _make_history("601398", "某城商银行", bank_bars),
    }
    ind_map = {
        "002555": "自动化设备",
        "002666": "自动化设备",
        "601398": "城商行",
    }
    feats, mkt = build_trailing_features(history, target, industry_by_code=ind_map)
    picks = select_midcap_first_board_relay(feats, mkt)
    assert [p["stock_code"] for p in picks] == ["002555"]
    assert picks[0]["live_eligible"] is True
    assert picks[0]["industry_name"] == "自动化设备"
    assert MIDCAP_FIRST_BOARD_SPEC.live_eligible is True
    assert BACKTEST_AUDITS_2026["midcap_first_board_relay"]["oos_net_return_pct"] > 0


def test_midcap_first_board_backtest_rides_consecutive_limit_ups_and_filters_open_band():
    sessions = [(date(2026, 8, 1) + timedelta(days=i)).isoformat() for i in range(18)]
    bars_by_day: dict[str, dict[str, dict]] = {d: {} for d in sessions}

    for idx, d in enumerate(sessions):
        # Stock A (002100): first limit-up on day 10 (3.5亿), opens +2.0% on day 11 -> fills,
        # seals limit-up on day 13 & day 14 (rides past max_holding_days=3!), breaks board on day 15 -> exits day 16 open!
        if idx < 10:
            bars_by_day[d]["002100"] = {"short_name": "连板先锋", "open": 10.0, "high": 10.1, "low": 9.9, "close": 10.0, "pre_close": 10.0, "change_pct": 0.0, "amount": 2.0e8, "volume": 2e5}
        elif idx == 10:
            bars_by_day[d]["002100"] = {"short_name": "连板先锋", "open": 10.1, "high": 11.0, "low": 10.0, "close": 11.0, "pre_close": 10.0, "change_pct": 10.0, "amount": 3.5e8, "volume": 3.2e5}
        elif idx == 11:
            bars_by_day[d]["002100"] = {"short_name": "连板先锋", "open": 11.22, "high": 11.8, "low": 11.1, "close": 11.6, "pre_close": 11.0, "change_pct": 5.45, "amount": 4.5e8, "volume": 4e5}
        elif idx == 12:
            bars_by_day[d]["002100"] = {"short_name": "连板先锋", "open": 11.6, "high": 12.2, "low": 11.5, "close": 12.1, "pre_close": 11.6, "change_pct": 4.31, "amount": 5.0e8, "volume": 4.2e5}
        elif idx == 13:
            bars_by_day[d]["002100"] = {"short_name": "连板先锋", "open": 12.2, "high": 13.31, "low": 12.1, "close": 13.31, "pre_close": 12.1, "change_pct": 10.0, "amount": 6.0e8, "volume": 4.6e5}
        elif idx == 14:
            bars_by_day[d]["002100"] = {"short_name": "连板先锋", "open": 13.5, "high": 14.64, "low": 13.4, "close": 14.64, "pre_close": 13.31, "change_pct": 10.0, "amount": 6.5e8, "volume": 4.5e5}
        elif idx == 15:
            bars_by_day[d]["002100"] = {"short_name": "连板先锋", "open": 14.8, "high": 15.2, "low": 14.3, "close": 14.7, "pre_close": 14.64, "change_pct": 0.41, "amount": 8.0e8, "volume": 5.4e5}
        else:
            bars_by_day[d]["002100"] = {"short_name": "连板先锋", "open": 14.6, "high": 14.9, "low": 14.4, "close": 14.5, "pre_close": 14.7, "change_pct": -1.36, "amount": 6.0e8, "volume": 4.1e5}

        # Stock B (002200): first limit-up on day 10 (3.0亿), but gaps DOWN -1.5% on day 11 -> rejected by open_min_ratio!
        if idx < 10:
            bars_by_day[d]["002200"] = {"short_name": "弱势低开", "open": 10.0, "high": 10.1, "low": 9.9, "close": 10.0, "pre_close": 10.0, "change_pct": 0.0, "amount": 2.0e8, "volume": 2e5}
        elif idx == 10:
            bars_by_day[d]["002200"] = {"short_name": "弱势低开", "open": 10.1, "high": 11.0, "low": 10.0, "close": 11.0, "pre_close": 10.0, "change_pct": 10.0, "amount": 3.0e8, "volume": 2.8e5}
        else:
            bars_by_day[d]["002200"] = {"short_name": "弱势低开", "open": 10.83, "high": 10.9, "low": 10.2, "close": 10.3, "pre_close": 11.0, "change_pct": -6.36, "amount": 3.5e8, "volume": 3.2e5}

    res = run_short_term_backtest(
        MIDCAP_FIRST_BOARD_SPEC,
        sessions,
        bars_by_day,
        evaluation_start=sessions[10],
    )
    assert res["unfilled_open_filter"] >= 1
    assert res["trade_count"] == 1
    t = res["recent_trades"][0]
    assert t["stock_code"] == "002100"
    assert t["hold_days"] == 5  # rode day 13 & 14 limit-ups, exited day 16 open after day 15 broke board!
    assert t["net_pnl_cny"] > 0
