"""Synthetic fixtures exercise the ETF ledger only. No market or broker access."""
import json
from contextlib import nullcontext
from types import SimpleNamespace

import pandas as pd
import pytest

from server.engine import etf_research as etf


def _case():
    calendar = pd.bdate_range("2026-06-30", periods=24)
    dates = calendar[-4:]
    codes = ["510300", "510500"]
    data = SimpleNamespace(asset_classes={}, amount=pd.DataFrame(1e8, index=calendar, columns=codes))
    raw = {(day, code): dict(open=10., close=10., pre_close=10.) for day in dates for code in codes}
    schedule = {dates[1]: pd.Series({"510300": 1.}), dates[2]: pd.Series({"510500": 1.})}
    return data, schedule, raw, dates, etf.ExecutionAssumptions(initial_capital=50_000.)


def test_switch_excludes_auction_sale_proceeds_and_records_blocked_order():
    result = etf._account(*_case())
    first, sale, refused, next_buy = result["orders"]
    assert first["requested_units"] == 5000 and first["filled_units"] == 4900
    assert first["commission"] > 0 and first["impact_cost"] > 0
    assert sale["trade_date"] == refused["trade_date"] < next_buy["trade_date"]
    assert sale["side"] == "SELL" and sale["filled_units"] == first["filled_units"]
    assert refused["status"] == "UNFILLED" and refused["reason"] == "PRIOR_CASH"
    assert not refused["submitted_units"] and next_buy["filled_units"] > 0
    assert min(d["cash"] for d in result["curve"]) >= 0
    assert all(o["signal_date"] < o["trade_date"] for o in result["orders"])
    assert result["return_pct"] < 0 and result["initial_capital"] == 50000
    json.dumps(result, allow_nan=False)


def test_open_cannot_change_frozen_quantity_and_limit_is_not_a_fill():
    case = _case()
    expected = etf._account(*case)["orders"][0]
    case[2][case[3][1], "510300"]["open"] = 11.
    order = etf._account(*case)["orders"][0]
    assert order["submitted_units"] == expected["submitted_units"]
    assert order["reason"] == "LIMIT_LOCK" and order["filled_units"] == 0


def test_distribution_entitlement_checked_even_when_sold():
    case = _case()
    case[2][case[3][2], "510300"]["pre_close"] = 9.99
    result = etf._account(*case)
    assert result["status"] == "BLOCKED"
    assert result["gaps"][0]["code"] == "510300"
    assert result["return_pct"] is result["final_equity_cny"] is None
    assert result["max_close_drawdown_pct"] is None


@pytest.mark.parametrize("record,ex,pay,drop,amount", [
    ("2026-09-17", "2026-09-18", "2026-09-23", .620, .6204),
    ("2026-12-21", "2026-12-22", "2026-12-25", 1.108, 1.1084),
])
def test_511010_dividends_use_record_date_units_and_settle_after_auction(record, ex, pay, drop, amount):
    code = "511010"
    calendar = pd.bdate_range(end=pd.Timestamp(pay) + pd.offsets.BDay(), periods=30)
    dates = calendar[calendar.get_loc(record) - 1:]
    codes = [code, "510300"]
    data = SimpleNamespace(asset_classes={}, amount=pd.DataFrame(1e8, index=calendar, columns=codes))
    raw = {(d, c): dict(open=p, close=p, pre_close=p)
           for d in dates for c in codes for p in [10.-drop if c == code and d >= pd.Timestamp(ex) else 10.]}
    schedule = {pd.Timestamp(record): pd.Series({code: 1.}),
                pd.Timestamp(ex): pd.Series({code: 0.}),
                pd.Timestamp(pay): pd.Series({"510300": 1.})}
    assumptions = etf.ExecutionAssumptions(initial_capital=50_000.)
    result = etf._account(data, schedule, raw, dates, assumptions)
    event, = result["distributions"]
    assert result["ledger_verified"] and event["credit_at"] == pay + " 15:00"
    first, sale, buy, retry = result["orders"]
    credit = round(first["filled_units"] * amount, 2)
    assert event["amount"] == credit and event["source"].startswith("https://")
    ex_row, pay_row = result["curve"][1], result["curve"][-2]
    assert ex_row["date"] == ex and ex_row["dividend_receivable"] == credit
    assert not ex_row["units"] and ex_row["raw_mark"] == pytest.approx(sale["cash_after"] + credit)
    assert buy["trade_date"] == pay and buy["status"] == "PARTIAL"
    assert pay_row["cash"] == pytest.approx(buy["cash_after"] + credit)
    assert pay_row["dividend_receivable"] == 0 and pay_row["dividend_credit"] == credit
    assert retry["trade_date"] > pay and retry["filled_units"] > 0
    event["amount"] += .01
    assert not etf._audit_ledger(result, raw, dates)
    partial = etf._account(data, schedule, raw, dates[:-2], assumptions)
    assert partial["distributions"][0]["credit_at"] is None
    assert partial["curve"] == result["curve"][:-2]
    raw[pd.Timestamp(ex), code]["pre_close"] += .001
    assert etf._account(data, schedule, raw, dates, assumptions)["status"] == "BLOCKED"
    schedule.pop(pd.Timestamp(record))
    schedule[pd.Timestamp(ex)] = pd.Series({code: 1.})
    assert not etf._account(data, schedule, raw, dates, assumptions)["distributions"]


def test_outside_fee_coverage_fails_closed(monkeypatch):
    class Cursor:
        def mappings(self):
            return self

        def one(self):
            return {"strategy_id": "etf_trend_risk"}

    engine = SimpleNamespace(connect=lambda: nullcontext(SimpleNamespace(execute=lambda *args: Cursor())))
    monkeypatch.setattr(etf.worker, "registered_etf_universe_contract", lambda row: {"eligible_codes": ["510300"]})
    monkeypatch.setattr(etf.worker, "_confirmed_etf_fee_profile", lambda *a, **kw: {"usable": False})
    with pytest.raises(ValueError, match="fee coverage"):
        etf.etf_study(engine, "2026-07-27", "2026-12-30")


def test_read_only_study_uses_native_prices_for_lots_and_rejects_late_signal(monkeypatch):
    from tools.backtest_etf_ensemble import MarketData
    dates = pd.bdate_range(end="2026-08-07", periods=45)
    sessions = dates.strftime("%Y-%m-%d").tolist()
    first = sessions.index("2026-07-27")
    execution = pd.Timestamp("2026-08-03")
    close = pd.DataFrame({"510300": 40.}, index=dates)
    data = MarketData(open=close, close=close, amount=close*1e7, names={}, asset_classes={})
    universe = {"eligible_codes": ["510300"]}
    contract = dict(formal_sessions=sessions, effective_end=sessions[-1], data=data, contract_hash="inputs",
                    monthly_targets={execution: pd.Series({"510300": 1.})},
                    target_records=[dict(execution_date=execution, signal_date=pd.Timestamp("2026-07-31"))],
                    expected_sessions_by_code={"510300": set(sessions)},
                    native_session_dates={"510300": set(sessions)})
    rows = [dict(trade_date=d, etf_code="510300", open=10., close=10., pre_close=10.) for d in dates[first-1:]]

    class Cursor:
        def mappings(self):
            return self

        def one(self):
            return {"config_hash": "test"}

        def all(self):
            return rows

    def execute(stmt, params):
        assert str(stmt).lstrip().startswith("SELECT")
        return Cursor()

    engine = SimpleNamespace(connect=lambda: nullcontext(SimpleNamespace(execute=execute)))
    profile = dict.fromkeys(etf._FEE_KEYS, 0.)
    profile.update(usable=True, minimum_commission=5.)
    monkeypatch.setattr(etf.worker, "registered_etf_universe_contract", lambda row: universe)
    monkeypatch.setattr(etf.worker, "_confirmed_etf_fee_profile", lambda *a, **kw: profile)
    monkeypatch.setattr(etf.worker, "registered_etf_dependency_data_contract", lambda *a, **kw: contract)
    result = etf.etf_study(engine, sessions[first], sessions[-1])
    json.dumps(result, allow_nan=False)
    assert result["status"] == "COMPLETE" and result["coverage"]["complete"]
    assert result["orders"][0]["requested_units"] == 5000
    assert result["orders"][0]["signal_date"] == "2026-07-31"
    contract["target_records"][0]["signal_date"] = execution
    with pytest.raises(ValueError, match="next session"):
        etf.etf_study(engine, sessions[first], sessions[-1])
