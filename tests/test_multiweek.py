"""A public ex-date announcement must not disappear when the later quote is absent."""
import numpy as np
import pytest

from server.engine.multiweek import HOLD, rank_weeks
from server.engine.universe_ledger import GRID, HALTS, limits, order
from server.engine.universe_replay import PRICE_FILES, WEEK_CASES, market_for, protocol, validate_request


@pytest.mark.parametrize("state", ["suspended", "unknown_name", "invalid"])
def test_earlier_buy_veto_is_invariant_to_future_quote_quality(state, monkeypatch):
    code = "600001"
    days = list(map(str, np.busday_offset("2025-01-06", np.arange(13))))
    data = {k: np.full((len(days), 1), v) for k, v in
            dict(open=10., high=10., low=10., close=10., pre_close=10.,
                 excluded=0, suspended=0, unknown_name=0).items()}
    ex = code, days[6]
    pick = dict(code=code, industry="B", date=days[0], signal_date="2025-01-03",
                index=0, reference=10., published="2024-09-30", risk=2500, family="SECTOR")

    def attempt():
        market, _ = market_for((days, [code], data, []), {code: days}, {}, {ex: "2025-01-03"})
        return order(pick, days, market, "RUN", "PRIMARY")

    original = attempt()
    assert original["status"] == "ANNOUNCED_ACTION"
    if state == "suspended":
        monkeypatch.setitem(HALTS, ex, "SYNTHETIC")
    elif state == "invalid":
        data["open"][6, 0] = np.nan
    else:
        data[state][6, 0] = 1
    assert attempt() == original


def test_budget_and_horizon_do_not_depend_on_later_marks():
    days = list(map(str, np.busday_offset("2025-01-06", np.arange(HOLD))))
    pick = dict(code="600001", industry="B", date=days[0], signal_date="2025-01-03", index=0,
                reference=10., published="2024-09-30", risk=2500, family="SHIELD")
    market = {("600001", d): dict(frame=np.tile([1000, 1000, 1000, 1000, 9000], (len(GRID), 1)),
                                 excluded=False, exit_verified=True, pre_close=10., close=10.,
                                 **limits("600001", d, 10.)) for d in days}

    def run(rule):
        return order(pick, days, market, rule, "PRIMARY")

    assert run("FORTNIGHT")["exit"] == days[10]+" 1450"
    assert run("MONTH")["exit"] == days[20]+" 1450"
    assert run("FLEX")["qty"] == 200 and run("MONTH")["qty"] == 400
    assert run("DUSK")["entry"] == days[0]+" 1450"
    market["600001", days[1]]["frame"][55, 3] = 1100
    assert run("CEILING")["reason"] == "TARGET" and run("MONTH")["reason"] == "TIME"
    market["600001", days[1]]["frame"][55, 3] = 1050
    market["600001", days[2]]["frame"][55, 3] = 940
    assert run("MONTH")["reason"] == "STOP" and run("MONTH")["exit"] == days[2]+" 1035"
    market["600001", days[2]]["frame"][55, 3] = 1000
    market["600001", days[8]]["distribution"] = days[3]
    assert run("MONTH")["exit"] == days[4]+" 1035"
    market["600001", days[8]] = dict(notice="SUSPENDED", distribution=days[7])
    assert run("MONTH")["status"] == "MISSING"


def test_week_plans_end_before_half_turn_and_ignore_entry_day():
    days = list(map(str, np.busday_offset("2024-10-01", np.arange(220))))
    codes = ["600001", "600002", "688001", "600004"]
    shape = (len(days), len(codes))
    a = {k: np.full(shape, v) for k, v in
         dict(open=10., high=10.2, low=9.7, close=10., amount=3e8, volume=3e7, pre_close=10.,
              excluded=0, suspended=0, unknown_name=0, ex_day=False).items()}
    a["ex_day"][60:100, 3] = True
    panel = days, codes, a, [("2024-09-30", dict.fromkeys(codes, "C"))]
    before = rank_weeks(panel, "2025")
    plans = before["plans"]["BLIND"]
    assert plans and all(p["code"] != "688001" for p in before["leaders"])
    assert all((p["date"][5:7] <= "06") == (days[p["index"]+HOLD-1][5:7] <= "06") for p in plans)
    assert all(b["index"] - a["index"] >= HOLD for a, b in zip(plans, plans[1:]))
    first = plans[0]
    assert first["code"] != codes[3]
    a["close"][first["index"], codes.index(first["code"])] = 10.1
    assert rank_weeks(panel, "2025")["plans"]["BLIND"][0] == first


def test_frozen_request_and_control():
    request = dict(study="UNIVERSE_REPLAY", design="WEEKS", source_job="f"*32, source_receipt="a"*64,
                   capital=50000, bps=50, protocol=protocol(), files=dict.fromkeys(PRICE_FILES, "0"*64),
                   selections=dict.fromkeys(("2025", "2026"), "b"*64))
    assert len(set(WEEK_CASES)) == len(WEEK_CASES) == 180
    validate_request(request)
    for change in (dict(bps=25), dict(capital=50001), dict(design="EVENT")):
        with pytest.raises(ValueError):
            validate_request({**request, **change})
