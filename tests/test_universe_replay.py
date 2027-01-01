"""Settlement and evidence checks isolated from research jobs."""
from datetime import date, timedelta

import numpy as np
import pytest

from server.engine.universe_ledger import GRID, book, evaluate, limits, order, risk
from server.engine.universe_replay import CASES, FILES, protocol, validate_request, verified_frame


def test_requests_fixed_and_path_bound():
    req = dict(study="UNIVERSE_REPLAY", source_job="f"*32, source_receipt="a"*64,
               capital=50000, bps=50, protocol=protocol(), files=dict.fromkeys(FILES, "0"*64),
               selections=dict.fromkeys(("2025", "2026"), "b"*64))
    validate_request(req)
    assert len(set(CASES)) == len(CASES) == 145
    for edit in (dict(source_job="../"), dict(bps=25), dict(files={}), dict(protocol="wrong")):
        with pytest.raises(ValueError):
            validate_request({**req, **edit})


def _tape():
    sessions, market, picks = [], {}, []
    for month in (1, 7):
        for n in range(4):
            code = "60000"+str(n)
            start = date(2025, month, 1)+timedelta(days=n*7)
            picks.append(dict(code=code, industry=code, family="TURN", published="2024-09-30",
                              signal_date=str(start-timedelta(days=1)), date=str(start), index=len(sessions),
                              reference=10., risk=8000))
            for i in range(7):
                day = str(start+timedelta(days=i))
                sessions.append(day)
                price = 1000 if not i else 1070+n
                prev = 10. if i < 2 else price/100
                row = dict(low=price/100, high=price/100, open=price/100, close=price/100,
                           pre_close=prev, excluded=False, exit_verified=True, **limits(code, day, prev))
                rec = dict(bars=[[t, price, price, price, price, 10000] for t in GRID],
                           basis="test", research_ohlcv_ok=True, qty_lower=[10000]*len(GRID),
                           daily_shares=10000*len(GRID))
                verified_frame(rec, row)
                market[code, day] = row
    return sessions, market, picks


@pytest.mark.parametrize("rule", ["BASE", "OPEN", "LATE", "JOINT"])
def test_four_winners_per_half_leave_only_one_and_no_new_fills(rule):
    days, market, picks = _tape()
    result, paths = evaluate(picks, days, market, rule, "PRIMARY", "2025")
    assert result["passed"]
    remaining = result["orders"][0]["net"]
    for segment in result["halves"]:
        assert segment["static"] == remaining == segment["rerun"]["pnl"] > 0
    assert risk([paths["both"]])["pnl"] == 2*remaining
    assert risk([paths["both"], paths["both"]])["pnl"] == 4*remaining
    market.pop((picks[0]["code"], days[1]))
    result, paths = evaluate(picks, days, market, rule, "PRIMARY", "2025")
    assert not result["passed"] and paths["raw"] is None
    assert result["halves"][0]["static"] is None
    assert result["halves"][1]["static"] == remaining


def test_labels_preserved_and_missing_interior_bars_never_padded():
    days, market, picks = _tape()
    row = market[picks[0]["code"], days[0]]
    rec = dict(bars=[[t, 1000, 1000, 1000, 1000, 10000] for t in GRID[1:]],
               basis="test", research_ohlcv_ok=True, qty_lower=[10000]*240, daily_shares=2400000)
    rec["bars"][24][2] = rec["bars"][24][4] = 1003
    row["high"] = 10.03
    verified_frame(rec, row)
    t = order(picks[0], days, market, "BASE", "PRIMARY")
    assert t["observed"] == 1003 and t["buy"] == 1000
    row["bounds"][40, 1] = 1100
    row["bounds"][40, 2] = 900
    assert risk([book([t], days, market, False)])["dd_pct"] > 3
    row["frame"][28:35, :4] = 1020
    assert order(picks[0], days, market, "BASE", "TOUCH")["status"] == "ABOVE_CAP"
    rec["bars"][43][0] = "1000"
    with pytest.raises(ValueError, match="grid"):
        verified_frame(rec, row)


def test_continuous_year_drawdown_respects_previous_peak():
    cash = np.array([0, 0])
    p = cash, np.array([500000, 0]), cash
    q = cash, cash, np.array([-200000, 0])
    assert risk([p])["passed"] and risk([q])["passed"]
    assert not risk([p, q])["passed"]


def test_unknown_observation_is_not_a_free_exit_or_rejection():
    days, market, picks = _tape()
    row = market[picks[0]["code"], days[1]]
    row["excluded_decisions"] = ["0954"]
    t = order(picks[0], days, market, "BASE", "EARLY")
    assert t["status"] == "MISSING" and t["debit"] > 0
    assert book([t], days, market, False) is None
    assert order(picks[0], days, market, "BASE", "PRIMARY")["status"] == "FILLED"


def test_expiry_on_halt_retries_first_window():
    days, market, picks = _tape()
    pick = picks[0]
    for d in days[1:7]:
        market[pick["code"], d] = market[pick["code"], days[0]]
    market[pick["code"], days[5]] = {"notice": "halt notice"}
    for rule, expected in (("BASE", "1005"), ("OPEN", "OPEN")):
        t = order(pick, days, market, rule, "PRIMARY")
        assert t["exit"] == days[6]+" "+expected and t["reason"] == "TIME"
        assert risk([book([t], days, market, rule == "OPEN")])["pnl"] == t["net"]
