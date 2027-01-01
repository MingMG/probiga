from copy import deepcopy

import numpy as np
import pytest

from server.engine import frozen_pullback as pb
from server.engine.frozen_cost import fee


def _history():
    closes = [8 + i / 50 for i in range(40)] + [9.95] * 14 + [9.7, 9.8, 10.1, 10.05, 9.9, 10.]
    return [
        {code: dict(close=price, pre_close=closes[i - 1] if i else 7.95, open=price - .05,
                    high=price + .01, low=price - .05, amount=1e8 if i == 59 else 2e8, is_st=False)
         for code in ("600005", "688001", "689001", "000007", "000001")}
        for i, price in enumerate(closes)
    ]


def _bars(price):
    return np.tile([price, price, price, price, 100_000., price * 100_000], (241, 1))


def test_prior_top_two_then_auction_without_promoting_unknown_quotes():
    history = _history()
    assert [x["code"] for x in pb.rank(history)] == ["000001", "000007"]
    history[-3]["000007"]["pre_close"] = 5.0
    picks = pb.rank(history)
    assert [x["code"] for x in picks] == ["000001", "600005"]
    quote = dict(open=9.8, pre_close=10., is_st=False)
    with pytest.raises(ValueError, match="000001"):
        pb.select(picks, {"600005": quote})
    result = pb.select(picks, {"000001": dict(quote, open=9.79), "600005": quote})
    assert result["code"] == "600005" and result["protect"]
    assert not pb.select(picks, {"000001": dict(quote, is_st=True), "600005": dict(quote, pre_close=9.)})
    with pytest.raises(ValueError, match="60"):
        pb.rank(history[1:])


def test_exact_order_vwap_and_delayed_sale_match_the_december_ledger():
    # Key bars from the frozen 002069 ledger, flat filler outside decision and execution.
    bars = _bars(3.73)
    bars[15] = [3.63, 3.63, 3.60, 3.60, 1_273_100, 4_590_159]
    bars[17] = [3.60, 3.62, 3.60, 3.62, 279_000, 1_007_421]
    pick = dict(code="002069", open=3.73, ref=3.74, protect=False)
    pos = pb.enter("2026-12-22", pick, bars, 5_000_000, {})
    assert (pos["qty"], pos["fill_index"], pos["limit_fen"]) == (3300, 17, 367)
    pos["debit_fen"] = pos["gross_fen"] + fee(pos["gross_fen"])
    assert pos["debit_fen"] == 1198043
    assert not pb.exit_order("2026-12-22", pos, bars, 3.74, 0)
    path = _bars(3.73)
    path[54] = [3.74, 3.82, 3.74, 3.80, 2_649_400, 10_032_768]
    path[55] = [3.80, 3.80, 3.76, 3.76, 758_900, 2_867_865]
    sale = pb.exit_order("2026-12-23", pos, path, 3.73, 1)
    assert pos["trigger_at"] == "2026-12-23 10:24"
    assert sale["fill_index"] == 55
    gross = sale["gross_fen"]
    assert gross - fee(gross, sell=True) - pos["debit_fen"] == 41648


def test_entry_watches_only_through_fill_and_preserves_liquidity_limits():
    bars = _bars(10.)
    pick = dict(code="600005", ref=10., open=10., protect=True)
    def attempt():
        return pb.enter("2027-01-04", pick, bars, 5_000_000, {})
    original = attempt()
    assert (original["budget_fen"], original["qty"]) == (625000, 600)
    bars[18:] = np.nan
    assert attempt() == original
    bars[17, 1] = 10.21
    assert attempt()["qty"] == 0
    bars[17, 1] = 10
    bars[12:17, 4:] /= 10
    assert attempt()["qty"] == 0


def test_stop_carries_over_t_plus_one_and_fifth_session_exit_waits_one_bar():
    pos = dict(code="600005", qty=600, fill_index=17, price_fen=1000.)
    bars = _bars(10.)
    deadline = deepcopy(pos)
    bars[18] = _bars(9.6)[0]
    assert pb.exit_order("2027-01-04", pos, bars, 10., 0) is None
    assert pos["exit_signal"] == "stop" and pos["trigger_at"] == "2027-01-04 09:48"
    assert pb.exit_order("2027-01-05", pos, _bars(9.), 10., 1) is None
    assert pb.exit_order("2027-01-06", pos, _bars(9.), 9., 2)["fill_index"] == 1
    sale = pb.exit_order("2027-01-11", deadline, _bars(10.), 10., 5)
    assert deadline["trigger_at"] == "2027-01-11 14:50"
    assert pb._CLOCK[sale["fill_index"]] == "14:51"


def test_trial_only_resets_after_three_closed_trades_two_wins_and_positive_sum():
    state = {}
    pos = dict(debit_fen=1_200_000, high_fen=1_700_000)
    pb.settle(state, pos, -50_000)
    assert state["trial"] and state["peak_fen"] == 5_500_000
    pick = dict(code="600005", ref=10., open=10., protect=False)
    assert pb.enter("2027-01-08", pick, _bars(10.), 5_000_000, state)["budget_fen"] == 312500
    for net in (500, 500, -1200):
        pb.settle(state, pos, net)
    assert state["trial"]
    pb.settle(state, pos, 800)
    assert not state["trial"] and state["peak_fen"] == state["capital_fen"]
