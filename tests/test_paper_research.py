"""Synthetic exchange sessions only. No database, account or production signals."""
import pandas as pd
import pytest

from server.engine.paper_research import PAPER_POLICIES, paper_signals
from server.engine.causal_research import build_signals


def test_partial_watchlist_does_not_replace_missing_market_auction():
    frame, days, sectors = inputs()
    frame["auction_open"] = frame.open.where(frame.stock_code == "600000")
    report = run(frame, days, sectors)
    assert report["signals"] == []
    assert all(report["coverage"][0][name] == 0 for name in PAPER_POLICIES)


def inputs(*, ice=False):
    days = pd.bdate_range("2026-01-05", periods=66).strftime("%Y-%m-%d").tolist()
    codes = [f"600{i:03d}" for i in range(12)]
    frame = pd.DataFrame([
        dict(stock_code=code, trade_date=day, open=10., high=10., low=10., close=10., pre_close=10.,
             amount=3e8, flow=1e7, available=int(day.replace("-", "") + "181500"),
             excluded=False, suspended=False)
        for day in days for code in codes
    ])
    signal, entry = days[-2:]
    for rank, code in enumerate(codes):
        last = 10.30 if ice and rank == 0 else 10. if ice else 11. if rank < 3 else 10.30
        mark = (frame.stock_code == code) & (frame.trade_date == signal)
        frame.loc[mark, ["high", "close"]] = last
        if rank < 3 and not ice:
            frame.loc[mark, ["amount", "flow"]] = [1e9, 5e7]
        auction = (frame.stock_code == code) & (frame.trade_date == entry)
        op = round(last * (1.02 if rank < 8 else 1.), 2)
        frame.loc[auction, ["pre_close", "open", "close", "high", "low"]] = [last, op, op, op, op]
    sectors = pd.DataFrame([(c, signal, signal + " 18:00:00", "基础化工") for c in codes],
                           columns=["stock_code", "effective", "available", "value"])
    return frame, days, sectors


def run(frame, days, sectors):
    _, daily, _ = build_signals(frame, days, sectors, sectors.iloc[0:0], days[-1], days[-2])
    return paper_signals(None, daily, days, sectors, None, days[-1], days[-2])


def test_auction_and_daily_selection_are_separate_from_registered_strategies():
    result = run(*inputs())
    strategies = {s["weapon"] for s in result["signals"]}
    assert strategies == set(PAPER_POLICIES) - {"PLANB_ICE_R"}
    assert len(result["coverage"]) == 1 and result["coverage"][0]["ARENA_C_R"] == 12
    statuses = {entry["key"]: entry["status"] for entry in result["inventory"]}
    assert {k for k, v in statuses.items() if v == "BLOCKED"} == {"PLANB", "ARENA_A", "ARENA_B", "ARENA_C"}
    assert all(s["signal_date"] < s["date"] and s["industry"] == "基础化工" for s in result["signals"])
    assert next(s["code"] for s in result["signals"] if s["weapon"] == "PLANB_TAMED_R") == "600000"


@pytest.mark.parametrize("blocked", ["688001", "688001.SH", "SH.688001"])
def test_688_leader_stays_in_industry_but_cannot_take_the_tamed_slot(blocked):
    frame, days, sectors = inputs()
    for table in (frame, sectors):
        table["stock_code"] = table.stock_code.replace({"600000": "300001"})
    leader = frame.stock_code == "300001"
    frame.loc[leader & (frame.trade_date == days[-2]), ["high", "close", "amount", "flow"]] = [
        12., 12., 2e9, 2e8]
    frame.loc[leader & (frame.trade_date == days[-1]), ["pre_close", "open", "high", "low", "close"]] = [
        12., 12.24, 12.24, 12.24, 12.24]
    control = run(frame, days, sectors)
    assert [s["code"] for s in control["signals"] if s["weapon"] == "PLANB_TAMED_R"] == ["300001"]
    for table in (frame, sectors):
        table["stock_code"] = table.stock_code.replace({"300001": blocked})
    result = run(frame, days, sectors)
    assert result["coverage"][0]["PLANB_TAMED_R"] == 11
    assert not any(s["code"] == blocked for s in result["signals"])
    assert [s["code"] for s in result["signals"] if s["weapon"] == "PLANB_TAMED_R"] == ["600001"]
    assert any(s["weapon"] == "PLANB_MAIN_R" for s in result["signals"])


def test_next_session_changes_after_open_cannot_affect_signals():
    f, days, refs = inputs()
    frozen = run(f, days, refs)
    f.loc[f.trade_date == days[-1], ["high", "low", "close", "amount", "flow"]] = [100, 1, 99, 1e10, -1e8]
    assert run(f, days, refs) == frozen
    # Extreme market-wide opening breadth invalidates domestic mainline.
    f.loc[f.trade_date == days[-1], "open"] = f.pre_close * 1.02
    picks = run(f, days, refs)["signals"]
    assert "PLANB_MAIN_R" not in {p["weapon"] for p in picks}
    assert "PLANB_TAMED_R" in {p["weapon"] for p in picks}


def test_historical_flow_receipt_and_membership_are_strictly_prior_to_decision():
    f, days, refs = inputs()
    refs["available"] = days[-1] + " 09:26:00"
    late = run(f, days, refs)
    assert not late["coverage"][0]["PLANB_MAIN_R"]
    assert not late["coverage"][0]["ARENA_B_WATCH_R"]
    assert all(p["industry"] == "" for p in late["signals"])
    assert any(p["weapon"] == "PLANB_TAMED_R" for p in late["signals"])
    cutoff = int(days[-1].replace("-", "") + "092600")
    f.loc[f.trade_date == days[-2], "available"] = cutoff
    blocked = run(f, days, refs)
    assert not blocked["signals"]
    assert all(item["status"] == "BLOCKED" for item in blocked["inventory"])
    f.loc[f.trade_date == days[-2], "available"] = cutoff - 41
    assert run(f, days, refs)["signals"]


def test_icepoint_and_low_volatility_branch_require_observed_windows():
    f, days, refs = inputs(ice=True)
    weapons = {p["weapon"] for p in run(f, days, refs)["signals"]}
    assert {"PLANB_ICE_R", "ARENA_A_R", "ARENA_C_R"} <= weapons
    f.loc[(f.trade_date == days[-4]) & (f.stock_code == "600000"), "flow"] = None
    assert not run(f, days, refs)["signals"]


def test_auction_cannot_substitute_a_later_reserve_and_mismatched_calendar_is_rejected():
    f, days, refs = inputs()
    f.loc[(f.trade_date == days[-1]) & (f.stock_code == "600000"), "open"] = 12.1
    assert "PLANB_TAMED_R" not in {p["weapon"] for p in run(f, days, refs)["signals"]}
    _, daily, _ = build_signals(f, days, refs, refs.iloc[0:0], days[-1], days[-2])
    with pytest.raises(ValueError, match="calendar"):
        paper_signals(None, daily, days[1:], refs, None, days[-1], days[-2])


def test_discontinuous_reference_rejects_entry_at_auction():
    f, days, refs = inputs(ice=True)
    f.loc[(f.trade_date == days[-1]) & (f.stock_code == "600000"), "pre_close"] = 10.29
    assert not run(f, days, refs)["signals"]


def test_selected_signals_use_independent_50k_books_and_first_subsequent_minute():
    from server.common.qmt_history_coverage import minute_time_grid
    from server.engine.causal_replay import replay_costs

    f, days, refs = inputs()
    _, daily, _ = build_signals(f, days, refs, refs.iloc[0:0], days[-1], days[-2])
    entry = days[-1]
    active = paper_signals(None, daily, days, refs, None, entry, days[-2])["signals"]
    minutes = {}
    for row in active:
        code = row["code"]
        px = daily[code, entry]["open"]
        minutes[code, entry] = [(stamp[:5], px, px, 100_000) for stamp in minute_time_grid()]
    books = replay_costs([entry], active, daily, minutes, slippages=(.01,), policies=PAPER_POLICIES)[.01]
    for key in {p["weapon"] for p in active}:
        book = books[key]
        pos, = book["open_positions"]  # Same industry cannot fill two available slots.
        assert pos["entry_decision_at"] == entry + " 09:26" and pos["entry_at"] == entry + " 09:31"
        assert 50000 * (1 - PAPER_POLICIES[key]["weight"]) <= book["cash"] < 50000
