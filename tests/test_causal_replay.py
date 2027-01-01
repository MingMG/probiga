"""Synthetic prices isolate timing, execution and funding. No production I/O."""
from collections import Counter
from copy import deepcopy
import json

import pytest

from server.common.qmt_history_coverage import minute_time_grid
from server.engine.causal_replay import (
    ACCOUNT, audit_book, daily_limits, entry_quantity, fill_reason, replay, replay_costs,
)

D0, D1, D2, D3 = DAYS = ["2026-06-30", "2026-07-01", "2026-07-02", "2026-07-03"]
A, B, C = "600001", "600002", "600003"


def signal(day=D0, code=A, weapon="W3", sector="a"):
    return {"date": day, "code": code, "weapon": weapon, "industry": sector}


def data(days, codes=(A,), price=10.):
    daily, minutes = {}, {}
    for day in days:
        for code in codes:
            daily[code, day] = {"pre_close": price, "open": price, "close": price,
                                **daily_limits(code, "", day, price)}
            minutes[code, day] = [(t[:5], price, price, 100_000) for t in minute_time_grid()]
    return daily, minutes


def change(minutes, day, values, code=A):
    minutes[code, day] = [(t, values.get(t, price), avg, vol)
                          for t, price, avg, vol in minutes[code, day]]


@pytest.mark.parametrize("terms", [{}, {"reference_adjustment": .08}])
def test_cash_dividend_follows_prior_holding_even_on_exit(terms):
    daily, minutes = data(DAYS[:2])
    event = dict(event_id="distribution", gross_per_share=.10, ex_date=D1, pay_date=D1, **terms)
    daily[A, D1].update(pre_close=10 - terms.get("reference_adjustment", .10), open=9.5, dividend=event)
    change(minutes, D1, {"09:31": 9.5})
    book = replay(DAYS[:2], [signal()], daily, minutes)["W3"]
    trade, = book["trades"]
    receipt, = trade["dividends"]
    assert receipt["gross"] == 190 and receipt["tax"] == 38
    assert receipt["net"] == trade["net_dividends"] == book["net_dividends"] == 152
    assert trade["exit_at"] < receipt["credit_at"] == D1 + " 15:00"
    assert book["cash"] == round(book["orders"][-1]["cash_after"] + 152, 2)
    assert book["equity"] == round(50_000 + trade["pnl"], 2)
    assert all(audit_book(book).values())
    for field in ("net", "tax", "reference_adjustment", "pre_close", "quantity"):
        corrupt = deepcopy(book)
        corrupt["equity_curve"][-1]["dividends"][0][field] += 1
        corrupt["trades"][0]["dividends"][0][field] += 1
        assert not all(audit_book(corrupt).values())


@pytest.mark.parametrize("override", [
    {"gross_per_share": .106}, {"reference_adjustment": None}, {"event_id": ""},
    {"ex_date": D0}, {"pay_date": D2},
])
def test_unverified_cash_dividend_is_a_blocker(override):
    daily, minutes = data(DAYS[:2])
    event = dict(event_id="distribution", gross_per_share=.10, ex_date=D1, pay_date=D1)
    daily[A, D1].update(pre_close=9.90, dividend=event | override)
    book = replay(DAYS[:2], [signal()], daily, minutes)["W3"]
    assert book["status"] == "BLOCKED" and book["return_pct"] is None and not book["net_dividends"]


@pytest.mark.parametrize("buy_day", [D1, D2])
def test_cash_dividend_funds_next_session_only(buy_day):
    daily, minutes = data(DAYS[:3], (A, B))
    daily[A, D1].update(pre_close=9.9, dividend=dict(
        event_id="distribution", gross_per_share=.10, ex_date=D1, pay_date=D1))
    picks = [signal(D0, A, "PROBE"), signal(buy_day, B, "PROBE", "b")]
    book = replay_costs(DAYS[:3], picks, daily, minutes, slippages=(.005,), strategies=["PROBE"],
                        policies={"PROBE": dict(weight=.90, stop=.05, take=None, days=9)})[.005]["PROBE"]
    first, second = book["orders"]
    assert book["net_dividends"] == 352.
    assert second["budget"] == round(first["cash_after"] + (352 if buy_day == D2 else 0), 2)
    assert all(audit_book(book).values())


def test_exact_seven_percent_target_sells_on_next_minute():
    from server.engine.selection_study import policies

    name = "NC_BREAK_PAIR"
    days = ["2026-03-24", "2026-03-25"]
    daily, minutes = data(days, price=4.)
    change(minutes, days[1], {"10:48": 4.27, "10:49": 4.28, "10:50": 4.30, "10:51": 4.27})
    book = replay_costs(days, [signal(days[0], weapon=name)], daily, minutes,
                        strategies=[name], policies=policies(), slippages=(.0025, .01))
    for result in book.values():
        trade, = result[name]["trades"]
        assert trade["decision_at"] == days[1] + " 10:49"
        assert trade["exit_at"] == days[1] + " 10:50"
        assert trade["exit_reason"] == "target" and trade["exit_price"] == 4.30


@pytest.mark.parametrize("buy,peak,drop", [(3.75, 3.90, 3.80), (7.25, 7.60, 7.41)])
def test_trailing_stop_includes_exact_arm_and_retracement(buy, peak, drop):
    from server.engine.selection_study import policies

    name = "NC_BREAK_TRAIL"
    daily, minutes = data(DAYS[:2], price=buy)
    change(minutes, D1, {"10:48": peak, "10:49": drop + .01, "10:50": drop, "10:51": drop - .01})
    result = replay_costs(DAYS[:2], [signal(weapon=name)], daily, minutes,
                          strategies=[name], policies=policies(), slippages=(.01,))
    trade, = result[.01][name]["trades"]
    assert trade["decision_at"] == D1 + " 10:50" and trade["exit_reason"] == "trailing_stop"
    assert trade["exit_at"] == D1 + " 10:51"


def test_different_future_closes_leave_morning_exit_identical():
    days = [D0, D1]
    daily, minutes = data(days)
    change(minutes, D1, {"09:31": 10.71, "09:32": 10.42})
    results = []
    for close in [10.5, 11.]:
        daily[A, D1]["close"] = close
        change(minutes, D1, {"15:00": close})
        results.append(replay(days, [signal()], daily, minutes)["W3"])
    assert results[0] == results[1]
    book = results[0]
    trade, = book["trades"]
    assert book["status"] == "COMPLETE"
    assert trade["decision_at"] == D1 + " 09:31"
    assert trade["exit_at"] == D1 + " 09:32" and trade["exit_price"] == 10.42
    assert book["cash"] == pytest.approx(50_000 + trade["pnl"])
    first, second = book["periods"].values()
    assert first["trades"] == 0 and first["return_pct"] < 0
    assert first["end_equity"] == second["start_equity"]
    assert second["trades"] == 1 and second["return_pct"] > 0
    truncated = replay([D0], [signal()], daily, minutes)["W3"]
    assert truncated["equity_curve"] == book["equity_curve"][:1]
    assert truncated["open_positions"] and not truncated["trades"]


@pytest.mark.parametrize("bars,reason", [
    ([], "MISSING_0931"),
    ([("09:30", 10., 10., 100_000), ("09:32", 10., 10., 100_000)], "MISSING_0931"),
    ([("09:31", 11., 10., 100_000)], "LIMIT_UP"),
    ([("09:31", 10., 10., 1_000)], "INSUFFICIENT_VOLUME"),
    ([("09:31", float("nan"), 10., 100_000)], "INVALID_PRICE"),
])
def test_never_backdate_or_replace_failed_entry(bars, reason):
    daily, minutes = data([D0])
    minutes[A, D0] = bars
    result = replay([D0], [signal()], daily, minutes)["W3"]
    assert result["orders"][0]["reason"] == reason
    assert result["equity"] == result["cash"] == 50_000
    assert not result["open_positions"] and not result["trades"]
    if reason in ("MISSING_0931", "INVALID_PRICE"):
        assert result["status"] == "BLOCKED" and result["return_pct"] is None
    json.dumps(result, allow_nan=False)


def test_entry_day_stop_queues_then_locked_terminal_session_never_forces_exit():
    daily, minutes = data(DAYS)
    change(minutes, D0, {"09:32": 9.6})
    minutes[A, D1] = [(t, 9., 9., 100_000) for t, *_ in minutes[A, D1]]
    daily[A, D1].update(open=9., close=9.)
    daily[A, D2].update(open=9., pre_close=9., close=9., **daily_limits(A, "", D2, 9.))
    change(minutes, D2, {"09:31": 9.})
    blocked = replay(DAYS[:2], [signal()], daily, minutes)["W3"]
    assert not blocked["trades"] and blocked["open_positions"][0]["pending"]["status"] == "PENDING"
    assert blocked["orders"][-1]["unfilled"]["LIMIT_DOWN"] == 240
    resumed = replay(DAYS[:3], [signal()], daily, minutes)["W3"]
    trade, = resumed["trades"]
    assert trade["decision_at"] == D0 + " 09:32" and trade["exit_at"] == D2 + " 09:31"
    assert trade["exit_reason"] == "stop" and resumed["max_loss_streak"] == 1


def test_portfolio_priority_inventory_and_cash_precede_same_minute_sales():
    daily, minutes = data(DAYS, (A, B, C))
    picks = [signal(D0, C, "W1", "c"), signal(D0, B, "W3", "b"),
             signal(D0, A, "W2", "a"), signal(D1, C, "W1", "c"), signal(D2, C, "W1", "c")]
    change(minutes, D0, {"10:10": 9.5}, A)
    result = replay(DAYS, picks, daily, minutes)["COMBO4"]
    buys = [o for o in result["orders"] if o["side"] == "BUY"]
    assert [o["code"] for o in buys if o["status"] == "MODELED_FILL"] == [A, B, C]
    assert [o["reason"] for o in buys if o["status"] == "UNFILLED"] == ["SLOTS_FULL"] * 2
    assert result["trades"][0]["exit_at"] == D1 + " 09:31"
    assert all(day["cash"] >= 0 and day["position_count"] <= 2 for day in result["equity_curve"])
    assert result["equity"] == pytest.approx(50_000 + sum(t["pnl"] for t in result["trades"])
                                              - sum(p["entry_fee"] for p in result["open_positions"]))
    assert result["max_drawdown_pct"] > 1.5  # Intraday drawdown despite flat closing prices


@pytest.mark.parametrize("sector,reason", [("a", "INDUSTRY_OCCUPIED"), (None, "UNKNOWN_INDUSTRY_SINGLE_POSITION")])
def test_unknown_or_occupied_industry_cannot_take_a_second_slot(sector, reason):
    daily, minutes = data(DAYS[:2], (A, B))
    book = replay(DAYS[:2], [signal(sector=sector), signal(D1, B)], daily, minutes)["W3"]
    assert book["orders"][-1]["reason"] == reason
    assert len(book["open_positions"]) == 1
    if not sector:
        assert book["orders"][0]["constraint"] == reason


@pytest.mark.parametrize("w,code,changes,reason,when", [
    ("W1", "300001", {"09:32": 11., "09:33": 10.7}, "tp_10", "09:33"),
    ("W2", A, {"10:00": 10.8, "10:01": 10.45}, "trail_8", "10:02"),
    ("W2", "300001", {"10:00": 11.5, "10:01": 11.1}, "trail_15", "10:02"),
    ("W3", A, {"10:30": 9.95}, "weak_1030", "10:31"),
    ("W4", A, {}, "time_1450", "14:51"),
    ("W4_LOCK", A, {"14:50": 11.}, "time_1450", "14:52"),
])
def test_strategy_specific_exits(w, code, changes, reason, when):
    daily, minutes = data(DAYS[:2], (code,))
    change(minutes, D1, changes, code)
    result = replay(DAYS[:2], [signal(code=code, weapon=w)], daily, minutes)[w]
    trade, = result["trades"]
    assert (trade["exit_reason"], trade["exit_at"]) == (reason, D1 + " " + when)


def test_cost_grid_reuses_frames_has_no_future_signal_and_respects_lots():
    daily, minutes = data(DAYS[:2])
    change(minutes, D1, {"10:30": 9.9})
    loads, progress = Counter(), []

    class Reader:
        def get(self, key):
            loads[key] += 1
            return minutes[key]

    grid = replay_costs(DAYS[:2], [signal()], daily, Reader(), progress=lambda *args: progress.append(args))
    assert loads == {(A, D0): 1, (A, D1): 1}
    assert progress == [(1, 2, D0), (2, 2, D1)]
    assert grid[.0025]["W3"]["return_pct"] > grid[.005]["W3"]["return_pct"] > grid[.01]["W3"]["return_pct"]
    trade, = grid[.005]["W3"]["trades"]
    assert trade["quantity"] == 1900
    assert trade["entry_fee"] == round((.0003 + .00001 + .0025) * 19000, 2)
    assert trade["exit_fee"] == round((.0003 + .00001 + .0005 + .0025) * 19000, 2)
    assert entry_quantity("688001", D0, 100., 20_000., ACCOUNT) == 0
    assert entry_quantity("688001", D0, 100., 20_500., ACCOUNT) == 203
    assert entry_quantity(A, D0, 10., 1005., ACCOUNT) == 0
    assert daily_limits(A, "", D0, 10.05) == {"limit_up": 11.06, "limit_down": 9.05}
    assert fill_reason("BUY", 10., 50_000, 100, daily_limits(A, "*ST", D0, 10.)) == "MISSING_LIMITS"
    with pytest.raises(ValueError, match="non-causal"):
        replay(DAYS[:2], [dict(signal(), signal_date=D1)], daily, minutes)
    with pytest.raises(ValueError, match="duplicate"):
        replay(DAYS[:2], [signal()], daily, {**minutes, (A, D0): minutes[A, D0] * 2})


def test_unresolved_cashflow_or_holdings_gap_is_visible_not_profit():
    daily, minutes = data(DAYS)
    changed = deepcopy(daily)
    changed[A, D1]["pre_close"] = 9.99
    result = replay(DAYS, [signal()], changed, minutes)["W3"]
    assert result["status"] == "BLOCKED"
    assert result["equity"] is result["return_pct"] is result["observed_return_pct"] is None
    assert result["missing"][0]["reason"] == "UNVERIFIED_CORPORATE_ACTION"
    assert result["equity_curve"][-1]["date"] == D0
    assert not any(audit_book(result).values())
    change(minutes, D1, {"15:00": 10.01})
    inconsistent = replay(DAYS, [signal()], daily, minutes)["W3"]
    assert inconsistent["missing"][0]["reason"] == "CLOSE_MISMATCH"
    assert inconsistent["return_pct"] is None
    del minutes[A, D1]
    result = replay(DAYS, [signal()], daily, minutes)["W3"]
    assert result["missing"][0]["count"] == 240
    assert result["max_drawdown_pct"] is result["return_pct"] is None
    assert result["observed_return_pct"] < 0
    assert result["periods"]["2026-H2"]["return_pct"] is None


def test_gap_stop_and_reentry_audit_are_based_on_actual_fills():
    daily, minutes = data(DAYS, (A, B))
    daily[A, D1]["open"] = 9.5
    change(minutes, D1, {"09:31": 9.85})
    change(minutes, D0, {"09:31": 10.8}, B)
    change(minutes, D3, {"15:00": 9.5})
    daily[A, D3]["close"] = 9.5
    picks = [dict(signal(), signal_date="2026-06-29"), signal(D0, B, sector="b"), dict(signal(D2), signal_date=D1)]
    book = replay(DAYS, picks, daily, minutes)["W3"]
    trade, = book["trades"]
    assert trade["decision_at"] == D1 + " 09:26" and trade["exit_at"] == D1 + " 09:31"
    assert trade["exit_price"] == 9.85 and trade["exit_reason"] == "gap_stop"
    assert book["orders"][1]["reason"] == "OVER_BUDGET"
    assert book["open_positions"][0]["entry_at"] == D2 + " 09:31"
    assert all(audit_book(book).values())
    for field, bad, test in (("fee", 0., "cash"), ("quantity", 101, "positions"),
                             ("decision_at", D0 + " 09:31", "causality")):
        corrupt = deepcopy(book)
        corrupt["orders"][0][field] = bad
        assert not audit_book(corrupt)[test]
    corrupt = deepcopy(book)
    corrupt["equity_curve"][1]["cash"] += 1
    assert not audit_book(corrupt)["cash"]
    corrupt = deepcopy(book)
    corrupt["open_positions"][0]["pending"] = None
    assert not audit_book(corrupt)["positions"]
    corrupt = deepcopy(book)
    corrupt["trades"][0]["entry_at"] = D2 + " 09:31"
    assert not audit_book(corrupt)["causality"]
    corrupt = deepcopy(book)
    corrupt["trades"][0]["signal_date"] = D1
    assert not audit_book(corrupt)["causality"]


def test_checkpoint_resumes_pending_order_after_two_interruptions(tmp_path):
    daily, minutes = data(DAYS)
    change(minutes, D0, {"09:32": 9.5})
    minutes[A, D1] = [(t, 9., 9., 100_000) for t, *_ in minutes[A, D1]]
    daily[A, D1].update(open=9., close=9.)
    daily[A, D2].update(open=9., pre_close=9., close=9., **daily_limits(A, "", D2, 9.))
    change(minutes, D2, {"09:31": 9.})
    checkpoint = tmp_path / "ledger-progress.json"
    keys = dict(strategies=["W3", "COMBO3"], slippages=(.005, .01))
    expected = replay_costs(DAYS, [signal()], daily, minutes, **keys)
    reads = []

    class Reader(dict):
        def prepare(self, day, codes):
            reads.append((day, codes))

    def interrupt(n, total, day):
        if n <= 2:
            raise RuntimeError("worker interrupted")

    for i in (0, 1):
        with pytest.raises(RuntimeError, match="interrupted"):
            replay_costs(DAYS, [signal()], daily, Reader(minutes), progress=interrupt, checkpoint=checkpoint, **keys)
        assert json.loads(checkpoint.read_text(encoding="utf-8"))["last_day_index"] == i
    resumed = replay_costs(DAYS, [signal()], daily, Reader(minutes), checkpoint=checkpoint, **keys)
    assert reads == [(D0, [A]), (D1, [A]), (D2, [A]), (D3, [])]
    assert resumed == expected
    assert all(audit_book(resumed[.005]["COMBO3"]).values())
    assert replay_costs(DAYS, [signal()], daily, {}, checkpoint=checkpoint, **keys) == expected
    with pytest.raises(ValueError, match="identity mismatch"):
        replay_costs(DAYS, [signal(sector="other")], daily, {}, checkpoint=checkpoint, **keys)
    with pytest.raises(ValueError, match="identity mismatch"):
        replay_costs(DAYS, [signal()], daily, {}, checkpoint=checkpoint, slippages=(.005,))
    with pytest.raises(ValueError, match="identity mismatch"):
        replay_costs(DAYS[:2], [signal()], daily, {}, checkpoint=checkpoint, **keys)


def test_three_winner_stress_respects_same_auction_and_checkpoint_identity(tmp_path):
    daily, bars = data(DAYS, (A, B))
    picks = [signal(), signal(code=B), signal(D1), signal(D2)]
    entries = [(day, A, "W3") for day in DAYS[:3]]
    checkpoint = tmp_path / "stress.json"

    def run(targets, **kwargs):
        return replay_costs(DAYS, picks, daily, bars, strategies=["W3"], slippages=(.01,),
                            omit_entries={(.01, "W3"): targets}, checkpoint=checkpoint, **kwargs)

    def interrupt(n, total, day):
        assert (n, total, day) == (1, len(DAYS), D0)
        raise RuntimeError("interrupted")

    with pytest.raises(RuntimeError, match="interrupted"):
        run(entries, progress=interrupt)
    with pytest.raises(ValueError, match="identity mismatch"):
        run([(D0, B, "W3"), *entries[1:]])
    progress = []
    book = run(entries, progress=lambda n, total, day: progress.append(day))[.01]["W3"]
    assert progress == DAYS[1:]
    assert [o["reason"] for o in book["orders"]] == [
        "OMITTED_WINNER_STRESS", "INDUSTRY_OCCUPIED", "OMITTED_WINNER_STRESS", "OMITTED_WINNER_STRESS"]
    assert not book["trades"] and book["cash"] == 50000 and all(audit_book(book).values())
    with pytest.raises(ValueError, match="omission count"):
        run([entries[0]] * 3)
    with pytest.raises(ValueError, match="unique signal"):
        run([*entries[:2], (D3, A, "W3")])


def test_loss_brake_only_uses_prior_session_exits_and_resumes_from_ledger(tmp_path):
    days = DAYS + ["2026-07-06", "2026-07-07"]
    daily, bars = data(days, (A, B, C))
    picks = []
    for i, code in enumerate((A, B, C, A, B)):
        picks.append(signal(days[i], code, "CG_BRAKE", code))
        # The first exit is positive before costs but negative after fees.
        price = (10.03, 9.5, 10.6, 10.6, 10.6)[i]
        change(bars, days[i+1], {"09:31": 9.5 if i < 2 else 10.6, "09:32": price}, code)
    rule = dict(weight=.25, stop=.04, take=.05, days=5, risk=.01, loss_brake=True)
    def run(**kwargs):
        return replay_costs(days, picks, daily, bars, slippages=(.01,), strategies=["CG_BRAKE"],
                            policies={"CG_BRAKE":rule}, **kwargs)[.01]["CG_BRAKE"]
    book = run()
    assert book["trades"][0]["pnl"] < 0
    assert all(audit_book(book).values())
    buys = [o for o in book["orders"] if o["side"] == "BUY"]
    for o, n, factor in zip(buys, (0, 0, 1, 2, 0), (1, 1, .5, .25, 1), strict=True):
        assert o["status"] == "MODELED_FILL"
        brake = o["loss_brake"]
        assert brake["prior_losses"] == n and brake["factor"] == factor
        assert o["budget"] == round(brake["base_budget"] * factor, 2)
    checkpoint = tmp_path / "brake.json"
    def interrupt(n, total, day):
        if day == D2:
            raise RuntimeError("interrupt after two losses")
    with pytest.raises(RuntimeError, match="two losses"):
        run(progress=interrupt, checkpoint=checkpoint)
    assert run(checkpoint=checkpoint) == book
    for field in ("prior_losses", "factor", "base_budget"):
        brake = buys[3]["loss_brake"]
        brake[field] += 1
        assert not all(audit_book(book).values())
        brake[field] -= 1
    del buys[3]["loss_brake"]
    assert not all(audit_book(book).values())


@pytest.mark.parametrize("breadth, budget", [(.1, 12500.), (.5, 4166.67), (.9, 12500.)])
def test_breadth_size_uses_the_same_observation_for_reservation_and_fill(breadth, budget):
    from server.engine.selection_study import entry_policy, policies
    rules = policies()
    daily, bars = data([D0])
    pick = signal(weapon="CG_TILT") | {"open_breadth": breadth}
    book = replay_costs([D0], [pick], daily, bars, slippages=(.01,),
                        strategies=["CG_TILT"], policies=rules)[.01]["CG_TILT"]
    order, = book["orders"]
    assert order["open_breadth"] == breadth and order["budget"] == budget
    assert order["quantity"] == entry_quantity(A, D0, 10., budget, book["fees"])
    assert book["open_positions"][0]["policy"] == entry_policy(rules["CG_TILT"], pick)
    assert all(audit_book(book).values())


def test_single_omission_and_scoped_minute_requests():
    daily, bars = data(DAYS, (A, B))
    reads = []

    class Minutes(dict):
        def prepare(self, day, codes):
            reads.append((day, codes))

    book = replay_costs(DAYS, [signal(), signal(code=B, weapon="W2")], daily, Minutes(bars),
                        strategies=["W3"], slippages=(.01,),
                        omit_entries={(.01, "W3"): (D0, A, "W3")})[.01]["W3"]
    assert reads == [(D0, [A]), (D1, []), (D2, []), (D3, [])]
    assert book["orders"][0]["reason"] == "OMITTED_WINNER_STRESS"


def _confirmed(days, picks, daily, bars, **options):
    from server.engine.selection_study import policies

    return replay_costs(days, picks, daily, bars, strategies=["CT_CONFIRM"],
                        policies=policies(), slippages=(.01,), **options)[.01]["CT_CONFIRM"]


def test_observed_opening_order_timestamp_survives_restart(tmp_path):
    class Observed(dict):
        open_time = "09:30"
    daily, bars = data(DAYS)
    source = Observed(daily)
    for row in source.values():
        row["auction_open"] = row["open"]
    path = tmp_path/"proof.json"
    def run():
        return replay(DAYS, [signal()], source, bars, strategies=["W3"],checkpoint=path)["W3"]
    before, after = run(), run()
    assert before == after and all(audit_book(after).values())
    assert before["orders"][0]["decision_at"] == D0+" 09:30"
    after["orders"][0]["decision_at"] = D0+" 09:26"
    assert not audit_book(after)["causality"]
    source[A,D0]["auction_open"] = float("nan")
    blocked = replay(DAYS,[signal()],source,bars,strategies=["W3"])["W3"]
    assert blocked["orders"][0]["reason"] == "MISSING_OPEN" and not blocked["trades"]


@pytest.mark.parametrize("name", ["PB_COST", "PB_LOCK"])
def test_profit_protection_uses_observed_closes_and_queues_a_later_sale(name):
    from server.engine.selection_study import policies

    daily, bars = data(DAYS)
    pick = dict(signal(weapon=name), reference=10., open_breadth=.75)
    def run():
        return replay_costs(DAYS, [pick], daily, bars, strategies=[name],
                            policies=policies(), slippages=(.01,))[.01][name]
    if name == "PB_COST":
        # A nominal gain is still below cost after both sides' charges.
        change(bars, D1, {"14:50":10.08, "14:51":9.97})
        expected = ("below_net_cost", D1+" 14:50", D1+" 14:51", 9.97)
    else:
        change(bars, D0, {"09:32":10.30, "09:33":10.15})
        change(bars, D1, {"09:31":9.92})
        expected = ("profit_lock", D0+" 09:33", D1+" 09:31", 9.92)
    result = run()
    assert all(audit_book(result).values())
    trade, = result["trades"]
    assert (trade["exit_reason"], trade["decision_at"], trade["exit_at"], trade["exit_price"]) == expected
    change(bars, D0, {"09:32":10.29})
    change(bars, D1, {"14:50":10.18})
    assert not run()["trades"]


def test_lock_suffix_does_not_erase_pullback_decision_days():
    from server.engine.selection_study import policies
    from tools.run_causal_research import _summary

    daily, bars = data(DAYS)
    change(bars, D1, {"09:32":10.30, "09:33":10.15})
    signals = [dict(signal(weapon="PB_LOCK"), open_breadth=.75), signal(weapon="W4_LOCK")]
    books = replay_costs(DAYS, signals, daily, bars, strategies=["PB_LOCK", "W4_LOCK"],
                         policies=policies(), slippages=(.01,))
    coverage = [{"W4":1, "PB_LOCK":1}, {"W4":1, "PB_LOCK":0}, {"W4":1}]
    rows = {r["strategy"]:r for r in _summary(books, coverage)}
    assert rows["PB_LOCK"]["trades"] == 1
    assert [(rows[n]["eligible_days"], rows[n]["decision_days"]) for n in ("PB_LOCK", "W4_LOCK")] == [(1, 2), (3, 3)]


@pytest.mark.parametrize("name", ["GW_CLOSE","GW_VWAP","GW_CONFIRM","SM_WEAK","SM_CONFIRM"])
@pytest.mark.parametrize("clock", ["09:26","09:30"])
def test_weakness_exit_and_confirmation_preserve_next_bar_and_t_plus_one(name, clock):
    from server.engine.selection_study import policies

    daily, bars = data(DAYS)
    class Timed(dict):
        open_time = clock
    daily = Timed(daily)
    pick = dict(signal(weapon=name), reference=10., open_breadth=.5)
    def book():
        return replay_costs(DAYS, [pick], daily, bars, strategies=[name],
                            policies=policies(), slippages=(.01,))[.01][name]
    change(bars, D0, {"09:31":10.01,"15:00":9.9})
    daily[A,D0]["close"] = daily[A,D1]["pre_close"] = 9.9
    change(bars, D1, {"09:31":9.9,"10:29":9.85,"10:30":9.9,"10:31":9.95,"10:32":10.6})
    result = book()
    assert all(audit_book(result).values())
    trade, = result["trades"]
    if name in ("GW_CONFIRM","SM_CONFIRM"):
        assert trade["entry_at"] == D0+" 09:32"
        result["orders"][0]["confirmation_price"] = 10.
        assert not audit_book(result)["causality"]
    elif name in ("GW_CLOSE","SM_WEAK"):
        assert (trade["decision_at"], trade["exit_at"]) == (D0+" 15:00", D1+" 09:31")
        for day in DAYS[1:]:
            daily[A,day].update(open=9., close=9., limit_down=9.)
            bars[A,day] = [(t,9.,9.,q) for t,p,v,q in bars[A,day]]
        daily[A,D2]["pre_close"] = daily[A,D3]["pre_close"] = 9.
        locked = book()
        assert not locked["trades"] and len(locked["open_positions"]) == 1
        assert locked["orders"][-1]["status"] == "PENDING"
        assert locked["orders"][-1]["unfilled"]["LIMIT_DOWN"] == 3*240
    else:
        assert (trade["decision_at"], trade["exit_at"]) == (D1+" 10:30", D1+" 10:31")
        bars[A,D1] = [(t,p,None if t=="10:30" else v,q) for t,p,v,q in bars[A,D1]]
        assert any(g["reason"]=="MISSING_VWAP" for g in book()["missing"])


def test_confirmation_does_not_mark_the_position_before_entry_or_release_a_slot_early():
    daily, bars = data(DAYS, (A, B))
    picks = [dict(signal(weapon="CT_CONFIRM"), reference=10.),
             dict(signal(D1, B, "CT_CONFIRM", "b"), reference=10.)]
    # Re-reading this 09:31 quote after the 09:32 buy would trigger a spurious take-profit.
    change(bars, D0, {"09:31": 10.8, "09:32": 10.02})
    change(bars, D1, {"09:31": 10.71, "09:32": 10.42})
    book = _confirmed(DAYS, picks, daily, bars)
    buy, blocked, sell = book["orders"]
    assert buy["reserved_at"] == D0+" 09:26" and buy["decision_at"] == D0+" 09:31"
    assert buy["confirmation_price"] == 10.8 and buy["confirmation_volume"] == 100_000
    assert buy["fill_at"] == D0+" 09:32" and buy["price"] == 10.02
    assert buy["quantity"] == entry_quantity(A, D0, 10., buy["budget"], book["fees"])
    assert blocked["reason"] == "SLOTS_FULL"
    assert sell["decision_at"] == D1+" 09:31" and sell["fill_at"] == D1+" 09:32"
    assert book["trades"][0]["entry_decision_at"] == buy["decision_at"]
    assert all(audit_book(book).values())
    for key, value in (("reserved_at", D0+" 09:27"), ("decision_at", D0+" 09:26"),
                       ("fill_at", D0+" 09:31"), ("confirmation_price", 10.),
                       ("previous_close", 10.1), ("confirmation_volume", 0)):
        bad = deepcopy(book)
        bad["orders"][0][key] = value
        assert not audit_book(bad)["causality"]
    omitted = _confirmed(DAYS, picks[:1], daily, bars,
                         omit_entries={(.01, "CT_CONFIRM"): (D0, A, "CT_CONFIRM")})
    assert omitted["orders"][0]["reason"] == "OMITTED_WINNER_STRESS"
    assert omitted["orders"][0]["decision_at"] == D0+" 09:31" and all(audit_book(omitted).values())


@pytest.mark.parametrize("opening,last,confirmation,volume,fill,liquidity,reason", [
    (10., 10., None, 1, 10., 100_000, "MISSING_0931"),
    (10., None, 10.1, 1, 10., 100_000, "INVALID_PREVIOUS_CLOSE"),
    (10., 10.1, 10.2, 1, 10., 100_000, "INVALID_PREVIOUS_CLOSE"),
    (10.1, 10., 10.1, 1, 10., 100_000, "OPEN_NOT_CONFIRMED"),
    (9.9, 10., 10., 1, 10., 100_000, "OPEN_NOT_CONFIRMED"),
    (10., 10., 10.1, 0, 10., 100_000, "OPEN_NOT_CONFIRMED"),
    (10., 10., 10.1, None, 10., 100_000, "MISSING_VOLUME"),
    (10., 10., 11.1, 1, 10., 100_000, "INVALID_PRICE"),
    (10., 10., 10.1, 1, None, 100_000, "MISSING_0932"),
    (10., 10., 10.1, 1, 10., 1, "INSUFFICIENT_VOLUME"),
    (10., 10., 10.1, 1, 11., 100_000, "LIMIT_UP"),
    (10., 10., 10.1, 1, 10.9, 100_000, "OVER_BUDGET"),
])
def test_confirmation_failures_never_promote_a_substitute_or_use_a_later_quote(
        opening, last, confirmation, volume, fill, liquidity, reason):
    daily, bars = data([D0])
    daily[A, D0]["open"] = opening
    bars[A, D0] = [(t, p, 10., v) for t, p, v in (("09:31", confirmation, volume),
                      ("09:32", fill, liquidity), ("09:33", 10., 100_000)) if p is not None]
    book = _confirmed([D0], [dict(signal(weapon="CT_CONFIRM"), reference=last)], daily, bars)
    assert book["orders"][0]["reason"] == reason
    assert not book["open_positions"] and not book["trades"] and book["cash"] == 50000
    assert bool(book["missing"]) == reason.startswith(("MISSING", "INVALID"))
    assert all(audit_book(book).values())


def test_fixed_budget_ignores_equity_abandons_short_cash_and_isolates_omission():
    from server.engine.selection_study import policies

    name = "FB_STEADY"
    daily, bars = data(DAYS, (A, B))
    change(bars, D1, {"09:31": 11.0, "09:32": 11.0}, A)
    change(bars, D3, {"09:31": 11.0, "09:32": 11.0}, B)
    picks = [signal(D0, A, name, "CAPCO:C39"), signal(D2, B, name, "CAPCO:J66")]
    rules = {name: policies()[name]}
    full = replay_costs(DAYS, picks, daily, bars, slippages=(.01,), strategies=[name], policies=rules)[.01][name]
    assert full["fixed_budget"] == 10000. and all(audit_book(full).values())
    assert len(full["trades"]) == 2 and full["trades"][0]["pnl"] > 0
    buys = [o for o in full["orders"] if o["side"] == "BUY"]
    assert [o["budget"] for o in buys] == [10000., 10000.]
    omitted = replay_costs(DAYS, picks, daily, bars, slippages=(.01,), strategies=[name], policies=rules,
                           omit_entries={(.01, name): (D0, A, name)})[.01][name]
    assert all(audit_book(omitted).values()) and len(omitted["trades"]) == 1
    assert omitted["trades"][0] == full["trades"][1]
    assert omitted["orders"][0]["reason"] == "OMITTED_WINNER_STRESS"
    bad = deepcopy(full)
    bad["orders"][0]["budget"] = 9999.
    assert not audit_book(bad)["cash"]
    short = replay_costs([D0], picks[:1], daily, bars, slippages=(.01,), capital=9999.,
                         strategies=[name], policies=rules)[.01][name]
    assert short["orders"][0]["reason"] == "LOT_OR_CASH" and not short["open_positions"]
    assert all(audit_book(short).values())
