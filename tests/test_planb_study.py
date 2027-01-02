"""Regression cases for clock, selection, costs, frozen capital and the one-factor study."""
import json
from datetime import date, timedelta
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from server.engine import planb_study as study
from server.engine.causal_research import Daily


def test_independent_factors_do_not_drop_the_lower_bound_or_missing_values():
    rows = pd.DataFrame(dict(ret10_prev=[-6, 5, 5, 50, 50, 90, 3, np.nan],
                             ma5=[9, 9, 11, 9, 11, 9, 9, 9], main_net_inflow=5,
                             cf5_ratio=[8, 8, 8, 8, 8, 8, 5, 8], cf5=10,
                             is_main=True, industry="A", amount=3e8, amt5=3e8, change_pct=1, close=10, ma20=8))
    def ids(variant):
        return study.filter_rows(rows, "main", variant, {"A"}).index.tolist()
    assert ids("old") == ids("no_positive5") == [1]
    assert ids("no_ma5") == [1, 2]
    assert ids("cap80") == [1, 3]
    assert ids("gemini") == [1, 2, 3, 4]
    assert ids("no_cap") == [1, 3, 5]
    assert ids("cf5_5") == [1, 6]
    prod = study.plan._filter(rows, 0, 6.5, 2e8, inds={"A"}, ret10_hi=12, min_cf5_ratio=8)
    assert prod.index.tolist() == ids("old")
    rows.loc[0, ["ret10_prev", "cf5", "cf5_ratio"]] = [0., -10., -1.]
    rows.loc[1, ["cf5", "cf5_ratio"]] = [5., 5.]
    rows.loc[6, ["cf5", "cf5_ratio"]] = [1., 1.]
    assert ids("old") == [] and ids("cf5_5") == [1]
    assert ids("no_ratio") == [1, 6]
    assert ids("cf5_3") == [1]
    assert ids("no_floor5") == [0, 1, 6]
    rows.loc[0, "cf5_ratio"] = np.nan
    assert ids("no_floor5") == [1, 6]


def test_threshold_changes_local_ranks_but_does_not_rescore_fixed_pool():
    rows = pd.DataFrame(dict(cf5_ratio=[8., 9., 3.], main_net_inflow=[10., 5., 8.],
                             amount=100., industry=["A", "A", "B"]), index=list("ABC"))
    def ids(frame):
        return {k: [p["stock_code"] for p in v] for k, v in study.ranking_lists(frame).items()}
    result = ids(rows)
    assert result == ids(rows.iloc[::-1])
    assert result["main.pool_8"] == ["B", "A"]
    assert result["main.fixed_8"] == ["A", "B"]
    assert result["main.fixed_3"] == result["main.pool_0"] == list("ABC")
    assert result["main.today_3"] == list("ACB")
    assert result["main.five_3"] == list("BAC")
    assert result["main.amount_0"] == list("ABC")
    assert set(result) == {"main." + v for v in study.RANK_CASES}
    rows["industry"] = "A"
    rows["cf5_ratio"] = [2., 8., 9.]
    rows["main_net_inflow"] = [15., 1., 5.]
    assert ids(rows)["main.fixed_8"] == ["C", "B"]
    assert ids(rows)["main.fixed_0"] == ["C", "A"]


def test_volume_vetoes_use_strict_below_and_distinct_windows():
    assert all(study.volume_gates(.90, .90, .99).values())
    assert study.volume_gates(.89, .91, 1.) == dict(vol90=False, joint=True, full90=True, fulljoint=True)
    assert not any(study.volume_gates(.89, .89, .99).values())
    with pytest.raises(ValueError):
        study.volume_gates(1., 1., np.nan)
    assert study.MIXES["mix.fixed_5_joint"] == ("main.fixed_5", "ice.old", "dip.joint")
    assert study.MIXES["mix.fixed_5_no_dip"] == study.MIXES["mix.fixed_5_vol90"][:2]


def test_capacity_filters_use_signal_liquidity_without_resorting_or_backfilling():
    rows = [dict(industry="A", amount=1.5e9), dict(industry="B", amount=5e8),
            dict(industry="其他", amount=10e9)]
    for row, strategy in zip(rows, study.STRATEGIES.values()):
        row["strategy_key"] = strategy
    selected = dict.fromkeys(study.BAND_BASES, rows)
    study.capacity_cases(selected, dict(entry="2026-07-01", turnover=1.5e12, sector_relative={"A": 1., "B": .95}))
    for base in study.SIZE_BASES:
        assert selected[base + "_m2"] == rows and base + "_m1" not in selected
        assert selected[base + "_s1"] == selected[base + "_small"] == selected[base + "_fading"] == [rows[1]]
        assert selected[base + "_s2"] == selected[base + "_share"] == [rows[0]]
        assert selected[base + "_s5"] == [rows[2]]
        assert selected[base + "_large"] == [rows[0], rows[2]]
    assert set(selected) <= set(study.CASES)
    base = study.CAPACITY_BASE
    assert selected[base + "_rel100"] == selected[base + "_small"] == [rows[1]]
    assert selected[base + "_turn15_sector100"] == selected[base + "_share"] == [rows[0]]
    assert base + "_turn15_sector100_rel100" not in selected
    assert selected[base + "_rel105"] == rows[:2]
    assert selected[base + "_sector95_rel100"] == [rows[1]]
    assert selected[base + "_turn15_rel100_amt10"] == [rows[1]]
    assert selected[base + "_rel100_only_main"] == rows[1:]
    assert selected[base + "_turn15_sector100_rel100_only_ice"] == rows[::2]
    assert base + "_turn20" not in selected and base + "_rel100_omit7" not in selected
    assert selected[base + "_rel100_omit8"] == [rows[1]]
    assert base + "_amt5" not in selected
    assert selected[base] == rows


def test_regime_caps_use_strict_shares_and_keep_both_original_lists():
    rows = [dict(strategy_key="first_dip", amount=amount)
            for amount in (6e9, 4.5e9, 3e9, 3e9 - 1)]
    selected = dict.fromkeys(study.REGIME_BASES, rows)
    study.regime_cases(selected, dict(turnover=3e12, regular_turnover=90, regular_avg20=100))
    for base in study.REGIME_BASES:
        assert all(base + suffix in study.CASES for suffix in study.REGIME_SUFFIXES)
        assert selected[base] == selected[base + "_hotfree"] == selected[base + "_combined"] == rows
        assert selected[base + "_hot15"] == rows[2:]
        assert selected[base + "_hot20"] == rows[1:]
        assert selected[base + "_cap10"] == selected[base + "_mild"] == rows[3:]
        assert selected[base + "_lowdip"] == selected[base + "_lowmild"] == rows
    assert set(selected) <= set(study.CASES)


@pytest.mark.parametrize("total,volume,low,mild", [
    (2.5e12, 90, False, True), (2.5e12 - 1, 99, True, True),
    (2e12, 100, True, False), (2e12 - 1, 101, True, False),
])
def test_regime_limits_only_apply_to_the_intended_branches(total, volume, low, mild):
    base = study.CAPACITY_BASE
    rows = [dict(strategy_key=sk, amount=3e9) for sk in study.STRATEGIES.values()]
    selected = {base: rows}
    study.regime_cases(selected, dict(turnover=total, regular_turnover=volume, regular_avg20=100))
    for suffix in ("_cap10", "_hot15", "_hot20", "_hotfree"):
        assert base + suffix not in selected
    assert selected[base + "_dip10"] == rows[:2]
    assert selected[base + "_mild"] == (rows[:2] if mild else rows)
    assert selected[base + "_lowdip"] == (rows[:2] if low else rows)
    assert selected[base + "_lowmild"] == (rows[:2] if low and mild else rows)
    assert selected.get(base + "_combined", []) == (rows[:2] if mild else [])
    assert selected.get(base + "_free20", []) == (rows if total >= 2e12 else [])
    assert selected[base + "_dipfree20"] == (rows if total >= 2e12 else rows[:2])


def test_regime_standalone_dip_needs_no_flow_or_industry_data():
    rows = [dict(strategy_key="first_dip", amount=1e9)]
    selected = {"dip.vol90": rows}
    study.regime_cases(selected, dict(flow_ready=False, turnover=2e12, regular_turnover=95, regular_avg20=100))
    assert selected == {"dip.vol90" + s: rows for s in ("", *study.REGIME_SUFFIXES)}


def item(code="600001", track="domestic_mainline"):
    r = dict(stock_code=code, stock_name=code, strategy_key=track, close=10.)
    return dict(r, verified_plan=study.plan.build_operation_plan(
        r, signal_date="2026-03-01", buy_date="2026-03-02", sell_date="", rank=1))


def bar(price=10., volume=1e6):
    return dict(suspended=False, excluded=False, auction_open=10., pre_close=10., close=price, high=price,
                open=10., limit_up=11., limit_down=9., vol_ratio=1., ma5=10., ma10=10.,
                minutes=[(t, price, volume) for t in study._GRID])


def test_independent_breadth_bounds():
    assert study.confirm("mix.gemini", item(), bar(), 49) == "BREADTH"
    assert isinstance(study.confirm("mix.gemini", item(track="first_dip"), bar(), 49), dict)
    assert study.confirm("main.no_floor", item(), bar(), 86) == "BREADTH"
    assert study.confirm("main.no_ceiling", item(), bar(), 49) == "BREADTH"


def test_gate_clock_and_no_inversion_on_missing_auction():
    gates = study.market_gates(2e12, 2e12, True, True, 49, 50)
    assert tuple(gates) == study.GATES and not gates["breadth"]
    assert all(v for k, v in gates.items() if k != "breadth")
    missing = study.market_gates(1.5e12, 2e12, False, False, 52, None)
    assert missing["redopen"] is None and missing["recovery"] is None
    assert missing["amount15"] and not missing["amount20"]
    assert len(study.CASES) == len(set(study.CASES))


def test_independent_signals_deduplicate_and_reprice_without_changing_lots():
    live = {}
    info = dict(signal="2026-03-01", entry="2026-03-02", breadth=60)
    bars = {"600001": bar(10.01)}
    selected = {"main.old": [item()], "main.no_ratio": [item()]}
    assert not study.independent_signals(live, selected, info, bars, bars)
    assert len(live) == 1
    s, = live.values()
    assert s["cases"] == ["main.old", "main.no_ratio"]
    p, = s["state"]["open_positions"]
    assert p["initial_shares"] == study.entry_quantity(
        "600001", info["entry"], p["limit_price"], p["budget_yuan"], study.costs(100))
    assert p["initial_shares"] < study.entry_quantity(
        "600001", info["entry"], 10., p["budget_yuan"], study.costs(25))
    info.update(signal="2026-03-02", entry="2026-03-03")
    bars["600001"] = dict(bar(10.8), pre_close=10.01)
    bars["600001"]["minutes"][2:] = [(t, 9.8, 100000) for t in study._GRID[2:]]
    sale, = study.independent_signals(live, {}, info, bars, bars)
    assert sale["status"] == "CLOSED" and sale["trade"]["partial_exit_at"].endswith("09:32:00")
    assert sale["trade"]["exit_at"].endswith("09:34:00")
    assert sale["returns"]["25"] > sale["returns"]["50"] > sale["returns"]["100"]
    assert not live
    assert isinstance(study.confirm("main.no_floor", item(), bar(), 49), dict)
    assert isinstance(study.confirm("main.no_ceiling", item(), bar(), 85), dict)


def test_positions_occupy_cash_and_exits_wait_for_another_minute():
    state = study.planb_auction.initial()
    info = dict(signal="2026-03-01", entry="2026-03-02", breadth=60)
    bars = {"600001": bar(10.01), "600002": bar(10.01)}
    row = study.settle(state, "main.old", info, [item(c) for c in bars], bars, bars, study.costs(25))
    assert len(row["positions"]) == 2 and row["cash"] < 2000
    assert row["orders"][0]["price"] == 10.01 and row["orders"][0]["stamp"] == "09:31"
    assert row["equity"] < 50000
    info.update(signal="2026-03-02", entry="2026-03-03")
    bars["600003"] = bar()
    for c in ("600001", "600002"):
        bars[c] = dict(bar(11.), pre_close=10.01)
        bars[c]["minutes"][0] = ("09:31", 10.8, 1e6)
        bars[c]["minutes"][1] = ("09:32", 10.9, 1e6)
    row = study.settle(state, "main.old", info, [item("600003")], bars, bars, study.costs(25))
    assert not row["orders"]
    for p in state["open_positions"]:
        assert p["partial_exit_signal_at"].endswith("09:31:00")
        assert p["partial_exit_at"].endswith("09:32:00") and p["partial_exit_price"] == 10.9
    with pytest.raises(study.MissingPosition):
        study.settle(state, "main.old", info, [], bars, dict.fromkeys(bars), study.costs(25))


def test_locked_unfilled_and_cost_stress():
    def trial(row, bps):
        state = study.planb_auction.initial()
        info = dict(signal="2026-03-01", entry="2026-03-02", breadth=60)
        return study.settle(state, "main.old", info, [item()], {"600001": bar()}, {"600001": row}, study.costs(bps))
    with pytest.raises(study.MissingPosition, match="frozen-order"):
        trial(None, 25)
    evidence = dict(bar(10.75), first_only="archive")
    evidence["minutes"] = evidence["minutes"][:1]
    assert trial(evidence, 25)["rejected"]["600001"] == "LIMIT_PRICE_EXCEEDED"
    with pytest.raises(study.MissingPosition, match="unresolved intraday"):
        trial(dict(bar(), first_only="archive"), 25)
    assert trial(bar(11), 25)["rejected"]["600001"] == "LIMIT_UP"
    assert trial(bar(volume=100), 25)["rejected"]["600001"] == "INSUFFICIENT_VOLUME"
    assert trial(bar(), 25)["cash"] > trial(bar(), 50)["cash"] > trial(bar(), 100)["cash"]


def test_small_artificial_panel_save_resume_and_late_data(tmp_path):
    days = [(date(2026, 1, 1) + timedelta(days=i)).isoformat() for i in range(65)]
    codes = {f"60000{i}": i for i in range(6)}
    shape = (len(days), len(codes))
    data = {key: np.full(shape, val, dtype=float) for key, val in dict(
        open=10, high=10, low=10, close=10, pre_close=10, amount=3e8, volume=3e7,
        flow=3e7, auction_open=10.01, available=20260501160000).items()}
    for key in ("exists", "price_history", "regular_history", "suspended", "excluded", "unknown_name"):
        data[key] = np.full(shape, key in ("exists", "price_history", "regular_history"))
    data["close"][59, 0] = 11
    data["pre_close"][60, 0] = 11
    data["close"][60, 0] = 10.9
    data["pre_close"][61, 0] = 10.9
    daily = Daily(data, days, codes)
    daily.industry_publications = [("2025-01-01", dict.fromkeys(codes, "A"))]
    market = SimpleNamespace(folder=tmp_path, daily=daily, calendar=days, sse_closes=[3000.] * len(days), hashes={}, sources={},
                             progress=lambda *a: None, prepare=lambda *a: None, get=lambda key: [])
    request = dict(start=days[60], source_start=days[60], end=days[-1])
    u = study.Universe(market)
    _, info = u.snapshot(61)
    assert not info["flow_ready"]
    assert info["turnover"] == 1.8e9 and not info["gates"]["trend"]
    assert info["regular_turnover"] == info["regular_avg20"] == 1.8e9
    assert info["ew_to_ma20"] > 1
    assert not info["gates"]["height"]
    market.sse_closes[61] = 9999.
    data["amount"][61] = 1e12
    assert study.Universe(market).snapshot(61)[1]["gates"] == info["gates"]
    after = study.Universe(market).snapshot(62)[1]
    assert after["regular_avg20"] == (19 * 1.8e9 + 6e12) / 20 and after["prior_turnover20"] == 1.8e9
    data["available"][:] = [[int(d.replace("-", "")+"163000")] for d in days]
    _, info = u.snapshot(61)
    assert info["flow_ready"]
    receipt = study.run(market, request)
    assert receipt == study.run(market, request)
    report = json.loads((tmp_path/"replay.json").read_bytes())
    assert len(report["coverage"]) == 5
    assert report["summary"]["main.old:25"]["bought"] == 0
    assert not report["real_order_authority"]
    assert set(report["quarters"]) == {"2026Q1"}
    assert "mix.gemini:25" in report["summary"]
    assert report["summary"]["mix.cf5_5_amount20:25"]["status"] == "COMPLETE"
    market.hashes["planb-dividends.json"] = "changed"
    with pytest.raises(ValueError, match="checkpoint"):
        study.run(market, request)


def test_first_dip_requires_proof_no_stop_could_queue_on_partial_entry_day():
    def replay(low):
        quote = dict(bar(10.), first_only="archive", low=low)
        quote["minutes"] = quote["minutes"][:1]
        info = dict(signal="2026-03-01", entry="2026-03-02", breadth=60)
        row = {"600001": quote}
        return study.settle(study.planb_auction.initial(), "dip.old", info,
                            [item(track="first_dip")], row, row, study.costs(25))
    assert replay(9.61)["drawdown"] is None
    assert replay(9.61)["positions"]
    with pytest.raises(study.MissingPosition, match="unresolved intraday"):
        replay(9.60)


def test_previously_queued_sale_needs_full_opening_fill_to_use_first_minute_alone():
    def replay(*, volume=168800, partial=False, queued=True):
        state = study.planb_auction.initial()
        bars = {"600001": bar()}
        info = dict(signal="2026-03-01", entry="2026-03-02", breadth=60)
        study.settle(state, "main.old", info, [item()], bars, bars, study.costs(25))
        p, = state["open_positions"]
        if queued:
            study.paper._queue_paper_exit(p, "2026-03-02 15:00:00", "TIME_CUT", partial=partial)
        info.update(signal="2026-03-02", entry="2026-03-03")
        bars["600001"].update(minutes=[("09:31", 9.90, volume)], first_only="public")
        return study.settle(state, "main.old", info, [], bars, bars, study.costs(25))

    row = replay()
    assert not row["positions"] and row["cash"] == row["equity"]
    sold, = row["sold"]
    assert sold["exit_at"] == "2026-03-03 09:31:00" and sold["first_minute_source"] == "public"
    for params in (dict(volume=100), dict(partial=True), dict(queued=False)):
        with pytest.raises(study.MissingPosition):
            replay(**params)


def test_dividend_on_sale_day_is_paid_once_and_only_after_order_freeze():
    state = study.planb_auction.initial()
    info = dict(signal="2026-03-01", entry="2026-03-02", breadth=60)
    quote = {"600001": bar()}
    study.settle(state, "main.old", info, [item()], quote, quote, study.costs(25))
    p = state["open_positions"][0]
    study.paper._queue_paper_exit(p, "2026-03-02 15:00:00", "HARD_STOP")
    info.update(signal="2026-03-02", entry="2026-03-03")
    quote["600001"].update(pre_close=9.8, dividend=dict(event_id="example", pay_date=info["entry"],
                            ex_date=info["entry"], gross_per_share=.2))
    result = study.settle(state, "main.old", info, [], quote, quote, study.costs(25))
    sold = result["sold"][0]
    assert sold["net_dividends"] == sold["shares"] * .16
    assert result["equity"] == round(50000 + sold["pnl_yuan"], 2)
    assert result["cash"] == result["equity"]
