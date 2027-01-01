import numpy as np
import pandas as pd
import pytest

from server.engine.causal_replay import audit_book, replay_costs, _trigger
from server.engine.causal_research import build_signals
from server.engine.close_study import _account
from server.engine.selection_study import IDEAS, budget_fraction, choose, entry_policy, minute_selections, policies
from tests.test_causal_replay import DAYS, A, data, signal
from tools import run_causal_research as job
from tools import cross_review_replay as reviewer


def example():
    days = pd.bdate_range("2026-01-05", periods=65).strftime("%Y-%m-%d").tolist()
    p = 10+np.arange(len(days))*.03
    p[-2:] += .2
    frame = pd.DataFrame(dict(stock_code=A,trade_date=days,open=p,close=p,low=p-.04,high=p+.04,
        amount=2e8,pre_close=np.r_[9.97,p[:-1]],available=np.nan,flow=np.nan,excluded=False,suspended=False))
    frame.loc[frame.index[-2],"amount"] = 3e8
    empty = pd.DataFrame(columns=["stock_code","effective","available","value"])
    daily = build_signals(frame, days, empty, empty, days[-1], days[-2])[1]
    return daily, days


def test_classification_publication_cutoff_and_whole_vintage_replacement(tmp_path):
    daily, days = example()
    path = tmp_path / "industry_evidence.json"
    doc = dict(schema="probiga.capco-industry.v1", snapshots=[
        dict(period_end="2025-06-30", published="2025-09-30", members={A:"J66"},
             received_at="2027-01-01T00:00:01+08:00", sha256="a"*64),
        dict(period_end="2025-12-31", published=days[-1], members={"000009":"C39"},
             received_at="2027-01-01T00:00:02+08:00", sha256="b"*64)])
    def bind():
        path.write_text(job.json.dumps(doc))
        digest = job._hash(path.read_bytes())
        hashes = {}
        daily.industry_publications = job.industry_publications(tmp_path, digest, hashes)
        assert hashes == {path.name:digest}
    def leaders():
        return [s for s in choose(daily,days,days[-1],days[-2],opening_filter=True)[0]
                if s["weapon"]=="G_TREND"]
    daily.open_industries[days[-1]] = np.array(["银行"])
    assert leaders()[0]["industry"] == "银行"
    bind()
    assert leaders()[0]["industry"] == "CAPCO:J66"
    assert leaders()[0]["industry_published"] == "2025-09-30"
    doc["snapshots"][1]["published"] = days[-2]
    bind()
    assert leaders()[0]["industry"] == ""
    with pytest.raises(ValueError, match="digest mismatch"):
        job.industry_publications(tmp_path, "0"*64, {})
    doc["snapshots"].reverse()
    with pytest.raises(ValueError, match="chronology"):
        bind()


def test_cohort_respects_prior_industry_and_twenty_return_correlation():
    from server.engine.selection_study import _cohort
    x = np.arange(20.)
    returns = np.column_stack([x, -x, x*2, np.ones(20), -x, -x])
    mask = np.ones(6, bool)
    scores = np.arange(6.)[::-1]
    industry = np.array(["A","A","B","C","","D"])
    assert _cohort(mask, scores, industry, returns) == (0,5)
    mask[-1] = False
    assert _cohort(mask, scores, industry, returns) == (0,)


def test_pair_omission_cannot_create_an_opening_substitute():
    from tests.test_causal_replay import B
    name = "NC_COIL_PAIR"
    daily, bars = data(DAYS, (A,B))
    picks = [signal(code=A, weapon=name, sector="CAPCO:C37"),
             signal(code=B, weapon=name, sector="CAPCO:J66")]
    def run(omit=None):
        book = replay_costs(DAYS,picks,daily,bars,slippages=(.01,),policies={name:policies()[name]},
                            omit_entries=omit)[.01][name]
        assert all(audit_book(book).values())
        return {p["code"] for p in book["open_positions"]}
    assert run() == {A,B}
    assert run({(.01,name):(DAYS[0],A,name)}) == {B}
    picks[1]["industry"] = picks[0]["industry"]
    assert run() == {A}


def test_fixed_slot_locked_even_when_opening_fails():
    daily, days = example()
    daily.industry_publications = (("2025-12-01", {A:"CAPCO:C37"}),)
    def select():
        return choose(daily, days, days[60], days[-2], opening_filter=True)
    before, _ = select()
    name = "FB_DRIFT"
    assert [p["date"] for p in before if p["weapon"] == name] == [days[60]]
    daily.data.get("auction_open", daily.data["open"])[60,0] *= 1.05
    after, coverage = select()
    assert not [p for p in after if p["weapon"] == name]
    planned = [r["fb_candidates"][name] for r in coverage if name in r.get("fb_candidates", {})]
    assert len(planned) == 1 and planned[0]["reason"] == "OPEN_FILTER"
    assert planned[0]["fixed_budget"] == 10000 and planned[0]["code"] == A
    daily.industry_publications = ((days[60], {A:"CAPCO:C37"}),)
    assert name not in select()[1][0].get("fb_candidates", {})


def test_rotation_uses_same_observable_members_for_both_breadths():
    from server.engine.selection_study import _rotation
    close = np.full((26, 30), 10.)
    close[19,:5] = 9.
    close[24,:] = 11.
    industries = np.repeat(["A","B"], 15)
    members = np.ones(30, dtype=bool)
    members[-1] = False
    gain = _rotation(close, 24, industries, members, close[5:25].mean(axis=0))
    assert np.allclose(gain[:15], 5/15) and np.isnan(gain[15:]).all()


def test_fixed_budget_no_replacement_or_share_drift():
    from tests.test_causal_replay import B, change
    name = "FB_DRIFT"
    days = pd.bdate_range("2026-01-05", periods=20).strftime("%Y-%m-%d").tolist()
    daily, bars = data(days, (A, B))
    change(bars, days[1], {"09:31":11., "09:32":10.9})
    picks = [signal(days[0], A, name), signal(days[0], B, name, "b"), signal(days[10], A, name)]
    def run(omit=None, capital=50000.):
        book = replay_costs(days, picks, daily, bars, strategies=[name], capital=capital,
                            slippages=(.01,), policies={name:policies()[name]}, omit_entries=omit)[.01][name]
        assert all(audit_book(book).values())
        return book
    raw = run()
    stress = run({(.01,name):(days[0],A,name)})
    assert raw["orders"][1]["reason"] == stress["orders"][1]["reason"] == "SLOTS_FULL"
    assert len(raw["trades"]) == 2 and raw["trades"][0]["pnl"] > 0
    assert [raw["trades"][1]] == stress["trades"]
    assert all(o["budget"] == 10000 for o in raw["orders"] if o["side"] == "BUY" and o["quantity"])
    raw["orders"][0]["budget"] += .01
    assert not audit_book(raw)["cash"]
    assert all(o["reason"] == "LOT_OR_CASH" for o in run(capital=9500.)["orders"])


def test_close_and_morning_are_distinct_information_sets():
    daily, dates = example()
    def picks(opening):
        return choose(daily, dates, dates[-1], dates[-2],opening_filter=opening)[0]
    early = picks(False)
    assert {s["weapon"] for s in early} == {"G_TREND","JOINT"}
    assert early == picks(True)
    daily.data["high"][-1] += 10
    daily.data["close"][-1] += 10
    assert early == picks(True)
    daily.data["open"][-1] += 1
    assert early == picks(False) and not picks(True)


def test_pullback_controls_do_not_change_rank_or_use_future_bars():
    daily, dates = example()
    data = daily.data
    close = np.linspace(9., 10.5, len(dates))
    close[-21:] = np.r_[np.linspace(10.7, 11.2, 16), 11.24, 11.25, 10.96, 11., 11.01]
    data["close"][:, 0] = close
    data["pre_close"][1:, 0] = close[:-1]
    data["open"][:, 0] = close-.02
    data["low"][:, 0], data["high"][:, 0] = close-.06, close+.04
    data["amount"][-2], data["open"][-1] = 1.2e8, 11.01
    def names(morning=True, ratio=None):
        picked, _ = choose(daily, dates, dates[-1], dates[-2], opening_filter=morning,
                           auctions={dates[-1]:dict(red_open=ratio)})
        return {s["weapon"] for s in picked}
    original = names()
    controls = {"C_TIME", "CT_HOLD", "CT_TAKE", "CT_SIZE", "CT_GREEN", "CT_PLUS",
                "CT_ATR", "CT_GUARD", "CT_CONFIRM", "CT_UP"}
    assert original >= controls
    assert names(False) == original & IDEAS.keys()
    assert original >= {"CG_TRAIL","CG_SMOOTH","CG_FAST","CG_BRAKE","CG_STOP","CG_GAP"}
    assert not {"CG_COLD","CG_EDGE","CG_LOW","CG_TILT"} & original
    sized = {"SM_TILT","CG_TILT","GW_BODY","GW_REL","GW_REL40","GW_REL60","GW_MILD","GW_MA","GW_VOL",
             "GW_RANK","GW_SELECT","GW_CONFIRM","GW_CLOSE","GW_VWAP","GW_TAKE"}
    sized.update({"PB_FIRST", "PB_GAP", "PB_TREND", "PB_STABLE", "PB_LIQ", "PB_SPACE",
                  "PB_TIME", "PB_COST", "PB_LOCK", "PB_BRAKE", "PB_CAP", "PB_HALF"})
    assert names(ratio=1/3)-original == sized | {"CG_COLD","CG_EDGE","CG_EDGE_GAP"}
    assert names(ratio=2/3)-original == sized | {"CG_EDGE","CG_EDGE_GAP"}
    assert names(ratio=.5)-original == sized
    data["open"][-1] = 11.15
    assert "CG_TILT" in names(ratio=.5) and "PB_GAP" not in names(ratio=.5)
    data["open"][-1] = 11.01
    for ratio in (np.nextafter(2/3, 0.), np.nextafter(1/3, 1.)):
        assert names(ratio=ratio)-original == sized
    assert names(ratio=float("nan")) == original
    assert "CG_EXTREME" in names(ratio=.25)
    data["open"][-1] = 10.98
    assert names(ratio=.25) >= {"CG_EDGE_LOW","CG_LOW"}
    assert "SM_LOW" in names() and "SM_LOW" not in original
    assert "GW_BODY" not in names(ratio=.25)
    data["open"][-1] = 10.99
    assert "GW_BODY" in names(ratio=.25)
    data["open"][-1] = 11.06
    assert not {"CG_GAP","CG_EDGE_GAP"} & names(ratio=.25)
    high_open = names(ratio=.25)
    data["amount"][-1], data["high"][-1], data["close"][-1] = 0, 20., 8.
    assert names(ratio=.25) == high_open
    data["open"][-1] = 11.
    data["close"][-1], data["low"][-1] = 9.95, 9.9
    assert names() == original - {"CT_UP"}
    data["low"][-21:-1] -= .55
    assert names() & controls == controls - {"CT_ATR", "CT_GUARD", "CT_UP"}
    assert budget_fraction(IDEAS["CT_SIZE"], 50000, 50000) == pytest.approx(.20)
    assert budget_fraction(IDEAS["CT_GUARD"], 47500, 50000) == pytest.approx(.10)
    assert budget_fraction(IDEAS["CT_PLUS"], 45000, 50000) == 0
    assert _trigger(dict(entry_price=10., policy=IDEAS["CT_TAKE"], weapon="CT_TAKE"),
                    4, "14:50", 10.5, None, 11.) is None


def test_cg_allocation_and_trailing_prices():
    rule = policies()["CG_TILT"]
    for ratio, size in ((1/3, .25), (.5, .25/3), (2/3, .25)):
        frozen = entry_policy(rule, dict(open_breadth=ratio))
        assert budget_fraction(frozen, 50000, 50000) == pytest.approx(size)
    with pytest.raises(ValueError):
        entry_policy(rule, dict(open_breadth=np.nan))
    for name, expected in (("GW_MILD",.15),("GW_FIX15",.15),("GW_FIX20",.20),("GW_SELECT",.15)):
        assert entry_policy(policies()[name], dict(open_breadth=.5))["weight"] == expected
    pos = dict(entry_price=10., policy=IDEAS["CG_TRAIL"], weapon="CG_TRAIL")
    assert _trigger(pos, 1, "10:31", 10.5, None, 11.) is None
    assert _trigger(pos, 1, "10:32", 10.23, None, 11.) == "trailing_stop"
    for name, cap in (("PB_CAP", .20), ("PB_HALF", .125)):
        assert entry_policy(policies()[name], dict(open_breadth=.5))["weight"] == cap/3
    pos = dict(entry_price=30., policy=policies()["PB_LOCK"], weapon="PB_LOCK")
    assert _trigger(pos, 1, "10:31", 30.90, None, 33.) is None
    assert _trigger(pos, 1, "10:32", 30.45, None, 33.) == "profit_lock"


def test_pullback_first_rank_and_signal_spacing_do_not_depend_on_fills():
    daily, _ = example()
    days = pd.bdate_range("2026-01-05", periods=71).strftime("%Y-%m-%d").tolist()
    daily.codes = {A:0, "600002":1}
    d = daily.data
    for k, v in d.items():
        d[k] = np.repeat(np.concatenate([v, v[-6:]], axis=0), 2, axis=1)
    c = np.r_[np.linspace(8.5, 10.4, 44), np.full(6,10.4), np.linspace(11.05, 11.2, 10),
              11.24, 11.25, 10.96, 11., 11.14, 11.18, 11.04, 11.06, 10.96, 11.02, 11.]
    d["close"][:] = c[:, None]
    d["pre_close"][1:] = c[:-1, None]
    d["open"][:] = c[:, None]-.02
    d["high"][:] = c[:, None]+.04
    d["low"][:] = c[:, None]-.06
    d["amount"][:] = 2e8
    d["amount"][[63,67,69]] = 1.2e8
    d["open"][64, 0] = 11.50
    picks, _ = choose(daily, days, days[64], days[-2], opening_filter=True,
                      auctions={day:dict(red_open=.5) for day in days})
    def selected(name):
        return [(p["date"],p["code"]) for p in picks if p["weapon"] == name]
    assert selected("CG_TILT") == [(days[64],"600002"), (days[68],A), (days[70],A)]
    assert selected("PB_FIRST") == [(days[68],A), (days[70],A)]
    assert selected("PB_SPACE") == [(days[64],"600002"), (days[70],A)]
    assert selected("SM_FIRST") == selected("PB_FIRST")
    assert selected("SM_SPACE") == selected("PB_SPACE")
    for n in ("SM_15","SM_TILT","SM_UNCAP","SM_LONG","SM_CONFIRM","SM_BRAKE","SM_WEAK","SM_TRAIL"):
        assert selected(n) == selected("CG_SMOOTH")


def test_smooth_rank_and_market_filter_use_only_signal_close():
    daily, days = example()
    daily.codes = {A:0, "600002":1, "688001":2}
    d = daily.data
    for k, v in d.items():
        d[k] = np.repeat(v, 3, axis=1)
    c = np.r_[np.linspace(8.5, 10.4, 44), np.linspace(10.4, 11.2, 16),
              11.24, 11.25, 10.96, 11., 11.]
    d["close"][:] = c[:,None]
    d["close"][-21:-1,1] = np.linspace(13.,10.,20)
    d["pre_close"][1:] = d["close"][:-1]
    d["open"][:] = d["close"]-.02
    d["high"][:], d["low"][:] = d["close"]+.04,d["close"]-.06
    d["amount"][-2] = 1.2e8
    def selected():
        picks,_ = choose(daily,days,days[-1],days[-2],opening_filter=True)
        return {p["weapon"]:p["score"] for p in picks if p["weapon"].startswith("SM_")}
    first = selected()
    assert "SM_MARKET" not in first and "SM_FLOOR" in first
    w = c[-22:-1]
    assert first["SM_DD"] == pytest.approx(10.96/11.25-1)
    ranges = np.maximum(w[1:]+.04,w[:-1]) - np.minimum(w[1:]-.06,w[:-1])
    assert first["SM_RANGE"] == pytest.approx((w[-1]-w[0])/ranges.sum())
    assert first["SM_15"] == pytest.approx((w[-1]-w[0])/abs(np.diff(w)).sum())
    d["high"][-1],d["low"][-1],d["close"][-1],d["amount"][-1] = 99.,1.,5.,0.
    assert selected() == first
    d["excluded"][-1,1] = True
    assert "SM_MARKET" not in selected()
    d["regular_history"][-2,1] = False
    d["low"][-2,0] = d["low"][-3,0]-.01
    assert "SM_MARKET" in selected() and "SM_FLOOR" not in selected()


def test_relative_open_uses_eligible_auction_only_and_respects_strict_gap():
    daily, days = example()
    daily.codes = {code:i for i, code in enumerate((A,"600002","600003","688001","688002","600004"))}
    for k, v in daily.data.items():
        daily.data[k] = np.repeat(v, len(daily.codes), axis=1)
    d = daily.data
    c = np.linspace(9., 10.5, len(days))
    c[-21:] = np.r_[np.linspace(10.7, 11.2, 16), 11.24, 11.25, 10.96, 11., 11.01]
    d["close"][:,0] = c
    d["pre_close"][1:,0] = c[:-1]
    d["open"][:,0] = c-.02
    d["low"][:,0], d["high"][:,0] = c-.06,c+.04
    d["amount"][-2,0] = 1.2e8
    d["open"][-1] = d["pre_close"][-1]
    d["open"][-1,3:] *= .93
    d["excluded"][-1,5] = True
    def selected(gap):
        d["open"][-1,0] = 11*(1+gap)
        picks,_ = choose(daily, days, days[-1], days[-2], opening_filter=True,
                         auctions={days[-1]:dict(red_open=.5)})
        return {v["weapon"]:v for v in picks}
    assert selected(-.005)["GW_REL"]["median_open_gap"] == 0
    assert "GW_REL40" not in selected(-.005)
    assert "GW_REL" not in selected(-.006)
    assert "GW_REL60" in selected(-.006)
    d["amount"][-1], d["close"][-1] = 0, 4
    assert "GW_REL" not in selected(-.006)


def test_entry_windows_reserve_each_actual_exit_horizon():
    daily, days = example()
    auctions = {d:dict(red_open=.5) for d in days}
    picks, counts = minute_selections(daily, days, days[60], days[-2], auctions)
    assert not picks
    assert [d["date"] for d in counts if "CG_FAST" in d] == days[60:-3]
    assert all("CG_TILT" not in d and "G_TREND" not in d for d in counts)
    _, limited = minute_selections(daily, days, days[60], days[59], auctions)
    assert [(x["signal_date"], x["date"]) for x in limited] == [(days[59], days[60])]
    assert "CG_FAST" in limited[0] and "GW_CLOSE" not in limited[0]


def test_box_only_uses_first_tradable_rank_and_a_narrower_opening_band():
    daily, dates = example()
    daily.codes = {"688001": 0, "600688": 1, "000688": 2}
    for k, v in daily.data.items():
        daily.data[k] = np.repeat(v, 3, axis=1)
    d = daily.data
    d["amount"][-2] = 4e8
    d["low"][-2] -= .1
    d["open"][-1] = d["close"][-2]
    def leaders():
        picks, _ = choose(daily, dates, dates[-1], dates[-2], opening_filter=True)
        return [p["code"] for p in picks if p["weapon"] == "G_BOX"]
    assert leaders() == ["600688"]
    d["open"][-1,1] *= .985
    assert not leaders()


def test_restricted_shares_can_describe_the_market_but_never_occupy_a_rank():
    from server.common.research_execution_math import can_buy
    assert all(not can_buy(c) for c in ("688001","688999.SH","sh688321","SH.688688"))
    assert all(can_buy(c) for c in ("600688","300688","000688"))
    daily, dates = example()
    daily.codes = {"688001":0,"688002":1,"600688":2}
    for key, value in daily.data.items():
        daily.data[key] = np.repeat(value, 3, axis=1)
    for opening in (True, False):
        picks, coverage = choose(daily, dates, dates[-1], dates[-2], opening_filter=opening)
        assert picks and {p["code"] for p in picks} == {"600688"}
        assert coverage[0]["G_TREND"] == 1


def test_same_signal_risk_sizing_and_trailing_stop():
    daily, bars = data(DAYS)
    picks = [signal(weapon=name) for name in ("G_TREND","JOINT")]
    result = replay_costs(DAYS,picks,daily,bars,slippages=(.005,),policies=IDEAS)[.005]
    assert all(audit_book(book)["cash"] for book in result.values())
    assert result["G_TREND"]["orders"][0]["quantity"] == 4700
    assert result["JOINT"]["orders"][0]["quantity"] == 700
    assert budget_fraction(IDEAS["JOINT"], 47500, 50000) == pytest.approx(.5/7)
    assert not budget_fraction(IDEAS["JOINT"], 45000, 50000)
    pos=dict(entry_price=10.,weapon="G_TREND",policy=IDEAS["G_TREND"])
    assert _trigger(pos,0,"14:56",11,None,11) is None
    assert _trigger(pos,1,"09:31",10.33,None,11) == "trailing_stop"


def test_reversion_locks_signal_volatility_and_cannot_sell_same_day():
    from tests.test_causal_replay import change
    from server.engine.selection_study import entry_policy
    daily, bars = data(DAYS)
    pick = dict(signal(weapon="G_REVERT"), atr_fraction=.03)
    change(bars, DAYS[0], {"09:32": 9.3})
    change(bars, DAYS[1], {"09:32": 10.56, "09:33": 10.55})
    rule = entry_policy(IDEAS["G_REVERT"], pick)
    assert (rule["stop"], rule["take"]) == pytest.approx((.036,.055))
    assert budget_fraction(rule, 50000, 50000) == pytest.approx(.01/.046)
    assert IDEAS["G_REVERT"]["stop"] == .055
    result = replay_costs(DAYS, [pick], daily, bars, slippages=(.005,), policies=IDEAS)[.005]
    book = result["G_REVERT"]
    assert all(audit_book(book).values())
    trade, = book["trades"]
    assert trade["quantity"] == 1000
    assert trade["decision_at"] == DAYS[1]+" 09:32"
    assert trade["exit_at"] == DAYS[1]+" 09:33" and trade["exit_reason"] == "target"
    assert job.contribution(book) == dict(ex_best_pct=0, best_pnl_cny=trade["pnl"])
    daily[A, DAYS[1]]["open"] = 10.6
    result = replay_costs(DAYS, [pick], daily, bars, slippages=(.005,), policies=IDEAS)[.005]
    trade, = result["G_REVERT"]["trades"]
    assert trade["decision_at"] == DAYS[1]+" 09:26" and trade["exit_at"] == DAYS[1]+" 09:31"
    assert trade["exit_price"] == 10.
    with pytest.raises(ValueError):
        entry_policy(IDEAS["G_REVERT"], dict(atr_fraction=float("nan")))


def test_mix_does_not_reorder_using_entry_day_close():
    daily, dates = example()
    d = daily.data
    d["amount"][-2] = 1.5e8
    def signals():
        return choose(daily, dates, dates[-1], dates[-2], opening_filter=True)[0]
    original = signals()
    assert {x["weapon"] for x in original} >= {"MIX_RISK","C_TIGHT"}
    for k in ("close","high","amount","low"):
        d[k][-1] *= 2
    assert signals() == original


def test_remove_one_net_winner_only_with_complete_book():
    book = dict(trades=[dict(pnl=x) for x in (600., 600., -700.)],
                missing=[], return_pct=1., checks={"cash": True})
    assert job.contribution(book) == dict(ex_best_pct=-.2, best_pnl_cny=600)
    for issue in (dict(missing=["gap"]), dict(holding={"code":A}), dict(trades=[]),
                  dict(open_positions=[A]), dict(checks={"cash":False})):
        assert job.contribution(book | issue) == dict(ex_best_pct=None, best_pnl_cny=None)


def test_omitting_top_profit_frees_next_day_slot_and_replays_cash(tmp_path):
    from tests.test_causal_replay import change, B
    daily, bars = data(DAYS, (A,B))
    change(bars, DAYS[1], {"09:31":10.71, "09:32":10.42})
    change(bars, DAYS[2], {"09:31":9.5, "09:32":9.6}, B)
    picks = [signal(), signal(day=DAYS[1], code=B)]
    original = replay_costs(DAYS, picks, daily, bars, slippages=(.005,.01), strategies=["W3"])
    rows = job._summary(original, [])
    assert all(row["return_pct"]>0 and row["ex_best_pct"] == 0 for row in rows)
    # Force the stress branch separately from its strict positive-contribution filter.
    class Data(dict):
        def progress(self,*args):
            pass
    market = Data(bars)
    market.daily, market.folder, market.hashes = daily, tmp_path, {}
    assert job._without_winner(original, rows, market, DAYS, picks, {}, []) == []
    rerun = job._without_winner(original, [dict(row, ex_best_pct=.1) for row in rows],
                               market, DAYS, picks, {}, [])
    assert len(rerun)==2 and all(row["return_pct"]<0 for row in rerun)
    book = job.json.loads((tmp_path/"without-winner.json").read_bytes())["0.005"]["W3"]
    assert book["trades"][0]["code"] == B and book["orders"][0]["reason"] == "OMITTED_WINNER_STRESS"
    assert all(book["checks"].values())
    with pytest.raises(ValueError, match="restricted"):
        replay_costs(DAYS, [signal(code="688001")], daily, bars)


@pytest.mark.parametrize("excluded", [True, False])
def test_exit_only_limits_cannot_admit_new_opening_buys(excluded):
    daily, dates = example()
    # Keep the original signal and shift the sessions beyond the rule change.
    days = pd.bdate_range(end="2026-08-14", periods=len(dates)).strftime("%Y-%m-%d").tolist()
    daily.dates = dict(zip(days, range(len(days))))
    daily.data["unknown_name"][-1] = True
    daily.data["excluded"][-1] = excluded
    day = days[-1]
    picks, _ = choose(daily, days, day, days[-2], opening_filter=False)
    pick = next(p for p in picks if p["weapon"] == "JOINT")
    row = daily[pick["code"], day]
    assert row["unknown_name"] and row["limit_down"] < row["open"] < row["limit_up"]
    blocked = _account(daily, [day], {(day, "JOINT"): pick}, "JOINT", .005)
    assert not blocked["holding"] and not blocked["trades"]
    assert blocked["orders"][0]["status"] == "EXCLUDED_OR_UNKNOWN_NAME"
    assert blocked["missing"] and blocked["cash"] == 50000
    # An earlier holding with a pending stop can still exit on that same bar.
    prior = days[-2]
    daily.data["open"][-2] = 10.
    daily.data["pre_close"][-2] = 10.
    daily.data["close"][-2] = 9.2
    daily.data["pre_close"][-1] = 9.2
    daily.data["open"][-1] = daily.data["close"][-1] = 9.1
    existing = dict(pick, signal_date=days[-3], reference=10.)
    exited = _account(daily, [prior, day], {(prior, "JOINT"): existing}, "JOINT", .005)
    assert exited["trades"][0]["exit"] == day and not exited["missing"]


def test_close_order_does_not_use_future_high_or_reuse_proceeds():
    daily, _ = data(DAYS)
    d0, d1, d2, d3 = DAYS
    mapping={(d1,"JOINT"):dict(reference=10.,code=A,signal_date=d0),
             (d2,"JOINT"):dict(reference=10.,code=A,signal_date=d1)}
    daily[A,d1]["close"] = 9.2
    daily[A,d2].update(pre_close=9.2,open=9.10,limit_down=8.28,limit_up=10.12)
    book=_account(daily,DAYS,mapping,"JOINT",.005)
    assert len(book["orders"])==2 and book["orders"][0]["limit"]==10.30
    assert book["trades"][0]["exit_signal"]==d1 and book["trades"][0]["exit"]==d2
    assert book["return_pct"]<0
    daily[A,d2]["pre_close"]=8.9
    assert _account(daily,DAYS,mapping,"JOINT",.005)["return_pct"] is None
    daily[A,d2]["dividend"]=dict(event_id="announced",gross_per_share=.3,ex_date=d2,pay_date=d2)
    revised = _account(daily,DAYS,mapping,"JOINT",.005)
    credit = revised["trades"][0]["qty"]*.24
    assert revised["dividends"][0]["net"] == pytest.approx(credit)
    assert revised["cash"]-book["cash"] == pytest.approx(credit)
    assert revised["trades"][0]["pnl"] == pytest.approx(book["trades"][0]["pnl"]+credit)


def test_expanded_review_never_emits_identifiers():
    assert len(policies()) >= 19
    evidence = dict(checks={"cash":True},summary=[])
    valid = dict(strategy="JOINT",cost_bps=50,trades=2,return_pct=1.,max_close_drawdown_pct=4.,
                 missing=0,open_positions=0,secret="PRIVATE")
    recent=reviewer._compact_study(evidence,{"2025":[valid]})
    assert "PRIVATE" not in str(recent)
    with pytest.raises(ValueError):
        reviewer._compact_study(evidence, {"2025":[dict(valid,strategy="UNSAFE")]})
    request = job.request_for("2024-01-05","2024-12-30","2024-12-18",2024,"ab"*32)
    assert request["history_from"]==2024
    assert request!=job.request_for("2024-01-05","2024-12-30","2024-12-18")


def test_expanded_job_with_no_picks_roundtrips(tmp_path, monkeypatch):
    from server.engine import registry_research, solo_cockpit
    days = pd.bdate_range("2024-01-02",periods=190).strftime("%Y-%m-%d").tolist()
    def cached(self,name,sql,params):
        if name=="calendar":
            return pd.DataFrame({"trade_date":days})
        if name in ("shares","sectors"):
            return pd.DataFrame(columns=["stock_code","effective","available","value"])
        rows = [d for d in days if params["a"]<=d<=params["b"]]
        return pd.DataFrame(dict(stock_code=A,trade_date=rows,open=10.,pre_close=10.,high=10.,low=10.,
            close=10.,volume=2e7,amount=2e8,unknown_name=False,suspended=0,excluded=0,flow=np.nan,
            available=np.nan,flow_source=None,flow_quality=None,flow_permission=None,
            data_source="gj_big_qmt_inner",quality_status="VERIFIED",permission_status="SUPPORTED",
            source_time=rows,received_at=rows))
    monkeypatch.setattr(job.Market,"cached",cached)
    monkeypatch.setattr(registry_research,"_registry",lambda engine: ([],{},{}))
    req=job.request_for(days[70],days[-1],days[-9],2024)
    job.run(None,tmp_path,req)
    result=job.json.loads((tmp_path/"replay.json").read_bytes())
    assert len(result["summary"])==3*len(reviewer.STUDY_NAMES)
    assert len(result["close_summary"]["2024"])==3*len(IDEAS)
    assert solo_cockpit._report_rows(result["summary"],True)
    ev=reviewer._freeze(result)
    for k in ("first40_summary","middle40_summary","recent_summary"):
        ev[k]=reviewer._freeze(dict(result,summary=result[k]))["summary"]
    public=reviewer._compact_study(ev,result["close_summary"])
    prompt=reviewer._research_json(dict(rules=reviewer.RULES,evidence=public,schema=reviewer.SCHEMA)).decode()
    assert len(prompt)<28000
    assert all(r["return_pct"] is None for r in result["summary"])


def test_fixed_budget_families_lock_on_candidate_and_daily_proxy_respects_budget():
    from server.engine.selection_study import CONFIRM_OPEN

    all_rules = policies()
    assert all_rules.keys() == reviewer._SLOT_POLICIES
    assert len(all_rules) == 177
    for fam in ("FB_STEADY", "FB_ASYM", "FB_PULL", "FB_DIFF"):
        assert all_rules[fam]["fixed_budget"] == 10000.
        assert all_rules[fam + "_SMALL"]["fixed_budget"] == 6500.
        assert "fixed_budget" not in all_rules[fam + "_FLOAT"]
        assert fam + "_CONF" in CONFIRM_OPEN

    daily, _ = example()
    days = pd.bdate_range("2026-01-05", periods=76).strftime("%Y-%m-%d").tolist()
    daily.codes = {A: 0}
    d = daily.data
    for k, v in d.items():
        d[k] = np.concatenate([v, np.repeat(v[-1:], len(days) - len(v), axis=0)], axis=0)
    c = np.linspace(9.0, 11.2, len(days))
    d["close"][:, 0] = c
    d["pre_close"][:, 0] = np.r_[c[0] - .03, c[:-1]]
    d["open"][:, 0] = c - .01
    d["high"][:, 0], d["low"][:, 0] = c + .05, c - .05
    d["amount"][:, 0] = 3e8
    d["regular_history"][:, 0] = True
    d["price_history"][:, 0] = True
    d["excluded"][:, 0] = False
    daily.industry_publications = [("2025-12-31", {A: "CAPCO:C39"})]
    # Gap out of [-2%, +2%] on first entry day (index 60); lock_candidate must still hold 9 sessions.
    d["open"][60, 0] = d["close"][59, 0] * 1.05
    picks, _ = choose(daily, days, days[60], days[74], opening_filter=True)
    steady = [p["date"] for p in picks if p["weapon"] == "FB_STEADY"]
    assert steady and steady[0] == days[70]
    # Entry-day post-open fields must not affect signal-close selection.
    d["high"][70, 0], d["low"][70, 0], d["close"][70, 0], d["amount"][70, 0] = 99., 1., 5., 0.
    picks2, _ = choose(daily, days, days[60], days[74], opening_filter=True)
    # Short cooldowns can legitimately consume the changed close on later dates.
    def through_open(rows):
        return [p for p in rows if p["weapon"].startswith("FB_") and p["date"] <= days[70]]
    assert through_open(picks2) == through_open(picks)
    assert any(p["weapon"] == "FB_DRIFT_FAST" and p["date"] > days[70] for p in picks)
    assert not any(p["weapon"] == "FB_DRIFT_FAST" and p["date"] > days[70] for p in picks2)

    # Daily close proxy must also keep fixed_budget constant and reject when cash < fixed_budget.
    dd, _ = data(DAYS)
    dd[A, DAYS[1]]["close"] = 11.0
    for day in DAYS[2:]:
        dd[A, day].update(pre_close=11.0, open=11.0, close=11.0, limit_down=9.90, limit_up=12.10)
    mapping = {(DAYS[0], "FB_STEADY"): dict(reference=10., code=A, signal_date="2026-06-29"),
               (DAYS[3], "FB_STEADY"): dict(reference=11., code=A, signal_date=DAYS[2])}
    book = _account(dd, DAYS, mapping, "FB_STEADY", .01)
    assert [o["budget"] for o in book["orders"] if o["side"] == "BUY"] == [10000., 10000.]
    assert book["trades"][0]["pnl"] > 0 and book["cash"] != 50000.

    # Also exercise FB_ASYM, FB_PULL, and FB_DIFF causality with synthetic 6-stock universe.
    d2, _ = example()
    days2 = pd.bdate_range("2026-01-05", periods=66).strftime("%Y-%m-%d").tolist()
    codes6 = [f"60000{k}" for k in range(1, 7)]
    d2.codes = {c_: idx for idx, c_ in enumerate(codes6)}
    for k, v in d2.data.items():
        d2.data[k] = np.repeat(np.concatenate([v, v[-1:]], axis=0), 6, axis=1)
    arr = d2.data
    base_c = np.linspace(10.0, 11.0, len(days2))
    arr["close"][:] = base_c[:, None]
    arr["pre_close"][:] = np.r_[base_c[0] - .02, base_c[:-1]][:, None]
    arr["open"][:] = arr["close"] - .01
    arr["high"][:] = arr["close"] + .05
    arr["low"][:] = arr["close"] - .05
    arr["amount"][:] = 3e8
    arr["regular_history"][:] = True
    arr["price_history"][:] = True
    arr["excluded"][:] = False
    # Stock 0: FB_ASYM (up days high amount, down days low amount over last 10 sessions)
    c0 = arr["close"][:, 0].copy()
    for off, delta, a_val in zip(range(-10, 0), (.05, -.03, .05, -.03, .05, -.03, .05, -.03, .05, .02),
                                 (5e8, 2e8, 5e8, 2e8, 5e8, 2e8, 5e8, 2e8, 5e8, 4e8)):
        idx = len(days2) - 1 + off
        c0[idx] = round(c0[idx - 1] + delta, 2)
        arr["amount"][idx, 0] = a_val
    c0[-1] = c0[-2]
    arr["close"][:, 0] = c0
    arr["pre_close"][1:, 0] = c0[:-1]
    arr["open"][:, 0] = c0 - .01
    arr["high"][:, 0], arr["low"][:, 0] = c0 + .05, c0 - .05
    # Stock 1: FB_PULL (prior 5d broke prior 20d high, today shrunk-vol pullback holding above prior 20d high)
    arr["high"][-7:-2, 1] = 11.45
    arr["close"][-2, 1] = 11.15
    arr["open"][-2, 1] = 11.10
    arr["high"][-2, 1] = 11.20
    arr["low"][-2, 1] = 11.05
    arr["amount"][-7:-2, 1] = 4e8
    arr["amount"][-2, 1] = 2e8
    arr["pre_close"][-1, 1] = 11.15
    arr["open"][-1, 1] = 11.15
    # Stocks 2..5: CAPCO:C39 diffusion (>=5 stocks including stock 0,1)
    d2.industry_publications = [("2025-12-31", {c_: "CAPCO:C39" for c_ in codes6})]
    picks_all, _ = choose(d2, days2, days2[-1], days2[-2], opening_filter=True)
    got_fams = {p["weapon"] for p in picks_all if p["weapon"] in ("FB_STEADY", "FB_ASYM", "FB_PULL", "FB_DIFF")}
    assert got_fams == {"FB_STEADY", "FB_ASYM", "FB_PULL", "FB_DIFF"}
    for k in ("high", "low", "close", "amount"):
        arr[k][-1] *= 1.5
    picks_after, _ = choose(d2, days2, days2[-1], days2[-2], opening_filter=True)
    assert [p for p in picks_after if p["weapon"].startswith("FB_")] == [p for p in picks_all if p["weapon"].startswith("FB_")]
