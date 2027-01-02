from hashlib import sha256
from types import SimpleNamespace

import numpy as np
import pytest

from server.engine import planb_dip_history as history
from tools import run_causal_research as task


def test_pair_threshold_and_market_experiments_do_not_refill():
    group = [{"amount": 2.5e9}, {"amount": 2.4e9}]
    below = history.variants(group, 2.5e12 - 1)
    assert below["lowdip"] == below["band4"] == group[1:]
    assert below["base"] == below["band5"] == group
    at = history.variants(group, 2.5e12)
    assert at["lowdip"] == at["base"] == group
    assert at["band5"] == at["always"] == group[1:]
    for b, limit in enumerate(history.BANDS):
        groups = history.variants([{"amount": limit / 1000}], limit)
        assert groups["band" + str(b+1)] == []
        assert groups["band" + str(b)] != []


def test_study_registration_validates_capital_protocol_and_source():
    req = history.request_for("a"*64)
    assert task._job_type(req) == task.JOB
    with pytest.raises(ValueError):
        task._job_type(dict(req, capital=1))
    with pytest.raises(ValueError):
        history.request_for("../bad-source")


def test_mixed_first_bar_only_eligible_for_minute_diagnostic(tmp_path):
    panel = history.Panel.__new__(history.Panel)
    day, code = "2022-03-01", "000001"
    panel.days, panel.index, panel.events, panel.base = [day], {code: 0}, {}, tmp_path
    panel.valid = np.array([[True]])
    panel.data = {k: np.array([[v]]) for k, v in dict(
        open=10., high=10.02, low=10., close=10., pre_close=10., volume=24100000., amount=241000000.).items()}
    (tmp_path / "bars").mkdir()
    name = "bars/000001.npz"
    grid = ["09:30", *history._GRID]
    bars = {k: np.full((1, len(grid)), 10.) for k in ("open","high","low","close")}
    bars["high"][0, 0] = 10.02
    np.savez(tmp_path / name, **bars, volume=bars["open"]*10000, amount=bars["open"]*100000,
             time=grid, days=[day], source=["TEST"])
    panel.hashes = {name: sha256((tmp_path/name).read_bytes()).hexdigest()}
    assert not panel.quote(0,code)["single"]
    item = dict(stock_code=code, stock_name=code, close=10., amount=2e9, strategy_key="first_dip")
    item["verified_plan"] = history.plan.build_operation_plan(
        item, signal_date="2022-02-28", buy_date=day, sell_date="", rank=1)
    panel.select = lambda n: (dict(entry=day, signal="2022-02-28", turnover=2e12), [item])
    wallets = {k: history.planb_auction.initial() for k, *_ in history._wallets()}
    report = history._session(panel, 0, wallets)["books"]
    assert report["minute.base:25"]["orders"][0]["stamp"] == "09:31"
    assert report["minute.base:25"]["positions"]
    assert not report["minute.lowdip:25"]["orders"]
    assert not report["single.base:25"]["orders"]
    assert not report["single.lowdip:25"]["orders"]
    assert wallets["minute.base:25"]["open_positions"][0]["entry_source"] == "TEST"
    panel.data["volume"][0, 0] += 100
    with pytest.raises(ValueError, match="conflicts"):
        panel.quote(0, code)
    panel.hashes[name] = "b" * 64
    with pytest.raises(ValueError, match="digest"):
        panel.quote(0, code)


def test_growth_board_date_only_changes_when_effective():
    data = SimpleNamespace(tech=np.array([False,False,True]), growth=np.array([False,True,False]),
                           days=["2020-08-21","2020-08-24"])
    assert history.Panel.band(data,0).tolist() == [9.5,9.5,19.5]
    assert history.Panel.band(data,1).tolist() == [9.5,19.5,19.5]
