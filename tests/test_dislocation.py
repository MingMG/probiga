"""Synthetic regressions for the sealed data path and locked experiments."""
import hashlib
import json

import numpy as np
import pytest

from integrations.qmt.datadir import DAT_HEADER
from server.engine.dislocation import rank_dislocations
from server.engine.universe_ledger import GRID, limits, order
from server.engine.universe_replay import DISLOCATION_CASES, PRICE_FILES, protocol, validate_request
from tools.seal_research_dat import _seal


def test_prior_cell_change_survives_interrupted_download_without_overwrite(tmp_path):
    root, dest = tmp_path/"local", tmp_path/"research"
    native = root/"SZ/60/002244.DAT"
    native.parent.mkdir(parents=True)
    rows = np.zeros((25, 16), dtype="<u4")
    # Observed 002244 (2026-08-06 14:49 CST) old and new close, lots and turnover.
    rows[:, 0] = np.arange(25)*60 + 1785998580
    rows[6] = [1785998940, 8570, 8570, 8560, 8570, 0, 595, 390, 509597, 0, 13, 1065353216, 1065353216, 8560, 0, 32764]
    original = DAT_HEADER+rows.tobytes()
    native.write_bytes(original)
    args = (["002244"], dest, [(root, "local")])
    result = _seal(*args)
    assert result["present"] == 1 and _seal(*args) == result
    # An existing earlier bar changes together with a new day of bars.
    rows[6, [4, 6, 8]] = (8560, 665, 569517)
    more = np.zeros((241, 16), dtype="<u4")
    more[:, 0] = np.arange(241)*60 + 1786084980
    changed = DAT_HEADER+rows.tobytes()+more.tobytes()
    native.write_bytes(changed)
    with pytest.raises(ValueError, match="archive changed"):
        _seal(*args)
    report = json.loads(next(dest.glob("drift-*.json")).read_bytes())
    assert len(report["rows"]) == 242 and report["rows"][0][2][4] == 8560
    assert report["rows"][0][1][6] == 595 and report["rows"][0][2][6] == 665
    assert report["old"] == hashlib.sha256(original).hexdigest()
    assert (dest/"local/SZ/60/002244.DAT").read_bytes() == original
    assert native.read_bytes() == changed
    interrupted = tmp_path/"interrupted/local/SZ/60/002244.DAT"
    interrupted.parent.mkdir(parents=True)
    interrupted.write_bytes(original)
    with pytest.raises(ValueError, match="corrupt frozen"):
        _seal(["002244"], tmp_path/"interrupted", [(root, "local")])
    assert interrupted.read_bytes() == original
    assert json.loads((dest/"progress.json").read_bytes())["status"] == "BLOCKED"


def test_request_does_not_need_estimates_or_auction():
    req = dict(study="UNIVERSE_REPLAY", design="DISLOCATION", source_job="f"*32, source_receipt="a"*64,
               capital=50000, bps=50, protocol=protocol(), files=dict.fromkeys(PRICE_FILES, "0"*64),
               selections=dict.fromkeys(("2025", "2026"), "b"*64))
    assert len(set(DISLOCATION_CASES)) == len(DISLOCATION_CASES) == 100
    validate_request(req)
    for change in (dict(bps=25), dict(design="MEDIUM"), dict(capital=50001)):
        with pytest.raises(ValueError):
            validate_request({**req, **change})


def test_cash_reset_requires_published_implementation_and_correct_unadjusted_reference():
    days = list(map(str, np.busday_offset("2024-12-02", np.arange(75))))
    codes = ["000001", "688001"]
    data = {k: np.full((len(days), 2), v) for k, v in
            dict(open=10., high=10.2, low=9.7, close=10., amount=3e8, volume=3e7, pre_close=10.,
                 excluded=0, suspended=0, unknown_name=0, ex_day=False).items()}
    data["ex_day"][30] = True
    data["pre_close"][30] = 9.8
    panel = days, codes, data, [("2024-09-30", dict.fromkeys(codes, "J09"))]

    def picks(public, cash=2., shares=None):
        notices = [[c, days[30], public, "id", cash, shares, None] for c in codes]
        return rank_dislocations(panel, "2025", notices)["plans"]["CASH"]

    one, = picks(days[28])
    assert one["code"] == codes[0] and one["date"] == days[31]
    assert not picks(days[30]) and not picks(days[28], 3) and not picks(days[28], shares=1)
    assert not picks("")
    notices = [[codes[0], days[30], days[28], "a", 2, None, None],
               [codes[0], days[30], days[29], "b", None, 1, None]]
    assert not rank_dislocations(panel, "2025", notices)["plans"]["CASH"]
    data["close"][31:] = 9.85
    assert picks(days[28])[0] == one


def test_stabilization_uses_only_observed_prices_and_respects_invalid_ticks_and_t1():
    days = list(map(str, np.busday_offset("2025-01-06", np.arange(10))))
    pick = dict(code="600001", industry="B", date=days[0], signal_date="2025-01-03", index=0,
                reference=10., published="2024-09-30", risk=2500, family="GAPS")
    market = {("600001", day):dict(frame=np.tile([1000, 1000, 1000, 1000, 9000], (len(GRID),1)),
                      excluded=False, exit_verified=True, pre_close=10., close=10., **limits("600001", day, 10.))
              for day in days}

    def run(rule):
        return order(pick, days, market, rule, "PRIMARY")

    row = market["600001", days[0]]
    assert run("QUICK")["exit"] == days[3]+" 1450" and run("WAIT")["exit"] == days[7]+" 1450"
    row["frame"][GRID.index("1452"),1] = 1090
    assert run("ABSORB")["qty"] == 400 and run("BUDGET")["qty"] == 200
    row["frame"][GRID.index("1025"),3] = 1001
    assert run("ABSORB")["status"] == "NO_ABSORPTION"
    row["excluded_decisions"] = ["1025"]
    assert run("ABSORB")["status"] == "MISSING"
    row["excluded_decisions"] = []
    market["600001",days[1]]["frame"][GRID.index("1025"),3] = 1070
    assert run("HARVEST")["exit"] == days[1]+" 1035"
    assert run("WAIT")["exit"] == days[7]+" 1450"

def test_dislocation_signals_need_market_panic_or_persistent_gaps():
    from server.engine.dislocation import signals

    data = {k: np.full((21, 10), value) for k, value in
            dict(open=10., high=10.2, low=9.7, close=10., pre_close=10., amount=3e8, ex_day=False).items()}
    data["open"][-10:, 0] = 9.9
    data["close"][-1, 1:] = 9.8
    data["close"][-1, 1] = 9.3
    data["low"][-1, 1] = 9.2
    data["amount"][-1, 1] = 6e8
    eligible = np.ones(10, bool)
    def names(market):
        candidates, _ = signals(data, 20, eligible, {"market": market}, np.zeros(10), eligible)
        return {k: np.flatnonzero(mask).tolist() for k, (mask, _) in candidates.items()}

    assert names(-.02) == {"PANIC": [1], "GAPS": [0], "CASH": []}
    assert not names(-.001)["PANIC"]
    data["open"][-6:, 0] = 10.
    assert not names(-.02)["GAPS"]
