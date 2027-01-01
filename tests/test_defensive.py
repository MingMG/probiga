import numpy as np
import pandas as pd
import pytest

from server.engine.defensive import anchors, basket, ranked, rank_defensive, response
from server.engine.universe_ledger import HALTS
from server.engine.universe_replay import DEFENSIVE_CASES, PRICE_FILES, protocol, validate_request


def panel():
    days = list(map(str, np.busday_offset("2024-09-03", np.arange(230))))
    codes = [str(600000+i) for i in range(70)] + ["688007", "689009"]
    n, m = len(days), len(codes)
    rng = np.random.default_rng(410)
    r = rng.normal(0, .006, (n, m)) + rng.normal(0, .011, (n, 1))
    c = 12*(1+r).cumprod(axis=0)
    prev = np.vstack((np.full(m, 12.), c[:-1]))
    x = {k: np.zeros_like(c, dtype=bool) for k in ("excluded", "unknown_name", "ex_day", "suspended")}
    x.update(open=prev, close=c, high=np.maximum(prev,c)+.05, low=np.minimum(prev,c)-.05,
             pre_close=prev, volume=np.full_like(c, 1e8), amount=rng.uniform(3e8, 9e8, c.shape))
    return days, codes, x, [("2024-10-01", {code: str(i//2) for i, code in enumerate(codes)})]


def test_cash_rules_lock_seats_and_never_observe_the_entry():
    p = panel()
    days, codes, x, _ = p
    sel = rank_defensive(p, "2025")
    gates = {a["date"]: a for a in sel["coverage"]}
    assert len(gates) == len(list(anchors(days, "2025"))) > 5
    plans = sel["plans"]
    assert plans["BLEND"]
    for name, picks in plans.items():
        for pick in picks:
            assert pick["code"] not in codes[-2:]
            assert pick["risk"] <= 7500 and pick["signal_date"] < pick["date"]
            assert (days[pick["index"]+12][5:7] <= "06") == (pick["date"][5:7] <= "06")
        assert len({(z["date"], z["industry"]) for z in picks}) == len(picks)
    for name, k in (("SHOCK", "shock"), ("HURDLE", "hurdle")):
        assert plans[name] == [dict(z, family=name) for z in plans["BLEND"]
                               if gates[z["date"]][k] == (name == "HURDLE")]
    s = next(anchors(days, "2025"))
    before = response(p, s)
    x["amount"][s+1:] = 0
    x["close"][s+1:] = 0
    after = response(p, s)
    pd.testing.assert_frame_equal(before[0], after[0])
    assert before[1] == after[1]


def test_strong_common_fall_and_restricted_histories():
    p = panel()
    s = next(anchors(p[0], "2025"))
    x = p[2]
    x["close"][s] *= .7
    x["ex_day"][s-47, 0] = True
    x["suspended"][s-38, 1] = True
    pool, info = response(p, s)
    assert info["shock"] and not {0, 1, 70, 71}.intersection(pool.index)
    x["volume"][:] = 0
    pool, info = response(p, s)
    assert info["shock"] and not info["hurdle"]
    for leaders in ranked(pool).values():
        assert not len(basket(p, s, leaders, p[1]))


def test_single_outlier_does_not_create_tail_or_volume_signal():
    p = panel()
    s = next(anchors(p[0], "2025"))
    x = p[2]
    x["open"][:, 0] = x["close"][:, 0] * 1.01
    x["open"][s-4, 0] *= .4
    pool, _ = response(p, s)
    assert 0 not in ranked(pool)["BID"].index
    scores = pd.DataFrame({k: np.linspace(-1, 0, 30) for k in ("TAIL","BID","RESIDUAL","FIXED","BLIND")})
    assert ranked(scores)["TAIL"].empty
    assert len(ranked(scores)["BLEND"]) == 6


def test_confirmed_suspension_ranges_and_resumption():
    for code, start, last, resumed in [
        ("000403","2025-06-06","2025-06-09","2025-06-10"),
        ("600803","2025-03-19","2025-03-26","2025-03-27"),
        ("300658","2026-01-05","2026-01-16","2026-01-19"),
        ("300087","2026-01-06","2026-01-08","2026-01-09")]:
        assert HALTS[code, start] == HALTS[code, last]
        assert (code, resumed) not in HALTS


def test_research_contract_requires_hashed_orders_and_costs():
    request = dict(study="UNIVERSE_REPLAY", design="DEFENSIVE", capital=50000, bps=50, protocol=protocol(),
                   source_job="a"*32, source_receipt="b"*64, selections={s:"c"*64 for s in ("2025","2026")},
                   files={k:"d"*64 for k in PRICE_FILES})
    validate_request(request)
    assert len(set(DEFENSIVE_CASES)) == 200
    with pytest.raises(ValueError):
        validate_request(dict(request, bps=25))
