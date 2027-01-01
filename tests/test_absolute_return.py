import numpy as np
import pytest

from server.engine.absolute_return import market_clock, rank_absolute
from server.engine.universe_replay import ABSOLUTE_CASES, PRICE_FILES, protocol, validate_request


def test_breadth_excludes_unavailable_and_uses_no_entry_price():
    days = list(map(str, np.busday_offset("2025-01-02", np.arange(12))))
    c = np.full((12, 6), 10.)
    c[5, :5] = 8
    c[6, :5] = 9
    allowed = np.array([True]*5+[False])
    assert market_clock(days, 5, c, allowed)[0] == ("PANIC",)
    assert market_clock(days, 6, c, allowed)[0] == ("REPAIR",)
    c[7] = 11
    assert market_clock(days, 6, c, allowed)[0] == ("REPAIR",)
    assert market_clock(days, 7, c, allowed)[0] == ("EXPAND",)
    assert market_clock(days, 7, c, ~allowed)[1]["count"] == 1


def test_basket_is_locked_and_diversified():
    days = list(map(str, np.busday_offset("2024-11-01", np.arange(200))))
    codes = ["60000"+str(j) for j in range(9)] + ["688001", "689001"]
    n = len(codes)
    shape = len(days), n
    closing = 10+np.random.default_rng(21).uniform(-.10, .10, size=shape)
    closing[:, 2] = closing[:, 0]
    previous = np.vstack((closing[0], closing[:-1]))
    x = {k: np.full(shape, v) for k, v in
         dict(open=10., high=10.2, low=9.8, volume=3e7, excluded=0, suspended=0, unknown_name=0,
              ex_day=False).items()}
    x.update(close=closing, pre_close=previous, amount=np.tile(np.linspace(8e8, 3e8, n), (len(days), 1)))
    x["amount"][:, -2:] = 2e9
    mapping = dict(zip(codes, "AABCDEFGHIJ"))
    panel = days, codes, x, [("2024-09-30", mapping)]
    plans = rank_absolute(panel, "2025")["plans"]["FIXED"]
    first = plans[0]["index"]
    assert plans[0]["code"] == codes[0] and first > 20
    assert all(t["code"] not in [codes[1], codes[2], *codes[-2:]] for t in plans)
    entries = sorted({t["index"] for t in plans})
    assert len(entries) >= 3 and all(b-a >= 24 for a, b in zip(entries, entries[1:]))
    for i in entries:
        basket = [t for t in plans if t["index"] == i]
        assert len(basket) == len({t["industry"] for t in basket}) == 6
        assert (days[i][5:7] <= "06") == (days[i+23][5:7] <= "06")
    closing[first:, 0] = 0
    x["amount"][first:, -3] = 3e10
    assert rank_absolute(panel, "2025")["plans"]["FIXED"][:6] == plans[:6]


def test_absolute_contract():
    req = dict(study="UNIVERSE_REPLAY", design="ABSOLUTE", source_job="f"*32, source_receipt="a"*64,
               capital=50000, bps=50, protocol=protocol(), files=dict.fromkeys(PRICE_FILES, "0"*64),
               selections=dict.fromkeys(("2025", "2026"), "b"*64))
    validate_request(req)
    assert len(set(ABSOLUTE_CASES)) == len(ABSOLUTE_CASES) == 150
    for bad in ({"capital": 70000}, {"bps": 25}, {"design": "UNKNOWN"}):
        with pytest.raises(ValueError):
            validate_request({**req, **bad})
