"""Deterministic checks of the frozen B clock, candidate ranking and execution."""
import numpy as np
import pytest

from server.engine.frozen_b import entry, exit_order, screen


def session(price=10.0):
    return np.tile([price] * 4 + [100_000, price * 100_000], (241, 1))


def mark(bars, start, end, price, volume=100_000):
    bars[start:end] = [price] * 4 + [volume, price * volume]


def candidates():
    return [dict(code=c, peers=[], weak_market=False) for c in ("600001", "600002")]


def test_first_bearish_day_and_opening_rank_exclude_star_not_sector():
    stocks = ["600001", "600002", "600003", "688001"]
    history = [{c: dict(close=10., pre_close=10., amount=5e8, name=c, industry="C30", is_st=False)
                for c in stocks} for _ in range(20)]
    for c in stocks:
        prev = 12 if c == "688001" else 11
        history[-2][c]["close"] = prev
        history[-1][c].update(pre_close=prev, close=prev-.1)
    history[-1]["600003"]["close"] = 12.10
    history[-1]["688001"]["amount"] = 5.9e8
    today = {c: dict(pre_close=10.9, open=10.9, is_st=False) for c in stocks}
    pool = screen(history, today)
    assert [x["code"] for x in pool] == stocks[:2]
    assert pool[0]["peers"] == ["688001", "600002", "600003"]
    today["600001"]["open"] = 10.5
    assert [x["code"] for x in screen(history, today)] == ["600002"]
    history[1]["600002"]["suspended"] = True
    assert not screen(history, today)
    today["600001"].pop("open")
    with pytest.raises(ValueError, match="开盘"):
        screen(history, today)


def test_earliest_stable_stock_wins_without_retry_or_future_bars():
    today = {c["code"]: dict(pre_close=10.) for c in candidates()}
    one, two = session(), session()
    mark(one, 27, 31, 10.04)
    mark(two, 12, 16, 10.06)
    minutes = {"600001": one, "600002": two}
    picked = entry(candidates(), minutes, today)
    assert picked["code"] == "600002" and picked["fill_index"] == 17
    assert (picked["price_fen"], picked["qty"], picked["budget_fen"]) == (1000, 1300, 1428571)
    assert picked == entry(candidates(), {k: a[:18] for k, a in minutes.items()}, today)
    mark(two, 17, 18, 10.50)
    assert entry(candidates(), minutes, today)["qty"] == 0
    mark(two, 12, 16, 10.)
    assert entry(candidates(), minutes, today)["fill_index"] == 32
    with pytest.raises(ValueError, match="分钟"):
        entry(candidates(), {"600001": one}, today)


def test_early_alert_still_caps_later_entry():
    a = session()
    mark(a, 1, 2, 9.59)
    mark(a, 12, 15, 9.95, 200_000)
    mark(a, 15, 16, 10.15, 10_000)
    mark(a, 27, 31, 10.04)
    order = entry(candidates()[:1], {"600001": a}, {"600001": dict(pre_close=10.)})
    assert order["obs_index"] == 30 and order["budget_fen"] == 937500
    assert order["qty"] == 900


def holding():
    return dict(code="600001", qty=1000, price_fen=1000, buy_date="2026-12-30")


def test_auction_and_five_minute_sells_use_next_permitted_price():
    a = session(9.79)
    mark(a, 2, 3, 9.81)
    order = exit_order(holding(), a, 10., session()[0])
    assert (order["fill_index"], order["price_fen"]) == (2, 981)
    a = session()
    mark(a, 5, 6, 9.80, 700_000)
    assert exit_order(holding(), a, 10., a[0])["fill_index"] == 7
    mark(a, 0, 1, 9.64)
    assert exit_order(holding(), a, 10., session()[0])["fill_index"] == 1


def test_blocked_stop_and_one_limit_up_rollover_survive_day_boundary():
    p = holding()
    assert exit_order(p, session(9.), 10., session()[0]) is None
    assert p["exit_reason"] == "低开触发止损"
    assert exit_order(p, session(9.5), 9., session(9.)[0])["fill_index"] == 1
    p = holding()
    assert exit_order(p, session(11.), 10., session()[0]) is None
    assert p["rolled"]
    assert exit_order(p, session(12.10), 11., session(11.)[0])["fill_index"] == 236



def test_closing_auction_can_trigger_but_not_fill_before_next_session():
    p = holding()
    a = session()
    mark(a, 235, 240, 10., 0)
    assert exit_order(p, a, 10., a[0]) is None
    assert p["exit_reason"] == "尾盘到期退出"
    assert exit_order(p, session(), 10., a[0])["fill_index"] == 1
