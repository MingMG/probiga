"""Frozen B leg of the five-day ETF-reserve paper account.

Minute 0 is the opening auction, 1..240 are the regular minute labels.
Prices in input arrays are yuan, turnover yuan, volume shares. Orders use fen.
"""
from __future__ import annotations

from math import isfinite

import numpy as np

from server.common.research_execution_math import can_buy
from server.engine.frozen_cost import fee


def _fen(price):
    return round(float(price) * 100)


def _limits(code, ref):
    wave = 20 if code.startswith(("30", "68")) else 10
    return ((_fen(ref) * (100 - wave) + 50) // 100,
            (_fen(ref) * (100 + wave) + 50) // 100)


def _traded(row):
    return row and not row.get("suspended") and all(row.get(k) and row[k] > 0 and isfinite(row[k])
                       for k in ("close", "pre_close", "amount"))


def _excluded(row):
    if row.get("is_st") is None:
        raise ValueError("B 超短缺少风险警示状态")
    name = str(row.get("name") or "").upper()
    return row.get("is_st") or "ST" in name or "退" in name


def screen(history, today):
    """Rank by prior turnover after the 09:30 print, before testing either entry."""
    if len(history) < 20:
        raise ValueError("B 超短还缺最近 20 个交易日的日线")
    signal = history[-1]
    market = {c: v for c, v in signal.items() if c.startswith(("00", "30", "60", "68"))
              and _traded(v) and v.get("industry") and not _excluded(v)}
    if not market:
        raise ValueError("B 超短缺少可核对的市场和行业数据")
    drops, returns, ranked = 0, [], []
    for code, row in market.items():
        floor, top = _limits(code, row["pre_close"])
        close = _fen(row["close"])
        drops += close == floor
        prev = history[-2].get(code)
        if not _traded(prev) or _fen(prev["close"]) != _limits(code, prev["pre_close"])[1]:
            continue
        change = float(row["close"]) / float(row["pre_close"]) - 1
        returns.append(change * 100)
        if (not can_buy(code) or code.startswith("689") or close == top
                or row["amount"] < 200_000_000 or not -.05 - 1e-11 <= change <= 0):
            continue
        series = [d.get(code) for d in history[-20:]]
        if not all(_traded(d) for d in series):
            continue
        adjusted = np.cumprod([float(d["close"]) / float(d["pre_close"]) for d in series])
        if (adjusted[-1] >= adjusted[-5:].mean() and
                float(row["amount"]) <= 1.2 * np.mean([float(d["amount"]) for d in series[-6:-1]])):
            ranked.append(code)
    if drops > 15 or not returns or np.mean(returns) < 1.5:
        return []
    breadth = [r["close"] > r["pre_close"] for r in signal.values() if _traded(r)]
    weak_market = len(breadth) >= 500 and sum(breadth) / len(breadth) <= .4

    def rank(c):
        return -market[c]["amount"], c

    result = []
    for code in sorted(ranked, key=rank):
        opening = today.get(code)
        if opening and (opening.get("suspended") or _excluded(opening)):
            continue
        if not opening or not all(opening.get(k) and isfinite(opening[k]) and opening[k] > 0
                                  for k in ("open", "pre_close")):
            raise ValueError(f"B 超短缺少 {code} 的开盘或前收价")
        gap = float(opening["open"]) / float(opening["pre_close"]) - 1
        if -.03 - 1e-9 <= gap <= .01 + 1e-9:
            peers = [c for c in market if c != code and market[c]["industry"] == market[code]["industry"]]
            result.append(dict(code=code, peers=sorted(peers, key=rank)[:3], weak_market=weak_market))
            if len(result) == 2:
                break
    return result


def _prefix(bars, n, code):
    if bars is None or len(bars) < n:
        raise ValueError(f"B 超短缺少 {code} 的分钟记录")
    a = np.asarray(bars[:n], dtype=float)
    if a.ndim != 2 or a.shape[1] < 6:
        raise ValueError(f"B 超短 {code} 分钟字段不完整")
    a = a[:, :6]
    if (a.shape != (n, 6) or not np.isfinite(a).all() or (a[:, :4] <= 0).any()
            or (a[:, 4:] < 0).any() or a[0, 4] <= 0
            or (a[:, 1] < a[:, :4].max(axis=1)).any() or (a[:, 2] > a[:, :4].min(axis=1)).any()
            or not np.array_equal(a[:, 4] > 0, a[:, 5] > 0)):
        raise ValueError(f"B 超短 {code} 的分钟价量不完整")
    return a, a[:, 5].cumsum() / a[:, 4].cumsum()


def _stable(a, vw):
    return (a[-1, 4] > 0 and sum(a[-4:, 3] > vw[-4:]) >= 3 and
            vw[-1] < a[-1, 3] <= vw[-1] * 1.02 and vw[-1] >= vw[-6])


def _risk(a, weak_market):
    o, h, l, c, v, m = a.T
    dip = len(a) - 5 + int(l[-5:-1].argmin())
    peak = h[:-5].max()
    rebound = c[-1] / l[dip] - 1
    dev = c[-1] / (m.sum() / v.sum()) - 1 >= .01 - 1e-10
    pull = l[dip] / peak - 1 <= -.01 + 1e-10 and rebound >= .005 - 1e-10 and c[-1] < peak - 1e-8
    shrink = rebound > 0 and all(x[dip+1:].mean() < x[-5:dip+1].mean() for x in (v, m))
    alert = sum(map(int, (dev, pull, shrink))) >= 2
    high = (h.max() - l.min()) / c[0] >= .04 - 1e-12
    weak = weak_market and c[-1] >= o[0] * 1.01 - 1e-8 and m[-5:].sum() < m[-10:-5].sum()
    cap = 3_750_000 // 2 ** sum(map(int, (high, weak, alert)))
    return cap, alert, pull and shrink and not dev


def _neutral(a, vw, peers, minutes):
    _, h, l, c, _, m = a.T
    hi, lo = max(h[-5:]), min(l[-5:])
    strength = c[-1] > c[-6] and hi > lo and 3 * _fen(c[-1]) >= 2 * _fen(hi) + _fen(lo)
    vwap = (c[-3:] > vw[-3:]).all() and vw[-1] > vw[-6]
    efficient = (c[-1] > c[-6] and (c[-1] / c[-6] - 1) * sum(m[-10:-5])
                 >= max(0, c[-6] / c[-11] - 1) * sum(m[-5:]))
    votes = 0
    for code in peers:
        p, avg = _prefix(minutes.get(code), 16, code)
        votes += int(p[-1, 3] > p[-6, 3] and p[-1, 3] > avg[-1] + 1e-7 / p[:, 4].sum())
    score = sum(map(int, (strength, vwap, efficient, votes >= 2)))
    return score > 1 and not (strength and score >= 3)


def entry(candidates, minutes, today):
    """First passing time wins, then turnover rank. Never try another after rejection."""
    if not candidates:
        return None
    for k in (15, 30):
        for candidate in candidates:
            code = candidate["code"]
            if not can_buy(code) or code.startswith("689"):
                raise ValueError("B 超短候选违反账户买入范围")
            a, vw = _prefix(minutes.get(code), k + 1, code)
            if not _stable(a, vw):
                continue
            weak = candidate["weak_market"]
            cap, alert, dv = _risk(a, weak)
            if k == 30 and not alert and a[15, 4] > 0:
                prior, warned, _ = _risk(a[:16], weak)
                if warned:
                    cap = min(cap, prior)
            budget = min(cap, 50_000 * 1000 // 35)
            upper = _limits(code, today[code]["pre_close"])[1]
            limit = min(upper, _fen(a[-1, 3]) * 102 // 100)
            order = dict(code=code, qty=0, obs_index=k, budget_fen=budget, limit_fen=limit)
            if k == 15 and dv and _neutral(a, vw, candidate["peers"], minutes):
                return dict(order, reason="回落后缩量反弹，强度中性，跳过本次买入")
            qty = budget // (100 * limit) * 100
            while qty and qty * limit + fee(qty * limit) > budget:
                qty -= 100
            if not qty:
                return dict(order, reason="风险预算不足一手")
            bars, _ = _prefix(minutes[code], k + 3, code)
            price = _fen(bars[k + 2, 0])
            if bars[k-3:k+2, 4].mean() < 20 * qty or bars[k+2, 4] < qty:
                return dict(order, reason="成交量不足，未模拟买入")
            if price >= upper or price > limit:
                return dict(order, reason="触及涨停或超过委托限价，未模拟买入")
            return dict(order, qty=qty, price_fen=price, fill_index=k + 2,
                        reason="涨停首阴后分时站稳，按风险预算模拟买入")
    return dict(code=candidates[0]["code"], qty=0, reason="两个观察时点均未站稳分时均价")


def _opening(row):
    return (row is not None and len(row) >= 6 and row[4] > 0 and row[5] > 0
            and max(abs(px - row[0]) for px in row[:4]) < .004
            and abs(row[5] / row[4] - row[0]) <= .006)


def _weak_five(a, lower, ref):
    op, _, _, close, vol, amt = a[:6].T
    if not _opening(a[0]) or min(vol[3], vol[5]) <= 0 or amt[1:].sum() <= 0:
        return False
    weak = close[5] < op[0] and close[5] * vol.sum() < amt.sum() and close[5] < close[3]
    down = amt[1:][np.diff(close) < 0].sum()
    return weak and (5 * down >= 3 * amt[1:].sum() or (_fen(close[5]) - lower) * 100 <= 2 * ref)


def exit_order(position, bars, pre_close, previous_open_bar):
    """Called from T+1. Preserve unfilled exits and the one permitted limit-up rollover."""
    a, vw = _prefix(bars, 241, position["code"])
    lower, upper = _limits(position["code"], pre_close)
    ref, entry_px, qty = _fen(pre_close), position["price_fen"], position["qty"]
    pending = position.get("exit_reason")
    peak, target = 0, None
    for k, row in enumerate(a):
        op, high, low, close, vol, amount = row
        if (0 < k < 237 and (pending or (target and k >= target)) and _fen(op) > lower
                and vol >= qty and a[max(0, k-5):k, 4].mean() >= 20 * qty):
            return dict(price_fen=_fen(op), fill_index=k, qty=qty,
                        reason=pending or ("竞价走弱" if target == 2 else "开盘五分钟抛压"))
        if vol and not pending:
            peak = max(peak, _fen(high))
            if _fen(low) * 1000 <= 965 * entry_px:
                pending = "低开触发止损" if k == 0 else "盘中触发止损"
            elif k == 15 and _fen(close) < entry_px and close < vw[k]:
                pending = "早盘跌破分时均价"
            elif peak * 1000 >= entry_px * 1035 and (peak - _fen(close)) * 1000 >= entry_px * 15 and close < vw[k]:
                pending = "冲高回落止盈"
            elif k >= 235:
                if k == 235 and _fen(close) == upper and not position.get("rolled"):
                    position["rolled"] = True
                    return None
                pending = "尾盘到期退出"
        if k == 0 and _opening(row):
            if (_fen(op) * 100 <= 98 * ref or
                    (_fen(op) < ref and _opening(previous_open_bar) and 2 * amount <= previous_open_bar[5])):
                target = 2
        elif k == 5 and not target and _weak_five(a, lower, ref):
            target = 7
    if pending:
        position["exit_reason"] = pending
    return None
