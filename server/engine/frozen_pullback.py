"""Frozen CG_SMOOTH sleeve. The portfolio clock owns cash, reservations and ETF priority."""
from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
from math import ceil, floor, isfinite

import numpy as np

from server.common.qmt_history_coverage import minute_time_grid
from server.engine.causal_replay import ACCOUNT, _trigger, daily_limits, entry_quantity, fill_reason
from server.engine.selection_study import IDEAS, budget_fraction

_POLICY = IDEAS["CG_SMOOTH"]
_CLOCK = tuple(x[:5] for x in minute_time_grid())
_REASONS = {"stop": "触发止损", "target": "达到止盈价", "time_exit": "持有期届满"}


def _breadth(session):
    # The selection universe omits ST. Sizing uses all valid moving stocks.
    up = moving = eligible_up = eligible = 0
    for row in session.values():
        if row.get("suspended"):
            continue
        close, ref = row["close"], row["pre_close"]
        if close == ref or not _traded(row):
            continue
        if row.get("is_st") is None:
            raise ValueError("平稳回踩缺少风险警示状态")
        moving += 1
        up += close > ref
        if not row["is_st"]:
            eligible += 1
            eligible_up += close > ref
    if not eligible:
        raise ValueError("平稳回踩无法核验市场涨跌家数")
    return eligible_up / eligible, up / moving


def _traded(row):
    return (row and not row.get("suspended") and row["amount"] > 0 and row["pre_close"] > 0
            and 0 < row["low"] <= min(row["open"], row["close"])
            and row["high"] >= max(row["open"], row["close"]))


def rank(history):
    """Only prior completed sessions, oldest first. Keep both pre-auction ranks."""
    if len(history) < 60:
        raise ValueError("平稳回踩需要此前 60 个交易日的日线")
    window = history[-60:]
    wide, tape = np.mean([_breadth(session) for session in window[-5:]], axis=0)
    if wide < .45:
        return []
    picks = []
    for code, last in window[-1].items():
        if code.startswith(("688", "689")) or not _traded(last) or last["is_st"]:
            continue
        p = last["close"]
        if p < 3 or p <= max(last["pre_close"], last["open"]) or 2 * p < last["high"] + last["low"]:
            continue
        seq = [session.get(code) for session in window]
        if not all(map(_traded, seq)) or any(
            abs(a["close"] - b["pre_close"]) > .005 for a, b in zip(seq, seq[1:])
        ):
            continue
        closes = np.array([r["close"] for r in seq], dtype=float)
        amount = np.mean([r["amount"] for r in seq[-20:]])
        ma20 = float(closes[-20:].mean())
        if (amount >= 1e8 and last["amount"] <= .85 * amount and ma20 > closes.mean()
                and .99 * ma20 <= p <= 1.02 * ma20 and p < closes[-4]
                and 1.05 * closes[-21] <= p <= 1.25 * closes[-21]):
            score = (p - closes[-21]) / np.abs(np.diff(closes[-21:])).sum()
            picks.append(dict(code=code, name=last.get("name", ""), ref=p,
                              prior_open=last["open"], ma20=ma20, score=float(score),
                              breadth=float(wide), tape=bool(tape < .5)))
    return sorted(picks, key=lambda item: (-item["score"], item["code"]))[:2]


def select(candidates, today):
    """Today's open and eligibility only. Missing opening evidence cannot promote rank two."""
    for item in candidates[:2]:
        code = item["code"]
        row = today.get(code, {})
        if code.startswith(("688", "689")) or row.get("suspended") or row.get("is_st"):
            continue
        if (row.get("is_st") is None or not row.get("pre_close")
                or not isfinite(row["pre_close"]) or row["pre_close"] <= 0):
            raise ValueError(f"平稳回踩缺少 {code} 风险状态或前收")
        ref = round(item["ref"] * 100)
        if round(row["pre_close"] * 100) != ref:
            continue
        op = row.get("open")
        if not op or not isfinite(op) or op <= 0:
            raise ValueError(f"平稳回踩缺少 {code} 开盘凭证")
        opening = round(op * 100)
        if abs(opening - ref) * 50 <= ref:
            gap = 2 * opening < round(item["prior_open"] * 100) + ref
            protect = ref * 20 >= round(item["ma20"] * 2000) and (item["tape"] or gap)
            return dict(item, open=op, protect=protect)
    return None


def _fill(bar, qty, buy, limits):
    # Limit/liquidity checks use adverse rounded ticks. Charge the exact entire-order VWAP.
    _, high, low, _, vol, amt = map(float, bar[:6])
    if vol <= 0 or amt <= 0 or not low * vol - 1e-6 <= amt <= high * vol + 1e-6:
        return None
    tick = ceil(amt * 100 / vol - 1e-6) if buy else floor(amt * 100 / vol + 1e-6)
    if fill_reason("BUY" if buy else "SELL", tick / 100, vol, qty, limits):
        return None
    px = Decimal(str(amt)) * 100 / Decimal(str(vol))
    gross = int((px * qty).to_integral_value(rounding=ROUND_HALF_UP))
    return dict(price_fen=float(px), gross_fen=gross)


def enter(day, candidate, bars, cash, state):
    code = candidate["code"]
    if code.startswith(("688", "689")):
        raise ValueError("平稳回踩禁止买入该证券")
    if len(bars) < 18 or abs(bars[0, 0] - candidate["open"]) > .005:
        raise ValueError(f"平稳回踩 {code} 分钟行情与开盘凭证不一致")
    prefix = bars[:16, :6]
    _, high, low, close, vol, amt = prefix.T
    if (not np.isfinite(prefix).all() or min(vol) <= 0 or min(amt) <= 0
            or np.any(amt < (vol - 100) * (low - .01)) or np.any(amt > (vol + 100) * (high + .01))):
        raise ValueError(f"平稳回踩 {code} 09:45 前量价不完整")
    trial = state.get("trial", False)
    capital = state.get("capital_fen", 5_000_000)
    peak = capital if trial else state.get("peak_fen", 5_000_000)
    fraction = budget_fraction(_POLICY, capital / 100, peak / 100)
    budget = min(cash, round(capital * fraction), 312_500 if trial else 1_250_000)
    if candidate["protect"]:
        budget = min(budget, 625_000)
    limit = round(close[-1] * 100) * 102 // 100
    qty = entry_quantity(code, day, limit / 100, budget / 100, ACCOUNT)
    order = dict(code=code, qty=0, budget_fen=budget, limit_fen=limit, stage="trial" if trial else "normal")
    if not qty:
        return dict(order, reason="可用额度不足一手")
    if bars[12:17, 4].mean() < 20 * qty:
        return dict(order, reason="此前五分钟成交量不足")
    if round(bars[17, 1] * 100) > limit:
        return dict(order, reason="09:47 最高价超过保护限价")
    fill = _fill(bars[17], qty, True, daily_limits(code, "", day, candidate["ref"]))
    if not fill:
        return dict(order, reason="09:47 量价或涨停限制不满足模拟成交条件")
    return dict(order, **fill, qty=qty, fill_index=17, reason="回踩小仓恢复" if trial else "平稳回踩买入")


def exit_order(day, pos, bars, pre_close, age):
    """Process each held day once including entry. T+1 and next-bar execution both apply."""
    if len(bars) != len(_CLOCK):
        raise ValueError("平稳回踩持仓的分钟路径不完整")
    code, qty = pos["code"], pos["qty"]
    limits = daily_limits(code, "", day, pre_close)
    trigger = dict(weapon="CG_SMOOTH", entry_price=pos["price_fen"] / 100, policy=_POLICY)
    pos.setdefault("high_fen", int(pos["price_fen"] * qty))
    for i in range(1 if age else pos["fill_index"], len(bars)):
        if age > 0 and pos.get("exit_signal"):
            fill = _fill(bars[i], qty, False, limits)
            if fill:
                return dict(fill, fill_index=i, reason=_REASONS[pos["exit_signal"]])
        close = round(bars[i, 3] * 100)
        pos["high_fen"] = max(pos["high_fen"], close * qty + pos.get("div_fen", 0))
        if not pos.get("exit_signal"):
            signal = _trigger(trigger, age, _CLOCK[i][:5], close / 100, None, limits["limit_up"])
            if signal:
                pos.update(exit_signal=signal, trigger_at=day + " " + _CLOCK[i][:5])
    return None


def settle(state, pos, net):
    """PB drawdown is independent of the B and ETF sleeves. Amounts are in fen."""
    old = state.get("capital_fen", 5_000_000)
    capital = old + net
    peak = max(state.get("peak_fen", 5_000_000), old - pos["debit_fen"] + pos["high_fen"], capital)
    state.update(capital_fen=capital, peak_fen=peak)
    if state.get("trial"):
        results = (state["recent"] + [net])[-3:]
        if len(results) == 3 and sum(x > 0 for x in results) >= 2 and sum(results) > 0:
            state.update(peak_fen=capital, trial=False, recent=[])
        else:
            state["recent"] = results
    elif capital * 10 <= peak * 9:
        state.update(trial=True, recent=[])
