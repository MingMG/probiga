"""The 2027 forward-only B / pullback / 159915 account. No broker dependencies."""
from __future__ import annotations

from copy import deepcopy
from math import ceil, floor

from server.common.qmt_history_coverage import minute_time_grid
from server.engine import frozen_b as b, frozen_pullback as pb
from server.engine.causal_replay import cash_dividend
from server.engine.frozen_cost import fee

VERSION = "B-PB-159915-pause5-2027.1"
FIRST = "2027-01-04"
INITIAL = 5_000_000
ETF = "159915"
FUNDS = (ETF, "510300", "510500", "518880")
CLOCK = [t[:5] for t in minute_time_grid()]
NAMES = {"B": "B 超短", "PB": "平稳回踩", "ETF": "创业板 ETF"}


def initial():
    return dict(cash=INITIAL, equity=INITIAL, positions={}, recovery={}, idle=0)


def leadership(history):
    """Previous 21 closes, never the decision day's close."""
    if len(history) != 21:
        raise ValueError("ETF 缺少前 21 个交易日的行情")
    returns = {}
    for code in FUNDS:
        if any(code not in row or min(row[code]["close"], row[code]["pre_close"]) <= 0 for row in history):
            raise ValueError(f"{code} 缺少有效日线")
        if code in (ETF, "518880"):
            if any(abs(y[code]["pre_close"] - x[code]["close"]) > .0005
                   for x, y in zip(history, history[1:])):
                raise ValueError(f"{code} 前收不连续，需核实基金权益变动")
            ratio = history[-1][code]["close"] / history[0][code]["close"]
        else:
            ratio = 1.
            for row in history[1:]:
                ratio *= row[code]["close"] / row[code]["pre_close"]
        returns[code] = ratio - 1
    if returns[ETF] <= max(0, *(returns[c] for c in FUNDS[1:])) + 1e-12:
        return 0
    return 10 if history[-1][ETF]["close"] < history[-6][ETF]["close"] else 20


def etf_order(bars, ref, qty=0):
    """Price by adverse tick-rounded minute VWAP. A zero qty is an entry request."""
    prev = round(ref * 1000)
    lower, upper = (prev * 80 + 50) // 100, (prev * 120 + 50) // 100
    buy = not qty
    if buy:
        limit = min(upper, round(bars[60, 3] * 1000) * 101 // 100)
        qty = 1_250_000 // (limit * 10) * 100
        while qty and limit * qty // 10 + fee(limit * qty // 10, etf=True) > 1_250_000:
            qty -= 100
        if not qty or bars[60, 4] <= 0 or bars[56:61, 4].sum() < 50 * qty:
            return None
    for k in ((62,) if buy else range(32, 237)):
        _, high, low, _, vol, amount = bars[k]
        if vol < 100 * qty or (not buy and bars[k-5:k, 4].sum() < 50 * qty):
            continue
        rate = amount * 1000 / vol
        if not low * 1000 - 1e-7 <= rate <= high * 1000 + 1e-7:
            continue
        px = ceil(rate - 1e-7) if buy else floor(rate + 1e-7)
        if lower < px < upper and (not buy or high * 1000 <= limit + 1e-7):
            return dict(qty=qty, fill_index=k, price_fen=px / 10, gross_fen=px * qty // 10,
                        reason="20 日领涨，按预留额度买入" if buy else "持有期届满，按分钟均价卖出")
    return None


def select(history, today, fund_history):
    ranked = pb.rank(history)
    return dict(b=b.screen(history, today), ranked=ranked, pullback=pb.select(ranked, today),
                horizon=leadership(fund_history))


def required(state, selection, remaining):
    codes = {pos["code"] for pos in state["positions"].values()}
    for item in selection["b"]:
        codes.update([item["code"], *item["peers"]])
    if not set(state["positions"]) & {"ETF", "PB"}:
        if selection["horizon"]:
            if remaining >= selection["horizon"]:
                codes.add(ETF)
        elif state["idle"] >= 5 and selection["pullback"] and remaining >= 5:
            codes.add(selection["pullback"]["code"])
    return codes


def settle(day, previous, today, minutes, selection, remaining):
    """Apply one completed session. A failed check cannot alter the prior checkpoint."""
    state = deepcopy(previous)
    live = state["positions"]
    orders, picks, sales = [], [], {}
    for key, pos in list(live.items()):
        code = pos["code"]
        row = today.get(code)
        if not row:
            raise ValueError(f"持仓 {code} 缺少当日日线或停牌依据")
        pos["age"] += 1
        if row.get("suspended"):
            continue
        bars, ref = minutes[code], row["pre_close"]
        if abs(ref - pos["mark"]) > .0005:
            event = cash_dividend(row, pos["mark"], pos["qty"], day) if key == "PB" else None
            if not event:
                raise ValueError(f"{code} 前收发生变化，等待除权分红核验")
            credit = round(event["net"] * 100)
            state["cash"] += credit
            pos["div_fen"] = pos.get("div_fen", 0) + credit
        if key == "B":
            exit_fill = b.exit_order(pos, bars, ref, pos["previous_open_bar"])
            pos["previous_open_bar"] = bars[0].tolist()
        elif key == "PB":
            exit_fill = pb.exit_order(day, pos, bars, ref, pos["age"])
        else:
            exit_fill = etf_order(bars, ref, pos["qty"]) if pos["age"] >= pos["horizon"] else None
        if exit_fill:
            sales[key] = exit_fill["fill_index"]
            orders.append((sales[key], 0, key, code, exit_fill))

    def pick(key, code, reason, fill=None):
        picks.append(dict(source=NAMES[key], code=code, name=today.get(code, {}).get("name", ""),
                          reason=reason, action="模拟买入" if fill else "不买入"))
        if fill:
            orders.append((fill["fill_index"], 1, key, code, fill))

    # A PB or ETF exit never frees the reserved sleeve on the same day.
    occupied = bool(set(live) & {"PB", "ETF"})
    horizon = selection["horizon"]
    fund_fill = None
    if not horizon:
        why = "昨日收盘时未满足 20 日相对强度条件"
    elif occupied:
        why = "补充仓位已有持仓，退出当日不换仓"
    elif remaining < horizon:
        why = "年内剩余交易日不足持有期"
    else:
        fund_fill = etf_order(minutes[ETF], today[ETF]["pre_close"])
        why = "10:32 成交价格或流动性不足"
        if fund_fill:
            fund_fill["horizon"] = horizon
            why = f"近 20 日领涨，计划持有 {horizon} 个交易日"
    pick("ETF", ETF, why, fund_fill)

    choice = selection["pullback"]
    pb_code = ""
    for item in selection["ranked"]:
        code = item["code"]
        fill = None
        if not choice or code != choice["code"]:
            why = "未获开盘入选资格"
        elif occupied or horizon:
            why = "已有补充持仓或 ETF 信号优先"
        elif state["idle"] < 5:
            why = f"此前连续整日空仓 {state['idle']} 天，未满 5 天"
        elif remaining < 5:
            why = "年末预留退出时间"
        elif "B" in live and live["B"]["code"] == code and sales.get("B", 241) > 16:
            why = "已有同一证券持仓"
        else:
            candidate = pb.enter(day, choice, minutes[code], state["cash"], state["recovery"])
            why = candidate["reason"]
            if candidate["qty"]:
                fill, pb_code = candidate, code
        pick("PB", code, why, fill)
    if not selection["ranked"]:
        pick("PB", "", "昨日收盘筛选未产生回踩候选")

    candidates = selection["b"]
    attempt = b.entry(candidates, minutes, today) if candidates else None
    for item in candidates:
        code = item["code"]
        fill = None
        if not attempt or code != attempt["code"]:
            why = "未成为首个通过分时确认的候选"
        elif not attempt["qty"]:
            why = attempt["reason"]
        elif remaining < 1:
            why = "年末预留退出时间"
        elif "B" in live and sales.get("B", 241) > attempt["obs_index"] + 1:
            why = "B 仓尚未退出"
        elif code == pb_code or ("PB" in live and code == live["PB"]["code"]
                                 and sales.get("PB", 241) > attempt["obs_index"] + 1):
            why = "与回踩持仓重复"
        else:
            fill, why = attempt, attempt["reason"]
        pick("B", code, why, fill)
    if not candidates:
        pick("B", "", "市场、涨停首阴或开盘条件未通过")

    trades = []
    for k, buy, key, code, fill in sorted(orders):
        row = today[code]
        qty = int(fill["qty"] if buy else live[key]["qty"])
        gross = int(fill.get("gross_fen", round(qty * fill["price_fen"])))
        cost = fee(gross, sell=not buy, etf=key == "ETF")
        pnl = None
        if buy:
            if (qty <= 0 or qty % 100 or code.startswith(("688", "689")) or key in live
                    or any(p["code"] == code for p in live.values()) or len(live) >= 2
                    or gross + cost > min(state["cash"], fill.get("budget_fen", 1_250_000))):
                raise ValueError(f"{code} 数量、预算或持仓限制异常")
            state["cash"] -= gross + cost
            pos = dict(fill, code=code, name=row["name"], qty=qty, buy_date=day, age=0, debit_fen=gross + cost)
            live[key] = pos
            if key == "PB":
                pb.exit_order(day, pos, minutes[code], row["pre_close"], 0)
            if key == "B":
                pos["previous_open_bar"] = minutes[code][0].tolist()
        else:
            pos = live.pop(key)
            if pos["buy_date"] >= day:
                raise ValueError("禁止当日回转卖出")
            state["cash"] += gross - cost
            pnl = gross - cost + pos.get("div_fen", 0) - pos["debit_fen"]
            if key == "PB":
                pb.settle(state["recovery"], pos, pnl)
        trades.append(dict(code=code, name=row["name"], source=NAMES[key], time=CLOCK[k],
                           side="买入" if buy else "卖出", qty=qty, price=fill["price_fen"] / 100,
                           fees=cost / 100, amount=gross / 100, pnl=None if pnl is None else pnl / 100,
                           reason=fill["reason"]))
    equity = state["cash"]
    positions = []
    for key, pos in live.items():
        code, qty = pos["code"], pos["qty"]
        if not today[code].get("suspended"):
            pos["mark"] = today[code]["close"]
        value = round(pos["mark"] * qty * 100)
        equity += value
        positions.append(dict(code=code, name=pos["name"], source=NAMES[key], qty=qty,
                              price=pos["mark"], cost=pos["debit_fen"] / qty / 100, buy_date=pos["buy_date"],
                              pnl=(value + pos.get("div_fen", 0) - pos["debit_fen"]) / 100))
    state.update(equity=equity, idle=0 if previous["positions"] or live else previous["idle"] + 1)
    return state, dict(trade_date=day, cash=state["cash"] / 100, equity=equity / 100,
                       daily_pnl=(equity - previous["equity"]) / 100, total_pnl=(equity - INITIAL) / 100,
                       return_pct=round(100 * (equity - INITIAL) / INITIAL, 5),
                       picks=picks, positions=positions, trades=trades)
