"""Paired, post-close simulation of Plan B domestic mainline. No broker access."""
from __future__ import annotations

from copy import deepcopy
from math import isfinite

from server.engine import solo_risk_guard as paper, verified_strategy as plan

VERSION = "planb-max2-5w-20261230"
SIDES = ("filtered", "unfiltered")
INITIAL = 50_000.
REASONS = {
    "HARD_STOP": "触发止损", "BE_STOP": "减仓后保本退出", "PARTIAL_TP": "分批止盈",
    "TIME_CUT": "持有期内涨幅不足", "CLIMAX_PARTIAL": "冲高回落减仓",
    "CLIMAX_TAKE_PROFIT": "冲高回落退出", "MAX_HOLD_EXIT": "达到最长持有期",
    "MA5_TRAIL_EXIT": "短期趋势退出", "WIDE_TRAIL_TP": "移动止盈",
    "LIMIT_UP": "涨停无成交依据", "INSUFFICIENT_VOLUME": "超过分钟成交量的 10%",
    "LIMIT_PRICE_EXCEEDED": "09:31 价格超出限价", "BELOW_PRICE_FLOOR": "09:31 低于价格下限",
    "BUDGET_EXCEEDED": "含费用后超出预算", "SUSPENDED": "停牌",
}


def initial():
    return dict(cash=INITIAL, initial_capital=INITIAL, verified_strategy_version=VERSION,
                open_positions=[], closed_trades=[], equity=INITIAL, intraday_max_drawdown_pct=0.)


def _auction(items, bars, breadth, filtered):
    eligible, picks = [], {}
    if not isfinite(breadth) or not 0 <= breadth <= 100 or len(items) > 2:
        raise ValueError("高开比例或计划数量异常")
    for item in items:
        code, vp = item["stock_code"], item["verified_plan"]
        if (code in picks or not code.startswith(("00", "60")) or vp["strategy_key"] != "domestic_mainline"
                or vp["wallet"] != "main" or vp["gap_up_skip_pct"] != 4 or vp["gap_down_skip_pct"] != -3.5
                or vp["requires_market_open_up_pct"] != 50 or vp["max_market_open_up_pct"] != 85):
            raise ValueError("主线候选重复或规则不匹配")
        bar = bars[code]
        pick = picks[code] = dict(code=code, name=item["stock_name"], gap_pct=None, action="不买入")
        if bar["suspended"] or bar.get("restricted"):
            pick["reason"] = "当日停牌或风险警示"
            continue
        if bar.get("auction_open") is None:
            pick["reason"] = "集合竞价未成交"
            continue
        op = bar["auction_open"]
        if abs(bar["pre_close"] - item["close"]) > .005:
            pick["reason"] = "前收发生变化，原计划价不适用"
            continue
        gap = round((op / bar["pre_close"] - 1) * 100, 8)
        pick["gap_pct"] = gap
        status, reason = plan.auction_gate(
            gap, at_limit=op >= bar["limit_up"], market_open_up_pct=breadth,
            requires_market_open_up_pct=50 if filtered else None,
            max_market_open_up_pct=85 if filtered else None,
            gap_up_skip_pct=vp["gap_up_skip_pct"], gap_down_skip_pct=vp["gap_down_skip_pct"])
        if status == "EXECUTABLE":
            eligible.append(dict(item, auction_open=op, auction_status=status))
            pick["reason"] = "持仓、现金或整手预算限制"
        else:
            pick["reason"] = reason.replace("09:26 ", "")
    return eligible, picks


def _sale(pos, partial):
    k = "partial_exit" if partial else "exit"
    return dict(code=pos["stock_code"], name=pos["stock_name"], time=pos[k+"_at"][11:16],
                side="卖出", qty=pos["initial_shares"] - pos["shares"] if partial else pos["exit_shares"],
                price=pos[k+"_price"], fees=pos[k+"_fee"], pnl=None if partial else pos["pnl_yuan"],
                reason=REASONS[pos[k+"_reason"]], signal_at=pos[k+"_signal_at"])


def settle(previous, day, signal, items, breadth, bars, *, filtered):
    """Use a 09:30 opening print, reserve before sales, then mark both books identically."""
    state = deepcopy(previous)
    trades = []
    for p in state["open_positions"]:
        bar = bars[p["stock_code"]]
        if not bar["suspended"] and abs(bar["pre_close"] - p["latest_price"]) > .005:
            raise ValueError(f"{p['stock_code']} 持仓前收变化，需核对权益")
    eligible, picks = _auction(items, bars, breadth, filtered)
    pool = dict(flat_items=eligible, trade_date=signal, verified_strategy_version=VERSION,
                selection_rule_version=plan.SELECTION_RULE_VERSION,
                auction_confirmed_at=None)
    caps = dict(effective_position_cap_pct=100, effective_single_cap_pct=50)
    orders = paper._freeze_paper_buys(state, pool, {}, caps, day+" 09:30:00")
    for order in orders:
        code = order["stock_code"]
        bar = bars[code]
        pick = picks[code]
        pick.update(order_qty=order["shares"], limit=order["limit_price"], signal_at=order["signal_at"],
                    price_0931=bar["minutes"][0][1])
        rejection = paper._paper_buy(state, order, bar, day)
        if rejection:
            pick.update(reason=REASONS.get(rejection, "成交条件不满足"), rejection=rejection)
        else:
            pos = state["open_positions"][-1]
            pick.update(action="模拟买入", reason="竞价、限价与成交量均通过")
            trades.append(dict(code=code, name=pos["stock_name"], time="09:31", side="买入",
                               qty=pos["shares"], price=pos["entry_price"], fees=pos["entry_fee"],
                               pnl=None, reason=pick["reason"], signal_at=order["signal_at"]))
    for p in state["open_positions"]:
        paper._prepare_paper_position(p, bars[p["stock_code"]], day)
    grid = next((bars[p["stock_code"]]["minutes"] for p in state["open_positions"]
                 if not bars[p["stock_code"]]["suspended"]), [])
    for i, (stamp, _, _) in enumerate(grid):
        for p in list(state["open_positions"]):
            before = p["shares"]
            if paper._paper_position_minute(state, p, bars[p["stock_code"]], day, i):
                state["open_positions"].remove(p)
                trades.append(_sale(state["closed_trades"][0], False))
            elif p["shares"] != before:
                trades.append(_sale(p, True))
        paper._mark_minute_drawdown(state, day+" "+stamp+":00")
        if not state["open_positions"]:
            break
    positions = []
    value = state["cash"]
    for p in state["open_positions"]:
        paper._mark_paper_position(p, bars[p["stock_code"]], day, False)
        cost = p["initial_cost_amount"] / p["initial_shares"]
        value += p["shares"] * p["latest_price"]
        positions.append(dict(code=p["stock_code"], name=p["stock_name"], qty=p["shares"],
                              price=p["latest_price"], buy_date=p["entry_date"], cost=round(cost, 4),
                              pnl=round((p["latest_price"]-cost)*p["shares"], 2)))
    if state["cash"] < 0 or len(positions) > 2 or not isfinite(value):
        raise ValueError("账本资金或持仓异常")
    state["equity"] = round(value, 2)
    return state, dict(cash=state["cash"], equity=state["equity"], positions=positions,
                       picks=list(picks.values()), trades=trades, total_pnl=round(value-INITIAL, 2),
                       daily_pnl=round(value-previous["equity"], 2),
                       return_pct=round((value/INITIAL-1)*100, 4),
                       drawdown_pct=state["intraday_max_drawdown_pct"])
