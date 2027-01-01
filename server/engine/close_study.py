"""Daily research only. Freeze at close, next open proxy. No auction volume evidence."""
from __future__ import annotations

from math import isfinite

from server.common.research_execution_math import _execution_fee
from server.engine.causal_replay import ACCOUNT, _trigger, cash_dividend, entry_quantity
from server.engine.selection_study import IDEAS, budget_fraction, choose, entry_policy


def daily_study(daily, calendar, start, end, costs):
    dates = [d for d in calendar if start <= d <= end]
    if len(dates) < 30:
        raise ValueError("daily study needs 30 sessions")
    # Leave sufficient sessions for an ordinary time exit, without forced sales.
    signals, coverage = choose(daily, calendar, start, dates[-23], opening_filter=False)
    mapping = {(s["date"], s["weapon"]): s for s in signals}
    accounts = {str(cost): {k: _account(daily, dates, mapping, k, cost) for k in IDEAS} for cost in costs}
    return dict(mode="DAILY_CLOSE_NEXT_OPEN_PROXY", coverage=coverage, signals=signals,
                dates=dates, accounts=accounts, auction_volume_verified=False,
                funding_eligible=False, real_order_authority=False)


def _account(daily, dates, mapping, name, cost):
    account = {**ACCOUNT, "default_slippage_rate": cost/2}
    cash = peak = equity = 50000.
    dd = 0.
    held = None
    trades, orders, curve, gaps, dividends = [], [], [], [], []
    for index, day in enumerate(dates):
        pick = mapping.get((day, name))
        if held:
            code = held["code"]
            row = daily.get((code, day))
            if not row:
                gaps.append([day, code, "MISSING_HOLDING"])
                break
            if not row.get("suspended"):
                credit = cash_dividend(row, held["mark"], held["qty"], day)
                if (not row.get("limit_down") or not row.get("limit_up")
                        or row.get("action")
                        or (credit is None and (row.get("dividend") is not None
                            or not abs(row["pre_close"]-held["mark"]) <= .005))
                        or not row["limit_down"] <= row["open"] <= row["limit_up"]
                        or not row["limit_down"] <= row["close"] <= row["limit_up"]):
                    gaps.append([day, code, "UNCONFIRMED_LIMITS_OR_ACTION"])
                    break
                if credit:
                    dividends.append(dict(credit, code=code, entry=held["day"]))
                    held["net_dividend"] = round(held.get("net_dividend",0.) + credit["net"],2)
                    # No same-auction purchase is possible on a day held overnight.
                    cash = round(cash + credit["net"], 2)
                if held.get("exit"):
                    price, qty = row["open"], held["qty"]
                    order = dict(code=code, side="SELL", signal=held["decision"], day=day, qty=qty)
                    orders.append(order)
                    if price > row["limit_down"]:
                        gross = round(price*qty,2)
                        fee = round(_execution_fee(gross, account=account, sell=True),2)
                        cash = round(cash+gross-fee,2)
                        order.update(price=price, fee=fee, status="MODELED_OPEN")
                        trades.append(dict(code=code, entry_signal=held["signal"], entry=held["day"],
                            exit_signal=held["decision"], exit=day, qty=qty, reason=held["exit"],
                            net_dividend=held.get("net_dividend",0.),
                            pnl=round(gross-fee-held["basis"]+held.get("net_dividend",0.),2)))
                        held = None
                    else:
                        order["status"] = "SELL_LIMIT_DOWN"
        elif pick:  # a position held overnight cannot free a slot or finance the same opening
            policy = entry_policy(IDEAS[name], pick)
            code, prev = pick["code"], pick["reference"]
            cap = round(prev*(1+policy["gap"]),2)
            fixed = policy.get("fixed_budget")
            if fixed is not None:
                budget = round(float(fixed), 2) if cash + 1e-9 >= fixed else 0.
            else:
                budget = round(cash*budget_fraction(policy, equity, peak),2)
            qty = entry_quantity(code, day, cap, budget, account)
            order = dict(code=code, side="BUY", signal=pick["signal_date"], day=day,
                         budget=budget, qty=qty, limit=cap)
            orders.append(order)
            row = daily.get((code, day))
            if not qty:
                order["status"] = "NO_BUDGET"
            elif row and row.get("suspended"):
                order["status"] = "SUSPENDED"
            elif row and (row.get("excluded") or row.get("unknown_name")):
                order["status"] = "EXCLUDED_OR_UNKNOWN_NAME"
                if row.get("unknown_name"):
                    gaps.append([day, code, "UNKNOWN_NAME"])
            elif not row or not row.get("limit_up") or not row["limit_down"] <= row["open"] <= row["limit_up"]:
                order["status"] = "UNKNOWN_OPEN"
                gaps.append([day,code,"UNKNOWN_OPEN"])
            elif abs(row["pre_close"]-prev) > .005:
                order["status"] = "REFERENCE_CHANGED"
            elif row["open"] >= min(cap, row["limit_up"]) or row["open"] <= row["limit_down"]:
                order["status"] = "PRICE_OR_QUEUE"
            else:
                price = row["open"]
                gross = round(price*qty,2)
                fee = round(_execution_fee(gross, account=account, sell=False),2)
                cash = round(cash-gross-fee,2)
                order.update(price=price, fee=fee, status="MODELED_OPEN")
                held = dict(code=code, day=day, index=index, signal=pick["signal_date"], qty=qty,
                            weapon=name, entry_price=price, mark=price, basis=round(gross+fee,2), policy=policy)
        if held and not row.get("suspended"):
            if not row["limit_down"] <= row["close"] <= row["limit_up"]:
                gaps.append([day, held["code"], "INVALID_CLOSE"])
                break
            held["mark"] = row["close"]
            if not held.get("exit"):
                why = _trigger(held, index-held["index"], "15:00", row["close"], None, row["limit_up"])
                if why:
                    held.update(exit=why, decision=day)
        equity = round(cash + (held["mark"]*held["qty"] if held else 0),2)
        if not isfinite(equity) or cash < 0:
            raise ValueError("invalid daily ledger")
        peak = max(peak,equity)
        dd = max(dd, 100*(1-equity/peak))
        curve.append(dict(date=day,equity=equity,cash=cash,code=held["code"] if held else None))
    if any(not t["entry_signal"] < t["entry"] <= t["exit_signal"] < t["exit"] for t in trades):
        raise ValueError("invalid daily order timing")
    basis = held["basis"]-held.get("net_dividend",0.) if held else 0.
    if abs(50000+sum(t["pnl"] for t in trades)-basis-cash) > .005:
        raise ValueError("daily book does not reconcile")
    known = not gaps and held is None and bool(trades)
    return dict(initial_cash=50000, cash=cash, fees=account, trades=trades, orders=orders, curve=curve,
                dividends=dividends, missing=gaps, holding=held, return_pct=round(equity/500-100,6) if known else None,
                max_close_drawdown_pct=round(dd,6) if known else None)
