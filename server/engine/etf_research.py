"""Monthly ETF selection with orders frozen before the auction. Entirely read-only."""
from __future__ import annotations

from dataclasses import asdict
from datetime import date
from decimal import Decimal
import json
import math

import pandas as pd
from sqlalchemy import bindparam, text

from server.trading_v2 import job_worker as worker
from tools.backtest_etf_robust import (
    LOT_SIZE, ExecutionAssumptions, _commission, _limit_lock_ratio, _slippage_rate,
    _target_units, build_fast_risk_schedule,
)

_VERSION = "etf_trend_risk_v2.0.0"
_FEE_KEYS = ("minimum_commission", "buy_commission_rate", "sell_commission_rate",
             "stamp_tax_sell_rate", "transfer_fee_buy_rate", "transfer_fee_sell_rate")

# Announcement amounts are CNY per ten units. Neither notice withholds tax.
_CASH_EVENTS = {
    ("511010", "2026-09-18"): dict(record_date="2026-09-17", pay_date="2026-09-23",
        announced="2026-09-15", per_ten="6.204",
        source="https://vip.stock.finance.sina.com.cn/fund/go.php/vAkFundInfo_JJGKXX/q/5553062.phtml"),
    ("511010", "2026-12-22"): dict(record_date="2026-12-21", pay_date="2026-12-25",
        announced="2026-12-17", per_ten="11.084",
        source="https://www.sse.com.cn/disclosure/fund/announcement/c/new/2026-12-17/511010_20261217_YRGD.pdf"),
}


def _date(stamp):
    return str(stamp)[:10]


def _audit_ledger(book, raw, dates):
    """Rebuild cash and outstanding entitlements from fills and record-date inventory."""
    balance, holdings, due = book["initial_capital"], {}, {}
    fills = iter(o for o in book["orders"] if o["filled_units"])
    order = next(fills, None)
    receipts = iter(book["distributions"])
    for prev, day, row in zip(dates[:-1], dates[1:], book["curve"], strict=True):
        stamp = _date(day)
        if row["date"] != stamp:
            return False
        for code, qty in holdings.items():
            notice = _CASH_EVENTS.get((code, stamp))
            if not notice:
                continue
            event = next(receipts, None)
            amount = round(float(notice["per_ten"]) * (qty // 10), 2)
            expected_credit = notice["pay_date"] + " 15:00" if notice["pay_date"] <= _date(dates[-1]) else None
            if (not event or _date(prev) != notice["record_date"]
                    or event != dict(notice, code=code, units=qty, ex_date=stamp, amount=amount,
                                     credit_at=expected_credit)
                    or abs(raw[prev, code]["close"] - raw[day, code]["pre_close"]
                           - float(notice["per_ten"]) / 10) > .0005000001):
                return False
            due[notice["pay_date"]] = due.get(notice["pay_date"], 0.) + amount
        available = balance
        while order and order["trade_date"] == stamp:
            code, qty = order["etf_code"], order["filled_units"]
            buy = order["side"] == "BUY"
            cost = order["execution_price"] * qty
            if buy:
                available -= cost + order["commission"]
            balance += (-cost if buy else cost) - order["commission"]
            holdings[code] = holdings.get(code, 0) + (qty if buy else -qty)
            if (available < -1e-8 or holdings[code] < 0 or qty % LOT_SIZE or
                    abs(balance - order["cash_after"]) > 1e-8):
                return False
            if not holdings[code]:
                del holdings[code]
            order = next(fills, None)
        paid = due.pop(stamp, 0.)
        balance += paid
        mark = balance + sum(due.values()) + sum(raw[day, c]["close"] * q for c, q in holdings.items())
        if (holdings != row["units"] or abs(balance - row["cash"]) > 1e-8
                or abs(mark - row["raw_mark"]) > 1e-8 or row["dividend_credit"] != paid
                or abs(row["dividend_receivable"] - sum(due.values())) > 1e-8):
            return False
    return (order is None and next(receipts, None) is None and not any(d <= _date(dates[-1]) for d in due)
            and abs(mark - book["final_equity_cny"]) < 1e-8)


def _account(data, schedule, raw, dates, assumptions):
    """Use native prices for lots, cash and marks. No same-auction recycling."""
    units, orders, curve, gaps = {}, [], [], []
    distributions = []
    receivable = 0.
    capital = cash = peak = assumptions.initial_capital
    dd = 0.
    pending = target_signal = None
    for prev, day in zip(dates, dates[1:]):
        if day in schedule:
            pending, target_signal = schedule[day], _date(prev)
        if pending is not None:
            equity = cash + receivable + sum(q * raw[prev, c]["close"] for c,q in units.items())
            reserved = available = cash
            frozen = []
            for code in sorted(set(units) | set(pending.index)):
                reference = raw[prev, code]["close"]
                desired = _target_units(equity * float(pending.get(code, 0)), reference)
                difference = desired - units.get(code, 0)
                if not difference:
                    continue
                side = "BUY" if difference > 0 else "SELL"
                requested = abs(difference)
                adv = data.amount.loc[:prev, code].tail(20)
                if len(adv) != 20 or adv.isna().any():
                    raise ValueError("ETF missing prior turnover " + code + " " + _date(day))
                capacity = float(adv.mean()) * assumptions.max_adv_participation
                quantity = min(requested, _target_units(capacity, reference))
                if side == "BUY":
                    quantity = min(quantity, _target_units(reserved, reference))
                    # Reserve the estimated fee and impact too. The auction can
                    # still gap beyond the budget, in which case the lot is refused.
                    if quantity:
                        estimated = reference * quantity
                        slip, _ = _slippage_rate(code, estimated, float(adv.mean()), data, assumptions)
                        fee = _commission(code, estimated*(1+slip), data, assumptions, side=side)
                        quantity = min(quantity, _target_units(reserved-fee, reference*(1+slip)))
                        if quantity:
                            reserved -= quantity * reference * (1+slip) + fee
                frozen.append(dict(signal_date=target_signal, frozen_after_close=_date(prev),
                    trade_date=_date(day), etf_code=code,
                    side=side, reference_price=reference, requested_units=requested, submitted_units=quantity,
                    filled_units=0, adv20=float(adv.mean()), status="UNFILLED"))
            retry = False
            for order in frozen:
                orders.append(order)
                code, side, qty = order["etf_code"], order["side"], order["submitted_units"]
                buy = side == "BUY"
                row = raw[day, code]
                price, ref = row["open"], row["pre_close"]
                order.update(open_price=price, pre_close=ref)
                value = price * qty
                slip, participation = _slippage_rate(code, value, order["adv20"], data, assumptions)
                execution = price * (1 + slip if buy else 1 - slip)
                fee = _commission(code, execution*qty, data, assumptions, side=side)
                if not qty:
                    order["reason"] = ("CAPACITY" if order["adv20"]*assumptions.max_adv_participation
                                      < order["reference_price"]*LOT_SIZE else "PRIOR_CASH")
                elif (price/ref-1)*(1 if buy else -1) >= _limit_lock_ratio(code, assumptions):
                    order["reason"] = "LIMIT_LOCK"
                elif participation > assumptions.max_adv_participation + 1e-12:
                    order["reason"] = "CAPACITY"
                elif buy and execution*qty + fee > available + 1e-8:
                    order["reason"] = "PRIOR_CASH"
                else:
                    if buy:
                        available -= execution*qty + fee
                    cash += (-1 if buy else 1)*execution*qty - fee
                    units[code] = units.get(code, 0) + (qty if buy else -qty)
                    if units[code] < 0 or cash < -1e-8:
                        raise ValueError("ETF negative balance")
                    if not units[code]:
                        del units[code]
                    if qty < order["requested_units"]:
                        order["reason"] = ("CAPACITY" if order["adv20"]*assumptions.max_adv_participation
                                           < order["reference_price"]*order["requested_units"] else "PRIOR_CASH")
                    order.update(filled_units=qty, status="FILLED" if qty == order["requested_units"] else "PARTIAL",
                                 execution_price=execution, commission=fee, impact_cost=value*slip,
                                 participation=participation, cash_after=cash)
                retry |= order["status"] != "FILLED"
            if not retry:
                pending = None
        # An ex-date entitlement belongs to the previous close's holder.
        previous = curve[-1]["units"] if curve else {}
        for code, qty in previous.items():
            old, new = raw[prev, code]["close"], raw[day, code]["pre_close"]
            notice = _CASH_EVENTS.get((code, _date(day)))
            delta = Decimal(str(old)) - Decimal(str(new))
            if (notice and notice["record_date"] == _date(prev)
                    and abs(delta - Decimal(notice["per_ten"]) / 10) <= Decimal(".0005")):
                amount = float(Decimal(notice["per_ten"]) * qty / 10)
                distributions.append(dict(notice, code=code, units=qty, ex_date=_date(day),
                                          amount=amount, credit_at=None))
                receivable = round(receivable + amount, 2)
            elif notice or abs(delta) > Decimal(".0005"):
                gaps.append(dict(date=_date(day), code=code, units=qty, prior_close=old, pre_close=new,
                                 reason="UNVERIFIED_DISTRIBUTION_OR_SPLIT"))
        paid = 0.
        for event in distributions:
            if event["pay_date"] == _date(day):
                event["credit_at"] = _date(day) + " 15:00"
                paid += event["amount"]
        cash += paid
        receivable = round(receivable - paid, 2)
        mark = cash + receivable + sum(q * raw[day, code]["close"] for code,q in units.items())
        peak = max(peak, mark)
        dd = max(dd, 1-mark/peak)
        curve.append(dict(date=_date(day), cash=cash, units=dict(units), raw_mark=mark,
                          dividend_receivable=receivable, dividend_credit=paid))
    result = dict(status="BLOCKED" if gaps else "COMPLETE", initial_capital=capital,
                distributions=distributions, ledger_verified=False,
                final_equity_cny=None if gaps else mark, return_pct=None if gaps else (mark/capital-1)*100,
                max_close_drawdown_pct=None if gaps else dd*100, orders=orders, curve=curve, gaps=gaps,
                open_positions=units, unfilled=sum(x["status"] == "UNFILLED" for x in orders),
                partial=sum(x["status"] == "PARTIAL" for x in orders))
    if not gaps:
        if not _audit_ledger(result, raw, dates):
            raise ValueError("ETF ledger reconciliation failed")
        result["ledger_verified"] = True
    return result


def etf_study(engine, start, end):
    """Reconstruct registered monthly weights with an isolated 50,000 CNY account."""
    if not "2026-07-27" <= start <= end <= date.today().isoformat():
        raise ValueError("ETF date range outside forward period")
    with engine.connect() as conn:
        strategy = conn.execute(text("""
            SELECT /*+ MAX_EXECUTION_TIME(4000) */ strategy_id,version,instrument_scope,config_hash,manifest_json
            FROM st_strategy_version_v2 WHERE strategy_id='etf_trend_risk' AND version=:v
        """), dict(v=_VERSION)).mappings().one()
        universe = worker.registered_etf_universe_contract(dict(strategy))
        codes = universe["eligible_codes"]
        fees = worker._confirmed_etf_fee_profile(conn, start_date=start, end_date=end)
        if not fees["usable"]:
            raise ValueError("ETF fee coverage unavailable")
        contract = worker.registered_etf_dependency_data_contract(
            conn, eligible_codes=codes, backtest_start=start, end_date=end)
        sessions = [_date(x) for x in contract["formal_sessions"]]
        first = sessions.index(start)
        if not first or sessions[-1] != end or contract["effective_end"] != end:
            raise ValueError("ETF evaluation period unavailable")
        dates = [pd.Timestamp(d) for d in sessions[first-1:]]
        rows = conn.execute(text("""
            SELECT /*+ MAX_EXECUTION_TIME(8000) */ etf_code,trade_date,open,close,pre_close FROM sm_etf_kline
            WHERE adjust_type=0 AND k_type=1 AND validation_status='passed' AND quality_status='validated'
              AND data_source=:source AND etf_code IN :codes AND trade_date BETWEEN :a AND :b
        """).bindparams(bindparam("codes", expanding=True)),
            dict(codes=codes, a=_date(dates[0]), b=end, source=worker.ETF_RESEARCH_DATA_SOURCE)).mappings().all()
    raw = {(pd.Timestamp(row["trade_date"]), row["etf_code"]):
           {k: float(row[k]) for k in ("open", "close", "pre_close")} for row in rows}
    if (len(rows) != len(raw) or set(raw) != {(d,c) for d in dates for c in codes}
            or any(not math.isfinite(v) or v <= 0 for row in raw.values() for v in row.values())):
        raise ValueError("ETF native execution prices incomplete")
    data = contract["data"]
    schedule, contexts, exits = build_fast_risk_schedule(data, contract["monthly_targets"], end_date=end,
        risk_mode="daily_vol_stop", reentry_mode="none", reentry_cooldown_days=0)
    audit = worker._target_data_coverage_audit(data, schedule, end_date=end, target_codes=list(codes),
        expected_sessions=contract["formal_sessions"], expected_sessions_by_code=contract["expected_sessions_by_code"],
        native_session_dates=contract["native_session_dates"])
    worker._require_target_data_coverage(audit)
    events = contract["target_records"] + exits.to_dict("records")
    preceding = dict(zip(dates[1:], dates))
    if any(preceding.get(e["execution_date"]) != e["signal_date"] for e in events) or set(schedule)-set(preceding):
        raise ValueError("ETF target outside next session")
    assumptions = ExecutionAssumptions(initial_capital=50_000., **{k:float(fees[k]) for k in _FEE_KEYS})
    result = _account(data, schedule, raw, dates, assumptions)
    result.update(key="etf_trend_risk", version=_VERSION, config_hash=strategy["config_hash"],
        native_prices_hash=worker.canonical_json_hash([(_date(d),c,raw[d,c]) for d,c in sorted(raw)]),
        native_price_rows=len(raw), coverage=audit,
        start=start, end=end, funding_eligible=False, real_order_authority=False,
        dependency_hash=contract["contract_hash"], universe=universe, assumptions=asdict(assumptions),
        fees={k:str(v) for k,v in fees.items() if k != "account_id"}, blockers=worker.ETF_MUTABLE_INPUT_BLOCKERS,
        mode="RESEARCH_PREVIOUS_CLOSE_SIZED_NEXT_OPEN_PROXY",
        execution="原生月度目标和波动退出，前收冻结数量，竞价卖出款次日方可用于买入。开盘价模拟，无竞价队列证明。",
        targets=[dict(date=_date(d), signal_date=_date(preceding[d]), event=contexts[d]["event_type"],
                      weights={c:float(v) for c,v in w.items()})
                 for d,w in schedule.items()],
        exits=json.loads(exits.to_json(orient="records", date_format="iso")))
    return result
