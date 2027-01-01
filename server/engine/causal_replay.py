"""Research only. Time-stamped decisions, minute execution proxies and a cash ledger.

Prices are observations, never evidence of our place in an exchange queue. A
single order must fit within 10% of that minute's share volume. Slippage is a
cash expense on each side, separate from commissions, transfer and stamp tax.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
import json
from math import isfinite
from pathlib import Path

from server.common.knowledge_base import _atomic_write_json
from server.common.qmt_history_coverage import minute_time_grid
from server.common.research_execution_math import _execution_fee, _stock_rule, can_buy
from server.engine.strategy_four_lanes import _limit_ratio
from server.engine.strategy_rule_replay import ACCOUNT as _BASE_ACCOUNT
from server.trading_v2.config import canonical_json_hash


ACCOUNT = {**_BASE_ACCOUNT, "default_slippage_rate": .005}
_GRID = tuple(t[:5] for t in minute_time_grid() if t > "09:30:00")
_WEIGHTS = {"W2": .40, "W3": .36, "W1": .36, "W4_LOCK": .25}
_STRATEGIES = {w: (w,) for w in ("W1", "W2", "W3", "W4", "W4_LOCK")}
_STRATEGIES.update(COMBO3=("W2", "W3", "W1"), COMBO4=tuple(_WEIGHTS))
_HORIZONS = {"W1": 3, "W2": 5, "W3": 2, "W4": 1, "W4_LOCK": 1}


def _positive(number):
    return number is not None and isfinite(number) and number > 0


def cash_dividend(row, mark, qty, day):
    """Payable today only. Apply 20% stress even to holdings older than a calendar month."""
    if not row or row.get("action") or row.get("suspended") or not _positive(mark) or not _positive(qty):
        return None
    event, reference = row.get("dividend"), row.get("pre_close")
    if not isinstance(event, dict) or not _positive(reference):
        return None
    amount, identity = event.get("gross_per_share"), event.get("event_id")
    adjustment = event.get("reference_adjustment", amount)
    if (not isinstance(identity, str) or not identity.strip()
            or event.get("ex_date") != day or event.get("pay_date") != day
            or any(type(v) not in (int, float) or not _positive(v) for v in (amount, adjustment))):
        return None
    previous, gross_per_share = Decimal(str(mark)), Decimal(str(amount))
    drop = previous - Decimal(str(reference))
    if drop < 0 or abs(drop - Decimal(str(adjustment))) > Decimal(".005"):
        return None
    gross = (gross_per_share * int(qty)).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
    tax = (gross * Decimal(".20")).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
    return {"event_id": identity, "quantity": qty,
            "ex_date": day, "pay_date": day, "credit_at": day + " 15:00",
            "previous_close": mark, "pre_close": reference, "gross_per_share": amount,
            "reference_adjustment": adjustment,
            "gross": float(gross), "tax": float(tax), "tax_policy": "FLAT_20PCT_STRESS",
            "net": float(gross - tax)}


def daily_limits(code, name, day, pre_close):
    """Regular trading sessions only. The caller must exclude unrestricted IPO days."""
    if not _positive(pre_close) or "ST" in (name or "").upper() or "退" in (name or ""):
        return {"limit_up": None, "limit_down": None}
    ratio = Decimal(str(_limit_ratio(code, name, day)))
    base = Decimal(str(pre_close))
    return {key: float((base * multiple).quantize(Decimal(".01"), rounding=ROUND_HALF_UP))
            for key, multiple in (("limit_up", ratio), ("limit_down", 2 - ratio))}


def entry_quantity(code, day, open_price, budget, account):
    """Freeze shares at decision time, with exchange lots and fees included."""
    if not _positive(open_price) or not _positive(budget):
        return 0
    rule = _stock_rule({"stock_code": code}, date.fromisoformat(day))
    lot = rule["buy_lot_size"]
    size = int(budget / open_price / lot) * lot
    while size >= rule["first_buy_minimum"]:
        value = size * open_price
        if value + _execution_fee(value, account=account, sell=False) <= budget:
            return size
        size -= lot
    return 0


def fill_reason(side, price, volume, quantity, daily):
    """Return None for a modeled fill, or the explicit reason it was refused."""
    if side not in ("BUY", "SELL") or not _positive(quantity):
        raise ValueError("invalid order side or quantity")
    if not daily:
        return "MISSING_DAILY"
    if daily.get("suspended"):
        return "SUSPENDED"
    upper, lower = daily.get("limit_up"), daily.get("limit_down")
    if not _positive(upper) or not _positive(lower) or upper <= lower:
        return "MISSING_LIMITS"
    if not _positive(price) or not lower - 1e-6 <= price <= upper + 1e-6:
        return "INVALID_PRICE"
    if side == "BUY" and price >= upper - 1e-6:
        return "LIMIT_UP"
    if side == "SELL" and price <= lower + 1e-6:
        return "LIMIT_DOWN"
    if volume is None or not isfinite(volume) or volume < 0:
        return "MISSING_VOLUME"
    if volume < 10 * quantity:
        return "INSUFFICIENT_VOLUME"
    return None


def _hit_stop(p, price):
    stop = p["policy"]["stop"] if p.get("policy") else (.04 if p["weapon"] == "W3" else .05)
    return price <= p["entry_price"] * (1-stop) + 1e-8


def _hit_target(p, price):
    # Compare in price units just like the stop. 100 * .07 is slightly above 7.
    return price >= p["entry_price"] * (1+p["policy"]["take"]) - 1e-8


def _trigger(p, age, hhmm, price, avg, upper):
    """Use only data through this bar. Sale cannot occur on the triggering bar."""
    w = p["weapon"]
    if age == 0 and p.get("policy", {}).get("atr_exit"):
        return None
    change = round((price / p["entry_price"] - 1) * 100, 8)
    if _hit_stop(p, price):
        return "stop"
    if policy := p.get("policy"):
        high = p["high_water"] = max(p.get("high_water", p["entry_price"]), price)
        if (policy.get("lock_arm") and high >= p["entry_price"] * (1+policy["lock_arm"]) - 1e-8
                and change <= 100 * policy["lock_floor"]):
            return "profit_lock"
        if policy.get("arm") and high >= p["entry_price"] * (1+policy["arm"]) - 1e-8:
            line = high * (1-policy["trail"])
            if policy.get("floor"):
                line = max(line, p["entry_price"] * (1+policy["floor"]))
            if price <= line + 1e-8:
                return "trailing_stop"
        if policy.get("take") and _hit_target(p, price):
            return "target"
        if policy.get("weak_close") and age == 0 and hhmm == "15:00" and change < 0:
            return "weak_close"
        if (policy.get("weak_vwap") and age == 1 and hhmm == "10:30" and change < 0
                and _positive(avg) and price < avg):
            return "weak_1030"
        return "time_exit" if age >= policy["days"] and hhmm >= "14:50" else None
    if age == 0:
        return None
    peak = p["peak_pct"] = max(p["peak_pct"], change)
    if price >= upper - 1e-6:
        return None
    if w == "W1" and change >= 10:
        return "tp_10"
    if w == "W2":
        if peak >= 15 and peak - change >= 4:
            return "trail_15"
        if peak >= 8 and peak - change >= 3.5:
            return "trail_8"
    if w == "W3":
        if change >= 7:
            return "tp_7"
        if age == 1 and hhmm >= "10:30" and change < 0 and _positive(avg) and price < avg:
            return "weak_1030"
    if hhmm >= "14:50" and age >= _HORIZONS[w]:
        return "time_1450"
    return None


def _stats(trades):
    run = longest = wins = gross_win = gross_loss = 0
    for trade in trades:
        pnl = trade["pnl"]
        if pnl > 0:
            wins += 1
            gross_win += pnl
        else:
            gross_loss -= pnl
        run = run + 1 if pnl < 0 else 0
        longest = max(run, longest)
    return {"win_rate_pct": round(100 * wins / len(trades), 4) if trades else None,
            "profit_factor": round(gross_win / gross_loss, 6) if gross_loss else None,
            "max_loss_streak": longest}


class _Book:
    def __init__(self, strategy, capital, slippage, policy, omit_entries, open_time):
        self.open_time = open_time
        self.policy = policy
        self.confirm_open = bool(policy and policy.get("confirm_open"))
        self.omit_entries = omit_entries
        self.weapons = (strategy,) if policy else _STRATEGIES[strategy]
        self.account = {**ACCOUNT, "default_slippage_rate": slippage / 2}
        self.capital = self.equity = self.cash = self.peak = capital
        self.drawdown = 0.
        self.held, self.periods, self.gaps = {}, {}, {}
        self.trades, self.orders, self.curve = [], [], []
        self.fill_count = 0
        self.unknown_cashflow = False

    def _gap(self, code, day, reason, hhmm):
        gap = self.gaps.setdefault((code, day, reason), {
            "date": day, "code": code, "reason": reason, "first": hhmm, "count": 0})
        gap["last"] = hhmm
        gap["count"] += 1

    def _mark(self, receivable=0.):
        value = self.cash + receivable + sum(p["quantity"] * p["mark"] for p in self.held.values())
        self.peak = max(self.peak, value)
        self.drawdown = max(self.drawdown, (1 - value / self.peak) * 100)
        period = self.period
        period["peak"] = max(period["peak"], value)
        period["max_drawdown_pct"] = max(period["max_drawdown_pct"], (1 - value / period["peak"]) * 100)
        return round(value, 2)

    def _reserve(self, day, picks, daily):
        # Later rejections cannot be used to select a different opening order.
        orders = []
        taken = set(self.held)
        sectors = {p["industry"] for p in self.held.values()}
        available = self.cash
        brake = self.policy and self.policy.get("loss_brake")
        if brake:
            # Prior sessions' settled trades are already part of the checkpoint.
            losses = 0
            for trade in reversed(self.trades):
                if trade["pnl"] > 0:
                    break
                losses += trade["pnl"] < 0
            factor = (1., .5, .25)[min(losses, 2)]
        for w in self.weapons:
            for pick in picks.get(w, ()):
                code, sector = pick["code"], pick.get("industry") or None
                if sector in ("其他", "未知"):
                    sector = None
                row = daily.get((code, day))
                opening = row.get("auction_open", row.get("open")) if row else None
                order = {"side": "BUY", "code": code, "industry": sector, "weapon": w,
                         "signal_date": pick.get("signal_date"), "decision_at": day + " " + self.open_time,
                         "quantity": 0, "status": "UNFILLED"}
                if len(self.omit_entries) in (3, 6) and (day, code, w) in self.omit_entries:
                    order["top3_target"] = True
                self.orders.append(order)
                if code in taken:
                    order["reason"] = "DUPLICATE_POSITION"
                elif len(taken) >= (1 if self.confirm_open or (self.policy or {}).get("single_slot") else 2):
                    order["reason"] = "SLOTS_FULL"
                elif taken and (not sector or None in sectors):
                    order["reason"] = "UNKNOWN_INDUSTRY_SINGLE_POSITION"
                elif sector in sectors:
                    order["reason"] = "INDUSTRY_OCCUPIED"
                elif row and row.get("suspended"):
                    order["reason"] = "SUSPENDED"
                elif row and row.get("excluded"):
                    order["reason"] = "EXCLUDED_OR_UNKNOWN_NAME"
                elif not _positive(opening):
                    order["reason"] = "MISSING_OPEN"
                    self._gap(code, day, order["reason"], self.open_time)
                else:
                    weight = _WEIGHTS[w] if len(self.weapons) > 1 else .40
                    fixed = None
                    if self.policy:
                        from server.engine.selection_study import budget_fraction, entry_policy
                        policy = entry_policy(self.policy, pick)
                        if policy.get("atr_exit"):
                            order["atr_fraction"] = pick["atr_fraction"]
                        if policy.get("breadth_size"):
                            order["open_breadth"] = pick["open_breadth"]
                        fixed = policy.get("fixed_budget")
                        if fixed is None:
                            weight = budget_fraction(policy, self.equity, self.prior_peak)
                            if weight <= 0:
                                order["reason"] = "DRAWDOWN_PAUSE"
                                continue
                    if fixed is not None:
                        # Fixed-budget strategies abandon the whole order if cash is short.
                        if available + 1e-9 < fixed:
                            order["reason"] = "LOT_OR_CASH"
                            continue
                        budget = round(float(fixed), 2)
                    else:
                        budget = round(min(self.equity * weight, available), 2)
                    if brake:
                        order["loss_brake"] = dict(prior_losses=losses, factor=factor, base_budget=budget,
                                                   prior_peak=self.prior_peak)
                        budget = round(budget * factor, 2)
                        order["budget"] = budget
                    size = entry_quantity(code, day, opening, budget, self.account)
                    if not size:
                        order["reason"] = "LOT_OR_CASH"
                        continue
                    order.update(quantity=size, reference_price=opening, budget=budget)
                    if self.confirm_open:
                        last = pick.get("reference")
                        if (not _positive(last) or not _positive(row.get("pre_close"))
                                or abs(row["pre_close"] - last) > .005):
                            order["reason"] = "INVALID_PREVIOUS_CLOSE"
                            self._gap(code, day, order["reason"], self.open_time)
                            continue
                        order.update(reserved_at=order["decision_at"], previous_close=last,
                                     pre_close=row["pre_close"])
                    if not sector:
                        order["constraint"] = "UNKNOWN_INDUSTRY_SINGLE_POSITION"
                    taken.add(code)
                    sectors.add(sector)
                    available -= budget
                    orders.append(order)
        return orders

    def _confirm(self, day, order, row, frame):
        order["decision_at"] = day + " 09:31"
        quote = frame.get("09:31")
        if quote is None:
            reason = "MISSING_0931"
        else:
            price, _, volume = quote
            if not _positive(row.get("limit_up")) or not _positive(row.get("limit_down")):
                reason = "MISSING_LIMITS"
            elif not _positive(price) or not row["limit_down"] - 1e-6 <= price <= row["limit_up"] + 1e-6:
                reason = "INVALID_PRICE"
            elif volume is None or not isfinite(volume) or volume < 0:
                reason = "MISSING_VOLUME"
            else:
                order.update(confirmation_price=price, confirmation_volume=volume)
                if volume > 0 and price > max(order["reference_price"], order["previous_close"]):
                    return True
                order["reason"] = "OPEN_NOT_CONFIRMED"
                return False
        order["reason"] = reason
        self._gap(order["code"], day, reason, "09:31")
        return False

    def _enter(self, day, index, order, row, frame, hhmm):
        code, size = order["code"], order["quantity"]
        if (day, code, order["weapon"]) in self.omit_entries:
            # A post-hoc stress test cannot free a slot for another opening order.
            order["reason"] = "OMITTED_WINNER_STRESS"
            return
        quote = frame.get(hhmm)
        if quote is None:
            order["reason"] = "MISSING_" + hhmm.replace(":", "")
            self._gap(code, day, order["reason"], hhmm)
            return
        price, _, volume = quote
        reason = fill_reason("BUY", price, volume, size, row)
        if reason:
            order["reason"] = reason
            if reason.startswith(("MISSING", "INVALID")):
                self._gap(code, day, reason, hhmm)
            return
        value = round(price * size, 2)
        fee = round(_execution_fee(value, account=self.account, sell=False), 2)
        if value + fee > min(self.cash, order["budget"]):
            order["reason"] = "INSUFFICIENT_CASH" if value + fee > self.cash else "OVER_BUDGET"
            return
        self.cash = round(self.cash - value - fee, 2)
        self.fill_count += 1
        order.update(status="MODELED_FILL", fill_at=day + " " + hhmm, price=price, fee=fee,
                     minute_volume=volume, cash_after=self.cash, fill_sequence=self.fill_count)
        self.held[code] = {"code": code, "industry": order["industry"], "weapon": order["weapon"],
                           "entry_decision_at": order["decision_at"], "signal_date": order["signal_date"],
                           "entry_at": order["fill_at"], "entry_price": price, "entry_fee": fee,
                           "quantity": size, "entry_day_index": index, "peak_pct": 0.,
                           "mark": price, "pending": None}
        if self.policy:
            from server.engine.selection_study import entry_policy
            self.held[code]["policy"] = entry_policy(self.policy, order)

    def _sale(self, p, price):
        size = p["quantity"]
        value = round(price * size, 2)
        fee = round(_execution_fee(value, account=self.account, sell=True), 2)
        basis = p["entry_price"] * size + p["entry_fee"]
        income = round(sum(d["net"] for d in p.get("dividends", ())), 2)
        return value, fee, basis, income, round(value - fee - basis + income, 2)

    def _exit(self, p, stamp, price, volume, row):
        order, size = p["pending"], p["quantity"]
        reason = fill_reason("SELL", price, volume, size, row)
        if reason:
            order["unfilled"][reason] += 1
            order["last_unfilled_at"] = stamp
            return
        value, fee, basis, income, pnl = self._sale(p, price)
        self.cash = round(self.cash + value - fee, 2)
        self.fill_count += 1
        order.update(status="MODELED_FILL", fill_at=stamp, price=price, fee=fee,
                     minute_volume=volume, cash_after=self.cash, fill_sequence=self.fill_count)
        self.trades.append({k: p[k] for k in ("code", "industry", "weapon", "quantity", "entry_at",
                                                "entry_decision_at", "signal_date", "entry_price", "entry_fee")} |
                           {"exit_at": stamp, "exit_price": price, "exit_fee": fee, "pnl": pnl,
                            "return_pct": round(pnl / basis * 100, 6), "exit_reason": order["reason"],
                            "decision_at": order["decision_at"], "dividends": p.get("dividends", []),
                            "net_dividends": income})
        del self.held[p["code"]]

    def _queue_exit(self, p, stamp, price, reason):
        p["pending"] = {"side": "SELL", "code": p["code"], "weapon": p["weapon"],
                        "quantity": p["quantity"], "decision_at": stamp, "trigger_price": price,
                        "reason": reason, "status": "PENDING", "unfilled": Counter(),
                        "order_index": len(self.orders)}
        self.orders.append(p["pending"])

    def _observe(self, day, index, hhmm, p, row, quote):
        code = p["code"]
        if not quote:
            self._gap(code, day, "MISSING_MINUTE", hhmm)
            return
        price, avg, volume = quote
        if not _positive(price) or not row["limit_down"] - 1e-6 <= price <= row["limit_up"] + 1e-6:
            self._gap(code, day, "INVALID_PRICE", hhmm)
            return
        p["mark"] = price
        age = index - p["entry_day_index"]
        stamp = day + " " + hhmm
        if p["pending"]:
            if age > 0:
                if volume is None or not isfinite(volume) or volume < 0:
                    self._gap(code, day, "MISSING_VOLUME", hhmm)
                self._exit(p, stamp, price, volume, row)
            return
        check_avg = ((p["weapon"] == "W3" and hhmm >= "10:30")
                     or (p.get("policy", {}).get("weak_vwap") and hhmm == "10:30"))
        if age == 1 and check_avg and price < p["entry_price"] and not _positive(avg):
            self._gap(code, day, "MISSING_VWAP", hhmm)
        reason = _trigger(p, age, hhmm, price, avg, row["limit_up"])
        if (not reason and age == 1 and hhmm == "14:50" and p.get("policy", {}).get("cost_check")
                and self._sale(p, price)[-1] <= 0):
            reason = "below_net_cost"
        if reason:
            self._queue_exit(p, stamp, price, reason)

    def session(self, day, index, picks, daily, frame):
        if self.unknown_cashflow:
            return
        self.prior_peak = self.peak
        key = day[:4] + ("-H1" if day[5:7] <= "06" else "-H2")
        limit_evidence = {}
        self.period = self.periods.setdefault(key, {
            "start_date": day, "start_equity": self.equity, "peak": self.equity, "max_drawdown_pct": 0.,
            "first_trade": len(self.trades)})
        active = {}
        dividends = []
        for code, p in self.held.items():
            row = daily.get((code, day))
            if row and row.get("suspended") and row.get("dividend") is None and not row.get("action"):
                continue
            if not row or not _positive(row.get("pre_close")):
                self._gap(code, day, "MISSING_DAILY", self.open_time)
                self.unknown_cashflow = True
                return
            event = row.get("dividend")
            credit = cash_dividend(row, p["mark"], p["quantity"], day) if event is not None else None
            if (row.get("action") or row.get("suspended")
                    or (event is not None and credit is None)
                    or (not credit and abs(row["pre_close"] - p["mark"]) > .005)
                    or (credit and any(d["code"] == code and d["event_id"] == credit["event_id"]
                                       for session in self.curve for d in session.get("dividends", ())))):
                self._gap(code, day, "UNVERIFIED_CORPORATE_ACTION", self.open_time)
                self.unknown_cashflow = True
                return
            if credit:
                credit.update(code=code, entry_at=p["entry_at"])
                dividends.append(credit)
                p.setdefault("dividends", []).append(dict(credit))
            if not _positive(row.get("limit_up")) or not _positive(row.get("limit_down")):
                self._gap(code, day, "MISSING_LIMITS", self.open_time)
                continue
            if row.get("limit_basis"):
                limit_evidence[code] = {k: row[k] for k in ("limit_basis","limit_up","limit_down","pre_close")}
            opening = row.get("auction_open", row.get("open"))
            if _positive(opening):
                p["mark"] = opening
                if not p["pending"] and _hit_stop(p, opening):
                    self._queue_exit(p, day + " " + self.open_time, opening, "gap_stop")
                elif not p["pending"] and p.get("policy", {}).get("atr_exit") and _hit_target(p, opening):
                    self._queue_exit(p, day + " " + self.open_time, opening, "target")
            else:
                self._gap(code, day, "MISSING_OPEN", self.open_time)
            active[code] = (row, frame(code))
        # An entitlement is part of NAV at ex-open. It cannot finance any order this session.
        receivable = round(sum(d["net"] for d in dividends), 2)
        if self.held:
            self._mark(receivable)
        first_bar = "09:31"
        for order in self._reserve(day, picks, daily):
            code = order["code"]
            data = (daily[(code, day)], frame(code))
            if self.confirm_open:
                # This single-slot account was flat at reservation. Only the
                # confirmation can consume 09:31, never the new position.
                if not self._confirm(day, order, *data):
                    continue
                first_bar = "09:32"
            self._enter(day, index, order, *data, first_bar)
            if code in self.held:
                active[code] = data
        if active:
            for hhmm in _GRID:
                if hhmm < first_bar:
                    continue
                for code in tuple(self.held):
                    if code in active:
                        row, bars = active[code]
                        self._observe(day, index, hhmm, self.held[code], row, bars.get(hhmm))
                self._mark(receivable)
                if not self.held:
                    break
        # A close is usable for end-of-day valuation only, never intraday decisions.
        for code, p in self.held.items():
            row = daily[(code, day)]
            if row.get("suspended"):
                continue
            if not _positive(row.get("close")):
                self._gap(code, day, "MISSING_CLOSE", "15:00")
                self.unknown_cashflow = True
                return
            if code in active and "15:00" in active[code][1] and abs(row["close"] - p["mark"]) > .005:
                self._gap(code, day, "CLOSE_MISMATCH", "15:00")
            p["mark"] = row["close"]
        self.cash = round(self.cash + receivable, 2)
        value = self._mark()
        self.curve.append({"date": day, "cash": self.cash, "equity": value,
                           "return_pct": round(100 * (value / self.equity - 1), 6),
                           "holdings": {code: [p["quantity"], p["mark"]] for code, p in self.held.items()},
                           "position_count": len(self.held)})
        if limit_evidence:
            self.curve[-1]["limit_evidence"] = limit_evidence
        if dividends:
            self.curve[-1]["dividends"] = dividends
        self.equity = value
        self.period.update(end_date=day, end_equity=value, last_trade=len(self.trades),
                           has_gaps=bool(self.gaps))

    def report(self):
        periods = {}
        for key, p in self.periods.items():
            blocked = p.get("has_gaps", True) or (self.unknown_cashflow and p is self.period)
            trades = self.trades[p["first_trade"]:p.get("last_trade", p["first_trade"])]
            end = p.get("end_equity")
            ret = round(100 * (end / p["start_equity"] - 1), 6) if end is not None else None
            periods[key] = {"start_date": p["start_date"], "end_date": p.get("end_date"),
                            "start_equity": p["start_equity"], "end_equity": end,
                            "return_pct": None if blocked else ret,
                            "observed_return_pct": ret if not (self.unknown_cashflow and p is self.period) else None,
                            "max_drawdown_pct": None if blocked else round(p["max_drawdown_pct"], 6),
                            "trades": len(trades), **_stats(trades)}
        ret = round((self.equity / self.capital - 1) * 100, 6)
        dd = round(self.drawdown, 6)
        return {"status": "BLOCKED" if self.gaps else "COMPLETE",
                "mode": "MODELED_MINUTE_REPLAY", "initial_cash": self.capital, "open_time": self.open_time,
                "cash": self.cash, "equity": None if self.unknown_cashflow else self.equity,
                "return_pct": None if self.gaps else ret,
                "max_drawdown_pct": None if self.gaps else dd,
                "observed_return_pct": None if self.unknown_cashflow else ret,
                "observed_max_drawdown_pct": None if self.unknown_cashflow else dd,
                "orders": self.orders, "trades": self.trades, "open_positions": list(self.held.values()),
                "net_dividends": round(sum(d["net"] for row in self.curve for d in row.get("dividends", ())), 2),
                "missing": list(self.gaps.values()), "equity_curve": self.curve, "periods": periods,
                "fees": self.account, "minute_participation_cap": .10, **_stats(self.trades),
                **({"loss_brake_policy": self.policy} if self.policy and self.policy.get("loss_brake") else {}),
                **({"fixed_budget": round(float(self.policy["fixed_budget"]), 2)}
                   if self.policy and self.policy.get("fixed_budget") else {}),
                "out_of_sample_status": "RETROSPECTIVE_NOT_PRISTINE",
                "funding_eligible": False, "real_order_authority": False}


class _Checkpoint:
    """An atomic account snapshot points only to already committed ledger days."""

    _FIELDS = ("cash", "equity", "peak", "drawdown", "fill_count", "periods", "held", "unknown_cashflow")

    def __init__(self, path, books, dates, signals):
        self.path = Path(path)
        self.folder = self.path.with_suffix("") if self.path.suffix else self.path.with_suffix(".days")
        self.books = [b for scenarios in books.values() for b in scenarios.values()]
        self.dates = dates
        self.identity = canonical_json_hash({
            "schema": "causal-ledger-v1", "dates": dates, "signals": signals,
            "books": [(s, name, b.capital, b.account, b.policy, b.omit_entries, b.open_time)
                      for s, group in books.items() for name, b in group.items()]})
        self.digests = []

    def resume(self):
        if self.path.exists():
            state = json.loads(self.path.read_text(encoding="utf-8"))
            self.digests = state["digests"]
            if state["identity"] != self.identity or len(self.digests) != state["last_day_index"] + 1:
                raise ValueError("replay checkpoint identity mismatch")
            for day, digest in zip(self.dates, self.digests):
                changes = json.loads((self.folder / f"{day}.json").read_text(encoding="utf-8"))
                if digest != canonical_json_hash(changes):
                    raise ValueError(f"replay checkpoint ledger mismatch {day}")
                for book, (orders, updates, trades, curve) in zip(self.books, changes, strict=True):
                    book.orders.extend(orders)
                    for order in updates:
                        book.orders[order["order_index"]] = order
                    book.trades.extend(trades)
                    book.curve.extend(curve)
            for book, snapshot in zip(self.books, state["accounts"], strict=True):
                for key in self._FIELDS:
                    setattr(book, key, snapshot[key])
                book.period = book.periods[next(reversed(book.periods))]
                book.gaps = {(g["code"], g["date"], g["reason"]): g for g in snapshot["gaps"]}
                for p in book.held.values():
                    if p["pending"]:
                        order = book.orders[p["pending"]["order_index"]]
                        order["unfilled"] = Counter(order["unfilled"])
                        p["pending"] = order
        self._cursor()
        return len(self.digests)

    def _cursor(self):
        self.cursor = [(len(b.orders), len(b.trades), len(b.curve),
                        [p["pending"] for p in b.held.values() if p["pending"]]) for b in self.books]

    def save(self, index):
        changes, accounts = [], []
        for b, (oi, ti, ci, updates) in zip(self.books, self.cursor):
            changes.append((b.orders[oi:], updates, b.trades[ti:], b.curve[ci:]))
            accounts.append({k: getattr(b, k) for k in self._FIELDS} | {"gaps": list(b.gaps.values())})
        _atomic_write_json(self.folder / f"{self.dates[index]}.json", changes)
        self.digests.append(canonical_json_hash(changes))
        _atomic_write_json(self.path, {"identity": self.identity, "last_day_index": index,
                                       "last_day": self.dates[index], "digests": self.digests,
                                       "accounts": accounts})
        self._cursor()


def replay_costs(dates, signals, daily, minutes, *, slippages=(.0025, .005, .01),
                 capital=50_000., strategies=None, progress=None, checkpoint=None, policies=None, omit_entries=None):
    """Replay all cost scenarios together. Each (code, day) frame is read at most once.

    Dates are ordered ISO exchange sessions. Signals contain date (entry day),
    code, weapon, industry and optional signal_date (source day), in rank order.
    Minute tuples contain HH:MM, last price, cumulative VWAP, and minute shares.
    Slippages express total round-trip rates, split evenly across buy and sell.
    """
    dates, signals = list(dates), list(signals)
    if not dates or dates != sorted(set(dates)) or not _positive(capital):
        raise ValueError("invalid replay dates or initial cash")
    for day in dates:
        date.fromisoformat(day)
    policies = policies or {}
    if policies.keys() & _STRATEGIES.keys():
        raise ValueError("study may not replace an existing strategy")
    allowed = {**_STRATEGIES, **policies}
    names = tuple(allowed if strategies is None else strategies)
    if not names or set(names) - allowed.keys() or not slippages or any(not 0 <= s < 1 for s in slippages):
        raise ValueError("invalid strategies or round-trip slippage")
    omitted = {}
    for (cost, name), entries in (omit_entries or {}).items():
        if cost not in slippages or name not in names or not entries:
            raise ValueError("invalid winner omission scenario")
        if isinstance(entries[0], str):
            entries = (entries,)
        keys = tuple(tuple(entry) for entry in entries)
        if len(keys) not in (1, 3, 6) or len(set(keys)) != len(keys):
            raise ValueError("invalid winner omission count")
        omitted[cost, name] = keys
    open_time = getattr(daily, "open_time", "09:26")
    books = {s: {name: _Book(name, capital, s, policies.get(name), omitted.get((s, name), ()), open_time)
                 for name in names} for s in slippages}
    active_weapons = {w for name in names for w in _STRATEGIES.get(name, (name,))}
    picks = defaultdict(lambda: defaultdict(list))
    sessions = set(dates)
    for signal in signals:
        day, weapon = signal["date"], signal["weapon"]
        if not can_buy(signal["code"]):
            raise ValueError("restricted security in research selection")
        if day not in sessions or (weapon not in _HORIZONS and weapon not in policies) or (signal.get("signal_date") or "") >= day:
            raise ValueError("invalid entry session or non-causal signal")
        if weapon in active_weapons:
            picks[day][weapon].append(signal)
    for (cost, name), entries in omitted.items():
        for day, code, weapon in entries:
            if (weapon not in books[cost][name].weapons
                    or sum(s["code"] == code for s in picks[day][weapon]) != 1):
                raise ValueError("winner omission requires a unique signal")
    archive = _Checkpoint(checkpoint, books, dates, signals) if checkpoint is not None else None
    start = archive.resume() if archive else 0
    for index in range(start, len(dates)):
        day = dates[index]
        frames = {}
        if hasattr(minutes, "prepare"):
            codes = {s["code"] for ranked in picks[day].values() for s in ranked}
            for scenarios in books.values():
                for book in scenarios.values():
                    if not book.unknown_cashflow:
                        codes.update(book.held)
            minutes.prepare(day, sorted(codes))

        def frame(code):
            if code not in frames:
                data = {}
                for hhmm, price, avg, shares in minutes.get((code, day)) or ():
                    t = str(hhmm)[:5]
                    if t in data:
                        raise ValueError(f"duplicate minute {code} {day} {t}")
                    data[t] = price, avg, shares
                frames[code] = data
            return frames[code]

        for scenarios in books.values():
            for book in scenarios.values():
                book.session(day, index, picks[day], daily, frame)
        if archive:
            archive.save(index)
        if progress:
            progress(index + 1, len(dates), day)
    return {s: {name: book.report() for name, book in scenarios.items()} for s, scenarios in books.items()}


def replay(dates, signals, daily, minutes, *, slippage=.005, capital=50_000., strategies=None,
           progress=None, checkpoint=None):
    return replay_costs(dates, signals, daily, minutes, slippages=(slippage,), capital=capital,
                        strategies=strategies, progress=progress, checkpoint=checkpoint)[slippage]


def audit_book(report):
    """Reconstruct holdings and cash from recorded executions without using the simulator.

    This checks ledger timing, not the upstream availability of signal features.
    Unfilled and pending instructions never transfer shares or cash.
    """
    from server.engine.selection_study import CONFIRM_OPEN, SINGLE_SLOT
    failed = {"cash": False, "positions": False, "causality": False}
    try:
        if report["equity"] is None or not report["equity_curve"]:
            return failed
        balance = report["initial_cash"]
        cash = positions = timing = True
        held, pending, fills = {}, {}, defaultdict(list)
        brake = report.get("loss_brake_policy")
        fixed_budget = report.get("fixed_budget")
        if fixed_budget is not None and not _positive(fixed_budget):
            return failed
        opening_time = report.get("open_time", "09:26")
        timing &= opening_time in ("09:26", "09:30")
        sized = defaultdict(list)
        curve = report["equity_curve"]
        days = [row["date"] for row in curve]
        timing &= days == sorted(set(days))
        for o in report["orders"]:
            side, code, status = o["side"], o["code"], o["status"]
            day, hhmm = o["decision_at"].split()
            timing &= day in days and hhmm in (opening_time, *_GRID)
            if side == "BUY":
                timing &= (o.get("signal_date") or "") < day
                if o["weapon"] in SINGLE_SLOT:
                    cash &= fixed_budget == SINGLE_SLOT[o["weapon"]]
                if fixed_budget is not None and "budget" in o:
                    cash &= o["budget"] == fixed_budget
                if "loss_brake" in o or (brake and "budget" in o):
                    if not brake or not brake["loss_brake"] or "loss_brake" not in o:
                        return failed
                    sized[day].append(o)
                if o["weapon"] in CONFIRM_OPEN and o.get("reserved_at"):
                    timing &= o["reserved_at"] == day + " " + opening_time and hhmm == "09:31"
                    timing &= (_positive(o["previous_close"]) and _positive(o["pre_close"])
                               and abs(o["previous_close"] - o["pre_close"]) <= .005)
                    if "confirmation_price" in o:
                        strong = (_positive(o["confirmation_volume"]) and _positive(o["confirmation_price"])
                                  and o["confirmation_price"] > max(o["reference_price"], o["previous_close"]))
                        timing &= strong if status == "MODELED_FILL" else strong == (o.get("reason") != "OPEN_NOT_CONFIRMED")
                    else:
                        timing &= status == "UNFILLED" and o.get("reason") in {
                            "MISSING_0931", "INVALID_PRICE", "MISSING_LIMITS", "MISSING_VOLUME"}
                else:
                    timing &= hhmm == opening_time and not o.get("reserved_at")
                    timing &= o["weapon"] not in CONFIRM_OPEN or status == "UNFILLED"
            elif side != "SELL":
                return failed
            if status == "MODELED_FILL":
                fills[o["fill_at"][:10]].append(o)
                timing &= o["fill_at"] > o["decision_at"] and o["fill_at"][11:] in _GRID
                if side == "BUY":
                    timing &= o["fill_at"] == day + (" 09:32" if o["weapon"] in CONFIRM_OPEN else " 09:31")
            elif "fill_at" in o or "fee" in o or "cash_after" in o:
                return failed
            elif status == "PENDING" and side == "SELL" and code not in pending:
                pending[code] = o
            elif status != "UNFILLED" or side != "BUY":
                return failed
        trade_i = sequence = 0
        prior, credited, paid = {}, set(), defaultdict(list)
        losses = 0
        prior_equity = prior_peak = balance
        total_income = 0.
        for row in curve:
            # Rebuild opening reservations before any of today's exits or dividend credits.
            if row["date"] in sized:
                from server.engine.selection_study import budget_fraction, entry_policy
                available = balance
                factor = 1. if not losses else .5 if losses == 1 else .25
                for order in sized[row["date"]]:
                    evidence = order["loss_brake"]
                    timing &= evidence["prior_losses"] == losses and evidence["factor"] == factor
                    peak = evidence["prior_peak"]
                    timing &= peak >= prior_peak and peak + 1e-6 >= prior_equity
                    prior_peak = peak
                    weight = budget_fraction(entry_policy(brake, order), prior_equity, peak)
                    base = round(min(prior_equity * weight, available), 2)
                    cash &= evidence["base_budget"] == base and order["budget"] == round(base * factor, 2)
                    if order["quantity"] and order.get("reason") != "INVALID_PREVIOUS_CLOSE":
                        available -= order["budget"]
            prior_equity = row["equity"]
            # Reconstruct ex-date eligibility from the prior close, before processing any fills.
            due = 0.
            for d in row.get("dividends", ()):
                code, day = d["code"], row["date"]
                entry = held[code]
                qty, mark = prior[code]
                identity = code, d["event_id"]
                if not isinstance(identity[1], str) or not identity[1].strip() or identity in credited:
                    return failed
                credited.add(identity)
                positions &= qty == d["quantity"] == entry["quantity"]
                timing &= d["entry_at"] == entry["fill_at"] and entry["fill_at"][:10] < day
                timing &= d["ex_date"] == day == d["pay_date"] and d["credit_at"] == day + " 15:00"
                gross_per_share = Decimal(str(d["gross_per_share"]))
                adjustment = Decimal(str(d["reference_adjustment"]))
                differential = Decimal(str(mark)) - Decimal(str(d["pre_close"]))
                cash &= (d["previous_close"] == mark and d["pre_close"] > 0 and gross_per_share > 0
                         and adjustment > 0 and differential >= 0 and abs(differential - adjustment) <= Decimal(".005"))
                gross = (gross_per_share * qty).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
                tax = (gross / 5).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
                net = float(gross - tax)
                cash &= d["tax_policy"] == "FLAT_20PCT_STRESS" and d["gross"] == float(gross)
                cash &= d["tax"] == float(tax) and d["net"] == net
                due = round(due + net, 2)
                paid[code].append(d)
            events = sorted(fills.pop(row["date"], ()), key=lambda o: (
                o["fill_at"], o["side"] == "SELL", o["fill_sequence"]))
            for order in events:
                sequence += 1
                timing &= order["fill_sequence"] == sequence
                code, qty = order["code"], order["quantity"]
                sell = order["side"] == "SELL"
                value = round(qty * order["price"], 2)
                fee = round(_execution_fee(value, account=report["fees"], sell=sell), 2)
                balance = round(balance + (value if sell else -value) - fee, 2)
                cash &= balance >= 0 and balance == order["cash_after"] and fee == order["fee"]
                positions &= qty > 0 and order["minute_volume"] >= 10 * qty
                if not sell:
                    sector = order["industry"]
                    if order["weapon"] in CONFIRM_OPEN or order["weapon"] in SINGLE_SLOT:
                        positions &= not prior and not held
                    cash &= value + fee <= order["budget"]
                    positions &= code not in held and len(held) < 2
                    positions &= all(bool(sector and h["industry"] and sector != h["industry"]) for h in held.values())
                    positions &= qty == entry_quantity(code, row["date"], order["reference_price"],
                                                       order["budget"], report["fees"])
                    held[code] = order
                    continue
                entry = held.pop(code)
                trade = report["trades"][trade_i]
                trade_i += 1
                timing &= entry["fill_at"] < order["decision_at"] and entry["fill_at"][:10] < row["date"]
                timing &= (trade["entry_at"], trade["decision_at"], trade["exit_at"]) == (
                    entry["fill_at"], order["decision_at"], order["fill_at"])
                timing &= trade["entry_decision_at"] == entry["decision_at"] and trade["signal_date"] == entry["signal_date"]
                positions &= trade["code"] == code and trade["quantity"] == entry["quantity"] == qty
                positions &= trade["weapon"] == entry["weapon"] == order["weapon"]
                cash &= trade["entry_price"] == entry["price"] and trade["exit_price"] == order["price"]
                cash &= trade["entry_fee"] == entry["fee"] and trade["exit_fee"] == fee
                receipts = paid.pop(code, [])
                income = round(sum(d["net"] for d in receipts), 2)
                basis = qty * entry["price"] + entry["fee"]
                pnl = round(value - fee - basis + income, 2)
                losses = 0 if pnl > 0 else losses + (pnl < 0)
                cash &= trade.get("dividends", []) == receipts and trade.get("net_dividends", 0.) == income
                cash &= trade["pnl"] == pnl and trade["return_pct"] == round(pnl / basis * 100, 6)
            balance = round(balance + due, 2)
            total_income = round(total_income + due, 2)
            prior = row["holdings"]
            positions &= len(held) == row["position_count"]
            positions &= {c: o["quantity"] for c, o in held.items()} == {c: v[0] for c, v in row["holdings"].items()}
            value = sum(size * mark for size, mark in row["holdings"].values())
            cash &= row["cash"] == balance and row["equity"] == round(balance + value, 2)
        if fills or trade_i != len(report["trades"]):
            return failed
        remaining = {p["code"]: p for p in report["open_positions"]}
        positions &= len(remaining) == len(report["open_positions"]) and remaining.keys() == held.keys()
        positions &= pending.keys() <= held.keys()
        for code, entry in held.items():
            p = remaining[code]
            positions &= p["quantity"] == entry["quantity"] and p["pending"] == pending.get(code)
            positions &= p["weapon"] == entry["weapon"] and p["industry"] == entry["industry"]
            positions &= p["mark"] == curve[-1]["holdings"][code][1]
            timing &= p["entry_at"] == entry["fill_at"]
            timing &= p["entry_decision_at"] == entry["decision_at"] and p["signal_date"] == entry["signal_date"]
            cash &= p["entry_price"] == entry["price"] and p["entry_fee"] == entry["fee"]
            cash &= p.get("dividends", []) == paid.get(code, [])
            if p["pending"]:
                timing &= p["pending"]["decision_at"] > entry["fill_at"]
                positions &= p["pending"]["quantity"] == entry["quantity"]
        cash &= report.get("net_dividends", 0.) == total_income
        cash &= report["cash"] == balance and report["equity"] == curve[-1]["equity"]
        return {"cash": bool(cash), "positions": bool(positions), "causality": bool(timing)}
    except (KeyError, TypeError, ValueError, IndexError, ArithmeticError, AttributeError):
        return failed
