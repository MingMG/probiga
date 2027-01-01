"""Fixed-reservation A-share research ledger. Prices are in fen and money is settled in fen."""
from __future__ import annotations

import hashlib
import json
from collections import Counter
from decimal import Decimal, ROUND_HALF_UP

import numpy as np

from server.common.research_execution_math import _execution_fee, can_buy
from server.engine import dislocation, issuer_events, multiweek
from server.engine.medium_horizon import HOLD, METHODS
from server.engine.causal_replay import ACCOUNT, daily_limits, entry_quantity, fill_reason

AUCTION = ("OPEN", "OPEN_RISK")
SHORT_STRESS = ("PRIMARY", "EARLY", "DELAY", "COST", "TOUCH")
RULES = ("BASE", "LATE", "RISK", "TRAIL", "JOINT")
SCENARIOS = {"PRIMARY": (50, 0, False), "EARLY": (50, -1, False), "DELAY": (50, 1, False),
             "COST": (70, 0, False), "TOUCH": (50, 0, True),
             "HIGHCOST": (75, 0, False), "WEIGHTED": (50, 0, False)}
GRID = tuple("%02d%02d" % divmod(i, 60) for i in (*range(570, 691), *range(781, 901)))
# Company notices. Do not use a subsequent risk warning to veto the previous day's plan.
HALTS = {("000612", "2025-03-03"): "CNINFO:1222688105",
         ("600301", "2026-09-14"): "CNINFO:1225564724",
         ("600301", "2026-09-15"): "CNINFO:1225564724",
         ("300561", "2025-04-23"): "SZSE:823be058-a353-44dc-80e1-b1896a9ccb64",
         ("002693", "2025-04-29"): "CNINFO:1223384524"}
HALTS.update({("601969", "2026-" + d): "CNINFO:1224954261/1224972609"
              for d in ("01-29", "01-30", "02-02", "02-03", "02-04", "02-05", "02-06")})

HALTS.update({("600863", "2025-02-" + d): "CNINFO:1222593821"
              for d in ("11", "12", "13", "14", "17", "18", "19", "20")})
HALTS.update({("002036", "2026-07-" + d): "SZSE:ac259ebb-da9b-4db5-97c0-0a390a2b9e41/1225440686"
              for d in ("23", "24", "27", "28", "29")})
HALTS.update({("000403", "2025-06-" + d): "CNINFO:1223825648" for d in ("06", "09")})
HALTS.update({("600803", "2025-03-" + d): "CNINFO:1222911070"
              for d in ("19", "20", "21", "24", "25", "26")})
HALTS.update({("300087", "2026-01-" + d): "CNINFO:1224926091" for d in ("06", "07", "08")})
HALTS.update({("300658", "2026-01-" + d): "CNINFO:1224938516"
              for d in ("05", "06", "07", "08", "09", "12", "13", "14", "15", "16")})


def fen(x):
    return int(round(x * 100))


def half(day):
    return int(day[5:7] > "06")


def limits(code, day, previous):
    if code.startswith("302") or (code == "002693" and "2025-04-30" <= day <= "2025-05-09"):
        band = Decimal(".20" if code.startswith("302") else ".05")
        return {key: float((Decimal(str(previous))*ratio).quantize(Decimal(".01"), rounding=ROUND_HALF_UP))
                for key, ratio in (("limit_up", 1+band), ("limit_down", 1-band))}
    return daily_limits(code, "", day, previous)


def window(frame, start, buy):
    # Five labels plus a one-bar guard either side. Only count the three inner volumes.
    values = frame[start-1:start+6]
    adverse = int(values[:, 1].max() if buy else values[:, 2].min())
    return adverse, int(values[2:5, 4].sum())


def weighted_close(frame, pos, buy):
    """Diagnostic with bar closes, not tick VWAP. Keep the same limit and liquidity guards."""
    block = frame[pos+5:pos+10]
    value = int(block[:, 3] @ block[:, 4])
    shares = int(block[:, 4].sum())
    return (value + (shares-1 if buy else 0)) // shares


def _reject(side, price, volume, qty, row, auction):
    reason = fill_reason(side, price/100, volume, qty, row)
    # Auction is a separate price-only experiment. Never assert volume or fill evidence.
    return None if auction and reason == "MISSING_VOLUME" else reason


def order(pick, sessions, market, rule, scenario):
    """One reserved seat. No other trade can fund it or change its exit."""
    bps, offset, touch = SCENARIOS[scenario]
    auction = rule in AUCTION
    medium = rule in METHODS
    horizon, maturity = (HOLD, 10) if medium else (7, 5)
    dislocated = rule in dislocation.METHODS
    weeks = rule in multiweek.METHODS
    if weeks:
        horizon, maturity = multiweek.HOLD, (10 if rule == "FORTNIGHT" else 20)
    notice_rule = rule in issuer_events.METHODS
    if notice_rule:
        horizon = issuer_events.HOLD
        maturity = 1 if rule in ("AMAM", "PMAM", "PMPM") else 5
    if dislocated:
        horizon, maturity = dislocation.HOLD, (3 if rule == "QUICK" else 7)
    morning, afternoon = (55 if weeks or medium or dislocated or notice_rule else 25)+offset, 220+offset
    absorption = rule in ("ABSORB", "BUDGET")
    obs = afternoon if absorption or rule in ("LATE", "JOINT", "CLOSE", "PMAM", "PMPM", "PRESS", "DUSK") else morning
    code, i = pick["code"], pick["index"]
    day = sessions[i]
    if not can_buy(code) or day != pick["date"] or not pick["signal_date"] < day or pick["published"] >= day:
        raise ValueError("not a dated tradable leader")
    account = dict(ACCOUNT, default_slippage_rate=bps / 10000)
    budget = 5000 if weeks or dislocated or notice_rule else 7500 if medium else 10000
    if rule in ("RISK", "JOINT", "OPEN_RISK", "SIZED", "CLOSE", "BUDGET", "SCALE", "PRESS", "FLEX", "DUSK"):
        budget = pick["risk"]
    log = dict(id=day + "/" + code, code=code, industry=pick["industry"], family=pick["family"],
               signal=pick["signal_date"], decision=day+" "+GRID[obs], expiry=sessions[i+horizon-1], budget=budget)

    if notice_rule:
        if not pick["disclosure"] < day:
            raise ValueError("notice not public before order")
        log.update(disclosure=pick["disclosure"], article=pick["article"])
    if auction:
        log.update(price_asof=pick["signal_date"]+" CLOSE", decision=day+" 0915")

    def finish(reason, **kwargs):
        return dict(log, status=reason, **kwargs)

    if "confirmed_pair" in pick:
        prior, current = pick["confirmed_pair"]
        log.update(eps_pair=[prior, current], fiscal_period=pick["revision"]["period"])
        if prior < .10 or current < prior*1.1 - 1e-10:
            return finish("INSUFFICIENT_REVISION")
    row = market.get((code, day))
    if not row or row.get("unavailable"):
        return finish("MISSING", date=day)
    if row.get("notice"):
        return finish("HALT", notice=row["notice"])
    if row["excluded"]:
        return finish("RESTRICTED")
    # Implementation notice must already be public. No hindsight screen for later actions.
    upcoming = []
    for session in sessions[i:i+horizon]:
        notice = market.get((code, session), {}).get("distribution")
        if notice:
            upcoming.append((session, notice))
        if notice and notice < day:
            return finish("ANNOUNCED_ACTION", public_date=notice, ex_date=session)
    if abs(row["pre_close"] - pick["reference"]) > .005:
        return finish("EX_DATE")
    frame = row.get("frame")
    if not auction and frame is None:
        return finish("MISSING", date=day)
    pos = obs - row.get("offset", 0)
    ref = fen(pick["reference"])
    if not auction and GRID[obs] in row.get("excluded_decisions", ()):
        return finish("MISSING", date=day, detail="UNVERIFIED_OBSERVATION")
    if not auction and frame[pos, 4] <= 0:
        return finish("NO_PRINT")
    last = ref if auction else int(frame[pos, 3])
    log.update(observed=last)
    lower, upper = (95, 98) if rule == "PRESS" else (97, 101 if dislocated else 103)
    if not lower*ref <= 100*last <= upper*ref:
        return finish("PRICE_FILTER")
    if absorption:
        at = morning-row.get("offset", 0)
        if GRID[morning] in row.get("excluded_decisions", ()):
            return finish("MISSING", date=day, detail="UNVERIFIED_OBSERVATION")
        if frame[at, 4] <= 0:
            return finish("NO_PRINT")
        high, low = int(frame[:pos+1, 1].max()), int(frame[:pos+1, 2].min())
        am, opening = int(frame[at, 3]), int(frame[0, 0])
        log.update(am=am, opening=opening, high=high, low=low)
        if last < max(am, opening) or 2*last < high+low:
            return finish("NO_ABSORPTION")
    cap = last*101//100
    qty = entry_quantity(code, day, cap/100, budget, account)
    if not qty:
        return finish("NO_LOT")
    if not auction and GRID[obs] in row.get("excluded_windows", ()):
        return finish("MISSING", date=day, detail="UNVERIFIED_WINDOW")
    buy, volume = (fen(row["open"]), None) if auction else window(frame, pos+5, True)
    log.update(qty=qty, cap=cap, buy_volume=volume, buy_high=buy, buy_window="OPEN" if auction else GRID[obs+4])
    if auction and buy >= cap:
        return finish("ABOVE_CAP")
    reason = _reject("BUY", buy, volume, qty, row, auction)
    if reason:
        return finish("MISSING" if reason in ("INVALID_PRICE","MISSING_LIMITS") else reason, detail=reason)
    if buy > cap:
        log["straddled"] = int(frame[pos+4:pos+11, 2].min()) <= cap
        if not touch or not log["straddled"]:
            return finish("ABOVE_CAP")
        buy = cap
    if scenario == "WEIGHTED":
        buy = weighted_close(frame, pos, True)
    fee = fen(_execution_fee(buy*qty/100, account=account, sell=False))
    debit = buy*qty + fee
    if debit > budget*100:
        return finish("OVER_BUDGET")
    log.update(entry=day+" "+("OPEN" if auction else GRID[obs+10]), buy=buy, fee_in=fee, debit=debit, blocked=[])
    peak = buy if auction else int(frame[pos+11:,3].max())
    mark = row["close"]
    pending = None
    marked_on = day
    for age in range(1, horizon):
        date = sessions[i+age]
        row = market.get((code, date))
        if not row or row.get("unavailable") or row.get("distribution"):
            return finish("MISSING", date=date)
        if row.get("notice"):
            if age == maturity and pending is None:
                pending = "TIME"
                due = morning if rule in ("AMAM", "PMAM") else afternoon
                log.update(exit_decision=marked_on+" CLOSE" if auction else date+" "+GRID[due],
                           trigger=None, reason=pending)
            log["blocked"].append([date, "SUSPENDED", row["notice"]])
            continue
        if (abs(row["pre_close"]-mark) > .005 or
                (not auction and row.get("frame") is None) or not row.get("exit_verified")):
            return finish("MISSING", date=date)
        frame = row.get("frame")
        for check in ((None,) if auction else (morning, afternoon)):
            if not auction:
                at = check - row.get("offset", 0)
                peak = max(peak, int(frame[:at+1,3].max()))
            if pending is None:
                if not auction and GRID[check] in row.get("excluded_decisions", ()):
                    return finish("MISSING", date=date, detail="UNVERIFIED_OBSERVATION")
                price = fen(mark) if auction else int(frame[at,3])
                if (weeks or medium or dislocated or notice_rule) and any(public < date < ex for ex, public in upcoming):
                    pending = "ACTION"
                elif price*100 <= (94 if weeks or medium else 96)*buy:
                    pending = "STOP"
                elif rule == "FLOOR" and price < fen(pick["floor"]):
                    pending = "STRUCTURE"
                elif rule in ("TRAIL", "JOINT", "RUN", "SIZED", "CLOSE", "FOLLOW", "FLEX", "DUSK"):
                    threshold, distance = (112, 5) if weeks or medium else (107, 3)
                    if peak*100 >= threshold*buy and (peak-price)*100 >= distance*buy:
                        pending = "TRAIL"
                elif rule == "CEILING" and price*100 >= 110*buy:
                    pending = "TARGET"
                elif (rule in ("HARVEST", "ABSORB", "BUDGET") or
                      not (weeks or medium or dislocated)) and price*100 >= 107*buy:
                    pending = "TARGET"
                if pending is None and age >= maturity and (auction or check == afternoon or rule in ("AMAM", "PMAM")):
                    pending = "TIME"
                if pending is None:
                    continue
                log.update(exit_decision=marked_on+" CLOSE" if auction else date+" "+GRID[check], trigger=price, reason=pending)
            if not auction and GRID[check] in row.get("excluded_windows", ()):
                return finish("MISSING", date=date, detail="UNVERIFIED_WINDOW")
            sell, volume = (fen(row["open"]), None) if auction else window(frame, at+5, False)
            start = "OPEN" if auction else GRID[check+4]
            reason = _reject("SELL", sell, volume, qty, row, auction)
            if reason:
                if reason in ("INVALID_PRICE", "MISSING_LIMITS"):
                    return finish("MISSING", date=date, detail=reason)
                log["blocked"].append([date, start, reason])
                continue
            if scenario == "WEIGHTED":
                sell = weighted_close(frame, at, False)
            fee_out = fen(_execution_fee(sell*qty/100, account=account, sell=True))
            return finish("FILLED", exit=date+" "+("OPEN" if auction else GRID[check+10]), sell=sell, fee_out=fee_out,
                          sell_window=start, sell_volume=volume, net=qty*sell-fee_out-debit)
        mark = row["close"]
        marked_on = date
        if not auction:
            peak = max(peak, int(frame[:,3].max()))
    return finish("UNSOLD")


CAPITAL = 5_000_000


def book(log, days, market, auction):
    """Minute NAV bounds. Settlement adds a final discrete closing observation each day."""
    if any(t["status"] in {"MISSING", "UNSOLD"} for t in log):
        return None
    size = 2 if auction else len(GRID)+1
    moves, highs, lows = np.zeros((3, len(days)*size), dtype=np.int64)
    index = {d: n for n, d in enumerate(days)}
    pnl = 0
    for t in log:
        if t["status"] != "FILLED":
            continue
        code, qty = t["code"], t["qty"]
        a, b = index[t["entry"][:10]], index[t["exit"][:10]]
        first = size*a + (0 if auction else GRID.index(t["buy_window"]))
        last = size*b + (0 if auction else GRID.index(t["exit"][-4:]))
        credit = qty*t["sell"] - t["fee_out"]
        if b <= a or t["debit"] > t["budget"]*100 or credit-t["debit"] != t["net"]:
            raise ValueError("settlement mismatch")
        pnl += t["net"]
        moves[first] -= t["debit"]
        moves[last+1] += credit
        mark = None
        for n in range(a, b+1):
            row = market[code, days[n]]
            l = max(first, size*n)
            r = min(last+1, size*(n+1))
            if row.get("notice"):
                hi = lo = mark
            elif auction:
                hi = lo = t["sell"]
                mark = fen(row["close"])
                if n < b:
                    hi, lo = fen(row["high"]), fen(row["low"])
                    r -= 1
                    highs[r] += mark*qty
                    lows[r] += mark*qty
            else:
                f = row.get("bounds", row["frame"])
                part = f[l-size*n:min(len(f), r-size*n)]
                hi, lo = part[:, 1], part[:, 2]
                mark = int(f[-1, 3])
                if n < b:
                    r -= 1
                    highs[r] += mark*qty
                    lows[r] += mark*qty
            if n == a:
                # The allocation can be unspent during any part of the fill window.
                k = 1 if auction else 7
                hi = np.broadcast_to(hi, (r-l,)).copy()*qty
                lo = np.broadcast_to(lo, (r-l,)).copy()*qty
                hi[:k] = np.maximum(hi[:k], t["debit"])
                lo[:k] = np.minimum(lo[:k], t["debit"])
                highs[l:r] += hi
                lows[l:r] += lo
            else:
                highs[l:r] += hi*qty
                lows[l:r] += lo*qty
                if n == b:
                    k = 1 if auction else 7
                    highs[r-k:r] += np.maximum(credit - np.atleast_1d(hi)[-k:]*qty, 0)
                    lows[r-k:r] += np.minimum(credit - np.atleast_1d(lo)[-k:]*qty, 0)
    cash = moves.cumsum()
    if int(cash[-1]) != pnl or highs[-1] or lows[-1] or np.any(highs < lows):
        raise ValueError("ledger did not reconcile")
    return cash, cash+highs, cash+lows


def risk(books):
    if any(x is None for x in books):
        return None
    peak, capital, floor, dd = CAPITAL, CAPITAL, CAPITAL, 0.
    for cash, high, low in books:
        floor = min(floor, capital + int(cash.min()))
        peaks = np.maximum.accumulate(np.maximum(peak, capital+high))
        dd = max(dd, float(((peaks-capital-low)/peaks).max()))
        peak, capital = int(peaks[-1]), capital+int(cash[-1])
    return dict(pnl=capital-CAPITAL, end=capital, peak=peak, min_cash=floor, dd_pct=dd*100,
                passed=bool(floor >= 0 and dd <= .10))


def evaluate(picks, sessions, market, rule, scenario, year):
    """Regenerate each dropped-trade experiment from locked decisions, including refusals."""
    days = [d for d in sessions if d.startswith(year)]
    auction = rule in AUCTION

    def replay(omit):
        return [order(p, sessions, market, rule, scenario) for p in picks
                if p["date"]+"/"+p["code"] not in omit]

    original = replay(set())
    removals, halves, books = [], [], {}
    for h in (0, 1):
        segment = [t for t in original if half(t["id"]) == h]
        filled = [t for t in segment if t["status"] == "FILLED"]
        top = sorted((t for t in filled if t["net"] > 0), key=lambda t: (-t["net"], t["id"]))[:3]
        removals.append({t["id"] for t in top})
        verified = risk([book(segment, [d for d in days if half(d) == h], market, auction)])
        gain = sum(t["net"] for t in top)
        static = verified["pnl"] - gain if verified and len(top) == 3 else None
        halves.append(dict(count=len(filled), wins=sum(t["net"] > 0 for t in filled),
                           rejected=dict(Counter(t["status"] for t in segment if t["status"] != "FILLED")),
                           original=verified, removed=sorted(removals[h]), removed_gain=gain, static=static))
    books["raw"] = book(original, days, market, auction)
    regenerated_hashes = {}
    for label, omit in zip(("H1", "H2", "both"), (*removals, removals[0] | removals[1])):
        regenerated = replay(omit)
        if regenerated != [t for t in original if t["id"] not in omit]:
            raise ValueError("replacement or changed order")
        regenerated_hashes[label] = hashlib.sha256(
            json.dumps(regenerated, sort_keys=True, allow_nan=False).encode()).hexdigest()
        books[label] = book(regenerated, days, market, auction)
        if label != "both":
            h = int(label == "H2")
            target = [t for t in regenerated if half(t["id"]) == h]
            check = risk([book(target, [d for d in days if half(d) == h], market, auction)])
            record = halves[h]
            record["rerun"] = check if record["static"] is not None else None
            if record["rerun"] and check["pnl"] != record["static"]:
                raise ValueError("changed economics after deletion")
    risks = {label: risk([b]) for label, b in books.items()}
    passed = (all(r and r["passed"] for r in risks.values()) and
              all(h["rerun"] and h["rerun"]["pnl"] > 0 and h["rerun"]["passed"] and
                  h["original"]["passed"] for h in halves))
    return dict(halves=halves, annual=risks, passed=passed, orders=original,
                rerun_hashes=regenerated_hashes), books
