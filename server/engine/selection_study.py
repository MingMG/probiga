"""Frozen research hypotheses. No account access or promotion."""
from __future__ import annotations

import numpy as np

from server.common.research_execution_math import can_buy

_TREND = dict(stop=.07, take=None, arm=.08, trail=.06, floor=.02, days=20, gap=.03)
_TIME = dict(stop=.04, take=.05, days=5, weight=.25, risk=.01, gap=.02)
_TRAIL = dict(_TIME, take=None, arm=.03, trail=.025)
_TILT = dict(_TIME, breadth_size=True)
_SWING = dict(stop=.05, take=.09, days=8, weight=.25, risk=.01, risk_buffer=.01, gap=.02)
IDEAS = {
    "G_TREND": dict(**_TREND, weight=.95),
    "JOINT": dict(**_TREND, weight=.35, risk=.01),
    "C_PULLBACK": dict(stop=.05, take=None, arm=.08, trail=.04, days=12, weight=.35, risk=.01, gap=.02),
    "C_REPAIR": dict(stop=.04, take=None, arm=.07, trail=.03, days=8, weight=.35, risk=.01, gap=.02),
    "G_REVERT": dict(stop=.055, take=.09, days=4, weight=.35, risk=.01, gap=.02,
                     atr_exit=True, risk_buffer=.01),
    "C_RESILIENT": dict(stop=.04, take=.08, days=6, weight=.25, risk=.01, gap=.02),
    "C_TIGHT": dict(stop=.04, take=.07, days=7, weight=.25, risk=.01, gap=.02),
    "C_FLUSH": dict(stop=.05, take=.07, days=4, weight=.20, risk=.01, gap=.02),
    "C_TIME": _TIME,
    "MIX_RISK": dict(stop=.05, take=.07, days=5, weight=.15, risk=.0075, gap=.02),
    "CT_ATR": dict(_TIME),
    "CT_GREEN": dict(_TIME),
    "CT_TAKE": dict(_TIME, take=.08),
    "CT_HOLD": dict(_TIME, days=8),
    "CT_SIZE": dict(_TIME, risk_buffer=.01),
    "CT_GUARD": dict(_TIME, take=.08, days=8, risk_buffer=.01),
    "CT_PLUS": dict(_TIME, take=.08, days=8, risk_buffer=.01),
    "CG_SMOOTH": dict(_TIME),
    "SM_RANGE": dict(_TIME),
    "SM_DD": dict(_TIME),
    "SM_FLOOR": dict(_TIME),
    "SM_MARKET": dict(_TIME),
    "CG_RECLAIM": dict(_TIME),
    "CG_TURN": dict(_TIME),
    "CG_FAST": dict(_TIME, days=3),
    "CG_STOP": dict(_TIME, stop=.03),
    "CG_TRAIL": _TRAIL,
    "G_BOX": dict(stop=.03, take=.09, days=8, weight=.20, risk=.01, gap=.03, min_gap=-.01),
    "C_STEADY": dict(_SWING),
    "C_SHAKE": dict(_SWING),
    "C_DIP60": dict(_SWING),
}
# These decisions need the entry session. Never label a daily proxy as the same test.
_MORNING = {
    "CT_UP": dict(_TIME), "CT_CONFIRM": dict(_TIME, confirm_open=True),
    "CG_GAP": dict(_TIME, gap=.005),
    "CG_LOW": dict(_TIME, below_close=True),
    "CG_BRAKE": dict(_TIME, loss_brake=True),
    "CG_COLD": dict(_TIME, cold_max=1/3),
    "CG_EDGE": dict(_TIME, cold_max=1/3, hot_min=2/3),
    "CG_EXTREME": dict(_TIME, cold_max=.25, hot_min=.75),
    "CG_TILT": _TILT,
    "CG_EDGE_LOW": dict(_TIME, cold_max=1/3, hot_min=2/3, below_close=True),
    "CG_EDGE_GAP": dict(_TIME, cold_max=1/3, hot_min=2/3, gap=.005),
    "CG_GEM": dict(_TRAIL, gap=.005, loss_brake=True),
    "GW_FIX15": dict(_TIME, weight=.15),
    "GW_FIX20": dict(_TIME, weight=.20),
    "GW_MILD": dict(_TILT, middle_weight=.15),
    "GW_BODY": dict(_TILT, hold_midpoint=True),
    "GW_REL": dict(_TILT, lag=.005),
    "GW_REL40": dict(_TILT, lag=.004),
    "GW_REL60": dict(_TILT, lag=.006),
    "GW_REL20": dict(_TIME, lag=.005, weight=.20),
    "GW_HIGH": dict(_TILT),
    "GW_MA": dict(_TILT),
    "GW_VOL": dict(_TILT),
    "GW_RANK": dict(_TILT),
    "GW_WICK": dict(_TILT),
    "GW_GAIN": dict(_TILT),
    "GW_CONFIRM": dict(_TILT, confirm_open=True),
    "GW_CLOSE": dict(_TILT, weak_close=True),
    "GW_VWAP": dict(_TILT, weak_vwap=True),
    "GW_TAKE": dict(_TILT, take=.08),
    "GW_BALANCE": dict(_TIME, weight=.20),
    "GW_SELECT": dict(_TILT, lag=.005, middle_weight=.15),
    "PB_FIRST": dict(_TILT, leaders=1),
    "PB_GAP": dict(_TILT, gap=.01, min_gap=-.01),
    "PB_LIQ": dict(_TILT),
    "PB_STABLE": dict(_TILT),
    "PB_TREND": dict(_TILT),
    "PB_SPACE": dict(_TILT, cooldown=5),
    "PB_COST": dict(_TILT, cost_check=True),
    "PB_LOCK": dict(_TILT, lock_arm=.03, lock_floor=.015),
    "PB_TIME": dict(_TILT, days=3),
    "PB_CAP": dict(_TILT, weight=.20),
    "PB_HALF": dict(_TILT, weight=.125),
    "PB_BRAKE": dict(_TILT, loss_brake=True),
    "SM_FIRST": dict(_TIME, leaders=1),
    "SM_LOW": dict(_TIME, below_close=True),
    "SM_CONFIRM": dict(_TIME, confirm_open=True),
    "SM_SPACE": dict(_TIME, cooldown=5),
    "SM_UNCAP": dict(_TIME, take=None),
    "SM_LONG": dict(_TIME, days=10),
    "SM_WEAK": dict(_TIME, weak_close=True),
    "SM_TRAIL": dict(_TRAIL),
    "SM_15": dict(_TIME, weight=.15),
    "SM_TILT": dict(_TILT),
    "SM_BRAKE": dict(_TIME, loss_brake=True),
}

_COHORTS = ("NC_COIL", "NC_WASH", "NC_RS", "NC_BREAK")
_BATCH = dict(stop=.04, take=.07, days=5, weight=.20, risk=.0075, risk_buffer=.01,
              gap=.02, cooldown=5, leaders=1)
for _family in _COHORTS:
    IDEAS[_family] = _BATCH
    _pair = dict(_BATCH, leaders=2)
    _MORNING[_family + "_PAIR"] = _pair
    _MORNING[_family + "_HALF"] = dict(_pair, weight=.10)
    _MORNING[_family + "_TRAIL"] = dict(_pair, take=None, arm=.04, trail=.025)
    _MORNING[_family + "_GAP"] = dict(_pair, min_gap=.005, gap=.025)

_FIXED_FAMILIES = ("FB_STEADY", "FB_ASYM", "FB_PULL", "FB_DIFF")
_FIXED_BASE = dict(stop=.04, take=.10, days=8, weight=.20, fixed_budget=10000.,
                   gap=.02, min_gap=-.02, cooldown=9, lock_candidate=True, leaders=1)
for _family in _FIXED_FAMILIES:
    IDEAS[_family] = _FIXED_BASE
    IDEAS[_family + "_WIDE"] = dict(_FIXED_BASE, stop=.06, take=.14, days=12)
    IDEAS[_family + "_TRAIL"] = dict(_FIXED_BASE, stop=.05, take=None, arm=.07, trail=.025, days=12)
    _MORNING[_family + "_CONF"] = dict(_FIXED_BASE, confirm_open=True)
    _MORNING[_family + "_SMALL"] = dict(_FIXED_BASE, weight=.13, fixed_budget=6500.)
    _MORNING[_family + "_FAST"] = dict(_FIXED_BASE, take=.07, days=4)
    _MORNING[_family + "_FLOAT"] = {k: v for k, v in _FIXED_BASE.items() if k != "fixed_budget"}

_FIXED = ("FB_DRIFT", "FB_FLOW", "FB_RETEST", "FB_ROTATE")
for _family in _FIXED:
    _float = dict(weight=.20, single_slot=True, lock_candidate=True, stop=.04, take=.10, days=8, gap=.02, cooldown=9, leaders=1)
    _base = IDEAS[_family] = dict(_float, fixed_budget=10000.)
    _MORNING[_family + "_FAST"] = dict(_base, days=4, cooldown=4)
    _MORNING[_family + "_SHORT"] = dict(_base, days=4)
    _MORNING[_family + "_SMALL"] = dict(_base, fixed_budget=6500., weight=.13)
    _MORNING[_family + "_TRAIL"] = dict(_base, take=None, arm=.07, trail=.025)
    _MORNING[_family + "_CONFIRM"] = dict(_base, confirm_open=True)
    _MORNING[_family + "_FLOAT"] = _float

CONFIRM_OPEN = frozenset(k for k,v in _MORNING.items() if v.get("confirm_open"))
SINGLE_SLOT = {k:v.get("fixed_budget") for k,v in {**IDEAS, **_MORNING}.items() if v.get("single_slot")}


def _rotation(close, i, industries, members, ma20):
    """Compare both breadth readings on the same observable industry cohort."""
    result = np.full(len(members), np.nan)
    _, group, count = np.unique(industries[members], return_inverse=True, return_counts=True)
    now = close[i, members] >= ma20[members]
    then = close[i-5, members] >= close[i-24:i-4, members].mean(axis=0)
    breadth = np.bincount(group, weights=now) / count
    gain = breadth - np.bincount(group, weights=then) / count
    result[members] = np.where((count >= 15) & (breadth >= .60), gain, np.nan)[group]
    return result


def _industries(daily, stocks, entry, opening_filter):
    # A full publication replaces all older membership, including deletions.
    # Never compare classifications from different taxonomies in a book.
    if daily.industry_publications:
        for published, members in reversed(daily.industry_publications):
            if published < entry:
                return np.array([members.get(c, "") for c in stocks], object), published
    elif opening_filter and entry in daily.open_industries:
        return daily.open_industries[entry], None
    return np.full(len(stocks), "", object), None


def _cohort(mask, score, industries, returns):
    """Fix the pair before any opening filter, fill, position or omission is known."""
    indices = np.flatnonzero(mask & np.isfinite(score) & (industries != ""))
    if not len(indices):
        return ()
    ranked = indices[np.argsort(-score[indices], kind="stable")]
    first = ranked[0]
    others = ranked[industries[ranked] != industries[first]]
    if len(others):
        x = returns[:, first] - returns[:, first].mean()
        y = returns[:, others]
        y = y - y.mean(axis=0)
        denom = np.sqrt((x*x).sum() * (y*y).sum(axis=0))
        eligible = (denom > 0) & ((x[:, None]*y).sum(axis=0) <= .6 * denom)
        if eligible.any():
            return first, others[eligible][0]
    return (first,)


def policies():
    from server.engine.paper_research import PAPER_POLICIES
    from server.engine.registry_research import REGISTRY_POLICIES
    merged = {**IDEAS, **_MORNING, **PAPER_POLICIES, **REGISTRY_POLICIES}
    if len(merged) != len(IDEAS) + len(_MORNING) + len(PAPER_POLICIES) + len(REGISTRY_POLICIES):
        raise ValueError("duplicate research strategy")
    for rule in merged.values():
        if not (0 < rule["weight"] <= 1 and 0 < rule["stop"] < 1 and 0 < rule["days"] <= 60):
            raise ValueError("invalid execution policy")
        if "fixed_budget" in rule and (
                not (0 < rule["fixed_budget"] <= 50000)
                or any(rule.get(k) for k in ("loss_brake", "risk", "breadth_size"))):
            raise ValueError("invalid fixed budget policy")
    return merged


def entry_policy(policy, pick):
    if policy.get("breadth_size"):
        ratio = pick["open_breadth"]
        if not 0 <= ratio <= 1:
            raise ValueError("invalid auction breadth")
        if 1/3 < ratio < 2/3:
            return dict(policy, weight=policy.get("middle_weight", policy["weight"]/3))
    if not policy.get("atr_exit"):
        return policy
    atr = pick["atr_fraction"]
    if not .025 <= atr <= .065:
        raise ValueError("invalid signal ATR")
    return dict(policy, stop=max(.035, min(.055, 1.2*atr)), take=max(.055, min(.09, 1.8*atr)))


def budget_fraction(policy, equity, peak):
    size = policy["weight"]
    if policy.get("risk"):
        if equity <= .90 * peak:
            return 0.
        size = min(size, policy["risk"] / (policy["stop"] + policy.get("risk_buffer", 0)))
        if equity <= .95 * peak:
            size *= .5
    return size


def minute_selections(daily, days, start, last_signal, auctions):
    """Reserve every strategy's exit sessions, including the T+1 sale restriction."""
    picks, coverage = choose(daily, days, start, last_signal, opening_filter=True, auctions=auctions)
    # Entry at index n, time exit at n + days. A blocked exit remains open.
    last_entry = {name: days[-1-rule["days"]] for name, rule in {**IDEAS, **_MORNING}.items()}
    for row in coverage:
        for name, cutoff in last_entry.items():
            if row["date"] > cutoff:
                del row[name]
                row.get("fb_candidates", {}).pop(name, None)
    return [p for p in picks if p["date"] <= last_entry[p["weapon"]]], coverage


def choose(daily, days, start, last_signal, *, opening_filter, auctions=None):
    """For daily diagnostics use no entry-session observations for ranking, size or limits."""
    data = daily.data
    stocks = list(daily.codes)
    permitted = np.array([can_buy(c) for c in stocks])
    op, c, h, l, pre, amount, valid = (data[k] for k in
        ("open","close","high","low","pre_close","amount","regular_history"))
    adv = ((c > pre) & valid).sum(axis=1)
    moves = ((c != pre) & valid).sum(axis=1)
    breadth = np.divide(adv, moves, out=np.full(len(days), np.nan), where=moves > 0)
    tr = np.maximum(h-l, np.maximum(abs(h-pre), abs(l-pre)))
    picks, counts = [], []
    next_signal = {}
    rules = {**IDEAS, **_MORNING} if opening_filter else IDEAS
    for i in range(59, len(days)-1):
        day, entry = days[i], days[i+1]
        if entry < start or day > last_signal:
            continue
        eligible = data["price_history"][i-59:i+1].all(axis=0) & valid[i] & permitted
        # Do not rank a stock on an unadjusted discontinuity.
        eligible &= (abs(c[i-59:i] - pre[i-58:i+1]) <= .005).all(axis=0)
        row = dict(date=entry, signal_date=day)
        industries, published = _industries(daily, stocks, entry, opening_filter)
        known = ~np.isin(industries, ("", "其他", "未知"))
        row["selection_classified"] = int((eligible & known).sum())
        row["selection_pool"] = int(eligible.sum())
        opening = data.get("auction_open", op)[i+1] if opening_filter else None
        ratio = auctions[entry]["red_open"] if opening_filter and auctions is not None else None
        with np.errstate(divide="ignore", invalid="ignore"):
            price = c[i]
            ma20, ma60 = c[i-19:i+1].mean(axis=0), c[i-59:i+1].mean(axis=0)
            amt = amount[i-19:i+1].mean(axis=0)
            volatility = tr[i-19:i+1].mean(axis=0) / price
            pct, yesterday = price / pre[i] - 1, c[i-1] / pre[i-1] - 1
            mom, multiple = price / c[i-20] - 1, amount[i] / amt
            base = eligible & (price >= 3) & (amt >= 1e8) & (volatility > 0)
            wide = breadth[i-4:i+1].mean() >= .45
            trend = (base & wide & (breadth[i] >= .35) & (price > ma20) & (ma20 > ma60)
                     & (volatility <= .045) & (price >= .99 * c[i-19:i].max(axis=0))
                     & (pct >= .01-1e-10) & (pct <= .05+1e-10) & (multiple >= 1.2) & (multiple <= 3))
            dip = (base & wide & (ma20 > ma60) & (price >= .99*ma20) & (price <= 1.02*ma20)
                   & (mom >= .05) & (mom <= .25) & (price < c[i-3]) & (multiple <= .85)
                   & (price >= (h[i]+l[i])*.5))
            turn = (base & (breadth[i-1] <= .30) & (breadth[i] >= .60) & (price > ma20)
                    & (mom > 0) & (pct >= 0) & (pct <= .04+1e-10) & (yesterday > -.03))
            prior_amt = amount[i-20:i].mean(axis=0)
            vr = amount[i] / prior_amt
            span = h[i]-l[i]
            wick = (np.minimum(op[i], price)-l[i])/span
            revert = (eligible & (breadth[i] >= .30) & (breadth[i-4:i+1].mean() >= .38)
                      & (prior_amt >= 2e8) & (price >= 5) & (price <= 25) & (span > 0)
                      & (pct > -.095+1e-10) & (pct <= -.045+1e-10) & (vr >= 1.8)
                      & (price <= .95*ma20) & (price-l[i] <= .35*span) & (price >= .88*ma60)
                      & (volatility >= .025) & (volatility <= .065))
            rising = base & (price > ma20) & (ma20 > ma60)
            resilient = (rising & (breadth[i] <= .35) & (pct >= 0) & (pct <= .03+1e-10)
                         & (price >= .985*h[i]))
            top, bottom = h[i-4:i+1].max(axis=0), l[i-4:i+1].min(axis=0)
            width = top/bottom-1
            tight = rising & (width <= .06) & (price >= top-.25*(top-bottom)) & (multiple <= 1)
            flush = (base & (l[i] <= .97*pre[i]) & (wick >= .45) & (multiple >= 1.5)
                     & (price > ma60) & (abs(pct) < .07-1e-10))
            upper, lower = h[i-19:i+1].max(axis=0), l[i-19:i+1].min(axis=0)
            box = (base & (breadth[i-4:i+1].mean() >= .50) & (upper <= 1.18*lower)
                   & (price >= .98*upper) & (multiple >= 1.5) & (span > 0)
                   & (price >= h[i]-span/3))
            ma10 = c[i-9:i+1].mean(axis=0)
            mom60 = price / c[i-59] - 1
            steady = (rising & wide & (volatility <= .035) & (mom >= .03)
                      & (ma10 > ma20) & (l[i] <= ma10) & (price >= ma10)
                      & (price <= 1.02*ma10) & (multiple <= 1))
            shake = (base & (ma20 > ma60) & (price > ma60) & (l[i] < ma20)
                     & (price >= ma20) & (wick >= .5) & (multiple >= 1) & (pct > 0))
            dip60 = (rising & wide & (mom60 >= .15) & (ma10 > ma20) & (price < c[i-3])
                     & (abs(price/ma10-1) <= .015) & (multiple <= .85) & (price >= op[i]))
            green = dip & (pct > 0) & (price > op[i])
            median_gap = None
            if opening_filter:
                # Use only known opening prices on a continuous reference basis.
                base_pool = permitted & valid[i] & ~data["excluded"][i+1] & (abs(pre[i+1]-price) <= .005)
                pool = base_pool & (opening > 0)
                if 2 * pool.sum() > base_pool.sum():
                    median_gap = np.median(opening[pool] / price[pool] - 1)
            improving = breadth[i-4:i+1].mean() > breadth[i-9:i-4].mean()
            reclaim = (rising & wide & (yesterday < 0) & (c[i-1] < op[i-1])
                       & (price > op[i]) & (price >= (op[i-1]+c[i-1])/2)
                       & (l[i] <= ma20) & (multiple <= 1) & (span > 0))
            path = np.abs(np.diff(c[i-20:i+1], axis=0)).sum(axis=0)
            smooth = (price-c[i-20])/path
            history = c[i-19:i+1]
            drawdown = (1-history/np.maximum.accumulate(history, axis=0)).max(axis=0)
            # The comparison universe is frozen at the signal close, before auction filtering.
            majority = 2*np.count_nonzero(eligible & (price > ma20)) > np.count_nonzero(eligible)
            ranks = {"G_TREND": (trend, (price/c[i-59]-1)/volatility),
                     "C_PULLBACK": (dip, mom/volatility),
                     "C_REPAIR": (turn, (mom + yesterday)/volatility),
                     "G_REVERT": (revert, (ma20/price-1)/volatility*np.log1p(np.minimum(vr, 6))),
                     "C_RESILIENT": (resilient, mom/volatility),
                     "C_TIGHT": (tight, -width),
                     "C_FLUSH": (flush, wick),
                     "CT_ATR": (dip & (volatility < _TIME["stop"]), mom/volatility),
                     "CT_GREEN": (green, mom/volatility),
                     "PB_LIQ": (green, prior_amt),
                     "PB_STABLE": (green, -volatility),
                     "PB_TREND": (green & (ma10 > ma20), mom/volatility),
                     "GW_HIGH": (green & (3*(price-l[i]) >= 2*span-1e-8), mom/volatility),
                     "GW_MA": (green & (price >= ma20-1e-8), mom/volatility),
                     "GW_VOL": (green & (amount[i] >= .5*amount[i-5:i].mean(axis=0)), mom/volatility),
                     "GW_RANK": (green, mom/volatility * (price-l[i])/span),
                     "GW_WICK": (green & (h[i]-price <= price-op[i]+1e-8), mom/volatility),
                     "GW_GAIN": (green & (pct > .005+1e-10), mom/volatility),
                     "CG_TURN": (green & improving & (price > c[i-4:i+1].mean(axis=0)), mom/volatility),
                     "CG_RECLAIM": (reclaim, wick),
                     "CG_SMOOTH": (green, smooth),
                     "SM_RANGE": (green, (price-c[i-20])/tr[i-19:i+1].sum(axis=0)),
                     "SM_DD": (green, -drawdown),
                     "SM_FLOOR": (green & (l[i] >= l[i-1]), smooth),
                     "SM_MARKET": (green & majority, smooth),
                     "G_BOX": (box, mom/volatility),
                     "C_STEADY": (steady, mom/volatility),
                     "C_SHAKE": (shake, wick),
                     "C_DIP60": (dip60, mom60/volatility)}
            # All four independent rankings use data through the signal close only.
            liquid = base & known & (price <= 40) & (amt >= 2e8) & (span > 0)
            returns = c[i-19:i+1] / c[i-20:i] - 1
            slow = returns[:-5].std(axis=0)
            fast = returns[-5:].std(axis=0)
            volumes = amount[i-4:i+1]
            location = (price-lower) / (upper-lower)
            coil = (liquid & (slow > 0) & (fast < .7*slow) & (location >= .2) & (location <= .5)
                    & (volumes.std(axis=0) <= .3*volumes.mean(axis=0)) & (price >= op[i]))
            wash = (liquid & (c[i-1] <= .95*c[i-4]) & (l[i] < l[i-1]) & (pct > 0)
                    & (price-l[i] >= .65*span) & (multiple >= 1.2))
            relative = (liquid & (breadth[i] < .35) & (pct >= .01) & (pct < .06)
                        & (price >= h[i]-.2*span) & (amount[i] >= amt))
            ceiling = h[i-20:i].max(axis=0)
            breakout = (liquid & (op[i] > ceiling) & (l[i] >= .99*ceiling) & (price > op[i])
                        & (pct < .08) & (multiple >= 1.5))
            cohorts = {
                "NC_COIL": (coil, 1-fast/slow),
                "NC_WASH": (wash, (price-l[i])/span * np.minimum(multiple, 3)),
                "NC_RS": (relative, pct/volatility),
                "NC_BREAK": (breakout, (price/ceiling-1)/volatility),
            }
            pairs = {k: _cohort(mask, score, industries, returns) for k,(mask,score) in cohorts.items()}
            # Low-frequency fixed-budget families: signal-close data and prior CAPCO industry only.
            fb_base = base & known & (price <= 35) & (amt >= 2e8) & (span > 0)
            fb_steady = (fb_base & (price > ma60) & (ma20 > ma60) & (price >= ma20)
                         & (mom >= .02) & (mom <= .14) & (volatility <= .032) & (drawdown <= .07)
                         & (pct >= 0) & (pct <= .04+1e-10) & (price >= op[i]))
            w_c, w_pre, w_amt = c[i-9:i+1], pre[i-9:i+1], amount[i-9:i+1]
            up_m, dn_m = w_c > w_pre, w_c < w_pre
            up_cnt, dn_cnt = up_m.sum(axis=0), dn_m.sum(axis=0)
            asym_ratio = (np.where(up_m, w_amt, 0.).sum(axis=0) / up_cnt) / (
                np.where(dn_m, w_amt, 0.).sum(axis=0) / dn_cnt)
            fb_asym = (fb_base & (up_cnt >= 3) & (dn_cnt >= 3) & (asym_ratio >= 1.35)
                       & (price > ma60) & (mom >= 0) & (mom <= .18)
                       & (pct >= -.01-1e-10) & (pct <= .05+1e-10) & (multiple <= 2.2))
            prior20_hi = h[i-25:i-5].max(axis=0)
            week_hi = h[i-5:i].max(axis=0)
            shrink = amount[i] / amount[i-5:i].mean(axis=0)
            fb_pull = (fb_base & (price > ma60) & (prior20_hi > 0) & (week_hi > prior20_hi)
                       & (price <= .985*week_hi) & (price >= .98*prior20_hi)
                       & (shrink <= .85) & (price >= op[i])
                       & (pct >= -.015-1e-10) & (pct <= .035+1e-10))
            fb_diff = np.zeros(len(stocks), bool)
            fb_diff_score = np.full(len(stocks), np.nan)
            ind_idx = np.flatnonzero(eligible & known)
            if len(ind_idx):
                ind_vals = industries[ind_idx]
                for sector in np.unique(ind_vals):
                    sub = ind_idx[ind_vals == sector]
                    if len(sub) < 5:
                        continue
                    above = float((price[sub] > ma20[sub]).mean())
                    med_mom = float(np.median(mom[sub]))
                    if above >= .55 and med_mom >= .02:
                        cand = sub[fb_base[sub] & (price[sub] > ma60[sub]) & (price[sub] >= ma20[sub])
                                   & (mom[sub] >= 0) & (mom[sub] <= med_mom) & (mom[sub] <= .12)
                                   & (pct[sub] >= 0) & (pct[sub] <= .035+1e-10) & (multiple[sub] <= 1.6)]
                        if len(cand):
                            fb_diff[cand] = True
                            fb_diff_score[cand] = above * (med_mom - mom[cand] + .01) / volatility[cand]
            fb_ranks = {
                "FB_STEADY": (fb_steady, mom / volatility),
                "FB_ASYM": (fb_asym, np.log(asym_ratio) / volatility),
                "FB_PULL": (fb_pull, (week_hi / prior20_hi - 1) / (volatility * np.maximum(.3, shrink))),
                "FB_DIFF": (fb_diff, fb_diff_score),
            }

            # Only classifications published before entry can fix the prior-close shortlist.
            members = eligible & known & (published is not None)
            pool = liquid & members & (price <= 35) & (price > ma60) & (volatility <= .055)
            drift = pool & (mom >= .02) & (mom <= .12) & (price >= ma20) & (abs(pct) <= .03)
            up_share = ((amount[i-9:i+1] * (returns[-10:] > 0)).sum(axis=0)
                        / (amount[i-9:i+1] * (returns[-10:] != 0)).sum(axis=0))
            flow = pool & (up_share >= .65) & (abs(price/c[i-3]-1) <= .02) & (price >= ma20)
            level = h[i-25:i-5].max(axis=0)
            extension = c[i-5:i].max(axis=0) / level - 1
            retest = (pool & (extension >= .03) & (abs(price/level-1) <= .02)
                      & (price >= op[i]) & (multiple <= .85))
            gain = _rotation(c, i, industries, members, ma20)
            week = price/c[i-5]-1
            rotate = pool & (gain >= .20-1e-10) & (price >= ma20) & (week >= 0) & (week <= .03)
            fb_ranks.update(FB_DRIFT=(drift, mom/returns.std(axis=0)), FB_FLOW=(flow, up_share),
                         FB_RETEST=(retest, extension/volatility), FB_ROTATE=(rotate, gain))
        ranks["JOINT"] = ranks["G_TREND"]
        ranks["GW_SELECT"], ranks["GW_BALANCE"] = ranks["GW_RANK"], ranks["GW_WICK"]
        for name in ("C_TIME", "CT_TAKE", "CT_HOLD", "CT_SIZE", "CT_UP", "CT_CONFIRM"):
            ranks[name] = ranks["C_PULLBACK"]
        for name in rules:
            if name.startswith(("CG_", "GW_", "PB_")):
                ranks.setdefault(name, ranks["CT_GREEN"])
            if name.startswith("SM_"):
                ranks.setdefault(name, ranks["CG_SMOOTH"])
        ranks["CG_GEM"] = ranks["CG_TURN"]
        ranks["CT_GUARD"], ranks["CT_PLUS"] = ranks["CT_ATR"], ranks["CT_GREEN"]
        votes = np.zeros(len(stocks))
        for name, policy in rules.items():
            family = "_".join(name.split("_")[:2]) if name.startswith("NC_") else None
            fb_family = "_".join(name.split("_")[:2]) if name.startswith("FB_") else None
            if family:
                mask, score = cohorts[family]
            elif fb_family:
                mask, score = fb_ranks[fb_family]
            else:
                mask, score = (votes > 0, votes) if name == "MIX_RISK" else ranks[name]
            ok = eligible.copy()
            if name in SINGLE_SLOT:
                ok &= members
            elif family or fb_family:
                ok &= known
            if not np.isfinite(breadth[i-(1 if name == "C_REPAIR" else 4):i+1]).all():
                ok[:] = False
            if opening_filter:
                ok &= (opening > 0) & ~data["excluded"][i+1] & (abs(pre[i+1]-price) <= .005)
            row[name] = int(ok.sum())
            if "lag" in policy and median_gap is None:
                row[name] = 0
                continue
            edge = policy.get("cold_max")
            if edge or policy.get("breadth_size"):
                if ratio is None or not 0 <= ratio <= 1:
                    row[name] = 0
                    continue
                if edge and ratio > edge and ("hot_min" not in policy or ratio < policy["hot_min"]):
                    continue
            if i < next_signal.get(name, 0):
                continue
            if family:
                leaders = pairs[family][:policy["leaders"]]
            else:
                ranked = np.flatnonzero(mask & np.isfinite(score))
                order = (np.lexsort((-prior_amt[ranked], -score[ranked])) if name == "G_REVERT"
                         else np.argsort(-score[ranked], kind="stable"))
                leaders = ranked[order[:1 if name == "G_BOX" else policy.get("leaders", 2)]]
            if policy.get("lock_candidate") and len(leaders):
                # Lock cooldown on candidate close before opening filter, fill or omission.
                next_signal[name] = i + policy["cooldown"] + 1
            if name in ("G_REVERT", "C_RESILIENT", "C_TIGHT", "C_FLUSH", "C_TIME"):
                votes[leaders] += (1., .5)[:len(leaders)]
            for j in leaders[:2 if opening_filter else 1]:
                if name in SINGLE_SLOT:
                    plan = dict(code=stocks[j], signal_date=day, reference=float(price[j]),
                                score=float(score[j]), industry=str(industries[j]),
                                fixed_budget=SINGLE_SLOT[name], reason="OPEN_FILTER" if ok[j] else "INELIGIBLE")
                    row.setdefault("fb_candidates", {})[name] = plan
                if not ok[j]:
                    continue
                if opening_filter:
                    if not (1+policy.get("min_gap", -.02))*price[j] <= opening[j] <= (1+policy["gap"])*price[j]:
                        continue
                    if name == "CT_UP" and opening[j] <= price[j]:
                        continue
                    if policy.get("below_close") and opening[j] >= price[j]:
                        continue
                    if policy.get("hold_midpoint") and 2*opening[j] < op[i,j]+price[j]-1e-8:
                        continue
                    if ("lag" in policy and opening[j] < price[j]
                            and opening[j]/price[j]-1 < median_gap-policy["lag"]-1e-10):
                        continue
                if name in SINGLE_SLOT:
                    plan["reason"] = "ELIGIBLE"
                picks.append(dict(date=entry, signal_date=day, code=stocks[j], weapon=name,
                                  industry=str(industries[j]) if known[j] else "",
                                  score=float(score[j]), reference=float(price[j])))
                if published:
                    picks[-1]["industry_published"] = published
                if policy.get("atr_exit"):
                    picks[-1]["atr_fraction"] = float(volatility[j])
                if edge or policy.get("breadth_size"):
                    picks[-1]["open_breadth"] = ratio
                if "lag" in policy:
                    picks[-1]["median_open_gap"] = float(median_gap)
                if "cooldown" in policy:
                    # A skipped or rejected buy cannot create another signal.
                    next_signal[name] = i + policy["cooldown"] + 1
                if not family:
                    break
        counts.append(row)
    return picks, counts
