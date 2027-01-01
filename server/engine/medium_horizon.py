"""Pre-registered intermediate-horizon hypotheses on a dated full cross section."""
from __future__ import annotations

from datetime import datetime
from itertools import groupby

import numpy as np
import pandas as pd

HOLD = 13
NAMES = ("REVISION", "SECTOR", "RECLAIM", "FIXED")
METHODS = ("CARRY", "RUN", "FLOOR", "SIZED", "CLOSE")


def revisions(reports, actions):
    """Pair adjacent, ordered reports within one security, broker and fiscal year."""
    resets = {}
    for code, ex, public, _, _, bonus, split in actions:
        if bonus or split:
            resets.setdefault(code, []).append((ex, public))
    if (reports.id.duplicated().any() or not reports.id.str.fullmatch(r"AP[0-9]{18}").all() or
            not reports.code.str.fullmatch(r"[0-9]{6}").all() or (reports.org == "").any()):
        raise ValueError("invalid report identity")
    pairs = []
    reports = reports[~reports.code.str.startswith(("688", "689")) & (reports.usable <= "2026-12-31")]
    reports = reports.sort_values(["code", "org", "usable", "id"])
    for (code, broker), group in reports.groupby(["code", "org"], sort=False):
        last_seen = ""
        prev = {}
        for day, batch in groupby(group.itertuples(index=False), key=lambda row: row.usable):
            batch = list(batch)
            for row in batch:
                stamp = datetime.strptime(row.id[2:10], "%Y%m%d").date().isoformat()
                if day != max(stamp, row.published, row.created[:10]) or row.ap_date != stamp:
                    raise ValueError("report clock mismatch")
            published = max(item.published for item in batch)
            ambiguous = len(batch) != 1 or published <= last_seen
            last_seen = max(last_seen, published)
            if ambiguous:
                prev.clear()
                continue
            current = batch[0]
            for fy, field in ((2026, "fy26"), (2027, "fy27")):
                value = getattr(current, field)
                if value == "":
                    prev.pop(fy, None)
                    continue
                if not np.isfinite(float(value)):
                    raise ValueError("nonfinite estimate")
                prior = prev.get(fy)
                prev[fy] = current
                if prior is None or (fy == 2027 and not day.startswith("2026")):
                    continue
                reset = any(prior.published < ex <= day and public <= day for ex, public in resets.get(code, ()))
                pairs.append(dict(code=code, org_code=broker, type="EPS", source="EASTMONEY_REPORT",
                                  period=f"{fy}-12-31", prior_date=prior.usable, public_date=day,
                                  prior_id=prior.id, current_id=current.id, prior_published=prior.published,
                                  current_published=current.published, prior_created=prior.created,
                                  current_created=current.created, reset=int(reset),
                                  prior=float(getattr(prior, field)), current=float(value)))
    if not pairs:
        raise ValueError("no paired historical estimates")
    return pd.DataFrame(pairs)


def factors(x, i, use, industries):
    """Use the signal close or earlier. Never forward-fill a membership or adjust through a split."""
    high, low, close, prev = (x[k] for k in ("high", "low", "close", "pre_close"))
    amount, c = x["amount"], close[i]
    ma20 = close[i-19:i+1].mean(axis=0)
    ma10 = close[i-9:i+1].mean(axis=0)
    with np.errstate(divide="ignore", invalid="ignore"):
        r20 = c/close[i-20]-1
        r60 = (close[i-59:i+1]/prev[i-59:i+1]).prod(axis=0)-1
        r5 = c/close[i-5]-1
        swing = ((high[i-19:i+1]-low[i-19:i+1])/close[i-19:i+1]).mean(axis=0)
        change = c/prev[i]-1
        impulse = close[i-5]/close[i-20]-1
        turnover = amount[i]/amount[i-5:i].mean(axis=0)
        drop = 1-close[i-1]/high[i-10:i].max(axis=0)
    # For the earlier 40 sessions, allow a reset only on a dated action with a changed reference.
    reset = np.abs(close[i-60:i]-prev[i-59:i+1]) > .005
    valid = (use & (reset == x["ex_day"][i-59:i+1]).all(axis=0)
             & (prev[i-59:i+1] > 0).all(axis=0) & (close[i-60:i+1] > 0).all(axis=0)
             & (x["volume"][i-60:i+1] > 0).all(axis=0)
             & (x["suspended"][i-60:i+1] == 0).all(axis=0)
             & np.isfinite(r60))
    sample = pd.DataFrame(dict(group=industries[valid], short=r20[valid], long=r60[valid],
                               above=(c > ma20)[valid]))
    groups = sample.groupby("group").agg(n=("short", "size"), month=("short", "median"),
                                         quarter=("long", "median"), breadth=("above", "mean"))
    groups = groups[groups.n >= 10]
    strength = (groups.month.rank(pct=True)+groups.quarter.rank(pct=True))/2
    groups["rank"] = strength.rank(pct=True)
    peer = groups.reindex(industries)
    sector = (valid & (peer["rank"].to_numpy() >= .80) & (peer.month.to_numpy() > 0)
              & (peer.quarter.to_numpy() > 0) & (peer.breadth.to_numpy() >= .60)
              & (r20 >= peer.month.to_numpy()) & (r20 <= .25) & (r5 >= -.02) & (r5 <= .05)
              & (c > ma20) & (c <= 1.08*ma20) & (ma10 > ma20))
    # Price impulse ends five sessions before confirmation. Contraction excludes the signal day.
    correction = ((low[i-4:i].min(axis=0) <= 1.02*close[i-10:i].mean(axis=0)) &
                  (close[i-1] >= .97*close[i-20:i].mean(axis=0)) &
                  (amount[i-3:i].mean(axis=0) <= .85*amount[i-15:i-3].mean(axis=0)))
    reclaim = (use & (impulse >= .12) & (impulse <= .40) & (drop >= .04) & (drop <= .15)
               & correction & (c > high[i-1]) & (c > x["open"][i]) & (c >= ma10)
               & (turnover >= 1.20) & (change <= .07) & (high[i] > low[i]))
    return dict(SECTOR=(sector, peer["rank"].to_numpy() - swing),
                RECLAIM=(reclaim, impulse - drop)), ma20, swing


def reserve(plans, pick):
    active = [z for z in plans if pick["index"] - z["index"] < HOLD]
    if active and (len(active) >= 3 or pick["index"] - active[-1]["index"] < 5):
        return False
    return all(pick["code"] != z["code"] and pick["industry"] != z["industry"] for z in active)


def rank_medium(panel, year, earnings):
    from server.engine.universe_selection import sections

    days, codes, x, _ = panel
    plans = {k: [] for k in (*NAMES, "MIX")}
    coverage, leaders = [], []
    posts = earnings.sort_values(["public_date", "current_created", "current_id"]).to_dict("records")
    by_code = {code: j for j, code in enumerate(codes)}
    latest, cursor = {"REVISION": {}, "FIXED": {}}, 0
    for i, use, industries, detail in sections(panel, year, 60):
        day = days[i+1]
        c = x["close"][i]
        candidates, ma20, swing = factors(x, i, use, industries)
        while cursor < len(posts) and posts[cursor]["public_date"] < day:
            p = posts[cursor]
            if p["code"] in by_code:
                if p["period"] == "2026-12-31":
                    latest["FIXED"][by_code[p["code"]]] = p
                if int(p["period"][:4]) == int(year)+1 and p["public_date"][:4] == year:
                    latest["REVISION"][by_code[p["code"]]] = p
            cursor += 1
        for track, active in latest.items():
            upgrades = np.full(len(codes), np.nan)
            for j, post in active.items():
                if (post["public_date"] < days[i-9] or not use[j] or post["reset"]
                        or post["prior"] < .10 or post["current"] < post["prior"]*1.1 - 1e-10):
                    continue
                if ma20[j] <= c[j] <= 1.1*ma20[j] and c[j] <= 1.08*x["close"][i-5,j]:
                    upgrades[j] = min(1., post["current"]/post["prior"]-1)-swing[j]
            candidates[track] = (np.isfinite(upgrades), upgrades)
        chosen = []
        for family in NAMES:
            mask, score = candidates[family]
            ids = np.flatnonzero(mask & np.isfinite(score))
            detail[family] = len(ids)
            if not len(ids):
                continue
            j = int(ids[np.argmax(score[ids])])
            budget = min(7500, int(2.5/max(swing[j], .0001))*100)
            floor = x["low"][i-4:i,j].min() if family == "RECLAIM" else ma20[j]
            pick = dict(index=i+1, date=day, signal_date=days[i], code=str(codes[j]), family=family,
                        industry=industries[j], published=detail["industry_date"], reference=float(c[j]),
                        risk=budget, score=float(score[j]), floor=float(floor), swing=float(swing[j]))
            if family in latest:
                pick["revision"] = latest[family][j]
            leaders.append(pick)
            if i+HOLD >= len(days) or (day[5:7] <= "06") != (days[i+HOLD][5:7] <= "06"):
                continue
            if reserve(plans[family], pick):
                plans[family].append(pick)
                if family != "FIXED":
                    chosen.append(pick)
        if chosen and reserve(plans["MIX"], chosen[0]):
            plans["MIX"].append(chosen[0])
        coverage.append(detail)
    return dict(plans=plans, coverage=coverage, leaders=leaders)


def confirm_estimates(plans, evidence):
    """Recheck the selected reports at their published precision without replacing a reservation."""
    for picks in plans.values():
        for pick in picks:
            revision = pick.get("revision")
            if revision is None:
                continue
            values = []
            for side in ("prior", "current"):
                key = revision[side+"_id"]+"/"+revision["period"]
                proof = evidence.get(key)
                if proof is None:
                    values.append(revision[side])
                    continue
                if (proof["code"] != pick["code"] or proof["public_date"] >= pick["date"] or
                        proof["public_date"] != revision["prior_date" if side == "prior" else "public_date"] or
                        not np.isfinite(proof["eps"]) or not np.isclose(proof["feed"], revision[side])):
                    raise ValueError("forecast document disagrees with security, date or series")
                values.append(proof["eps"])
            pick["confirmed_pair"] = values
