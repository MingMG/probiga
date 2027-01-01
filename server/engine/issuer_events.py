"""Reconstruct the first tradable session after an archived issuer notice."""
from __future__ import annotations

import re
from bisect import bisect_right
from collections import defaultdict
from datetime import date

from server.engine.universe_selection import sections

NAMES = ("BUYBACK", "AWARD", "GUIDE", "UNLOCK")
METHODS = ("AMAM", "PMAM", "PMPM", "DRIFT", "SCALE", "PRESS")
HOLD = 8


def schedule(days, events):
    calendar = defaultdict(list)
    seen = set()
    for notice in events:
        code, kind, stamp, doc = (notice[k] for k in ("code", "kind", "day", "id"))
        if (kind not in NAMES or not re.fullmatch(r"[0-9]{6}", code)
                or not re.fullmatch(r"AN[0-9]{14,22}", doc)
                or date.fromisoformat(stamp).isoformat() != stamp
                or doc[2:10] > stamp.replace("-", "") or (code, doc) in seen):
            raise ValueError("invalid or repeated issuer notice")
        seen.add((code, doc))
        calendar[bisect_right(days, stamp)].append(notice)
    return calendar


def rank_notices(panel, year, events):
    days, codes, x, _ = panel
    idx = {code: j for j, code in enumerate(codes)}
    calendar = schedule(days, events)
    plans = {name: [] for name in (*NAMES, "MIX")}
    leaders, coverage = [], []

    def reserve(group, pick):
        active = [p for p in plans[group] if pick["index"]-p["index"] < HOLD]
        if active and (pick["index"]-active[-1]["index"] < 2 or len(active) >= 4):
            return False
        if any(p["industry"] == pick["industry"] or p["code"] == pick["code"] for p in active):
            return False
        plans[group].append(pick)
        return True

    for i, use, industries, detail in sections(panel, year, 20):
        day = days[i+1]
        by_kind = defaultdict(dict)
        for item in sorted(calendar[i+1], key=lambda r: (r["day"], r["id"])):
            j = idx.get(item["code"])
            if j is not None and use[j] and x["close"][i, j] <= 47:
                by_kind[item["kind"]].setdefault(j, item)
        for name in NAMES:
            pool = by_kind[name]
            detail[name] = len(pool)
            if not pool:
                continue
            close = x["close"]
            j = min(pool, key=lambda k: (close[i, k]/close[i-5, k], codes[k]))
            event = pool[j]
            look = slice(i-19, i+1)
            swing = float(((x["high"][look, j]-x["low"][look, j])/close[look, j]).mean())
            pick = dict(code=str(codes[j]), family=name, index=i+1, date=day, signal_date=days[i],
                        industry=industries[j], published=detail["industry_date"],
                        risk=min(5000, int(1.5/max(.01, swing))*100),
                        reference=float(close[i, j]), swing=swing, score=float(1-close[i, j]/close[i-5, j]),
                        disclosure=event["day"], article=event["id"])
            leaders.append(pick)
            if (i+HOLD >= len(days) or day[:4] != days[i+HOLD][:4]
                    or (day[5:7] <= "06") != (days[i+HOLD][5:7] <= "06")):
                continue
            if reserve(name, pick):
                reserve("MIX", pick)
        coverage.append(detail)
    return dict(plans=plans, leaders=leaders, coverage=coverage)
