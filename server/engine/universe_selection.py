"""Prior-close, whole-universe research. No orders and no dependence on minute availability."""
from __future__ import annotations

import gzip
import hashlib
import io
import json
from pathlib import Path

import numpy as np
import pandas as pd

from server.common.research_execution_math import can_buy
from server.engine.causal_research import exclude_risk_warnings

FAMILIES = ("TURN", "PULSE", "SHIELD", "PEER")
COLUMNS = "stock_code trade_date open close high low pre_close amount volume excluded suspended unknown_name".split()


def checked(path: Path, digest: str):
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError(f"evidence changed: {path.name}")
    return raw


def _read_csv(raw):
    return pd.read_csv(io.BytesIO(raw), compression="gzip", usecols=COLUMNS, dtype={"stock_code": str})


def daily_panel(source, receipt, extra, year, tick, aliases, events, corrections):
    """Read immutable market inputs only. No selection or trade result feeds the cross-section."""
    from tools.run_causal_research import industry_publications

    report = json.loads(checked(source / "replay.json", receipt))
    hashes = json.loads(checked(source / "sources.json", report["source_hash"]))["hashes"]
    name = f"close-{year}.json"
    meta = json.loads(checked(source / name, hashes[name]))
    manifest = meta["inputs"]
    base = source if year == report["dates"][0][:4] else source / year
    calendar = checked(base / "calendar.csv.gz", manifest["calendar"])
    dates = gzip.decompress(calendar).decode("utf-8-sig").splitlines()[1:]
    if dates != sorted(set(dates)) or [d for d in dates if d.startswith(year)] != meta["dates"]:
        raise ValueError("holiday calendar disagreement")
    pieces = []
    for key, digest in manifest.items():
        if not key.startswith("daily-"):
            continue
        tick(key)
        piece = _read_csv(checked(base / (key + ".csv.gz"), digest))
        for day, n in piece.trade_date.value_counts().items():
            if meta["quality"][day]["rows"] != n:
                raise ValueError("daily partition size changed")
        pieces.append(piece)
    extension = extra[extra.trade_date.between(dates[0], year + "-12-31")].copy()
    source_ok = extension.quality_status.isin(["QMT_ATTESTED", "VERIFIED", "SOURCE_VERIFIED"]) & extension.permission_status.eq("SUPPORTED")
    supplemental = extension.quality_status.isin(["DAT_RECONCILED", "DAT_NAME_UNKNOWN"])
    extension = extension[source_ok | supplemental]
    tail = sorted(set(extension.trade_date) - set(dates))
    if any(day <= dates[-1] or not day.startswith(year) for day in tail):
        raise ValueError("additional rows on unknown sessions")
    dates += tail
    frame = pd.concat([*pieces, extension[COLUMNS]], ignore_index=True)
    del pieces
    if frame.duplicated(["trade_date", "stock_code"]).any():
        raise ValueError("duplicate security session")
    # Restore dated security identity only from notices known before the session.
    if source == base and report["request"].get("reference_digest"):
        refs = json.loads(checked(source / "reference_evidence.json", report["request"]["reference_digest"]))
        for day, item in refs["name_evidence"].items():
            doc = json.loads(checked(source / item["file"], item["sha256"]))
            if not (doc["trade_date"] == day and max(doc["partitions"].values()) == item["last_observed_at"]
                    < day + "T09:26:00"):
                raise ValueError("late stock-name evidence")
            risk = {c: int("ST" in v[0].upper() or "退" in v[0]) for c, v in doc["records"].items()}
            risk.update({c: int(v["kind"] == "IPO") for c, v in doc["notices"].items()})
            idx = frame.trade_date.eq(day) & frame.unknown_name.eq(1) & frame.stock_code.isin(risk)
            frame.loc[idx, "excluded"] = frame.loc[idx, "stock_code"].map(risk)
            frame.loc[idx, "unknown_name"] = 0
    codes = sorted(frame.stock_code.unique())
    rows = pd.Index(dates).get_indexer(frame.trade_date)
    cols = pd.Index(codes).get_indexer(frame.stock_code)
    if min(rows) < 0 or min(cols) < 0:
        raise ValueError("missing security or date")
    shape = len(dates), len(codes)
    fields = {}
    for field in COLUMNS[2:]:
        value = np.full(shape, np.nan)
        value[rows, cols] = frame[field].to_numpy(dtype=float)
        fields[field] = value
    del frame
    if not corrections.empty:
        pos = {d: i for i, d in enumerate(dates)}
        col = {c: j for j, c in enumerate(codes)}
        for z in corrections[corrections.trade_date.str.startswith(year)].itertuples(index=False):
            if z.trade_date not in pos or z.stock_code not in col:
                raise ValueError("reference outside daily archive")
            i, j = pos[z.trade_date], col[z.stock_code]
            if z.status == "MATCH" and z.eligible == 1:
                if not np.isclose(fields["pre_close"][i, j], z.pre_close, equal_nan=True):
                    raise ValueError("reference record changed")
                fields["pre_close"][i, j] = z.native_pre_close
            else:
                fields["excluded"][i, j] = 1
                fields["pre_close"][i, j] = np.nan
    exclude_risk_warnings(fields["excluded"], dates, {c: j for j, c in enumerate(codes)})
    pubs = industry_publications(source, manifest["industry_evidence.json"], {})
    for stamp, membership in pubs:
        for new, old in aliases.items():
            if old in membership and new not in membership:
                membership[new] = membership[old]
    # Do not interpret a cash payment or a bonus issue as momentum. Vendor pre_close
    # can contain the actual prior close even on a known ex-day.
    ix = {c: j for j, c in enumerate(codes)}
    dx = {d: i for i, d in enumerate(dates)}
    actions = np.zeros(shape, dtype=bool)
    for (c, d), public in events.items():
        if c in ix and d in dx and public < d:
            actions[dx[d], ix[c]] = True
    fields["ex_day"] = actions
    return dates, codes, fields, pubs


def _reserve(active, pick):
    if active and (len(active) >= 2 or pick["index"] - active[-1]["index"] < 3):
        return False
    return not any(p["code"] == pick["code"] or p["industry"] == pick["industry"] for p in active)


def sections(panel, year, lookback, *, cash_reset=False):
    days, codes, x, publications = panel
    op, high, low, close, prev, amount = [x[k] for k in ("open","high","low","close","pre_close","amount")]
    allowed = np.array([can_buy(c) and not c.startswith("689") for c in codes])
    price = ((prev > 0) & (low > 0) & (low <= np.minimum(op, close)) &
             (high >= np.maximum(op, close)) & (x["volume"] > 0) & (amount > 0) & (x["suspended"] == 0))
    with np.errstate(invalid="ignore", divide="ignore"):
        ret = close / prev - 1
    eligible = price & (x["excluded"] == 0) & (x["unknown_name"] == 0) & allowed
    vintage = None
    industries = np.full(len(codes), "", dtype=object)
    for i in range(lookback, len(days)-1):
        entry = days[i+1]
        if not entry.startswith(year):
            continue
        for stamp, mapping in reversed(publications):
            if stamp < entry:
                if stamp != vintage:
                    industries = np.array([mapping.get(code, "") for code in codes], dtype=object)
                    vintage = stamp
                break
        c = close[i]
        today = eligible[i]
        if not today.any():
            raise ValueError(f"empty market on {days[i]}")
        market = float(np.median(ret[i, today & (industries != "") & ~x["ex_day"][i]]))
        end = i if cash_reset else i+1
        continuous = (np.abs(close[i-20:end-1] - prev[i-19:end]) <= .005).all(axis=0)
        continuous &= ~x["ex_day"][i-19:end].any(axis=0)
        history = today & continuous & price[i-20:i+1].all(axis=0)
        liquid = history & (amount[i-19:i+1].mean(axis=0) >= 2e8) & (c >= 3) & (c <= 60)
        use = liquid & (industries != "")
        detail = dict(date=entry, signal_date=days[i], market=market, rows=int(np.isfinite(c).sum()),
                      eligible=int(today.sum()), history=int(history.sum()), liquid=int(liquid.sum()),
                      classified=int(use.sum()), industry_date=vintage)
        yield i, use, industries, detail


def rank(panel, year):
    days, codes, x, _ = panel
    op, high, low, close, prev, amount = [x[k] for k in ("open","high","low","close","pre_close","amount")]
    ordered = np.asarray(codes)
    with np.errstate(invalid="ignore", divide="ignore"):
        ret = close / prev - 1
    plans = {k: [] for k in (*FAMILIES, "MIX")}
    coverage = []
    raw = []
    for i, use, industries, detail in sections(panel, year, 20):
        c, entry = close[i], days[i+1]
        market, vintage = detail["market"], detail["industry_date"]
        # Equal eligibility for all four rankings. Do not fill unknown industry or ex-dates.
        lag = np.full(len(codes), np.nan)
        with np.errstate(divide="ignore", invalid="ignore"):
            five = c / close[i-5] - 1
            prior = amount[i-20:i-5].mean(axis=0)
            recent = amount[i-5:i].mean(axis=0)
            volume_shock = amount[i] / prior
        g = pd.Series(five[use]).groupby(industries[use], sort=False)
        lag[use] = (g.transform("median") - five[use]).where(g.transform("size") >= 10)
        peer = use & (lag >= .06-1e-10)
        pulse = (use & (recent <= .8*prior) & (amount[i] >= 2*recent) &
                 (ret[i] >= .03-1e-10) & (ret[i] <= .08+1e-10) & (4*c >= 3*high[i]+low[i]-1e-8))
        candidates = {
            "TURN": (peer & (ret[i] >= 0) & (2*c >= high[i]+low[i]-1e-8), lag),
            "PULSE": (pulse, volume_shock),
            "SHIELD": (use & (market <= -.01+1e-10) & (ret[i] >= .02-1e-10) &
                       (ret[i] <= .08+1e-10) & (c > op[i]) & (five <= .12+1e-10), ret[i]-market),
            "PEER": (peer, lag),
        }
        coverage.append(detail)
        for family, (mask, score) in candidates.items():
            eligible_idx = np.flatnonzero(mask & np.isfinite(score))
            detail[family] = len(eligible_idx)
            if not len(eligible_idx):
                continue
            j = int(eligible_idx[np.argmax(score[eligible_idx])])
            hist = slice(i-19, i+1)
            volatility = float(((high[hist,j]-low[hist,j])/close[hist,j]).mean())
            risk = min(10000, int(3 / max(volatility, .0001))*100)
            candidate = dict(date=entry, index=i+1, signal_date=days[i], family=family,
                             code=str(ordered[j]), industry=industries[j], published=vintage,
                             reference=float(c[j]), score=float(score[j]), risk=risk)
            raw.append(candidate)
            if i+7 >= len(days) or (entry[5:7] <= "06") != (days[i+7][5:7] <= "06"):
                continue
            if _reserve([p for p in plans[family][-2:] if p["index"]+7 > i+1], candidate):
                plans[family].append(candidate)
                if _reserve([p for p in plans["MIX"][-2:] if p["index"]+7 > i+1], candidate):
                    plans["MIX"].append(candidate)
    return dict(plans=plans, coverage=coverage, leaders=raw)


def demand(panel, selection, horizon=7):
    days = panel[0]
    wanted = {}
    for picks in selection["plans"].values():
        for z in picks:
            i = z["index"]
            wanted.setdefault(z["code"], set()).update(days[i:i+horizon])
    return {k: sorted(v) for k, v in sorted(wanted.items())}
