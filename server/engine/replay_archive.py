"""Read-only research evidence from the local Guojin QMT binary archive."""
from __future__ import annotations

from dataclasses import replace
from datetime import date
from functools import lru_cache
from math import isfinite
import os
from pathlib import Path

from integrations.qmt.datadir import (
    DAILY_PERIOD, MINUTE_PERIOD, LOT_TO_SHARES, DatadirError, dat_path,
    iter_daily_rows, iter_minute_rows, load_dat, session_slice,
)
from server.common.qmt_history_coverage import minute_time_grid

_GRID = minute_time_grid()
_CLOCK = frozenset(_GRID)


@lru_cache(maxsize=4)
def _file(root, market, period, code, size, modified_ns):
    # The two stat values invalidate a cached read when QMT refreshes a file.
    return load_dat(root, market, period, code)


def _roots():
    """The historical importer checks miniQMT before the main trading cache."""
    home = Path(os.getenv("BIG_QMT_HOME") or r"D:\国金证券QMT交易端")
    main, mini = os.getenv("QMT_DATADIR"), os.getenv("QMT_MINI_DATADIR")
    if mini or not main:
        yield Path(mini) if mini else home / "userdata_mini" / "datadir", "qmt_datadir_mini"
    yield Path(main) if main else home / "datadir", "qmt_datadir_local"


def _session(root, code, day, period):
    if len(code) != 6 or not code.isascii() or not code.isdigit() or code[:2] not in ("00", "30", "60", "68"):
        return None
    market = "SH" if code.startswith("6") else "SZ"
    try:
        stat = dat_path(root, market, period, code).stat()
        dat = _file(root, market, period, code, stat.st_size, stat.st_mtime_ns)
    except (OSError, DatadirError):
        return None
    if dat is None:
        return None
    return replace(dat, records=session_slice(dat.records, day))


def _daily(root, code, session):
    dat = _session(root, code, session, DAILY_PERIOD)
    if dat is None or len(dat.records) != 1:
        return None
    _, row = next(iter_daily_rows(dat, [session]))
    op, close, high, low, volume, amount, previous = row[3:10]
    if not (0 < low <= min(op, close) <= max(op, close) <= high
            and volume > 0 and amount > 0 and previous > 0):
        return None
    return dict(open=float(op), close=float(close), high=float(high), low=float(low),
                volume=int(volume), amount=int(amount), pre_close=float(previous))


def archive_daily(code, day):
    """One dated, unadjusted, traded bar. Absence never implies suspension."""
    session = date.fromisoformat(day)
    bars = [r for root, _ in _roots() if (r := _daily(root, code, session))]
    return bars[0] if bars and all(r == bars[0] for r in bars) else None


def archive_first_minute(code, day, daily):
    """Check a frozen order against 09:31 only. This cannot establish a full holding path."""
    if not daily or daily.get("suspended") or daily.get("auction_open") != daily.get("open"):
        return None
    session = date.fromisoformat(day)
    observed = None
    for root, source in _roots():
        ref = _daily(root, code, session)
        if not ref:
            continue
        if any(daily.get(key) != value for key, value in ref.items()):
            return None
        dat = _session(root, code, session, MINUTE_PERIOD)
        if dat is None:
            continue
        prints = [(r[1].strftime("%H:%M:%S"), float(r[3]), int(r[6]) * LOT_TO_SHARES, int(r[7]))
                  for _, r in iter_minute_rows(dat, dat.records, frozenset(_GRID[:2]))]
        if not prints:
            continue
        if tuple(r[0] for r in prints) != _GRID[:2] or prints[0][1] != ref["open"]:
            return None
        for _, price, qty, amount in prints:
            if (qty <= 0 or amount <= 0 or not ref["low"] <= price <= ref["high"]
                    or not ref["low"] * qty - 1 <= amount <= ref["high"] * qty + 1):
                return None
        if (abs(prints[0][1] * prints[0][2] - prints[0][3]) > 1
                or sum(r[2] for r in prints) > ref["volume"]
                or sum(r[3] for r in prints) > ref["amount"]):
            return None
        if observed is not None and observed != prints:
            return None
        if observed is None:
            observed, origin = prints, source
    return (observed[1][1], observed[1][2], origin) if observed else None


def _reconciles(rows, daily):
    # Native minute turnover is truncated to whole CNY independently on each bar.
    residual = daily["amount"] - sum(row[4] for row in rows)
    return (sum(row[3] for row in rows) == daily["volume"]
            and 0 <= residual <= sum(row[4] > 0 for row in rows))


def archive_minutes(code, day, expected_close):
    """Return verified minute tuples in shares, or a reason for rejecting the session."""
    session = date.fromisoformat(day)
    reference, result, failure = None, [], "MISSING_OR_INVALID_DAILY"
    for root, source in _roots():
        daily = _daily(root, code, session)
        if not daily:
            continue
        if reference and daily != reference:
            return [], "ARCHIVE_DAILY_CONFLICT"
        reference = daily
        if not expected_close or not isfinite(expected_close) or abs(daily["close"] - float(expected_close)) > .0005:
            return [], "DAILY_CLOSE_MISMATCH"
        rows, reason = _minutes(root, source, code, session, daily)
        if reason:
            if reason != "MISSING_MINUTE_SESSION" or failure == "MISSING_OR_INVALID_DAILY":
                failure = reason
            continue
        if result and [r[:-1] for r in rows] != [r[:-1] for r in result]:
            return [], "ARCHIVE_MINUTE_CONFLICT"
        if not result:
            result = rows
    return (result, None) if result else ([], failure)


def _minutes(root, source, code, session, daily):
    dat = _session(root, code, session, MINUTE_PERIOD)
    if dat is None or not len(dat.records):
        return [], "MISSING_MINUTE_SESSION"
    rows = [(code, r[1], float(r[3]), int(r[6]) * LOT_TO_SHARES, int(r[7]), source)
            for _, r in iter_minute_rows(dat, dat.records, _CLOCK)]
    if len(rows) != len(dat.records):
        return [], "OFF_GRID_MINUTE"
    # The auction is optional. Keep a real 09:30 print for VWAP, never for a fill.
    while len(rows) > 240 and rows[0][1].strftime("%H:%M:%S") == _GRID[0] and (
            rows[0][3:5] == (0, 0) or rows[0] == rows[1]):
        rows.pop(0)
    times = tuple(row[1].strftime("%H:%M:%S") for row in rows)
    if times not in (_GRID, _GRID[1:]):
        return [], "INCOMPLETE_OR_DUPLICATE_GRID"
    if not _reconciles(rows, daily):
        if times == _GRID and rows[0][2:5] == rows[1][2:5] and _reconciles(rows[1:], daily):
            rows = rows[1:]
        else:
            return [], "DAILY_VOLUME_OR_AMOUNT_MISMATCH"
    if rows[-1][2] != daily["close"]:
        return [], "MINUTE_CLOSE_MISMATCH"
    for _, _, price, shares, amount, _ in rows:
        if not daily["low"] <= price <= daily["high"]:
            return [], "PRICE_OUTSIDE_DAILY_RANGE"
        if (not shares and amount) or (shares and not .65 < amount / shares / price < 1.55):
            return [], "INVALID_MINUTE_TURNOVER"
    return rows, None
