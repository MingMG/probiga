"""Bounded, background-owned Eastmoney board observations for the Linux dashboard.

The supervised dashboard producer renews these complete bulk snapshots every 20 seconds. They
are private observations, never published as completed daily acquisition rows.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, time, timedelta
import json
import re
import sqlite3
from threading import Lock
from time import monotonic
from zoneinfo import ZoneInfo

from server.common.qmt_attestation_contract import canonical_digest
from server.common.sector_heatmap_store import _path
from tools.fetch_sector_heat_east_daily import _source_timestamp

_LOCK = Lock()
_ZONE = ZoneInfo("Asia/Shanghai")
_INTRADAY_RETENTION_DAYS = 7


def _compact_intraday_rows(rows: list[dict]) -> list[list]:
    compact = []
    for row in rows:
        try:
            change_pct = float(row["f3"]) if row.get("f3") is not None else None
        except (TypeError, ValueError):
            change_pct = None
        try:
            inflow = float(row["f62"]) if row.get("f62") is not None else None
        except (TypeError, ValueError):
            inflow = None
        try:
            amount = float(row["f6"]) if row.get("f6") is not None else None
        except (TypeError, ValueError):
            amount = None
        compact.append([
            str(row.get("f12") or ""),
            str(row.get("f14") or "").strip(),
            round(change_pct, 2) if change_pct is not None else None,
            round(inflow, 2) if inflow is not None else None,
            round(amount, 2) if amount is not None else None,
        ])
    return compact


def _record_intraday_minute(db: sqlite3.Connection, kind: int, selected: str, observed_at: datetime, rows: list[dict]) -> None:
    stamps = [_source_timestamp(row.get("f124")) for row in rows]
    valid_stamps = [s for s in stamps if s is not None and s.date().isoformat() == selected]
    stamp = max(valid_stamps) if valid_stamps else observed_at
    minute = stamp.strftime("%H:%M")
    if minute < "09:25" or minute > "15:05":
        return
    compact_payload = json.dumps(_compact_intraday_rows(rows), ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    cutoff_day = (datetime.fromisoformat(selected).date() - timedelta(days=_INTRADAY_RETENTION_DAYS)).isoformat()
    db.execute(
        "CREATE TABLE IF NOT EXISTS live_board_intraday ("
        "kind TEXT NOT NULL, day TEXT NOT NULL, minute TEXT NOT NULL, "
        "captured_at TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY (kind, day, minute))"
    )
    db.execute(
        "INSERT OR REPLACE INTO live_board_intraday (kind, day, minute, captured_at, payload) VALUES (?,?,?,?,?)",
        (str(kind), selected, minute, observed_at.isoformat(), compact_payload),
    )
    db.execute("DELETE FROM live_board_intraday WHERE kind=? AND day < ?", (str(kind), cutoff_day))


def latest_intraday_board_day(kind: int, *, max_day: str | None = None) -> str | None:
    """Return the latest recorded intraday or snapshot date on or before ``max_day``."""
    db_path = _path(create=False)
    if not db_path.exists():
        return None
    cutoff = max_day or datetime.now(_ZONE).date().isoformat()
    with closing(sqlite3.connect(db_path, timeout=2)) as db:
        best: str | None = None
        for table in ("live_board_intraday", "live_board_snapshot"):
            has_table = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (table,),
            ).fetchone()
            if not has_table:
                continue
            row = db.execute(
                f"SELECT MAX(day) FROM {table} WHERE kind=? AND day <= ?",
                (str(kind), cutoff),
            ).fetchone()
            candidate = str(row[0])[:10] if row and row[0] else ""
            if candidate and (best is None or candidate > best):
                best = candidate
        return best


def read_intraday_board_history(kind: int, selected: str) -> list[dict]:
    """Read persisted 1-minute board trajectory for a trading day (kind=3 concept, kind=2 industry)."""
    db_path = _path(create=False)
    if not db_path.exists():
        return []
    with closing(sqlite3.connect(db_path, timeout=2)) as db:
        has_table = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='live_board_intraday'"
        ).fetchone()
        points: list[dict] = []
        if has_table:
            rows = db.execute(
                "SELECT minute, captured_at, payload FROM live_board_intraday WHERE kind=? AND day=? ORDER BY minute ASC",
                (str(kind), selected),
            ).fetchall()
            for minute, captured_at, payload in rows:
                try:
                    items = json.loads(payload)
                except (TypeError, ValueError):
                    continue
                if isinstance(items, list) and items:
                    points.append({"minute": str(minute), "captured_at": str(captured_at), "rows": items})
        if points:
            return points
        has_snap = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='live_board_snapshot'"
        ).fetchone()
        if not has_snap:
            return []
        snap = db.execute(
            "SELECT day, captured_at, payload FROM live_board_snapshot WHERE kind=?",
            (str(kind),),
        ).fetchone()
        if snap and snap[0] == selected:
            try:
                raw_rows = json.loads(snap[2])
            except (TypeError, ValueError):
                return []
            if isinstance(raw_rows, list) and raw_rows:
                stamps = [_source_timestamp(r.get("f124")) for r in raw_rows]
                valid_stamps = [s for s in stamps if s is not None and s.date().isoformat() == selected]
                minute = (max(valid_stamps) if valid_stamps else datetime.fromisoformat(snap[1])).strftime("%H:%M")
                return [{"minute": minute, "captured_at": str(snap[1]), "rows": _compact_intraday_rows(raw_rows)}]
        return []


def _validate(rows, selected, now):
    if not isinstance(rows, list) or not 1 <= len(rows) <= 1500:
        raise ValueError("sector_live: invalid row count")
    codes = set()
    for row in rows:
        stamp = _source_timestamp(row.get("f124"))
        if (not re.fullmatch(r"BK[0-9]{4,8}", str(row.get("f12", "")))
                or row["f12"] in codes or not isinstance(row.get("f14"), str)
                or not row["f14"].strip() or stamp is None
                or stamp.date().isoformat() != selected or stamp > now
                or stamp.time() < time(9, 25)):
            raise ValueError("sector_live: board identity or source date differs")
        codes.add(row["f12"])
    return rows


def _fetch(kind, selected, now, deadline):
    from tools.sync_eastmoney_concept_market import _resolved_curl_json, _page_items, DIRECTORY_URL

    started = monotonic()

    def page(number):
        remaining = deadline - monotonic()
        if remaining < 1:
            raise TimeoutError("sector_live: bulk source deadline exceeded")
        payload = _resolved_curl_json(DIRECTORY_URL, {
            "fs": f"m:90+t:{kind}", "fields": "f12,f14,f2,f3,f4,f6,f124,f62,f66,f72",
            "pn": number, "pz": 100, "fid": "f12", "po": 1, "np": 1, "fltt": 2,
        }, host="push2delay.eastmoney.com", timeout=min(3, int(remaining)))
        if payload.get("rc") != 0:
            raise ValueError("sector_live: source rejected bulk request")
        return _page_items(payload, page=number)

    total, rows = page(1)
    if not 1 <= total <= 1500 or len(rows) != min(total, 100):
        raise ValueError("sector_live: incomplete first page")
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [(number, pool.submit(page, number)) for number in range(2, (total + 99) // 100 + 1)]
        for number, future in futures:
            count, items = future.result()
            if count != total or len(items) != min(100, total - (number - 1) * 100):
                raise ValueError("sector_live: pagination coverage differs")
            rows.extend(items)
    return _validate(rows, selected, now + timedelta(seconds=monotonic() - started))


def read_live_boards(selected: str, *, now: datetime) -> dict:
    """Reuse a verified 15-second checkpoint; refresh each source independently."""
    started = monotonic()
    now = now.astimezone(_ZONE).replace(tzinfo=None) if now.tzinfo else now
    if selected != now.date().isoformat():
        raise ValueError("sector_live: only the current session may be captured")
    if not _LOCK.acquire(timeout=12):
        raise TimeoutError("sector_live: capture owner deadline exceeded")
    try:
        now += timedelta(seconds=monotonic()-started)
        result, missing = {}, []
        with closing(sqlite3.connect(_path(create=True), timeout=10)) as db:
            db.execute("CREATE TABLE IF NOT EXISTS live_board_snapshot (kind TEXT PRIMARY KEY, day TEXT, captured_at TEXT, digest TEXT, payload TEXT)")
            for kind in (3, 2):
                stored = db.execute("SELECT day,captured_at,digest,payload FROM live_board_snapshot WHERE kind=?", (str(kind),)).fetchone()
                if stored and stored[0] == selected and 0 <= (now - datetime.fromisoformat(stored[1])).total_seconds() < 15:
                    rows = json.loads(stored[3])
                    if canonical_digest(rows) != stored[2]:
                        raise ValueError("sector_live: persisted digest differs")
                    result[kind] = _validate(rows, selected, now)
                else:
                    missing.append(kind)
        if missing:
            deadline = monotonic() + 10
            to_persist = []
            with ThreadPoolExecutor(max_workers=2) as pool:
                futures = {kind: pool.submit(_fetch, kind, selected, now, deadline) for kind in missing}
                for kind, future in futures.items():
                    try:
                        rows = future.result()
                    except (RuntimeError, TimeoutError, ValueError) as exc:
                        result[f"error_{kind}"] = str(exc)
                        continue
                    payload = json.dumps(rows, ensure_ascii=False, allow_nan=False)
                    digest = canonical_digest(rows)
                    to_persist.append((kind, rows, payload, digest))
                    result[kind] = rows
            if to_persist:
                with closing(sqlite3.connect(_path(create=True), timeout=10)) as db:
                    with db:
                        for kind, rows, payload, digest in to_persist:
                            db.execute("INSERT OR REPLACE INTO live_board_snapshot VALUES (?,?,?,?,?)", (str(kind), selected, now.isoformat(), digest, payload))
                            _record_intraday_minute(db, kind, selected, now, rows)
                    for kind, _rows, payload, digest in to_persist:
                        check = db.execute("SELECT digest,payload FROM live_board_snapshot WHERE kind=?", (str(kind),)).fetchone()
                        if check != (digest, payload):
                            raise RuntimeError("sector_live: durable readback differs")
        return result
    finally:
        _LOCK.release()
