#!/usr/bin/env python3
"""Incremental local SQLite mirror of read-only A-share research datasets.

Offloads historical backtest/factor reads (daily bars, calendar, SH/SZ universe,
and PIT SW-level-1 industry snapshots) from the 3 GiB-buffer-pool RDS onto local
SSD so research workloads impose zero ongoing pressure on production MySQL.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import bindparam, text

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

DEFAULT_SQLITE_PATH = REPO_ROOT / "data" / "local_research_market.sqlite"
QMT_INDUSTRY_SOURCE = "gj_big_qmt_inner"
QMT_VALIDATED = "QMT_VALIDATED"
SW_LEVEL_ONE = "申万一级"
ANNOUNCEMENT_PUBLISHER_LOCK = "probiga:qmt-announcement-pit"


def ensure_local_schema(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS si_trade_calendar (
            trade_date TEXT PRIMARY KEY,
            trade_status INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS si_all_code (
            stock_code TEXT PRIMARY KEY,
            short_name TEXT,
            exchange TEXT,
            list_date TEXT
        );
        CREATE TABLE IF NOT EXISTS sm_stock_kline (
            trade_date TEXT NOT NULL,
            stock_code TEXT NOT NULL,
            short_name TEXT,
            open REAL,
            close REAL,
            high REAL,
            low REAL,
            pre_close REAL,
            amount REAL,
            turnover_ratio REAL,
            PRIMARY KEY (trade_date, stock_code)
        );
        CREATE INDEX IF NOT EXISTS idx_local_kline_code_date
            ON sm_stock_kline (stock_code, trade_date);
        CREATE TABLE IF NOT EXISTS qmt_industry_member_snapshot (
            snapshot_date TEXT NOT NULL,
            stock_code TEXT NOT NULL,
            industry_name TEXT NOT NULL,
            PRIMARY KEY (snapshot_date, stock_code)
        );
        CREATE TABLE IF NOT EXISTS local_sync_meta (
            dataset TEXT PRIMARY KEY,
            min_date TEXT,
            max_date TEXT,
            row_count INTEGER NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
    )
    conn.commit()


def _announcement_lock_holder(engine: Any) -> Any:
    if getattr(getattr(engine, "dialect", None), "name", "") != "mysql":
        return None
    with engine.connect() as conn:
        return conn.execute(
            text("SELECT IS_USED_LOCK(:name)"),
            {"name": ANNOUNCEMENT_PUBLISHER_LOCK},
        ).scalar()


def _date_str(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, datetime):
        return val.date().isoformat()
    if isinstance(val, date):
        return val.isoformat()
    return str(val)[:10]


def _update_meta(
    local_conn: sqlite3.Connection,
    dataset: str,
    date_col: str | None,
    table: str,
) -> dict[str, Any]:
    now_iso = datetime.now().isoformat(timespec="seconds")
    if date_col:
        min_d, max_d, cnt = local_conn.execute(
            f"SELECT MIN({date_col}), MAX({date_col}), COUNT(*) FROM {table}"
        ).fetchone()
    else:
        min_d, max_d = None, None
        (cnt,) = local_conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
    local_conn.execute(
        """
        INSERT INTO local_sync_meta (dataset, min_date, max_date, row_count, updated_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(dataset) DO UPDATE SET
            min_date=excluded.min_date,
            max_date=excluded.max_date,
            row_count=excluded.row_count,
            updated_at=excluded.updated_at
        """,
        (dataset, min_d, max_d, int(cnt or 0), now_iso),
    )
    local_conn.commit()
    return {"min_date": min_d, "max_date": max_d, "row_count": int(cnt or 0)}


def _select_monthly_snapshots(all_snaps: list[str], start_date: str) -> list[str]:
    if not all_snaps:
        return []
    ordered = sorted(set(all_snaps))
    before = [d for d in ordered if d <= start_date]
    picked: list[str] = [before[-1]] if before else []
    seen_ym: set[str] = set()
    for d in ordered:
        if d <= start_date:
            continue
        ym = d[:7]
        if ym not in seen_ym:
            seen_ym.add(ym)
            picked.append(d)
    if ordered[-1] not in picked:
        picked.append(ordered[-1])
    return sorted(set(picked))


def sync_local_research_mirror(
    engine: Any,
    sqlite_path: Path,
    *,
    start_date: str,
    end_date: str,
    chunk_days: int = 2,
    sleep_ms: int = 150,
    defer_if_locked: bool = True,
    max_chunks: int = 0,
) -> dict[str, Any]:
    """Incrementally mirror daily research datasets from RDS into local SQLite."""
    sqlite_path.parent.mkdir(parents=True, exist_ok=True)
    local_conn = sqlite3.connect(str(sqlite_path))
    ensure_local_schema(local_conn)
    is_mysql = getattr(getattr(engine, "dialect", None), "name", "") == "mysql"
    hint = "/*+ MAX_EXECUTION_TIME(30000) */ " if is_mysql else ""
    force_idx = " FORCE INDEX (idx_date_ktype)" if is_mysql else ""
    summary: dict[str, Any] = {
        "status": "COMPLETE",
        "sqlite_path": str(sqlite_path),
        "window": {"start": start_date, "end": end_date},
        "chunks_synced": 0,
        "chunks_remaining": 0,
        "rows_written": 0,
    }
    try:
        if defer_if_locked:
            holder = _announcement_lock_holder(engine)
            if holder is not None:
                summary["status"] = "DEFERRED_RDS_LOCKED"
                summary["lock_holder"] = holder
                return summary

        with engine.connect() as conn:
            cal_rows = conn.execute(
                text(
                    f"SELECT {hint}trade_date, trade_status FROM si_trade_calendar "
                    "WHERE trade_status = 1 AND trade_date BETWEEN :s AND :e ORDER BY trade_date"
                ),
                {"s": start_date, "e": end_date},
            ).fetchall()
            cal_dates = [_date_str(r[0]) for r in cal_rows]
            local_conn.executemany(
                "INSERT OR REPLACE INTO si_trade_calendar (trade_date, trade_status) VALUES (?, ?)",
                [(d, 1) for d in cal_dates],
            )
            uni_rows = conn.execute(
                text(
                    f"SELECT {hint}stock_code, short_name, exchange, list_date "
                    "FROM si_all_code WHERE exchange IN ('SH', 'SZ')"
                )
            ).fetchall()
            local_conn.executemany(
                "INSERT OR REPLACE INTO si_all_code (stock_code, short_name, exchange, list_date) VALUES (?, ?, ?, ?)",
                [(str(r[0]).strip().zfill(6), r[1], r[2], _date_str(r[3]) or None) for r in uni_rows],
            )
            local_conn.commit()

            # Sync missing PIT industry snapshots using the tiny run table when present
            # (avoids full DISTINCT scan of qmt_industry_member_snapshot on 3 GiB RDS).
            try:
                snap_rows = conn.execute(
                    text(
                        f"SELECT {hint}DISTINCT snapshot_date FROM qmt_membership_snapshot_run "
                        "WHERE source = :src AND quality_status = :qs "
                        "AND snapshot_date <= :e ORDER BY snapshot_date"
                    ),
                    {"src": QMT_INDUSTRY_SOURCE, "qs": QMT_VALIDATED, "e": end_date},
                ).fetchall()
            except Exception:
                snap_rows = conn.execute(
                    text(
                        f"SELECT {hint}DISTINCT snapshot_date FROM qmt_industry_member_snapshot "
                        "WHERE source = :src AND quality_status = :qs AND industry_type = :itype "
                        "AND snapshot_date <= :e ORDER BY snapshot_date"
                    ),
                    {"src": QMT_INDUSTRY_SOURCE, "qs": QMT_VALIDATED, "itype": SW_LEVEL_ONE, "e": end_date},
                ).fetchall()
            picked_snaps = _select_monthly_snapshots([_date_str(r[0]) for r in snap_rows], start_date)
            existing_snaps = {
                r[0] for r in local_conn.execute("SELECT DISTINCT snapshot_date FROM qmt_industry_member_snapshot")
            }
            missing_snaps = [s for s in picked_snaps if s not in existing_snaps]
            for snap_day in missing_snaps:
                ind_rows = conn.execute(
                    text(
                        f"SELECT {hint}snapshot_date, stock_code, industry_name "
                        "FROM qmt_industry_member_snapshot "
                        "WHERE source = :src AND quality_status = :qs AND industry_type = :itype "
                        "AND snapshot_date = :snap_day"
                    ),
                    {"src": QMT_INDUSTRY_SOURCE, "qs": QMT_VALIDATED, "itype": SW_LEVEL_ONE, "snap_day": snap_day},
                ).fetchall()
                local_conn.executemany(
                    "INSERT OR REPLACE INTO qmt_industry_member_snapshot (snapshot_date, stock_code, industry_name) "
                    "VALUES (?, ?, ?)",
                    [(_date_str(r[0]), str(r[1]).strip().zfill(6), str(r[2])) for r in ind_rows],
                )
                local_conn.commit()

        existing_kline_dates = {
            r[0]
            for r in local_conn.execute(
                "SELECT DISTINCT trade_date FROM sm_stock_kline WHERE trade_date BETWEEN ? AND ?",
                (start_date, end_date),
            )
        }
        missing_dates = [d for d in cal_dates if d not in existing_kline_dates]
        kline_sql = text(
            f"SELECT {hint}trade_date, stock_code, short_name, open, close, high, low, "
            f"pre_close, amount, turnover_ratio "
            f"FROM sm_stock_kline{force_idx} "
            "WHERE k_type = 1 AND adjust_type = 0 AND trade_date >= :d_start AND trade_date <= :d_end"
        )

        step = max(1, int(chunk_days))
        chunks = [missing_dates[i : i + step] for i in range(0, len(missing_dates), step)]
        for idx, batch in enumerate(chunks):
            if max_chunks > 0 and idx >= max_chunks:
                summary["status"] = "PARTIAL_BUDGET"
                summary["chunks_remaining"] = len(chunks) - idx
                break
            if defer_if_locked:
                holder = _announcement_lock_holder(engine)
                if holder is not None:
                    summary["status"] = "DEFERRED_RDS_LOCKED"
                    summary["lock_holder"] = holder
                    summary["chunks_remaining"] = len(chunks) - idx
                    break
            rows = None
            for attempt in (1, 2):
                try:
                    with engine.connect() as conn:
                        rows = conn.execute(
                            kline_sql, {"d_start": batch[0], "d_end": batch[-1]}
                        ).fetchall()
                    break
                except Exception:
                    if attempt == 2:
                        raise
                    time.sleep(1.5)
            batch_set = set(batch)
            to_insert = [
                (
                    _date_str(r[0]),
                    str(r[1]).strip().zfill(6),
                    r[2],
                    r[3],
                    r[4],
                    r[5],
                    r[6],
                    r[7],
                    r[8],
                    r[9],
                )
                for r in (rows or ())
                if _date_str(r[0]) in batch_set
            ]
            local_conn.executemany(
                """
                INSERT OR REPLACE INTO sm_stock_kline
                (trade_date, stock_code, short_name, open, close, high, low, pre_close, amount, turnover_ratio)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                to_insert,
            )
            local_conn.commit()
            summary["chunks_synced"] += 1
            summary["rows_written"] += len(to_insert)
            if sleep_ms > 0 and idx + 1 < len(chunks):
                time.sleep(sleep_ms / 1000.0)

        summary["datasets"] = {
            "si_trade_calendar": _update_meta(local_conn, "si_trade_calendar", "trade_date", "si_trade_calendar"),
            "si_all_code": _update_meta(local_conn, "si_all_code", None, "si_all_code"),
            "sm_stock_kline": _update_meta(local_conn, "sm_stock_kline", "trade_date", "sm_stock_kline"),
            "qmt_industry_member_snapshot": _update_meta(
                local_conn, "qmt_industry_member_snapshot", "snapshot_date", "qmt_industry_member_snapshot"
            ),
        }
        return summary
    finally:
        local_conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Incrementally sync daily research datasets to local SQLite")
    default_end = date.today().isoformat()
    default_start = (date.today() - timedelta(days=300)).isoformat()
    parser.add_argument("--start", default=default_start, help="Start date YYYY-MM-DD (inclusive)")
    parser.add_argument("--end", default=default_end, help="End date YYYY-MM-DD (inclusive)")
    parser.add_argument("--sqlite-path", default=str(DEFAULT_SQLITE_PATH), help="Target local SQLite path")
    parser.add_argument("--chunk-days", type=int, default=2, help="Trading days per RDS query chunk")
    parser.add_argument("--sleep-ms", type=int, default=150, help="Polite delay between RDS chunks (ms)")
    parser.add_argument("--max-chunks", type=int, default=0, help="Optional chunk cap per invocation (0=all)")
    parser.add_argument("--env-file", default="", help="Optional .env file path")
    parser.add_argument("--force", action="store_true", help="Ignore announcement publisher lock check")
    args = parser.parse_args()

    from tools.env_config import create_tool_engine, load_project_env

    load_project_env(args.env_file or None)
    engine = create_tool_engine(connect_args={"connect_timeout": 8, "read_timeout": 45, "write_timeout": 15})
    result = sync_local_research_mirror(
        engine,
        Path(args.sqlite_path),
        start_date=args.start,
        end_date=args.end,
        chunk_days=args.chunk_days,
        sleep_ms=args.sleep_ms,
        defer_if_locked=not args.force,
        max_chunks=args.max_chunks,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
