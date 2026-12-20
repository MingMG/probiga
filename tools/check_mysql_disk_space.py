#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Measure MySQL data-disk usage, daily growth per trading day, and WeCom alerts.

Runs on the Windows host where the production MySQL datadir lives. Stores daily
snapshots zero-DDL inside ``st_strategy_center_config`` under key
``_mysql_disk_monitor`` and sends deduplicated WeCom alerts when remaining
trading days drop below the warning (15d) or critical (10d) threshold.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
import json
import math
import os
from pathlib import Path
import shutil
import socket
import sys
import time
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

SCHEMA = "probiga.mysql-disk-monitor.v1"
CONFIG_KEY = "_mysql_disk_monitor"
SHANGHAI = ZoneInfo("Asia/Shanghai")
DEFAULT_DATADIR = r"E:\MySQL84\Data"
DEFAULT_WARN_DAYS = 15.0
DEFAULT_CRITICAL_DAYS = 10.0
DEFAULT_IMMEDIATE_HOURS = 24.0
DEFAULT_WINDOW_TRADING_DAYS = 10
DEFAULT_RECENT_WINDOW_HOURS = 2.0
DEFAULT_INTERVAL_MINUTES = 30
DEFAULT_FALLBACK_GROWTH_GB = 1.0
MAX_STORED_SNAPSHOTS = 90
MAX_RECENT_SAMPLES = 96
GIB = 1024 ** 3


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def _load_dotenv_bom_safe(env_path: Path | None = None) -> None:
    """Populate missing env vars from .env, handling UTF-8 BOM on Windows."""
    path = env_path or (ROOT / ".env")
    if not path.is_file():
        return
    try:
        content = path.read_text(encoding="utf-8-sig")
    except OSError:
        return
    for raw in content.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in {"'", '"'}:
            val = val[1:-1]
        os.environ.setdefault(key, val)


def _next_scheduled_run(now_dt: datetime, schedule_times: Sequence[str]) -> datetime:
    parsed: list[tuple[int, int]] = []
    for item in schedule_times:
        text_val = str(item or "").strip()
        if not text_val or ":" not in text_val:
            continue
        hh, mm = text_val.split(":", 1)
        parsed.append((int(hh), int(mm)))
    if not parsed:
        parsed = [(8, 40), (19, 0)]
    candidates: list[datetime] = []
    for day_offset in (0, 1):
        day = now_dt.date() + timedelta(days=day_offset)
        for hh, mm in parsed:
            slot = datetime(day.year, day.month, day.day, hh, mm, 0)
            if slot > now_dt:
                candidates.append(slot)
    return min(candidates)


def _acquire_single_instance_mutex(name: str = "Local\\ProBigA.MySQLDiskMonitor") -> Any:
    if os.name != "nt":
        return None
    import ctypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    handle = kernel32.CreateMutexW(None, False, name)
    if not handle:
        return None
    if ctypes.get_last_error() == 183:  # ERROR_ALREADY_EXISTS
        kernel32.CloseHandle(handle)
        raise SystemExit(0)
    return handle


def _round3(value: float) -> float:
    return round(float(value), 3)


def resolve_mysql_datadir(engine: Engine, explicit: str | None = None) -> str:
    if explicit:
        return str(explicit).strip()
    try:
        with engine.connect() as conn:
            row = conn.execute(text("SELECT @@datadir")).scalar()
        if row:
            return str(row).strip()
    except Exception:
        pass
    return DEFAULT_DATADIR


def collect_disk_usage(datadir: str) -> dict[str, Any]:
    target = Path(datadir)
    probe = target if target.exists() else Path(target.anchor or ".")
    usage = shutil.disk_usage(probe)
    drives: dict[str, dict[str, float]] = {}
    if os.name == "nt":
        for letter in ("C", "D", "E", "F"):
            root = Path(f"{letter}:\\")
            if root.exists():
                try:
                    u = shutil.disk_usage(root)
                    drives[letter] = {
                        "total_gb": _round3(u.total / GIB),
                        "used_gb": _round3(u.used / GIB),
                        "free_gb": _round3(u.free / GIB),
                    }
                except OSError:
                    continue
    return {
        "datadir": str(datadir),
        "probe_path": str(probe),
        "drive_total_gb": _round3(usage.total / GIB),
        "drive_used_gb": _round3(usage.used / GIB),
        "drive_free_gb": _round3(usage.free / GIB),
        "drives": drives,
    }


def collect_mysql_table_stats(engine: Engine, *, top_n: int = 15) -> dict[str, Any]:
    schemas: dict[str, float] = {}
    top_tables: list[dict[str, Any]] = []
    if engine.dialect.name != "mysql":
        return {"mysql_total_gb": 0.0, "schemas_gb": schemas, "top_tables": top_tables}
    with engine.connect() as conn:
        schema_rows = conn.execute(
            text(
                """
                SELECT table_schema AS schema_name,
                       ROUND(SUM(data_length + index_length) / 1024 / 1024 / 1024, 3) AS total_gb
                  FROM information_schema.tables
                 WHERE table_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
                 GROUP BY table_schema
                 ORDER BY total_gb DESC
                """
            )
        ).fetchall()
        for row in schema_rows:
            schemas[str(row[0])] = _round3(float(row[1] or 0.0))
        table_rows = conn.execute(
            text(
                f"""
                SELECT table_schema AS schema_name,
                       table_name AS tbl_name,
                       table_rows AS row_count,
                       ROUND((data_length + index_length) / 1024 / 1024 / 1024, 3) AS total_gb
                  FROM information_schema.tables
                 WHERE table_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
                 ORDER BY (data_length + index_length) DESC
                 LIMIT {int(max(1, top_n))}
                """
            )
        ).fetchall()
        for row in table_rows:
            top_tables.append(
                {
                    "schema": str(row[0]),
                    "table": str(row[1]),
                    "rows": int(row[2] or 0),
                    "total_gb": _round3(float(row[3] or 0.0)),
                }
            )
    return {
        "mysql_total_gb": _round3(sum(schemas.values())),
        "schemas_gb": schemas,
        "top_tables": top_tables,
    }


def load_trading_dates(engine: Engine, start: date, end: date) -> list[date]:
    """Return sorted A-share open trading dates in [start, end]."""
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT trade_date
                      FROM si_trade_calendar
                     WHERE trade_date >= :start_date
                       AND trade_date <= :end_date
                       AND trade_status = 1
                     ORDER BY trade_date ASC
                    """
                ),
                {"start_date": start.isoformat(), "end_date": end.isoformat()},
            ).scalars().all()
        result: list[date] = []
        for item in rows:
            if isinstance(item, datetime):
                result.append(item.date())
            elif isinstance(item, date):
                result.append(item)
            else:
                result.append(date.fromisoformat(str(item)[:10]))
        if result:
            return result
    except Exception:
        pass
    # Fallback weekday approximation only when si_trade_calendar is unavailable.
    cur = start
    fallback: list[date] = []
    while cur <= end:
        if cur.weekday() < 5:
            fallback.append(cur)
        cur += timedelta(days=1)
    return fallback


def _count_trading_days_between(
    start_day: date,
    end_day: date,
    trading_dates: Sequence[date],
) -> int:
    """Count open trading days in (start_day, end_day]."""
    if end_day <= start_day:
        return 0
    return sum(1 for d in trading_dates if start_day < d <= end_day)


def project_full_date(
    today: date,
    remaining_trading_days: float,
    future_trading_dates: Sequence[date],
) -> date:
    """Project the date when disk runs out given remaining trading days."""
    steps = max(0, int(math.floor(remaining_trading_days)))
    if steps == 0:
        return today
    future = [d for d in future_trading_dates if d > today]
    if steps <= len(future):
        return future[steps - 1]
    base_date = future[-1] if future else today
    extra_td = steps - len(future)
    extra_calendar = int(math.ceil(extra_td * 7.0 / 5.0))
    return base_date + timedelta(days=extra_calendar)


def _parse_measured_at(value: object) -> datetime | None:
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        return datetime.fromisoformat(raw[:19])
    except ValueError:
        return None


def upsert_recent_sample(
    samples: Sequence[Mapping[str, Any]],
    snapshot: Mapping[str, Any],
    *,
    max_samples: int = MAX_RECENT_SAMPLES,
    max_age_hours: float = 48.0,
) -> list[dict[str, Any]]:
    """Keep a bounded rolling buffer of timestamped samples for short-window burn-rate detection."""
    by_ts: dict[str, dict[str, Any]] = {}
    for item in samples:
        ts = _parse_measured_at(item.get("measured_at"))
        if ts is None:
            continue
        key = ts.strftime("%Y-%m-%d %H:%M:%S")
        by_ts[key] = {
            "measured_at": key,
            "drive_free_gb": _round3(float(item.get("drive_free_gb") or 0.0)),
            "mysql_total_gb": _round3(float(item.get("mysql_total_gb") or 0.0)),
        }
    snap_ts = _parse_measured_at(snapshot.get("measured_at"))
    if snap_ts is not None:
        key = snap_ts.strftime("%Y-%m-%d %H:%M:%S")
        by_ts[key] = {
            "measured_at": key,
            "drive_free_gb": _round3(float(snapshot.get("drive_free_gb") or 0.0)),
            "mysql_total_gb": _round3(float(snapshot.get("mysql_total_gb") or 0.0)),
        }
    ordered = [by_ts[k] for k in sorted(by_ts)]
    if ordered and max_age_hours > 0:
        latest_ts = _parse_measured_at(ordered[-1]["measured_at"])
        if latest_ts is not None:
            cutoff = latest_ts - timedelta(hours=float(max_age_hours))
            ordered = [
                item for item in ordered
                if (_parse_measured_at(item["measured_at"]) or cutoff) >= cutoff
            ]
    return ordered[-max(2, int(max_samples)):]


def _recent_burn_rate(
    recent_samples: Sequence[Mapping[str, Any]] | None,
    *,
    window_hours: float = DEFAULT_RECENT_WINDOW_HOURS,
    min_elapsed_minutes: float = 15.0,
) -> dict[str, Any]:
    """Estimate short-window hourly/24h disk burn rate over roughly the last 2 hours."""
    parsed: list[tuple[datetime, Mapping[str, Any]]] = []
    for item in recent_samples or ():
        ts = _parse_measured_at(item.get("measured_at"))
        if ts is not None:
            parsed.append((ts, item))
    parsed.sort(key=lambda pair: pair[0])
    if len(parsed) < 2:
        return {"available": False, "hourly_growth_gb": 0.0, "daily_growth_gb": 0.0}
    latest_ts, latest = parsed[-1]
    min_sec = max(60.0, float(min_elapsed_minutes) * 60.0)
    target_sec = max(min_sec, float(window_hours) * 3600.0)
    max_sec = max(target_sec * 2.5, target_sec + 3600.0)
    candidates = [
        (ts, item, (latest_ts - ts).total_seconds())
        for ts, item in parsed[:-1]
        if min_sec <= (latest_ts - ts).total_seconds() <= max_sec
    ]
    if not candidates:
        return {"available": False, "hourly_growth_gb": 0.0, "daily_growth_gb": 0.0}
    # Prefer the sample closest to the configured 2h lookback window.
    ref_ts, ref, elapsed_sec = min(candidates, key=lambda row: abs(row[2] - target_sec))
    elapsed_hours = elapsed_sec / 3600.0
    free_drop = float(ref.get("drive_free_gb") or 0.0) - float(latest.get("drive_free_gb") or 0.0)
    mysql_growth = float(latest.get("mysql_total_gb") or 0.0) - float(ref.get("mysql_total_gb") or 0.0)
    burn_gb = max(free_drop, mysql_growth, 0.0)
    hourly_gb = burn_gb / elapsed_hours if elapsed_hours > 0 else 0.0
    return {
        "available": True,
        "from_at": ref_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "to_at": latest_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "elapsed_hours": _round3(elapsed_hours),
        "burn_gb": _round3(burn_gb),
        "hourly_growth_gb": _round3(hourly_gb),
        "daily_growth_gb": _round3(hourly_gb * 24.0),
    }


def evaluate_disk_runway(
    snapshots: Sequence[Mapping[str, Any]],
    *,
    trading_dates: Sequence[date],
    recent_samples: Sequence[Mapping[str, Any]] | None = None,
    warn_days: float = DEFAULT_WARN_DAYS,
    critical_days: float = DEFAULT_CRITICAL_DAYS,
    immediate_hours: float = DEFAULT_IMMEDIATE_HOURS,
    window_trading_days: int = DEFAULT_WINDOW_TRADING_DAYS,
    recent_window_hours: float = DEFAULT_RECENT_WINDOW_HOURS,
    fallback_growth_gb: float = DEFAULT_FALLBACK_GROWTH_GB,
) -> dict[str, Any]:
    """Compute pessimistic disk runway from both daily average and recent-2h burn rate."""
    if not snapshots:
        raise ValueError("at least one disk snapshot is required")
    ordered = sorted(snapshots, key=lambda item: str(item["date"]))
    latest = ordered[-1]
    latest_day = date.fromisoformat(str(latest["date"])[:10])
    free_gb = max(0.0, float(latest["drive_free_gb"]))

    intervals: list[dict[str, Any]] = []
    for prev, curr in zip(ordered, ordered[1:]):
        prev_day = date.fromisoformat(str(prev["date"])[:10])
        curr_day = date.fromisoformat(str(curr["date"])[:10])
        td = _count_trading_days_between(prev_day, curr_day, trading_dates)
        if td <= 0:
            continue
        free_drop = float(prev["drive_free_gb"]) - float(curr["drive_free_gb"])
        mysql_growth = float(curr.get("mysql_total_gb") or 0.0) - float(prev.get("mysql_total_gb") or 0.0)
        if free_drop > 0.0:
            growth_gb = free_drop
            metric = "drive_free_drop"
        elif mysql_growth > 0.0:
            growth_gb = mysql_growth
            metric = "mysql_logical_growth"
        else:
            continue
        intervals.append(
            {
                "from_date": prev_day.isoformat(),
                "to_date": curr_day.isoformat(),
                "trading_days": td,
                "growth_gb": _round3(growth_gb),
                "daily_gb": _round3(growth_gb / td),
                "metric": metric,
            }
        )

    selected: list[dict[str, Any]] = []
    accumulated_td = 0
    for item in reversed(intervals):
        selected.append(item)
        accumulated_td += int(item["trading_days"])
        if accumulated_td >= max(1, int(window_trading_days)):
            break
    selected.reverse()

    if selected and accumulated_td > 0:
        total_growth = sum(float(item["growth_gb"]) for item in selected)
        daily_avg_growth_gb = max(0.001, total_growth / accumulated_td)
        growth_source = "measured"
        growth_note = f"基于最近 {accumulated_td} 个交易日实测（{len(selected)} 个观测区间）"
    else:
        daily_avg_growth_gb = max(0.001, float(fallback_growth_gb))
        growth_source = "conservative_fallback"
        growth_note = (
            f"实测交易日样本不足（已记录 {len(ordered)} 天，有效增量区间 0 个），"
            f"暂按保守估算 {daily_avg_growth_gb:.2f} GB/交易日"
        )

    daily_avg_remaining_days = free_gb / daily_avg_growth_gb
    daily_avg_remaining_hours = daily_avg_remaining_days * 24.0

    recent_2h = _recent_burn_rate(recent_samples, window_hours=recent_window_hours)
    recent_2h_remaining_hours: float | None = None
    recent_2h_remaining_days: float | None = None
    if recent_2h.get("available") and float(recent_2h.get("hourly_growth_gb") or 0.0) > 0.0:
        recent_2h_remaining_hours = free_gb / float(recent_2h["hourly_growth_gb"])
        recent_2h_remaining_days = recent_2h_remaining_hours / 24.0

    if recent_2h_remaining_days is not None and recent_2h_remaining_days < daily_avg_remaining_days:
        remaining_days = recent_2h_remaining_days
        remaining_hours = recent_2h_remaining_hours
        effective_daily_growth_gb = float(recent_2h["daily_growth_gb"])
        pessimistic_source = "recent_2h"
        growth_note = (
            f"按更悲观的近2小时增速 {recent_2h['hourly_growth_gb']:.3f} GB/h"
            f"（折合 {effective_daily_growth_gb:.2f} GB/日；日均 {daily_avg_growth_gb:.3f} GB/交易日）"
        )
    else:
        remaining_days = daily_avg_remaining_days
        remaining_hours = daily_avg_remaining_hours
        effective_daily_growth_gb = daily_avg_growth_gb
        pessimistic_source = "daily_avg"

    full_date = project_full_date(latest_day, remaining_days, trading_dates)

    if remaining_hours < immediate_hours:
        level = "IMMEDIATE"
    elif remaining_days < critical_days:
        level = "CRITICAL"
    elif remaining_days < warn_days:
        level = "WARNING"
    else:
        level = "OK"

    return {
        "schema": SCHEMA,
        "as_of_date": latest_day.isoformat(),
        "datadir": str(latest.get("datadir") or DEFAULT_DATADIR),
        "drive_total_gb": _round3(float(latest.get("drive_total_gb") or 0.0)),
        "drive_used_gb": _round3(float(latest.get("drive_used_gb") or 0.0)),
        "drive_free_gb": _round3(free_gb),
        "mysql_total_gb": _round3(float(latest.get("mysql_total_gb") or 0.0)),
        "schemas_gb": dict(latest.get("schemas_gb") or {}),
        "top_tables": list(latest.get("top_tables") or []),
        "daily_growth_gb": _round3(effective_daily_growth_gb),
        "daily_avg_growth_gb": _round3(daily_avg_growth_gb),
        "daily_avg_remaining_days": round(daily_avg_remaining_days, 1),
        "recent_2h": recent_2h,
        "recent_2h_remaining_days": round(recent_2h_remaining_days, 2) if recent_2h_remaining_days is not None else None,
        "recent_2h_remaining_hours": round(recent_2h_remaining_hours, 1) if recent_2h_remaining_hours is not None else None,
        "pessimistic_source": pessimistic_source,
        "growth_source": growth_source,
        "growth_note": growth_note,
        "measured_trading_days": accumulated_td,
        "measured_intervals": selected,
        "remaining_trading_days": round(remaining_days, 1),
        "remaining_hours": round(remaining_hours, 1),
        "estimated_full_date": full_date.isoformat(),
        "warn_days": float(warn_days),
        "critical_days": float(critical_days),
        "immediate_hours": float(immediate_hours),
        "status": level,
        "snapshot_count": len(ordered),
    }


def render_disk_alert_markdown(
    evaluation: Mapping[str, Any],
    *,
    host_name: str,
    observed_at: str,
) -> str:
    status = str(evaluation["status"]).upper()
    if status == "IMMEDIATE":
        label = "立即告警（不足24小时）"
        headline = f"## MySQL 数据盘空间{label}｜剩余约 {evaluation['remaining_hours']:.1f} 小时\n\n"
    elif status == "CRITICAL":
        label = "紧急告警"
        headline = f"## MySQL 数据盘空间{label}｜剩余约 {evaluation['remaining_trading_days']:.1f} 天\n\n"
    else:
        label = "预警通知"
        headline = f"## MySQL 数据盘空间{label}｜剩余约 {evaluation['remaining_trading_days']:.1f} 天\n\n"
    top_lines = []
    for item in list(evaluation.get("top_tables") or [])[:5]:
        top_lines.append(
            f"  - `{item['schema']}.{item['table']}`：`{item['total_gb']:.2f} GB`"
        )
    top_block = "\n".join(top_lines) if top_lines else "  - (无表统计)"
    recent = evaluation.get("recent_2h") or {}
    recent_line = (
        f"`{recent.get('hourly_growth_gb', 0.0):.3f} GB/h`（折合 `{recent.get('daily_growth_gb', 0.0):.2f} GB/日`，窗口 `{recent.get('elapsed_hours', 0.0):.2f}h`）"
        if recent.get("available")
        else "样本积累中"
    )
    return (
        headline
        + f"- **告警级别**：`{status}`（立即阈值 `< {evaluation.get('immediate_hours', DEFAULT_IMMEDIATE_HOURS):.0f}h`，紧急 `< {evaluation['critical_days']:.0f}` 天，预警 `< {evaluation['warn_days']:.0f}` 天）\n"
        + f"- **当前剩余空间**：`{evaluation['drive_free_gb']:.2f} GB` / 总容量 `{evaluation['drive_total_gb']:.2f} GB`（目录 `{evaluation['datadir']}`）\n"
        + f"- **采信增速（更悲观）**：`{evaluation['daily_growth_gb']:.3f} GB/日`（{evaluation['growth_note']}）\n"
        + f"- **近2小时增速**：{recent_line}｜**日均增速**：`{evaluation.get('daily_avg_growth_gb', evaluation['daily_growth_gb']):.3f} GB/交易日`\n"
        + f"- **预计写满**：`{evaluation['estimated_full_date']}`（约 `{evaluation['remaining_trading_days']:.1f}` 天 / `{evaluation.get('remaining_hours', evaluation['remaining_trading_days'] * 24.0):.1f}` 小时）\n"
        + f"- **数据库逻辑总量**：`{evaluation['mysql_total_gb']:.2f} GB`\n"
        + f"- **主机与检测时间**：`{host_name}` · `{observed_at}`\n"
        + f"- **Top 5 占用表**：\n{top_block}"
    )


def load_monitor_state(engine: Engine) -> dict[str, Any]:
    with engine.connect() as conn:
        raw = conn.execute(
            text(
                "SELECT config_json FROM st_strategy_center_config "
                "WHERE strategy_key = :key LIMIT 1"
            ),
            {"key": CONFIG_KEY},
        ).scalar()
    if not raw:
        return {"schema": SCHEMA, "snapshots": []}
    try:
        parsed = json.loads(str(raw))
    except Exception:
        return {"schema": SCHEMA, "snapshots": []}
    if not isinstance(parsed, dict):
        return {"schema": SCHEMA, "snapshots": []}
    snapshots = parsed.get("snapshots")
    if not isinstance(snapshots, list):
        parsed["snapshots"] = []
    return parsed


def save_monitor_state(engine: Engine, state: Mapping[str, Any]) -> None:
    payload = json.dumps(state, ensure_ascii=False, separators=(",", ":"))
    with engine.begin() as conn:
        exists = conn.execute(
            text(
                "SELECT 1 FROM st_strategy_center_config "
                "WHERE strategy_key = :key LIMIT 1"
            ),
            {"key": CONFIG_KEY},
        ).scalar()
        if exists:
            conn.execute(
                text(
                    "UPDATE st_strategy_center_config "
                    "SET config_json = :payload, version = version + 1, "
                    "updated_by = :updated_by, updated_at = :updated_at "
                    "WHERE strategy_key = :key"
                ),
                {
                    "key": CONFIG_KEY,
                    "payload": payload,
                    "updated_by": "mysql_disk_monitor",
                    "updated_at": _now_shanghai(),
                },
            )
        else:
            conn.execute(
                text(
                    "INSERT INTO st_strategy_center_config "
                    "(strategy_key, enabled, base_weight, config_json, version, updated_by, updated_at) "
                    "VALUES (:key, 0, 0.0000, :payload, 1, :updated_by, :updated_at)"
                ),
                {
                    "key": CONFIG_KEY,
                    "payload": payload,
                    "updated_by": "mysql_disk_monitor",
                    "updated_at": _now_shanghai(),
                },
            )


def upsert_daily_snapshot(
    snapshots: Sequence[Mapping[str, Any]],
    snapshot: Mapping[str, Any],
    *,
    max_days: int = MAX_STORED_SNAPSHOTS,
) -> list[dict[str, Any]]:
    by_date = {str(item["date"])[:10]: dict(item) for item in snapshots if item.get("date")}
    by_date[str(snapshot["date"])[:10]] = dict(snapshot)
    ordered = [by_date[k] for k in sorted(by_date)]
    return ordered[-max_days:]


def send_disk_alert_if_needed(
    engine: Engine,
    evaluation: Mapping[str, Any],
    *,
    host_name: str,
    observed_at: str,
    no_notify: bool = False,
) -> dict[str, Any]:
    status = str(evaluation["status"]).upper()
    if status not in {"WARNING", "CRITICAL", "IMMEDIATE"}:
        return {"status": "NOT_NEEDED", "reason": "disk_runway_ok"}
    if no_notify:
        return {"status": "SKIPPED", "reason": "no_notify"}

    from integrations.wecom.delivery import deliver_markdown
    from server.common.config import get_wecom_webhook

    webhook_kind = "collection_alert"
    webhook = get_wecom_webhook("collection_alert", required=False)
    if not webhook:
        webhook_kind = "briefing"
        webhook = get_wecom_webhook("briefing", required=False)
    if not webhook:
        return {"status": "SKIPPED", "reason": "webhook_unconfigured"}

    day = str(evaluation["as_of_date"])[:10]
    message = render_disk_alert_markdown(
        evaluation, host_name=host_name, observed_at=observed_at
    )
    if status == "IMMEDIATE":
        hour_bucket = str(observed_at or "")[11:13] or "00"
        key = f"mysql-disk-alert:{day}:{hour_bucket}:immediate"
    else:
        key = f"mysql-disk-alert:{day}:{status.lower()}"
    delivery = deliver_markdown(
        webhook,
        message,
        engine=engine,
        delivery_kind="mysql_disk_alert",
        webhook_kind=webhook_kind,
        title=f"## MySQL 数据盘空间告警｜{status}",
        timeout=8.0,
        idempotency_key=key,
    )
    return {
        "status": "DELIVERED",
        "webhook_kind": webhook_kind,
        "delivery_id": delivery.delivery_id,
        "idempotent_replay": delivery.idempotent_replay,
    }


def _default_receipt_path() -> Path:
    program_data = str(os.environ.get("ProgramData") or "").strip()
    if os.name == "nt" and program_data:
        candidate = Path(program_data) / "ProBigA" / "scheduler"
        if candidate.is_dir():
            return candidate / "mysql-disk-monitor-latest.json"
    return ROOT / "logs" / "mysql-disk-monitor-latest.json"


def run_disk_check(
    engine: Engine,
    *,
    datadir: str | None = None,
    warn_days: float = DEFAULT_WARN_DAYS,
    critical_days: float = DEFAULT_CRITICAL_DAYS,
    immediate_hours: float = DEFAULT_IMMEDIATE_HOURS,
    window_trading_days: int = DEFAULT_WINDOW_TRADING_DAYS,
    recent_window_hours: float = DEFAULT_RECENT_WINDOW_HOURS,
    fallback_growth_gb: float = DEFAULT_FALLBACK_GROWTH_GB,
    persist: bool = True,
    no_notify: bool = False,
    receipt_path: Path | None = None,
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    current = now_dt or _now_shanghai()
    today = current.date()
    observed_at = current.strftime("%Y-%m-%d %H:%M:%S")
    host_name = socket.gethostname()

    resolved_dir = resolve_mysql_datadir(engine, datadir)
    disk = collect_disk_usage(resolved_dir)
    tables = collect_mysql_table_stats(engine)
    snapshot = {
        "date": today.isoformat(),
        "measured_at": observed_at,
        "host_name": host_name,
        "datadir": disk["datadir"],
        "drive_total_gb": disk["drive_total_gb"],
        "drive_used_gb": disk["drive_used_gb"],
        "drive_free_gb": disk["drive_free_gb"],
        "drives": disk["drives"],
        "mysql_total_gb": tables["mysql_total_gb"],
        "schemas_gb": tables["schemas_gb"],
        "top_tables": tables["top_tables"],
    }

    prior_state = load_monitor_state(engine)
    snapshots = upsert_daily_snapshot(prior_state.get("snapshots") or [], snapshot)
    recent_samples = upsert_recent_sample(prior_state.get("recent_samples") or [], snapshot)
    earliest = date.fromisoformat(str(snapshots[0]["date"])[:10])
    horizon_end = today + timedelta(days=365)
    trading_dates = load_trading_dates(engine, earliest, horizon_end)

    evaluation = evaluate_disk_runway(
        snapshots,
        trading_dates=trading_dates,
        recent_samples=recent_samples,
        warn_days=warn_days,
        critical_days=critical_days,
        immediate_hours=immediate_hours,
        window_trading_days=window_trading_days,
        recent_window_hours=recent_window_hours,
        fallback_growth_gb=fallback_growth_gb,
    )
    notification = send_disk_alert_if_needed(
        engine,
        evaluation,
        host_name=host_name,
        observed_at=observed_at,
        no_notify=no_notify,
    )
    report = {
        **evaluation,
        "host_name": host_name,
        "observed_at": observed_at,
        "drives": disk["drives"],
        "notification": notification,
    }
    if persist:
        save_monitor_state(
            engine,
            {
                "schema": SCHEMA,
                "updated_at": observed_at,
                "latest": report,
                "snapshots": snapshots,
                "recent_samples": recent_samples,
            },
        )
    target_receipt = receipt_path or _default_receipt_path()
    try:
        target_receipt.parent.mkdir(parents=True, exist_ok=True)
        tmp = target_receipt.with_suffix(".tmp")
        tmp.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(target_receipt)
        report["receipt_path"] = str(target_receipt)
    except OSError:
        pass
    return report


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check MySQL datadir disk runway and alert via WeCom.")
    parser.add_argument("--datadir", default=None, help="Override MySQL datadir path.")
    parser.add_argument("--warn-days", type=float, default=DEFAULT_WARN_DAYS)
    parser.add_argument("--critical-days", type=float, default=DEFAULT_CRITICAL_DAYS)
    parser.add_argument("--immediate-hours", type=float, default=DEFAULT_IMMEDIATE_HOURS)
    parser.add_argument("--window-trading-days", type=int, default=DEFAULT_WINDOW_TRADING_DAYS)
    parser.add_argument("--recent-window-hours", type=float, default=DEFAULT_RECENT_WINDOW_HOURS)
    parser.add_argument("--fallback-gb", type=float, default=DEFAULT_FALLBACK_GROWTH_GB)
    parser.add_argument("--no-notify", action="store_true")
    parser.add_argument("--no-persist", action="store_true")
    parser.add_argument("--receipt-path", default=None)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--daemon", action="store_true", help="Run continuously on a periodic interval (default 30m).")
    parser.add_argument("--interval-minutes", type=int, default=DEFAULT_INTERVAL_MINUTES, help="Check interval in minutes in daemon mode (default 30).")
    parser.add_argument("--schedule", default="", help="Optional comma-separated HH:MM Shanghai run times instead of interval.")
    args = parser.parse_args(argv)

    _load_dotenv_bom_safe()

    from server.common.config import get_mysql_url
    from server.common.engine_factory import create_pooled_engine

    def _run_once() -> dict[str, Any]:
        engine = create_pooled_engine(get_mysql_url(required=True), future=True)
        try:
            return run_disk_check(
                engine,
                datadir=args.datadir,
                warn_days=args.warn_days,
                critical_days=args.critical_days,
                immediate_hours=args.immediate_hours,
                window_trading_days=args.window_trading_days,
                recent_window_hours=args.recent_window_hours,
                fallback_growth_gb=args.fallback_gb,
                persist=not args.no_persist,
                no_notify=args.no_notify,
                receipt_path=Path(args.receipt_path) if args.receipt_path else None,
            )
        finally:
            engine.dispose()

    if args.daemon:
        _mutex = _acquire_single_instance_mutex()
        slots = [s.strip() for s in str(args.schedule).split(",") if s.strip()]
        interval_sec = max(60, int(args.interval_minutes) * 60)
        try:
            _run_once()
        except Exception:
            pass
        if slots:
            while True:
                nxt = _next_scheduled_run(_now_shanghai(), slots)
                sleep_sec = max(5.0, (nxt - _now_shanghai()).total_seconds())
                time.sleep(min(sleep_sec, 300.0))
                if _now_shanghai() >= nxt:
                    try:
                        _run_once()
                    except Exception:
                        pass
                    time.sleep(65.0)
        else:
            while True:
                deadline = time.monotonic() + interval_sec
                while time.monotonic() < deadline:
                    time.sleep(min(60.0, max(1.0, deadline - time.monotonic())))
                try:
                    _run_once()
                except Exception:
                    pass
        return 0

    report = _run_once()
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(
            f"[{report['status']}] free={report['drive_free_gb']:.2f}GB "
            f"growth={report['daily_growth_gb']:.3f}GB/td({report['growth_source']}) "
            f"runway={report['remaining_trading_days']:.1f}td "
            f"full_date={report['estimated_full_date']} "
            f"notify={report['notification']['status']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
