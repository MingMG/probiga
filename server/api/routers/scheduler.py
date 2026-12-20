# -*- coding: utf-8 -*-
"""定时任务管理 API"""
from collections import OrderedDict
import copy
import json
import os
import re
import subprocess
import sys
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path

from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import text

from server.api.routers._engine import get_engine
from server.common.scheduler_tasks import update_scheduler_task
from server.common.scheduler_task_retirement import is_retired_provider_task
from server.common.daily_delivery_control import read_daily_delivery
from server.common.release_data_readiness_contract import (
    MANUAL_SCHEDULER_RUN_FORBIDDEN_TASK_TYPES,
)
from server.common.sql_reader import read_sql_rows
from server.api.scheduler_runtime import (
    activate_persisted_analysis_pool,
    launch_scheduler_task,
    read_release_analysis_recovery_status,
    request_release_analysis_recovery,
    read_scheduler_heartbeat,
    request_stop_owned_scheduler_task,
    release_analysis_recovery_readiness,
    scheduler_task_owned_by_current_host,
    scheduler_runtime_info,
    strategy_governance_task_block_reason,
)

router = APIRouter(tags=["scheduler"])
_QUALITY_CACHE_TTL_SECONDS = 300
_QUALITY_REALTIME_CACHE_TTL_SECONDS = 60
_QUALITY_CACHE_MAX_ENTRIES = 32
_quality_cache_lock = threading.Lock()
_quality_cache: OrderedDict[tuple[str, bool, bool], tuple[float, dict]] = OrderedDict()
_CRON_TIME_RE = re.compile(r"^(?:[01]\d|2[0-3]):[0-5]\d(?:,(?:[01]\d|2[0-3]):[0-5]\d)*$")
_DATE_PARAM_RE = re.compile(r"^(?:|today|latest|yesterday|prev_trade_day|\d{4}-\d{2}-\d{2}|\d{1,3})$", re.IGNORECASE)

def _read_sql(sql: str, params: dict = None) -> list[dict]:
    return read_sql_rows(get_engine(), sql, params, context="scheduler")


def _coerce_datetime(value):
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.strptime(str(value)[:19], "%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def _next_run_at(row: dict, now: datetime) -> str:
    interval_minutes = int(row.get("interval_minutes") or 0)
    if interval_minutes > 0:
        ref_time = _coerce_datetime(row.get("last_triggered_at")) or _coerce_datetime(row.get("last_run_at"))
        if not ref_time:
            return now.strftime("%Y-%m-%d %H:%M")
        next_dt = ref_time + timedelta(minutes=interval_minutes)
        if next_dt <= now:
            next_dt = now
        return next_dt.strftime("%Y-%m-%d %H:%M")

    cron_time = str(row.get("cron_time") or "17:10").strip()
    try:
        h, m = cron_time.split(":")
        next_dt = datetime(now.year, now.month, now.day, int(h), int(m))
        if next_dt <= now:
            next_dt += timedelta(days=1)
        return next_dt.strftime("%Y-%m-%d %H:%M")
    except Exception:
        return ""


def _runtime_payload() -> dict:
    info = scheduler_runtime_info()
    heartbeat = read_scheduler_heartbeat()
    poll_seconds = int(info.get("scheduler_poll_seconds") or 60)
    heartbeat_age = None
    if heartbeat and heartbeat.get("heartbeat_age_seconds") is not None:
        try:
            heartbeat_age = int(heartbeat["heartbeat_age_seconds"])
        except Exception:
            heartbeat_age = None
    daemon_online = bool(heartbeat and heartbeat_age is not None and heartbeat_age <= max(180, poll_seconds * 3))
    embedded_enabled = bool(info.get("embedded_scheduler_enabled"))
    embedded_running = bool(info.get("embedded_scheduler_running"))

    if embedded_enabled and embedded_running:
        status_text = "内嵌调度运行中：重启 API 会中断定时任务，建议改用独立调度进程。"
    elif daemon_online:
        status_text = "独立调度进程在线：重启 API 服务不会中断定时任务。"
    elif embedded_enabled:
        status_text = "内嵌调度已开启但未检测到运行线程，请检查 API 启动状态。"
    else:
        status_text = "内嵌调度已关闭，但未检测到独立调度心跳，请单独启动调度进程。"

    return {
        **info,
        "standalone_scheduler_online": daemon_online,
        "api_restart_safe": bool((not embedded_enabled) and daemon_online),
        "scheduler_daemon_command": "python tools/run_scheduler_daemon.py",
        "status_text": status_text,
        "heartbeat": heartbeat,
    }


def _table_exists_conn(conn, table_name: str) -> bool:
    value = conn.execute(
        text(
            """
            SELECT COUNT(*)
            FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = :table_name
            """
        ),
        {"table_name": table_name},
    ).scalar()
    return bool(value)


def _quality_overall(checks: list[dict]) -> str:
    statuses = [str(item.get("status") or "").upper() for item in checks]
    return "FAIL" if "FAIL" in statuses else "WARN" if "WARN" in statuses else "PASS"


def _scheduler_quality_fast(engine, trade_date: str | None = None, include_realtime: bool = False) -> dict:
    generated_at = datetime.now().isoformat(timespec="seconds")
    checks: list[dict] = []
    with engine.connect() as conn:
        latest_trade_date = conn.execute(
            text(
                """
                SELECT trade_date
                FROM sm_stock_kline
                WHERE k_type = 1 AND adjust_type = 0
                ORDER BY trade_date DESC
                LIMIT 1
                """
            )
        ).scalar()
        resolved_trade_date = (trade_date or str(latest_trade_date or "")[:10]).strip()
        checks.append(
            {
                "name": "latest_trade_date",
                "status": "PASS" if resolved_trade_date else "FAIL",
                "message": f"最新日K交易日 {resolved_trade_date or '-'}",
                "details": {"trade_date": resolved_trade_date},
            }
        )

        scheduler_rows = conn.execute(
            text(
                """
                SELECT task_name, task_type, last_run_status, last_run_at,
                       TIMESTAMPDIFF(MINUTE, last_run_at, NOW()) AS age_minutes
                FROM st_scheduled_tasks
                WHERE enabled = 1
                  AND (
                    COALESCE(last_run_status, '') IN ('failed', 'timeout', 'stopped')
                    OR (last_run_status = 'running'
                        AND (last_run_at IS NULL OR last_run_at < NOW() - INTERVAL 30 MINUTE))
                  )
                ORDER BY last_run_at DESC
                LIMIT 10
                """
            )
        ).mappings().all()
        bad_tasks = [dict(row) for row in scheduler_rows]
        checks.append(
            {
                "name": "scheduler_health",
                "status": "WARN" if bad_tasks else "PASS",
                "message": "调度任务状态正常" if not bad_tasks else f"调度异常任务 {len(bad_tasks)} 个",
                "details": {"bad_tasks": bad_tasks},
            }
        )

        coverage_rows: list[dict] = []
        if _table_exists_conn(conn, "sys_data_coverage"):
            coverage_rows = [
                dict(row)
                for row in conn.execute(
                    text(
                        """
                        SELECT c.dataset, c.trade_date, c.expected_count, c.actual_count,
                               c.missing_count, c.coverage_ratio, c.status, c.checked_at
                        FROM sys_data_coverage c
                        JOIN (
                            SELECT dataset, MAX(trade_date) AS trade_date
                            FROM sys_data_coverage
                            WHERE provider = 'gj_qmt'
                            GROUP BY dataset
                        ) latest
                          ON latest.dataset = c.dataset AND latest.trade_date = c.trade_date
                        WHERE c.provider = 'gj_qmt'
                        ORDER BY c.trade_date DESC, c.dataset
                        """
                    )
                ).mappings().all()
            ]
        coverage_statuses = {str(row.get("status") or "").upper() for row in coverage_rows}
        coverage_status = (
            "FAIL" if "FAIL" in coverage_statuses else "WARN" if "WARN" in coverage_statuses else "PASS"
        ) if coverage_rows else "WARN"

        gap_rows: list[dict] = []
        deferred_gap_rows: list[dict] = []
        if _table_exists_conn(conn, "sys_data_gap"):
            gap_rows = [
                dict(row)
                for row in conn.execute(
                    text(
                        """
                        SELECT dataset, COUNT(*) AS pending_count, MAX(gap_start) AS latest_gap_start
                        FROM sys_data_gap
                        WHERE provider = 'gj_qmt'
                          AND status IN ('PENDING', 'RETRYING')
                          AND COALESCE(reason, '') <> 'coverage_below_threshold_history_backfill_deferred'
                        GROUP BY dataset
                        ORDER BY latest_gap_start DESC
                        """
                    )
                ).mappings().all()
            ]
            deferred_gap_rows = [
                dict(row)
                for row in conn.execute(
                    text(
                        """
                        SELECT dataset, COUNT(*) AS pending_count, MAX(gap_start) AS latest_gap_start
                        FROM sys_data_gap
                        WHERE provider = 'gj_qmt'
                          AND status IN ('PENDING', 'RETRYING')
                          AND COALESCE(reason, '') = 'coverage_below_threshold_history_backfill_deferred'
                        GROUP BY dataset
                        ORDER BY latest_gap_start DESC
                        """
                    )
                ).mappings().all()
            ]
        if gap_rows and coverage_status == "PASS":
            coverage_status = "WARN"
        checks.append(
            {
                "name": "qmt_coverage",
                "status": coverage_status,
                "message": "国金QMT覆盖率正常" if coverage_status == "PASS" else "国金QMT覆盖率存在缺口",
                "details": {
                    "coverage": coverage_rows,
                    "open_gaps": gap_rows,
                    "deferred_history_gaps": deferred_gap_rows,
                },
            }
        )

        quality_rows: list[dict] = []
        if _table_exists_conn(conn, "sys_data_quality_result"):
            quality_rows = [
                dict(row)
                for row in conn.execute(
                    text(
                        """
                        SELECT dataset, rule_name, status, checked_rows, failed_rows, checked_at
                        FROM sys_data_quality_result
                        WHERE provider = 'gj_qmt'
                          AND checked_at = (
                            SELECT MAX(checked_at)
                            FROM sys_data_quality_result
                            WHERE provider = 'gj_qmt'
                          )
                        ORDER BY dataset, rule_name
                        """
                    )
                ).mappings().all()
            ]
        non_blocking_quality_rows = [
            row
            for row in quality_rows
            if str(row.get("status") or "").upper() == "WARN"
            and str(row.get("dataset") or "") == "sm_stock_current"
            and str(row.get("rule_name") or "") == "current_daily_close_consistency"
            and int(row.get("checked_rows") or 0) == 0
            and int(row.get("failed_rows") or 0) == 0
        ]
        blocking_quality_rows = [row for row in quality_rows if row not in non_blocking_quality_rows]
        quality_statuses = {str(row.get("status") or "").upper() for row in blocking_quality_rows}
        quality_status = (
            "FAIL" if "FAIL" in quality_statuses else "WARN" if "WARN" in quality_statuses else "PASS"
        ) if quality_rows else "WARN"
        checks.append(
            {
                "name": "qmt_quality_result",
                "status": quality_status,
                "message": "国金QMT质量规则正常" if quality_status == "PASS" else "国金QMT质量规则存在告警或暂无结果",
                "details": {
                    "latest_results": quality_rows,
                    "non_blocking_warnings": non_blocking_quality_rows,
                },
            }
        )

        if include_realtime:
            realtime_data = {"latest_snapshot": None, "stock_count": 0}
            if _table_exists_conn(conn, "sm_stock_current"):
                realtime = conn.execute(
                    text(
                        """
                        SELECT MAX(snapshot_at) AS latest_snapshot,
                               COUNT(DISTINCT stock_code) AS stock_count,
                               COUNT(*) AS row_count
                        FROM sm_stock_current
                        """
                    )
                ).mappings().first()
                realtime_data = dict(realtime or {})
            checks.append(
                {
                    "name": "realtime_snapshot",
                    "status": "PASS" if int(realtime_data.get("stock_count") or 0) >= 1000 else "WARN",
                    "message": f"实时快照覆盖 {int(realtime_data.get('stock_count') or 0)} 只",
                    "details": realtime_data,
                }
            )

    return {
        "status": _quality_overall(checks),
        "trade_date": resolved_trade_date,
        "generated_at": generated_at,
        "mode": "fast",
        "checks": checks,
    }


@router.get("/scheduler/tasks")
def list_tasks():
    rows = _read_sql("SELECT * FROM st_scheduled_tasks ORDER BY sort_order")
    now = datetime.now()
    for r in rows:
        r["next_run_at"] = _next_run_at(r, now)
    return {"data": rows, "total": len(rows), "runtime": _runtime_payload()}


@router.post("/scheduler/managed-contracts/reconcile")
def reconcile_managed_contracts(task_type: str = ""):
    """Install and exactly read back the managed Linux scheduler contracts."""

    from tools import ensure_quality_gate

    engine = get_engine()
    if task_type:
        if task_type != "analysis_premarket_external":
            raise HTTPException(422, "不支持指定的定向迁移任务")
        try:
            return ensure_quality_gate.reconcile_premarket_theme_task(engine)
        except RuntimeError as exc:
            raise HTTPException(409, str(exc)) from exc
    actions = ensure_quality_gate.run(engine)
    disabled = ensure_quality_gate.quarantine_legacy_canonical_market_writers(
        engine
    )
    validation = ensure_quality_gate.validate_managed_task_contracts(engine)
    ensure_quality_gate.validate_required_task_contracts(engine)
    return {
        "status": "PASS",
        "actions": actions,
        "validation": validation,
        "legacy_stock_kline_disabled": disabled,
    }


@router.post("/scheduler/runtime-preflight")
def scheduler_runtime_preflight():
    """Run the standalone scheduler's checked startup path without its loop."""

    root = Path(__file__).resolve().parents[3]
    try:
        completed = subprocess.run(
            [
                sys.executable,
                "-P",
                str(root / "tools" / "run_scheduler_daemon.py"),
                "--check-runtime",
            ],
            cwd=str(root),
            env={**os.environ, "PYTHONPATH": str(root)},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
    except subprocess.TimeoutExpired:
        raise HTTPException(
            status_code=504,
            detail={
                "status": "FAIL",
                "stage": "scheduler_runtime_preflight",
                "error_type": "TimeoutExpired",
            },
        ) from None
    except OSError as exc:
        raise HTTPException(
            status_code=503,
            detail={
                "status": "FAIL",
                "stage": "scheduler_runtime_preflight",
                "error_type": type(exc).__name__,
            },
        ) from exc
    diagnostic = re.sub(
        r"https?://\S+",
        "[redacted-url]",
        completed.stderr[-4000:],
    )
    if completed.returncode != 0:
        raise HTTPException(
            status_code=503,
            detail={
                "status": "FAIL",
                "stage": "scheduler_runtime_preflight",
                "returncode": completed.returncode,
                "diagnostic": diagnostic,
            },
        )
    try:
        payload = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise HTTPException(
            status_code=503,
            detail={
                "status": "FAIL",
                "stage": "scheduler_runtime_preflight_output",
                "error_type": type(exc).__name__,
            },
        ) from exc
    return payload


@router.get("/scheduler/daily-delivery")
def daily_delivery_status(
    trade_date: str = "",
    release_id: str = "",
    attempt_limit: int = Query(default=20, ge=1, le=100),
):
    """Return the materialized delivery truth; never recompute readiness."""

    result = read_daily_delivery(
        get_engine(),
        trade_date=trade_date,
        release_id=release_id,
        attempt_limit=attempt_limit,
    )
    if result is None:
        return {
            "status": "NOT_AVAILABLE",
            "trade_date": trade_date.strip() or None,
            "release_id": release_id.strip().lower() or None,
            "data": None,
        }
    session = dict(result["session"])
    return {
        "status": str(session.get("status") or "RUNNING"),
        "trade_date": str(session.get("trade_date") or "")[:10],
        "release_id": str(session.get("release_id") or "").lower(),
        "data": result,
    }


@router.get("/scheduler/quality")
def scheduler_quality(
    trade_date: str = "",
    include_realtime: bool = False,
    force: bool = False,
    fast: bool = True,
):
    normalized_date = trade_date.strip()
    if normalized_date:
        try:
            normalized_date = date.fromisoformat(normalized_date).isoformat()
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="trade_date must be YYYY-MM-DD") from exc
    cache_key = (normalized_date, bool(include_realtime), bool(fast))
    ttl_seconds = _QUALITY_REALTIME_CACHE_TTL_SECONDS if include_realtime else _QUALITY_CACHE_TTL_SECONDS
    now = time.monotonic()
    if not force:
        with _quality_cache_lock:
            cached = _quality_cache.get(cache_key)
            if cached and now - cached[0] < ttl_seconds:
                _quality_cache.move_to_end(cache_key)
        if cached and now - cached[0] < ttl_seconds:
            payload = copy.deepcopy(cached[1])
            payload["cached"] = True
            payload["cache_age_seconds"] = int(now - cached[0])
            return payload

    engine = get_engine()
    if fast:
        payload = _scheduler_quality_fast(engine, normalized_date or None, include_realtime=include_realtime)
    else:
        from tools.data_quality_check import run_checks

        payload = run_checks(
            engine,
            normalized_date or None,
            include_realtime=include_realtime,
        )
        payload["mode"] = "full"
    payload["cached"] = False
    payload["cache_age_seconds"] = 0
    with _quality_cache_lock:
        _quality_cache[cache_key] = (time.monotonic(), copy.deepcopy(payload))
        _quality_cache.move_to_end(cache_key)
        while len(_quality_cache) > _QUALITY_CACHE_MAX_ENTRIES:
            _quality_cache.popitem(last=False)
    return payload


@router.post("/scheduler/tasks/{task_id}/toggle")
def toggle_task(task_id: int):
    row = _read_sql(
        "SELECT id, task_type, script_path, enabled "
        "FROM st_scheduled_tasks WHERE id = :id",
        {"id": task_id},
    )
    if not row:
        return {"error": "任务不存在"}
    new_enabled = 0 if row[0]["enabled"] == 1 else 1
    if new_enabled == 1 and is_retired_provider_task(row[0]):
        return {"id": task_id, "enabled": 0, "status": "retired_provider_task",
                "error": "旧数据源任务已退役，请使用正式采集任务"}
    governance_block_reason = strategy_governance_task_block_reason(row[0])
    if new_enabled == 1 and governance_block_reason:
        return {
            "id": task_id,
            "enabled": 0,
            "error": "治理数据库延迟模式下禁止启用策略治理任务",
            "status": governance_block_reason,
        }
    update_scheduler_task(get_engine(), task_id, {"enabled": new_enabled})
    return {"id": task_id, "enabled": new_enabled}


@router.post("/scheduler/tasks/{task_id}/cron")
def update_cron(task_id: int, cron_time: str = Query()):
    normalized = str(cron_time or "").strip()
    if not _CRON_TIME_RE.fullmatch(normalized):
        raise HTTPException(status_code=422, detail="cron_time 必须为 HH:MM（多个时间以逗号分隔）")
    update_scheduler_task(get_engine(), task_id, {"cron_time": normalized})
    return {"id": task_id, "cron_time": normalized}


@router.post("/scheduler/tasks/{task_id}/date-param")
def update_date_param(task_id: int, date_param: str = Query(default="")):
    normalized = str(date_param or "").strip()
    if len(normalized) > 32 or not _DATE_PARAM_RE.fullmatch(normalized):
        raise HTTPException(status_code=422, detail="date_param 格式无效，仅支持留空、today/latest/YYYY-MM-DD 或天数")
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", normalized):
        try:
            date.fromisoformat(normalized)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="date_param 日期无效") from exc
    update_scheduler_task(get_engine(), task_id, {"date_param": normalized})
    return {"id": task_id, "date_param": normalized}


@router.post("/scheduler/tasks/{task_id}/run")
def run_task_now(task_id: int, trade_date: date | None = None, index_codes: str = "", full_overview: bool = False):
    row = _read_sql("SELECT * FROM st_scheduled_tasks WHERE id = :id", {"id": task_id})
    if not row:
        return {"error": "任务不存在"}
    task_type = str(row[0].get("task_type") or "").strip()
    if task_type in MANUAL_SCHEDULER_RUN_FORBIDDEN_TASK_TYPES:
        raise HTTPException(
            status_code=409,
            detail=(
                "每日交付恢复任务只能由独立调度器自动绑定目标交易日；"
                "禁止手工运行"
            ),
        )
    task = dict(row[0])
    engine = get_engine()
    if trade_date is not None or index_codes or full_overview:
        from server.common.authoritative_market_clock import authoritative_closed_trade_date
        from server.common.index_daily_publication import PUBLIC_INDEX_DAILY_CODES
        from datetime import time as wall_time

        codes = sorted({code.strip() for code in index_codes.split(",") if code.strip()})
        exact_index = (task_type == "free_index_daily_canonical"
                       and not full_overview and codes and set(codes).issubset(PUBLIC_INDEX_DAILY_CODES))
        exact_overview = (task_type == "market_overview_daily" and not index_codes
                          and task.get("script_path") == "tools/refresh_market_overview_daily.py"
                          and not str(task.get("script_args") or "").strip())
        exact_concept_flow = (
            task_type == "eastmoney_concept_flow_snapshot" and not index_codes and not full_overview
            and task.get("script_path") == "tools/fetch_concept_flow_datacenter.py"
            and str(task.get("script_args") or "").split() == ["--strict-authority", "--json"]
        )
        exact_stock_daily = (
            task_type == "free_stock_daily_canonical" and not index_codes and not full_overview
            and task.get("script_path") == "tools/sync_free_stock_daily.py"
            and str(task.get("script_args") or "").split() == ["--date", "latest", "--json"]
        )
        if (
            trade_date is None or task.get("date_param")
            or not (exact_index or exact_overview or exact_concept_flow or exact_stock_daily)
        ):
            raise HTTPException(422, "该任务不支持指定的交易日和采集范围")
        target = trade_date.isoformat()
        with engine.connect() as connection:
            latest = authoritative_closed_trade_date(connection, close_ready_time=wall_time(15, 35))
            open_day = connection.execute(text("""
                SELECT DISTINCT trade_status FROM si_trade_calendar WHERE trade_date=:target
            """), {"target": target}).scalars().all()
        if not latest or target > latest or open_day != [1]:
            raise HTTPException(422, "补录日期必须是已收盘的交易日")
        task["_scheduler_target_trade_date"] = target
        if exact_index:
            task["_index_repair_codes"] = tuple(codes)
        elif exact_stock_daily:
            task["_stock_daily_history_only"] = True
        elif exact_overview and not full_overview:
            task["_limit_ladder_only"] = True
    root = Path(__file__).resolve().parents[3]
    return launch_scheduler_task(task, root=root, engine=engine)


@router.post("/scheduler/release-analysis/recover")
def recover_release_analysis(
    trade_date: str = Query(..., pattern=r"^\d{4}-\d{2}-\d{2}$"),
    mode: str = Query("formal", pattern=r"^(formal|research)$"),
):
    """Run target-bound analysis from complete local data after a code release."""

    rows = _read_sql(
        "SELECT * FROM st_scheduled_tasks "
        "WHERE task_type = 'analysis_fast' ORDER BY id LIMIT 2"
    )
    if len(rows) != 1:
        raise HTTPException(
            status_code=409,
            detail="analysis_fast task registration is unavailable or ambiguous",
        )
    row = rows[0]
    if (
        int(row.get("enabled") or 0) != 1
        or str(row.get("script_path") or "").replace("\\", "/")
        != "tools/run_ai_recommendation_premarket.py"
        or re.fullmatch(
            r"^--top-n\s+(?:[5-9]|[1-7]\d|80)\s+--min-score\s+62(?:\.0)?\s+--json$",
            str(row.get("script_args") or "").strip(),
        ) is None
    ):
        raise HTTPException(
            status_code=409,
            detail="analysis_fast task registration differs from release contract",
        )
    engine = get_engine()
    ready, reason, evidence = release_analysis_recovery_readiness(
        engine,
        trade_date,
    )
    if not ready:
        raise HTTPException(
            status_code=409,
            detail={
                "status": "DATA_BLOCKED",
                "reason": reason,
                "evidence": evidence,
            },
        )
    request = request_release_analysis_recovery(engine, trade_date, mode=mode)
    return {
        "accepted": True,
        "status": "queued",
        "task_id": int(row["id"]),
        "trigger_source": "release_catchup",
        "target_trade_date": trade_date,
        "mode": mode,
        "request_id": request["request_id"],
        "readiness": request["readiness"],
    }


@router.get("/scheduler/release-analysis/recovery-status")
def release_analysis_recovery_status():
    return read_release_analysis_recovery_status()


@router.post("/scheduler/release-analysis/capture-turnover")
def capture_target_turnover(
    trade_date: str = Query(..., pattern=r"^\d{4}-\d{2}-\d{2}$"),
):
    """Run the canonical closed-session turnover evidence collector."""

    rows = _read_sql(
        "SELECT * FROM st_scheduled_tasks "
        "WHERE task_type='target_turnover_snapshot' ORDER BY id LIMIT 2"
    )
    if len(rows) != 1:
        raise HTTPException(
            status_code=409,
            detail="target turnover task registration is unavailable or ambiguous",
        )
    row = rows[0]
    if (
        int(row.get("enabled") or 0) != 1
        or str(row.get("script_path") or "").replace("\\", "/")
        != "tools/sync_target_turnover_snapshot.py"
    ):
        raise HTTPException(
            status_code=409,
            detail="target turnover task registration differs from contract",
        )
    return launch_scheduler_task(
        row,
        root=Path(__file__).resolve().parents[3],
        engine=get_engine(),
        trigger_source="release_catchup",
        target_trade_date=trade_date,
    )


@router.post("/scheduler/release-analysis/prepare-upper-history")
def prepare_upper_limit_history(
    trade_date: str = Query(..., pattern=r"^\d{4}-\d{2}-\d{2}$"),
):
    """Freeze 21-session limit evidence before a strategy run starts."""

    rows = _read_sql(
        "SELECT DISTINCT stock_code FROM st_recommended_stocks "
        "WHERE pick_date=:trade_date AND publication_status='ACTIVE' "
        "ORDER BY stock_code",
        {"trade_date": trade_date},
    )
    codes = [str(row.get("stock_code") or "").zfill(6) for row in rows]
    if not (1 <= len(codes) <= 80) or len(set(codes)) != len(codes):
        raise HTTPException(
            status_code=409,
            detail="active strategy pool must contain 1..80 distinct stocks",
        )
    from server.common.eastmoney_upper_limit_history import (
        prepare_eastmoney_upper_limit_history,
    )

    try:
        return prepare_eastmoney_upper_limit_history(
            get_engine(),
            target_date=trade_date,
            stock_codes=codes,
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/scheduler/release-analysis/activate")
def activate_release_analysis(
    run_uid: str = Query(..., pattern=r"^[0-9a-f]{32}$"),
):
    """Recover activation from one fully persisted canonical publisher run."""

    try:
        return activate_persisted_analysis_pool(get_engine(), run_uid)
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/scheduler/release-analysis/execution-progress")
def release_analysis_execution_progress(
    run_uid: str = Query(..., pattern=r"^[0-9a-f]{32}$"),
):
    root = Path(
        os.environ.get("PROBIGA_JOB_LOG_ROOT")
        or "/var/lib/probiga/jobs"
    ) / "analysis-execution-diagnostics"
    try:
        progress = json.loads(
            (root / f"{run_uid}.progress.json").read_text(encoding="utf-8"),
            parse_constant=lambda _value: None,
        )
    except (OSError, ValueError, json.JSONDecodeError):
        progress = None
    try:
        stack = (root / f"{run_uid}.stack.log").read_text(
            encoding="utf-8",
            errors="replace",
        )[-20000:]
    except OSError:
        stack = ""
    return {
        "run_uid": run_uid,
        "progress": progress,
        "stack_tail": stack,
    }


@router.post("/scheduler/tasks/{task_id}/stop")
def stop_task(task_id: int):
    row = _read_sql(
        "SELECT id, task_name, task_type, script_path, last_run_status "
        "FROM st_scheduled_tasks WHERE id = :id",
        {"id": task_id},
    )
    if not row:
        return {"error": "任务不存在"}
    task = row[0]
    if not scheduler_task_owned_by_current_host(task):
        return {
            "id": task_id,
            "status": "delegated_to_other_host",
            "process_killed": False,
        }
    if task["last_run_status"] != "running":
        return {"message": f"任务当前状态: {task['last_run_status']}，无需停止"}
    result = request_stop_owned_scheduler_task(task_id)
    return {"id": task_id, **result}
