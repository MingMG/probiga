# -*- coding: utf-8 -*-
"""Cached, bounded-pool panoramic overview aggregator for ProBigA Command Center.

Never triggers heavy full-market scans, data captures, backtests, or deployments.
Runs upstream probes in parallel on one shared bounded ThreadPoolExecutor with
per-probe single-flight protection so slow probes cannot leak threads or exhaust
the 900 MiB probiga.service budget.
"""
from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor, wait as wait_futures
import json
import os
from pathlib import Path
import re
import shutil
import threading
import time
from typing import Any, Callable

from server.command_center import store

_CACHE_LOCK = threading.Lock()
_OVERVIEW_CACHE: tuple[float, dict[str, Any]] | None = None
_OVERVIEW_CACHE_TTL = 8.0
_PROBE_TIMEOUT_SEC = 2.5

# Shared bounded pool + per-probe single-flight guard: prevents thread explosion.
_PROBE_POOL = ThreadPoolExecutor(max_workers=4, thread_name_prefix="cc-probe")
_INFLIGHT_LOCK = threading.Lock()
_INFLIGHT: dict[str, Future] = {}


def invalidate_overview_cache() -> None:
    global _OVERVIEW_CACHE
    with _CACHE_LOCK:
        _OVERVIEW_CACHE = None


def _submit_single_flight(name: str, fn: Callable[[], Any]) -> Future:
    with _INFLIGHT_LOCK:
        fut = _INFLIGHT.get(name)
        if fut is None or fut.done():
            fut = _PROBE_POOL.submit(fn)
            _INFLIGHT[name] = fut
        return fut


def _run_probes_parallel(
    probes: dict[str, Callable[[], Any]],
    *,
    timeout: float = _PROBE_TIMEOUT_SEC,
) -> dict[str, tuple[bool, Any, str | None]]:
    futures = {name: _submit_single_flight(name, fn) for name, fn in probes.items()}
    done, not_done = wait_futures(futures.values(), timeout=timeout)
    results: dict[str, tuple[bool, Any, str | None]] = {}
    for name, fut in futures.items():
        if fut in not_done:
            results[name] = (False, None, f"{name}_timeout")
        else:
            try:
                results[name] = (True, fut.result(timeout=0), None)
            except Exception as exc:
                results[name] = (False, None, f"{name}_{type(exc).__name__}")
    return results


def _local_server_resources() -> dict[str, float | None]:
    cpu_pct: float | None = None
    mem_pct: float | None = None
    disk_free_gb: float | None = None
    disk_used_pct: float | None = None
    try:
        usage = shutil.disk_usage(Path(__file__).resolve().parents[2])
        if usage.total > 0:
            disk_free_gb = round(usage.free / (1024**3), 1)
            disk_used_pct = round(((usage.total - usage.free) / usage.total) * 100.0, 1)
    except OSError:
        pass
    if os.name != "nt":
        try:
            load1 = os.getloadavg()[0]
            cpus = max(1, os.cpu_count() or 1)
            cpu_pct = round(min(100.0, (load1 / cpus) * 100.0), 1)
        except OSError:
            pass
        try:
            meminfo: dict[str, int] = {}
            for line in Path("/proc/meminfo").read_text(encoding="utf-8", errors="ignore").splitlines():
                parts = line.split()
                if len(parts) >= 2:
                    meminfo[parts[0].rstrip(":")] = int(parts[1])
            total = meminfo.get("MemTotal", 0)
            avail = meminfo.get("MemAvailable", meminfo.get("MemFree", 0))
            if total > 0:
                mem_pct = round(((total - avail) / total) * 100.0, 1)
        except (OSError, ValueError):
            pass
    return {
        "cpu_pct": cpu_pct,
        "mem_pct": mem_pct,
        "disk_free_gb": disk_free_gb,
        "disk_used_pct": disk_used_pct,
    }


def _probe_linux_health() -> dict[str, Any]:
    from server.api.routers import health as health_router

    payload = health_router.health(None)
    if not isinstance(payload, dict):
        return {"ok": False, "error": "invalid_health_payload"}
    # Matches actual health.py payload key: release_revision (fallback revision).
    rev = payload.get("release_revision") if isinstance(payload.get("release_revision"), dict) else (
        payload.get("revision") if isinstance(payload.get("revision"), dict) else {}
    )
    db_info = payload.get("database") if isinstance(payload.get("database"), dict) else {}
    sched = payload.get("standalone_scheduler") if isinstance(payload.get("standalone_scheduler"), dict) else {}
    sched_hb = payload.get("standalone_scheduler_heartbeat") if isinstance(payload.get("standalone_scheduler_heartbeat"), dict) else {}
    db_ready = db_info.get("ready")
    if db_ready is None:
        db_ready = str(db_info.get("status") or "").lower() == "ok"
    return {
        "ok": str(payload.get("status") or "").lower() == "ok",
        "deployment_mode": rev.get("deployment_mode") or os.environ.get("PROBIGA_DEPLOYMENT_MODE", "development"),
        "version_sha": str(rev.get("actual_git_sha") or rev.get("current_sha") or rev.get("git_sha") or rev.get("head_sha") or "")[:12] or None,
        "version_match": rev.get("matches_expected"),
        "database_ok": bool(db_ready),
        "scheduler_active": sched.get("active"),
        "scheduler_heartbeat_ready": sched_hb.get("ready"),
        "scheduler_heartbeat_age": sched_hb.get("heartbeat_age_seconds"),
        "raw_status": payload.get("status"),
    }


def _summarize_stage_error(raw_error: str, *, fallback_status: str = "FAILED") -> tuple[str, str]:
    """Turn verbose/duplicated JSON machine receipts into a crisp Chinese summary + deduped raw text."""
    text = str(raw_error or "").strip()
    if not text:
        return f"阶段状态异常（{fallback_status}）", fallback_status
    # Strip duplicated ---STDERR--- / ---MACHINE-RECEIPTS--- blocks when both repeat the same JSON.
    head = re.split(r"\s*---(?:STDERR|MACHINE-RECEIPTS)---\s*", text, maxsplit=1)[0].strip()
    raw_clean = head or text
    m = re.search(r"\{.*\}", raw_clean, re.DOTALL)
    if m:
        try:
            obj = json.loads(m.group(0))
        except ValueError:
            obj = None
        if isinstance(obj, dict):
            st = str(obj.get("status") or fallback_status).strip()
            reason = str(obj.get("reason") or obj.get("error") or obj.get("message") or "").strip()
            sdate = str(obj.get("snapshot_date") or obj.get("trade_date") or "").strip()
            if "QMT membership exact target snapshot is unavailable" in reason:
                d_label = f"（{sdate}）" if sdate else ""
                summary = (
                    f"目标交易日{d_label}收盘未生成 QMT 板块成分快照（{st}）；"
                    "历史交易日不可事后补造当日快照，请查看影响范围或在下个交易日收盘核验自动采集。"
                )
                return summary, raw_clean[:1200]
            if reason:
                d_label = f"（{sdate}）" if sdate else ""
                return f"状态 {st}{d_label}：{reason[:180]}", raw_clean[:1200]
    if len(raw_clean) > 200:
        return raw_clean[:197] + "…", raw_clean[:1200]
    return raw_clean, raw_clean[:1200]


def _probe_daily_delivery() -> dict[str, Any]:
    from server.api.routers._engine import get_engine
    from server.common.daily_delivery_control import read_daily_delivery

    engine = get_engine()
    data = read_daily_delivery(engine, attempt_limit=100)
    if not isinstance(data, dict):
        return {"available": False}
    # Matches actual daily_delivery_control.read_daily_delivery() shape: {session, receipt, attempts}.
    sess = data.get("session") if isinstance(data.get("session"), dict) else {}
    receipt = data.get("receipt") if isinstance(data.get("receipt"), dict) else {}
    attempts = data.get("attempts") if isinstance(data.get("attempts"), list) else []

    trade_date = sess.get("trade_date") or receipt.get("trade_date") or data.get("trade_date")
    overall_status = (
        receipt.get("delivery_status")
        or receipt.get("status")
        or sess.get("status")
        or data.get("status")
        or "UNKNOWN"
    )
    stages: list[dict[str, Any]] = []
    if attempts:
        # Keep latest attempt per (stage_name, shard_id) so a passing shard never hides a failed sibling shard!
        latest_by_shard: dict[tuple[str, str], dict[str, Any]] = {}
        stage_order: list[str] = []
        for att in attempts:
            if not isinstance(att, dict):
                continue
            sname = str(att.get("stage_name") or "").strip()
            if not sname:
                continue
            shard = str(att.get("shard_id") or "")
            if sname not in stage_order:
                stage_order.append(sname)
            key = (sname, shard)
            if key not in latest_by_shard:
                latest_by_shard[key] = att
        _OK_STATES = frozenset({"COMPLETE", "COMPLETED", "PASS", "VERIFIED", "SUCCESS", "SEALED"})
        _PENDING_STATES = frozenset({"PENDING", "NOT_STARTED", "QUEUED"})
        for sname in reversed(stage_order):
            shard_atts = [att for (st, _), att in latest_by_shard.items() if st == sname]
            failed_atts = [
                a for a in shard_atts
                if str(a.get("status") or "").upper() not in (_OK_STATES | _PENDING_STATES | {"RUNNING"})
            ]
            running_atts = [a for a in shard_atts if str(a.get("status") or "").upper() == "RUNNING"]
            if failed_atts:
                bad = failed_atts[0]
                st_val = str(bad.get("status") or "FAILED")
                raw_err = str(bad.get("error_detail") or bad.get("error_code") or st_val)
                human_err, raw_clean = _summarize_stage_error(raw_err, fallback_status=st_val)
                det = f"{len(failed_atts)}/{len(shard_atts)} 分片异常：{human_err}"
                stages.append({"label": sname, "status": st_val, "detail": det, "raw_detail": raw_clean})
                continue
            elif running_atts:
                st_val = "RUNNING"
                det = f"{len(running_atts)}/{len(shard_atts)} 分片运行中"
            else:
                first = shard_atts[0]
                st_val = str(first.get("status") or "UNKNOWN")
                det = f"{len(shard_atts)} 分片 {st_val}"
            stages.append({"label": sname, "status": st_val, "detail": det})
    elif isinstance(data.get("stages"), list):
        stages = data["stages"]

    return {
        "available": True,
        "trade_date": str(trade_date) if trade_date else None,
        "status": str(overall_status),
        "stages": stages,
        "summary": str(receipt.get("summary") or sess.get("error_detail") or overall_status),
    }


def _probe_qmt_bridge() -> dict[str, Any]:
    from server.api.routers import health as health_router

    res = health_router.health_qmt_bridge()
    if not isinstance(res, dict):
        return {"available": False}
    # Matches actual health.py:1527 health_qmt_bridge() return shape.
    stock_cur = res.get("stock_current") if isinstance(res.get("stock_current"), dict) else {}
    gj = res.get("gj_qmt") if isinstance(res.get("gj_qmt"), dict) else {}
    client = gj.get("client") if isinstance(gj.get("client"), dict) else {}
    sdk = gj.get("sdk") if isinstance(gj.get("sdk"), dict) else {}
    overall = str(res.get("status") or "error").lower()
    big_qmt_enabled = str(os.environ.get("BIG_QMT_BRIDGE_ENABLED", "false")).strip().lower() in (
        "1", "true", "yes", "on",
    )
    # Read ONLY non-sensitive bridge liveness metadata from Big-QMT live relay (never balances/positions/account_mask).
    lb_online = False
    lb_status = ""
    lb_mode = ""
    lb_hb_at = None
    lb_switch = False
    try:
        from server.api.routers._engine import get_engine
        from server.engine.gj_live_broker import get_live_broker_status

        lb = get_live_broker_status(get_engine())
        if isinstance(lb, dict):
            lb_online = bool(lb.get("bridge_online"))
            lb_status = str(lb.get("bridge_status") or "").upper()
            lb_mode = str(lb.get("bridge_mode") or "")
            lb_hb_at = lb.get("bridge_heartbeat_at")
            lb_switch = bool(lb.get("live_switch_enabled"))
    except Exception:
        pass
    return {
        "available": True,
        "status": overall,
        "healthy": overall == "ok",
        "collector_mode": res.get("collector_mode"),
        "is_trading_day": res.get("is_trading_day"),
        "trading_now": res.get("trading_now"),
        "status_reason": res.get("status_reason") or "",
        "stock_status": str(stock_cur.get("status") or "unknown").lower(),
        "heartbeat_age_seconds": stock_cur.get("age_seconds", res.get("heartbeat_age_seconds")),
        "row_count": stock_cur.get("today_rows", stock_cur.get("row_count")),
        "total_rows": stock_cur.get("total_rows"),
        "gj_status": str(gj.get("status") or "unknown").lower(),
        "client_installed": client.get("installed"),
        "client_version": client.get("client_version"),
        "client_running": client.get("running"),
        "sdk_configured": sdk.get("configured"),
        "sdk_connected": sdk.get("connected"),
        "sdk_error_code": sdk.get("error_code"),
        "big_qmt_enabled": big_qmt_enabled,
        "live_broker_online": lb_online,
        "live_broker_status": lb_status,
        "live_broker_mode": lb_mode,
        "live_broker_heartbeat_at": lb_hb_at,
        "live_switch_enabled": lb_switch,
        "model_instance_id": gj.get("model_instance_id") or res.get("model_instance_id"),
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }


def _probe_project_workflow() -> list[dict[str, Any]]:
    from server.common.config import get_settings
    from server.project_workflow import store as pw_store

    db_val = (get_settings().probiga_workflow_db or "").strip()
    if not db_val:
        return []
    path = Path(db_val)
    if not path.is_absolute() or not path.is_file():
        return []
    return pw_store.list_tasks(path, limit=12)


def _build_aliyun_host_card(
    now: float,
    health_ok: bool,
    health_data: dict[str, Any] | None,
    health_err: str | None,
) -> dict[str, Any]:
    res = _local_server_resources()
    h = health_data if isinstance(health_data, dict) else {}
    db_ok = h.get("database_ok")
    sched_ready = h.get("scheduler_heartbeat_ready")
    mode = str(h.get("deployment_mode") or "development")
    is_prod = mode == "production"

    if not health_ok or h.get("ok") is False:
        biz_status = "ERROR"
        biz_summary = f"服务端健康探测异常（{health_err or h.get('raw_status') or 'unhealthy'}）"
    elif db_ok is False:
        biz_status = "ERROR"
        biz_summary = "MySQL 主库就绪探测未通过"
    elif is_prod and sched_ready is False:
        biz_status = "WARN"
        biz_summary = "独立调度器心跳异常或延迟"
    else:
        biz_status = "OK"
        biz_summary = "Web API、MySQL 与调度服务运行正常" if is_prod else "当前本地/开发环境 API 运行正常"

    processes = [
        {"name": "probiga.service (Web API)", "running": bool(health_ok and h.get("ok") is not False), "detail": "主站响应正常" if health_ok else "异常"},
        {"name": "MySQL 数据库", "running": bool(db_ok), "detail": "SELECT 1 正常" if db_ok else "未就绪/未连接"},
        {
            "name": "probiga-scheduler (独立调度器)",
            "running": bool(h.get("scheduler_active")) if is_prod else True,
            "detail": (
                f"心跳正常（{h.get('scheduler_heartbeat_age')}s）"
                if sched_ready else ("非生产环境未独立部署" if not is_prod else "心跳未就绪")
            ),
        },
    ]
    return {
        "host_id": "aliyun-prod",
        "display_name": "阿里云生产服务器（公网 ProBigA）" if is_prod else "ProBigA 服务端（本地/测试）",
        "role": "公网网站 · 独立调度器 · MySQL · 工程编排",
        "platform": "linux" if os.name != "nt" else "windows-dev",
        "connection_state": "ONLINE",
        "heartbeat_age_seconds": 0.0,
        "last_heartbeat_at": store.iso_ts(now),
        "biz_status": biz_status,
        "biz_summary": biz_summary,
        "cpu_pct": res["cpu_pct"],
        "mem_pct": res["mem_pct"],
        "disk_free_gb": res["disk_free_gb"],
        "disk_used_pct": res["disk_used_pct"],
        "version_sha": h.get("version_sha"),
        "version_match": h.get("version_match"),
        "processes": processes,
        "worktrees": [],
        "meta": {"deployment_mode": mode, "self_node": "true"},
    }


def _build_qmt_summary(
    qmt_ok: bool,
    qmt_data: dict[str, Any] | None,
    windows_host: dict[str, Any] | None,
) -> dict[str, Any]:
    win_online = bool(windows_host and windows_host.get("connection_state") == "ONLINE")
    win_procs = {
        str(p.get("name") or "").lower(): p
        for p in (windows_host.get("processes") or [])
        if isinstance(p, dict)
    } if windows_host else {}
    qmt_proc = next((p for k, p in win_procs.items() if "qmt" in k and "bridge" not in k and "桥接" not in k), None)
    q = qmt_data if (qmt_ok and isinstance(qmt_data, dict) and qmt_data.get("available")) else {}

    q_status = str(q.get("status") or "unknown").lower()
    stock_status = str(q.get("stock_status") or "unknown").lower()
    hb_age = q.get("heartbeat_age_seconds")
    row_cnt = q.get("row_count")
    total_rows = q.get("total_rows")
    trading_now = q.get("trading_now")
    is_trading_day = q.get("is_trading_day")
    off_market = trading_now is False
    holiday_label = "休市日" if is_trading_day is False else "非盘中"

    miniqmt_running = bool(q.get("client_running"))
    win_qmt_running = bool(win_online and qmt_proc and qmt_proc.get("running"))
    lb_online = bool(q.get("live_broker_online"))
    lb_mode = str(q.get("live_broker_mode") or "READONLY_SYNC")
    lb_hb = str(q.get("live_broker_heartbeat_at") or "").strip()
    lb_switch = bool(q.get("live_switch_enabled"))
    bigqmt_only = bool((win_qmt_running or lb_online) and not miniqmt_running)
    client_ver = f" v{q['client_version']}" if q.get("client_version") else ""
    if miniqmt_running and lb_online:
        c1_state = "PASS"
        c1_detail = f"大 QMT + 极简 MiniQMT (v{q.get('client_version') or '?'}) 均在线"
    elif miniqmt_running:
        c1_state = "PASS"
        c1_detail = f"极简 MiniQMT (XtMiniQmt{client_ver}) 进程在线"
    elif bigqmt_only:
        c1_state = "PASS"
        c1_detail = str((qmt_proc or {}).get("detail") or "大 QMT (XtItClient.exe) 进程在线")
        if c1_detail == "进程在线":
            c1_detail = "大 QMT (XtItClient.exe) 进程在线"
    elif off_market and q.get("client_installed"):
        c1_state = "IDLE"
        c1_detail = f"{holiday_label}未启动（已装 XtMiniQmt{client_ver}）"
    elif not win_online and q.get("client_installed") is None:
        c1_state = "UNKNOWN"
        c1_detail = "Windows 主机未在线"
    else:
        c1_state = "WARN"
        c1_detail = f"盘中未检测到 QMT 客户端进程（XtMiniQmt{client_ver}）"

    sdk_connected = bool(q.get("sdk_connected"))
    sdk_configured = q.get("sdk_configured")
    sdk_err = str(q.get("sdk_error_code") or "").strip()
    mode_tag = str(q.get("collector_mode") or "unknown")
    if q_status == "ok" or sdk_connected:
        c2_state = "PASS"
        c2_detail = (
            f"MiniQMT SDK 与大 QMT 桥接双在线（{lb_mode}）"
            if lb_online
            else f"SDK 已连通（{mode_tag}）"
        )
    elif q_status == "error":
        c2_state = "ERROR"
        c2_detail = q.get("status_reason") or (f"探测失败（{sdk_err}）" if sdk_err else "桥接探测错误")
    elif lb_online:
        c2_state = "PASS"
        hb_suffix = f" · 心跳 {lb_hb[11:] if len(lb_hb) >= 19 else lb_hb}" if lb_hb else ""
        c2_detail = f"大 QMT 安全文件桥接在线（{lb_mode}{hb_suffix}）"
    elif off_market and not miniqmt_running and sdk_configured:
        c2_state = "IDLE"
        c2_detail = (
            f"{holiday_label}当前运行大 QMT（MiniQMT 极简端未开，SDK 运行时已就绪）"
            if bigqmt_only
            else f"{holiday_label}客户端未开，SDK 运行时已就绪（{mode_tag}）"
        )
    elif q_status == "warn":
        c2_state = "WARN"
        c2_detail = (
            f"大 QMT 运行中但桥接与 MiniQMT SDK 均未连通（{sdk_err or 'CLIENT_NOT_RUNNING'}）"
            if bigqmt_only
            else (q.get("status_reason") or (f"SDK 未连通：{sdk_err}" if sdk_err else f"状态=warn（{mode_tag}）"))
        )
    else:
        c2_state = "UNKNOWN"
        c2_detail = "桥接探测不可用"

    total_txt = f"{int(total_rows):,}" if isinstance(total_rows, (int, float)) else "—"
    today_txt = f"{int(row_cnt):,}" if isinstance(row_cnt, (int, float)) else "0"
    if stock_status == "ok":
        c3_state = "PASS"
        if isinstance(hb_age, (int, float)):
            c3_detail = f"{round(float(hb_age), 1)} 秒前更新（今日 {today_txt} / 存量 {total_txt}）"
        elif off_market:
            c3_detail = f"{holiday_label}正常（库内存量 {total_txt} 条，今日 0 条）"
        else:
            c3_detail = f"今日 {today_txt} 条 / 库内存量 {total_txt} 条"
    elif stock_status == "error":
        c3_state = "ERROR"
        c3_detail = "实时快照表 sm_stock_current 探测失败"
    elif stock_status == "warn":
        c3_state = "WARN"
        c3_detail = f"盘中快照滞后（今日 {today_txt} 条 / 存量 {total_txt} 条）"
    else:
        c3_state = "UNKNOWN"
        c3_detail = f"表状态：{stock_status}"

    big_enabled = q.get("big_qmt_enabled")
    if lb_online:
        c4_state = "PASS"
        c4_detail = f"大 QMT 只读桥接在线（{lb_mode} · 实盘开关={'开' if lb_switch else '关'}）"
    elif q.get("model_instance_id"):
        c4_state = "PASS"
        c4_detail = f"BigQMT 实例 {q['model_instance_id']}"
    elif big_enabled is False:
        c4_state = "IDLE"
        c4_detail = "国金 MiniQMT SDK 模式（BigQMT 策略通道已关闭）"
    elif big_enabled is True:
        c4_state = "WARN"
        c4_detail = "BigQMT 已启用但未读到最新模型实例"
    else:
        c4_state = "UNKNOWN"
        c4_detail = "未从桥接读到最新模型实例"

    checks = [
        {"label": "QMT 客户端进程", "state": c1_state, "detail": c1_detail},
        {"label": "桥接与 SDK 探测", "state": c2_state, "detail": c2_detail},
        {"label": "实时快照新鲜度", "state": c3_state, "detail": c3_detail},
        {"label": "策略通道模式", "state": c4_state, "detail": c4_detail},
        {
            "label": "网页只读下单门禁",
            "state": "PASS" if (q.get("automatic_real_order_submission") is False and q.get("real_order_authority") is False) else "UNKNOWN",
            "detail": f"本看板无下单接口（real_order_authority=false · live_switch={'true' if lb_switch else 'false'}）",
        },
    ]

    if not qmt_ok or q_status == "error" or any(c["state"] == "ERROR" for c in checks):
        overall = "ERROR"
    elif any(c["state"] == "WARN" for c in checks):
        overall = "WARN"
    elif any(c["state"] == "IDLE" for c in checks):
        overall = "IDLE"
    elif all(c["state"] == "PASS" for c in checks) or q_status == "ok":
        overall = "OK"
    else:
        overall = "UNKNOWN"
    return {
        "overall": overall,
        "checks": checks,
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }


def _build_pipelines(
    delivery_ok: bool,
    delivery_data: dict[str, Any] | None,
    pw_tasks: list[dict[str, Any]],
    sessions: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    pipelines: list[dict[str, Any]] = []

    if delivery_ok and isinstance(delivery_data, dict) and delivery_data.get("available"):
        raw_stages = delivery_data.get("stages") or []
        all_nodes = []
        for s in raw_stages:
            if not isinstance(s, dict):
                continue
            st = str(s.get("status") or "").upper()
            mapped = (
                "ok" if st in ("COMPLETE", "COMPLETED", "PASS", "VERIFIED", "SUCCESS", "SEALED")
                else ("running" if st == "RUNNING" else ("pending" if st in ("PENDING", "NOT_STARTED", "QUEUED") else "warn"))
            )
            all_nodes.append({
                "label": str(s.get("label") or s.get("name") or s.get("stage") or "阶段"),
                "state": mapped,
                "detail": str(s.get("detail") or s.get("code") or st or "待更新"),
                "raw_detail": str(s.get("raw_detail") or "") or None,
            })
        any_stage_warn = any(n["state"] == "warn" for n in all_nodes)
        nodes = all_nodes[:16]
        st_overall = str(delivery_data.get("status") or "UNKNOWN").upper()
        overall_warn = st_overall not in ("COMPLETE", "COMPLETED", "PASS", "VERIFIED", "SUCCESS", "SEALED", "RUNNING", "PENDING", "NOT_STARTED")
        if not nodes:
            nodes = [{
                "label": f"每日交付 ({delivery_data.get('trade_date') or '最新'})",
                "state": "ok" if st_overall in ("COMPLETE", "PASS", "SUCCESS", "SEALED") else ("warn" if overall_warn else "pending"),
                "detail": str(delivery_data.get("summary") or st_overall),
            }]
        pipelines.append({
            "id": "pipeline-daily-delivery",
            "category": "biz",
            "has_issue": overall_warn or any_stage_warn,
            "name": f"日常数据采集与每日交付（{delivery_data.get('trade_date') or '最新交易日'}）",
            "owner": "阿里云独立调度器 + Windows QMT 桥接",
            "nodes": nodes,
        })
    else:
        pipelines.append({
            "id": "pipeline-daily-delivery",
            "category": "biz",
            "has_issue": not delivery_ok,
            "name": "日常数据采集与每日交付",
            "owner": "阿里云独立调度器",
            "nodes": [{
                "label": "每日交付回执",
                "state": "warn" if not delivery_ok else "pending",
                "detail": "每日交付查询超时或异常" if not delivery_ok else "暂未读取到当日回执",
            }],
        })

    for task in pw_tasks[:3]:
        tstate = str(task.get("state") or "NOT_STARTED")
        total = int(task.get("total") or 0)
        done = int(task.get("completed") or 0)
        pipelines.append({
            "id": f"pw-{task.get('id')}",
            "category": "eng",
            "has_issue": tstate in ("BLOCKED", "FAILED"),
            "name": f"工程编排：{task.get('title') or task.get('id')}",
            "owner": "project_workflow 账本",
            "nodes": [
                {"label": f"步骤进度 {done}/{total}", "state": "ok" if tstate == "COMPLETE" else ("warn" if tstate in ("BLOCKED", "FAILED") else "running"), "detail": f"当前步骤：{task.get('current') or '—'}"},
                {"label": "工程验收状态", "state": "ok" if tstate == "COMPLETE" else ("warn" if tstate in ("BLOCKED", "FAILED") else "pending"), "detail": f"状态：{tstate}"},
            ],
        })

    for sess in sessions[:3]:
        m = sess.get("metrics") or {}
        pending = sess.get("pending_continue")
        has_issue = bool(pending or sess.get("status") in ("WAITING_USER", "WAITING_CONTINUE"))
        nodes = [
            {
                "label": f"目标：{sess['title'][:20]}",
                "state": "ok" if m.get("done_items", 0) > 0 else "running",
                "detail": sess["goal"][:180],
            },
            {
                "label": (
                    f"已验收 {m['done_items']}/{m['total_items']} 项"
                    if m.get("known_total") else f"阶段：{sess['stage_text'][:18]}"
                ),
                "state": "ok" if (m.get("known_total") and m.get("remaining_items") == 0) else ("warn" if pending else "running"),
                "detail": (
                    f"待续推：{pending['next_action_suggestion'][:120]}"
                    if (pending and pending.get("next_action_suggestion"))
                    else ("等待你拍板" if pending else "推进中")
                ),
            },
        ]
        pipelines.append({
            "id": f"session-{sess['id']}",
            "category": "eng",
            "has_issue": has_issue,
            "name": f"双AI协作：{sess['title']}",
            "owner": f"模式 {sess['mode']} · 写锁 {sess['write_owner']}",
            "nodes": nodes,
        })

    return pipelines


def _build_actions(
    hosts: list[dict[str, Any]],
    sessions: list[dict[str, Any]],
    pipelines: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    actions: list[dict[str, Any]] = []

    for sess in sessions:
        pending = sess.get("pending_continue")
        if not pending:
            continue
        actions.append({
            "id": f"act-cont-{sess['id']}",
            "kind": "continue_suggestion" if pending.get("next_action_suggestion") else "decision_required",
            "level": "error" if pending.get("requires_decision") else "warning",
            "session_id": sess["id"],
            "session_title": sess["title"],
            "source_message_id": pending["message_id"],
            "provider": pending["provider"],
            "summary": pending["summary"],
            "next_action_suggestion": pending.get("next_action_suggestion"),
            "requires_decision": bool(pending.get("requires_decision")),
            "stop_reason": pending.get("stop_reason"),
            "created_at": pending.get("created_at"),
        })

    for h in hosts:
        if h.get("connection_state") == "OFFLINE":
            actions.append({
                "id": f"act-host-{h['host_id']}",
                "kind": "host_offline",
                "level": "error",
                "host_id": h["host_id"],
                "title": f"{h['display_name']} 已失联（最后心跳 {h.get('heartbeat_age_seconds')} 秒前）",
                "impact": "暂停向该主机投递本机任务；重连后先对账再恢复，绝不重复执行。",
            })
        elif h.get("connection_state") == "STALE":
            actions.append({
                "id": f"act-host-{h['host_id']}",
                "kind": "host_offline",
                "level": "warning",
                "host_id": h["host_id"],
                "title": f"{h['display_name']} 心跳延迟（最后心跳 {h.get('heartbeat_age_seconds')} 秒前）",
                "impact": "桥接器正在重连或采集中；超过 180 秒无心跳将判定为失联。",
            })
        elif h.get("connection_state") == "ONLINE" and h.get("biz_status") in ("WARN", "ERROR"):
            actions.append({
                "id": f"act-host-biz-{h['host_id']}",
                "kind": "host_biz_alert",
                "level": "error" if h.get("biz_status") == "ERROR" else "warning",
                "host_id": h["host_id"],
                "title": f"{h['display_name']} 在线但业务异常：{h.get('biz_summary') or h.get('biz_status')}",
                "impact": "主机在线 ≠ 业务正常；请点开主机详情核对受影响服务。",
            })

    for p in pipelines:
        if p.get("has_issue") and p["id"].startswith("pipeline-daily-delivery"):
            warn_nodes = [n for n in p.get("nodes", []) if n.get("state") == "warn"]
            if warn_nodes:
                node0 = warn_nodes[0]
                stage_lbl = str(node0.get("label") or "未知阶段")
                detail_txt = str(node0.get("detail") or "")
                raw_txt = str(node0.get("raw_detail") or "")
                actions.append({
                    "id": f"act-pipe-{p['id']}-{stage_lbl}",
                    "kind": "pipeline_issue",
                    "level": "warning",
                    "pipeline_id": p["id"],
                    "stage_name": stage_lbl,
                    "title": f"{p['name']}：{stage_lbl}",
                    "impact": detail_txt,
                    "raw_detail": raw_txt if (raw_txt and raw_txt != detail_txt) else None,
                    "target_tab": "scheduler",
                    "suggested_prompt": (
                        f"请协同排查 ProBigA 流水线异常「{p['name']} · {stage_lbl}」。\n"
                        f"异常摘要：{detail_txt}\n"
                        "请先只读核查根因、确认是否属于合法无数据或需要补采/修复，评估对策略与复盘的影响范围，"
                        "并给出明确可执行的处置步骤（严禁伪造数据、严禁自动实盘下单）。"
                    ),
                })

    return actions


def build_overview(db_path: str | Path | None = None, *, bypass_cache: bool = False) -> dict[str, Any]:
    global _OVERVIEW_CACHE
    use_cache = not bypass_cache and not bool(os.environ.get("PYTEST_CURRENT_TEST"))
    now_mono = time.monotonic()
    if use_cache:
        with _CACHE_LOCK:
            if _OVERVIEW_CACHE is not None and (now_mono - _OVERVIEW_CACHE[0]) < _OVERVIEW_CACHE_TTL:
                return _OVERVIEW_CACHE[1]

    now = time.time()
    degraded: list[str] = []

    probe_results = _run_probes_parallel({
        "linux_health": _probe_linux_health,
        "daily_delivery": _probe_daily_delivery,
        "qmt_bridge": _probe_qmt_bridge,
        "project_workflow": _probe_project_workflow,
    })
    h_ok, h_data, h_err = probe_results["linux_health"]
    d_ok, d_data, d_err = probe_results["daily_delivery"]
    q_ok, q_data, q_err = probe_results["qmt_bridge"]
    pw_ok, pw_data, pw_err = probe_results["project_workflow"]
    for err in (h_err, d_err, q_err, pw_err):
        if err:
            degraded.append(err)
    pw_tasks = pw_data if (pw_ok and isinstance(pw_data, list)) else []

    all_stored = store.list_hosts(db_path, now=now)
    stored_aliyun = next((h for h in all_stored if h["host_id"] == "aliyun-prod"), None)
    other_hosts = [h for h in all_stored if h["host_id"] != "aliyun-prod"]
    windows_host = next((h for h in other_hosts if h["platform"].startswith("win") or "windows" in h["host_id"]), None)

    if os.name == "nt" and stored_aliyun is not None and stored_aliyun.get("connection_state") != "NEVER_SEEN":
        # Windows-hosted ProBigA + Alibaba Cloud edge gateway: use real SSH-probed Aliyun card
        # and surface local Web API / MySQL health directly on the Windows ProBigA host card.
        aliyun_card = stored_aliyun
        if windows_host is not None:
            h = h_data if isinstance(h_data, dict) else {}
            db_ok = h.get("database_ok")
            api_ok = bool(h_ok and h.get("ok") is not False)
            extra_procs = [
                {"name": "ProBigA Web API (:18000)", "running": api_ok, "detail": "主站响应正常" if api_ok else f"异常（{h_err or h.get('raw_status') or 'unhealthy'}）"},
                {"name": "MySQL 连接探测", "running": bool(db_ok), "detail": "SELECT 1 正常" if db_ok else "未就绪/未连接"},
            ]
            existing_names = {str(p.get("name") or "") for p in (windows_host.get("processes") or []) if isinstance(p, dict)}
            windows_host["processes"] = [p for p in extra_procs if p["name"] not in existing_names] + list(windows_host.get("processes") or [])
            if h.get("version_sha"):
                windows_host["version_sha"] = h["version_sha"]
                windows_host["version_match"] = h.get("version_match")
            if not api_ok or db_ok is False:
                windows_host["biz_status"] = "ERROR"
                windows_host["biz_summary"] = "Web API 或 MySQL 主库健康探测异常"
    else:
        aliyun_card = _build_aliyun_host_card(now, h_ok, h_data, h_err)
    hosts = [aliyun_card, *other_hosts]

    sessions = store.list_sessions(db_path, limit=30)
    usage = store.get_usage_snapshot(db_path, now=now)
    desktop_sessions = store.get_desktop_snapshot(db_path, now=now)
    qmt = _build_qmt_summary(q_ok, q_data, windows_host)
    pipelines = _build_pipelines(d_ok, d_data, pw_tasks, sessions)
    actions = _build_actions(hosts, sessions, pipelines)
    latest_events = store.list_events(db_path, after_seq=0, limit=1)

    online_count = sum(1 for h in hosts if h["connection_state"] == "ONLINE")
    ds_list = desktop_sessions.get("sessions") or []
    payload = {
        "status": "ok",
        "generated_at": store.iso_ts(now),
        "latest_event_seq": latest_events["latest_seq"],
        "degraded_sources": degraded,
        "summary": {
            "action_count": len(actions),
            "hosts_online": online_count,
            "hosts_total": len(hosts),
            "active_sessions": sum(1 for s in sessions if s["status"] != "COMPLETE"),
            "pipelines_with_issues": sum(1 for p in pipelines if p["has_issue"]),
            "desktop_running": sum(1 for d in ds_list if d.get("state") == "RUNNING"),
            "desktop_waiting": sum(1 for d in ds_list if d.get("source") == "codex" and d.get("state") == "WAITING_CONTINUE"),
        },
        "actions": actions,
        "desktop_sessions": desktop_sessions,
        "hosts": hosts,
        "qmt": qmt,
        "usage": usage,
        "pipelines": pipelines,
        "sessions": sessions,
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }

    if use_cache:
        with _CACHE_LOCK:
            _OVERVIEW_CACHE = (now_mono, payload)
    return payload
