# -*- coding: utf-8 -*-
"""Daily System Execution Ops Log & Anomaly Review Summary (Item 8).

Reuses existing ``st_scheduled_tasks`` and ``st_scheduled_task_history`` tables
plus unified paper ledger KV state (zero DDL, strictly read-only, automatic
secret/credential redaction).
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
import json
import re
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

SHANGHAI = ZoneInfo("Asia/Shanghai")

# Patterns redacted from any error/output line before returning to API callers
_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)(mysql(?:\+\w+)?://)[^\s\"']+"), r"\1***REDACTED***"),
    (re.compile(r"(?i)(https?://[^\s\"']*(?:key|token|secret|webhook|password)=)[^\s&\"']+"), r"\1***"),
    (re.compile(r"(?i)((?:mysql_url|database_url|api_key|deepseek_api_key|gemini_api_key|webhook_url|password|passwd|secret|token)\s*[:=]\s*)[^\s,;\"']+"), r"\1***"),
    (re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9._\-]+"), r"\1***"),
)

# 9 key daily pipeline milestones to check every day
KEY_PIPELINE_MILESTONES: tuple[dict[str, Any], ...] = (
    {"key": "premarket_refresh", "label": "08:30 盘前刷新", "task_id": 150, "task_type": "recommend_premarket_refresh", "scheduled_time": "08:30"},
    {"key": "early_briefing", "label": "08:45 早报", "task_id": 29, "task_type": "news_daily", "scheduled_time": "08:45"},
    {"key": "auction_confirm", "label": "09:26 竞价确认", "task_id": 146, "task_type": "battle_chain_auction", "scheduled_time": "09:26"},
    {"key": "daily_kline_111", "label": "日线入库 111", "task_id": 111, "task_type": "qmt_stock_daily_canonical", "scheduled_time": "15:45"},
    {"key": "minute_kline_112", "label": "分钟线入库 112", "task_id": 112, "task_type": "qmt_stock_minute_canonical", "scheduled_time": "15:55"},
    {"key": "daily_pool_137", "label": "确定性票池 137", "task_id": 137, "task_type": "daily_pool", "scheduled_time": "18:30"},
    {"key": "post_close_review_147", "label": "18:15 盘后复盘 147", "task_id": 147, "task_type": "battle_chain_review", "scheduled_time": "18:15"},
    {"key": "zhukuang_149", "label": "18:25 竹筐盲选 149", "task_id": 149, "task_type": "zhukuang_funnel_daily", "scheduled_time": "18:25"},
    {"key": "paper_ledger_mtm", "label": "模拟盘盯市", "task_id": None, "task_type": "unified_paper_ledger", "scheduled_time": "18:15"},
)

_WINDOWS_TASK_PREFIXES = ("qmt_", "etf_forward_", "analysis_upper_evidence_")


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def sanitize_log_summary(raw_output: str | None, *, max_len: int = 180) -> str:
    """Extract a concise, secret-redacted 1-line root-cause summary from task output."""
    text_out = str(raw_output or "").strip()
    if not text_out:
        return "无输出详情"

    chosen = ""
    # Prefer structured JSON error/reason or last traceback exception line
    lines = [ln.strip() for ln in text_out.splitlines() if ln.strip()]
    for ln in reversed(lines):
        if ln.startswith("{") and ln.endswith("}"):
            try:
                obj = json.loads(ln)
                if isinstance(obj, Mapping):
                    err = obj.get("error") or obj.get("reason") or obj.get("message") or obj.get("status")
                    if err:
                        chosen = str(err)
                        break
            except Exception:
                pass
    if not chosen:
        for ln in reversed(lines):
            if any(k in ln for k in ("Error:", "Exception:", "DATA_BLOCKED", "FAIL", "failed:", "blocked:", "RemoteDisconnected", "Timeout")):
                chosen = ln
                break
    if not chosen:
        chosen = lines[-1] if lines else text_out

    for pattern, repl in _SECRET_PATTERNS:
        chosen = pattern.sub(repl, chosen)
    chosen = re.sub(r"\s+", " ", chosen).strip()
    return chosen[:max_len] + ("…" if len(chosen) > max_len else "")


def _infer_runtime_end(host_name: str | None, task_type: str | None) -> str:
    host = str(host_name or "").strip().upper()
    if host.startswith("WIN-") or "WINDOWS" in host:
        return "Windows"
    tt = str(task_type or "").strip().lower()
    if any(tt.startswith(p) for p in _WINDOWS_TASK_PREFIXES):
        return "Windows"
    return "Linux"


def _resolve_target_date(target_date: str | None, now: datetime) -> str:
    if target_date:
        s = str(target_date).strip()[:10]
        try:
            return date.fromisoformat(s).isoformat()
        except ValueError:
            pass
    return now.date().isoformat()


def _normalize_dt(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None, microsecond=0)
    try:
        return datetime.fromisoformat(str(value).strip()[:19])
    except Exception:
        return None


def build_daily_ops_log(
    engine: Engine,
    target_date: str | None = None,
    *,
    now: datetime | None = None,
    stuck_threshold_minutes: int = 30,
) -> dict[str, Any]:
    """Build daily system execution log, 9-milestone checklist, anomaly ranking, and stuck monitor."""
    current = (now or _now_shanghai()).replace(tzinfo=None, microsecond=0)
    day_str = _resolve_target_date(target_date, current)
    day_start = f"{day_str} 00:00:00"
    day_end = f"{day_str} 23:59:59"

    with engine.connect() as conn:
        hist_rows = conn.execute(
            text(
                """
                SELECT id, task_id, task_name, task_type, run_at, finished_at,
                       status, duration, exit_code, output, host_name, scheduler_instance_id
                FROM st_scheduled_task_history
                WHERE run_at BETWEEN :s AND :e
                ORDER BY id ASC
                """
            ),
            {"s": day_start, "e": day_end},
        ).mappings().all()

        task_rows = conn.execute(
            text(
                """
                SELECT id, task_name, task_type, enabled, cron_time,
                       last_run_at, last_run_status, last_run_duration, last_run_output
                FROM st_scheduled_tasks
                """
            )
        ).mappings().all()

        # Check unified paper ledger mark-to-market status (zero-DDL KV)
        paper_ledger_state: dict[str, Any] = {}
        try:
            from server.engine.solo_risk_guard import get_unified_paper_ledger_summary
            paper_ledger_state = get_unified_paper_ledger_summary(conn)
        except Exception:
            paper_ledger_state = {}

        # Also check any currently running rows across history (even started before midnight)
        running_hist_rows = conn.execute(
            text(
                """
                SELECT id, task_id, task_name, task_type, run_at, host_name, scheduler_instance_id
                FROM st_scheduled_task_history
                WHERE status = 'running' AND finished_at IS NULL
                ORDER BY run_at ASC
                LIMIT 50
                """
            )
        ).mappings().all()

    tasks_by_id = {int(r["id"]): dict(r) for r in task_rows}
    tasks_by_type = {str(r["task_type"] or ""): dict(r) for r in task_rows if r.get("task_type")}

    # 1) Status counts
    counts: dict[str, int] = {
        "success": 0,
        "skipped": 0,
        "degraded": 0,
        "blocked": 0,
        "failed": 0,
        "running": 0,
        "timeout": 0,
        "stopped": 0,
    }
    by_task_runs: dict[int, list[dict[str, Any]]] = {}
    by_type_runs: dict[str, list[dict[str, Any]]] = {}
    anomaly_buckets: dict[tuple[int, str], dict[str, Any]] = {}

    for r in hist_rows:
        rd = dict(r)
        st = str(rd.get("status") or "").strip().lower()
        if st in counts:
            counts[st] += 1
        else:
            counts[st] = counts.get(st, 0) + 1
        tid = int(rd.get("task_id") or 0)
        tt = str(rd.get("task_type") or "")
        by_task_runs.setdefault(tid, []).append(rd)
        if tt:
            by_type_runs.setdefault(tt, []).append(rd)

        if st in {"failed", "blocked", "timeout"}:
            key = (tid, st)
            b = anomaly_buckets.get(key)
            run_at_str = str(rd.get("run_at") or "")[:19]
            if b is None:
                b = {
                    "task_id": tid,
                    "task_name": str(rd.get("task_name") or (tasks_by_id.get(tid) or {}).get("task_name") or f"task_{tid}"),
                    "task_type": tt,
                    "status": st,
                    "count": 0,
                    "last_run_at": run_at_str,
                    "host_name": str(rd.get("host_name") or ""),
                    "runtime_end": _infer_runtime_end(rd.get("host_name"), tt),
                    "summary": sanitize_log_summary(rd.get("output")),
                }
                anomaly_buckets[key] = b
            b["count"] += 1
            if run_at_str >= b["last_run_at"]:
                b["last_run_at"] = run_at_str
                b["host_name"] = str(rd.get("host_name") or b["host_name"])
                b["runtime_end"] = _infer_runtime_end(rd.get("host_name"), tt)
                b["summary"] = sanitize_log_summary(rd.get("output"))

    total_runs = sum(counts.values())
    evaluated_runs = counts["success"] + counts["degraded"] + counts["blocked"] + counts["failed"] + counts["timeout"]
    success_rate_pct = round((counts["success"] / evaluated_runs) * 100.0, 1) if evaluated_runs > 0 else None

    # 2) Key pipeline milestone checklist
    is_today = (day_str == current.date().isoformat())
    checklist: list[dict[str, Any]] = []
    for ms in KEY_PIPELINE_MILESTONES:
        sched_hhmm = str(ms["scheduled_time"])
        sched_dt = datetime.fromisoformat(f"{day_str} {sched_hhmm}:00")
        if ms["key"] == "paper_ledger_mtm":
            last_mtm = str(paper_ledger_state.get("last_review_date") or ("" if "last_review_date" in paper_ledger_state else paper_ledger_state.get("last_trade_date")) or "")[:10]
            updated_at = str(paper_ledger_state.get("updated_at") or "")[:19]
            if last_mtm >= day_str and day_str:
                ms_status = "PASS"
                detail = (
                    f"模拟净值 {paper_ledger_state.get('nav', 1.0):.4f} · "
                    f"持仓 {paper_ledger_state.get('open_positions_count', 0)} 只 · "
                    f"空仓避险 {paper_ledger_state.get('cash_defense_days', 0)} 天"
                )
                comp_at = updated_at
            elif is_today and current < sched_dt + timedelta(minutes=20):
                ms_status = "PENDING"
                detail = f"计划于 {sched_hhmm} 盘后/竞价自动盯市"
                comp_at = None
            else:
                ms_status = "MISSED"
                detail = f"尚未更新至 {day_str}（最新 {last_mtm or '无记录'}）"
                comp_at = updated_at or None
            checklist.append({
                "key": ms["key"],
                "label": ms["label"],
                "task_id": None,
                "task_type": ms["task_type"],
                "scheduled_time": sched_hhmm,
                "status": ms_status,
                "completed_at": comp_at,
                "duration_seconds": None,
                "detail": detail,
            })
            continue

        tid = ms["task_id"]
        tt = ms["task_type"]
        runs = by_task_runs.get(int(tid), []) if tid else []
        if not runs and tt:
            runs = by_type_runs.get(tt, [])

        success_runs = [x for x in runs if str(x.get("status") or "").lower() in {"success", "degraded"}]
        blocked_runs = [x for x in runs if str(x.get("status") or "").lower() == "blocked"]
        failed_runs = [x for x in runs if str(x.get("status") or "").lower() in {"failed", "timeout"}]
        skipped_runs = [x for x in runs if str(x.get("status") or "").lower() == "skipped"]
        running_runs = [x for x in runs if str(x.get("status") or "").lower() == "running"]

        if success_runs:
            last_ok = success_runs[-1]
            ms_status = "PASS"
            comp_at = str(last_ok.get("finished_at") or last_ok.get("run_at") or "")[:19]
            dur = last_ok.get("duration")
            detail = f"完成（当日成功 {len(success_runs)} 次）"
        elif running_runs:
            last_r = running_runs[-1]
            ms_status = "PENDING"
            comp_at = None
            dur = None
            detail = f"运行中（开始于 {str(last_r.get('run_at') or '')[11:19]}）"
        elif failed_runs:
            last_f = failed_runs[-1]
            ms_status = "FAIL"
            comp_at = str(last_f.get("finished_at") or last_f.get("run_at") or "")[:19]
            dur = last_f.get("duration")
            detail = sanitize_log_summary(last_f.get("output"), max_len=100)
        elif blocked_runs:
            last_b = blocked_runs[-1]
            ms_status = "BLOCKED"
            comp_at = str(last_b.get("finished_at") or last_b.get("run_at") or "")[:19]
            dur = last_b.get("duration")
            detail = sanitize_log_summary(last_b.get("output"), max_len=100)
        elif skipped_runs:
            last_s = skipped_runs[-1]
            ms_status = "PASS"
            comp_at = str(last_s.get("finished_at") or last_s.get("run_at") or "")[:19]
            dur = last_s.get("duration")
            detail = f"合法跳过：{sanitize_log_summary(last_s.get('output'), max_len=80)}"
        else:
            task_meta = tasks_by_id.get(int(tid)) if tid else tasks_by_type.get(tt)
            if is_today and current < sched_dt + timedelta(minutes=20):
                ms_status = "PENDING"
                detail = f"尚未到执行时间（{sched_hhmm}）"
            else:
                ms_status = "MISSED"
                en = (task_meta or {}).get("enabled")
                detail = "任务未启用" if en == 0 else f"当日无执行记录（计划 {sched_hhmm}）"
            comp_at = None
            dur = None

        checklist.append({
            "key": ms["key"],
            "label": ms["label"],
            "task_id": tid,
            "task_type": tt,
            "scheduled_time": sched_hhmm,
            "status": ms_status,
            "completed_at": comp_at,
            "duration_seconds": int(dur) if dur is not None else None,
            "detail": detail,
        })

    # 3) Anomalies sorted by frequency DESC, failed before blocked
    status_rank = {"failed": 0, "timeout": 1, "blocked": 2}
    anomalies = sorted(
        anomaly_buckets.values(),
        key=lambda x: (-int(x["count"]), status_rank.get(x["status"], 9), int(x["task_id"])),
    )

    # 4) Stuck running monitor
    stuck_running: list[dict[str, Any]] = []
    seen_running_tids: set[int] = set()
    for rr in running_hist_rows:
        started = _normalize_dt(rr.get("run_at"))
        if started is None:
            continue
        elapsed_min = round(max(0.0, (current - started).total_seconds() / 60.0), 1)
        if elapsed_min >= float(stuck_threshold_minutes):
            tid = int(rr.get("task_id") or 0)
            seen_running_tids.add(tid)
            stuck_running.append({
                "history_id": int(rr["id"]),
                "task_id": tid,
                "task_name": str(rr.get("task_name") or f"task_{tid}"),
                "task_type": str(rr.get("task_type") or ""),
                "started_at": started.strftime("%Y-%m-%d %H:%M:%S"),
                "elapsed_minutes": elapsed_min,
                "host_name": str(rr.get("host_name") or ""),
                "runtime_end": _infer_runtime_end(rr.get("host_name"), rr.get("task_type")),
                "scheduler_instance_id": str(rr.get("scheduler_instance_id") or ""),
            })
    # Also check st_scheduled_tasks rows stuck in last_run_status='running' without history match
    for tid, t in tasks_by_id.items():
        if str(t.get("last_run_status") or "").lower() == "running" and tid not in seen_running_tids:
            started = _normalize_dt(t.get("last_run_at"))
            if started is not None:
                elapsed_min = round(max(0.0, (current - started).total_seconds() / 60.0), 1)
                if elapsed_min >= float(stuck_threshold_minutes):
                    stuck_running.append({
                        "history_id": None,
                        "task_id": tid,
                        "task_name": str(t.get("task_name") or f"task_{tid}"),
                        "task_type": str(t.get("task_type") or ""),
                        "started_at": started.strftime("%Y-%m-%d %H:%M:%S"),
                        "elapsed_minutes": elapsed_min,
                        "host_name": "",
                        "runtime_end": _infer_runtime_end("", t.get("task_type")),
                        "scheduler_instance_id": "",
                    })

    passed_cnt = sum(1 for c in checklist if c["status"] == "PASS")
    failed_task_ids = {a["task_id"] for a in anomalies if a["status"] in {"failed", "timeout"}}

    return {
        "status": "ok",
        "date": day_str,
        "generated_at": current.strftime("%Y-%m-%d %H:%M:%S"),
        "summary": {
            "total_runs": total_runs,
            "evaluated_runs": evaluated_runs,
            "success_rate_pct": success_rate_pct,
            "counts": counts,
            "failed_task_count": len(failed_task_ids),
            "stuck_running_count": len(stuck_running),
            "key_pipeline_passed": passed_cnt,
            "key_pipeline_total": len(checklist),
            "key_pipeline_pass_rate_pct": round(passed_cnt / len(checklist) * 100.0, 1) if checklist else 0.0,
        },
        "key_pipeline_checklist": checklist,
        "anomalies": anomalies,
        "stuck_running": stuck_running,
    }


def build_system_ops_health_summary(
    engine: Engine,
    target_date: str | None = None,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Lightweight ops health summary embedded in solo_cockpit for 1-glance daily review."""
    ops = build_daily_ops_log(engine, target_date=target_date, now=now)
    sm = ops["summary"]
    top3 = [
        {
            "task_id": a["task_id"],
            "task_name": a["task_name"],
            "status": a["status"],
            "count": a["count"],
            "runtime_end": a["runtime_end"],
            "summary": a["summary"],
        }
        for a in ops["anomalies"][:3]
    ]
    failed_cnt = int(sm["failed_task_count"])
    stuck_cnt = int(sm["stuck_running_count"])
    if failed_cnt == 0 and stuck_cnt == 0:
        health_status, tone = "HEALTHY", "safe"
    elif failed_cnt <= 3 and stuck_cnt == 0:
        health_status, tone = "WARN", "warning"
    else:
        health_status, tone = "DEGRADED", "danger"

    return {
        "date": ops["date"],
        "status": health_status,
        "tone": tone,
        "key_pipeline_passed": sm["key_pipeline_passed"],
        "key_pipeline_total": sm["key_pipeline_total"],
        "key_pipeline_pass_rate_pct": sm["key_pipeline_pass_rate_pct"],
        "failed_task_count": failed_cnt,
        "failed_run_count": int(sm["counts"].get("failed", 0)),
        "blocked_run_count": int(sm["counts"].get("blocked", 0)),
        "stuck_running_count": stuck_cnt,
        "top_anomalies": top3,
        "detail_url": f"/api/system/daily-ops-log?date={ops['date']}",
    }
