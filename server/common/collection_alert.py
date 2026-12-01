# -*- coding: utf-8 -*-
"""Idempotent WeCom alerts for failed/blocked scheduled tasks."""
from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
from typing import Any, Mapping

from sqlalchemy.engine import Engine

from integrations.wecom.delivery import deliver_markdown
from server.common.config import get_wecom_webhook

log = logging.getLogger(__name__)

ALERT_STATUSES = frozenset({"failed", "blocked", "timeout"})
_BENIGN_NON_WINDOW_MARKERS = (
    "release catch-up current-snapshot publication window is not open",
    "CURRENT_SESSION_NOT_CLOSED",
)
_ERROR_LINE_RE = re.compile(
    r"(?:ERROR|FAILED|BLOCKED|TIMEOUT|DATA_BLOCKED|Exception|Error:|reason_code|error_type|detail)",
    re.IGNORECASE,
)
_VOLATILE_TOKEN_RE = re.compile(
    r"(?:\b20\d{2}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?\b"
    r"|\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b"
    r"|\b[0-9a-f]{16,64}\b"
    r"|\b(?:run|pid|task_run|history_id)[=:#\s]+\d+\b)",
    re.IGNORECASE,
)


def extract_alert_summary(output: object, *, limit: int = 500) -> str:
    """Return a concise, single-block error summary from task output."""

    text_output = str(output or "").strip()
    if not text_output:
        return "(无输出摘要)"
    lines = [line.strip() for line in text_output.splitlines() if line.strip()]
    picked: list[str] = []
    # Prefer structured JSON payload fields when the final line is a machine receipt.
    for line in reversed(lines[-6:]):
        if line.startswith("{") and line.endswith("}"):
            try:
                payload = json.loads(line)
            except Exception:
                continue
            if isinstance(payload, dict):
                parts = []
                for key in (
                    "status",
                    "stage",
                    "reason_code",
                    "error_code",
                    "error_type",
                    "detail",
                    "error_detail",
                    "message",
                ):
                    value = payload.get(key)
                    if value not in (None, "", []):
                        parts.append(f"{key}={value}")
                if parts:
                    picked.append(" | ".join(parts))
                    break
    if not picked:
        matched = [line for line in lines if _ERROR_LINE_RE.search(line)]
        picked = matched[-4:] if matched else lines[-4:]
    summary = "\n".join(picked)
    summary = re.sub(r"https?://\S+", "[url]", summary, flags=re.IGNORECASE)
    return summary[:limit]


def build_alert_idempotency_key(
    *,
    observed_at: str,
    task_type: str,
    status: str,
    summary: str,
) -> str:
    day = str(observed_at or "")[:10] or "unknown-day"
    normalized = _VOLATILE_TOKEN_RE.sub("#", summary)
    normalized = re.sub(r"\s+", " ", normalized).strip().lower()
    sig = hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:12]
    return f"collection-task-alert:{day}:{task_type}:{status}:{sig}"


def render_task_alert_markdown(
    *,
    task_name: str,
    task_type: str,
    task_id: Any,
    status: str,
    host_name: str,
    duration: int,
    exit_code: Any,
    observed_at: str,
    run_uid: str,
    summary: str,
) -> str:
    quoted = "\n".join(f"> {line}" for line in summary.splitlines())
    return (
        f"## 数据采集/任务异常通知｜{task_name}\n\n"
        f"- **状态**：`{str(status).upper()}`（退出码 `{exit_code}`，耗时 `{duration}s`）\n"
        f"- **任务**：`{task_type}`（ID `{task_id}`）\n"
        f"- **运行端**：`{host_name or '-'}`\n"
        f"- **时间**：`{observed_at}`\n"
        f"- **运行标识**：`{run_uid}`\n"
        f"- **异常摘要**：\n{quoted}"
    )


def send_task_terminal_alert(
    engine: Engine,
    *,
    identity: Mapping[str, Any],
    status: str,
    duration: int,
    exit_code: Any,
    output: object,
    observed_at: str,
) -> bool:
    """Deliver one deduplicated alert to the collection_alert WeCom group."""

    normalized_status = str(status or "").strip().lower()
    if normalized_status not in ALERT_STATUSES:
        return False
    raw_output_text = str(output or "")
    if normalized_status == "blocked" and any(
        marker in raw_output_text for marker in _BENIGN_NON_WINDOW_MARKERS
    ):
        return False
    webhook = get_wecom_webhook("collection_alert", required=False)
    if not webhook:
        return False
    task_type = str(identity.get("task_type") or "unknown").strip()
    task_name = str(identity.get("task_name") or task_type).strip()
    task_id = identity.get("task_id")
    host_name = str(identity.get("host_name") or "").strip()
    run_uid = str(identity.get("run_uid") or "").strip()
    summary = extract_alert_summary(output)
    message = render_task_alert_markdown(
        task_name=task_name,
        task_type=task_type,
        task_id=task_id,
        status=normalized_status,
        host_name=host_name,
        duration=max(0, int(duration or 0)),
        exit_code=exit_code,
        observed_at=observed_at,
        run_uid=run_uid,
        summary=summary,
    )
    key = build_alert_idempotency_key(
        observed_at=observed_at,
        task_type=task_type,
        status=normalized_status,
        summary=summary,
    )
    deliver_markdown(
        webhook,
        message,
        engine=engine,
        delivery_kind="collection_task_alert",
        webhook_kind="collection_alert",
        title=f"## 数据采集/任务异常通知｜{task_name}",
        timeout=8.0,
        idempotency_key=key,
    )
    return True


def notify_task_terminal_alert_best_effort(
    engine: Engine,
    *,
    identity: Mapping[str, Any],
    status: str,
    duration: int,
    exit_code: Any,
    output: object,
    observed_at: str,
) -> None:
    """Never block or fail scheduler terminal commits if alerting fails."""

    if str(status or "").strip().lower() not in ALERT_STATUSES:
        return
    try:
        if not get_wecom_webhook("collection_alert", required=False):
            return
    except Exception:
        return

    def _run() -> None:
        try:
            send_task_terminal_alert(
                engine,
                identity=identity,
                status=status,
                duration=duration,
                exit_code=exit_code,
                output=output,
                observed_at=observed_at,
            )
        except Exception as exc:
            log.warning(
                "Collection alert delivery skipped for %s (%s): %s",
                identity.get("task_type"),
                status,
                type(exc).__name__,
            )

    if getattr(getattr(engine, "dialect", None), "name", "") == "mysql":
        threading.Thread(
            target=_run,
            daemon=True,
            name=f"collection-alert-{str(identity.get('run_uid') or '')[:12]}",
        ).start()
    else:
        _run()
