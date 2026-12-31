# -*- coding: utf-8 -*-
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

from sqlalchemy import and_, insert, or_, select, update
from sqlalchemy.engine import Engine

from server.ai_bridge.schema import ai_bridge_job, ensure_ai_bridge_schema
from server.ai_bridge.stock_context import (
    build_stock_expectation_context,
    format_stock_context_for_prompt,
)
from server.common.gemini_api import generate_text

_DIRECT = "gemini-api-direct"
CHANNELS = {"stock", "general"}
SOURCES = {"antigravity_agy", "codex_gpt", "deepseek_web", "gemini_api"}
TERMINAL_STATUSES = {"completed", "failed"}
_GEMINI_SYSTEM_INSTRUCTIONS = {
    "stock": (
        "你是 ProBigA 的 A 股研究助手。仅基于用户问题与提供的系统实时事实包回答，先给核心结论与情景应对，"
        "明确标注数据截止时间与未知项，禁止编造未提供的行情、公告或持仓，并给出关键支撑压力位与失效条件，保持简洁结构化。"
    ),
    "general": "你是 ProBigA 的通用研究助手，请结合提供的系统事实（如有）用简洁、准确的中文直接回答用户问题，不编造未证实事实。",
}


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.replace(microsecond=0).isoformat() + "Z"


def serialize_job(row: Any, *, include_question: bool = True) -> dict[str, Any]:
    data = dict(row)
    payload: dict[str, Any] = {
        "request_id": data["request_uid"],
        "channel": data["channel"],
        "status": data["status"],
        "answer": data.get("answer"),
        "provider_attempt": data.get("provider_attempt"),
        "source": data.get("source"),
        "source_label": data.get("source_label"),
        "error_message": data.get("error_message"),
        "attempts": int(data.get("attempts") or 0),
        "created_at": _iso(data.get("created_at")),
        "started_at": _iso(data.get("started_at")),
        "completed_at": _iso(data.get("completed_at")),
        "updated_at": _iso(data.get("updated_at")),
    }
    if include_question:
        payload["question"] = data["question"]
    return payload


def create_job(engine: Engine, *, owner_user_id: int, channel: str, question: str, direct: bool = False) -> dict[str, Any]:
    if channel not in CHANNELS:
        raise ValueError("unsupported channel")
    ensure_ai_bridge_schema(engine)
    now = utcnow()
    values = {
        "request_uid": str(uuid4()),
        "owner_user_id": int(owner_user_id),
        "channel": channel,
        "question": question,
        "answer": None,
        "status": "processing" if direct else "queued",
        "provider_attempt": None,
        "source": None,
        "source_label": None,
        "error_message": None,
        "worker_id": _DIRECT if direct else None,
        "attempts": 0,
        "lease_expires_at": now + timedelta(seconds=120) if direct else None,
        "created_at": now,
        "started_at": None,
        "completed_at": None,
        "updated_at": now,
    }
    with engine.begin() as conn:
        result = conn.execute(insert(ai_bridge_job).values(**values))
        job_id = int(result.inserted_primary_key[0])
        row = conn.execute(select(ai_bridge_job).where(ai_bridge_job.c.id == job_id)).mappings().one()
    return serialize_job(row)


def _expire_direct(conn, now):
    conn.execute(update(ai_bridge_job).where(
        ai_bridge_job.c.status == "processing",
        ai_bridge_job.c.worker_id == _DIRECT,
        ai_bridge_job.c.lease_expires_at <= now,
    ).values(status="failed", error_message="直答任务超时，请重新提问", lease_expires_at=None,
             updated_at=now, completed_at=now))


def get_job(engine: Engine, *, owner_user_id: int, request_uid: str) -> dict[str, Any] | None:
    ensure_ai_bridge_schema(engine)
    with engine.begin() as conn:
        _expire_direct(conn, utcnow())
        row = conn.execute(
            select(ai_bridge_job).where(
                and_(
                    ai_bridge_job.c.request_uid == request_uid,
                    ai_bridge_job.c.owner_user_id == int(owner_user_id),
                    ai_bridge_job.c.channel.in_(("stock", "general")),
                )
            )
        ).mappings().first()
    return serialize_job(row) if row else None


def list_jobs(
    engine: Engine,
    *,
    owner_user_id: int,
    channel: str | None = None,
    limit: int = 20,
) -> list[dict[str, Any]]:
    ensure_ai_bridge_schema(engine)
    conditions = [ai_bridge_job.c.owner_user_id == int(owner_user_id),
                  ai_bridge_job.c.channel.in_(("stock", "general"))]
    if channel:
        if channel not in CHANNELS:
            raise ValueError("unsupported channel")
        conditions.append(ai_bridge_job.c.channel == channel)
    statement = (
        select(ai_bridge_job)
        .where(and_(*conditions))
        .order_by(ai_bridge_job.c.id.desc())
        .limit(max(1, min(int(limit), 50)))
    )
    with engine.begin() as conn:
        _expire_direct(conn, utcnow())
        rows = conn.execute(statement).mappings().all()
    return [serialize_job(row) for row in rows]


def claim_job(engine: Engine, *, worker_id: str, lease_seconds: int) -> dict[str, Any] | None:
    ensure_ai_bridge_schema(engine)
    now = utcnow()
    if worker_id == _DIRECT:
        raise ValueError("reserved worker identifier")
    expired = and_(
        or_(ai_bridge_job.c.worker_id.is_(None), ai_bridge_job.c.worker_id != _DIRECT),
        ai_bridge_job.c.status == "processing",
        ai_bridge_job.c.lease_expires_at.is_not(None),
        ai_bridge_job.c.lease_expires_at < now,
    )
    statement = (
        select(ai_bridge_job)
        .where(and_(ai_bridge_job.c.channel.in_(("stock", "general")),
                    or_(ai_bridge_job.c.status == "queued", expired)))
        .order_by(ai_bridge_job.c.id.asc())
        .limit(1)
    )
    # Production currently runs a MySQL release without SKIP LOCKED support.
    # A regular row lock still serializes the small number of local workers and
    # keeps claiming atomic on both MySQL and SQLite-backed tests.
    statement = statement.with_for_update()
    with engine.begin() as conn:
        _expire_direct(conn, now)
        row = conn.execute(statement).mappings().first()
        if row is None:
            return None
        started_at = row["started_at"] or now
        conn.execute(
            update(ai_bridge_job)
            .where(ai_bridge_job.c.id == row["id"])
            .values(
                status="processing",
                provider_attempt=None,
                source=None,
                source_label=None,
                error_message=None,
                worker_id=worker_id,
                attempts=int(row["attempts"] or 0) + 1,
                lease_expires_at=now + timedelta(seconds=max(60, int(lease_seconds))),
                started_at=started_at,
                completed_at=None,
                updated_at=now,
            )
        )
        claimed = conn.execute(
            select(ai_bridge_job).where(ai_bridge_job.c.id == row["id"])
        ).mappings().one()
    return serialize_job(claimed)


def update_progress(
    engine: Engine,
    *,
    request_uid: str,
    worker_id: str,
    provider_attempt: str,
    lease_seconds: int,
) -> bool:
    if provider_attempt not in SOURCES:
        raise ValueError("unsupported provider")
    ensure_ai_bridge_schema(engine)
    now = utcnow()
    with engine.begin() as conn:
        result = conn.execute(
            update(ai_bridge_job)
            .where(
                and_(
                    ai_bridge_job.c.request_uid == request_uid,
                    ai_bridge_job.c.channel.in_(("stock", "general")),
                    ai_bridge_job.c.status == "processing",
                    ai_bridge_job.c.worker_id == worker_id,
                    ai_bridge_job.c.lease_expires_at > now,
                )
            )
            .values(
                provider_attempt=provider_attempt,
                lease_expires_at=now + timedelta(seconds=max(60, int(lease_seconds))),
                updated_at=now,
            )
        )
    return bool(result.rowcount)
def complete_job(
    engine: Engine,
    *,
    request_uid: str,
    worker_id: str,
    status: str,
    answer: str | None,
    source: str | None,
    source_label: str | None,
    error_message: str | None,
) -> bool:
    if status not in TERMINAL_STATUSES:
        raise ValueError("unsupported terminal status")
    if status == "completed" and (source not in SOURCES or answer is None):
        raise ValueError("completed jobs require an answer and valid source")
    ensure_ai_bridge_schema(engine)
    now = utcnow()
    with engine.begin() as conn:
        result = conn.execute(
            update(ai_bridge_job)
            .where(
                and_(
                    ai_bridge_job.c.request_uid == request_uid,
                    ai_bridge_job.c.channel.in_(("stock", "general")),
                    ai_bridge_job.c.status == "processing",
                    ai_bridge_job.c.worker_id == worker_id,
                    ai_bridge_job.c.lease_expires_at > now,
                )
            )
            .values(
                status=status,
                answer=answer if status == "completed" else None,
                source=source if status == "completed" else None,
                source_label=source_label if status == "completed" else None,
                error_message=(error_message or None) if status == "failed" else None,
                lease_expires_at=None,
                completed_at=now,
                updated_at=now,
            )
        )
    return bool(result.rowcount)


def answer_job_with_gemini(
    engine: Engine,
    *,
    owner_user_id: int,
    request_uid: str,
    model: str | None = None,
    client: Any | None = None,
    allow_local: bool = False,
) -> dict[str, Any]:
    """Claim a reserved direct request once. Ordinary workers never own this job."""
    ensure_ai_bridge_schema(engine)
    now = utcnow()
    worker_id = _DIRECT
    with engine.begin() as conn:
        row = conn.execute(
            select(ai_bridge_job)
            .where(
                and_(
                    ai_bridge_job.c.request_uid == request_uid,
                    ai_bridge_job.c.owner_user_id == int(owner_user_id),
                    ai_bridge_job.c.status == "processing",
                    ai_bridge_job.c.worker_id == _DIRECT,
                    ai_bridge_job.c.attempts == 0,
                    ai_bridge_job.c.lease_expires_at > now,
                )
            )
            .with_for_update()
        ).mappings().first()
        if row is None:
            raise ValueError("reserved direct job not found for owner")
        conn.execute(
            update(ai_bridge_job)
            .where(ai_bridge_job.c.id == row["id"])
            .values(
                status="processing",
                provider_attempt="gemini_api",
                worker_id=worker_id,
                attempts=int(row["attempts"] or 0) + 1,
                started_at=row["started_at"] or now,
                lease_expires_at=now + timedelta(seconds=120),
                updated_at=now,
            )
        )
        channel = str(row["channel"])
        question = str(row["question"])

    prompt = question
    if channel in ("stock", "general"):
        try:
            ctx = build_stock_expectation_context(engine, question, channel=channel)
            ctx_text = format_stock_context_for_prompt(ctx)
            if ctx_text:
                prompt = f"{ctx_text}\n\n【用户问题】\n{question}"
        except Exception:
            pass

    try:
        result = generate_text(
            prompt,
            system_instruction=_GEMINI_SYSTEM_INSTRUCTIONS.get(channel, _GEMINI_SYSTEM_INSTRUCTIONS["general"]),
            model=model,
            client=client,
            timeout_seconds=40,
            _allow_local_agy=allow_local,
        )
        source = result.get("source", "gemini_api")
        provider = {"gemini_api": "Gemini API", "antigravity_agy": "Antigravity CLI"}[source]
        complete_job(
            engine,
            request_uid=request_uid,
            worker_id=worker_id,
            status="completed",
            answer=result["text"],
            source=source,
            source_label=f"{provider} ({result['model']})",
            error_message=None,
        )
    except Exception as exc:
        complete_job(
            engine,
            request_uid=request_uid,
            worker_id=worker_id,
            status="failed",
            answer=None,
            source=None,
            source_label=None,
            error_message=str(exc)[:1000] if isinstance(exc, ValueError) else f"Gemini 直答失败 ({type(exc).__name__})",
        )

    updated = get_job(engine, owner_user_id=owner_user_id, request_uid=request_uid)
    if updated is None:
        raise RuntimeError("job disappeared after Gemini execution")
    return updated
