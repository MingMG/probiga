# -*- coding: utf-8 -*-
"""API router for ProBigA Panoramic Command Center.

Browser endpoints (/api/command-center/*) are protected by ProBigA's standard
operator authentication middleware. Worker endpoints (/api/command-center/worker/*)
are strictly authenticated via X-ProBigA-AI-Bridge-Token; browsers never hold
the worker token.
"""
from __future__ import annotations

import secrets
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Header, HTTPException, Path, Query, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator

from server.command_center import aggregator, store
from server.common.config import get_ai_bridge_config

router = APIRouter(prefix="/command-center", tags=["command-center"])
_NO_CACHE = {"Cache-Control": "no-store"}


def _require_worker_token(supplied: str | None) -> dict[str, Any]:
    config = get_ai_bridge_config()
    expected = str(config.get("token") or "")
    if not expected:
        raise HTTPException(status_code=503, detail="Command center worker bridge is not configured")
    if not supplied or not secrets.compare_digest(supplied.strip(), expected):
        raise HTTPException(status_code=401, detail="Invalid AI bridge worker token")
    return config


class ChecklistItemInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: str = Field(min_length=1, max_length=240)
    owner: Literal["gpt", "gemini", "joint"] = "joint"
    state: Literal["PENDING", "ACTIVE", "DONE", "BLOCKED"] = "PENDING"


class SessionCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: str = Field(min_length=1, max_length=160)
    goal: str = Field(default="", max_length=4000)
    mode: Literal["both", "gemini", "gpt"] = "both"
    known_total: bool = False
    checklist: list[ChecklistItemInput] = Field(default_factory=list, max_length=32)
    initial_prompt: str | None = Field(default=None, max_length=12000)
    gemini_role: str | None = Field(default=None, max_length=100)
    gpt_role: str | None = Field(default=None, max_length=100)
    write_owner: Literal["none", "gemini", "gpt"] = "none"
    worktree_path: str | None = Field(default=None, max_length=260)
    auto_max_rounds: int = Field(default=5, ge=1, le=10)
    auto_budget_minutes: int = Field(default=30, ge=5, le=120)
    idempotency_key: str | None = Field(default=None, max_length=96)

    @field_validator("title")
    @classmethod
    def non_blank_title(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("title cannot be blank")
        return v.strip()


class MessageCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    content: str = Field(min_length=1, max_length=12000)
    target: Literal["gemini", "gpt", "both"] | None = None
    tag: str = Field(default="网页直发", max_length=80)
    quote_message_id: str | None = Field(default=None, max_length=96)
    is_continue_suggestion: bool = False
    idempotency_key: str | None = Field(default=None, max_length=96)

    @field_validator("content")
    @classmethod
    def non_blank_content(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("content cannot be blank")
        return v.strip()


class AutoContinueRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool
    max_rounds: int | None = Field(default=None, ge=1, le=10)
    budget_minutes: int | None = Field(default=None, ge=5, le=120)
    stop_reason: str | None = Field(default=None, max_length=200)


class ChecklistMutationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["add", "update"]
    item_id: str | None = Field(default=None, max_length=96)
    title: str | None = Field(default=None, max_length=240)
    owner: Literal["gpt", "gemini", "joint"] | None = None
    state: Literal["PENDING", "ACTIVE", "DONE", "BLOCKED"] | None = None
    evidence_note: str | None = Field(default=None, max_length=400)


class HostRegisterRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    host_id: str = Field(min_length=1, max_length=96, pattern=r"^[A-Za-z0-9_.:-]+$")
    display_name: str = Field(min_length=1, max_length=120)
    role: str = Field(min_length=1, max_length=160)
    platform: Literal["linux", "windows", "macos"] = "linux"


class WorkerHeartbeatRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    host_id: str = Field(min_length=1, max_length=96, pattern=r"^[A-Za-z0-9_.:-]+$")
    display_name: str = Field(min_length=1, max_length=120)
    role: str = Field(min_length=1, max_length=160)
    platform: str = Field(default="windows", max_length=32)
    biz_status: Literal["OK", "WARN", "ERROR", "UNKNOWN"] = "OK"
    biz_summary: str = Field(default="", max_length=400)
    cpu_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    mem_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    disk_free_gb: float | None = Field(default=None, ge=0.0)
    disk_used_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    version_sha: str | None = Field(default=None, max_length=64)
    version_match: bool | None = None
    processes: list[dict[str, Any]] = Field(default_factory=list, max_length=20)
    worktrees: list[dict[str, Any]] = Field(default_factory=list, max_length=24)
    meta: dict[str, Any] = Field(default_factory=dict)
    usage_snapshot: dict[str, Any] | None = None
    desktop_sessions: dict[str, Any] | None = None


class DesktopSessionAttachRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source: Literal["codex", "antigravity"] = "codex"
    external_id: str = Field(min_length=4, max_length=128)
    title: str = Field(min_length=1, max_length=160)
    cwd: str | None = Field(default=None, max_length=260)
    last_reply: str | None = Field(default=None, max_length=8000)
    suggested_next: str | None = Field(default=None, max_length=2000)
    mode: Literal["both", "gemini", "gpt"] = "gpt"
    initial_prompt: str | None = Field(default=None, max_length=20000)
    auto_continue: bool = False
    auto_max_rounds: int = Field(default=5, ge=1, le=10)
    auto_budget_minutes: int = Field(default=60, ge=5, le=120)
    idempotency_key: str | None = Field(default=None, max_length=128)


class WorkerClaimRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    worker_id: str = Field(min_length=1, max_length=120)
    providers: list[Literal["gemini", "gpt"]] = Field(default_factory=lambda: ["gemini", "gpt"])


class WorkerProgressRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    worker_id: str = Field(min_length=1, max_length=120)
    generation: int = Field(ge=1)
    progress_text: str = Field(min_length=1, max_length=400)
    step_label: str | None = Field(default=None, max_length=120)
    provider_session_id: str | None = Field(default=None, max_length=128)
    turn_id: str | None = Field(default=None, max_length=128)


class WorkerCompleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    worker_id: str = Field(min_length=1, max_length=120)
    generation: int = Field(ge=1)
    status: Literal["completed", "failed"]
    reply_text: str | None = Field(default=None, max_length=40000)
    next_action_suggestion: str | None = Field(default=None, max_length=2000)
    requires_decision: bool = False
    stop_reason: str | None = Field(default=None, max_length=200)
    provider_session_id: str | None = Field(default=None, max_length=128)
    turn_id: str | None = Field(default=None, max_length=128)
    tokens: dict[str, Any] | None = None
    elapsed_ms: int | None = Field(default=None, ge=0, le=3_600_000)
    error_message: str | None = Field(default=None, max_length=800)


# ---------------------------------------------------------------------------
# Browser Operator Endpoints
# ---------------------------------------------------------------------------


@router.get("/overview")
def get_overview(response: Response, fresh: bool = Query(default=False)):
    response.headers.update(_NO_CACHE)
    return aggregator.build_overview(bypass_cache=fresh)


@router.get("/events")
def get_events(
    response: Response,
    after: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=200),
):
    response.headers.update(_NO_CACHE)
    return {"status": "ok", **store.list_events(None, after_seq=after, limit=limit)}


@router.get("/sessions/{session_id}")
def get_session(
    session_id: Annotated[str, Path(pattern=r"^[A-Za-z0-9_.:-]{1,96}$")],
    response: Response,
):
    response.headers.update(_NO_CACHE)
    detail = store.get_session_detail(None, session_id)
    if detail is None:
        raise HTTPException(status_code=404, detail="未找到该协作会话", headers=_NO_CACHE)
    return {"status": "ok", "session": detail}


@router.post("/sessions", status_code=201)
def create_session(payload: SessionCreateRequest, response: Response):
    response.headers.update(_NO_CACHE)
    try:
        detail = store.create_session(
            None,
            title=payload.title,
            goal=payload.goal or payload.title,
            mode=payload.mode,
            known_total=payload.known_total,
            checklist=[item.model_dump() for item in payload.checklist],
            initial_prompt=payload.initial_prompt,
            gemini_role=payload.gemini_role,
            gpt_role=payload.gpt_role,
            write_owner=payload.write_owner,
            worktree_path=payload.worktree_path,
            auto_max_rounds=payload.auto_max_rounds,
            auto_budget_minutes=payload.auto_budget_minutes,
            idempotency_key=payload.idempotency_key,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc), headers=_NO_CACHE) from exc
    aggregator.invalidate_overview_cache()
    return {"status": "ok", "session": detail}


@router.post("/sessions/{session_id}/messages", status_code=202)
def send_message(
    session_id: Annotated[str, Path(pattern=r"^[A-Za-z0-9_.:-]{1,96}$")],
    payload: MessageCreateRequest,
    response: Response,
):
    response.headers.update(_NO_CACHE)
    try:
        msg = store.post_message(
            None,
            session_id=session_id,
            content=payload.content,
            target=payload.target,
            tag=payload.tag,
            quote_message_id=payload.quote_message_id,
            is_continue_suggestion=payload.is_continue_suggestion,
            idempotency_key=payload.idempotency_key,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="未找到该协作会话", headers=_NO_CACHE) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc), headers=_NO_CACHE) from exc
    aggregator.invalidate_overview_cache()
    return {"status": "ok", "message": msg}


@router.post("/sessions/{session_id}/auto-continue")
def set_auto_continue(
    session_id: Annotated[str, Path(pattern=r"^[A-Za-z0-9_.:-]{1,96}$")],
    payload: AutoContinueRequest,
    response: Response,
):
    response.headers.update(_NO_CACHE)
    try:
        detail = store.configure_auto_continue(
            None,
            session_id=session_id,
            enabled=payload.enabled,
            max_rounds=payload.max_rounds,
            budget_minutes=payload.budget_minutes,
            stop_reason=payload.stop_reason,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="未找到该协作会话", headers=_NO_CACHE) from exc
    aggregator.invalidate_overview_cache()
    return {"status": "ok", "session": detail}


@router.patch("/sessions/{session_id}/checklist")
def mutate_checklist(
    session_id: Annotated[str, Path(pattern=r"^[A-Za-z0-9_.:-]{1,96}$")],
    payload: ChecklistMutationRequest,
    response: Response,
):
    response.headers.update(_NO_CACHE)
    try:
        detail = store.update_checklist(
            None,
            session_id=session_id,
            action=payload.action,
            item_id=payload.item_id,
            title=payload.title,
            owner=payload.owner,
            state=payload.state,
            evidence_note=payload.evidence_note,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc), headers=_NO_CACHE) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc), headers=_NO_CACHE) from exc
    aggregator.invalidate_overview_cache()
    return {"status": "ok", "session": detail}


@router.post("/deliveries/{delivery_id}/cancel")
def cancel_queued_delivery(
    delivery_id: Annotated[str, Path(pattern=r"^[A-Za-z0-9_.:-]{1,96}$")],
    response: Response,
):
    response.headers.update(_NO_CACHE)
    try:
        detail = store.cancel_delivery(None, delivery_id=delivery_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="未找到该投递记录", headers=_NO_CACHE) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc), headers=_NO_CACHE) from exc
    aggregator.invalidate_overview_cache()
    return {"status": "ok", "session": detail}


@router.post("/desktop-sessions/attach", status_code=201)
def attach_desktop_session(payload: DesktopSessionAttachRequest, response: Response):
    response.headers.update(_NO_CACHE)
    try:
        detail = store.attach_desktop_session(
            None,
            source=payload.source,
            external_id=payload.external_id,
            title=payload.title,
            cwd=payload.cwd,
            last_reply=payload.last_reply,
            suggested_next=payload.suggested_next,
            mode=payload.mode,
            initial_prompt=payload.initial_prompt,
            auto_continue=payload.auto_continue,
            auto_max_rounds=payload.auto_max_rounds,
            auto_budget_minutes=payload.auto_budget_minutes,
            idempotency_key=payload.idempotency_key,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc), headers=_NO_CACHE) from exc
    aggregator.invalidate_overview_cache()
    return {"status": "ok", "session": detail}


@router.post("/hosts/register", status_code=201)
def register_host(payload: HostRegisterRequest, response: Response):
    response.headers.update(_NO_CACHE)
    try:
        res = store.register_host_node(
            None,
            host_id=payload.host_id,
            display_name=payload.display_name,
            role=payload.role,
            platform=payload.platform,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc), headers=_NO_CACHE) from exc
    aggregator.invalidate_overview_cache()
    return {"status": "ok", "host": res}


# ---------------------------------------------------------------------------
# Worker / Host Agent Endpoints (Worker Token Auth Only)
# ---------------------------------------------------------------------------


@router.post("/worker/heartbeat")
def worker_heartbeat(
    payload: WorkerHeartbeatRequest,
    x_probiga_ai_bridge_token: str | None = Header(default=None),
):
    _require_worker_token(x_probiga_ai_bridge_token)
    data = payload.model_dump()
    usage_snap = data.pop("usage_snapshot", None)
    desktop_snap = data.pop("desktop_sessions", None)
    try:
        host_res = store.upsert_host_heartbeat(None, data)
        usage_res = None
        if isinstance(usage_snap, dict) and usage_snap:
            usage_res = store.upsert_usage_snapshot(None, source_key=payload.host_id, snapshot=usage_snap)
        desktop_res = None
        if isinstance(desktop_snap, dict) and desktop_snap:
            desktop_res = store.upsert_desktop_snapshot(None, source_key=payload.host_id, snapshot=desktop_snap)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    aggregator.invalidate_overview_cache()
    return {"status": "ok", "host": host_res, "usage": usage_res, "desktop_sessions": desktop_res}


@router.post("/worker/claim")
def worker_claim(
    payload: WorkerClaimRequest,
    x_probiga_ai_bridge_token: str | None = Header(default=None),
):
    cfg = _require_worker_token(x_probiga_ai_bridge_token)
    lease_sec = int(cfg.get("lease_seconds") or 300)
    delivery = store.claim_next_delivery(
        None,
        worker_id=payload.worker_id,
        providers=list(payload.providers),
        lease_seconds=min(lease_sec, 600),
    )
    if delivery is not None:
        aggregator.invalidate_overview_cache()
    return {"status": "ok", "delivery": delivery}


@router.post("/worker/deliveries/{delivery_id}/progress")
def worker_progress(
    delivery_id: Annotated[str, Path(pattern=r"^[A-Za-z0-9_.:-]{1,96}$")],
    payload: WorkerProgressRequest,
    x_probiga_ai_bridge_token: str | None = Header(default=None),
):
    cfg = _require_worker_token(x_probiga_ai_bridge_token)
    lease_sec = int(cfg.get("lease_seconds") or 300)
    ok = store.update_delivery_progress(
        None,
        delivery_id=delivery_id,
        worker_id=payload.worker_id,
        generation=payload.generation,
        progress_text=payload.progress_text,
        step_label=payload.step_label,
        provider_session_id=payload.provider_session_id,
        turn_id=payload.turn_id,
        lease_seconds=min(lease_sec, 600),
    )
    if not ok:
        raise HTTPException(status_code=409, detail="Delivery lease or generation no longer matches")
    aggregator.invalidate_overview_cache()
    return {"status": "ok"}


@router.post("/worker/deliveries/{delivery_id}/complete")
def worker_complete(
    delivery_id: Annotated[str, Path(pattern=r"^[A-Za-z0-9_.:-]{1,96}$")],
    payload: WorkerCompleteRequest,
    x_probiga_ai_bridge_token: str | None = Header(default=None),
):
    _require_worker_token(x_probiga_ai_bridge_token)
    try:
        res = store.complete_delivery(
            None,
            delivery_id=delivery_id,
            worker_id=payload.worker_id,
            generation=payload.generation,
            status=payload.status,
            reply_text=payload.reply_text,
            next_action_suggestion=payload.next_action_suggestion,
            requires_decision=payload.requires_decision,
            stop_reason=payload.stop_reason,
            provider_session_id=payload.provider_session_id,
            turn_id=payload.turn_id,
            tokens=payload.tokens,
            elapsed_ms=payload.elapsed_ms,
            error_message=payload.error_message,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if res is None:
        raise HTTPException(status_code=409, detail="Delivery lease or generation no longer matches")
    aggregator.invalidate_overview_cache()
    return {"status": "ok", "result": res}
