# -*- coding: utf-8 -*-
from __future__ import annotations

import json
import secrets
from typing import Any, Literal

from fastapi import APIRouter, Header, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator

from server.ai_bridge.service import (
    _GEMINI_SYSTEM_INSTRUCTIONS,
    answer_job_with_gemini,
    claim_job,
    complete_job,
    create_job,
    get_job,
    list_jobs,
    update_progress,
)
from server.ai_bridge.research import (
    ResearchBridgeError, claim_research, progress_research,
    complete_research, research_state, get_research_engine,
)
from server.ai_bridge.stock_context import build_stock_expectation_context
from server.api.routers._engine import get_engine
from server.common.config import get_ai_bridge_config
from server.common.gemini_api import (
    GeminiAPIError,
    GeminiNotConfiguredError,
    get_gemini_usage_summary,
    is_gemini_configured,
    run_quant_assistant,
    score_announcement_signal,
    stream_text,
)
from server.common.knowledge_base import (
    list_stock_logic_notes,
    list_upcoming_calendar_events,
    search_knowledge_base,
)

router = APIRouter(prefix="/ai-bridge", tags=["ai-bridge"])


class QuestionCreate(BaseModel):
    channel: Literal["stock", "general"]
    question: str = Field(min_length=1, max_length=8000)
    provider: Literal["auto", "gemini_api"] = "auto"
    model: str | None = Field(default=None, max_length=80)

    @field_validator("question")
    @classmethod
    def question_must_contain_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("question cannot be blank")
        return value


class SignalDecisionRequest(BaseModel):
    evidence_text: str = Field(min_length=1, max_length=20000)
    stock_label: str | None = Field(default=None, max_length=80)
    model: str | None = Field(default=None, max_length=80)

    @field_validator("evidence_text")
    @classmethod
    def evidence_must_contain_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("evidence_text cannot be blank")
        return value


class GeminiStreamRequest(BaseModel):
    channel: Literal["stock", "general"] = "stock"
    question: str = Field(min_length=1, max_length=8000)
    previous_interaction_id: str | None = Field(default=None, max_length=160)
    model: str | None = Field(default=None, max_length=80)

    @field_validator("question")
    @classmethod
    def stream_question_must_contain_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("question cannot be blank")
        return value


class QuantAssistantRequest(BaseModel):
    question: str = Field(min_length=1, max_length=8000)
    previous_interaction_id: str | None = Field(default=None, max_length=160)
    model: str | None = Field(default=None, max_length=80)
    max_rounds: int = Field(default=4, ge=1, le=6)

    @field_validator("question")
    @classmethod
    def assistant_question_must_contain_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("question cannot be blank")
        return value


_QUANT_ASSISTANT_TOOLS: list[dict[str, Any]] = [
    {
        "type": "function",
        "name": "get_stock_context",
        "description": "Query ProBigA's live read-only stock fact pack (latest market overview, K-line, volume/capital, and announcements) for an A-share stock code or name.",
        "parameters": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Stock code (e.g. 600519) or company name"},
            },
            "required": ["query"],
        },
    },
    {
        "type": "function",
        "name": "search_knowledge",
        "description": "Search the user's ProBigA personal review knowledge base for historical notes and trading playbooks.",
        "parameters": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Search keywords or topic"},
                "top_k": {"type": "integer", "description": "Max passages to return (1-6)"},
            },
            "required": ["query"],
        },
    },
    {
        "type": "function",
        "name": "list_stock_notes",
        "description": "List saved stock logic cards and funnel stages from ProBigA's research desk.",
        "parameters": {
            "type": "object",
            "properties": {
                "starred_only": {"type": "boolean", "description": "If true, return only starred focus stocks"},
            },
        },
    },
    {
        "type": "function",
        "name": "get_upcoming_calendar",
        "description": "Get upcoming A-share/global macro and theme catalyst calendar events.",
        "parameters": {
            "type": "object",
            "properties": {
                "horizon_days": {"type": "integer", "description": "Days ahead to look (1-90, default 14)"},
            },
        },
    },
]


class WorkerClaim(BaseModel):
    worker_id: str = Field(min_length=1, max_length=120)


class WorkerProgress(BaseModel):
    worker_id: str = Field(min_length=1, max_length=120)
    provider_attempt: Literal["antigravity_agy", "codex_gpt", "deepseek_web", "gemini_api"]


class WorkerComplete(BaseModel):
    worker_id: str = Field(min_length=1, max_length=120)
    status: Literal["completed", "failed"]
    answer: str | None = Field(default=None, max_length=200000)
    source: Literal["antigravity_agy", "codex_gpt", "deepseek_web", "gemini_api"] | None = None
    source_label: str | None = Field(default=None, max_length=80)
    error_message: str | None = Field(default=None, max_length=1000)


def _owner_user_id(request: Request) -> int:
    user = getattr(request.state, "auth_user", None)
    return int(getattr(user, "id", 0) or 0)


def _require_worker_token(supplied: str | None) -> dict[str, object]:
    config = get_ai_bridge_config()
    expected = str(config.get("token") or "")
    if not expected:
        raise HTTPException(status_code=503, detail="AI bridge worker is not configured")
    if not supplied or not secrets.compare_digest(supplied.strip(), expected):
        raise HTTPException(status_code=401, detail="Invalid AI bridge worker token")
    return config


@router.post("/questions", status_code=202)
def submit_question(payload: QuestionCreate, request: Request):
    owner_id = _owner_user_id(request)
    if payload.provider == "gemini_api" and not is_gemini_configured():
        raise HTTPException(status_code=503, detail="Gemini API is not configured (set GEMINI_API_KEY)")
    engine = get_engine()
    job = create_job(
        engine,
        owner_user_id=owner_id,
        channel=payload.channel,
        question=payload.question,
    )
    if payload.provider == "gemini_api":
        job = answer_job_with_gemini(
            engine,
            owner_user_id=owner_id,
            request_uid=str(job["request_id"]),
            model=payload.model,
        )
    return {"status": "ok", "job": job}


@router.get("/gemini/usage")
def gemini_usage():
    return {"status": "ok", "usage": get_gemini_usage_summary()}


@router.post("/decisions/score-signal")
def score_signal_decision(payload: SignalDecisionRequest):
    try:
        decision = score_announcement_signal(
            payload.evidence_text,
            stock_label=payload.stock_label,
            model=payload.model,
        )
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"status": "ok", "decision": decision}


@router.post("/gemini/stream")
def gemini_stream_chat(payload: GeminiStreamRequest):
    if not is_gemini_configured():
        raise HTTPException(status_code=503, detail="Gemini API is not configured (set GEMINI_API_KEY)")

    sys_inst = _GEMINI_SYSTEM_INSTRUCTIONS.get(payload.channel, _GEMINI_SYSTEM_INSTRUCTIONS["general"])

    def _event_stream():
        try:
            for item in stream_text(
                payload.question,
                system_instruction=sys_inst,
                model=payload.model,
                previous_interaction_id=payload.previous_interaction_id,
                store=True,
            ):
                yield f"data: {json.dumps(item, ensure_ascii=False)}\n\n"
        except (GeminiNotConfiguredError, GeminiAPIError, ValueError) as exc:
            yield f"data: {json.dumps({'type': 'error', 'detail': str(exc)}, ensure_ascii=False)}\n\n"

    return StreamingResponse(
        _event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.post("/quant-assistant")
def quant_research_assistant(payload: QuantAssistantRequest):
    if not is_gemini_configured():
        raise HTTPException(status_code=503, detail="Gemini API is not configured (set GEMINI_API_KEY)")

    def _tool_stock_context(query: str) -> dict[str, Any]:
        try:
            engine = get_engine()
        except Exception as exc:
            return {"error": f"database unavailable: {exc}"}
        return build_stock_expectation_context(engine, str(query), channel="stock")

    def _tool_search_kb(query: str, top_k: int = 4) -> list[dict[str, Any]]:
        return search_knowledge_base(str(query), top_k=max(1, min(6, int(top_k or 4))))

    def _tool_stock_notes(starred_only: bool = False) -> list[dict[str, Any]]:
        return list_stock_logic_notes(starred_only=bool(starred_only))

    def _tool_calendar(horizon_days: int = 14) -> list[dict[str, Any]]:
        return list_upcoming_calendar_events(horizon_days=max(1, min(90, int(horizon_days or 14))))

    handlers = {
        "get_stock_context": _tool_stock_context,
        "search_knowledge": _tool_search_kb,
        "list_stock_notes": _tool_stock_notes,
        "get_upcoming_calendar": _tool_calendar,
    }
    sys_inst = (
        "你是 ProBigA 量化投研工具助手。优先调用可用工具获取系统真实行情、个股逻辑笔记、"
        "个人复盘知识库和催化日历后再作答；严格区分工具返回事实与未知项，禁止编造价格、公告或财务数据。"
    )
    try:
        result = run_quant_assistant(
            payload.question,
            tool_declarations=_QUANT_ASSISTANT_TOOLS,
            tool_handlers=handlers,
            system_instruction=sys_inst,
            previous_interaction_id=payload.previous_interaction_id,
            model=payload.model,
            max_rounds=payload.max_rounds,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"status": "ok", "result": result}


@router.get("/questions")
def recent_questions(
    request: Request,
    channel: Literal["stock", "general"] | None = None,
    limit: int = Query(default=20, ge=1, le=50),
):
    jobs = list_jobs(
        get_engine(),
        owner_user_id=_owner_user_id(request),
        channel=channel,
        limit=limit,
    )
    return {"status": "ok", "jobs": jobs}


@router.get("/questions/{request_id}")
def question_status(request_id: str, request: Request):
    job = get_job(
        get_engine(),
        owner_user_id=_owner_user_id(request),
        request_uid=request_id,
    )
    if job is None:
        raise HTTPException(status_code=404, detail="Question not found")
    return {"status": "ok", "job": job}


@router.post("/worker/claim")
def worker_claim(
    payload: WorkerClaim,
    x_probiga_ai_bridge_token: str | None = Header(default=None),
):
    config = _require_worker_token(x_probiga_ai_bridge_token)
    engine = get_engine()
    job = claim_job(
        engine,
        worker_id=payload.worker_id,
        lease_seconds=int(config["lease_seconds"]),
    )
    if job is not None and job.get("channel") in ("stock", "general"):
        try:
            job["stock_context"] = build_stock_expectation_context(
                engine,
                str(job.get("question") or ""),
                channel=str(job.get("channel") or "stock"),
            )
        except Exception:
            job["stock_context"] = None
    return {"status": "ok", "job": job}


@router.post("/worker/{request_id}/progress")
def worker_progress(
    request_id: str,
    payload: WorkerProgress,
    x_probiga_ai_bridge_token: str | None = Header(default=None),
):
    config = _require_worker_token(x_probiga_ai_bridge_token)
    updated = update_progress(
        get_engine(),
        request_uid=request_id,
        worker_id=payload.worker_id,
        provider_attempt=payload.provider_attempt,
        lease_seconds=int(config["lease_seconds"]),
    )
    if not updated:
        raise HTTPException(status_code=409, detail="Job lease is no longer owned by this worker")
    return {"status": "ok"}
@router.post("/worker/{request_id}/complete")
def worker_complete(
    request_id: str,
    payload: WorkerComplete,
    x_probiga_ai_bridge_token: str | None = Header(default=None),
):
    _require_worker_token(x_probiga_ai_bridge_token)
    try:
        updated = complete_job(
            get_engine(),
            request_uid=request_id,
            worker_id=payload.worker_id,
            status=payload.status,
            answer=payload.answer,
            source=payload.source,
            source_label=payload.source_label,
            error_message=payload.error_message,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if not updated:
        raise HTTPException(status_code=409, detail="Job lease is no longer owned by this worker")
    return {"status": "ok"}


class ResearchWorkerClaim(BaseModel):
    model_config = ConfigDict(extra="forbid")
    worker_id: str = Field(min_length=1, max_length=120)


class ResearchWorkerProgress(ResearchWorkerClaim):
    claim_generation: int = Field(ge=1)


class ResearchWorkerComplete(ResearchWorkerProgress):
    status: Literal["completed", "failed"]
    raw_response: str | None = Field(default=None, max_length=60000)
    provider_receipt: dict | None = None
    error_message: str | None = Field(default=None, max_length=1000)


def _research_error(exc):
    if isinstance(exc, ValueError):
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/worker/research/claim")
def research_worker_claim(payload: ResearchWorkerClaim,
                          x_probiga_ai_bridge_token: str | None = Header(default=None)):
    config = _require_worker_token(x_probiga_ai_bridge_token)
    job = claim_research(get_research_engine(get_engine()), worker_id=payload.worker_id,
                         lease_seconds=int(config["lease_seconds"]))
    return {"status": "ok", "job": job}


@router.post("/worker/research/{request_id}/progress")
def research_worker_progress(request_id: str, payload: ResearchWorkerProgress,
                             x_probiga_ai_bridge_token: str | None = Header(default=None)):
    config = _require_worker_token(x_probiga_ai_bridge_token)
    try:
        job = progress_research(get_research_engine(get_engine()), request_id=request_id, worker_id=payload.worker_id,
                                claim_generation=payload.claim_generation,
                                lease_seconds=int(config["lease_seconds"]))
    except (ValueError, ResearchBridgeError) as exc:
        _research_error(exc)
    if job is None:
        raise HTTPException(status_code=409, detail="Research owner, generation or active lease differs")
    return {"status": "ok", "job": job}


@router.post("/worker/research/{request_id}/complete")
def research_worker_complete(request_id: str, payload: ResearchWorkerComplete,
                             x_probiga_ai_bridge_token: str | None = Header(default=None)):
    _require_worker_token(x_probiga_ai_bridge_token)
    try:
        result = complete_research(get_research_engine(get_engine()), request_id=request_id, **payload.model_dump())
    except (ValueError, ResearchBridgeError) as exc:
        _research_error(exc)
    if result is None:
        raise HTTPException(status_code=409, detail="Research completion lost its owner, generation or lease")
    return {"status": "ok", "result": result}


@router.get("/worker/research/{request_id}")
def research_worker_state(request_id: str, worker_id: str = Query(min_length=1, max_length=120),
                          claim_generation: int = Query(ge=1),
                          x_probiga_ai_bridge_token: str | None = Header(default=None)):
    _require_worker_token(x_probiga_ai_bridge_token)
    try:
        result = research_state(get_research_engine(get_engine()), request_id=request_id, worker_id=worker_id,
                                claim_generation=claim_generation)
    except (ValueError, ResearchBridgeError) as exc:
        _research_error(exc)
    if result is None:
        raise HTTPException(status_code=409, detail="Research readback owner or generation differs")
    return {"status": "ok", "result": result}
