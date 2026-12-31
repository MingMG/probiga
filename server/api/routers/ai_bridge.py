# -*- coding: utf-8 -*-
from __future__ import annotations

import json
import secrets
from typing import Literal

from fastapi import APIRouter, Header, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator

from server.ai_bridge.service import (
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
    batch_score_signals,
    create_live_ephemeral_token,
    get_deep_research_status,
    get_gemini_usage_summary,
    is_gemini_configured,
    list_deep_research_jobs,
    score_announcement_signal,
    start_deep_research,
    stream_text_with_tools,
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


class DeepResearchCreate(BaseModel):
    topic: str = Field(min_length=4, max_length=4000)
    agent: Literal["deep-research-preview-04-2026", "deep-research-max-preview-04-2026"] | None = None

    @field_validator("topic")
    @classmethod
    def topic_must_contain_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("topic cannot be blank")
        return value


class GeminiStreamRequest(BaseModel):
    question: str = Field(min_length=1, max_length=8000)
    previous_interaction_id: str | None = Field(default=None, max_length=160)
    enable_tools: bool = True
    model: str | None = Field(default=None, max_length=80)

    @field_validator("question")
    @classmethod
    def stream_question_non_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("question cannot be blank")
        return value


class BatchSignalItem(BaseModel):
    id: str = Field(min_length=1, max_length=64)
    label: str = Field(default="", max_length=120)
    text: str = Field(min_length=2, max_length=2000)


class BatchSignalDecisionRequest(BaseModel):
    items: list[BatchSignalItem] = Field(min_length=1, max_length=50)
    model: str | None = Field(default=None, max_length=80)


class LiveTokenRequest(BaseModel):
    model: str | None = Field(default=None, max_length=80)
    expire_minutes: int = Field(default=30, ge=2, le=30)


class WorkerClaim(BaseModel):
    worker_id: str = Field(min_length=1, max_length=120)

    @field_validator("worker_id")
    @classmethod
    def regular_worker(cls, value):
        if value.strip().lower() == "gemini-api-direct":
            raise ValueError("reserved worker identifier")
        return value


class WorkerProgress(WorkerClaim):
    provider_attempt: Literal["antigravity_agy", "codex_gpt", "deepseek_web", "gemini_api"]


class WorkerComplete(WorkerClaim):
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
    direct = is_gemini_configured()
    if (payload.provider == "gemini_api" or payload.model) and not direct:
        raise HTTPException(status_code=503, detail="Gemini API is not configured (set GEMINI_API_KEY)")
    engine = get_engine()
    job = create_job(
        engine,
        owner_user_id=owner_id,
        channel=payload.channel,
        question=payload.question,
        direct=direct,
    )
    if direct:
        job = answer_job_with_gemini(
            engine,
            owner_user_id=owner_id,
            request_uid=str(job["request_id"]),
            model=payload.model,
            allow_local=payload.provider == "auto" and not payload.model,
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


@router.post("/deep-research", status_code=202)
def create_deep_research(payload: DeepResearchCreate):
    try:
        job = start_deep_research(payload.topic, agent=payload.agent)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"status": "ok", "job": job}


@router.get("/deep-research")
def recent_deep_research(limit: int = Query(default=15, ge=1, le=30)):
    return {"status": "ok", "jobs": list_deep_research_jobs(limit=limit)}


@router.get("/deep-research/{interaction_id}")
def poll_deep_research(interaction_id: str):
    try:
        job = get_deep_research_status(interaction_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"status": "ok", "job": job}


_PROBIGA_STREAM_TOOLS: list[dict] = [
    {
        "type": "function",
        "name": "search_personal_kb",
        "description": "Search the user's local A-share review knowledge base for historical cycle notes and lessons.",
        "parameters": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Search query in Chinese."},
                "top_k": {"type": "integer", "description": "Max passages (1-6)."},
            },
            "required": ["query"],
        },
    },
    {
        "type": "function",
        "name": "get_upcoming_calendar",
        "description": "List upcoming domestic and overseas A-share catalyst calendar events.",
        "parameters": {
            "type": "object",
            "properties": {
                "horizon_days": {"type": "integer", "description": "Lookahead days (1-60)."},
            },
        },
    },
    {
        "type": "function",
        "name": "get_stock_logic_notes",
        "description": "Read the user's saved stock research logic notes and starred focus pool.",
        "parameters": {
            "type": "object",
            "properties": {
                "starred_only": {"type": "boolean", "description": "Whether to return only starred stocks."},
            },
        },
    },
]


def _probiga_tool_handlers() -> dict:
    return {
        "search_personal_kb": lambda args: search_knowledge_base(
            str(args.get("query") or ""),
            top_k=int(args.get("top_k") or 4),
            use_embeddings=False,
        ),
        "get_upcoming_calendar": lambda args: list_upcoming_calendar_events(
            horizon_days=max(1, min(int(args.get("horizon_days") or 14), 60)),
        ),
        "get_stock_logic_notes": lambda args: list_stock_logic_notes(
            starred_only=bool(args.get("starred_only", False)),
        )[:20],
    }


@router.post("/gemini/stream")
def gemini_stream_chat(payload: GeminiStreamRequest):
    if not is_gemini_configured():
        raise HTTPException(status_code=503, detail="Gemini API is not configured (set GEMINI_API_KEY)")

    def _event_stream():
        try:
            events = stream_text_with_tools(
                payload.question,
                system_instruction="你是 ProBigA A 股投研助手。需要个人复盘笔记、催化日历或自选逻辑池时优先调用本机工具，禁止编造未证实行情或公告。",
                model=payload.model,
                previous_interaction_id=payload.previous_interaction_id,
                tools=_PROBIGA_STREAM_TOOLS if payload.enable_tools else None,
                tool_handlers=_probiga_tool_handlers() if payload.enable_tools else None,
            )
            for ev in events:
                yield f"data: {json.dumps(ev, ensure_ascii=False)}\n\n"
        except (GeminiNotConfiguredError, GeminiAPIError, ValueError) as exc:
            yield f"data: {json.dumps({'type': 'error', 'detail': str(exc)}, ensure_ascii=False)}\n\n"

    return StreamingResponse(_event_stream(), media_type="text/event-stream")


@router.post("/decisions/batch-score")
def batch_score_signal_decisions(payload: BatchSignalDecisionRequest):
    try:
        res = batch_score_signals(
            [item.model_dump() for item in payload.items],
            model=payload.model,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"status": "ok", "batch": res}


@router.post("/live/token")
def issue_live_ephemeral_token(payload: LiveTokenRequest):
    try:
        token_info = create_live_ephemeral_token(
            model=payload.model,
            expire_minutes=payload.expire_minutes,
        )
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"status": "ok", "live": token_info}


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
