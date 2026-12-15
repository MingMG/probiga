# -*- coding: utf-8 -*-
"""Unified Market Pulse, Global Futures, Knowledge Coach & Stock Logic Desk API."""
from __future__ import annotations

import base64
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
import copy
from datetime import datetime
import threading
import time
from typing import Any, Literal
from zoneinfo import ZoneInfo

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from biz.intraday_alert.intraday_pulse_push import build_intraday_pulse_markdown
from biz.review.mainline_radar import (
    analyze_mainlines_and_emerging,
    build_retail_sentiment_brief,
    fetch_china_macro_snapshot,
    fetch_global_index_futures,
    fetch_multi_source_flash,
    fetch_theme_leaders_from_db,
    summarize_external_content_with_gemini,
)
from biz.review.market_pulse_metrics import (
    collect_market_pulse_snapshot,
    compute_fear_greed_index,
    detect_bottom_volume_upturn,
    estimate_full_day_turnover,
    evaluate_downward_spiral_conditions,
)
from sqlalchemy import text
from server.api.routers._engine import get_engine
from server.common.gemini_api import (
    GeminiAPIError,
    GeminiNotConfiguredError,
    analyze_multimodal_media,
    generate_briefing_podcast_script,
    generate_infographic,
    synthesize_dialogue_wav,
    transcribe_audio,
    verify_rumor_or_catalyst,
)
from server.common.knowledge_base import (
    add_calendar_event,
    ask_knowledge_coach,
    list_knowledge_docs,
    list_stock_logic_notes,
    list_upcoming_calendar_events,
    save_knowledge_doc,
    upsert_stock_logic_note,
)

TZ = ZoneInfo("Asia/Shanghai")
router = APIRouter(prefix="/market-pulse", tags=["market-pulse"])

_OVERVIEW_CACHE: OrderedDict[tuple[str, bool], tuple[float, dict[str, Any]]] = OrderedDict()
_OVERVIEW_CACHE_LOCK = threading.Lock()
_OVERVIEW_CACHE_TTL_SECONDS = 60.0
_OVERVIEW_CACHE_MAX_ENTRIES = 8
_OVERVIEW_SECTION_TIMEOUT_SECONDS = 4.5
_DEFAULT_COLLECT_SNAPSHOT = collect_market_pulse_snapshot


def _empty_snapshot(target_date: str, reason: str = "未连接行情库") -> dict[str, Any]:
    return {
        "trade_date": target_date,
        "digest_facts": {},
        "intraday_drawdown_gt7": {"count": None, "sample_count": 0, "signal": reason, "top_samples": []},
        "market_breadth": {"score": None, "zone": reason, "sample_count": 0},
        "sector_extremes": {"overheated": [], "ice_cold": [], "failed_prior_mainlines": [], "seesaw_hint": reason},
        "index_chan_structure": {"status": "INSUFFICIENT_DATA", "strokes": [], "pivot": None, "summary": reason},
        "margin_and_bond_risk": {"summary": reason},
        "hot_money_win_rate": {"overall_win_rate_pct": None, "sample_count": 0, "verdict": reason, "seats": [], "seat_links": []},
        "oversold_tech_hardware": {"golden_candidates": [], "excluded_cyclical": [], "secondary_watch": []},
    }


def _await_or_fallback(future, fallback, timeout_s: float):
    try:
        return future.result(timeout=timeout_s)
    except (FuturesTimeoutError, Exception):
        return fallback


def _run_overview_payload(target_date: str, fetch_live: bool) -> dict[str, Any]:
    engine = _optional_engine()
    snapshot_fallback = _empty_snapshot(target_date, "查询超时降级，请稍后刷新" if engine is not None else "未连接行情库")
    futures_fallback = {"status": "TIMEOUT", "rows": [], "open_bias": "外盘期货拉取超时"} if fetch_live else {"status": "SKIPPED", "rows": [], "open_bias": "已跳过实时拉取"}
    radar_fallback = {"status": "TIMEOUT", "mainlines": [], "emerging": [], "overseas": [], "rumors": []}
    flash_fallback = {"status": "TIMEOUT", "items": []}
    macro_fallback = {"status": "TIMEOUT", "indicators": []} if fetch_live else {"status": "SKIPPED", "indicators": []}

    pool = ThreadPoolExecutor(max_workers=6, thread_name_prefix="mp_overview")
    try:
        f_snap = pool.submit(collect_market_pulse_snapshot, engine, target_date) if engine is not None else None
        f_fut = pool.submit(fetch_global_index_futures) if fetch_live else None
        f_radar = pool.submit(analyze_mainlines_and_emerging, engine, target_date, fetch_live_overseas=fetch_live)
        f_flash = pool.submit(fetch_multi_source_flash, engine, target_date, fetch_live=fetch_live, limit=18)
        f_macro = pool.submit(fetch_china_macro_snapshot) if fetch_live else None

        deadline = time.monotonic() + _OVERVIEW_SECTION_TIMEOUT_SECONDS
        rem = lambda: max(0.05, deadline - time.monotonic())
        snapshot = _await_or_fallback(f_snap, snapshot_fallback, rem()) if f_snap is not None else snapshot_fallback
        futures = _await_or_fallback(f_fut, futures_fallback, rem()) if f_fut is not None else futures_fallback
        radar = _await_or_fallback(f_radar, radar_fallback, rem())
        multi_flash = _await_or_fallback(f_flash, flash_fallback, rem())
        macro = _await_or_fallback(f_macro, macro_fallback, rem()) if f_macro is not None else macro_fallback
        f_retail = pool.submit(build_retail_sentiment_brief, engine, target_date, radar=radar)
        retail = _await_or_fallback(f_retail, {"status": "TIMEOUT", "summary": "情绪摘要查询超时"}, min(1.5, rem()))
    finally:
        pool.shutdown(wait=False, cancel_futures=True)

    df = snapshot.get("digest_facts") or {}
    dd_count = (snapshot.get("intraday_drawdown_gt7") or {}).get("count")
    breadth_score = (snapshot.get("market_breadth") or {}).get("score")
    fear_greed = compute_fear_greed_index(
        up_coverage_pct=df.get("up_coverage_pct"),
        breadth_score=breadth_score,
        drawdown_gt7_count=dd_count,
        limit_up_count=df.get("limit_up_count"),
        limit_down_count=df.get("limit_down_count"),
    )
    sector_extremes = snapshot.get("sector_extremes") or {"overheated": [], "ice_cold": [], "failed_prior_mainlines": []}
    turnover_est = estimate_full_day_turnover((df.get("sh_sz_trillion") or 0.0) * 10000.0)
    spiral = evaluate_downward_spiral_conditions(
        sh_sz_trillion=df.get("sh_sz_trillion"),
        prev_trillion=df.get("prev_trillion"),
        index_change_pct=df.get("index_change_pct"),
        breadth_score=breadth_score,
        prev_strength_mean_pct=df.get("prev_strength_mean_pct"),
        hot_money_win_rate_pct=(snapshot.get("hot_money_win_rate") or {}).get("overall_win_rate_pct"),
        national_team_net_yi=None,
        us_tech_change_pct=next(
            (r["change_pct"] for r in futures.get("rows", []) if r.get("symbol") == "hf_NQ"),
            None,
        ),
    )
    return {
        "status": "ok",
        "trade_date": target_date,
        "snapshot": snapshot,
        "fear_greed": fear_greed,
        "turnover_estimate": turnover_est,
        "global_futures": futures,
        "sector_extremes": sector_extremes,
        "downward_spiral": spiral,
        "mainline_radar": radar,
        "multi_source_flash": multi_flash,
        "macro_snapshot": macro,
        "retail_sentiment": retail,
        "upcoming_calendar": list_upcoming_calendar_events(as_of_date=target_date, horizon_days=14),
    }


class LogicNoteUpsert(BaseModel):
    stock_code: str = Field(min_length=1, max_length=20)
    short_name: str = Field(default="", max_length=40)
    logic_summary: str = Field(default="", max_length=1000)
    official_check: Literal["已核对", "待核对", "传闻待证"] = "待核对"
    starred: bool = False
    funnel_stage: Literal["初选500", "观察池50", "聚焦Top5", "已排除"] = "观察池50"
    exclude_reason: str = Field(default="", max_length=200)


class KnowledgeDocCreate(BaseModel):
    title: str = Field(min_length=1, max_length=120)
    content: str = Field(min_length=10, max_length=100000)
    category: str = Field(default="复盘体系", max_length=40)


class KnowledgeAskRequest(BaseModel):
    question: str = Field(min_length=2, max_length=2000)
    use_gemini: bool = True


class CalendarEventCreate(BaseModel):
    event_date: str = Field(min_length=10, max_length=10)
    title: str = Field(min_length=2, max_length=160)
    themes: list[str] = Field(default_factory=list)
    region: Literal["国内", "海外", "全球"] = "国内"
    importance: Literal["高", "中", "低"] = "高"


class ExternalSummaryRequest(BaseModel):
    content_text: str = Field(min_length=20, max_length=20000)
    source_name: str = Field(default="海外媒体/直播", max_length=80)
    detail_level: Literal["brief", "deep"] = "brief"


class RumorVerifyRequest(BaseModel):
    claim: str = Field(min_length=4, max_length=4000)
    stock_label: str | None = Field(default=None, max_length=80)
    model: str | None = Field(default=None, max_length=80)


class MediaAnalyzeRequest(BaseModel):
    data_base64: str = Field(min_length=16, max_length=28_000_000)
    mime_type: str = Field(min_length=3, max_length=120)
    filename: str | None = Field(default=None, max_length=160)
    prompt: str | None = Field(default=None, max_length=2000)
    model: str | None = Field(default=None, max_length=80)


class AudioTranscribeRequest(BaseModel):
    data_base64: str = Field(min_length=16, max_length=28_000_000)
    mime_type: str = Field(min_length=3, max_length=120)
    language_codes: list[str] = Field(default_factory=list)
    save_to_kb: bool = False
    kb_title: str | None = Field(default=None, max_length=120)
    model: str | None = Field(default=None, max_length=80)


class BriefingPodcastRequest(BaseModel):
    briefing_text: str = Field(min_length=20, max_length=20000)
    title: str = Field(default="A股每日简报", max_length=120)
    model: str | None = Field(default=None, max_length=80)
    tts_model: str | None = Field(default=None, max_length=80)


class InfographicRequest(BaseModel):
    prompt: str = Field(min_length=4, max_length=4000)
    task: Literal["image", "svg_layering"] = "image"
    aspect_ratio: Literal["16:9", "4:3", "1:1", "3:4", "9:16"] = "16:9"
    image_size: Literal["1K", "2K", "4K"] = "2K"
    model: str | None = Field(default=None, max_length=80)


def _optional_engine():
    try:
        return get_engine()
    except Exception:
        return None


@router.get("/overview")
def market_pulse_overview(
    trade_date: str | None = Query(default=None, max_length=10),
    fetch_live: bool = Query(default=True),
):
    target_date = (trade_date or "").strip()[:10] or datetime.now(TZ).date().isoformat()
    if collect_market_pulse_snapshot is not _DEFAULT_COLLECT_SNAPSHOT:
        return _run_overview_payload(target_date, fetch_live)
    cache_key = (target_date, bool(fetch_live))
    now = time.monotonic()
    with _OVERVIEW_CACHE_LOCK:
        cached = _OVERVIEW_CACHE.get(cache_key)
        if cached is not None and (now - cached[0]) <= _OVERVIEW_CACHE_TTL_SECONDS:
            _OVERVIEW_CACHE.move_to_end(cache_key)
            return copy.deepcopy(cached[1])
    payload = _run_overview_payload(target_date, fetch_live)
    with _OVERVIEW_CACHE_LOCK:
        _OVERVIEW_CACHE[cache_key] = (time.monotonic(), copy.deepcopy(payload))
        _OVERVIEW_CACHE.move_to_end(cache_key)
        while len(_OVERVIEW_CACHE) > _OVERVIEW_CACHE_MAX_ENTRIES:
            _OVERVIEW_CACHE.popitem(last=False)
    return payload


@router.get("/stock-pattern/{stock_code}")
def stock_pattern_detail(stock_code: str):
    code = str(stock_code or "").strip()[:12]
    if not code:
        raise HTTPException(status_code=422, detail="stock_code is required")
    engine = _optional_engine()
    bars: list[dict] = []
    if engine is not None:
        try:
            with engine.connect() as conn:
                rows = conn.execute(
                    text(
                        "SELECT /*+ MAX_EXECUTION_TIME(4000) */ trade_date, open, high, low, close, volume, amount "
                        "FROM sm_stock_kline WHERE stock_code = :c AND k_type = 1 AND adjust_type = 0 "
                        "ORDER BY trade_date DESC LIMIT 35"
                    ),
                    {"c": code},
                ).mappings().all()
                bars = list(reversed([dict(r) for r in rows]))
        except Exception:
            bars = []
    pattern = detect_bottom_volume_upturn(bars)
    return {"status": "ok", "stock_code": code, "bars": bars[-25:], "pattern": pattern}


@router.get("/theme-leaders/{family_key}")
def theme_leaders_detail(family_key: str, trade_date: str | None = Query(default=None, max_length=10)):
    target_date = (trade_date or "").strip()[:10] or datetime.now(TZ).date().isoformat()
    detail = fetch_theme_leaders_from_db(_optional_engine(), family_key.strip(), target_date)
    return {"status": "ok", "trade_date": target_date, **detail}


@router.get("/turnover-estimate")
def turnover_estimate(observed_yi: float = Query(ge=0.0)):
    return {"status": "ok", "estimate": estimate_full_day_turnover(observed_yi)}


@router.get("/intraday-brief")
def intraday_brief(
    observed_yi: float = Query(default=0.0, ge=0.0),
    drawdown_gt7: int | None = Query(default=None, ge=0),
    fetch_live: bool = Query(default=False),
):
    futures = fetch_global_index_futures() if fetch_live else {"status": "SKIPPED", "rows": [], "open_bias": "未启用实时期货"}
    md = build_intraday_pulse_markdown(
        observed_turnover_yi=observed_yi,
        drawdown_gt7_count=drawdown_gt7,
        futures=futures,
    )
    return {"status": "ok", "markdown": md}


@router.get("/logic-notes")
def get_logic_notes(starred_only: bool = Query(default=False)):
    return {"status": "ok", "notes": list_stock_logic_notes(starred_only=starred_only)}


@router.post("/logic-notes")
def save_logic_note(payload: LogicNoteUpsert):
    try:
        note = upsert_stock_logic_note(**payload.model_dump())
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"status": "ok", "note": note}


@router.get("/knowledge")
def get_knowledge_docs():
    return {"status": "ok", "docs": list_knowledge_docs()}


@router.post("/knowledge")
def create_knowledge_doc(payload: KnowledgeDocCreate):
    try:
        doc = save_knowledge_doc(payload.title, payload.content, category=payload.category)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"status": "ok", "doc": doc}


@router.post("/knowledge/ask")
def ask_knowledge(payload: KnowledgeAskRequest):
    return {"status": "ok", **ask_knowledge_coach(payload.question, use_gemini=payload.use_gemini)}


@router.get("/calendar")
def get_calendar(as_of_date: str | None = Query(default=None, max_length=10), horizon_days: int = Query(default=14, ge=1, le=90)):
    return {"status": "ok", "events": list_upcoming_calendar_events(as_of_date=as_of_date, horizon_days=horizon_days)}


@router.post("/calendar")
def create_calendar_event(payload: CalendarEventCreate):
    try:
        ev = add_calendar_event(**payload.model_dump())
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"status": "ok", "event": ev}


@router.post("/external-summary")
def summarize_external(payload: ExternalSummaryRequest):
    try:
        res = summarize_external_content_with_gemini(
            payload.content_text,
            source_name=payload.source_name,
            detail_level=payload.detail_level,
        )
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"status": "ok", "result": res}


@router.post("/verify-rumor")
def verify_rumor(payload: RumorVerifyRequest):
    try:
        res = verify_rumor_or_catalyst(
            payload.claim,
            stock_label=payload.stock_label,
            model=payload.model,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"status": "ok", "result": res}


@router.post("/analyze-media")
def analyze_media(payload: MediaAnalyzeRequest):
    raw_b64 = payload.data_base64.strip()
    if "," in raw_b64 and raw_b64.lower().startswith("data:"):
        raw_b64 = raw_b64.split(",", 1)[1].strip()
    try:
        media_bytes = base64.b64decode(raw_b64, validate=True)
    except Exception as exc:
        raise HTTPException(status_code=422, detail=f"Invalid base64 payload: {exc}") from exc

    try:
        res = analyze_multimodal_media(
            media_bytes,
            payload.mime_type,
            prompt=payload.prompt,
            filename=payload.filename,
            model=payload.model,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"status": "ok", "result": res}


@router.post("/transcribe-audio")
def transcribe_review_audio(payload: AudioTranscribeRequest):
    raw_b64 = payload.data_base64.strip()
    if "," in raw_b64 and raw_b64.lower().startswith("data:"):
        raw_b64 = raw_b64.split(",", 1)[1].strip()
    try:
        audio_bytes = base64.b64decode(raw_b64, validate=True)
    except Exception as exc:
        raise HTTPException(status_code=422, detail=f"Invalid base64 audio payload: {exc}") from exc

    try:
        res = transcribe_audio(
            audio_bytes,
            payload.mime_type,
            language_codes=payload.language_codes,
            model=payload.model,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc

    saved_doc = None
    if payload.save_to_kb and res.get("transcript"):
        title = (payload.kb_title or "").strip() or f"语音复盘_{datetime.now(TZ).strftime('%Y%m%d_%H%M')}"
        saved_doc = save_knowledge_doc(title, res["transcript"], category="语音转写复盘")
    return {"status": "ok", "result": res, "saved_doc": saved_doc}


@router.post("/briefing-podcast")
def build_briefing_podcast(payload: BriefingPodcastRequest):
    try:
        turns = generate_briefing_podcast_script(
            payload.briefing_text,
            title=payload.title,
            model=payload.model,
        )
        audio = synthesize_dialogue_wav(turns, model=payload.tts_model)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"status": "ok", "turns": turns, "audio": audio}


@router.post("/generate-infographic")
def create_review_infographic(payload: InfographicRequest):
    try:
        res = generate_infographic(
            payload.prompt,
            task=payload.task,
            aspect_ratio=payload.aspect_ratio,
            image_size=payload.image_size,
            model=payload.model,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except GeminiNotConfiguredError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except GeminiAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"status": "ok", "result": res}
