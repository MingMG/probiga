# -*- coding: utf-8 -*-
"""Authenticated Windows-QMT result ingestion into the Linux-owned database."""
from __future__ import annotations

from collections import OrderedDict
import threading
import time

from fastapi import APIRouter, HTTPException, Request
from starlette.concurrency import run_in_threadpool

from biz.review.deduction_store import (
    DeductionStoreError,
    commit_deduction_artifact,
    stage_deduction_chunk,
)
from server.api.qmt_linux_ingest import (
    QmtLinuxIngestError,
    build_plan,
    commit_result,
)
from server.api.qmt_strategy_results import (
    QmtStrategyResultError,
    prepare_strategy_inputs,
    commit_strategy_result,
)
from server.common.config import get_ai_bridge_config
from server.common.qmt_linux_ingest_protocol import (
    MAX_CLOCK_SKEW_SECONDS,
    MAX_COMMIT_BYTES,
    MAX_PLAN_BYTES,
    QmtLinuxIngestProtocolError,
    decode_object,
    signed_response,
    verify_request_headers,
)


router = APIRouter(prefix="/qmt-ingest", tags=["qmt-ingest"])

_NONCE_LOCK = threading.Lock()
_SEEN_NONCES: OrderedDict[str, float] = OrderedDict()
_MAX_SEEN_NONCES = 4096


def _register_nonce_or_reject(nonce: str) -> None:
    now = time.monotonic()
    cutoff = now - float(MAX_CLOCK_SKEW_SECONDS)
    with _NONCE_LOCK:
        while _SEEN_NONCES:
            oldest_key, oldest_ts = next(iter(_SEEN_NONCES.items()))
            if oldest_ts < cutoff or len(_SEEN_NONCES) >= _MAX_SEEN_NONCES:
                _SEEN_NONCES.popitem(last=False)
            else:
                break
        if nonce in _SEEN_NONCES:
            raise QmtLinuxIngestProtocolError("QMT ingestion nonce already used")
        _SEEN_NONCES[nonce] = now


def _precheck_ingest_headers(request: Request) -> tuple[str, str, str, str]:
    import os as _os
    import re as _re
    secret = str(_os.environ.get("PROBIGA_QMT_INGEST_TOKEN") or get_ai_bridge_config().get("token") or "").strip()
    if len(secret) < 24:
        raise HTTPException(status_code=401, detail="QMT ingestion machine credential is unavailable")
    ts_raw = str(request.headers.get("X-ProBigA-QMT-Ingest-Time") or "").strip()
    nonce_raw = str(request.headers.get("X-ProBigA-QMT-Ingest-Nonce") or "").strip().lower()
    sig_raw = str(request.headers.get("X-ProBigA-QMT-Ingest-Signature") or "").strip().lower()
    try:
        ts_val = int(ts_raw)
    except ValueError as exc:
        raise HTTPException(status_code=401, detail="QMT ingestion timestamp differs") from exc
    if abs(int(time.time()) - ts_val) > MAX_CLOCK_SKEW_SECONDS:
        raise HTTPException(status_code=401, detail="QMT ingestion timestamp expired")
    if not _re.fullmatch(r"[0-9a-f]{16,64}", nonce_raw) or not _re.fullmatch(r"[0-9a-f]{64}", sig_raw):
        raise HTTPException(status_code=401, detail="QMT ingestion authentication differs")
    with _NONCE_LOCK:
        if nonce_raw in _SEEN_NONCES:
            raise HTTPException(status_code=401, detail="QMT ingestion nonce already used")
    return secret, ts_raw, nonce_raw, sig_raw


def _decode_and_verify_request(
    raw_body: bytes,
    *,
    limit: int,
    secret: str,
    timestamp: str | None,
    nonce: str | None,
    signature: str | None,
) -> tuple[dict, str]:
    payload = decode_object(raw_body, limit=limit)
    verify_request_headers(
        secret,
        payload,
        timestamp=timestamp,
        nonce=nonce,
        signature=signature,
    )
    if nonce:
        _register_nonce_or_reject(str(nonce).strip())
    return payload, secret


async def _signed_body(request: Request, *, limit: int) -> tuple[dict, str]:
    secret, ts_raw, nonce_raw, sig_raw = _precheck_ingest_headers(request)
    declared = request.headers.get("Content-Length", "").strip()
    if declared:
        try:
            if int(declared) < 1 or int(declared) > limit:
                raise HTTPException(status_code=413, detail="QMT ingestion body is too large")
        except ValueError as exc:
            raise HTTPException(status_code=400, detail="Invalid Content-Length") from exc
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > limit:
            raise HTTPException(status_code=413, detail="QMT ingestion body is too large")
    try:
        payload, secret = await run_in_threadpool(
            _decode_and_verify_request,
            bytes(body),
            limit=limit,
            secret=secret,
            timestamp=ts_raw,
            nonce=nonce_raw,
            signature=sig_raw,
        )
    except QmtLinuxIngestProtocolError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    return payload, secret


async def _execute(request: Request, *, limit: int, operation):
    payload, secret = await _signed_body(request, limit=limit)
    try:
        result = await run_in_threadpool(operation, payload)
    except (QmtLinuxIngestError, QmtLinuxIngestProtocolError, QmtStrategyResultError, DeductionStoreError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return await run_in_threadpool(signed_response, secret, result)


@router.post("/plan")
async def plan(request: Request):
    return await _execute(request, limit=MAX_PLAN_BYTES, operation=build_plan)


@router.post("/commit")
async def commit(request: Request):
    return await _execute(request, limit=MAX_COMMIT_BYTES, operation=commit_result)


@router.post("/strategy-inputs")
async def strategy_inputs(request: Request):
    return await _execute(request, limit=MAX_PLAN_BYTES, operation=prepare_strategy_inputs)


@router.post("/strategy-results")
async def strategy_results(request: Request):
    return await _execute(request, limit=MAX_COMMIT_BYTES, operation=commit_strategy_result)


@router.post("/deduction-artifact/chunk")
async def deduction_artifact_chunk(request: Request):
    return await _execute(request, limit=8 * 1024 * 1024, operation=stage_deduction_chunk)


@router.post("/deduction-artifact/commit")
async def deduction_artifact_commit(request: Request):
    return await _execute(request, limit=16 * 1024 * 1024, operation=commit_deduction_artifact)
