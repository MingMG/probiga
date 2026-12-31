# -*- coding: utf-8 -*-
"""Guojin Securities (国金证券) QMT Semi-Auto Live Broker API Router."""

from __future__ import annotations

import math
import secrets

from fastapi import APIRouter, Depends, HTTPException, Path, Request
from pydantic import BaseModel, Field

from server.api.admin_auth import (
    ADMIN_BEARER_SCHEME,
    ADMIN_SESSION_COOKIE,
    ADMIN_TOKEN_HEADER,
    clear_token_failures,
    record_token_failure,
    token_lockout_remaining,
    verify_operator_session_cookie,
)
from server.api.routers._engine import get_engine
from server.common.config import get_admin_auth_config, get_ai_bridge_config
from server.engine.gj_live_broker import (
    ack_bridge_order,
    cancel_queued_order,
    confirm_live_trigger,
    dismiss_live_trigger,
    get_live_broker_status,
    scan_live_triggers,
    sign_bridge_payload,
    submit_semi_auto_order,
    sync_from_bigqmt_bridge,
    update_live_broker_switch,
)

BRIDGE_TOKEN_HEADER = "X-ProBigA-Bridge-Token"
router = APIRouter(prefix="/live-broker", tags=["live-broker"])


def _extract_bearer(request: Request) -> str:
    authorization = request.headers.get("Authorization", "").strip()
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() == ADMIN_BEARER_SCHEME.lower() and token.strip():
        return token.strip()
    return ""


def _require_live_broker_operator(request: Request) -> None:
    """Enforce operator authentication on live-broker control routes unconditionally."""
    expected = str(get_admin_auth_config().get("token") or "").strip()
    if not expected:
        raise HTTPException(
            status_code=503,
            detail="PROBIGA_ADMIN_TOKEN is required for /api/live-broker/* endpoints.",
        )
    retry = token_lockout_remaining(request, scope="live_broker_op")
    if retry > 0:
        raise HTTPException(status_code=429, detail="Too many authentication attempts.", headers={"Retry-After": str(max(1, math.ceil(retry)))})
    supplied = request.headers.get(ADMIN_TOKEN_HEADER, "").strip() or _extract_bearer(request)
    if supplied and secrets.compare_digest(supplied, expected):
        clear_token_failures(request, scope="live_broker_op")
        return
    cookie_value = request.cookies.get(ADMIN_SESSION_COOKIE, "")
    if verify_operator_session_cookie(cookie_value, expected):
        clear_token_failures(request, scope="live_broker_op")
        return
    if supplied:
        record_token_failure(request, scope="live_broker_op")
    raise HTTPException(
        status_code=401,
        detail="A valid operator token or session is required for /api/live-broker/*.",
        headers={"WWW-Authenticate": "Bearer"},
    )


def _live_broker_bridge_secret() -> str:
    import os
    dedicated = str(os.environ.get("PROBIGA_LIVE_BROKER_TOKEN") or "").strip()
    if dedicated:
        return dedicated
    return str(get_admin_auth_config().get("token") or "").strip()


def _require_live_broker_bridge(request: Request) -> None:
    """Enforce dedicated PROBIGA_LIVE_BROKER_TOKEN (or operator token) on Big-QMT relay endpoints; never accepts AI worker token."""
    import os
    dedicated = str(os.environ.get("PROBIGA_LIVE_BROKER_TOKEN") or "").strip()
    admin_expected = str(get_admin_auth_config().get("token") or "").strip()
    if not dedicated and not admin_expected:
        raise HTTPException(
            status_code=503,
            detail="PROBIGA_LIVE_BROKER_TOKEN or PROBIGA_ADMIN_TOKEN is required for bridge endpoints.",
        )
    retry = token_lockout_remaining(request, scope="live_broker_bridge")
    if retry > 0:
        raise HTTPException(status_code=429, detail="Too many authentication attempts.", headers={"Retry-After": str(max(1, math.ceil(retry)))})
    bearer = _extract_bearer(request)
    bridge_supplied = (
        request.headers.get("X-ProBigA-Live-Broker-Token", "").strip()
        or request.headers.get(BRIDGE_TOKEN_HEADER, "").strip()
        or bearer
    )
    if dedicated and bridge_supplied and secrets.compare_digest(bridge_supplied, dedicated):
        clear_token_failures(request, scope="live_broker_bridge")
        return
    admin_supplied = request.headers.get(ADMIN_TOKEN_HEADER, "").strip() or bearer
    if admin_expected and admin_supplied and secrets.compare_digest(admin_supplied, admin_expected):
        clear_token_failures(request, scope="live_broker_bridge")
        return
    if bridge_supplied or admin_supplied:
        record_token_failure(request, scope="live_broker_bridge")
    raise HTTPException(
        status_code=401,
        detail="A valid PROBIGA_LIVE_BROKER_TOKEN or operator token is required for /api/live-broker/bridge/*.",
        headers={"WWW-Authenticate": "Bearer"},
    )


class LiveSwitchPayload(BaseModel):
    enabled: bool
    execution_mode: str | None = Field(default="SEMI_AUTO", pattern=r"^SEMI_AUTO$")
    max_single_order_yuan: float | None = Field(default=None, ge=1000, le=200000)
    max_daily_buy_yuan: float | None = Field(default=None, ge=1000, le=500000)
    max_daily_loss_pct: float | None = Field(default=None, ge=0.5, le=10.0)


class SemiAutoOrderPayload(BaseModel):
    account_ref: str = Field(pattern=r"^[a-f0-9]{64}$")
    confirmation_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    stock_code: str = Field(..., min_length=6, max_length=6)
    stock_name: str = Field(default="")
    side: str = Field(..., pattern=r"^(BUY|SELL|buy|sell)$")
    quantity: int = Field(..., gt=0, le=1000000)
    limit_price: float = Field(..., gt=0, allow_inf_nan=False)
    price_type: str = Field(default="LIMIT", pattern=r"^LIMIT$")
    source_track: str = Field(default="COCKPIT")


@router.get("/status", dependencies=[Depends(_require_live_broker_operator)])
def live_broker_status():
    return get_live_broker_status(get_engine())


@router.post("/switch", dependencies=[Depends(_require_live_broker_operator)])
def live_broker_switch(payload: LiveSwitchPayload):
    return update_live_broker_switch(
        get_engine(),
        enabled=payload.enabled,
        execution_mode=payload.execution_mode,
        max_single_order_yuan=payload.max_single_order_yuan,
        max_daily_buy_yuan=payload.max_daily_buy_yuan,
        max_daily_loss_pct=payload.max_daily_loss_pct,
    )


@router.post("/order", dependencies=[Depends(_require_live_broker_operator)])
def live_broker_order(payload: SemiAutoOrderPayload):
    return submit_semi_auto_order(
        get_engine(),
        account_ref=payload.account_ref, confirmation_id=payload.confirmation_id,
        stock_code=payload.stock_code,
        stock_name=payload.stock_name,
        side=payload.side,
        quantity=payload.quantity,
        limit_price=payload.limit_price,
        price_type=payload.price_type,
        source_track=payload.source_track,
    )


@router.post("/order/{order_uid}/cancel", dependencies=[Depends(_require_live_broker_operator)])
def live_broker_cancel(order_uid: str = Path(..., min_length=8, max_length=40)):
    return cancel_queued_order(get_engine(), order_uid)


class BridgeIdentity(BaseModel):
    account_ref: str = Field(default="", pattern=r"^(?:[a-f0-9]{64})?$")
    bridge_instance: str = Field(default="", pattern=r"^(?:[a-f0-9]{32})?$")


class BridgeSyncPayload(BridgeIdentity):
    source_at: float = Field(default=0.0, ge=0, allow_inf_nan=False)
    account_mask: str = Field(default="")
    total_asset: float = Field(default=0.0)
    cash: float = Field(default=0.0)
    market_value: float = Field(default=0.0)
    frozen_cash: float = Field(default=0.0)
    positions: list[dict] = Field(default_factory=list)
    bridge_mode: str = Field(default="READONLY_SYNC")
    bridge_note: str = Field(default="")


class BridgeOrderAckPayload(BridgeIdentity):
    order_uid: str = Field(..., min_length=8, max_length=40)
    status: str = Field(..., pattern=r"^(SUBMITTED|FILLED|BLOCKED|REJECTED|CANCELLED|UNKNOWN)$")
    broker_order_id: str = Field(default="")
    broker_msg: str = Field(default="")


@router.post("/bridge/sync", dependencies=[Depends(_require_live_broker_bridge)])
def live_broker_bridge_sync(payload: BridgeSyncPayload):
    res = sync_from_bigqmt_bridge(
        get_engine(),
        account_ref=payload.account_ref, bridge_instance=payload.bridge_instance, source_at=payload.source_at,
        account_mask=payload.account_mask,
        total_asset=payload.total_asset,
        cash=payload.cash,
        market_value=payload.market_value,
        frozen_cash=payload.frozen_cash,
        positions=payload.positions,
        bridge_mode=payload.bridge_mode,
        bridge_note=payload.bridge_note,
    )
    secret = _live_broker_bridge_secret()
    if secret:
        res["bridge_signature"] = sign_bridge_payload(res, secret)
    return res


@router.post("/bridge/order-ack", dependencies=[Depends(_require_live_broker_bridge)])
def live_broker_bridge_ack(payload: BridgeOrderAckPayload):
    return ack_bridge_order(
        get_engine(),
        account_ref=payload.account_ref, bridge_instance=payload.bridge_instance,
        order_uid=payload.order_uid,
        status=payload.status,
        broker_order_id=payload.broker_order_id,
        broker_msg=payload.broker_msg,
    )


@router.post("/triggers/scan", dependencies=[Depends(_require_live_broker_operator)])
def live_broker_scan_triggers(notify_wecom: bool = False):
    return scan_live_triggers(get_engine(), notify_wecom=notify_wecom)


@router.post("/triggers/{trigger_uid}/confirm", dependencies=[Depends(_require_live_broker_operator)])
def live_broker_confirm_trigger(trigger_uid: str = Path(..., min_length=8, max_length=40)):
    return confirm_live_trigger(get_engine(), trigger_uid)


@router.post("/triggers/{trigger_uid}/dismiss", dependencies=[Depends(_require_live_broker_operator)])
def live_broker_dismiss_trigger(trigger_uid: str = Path(..., min_length=8, max_length=40)):
    return dismiss_live_trigger(get_engine(), trigger_uid)
