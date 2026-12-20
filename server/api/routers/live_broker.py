# -*- coding: utf-8 -*-
"""Guojin Securities (国金证券) QMT Semi-Auto Live Broker API Router."""

from __future__ import annotations

from fastapi import APIRouter, Path
from pydantic import BaseModel, Field

from server.api.routers._engine import get_engine
from server.engine.gj_live_broker import (
    ack_bridge_order,
    cancel_queued_order,
    confirm_live_trigger,
    dismiss_live_trigger,
    get_live_broker_status,
    scan_live_triggers,
    submit_semi_auto_order,
    sync_from_bigqmt_bridge,
    update_live_broker_switch,
)

router = APIRouter(prefix="/live-broker", tags=["live-broker"])


class LiveSwitchPayload(BaseModel):
    enabled: bool
    execution_mode: str | None = Field(default=None, pattern=r"^(SEMI_AUTO|FULL_AUTO)$")
    max_single_order_yuan: float | None = Field(default=None, ge=1000, le=5000000)
    max_daily_buy_yuan: float | None = Field(default=None, ge=1000, le=20000000)
    max_daily_loss_pct: float | None = Field(default=None, ge=0.5, le=20.0)


class SemiAutoOrderPayload(BaseModel):
    stock_code: str = Field(..., min_length=6, max_length=6)
    stock_name: str = Field(default="")
    side: str = Field(..., pattern=r"^(BUY|SELL|buy|sell)$")
    quantity: int = Field(..., gt=0, le=1000000)
    limit_price: float = Field(..., gt=0)
    price_type: str = Field(default="LIMIT", pattern=r"^(LIMIT|LATEST)$")
    source_track: str = Field(default="COCKPIT")


@router.get("/status")
def live_broker_status():
    return get_live_broker_status(get_engine())


@router.post("/switch")
def live_broker_switch(payload: LiveSwitchPayload):
    return update_live_broker_switch(
        get_engine(),
        enabled=payload.enabled,
        execution_mode=payload.execution_mode,
        max_single_order_yuan=payload.max_single_order_yuan,
        max_daily_buy_yuan=payload.max_daily_buy_yuan,
        max_daily_loss_pct=payload.max_daily_loss_pct,
    )


@router.post("/order")
def live_broker_order(payload: SemiAutoOrderPayload):
    return submit_semi_auto_order(
        get_engine(),
        stock_code=payload.stock_code,
        stock_name=payload.stock_name,
        side=payload.side,
        quantity=payload.quantity,
        limit_price=payload.limit_price,
        price_type=payload.price_type,
        source_track=payload.source_track,
    )


@router.post("/order/{order_uid}/cancel")
def live_broker_cancel(order_uid: str = Path(..., min_length=8, max_length=40)):
    return cancel_queued_order(get_engine(), order_uid)


class BridgeSyncPayload(BaseModel):
    account_mask: str = Field(default="")
    total_asset: float = Field(default=0.0)
    cash: float = Field(default=0.0)
    market_value: float = Field(default=0.0)
    frozen_cash: float = Field(default=0.0)
    positions: list[dict] = Field(default_factory=list)
    bridge_mode: str = Field(default="READONLY_SYNC")
    bridge_note: str = Field(default="")


class BridgeOrderAckPayload(BaseModel):
    order_uid: str = Field(..., min_length=8, max_length=40)
    status: str = Field(..., pattern=r"^(SUBMITTED|FILLED|BLOCKED|REJECTED|CANCELLED)$")
    broker_order_id: str = Field(default="")
    broker_msg: str = Field(default="")


@router.post("/bridge/sync")
def live_broker_bridge_sync(payload: BridgeSyncPayload):
    return sync_from_bigqmt_bridge(
        get_engine(),
        account_mask=payload.account_mask,
        total_asset=payload.total_asset,
        cash=payload.cash,
        market_value=payload.market_value,
        frozen_cash=payload.frozen_cash,
        positions=payload.positions,
        bridge_mode=payload.bridge_mode,
        bridge_note=payload.bridge_note,
    )


@router.post("/bridge/order-ack")
def live_broker_bridge_ack(payload: BridgeOrderAckPayload):
    return ack_bridge_order(
        get_engine(),
        order_uid=payload.order_uid,
        status=payload.status,
        broker_order_id=payload.broker_order_id,
        broker_msg=payload.broker_msg,
    )


@router.post("/triggers/scan")
def live_broker_scan_triggers(notify_wecom: bool = False):
    return scan_live_triggers(get_engine(), notify_wecom=notify_wecom)


@router.post("/triggers/{trigger_uid}/confirm")
def live_broker_confirm_trigger(trigger_uid: str = Path(..., min_length=8, max_length=40)):
    return confirm_live_trigger(get_engine(), trigger_uid)


@router.post("/triggers/{trigger_uid}/dismiss")
def live_broker_dismiss_trigger(trigger_uid: str = Path(..., min_length=8, max_length=40)):
    return dismiss_live_trigger(get_engine(), trigger_uid)
