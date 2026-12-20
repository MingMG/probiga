# -*- coding: utf-8 -*-
"""Guojin Securities (国金证券) QMT Semi-Auto Live Broker API Router."""

from __future__ import annotations

from fastapi import APIRouter, Path
from pydantic import BaseModel, Field

from server.api.routers._engine import get_engine
from server.engine.gj_live_broker import (
    cancel_queued_order,
    get_live_broker_status,
    submit_semi_auto_order,
    update_live_broker_switch,
)

router = APIRouter(prefix="/live-broker", tags=["live-broker"])


class LiveSwitchPayload(BaseModel):
    enabled: bool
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
