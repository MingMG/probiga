"""WebSocket delivery of published observations; never calls a collector."""
from __future__ import annotations

import asyncio
import sqlite3
from datetime import date
from urllib.parse import urlsplit

from fastapi import APIRouter, Request, WebSocket, WebSocketDisconnect

from server.api.admin_auth import validate_admin_request
from server.common import market_dashboard_store as store
from server.common.qmt_attestation_contract import canonical_digest

router = APIRouter()


def bundle(day):
    now = store.clock()
    data = {"snapshot": store.board(day, now=now), "heatmap": store.heatmap(day, now=now),
            "liquidity": store.component(day, "liquidity", now=now),
            "events": store.component(day, "events", now=now)}
    if data["snapshot"] is not None or data["heatmap"] is not None:
        from server.api.routers import market_home
        selected_day = date.fromisoformat(day)
        if data["snapshot"] is not None:
            try:
                market_home._attach_limit_ladder_members(selected_day, data["snapshot"].get("limit_ladder"), now=now)
            except Exception:
                pass
        if data["heatmap"] is not None:
            try:
                market_home._backfill_stored_heatmap_series(data["heatmap"], day, now=now)
            except Exception:
                pass
    from server.common.holding_fast_monitor import get_fast_portfolio_component

    fast_portfolio = get_fast_portfolio_component(day, now=now)
    if fast_portfolio is not None:
        data["portfolio_alerts"] = fast_portfolio
    runtime = {key: value for key, value in store.runtime().items() if key != "token"}
    if runtime.get("lease_until") and store.stamp(runtime["lease_until"]) < now:
        runtime["state"] = "FAILED"
        runtime["error"] = "producer_lease_expired"
    return data, runtime


class SnapshotHub:
    def __init__(self, *, interval=1, heartbeat=10, max_clients=64, max_days=8):
        self.interval, self.heartbeat = interval, heartbeat
        self.max_clients, self.max_days = max_clients, max_days
        self.clients, self.latest, self.versions = {}, {}, {}
        self._inflight: dict[str, asyncio.Task] = {}
        self.task = None

    def total_clients(self) -> int:
        return sum(len(queues) for queues in self.clients.values())

    @staticmethod
    def offer(queue, message):
        if queue.full():
            previous = queue.get_nowait()
            message = {**message, "components": {**previous.get("components", {}), **message.get("components", {})}}
        queue.put_nowait(message)

    def subscribe(self, day):
        if self.total_clients() >= self.max_clients:
            raise RuntimeError("snapshot_hub_client_limit_reached")
        if day not in self.clients and len(self.clients) >= self.max_days:
            raise RuntimeError("snapshot_hub_day_limit_reached")
        queue = asyncio.Queue(maxsize=1)
        self.clients.setdefault(day, set()).add(queue)
        if day in self.latest:
            self.offer(queue, {"type": "update", "trade_date": day, "server_time": store.iso(store.clock()),
                               "components": self.latest[day], "initial": True})
        if self.task is None or self.task.done():
            self.task = asyncio.create_task(self.poll())
        return queue

    async def unsubscribe(self, day, queue):
        clients = self.clients.get(day)
        if clients:
            clients.discard(queue)
            if not clients:
                self.clients.pop(day, None)
                self.latest.pop(day, None)
                self.versions.pop(day, None)
                self._inflight.pop(day, None)
        if not self.clients and self.task:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
            self.task = None

    async def _read_day(self, day):
        # Single-flight per day: a wait_for timeout must not pile up overlapping bundle() threads.
        inflight = self._inflight.get(day)
        if inflight is None or inflight.done():
            inflight = asyncio.create_task(asyncio.to_thread(bundle, day))
            inflight.add_done_callback(
                lambda task: task.exception() if not task.cancelled() else None
            )
            self._inflight[day] = inflight
        try:
            return await asyncio.wait_for(asyncio.shield(inflight), timeout=5)
        finally:
            if inflight.done() and self._inflight.get(day) is inflight:
                self._inflight.pop(day, None)

    async def poll(self):
        last_heartbeat = 0
        while self.clients:
            for day in list(self.clients):
                try:
                    data, runtime = await self._read_day(day)
                    before = self.versions.get(day, {})
                    versions = {key: canonical_digest({"version": value.get("version"),
                        "errors": value.get("source_errors"),
                        "observation": {field: value.get("observation", {}).get(field)
                            for field in ("source_at", "received_at", "state", "last_error")}}) if value is not None else None
                        for key, value in data.items()}
                    changed = {key: value for key, value in data.items() if key not in before or versions[key] != before[key]}
                    initial = day not in self.latest
                    self.latest[day], self.versions[day] = data, versions
                    heartbeat = asyncio.get_running_loop().time()-last_heartbeat >= self.heartbeat
                    if changed or heartbeat:
                        message = {"type": "update" if changed else "heartbeat", "trade_date": day,
                                   "server_time": store.iso(store.clock()), "components": changed,
                                   "producer": runtime, "initial": initial}
                        for queue in list(self.clients.get(day, ())):
                            self.offer(queue, message)
                except (OSError, sqlite3.Error, RuntimeError, ValueError, TimeoutError) as exc:
                    for queue in list(self.clients.get(day, ())):
                        self.offer(queue, {"type": "error", "trade_date": day,
                            "server_time": store.iso(store.clock()), "components": {}, "error": type(exc).__name__})
            if asyncio.get_running_loop().time()-last_heartbeat >= self.heartbeat:
                last_heartbeat = asyncio.get_running_loop().time()
            await asyncio.sleep(self.interval)

    async def stop(self):
        for day, clients in self.clients.items():
            for queue in clients:
                self.offer(queue, {"type": "closing", "trade_date": day, "components": {}})
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
            self.task = None
        self._inflight.clear()


hub = SnapshotHub()


@router.websocket("/monitor/stream")
async def market_stream(websocket: WebSocket):
    # Preserve the HTTP operator boundary; browsers carry the same handshake headers.
    scope = {**websocket.scope, "type": "http", "method": "GET"}
    blocked = await asyncio.to_thread(validate_admin_request, Request(scope))
    origin = websocket.headers.get("origin")
    if blocked is not None or (origin and urlsplit(origin).netloc != websocket.headers.get("host")):
        await websocket.close(code=1008)
        return
    day = websocket.query_params.get("date", "")
    try:
        if date.fromisoformat(day).isoformat() != day:
            raise ValueError("noncanonical session")
    except ValueError:
        await websocket.close(code=1008)
        return
    try:
        queue = hub.subscribe(day)
    except RuntimeError:
        await websocket.close(code=1013)
        return
    await websocket.accept()
    try:
        while True:
            message = await asyncio.wait_for(queue.get(), timeout=20)
            await asyncio.wait_for(websocket.send_json(message), timeout=5)
            if message["type"] == "closing":
                await websocket.close(code=1012)
                break
    except (WebSocketDisconnect, OSError, RuntimeError, TimeoutError):
        pass
    finally:
        await hub.unsubscribe(day, queue)
