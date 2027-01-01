"""Read-only, separate from the main and live ledgers."""
from datetime import date as Date

from fastapi import APIRouter, Response

from server.api.routers._engine import get_engine
from server.engine.frozen_ledger import read, snapshot

router = APIRouter()


@router.get("/frozen-forward")
def frozen_forward(response: Response, date: Date | None = None):
    response.headers["Cache-Control"] = "no-store"
    return snapshot(read(get_engine()), date.isoformat() if date else None)
