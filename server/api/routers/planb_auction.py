"""Read only. The scheduler owns both simulated portfolios."""
from datetime import date as Date

from fastapi import APIRouter, Response

from server.api.routers._engine import get_engine
from server.engine import planb_forward_matrix, planb_pair

router = APIRouter()


@router.get("/planb-auction")
def auction_comparison(response: Response, date: Date | None = None):
    response.headers["Cache-Control"] = "no-store"
    return planb_pair.snapshot(planb_pair.read(get_engine()), date.isoformat() if date else None)


@router.get("/planb-forward-matrix")
def forward_matrix_comparison(response: Response, date: Date | None = None):
    response.headers["Cache-Control"] = "no-store"
    return planb_forward_matrix.snapshot(planb_forward_matrix.read(get_engine()), date.isoformat() if date else None)
