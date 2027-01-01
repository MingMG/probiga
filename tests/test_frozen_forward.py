"""Deterministic boundary checks. Test fixtures never enter production."""
from datetime import datetime
from copy import deepcopy

import numpy as np
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from server.api.routers import frozen_forward as api
from server.engine import frozen_forward as f, frozen_ledger as db
from server.engine.frozen_cost import fee


def at(day, hour=18):
    return datetime.fromisoformat(f"2027-01-{day:02d}T{hour:02d}:00:00").replace(tzinfo=db.CN)


def fixture(horizon=10):
    price = np.full((241, 6), 2., dtype=float)
    price[:, 4:] = (2_000_000, 4_000_000)
    daily = {f.ETF: dict(name="测试基金", pre_close=2., close=2.)}
    candidates = dict(b=[], pullback=None, ranked=[], horizon=horizon)
    return daily, {f.ETF: price}, candidates, 100, {"signal_day": "2026-12-31"}


def test_ledger_idempotence_recovery_date_history_and_isolation(monkeypatch):
    engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE st_strategy_center_config(
         strategy_key TEXT PRIMARY KEY, enabled INTEGER, base_weight REAL,
         config_json TEXT, version INTEGER, updated_by TEXT, updated_at TEXT)"""))
        c.execute(text("INSERT INTO st_strategy_center_config(strategy_key,config_json) VALUES ('other','untouched')"))
    dates = ["2027-01-04", "2027-01-05"]
    monkeypatch.setattr(db.frozen_inputs, "sessions", lambda _: dates)
    monkeypatch.setattr(api, "get_engine", lambda: engine)
    book = dict(version=f.VERSION, rules=db.rule_digest(), initial_cash=f.INITIAL, industry={},
                sessions=dates, state=f.initial(), days={}, pending=None)
    db._commit(engine, book)
    assert db.advance(engine, at(1))["status"] == "NOT_STARTED"
    assert db.advance(engine, at(4, 16))["written"] == 0
    assert db.snapshot(db.read(engine), now=at(1)).get("equity") is None
    def missing(*args):
        raise ValueError("缺少开盘凭证")
    monkeypatch.setattr(db.frozen_inputs, "inputs", missing)
    with pytest.raises(ValueError, match="开盘"):
        db.advance(engine, at(4))
    blocked = db.snapshot(db.read(engine), now=at(4))
    assert blocked["status"] == "BLOCKED" and "equity" not in blocked
    monkeypatch.setattr(db.frozen_inputs, "inputs", lambda *args: fixture())
    assert db.advance(engine, at(4))["fills"] == 1
    saved = db.read(engine)
    assert db.advance(engine, at(4, 19))["written"] == 0 and db.read(engine) == saved
    assert db.advance(engine, at(5))["fills"] == 0
    app = FastAPI()
    app.include_router(api.router, prefix="/api")
    with TestClient(app) as client:
        data = client.get("/api/frozen-forward?date=2027-01-04").json()
        assert data["status"] == "COMPLETE" and data["dates"] == dates[::-1]
        trade, = data["trades"]
        assert trade["time"] == "10:32" and trade["price"] == 2
        assert trade["pnl"] is None and data["daily_pnl"] == -trade["fees"]
        assert data["positions"][0]["cost"] > trade["price"]
        assert client.get("/api/frozen-forward?date=2026-12-31").json()["status"] != "COMPLETE"
        assert client.post("/api/frozen-forward").status_code == 405
    with engine.connect() as c:
        assert c.execute(text("SELECT config_json FROM st_strategy_center_config WHERE strategy_key='other'")).scalar() == "untouched"
    engine.dispose()


def test_prior_returns_only_and_minutes():
    values = [{c: dict(close=2., pre_close=2.) for c in f.FUNDS} for _ in range(21)]
    assert not f.leadership(values)
    values[-1][f.ETF]["close"] = 2.2
    assert f.leadership(values) == 20
    values[-6][f.ETF]["close"] = values[-5][f.ETF]["pre_close"] = 2.3
    assert f.leadership(values) == 10
    with pytest.raises(ValueError):
        f.leadership(values[1:])
    daily, minutes, chosen, _, _ = fixture()
    s, row = f.settle("2027-01-04", f.initial(), daily, minutes, chosen, 10)
    assert row["trades"][0]["qty"] == 6100
    assert s["equity"] == f.INITIAL - fee(1220000, etf=True)
    assert not f.settle("2027-01-04", f.initial(), daily, minutes, chosen, 9)[1]["trades"]
    s["positions"]["ETF"]["age"] = 9
    before = deepcopy(s)
    minutes[f.ETF][32, 4:] = 0
    after, sale = f.settle("2027-01-18", s, daily, minutes, chosen, 90)
    assert s == before and after["positions"] == {}
    assert len(sale["trades"]) == 1 and sale["trades"][0]["time"] == "10:03"
    assert sale["trades"][0]["pnl"] == -2*fee(1220000, etf=True)/100
    assert after["idle"] == 0


def test_no_new_entries_on_missing_evidence_and_recovery():
    daily, minutes, chosen, _, _ = fixture()
    initial = f.initial()
    minutes[f.ETF][62, 4] = 1
    after, row = f.settle("2027-01-04", initial, daily, minutes, chosen, 30)
    assert not row["trades"] and after["idle"] == 1
    assert initial["idle"] == 0
    daily, minutes, chosen, _, _ = fixture()
    state, _ = f.settle("2027-01-04", initial, daily, minutes, chosen, 30)
    daily[f.ETF]["pre_close"] = 1.9
    with pytest.raises(ValueError, match="前收"):
        f.settle("2027-01-05", state, daily, minutes, chosen, 29)
    assert state["positions"]["ETF"]["age"] == 0



def test_shared_policy_changes_do_not_silently_change_the_forward_book(monkeypatch):
    original = db.rule_digest()
    monkeypatch.setitem(f.pb._POLICY, "weight", 0.)
    assert db.rule_digest() != original
