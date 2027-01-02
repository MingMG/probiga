from copy import deepcopy
from datetime import datetime

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from server.api.routers import planb_auction as api
from server.common.qmt_history_coverage import minute_time_grid
from server.engine import planb_pair as db, planb_auction as sim

DAY = "2027-01-04"
PRIOR = "2026-12-31"


def example(code="000001", day=DAY, signal=PRIOR):
    return dict(stock_code=code, stock_name="样本", strategy_key="domestic_mainline", lane="mainline",
                close=10., verified_plan=dict(strategy_key="domestic_mainline", wallet="main",
                    buy_date=day, signal_date=signal, limit_price=10.39, gap_down_floor_price=9.65,
                    gap_up_skip_pct=4., gap_down_skip_pct=-3.5, stop_ratio=.95,
                    requires_market_open_up_pct=50., max_market_open_up_pct=85.))


def bar(op=10., px=10.):
    return dict(auction_open=op, open=op, pre_close=10., high=max(op,px), low=min(op,px), close=px,
                limit_up=11., limit_down=9., suspended=False, vol_ratio=1., ma5=10., ma10=10.,
                minutes=[(t[:5],px,200000.) for t in minute_time_grid()[1:]])


def simulate(ratio, filtered, tape=None):
    return sim.settle(sim.initial(), DAY, PRIOR, [example()], ratio, {"000001":tape or bar()}, filtered=filtered)


@pytest.mark.parametrize("pct,allowed", [(49.99,False),(50.,True),(84.99,True),(85.,False)])
def test_only_market_gate_changes(pct, allowed):
    a,ra = simulate(pct,True)
    b,rb = simulate(pct,False)
    assert (a==b) == allowed and bool(ra["trades"]) == allowed
    assert rb["trades"][0]["time"] == "09:31" and b["equity"] < 50000


@pytest.mark.parametrize("op,accepted", [(9.64,False),(9.65,True),(10.39,True),(10.4,False)])
def test_individual_gaps_preserved(op,accepted):
    for f in [True,False]:
        assert bool(simulate(70,f,bar(op, min(10.,op)))[1]["trades"]) == accepted


def test_limit_and_capacity_still_bind_without_breadth():
    # Reproduce the observed 2026-12-31 opening print, limit and first minute.
    it = example()
    it.update(close=25.36)
    it["verified_plan"].update(limit_price=26.37, gap_down_floor_price=24.47)
    tape = dict(bar(25.71,26.54),pre_close=25.36,limit_up=27.90,limit_down=22.82)
    _,r = sim.settle(sim.initial(),DAY,PRIOR,[it],26.42,{"000001":tape},filtered=False)
    assert r["picks"][0]["rejection"]=="LIMIT_PRICE_EXCEEDED" and not r["trades"]
    tape = bar()
    tape["minutes"][0]=("09:31",10.,1.)
    assert simulate(20,False,tape)[1]["picks"][0]["rejection"]=="INSUFFICIENT_VOLUME"


def test_sale_signal_cannot_fill_on_same_day_or_reuse_slot():
    a = sim.initial()
    items = [example(),example("600000")]
    tape=bar()
    tape["minutes"][1]=("09:32",9.40,200000.)
    b,r=sim.settle(a,DAY,PRIOR,items,75,{"000001":tape,"600000":tape},filtered=True)
    assert len(r["trades"])==2 and not a["open_positions"]
    tomorrow="2027-01-05"
    c,r=sim.settle(b,tomorrow,DAY,[example("600002",tomorrow,DAY)],75,
                   {code:bar() for code in ("000001","600000","600002")},filtered=True)
    assert not c["open_positions"] and len(b["open_positions"])==2
    assert [v["side"] for v in r["trades"]]==["卖出","卖出"]
    assert round(sum(v["pnl"] for v in r["trades"]),2)==r["total_pnl"]


def test_preauction_provenance_and_version():
    ed = dict(status="READY",trade_date=PRIOR,applicable_trade_date=DAY,edition="premarket",
              verified_strategy_version=sim.VERSION, observed_at=DAY+" 08:30:12",decision={"status":"TRADE"},
              flat_items=[example(),dict(strategy_key="tamed_leader")])
    doc = {"by_date":{PRIOR:{"editions":{"premarket":ed}}}}
    with pytest.raises(ValueError):
        db.premarket(doc,PRIOR,DAY)
    ed["selection_rule_version"] = sim.plan.SELECTION_RULE_VERSION
    assert db.premarket(doc,PRIOR,DAY)[1]==[example()]
    ed["observed_at"]=DAY+" 09:26:00"
    with pytest.raises(ValueError):
        db.premarket(doc,PRIOR,DAY)
    ed.update(observed_at=DAY+" 08:30:00",verified_strategy_version="adaptive-v2-20261229")
    with pytest.raises(ValueError):
        db.premarket(doc,PRIOR,DAY)


def test_atomic_recovery_no_other_ledgers_written(monkeypatch):
    engine=create_engine("sqlite://",poolclass=StaticPool,connect_args={"check_same_thread":False})
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE st_strategy_center_config(
         strategy_key TEXT PRIMARY KEY, enabled INTEGER, base_weight REAL,
         config_json TEXT, version INTEGER, updated_by TEXT, updated_at TEXT)"""))
        c.execute(text("INSERT INTO st_strategy_center_config(strategy_key,config_json) VALUES ('other','unchanged')"))
    dates=[PRIOR,DAY,"2027-01-05"]
    monkeypatch.setattr(db,"calendar",lambda _:dates)
    book=dict(version=sim.VERSION,dates=dates,days={},pending=None,states={s:sim.initial() for s in sim.SIDES})
    db.commit(engine,book)
    at=lambda stamp:datetime.fromisoformat(stamp).replace(tzinfo=db.CN)
    now=at(DAY+" 16:10")
    assert db.advance(engine,at(DAY+" 16:09"))["status"]=="NOT_STARTED"
    monkeypatch.setattr(db,"inputs",lambda *a:([example()],24,{"000001":bar()},{"source":"test"}))
    real=sim.settle
    def interrupted(*a,**kw):
        if not kw["filtered"]:
            raise ValueError("第二账数据不全")
        return real(*a,**kw)
    monkeypatch.setattr(sim,"settle",interrupted)
    with pytest.raises(ValueError):
        db.advance(engine,now)
    saved=db.read(engine)
    assert not saved["days"] and saved["states"]==book["states"]
    assert db.snapshot(saved,now=now)["status"]=="BLOCKED"
    monkeypatch.setattr(sim,"settle",real)
    assert db.advance(engine,now)["written"]==1
    saved=deepcopy(db.read(engine))
    assert db.advance(engine,now)["written"]==0 and saved==db.read(engine)
    monkeypatch.setattr(api,"get_engine",lambda:engine)
    app=FastAPI()
    app.include_router(api.router,prefix="/api")
    r=TestClient(app).get("/api/planb-auction?date="+DAY)
    assert r.headers["cache-control"]=="no-store"
    assert r.json()["filtered"]["equity"]==50000 and r.json()["unfiltered"]["equity"]<50000
    with engine.connect() as c:
        assert c.execute(text("select config_json from st_strategy_center_config where strategy_key='other'")).scalar()=="unchanged"

def test_use_actual_auction_when_available():
    item = dict(example(), auction_open=10.02, auction_status="INVALIDATED")
    edition = dict(stage="AUCTION_CONFIRMED", auction_confirmed_at=DAY+" 09:26:05", market_open_up_pct=28.)
    pct, opens, proof = db.opening(None,DAY,edition,[item])
    assert pct==28 and opens=={"000001":10.02} and proof["observed_at"]==DAY+" 09:26:05"
