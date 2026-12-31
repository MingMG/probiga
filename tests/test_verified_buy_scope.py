"""Buy scope changes affect only prospective recommendations, not market evidence."""
from copy import deepcopy
from datetime import datetime

import pandas as pd

from biz.analysis import premarket_recommend_refresh as pm
from server.engine import strategy_four_lanes as lanes, verified_strategy as plan


DAY, BUY = "2026-12-30", "2026-12-31"


def test_tamed_leader_refills_before_head_eight_without_changing_market(monkeypatch):
    codes = [f"68800{i}" for i in range(8)] + ["300123"]
    frame = pd.DataFrame([dict(
        industry="sector", is_main=False, is_zt=True, is_20cm=True, is_one_word_zt=False,
        change_pct=20. if i < 8 else 16., close=10., open=9., low=9., high=10.,
        amount=(12-i)*1e8, vol_ratio5=12-i, close_pos=1., ret20_prev=10., ma20=9.,
        main_net_inflow=(12-i)**2*1e7,
    ) for i, _ in enumerate(codes)], index=codes)
    monkeypatch.setattr(plan, "flow_coverage", lambda *_: (5500, 5500))
    monkeypatch.setattr(plan, "_load_frame", lambda *_: (frame, {DAY: {"zt_cnt": 8}}, {}, "test"))
    monkeypatch.setattr(plan, "compute_etf_trend_wallet", lambda *_: {})
    monkeypatch.setattr(plan, "compute_mainline_radar", lambda s, *a, **k: {"count": len(s)})
    observed = {}
    def drive(*args, **kw):
        observed.update(kw["industry_medians"])
        return {}
    monkeypatch.setattr(plan, "classify_drive_nature", drive)
    result = plan.build_post_close_plan(None, DAY, record_audit=False)
    pick, = result["candidates"]["tamed_leader"]
    assert pick["stock_code"] == "300123" and pick["score"] == 100
    assert result["mainline_radar"]["count"] == 9
    assert result["market"]["zt_cnt"] == 8 and observed["sector"] == 20.


def test_auction_filters_legacy_shortlist_without_mutating_archive():
    def item(code):
        return dict(stock_code=code, close=10., strategy_key="tamed_leader",
                    verified_plan=dict(strategy_key="tamed_leader", rank=2, signal_close=10.))
    old = dict(trade_date=DAY, applicable_trade_date=BUY, flat_items=[item("688001"), item("300123")])
    saved = deepcopy(old)
    quotes = {x["stock_code"]: {"open": 10., "pre_close": 10.} for x in old["flat_items"]}
    result = lanes.confirm_auction_pool(None, old, quotes_by_code=quotes, persist=False)
    pick, = result["flat_items"]
    assert old == saved and result["auction_summary"]["executable"] == result["total_candidates"] == 1
    assert pick["stock_code"] == "300123" and pick["verified_plan"]["rank"] == 1
    empty = lanes.confirm_auction_pool(None, dict(old, flat_items=[item("688001")]), persist=False)
    assert not empty["flat_items"] and empty["no_trade"] and empty["action_policy"]["position_cap_pct"] == 0
    blocked = plan.build_operation_plan(item("688001"), signal_date=DAY, buy_date=BUY, sell_date="", rank=1)
    assert not blocked["shares"] and "买入权限" in blocked["buy_instruction"]


def test_premarket_scope_refill_does_not_overwrite_prior_close(monkeypatch):
    old = dict(status="READY", verified_strategy_version=plan.VERIFIED_STRATEGY_VERSION,
               verified_plan_context={}, etf_trend_wallet={}, mainline_radar={"hot_clusters": []},
               flat_items=[{"stock_code": "688001"}])
    monkeypatch.setattr(pm, "_prev_trade_date", lambda *_: DAY)
    monkeypatch.setattr(pm, "_now_shanghai", lambda: datetime.fromisoformat(BUY + " 08:30:00"))
    monkeypatch.setattr(pm, "load_action_pool", lambda *a, **k: old)
    monkeypatch.setattr(pm, "load_market_truth", lambda *a, **k: {"status":"READY"})
    monkeypatch.setattr(pm, "save_premarket_action_pool", lambda *a, **k: None)
    def rebuild(*args, **kw):
        assert kw["force"] and not kw["persist"]
        return dict(status="WAITING_DATA")
    monkeypatch.setattr(pm, "build_four_lane_pool", rebuild)
    out = pm.refresh_premarket_recommend_pool(None, execution_date=BUY)
    assert out["status"] == "WAITING_DATA" and not out["items"]
    assert old["flat_items"] == [{"stock_code": "688001"}]
