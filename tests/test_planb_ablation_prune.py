"""The deployed candidate rules are identifiable separately from the auction study."""
from datetime import datetime
from pathlib import Path
import subprocess

import pandas as pd
from sqlalchemy import text

from biz.analysis import premarket_recommend_refresh as pm
from server.engine import verified_strategy as plan
from server.engine.solo_cockpit import _pool_rule_audit
from server.engine.strategy_four_lanes import confirm_auction_pool, load_action_pool
from tests.test_verified_dual_wallet_20261227 import _make_db, _seed_market

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_live_selection_and_other_flow_strategies_keep_the_baseline():
    default = dict(is_main=True, amount=5e8, amt5=5e8, change_pct=2.5, close=10, ma5=9.8, ma20=9,
                   ret10_prev=10, main_net_inflow=3e7, cf5=2e8, cf5_ratio=8, industry="IT")
    variants = {"pass": {}, "upper": {"ret10_prev": 12}, "extended": {"ret10_prev": 12.01},
                "ma5": {"ma5": 10}, "ma20": {"ma20": 10}, "outflow": {"main_net_inflow": -1},
                "zero": {"cf5": 0, "cf5_ratio": 0}, "partial": {"cf5": None, "cf5_ratio": None},
                "invalid": {"amt5": 0}, "insufficient": {"cf5": 1.99e8, "cf5_ratio": 7.96}}
    frame = pd.DataFrame.from_dict({k: {**default, **v} for k, v in variants.items()}, orient="index")
    main = plan._filter(frame, 0, 6.5, 2e8, inds={"IT"}, ret10_hi=plan.MAINLINE_MAX_RET10_PREV_PCT,
                        min_cf5_ratio=plan.S_TIER_MIN_CF5_RATIO_PCT)
    assert main.index.tolist() == ["pass", "upper"]
    for track in (plan._filter(frame, 0.3, 5.5, 1.5e8, ret10_lo=-6),
                  plan._filter(frame, 0, 6, 2e8, inds={"IT"})):
        assert "insufficient" in track.index
        assert not {"zero", "ma5", "partial", "upper"}.intersection(track.index)
    assert plan.VERIFIED_STRATEGY_VERSION == "planb-max2-5w-20261230"
    assert (plan.MAINLINE_MARKET_OPEN_UP_MIN_PCT, plan.MAINLINE_MARKET_OPEN_UP_MAX_PCT) == (50, 85)


def test_missing_flow_is_not_zero_and_does_not_change_breadth():
    engine = _make_db()
    td, _ = _seed_market(engine, mode="icepoint", include_flow_last_day=True)
    before = plan.build_post_close_plan(engine, td)
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM sm_stock_capital_flow_daily WHERE stock_code='600101' AND trade_date="
                          "(SELECT MAX(trade_date) FROM sm_stock_capital_flow_daily WHERE trade_date < :td)"), {"td": td})
        conn.execute(text("UPDATE sm_stock_capital_flow_daily SET main_net_inflow=NULL "
                          "WHERE stock_code='600102' AND trade_date=:td"), {"td": td})
    partial = plan.build_post_close_plan(engine, td)
    assert before["market"]["up_pct"] == partial["market"]["up_pct"]
    assert partial["flow_coverage"] == before["flow_coverage"] - 1
    assert {x["stock_code"] for x in partial["candidates"]["icepoint"]} == {"600103", "002201"}
    frame = plan._load_frame(engine, td)[0]
    missing = plan._record("600102", frame.loc["600102"], "first_dip", 10.)
    for key in ("main_net_inflow", "net_inflow_yi", "cf5_ratio", "cf5_ratio_pct", "cf5_yi"):
        assert missing[key] is None


def test_injected_minutes_cannot_invent_morning_evidence_from_an_afternoon_quote():
    def classify(prices):
        return plan.classify_drive_nature(
            None, "2026-12-30", ["600101"], minute_prices={"600101": prices},
            kline_map={"600101": dict(pre_close=10, close=10.4, high=10.4, low=10, change_pct=4)},
            market_median_pct=0,
        )["600101"]
    assert classify([])["code"] != "ACTIVE_LEAD"
    assert classify([("14:50", 10.4)])["code"] != "ACTIVE_LEAD"
    assert classify([("09:45", 10.1), ("11:30", 10.2)])["code"] == "ACTIVE_LEAD"


def test_auction_price_boundaries_match_the_pair_even_with_floating_point_noise():
    for prior, opening, expected in ((12., 11.58, "EXECUTABLE"), (9.25, 9.62, "INVALIDATED")):
        item = dict(stock_code="600101", stock_name="主线", close=prior, strategy_key="domestic_mainline")
        pool = dict(flat_items=[item], verified_strategy_version=plan.VERIFIED_STRATEGY_VERSION,
                    selection_rule_version=plan.SELECTION_RULE_VERSION)
        result = confirm_auction_pool(None, pool, quotes_by_code={"600101": {"open": opening, "pre_close": prior}},
                                      market_open_up_pct=60, persist=False)
        assert result["flat_items"][0]["auction_status"] == expected


def test_unknown_pool_has_no_invented_audit_or_auction():
    old = dict(verified_strategy_version=plan.VERIFIED_STRATEGY_VERSION, status="READY",
               verified_plan_context={"ablation_audit": {"pruned_rules": ["obsolete"]}})
    assert _pool_rule_audit(old) is None
    assert confirm_auction_pool(None, old, persist=False)["no_trade"]
    pool = dict(old, selection_rule_version=plan.SELECTION_RULE_VERSION,
                verified_plan_context={"ablation_audit": plan.SELECTION_RULE_AUDIT})
    assert _pool_rule_audit(pool)["status"] == "BASELINE"
    assert _pool_rule_audit(dict(pool, selection_rule_version="other")) is None


def test_stale_rules_rebuild_only_before_auction_without_overwriting_archive(monkeypatch):
    engine = _make_db()
    td, day = _seed_market(engine, mode="icepoint", include_flow_last_day=True)
    from server.engine.market_truth import _kv_write
    from server.engine.strategy_four_lanes import ACTION_POOL_KEY
    previous = dict(trade_date=td, truth_hash="original", edition="post_close", status="READY",
                    verified_strategy_version=plan.VERIFIED_STRATEGY_VERSION, flat_items=[])
    _kv_write(engine, ACTION_POOL_KEY, {"by_date": {td: {"editions": {"post_close": previous}}}})
    monkeypatch.setattr(pm, "_now_shanghai", lambda: datetime.fromisoformat(day + " 08:30:00"))
    truth = dict(status="READY", trade_date=td, truth_hash="original", applicable_trade_date=day)
    monkeypatch.setattr(pm, "load_market_truth", lambda *a, **k: truth)
    result = pm.refresh_premarket_recommend_pool(engine, execution_date=day)
    assert result["status"] == "OK"
    archived = load_action_pool(engine, trade_date=td, edition="post_close")
    morning = load_action_pool(engine, trade_date=td, edition="premarket")
    assert not archived["flat_items"] and _pool_rule_audit(archived) is None
    assert morning["flat_items"] and morning["selection_rule_version"] == plan.SELECTION_RULE_VERSION
    assert _pool_rule_audit(morning)["status"] == "BASELINE"
    truth["trade_date"] = day
    assert pm.refresh_premarket_recommend_pool(engine, execution_date=day)["status"] == "UNAVAILABLE"
    monkeypatch.setattr(pm, "_now_shanghai", lambda: datetime.fromisoformat(day + " 09:26:00"))
    assert pm.refresh_premarket_recommend_pool(engine, execution_date=day)["status"] == "UNAVAILABLE"
    assert load_action_pool(engine, trade_date=td, edition="premarket") == morning


def test_solo_cockpit_js_action_first_hierarchy_and_syntax():
    js_path = REPO_ROOT / "server/static/js/solo-cockpit.js"
    chk = subprocess.run(["node", "--check", str(js_path)], capture_output=True, text=True, check=False)
    assert chk.returncode == 0, chk.stderr

    src = js_path.read_text(encoding="utf-8")
    assert "scQuickDecisionCard" in src
    assert "深度市场研究层" in src
    assert "scFollowResearchDrawer" in src
    assert "查看本池选股规则与验证范围" in src
    # Verify action-first order: holdings -> opportunities -> AI copilot -> deep research mounts
    pos_compose = src.index("html += holdingsHtml + oppHtml + aiCopilotHtml")
    assert pos_compose > 0
    assert src.index('id="scMarketBehaviorMount"', pos_compose) < src.index('id="scFollowResearchDrawer"', pos_compose)
