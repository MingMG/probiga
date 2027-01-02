"""Unit tests for the solo-trader A-share cockpit & holding guard engine."""

import hashlib
import json
import time
from datetime import date, timedelta

from sqlalchemy import create_engine, text

from server.engine import solo_cockpit as cockpit
from server.engine.solo_cockpit import diagnose_holding_bar, evaluate_auction_light


def test_diagnose_holding_limit_up_locks():
    r = diagnose_holding_bar(
        close=14.32, open_px=13.20, high=14.32, change_pct=9.98,
        ma5=12.65, ma20=11.98, vol_ratio_5d=4.46, turnover_ratio=10.94,
    )
    assert r["state"] == "HOLD_ACCELERATE"
    assert r["severity"] == "safe"


def test_diagnose_holding_high_open_low_close_alerts():
    r = diagnose_holding_bar(
        close=10.00, open_px=10.50, high=10.60, change_pct=-1.0,
        ma5=10.10, ma20=9.80, vol_ratio_5d=2.8, turnover_ratio=12.0,
    )
    assert r["state"] == "WARN_REDUCE_T0"
    assert r["severity"] == "danger"
    assert any("高开低走" in a for a in r["alerts"])


def test_diagnose_holding_dead_hold_below_ma20():
    r = diagnose_holding_bar(
        close=17.80, open_px=18.00, high=18.10, change_pct=-1.1,
        ma5=18.25, ma20=18.27, vol_ratio_5d=0.60, turnover_ratio=0.55,
    )
    assert r["state"] == "RISK_DEAD_HOLD"
    assert r["severity"] == "danger"


def test_diagnose_holding_healthy_shrink_vol_pullback():
    r = diagnose_holding_bar(
        close=56.62, open_px=56.80, high=57.10, change_pct=-0.61,
        ma5=57.04, ma20=55.06, vol_ratio_5d=0.63, turnover_ratio=0.81,
    )
    assert r["state"] == "HOLD_HEALTHY"
    assert r["severity"] == "safe"


def test_auction_light_rules():
    assert evaluate_auction_light(track="DRAGON", prev_close=10.0, live_open=10.3, live_price=10.3, is_same_day_live=True)["code"] == "GREEN"
    assert evaluate_auction_light(track="DRAGON", prev_close=10.0, live_open=9.7, live_price=9.7, is_same_day_live=True)["code"] == "RED"
    assert evaluate_auction_light(track="PULLBACK", prev_close=10.0, live_open=10.1, live_price=10.1, is_same_day_live=True)["code"] == "GREEN"
    assert evaluate_auction_light(track="PULLBACK", prev_close=10.0, live_open=10.5, live_price=10.5, is_same_day_live=True)["code"] == "RED"
    assert evaluate_auction_light(track="DRAGON", prev_close=10.0, live_open=None, live_price=None, is_same_day_live=False)["code"] == "STANDBY"
    # Verified mode aligns strictly with verified_strategy.auction_gate [-3.5%, +4.0%)
    assert evaluate_auction_light(track="DRAGON", prev_close=10.0, live_open=10.45, live_price=10.45, is_same_day_live=True, verified=True)["code"] == "RED"
    assert evaluate_auction_light(track="DRAGON", prev_close=10.0, live_open=9.80, live_price=9.80, is_same_day_live=True, verified=True)["code"] == "GREEN"


def test_completed_replay_is_redacted_date_bound_and_refreshed_without_reloading_market(tmp_path, monkeypatch):
    engine = create_engine("sqlite://")
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path))
    dates = [(date(2025, 1, 1) + timedelta(days=i)).isoformat() for i in range(41)]
    request = dict(end=dates[-1], capital=50000)
    job_id = hashlib.sha256(json.dumps(request, sort_keys=True).encode()).hexdigest()[:32]
    folder = tmp_path / "causal-research" / job_id
    (folder / "review").mkdir(parents=True)
    rows = [dict(strategy=name, cost_bps=cost, trades=5, return_pct=-2, max_drawdown_pct=3,
                 missing=0, open_positions=0, details="private")
            for cost in (25, 50, 100) for name in ("W1", "W2", "W3", "W4", "W4_LOCK", "COMBO3", "COMBO4")]
    checks = dict(coverage=False, cash=True, causality=True, positions=True, out_of_sample=False)
    recent = [dict(row, return_pct=1) for row in rows]
    rows[0]["missing"] = 1
    recent[0]["trades"] = 0
    raw = json.dumps(dict(mode="HISTORICAL_REPLAY", dates=dates, request=request, checks=checks,
                          summary=rows, recent_summary=recent)).encode()
    # The 108-strategy report with all stress summaries exceeded 1 MiB.
    raw = raw.ljust(1_057_664)
    digest = hashlib.sha256(raw).hexdigest()
    (folder / "replay.json").write_bytes(raw)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE st_job_v2(job_type TEXT, job_id TEXT, status TEXT, result_ref TEXT, finished_at TEXT)"))
        conn.execute(text("INSERT INTO st_job_v2 VALUES('CAUSAL_REPLAY', :id, 'COMPLETED', :d, '2025-02-11 10:00:00')"),
                     dict(id=job_id, d=digest))
    assert cockpit._replay_scorecard(engine, "2025-02-10") == {"status": "NOT_STARTED"}
    base = {"unified_paper_ledger": {"schema": cockpit._PAPER_SCHEMA, "tri_wallet_summary": {}}}
    monkeypatch.setattr(cockpit, "_CACHE", {"__LATEST__": (time.monotonic(), "v", base)})
    monkeypatch.setattr("server.engine.market_truth.resolve_latest_trade_date", lambda e: "")
    monkeypatch.setattr("server.engine.market_truth.read_unified_db_version", lambda e: "v")
    monkeypatch.setattr(cockpit, "_with_live_quotes", lambda e, doc: doc)
    card = cockpit.build_solo_cockpit(engine)["backtest_scorecard"]
    assert card["status"] == "COMPLETE" and card["review_status"] == "NOT_STARTED"
    assert card["performance_conclusion"] == "UNKNOWN" and not card["funding_eligible"]
    assert card["checks"] == checks and "private" not in json.dumps(card)
    assert card["summary"][0]["return_pct"] is None and card["recent_summary"][0]["return_pct"] is None
    assert card["summary"][1]["return_pct"] == -2 and card["recent_summary"][1]["return_pct"] == 1
    assert card["recent_period"].startswith(dates[1]) and "backtest_scorecard" not in base

    receipt_path = folder / "review" / "receipt.json"
    unit = dict(status="COMPLETE", raw="{}", answer={}, provider={"raw_sha256": hashlib.sha256(b"{}").hexdigest()})
    receipt = dict(status="COMPLETE", last_progress_at="2025-02-11T16:01:00+00:00", input_sha256=digest,
                   units={key: unit for key in ("blind_codex", "blind_gemini", "cross_codex", "cross_gemini")})
    receipt_path.write_text(json.dumps(receipt))
    assert cockpit._replay_scorecard(engine, "2025-02-11")["review_status"] == "NOT_STARTED"
    assert cockpit.build_solo_cockpit(engine)["backtest_scorecard"]["review_status"] == "COMPLETE"
    # Full evidence plus four reviews from the 128-strategy study exceeds 1 MiB.
    receipt["evidence"] = {"summary": [{"strategy": f"group-{i}", "detail": "x" * 900}
                                        for i in range(128 * 3 * 3)]}
    expanded = json.dumps(receipt).encode()
    assert len(expanded) > 1 << 20
    receipt_path.write_bytes(expanded)
    assert cockpit._replay_scorecard(engine)["review_status"] == "COMPLETE"
    receipt_path.write_bytes(expanded.ljust((4 << 20) + 1))
    assert cockpit._replay_scorecard(engine)["review_status"] == "BLOCKED"
    receipt_path.write_text(json.dumps(dict(receipt, input_sha256="unknown")))
    assert cockpit._replay_scorecard(engine)["review_status"] == "BLOCKED"
    (folder / "replay.json").write_bytes(raw + b" ")
    assert cockpit._replay_scorecard(engine) == {"status": "BLOCKED"}
    oversized = raw.ljust(2**21 + 1)
    (folder / "replay.json").write_bytes(oversized)
    with engine.begin() as conn:
        conn.execute(text("UPDATE st_job_v2 SET result_ref=:d"), dict(d=hashlib.sha256(oversized).hexdigest()))
    assert cockpit._replay_scorecard(engine) == {"status": "BLOCKED"}


def test_rejects_legacy_paper_cache_and_old_scorecard(monkeypatch):
    legacy = {"unified_paper_ledger": {"schema": "probiga.unified-four-lane-paper-ledger.v1",
                                       "tri_wallet_summary": {}}}
    old = {"backtest_scorecard": {"rows": ["old"]},
           "unified_paper_ledger": {"schema": cockpit._PAPER_SCHEMA, "tri_wallet_summary": {}}}
    monkeypatch.setattr(cockpit, "_CACHE", {"__LATEST__": (time.monotonic(), "v", legacy)})
    monkeypatch.setattr(cockpit, "_db_cache_read", lambda *a, **k: (time.time(), old))
    monkeypatch.setattr("server.engine.market_truth.resolve_latest_trade_date", lambda e: "")
    monkeypatch.setattr("server.engine.market_truth.read_unified_db_version", lambda e: "v")
    monkeypatch.setattr("server.common.battle_chain_delivery.load_unified_battle_bundle", lambda *a, **k: {})
    assert cockpit._cached_cockpit(None, None, _force=False)["status"] == "unavailable"


def test_atr_sizing_scales_with_volatility_and_governor():
    from server.engine.solo_risk_guard import compute_atr_sizing

    high_vol = compute_atr_sizing([11.5] * 20, [9.5] * 20, [10.0] * 20, hard_stop=9.4, max_risk_pct=1.2, max_single_pct=15.0)
    low_vol = compute_atr_sizing([10.2] * 20, [9.9] * 20, [10.0] * 20, hard_stop=9.6, max_risk_pct=1.2, max_single_pct=15.0)
    assert low_vol["rec_pos_pct"] > high_vol["rec_pos_pct"]
    halved = compute_atr_sizing([10.2] * 20, [9.9] * 20, [10.0] * 20, hard_stop=9.6, max_risk_pct=1.2, max_single_pct=15.0, governor_scale=0.5)
    assert halved["rec_pos_pct"] <= low_vol["rec_pos_pct"]


def test_monitor_data_no_unbound_local_error_with_current_overview(monkeypatch):
    """Regression: monitor_data must not raise UnboundLocalError on observed_at when current_overview is present."""
    from datetime import datetime as _dt
    from server.api.routers import hot_data as hd

    monkeypatch.setattr(hd, "_cache_get", lambda *_a, **_k: None)
    monkeypatch.setattr(hd, "_cache_set", lambda *_a, **_k: None)
    monkeypatch.setattr(hd, "_portfolio_is_trading_day", lambda _d: True)
    monkeypatch.setattr(hd, "_get_realtime_overview", lambda allow_close=False: {
        "total": 5000, "up_cnt": 1300, "down_cnt": 3600, "sideline_cnt": 400,
        "total_amount": 1.2e12, "small_total": 1000, "small_up_cnt": 250, "small_avg_chg": -1.5,
        "data_time": "2026-12-30 15:00:00", "data_source": "qmt_current", "coverage": 0.99,
    })
    monkeypatch.setattr(hd, "_monitor_resolve_trade_date", lambda _d: "2026-12-30")
    monkeypatch.setattr(hd, "_monitor_history_trade_dates", lambda _d, limit=20: ["2026-12-29", "2026-12-30"])
    monkeypatch.setattr(hd, "_monitor_overview_map", lambda _ds: {"2026-12-29": {"total": 5000, "up_cnt": 3000, "down_cnt": 1900, "sideline_cnt": 500, "total_amount": 1.3e12, "small_total": 1000, "small_up_cnt": 600, "small_avg_chg": 0.5}})
    monkeypatch.setattr(hd, "_monitor_hot_rows_map", lambda _ds, use_current=False: {})
    monkeypatch.setattr(hd, "_monitor_index_price_map", lambda _ds: {"2026-12-30": {"price": 6200.0, "change_pct": -1.2}})
    monkeypatch.setattr(hd, "_read_sql", lambda *_a, **_k: [])

    class _FakeDT(_dt):
        @classmethod
        def now(cls, tz=None):
            return _dt(2026, 12, 30, 17, 30, 0, tzinfo=tz)

    monkeypatch.setattr(hd, "datetime", _FakeDT)
    res = hd.monitor_data("2026-12-30")
    assert res["status"] == "available"
    assert res["trade_date"] == "2026-12-30"
    assert res["up_count"] == 1300


def test_fast_mode_skips_replay_scorecard_and_cache_invalidation(monkeypatch):
    """V2 fast-mode contract: skips heavy replay scorecard & clears cache on portfolio mutation."""
    base = {
        "status": "ok",
        "trade_date": "2026-12-31",
        "unified_paper_ledger": {"schema": cockpit._PAPER_SCHEMA, "tri_wallet_summary": {}},
        "playbooks": {"dragons": [], "pullbacks": []},
        "holdings_guard": {"count": 0, "alert_count": 0, "items": []},
    }
    monkeypatch.setattr(cockpit, "_CACHE", {"__LATEST__": (time.monotonic(), "v1", base)})
    monkeypatch.setattr("server.engine.market_truth.resolve_latest_trade_date", lambda e: "")
    monkeypatch.setattr("server.engine.market_truth.read_unified_db_version", lambda e: "v1")
    called = {"fast": None, "replay": 0}

    def _fake_live(_e, doc, *, fast=False):
        called["fast"] = fast
        return dict(doc, fast_mode=fast, server_now="2027-01-02 10:30:00", quote_age_seconds=None, holdings_last_synced_at="")

    monkeypatch.setattr(cockpit, "_with_live_quotes", _fake_live)
    monkeypatch.setattr(cockpit, "_replay_scorecard", lambda *_a, **_k: called.__setitem__("replay", called["replay"] + 1) or {})

    fast_doc = cockpit.build_solo_cockpit_fast(None)
    assert fast_doc["fast_mode"] is True
    assert called["fast"] is True
    assert called["replay"] == 0
    assert "backtest_scorecard" not in fast_doc

    cockpit.invalidate_solo_cockpit_cache(None)
    assert cockpit._CACHE == {}


def test_slim_wecom_auction_card_format():
    """V2 09:26 WeCom auction push emits a crisp, scannable action card."""
    from server.common.battle_chain_delivery import render_battle_chain_markdown

    bundle = {
        "status": "READY",
        "trade_date": "2026-12-31",
        "close_trade_date": "2026-12-31",
        "applicable_trade_date": "2027-01-04",
        "market_truth": {
            "cycle_label": "修复窗口",
            "metrics": {"breadth_pct": 62.4, "up_count": 3100, "down_count": 1800, "limit_up_count": 72, "limit_down_count": 4, "total_amount_yi": 16200},
            "no_trade_gate": {"light": "GREEN", "position_cap_pct": 60, "single_stock_cap_pct": 60},
        },
        "action_pool": {
            "verified_strategy_version": "planb-max2-5w-s4-v2",
            "decision": {"headline": "绿灯进攻 · 5万纯股最多2只"},
            "flat_items": [
                {
                    "stock_code": "600271",
                    "stock_name": "航天信息",
                    "close": 11.98,
                    "verified_plan": {
                        "action_tier": "S",
                        "strategy_key": "domestic_mainline",
                        "tier_badge": "🔥 S级重拳出击",
                        "shares": 2500,
                        "weight_pct": 60,
                        "budget_yuan": 30000,
                        "limit_price": 12.10,
                    },
                }
            ],
        },
        "daily_playbook": {
            "real_holdings_diagnosis": [
                {"stock_code": "000938", "stock_name": "紫光股份", "source": "USER_MAIN_PORTFOLIO", "market_value": 27900, "pnl_pct": 8.5, "action": "涨停封死锁仓"},
            ]
        },
        "effective_caps": {"position_cap_pct": 60, "single_stock_cap_pct": 60},
    }
    bundle["action_pool"]["auction_summary"] = {"market_open_up_pct": 62.4}
    bundle["action_pool"]["flat_items"][0]["auction_status"] = "EXECUTABLE"
    bundle["action_pool"]["flat_items"][0]["auction_open"] = 12.05
    res = render_battle_chain_markdown(
        "auction",
        market_truth=bundle["market_truth"],
        action_pool=bundle["action_pool"],
        daily_playbook=bundle["daily_playbook"],
        handoffs=[{"stock_code": "000938", "stock_name": "紫光股份", "action": "涨停封死锁仓"}],
    )
    md = str(res.get("markdown") or "")
    assert "09:26 行动令" in md
    assert "600271 航天信息" in md
    assert "000938" in md
    assert len(md.splitlines()) <= 12


def test_v2_solo_cockpit_js_contract():
    """Verify V2 solo-cockpit.js exports fast-load, 15s refresh stop, 3s trade logger, K-line, and AI float hooks."""
    from pathlib import Path

    src = (Path(__file__).resolve().parents[1] / "server/static/js/solo-cockpit.js").read_text(encoding="utf-8")
    for token in (
        "mode=fast",
        "REFRESH_INTERVAL_MS = 15000",
        "openQuickTradeModal",
        "/api/portfolio/transact/",
        "openAiStockFloat",
        "openKlineModal",
        "stop: stopTimers",
        "renderBacktestCardHtml",
        "mountBacktestScorecard",
        "已满 2/2 只",
        "静默备选",
    ):
        assert token in src, f"missing V2 token in solo-cockpit.js: {token}"
