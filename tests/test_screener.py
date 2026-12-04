from datetime import datetime
from pathlib import Path
import re

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from server.api.routers import screener


def _client() -> TestClient:
    app = FastAPI()
    app.include_router(screener.router, prefix="/api")
    return TestClient(app)


def test_daily_pool_date_returns_complete_partition_outside_generic_row_cap(monkeypatch):
    engine = create_engine("sqlite+pysqlite://", poolclass=StaticPool,
                           connect_args={"check_same_thread": False})
    dates = [f"2026-10-{day}" for day in range(19, 26)]
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_screener_candidate_pool (
                id INTEGER PRIMARY KEY, stock_code TEXT, stock_name TEXT, source TEXT,
                screen_name TEXT, score REAL, as_of_date TEXT, status TEXT, reason TEXT,
                payload_json TEXT, created_at TEXT, updated_at TEXT
            )
        """))
        conn.execute(text("""
            INSERT INTO st_screener_candidate_pool (
                stock_code, source, as_of_date, status, score, payload_json, updated_at
            ) VALUES (:code, 'daily_pool', :day, 'PUBLISHED', :score, :payload, :day)
        """), [{"code": f"{rank:06d}", "day": day, "score": 100 - rank,
                "payload": f'{{"rank_no":{rank}}}'}
               for day in dates for rank in range(1, 31)])

    def query(sql, params=None, context=""):
        with engine.connect() as conn:
            return [dict(row) for row in conn.execute(text(sql), params or {}).mappings()]

    monkeypatch.setattr(screener, "_ensure_tables", lambda: None)
    monkeypatch.setattr(screener, "_engine_rows", query)
    with _client() as client:
        capped = client.get("/api/screener/candidates", params={"status": "PUBLISHED", "limit": 200}).json()
        assert sum(row["as_of_date"] == dates[0] for row in capped["data"]) == 20

        exact = client.get("/api/screener/candidates", params={"daily_pool_date": dates[0]}).json()
        assert exact["status"] == "ok"
        assert exact["selected_date"] == dates[0]
        assert exact["available_dates"] == dates[::-1]
        assert exact["total"] == 30
        assert {row["as_of_date"] for row in exact["data"]} == {dates[0]}
        assert {row["payload"]["rank_no"] for row in exact["data"]} == set(range(1, 31))

        latest = client.get("/api/screener/candidates", params={"daily_pool_date": "latest"}).json()
        assert latest["selected_date"] == dates[-1]
        assert latest["total"] == 30
        assert client.get("/api/screener/candidates", params={"daily_pool_date": "2026-02-30"}).status_code == 422
    engine.dispose()


def test_screener_catalog_exposes_unified_presets():
    response = _client().get("/api/screener/catalog")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert {item["key"] for item in body["presets"]} >= {
        "trend_breakout",
        "capital_support",
        "technical_cross",
    }
    versions = {item["version"]: item for item in body["versions"]}
    assert set(versions) == {"V2", "V3", "V4", "V5", "V6"}
    assert versions["V3"]["production_selector"] is True
    for version in ("V4", "V5", "V6"):
        assert versions[version]["lifecycle"] == "PRODUCTION_ADVISORY"
        assert versions[version]["decision"] == "ACTIVE_BOUNDED"
        assert versions[version]["production_selector"] is True
        assert versions[version]["research_release_gate"] == "BLOCK_ORDER_AUTHORITY"
        assert versions[version]["order_authority"] is False
    assert body["execution_boundary"] == {
        "production_ranking_active": True,
        "research_models_order_blocked": True,
        "paper_orders_allowed": False,
        "real_orders_allowed": False,
    }
    assert body["selector"]["mode"] == "V3_V4_V5_V6_GATED_MULTI_HORIZON_ENSEMBLE"
    assert body["selector"]["order_authority"] is False


def test_screener_status_blocks_stale_base_data(monkeypatch):
    dates = {
        "daily_kline": "2026-08-06",
        "current_quote": "2026-08-07",
        "capital_flow": "2026-08-07",
        "analysis": "2026-08-07",
        "recommendation": "2026-08-07",
        "news": "2026-08-07",
        "notice": "2026-08-07",
    }
    monkeypatch.setattr(
        screener,
        "_safe_runtime_latest_date",
        lambda source: dates[source],
    )

    result = screener._runtime_status(datetime(2026, 8, 10, 17, 0, 0))

    assert result["expected_completed_session"] == "2026-08-10"
    assert result["selection_ready"] is False
    assert result["recommendation_ready"] is False
    assert result["gate"] == "DATA_STALE"
    assert result["actionable_output_allowed"] is False


def test_screener_status_activates_bounded_v456_but_keeps_order_gate_blocked(monkeypatch):
    monkeypatch.setattr(
        screener,
        "_safe_runtime_latest_date",
        lambda _source: "2026-08-10",
    )

    response = _client().get("/api/screener/status")

    assert response.status_code == 200
    body = response.json()
    active = {
        item["version"]
        for item in body["versions"]
        if item["decision"] == "ACTIVE_BOUNDED"
    }
    assert active == {"V4", "V5", "V6"}
    assert body["selector"]["research_release_gates"] == {
        "V4": "BLOCK_ORDER_AUTHORITY",
        "V5": "BLOCK_ORDER_AUTHORITY",
        "V6": "BLOCK_ORDER_AUTHORITY",
    }
    assert body["actionable_output_allowed"] is False


def test_screener_ui_loads_status_and_labels_production_ensemble():
    root = Path(__file__).resolve().parents[1]
    script = (root / "server/static/js/app.js").read_text(encoding="utf-8")
    index = (root / "server/static/index.html").read_text(encoding="utf-8")
    trading_script = (root / "server/static/js/trading-v3.js").read_text(
        encoding="utf-8"
    )
    trading_page = (root / "server/static/trading-v3.html").read_text(
        encoding="utf-8"
    )
    execution_script = (root / "server/static/js/trading-v2.js").read_text(
        encoding="utf-8"
    )
    execution_page = (root / "server/static/trading-v2.html").read_text(
        encoding="utf-8"
    )

    assert "screenerJson('/api/screener/status')" in script
    assert "V3-V6 生产融合选股" in script
    assert "V4 硬门禁、V5 全局市场状态、V6 PIT 财务证据参与生产排序" in script
    assert "screenerVersionScores" in script
    assert "row.action || 'WATCH'" in script
    assert int(re.search(r'style\.css\?v=(\d+)', index).group(1)) >= 48
    assert re.search(r'app\.js\?v=[0-9a-f]{16}"', index)
    # Both navigation layouts are rendered dynamically; index does not duplicate them.
    assert 'id="sidebar"' in index
    assert 'data-tab="trading-v3-ledger"' not in index
    assert "{id:'trading-v3-candidates',modulePage:'v3',tradingView:'candidates'" in script
    assert "{id:'trading-v3-candidates', modulePage:'v3', tradingView:'candidates'" in script
    assert "if (item.candidateDecision)" in script
    assert "loadCandidateDecisionPage(d, container);" in script
    assert "if (item.candidateCenter)" in script
    assert "loadCandidateCenterPage(d, container);" in script
    assert "var isTradingItem = !!it.tradingSection;" in script
    assert "V3.6 生产真值" not in script
    assert "统一决策、研究验证与模拟账本" in script
    assert "保留原有完整账本视图" in script
    assert "V4 硬拒绝会计入证据覆盖" in script
    assert 'id="candidateCenterDateFilter"' in script
    assert 'id="candidateCenterStockFilter"' in script
    assert "queryButton.addEventListener('click', queryCandidateCenter)" in script
    assert "stockInput.addEventListener('input', applyStockFilter)" in script
    assert "今日大盘预期" in script
    assert "今天怎么操作" in script
    assert "数据回退，禁止推荐" in script
    assert "premarketForecastIsFresh" in script
    assert "历史回退主题不参与今天的市场预期" in script
    assert int(re.search(r'trading-v3\.js\?v=(\d+)', trading_page).group(1)) >= 43
    assert "自选股里的真实持仓，今天怎么操作" in trading_page
    assert "买入范围" in trading_page
    assert "卖出范围" in trading_page
    assert "/api/portfolio/holding-strategy" in trading_script
    assert "V2 执行门禁" not in script
    assert "当前 V2 快照" not in script
    assert "TODAY'S STRATEGY · 统一结论" in trading_page
    assert "必须通过统一执行门禁" in trading_page
    assert "当前模拟账户快照" in trading_page
    assert "function decisionRead(url, timeoutMs)" in script
    assert "!!requested && !!dataDate" in script
    assert "context.historical_read_only === true" in script
    assert "premarketForecastIsFresh" in script
    assert "return !!sessionDate && sessionDate ===" in script
    assert "state.loading=true" in trading_script
    assert "runRequestQueue(bootstrapRequest,1)" in trading_script
    assert "'/daily-result'" in trading_script
    assert "var bootstrapResult=results[0]||{}" in trading_script
    assert "if(!bootstrapResult.ok)" in trading_script
    assert "var daily=bootstrapResult.value||{}" in trading_script
    assert "api3(withDate('/overview'" not in trading_script
    assert "API_DOWN：每日结果接口不可用" in trading_script
    assert "if(delivery==='DEGRADED')" in trading_script
    assert "daily.acceptance.accepted!==true" in trading_script
    assert "runRequestQueue(requests,3)" in trading_script
    assert "ctx.data_blocked_reason" in trading_script
    assert "数据阻断（DATA_BLOCKED），本批次未形成策略池" in trading_script
    assert "请求超时（" in trading_script
    assert "ctx.historical_read_only===true" in trading_script
    assert "requestedFrameDate()" in trading_script
    assert "if(dateChanged||modeChanged||viewChanged)load()" in trading_script
    assert "V2 复验阻断" not in trading_script
    assert "V2 执行门禁" not in trading_script
    assert "V3 尚未产生首个决策" not in trading_script
    assert int(re.search(r'trading-v2\.js\?v=(\d+)', execution_page).group(1)) >= 16
    assert "模拟执行账本（内部 V2 协议）" in execution_page
    assert "正在读取统一模拟账本" in execution_page
    assert "V2 回测与决策执行器" not in execution_script
    assert "尚无完整 V2 快照" not in execution_script
    assert "today_closed_positions" in trading_script
    assert "data-position-detail-index" in trading_script
    assert "买入时间" in trading_page
    assert "卖出时间" in trading_page
    assert "卖出价格" in trading_page


def test_apply_filters_normalizes_rows_and_excludes_st():
    request = screener.ScreenerRunRequest(
        top=10,
        filters={"min_score": 50, "exclude_st": True},
    )
    rows, stats = screener._apply_filters(
        [
            {"stock_code": "1", "short_name": "Alpha", "change_pct": 2, "vol_ratio": 1.5},
            {"stock_code": "2", "short_name": "ST Beta", "change_pct": 8, "vol_ratio": 2.0},
            {"stock_code": "920305", "short_name": "云创退", "change_pct": 30, "vol_ratio": 3.0},
        ],
        request,
    )
    assert stats["input_count"] == 3
    assert [row["stock_code"] for row in rows] == ["000001"]
    assert rows[0]["stock_name"] == "Alpha"
    assert rows[0]["matched_conditions"]
    assert rows[0]["score"] > 50
    assert rows[0]["decision_scope"] == "PRODUCTION_SELECTION_ADVISORY"
    assert rows[0]["selector_mode"] == "V3_V4_V5_V6_GATED_MULTI_HORIZON_ENSEMBLE"
    assert rows[0]["action"] == "WATCH"
    assert rows[0]["actionable"] is False


def test_apply_filters_rejects_non_stock_and_future_listing_codes():
    request = screener.ScreenerRunRequest(top=10)
    rows, _stats = screener._apply_filters(
        [
            {"stock_code": "899050", "short_name": "北证指数"},
            {"stock_code": "810011", "short_name": "定转A"},
            {"stock_code": "301677", "short_name": "未上市"},
            {"stock_code": "600000", "short_name": "浦发银行"},
        ],
        request,
        listed_codes={"600000"},
    )

    assert [row["stock_code"] for row in rows] == ["600000"]


def test_run_preset_keeps_data_date_and_requested_date(monkeypatch):
    from server.api.routers import hot_data

    received = {}

    def fake_screen_stocks(**kwargs):
        received.update(kwargs)
        return {
            "data": [{"stock_code": "600001", "short_name": "Demo", "change_pct": 3}],
            "date": "2026-07-22",
            "data_date": "2026-07-22",
            "freshness": "fallback",
        }

    monkeypatch.setattr(screener, "_listed_codes", lambda _date: {"600001"})
    monkeypatch.setattr(
        screener,
        "_enrich_selector_evidence",
        lambda rows, _date, **_kwargs: rows,
    )
    monkeypatch.setattr(screener, "_attach_correlation_clusters", lambda rows, _date: rows)
    monkeypatch.setattr(hot_data, "screen_stocks", fake_screen_stocks)
    request = screener.ScreenerRunRequest(
        preset="trend_breakout",
        as_of_date="2026-07-23",
        filters={"vol_boost": 1.7, "min_change": 1.2, "max_change": 8.5},
    )
    result = screener._run_preset(request, "2026-07-23")
    assert result["requested_date"] == "2026-07-23"
    assert result["data_date"] == "2026-07-22"
    assert result["freshness"] == "fallback"
    assert result["data"][0]["data_date"] == "2026-07-22"
    assert result["decision_scope"] == "PRODUCTION_SELECTION_ADVISORY"
    assert result["actionable_output_allowed"] is False
    assert received["top"] == 6000
    assert received["vol_boost"] == 1.7
    assert received["min_change"] == 1.2
    assert received["max_change"] == 8.5


def test_enrich_selector_evidence_consumes_one_published_snapshot(monkeypatch):
    from tests.score_snapshot_helpers import scored_publication
    from server.common import daily_delivery_control
    receipt = scored_publication(trade_date="2026-08-10")
    monkeypatch.setattr(screener, "get_engine", lambda: object())
    monkeypatch.setattr(daily_delivery_control, "load_published_analysis_receipt", lambda *_args, **_kwargs: receipt)
    monkeypatch.setattr(screener, "_engine_rows", lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("mutable score query")))
    rows = screener._enrich_selector_evidence([{"stock_code": "600001", "change_pct": 3.2}], "2026-08-10")
    row = rows[0]
    assert row["final_trade_score"] == 81
    assert row["fundamental"] == 70
    assert row["global_market_regime_score"] == 66
    assert row["finance_pit_verified"] is True
    assert row["pit_score_binding_verified"] is True
    assert row["analysis_run_uid"] == receipt["run_uid"]
    assert row["score_snapshot_sha256"] == receipt["score_snapshot"]["payload_sha256"]
    assert row["change_pct"] == 3.2
    assert row["limit_up_locked"] is False

def test_correlation_clusters_use_overlapping_official_returns(monkeypatch):
    history = []
    for index in range(12):
        day = f"2026-07-{index + 1:02d}"
        for code, value in (("600001", 0.01 + index * 0.0001), ("600002", 0.02 + index * 0.0002), ("600003", -0.01 - index * 0.0001)):
            history.append({
                "stock_code": code,
                "trade_date": day,
                "pre_close": 100,
                "close": 100 * (1 + value),
            })

    monkeypatch.setattr(
        screener,
        "_engine_rows",
        lambda _sql, _params=None, context="": history
        if context == "screener_selector_correlation_history"
        else [],
    )

    rows = screener._attach_correlation_clusters(
        [{"stock_code": "600001"}, {"stock_code": "600002"}, {"stock_code": "600003"}],
        "2026-08-10",
    )

    by_code = {row["stock_code"]: row for row in rows}
    assert by_code["600001"]["correlation_cluster"] == by_code["600002"]["correlation_cluster"]
    assert by_code["600003"]["correlation_cluster"] != by_code["600001"]["correlation_cluster"]
    assert all(row["correlation_cluster_status"] == "VERIFIED_60D" for row in rows)


def test_candidate_center_passes_plain_values_to_recommendation_source(monkeypatch):
    monkeypatch.setattr(screener, "_enrich_selector_evidence", lambda rows, *_args, **_kwargs: rows)
    from server.api.routers import hot_data

    received = {}

    def fake_recommended_stocks(**kwargs):
        received.update(kwargs)
        return {
            "date": "2026-07-24",
            "freshness": {"status": "exact"},
            "data": [
                {
                    "stock_code": "600001",
                    "stock_name": "Demo",
                    "final_trade_score": 80,
                    "signal_status": "WATCH",
                }
            ],
        }

    monkeypatch.setattr(hot_data, "recommended_stocks", fake_recommended_stocks)
    monkeypatch.setattr(screener, "_engine_rows", lambda *_args, **_kwargs: [])

    result = screener.screener_candidate_center("2026-07-24", 10)

    assert result["status"] == "ok"
    assert result["summary"]["candidate_count"] == 1
    assert result["summary"]["buy_ready_count"] == 0
    assert result["candidates"][0]["action"] == "DATA_BLOCKED"
    assert result["candidates"][0]["new_buy_eligible"] is False
    assert received == {
        "trade_date": "2026-07-24",
        "strategy": "",
        "signal_status": "",
        "start_date": "",
        "end_date": "",
        "prefer_latest": True,
    }


def test_candidate_center_counts_buy_ready_only_when_all_four_gates_pass(monkeypatch):
    monkeypatch.setattr(screener, "_enrich_selector_evidence", lambda rows, *_args, **_kwargs: rows)
    from server.api.routers import hot_data

    monkeypatch.setattr(
        hot_data,
        "recommended_stocks",
        lambda **_kwargs: {
            "date": "2026-08-04",
            "data": [
                {
                    "stock_code": "000001",
                    "signal_status": "CONFIRM",
                    "recommend_status": "ALLOW",
                    "chase_risk_status": "ALLOW",
                    "ordinary_buy_eligible": 1,
                },
                {
                    "stock_code": "603221",
                    "signal_status": "BUY_READY",
                    "recommend_status": "ALLOW",
                    "chase_risk_status": "EXECUTION_BLOCKED",
                    "ordinary_buy_eligible": 0,
                },
            ],
        },
    )
    monkeypatch.setattr(screener, "_engine_rows", lambda *_args, **_kwargs: [])

    result = screener.screener_candidate_center("2026-08-04", 10)

    assert result["summary"]["buy_ready_count"] == 1
    by_code = {row["stock_code"]: row for row in result["candidates"]}
    assert by_code["000001"]["new_buy_eligible"] is True
    assert by_code["603221"]["new_buy_eligible"] is False
    assert by_code["603221"]["action"] == "EXECUTION_BLOCKED"
    assert result["actionable_output_allowed"] is False


def test_divergence_support_preset_filters_chase_and_limit_up_rows(monkeypatch):
    from server.api.routers import hot_data

    catalog = _client().get("/api/screener/catalog").json()
    presets = {item["key"]: item for item in catalog["presets"]}
    assert "divergence_support" in presets
    assert presets["divergence_support"]["defaults"]["exclude_limit_up"] is True

    captured: dict = {}

    def fake_screen_stocks(**kwargs):
        captured.update(kwargs)
        return {
            "date": "2026-11-30",
            "freshness": "exact",
            "data": [
                {
                    "stock_code": "300001",
                    "short_name": "稳健承接",
                    "change_pct": 3.5,
                    "turnover_ratio": 5.2,
                    "main_net_inflow": 25_000_000,
                    "limit_up_locked": False,
                },
                {
                    "stock_code": "300002",
                    "short_name": "过度追高",
                    "change_pct": 12.8,
                    "turnover_ratio": 8.0,
                    "main_net_inflow": 40_000_000,
                    "limit_up_locked": False,
                },
                {
                    "stock_code": "300003",
                    "short_name": "一字涨停",
                    "change_pct": 5.0,
                    "turnover_ratio": 4.0,
                    "main_net_inflow": 30_000_000,
                    "limit_up_locked": True,
                },
                {
                    "stock_code": "300004",
                    "short_name": "换手不足",
                    "change_pct": 2.0,
                    "turnover_ratio": 1.2,
                    "main_net_inflow": 18_000_000,
                    "limit_up_locked": False,
                },
            ],
        }

    monkeypatch.setattr(hot_data, "screen_stocks", fake_screen_stocks)
    monkeypatch.setattr(screener, "_enrich_selector_evidence", lambda rows, *_a, **_k: rows)
    monkeypatch.setattr(screener, "_attach_correlation_clusters", lambda rows, *_a, **_k: rows)
    monkeypatch.setattr(screener, "_listed_codes", lambda *_a, **_k: None)

    result = screener._run_preset(
        screener.ScreenerRunRequest(preset="divergence_support", top=20),
        "2026-11-30",
    )

    assert captured["mode"] == "flow"
    assert captured["min_main_flow"] == 10_000_000
    assert [row["stock_code"] for row in result["data"]] == ["300001"]

    validated = screener._validated_screener_task_payload(
        screener.ScreenerRunRequest(
            preset="divergence_support",
            filters={"exclude_limit_up": False, "max_change": 9.0},
        )
    )
    assert validated["filters"] == {"exclude_limit_up": False, "max_change": 9.0}


def test_intraday_battle_embeds_divergence_support_panel():
    root = Path(__file__).resolve().parents[1]
    script = (root / "server/static/js/app.js").read_text(encoding="utf-8")
    assert "/api/screener/history?preset=divergence_support&limit=10" in script
    assert "/api/screener/divergence-live?limit=8" in script
    assert "/api/screener/track-ledger?limit=20" in script
    assert "/api/screener/mirror-sim" in script
    assert "实盘镜像模拟挑战（对赌回本）" in script
    assert "triggerBattleDivergenceScreen" in script
    assert "trackBattleStock" in script
    assert "推荐跟踪账本（有头有尾）" in script
    assert "盘中机会（不追高）" in script
    assert "我的策略票池" in script


def test_divergence_live_endpoint_uses_auction_threshold_and_filters_chase(monkeypatch):
    monkeypatch.setattr(screener, "_engine_rows", lambda *_a, **_k: [])
    waiting = screener._divergence_live_snapshot(now=datetime(2026, 11, 30, 8, 30, 0))
    assert waiting["freshness"] == "waiting_live"
    assert waiting["data"] == []

    captured: dict = {}

    def fake_rows(sql, params=None, context=""):
        captured.update(params or {})
        return [
            {
                "stock_code": "300115",
                "short_name": "长盈精密",
                "price": 30.20,
                "change_pct": 3.35,
                "volume": 60000,
                "amount": 180_000_000,
                "snapshot_at": "2026-12-01 09:25:05",
            },
            {
                "stock_code": "688825",
                "short_name": "长鑫科技",
                "price": 37.0,
                "change_pct": 2.0,
                "volume": 50000,
                "amount": 185_000_000,
                "snapshot_at": "2026-12-01 09:25:05",
            },
            {
                "stock_code": "300308",
                "short_name": "中际旭创",
                "price": 513.0,
                "change_pct": 1.8,
                "volume": 10000,
                "amount": 513_000_000,
                "snapshot_at": "2026-12-01 09:25:05",
            },
            {
                "stock_code": "000002",
                "short_name": "ST测试",
                "price": 5.0,
                "change_pct": 2.0,
                "volume": 50000,
                "amount": 25_000_000,
                "snapshot_at": "2026-12-01 09:25:05",
            },
            {
                "stock_code": "300009",
                "short_name": "高开追高",
                "price": 20.0,
                "change_pct": 9.5,
                "volume": 80000,
                "amount": 160_000_000,
                "snapshot_at": "2026-12-01 09:25:05",
            },
        ]

    monkeypatch.setattr(screener, "_engine_rows", fake_rows)
    live = screener._divergence_live_snapshot(
        limit=5,
        now=datetime(2026, 12, 1, 9, 25, 10),
    )
    assert captured["min_amount"] == 5_000_000
    assert captured["max_price"] == 60.0
    assert live["freshness"] == "live"
    assert [row["stock_code"] for row in live["data"]] == ["300115"]
    item = live["data"][0]
    assert item["vwap"] == 30.0
    assert item["buy_zone_low"] == 29.85
    assert item["buy_zone_high"] == 30.3
    assert item["stop_loss_price"] == 28.5

    monkeypatch.setattr(
        screener,
        "_engine_rows",
        lambda sql, params=None, context="": (
            []
            if context == "screener_divergence_live_quotes"
            else (
                [{"sa": "2026-12-01 11:30:00"}]
                if context == "screener_divergence_latest_snapshot"
                else fake_rows(sql, params, context)
            )
        ),
    )
    lunch = screener._divergence_live_snapshot(
        limit=5,
        now=datetime(2026, 12, 1, 12, 15, 0),
    )
    assert lunch["freshness"] == "session_snapshot"
    assert [row["stock_code"] for row in lunch["data"]] == ["300115"]

    midnight = screener._divergence_live_snapshot(
        limit=5,
        now=datetime(2026, 12, 2, 0, 30, 0),
    )
    assert midnight["freshness"] == "latest_close_snapshot"
    assert midnight["data_date"] == "2026-12-01"
    assert [row["stock_code"] for row in midnight["data"]] == ["300115"]


def test_track_ledger_lifecycle_and_win_rate(monkeypatch):
    engine = create_engine("sqlite+pysqlite://", poolclass=StaticPool,
                           connect_args={"check_same_thread": False})
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_screener_candidate_pool (
                id INTEGER PRIMARY KEY AUTOINCREMENT, stock_code TEXT, stock_name TEXT,
                source TEXT, screen_name TEXT, score REAL, as_of_date TEXT, status TEXT,
                reason TEXT, payload_json TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP, updated_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """))

    def query(sql, params=None, context=""):
        with engine.connect() as conn:
            return [dict(row) for row in conn.execute(text(sql), params or {}).mappings()]

    monkeypatch.setattr(screener, "_ensure_tables", lambda: None)
    monkeypatch.setattr(screener, "get_engine", lambda: engine)
    monkeypatch.setattr(screener, "_engine_rows", query)
    monkeypatch.setattr(
        screener,
        "_latest_prices_for_codes",
        lambda codes: {
            "600601": {"price": 10.70, "change_pct": 8.6, "as_of": "2026-12-03 10:00:00", "source": "sm_stock_current"},
            "300115": {"price": 27.00, "change_pct": -3.9, "as_of": "2026-12-03 10:00:00", "source": "sm_stock_current"},
        },
    )

    with _client() as client:
        r1 = client.post("/api/screener/track-ledger", json={
            "stock_code": "600601", "stock_name": "方正科技",
            "entry_price": 9.85, "stop_loss_price": 9.45, "take_profit_price": 10.65,
            "as_of_date": "2026-12-02", "reason": "机构+沪股通合力封板",
        })
        assert r1.status_code == 200
        r2 = client.post("/api/screener/track-ledger", json={
            "stock_code": "300115", "stock_name": "长盈精密",
            "entry_price": 28.55, "stop_loss_price": 27.20, "take_profit_price": 31.00,
            "as_of_date": "2026-12-01", "reason": "机器人核心",
        })
        assert r2.status_code == 200

        ledger = client.get("/api/screener/track-ledger").json()
        assert ledger["status"] == "ok"
        assert ledger["summary"]["active_count"] == 2
        assert ledger["summary"]["win_count"] == 1
        assert ledger["summary"]["win_rate_pct"] == 50.0
        by_code = {row["stock_code"]: row for row in ledger["data"]}
        assert by_code["600601"]["track_state"] == "HIT_TARGET"
        assert by_code["300115"]["track_state"] == "HIT_STOP"

        closed = client.post("/api/screener/track-ledger/600601/close", json={"exit_reason": "到达止盈"}).json()
        assert closed["status"] == "ok"
        assert closed["exit_price"] == 10.70

        ledger2 = client.get("/api/screener/track-ledger").json()
        assert ledger2["summary"]["active_count"] == 1
        assert ledger2["summary"]["closed_count"] == 1
    engine.dispose()


def test_sector_movement_prefers_fresher_stock_current_over_stale_rt_snapshot(monkeypatch):
    from server.api.routers import hot_data

    monkeypatch.setattr(hot_data, "_cache_get", lambda *_a, **_k: None)
    monkeypatch.setattr(hot_data, "_cache_set", lambda *_a, **_k: None)

    def fake_read_sql(sql, params=None):
        text_sql = str(sql)
        if "FROM sm_stock_current WHERE price > 0" in text_sql:
            return [{"sa": "2026-12-02 15:00:00"}]
        if "FROM sm_rt_quote_snapshot" in text_sql:
            return [{"sa": "2026-09-18 11:34:26"}]
        if "FROM sm_market_overview_daily" in text_sql:
            return [{"td": "2026-12-02"}]
        if "FROM sm_stock_current" in text_sql:
            return [
                {"stock_code": "600601", "short_name": "方正科技", "now_pct": 10.06, "now_amt": 3_988_000_000},
                {"stock_code": "002436", "short_name": "兴森科技", "now_pct": 9.99, "now_amt": 2_500_000_000},
            ]
        if "FROM si_stock_plate_east" in text_sql:
            return [
                {"stock_code": "600601", "plate_name": "半导体"},
                {"stock_code": "002436", "plate_name": "半导体"},
            ]
        return []

    monkeypatch.setattr(hot_data, "_read_sql", fake_read_sql)
    res = hot_data.sector_movement(group_by="all")
    assert res["snapshot_time"] == "2026-12-02 15:00:00"
    assert res["industry_sectors"][0]["name"] == "半导体"


def test_mirror_sim_challenge_ledger_persists_and_marks_to_market(monkeypatch):
    engine = create_engine("sqlite+pysqlite://", poolclass=StaticPool,
                           connect_args={"check_same_thread": False})
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_screener_saved (
                id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE, definition_json TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP, updated_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """))

    def query(sql, params=None, context=""):
        with engine.connect() as conn:
            return [dict(row) for row in conn.execute(text(sql), params or {}).mappings()]

    monkeypatch.setattr(screener, "_ensure_tables", lambda: None)
    monkeypatch.setattr(screener, "get_engine", lambda: engine)
    monkeypatch.setattr(screener, "_engine_rows", query)
    monkeypatch.setattr(
        screener,
        "_latest_prices_for_codes",
        lambda codes: {
            "300115": {"price": 26.50, "as_of": "2026-12-04 14:00:00", "source": "sm_stock_current"},
            "300133": {"price": 8.10, "as_of": "2026-12-04 14:00:00", "source": "sm_stock_current"},
        },
    )

    with _client() as client:
        saved = client.post("/api/screener/mirror-sim", json={
            "started_at": "2026-12-04 13:35",
            "original_principal": 201079.70,
            "starting_nav": 175070.30,
            "cash": 61282.37,
            "positions": [
                {"stock_code": "300115", "stock_name": "长盈精密", "shares": 1500, "cost_price": 28.553},
                {"stock_code": "300133", "stock_name": "华策影视", "shares": 9400, "cost_price": 9.713},
            ],
            "trades": [
                {"time": "2026-12-04 13:35", "side": "SELL", "stock_code": "300115", "stock_name": "长盈精密", "shares": 2000, "price": 25.95, "fee": 38.93, "reason": "止损减仓"},
            ],
        }).json()
        assert saved["status"] == "ok"
        assert saved["paper_only"] is True
        assert saved["data"]["total_nav"] == round(61282.37 + 1500 * 26.5 + 9400 * 8.1, 2)
        assert saved["data"]["vs_start"] > 0
        user_saved = client.get("/api/screener/saved").json()
        assert user_saved["total"] == 0
    engine.dispose()


def test_battle_mirror_sim_prioritized_and_retained_across_refresh_timeouts():
    import re
    import shutil
    import subprocess
    from pathlib import Path

    js = (Path(__file__).resolve().parents[1] / "server" / "static" / "js" / "app.js").read_text(encoding="utf-8")
    m_all = re.search(r"function fetchBattle\(silent\).*?Promise\.all\(\[(.*?)\]\)", js, re.S)
    assert m_all, "fetchBattle Promise.all block not found"
    calls = [line.strip() for line in m_all.group(1).splitlines() if "fetch" in line]
    mirror_idx = next(i for i, c in enumerate(calls) if "/api/screener/mirror-sim" in c)
    monitor_idx = next(i for i, c in enumerate(calls) if "/api/monitor/data" in c)
    rec_idx = next(i for i, c in enumerate(calls) if "/recommended-stocks" in c)
    # Must dispatch in the first HTTP/1.1 6-connection wave ahead of slow endpoints.
    assert mirror_idx < 3
    assert mirror_idx < monitor_idx
    assert mirror_idx < rec_idx
    m_to = re.search(r"/api/screener/mirror-sim['\"],\s*(\d+)", calls[mirror_idx])
    assert m_to and int(m_to.group(1)) >= 10000
    assert "lastMirrorSim" in js and "battleFetchInFlight" in js

    node = shutil.which("node")
    if node:
        m_fn = re.search(r"(function renderMirrorSimPanel\(simResp\) \{.*?\n        \})", js, re.S)
        assert m_fn, "renderMirrorSimPanel function not found"
        harness = f"""
        function numberValue(v, f) {{ var n = Number(v); return isNaN(n) ? (f || 0) : n; }}
        function escHtml(s) {{ return String(s == null ? '' : s); }}
        function fmt(v, d) {{ return Number(v || 0).toFixed(d || 2); }}
        function pct(v) {{ return Number(v || 0).toFixed(2) + '%'; }}
        function shortText(v) {{ return String(v || ''); }}
        function stockInline(c, n) {{ return n || c; }}
        function actionPill(t) {{ return '[' + t + ']'; }}
        {m_fn.group(1)}
        const emptyHtml = renderMirrorSimPanel({{ status: 'empty', data: null }});
        const timeoutHtml = renderMirrorSimPanel({{}});
        const staleHtml = renderMirrorSimPanel({{
            status: 'ok', _stale: true,
            data: {{ started_at: '2026-12-04 13:35', original_principal: 201079.7, total_nav: 174726.37,
                     cash: 61282.37, market_value: 113444, vs_start: -343.93, vs_start_pct: -0.2,
                     vs_principal: -26353.33, vs_principal_pct: -13.11, breakeven_gap: 26353.33,
                     positions: [{{ stock_code: '300133', stock_name: '华策影视', shares: 9400, cost_price: 9.713, current_price: 7.91, market_value: 74354, pnl_amount: -16948.2, pnl_pct: -18.56 }}],
                     trades: [] }}
        }});
        if (emptyHtml !== '') process.exit(11);
        if (!timeoutHtml.includes('retryBattleMirrorSim')) process.exit(12);
        if (!staleHtml.includes('华策影视') || !staleHtml.includes('沿用上次快照')) process.exit(13);
        console.log('OK');
        """
        res = subprocess.run([node, "-e", harness], capture_output=True, text=True, check=False)
        assert res.returncode == 0, f"node harness failed ({res.returncode}): {res.stderr}"


def test_battle_compact_layout_places_overview_left1_and_pool_right1():
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    js = (root / "server" / "static" / "js" / "app.js").read_text(encoding="utf-8")
    css = (root / "server" / "static" / "css" / "style.css").read_text(encoding="utf-8")

    i_top = js.index('<section class="battle-topbar">')
    i_sim = js.index("renderMirrorSimPanel(mirrorSim)")
    i_pool = js.index("battle-pool-card")
    i_scroll = js.index("battle-pool-scroll")
    i_track = js.index("推荐跟踪账本（有头有尾）")
    i_risk = js.index("<span>持仓风险</span>")
    i_sector = js.index("<span>主线进攻方向</span>")
    i_inflow = js.index("资金流入板块")
    assert i_top < i_sim < i_pool < i_scroll < i_track < i_risk < i_sector < i_inflow
    assert ".battle-topbar" in css and ".battle-metric-strip" in css
    assert ".battle-pool-scroll" in css and "overflow-y: auto" in css
    assert "border-top: 3px solid" in css and "今日均价" in js and "旧批次观察" in js
