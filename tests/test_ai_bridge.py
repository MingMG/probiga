# -*- coding: utf-8 -*-
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from sqlalchemy import create_engine

from server.ai_bridge.schema import (
    privileged_migrate_ai_bridge_schema,
    reset_ai_bridge_schema_cache,
)
from server.api.admin_auth import is_admin_protected_path
from server.api.routers import ai_bridge as ai_bridge_router
from server.common.config import get_settings

ROOT = Path(__file__).resolve().parents[1]


def _client(monkeypatch, tmp_path) -> tuple[TestClient, object]:
    engine = create_engine(
        f"sqlite:///{tmp_path / 'ai-bridge.db'}",
        connect_args={"check_same_thread": False},
    )
    reset_ai_bridge_schema_cache(engine)
    privileged_migrate_ai_bridge_schema(engine)
    monkeypatch.setenv("PROBIGA_AI_BRIDGE_TOKEN", "bridge-secret")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    get_settings.cache_clear()
    monkeypatch.setattr(ai_bridge_router, "get_engine", lambda: engine)

    app = FastAPI()
    app.include_router(ai_bridge_router.router, prefix="/api")

    @app.middleware("http")
    async def fake_identity(request: Request, call_next):
        request.state.auth_user = SimpleNamespace(id=int(request.headers.get("X-Test-User", "1")))
        return await call_next(request)

    return TestClient(app), engine


def test_question_round_trip_preserves_answer_and_actual_source(monkeypatch, tmp_path):
    client, engine = _client(monkeypatch, tmp_path)
    worker_headers = {"X-ProBigA-AI-Bridge-Token": "bridge-secret"}
    try:
        question = "  请分析 600519 的主要风险。\n不要省略条件。  "
        submitted = client.post(
            "/api/ai-bridge/questions",
            json={"channel": "stock", "question": question},
        )
        assert submitted.status_code == 202
        request_id = submitted.json()["job"]["request_id"]
        assert submitted.json()["job"]["question"] == question
        assert submitted.json()["job"]["source"] is None

        assert client.post(
            "/api/ai-bridge/worker/claim",
            json={"worker_id": "test-worker"},
        ).status_code == 401
        claimed = client.post(
            "/api/ai-bridge/worker/claim",
            headers=worker_headers,
            json={"worker_id": "test-worker"},
        )
        assert claimed.status_code == 200
        assert claimed.json()["job"]["question"] == question

        progress = client.post(
            f"/api/ai-bridge/worker/{request_id}/progress",
            headers=worker_headers,
            json={"worker_id": "test-worker", "provider_attempt": "codex_gpt"},
        )
        assert progress.status_code == 200

        answer = "第一行。\n\n```text\n原样内容\n```"
        completed = client.post(
            f"/api/ai-bridge/worker/{request_id}/complete",
            headers=worker_headers,
            json={
                "worker_id": "test-worker",
                "status": "completed",
                "answer": answer,
                "source": "codex_gpt",
                "source_label": "GPT（Codex）",
            },
        )
        assert completed.status_code == 200

        fetched = client.get(f"/api/ai-bridge/questions/{request_id}").json()["job"]
        assert fetched["answer"] == answer
        assert fetched["source"] == "codex_gpt"
        assert fetched["source_label"] == "GPT（Codex）"
        assert fetched["status"] == "completed"
    finally:
        client.close()
        engine.dispose()
        get_settings.cache_clear()


def test_questions_are_isolated_by_logged_in_user(monkeypatch, tmp_path):
    client, engine = _client(monkeypatch, tmp_path)
    try:
        submitted = client.post(
            "/api/ai-bridge/questions",
            headers={"X-Test-User": "7"},
            json={"channel": "general", "question": "用户七的问题"},
        )
        request_id = submitted.json()["job"]["request_id"]
        assert client.get(
            f"/api/ai-bridge/questions/{request_id}",
            headers={"X-Test-User": "7"},
        ).status_code == 200
        assert client.get(
            f"/api/ai-bridge/questions/{request_id}",
            headers={"X-Test-User": "8"},
        ).status_code == 404
        assert client.get(
            "/api/ai-bridge/questions?channel=general",
            headers={"X-Test-User": "8"},
        ).json()["jobs"] == []
    finally:
        client.close()
        engine.dispose()
        get_settings.cache_clear()


def test_worker_endpoints_have_separate_public_gate():
    assert is_admin_protected_path("/api/ai-bridge/worker/claim", "POST") is False
    assert is_admin_protected_path("/api/ai-bridge/questions", "POST") is True
    assert is_admin_protected_path("/ai-stock", "GET") is True
    assert is_admin_protected_path("/ai-general", "GET") is True


def test_frontend_displays_source_and_never_injects_answer_html():
    script = (ROOT / "server" / "static" / "js" / "ai-chat.js").read_text(encoding="utf-8")
    assert "Antigravity" in script
    assert "GPT（Codex）" in script
    assert "DeepSeek 网页" in script
    assert "Gemini API" in script
    assert "answer.textContent" in script
    assert "answer.innerHTML" not in script


def test_stock_claim_attaches_live_stock_context_and_supports_antigravity_source(monkeypatch, tmp_path):
    from sqlalchemy import text
    import json

    client, engine = _client(monkeypatch, tmp_path)
    worker_headers = {"X-ProBigA-AI-Bridge-Token": "bridge-secret"}
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE si_all_code (stock_code TEXT, short_name TEXT)"))
            conn.execute(text("INSERT INTO si_all_code VALUES ('300133', '华策影视')"))
            conn.execute(text(
                "CREATE TABLE sm_stock_current (stock_code TEXT, short_name TEXT, price REAL, "
                "`change` REAL, change_pct REAL, volume REAL, amount REAL, snapshot_at TEXT, data_source TEXT)"
            ))
            conn.execute(text(
                "INSERT INTO sm_stock_current VALUES "
                "('300133', '华策影视', 7.80, -0.48, -5.80, 993033, 807184800, '2026-12-04 15:00:00', 'gj_big_qmt_inner')"
            ))
            conn.execute(text(
                "CREATE TABLE sm_stock_kline (stock_code TEXT, trade_date TEXT, k_type INT, adjust_type INT, "
                "open REAL, high REAL, low REAL, close REAL, change_pct REAL, volume REAL, amount REAL)"
            ))
            conn.execute(text(
                "INSERT INTO sm_stock_kline VALUES "
                "('300133', '2026-12-04', 1, 0, 8.20, 8.31, 7.75, 7.80, -5.80, 99303300, 807184800)"
            ))
            conn.execute(text(
                "CREATE TABLE st_screener_saved (name TEXT, definition_json TEXT)"
            ))
            conn.execute(
                text("INSERT INTO st_screener_saved VALUES ('__mirror_sim_challenge__', :payload)"),
                {"payload": json.dumps({
                    "cash": 61282.37,
                    "positions": [{"stock_code": "300133", "stock_name": "华策影视", "shares": 9400, "cost_price": 9.713, "rule": "守 7.75，反抽 8.50 减压"}],
                }, ensure_ascii=False)},
            )

        submitted = client.post(
            "/api/ai-bridge/questions",
            json={"channel": "stock", "question": "华策影视明天高开还是低开怎么应对？"},
        )
        assert submitted.status_code == 202
        request_id = submitted.json()["job"]["request_id"]

        claimed = client.post(
            "/api/ai-bridge/worker/claim",
            headers=worker_headers,
            json={"worker_id": "agy-worker-1"},
        )
        assert claimed.status_code == 200
        job = claimed.json()["job"]
        ctx = job["stock_context"]
        assert ctx["stock_code"] == "300133"
        assert ctx["stock_name"] == "华策影视"
        assert ctx["quote"]["price"] == 7.8
        assert ctx["quote"]["vwap"] == 8.128
        assert len(ctx["daily_kline"]) == 1
        assert ctx["mirror_sim"]["shares"] == 9400
        assert ctx["mirror_sim"]["cost_price"] == 9.713
        assert "capital_flow" in ctx["missing_sections"]

        assert client.post(
            f"/api/ai-bridge/worker/{request_id}/progress",
            headers=worker_headers,
            json={"worker_id": "agy-worker-1", "provider_attempt": "antigravity_agy"},
        ).status_code == 200

        assert client.post(
            f"/api/ai-bridge/worker/{request_id}/complete",
            headers=worker_headers,
            json={
                "worker_id": "agy-worker-1",
                "status": "completed",
                "answer": "一、盘面事实：现价7.80，黄线8.128。",
                "source": "antigravity_agy",
                "source_label": "Antigravity",
            },
        ).status_code == 200

        fetched = client.get(f"/api/ai-bridge/questions/{request_id}").json()["job"]
        assert fetched["source"] == "antigravity_agy"
        assert fetched["source_label"] == "Antigravity"
        assert fetched["status"] == "completed"
    finally:
        client.close()
        engine.dispose()
        get_settings.cache_clear()


def test_gemini_api_provider_round_trip_and_unconfigured_503(monkeypatch, tmp_path):
    client, engine = _client(monkeypatch, tmp_path)
    try:
        monkeypatch.setenv("GEMINI_API_KEY", "")
        get_settings.cache_clear()
        unconfigured = client.post(
            "/api/ai-bridge/questions",
            json={"channel": "stock", "question": "分析 600519", "provider": "gemini_api"},
        )
        assert unconfigured.status_code == 503

        monkeypatch.setenv("GEMINI_API_KEY", "fake-key")
        get_settings.cache_clear()
        monkeypatch.setattr(
            "server.ai_bridge.service.generate_text",
            lambda prompt, **kwargs: {
                "text": "Gemini 实事求是回答",
                "interaction_id": "int_1",
                "model": "gemini-4-hydrogen",
            },
        )
        resp = client.post(
            "/api/ai-bridge/questions",
            json={"channel": "stock", "question": "分析 600519", "provider": "gemini_api"},
        )
        assert resp.status_code == 202
        job = resp.json()["job"]
        assert job["status"] == "completed"
        assert job["source"] == "gemini_api"
        assert job["source_label"] == "Gemini API (gemini-4-hydrogen)"
        assert job["answer"] == "Gemini 实事求是回答"
    finally:
        client.close()
        engine.dispose()
        get_settings.cache_clear()


def test_general_claim_attaches_portfolio_etf_indices_review_and_t0_context(monkeypatch, tmp_path):
    from sqlalchemy import text
    import json

    client, engine = _client(monkeypatch, tmp_path)
    worker_headers = {"X-ProBigA-AI-Bridge-Token": "bridge-secret"}
    try:
        with engine.begin() as conn:
            conn.execute(text(
                "CREATE TABLE sm_market_overview_daily "
                "(trade_date TEXT, up_cnt INT, down_cnt INT, sideline_cnt INT, total INT, total_amount REAL)"
            ))
            conn.execute(text(
                "INSERT INTO sm_market_overview_daily VALUES ('2026-12-04', 460, 5096, 22, 5578, 2040089054559.0)"
            ))
            conn.execute(text(
                "CREATE TABLE sm_index_kline (index_code TEXT, trade_date TEXT, k_type INT, close REAL, change_pct REAL, amount REAL)"
            ))
            conn.execute(text(
                "INSERT INTO sm_index_kline VALUES "
                "('000001', '2026-12-04', 1, 3618.69, -1.24, 800000000000), "
                "('399006', '2026-12-04', 1, 2354.09, -4.48, 450000000000)"
            ))
            conn.execute(text(
                "CREATE TABLE st_quant_review_digest "
                "(review_date TEXT, adjust_type INT, publish_status TEXT, compact_review TEXT, market_structure_json TEXT, industry_rotation_json TEXT)"
            ))
            conn.execute(text(
                "INSERT INTO st_quant_review_digest VALUES "
                "('2026-12-04', 0, 'ready', '市场全天跌多涨少，两市成交2.04万亿，银行领涨。', '{\"return_median_pct\": -4.33}', '{\"rotation_state\": \"轮动\"}')"
            ))
            conn.execute(text(
                "CREATE TABLE st_user_portfolio "
                "(id INT, stock_code TEXT, short_name TEXT, cost_price REAL, shares INT, sort_order INT, position_date TEXT, position_source TEXT, notes TEXT, last_operation TEXT)"
            ))
            conn.execute(text(
                "INSERT INTO st_user_portfolio VALUES "
                "(1, '300133', '华策影视', 9.935, 8300, 1, '2026-12-01', 'sync', '守7.75', ''), "
                "(2, '159915', '创业板ETF', 2.523, 3900, 2, '2026-12-01', 'sync', '', '')"
            ))
            conn.execute(text(
                "CREATE TABLE sm_stock_kline "
                "(stock_code TEXT, short_name TEXT, trade_date TEXT, k_type INT, adjust_type INT, open REAL, high REAL, low REAL, close REAL, pre_close REAL, change_pct REAL, volume REAL, amount REAL)"
            ))
            conn.execute(text(
                "INSERT INTO sm_stock_kline VALUES "
                "('300133', '华策影视', '2026-12-04', 1, 0, 8.28, 8.50, 7.80, 7.80, 8.28, -5.80, 99303300, 807184800)"
            ))
            conn.execute(text(
                "CREATE TABLE sm_etf_kline "
                "(etf_code TEXT, short_name TEXT, trade_date TEXT, k_type INT, adjust_type INT, open REAL, high REAL, low REAL, close REAL, pre_close REAL, change_pct REAL, volume REAL, amount REAL)"
            ))
            conn.execute(text(
                "INSERT INTO sm_etf_kline VALUES "
                "('159915', '创业板ETF', '2026-12-04', 1, 0, 2.495, 2.519, 2.370, 2.370, 2.479, -4.40, 100000000, 243630000)"
            ))
            conn.execute(text(
                "CREATE TABLE sm_stock_minute "
                "(stock_code TEXT, trade_time TEXT, price REAL, avg_price REAL, volume REAL, amount REAL)"
            ))
            conn.execute(text(
                "INSERT INTO sm_stock_minute VALUES "
                "('300133', '2026-12-04 09:31:00', 8.50, 8.38, 1000000, 8450000), "
                "('300133', '2026-12-04 15:00:00', 7.80, 8.129, 99303300, 807184800)"
            ))
            conn.execute(text("CREATE TABLE st_screener_saved (name TEXT, definition_json TEXT)"))
            conn.execute(
                text("INSERT INTO st_screener_saved VALUES ('__mirror_sim_challenge__', :payload)"),
                {"payload": json.dumps({
                    "cash": 61282.37,
                    "positions": [{"stock_code": "300133", "stock_name": "华策影视", "shares": 9400, "cost_price": 9.713, "rule": "守7.75"}],
                }, ensure_ascii=False)},
            )

        submitted = client.post(
            "/api/ai-bridge/questions",
            json={"channel": "general", "question": "明天要怎么看？包括我的持仓要怎么处理"},
        )
        assert submitted.status_code == 202

        claimed = client.post(
            "/api/ai-bridge/worker/claim",
            headers=worker_headers,
            json={"worker_id": "agy-worker-general"},
        )
        assert claimed.status_code == 200
        job = claimed.json()["job"]
        ctx = job["stock_context"]
        assert ctx is not None
        assert ctx["channel"] == "general"
        assert ctx["stock_code"] is None
        assert len(ctx["indices"]) == 2
        assert ctx["daily_review"]["review_date"] == "2026-12-04"
        assert "银行领涨" in ctx["daily_review"]["summary"]
        holdings = {h["stock_code"]: h for h in ctx["portfolio_holdings"]}
        assert set(holdings) == {"300133", "159915"}
        assert holdings["300133"]["t0_alert"]["triggered"] is True
        assert holdings["159915"]["price"] == 2.37
        assert holdings["159915"]["t0_alert"]["triggered"] is True
        assert ctx["mirror_sim_account"]["cash"] == 61282.37
        assert ctx["mirror_sim_account"]["positions"][0]["stock_code"] == "300133"

        # Specific ETF question on stock channel also resolves via sm_etf_kline cleanly.
        etf_sub = client.post(
            "/api/ai-bridge/questions",
            json={"channel": "stock", "question": "159915 创业板ETF 明天怎么看"},
        )
        assert etf_sub.status_code == 202
        etf_job = client.post(
            "/api/ai-bridge/worker/claim",
            headers=worker_headers,
            json={"worker_id": "agy-worker-stock"},
        ).json()["job"]
        etf_ctx = etf_job["stock_context"]
        assert etf_ctx["stock_code"] == "159915"
        assert etf_ctx["quote"]["data_source"] == "sm_etf_kline"
        assert len(etf_ctx["daily_kline"]) == 1
    finally:
        client.close()
        engine.dispose()
        get_settings.cache_clear()


def test_decisions_score_signal_endpoint(monkeypatch, tmp_path):
    client, engine = _client(monkeypatch, tmp_path)
    try:
        assert is_admin_protected_path("/api/ai-bridge/decisions/score-signal", "POST") is True
        monkeypatch.setattr(
            ai_bridge_router,
            "score_announcement_signal",
            lambda text, **kwargs: {
                "model": "gemini-decision-1",
                "answers": {
                    "is_material": {"type": "noul", "noul": 0.88, "confidence": 0.88},
                    "sentiment": {
                        "type": "choice",
                        "choice": "positive",
                        "confidence": 0.82,
                        "probabilities": {"positive": 0.82, "neutral": 0.14, "negative": 0.04},
                    },
                },
            },
        )
        resp = client.post(
            "/api/ai-bridge/decisions/score-signal",
            json={"evidence_text": "公司拟回购 5 亿元股份用于注销。", "stock_label": "600519"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "ok"
        assert body["decision"]["model"] == "gemini-decision-1"
        assert body["decision"]["answers"]["sentiment"]["choice"] == "positive"
    finally:
        client.close()
        engine.dispose()
        get_settings.cache_clear()


def test_gemini_usage_endpoint_and_ui_widget(monkeypatch, tmp_path):
    client, engine = _client(monkeypatch, tmp_path)
    try:
        assert is_admin_protected_path("/api/ai-bridge/gemini/usage", "GET") is True
        monkeypatch.setenv("GEMINI_USAGE_FILE", str(tmp_path / "gemini_usage.json"))
        get_settings.cache_clear()
        resp = client.get("/api/ai-bridge/gemini/usage")
        assert resp.status_code == 200
        usage = resp.json()["usage"]
        assert "daily" in usage and "window_5h" in usage and "models" in usage
        script = (ROOT / "server" / "static" / "js" / "ai-chat.js").read_text(encoding="utf-8")
        assert "查看用量" in script
        assert "/gemini/usage" in script
    finally:
        client.close()
        engine.dispose()
        get_settings.cache_clear()


def test_auto_provider_uses_gemini_api_with_stock_context_when_configured(monkeypatch, tmp_path):
    from sqlalchemy import text

    client, engine = _client(monkeypatch, tmp_path)
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE si_all_code (stock_code TEXT, short_name TEXT)"))
            conn.execute(
                text(
                    "CREATE TABLE sm_stock_current ("
                    "stock_code TEXT, short_name TEXT, price REAL, change REAL, change_pct REAL, "
                    "amount REAL, volume REAL, snapshot_at TEXT, data_source TEXT)"
                )
            )
            conn.execute(text("INSERT INTO si_all_code VALUES ('300133', '华策影视')"))
            conn.execute(
                text(
                    "INSERT INTO sm_stock_current VALUES "
                    "('300133', '华策影视', 8.56, 0.26, 3.12, 420000000, 490000, '2026-12-14 11:20:00', 'qmt')"
                )
            )

        monkeypatch.setenv("GEMINI_API_KEY", "fake-key")
        get_settings.cache_clear()
        captured: dict[str, str] = {}

        def _fake_generate(prompt: str, **kwargs):
            captured["prompt"] = prompt
            return {
                "text": "华策影视短线情景应对已生成",
                "interaction_id": "int_auto_1",
                "model": "gemini-4-hydrogen",
            }

        monkeypatch.setattr("server.ai_bridge.service.generate_text", _fake_generate)

        # Default submit without explicit provider (same as ai-chat.js) must route directly to Gemini API.
        resp = client.post(
            "/api/ai-bridge/questions",
            json={"channel": "stock", "question": "300133 华策影视明天怎么看？"},
        )
        assert resp.status_code == 202
        job = resp.json()["job"]
        assert job["status"] == "completed"
        assert job["source"] == "gemini_api"
        assert job["source_label"] == "Gemini API (gemini-4-hydrogen)"
        assert job["answer"] == "华策影视短线情景应对已生成"
        assert "华策影视" in captured["prompt"]
        assert "8.56" in captured["prompt"]
        assert "300133 华策影视明天怎么看？" in captured["prompt"]
    finally:
        client.close()
        engine.dispose()
        get_settings.cache_clear()


def test_load_latest_quotes_map_batches_recent_klines_without_n_plus_1(tmp_path):
    from datetime import date, timedelta
    from sqlalchemy import create_engine, event, text
    from server.ai_bridge.stock_context import _load_latest_quotes_map

    eng = create_engine(f"sqlite:///{tmp_path / 'batch_kline.db'}")
    today = date.today()
    prev = today - timedelta(days=1)
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE sm_stock_current (stock_code TEXT, short_name TEXT, price REAL, `change` REAL, change_pct REAL, volume REAL, amount REAL, snapshot_at TEXT, data_source TEXT)"))
        conn.execute(text("CREATE TABLE sm_stock_kline (stock_code TEXT, short_name TEXT, trade_date TEXT, k_type INTEGER, adjust_type INTEGER, open REAL, high REAL, low REAL, close REAL, pre_close REAL, change_pct REAL, volume REAL, amount REAL)"))
        conn.execute(text("CREATE TABLE sm_etf_kline (etf_code TEXT, short_name TEXT, trade_date TEXT, k_type INTEGER, adjust_type INTEGER, open REAL, high REAL, low REAL, close REAL, pre_close REAL, change_pct REAL, volume REAL, amount REAL)"))
        conn.execute(text("CREATE TABLE si_all_code (stock_code TEXT, short_name TEXT)"))
        for code in ("300115", "000001", "600519", "002594"):
            conn.execute(text("INSERT INTO sm_stock_kline VALUES (:c, :n, :d, 1, 0, 10, 11, 9, 10.5, NULL, 5.0, 1000, 10500)"), {"c": code, "n": f"S{code}", "d": today.isoformat()})
            conn.execute(text("INSERT INTO sm_stock_kline VALUES (:c, :n, :d, 1, 0, 9.5, 10.2, 9.4, 10.0, NULL, 1.0, 900, 9000)"), {"c": code, "n": f"S{code}", "d": prev.isoformat()})
        conn.execute(text("INSERT INTO sm_etf_kline VALUES ('159915', '创业板ETF', :d, 1, 0, 2.3, 2.4, 2.2, 2.35, 2.3, 2.17, 5000, 11750)"), {"d": today.isoformat()})

    kline_queries: list[str] = []

    def _capture(conn, cursor, statement, parameters, context, executemany):
        if "sm_stock_kline" in statement or "sm_etf_kline" in statement:
            kline_queries.append(statement)

    event.listen(eng, "before_cursor_execute", _capture)
    try:
        with eng.connect() as conn:
            quotes = _load_latest_quotes_map(conn, ["300115", "000001", "600519", "002594", "159915"])
    finally:
        event.remove(eng, "before_cursor_execute", _capture)
        eng.dispose()

    assert set(quotes) == {"300115", "000001", "600519", "002594", "159915"}
    assert quotes["300115"]["pre_close"] == 10.0
    assert quotes["159915"]["data_source"] == "sm_etf_kline"
    assert len(kline_queries) == 2  # 1 batched stock query + 1 batched ETF query (no N+1)


def test_gemini_deep_research_endpoints(monkeypatch, tmp_path):
    client, engine = _client(monkeypatch, tmp_path)
    try:
        assert is_admin_protected_path("/api/ai-bridge/deep-research", "POST") is True
        monkeypatch.setattr(
            "server.api.routers.ai_bridge.start_deep_research",
            lambda topic, agent=None: {
                "interaction_id": "int_dr_test",
                "agent": agent or "deep-research-preview-04-2026",
                "topic": topic,
                "status": "in_progress",
            },
        )
        monkeypatch.setattr(
            "server.api.routers.ai_bridge.list_deep_research_jobs",
            lambda limit=15: [{"interaction_id": "int_dr_test", "topic": "光模块产业链", "status": "in_progress"}],
        )
        monkeypatch.setattr(
            "server.api.routers.ai_bridge.get_deep_research_status",
            lambda iid: {
                "interaction_id": iid,
                "status": "completed",
                "report": "光模块 1.6T 景气度延续。",
                "citations": [{"title": "研报", "url": "https://example.com/opt"}],
            },
        )

        r_start = client.post("/api/ai-bridge/deep-research", json={"topic": "光模块产业链研究"})
        assert r_start.status_code == 202
        assert r_start.json()["job"]["interaction_id"] == "int_dr_test"

        r_list = client.get("/api/ai-bridge/deep-research")
        assert r_list.status_code == 200
        assert len(r_list.json()["jobs"]) == 1

        r_poll = client.get("/api/ai-bridge/deep-research/int_dr_test")
        assert r_poll.status_code == 200
        assert r_poll.json()["job"]["status"] == "completed"
        assert "1.6T" in r_poll.json()["job"]["report"]
    finally:
        client.close()
        engine.dispose()
        get_settings.cache_clear()


def test_gemini_stream_batch_decision_and_live_token_endpoints(monkeypatch, tmp_path):
    client, engine = _client(monkeypatch, tmp_path)
    try:
        assert is_admin_protected_path("/api/ai-bridge/gemini/stream", "POST") is True
        assert is_admin_protected_path("/api/ai-bridge/decisions/batch-score", "POST") is True
        assert is_admin_protected_path("/api/ai-bridge/live/token", "POST") is True

        monkeypatch.setattr("server.api.routers.ai_bridge.is_gemini_configured", lambda: True)
        monkeypatch.setattr(
            "server.api.routers.ai_bridge.stream_text_with_tools",
            lambda *args, **kwargs: iter(
                [
                    {"type": "tool_call", "name": "get_upcoming_calendar", "arguments": {}},
                    {"type": "delta", "text": "流式回答完成"},
                    {"type": "done", "interaction_id": "int_s1", "model": "gemini-4-hydrogen", "text": "流式回答完成"},
                ]
            ),
        )
        r_stream = client.post("/api/ai-bridge/gemini/stream", json={"question": "看看催化日历"})
        assert r_stream.status_code == 200
        assert "流式回答完成" in r_stream.text
        assert "int_s1" in r_stream.text

        monkeypatch.setattr(
            "server.api.routers.ai_bridge.batch_score_signals",
            lambda items, model=None: {
                "model": "gemini-decision-1",
                "count": len(items),
                "results": [{"id": items[0]["id"], "label": items[0]["label"], "impact_level": 3, "sentiment": "positive", "is_material_prob": 0.9}],
            },
        )
        r_batch = client.post(
            "/api/ai-bridge/decisions/batch-score",
            json={"items": [{"id": "300308", "label": "中际旭创", "text": "签署20亿元光模块大单"}]},
        )
        assert r_batch.status_code == 200
        assert r_batch.json()["batch"]["results"][0]["impact_level"] == 3

        monkeypatch.setattr(
            "server.api.routers.ai_bridge.create_live_ephemeral_token",
            lambda model=None, expire_minutes=30: {
                "model": "gemini-4-live",
                "token": "auth_tokens/demo",
                "ws_url": "wss://generativelanguage.googleapis.com/ws/demo?access_token=auth_tokens/demo",
                "expires_at": "2026-12-13T14:00:00Z",
            },
        )
        r_live = client.post("/api/ai-bridge/live/token", json={"expire_minutes": 15})
        assert r_live.status_code == 200
        assert r_live.json()["live"]["model"] == "gemini-4-live"
    finally:
        client.close()
        engine.dispose()
        get_settings.cache_clear()


def test_direct_reservation_fences_queue_and_times_out(monkeypatch, tmp_path):
    from datetime import timedelta
    from server.ai_bridge import service as svc
    _, engine = _client(monkeypatch, tmp_path)
    now = svc.utcnow()
    monkeypatch.setattr(svc, "utcnow", lambda: now)
    kwargs = dict(owner_user_id=1, channel="general", question="sample")
    direct = svc.create_job(engine, **kwargs, direct=True)
    ordinary = svc.create_job(engine, **kwargs)
    assert svc.claim_job(engine, worker_id="local", lease_seconds=300)["request_id"] == ordinary["request_id"]
    assert svc.claim_job(engine, worker_id="local", lease_seconds=300) is None
    now += timedelta(seconds=121)
    assert svc.claim_job(engine, worker_id="local", lease_seconds=300) is None
    assert not svc.complete_job(engine, request_uid=direct["request_id"], worker_id="gemini-api-direct",
                                status="completed", answer="late", source="gemini_api",
                                source_label="test", error_message=None)
    assert svc.get_job(engine, owner_user_id=1, request_uid=direct["request_id"])["status"] == "failed"


def test_direct_owner_and_auto_actual_source(monkeypatch, tmp_path):
    from server.ai_bridge import service as svc
    client, engine = _client(monkeypatch, tmp_path)
    monkeypatch.setattr(ai_bridge_router, "is_gemini_configured", lambda: True)
    def generate(prompt, **kw):
        assert svc.claim_job(engine, worker_id="worker", lease_seconds=180) is None
        if kw["_allow_local_agy"]:
            return {"text": "local", "source": "antigravity_agy", "model": "local-model"}
        assert kw["model"] == "chosen"
        return {"text": "direct", "source": "gemini_api", "model": "returned-model"}
    monkeypatch.setattr(svc, "generate_text", generate)
    monkeypatch.setattr(svc, "build_stock_expectation_context", lambda *a, **kw: {})
    data = {"channel": "general", "question": "sample"}
    job = client.post("/api/ai-bridge/questions", json=data).json()["job"]
    assert job["source"] == "antigravity_agy" and "local-model" in job["source_label"]
    job = client.post("/api/ai-bridge/questions", json={**data, "provider":"gemini_api", "model":"chosen"}).json()["job"]
    assert job["source"] == "gemini_api" and "returned-model" in job["source_label"]
