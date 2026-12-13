from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from biz.research_radar.radar import _matched_theme_ids, _trigger_types
from server.api import strategy_performance
from server.api.routers import hot_data, market_home
from tools import data_quality_check


def test_weekly_strategy_anchor_keeps_closed_weekend_on_current_week(monkeypatch):
    # Calendar available: closed Friday after 15:00 & Sat/Sun stay in current week.
    monkeypatch.setattr(
        hot_data,
        "_read_sql",
        lambda *_a, **_k: [
            {"trade_date": date(2026, 11, 30) + timedelta(days=i), "trade_status": 1}
            for i in range(5)
        ],
    )
    assert hot_data._resolve_weekly_strategy_anchor(date(2026, 12, 6), datetime(2026, 12, 6, 14, 0)) == date(2026, 12, 6)
    assert hot_data._resolve_weekly_strategy_anchor(date(2026, 12, 5), datetime(2026, 12, 5, 10, 0)) == date(2026, 12, 5)
    assert hot_data._resolve_weekly_strategy_anchor(date(2026, 12, 4), datetime(2026, 12, 4, 15, 5)) == date(2026, 12, 4)
    assert hot_data._resolve_weekly_strategy_anchor(date(2026, 12, 4), datetime(2026, 12, 4, 14, 30)) == date(2026, 11, 29)
    # Calendar fallback: weekends still stay in current week; weekdays step back to previous closed week.
    monkeypatch.setattr(hot_data, "_read_sql", lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("offline")))
    assert hot_data._resolve_weekly_strategy_anchor(date(2026, 12, 6), datetime(2026, 12, 6, 14, 0)) == date(2026, 12, 6)
    assert hot_data._resolve_weekly_strategy_anchor(date(2026, 11, 30), datetime(2026, 11, 30, 10, 0)) == date(2026, 11, 29)


def test_daily_review_pro_and_print_prefer_newer_ready_quant_digest(monkeypatch):
    digest = {
        "review_date": "2026-12-04",
        "publish_status": "ready",
        "compact_review": "大势分析\n成交额 2.04 万亿元",
        "market_structure_json": json.dumps(
            {
                "status": "STRONG_DIVERGENCE",
                "return_median_pct": -4.33,
                "up_coverage": 0.082,
                "decision_facts": {
                    "breadth": {"up_count": 460, "down_count": 5096, "flat_count": 22},
                    "turnover": {"total_amount": 2_040_000_000_000.0},
                },
            }
        ),
        "industry_rotation_json": json.dumps({"rotation_state": "轮动"}),
        "generated_at": "2026-12-06 14:43:00",
    }

    monkeypatch.setattr(hot_data, "_read_sql", lambda *_a, **_k: [])
    monkeypatch.setattr(hot_data, "_quant_review_lookup", lambda _d, _adj=0: (digest, False))
    monkeypatch.setattr(hot_data, "_fallback_date", lambda *_a, **_k: "2026-08-05")

    dr = hot_data.daily_review("2026-12-04")
    assert dr["date"] == "2026-12-04"
    assert dr["source"] == "st_quant_review_digest"
    assert dr["data"][0]["up_count"] == 460

    pro = hot_data.pro_daily_review("2026-12-04")
    assert pro["date"] == "2026-12-04"
    assert pro["source"] == "st_quant_review_digest"
    assert pro["data"][0]["up_count"] == 460

    app = FastAPI()
    app.include_router(hot_data.router, prefix="/api")
    client = TestClient(app)
    resp = client.get("/api/hot-data/daily-review/print?review_date=2026-12-04")
    assert resp.status_code == 200
    assert "成交额 2.04 万亿元" in resp.text
    assert client.get("/api/hot-data/daily-review/print?review_date=bad-date").status_code == 400


def test_analysis_result_sanitizes_nan_and_orders_latest_date(monkeypatch):
    seen_sql: list[str] = []

    def fake_read_sql(sql, params=None):
        seen_sql.append(sql)
        if "ORDER BY analysis_date DESC LIMIT 1" in sql:
            return [{"d": "2026-12-04"}]
        if "COUNT(*) AS total" in sql:
            return [{"total": 1}]
        return [
            {
                "stock_code": "300115",
                "stock_name": "长盈精密",
                "analysis_date": "2026-12-04",
                "last_news_time": None,
                "long_term_score": float("nan"),
                "fundamental_score": 70.0,
                "growth_score": float("inf"),
                "valuation_score": 60.0,
                "risk_score": 30.0,
                "short_term_score": 82.0,
                "capital_score": 75.0,
                "technical_score": 68.0,
                "sentiment_score": 65.0,
                "event_score": 55.0,
                "event_risk_score": 10.0,
                "event_risk_level": "LOW",
                "event_risk_detail": '{"level":"LOW"}',
                "recommend_status": "WATCH",
                "recommend_reason": "量价跟踪",
                "summary": "摘要",
                "recommendation": "{}",
                "strengths": '["高景气"]',
                "risks": "[]",
            }
        ]

    monkeypatch.setattr(hot_data, "_read_sql", fake_read_sql)
    monkeypatch.setattr(hot_data, "_table_columns", lambda _t: {"data_quality_score"})

    app = FastAPI()
    app.include_router(hot_data.router, prefix="/api")
    client = TestClient(app)
    resp = client.get("/api/hot-data/analysis-result?page_size=10")
    assert resp.status_code == 200
    body = resp.json()
    assert body["date"] == "2026-12-04"
    assert body["data"][0]["long_term_score"] is None
    assert body["data"][0]["growth_score"] is None
    assert body["data"][0]["strengths"] == ["高景气"]
    assert body["data"][0]["event_risk_detail"] == {"level": "LOW"}
    assert any("ORDER BY analysis_date DESC LIMIT 1" in s for s in seen_sql)


def test_rotation_industry_close_fallback_handles_missing_inflow(monkeypatch):
    def fake_read(_engine, sql, _params=None, **_kwargs):
        if "FROM sm_index_kline" in sql:
            return [{"index_code": "000001", "close": 3350.1, "change_pct": -0.42}]
        if "FROM st_hot_concept_ths_daily" in sql:
            return [
                {"code": "BK01", "name": "银行", "chg": 1.85},
                {"code": "BK02", "name": "煤炭", "chg": -1.25},
            ]
        return []

    monkeypatch.setattr(market_home, "get_kline_engine", lambda: object())
    monkeypatch.setattr(market_home, "get_engine", lambda: object())
    monkeypatch.setattr(market_home, "_read", fake_read)
    monkeypatch.setattr(market_home, "_read_sector_store", lambda *_a, **_k: [])

    payload = market_home._rotation_empty_or_close_payload(
        requested_day="2026-12-06",
        trade_day="2026-12-04",
        kind_key="industry",
        metric_key="net_inflow",
        win=15,
        now_dt=datetime(2026, 12, 6, 14, 0),
    )
    assert payload["as_of"] == "2026-12-04 收盘"
    assert len(payload["all_boards"]) == 2
    assert payload["pulse"]["top_surge"][0]["name"] == "银行"
    assert payload["pulse"]["top_surge"][0]["delta_inflow_yi"] is None
    assert payload["pulse"]["top_surge"][0]["delta_change_pct"] == 1.85


def test_strategy_performance_version_sqlite_and_mysql_sql():
    eng = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with eng.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE st_strategy_governance_audit ("
            "audit_id INTEGER PRIMARY KEY AUTOINCREMENT, entity_type TEXT, entity_key TEXT, created_at TEXT, action TEXT)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE st_job_v2 (job_id TEXT, status TEXT, result_ref TEXT, finished_at TEXT, requested_at TEXT)"
        )
        conn.execute(
            text(
                "INSERT INTO st_strategy_governance_audit (entity_type, entity_key, created_at, action) VALUES "
                "('NATIVE_REPLAY', 'exp-1', '2026-12-04 10:00:00', 'CREATED')"
            )
        )
        conn.execute(
            text(
                "INSERT INTO st_job_v2 VALUES ('j1', 'COMPLETED', 'ref1', '2026-12-04 10:05:00', '2026-12-04 10:00:00')"
            )
        )
    try:
        v1 = strategy_performance.read_performance_version(eng, experiment_id="exp-1")
        with eng.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO st_strategy_governance_audit (entity_type, entity_key, created_at, action) VALUES "
                    "('NATIVE_REPLAY', 'exp-1', '2026-12-04 10:00:00', 'UPDATED')"
                )
            )
        v2 = strategy_performance.read_performance_version(eng, experiment_id="exp-1")
        assert v1["experiment_id"] == "exp-1"
        assert v1["version"] != v2["version"]
    finally:
        eng.dispose()

    mysql_sqls: list[str] = []

    class _FakeDialect:
        name = "mysql"

    class _FakeRes:
        def __init__(self, rows=None, scalar_val=0):
            self._rows = rows or []
            self._scalar = scalar_val

        def mappings(self):
            return self

        def first(self):
            return self._rows[0] if self._rows else None

        def all(self):
            return self._rows

        def __iter__(self):
            return iter(self._rows)

        def scalar(self):
            return self._scalar

    class _FakeConn:
        dialect = _FakeDialect()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, stmt, _params=None):
            sql = str(stmt)
            mysql_sqls.append(sql)
            if "ORDER BY created_at DESC" in sql and "LIMIT 16" in sql:
                return _FakeRes([{"entity_key": "exp-1", "created_at": "2026-12-04 10:05:00", "audit_id": "a1"}])
            if "COUNT(*)" in sql:
                return _FakeRes(scalar_val=2)
            return _FakeRes([{"latest_at": "2026-12-04 10:05:00", "action": "DONE"}])

    class _FakeEngine:
        def connect(self):
            return _FakeConn()

    mv = strategy_performance.read_performance_version(_FakeEngine(), experiment_id="exp-1")
    assert mv["experiment_id"] == "exp-1"
    assert any("FORCE INDEX (idx_strategy_governance_audit_type_created)" in s for s in mysql_sqls)
    assert any("COUNT(*)" in s and "entity_key=:key" in s for s in mysql_sqls)


def test_radar_compiled_regex_equivalence_and_consumer_filter():
    assert _trigger_types("") == []
    assert "ai_compute" in _matched_theme_ids("A I  大模型 算力 订单")
    assert "consumer" not in _matched_theme_ids("新能源 能源消费 电力消费 同比增长")
    assert "consumer" in _matched_theme_ids("能源消费 与 旅游 餐饮 服务消费 回暖")


def test_data_quality_check_index_freshness_uses_snapshot_at_and_skips_disabled_tasks(monkeypatch):
    eng = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with eng.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INT)")
        conn.exec_driver_sql("CREATE TABLE si_index_constituent (index_code TEXT, etl_sync_at TEXT)")
        conn.exec_driver_sql("CREATE TABLE sm_index_current (index_code TEXT, snapshot_at TEXT)")
        conn.exec_driver_sql("CREATE TABLE sm_index_minute (index_code TEXT, trade_date TEXT, trade_time TEXT)")
        conn.exec_driver_sql("CREATE TABLE sm_index_kline (index_code TEXT, trade_date TEXT, k_type INT)")
        conn.exec_driver_sql("CREATE TABLE st_scheduled_tasks (task_type TEXT, enabled INT)")

        conn.execute(
            text("INSERT INTO si_trade_calendar VALUES ('2026-12-03', 1), ('2026-12-04', 1)")
        )
        conn.execute(
            text("INSERT INTO si_index_constituent VALUES ('000001', '2026-12-04'), ('399001', '2026-12-04'), ('000300', '2026-12-04')")
        )
        # sm_index_current and sm_index_minute are intentionally older while their scheduler tasks are disabled.
        conn.execute(
            text("INSERT INTO sm_index_current VALUES ('000001', '2026-10-16 15:00:00')")
        )
        conn.execute(
            text("INSERT INTO sm_index_minute VALUES ('000001', '2026-10-16', '2026-10-16 15:00:00')")
        )
        conn.execute(
            text("INSERT INTO sm_index_kline VALUES ('000001', '2026-12-04', 1)")
        )
        conn.execute(
            text("INSERT INTO st_scheduled_tasks VALUES ('qmt_index_current', 0), ('qmt_index_minute', 0)")
        )

    monkeypatch.setenv("DQ_INDEX_CONSTITUENT_MIN_ROWS", "1")
    monkeypatch.setenv("DQ_INDEX_MIN_COUNT", "1")
    monkeypatch.setattr(data_quality_check, "get_kline_engine", lambda: eng)
    monkeypatch.setattr(
        data_quality_check,
        "_table_exists",
        lambda e, tbl: bool(
            e.connect().execute(
                text("SELECT 1 FROM sqlite_master WHERE type='table' AND name=:t"), {"t": tbl}
            ).scalar()
        ),
    )

    try:
        res = data_quality_check.check_index_data_freshness(
            eng, "2026-12-04", now=datetime(2026, 12, 6, 14, 0)
        )
        assert res.status == "PASS"
        assert res.details["current"]["latest_date"] == "2026-10-16"
        assert res.details["kline"]["latest_date"] == "2026-12-04"
    finally:
        eng.dispose()
