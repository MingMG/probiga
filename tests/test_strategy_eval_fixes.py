from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
import logging

import pytest
from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parents[1]


def test_etf_dep_contract_cache_memoizes_negative_errors(monkeypatch):
    from server.api.routers import trading_v2

    trading_v2._ETF_DEP_CONTRACT_CACHE.clear()
    calls = 0

    def fake_contract(engine, eligible_codes, end_date, backtest_start=None):
        nonlocal calls
        calls += 1
        raise ValueError("registered ETF native dependency coverage incomplete: 159915[2021-02-08]")

    monkeypatch.setattr(trading_v2, "_formal_etf_dependency_data_contract", fake_contract)
    engine = SimpleNamespace(url="sqlite:///:memory:")

    with pytest.raises(ValueError, match="159915"):
        trading_v2._cached_formal_etf_contract_summary(engine, ("159915",), "2026-12-16", "2021-01-04")
    with pytest.raises(ValueError, match="159915"):
        trading_v2._cached_formal_etf_contract_summary(engine, ("159915",), "2026-12-16", "2021-01-04")

    assert calls == 1
    trading_v2._ETF_DEP_CONTRACT_CACHE.clear()


def test_log_incident_includes_app_location(caplog):
    from server.engine import strategy_governance_orchestrator as orch

    def inner_fail():
        raise LookupError("missing row")

    with caplog.at_level(logging.ERROR, logger=orch.logger.name):
        try:
            inner_fail()
        except LookupError as exc:
            orch._log_incident(level="error", stage="GOVERNANCE_PROGRAM", exc=exc)

    assert any("app_location=" in rec.getMessage() and "test_strategy_eval_fixes.py:" in rec.getMessage() for rec in caplog.records)


def test_latest_hypotheses_uses_lightweight_run_uid_without_parsing_portfolio_json():
    from server.trading_v3.repository import TradingV3Repository

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_decision_run_v3 (
                run_uid TEXT PRIMARY KEY,
                trade_date TEXT,
                requested_as_of TEXT,
                decision_at TEXT,
                created_at TEXT,
                status TEXT,
                portfolio_json TEXT,
                regime_json TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_trade_hypothesis_v3 (
                hypothesis_id TEXT PRIMARY KEY,
                run_uid TEXT,
                trade_date TEXT,
                scope_type TEXT,
                scope_code TEXT,
                scope_name TEXT,
                theme_code TEXT,
                state TEXT,
                current_probability REAL,
                score REAL,
                supporting_evidence_json TEXT,
                opposing_evidence_json TEXT,
                triggers_json TEXT,
                invalidations_json TEXT,
                strategy_keys_json TEXT,
                updated_at TEXT
            )
        """))
        # Malformed portfolio_json proves _latest_run_uid never deserializes it.
        conn.execute(text("""
            INSERT INTO st_decision_run_v3 VALUES
            ('run123', '2026-12-16', '2026-12-16', '2026-12-16 16:05:00', '2026-12-16 16:05:00', 'COMPLETED', '{not-json', '{not-json')
        """))
        conn.execute(text("""
            INSERT INTO st_trade_hypothesis_v3 VALUES
            ('h1', 'run123', '2026-12-16', 'STOCK', '000001', '平安银行', '银行', 'ACTIVE', 0.65, 80.0, '[]', '[]', '[]', '[]', '[]', '2026-12-16 16:05:00')
        """))

    repo = TradingV3Repository(engine)
    rows = repo.latest_hypotheses(limit=10)
    assert len(rows) == 1
    assert rows[0]["hypothesis_id"] == "h1"
    assert rows[0]["probability"] == pytest.approx(0.65)


def test_app_js_does_not_issue_redundant_aggregate_governance_history_fetch():
    app_js = (ROOT / "server/static/js/app.js").read_text(encoding="utf-8")
    body = app_js.split("function loadStrategyCenterPage(", 1)[1].split("function renderStrategyCenter(", 1)[0]
    assert "/api/strategy-center/governance/history?limit=50" not in body
    assert "/api/strategy-center/governance/history/lifecycle?limit=50" in body
    assert "/api/strategy-center/governance/history/runs?limit=50" in body


def test_finance_unavailable_review_due_input_root_changes_across_capture_days():
    source = (ROOT / "biz/stock_finance/sync_finance.py").read_text(encoding="utf-8")
    assert "'capture_day': _capture_now().date().isoformat()" in source
    assert "if 'UNAVAILABLE_REVIEW_DUE' in reasons.get(code, ())" in source


def test_v3_decision_close_mode_defaults_to_authoritative_closed_trade_date(monkeypatch):
    from tools import run_trading_v3_decision as mod

    captured: dict[str, object] = {}

    monkeypatch.setattr("sys.argv", ["run_trading_v3_decision.py", "--mode", "close"])
    monkeypatch.setattr(mod, "current_shanghai_time", lambda: datetime(2026, 12, 17, 8, 17, 0))
    monkeypatch.setattr(mod, "load_project_env", lambda: None)
    monkeypatch.setattr(mod, "create_tool_engine", lambda: SimpleNamespace(connect=lambda: None, dispose=lambda: None))
    monkeypatch.setattr(mod, "get_kline_engine", lambda: SimpleNamespace(dispose=lambda: None))
    monkeypatch.setattr(
        "server.common.authoritative_market_clock.authoritative_closed_trade_date",
        lambda engine, now=None: "2026-12-16",
    )

    def fake_run(primary, *, as_of, decision_at, mode, kline_engine, **kwargs):
        captured["as_of"] = as_of
        captured["mode"] = mode
        return {"status": "ok", "run_status": "COMPLETED"}

    monkeypatch.setattr(mod, "run_daily_decision_v3", fake_run)
    rc = mod.main()
    assert rc == 0
    assert captured["as_of"] == date(2026, 12, 16)
    assert captured["mode"] == "close"


def test_registered_etf_expected_session_contract_exempts_verified_suspension_dates():
    from server.trading_v2.job_worker import _registered_etf_expected_session_contract

    rows = [
        {"etf_code": "159915", "list_date": "2011-12-09", "last_trade_date": None, "instrument_status": "active"},
        {"etf_code": "512100", "list_date": "2016-11-04", "last_trade_date": None, "instrument_status": "active"},
        {"etf_code": "513100", "list_date": "2013-05-15", "last_trade_date": None, "instrument_status": "active"},
        {"etf_code": "513500", "list_date": "2014-01-15", "last_trade_date": None, "instrument_status": "active"},
    ]
    sessions = ["2021-02-05", "2021-02-08", "2022-01-13", "2022-03-29", "2022-09-02", "2022-09-05"]
    expected_by_code, contract = _registered_etf_expected_session_contract(
        rows,
        eligible_codes=("159915", "512100", "513100", "513500"),
        formal_sessions=sessions,
        dependency_start="2021-02-05",
        end_date="2022-09-05",
    )
    assert "2021-02-08" not in expected_by_code["159915"]
    assert "2022-01-13" not in expected_by_code["513100"]
    assert "2022-03-29" not in expected_by_code["513500"]
    assert "2022-09-02" not in expected_by_code["512100"]
    assert "2021-02-08" in expected_by_code["512100"]
    assert contract["instruments"]["159915"]["verified_suspension_dates"] == {
        "2021-02-08": "fund_unitholder_meeting_ballot_count_suspension",
    }


def test_latest_forecasts_and_targets_skip_portfolio_json_deserialization():
    from server.trading_v3.repository import TradingV3Repository

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_decision_run_v3 (
                run_uid TEXT PRIMARY KEY,
                trade_date TEXT,
                requested_as_of TEXT,
                decision_at TEXT,
                created_at TEXT,
                status TEXT,
                portfolio_json TEXT,
                regime_json TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_alpha_forecast_v3 (
                forecast_id TEXT PRIMARY KEY,
                run_uid TEXT,
                rank_no INTEGER,
                stock_code TEXT,
                short_name TEXT,
                strategy_key TEXT,
                forecast_status TEXT,
                theme_code TEXT,
                features_json TEXT,
                reasons_json TEXT,
                trade_plan_json TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_target_portfolio_v3 (
                target_id TEXT PRIMARY KEY,
                run_uid TEXT,
                rank_no INTEGER,
                stock_code TEXT,
                strategy_keys_json TEXT,
                theme_codes_json TEXT
            )
        """))
        conn.execute(text("""
            INSERT INTO st_decision_run_v3 VALUES
            ('run999', '2026-12-16', '2026-12-16', '2026-12-16 16:05:00', '2026-12-16 16:05:00', 'COMPLETED', '{not-json', '{not-json')
        """))
        conn.execute(text("""
            INSERT INTO st_alpha_forecast_v3 VALUES
            ('f1', 'run999', 1, '000001', '平安银行', 'main_wave', 'CANDIDATE', '银行', '{}', '[]', '{}')
        """))
        conn.execute(text("""
            INSERT INTO st_target_portfolio_v3 VALUES
            ('t1', 'run999', 1, '000001', '["main_wave"]', '["银行"]')
        """))

    repo = TradingV3Repository(engine)
    forecasts = repo.latest_forecasts(limit=10)
    targets = repo.latest_targets()
    assert len(forecasts) == 1 and forecasts[0]["forecast_id"] == "f1"
    assert len(targets) == 1 and targets[0]["stock_code"] == "000001"


def test_trading_v3_js_uses_effective_trade_date_for_overview_requests():
    js = (ROOT / "server/static/js/trading-v3.js").read_text(encoding="utf-8")
    assert "function withEffectiveDate(" in js
    assert "withEffectiveDate('/forecasts/latest?limit=200')" in js
    assert "withEffectiveDate('/forecasts/latest?strategy_key=oversold_reversal&limit=200')" in js
    assert "withEffectiveDate('/portfolio/latest')" in js
    assert "withEffectiveDate('/hypotheses/latest?limit=300')" in js


def test_strategy_center_ui_shows_plain_summary_folds_audit_and_preserves_pool_lock():
    js = (ROOT / "server/static/js/app.js").read_text(encoding="utf-8")
    assert 'data-strategy-plain-summary="1"' in js
    assert 'id="scGovernanceAuditDetails"' in js
    assert "_fallback_canonical_date" in js
    # Fallback must never overwrite pools, allocations, or is_canonical.
    block = js.split("var needScoreboardFallback =", 1)[1].split("finalizeRender(governance);", 2)[1]
    assert "pools:" not in block
    assert "allocations:" not in block
    assert "is_canonical:" not in block


def test_validation_folds_audit_details_and_hypotheses_has_fallback_notice():
    html = (ROOT / "server/static/trading-v3.html").read_text(encoding="utf-8")
    js = (ROOT / "server/static/js/trading-v3.js").read_text(encoding="utf-8")
    assert 'id="validationAuditDetails"' in html
    assert 'id="hypothesisFallbackNotice"' in html
    assert "state.hypothesisFallbackDate" in js
    assert "var runnableItems=" in js


def test_load_bars_batches_dates_without_mysql_filesort(monkeypatch):
    from datetime import date, datetime
    from sqlalchemy import create_engine, text
    from server.trading_v3 import daily_features

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code TEXT, short_name TEXT, trade_date DATE,
                k_type INT, adjust_type INT, open REAL, close REAL,
                high REAL, low REAL, pre_close REAL, amount REAL,
                received_at DATETIME
            )
        """))
        for idx in range(12):
            day = date(2026, 12, 1 + idx)
            conn.execute(text("""
                INSERT INTO sm_stock_kline VALUES
                ('000002', 'B', :d, 1, 0, 10, 10.2, 10.3, 9.9, 10.0, 1000, '2026-12-16 15:30:00'),
                ('000001', 'A', :d, 1, 0, 20, 20.4, 20.5, 19.9, 20.0, 2000, '2026-12-16 15:30:00')
            """), {"d": day})

    executed_sqls: list[str] = []
    orig_snapshot = daily_features.daily_input_snapshot

    class _RecordingConn:
        def __init__(self, inner):
            self._inner = inner

        def execute(self, stmt, params=None, *a, **kw):
            executed_sqls.append(str(stmt))
            return self._inner.execute(stmt, params, *a, **kw)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    from contextlib import contextmanager

    @contextmanager
    def _wrap_snapshot(eng):
        with orig_snapshot(eng) as conn:
            yield _RecordingConn(conn)

    monkeypatch.setattr(daily_features, "daily_input_snapshot", _wrap_snapshot)
    monkeypatch.setattr(
        daily_features,
        "validate_daily_input_sessions",
        lambda _c, *, sessions, decision_known_at: {
            "sessions": sessions,
            "decision_known_at": decision_known_at,
        },
    )
    monkeypatch.setattr(daily_features, "daily_input_catalog_join", lambda _w: ("", {}))

    days = [date(2026, 12, 1 + i) for i in range(12)]
    frame = daily_features._load_bars(
        engine, dates=days, decision_known_at=datetime(2026, 12, 16, 18, 0, 0)
    )
    assert len(executed_sqls) == 2  # 12 dates batched at 10 + 2
    assert all("ORDER BY" not in sql.upper() for sql in executed_sqls)
    assert len(frame) == 24
    assert list(frame["stock_code"][:12]) == ["000001"] * 12
    assert list(frame["stock_code"][12:]) == ["000002"] * 12


def test_v2_readiness_honors_datadir_manifest_and_fresh_v3_regime(monkeypatch):
    from datetime import datetime
    from server.api.routers import trading_v2

    class _FakeRepo:
        def table_readiness(self):
            return {
                "st_data_snapshot_v2": True,
                "st_trade_account_v2": True,
                "st_equity_daily_v2": True,
                "st_reconciliation_v2": True,
                "st_execution_capability_v2": True,
                "st_fee_profile_v2": True,
                "st_strategy_version_v2": True,
                "st_worker_heartbeat_v2": True,
                "st_decision_run_v2": True,
            }

        def latest_snapshot(self):
            return {
                "snapshot_id": "old-v2",
                "snapshot_hash": "h",
                "quality_status": "BLOCK",
                "blocked_capabilities": ["QMT_DAILY_KLINE_NOT_ATTESTED"],
            }

        def account(self, _aid):
            return {
                "account_id": "paper-main-v2",
                "status": "ACTIVE",
                "fee_profile_version": "guojin_fee_v2.0.0",
                "instrument_rule_version": "paper_v2",
                "latest_reconciliation": {"status": "PASS"},
            }

        def execution_capability(self, _code):
            return {"status": "PASS"}

        def fee_profile_confirmation(self, _ver):
            return {"confirmed_required_type_count": 2}

        def strategies(self):
            return [{"lifecycle_status": "PAPER_ACTIVE"}]

        def worker_heartbeats(self):
            return [
                {
                    "worker_name": "trading-v2-job-worker",
                    "heartbeat_at": datetime.now().isoformat(sep=" "),
                }
            ]

        def latest_regime(self):
            return {"trade_date": "2026-07-24", "market_regime": "DATA_BLOCKED"}

    monkeypatch.setattr(trading_v2, "_repo", lambda: _FakeRepo())
    monkeypatch.setattr(trading_v2, "get_engine", lambda: object())
    monkeypatch.setattr(trading_v2, "_latest_closed_trade_date_iso", lambda _e: "2026-12-17")
    monkeypatch.setattr(trading_v2, "_has_verified_datadir_daily_manifest", lambda _e, d: d == "2026-12-17")
    monkeypatch.setattr(trading_v2, "_latest_v3_completed_regime", lambda _e, d: "NEUTRAL" if d == "2026-12-17" else None)

    res = trading_v2.readiness()["data"]
    assert res["paper_infrastructure_ready"] is True
    assert res["ready_for_new_positions"] is True
    assert res["blocks"] == []

    # Fail closed when V3 has no fresh completed regime
    monkeypatch.setattr(trading_v2, "_latest_v3_completed_regime", lambda _e, _d: None)
    res_blocked = trading_v2.readiness()["data"]
    assert res_blocked["paper_infrastructure_ready"] is True
    assert res_blocked["ready_for_new_positions"] is False
    assert "MARKET_REGIME_DATA_BLOCKED" in res_blocked["blocks"]


def test_latest_closed_trade_date_iso_handles_str_return(monkeypatch):
    from contextlib import nullcontext
    from server.api.routers import trading_v2
    import server.common.authoritative_market_clock as clock_mod

    class _DummyEngine:
        def connect(self):
            return nullcontext(object())

    monkeypatch.setattr(clock_mod, "authoritative_closed_trade_date", lambda _c: "2026-12-17")
    assert trading_v2._latest_closed_trade_date_iso(_DummyEngine()) == "2026-12-17"


def test_screener_recommendation_freshness_honors_verified_empty_receipt(monkeypatch):
    from server.api.routers import screener

    monkeypatch.setattr(screener, "_latest_date", lambda _tbl, column="": "2026-12-11")
    monkeypatch.setattr(
        screener,
        "_engine_rows",
        lambda _sql, _params=None: [{"value": "2026-12-16"}],
    )
    assert screener._safe_runtime_latest_date("recommendation") == "2026-12-16"


def test_theme_radar_exposes_observe_stocks_in_ui():
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    hot_py = (root / "server/api/routers/hot_data.py").read_text(encoding="utf-8")
    app_js = (root / "server/static/js/app.js").read_text(encoding="utf-8")
    assert '"stocks": (theme.get("stocks") or [])[:6]' in hot_py
    assert "板块关联股（仅观察，点击看详情）：" in app_js


def test_manual_heavy_task_delegates_to_standalone_scheduler(monkeypatch):
    from sqlalchemy import create_engine, text
    from server.api import scheduler_runtime as sr

    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_scheduled_tasks (
                id INT PRIMARY KEY,
                task_name TEXT,
                task_type TEXT,
                enabled INT,
                last_run_status TEXT,
                updated_at TEXT
            )
        """))
        conn.execute(text("""
            INSERT INTO st_scheduled_tasks VALUES
            (76, 'V3收盘正期望决策', 'trading_v3_close_decision', 1, 'failed', NULL)
        """))

    monkeypatch.delenv("PROBIGA_SCHEDULER_EXECUTOR_ROLE", raising=False)
    monkeypatch.setattr(sr, "get_scheduler_runtime_config", lambda: {"embedded_scheduler_enabled": False, "max_concurrent_tasks": 2})
    monkeypatch.setattr(sr, "scheduler_task_owned_by_current_host", lambda _r: True)
    monkeypatch.setattr(sr, "strategy_governance_task_block_reason", lambda _r: "")

    row = {"id": 76, "task_name": "V3收盘正期望决策", "task_type": "trading_v3_close_decision", "enabled": 1}
    # SQLite uses CURRENT_TIMESTAMP instead of NOW(), patch text only for this sqlite test
    orig_text = sr.text
    monkeypatch.setattr(sr, "text", lambda sql: orig_text(sql.replace("NOW()", "CURRENT_TIMESTAMP")))

    res1 = sr.launch_scheduler_task(row, engine=engine, trigger_source="manual")
    assert res1["accepted"] is True
    assert res1["status"] == "queued_for_standalone_scheduler"

    # Second click while queued must not duplicate
    res2 = sr.launch_scheduler_task(row, engine=engine, trigger_source="manual")
    assert res2["accepted"] is False
    assert res2["status"] == "already_running_or_queued"

    # Queued task sorts ahead of ordinary due background tasks
    from datetime import datetime
    queued_key = sr._scheduler_task_sort_key({**row, "last_run_status": "queued", "cron_time": "22:05"}, now=datetime(2026, 12, 17, 21, 25))
    normal_key = sr._scheduler_task_sort_key({"id": 12, "task_type": "capital_flow", "last_run_status": "failed", "cron_time": "17:30"}, now=datetime(2026, 12, 17, 21, 25))
    assert queued_key < normal_key


def test_portfolio_statement_parser_holdings_and_eastmoney_gbk_trades():
    from server.api.routers import hot_data

    # 1. Eastmoney holdings CSV (UTF-8-sig)
    holdings_csv = "证券代码,证券名称,股票余额,成本价\n300133,华策影视,9400,9.6607\n605577,龙版传媒,2400,19.90\n".encode("utf-8-sig")
    rec_h = hot_data._parse_statement_table(holdings_csv, "holdings.csv")
    parsed_h = hot_data._parse_statement_records(rec_h)
    assert parsed_h["mode"] == "holdings"
    assert len(parsed_h["rows"]) == 2
    assert parsed_h["rows"][0]["stock_code"] == "300133"
    assert parsed_h["rows"][0]["shares"] == 9400

    # 2. Broker .xls actually tab-separated GBK delivery slip
    trades_tsv = "成交日期\t成交时间\t证券代码\t证券名称\t买卖标志\t成交数量\t成交均价\t佣金\t印花税\n20261217\t10:05:12\t600444\t国机通用\t证券买入\t1600\t14.20\t5.00\t0\n20261217\t14:30:00\t204001\tGC001\t质押回购\t100\t1.8\t0\t0\n".encode("gb18030")
    rec_t = hot_data._parse_statement_table(trades_tsv, "交割单.xls")
    parsed_t = hot_data._parse_statement_records(rec_t)
    assert parsed_t["mode"] == "trades"
    assert len(parsed_t["rows"]) == 1
    assert parsed_t["rows"][0]["stock_code"] == "600444"
    assert parsed_t["rows"][0]["trans_type"] == "buy"
    assert parsed_t["rows"][0]["trans_date"] == "2026-12-17"
    assert parsed_t["rows"][0]["fee"] == 5.0


def test_notice_fetch_batch_pages_groups_by_stock_and_dedups():
    from datetime import date
    from biz.notice import sync_notice_em

    class _FakeResp:
        def __init__(self, payload):
            self._payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self._payload

    calls = []

    class _FakeClient:
        def get(self, url, params=None, headers=None, timeout=None):
            calls.append(params["stock_list"])
            return _FakeResp({
                "success": 1,
                "data": {
                    "page_index": 1,
                    "page_size": 100,
                    "total_hits": 4,
                    "list": [
                        {"art_code": "A1", "title": "合同中标公告", "codes": [{"stock_code": "600444"}]},
                        {"art_code": "A1", "title": "合同中标公告", "codes": [{"stock_code": "600444"}]},
                        {"art_code": "A2", "title": "股东减持计划", "codes": [{"stock_code": "002368"}]},
                        {"art_code": "A3", "title": "无关公告", "codes": [{"stock_code": "999999"}]},
                    ],
                },
            })

    grouped = sync_notice_em.fetch_batch_pages(
        _FakeClient(),
        ["600444", "002368", "300620"],
        begin_date=date(2026, 12, 10),
        end_date=date(2026, 12, 17),
    )
    assert calls == ["600444,002368,300620"]
    assert len(grouped["600444"].rows) == 1 and grouped["600444"].rows[0]["art_code"] == "A1"
    assert len(grouped["002368"].rows) == 1 and grouped["002368"].rows[0]["art_code"] == "A2"
    assert grouped["300620"].rows == []


def test_strategy_pool_evolution_classifies_real_events_and_never_fabricates(monkeypatch):
    from server.api.routers import hot_data, research_context

    assert hot_data._classify_pool_event_title("关于控股股东减持股份的预披露公告") == "drop"
    assert hot_data._classify_pool_event_title("关于中标重大合同的公告") == "up"
    assert hot_data._classify_pool_event_title("关于召开临时股东大会的通知") == "info"

    def _fake_read_sql(sql, params=None):
        if "FROM st_daily_pool" in sql and "DISTINCT CAST(trade_date" in sql:
            return [{"d": "2026-12-17"}, {"d": "2026-12-16"}]
        if "FROM si_notice_eastmoney" in sql:
            return [
                {
                    "stock_code": "600444",
                    "notice_date": "2026-12-17",
                    "title": "关于中标重大合同的公告",
                    "column_name": "重大事项",
                    "display_time": "2026-12-17 18:30:00",
                    "detail_url": "https://example.com/1",
                },
                {
                    "stock_code": "002368",
                    "notice_date": "2026-12-17",
                    "title": "关于收到监管警示函的公告",
                    "column_name": "风险提示",
                    "display_time": "2026-12-17 19:15:00",
                    "detail_url": "https://example.com/2",
                },
            ]
        if "FROM st_news_flash" in sql:
            return []
        return []

    monkeypatch.setattr(hot_data, "_read_sql", _fake_read_sql)
    monkeypatch.setattr(
        research_context,
        "build_global_context",
        lambda day, mode="latest": {"available_count": 0, "known_at": None, "rows": []},
    )

    res = hot_data._build_strategy_pool_evolution(trade_date="2026-12-17", codes="600444,002368,300620")
    assert res["trade_date"] == "2026-12-17"
    assert res["available_dates"][:2] == ["2026-12-17", "2026-12-16"]
    assert res["stages"]["close"]["status"] == "READY"
    assert res["stages"]["evening"]["status"] == "READY"
    assert res["stages"]["evening"]["drop_count"] == 1
    assert res["stages"]["evening"]["up_count"] == 1
    assert res["by_code"]["002368"]["signal"] == "drop"
    assert res["by_code"]["600444"]["signal"] == "up"
    assert "300620" not in res["by_code"]
    # External market not captured -> must be PENDING with empty items, never fabricated
    assert res["stages"]["premarket"]["status"] == "PENDING"
    assert res["global_market"]["ready"] is False
    assert res["global_market"]["items"] == []


def test_cninfo_provider_fetch_batch_groups_and_splits_on_overflow():
    from datetime import datetime
    from server.common.announcement_provider import (
        CNINFO_PROVIDER_RECEIPT_SCHEMA,
        CninfoMarketAnnouncementProvider,
    )

    class _FakeResp:
        def __init__(self, payload):
            self._payload = payload
            self.encoding = "utf-8"

        def raise_for_status(self):
            return None

        def json(self):
            return self._payload

    post_stocks = []

    class _FakeClient:
        def get(self, url):
            return _FakeResp({
                "stockList": [
                    {"code": "000001", "orgId": "gssz0000001", "zwjc": "平安银行"},
                    {"code": "000002", "orgId": "gssz0000002", "zwjc": "万科A"},
                    {"code": "600519", "orgId": "gssh0600519", "zwjc": "贵州茅台"},
                ]
            })

        def post(self, url, data=None):
            stock = data["stock"]
            post_stocks.append(stock)
            if stock == "000001,gssz0000001;000002,gssz0000002;600519,gssh0600519":
                return _FakeResp({
                    "totalRecordNum": 2,
                    "totalpages": 0,
                    "hasMore": False,
                    "announcements": [
                        {
                            "secCode": "000001",
                            "announcementId": "id1",
                            "announcementTitle": "定期报告",
                            "announcementTime": int(datetime(2026, 12, 17, 18, 0).timestamp() * 1000),
                            "adjunctUrl": "finalpage/2026-12-17/1.PDF",
                        },
                        {
                            "secCode": "600519",
                            "announcementId": "id2",
                            "announcementTitle": "分红公告",
                            "announcementTime": int(datetime(2026, 12, 17, 19, 0).timestamp() * 1000),
                            "adjunctUrl": "finalpage/2026-12-17/2.PDF",
                        },
                    ],
                })
            raise AssertionError(f"unexpected stock query: {stock}")

    provider = CninfoMarketAnnouncementProvider(
        client=_FakeClient(),
        minimum_request_interval=0.0,
        now_fn=lambda: datetime(2026, 12, 17, 20, 0, 0),
        sleep_fn=lambda _: None,
    )
    results = provider.fetch_batch(
        ["000001.SZ", "000002.SZ", "600519.SH"],
        requested_start_time="20261215000000",
        requested_end_time="20261217235959",
    )
    assert post_stocks == ["000001,gssz0000001;000002,gssz0000002;600519,gssh0600519"]
    assert len(results) == 3
    assert len(results[0].rows) == 1 and results[0].rows[0]["stock_code"] == "000001"
    assert len(results[1].rows) == 0 and results[1].receipt["result_count"] == 0
    assert len(results[2].rows) == 1 and results[2].rows[0]["stock_code"] == "600519"
    for r in results:
        assert r.receipt["schema"] == CNINFO_PROVIDER_RECEIPT_SCHEMA
        assert r.receipt["status"] == "COMPLETE"
        assert r.receipt["pagination_mode"] == "EXACT_STOCK_SINGLE_PAGE"


def test_suspension_evidence_accepts_next_day_carryover_suspended_tick():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from server.common.qmt_datadir_daily_coverage import suspension_evidence

    china = ZoneInfo("Asia/Shanghai")
    ev_ms = int(datetime(2026, 12, 18, 9, 15, 15, tzinfo=china).timestamp() * 1000)
    snap = {
        "source": "gj_big_qmt_inner",
        "quote_acquisition_protocol": "probiga.qmt-full-tick-poll.v1",
        "quote_acquisition_mode": "full_tick_poll",
        "generated_at": "2026-12-18 13:04:27",
        "batch_id": "batch-20261218-1304",
        "quotes": {
            "600180.SH": {
                "time": ev_ms,
                "stockStatus": 7,
                "open": 0.0,
                "high": 0.0,
                "low": 0.0,
                "volume": 0,
                "amount": 0.0,
                "_probiga_observed_at": "2026-12-18 09:15:16",
                "_probiga_acquisition_method": "ContextInfo.get_full_tick",
            }
        },
    }
    res = suspension_evidence(snap, "600180", "2026-12-17", datetime(2026, 12, 18, 13, 5, 0))
    assert res["kind"] == "NATIVE_QMT_SUSPENSION"
    assert res["stock_code"] == "600180"
    assert res["target_date"] == "2026-12-17"

    # A stale past tick (before target_date) must still be rejected.
    stale_ms = int(datetime(2026, 12, 16, 15, 0, 0, tzinfo=china).timestamp() * 1000)
    snap["quotes"]["600180.SH"]["time"] = stale_ms
    with pytest.raises(ValueError, match="suspension is unproven"):
        suspension_evidence(snap, "600180", "2026-12-17", datetime(2026, 12, 18, 13, 5, 0))












