# -*- coding: utf-8 -*-
"""Focused regression tests for 2026-12-28 ops/perf/intraday/import/ETF upgrades."""
from __future__ import annotations

import importlib
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from biz.intraday_alert.core import (
    evaluate_holding_risk_discipline_rules,
    scan_holding_risk_discipline_alerts,
)
from biz.stock_info import ths_members
from server.api.routers import hot_data
from server.engine.solo_risk_guard import (
    KEY_UNIFIED_PAPER_LEDGER,
    _default_unified_paper_state,
    _summarize_unified_paper_state,
    sync_unified_paper_ledger,
)
from server.engine.verified_strategy import (
    SELECTION_RULE_VERSION,
    VERIFIED_STRATEGY_VERSION,
    attach_etf_real_holdings_diff,
)


def test_ths_cli_exits_cleanly_when_another_instance_holds_run_lock(capsys):
    module = importlib.import_module("tools.sync_concept_ths")
    fake_engine = SimpleNamespace(dialect=SimpleNamespace(name="mysql"), dispose=lambda: None)

    def _busy_lock(*_args, **_kwargs):
        raise TimeoutError("busy")

    with (
        patch.object(module, "create_batch_engine", return_value=fake_engine),
        patch.object(module, "mysql_named_lock", side_effect=_busy_lock),
        patch.object(module, "run_sync") as run_mock,
    ):
        rc = module.main()
    assert rc == 2
    run_mock.assert_not_called()
    assert "probiga.ths.members.run" in capsys.readouterr().err


def test_ths_member_sync_returns_hashed_partial_when_deadline_exceeded(monkeypatch, tmp_path):
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path))
    eng = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE si_trade_calendar (trade_date DATE, trade_status INTEGER)"))
        conn.execute(text("INSERT INTO si_trade_calendar VALUES ('2026-12-28', 1)"))
        conn.execute(text("CREATE TABLE si_concept_constituent_ths (query_type TEXT, query_key TEXT, stock_code TEXT, short_name TEXT, etl_sync_at DATETIME)"))
        conn.execute(text("CREATE TABLE st_scheduled_tasks (id INTEGER PRIMARY KEY, script_path TEXT)"))
        conn.execute(text("CREATE TABLE st_scheduled_task_history (id INTEGER PRIMARY KEY, task_id INTEGER, task_type TEXT, run_at DATETIME, finished_at DATETIME, status TEXT, output TEXT)"))

    catalog = pd.DataFrame([
        {"index_code": "885001", "concept_code": "300001"},
        {"index_code": "885002", "concept_code": "300002"},
    ])
    ticks = iter([100.0, 200.0, 200.0, 200.0])
    monkeypatch.setattr(ths_members, "authoritative_closed_trade_date", lambda _e: "2026-12-28")
    monkeypatch.setattr(ths_members.time, "monotonic", lambda: next(ticks, 200.0))

    res = ths_members.sync_member_partitions(eng, catalog, deadline_seconds=10)
    assert res["status"] == "PARTIAL"
    assert sorted(x["index_code"] for x in res["failed_indices"]) == ["885001", "885002"]
    supplied = res.pop("result_sha256")
    assert supplied == ths_members.result_hash(res)
    eng.dispose()


def test_holding_risk_discipline_rules_and_daily_dedup(monkeypatch):
    # Pure rule checks (S4: -5.0% tight hard stop + +7.5% partial TP unsealed)
    hard = evaluate_holding_risk_discipline_rules(
        stock_code="300115", stock_name="长盈精密", price=25.70, cost_price=28.08, change_pct=-2.1, ma10=26.9,
    )
    assert [h["rule"] for h in hard] == ["HARD_STOP"]

    hard_5 = evaluate_holding_risk_discipline_rules(
        stock_code="300996", stock_name="普联软件", price=10.96, cost_price=11.56, change_pct=-2.5, ma10=11.2,
    )
    assert [h["rule"] for h in hard_5] == ["HARD_STOP"]

    partial_tp = evaluate_holding_risk_discipline_rules(
        stock_code="600843", stock_name="上工申贝", price=7.74, cost_price=7.16, change_pct=3.5, high=7.80, ma5=7.30,
    )
    assert [h["rule"] for h in partial_tp] == ["PARTIAL_TP_75"]

    sealed_zt = evaluate_holding_risk_discipline_rules(
        stock_code="600843", stock_name="上工申贝", price=7.88, cost_price=7.16, change_pct=10.0, high=7.88, ma5=7.30,
    )
    assert all(h["rule"] != "PARTIAL_TP_75" for h in sealed_zt)

    stall = evaluate_holding_risk_discipline_rules(
        stock_code="600843", stock_name="上工申贝", price=7.60, cost_price=7.16, change_pct=1.6, vol_ratio=2.6,
    )
    assert [h["rule"] for h in stall] == ["HIGH_VOL_STALL"]

    prot = evaluate_holding_risk_discipline_rules(
        stock_code="600843", stock_name="上工申贝", price=7.60, cost_price=7.16, change_pct=2.0, high=8.00, ma5=7.30,
    )
    assert [h["rule"] for h in prot] == ["PROFIT_PROTECT"]

    # End-to-end SQLite dedup test
    eng = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE sm_stock_current (stock_code TEXT, price REAL, `change` REAL, change_pct REAL, volume REAL, amount REAL, snapshot_at TEXT)"))
        conn.execute(text("INSERT INTO sm_stock_current VALUES ('300115', 25.70, -0.55, -2.10, 100000, 2.57e8, '2026-12-28 10:15:00')"))
        conn.execute(text("CREATE TABLE sm_stock_kline (stock_code TEXT, trade_date TEXT, k_type INTEGER, adjust_type INTEGER, close REAL, volume REAL, change_pct REAL)"))
        for i in range(1, 12):
            conn.execute(text("INSERT INTO sm_stock_kline VALUES ('300115', :d, 1, 0, 27.5, 50000, 0.5)"), {"d": f"2026-12-{i:02d}"})
        conn.execute(text("CREATE TABLE sm_etf_kline (etf_code TEXT, trade_date TEXT, k_type INTEGER, adjust_type INTEGER, close REAL, volume REAL, change_pct REAL)"))
        conn.execute(text(
            "CREATE TABLE st_intraday_alert_state ("
            "trade_date TEXT, event_key TEXT, cycle INTEGER, event_type TEXT, subject_code TEXT, subject_name TEXT, "
            "direction TEXT, state TEXT, severity INTEGER, hit_count INTEGER, miss_count INTEGER, "
            "first_seen_at TEXT, last_seen_at TEXT, last_sent_state TEXT, last_sent_at TEXT, "
            "cooldown_until TEXT, evidence_hash TEXT, evidence_json TEXT, updated_at TEXT)"
        ))

    monkeypatch.setattr(
        "server.common.battle_chain_delivery.load_merged_real_positions",
        lambda _conn: [{"stock_code": "300115", "short_name": "长盈精密", "cost_price": 28.08, "qty": 4500, "source": "USER_MAIN_PORTFOLIO"}],
    )
    sent_messages: list[str] = []

    def _fake_deliver(_wh, md, **_kw):
        sent_messages.append(md)
        return SimpleNamespace(success=True, delivery_id="d1")

    now_dt = datetime(2026, 12, 28, 10, 15, 0)
    # Shadow mode evaluates but never delivers
    r_shadow = scan_holding_risk_discipline_alerts(
        eng, eng, mode="shadow", now=now_dt, delivery_fn=_fake_deliver, webhook_getter=lambda *_a, **_k: "https://example.invalid",
    )
    assert r_shadow["triggered"] == 1 and r_shadow["delivered"] == 0
    assert not sent_messages

    # First live run delivers once; second live run same day is deduplicated
    r1 = scan_holding_risk_discipline_alerts(
        eng, eng, mode="live", now=now_dt, delivery_fn=_fake_deliver, webhook_getter=lambda *_a, **_k: "https://example.invalid",
    )
    assert r1["delivered"] == 1 and len(sent_messages) == 1
    assert "300115 长盈精密" in sent_messages[0]

    r2 = scan_holding_risk_discipline_alerts(
        eng, eng, mode="live", now=now_dt, delivery_fn=_fake_deliver, webhook_getter=lambda *_a, **_k: "https://example.invalid",
    )
    assert r2["fresh"] == 0 and r2["delivered"] == 0 and len(sent_messages) == 1
    eng.dispose()


def test_eastmoney_daily_deals_parse_split_fills_and_preview_idempotency(monkeypatch):
    # Exact Eastmoney copy-paste format from user's screenshot (includes sort arrow ↓, 委托方向, split fills w/ 成交编号)
    sample = (
        "成交时间↓  证券代码  证券名称  委托方向  成交数量  成交价格  成交金额  成交编号\n"
        "09:53:57  300115  长盈精密  证券买入  100  25.540  2554.00  0106000012868749\n"
        "09:53:56  300115  长盈精密  证券买入  300  25.540  7662.00  0106000012866826\n"
        "09:48:39  600843  上工申贝  证券买入  1400  7.270  10178.00  0000080001211433\n"
        "09:44:52  600152  维科技术  证券卖出  3000  7.110  21330.00  0000070001053796\n"
    ).encode("utf-8")

    records = hot_data._parse_statement_table(sample, "paste.txt")
    parsed = hot_data._parse_statement_records(records, statement_date="2026-12-28")
    assert parsed["mode"] == "trades"
    assert len(parsed["rows"]) == 4
    deals = {r["deal_id"] for r in parsed["rows"]}
    assert deals == {"0106000012868749", "0106000012866826", "0000080001211433", "0000070001053796"}

    # Preview detects existing deal_id duplicate while keeping distinct split fill as new
    monkeypatch.setattr(
        hot_data,
        "_read_sql",
        lambda sql, params=None: [{**parsed["rows"][0], "trans_time": "09:53:57",
                                  "reason": "交割单导入 [deal:0106000012868749]"}],
    )
    prev = hot_data._portfolio_import_statement_sync(sample, "paste.txt", preview=True, statement_date="2026-12-28")
    assert prev["status"] == "ok" and prev["preview"] is True
    assert prev["new_count"] == 3 and prev["duplicate_count"] == 1


def test_etf_real_holdings_diff_and_non_breaking_tri_wallet_nav():
    etf_wallet = {
        "status": "READY",
        "trade_date": "2026-12-28",
        "budget_yuan": 30000.0,
        "est_total_yuan": 28750.0,
        "residual_cash_yuan": 1250.0,
        "items": [
            {"etf_code": "511010", "name": "国债ETF", "close": 115.0, "shares": 100, "est_amount_yuan": 11500.0, "target_yuan": 16500.0, "weight_pct": 55.0},
            {"etf_code": "512890", "name": "红利低波ETF", "close": 1.25, "shares": 5400, "est_amount_yuan": 6750.0, "target_yuan": 6750.0, "weight_pct": 22.5},
            {"etf_code": "518880", "name": "黄金ETF", "close": 9.50, "shares": 600, "est_amount_yuan": 5700.0, "target_yuan": 5700.0, "weight_pct": 19.0},
        ],
    }
    # Case 1: 0 held -> prompts initial build
    diff0 = attach_etf_real_holdings_diff(etf_wallet, [], trade_date="2026-12-28")
    assert diff0["held_total_yuan"] == 0.0
    assert diff0["rebalance_action_due"] is True
    assert diff0["items"][0]["delta_action"] == "买 +100股"

    # Case 2: partially held mid-month vs month-start
    held = [
        {"stock_code": "511010", "qty": 100},
        {"stock_code": "512890", "qty": 5000},
    ]
    diff_mid = attach_etf_real_holdings_diff(etf_wallet, held, trade_date="2026-12-28")
    assert diff_mid["items"][0]["delta_action"] == "已对齐 ✓"
    assert diff_mid["items"][1]["delta_action"] == "买 +400股"
    assert diff_mid["is_month_start_window"] is False
    assert diff_mid["rebalance_action_due"] is False

    diff_start = attach_etf_real_holdings_diff(etf_wallet, held, trade_date="2027-01-02")
    assert diff_start["is_month_start_window"] is True
    assert diff_start["rebalance_action_due"] is True

    # Non-breaking tri_wallet_summary preserves 20-day stock counter
    state = _default_unified_paper_state()
    state["equity_curve"] = [
        {"trade_date": "2026-12-23", "nav": 1.0, "strategy_version": VERIFIED_STRATEGY_VERSION},
        {"trade_date": "2026-12-24", "nav": 1.0, "strategy_version": VERIFIED_STRATEGY_VERSION, "selection_rule_version": "other"},
        {"trade_date": "2026-12-25", "nav": 1.02, "strategy_version": VERIFIED_STRATEGY_VERSION, "selection_rule_version": SELECTION_RULE_VERSION},
        {"trade_date": "2026-12-28", "nav": 1.02, "strategy_version": VERIFIED_STRATEGY_VERSION, "selection_rule_version": SELECTION_RULE_VERSION},
    ]
    state["cash"] = 51000.0
    state["etf_paper_track"] = {"initial_capital": 15000.0, "total_equity": 15150.0, "nav": 1.01, "last_trade_date": "2026-12-28"}
    summary = _summarize_unified_paper_state(state)
    assert summary["verified_validation_days"] == 2
    assert summary["nav"] == 1.02
    assert summary["tri_wallet_summary"]["combined_nav"] == round(0.7 * 1.02 + 0.3 * 1.01, 4)
    assert summary["tri_wallet_summary"]["combined_cum_return_pct"] == 1.7
