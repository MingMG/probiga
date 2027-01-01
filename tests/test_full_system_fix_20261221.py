# -*- coding: utf-8 -*-
"""Comprehensive regression tests for all 8 items of the 2026-12-21 full-system fix plan."""
from __future__ import annotations

from tests.test_unified_paper_causality import freeze_paper, review, seed_paper_minutes

from datetime import datetime
import hashlib
import json
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, text

from server.api.routers.hot_data import _parse_statement_records, _parse_statement_table
from server.common.analysis_pool_receipt import (
    PRELIMINARY_ANALYSIS_SNAPSHOT_MAX_BYTES,
    _PRELIMINARY_RECONSTRUCTION_ENCODING,
    build_preliminary_analysis_snapshot,
    decode_preliminary_analysis_snapshot,
)
from server.common.battle_chain_delivery import (
    _compute_weighted_holdings_pnl,
    build_cool_off_guard,
    load_merged_real_positions,
)
from server.common.etf_kline_sync import is_etf_code, sync_portfolio_etf_klines
from server.common.scheduler_validation import scheduler_output_status
from server.engine.daily_ops_log import (
    build_daily_ops_log,
    build_system_ops_health_summary,
    sanitize_log_summary,
)
from server.engine.gj_live_broker import KEY_ORDERS, KEY_SNAPSHOT, UNIFIED_SIGNAL_AUTO_ORDER_FROZEN, _kv_set
from server.engine.solo_risk_guard import (
    get_unified_paper_ledger_summary,
    sync_unified_paper_ledger,
)


def _make_sqlite_engine():
    eng = create_engine("sqlite:///:memory:", future=True)
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_strategy_center_config (
                strategy_key VARCHAR(120) PRIMARY KEY,
                enabled INTEGER DEFAULT 0,
                base_weight REAL DEFAULT 0,
                config_json TEXT,
                version INTEGER DEFAULT 1,
                updated_by VARCHAR(80),
                updated_at TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_user_portfolio (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                stock_code VARCHAR(16),
                short_name VARCHAR(64),
                cost_price REAL,
                shares INTEGER,
                is_holding INTEGER DEFAULT 1,
                sort_order INTEGER DEFAULT 0
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_snapshot (
                stock_code VARCHAR(16) PRIMARY KEY,
                short_name VARCHAR(64),
                industry VARCHAR(64),
                price REAL,
                is_holding INTEGER DEFAULT 0
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code VARCHAR(16),
                trade_date VARCHAR(10),
                k_type INTEGER DEFAULT 1,
                adjust_type INTEGER DEFAULT 0,
                open REAL,
                high REAL,
                low REAL,
                close REAL,
                volume REAL,
                amount REAL,
                change_pct REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_etf_kline (
                etf_code VARCHAR(16),
                short_name VARCHAR(64),
                trade_time VARCHAR(20),
                trade_date VARCHAR(10),
                k_type INTEGER DEFAULT 1,
                adjust_type INTEGER DEFAULT 0,
                open REAL,
                close REAL,
                high REAL,
                low REAL,
                volume REAL,
                amount REAL,
                pre_close REAL,
                `change` REAL,
                change_pct REAL,
                data_source VARCHAR(64),
                validation_source VARCHAR(64),
                validation_status VARCHAR(32),
                validation_checked_at TEXT,
                received_at TEXT,
                batch_id VARCHAR(64),
                data_version INTEGER,
                quality_status VARCHAR(16),
                permission_status VARCHAR(32)
            )
        """))
        conn.execute(text("""
            CREATE TABLE si_etf_code (
                etf_code VARCHAR(16) PRIMARY KEY,
                short_name VARCHAR(64),
                exchange VARCHAR(8),
                asset_class VARCHAR(32),
                last_trade_date VARCHAR(10),
                status VARCHAR(16),
                primary_source VARCHAR(64),
                validation_source VARCHAR(64),
                sync_status VARCHAR(32),
                updated_at TEXT,
                created_at TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_scheduled_tasks (
                id INTEGER PRIMARY KEY,
                task_name VARCHAR(128),
                task_type VARCHAR(64),
                enabled INTEGER DEFAULT 1,
                cron_time VARCHAR(16),
                last_run_at TEXT,
                last_run_status VARCHAR(32),
                last_run_duration INTEGER,
                last_run_output TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_scheduled_task_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id INTEGER,
                task_name VARCHAR(128),
                task_type VARCHAR(64),
                run_at TEXT,
                finished_at TEXT,
                status VARCHAR(32),
                duration INTEGER,
                exit_code INTEGER,
                output TEXT,
                host_name VARCHAR(64),
                scheduler_instance_id VARCHAR(64)
            )
        """))
    return eng


# ---------------------------------------------------------------------------
# Item 1: Merged real holdings + weighted cool_off_guard (small account no lock)
# ---------------------------------------------------------------------------
def test_item1_weighted_cool_off_guard_and_single_exit_stop():
    eng = _make_sqlite_engine()
    with eng.begin() as conn:
        # 235k main portfolio slightly down (-0.7%)
        conn.execute(text("""
            INSERT INTO st_user_portfolio (stock_code, short_name, cost_price, shares, is_holding, sort_order)
            VALUES
              ('300115', '长盈精密', 28.02, 5200, 1, 0),
              ('603667', '五洲新春', 64.511, 1400, 1, 1),
              ('562500', '机器人ETF华夏', 0.909, 800, 1, 2)
        """))
        conn.execute(text("""
            INSERT INTO sm_stock_kline (stock_code, trade_date, open, high, low, close, volume, amount, change_pct)
            VALUES
              ('300115', '2026-12-21', 27.9, 28.1, 27.7, 27.82, 100000, 2.8e8, -0.5),
              ('603667', '2026-12-21', 64.2, 64.6, 63.8, 64.06, 50000, 3.2e8, -0.4)
        """))
        conn.execute(text("""
            INSERT INTO sm_etf_kline (etf_code, short_name, trade_date, k_type, adjust_type, open, close, high, low, volume, amount, change_pct)
            VALUES
              ('562500', '机器人ETF华夏', '2026-12-21', 1, 0, 0.905, 0.903, 0.910, 0.900, 500000, 4.5e7, -0.66),
              ('588000', '科创50ETF华夏', '2026-12-21', 1, 0, 1.420, 1.416, 1.430, 1.410, 900000, 1.2e8, -0.28)
        """))
        # Tiny 850-yuan Guojin QMT account down -19.28%
        _kv_set(conn, KEY_SNAPSHOT, {
            "total_asset": 871.5,
            "positions": [{
                "stock_code": "588000",
                "stock_name": "科创50ETF华夏",
                "qty": 600,
                "avg_price": 1.754,
                "market_value": 849.6,
                "pnl_pct": -19.28,
            }],
        })
        _kv_set(conn, KEY_ORDERS, [])

    with eng.connect() as conn:
        merged = load_merged_real_positions(conn)
    assert len(merged) == 4
    sources = {(m["stock_code"], m["source"]) for m in merged}
    assert ("300115", "USER_MAIN_PORTFOLIO") in sources
    assert ("603667", "USER_MAIN_PORTFOLIO") in sources
    assert ("562500", "USER_MAIN_PORTFOLIO") in sources
    assert ("588000", "GUOJIN_REAL") in sources

    guard = build_cool_off_guard(eng, trade_date="2026-12-21")
    assert guard["triggered"] is False
    assert guard["cap_pct"] is None
    assert guard["floating_pnl_pct"] is not None
    assert -1.5 < guard["floating_pnl_pct"] < 0.0
    # 588000 still flagged individually as EXIT_STOP
    stop_codes = {s["stock_code"]: s["verdict"] for s in guard["single_stop_alerts"]}
    assert stop_codes.get("588000") == "EXIT_STOP"

    # Tiny leftover test residue alone (¥1,052 cost -> ¥774 mv, -¥278 = -0.56% of 5w account)
    # must NOT false-lock the whole 5w cockpit to 10%/5%, while still flagging 588000 as EXIT_STOP!
    tiny_guard = build_cool_off_guard(
        eng,
        holdings=[{"stock_code": "588000", "stock_name": "科创50ETF", "source": "GUOJIN_REAL", "cost_price": 1.754, "close": 1.29, "qty": 600, "market_value": 774.0, "pnl_pct": -26.45}],
        trade_date="2026-12-31",
    )
    assert tiny_guard["triggered"] is False
    assert tiny_guard["account_drawdown_pct"] == -0.56
    assert tiny_guard["single_stop_alerts"][0]["stock_code"] == "588000"

    # Genuine >=8% account drawdown (¥45,000 cost -> ¥40,500 mv, -¥4,500 = -9.0% of 5w account) MUST still trigger!
    real_dd_guard = build_cool_off_guard(
        eng,
        holdings=[{"stock_code": "600100", "stock_name": "重仓亏", "source": "GUOJIN_REAL", "cost_price": 10.0, "close": 9.0, "qty": 4500, "market_value": 40500.0, "pnl_pct": -10.0}],
        trade_date="2026-12-31",
    )
    assert real_dd_guard["triggered"] is True and real_dd_guard["cap_pct"] == 10 and real_dd_guard["account_drawdown_pct"] == -9.0


# ---------------------------------------------------------------------------
# Item 2: Unified four-lane automatic simulation paper ledger (SIMULATION_ONLY)
# ---------------------------------------------------------------------------
def test_item2_unified_paper_ledger_entry_mtm_stop_and_safety():
    assert UNIFIED_SIGNAL_AUTO_ORDER_FROZEN is True
    eng = _make_sqlite_engine()

    # Day 1 18:15 review MUST NOT open new positions prematurely
    truth_d1 = {"trade_date": "2026-12-17", "applicable_trade_date": "2026-12-18", "no_trade_gate": {"no_trade": False}, "metrics": {"return_median_pct": 0.6}}
    pool_d1 = {
        "trade_date": "2026-12-17",
        "execution_date": "2026-12-18",
        "flat_items": [{
            "stock_code": "300115",
            "stock_name": "长盈精密",
            "lane": "swing",
            "lane_name": "波段低吸",
            "style_bucket": "STEADY",
            "style_bucket_label": "🛡️ 稳健趋势",
            "close": 27.50,
            "auction_open": 28.00,
            "hard_stop_price": 26.50,
            "take_profit_1": 31.00,
            "auction_status": "EXECUTABLE",
        }],
    }
    caps_d1 = {"effective_position_cap_pct": 40, "effective_single_cap_pct": 20}
    s_rev0 = sync_unified_paper_ledger(eng, market_truth=truth_d1, action_pool=pool_d1, effective_caps=caps_d1, mode="review")
    assert s_rev0["open_positions_count"] == 0

    # Day 1 freezes a budget. Only the later minute can be modeled as a purchase.
    seed_paper_minutes(eng, {("300115", "2026-12-18"): (27.5, [28])})
    s1 = freeze_paper(eng, market_truth=truth_d1, action_pool=pool_d1, effective_caps=caps_d1, mode="auction")
    assert s1["mode"] == "SIMULATION_ONLY"
    assert s1["automatic_real_order_submission"] is False
    assert s1["real_order_authority"] is False
    assert not s1["open_positions"] and len(s1["pending_orders"]) == 1
    s1 = review(eng, "2026-12-18")
    assert s1["open_positions_count"] == 1
    assert s1["open_positions"][0]["stock_code"] == "300115"
    assert s1["open_positions"][0]["entry_price"] == 28.00
    assert s1["open_positions"][0]["entry_mode"] == "qmt_minute_0931"
    assert s1["open_positions"][0]["shares"] == 300  # 20% of 50,000

    # Day 2: Mark-to-market upward (close=29.40, low=27.50 > stop, high=29.60 < tp)
    with eng.begin() as conn:
        conn.execute(text("""
            INSERT INTO sm_stock_kline (stock_code, trade_date, open, high, low, close, volume, amount, change_pct)
            VALUES ('300115', '2026-12-21', 28.20, 29.60, 27.50, 29.40, 100000, 2.9e8, 5.0)
        """))
    seed_paper_minutes(eng, {("300115", "2026-12-21"): (28, [28.20, 29.40])})
    truth_d2 = {"trade_date": "2026-12-21", "no_trade_gate": {"no_trade": False}, "metrics": {"return_median_pct": 0.8}}
    s2 = sync_unified_paper_ledger(eng, market_truth=truth_d2, action_pool={"trade_date": "2026-12-21", "flat_items": []}, effective_caps=caps_d1, mode="review")
    assert s2["open_positions_count"] == 1
    assert s2["open_positions"][0]["latest_price"] == 29.40
    assert s2["open_positions"][0]["unrealized_pnl_pct"] == 5.0
    assert s2["nav"] > 1.0

    # Day 3: Stop-loss breached (low=26.10 <= 26.50) -> auto paper exit & NAV updated
    with eng.begin() as conn:
        conn.execute(text("""
            INSERT INTO sm_stock_kline (stock_code, trade_date, open, high, low, close, volume, amount, change_pct)
            VALUES ('300115', '2026-12-22', 27.00, 27.10, 26.10, 26.20, 120000, 3.1e8, -10.8)
        """))
    seed_paper_minutes(eng, {("300115", "2026-12-22"): (29.40, [27, 26.10, 26.20])})
    truth_d3 = {"trade_date": "2026-12-22", "no_trade_gate": {"no_trade": True}, "metrics": {"return_median_pct": -1.4}}
    s3 = sync_unified_paper_ledger(eng, market_truth=truth_d3, action_pool={"trade_date": "2026-12-22", "flat_items": []}, effective_caps={"effective_position_cap_pct": 0, "effective_single_cap_pct": 0}, mode="review")
    assert s3["open_positions_count"] == 0
    assert s3["closed_trades_count"] == 1
    assert s3["recent_closed_trades"][0]["exit_reason"] == "STOP_LOSS"
    assert s3["recent_closed_trades"][0]["exit_price"] == 26.20
    assert s3["cash_defense_days"] == 0
    assert s3["nav"] < 1.0
    assert s3["max_drawdown_pct"] > 0.0

    with eng.connect() as conn:
        readback = get_unified_paper_ledger_summary(conn)
    assert readback["last_trade_date"] == "2026-12-22"
    assert readback["closed_trades_count"] == 1


# ---------------------------------------------------------------------------
# Item 3: ETF kline sync helper (588000 / 562500)
# ---------------------------------------------------------------------------
def test_item3_etf_code_detection():
    assert is_etf_code("588000") is True
    assert is_etf_code("562500") is True
    assert is_etf_code("159915") is True
    assert is_etf_code("300115") is False
    assert is_etf_code("603667") is False


# ---------------------------------------------------------------------------
# Item 4: Broker statement header compatibility + non-trade skip + 股份余额
# ---------------------------------------------------------------------------
def test_item4_broker_statement_headers_and_share_balance():
    tsv = "\n".join([
        "发生日期\t发生时间\t证券代码\t证券名称\t交易类别\t成交数量\t成交均价\t发生金额\t股份余额\t手续费\t印花税",
        "20261215\t09:35:12\t300115\t长盈精密\t证券买入\t1000\t28.10\t28100.00\t5200\t5.00\t0.00",
        "20261216\t10:15:00\t\t\t利息归本\t0\t0\t12.34\t0\t0\t0",
        "20261216\t10:20:00\t\t\t银行转证券\t0\t0\t50000.00\t0\t0\t0",
        "20261218\t14:22:05\t603667\t五洲新春\t证券卖出\t200\t65.00\t13000.00\t1400\t5.00\t6.50",
        "20261218\t14:50:00\t562500\t机器人ETF华夏\t证券买入\t800\t0.909\t727.20\t800\t0.50\t0.00",
    ]).encode("utf-8")
    records = _parse_statement_table(tsv, "broker_export.xls")
    parsed = _parse_statement_records(records)
    assert parsed["mode"] == "trades"
    assert parsed["skipped_non_trade"] == 2
    assert parsed["has_balance_col"] is True
    assert len(parsed["rows"]) == 3
    by_code = {r["stock_code"]: r for r in parsed["rows"]}
    assert by_code["300115"]["trans_type"] == "buy"
    assert by_code["300115"]["price"] == 28.10
    assert by_code["300115"]["trans_date"] == "2026-12-15"
    assert by_code["300115"]["trans_time"] == "09:35"
    assert by_code["300115"]["post_balance"] == 5200
    assert by_code["603667"]["trans_type"] == "sell"
    assert by_code["603667"]["post_balance"] == 1400
    assert by_code["562500"]["post_balance"] == 800


# ---------------------------------------------------------------------------
# Item 5: Legitimate skipped runs for Task 148 & Task 140 -> "skipped"
# ---------------------------------------------------------------------------
def test_item5_scheduler_recognizes_legitimate_skips_for_148_and_140():
    t148 = {"task_type": "battle_chain_weekly", "script_path": "tools/run_battle_chain.py"}
    out148 = json.dumps({"status": "SKIPPED", "window": "weekly", "reason": "not_weekly_close_day:2026-12-21"})
    assert scheduler_output_status(t148, out148, return_code=0) == "skipped"
    assert scheduler_output_status(t148, out148, return_code=1) == "failed"

    t140 = {"task_type": "intraday_market_alert", "script_path": "tools/run_intraday_market_alert.py"}
    out140 = json.dumps({
        "status": "skipped",
        "reason": "outside_intraday_window",
        "mode": "live",
        "pattern_theme_close": {"status": "already_sent", "phase": "close", "trade_date": "2026-12-21", "delivered": 0},
    })
    assert scheduler_output_status(t140, out140, return_code=0) == "skipped"
    # Unknown reason still fails closed
    bad140 = json.dumps({"status": "skipped", "reason": "arbitrary_unknown_reason", "mode": "live"})
    assert scheduler_output_status(t140, bad140, return_code=0) == "failed"


# ---------------------------------------------------------------------------
# Item 6: Task 101 preliminary snapshot lossless provenance compaction
# ---------------------------------------------------------------------------
def test_item6_preliminary_snapshot_compacts_shared_provenance_losslessly():
    # Build a realistic >80KB shared pit_reconstruction_provenance object (matching production ~85KB)
    core_proof = {
        "schema": "probiga.qmt-announcement-historical-reconstruction.v2",
        "mode": "HISTORICAL_RECONSTRUCTION",
        "target_trade_date": "2026-12-21",
        "provider": "cninfo.announcement",
        "source": "cninfo.announcement",
        "reconstructed_at": "2026-12-21T21:10:00",
        "known_at": "2026-12-21T21:10:00",
        "automatic_real_order_submission": False,
        "real_order_authority": False,
        "authority": {"batch_ids": [f"batch_{i:04d}_{'a'*64}" for i in range(1100)]},
    }
    digest = hashlib.sha256(
        json.dumps(core_proof, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    proof = {**core_proof, "reconstruction_sha256": digest}
    assert len(json.dumps(proof, ensure_ascii=False).encode("utf-8")) > 65536

    analysis_rows = []
    scored_rows = []
    for i in range(1, 201):
        code = f"{i:06d}"
        detail = json.dumps({
            "notice_count_14d": i % 7,
            "event_coverage_id": float("nan"),  # matches legacy pandas NaN inside production event_risk_detail
            "pit_reconstruction_mode": proof["mode"],
            "pit_reconstruction_sha256": digest,
            "pit_reconstructed_at": proof["reconstructed_at"],
            "pit_reconstruction_provenance": proof,
        }, ensure_ascii=False)
        analysis_rows.append({"stock_code": code, "ai_score": 65.0 + (i % 20), "event_risk_detail": detail})
        scored_rows.append({
            "stock_code": code,
            "ai_score": 65.0 + (i % 20),
            "event_risk_detail": detail,
            "pit_reconstruction_mode": proof["mode"],
            "pit_reconstruction_sha256": digest,
            "pit_reconstructed_at": proof["reconstructed_at"],
            "pit_reconstruction_provenance": proof,
        })
    candidate_rows = scored_rows[:20]

    envelope = build_preliminary_analysis_snapshot(
        analysis_rows=analysis_rows,
        candidate_rows=candidate_rows,
        scored_rows=scored_rows,
        market_mood_score=55.0,
        flow_date="2026-12-21",
        hot_date="2026-12-21",
    )
    assert envelope["encoding"] == _PRELIMINARY_RECONSTRUCTION_ENCODING
    assert len(envelope["payload_base64"]) < PRELIMINARY_ANALYSIS_SNAPSHOT_MAX_BYTES
    # Dramatically smaller than uncompressed 200 * 35KB = ~7MB
    assert len(envelope["payload_base64"]) < 100_000

    decoded = decode_preliminary_analysis_snapshot(envelope)
    assert len(decoded["analysis_rows"]) == 200
    assert len(decoded["scored_rows"]) == 200
    assert len(decoded["candidate_rows"]) == 20
    assert decoded["analysis_rows"][0]["event_risk_detail"] == analysis_rows[0]["event_risk_detail"]
    assert decoded["scored_rows"][0]["pit_reconstruction_provenance"] == proof
    assert decoded["candidate_rows"][0]["pit_reconstruction_provenance"] == proof


# ---------------------------------------------------------------------------
# Item 8: Daily ops log + secret redaction + stuck running detection
# ---------------------------------------------------------------------------
def test_item8_daily_ops_log_checklist_redaction_and_stuck():
    # Sanitization must strip credentials/MYSQL_URL/tokens
    dirty = "Error connecting mysql+pymysql://root:SuperSecret123@10.0.0.1:3306/probiga token=abc999 Bearer xyz.123"
    clean = sanitize_log_summary(dirty)
    assert "SuperSecret123" not in clean
    assert "abc999" not in clean
    assert "xyz.123" not in clean
    assert "***REDACTED***" in clean

    eng = _make_sqlite_engine()
    with eng.begin() as conn:
        conn.execute(text("""
            INSERT INTO st_scheduled_tasks (id, task_name, task_type, enabled, cron_time, last_run_at, last_run_status)
            VALUES
              (150, '主推荐池盘前刷新(08:30)', 'recommend_premarket_refresh', 1, '08:30', '2026-12-21 08:30:10', 'success'),
              (29, 'A股早报推送', 'news_daily', 1, '08:45', '2026-12-21 08:45:20', 'success'),
              (111, '国金QMT本地缓存股票日线发布', 'qmt_stock_daily_canonical', 1, '15:45', '2026-12-21 15:48:00', 'success'),
              (75, '盘中资金流快照（2分钟）', 'intraday_capital_flow_fast', 1, '09:30', '2026-12-21 14:58:00', 'failed'),
              (37, '盘后快速分析推荐', 'analysis_fast', 1, '22:20', '2026-12-21 21:00:00', 'running')
        """))
        conn.execute(text("""
            INSERT INTO st_scheduled_task_history (task_id, task_name, task_type, run_at, finished_at, status, duration, exit_code, output, host_name, scheduler_instance_id)
            VALUES
              (150, '主推荐池盘前刷新(08:30)', 'recommend_premarket_refresh', '2026-12-21 08:30:01', '2026-12-21 08:30:10', 'success', 9, 0, '{"status":"ok"}', 'probiga-db', 'probiga-db-1'),
              (29, 'A股早报推送', 'news_daily', '2026-12-21 08:45:01', '2026-12-21 08:45:20', 'success', 19, 0, '{"status":"ok"}', 'probiga-db', 'probiga-db-1'),
              (111, '国金QMT本地缓存股票日线发布', 'qmt_stock_daily_canonical', '2026-12-21 15:45:00', '2026-12-21 15:48:00', 'success', 180, 0, '{"status":"PASS"}', 'WIN-20260322RGF', 'WIN-1'),
              (75, '盘中资金流快照（2分钟）', 'intraday_capital_flow_fast', '2026-12-21 14:56:00', '2026-12-21 14:56:05', 'failed', 5, 1, '{"error":"RemoteDisconnected mysql+pymysql://u:p@host/db"}', 'probiga-db', 'probiga-db-1'),
              (75, '盘中资金流快照（2分钟）', 'intraday_capital_flow_fast', '2026-12-21 14:58:00', '2026-12-21 14:58:05', 'failed', 5, 1, '{"error":"RemoteDisconnected"}', 'probiga-db', 'probiga-db-1'),
              (37, '盘后快速分析推荐', 'analysis_fast', '2026-12-21 21:00:00', NULL, 'running', NULL, NULL, '{}', 'probiga-db', 'probiga-db-1')
        """))

    now = datetime(2026, 12, 21, 22, 0, 0)
    ops = build_daily_ops_log(eng, target_date="2026-12-21", now=now, stuck_threshold_minutes=30)
    assert ops["status"] == "ok"
    assert ops["date"] == "2026-12-21"
    assert ops["summary"]["counts"]["success"] == 3
    assert ops["summary"]["counts"]["failed"] == 2
    assert ops["summary"]["counts"]["running"] == 1
    assert ops["summary"]["stuck_running_count"] == 1
    assert ops["stuck_running"][0]["task_id"] == 37
    assert ops["stuck_running"][0]["elapsed_minutes"] == 60.0
    assert ops["anomalies"][0]["task_id"] == 75
    assert ops["anomalies"][0]["count"] == 2
    assert "u:p@host" not in ops["anomalies"][0]["summary"]

    chk_map = {c["key"]: c["status"] for c in ops["key_pipeline_checklist"]}
    assert chk_map["premarket_refresh"] == "PASS"
    assert chk_map["early_briefing"] == "PASS"
    assert chk_map["daily_kline_111"] == "PASS"
    assert chk_map["auction_confirm"] == "MISSED"

    health = build_system_ops_health_summary(eng, target_date="2026-12-21", now=now)
    assert health["failed_task_count"] == 1
    assert health["stuck_running_count"] == 1
    assert health["status"] == "DEGRADED"
