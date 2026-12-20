# -*- coding: utf-8 -*-
from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

from sqlalchemy import create_engine, text

from tools.check_mysql_disk_space import (
    CONFIG_KEY,
    _load_dotenv_bom_safe,
    _next_scheduled_run,
    evaluate_disk_runway,
    load_monitor_state,
    render_disk_alert_markdown,
    run_disk_check,
    save_monitor_state,
    send_disk_alert_if_needed,
)


def _weekdays(start: date, count: int) -> list[date]:
    days: list[date] = []
    cur = start
    while len(days) < count:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    return days


def _sqlite_engine():
    engine = create_engine("sqlite:///:memory:", future=True)
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE st_strategy_center_config (
                    strategy_key VARCHAR(40) PRIMARY KEY,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    base_weight REAL NOT NULL DEFAULT 1.0,
                    config_json TEXT,
                    version INTEGER NOT NULL DEFAULT 1,
                    updated_by VARCHAR(80),
                    updated_at DATETIME
                )
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE si_trade_calendar (
                    trade_date DATE PRIMARY KEY,
                    trade_status INTEGER NOT NULL
                )
                """
            )
        )
        for d in _weekdays(date(2026, 12, 1), 60):
            conn.execute(
                text("INSERT INTO si_trade_calendar (trade_date, trade_status) VALUES (:d, 1)"),
                {"d": d.isoformat()},
            )
    return engine


def test_single_snapshot_uses_conservative_fallback_and_notes_it():
    cal = _weekdays(date(2026, 12, 18), 40)
    ev = evaluate_disk_runway(
        [
            {
                "date": "2026-12-20",
                "datadir": r"E:\MySQL84\Data",
                "drive_total_gb": 431.2,
                "drive_used_gb": 415.24,
                "drive_free_gb": 15.96,
                "mysql_total_gb": 293.43,
            }
        ],
        trading_dates=cal,
        fallback_growth_gb=1.0,
    )
    assert ev["growth_source"] == "conservative_fallback"
    assert ev["daily_growth_gb"] == 1.0
    assert ev["remaining_trading_days"] == 16.0
    assert ev["status"] == "OK"
    assert "保守估算" in ev["growth_note"]


def test_measured_growth_thresholds_warning_and_critical():
    cal = _weekdays(date(2026, 12, 14), 40)
    # 3 trading days (Dec 15, 16, 17): free dropped 18.0 -> 14.4 = 3.6 GB => 1.2 GB/td
    # Remaining: 14.4 / 1.2 = 12.0 trading days => WARNING (<15, >=10)
    warn_ev = evaluate_disk_runway(
        [
            {"date": "2026-12-14", "drive_free_gb": 18.0, "drive_total_gb": 431.2, "drive_used_gb": 413.2, "mysql_total_gb": 290.0},
            {"date": "2026-12-17", "drive_free_gb": 14.4, "drive_total_gb": 431.2, "drive_used_gb": 416.8, "mysql_total_gb": 293.5},
        ],
        trading_dates=cal,
    )
    assert warn_ev["growth_source"] == "measured"
    assert warn_ev["measured_trading_days"] == 3
    assert warn_ev["daily_growth_gb"] == 1.2
    assert warn_ev["remaining_trading_days"] == 12.0
    assert warn_ev["status"] == "WARNING"
    md = render_disk_alert_markdown(warn_ev, host_name="WIN-TEST", observed_at="2026-12-17 19:00:00")
    assert "预警通知" in md
    assert warn_ev["estimated_full_date"] in md
    assert "14.40 GB" in md

    # Drop further to 9.6 GB => 9.6 / 1.2 = 8.0 trading days => CRITICAL (<10)
    crit_ev = evaluate_disk_runway(
        [
            {"date": "2026-12-14", "drive_free_gb": 18.0, "drive_total_gb": 431.2, "drive_used_gb": 413.2, "mysql_total_gb": 290.0},
            {"date": "2026-12-18", "drive_free_gb": 9.6, "drive_total_gb": 431.2, "drive_used_gb": 421.6, "mysql_total_gb": 298.4},
        ],
        trading_dates=cal,
    )
    assert crit_ev["status"] == "CRITICAL"
    assert crit_ev["remaining_trading_days"] < 10.0
    md_crit = render_disk_alert_markdown(crit_ev, host_name="WIN-TEST", observed_at="2026-12-18 19:00:00")
    assert "紧急告警" in md_crit


def test_persist_and_alert_delivery_uses_collection_alert_with_briefing_fallback(monkeypatch, tmp_path: Path):
    engine = _sqlite_engine()
    sent: list[dict] = []

    def fake_get_webhook(kind: str = "default", required: bool = False) -> str:
        return "https://example.invalid/briefing" if kind == "briefing" else ""

    def fake_deliver(webhook, message, **kwargs):
        sent.append({"webhook_kind": kwargs["webhook_kind"], "key": kwargs["idempotency_key"], "message": message})
        return SimpleNamespace(delivery_id="deliv-1", idempotent_replay=False)

    monkeypatch.setattr("server.common.config.get_wecom_webhook", fake_get_webhook)
    monkeypatch.setattr("integrations.wecom.delivery.deliver_markdown", fake_deliver)
    monkeypatch.setattr(
        "tools.check_mysql_disk_space.collect_disk_usage",
        lambda datadir: {
            "datadir": datadir,
            "probe_path": datadir,
            "drive_total_gb": 431.2,
            "drive_used_gb": 422.2,
            "drive_free_gb": 9.0,
            "drives": {"E": {"total_gb": 431.2, "used_gb": 422.2, "free_gb": 9.0}},
        },
    )

    receipt = tmp_path / "disk.json"
    report = run_disk_check(
        engine,
        datadir=r"E:\MySQL84\Data",
        receipt_path=receipt,
        now_dt=datetime(2026, 12, 20, 19, 0, 0),
    )
    assert report["status"] == "CRITICAL"
    assert report["notification"]["status"] == "DELIVERED"
    assert report["notification"]["webhook_kind"] == "briefing"
    assert len(sent) == 1
    assert sent[0]["key"] == "mysql-disk-alert:2026-12-20:critical"
    assert receipt.is_file()

    state = load_monitor_state(engine)
    assert len(state["snapshots"]) == 1
    assert state["latest"]["status"] == "CRITICAL"

    # When OK, no notification is sent.
    ok_res = send_disk_alert_if_needed(
        engine,
        {**report, "status": "OK"},
        host_name="WIN-TEST",
        observed_at="2026-12-20 19:00:00",
    )
    assert ok_res["status"] == "NOT_NEEDED"
    assert len(sent) == 1

    # Updating state increments version cleanly.
    save_monitor_state(engine, state)
    with engine.connect() as conn:
        ver = conn.execute(
            text("SELECT version FROM st_strategy_center_config WHERE strategy_key = :k"),
            {"k": CONFIG_KEY},
        ).scalar()
    assert ver == 2


def test_bom_dotenv_and_schedule_slot(monkeypatch, tmp_path: Path):
    env_file = tmp_path / ".env"
    env_file.write_bytes(b"\xef\xbb\xbfTEST_DISK_MON_KEY=hello_world\n")
    monkeypatch.delenv("TEST_DISK_MON_KEY", raising=False)
    _load_dotenv_bom_safe(env_file)
    import os
    assert os.environ.get("TEST_DISK_MON_KEY") == "hello_world"

    nxt1 = _next_scheduled_run(datetime(2026, 12, 20, 8, 30, 0), ["08:40", "19:00"])
    assert nxt1 == datetime(2026, 12, 20, 8, 40, 0)
    nxt2 = _next_scheduled_run(datetime(2026, 12, 20, 19, 5, 0), ["08:40", "19:00"])
    assert nxt2 == datetime(2026, 12, 21, 8, 40, 0)
