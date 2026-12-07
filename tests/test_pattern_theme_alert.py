from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from biz.intraday_alert import core as alert_core
from server.common import pattern_theme_alert as pta


def _sqlite_engine():
    return create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )


def _setup_tables(eng) -> None:
    with eng.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INT)")
        conn.exec_driver_sql("CREATE TABLE si_all_code (stock_code TEXT, short_name TEXT)")
        conn.exec_driver_sql(
            "CREATE TABLE si_industry_sw (stock_code TEXT, industry_name TEXT, industry_type TEXT)"
        )
        conn.exec_driver_sql("CREATE TABLE sm_index_kline (index_code TEXT, trade_date TEXT)")
        conn.exec_driver_sql(
            "CREATE TABLE sm_stock_kline ("
            "stock_code TEXT, trade_date TEXT, k_type INT, adjust_type INT, "
            "open REAL, high REAL, low REAL, close REAL, change_pct REAL, "
            "volume REAL, amount REAL, turnover_ratio REAL)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE sm_stock_capital_flow_daily (stock_code TEXT, trade_date TEXT, main_net_inflow REAL)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE sm_stock_current ("
            "stock_code TEXT, short_name TEXT, price REAL, change_pct REAL, "
            "volume REAL, amount REAL, snapshot_at TEXT)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE st_intraday_alert_state ("
            "trade_date TEXT NOT NULL, event_key TEXT NOT NULL, cycle INT NOT NULL DEFAULT 1, "
            "event_type TEXT NOT NULL, subject_code TEXT NOT NULL, subject_name TEXT NOT NULL, "
            "direction TEXT NOT NULL, state TEXT NOT NULL, severity INT NOT NULL DEFAULT 0, "
            "hit_count INT NOT NULL DEFAULT 0, miss_count INT NOT NULL DEFAULT 0, "
            "first_seen_at TEXT NOT NULL, last_seen_at TEXT NOT NULL, "
            "last_sent_state TEXT NULL, last_sent_at TEXT NULL, cooldown_until TEXT NULL, "
            "evidence_hash TEXT NOT NULL, evidence_json TEXT NOT NULL, updated_at TEXT NOT NULL, "
            "PRIMARY KEY (trade_date, event_key))"
        )


def _seed_market_fixture(eng, *, today_str: str = "2026-12-07") -> tuple[str, str]:
    """Seed 65 trading days ending at d1 (before today_str) with:
    - 300641: depressed low base -> d1 multi-MA volume breakout
    - 旧主线 (IT服务): already ignited on d1 (3 stocks >=5% & >=5亿, sum >=30亿)
    - 新主线 (通信设备): quiet on d1/d2, ready to ignite on today_str
    """
    base = date(2026, 9, 1)
    days: list[str] = []
    cur = base
    while len(days) < 65:
        if cur.weekday() < 5 and cur.isoformat() < today_str:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    d2, d1 = days[-2], days[-1]

    with eng.begin() as conn:
        for d in days + [today_str]:
            conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": d})
        for d in days:
            conn.execute(text("INSERT INTO sm_index_kline VALUES ('000001', :d)"), {"d": d})

        # Seed 300641 bottom breakout on d1 after 64 days of bearish drift
        conn.execute(text("INSERT INTO si_all_code VALUES ('300641', '正丹股份')"))
        conn.execute(text("INSERT INTO si_industry_sw VALUES ('300641', '化学制品', '申万二级')"))
        for idx, d in enumerate(days):
            if idx < len(days) - 1:
                px = 14.5 - idx * 0.055  # drifts down from 14.5 to ~11.0
                conn.execute(
                    text("INSERT INTO sm_stock_kline VALUES ('300641',:d,1,0,:o,:h,:l,:c,-0.3,4000000,45000000,1.2)"),
                    {"d": d, "o": px + 0.05, "h": px + 0.12, "l": px - 0.10, "c": px},
                )
            else:
                # d1: massive volume multi-MA breakout (+16%, 4.5x avg vol)
                conn.execute(
                    text(
                        "INSERT INTO sm_stock_kline VALUES "
                        "('300641',:d,1,0,11.10,12.90,11.05,12.90,16.2,18000000,220000000,5.8)"
                    ),
                    {"d": d},
                )

        # Seed 旧主线 (IT服务) already ignited on d1
        old_stocks = [("002261", "拓维信息"), ("000034", "神州数码"), ("300339", "润和软件")]
        for code, name in old_stocks:
            conn.execute(text("INSERT INTO si_all_code VALUES (:c, :n)"), {"c": code, "n": name})
            conn.execute(text("INSERT INTO si_industry_sw VALUES (:c, 'IT服务', '申万二级')"), {"c": code})
            conn.execute(
                text(
                    "INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,20.0,21.5,19.8,21.4,7.5,60000000,1200000000,6.0)"
                ),
                {"c": code, "d": d1},
            )
            conn.execute(
                text(
                    "INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,19.5,20.0,19.4,19.9,0.5,20000000,400000000,2.0)"
                ),
                {"c": code, "d": d2},
            )

        # Seed 新主线 (通信设备) quiet on d1/d2 (6 stocks so we can test +3 escalation!)
        new_stocks = [
            ("300570", "太辰光"),
            ("688027", "国盾量子"),
            ("002281", "光迅科技"),
            ("300308", "中际旭创"),
            ("300502", "新易盛"),
            ("300394", "天孚通信"),
        ]
        for code, name in new_stocks:
            conn.execute(text("INSERT INTO si_all_code VALUES (:c, :n)"), {"c": code, "n": name})
            conn.execute(text("INSERT INTO si_industry_sw VALUES (:c, '通信设备', '申万二级')"), {"c": code})
            for d in (d1, d2):
                conn.execute(
                    text(
                        "INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,30.0,30.4,29.8,30.1,0.4,5000000,150000000,1.0)"
                    ),
                    {"c": code, "d": d},
                )

    return d2, d1


def test_intraday_theme_ignition_and_bottom_probe_throttle_dedup_escalation():
    eng = _sqlite_engine()
    _setup_tables(eng)
    _seed_market_fixture(eng, today_str="2026-12-07")

    # Populate today's live sm_stock_current at 10:15:
    # - 300641 volume surge (+1.8x yesterday amount), price 13.45 (> d1 midpoint 12.00)
    # - 通信设备 (NEW Day-1 theme): 3 stocks >= 5% and >= 5亿 (sum 25亿 >= 10亿 intraday threshold)
    # - IT服务 (OLD theme from d1): 3 stocks still strong -> must NOT trigger Day-1 new alert
    with eng.begin() as conn:
        live = [
            ("300641", "正丹股份", 13.45, 4.26, 320000, 420000000.0, "2026-12-07 10:14:30"),
            ("300570", "太辰光", 33.20, 10.30, 300000, 950000000.0, "2026-12-07 10:14:30"),
            ("688027", "国盾量子", 32.50, 8.00, 260000, 850000000.0, "2026-12-07 10:14:30"),
            ("002281", "光迅科技", 31.90, 6.00, 220000, 700000000.0, "2026-12-07 10:14:30"),
            ("002261", "拓维信息", 22.80, 6.50, 400000, 900000000.0, "2026-12-07 10:14:30"),
            ("000034", "神州数码", 22.60, 5.60, 350000, 800000000.0, "2026-12-07 10:14:30"),
            ("300339", "润和软件", 22.50, 5.20, 320000, 720000000.0, "2026-12-07 10:14:30"),
        ]
        for row in live:
            conn.execute(
                text("INSERT INTO sm_stock_current VALUES (:c,:n,:p,:chg,:v,:a,:t)"),
                dict(zip(("c", "n", "p", "chg", "v", "a", "t"), row)),
            )

    def _fake_ohlc(codes, *, trade_date):
        assert trade_date == "2026-12-07"
        return {
            "300641": {
                "stock_code": "300641",
                "short_name": "正丹股份",
                "open": 13.20,
                "high": 14.35,  # upper shadow = 14.35 - 13.45 = 0.90 (6.7%)
                "low": 13.10,
                "close": 13.45,
                "change_pct": 4.26,
                "volume": 32_000_000.0,  # 1.78x yesterday 18M
                "amount": 420_000_000.0,
            }
        }

    sent: list[dict[str, Any]] = []

    def _fake_deliver(webhook, body, **kwargs):
        sent.append({"webhook": webhook, "body": body, **kwargs})

    try:
        # 0) Before 09:40 -> skipped
        r0 = pta.scan_pattern_theme_intraday_alerts(
            eng,
            eng,
            mode="live",
            now=datetime(2026, 12, 7, 9, 34),
            delivery_fn=_fake_deliver,
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
            quote_fetcher=_fake_ohlc,
            min_snapshot_rows=5,
        )
        assert r0["status"] == "skipped"
        assert sent == []

        # 1) First failure does NOT mark last_sent_state -> next call still delivers!
        def _boom(*_a, **_k):
            raise RuntimeError("wecom down")

        with pytest.raises(RuntimeError, match="wecom down"):
            pta.scan_pattern_theme_intraday_alerts(
                eng,
                eng,
                mode="live",
                now=datetime(2026, 12, 7, 10, 15),
                delivery_fn=_boom,
                webhook_getter=lambda *_a, **_k: "https://mock.invalid",
                quote_fetcher=_fake_ohlc,
                min_snapshot_rows=5,
            )

        # Retry at 10:21 -> delivers BOTH 通信设备 (NOT IT服务!) and 300641
        r1 = pta.scan_pattern_theme_intraday_alerts(
            eng,
            eng,
            mode="live",
            now=datetime(2026, 12, 7, 10, 21),
            delivery_fn=_fake_deliver,
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
            quote_fetcher=_fake_ohlc,
            min_snapshot_rows=5,
        )
        assert r1["status"] == "ok"
        assert r1["new_themes"] == ["通信设备"]
        assert r1["new_probes"] == ["300641"]
        assert r1["delivered"] == 2
        assert len(sent) == 1
        assert "通信设备" in sent[0]["body"]
        assert "IT服务" not in sent[0]["body"]
        assert "正丹股份（300641）" in sent[0]["body"]
        assert "12.00~12.90" in sent[0]["body"]
        assert sent[0]["delivery_kind"] == "intraday_pattern_theme_alert"

        # 2) 2 minutes later (10:23) -> throttled
        r2 = pta.scan_pattern_theme_intraday_alerts(
            eng,
            eng,
            mode="live",
            now=datetime(2026, 12, 7, 10, 23),
            delivery_fn=_fake_deliver,
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
            quote_fetcher=_fake_ohlc,
            min_snapshot_rows=5,
        )
        assert r2["status"] == "throttled"
        assert len(sent) == 1

        # 3) 6 minutes later (10:27), same signals -> deduped, 0 new messages
        r3 = pta.scan_pattern_theme_intraday_alerts(
            eng,
            eng,
            mode="live",
            now=datetime(2026, 12, 7, 10, 27),
            delivery_fn=_fake_deliver,
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
            quote_fetcher=_fake_ohlc,
            min_snapshot_rows=5,
        )
        assert r3["status"] == "ok"
        assert r3["delivered"] == 0
        assert len(sent) == 1

        # 4) 65 minutes later (11:26), 通信设备 escalates from 3 -> 6 strong stocks -> re-alerts ONLY 通信设备
        with eng.begin() as conn:
            for code, name in (("300308", "中际旭创"), ("300502", "新易盛"), ("300394", "天孚通信")):
                conn.execute(
                    text("INSERT INTO sm_stock_current VALUES (:c,:n,32.5,7.8,250000,800000000,'2026-12-07 11:25:00')"),
                    {"c": code, "n": name},
                )
        r4 = pta.scan_pattern_theme_intraday_alerts(
            eng,
            eng,
            mode="live",
            now=datetime(2026, 12, 7, 11, 26),
            delivery_fn=_fake_deliver,
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
            quote_fetcher=_fake_ohlc,
            min_snapshot_rows=5,
        )
        assert r4["new_themes"] == ["通信设备"]
        assert r4["new_probes"] == []
        assert len(sent) == 2
        assert "6只" in sent[1]["body"]
        assert "正丹股份" not in sent[1]["body"]
    finally:
        eng.dispose()


def test_close_summary_idempotent_across_1503_snapshot_and_1830_formal_kline(monkeypatch):
    eng = _sqlite_engine()
    _setup_tables(eng)
    _seed_market_fixture(eng, today_str="2026-12-07")

    # Morning snapshot only (11:25) must NOT trigger close summary
    with eng.begin() as conn:
        for row in (
            ("300641", "正丹股份", 13.45, 4.26, 350000, 460000000.0, "2026-12-07 11:25:00"),
            ("300570", "太辰光", 33.20, 10.30, 400000, 1200000000.0, "2026-12-07 11:25:00"),
            ("688027", "国盾量子", 32.50, 8.00, 350000, 1100000000.0, "2026-12-07 11:25:00"),
            ("002281", "光迅科技", 31.90, 6.00, 300000, 950000000.0, "2026-12-07 11:25:00"),
            ("002261", "拓维信息", 21.80, 1.87, 380000, 820000000.0, "2026-12-07 11:25:00"),
        ):
            conn.execute(
                text("INSERT INTO sm_stock_current VALUES (:c,:n,:p,:chg,:v,:a,:t)"),
                dict(zip(("c", "n", "p", "chg", "v", "a", "t"), row)),
            )

    sent: list[dict[str, Any]] = []
    deliver = lambda wh, body, **kw: sent.append({"wh": wh, "body": body, **kw})
    ohlc = lambda codes, *, trade_date: {
        "300641": {
            "stock_code": "300641",
            "short_name": "正丹股份",
            "open": 13.20,
            "high": 14.35,
            "low": 13.10,
            "close": 13.45,
            "change_pct": 4.26,
            "volume": 35_000_000.0,
            "amount": 460_000_000.0,
        }
    }

    try:
        r_early = pta.scan_pattern_theme_close_alerts(
            eng,
            eng,
            trade_date="2026-12-07",
            mode="live",
            now=datetime(2026, 12, 7, 15, 2),
            delivery_fn=deliver,
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
            quote_fetcher=ohlc,
            min_snapshot_rows=5,
        )
        assert r_early["status"] == "skipped"
        assert r_early["reason"] == "close_snapshot_not_ready"
        assert sent == []

        # Update snapshot_at to 15:00:02 closing bell
        with eng.begin() as conn:
            conn.execute(text("UPDATE sm_stock_current SET snapshot_at = '2026-12-07 15:00:02'"))

        r_close = pta.scan_pattern_theme_close_alerts(
            eng,
            eng,
            trade_date="2026-12-07",
            mode="live",
            now=datetime(2026, 12, 7, 15, 3),
            delivery_fn=deliver,
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
            quote_fetcher=ohlc,
            min_snapshot_rows=5,
        )
        assert r_close["status"] == "ok"
        assert r_close["delivered"] == 1
        assert r_close["day1_themes"] == ["通信设备"]
        assert r_close["relay_count"] == 1
        assert r_close["probe_codes"] == ["300641"]
        assert len(sent) == 1
        assert "今日首日发酵主线" in sent[0]["body"]
        assert "昨日主线·次日分歧接力前列" in sent[0]["body"]
        assert "拓维信息（002261）" in sent[0]["body"]
        assert "今日底部放量试盘" in sent[0]["body"]
        assert "正丹股份（300641）" in sent[0]["body"]

        # Second call (e.g., 18:30 daily_pool formal EOD backup) -> strictly idempotent!
        r_dup = pta.scan_pattern_theme_close_alerts(
            eng,
            None,
            trade_date="2026-12-07",
            mode="live",
            now=datetime(2026, 12, 7, 18, 30),
            delivery_fn=deliver,
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
            min_snapshot_rows=5,
        )
        assert r_dup["status"] == "already_sent"
        assert r_dup["delivered"] == 0
        assert len(sent) == 1

        # Verify run_intraday_scan invokes close hook during 15:01-15:10 window
        called: list[str] = []
        monkeypatch.setattr(alert_core, "_is_trade_day", lambda *_a, **_k: True)
        monkeypatch.setattr(alert_core, "ensure_intraday_alert_tables", lambda *_a, **_k: None)
        monkeypatch.setattr(
            pta,
            "scan_pattern_theme_close_alerts",
            lambda *_a, **_k: called.append("close_ran") or {"status": "already_sent", "delivered": 0},
        )
        res = alert_core.run_intraday_scan(eng, eng, mode="shadow", now=datetime(2026, 12, 7, 15, 4))
        assert res["status"] == "skipped"
        assert res["reason"] == "outside_intraday_window"
        assert called == ["close_ran"]
    finally:
        eng.dispose()


def test_fetch_tencent_stock_ohlc_enforces_trade_date(monkeypatch):
    sample_body = (
        'v_sz300641="51~正丹股份~300641~14.14~13.42~13.68~474916~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~'
        '20261207150000~0.72~5.37~14.94~13.38~14.14/474916/672137028~474916~67214~9.04";\n'
        'v_sz000001="51~平安银行~000001~12.19~12.10~12.09~1533255~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~'
        '20261204150000~0.09~0.74~12.20~11.92~12.19/1533255/1849947000~1533255~184995~0.79";\n'
    )

    class _FakeResp:
        content = sample_body.encode("gb18030")

        def raise_for_status(self):
            return None

    class _FakeClient:
        def __init__(self, **_kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def get(self, *_args, **_kwargs):
            return _FakeResp()

    monkeypatch.setattr(pta.httpx, "Client", _FakeClient)
    out = pta.fetch_tencent_stock_ohlc(["300641", "000001"], trade_date="2026-12-07")
    assert set(out.keys()) == {"300641"}  # 000001 had stale 20261204 timestamp -> rejected!
    assert out["300641"]["open"] == 13.68
    assert out["300641"]["high"] == 14.94
    assert out["300641"]["volume"] == 47_491_600.0
    assert out["300641"]["amount"] == 672_140_000.0
