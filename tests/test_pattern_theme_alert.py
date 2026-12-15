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
        # 0) Before 09:33 -> skipped
        r0 = pta.scan_pattern_theme_intraday_alerts(
            eng,
            eng,
            mode="live",
            now=datetime(2026, 12, 7, 9, 32),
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


def test_fetch_tencent_stock_ohlc_allow_auction_accepts_zero_high_during_call_auction(monkeypatch):
    sample_body = (
        'v_sz002555="51~首板温和~002555~20.50~20.00~20.50~1000~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~'
        '20261215092503~0.50~2.50~0.00~0.00~20.50/1000/2050000~1000~205~0.10";\n'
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
    assert pta.fetch_tencent_stock_ohlc(["002555"], trade_date="2026-12-15", allow_auction=False) == {}
    out = pta.fetch_tencent_stock_ohlc(["002555"], trade_date="2026-12-15", allow_auction=True)
    assert set(out.keys()) == {"002555"}
    assert out["002555"]["close"] == 20.50
    assert out["002555"]["change_pct"] == 2.50


def test_overnight_event_concept_premarket_catches_deepseek_and_blocks_lookahead():
    eng = _sqlite_engine()
    _setup_tables(eng)
    with eng.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE si_concept_code_ths (index_code TEXT, name TEXT)")
        conn.exec_driver_sql("CREATE TABLE si_concept_constituent_ths (query_key TEXT, stock_code TEXT, short_name TEXT)")
        conn.exec_driver_sql(
            "CREATE TABLE st_news_flash (source TEXT, title TEXT, content TEXT, publish_time TEXT, first_seen_at TEXT)"
        )
        days = ["2026-12-04", "2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10"]
        for d in days:
            conn.execute(text("INSERT INTO sm_index_kline VALUES ('000001', :d)"), {"d": d})
            conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": d})
        conn.execute(text("INSERT INTO si_trade_calendar VALUES ('2026-12-11', 1)"))
        conn.execute(text("INSERT INTO si_concept_code_ths VALUES ('886100', 'DeepSeek概念'), ('886999', '可控核聚变')"))

        # 5 members in DeepSeek概念 + 5 in 可控核聚变 (min_members=5)
        ds_stocks = [
            ("300766", "每日互动"),
            ("000999", "暴涨追高"),
            ("000888", "资金流出"),
            ("600126", "杭钢股份"),
            ("600797", "浙大网新"),
        ]
        for c, n in ds_stocks:
            conn.execute(text("INSERT INTO si_all_code VALUES (:c, :n)"), {"c": c, "n": n})
            conn.execute(text("INSERT INTO si_concept_constituent_ths VALUES ('886100', :c, :n)"), {"c": c, "n": n})
        for idx in range(5):
            c = f"60100{idx}"
            conn.execute(text("INSERT INTO si_all_code VALUES (:c, :n)"), {"c": c, "n": f"核聚变{idx}"})
            conn.execute(text("INSERT INTO si_concept_constituent_ths VALUES ('886999', :c, :n)"), {"c": c, "n": f"核聚变{idx}"})

        # 300766: steady 3-day accumulation near 10d high 20.88, not overextended
        prices_300766 = [18.7, 18.6, 19.18, 19.90, 20.20]
        highs_300766 = [20.88, 19.0, 19.4, 20.2, 20.5]
        chgs_300766 = [0.5, -0.5, 3.12, 3.97, 1.51]
        amts_300766 = [2.1e8, 1.8e8, 2.02e8, 4.70e8, 3.92e8]
        flows_300766 = [0.0, 0.0, 0.22e8, 0.90e8, 0.27e8]
        for d, p, h, chg, amt, fl in zip(days, prices_300766, highs_300766, chgs_300766, amts_300766, flows_300766):
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES ('300766',:d,1,0,:p,:h,:p,:p,:chg,1000000,:amt,3.0)"),
                {"d": d, "p": p, "h": h, "chg": chg, "amt": amt},
            )
            conn.execute(text("INSERT INTO sm_stock_capital_flow_daily VALUES ('300766',:d,:fl)"), {"d": d, "fl": fl})

        # 000999: overextended +30% in 5 days -> rejected
        for d, p in zip(days, [10.0, 10.5, 11.2, 12.1, 13.0]):
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES ('000999',:d,1,0,:p,:p,:p,:p,7.4,1000000,400000000,5.0)"),
                {"d": d, "p": p},
            )
            conn.execute(text("INSERT INTO sm_stock_capital_flow_daily VALUES ('000999',:d,50000000)"), {"d": d})

        # 000888: negative 3-day flow -> rejected
        for d in days:
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES ('000888',:d,1,0,15.0,15.3,14.8,15.1,0.5,1000000,300000000,2.0)"),
                {"d": d},
            )
            conn.execute(text("INSERT INTO sm_stock_capital_flow_daily VALUES ('000888',:d,-30000000)"), {"d": d})

        # Overnight breaking news (12-10 evening -> 12-11 08:11) + future news after 09:08 (must be ignored!)
        flashes = [
            ("eastmoney", "知情人士：DeepSeek目标IPO估值约2500亿美元", "计划提交上海IPO文件", "2026-12-10 17:00:00", "2026-12-10 17:15:00"),
            ("cls", "【电报解读】估值约2500亿美元！DeepSeek计划在明年2月初前提交IPO文件", "最新梳理参股DeepSeek标的包括每日互动等", "2026-12-10 19:01:00", "2026-12-10 19:04:00"),
            ("sina", "", "市场消息：DeepSeek计划在2月初前提交IPO文件估值约2500亿美元", "2026-12-10 17:13:00", "2026-12-10 17:15:00"),
            ("cls", "【电报解读】可控核聚变重大突破！", "盘中突发未来消息不可泄露", "2026-12-11 09:35:00", "2026-12-11 09:35:05"),
            ("eastmoney", "可控核聚变重大突破引发大涨", "盘中未来消息", "2026-12-11 09:36:00", "2026-12-11 09:36:05"),
        ]
        for row in flashes:
            conn.execute(
                text("INSERT INTO st_news_flash VALUES (:s,:t,:c,:pt,:fs)"),
                dict(zip(("s", "t", "c", "pt", "fs"), row)),
            )

    sent: list[dict[str, Any]] = []
    try:
        res = pta.scan_overnight_event_concept_premarket(
            eng,
            mode="live",
            now=datetime(2026, 12, 11, 9, 8),
            delivery_fn=lambda wh, body, **kw: sent.append({"wh": wh, "body": body, **kw}),
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
        )
        assert res["status"] == "ok"
        assert res["concepts"] == ["DeepSeek概念"]  # 可控核聚变 future news excluded!
        assert res["stocks"] == ["300766"]
        assert res["delivered"] == 1
        assert len(sent) == 1
        assert "每日互动（300766）" in sent[0]["body"]
        assert "20.88" in sent[0]["body"]
        assert "暴涨追高" not in sent[0]["body"]
        assert "资金流出" not in sent[0]["body"]

        # Second call same morning -> strictly idempotent
        res2 = pta.scan_overnight_event_concept_premarket(
            eng,
            mode="live",
            now=datetime(2026, 12, 11, 9, 15),
            delivery_fn=lambda wh, body, **kw: sent.append({"wh": wh, "body": body, **kw}),
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
        )
        assert res2["status"] == "already_sent"
        assert len(sent) == 1
    finally:
        eng.dispose()


def test_close_summary_miss_audit_detects_morning_outage_and_missed_leader():
    eng = _sqlite_engine()
    _setup_tables(eng)
    _seed_market_fixture(eng, today_str="2026-12-07")
    # Simulate 15:00 snapshot where 300766 surged +20% (18亿) while NO morning tick ever ran
    with eng.begin() as conn:
        conn.execute(text("INSERT INTO si_all_code VALUES ('300766', '每日互动')"))
        conn.execute(text("INSERT INTO si_industry_sw VALUES ('300766', 'IT服务', '申万二级')"))
        for row in (
            ("300766", "每日互动", 24.24, 20.00, 800000, 1840000000.0, "2026-12-07 15:00:02"),
            ("300570", "太辰光", 33.20, 10.30, 400000, 1200000000.0, "2026-12-07 15:00:02"),
            ("688027", "国盾量子", 32.50, 8.00, 350000, 1100000000.0, "2026-12-07 15:00:02"),
            ("002281", "光迅科技", 31.90, 6.00, 300000, 950000000.0, "2026-12-07 15:00:02"),
            ("002261", "拓维信息", 21.80, 1.87, 380000, 820000000.0, "2026-12-07 15:00:02"),
        ):
            conn.execute(
                text("INSERT INTO sm_stock_current VALUES (:c,:n,:p,:chg,:v,:a,:t)"),
                dict(zip(("c", "n", "p", "chg", "v", "a", "t"), row)),
            )

    try:
        res = pta.scan_pattern_theme_close_alerts(
            eng,
            eng,
            trade_date="2026-12-07",
            mode="shadow",
            now=datetime(2026, 12, 7, 15, 3),
            quote_fetcher=lambda *_a, **_k: {},
            min_snapshot_rows=5,
        )
        audit = res["miss_audit"]
        assert audit["morning_scan_delayed"] is True
        assert any(m["stock_code"] == "300766" for m in audit["missed_leaders"])
        assert "今日漏抓自检（自动复盘）" in res["markdown"]
        assert "每日互动（300766）" in res["markdown"]
    finally:
        eng.dispose()


def test_intraday_theme_denoise_drops_weak_three_stock_bounce_without_leader():
    eng = _sqlite_engine()
    _setup_tables(eng)
    _seed_market_fixture(eng, today_str="2026-12-07")
    with eng.begin() as conn:
        # Weak 3-stock bounce in 服装家纺 (+5.2%~+5.6%, 0 limit-ups, max < 9.5%) -> must be filtered!
        for code, name in (("603001", "服甲"), ("603002", "服乙"), ("603003", "服丙")):
            conn.execute(text("INSERT INTO si_all_code VALUES (:c, :n)"), {"c": code, "n": name})
            conn.execute(text("INSERT INTO si_industry_sw VALUES (:c, '服装家纺', '申万二级')"), {"c": code})
            conn.execute(
                text("INSERT INTO sm_stock_current VALUES (:c,:n,10.55,5.3,100000,400000000,'2026-12-07 10:14:30')"),
                {"c": code, "n": name},
            )
        # Keep >= 5 rows in snapshot
        for idx in range(3):
            conn.execute(
                text("INSERT INTO sm_stock_current VALUES (:c,:n,10.0,0.5,50000,100000000,'2026-12-07 10:14:30')"),
                {"c": f"60310{idx}", "n": f"平盘{idx}"},
            )
    try:
        res = pta.scan_pattern_theme_intraday_alerts(
            eng,
            eng,
            mode="shadow",
            now=datetime(2026, 12, 7, 10, 15),
            quote_fetcher=lambda *_a, **_k: {},
            min_snapshot_rows=5,
        )
        assert res["status"] == "ok"
        assert "服装家纺" not in res["new_themes"]
    finally:
        eng.dispose()


def test_prev_mainline_morning_open_alert_pushes_yesterday_theme_and_relay_window_idempotently():
    eng = _sqlite_engine()
    _setup_tables(eng)
    with eng.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE si_concept_code_ths (index_code TEXT, name TEXT)")
        conn.exec_driver_sql("CREATE TABLE si_concept_constituent_ths (query_key TEXT, stock_code TEXT, short_name TEXT)")
        conn.exec_driver_sql(
            "CREATE TABLE st_screener_candidate_pool ("
            "as_of_date TEXT, source TEXT, status TEXT, stock_code TEXT, stock_name TEXT, "
            "score REAL, reason TEXT, payload_json TEXT)"
        )
        conn.execute(text("INSERT INTO si_trade_calendar VALUES ('2026-12-14', 1), ('2026-12-15', 1)"))
        conn.execute(text("INSERT INTO sm_index_kline VALUES ('000001', '2026-12-14')"))
        conn.execute(text("INSERT INTO si_concept_code_ths VALUES ('886200', '人形机器人')"))

        # Yesterday (12-14) 概念·人形机器人 had 4 strong stocks across 3 industries with 2 limit-ups + 1 low-pos peer
        rob_rows = [
            ("603667", "五洲新春", "通用设备", 35.0, 10.0, 15e8),
            ("603119", "浙江荣泰", "电网设备", 28.0, 10.0, 12e8),
            ("301368", "丰立智能", "通用设备", 52.0, 8.2, 9e8),
            ("000559", "万向钱潮", "汽车零部件", 11.2, 7.5, 10e8),
            ("300115", "长盈精密", "消费电子", 26.8, 3.2, 18e8),
        ]
        for code, name, ind, px, chg, amt in rob_rows:
            conn.execute(text("INSERT INTO si_all_code VALUES (:c, :n)"), {"c": code, "n": name})
            conn.execute(text("INSERT INTO si_industry_sw VALUES (:c, :ind, '申万二级')"), {"c": code, "ind": ind})
            conn.execute(text("INSERT INTO si_concept_constituent_ths VALUES ('886200', :c, :n)"), {"c": code, "n": name})
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES (:c,'2026-12-14',1,0,:p,:p,:p,:p,:chg,1000000,:amt,4.0)"),
                {"c": code, "p": px, "chg": chg, "amt": amt},
            )

        # Yesterday PUBLISHED midcap_first_board_relay picks: 1 moderate (+2.5%), 1 too high (+7.8%), 1 weak (-1.2%)
        conn.exec_driver_sql(
            "INSERT INTO st_screener_candidate_pool VALUES "
            "('2026-12-14','midcap_first_board_relay','PUBLISHED','002555','首板温和',0.85,'首板','{\"close_price\":20.0,\"amount\":350000000,\"industry_name\":\"自动化设备\"}'),"
            "('2026-12-14','midcap_first_board_relay','PUBLISHED','002666','首板过高',0.80,'首板','{\"close_price\":10.0,\"amount\":300000000}'),"
            "('2026-12-14','midcap_first_board_relay','PUBLISHED','002777','首板偏弱',0.75,'首板','{\"close_price\":15.0,\"amount\":280000000}')"
        )

    def _fake_morning_quotes(codes, *, trade_date):
        assert trade_date == "2026-12-15"
        sample = {
            "603667": {"close": 36.8, "change_pct": 5.1},
            "603119": {"close": 29.1, "change_pct": 3.9},
            "301368": {"close": 53.5, "change_pct": 2.9},
            "300115": {"close": 27.3, "change_pct": 1.9},
            "002555": {"close": 20.5, "change_pct": 2.5},
            "002666": {"close": 10.78, "change_pct": 7.8},
            "002777": {"close": 14.82, "change_pct": -1.2},
        }
        return {c: sample[c] for c in codes if c in sample}

    sent: list[dict[str, Any]] = []
    try:
        # Before 09:26 -> skipped
        r0 = pta.scan_prev_mainline_morning_open_alert(
            eng, mode="live", now=datetime(2026, 12, 15, 9, 24), quote_fetcher=_fake_morning_quotes
        )
        assert r0["status"] == "skipped"

        # 09:26 -> delivers concise WeCom card with 概念·人形机器人 + 首板温和接力 status tags!
        r1 = pta.scan_prev_mainline_morning_open_alert(
            eng,
            mode="live",
            now=datetime(2026, 12, 15, 9, 26),
            delivery_fn=lambda wh, body, **kw: sent.append({"wh": wh, "body": body, **kw}),
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
            quote_fetcher=_fake_morning_quotes,
        )
        assert r1["status"] == "ok"
        assert r1["delivered"] == 1
        assert "概念·人形机器人" in r1["themes"]
        assert len(sent) == 1
        body = sent[0]["body"]
        assert "概念·人形机器人" in body
        assert "强承接" in body
        assert "五洲新春" in body
        assert "长盈精密" in body
        assert "✅ 落入温和区间" in body
        assert "⏭️ 开幅偏高不追" in body
        assert "⏭️ 竞价偏弱放弃" in body

        # 09:35 retry -> strictly idempotent
        r2 = pta.scan_prev_mainline_morning_open_alert(
            eng,
            mode="live",
            now=datetime(2026, 12, 15, 9, 35),
            delivery_fn=lambda wh, body, **kw: sent.append({"wh": wh, "body": body, **kw}),
            webhook_getter=lambda *_a, **_k: "https://mock.invalid",
            quote_fetcher=_fake_morning_quotes,
        )
        assert r2["status"] == "already_sent"
        assert len(sent) == 1
    finally:
        eng.dispose()
