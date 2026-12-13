"""Deterministic tests for bottom_volume_probe and theme_ignition_relay screeners."""
from __future__ import annotations

from datetime import date, timedelta

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from server.api.routers import screener
from server.engine.pattern_screener import (
    scan_bottom_volume_probe,
    scan_theme_ignition_relay,
)


def _make_engine():
    engine = create_engine(
        "sqlite+pysqlite://",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code TEXT, trade_date TEXT, k_type INTEGER, adjust_type INTEGER,
                open REAL, high REAL, low REAL, close REAL, change_pct REAL,
                volume REAL, amount REAL, turnover_ratio REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_index_kline (
                index_code TEXT, trade_date TEXT, close REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_capital_flow_daily (
                stock_code TEXT, trade_date TEXT, main_net_inflow REAL
            )
        """))
        conn.execute(text("CREATE TABLE si_all_code (stock_code TEXT, short_name TEXT)"))
        conn.execute(text("CREATE TABLE si_industry_sw (stock_code TEXT, industry_name TEXT, industry_type TEXT)"))
    return engine


def _trading_days(count: int, end: date = date(2026, 12, 4)) -> list[str]:
    days = []
    cur = end
    while len(days) < count:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur -= timedelta(days=1)
    return list(reversed(days))


def test_bottom_volume_probe_matches_classic_setup_and_rejects_uptrend_or_breakdown():
    engine = _make_engine()
    days = _trading_days(130)
    with engine.begin() as conn:
        for d in days:
            conn.execute(text("INSERT INTO sm_index_kline VALUES ('000001', :d, 3600)"), {"d": d})
        conn.execute(text("INSERT INTO si_all_code VALUES ('300641', '正丹样例'), ('000888', '高位杂毛'), ('300999', '砸盘破位')"))
        conn.execute(text("INSERT INTO si_industry_sw VALUES ('300641', '化学制品', '申万二级')"))

        # 1) 300641: textbook long-term downtrend from 16 -> 10.34, then T-1 big breakout (+15%, 4x vol), then T0 gap + huge vol upper shadow hitting MA120
        for idx, d in enumerate(days):
            if idx < 124:
                px = 16.0 - (idx / 124.0) * 5.2
                o, h, l, c, v, chg = px + 0.05, px + 0.12, px - 0.10, px, 1_000_000.0, -0.3
            elif idx == 124:
                o, h, l, c, v, chg = 10.60, 10.70, 10.34, 10.50, 900_000.0, -1.0
            elif idx in (125, 126, 127):
                px = 10.55 + (idx - 125) * 0.12
                o, h, l, c, v, chg = px - 0.05, px + 0.12, px - 0.08, px + 0.05, 1_100_000.0, 0.8
            elif idx == 128:  # T-1 big multi-MA breakout
                o, h, l, c, v, chg = 10.85, 12.60, 10.80, 12.55, 4_200_000.0, 15.6
            else:  # T0 gap + massive volume upper-shadow probe touching MA120 (~13.3)
                o, h, l, c, v, chg = 12.80, 13.75, 12.50, 12.95, 9_500_000.0, 3.2
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES ('300641', :d, 1, 0, :o, :h, :l, :c, :chg, :v, :amt, 8.5)"),
                {"d": d, "o": o, "h": h, "l": l, "c": c, "chg": chg, "v": v, "amt": c * v},
            )
        conn.execute(text("INSERT INTO sm_stock_capital_flow_daily VALUES ('300641', :d, 85000000)"), {"d": days[-1]})

        # 2) 000888: already in strong uptrend (must be rejected!)
        for idx, d in enumerate(days):
            if idx < 128:
                px = 10.0 + idx * 0.08
                o, h, l, c, v, chg = px - 0.05, px + 0.15, px - 0.10, px, 2_000_000.0, 0.5
            elif idx == 128:
                o, h, l, c, v, chg = 20.1, 22.0, 20.0, 21.8, 6_000_000.0, 8.5
            else:
                o, h, l, c, v, chg = 22.1, 23.6, 21.7, 22.2, 12_000_000.0, 1.8
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES ('000888', :d, 1, 0, :o, :h, :l, :c, :chg, :v, :amt, 5.0)"),
                {"d": d, "o": o, "h": h, "l": l, "c": c, "chg": chg, "v": v, "amt": c * v},
            )

        # 3) 300999: downtrend + T-1 breakout, but T0 collapsed below T-1 midpoint (must be rejected!)
        for idx, d in enumerate(days):
            if idx < 128:
                px = 15.0 - idx * 0.03
                o, h, l, c, v, chg = px + 0.05, px + 0.1, px - 0.1, px, 1_000_000.0, -0.2
            elif idx == 128:
                o, h, l, c, v, chg = 11.2, 12.6, 11.1, 12.5, 4_000_000.0, 11.5
            else:
                o, h, l, c, v, chg = 12.6, 13.4, 11.3, 11.4, 8_000_000.0, -8.8
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES ('300999', :d, 1, 0, :o, :h, :l, :c, :chg, :v, :amt, 6.0)"),
                {"d": d, "o": o, "h": h, "l": l, "c": c, "chg": chg, "v": v, "amt": c * v},
            )

    res = scan_bottom_volume_probe(engine, trade_date=days[-1])
    assert res["data_date"] == days[-1]
    assert [row["stock_code"] for row in res["data"]] == ["300641"]
    hit = res["data"][0]
    assert hit["probe_stage"] == "顶半年线试盘"
    assert hit["near_ma120"] is True
    assert hit["crossed_ma_count"] >= 3
    assert hit["vol_ratio"] >= 2.0
    assert hit["upper_shadow_pct"] >= 5.0
    assert hit["main_net_inflow"] == 85_000_000.0
    assert "~" in hit["confirm_zone"]
    assert hit["invalidation_price"] < hit["close"]
    engine.dispose()


def test_theme_ignition_relay_detects_day1_burst_and_day2_pullback_relay():
    engine = _make_engine()
    d2, d1, d0 = "2026-11-27", "2026-11-30", "2026-12-01"
    with engine.begin() as conn:
        for d in (d2, d1, d0):
            conn.execute(text("INSERT INTO sm_index_kline VALUES ('000001', :d, 3600)"), {"d": d})
        stocks = [
            ("000034", "神州数码", "IT服务"),
            ("300339", "润和软件", "IT服务"),
            ("600410", "华胜天成", "IT服务"),
            ("000158", "常山北明", "IT服务"),
            ("600101", "电池甲", "电池"),
            ("600102", "电池乙", "电池"),
            ("600103", "电池丙", "电池"),
        ]
        for code, name, ind in stocks:
            conn.execute(text("INSERT INTO si_all_code VALUES (:c, :n)"), {"c": code, "n": name})
            conn.execute(text("INSERT INTO si_industry_sw VALUES (:c, :i, '申万二级')"), {"c": code, "i": ind})

        # On d1 (11-30): IT服务 bursts with 4 strong stocks (>=5%, >=5yi, sum >=30yi)
        for code in ("000034", "300339", "600410", "000158"):
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES (:c, :d, 1, 0, 20.0, 22.0, 19.8, 22.0, 10.0, 1000000, 1500000000, 8.0)"),
                {"c": code, "d": d2},
            )
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES (:c, :d, 1, 0, 22.0, 24.2, 21.8, 24.2, 10.0, 1200000, 2000000000, 9.0)"),
                {"c": code, "d": d1},
            )

        # On d0 (12-01): 000034 & 600410 give clean Day-2 pullback/divergence relay; 000158 is limit-up locked (excluded from relay!)
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('000034', :d, 1, 0, 24.5, 25.0, 23.8, 24.5, 1.3, 1300000, 2900000000, 10.0)"), {"d": d0})
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600410', :d, 1, 0, 24.0, 25.8, 23.5, 25.0, 3.5, 2000000, 5000000000, 12.0)"), {"d": d0})
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('300339', :d, 1, 0, 24.0, 24.5, 22.8, 23.1, -4.5, 1500000, 3500000000, 11.0)"), {"d": d0})
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('000158', :d, 1, 0, 26.62, 26.62, 26.62, 26.62, 10.0, 200000, 600000000, 2.0)"), {"d": d0})
        conn.execute(text("INSERT INTO sm_stock_capital_flow_daily VALUES ('600410', :d, 350000000)"), {"d": d0})
        conn.execute(text("INSERT INTO sm_stock_capital_flow_daily VALUES ('000034', :d, 120000000)"), {"d": d0})

        # On d0 (12-01): 电池 newly ignites Day-1 burst (3 stocks >=5%, >=12yi each)
        for code in ("600101", "600102", "600103"):
            conn.execute(text("INSERT INTO sm_stock_kline VALUES (:c, :d, 1, 0, 10.0, 10.2, 9.9, 10.1, 1.0, 200000, 200000000, 1.5)"), {"c": code, "d": d2})
            conn.execute(text("INSERT INTO sm_stock_kline VALUES (:c, :d, 1, 0, 10.1, 10.3, 10.0, 10.2, 1.0, 200000, 200000000, 1.5)"), {"c": code, "d": d1})
            conn.execute(text("INSERT INTO sm_stock_kline VALUES (:c, :d, 1, 0, 10.3, 11.0, 10.25, 10.95, 7.35, 1200000, 1300000000, 6.5)"), {"c": code, "d": d0})

    res = scan_theme_ignition_relay(engine, trade_date=d0)
    assert res["data_date"] == d0
    assert [t["theme_name"] for t in res["themes"]["prev_active"]] == ["IT服务"]
    assert [t["theme_name"] for t in res["themes"]["day1_ignited"]] == ["电池"]

    by_code = {r["stock_code"]: r for r in res["data"]}
    assert "600410" in by_code and by_code["600410"]["theme_role"] == "次日分歧接力"
    assert "000034" in by_code and by_code["000034"]["theme_role"] == "次日分歧接力"
    assert "300339" in by_code and by_code["300339"]["theme_role"] == "次日分歧接力"
    assert "000158" not in by_code  # sealed limit-up excluded from Day-2 chase
    assert "600101" in by_code and "首日主线发酵" in by_code["600101"]["theme_role"]
    # Relay candidates rank ahead of Day-1 ignition candidates
    assert res["data"][0]["theme_role"] == "次日分歧接力"
    engine.dispose()


def test_screener_catalog_and_pattern_scan_endpoint(monkeypatch):
    engine = _make_engine()
    monkeypatch.setattr(screener, "get_engine", lambda: engine)
    screener._PATTERN_SCAN_CACHE.clear()
    app = FastAPI()
    app.include_router(screener.router, prefix="/api")
    with TestClient(app) as client:
        cat = client.get("/api/screener/catalog").json()
        keys = {p["key"] for p in cat["presets"]}
        assert {"bottom_volume_probe", "theme_ignition_relay"} <= keys
        resp = client.get("/api/screener/pattern-scan", params={"preset": "bottom_volume_probe"})
        assert resp.status_code == 200
        body = resp.json()
        assert body["actionable_output_allowed"] is False
        assert body["decision_scope"] == "PRODUCTION_SELECTION_ADVISORY"
        bad = client.get("/api/screener/pattern-scan", params={"preset": "unknown"})
        assert bad.status_code == 400
    engine.dispose()


def test_theme_ignition_relay_detects_cross_industry_ths_concept_and_filters_noise():
    engine = _make_engine()
    d2, d1, d0 = "2026-12-09", "2026-12-10", "2026-12-11"
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE si_concept_code_ths (index_code TEXT, name TEXT)"))
        conn.execute(text("CREATE TABLE si_concept_constituent_ths (query_key TEXT, stock_code TEXT, short_name TEXT)"))
        for d in (d2, d1, d0):
            conn.execute(text("INSERT INTO sm_index_kline VALUES ('000001', :d, 3600)"), {"d": d})
        conn.execute(text("INSERT INTO si_concept_code_ths VALUES ('886100', 'DeepSeek概念'), ('885338', '融资融券')"))

        # 4 strong stocks across 4 distinct SW-L2 industries (no single SW industry reaches 3!)
        members = [
            ("300766", "每日互动", "IT服务", 20.0, 18.4e8),
            ("600126", "杭钢股份", "普钢", 10.0, 12.0e8),
            ("000818", "航锦科技", "化学原料", 10.0, 11.5e8),
            ("002432", "九安医疗", "医疗器械", 10.0, 10.5e8),
            ("600986", "浙文互联", "广告营销", 2.0, 4.0e8),
            ("600797", "浙大网新", "软件开发", 1.5, 3.0e8),
        ]
        for code, name, ind, chg0, amt0 in members:
            conn.execute(text("INSERT INTO si_all_code VALUES (:c, :n)"), {"c": code, "n": name})
            conn.execute(text("INSERT INTO si_industry_sw VALUES (:c, :i, '申万二级')"), {"c": code, "i": ind})
            conn.execute(text("INSERT INTO si_concept_constituent_ths VALUES ('886100', :c, :n)"), {"c": code, "n": name})
            conn.execute(text("INSERT INTO si_concept_constituent_ths VALUES ('885338', :c, :n)"), {"c": code, "n": name})
            for d in (d2, d1):
                conn.execute(
                    text("INSERT INTO sm_stock_kline VALUES (:c, :d, 1, 0, 10.0, 10.2, 9.9, 10.1, 1.0, 200000, 200000000, 1.5)"),
                    {"c": code, "d": d},
                )
            close0 = round(10.1 * (1.0 + chg0 / 100.0), 2)
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES (:c, :d, 1, 0, 10.4, :h, 10.3, :cl, :chg, 800000, :amt, 8.0)"),
                {"c": code, "d": d0, "h": close0, "cl": close0, "chg": chg0, "amt": amt0},
            )
            conn.execute(text("INSERT INTO sm_stock_capital_flow_daily VALUES (:c, :d, 200000000)"), {"c": code, "d": d0})

    res = scan_theme_ignition_relay(engine, trade_date=d0)
    theme_names = [t["theme_name"] for t in res["themes"]["day1_ignited"]]
    assert "概念·DeepSeek概念" in theme_names
    assert "概念·融资融券" not in theme_names
    codes = {r["stock_code"] for r in res["data"]}
    assert {"300766", "600126", "000818", "002432"} <= codes
    engine.dispose()
