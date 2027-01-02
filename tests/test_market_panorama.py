"""Regression tests for the V2 'See the Market Clearly' Panorama engine & UI."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from server.engine import market_panorama as mp


def _make_sqlite_db():
    eng = create_engine("sqlite://")
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE sm_intraday_alert_observation (
                trade_date TEXT, observed_at TEXT, source_snapshot_at TEXT, session_minute INTEGER,
                expected_count INTEGER, observed_count INTEGER, coverage REAL,
                positive_breadth_pct REAL, median_return_pct REAL, equal_weight_return_pct REAL,
                total_amount REAL, amount_delta REAL, style_json TEXT, benchmark_json TEXT,
                sector_json TEXT, quality_status TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_index_kline (
                index_code TEXT, trade_date TEXT, k_type INTEGER, close REAL, change_pct REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code TEXT, trade_date TEXT, k_type INTEGER, adjust_type INTEGER,
                open REAL, high REAL, low REAL, close REAL, pre_close REAL, amount REAL, change_pct REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_news_flash (title TEXT, content TEXT, publish_time TEXT, source TEXT, level TEXT)
        """))

        bench1 = json.dumps({"by_code": {"000300": {"price": 3980, "change_pct": 0.4}, "000852": {"price": 6000, "change_pct": -0.5}}})
        bench2 = json.dumps({"by_code": {"000300": {"price": 3990, "change_pct": 0.8}, "000852": {"price": 6120, "change_pct": 1.8}, "510300": {"amount": 4e9, "change_pct": 0.8}}})
        style = json.dumps({"items": [{"code": "large_cap", "return_pct": 0.8}, {"code": "small_cap", "return_pct": 1.9}, {"code": "technology", "return_pct": 2.6}, {"code": "defensive", "return_pct": 0.2}]})
        sec_today = json.dumps({"items": [
            {"industry_code": "SW1计算机", "industry_name": "计算机", "equal_weight_return_pct": 4.8, "positive_breadth_pct": 92.0, "amount": 1.5e11, "amount_delta": 3e9, "member_count": 300, "leaders": [{"stock_code": "000938", "short_name": "紫光股份", "change_pct": 10.0}]},
            {"industry_code": "SW1煤炭", "industry_name": "煤炭", "equal_weight_return_pct": -1.5, "positive_breadth_pct": 18.0, "amount": 1.2e10, "amount_delta": -5e8, "member_count": 35, "leaders": []},
        ]})
        sec_prev = json.dumps({"items": [
            {"industry_code": "SW1计算机", "industry_name": "计算机", "equal_weight_return_pct": 3.2, "positive_breadth_pct": 80.0, "amount": 1.1e11, "amount_delta": 1e9, "member_count": 300, "leaders": []},
        ]})

        # Insert previous day (for consecutive streak check) and today with a genuine 12-minute gap (min 3 -> min 15)
        conn.execute(text("INSERT INTO sm_intraday_alert_observation VALUES ('2026-12-30','2026-12-30 15:00:00','2026-12-30 15:00:00',240,5000,4990,0.998,60,0.5,0.6,1.3e12,1e9,:st,:b1,:sp,'PASS')"), {"st": style, "b1": bench1, "sp": sec_prev})
        conn.execute(text("INSERT INTO sm_intraday_alert_observation VALUES ('2026-12-31','2026-12-31 09:33:00','2026-12-31 09:33:00',3,5000,4995,0.999,32,-0.6,-0.5,2.0e11,1e9,:st,:b1,:sc,'PASS')"), {"st": style, "b1": bench1, "sc": sec_today})
        conn.execute(text("INSERT INTO sm_intraday_alert_observation VALUES ('2026-12-31','2026-12-31 09:45:00','2026-12-31 09:45:00',15,5000,4995,0.999,72,1.2,1.6,1.5e12,2e9,:st,:b2,:sc,'PASS')"), {"st": style, "b2": bench2, "sc": sec_today})

        conn.execute(text("INSERT INTO sm_index_kline VALUES ('000001','2026-12-31',1,3610.97,0.76),('000300','2026-12-31',1,3985.80,0.89),('000852','2026-12-31',1,6007.67,2.18)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('000938','2026-12-31',1,0,26.0,27.9,25.8,27.9,25.36,5.1e9,10.02),('688041','2026-12-31',1,0,140.0,150.0,139.0,142.0,135.0,6.2e9,5.19),('000002','2026-12-31',1,0,10.0,11.0,9.5,10.1,10.0,2e9,1.0)"))
        conn.execute(text("INSERT INTO st_news_flash VALUES ('工信部支持国产算力集群扩容','政企算力与计算机软件加速落地','2026-12-31 09:40:00','财联社','A')"))
        conn.execute(text("INSERT INTO st_news_flash VALUES ('工信部支持国产算力集群扩容方案发布','政企算力与计算机软件加速落地','2026-12-31 09:41:00','东财','B')"))
        conn.execute(text("INSERT INTO st_news_flash VALUES ('','【中东军事打击升级影响国际油价】分析称下周一早盘军工与原油板块承压波动','2027-01-02 12:10:00','sina','A')"))
    return eng


def test_build_market_panorama_preserves_gaps_streaks_and_holding_hits(monkeypatch):
    eng = _make_sqlite_db()
    monkeypatch.setattr(mp, "_PANORAMA_CACHE", {})
    monkeypatch.setattr(
        mp,
        "_load_real_holdings_map",
        lambda _e: ({"000938": {"stock_code": "000938", "stock_name": "紫光股份", "industry": "计算机", "qty": 1000}}, {"计算机": ["紫光股份"]}),
    )
    monkeypatch.setattr("server.engine.market_truth.load_market_truth", lambda *_a, **_k: {
        "trade_date": "2026-12-31",
        "metrics": {"non_st_limit_up_count": 72, "non_st_limit_down_count": 3, "broken_board_count": 12, "prev_zt_avg_chg_pct": 2.9},
        "market_trend_20d": {"above_ma20": True, "label": "全A等权站上20日线"},
        "mainlines": [],
    })
    monkeypatch.setattr("server.engine.solo_cockpit.build_solo_cockpit_fast", lambda *_a, **_k: {
        "status": "ok", "trade_date": "2026-12-31", "close_trade_date": "2026-12-31", "applicable_trade_date": "2027-01-04",
        "effective_position_cap_pct": 60, "decision": {"light": "GREEN", "headline": "绿灯进攻"},
    })
    monkeypatch.setattr("server.engine.market_events.load_event_stream", lambda *_a, **_k: None)

    doc = mp.build_market_panorama(eng, requested_date="2026-12-31", _force=True)
    assert doc["status"] == "ok"
    intr = doc["intraday"]
    assert intr["available"] is True
    # Gap between minute 3 and minute 15 MUST produce a None break + explicit gap marker (never interpolated!)
    assert len(intr["gaps"]) == 1
    assert None in intr["breadth"]
    assert intr["open_compare"]["tone"] == "bull"
    assert "低开转强" in intr["open_compare"]["label"]
    # Consecutive strong days & user holding highlight
    assert doc["leading_sectors"][0]["name"] == "计算机"
    assert doc["leading_sectors"][0]["streak_days"] == 2
    assert doc["leading_sectors"][0]["holding_hits"] == ["紫光股份"]
    # News catalyst links to clickable sector, highlights held stock, deduplicates near-dups, and marks weekend news honestly
    assert len(doc["news_catalysts"]) == 2
    assert doc["news_catalysts"][0]["holding_hits"] == ["紫光股份"]
    assert doc["news_catalysts"][0]["sectors"][0]["name"] == "计算机"
    weekend_news = [c for c in doc["news_catalysts"] if "中东军事打击" in c["title"]][0]
    assert "休市突发" in weekend_news["continuity"]
    assert weekend_news["level"] == "bear"
    assert len(intr["news_pins"]) == 1
    # Real drawdown >7% computed directly from sm_stock_kline (000002 dropped (11.0-10.1)/11.0 = 8.18%)
    assert doc["short_term_heat"]["drawdown_gt7"] == 1


def test_build_sector_stocks_detail_flags_688_pullback_and_held(monkeypatch):
    eng = _make_sqlite_db()
    monkeypatch.setattr(mp, "_SECTOR_CACHE", {})
    # Add 10 unbuyable 688 +20% stocks to prove 688 never crowds out 10cm mainboard core 000938!
    with eng.begin() as conn:
        for i in range(10):
            c = f"6881{i:02d}"
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES (:c,'2026-12-31',1,0,20.0,24.0,20.0,24.0,20.0,5e8,20.0)"),
                {"c": c},
            )
    members = [{"stock_code": "000938", "short_name": "紫光股份"}, {"stock_code": "688041", "short_name": "海光信息"}] + [
        {"stock_code": f"6881{i:02d}", "short_name": f"科创样本{i}"} for i in range(10)
    ]
    monkeypatch.setattr(
        "server.api.routers.market_home._lookup_sector_members",
        lambda *_a, **_k: (members, "qmt_industry_member_snapshot"),
    )
    monkeypatch.setattr(
        mp,
        "_load_real_holdings_map",
        lambda _e: ({"000938": {"stock_code": "000938", "stock_name": "紫光股份", "industry": "计算机", "qty": 1000}}, {"计算机": ["紫光股份"]}),
    )
    monkeypatch.setattr("server.engine.verified_strategy.classify_drive_nature", lambda *_a, **_k: {
        "000938": {"code": "ACTIVE_UP", "label": "🚀 主动领涨", "tone": "safe", "reason": "率先封板"},
    })
    monkeypatch.setattr("server.engine.solo_risk_guard.screen_landmines", lambda *_a, **_k: {"688041": ["示例排雷"]})
    monkeypatch.setattr("server.engine.market_truth.attach_capital_flow_breakdown", lambda *_a, **_k: None)

    res = mp.build_sector_stocks_detail(eng, kind="industry", name="计算机", trade_date="2026-12-31", limit=10)
    assert res["status"] == "ok"
    assert res["membership_source_label"] == "🏛️ 官方申万行业成分"
    by_code = {s["stock_code"]: s for s in res["stocks"]}
    assert by_code["000938"]["is_held"] is True and by_code["000938"]["is_688"] is False
    # Held/buyable mainboard stocks must appear BEFORE 688 sentiment barometers
    assert res["stocks"][0]["stock_code"] == "000938"
    assert sum(1 for s in res["stocks"] if s["is_688"]) <= 9
    # Verify non-held 10cm mainboard core ALSO survives when 688s are +20%
    monkeypatch.setattr(mp, "_SECTOR_CACHE", {})
    monkeypatch.setattr(mp, "_load_real_holdings_map", lambda _e: ({}, {}))
    res2 = mp.build_sector_stocks_detail(eng, kind="industry", name="计算机", trade_date="2026-12-31", limit=8)
    assert any(s["stock_code"] == "000938" for s in res2["stocks"])
    assert res2["stocks"][0]["is_688"] is False


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_market_panorama_js_syntax_and_contracts():
    js_path = Path(__file__).resolve().parents[1] / "server/static/js/market-panorama.js"
    res = subprocess.run([shutil.which("node"), "--check", str(js_path)], capture_output=True, text=True, timeout=10)
    assert res.returncode == 0, res.stderr
    src = js_path.read_text(encoding="utf-8")
    for token in ("/api/market/panorama", "/api/market/sector-stocks", "隐藏不可买(688)/排雷股", "数据缺口", "openKlineModal", "openAiStockFloat"):
        assert token in src
