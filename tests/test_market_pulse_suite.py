# -*- coding: utf-8 -*-
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

from fastapi import FastAPI
from fastapi.testclient import TestClient

from biz.intraday_alert.intraday_pulse_push import build_intraday_pulse_markdown
from biz.review.market_pulse_metrics import (
    build_margin_and_bond_risk_card,
    build_oversold_tech_hardware_screen,
    compute_fear_greed_index,
    compute_hot_money_win_rate,
    compute_intraday_drawdown_stats,
    compute_market_breadth_index,
    compute_sector_heat_extremes,
    detect_bottom_volume_upturn,
    detect_index_chan_structure,
    estimate_full_day_turnover,
    evaluate_downward_spiral_conditions,
)
from server.api.routers import market_pulse as mp_router
from server.common.knowledge_base import (
    add_calendar_event,
    ask_knowledge_coach,
    list_stock_logic_notes,
    list_upcoming_calendar_events,
    save_knowledge_doc,
    search_knowledge_base,
    upsert_stock_logic_note,
)

TZ = ZoneInfo("Asia/Shanghai")


def test_intraday_drawdown_breadth_and_fear_greed():
    dd = compute_intraday_drawdown_stats(
        [
            {"stock_code": "000001", "short_name": "测试A", "high": 10.0, "close": 9.1, "change_pct": -1.0},  # 9% > 7%
            {"stock_code": "000002", "short_name": "测试B", "high": 10.0, "close": 9.6, "change_pct": 1.0},   # 4%
            {"stock_code": "000003", "short_name": "ST测试", "high": 10.0, "close": 8.0, "change_pct": -5.0}, # excluded ST
        ]
    )
    assert dd["count"] == 1
    assert dd["sample_count"] == 2
    assert dd["top_samples"][0]["drawdown_pct"] == 9.0

    bars = {
        "000001": [{"close": 10.0}] * 29 + [{"close": 11.0}],  # above MA30
        "000002": [{"close": 10.0}] * 29 + [{"close": 8.0}],   # below MA30
    }
    br = compute_market_breadth_index(bars, ma_window=30)
    assert br["score"] == 50.0
    assert br["sample_count"] == 2

    fg = compute_fear_greed_index(
        up_coverage_pct=20.0,
        breadth_score=15.0,
        drawdown_gt7_count=200,
        limit_up_count=20,
        limit_down_count=80,
    )
    assert fg["score"] is not None and fg["score"] <= 25.0
    assert fg["label"] in {"极度恐慌", "恐慌"}


def test_sector_heat_extremes_failed_mainline_and_oversold_tech_screen():
    res = compute_sector_heat_extremes(
        [
            {"name": "银行", "change_pct": 3.5, "cum_5d_pct": 10.0, "rank_percentile": 98},
            {"name": "有色金属", "change_pct": -3.0, "cum_5d_pct": -11.0, "rank_percentile": 2},
            {"name": "机器人", "change_pct": -2.5, "cum_5d_pct": 8.0, "recent_peak_limit_ups": 70},
        ]
    )
    assert res["overheated"][0]["name"] == "银行"
    assert res["ice_cold"][0]["name"] == "有色金属"
    assert any(x["name"] == "机器人" for x in res["failed_prior_mainlines"])

    tech = build_oversold_tech_hardware_screen(
        [
            {"stock_code": "688525", "short_name": "佰维存储", "sw_industry": "电子", "period_amount_yi": 500, "drawdown_from_high_pct": 75},
            {"stock_code": "600183", "short_name": "生益科技", "sw_industry": "电子", "period_amount_yi": 420, "drawdown_from_high_pct": 62},
            {"stock_code": "300308", "short_name": "中际旭创", "sw_industry": "通信", "period_amount_yi": 800, "drawdown_from_high_pct": 60, "starred": True},
        ]
    )
    assert any(x["short_name"] == "佰维存储" for x in tech["excluded_cyclical"])
    golden_names = [x["short_name"] for x in tech["golden_candidates"]]
    assert "中际旭创" in golden_names and "生益科技" in golden_names


def test_hot_money_win_rate_turnover_estimate_spiral_chan_margin_and_bottom_pattern():
    hm = compute_hot_money_win_rate(
        [
            {"seat_name": "国泰君安宜昌沿江大道", "stock_code": "300133", "short_name": "华策影视", "trade_date": "2026-12-10", "next_day_return_pct": -3.2},
            {"seat_name": "国泰君安宜昌沿江大道", "stock_code": "000001", "short_name": "平安", "trade_date": "2026-12-11", "next_day_return_pct": 6.1},
            {"seat_name": "中信北京呼家楼", "stock_code": "300133", "short_name": "华策影视", "trade_date": "2026-12-10", "next_day_return_pct": -3.2},
        ]
    )
    assert hm["sample_count"] == 3
    assert hm["overall_win_rate_pct"] == 33.3
    assert hm["seat_links"][0]["pair"] == ["呼家楼", "消闲派"]

    est = estimate_full_day_turnover(8550.0, now_cst=datetime(2026, 12, 12, 11, 30, tzinfo=TZ))
    assert est["elapsed_minutes"] == 120
    assert est["estimated_full_day_yi"] == 15000.0

    sp = evaluate_downward_spiral_conditions(
        sh_sz_trillion=1.05,
        prev_trillion=1.40,
        index_change_pct=0.2,
        breadth_score=14.0,
        prev_strength_mean_pct=1.2,
        hot_money_win_rate_pct=60.0,
        national_team_net_yi=100.0,
        us_tech_change_pct=0.8,
    )
    assert sp["met_count"] >= 3

    # Alternating waves for Chan structure
    klines = [
        {"trade_date": f"2026-11-{i+1:02d}", "high": v + 0.5, "low": v - 0.5, "close": v}
        for i, v in enumerate([10, 11, 12, 13, 12, 11, 10, 11, 12, 14, 13, 12, 11, 12, 13])
    ]
    ch = detect_index_chan_structure(klines)
    assert ch["status"] == "OK"
    assert len(ch["strokes"]) >= 2

    mb = build_margin_and_bond_risk_card(margin_latest_yi=21000, margin_peak_yi=29000, maintenance_ratio_pct=250.0, bond_etf_10d_change_pct=-1.8)
    assert mb["margin_drop_from_peak_yi"] == 8000.0
    assert mb["bond_redemption_risk"] is True

    # Bottom small volume burst + upturn
    bot_bars = [{"close": 15.0 - i * 0.25, "volume": 100} for i in range(18)] + [
        {"close": 10.6, "volume": 240},
        {"close": 11.1, "volume": 260},
    ]
    pat = detect_bottom_volume_upturn(bot_bars)
    assert pat["matched"] is True
    assert pat["label"] == "底部小爆量+翘头"


def test_knowledge_base_logic_notes_calendar_and_intraday_brief(tmp_path):
    kb_dir = tmp_path / "kb"
    save_knowledge_doc("冰点止跌复盘", "当市场出现缩量地量见地价且指数横盘时，空方抛压衰减匹配多方承接，2018年和2023年均如此止跌。", kb_dir=kb_dir)
    hits = search_knowledge_base("缩量地量见地价 2018年 止跌", kb_dir=kb_dir)
    assert len(hits) == 1
    ans = ask_knowledge_coach("缩量地量见地价怎么看", kb_dir=kb_dir, use_gemini=False)
    assert "地量见地价" in ans["answer"]

    logic_file = tmp_path / "logic.json"
    upsert_stock_logic_note("300308", short_name="中际旭创", logic_summary="光通信核心，FCC利空已计价", official_check="已核对", starred=True, funnel_stage="聚焦Top5", file_path=logic_file)
    notes = list_stock_logic_notes(file_path=logic_file, starred_only=True)
    assert len(notes) == 1 and notes[0]["stock_code"] == "300308"

    cal_file = tmp_path / "cal.json"
    add_calendar_event("2026-12-18", "华为鸿蒙新品发布会", themes=["华为", "鸿蒙"], region="国内", file_path=cal_file)
    upcoming = list_upcoming_calendar_events(as_of_date="2026-12-12", horizon_days=14, file_path=cal_file)
    assert len(upcoming) == 1 and upcoming[0]["days_until"] == 6

    md = build_intraday_pulse_markdown(
        observed_turnover_yi=8550.0,
        drawdown_gt7_count=190,
        futures={"rows": [{"name": "纳斯达克100期货", "change_pct": -1.2}], "open_bias": "外盘期货跳水承压"},
        now_cst=datetime(2026, 12, 12, 11, 30, tzinfo=TZ),
    )
    assert "15000.0" in md
    assert "190" in md
    assert "纳斯达克100期货" in md


def test_market_pulse_router_endpoints(monkeypatch, tmp_path):
    monkeypatch.setattr("server.common.knowledge_base.DEFAULT_KB_DIR", tmp_path / "kb")
    monkeypatch.setattr("server.common.knowledge_base.DEFAULT_LOGIC_FILE", tmp_path / "logic.json")
    monkeypatch.setattr("server.common.knowledge_base.DEFAULT_CALENDAR_FILE", tmp_path / "cal.json")

    app = FastAPI()
    app.include_router(mp_router.router, prefix="/api")
    client = TestClient(app)

    assert client.post("/api/market-pulse/calendar", json={"event_date": "2026-12-20", "title": "FOMC议息", "region": "海外"}).status_code == 200
    assert len(client.get("/api/market-pulse/calendar?as_of_date=2026-12-12").json()["events"]) == 1

    assert client.post("/api/market-pulse/logic-notes", json={"stock_code": "600519", "short_name": "贵州茅台", "logic_summary": "大消费核心", "starred": True}).status_code == 200
    assert len(client.get("/api/market-pulse/logic-notes?starred_only=true").json()["notes"]) == 1

    assert client.post("/api/market-pulse/knowledge", json={"title": "周期心法", "content": "冰点期重在缩量地量见地价与游资胜率观察。"}).status_code == 200
    ask = client.post("/api/market-pulse/knowledge/ask", json={"question": "冰点期怎么看缩量地量", "use_gemini": False})
    assert ask.status_code == 200 and "地量见地价" in ask.json()["answer"]

    brief = client.get("/api/market-pulse/intraday-brief?observed_yi=8550&drawdown_gt7=120&fetch_live=false")
    assert brief.status_code == 200 and "120" in brief.json()["markdown"]

    tl = client.get("/api/market-pulse/theme-leaders/huawei_chain")
    assert tl.status_code == 200
    assert tl.json()["theme_name"] == "华为全产业链与鸿蒙生态"


def test_classify_theme_leaders_and_ebb_red_warning():
    from biz.review.mainline_radar import classify_theme_leaders_and_ebb

    res = classify_theme_leaders_and_ebb(
        [
            {"stock_code": "000001", "short_name": "空间老龙", "change_pct": -5.8, "amount_yi": 25.0, "drawdown_pct": 9.2, "return_5d_pct": 42.0, "streak_days": 4, "above_ma5": False},
            {"stock_code": "000002", "short_name": "容量大中军", "change_pct": -2.4, "amount_yi": 88.0, "drawdown_pct": 4.1, "return_5d_pct": 12.0, "streak_days": 0, "above_ma5": False},
            {"stock_code": "000003", "short_name": "抗跌新龙", "change_pct": 6.5, "amount_yi": 18.0, "drawdown_pct": 1.2, "return_5d_pct": 10.0, "streak_days": 1, "above_ma5": True},
            {"stock_code": "000004", "short_name": "跟风大跌A", "change_pct": -6.2, "amount_yi": 9.0, "drawdown_pct": 7.5, "return_5d_pct": 3.0, "streak_days": 0, "above_ma5": False},
        ],
        theme_name="华为全产业链与鸿蒙生态",
        cum_5d_pct=9.5,
        today_avg_pct=-2.0,
    )
    roles = {x["role"]: x["short_name"] for x in res["leaders"]}
    assert roles["空间龙"] == "空间老龙"
    assert roles["容量中军"] == "容量大中军"
    assert roles["领涨龙一"] == "抗跌新龙"
    assert res["ebb_alert"]["level"] == "RED"
    assert "退潮警告" in res["ebb_alert"]["badge"]
    assert len(res["ebb_alert"]["triggers"]) >= 3


def test_semantic_knowledge_base_caching_and_new_pulse_gemini_endpoints(monkeypatch, tmp_path):
    import base64
    from types import SimpleNamespace
    from server.common.knowledge_base import save_knowledge_doc, search_knowledge_base

    kb_dir = tmp_path / "kb"
    save_knowledge_doc("周期退潮笔记", "高位接力资金分歧加剧时，应优先控制回撤并等待新主线试错。", kb_dir=kb_dir)
    save_knowledge_doc("硬件放量笔记", "光通信与算力硬件在 20 日均线附近缩量企稳后放量反包。", kb_dir=kb_dir)

    embed_calls: list[list[str]] = []

    class _FakeModels:
        def embed_content(self, **kwargs):
            contents = kwargs["contents"]
            embed_calls.append(contents)
            vecs = []
            for item in contents:
                if "退潮" in item or "分歧" in item or "冰点" in item:
                    vecs.append(SimpleNamespace(values=[1.0, 0.0]))
                else:
                    vecs.append(SimpleNamespace(values=[0.0, 1.0]))
            return SimpleNamespace(embeddings=vecs)

    fake_client = SimpleNamespace(models=_FakeModels())
    hits1 = search_knowledge_base("情绪退潮冰点期", kb_dir=kb_dir, use_embeddings=True, embedding_client=fake_client)
    assert hits1 and hits1[0]["title"] == "周期退潮笔记"
    assert hits1[0]["retrieval_mode"] == "semantic"
    assert (kb_dir / ".embeddings.json").is_file()
    assert len(embed_calls) == 2  # 1 batch for docs + 1 for query

    # Second query reuses cached doc embeddings -> only 1 embed call for the query!
    hits2 = search_knowledge_base("情绪冰点怎么防回撤", kb_dir=kb_dir, use_embeddings=True, embedding_client=fake_client)
    assert hits2 and hits2[0]["title"] == "周期退潮笔记"
    assert len(embed_calls) == 3

    monkeypatch.setattr(
        mp_router,
        "verify_rumor_or_catalyst",
        lambda claim, stock_label=None, model=None: {
            "model": "gemini-4-hydrogen",
            "verdict": "暂无权威信源",
            "official_check": "传闻待证",
            "confidence": 0.4,
            "summary": "暂未检索到官方公告。",
            "key_facts": [],
            "invalidation_risk": "需以交易所公告为准",
            "related_tickers": [stock_label] if stock_label else [],
            "citations": [{"title": "巨潮资讯", "url": "https://www.cninfo.com.cn"}],
        },
    )
    monkeypatch.setattr(
        mp_router,
        "analyze_multimodal_media",
        lambda media_bytes, mime_type, prompt=None, filename=None, model=None: {
            "model": "gemini-4-hydrogen",
            "mime_type": mime_type,
            "filename": filename,
            "media_kind": "kline_chart",
            "headline": "缩量回踩企稳",
            "core_catalysts": ["AI 算力"],
            "financial_or_price_signals": ["MA20 支撑有效"],
            "risk_and_invalidation": ["跌破 MA20 失效"],
            "mentioned_tickers": ["300308"],
            "actionable_summary": "观察次日放量确认。",
        },
    )

    app = FastAPI()
    app.include_router(mp_router.router, prefix="/api")
    client = TestClient(app)

    r_verify = client.post("/api/market-pulse/verify-rumor", json={"claim": "某公司拿下百亿大单", "stock_label": "300308"})
    assert r_verify.status_code == 200
    assert r_verify.json()["result"]["official_check"] == "传闻待证"

    b64_png = "data:image/png;base64," + base64.b64encode(b"\x89PNG\r\n\x1a\n12345678").decode("ascii")
    r_media = client.post(
        "/api/market-pulse/analyze-media",
        json={"data_base64": b64_png, "mime_type": "image/png", "filename": "kline.png"},
    )
    assert r_media.status_code == 200
    assert r_media.json()["result"]["media_kind"] == "kline_chart"

    r_bad = client.post(
        "/api/market-pulse/analyze-media",
        json={"data_base64": "not-valid-base64!!!", "mime_type": "image/png"},
    )
    assert r_bad.status_code == 422

    # Transcribe audio + auto-save to knowledge base
    monkeypatch.setattr("server.common.knowledge_base.DEFAULT_KB_DIR", tmp_path / "kb_audio")
    monkeypatch.setattr(
        mp_router,
        "transcribe_audio",
        lambda audio_bytes, mime_type, language_codes=None, model=None: {
            "model": "gemini-3.5-transcribe",
            "mime_type": mime_type,
            "transcript": "今日复盘：缩量回踩 20 日均线后企稳。",
        },
    )
    b64_mp3 = "data:audio/mpeg;base64," + base64.b64encode(b"ID3test-audio-bytes").decode("ascii")
    r_tr = client.post(
        "/api/market-pulse/transcribe-audio",
        json={"data_base64": b64_mp3, "mime_type": "audio/mpeg", "save_to_kb": True, "kb_title": "盘后口述复盘"},
    )
    assert r_tr.status_code == 200
    assert "20 日均线" in r_tr.json()["result"]["transcript"]
    assert r_tr.json()["saved_doc"]["title"] == "盘后口述复盘"

    # Briefing multi-speaker podcast
    monkeypatch.setattr(
        mp_router,
        "generate_briefing_podcast_script",
        lambda text, title="", model=None: [
            {"speaker": "主理人", "text": "早安！"},
            {"speaker": "交易员", "text": "今日重点看算力硬件。"},
        ],
    )
    monkeypatch.setattr(
        mp_router,
        "synthesize_dialogue_wav",
        lambda turns, model=None: {
            "model": "gemini-3.8-flash-tts",
            "mime_type": "audio/wav",
            "audio_base64": base64.b64encode(b"RIFF" + b"\x00" * 44).decode("ascii"),
            "bytes": 48,
            "path": None,
        },
    )
    r_pod = client.post(
        "/api/market-pulse/briefing-podcast",
        json={"briefing_text": "早盘要点：海外算力链走强，国内光模块业绩超预期。", "title": "盘前早报"},
    )
    assert r_pod.status_code == 200
    assert len(r_pod.json()["turns"]) == 2
    assert r_pod.json()["audio"]["mime_type"] == "audio/wav"

    # Infographic / layered SVG
    monkeypatch.setattr(
        mp_router,
        "generate_infographic",
        lambda prompt, task="image", aspect_ratio="16:9", image_size="2K", model=None: {
            "model": "gemini-nano-banana-3",
            "task": task,
            "mime_type": "image/png",
            "image_base64": base64.b64encode(b"\x89PNG\r\n\x1a\n1234").decode("ascii"),
            "svg_text": "<svg></svg>" if task == "svg_layering" else None,
            "caption": "ok",
        },
    )
    r_inf = client.post(
        "/api/market-pulse/generate-infographic",
        json={"prompt": "光模块产业链结构图", "task": "svg_layering"},
    )
    assert r_inf.status_code == 200
    assert r_inf.json()["result"]["svg_text"] == "<svg></svg>"


def test_market_pulse_overview_bounds_slow_sections(monkeypatch):
    import time
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    import server.api.routers.market_pulse as mp_router

    monkeypatch.setattr(mp_router, "_OVERVIEW_SECTION_TIMEOUT_SECONDS", 0.15)
    monkeypatch.setattr(mp_router, "_optional_engine", lambda: object())

    def _slow(*args, **kwargs):
        time.sleep(1.5)
        return {"status": "ok"}

    monkeypatch.setattr(mp_router, "collect_market_pulse_snapshot", _slow)
    monkeypatch.setattr(mp_router, "fetch_global_index_futures", _slow)
    monkeypatch.setattr(mp_router, "analyze_mainlines_and_emerging", _slow)
    monkeypatch.setattr(mp_router, "fetch_multi_source_flash", _slow)
    monkeypatch.setattr(mp_router, "fetch_china_macro_snapshot", _slow)
    monkeypatch.setattr(mp_router, "build_retail_sentiment_brief", lambda *a, **k: {"status": "ok"})
    monkeypatch.setattr(mp_router, "list_upcoming_calendar_events", lambda **k: [])

    app = FastAPI()
    app.include_router(mp_router.router, prefix="/api")
    client = TestClient(app)

    t0 = time.monotonic()
    resp = client.get("/api/market-pulse/overview?trade_date=2026-12-15&fetch_live=true")
    elapsed = time.monotonic() - t0
    assert resp.status_code == 200
    assert elapsed < 1.2
    body = resp.json()
    assert body["status"] == "ok"
    assert body["global_futures"]["status"] == "TIMEOUT"
    assert body["mainline_radar"]["status"] == "TIMEOUT"
