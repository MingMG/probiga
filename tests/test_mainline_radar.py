# -*- coding: utf-8 -*-
from __future__ import annotations

from biz.review.deduction_data import build_deduction_plan
from biz.review.deduction_studio import render_deduction_html
from biz.review.mainline_radar import (
    analyze_mainlines_and_emerging,
    classify_catalyst_item,
    match_theme_families,
    render_mainline_radar_markdown,
)


def test_huawei_and_consumer_families_match_domestic_and_overseas_catalysts():
    assert "huawei_chain" in match_theme_families("华为鸿蒙智行新品发布会临近，昇腾算力链异动")
    assert "huawei_chain" in match_theme_families("Huawei Ascend chip demand rises in China AI servers")
    assert "consumer" in match_theme_families("中央经济工作会议强调大力提振大消费、加力扩围以旧换新与首发经济")
    assert "consumer" in match_theme_families("China stimulus targets domestic demand and consumption trade-in")


def test_classify_catalyst_item_distinguishes_authoritative_overseas_and_rumor():
    rumor = classify_catalyst_item("网传华为昇腾新一代芯片将大幅追加国内封测订单，市场小作文发酵", source="股吧热议")
    assert rumor["verification"] == "UNVERIFIED_RUMOR"
    assert rumor["is_rumor"] is True
    assert "huawei_chain" in rumor["families"]

    overseas = classify_catalyst_item(
        "Nvidia unveils next-gen Blackwell optical data center roadmap",
        source="CNBC Tech",
        origin="overseas",
    )
    assert overseas["verification"] == "OVERSEAS_MEDIA"
    assert overseas["is_rumor"] is False
    assert "ai_compute" in overseas["families"]

    domestic = classify_catalyst_item("商务部印发提振消费与以旧换新政策方案", source="财联社", origin="domestic")
    assert domestic["verification"] == "AUTHORITATIVE"
    assert "consumer" in domestic["families"]


def test_analyze_mainlines_identifies_current_mainline_and_emerging_huawei_consumer():
    dates = ["2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11", "2026-12-12"]
    # AI算力连续4天上榜 -> 当前主线；华为概念与大消费仅今天低位首次冒头 + 催化 -> 潜在新主线
    history_rows = [
        {"snapshot_date": "2026-12-08", "rank": 1, "concept_name": "算力租赁", "change_pct": 3.2},
        {"snapshot_date": "2026-12-09", "rank": 1, "concept_name": "光模块CPO", "change_pct": 4.1},
        {"snapshot_date": "2026-12-10", "rank": 2, "concept_name": "人工智能", "change_pct": 2.5},
        {"snapshot_date": "2026-12-12", "rank": 1, "concept_name": "算力", "change_pct": 2.8},
        {"snapshot_date": "2026-12-12", "rank": 3, "concept_name": "华为鸿蒙", "change_pct": 3.4},
        {"snapshot_date": "2026-12-12", "rank": 4, "concept_name": "大消费", "change_pct": 2.1},
    ]
    radar = analyze_mainlines_and_emerging(
        None,
        "2026-12-12",
        concept_history_override=(dates, history_rows),
        existing_events=[
            {"title": "多部门部署提振消费专项行动，扩大以旧换新补贴范围", "source": "财联社", "publish_time": "2026-12-12 08:30"},
            {"title": "网传华为鸿蒙PC及昇腾生态将迎重磅合作（未证实小作文）", "source": "市场热议", "publish_time": "2026-12-12 10:15"},
        ],
        overseas_headlines_override=[
            {"title": "Nvidia data center GPU orders beat estimates", "source": "CNBC Tech", "published_at": "2026-12-12"},
            {"title": "China stimulus hopes boost consumer and retail stocks", "source": "CNBC Markets", "published_at": "2026-12-12"},
        ],
        external_market_rows=[
            {"symbol": "us_ai", "display_name": "美股人工智能ETF", "change_pct": 2.9},
        ],
        fetch_live_overseas=False,
    )

    cur_keys = [m["family_key"] for m in radar["current_mainlines"]]
    em_keys = [e["family_key"] for e in radar["emerging_candidates"]]
    assert "ai_compute" in cur_keys
    assert "huawei_chain" in em_keys
    assert "consumer" in em_keys
    assert len(radar["rumor_watch"]) == 1
    assert radar["rumor_watch"][0]["verification_label"] == "未证实传闻/小作文"
    assert "盘面已有正向异动" in radar["rumor_watch"][0]["tape_resonance"]

    md_brief = render_mainline_radar_markdown(radar, mode="briefing")
    md_rev = render_mainline_radar_markdown(radar, mode="review")
    assert "今日主线延续与可能走出的潜在新主线" in md_brief
    assert "当前主线追踪与潜在新主线预判" in md_rev
    assert "华为全产业链与鸿蒙生态" in md_rev
    assert "大消费、扩内需与服务业" in md_rev
    assert "未证实传闻/小作文" in md_rev


def test_deduction_plan_and_html_include_slide_3_mainline_and_emerging():
    radar = {
        "schema_version": "probiga.mainline-radar.v1",
        "trade_date": "2026-12-12",
        "lookback_days": 5,
        "current_mainlines": [
            {"family_key": "ai_compute", "name": "AI、算力与通信产业链", "stage": "持续主升", "days_in_5d": 4, "evidence": "近5日上榜 4 天"}
        ],
        "emerging_candidates": [
            {
                "family_key": "huawei_chain",
                "name": "华为全产业链与鸿蒙生态",
                "stage": "潜在新主线启动",
                "evidence": "低位首次冒头（今日 +3.40%）",
                "invalidation_condition": "次日翻绿跌破启动低点或传闻澄清。",
            }
        ],
        "overseas_highlights": [{"source": "CNBC Tech", "title": "Nvidia optical demand accelerates"}],
        "rumor_watch": [{"title": "网传华为生态大单", "tape_resonance": "盘面已有正向异动（仍须防澄清）"}],
    }
    plan = build_deduction_plan(
        {
            "trade_date": "2026-12-12",
            "prev_trade_date": "2026-12-11",
            "sample_count": 5000,
            "coverage": 0.99,
            "market_structure": {"up_coverage": 0.68, "return_median_pct": 1.1, "market_cap_weighted_return_pct": 0.8},
            "industry_rotation": {"leaders": [], "laggards": [], "rank_correlation": 0.2, "top3_overlap_count": 1, "rotation_state": "轮动"},
            "factor_validation": {"factors": []},
            "indices": {},
            "turnover_series": [],
            "ths_sectors": [],
            "top_gainers": [],
            "prev_hot_feedback": [],
            "decliners": [],
            "chart_cards": [],
            "mainline_radar": radar,
        }
    )
    assert len(plan["slides"]) == 7
    assert "当前主线与潜在新主线预判" in plan["slides"][2]["tag"]
    assert "华为全产业链与鸿蒙生态" in plan["slides"][2]["narration"]

    html = render_deduction_html(plan, slide_index=3, video_mode=True)
    assert "当前主线（近5–10日持续性判定）" in html
    assert "可能走出的潜在新主线" in html
    assert "华为全产业链与鸿蒙生态" in html
    assert "未证实小作文" in html
