from unittest import mock

from biz.review import daily_reports


def test_briefing_facts_show_grouped_external_watchlist_and_filtered_notices():
    context = {
        "cutoff_at": "2026-11-29T08:00:00+08:00",
        "events": {"status": "EMPTY"},
        "us_market_close": {
            "session_date": "2026-11-27",
            "rows": [
                {"symbol": "sp500", "display_name": "美股标普500", "price": 7297.49, "change_pct": 1.6},
                {"symbol": "nasdaq", "display_name": "美股纳斯达克", "price": 24129.5, "change_pct": 2.31},
                {"symbol": "dow", "display_name": "美股道琼斯", "price": 50774.94, "change_pct": 1.18},
            ],
            "headlines": [],
        },
        "indices": {"rows": [{"index_code": "000001", "close": 3500.5, "change_pct": 1.234}]},
        "external_market": {"rows": [
            {"symbol": "a50", "display_name": "富时中国A50期货", "availability": "available", "change_pct": -0.09},
            {"symbol": "us_semiconductor", "display_name": "美股半导体ETF", "availability": "available", "change_pct": 4.76},
        ]},
        "watchlist": {
            "leaders": [{"stock_code": "300324", "short_name": "旋极信息", "change_pct": 20.04, "amount": 3_048_000_000}],
            "decliners": [{"stock_code": "601988", "short_name": "中国银行", "change_pct": -1.5, "amount": 900_000_000}],
            "strategy_pool": {
                "status": "OBSERVED", "total_allow": 12,
                "rows": [{"stock_code": "002026", "stock_name": "山东威达", "change_pct": 10.02,
                          "short_term_score": 82.1, "capital_score": 94.4, "technical_score": 97.6,
                          "event_risk_level": "LOW", "chase_risk_status": "PASS"}],
            },
            "holdings": [{"stock_code": "300133", "short_name": "华策影视", "shares": 8300}],
            "focus_notices": [{"stock_code": "300133", "short_name": "华策影视", "title": "股东减持计划公告", "column_name": "减持"}],
            "material_notices": [{"stock_code": "000001", "short_name": "平安银行", "title": "年度业绩快报", "column_name": "业绩快报"}],
        },
    }
    digest = {
        "review_date": "2026-11-27",
        "market_structure_json": {"up_coverage": 0.965, "return_median_pct": 6.91, "total_amount": 2_020_000_000_000, "amount_change_pct": 52.1},
        "industry_rotation_json": {"status": "available", "leaders": [{"industry_name": "电子", "median_return_pct": 10.02}],
                                   "laggards": [{"industry_name": "银行", "median_return_pct": -1.17}], "rank_correlation": -0.33, "rotation_state": "轮动"},
        "factor_validation_json": {"status": "available", "factors": [{"label": "市场弹性", "spread_pct_points": 9.74}]},
    }
    text = daily_reports._briefing_facts(digest, "2026-11-30", context)
    assert "美股标普500 7297.49（+1.60%）" in text
    assert "美股半导体ETF +4.76% → 映射关注：**半导体/芯片**" in text
    assert "上证指数 3500.50（+1.23%）" in text
    assert "300324 旋极信息(+20.04%/30.5亿)" in text
    assert "| 002026 | 山东威达 | +10.02% | 82.1 | 94.4 | 97.6 | 事件LOW |" in text
    assert "【风险:减持】300133 华策影视：股东减持计划公告" in text
    assert "000001 平安银行：年度业绩快报" in text


def test_merge_us_close_from_external_fills_missing_cash_indices():
    us_close = {"session_date": "2026-11-27", "rows": [], "headlines": []}
    context = {"external_market": {"rows": [
        {"symbol": "nasdaq", "display_name": "美股纳斯达克", "price": 24129.5, "change_pct": 2.31,
         "availability": "available", "market_time": "2026-11-28 02:29:32", "captured_at": "2026-11-28 03:00:00", "source": "em"},
        {"symbol": "sp500", "display_name": "美股标普500", "price": 7297.49, "change_pct": 1.60,
         "availability": "available", "market_time": "2026-11-28 02:03:11", "captured_at": "2026-11-28 03:00:00", "source": "em"},
    ]}}
    merged = daily_reports._merge_us_close_from_external(us_close, context)
    assert [r["symbol"] for r in merged["rows"]] == ["nasdaq", "sp500"]


def test_material_notice_filter_drops_routine_and_keeps_risk_or_material():
    assert not daily_reports._is_material_notice("关于召开2026年第三次临时股东会通知公告")
    assert not daily_reports._is_material_notice("关于使用部分闲置募集资金进行现金管理的公告")
    assert daily_reports._is_material_notice("关于控股股东减持股份计划的公告")
    assert daily_reports._is_material_notice("2026年度业绩快报公告")
