from biz.review import daily_reports


def test_briefing_facts_show_grouped_external_aligned_pool_and_filtered_notices():
    context = {
        "cutoff_at": "2026-11-29T08:00:00+08:00",
        "events": {"status": "EMPTY"},
        "us_market_close": {
            "session_date": "2026-11-27",
            "rows": [
                {"symbol": "nasdaq", "display_name": "美股纳斯达克", "price": 24129.5, "change_pct": 2.31},
                {"symbol": "sp500", "display_name": "美股标普500", "price": 7297.49, "change_pct": 1.6},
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
            "watch_pool_table": "## 次日观察票池（量化结构总览）\n\n| 股票 |\n|---|\n| 中际旭创（300308） |",
            "theme_stocks": [{"stock_code": "300308", "short_name": "中际旭创"}],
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
    assert "## 次日观察票池（量化结构总览）" in text
    assert "中际旭创（300308）" in text
    assert "策略核心候选" not in text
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
    assert merged["rows"][0]["captured_at"].endswith("+08:00")
    # Regression: previously persisted naive captured_at must compare cleanly against tz-aware cutoff.
    from datetime import datetime
    from unittest import mock
    digest = {"factor_validation_json": {"early_briefing": {"us_market_close": {
        "session_date": "2026-11-27",
        "rows": [{"symbol": "nasdaq", "display_name": "美股纳斯达克", "change_pct": 2.31,
                  "captured_at": "2026-11-28 03:00:00", "market_time": "2026-11-28 02:29:32", "source": "em"}],
    }}}}
    with mock.patch.object(daily_reports, "fetch_us_cash_close", return_value=[]), \
         mock.patch.object(daily_reports, "read_records", return_value=[]):
        prior_us, _ = daily_reports._briefing_us_close(
            None, digest, "2026-11-30",
            datetime(2026, 11, 30, 9, 30, tzinfo=daily_reports.TZ),
            datetime(2026, 11, 29, 17, 30, tzinfo=daily_reports.TZ),
        )
    assert any(r["symbol"] == "nasdaq" for r in prior_us["rows"])


def test_material_notice_filter_drops_routine_and_keeps_risk_or_material():
    assert not daily_reports._is_material_notice("关于召开2026年第三次临时股东会通知公告")
    assert not daily_reports._is_material_notice("关于使用部分闲置募集资金进行现金管理的公告")
    assert daily_reports._is_material_notice("关于控股股东减持股份计划的公告")
    assert daily_reports._is_material_notice("2026年度业绩快报公告")
