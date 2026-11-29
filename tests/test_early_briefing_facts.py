from unittest import mock

from biz.review import daily_reports


def test_briefing_facts_show_indices_and_cap_notices():
    context = {
        "cutoff_at": "2026-11-29T08:00:00+08:00", "events": {"status": "EMPTY"},
        "indices": {"rows": [{"index_code": "000001", "close": 3500.5, "change_pct": 1.234}]},
        "notices": {"status": "OBSERVED", "rows": [{"stock_code": "000001", "title": f"n{i}"} for i in range(5)]},
        "external_market": {"rows": [{"symbol": "x", "display_name": "A50", "availability": "available",
                                      "change_pct": 1.15, "market_time": "2026-11-28T05:20:00"}]},
    }
    with mock.patch.object(daily_reports, "render_compact_review", return_value="REVIEW"):
        text = daily_reports._briefing_facts({"review_date": "2026-11-27"}, "2026-11-30", context)
    assert "- 上证指数 3500.50（+1.23%）" in text
    assert "- A50 +1.15%" in text
    assert text.count("000001 n") == 3 and "000001 另有 2 条公告" in text
