from datetime import date
from sqlalchemy import create_engine, text

from biz.review.seat_intelligence import classify_seat, compute_seat_90d_stats


def test_classify_seat_recognizes_merged_broker_names_and_marks_reference_basis():
    z = classify_seat("国泰海通证券股份有限公司上海长宁区江苏路证券营业部")
    assert "章盟主" in z["alias"] and z["basis"] == "market_reference_not_verified_identity"
    f = classify_seat("开源证券股份有限公司西安西大街证券营业部")
    assert "方新侠" in f["alias"] and f["category"] == "hot_money"
    lhasa = classify_seat("东方财富证券股份有限公司拉萨金融城南环路证券营业部")
    assert "拉萨" in lhasa["alias"] and lhasa["category"] == "retail_lhasa"
    nb = classify_seat("深股通专用")
    assert nb["category"] == "northbound" and nb["basis"] == "public_channel"


def test_compute_seat_90d_stats_enforces_strict_pit_no_lookahead(monkeypatch):
    import biz.review.seat_intelligence as subject
    subject._STATS_CACHE.clear()
    engine = create_engine("sqlite:///:memory:")
    monkeypatch.setattr(subject, "routed_read_engine", lambda _stmt, eng: eng)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INTEGER)"))
        conn.execute(text(
            "CREATE TABLE st_a_list_info (trade_date TEXT, stock_code TEXT, operate_name TEXT, a_net_amount REAL, reason TEXT)"
        ))
        conn.execute(text(
            "CREATE TABLE sm_stock_kline (stock_code TEXT, trade_date TEXT, k_type INTEGER, adjust_type INTEGER, open REAL, close REAL, pre_close REAL)"
        ))
        # SQLite doesn't support MySQL FORCE INDEX syntax; patch text wrapper only for FORCE INDEX
        for d in ("2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27", "2026-11-30"):
            conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": d})
        seat = "开源证券股份有限公司西安西大街证券营业部"
        # 3 completed historical events (event <= 11-26 so next_day <= 11-27) + 1 same-day 11-27 event whose next_day is 11-30 (must be excluded!)
        for ev_d, nxt_d, o, c in (
            ("2026-11-23", "2026-11-24", 10.2, 10.5),
            ("2026-11-24", "2026-11-25", 10.1, 10.3),
            ("2026-11-25", "2026-11-26", 9.9, 10.1),
            ("2026-11-27", "2026-11-30", 12.0, 12.0),  # +20% future bar that MUST NOT leak into as_of=2026-11-27
        ):
            conn.execute(text("INSERT INTO st_a_list_info VALUES (:d, '300502', :s, 20000000, '日涨幅达到15%的前5只证券')"), {"d": ev_d, "s": seat})
            conn.execute(text("INSERT INTO sm_stock_kline VALUES ('300502', :nd, 1, 0, :o, :c, 10.0)"), {"nd": nxt_d, "o": o, "c": c})

    orig_text = subject.text
    monkeypatch.setattr(subject, "text", lambda sql: orig_text(sql.replace("FORCE INDEX (uk_sm_stock_kline_business)", "")))
    res = compute_seat_90d_stats(engine, [seat], as_of_date=date(2026, 11, 27))
    st = res[seat]
    assert st["status"] == "OBSERVED"
    assert st["sample_count"] == 3  # 2026-11-27 event excluded!
    assert st["next_close_win_rate"] == 1.0
    assert st["avg_next_close_pct"] == 3.0
