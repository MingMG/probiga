import json
from datetime import date, datetime
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from server.api.routers import hot_data, market_home
from server.common.turnover_snapshot import _qmt_target_from_row, _row_insert_params, parse_eastmoney_turnover_response


DAY = date(2026, 11, 6)
DAY_TEXT = DAY.isoformat()


def test_live_snapshot_failure_keeps_safe_stage_and_database_errno():
    from sqlalchemy.exc import OperationalError
    from server.common.qmt_announcement_pit import QMTAnnouncementBlocked
    original = OperationalError('SELECT confidential', {'password': 'do-not-expose'},
                                Exception(3024, 'query interrupted'))
    failure = QMTAnnouncementBlocked('QMT_ANNOUNCEMENT_LIVE_BATCH_REPLY_DEADLINE',
                                     'market-board-live-snapshot')
    failure.__cause__ = original
    result = market_home._source_failure(failure)
    assert result['stage'] == 'market-board-live-snapshot'
    assert result['database_errno'] == 3024
    assert 'confidential' not in json.dumps(result) and 'do-not-expose' not in json.dumps(result)


def test_event_history_pages_equal_timestamps_across_sources_without_gaps(market_db):
    with market_db.begin() as c:
        for i in range(1, 76):
            c.execute(text("INSERT INTO sm_limit_up_event VALUES (:id,:day,'RESEAL',:code,'sample',"
                           "'2026-11-06 10:00:00','2026-11-06 10:00:01','2026-11-06 10:00:02',"
                           "'gj_big_qmt_inner',:basis,:evidence)"),
                      {"id": i, "day": DAY_TEXT, "code": f"{i:06d}", "basis": market_home.LIMIT_STATUS_BASIS,
                       "evidence": json.dumps({"at_limit": True, "sealed": True, "limit_status_basis": market_home.LIMIT_STATUS_BASIS})})
            c.execute(text("INSERT INTO sm_market_radar_event VALUES (:id,'stock_anomaly','UP',:code,NULL,"
                           "'2026-11-06 10:00:00','2026-11-06 10:00:03','qmt_full_tick_5level','{}')"),
                      {"id": i, "code": f"{i + 100:06d}"})
    seen, cursor = [], None
    for _ in range(5):
        page = market_home.monitor_events(DAY_TEXT, before=cursor)
        seen.extend(row["stock_code"] for row in page["events"])
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert len(seen) == len(set(seen)) == 150
    assert seen[:75] == [f"{i:06d}" for i in range(75, 0, -1)]
    assert seen[75:] == [f"{i+100:06d}" for i in range(75, 0, -1)]
    assert cursor is None


@pytest.mark.parametrize("cursor", ["bad", "2026-11-05 10:00:00|1|2", "2026-11-06 10:00:00|2|1"])
def test_event_history_rejects_invalid_cursor(cursor):
    with pytest.raises(HTTPException) as exc:
        market_home.monitor_events(DAY_TEXT, before=cursor)
    assert exc.value.status_code == 422


def test_concept_members_use_selected_session_quotes(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as connection:
        for statement in (
            "CREATE TABLE si_concept_code_ths (index_code TEXT, concept_code TEXT)",
            "INSERT INTO si_concept_code_ths VALUES ('885929','880001')",
            "CREATE TABLE si_concept_constituent_ths (query_key TEXT, query_type TEXT, stock_code TEXT, short_name TEXT)",
            "CREATE TABLE sm_stock_current (stock_code TEXT, price REAL, change_pct REAL, snapshot_at DATETIME)",
            "CREATE TABLE sm_stock_kline (stock_code TEXT, trade_date DATE, close REAL, pre_close REAL, change_pct REAL, k_type INT, adjust_type INT)",
            "INSERT INTO si_concept_constituent_ths VALUES ('880001','concept_code','000001','示例')",
            "INSERT INTO si_concept_constituent_ths VALUES ('885929','index_code','000001','示例')",
            "INSERT INTO si_concept_constituent_ths VALUES ('886109','index_code','000001','旧目录')",
            "INSERT INTO si_concept_constituent_ths VALUES ('880001','index_code','000002','同码不同类型')",
            "INSERT INTO sm_stock_current VALUES ('000001',80,-20,'2026-11-07 09:35:00')",
            "INSERT INTO sm_stock_kline VALUES ('000001','2026-11-06',11,10,NULL,1,0), ('000001','2026-11-07',100,11,809,1,0)",
        ):
            connection.exec_driver_sql(statement)

    def read(sql, params):
        with engine.connect() as connection:
            return [dict(row) for row in connection.execute(text(sql), params).mappings()]

    monkeypatch.setattr(hot_data, "_read_sql", read)
    result = hot_data.concept_stocks("880001", DAY_TEXT)
    assert result["membership_scope"] == "latest_catalog"
    assert hot_data.concept_stocks("886109", DAY_TEXT) == {
        "concept_code": "886109", "date": DAY_TEXT, "total": 0, "data": [], "membership_scope": "latest_catalog"
    }
    assert hot_data.concept_stocks("885929", DAY_TEXT)["data"] == result["data"]
    assert result["data"] == [{"stock_code": "000001", "short_name": "示例", "price": 11, "change_pct": 10}]


@pytest.fixture
def market_db(monkeypatch):
    engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    with engine.begin() as connection:
        for sql in (
            "CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INTEGER)",
            "CREATE TABLE sm_market_overview_daily (trade_date TEXT PRIMARY KEY, up_cnt INTEGER, total INTEGER)",
            "CREATE TABLE sm_stock_kline (id INTEGER PRIMARY KEY, stock_code TEXT, short_name TEXT, trade_date TEXT, close REAL, "
            "pre_close REAL, amount REAL, turnover_ratio REAL, data_source TEXT, quality_status TEXT, "
            "permission_status TEXT, k_type INTEGER, adjust_type INTEGER, etl_sync_at TEXT, "
            "open REAL DEFAULT 100, high REAL DEFAULT 110, low REAL DEFAULT 90, volume REAL DEFAULT 10)",
            "CREATE TABLE sm_index_kline (index_code TEXT, trade_date TEXT, trade_time TEXT, close REAL, "
            "change_pct REAL, amount REAL, k_type INTEGER, etl_sync_at TEXT)",
            "CREATE TABLE st_qmt_realtime_sync_receipt_v2 (receipt_id TEXT, source_provider TEXT, "
            "source_snapshot_token TEXT, source_generated_at TEXT, expected_count INTEGER, observed_count INTEGER, "
            "coverage REAL, published_at TEXT, capture_mode TEXT, quality_status TEXT, evidence_json TEXT, created_at TEXT)",
            "CREATE TABLE sm_stock_current (stock_code TEXT, short_name TEXT, price REAL, change_pct REAL, "
            "amount REAL, snapshot_at TEXT, batch_id TEXT, data_source TEXT, quality_status TEXT, permission_status TEXT)",
            "CREATE TABLE sm_market_radar_event (event_id INTEGER, event_type TEXT, direction TEXT, stock_code TEXT, "
            "sector_name TEXT, snapshot_at TEXT, created_at TEXT, data_source TEXT, detail_json TEXT)",
            "CREATE TABLE sm_limit_up_event (event_id INTEGER, trade_date TEXT, event_type TEXT, stock_code TEXT, "
            "short_name TEXT, event_at TEXT, source_snapshot_at TEXT, created_at TEXT, source_provider TEXT, "
            "limit_status_basis TEXT, evidence_json TEXT)",
            "CREATE TABLE st_market_field_capture_run (run_id TEXT, collector_build_sha TEXT, target_date TEXT, "
            "published_at TEXT, decision_at TEXT, capture_kind TEXT, provider TEXT, source_field TEXT, unit TEXT, "
            "status TEXT, expected_count INTEGER, fetched_count INTEGER, valid_count INTEGER, matched_count INTEGER, "
            "promoted_count INTEGER, semantic_sha256 TEXT, field_value_root_sha256 TEXT)",
            "CREATE TABLE st_market_field_capture_row (run_id TEXT, stock_code TEXT, trade_date TEXT, k_type INTEGER, "
            "adjust_type INTEGER, target_row_id INTEGER, field_value_decimal REAL, qmt_open REAL, qmt_high REAL, qmt_low REAL, qmt_close REAL, "
            "qmt_volume_shares REAL, qmt_amount REAL, qmt_data_source TEXT, qmt_quality_status TEXT, "
            "qmt_permission_status TEXT, validation_status TEXT, promoted_at TEXT, "
            "source_open REAL, source_high REAL, source_low REAL, source_close REAL, source_volume_shares REAL, "
            "source_amount REAL, raw_row_text TEXT, raw_payload BLOB, raw_payload_sha256 TEXT, snapshot_row_sha256 TEXT, "
            "captured_at TEXT, provider_observed_at_text TEXT, provider_observed_at TEXT, qmt_received_at TEXT, "
            "qmt_batch_id TEXT, qmt_data_version TEXT, target_prewrite_sha256 TEXT, target_fact_sha256 TEXT, validation_error TEXT)",
        ):
            connection.execute(text(sql))
        connection.execute(text("INSERT INTO si_trade_calendar VALUES (:day, 1)"), {"day": DAY_TEXT})
    for name in ("get_engine", "get_kline_engine", "get_current_engine"):
        monkeypatch.setattr(market_home, name, lambda: engine)
    monkeypatch.setattr(market_home, "read_live_indices", lambda *args, **kwargs: [])
    monkeypatch.setattr(market_home, "read_live_turnover", lambda *args, **kwargs: None)
    monkeypatch.setattr(market_home, "capture_live_ladder", lambda *args, **kwargs: None)
    market_home._cache.clear()
    yield engine
    market_home._cache.clear()
    engine.dispose()


def _stock(connection, code, close, *, day=DAY_TEXT, amount=100, turnover=2, source="qmt_datadir",
           quality="VERIFIED"):
    connection.execute(text("""
        INSERT INTO sm_stock_kline (stock_code,short_name,trade_date,close,pre_close,amount,turnover_ratio,
                                    data_source,quality_status,permission_status,k_type,adjust_type,etl_sync_at)
        VALUES (:code,:code,:day,:close,100,:amount,:turnover,:source,:quality,'SUPPORTED',1,0,:etl)
    """), {"code": code, "day": day, "close": close, "amount": amount, "turnover": turnover,
           "source": source, "quality": quality, "etl": f"{day} 16:00:00"})


def _index(connection, code, *, day=DAY_TEXT, trade_time="close", etl="after_close"):
    connection.execute(text("""
        INSERT INTO sm_index_kline VALUES (:code,:day,:trade_time,1000,-2,100,1,:etl)
    """), {"code": code, "day": day, "trade_time": f"{day} 15:00:00" if trade_time == "close" else trade_time,
           "etl": f"{day} 16:00:00" if etl == "after_close" else etl})


def test_close_drawdowns_use_verified_same_day_highs_and_strict_threshold(market_db):
    with market_db.begin() as connection:
        for code, price in (("000001", 93), ("000002", 92.99), ("000003", 100), ("000004", 101)):
            _stock(connection, code, price)
        _stock(connection, "000005", 50, source="unverified_vendor")
        connection.execute(text("UPDATE sm_stock_kline SET high=100"))
    board = market_home.build_market_board(DAY, now=datetime(2026, 11, 6, 20))
    result = board["close_drawdowns"]
    assert result["status"] == "partial"
    assert result["count"] == 1
    assert result["sample_count"] == 3
    assert result["expected_sample_count"] == 4
    assert result["rows"][0]["stock_code"] == "000002"
    assert result["rows"][0]["drawdown_pct"] == pytest.approx(7.01)


def test_close_drawdowns_distinguish_no_matches_from_missing_highs():
    stock = {"stock_code": "000001", "price": 100}
    complete = market_home._close_drawdowns([stock], [{"stock_code": "000001", "high": 100}])
    assert complete["count"] == 0 and complete["sample_count"] == 1
    missing = market_home._close_drawdowns([stock], [{"stock_code": "000001", "high": None}])
    assert missing["count"] is None and missing["sample_count"] == 0


def test_board_uses_only_verified_exact_session_and_keeps_unsupported_values_unknown(market_db):
    with market_db.begin() as connection:
        for i, value in enumerate((93, 95, 97, 99, 100, 101, 103, 105, 107), 1):
            _stock(connection, f"{i:06d}", value, amount=200 if value == 100 else 100)
        _stock(connection, "000010", 140, day="2026-11-05")
        _stock(connection, "000011", 150, source="unknown")
        _stock(connection, "000012", 160, quality="RAW")
        _stock(connection, "000013", 170)
        _stock(connection, "000013", 180)
        _index(connection, "000680")
        _index(connection, "000688", day="2026-11-05")
        _index(connection, "000300", trade_time="2026-11-05 15:00:00")
        _index(connection, "000905")

    result = market_home.build_market_board(DAY, now=datetime(2026, 11, 7))
    assert result["status"] == "partial"
    assert result["trade_date"] == DAY_TEXT
    assert result["as_of"] == "2026-11-06T15:00:00+08:00"
    assert result["sample_size"] == sum(row["count"] for row in result["distribution"]) == 9
    assert result["strong"] == {"up_3pct": 3, "down_3pct": 3}
    assert result["rankings"]["gainers"][0]["stock_code"] == "000009"
    assert result["rankings"]["losers"][0]["stock_code"] == "000001"
    assert [row["stock_code"] for row in result["rankings"]["amount"]][:3] == ["000005", "000001", "000002"]
    assert result["rankings"]["turnover"] == []
    assert {"rankings.turnover", "indices", "limit_ladder", "events"} <= set(result["unavailable_fields"])
    assert [row["index_code"] for row in result["indices"]] == ["000680"]
    assert result["indices"][0]["source"] == "sm_index_kline"
    overview = result["market_overview"]
    assert overview["total_count"] == 9
    assert overview["up_count"]+overview["flat_count"]+overview["down_count"] == 9
    assert overview["total_amount"] == 1000
    assert overview["trade_date"] == DAY_TEXT and overview["data_source"] == "sm_stock_kline"


def test_complete_close_survives_slower_quote_read_and_caches_exact_date(market_db, monkeypatch):
    with market_db.begin() as connection:
        _stock(connection, "000001", 103, source=sorted(market_home.VERIFIED_FREE_DAILY_ROW_SOURCES)[0],
               quality="SOURCE_VERIFIED")
        for code in market_home.INDEX_NAMES:
            _index(connection, code)

    elapsed = 0.0
    read_quotes = market_home._day_quotes

    def slow_quotes(*args):
        nonlocal elapsed
        rows = read_quotes(*args)
        elapsed = 8.5
        return rows

    monkeypatch.setattr(market_home, "monotonic", lambda: elapsed)
    monkeypatch.setattr(market_home, "_day_quotes", slow_quotes)
    monkeypatch.setattr(market_home, "load_market_close_ladder", lambda *_, **__:
        {"count": 1, "limit_up_count": 1, "max_streak": 1, "limit_down_count": 0, "opened_limit_up_count": 0})
    monkeypatch.setattr(market_home, "_limit_up_events", lambda *_: [{"snapshot_at": "2026-11-06T10:00:00"}])
    monkeypatch.setattr(market_home, "_close_liquidity", lambda *_: {"volume_ratio5": 1})

    result = market_home.build_market_board(DAY, now=datetime(2026, 11, 7))
    assert result["status"] == "available"
    assert result["unavailable_fields"] == []

    market_home._cache[DAY_TEXT] = (0.0, result)
    elapsed = 20.0
    monkeypatch.setattr(market_home, "build_market_board", lambda *_, **__: {"status": "unavailable"})
    assert market_home.market_board(DAY_TEXT) == result
    elapsed = 31.0
    assert market_home.market_board(DAY_TEXT)["status"] == "unavailable"


def test_close_volume_ratio_uses_common_verified_securities_and_previous_sessions(market_db):
    sessions = ["2026-10-30", "2026-11-02", "2026-11-03", "2026-11-04", "2026-11-05", DAY_TEXT]
    with market_db.begin() as connection:
        for session in sessions[:-1]:
            connection.execute(text("INSERT INTO si_trade_calendar VALUES (:day,1)"), {"day": session})
        for code in ("000001", "000002", "000004", "999999"):
            for session in sessions:
                source = "unknown" if code == "000004" else "qmt_datadir"
                _stock(connection, code, 100, day=session, source=source)
                value = (200 if code == "000001" else 400) if session == DAY_TEXT else 100
                connection.execute(text("UPDATE sm_stock_kline SET volume=:volume WHERE stock_code=:code AND trade_date=:day"),
                    {"volume": value, "code": code, "day": session})
        _stock(connection, "000003", 100)
        _stock(connection, "000001", 100, day="2026-11-09")
        connection.execute(text("UPDATE sm_stock_kline SET volume=9999999 WHERE trade_date='2026-11-09' OR stock_code='000003'"))
    stocks = [{"stock_code": code, "turnover_rate": value} for code, value in
              (("000001", 1), ("000002", 3), ("000003", 5), ("000004", None))]
    result = market_home._close_liquidity(DAY_TEXT, stocks, datetime(2026, 11, 7), float("inf"))
    assert result["turnover_median_pct"] == 3 and result["turnover_sample_count"] == 3
    assert result["volume_sample_count"] == 2
    assert result["volume_ratio5"] == 3
    assert result["volume_reference_dates"] == sessions[:-1]
    assert result["trade_date"] == DAY_TEXT and result["known_at"] == "2026-11-07T00:00:00+08:00"
    assert result["evidence_mode"] == "CURRENT_OBSERVATION"


@pytest.mark.parametrize("provider,quality,expected", [
    ("sina_history", "SOURCE_VERIFIED", 3),
    ("sina_history", "VERIFIED", None),
    ("unknown", "SOURCE_VERIFIED", None),
])
def test_close_volume_ratio_reuses_verified_public_history(market_db, provider, quality, expected):
    sessions = ["2026-10-30", "2026-11-02", "2026-11-03", "2026-11-04", "2026-11-05"]
    with market_db.begin() as connection:
        for session in sessions:
            connection.execute(text("INSERT INTO si_trade_calendar VALUES (:day,1)"), {"day": session})
            _stock(connection, "000001", 100, day=session, source=provider)
        _stock(connection, "000001", 100)
        connection.execute(text("UPDATE sm_stock_kline SET quality_status=:quality, volume=100 WHERE trade_date<>:day"),
                           {"quality": quality, "day": DAY_TEXT})
        connection.execute(text("UPDATE sm_stock_kline SET volume=300 WHERE trade_date=:day"), {"day": DAY_TEXT})
    result = market_home._close_liquidity(DAY_TEXT, [{"stock_code": "000001", "turnover_rate": 1}],
                                        datetime(2026, 11, 7), float("inf"))
    assert result["volume_ratio5"] == expected
    assert result["volume_sample_count"] == (1 if expected else 0)


def test_missing_volume_baseline_does_not_erase_verified_turnover(market_db, monkeypatch):
    monkeypatch.setattr(market_home, "_close_volume_ratio", lambda *_: (_ for _ in ()).throw(TimeoutError("deadline")))
    result = market_home._close_liquidity(DAY_TEXT, [{"stock_code": "000001", "turnover_rate": 0}],
        datetime(2026, 11, 7), float("inf"))
    assert result["turnover_median_pct"] == 0
    assert result["turnover_sample_count"] == 1 and result["volume_ratio5"] is None


def test_zero_reference_volume_is_unknown_instead_of_fabricated_zero(market_db):
    sessions = ["2026-10-30", "2026-11-02", "2026-11-03", "2026-11-04", "2026-11-05"]
    with market_db.begin() as connection:
        for session in sessions:
            connection.execute(text("INSERT INTO si_trade_calendar VALUES (:day,1)"), {"day": session})
        for session in sessions + [DAY_TEXT]:
            _stock(connection, "000001", 100, day=session)
        connection.execute(text("UPDATE sm_stock_kline SET volume=0 WHERE trade_date<>:day"), {"day": DAY_TEXT})
    result = market_home._close_liquidity(DAY_TEXT, [{"stock_code": "000001", "turnover_rate": 1}],
        datetime(2026, 11, 7), float("inf"))
    assert result["volume_ratio5"] is None and result["volume_sample_count"] == 1


@pytest.mark.parametrize("counts,missing", [
    ({}, {"limit_ladder.limit_down_count", "limit_ladder.opened_limit_up_count"}),
    ({"limit_down_count": 0, "opened_limit_up_count": 0}, set()),
])
def test_close_pool_partial_publication_keeps_completed_pool_and_names_missing_fields(market_db, monkeypatch, counts, missing):
    with market_db.begin() as connection:
        _stock(connection, "000001", 100)
    retained = {"count": 1, "limit_up_count": 1, "max_streak": 1, **counts}
    monkeypatch.setattr(market_home, "load_market_close_ladder", lambda *_, **__: retained)
    result = market_home.build_market_board(DAY, now=datetime(2026, 11, 7))
    assert result["limit_ladder"] == retained
    assert {key for key in result["unavailable_fields"] if key.startswith("limit_ladder.")} == missing


def test_index_close_requires_exact_marker_and_post_close_ingestion(market_db):
    with market_db.begin() as connection:
        _index(connection, "000001")
        _index(connection, "399001", trade_time="2026-11-06 09:35:00")
        _index(connection, "399006", etl="2026-11-06 14:58:00")
        _index(connection, "000688", trade_time=None)
        _index(connection, "000300", etl=None)
        _index(connection, "000852", etl="2026-11-07 01:00:00")
    result = market_home.build_market_board(DAY, now=datetime(2026, 11, 7))
    assert [row["index_code"] for row in result["indices"]] == ["000001"]
    index = result["indices"][0]
    assert index["as_of"] == "2026-11-06T15:00:00+08:00"
    assert index["ingested_at"] == "2026-11-06T16:00:00+08:00"
    assert index["evidence_mode"] == "CURRENT_OBSERVATION"


def test_board_keeps_missing_amount_and_unbound_live_quotes_out(market_db):
    with market_db.begin() as connection:
        _stock(connection, "000001", 102, amount=None, source="tencent_qt_verified", quality="SOURCE_VERIFIED")
        _stock(connection, "000002", 101, turnover=4, source="tencent_qt_verified", quality="SOURCE_VERIFIED")
        connection.execute(text("""
            INSERT INTO st_qmt_realtime_sync_receipt_v2 VALUES
            ('id','gj_big_qmt_inner','token','2026-11-06 10:00:00',1,1,1,'2026-11-06 10:00:01',
             'LIVE_FORWARD','PASS','{"full_batch_id":"verified"}','2026-11-06 10:00:01')
        """))
        connection.execute(text("""
            INSERT INTO sm_stock_current VALUES
            ('000003','unbound',12,6,12,'2026-11-06 10:00:00','unbound','gj_big_qmt_inner','VALIDATED','SUPPORTED')
        """))
    live = market_home.build_market_board(DAY, now=datetime(2026, 11, 6, 10, 0, 5))
    assert live["status"] == "unavailable"
    assert live["sample_size"] == 0 and live["strong"]["up_3pct"] is None

    with market_db.begin() as connection:
        connection.execute(text("""
            INSERT INTO sm_stock_current VALUES
            ('000004','bound',12,3,15,'2026-11-06 10:00:00','verified','gj_big_qmt_inner','VALIDATED','SUPPORTED')
        """))
    live = market_home.build_market_board(DAY, now=datetime(2026, 11, 6, 10, 0, 5))
    assert live["source"] == "sm_stock_current"
    assert live["strong"]["up_3pct"] == 1
    assert [row["stock_code"] for row in live["rankings"]["gainers"]] == ["000004"]

    daily = market_home.build_market_board(DAY, now=datetime(2026, 11, 7))
    assert daily["rankings"]["amount"] == []
    assert daily["rankings"]["gainers"][0]["amount"] is None
    assert daily["rankings"]["turnover"][0]["stock_code"] == "000002"


@pytest.mark.parametrize("age, expected", [(100, 1), (121, 0)])
def test_live_board_uses_the_verified_batch_age_not_the_last_trade_time(market_db, age, expected):
    from datetime import timedelta
    with market_db.begin() as connection:
        connection.execute(text("""
            INSERT INTO st_qmt_realtime_sync_receipt_v2 VALUES
            ('id','gj_big_qmt_inner','token','2026-11-06 10:00:00',1,1,1,'2026-11-06 10:00:01',
             'LIVE_FORWARD','PASS','{"full_batch_id":"verified"}','2026-11-06 10:00:01')
        """))
        connection.execute(text("""
            INSERT INTO sm_stock_current VALUES
            ('000003','bound',12,6,12,'2026-11-06 09:59:00','verified','gj_big_qmt_inner','VALIDATED','SUPPORTED')
        """))
    now = datetime(2026, 11, 6, 10) + timedelta(seconds=age)
    result = market_home.build_market_board(DAY, now=now)
    assert result["sample_size"] == expected
    assert result["strong"]["up_3pct"] == (1 if expected else None)


@pytest.mark.parametrize("request_time,source_time,published,available", [
    ("10:00:10", "10:00:00", "10:00:01", True),
    ("12:15:00", "11:29:40", "11:29:41", True),
    ("12:15:00", "11:35:00", "11:35:01", True),
    ("12:15:00", "11:20:00", "11:20:01", False),
])
def test_all_stock_rankings_remain_available_intraday_and_at_lunch(market_db, monkeypatch, request_time, source_time, published, available):
    with market_db.begin() as c:
        c.execute(text("""INSERT INTO st_qmt_realtime_sync_receipt_v2 VALUES
            ('id','gj_big_qmt_inner','token',:source,3,3,1,:published,
             'LIVE_FORWARD','PASS','{"full_batch_id":"verified"}',:published)
        """), {"source": f"{DAY_TEXT} {source_time}", "published": f"{DAY_TEXT} {published}"})
        c.execute(text("""INSERT INTO sm_stock_current VALUES
            (:code,:code,12,:change,:amount,:stamp,'verified','gj_big_qmt_inner','VALIDATED','SUPPORTED')
        """), [{"code": code, "change": change, "amount": amount, "stamp": f"{DAY_TEXT} {source_time}"}
               for code, change, amount in (("000001", 8, 100), ("000002", -6, 300), ("000003", 2, 200))])
    result = market_home.build_market_board(DAY, now=datetime.fromisoformat(f"{DAY_TEXT} {request_time}"))
    assert result["rankings"]["turnover"] == []  # Independently published by the turnover owner.
    if available:
        assert result["rankings"]["gainers"][0]["stock_code"] == "000001"
        assert result["rankings"]["losers"][0]["stock_code"] == "000002"
        assert result["rankings"]["amount"][0]["stock_code"] == "000002"
        assert result["as_of"] == DAY_TEXT+"T"+source_time+"+08:00"
    else:
        assert result["rankings"]["gainers"] == result["rankings"]["losers"] == result["rankings"]["amount"] == []


@pytest.mark.parametrize("problem", [None, "stage", "field_root", "missing_capture", "quote_mismatch", "ipo", "ipo_prior_subset"])
def test_board_native_turnover_requires_complete_evidence_and_exact_quotes(market_db, monkeypatch, problem):
    items = [{"stock_code": code, "trade_date": DAY_TEXT, "turnover_percent": rate}
             for code, rate in (("000001", "2"), ("000002", "4.5"))]
    root = market_home.canonical_digest(items) if problem != "field_root" else "0" * 64
    with market_db.begin() as connection:
        _stock(connection, "000001", 102, turnover=2)
        _stock(connection, "000002", 103, turnover=4.5)
        if problem == "ipo":
            connection.execute(text("UPDATE sm_stock_kline SET pre_close=NULL WHERE stock_code='000002'"))
        if problem == "ipo_prior_subset":
            _stock(connection, "920085", 39.25, amount=300)
            connection.execute(text("UPDATE sm_stock_kline SET pre_close=NULL WHERE stock_code='920085'"))
        connection.execute(text("""
            INSERT INTO st_market_field_capture_run VALUES
            ('capture','build',:day,'2026-11-06 16:30:00','2026-11-06 16:20:00','DAILY_TURNOVER_F61',
             'eastmoney.push2his.kline','f61','PERCENT','COMPLETED',2,2,2,2,2,'semantic',:root)
        """), {"day": DAY_TEXT, "root": root})
        connection.execute(text("""
            INSERT INTO st_market_field_capture_row (run_id,stock_code,trade_date,k_type,adjust_type,target_row_id,
             field_value_decimal,qmt_open,qmt_high,qmt_low,qmt_close,qmt_volume_shares,qmt_amount,qmt_data_source,
             qmt_quality_status,qmt_permission_status,validation_status,promoted_at) VALUES
            ('capture','000001',:day,1,0,1,2,100,110,90,102,10,100,'qmt_datadir','VERIFIED','SUPPORTED',
             'MATCHED','2026-11-06 16:30:00'),
            ('capture','000002',:day,1,0,2,4.5,100,110,90,:close,10,100,'qmt_datadir','VERIFIED','SUPPORTED',
             'MATCHED','2026-11-06 16:30:00')
        """), {"day": DAY_TEXT, "close": 104 if problem == "quote_mismatch" else 103})
        if problem == "missing_capture":
            connection.execute(text("DELETE FROM st_market_field_capture_row WHERE stock_code='000002'"))

    def completion(_, **kwargs):
        assert kwargs["raw_run_id"] == "capture" and kwargs["target_date"] == DAY_TEXT
        assert kwargs["stage_name"] == "target_turnover_snapshot"
        if problem == "stage":
            raise RuntimeError("missing verified stage")
        return {"known_at": "2026-11-06 16:31:00", "receipt": {
            "expected_count": 2, "promoted_count": 2, "semantic_sha256": "semantic", "field_value_root_sha256": root,
            "decision_at": "2026-11-06 16:20:00", "published_at": "2026-11-06 16:30:00",
        }}

    monkeypatch.setattr(market_home, "load_completed_market_capture_receipt", completion)
    result = market_home.build_market_board(DAY, now=datetime(2026, 11, 7))
    assert result["sample_size"] == len(result["rankings"]["gainers"]) == (1 if problem == "ipo" else 2)
    assert result["price_sample_size"] == (3 if problem == "ipo_prior_subset" else 2)
    if problem in {"stage", "field_root", "missing_capture"}:
        assert not result["rankings"]["turnover"]
        assert result["turnover_evidence"] is None
        assert result["turnover_coverage"]["status"] == "unavailable"
        assert "rankings.turnover" in result["unavailable_fields"]
    elif problem == "quote_mismatch":
        assert [(row["stock_code"], row["turnover_rate"]) for row in result["rankings"]["turnover"]] == [("000001", 2)]
        assert result["turnover_coverage"] == {"status": "partial", "verified_count": 1, "sample_size": 2,
                                               "excluded_count": 1, "excluded_codes": ["000002"]}
        assert result["turnover_evidence"]["field_value_root_sha256"] == root
        assert "rankings.turnover" not in result["unavailable_fields"]
    else:
        rank = result["rankings"]["turnover"]
        assert [(row["stock_code"], row["turnover_rate"]) for row in rank] == [("000002", 4.5), ("000001", 2)]
        assert {row["turnover_rate_source"] for row in rank} == {"eastmoney.push2his.kline"}
        assert result["turnover_evidence"]["known_at"] == "2026-11-06T16:31:00+08:00"
        if problem == "ipo":
            assert rank[0]["change_pct"] is None
            assert result["turnover_coverage"]["status"] == "complete"
        elif problem == "ipo_prior_subset":
            assert result["rankings"]["amount"][0]["stock_code"] == "920085"
            assert result["turnover_coverage"] == {"status": "partial", "verified_count": 2, "sample_size": 3,
                                                   "excluded_count": 1, "excluded_codes": ["920085"]}
        else:
            assert result["turnover_coverage"]["status"] == "complete"


@pytest.mark.parametrize("source_amount, corrupt", [(12690811.41, False), (12690811.51, False), (12690811.41, True)])
def test_corrected_native_turnover_requires_exact_retained_source(market_db, monkeypatch, source_amount, corrupt):
    code = "920717"
    decision_at = datetime(2026, 11, 6, 16, 20)
    published_at = datetime(2026, 11, 6, 16, 30)
    target = _qmt_target_from_row({
        "id": 1, "stock_code": code, "trade_date": DAY, "k_type": 1, "adjust_type": 0,
        "open": 6.35, "high": 6.43, "low": 6.18, "close": 6.29, "volume": 642900, "amount": 4072608,
        "received_at": datetime(2026, 11, 6, 15, 44, 47), "data_source": "qmt_datadir",
        "batch_id": "original", "data_version": "original", "quality_status": "VERIFIED", "permission_status": "SUPPORTED",
    }, target_date=DAY, decision_at=decision_at)
    captured = parse_eastmoney_turnover_response(
        target=target, raw_payload=json.dumps({"rc": 0, "data": {"code": code, "klines": [
            f"{DAY_TEXT},6.35,6.29,6.43,6.18,20580,{source_amount},3.94,-0.94,-0.06,4.65",
        ]}}).encode(), provider_http_date="Fri, 06 Nov 2026 08:15:00 GMT",
        captured_at=datetime(2026, 11, 6, 16, 16), decision_at=decision_at,
    )
    params = _row_insert_params(SimpleNamespace(run_id="capture"), captured, published_at=published_at)
    if corrupt:
        params["raw_payload"] = params["raw_payload"].replace(b'920717', b'920718')
    root = market_home.canonical_digest([{"stock_code": code, "trade_date": DAY_TEXT, "turnover_percent": "4.65"}])
    with market_db.begin() as connection:
        _stock(connection, code, 6.29, amount=12690811, turnover=4.65)
        connection.execute(text("UPDATE sm_stock_kline SET open=6.35,high=6.43,low=6.18,volume=2058000"))
        connection.execute(text("""
            INSERT INTO st_market_field_capture_run VALUES
            ('capture','build',:day,:published,:decision,'DAILY_TURNOVER_F61','eastmoney.push2his.kline','f61',
             'PERCENT','COMPLETED',1,1,1,1,1,'semantic',:root)
        """), {"day": DAY_TEXT, "published": published_at, "decision": decision_at, "root": root})
        columns = ",".join(params)
        values = ",".join(f":{key}" for key in params)
        connection.execute(text(f"INSERT INTO st_market_field_capture_row ({columns}) VALUES ({values})"), params)
    monkeypatch.setattr(market_home, "load_completed_market_capture_receipt", lambda *_args, **_kwargs: {
        "known_at": "2026-11-06 16:31:00", "receipt": {
            "expected_count": 1, "promoted_count": 1, "semantic_sha256": "semantic", "field_value_root_sha256": root,
            "decision_at": decision_at, "published_at": published_at,
        },
    })
    result = market_home.build_market_board(DAY, now=datetime(2026, 11, 7))
    assert result["sample_size"] == 1
    if corrupt or source_amount > 12690811.50:
        assert not result["rankings"]["turnover"]
    else:
        assert result["rankings"]["turnover"][0]["turnover_rate"] == 4.65
        assert result["turnover_coverage"]["status"] == "complete"
        assert result["turnover_evidence"]["corrected_binding_count"] == 1


def test_turnover_binding_completes_with_bounded_database_work(market_db, monkeypatch):
    count = 2000
    root = market_home.canonical_digest([
        {"stock_code": f"{code:06d}", "trade_date": DAY_TEXT, "turnover_percent": "2"}
        for code in range(1, count + 1)
    ])
    with market_db.begin() as connection:
        connection.exec_driver_sql("""
            WITH RECURSIVE codes(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM codes WHERE n<2000)
            INSERT INTO sm_stock_kline
              (id,stock_code,short_name,trade_date,close,pre_close,amount,turnover_ratio,
               data_source,quality_status,permission_status,k_type,adjust_type,etl_sync_at)
            SELECT n,printf('%06d',n),'sample','2026-11-06',102,100,100,NULL,
                   'qmt_datadir','VERIFIED','SUPPORTED',1,0,'2026-11-06 16:00:00' FROM codes
        """)
        connection.execute(text("""
            INSERT INTO st_market_field_capture_run VALUES
            ('capture','build',:day,'2026-11-06 16:30:00','2026-11-06 16:20:00','DAILY_TURNOVER_F61',
             'eastmoney.push2his.kline','f61','PERCENT','COMPLETED',2000,2000,2000,2000,2000,'semantic',:root)
        """), {"day": DAY_TEXT, "root": root})
        connection.exec_driver_sql("""
            INSERT INTO st_market_field_capture_row
              (run_id,stock_code,trade_date,k_type,adjust_type,target_row_id,field_value_decimal,
               qmt_open,qmt_high,qmt_low,qmt_close,qmt_volume_shares,qmt_amount,qmt_data_source,
               qmt_quality_status,qmt_permission_status,validation_status,promoted_at)
            SELECT 'capture',stock_code,trade_date,1,0,id,2,open,high,low,close,volume,amount,
                   data_source,quality_status,permission_status,'MATCHED','2026-11-06 16:30:00'
            FROM sm_stock_kline
        """)
    monkeypatch.setattr(market_home, "load_completed_market_capture_receipt", lambda *_a, **_k: {
        "known_at": "2026-11-06 16:31:00", "receipt": {
            "expected_count": count, "promoted_count": count, "semantic_sha256": "semantic",
            "field_value_root_sha256": root, "decision_at": "2026-11-06 16:20:00",
            "published_at": "2026-11-06 16:30:00",
        },
    })
    now = datetime(2026, 11, 7)
    deadline = market_home.monotonic() + 10
    quotes = market_home._day_quotes(DAY_TEXT, now, deadline)
    stocks = market_home._stock_rows(quotes, DAY_TEXT, live=False)
    with market_db.connect() as connection:
        dbapi = connection.connection.driver_connection
        steps = 0
        def budget():
            nonlocal steps
            steps += 100
            return int(steps > 160_000)
        # A real SQL execution budget reproduces the interrupted full-market join.
        dbapi.set_progress_handler(budget, 100)
        try:
            result = market_home._verified_turnover(DAY_TEXT, quotes, stocks, now, deadline)
        finally:
            dbapi.set_progress_handler(None, 0)
    assert result["verified_count"] == count
    assert all(row["turnover_rate"] == 2 for row in stocks)


def test_board_invalid_date_is_rejected_and_repeat_uses_bounded_cache(monkeypatch):
    route = next(item for item in market_home.router.routes if item.path == "/monitor/board")
    assert route.methods == {"GET"}
    assert route.dependant.query_params[0].alias == "date"
    calls = []
    market_home._cache.clear()
    monkeypatch.setattr(market_home, "build_market_board", lambda day, **_: calls.append(day) or {"date": str(day)})
    try:
        for invalid in ("0", "2026-02-29", "2026-11-6"):
            with pytest.raises(HTTPException) as exc:
                market_home.market_board(invalid)
            assert exc.value.status_code == 422
        for _ in range(2):
            assert market_home.market_board(DAY_TEXT) == {"date": DAY_TEXT}
        assert calls == [DAY]
    finally:
        market_home._cache.clear()


def test_current_request_does_not_use_legacy_cache_or_trigger_collection(market_db, monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz):
            return cls(2026, 11, 6, 10, tzinfo=tz)
    monkeypatch.setattr(market_home, "datetime", Clock)
    monkeypatch.setattr(market_home.dashboard_store, "board", lambda *_, **__: None)
    market_home._cache[DAY_TEXT] = (4.0, {"source": "sm_stock_current"})
    def forbidden(*args, **kwargs):
        raise AssertionError("HTTP triggered source acquisition")
    monkeypatch.setattr(market_home, "build_market_board", forbidden)
    with pytest.raises(HTTPException) as error:
        market_home.market_board(DAY_TEXT)
    assert error.value.status_code == 503


def test_post_close_non_posix_board_reads_historical_db_directly(monkeypatch):
    class PostCloseClock(datetime):
        @classmethod
        def now(cls, tz):
            return cls(2026, 11, 6, 16, 0, tzinfo=tz)

    monkeypatch.setattr(market_home, "datetime", PostCloseClock)
    monkeypatch.setattr(market_home.os, "name", "nt")
    monkeypatch.setattr(market_home.dashboard_store, "board", lambda *_, **__: None)
    monkeypatch.setattr(market_home, "_historical_board", lambda d: {"date": d, "status": "available"})
    monkeypatch.setattr(market_home, "_attach_limit_ladder_members", lambda *_, **__: None)
    assert market_home.market_board(DAY_TEXT) == {"date": DAY_TEXT, "status": "available"}


def test_live_snapshot_that_expires_during_reads_is_withheld(market_db, monkeypatch):
    elapsed = 0

    def load_quotes(*_, **__):
        nonlocal elapsed
        elapsed = 2
        return ([{"stock_code": "000001", "trade_date": DAY_TEXT, "price": 12, "change_pct": 3,
                  "data_source": market_home.LIVE_SOURCE}], datetime(2026, 11, 6, 10))

    monkeypatch.setattr(market_home, "monotonic", lambda: elapsed)
    monkeypatch.setattr(market_home, "_live_quotes", load_quotes)

    result = market_home.build_market_board(DAY, now=datetime(2026, 11, 6, 10, 1, 59))
    assert result["sample_size"] == 0
    assert result["reason"] == "live_quote_expired"


def test_live_snapshot_uses_read_time_after_connection_setup(market_db, monkeypatch):
    from contextlib import contextmanager
    elapsed = 0
    @contextmanager
    def connection_budget(*args, **kwargs):
        nonlocal elapsed
        elapsed = 3
        yield
    with market_db.begin() as c:
        c.execute(text("""INSERT INTO st_qmt_realtime_sync_receipt_v2 VALUES
            ('id','gj_big_qmt_inner','token','2026-11-06 10:00:02',1,1,1,
             '2026-11-06 10:00:03','LIVE_FORWARD','PASS',
             '{"full_batch_id":"verified"}','2026-11-06 10:00:03')"""))
        c.execute(text("""INSERT INTO sm_stock_current VALUES
            ('000001','valid',12,3,100,'2026-11-06 10:00:02',
             'verified','gj_big_qmt_inner','VALIDATED','SUPPORTED')"""))
    monkeypatch.setattr(market_home, "monotonic", lambda: elapsed)
    monkeypatch.setattr(market_home, "_live_announcement_reply_budget", connection_budget)
    quotes, stamp = market_home._live_quotes(DAY_TEXT, datetime(2026,11,6,10), 14)
    assert len(quotes) == 1
    assert stamp == datetime(2026,11,6,10,0,2)


def test_quote_capture_does_not_fetch_other_live_domains(market_db, monkeypatch):
    from threading import Event
    stocks_read = Event()
    def quotes(*args):
        stocks_read.set()
        return [], None
    def indices(*args, **kwargs):
        raise AssertionError("quote capture fetched an independent domain")
    monkeypatch.setattr(market_home, "_live_quotes", quotes)
    monkeypatch.setattr(market_home, "read_live_indices", indices)
    market_home.build_market_board(DAY, now=datetime(2026,11,6,10))


def test_board_breadth_history_excludes_current_and_future_sessions(market_db):
    from time import monotonic
    with market_db.begin() as connection:
        connection.execute(text("""INSERT INTO sm_market_overview_daily VALUES
            ('2026-11-04',1000,4000),('2026-11-05',3000,4000),
            ('2026-11-06',4000,4000),('2026-11-09',0,4000),('2026-11-03',1,10)"""))
    history = market_home._breadth_history(DAY_TEXT, monotonic()+5)
    result = market_home._breadth_comparison(history, 20, 40)
    assert result["heat_percentile"] == 50
    assert result["heat_percentile_sample_count"] == 2
    assert result["breadth_change_pp"] == -25
    assert result["comparison_trade_date"] == "2026-11-05"
    assert market_home._breadth_comparison([], 0, 40)["heat_percentile"] is None
    assert market_home._breadth_comparison(history+history, 20, 40) == {}


def test_concurrent_board_requests_share_one_real_capture(market_db, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier, Event
    from time import sleep
    with market_db.begin() as connection:
        _stock(connection, "000001", 101)
    original = market_home.build_market_board
    entered, release, start = Event(), Event(), Barrier(8)
    captures = []
    def build(day, *, now):
        captures.append(day)
        entered.set()
        assert release.wait(2)
        return original(day, now=now)
    monkeypatch.setattr(market_home, "build_market_board", build)
    def request():
        start.wait(timeout=2)
        return market_home.market_board(DAY_TEXT)
    with ThreadPoolExecutor(max_workers=8) as pool:
        pending = [pool.submit(request) for _ in range(8)]
        assert entered.wait(2)
        sleep(0.05)
        release.set()
        results = [future.result(timeout=5) for future in pending]
    assert captures == [DAY]
    assert all(result == results[0] for result in results)
    assert results[0]["sample_size"] == 1
    assert DAY_TEXT not in market_home._board_inflight


def test_board_reports_exact_quality_failure_without_hiding_healthy_sources(market_db, monkeypatch):
    def reject(*args):
        raise market_home.QualityGateError("snapshot_batch_mismatch", "batch differs")
    monkeypatch.setattr(market_home, "_live_quotes", reject)
    result = market_home.build_market_board(DAY, now=datetime(2026,11,6,10))
    assert result["sample_size"] == 0
    assert result["source_errors"]["quotes"] == {"type": "QualityGateError", "code": "snapshot_batch_mismatch"}


@pytest.mark.parametrize("now", [datetime(2026, 11, 7)])
def test_board_event_projection_is_same_date_and_public_only(market_db, now):
    with market_db.begin() as connection:
        connection.execute(text("""
            INSERT INTO sm_market_radar_event VALUES
            (1,'stock_anomaly','UP','000001',NULL,'2026-11-06 10:00:00','2026-11-06 10:00:05',
             'qmt_full_tick_5level','{"stock":{"short_name":"样本股","unrelated":"omitted"}}'),
            (2,'stock_anomaly','DOWN','000002',NULL,'2026-11-05 10:00:00','2026-11-05 10:00:05',
             'qmt_full_tick_5level','{}'),
            (3,'stock_anomaly','UP','000003',NULL,'2026-11-06 11:00:00','2026-11-06 11:00:05',
             'other_source','{}'),
            (4,'stock_anomaly','UP','000004',NULL,'2026-11-06 12:00:00','2026-11-06 12:00:05',
             'qmt_full_tick_5level','{}')
        """))
    result = market_home.build_market_board(DAY, now=now)
    assert result["sample_size"] == 0
    assert result["as_of_basis"] == "radar_observation"
    assert result["events"] == [{"event_type": "stock_anomaly", "direction": "UP", "stock_code": "000001",
                                 "sector_name": None, "snapshot_at": "2026-11-06T10:00:00+08:00",
                                 "data_source": "qmt_full_tick_5level", "detail_json": {"short_name": "样本股"}}]
    assert "events" not in result["unavailable_fields"]


def test_board_limit_events_keep_actual_type_and_publication_time(market_db):
    with market_db.begin() as connection:
        connection.execute(text("""
            INSERT INTO sm_limit_up_event VALUES
            (1,:day,'RESEAL','000001','样本股','2026-11-06 15:00:02','2026-11-06 15:00:04',
             '2026-11-06 15:00:05','gj_big_qmt_inner',:basis,:evidence),
            (2,:day,'RESEAL','000002','wrong provider','2026-11-06 15:00:02','2026-11-06 15:00:04',
             '2026-11-06 15:00:05','other_provider',:basis,:evidence),
            (3,:day,'QUEUE_SNAPSHOT','000003','queue sample','2026-11-06 15:00:02','2026-11-06 15:00:04',
             '2026-11-06 15:00:05','gj_big_qmt_inner',:basis,:evidence),
            (4,:day,'SEAL','000004','future evidence','2026-11-06 15:00:02','2026-11-06 15:00:04',
             '2026-11-07 15:00:05','gj_big_qmt_inner',:basis,:evidence)
        """), {"day": DAY_TEXT, "basis": market_home.LIMIT_STATUS_BASIS,
               "evidence": '{"at_limit":true,"sealed":true,"limit_status_basis":"PRE_CLOSE_BOARD_RULE_ROUND_HALF_UP"}'})

    early = market_home.build_market_board(DAY, now=datetime(2026, 11, 6, 15, 0, 4))
    assert early["events"] == []
    result = market_home.build_market_board(DAY, now=datetime(2026, 11, 7))
    assert result["source"] == "sm_limit_up_event"
    assert result["limit_ladder"] is None
    assert result["events"] == [{
        "event_type": "RESEAL", "event_family": "LIMIT_UP_LIFECYCLE", "stock_code": "000001",
        "snapshot_at": "2026-11-06T15:00:02+08:00", "source_snapshot_at": "2026-11-06T15:00:04+08:00",
        "available_at": "2026-11-06T15:00:05+08:00", "data_source": "gj_big_qmt_inner",
        "detail_json": {"short_name": "样本股"},
    }]


def test_sector_members_resolves_industry_and_concept_with_quotes(market_db, monkeypatch):
    with market_db.begin() as connection:
        for ddl in (
            "CREATE TABLE si_all_code (stock_code TEXT, short_name TEXT)",
            "CREATE TABLE qmt_industry_member_snapshot (snapshot_date TEXT, source TEXT, industry_code TEXT, "
            "industry_name TEXT, industry_type TEXT, stock_code TEXT, short_name TEXT, quality_status TEXT, captured_at TEXT)",
            "CREATE TABLE si_stock_plate_east (stock_code TEXT, plate_type TEXT, plate_name TEXT)",
            "CREATE TABLE si_industry_sw (stock_code TEXT, industry_type TEXT, industry_name TEXT)",
            "CREATE TABLE si_concept_constituent_east (concept_code TEXT, stock_code TEXT, short_name TEXT)",
            "CREATE TABLE qmt_concept_member_snapshot (snapshot_date TEXT, source TEXT, concept_code TEXT, "
            "concept_name TEXT, stock_code TEXT, short_name TEXT, quality_status TEXT, captured_at TEXT)",
            "CREATE TABLE si_stock_concept_east (stock_code TEXT, name TEXT)",
            "CREATE TABLE si_concept_code_ths (index_code TEXT, name TEXT)",
            "CREATE TABLE si_concept_constituent_ths (query_key TEXT, query_type TEXT, stock_code TEXT, short_name TEXT)",
        ):
            connection.execute(text(ddl))
        connection.execute(text("INSERT INTO sm_stock_kline (stock_code, short_name, trade_date, close, pre_close, amount, k_type, adjust_type) VALUES "
                                "('601398','工商银行','2026-11-06',6.5,6.2,500000000,1,0), "
                                "('688709','成都华微','2026-11-06',25.0,21.0,300000000,1,0)"))
        connection.execute(text("INSERT INTO qmt_industry_member_snapshot VALUES "
                                "('2026-11-06','gj_big_qmt_inner','SW1银行','银行','申万一级','601398','工商银行','QMT_VALIDATED','2026-11-06 15:55:00')"))
        connection.execute(text("INSERT INTO si_concept_code_ths VALUES ('885730','量子科技')"))
        connection.execute(text("INSERT INTO si_concept_constituent_ths VALUES ('885730','index_code','688709','成都华微')"))
    monkeypatch.setattr(market_home, "get_engine", lambda: market_db)
    monkeypatch.setattr(market_home, "get_kline_engine", lambda: market_db)
    monkeypatch.setattr(market_home, "get_current_engine", lambda: market_db)

    ind_res = market_home.monitor_sector_members(kind="industry", code="银行", name="银行", requested="2026-11-06", limit=20)
    assert ind_res["membership_source"] == "qmt_industry_member_snapshot"
    assert ind_res["members"][0]["stock_code"] == "601398"
    assert ind_res["members"][0]["change_pct"] == pytest.approx(4.84)

    con_res = market_home.monitor_sector_members(kind="concept", code="BK9999", name="量子科技", requested="2026-11-06", limit=20)
    assert con_res["membership_source"] == "si_concept_constituent_ths"
    assert con_res["members"][0]["stock_code"] == "688709"
    assert con_res["members"][0]["change_pct"] == pytest.approx(19.05)

    monkeypatch.setattr(market_home, "_fetch_eastmoney_board_members", lambda code, timeout=3.0: (
        [{"stock_code": "601398", "short_name": "工商银行"}] if code == "BK0477" else []
    ))
    bk_res = market_home.monitor_sector_members(kind="concept", code="BK0477", name="酿酒概念", requested="2026-11-06", limit=20)
    assert bk_res["membership_source"] == "eastmoney_board_directory"
    assert bk_res["members"][0]["stock_code"] == "601398"
    assert bk_res["members"][0]["change_pct"] == pytest.approx(4.84)


def test_stock_sparklines_falls_back_to_ten_day_index_kline(market_db, monkeypatch):
    with market_db.begin() as connection:
        connection.execute(text("INSERT INTO sm_index_kline (index_code, trade_date, trade_time, close, change_pct, k_type) VALUES "
                                "('000001','2026-11-05','2026-11-05 15:00:00',3664.0,-0.2,1),"
                                "('000001','2026-11-06','2026-11-06 15:00:00',3618.69,-1.24,1)"))
    monkeypatch.setattr(hot_data, "_resolve_sparkline_trade_date", lambda *_: "2026-11-06")
    monkeypatch.setattr(hot_data, "_cache_get", lambda *_, **__: None)
    monkeypatch.setattr(hot_data, "_cache_set", lambda *_, **__: None)
    monkeypatch.setattr(hot_data, "get_kline_engine", lambda: market_db)
    monkeypatch.setattr(hot_data, "get_minute_engine", lambda: market_db)
    monkeypatch.setattr(hot_data, "_fetch_eastmoney_trends", lambda *_, **__: None)
    res = hot_data.stock_sparklines(codes="000001.SH", trade_date="2026-11-06")
    item = res["items"]["000001.SH"]
    assert item["source"] == "sm_index_kline_10d"
    assert item["kind"] == "daily_10d"
    assert item["points"] == [3664.0, 3618.69]
    assert item["change_pct"] == pytest.approx(-1.24)
