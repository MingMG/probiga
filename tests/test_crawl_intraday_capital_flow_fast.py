from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
from types import SimpleNamespace

import pytest
import requests
from sqlalchemy import create_engine, text

from tools import crawl_intraday_capital_flow_fast as fast


def _catalog(codes):
    return SimpleNamespace(
        batch_id="catalog-20260811", manifest_hash="a" * 64,
        captured_at="2026-08-11 09:00:00",
    ), sorted(codes)


class _Response:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class _Session:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, *, params, timeout, headers=None):
        self.calls.append((url, dict(params), timeout))
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response


def _item(code, base=1):
    return {
        "f12": code,
        "f62": base,
        "f66": base + 1,
        "f72": base + 2,
        "f78": base + 3,
        "f84": base + 4,
        "f124": int(datetime(2026, 8, 11, 10, 1, tzinfo=fast.SHANGHAI_TZ).timestamp()),
        "source_time": datetime(2026, 8, 11, 10, 1),
    }


def test_fast_flow_edge_handles_100_row_server_cap_and_short_last_page(monkeypatch):
    def read(url, params, *, host, timeout):
        assert host == "push2delay.eastmoney.com" and url == fast.EASTMONEY_URL
        assert params["pz"] == 100 and params["fid"] == "f12"
        assert params["fields"] == "f12,f62,f66,f72,f78,f84,f124"
        first = (params["pn"] - 1) * 100 + 1
        return {"rc": 0, "data": {"total": 201,
                "diff": [_item(f"{n:06d}") for n in range(first, min(202, first + 100))]}}

    monkeypatch.setattr(fast, "_resolved_curl_json", read)
    monkeypatch.setattr(requests.Session, "get", lambda *a, **kw: pytest.fail("disconnected route"))
    rows, metadata = fast.fetch_eastmoney_capital_flow(page_size=1000)
    assert metadata["pages"] == 3 and len(rows) == 201
    assert rows["000201"]["main_net_inflow"] == 1


def test_fast_flow_edge_failure_is_finite_and_does_not_publish_partial_data(monkeypatch):
    pages = []

    def read(url, params, **kwargs):
        pages.append(params["pn"])
        if params["pn"] == 1:
            return {"rc": 0, "data": {"total": 2, "diff": [_item("000001")]}}
        raise fast.DataBlocked("RemoteDisconnected")

    monkeypatch.setattr(fast, "_resolved_curl_json", read)
    with pytest.raises(RuntimeError, match="page 2 failed after 2 attempts"):
        fast.fetch_eastmoney_capital_flow(page_size=1, attempts=2, retry_delay=0)
    assert pages == [1, 2, 2]


def test_snapshot_crossing_minute_uses_observation_minute_and_rejects_close(monkeypatch):
    monkeypatch.setattr(fast, "is_trade_day", lambda *_: True)
    monkeypatch.setattr(fast, "load_target_stock_catalog", lambda *a, **kw: _catalog({"000001"}))
    times = iter(datetime(2026, 8, 11, *x) for x in [(10, 0, 57), (10, 1, 3), (14, 59, 57), (15, 0, 3)])
    monkeypatch.setattr(fast, "_shanghai_now", lambda: next(times))
    monkeypatch.setattr(fast, "fetch_eastmoney_capital_flow", lambda **kw: (
        {"000001": _item("000001")}, {}))
    assert fast.run_sync(reference_engine=object(), dry_run=True)["trade_time"] == "2026-08-11 10:01"
    with pytest.raises(RuntimeError, match="outside the auction session"):
        fast.run_sync(reference_engine=object(), dry_run=True)


def test_fetch_retries_and_uses_stable_paginated_code_order():
    session = _Session(
        [
            requests.Timeout("first request timed out"),
            _Response({"data": {"total": 3, "diff": [_item("000002", 20), _item("000001", 10)]}}),
            _Response({"data": {"total": 3, "diff": [_item("000003", 30)]}}),
        ]
    )
    sleeps = []

    rows, metadata = fast.fetch_eastmoney_capital_flow(
        session=session,
        page_size=2,
        attempts=2,
        retry_delay=0.25,
        sleep=sleeps.append,
    )

    assert list(rows) == ["000001", "000002", "000003"]
    assert metadata == {
        "provider_total": 3,
        "provider_seen": 3,
        "provider_valid": 3,
        "pages": 2,
    }
    assert sleeps == [0.25]
    assert [call[1]["pn"] for call in session.calls] == [1, 1, 2]
    assert all(call[1]["fid"] == "f12" and call[1]["po"] == 0 for call in session.calls)
    assert all("m:0+t:81+s:2048" in call[1]["fs"] for call in session.calls)
    assert all("f124" in call[1]["fields"] for call in session.calls)
    assert rows["000001"]["source_time"] == datetime(2026, 8, 11, 10, 1)


def test_fetch_fails_closed_when_pagination_stalls():
    repeated = _Response({"data": {"total": 2, "diff": [_item("000001")]}})
    session = _Session([repeated, repeated])

    with pytest.raises(RuntimeError, match="pagination stalled"):
        fast.fetch_eastmoney_capital_flow(
            session=session,
            page_size=1,
            attempts=1,
            sleep=lambda _seconds: None,
        )


def test_outside_session_skips_before_opening_any_engine(monkeypatch):
    monkeypatch.setattr(
        fast,
        "create_batch_engine",
        lambda: pytest.fail("outside-session run must not open the database"),
    )

    result = fast.run_sync(now=datetime(2026, 8, 11, 12, 0, 0))

    assert result["status"] == "skipped"
    assert result["reason"] == "outside_continuous_auction"


def test_run_intersects_active_universe_adds_extras_and_holds_named_lock(monkeypatch):
    reference_engine = object()
    minute_engine = object()
    events = []

    monkeypatch.setattr(fast, "is_trade_day", lambda engine, day: engine is reference_engine)
    monkeypatch.setattr(
        fast,
        "load_target_stock_catalog",
        lambda engine, **kwargs: _catalog({"000001", "000002"}),
    )
    monkeypatch.setattr(
        fast,
        "fetch_eastmoney_capital_flow",
        lambda **_kwargs: (
            {code: _item(code, index * 10) | {"stock_code": code}
             for index, code in enumerate(("000001", "000002", "000003", "000004"), 1)},
            {"provider_total": 4, "provider_seen": 4, "provider_valid": 4, "pages": 1},
        ),
    )

    @contextmanager
    def fake_lock(engine, name, *, timeout_seconds):
        events.append(("lock", engine, name, timeout_seconds))
        yield object()
        events.append(("unlock",))

    def fake_write(engine, *, trade_time, rows, snapshot_at):
        events.append(("write", engine, trade_time, [row["stock_code"] for row in rows], snapshot_at))
        return len(rows)

    monkeypatch.setattr(fast, "mysql_named_lock", fake_lock)
    monkeypatch.setattr(fast, "write_current_minute_snapshot", fake_write)

    result = fast.run_sync(
        now=datetime(2026, 8, 11, 10, 1, 37),
        reference_engine=reference_engine,
        minute_engine=minute_engine,
        extra_codes=["000003.SZ"],
        session=object(),
    )

    assert result["status"] == "written"
    assert result["coverage"] == 1.0
    assert result["expected_codes"] == 3
    assert result["written_rows"] == 3
    assert result["acquisition_status"] == "COMPLETE"
    assert result["catalog_batch_id"] == "catalog-20260811"
    assert fast.LOCK_NAME == "probiga:capital_flow_minute"
    assert events[0] == ("lock", minute_engine, "probiga:capital_flow_minute", 0)
    assert events[1][0:4] == (
        "write",
        minute_engine,
        datetime(2026, 8, 11, 10, 1),
        ["000001", "000002", "000003"],
    )
    assert events[-1] == ("unlock",)


def test_coverage_gate_prevents_any_write(monkeypatch):
    active = {f"{number:06d}" for number in range(1, 101)}
    fetched = {
        code: _item(code) | {"stock_code": code}
        for code in sorted(active)[:97]
    }
    monkeypatch.setattr(fast, "is_trade_day", lambda _engine, _day: True)
    monkeypatch.setattr(fast, "load_target_stock_catalog", lambda _engine, **_: _catalog(active))
    monkeypatch.setattr(
        fast,
        "fetch_eastmoney_capital_flow",
        lambda **_kwargs: (
            fetched,
            {"provider_total": 97, "provider_seen": 97, "provider_valid": 97, "pages": 1},
        ),
    )

    @contextmanager
    def fake_lock(*_args, **_kwargs):
        yield object()

    monkeypatch.setattr(fast, "mysql_named_lock", fake_lock)
    monkeypatch.setattr(
        fast,
        "write_current_minute_snapshot",
        lambda *_args, **_kwargs: pytest.fail("coverage failure must not write"),
    )

    with pytest.raises(fast.CoverageError) as exc_info:
        fast.run_sync(
            now=datetime(2026, 8, 11, 10, 2),
            reference_engine=object(),
            minute_engine=object(),
            min_coverage=0.98,
            session=object(),
        )

    assert exc_info.value.result["coverage"] == 0.97
    assert exc_info.value.result["status"] == "coverage_failed"


def test_write_replaces_only_current_minute_in_one_transaction():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE sm_stock_capital_flow_min ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, stock_code TEXT NOT NULL, "
                "trade_time DATETIME, trade_date TEXT, "
                "main_net_inflow REAL, max_net_inflow REAL, "
                "lg_net_inflow REAL, mid_net_inflow REAL, sm_net_inflow REAL, "
                "snapshot_at DATETIME NOT NULL, etl_sync_at DATETIME NOT NULL, "
                "source_time DATETIME, received_at DATETIME, data_source TEXT)"
            )
        )
        for code, trade_time in (
            ("000009", "2026-08-11 10:00:59"),
            ("000008", "2026-08-11 10:01:15"),
            ("000007", "2026-08-11 10:02:00"),
        ):
            conn.execute(
                text(
                    "INSERT INTO sm_stock_capital_flow_min "
                    "(stock_code, trade_time, trade_date, main_net_inflow, max_net_inflow, "
                    "lg_net_inflow, mid_net_inflow, sm_net_inflow, snapshot_at, etl_sync_at) "
                    "VALUES (:code, :trade_time, '2026-08-11', 1, 2, 3, 4, 5, :trade_time, :trade_time)"
                ),
                {"code": code, "trade_time": trade_time},
            )

    written = fast.write_current_minute_snapshot(
        engine,
        trade_time=datetime(2026, 8, 11, 10, 1, 42),
        snapshot_at=datetime(2026, 8, 11, 10, 1, 43),
        rows=[
            {
                "stock_code": "000001",
                "main_net_inflow": 10,
                "max_net_inflow": 11,
                "lg_net_inflow": 12,
                "mid_net_inflow": 13,
                "sm_net_inflow": 14,
                "source_time": datetime(2026, 8, 11, 10, 0, 55),
            }
        ],
    )

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT stock_code, trade_time FROM sm_stock_capital_flow_min "
                "ORDER BY trade_time, stock_code"
            )
        ).fetchall()
    assert written == 1
    assert [(row[0], str(row[1])) for row in rows] == [
        ("000009", "2026-08-11 10:00:59"),
        ("000001", "2026-08-11 10:01:00"),
        ("000007", "2026-08-11 10:02:00"),
    ]
    with engine.connect() as conn:
        saved = conn.execute(text("SELECT source_time, received_at, data_source FROM sm_stock_capital_flow_min WHERE stock_code='000001'")).one()
    assert str(saved[0]) == "2026-08-11 10:00:55"
    assert str(saved[1]) == "2026-08-11 10:01:43"
    assert saved[2] == "east_push2delay"


@pytest.mark.parametrize("epoch", [None, "-", 0, -1, float("inf"), "bad", 10**50])
def test_missing_or_invalid_provider_time_is_rejected(epoch):
    assert fast._parse_flow_item(_item("000001") | {"f124": epoch}) is None


@pytest.mark.parametrize("source_time", [
    None, datetime(2026, 8, 10, 10, 1), datetime(2026, 8, 11, 9, 57, 59),
    datetime(2026, 8, 11, 10, 1, 1),
])
def test_old_missing_or_future_source_cannot_become_a_current_snapshot(monkeypatch, source_time):
    monkeypatch.setattr(fast, "is_trade_day", lambda *_: True)
    monkeypatch.setattr(fast, "load_target_stock_catalog", lambda _engine, **_: _catalog({"000001"}))
    monkeypatch.setattr(fast, "fetch_eastmoney_capital_flow", lambda **_: (
        {"000001": _item("000001") | {"stock_code": "000001", "source_time": source_time}},
        {"provider_total": 1, "provider_seen": 1, "provider_valid": 1, "pages": 1},
    ))
    monkeypatch.setattr(fast, "mysql_named_lock", lambda *_a, **_k: pytest.fail("stale data must not acquire writer lock"))
    with pytest.raises(fast.CoverageError) as error:
        fast.run_sync(now=datetime(2026, 8, 11, 10, 1), reference_engine=object(), minute_engine=object())
    assert error.value.result["selected_codes"] == 0
    assert error.value.result["source_stale_or_missing"] == 1


def test_resumed_and_new_listings_are_collected_without_previous_daily_bars(monkeypatch):
    now = datetime(2026, 8, 11, 10, 1)
    # These are the actual categories omitted by yesterday's K-line universe.
    codes = {"002998", "603448", "920268", "920269"}
    engine = object()
    seen = []

    def catalog_loader(actual_engine, *, target_date, decision_known_at):
        seen.append((actual_engine, target_date, decision_known_at))
        return _catalog(codes)

    monkeypatch.setattr(fast, "is_trade_day", lambda *_: True)
    monkeypatch.setattr(fast, "load_target_stock_catalog", catalog_loader)
    monkeypatch.setattr(fast, "fetch_eastmoney_capital_flow", lambda **_: (
        {code: _item(code) | {"stock_code": code} for code in codes},
        {"provider_total": 4, "provider_seen": 4, "provider_valid": 4, "pages": 1},
    ))
    result = fast.run_sync(now=now, reference_engine=engine, dry_run=True)
    assert seen == [(engine, "2026-08-11", now)]
    assert result["selected_codes"] == result["expected_codes"] == 4
    assert result["missing_codes"] == []
    assert result["written_rows"] == 0


def test_partial_coverage_is_explicit_even_when_existing_gate_passes(monkeypatch):
    codes = {f"{index:06d}" for index in range(1, 101)}
    missing = "000100"
    monkeypatch.setattr(fast, "is_trade_day", lambda *_: True)
    monkeypatch.setattr(fast, "load_target_stock_catalog", lambda _engine, **_: _catalog(codes))
    monkeypatch.setattr(fast, "fetch_eastmoney_capital_flow", lambda **_: (
        {code: _item(code) | {"stock_code": code} for code in codes - {missing}},
        {"provider_total": 100, "provider_seen": 100, "provider_valid": 99, "pages": 1},
    ))
    result = fast.run_sync(now=datetime(2026, 8, 11, 10, 1), reference_engine=object(), dry_run=True)
    assert result["coverage"] == 0.99
    assert result["acquisition_status"] == "PARTIAL"
    assert result["missing_codes"] == [missing]
