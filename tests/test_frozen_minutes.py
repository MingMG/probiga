import datetime as dt

import numpy as np
import pytest

from server.engine import frozen_minutes as fm


DAY = dt.date(2026, 12, 31)
DAILY = dict(open=2., high=2., low=2., close=2., volume=24100, amount=48200)


def _rows():
    a = np.zeros((241, 16), "<u4")
    midnight = int(dt.datetime.combine(DAY, dt.time(), fm.dat.CST).timestamp())
    a[:, 0] = midnight + fm._SECONDS
    a[:, 1:5] = 2000
    a[:, 6] = 1
    a[:, 8] = 200
    return a


def _store(home, rows, code="159915"):
    path = fm.dat.dat_path(home / "datadir", "SZ", "60", code)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(fm.dat.DAT_HEADER + rows.tobytes())


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setattr(fm.spool, "resolve_big_qmt_home", lambda required: tmp_path)
    monkeypatch.setattr(fm.spool, "request", lambda *args, **kwargs: pytest.fail("unexpected request"))
    fm.spool.bridge_paths(tmp_path)["root"].mkdir(parents=True)
    return tmp_path


def test_native_units_time_grid_and_durable_daily_readback(home):
    rows = _rows()
    _store(home, rows)
    data = fm.read_minutes(str(DAY), {"159915": DAILY}, {"159915"})["159915"]
    assert data.shape == (241, 6)
    np.testing.assert_array_equal(data[0], [2, 2, 2, 2, 100, 200])
    rows[45, 0] = rows[44, 0]
    _store(home, rows)
    with pytest.raises(ValueError, match="时点"):
        fm.read_minutes(str(DAY), {"159915": DAILY}, {"159915"})


@pytest.mark.parametrize("field,value", [("open", 2.001), ("volume", 24000), ("amount", 47958)])
def test_rejects_conflicting_daily_even_when_cache_complete(home, field, value):
    _store(home, _rows(), "000001")
    with pytest.raises(ValueError, match="分钟汇总"):
        fm.read_minutes(str(DAY), {"000001": {**DAILY, field: value}}, {"000001"})


def test_missing_stock_or_open_market_never_uses_native_download(home):
    with pytest.raises(ValueError, match="0/241"):
        fm.read_minutes(str(DAY), {"000001": DAILY}, {"000001"})
    tomorrow = dt.datetime.now(fm.dat.CST).date() + dt.timedelta(days=1)
    with pytest.raises(ValueError, match="尚未收盘"):
        fm.read_minutes(str(tomorrow), {"159915": DAILY}, {"159915"})


@pytest.mark.parametrize("case", ["complete", "wrong_date", "real", "changed", "different_model"])
def test_one_day_only_idempotent_159915_readback(home, monkeypatch, case):
    monkeypatch.setattr(fm, "_idle", lambda paths: ("active", "loaded"))
    calls = []
    rows = _rows()
    _store(home, rows[:30])

    def request(action, **params):
        calls.append(action)
        reply = dict(status="ok", source="gj_big_qmt_inner", model_instance_id="active",
                     strategy_loaded_identity_sha256="loaded")
        if action == "capabilities":
            return dict(reply, actions=["minute"], read_only=True, simulation_only=True,
                        real_order_authority=case == "real", automatic_real_order_submission=False)
        assert params["stock_codes"] == ["159915.SZ"]
        assert params["idempotency_key"] == "frozen-159915-20261231"
        assert params["start_date"] == "20261231000000" and params["end_date"] == "20261231235959"
        assert params["download_history"] and params["timeout"] <= 30
        if case == "different_model":
            reply["model_instance_id"] = "switched"
        if case == "changed":
            rows[0, 1] += 1
        rows[:, 7] = rows[:, 15] = 10
        _store(home, rows)
        return dict(reply, rows=[dict(stock_code="159915",
                                      trade_date="2026-12-30" if case == "wrong_date" else str(DAY))])

    monkeypatch.setattr(fm.spool, "request", request)
    if case == "complete":
        for _ in range(2):
            assert len(fm._capture(home, DAY)) == 241
    else:
        with pytest.raises(ValueError):
            fm._capture(home, DAY)
    assert calls == (["capabilities"] if case == "real" else ["capabilities", "minute"])


def test_busy_history_owner_blocks_before_request(home, monkeypatch):
    monkeypatch.setattr(fm.spool, "read_json", lambda *args, **kwargs: dict(
        status="running", native_history_download_status="complete", native_history_download_remaining=0,
        pending_request_count=0, inflight_request_count=1))
    with pytest.raises(ValueError, match="暂缓"):
        fm._capture(home, DAY)
