"""A first-minute rejection must not turn a truncated native tape into a trading day."""
import pytest

from server.engine.replay_archive import archive_daily, archive_first_minute, archive_minutes
from tests.test_replay_archive import CODE, DAY, GRID, bar, root, write


@pytest.fixture
def daily(root):
    write(root, "60", [bar(GRID[0]), bar(GRID[1], close=10_050)])
    return dict(archive_daily(CODE, DAY), auction_open=10.0)


def test_real_first_print_on_partial_session_in_shares(daily):
    assert archive_first_minute(CODE, DAY, daily) == (10.05, 2_000_000, "qmt_datadir_local")
    assert archive_minutes(CODE, DAY, daily["close"]) == ([], "INCOMPLETE_OR_DUPLICATE_GRID")


@pytest.mark.parametrize("change", [
    {"auction_open": 10.01}, {"open": 9.98, "auction_open": 9.98}, {"close": 9.99},
    {"volume": 7}, {"suspended": True}, {"auction_open": float("nan")},
])
def test_daily_or_auction_contradiction(daily, change):
    assert archive_first_minute(CODE, DAY, dict(daily, **change)) is None


@pytest.mark.parametrize("prints", [
    [bar(GRID[1])], [bar(GRID[0])], [bar(GRID[0]), bar(GRID[2])],
    [bar(GRID[0]), bar(GRID[1]), bar(GRID[1])],
    [bar(GRID[0], close=9_990), bar(GRID[1])],
    [bar(GRID[0]), bar(GRID[1], day="2026-11-27")],
    [bar(GRID[0]), bar(GRID[1], close=10_200)],
    [bar(GRID[0]), bar(GRID[1], lots=0, amount=0)],
    [bar(GRID[0]), bar(GRID[1], amount=10)],
])
def test_missing_duplicate_or_impossible_records(root, daily, prints):
    write(root, "60", prints)
    assert archive_first_minute(CODE, DAY, daily) is None


def test_two_native_origins_must_agree(root, daily, monkeypatch):
    mini = root / "mini"
    monkeypatch.setenv("QMT_MINI_DATADIR", str(mini))
    write(mini, "86400", [bar("00:00:00", 240 * 20_000, 240 * 20_000_000 + 15)])
    write(mini, "60", [bar(GRID[0]), bar(GRID[1], close=10_050)])
    assert archive_first_minute(CODE, DAY, daily) == (10.05, 2_000_000, "qmt_datadir_mini")
    write(mini, "60", [bar(GRID[0]), bar(GRID[1]), bar(GRID[2])])
    assert archive_first_minute(CODE, DAY, daily) is None
