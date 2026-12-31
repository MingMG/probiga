"""Small native-format binary fixtures, without a QMT process or database."""
from datetime import datetime
import struct

import pytest

from integrations.qmt.datadir import CST, DAT_HEADER
from server.common.qmt_history_coverage import minute_time_grid
from server.engine.replay_archive import archive_daily, archive_minutes


DAY = "2026-11-30"
CODE = "002144"
GRID = minute_time_grid()


def bar(t, lots=20_000, amount=20_000_000, close=10_000, day=DAY):
    stamp = int(datetime.fromisoformat(day + " " + t).replace(tzinfo=CST).timestamp())
    return struct.pack("<16I", stamp, 10000, 10100, 9900, close, 0, lots, 0,
                       amount & 0xffffffff, amount >> 32, 0, 0, 0, 10000, 0, 0)


def write(root, period, bars):
    path = root / "SZ" / period / (CODE + ".DAT")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(DAT_HEADER + b"".join(bars))


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv("QMT_DATADIR", str(tmp_path))
    monkeypatch.delenv("QMT_MINI_DATADIR", raising=False)
    write(tmp_path, "86400", [bar("00:00:00", 240 * 20_000, 240 * 20_000_000 + 15)])
    return tmp_path


@pytest.mark.parametrize("auction", [[], [bar(GRID[0], 0, 0)], [bar(GRID[0])]])
def test_exact_trade_grid_in_shares_without_double_counting_the_auction(root, auction):
    write(root, "60", auction + [bar(t) for t in GRID[1:]])
    daily = archive_daily(CODE, DAY)
    assert daily["amount"] == 4_800_000_015  # includes the upper uint32 word
    rows, reason = archive_minutes(CODE, DAY, daily["close"])
    assert reason is None and len(rows) == 240
    assert rows[0] == (CODE, datetime(2026, 11, 30, 9, 31), 10., 2_000_000, 20_000_000, "qmt_datadir_local")
    assert sum(r[3] for r in rows) == daily["volume"]


def test_distinct_opening_print_is_retained_once_for_vwap(root):
    auction = bar(GRID[0], 10, 10_000)
    write(root, "86400", [bar("00:00:00", 240 * 20_000 + 10, 240 * 20_000_000 + 10_015)])
    write(root, "60", [auction, auction] + [bar(t) for t in GRID[1:]])
    rows, reason = archive_minutes(CODE, DAY, 10.)
    assert reason is None and len(rows) == 241
    assert rows[0][3] == 1000 and rows[1][3] == 2_000_000


@pytest.mark.parametrize("replacement,reason", [
    (bar(GRID[2]), "INCOMPLETE_OR_DUPLICATE_GRID"),
    (bar("12:00:00"), "OFF_GRID_MINUTE"),
    (bar(GRID[1], day="2026-11-27"), "INCOMPLETE_OR_DUPLICATE_GRID"),
    (bar(GRID[1], lots=1), "DAILY_VOLUME_OR_AMOUNT_MISMATCH"),
    (bar(GRID[1], amount=19_990_000), "DAILY_VOLUME_OR_AMOUNT_MISMATCH"),
    (bar(GRID[1], close=10_300), "PRICE_OUTSIDE_DAILY_RANGE"),
])
def test_bad_source_evidence_blocks_that_security_only(root, replacement, reason):
    write(root, "60", [replacement] + [bar(t) for t in GRID[2:]])
    assert archive_minutes(CODE, DAY, 10.) == ([], reason)


def test_stale_truncated_or_inconsistent_daily_and_minute_files_are_not_used(root):
    assert archive_daily(CODE, "2026-11-27") is None
    assert archive_daily("002145", DAY) is None
    assert archive_minutes(CODE, DAY, 10.) == ([], "MISSING_MINUTE_SESSION")
    assert archive_minutes(CODE, DAY, 10.01) == ([], "DAILY_CLOSE_MISMATCH")
    write(root, "60", [bar(t) for t in GRID[1:-1]] + [bar(GRID[-1], close=9990)])
    assert archive_minutes(CODE, DAY, 10.) == ([], "MINUTE_CLOSE_MISMATCH")
    write(root, "86400", [bar("00:00:00"), bar("00:00:00")])
    assert archive_daily(CODE, DAY) is None
    write(root, "86400", [b"truncated"])
    assert archive_daily(CODE, DAY) is None


def test_mini_history_is_used_only_with_its_own_matching_daily_bar(root, monkeypatch):
    mini = root / "mini"
    monkeypatch.setenv("QMT_MINI_DATADIR", str(mini))
    write(mini, "60", [bar(t) for t in GRID[1:]])
    assert archive_minutes(CODE, DAY, 10.) == ([], "MISSING_MINUTE_SESSION")
    write(mini, "86400", [bar("00:00:00", 240 * 20_000, 240 * 20_000_000 + 15)])
    rows, reason = archive_minutes(CODE, DAY, 10.)
    assert not reason and len(rows) == 240 and {r[-1] for r in rows} == {"qmt_datadir_mini"}
    write(root, "60", [bar(t, close=9_990 if t == GRID[1] else 10_000) for t in GRID[1:]])
    assert archive_minutes(CODE, DAY, 10.) == ([], "ARCHIVE_MINUTE_CONFLICT")
    write(mini, "86400", [bar("00:00:00", 240 * 20_000, 240 * 20_000_000 + 16)])
    assert archive_daily(CODE, DAY) is None
    assert archive_minutes(CODE, DAY, 10.) == ([], "ARCHIVE_DAILY_CONFLICT")


def test_configured_home_probes_both_sources_in_importer_order(tmp_path, monkeypatch):
    monkeypatch.delenv("QMT_DATADIR", raising=False)
    monkeypatch.delenv("QMT_MINI_DATADIR", raising=False)
    monkeypatch.setenv("BIG_QMT_HOME", str(tmp_path))
    for root in (tmp_path / "datadir", tmp_path / "userdata_mini" / "datadir"):
        write(root, "86400", [bar("00:00:00", 240 * 20_000, 240 * 20_000_000 + 15)])
        write(root, "60", [bar(t) for t in GRID[1:]])
    rows, reason = archive_minutes(CODE, DAY, 10.)
    assert not reason and rows[0][-1] == "qmt_datadir_mini"
