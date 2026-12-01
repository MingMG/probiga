from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from server.api.routers.market_home import build_sector_intraday_rotation
from server.common import index_live, sector_heatmap_store, sector_live

SHANGHAI = ZoneInfo("Asia/Shanghai")


def _ts(day: str, hhmm: str) -> int:
    dt = datetime.fromisoformat(f"{day}T{hhmm}:00").replace(tzinfo=SHANGHAI)
    return int(dt.timestamp())


def test_intraday_board_and_index_rotation_relay(monkeypatch, tmp_path: Path):
    db_file = tmp_path / "sector_heatmap.sqlite3"
    monkeypatch.setattr(sector_heatmap_store, "_path", lambda create=False, root=None: db_file)
    monkeypatch.setattr(sector_live, "_path", lambda create=False, root=None: db_file)
    monkeypatch.setattr(index_live, "_path", lambda create=False, root=None: db_file)

    day = "2026-12-01"
    snapshots = [
        ("09:35", [
            {"f12": "BK0801", "f14": "华为概念", "f3": 2.4, "f62": 12.0e8, "f6": 80e8, "f124": _ts(day, "09:35")},
            {"f12": "BK0901", "f14": "机器人", "f3": 0.4, "f62": 1.0e8, "f6": 20e8, "f124": _ts(day, "09:35")},
            {"f12": "BK0475", "f14": "银行", "f3": -0.6, "f62": -5.0e8, "f6": 40e8, "f124": _ts(day, "09:35")},
        ], [
            {"index_code": "000001", "index_name": "上证指数", "price": 3300.0, "change_pct": 0.10, "as_of": f"{day}T09:35:00+08:00"},
            {"index_code": "000300", "index_name": "沪深300", "price": 3900.0, "change_pct": 0.05, "as_of": f"{day}T09:35:00+08:00"},
        ]),
        ("09:50", [
            {"f12": "BK0801", "f14": "华为概念", "f3": 3.1, "f62": 18.0e8, "f6": 120e8, "f124": _ts(day, "09:50")},
            {"f12": "BK0901", "f14": "机器人", "f3": 1.5, "f62": 6.0e8, "f6": 50e8, "f124": _ts(day, "09:50")},
            {"f12": "BK0475", "f14": "银行", "f3": -1.3, "f62": -13.0e8, "f6": 75e8, "f124": _ts(day, "09:50")},
        ], [
            {"index_code": "000001", "index_name": "上证指数", "price": 3290.0, "change_pct": -0.20, "as_of": f"{day}T09:50:00+08:00"},
            {"index_code": "000300", "index_name": "沪深300", "price": 3885.0, "change_pct": -0.35, "as_of": f"{day}T09:50:00+08:00"},
        ]),
        ("10:05", [
            {"f12": "BK0801", "f14": "华为概念", "f3": 3.2, "f62": 19.0e8, "f6": 150e8, "f124": _ts(day, "10:05")},
            {"f12": "BK0901", "f14": "机器人", "f3": 4.2, "f62": 22.0e8, "f6": 160e8, "f124": _ts(day, "10:05")},
            {"f12": "BK0475", "f14": "银行", "f3": -2.1, "f62": -24.0e8, "f6": 110e8, "f124": _ts(day, "10:05")},
            {"f12": "BK0500", "f14": "低空经济", "f3": 0.2, "f62": 0.5e8, "f6": 10e8, "f124": _ts(day, "10:05")},
        ], [
            {"index_code": "000001", "index_name": "上证指数", "price": 3280.0, "change_pct": -0.50, "as_of": f"{day}T10:05:00+08:00"},
            {"index_code": "000300", "index_name": "沪深300", "price": 3870.0, "change_pct": -0.70, "as_of": f"{day}T10:05:00+08:00"},
        ]),
    ]

    import sqlite3
    with sqlite3.connect(db_file) as db:
        for hhmm, board_rows, idx_rows in snapshots:
            obs = datetime.fromisoformat(f"{day}T{hhmm}:10")
            sector_live._record_intraday_minute(db, 3, day, obs, board_rows)
            index_live._record_index_intraday_minute(db, day, obs, idx_rows)

    result = build_sector_intraday_rotation(
        day,
        kind="concept",
        metric="net_inflow",
        window_min=15,
        extra="低空经济",
        now=datetime.fromisoformat(f"{day}T10:05:20"),
    )
    assert result["status"] == "ok"
    assert result["times"] == ["09:35", "09:50", "10:05"]
    assert result["point_count"] == 3

    # Pulse 09:50 -> 10:05: 机器人 +16亿 成为第一，银行 -11亿 砸盘第一
    assert result["pulse"]["base_minute"] == "09:50"
    assert result["pulse"]["top_surge"][0]["name"] == "机器人"
    assert result["pulse"]["top_surge"][0]["delta_inflow_yi"] == 16.0
    assert result["pulse"]["top_dump"][0]["name"] == "银行"
    assert result["pulse"]["top_dump"][0]["delta_inflow_yi"] == -11.0

    # Pinned extra board included
    names = [s["name"] for s in result["series"]]
    assert "低空经济" in names
    assert "华为概念" in names
    assert "机器人" in names
    assert "银行" in names

    # Index aligned to board timeline
    sh = next(i for i in result["indices"] if i["code"] == "000001")
    assert sh["change_values"] == [0.1, -0.2, -0.5]

    # Timeline captures relay & index drag
    assert len(result["timeline"]) >= 2
    assert result["timeline"][0]["leaders"][0]["name"] == "机器人"
    assert result["timeline"][0]["sh_delta_pct"] == -0.3


def test_intraday_rotation_empty_is_honest(monkeypatch, tmp_path: Path):
    db_file = tmp_path / "empty.sqlite3"
    monkeypatch.setattr(sector_heatmap_store, "_path", lambda create=False, root=None: db_file)
    monkeypatch.setattr(sector_live, "_path", lambda create=False, root=None: db_file)
    monkeypatch.setattr(index_live, "_path", lambda create=False, root=None: db_file)

    result = build_sector_intraday_rotation(
        "2026-12-01",
        now=datetime.fromisoformat("2026-12-01T09:10:00"),
    )
    assert result["status"] == "empty"
    assert result["series"] == []
    assert result["times"] == []


def test_sidebar_pins_intraday_flow_at_top():
    root = Path(__file__).resolve().parents[1]
    app_js = (root / "server" / "static" / "js" / "app.js").read_text(encoding="utf-8")
    index_html = (root / "server" / "static" / "index.html").read_text(encoding="utf-8")

    nav_start = app_js.index("var APP_NAV = [")
    nav_snippet = app_js[nav_start : nav_start + 320]
    assert nav_snippet.index("id:'intraday-flow'") < nav_snippet.index("id:'workbench'")
    assert "intraday-flow-rotation.js" in index_html
    assert 'id="tab-intraday-flow"' in index_html
