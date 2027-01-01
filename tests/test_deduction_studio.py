# -*- coding: utf-8 -*-
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from biz.review.deduction_data import _summarize_stock_series, build_deduction_plan
from biz.review.deduction_studio import (
    _split_captions,
    build_subtitle_files,
    render_deduction_html,
    render_deduction_video,
)
from server.api.main import app


def _sample_bars(base_close: float = 20.0, last_chg: float = 10.0) -> list[dict]:
    bars = []
    px = base_close
    for i in range(19):
        bars.append(
            {
                "trade_date": f"2026-11-{i + 1:02d}",
                "open": round(px * 0.99, 2),
                "close": round(px, 2),
                "pre_close": round(px * 0.99, 2),
                "high": round(px * 1.02, 2),
                "low": round(px * 0.98, 2),
                "change_pct": 1.0,
                "amount": 1.2e9,
            }
        )
    last_close = round(px * (1 + last_chg / 100.0), 2)
    bars.append(
        {
            "trade_date": "2026-12-08",
            "open": px,
            "close": last_close,
            "pre_close": px,
            "high": max(px, last_close),
            "low": min(px * 0.96, last_close),
            "change_pct": last_chg,
            "amount": 3.1e9,
        }
    )
    return bars


def _sample_data() -> dict:
    s1 = _summarize_stock_series(
        "002268",
        "电科网安",
        _sample_bars(18.60, 10.0),
        sw_industry="计算机",
        lhb=[{"reason": "连板", "net_wan": 5200.0, "seats": [{"alias": "活跃营业部", "style": "短线", "net_wan": 5200.0}]}],
    )
    s2 = _summarize_stock_series("000034", "神州数码", _sample_bars(29.30, -8.02), sw_industry="计算机")
    assert s1 is not None and s2 is not None
    return {
        "trade_date": "2026-12-08",
        "prev_trade_date": "2026-12-07",
        "generated_at": "2026-12-08T20:15:00+08:00",
        "sample_count": 5579,
        "coverage": 0.999,
        "quality_warnings": [],
        "market_structure": {
            "sample_count": 5579,
            "up_coverage": 0.9383,
            "return_median_pct": 3.41,
            "market_cap_weighted_return_pct": 1.34,
            "decision_facts": {
                "extremes": {"up_count": 393, "down_count": 29},
                "previous_strength": {"mean_return_pct": 1.69, "positive_share": 0.7527},
            },
        },
        "industry_rotation": {
            "rotation_state": "轮动",
            "rank_correlation": -0.44,
            "top3_overlap_count": 0,
            "leaders": [{"industry_name": "国防军工", "median_return_pct": 5.23}],
            "laggards": [{"industry_name": "银行", "median_return_pct": 0.0}],
        },
        "factor_validation": {
            "factors": [
                {"label": "技术趋势", "spread_pct_points": -2.51},
                {"label": "均价偏离", "spread_pct_points": -2.63},
                {"label": "市场弹性", "spread_pct_points": 3.48},
            ]
        },
        "indices": {
            "000001": {"name": "上证指数", "close": 3639.59, "change_pct": 1.08},
            "000688": {"name": "科创50", "close": 1366.16, "change_pct": 2.84},
        },
        "turnover_series": [
            {"trade_date": "2026-12-07", "label": "12-07", "sh_sz_trillion": 1.574, "sh_sz_yi": 15743.0, "up_coverage_pct": 27.9},
            {"trade_date": "2026-12-08", "label": "12-08", "sh_sz_trillion": 1.558, "sh_sz_yi": 15577.0, "up_coverage_pct": 93.8},
        ],
        "ths_sectors": [{"rank": 1, "name": "人形机器人", "change_pct": 4.64, "cum_5d_pct": -1.53}],
        "prev_ths_concepts": [{"rank": 1, "name": "华为昇腾", "change_pct": -2.55}],
        "top_gainers": [s1],
        "prev_hot_feedback": [{**s1, "prev_rank": 1, "prev_change_pct": 10.0, "verdict": "强势晋级"}],
        "decliners": [s2],
        "chart_cards": [
            {"role_label": "空间连板高度", **s1, "minutes": [{"time": "09:30", "pct": 0.2}, {"time": "15:00", "pct": 10.0}]},
            {"role_label": "逆势退潮警示", **s2, "minutes": [{"time": "09:30", "pct": -1.0}, {"time": "15:00", "pct": -8.02}]},
        ],
        "index_minute": [{"time": "09:30", "pct": 0.0}, {"time": "15:00", "pct": 1.08}],
    }


def test_build_plan_and_render_html_objective_contract():
    from biz.review.deduction_store import ACTIVE_HTML_RE

    plan = build_deduction_plan(_sample_data())
    assert len(plan["slides"]) == 7
    assert plan["summary_metrics"]["up_coverage_pct"] == 93.8
    assert plan["summary_metrics"]["rot_corr"] == -0.44
    assert "缩量超跌普涨修复" in plan["regime_tag"]
    assert "电科网安" in plan["slides"][3]["narration"]
    assert "MA5" in plan["slides"][6]["narration"]

    html_doc = render_deduction_html(plan)
    assert "<!DOCTYPE html>" in html_doc
    assert "2026-12-08" in html_doc
    assert "电科网安" in html_doc
    assert "神州数码" in html_doc
    assert "切换全览看板" in html_doc
    assert "<svg" in html_doc
    assert not ACTIVE_HTML_RE.search(html_doc)


def test_subtitle_building_and_video_orchestration(tmp_path: Path):
    plan = build_deduction_plan(_sample_data())
    captions = _split_captions("第一句很长很长的中文市场复盘，需要按照标点符号切分成均匀字幕；这是第二段。", max_chars=18)
    assert all(len(c) <= 18 for c in captions)

    srt_file = tmp_path / "out.srt"
    ass_file = tmp_path / "out.ass"
    build_subtitle_files([("测试第一句。测试第二句。", 0.0, 4.0)], srt_file, ass_file)
    assert "00:00:00,000 -->" in srt_file.read_text(encoding="utf-8")
    assert "Dialogue: 0," in ass_file.read_text(encoding="utf-8")

    def fake_synth(text_val, out_base, **_kw):
        p = Path(out_base).with_suffix(".mp3")
        p.write_bytes(b"ID3FAKEAUDIO" * 120)
        return p

    def fake_run(cmd, **_kw):
        if "-af" in cmd:
            Path(cmd[-1]).write_bytes(b"RIFF" + b"\x00" * 40)
        elif str(cmd[-1]).endswith(".mp4"):
            Path(cmd[-1]).write_bytes(b"FTYPMP4" * 200)
        elif str(cmd[-1]) == "merged.wav":
            (Path(_kw["cwd"]) / "merged.wav").write_bytes(b"RIFF" + b"\x00" * 40)

        class _Res:
            returncode = 0
            stderr = ""

        return _Res()

    with (
        patch("biz.review.deduction_studio._resolve_ffmpeg", return_value="ffmpeg"),
        patch("biz.review.deduction_studio._resolve_edge_browser", return_value=None),
        patch("biz.review.deduction_studio._synthesize_slide_audio", side_effect=fake_synth),
        patch("biz.review.deduction_studio._probe_audio_duration", return_value=2.0),
        patch("biz.review.deduction_studio.subprocess.run", side_effect=fake_run),
    ):
        receipt = render_deduction_video(plan, tmp_path)

    assert receipt["slide_count"] == 7
    assert receipt["mp4_bytes"] > 0
    assert Path(receipt["html_path"]).is_file()
    assert Path(receipt["srt_path"]).is_file()
    assert Path(receipt["mp4_path"]).is_file()
    saved_script = json.loads(Path(receipt["script_path"]).read_text(encoding="utf-8"))
    assert saved_script["trade_date"] == "2026-12-08"


def test_deduction_api_route_serves_json_and_html(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("PROBIGA_ADMIN_AUTH_ENABLED", "false")
    monkeypatch.setenv("PROBIGA_DEDUCTION_DIR", str(tmp_path))
    client = TestClient(app)
    with (
        patch("server.api.routers.hot_data.get_engine", return_value=object()),
        patch(
            "biz.review.deduction_data.resolve_deduction_target_date",
            return_value=("2026-12-08", False, "2026-12-08"),
        ),
        patch("biz.review.deduction_data.collect_deduction_data", return_value=_sample_data()),
        patch("biz.review.deduction_store.list_deduction_catalog", return_value=[]),
    ):
        resp_json = client.get("/api/hot-data/daily-review/deduction?review_date=2026-12-08&format=json&refresh=1")
        resp_html = client.get("/api/hot-data/daily-review/deduction?review_date=2026-12-08&format=html&embedded=1")
    assert resp_json.status_code == 200
    payload = resp_json.json()
    assert payload["trade_date"] == "2026-12-08"
    assert "video" in payload
    assert "capabilities" in payload
    assert resp_html.status_code == 200
    assert resp_html.headers.get("x-frame-options") == "SAMEORIGIN"
    assert "text/html" in resp_html.headers["content-type"]
    assert "电科网安" in resp_html.text


def test_deduction_store_runtime_dir_chunk_ingest_and_range_streaming(tmp_path: Path, monkeypatch):
    import base64
    import hashlib
    from biz.review.deduction_store import (
        CHUNK_SCHEMA,
        COMMIT_SCHEMA,
        deduction_day_dir,
        deduction_runtime_root,
        plan_source_digest,
    )
    from server.common.qmt_linux_ingest_protocol import new_request_headers

    acc_root = tmp_path / "data-acceptance"
    monkeypatch.setenv("PROBIGA_ADMIN_AUTH_ENABLED", "false")
    monkeypatch.delenv("PROBIGA_DEDUCTION_DIR", raising=False)
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path / "jobs"))
    monkeypatch.setenv("PROBIGA_DATA_ACCEPTANCE_ROOT", str(acc_root))
    assert deduction_runtime_root() == acc_root / "deduction_studio"

    plan = build_deduction_plan(_sample_data())
    plan_copy = json.loads(json.dumps(plan))
    plan_copy["generated_at"] = "2099-01-01T00:00:00+08:00"
    assert plan_source_digest(plan) == plan_source_digest(plan_copy)

    fake_mp4 = b"\x00\x00\x00\x20ftypisom" + (b"DATABLOCK" * 200)
    mid = len(fake_mp4) // 2
    secret = "t" * 40
    client = TestClient(app)

    with patch("server.api.routers.qmt_ingest.get_ai_bridge_config", return_value={"token": secret}):
        upload_id = "0123456789abcdef0123456789abcdef"
        for idx, part in enumerate((fake_mp4[:mid], fake_mp4[mid:])):
            chunk_body = {
                "schema": CHUNK_SCHEMA,
                "upload_id": upload_id,
                "trade_date": "2026-12-08",
                "chunk_index": idx,
                "total_chunks": 2,
                "chunk_sha256": hashlib.sha256(part).hexdigest(),
                "chunk_b64": base64.b64encode(part).decode("ascii"),
            }
            r_chunk = client.post(
                "/api/qmt-ingest/deduction-artifact/chunk",
                content=json.dumps(chunk_body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8"),
                headers={**new_request_headers(secret, chunk_body), "Content-Type": "application/json"},
            )
            assert r_chunk.status_code == 200

        commit_body = {
            "schema": COMMIT_SCHEMA,
            "upload_id": upload_id,
            "trade_date": "2026-12-08",
            "total_chunks": 2,
            "mp4_bytes": len(fake_mp4),
            "mp4_sha256": hashlib.sha256(fake_mp4).hexdigest(),
            "html_text": render_deduction_html(plan),
            "srt_text": "1\n00:00:00,000 --> 00:00:02,000\n客观复盘\n",
            "script_json_text": json.dumps(plan, ensure_ascii=False),
            "meta": {"duration_seconds": 120.5, "voice": "zh-CN-YunxiNeural", "generator_host": "win-test"},
        }
        r_commit = client.post(
            "/api/qmt-ingest/deduction-artifact/commit",
            content=json.dumps(commit_body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8"),
            headers={**new_request_headers(secret, commit_body), "Content-Type": "application/json"},
        )
        assert r_commit.status_code == 200
        assert r_commit.json()["status"] == "ready"
        assert r_commit.json()["mp4_bytes"] == len(fake_mp4)

    committed_mp4 = deduction_day_dir("2026-12-08", create=False) / "deduction_2026-12-08.mp4"
    assert committed_mp4.read_bytes() == fake_mp4

    with (
        patch("server.api.routers.hot_data.get_engine", return_value=object()),
        patch(
            "biz.review.deduction_data.resolve_deduction_target_date",
            return_value=("2026-12-08", True, "2026-12-08"),
        ),
        patch("biz.review.deduction_studio.ffmpeg_available", return_value=False),
    ):
        meta_resp = client.get("/api/hot-data/daily-review/deduction/video?review_date=2026-12-12")
        assert meta_resp.status_code == 200
        assert meta_resp.json()["has_video"] is True
        assert meta_resp.json()["fallback"] is True

        range_resp = client.get(
            "/api/hot-data/daily-review/deduction/video?review_date=2026-12-08&download=true",
            headers={"Range": "bytes=4-11"},
        )
        assert range_resp.status_code == 206
        assert range_resp.headers["content-range"] == f"bytes 4-11/{len(fake_mp4)}"
        assert range_resp.content == fake_mp4[4:12]

        force_resp = client.get("/api/hot-data/daily-review/deduction/video?review_date=2026-12-08&force=true")
        assert force_resp.status_code == 409


def test_review_deduction_page_registered_in_frontend():
    root = Path(__file__).resolve().parents[1]
    index_html = (root / "server/static/index.html").read_text(encoding="utf-8")
    app_js = (root / "server/static/js/app.js").read_text(encoding="utf-8")
    shell_js = (root / "server/static/js/ui-shell.js").read_text(encoding="utf-8")

    assert 'id="tab-review-deduction"' in index_html
    assert "'review-deduction':'🎬 复盘演绎与视频'" in index_html
    assert "id:'review-deduction'" in app_js
    assert "'review-deduction': function" in app_js
    assert "id: 'review-deduction'" in shell_js


def test_deduction_studio_cli_help_parses_cleanly():
    import pytest
    from biz.review.deduction_studio import main

    with pytest.raises(SystemExit) as exc:
        main(["--help"])
    assert exc.value.code == 0


def test_daily_deduction_daemon_slot_schedule(tmp_path: Path):
    import json
    import shutil
    import subprocess
    import sys

    if sys.platform != "win32":
        return
    pwsh = shutil.which("powershell.exe")
    if not pwsh:
        return

    root = Path(__file__).resolve().parents[1]
    daemon = root / "tools/run_daily_deduction_daemon.ps1"
    state_root = tmp_path / "deduction"
    state_root.mkdir()

    def probe(iso_ts: str) -> dict:
        out = subprocess.check_output(
            [
                pwsh, "-NoProfile", "-ExecutionPolicy", "Bypass",
                "-File", str(daemon),
                "-StateRoot", str(state_root),
                "-DryRun", "-SimulateNow", iso_ts,
            ],
            text=True,
            encoding="utf-8",
        )
        return json.loads(out.strip())

    assert probe("2026-12-08T18:44:00+08:00")["due_slot"] is None
    assert probe("2026-12-08T18:45:00+08:00")["due_slot"] == "18:45"
    assert probe("2026-12-08T19:50:00+08:00")["due_slot"] == "19:50"
    assert probe("2026-12-12T19:55:00+08:00")["due_slot"] is None  # Saturday

    (state_root / "daemon-slots.json").write_text(
        json.dumps({"trade_date": "2026-12-08", "completed": ["18:45", "19:50"], "attempts": {}}),
        encoding="utf-8",
    )
    assert probe("2026-12-08T20:10:00+08:00")["due_slot"] is None


def test_upload_deduction_artifacts_rejects_redirect_status(tmp_path: Path, monkeypatch):
    import pytest
    import httpx
    from biz.review.deduction_store import DeductionStoreError, upload_deduction_artifacts

    day_dir = tmp_path / "2026-12-29"
    day_dir.mkdir()
    (day_dir / "deduction_2026-12-29.mp4").write_bytes(b"\x00\x00\x00\x18ftypmp42" + b"\x00" * 1024)

    class _RedirectClient:
        def __init__(self, *args, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def post(self, url, **kwargs):
            return httpx.Response(301, text="<html>301 Moved Permanently</html>", headers={"Location": "https://example.test/"})

    monkeypatch.setattr(httpx, "Client", _RedirectClient)
    with pytest.raises(DeductionStoreError, match=r"HTTP 301"):
        upload_deduction_artifacts(day_dir, "2026-12-29", server_url="http://example.test", secret="t" * 40)


def test_daily_deduction_video_script_defaults_to_local_api():
    import shutil
    import subprocess
    import sys

    root = Path(__file__).resolve().parents[1]
    script_path = root / "tools/run_daily_deduction_video.ps1"
    script_text = script_path.read_text(encoding="utf-8")
    assert "http://127.0.0.1:18000" in script_text
    assert "http://47.113.123.190" not in script_text
    assert '$ErrorActionPreference = "Continue"' in script_text

    if sys.platform != "win32":
        return
    pwsh = shutil.which("powershell.exe")
    if not pwsh:
        return
    parse_cmd = (
        "$errs = $null; "
        f"[System.Management.Automation.Language.Parser]::ParseFile('{script_path}', [ref]$null, [ref]$errs) | Out-Null; "
        "if ($errs -and $errs.Count -gt 0) { $errs | ForEach-Object { Write-Error $_.Message }; exit 1 }"
    )
    subprocess.check_call([pwsh, "-NoProfile", "-Command", parse_cmd])


def test_render_deduction_handles_unavailable_industry_rotation():
    data = _sample_data()
    data["industry_rotation"] = {
        "status": "unavailable",
        "reason": "目标日QMT_VALIDATED申万一级行业快照不可用",
        "industries": [],
    }
    data["ths_sectors"][0]["change_pct"] = None
    data["chart_cards"][0]["low_pct"] = None

    plan = build_deduction_plan(data)
    html_doc = render_deduction_html(plan)

    assert plan["summary_metrics"]["rot_corr"] is None
    assert plan["summary_metrics"]["rot_overlap"] is None
    assert "暂缺" in plan["slides"][1]["title"]
    assert "None" not in plan["slides"][1]["title"]
    assert "None" not in plan["slides"][1]["narration"]
    assert "相关系数 <strong class=\"dn\">暂缺</strong>" in html_doc
    assert "前三重合 <strong>暂缺</strong>" in html_doc

