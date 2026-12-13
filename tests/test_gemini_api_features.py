# -*- coding: utf-8 -*-
from __future__ import annotations

import base64
import json
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from server.api.routers import ai_bridge as ai_bridge_router
from server.api.routers import market_pulse as market_pulse_router
from server.common.config import get_settings
from server.common.gemini_api import (
    DEFAULT_IMAGE_MODEL,
    DEFAULT_TEXT_MODEL,
    DEFAULT_TRANSCRIBE_MODEL,
    GeminiAPIError,
    generate_briefing_cover,
    run_quant_assistant,
    stream_text,
    transcribe_audio,
)


class _SeqInteractions:
    def __init__(self, responses):
        self.calls: list[dict] = []
        self._responses = list(responses)

    def create(self, **kwargs):
        self.calls.append(kwargs)
        resp = self._responses.pop(0)
        if isinstance(resp, Exception):
            raise resp
        return resp


def test_stream_text_yields_start_deltas_and_done_with_previous_id(monkeypatch, tmp_path):
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    monkeypatch.setenv("GEMINI_USAGE_FILE", str(tmp_path / "usage.json"))
    get_settings.cache_clear()
    events = [
        SimpleNamespace(event_type="interaction.created", interaction=SimpleNamespace(id="int_s2")),
        SimpleNamespace(event_type="step.delta", delta=SimpleNamespace(type="text", text="第一段，")),
        SimpleNamespace(event_type="step.delta", delta=SimpleNamespace(type="thought_summary", text="ignored")),
        SimpleNamespace(event_type="step.delta", delta=SimpleNamespace(type="text", text="第二段。")),
        SimpleNamespace(
            event_type="interaction.completed",
            interaction=SimpleNamespace(
                id="int_s2",
                usage=SimpleNamespace(total_input_tokens=40, total_output_tokens=15, total_tokens=55),
            ),
        ),
    ]
    interactions = _SeqInteractions([iter(events)])
    client = SimpleNamespace(interactions=interactions)
    try:
        out = list(
            stream_text(
                "继续追问支撑位",
                system_instruction="仅基于事实",
                previous_interaction_id="int_s1",
                client=client,
            )
        )
        assert [e["type"] for e in out] == ["start", "delta", "delta", "done"]
        assert out[0]["interaction_id"] == "int_s2"
        assert out[1]["text"] == "第一段，"
        assert out[2]["text"] == "第二段。"
        assert out[3]["text"] == "第一段，第二段。"
        assert out[3]["usage"]["total_tokens"] == 55
        assert interactions.calls[0]["stream"] is True
        assert interactions.calls[0]["previous_interaction_id"] == "int_s1"
        assert interactions.calls[0]["model"] == DEFAULT_TEXT_MODEL
    finally:
        get_settings.cache_clear()


def test_stream_text_raises_on_error_event(monkeypatch, tmp_path):
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    monkeypatch.setenv("GEMINI_USAGE_FILE", str(tmp_path / "usage.json"))
    get_settings.cache_clear()
    events = [SimpleNamespace(event_type="error", error="upstream aborted")]
    client = SimpleNamespace(interactions=_SeqInteractions([iter(events)]))
    try:
        with pytest.raises(GeminiAPIError, match="upstream aborted"):
            list(stream_text("hello", client=client))
    finally:
        get_settings.cache_clear()


def test_transcribe_audio_smart_mode_and_validation(monkeypatch, tmp_path):
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    monkeypatch.setenv("GEMINI_USAGE_FILE", str(tmp_path / "usage.json"))
    get_settings.cache_clear()
    interactions = _SeqInteractions(
        [
            SimpleNamespace(
                id="int_asr_1",
                output_text="1. 三季度营收同比增长 24%。\n2. 维持全年资本开支指引。",
                usage=SimpleNamespace(total_input_tokens=300, total_output_tokens=40, total_tokens=340),
            )
        ]
    )
    client = SimpleNamespace(interactions=interactions)
    try:
        audio = b"ID3" + b"\x00" * 32
        res = transcribe_audio(
            audio,
            "audio/mpeg",
            mode="smart",
            language_codes=["zh-CN", "en-US"],
            client=client,
        )
        assert res["model"] == DEFAULT_TRANSCRIBE_MODEL
        assert res["mode"] == "smart"
        assert "营收同比增长 24%" in res["transcript"]
        call = interactions.calls[0]
        assert call["input"][0]["type"] == "audio"
        assert call["input"][0]["mime_type"] == "audio/mpeg"
        assert call["input"][0]["data"] == base64.b64encode(audio).decode("ascii")
        assert call["generation_config"] == {
            "transcription_config": {"mode": "smart", "language_codes": ["zh-CN", "en-US"]}
        }

        with pytest.raises(ValueError, match="Unsupported audio MIME"):
            transcribe_audio(b"abc", "application/octet-stream", client=client)
        with pytest.raises(ValueError, match="Unsupported transcription mode"):
            transcribe_audio(b"abc", "audio/wav", mode="invalid", client=client)
    finally:
        get_settings.cache_clear()


def test_run_quant_assistant_executes_tool_calls_and_handles_errors(monkeypatch, tmp_path):
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    monkeypatch.setenv("GEMINI_USAGE_FILE", str(tmp_path / "usage.json"))
    get_settings.cache_clear()

    round1 = SimpleNamespace(
        id="int_fc_1",
        output_text=None,
        steps=[
            SimpleNamespace(type="function_call", id="call_1", name="get_stock", arguments={"code": "600519"}),
            SimpleNamespace(type="function_call", id="call_2", name="broken_tool", arguments={}),
        ],
        usage=SimpleNamespace(total_input_tokens=100, total_output_tokens=20, total_tokens=120),
    )
    round2 = SimpleNamespace(
        id="int_fc_2",
        output_text="600519 最新收盘 1500 元，注意 broken_tool 暂不可用。",
        steps=[],
        usage=SimpleNamespace(total_input_tokens=160, total_output_tokens=30, total_tokens=190),
    )
    interactions = _SeqInteractions([round1, round2])
    client = SimpleNamespace(interactions=interactions)

    def _broken():
        raise RuntimeError("boom")

    try:
        res = run_quant_assistant(
            "查一下 600519",
            tool_declarations=[{"type": "function", "name": "get_stock", "parameters": {"type": "object"}}],
            tool_handlers={
                "get_stock": lambda code: {"code": code, "close": 1500.0},
                "broken_tool": _broken,
            },
            client=client,
        )
        assert res["rounds"] == 2
        assert res["interaction_id"] == "int_fc_2"
        assert "1500" in res["answer"]
        assert len(res["tool_calls"]) == 2
        assert res["tool_calls"][0]["ok"] is True
        assert res["tool_calls"][1]["ok"] is False
        assert interactions.calls[1]["previous_interaction_id"] == "int_fc_1"
        sent_results = interactions.calls[1]["input"]
        assert sent_results[0]["type"] == "function_result"
        assert sent_results[0]["call_id"] == "call_1"
        assert json.loads(sent_results[0]["result"][0]["text"]) == {"code": "600519", "close": 1500.0}
        assert "boom" in sent_results[1]["result"][0]["text"]
    finally:
        get_settings.cache_clear()


def test_generate_briefing_cover_returns_data_url_and_saves_file(monkeypatch, tmp_path):
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    monkeypatch.setenv("GEMINI_USAGE_FILE", str(tmp_path / "usage.json"))
    get_settings.cache_clear()
    png_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 24
    b64_png = base64.b64encode(png_bytes).decode("ascii")
    interactions = _SeqInteractions(
        [
            SimpleNamespace(
                output_text="封面已生成",
                output_image=SimpleNamespace(data=b64_png, mime_type="image/png"),
                usage=SimpleNamespace(total_input_tokens=80, total_output_tokens=200, total_tokens=280),
            )
        ]
    )
    client = SimpleNamespace(interactions=interactions)
    out_file = tmp_path / "covers" / "daily.png"
    try:
        res = generate_briefing_cover(
            "2026-12-13 A股盘后复盘",
            subtitle="算力回流 · 量能放大",
            highlights=["两市成交额 1.8 万亿", "AI 算力领涨"],
            aspect_ratio="16:9",
            output_path=out_file,
            client=client,
        )
        assert res["model"] == DEFAULT_IMAGE_MODEL
        assert res["mime_type"] == "image/png"
        assert res["data_url"] == f"data:image/png;base64,{b64_png}"
        assert res["bytes_size"] == len(png_bytes)
        assert out_file.read_bytes() == png_bytes
        call = interactions.calls[0]
        assert call["response_modalities"] == ["text", "image"]
        assert call["response_format"] == {"type": "image", "aspect_ratio": "16:9"}
        assert "max_output_tokens" not in call
    finally:
        get_settings.cache_clear()


def test_router_endpoints_for_all_four_gemini_features(monkeypatch, tmp_path):
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    get_settings.cache_clear()
    app = FastAPI()
    app.include_router(ai_bridge_router.router, prefix="/api")
    app.include_router(market_pulse_router.router, prefix="/api")
    client = TestClient(app)

    monkeypatch.setattr(
        ai_bridge_router,
        "stream_text",
        lambda *a, **kw: iter(
            [
                {"type": "start", "interaction_id": "int_1", "model": DEFAULT_TEXT_MODEL},
                {"type": "delta", "text": "流式回复"},
                {"type": "done", "interaction_id": "int_1", "model": DEFAULT_TEXT_MODEL, "text": "流式回复", "usage": {}},
            ]
        ),
    )
    monkeypatch.setattr(
        ai_bridge_router,
        "run_quant_assistant",
        lambda *a, **kw: {
            "answer": "工具检索完毕",
            "interaction_id": "int_qa_1",
            "model": DEFAULT_TEXT_MODEL,
            "tool_calls": [{"name": "get_upcoming_calendar", "arguments": {}, "ok": True, "result_preview": "[]"}],
            "rounds": 2,
        },
    )
    monkeypatch.setattr(
        market_pulse_router,
        "transcribe_audio",
        lambda *a, **kw: {
            "transcript": "业绩会核心纪要：四季度订单饱满，毛利率环比提升。",
            "interaction_id": "int_tr_1",
            "model": DEFAULT_TRANSCRIBE_MODEL,
            "mode": "smart",
        },
    )
    monkeypatch.setattr(
        market_pulse_router,
        "save_knowledge_doc",
        lambda title, content, category="": {"doc_id": "kb_audio_1", "title": title, "category": category},
    )
    monkeypatch.setattr(
        market_pulse_router,
        "generate_briefing_cover",
        lambda *a, **kw: {
            "model": DEFAULT_IMAGE_MODEL,
            "mime_type": "image/png",
            "aspect_ratio": "16:9",
            "image_base64": "AAAA",
            "data_url": "data:image/png;base64,AAAA",
            "bytes_size": 3,
            "output_path": None,
            "caption": "ok",
        },
    )

    try:
        # 1. Streaming SSE
        r_stream = client.post(
            "/api/ai-bridge/gemini/stream",
            json={"channel": "stock", "question": "分析 600519"},
        )
        assert r_stream.status_code == 200
        assert "text/event-stream" in r_stream.headers["content-type"]
        assert '"type": "delta"' in r_stream.text
        assert "流式回复" in r_stream.text

        # 2. Quant assistant function calling
        r_qa = client.post(
            "/api/ai-bridge/quant-assistant",
            json={"question": "未来 14 天有什么催化日历？"},
        )
        assert r_qa.status_code == 200
        assert r_qa.json()["result"]["answer"] == "工具检索完毕"
        assert r_qa.json()["result"]["tool_calls"][0]["name"] == "get_upcoming_calendar"

        # 3. Audio transcription + save_to_kb
        r_audio = client.post(
            "/api/market-pulse/audio-transcribe",
            json={
                "audio_base64": "data:audio/mpeg;base64," + base64.b64encode(b"ID3fakeaudio").decode("ascii"),
                "mime_type": "audio/mpeg",
                "filename": "call.mp3",
                "mode": "smart",
                "save_to_kb": True,
                "title": "某公司Q3业绩会",
            },
        )
        assert r_audio.status_code == 200
        body_audio = r_audio.json()
        assert "订单饱满" in body_audio["result"]["transcript"]
        assert body_audio["saved_doc"]["doc_id"] == "kb_audio_1"

        # 4. Briefing cover generation
        r_cover = client.post(
            "/api/market-pulse/briefing-cover",
            json={"title": "2026-12-13 复盘封面", "highlights": ["成交额放大"]},
        )
        assert r_cover.status_code == 200
        assert r_cover.json()["cover"]["data_url"] == "data:image/png;base64,AAAA"
    finally:
        client.close()
        get_settings.cache_clear()
