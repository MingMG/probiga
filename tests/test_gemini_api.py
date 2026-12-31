# -*- coding: utf-8 -*-
from __future__ import annotations

import base64
import json
from types import SimpleNamespace

import pytest

from server.common.config import get_gemini_config, get_settings
from server.common.gemini_api import (
    DEFAULT_DECISION_MODEL,
    DEFAULT_DEEP_RESEARCH_AGENT,
    DEFAULT_EMBEDDING_MODEL,
    DEFAULT_IMAGE_MODEL,
    DEFAULT_LIVE_MODEL,
    DEFAULT_TEXT_MODEL,
    DEFAULT_TRANSCRIBE_MODEL,
    DEFAULT_TTS_MODEL,
    GeminiAPIError,
    GeminiNotConfiguredError,
    analyze_multimodal_media,
    batch_score_signals,
    create_live_ephemeral_token,
    embed_texts,
    evaluate_decisions,
    generate_briefing_podcast_script,
    generate_infographic,
    generate_text,
    get_deep_research_status,
    get_gemini_usage_summary,
    list_deep_research_jobs,
    record_gemini_usage,
    score_announcement_signal,
    start_deep_research,
    stream_text_with_tools,
    synthesize_dialogue_wav,
    synthesize_slide_audio_with_fallback,
    synthesize_speech_wav,
    transcribe_audio,
    verify_rumor_or_catalyst,
)


class _FakeInteractions:
    def __init__(self, response=None, error: Exception | None = None, get_response=None):
        self.calls: list[dict] = []
        self.get_calls: list[str] = []
        self._response = response
        self._get_response = get_response
        self._error = error

    def create(self, **kwargs):
        self.calls.append(kwargs)
        if self._error is not None:
            raise self._error
        return self._response

    def get(self, interaction_id: str):
        self.get_calls.append(interaction_id)
        if self._error is not None:
            raise self._error
        return self._get_response if self._get_response is not None else self._response


class _FakeModels:
    def __init__(self, response=None, error: Exception | None = None):
        self.calls: list[dict] = []
        self._response = response
        self._error = error

    def embed_content(self, **kwargs):
        self.calls.append(kwargs)
        if self._error is not None:
            raise self._error
        return self._response


class _FakeDecisions:
    def __init__(self, response=None, error: Exception | None = None):
        self.calls: list[dict] = []
        self._response = response
        self._error = error

    def create(self, **kwargs):
        self.calls.append(kwargs)
        if self._error is not None:
            raise self._error
        return self._response


def test_config_disabled_when_api_key_missing(monkeypatch):
    monkeypatch.setenv("GEMINI_API_KEY", "")
    get_settings.cache_clear()
    try:
        cfg = get_gemini_config()
        assert cfg["enabled"] is False
        assert cfg["model"] == DEFAULT_TEXT_MODEL
        assert cfg["tts_model"] == DEFAULT_TTS_MODEL
        assert cfg["decision_model"] == DEFAULT_DECISION_MODEL
        with pytest.raises(GeminiNotConfiguredError):
            generate_text("hello")
    finally:
        get_settings.cache_clear()


def test_generate_text_uses_interactions_api_and_returns_metadata(monkeypatch):
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    get_settings.cache_clear()
    interactions = _FakeInteractions(SimpleNamespace(id="int_123", output_text="  结论：基本面稳健。  "))
    client = SimpleNamespace(interactions=interactions)
    try:
        res = generate_text(
            "分析 600519",
            system_instruction="仅基于事实回答",
            previous_interaction_id="int_prev",
            client=client,
        )
        assert res == {
            "text": "结论：基本面稳健。",
            "interaction_id": "int_123",
            "source": "gemini_api",
            "model": DEFAULT_TEXT_MODEL,
        }
        assert interactions.calls == [
            {
                "model": DEFAULT_TEXT_MODEL,
                "input": "分析 600519",
                "store": True,
                "system_instruction": "仅基于事实回答",
                "previous_interaction_id": "int_prev",
            }
        ]
    finally:
        get_settings.cache_clear()


def test_synthesize_speech_wav_writes_decoded_audio_with_style(tmp_path):
    wav_payload = b"RIFF" + b"\x00" * 64
    interactions = _FakeInteractions(
        SimpleNamespace(output_audio=SimpleNamespace(data=base64.b64encode(wav_payload).decode("ascii")))
    )
    client = SimpleNamespace(interactions=interactions)

    out_path = synthesize_speech_wav(
        "今日两市放量回升。",
        tmp_path / "slide_1.wav",
        voice="Kore",
        style="calm financial anchor",
        client=client,
    )
    assert out_path.is_file()
    assert out_path.read_bytes() == wav_payload
    call = interactions.calls[0]
    assert call["model"] == DEFAULT_TTS_MODEL
    assert call["response_format"] == {"type": "audio"}
    assert call["generation_config"] == {"speech_config": [{"voice": "Kore"}]}
    assert call["input"][0]["content"][0]["annotations"] == [
        {"type": "speech_metadata", "style": "calm financial anchor"}
    ]


def test_synthesize_slide_audio_prefers_gemini_when_enabled_and_falls_back_on_error(tmp_path, monkeypatch):
    wav_payload = b"RIFF" + b"\x01" * 1200
    good_client = SimpleNamespace(
        interactions=_FakeInteractions(
            SimpleNamespace(output_audio=SimpleNamespace(data=base64.b64encode(wav_payload).decode("ascii")))
        )
    )
    out = synthesize_slide_audio_with_fallback(
        "测试旁白",
        tmp_path / "s1",
        prefer_gemini=True,
        client=good_client,
    )
    assert out == tmp_path / "s1.wav"
    assert out.read_bytes() == wav_payload

    # When Gemini fails, fall back cleanly to edge_tts
    bad_client = SimpleNamespace(interactions=_FakeInteractions(error=RuntimeError("quota exceeded")))
    fake_mp3 = b"ID3" + b"\x02" * 1500

    class _FakeCommunicate:
        def __init__(self, text_val, voice, rate):
            self.text_val = text_val

        async def save(self, path: str) -> None:
            with open(path, "wb") as fh:
                fh.write(fake_mp3)

    monkeypatch.setitem(__import__("sys").modules, "edge_tts", SimpleNamespace(Communicate=_FakeCommunicate))
    fallback_out = synthesize_slide_audio_with_fallback(
        "测试降级",
        tmp_path / "s2",
        prefer_gemini=True,
        client=bad_client,
    )
    assert fallback_out == tmp_path / "s2.mp3"
    assert fallback_out.read_bytes() == fake_mp3


def test_score_announcement_signal_normalizes_all_decision_types():
    fake_resp = SimpleNamespace(
        prompt_feedback=None,
        answers={
            "is_material": SimpleNamespace(type="noul", noul=0.91, confidence=0.91),
            "sentiment": SimpleNamespace(
                type="choice",
                choice="positive",
                confidence=0.84,
                probabilities={"positive": 0.84, "neutral": 0.12, "negative": 0.04},
            ),
            "impact_level": SimpleNamespace(
                type="score",
                score=3,
                confidence=0.72,
                probabilities=[0.01, 0.05, 0.15, 0.72, 0.07],
            ),
        },
    )
    decisions = _FakeDecisions(fake_resp)
    client = SimpleNamespace(decisions=decisions)

    result = score_announcement_signal(
        "公司签署 20 亿元重大算力订单，占去年营收 45%。",
        stock_label="300xxx",
        client=client,
    )
    assert result["model"] == DEFAULT_DECISION_MODEL
    assert result["answers"]["is_material"] == {"type": "noul", "noul": 0.91, "confidence": 0.91}
    assert result["answers"]["sentiment"]["choice"] == "positive"
    assert result["answers"]["impact_level"]["score"] == 3
    assert decisions.calls[0]["model"] == DEFAULT_DECISION_MODEL
    assert "300xxx" in decisions.calls[0]["input"]


def test_evaluate_decisions_raises_on_blocked_input():
    blocked_resp = SimpleNamespace(
        prompt_feedback=SimpleNamespace(block_reason="SAFETY"),
        answers={},
    )
    client = SimpleNamespace(decisions=_FakeDecisions(blocked_resp))
    with pytest.raises(GeminiAPIError, match="blocked: SAFETY"):
        evaluate_decisions(
            "blocked sample",
            {"q1": {"type": "noul", "instructions": "Is this valid?"}},
            client=client,
        )


def test_gemini_usage_summary_tracks_daily_5h_tokens_and_rate_limits(monkeypatch, tmp_path):
    from datetime import datetime, timezone

    usage_file = tmp_path / "usage.json"
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    monkeypatch.setenv("GEMINI_USAGE_FILE", str(usage_file))
    monkeypatch.setenv("GEMINI_DAILY_REQUEST_LIMIT", "10")
    monkeypatch.setenv("GEMINI_5H_REQUEST_LIMIT", "4")
    monkeypatch.setenv("GEMINI_DAILY_TOKEN_LIMIT", "10000")
    get_settings.cache_clear()
    try:
        now = datetime(2026, 12, 12, 6, 0, 0, tzinfo=timezone.utc)  # 14:00 CST
        record_gemini_usage(
            model=DEFAULT_TEXT_MODEL,
            feature="text",
            ok=True,
            input_tokens=800,
            output_tokens=200,
            total_tokens=1000,
            now_ts=now.timestamp() - 3600,  # 1h ago (in 5h + today)
        )
        record_gemini_usage(
            model=DEFAULT_DECISION_MODEL,
            feature="decisions",
            ok=False,
            rate_limited=True,
            input_tokens=500,
            total_tokens=500,
            now_ts=now.timestamp() - 600,  # 10m ago
        )
        summary = get_gemini_usage_summary(now=now)
        assert summary["enabled"] is True
        assert summary["daily"]["used_requests"] == 2
        assert summary["daily"]["remaining_pct"] == 80
        assert summary["daily"]["used_tokens"] == 1500
        assert summary["daily"]["token_remaining_pct"] == 85
        assert summary["window_5h"]["used_requests"] == 2
        assert summary["window_5h"]["remaining_pct"] == 50
        assert "小时" in summary["daily"]["reset_label"]
        by_model = {m["model"]: m for m in summary["models"]}
        assert by_model[DEFAULT_TEXT_MODEL]["today_requests"] == 1
        assert by_model[DEFAULT_TEXT_MODEL]["today_tokens"] == 1000
        assert by_model[DEFAULT_DECISION_MODEL]["rate_limited_count"] == 1
    finally:
        get_settings.cache_clear()


def test_verify_rumor_or_catalyst_uses_google_search_and_extracts_citations():
    payload = {
        "verdict": "已证实",
        "official_check": "已核对",
        "confidence": 0.88,
        "summary": "公司已在交易所正式公告披露 1.6T 光模块量产进展。",
        "key_facts": ["2026-12-10 交易所互动易确认 Q4 批量出货"],
        "invalidation_risk": "若北美云厂商资本开支下修则逻辑弱化",
        "related_tickers": ["300308 中际旭创"],
    }
    fake_resp = SimpleNamespace(
        output_text=json.dumps(payload, ensure_ascii=False),
        steps=[
            SimpleNamespace(
                type="model_output",
                content=[
                    SimpleNamespace(
                        type="text",
                        annotations=[
                            SimpleNamespace(type="url_citation", title="深交所互动易", url="https://irm.cninfo.com.cn/demo"),
                            SimpleNamespace(type="url_citation", title="重复链接", url="https://irm.cninfo.com.cn/demo"),
                        ],
                    )
                ],
            )
        ],
    )
    interactions = _FakeInteractions(fake_resp)
    client = SimpleNamespace(interactions=interactions)

    res = verify_rumor_or_catalyst("网传中际旭创 1.6T 光模块已批量出货", stock_label="300308", client=client)
    assert res["verdict"] == "已证实"
    assert res["official_check"] == "已核对"
    assert res["confidence"] == 0.88
    assert res["citations"] == [{"title": "深交所互动易", "url": "https://irm.cninfo.com.cn/demo"}]
    assert interactions.calls[0]["tools"] == [{"type": "google_search"}]
    assert interactions.calls[0]["response_format"]["mime_type"] == "application/json"


def test_analyze_multimodal_media_supports_image_and_pdf_and_validates_mime():
    payload = {
        "media_kind": "kline_chart",
        "headline": "日线回踩 20 日均线后放量反包",
        "core_catalysts": ["AI 算力需求景气"],
        "financial_or_price_signals": ["成交额放大至 5 日均量 1.8 倍"],
        "risk_and_invalidation": ["跌破 MA20 支撑位失效"],
        "mentioned_tickers": ["300308"],
        "actionable_summary": "量价共振良好，关注 MA20 防守。",
    }
    interactions = _FakeInteractions(SimpleNamespace(output_text=json.dumps(payload, ensure_ascii=False)))
    client = SimpleNamespace(interactions=interactions)

    img_res = analyze_multimodal_media(b"\x89PNG\r\n\x1a\nfake", "image/png", filename="chart.png", client=client)
    assert img_res["media_kind"] == "kline_chart"
    assert interactions.calls[0]["input"][0]["type"] == "image"
    assert interactions.calls[0]["input"][0]["mime_type"] == "image/png"

    pdf_res = analyze_multimodal_media(b"%PDF-1.4 fake", "application/pdf", filename="report.pdf", client=client)
    assert pdf_res["filename"] == "report.pdf"
    assert interactions.calls[1]["input"][0]["type"] == "document"

    with pytest.raises(ValueError, match="Unsupported MIME type"):
        analyze_multimodal_media(b"abc", "application/zip", client=client)


def test_embed_texts_formats_asymmetric_prefixes():
    models = _FakeModels(SimpleNamespace(embeddings=[SimpleNamespace(values=[0.1, 0.2, 0.3])]))
    client = SimpleNamespace(models=models)

    doc_vecs = embed_texts(["冰点缩量止跌心法"], task_type="retrieval_document", titles=["周期复盘"], client=client)
    assert doc_vecs == [[0.1, 0.2, 0.3]]
    assert models.calls[0]["model"] == DEFAULT_EMBEDDING_MODEL
    assert models.calls[0]["contents"] == ["title: 周期复盘 | text: 冰点缩量止跌心法"]

    q_vecs = embed_texts(["情绪退潮怎么应对"], task_type="retrieval_query", client=client)
    assert q_vecs == [[0.1, 0.2, 0.3]]
    assert models.calls[1]["contents"] == ["task: search result | query: 情绪退潮怎么应对"]


def test_deep_research_start_and_poll_round_trip(tmp_path):
    store = tmp_path / "dr_jobs.json"
    start_resp = SimpleNamespace(id="int_dr_001", status="in_progress")
    done_resp = SimpleNamespace(
        id="int_dr_001",
        status="completed",
        agent=DEFAULT_DEEP_RESEARCH_AGENT,
        output_text="## 灵巧手产业链深度研报\n核心环节为微型丝杠与空心杯电机。",
        steps=[
            SimpleNamespace(
                type="model_output",
                content=[
                    SimpleNamespace(
                        type="text",
                        annotations=[SimpleNamespace(type="url_citation", title="券商研报", url="https://example.com/r1")],
                    )
                ],
            )
        ],
    )
    interactions = _FakeInteractions(response=start_resp, get_response=done_resp)
    client = SimpleNamespace(interactions=interactions)

    started = start_deep_research("人形机器人灵巧手产业链", client=client, store_path=store)
    assert started["interaction_id"] == "int_dr_001"
    assert started["status"] == "in_progress"
    assert interactions.calls[0]["agent"] == DEFAULT_DEEP_RESEARCH_AGENT
    assert interactions.calls[0]["background"] is True

    polled = get_deep_research_status("int_dr_001", client=client, store_path=store)
    assert polled["status"] == "completed"
    assert "空心杯电机" in polled["report"]
    assert polled["citations"] == [{"title": "券商研报", "url": "https://example.com/r1"}]

    listed = list_deep_research_jobs(store_path=store)
    assert len(listed) == 1 and listed[0]["status"] == "completed"


def test_stream_text_with_tools_handles_function_call_and_streaming():
    turn1 = [
        SimpleNamespace(
            event_type="interaction.completed",
            interaction=SimpleNamespace(
                id="int_t1",
                steps=[
                    SimpleNamespace(
                        type="function_call",
                        id="fc_1",
                        name="get_upcoming_calendar",
                        arguments={"horizon_days": 7},
                    )
                ],
            ),
        )
    ]
    turn2 = [
        SimpleNamespace(event_type="step.delta", delta=SimpleNamespace(type="text", text="未来 7 天有 ")),
        SimpleNamespace(event_type="step.delta", delta=SimpleNamespace(type="text", text="FOMC 议息。")),
        SimpleNamespace(
            event_type="interaction.completed",
            interaction=SimpleNamespace(id="int_t2", steps=[]),
        ),
    ]
    turns_iter = iter([turn1, turn2])
    calls: list[dict] = []

    class _StreamInteractions:
        def create(self, **kwargs):
            calls.append(kwargs)
            return next(turns_iter)

    client = SimpleNamespace(interactions=_StreamInteractions())
    events = list(
        stream_text_with_tools(
            "下周有什么重要催化？",
            tools=[{"type": "function", "name": "get_upcoming_calendar", "parameters": {"type": "object"}}],
            tool_handlers={"get_upcoming_calendar": lambda args: [{"title": "FOMC 议息", "days": args["horizon_days"]}]},
            client=client,
        )
    )
    types_seen = [e["type"] for e in events]
    assert types_seen == ["tool_call", "tool_result", "delta", "delta", "done"]
    assert events[-1]["interaction_id"] == "int_t2"
    assert events[-1]["text"] == "未来 7 天有 FOMC 议息。"
    assert calls[1]["previous_interaction_id"] == "int_t1"
    assert calls[1]["input"][0]["type"] == "function_result"


def test_transcribe_audio_and_validation():
    interactions = _FakeInteractions(SimpleNamespace(output_text="今日缩量回踩 20 日均线，等待放量确认。"))
    client = SimpleNamespace(interactions=interactions)

    res = transcribe_audio(b"ID3fake-mp3-bytes", "audio/mpeg", language_codes=["zh-CN"], client=client)
    assert res["model"] == DEFAULT_TRANSCRIBE_MODEL
    assert "20 日均线" in res["transcript"]
    assert interactions.calls[0]["input"][0]["type"] == "audio"
    assert interactions.calls[0]["generation_config"]["transcription_config"]["language_codes"] == ["zh-CN"]

    with pytest.raises(ValueError, match="Unsupported audio MIME"):
        transcribe_audio(b"abc", "video/mp4", client=client)


def test_briefing_podcast_script_and_multi_speaker_tts(tmp_path):
    script_payload = {
        "turns": [
            {"speaker": "主理人", "style": "热情开场", "text": "早安，今天盘前最值得关注的主线是什么？"},
            {"speaker": "交易员", "style": "沉稳专业", "text": "算力光模块与海外 AI 硬件，关注 20 日线支撑。"},
        ]
    }
    script_client = SimpleNamespace(
        interactions=_FakeInteractions(SimpleNamespace(output_text=json.dumps(script_payload, ensure_ascii=False)))
    )
    turns = generate_briefing_podcast_script("算力光模块景气度上行，关注20日均线防守。", client=script_client)
    assert len(turns) == 2 and turns[1]["speaker"] == "交易员"

    fake_wav = b"RIFF" + b"\x00" * 60
    tts_interactions = _FakeInteractions(
        SimpleNamespace(output_audio=SimpleNamespace(data=base64.b64encode(fake_wav).decode("ascii"), mime_type="audio/wav"))
    )
    tts_client = SimpleNamespace(interactions=tts_interactions)
    out_wav = tmp_path / "podcast.wav"
    audio = synthesize_dialogue_wav(turns, output_path=out_wav, client=tts_client)
    assert out_wav.is_file() and out_wav.read_bytes() == fake_wav
    assert audio["model"] == DEFAULT_TTS_MODEL
    assert tts_interactions.calls[0]["generation_config"]["speech_config"]["speakers"][0]["speaker"] == "主理人"


def test_batch_score_signals_ranks_by_impact_and_materiality():
    fake_resp = SimpleNamespace(
        prompt_feedback=None,
        answers={
            "ITEM_1__is_material": SimpleNamespace(type="noul", noul=0.12, confidence=0.88),
            "ITEM_1__sentiment": SimpleNamespace(type="choice", choice="neutral", confidence=0.82),
            "ITEM_1__impact": SimpleNamespace(type="score", score=0, confidence=0.90),
            "ITEM_2__is_material": SimpleNamespace(type="noul", noul=0.95, confidence=0.95),
            "ITEM_2__sentiment": SimpleNamespace(type="choice", choice="positive", confidence=0.91),
            "ITEM_2__impact": SimpleNamespace(type="score", score=4, confidence=0.85),
        },
    )
    client = SimpleNamespace(decisions=_FakeDecisions(fake_resp))
    res = batch_score_signals(
        [
            {"id": "600519", "label": "贵州茅台", "text": "日常高管变动公告"},
            {"id": "300308", "label": "中际旭创", "text": "签署 20 亿元 1.6T 光模块大单"},
        ],
        client=client,
    )
    assert res["count"] == 2
    assert res["results"][0]["id"] == "300308"
    assert res["results"][0]["impact_level"] == 4
    assert res["results"][0]["sentiment"] == "positive"


def test_create_live_ephemeral_token_returns_constrained_ws_url():
    auth_calls: list[dict] = []

    class _FakeAuthTokens:
        def create(self, **kwargs):
            auth_calls.append(kwargs)
            return SimpleNamespace(name="auth_tokens/ephemeral_demo_123")

    client = SimpleNamespace(auth_tokens=_FakeAuthTokens())
    res = create_live_ephemeral_token(client=client)
    assert res["model"] == DEFAULT_LIVE_MODEL
    assert res["token"] == "auth_tokens/ephemeral_demo_123"
    assert "BidiGenerateContentConstrained?access_token=auth_tokens/ephemeral_demo_123" in res["ws_url"]
    assert auth_calls[0]["config"]["uses"] == 1


def test_generate_infographic_supports_svg_layering_and_png():
    svg_raw = "<svg xmlns='http://www.w3.org/2000/svg'><g><text>光模块</text></g></svg>"
    png_raw = b"\x89PNG\r\n\x1a\nfake-preview"
    fake_resp = SimpleNamespace(
        output_text="产业链图谱已生成",
        steps=[
            SimpleNamespace(
                type="model_output",
                content=[
                    SimpleNamespace(
                        type="image",
                        mime_type="image/svg+xml",
                        data=base64.b64encode(svg_raw.encode("utf-8")).decode("ascii"),
                    ),
                    SimpleNamespace(
                        type="image",
                        mime_type="image/png",
                        data=base64.b64encode(png_raw).decode("ascii"),
                    ),
                ],
            )
        ],
    )
    interactions = _FakeInteractions(fake_resp)
    client = SimpleNamespace(interactions=interactions)
    res = generate_infographic("算力光模块产业链图谱", task="svg_layering", client=client)
    assert res["model"] == DEFAULT_IMAGE_MODEL
    assert "<svg" in res["svg_text"]
    assert res["image_base64"] == base64.b64encode(png_raw).decode("ascii")
    assert interactions.calls[0]["generation_config"]["image_config"] == {"task": "svg_layering"}


def test_explicit_model_skips_implicit_local_selection(monkeypatch):
    from server.common import gemini_api
    from server.engine import ai_copilot
    monkeypatch.setenv("PROBIGA_LOCAL_AGY_FALLBACK", "1")
    monkeypatch.setattr(ai_copilot, "is_local_agy_available", lambda: True)
    monkeypatch.setattr(ai_copilot, "generate_local_llm_text", lambda *a, **k: ("local", "antigravity", "default"))
    sdk = _FakeInteractions(SimpleNamespace(id="test", output_text="reply", model="resolved"))
    monkeypatch.setattr(gemini_api, "_build_client", lambda **k: SimpleNamespace(interactions=sdk))
    monkeypatch.setattr(gemini_api, "record_gemini_usage", lambda **k: None)
    result = generate_text("test", model="chosen")
    assert sdk.calls[0]["model"] == "chosen"
    assert (result["source"], result["model"]) == ("gemini_api", "resolved")
    assert generate_text("test")["source"] == "antigravity_agy"
