# -*- coding: utf-8 -*-
from __future__ import annotations

import base64
from types import SimpleNamespace

import pytest

from server.common.config import get_gemini_config, get_settings
from server.common.gemini_api import (
    DEFAULT_DECISION_MODEL,
    DEFAULT_TEXT_MODEL,
    DEFAULT_TTS_MODEL,
    GeminiAPIError,
    GeminiNotConfiguredError,
    evaluate_decisions,
    generate_text,
    get_gemini_usage_summary,
    record_gemini_usage,
    score_announcement_signal,
    synthesize_slide_audio_with_fallback,
    synthesize_speech_wav,
)


class _FakeInteractions:
    def __init__(self, response=None, error: Exception | None = None):
        self.calls: list[dict] = []
        self._response = response
        self._error = error

    def create(self, **kwargs):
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
