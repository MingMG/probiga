# -*- coding: utf-8 -*-
"""Optional Gemini API integration (Interactions API, Gemini 3.8 TTS, Decisions API).

All `google-genai` imports are lazy so ProBigA starts normally when the optional
SDK is not installed or `GEMINI_API_KEY` is not configured.
"""
from __future__ import annotations

import asyncio
import base64
import os
from pathlib import Path
import subprocess
import sys
from typing import Any, Mapping

from server.common.config import get_gemini_config

DEFAULT_TEXT_MODEL = "gemini-4-hydrogen"
DEFAULT_TTS_MODEL = "gemini-3.8-flash-tts"
DEFAULT_TTS_VOICE = "Kore"
DEFAULT_DECISION_MODEL = "gemini-decision-1"

_VALID_DECISION_TYPES = {"noul", "choice", "score"}


class GeminiNotConfiguredError(RuntimeError):
    """Raised when GEMINI_API_KEY is unset or `google-genai` is not installed."""


class GeminiAPIError(RuntimeError):
    """Raised when a Gemini API call fails or returns an invalid/blocked response."""


def is_gemini_configured() -> bool:
    """Return True when GEMINI_API_KEY is configured."""
    return bool(get_gemini_config()["enabled"])


def _build_client(
    *,
    api_key: str | None = None,
    api_version: str | None = None,
    timeout_seconds: int | None = None,
) -> Any:
    cfg = get_gemini_config()
    resolved_key = (api_key if api_key is not None else cfg["api_key"]) or ""
    if not str(resolved_key).strip():
        raise GeminiNotConfiguredError("GEMINI_API_KEY is not configured")

    try:
        from google import genai
    except ImportError as exc:
        raise GeminiNotConfiguredError(
            'Optional dependency `google-genai>=3.8.0` is not installed. Run: pip install -U "google-genai>=3.8.0"'
        ) from exc

    timeout_sec = int(timeout_seconds or cfg["timeout_seconds"] or 60)
    http_options: dict[str, Any] = {"timeout": max(5, timeout_sec) * 1000}
    if api_version:
        http_options["api_version"] = api_version
    return genai.Client(api_key=str(resolved_key).strip(), http_options=http_options)


def generate_text(
    prompt: str,
    *,
    system_instruction: str | None = None,
    model: str | None = None,
    previous_interaction_id: str | None = None,
    store: bool = True,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Generate a text response using the Gemini Interactions API (`v1`)."""
    text_in = str(prompt or "").strip()
    if not text_in:
        raise ValueError("prompt cannot be blank")

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg["model"] or DEFAULT_TEXT_MODEL)
    sdk_client = client or _build_client(timeout_seconds=timeout_seconds)

    kwargs: dict[str, Any] = {
        "model": resolved_model,
        "input": text_in,
        "store": bool(store),
    }
    if system_instruction and system_instruction.strip():
        kwargs["system_instruction"] = system_instruction.strip()
    if previous_interaction_id and store:
        kwargs["previous_interaction_id"] = previous_interaction_id

    try:
        interaction = sdk_client.interactions.create(**kwargs)
    except Exception as exc:
        raise GeminiAPIError(f"Gemini text generation failed: {exc}") from exc

    output_text = getattr(interaction, "output_text", None)
    if not isinstance(output_text, str) or not output_text.strip():
        raise GeminiAPIError("Gemini returned an empty text response")

    return {
        "text": output_text.strip(),
        "interaction_id": getattr(interaction, "id", None),
        "model": resolved_model,
    }


def synthesize_speech_wav(
    text_val: str,
    output_path: str | Path,
    *,
    voice: str | None = None,
    style: str | None = None,
    model: str | None = None,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> Path:
    """Synthesize a WAV file via Gemini 3.8 TTS (`v1beta` Interactions API)."""
    transcript = str(text_val or "").strip()
    if not transcript:
        raise ValueError("TTS transcript cannot be blank")

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg["tts_model"] or DEFAULT_TTS_MODEL)
    resolved_voice = (voice or "").strip() or str(cfg["tts_voice"] or DEFAULT_TTS_VOICE)
    sdk_client = client or _build_client(api_version="v1beta", timeout_seconds=timeout_seconds)

    content_part: dict[str, Any] = {"type": "text", "text": transcript}
    if style and style.strip():
        content_part["annotations"] = [{"type": "speech_metadata", "style": style.strip()}]

    try:
        interaction = sdk_client.interactions.create(
            model=resolved_model,
            input=[{"type": "user_input", "content": [content_part]}],
            response_format={"type": "audio"},
            generation_config={"speech_config": [{"voice": resolved_voice}]},
        )
    except Exception as exc:
        raise GeminiAPIError(f"Gemini TTS synthesis failed: {exc}") from exc

    output_audio = getattr(interaction, "output_audio", None)
    raw_b64 = getattr(output_audio, "data", None) if output_audio is not None else None
    if not raw_b64:
        raise GeminiAPIError("Gemini TTS returned no audio data")

    try:
        audio_bytes = base64.b64decode(raw_b64) if isinstance(raw_b64, str) else bytes(raw_b64)
    except Exception as exc:
        raise GeminiAPIError(f"Gemini TTS returned invalid audio payload: {exc}") from exc
    if len(audio_bytes) < 44:
        raise GeminiAPIError("Gemini TTS audio payload is unexpectedly small")

    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(f".{target.name}.tmp-{os.getpid()}")
    tmp_path.write_bytes(audio_bytes)
    tmp_path.replace(target)
    return target


def synthesize_slide_audio_with_fallback(
    text_val: str,
    out_base: Path,
    *,
    prefer_gemini: bool = False,
    gemini_voice: str | None = None,
    gemini_style: str | None = None,
    gemini_model: str | None = None,
    edge_voice: str = "zh-CN-YunxiNeural",
    rate: str = "+18%",
    client: Any | None = None,
) -> Path:
    """Synthesize narration with optional Gemini 3.8 TTS, falling back to edge-tts and SAPI5."""
    if prefer_gemini and (client is not None or is_gemini_configured()):
        try:
            return synthesize_speech_wav(
                text_val,
                out_base.with_suffix(".wav"),
                voice=gemini_voice,
                style=gemini_style,
                model=gemini_model,
                client=client,
            )
        except (GeminiNotConfiguredError, GeminiAPIError):
            pass

    mp3_path = out_base.with_suffix(".mp3")
    try:
        import edge_tts

        async def _run() -> None:
            comm = edge_tts.Communicate(text_val, voice=edge_voice, rate=rate)
            await comm.save(str(mp3_path))

        asyncio.run(_run())
        if mp3_path.is_file() and mp3_path.stat().st_size > 1000:
            return mp3_path
    except Exception:
        pass

    if sys.platform == "win32":
        wav_path = out_base.with_suffix(".wav")
        escaped = text_val.replace("'", "''")
        ps_script = (
            "Add-Type -AssemblyName System.Speech; "
            "$s = New-Object System.Speech.Synthesis.SpeechSynthesizer; "
            "$s.Rate = 1; "
            f"$s.SetOutputToWaveFile('{str(wav_path).replace(chr(39), chr(39)*2)}'); "
            f"$s.Speak('{escaped}'); "
            "$s.Dispose()"
        )
        subprocess.run(["powershell", "-NoProfile", "-Command", ps_script], check=True)
        if wav_path.is_file() and wav_path.stat().st_size > 1000:
            return wav_path
    raise RuntimeError("TTS_FAILED: Gemini TTS, edge-tts, and Windows SpeechSynthesizer all failed")


def _normalize_decision_answer(raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        ans_type = raw.get("type")
        get = raw.get
    else:
        ans_type = getattr(raw, "type", None)
        get = lambda k, d=None: getattr(raw, k, d)

    confidence = float(get("confidence", 0.0) or 0.0)
    if ans_type == "noul" or get("noul", None) is not None:
        return {
            "type": "noul",
            "noul": float(get("noul", 0.0) or 0.0),
            "confidence": confidence,
        }
    if ans_type == "choice" or get("choice", None) is not None:
        probs = get("probabilities", None) or {}
        return {
            "type": "choice",
            "choice": str(get("choice", "")),
            "confidence": confidence,
            "probabilities": {str(k): float(v) for k, v in dict(probs).items()},
        }
    probs = get("probabilities", None)
    normalized_probs: Any = (
        {str(k): float(v) for k, v in probs.items()}
        if isinstance(probs, Mapping)
        else ([float(v) for v in probs] if isinstance(probs, (list, tuple)) else probs)
    )
    return {
        "type": str(ans_type or "score"),
        "score": get("score", None),
        "confidence": confidence,
        "probabilities": normalized_probs,
    }


def evaluate_decisions(
    input_text: str,
    questions: Mapping[str, Mapping[str, Any]],
    *,
    model: str | None = None,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Evaluate calibrated yes/no (`noul`), `choice`, or `score` questions via `gemini-decision-1` (`v1beta`)."""
    shared_input = str(input_text or "").strip()
    if not shared_input:
        raise ValueError("input_text cannot be blank")
    if not questions:
        raise ValueError("questions must contain at least one entry")

    validated_questions: dict[str, dict[str, Any]] = {}
    for qid, spec in questions.items():
        if not isinstance(qid, str) or not qid.strip():
            raise ValueError("question id must be a non-empty string")
        qtype = str(spec.get("type") or "")
        if qtype not in _VALID_DECISION_TYPES:
            raise ValueError(f"unsupported decision question type: {qtype!r}")
        if not str(spec.get("instructions") or "").strip():
            raise ValueError(f"question {qid!r} requires non-empty instructions")
        validated_questions[qid.strip()] = dict(spec)

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg["decision_model"] or DEFAULT_DECISION_MODEL)
    sdk_client = client or _build_client(api_version="v1beta", timeout_seconds=timeout_seconds)

    try:
        result = sdk_client.decisions.create(
            model=resolved_model,
            input=shared_input,
            questions=validated_questions,
        )
    except Exception as exc:
        raise GeminiAPIError(f"Gemini Decisions API call failed: {exc}") from exc

    feedback = getattr(result, "prompt_feedback", None)
    block_reason = getattr(feedback, "block_reason", None) if feedback is not None else None
    if block_reason:
        raise GeminiAPIError(f"Gemini Decisions input was blocked: {block_reason}")

    raw_answers = getattr(result, "answers", None) or {}
    answers = {str(k): _normalize_decision_answer(v) for k, v in dict(raw_answers).items()}
    return {
        "model": resolved_model,
        "answers": answers,
    }


def score_announcement_signal(
    evidence_text: str,
    *,
    stock_label: str | None = None,
    model: str | None = None,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Score an A-share announcement/news snippet with calibrated materiality, direction, and impact level."""
    body = str(evidence_text or "").strip()
    if not body:
        raise ValueError("evidence_text cannot be blank")

    prefix = f"标的：{stock_label.strip()}\n" if stock_label and stock_label.strip() else ""
    questions = {
        "is_material": {
            "type": "noul",
            "instructions": (
                "Does this A-share announcement or news item contain material new information "
                "that could affect company fundamentals, earnings, cash flow, or valuation?"
            ),
        },
        "sentiment": {
            "type": "choice",
            "instructions": "Classify the directional fundamental/valuation impact on the target stock.",
            "criteria": {
                "positive": "Clear positive catalyst (earnings beat, major contract, buyback, upgrade).",
                "neutral": "Routine disclosure, procedural notice, or balanced/unclear impact.",
                "negative": "Material risk (earnings miss, regulatory penalty, dilution, major loss).",
            },
        },
        "impact_level": {
            "type": "score",
            "instructions": "Rate the expected fundamental/market impact magnitude from routine noise to major catalyst/risk.",
            "criteria": [
                "0 - Pure routine/procedural filing with negligible price impact",
                "1 - Minor incremental update",
                "2 - Moderate company-level development",
                "3 - Significant earnings, order, or policy catalyst/risk",
                "4 - Major structural or transformative event",
            ],
        },
    }
    return evaluate_decisions(
        f"{prefix}{body}",
        questions,
        model=model,
        timeout_seconds=timeout_seconds,
        client=client,
    )
