# -*- coding: utf-8 -*-
"""Optional Gemini API integration (Interactions API, Gemini 3.8 TTS, Decisions API).

All `google-genai` imports are lazy so ProBigA starts normally when the optional
SDK is not installed or `GEMINI_API_KEY` is not configured.
"""
from __future__ import annotations

import asyncio
import base64
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Lock
from typing import Any, Mapping

from server.common.config import get_gemini_config

DEFAULT_TEXT_MODEL = "gemini-4-hydrogen"
DEFAULT_TTS_MODEL = "gemini-3.8-flash-tts"
DEFAULT_TTS_VOICE = "Kore"
DEFAULT_DECISION_MODEL = "gemini-decision-1"

_VALID_DECISION_TYPES = {"noul", "choice", "score"}
_CST = timezone(timedelta(hours=8))
_USAGE_LOCK = Lock()
_USAGE_RETENTION_SECONDS = 7 * 86400
_DEFAULT_USAGE_PATH = Path(__file__).resolve().parents[2] / "data" / "gemini_usage.json"
_MODEL_LABELS = {
    DEFAULT_TEXT_MODEL: "Gemini 4 Hydrogen",
    "gemini-4-neon": "Gemini 4 Neon",
    "gemini-4-carbon": "Gemini 4 Carbon",
    DEFAULT_TTS_MODEL: "Gemini 3.8 Flash TTS",
    "gemini-3.8-flash-lite-tts": "Gemini 3.8 Flash-Lite TTS",
    DEFAULT_DECISION_MODEL: "Gemini Decision 1",
}


class GeminiNotConfiguredError(RuntimeError):
    """Raised when GEMINI_API_KEY is unset or `google-genai` is not installed."""


class GeminiAPIError(RuntimeError):
    """Raised when a Gemini API call fails or returns an invalid/blocked response."""


def is_gemini_configured() -> bool:
    """Return True when GEMINI_API_KEY is configured."""
    return bool(get_gemini_config()["enabled"])


def _usage_file_path() -> Path:
    configured = get_gemini_config().get("usage_file")
    return Path(str(configured)) if configured else _DEFAULT_USAGE_PATH


def _extract_usage_tokens(response: Any) -> tuple[int, int, int]:
    usage = getattr(response, "usage", None)
    if usage is None:
        return 0, 0, 0
    if isinstance(usage, Mapping):
        get = usage.get
    else:
        get = lambda k, d=0: getattr(usage, k, d)
    inp = int(get("total_input_tokens", None) or get("input_tokens", None) or get("prompt_token_count", 0) or 0)
    out = int(get("total_output_tokens", None) or get("output_tokens", None) or get("candidates_token_count", 0) or 0)
    total = int(get("total_tokens", None) or get("total_token_count", 0) or (inp + out))
    return max(0, inp), max(0, out), max(0, total)


def _is_rate_limit_error(exc: Exception) -> bool:
    status = getattr(exc, "status_code", None) or getattr(exc, "code", None)
    if status == 429:
        return True
    msg = str(exc).lower()
    return "429" in msg or "resource_exhausted" in msg or "rate limit" in msg or "quota" in msg


def _read_usage_events(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        events = raw.get("events", []) if isinstance(raw, dict) else []
        return [e for e in events if isinstance(e, dict) and isinstance(e.get("ts"), (int, float))]
    except Exception:
        return []


def record_gemini_usage(
    *,
    model: str,
    feature: str,
    ok: bool,
    rate_limited: bool = False,
    input_tokens: int = 0,
    output_tokens: int = 0,
    total_tokens: int = 0,
    now_ts: float | None = None,
) -> None:
    """Persist one Gemini API call to the local rolling usage ledger (best-effort)."""
    ts = float(now_ts if now_ts is not None else datetime.now(timezone.utc).timestamp())
    cutoff = ts - _USAGE_RETENTION_SECONDS
    event = {
        "ts": round(ts, 3),
        "model": str(model),
        "feature": str(feature),
        "ok": bool(ok),
        "rate_limited": bool(rate_limited),
        "input_tokens": max(0, int(input_tokens)),
        "output_tokens": max(0, int(output_tokens)),
        "total_tokens": max(0, int(total_tokens or (input_tokens + output_tokens))),
    }
    path = _usage_file_path()
    try:
        with _USAGE_LOCK:
            events = [e for e in _read_usage_events(path) if float(e["ts"]) >= cutoff]
            events.append(event)
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
            tmp.write_text(json.dumps({"events": events}, ensure_ascii=False), encoding="utf-8")
            tmp.replace(path)
    except Exception:
        # Never break an API call if the local usage file cannot be written.
        pass


def _format_countdown(seconds: int) -> str:
    secs = max(0, int(seconds))
    days, rem = divmod(secs, 86400)
    hours, rem = divmod(rem, 3600)
    minutes = max(1, rem // 60) if secs > 0 else 0
    if days > 0:
        return f"{days} 天 {hours} 小时后重置"
    if hours > 0:
        return f"{hours} 小时 {minutes} 分钟后重置"
    return f"{minutes} 分钟后重置" if minutes > 0 else "即将重置"


def get_gemini_usage_summary(*, now: datetime | None = None) -> dict[str, Any]:
    """Summarize tracked Gemini API usage, remaining budget %, and reset countdowns."""
    cfg = get_gemini_config()
    now_utc = (now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc))
    now_ts = now_utc.timestamp()
    now_cst = now_utc.astimezone(_CST)
    day_start_cst = now_cst.replace(hour=0, minute=0, second=0, microsecond=0)
    next_day_cst = day_start_cst + timedelta(days=1)
    day_start_ts = day_start_cst.timestamp()
    daily_reset_sec = max(0, int(next_day_cst.timestamp() - now_ts))

    window_5h_start_ts = now_ts - 5 * 3600

    with _USAGE_LOCK:
        events = _read_usage_events(_usage_file_path())

    today_events = [e for e in events if float(e["ts"]) >= day_start_ts]
    win5h_events = [e for e in events if float(e["ts"]) >= window_5h_start_ts]

    daily_req_limit = int(cfg["daily_request_limit"])
    win5h_req_limit = int(cfg["window_5h_request_limit"])
    daily_tok_limit = int(cfg["daily_token_limit"])

    today_req = len(today_events)
    today_tok = sum(int(e.get("total_tokens") or 0) for e in today_events)
    win5h_req = len(win5h_events)

    if win5h_events:
        oldest_5h = min(float(e["ts"]) for e in win5h_events)
        win5h_reset_sec = max(0, int((oldest_5h + 5 * 3600) - now_ts))
    else:
        win5h_reset_sec = 5 * 3600

    def _rem_pct(used: int, limit: int) -> int:
        if limit <= 0:
            return 0
        return max(0, min(100, round((1.0 - used / limit) * 100)))

    tracked_models: list[str] = [
        str(cfg["model"]),
        str(cfg["tts_model"]),
        str(cfg["decision_model"]),
    ]
    for e in today_events:
        m = str(e.get("model") or "")
        if m and m not in tracked_models:
            tracked_models.append(m)

    model_rows: list[dict[str, Any]] = []
    for model_id in tracked_models:
        m_events = [e for e in today_events if str(e.get("model") or "") == model_id]
        rl_events = [e for e in m_events if e.get("rate_limited")]
        last_rl = (
            datetime.fromtimestamp(max(float(e["ts"]) for e in rl_events), tz=_CST).strftime("%H:%M:%S")
            if rl_events
            else None
        )
        model_rows.append(
            {
                "model": model_id,
                "label": _MODEL_LABELS.get(model_id, model_id),
                "today_requests": len(m_events),
                "today_tokens": sum(int(e.get("total_tokens") or 0) for e in m_events),
                "rate_limited_count": len(rl_events),
                "last_rate_limited_at": last_rl,
            }
        )

    return {
        "enabled": bool(cfg["enabled"]),
        "default_model": str(cfg["model"]),
        "daily": {
            "used_requests": today_req,
            "limit_requests": daily_req_limit,
            "remaining_pct": _rem_pct(today_req, daily_req_limit),
            "used_tokens": today_tok,
            "limit_tokens": daily_tok_limit,
            "token_remaining_pct": _rem_pct(today_tok, daily_tok_limit),
            "reset_in_seconds": daily_reset_sec,
            "reset_label": _format_countdown(daily_reset_sec),
        },
        "window_5h": {
            "used_requests": win5h_req,
            "limit_requests": win5h_req_limit,
            "remaining_pct": _rem_pct(win5h_req, win5h_req_limit),
            "reset_in_seconds": win5h_reset_sec,
            "reset_label": _format_countdown(win5h_reset_sec),
        },
        "models": model_rows,
        "note": "基于本系统实测调用与本地配额预算统计（Google API 不提供官方余额查询，可在 .env 调整限额）",
    }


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
        record_gemini_usage(
            model=resolved_model,
            feature="text",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini text generation failed: {exc}") from exc

    inp_tok, out_tok, tot_tok = _extract_usage_tokens(interaction)
    output_text = getattr(interaction, "output_text", None)
    if not isinstance(output_text, str) or not output_text.strip():
        record_gemini_usage(
            model=resolved_model,
            feature="text",
            ok=False,
            input_tokens=inp_tok,
            output_tokens=out_tok,
            total_tokens=tot_tok,
        )
        raise GeminiAPIError("Gemini returned an empty text response")

    record_gemini_usage(
        model=resolved_model,
        feature="text",
        ok=True,
        input_tokens=inp_tok,
        output_tokens=out_tok,
        total_tokens=tot_tok,
    )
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
        record_gemini_usage(
            model=resolved_model,
            feature="tts",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini TTS synthesis failed: {exc}") from exc

    inp_tok, out_tok, tot_tok = _extract_usage_tokens(interaction)
    output_audio = getattr(interaction, "output_audio", None)
    raw_b64 = getattr(output_audio, "data", None) if output_audio is not None else None
    if not raw_b64:
        record_gemini_usage(
            model=resolved_model,
            feature="tts",
            ok=False,
            input_tokens=inp_tok,
            output_tokens=out_tok,
            total_tokens=tot_tok,
        )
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
    record_gemini_usage(
        model=resolved_model,
        feature="tts",
        ok=True,
        input_tokens=inp_tok,
        output_tokens=out_tok,
        total_tokens=tot_tok,
    )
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
        record_gemini_usage(
            model=resolved_model,
            feature="decisions",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini Decisions API call failed: {exc}") from exc

    inp_tok, out_tok, tot_tok = _extract_usage_tokens(result)
    feedback = getattr(result, "prompt_feedback", None)
    block_reason = getattr(feedback, "block_reason", None) if feedback is not None else None
    if block_reason:
        record_gemini_usage(
            model=resolved_model,
            feature="decisions",
            ok=False,
            input_tokens=inp_tok,
            output_tokens=out_tok,
            total_tokens=tot_tok,
        )
        raise GeminiAPIError(f"Gemini Decisions input was blocked: {block_reason}")

    record_gemini_usage(
        model=resolved_model,
        feature="decisions",
        ok=True,
        input_tokens=inp_tok,
        output_tokens=out_tok,
        total_tokens=tot_tok,
    )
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
