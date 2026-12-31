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
from typing import Any, Callable, Iterator, Mapping

from server.common.config import get_gemini_config

DEFAULT_TEXT_MODEL = "gemini-4-hydrogen"
DEFAULT_TTS_MODEL = "gemini-3.8-flash-tts"
DEFAULT_TTS_VOICE = "Kore"
DEFAULT_DECISION_MODEL = "gemini-decision-1"
DEFAULT_EMBEDDING_MODEL = "gemini-embedding-2"
DEFAULT_DEEP_RESEARCH_AGENT = "deep-research-preview-04-2026"
DEFAULT_TRANSCRIBE_MODEL = "gemini-3.5-transcribe"
DEFAULT_LIVE_MODEL = "gemini-4-live"
DEFAULT_IMAGE_MODEL = "gemini-nano-banana-3"

_VALID_DECISION_TYPES = {"noul", "choice", "score"}
_ALLOWED_IMAGE_MIMES = {"image/png", "image/jpeg", "image/webp"}
_ALLOWED_AUDIO_MIMES = {
    "audio/mp3",
    "audio/mpeg",
    "audio/wav",
    "audio/x-wav",
    "audio/webm",
    "audio/ogg",
    "audio/mp4",
    "audio/m4a",
}
_ALLOWED_DOC_MIMES = {
    "application/pdf",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation",
}
_MAX_INLINE_MEDIA_BYTES = 20 * 1024 * 1024
_CST = timezone(timedelta(hours=8))
_USAGE_LOCK = Lock()
_DEEP_RESEARCH_LOCK = Lock()
_USAGE_RETENTION_SECONDS = 7 * 86400
_DEFAULT_USAGE_PATH = Path(__file__).resolve().parents[2] / "data" / "gemini_usage.json"
_DEFAULT_DEEP_RESEARCH_PATH = Path(__file__).resolve().parents[2] / "data" / "gemini_deep_research_jobs.json"
_MODEL_LABELS = {
    DEFAULT_TEXT_MODEL: "Gemini 4 Hydrogen",
    "gemini-4-neon": "Gemini 4 Neon",
    "gemini-4-carbon": "Gemini 4 Carbon",
    DEFAULT_TTS_MODEL: "Gemini 3.8 Flash TTS",
    "gemini-3.8-flash-lite-tts": "Gemini 3.8 Flash-Lite TTS",
    DEFAULT_DECISION_MODEL: "Gemini Decision 1",
    DEFAULT_EMBEDDING_MODEL: "Gemini Embedding 2",
    DEFAULT_DEEP_RESEARCH_AGENT: "Gemini Deep Research",
    "deep-research-max-preview-04-2026": "Gemini Deep Research Max",
    DEFAULT_TRANSCRIBE_MODEL: "Gemini 3.5 Transcribe",
    DEFAULT_LIVE_MODEL: "Gemini 4 Live",
    DEFAULT_IMAGE_MODEL: "Nano Banana 3",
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
    _allow_local_agy: bool = True,
) -> dict[str, Any]:
    """Generate a text response using local Antigravity CLI or the Gemini Interactions API (`v1`)."""
    text_in = str(prompt or "").strip()
    if not text_in:
        raise ValueError("prompt cannot be blank")

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg["model"] or DEFAULT_TEXT_MODEL)

    # Prefer local Antigravity CLI (`agy --print`) when Gemini or local-agy fallback is enabled
    # and no explicit SDK client / interaction thread is required; _allow_local_agy=False breaks mutual recursion.
    allow_agy_env = str(os.environ.get("PROBIGA_LOCAL_AGY_FALLBACK") or "").strip().lower() in {"1", "true", "yes"}
    if (
        _allow_local_agy
        and not (model or "").strip()
        and client is None
        and not previous_interaction_id
        and (bool(cfg.get("enabled")) or allow_agy_env)
    ):
        try:
            from server.engine.ai_copilot import generate_local_llm_text, is_local_agy_available

            if is_local_agy_available():
                agy_txt, agy_src, agy_mdl = generate_local_llm_text(
                    text_in,
                    system_instruction=system_instruction or "",
                    timeout_sec=int(timeout_seconds or 40),
                    allow_remote_fallback=False,
                )
                if agy_src == "antigravity" and agy_txt:
                    record_gemini_usage(model=agy_mdl, feature="text", ok=True)
                    return {
                        "text": agy_txt,
                        "interaction_id": None,
                        "model": agy_mdl,
                        "source": "antigravity_agy",
                    }
        except Exception:
            pass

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
        "source": "gemini_api",
        "model": getattr(interaction, "model", None) or resolved_model,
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
        txt_path = out_base.with_suffix(".tts.txt")
        # Pass text & paths via UTF-8 temp file + env vars so Unicode quotes/metacharacters can never break PowerShell
        txt_path.write_text(text_val, encoding="utf-8")
        ps_env = {**os.environ, "PROBIGA_TTS_IN": str(txt_path), "PROBIGA_TTS_OUT": str(wav_path)}
        ps_script = (
            "Add-Type -AssemblyName System.Speech; "
            "$s = New-Object System.Speech.Synthesis.SpeechSynthesizer; "
            "$s.Rate = 1; "
            "$s.SetOutputToWaveFile($env:PROBIGA_TTS_OUT); "
            "$s.Speak([System.IO.File]::ReadAllText($env:PROBIGA_TTS_IN, [System.Text.Encoding]::UTF8)); "
            "$s.Dispose()"
        )
        try:
            subprocess.run(["powershell", "-NoProfile", "-Command", ps_script], env=ps_env, check=True)
        finally:
            try:
                txt_path.unlink(missing_ok=True)
            except OSError:
                pass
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


def _field(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _extract_url_citations(interaction: Any) -> list[dict[str, str]]:
    """Extract deduplicated URL citations from Interactions `steps` annotations."""
    steps = _field(interaction, "steps") or []
    seen: set[str] = set()
    citations: list[dict[str, str]] = []
    for step in steps:
        if _field(step, "type") != "model_output":
            continue
        for item in _field(step, "content") or []:
            for ann in _field(item, "annotations") or []:
                url = str(_field(ann, "url") or _field(ann, "source") or "").strip()
                if not url or url in seen:
                    continue
                seen.add(url)
                title = str(_field(ann, "title") or url).strip()
                citations.append({"title": title, "url": url})
    return citations


def _parse_json_output(raw_text: Any, *, label: str) -> dict[str, Any]:
    text_val = str(raw_text or "").strip()
    if not text_val:
        raise GeminiAPIError(f"Gemini {label} returned an empty response")
    if text_val.startswith("```"):
        lines = text_val.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text_val = "\n".join(lines).strip()
    try:
        parsed = json.loads(text_val)
    except Exception as exc:
        raise GeminiAPIError(f"Gemini {label} returned invalid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise GeminiAPIError(f"Gemini {label} returned non-object JSON")
    return parsed


_RUMOR_VERIFY_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "verdict": {
            "type": "string",
            "enum": ["已证实", "部分属实", "暂无权威信源", "疑似证伪"],
            "description": "Overall fact-check verdict based strictly on search results.",
        },
        "official_check": {
            "type": "string",
            "enum": ["已核对", "待核对", "传闻待证"],
            "description": "Status compatible with ProBigA stock logic note official_check.",
        },
        "confidence": {"type": "number", "description": "Confidence score in [0, 1]."},
        "summary": {"type": "string", "description": "Concise Chinese fact-check conclusion."},
        "key_facts": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Observed verifiable facts with dates/entities from public sources.",
        },
        "invalidation_risk": {"type": "string", "description": "Key uncertainty or condition that invalidates the catalyst."},
        "related_tickers": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Mentioned A-share or overseas tickers/companies (if any).",
        },
    },
    "required": ["verdict", "official_check", "confidence", "summary", "key_facts", "invalidation_risk", "related_tickers"],
}


def verify_rumor_or_catalyst(
    claim: str,
    *,
    stock_label: str | None = None,
    model: str | None = None,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Verify a market rumor or overseas catalyst with Gemini Google Search grounding + structured JSON."""
    text_in = str(claim or "").strip()
    if not text_in:
        raise ValueError("claim cannot be blank")

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg["model"] or DEFAULT_TEXT_MODEL)
    sdk_client = client or _build_client(timeout_seconds=timeout_seconds)
    prefix = f"相关标的/板块：{stock_label.strip()}\n" if stock_label and stock_label.strip() else ""
    prompt = (
        f"{prefix}待核验市场传闻/催化：\n{text_in}\n\n"
        "请使用 Google Search 检索权威公告、监管网站、官方新闻或主流财经媒体，"
        "严格区分已证实事实与未证实传闻；禁止编造日期、数据或信源。"
    )

    try:
        interaction = sdk_client.interactions.create(
            model=resolved_model,
            input=prompt,
            system_instruction="你是严谨的 A 股研究事实核查员，只基于公开检索证据给结论，证据不足时必须标记暂无权威信源/传闻待证。",
            tools=[{"type": "google_search"}],
            response_format={
                "type": "text",
                "mime_type": "application/json",
                "schema": _RUMOR_VERIFY_SCHEMA,
            },
            store=False,
        )
    except Exception as exc:
        record_gemini_usage(
            model=resolved_model,
            feature="rumor_verify",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini rumor verification failed: {exc}") from exc

    inp_tok, out_tok, tot_tok = _extract_usage_tokens(interaction)
    try:
        parsed = _parse_json_output(getattr(interaction, "output_text", None), label="rumor verification")
    except GeminiAPIError:
        record_gemini_usage(
            model=resolved_model,
            feature="rumor_verify",
            ok=False,
            input_tokens=inp_tok,
            output_tokens=out_tok,
            total_tokens=tot_tok,
        )
        raise

    record_gemini_usage(
        model=resolved_model,
        feature="rumor_verify",
        ok=True,
        input_tokens=inp_tok,
        output_tokens=out_tok,
        total_tokens=tot_tok,
    )
    confidence = max(0.0, min(1.0, float(parsed.get("confidence") or 0.0)))
    return {
        "model": resolved_model,
        "verdict": str(parsed.get("verdict") or "暂无权威信源"),
        "official_check": str(parsed.get("official_check") or "传闻待证"),
        "confidence": round(confidence, 3),
        "summary": str(parsed.get("summary") or "").strip(),
        "key_facts": [str(x).strip() for x in (parsed.get("key_facts") or []) if str(x).strip()],
        "invalidation_risk": str(parsed.get("invalidation_risk") or "").strip(),
        "related_tickers": [str(x).strip() for x in (parsed.get("related_tickers") or []) if str(x).strip()],
        "citations": _extract_url_citations(interaction),
    }


_MEDIA_ANALYSIS_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "media_kind": {
            "type": "string",
            "enum": ["kline_chart", "research_report", "announcement", "other"],
        },
        "headline": {"type": "string", "description": "One-sentence Chinese title summarizing the image or document."},
        "core_catalysts": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Key fundamental, policy, or technical catalysts visible in the file.",
        },
        "financial_or_price_signals": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Concrete numbers, K-line/volume levels, or financial metrics directly observed.",
        },
        "risk_and_invalidation": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Risk points, caveats, or price/fundamental invalidation conditions.",
        },
        "mentioned_tickers": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Stock codes or company names explicitly visible in the file.",
        },
        "actionable_summary": {"type": "string", "description": "Concise Chinese synthesis without fabricating unseen data."},
    },
    "required": [
        "media_kind",
        "headline",
        "core_catalysts",
        "financial_or_price_signals",
        "risk_and_invalidation",
        "mentioned_tickers",
        "actionable_summary",
    ],
}


def analyze_multimodal_media(
    media_bytes: bytes,
    mime_type: str,
    *,
    prompt: str | None = None,
    filename: str | None = None,
    model: str | None = None,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Analyze a K-line screenshot, broker research PDF, or exchange announcement via Gemini Interactions API."""
    if not media_bytes:
        raise ValueError("media_bytes cannot be empty")
    if len(media_bytes) > _MAX_INLINE_MEDIA_BYTES:
        raise ValueError("Uploaded file exceeds 20 MiB inline limit")

    mime = str(mime_type or "").split(";", 1)[0].strip().lower()
    if mime in _ALLOWED_IMAGE_MIMES:
        block_type = "image"
    elif mime in _ALLOWED_DOC_MIMES:
        block_type = "document"
    else:
        raise ValueError(f"Unsupported MIME type: {mime or 'unknown'}")

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg["model"] or DEFAULT_TEXT_MODEL)
    sdk_client = client or _build_client(timeout_seconds=timeout_seconds or max(90, int(cfg["timeout_seconds"])))
    user_focus = str(prompt or "").strip() or (
        "请结构化解析该文件：提炼核心催化、可见的财务或量价关键信号、风险与失效条件，以及明确提及的标的代码/名称。"
    )
    if filename and filename.strip():
        user_focus = f"文件名：{filename.strip()}\n{user_focus}"

    b64_data = base64.b64encode(media_bytes).decode("ascii")
    try:
        interaction = sdk_client.interactions.create(
            model=resolved_model,
            input=[
                {"type": block_type, "mime_type": mime, "data": b64_data},
                {"type": "text", "text": user_focus},
            ],
            system_instruction=(
                "你是 A 股投研与量价分析助手。严格只依据图片或文档中实际可见的文字、图表与数字作答，"
                "看不清或未披露的信息明确写未知，禁止编造价位或财务数据。"
            ),
            response_format={
                "type": "text",
                "mime_type": "application/json",
                "schema": _MEDIA_ANALYSIS_SCHEMA,
            },
            store=False,
        )
    except Exception as exc:
        record_gemini_usage(
            model=resolved_model,
            feature="multimodal_analyze",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini multimodal analysis failed: {exc}") from exc

    inp_tok, out_tok, tot_tok = _extract_usage_tokens(interaction)
    try:
        parsed = _parse_json_output(getattr(interaction, "output_text", None), label="multimodal analysis")
    except GeminiAPIError:
        record_gemini_usage(
            model=resolved_model,
            feature="multimodal_analyze",
            ok=False,
            input_tokens=inp_tok,
            output_tokens=out_tok,
            total_tokens=tot_tok,
        )
        raise

    record_gemini_usage(
        model=resolved_model,
        feature="multimodal_analyze",
        ok=True,
        input_tokens=inp_tok,
        output_tokens=out_tok,
        total_tokens=tot_tok,
    )
    return {
        "model": resolved_model,
        "mime_type": mime,
        "filename": (filename or "").strip() or None,
        "media_kind": str(parsed.get("media_kind") or "other"),
        "headline": str(parsed.get("headline") or "").strip(),
        "core_catalysts": [str(x).strip() for x in (parsed.get("core_catalysts") or []) if str(x).strip()],
        "financial_or_price_signals": [
            str(x).strip() for x in (parsed.get("financial_or_price_signals") or []) if str(x).strip()
        ],
        "risk_and_invalidation": [
            str(x).strip() for x in (parsed.get("risk_and_invalidation") or []) if str(x).strip()
        ],
        "mentioned_tickers": [str(x).strip() for x in (parsed.get("mentioned_tickers") or []) if str(x).strip()],
        "actionable_summary": str(parsed.get("actionable_summary") or "").strip(),
    }


def embed_texts(
    texts: list[str],
    *,
    task_type: str = "retrieval_document",
    titles: list[str | None] | None = None,
    output_dimensionality: int = 768,
    model: str | None = None,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> list[list[float]]:
    """Compute embeddings via `gemini-embedding-2` using recommended asymmetric task prefixes."""
    cleaned = [str(t or "").strip() for t in texts]
    if not cleaned or any(not t for t in cleaned):
        raise ValueError("texts must be a non-empty list of non-blank strings")

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg.get("embedding_model") or DEFAULT_EMBEDDING_MODEL)
    sdk_client = client or _build_client(timeout_seconds=timeout_seconds)

    formatted: list[str] = []
    for idx, content in enumerate(cleaned):
        if task_type == "retrieval_query":
            formatted.append(f"task: search result | query: {content}")
        elif task_type == "retrieval_document":
            title = (titles[idx] if titles and idx < len(titles) else None) or "none"
            formatted.append(f"title: {title} | text: {content}")
        else:
            formatted.append(content)

    try:
        response = sdk_client.models.embed_content(
            model=resolved_model,
            contents=formatted,
            config={"output_dimensionality": int(output_dimensionality)},
        )
    except Exception as exc:
        record_gemini_usage(
            model=resolved_model,
            feature="embedding",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini embedding failed: {exc}") from exc

    raw_embeddings = getattr(response, "embeddings", None) or []
    vectors: list[list[float]] = []
    for emb in raw_embeddings:
        vals = _field(emb, "values") or []
        vectors.append([float(v) for v in vals])

    if len(vectors) != len(cleaned) or any(not v for v in vectors):
        record_gemini_usage(model=resolved_model, feature="embedding", ok=False)
        raise GeminiAPIError("Gemini embedding returned mismatched or empty vectors")

    record_gemini_usage(model=resolved_model, feature="embedding", ok=True)
    return vectors


def _deep_research_store_path(store_path: Path | None = None) -> Path:
    return store_path or _DEFAULT_DEEP_RESEARCH_PATH


def _read_deep_research_jobs(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        jobs = raw.get("jobs", []) if isinstance(raw, dict) else []
        return [j for j in jobs if isinstance(j, dict) and j.get("interaction_id")]
    except Exception:
        return []


def _upsert_deep_research_job(entry: dict[str, Any], *, store_path: Path | None = None) -> dict[str, Any]:
    path = _deep_research_store_path(store_path)
    with _DEEP_RESEARCH_LOCK:
        jobs = _read_deep_research_jobs(path)
        iid = str(entry["interaction_id"])
        existing = next((j for j in jobs if str(j.get("interaction_id")) == iid), {})
        merged = {**existing, **entry}
        jobs = [j for j in jobs if str(j.get("interaction_id")) != iid]
        jobs.insert(0, merged)
        jobs = jobs[:30]
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
        tmp.write_text(json.dumps({"jobs": jobs}, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(path)
        return merged


def list_deep_research_jobs(*, limit: int = 15, store_path: Path | None = None) -> list[dict[str, Any]]:
    """List recently started Gemini Deep Research background jobs."""
    path = _deep_research_store_path(store_path)
    with _DEEP_RESEARCH_LOCK:
        return _read_deep_research_jobs(path)[: max(1, min(int(limit), 30))]


def start_deep_research(
    topic: str,
    *,
    agent: str | None = None,
    timeout_seconds: int | None = None,
    client: Any | None = None,
    store_path: Path | None = None,
) -> dict[str, Any]:
    """Start an asynchronous Gemini Deep Research job (`v1beta`, `background=True`)."""
    clean_topic = str(topic or "").strip()
    if not clean_topic:
        raise ValueError("topic cannot be blank")

    cfg = get_gemini_config()
    resolved_agent = (agent or "").strip() or str(cfg.get("deep_research_agent") or DEFAULT_DEEP_RESEARCH_AGENT)
    sdk_client = client or _build_client(api_version="v1beta", timeout_seconds=timeout_seconds)

    prompt = (
        f"请围绕以下 A 股/宏观/产业链研究课题开展深度联网研究，输出中文结构化研报：\n{clean_topic}\n\n"
        "要求：1) 梳理核心催化、产业链上下游与代表性上市公司；2) 标注每条关键事实的公开时间与信源链接；"
        "3) 明确给出证伪/失效条件与核心风险，禁止编造未证实数据。"
    )
    try:
        interaction = sdk_client.interactions.create(
            agent=resolved_agent,
            input=prompt,
            background=True,
        )
    except Exception as exc:
        record_gemini_usage(
            model=resolved_agent,
            feature="deep_research_start",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini Deep Research start failed: {exc}") from exc

    interaction_id = str(getattr(interaction, "id", "") or "").strip()
    if not interaction_id:
        record_gemini_usage(model=resolved_agent, feature="deep_research_start", ok=False)
        raise GeminiAPIError("Gemini Deep Research did not return an interaction id")

    record_gemini_usage(model=resolved_agent, feature="deep_research_start", ok=True)
    now_iso = datetime.now(_CST).replace(microsecond=0).isoformat()
    job = {
        "interaction_id": interaction_id,
        "agent": resolved_agent,
        "topic": clean_topic,
        "status": str(getattr(interaction, "status", None) or "in_progress"),
        "created_at": now_iso,
        "updated_at": now_iso,
    }
    return _upsert_deep_research_job(job, store_path=store_path)


def get_deep_research_status(
    interaction_id: str,
    *,
    timeout_seconds: int | None = None,
    client: Any | None = None,
    store_path: Path | None = None,
) -> dict[str, Any]:
    """Poll an existing Gemini Deep Research background interaction (`v1beta`)."""
    iid = str(interaction_id or "").strip()
    if not iid:
        raise ValueError("interaction_id cannot be blank")

    sdk_client = client or _build_client(api_version="v1beta", timeout_seconds=timeout_seconds)
    try:
        interaction = sdk_client.interactions.get(iid)
    except Exception as exc:
        raise GeminiAPIError(f"Gemini Deep Research poll failed: {exc}") from exc

    status = str(getattr(interaction, "status", None) or "unknown")
    output_text = getattr(interaction, "output_text", None)
    report = output_text.strip() if isinstance(output_text, str) and output_text.strip() else None
    error_val = getattr(interaction, "error", None)
    error_msg = str(error_val).strip() if error_val else None
    citations = _extract_url_citations(interaction) if status == "completed" else []

    if status == "completed":
        inp_tok, out_tok, tot_tok = _extract_usage_tokens(interaction)
        if tot_tok > 0:
            record_gemini_usage(
                model=str(getattr(interaction, "agent", None) or DEFAULT_DEEP_RESEARCH_AGENT),
                feature="deep_research_complete",
                ok=True,
                input_tokens=inp_tok,
                output_tokens=out_tok,
                total_tokens=tot_tok,
            )

    now_iso = datetime.now(_CST).replace(microsecond=0).isoformat()
    update: dict[str, Any] = {
        "interaction_id": iid,
        "status": status,
        "updated_at": now_iso,
        "report": report,
        "citations": citations,
        "error": error_msg,
    }
    return _upsert_deep_research_job(update, store_path=store_path)


def stream_text_with_tools(
    prompt: str,
    *,
    system_instruction: str | None = None,
    model: str | None = None,
    previous_interaction_id: str | None = None,
    tools: list[dict[str, Any]] | None = None,
    tool_handlers: Mapping[str, Callable[[dict[str, Any]], Any]] | None = None,
    max_tool_rounds: int = 3,
    store: bool = True,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> Iterator[dict[str, Any]]:
    """Stream text deltas via Interactions API (`stream=True`) with multi-turn state and Function Calling."""
    text_in = str(prompt or "").strip()
    if not text_in:
        raise ValueError("prompt cannot be blank")

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg["model"] or DEFAULT_TEXT_MODEL)
    sdk_client = client or _build_client(timeout_seconds=timeout_seconds)

    current_input: Any = text_in
    prev_id = previous_interaction_id if store else None
    accumulated: list[str] = []

    for _round in range(max(1, int(max_tool_rounds) + 1)):
        kwargs: dict[str, Any] = {
            "model": resolved_model,
            "input": current_input,
            "store": bool(store),
            "stream": True,
        }
        if system_instruction and system_instruction.strip():
            kwargs["system_instruction"] = system_instruction.strip()
        if prev_id and store:
            kwargs["previous_interaction_id"] = prev_id
        if tools:
            kwargs["tools"] = tools

        completed_interaction = None
        try:
            stream = sdk_client.interactions.create(**kwargs)
            for event in stream:
                etype = _field(event, "event_type")
                if etype == "step.delta":
                    delta = _field(event, "delta")
                    if delta is not None and _field(delta, "type") == "text":
                        chunk = str(_field(delta, "text") or "")
                        if chunk:
                            accumulated.append(chunk)
                            yield {"type": "delta", "text": chunk}
                elif etype == "interaction.completed":
                    completed_interaction = _field(event, "interaction")
        except Exception as exc:
            record_gemini_usage(
                model=resolved_model,
                feature="stream_chat",
                ok=False,
                rate_limited=_is_rate_limit_error(exc),
            )
            raise GeminiAPIError(f"Gemini streaming failed: {exc}") from exc

        inp_tok, out_tok, tot_tok = _extract_usage_tokens(completed_interaction)
        record_gemini_usage(
            model=resolved_model,
            feature="stream_chat",
            ok=True,
            input_tokens=inp_tok,
            output_tokens=out_tok,
            total_tokens=tot_tok,
        )
        if completed_interaction is not None:
            new_id = _field(completed_interaction, "id")
            if new_id:
                prev_id = str(new_id)

        # Check if the model requested local function calls in completed steps.
        func_calls = [
            step
            for step in (_field(completed_interaction, "steps") or [])
            if _field(step, "type") == "function_call"
        ]
        if not func_calls or not tool_handlers or _round >= max_tool_rounds:
            if not accumulated and completed_interaction is not None:
                fallback_text = str(_field(completed_interaction, "output_text") or "").strip()
                if fallback_text:
                    accumulated.append(fallback_text)
                    yield {"type": "delta", "text": fallback_text}
            yield {
                "type": "done",
                "interaction_id": prev_id,
                "model": resolved_model,
                "text": "".join(accumulated).strip(),
            }
            return

        tool_results: list[dict[str, Any]] = []
        for fc in func_calls:
            fn_name = str(_field(fc, "name") or "").strip()
            call_id = str(_field(fc, "id") or "").strip()
            raw_args = _field(fc, "arguments")
            args = dict(raw_args) if isinstance(raw_args, Mapping) else {}
            yield {"type": "tool_call", "name": fn_name, "arguments": args}
            handler = tool_handlers.get(fn_name)
            if handler is None:
                result_obj: Any = {"error": f"Unknown tool: {fn_name}"}
            else:
                try:
                    result_obj = handler(args)
                except Exception as exc:
                    result_obj = {"error": str(exc)}
            result_json = json.dumps(result_obj, ensure_ascii=False, default=str)[:8000]
            yield {"type": "tool_result", "name": fn_name, "summary": result_json[:300]}
            tool_results.append(
                {
                    "type": "function_result",
                    "name": fn_name,
                    "call_id": call_id,
                    "result": [{"type": "text", "text": result_json}],
                }
            )
        current_input = tool_results


def transcribe_audio(
    audio_bytes: bytes,
    mime_type: str,
    *,
    language_codes: list[str] | None = None,
    model: str | None = None,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Transcribe roadshow/earnings-call or spoken review audio via `gemini-3.5-transcribe` (`v1beta`)."""
    if not audio_bytes:
        raise ValueError("audio_bytes cannot be empty")
    if len(audio_bytes) > _MAX_INLINE_MEDIA_BYTES:
        raise ValueError("Audio file exceeds 20 MiB inline limit")

    mime = str(mime_type or "").split(";", 1)[0].strip().lower()
    if mime not in _ALLOWED_AUDIO_MIMES:
        raise ValueError(f"Unsupported audio MIME type: {mime or 'unknown'}")

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg.get("transcribe_model") or DEFAULT_TRANSCRIBE_MODEL)
    sdk_client = client or _build_client(api_version="v1beta", timeout_seconds=timeout_seconds or 120)
    b64_data = base64.b64encode(audio_bytes).decode("ascii")

    kwargs: dict[str, Any] = {
        "model": resolved_model,
        "input": [{"type": "audio", "mime_type": mime, "data": b64_data}],
        "generation_config": {
            "transcription_config": {
                "language_codes": list(language_codes or []),
            }
        },
    }
    try:
        interaction = sdk_client.interactions.create(**kwargs)
    except Exception as exc:
        record_gemini_usage(
            model=resolved_model,
            feature="transcribe",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini transcription failed: {exc}") from exc

    inp_tok, out_tok, tot_tok = _extract_usage_tokens(interaction)
    transcript = getattr(interaction, "output_text", None)
    if not isinstance(transcript, str) or not transcript.strip():
        record_gemini_usage(
            model=resolved_model,
            feature="transcribe",
            ok=False,
            input_tokens=inp_tok,
            output_tokens=out_tok,
            total_tokens=tot_tok,
        )
        raise GeminiAPIError("Gemini transcription returned empty text")

    record_gemini_usage(
        model=resolved_model,
        feature="transcribe",
        ok=True,
        input_tokens=inp_tok,
        output_tokens=out_tok,
        total_tokens=tot_tok,
    )
    return {
        "model": resolved_model,
        "mime_type": mime,
        "transcript": transcript.strip(),
    }


_PODCAST_SCRIPT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "turns": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "speaker": {"type": "string", "enum": ["主理人", "交易员"]},
                    "style": {"type": "string"},
                    "text": {"type": "string"},
                },
                "required": ["speaker", "text"],
            },
        }
    },
    "required": ["turns"],
}


def generate_briefing_podcast_script(
    briefing_text: str,
    *,
    title: str = "A股每日简报",
    model: str | None = None,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> list[dict[str, str]]:
    """Turn a morning/evening briefing into a 4-8 turn two-speaker podcast script."""
    body = str(briefing_text or "").strip()
    if not body:
        raise ValueError("briefing_text cannot be blank")

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg["model"] or DEFAULT_TEXT_MODEL)
    sdk_client = client or _build_client(timeout_seconds=timeout_seconds)
    prompt = (
        f"标题：{title}\n素材：\n{body[:8000]}\n\n"
        "请把上述内容改写成 6~8 轮自然口语化的双人播客脚本（主理人负责串场与发问，交易员负责给数据、逻辑和风险失效点），"
        "每轮 40~90 字，总时长约 2 分钟，禁止编造素材里没有的数字。"
    )
    try:
        interaction = sdk_client.interactions.create(
            model=resolved_model,
            input=prompt,
            system_instruction="你是专业财经播客编导，语言干脆利落、无废话、严格忠于原文事实。",
            response_format={
                "type": "text",
                "mime_type": "application/json",
                "schema": _PODCAST_SCRIPT_SCHEMA,
            },
            store=False,
        )
    except Exception as exc:
        record_gemini_usage(
            model=resolved_model,
            feature="podcast_script",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini podcast script generation failed: {exc}") from exc

    inp_tok, out_tok, tot_tok = _extract_usage_tokens(interaction)
    parsed = _parse_json_output(getattr(interaction, "output_text", None), label="podcast script")
    raw_turns = parsed.get("turns") or []
    turns: list[dict[str, str]] = []
    for t in raw_turns:
        if not isinstance(t, Mapping):
            continue
        spk = str(t.get("speaker") or "主理人").strip()
        txt = str(t.get("text") or "").strip()
        style = str(t.get("style") or "").strip()
        if txt:
            turns.append({"speaker": spk, "text": txt, "style": style})
    if not turns:
        raise GeminiAPIError("Gemini podcast script contained no dialogue turns")

    record_gemini_usage(
        model=resolved_model,
        feature="podcast_script",
        ok=True,
        input_tokens=inp_tok,
        output_tokens=out_tok,
        total_tokens=tot_tok,
    )
    return turns


def synthesize_dialogue_wav(
    turns: list[Mapping[str, str]],
    output_path: str | Path | None = None,
    *,
    speakers: list[dict[str, str]] | None = None,
    model: str | None = None,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Synthesize multi-speaker dialogue WAV audio via Gemini 3.8 TTS (`v1beta`)."""
    valid_turns = [t for t in turns if isinstance(t, Mapping) and str(t.get("text") or "").strip()]
    if not valid_turns:
        raise ValueError("turns cannot be empty")

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg["tts_model"] or DEFAULT_TTS_MODEL)
    resolved_speakers = speakers or [
        {"speaker": "主理人", "voice": "Kore"},
        {"speaker": "交易员", "voice": "Puck"},
    ]
    sdk_client = client or _build_client(api_version="v1beta", timeout_seconds=timeout_seconds or 120)

    content_parts: list[dict[str, Any]] = []
    for t in valid_turns:
        ann: dict[str, Any] = {
            "type": "speech_metadata",
            "speaker": str(t.get("speaker") or resolved_speakers[0]["speaker"]).strip(),
        }
        if str(t.get("style") or "").strip():
            ann["style"] = str(t["style"]).strip()
        content_parts.append({"type": "text", "text": str(t["text"]).strip(), "annotations": [ann]})

    try:
        interaction = sdk_client.interactions.create(
            model=resolved_model,
            input=[{"type": "user_input", "content": content_parts}],
            response_format={"type": "audio"},
            generation_config={"speech_config": {"speakers": resolved_speakers}},
        )
    except Exception as exc:
        record_gemini_usage(
            model=resolved_model,
            feature="podcast_tts",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini multi-speaker TTS failed: {exc}") from exc

    inp_tok, out_tok, tot_tok = _extract_usage_tokens(interaction)
    output_audio = getattr(interaction, "output_audio", None)
    raw_b64 = getattr(output_audio, "data", None) if output_audio is not None else None
    if not raw_b64:
        record_gemini_usage(model=resolved_model, feature="podcast_tts", ok=False)
        raise GeminiAPIError("Gemini multi-speaker TTS returned no audio data")

    try:
        audio_bytes = base64.b64decode(raw_b64) if isinstance(raw_b64, str) else bytes(raw_b64)
    except Exception as exc:
        raise GeminiAPIError(f"Gemini multi-speaker TTS returned invalid audio payload: {exc}") from exc
    if len(audio_bytes) < 44:
        raise GeminiAPIError("Gemini multi-speaker TTS audio payload is unexpectedly small")

    saved_path: str | None = None
    if output_path is not None:
        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(f".{target.name}.tmp-{os.getpid()}")
        tmp.write_bytes(audio_bytes)
        tmp.replace(target)
        saved_path = str(target)

    record_gemini_usage(
        model=resolved_model,
        feature="podcast_tts",
        ok=True,
        input_tokens=inp_tok,
        output_tokens=out_tok,
        total_tokens=tot_tok,
    )
    return {
        "model": resolved_model,
        "mime_type": str(getattr(output_audio, "mime_type", None) or "audio/wav"),
        "audio_base64": base64.b64encode(audio_bytes).decode("ascii"),
        "bytes": len(audio_bytes),
        "path": saved_path,
    }


def batch_score_signals(
    items: list[Mapping[str, Any]],
    *,
    model: str | None = None,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Score up to 50 announcements/signals in a single `gemini-decision-1` pass (0 output tokens)."""
    cleaned: list[dict[str, str]] = []
    for idx, raw in enumerate(items[:50]):
        if not isinstance(raw, Mapping):
            continue
        text_val = str(raw.get("text") or "").strip()
        if not text_val:
            continue
        item_id = str(raw.get("id") or f"item_{idx + 1}").strip()
        label = str(raw.get("label") or item_id).strip()
        cleaned.append({"id": item_id, "label": label, "text": text_val[:1200]})

    if not cleaned:
        raise ValueError("items must contain at least one non-blank signal")

    blocks: list[str] = []
    questions: dict[str, dict[str, Any]] = {}
    for idx, item in enumerate(cleaned):
        tag = f"ITEM_{idx + 1}"
        blocks.append(f"[{tag}] 标的/主题：{item['label']}\n内容：{item['text']}")
        questions[f"{tag}__is_material"] = {
            "type": "noul",
            "instructions": f"Does [{tag}] contain material new information that could meaningfully affect fundamentals, earnings, or valuation?",
        }
        questions[f"{tag}__sentiment"] = {
            "type": "choice",
            "instructions": f"Classify the directional fundamental/market impact of [{tag}].",
            "criteria": {
                "positive": "Clear positive catalyst (earnings beat, major order, buyback, policy tailwind).",
                "neutral": "Routine disclosure, procedural notice, or unclear impact.",
                "negative": "Material risk (earnings miss, penalty, dilution, loss, major negative surprise).",
            },
        }
        questions[f"{tag}__impact"] = {
            "type": "score",
            "instructions": f"Rate the fundamental/market impact magnitude of [{tag}] from 0 (noise) to 4 (major event).",
            "criteria": [
                "0 - Routine noise",
                "1 - Minor incremental update",
                "2 - Moderate development",
                "3 - Significant catalyst or risk",
                "4 - Major structural or transformative event",
            ],
        }

    eval_res = evaluate_decisions(
        "\n\n".join(blocks),
        questions,
        model=model,
        timeout_seconds=timeout_seconds,
        client=client,
    )
    answers = eval_res["answers"]
    results: list[dict[str, Any]] = []
    for idx, item in enumerate(cleaned):
        tag = f"ITEM_{idx + 1}"
        mat = answers.get(f"{tag}__is_material") or {}
        sent = answers.get(f"{tag}__sentiment") or {}
        imp = answers.get(f"{tag}__impact") or {}
        results.append(
            {
                "id": item["id"],
                "label": item["label"],
                "is_material_prob": round(float(mat.get("noul") or 0.0), 3),
                "sentiment": str(sent.get("choice") or "neutral"),
                "sentiment_confidence": round(float(sent.get("confidence") or 0.0), 3),
                "impact_level": int(imp.get("score") or 0),
                "impact_confidence": round(float(imp.get("confidence") or 0.0), 3),
            }
        )
    results.sort(key=lambda r: (r["impact_level"], r["is_material_prob"]), reverse=True)
    return {
        "model": eval_res["model"],
        "count": len(results),
        "results": results,
    }


def create_live_ephemeral_token(
    *,
    model: str | None = None,
    expire_minutes: int = 30,
    timeout_seconds: int | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Mint a single-use `v1beta` ephemeral auth token for browser WebSocket connections to `gemini-4-live`."""
    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg.get("live_model") or DEFAULT_LIVE_MODEL)
    sdk_client = client or _build_client(api_version="v1beta", timeout_seconds=timeout_seconds)

    now_utc = datetime.now(timezone.utc)
    expire_dt = now_utc + timedelta(minutes=max(2, min(int(expire_minutes), 30)))
    new_session_dt = now_utc + timedelta(minutes=2)

    try:
        token = sdk_client.auth_tokens.create(
            config={
                "uses": 1,
                "expire_time": expire_dt,
                "new_session_expire_time": new_session_dt,
                "live_connect_constraints": {
                    "model": resolved_model,
                    "config": {
                        "session_resumption": {},
                        "response_modalities": ["AUDIO"],
                    },
                },
            }
        )
    except Exception as exc:
        record_gemini_usage(
            model=resolved_model,
            feature="live_token",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini Live ephemeral token creation failed: {exc}") from exc

    token_name = str(getattr(token, "name", None) or "").strip()
    if not token_name:
        record_gemini_usage(model=resolved_model, feature="live_token", ok=False)
        raise GeminiAPIError("Gemini Live auth_tokens.create returned empty token")

    record_gemini_usage(model=resolved_model, feature="live_token", ok=True)
    ws_url = (
        "wss://generativelanguage.googleapis.com/ws/"
        "google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContentConstrained"
        f"?access_token={token_name}"
    )
    return {
        "model": resolved_model,
        "token": token_name,
        "ws_url": ws_url,
        "expires_at": expire_dt.replace(microsecond=0).isoformat().replace("+00:00", "Z"),
    }


def generate_infographic(
    prompt: str,
    *,
    task: str = "image",
    aspect_ratio: str = "16:9",
    image_size: str = "2K",
    model: str | None = None,
    timeout_seconds: int = 300,
    client: Any | None = None,
) -> dict[str, Any]:
    """Generate a high-res review infographic or layered SVG via Nano Banana 3 (`v1beta`)."""
    text_in = str(prompt or "").strip()
    if not text_in:
        raise ValueError("prompt cannot be blank")
    if task not in ("image", "svg_layering"):
        raise ValueError("task must be 'image' or 'svg_layering'")
    if image_size not in ("1K", "2K", "4K", "8K"):
        raise ValueError("image_size must be one of 1K, 2K, 4K, 8K")

    cfg = get_gemini_config()
    resolved_model = (model or "").strip() or str(cfg.get("image_model") or DEFAULT_IMAGE_MODEL)
    sdk_client = client or _build_client(api_version="v1beta", timeout_seconds=max(120, int(timeout_seconds)))

    gen_cfg: dict[str, Any] = {"thinking_level": "medium"}
    if task == "svg_layering":
        gen_cfg["image_config"] = {"task": "svg_layering"}

    resp_fmt: dict[str, Any] = {
        "type": "image",
        "aspect_ratio": str(aspect_ratio or "16:9"),
        "image_size": image_size,
    }
    if task == "image":
        resp_fmt["mime_type"] = "image/png"

    try:
        interaction = sdk_client.interactions.create(
            model=resolved_model,
            input=text_in,
            response_modalities=["text", "image"],
            generation_config=gen_cfg,
            response_format=resp_fmt,
        )
    except Exception as exc:
        record_gemini_usage(
            model=resolved_model,
            feature=f"infographic_{task}",
            ok=False,
            rate_limited=_is_rate_limit_error(exc),
        )
        raise GeminiAPIError(f"Gemini infographic generation failed: {exc}") from exc

    inp_tok, out_tok, tot_tok = _extract_usage_tokens(interaction)
    svg_text: str | None = None
    image_b64: str | None = None
    image_mime: str = "image/png"

    for step in _field(interaction, "steps") or []:
        if _field(step, "type") != "model_output":
            continue
        for item in _field(step, "content") or []:
            if _field(item, "type") != "image":
                continue
            data = _field(item, "data")
            mime = str(_field(item, "mime_type") or "image/png")
            if not data:
                continue
            if "svg" in mime.lower():
                svg_bytes = base64.b64decode(data) if isinstance(data, str) else bytes(data)
                svg_text = svg_bytes.decode("utf-8", errors="replace")
            else:
                image_b64 = data if isinstance(data, str) else base64.b64encode(bytes(data)).decode("ascii")
                image_mime = mime

    if image_b64 is None:
        out_img = getattr(interaction, "output_image", None)
        raw_data = getattr(out_img, "data", None) if out_img is not None else None
        if raw_data:
            image_b64 = raw_data if isinstance(raw_data, str) else base64.b64encode(bytes(raw_data)).decode("ascii")
            image_mime = str(getattr(out_img, "mime_type", None) or "image/png")

    if not image_b64 and not svg_text:
        record_gemini_usage(model=resolved_model, feature=f"infographic_{task}", ok=False)
        raise GeminiAPIError("Gemini infographic generation returned no image or SVG")

    record_gemini_usage(
        model=resolved_model,
        feature=f"infographic_{task}",
        ok=True,
        input_tokens=inp_tok,
        output_tokens=out_tok,
        total_tokens=tot_tok,
    )
    return {
        "model": resolved_model,
        "task": task,
        "mime_type": image_mime,
        "image_base64": image_b64,
        "svg_text": svg_text,
        "caption": str(getattr(interaction, "output_text", None) or "").strip() or None,
    }
