# -*- coding: utf-8 -*-
"""Grounded live AI Trading Copilot (Gemini 4 Hydrogen + zero-latency deterministic fallback).

Reads strictly verified cockpit state (market/live pulse, adaptive candidate pool, mainline radar,
domestic news flashes, real holdings) and outputs a crisp 4-bullet plain-Chinese trading brief.
Never blocks cockpit HTTP latency (<2ms cache hit; background async refresh when stale).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import threading
import time
from typing import Any, Mapping

from sqlalchemy.engine import Engine

_LOG = logging.getLogger(__name__)
_CN_TZ = timezone(timedelta(hours=8))
_COPILOT_KV_KEY = "_ai_trading_copilot_v1"
_MEM_CACHE: dict[str, dict[str, Any]] = {}
_INFLIGHT: set[str] = set()
_BG_FAIL_UNTIL: float = 0.0
_LOCK = threading.Lock()
_INTRADAY_TTL_SEC = 20 * 60.0
_EOD_TTL_SEC = 12 * 3600.0
_DEFAULT_AGY_MODEL = "Gemini Hydrogen (Low)"
_AGY_SEMAPHORE = threading.Semaphore(2)
_MAX_AGY_PROMPT_CHARS = 14_000


def _resolve_agy_binary() -> str | None:
    import os
    import shutil
    from pathlib import Path

    env_bin = os.environ.get("PROBIGA_AGY_BIN", "").strip()
    if env_bin and Path(env_bin).is_file():
        return env_bin
    found = shutil.which("agy")
    if found:
        return found
    local_app = os.environ.get("LOCALAPPDATA") or ""
    if local_app:
        cand = Path(local_app) / "agy" / "bin" / "agy.exe"
        if cand.is_file():
            return str(cand)
    return None


def is_local_agy_available() -> bool:
    import os

    if os.environ.get("PROBIGA_DISABLE_LOCAL_AGY", "").strip().lower() in {"1", "true", "yes"}:
        return False
    return _resolve_agy_binary() is not None


def _resolve_deepseek_creds() -> tuple[str, str]:
    """Read DeepSeek API key and model from env first, falling back to project .env via Settings."""
    import os

    api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
    model = os.environ.get("DEEPSEEK_MODEL", "").strip()
    if not api_key or not model:
        try:
            from server.common.config import get_settings

            st = get_settings()
            if not api_key:
                api_key = str(getattr(st, "deepseek_api_key", "") or "").strip()
            if not model:
                model = str(getattr(st, "deepseek_model", "") or "").strip()
        except Exception:
            pass
    return api_key, (model or "deepseek-chat")


def generate_local_llm_text(
    prompt: str,
    *,
    system_instruction: str = "",
    model: str | None = None,
    timeout_sec: int = 35,
    max_tokens: int = 1200,
    allow_remote_fallback: bool = True,
) -> tuple[str, str, str]:
    """Call local Antigravity CLI (`agy --print`) -> Gemini API -> DeepSeek; returns `(text, source, model)`."""
    import os
    import subprocess
    from server.common.gemini_api import generate_text, is_gemini_configured

    errors: list[str] = []
    full_prompt = (
        "重要约束：禁止调用任何文件/终端/网络工具，直接基于以下给定信息作答。\n"
        + (f"{system_instruction.strip()}\n\n" if system_instruction.strip() else "")
        + prompt.strip()
    )
    if len(full_prompt) > _MAX_AGY_PROMPT_CHARS:
        full_prompt = full_prompt[:_MAX_AGY_PROMPT_CHARS] + "\n...[上下文已安全截断]"

    # 1. Local Antigravity CLI (`agy.exe --print` — zero extra API cost, bounded to 2 concurrent calls)
    agy_bin = None if os.environ.get("PROBIGA_DISABLE_LOCAL_AGY", "").strip().lower() in {"1", "true", "yes"} else _resolve_agy_binary()
    if agy_bin:
        agy_model = (model or os.environ.get("PROBIGA_AGY_COPILOT_MODEL") or _DEFAULT_AGY_MODEL).strip()
        sem_wait = min(25.0, max(5.0, float(timeout_sec)))
        acquired = _AGY_SEMAPHORE.acquire(timeout=sem_wait)
        if not acquired:
            errors.append("AGY:BusySemaphore")
        else:
            try:
                cp = subprocess.run(
                    [
                        agy_bin,
                        "--print",
                        full_prompt,
                        "--model",
                        agy_model,
                        "--disable-slash-commands",
                        "--output-format",
                        "text",
                        "--print-timeout",
                        f"{max(15, int(timeout_sec))}s",
                    ],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=max(20, int(timeout_sec) + 8),
                    check=False,
                )
                out_txt = str(cp.stdout or "").strip()
                if cp.returncode == 0 and out_txt:
                    return out_txt, "antigravity", agy_model
                err_snip = (str(cp.stderr or "").strip() or f"exit={cp.returncode}")[:80]
                errors.append(f"AGY:{err_snip}")
            except Exception as exc:
                errors.append(f"AGY:{type(exc).__name__}")
            finally:
                _AGY_SEMAPHORE.release()

    # 2. Direct Gemini API SDK (when configured & reachable; _allow_local_agy=False breaks mutual recursion)
    if allow_remote_fallback and is_gemini_configured():
        try:
            res = generate_text(
                prompt,
                system_instruction=system_instruction or None,
                store=False,
                model=model,
                timeout_seconds=max(12, int(timeout_sec)),
                _allow_local_agy=False,
            )
            txt = str(res.get("text") or "").strip()
            if txt:
                return txt, "gemini", str(res.get("model") or "gemini-4-hydrogen")
        except Exception as exc:
            errors.append(f"Gemini:{type(exc).__name__}")

    # 3. DeepSeek OpenAI-compatible API
    ds_key, _ds_model_cfg = _resolve_deepseek_creds()
    if allow_remote_fallback and not model and ds_key:
        try:
            txt, ds_model = _call_deepseek_chat(
                prompt,
                system_instruction=system_instruction,
                timeout_sec=max(12.0, float(timeout_sec)),
                max_tokens=max_tokens,
            )
            return txt, "deepseek", ds_model
        except Exception as exc:
            code = getattr(exc, "code", None)
            errors.append(f"DeepSeek:HTTP{code}" if code else f"DeepSeek:{type(exc).__name__}")

    raise RuntimeError(" / ".join(errors) if errors else "no_llm_provider")

_SYSTEM_PROMPT = (
    "你是 ProBigA 的 A 股实战交易参谋。只基于提供的真实盘面、主线资金、候选池、快讯与实盘持仓数据作答，"
    "严禁编造任何未提供的价格、涨幅、消息或代码。语气直接、讲人话、不打官腔、不写免责套话。"
    "严格按以下 4 行短句输出（总字数控制在 260 字以内，每行以对应方括号开头）：\n"
    "【当下定性】一句话点透此刻盘面处于什么阶段、资金往哪流、节奏该攻还是该守。\n"
    "【机会与节奏】针对主线/候选池给出活的介入节奏（如 09:26 红开确认、分时回踩承接、哪些大涨票禁追）。\n"
    "【持仓处理】逐只明确当前实盘持仓怎么处理（沿5日线拿、反抽减仓还是严守硬止损，绝不死扛）。\n"
    "【风控红线】今天最容易踩坑的一条纪律提醒。"
)


def _now_cn() -> datetime:
    return datetime.now(_CN_TZ)


def _compact_context(cockpit: Mapping[str, Any]) -> tuple[dict[str, Any], str, bool]:
    pulse = cockpit.get("live_intraday_pulse") if isinstance(cockpit.get("live_intraday_pulse"), Mapping) else {}
    is_live = bool(pulse.get("active"))
    td = str(pulse.get("trade_date") if is_live else (cockpit.get("close_trade_date") or cockpit.get("trade_date") or ""))[:10]
    mk = cockpit.get("market") if isinstance(cockpit.get("market"), Mapping) else {}
    dec = cockpit.get("decision") if isinstance(cockpit.get("decision"), Mapping) else {}
    radar = cockpit.get("mainline_radar") if isinstance(cockpit.get("mainline_radar"), Mapping) else {}
    hg = cockpit.get("holdings_guard") if isinstance(cockpit.get("holdings_guard"), Mapping) else {}
    pb = cockpit.get("playbooks") if isinstance(cockpit.get("playbooks"), Mapping) else {}

    cands = []
    for x in (pb.get("dragons") or []) + (pb.get("pullbacks") or []):
        if isinstance(x, Mapping):
            vp = x.get("verified_plan") if isinstance(x.get("verified_plan"), Mapping) else {}
            dn = x.get("drive_nature") if isinstance(x.get("drive_nature"), Mapping) else {}
            cands.append({
                "code": x.get("stock_code"),
                "name": x.get("stock_name"),
                "ind": x.get("industry"),
                "track": vp.get("strategy_label") or x.get("role"),
                "tier": vp.get("tier_badge") or x.get("tier_badge") or "",
                "weight_pct": vp.get("weight_pct"),
                "drive": f"{dn.get('label', '')}({dn.get('reason', '')})" if dn.get("label") else "",
                "px": x.get("live_price") if x.get("live_price") is not None else x.get("close"),
                "chg": x.get("live_change_pct") if x.get("live_change_pct") is not None else x.get("change_pct"),
                "auction": x.get("auction_status") or "待确认",
                "stop": vp.get("stop_price") or x.get("hard_stop_price"),
            })
    if is_live and not cands:
        for w in (pulse.get("watch_candidates") or [])[:5]:
            if isinstance(w, Mapping):
                cands.append({
                    "code": w.get("stock_code"),
                    "name": w.get("stock_name"),
                    "ind": w.get("industry"),
                    "track": "盘中雷达主线观察",
                    "px": w.get("live_price"),
                    "chg": w.get("live_change_pct"),
                    "cf5_yi": w.get("cf5_yi"),
                    "tag": w.get("watch_tag"),
                })

    holdings = []
    for h in (hg.get("items") or []):
        if isinstance(h, Mapping) and h.get("source") != "PAPER_V2":
            dn_h = h.get("drive_nature") if isinstance(h.get("drive_nature"), Mapping) else {}
            holdings.append({
                "code": h.get("stock_code"),
                "name": h.get("stock_name"),
                "px": h.get("close"),
                "chg": h.get("change_pct"),
                "cost": h.get("cost_price"),
                "pnl": h.get("pnl_pct"),
                "ma5": h.get("ma5"),
                "ma10": h.get("ma10"),
                "drive": f"{dn_h.get('label', '')}({dn_h.get('reason', '')})" if dn_h.get("label") else "",
                "label": h.get("label"),
            })

    ctx: dict[str, Any] = {
        "trade_date": td,
        "session": "INTRADAY_LIVE" if is_live else "POST_CLOSE",
        "decision_headline": dec.get("headline") or mk.get("headline") or "",
        "eod_market": {
            "up_pct": mk.get("breadth_pct"),
            "amt_yi": mk.get("total_amount_yi"),
            "zt": mk.get("limit_up"),
            "dt": mk.get("limit_down"),
        },
        "live_pulse": (
            {
                "time": str(pulse.get("observed_at") or "")[11:16],
                "regime": pulse.get("regime_label"),
                "up_pct": (pulse.get("metrics") or {}).get("up_pct"),
                "rebound_from_low": (pulse.get("metrics") or {}).get("rebound_from_low_pct"),
                "est_amt_yi": (pulse.get("metrics") or {}).get("est_full_day_amount_yi"),
                "vs_prev_pct": (pulse.get("metrics") or {}).get("amount_vs_prev_pct"),
                "top_sectors": [
                    f"{s.get('name')}({float(s.get('return_pct') or 0.0):+.1f}%/{float(s.get('breadth_pct') or 0.0):.0f}%红)"
                    for s in (pulse.get("top_sectors") or [])[:3]
                ],
                "benchmarks": [
                    f"{b.get('name')}({float(b.get('change_pct') or 0.0):+.2f}%)"
                    for b in (pulse.get("benchmarks") or [])[:4]
                ],
            }
            if is_live
            else None
        ),
        "radar_sectors": [s.get("industry") for s in (radar.get("sectors") or [])[:3]],
        "radar_clusters": [
            f"{hc.get('concept_name')}({hc.get('zt_count')}板/{hc.get('inflow_yi')}亿)"
            for hc in (radar.get("hot_clusters") or [])[:3]
        ],
        "news": [n.get("title") for n in (radar.get("domestic_news_highlights") or [])[:3]],
        "candidates": cands[:6],
        "holdings": holdings[:6],
    }

    # Coarse signature so minor 0.1% tick jitter doesn't constantly re-call Gemini
    sig_src = {
        "td": td,
        "session": ctx["session"],
        "dec": ctx["decision_headline"],
        "regime": (ctx["live_pulse"] or {}).get("regime") if is_live else "",
        "up_bucket": int(round(float(((ctx["live_pulse"] or {}).get("up_pct") or 0) / 8.0))) if is_live else 0,
        "cands": [c.get("code") for c in cands[:5]],
        "holds": [(h.get("code"), int(round(float(h.get("pnl") or 0) / 2.0))) for h in holdings[:5]],
    }
    sig = hashlib.sha1(json.dumps(sig_src, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()[:12]
    return ctx, sig, is_live


def _deterministic_brief(ctx: Mapping[str, Any]) -> str:
    lp = ctx.get("live_pulse")
    eod = ctx.get("eod_market") or {}
    cands = ctx.get("candidates") or []
    holds = ctx.get("holdings") or []
    r_secs = ctx.get("radar_sectors") or []
    r_cl = ctx.get("radar_clusters") or []

    if isinstance(lp, Mapping):
        line1 = (
            f"【当下定性】实盘 {lp.get('time','')} {lp.get('regime','震荡')}，"
            f"红盘 {lp.get('up_pct','—')}%（较早盘低点反弹 +{lp.get('rebound_from_low',0)}%），"
            f"领涨：{'、'.join(lp.get('top_sectors') or ['轮动'])}。"
        )
    else:
        ml_txt = "、".join(r_secs or r_cl) or "无明显主线"
        line1 = (
            f"【当下定性】收盘红盘 {eod.get('up_pct','—')}%（涨停 {eod.get('zt','—')} / 跌停 {eod.get('dt','—')} / "
            f"成交 {eod.get('amt_yi','—')}亿），大资金主线方向：{ml_txt}。"
        )

    if cands:
        names = "、".join(f"{c.get('name')}({c.get('tier') or c.get('ind') or ''})" for c in cands[:4])
        line2 = (
            f"【机会与节奏】5万纯股最多2只已锁定 {names}；"
            "🔥 S级重拳出击优先≤60%(3万·5日净流≥8%+1分钟主动领涨·主线需09:26红开50%~85%确认·-5%硬止损/+7.5%卖一半提保本)，"
            "⚡ A级首阴低吸小仓解痒≤20%(1万·严禁亏损补仓·平/低开[-3%,+1%]·-4%止损/+7%止盈/T+1 10:30弱切/T+2 14:50清)。"
        )
    else:
        line2 = "【机会与节奏】当前暂无🔥 S级重拳信号且⚡ A级首阴低吸情绪门未开，5万纯股管住手留现金等待确定性机会。"

    if holds:
        h_parts = []
        for h in holds[:3]:
            pnl = float(h.get("pnl") or 0.0)
            act = (
                "破-5%红线优先减仓止损、绝不补仓"
                if pnl <= -5.0
                else ("达+7.5%先卖一半提保本、余仓沿MA5/MA10拿主升" if pnl >= 7.5 else ("浮盈守5日线锁仓" if pnl >= 2.0 else "紧盯5/10日线承接"))
            )
            h_parts.append(f"{h.get('name')}({pnl:+.1f}%，{act})")
        line3 = "【持仓处理】" + "；".join(h_parts) + "。"
    else:
        line3 = "【持仓处理】当前无实盘个股持仓，轻装等待确定性买点即可。"

    line4 = "【风控红线】单票硬止损 -5.0% 绝不手软（总账户回撤≥12%硬熔断停手）、严禁浮亏补仓摊平，且不追已经涨停或日内大涨 ≥7% 的情绪高潮票。"
    return "\n".join((line1, line2, line3, line4))


def _call_deepseek_chat(
    prompt: str,
    *,
    system_instruction: str = "",
    timeout_sec: float = 12.0,
    max_tokens: int = 1200,
) -> tuple[str, str]:
    import urllib.request

    api_key, model = _resolve_deepseek_creds()
    if not api_key:
        raise RuntimeError("DEEPSEEK_API_KEY not configured")
    messages = []
    if str(system_instruction or "").strip():
        messages.append({"role": "system", "content": str(system_instruction).strip()})
    messages.append({"role": "user", "content": prompt})
    payload = json.dumps(
        {
            "model": model,
            "messages": messages,
            "max_tokens": max(256, int(max_tokens)),
            "temperature": 0.25,
        },
        ensure_ascii=False,
    ).encode("utf-8")
    req = urllib.request.Request(
        "https://api.deepseek.com/chat/completions",
        method="POST",
        headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
        data=payload,
    )
    with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
        data = json.loads(resp.read().decode("utf-8", errors="replace"))
    txt = str(((data.get("choices") or [{}])[0].get("message") or {}).get("content") or "").strip()
    if not txt:
        raise RuntimeError("empty deepseek copilot response")
    return txt, str(data.get("model") or "deepseek-chat")


def _call_gemini_and_persist(engine: Engine, ctx: dict[str, Any], sig: str, is_live: bool) -> dict[str, Any]:
    from server.engine.market_truth import _kv_write

    now_str = _now_cn().strftime("%Y-%m-%d %H:%M:%S")
    td = str(ctx.get("trade_date") or "")
    prompt = "以下是 ProBigA 当前已核验的真实盘面与账户数据 JSON，请给出 4 行实战交易参谋意见：\n" + json.dumps(
        ctx, ensure_ascii=False
    )
    txt, source, model = generate_local_llm_text(
        prompt,
        system_instruction=_SYSTEM_PROMPT,
        timeout_sec=32,
    )
    doc = {
        "status": "READY",
        "source": source,
        "model": model,
        "trade_date": td,
        "sig": sig,
        "is_live": is_live,
        "generated_at": now_str,
        "ts": time.time(),
        "text": txt,
    }
    with _LOCK:
        _MEM_CACHE[td] = doc
    try:
        _kv_write(engine, _COPILOT_KV_KEY, doc, updated_by="ai_copilot")
    except Exception as exc:
        _LOG.debug("ai_copilot kv write skipped: %s", type(exc).__name__)
    return doc


def get_ai_trading_copilot(
    engine: Engine,
    cockpit: Mapping[str, Any],
    *,
    force_refresh: bool = False,
    allow_async_llm: bool = True,
) -> dict[str, Any]:
    """Return grounded AI trading copilot brief (<2ms cached; live Gemini on demand or async background)."""
    from server.common.gemini_api import is_gemini_configured
    from server.engine.market_truth import _kv_read

    ctx, sig, is_live = _compact_context(cockpit)
    td = str(ctx.get("trade_date") or "")
    ttl = _INTRADAY_TTL_SEC if is_live else _EOD_TTL_SEC
    now_ts = time.time()

    if force_refresh:
        try:
            return _call_gemini_and_persist(engine, ctx, sig, is_live)
        except Exception as exc:
            err_msg = str(exc) or type(exc).__name__
            _LOG.warning("ai_copilot live refresh fallback: %s", err_msg)
            return {
                "status": "READY",
                "source": "deterministic_fallback",
                "model": "rule-synthesis",
                "trade_date": td,
                "sig": sig,
                "is_live": is_live,
                "generated_at": _now_cn().strftime("%Y-%m-%d %H:%M:%S"),
                "ts": now_ts,
                "text": _deterministic_brief(ctx),
                "note": f"远程大模型暂不可用({err_msg})，已自动切实时数据速判",
            }

    # 1. Check in-memory cache
    with _LOCK:
        hit = _MEM_CACHE.get(td)
    if hit and hit.get("sig") == sig and (now_ts - float(hit.get("ts") or 0)) < ttl:
        return dict(hit)

    # 2. Check persisted MySQL KV cache
    try:
        db_hit = _kv_read(engine, _COPILOT_KV_KEY)
        if (
            isinstance(db_hit, dict)
            and db_hit.get("trade_date") == td
            and db_hit.get("sig") == sig
            and (now_ts - float(db_hit.get("ts") or 0)) < ttl
            and db_hit.get("text")
        ):
            with _LOCK:
                _MEM_CACHE[td] = db_hit
            return dict(db_hit)
    except Exception:
        pass

    # 3. Return instant deterministic synthesis immediately + trigger non-blocking LLM refresh in background
    global _BG_FAIL_UNTIL
    ds_key_bg, _ = _resolve_deepseek_creds()
    has_llm = is_local_agy_available() or is_gemini_configured() or bool(ds_key_bg)
    can_bg = bool(allow_async_llm and has_llm and now_ts >= _BG_FAIL_UNTIL)
    if can_bg:
        inflight_key = f"{td}:{sig}"
        should_spawn = False
        with _LOCK:
            if inflight_key not in _INFLIGHT:
                _INFLIGHT.add(inflight_key)
                should_spawn = True
        if should_spawn:
            def _bg():
                global _BG_FAIL_UNTIL
                try:
                    _call_gemini_and_persist(engine, ctx, sig, is_live)
                except Exception as exc:
                    _BG_FAIL_UNTIL = time.time() + 300.0
                    _LOG.debug("ai_copilot background refresh skipped: %s", type(exc).__name__)
                finally:
                    with _LOCK:
                        _INFLIGHT.discard(inflight_key)
            threading.Thread(target=_bg, daemon=True).start()

    # If an older brief for today exists (different sig), keep deterministic fresh text + note updating
    return {
        "status": "READY",
        "source": "deterministic",
        "model": "rule-synthesis",
        "trade_date": td,
        "sig": sig,
        "is_live": is_live,
        "generated_at": _now_cn().strftime("%Y-%m-%d %H:%M:%S"),
        "ts": now_ts,
        "text": _deterministic_brief(ctx),
        "refreshing_llm": can_bg,
    }
