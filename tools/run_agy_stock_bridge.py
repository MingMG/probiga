# -*- coding: utf-8 -*-
"""Poll ProBigA stock/general Q&A jobs and answer via local Antigravity CLI (agy).

Runs on the user's Windows host using their signed-in Antigravity CLI session.
Never touches the background ``research`` channel or QMT processes.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import threading
import time
from typing import Any
from urllib.parse import quote

import httpx

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.env_config import load_project_env  # noqa: E402
from tools.run_codex_web_bridge import WorkerLock  # noqa: E402

CST = timezone(timedelta(hours=8))
SOURCE_AGY = "antigravity_agy"
SOURCE_LABEL_AGY = "Antigravity"
RESET_MARKERS = ("[新对话]", "重开新对话", "重置会话")

logger = logging.getLogger("probiga.agy_stock_bridge")


class AgyBridgeError(RuntimeError):
    """Terminal error for one agy CLI invocation."""


def _configure_logging(state_dir: Path, verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    root_logger = logging.getLogger()
    root_logger.setLevel(level)
    if not root_logger.handlers:
        stream = logging.StreamHandler()
        stream.setFormatter(formatter)
        root_logger.addHandler(stream)
    log_path = state_dir / "agy_stock_bridge.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    if not any(isinstance(h, RotatingFileHandler) for h in root_logger.handlers):
        fh = RotatingFileHandler(log_path, maxBytes=2_000_000, backupCount=3, encoding="utf-8")
        fh.setFormatter(formatter)
        root_logger.addHandler(fh)


def find_agy_executable() -> Path:
    configured = os.environ.get("PROBIGA_AGY_EXE", "").strip()
    if configured:
        path = Path(configured).expanduser().resolve()
        if path.is_file():
            return path
        raise AgyBridgeError(f"Configured PROBIGA_AGY_EXE does not exist: {path}")

    local_app_data = Path(os.environ.get("LOCALAPPDATA", ""))
    default_win = local_app_data / "agy" / "bin" / "agy.exe"
    if default_win.is_file():
        return default_win

    fallback = shutil.which("agy.exe") or shutil.which("agy")
    if fallback:
        return Path(fallback)
    raise AgyBridgeError("Antigravity CLI (agy.exe) was not found")


def _format_stock_context(ctx: dict[str, Any] | None) -> str:
    if not isinstance(ctx, dict):
        return ""
    lines: list[str] = []
    code = ctx.get("stock_code")
    name = ctx.get("stock_name")
    generated_at = ctx.get("generated_at") or ""
    if code:
        lines.append(f"【ProBigA 系统实时事实包｜标的：{name or code}（{code}）｜抓取时间：{generated_at}】")
    else:
        lines.append(f"【ProBigA 系统实时事实包｜抓取时间：{generated_at}】")

    mkt = ctx.get("market_overview")
    if isinstance(mkt, dict):
        lines.append(
            f"- 大盘环境（{mkt.get('trade_date')}）：涨 {mkt.get('up_cnt')} / 跌 {mkt.get('down_cnt')}（总 {mkt.get('total')}），两市成交 {mkt.get('total_amount_yi')} 亿元"
        )

    indices = ctx.get("indices") or []
    if indices:
        idx_parts = [
            f"{i.get('name')} {i.get('price')} ({'+' if (i.get('change_pct') or 0) > 0 else ''}{i.get('change_pct')}%)"
            for i in indices if isinstance(i, dict)
        ]
        if idx_parts:
            idx_date = str(indices[0].get("as_of") or "")
            lines.append(f"- 主要指数（{idx_date}）：" + "；".join(idx_parts))

    holdings = ctx.get("portfolio_holdings") or []
    if holdings:
        lines.append("- 用户实盘全部持仓（含最新价/成本/盈亏/做T预警）：")
        for h in holdings:
            if not isinstance(h, dict):
                continue
            parts = [
                f"  · {h.get('short_name') or h.get('stock_code')}({h.get('stock_code')}): "
                f"持仓 {h.get('shares')} 股，成本 {h.get('cost_price')} 元，现价 {h.get('price')} 元（{h.get('change_pct')}%）"
            ]
            if h.get("vwap") is not None:
                parts.append(f"分时均价(黄线) {h.get('vwap')} 元")
            if h.get("pnl_pct") is not None:
                parts.append(f"浮盈亏 {h.get('pnl_pct')}%（{h.get('pnl_amount')} 元）")
            if h.get("quote_date"):
                parts.append(f"行情截至 {h.get('quote_date')}")
            t0 = h.get("t0_alert") if isinstance(h.get("t0_alert"), dict) else {}
            if t0.get("triggered"):
                parts.append(f"【做T预警：{t0.get('advice_short')}·{t0.get('pattern_label')}】{t0.get('reason')}")
                if t0.get("buyback_note"):
                    parts.append(f"做T参考：{t0.get('buyback_note')}")
            if h.get("notes"):
                parts.append(f"备注：{h.get('notes')}")
            lines.append("；".join(parts))

    sim_acc = ctx.get("mirror_sim_account")
    if isinstance(sim_acc, dict):
        sim_pos = sim_acc.get("positions") or []
        pos_desc = [
            f"{p.get('stock_name') or p.get('stock_code')}({p.get('stock_code')}) {p.get('shares')}股 成本{p.get('cost_price')} 现价{p.get('price')} 盈亏{p.get('pnl_pct')}%"
            + (f" [{p.get('rule')}]" if p.get("rule") else "")
            for p in sim_pos if isinstance(p, dict)
        ]
        lines.append(
            f"- 镜像模拟挑战账户：可用现金 {sim_acc.get('cash')} 元"
            + (f"；持仓：{'；'.join(pos_desc)}" if pos_desc else "；当前空仓")
        )

    watchlist = ctx.get("watchlist") or []
    if watchlist and not code:
        w_parts = [
            f"{w.get('short_name') or w.get('stock_code')}({w.get('stock_code')}) {w.get('price')}({w.get('change_pct')}%)"
            for w in watchlist[:8] if isinstance(w, dict)
        ]
        if w_parts:
            lines.append("- 关注自选股：" + "；".join(w_parts))

    review = ctx.get("daily_review")
    if isinstance(review, dict) and review.get("summary"):
        lines.append(f"- 最新盘后量化复盘摘要（{review.get('review_date')}｜来源 {review.get('source')}）：\n{review.get('summary')}")

    quote = ctx.get("quote")
    if isinstance(quote, dict):
        lines.append(
            f"- 最新行情（{quote.get('snapshot_at')}，来源 {quote.get('data_source')}）："
            f"现价 {quote.get('price')} 元，涨跌幅 {quote.get('change_pct')}%，分时均价(黄线) {quote.get('vwap')} 元，"
            f"成交额 {quote.get('amount_yi')} 亿元，成交量 {quote.get('volume_lots')} 手"
        )

    concepts = ctx.get("concepts") or []
    if concepts:
        lines.append("- 所属行业/概念：" + "、".join(str(c) for c in concepts))

    holding = ctx.get("user_holding")
    if isinstance(holding, dict):
        lines.append(
            f"- 用户实盘记录持仓：{holding.get('shares')} 股，成本 {holding.get('cost_price')} 元"
            + (f"，备注：{holding.get('notes')}" if holding.get("notes") else "")
        )

    sim = ctx.get("mirror_sim")
    if isinstance(sim, dict):
        lines.append(
            f"- 镜像模拟挑战持仓：{sim.get('shares')} 股，成本 {sim.get('cost_price')} 元，账户现金 {sim.get('cash')} 元"
            + (f"，既定规则：{sim.get('rule')}" if sim.get("rule") else "")
        )

    klines = ctx.get("daily_kline") or []
    if klines:
        lines.append("- 近10日日线（日期｜开/高/低/收｜涨跌幅｜成交额亿）：")
        for r in klines[-10:]:
            lines.append(
                f"  {r.get('trade_date')} | {r.get('open')}/{r.get('high')}/{r.get('low')}/{r.get('close')} | {r.get('change_pct')}% | {r.get('amount_yi')}亿"
            )

    flows = ctx.get("capital_flow") or []
    if flows:
        lines.append("- 近5日主力资金流（万元）：")
        for r in flows[-5:]:
            lines.append(
                f"  {r.get('trade_date')} | 主力净流入 {r.get('main_net_wan')}万（超大单 {r.get('super_large_wan')}万 / 大单 {r.get('large_wan')}万）"
            )

    notices = ctx.get("notices") or []
    if notices:
        lines.append("- 近期公告：")
        for n in notices[:5]:
            lines.append(f"  [{n.get('notice_date')}] {n.get('title')}")

    missing = ctx.get("missing_sections") or []
    if missing:
        lines.append("- 系统暂缺字段（请勿编造，缺项直接说明）：" + ", ".join(str(m) for m in missing))

    return "\n".join(lines)


def build_agy_prompt(
    *,
    channel: str,
    question: str,
    stock_context: dict[str, Any] | None,
    is_followup: bool,
) -> tuple[str, bool]:
    """Build the bounded prompt text and return (prompt, reset_requested)."""
    cleaned = str(question or "").strip()
    reset_requested = any(marker in cleaned for marker in RESET_MARKERS)
    for marker in RESET_MARKERS:
        cleaned = cleaned.replace(marker, "").strip()
    if not cleaned:
        cleaned = "请结合系统最新数据做预期与持仓分析。"

    facts_block = _format_stock_context(stock_context)
    container_rule = (
        "注意：这是 ProBigA 网页端问答转发的会话，你当前的运行目录只是临时隔离沙箱，本身不会存放持仓文件；"
        "切勿去磁盘找本地文件、切勿抱怨工作区目录为空、更切勿要求用户手动发送持仓明细——所有可用系统数据已在下方【ProBigA 系统实时事实包】中完整注入。"
    )

    if channel != "stock":
        if is_followup and not reset_requested:
            parts = [
                f"这是 ProBigA 通用投研与持仓问答的连续追问。{container_rule}\n"
                "请结合前文上下文与下方最新【ProBigA 系统实时事实包】直接务实回答（忽略此前因无事实包导致的缺数据提示；严禁编造缺失价格；不构成自动实盘下单指令）："
            ]
            if facts_block:
                parts.append(facts_block)
            parts.append(f"用户追问：{cleaned}")
            return "\n\n".join(parts), False

        general_guide = (
            "你是 ProBigA 系统内嵌的投研与交易通用助手，正在网页端与交易员直接对话。\n"
            f"{container_rule}\n"
            "严格遵守以下规则：\n"
            "1. 如果用户问及明日/盘中看法、大盘环境、复盘思路或个人持仓/模拟盘如何处理，必须逐只引用下方【ProBigA 系统实时事实包】中的指数、复盘摘要、实盘持仓成本/现价/分时黄线/浮盈亏与做T回落预警及模拟盘规则，给出明确情景推演与分档应对建议；未提供的数字如实标注缺失，严禁编造或反问用户提供持仓。\n"
            "2. 如果用户问的是与行情持仓无关的技术方案、概念或产品对比问题，则按通用助手严谨清晰解答即可。\n"
            "3. 明确区分客观系统事实与推演判断；研究参考不构成自动实盘下单指令。"
        )
        parts = [general_guide]
        if facts_block:
            parts.append(facts_block)
        parts.append(f"用户问题：{cleaned}")
        return "\n\n".join(parts), reset_requested

    if is_followup and not reset_requested:
        parts = [
            f"这是同一只标的的连续追问。{container_rule}\n"
            "请结合前文上下文和下面最新系统快照，直接、务实地回答用户的追问（绝不编造缺失数据，不做自动实盘下单指令）："
        ]
        if facts_block:
            parts.append(facts_block)
        parts.append(f"用户追问：{cleaned}")
        return "\n\n".join(parts), False

    system_guide = (
        "你是 ProBigA 系统内嵌的 A 股个股与持仓预期推演助手，正在与交易员对话。\n"
        f"{container_rule}\n"
        "严格遵守以下规则：\n"
        "1. 优先使用下方【ProBigA 系统实时事实包】中的精确数据与时间戳；未提供的数据明确标注缺失，严禁编造价格、成交额、涨跌幅或财务数字。\n"
        "2. 回答务实直白，按以下 3 段组织（若用户问整体盘面与全部持仓，则先总览大盘与复盘再逐只拆解持仓）：\n"
        "   一、当前盘面与位置事实（现价、分时黄线、近期量价趋势、主力资金与公告/持仓及做T预警状态）\n"
        "   二、接下来预期情景推演（分高开/平开/低开或盘中分歧 3 种具体情景，给出关键支撑位、压力位、低吸/先卖做T/减仓/止损观察价位与盘口确认条件）\n"
        "   三、反方风险与失效条件（如果哪项条件破坏则推演失效）\n"
        "3. 明确区分客观事实与情景推演；仅供研究参考，不构成自动实盘下单指令。"
    )
    parts = [system_guide]
    if facts_block:
        parts.append(facts_block)
    parts.append(f"用户问题：{cleaned}")
    return "\n\n".join(parts), reset_requested


def thread_key_for_job(job: dict[str, Any], *, now_cst: datetime | None = None) -> str:
    today = (now_cst or datetime.now(CST)).strftime("%Y-%m-%d")
    channel = str(job.get("channel") or "stock")
    if channel != "stock":
        return f"general:{today}"
    ctx = job.get("stock_context") if isinstance(job.get("stock_context"), dict) else {}
    code = str(ctx.get("stock_code") or "").strip()
    return f"stock:{code or 'market'}:{today}"


class ThreadStore:
    """Persist per-stock daily Antigravity conversation IDs."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self) -> dict[str, str]:
        if not self.path.is_file():
            return {}
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            return {str(k): str(v) for k, v in data.items() if isinstance(k, str) and isinstance(v, str)}
        except Exception:
            return {}

    def save(self, mapping: dict[str, str]) -> None:
        # Keep only the latest 200 keys so the JSON stays tiny.
        trimmed = dict(list(mapping.items())[-200:])
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(trimmed, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.path)

    def get(self, key: str) -> str | None:
        return self.load().get(key)

    def set(self, key: str, conversation_id: str) -> None:
        data = self.load()
        data[key] = conversation_id
        self.save(data)

    def delete(self, key: str) -> None:
        data = self.load()
        if key in data:
            data.pop(key, None)
            self.save(data)


class AgyCliProvider:
    def __init__(
        self,
        *,
        workspace_dir: Path,
        timeout_seconds: int = 180,
        executable: Path | None = None,
        model: str = "",
    ) -> None:
        self.workspace_dir = workspace_dir
        self.workspace_dir.mkdir(parents=True, exist_ok=True)
        self.timeout_seconds = max(30, int(timeout_seconds))
        self.executable = executable or find_agy_executable()
        self.model = model.strip()

    def _run_once(self, prompt: str, conversation_id: str | None) -> tuple[str, str | None]:
        cmd = [str(self.executable)]
        if conversation_id:
            cmd.extend(["--conversation", conversation_id])
        if self.model:
            cmd.extend(["--model", self.model])
        cmd.extend([
            "--output-format", "json",
            "--print-timeout", f"{self.timeout_seconds}s",
            "--disable-slash-commands",
            "-p", prompt,
        ])
        creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        try:
            proc = subprocess.run(
                cmd,
                cwd=str(self.workspace_dir),
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=self.timeout_seconds + 30,
                creationflags=creationflags,
            )
        except subprocess.TimeoutExpired as exc:
            raise AgyBridgeError(f"Antigravity CLI 在 {self.timeout_seconds}s 内未返回回答") from exc
        except OSError as exc:
            raise AgyBridgeError(f"无法启动 Antigravity CLI: {exc}") from exc

        stdout = (proc.stdout or "").strip()
        stderr = (proc.stderr or "").strip()
        payload: dict[str, Any] | None = None
        if stdout:
            # Find the last JSON object line in case stdout has stray notices.
            for line in reversed(stdout.splitlines()):
                line = line.strip()
                if line.startswith("{") and line.endswith("}"):
                    try:
                        parsed = json.loads(line)
                        if isinstance(parsed, dict):
                            payload = parsed
                            break
                    except json.JSONDecodeError:
                        continue
        if payload is None:
            detail = (stderr or stdout or f"exit={proc.returncode}")[:300]
            raise AgyBridgeError(f"Antigravity CLI 未返回有效 JSON: {detail}")
        if str(payload.get("status") or "").upper() != "SUCCESS":
            err = str(payload.get("error") or stderr or f"status={payload.get('status')}")[:300]
            raise AgyBridgeError(f"Antigravity CLI 执行失败: {err}")
        answer = str(payload.get("response") or "").strip()
        if not answer:
            raise AgyBridgeError("Antigravity CLI 返回了空回答")
        new_cid = str(payload.get("conversation_id") or "").strip() or None
        return answer, new_cid

    def ask(self, prompt: str, *, conversation_id: str | None = None) -> tuple[str, str | None]:
        if conversation_id:
            try:
                return self._run_once(prompt, conversation_id)
            except AgyBridgeError as exc:
                logger.warning("Resume conversation %s failed (%s); starting fresh thread", conversation_id, exc)
        return self._run_once(prompt, None)


class BridgeApiClient:
    def __init__(self, server_url: str, token: str, timeout_seconds: float = 20.0) -> None:
        self.base = server_url.rstrip("/")
        self.headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "X-ProBigA-AI-Bridge-Token": token,
        }
        self.client = httpx.Client(timeout=timeout_seconds, trust_env=False)

    def close(self) -> None:
        self.client.close()

    def claim(self, worker_id: str) -> dict[str, Any] | None:
        resp = self.client.post(
            f"{self.base}/api/ai-bridge/worker/claim",
            headers=self.headers,
            json={"worker_id": worker_id},
        )
        resp.raise_for_status()
        return (resp.json() or {}).get("job")

    def progress(self, request_id: str, worker_id: str) -> None:
        resp = self.client.post(
            f"{self.base}/api/ai-bridge/worker/{quote(request_id, safe='')}/progress",
            headers=self.headers,
            json={"worker_id": worker_id, "provider_attempt": SOURCE_AGY},
        )
        resp.raise_for_status()

    def complete(self, request_id: str, worker_id: str, answer: str) -> None:
        resp = self.client.post(
            f"{self.base}/api/ai-bridge/worker/{quote(request_id, safe='')}/complete",
            headers=self.headers,
            json={
                "worker_id": worker_id,
                "status": "completed",
                "answer": answer,
                "source": SOURCE_AGY,
                "source_label": SOURCE_LABEL_AGY,
            },
        )
        resp.raise_for_status()

    def fail(self, request_id: str, worker_id: str, error_message: str) -> None:
        resp = self.client.post(
            f"{self.base}/api/ai-bridge/worker/{quote(request_id, safe='')}/complete",
            headers=self.headers,
            json={
                "worker_id": worker_id,
                "status": "failed",
                "error_message": str(error_message or "Antigravity CLI 执行失败")[:950],
            },
        )
        resp.raise_for_status()


def process_one_job(
    api: BridgeApiClient,
    provider: AgyCliProvider,
    threads: ThreadStore,
    *,
    job: dict[str, Any],
    worker_id: str,
    heartbeat_interval: float = 45.0,
) -> bool:
    request_id = str(job["request_id"])
    channel = str(job.get("channel") or "stock")
    question = str(job.get("question") or "")
    stock_context = job.get("stock_context") if isinstance(job.get("stock_context"), dict) else None
    key = thread_key_for_job(job)
    existing_cid = threads.get(key)
    prompt, reset_requested = build_agy_prompt(
        channel=channel,
        question=question,
        stock_context=stock_context,
        is_followup=bool(existing_cid),
    )
    if reset_requested:
        threads.delete(key)
        existing_cid = None

    api.progress(request_id, worker_id)

    stop_hb = threading.Event()

    def _heartbeat() -> None:
        while not stop_hb.wait(heartbeat_interval):
            try:
                api.progress(request_id, worker_id)
            except Exception as hb_exc:
                logger.warning("Lease heartbeat failed for %s: %s", request_id, hb_exc)

    hb_thread = threading.Thread(target=_heartbeat, daemon=True)
    hb_thread.start()
    try:
        answer, new_cid = provider.ask(prompt, conversation_id=existing_cid)
    except Exception as exc:
        logger.error("Job %s failed: %s", request_id, exc)
        api.fail(request_id, worker_id, str(exc))
        return False
    finally:
        stop_hb.set()
        hb_thread.join(timeout=2.0)

    if new_cid:
        threads.set(key, new_cid)
    api.complete(request_id, worker_id, answer)
    logger.info("Job %s completed via %s (key=%s, cid=%s, chars=%d)", request_id, SOURCE_AGY, key, new_cid, len(answer))
    return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-url", default="", help="ProBigA server origin, e.g. http://47.113.123.190")
    parser.add_argument("--state-dir", default="", help="Persistent state directory for lock, logs and thread IDs")
    parser.add_argument("--poll-seconds", type=float, default=3.0)
    parser.add_argument("--timeout-seconds", type=int, default=180)
    parser.add_argument("--model", default="", help="Optional Antigravity model ID override")
    parser.add_argument("--once", action="store_true", help="Claim at most one job and exit")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)

    env_path = ROOT / ".env"
    if env_path.is_file():
        load_project_env(env_path)
    else:
        load_project_env()

    state_dir = Path(
        args.state_dir
        or os.environ.get("PROBIGA_AGY_BRIDGE_STATE_DIR")
        or (Path(os.environ.get("LOCALAPPDATA", str(ROOT))) / "ProBigA" / "agy-stock-bridge")
    ).resolve()
    state_dir.mkdir(parents=True, exist_ok=True)
    _configure_logging(state_dir, verbose=args.verbose)

    token = os.environ.get("PROBIGA_AI_BRIDGE_TOKEN", "").strip()
    if not token:
        logger.error("PROBIGA_AI_BRIDGE_TOKEN is missing")
        return 2

    server_url = (
        args.server_url.strip()
        or os.environ.get("PROBIGA_AI_BRIDGE_SERVER_URL", "").strip()
        or (f"http://{os.environ['PROBIGA_REMOTE_SSH_HOST'].strip()}" if os.environ.get("PROBIGA_REMOTE_SSH_HOST") else "")
    )
    if not server_url:
        logger.error("Server URL is not configured (pass --server-url or set PROBIGA_AI_BRIDGE_SERVER_URL)")
        return 2

    worker_id = f"agy-stock-{socket.gethostname()}-{os.getpid()}"
    lock = WorkerLock(state_dir / "worker.lock")
    try:
        lock.acquire()
    except RuntimeError as exc:
        logger.warning("%s", exc)
        return 0

    threads = ThreadStore(state_dir / "threads.json")
    provider = AgyCliProvider(
        workspace_dir=state_dir / "workspace",
        timeout_seconds=args.timeout_seconds,
        model=args.model or os.environ.get("PROBIGA_AGY_MODEL", ""),
    )
    api = BridgeApiClient(server_url, token)
    logger.info("Antigravity stock bridge started worker_id=%s server=%s agy=%s", worker_id, server_url, provider.executable)

    try:
        while True:
            try:
                job = api.claim(worker_id)
            except Exception as exc:
                logger.warning("Claim poll failed: %s", exc)
                if args.once:
                    return 1
                time.sleep(max(3.0, args.poll_seconds))
                continue

            if job:
                process_one_job(api, provider, threads, job=job, worker_id=worker_id)
                if args.once:
                    return 0
                continue

            if args.once:
                logger.info("No queued stock/general jobs")
                return 0
            time.sleep(max(1.0, args.poll_seconds))
    except KeyboardInterrupt:
        logger.info("Antigravity stock bridge stopped by KeyboardInterrupt")
        return 0
    finally:
        api.close()
        lock.release()


if __name__ == "__main__":
    raise SystemExit(main())
