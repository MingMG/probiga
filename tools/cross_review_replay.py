"""Review a frozen replay with two independent CLI sessions, then cross-examine.

python tools/cross_review_replay.py replay.json --out review_dir
One directory per frozen input. Repeat the command to resume a terminal failure.
A COMPLETE receipt describes the review only. This tool never promotes a strategy.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools.run_agy_stock_bridge import find_agy_executable
from server.engine.selection_study import IDEAS, policies
from tools.run_codex_web_bridge import (
    CodexResearchProvider, ResearchTerminationUnconfirmed, WorkerLock, _research_checkpoint,
    _research_json, _sha256, _utc_iso,
)

STRATEGIES = ("W1", "W2", "W3", "W4", "W4_LOCK", "COMBO3", "COMBO4")
STUDY_NAMES = (*STRATEGIES, *policies())
COSTS = (25, 50, 100)
CHECKS = ("causality", "cash", "positions", "coverage", "out_of_sample")
GEMINI = "Gemini Neon (Medium)"
RULES = """历史模拟研究，5万元现金，最多同时持有两只。cost_bps 为往返滑点合计，另收手续费。
summary 为全区间。first40_summary、middle40_summary、recent_summary 如有，为末120个交易日依次三段各40日，分别另起5万元诊断，和全区间重叠，非独立样本外。每段期末仍有持仓时不可当作完整退出。
eligible_days 是各必需分支至少有一只有合格输入的证券的日期数，decision_days 为考察日数。即使二者相等也不代表全市场覆盖。覆盖不全时收益只代表可观察子集，未发生交易不得称为盈利。
09:26按当时信息定委托股数，09:31成交代理取分钟末价，封板逆向、超过10%成交量、超预算不成交。
日线使用历史市场事件时间，资金流和行业按可用时间。缺失日期不参加依赖相应特征的选股。
不得调用工具、读取文件、使用网络、访问既有聊天、建议实盘交易或声称稳定获利。
只依据提供的聚合数据，不能假称验证过逐笔记录。未通过的检查与缺失样本须明确保留。null 表示未知，不能据此声称盈利。
独立轮选出最关键的反证，交叉轮核对对方指定策略、滑点、风险和试验，并指出其反证能否成立。
独立轮 reply 填 BLIND。交叉轮 reply 填 SUPPORTED、REFUTED 或 UNRESOLVED，evidence 中回应 objection。
给出具体数字及可证伪的新假设和预先约定的判废条件，禁止事后挑参数。只输出符合 schema 的 JSON，
evidence、hypothesis 用中文各不超过180字。"""
FIELDS = {
    "reply": {"type": "string", "enum": ["BLIND", "SUPPORTED", "REFUTED", "UNRESOLVED"]},
    "strategy": {"type": "string", "enum": list(STUDY_NAMES)},
    "cost_bps": {"type": "integer", "enum": list(COSTS)},
    "risk": {"type": "string", "enum": ["TIMING", "EXECUTION", "CAPITAL", "COVERAGE",
                                         "SLIPPAGE", "DRAWDOWN", "SAMPLE_SIZE", "OVERFIT"]},
    "test": {"type": "string", "enum": ["TRUNCATE_FUTURE", "DELAY_FILL", "FREEZE_CASH",
                                         "LOCKED_EXIT", "DOUBLE_COST", "WALK_FORWARD", "DROP_BEST_TRADES"]},
    "evidence": {"type": "string"},
    "hypothesis": {"type": "string"},
}
SCHEMA = {"type": "object", "properties": FIELDS, "additionalProperties": False, "required": list(FIELDS)}
PEER_KEYS = ("strategy", "cost_bps", "risk", "test")


def _freeze(data):
    """Never interpolate caller-provided text, portfolio rows, identifiers or paths."""
    if data.get("mode") != "HISTORICAL_REPLAY":
        raise ValueError("historical replay required")
    checks = {k: data["checks"][k] for k in CHECKS}
    if any(type(v) is not bool for v in checks.values()):
        raise ValueError("non-boolean check")
    rows, seen = [], set()
    expected = STUDY_NAMES if "history_from" in data.get("request", {}) else STRATEGIES
    failures = [k for k, passed in checks.items() if not passed]
    for source in data["summary"]:
        row = {k: source[k] for k in ("strategy", "cost_bps", "trades", "return_pct",
                                      "max_drawdown_pct", "open_positions", "missing")}
        pair = row["strategy"], row["cost_bps"]
        if (pair[0] not in expected or type(pair[1]) is not int or pair[1] not in COSTS or pair in seen):
            raise ValueError("unknown or duplicate scenario")
        seen.add(pair)
        for k in ("trades", "open_positions", "missing"):
            if type(row[k]) is not int or not 0 <= row[k] <= 10_000_000:
                raise ValueError("invalid count")
        for k in ("return_pct", "max_drawdown_pct"):
            if row[k] is not None and (type(row[k]) not in (int, float) or not math.isfinite(row[k])):
                raise ValueError("invalid percentage")
        if "eligible_days" in source or "decision_days" in source:
            for k in ("eligible_days", "decision_days"):
                if type(source[k]) is not int or not 0 <= source[k] <= 366:
                    raise ValueError("invalid coverage")
                row[k] = source[k]
            if row["eligible_days"] > row["decision_days"]:
                raise ValueError("inconsistent coverage")
        ret, dd = row["return_pct"], row["max_drawdown_pct"]
        flags = {
            "accounting": row["open_positions"] > 2 or (dd is not None and abs(dd) > 100)
            or (ret is not None and ret < -100),
            "missing": row["missing"], "open_positions": row["open_positions"],
            "no_trades": not row["trades"], "unknown_performance": ret is None or dd is None,
            "nonpositive_return": ret is not None and ret <= 0,
        }
        failures.extend(f"{pair[0]}@{pair[1]}:{k}" for k, hit in flags.items() if hit)
        rows.append(row)
    if not rows:
        raise ValueError("empty summary")
    if len(seen) != len(expected) * len(COSTS):
        failures.append("incomplete_grid")
    return {"summary": rows, "checks": checks, "observations": failures}


def _validate(answer, evidence, phase):
    if not isinstance(answer, dict) or answer.keys() != FIELDS.keys():
        raise ValueError("bad response fields")
    for key, spec in FIELDS.items():
        value = answer[key]
        if spec["type"] == "string" and (not isinstance(value, str) or not value.strip() or len(value) > 800):
            raise ValueError("invalid response text")
        if "enum" in spec and value not in spec["enum"]:
            raise ValueError("invalid response category")
    if type(answer["cost_bps"]) is not int or not any(
            all(row[key] == answer[key] for key in ("strategy", "cost_bps")) for row in evidence["summary"]):
        raise ValueError("review cited an absent scenario")
    if (answer["reply"] == "BLIND") != (phase == "blind"):
        raise ValueError("wrong round")


def _cli_environment(env):
    allowed = {"SYSTEMROOT", "WINDIR", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "TEMP", "TMP",
               "HOME", "PATH", "PATHEXT", "HOMEDRIVE", "HOMEPATH", "COMSPEC", "LANG", "CODEX_HOME",
               "HTTPS_PROXY", "PROGRAMDATA", "USERNAME", "PROGRAMFILES", "PROGRAMFILES(X86)"}
    return {k:v for k,v in env.items() if k.upper() in allowed}


class _Reviewer(CodexResearchProvider):
    @staticmethod
    def environment_with_route():
        env, route = CodexResearchProvider.environment_with_route()
        return _cli_environment(env), route

    @staticmethod
    def environment():
        return _cli_environment(CodexResearchProvider.environment())


def _ask(provider, prompt, timeout):
    # The CLIs get an empty workspace, never the research directory or trading configuration.
    with TemporaryDirectory(prefix="replay-audit-") as tmp:
        directory = Path(tmp)
        if provider == "codex":
            payload = {"messages": [{"role": "user", "content": prompt}], "response_schema": SCHEMA,
                       "deadline_at": (datetime.now(timezone.utc) + timedelta(seconds=timeout)).isoformat(),
                       "request_id": "review-" + _sha256(prompt.encode())[:24],
                       "input_sha256": _sha256(prompt.encode()), "rules_sha256": _sha256(RULES.encode())}
            result = _Reviewer(timeout).ask(payload, directory, threading.Event())
            return result["raw_response"], result["provider_receipt"]
        proc = subprocess.run(
            [str(find_agy_executable()), "--mode", "plan", "--sandbox", "--disable-slash-commands",
             "--model", GEMINI, "--json-schema", _research_json(SCHEMA).decode(),
             "--output-format", "json", "--print-timeout", f"{timeout - 5}s", "--print", prompt],
            cwd=directory, capture_output=True, timeout=timeout, env=_cli_environment(os.environ),
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        if proc.returncode or len(proc.stdout) > 100_000:
            raise RuntimeError(f"agy exit={proc.returncode} or excess output")
        message = json.loads(proc.stdout)
        if message.get("status") != "SUCCESS" or message.get("num_turns") != 1:
            raise RuntimeError("agy failed or used extra turns")
        raw = message["response"]
        if isinstance(raw, dict):
            raw = _research_json(raw).decode()
        return raw, {"requested_model": GEMINI, "model": message.get("model", "UNKNOWN"),
                     "session_id": message.get("conversation_id", "UNKNOWN"), "raw_sha256": _sha256(raw.encode())}


def _compact_study(evidence, historical):
    # Keep the argument under Windows' process limit. Only allow-listed
    # identifiers and validated numerical evidence may enter either CLI.
    fields = ["strategy","cost_bps","trades","return_pct","max_drawdown_pct",
              "missing","open_positions","eligible_days","decision_days"]
    compact = {"checks":evidence["checks"],"columns":fields}
    for key in ("summary","first40_summary","middle40_summary","recent_summary"):
        if key in evidence:
            compact[key] = [[row[k] for k in fields] for row in evidence[key]]
    years = {}
    for year, rows in historical.items():
        if len(year)!=4 or not year.isascii() or not year.isdigit():
            raise ValueError("invalid close study year")
        values = []
        for item in rows:
            if item["strategy"] not in IDEAS or item["cost_bps"] not in COSTS:
                raise ValueError("invalid daily scenario")
            vals = [item[k] for k in ("cost_bps","trades","return_pct","max_close_drawdown_pct",
                                       "missing","open_positions")]
            if any(v is not None and (type(v) not in (int,float) or not math.isfinite(v)) for v in vals):
                raise ValueError("invalid daily value")
            values.append([item["strategy"], *vals])
        years[year] = values
    compact["close_only"] = years
    compact["notes"] = ("按columns顺序。close_only仅前7列，为收盘决策次开盘条件模拟，仅收盘回撤，无竞价量证据，"
                        "不可替代分钟结果。优先反证G_TREND低波趋势、JOINT同信号风险限仓、C_PULLBACK回踩、"
                        "C_REPAIR市场修复，也比较新增选股。_R和V3开头仅是变体。所有历史均非实盘或独立样本外。")
    return compact


def review(source: Path, out: Path, timeout: int = 120):
    if not 15 <= timeout <= 300:
        raise ValueError("timeout must be 15..300 seconds per call")
    raw = source.read_bytes()
    data = json.loads(raw.decode("utf-8-sig"))
    evidence = _freeze(data)
    for key in ("first40_summary", "middle40_summary", "recent_summary"):
        if key in data:
            evidence[key] = _freeze(dict(data, summary=data[key]))["summary"]
    public = _compact_study(evidence, data["close_summary"]) if "close_summary" in data else evidence
    if "etf_summary" in data:
        etf = data["etf_summary"]
        fields = ("return_pct","max_close_drawdown_pct","order_count","unfilled","open_positions","missing")
        if any(etf[k] is not None and (type(etf[k]) not in (int,float) or not math.isfinite(etf[k]))
               for k in fields):
            raise ValueError("invalid ETF evidence")
        public["etf_monthly"] = {k:etf[k] for k in fields}
        public["notes"] += " ETF月度另设5万，单独费率与收盘回撤，仅作背景，不适用股票持仓数和滑点假设。"
    lock = WorkerLock(out / "worker.lock")
    lock.acquire()
    try:
        receipt = out / "receipt.json"
        deadline = time.monotonic() + 2 * (timeout + 15)
        identity = {"input_sha256": _sha256(raw), "reviewer_sha256": _sha256(Path(__file__).read_bytes())}
        state = {"evidence": evidence, **identity, "started_at": _utc_iso(), "total": 4, "completed": 0,
                 "units": {}, "trading_allowed": False, "strategy_approval": "NOT_GRANTED"}
        if receipt.exists():
            state = json.loads(receipt.read_text(encoding="utf-8"))
            if any(state.get(k) != v for k, v in identity.items()) or state.get("evidence") != evidence:
                raise ValueError("review identity changed; use a separate directory")
            if state["status"] == "BLOCKED" or state["status"] == "RUNNING" and state["current"]:
                raise RuntimeError("prior call termination not confirmed")
        units = state["units"]
        for phase in ("blind", "cross"):
            requests = {}
            for name, peer in (("gemini", "codex"), ("codex", "gemini")):
                key = f"{phase}_{name}"
                # Exchange only verified categories. Freeform responses cannot inject peer instructions.
                task = {"rules": RULES, "round": phase, "evidence": public, "schema": SCHEMA}
                if phase == "cross":
                    other = units["blind_" + peer]["answer"]
                    task["objection"] = {k: other[k] for k in PEER_KEYS}
                prompt = _research_json(task).decode()
                previous = units.get(key, {})
                if previous.get("status") == "COMPLETE":
                    _validate(previous["answer"], evidence, phase)
                    if (previous["prompt"] != prompt or json.loads(previous["raw"]) != previous["answer"]
                            or _sha256(previous["raw"].encode()) != previous["provider"]["raw_sha256"]):
                        raise ValueError("checkpoint mismatch")
                    continue
                requests[key] = (name, prompt)
            if not requests:
                continue
            allowance = min(timeout, int(deadline - time.monotonic()))
            if allowance < 15:
                state.update(status="FAILED", current=phase, error=f"{phase}: total deadline")
                _research_checkpoint(out, state)
                return state
            state.update(status="RUNNING", current=list(requests), last_progress_at=_utc_iso())
            _research_checkpoint(out, state)
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs = {pool.submit(_ask, name, prompt, allowance): key for key, (name, prompt) in requests.items()}
                for future in as_completed(jobs):
                    key = jobs[future]
                    unit = {"prompt": requests[key][1], "finished_at": _utc_iso()}
                    try:
                        raw_answer, meta = future.result()
                        unit.update(raw=raw_answer, provider=meta)
                        answer = json.loads(raw_answer)
                        _validate(answer, evidence, phase)
                        unit.update(status="COMPLETE", answer=answer)
                    except ResearchTerminationUnconfirmed:
                        unit.update(status="BLOCKED", error=f"{key}: termination_unconfirmed")
                    except (RuntimeError, OSError, ValueError, TypeError, KeyError, subprocess.TimeoutExpired) as exc:
                        reason = str(exc)[:180] if isinstance(exc, RuntimeError) else type(exc).__name__
                        unit.update(status="FAILED", error=f"{key}: {reason}")
                    units[key] = unit
                    state["current"].remove(key)
                    state.update(completed=sum(v["status"] == "COMPLETE" for v in units.values()),
                                 last_progress_at=_utc_iso())
                    _research_checkpoint(out, state)
                    print(f"{state['completed']}/4 {key} {unit['status']}", flush=True)
            if any(units[key]["status"] != "COMPLETE" for key in requests):
                blocked = any(units[key]["status"] == "BLOCKED" for key in requests)
                state.update(status="BLOCKED" if blocked else "FAILED", current=phase)
                _research_checkpoint(out, state)
                return state
        state.update(status="COMPLETE", current=[], last_progress_at=_utc_iso())
        _research_checkpoint(out, state)
        return state
    finally:
        lock.release()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    result = review(args.source, args.out, args.timeout)
    print(result["status"], args.out / "receipt.json")
    sys.exit(0 if result["status"] == "COMPLETE" else 1)
