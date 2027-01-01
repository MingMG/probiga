"""Review a frozen replay with two independent CLI sessions, then cross-examine.

python tools/cross_review_replay.py replay.json --out review_dir
python tools/cross_review_replay.py 模拟核账.json --simulation --out review_dir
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

from tools.dual_ai import DENY
from tools.run_agy_stock_bridge import find_agy_executable
from server.common.research_execution_math import _execution_fee, can_buy
from server.engine.causal_replay import ACCOUNT, entry_quantity, fill_reason
from server.engine.selection_study import IDEAS, policies
from server.engine.solo_cockpit import _profit_diagnostics, _stress_tests, _TOP3_FIELDS
from tools.run_codex_web_bridge import (
    CodexResearchProvider, ResearchTerminationUnconfirmed, WorkerLock, _research_checkpoint,
    _research_json, _sha256, _utc_iso,
)

STRATEGIES = ("W1", "W2", "W3", "W4", "W4_LOCK", "COMBO3", "COMBO4")
STUDY_NAMES = (*STRATEGIES, *policies())
_ARCHIVED_POLICIES = frozenset((
    "G_TREND", "JOINT", "C_PULLBACK", "C_REPAIR", "PLANB_ICE_R", "PLANB_MAIN_R",
    "PLANB_TAMED_R", "PLANB_BLEND_R", "ARENA_A_R", "ARENA_B_WATCH_R", "ARENA_C_R",
    "A919", "AB34", "AB7A", "ACD3", "V3R_PRICE", "V3D_SW", "V3I_SW", "V3O_SW",
))
_SINGLE_WINNER_POLICIES = _ARCHIVED_POLICIES.union(
    ("G_REVERT", "C_RESILIENT", "C_TIGHT", "C_FLUSH", "C_TIME", "MIX_RISK"))
_THREE_WINNER_POLICIES = _SINGLE_WINNER_POLICIES.union((
    "CT_ATR", "CT_GREEN", "CT_TAKE", "CT_HOLD", "CT_SIZE", "CT_GUARD", "CT_PLUS",
    "G_BOX", "C_STEADY", "C_SHAKE", "C_DIP60", "CT_UP", "CT_CONFIRM"))
_HALF_WINNER_POLICIES = _THREE_WINNER_POLICIES.union((
    "CG_SMOOTH", "CG_RECLAIM", "CG_TURN", "CG_FAST", "CG_STOP", "CG_TRAIL", "CG_GAP", "CG_LOW",
    "CG_BRAKE", "CG_COLD", "CG_EDGE", "CG_EXTREME", "CG_TILT", "CG_EDGE_LOW", "CG_EDGE_GAP", "CG_GEM"))
_BREADTH_POLICIES = _HALF_WINNER_POLICIES.union((
    "GW_FIX15", "GW_FIX20", "GW_MILD", "GW_BODY", "GW_REL", "GW_REL40", "GW_REL60", "GW_REL20",
    "GW_HIGH", "GW_MA", "GW_VOL", "GW_RANK", "GW_WICK", "GW_GAIN", "GW_CONFIRM", "GW_CLOSE",
    "GW_VWAP", "GW_TAKE", "GW_BALANCE", "GW_SELECT"))
_PULLBACK_NAMES = frozenset((
    "PB_FIRST", "PB_GAP", "PB_LIQ", "PB_STABLE", "PB_TREND", "PB_SPACE", "PB_COST", "PB_LOCK",
    "PB_TIME", "PB_CAP", "PB_HALF", "PB_BRAKE"))
_PULLBACK_POLICIES = _BREADTH_POLICIES | _PULLBACK_NAMES
_SMOOTH_NAMES = frozenset((
    "SM_RANGE", "SM_DD", "SM_FLOOR", "SM_MARKET", "SM_FIRST", "SM_LOW", "SM_CONFIRM", "SM_SPACE",
    "SM_UNCAP", "SM_LONG", "SM_WEAK", "SM_TRAIL", "SM_15", "SM_TILT", "SM_BRAKE"))
_SMOOTH_POLICIES = _PULLBACK_POLICIES | _SMOOTH_NAMES
_COHORT_POLICIES = _SMOOTH_POLICIES | {
    "NC_" + family + variant for family in ("COIL", "WASH", "RS", "BREAK")
    for variant in ("", "_PAIR", "_TRAIL", "_HALF", "_GAP")}
_BUDGET_POLICIES = _COHORT_POLICIES | {
    "FB_" + family + variant for family in ("STEADY", "ASYM", "PULL", "DIFF")
    for variant in ("", "_WIDE", "_TRAIL", "_CONF", "_SMALL", "_FAST", "_FLOAT")}
_SLOT_POLICIES = _BUDGET_POLICIES | {
    "FB_" + family + variant for family in ("DRIFT", "FLOW", "RETEST", "ROTATE")
    for variant in ("", "_FAST", "_SHORT", "_SMALL", "_TRAIL", "_CONFIRM", "_FLOAT")}
COSTS = (25, 50, 100)
CHECKS = ("causality", "cash", "positions", "coverage", "out_of_sample")
GEMINI = "Gemini Neon (Medium)"
RULES = """历史模拟研究，每组独立5万元现金，最多同时持有两只。cost_bps 为往返滑点合计，另收手续费。
首轮与双方交叉轮都必须核对最大回撤，比较往返0.50%和1.00%压力（50/100bps），核实交易笔数，少于20笔标注小样本。
如有half_stress_100，优先逐组审核半年标准和CT_GREEN、C_TIME、CT_TAKE对照。各半年单独按该期初权益扣除本期净盈利前三笔，均须为正。另用同一全年账户跳过这六单重算，原账及重算每半均须盈利，两账全期最大回撤均≤10%。核对半年笔数和未知组数。跨半年持仓不得判通过。跳过全年前三笔的半年表现只作对照，不能替代六单检验。严禁据此宣称样本外有效。
如有stress_100，两轮均须复核C_TIME及全部100bps（单边0.50%）初筛，核对未知组数。原账户回撤≤10%、H1/H2均正、静态扣掉最大三笔净盈利仍正，动态跳过这三笔重算收益>0且回撤≤10%才达标。任一账户缺口、余仓或缺口后未触及买单均未知。否则已知亏损、回撤超限或已知半年、静扣收益非正优先判未达标，其余证据不足才未知。三笔来自事后排序，不可用作事前信号。多策略择优有过拟合风险，验证须冻结规则并向前检验。
检查最大单笔正盈利贡献 best_pnl_cny（元）及扣除此笔贡献后的净收益率 ex_best_pct（%），说明是否依赖单笔盈利。ex_best_pct 只做扣减，若有 omit_max 须另核对重算资金路径。缺字段、缺口、无交易或余仓时这两项未知，禁止反推。核验结果写入 evidence。
summary 为全区间。first40_summary、middle40_summary、recent_summary 如有，为末120个交易日依次三段各40日，分别另起5万元诊断，和全区间重叠，非独立样本外。每段期末仍有持仓时不可当作完整退出。
eligible_days 是各必需分支至少有一只有合格输入的证券的日期数，decision_days 为考察日数。即使二者相等也不代表全市场覆盖。覆盖不全时收益只代表可观察子集，未发生交易不得称为盈利。
09:26按当时信息定股数，09:31分钟末价模拟成交。CT_CONFIRM与GW_CONFIRM须09:31分钟有量且收盘高于开盘和昨收，再取09:32分钟末价。GW_CLOSE买入日15:00收盘低于买价则次日排队卖出。GW_VWAP次日10:30低于买价且低于当日累计均价则排队卖出，最早下一分钟成交。封板逆向、超过10%成交量、超预算不成交。核查前视风险。
日线使用历史市场事件时间，资金流和行业按可用时间。缺失日期不参加依赖相应特征的选股。
不得调用工具、读取文件、使用网络、访问既有聊天、建议实盘交易或声称稳定获利。
只依据提供的聚合数据，不能假称验证过逐笔记录。未通过的检查与缺失样本须明确保留。null 表示未知，不能据此声称盈利。
独立轮选出最关键的反证，交叉轮核对对方指定策略、滑点、风险和试验，并指出其反证能否成立。
独立轮 reply 填 BLIND。交叉轮 reply 填 SUPPORTED、REFUTED 或 UNRESOLVED，evidence 中回应 objection。
给出具体数字及可证伪的新假设和预先约定的判废条件，禁止事后挑参数。只输出符合 schema 的 JSON，
evidence、hypothesis 用中文各不超过180字。"""
PULLBACK_RULES = """
ALL_ELIGIBLE 是六单重算范围。100bps原账两个半年各自静扣前三笔后的收益均有数值就重算，即使静扣后亏损或持平也要列出。请区分仅重算通过与全部通过，替补单是事后归因，禁止用作信号。
以下12组各只改CG_TILT一项，须与同窗基准比较，核查重复择优和小样本风险。
PB_FIRST只选前收第1名不递补。PB_GAP开盘相对昨收限±1%。PB_LIQ按前20日平均成交额降序。PB_STABLE按20日ATR占收价比例升序。PB_TREND另需MA10>MA20。PB_SPACE发出合格信号后5个交易日不发信号，不看成交或跳单。
PB_COST在T+1日14:50按当分钟收价计入净分红、扣精确双边费用仍未盈利则排队卖。PB_LOCK分钟收价峰值达买价+3%后回到买价+1.5%及以下排队卖，保留5%止盈。触发后最早下一可交易分钟模拟成交，须受T+1约束。
PB_TIME持有期缩至3个交易日。PB_CAP、PB_HALF权重上限分别为20%、12.5%，市场宽度在中间区间时取上限的三分之一。PB_BRAKE已结算净亏后预算减半，连续两亏及以上降至四分之一，盈利后恢复。"""
SMOOTH_RULES = """
本轮重点为CG_SMOOTH与15个单变量变体。基准按20日收价净变化除以逐日收价变化绝对值之和排序。两轮均须在相同窗口按100bps核验上、下半年，原账、各半静扣前三笔和跳六单重算的半年收益都须>0，原账和重算全期最大回撤各≤10%。仅动态通过的组要单独列出，不得计入全部通过。多轮试验使用同一批历史，不能当独立样本外。
SM_RANGE改按20日收价净变化除以20日真实波幅之和排序。SM_DD优先近20个收盘价最大回撤低者。SM_FLOOR要求当日低点不低于昨日低点。SM_MARKET要求当日有连续数据的可选股中，收盘高于MA20者占比超过一半。
其余保留平滑排序。SM_FIRST只看第1名。SM_LOW要求开盘低于昨收。SM_CONFIRM须09:31有量且分钟收价高于开盘和昨收，最早09:32模拟成交。SM_SPACE发出合格信号后5个交易日不发信号，不看成交或跳单。
SM_UNCAP取消固定止盈。SM_LONG持有期限10个交易日。SM_WEAK买入日收盘低于买价则次日排队卖出。SM_TRAIL改用跟踪止盈，峰值达买价上方3%后从峰值回落2.5%触发。禁止按触发当分钟回填卖价。
SM_15权重上限15%。SM_TILT在市场宽度介于三分之一和三分之二之间时将权重降为原来的三分之一。SM_BRAKE已结算净亏后预算减半，连续两亏及以上降至四分之一，盈利后恢复。"""
BUDGET_RULES = """
两轮重点核查 FB_DRIFT、FB_FLOW、FB_RETEST、FB_ROTATE 的各七个版本，主档100bps即单边0.50%，另计费用。
四族依次观察低波动缓涨、近10日涨跌日成交额中上涨日占比、突破后缩量回踩、行业内站上20日均线的比例改善。FB_FLOW只用量价，不能推断主力身份或资金净流入。
每组单仓，按昨收信息锁定唯一首名，锁定后冷却9个交易日，不因未成交、提前卖出或跳单递补。基础每单固定预算10000元，持8日，止损4%、止盈10%。
_FAST改持4日并冷却4日，_SHORT改持4日仍冷却9日，_SMALL改定额6500元。_TRAIL取消固定止盈，涨7%后回撤2.5%触发。
_CONFIRM须09:31分钟有量且收价高于开盘和昨收，最早09:32模拟成交。_FLOAT按净值20%浮动，不做回撤调节，仅作对照。
核对定额组两半静扣与跳六单重算、回撤和盈利集中度。其余成交不变时跳单后净损益应等于原净损益减去所删净盈利。H2期初权益会变，应对比金额，不能要求收益率相同。仅凭汇总无法证明无替补、预算或股数未变。"""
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
SIMULATION_FIELDS = {k: FIELDS[k] for k in ("reply", "risk", "test", "evidence", "hypothesis")}
SIMULATION_SCHEMA = {"type": "object", "properties": SIMULATION_FIELDS, "additionalProperties": False,
                     "required": list(SIMULATION_FIELDS)}
SIMULATION_RULES = """仅审查模拟首日的匿名统计，不得调用工具、读文件、访问网络、建议实盘或假称复核过逐笔数据。
本地按记录的参考价和信号后首个分钟末价复算，买入计佣金、过户费和单边0.5%滑点。未平仓只按收盘估值，未扣卖出费用。
区分账面核对和信号当时是否可见，缺竞价冻结不能计主动空仓。核对模拟成交局限、可比日和样本数，禁止据此推断策略收益或优劣。
盲审 reply 选 BLIND，交叉轮回应 objection 并选 SUPPORTED、REFUTED 或 UNRESOLVED。
evidence、hypothesis 分别用中文说明最关键证据与可验证假设、判废条件，各不超过180字。"""
PEER_KEYS = ("strategy", "cost_bps", "risk", "test")
_CONTRIBUTION = ("ex_best_pct", "best_pnl_cny")


def _contribution(source):
    if not any(k in source for k in _CONTRIBUTION):
        return {}  # Prior reports did not calculate this diagnostic.
    if not all(k in source for k in _CONTRIBUTION):
        raise ValueError("incomplete contribution pair")
    metrics = {k: source[k] for k in _CONTRIBUTION}
    ex, best = metrics.values()
    if ex is None and best is None:
        return metrics
    if (source["missing"] or source["open_positions"] or not source["trades"]
            or source["return_pct"] is None
            or any(type(v) not in (int, float) or not math.isfinite(v) for v in metrics.values())
            or best < 0 or abs(source["return_pct"] - best / 500 - ex) > .000002):
        raise ValueError("invalid contribution evidence")
    return metrics


def _freeze(data):
    """Never interpolate caller-provided text, portfolio rows, identifiers or paths."""
    if data.get("mode") != "HISTORICAL_REPLAY":
        raise ValueError("historical replay required")
    checks = {k: data["checks"][k] for k in CHECKS}
    if any(type(v) is not bool for v in checks.values()):
        raise ValueError("non-boolean check")
    rows, seen = [], set()
    expected = set(STRATEGIES)
    if "history_from" in data.get("request", {}):
        recorded = data.get("policies")
        if not isinstance(recorded, dict) or recorded.keys() not in (
                _ARCHIVED_POLICIES, _SINGLE_WINNER_POLICIES, _THREE_WINNER_POLICIES,
                _HALF_WINNER_POLICIES, _BREADTH_POLICIES, _PULLBACK_POLICIES, _SMOOTH_POLICIES,
                _COHORT_POLICIES, _BUDGET_POLICIES, _SLOT_POLICIES):
            raise ValueError("unknown policy roster")
        if recorded.keys() in (_SMOOTH_POLICIES, _COHORT_POLICIES, _BUDGET_POLICIES, _SLOT_POLICIES):
            current = policies()
            if _research_json(recorded) != _research_json({k: current[k] for k in recorded}):
                raise ValueError("research policy snapshot mismatch")
        expected.update(recorded)
    if _PULLBACK_NAMES <= expected:
        if data.get("half_top3_scope") != "ALL_ELIGIBLE" or not isinstance(data.get("without_half_top3_summary"), list):
            raise ValueError("missing all-eligible half-year replay")
    elif "half_top3_scope" in data:
        raise ValueError("unexpected half-year scope in archived replay")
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
        row.update(_contribution(source))
        row.update(_profit_diagnostics(source, row))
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
        if _PULLBACK_NAMES <= expected:
            raise ValueError("incomplete scenario grid")
        failures.append("incomplete_grid")
    return {"summary": rows, "checks": checks, "observations": failures}


def _validate(answer, evidence, phase):
    simulation = evidence.get("mode") == "SIMULATION_ONLY"
    fields = SIMULATION_FIELDS if simulation else FIELDS
    if not isinstance(answer, dict) or answer.keys() != fields.keys():
        raise ValueError("bad response fields")
    for key, spec in fields.items():
        value = answer[key]
        if spec["type"] == "string" and (not isinstance(value, str) or not value.strip() or len(value) > 800):
            raise ValueError("invalid response text")
        if "enum" in spec and value not in spec["enum"]:
            raise ValueError("invalid response category")
    if (answer["reply"] == "BLIND") != (phase == "blind"):
        raise ValueError("wrong round")
    if simulation:
        return
    if type(answer["cost_bps"]) is not int or not any(
            all(row[key] == answer[key] for key in ("strategy", "cost_bps")) for row in evidence["summary"]):
        raise ValueError("review cited an absent scenario")
    if "half_stress_100" in evidence and answer["cost_bps"] == 25:
        raise ValueError("review cited an undisclosed cost")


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


def _gemini_command(timeout):
    args = [str(find_agy_executable()), "--mode", "plan", "--sandbox", "--disable-slash-commands",
            "--model", GEMINI,
            "--settings", _research_json({"toolPermission":"request-review", "permissions":{"deny":DENY}}).decode(),
            "--input-format", "stream-json", "--output-format", "stream-json", "--print-timeout", f"{timeout - 5}s"]
    # CreateProcessW limits the entire escaped command, including the terminating NUL.
    if len(subprocess.list2cmdline(args).encode("utf-16-le")) // 2 >= 32767:
        raise ValueError("Gemini review exceeds Windows command limit")
    return args


def _gemini_input(prompt):
    # A single UTF-8 stdin event keeps the full precision grid out of CreateProcessW.
    return _research_json({"event":"user", "message":{"content":prompt}}) + b"\n"


def _gemini_result(stdout):
    events = [json.loads(line) for line in stdout.splitlines() if line.strip()]
    if len(events) < 4:
        raise RuntimeError("agy failed or used extra turns")
    first, *updates, last = events
    init, session = first["init"], first["conversation_id"]
    if (first["event"] != "init" or init["model"] != GEMINI or init["permission_mode"] != "request-review"
            or not isinstance(session, str) or not session.strip()):
        raise RuntimeError("agy invalid session")
    completed = []
    for event in updates:
        step = event["step_update"]
        if (event["event"] != "step_update" or step["conversation_id"] != session
                or step["step_type"] not in ("user_input", "agent_response", "checkpoint", "finish")
                or "tool_info" in step or "subagent_info" in step):
            raise RuntimeError("agy unexpected step")
        if step["state"] == "DONE" and step["step_type"] != "checkpoint":
            completed.append(step["step_type"])
    # Structured output adds a terminal finish step to the user/response pair.
    result = last["result"]
    if (last["event"] != "result" or result["conversation_id"] != session
            or completed not in (["user_input", "agent_response"], ["user_input", "agent_response", "finish"])
            or result["status"] != "SUCCESS" or type(result["num_turns"]) is not int or result["num_turns"] != 1):
        raise RuntimeError("agy failed or used extra turns")
    return result["response"], init["model"], session


def _ask(provider, prompt, timeout):
    # The CLIs get an empty workspace, never the research directory or trading configuration.
    with TemporaryDirectory(prefix="replay-audit-") as tmp:
        directory = Path(tmp)
        if provider == "codex":
            task = json.loads(prompt)
            payload = {"messages": [{"role": "user", "content": prompt}], "response_schema": task["response_schema"],
                       "deadline_at": (datetime.now(timezone.utc) + timedelta(seconds=timeout)).isoformat(),
                       "request_id": "review-" + _sha256(prompt.encode())[:24],
                       "input_sha256": _sha256(prompt.encode()), "rules_sha256": _sha256(task["rules"].encode())}
            result = _Reviewer(timeout).ask(payload, directory, threading.Event())
            return result["raw_response"], result["provider_receipt"]
        proc = subprocess.run(
            _gemini_command(timeout), input=_gemini_input(prompt),
            cwd=directory, capture_output=True, timeout=timeout, env=_cli_environment(os.environ),
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        if proc.returncode or len(proc.stdout) > 100_000:
            raise RuntimeError(f"agy exit={proc.returncode} or excess output")
        raw, model, session = _gemini_result(proc.stdout)
        if isinstance(raw, dict):
            raw = _research_json(raw).decode()
        if not isinstance(raw, str) or not raw.strip():
            raise RuntimeError("agy invalid response")
        return raw, {"requested_model": GEMINI, "model": model, "num_turns": 1,
                     "session_id": session, "raw_sha256": _sha256(raw.encode())}


def _half_study(evidence, compact):
    """One record per group. Keep the two counterfactual paths and 100 bp diagnostics together."""
    def paths(field):
        keys = ("trades", "return_pct", "max_drawdown_pct", "h1_trades", "h1_return_pct",
                "h2_trades", "h2_return_pct", "cross_half_position", "omitted_count", "blocked_count",
                "unreached_count", "missing", "open_positions")
        return {r["strategy"]:[r[k] for k in keys] for r in evidence[field]}

    def short(slot):
        return slot[:3] + slot[5:] if slot is not None else None

    three = paths("without_top3_summary")
    six = paths("without_half_top3_summary")
    data = {}
    windows = ("first40_summary", "middle40_summary", "recent_summary")
    for r in evidence["summary"]:
        if r["cost_bps"] != 100:
            continue
        name = r["strategy"]
        days, total, _, medium, full = compact["summary"][name]
        halves = [[r[p + k] for k in ("trades","return_pct","start_equity","top3_count","top3_pnl_cny","ex_top3_pct")]
                  for p in ("h1_", "h2_")]
        data[name] = [days, total, full, r["top3_count"], r["top3_pnl_cny"], r["ex_top3_pct"],
                      r["cross_half_position"], evidence["stress_100"][name], evidence["half_stress_100"][name],
                      *halves, three.get(name), six.get(name), short(medium),
                      *[short(compact[k][name][-1]) if k in compact else None for k in windows]]
    return {"checks":compact["checks"], "half_stress_100":data, "notes":(
        "排名前排除688。各策略100bps依次[合格日,筛选日,原账,全年前三盈利笔数(最多3),三笔合计元,静扣后%,跨半年持仓,"
        "全年初筛,半年初筛,H1,H2,跳过全年前三,跳过各半前三共六单,50bps对照,前40,中40,近40]。"
        "原账[笔数,收益%,回撤%,ex_best_pct,best_pnl_cny,缺口,余仓]。各半年[笔数,收益%,期初元,前三笔数,三笔合计元,静扣后%]。"
        "两种跳过重算均为[笔数,收益%,回撤%,H1笔数,H1收益%,H2笔数,H2收益%,跨半年持仓,主动跳过,已受阻,缺口未触及,缺口,余仓]，"
        "主动跳过、已受阻和因缺口未触及数合计3或6，未重算为null。50bps和三个40日窗口为[笔数,收益%,回撤%,缺口,余仓]。"
        "缺口、余仓同时为0时省略（跳过重算除外）。仅[0]表示无平仓、指标未知、无缺口或余仓。仅传分钟研究，答复cost_bps限50/100，重点100。")}


def _compact_study(evidence, historical):
    # Fixed slots preserve the exact cost even when a scenario is absent.
    fields = ["trades", "return_pct", "max_drawdown_pct", *_CONTRIBUTION, "missing", "open_positions"]
    compact = {"checks": evidence["checks"], "columns": fields, "cost_bps": list(COSTS)}

    def group(rows, *, close=False):
        grouped = {}
        for item in rows:
            name, cost = item["strategy"], item["cost_bps"]
            if name not in (IDEAS if close else STUDY_NAMES) or type(cost) is not int or cost not in COSTS:
                raise ValueError("invalid study scenario")
            coverage = [] if close else [item["eligible_days"], item["decision_days"]]
            if any(type(v) is not int or not 0 <= v <= 366 for v in coverage):
                raise ValueError("invalid study coverage")
            slots = grouped.setdefault(name, coverage + [None] * len(COSTS))
            if slots[:len(coverage)] != coverage:
                raise ValueError("coverage changed across costs")
            index = len(coverage) + COSTS.index(cost)
            if slots[index] is not None:
                raise ValueError("duplicate study scenario")
            for k in ("trades","missing","open_positions"):
                if type(item[k]) is not int or not 0 <= item[k] <= 10_000_000:
                    raise ValueError("invalid study count")
            values = [item["trades"], item["return_pct"],
                      item["max_close_drawdown_pct" if close else "max_drawdown_pct"]]
            if any(v is not None and (type(v) not in (int,float) or not math.isfinite(v)) for v in values):
                raise ValueError("invalid study value")
            metrics = _contribution(item)
            values.extend(metrics.get(k) for k in _CONTRIBUTION)
            if item["missing"] or item["open_positions"]:
                values.extend([item["missing"], item["open_positions"]])
            slots[index] = [0] if values == [0, None, None, None, None] else values
        return grouped

    for key in ("summary","first40_summary","middle40_summary","recent_summary"):
        if key in evidence:
            compact[key] = group(evidence[key])
    years = {}
    for year, rows in historical.items():
        if len(year)!=4 or not year.isascii() or not year.isdigit():
            raise ValueError("invalid close study year")
        years[year] = group(rows, close=True)
    compact["close_only"] = years
    compact["notes"] = ("按策略分组。分钟组格式[eligible_days,decision_days,25档,50档,100档]，"
                        "close_only组格式[25档,50档,100档]。各档按columns顺序，末两列同时省略表示缺口和余仓均为0。"
                        "close_only收盘决策次开盘条件模拟，仅收盘回撤，无竞价量证据，不可替代分钟结果。"
                        "G_REVERT均值回归，C_RESILIENT弱市抗跌，C_TIGHT窄幅收敛，C_FLUSH放量长下影，"
                        "C_TIME缩量回踩短持有对照，MIX_RISK多信号分散。_R和V3开头仅是变体。"
                        "只有[0]表示无平仓、其余指标未知、无缺口或余仓。所有历史均非实盘或独立样本外。")
    if "half_stress_100" in evidence:
        return _half_study(evidence, compact)
    if "stress_100" in evidence or len(compact["summary"]) > len(_SINGLE_WINNER_POLICIES) + len(STRATEGIES):
        # Preserve the primary grid at full precision. Auxiliary diagnostics share
        # a single cost to fit both reviews into one bounded Windows process call.
        compact["minute_order"] = sorted(compact["summary"])
        compact["close_order"] = sorted({name for rows in years.values() for name in rows})
        for key in ("first40_summary", "middle40_summary", "recent_summary"):
            if key in compact:
                if compact[key].keys() != compact["summary"].keys():
                    raise ValueError("incomplete window scenarios")
                compact[key] = [compact[key][name][:2] + compact[key][name][-1:] for name in compact["minute_order"]]
        for year, group_rows in years.items():
            years[year] = [group_rows[name][-1] if name in group_rows else None for name in compact["close_order"]]
        compact["notes"] += (" 本轮辅助窗口仅发100档，三段40日按minute_order列出[eligible_days,decision_days,100档]，"
                             "close_only各年按close_order仅列100档数值。")
    if "stress_100" in evidence:
        compact["stress_columns"] = [*_TOP3_FIELDS, "screen"]
        compact["stress_100"] = {
            row["strategy"]:[*(row[k] for k in _TOP3_FIELDS), evidence["stress_100"][row["strategy"]]]
            for row in evidence["summary"] if row["cost_bps"] == 100}
        compact["omit_top3"] = {
            row["strategy"]:[row[k] for k in ("trades","return_pct","max_drawdown_pct","missing",
                                               "open_positions","omitted_count","blocked_count","unreached_count")]
            for row in evidence["without_top3_summary"]}
        compact["notes"] += (" stress_100按stress_columns，screen仅为历史数值初筛。omit_top3是100档重算"
                             "[笔数,收益%,回撤%,缺口,余仓,主动跳过数,路径调整后已受阻数,因缺口未触及数]，后三项合计3。"
                             "仅静态扣三笔为正及C_TIME且有三笔盈利时重算，未列出表示未测。")
    return compact


def _simulation_evidence(data):
    """Independently reconcile the first-day report. No input strings leave this function."""
    def check(ok):
        if not ok:
            raise ValueError("invalid first-day simulation evidence")

    def match(row, **expected):
        for key, value in expected.items():
            check(row.get(key) == value and isinstance(row[key], bool) == isinstance(value, bool))

    intraday = "challenger_intraday_rev"
    accounts, day = data["accounts"], data["trade_date"]
    check(set(accounts) == {"Plan_B", "challenger_fast_t2", intraday, "challenger_steady_defense"})
    match(data, scope="仅四个模拟账户，当前版本，不合并历史快照", costs=ACCOUNT,
          comparison_status="BLOCKED", paired_valid_days=0)
    match(data["signal_reference_check"], status="UNKNOWN", snapshot_rows=0, quote_rows=0)
    positions = accounts[intraday]["positions"]
    count = len(positions)
    check(0 < count <= 2 and len({p["code"] for p in positions}) == count)
    match(data["price_evidence"], qualified_minutes=240 * count, daily_rows=count, provider="qmt_datadir",
          quality="VERIFIED", permission="SUPPORTED", minute_source_time_equals_bar_time=True)
    initial = 50_000
    budget = initial * .35 / 2
    for key, account in accounts.items():
        check(all(account.get(flag, False) is False for flag in ("real_order_authority", "automatic_real_order_submission")))
        match(account, initial=initial, stored_review="COMPLETE", closed_count=0, pending_count=0,
              realized_pnl=0, accounting_check="MATCH", effective_days=int(key == intraday))
        if key != intraday:
            match(account["auction"], status="BLOCKED", reason="NO_VERIFIED_AUCTION_FREEZE", trade_date=day)
            match(account, positions=[])
        else:
            match(account["auction"], status="NOT_APPLICABLE")
        cash, value, fees = initial, 0, 0
        for p in account["positions"]:
            code, px, volume = p["code"], p["entry_price"], p["volume_shares"]
            check(len(code) == 6 and code.isascii() and code.isdigit() and can_buy(code))
            signal = datetime.fromisoformat(p["signal_at"])
            minute = signal.replace(second=0, microsecond=0) + timedelta(minutes=1)
            check(signal.date().isoformat() == day and
                  (571 <= minute.hour * 60 + minute.minute <= 690 or 781 <= minute.hour * 60 + minute.minute <= 900))
            qty = entry_quantity(code, day, p["recorded_reference"], budget, ACCOUNT)
            check(qty > 0 and fill_reason("BUY", px, volume, qty, p) is None and p["close"] > 0)
            gross, mark = round(px * qty, 2), round(p["close"] * qty, 2)
            charge = round(_execution_fee(gross, account=ACCOUNT, sell=False), 2)
            paid = round(gross + charge, 2)
            check(paid <= min(budget, cash))
            cash, value, fees = round(cash - paid, 2), round(value + mark, 2), round(fees + charge, 2)
            match(p, entry_688=False, budget=budget, quantity=qty, minute_count=240, daily_source_time=day+" 15:00:00",
                  modeled_entry=minute.isoformat(sep=" "), participation_pct=round(qty / volume * 100, 6),
                  gross=gross, entry_fee=charge, stamp_tax=0, cost=paid, cash_after=cash, market_value=mark,
                  unrealized_after_entry_fee=round(mark - paid, 2))
        equity = round(cash + value, 2)
        match(account, cash=cash, entry_cost=round(initial-cash, 2), entry_fees=fees, market_value=value,
              equity=equity, return_pct=round((equity/initial-1)*100, 6), nav=round(equity/initial, 4),
              unrealized_after_entry_fee=round(equity-initial, 2))
    return {"mode": "SIMULATION_ONLY", "groups": len(accounts), "missing_auction_freezes": len(accounts)-1,
            "intraday_groups": 1, "open_positions": count, "closed_count": 0, "paired_valid_days": 0,
            "accounting_matched": True, "signal_reference_verified": False, "comparison_status": "BLOCKED"}


def review_simulation(source: Path, out: Path, timeout: int = 120):
    if not 15 <= timeout <= 300:
        raise ValueError("timeout must be 15..300 seconds per call")
    raw = source.read_bytes()
    evidence = _simulation_evidence(json.loads(raw.decode("utf-8-sig")))
    return _review_rounds(raw, out, timeout, evidence, evidence, SIMULATION_RULES)


def review(source: Path, out: Path, timeout: int = 120):
    if not 15 <= timeout <= 300:
        raise ValueError("timeout must be 15..300 seconds per call")
    raw = source.read_bytes()
    data = json.loads(raw.decode("utf-8-sig"))
    evidence = _freeze(data)
    for key in ("first40_summary", "middle40_summary", "recent_summary"):
        if key in data:
            evidence[key] = _freeze(dict(data, summary=data[key]))["summary"]
    stress = {}
    if "without_top3_summary" in data or ("history_from" in data.get("request", {})
                                        and any("top3_count" in r for r in evidence["summary"])):
        if (data.get("excluded_buy_prefixes") != ["688"] or "close_summary" not in data
                or "incomplete_grid" in evidence["observations"]):
            raise ValueError("incomplete top three conditions")
        stress = _stress_tests(data, evidence["summary"])
        evidence.update(stress)
    if "half_top3_scope" in data:
        if "half_stress_100" not in stress:
            raise ValueError("missing validated half-year stress tests")
        if any(row["strategy"] not in data["policies"] for rows in data["close_summary"].values() for row in rows):
            raise ValueError("daily scenario outside policy roster")
        evidence["half_top3_scope"] = "ALL_ELIGIBLE"
    public = _compact_study(evidence, data["close_summary"]) if "close_summary" in data else evidence
    if "half_stress_100" not in evidence and data.get("excluded_buy_prefixes") == ["688"] and "close_summary" in data:
        public["notes"] += " 选股排名前排除688。omit_max按策略列出事后跳过最大盈利买入、重算资金路径的[基点,笔数,收益%,回撤%,缺口数,余仓数]，与静态扣减分开判断。"
        reruns = {}
        for row in (stress or data)["without_winner_summary"]:
            name = row["strategy"]
            values = [row[k] for k in ("cost_bps","trades","return_pct","max_drawdown_pct","missing","open_positions")]
            if (name not in public["summary"] or values[0] not in (50,100)
                    or any(x is not None and (type(x) not in (int,float) or not math.isfinite(x)) for x in values)):
                raise ValueError("invalid winner omission metrics")
            reruns.setdefault(name, []).append(values)
        public["omit_max"] = reruns
    if "etf_summary" in data and "half_stress_100" not in evidence:
        etf = data["etf_summary"]
        fields = ("return_pct","max_close_drawdown_pct","order_count","unfilled","open_positions","missing")
        if any(etf[k] is not None and (type(etf[k]) not in (int,float) or not math.isfinite(etf[k]))
               for k in fields):
            raise ValueError("invalid ETF evidence")
        public["etf_monthly"] = {k:etf[k] for k in fields}
        public["notes"] += " ETF月度另设5万，单独费率与收盘回撤，仅作背景，不适用股票持仓数和滑点假设。"
    rules = RULES
    if data.get("request", {}).get("auction_digest"):
        rules = RULES.replace("09:26按当时信息", "09:30按独立开盘成交证据")
    if "half_top3_scope" in evidence:
        public["half_top3_scope"] = evidence["half_top3_scope"]
        rules += PULLBACK_RULES
        if data["policies"].keys() == _SMOOTH_POLICIES:
            rules += SMOOTH_RULES
        elif data["policies"].keys() == _COHORT_POLICIES:
            rules += """
本轮首要检查 NC_COIL 波动收敛、NC_WASH 放量收复、NC_RS 弱市相对强势、NC_BREAK 跳空突破。
各族原名为单只，_PAIR 每次最多两只，_HALF 单票上限10%，_TRAIL 涨4%后回撤2.5%，_GAP 只接受高开0.5%到2.5%。
每批事前固定，行业已知且不同，20日收益相关不超过0.6。信号后锁五个交易日，提前离场不解锁。通常止损4%、止盈7%、五日到期，单票预算上限15%。
逐组检查两半静扣、跳六单重算和回撤。检查利润集中与重算变化，无法仅从汇总断言无替补。跨年代理不等于分钟样本外。"""
            if data["request"].get("industry_digest"):
                rules += "扩展选股按中上协行业大类整期公告次日可用建模，实际历史接收时间未知。"
        elif data["policies"].keys() in (_BUDGET_POLICIES, _SLOT_POLICIES):
            rules += """
本轮首要检查低频定额四族：FB_STEADY 低波稳升、FB_ASYM 10日涨跌成交额不对称、FB_PULL 前周突破后缩量回踩、FB_DIFF 行业扩散低位未追涨。
各族取昨收后唯一首名、股价≤35元、20日均额≥2亿、排除688且行业已知。触发候选即锁9个交易日，跳过、开盘过滤或提前卖出均不解锁。
原名固定单笔1万元（现金不足整单放弃）、8日持仓、止损4%/止盈10%；_WIDE 宽止损6%/止盈14%/12日；_TRAIL 止损5%/7%激活回撤2.5%/12日；_CONF 09:31确认09:32买；_SMALL 定额6500元；_FAST 4日快节奏对照；_FLOAT 20%浮动净值对照。
逐组检查两半静扣、跳六单重算、最大回撤≤10%，并核对定额是否消除替补单与余单量价变动。跨年日线代理与38日分钟窗均非独立样本外。"""
            if data["request"].get("industry_digest"):
                rules += "扩展选股按中上协行业大类整期公告次日可用建模，实际历史接收时间未知。"
            if data["policies"].keys() == _SLOT_POLICIES:
                rules += BUDGET_RULES
    return _review_rounds(raw, out, timeout, evidence, public, rules)


def _review_rounds(raw, out, timeout, evidence, public, rules):
    simulation = evidence.get("mode") == "SIMULATION_ONLY"
    if simulation:
        schema = SIMULATION_SCHEMA
    else:
        # Bind the answer choices to this frozen experiment, never a newer policy catalogue.
        names = {row["strategy"] for row in evidence["summary"]}
        choices = {**FIELDS["strategy"], "enum": [k for k in STUDY_NAMES if k in names]}
        properties = {**FIELDS, "strategy": choices}
        if "half_stress_100" in evidence:
            properties["cost_bps"] = {**FIELDS["cost_bps"], "enum": [50, 100]}
        schema = {**SCHEMA, "properties": properties}
    peer_keys = ("risk", "test") if simulation else PEER_KEYS
    # agy 1.6.7 --json-schema can consume an extra turn. Send the contract in
    # the single user event, then enforce it on the untouched response locally.
    rules += "\n仅输出一个严格符合 response_schema 的 JSON 对象，不要 Markdown、代码围栏或其他文字。"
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
                task = {"rules": rules, "round": phase, "evidence": public, "response_schema": schema}
                if phase == "cross":
                    other = units["blind_" + peer]["answer"]
                    task["objection"] = {k: other[k] for k in peer_keys}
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
    parser.add_argument("--simulation", action="store_true", help="核对模拟首日账本，仅发送匿名汇总")
    args = parser.parse_args()
    run = review_simulation if args.simulation else review
    result = run(args.source, args.out, args.timeout)
    print(result["status"], args.out / "receipt.json")
    sys.exit(0 if result["status"] == "COMPLETE" else 1)
