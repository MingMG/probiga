"""Offline verification: no real provider, account or project data."""
import json
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from tools import cross_review_replay as review


def replay():
    return {"mode": "HISTORICAL_REPLAY", "checks": {k: k != "out_of_sample" for k in review.CHECKS},
            "account": "NEVER_SEND_ACCOUNT", "summary": [
                {"strategy": strategy, "cost_bps": bps, "trades": 10, "open_positions": 0,
                 "missing": 0, "return_pct": 1.2, "max_drawdown_pct": 4.0, "stock": "NEVER_SEND_CODE"}
                for strategy in review.STRATEGIES for bps in review.COSTS]}


def fake_answer(provider, prompt, timeout):
    data = json.loads(prompt)
    raw = json.dumps({"strategy": "W1", "cost_bps": 100, "risk": "SLIPPAGE", "test": "DOUBLE_COST",
                      "reply": "BLIND" if data["round"] == "blind" else "UNRESOLVED",
                      "evidence": "do not send " + provider, "hypothesis": "Test by doubling costs"})
    return raw, {"raw_sha256": review._sha256(raw.encode())}


def test_cross_reviews_exchange_only_validated_categories_and_reuse_receipt(tmp_path, monkeypatch):
    source = tmp_path / "in.json"
    data = replay()
    data["summary"][1].update(return_pct=None, max_drawdown_pct=None, missing=5)
    source.write_text(json.dumps(data))
    calls = []

    def ask(provider, prompt, timeout):
        calls.append((provider, prompt))
        return fake_answer(provider, prompt, timeout)

    monkeypatch.setattr(review, "_ask", ask)
    outcome = review.review(source, tmp_path)
    assert outcome["completed"] == 4 and outcome["status"] == "COMPLETE"
    assert outcome["trading_allowed"] is False and outcome["strategy_approval"] == "NOT_GRANTED"
    assert set(outcome["evidence"]["observations"]) == {"out_of_sample", "W1@50:unknown_performance", "W1@50:missing"}
    for i, (provider, prompt) in enumerate(calls):
        assert "NEVER_SEND" not in prompt and "do not send" not in prompt
        task = json.loads(prompt)
        schema = task["response_schema"]
        assert schema["properties"]["strategy"]["enum"] == list(review.STRATEGIES)
        assert schema["required"] == list(review.FIELDS) and schema["additionalProperties"] is False
        if i < 2:
            assert "objection" not in task
        else:
            assert task["objection"] == {"strategy": "W1", "cost_bps": 100, "risk": "SLIPPAGE", "test": "DOUBLE_COST"}
    review.review(source, tmp_path)
    assert len(calls) == 4
    source.write_text(json.dumps(replay()))
    with pytest.raises(ValueError, match="identity"):
        review.review(source, tmp_path)


@pytest.mark.parametrize("change", [
    lambda d: d.update(mode="LIVE"), lambda d: d["summary"].append(d["summary"][0]),
    lambda d: d["checks"].update(cash=1), lambda d: d["summary"][0].update(return_pct=float("nan")),
    lambda d: d["summary"][0].update(strategy="free text"), lambda d: d["summary"][0].update(missing=False),
])
def test_reject_before_provider_call(change):
    data = replay()
    change(data)
    with pytest.raises(ValueError):
        review._freeze(data)


def test_timeout_is_not_a_dual_review_and_resumes_only_missing_units(tmp_path, monkeypatch):
    source = tmp_path / "replay.json"
    source.write_text(json.dumps(replay()))
    calls = []

    def timeout_once(provider, prompt, timeout):
        calls.append(provider)
        if provider == "gemini" and calls.count(provider) == 1:
            raise subprocess.TimeoutExpired(["private", prompt], timeout)
        return fake_answer(provider, prompt, timeout)

    monkeypatch.setattr(review, "_ask", timeout_once)
    failed = review.review(source, tmp_path)
    assert failed["status"] == "FAILED" and failed["completed"] == 1
    assert failed["units"]["blind_gemini"]["error"] == "blind_gemini: TimeoutExpired"
    assert review.review(source, tmp_path)["status"] == "COMPLETE"
    assert calls.count("codex") == 2 and calls.count("gemini") == 3


def test_gemini_disallows_extra_turns_or_reusing_a_conversation(monkeypatch):
    monkeypatch.setattr(review, "find_agy_executable", lambda: "agy")
    monkeypatch.setenv("MYSQL_URL", "NEVER_SEND")

    def command(args, **kw):
        assert "MYSQL_URL" not in kw["env"]
        assert "--conversation" not in args and "--sandbox" in args and "--disable-slash-commands" in args
        assert not list(kw["cwd"].iterdir()) and kw["timeout"] == 60
        assert "--print" not in args and "synthetic" not in args
        assert args[args.index("--input-format")+1] == args[args.index("--output-format")+1] == "stream-json"
        assert "--json-schema" not in args and args[args.index("--model")+1] == review.GEMINI
        assert json.loads(args[args.index("--settings")+1])["permissions"]["deny"] == list(review.DENY)
        assert json.loads(kw["input"]) == {"event":"user","message":{"content":"synthetic"}}
        return SimpleNamespace(returncode=0, stdout=_events(turns=2))

    monkeypatch.setattr(subprocess, "run", command)
    with pytest.raises(RuntimeError, match="extra turns"):
        review._ask("gemini", "synthetic", 60)


def _events(*, turns=1, session="test", step=None):
    updates = [dict(event="step_update", step_update=dict(conversation_id="test", state="DONE", step_type=k))
               for k in ("user_input", "agent_response", "finish")]
    updates[1]["step_update"].update(step or {})
    stream = [dict(event="init", conversation_id="test",
                   init=dict(model=review.GEMINI, permission_mode="request-review")),
              *updates, dict(event="result", result=dict(conversation_id=session, status="SUCCESS",
                                                         num_turns=turns, response='{"answer":"OK"}'))]
    return b"\n".join(review._research_json(e) for e in stream)


def test_gemini_structured_stream_binds_one_isolated_session():
    assert review._gemini_result(_events()) == ('{"answer":"OK"}', review.GEMINI, "test")
    no_finish = b"\n".join(line for line in _events().splitlines() if b'"finish"' not in line)
    assert review._gemini_result(no_finish) == ('{"answer":"OK"}', review.GEMINI, "test")
    for bad in (dict(session="other"), dict(turns=True), dict(step={"tool_info":{}}),
                dict(step={"step_type":"command"}), dict(step={"conversation_id":"other"}),
                dict(step={"subagent_info":{}}), dict(step={"state":"ACTIVE"})):
        with pytest.raises(RuntimeError):
            review._gemini_result(_events(**bad))


def simulation():
    day = "2025-01-02"
    accounts = {}
    for key in ("Plan_B", "challenger_fast_t2", "challenger_intraday_rev", "challenger_steady_defense"):
        accounts[key] = dict(initial=50000, stored_review="COMPLETE", effective_days=0, closed_count=0,
                             pending_count=0, realized_pnl=0, cash=50000, entry_cost=0, entry_fees=0, positions=[],
                             market_value=0, equity=50000, return_pct=0, nav=1, unrealized_after_entry_fee=0,
                             accounting_check="MATCH", auction=dict(status="BLOCKED", trade_date=day,
                                                                 reason="NO_VERIFIED_AUCTION_FREEZE"))
    position = dict(code="000111", recorded_reference=10, signal_at=day+" 13:00:25", modeled_entry=day+" 13:01:00",
                    volume_shares=80000, entry_price=10, close=10.1, limit_up=11, limit_down=9, entry_688=False,
                    budget=8750, quantity=800, minute_count=240, daily_source_time=day+" 15:00:00", participation_pct=1,
                    gross=8000, entry_fee=45.08, stamp_tax=0, cost=8045.08, cash_after=41954.92,
                    market_value=8080, unrealized_after_entry_fee=34.92)
    accounts["challenger_intraday_rev"].update(
        auction=dict(status="NOT_APPLICABLE"), effective_days=1, positions=[position], entry_cost=8045.08,
        entry_fees=45.08, cash=41954.92, market_value=8080, equity=50034.92, return_pct=.06984, nav=1.0007,
        unrealized_after_entry_fee=34.92)
    return dict(trade_date=day, scope="仅四个模拟账户，当前版本，不合并历史快照", costs=dict(review.ACCOUNT),
                accounts=accounts, comparison_status="BLOCKED", paired_valid_days=0, notes="NEVER_SEND",
                price_evidence=dict(qualified_minutes=240, daily_rows=1, provider="qmt_datadir", quality="VERIFIED",
                                    permission="SUPPORTED", minute_source_time_equals_bar_time=True),
                signal_reference_check=dict(status="UNKNOWN", snapshot_rows=0, quote_rows=0))


def test_local_simulation_review_only_sends_anonymous_counts_and_categories(tmp_path, monkeypatch):
    source = tmp_path / "NEVER_SEND.json"
    source.write_bytes(review._research_json(simulation()))
    calls = []

    def ask(provider, prompt, timeout):
        calls.append(json.loads(prompt))
        task = calls[-1]
        assert task["response_schema"] == review.SIMULATION_SCHEMA
        assert all(x not in prompt for x in ("NEVER_SEND", "000111", "50034", "challenger", "2025", "8045"))
        if task["round"] == "cross":
            assert task["objection"] == {"risk": "TIMING", "test": "DELAY_FILL"}
        else:
            assert "objection" not in task
        raw = json.dumps(dict(reply="BLIND" if task["round"] == "blind" else "UNRESOLVED",
                              risk="TIMING", test="DELAY_FILL", evidence="NEVER_SEND", hypothesis="NEVER_SEND"))
        return raw, {"raw_sha256": review._sha256(raw.encode())}

    monkeypatch.setattr(review, "_ask", ask)
    outcome = review.review_simulation(source, tmp_path)
    assert outcome["status"] == "COMPLETE" and len(calls) == 4
    assert outcome["trading_allowed"] is False and outcome["strategy_approval"] == "NOT_GRANTED"
    assert outcome["evidence"]["comparison_status"] == "BLOCKED" and not outcome["evidence"]["paired_valid_days"]
    assert outcome["evidence"]["signal_reference_verified"] is False
    assert all(call["evidence"] == outcome["evidence"] for call in calls)
    assert review.review_simulation(source, tmp_path)["completed"] == len(calls) == 4


@pytest.mark.parametrize("mutation", [
    lambda d, a, p: a.update(cash=42), lambda d, a, p: a.update(real_order_authority=True),
    lambda d, a, p: p.update(entry_fee=0), lambda d, a, p: p.update(code="688111"),
    lambda d, a, p: p.update(modeled_entry=p["signal_at"]), lambda d, a, p: p.update(volume_shares=10),
    lambda d, a, p: d.update(paired_valid_days=1), lambda d, a, p: d["price_evidence"].update(qualified_minutes=239),
    lambda d, a, p: d["accounts"]["Plan_B"]["auction"].update(status="COMPLETE"),
])
def test_invalid_simulation_stops_before_cli(tmp_path, mutation):
    data = simulation()
    account = data["accounts"]["challenger_intraday_rev"]
    mutation(data, account, account["positions"][0])
    source = tmp_path / "input.json"
    source.write_bytes(review._research_json(data))
    with patch.object(review, "_ask") as ask, pytest.raises(ValueError, match="simulation evidence"):
        review.review_simulation(source, tmp_path)
    ask.assert_not_called()


@pytest.mark.parametrize("change", [
    {"best_pnl_cny": -100}, {"ex_best_pct": .8}, {"best_pnl_cny": "private"},
    {"ex_best_pct": float("inf")}, {"missing": 1}, {"trades": 0}, {"open_positions": 1},
])
def test_reject_inconsistent_best_trade_evidence(change):
    data = replay()
    row = data["summary"][0]
    row.update(best_pnl_cny=100., ex_best_pct=1.)
    row.update(change)
    with pytest.raises(ValueError, match="contribution"):
        review._freeze(data)
    row.update(best_pnl_cny=None, ex_best_pct=None)
    evidence = review._freeze(data)["summary"][0]
    assert evidence["best_pnl_cny"] is evidence["ex_best_pct"] is None


def test_legacy_policy_grid_is_frozen_without_inventing_metrics():
    data = replay()
    names = sorted(review._ARCHIVED_POLICIES)
    data.update(request={"history_from": 2024}, policies=dict.fromkeys(names))
    data["summary"].extend(dict(row, strategy=name) for name in names for row in data["summary"][:3])
    result = review._freeze(data)
    assert len(result["summary"]) == 78 and "incomplete_grid" not in result["observations"]
    assert all("ex_best_pct" not in row for row in result["summary"])
    data["policies"].pop(names[0])
    with pytest.raises(ValueError, match="policy roster"):
        review._freeze(data)
    data["policies"]["PRIVATE"] = {}
    with pytest.raises(ValueError, match="policy roster"):
        review._freeze(data)


def test_expanded_dual_review_preserves_aggregate_precision_and_fits_windows(tmp_path, monkeypatch):
    for name in ("G_REVERT","C_RESILIENT","C_TIGHT","C_FLUSH","C_TIME","MIX_RISK"):
        if name not in review.IDEAS:
            monkeypatch.setitem(review.IDEAS, name, dict(weight=.4, stop=.05, days=5))
    # This pre-stress diagnostic predates the all-eligible half-year reruns.
    snapshot = {n:p for n,p in review.policies().items() if n in review._BREADTH_POLICIES}
    names = (*review.STRATEGIES, *snapshot)
    monkeypatch.setattr(review, "STUDY_NAMES", names)
    monkeypatch.setitem(review.FIELDS["strategy"], "enum", list(names))
    monkeypatch.setattr(review, "find_agy_executable", lambda: r"C:\Program Files\AGY\agy.exe")
    rows = [dict(strategy=name, cost_bps=cost, trades=123, return_pct=-12.345678,
                 max_drawdown_pct=32.321987, max_close_drawdown_pct=32.321987, missing=0,
                 open_positions=0, eligible_days=153, decision_days=234, ex_best_pct=-37.037018,
                 best_pnl_cny=12345.67, trades_private="NEVER_SEND")
            for name in names for cost in reversed(review.COSTS)]
    rows[0].update(missing=1, open_positions=1, ex_best_pct=None, best_pnl_cny=None)
    data = replay()
    data.update(request={"history_from": 2024}, policies=snapshot, summary=rows,
                first40_summary=rows, middle40_summary=rows, recent_summary=rows,
                close_summary={str(y): [r for r in rows if r["strategy"] in review.IDEAS]
                               for y in range(2024, 2027)})
    source = tmp_path / "replay.json"
    source.write_text(json.dumps(data))
    prompts = []
    def call(provider, prompt, timeout):
        prompts.append(prompt)
        return fake_answer(provider, prompt, timeout)
    monkeypatch.setattr(review, "_ask", call)
    outcome = review.review(source, tmp_path)
    assert outcome["status"] == "COMPLETE" and len(prompts) == 4
    for prompt in prompts:
        public = json.loads(prompt)["evidence"]
        assert "NEVER_SEND" not in prompt
        assert public["summary"]["W1"][:2] == [153, 234]
        assert public["summary"]["W1"][-1][-4:] == [None, None, 1, 1]
        expected = [123, -12.345678, 32.321987, -37.037018, 12345.67]
        assert public["recent_summary"][public["minute_order"].index("MIX_RISK")][2] == expected
        assert public["close_only"]["2024"][public["close_order"].index("G_REVERT")] == expected
    _check_windows(prompts)


def _check_windows(prompts):
    prompt = max(prompts, key=len)
    args = review._gemini_command(120)
    wire = review._gemini_input(prompt)
    assert wire.count(b"\n") == 1 and json.loads(wire)["message"]["content"] == prompt
    length = len(subprocess.list2cmdline(args).encode("utf-16-le")) // 2
    print("Gemini command UTF-16 units", length, "stdin bytes", len(wire))
    assert length < 32767
    if sys.platform == "win32":
        # Exercise real CreateProcessW without invoking a model or passing non-synthetic data.
        probe = "import sys;print(len(sys.argv[-1]),flush=True);sys.stdout.buffer.write(sys.stdin.buffer.read())"
        proc = subprocess.run([sys.executable, "-c", probe, *args], input=wire,
                              check=True, capture_output=True, timeout=10)
        count, echoed = proc.stdout.split(b"\n", 1)
        assert int(count) == len(args[-1]) and echoed == wire
    with patch.object(review, "find_agy_executable", return_value="😀" * 16_384):
        with pytest.raises(ValueError, match="Windows command limit"):
            review._gemini_command(120)


def _check_codex_windows(ask, prompt):
    # Use the provider's actual command and stdin writer, with a local echo in place of the model.
    from tools import run_codex_web_bridge as bridge
    popen = subprocess.Popen
    probe = """import json, pathlib, sys
wire = sys.stdin.buffer.read()
schema = json.loads(pathlib.Path(sys.argv[sys.argv.index('--output-schema')+1]).read_bytes())
assert schema == json.loads(json.loads(wire)['messages'][0]['content'])['response_schema']
pathlib.Path(sys.argv[sys.argv.index('-o')+1]).write_bytes(wire)
"""

    def command(args, **kw):
        length = len(subprocess.list2cmdline(args).encode("utf-16-le")) // 2
        print("Codex command UTF-16 units", length)
        assert length < 32767 and args[-1] == "-" and prompt not in " ".join(args)
        return popen([sys.executable, "-c", probe, *args], **kw)

    with patch.object(bridge, "_find_codex_executable", return_value=r"C:\Program Files\Codex\codex.exe"), \
            patch.object(review._Reviewer, "version", return_value="offline"), \
            patch.object(review._Reviewer, "environment_with_route", return_value=(None, {})), \
            patch.object(subprocess, "Popen", command):
        wire, _ = ask("codex", prompt, 15)
    print("Codex stdin bytes", len(wire.encode()))
    assert len(wire.encode()) <= bridge.RESEARCH_MAX_INPUT_BYTES
    assert json.loads(wire)["messages"] == [{"role":"user", "content":prompt}]


def test_single_winner_roster_remains_readable():
    data = replay()
    data.update(request={"history_from": 2024}, policies=dict.fromkeys(review._SINGLE_WINNER_POLICIES))
    data["summary"].extend(dict(row, strategy=name) for name in data["policies"] for row in data["summary"][:3])
    evidence = review._freeze(data)
    assert len(evidence["summary"]) == 96 and "incomplete_grid" not in evidence["observations"]
    assert all("top3_count" not in row for row in evidence["summary"])


@pytest.mark.parametrize("size", [45, 61, 81, 93, 108, 128, 156, 184])
def test_full_stress_review_redacts_orders_and_fits_windows(tmp_path, monkeypatch, size):
    ask = review._ask
    monkeypatch.setattr(review, "find_agy_executable", lambda: r"C:\Program Files\AGY\agy.exe")
    halves = size >= 61
    roster = {45:review._THREE_WINNER_POLICIES, 61:review._HALF_WINNER_POLICIES,
              81:review._BREADTH_POLICIES, 93:review._PULLBACK_POLICIES, 108:review._SMOOTH_POLICIES,
              128:review._COHORT_POLICIES, 156:review._BUDGET_POLICIES,
              184:review._SLOT_POLICIES}[size]
    snapshot = {n:p for n,p in review.policies().items() if n in roster}
    assert len(snapshot) + len(review.STRATEGIES) == size
    h1, h2 = 40.12346, 43.144214
    annual = round(h1 + h2 + h1*h2/100, 6)
    rows = [dict(strategy=name, cost_bps=cost, trades=123, open_positions=0, missing=0,
                 return_pct=annual, max_drawdown_pct=9.987654, max_close_drawdown_pct=9.987654,
                 eligible_days=153, decision_days=234, best_pnl_cny=12345.67,
                 ex_best_pct=round(annual-12345.67/500, 6), top3_count=3, top3_pnl_cny=34567.89,
                 ex_top3_pct=round(annual-34567.89/500, 6), h1_trades=63, h1_return_pct=h1,
                 h2_trades=60, h2_return_pct=h2, raw_data="NEVER_SEND")
            for name in (*review.STRATEGIES, *snapshot) for cost in review.COSTS]
    if halves:
        start = round(50000 + h1 * 500, 2)
        for row in rows:
            row.update(h1_start_equity=50000., h2_start_equity=start, cross_half_position=False,
                       h1_top3_count=3, h2_top3_count=3, h1_top3_pnl_cny=17555.45, h2_top3_pnl_cny=17611.13,
                       h1_ex_top3_pct=round(h1-17555.45/500,6), h2_ex_top3_pct=round(h2-17611.13*100/start,6))
    data = replay()
    data.update(request={"history_from":2024, "capital":50000}, policies=snapshot, summary=rows,
                first40_summary=rows, middle40_summary=rows, recent_summary=rows, excluded_buy_prefixes=["688"],
                close_summary={str(y): [r for r in rows if r["strategy"] in review.IDEAS] for y in range(2024, 2027)},
                without_winner_summary=[dict(r, omitted_entry="NEVER_SEND") for r in rows if r["cost_bps"] >= 50],
                without_top3_summary=[dict(r, omitted_count=2, blocked_count=1, unreached_count=0,
                                           omitted_entries=["NEVER_SEND"] * 3, omission_reasons=["NEVER_SEND"] * 3)
                                      for r in rows if r["cost_bps"] == 100],
                etf_summary=dict(return_pct=12.345678, max_close_drawdown_pct=12.345678,
                                 order_count=120, unfilled=10, open_positions=0, missing=0))
    if halves:
        data["without_half_top3_summary"] = [
            dict(r, omitted_count=5, omitted_entries=["NEVER_SEND"]*6, omission_reasons=["NEVER_SEND"]*6)
            for r in data["without_top3_summary"]]
    if size >= 93:
        data["half_top3_scope"] = "ALL_ELIGIBLE"
        data["request"]["auction_digest"] = "NEVER_SEND"
        # Non-control with a failing static H1 still gets its own full-path counterfactual.
        first = next(r for r in rows if r["strategy"] == "PB_FIRST" and r["cost_bps"] == 100)
        first.update(h1_top3_pnl_cny=21000., h1_ex_top3_pct=round(h1-42, 6))
    if size >= 128:
        data["request"]["industry_digest"] = "NEVER_SEND"
    if size == 108:
        six = {r["strategy"]: r for r in data["without_half_top3_summary"]}
        six["SM_WEAK"]["max_drawdown_pct"] = 10.000001
        # A profitable full year cannot hide a loss in the replayed second half.
        year = round(h1 - 1 - h1/100, 6)
        six["SM_MARKET"].update(h2_return_pct=-1., h2_ex_top3_pct=round(-1-17611.13*100/start,6),
                                return_pct=year, ex_best_pct=round(year-12345.67/500,6),
                                ex_top3_pct=round(year-34567.89/500,6))
    source = tmp_path / "replay.json"
    source.write_text(json.dumps(data))
    prompts = []
    def call(provider, prompt, timeout):
        prompts.append(prompt)
        return fake_answer(provider, prompt, timeout)
    monkeypatch.setattr(review, "_ask", call)
    outcome = review.review(source, tmp_path)
    assert outcome["status"] == "COMPLETE" and len(prompts) == 4
    assert "NEVER_SEND" not in json.dumps(outcome["evidence"])
    assert outcome["strategy_approval"] == "NOT_GRANTED"
    for prompt in prompts:
        task = json.loads(prompt)
        public = task["evidence"]
        assert "NEVER_SEND" not in prompt and "09:32" in task["rules"]
        assert set(task["response_schema"]["properties"]["strategy"]["enum"]) == set(review.STRATEGIES) | roster
        if size == 156:
            assert all(n in task["rules"] for n in ("FB_STEADY", "FB_ASYM", "FB_PULL", "FB_DIFF", "定额", "中上协"))
        elif size == 184:
            names = roster - review._BUDGET_POLICIES
            assert len(names) == 28
            assert names & review.IDEAS.keys() == {"FB_DRIFT","FB_FLOW","FB_RETEST","FB_ROTATE"}
            assert all(n in task["rules"] for n in (
                "FB_DRIFT", "FB_FLOW", "FB_RETEST", "FB_ROTATE", "单仓", "不因", "递补", "10000元",
                "_FAST", "_SHORT", "_SMALL", "6500元", "_TRAIL", "7%", "2.5%", "_CONFIRM",
                "09:31", "09:32", "_FLOAT", "20%", "冷却9", "跳六单", "中上协"))
            assert all(public["half_stress_100"][n] == public["half_stress_100"]["CT_GREEN"] for n in names)
        elif size == 128:
            assert "FB_" not in prompt
            assert all(n in task["rules"] for n in ("NC_BREAK", "NC_RS", "跳六单", "中上协"))
        elif size == 108:
            assert all(n in task["rules"] for n in (*review._SMOOTH_NAMES, "CG_SMOOTH", "09:31", "09:32", "MA20"))
            assert public["half_stress_100"]["SM_WEAK"][7:9] == ["PASS", "FAIL"]
            assert public["half_stress_100"]["SM_WEAK"][12][2] == 10.000001
            market = public["half_stress_100"]["SM_MARKET"]
            assert market[7:9] == ["PASS", "FAIL"] and market[12][1] > 0 and market[12][6] == -1
            assert public["half_stress_100"]["SM_FIRST"][7:9] == ["PASS", "PASS"]
        else:
            assert not any(n in prompt for n in review._SMOOTH_NAMES)
        if size >= 93:
            assert public["half_top3_scope"] == "ALL_ELIGIBLE"
            assert all(k in task["rules"] for k in (*review._PULLBACK_NAMES, "CG_TILT", "09:30", "14:50",
                                                   "净分红", "1.5%", "MA10>MA20"))
            assert "09:26" not in task["rules"]
            first_group = public["half_stress_100"]["PB_FIRST"]
            assert first_group[8] == "FAIL" and first_group[9][-1] < 0 and first_group[12][1] > 0
        else:
            assert "half_top3_scope" not in public and "PB_FIRST" not in prompt
        if halves:
            assert task["response_schema"]["properties"]["cost_bps"]["enum"] == [50,100]
            assert len(public["half_stress_100"]) == size >= 61
            assert public["half_stress_100"].keys() == set(review.STRATEGIES) | set(snapshot)
            if size >= 81:
                assert all(name in task["rules"] for name in ("GW_CONFIRM","GW_CLOSE","GW_VWAP","15:00","10:30"))
                assert len(prompt.encode("utf-16-le")) // 2 >= 32767
                assert public["half_stress_100"]["GW_CONFIRM"] == public["half_stress_100"]["CT_GREEN"]
            assert "close_only" not in public and "etf_monthly" not in public
            group = public["half_stress_100"]["CT_GREEN"]
            assert group[7:9] == ["PASS","PASS"]
            assert group[10] == [60,h2,start,3,17611.13,rows[0]["h2_ex_top3_pct"]]
            assert group[11][3:7] == [63,h1,60,h2]
            assert group[12][8:11] == [5,1,0]
            assert group[13:] == [[123,annual,9.987654]]*4
            assert "这六单" in task["rules"]
            continue
        assert len(public["stress_100"]) == 45
        assert public["stress_100"]["C_TIME"] == [63,h1,60,h2,3,34567.89,rows[0]["ex_top3_pct"],"PASS"]
        assert public["omit_top3"]["C_TIME"] == [123,annual,9.987654,0,0,2,1,0]
        assert "因缺口未触及数" in public["notes"] and "未触及买单均未知" in task["rules"]
        assert [r[0] for r in public["omit_max"]["C_TIME"]] == [50,100]
        assert "CT_CONFIRM" in public["minute_order"] and "CT_CONFIRM" not in public["close_order"]
    _check_windows(prompts)
    if size == 184:
        _check_codex_windows(ask, max(prompts, key=len))
        altered = dict(snapshot, FB_DRIFT_FAST=dict(snapshot["FB_DRIFT_FAST"], cooldown=9))
        with pytest.raises(ValueError, match="research policy snapshot"):
            review._freeze(dict(data, policies=altered))
    if size >= 93:
        # A daily-only substitution, or a lost cost slot in a diagnostic window,
        # must fail before either CLI receives the evidence.
        if size == 93:
            data["close_summary"]["2024"].append(dict(rows[0], strategy="SM_DD"))
            source.write_text(json.dumps(data))
            with pytest.raises(ValueError, match="daily scenario outside"):
                review.review(source, tmp_path / "mixed")
            data["close_summary"]["2024"].pop()
        data["recent_summary"] = rows[:-1]
        source.write_text(json.dumps(data))
        with pytest.raises(ValueError, match="incomplete scenario grid"):
            review.review(source, tmp_path / "missing-cost")
        data["recent_summary"] = rows
        data["without_half_top3_summary"] = [
            r for r in data["without_half_top3_summary"] if r["strategy"] != "PB_FIRST"]
        source.write_text(json.dumps(data))
        with pytest.raises(ValueError, match="incomplete scenario grid"):
            review.review(source, tmp_path / "incomplete")
        assert len(prompts) == 4


def test_historical_half_roster_rejects_missing_or_replaced_groups():
    data = replay()
    policies = dict.fromkeys(review._HALF_WINNER_POLICIES)
    data.update(request={"history_from": 2025}, policies=policies)
    policies.pop("CG_TILT")
    for extra in (None, "GW_CONFIRM", "PRIVATE"):
        if extra:
            policies[extra] = {}
        with pytest.raises(ValueError, match="policy roster"):
            review._freeze(data)
        policies.pop(extra, None)


@pytest.mark.parametrize("roster, bad, replacement", [
    (review._BREADTH_POLICIES, "GW_HIGH", "PB_TIME"),
    (review._PULLBACK_POLICIES, "PB_SPACE", "PB_OTHER"),
    (review._PULLBACK_POLICIES, "PB_SPACE", "SM_SPACE"),
    (review._SMOOTH_POLICIES, "SM_RANGE", "SM_OTHER"),
    (review._COHORT_POLICIES, "NC_RS", "FB_DRIFT"),
    (review._SLOT_POLICIES, "FB_ROTATE_FLOAT", "FB_ROTATE_OTHER"),
])
def test_reject_mixed_policy_rosters(roster, bad, replacement):
    data = replay()
    data.update(request={"history_from": 2025}, policies=dict.fromkeys(roster))
    data["policies"].pop(bad)
    data["policies"][replacement] = {}
    with pytest.raises(ValueError, match="policy roster"):
        review._freeze(data)


def test_smooth_rules_must_match_the_registered_variant():
    data = replay()
    snapshot = dict(review.policies())
    snapshot["SM_LONG"] = dict(snapshot["SM_LONG"], days=5)
    data.update(request={"history_from": 2025}, policies=snapshot,
                half_top3_scope="ALL_ELIGIBLE", without_half_top3_summary=[])
    with pytest.raises(ValueError, match="research policy snapshot"):
        review._freeze(data)


def test_half_top3_scope_is_bound_to_policy_roster():
    data = replay()
    data.update(request={"history_from": 2025}, policies=dict.fromkeys(review._PULLBACK_POLICIES))
    with pytest.raises(ValueError, match="all-eligible"):
        review._freeze(data)
    data.update(without_half_top3_summary=[], half_top3_scope="PRIVATE")
    with pytest.raises(ValueError, match="all-eligible"):
        review._freeze(data)
    data.update(half_top3_scope="ALL_ELIGIBLE", policies=dict.fromkeys(review._BREADTH_POLICIES))
    with pytest.raises(ValueError, match="archived replay"):
        review._freeze(data)
    data.pop("half_top3_scope")
    data["summary"][0]["strategy"] = "PB_LOCK"
    with pytest.raises(ValueError, match="unknown or duplicate scenario"):
        review._freeze(data)
