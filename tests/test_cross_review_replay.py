"""Offline verification: no real provider, account or project data."""
import json
import subprocess
import sys
from types import SimpleNamespace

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
        return SimpleNamespace(returncode=0, stdout=b'{"status":"SUCCESS","num_turns":2,"response":"{}"}')

    monkeypatch.setattr(subprocess, "run", command)
    with pytest.raises(RuntimeError, match="extra turns"):
        review._ask("gemini", "synthetic", 60)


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
    names = (*review.STRATEGIES, *review.policies())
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
    data.update(request={"history_from": 2024}, policies=review.policies(), summary=rows,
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
        assert public["recent_summary"]["MIX_RISK"][3] == expected
        assert public["close_only"]["2024"]["G_REVERT"][2] == expected
    args = review._gemini_command(max(prompts, key=len), 120)
    length = len(subprocess.list2cmdline(args).encode("utf-16-le")) // 2
    print("Gemini command UTF-16 units", length)
    assert length < 32767
    if sys.platform == "win32":
        # Exercise real CreateProcessW without invoking a model or passing non-synthetic data.
        proc = subprocess.run([sys.executable, "-c", "import sys;print(len(sys.argv[-1]))", *args],
                              check=True, capture_output=True, timeout=10)
        assert int(proc.stdout) == len(args[-1])
    with pytest.raises(ValueError, match="Windows command limit"):
        review._gemini_command("😀" * 16_384, 120)
