"""Offline verification: no real provider, account or project data."""
import json
import subprocess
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
