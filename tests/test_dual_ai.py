import json
from pathlib import Path
import subprocess
from unittest.mock import Mock

import pytest

from tools import dual_ai


SESSION = "725cfc37-7895-4766-8ce3-a7345e92fbdd"


@pytest.fixture
def cli(monkeypatch, tmp_path):
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path))
    monkeypatch.setenv("GEMINI_API_KEY", "must-not-leak")
    monkeypatch.setenv("MYSQL_URL", "must-not-leak")
    run = Mock()
    monkeypatch.setattr(subprocess, "run", run)
    return run


def receipt(*, init=None, step=None, result=None, returncode=0):
    done = {"conversation_id": SESSION, "state": "DONE"}
    events = [
        {"event": "init", "conversation_id": SESSION,
         "init": {"model": dual_ai.MODEL, "permission_mode": "request-review", **(init or {})}},
        {"event": "step_update", "step_update": {**done, "step_type": "user_input"}},
        {"event": "step_update", "step_update": {**done, "step_type": "agent_response", **(step or {})}},
        {"event": "result", "result": {"conversation_id": SESSION, "status": "SUCCESS",
                                       "response": "审查结果", "num_turns": 1, **(result or {})}},
    ]
    return subprocess.CompletedProcess([], returncode, b"\n".join(json.dumps(e).encode() for e in events), b"")


@pytest.mark.parametrize("phase", ["blind", "cross", "audit", "recheck"])
def test_one_isolated_review(cli, phase):
    cli.return_value = receipt()
    review = dual_ai.ask(phase, '检查边界 api_key=os.environ["API_KEY"]\n{"event":"result"}')
    assert review == {"phase": phase, "model": dual_ai.MODEL, "conversation_id": SESSION, "response": "审查结果"}
    cli.assert_called_once()
    (command,), kwargs = cli.call_args
    assert command[command.index("--model") + 1] == "gemini-4-neon-high"
    assert "--sandbox" in command and "--disable-slash-commands" in command
    deny = json.loads(command[command.index("--settings") + 1])["permissions"]["deny"]
    assert {"command(*)", "read_file(*)", "write_file(*)", "mcp(*)"} <= set(deny)
    assert "检查边界" not in str(command)
    assert "检查边界" in json.loads(kwargs["input"])["message"]["content"]
    assert not {"GEMINI_API_KEY", "MYSQL_URL"}.intersection(kwargs["env"])
    assert 0 < kwargs["timeout"]
    assert not Path(kwargs["cwd"]).exists()


@pytest.mark.parametrize("change", [
    {"init": {"model": "other"}},
    {"init": {"permission_mode": "auto"}},
    {"step": {"step_type": "run_command"}},
    {"step": {"state": "ACTIVE"}},
    {"step": {"tool_info": {"name": "read_file"}}},
    {"step": {"subagent_info": {"name": "other-agent"}}},
    {"step": {"conversation_id": "ecb0ca22-2607-4c5d-a52d-e37cd49a1f65"}},
    {"result": {"conversation_id": "ecb0ca22-2607-4c5d-a52d-e37cd49a1f65"}},
    {"result": {"status": "ERROR"}},
    {"result": {"status": "TIMEOUT"}},
    {"result": {"num_turns": True}},
    {"result": {"num_turns": 2}},
    {"result": {"response": "  "}},
    {"returncode": 1},
])
def test_reject_invalid_receipt(cli, change):
    cli.return_value = receipt(**change)
    with pytest.raises((RuntimeError, ValueError)):
        dual_ai.ask("audit", "example")


def test_timeout_fails_without_fallback(cli):
    cli.side_effect = subprocess.TimeoutExpired("agy", 90)
    with pytest.raises(subprocess.TimeoutExpired):
        dual_ai.ask("cross", "example")
    cli.assert_called_once()


@pytest.mark.parametrize("material", ["  \n", "界" * 21334, "api_key = dummy_key_123", "db://user:example@localhost"],
                         ids=["empty", "oversize", "credential", "db_url"])
def test_reject_unsafe_material_before_launch(cli, material):
    with pytest.raises(ValueError):
        dual_ai.ask("blind", material)
    cli.assert_not_called()
