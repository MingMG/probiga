from __future__ import annotations

from pathlib import Path

import pytest

from server.common import process_env
from server.common.adata_release import AdataReleaseError


def test_windows_qmt_edge_child_env_does_not_require_linux_adata(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setenv("PROBIGA_SCHEDULER_EXECUTOR_ROLE", "qmt_windows_edge")
    shared_path = tmp_path / "shared"
    monkeypatch.setenv(
        "PYTHONPATH",
        str(tmp_path / "adata")
        + process_env.os.pathsep
        + str(shared_path),
    )
    monkeypatch.setattr(process_env, "_windows_qmt_edge_runtime", lambda: True)
    monkeypatch.setattr(
        process_env,
        "resolve_adata_source",
        lambda _root: (_ for _ in ()).throw(
            AssertionError("Linux adata release must not be resolved")
        ),
    )

    env = process_env.build_child_env(tmp_path)

    python_paths = env["PYTHONPATH"].split(process_env.os.pathsep)
    assert python_paths[0] == str(tmp_path)
    assert str(tmp_path / "adata") not in python_paths
    assert str(shared_path) in python_paths
    assert env["PYTHONDONTWRITEBYTECODE"] == "1"


def test_windows_scheduler_head_drift_watcher_drains_only_on_clean_advance(tmp_path: Path) -> None:
    import threading
    from tools import run_primary_scheduler_windows as runner

    old_sha = "a" * 40
    new_sha = "b" * 40
    # Dirty tree must not trigger reload
    stop_dirty = threading.Event()
    calls_dirty: list[str] = []
    seq = iter([(new_sha, False), (old_sha, True), (new_sha, True)])
    runner._watch_git_head_drift(
        tmp_path,
        old_sha,
        stop_dirty,
        lambda: calls_dirty.append("drift"),
        interval_seconds=0.01,
        head_reader=lambda _r: next(seq),
    )
    assert calls_dirty == ["drift"]
    assert stop_dirty.is_set()


def test_static_unbound_local_gate_catches_hot_data_bug_and_accepts_clean_code() -> None:
    import ast
    from tools.full_system_health_audit import _scan_function_unbound_locals

    buggy = ast.parse(
        "def f(flag):\n"
        "    if flag and observed_at == 'x':\n"
        "        observed_at = 'y'\n"
    ).body[0]
    clean = ast.parse(
        "def g(flag, today):\n"
        "    if flag and today == 'x':\n"
        "        observed_at = 'y'\n"
        "    vals = [i for i in range(3)]\n"
        "    return vals\n"
    ).body[0]
    assert any(var == "observed_at" for _, _, _, var in _scan_function_unbound_locals(buggy, "buggy.py"))
    assert _scan_function_unbound_locals(clean, "clean.py") == []


def test_other_production_roles_still_require_sealed_adata(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setenv("PROBIGA_SCHEDULER_EXECUTOR_ROLE", "linux_standalone")
    monkeypatch.delenv("PROBIGA_ADATA_SOURCE_DIR", raising=False)
    monkeypatch.delenv("PROBIGA_EXPECTED_ADATA_SHA", raising=False)
    monkeypatch.delenv("PROBIGA_EXPECTED_ADATA_TREE_SHA256", raising=False)

    with pytest.raises(
        AdataReleaseError,
        match="production adata release source and both expected hashes",
    ):
        process_env.build_child_env(tmp_path)
