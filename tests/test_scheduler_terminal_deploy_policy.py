"""Policy tests for O(1) top-level job-log boundary checks in production_deploy.sh."""
from __future__ import annotations

import builtins
from pathlib import Path
import re
import stat
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[1]
DEPLOY_SCRIPT = ROOT / "deploy" / "production_deploy.sh"


def _source() -> str:
    return DEPLOY_SCRIPT.read_text(encoding="utf-8")


def _body(name: str) -> str:
    src = _source()
    return src.split(name + "() {", 1)[1].split("\n}\n", 1)[0]


def _script(name: str) -> str:
    match = re.search(r"<<'PY' \|\| return 2\n(.*?)\nPY", _body(name), re.S)
    assert match is not None
    return match.group(1)


class _FakeStat(SimpleNamespace):
    pass


class _PosixModel:
    O_RDONLY = 0
    O_DIRECTORY = 1
    O_NOFOLLOW = 2
    O_CLOEXEC = 4

    def __init__(self) -> None:
        self.nodes: dict[str, dict[str, int]] = {
            "/jobs": {"st_mode": stat.S_IFDIR | 0o700, "st_uid": 41, "st_gid": 42, "st_ino": 1, "st_dev": 1, "st_nlink": 2}
        }
        self.handles: dict[int, str] = {}
        self.next_fd = 10
        self.lstat_calls: list[str] = []

    def directory(self, path: str, *, mode: int = 0o700, uid: int = 41, gid: int = 42) -> dict[str, int]:
        node = {"st_mode": stat.S_IFDIR | mode, "st_uid": uid, "st_gid": gid, "st_ino": len(self.nodes) + 1, "st_dev": 1, "st_nlink": 2}
        self.nodes[path] = node
        return node

    def _path(self, path: str, dir_fd: int | None) -> str:
        if dir_fd is None:
            return path
        return self.handles[dir_fd].rstrip("/") + "/" + path

    def open(self, path: str, flags: int, dir_fd: int | None = None) -> int:
        resolved = self._path(path, dir_fd)
        if resolved not in self.nodes:
            raise FileNotFoundError(resolved)
        fd = self.next_fd
        self.next_fd += 1
        self.handles[fd] = resolved
        return fd

    def close(self, fd: int) -> None:
        del self.handles[fd]

    def lstat(self, path: str, dir_fd: int | None = None) -> _FakeStat:
        resolved = self._path(path, dir_fd)
        self.lstat_calls.append(resolved)
        if resolved not in self.nodes:
            raise FileNotFoundError(resolved)
        return _FakeStat(**self.nodes[resolved])

    def listdir(self, fd: int) -> list[str]:
        raise AssertionError("prepare_probiga_job_log_root must not walk directory trees")


def _run_prepare(model: _PosixModel) -> None:
    real_import = builtins.__import__

    def fake_import(module, *args, **kwargs):
        if module == "os":
            return model
        if module == "sys":
            return SimpleNamespace(argv=["-", "/jobs", "41", "42"])
        return real_import(module, *args, **kwargs)

    ns = {"__builtins__": dict(vars(builtins), __import__=fake_import)}
    exec(compile(_script("prepare_probiga_job_log_root"), "prepare_probiga_job_log_root", "exec"), ns)


def test_deep_job_log_tree_validators_are_removed():
    src = _source()
    assert "validate_scheduler_terminal_job_log_tree" not in src
    assert "validate_exposure_risk_job_checkpoint_tree" not in src
    migrate = _body("migrate_probiga_job_log_legacy_modes")
    assert 'name == "scheduler-terminal"' in migrate
    assert "-name acquisition-shards -o -name scheduler-terminal" in migrate


def test_prepare_job_log_root_checks_top_level_subdirs_without_tree_walk():
    model = _PosixModel()
    model.directory("/jobs/scheduler-terminal", mode=0o700)
    model.directory("/jobs/acquisition-shards", mode=0o700)
    model.directory("/jobs/exposure-event-risk-watch-v1", mode=0o750)
    model.directory("/jobs/analysis-execution-diagnostics", mode=0o755)
    model.directory("/jobs/upper-limit-history", mode=0o700)
    model.directory("/jobs/external-market", mode=0o700)
    _run_prepare(model)
    assert not model.handles
    assert len(model.lstat_calls) == 6


@pytest.mark.parametrize(
    "subdir,field,value",
    [
        ("scheduler-terminal", "st_uid", 99),
        ("scheduler-terminal", "st_gid", 99),
        ("scheduler-terminal", "st_mode", stat.S_IFDIR | 0o755),
        ("scheduler-terminal", "st_mode", stat.S_IFLNK | 0o700),
        ("acquisition-shards", "st_mode", stat.S_IFREG | 0o600),
        ("exposure-event-risk-watch-v1", "st_uid", 0),
    ],
)
def test_prepare_job_log_root_still_rejects_unsafe_top_level_subdirs(subdir, field, value):
    model = _PosixModel()
    node = model.directory(f"/jobs/{subdir}")
    node[field] = value
    with pytest.raises(SystemExit):
        _run_prepare(model)
    assert not model.handles
