#!/usr/bin/env bash
# Production deployment logic invoked by the installed root-owned broker.
# Inputs are passed explicitly through the broker's sealed environment contract.
# ERR inheritance catches failures inside preparation helpers. rollback()
# fences child shells by BASHPID so a subshell cannot perform system rollback.
set -Eeuo pipefail
# The SSH transport can close before its remote process group receives HUP or
# TERM.  Keep shell builtins from dying with 141 so ERR can enter the durable
# failure handler, which immediately detaches all further output.
trap '' PIPE
umask 022
unset BASH_ENV ENV CDPATH GLOBIGNORE 2>/dev/null || true
unset GIT_DIR GIT_WORK_TREE GIT_COMMON_DIR GIT_INDEX_FILE GIT_OBJECT_DIRECTORY \
  GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_CONFIG_GLOBAL GIT_CONFIG_SYSTEM \
  GIT_CONFIG_COUNT GIT_SSH GIT_SSH_COMMAND GIT_NAMESPACE \
  GIT_CEILING_DIRECTORIES GIT_DISCOVERY_ACROSS_FILESYSTEM 2>/dev/null || true
unset PIP_CONFIG_FILE PIP_INDEX_URL PIP_EXTRA_INDEX_URL PIP_TRUSTED_HOST \
  PIP_TARGET PIP_PREFIX PIP_USER PIP_CACHE_DIR PYTHONHOME PYTHONSTARTUP \
  PYTHONUSERBASE PYTHONINSPECT 2>/dev/null || true

REPOSITORY_ROOT=/opt/ProBigA

# Every Git call in this engine resolves to the absolute executable under a
# new, fixed environment.  This applies even when helpers run from an `if` or
# rollback context and prevents replace refs, alternate object databases,
# caller config, hooks, fsmonitor helpers, and external diff drivers.  The
# legacy live checkout predates the root broker and may be owned by its service
# account, so trust that one exact path for this process without mutating any
# global or system Git configuration.
git() {
  /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin \
    HOME=/var/empty \
    LANG=C.UTF-8 LC_ALL=C.UTF-8 \
    GIT_CONFIG_NOSYSTEM=1 \
    GIT_CONFIG_GLOBAL=/dev/null \
    GIT_ATTR_NOSYSTEM=1 \
    GIT_OPTIONAL_LOCKS=0 \
    GIT_TERMINAL_PROMPT=0 \
    /usr/bin/git --no-replace-objects \
      -c "safe.directory=$REPOSITORY_ROOT" \
      -c core.hooksPath=/dev/null \
      -c core.fsmonitor=false \
      -c diff.external= \
      -c protocol.file.allow=never \
      "$@"
}

assert_root_owned_bare_cache() {
  local cache="$1"
  local expected_remote="$2"
  local unsafe
  test -d "$cache" || return 1
  test ! -L "$cache" || return 1
  test "$(readlink -f "$cache")" = "$cache" || return 1
  test "$(git --git-dir="$cache" rev-parse --is-bare-repository)" = true || \
    return 1
  test "$(git --git-dir="$cache" remote get-url origin)" = \
    "$expected_remote" || return 1
  unsafe="$(find -P "$cache" -xdev \
    \( ! -user root -o ! -group root -o -perm /022 \) -print -quit)" || \
    return 1
  test -z "$unsafe" || return 1
  test ! -e "$cache/objects/info/alternates" || return 1
  test ! -e "$cache/objects/info/http-alternates" || return 1
  test ! -e "$cache/info/attributes" || return 1
  test ! -e "$cache/refs/replace" || return 1
  test -z "$(git --git-dir="$cache" for-each-ref \
    --format='%(refname)' refs/replace)" || return 1
  if [ -d "$cache/hooks" ]; then
    # The installed v2 broker initialized this root-owned mirror with Git's
    # stock `*.sample` hook templates.  They are not hook entrypoints and every
    # Git call in this engine also pins core.hooksPath=/dev/null.  Permit only
    # those inert templates; any real hook, nested path, foreign owner, or
    # group/other-writable file still fails closed.
    unsafe="$(find -P "$cache/hooks" -mindepth 1 -maxdepth 1 \
      \( ! -type f -o ! -name '*.sample' -o ! -user root -o ! -group root \
         -o -perm /022 \) -print -quit)" || return 1
    test -z "$unsafe" || return 1
  fi
  test -z "$(git --git-dir="$cache" config --local --name-only \
    --get-regexp \
    '^(include|includeif|core\.hookspath|core\.fsmonitor|core\.attributesfile|core\.sshcommand|diff\..*\.command|diff\.external|filter\.|credential\.|http\.|url\.|protocol\.|remote\..*\.(uploadpack|receivepack)|extensions\.)' \
    2>/dev/null || true)" || return 1
  return 0
}
CODE_GIT_CACHE=/var/lib/probiga/release-sources/probiga.git
CODE_RELEASE_ROOT=/opt/ProBigA-releases
CONTROLLED_GOVERNANCE_CONTRACT_TOOL=""
CONTROLLED_GOVERNANCE_CONTRACT_TOOL_SHA256=""
GOVERNANCE_CONTRACT_FAILURE_CODE=""
RESTORED_RUNTIME_FAILURE_CODE=""
RESTORED_RUNTIME_GOVERNANCE_TRADE_DATE=""
RESTORED_RUNTIME_GOVERNANCE_CUTOVER_EPOCH=""
RELEASE_VENV_ROOT=/var/lib/probiga/release-venvs
RELEASE_ARTIFACT_ROOT=/var/lib/probiga/release-artifacts
ADATA_RUNTIME_ROOT=/var/lib/probiga/release-sources/adata
QMT_ANNOUNCEMENT_CHECKPOINT_ROOT=/var/lib/probiga/qmt-announcement-checkpoints
QMT_FULL_MARKET_HISTORY_STATE_ROOT=/var/lib/probiga/qmt-full-market-history
QMT_LOCAL_GAP_REPAIR_STATE_ROOT=/var/lib/probiga/qmt-local-gap-repair
PROBIGA_JOB_LOG_ROOT=/var/lib/probiga/jobs
DATA_ACCEPTANCE_ROOT=/var/lib/probiga/data-acceptance
RELEASE_DATA_READINESS_STATUS_ROOT=/var/lib/probiga/release-data-readiness
LEGACY_RELEASE_VENV_ROOT=/opt/ProBigA/.release_venvs
DEPLOY_LOCK_ROOT=/run/probiga
DEPLOY_LOCK_FILE="$DEPLOY_LOCK_ROOT/production-deploy.lock"
REQUIRED_DEPLOY_PROTOCOL_V4=probiga-production-deploy-v4
RETIRED_DEPLOY_PROTOCOL_V2=probiga-production-deploy-v2
REQUIRED_RECOVERY_PROTOCOL=probiga-database-guard-recovery-v2
readonly DEPLOY_ENGINE_RELEASE_MODE_CAPABILITY=probiga-release-mode-v1
# Publish verified code independently of missing market/strategy results.
# Schema, identity, writer fencing and the final activation grant remain hard
# gates. The exact-build data observer runs after EVERY successful release.
readonly RELEASE_DATA_VALIDATION_BLOCKING=0
# Reviewed first installation only: install compatible readers/controllers
# through the existing v1 hold/grant sequence before writing any new context.
# The privileged tool rejects this path once any protected context exists.
# Both hosts proved exact-ready on d52a79b on 2026-09-05. New attempts now use
# the prior trusted controller and its protected, unchanged-schema recovery.
readonly QMT_EDGE_RECOVERY_COMPATIBILITY_INSTALL=0
readonly DEPENDENCY_DOWNLOAD_TIMEOUT=30m
# The read-only guard checks all 39 runtime contracts. Production measured
# 1m53s for a complete scan, so a 20s deadline rejected healthy databases.
readonly FAST_SCHEMA_GUARD_TIMEOUT=180s
HEARTBEAT_RETRIES="${HEARTBEAT_RETRIES:-60}"
HEARTBEAT_INTERVAL="${HEARTBEAT_INTERVAL:-2}"
HEALTH_RETRIES="${HEALTH_RETRIES:-60}"
HEALTH_INTERVAL="${HEALTH_INTERVAL:-4}"
declare -a RECEIPT_FLAGS=()
COMPONENT_LEDGER_STATUS=not-started
DEPLOY_ARTIFACT_MODE=""
prepare_qmt_announcement_checkpoint_root() {
  local parent_root=/var/lib/probiga
  local unsafe_link
  if [ -e "$parent_root" ] || [ -L "$parent_root" ]; then
    test -d "$parent_root" || return 2
    test ! -L "$parent_root" || return 2
  fi
  install -d -o root -g root -m 0755 "$parent_root" || return 2
  test "$(readlink -f -- "$parent_root")" = "$parent_root" || return 2
  if [ -e "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" ] || \
    [ -L "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" ]; then
    test -d "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" || return 2
    test ! -L "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" || return 2
  fi
  install -d -o "$SERVICE_USER" -g "$SERVICE_USER" -m 0700 \
    "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" || return 2
  test ! -L "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" || return 2
  test "$(readlink -f -- "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT")" = \
    "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" || return 2
  test "$(stat -c '%U:%G' -- "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT")" = \
    "$SERVICE_USER:$SERVICE_USER" || return 2
  test "$(stat -c '%a' -- "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT")" = 700 || \
    return 2
  unsafe_link="$(find -P "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" -mindepth 1 \
    -type l -print -quit)" || return 2
  if [ -n "$unsafe_link" ]; then
    echo "QMT announcement checkpoint tree contains a symlink: $unsafe_link" >&2
    return 2
  fi
  sudo -u "$SERVICE_USER" test -r "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" || \
    return 2
  sudo -u "$SERVICE_USER" test -w "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" || \
    return 2
  sudo -u "$SERVICE_USER" test -x "$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" || \
    return 2
  return 0
}
prepare_qmt_full_market_history_state_root() {
  local parent_root=/var/lib/probiga
  local unsafe_entry
  if [ -e "$parent_root" ] || [ -L "$parent_root" ]; then
    test -d "$parent_root" || return 2
    test ! -L "$parent_root" || return 2
  fi
  install -d -o root -g root -m 0755 "$parent_root" || return 2
  test "$(readlink -f -- "$parent_root")" = "$parent_root" || return 2
  if [ -e "$QMT_FULL_MARKET_HISTORY_STATE_ROOT" ] || \
    [ -L "$QMT_FULL_MARKET_HISTORY_STATE_ROOT" ]; then
    test -d "$QMT_FULL_MARKET_HISTORY_STATE_ROOT" || return 2
    test ! -L "$QMT_FULL_MARKET_HISTORY_STATE_ROOT" || return 2
    test "$(stat -c '%U:%G' -- "$QMT_FULL_MARKET_HISTORY_STATE_ROOT")" = \
      "$SERVICE_USER:$SERVICE_USER" || return 2
    test "$(stat -c '%a' -- "$QMT_FULL_MARKET_HISTORY_STATE_ROOT")" = 700 || \
      return 2
  else
    install -d -o "$SERVICE_USER" -g "$SERVICE_USER" -m 0700 \
      "$QMT_FULL_MARKET_HISTORY_STATE_ROOT" || return 2
  fi
  test ! -L "$QMT_FULL_MARKET_HISTORY_STATE_ROOT" || return 2
  test "$(readlink -f -- "$QMT_FULL_MARKET_HISTORY_STATE_ROOT")" = \
    "$QMT_FULL_MARKET_HISTORY_STATE_ROOT" || return 2
  test "$(stat -c '%U:%G' -- "$QMT_FULL_MARKET_HISTORY_STATE_ROOT")" = \
    "$SERVICE_USER:$SERVICE_USER" || return 2
  test "$(stat -c '%a' -- "$QMT_FULL_MARKET_HISTORY_STATE_ROOT")" = 700 || \
    return 2
  unsafe_entry="$(find -P "$QMT_FULL_MARKET_HISTORY_STATE_ROOT" \
    -mindepth 1 -maxdepth 1 \
    \( ! -type f -o ! -user "$SERVICE_USER" -o ! -group "$SERVICE_USER" \
       -o ! -perm 0600 -o -perm /7177 \) -print -quit)" || return 2
  if [ -n "$unsafe_entry" ]; then
    echo "QMT full-market history state entry is unsafe: $unsafe_entry" >&2
    return 2
  fi
  sudo -u "$SERVICE_USER" test -r "$QMT_FULL_MARKET_HISTORY_STATE_ROOT" || \
    return 2
  sudo -u "$SERVICE_USER" test -w "$QMT_FULL_MARKET_HISTORY_STATE_ROOT" || \
    return 2
  sudo -u "$SERVICE_USER" test -x "$QMT_FULL_MARKET_HISTORY_STATE_ROOT" || \
    return 2
  return 0
}
prepare_qmt_local_gap_repair_state_root() {
  local parent_root=/var/lib/probiga
  local unsafe_entry
  if [ -e "$parent_root" ] || [ -L "$parent_root" ]; then
    test -d "$parent_root" || return 2
    test ! -L "$parent_root" || return 2
  fi
  install -d -o root -g root -m 0755 "$parent_root" || return 2
  test "$(readlink -f -- "$parent_root")" = "$parent_root" || return 2
  if [ -e "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT" ] || \
    [ -L "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT" ]; then
    test -d "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT" || return 2
    test ! -L "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT" || return 2
    test "$(stat -c '%U:%G' -- "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT")" = \
      "$SERVICE_USER:$SERVICE_USER" || return 2
    test "$(stat -c '%a' -- "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT")" = 700 || \
      return 2
  else
    install -d -o "$SERVICE_USER" -g "$SERVICE_USER" -m 0700 \
      "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT" || return 2
  fi
  test ! -L "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT" || return 2
  test "$(readlink -f -- "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT")" = \
    "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT" || return 2
  test "$(stat -c '%U:%G' -- "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT")" = \
    "$SERVICE_USER:$SERVICE_USER" || return 2
  test "$(stat -c '%a' -- "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT")" = 700 || \
    return 2
  unsafe_entry="$(find -P "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT" \
    -mindepth 1 -maxdepth 1 \
    \( ! -type f -o ! -user "$SERVICE_USER" -o ! -group "$SERVICE_USER" \
       -o ! -perm 0600 -o -perm /7177 \) -print -quit)" || return 2
  if [ -n "$unsafe_entry" ]; then
    echo "QMT local gap-repair state entry is unsafe: $unsafe_entry" >&2
    return 2
  fi
  sudo -u "$SERVICE_USER" test -r "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT" || \
    return 2
  sudo -u "$SERVICE_USER" test -w "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT" || \
    return 2
  sudo -u "$SERVICE_USER" test -x "$QMT_LOCAL_GAP_REPAIR_STATE_ROOT" || \
    return 2
  return 0
}
migrate_legacy_flow_progress() {
  /usr/bin/python3.14 -I - "$PROBIGA_JOB_LOG_ROOT" \
    /var/lib/probiga/linux-flow-repair "$(id -u -- "$SERVICE_USER")" \
    "$(id -g -- "$SERVICE_USER")" "$1" <<'PY' || return 2
import os
import re
import stat
import sys
from pathlib import Path

jobs, state = map(Path, sys.argv[1:3])
uid, gid = map(int, sys.argv[3:5])
apply = sys.argv[5] == "apply"

def check(path, directory=False):
    info = path.lstat()
    kind = stat.S_ISDIR if directory else stat.S_ISREG
    modes = {0o700} if directory else {0o600, 0o644}
    if not (kind(info.st_mode) and info.st_uid == uid and info.st_gid == gid
            and stat.S_IMODE(info.st_mode) in modes
            and (directory or info.st_nlink == 1)):
        raise SystemExit(f"unsafe flow progress entry: {path}")
    return info.st_dev, info.st_ino

def inspect_tree(root):
    identity = check(root, directory=True)
    for item in root.iterdir():
        if re.fullmatch(r"attempt-[A-Za-z0-9_-]+", item.name):
            check(item, directory=True)
            for evidence in item.iterdir():
                if evidence.name not in {"manifest.json", "capital-flow-corrected-rows-before.jsonl.gz"}:
                    raise SystemExit(f"unknown flow evidence: {evidence}")
                check(evidence)
        elif item.name == "flow-fetch-progress.json" or re.fullmatch(r"flow-progress-[A-Za-z0-9_-]+", item.name):
            check(item)
        else:
            raise SystemExit(f"unknown flow progress entry: {item}")
    return identity

if jobs.exists():
    check(jobs, directory=True)
if state.exists() or state.is_symlink():
    check(state, directory=True)
    for item in state.iterdir():
        if not re.fullmatch(r"flow-\d{4}-\d{2}-\d{2}", item.name):
            raise SystemExit(f"unknown flow state entry: {item}")
        inspect_tree(item)
candidates = []
for item in jobs.iterdir() if jobs.exists() else ():
    if re.fullmatch(r"flow-\d{4}-\d{2}-\d{2}", item.name):
        identity = inspect_tree(item)
        if (state / item.name).exists():
            raise SystemExit(f"flow progress destination already exists: {item.name}")
        candidates.append((item, identity))
if apply:
    if not state.exists():
        state.mkdir(mode=0o700)
        os.chown(state, uid, gid)
    check(state, directory=True)
    for item, identity in candidates:
        if inspect_tree(item) != identity:
            raise SystemExit(f"flow progress identity changed: {item}")
        item.rename(state / item.name)
    print(f"flow progress migration preserved {len(candidates)} directories")
PY
}
validate_scheduler_terminal_job_log_tree() {
  # Recovery originals may be empty or partially written.  This is a read-only
  # namespace/physical-metadata check, never a business-outcome validator.
  local validation_phase="${1:-strict}"
  case "$validation_phase" in
    strict|live) ;;
    *) return 2 ;;
  esac
  /usr/bin/python3.14 -I - "$PROBIGA_JOB_LOG_ROOT" \
    "$(id -u -- "$SERVICE_USER")" "$(id -g -- "$SERVICE_USER")" \
    "$validation_phase" <<'PY' || return 2
import os
import re
import stat
import sys

root, uid_text, gid_text, validation_phase = sys.argv[1:]
uid, gid = int(uid_text), int(gid_text)
live = validation_phase == "live"
record_name = re.compile(r"(?:OBSERVED|REJECTED|FAILED_FINALIZATION|COMMITTED|PREPARED\.[0-9a-f]{64})")

def require(metadata, *, directory):
    if not (
        (stat.S_ISDIR(metadata.st_mode) if directory else stat.S_ISREG(metadata.st_mode))
        and not (getattr(metadata, "st_file_attributes", 0) & 0x400)
        and metadata.st_uid == uid and metadata.st_gid == gid
        and stat.S_IMODE(metadata.st_mode) == (0o700 if directory else 0o600)
        and (directory or metadata.st_nlink == 1)
    ):
        raise SystemExit("unsafe scheduler terminal journal entry")

def identity(metadata):
    return (metadata.st_dev, metadata.st_ino, metadata.st_mode,
            metadata.st_uid, metadata.st_gid, metadata.st_nlink)

def require_analysis_diagnostics(parent_fd, name):
    observed = os.lstat(name, dir_fd=parent_fd)
    if not (stat.S_ISDIR(observed.st_mode)
            and observed.st_uid == expected_uid and observed.st_gid == expected_gid
            and stat.S_IMODE(observed.st_mode) in {0o700, 0o755}):
        raise SystemExit("unsafe analysis diagnostics root")
    descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                         dir_fd=parent_fd)
    try:
        opened = os.fstat(descriptor)
        if identity(opened) != identity(observed):
            raise SystemExit("analysis diagnostics directory changed")
        for child in os.listdir(descriptor):
            if re.fullmatch(
                r"(?:[0-9a-f]{32}\.(?:progress\.json|stack\.log)"
                r"|\.[0-9a-f]{32}\.progress\.json\.tmp)",
                child,
            ) is None:
                raise SystemExit("unsafe analysis diagnostics entry")
            metadata = os.lstat(child, dir_fd=descriptor)
            if not (stat.S_ISREG(metadata.st_mode)
                    and metadata.st_uid == expected_uid and metadata.st_gid == expected_gid
                    and metadata.st_nlink == 1
                    and stat.S_IMODE(metadata.st_mode) in {0o600, 0o644}):
                raise SystemExit("unsafe analysis diagnostics file")
    finally:
        os.close(descriptor)

def require_upper_limit_history(parent_fd, name):
    observed = os.lstat(name, dir_fd=parent_fd)
    if not (stat.S_ISDIR(observed.st_mode)
            and observed.st_uid == expected_uid and observed.st_gid == expected_gid
            and stat.S_IMODE(observed.st_mode) == 0o700):
        raise SystemExit("unsafe upper-limit history root")
    descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                         dir_fd=parent_fd)
    try:
        for child in os.listdir(descriptor):
            metadata = os.lstat(child, dir_fd=descriptor)
            if not (stat.S_ISREG(metadata.st_mode)
                    and metadata.st_uid == expected_uid and metadata.st_gid == expected_gid
                    and metadata.st_nlink == 1
                    and stat.S_IMODE(metadata.st_mode) == 0o600):
                raise SystemExit("unsafe upper-limit history file")
    finally:
        os.close(descriptor)

def inspect(parent, name, *, runs):
    try:
        before = os.lstat(name, dir_fd=parent)
    except FileNotFoundError:
        if live:
            return
        raise
    require(before, directory=True)
    try:
        descriptor = os.open(
            name,
            os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
            dir_fd=parent,
        )
    except FileNotFoundError:
        if live:
            return
        raise
    try:
        opened = os.fstat(descriptor)
        require(opened, directory=True)
        if identity(opened) != identity(before):
            raise SystemExit("scheduler terminal journal directory changed")
        names = set(os.listdir(descriptor))
        for child in names:
            if runs:
                if re.fullmatch(r"[0-9a-f]{32}", child) is None:
                    raise SystemExit("unknown scheduler terminal run")
                inspect(descriptor, child, runs=False)
                continue
            if record_name.fullmatch(child) is None:
                raise SystemExit("unknown scheduler terminal record")
            try:
                observed = os.lstat(child, dir_fd=descriptor)
            except FileNotFoundError:
                if live:
                    continue
                raise
            require(observed, directory=False)
            try:
                record = os.open(
                    child,
                    os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
                    dir_fd=descriptor,
                )
            except FileNotFoundError:
                if live:
                    continue
                raise
            try:
                held = os.fstat(record)
                require(held, directory=False)
                try:
                    current = os.lstat(child, dir_fd=descriptor)
                except FileNotFoundError:
                    if live:
                        continue
                    raise
                require(current, directory=False)
                if identity(observed) != identity(held) or identity(held) != identity(current):
                    if live:
                        continue
                    raise SystemExit("scheduler terminal journal record changed")
            finally:
                os.close(record)
        if not live and set(os.listdir(descriptor)) != names:
            raise SystemExit("scheduler terminal journal namespace changed")
        try:
            current = os.lstat(name, dir_fd=parent)
        except FileNotFoundError:
            if live:
                return
            raise
        require(current, directory=True)
        if identity(os.fstat(descriptor)) != identity(current) or identity(current) != identity(before):
            if live:
                return
            raise SystemExit("scheduler terminal journal directory changed")
    finally:
        os.close(descriptor)

root_before = os.lstat(root)
require(root_before, directory=True)
directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
try:
    held_root = os.fstat(directory)
    require(held_root, directory=True)
    if identity(held_root) != identity(root_before):
        raise SystemExit("scheduler terminal job-log root changed")
    try:
        os.lstat("scheduler-terminal", dir_fd=directory)
    except FileNotFoundError:
        pass
    else:
        inspect(directory, "scheduler-terminal", runs=True)
    current_root = os.lstat(root)
    require(current_root, directory=True)
    if identity(os.fstat(directory)) != identity(current_root) or identity(current_root) != identity(root_before):
        raise SystemExit("scheduler terminal job-log root changed")
finally:
    os.close(directory)
PY
}
validate_scheduler_terminal_job_log_tree_live() {
  validate_scheduler_terminal_job_log_tree live
}
validate_exposure_risk_job_checkpoint_tree() {
  # One fixed business namespace, inspected without following links or
  # interpreting partial checkpoint bytes. Quiescent calls follow the broker's
  # writer fence; exact mkstemp leftovers from a killed writer remain evidence.
  local checkpoint_phase="$1"
  /usr/bin/timeout --signal=TERM --kill-after=2s 180s \
    /usr/bin/python3.14 -I - "$PROBIGA_JOB_LOG_ROOT" \
    "$(id -u -- "$SERVICE_USER")" "$(id -g -- "$SERVICE_USER")" \
    "$checkpoint_phase" <<'PY' || { echo "detached_job_log stage=exposure_risk_checkpoint_validation phase=$checkpoint_phase failed deadline=180s" >&2; return 2; }
import os
import re
import stat
import sys
import time

root, uid_text, gid_text, phase = sys.argv[1:]
uid, gid = int(uid_text), int(gid_text)
if phase not in {"live", "quiescent"}:
    raise SystemExit("exposure risk checkpoint phase is invalid")
live = phase == "live"
deadline = time.monotonic() + 180.0
subtree = "exposure-event-risk-watch-v1"
batch_name = re.compile(r"exposure-risk-[0-9a-f]{48}")
batch_file = re.compile(r"(?:manifest|prepared|complete)\.json")
result_file = re.compile(r"[0-9]{6}\.json")
batch_temp = re.compile(r"\.(?:manifest|prepared|complete)\.json\.[a-z0-9_]{8}\.tmp")
result_temp = re.compile(r"\.[0-9]{6}\.json\.[a-z0-9_]{8}\.tmp")
directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
file_flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
required_by_directory = {}
directory_identities = {}

def bounded():
    if time.monotonic() >= deadline:
        raise SystemExit("exposure risk checkpoint validation deadline exceeded")

def require(metadata, *, directory, jobs_root=False):
    modes = {0o700} if jobs_root else {0o700, 0o750, 0o755}
    if not (
        (stat.S_ISDIR(metadata.st_mode) if directory else stat.S_ISREG(metadata.st_mode))
        and not (getattr(metadata, "st_file_attributes", 0) & 0x400)
        and metadata.st_uid == uid and metadata.st_gid == gid
        and stat.S_IMODE(metadata.st_mode) in (modes if directory else {0o600})
        and (directory or metadata.st_nlink == 1)
    ):
        raise SystemExit("unsafe exposure risk checkpoint physical entry")

def object_identity(metadata):
    return (metadata.st_dev, metadata.st_ino, metadata.st_mode, metadata.st_uid, metadata.st_gid)

def stable_identity(metadata):
    return (*object_identity(metadata), metadata.st_nlink, metadata.st_size,
            metadata.st_mtime_ns, metadata.st_ctime_ns)

def child_kind(level, name):
    if level == "root" and batch_name.fullmatch(name):
        return "batch"
    if level == "batch" and name == "results":
        return "results"
    regular = batch_file if level == "batch" else result_file
    temporary = batch_temp if level == "batch" else result_temp
    if level in {"batch", "results"} and (regular.fullmatch(name) or temporary.fullmatch(name)):
        return "file"
    raise SystemExit("unknown exposure risk checkpoint namespace entry")

def temporary_name(level, name):
    pattern = batch_temp if level == "batch" else result_temp
    return level in {"batch", "results"} and pattern.fullmatch(name) is not None

def inspect_file(parent, name):
    disappearing_temp = live and (batch_temp.fullmatch(name) or result_temp.fullmatch(name))
    while True:
        bounded()
        try:
            before = os.lstat(name, dir_fd=parent)
            require(before, directory=False)
            descriptor = os.open(name, file_flags, dir_fd=parent)
        except FileNotFoundError:
            if disappearing_temp:
                return None  # The exact mkstemp leaf was published/unlinked.
            raise SystemExit("exposure risk checkpoint named file disappeared")
        try:
            opened = os.fstat(descriptor)
            if live and opened.st_nlink == 0 and object_identity(opened) == object_identity(before):
                # An atomic replacement may unlink the formerly named inode
                # after open. Do not accept nlink=0: close and freshly prove
                # the successor's named nlink=1 inode within this deadline.
                continue
            require(opened, directory=False)
            try:
                current = os.lstat(name, dir_fd=parent)
                require(current, directory=False)
                if live and object_identity(current) != object_identity(opened):
                    successor = os.open(name, file_flags, dir_fd=parent)
                    try:
                        successor_held = os.fstat(successor)
                        if (successor_held.st_nlink == 0
                                and object_identity(successor_held) == object_identity(current)):
                            continue
                        require(successor_held, directory=False)
                        last = os.lstat(name, dir_fd=parent)
                        require(last, directory=False)
                        # The successor must bind the latest named inode, not
                        # merely be another regular inode returned by open.
                        if not (object_identity(current) == object_identity(successor_held)
                                == object_identity(last)):
                            continue
                        return stable_identity(last)
                    finally:
                        os.close(successor)
            except FileNotFoundError:
                if disappearing_temp:
                    return None
                raise SystemExit("exposure risk checkpoint named file disappeared")
            if not live and not (
                stable_identity(before) == stable_identity(opened) == stable_identity(current)
            ):
                raise SystemExit("exposure risk checkpoint file changed while quiescent")
            return stable_identity(current)
        finally:
            os.close(descriptor)

def inspect_directory(parent, name, level, snapshot, relative):
    bounded()
    before = os.lstat(name, dir_fd=parent)
    require(before, directory=True)
    if directory_identities.setdefault(relative, object_identity(before)) != object_identity(before):
        raise SystemExit("exposure risk checkpoint directory changed")
    descriptor = os.open(name, directory_flags, dir_fd=parent)
    try:
        opened = os.fstat(descriptor)
        require(opened, directory=True)
        if object_identity(before) != object_identity(opened):
            raise SystemExit("exposure risk checkpoint directory changed")
        while True:
            bounded()
            round_before = os.fstat(descriptor)
            require(round_before, directory=True)
            names = set(os.listdir(descriptor))
            required_names = required_by_directory.setdefault(relative, set())
            if required_names - names:
                raise SystemExit("exposure risk checkpoint named entry disappeared")
            required_names.update(child for child in names if not temporary_name(level, child))
            round_snapshot = {}
            for child in sorted(names):
                bounded()
                kind = child_kind(level, child)
                path = relative + "/" + child
                if kind == "file":
                    round_snapshot[path] = inspect_file(descriptor, child)
                else:
                    inspect_directory(descriptor, child, kind, round_snapshot, path)
            current_names = set(os.listdir(descriptor))
            for child in current_names:
                child_kind(level, child)  # Late unknown names never pass.
            required_names.update(child for child in current_names if not temporary_name(level, child))
            for child in names - current_names:
                if not live or not temporary_name(level, child):
                    raise SystemExit("exposure risk checkpoint named entry disappeared")
            current = os.lstat(name, dir_fd=parent)
            held = os.fstat(descriptor)
            require(current, directory=True)
            require(held, directory=True)
            if not (object_identity(before) == object_identity(held) == object_identity(current)):
                raise SystemExit("exposure risk checkpoint directory changed")
            stable = (names == current_names
                      and stable_identity(round_before) == stable_identity(held) == stable_identity(current))
            if stable:
                round_snapshot[relative] = stable_identity(current)
                snapshot.update(round_snapshot)
                break
            if not live:
                raise SystemExit("exposure risk checkpoint namespace changed while quiescent")
            # Live writers may create directories or atomically replace exact
            # leaves. Relist/revalidate until one physical namespace round is
            # stable; a continuous writer/churn reaches the total deadline.
        if not live and stable_identity(before) != stable_identity(current):
            raise SystemExit("exposure risk checkpoint directory changed while quiescent")
    finally:
        os.close(descriptor)

def bind_subtree(parent):
    # Sibling publications may change the parent. Recheck this name instead
    # of treating unrelated parent timestamps as risk-checkpoint mutations.
    while True:
        bounded()
        before = os.fstat(parent)
        require(before, directory=True, jobs_root=True)
        try:
            current = os.lstat(subtree, dir_fd=parent)
        except FileNotFoundError:
            current = None
        after = os.fstat(parent)
        require(after, directory=True, jobs_root=True)
        if stable_identity(before) == stable_identity(after):
            return current


before_root = os.lstat(root)
require(before_root, directory=True, jobs_root=True)
directory = os.open(root, directory_flags)
try:
    opened_root = os.fstat(directory)
    require(opened_root, directory=True, jobs_root=True)
    if object_identity(before_root) != object_identity(opened_root):
        raise SystemExit("exposure risk checkpoint job-log root changed")
    previous = None
    seen_subtree = False
    # A second fd-relative physical read rejects quiescent inode/namespace
    # mutations after the first visited leaf, while live atomic writes may move.
    stable_passes = 0
    while stable_passes < 2:
        bounded()
        round_root = os.fstat(directory)
        require(round_root, directory=True, jobs_root=True)
        snapshot = {}
        try:
            os.lstat(subtree, dir_fd=directory)
        except FileNotFoundError:
            if seen_subtree:
                raise SystemExit("exposure risk checkpoint directory disappeared")
        else:
            seen_subtree = True
            inspect_directory(directory, subtree, "root", snapshot, subtree)
        if not live and previous is not None and snapshot != previous:
            raise SystemExit("exposure risk checkpoint tree changed while quiescent")
        current_root = os.lstat(root)
        held_root = os.fstat(directory)
        require(current_root, directory=True, jobs_root=True)
        require(held_root, directory=True, jobs_root=True)
        if not (object_identity(before_root) == object_identity(held_root) == object_identity(current_root)):
            raise SystemExit("exposure risk checkpoint job-log root changed")
        latest_subtree = bind_subtree(directory)
        if latest_subtree is None:
            if seen_subtree:
                raise SystemExit("exposure risk checkpoint directory disappeared")
        else:
            require(latest_subtree, directory=True)
            verified_identity = directory_identities.get(subtree)
            if verified_identity is None:
                if not live:
                    raise SystemExit("exposure risk checkpoint namespace appeared while quiescent")
                stable_passes = 0
                continue
            if object_identity(latest_subtree) != verified_identity:
                raise SystemExit("exposure risk checkpoint directory changed")
            if not live and stable_identity(latest_subtree) != snapshot[subtree]:
                raise SystemExit("exposure risk checkpoint namespace changed while quiescent")
        final_root = os.lstat(root)
        require(final_root, directory=True, jobs_root=True)
        if object_identity(before_root) != object_identity(final_root):
            raise SystemExit("exposure risk checkpoint job-log root changed")
        previous = snapshot
        stable_passes += 1
finally:
    os.close(directory)
PY
}
prepare_probiga_job_log_root() {
  local parent_root=/var/lib/probiga
  local service_gid
  local service_uid
  if [ -e "$parent_root" ] || [ -L "$parent_root" ]; then
    test -d "$parent_root" || return 2
    test ! -L "$parent_root" || return 2
  fi
  install -d -o root -g root -m 0755 "$parent_root" || return 2
  test "$(readlink -f -- "$parent_root")" = "$parent_root" || return 2
  if [ -e "$PROBIGA_JOB_LOG_ROOT" ] || [ -L "$PROBIGA_JOB_LOG_ROOT" ]; then
    test -d "$PROBIGA_JOB_LOG_ROOT" || return 2
    test ! -L "$PROBIGA_JOB_LOG_ROOT" || return 2
    test "$(stat -c '%U:%G' -- "$PROBIGA_JOB_LOG_ROOT")" = \
      "$SERVICE_USER:$SERVICE_USER" || return 2
    test "$(stat -c '%a' -- "$PROBIGA_JOB_LOG_ROOT")" = 700 || return 2
  else
    install -d -o "$SERVICE_USER" -g "$SERVICE_USER" -m 0700 \
      "$PROBIGA_JOB_LOG_ROOT" || return 2
  fi
  test ! -L "$PROBIGA_JOB_LOG_ROOT" || return 2
  test "$(readlink -f -- "$PROBIGA_JOB_LOG_ROOT")" = \
    "$PROBIGA_JOB_LOG_ROOT" || return 2
  test "$(stat -c '%U:%G' -- "$PROBIGA_JOB_LOG_ROOT")" = \
    "$SERVICE_USER:$SERVICE_USER" || return 2
  test "$(stat -c '%a' -- "$PROBIGA_JOB_LOG_ROOT")" = 700 || return 2
  service_uid="$(id -u -- "$SERVICE_USER")" || return 2
  service_gid="$(id -g -- "$SERVICE_USER")" || return 2
  validate_scheduler_terminal_job_log_tree_live || return 2
  validate_exposure_risk_job_checkpoint_tree live || return 2
  # The old writers may still be running here. This pass is deliberately
  # read-only: the two exact legacy basenames may be 0600 or 0644, while every
  # other entry must already satisfy the final detached-job state contract.
  /usr/bin/python3.14 -I - "$PROBIGA_JOB_LOG_ROOT" \
    "$service_uid" "$service_gid" <<'PY' || return 2
import os
import re
import stat
import sys

root, expected_uid_text, expected_gid_text = sys.argv[1:]
expected_uid = int(expected_uid_text)
expected_gid = int(expected_gid_text)
legacy_names = frozenset((
    "stock-finance-daily-v2.json",
    "target-turnover-snapshot-v1.json",
))
allow_live_shard_writers = True

def require_acquisition_shards(parent_fd, name, depth=0):
    # AcquisitionShards owns exactly one scope-directory level.  Open each
    # directory without following links; never broaden the flat log policy
    # to arbitrary subtrees or change checkpoint data/permissions.
    observed = os.lstat(name, dir_fd=parent_fd)
    if not (
        stat.S_ISDIR(observed.st_mode)
        and observed.st_uid == expected_uid
        and observed.st_gid == expected_gid
        and stat.S_IMODE(observed.st_mode) in {0o700, 0o755}
    ):
        raise SystemExit("unsafe acquisition shard directory")
    descriptor = os.open(
        name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
        dir_fd=parent_fd,
    )
    try:
        opened = os.fstat(descriptor)
        if (opened.st_dev, opened.st_ino) != (observed.st_dev, observed.st_ino):
            raise SystemExit("acquisition shard directory changed")
        for child in os.listdir(descriptor):
            if depth == 0:
                if not re.fullmatch(r"[0-9a-f]{64}", child):
                    raise SystemExit("unknown acquisition shard scope")
                require_acquisition_shards(descriptor, child, depth=1)
                continue
            if not re.fullmatch(r"[0-9a-f]{64}\.json|\.writing-[a-z0-9_]{8}", child):
                raise SystemExit("unknown acquisition shard file")
            try:
                metadata = os.lstat(child, dir_fd=descriptor)
            except FileNotFoundError:
                if allow_live_shard_writers:
                    continue  # A writer atomically renamed its temporary file.
                raise
            if not (
                stat.S_ISREG(metadata.st_mode)
                and metadata.st_uid == expected_uid
                and metadata.st_gid == expected_gid
                and metadata.st_nlink == 1
                and stat.S_IMODE(metadata.st_mode) == 0o600
            ):
                raise SystemExit("unsafe acquisition shard file")
    finally:
        os.close(descriptor)

def require_external_market(parent_fd, name):
    observed = os.lstat(name, dir_fd=parent_fd)
    if not (stat.S_ISDIR(observed.st_mode)
            and observed.st_uid == expected_uid and observed.st_gid == expected_gid
            and stat.S_IMODE(observed.st_mode) == 0o700):
        raise SystemExit("unsafe external market root")
    descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                         dir_fd=parent_fd)
    try:
        opened = os.fstat(descriptor)
        if (opened.st_dev, opened.st_ino) != (observed.st_dev, observed.st_ino):
            raise SystemExit("external market directory changed")
        transient = {"sector-heatmap-v1.sqlite3" + suffix for suffix in ("-journal", "-wal", "-shm")}
        allowed = transient | {"sector-heatmap-v1.sqlite3", "market-dashboard-owner.lock"}
        for child in os.listdir(descriptor):
            if child not in allowed:
                raise SystemExit("unknown external market file")
            try:
                metadata = os.lstat(child, dir_fd=descriptor)
            except FileNotFoundError:
                if child in transient:
                    continue  # SQLite can remove a journal while this read-only check runs.
                raise
            if not (stat.S_ISREG(metadata.st_mode)
                    and metadata.st_uid == expected_uid and metadata.st_gid == expected_gid
                    and metadata.st_nlink == 1
                    and stat.S_IMODE(metadata.st_mode) == 0o600):
                raise SystemExit("unsafe external market file")
    finally:
        os.close(descriptor)

def require_analysis_diagnostics(parent_fd, name):
    observed = os.lstat(name, dir_fd=parent_fd)
    if not (stat.S_ISDIR(observed.st_mode)
            and observed.st_uid == expected_uid and observed.st_gid == expected_gid
            and stat.S_IMODE(observed.st_mode) in {0o700, 0o755}):
        raise SystemExit("unsafe analysis diagnostics root")
    descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                         dir_fd=parent_fd)
    try:
        opened = os.fstat(descriptor)
        if (opened.st_dev, opened.st_ino) != (observed.st_dev, observed.st_ino):
            raise SystemExit("analysis diagnostics directory changed")
        for child in os.listdir(descriptor):
            if re.fullmatch(
                r"(?:[0-9a-f]{32}\.(?:progress\.json|stack\.log)"
                r"|\.[0-9a-f]{32}\.progress\.json\.tmp)",
                child,
            ) is None:
                raise SystemExit("unsafe analysis diagnostics entry")
            try:
                metadata = os.lstat(child, dir_fd=descriptor)
            except FileNotFoundError:
                if allow_live_shard_writers and re.fullmatch(r"\.[0-9a-f]{32}\.progress\.json\.tmp", child):
                    continue  # The active writer atomically published its progress file.
                raise
            if not (stat.S_ISREG(metadata.st_mode)
                    and metadata.st_uid == expected_uid and metadata.st_gid == expected_gid
                    and metadata.st_nlink == 1
                    and stat.S_IMODE(metadata.st_mode) in {0o600, 0o644}):
                raise SystemExit("unsafe analysis diagnostics file")
    finally:
        os.close(descriptor)

atomic_checkpoint_tmp_re = re.compile(
    r"^\.(?P<target>target-turnover-snapshot-v1\.json|stock-finance-daily-v2\.json)"
    r"\.\d+\.[0-9a-f]{24}\.(?P<ext>tmp|bak)$"
)

def has_live_checkpoint_backup(dir_fd, target_name, target_stat):
    prefix = f".{target_name}."
    for sibling in os.listdir(dir_fd):
        if not (sibling.startswith(prefix) and sibling.endswith(".bak")):
            continue
        if atomic_checkpoint_tmp_re.fullmatch(sibling) is None:
            continue
        try:
            sibling_stat = os.lstat(sibling, dir_fd=dir_fd)
        except FileNotFoundError:
            continue
        if (
            stat.S_ISREG(sibling_stat.st_mode)
            and sibling_stat.st_uid == expected_uid
            and sibling_stat.st_gid == expected_gid
            and stat.S_IMODE(sibling_stat.st_mode) == 0o600
            and (sibling_stat.st_dev, sibling_stat.st_ino)
            == (target_stat.st_dev, target_stat.st_ino)
        ):
            return True
    return False

directory_fd = os.open(
    root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
)
try:
    for name in os.listdir(directory_fd):
        try:
            observed = os.lstat(name, dir_fd=directory_fd)
        except FileNotFoundError:
            if (
                name in {"sector-heatmap-v1.sqlite3" + suffix for suffix in ("-journal", "-wal", "-shm")}
                or atomic_checkpoint_tmp_re.fullmatch(name) is not None
            ):
                continue  # A live writer can remove its temporary sidecar or atomic checkpoint file.
            raise
        # Validated read-only by migrate_legacy_flow_progress inspect; moved
        # only after all writers stop, before the final flat-log check.
        if re.fullmatch(r"flow-\d{4}-\d{2}-\d{2}", name) and stat.S_ISDIR(observed.st_mode):
            continue
        if name == "acquisition-shards":
            require_acquisition_shards(directory_fd, name)
            continue
        if name == "scheduler-terminal":
            # The one closed terminal subtree is checked by the shared
            # read-only validator, including every original record inode.
            if not (stat.S_ISDIR(observed.st_mode)
                    and observed.st_uid == expected_uid and observed.st_gid == expected_gid
                    and stat.S_IMODE(observed.st_mode) == 0o700):
                raise SystemExit("unsafe scheduler terminal journal root")
            continue
        if name == "exposure-event-risk-watch-v1":
            # Only this fixed subtree is allowed, by the one fd-relative
            # physical validator before and after this read-only pass.
            if not (stat.S_ISDIR(observed.st_mode)
                    and observed.st_uid == expected_uid and observed.st_gid == expected_gid
                    and stat.S_IMODE(observed.st_mode) in {0o700, 0o750, 0o755}):
                raise SystemExit("unsafe exposure risk checkpoint root")
            continue
        if name == "external-market":
            require_external_market(directory_fd, name)
            continue

        if name == "analysis-execution-diagnostics":
            require_analysis_diagnostics(directory_fd, name)
            continue
        if name == "upper-limit-history":
            if not (stat.S_ISDIR(observed.st_mode)
                    and observed.st_uid == expected_uid and observed.st_gid == expected_gid
                    and stat.S_IMODE(observed.st_mode) == 0o700):
                raise SystemExit("unsafe upper-limit history root")
            upper_fd = os.open(
                name,
                os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                dir_fd=directory_fd,
            )
            try:
                for child in os.listdir(upper_fd):
                    item = os.lstat(child, dir_fd=upper_fd)
                    if not (stat.S_ISREG(item.st_mode)
                            and item.st_uid == expected_uid
                            and item.st_gid == expected_gid
                            and item.st_nlink == 1
                            and stat.S_IMODE(item.st_mode) == 0o600):
                        raise SystemExit("unsafe upper-limit history file")
            finally:
                os.close(upper_fd)
            continue
        observed_mode = stat.S_IMODE(observed.st_mode)
        atomic_match = atomic_checkpoint_tmp_re.fullmatch(name)
        if atomic_match is not None:
            allowed_nlinks = {1, 2} if atomic_match.group("ext") == "bak" else {1}
            if not (
                stat.S_ISREG(observed.st_mode)
                and observed.st_uid == expected_uid
                and observed.st_gid == expected_gid
                and observed.st_nlink in allowed_nlinks
                and observed_mode == 0o600
            ):
                raise SystemExit(f"unsafe detached job log entry: {name!r}")
            continue
        allowed_modes = {0o600, 0o644} if name in legacy_names else {0o600}
        link_ok = observed.st_nlink == 1 or (
            name in legacy_names
            and observed.st_nlink == 2
            and has_live_checkpoint_backup(directory_fd, name, observed)
        )
        if not (
            stat.S_ISREG(observed.st_mode)
            and observed.st_uid == expected_uid
            and observed.st_gid == expected_gid
            and link_ok
            and observed_mode in allowed_modes
        ):
            raise SystemExit(f"unsafe detached job log entry: {name!r}")
finally:
    os.close(directory_fd)
PY
  validate_scheduler_terminal_job_log_tree_live || return 2
  validate_exposure_risk_job_checkpoint_tree live || return 2
  return 0
}
prepare_data_acceptance_root() {
  local parent_root=/var/lib/probiga
  if [ -e "$parent_root" ] || [ -L "$parent_root" ]; then
    test -d "$parent_root" || return 2
    test ! -L "$parent_root" || return 2
  fi
  install -d -o root -g root -m 0755 "$parent_root" || return 2
  if [ -e "$DATA_ACCEPTANCE_ROOT" ] || [ -L "$DATA_ACCEPTANCE_ROOT" ]; then
    test -d "$DATA_ACCEPTANCE_ROOT" || return 2
    test ! -L "$DATA_ACCEPTANCE_ROOT" || return 2
  else
    install -d -o "$SERVICE_USER" -g "$SERVICE_USER" -m 0700 \
      "$DATA_ACCEPTANCE_ROOT" || return 2
  fi
  test "$(readlink -f -- "$DATA_ACCEPTANCE_ROOT")" = \
    "$DATA_ACCEPTANCE_ROOT" || return 2
  test "$(stat -c '%U:%G' -- "$DATA_ACCEPTANCE_ROOT")" = \
    "$SERVICE_USER:$SERVICE_USER" || return 2
  test "$(stat -c '%a' -- "$DATA_ACCEPTANCE_ROOT")" = 700 || return 2
  sudo -u "$SERVICE_USER" test -r "$DATA_ACCEPTANCE_ROOT" || return 2
  sudo -u "$SERVICE_USER" test -w "$DATA_ACCEPTANCE_ROOT" || return 2
  sudo -u "$SERVICE_USER" test -x "$DATA_ACCEPTANCE_ROOT" || return 2
  return 0
}
migrate_probiga_job_log_legacy_modes() {
  local service_gid
  local service_uid
  local unsafe_entry
  service_uid="$(id -u -- "$SERVICE_USER")" || return 2
  service_gid="$(id -g -- "$SERVICE_USER")" || return 2
  validate_scheduler_terminal_job_log_tree || return 2
  validate_exposure_risk_job_checkpoint_tree quiescent || return 2
  sudo -u "$SERVICE_USER" /usr/bin/python3.14 -I - \
    "$PROBIGA_JOB_LOG_ROOT" "$service_uid" "$service_gid" <<'PY' || return 2
import os
import re
import stat
import sys

root, expected_uid_text, expected_gid_text = sys.argv[1:]
expected_uid = int(expected_uid_text)
expected_gid = int(expected_gid_text)
legacy_names = frozenset((
    "stock-finance-daily-v2.json",
    "target-turnover-snapshot-v1.json",
))


allow_live_shard_writers = False

def require_acquisition_shards(parent_fd, name, depth=0):
    # AcquisitionShards owns exactly one scope-directory level.  Open each
    # directory without following links; never broaden the flat log policy
    # to arbitrary subtrees or change checkpoint data/permissions.
    observed = os.lstat(name, dir_fd=parent_fd)
    if not (
        stat.S_ISDIR(observed.st_mode)
        and observed.st_uid == expected_uid
        and observed.st_gid == expected_gid
        and stat.S_IMODE(observed.st_mode) in {0o700, 0o755}
    ):
        raise SystemExit("unsafe acquisition shard directory")
    descriptor = os.open(
        name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
        dir_fd=parent_fd,
    )
    try:
        opened = os.fstat(descriptor)
        if (opened.st_dev, opened.st_ino) != (observed.st_dev, observed.st_ino):
            raise SystemExit("acquisition shard directory changed")
        for child in os.listdir(descriptor):
            if depth == 0:
                if not re.fullmatch(r"[0-9a-f]{64}", child):
                    raise SystemExit("unknown acquisition shard scope")
                require_acquisition_shards(descriptor, child, depth=1)
                continue
            if not re.fullmatch(r"[0-9a-f]{64}\.json|\.writing-[a-z0-9_]{8}", child):
                raise SystemExit("unknown acquisition shard file")
            try:
                metadata = os.lstat(child, dir_fd=descriptor)
            except FileNotFoundError:
                if allow_live_shard_writers:
                    continue  # A writer atomically renamed its temporary file.
                raise
            if not (
                stat.S_ISREG(metadata.st_mode)
                and metadata.st_uid == expected_uid
                and metadata.st_gid == expected_gid
                and metadata.st_nlink == 1
                and stat.S_IMODE(metadata.st_mode) == 0o600
            ):
                raise SystemExit("unsafe acquisition shard file")
    finally:
        os.close(descriptor)

def require_external_market(parent_fd, name):
    observed = os.lstat(name, dir_fd=parent_fd)
    if not (stat.S_ISDIR(observed.st_mode)
            and observed.st_uid == expected_uid and observed.st_gid == expected_gid
            and stat.S_IMODE(observed.st_mode) == 0o700):
        raise SystemExit("unsafe external market root")
    descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                         dir_fd=parent_fd)
    try:
        opened = os.fstat(descriptor)
        if (opened.st_dev, opened.st_ino) != (observed.st_dev, observed.st_ino):
            raise SystemExit("external market directory changed")
        transient = {"sector-heatmap-v1.sqlite3" + suffix for suffix in ("-journal", "-wal", "-shm")}
        allowed = transient | {"sector-heatmap-v1.sqlite3", "market-dashboard-owner.lock"}
        for child in os.listdir(descriptor):
            if child not in allowed:
                raise SystemExit("unknown external market file")
            try:
                metadata = os.lstat(child, dir_fd=descriptor)
            except FileNotFoundError:
                if child in transient:
                    continue  # SQLite can remove a journal while this read-only check runs.
                raise
            if not (stat.S_ISREG(metadata.st_mode)
                    and metadata.st_uid == expected_uid and metadata.st_gid == expected_gid
                    and metadata.st_nlink == 1
                    and stat.S_IMODE(metadata.st_mode) == 0o600):
                raise SystemExit("unsafe external market file")
    finally:
        os.close(descriptor)

def require_analysis_diagnostics(parent_fd, name):
    observed = os.lstat(name, dir_fd=parent_fd)
    if not (stat.S_ISDIR(observed.st_mode)
            and observed.st_uid == expected_uid and observed.st_gid == expected_gid
            and stat.S_IMODE(observed.st_mode) in {0o700, 0o755}):
        raise SystemExit("unsafe analysis diagnostics root")
    descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                         dir_fd=parent_fd)
    try:
        opened = os.fstat(descriptor)
        if (opened.st_dev, opened.st_ino) != (observed.st_dev, observed.st_ino):
            raise SystemExit("analysis diagnostics directory changed")
        for child in os.listdir(descriptor):
            if re.fullmatch(
                r"(?:[0-9a-f]{32}\.(?:progress\.json|stack\.log)"
                r"|\.[0-9a-f]{32}\.progress\.json\.tmp)",
                child,
            ) is None:
                raise SystemExit("unsafe analysis diagnostics entry")
            try:
                metadata = os.lstat(child, dir_fd=descriptor)
            except FileNotFoundError:
                if allow_live_shard_writers and re.fullmatch(r"\.[0-9a-f]{32}\.progress\.json\.tmp", child):
                    continue  # The active writer atomically published its progress file.
                raise
            if not (stat.S_ISREG(metadata.st_mode)
                    and metadata.st_uid == expected_uid and metadata.st_gid == expected_gid
                    and metadata.st_nlink == 1
                    and stat.S_IMODE(metadata.st_mode) in {0o600, 0o644}):
                raise SystemExit("unsafe analysis diagnostics file")
    finally:
        os.close(descriptor)

def require_upper_limit_history(parent_fd, name):
    observed = os.lstat(name, dir_fd=parent_fd)
    if not (stat.S_ISDIR(observed.st_mode)
            and observed.st_uid == expected_uid and observed.st_gid == expected_gid
            and stat.S_IMODE(observed.st_mode) == 0o700):
        raise SystemExit("unsafe upper-limit history root")
    descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                         dir_fd=parent_fd)
    try:
        for child in os.listdir(descriptor):
            metadata = os.lstat(child, dir_fd=descriptor)
            if not (stat.S_ISREG(metadata.st_mode)
                    and metadata.st_uid == expected_uid and metadata.st_gid == expected_gid
                    and metadata.st_nlink == 1
                    and stat.S_IMODE(metadata.st_mode) == 0o600):
                raise SystemExit("unsafe upper-limit history file")
    finally:
        os.close(descriptor)

def require_file(metadata, *, modes, name):
    if name == "acquisition-shards":
        require_acquisition_shards(directory_fd, name)
        return
    if name == "scheduler-terminal":
        if not (stat.S_ISDIR(metadata.st_mode)
                and metadata.st_uid == expected_uid and metadata.st_gid == expected_gid
                and stat.S_IMODE(metadata.st_mode) == 0o700):
            raise SystemExit("unsafe scheduler terminal journal root")
        return
    if name == "exposure-event-risk-watch-v1":
        if not (stat.S_ISDIR(metadata.st_mode)
                and metadata.st_uid == expected_uid and metadata.st_gid == expected_gid
                and stat.S_IMODE(metadata.st_mode) in {0o700, 0o750, 0o755}):
            raise SystemExit("unsafe exposure risk checkpoint root")
        return
    if name == "external-market":
        require_external_market(directory_fd, name)
        return

    if name == "analysis-execution-diagnostics":
        require_analysis_diagnostics(directory_fd, name)
        return
    if name == "upper-limit-history":
        require_upper_limit_history(directory_fd, name)
        return
    mode = stat.S_IMODE(metadata.st_mode)
    if not (
        stat.S_ISREG(metadata.st_mode)
        and metadata.st_uid == expected_uid
        and metadata.st_gid == expected_gid
        and metadata.st_nlink == 1
        and mode in modes
    ):
        raise SystemExit(f"unsafe detached job log entry: {name!r}")


directory_fd = os.open(
    root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
)
try:
    directory = os.fstat(directory_fd)
    if not (
        stat.S_ISDIR(directory.st_mode)
        and directory.st_uid == expected_uid
        and directory.st_gid == expected_gid
        and stat.S_IMODE(directory.st_mode) == 0o700
    ):
        raise SystemExit("unsafe detached job log root")

    transient_names = {"sector-heatmap-v1.sqlite3" + suffix for suffix in ("-journal", "-wal", "-shm")}
    names = set(os.listdir(directory_fd))
    identities = {}
    for name in names:
        try:
            metadata = os.lstat(name, dir_fd=directory_fd)
        except FileNotFoundError:
            if name in transient_names:
                continue  # API-owned SQLite sidecars remain live during scheduler quiescence.
            raise
        require_file(
            metadata,
            modes={0o600, 0o644} if name in legacy_names else {0o600},
            name=name,
        )
        identities[name] = (metadata.st_dev, metadata.st_ino)

    open_flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
    for name in sorted(names & legacy_names):
        descriptor = os.open(name, open_flags, dir_fd=directory_fd)
        try:
            opened = os.fstat(descriptor)
            require_file(opened, modes={0o600, 0o644}, name=name)
            if (opened.st_dev, opened.st_ino) != identities[name]:
                raise SystemExit(f"detached job log entry changed: {name!r}")
            os.fchmod(descriptor, 0o600)
            os.fsync(descriptor)
            secured = os.fstat(descriptor)
            require_file(secured, modes={0o600}, name=name)
            observed = os.lstat(name, dir_fd=directory_fd)
            require_file(observed, modes={0o600}, name=name)
            if (observed.st_dev, observed.st_ino) != (
                secured.st_dev,
                secured.st_ino,
            ):
                raise SystemExit(f"detached job log entry changed: {name!r}")
        finally:
            os.close(descriptor)

    probe_name = ".probiga-deploy-write-probe"
    probe_flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW
    probe = os.open(probe_name, probe_flags, 0o600, dir_fd=directory_fd)
    try:
        os.write(probe, b"writable\n")
        os.fsync(probe)
    finally:
        os.close(probe)
        os.unlink(probe_name, dir_fd=directory_fd)

    final_names = set(os.listdir(directory_fd))
    if final_names - transient_names != names - transient_names:
        raise SystemExit("detached job log tree changed during migration")
    for name in final_names:
        try:
            observed = os.lstat(name, dir_fd=directory_fd)
        except FileNotFoundError:
            if name in transient_names:
                continue
            raise
        require_file(observed, modes={0o600}, name=name)
    os.fsync(directory_fd)
finally:
    os.close(directory_fd)
PY
  validate_scheduler_terminal_job_log_tree || return 2
  validate_exposure_risk_job_checkpoint_tree quiescent || return 2
  unsafe_entry="$(find -P "$PROBIGA_JOB_LOG_ROOT" -mindepth 1 -maxdepth 1 \
    \( \( -name acquisition-shards -o -name scheduler-terminal -o -name exposure-event-risk-watch-v1 -o -name analysis-execution-diagnostics -o -name upper-limit-history -o -name external-market \) -type d \) -prune -o \
    \( ! -type f -o ! -user "$SERVICE_USER" -o ! -group "$SERVICE_USER" \
       -o ! -links 1 -o ! -perm 0600 -o -perm /7177 \) \
    -print -quit)" || return 2
  if [ -n "$unsafe_entry" ]; then
    echo "detached job log entry is unsafe: $unsafe_entry" >&2
    return 2
  fi
  return 0
}
preflight_linux_execution_permissions() {
  local service_user path writable_parent
  for path in /usr/bin/git /usr/bin/timeout /usr/bin/systemctl /usr/bin/sudo; do
    if [ ! -x "$path" ]; then
      echo "deploy_preflight environment=linux-engine stage=execution_permissions reason=required_executable_missing executable=$path" >&2
      return 2
    fi
  done
  if [ "$DEPLOY_OPERATION" = deploy ] && [ ! -x /usr/bin/systemd-run ]; then
    echo "deploy_preflight environment=linux-engine stage=execution_permissions reason=required_executable_missing executable=/usr/bin/systemd-run" >&2
    return 2
  fi
  if ! service_user="$(/usr/bin/timeout --signal=TERM --kill-after=2s 10s \
    /usr/bin/systemctl show -p User --value probiga 2>/dev/null)" || \
    [ -z "$service_user" ] || [ "$service_user" = root ]; then
    echo "deploy_preflight environment=linux-engine stage=execution_permissions reason=systemd_service_identity_unavailable timeout=10s" >&2
    return 2
  fi
  if ! /usr/bin/timeout --signal=TERM --kill-after=2s 10s \
    /usr/bin/sudo -n -u "$service_user" /usr/bin/true 2>/dev/null; then
    echo "deploy_preflight environment=linux-engine stage=execution_permissions reason=service_user_switch_denied timeout=10s" >&2
    return 2
  fi
  if [ "$DEPLOY_OPERATION" = deploy ] && \
    ! /usr/bin/timeout --signal=TERM --kill-after=2s 10s \
      /usr/bin/sudo -n -u probiga-build /usr/bin/true 2>/dev/null; then
    echo "deploy_preflight environment=linux-engine stage=execution_permissions reason=build_user_switch_denied timeout=10s" >&2
    return 2
  fi
  for path in /etc/systemd/system /opt /var/lib/probiga /run/probiga; do
    # Runtime directories can disappear across reboot and are initialized only
    # after preflight. Probe the nearest existing parent without creating it;
    # the existing initialization still checks the final ownership and links.
    writable_parent="$path"
    while [ ! -e "$writable_parent" ] && [ ! -L "$writable_parent" ]; do
      writable_parent="$(dirname "$writable_parent")"
    done
    if [ ! -d "$writable_parent" ] || [ -L "$writable_parent" ] || \
      [ ! -w "$writable_parent" ]; then
      echo "deploy_preflight environment=linux-engine stage=execution_permissions reason=deployment_path_not_writable path=$path" >&2
      return 2
    fi
  done
  echo "deploy_preflight environment=linux-engine stage=execution_permissions state=completed" >&2
}

if [ "${EUID:-$(id -u)}" -ne 0 ]; then
  echo "production deploy engine: phase=preflight stage=execution_permissions reason=root_broker_required; must run through the root broker" >&2
  exit 2
fi
case "${PROBIGA_DEPLOY_PROTOCOL_VERSION:-}" in
  "$REQUIRED_DEPLOY_PROTOCOL_V4")
    DEPLOY_ARTIFACT_MODE=static-wheel-lock-v2
    if [ "${PROBIGA_RECOVERY_PROTOCOL_VERSION:-}" != \
      "$REQUIRED_RECOVERY_PROTOCOL" ]; then
      echo "production deploy recovery broker capability mismatch; install the new root broker out of band" >&2
      exit 2
    fi
    ;;
  "$RETIRED_DEPLOY_PROTOCOL_V2")
    echo "v2 production deploy protocol is retired and unsupported" >&2
    exit 2
    ;;
  *)
    echo "production deploy broker protocol mismatch" >&2
    exit 2
    ;;
esac
DEPLOY_OPERATION=deploy
RELEASE_MODE=fast
I_KNOW_DDL_CHANGED=0
RELEASE_MODE_EXPLICIT=0
if [ "$#" -eq 1 ] && [ "$1" = --recover-database-guard ]; then
  if [ "$DEPLOY_ARTIFACT_MODE" != static-wheel-lock-v2 ]; then
    echo "v2 production deploy broker cannot authorize recovery" >&2
    exit 2
  fi
  DEPLOY_OPERATION=recover-database-guard
elif [ "$#" -gt 0 ]; then
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --mode)
        test "$#" -ge 2 || {
          echo "--mode requires fast or full" >&2
          exit 2
        }
        test "$RELEASE_MODE_EXPLICIT" -eq 0 || {
          echo "release mode may be selected only once" >&2
          exit 2
        }
        case "$2" in
          fast|full) RELEASE_MODE="$2" ;;
          *) echo "--mode requires fast or full" >&2; exit 2 ;;
        esac
        RELEASE_MODE_EXPLICIT=1
        shift 2
        ;;
      --i-know-ddl-changed)
        test "$#" -ge 2 || {
          echo "--i-know-ddl-changed requires 0 or 1" >&2
          exit 2
        }
        case "$2" in
          0|1) I_KNOW_DDL_CHANGED="$2" ;;
          *) echo "--i-know-ddl-changed requires 0 or 1" >&2; exit 2 ;;
        esac
        shift 2
        ;;
      --strict-windows-manifest)
        STRICT_WINDOWS_MANIFEST=1
        shift
        ;;
      *)
        echo "production deploy engine rejected unsupported arguments" >&2
        exit 2
        ;;
    esac
  done
  if [ "$I_KNOW_DDL_CHANGED" -eq 1 ] && \
    { [ "$RELEASE_MODE" != fast ] || [ "$RELEASE_MODE_EXPLICIT" -ne 1 ]; }; then
    echo "--i-know-ddl-changed requires an explicit --fast" >&2
    exit 2
  fi
fi
if [ "$DEPLOY_OPERATION" = recover-database-guard ]; then
  : "${PROBIGA_RECOVERY_GUARD_SHA:?broker-validated recovery SHA is required}"
  : "${PROBIGA_RECOVERY_TOOL_SHA:?broker-validated recovery tool SHA is required}"
  [[ "$PROBIGA_RECOVERY_GUARD_SHA" =~ ^[0-9a-f]{40}$ ]]
  [[ "$PROBIGA_RECOVERY_TOOL_SHA" =~ ^[0-9a-f]{40}$ ]]
elif [ -n "${PROBIGA_RECOVERY_GUARD_SHA:-}" ] || \
  [ -n "${PROBIGA_RECOVERY_TOOL_SHA:-}" ]; then
  echo "production deploy engine rejected recovery state during normal deploy" >&2
  exit 2
fi
RELEASE_LOG_PREFIX="[MODE=$RELEASE_MODE]"
log_release() {
  printf '%s\n' "$*"
}
log_release_warning() {
  printf 'WARNING: %s\n' "$*" >&2
}
log_release_error() {
  printf 'ERROR: %s\n' "$*" >&2
}
for timing_name in HEARTBEAT_RETRIES HEARTBEAT_INTERVAL \
  HEALTH_RETRIES HEALTH_INTERVAL; do
  timing_value="${!timing_name}"
  [[ "$timing_value" =~ ^[1-9][0-9]?$ ]] || {
    printf '%s ERROR: invalid release timing %s\n' \
      "$RELEASE_LOG_PREFIX" "$timing_name" >&2
    exit 2
  }
  test "$timing_value" -le 60 || {
    printf '%s ERROR: release timing %s exceeds 60\n' \
      "$RELEASE_LOG_PREFIX" "$timing_name" >&2
    exit 2
  }
done
if [ "$DEPLOY_OPERATION" = deploy ]; then
  exec > >(/usr/bin/sed -u "s/^/$RELEASE_LOG_PREFIX /") \
    2> >(/usr/bin/sed -u "s/^/$RELEASE_LOG_PREFIX /" >&2)
fi
preflight_linux_execution_permissions || exit 2
cd "$REPOSITORY_ROOT"
test ! -L "$DEPLOY_LOCK_ROOT"
install -d -o root -g root -m 0700 "$DEPLOY_LOCK_ROOT"
test "$(readlink -f "$DEPLOY_LOCK_ROOT")" = "$DEPLOY_LOCK_ROOT"
test ! -L "$DEPLOY_LOCK_FILE"
touch "$DEPLOY_LOCK_FILE"
chown root:root "$DEPLOY_LOCK_FILE"
chmod 0600 "$DEPLOY_LOCK_FILE"
exec 9>"$DEPLOY_LOCK_FILE"
if ! flock -n 9; then
  echo "Another production deployment holds the remote lock" >&2
  exit 2
fi
release_lock() {
  if [ -n "${CONTROLLED_GOVERNANCE_CONTRACT_TOOL:-}" ]; then
    case "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" in
      /tmp/.probiga-governance-contract.*)
        rm -f -- "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" || true
        ;;
    esac
    CONTROLLED_GOVERNANCE_CONTRACT_TOOL=""
    CONTROLLED_GOVERNANCE_CONTRACT_TOOL_SHA256=""
  fi
  if declare -F cleanup_prepare_artifacts >/dev/null 2>&1; then
    cleanup_prepare_artifacts || true
  fi
}
trap release_lock EXIT
DATABASE_WRITER_GUARD_DIR=/var/lib/probiga/deploy-guards
DATABASE_WRITER_GUARD_FILE="$DATABASE_WRITER_GUARD_DIR/database-migration-unverified"
DATABASE_WRITER_RESTORE_FILE="$DATABASE_WRITER_GUARD_DIR/database-writer-restore-pending"
ACTIVATION_UNIT_SNAPSHOT_DIR="$DATABASE_WRITER_GUARD_DIR/activation-unit-transaction"
ACTIVATION_UNIT_SNAPSHOT_MANIFEST="$ACTIVATION_UNIT_SNAPSHOT_DIR/manifest"
ACTIVATION_UNIT_SNAPSHOT_NEW_MANIFEST="$ACTIVATION_UNIT_SNAPSHOT_DIR/new-manifest"
ACTIVATION_UNIT_SNAPSHOT_PHASE="$ACTIVATION_UNIT_SNAPSHOT_DIR/phase"
ACTIVATION_UNIT_SNAPSHOT_STATE="$ACTIVATION_UNIT_SNAPSHOT_DIR/writer-state"
ACTIVATION_UNIT_SNAPSHOT_STATE_SHA="$ACTIVATION_UNIT_SNAPSHOT_DIR/writer-state.sha256"
ACTIVATION_GOVERNANCE_OLD_SNAPSHOT="$ACTIVATION_UNIT_SNAPSHOT_DIR/governance-task-old.json"
ACTIVATION_GOVERNANCE_OLD_SHA="$ACTIVATION_UNIT_SNAPSHOT_DIR/governance-task-old.sha256"
ACTIVATION_GOVERNANCE_NEW_SNAPSHOT="$ACTIVATION_UNIT_SNAPSHOT_DIR/governance-task-new.json"
ACTIVATION_GOVERNANCE_NEW_SHA="$ACTIVATION_UNIT_SNAPSHOT_DIR/governance-task-new.sha256"
ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT="$ACTIVATION_UNIT_SNAPSHOT_DIR/qmt-announcement-task-old.json"
ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA="$ACTIVATION_UNIT_SNAPSHOT_DIR/qmt-announcement-task-old.sha256"
ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT="$ACTIVATION_UNIT_SNAPSHOT_DIR/qmt-announcement-task-new.json"
ACTIVATION_QMT_ANNOUNCEMENT_NEW_SHA="$ACTIVATION_UNIT_SNAPSHOT_DIR/qmt-announcement-task-new.sha256"
ACTIVATION_RECEIPT_PENDING="$ACTIVATION_UNIT_SNAPSHOT_DIR/deployed-receipt-pending.json"
ACTIVATION_RECEIPT_PENDING_SHA="$ACTIVATION_UNIT_SNAPSHOT_DIR/deployed-receipt-pending.sha256"
V2_FORWARD_FINALIZED_SHA=""
V2_FORWARD_FINALIZED_REQUEST_MATCH=0
V2_FORWARD_PRESERVED_NO_RECEIPT_SHA=""
V2_FORWARD_PRESERVED_MAIN_RECORD=""
V2_FORWARD_PRESERVED_SCHEDULER_RECORD=""
V2_FORWARD_PRESERVED_AI_SERVICE_RECORD=""
V2_FORWARD_PRESERVED_AI_TIMER_RECORD=""
V2_RECOVERY_STEP=not-started
# A completed production health scan has taken about 21 minutes.  Bound each
# direct database gate at 30 minutes so a wedged query cannot leave every
# writer fenced forever, while preserving measured headroom for a healthy run.
CONTROLLED_DATABASE_GATE_TIMEOUT=30m
CONTROLLED_DATABASE_GATE_KILL_AFTER=30s
CONTROLLED_RECOVERY_CUTOVER_RESERVE_SECONDS=10800
CONTROLLED_RECOVERY_UNIT_START_TIMEOUT=2m
readonly CONTROLLED_DATABASE_GATE_TIMEOUT CONTROLLED_DATABASE_GATE_KILL_AFTER \
  CONTROLLED_RECOVERY_CUTOVER_RESERVE_SECONDS \
  CONTROLLED_RECOVERY_UNIT_START_TIMEOUT
ACTIVATION_RELEASE_IDENTITY="$ACTIVATION_UNIT_SNAPSHOT_DIR/release-identity"
ACTIVATION_RELEASE_IDENTITY_SHA="$ACTIVATION_UNIT_SNAPSHOT_DIR/release-identity.sha256"
RECEIPT_DIR=/var/lib/probiga/deploy-receipts
DEPLOY_FAILURE_AUDIT_DIR=/var/lib/probiga/deploy-failure-audit
DATABASE_WRITER_GUARD_DROPIN_NAME=database-writer-guard.conf
RECOVERY_CUTOVER_DROPIN_NAME=zzzzzz-probiga-governance-cutover.conf
MAIN_RELEASE_DROPIN=/etc/systemd/system/probiga.service.d/scheduler.conf
SCHEDULER_UNIT=/etc/systemd/system/probiga-scheduler.service
AI_WORKER_DROPIN=/etc/systemd/system/probiga-ai-recommendation-worker.service.d/release-runtime.conf
STATIC_RELEASE_LINK=/opt/ProBigA-current
MAIN_DATABASE_WRITER_GUARD_DROPIN="/etc/systemd/system/probiga.service.d/$DATABASE_WRITER_GUARD_DROPIN_NAME"
SCHEDULER_DATABASE_WRITER_GUARD_DROPIN="/etc/systemd/system/probiga-scheduler.service.d/$DATABASE_WRITER_GUARD_DROPIN_NAME"
AI_SERVICE_DATABASE_WRITER_GUARD_DROPIN="/etc/systemd/system/probiga-ai-recommendation-worker.service.d/$DATABASE_WRITER_GUARD_DROPIN_NAME"
AI_TIMER_DATABASE_WRITER_GUARD_DROPIN="/etc/systemd/system/probiga-ai-recommendation-worker.timer.d/$DATABASE_WRITER_GUARD_DROPIN_NAME"
MAIN_RECOVERY_CUTOVER_DROPIN="/etc/systemd/system/probiga.service.d/$RECOVERY_CUTOVER_DROPIN_NAME"
SCHEDULER_RECOVERY_CUTOVER_DROPIN="/etc/systemd/system/probiga-scheduler.service.d/$RECOVERY_CUTOVER_DROPIN_NAME"
AI_SERVICE_RECOVERY_CUTOVER_DROPIN="/etc/systemd/system/probiga-ai-recommendation-worker.service.d/$RECOVERY_CUTOVER_DROPIN_NAME"
declare -a DATABASE_WRITER_GUARD_DROPINS=(
  "$MAIN_DATABASE_WRITER_GUARD_DROPIN"
  "$SCHEDULER_DATABASE_WRITER_GUARD_DROPIN"
  "$AI_SERVICE_DATABASE_WRITER_GUARD_DROPIN"
  "$AI_TIMER_DATABASE_WRITER_GUARD_DROPIN"
)
declare -a ACTIVATION_UNIT_PATHS=(
  "$MAIN_RELEASE_DROPIN"
  /etc/systemd/system/probiga.service.d/release.conf
  /etc/systemd/system/probiga.service.d/release-path.conf
  /etc/systemd/system/probiga.service.d/release-revision.conf
  /etc/systemd/system/probiga.service.d/zz-probiga-env.conf
  "$SCHEDULER_UNIT"
  /etc/systemd/system/probiga-scheduler.service.d/release.conf
  /etc/systemd/system/probiga-scheduler.service.d/release-path.conf
  /etc/systemd/system/probiga-scheduler.service.d/release-revision.conf
  /etc/systemd/system/probiga-scheduler.service.d/zz-probiga-env.conf
  "$AI_WORKER_DROPIN"
  "$STATIC_RELEASE_LINK"
)
activation_snapshot_assert_container() {
  test -d "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test "$(readlink -f "$ACTIVATION_UNIT_SNAPSHOT_DIR")" = \
    "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test "$(stat -c '%U:%G' "$ACTIVATION_UNIT_SNAPSHOT_DIR")" = root:root || \
    return 1
  test "$(stat -c '%a' "$ACTIVATION_UNIT_SNAPSHOT_DIR")" = 700 || return 1
  controlled_guard_assert_file "$ACTIVATION_UNIT_SNAPSHOT_MANIFEST" 600 || \
    return 1
  controlled_guard_assert_file "$ACTIVATION_UNIT_SNAPSHOT_NEW_MANIFEST" 600 || \
    return 1
  controlled_guard_assert_file "$ACTIVATION_UNIT_SNAPSHOT_PHASE" 600 || return 1
  controlled_guard_assert_file "$ACTIVATION_UNIT_SNAPSHOT_STATE" 600 || return 1
  controlled_guard_assert_file "$ACTIVATION_UNIT_SNAPSHOT_STATE_SHA" 600 || \
    return 1
  controlled_guard_assert_file "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" 600 || \
    return 1
  controlled_guard_assert_file "$ACTIVATION_GOVERNANCE_OLD_SHA" 600 || return 1
  controlled_guard_assert_file \
    "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" 600 || return 1
  controlled_guard_assert_file "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA" 600 || \
    return 1
  controlled_guard_assert_file "$ACTIVATION_RELEASE_IDENTITY" 600 || return 1
  controlled_guard_assert_file "$ACTIVATION_RELEASE_IDENTITY_SHA" 600 || \
    return 1
  test "$(<"$ACTIVATION_UNIT_SNAPSHOT_STATE_SHA")" = \
    "$(sha256sum "$ACTIVATION_UNIT_SNAPSHOT_STATE" | cut -d' ' -f1)" || return 1
  test "$(<"$ACTIVATION_GOVERNANCE_OLD_SHA")" = \
    "$(sha256sum "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" | cut -d' ' -f1)" || \
    return 1
  test "$(<"$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA")" = \
    "$(sha256sum "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" | cut -d' ' -f1)" || \
    return 1
  test "$(<"$ACTIVATION_RELEASE_IDENTITY_SHA")" = \
    "$(sha256sum "$ACTIVATION_RELEASE_IDENTITY" | cut -d' ' -f1)" || \
    return 1
  test -d "$ACTIVATION_UNIT_SNAPSHOT_DIR/files" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR/files" || return 1
  test "$(stat -c '%U:%G' "$ACTIVATION_UNIT_SNAPSHOT_DIR/files")" = \
    root:root || return 1
  test "$(stat -c '%a' "$ACTIVATION_UNIT_SNAPSHOT_DIR/files")" = 700 || \
    return 1
  test -d "$ACTIVATION_UNIT_SNAPSHOT_DIR/new-files" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR/new-files" || return 1
  test "$(stat -c '%U:%G' "$ACTIVATION_UNIT_SNAPSHOT_DIR/new-files")" = \
    root:root || return 1
  test "$(stat -c '%a' "$ACTIVATION_UNIT_SNAPSHOT_DIR/new-files")" = 700 || \
    return 1
  return 0
}
activation_snapshot_validate_release_identity() {
  local expected_release="$1"
  local adapter_registry_seal_sha
  local new_release
  local old_release
  local release_tree_sha
  local -a lines=()
  activation_snapshot_assert_container || return 1
  mapfile -t lines < "$ACTIVATION_RELEASE_IDENTITY" || return 1
  test "${#lines[@]}" -eq 5 || return 1
  test "${lines[0]}" = probiga.activation-release-identity.v1 || return 1
  case "${lines[1]}" in new_release=*) new_release="${lines[1]#new_release=}" ;; *) return 1 ;; esac
  case "${lines[2]}" in old_release=*) old_release="${lines[2]#old_release=}" ;; *) return 1 ;; esac
  case "${lines[3]}" in release_tree_sha256=*) release_tree_sha="${lines[3]#release_tree_sha256=}" ;; *) return 1 ;; esac
  case "${lines[4]}" in adapter_registry_seal_sha256=*) adapter_registry_seal_sha="${lines[4]#adapter_registry_seal_sha256=}" ;; *) return 1 ;; esac
  test "$new_release" = "$expected_release" || return 1
  [[ "$new_release" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$old_release" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  [[ "$adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  return 0
}
activation_snapshot_old_release() {
  local expected_release="$1"
  local -a lines=()
  activation_snapshot_validate_release_identity "$expected_release" || return 1
  mapfile -t lines < "$ACTIVATION_RELEASE_IDENTITY" || return 1
  printf '%s\n' "${lines[2]#old_release=}"
}
controlled_guard_component_sha() {
  local linux_sha="$1"
  local component="$2"
  local code_root="$CODE_RELEASE_ROOT/$linux_sha"
  local module_path="$code_root/server/common/component_release.py"
  local manifest_path="/var/lib/probiga/release-artifacts/$linux_sha/component-release.json"
  local tracked_module
  [[ "$linux_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  test "$linux_sha" != 0000000000000000000000000000000000000000 || return 1
  case "$component" in linux|windows|contract) ;; *) return 1 ;; esac
  test -d "$code_root" || return 1
  test ! -L "$code_root" || return 1
  test "$(readlink -f "$code_root")" = "$code_root" || return 1
  test "$(stat -c '%U:%G' "$code_root")" = root:root || return 1
  test -z "$(find -P "$code_root" -xdev \
    \( ! -user root -o -perm /022 \) -print -quit)" || return 1
  test "$(git -C "$code_root" rev-parse HEAD)" = "$linux_sha" || return 1
  controlled_guard_assert_recovery_code_tree_clean "$code_root" "$linux_sha" || return 1
  tracked_module="$(git -C "$code_root" ls-tree --name-only \
    "$linux_sha" -- server/common/component_release.py)" || return 1
  if [ -z "$tracked_module" ]; then
    # A sealed pre-component release had one coordinated identity. This only
    # identifies that old artifact for rollback; new code never gets a fallback.
    test ! -e "$module_path" || return 1
    test ! -L "$module_path" || return 1
    test ! -e "$manifest_path" || return 1
    test ! -L "$manifest_path" || return 1
    printf '%s\n' "$linux_sha"
    return 0
  fi
  test "$tracked_module" = server/common/component_release.py || return 1
  test -f "$module_path" || return 1
  test ! -L "$module_path" || return 1
  /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin \
    PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
    PROBIGA_DEPLOYMENT_MODE=production \
    PROBIGA_EXPECTED_GIT_SHA="$linux_sha" \
    PROBIGA_BUILD_COMMIT_SHA="$linux_sha" \
    PROBIGA_COMPONENT_RELEASE_PATH="$manifest_path" \
    PYTHONPATH="$code_root" \
    /usr/bin/python3.14 -P -c \
      'import sys; from server.common.component_release import runtime_component_build_sha; print(runtime_component_build_sha(sys.argv[1]))' \
      "$component"
}
activation_snapshot_validate_governance_new() {
  local sha
  local snapshot
  for snapshot in "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" \
    "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT"; do
    case "$snapshot" in
      "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT")
        sha="$ACTIVATION_GOVERNANCE_NEW_SHA"
        ;;
      "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT")
        sha="$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SHA"
        ;;
      *) return 1 ;;
    esac
    controlled_guard_assert_file "$snapshot" 600 || return 1
    if [ -e "$sha" ] || [ -L "$sha" ]; then
      controlled_guard_assert_file "$sha" 600 || return 1
      test "$(<"$sha")" = "$(sha256sum "$snapshot" | cut -d' ' -f1)" || \
        return 1
    else
      # The canonical snapshot is fsynced and atomically renamed before its
      # redundant checksum, so a crash in between remains safely recoverable.
      test ! -e "$sha" || return 1
      test ! -L "$sha" || return 1
    fi
  done
  return 0
}
activation_snapshot_task_seal_valid() {
  controlled_guard_assert_file "$1" 600 && controlled_guard_assert_file "$2" 600 &&
    test "$(<"$2")" = "$(sha256sum "$1" | cut -d' ' -f1)"
}
activation_snapshot_task_new_state() {
  if [ ! -e "$1" ] && [ ! -L "$1" ] && [ ! -e "$2" ] && [ ! -L "$2" ]; then
    echo missing
  else
    activation_snapshot_task_seal_valid "$1" "$2" || return 1
    echo sealed
  fi
}
activation_snapshot_install_task_new() {
  local source="$1"
  local target_snapshot="$2"
  local target_sha="$3"
  local temporary_prefix="$4"
  local snapshot_tmp
  local sha_tmp
  activation_snapshot_validate "$EXPECTED_SHA" >/dev/null || return 1
  test -f "$source" || return 1
  test ! -L "$source" || return 1
  snapshot_tmp="$(mktemp "$ACTIVATION_UNIT_SNAPSHOT_DIR/.${temporary_prefix}-new.XXXXXX")" || \
    return 1
  sha_tmp="$(mktemp "$ACTIVATION_UNIT_SNAPSHOT_DIR/.${temporary_prefix}-new-sha.XXXXXX")" || {
    rm -f -- "$snapshot_tmp"
    return 1
  }
  if ! install -o root -g root -m 0600 "$source" "$snapshot_tmp" || \
    ! printf '%s\n' "$(sha256sum "$snapshot_tmp" | cut -d' ' -f1)" \
      > "$sha_tmp" || ! chown root:root "$sha_tmp" || ! chmod 0600 "$sha_tmp" || \
    ! sync -f "$snapshot_tmp" || ! sync -f "$sha_tmp" || \
    ! mv -fT "$snapshot_tmp" "$target_snapshot" || \
    ! mv -fT "$sha_tmp" "$target_sha" || \
    ! sync -f "$ACTIVATION_UNIT_SNAPSHOT_DIR"; then
    rm -f -- "$snapshot_tmp" "$sha_tmp"
    return 1
  fi
  controlled_guard_assert_file "$target_snapshot" 600 || return 1
  controlled_guard_assert_file "$target_sha" 600 || return 1
  test "$(<"$target_sha")" = \
    "$(sha256sum "$target_snapshot" | cut -d' ' -f1)" || return 1
  return 0
}
activation_snapshot_install_governance_new() {
  activation_snapshot_install_task_new "$1" \
    "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" \
    "$ACTIVATION_GOVERNANCE_NEW_SHA" governance
}
activation_snapshot_install_qmt_announcement_new() {
  activation_snapshot_install_task_new "$1" \
    "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT" \
    "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SHA" qmt-announcement || return 1
  activation_snapshot_validate_governance_new || return 1
  return 0
}
activation_snapshot_validate_receipt_pending() {
  local expected_release="$1"
  controlled_guard_assert_file "$ACTIVATION_RECEIPT_PENDING" 600 || return 1
  if [ -e "$ACTIVATION_RECEIPT_PENDING_SHA" ] || \
    [ -L "$ACTIVATION_RECEIPT_PENDING_SHA" ]; then
    controlled_guard_assert_file "$ACTIVATION_RECEIPT_PENDING_SHA" 600 || \
      return 1
    test "$(<"$ACTIVATION_RECEIPT_PENDING_SHA")" = \
      "$(sha256sum "$ACTIVATION_RECEIPT_PENDING" | cut -d' ' -f1)" || return 1
  else
    # The canonical JSON is independently fsynced and atomically renamed first.
    # A crash before the redundant checksum rename is therefore recoverable.
    test ! -e "$ACTIVATION_RECEIPT_PENDING_SHA" || return 1
    test ! -L "$ACTIVATION_RECEIPT_PENDING_SHA" || return 1
  fi
  /usr/bin/python3.14 -I - "$ACTIVATION_RECEIPT_PENDING" \
    "$expected_release" <<'PY'
import hashlib
import json
import re
import sys
from pathlib import Path

payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
sha = sys.argv[2]
valid = (
    isinstance(payload, dict)
    and payload.get("schema_version") == "probiga.deploy-receipt.v4"
    and payload.get("status") == "DEPLOYED"
    and payload.get("expected_sha") == sha
    and payload.get("active_sha") == sha
    and re.fullmatch(r"[0-9a-f]{40}", sha) is not None
)
raise SystemExit(0 if valid else 2)
PY
}
activation_snapshot_assert_pending_receipt_absent() {
  test ! -e "$ACTIVATION_RECEIPT_PENDING" || return 1
  test ! -L "$ACTIVATION_RECEIPT_PENDING" || return 1
  test ! -e "$ACTIVATION_RECEIPT_PENDING_SHA" || return 1
  test ! -L "$ACTIVATION_RECEIPT_PENDING_SHA" || return 1
  return 0
}
activation_snapshot_receipt_matches_current_v2_request() {
  local expected_release="$1"
  activation_snapshot_validate_receipt_pending "$expected_release" || return 1
  /usr/bin/python3.14 -I - "$ACTIVATION_RECEIPT_PENDING" \
    "$expected_release" "$EXPECTED_INPUT_LOCK_SHA256" "$EXPECTED_ADATA_SHA" \
    "$EXPECTED_ADATA_TREE_SHA256" <<'PY'
import json
import re
import sys
from pathlib import Path

payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
release_sha, input_lock_sha256, adata_sha, adata_tree_sha256 = sys.argv[2:]
expected_identity = (
    ("expected_sha", release_sha),
    ("active_sha", release_sha),
    ("expected_input_lock_sha256", input_lock_sha256),
    ("active_input_lock_sha256", input_lock_sha256),
    # V2 builds install the CI-resolved freeze verbatim, so its digest must
    # equal the request's input-lock digest even before a new build is made.
    ("expected_resolved_freeze_sha256", input_lock_sha256),
    ("active_resolved_freeze_sha256", input_lock_sha256),
    ("expected_adata_sha", adata_sha),
    ("active_adata_sha", adata_sha),
    ("expected_adata_tree_sha256", adata_tree_sha256),
    ("active_adata_tree_sha256", adata_tree_sha256),
)
valid = (
    isinstance(payload, dict)
    and re.fullmatch(r"[0-9a-f]{40}", release_sha) is not None
    and re.fullmatch(r"[0-9a-f]{64}", input_lock_sha256) is not None
    and re.fullmatch(r"[0-9a-f]{40}", adata_sha) is not None
    and re.fullmatch(r"[0-9a-f]{64}", adata_tree_sha256) is not None
    and all(payload.get(key) == value for key, value in expected_identity)
)
raise SystemExit(0 if valid else 2)
PY
}
finalized_receipt_matches_current_v2_request() {
  local candidate
  local receipt_hash
  test -d "$RECEIPT_DIR" || return 1
  test ! -L "$RECEIPT_DIR" || return 1
  test "$(readlink -f "$RECEIPT_DIR")" = "$RECEIPT_DIR" || return 1
  test "$(stat -c '%U:%G' "$RECEIPT_DIR")" = root:root || return 1
  test "$(stat -c '%a' "$RECEIPT_DIR")" = 700 || return 1
  while IFS= read -r -d '' candidate; do
    case "$candidate" in
      "$RECEIPT_DIR/$EXPECTED_SHA-finalized-"*.json) ;;
      *) continue ;;
    esac
    controlled_guard_assert_file "$candidate" 600 || continue
    receipt_hash="${candidate##*-finalized-}"
    receipt_hash="${receipt_hash%.json}"
    [[ "$receipt_hash" =~ ^[0-9a-f]{64}$ ]] || continue
    test "$(sha256sum "$candidate" | cut -d' ' -f1)" = "$receipt_hash" || \
      continue
    if /usr/bin/python3.14 -I - "$candidate" "$EXPECTED_SHA" \
      "$EXPECTED_INPUT_LOCK_SHA256" "$EXPECTED_RESOLVED_FREEZE_SHA256" \
      "$EXPECTED_WHEEL_MANIFEST_SHA256" "$EXPECTED_ADATA_SHA" \
      "$EXPECTED_ADATA_TREE_SHA256" <<'PY'
import json
import re
import sys
from pathlib import Path

payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
(
    release_sha,
    input_lock_sha256,
    resolved_freeze_sha256,
    wheel_manifest_sha256,
    adata_sha,
    adata_tree_sha256,
) = sys.argv[2:]
expected_identity = (
    ("expected_sha", release_sha),
    ("active_sha", release_sha),
    ("expected_input_lock_sha256", input_lock_sha256),
    ("active_input_lock_sha256", input_lock_sha256),
    ("expected_resolved_freeze_sha256", resolved_freeze_sha256),
    ("active_resolved_freeze_sha256", resolved_freeze_sha256),
    ("expected_wheel_manifest_sha256", wheel_manifest_sha256),
    ("expected_adata_sha", adata_sha),
    ("active_adata_sha", adata_sha),
    ("expected_adata_tree_sha256", adata_tree_sha256),
    ("active_adata_tree_sha256", adata_tree_sha256),
)
valid = (
    isinstance(payload, dict)
    and payload.get("schema_version") == "probiga.deploy-receipt.v4"
    and payload.get("status") == "DEPLOYED"
    and re.fullmatch(r"[0-9a-f]{40}", release_sha) is not None
    and all(
        re.fullmatch(r"[0-9a-f]{64}", value) is not None
        for value in (
            input_lock_sha256,
            resolved_freeze_sha256,
            wheel_manifest_sha256,
            adata_tree_sha256,
        )
    )
    and re.fullmatch(r"[0-9a-f]{40}", adata_sha) is not None
    and all(payload.get(key) == value for key, value in expected_identity)
)
raise SystemExit(0 if valid else 2)
PY
    then
      return 0
    fi
  done < <(find -P "$RECEIPT_DIR" -mindepth 1 -maxdepth 1 -type f \
    -name "$EXPECTED_SHA-finalized-*.json" -print0)
  return 1
}
activation_snapshot_validate_rollback_receipt_state() {
  local expected_release="$1"
  local phase="$2"
  if [ -e "$ACTIVATION_RECEIPT_PENDING" ] || \
    [ -L "$ACTIVATION_RECEIPT_PENDING" ] || \
    [ -e "$ACTIVATION_RECEIPT_PENDING_SHA" ] || \
    [ -L "$ACTIVATION_RECEIPT_PENDING_SHA" ]; then
    # A disconnected caller can leave a sealed forward receipt after the
    # forward runtime started or while its same-process rollback was running.
    # The receipt is not authority to keep that runtime: accept only the
    # complete, hash-verified pair in a phase reachable after forward startup.
    # The journal is removed only after the old runtime is verified again.
    case "$phase" in
      runtime-units-installed|restoring-old|old-set-restored|\
      old-runtime-verified) ;;
      *) return 1 ;;
    esac
    activation_snapshot_validate_receipt_pending "$expected_release" || return 1
  fi
  return 0
}
publish_deployed_receipt_pending() {
  local guarded_sha="$1"
  local pending_sha
  local receipt_target
  local receipt_tmp
  activation_snapshot_validate_receipt_pending "$guarded_sha" || return 1
  if [ -e "$ACTIVATION_RECEIPT_PENDING_SHA" ] || \
    [ -L "$ACTIVATION_RECEIPT_PENDING_SHA" ]; then
    pending_sha="$(<"$ACTIVATION_RECEIPT_PENDING_SHA")" || return 1
  else
    pending_sha="$(sha256sum "$ACTIVATION_RECEIPT_PENDING" | cut -d' ' -f1)" || \
      return 1
  fi
  [[ "$pending_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  install -d -o root -g root -m 0700 "$RECEIPT_DIR" || return 1
  test ! -L "$RECEIPT_DIR" || return 1
  test "$(readlink -f "$RECEIPT_DIR")" = "$RECEIPT_DIR" || return 1
  receipt_target="$RECEIPT_DIR/$guarded_sha-finalized-$pending_sha.json"
  if [ -e "$receipt_target" ] || [ -L "$receipt_target" ]; then
    controlled_guard_assert_file "$receipt_target" 600 || return 1
    cmp --silent "$ACTIVATION_RECEIPT_PENDING" "$receipt_target" || return 1
    sync -f "$RECEIPT_DIR" || return 1
    return 0
  fi
  receipt_tmp="$(mktemp "$RECEIPT_DIR/.finalized-receipt.XXXXXX")" || return 1
  if ! install -o root -g root -m 0600 "$ACTIVATION_RECEIPT_PENDING" \
      "$receipt_tmp" || ! sync -f "$receipt_tmp" || \
    ! mv -fT "$receipt_tmp" "$receipt_target" || \
    ! sync -f "$RECEIPT_DIR"; then
    rm -f -- "$receipt_tmp"
    return 1
  fi
  controlled_guard_assert_file "$receipt_target" 600 || return 1
  cmp --silent "$ACTIVATION_RECEIPT_PENDING" "$receipt_target" || return 1
  return 0
}
activation_snapshot_phase() {
  local phase
  activation_snapshot_assert_container || return 1
  phase="$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" || return 1
  case "$phase" in
    prepared|runtime-units-installing|runtime-units-installed|\
    restoring-old|old-set-restored|old-runtime-verified|\
    restoring-new-no-receipt|new-runtime-preserved-no-receipt|\
    new-runtime-verified|finalized) ;;
    *) return 1 ;;
  esac
  printf '%s\n' "$phase"
}
activation_snapshot_set_phase() {
  local expected_release="$1"
  local next_phase="$2"
  local phase_tmp
  case "$next_phase" in
    prepared|runtime-units-installing|runtime-units-installed|\
    restoring-old|old-set-restored|old-runtime-verified|\
    restoring-new-no-receipt|new-runtime-preserved-no-receipt|\
    new-runtime-verified|finalized) ;;
    *) return 1 ;;
  esac
  activation_snapshot_validate "$expected_release" >/dev/null || return 1
  case "$next_phase" in
    restoring-new-no-receipt|new-runtime-preserved-no-receipt)
      activation_snapshot_validate_new "$expected_release" || return 1
      activation_snapshot_validate_governance_new || return 1
      activation_snapshot_assert_pending_receipt_absent || return 1
      ;;
    new-runtime-verified|finalized)
      activation_snapshot_validate_governance_new || return 1
      activation_snapshot_validate_receipt_pending "$expected_release" || return 1
      ;;
  esac
  phase_tmp="$(mktemp "$ACTIVATION_UNIT_SNAPSHOT_DIR/.phase.XXXXXX")" || \
    return 1
  if ! printf '%s\n' "$next_phase" > "$phase_tmp" || \
    ! chown root:root "$phase_tmp" || ! chmod 0600 "$phase_tmp" || \
    ! mv -fT "$phase_tmp" "$ACTIVATION_UNIT_SNAPSHOT_PHASE"; then
    rm -f -- "$phase_tmp"
    return 1
  fi
  sync -f "$ACTIVATION_UNIT_SNAPSHOT_PHASE" || return 1
  sync -f "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = "$next_phase" || return 1
  return 0
}
activation_snapshot_validate() {
  local expected_release="$1"
  local expected_path
  local file_sha
  local index=0
  local kind
  local manifest_release
  local mode
  local path
  local payload
  local phase
  local -a lines=()
  activation_snapshot_assert_container || return 1
  mapfile -t lines < "$ACTIVATION_UNIT_SNAPSHOT_MANIFEST" || return 1
  test "${#lines[@]}" -eq "$((${#ACTIVATION_UNIT_PATHS[@]} + 2))" || \
    return 1
  test "${lines[0]}" = probiga.activation-unit-transaction.v1 || return 1
  case "${lines[1]}" in
    release=*) manifest_release="${lines[1]#release=}" ;;
    *) return 1 ;;
  esac
  test "$manifest_release" = "$expected_release" || return 1
  [[ "$manifest_release" =~ ^[0-9a-f]{40}$ ]] || return 1
  activation_snapshot_validate_release_identity "$expected_release" || return 1
  for expected_path in "${ACTIVATION_UNIT_PATHS[@]}"; do
    IFS='|' read -r kind path mode file_sha payload \
      <<< "${lines[$((index + 2))]}" || return 1
    test "$path" = "$expected_path" || return 1
    case "$kind" in
      missing)
        test "$mode:$file_sha:$payload" = '-:-:-' || return 1
        ;;
      file)
        [[ "$mode" =~ ^[0-7]{3,4}$ ]] || return 1
        [[ "$file_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
        test "$payload" = "files/$index" || return 1
        controlled_guard_assert_file \
          "$ACTIVATION_UNIT_SNAPSHOT_DIR/$payload" 600 || return 1
        test "$(sha256sum "$ACTIVATION_UNIT_SNAPSHOT_DIR/$payload" | \
          cut -d' ' -f1)" = "$file_sha" || return 1
        ;;
      symlink)
        test "$expected_path" = "$STATIC_RELEASE_LINK" || return 1
        test "$mode" = - || return 1
        [[ "$file_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
        if [ "$payload" != /opt/ProBigA ] && \
          [[ ! "$payload" =~ ^/opt/ProBigA-releases/[0-9a-f]{40}$ ]]; then
          return 1
        fi
        test "$(printf '%s' "$payload" | sha256sum | cut -d' ' -f1)" = \
          "$file_sha" || return 1
        ;;
      *) return 1 ;;
    esac
    index=$((index + 1))
  done
  activation_snapshot_phase_unchecked >/dev/null || return 1
  phase="$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" || return 1
  case "$phase" in
    restoring-new-no-receipt|new-runtime-preserved-no-receipt)
      activation_snapshot_validate_new "$expected_release" || return 1
      activation_snapshot_validate_governance_new || return 1
      activation_snapshot_assert_pending_receipt_absent || return 1
      ;;
    new-runtime-verified|finalized)
      activation_snapshot_validate_governance_new || return 1
      activation_snapshot_validate_receipt_pending "$expected_release" || return 1
      ;;
  esac
  return 0
}
activation_snapshot_phase_unchecked() {
  local phase
  phase="$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" || return 1
  case "$phase" in
    prepared|runtime-units-installing|runtime-units-installed|\
    restoring-old|old-set-restored|old-runtime-verified|\
    restoring-new-no-receipt|new-runtime-preserved-no-receipt|\
    new-runtime-verified|finalized) return 0 ;;
    *) return 1 ;;
  esac
}
activation_snapshot_committed_phase_for_release() {
  local expected_release="$1"
  local phase
  local recorded_release
  recorded_release="$(activation_snapshot_recorded_release)" || return 1
  test "$recorded_release" = "$expected_release" || return 1
  phase="$(activation_snapshot_phase)" || return 1
  case "$phase" in
    old-runtime-verified|new-runtime-preserved-no-receipt|\
    new-runtime-verified|finalized) ;;
    *) return 1 ;;
  esac
  printf '%s\n' "$phase"
}
activation_snapshot_recorded_release() {
  local release
  local -a lines=()
  activation_snapshot_assert_container || return 1
  mapfile -t lines < "$ACTIVATION_UNIT_SNAPSHOT_MANIFEST" || return 1
  test "${#lines[@]}" -ge 2 || return 1
  case "${lines[1]}" in
    release=*) release="${lines[1]#release=}" ;;
    *) return 1 ;;
  esac
  [[ "$release" =~ ^[0-9a-f]{40}$ ]] || return 1
  activation_snapshot_validate "$release" >/dev/null || return 1
  printf '%s\n' "$release"
}
activation_snapshot_retire_verified_transaction() {
  local retired_dir
  test -d "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  retired_dir="$(mktemp -d \
    "$DATABASE_WRITER_GUARD_DIR/.activation-unit-transaction.retired.XXXXXX")" || \
    return 1
  case "$retired_dir" in
    "$DATABASE_WRITER_GUARD_DIR"/.activation-unit-transaction.retired.*) ;;
    *) return 1 ;;
  esac
  test -d "$retired_dir" || return 1
  test ! -L "$retired_dir" || return 1
  if ! rmdir -- "$retired_dir" || \
    ! mv -T -- "$ACTIVATION_UNIT_SNAPSHOT_DIR" "$retired_dir"; then
    rm -rf -- "$retired_dir" 2>/dev/null || true
    return 1
  fi
  # The same-filesystem rename is the logical commit.  Everything below is
  # best-effort physical cleanup: faults or SIGKILL can leave only an inert
  # tombstone, never a half-deleted active transaction that wedges recovery.
  sync -f "$DATABASE_WRITER_GUARD_DIR" || {
    echo "Warning: activation transaction retire fsync failed" >&2 || true
  }
  rm -rf -- "$retired_dir" || {
    echo "Warning: retired activation transaction cleanup failed: $retired_dir" \
      >&2 || true
  }
  sync -f "$DATABASE_WRITER_GUARD_DIR" || {
    echo "Warning: retired activation transaction cleanup fsync failed" >&2 || true
  }
  test ! -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  return 0
}
activation_snapshot_remove_finalized_before_deploy() {
  local recorded_release
  local phase
  recorded_release="$(activation_snapshot_recorded_release)" || return 1
  activation_snapshot_validate_new "$recorded_release" || return 1
  phase="$(activation_snapshot_phase)" || return 1
  test "$phase" = finalized || return 1
  activation_snapshot_assert_new_set "$recorded_release" || return 1
  # The pending receipt lives inside the transaction directory.  Publish its
  # sealed, content-addressed copy before removing the only durable source.
  publish_deployed_receipt_pending "$recorded_release" || return 1
  activation_snapshot_retire_verified_transaction || return 1
  test ! -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  return 0
}
activation_snapshot_remove_old_runtime_verified() {
  local recorded_release
  local phase
  recorded_release="$(activation_snapshot_recorded_release)" || return 1
  phase="$(activation_snapshot_phase)" || return 1
  test "$phase" = old-runtime-verified || return 1
  activation_snapshot_assert_old_set "$recorded_release" || return 1
  activation_snapshot_retire_verified_transaction || return 1
  test ! -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  return 0
}
activation_snapshot_remove_new_runtime_preserved_no_receipt() {
  local recorded_release
  local phase
  recorded_release="$(activation_snapshot_recorded_release)" || return 1
  activation_snapshot_validate_new "$recorded_release" || return 1
  activation_snapshot_validate_governance_new || return 1
  activation_snapshot_assert_pending_receipt_absent || return 1
  phase="$(activation_snapshot_phase)" || return 1
  test "$phase" = new-runtime-preserved-no-receipt || return 1
  activation_snapshot_assert_new_set "$recorded_release" || return 1
  test ! -e "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -e "$DATABASE_WRITER_RESTORE_FILE" || return 1
  test ! -L "$DATABASE_WRITER_RESTORE_FILE" || return 1
  activation_snapshot_retire_verified_transaction || return 1
  test ! -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  return 0
}
activation_snapshot_append_new_record() {
  local build_dir="$1"
  local manifest="$2"
  local index="$3"
  local path="$4"
  local source=""
  local target=""
  case "$path" in
    "$MAIN_RELEASE_DROPIN") source="$PREPARED_MAIN_DROPIN" ;;
    "$SCHEDULER_UNIT") source="$PREPARED_SCHEDULER_DROPIN" ;;
    "${SCHEDULER_RESOURCE_DROPIN:-}") source="$PREPARED_SCHEDULER_RESOURCES" ;;
    "$AI_WORKER_DROPIN")
      if [ "${AI_WORKER_UNIT_PRESENT:-0}" -eq 1 ]; then
        source="$PREPARED_AI_WORKER_DROPIN"
      elif [ -f "$path" ] && [ ! -L "$path" ]; then
        source="$path"
      elif [ -e "$path" ] || [ -L "$path" ]; then
        return 1
      fi
      ;;
    "$STATIC_RELEASE_LINK")
      target="$CODE_RELEASE_ROOT/$EXPECTED_SHA"
      printf 'symlink|%s|-|%s|%s\n' "$path" \
        "$(printf '%s' "$target" | sha256sum | cut -d' ' -f1)" "$target" \
        >> "$manifest" || return 1
      return 0
      ;;
    *)
      printf 'missing|%s|-|-|-\n' "$path" >> "$manifest" || return 1
      return 0
      ;;
  esac
  if [ -z "$source" ]; then
    printf 'missing|%s|-|-|-\n' "$path" >> "$manifest" || return 1
    return 0
  fi
  test -f "$source" || return 1
  test ! -L "$source" || return 1
  install -o root -g root -m 0600 "$source" \
    "$build_dir/new-files/$index" || return 1
  printf 'file|%s|644|%s|new-files/%s\n' "$path" \
    "$(sha256sum "$build_dir/new-files/$index" | cut -d' ' -f1)" "$index" \
    >> "$manifest" || return 1
  return 0
}

activation_snapshot_validate_new() {
  local expected_release="$1"
  local expected_path
  local file_sha
  local index=0
  local kind
  local manifest_release
  local mode
  local path
  local payload
  local -a lines=()
  activation_snapshot_assert_container || return 1
  mapfile -t lines < "$ACTIVATION_UNIT_SNAPSHOT_NEW_MANIFEST" || return 1
  test "${#lines[@]}" -eq "$((${#ACTIVATION_UNIT_PATHS[@]} + 2))" || \
    return 1
  test "${lines[0]}" = probiga.activation-unit-target.v1 || return 1
  case "${lines[1]}" in
    release=*) manifest_release="${lines[1]#release=}" ;;
    *) return 1 ;;
  esac
  test "$manifest_release" = "$expected_release" || return 1
  for expected_path in "${ACTIVATION_UNIT_PATHS[@]}"; do
    IFS='|' read -r kind path mode file_sha payload \
      <<< "${lines[$((index + 2))]}" || return 1
    test "$path" = "$expected_path" || return 1
    case "$kind" in
      missing) test "$mode:$file_sha:$payload" = '-:-:-' || return 1 ;;
      file)
        test "$mode" = 644 || return 1
        [[ "$file_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
        test "$payload" = "new-files/$index" || return 1
        controlled_guard_assert_file \
          "$ACTIVATION_UNIT_SNAPSHOT_DIR/$payload" 600 || return 1
        test "$(sha256sum "$ACTIVATION_UNIT_SNAPSHOT_DIR/$payload" | \
          cut -d' ' -f1)" = "$file_sha" || return 1
        ;;
      symlink)
        test "$expected_path" = "$STATIC_RELEASE_LINK" || return 1
        test "$mode" = - || return 1
        test "$payload" = "$CODE_RELEASE_ROOT/$expected_release" || return 1
        test "$(printf '%s' "$payload" | sha256sum | cut -d' ' -f1)" = \
          "$file_sha" || return 1
        ;;
      *) return 1 ;;
    esac
    index=$((index + 1))
  done
  return 0
}

activation_snapshot_assert_new_set() {
  local expected_release="$1"
  local index=0
  local kind
  local mode
  local path
  local recorded_sha
  local payload
  local -a lines=()
  activation_snapshot_validate_new "$expected_release" || return 1
  mapfile -t lines < "$ACTIVATION_UNIT_SNAPSHOT_NEW_MANIFEST" || return 1
  for path in "${ACTIVATION_UNIT_PATHS[@]}"; do
    IFS='|' read -r kind path mode recorded_sha payload \
      <<< "${lines[$((index + 2))]}" || return 1
    case "$kind" in
      missing) test ! -e "$path" && test ! -L "$path" || return 1 ;;
      file)
        controlled_guard_assert_file "$path" "$mode" || return 1
        test "$(sha256sum "$path" | cut -d' ' -f1)" = "$recorded_sha" || \
          return 1
        ;;
      symlink)
        test -L "$path" || return 1
        test "$(readlink "$path")" = "$payload" || return 1
        ;;
      *) return 1 ;;
    esac
    index=$((index + 1))
  done
  return 0
}

activation_snapshot_restore_new_set() {
  local expected_release="$1"
  local index=0
  local kind
  local mode
  local path
  local recorded_sha
  local payload
  local link_tmp
  local -a lines=()
  activation_snapshot_validate_new "$expected_release" || return 1
  mapfile -t lines < "$ACTIVATION_UNIT_SNAPSHOT_NEW_MANIFEST" || return 1
  for path in "${ACTIVATION_UNIT_PATHS[@]}"; do
    IFS='|' read -r kind path mode recorded_sha payload \
      <<< "${lines[$((index + 2))]}" || return 1
    case "$kind" in
      missing) rm -f -- "$path" || return 1 ;;
      file)
        install -d -o root -g root -m 0755 "$(dirname "$path")" || return 1
        install -o root -g root -m "$mode" \
          "$ACTIVATION_UNIT_SNAPSHOT_DIR/$payload" "$path" || return 1
        ;;
      symlink)
        link_tmp="$(dirname "$path")/.probiga-static-new-$$"
        rm -f -- "$link_tmp" || return 1
        ln -s "$payload" "$link_tmp" || return 1
        mv -fT "$link_tmp" "$path" || return 1
        ;;
      *) return 1 ;;
    esac
    index=$((index + 1))
  done
  sync -f /etc/systemd/system || return 1
  sync -f /opt || return 1
  activation_snapshot_assert_new_set "$expected_release" || return 1
  return 0
}

activation_snapshot_create() {
  local build_dir
  local file_sha
  local index=0
  local manifest_tmp
  local new_manifest_tmp
  local mode
  local path
  local target
  local release_identity_tmp
  test ! -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  [[ "${PREVIOUS_RELEASE_REVISION:-}" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "${EXPECTED_RELEASE_TREE_SHA256:-}" =~ ^[0-9a-f]{64}$ ]] || return 1
  [[ "${EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256:-}" =~ ^[0-9a-f]{64}$ ]] || \
    return 1
  build_dir="$(mktemp -d \
    "$DATABASE_WRITER_GUARD_DIR/.activation-unit-transaction.XXXXXX")" || \
    return 1
  if ! chown root:root "$build_dir" || ! chmod 0700 "$build_dir" || \
    ! install -d -o root -g root -m 0700 "$build_dir/files" || \
    ! install -d -o root -g root -m 0700 "$build_dir/new-files"; then
    rm -rf -- "$build_dir"
    return 1
  fi
  manifest_tmp="$build_dir/manifest"
  if ! printf '%s\n' probiga.activation-unit-transaction.v1 \
    "release=$EXPECTED_SHA" > "$manifest_tmp"; then
    rm -rf -- "$build_dir"
    return 1
  fi
  for path in "${ACTIVATION_UNIT_PATHS[@]}"; do
    if [ -L "$path" ]; then
      if [ "$path" != "$STATIC_RELEASE_LINK" ]; then
        rm -rf -- "$build_dir"
        return 1
      fi
      target="$(readlink "$path")" || { rm -rf -- "$build_dir"; return 1; }
      if [ "$target" != /opt/ProBigA ] && \
        [[ ! "$target" =~ ^/opt/ProBigA-releases/[0-9a-f]{40}$ ]]; then
        rm -rf -- "$build_dir"
        return 1
      fi
      file_sha="$(printf '%s' "$target" | sha256sum | cut -d' ' -f1)"
      printf 'symlink|%s|-|%s|%s\n' "$path" "$file_sha" "$target" \
        >> "$manifest_tmp" || { rm -rf -- "$build_dir"; return 1; }
    elif [ -e "$path" ]; then
      if ! test -f "$path" || ! test "$(stat -c '%U:%G' "$path")" = \
        root:root; then
        rm -rf -- "$build_dir"
        return 1
      fi
      mode="$(stat -c '%a' "$path")" || { rm -rf -- "$build_dir"; return 1; }
      case "$mode" in
        400|440|444|600|640|644) ;;
        *) rm -rf -- "$build_dir"; return 1 ;;
      esac
      if ! install -o root -g root -m 0600 "$path" "$build_dir/files/$index"; then
        rm -rf -- "$build_dir"
        return 1
      fi
      file_sha="$(sha256sum "$build_dir/files/$index" | cut -d' ' -f1)"
      printf 'file|%s|%s|%s|files/%s\n' \
        "$path" "$mode" "$file_sha" "$index" >> "$manifest_tmp" || \
        { rm -rf -- "$build_dir"; return 1; }
    else
      printf 'missing|%s|-|-|-\n' "$path" >> "$manifest_tmp" || \
        { rm -rf -- "$build_dir"; return 1; }
    fi
    index=$((index + 1))
  done
  new_manifest_tmp="$build_dir/new-manifest"
  if ! printf '%s\n' probiga.activation-unit-target.v1 \
    "release=$EXPECTED_SHA" > "$new_manifest_tmp"; then
    rm -rf -- "$build_dir"
    return 1
  fi
  index=0
  for path in "${ACTIVATION_UNIT_PATHS[@]}"; do
    activation_snapshot_append_new_record "$build_dir" "$new_manifest_tmp" \
      "$index" "$path" || { rm -rf -- "$build_dir"; return 1; }
    index=$((index + 1))
  done
  if ! chown root:root "$manifest_tmp" || ! chmod 0600 "$manifest_tmp" || \
    ! chown root:root "$new_manifest_tmp" || \
    ! chmod 0600 "$new_manifest_tmp" || \
    ! printf '%s\n' prepared > "$build_dir/phase" || \
    ! chown root:root "$build_dir/phase" || ! chmod 0600 "$build_dir/phase"; then
    rm -rf -- "$build_dir"
    return 1
  fi
  controlled_guard_assert_file "$DATABASE_WRITER_RESTORE_FILE" 600 || {
    rm -rf -- "$build_dir"
    return 1
  }
  install -o root -g root -m 0600 "$DATABASE_WRITER_RESTORE_FILE" \
    "$build_dir/writer-state" || { rm -rf -- "$build_dir"; return 1; }
  test -n "${GOVERNANCE_TASK_OLD_SOURCE:-}" || {
    rm -rf -- "$build_dir"
    return 1
  }
  test -f "$GOVERNANCE_TASK_OLD_SOURCE" || {
    rm -rf -- "$build_dir"
    return 1
  }
  test ! -L "$GOVERNANCE_TASK_OLD_SOURCE" || {
    rm -rf -- "$build_dir"
    return 1
  }
  install -o root -g root -m 0600 "$GOVERNANCE_TASK_OLD_SOURCE" \
    "$build_dir/governance-task-old.json" || {
      rm -rf -- "$build_dir"
      return 1
    }
  test -n "${QMT_ANNOUNCEMENT_TASK_OLD_SOURCE:-}" || {
    rm -rf -- "$build_dir"
    return 1
  }
  test -f "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE" || {
    rm -rf -- "$build_dir"
    return 1
  }
  test ! -L "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE" || {
    rm -rf -- "$build_dir"
    return 1
  }
  install -o root -g root -m 0600 "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE" \
    "$build_dir/qmt-announcement-task-old.json" || {
      rm -rf -- "$build_dir"
      return 1
    }
  release_identity_tmp="$build_dir/release-identity"
  printf '%s\n' \
    probiga.activation-release-identity.v1 \
    "new_release=$EXPECTED_SHA" \
    "old_release=$PREVIOUS_RELEASE_REVISION" \
    "release_tree_sha256=$EXPECTED_RELEASE_TREE_SHA256" \
    "adapter_registry_seal_sha256=$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
    > "$release_identity_tmp" || { rm -rf -- "$build_dir"; return 1; }
  printf '%s\n' "$(sha256sum "$build_dir/writer-state" | cut -d' ' -f1)" \
    > "$build_dir/writer-state.sha256" || { rm -rf -- "$build_dir"; return 1; }
  printf '%s\n' \
    "$(sha256sum "$build_dir/governance-task-old.json" | cut -d' ' -f1)" \
    > "$build_dir/governance-task-old.sha256" || {
      rm -rf -- "$build_dir"
      return 1
    }
  printf '%s\n' \
    "$(sha256sum "$build_dir/qmt-announcement-task-old.json" | cut -d' ' -f1)" \
    > "$build_dir/qmt-announcement-task-old.sha256" || {
      rm -rf -- "$build_dir"
      return 1
    }
  printf '%s\n' "$(sha256sum "$release_identity_tmp" | cut -d' ' -f1)" \
    > "$build_dir/release-identity.sha256" || {
      rm -rf -- "$build_dir"
      return 1
    }
  chown root:root "$build_dir/writer-state.sha256" \
    "$build_dir/governance-task-old.sha256" \
    "$build_dir/qmt-announcement-task-old.json" \
    "$build_dir/qmt-announcement-task-old.sha256" "$release_identity_tmp" \
    "$build_dir/release-identity.sha256" || {
      rm -rf -- "$build_dir"
      return 1
    }
  chmod 0600 "$build_dir/writer-state.sha256" \
    "$build_dir/governance-task-old.sha256" \
    "$build_dir/qmt-announcement-task-old.json" \
    "$build_dir/qmt-announcement-task-old.sha256" "$release_identity_tmp" \
    "$build_dir/release-identity.sha256" || {
      rm -rf -- "$build_dir"
      return 1
    }
  find "$build_dir/files" -type f -exec sync -f {} \; || \
    { rm -rf -- "$build_dir"; return 1; }
  find "$build_dir/new-files" -type f -exec sync -f {} \; || \
    { rm -rf -- "$build_dir"; return 1; }
  sync -f "$manifest_tmp" || { rm -rf -- "$build_dir"; return 1; }
  sync -f "$new_manifest_tmp" || { rm -rf -- "$build_dir"; return 1; }
  sync -f "$build_dir/phase" || { rm -rf -- "$build_dir"; return 1; }
  sync -f "$build_dir/writer-state" || { rm -rf -- "$build_dir"; return 1; }
  sync -f "$build_dir/writer-state.sha256" || {
    rm -rf -- "$build_dir"
    return 1
  }
  sync -f "$build_dir/governance-task-old.json" || {
    rm -rf -- "$build_dir"
    return 1
  }
  sync -f "$build_dir/governance-task-old.sha256" || {
    rm -rf -- "$build_dir"
    return 1
  }
  sync -f "$build_dir/qmt-announcement-task-old.json" || {
    rm -rf -- "$build_dir"
    return 1
  }
  sync -f "$build_dir/qmt-announcement-task-old.sha256" || {
    rm -rf -- "$build_dir"
    return 1
  }
  sync -f "$release_identity_tmp" || { rm -rf -- "$build_dir"; return 1; }
  sync -f "$build_dir/release-identity.sha256" || {
    rm -rf -- "$build_dir"
    return 1
  }
  sync -f "$build_dir" || { rm -rf -- "$build_dir"; return 1; }
  mv -T "$build_dir" "$ACTIVATION_UNIT_SNAPSHOT_DIR" || \
    { rm -rf -- "$build_dir"; return 1; }
  sync -f "$DATABASE_WRITER_GUARD_DIR" || return 1
  activation_snapshot_validate "$EXPECTED_SHA" >/dev/null || return 1
  activation_snapshot_validate_new "$EXPECTED_SHA" >/dev/null || return 1
  return 0
}
activation_snapshot_assert_old_set() {
  local expected_path
  local index=0
  local kind
  local mode
  local path
  local recorded_sha
  local payload
  local -a lines=()
  activation_snapshot_validate "$1" >/dev/null || return 1
  mapfile -t lines < "$ACTIVATION_UNIT_SNAPSHOT_MANIFEST" || return 1
  for expected_path in "${ACTIVATION_UNIT_PATHS[@]}"; do
    IFS='|' read -r kind path mode recorded_sha payload \
      <<< "${lines[$((index + 2))]}" || return 1
    case "$kind" in
      missing) test ! -e "$path" && test ! -L "$path" || return 1 ;;
      file)
        test -f "$path" || return 1
        test ! -L "$path" || return 1
        test "$(stat -c '%U:%G' "$path")" = root:root || return 1
        test "$(stat -c '%a' "$path")" = "$mode" || return 1
        test "$(sha256sum "$path" | cut -d' ' -f1)" = "$recorded_sha" || \
          return 1
        ;;
      symlink)
        test -L "$path" || return 1
        test "$(readlink "$path")" = "$payload" || return 1
        ;;
      *) return 1 ;;
    esac
    index=$((index + 1))
  done
  return 0
}
activation_snapshot_restore_old_set() {
  local expected_release="$1"
  local index=0
  local kind
  local mode
  local path
  local recorded_sha
  local payload
  local link_tmp
  local -a lines=()
  activation_snapshot_validate "$expected_release" >/dev/null || return 1
  activation_snapshot_set_phase "$expected_release" restoring-old || return 1
  mapfile -t lines < "$ACTIVATION_UNIT_SNAPSHOT_MANIFEST" || return 1
  for path in "${ACTIVATION_UNIT_PATHS[@]}"; do
    IFS='|' read -r kind path mode recorded_sha payload \
      <<< "${lines[$((index + 2))]}" || return 1
    case "$kind" in
      missing) rm -f -- "$path" || return 1 ;;
      file)
        install -d -o root -g root -m 0755 "$(dirname "$path")" || return 1
        install -o root -g root -m "$mode" \
          "$ACTIVATION_UNIT_SNAPSHOT_DIR/$payload" "$path" || return 1
        ;;
      symlink)
        link_tmp="$(dirname "$path")/.probiga-static-restore.$$"
        rm -f -- "$link_tmp" || return 1
        ln -s "$payload" "$link_tmp" || return 1
        mv -fT "$link_tmp" "$path" || return 1
        ;;
      *) return 1 ;;
    esac
    index=$((index + 1))
  done
  sync -f /etc/systemd/system || return 1
  sync -f /opt || return 1
  activation_snapshot_assert_old_set "$expected_release" || return 1
  activation_snapshot_set_phase "$expected_release" old-set-restored || return 1
  return 0
}
# The guard-boundary predicates below must name the exact condition they
# rejected.  Cutover stops and disables every writer before it removes the
# database-writer fence, so a silent `return 1` there leaves the host unable to
# start and unable to say why.  Each tag is a fixed reason code plus the unit or
# drop-in path, which is enough to re-run the predicate by hand.
controlled_guard_fail() {
  printf 'database_writer_guard_boundary_failed=%s\n' "$1" >&2
  return 1
}
controlled_guard_assert_file() {
  local expected_mode="$2"
  local path="$1"
  test -f "$path" || return 1
  test ! -L "$path" || return 1
  test "$(stat -c '%U:%G' "$path")" = root:root || return 1
  test "$(stat -c '%a' "$path")" = "$expected_mode" || return 1
  return 0
}
controlled_guard_assert_directory() {
  test -d "$DATABASE_WRITER_GUARD_DIR" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_DIR" || return 1
  test "$(readlink -f "$DATABASE_WRITER_GUARD_DIR")" = \
    "$DATABASE_WRITER_GUARD_DIR" || return 1
  test "$(stat -c '%U:%G' "$DATABASE_WRITER_GUARD_DIR")" = root:root || \
    return 1
  test "$(stat -c '%a' "$DATABASE_WRITER_GUARD_DIR")" = 700 || return 1
  return 0
}
controlled_guard_assert_storage() {
  controlled_guard_assert_directory || return 1
  controlled_guard_assert_file "$DATABASE_WRITER_GUARD_FILE" 600 || return 1
  return 0
}
controlled_guard_assert_state_record() {
  local active_state
  local extra
  local load_state
  local record="$2"
  local unit_file_state
  local unit_kind="$1"
  IFS=, read -r load_state active_state unit_file_state extra <<< "$record" || \
    controlled_guard_fail "guard_state_record_unparsable:$unit_kind" || \
    return 1
  test -z "$extra" || controlled_guard_fail \
    "guard_state_record_extra_field:$unit_kind:$record" || return 1
  test "$record" = "$load_state,$active_state,$unit_file_state" || \
    controlled_guard_fail "guard_state_record_malformed:$unit_kind:$record" || \
    return 1
  case "$unit_kind:$load_state:$active_state:$unit_file_state" in
    main:loaded:active:enabled|main:loaded:active:disabled|\
    main:loaded:inactive:enabled|main:loaded:inactive:disabled|\
    scheduler:loaded:active:enabled|scheduler:loaded:active:disabled|\
    scheduler:loaded:inactive:enabled|scheduler:loaded:inactive:disabled|\
    scheduler:not-found:not-found:not-found|\
    ai-service:loaded:active:enabled|ai-service:loaded:active:disabled|\
    ai-service:loaded:active:static|ai-service:loaded:inactive:enabled|\
    ai-service:loaded:inactive:disabled|ai-service:loaded:inactive:static|\
    ai-service:not-found:not-found:not-found|\
    ai-timer:loaded:active:enabled|ai-timer:loaded:active:disabled|\
    ai-timer:loaded:inactive:enabled|ai-timer:loaded:inactive:disabled|\
    ai-timer:not-found:not-found:not-found) ;;
    *)
      controlled_guard_fail "guard_state_record_rejected:$unit_kind:$record"
      return 1
      ;;
  esac
  return 0
}
controlled_guard_assert_marker() {
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local guarded_sha="$1"
  local main_record="$2"
  local scheduler_record="$3"
  local -a guard_lines=()
  controlled_guard_assert_state_record main "$main_record" || return 1
  controlled_guard_assert_state_record scheduler "$scheduler_record" || return 1
  controlled_guard_assert_state_record ai-service "$ai_service_record" || return 1
  controlled_guard_assert_state_record ai-timer "$ai_timer_record" || return 1
  test "${ai_service_record%%,*}" = "${ai_timer_record%%,*}" || \
    controlled_guard_fail "guard_marker_ai_load_mismatch:$ai_service_record" || \
    return 1
  controlled_guard_assert_storage || \
    controlled_guard_fail "guard_marker_storage" || return 1
  mapfile -t guard_lines < "$DATABASE_WRITER_GUARD_FILE" || \
    controlled_guard_fail "guard_marker_unreadable" || return 1
  test "${#guard_lines[@]}" -eq 6 || controlled_guard_fail \
    "guard_marker_line_count:${#guard_lines[@]}" || return 1
  test "${guard_lines[0]}" = probiga.database-writer-guard.v2 || \
    controlled_guard_fail "guard_marker_schema:${guard_lines[0]}" || return 1
  test "${guard_lines[1]}" = "release=$guarded_sha" || \
    controlled_guard_fail \
    "guard_marker_release:${guard_lines[1]}:expected=$guarded_sha" || return 1
  test "${guard_lines[2]}" = "main_unit=$main_record" || \
    controlled_guard_fail \
    "guard_marker_main_unit:${guard_lines[2]}:expected=$main_record" || return 1
  test "${guard_lines[3]}" = "scheduler_unit=$scheduler_record" || \
    controlled_guard_fail \
    "guard_marker_scheduler_unit:${guard_lines[3]}:expected=$scheduler_record" \
    || return 1
  test "${guard_lines[4]}" = "ai_service_unit=$ai_service_record" || \
    controlled_guard_fail \
    "guard_marker_ai_service_unit:${guard_lines[4]}:expected=$ai_service_record" \
    || return 1
  test "${guard_lines[5]}" = "ai_timer_unit=$ai_timer_record" || \
    controlled_guard_fail \
    "guard_marker_ai_timer_unit:${guard_lines[5]}:expected=$ai_timer_record" \
    || return 1
  return 0
}
controlled_guard_assert_restore_file() {
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local guarded_sha="$1"
  local main_record="$2"
  local scheduler_record="$3"
  local -a restore_lines=()
  controlled_guard_assert_state_record main "$main_record" || return 1
  controlled_guard_assert_state_record scheduler "$scheduler_record" || return 1
  controlled_guard_assert_state_record ai-service "$ai_service_record" || return 1
  controlled_guard_assert_state_record ai-timer "$ai_timer_record" || return 1
  test "${ai_service_record%%,*}" = "${ai_timer_record%%,*}" || return 1
  controlled_guard_assert_directory || return 1
  controlled_guard_assert_file "$DATABASE_WRITER_RESTORE_FILE" 600 || return 1
  mapfile -t restore_lines < "$DATABASE_WRITER_RESTORE_FILE" || return 1
  test "${#restore_lines[@]}" -eq 6 || return 1
  test "${restore_lines[0]}" = probiga.database-writer-restore.v1 || return 1
  test "${restore_lines[1]}" = "release=$guarded_sha" || return 1
  test "${restore_lines[2]}" = "main_unit=$main_record" || return 1
  test "${restore_lines[3]}" = "scheduler_unit=$scheduler_record" || return 1
  test "${restore_lines[4]}" = "ai_service_unit=$ai_service_record" || return 1
  test "${restore_lines[5]}" = "ai_timer_unit=$ai_timer_record" || return 1
  return 0
}
controlled_guard_write_restore_file() {
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local guarded_sha="$1"
  local main_record="$2"
  local restore_tmp
  local scheduler_record="$3"
  if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
    return 0
  fi
  restore_tmp="$(mktemp \
    "$DATABASE_WRITER_GUARD_DIR/.database-writer-restore.XXXXXX")" || return 1
  if ! printf '%s\n' \
    probiga.database-writer-restore.v1 \
    "release=$guarded_sha" \
    "main_unit=$main_record" \
    "scheduler_unit=$scheduler_record" \
    "ai_service_unit=$ai_service_record" \
    "ai_timer_unit=$ai_timer_record" \
    > "$restore_tmp" || \
    ! chown root:root "$restore_tmp" || \
    ! chmod 0600 "$restore_tmp" || \
    ! mv -fT "$restore_tmp" "$DATABASE_WRITER_RESTORE_FILE"; then
    rm -f -- "$restore_tmp"
    return 1
  fi
  sync -f "$DATABASE_WRITER_RESTORE_FILE" || return 1
  sync -f "$DATABASE_WRITER_GUARD_DIR" || return 1
  controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  return 0
}
controlled_guard_assert_dropin() {
  local parent
  local path="$1"
  parent="$(dirname "$path")" || return 1
  test -d "$parent" || \
    controlled_guard_fail "dropin_parent_missing:$path" || return 1
  test ! -L "$parent" || \
    controlled_guard_fail "dropin_parent_symlink:$path" || return 1
  test "$(readlink -f "$parent")" = "$parent" || \
    controlled_guard_fail "dropin_parent_unresolved:$path" || return 1
  test "$(stat -c '%U:%G' "$parent")" = root:root || \
    controlled_guard_fail "dropin_parent_owner:$path" || return 1
  test "$(stat -c '%a' "$parent")" = 755 || \
    controlled_guard_fail "dropin_parent_mode:$path" || return 1
  controlled_guard_assert_file "$path" 644 || \
    controlled_guard_fail "dropin_file_identity:$path" || return 1
  test "$(wc -l < "$path")" -eq 2 || \
    controlled_guard_fail "dropin_line_count:$path" || return 1
  grep -Fx '[Unit]' "$path" >/dev/null || \
    controlled_guard_fail "dropin_section:$path" || return 1
  grep -Fx "ConditionPathExists=!$DATABASE_WRITER_GUARD_FILE" \
    "$path" >/dev/null || \
    controlled_guard_fail "dropin_condition:$path" || return 1
  return 0
}
controlled_guard_assert_unit_dropin_loaded() {
  local dropin="$2"
  local dropin_paths
  local unit="$1"
  test "$(systemctl show -p LoadState --value "$unit")" = loaded || \
    controlled_guard_fail "unit_load:$unit" || return 1
  dropin_paths="$(systemctl show -p DropInPaths --value "$unit")" || \
    controlled_guard_fail "unit_dropin_inventory:$unit" || return 1
  case " $dropin_paths " in
    *" $dropin "*) ;;
    *)
      controlled_guard_fail "unit_dropin_missing:$unit:$dropin"
      return 1
      ;;
  esac
  return 0
}
controlled_guard_assert_unit_fenced() {
  local allowed_unit_file_states="$2"
  local active_state
  local exec_main_pid
  local main_pid
  local unit="$1"
  local unit_file_state
  test "$(systemctl show -p LoadState --value "$unit")" = loaded || \
    controlled_guard_fail "unit_load:$unit" || return 1
  active_state="$(systemctl show -p ActiveState --value "$unit")" || \
    controlled_guard_fail "unit_active_state:$unit" || return 1
  unit_file_state="$(systemctl show -p UnitFileState --value "$unit")" || \
    controlled_guard_fail "unit_file_state:$unit" || return 1
  test "$active_state" = inactive || \
    controlled_guard_fail "unit_active:$unit:$active_state" || return 1
  main_pid="$(systemctl show -p MainPID --value "$unit")" || \
    controlled_guard_fail "unit_main_pid:$unit" || return 1
  exec_main_pid="$(systemctl show -p ExecMainPID --value "$unit")" || \
    controlled_guard_fail "unit_exec_main_pid:$unit" || return 1
  test "${main_pid:-0}" = 0 || \
    controlled_guard_fail "unit_main_pid_alive:$unit:$main_pid" || return 1
  test "${exec_main_pid:-0}" = 0 || controlled_guard_fail \
    "unit_exec_main_pid_alive:$unit:$exec_main_pid" || return 1
  case ":$allowed_unit_file_states:" in
    *":$unit_file_state:"*) ;;
    *)
      controlled_guard_fail \
        "unit_file_state_not_fenced:$unit:$unit_file_state"
      return 1
      ;;
  esac
  return 0
}
controlled_guard_normalize_unit_fenced() {
  local active_state
  local allowed_unit_file_states="$2"
  local exec_main_pid
  local main_pid
  local unit="$1"
  local unit_file_state
  test "$(systemctl show -p LoadState --value "$unit")" = loaded || \
    controlled_guard_fail "unit_load:$unit" || return 1
  unit_file_state="$(systemctl show -p UnitFileState --value "$unit")" || \
    controlled_guard_fail "unit_file_state:$unit" || return 1
  case ":$allowed_unit_file_states:" in
    *":$unit_file_state:"*) ;;
    *)
      controlled_guard_fail \
        "unit_file_state_not_fenced:$unit:$unit_file_state"
      return 1
      ;;
  esac
  active_state="$(systemctl show -p ActiveState --value "$unit")" || \
    controlled_guard_fail "unit_active_state:$unit" || return 1
  case "$active_state" in
    inactive) ;;
    failed)
      main_pid="$(systemctl show -p MainPID --value "$unit")" || \
        controlled_guard_fail "unit_main_pid:$unit" || return 1
      exec_main_pid="$(systemctl show -p ExecMainPID --value "$unit")" || \
        controlled_guard_fail "unit_exec_main_pid:$unit" || return 1
      test "${main_pid:-0}" = 0 || \
        controlled_guard_fail "unit_main_pid_alive:$unit:$main_pid" || return 1
      test "${exec_main_pid:-0}" = 0 || controlled_guard_fail \
        "unit_exec_main_pid_alive:$unit:$exec_main_pid" || return 1
      systemctl stop "$unit" || \
        controlled_guard_fail "unit_stop_failed:$unit" || return 1
      systemctl reset-failed "$unit" || \
        controlled_guard_fail "unit_reset_failed_failed:$unit" || return 1
      ;;
    *)
      controlled_guard_fail "unit_active:$unit:$active_state"
      return 1
      ;;
  esac
  controlled_guard_assert_unit_fenced "$unit" "$allowed_unit_file_states" || \
    return 1
  return 0
}
controlled_guard_assert_unit_inventory_fenced() {
  local allowed_unit_file_states="$2"
  local expected_load="$3"
  local unit="$1"
  case "$expected_load" in
    loaded)
      controlled_guard_normalize_unit_fenced "$unit" \
        "$allowed_unit_file_states" || return 1
      ;;
    not-found)
      test "$(systemctl show -p LoadState --value "$unit")" = not-found || \
        controlled_guard_fail "unit_expected_absent:$unit" || return 1
      ;;
    *)
      controlled_guard_fail "unit_inventory_record:$unit:$expected_load"
      return 1
      ;;
  esac
  return 0
}
controlled_guard_assert_all_writers_fenced() {
  local ai_service_load="$2"
  local ai_timer_load="$3"
  local scheduler_load="$1"
  local trigger_unit
  controlled_guard_normalize_unit_fenced probiga disabled || return 1
  controlled_guard_assert_unit_inventory_fenced \
    probiga-scheduler disabled "$scheduler_load" || return 1
  controlled_guard_assert_unit_inventory_fenced \
    probiga-ai-recommendation-worker.service disabled:static \
    "$ai_service_load" || return 1
  controlled_guard_assert_unit_inventory_fenced \
    probiga-ai-recommendation-worker.timer disabled "$ai_timer_load" || return 1
  for trigger_unit in \
    probiga-scheduler.timer \
    probiga-scheduler.path \
    probiga-scheduler.socket; do
    case "$(systemctl show -p LoadState --value "$trigger_unit")" in
      not-found) ;;
      loaded) controlled_guard_normalize_unit_fenced \
        "$trigger_unit" disabled || return 1 ;;
      *)
        controlled_guard_fail "trigger_unit_load:$trigger_unit"
        return 1
        ;;
    esac
  done
  return 0
}
controlled_guard_assert_dropin_contract() {
  local ai_service_load="$2"
  local ai_timer_load="$3"
  local dropin
  local scheduler_load="$1"
  for dropin in "${DATABASE_WRITER_GUARD_DROPINS[@]}"; do
    controlled_guard_assert_dropin "$dropin" || return 1
  done
  controlled_guard_assert_unit_dropin_loaded \
    probiga "$MAIN_DATABASE_WRITER_GUARD_DROPIN" || return 1
  if [ "$scheduler_load" = loaded ]; then
    controlled_guard_assert_unit_dropin_loaded \
      probiga-scheduler "$SCHEDULER_DATABASE_WRITER_GUARD_DROPIN" || return 1
  fi
  if [ "$ai_service_load" = loaded ]; then
    controlled_guard_assert_unit_dropin_loaded \
      probiga-ai-recommendation-worker.service \
      "$AI_SERVICE_DATABASE_WRITER_GUARD_DROPIN" || return 1
  fi
  if [ "$ai_timer_load" = loaded ]; then
    controlled_guard_assert_unit_dropin_loaded \
      probiga-ai-recommendation-worker.timer \
      "$AI_TIMER_DATABASE_WRITER_GUARD_DROPIN" || return 1
  fi
  return 0
}
controlled_guard_assert_dropin_boundary() {
  local ai_service_load="$2"
  local ai_timer_load="$3"
  local scheduler_load="$1"
  controlled_guard_assert_dropin_contract "$scheduler_load" \
    "$ai_service_load" "$ai_timer_load" || return 1
  controlled_guard_assert_all_writers_fenced \
    "$scheduler_load" "$ai_service_load" "$ai_timer_load" || return 1
  return 0
}
controlled_guard_assert_boundary() {
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local guarded_sha="$1"
  local main_record="$2"
  local scheduler_record="$3"
  controlled_guard_assert_marker "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  local scheduler_load="${scheduler_record%%,*}"
  local ai_service_load="${ai_service_record%%,*}"
  local ai_timer_load="${ai_timer_record%%,*}"
  controlled_guard_assert_dropin_boundary "$scheduler_load" \
    "$ai_service_load" "$ai_timer_load" || return 1
  return 0
}
controlled_guard_install_dropins() {
  local dropin
  local parent
  local prepared_dropin
  prepared_dropin="$(mktemp)" || return 1
  if ! printf '%s\n' \
    '[Unit]' \
    "ConditionPathExists=!$DATABASE_WRITER_GUARD_FILE" \
    > "$prepared_dropin"; then
    rm -f -- "$prepared_dropin"
    return 1
  fi
  for dropin in "${DATABASE_WRITER_GUARD_DROPINS[@]}"; do
    parent="$(dirname "$dropin")"
    if [ -e "$parent" ] || [ -L "$parent" ]; then
      if ! test -d "$parent" || ! test ! -L "$parent" || \
        ! test "$(readlink -f "$parent")" = "$parent" || \
        ! test "$(stat -c '%U:%G' "$parent")" = root:root || \
        ! test "$(stat -c '%a' "$parent")" = 755; then
        rm -f -- "$prepared_dropin"
        return 1
      fi
    elif ! install -d -o root -g root -m 0755 "$parent"; then
      rm -f -- "$prepared_dropin"
      return 1
    fi
    if [ -e "$dropin" ] || [ -L "$dropin" ]; then
      if ! controlled_guard_assert_dropin "$dropin"; then
        rm -f -- "$prepared_dropin"
        return 1
      fi
    elif ! install -o root -g root -m 0644 "$prepared_dropin" "$dropin" || \
      ! controlled_guard_assert_dropin "$dropin"; then
      rm -f -- "$prepared_dropin"
      return 1
    fi
  done
  rm -f -- "$prepared_dropin" || return 1
  return 0
}
controlled_guard_assert_activation_deadline() {
  local deadline_epoch="$1"
  local now_epoch
  [[ "$deadline_epoch" =~ ^[1-9][0-9]{9,11}$ ]] || return 1
  now_epoch="$(/usr/bin/date +%s)" || return 1
  [[ "$now_epoch" =~ ^[1-9][0-9]{9,11}$ ]] || return 1
  test "$now_epoch" -lt "$deadline_epoch" || return 1
  return 0
}
controlled_guard_cutover_exec_line() {
  local deadline_epoch="$1"
  [[ "$deadline_epoch" =~ ^[1-9][0-9]{9,11}$ ]] || return 1
  printf "%s%s%s\n" \
    "ExecStartPre=/usr/bin/python3.14 -I -c 'import sys,time;" \
    "sys.exit(0 if int(time.time()) < $deadline_epoch" \
    " else 1)'"
}
controlled_guard_assert_recovery_cutover_dropin() {
  local deadline_epoch="${2:-}"
  local embedded_deadline
  local path="$1"
  local prefix
  local suffix
  local -a lines=()
  case "$path" in
    "$MAIN_RECOVERY_CUTOVER_DROPIN"|\
    "$SCHEDULER_RECOVERY_CUTOVER_DROPIN"|\
    "$AI_SERVICE_RECOVERY_CUTOVER_DROPIN") ;;
    *) return 1 ;;
  esac
  controlled_guard_assert_file "$path" 644 || return 1
  mapfile -t lines < "$path" || return 1
  test "${#lines[@]}" -eq 2 || return 1
  test "${lines[0]}" = '[Service]' || return 1
  prefix="ExecStartPre=/usr/bin/python3.14 -I -c 'import sys,time;sys.exit(0 if int(time.time()) < "
  suffix=" else 1)'"
  case "${lines[1]}" in
    "$prefix"*"$suffix") ;;
    *) return 1 ;;
  esac
  embedded_deadline="${lines[1]#"$prefix"}"
  embedded_deadline="${embedded_deadline%"$suffix"}"
  [[ "$embedded_deadline" =~ ^[1-9][0-9]{9,11}$ ]] || return 1
  if [ -n "$deadline_epoch" ]; then
    test "$embedded_deadline" = "$deadline_epoch" || return 1
  fi
  return 0
}
controlled_guard_install_recovery_cutover_dropin() {
  local deadline_epoch="$2"
  local parent
  local path="$1"
  local prepared_dropin
  controlled_guard_assert_activation_deadline "$deadline_epoch" || return 1
  case "$path" in
    "$MAIN_RECOVERY_CUTOVER_DROPIN"|\
    "$SCHEDULER_RECOVERY_CUTOVER_DROPIN"|\
    "$AI_SERVICE_RECOVERY_CUTOVER_DROPIN") ;;
    *) return 1 ;;
  esac
  parent="$(dirname "$path")" || return 1
  test -d "$parent" || return 1
  test ! -L "$parent" || return 1
  test "$(readlink -f "$parent")" = "$parent" || return 1
  test "$(stat -c '%U:%G' "$parent")" = root:root || return 1
  test "$(stat -c '%a' "$parent")" = 755 || return 1
  if [ -e "$path" ] || [ -L "$path" ]; then
    controlled_guard_assert_recovery_cutover_dropin "$path" || return 1
  fi
  prepared_dropin="$(mktemp "$parent/.recovery-cutover.XXXXXX")" || return 1
  if ! printf '%s\n' '[Service]' > "$prepared_dropin" || \
    ! controlled_guard_cutover_exec_line "$deadline_epoch" \
      >> "$prepared_dropin" || \
    ! chown root:root "$prepared_dropin" || \
    ! chmod 0644 "$prepared_dropin" || \
    ! sync -f "$prepared_dropin" || \
    ! mv -fT "$prepared_dropin" "$path" || \
    ! sync -f "$parent"; then
    rm -f -- "$prepared_dropin"
    return 1
  fi
  controlled_guard_assert_recovery_cutover_dropin \
    "$path" "$deadline_epoch" || return 1
  return 0
}
controlled_guard_assert_recovery_cutover_loaded() {
  local deadline_epoch="$3"
  local path="$2"
  local unit="$1"
  local -a loaded_dropins=()
  controlled_guard_assert_recovery_cutover_dropin \
    "$path" "$deadline_epoch" || return 1
  read -r -a loaded_dropins <<< \
    "$(systemctl show -p DropInPaths --value "$unit")" || return 1
  test "${#loaded_dropins[@]}" -gt 0 || return 1
  test "${loaded_dropins[-1]}" = "$path" || return 1
  return 0
}
controlled_guard_assert_recovery_cutover_unloaded() {
  local loaded_dropin
  local path="$2"
  local unit="$1"
  local -a loaded_dropins=()
  read -r -a loaded_dropins <<< \
    "$(systemctl show -p DropInPaths --value "$unit")" || return 1
  for loaded_dropin in "${loaded_dropins[@]}"; do
    test "$loaded_dropin" != "$path" || return 1
  done
  return 0
}
controlled_guard_install_recovery_cutover_dropins() {
  local ai_service_load="${3%%,*}"
  local deadline_epoch="$1"
  local scheduler_load="${2%%,*}"
  controlled_guard_install_recovery_cutover_dropin \
    "$MAIN_RECOVERY_CUTOVER_DROPIN" "$deadline_epoch" || return 1
  if [ "$scheduler_load" = loaded ]; then
    controlled_guard_install_recovery_cutover_dropin \
      "$SCHEDULER_RECOVERY_CUTOVER_DROPIN" "$deadline_epoch" || return 1
  else
    test "$scheduler_load" = not-found || return 1
    test ! -e "$SCHEDULER_RECOVERY_CUTOVER_DROPIN" || return 1
    test ! -L "$SCHEDULER_RECOVERY_CUTOVER_DROPIN" || return 1
  fi
  if [ "$ai_service_load" = loaded ]; then
    controlled_guard_install_recovery_cutover_dropin \
      "$AI_SERVICE_RECOVERY_CUTOVER_DROPIN" "$deadline_epoch" || return 1
  else
    test "$ai_service_load" = not-found || return 1
    test ! -e "$AI_SERVICE_RECOVERY_CUTOVER_DROPIN" || return 1
    test ! -L "$AI_SERVICE_RECOVERY_CUTOVER_DROPIN" || return 1
  fi
  systemctl daemon-reload || return 1
  controlled_guard_assert_recovery_cutover_loaded probiga \
    "$MAIN_RECOVERY_CUTOVER_DROPIN" "$deadline_epoch" || return 1
  if [ "$scheduler_load" = loaded ]; then
    controlled_guard_assert_recovery_cutover_loaded probiga-scheduler \
      "$SCHEDULER_RECOVERY_CUTOVER_DROPIN" "$deadline_epoch" || return 1
  fi
  if [ "$ai_service_load" = loaded ]; then
    controlled_guard_assert_recovery_cutover_loaded \
      probiga-ai-recommendation-worker.service \
      "$AI_SERVICE_RECOVERY_CUTOVER_DROPIN" "$deadline_epoch" || return 1
  fi
  return 0
}
controlled_guard_remove_recovery_cutover_dropin() {
  local deadline_epoch="$2"
  local parent
  local path="$1"
  controlled_guard_assert_recovery_cutover_dropin \
    "$path" "$deadline_epoch" || return 1
  parent="$(dirname "$path")" || return 1
  rm -f -- "$path" || return 1
  sync -f "$parent" || return 1
  test ! -e "$path" || return 1
  test ! -L "$path" || return 1
  return 0
}
controlled_guard_remove_recovery_cutover_dropins() {
  local ai_service_load="${3%%,*}"
  local deadline_epoch="$1"
  local scheduler_load="${2%%,*}"
  controlled_guard_remove_recovery_cutover_dropin \
    "$MAIN_RECOVERY_CUTOVER_DROPIN" "$deadline_epoch" || return 1
  if [ "$scheduler_load" = loaded ]; then
    controlled_guard_remove_recovery_cutover_dropin \
      "$SCHEDULER_RECOVERY_CUTOVER_DROPIN" "$deadline_epoch" || return 1
  fi
  if [ "$ai_service_load" = loaded ]; then
    controlled_guard_remove_recovery_cutover_dropin \
      "$AI_SERVICE_RECOVERY_CUTOVER_DROPIN" "$deadline_epoch" || return 1
  fi
  systemctl daemon-reload || return 1
  for path in "$MAIN_RECOVERY_CUTOVER_DROPIN" \
    "$SCHEDULER_RECOVERY_CUTOVER_DROPIN" \
    "$AI_SERVICE_RECOVERY_CUTOVER_DROPIN"; do
    test ! -e "$path" || return 1
    test ! -L "$path" || return 1
  done
  controlled_guard_assert_recovery_cutover_unloaded probiga \
    "$MAIN_RECOVERY_CUTOVER_DROPIN" || return 1
  if [ "$scheduler_load" = loaded ]; then
    controlled_guard_assert_recovery_cutover_unloaded probiga-scheduler \
      "$SCHEDULER_RECOVERY_CUTOVER_DROPIN" || return 1
  fi
  if [ "$ai_service_load" = loaded ]; then
    controlled_guard_assert_recovery_cutover_unloaded \
      probiga-ai-recommendation-worker.service \
      "$AI_SERVICE_RECOVERY_CUTOVER_DROPIN" || return 1
  fi
  return 0
}
controlled_guard_recreate_file() {
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local guarded_sha="$1"
  local guard_tmp
  local main_record="$2"
  local scheduler_record="$3"
  if [ -e "$DATABASE_WRITER_GUARD_FILE" ] || \
    [ -L "$DATABASE_WRITER_GUARD_FILE" ]; then
    controlled_guard_assert_marker "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
    return 0
  fi
  guard_tmp="$(mktemp \
    "$DATABASE_WRITER_GUARD_DIR/.database-migration-unverified.XXXXXX")" || \
    return 1
  if ! printf '%s\n' \
    probiga.database-writer-guard.v2 \
    "release=$guarded_sha" \
    "main_unit=$main_record" \
    "scheduler_unit=$scheduler_record" \
    "ai_service_unit=$ai_service_record" \
    "ai_timer_unit=$ai_timer_record" \
    > "$guard_tmp" || \
    ! chown root:root "$guard_tmp" || \
    ! chmod 0600 "$guard_tmp" || \
    ! mv -fT "$guard_tmp" "$DATABASE_WRITER_GUARD_FILE"; then
    rm -f -- "$guard_tmp"
    return 1
  fi
  sync -f "$DATABASE_WRITER_GUARD_FILE" || return 1
  sync -f "$DATABASE_WRITER_GUARD_DIR" || return 1
  controlled_guard_assert_marker "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  return 0
}
controlled_guard_restore_after_cleanup_failure() {
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local failed=0
  local guarded_sha="$1"
  local main_record="$2"
  local scheduler_record="$3"
  controlled_guard_recreate_file "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || failed=1
  controlled_guard_install_dropins || failed=1
  systemctl daemon-reload || failed=1
  controlled_guard_force_all_writers_fenced "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || failed=1
  controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || failed=1
  test "$failed" -eq 0 || return 1
  return 0
}
controlled_guard_cleanup() {
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local activation_deadline_epoch="${6:-}"
  local guarded_sha="$1"
  local main_record="$2"
  local scheduler_record="$3"
  local scheduler_load="${scheduler_record%%,*}"
  local ai_service_load="${ai_service_record%%,*}"
  local ai_timer_load="${ai_timer_record%%,*}"
  controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  if [ -n "$activation_deadline_epoch" ]; then
    controlled_guard_assert_activation_deadline \
      "$activation_deadline_epoch" || return 1
  fi
  if ! rm -f -- "$DATABASE_WRITER_GUARD_FILE" || \
    ! sync -f "$DATABASE_WRITER_GUARD_DIR"; then
    controlled_guard_restore_after_cleanup_failure \
      "$guarded_sha" "$main_record" "$scheduler_record" \
      "$ai_service_record" "$ai_timer_record" || true
    return 1
  fi
  if [ -e "$DATABASE_WRITER_GUARD_FILE" ] || \
    [ -L "$DATABASE_WRITER_GUARD_FILE" ] || \
    ! controlled_guard_assert_dropin_boundary "$scheduler_load" \
      "$ai_service_load" "$ai_timer_load"; then
    controlled_guard_restore_after_cleanup_failure \
      "$guarded_sha" "$main_record" "$scheduler_record" \
      "$ai_service_record" "$ai_timer_record" || true
    return 1
  fi
  return 0
}
controlled_guard_apply_unit_state() {
  local active_state
  local activation_deadline_epoch="${3:-}"
  local exec_main_pid
  local expected_active
  local expected_load
  local expected_unit_file
  local main_pid
  local record="$2"
  local unit="$1"
  IFS=, read -r expected_load expected_active expected_unit_file <<< "$record" || \
    return 1
  if [ "$expected_load" = not-found ]; then
    test "$(systemctl show -p LoadState --value "$unit")" = not-found || \
      return 1
    return 0
  fi
  test "$expected_load" = loaded || return 1
  test "$(systemctl show -p LoadState --value "$unit")" = loaded || return 1
  case "$expected_unit_file" in
    enabled) systemctl enable "$unit" || return 1 ;;
    disabled) systemctl disable "$unit" || return 1 ;;
    static)
      test "$(systemctl show -p UnitFileState --value "$unit")" = static || \
        return 1
      ;;
    *) return 1 ;;
  esac
  case "$expected_active" in
    active)
      if [ -n "$activation_deadline_epoch" ]; then
        controlled_guard_assert_activation_deadline \
          "$activation_deadline_epoch" || return 1
        [[ "$CONTROLLED_RECOVERY_UNIT_START_TIMEOUT" =~ \
          ^[1-9][0-9]*[smh]$ ]] || return 1
        test -x /usr/bin/timeout || return 1
        /usr/bin/timeout --signal=TERM --kill-after=10s \
          "$CONTROLLED_RECOVERY_UNIT_START_TIMEOUT" \
          systemctl start "$unit" || return 1
      else
        systemctl start "$unit" || return 1
      fi
      ;;
    inactive) systemctl stop "$unit" || return 1 ;;
    *) return 1 ;;
  esac
  test "$(systemctl show -p LoadState --value "$unit")" = loaded || return 1
  test "$(systemctl show -p UnitFileState --value "$unit")" = \
    "$expected_unit_file" || return 1
  active_state="$(systemctl show -p ActiveState --value "$unit")" || return 1
  test "$active_state" = "$expected_active" || return 1
  if [ "$expected_active" = inactive ]; then
    main_pid="$(systemctl show -p MainPID --value "$unit")" || return 1
    exec_main_pid="$(systemctl show -p ExecMainPID --value "$unit")" || return 1
    test "${main_pid:-0}" = 0 || return 1
    test "${exec_main_pid:-0}" = 0 || return 1
  fi
  return 0
}
controlled_guard_restore_previous_writer_states() {
  local ai_service_record="$3"
  local ai_timer_record="$4"
  local main_active
  local main_load
  local main_record="$1"
  local main_unit_file
  local scheduler_record="$2"
  controlled_guard_apply_unit_state probiga "$main_record" || return 1
  controlled_guard_apply_unit_state probiga-scheduler "$scheduler_record" || \
    return 1
  controlled_guard_apply_unit_state \
    probiga-ai-recommendation-worker.service "$ai_service_record" || return 1
  controlled_guard_apply_unit_state \
    probiga-ai-recommendation-worker.timer "$ai_timer_record" || return 1
  IFS=, read -r main_load main_active main_unit_file <<< "$main_record" || \
    return 1
  if [ "$main_active" = active ]; then
    curl --fail --silent --show-error --retry 15 --retry-all-errors \
      --retry-delay 2 --retry-connrefused \
      http://127.0.0.1/api/health >/dev/null || return 1
    curl --fail --silent --show-error --retry 15 --retry-all-errors \
      --retry-delay 2 --retry-connrefused \
      http://127.0.0.1/api/health/runtime >/dev/null || return 1
  fi
  return 0
}
controlled_guard_run_service_gate_with_deadline() {
  local service_user="$1"
  local gate_timeout="$2"
  local gate_kill_after="$3"
  shift 3
  test -n "$service_user" || return 1
  test "$service_user" != root || return 1
  [[ "$gate_timeout" =~ ^[1-9][0-9]*[smh]$ ]] || \
    return 1
  [[ "$gate_kill_after" =~ ^[1-9][0-9]*[smh]$ ]] || \
    return 1
  test "$#" -gt 0 || return 1
  test -x /usr/bin/sudo || return 1
  test -x /usr/bin/timeout || return 1
  # GNU timeout's default process-group mode is intentional: after TERM and the
  # grace period, KILL must cover every Python/DB descendant.  Run timeout after
  # sudo has dropped privileges so sudo/use_pty cannot put Python outside the
  # process group which timeout owns.
  /usr/bin/sudo -u "$service_user" /usr/bin/timeout --signal=TERM \
    "--kill-after=$gate_kill_after" \
    "$gate_timeout" "$@" || return 1
  return 0
}
controlled_guard_capture_service_gate_with_deadline() {
  local service_user="$1"
  local output_file="$2"
  local working_directory="$3"
  local gate_status=0
  shift 3
  test -n "$service_user" || return 1
  test "$service_user" != root || return 1
  [[ "$CONTROLLED_DATABASE_GATE_TIMEOUT" =~ ^[1-9][0-9]*[smh]$ ]] || \
    return 1
  [[ "$CONTROLLED_DATABASE_GATE_KILL_AFTER" =~ ^[1-9][0-9]*[smh]$ ]] || \
    return 1
  test "$#" -gt 0 || return 1
  test -x /usr/bin/sudo || return 1
  test -x /usr/bin/timeout || return 1
  controlled_guard_assert_file "$output_file" 600 || return 1
  test -d "$working_directory" || return 1
  test ! -L "$working_directory" || return 1
  (
    # Apply the limit before the captured descriptor reaches any child so a
    # broken sealed producer cannot fill the filesystem before post-validation.
    # Git for Windows exposes ulimit -f but cannot change it; the production
    # broker always runs this path under Linux Bash.
    case "$OSTYPE" in
      linux*) ulimit -f 1024 || exit 1 ;;
    esac
    cd "$working_directory" || exit 1
    /usr/bin/sudo -u "$service_user" /usr/bin/timeout --signal=TERM \
      "--kill-after=$CONTROLLED_DATABASE_GATE_KILL_AFTER" \
      "$CONTROLLED_DATABASE_GATE_TIMEOUT" "$@"
  ) > "$output_file" || gate_status=$?
  controlled_guard_assert_file "$output_file" 600 || return 1
  test "$(stat -c '%s' "$output_file")" -le 1048576 || return 1
  return "$gate_status"
}
controlled_guard_parse_governance_health_result() {
  local result_file="$1"
  local expected_sha="$2"
  local expected_disposition="$3"
  local expected_trade_date="${4:-}"
  local expected_scheduler_pid="${5:-}"
  local expected_windows_sha
  controlled_guard_assert_file "$result_file" 600 || return 1
  [[ "$expected_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  expected_windows_sha="$(controlled_guard_component_sha "$expected_sha" windows)" || return 1
  [[ "$expected_windows_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  case "$expected_disposition" in
    completed|input_not_ready) ;;
    *) return 1 ;;
  esac
  case "$expected_scheduler_pid" in
    ''|[1-9][0-9]*) ;;
    *) return 1 ;;
  esac
  /usr/bin/python3.14 -I - "$result_file" "$expected_sha" \
    "$expected_disposition" "$expected_trade_date" \
    "$expected_scheduler_pid" "$expected_windows_sha" <<'PY'
import hashlib
import json
import re
import socket
import sys
from datetime import date
from pathlib import Path

path = Path(sys.argv[1])
expected_sha, expected_disposition, expected_date, expected_scheduler_pid, expected_windows_sha = (
    sys.argv[2:]
)
def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result
try:
    payload = json.loads(
        path.read_text(encoding="utf-8"), object_pairs_hook=unique_object
    )
except Exception:
    raise SystemExit(2)
if not isinstance(payload, dict):
    raise SystemExit(2)
expected = payload.get("expected")
checks = payload.get("checks")
adapter = payload.get("adapter_registry")
contract_version = "probiga.strategy-governance-health.v1"
expected_source = (
    "command_line_verified_against_calendar"
    if expected_date
    else "authoritative_closed_trading_calendar_day"
)
valid = (
    set(payload)
    == {
        "contract_version",
        "status",
        "run_disposition",
        "expected",
        "checks",
        "automatic_real_order_submission",
        "adapter_registry",
    }
    and payload.get("contract_version") == contract_version
    and payload.get("status") == "PASS"
    and payload.get("run_disposition") == expected_disposition
    and payload.get("automatic_real_order_submission") is False
    and isinstance(expected, dict)
    and set(expected)
    == {"build_commit_sha", "trade_date", "trade_date_source"}
    and expected.get("build_commit_sha") == expected_sha
    and expected.get("trade_date_source") == expected_source
    and isinstance(checks, list)
    and bool(checks)
    and isinstance(adapter, dict)
    and set(adapter)
    == {
        "registry_sealed",
        "registry_seal_hash",
        "registry_integrity_ready",
        "adapter_configured",
        "candidate_execution_ready",
        "funding_pipeline_ready",
        "governance_paper_execution_ready",
        "production_execution_ready",
        "real_order_submission_enabled",
        "automatic_real_order_submission",
        "adapter_count",
    }
    and adapter.get("registry_sealed") is True
    and adapter.get("registry_integrity_ready") is True
    and re.fullmatch(
        r"[0-9a-f]{64}", str(adapter.get("registry_seal_hash") or "")
    ) is not None
    and isinstance(adapter.get("adapter_count"), int)
    and not isinstance(adapter.get("adapter_count"), bool)
    and adapter.get("adapter_count") >= 0
    and adapter.get("adapter_configured")
    is (adapter.get("adapter_count") > 0)
    and adapter.get("candidate_execution_ready")
    is (
        adapter.get("registry_integrity_ready") is True
        and adapter.get("adapter_configured") is True
    )
    and isinstance(adapter.get("funding_pipeline_ready"), bool)
    and (
        adapter.get("funding_pipeline_ready") is False
        or adapter.get("candidate_execution_ready") is True
    )
    and adapter.get("governance_paper_execution_ready")
    is (
        adapter.get("candidate_execution_ready") is True
        and adapter.get("funding_pipeline_ready") is True
    )
    and adapter.get("production_execution_ready")
    is adapter.get("governance_paper_execution_ready")
    and adapter.get("real_order_submission_enabled") is False
    and adapter.get("automatic_real_order_submission") is False
)
trade_date = str(expected.get("trade_date") or "") if isinstance(expected, dict) else ""
try:
    valid = valid and date.fromisoformat(trade_date).isoformat() == trade_date
except (TypeError, ValueError):
    valid = False
if expected_date:
    valid = valid and trade_date == expected_date
names = []
waived = []
check_details = {}
if isinstance(checks, list):
    for check in checks:
        if (
            not isinstance(check, dict)
            or set(check) != {"name", "passed", "waived", "detail"}
            or check.get("passed") is not True
        ):
            valid = False
            continue
        name = check.get("name")
        if not isinstance(name, str) or not name:
            valid = False
            continue
        names.append(name)
        check_details[name] = check.get("detail")
        if check.get("waived") is True:
            waived.append(name)
        elif check.get("waived") not in (False, None):
            valid = False
if len(names) != len(set(names)):
    valid = False
column_tables = {
    "st_strategy_governance_schema_migration",
    "st_strategy_registry",
    "st_strategy_version",
    "st_strategy_lifecycle_event",
    "st_strategy_metric_input",
    "st_strategy_health_snapshot",
    "st_strategy_combination",
    "st_strategy_combination_version",
    "st_strategy_combination_health_snapshot",
    "st_strategy_governance_run",
    "st_strategy_pool_snapshot",
    "st_strategy_allocation_snapshot",
    "st_strategy_adapter_run_receipt",
    "st_strategy_industry_history",
    "st_strategy_governance_audit",
    "st_strategy_adapter_candidate_fact",
    "st_dynamic_shadow_trial_plan",
    "st_dynamic_shadow_trial_chain",
    "st_dynamic_shadow_trial_exit_binding",
    "st_scheduled_tasks",
    }
column_tables -= {
    "st_strategy_adapter_candidate_fact",
    "st_dynamic_shadow_trial_plan",
    "st_dynamic_shadow_trial_chain",
    "st_dynamic_shadow_trial_exit_binding",
    }
index_tables = column_tables - {"st_scheduled_tasks"}
common_required_names = {
    "required_tables",
    "daily_scheduler_task_unique",
    "daily_scheduler_task_contract",
    "qmt_announcement_scheduler_task_unique",
    "qmt_announcement_scheduler_task_contract",
    "qmt_operations_scheduler_tasks_unique",
    "qmt_operations_scheduler_tasks_contract",
    "supporting_release_trigger_inventory_exact",
    "full_database_trigger_inventory_exact",
    "qmt_reference_physical_schema_and_seal",
    "qmt_history_coverage_physical_schema_and_seal",
    "qmt_history_capability_matrix_fail_closed",
    "qmt_windows_edge_executor_and_last_success",
    "qmt_windows_edge_release_bootstrap",
    "scheduler_task_history_physical_schema",
    "pit_fact_physical_schema_exact",
    "latest_qmt_announcement_full_market_batch",
    "strategy_metric_input_application_state_machine",
    "governance_append_only_application_integrity",
    "strategy_funding_schema_exact",
    "dynamic_shadow_ledger_schema_exact",
    "dynamic_shadow_candidate_plan_fill_forward_ledger",
    "forward_strategy_version_schema",
    "forward_strategy_version_relations",
    "v2_raw_fill_cash_ledgers_are_immutable",
    "forward_exit_allocation_v3_frozen_schema",
    "forward_exit_allocation_v3_fifo_conservation",
    "qmt_pre_close_v2_frozen_schema",
    "governance_canonical_revision_migration",
    "authoritative_trade_date",
    "dynamic_strategy_registry",
    "strategy_lifecycle_domain",
    "strategy_current_versions",
    "dynamic_combination_registry",
    "combination_lifecycle_domain",
    "combination_current_versions",
    "all_immutable_version_hashes",
    "all_lifecycle_and_audit_payload_hashes_and_run_bindings",
    "registry_lifecycle_projection_matches_immutable_events",
    "strategy_industry_history_exact_qmt_full_replay",
    "all_governance_detail_snapshot_hashes_and_run_bindings",
    "metric_evidence_state_domain",
    "all_metric_evidence_submission_and_review_audits",
    "metric_and_challenger_evidence_hashes_globally_unique",
    "global_real_order_authority_closed",
    "historical_canonical_run_inventory",
    "authoritative_date_has_one_canonical_revision",
    } | {f"schema_columns:{name}" for name in column_tables} | {
    f"schema_indexes:{name}" for name in index_tables
    } | {f"schema_index_contracts:{name}" for name in index_tables}
if expected_scheduler_pid:
    common_required_names.add(
        "linux_standalone_scheduler_heartbeat_current"
    )
if expected_disposition == "input_not_ready":
    required_names = common_required_names | {
        "expected_build_date_run",
        "authoritative_session_windows_qmt_close_attested",
        "qmt_pre_close_v2_rows_bind_current_kline",
        "no_historical_canonical_run",
    }
else:
    required_names = common_required_names | {
        "candidate_pool_industry_snapshot_binds_exact_qmt_history",
        "authoritative_session_windows_qmt_close_attested",
        "qmt_pre_close_v2_rows_bind_current_kline",
        "latest_completed_run_identity",
        "expected_build_date_run_unique",
        "expected_run_identity",
        "expected_run_completed",
        "expected_run_input_fresh",
        "completed_run_has_hash_valid_audit",
        "funding_checkpoint_manifest_partition_and_persistence",
        "run_registry_counts",
        "market_router_snapshot_is_reproducible",
        "current_canonical_metrics_replay_from_raw_ledgers",
        "strategy_health_three_windows",
        "combination_health_one_snapshot_each",
        "funding_snapshots_use_confirmed_evidence",
        "pool_counts_and_dates_match_run",
        "pool_rows_snapshot_hash_and_funding_references",
        "allocation_candidate_snapshot_and_decision_hashes",
        "paper_allocation_exactly_closed",
        "allocation_targets_are_funding_eligible",
        "allocation_lifecycle_budget_exact",
        "allocation_obeys_market_router_risk_budget",
    }
funding_schema_detail = check_details.get("strategy_funding_schema_exact")
metric_trigger_detail = check_details.get(
    "strategy_metric_input_application_state_machine"
)
append_trigger_detail = check_details.get(
    "governance_append_only_application_integrity"
)
projection_detail = check_details.get(
    "registry_lifecycle_projection_matches_immutable_events"
)
qmt_task_unique_detail = check_details.get(
    "qmt_announcement_scheduler_task_unique"
)
qmt_task_contract_detail = check_details.get(
    "qmt_announcement_scheduler_task_contract"
)
qmt_operations_unique_detail = check_details.get(
    "qmt_operations_scheduler_tasks_unique"
)
qmt_operations_contract_detail = check_details.get(
    "qmt_operations_scheduler_tasks_contract"
)
scheduler_heartbeat_detail = check_details.get(
    "linux_standalone_scheduler_heartbeat_current"
)
supporting_trigger_detail = check_details.get(
    "supporting_release_trigger_inventory_exact"
)
full_trigger_detail = check_details.get(
    "full_database_trigger_inventory_exact"
)
qmt_reference_detail = check_details.get(
    "qmt_reference_physical_schema_and_seal"
)
qmt_coverage_detail = check_details.get(
    "qmt_history_coverage_physical_schema_and_seal"
)
qmt_capability_detail = check_details.get(
    "qmt_history_capability_matrix_fail_closed"
)
qmt_edge_detail = check_details.get(
    "qmt_windows_edge_executor_and_last_success"
)
qmt_edge_release_detail = check_details.get(
    "qmt_windows_edge_release_bootstrap"
)
scheduler_task_history_detail = check_details.get(
    "scheduler_task_history_physical_schema"
)
pit_fact_detail = check_details.get("pit_fact_physical_schema_exact")
qmt_announcement_detail = check_details.get(
    "latest_qmt_announcement_full_market_batch"
)
expected_funding_table_counts = {
    "st_strategy_funding_daily_fact": {
        "column_count": 29, "index_count": 9,
        "foreign_key_count": 3, "check_count": 7,
    },
    "st_strategy_funding_checkpoint": {
        "column_count": 46, "index_count": 12,
        "foreign_key_count": 7, "check_count": 13,
    },
    }
expected_funding_contract_hash = (
    "47b44f4c1e5201b4ea7cd51f61073fdb4229c245214685c338e24809435a7bde"
)
expected_append_physical_hash = (
    "bf537f9ed5fb1d31195092ae6a24262511de6f45bf9addacefebc88e25b6b9d8"
)
expected_metric_physical_hash = (
    "243f0637910b6648b851351f7a4b3cf4cfd3b6e183001e69793dae2544dfb30d"
)
expected_core_append_hash = (
    "1fcde61ce5a5ea0cc16f1910d94da431d044c667383fafd2224217709f555943"
)
expected_core_metric_hash = (
    "a5fa5a3da93040c4520dc1c79bf6e58b71f7c6efa890fcf7b41ba7915c292e92"
)
expected_trigger_source_hash = (
    "0c996da63176ca4630ae71aa21e5f8ff1f50a2718711f2333bfeaf6934dac7c2"
)
expected_supporting_trigger_source_hash = (
    "a8a3aa4a2998a90a53bd965062915080a457aecffe086fde15622f641850b5a8"
)
expected_full_trigger_nameset_hash = (
    "6df9585376ec190a8d78c996336ff9f2c68bf1a4860e88809561a55df7cbfde5"
)
expected_full_with_v4_trigger_nameset_hash = (
    "a1d2a23569adc5318b5806e3040487cedcb9e31a60da3dae7756ed7bdf7044d7"
)
expected_v2_trigger_source_hash = (
    "5167f36ee731c2544be73590e4e00716f334c58b5746f776e610254904cf8883"
)
expected_managed_trigger_source_hash = (
    "4c9ad66977cf8fcaaf24d5e1b775ea642c1719ad1f3b1008b727af6f3954eba1"
)
expected_qmt_reference_contract_hash = (
    "64982c16c517f7e5c0e6ee9b88b1bf33df98f9aebf66440eedc916eae76f3dd5"
)
expected_pit_fact_contract_hash = (
    "c374e0ba62eb2e5b9bef802ce2bdd89fae0c63391d918e922ff21781707863ae"
)
expected_supporting_owner_counts = {
    "market_field_capture": 5,
    "pit_facts": 6,
    "qmt_attestation": 6,
    "qmt_history_coverage": 4,
    "qmt_membership": 6,
    "qmt_reference": 10,
    "scheduler_task_history": 3,
    "schema_recovery_evidence": 2,
    "strategy_governance": 40,
    }
expected_qmt_task = {
    "task_name": "国金QMT全市场公告PIT同步",
    "task_type": "qmt_announcement_pit",
    "group_name": "strategy_governance",
    "script_path": "tools/sync_qmt_announcement_pit.py",
    "script_args": "--window-days 30 --overlap-days 3 --batch-size 100 --fallback-provider cninfo --checkpoint-dir /var/lib/probiga/qmt-announcement-checkpoints",
    "cron_time": "18:20",
    "interval_minutes": 0,
    "date_param": "",
    "enabled": 1,
    }
expected_qmt_operations_tasks = {
    "qmt_local_gap_repair_execute": {
        "task_name": "Guojin QMT local history gap repair execute",
        "task_type": "qmt_local_gap_repair_execute",
        "group_name": "Guojin QMT",
        "script_path": "tools/backfill_guojin_qmt_local_history.py",
        "script_args": "from-gaps --gap-limit 2 --apply --windows-history-writer-option-file --state-root /var/lib/probiga/qmt-local-gap-repair --lock-path /var/lib/probiga/qmt-local-gap-repair/qmt-local-gap-repair.lock --json",
        "cron_time": "07:05",
        "interval_minutes": 0,
        "date_param": "",
        "enabled": 0,
    },
    "qmt_nightly_reconciliation": {
        "task_name": "国金QMT凌晨缺口扫描",
        "task_type": "qmt_nightly_reconciliation",
        "group_name": "国金QMT",
        "script_path": "tools/nightly_guojin_qmt_reconciliation.py",
        "script_args": "--scan-days 20 --json",
        "cron_time": "01:30",
        "interval_minutes": 0,
        "date_param": "",
        "enabled": 1,
    },
    "qmt_local_history_2024": {
        "task_name": "国金QMT本地历史补数(2026起)",
        "task_type": "qmt_local_history_2024",
        "group_name": "国金QMT",
        "script_path": "tools/run_guojin_qmt_full_market_history.py",
        "script_args": "--start-date 2026-01-01 --mode all --daily-batch-size 120 --minute-batch-size 80 --sleep-seconds 0.2 --stop-at 08:00 --state-root /var/lib/probiga/qmt-full-market-history --lock-path /var/lib/probiga/qmt-full-market-history/qmt-full-market-history.lock --log-path /var/lib/probiga/qmt-full-market-history/qmt-full-market-history-2024.jsonl --json",
        "cron_time": "00:00",
        "interval_minutes": 0,
        "date_param": "",
        "enabled": 0,
    },
    "qmt_reference_incremental": {
        "task_name": "国金QMT基础目录增量同步",
        "task_type": "qmt_reference_incremental",
        "group_name": "国金QMT",
        "script_path": "tools/sync_guojin_qmt_reference_data.py",
        "script_args": "--skip-refresh --include-calendar --catalog-only --json",
        "cron_time": "03:20",
        "interval_minutes": 0,
        "date_param": "",
        "enabled": 1,
    },
    "qmt_gap_repair_plan": {
        "task_name": "国金QMT历史缺口修复队列",
        "task_type": "qmt_gap_repair_plan",
        "group_name": "国金QMT",
        "script_path": "tools/repair_guojin_qmt_gaps.py",
        "script_args": "--limit 50 --json",
        "cron_time": "02:00",
        "interval_minutes": 0,
        "date_param": "",
        "enabled": 1,
    },
    }
qmt_edge_current = (
    qmt_edge_detail.get("current")
    if isinstance(qmt_edge_detail, dict)
    else None
)
qmt_edge_tasks = (
    qmt_edge_detail.get("tasks")
    if isinstance(qmt_edge_detail, dict)
    else None
)
qmt_edge_task_types = {
    "qmt_local_gap_repair_execute",
    "qmt_local_history_2024",
    "qmt_reference_incremental",
    }
qmt_task_actual = (
    qmt_task_contract_detail.get("actual")
    if isinstance(qmt_task_contract_detail, dict) else None
)
qmt_operations_actual = (
    qmt_operations_contract_detail.get("actual")
    if isinstance(qmt_operations_contract_detail, dict) else None
)
qmt_operations_policy_valid = (
    isinstance(qmt_operations_actual, dict)
    and set(qmt_operations_actual) == set(expected_qmt_operations_tasks)
    and all(
        isinstance(actual, dict)
        and set(actual) == set(expected_qmt_operations_tasks[task_type])
        and type(actual.get("enabled")) is int
        and actual["enabled"] in {0, 1}
        and all(
            actual.get(key) == value
            for key, value in expected_qmt_operations_tasks[task_type].items()
            if not (task_type in qmt_edge_task_types and key == "enabled")
        )
        for task_type, actual in qmt_operations_actual.items()
    )
)
qmt_edge_valid = (
    isinstance(qmt_edge_detail, dict)
    and qmt_edge_detail.get("status") == "AVAILABLE"
    and qmt_edge_detail.get("strategy_eligible") is True
    and qmt_edge_detail.get("executor_role") == "qmt_windows_edge"
    and qmt_edge_detail.get("expected_build_sha") == expected_windows_sha
    and qmt_edge_detail.get("expected_poll_seconds") == 60
    and isinstance(qmt_edge_detail.get("role_row_count"), int)
    and qmt_edge_detail.get("role_row_count") >= 1
    and qmt_edge_detail.get("fresh_row_count") == 1
    and qmt_edge_detail.get("future_row_count") == 0
    and qmt_edge_detail.get("required_task_types")
    == [
        "qmt_local_gap_repair_execute",
        "qmt_local_history_2024",
        "qmt_reference_incremental",
    ]
    and qmt_edge_detail.get("task_count") == 3
    and qmt_edge_detail.get("last_success_count") == 3
    and qmt_edge_detail.get("success_max_age_seconds") == 345600
    and qmt_edge_detail.get("errors") == []
    and isinstance(qmt_edge_current, dict)
    and qmt_edge_current.get("mode") == "standalone"
    and qmt_edge_current.get("executor_role") == "qmt_windows_edge"
    and qmt_edge_current.get("build_sha") == expected_windows_sha
    and qmt_edge_current.get("poll_seconds") == 60
    and isinstance(qmt_edge_current.get("heartbeat_age_seconds"), int)
    and not isinstance(qmt_edge_current.get("heartbeat_age_seconds"), bool)
    and 0 <= qmt_edge_current.get("heartbeat_age_seconds") <= 120
    and isinstance(qmt_edge_current.get("host_name"), str)
    and 0 < len(qmt_edge_current.get("host_name")) <= 128
    and isinstance(qmt_edge_current.get("pid"), int)
    and not isinstance(qmt_edge_current.get("pid"), bool)
    and qmt_edge_current.get("pid") > 0
    and qmt_edge_current.get("instance_id")
    == f"{qmt_edge_current.get('host_name')}-{qmt_edge_current.get('pid')}"
    and isinstance(qmt_edge_tasks, dict)
    and set(qmt_edge_tasks) == qmt_edge_task_types
    and all(
        isinstance(item, dict)
        and isinstance(item.get("task_id"), int)
        and not isinstance(item.get("task_id"), bool)
        and item.get("task_id") > 0
        and item.get("last_run_status") in {"success", "running"}
        and isinstance(item.get("last_success_age_seconds"), int)
        and not isinstance(item.get("last_success_age_seconds"), bool)
        and 0 <= item.get("last_success_age_seconds") <= 345600
        and item.get("last_success_host")
        == qmt_edge_current.get("host_name")
        and isinstance(item.get("last_success_instance_id"), str)
        and item.get("last_success_instance_id").startswith(
            f"{qmt_edge_current.get('host_name')}-"
        )
        for item in qmt_edge_tasks.values()
    )
)
qmt_edge_release_receipt = (
    qmt_edge_release_detail.get("receipt")
    if isinstance(qmt_edge_release_detail, dict) else None
)
qmt_edge_release_identity = (
    qmt_edge_release_detail.get("identity")
    if isinstance(qmt_edge_release_detail, dict) else None
)
qmt_edge_release_current = (
    qmt_edge_release_identity.get("current")
    if isinstance(qmt_edge_release_identity, dict) else None
)
qmt_edge_release_valid = (
    isinstance(qmt_edge_release_detail, dict)
    and qmt_edge_release_detail.get("status") == "AVAILABLE"
    and qmt_edge_release_detail.get("strategy_eligible") is True
    and qmt_edge_release_detail.get("expected_build_sha") == expected_windows_sha
    and qmt_edge_release_detail.get("expected_poll_seconds") == 60
    and qmt_edge_release_detail.get("receipt_count") == 1
    and qmt_edge_release_detail.get("immutable_reference_verified") is True
    and qmt_edge_release_detail.get("errors") == []
    and isinstance(qmt_edge_release_current, dict)
    and qmt_edge_release_current.get("build_sha") == expected_windows_sha
    and qmt_edge_release_current.get("executor_role") == "qmt_windows_edge"
    and isinstance(qmt_edge_release_receipt, dict)
    and qmt_edge_release_receipt.get("build_sha") == expected_windows_sha
    and qmt_edge_release_receipt.get("request_run_uid")
    == f"qmt-edge-request-{expected_windows_sha}"
    and qmt_edge_release_receipt.get("host_name")
    == qmt_edge_release_current.get("host_name")
    and qmt_edge_release_receipt.get("scheduler_instance_id")
    == qmt_edge_release_current.get("instance_id")
    # The reference batch is certified by immutable_reference_verified, which
    # re-derives the catalog manifest and enforces the snapshot's own validity
    # period.  The build that minted the batch name is audit evidence only: a
    # reused verified snapshot legitimately carries an earlier build's name.
    and qmt_edge_release_receipt.get("catalog_batch_id")
    == qmt_edge_release_receipt.get("calendar_batch_id")
    and re.fullmatch(
        r"[0-9a-f]{64}",
        str(qmt_edge_release_receipt.get("receipt_hash") or ""),
    ) is not None
)
authoritative_announcement_sources = {
    "qmt.announcement",
    "cninfo.announcement",
    "eastmoney.notice",
 }
announcement_fallback_sources = {
    "cninfo.announcement",
    "eastmoney.notice",
 }
announcement_fallback_reason_codes = {
    "QMT_ANNOUNCEMENT_API_UNAVAILABLE",
    "QMT_ANNOUNCEMENT_PROVIDER_TIMEOUT",
    "QMT_ANNOUNCEMENT_NO_PERMISSION_OR_QUERY_FAILED",
    "QMT_ANNOUNCEMENT_FULL_MARKET_ALL_EMPTY_UNPROVEN",
    "QMT_ANNOUNCEMENT_SDK_UNAVAILABLE",
    "QMT_ANNOUNCEMENT_TERMINAL_DEPENDENCY_UNAVAILABLE",
 }
qmt_announcement_source = (
    str(qmt_announcement_detail.get("source") or "")
    if isinstance(qmt_announcement_detail, dict)
    else ""
)
qmt_announcement_source_valid = (
    qmt_announcement_source == "qmt.announcement"
    or (
        qmt_announcement_source in announcement_fallback_sources
        and qmt_announcement_detail.get("primary_source")
        == "qmt.announcement"
        and qmt_announcement_detail.get("fallback_reason")
        in announcement_fallback_reason_codes
    )
)
full_trigger_names = (
    full_trigger_detail.get("expected_names")
    if isinstance(full_trigger_detail, dict)
    else None
)
full_trigger_nameset_hash = (
    hashlib.sha256(
        json.dumps(
            {
                "schema": "probiga.full-release-trigger-names.v1",
                "names": full_trigger_names,
            },
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()
    if isinstance(full_trigger_names, list)
    else ""
)
full_managed_contract = (
    full_trigger_detail.get("managed_contract")
    if isinstance(full_trigger_detail, dict)
    else None
)
full_optional_v4_count = (
    full_trigger_detail.get("optional_v4_count")
    if isinstance(full_trigger_detail, dict)
    else None
)
expected_full_count = 175 if full_optional_v4_count == 32 else 143
expected_full_nameset_hash = (
    expected_full_with_v4_trigger_nameset_hash
    if full_optional_v4_count == 32
    else expected_full_trigger_nameset_hash
)
valid = valid and (
    isinstance(funding_schema_detail, dict)
    and funding_schema_detail.get("table_count") == 2
    and funding_schema_detail.get("tables") == expected_funding_table_counts
    and funding_schema_detail.get("trigger_count") == 4
    and funding_schema_detail.get("contract_hash")
    == expected_funding_contract_hash
    and funding_schema_detail.get("checkpoint_target_average_bytes") == 8192
    and funding_schema_detail.get("checkpoint_total_target_bytes") == 8388608
    and funding_schema_detail.get("checkpoint_total_hard_bytes") == 16777216
    and funding_schema_detail.get("batch_max_rows") == 100
    and funding_schema_detail.get("batch_max_bytes") == 4194304
    and funding_schema_detail.get("manifest_max_bytes") == 1048576
    and funding_schema_detail.get("audit_max_bytes") == 131072
    and isinstance(metric_trigger_detail, dict)
    and metric_trigger_detail.get("trigger_count") == 2
    and metric_trigger_detail.get("expected_trigger_count") == 2
    and metric_trigger_detail.get("required_count") == 2
    and metric_trigger_detail.get("observed_count") == 2
    and metric_trigger_detail.get("database_triggers_required") is True
    and metric_trigger_detail.get("metadata_frozen") is True
    and metric_trigger_detail.get("definer")
    == "probiga_migrator@127.0.0.1"
    and metric_trigger_detail.get("contract_hash")
    == expected_metric_physical_hash
    and metric_trigger_detail.get("source_contract_hash")
    == expected_trigger_source_hash
    and metric_trigger_detail.get("core_append_only_contract_hash")
    == expected_core_append_hash
    and metric_trigger_detail.get("core_metric_review_contract_hash")
    == expected_core_metric_hash
    and isinstance(append_trigger_detail, dict)
    and append_trigger_detail.get("trigger_count") == 38
    and append_trigger_detail.get("expected_trigger_count") == 38
    and append_trigger_detail.get("total_governance_trigger_count") == 40
    and append_trigger_detail.get("required_count") == 38
    and append_trigger_detail.get("observed_count") == 38
    and append_trigger_detail.get("database_triggers_required") is True
    and append_trigger_detail.get("metadata_frozen") is True
    and append_trigger_detail.get("definer")
    == "probiga_migrator@127.0.0.1"
    and append_trigger_detail.get("contract_hash")
    == expected_append_physical_hash
    and append_trigger_detail.get("source_contract_hash")
    == expected_trigger_source_hash
    and append_trigger_detail.get("core_contract_hash")
    == expected_core_append_hash
    and append_trigger_detail.get("core_metric_review_contract_hash")
    == expected_core_metric_hash
    and append_trigger_detail.get("funding_contract_hash")
    == expected_funding_contract_hash
    and isinstance(projection_detail, dict)
    and projection_detail.get("invalid_count") == 0
    and projection_detail.get("registry_count")
    == projection_detail.get("projected_count")
    and re.fullmatch(
        r"[0-9a-f]{64}",
        str(projection_detail.get("projection_hash") or ""),
    ) is not None
    and isinstance(qmt_task_unique_detail, dict)
    and qmt_task_unique_detail.get("row_count") == 1
    and isinstance(qmt_task_unique_detail.get("rows"), list)
    and len(qmt_task_unique_detail.get("rows")) == 1
    and isinstance(qmt_task_contract_detail, dict)
    and qmt_task_contract_detail.get("expected") == expected_qmt_task
    and isinstance(qmt_task_actual, dict)
    and type(qmt_task_actual.get("enabled")) is int
    and qmt_task_actual["enabled"] in {0, 1}
    and all(
        qmt_task_actual.get(key) == value
        for key, value in expected_qmt_task.items()
        if key != "enabled"
    )
    and qmt_task_contract_detail.get("dispatch_status") in {"PAUSED", "ENABLED"}
    and (qmt_task_actual["enabled"] != 0
         or qmt_task_contract_detail.get("dispatch_status") == "PAUSED")
    and qmt_task_contract_detail.get("data_readiness") == "NOT_ASSERTED"
    and qmt_task_contract_detail.get("pipeline_order") == {
        "qmt_announcement_minutes": 1100,
        "analysis_minutes": 1130,
        "governance_minutes": 1355,
    }
    and isinstance(qmt_operations_unique_detail, dict)
    and qmt_operations_unique_detail.get("row_count") == 5
    and qmt_operations_unique_detail.get("expected_row_count") == 5
    and qmt_operations_unique_detail.get("match_counts")
    == {key: 1 for key in expected_qmt_operations_tasks}
    and isinstance(qmt_operations_unique_detail.get("rows"), list)
    and len(qmt_operations_unique_detail.get("rows")) == 5
    and isinstance(qmt_operations_contract_detail, dict)
    and qmt_operations_contract_detail.get("expected")
    == expected_qmt_operations_tasks
    and qmt_operations_policy_valid
    and qmt_operations_contract_detail.get("dispatch_policies") == {
        task_type: "PAUSED" if actual["enabled"] == 0 else "ENABLED"
        for task_type, actual in qmt_operations_actual.items()
    }
    and qmt_operations_contract_detail.get("data_readiness") == "NOT_ASSERTED"
    and isinstance(supporting_trigger_detail, dict)
    and supporting_trigger_detail.get("required_count") == 82
    and supporting_trigger_detail.get("optional_count") == 0
    and supporting_trigger_detail.get("observed_count") == 82
    and supporting_trigger_detail.get("expected_trigger_count") == 82
    and supporting_trigger_detail.get("owner_counts")
    == expected_supporting_owner_counts
    and supporting_trigger_detail.get("expected_owner_counts")
    == expected_supporting_owner_counts
    and supporting_trigger_detail.get("source_contract_hash")
    == expected_supporting_trigger_source_hash
    and supporting_trigger_detail.get("database_triggers_required") is True
    and supporting_trigger_detail.get("metadata_frozen") is True
    and supporting_trigger_detail.get("definer")
    == "probiga_migrator@127.0.0.1"
    and isinstance(full_trigger_detail, dict)
    and set(full_trigger_detail) == {
        "expected_count", "observed_count", "v2_count", "managed_count",
        "optional_v4_count", "base_nameset_sha256",
        "expected_names", "nameset_sha256", "v2_source_contract_sha256",
        "managed_source_contract_sha256", "observed_metadata_sha256",
        "managed_contract", "metadata_frozen", "read_only",
    }  # expected_full_inventory_keys
    and type(full_optional_v4_count) is int
    and full_optional_v4_count in {0, 32}
    and full_trigger_detail.get("expected_count") == expected_full_count
    and full_trigger_detail.get("observed_count") == expected_full_count
    and full_trigger_detail.get("v2_count") == 41
    and full_trigger_detail.get("managed_count") == 102
    and full_trigger_names == sorted(set(full_trigger_names or []))
    and len(full_trigger_names or []) == expected_full_count
    and full_trigger_nameset_hash == expected_full_nameset_hash
    and full_trigger_detail.get("nameset_sha256")
    == expected_full_nameset_hash
    and full_trigger_detail.get("base_nameset_sha256")
    == expected_full_trigger_nameset_hash
    and full_trigger_detail.get("v2_source_contract_sha256")
    == expected_v2_trigger_source_hash
    and full_trigger_detail.get("managed_source_contract_sha256")
    == expected_managed_trigger_source_hash
    and re.fullmatch(
        r"[0-9a-f]{64}",
        str(full_trigger_detail.get("observed_metadata_sha256") or ""),
    ) is not None
    and full_trigger_detail.get("metadata_frozen") is True
    and full_trigger_detail.get("read_only") is True
    and isinstance(full_managed_contract, dict)
    and full_managed_contract.get("required_count") == 102
    and full_managed_contract.get("optional_count") == 0
    and full_managed_contract.get("observed_count") == 102
    and full_managed_contract.get("definer")
    == "probiga_migrator@127.0.0.1"
    and full_managed_contract.get("metadata_frozen") is True
    and full_managed_contract.get("legacy_rehome_names") == []
    and isinstance(qmt_reference_detail, dict)
    and qmt_reference_detail.get("contract_key") == "qmt_reference_truth_v2"
    and qmt_reference_detail.get("contract_hash")
    == expected_qmt_reference_contract_hash
    and qmt_reference_detail.get("table_count") == 5
    and qmt_reference_detail.get("trigger_count") == 10
    and qmt_reference_detail.get("expected_trigger_count") == 10
    and qmt_reference_detail.get("physical_schema_verified") is True
    and qmt_reference_detail.get("physical_seal_verified") is True
    and isinstance(qmt_coverage_detail, dict)
    and qmt_coverage_detail.get("database") == "probiga"
    and qmt_coverage_detail.get("table_count") == 2
    and qmt_coverage_detail.get("foreign_key_count") == 3
    and qmt_coverage_detail.get("trigger_count") == 4
    and qmt_coverage_detail.get("expected_trigger_count") == 4
    and qmt_coverage_detail.get("runtime_ddl_required") is False
    and qmt_coverage_detail.get("physical_schema_verified") is True
    and qmt_coverage_detail.get("physical_seal_verified") is True
    and isinstance(qmt_capability_detail, dict)
    and qmt_capability_detail.get("schema")
    == "probiga.qmt-history-capability-matrix.v1"
    and qmt_capability_detail.get("status") == "HEALTHY"
    and qmt_capability_detail.get("evidence_healthy") is True
    and qmt_capability_detail.get("dataset_count") == 19
    and qmt_capability_detail.get("strategy_eligible_dataset_count") == 0
    and qmt_capability_detail.get("strategy_ineligible_dataset_count") == 19
    and qmt_capability_detail.get("required_scope_dataset_count") == 0
    and qmt_capability_detail.get("fail_closed_verified") is True
    and qmt_capability_detail.get("automatic_real_order_submission") is False
    and qmt_capability_detail.get("real_order_authority") is False
    and qmt_capability_detail.get("errors") == []
    and isinstance(qmt_capability_detail.get("datasets"), list)
    and len(qmt_capability_detail.get("datasets")) == 19
    and all(
        isinstance(item, dict)
        and item.get("status") == "UNAVAILABLE"
        and item.get("strategy_eligible") is False
        for item in qmt_capability_detail.get("datasets")
    )
    and isinstance(scheduler_task_history_detail, dict)
    and scheduler_task_history_detail.get("table")
    == "st_scheduled_task_history"
    and scheduler_task_history_detail.get("required_index_count") == 6
    and scheduler_task_history_detail.get("physical_contract_verified") is True
    and scheduler_task_history_detail.get("runtime_ddl_required") is False
    and scheduler_task_history_detail.get("read_only") is True
    and qmt_edge_valid
    and qmt_edge_release_valid
    and isinstance(pit_fact_detail, dict)
    and pit_fact_detail.get("schema")
    == "probiga.pit-fact-schema-health.v1"
    and pit_fact_detail.get("status") == "HEALTHY"
    and pit_fact_detail.get("valid") is True
    and pit_fact_detail.get("table_count") == 3
    and pit_fact_detail.get("expected_table_count") == 3
    and pit_fact_detail.get("trigger_count") == 6
    and pit_fact_detail.get("expected_trigger_count") == 6
    and pit_fact_detail.get("contract_hash") == expected_pit_fact_contract_hash
    and pit_fact_detail.get("physical_schema_verified") is True
    and isinstance(qmt_announcement_detail, dict)
    and qmt_announcement_detail.get("status") == "COMPLETE"
    and qmt_announcement_detail.get("trade_date") == trade_date
    and qmt_announcement_source in authoritative_announcement_sources
    and qmt_announcement_source_valid
    and qmt_announcement_detail.get("reason_code")
    == (
        "QMT_ANNOUNCEMENT_EXISTING_FULL_MARKET_COMPLETE"
        if qmt_announcement_source == "qmt.announcement"
        else "ANNOUNCEMENT_FALLBACK_EXISTING_FULL_MARKET_COMPLETE"
    )
    and qmt_announcement_detail.get("funding_eligible") is True
    and qmt_announcement_detail.get("database_writes") is False
    and qmt_announcement_detail.get("automatic_real_order_submission") is False
    and qmt_announcement_detail.get("real_order_authority") is False
    and isinstance(qmt_announcement_detail.get("catalog_member_count"), int)
    and qmt_announcement_detail.get("catalog_member_count") > 0
    and qmt_announcement_detail.get("coverage_row_count")
    == qmt_announcement_detail.get("catalog_member_count")
    and re.fullmatch(
        r"[0-9a-f]{64}",
        str(qmt_announcement_detail.get("batch_root_hash") or ""),
    ) is not None
)
if expected_scheduler_pid:
    expected_pid = int(expected_scheduler_pid)
    expected_host = socket.gethostname()
    current = (
        scheduler_heartbeat_detail.get("current")
        if isinstance(scheduler_heartbeat_detail, dict)
        else None
    )
    poll_seconds = (
        current.get("poll_seconds") if isinstance(current, dict) else None
    )
    heartbeat_age = (
        current.get("heartbeat_age_seconds")
        if isinstance(current, dict)
        else None
    )
    valid = valid and (
        isinstance(scheduler_heartbeat_detail, dict)
        and set(scheduler_heartbeat_detail) == {
            "executor_role", "role_row_count", "fresh_row_count",
            "future_row_count", "expected_host", "expected_pid",
            "expected_build_sha", "expected_poll_seconds", "current",
            "errors",
        }
        and scheduler_heartbeat_detail.get("executor_role")
        == "linux_standalone"
        and isinstance(scheduler_heartbeat_detail.get("role_row_count"), int)
        and scheduler_heartbeat_detail.get("role_row_count") >= 1
        and scheduler_heartbeat_detail.get("fresh_row_count") == 1
        and scheduler_heartbeat_detail.get("future_row_count") == 0
        and scheduler_heartbeat_detail.get("expected_host") == expected_host
        and scheduler_heartbeat_detail.get("expected_pid") == expected_pid
        and scheduler_heartbeat_detail.get("expected_build_sha") == expected_sha
        and scheduler_heartbeat_detail.get("expected_poll_seconds") == 60
        and scheduler_heartbeat_detail.get("errors") == []
        and isinstance(current, dict)
        and set(current) == {
            "instance_id", "mode", "host_name", "pid", "build_sha",
            "executor_role", "heartbeat_age_seconds", "poll_seconds",
            "max_concurrent_tasks",
        }
        and current.get("instance_id") == f"{expected_host}-{expected_pid}"
        and current.get("mode") == "standalone"
        and current.get("host_name") == expected_host
        and current.get("pid") == expected_pid
        and current.get("build_sha") == expected_sha
        and current.get("executor_role") == "linux_standalone"
        and isinstance(poll_seconds, int)
        and not isinstance(poll_seconds, bool)
        and poll_seconds == 60
        and isinstance(heartbeat_age, int)
        and not isinstance(heartbeat_age, bool)
        and 0 <= heartbeat_age <= 2 * poll_seconds
        and isinstance(current.get("max_concurrent_tasks"), int)
        and not isinstance(current.get("max_concurrent_tasks"), bool)
        and current.get("max_concurrent_tasks") >= 1
    )
if expected_disposition != "input_not_ready":
    manifest_detail = check_details.get(
        "funding_checkpoint_manifest_partition_and_persistence"
    )
    valid = valid and (
        isinstance(manifest_detail, dict)
        and manifest_detail.get("invalid_count") == 0
        and isinstance(manifest_detail.get("current_entity_count"), int)
        and not isinstance(manifest_detail.get("current_entity_count"), bool)
        and manifest_detail.get("current_entity_count") >= 0
        and isinstance(manifest_detail.get("strategy_checkpoint_count"), int)
        and isinstance(manifest_detail.get("combination_recipe_count"), int)
        and isinstance(manifest_detail.get("ineligible_count"), int)
        and manifest_detail.get("current_entity_count")
        == manifest_detail.get("strategy_checkpoint_count")
        + manifest_detail.get("combination_recipe_count")
        + manifest_detail.get("ineligible_count")
        and manifest_detail.get("checkpoint_count")
        == manifest_detail.get("strategy_checkpoint_count")
        and manifest_detail.get("funding_ready_count")
        == manifest_detail.get("strategy_checkpoint_count")
        + manifest_detail.get("combination_recipe_count")
        and isinstance(manifest_detail.get("daily_fact_count"), int)
        and not isinstance(manifest_detail.get("daily_fact_count"), bool)
        and 0 <= manifest_detail.get("daily_fact_count")
        <= manifest_detail.get("current_entity_count") * 370
        and manifest_detail.get("total_storage_bytes")
        == manifest_detail.get("checkpoint_storage_bytes")
        + manifest_detail.get("fact_storage_bytes")
        and manifest_detail.get("total_storage_bytes") <= 16777216
        and isinstance(manifest_detail.get("target_total_met"), bool)
        and re.fullmatch(
            r"[0-9a-f]{64}",
            str(manifest_detail.get("manifest_hash") or ""),
        ) is not None
        and all(
            re.fullmatch(
                r"[0-9a-f]{64}",
                str(manifest_detail.get(field) or ""),
            ) is not None
            for field in (
                "checkpoint_root_hash",
                "combination_recipe_root_hash",
                "ineligible_root_hash",
            )
        )
    )
valid = valid and set(names) == required_names and len(names) == len(required_names)
expected_waived = (
    {
        "authoritative_date_has_one_canonical_revision",
        "expected_build_date_run",
    }
    if expected_disposition == "input_not_ready"
    else set()
)
valid = valid and set(waived) == expected_waived and len(waived) == len(expected_waived)
if not valid:
    raise SystemExit(2)
print(trade_date)
PY
}
controlled_guard_governance_cutover_probe_code() {
  # This producer is owned by the authenticated recovery engine rather than by
  # the guarded release.  That is required when recovering a legacy release
  # which predates the cutover probe, while all imported clock/database code is
  # still loaded from the sealed guarded release and its virtual environment.
  /usr/bin/cat <<'PY'
import json
import sys
from datetime import datetime, timedelta

from server.common.authoritative_market_clock import (
    DAILY_CLOSE_READY_HOUR,
    PRODUCTION_TIMEZONE,
    authoritative_closed_trade_date,
)
from tools.env_config import create_tool_engine, load_project_env

reserve = int(sys.argv[1])
if reserve <= 0:
    raise SystemExit(2)
load_project_env()
sample = datetime.now(PRODUCTION_TIMEZONE)
cutoff = sample.replace(
    hour=DAILY_CLOSE_READY_HOUR,
    minute=0,
    second=0,
    microsecond=0,
)
if sample >= cutoff:
    cutoff += timedelta(days=1)
safe_before = cutoff - timedelta(seconds=reserve)
engine = create_tool_engine()
try:
    trade_date = authoritative_closed_trade_date(engine, now=sample)
finally:
    engine.dispose()
payload = {
    "trade_date": trade_date,
    "sample_epoch": int(sample.timestamp()),
    "next_cutoff_epoch": int(cutoff.timestamp()),
    "safe_before_epoch": int(safe_before.timestamp()),
    "reserve_seconds": reserve,
    }
print(json.dumps(payload, separators=(",", ":"), sort_keys=True))
PY
}
controlled_guard_parse_governance_cutover_result() {
  local result_file="$1"
  local expected_trade_date="$2"
  controlled_guard_assert_file "$result_file" 600 || return 1
  /usr/bin/python3.14 -I - "$result_file" "$expected_trade_date" \
    "$CONTROLLED_RECOVERY_CUTOVER_RESERVE_SECONDS" <<'PY'
import json
import sys
from datetime import date
from pathlib import Path

path = Path(sys.argv[1])
expected_date = sys.argv[2]
reserve = int(sys.argv[3])
def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result
try:
    payload = json.loads(
        path.read_text(encoding="utf-8"), object_pairs_hook=unique_object
    )
    expected_date = date.fromisoformat(expected_date).isoformat()
except Exception:
    raise SystemExit(2)
required = {
    "trade_date",
    "sample_epoch",
    "next_cutoff_epoch",
    "safe_before_epoch",
    "reserve_seconds",
    }
valid = isinstance(payload, dict) and set(payload) == required
if valid:
    integer_fields = (
        "sample_epoch",
        "next_cutoff_epoch",
        "safe_before_epoch",
        "reserve_seconds",
    )
    valid = all(
        type(payload.get(field)) is int and payload[field] > 0
        for field in integer_fields
    )
if valid:
    sample = payload["sample_epoch"]
    cutoff = payload["next_cutoff_epoch"]
    safe_before = payload["safe_before_epoch"]
    valid = (
        payload.get("trade_date") == expected_date
        and payload["reserve_seconds"] == reserve
        and cutoff > sample
        and cutoff - safe_before == reserve
        and sample < safe_before
        and cutoff - sample <= 86400
    )
if not valid:
    raise SystemExit(2)
print(payload["safe_before_epoch"])
PY
}
controlled_guard_parse_governance_runner_result() {
  local result_file="$1"
  local runner_status="$2"
  local expected_trade_date="$3"
  controlled_guard_assert_file "$result_file" 600 || return 1
  case "$runner_status" in 0|2) ;; *) return 1 ;; esac
  /usr/bin/python3.14 -I - "$result_file" "$runner_status" \
    "$expected_trade_date" <<'PY'
import json
import re
import sys
from datetime import date
from pathlib import Path

path = Path(sys.argv[1])
runner_status = int(sys.argv[2])
expected_date = sys.argv[3]
def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result
try:
    payload = json.loads(
        path.read_text(encoding="utf-8"), object_pairs_hook=unique_object
    )
    expected_date = date.fromisoformat(expected_date).isoformat()
except Exception:
    raise SystemExit(2)
if not isinstance(payload, dict):
    raise SystemExit(2)
if runner_status == 0:
    required = {
        "status",
        "run_uid",
        "trade_date",
        "summary",
        "lifecycle_transitions",
        "allocations",
        "automatic_real_order_submission",
    }
    valid = (
        set(payload) == required
        and payload.get("status") == "ok"
        and re.fullmatch(r"[0-9a-f]{32}", str(payload.get("run_uid") or ""))
        is not None
        and payload.get("trade_date") == expected_date
        and isinstance(payload.get("summary"), dict)
        and isinstance(payload.get("lifecycle_transitions"), list)
        and isinstance(payload.get("allocations"), list)
        and payload.get("automatic_real_order_submission") is False
    )
    disposition = "completed"
else:
    required = {
        "status",
        "reason",
        "target_trade_date",
        "input_trade_date",
        "automatic_real_order_submission",
    }
    input_date = payload.get("input_trade_date")
    valid = (
        set(payload) == required
        and payload.get("status") == "blocked"
        and isinstance(payload.get("reason"), str)
        and bool(payload["reason"].strip())
        and payload.get("target_trade_date") == expected_date
        and input_date in ("", expected_date)
        and payload.get("automatic_real_order_submission") is False
    )
    disposition = "input_not_ready"
if not valid:
    raise SystemExit(2)
print(disposition)
PY
}
controlled_guard_verify_restored_runtime() {
  local main_record="$1"
  local scheduler_record="$2"
  local expected_sha="$3"
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local verification_mode="${6:-full}"
  local main_load main_active main_unit_file
  local scheduler_load scheduler_active scheduler_unit_file
  local ai_service_load ai_service_active ai_service_unit_file
  local ai_timer_load ai_timer_active ai_timer_unit_file
  local input_readiness_mode="${7:-strict}"
  local activation_deadline_epoch="${8:-}"
  local code_root="$CODE_RELEASE_ROOT/$expected_sha"
  local release_venv="$RELEASE_VENV_ROOT/$expected_sha"
  local python_path="$release_venv/bin/python"
  local adata_sha adata_tree_sha adata_source service_user pid main_pid
  local release_tree_sha="" adapter_registry_seal_sha=""
  local deferred_expected_sha="" deferred_code_root=""
  local deferred_scheduler_fenced=0
  local deferred_venv="" deferred_venv_target="" deferred_python_path=""
  local deferred_adata_sha=""
  local deferred_adata_tree_sha="" deferred_adata_source=""
  local deferred_release_tree_sha="" deferred_adapter_registry_seal_sha=""
  local scheduler_expected_sha scheduler_build_sha scheduler_code_root
  local scheduler_python_path scheduler_adata_sha scheduler_adata_tree_sha
  local scheduler_adata_source scheduler_release_tree_sha
  local scheduler_adapter_registry_seal_sha scheduler_exec_start scheduler_identity
  local scheduler_has_attested_identity
  local active_state inactive_restore
  local ai_expected_sha ai_code_root ai_python_path ai_adata_sha
  local ai_adata_tree_sha ai_adata_source ai_release_tree_sha
  local ai_adapter_registry_seal_sha ai_exec_start ai_has_attested_identity
  local governance_result_file=""
  local governance_result_status=0
  local governance_trade_date=""
  local cutover_deadline_epoch=""
  local cutover_probe_code=""
  local runner_disposition=""
  local require_attested_identity=0
  local has_attested_identity=0
  local snapshot_release=""
  local -a cmdline=()
  local -a attested_env=()
  local -a guarded_command_prefix=()
  local -a governance_health_args=()
  RESTORED_RUNTIME_FAILURE_CODE=runtime-identity
  RESTORED_RUNTIME_GOVERNANCE_TRADE_DATE=""
  RESTORED_RUNTIME_GOVERNANCE_CUTOVER_EPOCH=""
  case "$verification_mode" in
    full|rollback-only|forward-recovery) ;;
    *) return 1 ;;
  esac
  case "$input_readiness_mode" in
    strict|recover-input-readiness) ;;
    *) return 1 ;;
  esac
  if [ -n "$activation_deadline_epoch" ]; then
    test "$verification_mode:$input_readiness_mode" = \
      rollback-only:strict || return 1
    controlled_guard_assert_activation_deadline \
      "$activation_deadline_epoch" || return 1
  fi
  [[ "$expected_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  IFS=, read -r main_load main_active main_unit_file <<< "$main_record" || return 1
  IFS=, read -r scheduler_load scheduler_active scheduler_unit_file \
    <<< "$scheduler_record" || return 1
  IFS=, read -r ai_service_load ai_service_active ai_service_unit_file \
    <<< "$ai_service_record" || return 1
  IFS=, read -r ai_timer_load ai_timer_active ai_timer_unit_file \
    <<< "$ai_timer_record" || return 1
  controlled_guard_apply_unit_state probiga "$main_record" \
    "$activation_deadline_epoch" || return 1
  controlled_guard_apply_unit_state probiga-scheduler "$scheduler_record" \
    "$activation_deadline_epoch" || return 1
  controlled_guard_apply_unit_state probiga-ai-recommendation-worker.service \
    "$ai_service_record" "$activation_deadline_epoch" || return 1
  controlled_guard_apply_unit_state probiga-ai-recommendation-worker.timer \
    "$ai_timer_record" "$activation_deadline_epoch" || return 1
  if [ "$verification_mode" = rollback-only ] && \
    [ "$main_active" = inactive ]; then
    inactive_restore=1
    for active_state in \
      "$scheduler_active" "$ai_service_active" "$ai_timer_active"; do
      case "$active_state" in
        inactive|not-found) ;;
        *) inactive_restore=0 ;;
      esac
    done
    if [ "$inactive_restore" -eq 1 ]; then
      # The exact saved unit states above prove that no restored writer can
      # execute.  A rollback to a fully stopped production state therefore
      # does not depend on an old immutable runtime already pruned after the
      # replacement services had passed their process and health checks.
      RESTORED_RUNTIME_FAILURE_CODE=inactive-rollback-verified
      return 0
    fi
  fi
  test -d "$code_root" || return 1
  test ! -L "$code_root" || return 1
  test "$(git -C "$code_root" rev-parse HEAD)" = "$expected_sha" || return 1
  test -L "$release_venv" || return 1
  test -x "$python_path" || return 1
  adata_sha="$(<"$release_venv/.adata.gitsha")" || return 1
  adata_tree_sha="$(<"$release_venv/.adata.tree.sha256")" || return 1
  [[ "$adata_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$adata_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  if [ -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" ] && \
    [ ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" ]; then
    snapshot_release="$(activation_snapshot_recorded_release)" || return 1
    if [ "$snapshot_release" = "$expected_sha" ]; then
      require_attested_identity=1
    fi
  fi
  if [ -e "$release_venv/.release-tree.sha256" ] || \
    [ -e "$release_venv/.adapter-registry-seal.sha256" ]; then
    require_attested_identity=1
  fi
  if [ "$require_attested_identity" -eq 1 ]; then
    test -f "$release_venv/.release-tree.sha256" || return 1
    test -f "$release_venv/.adapter-registry-seal.sha256" || return 1
    release_tree_sha="$(<"$release_venv/.release-tree.sha256")" || return 1
    adapter_registry_seal_sha="$(/usr/bin/cat -- \
      "$release_venv/.adapter-registry-seal.sha256")" || return 1
    [[ "$release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    [[ "$adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    has_attested_identity=1
    attested_env+=(
      "PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha"
      "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha"
    )
  fi
  adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree_sha"
  test -d "$adata_source" || return 1
  test ! -L "$adata_source" || return 1
  test "$(<"$adata_source/.probiga-adata.gitsha")" = "$adata_sha" || return 1
  test "$(<"$adata_source/.probiga-adata.tree.sha256")" = \
    "$adata_tree_sha" || return 1
  service_user="$(systemctl show -p User --value probiga)" || return 1
  test -n "$service_user" || return 1
  test "$service_user" != root || return 1
  if [ "$main_active" = active ]; then
    pid="$(systemctl show -p MainPID --value probiga)" || return 1
    case "$pid" in ''|0|*[!0-9]*) return 1 ;; esac
    main_pid="$pid"
    grep -zFx -- "PROBIGA_EXPECTED_GIT_SHA=$expected_sha" "/proc/$pid/environ" \
      >/dev/null || return 1
    grep -zFx -- "PROBIGA_CODE_ROOT=$code_root" "/proc/$pid/environ" \
      >/dev/null || return 1
    grep -zFx -- "PROBIGA_EXPECTED_ADATA_SHA=$adata_sha" "/proc/$pid/environ" \
      >/dev/null || return 1
    grep -zFx -- "PROBIGA_EXPECTED_ADATA_TREE_SHA256=$adata_tree_sha" \
      "/proc/$pid/environ" >/dev/null || return 1
    if [ "$has_attested_identity" -eq 1 ]; then
      grep -zFx -- "PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha" \
        "/proc/$pid/environ" >/dev/null || return 1
      grep -zFx -- \
        "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha" \
        "/proc/$pid/environ" >/dev/null || return 1
    fi
    mapfile -d '' -t cmdline < "/proc/$pid/cmdline" || return 1
    test "${#cmdline[@]}" -ge 7 || return 1
    test "${cmdline[0]}" = "$python_path" || return 1
    test "${cmdline[1]}" = -P || return 1
    test "${cmdline[2]}" = -m || return 1
    test "${cmdline[3]}" = uvicorn || return 1
    test "${cmdline[4]}" = server.api.main:app || return 1
    test "${cmdline[5]}" = --app-dir || return 1
    test "${cmdline[6]}" = "$code_root" || return 1
    curl --fail --silent --show-error --retry 15 --retry-all-errors \
      --retry-delay 2 --retry-connrefused \
      http://127.0.0.1/api/health >/dev/null || return 1
    curl --fail --silent --show-error --retry 15 --retry-all-errors \
      --retry-delay 2 --retry-connrefused \
      http://127.0.0.1/api/health/runtime >/dev/null || return 1
  else
    test "$main_active" = inactive || return 1
  fi
  # A legacy DEFERRED_DB release may attest one older auxiliary runtime while
  # the API advances.  Current releases require the scheduler to be inactive
  # and disabled, but the prior identity remains useful for rollback and an
  # existing AI worker.  Never let a stale unit file widen this allowlist.
  if [ "$main_active" = active ] && \
    grep -zFx -- 'PROBIGA_STRATEGY_GOVERNANCE_MODE=DEFERRED_DB' \
      "/proc/$main_pid/environ" >/dev/null; then
    deferred_expected_sha="$(tr '\0' '\n' < "/proc/$main_pid/environ" | \
      sed -n 's/^PROBIGA_DEFERRED_SCHEDULER_EXPECTED_GIT_SHA=//p' | \
      tail -n 1)" || return 1
    deferred_code_root="$(tr '\0' '\n' < "/proc/$main_pid/environ" | \
      sed -n 's/^PROBIGA_DEFERRED_SCHEDULER_CODE_ROOT=//p' | tail -n 1)" || \
      return 1
    [[ "$deferred_expected_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
    if [ "$scheduler_active:$scheduler_unit_file" = inactive:disabled ]; then
      deferred_scheduler_fenced=1
    fi
    test "$deferred_code_root" = \
      "$CODE_RELEASE_ROOT/$deferred_expected_sha" || return 1
    test -d "$deferred_code_root" || return 1
    test ! -L "$deferred_code_root" || return 1
    test "$(git -C "$deferred_code_root" rev-parse HEAD)" = \
      "$deferred_expected_sha" || return 1
    test "$(readlink -f "$deferred_code_root")" = "$deferred_code_root" || \
      return 1
    test "$(stat -c '%U:%G' "$deferred_code_root")" = root:root || return 1
    test -z "$(find -P "$deferred_code_root" -xdev \
      \( ! -user root -o -perm /022 \) -print -quit)" || return 1
    controlled_guard_assert_recovery_code_tree_clean \
      "$deferred_code_root" "$deferred_expected_sha" || return 1
    sudo -u "$service_user" test ! -w "$deferred_code_root" || return 1
    deferred_venv="$RELEASE_VENV_ROOT/$deferred_expected_sha"
    test -L "$deferred_venv" || return 1
    deferred_venv_target="$(readlink -f "$deferred_venv")" || return 1
    case "$deferred_venv_target" in
      "$RELEASE_VENV_ROOT"/build-*) ;;
      *) return 1 ;;
    esac
    test "$(dirname "$deferred_venv_target")" = "$RELEASE_VENV_ROOT" || \
      return 1
    test "$(stat -c '%U:%G' "$deferred_venv_target")" = root:root || \
      return 1
    controlled_guard_assert_immutable_venv_tree "$deferred_venv_target" || \
      return 1
    sudo -u "$service_user" test ! -w "$deferred_venv_target" || return 1
    deferred_python_path="$deferred_venv/bin/python"
    test -x "$deferred_python_path" || return 1
    test "$(<"$deferred_venv/.probiga.gitsha")" = \
      "$deferred_expected_sha" || return 1
    deferred_adata_sha="$(<"$deferred_venv/.adata.gitsha")" || \
      return 1
    deferred_adata_tree_sha="$(<"$deferred_venv/.adata.tree.sha256")" || \
      return 1
    [[ "$deferred_adata_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
    [[ "$deferred_adata_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    deferred_adata_source="$ADATA_RUNTIME_ROOT/$deferred_adata_sha-$deferred_adata_tree_sha"
    test -d "$deferred_adata_source" || return 1
    test ! -L "$deferred_adata_source" || return 1
    test "$(readlink -f "$deferred_adata_source")" = \
      "$deferred_adata_source" || return 1
    test "$(stat -c '%U:%G' "$deferred_adata_source")" = root:root || \
      return 1
    test "$(<"$deferred_adata_source/.probiga-adata.gitsha")" = \
      "$deferred_adata_sha" || return 1
    test "$(<"$deferred_adata_source/.probiga-adata.tree.sha256")" = \
      "$deferred_adata_tree_sha" || return 1
    test -z "$(find -P "$deferred_adata_source" -xdev \
      \( ! -user root -o -perm /022 \) -print -quit)" || return 1
    sudo -u "$service_user" test ! -w "$deferred_adata_source" || return 1
    deferred_release_tree_sha="$(<"$deferred_venv/.release-tree.sha256")" || \
      return 1
    deferred_adapter_registry_seal_sha="$(/usr/bin/cat -- \
      "$deferred_venv/.adapter-registry-seal.sha256")" || \
      return 1
    [[ "$deferred_release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    [[ "$deferred_adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || \
      return 1
  fi
  if [ "$scheduler_load" = loaded ]; then
    if [ "$deferred_scheduler_fenced" -eq 1 ]; then
      test "$scheduler_active" = inactive || return 1
      test "$scheduler_unit_file" = disabled || return 1
      test "$(systemctl show -p MainPID --value probiga-scheduler)" = 0 || \
        return 1
    else
    scheduler_expected_sha="$expected_sha"
    scheduler_build_sha="$expected_sha"
    scheduler_code_root="$code_root"
    scheduler_python_path="$python_path"
    scheduler_adata_sha="$adata_sha"
    scheduler_adata_tree_sha="$adata_tree_sha"
    scheduler_adata_source="$adata_source"
    scheduler_release_tree_sha="$release_tree_sha"
    scheduler_adapter_registry_seal_sha="$adapter_registry_seal_sha"
    scheduler_has_attested_identity="$has_attested_identity"
    scheduler_exec_start="$(systemctl show -p ExecStart --value \
      probiga-scheduler)" || return 1
    if printf '%s' "$scheduler_exec_start" | grep -F -- \
        "$python_path -P $code_root/tools/run_scheduler_daemon.py" \
        >/dev/null; then
      :
    else
      test -n "$deferred_expected_sha" || return 1
      printf '%s' "$scheduler_exec_start" | grep -F -- \
        "$deferred_python_path -P $deferred_code_root/tools/run_scheduler_daemon.py" \
        >/dev/null || return 1
      scheduler_expected_sha="$deferred_expected_sha"
      scheduler_build_sha="$deferred_expected_sha"
      scheduler_code_root="$deferred_code_root"
      scheduler_python_path="$deferred_python_path"
      scheduler_adata_sha="$deferred_adata_sha"
      scheduler_adata_tree_sha="$deferred_adata_tree_sha"
      scheduler_adata_source="$deferred_adata_source"
      scheduler_release_tree_sha="$deferred_release_tree_sha"
      scheduler_adapter_registry_seal_sha="$deferred_adapter_registry_seal_sha"
      scheduler_has_attested_identity=1
    fi
    for scheduler_identity in \
      "PROBIGA_EXPECTED_GIT_SHA=$scheduler_expected_sha" \
      "PROBIGA_BUILD_COMMIT_SHA=$scheduler_build_sha" \
      "PROBIGA_CODE_ROOT=$scheduler_code_root" \
      "PROBIGA_EXPECTED_ADATA_SHA=$scheduler_adata_sha" \
      "PROBIGA_EXPECTED_ADATA_TREE_SHA256=$scheduler_adata_tree_sha" \
      "PROBIGA_ADATA_SOURCE_DIR=$scheduler_adata_source" \
      "PYTHONPATH=$scheduler_adata_source:$scheduler_code_root"; do
      printf '%s' "$scheduler_exec_start" | grep -F -- \
        "$scheduler_identity" >/dev/null || return 1
    done
    if [ "$scheduler_has_attested_identity" -eq 1 ]; then
      for scheduler_identity in \
        "PROBIGA_RELEASE_TREE_SHA256=$scheduler_release_tree_sha" \
        "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$scheduler_adapter_registry_seal_sha"; do
        printf '%s' "$scheduler_exec_start" | grep -F -- \
          "$scheduler_identity" >/dev/null || return 1
      done
    fi
    if [ "$scheduler_active" = active ]; then
      pid="$(systemctl show -p MainPID --value probiga-scheduler)" || return 1
      case "$pid" in ''|0|*[!0-9]*) return 1 ;; esac
      for scheduler_identity in \
        "PROBIGA_EXPECTED_GIT_SHA=$scheduler_expected_sha" \
        "PROBIGA_BUILD_COMMIT_SHA=$scheduler_build_sha" \
        "PROBIGA_CODE_ROOT=$scheduler_code_root" \
        "PROBIGA_EXPECTED_ADATA_SHA=$scheduler_adata_sha" \
        "PROBIGA_EXPECTED_ADATA_TREE_SHA256=$scheduler_adata_tree_sha" \
        "PROBIGA_ADATA_SOURCE_DIR=$scheduler_adata_source" \
        "PYTHONPATH=$scheduler_adata_source:$scheduler_code_root"; do
        grep -zFx -- "$scheduler_identity" "/proc/$pid/environ" \
          >/dev/null || return 1
      done
      if [ "$scheduler_has_attested_identity" -eq 1 ]; then
        for scheduler_identity in \
          "PROBIGA_RELEASE_TREE_SHA256=$scheduler_release_tree_sha" \
          "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$scheduler_adapter_registry_seal_sha"; do
          grep -zFx -- "$scheduler_identity" "/proc/$pid/environ" \
            >/dev/null || return 1
        done
      fi
      mapfile -d '' -t cmdline < "/proc/$pid/cmdline" || return 1
      test "${#cmdline[@]}" -ge 3 || return 1
      test "${cmdline[0]}" = "$scheduler_python_path" || return 1
      test "${cmdline[1]}" = -P || return 1
      test "${cmdline[2]}" = \
        "$scheduler_code_root/tools/run_scheduler_daemon.py" || return 1
    else
      test "$scheduler_active" = inactive || return 1
    fi
    fi
  else
    test "$scheduler_load:$scheduler_active:$scheduler_unit_file" = \
      not-found:not-found:not-found || return 1
  fi
  if [ "$ai_service_load" = loaded ]; then
    ai_expected_sha="$expected_sha"
    ai_code_root="$code_root"
    ai_python_path="$python_path"
    ai_adata_sha="$adata_sha"
    ai_adata_tree_sha="$adata_tree_sha"
    ai_adata_source="$adata_source"
    ai_release_tree_sha="$release_tree_sha"
    ai_adapter_registry_seal_sha="$adapter_registry_seal_sha"
    ai_has_attested_identity="$has_attested_identity"
    ai_exec_start="$(systemctl show -p ExecStart --value \
      probiga-ai-recommendation-worker.service)" || return 1
    if printf '%s' "$ai_exec_start" | grep -F -- \
        "$python_path -P $code_root/tools/run_ai_recommendation_worker.py --once" \
        >/dev/null; then
      :
    else
      test -n "$deferred_expected_sha" || return 1
      printf '%s' "$ai_exec_start" | grep -F -- \
        "$deferred_python_path -P $deferred_code_root/tools/run_ai_recommendation_worker.py --once" \
        >/dev/null || return 1
      ai_expected_sha="$deferred_expected_sha"
      ai_code_root="$deferred_code_root"
      ai_python_path="$deferred_python_path"
      ai_adata_sha="$deferred_adata_sha"
      ai_adata_tree_sha="$deferred_adata_tree_sha"
      ai_adata_source="$deferred_adata_source"
      ai_release_tree_sha="$deferred_release_tree_sha"
      ai_adapter_registry_seal_sha="$deferred_adapter_registry_seal_sha"
      ai_has_attested_identity=1
    fi
    printf '%s' "$ai_exec_start" | grep -F -- \
      "PROBIGA_EXPECTED_GIT_SHA=$ai_expected_sha" >/dev/null || return 1
    printf '%s' "$ai_exec_start" | grep -F -- \
      "PROBIGA_CODE_ROOT=$ai_code_root" >/dev/null || return 1
    printf '%s' "$ai_exec_start" | grep -F -- \
      "PROBIGA_EXPECTED_ADATA_SHA=$ai_adata_sha" >/dev/null || return 1
    printf '%s' "$ai_exec_start" | grep -F -- \
      "PROBIGA_EXPECTED_ADATA_TREE_SHA256=$ai_adata_tree_sha" \
      >/dev/null || return 1
    printf '%s' "$ai_exec_start" | grep -F -- \
      "PROBIGA_ADATA_SOURCE_DIR=$ai_adata_source" >/dev/null || return 1
    printf '%s' "$ai_exec_start" | grep -F -- \
      "PYTHONPATH=$ai_adata_source:$ai_code_root" >/dev/null || return 1
    if [ "$ai_has_attested_identity" -eq 1 ]; then
      printf '%s' "$ai_exec_start" | grep -F -- \
        "PROBIGA_RELEASE_TREE_SHA256=$ai_release_tree_sha" \
        >/dev/null || return 1
      printf '%s' "$ai_exec_start" | grep -F -- \
        "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$ai_adapter_registry_seal_sha" \
        >/dev/null || return 1
    fi
    if [ "$ai_service_active" = active ]; then
      pid="$(systemctl show -p MainPID --value \
        probiga-ai-recommendation-worker.service)" || return 1
      case "$pid" in ''|0|*[!0-9]*) return 1 ;; esac
      grep -zFx -- "PROBIGA_EXPECTED_GIT_SHA=$ai_expected_sha" "/proc/$pid/environ" \
        >/dev/null || return 1
      grep -zFx -- "PROBIGA_CODE_ROOT=$ai_code_root" "/proc/$pid/environ" \
        >/dev/null || return 1
      grep -zFx -- "PROBIGA_EXPECTED_ADATA_SHA=$ai_adata_sha" \
        "/proc/$pid/environ" >/dev/null || return 1
      grep -zFx -- "PROBIGA_EXPECTED_ADATA_TREE_SHA256=$ai_adata_tree_sha" \
        "/proc/$pid/environ" >/dev/null || return 1
      grep -zFx -- "PROBIGA_ADATA_SOURCE_DIR=$ai_adata_source" \
        "/proc/$pid/environ" >/dev/null || return 1
      grep -zFx -- "PYTHONPATH=$ai_adata_source:$ai_code_root" \
        "/proc/$pid/environ" >/dev/null || return 1
      if [ "$ai_has_attested_identity" -eq 1 ]; then
        grep -zFx -- "PROBIGA_RELEASE_TREE_SHA256=$ai_release_tree_sha" \
          "/proc/$pid/environ" >/dev/null || return 1
        grep -zFx -- \
          "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$ai_adapter_registry_seal_sha" \
          "/proc/$pid/environ" >/dev/null || return 1
      fi
      mapfile -d '' -t cmdline < "/proc/$pid/cmdline" || return 1
      test "${cmdline[0]}" = "$ai_python_path" || return 1
      test "${cmdline[1]}" = -P || return 1
      test "${cmdline[2]}" = \
        "$ai_code_root/tools/run_ai_recommendation_worker.py" || return 1
      test "${cmdline[3]}" = --once || return 1
    else
      test "$ai_service_active" = inactive || return 1
    fi
  else
    test "$ai_service_load:$ai_service_active:$ai_service_unit_file" = \
      not-found:not-found:not-found || return 1
  fi
  case "$ai_timer_load:$ai_timer_active" in
    loaded:active|loaded:inactive|not-found:not-found) ;;
    *) return 1 ;;
  esac
  for activation_unit in probiga-scheduler.timer probiga-scheduler.path \
    probiga-scheduler.socket; do
    case "$(systemctl show -p LoadState --value "$activation_unit")" in
      not-found) ;;
      loaded)
        test "$(systemctl show -p ActiveState --value "$activation_unit")" = \
          inactive || return 1
        test "$(systemctl show -p UnitFileState --value "$activation_unit")" = \
          disabled || return 1
        ;;
      *) return 1 ;;
    esac
  done
  if [ "$verification_mode" = rollback-only ]; then
    # The rollback-only path deliberately proves the sealed old runtime and
    # its two HTTP health boundaries without re-running the failed forward
    # schema/governance validator.  Normal deploy and privileged recovery keep
    # the default full verification below.
    RESTORED_RUNTIME_FAILURE_CODE=""
    return 0
  fi
  governance_health_args=(
    --compact
    --expected-build-sha "$expected_sha"
  )
  guarded_command_prefix=(
    /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin
    GIT_OPTIONAL_LOCKS=0
    PYTHONDONTWRITEBYTECODE=1
    PYTHONSAFEPATH=1
    PROBIGA_DEPLOYMENT_MODE=production
    "PROBIGA_EXPECTED_GIT_SHA=$expected_sha"
    "PROBIGA_BUILD_COMMIT_SHA=$expected_sha"
    "PROBIGA_CODE_ROOT=$code_root"
    "PROBIGA_EXPECTED_ADATA_SHA=$adata_sha"
    "PROBIGA_EXPECTED_ADATA_TREE_SHA256=$adata_tree_sha"
    "PROBIGA_ADATA_SOURCE_DIR=$adata_source"
    "${attested_env[@]}"
    "PYTHONPATH=$adata_source:$code_root"
  )
  if [ "$RELEASE_DATA_VALIDATION_BLOCKING" -eq 0 ]; then
    # Recovery still proves the immutable runtime identity above and installs
    # the task contracts below, but it does not read or regenerate market data.
    if [ "$input_readiness_mode" = recover-input-readiness ]; then
      test "$main_load:$main_active" = loaded:inactive || return 1
      test "$scheduler_load:$scheduler_active" = loaded:inactive || return 1
      test "$snapshot_release" = "$expected_sha" || return 1
      activation_snapshot_validate "$expected_sha" >/dev/null || return 1
      activation_snapshot_validate_governance_new || return 1
      if [ "$verification_mode" = forward-recovery ]; then
        RESTORED_RUNTIME_GOVERNANCE_TRADE_DATE="$(date -u +%F)"
        RESTORED_RUNTIME_GOVERNANCE_CUTOVER_EPOCH="$(($(date +%s) + CONTROLLED_RECOVERY_CUTOVER_RESERVE_SECONDS))"
        RESTORED_RUNTIME_FAILURE_CODE=""
        return 0
      fi
    fi
    RESTORED_RUNTIME_FAILURE_CODE=scheduler-schema-verify
    controlled_guard_run_service_gate_with_deadline "$service_user" \
      "$CONTROLLED_DATABASE_GATE_TIMEOUT" "$CONTROLLED_DATABASE_GATE_KILL_AFTER" \
      "${guarded_command_prefix[@]}" "$python_path" -P \
      -c 'from tools.ensure_quality_gate import ensure_scheduler_columns; from server.common.batch_db import create_batch_engine; ensure_scheduler_columns(create_batch_engine())' || return 1
    if [ "$input_readiness_mode" = recover-input-readiness ]; then
      cutover_deadline_epoch="$(($(date +%s) + CONTROLLED_RECOVERY_CUTOVER_RESERVE_SECONDS))"
      RESTORED_RUNTIME_GOVERNANCE_TRADE_DATE="$(date -u +%F)"
      RESTORED_RUNTIME_GOVERNANCE_CUTOVER_EPOCH="$cutover_deadline_epoch"
    fi
    RESTORED_RUNTIME_FAILURE_CODE=""
    return 0
  fi
  if [ "$input_readiness_mode" = recover-input-readiness ]; then
    # Legacy activation journals did not seal the daily runner disposition.
    # Never infer it from a missing row: first try strict health, then use the
    # allow-mode checker only as an exact, read-only probe.  A clean missing-run
    # probe must be followed by a fresh guarded runner result bound to the same
    # trade date before any waiver can authorize the final health gate.
    test "$main_load:$main_active" = loaded:inactive || return 1
    test "$scheduler_load:$scheduler_active" = loaded:inactive || return 1
    case "$ai_service_load:$ai_service_active" in
      loaded:inactive|not-found:not-found) ;;
      *) return 1 ;;
    esac
    case "$ai_timer_load:$ai_timer_active" in
      loaded:inactive|not-found:not-found) ;;
      *) return 1 ;;
    esac
    test "$snapshot_release" = "$expected_sha" || return 1
    activation_snapshot_validate "$expected_sha" >/dev/null || return 1
    activation_snapshot_validate_governance_new || return 1
    sudo -u "$service_user" test ! -w "$code_root" || return 1
    sudo -u "$service_user" test -r \
      "$code_root/tools/check_strategy_governance_health.py" || return 1
    sudo -u "$service_user" test -r \
      "$code_root/tools/run_strategy_governance_daily.py" || return 1
    cutover_probe_code="$(
      controlled_guard_governance_cutover_probe_code
    )" || return 1
    test -n "$cutover_probe_code" || return 1

    governance_result_file="$(mktemp \
      "$ACTIVATION_UNIT_SNAPSHOT_DIR/.governance-health-strict.XXXXXX")" || \
      return 1
    controlled_guard_assert_file "$governance_result_file" 600 || return 1
    RESTORED_RUNTIME_FAILURE_CODE=governance-health-strict
    if controlled_guard_capture_service_gate_with_deadline "$service_user" \
        "$governance_result_file" "$code_root" \
        "${guarded_command_prefix[@]}" "$python_path" -P \
        "$code_root/tools/check_strategy_governance_health.py" \
        "${governance_health_args[@]}"; then
      governance_result_status=0
    else
      governance_result_status=$?
    fi
    if [ "$governance_result_status" -eq 0 ]; then
      if ! governance_trade_date="$(
          controlled_guard_parse_governance_health_result \
            "$governance_result_file" "$expected_sha" completed
        )"; then
        rm -f -- "$governance_result_file"
        return 1
      fi
      /usr/bin/cat -- "$governance_result_file"
      rm -f -- "$governance_result_file" || return 1
      governance_result_file=""
    else
      rm -f -- "$governance_result_file" || return 1
      governance_result_file=""
      test "$governance_result_status" -eq 1 || return 1
      governance_result_file="$(mktemp \
        "$ACTIVATION_UNIT_SNAPSHOT_DIR/.governance-health-probe.XXXXXX")" || \
        return 1
      controlled_guard_assert_file "$governance_result_file" 600 || return 1
      RESTORED_RUNTIME_FAILURE_CODE=governance-health-probe
      if controlled_guard_capture_service_gate_with_deadline "$service_user" \
          "$governance_result_file" "$code_root" \
          "${guarded_command_prefix[@]}" "$python_path" -P \
          "$code_root/tools/check_strategy_governance_health.py" \
          "${governance_health_args[@]}" --allow-input-not-ready; then
        governance_result_status=0
      else
        governance_result_status=$?
      fi
      if [ "$governance_result_status" -ne 0 ]; then
        rm -f -- "$governance_result_file"
        return 1
      fi
      if ! governance_trade_date="$(
          controlled_guard_parse_governance_health_result \
            "$governance_result_file" "$expected_sha" input_not_ready
        )"; then
        rm -f -- "$governance_result_file"
        return 1
      fi
      /usr/bin/cat -- "$governance_result_file"
      rm -f -- "$governance_result_file" || return 1
      governance_result_file=""

      controlled_guard_apply_unit_state probiga "$main_record" || return 1
      controlled_guard_apply_unit_state probiga-scheduler \
        "$scheduler_record" || return 1
      controlled_guard_apply_unit_state \
        probiga-ai-recommendation-worker.service "$ai_service_record" || \
        return 1
      controlled_guard_apply_unit_state \
        probiga-ai-recommendation-worker.timer "$ai_timer_record" || return 1
      governance_result_file="$(mktemp \
        "$ACTIVATION_UNIT_SNAPSHOT_DIR/.governance-recheck.XXXXXX")" || \
        return 1
      controlled_guard_assert_file "$governance_result_file" 600 || return 1
      RESTORED_RUNTIME_FAILURE_CODE=governance-recheck
      if controlled_guard_capture_service_gate_with_deadline "$service_user" \
          "$governance_result_file" "$code_root" \
          "${guarded_command_prefix[@]}" "$python_path" -P \
          "$code_root/tools/run_strategy_governance_daily.py" \
          --trade-date "$governance_trade_date"; then
        governance_result_status=0
      else
        governance_result_status=$?
      fi
      case "$governance_result_status" in 0|2) ;; *)
        rm -f -- "$governance_result_file"
        return 1
      esac
      if ! runner_disposition="$(
          controlled_guard_parse_governance_runner_result \
            "$governance_result_file" "$governance_result_status" \
            "$governance_trade_date"
        )"; then
        rm -f -- "$governance_result_file"
        return 1
      fi
      rm -f -- "$governance_result_file" || return 1
      governance_result_file=""
      printf 'recovery_governance_recheck disposition=%s trade_date=%s\n' \
        "$runner_disposition" "$governance_trade_date"

      governance_health_args+=(
        --expected-trade-date "$governance_trade_date"
      )
      if [ "$runner_disposition" = input_not_ready ]; then
        governance_health_args+=(--allow-input-not-ready)
      else
        test "$runner_disposition" = completed || return 1
      fi
      governance_result_file="$(mktemp \
        "$ACTIVATION_UNIT_SNAPSHOT_DIR/.governance-health-final.XXXXXX")" || \
        return 1
      controlled_guard_assert_file "$governance_result_file" 600 || return 1
      RESTORED_RUNTIME_FAILURE_CODE=governance-health-final
      if controlled_guard_capture_service_gate_with_deadline "$service_user" \
          "$governance_result_file" "$code_root" \
          "${guarded_command_prefix[@]}" "$python_path" -P \
          "$code_root/tools/check_strategy_governance_health.py" \
          "${governance_health_args[@]}"; then
        governance_result_status=0
      else
        governance_result_status=$?
      fi
      if [ "$governance_result_status" -ne 0 ]; then
        rm -f -- "$governance_result_file"
        return 1
      fi
      if ! controlled_guard_parse_governance_health_result \
          "$governance_result_file" "$expected_sha" "$runner_disposition" \
          "$governance_trade_date" >/dev/null; then
        rm -f -- "$governance_result_file"
        return 1
      fi
      /usr/bin/cat -- "$governance_result_file"
      rm -f -- "$governance_result_file" || return 1
      governance_result_file=""
    fi
  else
    RESTORED_RUNTIME_FAILURE_CODE=governance-health
    controlled_guard_run_service_gate_with_deadline "$service_user" \
      "$CONTROLLED_DATABASE_GATE_TIMEOUT" "$CONTROLLED_DATABASE_GATE_KILL_AFTER" \
      "${guarded_command_prefix[@]}" "$python_path" -P \
      "$code_root/tools/check_strategy_governance_health.py" \
      "${governance_health_args[@]}" || return 1
  fi
  RESTORED_RUNTIME_FAILURE_CODE=scheduler-schema-verify
  if [ "$verification_mode" = forward-recovery ]; then
    RESTORED_RUNTIME_FAILURE_CODE=""
    return 0
  fi
  controlled_guard_run_service_gate_with_deadline "$service_user" \
      "$CONTROLLED_DATABASE_GATE_TIMEOUT" "$CONTROLLED_DATABASE_GATE_KILL_AFTER" \
    "${guarded_command_prefix[@]}" "$python_path" -P \
    -c 'from tools.ensure_quality_gate import ensure_scheduler_columns; from server.common.batch_db import create_batch_engine; ensure_scheduler_columns(create_batch_engine())' || return 1
  if [ "$input_readiness_mode" = recover-input-readiness ]; then
    RESTORED_RUNTIME_FAILURE_CODE=governance-date-final
    governance_result_file="$(mktemp \
      "$ACTIVATION_UNIT_SNAPSHOT_DIR/.governance-date-final.XXXXXX")" || \
      return 1
    controlled_guard_assert_file "$governance_result_file" 600 || return 1
    if controlled_guard_capture_service_gate_with_deadline "$service_user" \
        "$governance_result_file" "$code_root" \
        "${guarded_command_prefix[@]}" "$python_path" -P -c \
        "$cutover_probe_code" \
        "$CONTROLLED_RECOVERY_CUTOVER_RESERVE_SECONDS"; then
      governance_result_status=0
    else
      governance_result_status=$?
    fi
    if [ "$governance_result_status" -ne 0 ]; then
      rm -f -- "$governance_result_file"
      return 1
    fi
    if ! cutover_deadline_epoch="$(
        controlled_guard_parse_governance_cutover_result \
          "$governance_result_file" "$governance_trade_date"
      )"; then
      rm -f -- "$governance_result_file"
      return 1
    fi
    /usr/bin/cat -- "$governance_result_file"
    rm -f -- "$governance_result_file" || return 1
    governance_result_file=""
    controlled_guard_assert_activation_deadline \
      "$cutover_deadline_epoch" || return 1
    RESTORED_RUNTIME_GOVERNANCE_TRADE_DATE="$governance_trade_date"
    RESTORED_RUNTIME_GOVERNANCE_CUTOVER_EPOCH="$cutover_deadline_epoch"
  fi
  RESTORED_RUNTIME_FAILURE_CODE=""
  return 0
}
controlled_guard_force_unit_fenced() {
  local actual_load
  local allowed_unit_file_states="$3"
  local expected_load="$2"
  local failed=0
  local unit="$1"
  local unit_file_state
  actual_load="$(systemctl show -p LoadState --value "$unit")" || return 1
  case "$actual_load" in
    not-found)
      test "$expected_load" = not-found || return 1
      return 0
      ;;
    loaded) ;;
    *) return 1 ;;
  esac
  unit_file_state="$(systemctl show -p UnitFileState --value "$unit")" || \
    failed=1
  if [ "$unit_file_state" != static ]; then
    systemctl disable "$unit" || failed=1
  fi
  systemctl stop "$unit" || failed=1
  if [ "$(systemctl show -p ActiveState --value "$unit")" = failed ]; then
    systemctl reset-failed "$unit" || failed=1
  fi
  controlled_guard_assert_unit_fenced "$unit" \
    "$allowed_unit_file_states" || failed=1
  test "$expected_load" = loaded || failed=1
  test "$failed" -eq 0 || return 1
  return 0
}
controlled_guard_force_all_writers_fenced() {
  local ai_service_load="${3%%,*}"
  local ai_timer_load="${4%%,*}"
  local failed=0
  local scheduler_load="${2%%,*}"
  local trigger_unit
  controlled_guard_force_unit_fenced probiga loaded disabled || failed=1
  controlled_guard_force_unit_fenced probiga-scheduler \
    "$scheduler_load" disabled || failed=1
  controlled_guard_force_unit_fenced \
    probiga-ai-recommendation-worker.service "$ai_service_load" \
    disabled:static || failed=1
  controlled_guard_force_unit_fenced \
    probiga-ai-recommendation-worker.timer "$ai_timer_load" disabled || \
    failed=1
  for trigger_unit in \
    probiga-scheduler.timer \
    probiga-scheduler.path \
    probiga-scheduler.socket; do
    case "$(systemctl show -p LoadState --value "$trigger_unit")" in
      not-found) ;;
      loaded)
        controlled_guard_force_unit_fenced \
          "$trigger_unit" loaded disabled || failed=1
        ;;
      *) failed=1 ;;
    esac
  done
  test "$failed" -eq 0 || return 1
  return 0
}
controlled_guard_refence_after_restore_failure() {
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local failed=0
  local guarded_sha="$1"
  local main_record="$2"
  local scheduler_record="$3"
  controlled_guard_recreate_file "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || failed=1
  controlled_guard_install_dropins || failed=1
  systemctl daemon-reload || failed=1
  controlled_guard_force_all_writers_fenced "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || failed=1
  controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || failed=1
  test "$failed" -eq 0 || return 1
  return 0
}
controlled_guard_governance_snapshot() {
  local action="$1"
  local guarded_sha="$2"
  local snapshot="$3"
  local code_root="$CODE_RELEASE_ROOT/$guarded_sha"
  local release_venv="$RELEASE_VENV_ROOT/$guarded_sha"
  local service_user adata_sha adata_tree_sha adata_source
  local release_tree_sha adapter_registry_seal_sha
  local snapshot_input="$snapshot" snapshot_argument=-
  case "$action:$snapshot" in
    capture:/tmp/.probiga-forward-task.*/snapshot.json)
      snapshot_input=/dev/null
      snapshot_argument="$snapshot"
      ;;
    *:"$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT")
      controlled_guard_assert_file "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" 600 || \
        return 1
      test "$(<"$ACTIVATION_GOVERNANCE_OLD_SHA")" = \
        "$(sha256sum "$snapshot" | cut -d' ' -f1)" || return 1
      ;;
    *:"$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT")
      activation_snapshot_validate_governance_new || return 1
      ;;
    *) return 1 ;;
  esac
  case "$action" in restore|verify|capture) ;; *) return 1 ;; esac
  test -d "$code_root" || return 1
  test ! -L "$code_root" || return 1
  test -L "$release_venv" || return 1
  test -x "$release_venv/bin/python" || return 1
  adata_sha="$(<"$release_venv/.adata.gitsha")" || return 1
  adata_tree_sha="$(<"$release_venv/.adata.tree.sha256")" || return 1
  release_tree_sha="$(<"$release_venv/.release-tree.sha256")" || return 1
  adapter_registry_seal_sha="$(/usr/bin/cat -- \
    "$release_venv/.adapter-registry-seal.sha256")" || return 1
  [[ "$adata_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$adata_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  [[ "$release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  [[ "$adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree_sha"
  test -d "$adata_source" || return 1
  test ! -L "$adata_source" || return 1
  service_user="$(systemctl show -p User --value probiga)" || return 1
  test -n "$service_user" || return 1
  test "$service_user" != root || return 1
  controlled_guard_run_service_gate_with_deadline "$service_user" \
      "$CONTROLLED_DATABASE_GATE_TIMEOUT" "$CONTROLLED_DATABASE_GATE_KILL_AFTER" \
    /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin \
    PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
    PROBIGA_DEPLOYMENT_MODE=production \
    PROBIGA_EXPECTED_GIT_SHA="$guarded_sha" \
    PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$guarded_sha/component-release.json" \
    PROBIGA_BUILD_COMMIT_SHA="$guarded_sha" \
    PROBIGA_CODE_ROOT="$code_root" \
    PROBIGA_EXPECTED_ADATA_SHA="$adata_sha" \
    PROBIGA_EXPECTED_ADATA_TREE_SHA256="$adata_tree_sha" \
    PROBIGA_ADATA_SOURCE_DIR="$adata_source" \
    PROBIGA_RELEASE_TREE_SHA256="$release_tree_sha" \
    PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$adapter_registry_seal_sha" \
    PYTHONPATH="$adata_source:$code_root" \
    "$release_venv/bin/python" -P \
    "$code_root/tools/add_strategy_governance_task.py" \
    "--${action}-snapshot" "$snapshot_argument" < "$snapshot_input" || return 1
  return 0
}
controlled_guard_qmt_announcement_snapshot() {
  local action="$1"
  local guarded_sha="$2"
  local snapshot="$3"
  local code_root="$CODE_RELEASE_ROOT/$guarded_sha"
  local release_venv="$RELEASE_VENV_ROOT/$guarded_sha"
  local service_user adata_sha adata_tree_sha adata_source
  local release_tree_sha adapter_registry_seal_sha
  local snapshot_input="$snapshot" snapshot_argument=-
  case "$action:$snapshot" in
    capture:/tmp/.probiga-forward-task.*/snapshot.json)
      snapshot_input=/dev/null
      snapshot_argument="$snapshot"
      ;;
    *:"$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT")
      controlled_guard_assert_file \
        "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" 600 || return 1
      test "$(<"$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA")" = \
        "$(sha256sum "$snapshot" | cut -d' ' -f1)" || return 1
      ;;
    *:"$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT")
      activation_snapshot_validate_governance_new || return 1
      controlled_guard_governance_contract_snapshot "$action" "$guarded_sha" "$snapshot" forward-qmt
      return $?
      ;;
    *) return 1 ;;
  esac
  case "$action" in restore|verify|capture) ;; *) return 1 ;; esac
  test -d "$code_root" || return 1
  test ! -L "$code_root" || return 1
  test -L "$release_venv" || return 1
  test -x "$release_venv/bin/python" || return 1
  adata_sha="$(<"$release_venv/.adata.gitsha")" || return 1
  adata_tree_sha="$(<"$release_venv/.adata.tree.sha256")" || return 1
  release_tree_sha="$(<"$release_venv/.release-tree.sha256")" || return 1
  adapter_registry_seal_sha="$(/usr/bin/cat -- \
    "$release_venv/.adapter-registry-seal.sha256")" || return 1
  [[ "$adata_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$adata_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  [[ "$release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  [[ "$adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree_sha"
  test -d "$adata_source" || return 1
  test ! -L "$adata_source" || return 1
  service_user="$(systemctl show -p User --value probiga)" || return 1
  test -n "$service_user" || return 1
  test "$service_user" != root || return 1
  controlled_guard_run_service_gate_with_deadline "$service_user" \
      "$CONTROLLED_DATABASE_GATE_TIMEOUT" "$CONTROLLED_DATABASE_GATE_KILL_AFTER" \
    /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin \
    PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
    PROBIGA_DEPLOYMENT_MODE=production \
    PROBIGA_EXPECTED_GIT_SHA="$guarded_sha" \
    PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$guarded_sha/component-release.json" \
    PROBIGA_BUILD_COMMIT_SHA="$guarded_sha" \
    PROBIGA_CODE_ROOT="$code_root" \
    PROBIGA_EXPECTED_ADATA_SHA="$adata_sha" \
    PROBIGA_EXPECTED_ADATA_TREE_SHA256="$adata_tree_sha" \
    PROBIGA_ADATA_SOURCE_DIR="$adata_source" \
    PROBIGA_RELEASE_TREE_SHA256="$release_tree_sha" \
    PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$adapter_registry_seal_sha" \
    PYTHONPATH="$adata_source:$code_root" \
    "$release_venv/bin/python" -P \
    "$code_root/tools/add_qmt_announcement_task.py" \
    "--${action}-snapshot" "$snapshot_argument" < "$snapshot_input" || return 1
  return 0
}
materialize_controlled_governance_contract_tool() {
  local source_digest
  local source_sha="$1"
  local tool_size
  test -z "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" || return 1
  test -z "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL_SHA256" || return 1
  [[ "$source_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  git --git-dir="$CODE_GIT_CACHE" cat-file -e "${source_sha}^{commit}" || \
    return 1
  test -d /tmp || return 1
  test ! -L /tmp || return 1
  test "$(readlink -f /tmp)" = /tmp || return 1
  test "$(stat -c '%U:%G' /tmp)" = root:root || return 1
  test "$(stat -c '%a' /tmp)" = 1777 || return 1
  CONTROLLED_GOVERNANCE_CONTRACT_TOOL="$(mktemp \
    /tmp/.probiga-governance-contract.XXXXXX)" || return 1
  case "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" in
    /tmp/.probiga-governance-contract.*) ;;
    *) return 1 ;;
  esac
  if ! git --git-dir="$CODE_GIT_CACHE" show \
      "${source_sha}:deploy/production_governance_contract_recovery.py" \
      > "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" || \
    ! chown root:root "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" || \
    ! chmod 0444 "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" || \
    ! sync -f "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL"; then
    return 1
  fi
  controlled_guard_assert_file "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" 444 || \
    return 1
  test "$(dirname "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL")" = /tmp || return 1
  test "$(readlink -f "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL")" = \
    "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" || return 1
  tool_size="$(stat -c '%s' "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL")" || return 1
  [[ "$tool_size" =~ ^[0-9]+$ ]] || return 1
  test "$tool_size" -gt 0 || return 1
  test "$tool_size" -le 131072 || return 1
  source_digest="$(git --git-dir="$CODE_GIT_CACHE" show \
    "${source_sha}:deploy/production_governance_contract_recovery.py" | \
    sha256sum | cut -d' ' -f1)" || return 1
  [[ "$source_digest" =~ ^[0-9a-f]{64}$ ]] || return 1
  CONTROLLED_GOVERNANCE_CONTRACT_TOOL_SHA256="$(
    sha256sum "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" | cut -d' ' -f1
  )" || return 1
  test "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL_SHA256" = "$source_digest" || \
    return 1
  return 0
}
controlled_guard_governance_contract_snapshot() {
  local action="$1"
  local guarded_sha="$2"
  local snapshot="$3"
  local snapshot_kind="${4:-forward-governance}"
  local partial="${5:-}"
  local windows_instance="${6:-}"
  local code_root="$CODE_RELEASE_ROOT/$guarded_sha"
  local release_venv="$RELEASE_VENV_ROOT/$guarded_sha"
  local gate_output=""
  local service_user adata_sha adata_tree_sha adata_source
  local release_tree_sha adapter_registry_seal_sha tool_digest
  local -a policy_args=()
  GOVERNANCE_CONTRACT_FAILURE_CODE=""
  case "$action" in
    restore|verify) ;;
    restore-enabled-policy)
      test "$snapshot_kind" = rollback-qmt || return 1
      ;;
    *) GOVERNANCE_CONTRACT_FAILURE_CODE=action; return 1 ;;
  esac
  if [ -n "$windows_instance" ]; then
    test "$action:$snapshot_kind" = restore-enabled-policy:rollback-qmt || return 1
    policy_args=(--windows-instance-id "$windows_instance")
  fi
  case "$snapshot_kind:$snapshot" in
    "forward-governance:$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT"|\
    "forward-qmt:$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT")
      local snapshot_sha="$ACTIVATION_GOVERNANCE_NEW_SHA"
      if [ "$snapshot_kind" = forward-qmt ]; then
        snapshot_sha="$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SHA"
      fi
      if [ "$action:$partial" = verify:partial ]; then
        activation_snapshot_task_seal_valid "$snapshot" "$snapshot_sha" || return 1
      elif ! activation_snapshot_validate_governance_new; then
        GOVERNANCE_CONTRACT_FAILURE_CODE=snapshot-seal
        return 1
      fi
      ;;
    "rollback-governance:$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT")
      if ! controlled_guard_assert_file \
          "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" 600 || \
        ! controlled_guard_assert_file \
          "$ACTIVATION_GOVERNANCE_OLD_SHA" 600 || \
        [ "$(<"$ACTIVATION_GOVERNANCE_OLD_SHA")" != \
          "$(sha256sum "$snapshot" | cut -d' ' -f1)" ]; then
        GOVERNANCE_CONTRACT_FAILURE_CODE=snapshot-seal
        return 1
      fi
      ;;
    "rollback-qmt:$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT")
      if ! controlled_guard_assert_file \
          "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" 600 || \
        ! controlled_guard_assert_file \
          "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA" 600 || \
        [ "$(<"$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA")" != \
          "$(sha256sum "$snapshot" | cut -d' ' -f1)" ]; then
        GOVERNANCE_CONTRACT_FAILURE_CODE=snapshot-seal
        return 1
      fi
      ;;
    *)
      GOVERNANCE_CONTRACT_FAILURE_CODE=snapshot-path
      return 1
      ;;
  esac
  if ! controlled_guard_assert_governance_restore_runtime "$guarded_sha"; then
    GOVERNANCE_CONTRACT_FAILURE_CODE=runtime-attestation
    return 1
  fi
  if [ -z "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" ]; then
    GOVERNANCE_CONTRACT_FAILURE_CODE=tool-presence
    return 1
  fi
  [[ "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL_SHA256" =~ ^[0-9a-f]{64}$ ]] || \
    { GOVERNANCE_CONTRACT_FAILURE_CODE=tool-digest; return 1; }
  case "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" in
    /tmp/.probiga-governance-contract.*) ;;
    *) GOVERNANCE_CONTRACT_FAILURE_CODE=tool-path; return 1 ;;
  esac
  controlled_guard_assert_file "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" 444 || \
    { GOVERNANCE_CONTRACT_FAILURE_CODE=tool-permission; return 1; }
  if [ "$(readlink -f "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL")" != \
      "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" ]; then
    GOVERNANCE_CONTRACT_FAILURE_CODE=tool-path
    return 1
  fi
  if ! tool_digest="$(sha256sum "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" | \
      cut -d' ' -f1)"; then
    GOVERNANCE_CONTRACT_FAILURE_CODE=tool-digest
    return 1
  fi
  test "$tool_digest" = "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL_SHA256" || \
    { GOVERNANCE_CONTRACT_FAILURE_CODE=tool-digest; return 1; }
  if ! adata_sha="$(/usr/bin/cat -- "$release_venv/.adata.gitsha")"; then
    GOVERNANCE_CONTRACT_FAILURE_CODE=release-metadata
    return 1
  fi
  if ! adata_tree_sha="$(/usr/bin/cat -- \
      "$release_venv/.adata.tree.sha256")"; then
    GOVERNANCE_CONTRACT_FAILURE_CODE=release-metadata
    return 1
  fi
  if ! release_tree_sha="$(/usr/bin/cat -- \
      "$release_venv/.release-tree.sha256")"; then
    GOVERNANCE_CONTRACT_FAILURE_CODE=release-metadata
    return 1
  fi
  adapter_registry_seal_sha="$(/usr/bin/cat -- \
    "$release_venv/.adapter-registry-seal.sha256")" || \
    { GOVERNANCE_CONTRACT_FAILURE_CODE=release-metadata; return 1; }
  if [[ ! "$adata_sha" =~ ^[0-9a-f]{40}$ ]] || \
    [[ ! "$adata_tree_sha" =~ ^[0-9a-f]{64}$ ]] || \
    [[ ! "$release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || \
    [[ ! "$adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]]; then
    GOVERNANCE_CONTRACT_FAILURE_CODE=release-metadata
    return 1
  fi
  adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree_sha"
  if ! service_user="$(systemctl show -p User --value probiga)"; then
    GOVERNANCE_CONTRACT_FAILURE_CODE=service-user
    return 1
  fi
  if [ -z "$service_user" ] || [ "$service_user" = root ]; then
    GOVERNANCE_CONTRACT_FAILURE_CODE=service-user
    return 1
  fi
  if ! sudo -u "$service_user" test -r \
      "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL"; then
    GOVERNANCE_CONTRACT_FAILURE_CODE=tool-readability
    return 1
  fi
  if gate_output="$(
    (
      cd "$code_root" || exit 1
      controlled_guard_run_service_gate_with_deadline "$service_user" \
      "$CONTROLLED_DATABASE_GATE_TIMEOUT" "$CONTROLLED_DATABASE_GATE_KILL_AFTER" \
        /usr/bin/env -i \
        PATH=/usr/sbin:/usr/bin:/sbin:/bin \
        PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
        PROBIGA_DEPLOYMENT_MODE=production \
        PROBIGA_EXPECTED_GIT_SHA="$guarded_sha" \
        PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$guarded_sha/component-release.json" \
        PROBIGA_BUILD_COMMIT_SHA="$guarded_sha" \
        PROBIGA_CODE_ROOT="$code_root" \
        PROBIGA_EXPECTED_ADATA_SHA="$adata_sha" \
        PROBIGA_EXPECTED_ADATA_TREE_SHA256="$adata_tree_sha" \
        PROBIGA_ADATA_SOURCE_DIR="$adata_source" \
        PROBIGA_RELEASE_TREE_SHA256="$release_tree_sha" \
        PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$adapter_registry_seal_sha" \
        PYTHONPATH="$adata_source:$code_root" \
        "$release_venv/bin/python" -P \
        "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" "$action" \
          "$snapshot_kind" "${policy_args[@]}" < "$snapshot"
    ) 2>&1
  )"; then
    local ignored_line
    while IFS= read -r ignored_line; do
      if [[ "$ignored_line" =~ ^probiga_governance_ignored_runtime_fields=[a-z_]+(,[a-z_]+)*$ ]]; then
        printf '%s\n' "$ignored_line" >&2
      fi
    done <<< "$gate_output"
    if [ "$snapshot_kind" = forward-governance ] && [ "$partial" != partial ]; then
      if ! controlled_guard_qmt_announcement_snapshot "$action" "$guarded_sha" \
          "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT"; then
        GOVERNANCE_CONTRACT_FAILURE_CODE=qmt-announcement-task
        return 1
      fi
    fi
    return 0
  fi
  local diagnostic_line
  while IFS= read -r diagnostic_line; do
    if [[ "$diagnostic_line" =~ ^probiga_governance_contract_fields=[a-z_]+(,[a-z_]+)*$ ]]; then
      printf '%s\n' "$diagnostic_line" >&2
    fi
  done <<< "$gate_output"
  case "$gate_output" in
    *"probiga_governance_contract_failure=snapshot-envelope"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=snapshot-envelope ;;
    *"probiga_governance_contract_failure=sealed-identity"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=sealed-identity ;;
    *"probiga_governance_contract_failure=contract-shape"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=contract-shape ;;
    *"probiga_governance_contract_failure=engine-schema"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=engine-schema ;;
    *"probiga_governance_contract_failure=live-count"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=live-count ;;
    *"probiga_governance_contract_failure=live-id"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=live-id ;;
    *"probiga_governance_contract_failure=live-identity"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=live-identity ;;
    *"probiga_governance_contract_failure=projection"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=projection ;;
    *"probiga_governance_contract_failure=update-rowcount"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=update-rowcount ;;
    *"probiga_governance_contract_failure=volatile-drift"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=volatile-drift ;;
    *"probiga_governance_contract_failure=writer-fence"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=writer-fence ;;
    *"probiga_governance_contract_failure=database-runtime"*)
      GOVERNANCE_CONTRACT_FAILURE_CODE=database-runtime ;;
    *) GOVERNANCE_CONTRACT_FAILURE_CODE=runner ;;
  esac
  return 1
}
controlled_guard_restore_scheduler_task_plan() {
  local guarded_sha="$1"
  local artifact_dir="$RELEASE_ARTIFACT_ROOT/$guarded_sha"
  local code_root="$CODE_RELEASE_ROOT/$guarded_sha"
  local python_path="$RELEASE_VENV_ROOT/$guarded_sha/bin/python"
  local helper="$code_root/tools/scheduler_task_release.py"
  local bootstrap_python=/usr/bin/python3.14
  local previous_sha plan before service_user
  local adata_sha adata_tree adata_source
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  previous_sha="$(activation_snapshot_old_release "$guarded_sha")" || return 1
  [[ "$previous_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  plan="$artifact_dir/scheduler-task-release-$previous_sha.json"
  before="$artifact_dir/scheduler-task-before-$previous_sha.json"
  # No before-image means this release never acquired authority to change this task scope.
  if [ ! -e "$before" ] && [ ! -L "$before" ]; then return 0; fi
  controlled_guard_assert_file "$plan" 600 || return 1
  controlled_guard_assert_file "$before" 600 || return 1
  test -d "$code_root" && test ! -L "$code_root" || return 1
  test "$(git -C "$code_root" rev-parse HEAD)" = "$guarded_sha" || return 1
  test -x "$bootstrap_python" && test -x "$python_path" || return 1
  test -f "$helper" && test ! -L "$helper" || return 1
  adata_sha="$(<"$RELEASE_VENV_ROOT/$guarded_sha/.adata.gitsha")" || return 1
  adata_tree="$(<"$RELEASE_VENV_ROOT/$guarded_sha/.adata.tree.sha256")" || return 1
  adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree"
  service_user="$(systemctl show -p User --value probiga)" || return 1
  test -n "$service_user" && test "$service_user" != root || return 1
  "$bootstrap_python" -I "$helper" bundle --plan "$plan" --before "$before" | \
    controlled_guard_run_service_gate_with_deadline "$service_user" 90s 5s \
    /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
    PROBIGA_DEPLOYMENT_MODE=production PROBIGA_EXPECTED_GIT_SHA="$guarded_sha" \
    PROBIGA_BUILD_COMMIT_SHA="$guarded_sha" PROBIGA_CODE_ROOT="$code_root" \
    "PYTHONPATH=$adata_source:$code_root" "$python_path" -P "$helper" restore
}
controlled_guard_restore_and_verify_governance_snapshot() {
  # Most rollback attempts fail before the scheduler row is changed.  Prove
  # that case first and avoid unnecessary database writes.  A mismatch falls
  # through to the exact restore, whose own failure remains visible.
  local qmt_snapshot="$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT"
  test "$2" = "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" || return 1
  controlled_guard_restore_scheduler_task_plan "$1" || return 1
  if controlled_guard_governance_contract_snapshot verify "$1" "$2" \
      rollback-governance \
      >/dev/null 2>&1 && \
    controlled_guard_governance_contract_snapshot verify "$1" \
      "$qmt_snapshot" rollback-qmt >/dev/null 2>&1; then
    return 0
  fi
  controlled_guard_governance_contract_snapshot restore "$1" "$2" \
    rollback-governance || return 1
  controlled_guard_governance_contract_snapshot verify "$1" "$2" \
    rollback-governance || return 1
  controlled_guard_governance_contract_snapshot restore "$1" \
    "$qmt_snapshot" rollback-qmt || return 1
  controlled_guard_governance_contract_snapshot verify "$1" \
    "$qmt_snapshot" rollback-qmt || return 1
  return 0
}
controlled_guard_assert_immutable_venv_tree() {
  local bootstrap_entry=/usr/bin/python3.14
  local expected_owner=root
  local expected_owner_group=root:root
  local tree_root="$1"
  local trusted_bootstrap_python
  local unsafe_path
  test -d "$tree_root" || return 1
  test ! -L "$tree_root" || return 1
  test -x "$bootstrap_entry" || return 1
  test "$(stat -c '%U:%G' "$bootstrap_entry")" = \
    "$expected_owner_group" || return 1
  trusted_bootstrap_python="$(readlink -f -- "$bootstrap_entry")" || return 1
  test -n "$trusted_bootstrap_python" || return 1
  unsafe_path="$(find -P "$tree_root" -xdev ! -user "$expected_owner" \
    -print -quit)" || return 1
  test -z "$unsafe_path" || return 1
  # Symlink permission bits are conventionally 0777 and do not make their
  # targets writable.  Check write bits only on concrete nodes, then validate
  # every root-owned link and its resolved target separately.
  unsafe_path="$(find -P "$tree_root" -xdev ! -type l -perm /022 \
    -print -quit)" || return 1
  test -z "$unsafe_path" || return 1
  VENV_TREE_ROOT="$tree_root" find -P "$tree_root" -xdev -type l \
    -exec /usr/bin/env -i \
      PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      VENV_BOOTSTRAP_ENTRY="$bootstrap_entry" \
      VENV_EXPECTED_OWNER_GROUP="$expected_owner_group" \
      VENV_TREE_ROOT="$tree_root" \
      VENV_TRUSTED_BOOTSTRAP_PYTHON="$trusted_bootstrap_python" \
      /usr/bin/bash --noprofile --norc -c '
        set -u
        for link_path in "$@"; do
          test -L "$link_path" || exit 1
          test "$(stat -c "%U:%G" "$link_path")" = \
            "$VENV_EXPECTED_OWNER_GROUP" || exit 1
          raw_target="$(readlink -- "$link_path")" || exit 1
          test -n "$raw_target" || exit 1
          case "$raw_target" in
            /*)
              case "$raw_target" in
                "$VENV_BOOTSTRAP_ENTRY"|"$VENV_TRUSTED_BOOTSTRAP_PYTHON") ;;
                *) exit 1 ;;
              esac
              ;;
            *)
              lexical_target="$(/usr/bin/realpath -ms -- \
                "$(dirname -- "$link_path")/$raw_target")" || exit 1
              case "$lexical_target" in
                "$VENV_TREE_ROOT"|"$VENV_TREE_ROOT"/*) ;;
                *) exit 1 ;;
              esac
              ;;
          esac
          resolved="$(readlink -f -- "$link_path")" || exit 1
          test -e "$resolved" || exit 1
          case "$resolved" in
            "$VENV_TREE_ROOT"|"$VENV_TREE_ROOT"/*) ;;
            "$VENV_TRUSTED_BOOTSTRAP_PYTHON")
              trusted_path="$resolved"
              while :; do
                test ! -L "$trusted_path" || exit 1
                test "$(stat -c "%U:%G" "$trusted_path")" = \
                  "$VENV_EXPECTED_OWNER_GROUP" || exit 1
                trusted_mode="$(stat -c "%a" "$trusted_path")" || exit 1
                test $((8#$trusted_mode & 8#022)) -eq 0 || exit 1
                test "$trusted_path" != / || break
                trusted_path="$(dirname "$trusted_path")" || exit 1
              done
              ;;
            *) exit 1 ;;
          esac
        done
      ' _ {} + || return 1
  return 0
}
controlled_guard_assert_recovery_code_tree_clean() {
  local code_root="$1"
  local expected_release="$2"
  local expected_source_tree_sha
  local manifest_path="$code_root/probiga.release.json"
  local tree_oid
  local -a untracked_paths=()
  # Older Windows-prepared releases can differ from their Git tree only by a
  # terminal CR byte.  Recovery may trust that exact semantic equivalence,
  # while still rejecting staged changes and every other worktree byte
  # difference.  The broker intentionally creates one root-owned, read-only
  # release manifest after checking out Git; it is the only permitted
  # untracked path and its complete identity is revalidated below.
  [[ "$expected_release" =~ ^[0-9a-f]{40}$ ]] || return 1
  test "$(git -C "$code_root" rev-parse HEAD)" = "$expected_release" || \
    return 1
  tree_oid="$(git -C "$code_root" rev-parse "${expected_release}^{tree}")" || \
    return 1
  [[ "$tree_oid" =~ ^[0-9a-f]{40,64}$ ]] || return 1
  expected_source_tree_sha="$(printf \
    '{"kind":"git-tree","tree":"%s"}' "$tree_oid" | \
    sha256sum | cut -d' ' -f1)" || return 1
  [[ "$expected_source_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  mapfile -d '' -t untracked_paths < <(
    git -C "$code_root" ls-files --others --exclude-standard -z
  ) || return 1
  test "${#untracked_paths[@]}" -eq 1 || return 1
  test "${untracked_paths[0]}" = probiga.release.json || return 1
  git -C "$code_root" diff --no-ext-diff --cached --quiet || return 1
  git -C "$code_root" diff --no-ext-diff --ignore-cr-at-eol --quiet || return 1
  controlled_guard_assert_file "$manifest_path" 444 || return 1
  /usr/bin/python3.14 -I - "$manifest_path" "$expected_release" \
    "$expected_source_tree_sha" <<'PY' || return 1
import datetime
import hashlib
import json
import re
import sys

manifest_path, expected_release, expected_tree = sys.argv[1:]


def reject_duplicate_keys(pairs):
    payload = dict()
    for key, value in pairs:
        if key in payload:
            raise ValueError("duplicate key")
        payload[key] = value
    return payload


with open(manifest_path, "r", encoding="utf-8") as handle:
    payload = json.load(
        handle,
        object_pairs_hook=reject_duplicate_keys,
        parse_constant=lambda _value: (_ for _ in ()).throw(
            ValueError("non-finite value")
        ),
    )
required_fields = frozenset((
    "schema",
    "release_id",
    "source_tree_hash",
    "migration_version",
    "built_at",
    "artifact_hash",
    "manifest_sha256",
))
if not isinstance(payload, dict) or set(payload) != required_fields:
    raise SystemExit(1)
if any(type(payload[field]) is not str for field in required_fields):
    raise SystemExit(1)
if payload["schema"] != "probiga.release-manifest.v1":
    raise SystemExit(1)
if payload["release_id"] != expected_release:
    raise SystemExit(1)
if payload["source_tree_hash"] != expected_tree:
    raise SystemExit(1)
if re.fullmatch(r"[0-9a-f]{64}", payload["artifact_hash"]) is None:
    raise SystemExit(1)
if not payload["migration_version"] or len(payload["migration_version"]) > 128:
    raise SystemExit(1)
try:
    built_at = datetime.datetime.fromisoformat(
        payload["built_at"].replace("Z", "+00:00")
    )
except ValueError:
    raise SystemExit(1)
if built_at.tzinfo is None:
    raise SystemExit(1)
core = dict(
    (key, value)
    for key, value in payload.items()
    if key != "manifest_sha256"
)
seal = hashlib.sha256(
    json.dumps(
        core,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
).hexdigest()
if payload["manifest_sha256"] != seal:
    raise SystemExit(1)
PY
  return 0
}
controlled_guard_assert_governance_restore_runtime() {
  local guarded_sha="$1"
  local code_root="$CODE_RELEASE_ROOT/$guarded_sha"
  local release_venv="$RELEASE_VENV_ROOT/$guarded_sha"
  local release_venv_target
  local service_user
  local adata_sha
  local adata_tree_sha
  local adata_source
  local release_tree_sha
  local adapter_registry_seal_sha
  local -a release_identity_lines=()
  V2_RECOVERY_STEP=rollback-validate-forward-snapshot
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  activation_snapshot_validate "$guarded_sha" >/dev/null || return 1
  mapfile -t release_identity_lines < "$ACTIVATION_RELEASE_IDENTITY" || return 1
  test "${#release_identity_lines[@]}" -eq 5 || return 1
  release_tree_sha="${release_identity_lines[3]#release_tree_sha256=}" || return 1
  adapter_registry_seal_sha="${release_identity_lines[4]#adapter_registry_seal_sha256=}" || \
    return 1
  test "${release_identity_lines[3]}" = \
    "release_tree_sha256=$release_tree_sha" || return 1
  test "${release_identity_lines[4]}" = \
    "adapter_registry_seal_sha256=$adapter_registry_seal_sha" || return 1
  [[ "$release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  [[ "$adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  V2_RECOVERY_STEP=rollback-validate-forward-code-path
  test -d "$code_root" || return 1
  test ! -L "$code_root" || return 1
  test "$(readlink -f "$code_root")" = "$code_root" || return 1
  V2_RECOVERY_STEP=rollback-validate-forward-code-owner
  test "$(stat -c '%U:%G' "$code_root")" = root:root || return 1
  test -z "$(find -P "$code_root" -xdev \
    \( ! -user root -o -perm /022 \) -print -quit)" || return 1
  V2_RECOVERY_STEP=rollback-validate-forward-code-git-identity
  test "$(git -C "$code_root" rev-parse HEAD)" = "$guarded_sha" || return 1
  V2_RECOVERY_STEP=rollback-validate-forward-code-git-clean
  controlled_guard_assert_recovery_code_tree_clean \
    "$code_root" "$guarded_sha" || return 1
  V2_RECOVERY_STEP=rollback-validate-forward-code-tools
  controlled_guard_assert_file \
    "$code_root/tools/add_strategy_governance_task.py" 444 || return 1
  controlled_guard_assert_file \
    "$code_root/tools/add_qmt_announcement_task.py" 444 || return 1
  V2_RECOVERY_STEP=rollback-validate-forward-venv-identity
  test -L "$release_venv" || return 1
  test -x "$release_venv/bin/python" || return 1
  test "$(<"$release_venv/.probiga.gitsha")" = "$guarded_sha" || return 1
  test "$(<"$release_venv/.release-tree.sha256")" = \
    "$release_tree_sha" || return 1
  test "$(<"$release_venv/.adapter-registry-seal.sha256")" = \
    "$adapter_registry_seal_sha" || return 1
  release_venv_target="$(readlink -f "$release_venv")" || return 1
  case "$release_venv_target" in
    "$RELEASE_VENV_ROOT"/build-*) ;;
    *) return 1 ;;
  esac
  test "$(dirname "$release_venv_target")" = "$RELEASE_VENV_ROOT" || return 1
  test "$(stat -c '%U' "$release_venv_target")" = root || return 1
  V2_RECOVERY_STEP=rollback-validate-forward-venv-tree
  controlled_guard_assert_immutable_venv_tree "$release_venv_target" || return 1
  adata_sha="$(<"$release_venv/.adata.gitsha")" || return 1
  adata_tree_sha="$(<"$release_venv/.adata.tree.sha256")" || return 1
  [[ "$adata_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$adata_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  V2_RECOVERY_STEP=rollback-validate-forward-adata
  adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree_sha"
  test -d "$adata_source" || return 1
  test ! -L "$adata_source" || return 1
  test "$(readlink -f "$adata_source")" = "$adata_source" || return 1
  test "$(stat -c '%U:%G' "$adata_source")" = root:root || return 1
  test "$(<"$adata_source/.probiga-adata.gitsha")" = "$adata_sha" || return 1
  test "$(<"$adata_source/.probiga-adata.tree.sha256")" = \
    "$adata_tree_sha" || return 1
  test -z "$(find -P "$adata_source" -xdev \
    \( ! -user root -o -perm /022 \) -print -quit)" || return 1
  V2_RECOVERY_STEP=rollback-validate-forward-service-access
  service_user="$(systemctl show -p User --value probiga)" || return 1
  if [ -z "$service_user" ]; then
    echo "recovery service access violation reason=empty_service_user" >&2
    return 1
  fi
  if [ "$service_user" = root ]; then
    echo "recovery service access violation reason=root_service_user" >&2
    return 1
  fi
  if sudo -u "$service_user" test -w "$code_root"; then
    echo "recovery service access violation path=code_root user=$service_user" >&2
    namei -l "$code_root" >&2 || true
    return 1
  fi
  if sudo -u "$service_user" test -w "$release_venv_target"; then
    echo "recovery service access violation path=release_venv user=$service_user" >&2
    namei -l "$release_venv_target" >&2 || true
    return 1
  fi
  if sudo -u "$service_user" test -w "$adata_source"; then
    echo "recovery service access violation path=adata_source user=$service_user" >&2
    namei -l "$adata_source" >&2 || true
    return 1
  fi
  echo "recovery service access verified user=$service_user" >&2
  return 0
}
controlled_guard_capture_current_governance_snapshot() {
  local guarded_sha="$1"
  local old_runtime_sha="$2"
  local rollback_verification_action="${3:-verify}"
  local code_root="$CODE_RELEASE_ROOT/$guarded_sha"
  local release_venv="$RELEASE_VENV_ROOT/$old_runtime_sha"
  local release_venv_target
  local service_user
  local adata_sha
  local adata_tree_sha
  local adata_source
  local release_tree_sha
  local adapter_registry_seal_sha
  local runtime_release_tree_sha
  local runtime_adapter_registry_seal_sha
  local tool_digest
  local -a release_identity_lines=()
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$old_runtime_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  test "$old_runtime_sha" != "$guarded_sha" || return 1
  case "$rollback_verification_action" in
    verify|verify-stable) ;;
    *) return 1 ;;
  esac
  activation_snapshot_validate "$guarded_sha" >/dev/null || return 1
  test "$(activation_snapshot_old_release "$guarded_sha")" = \
    "$old_runtime_sha" || return 1
  mapfile -t release_identity_lines < "$ACTIVATION_RELEASE_IDENTITY" || return 1
  test "${#release_identity_lines[@]}" -eq 5 || return 1
  case "${release_identity_lines[3]}" in
    release_tree_sha256=*)
      release_tree_sha="${release_identity_lines[3]#release_tree_sha256=}"
      ;;
    *) return 1 ;;
  esac
  case "${release_identity_lines[4]}" in
    adapter_registry_seal_sha256=*)
      adapter_registry_seal_sha="${release_identity_lines[4]#adapter_registry_seal_sha256=}"
      ;;
    *) return 1 ;;
  esac
  [[ "$release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  [[ "$adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  controlled_guard_assert_file "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" 600 || \
    return 1
  controlled_guard_assert_file "$ACTIVATION_GOVERNANCE_OLD_SHA" 600 || \
    return 1
  test "$(<"$ACTIVATION_GOVERNANCE_OLD_SHA")" = \
    "$(sha256sum "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" | cut -d' ' -f1)" || \
    return 1
  controlled_guard_assert_file \
    "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" 600 || return 1
  controlled_guard_assert_file \
    "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA" 600 || return 1
  test "$(<"$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA")" = \
    "$(sha256sum "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" | \
      cut -d' ' -f1)" || return 1
  test -d "$code_root" || return 1
  test ! -L "$code_root" || return 1
  test "$(readlink -f "$code_root")" = "$code_root" || return 1
  test "$(stat -c '%U:%G' "$code_root")" = root:root || return 1
  test -z "$(find -P "$code_root" -xdev \
    \( ! -user root -o -perm /022 \) -print -quit)" || return 1
  test "$(git -C "$code_root" rev-parse HEAD)" = "$guarded_sha" || return 1
  controlled_guard_assert_recovery_code_tree_clean \
    "$code_root" "$guarded_sha" || return 1
  test -L "$release_venv" || return 1
  test -x "$release_venv/bin/python" || return 1
  test "$(<"$release_venv/.probiga.gitsha")" = "$old_runtime_sha" || return 1
  adata_sha="$(<"$release_venv/.adata.gitsha")" || return 1
  adata_tree_sha="$(<"$release_venv/.adata.tree.sha256")" || return 1
  [[ "$adata_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$adata_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  # The sealed old runtime may predate the paired tree/adapter attestations.
  # If either marker exists, both must be regular, non-symlink, valid markers;
  # a legacy runtime is accepted only when both are completely absent.
  if [ -e "$release_venv/.release-tree.sha256" ] || \
    [ -L "$release_venv/.release-tree.sha256" ] || \
    [ -e "$release_venv/.adapter-registry-seal.sha256" ] || \
    [ -L "$release_venv/.adapter-registry-seal.sha256" ]; then
    test -f "$release_venv/.release-tree.sha256" || return 1
    test ! -L "$release_venv/.release-tree.sha256" || return 1
    test -f "$release_venv/.adapter-registry-seal.sha256" || return 1
    test ! -L "$release_venv/.adapter-registry-seal.sha256" || return 1
    runtime_release_tree_sha="$(/usr/bin/cat -- \
      "$release_venv/.release-tree.sha256")" || return 1
    runtime_adapter_registry_seal_sha="$(/usr/bin/cat -- \
      "$release_venv/.adapter-registry-seal.sha256")" || return 1
    [[ "$runtime_release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    [[ "$runtime_adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  fi
  adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree_sha"
  test -d "$adata_source" || return 1
  test ! -L "$adata_source" || return 1
  service_user="$(systemctl show -p User --value probiga)" || return 1
  test -n "$service_user" || return 1
  test "$service_user" != root || return 1
  sudo -u "$service_user" test ! -w "$code_root" || return 1
  release_venv_target="$(readlink -f "$release_venv")" || return 1
  case "$release_venv_target" in
    "$RELEASE_VENV_ROOT"/build-*) ;;
    *) return 1 ;;
  esac
  test "$(dirname "$release_venv_target")" = "$RELEASE_VENV_ROOT" || return 1
  test "$(stat -c '%U' "$release_venv_target")" = root || return 1
  controlled_guard_assert_immutable_venv_tree "$release_venv_target" || return 1
  sudo -u "$service_user" test ! -w "$release_venv_target" || return 1
  test "$(readlink -f "$adata_source")" = "$adata_source" || return 1
  test "$(stat -c '%U' "$adata_source")" = root || return 1
  test "$(<"$adata_source/.probiga-adata.gitsha")" = "$adata_sha" || return 1
  test "$(<"$adata_source/.probiga-adata.tree.sha256")" = \
    "$adata_tree_sha" || return 1
  test -z "$(find -P "$adata_source" -xdev \
    \( ! -user root -o -perm /022 \) -print -quit)" || return 1
  sudo -u "$service_user" test ! -w "$adata_source" || return 1
  test -n "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" || return 1
  [[ "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL_SHA256" =~ ^[0-9a-f]{64}$ ]] || \
    return 1
  case "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" in
    /tmp/.probiga-governance-contract.*) ;;
    *) return 1 ;;
  esac
  controlled_guard_assert_file "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" 444 || \
    return 1
  test "$(readlink -f "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL")" = \
    "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" || return 1
  tool_digest="$(sha256sum "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" | \
    cut -d' ' -f1)" || return 1
  test "$tool_digest" = "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL_SHA256" || \
    return 1
  sudo -u "$service_user" test -r \
    "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" || return 1
  # The old runtime interpreter is still the only guaranteed executable after
  # a failed cutover, but verification logic comes from the authenticated
  # incoming release.  It compares only the sealed OLD projection, allowing
  # additive live columns while preserving the old runtime trust boundary.
  (
    cd "$code_root" || exit 1
    controlled_guard_run_service_gate_with_deadline "$service_user" \
      "$CONTROLLED_DATABASE_GATE_TIMEOUT" "$CONTROLLED_DATABASE_GATE_KILL_AFTER" \
      /usr/bin/env -i \
      PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production \
      PROBIGA_EXPECTED_GIT_SHA="$guarded_sha" \
      PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$guarded_sha/component-release.json" \
      PROBIGA_BUILD_COMMIT_SHA="$guarded_sha" \
      PROBIGA_CODE_ROOT="$code_root" \
      PROBIGA_EXPECTED_ADATA_SHA="$adata_sha" \
      PROBIGA_EXPECTED_ADATA_TREE_SHA256="$adata_tree_sha" \
      PROBIGA_ADATA_SOURCE_DIR="$adata_source" \
      PROBIGA_RELEASE_TREE_SHA256="$release_tree_sha" \
      PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$adapter_registry_seal_sha" \
      PYTHONPATH="$adata_source:$code_root" \
      "$release_venv/bin/python" -P \
      "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" \
        "$rollback_verification_action" rollback-governance \
      < "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT"
  ) >/dev/null 2>&1 || return 1
  (
    cd "$code_root" || exit 1
    controlled_guard_run_service_gate_with_deadline "$service_user" \
      "$CONTROLLED_DATABASE_GATE_TIMEOUT" "$CONTROLLED_DATABASE_GATE_KILL_AFTER" \
      /usr/bin/env -i \
      PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production \
      PROBIGA_EXPECTED_GIT_SHA="$guarded_sha" \
      PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$guarded_sha/component-release.json" \
      PROBIGA_BUILD_COMMIT_SHA="$guarded_sha" \
      PROBIGA_CODE_ROOT="$code_root" \
      PROBIGA_EXPECTED_ADATA_SHA="$adata_sha" \
      PROBIGA_EXPECTED_ADATA_TREE_SHA256="$adata_tree_sha" \
      PROBIGA_ADATA_SOURCE_DIR="$adata_source" \
      PROBIGA_RELEASE_TREE_SHA256="$release_tree_sha" \
      PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$adapter_registry_seal_sha" \
      PYTHONPATH="$adata_source:$code_root" \
      "$release_venv/bin/python" -P \
      "$CONTROLLED_GOVERNANCE_CONTRACT_TOOL" \
        "$rollback_verification_action" rollback-qmt \
      < "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT"
  ) >/dev/null 2>&1 || return 1
  return 0
}
controlled_guard_restore_and_finalize() {
  local ai_service_active ai_service_load ai_service_unit_file
  local ai_service_record="$4"
  local ai_timer_active ai_timer_load ai_timer_unit_file
  local ai_timer_record="$5"
  local guarded_sha="$1"
  local governance_runtime="${6:-controlled}"
  local main_active main_load main_unit_file
  local main_record="$2"
  local scheduler_active scheduler_load scheduler_unit_file
  local scheduler_record="$3"
  local old_runtime_sha="$guarded_sha"
  local restore_verification_mode=full
  local safe_ai_service_record="$ai_service_record"
  local safe_ai_timer_record="$ai_timer_record"
  local safe_main_record="$main_record"
  local safe_scheduler_record="$scheduler_record"
  case "$governance_runtime" in
    controlled) ;;
    prepared)
      test "$DEPLOY_OPERATION" = deploy || return 1
      test "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 || return 1
      test "$guarded_sha" = "$EXPECTED_SHA" || return 1
      ;;
    *) return 1 ;;
  esac
  controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  if [ -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" ] || \
    [ -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" ]; then
    old_runtime_sha="$(activation_snapshot_old_release "$guarded_sha")" || \
      return 1
    activation_snapshot_restore_old_set "$guarded_sha" || return 1
    systemctl daemon-reload || return 1
    activation_snapshot_assert_old_set "$guarded_sha" || return 1
    case "$governance_runtime" in
      controlled)
        controlled_guard_restore_and_verify_governance_snapshot "$guarded_sha" \
          "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" || return 1
        ;;
      prepared)
        # The same-process rollback restored and cross-runtime verified this
        # state before the guard was removed.  Once old writers are running,
        # any drift must re-fence rather than trigger another database write.
        controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
          "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" \
          rollback-governance || return 1
        controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
          "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" \
          rollback-qmt || return 1
        ;;
    esac
  fi
  IFS=, read -r main_load main_active main_unit_file <<< "$main_record" || \
    return 1
  IFS=, read -r scheduler_load scheduler_active scheduler_unit_file \
    <<< "$scheduler_record" || return 1
  IFS=, read -r ai_service_load ai_service_active ai_service_unit_file \
    <<< "$ai_service_record" || return 1
  IFS=, read -r ai_timer_load ai_timer_active ai_timer_unit_file \
    <<< "$ai_timer_record" || return 1
  if [ "$DEPLOY_OPERATION" = recover-database-guard ] && \
    { [ ! -d "$CODE_RELEASE_ROOT/$old_runtime_sha" ] || \
      [ ! -L "$RELEASE_VENV_ROOT/$old_runtime_sha" ] || \
      [ ! -x "$RELEASE_VENV_ROOT/$old_runtime_sha/bin/python" ]; }; then
    test "$main_load" = loaded || return 1
    safe_main_record=loaded,inactive,disabled
    case "$scheduler_load" in
      loaded) safe_scheduler_record=loaded,inactive,disabled ;;
      not-found) safe_scheduler_record=not-found,not-found,not-found ;;
      *) return 1 ;;
    esac
    case "$ai_service_load:$ai_service_unit_file" in
      loaded:enabled|loaded:disabled)
        safe_ai_service_record=loaded,inactive,disabled
        ;;
      loaded:static)
        safe_ai_service_record=loaded,inactive,static
        ;;
      not-found:not-found)
        safe_ai_service_record=not-found,not-found,not-found
        ;;
      *) return 1 ;;
    esac
    case "$ai_timer_load" in
      loaded)
        safe_ai_timer_record=loaded,inactive,disabled
        ;;
      not-found)
        safe_ai_timer_record=not-found,not-found,not-found
        ;;
      *) return 1 ;;
    esac
    restore_verification_mode=rollback-only
    echo "old-runtime-missing-safe-fence main=$safe_main_record scheduler=$safe_scheduler_record ai_service=$safe_ai_service_record ai_timer=$safe_ai_timer_record" >&2
  fi
  if ! controlled_guard_restore_previous_writer_states "$safe_main_record" \
      "$safe_scheduler_record" "$safe_ai_service_record" \
      "$safe_ai_timer_record" || \
    ! controlled_guard_verify_restored_runtime "$safe_main_record" \
      "$safe_scheduler_record" "$old_runtime_sha" "$safe_ai_service_record" \
      "$safe_ai_timer_record" "$restore_verification_mode"; then
    controlled_guard_refence_after_restore_failure \
      "$guarded_sha" "$main_record" "$scheduler_record" \
      "$ai_service_record" "$ai_timer_record" || true
    return 1
  fi
  if [ -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" ] || \
    [ -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" ]; then
    activation_snapshot_set_phase "$guarded_sha" old-runtime-verified || \
      return 1
  fi
  if ! rm -f -- "$DATABASE_WRITER_RESTORE_FILE" || \
    ! sync -f "$DATABASE_WRITER_GUARD_DIR" || \
    [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    # old-runtime-verified is the durable rollback commit.  A cleanup-only
    # failure must leave the already verified old writers online so the next
    # invocation can revalidate and finish the journal without another outage.
    return 1
  fi
  return 0
}
activation_snapshot_allows_missing_guard_for_recovery() {
  case "$1" in
    prepared|runtime-units-installed|restoring-old|old-set-restored|\
    old-runtime-verified) return 0 ;;
    *) return 1 ;;
  esac
}
controlled_v2_keep_no_receipt_evidence() {
  local guarded_sha="$1"
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  case "$DEPLOY_OPERATION:$DEPLOY_ARTIFACT_MODE" in
    recover-database-guard:static-wheel-lock-v2)
      return 0
      ;;
    deploy:ci-resolved-freeze-v1)
      test "$EXPECTED_SHA" = "$guarded_sha" || return 1
      V2_FORWARD_PRESERVED_NO_RECEIPT_SHA="$guarded_sha"
      return 0
      ;;
    *) return 1 ;;
  esac
}
controlled_v2_assert_preserved_no_receipt_transaction() {
  local ai_service_record
  local ai_timer_record
  local expected_sha="$1"
  local guarded_sha
  local main_record
  local phase
  local scheduler_record
  local -a state_lines=()
  [[ "$expected_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  guarded_sha="$(activation_snapshot_recorded_release)" || return 1
  test "$guarded_sha" = "$expected_sha" || return 1
  phase="$(activation_snapshot_phase)" || return 1
  test "$phase" = new-runtime-preserved-no-receipt || return 1
  activation_snapshot_validate "$guarded_sha" >/dev/null || return 1
  activation_snapshot_validate_new "$guarded_sha" || return 1
  activation_snapshot_validate_governance_new || return 1
  activation_snapshot_assert_pending_receipt_absent || return 1
  activation_snapshot_assert_new_set "$guarded_sha" || return 1
  test ! -e "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
  controlled_guard_assert_file "$ACTIVATION_UNIT_SNAPSHOT_STATE" 600 || \
    return 1
  mapfile -t state_lines < "$ACTIVATION_UNIT_SNAPSHOT_STATE" || return 1
  test "${#state_lines[@]}" -eq 6 || return 1
  test "${state_lines[0]}" = probiga.database-writer-restore.v1 || return 1
  test "${state_lines[1]}" = "release=$guarded_sha" || return 1
  case "${state_lines[2]}" in
    main_unit=*) main_record="${state_lines[2]#main_unit=}" ;;
    *) return 1 ;;
  esac
  case "${state_lines[3]}" in
    scheduler_unit=*) scheduler_record="${state_lines[3]#scheduler_unit=}" ;;
    *) return 1 ;;
  esac
  case "${state_lines[4]}" in
    ai_service_unit=*) ai_service_record="${state_lines[4]#ai_service_unit=}" ;;
    *) return 1 ;;
  esac
  case "${state_lines[5]}" in
    ai_timer_unit=*) ai_timer_record="${state_lines[5]#ai_timer_unit=}" ;;
    *) return 1 ;;
  esac
  controlled_guard_assert_state_record main "$main_record" || return 1
  controlled_guard_assert_state_record scheduler "$scheduler_record" || \
    return 1
  controlled_guard_assert_state_record ai-service "$ai_service_record" || \
    return 1
  controlled_guard_assert_state_record ai-timer "$ai_timer_record" || return 1
  controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  V2_FORWARD_PRESERVED_MAIN_RECORD="$main_record"
  V2_FORWARD_PRESERVED_SCHEDULER_RECORD="$scheduler_record"
  V2_FORWARD_PRESERVED_AI_SERVICE_RECORD="$ai_service_record"
  V2_FORWARD_PRESERVED_AI_TIMER_RECORD="$ai_timer_record"
  return 0
}
controlled_v2_forward_preserve_no_receipt_recovery() {
  local guarded_sha
  local continuing_windows_instance="${1:-}"
  local old_runtime_sha
  local phase
  local main_record
  local scheduler_record
  local forward_main_record
  local forward_scheduler_record=loaded,active,enabled
  local fenced_main_record=loaded,inactive,disabled
  local fenced_scheduler_record=loaded,inactive,disabled
  local fenced_ai_service_record
  local fenced_ai_timer_record
  local ai_service_load ai_service_active ai_service_unit_file
  local ai_timer_load ai_timer_active ai_timer_unit_file
  local ai_service_record
  local ai_timer_record
  local main_load main_active main_unit_file
  local scheduler_load scheduler_active scheduler_unit_file
  local fence_status=0
  local governance_failure_code=""
  local governance_trade_date=""
  local cutover_deadline_epoch=""
  local runtime_failure_code=""
  local -a state_lines=()
  RESTORED_RUNTIME_GOVERNANCE_TRADE_DATE=""
  RESTORED_RUNTIME_GOVERNANCE_CUTOVER_EPOCH=""
  V2_RECOVERY_STEP=forward-validate-request
  case "$DEPLOY_OPERATION:$DEPLOY_ARTIFACT_MODE" in
    deploy:ci-resolved-freeze-v1|deploy:static-wheel-lock-v2)
      [[ "$EXPECTED_SHA" =~ ^[0-9a-f]{40}$ ]] || return 1
      ;;
    recover-database-guard:static-wheel-lock-v2) ;;
    *) return 1 ;;
  esac
  V2_RECOVERY_STEP=forward-validate-transaction
  guarded_sha="$(activation_snapshot_recorded_release)" || return 1
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  old_runtime_sha="$(activation_snapshot_old_release "$guarded_sha")" || \
    return 1
  [[ "$old_runtime_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  test "$old_runtime_sha" != "$guarded_sha" || return 1
  phase="$(activation_snapshot_phase)" || return 1
  case "$phase" in
    runtime-units-installed|restoring-old|old-set-restored|restoring-new-no-receipt|\
    new-runtime-preserved-no-receipt) ;;
    *) return 1 ;;
  esac
  if [ "$phase" = old-set-restored ] && [ -z "$continuing_windows_instance" ]; then
    return 1
  fi
  activation_snapshot_validate_new "$guarded_sha" || return 1
  activation_snapshot_validate_governance_new || return 1
  activation_snapshot_assert_pending_receipt_absent || return 1
  controlled_guard_assert_governance_restore_runtime "$guarded_sha" || return 1
  controlled_guard_assert_directory || return 1
  controlled_guard_assert_file "$ACTIVATION_UNIT_SNAPSHOT_STATE" 600 || \
    return 1
  mapfile -t state_lines < "$ACTIVATION_UNIT_SNAPSHOT_STATE" || return 1
  test "${#state_lines[@]}" -eq 6 || return 1
  test "${state_lines[0]}" = probiga.database-writer-restore.v1 || return 1
  test "${state_lines[1]}" = "release=$guarded_sha" || return 1
  case "${state_lines[2]}" in
    main_unit=*) main_record="${state_lines[2]#main_unit=}" ;;
    *) return 1 ;;
  esac
  case "${state_lines[3]}" in
    scheduler_unit=*) scheduler_record="${state_lines[3]#scheduler_unit=}" ;;
    *) return 1 ;;
  esac
  case "${state_lines[4]}" in
    ai_service_unit=*) ai_service_record="${state_lines[4]#ai_service_unit=}" ;;
    *) return 1 ;;
  esac
  case "${state_lines[5]}" in
    ai_timer_unit=*) ai_timer_record="${state_lines[5]#ai_timer_unit=}" ;;
    *) return 1 ;;
  esac
  controlled_guard_assert_state_record main "$main_record" || return 1
  controlled_guard_assert_state_record scheduler "$scheduler_record" || return 1
  controlled_guard_assert_state_record ai-service "$ai_service_record" || return 1
  controlled_guard_assert_state_record ai-timer "$ai_timer_record" || return 1
  IFS=, read -r main_load main_active main_unit_file <<< "$main_record" || \
    return 1
  IFS=, read -r scheduler_load scheduler_active scheduler_unit_file \
    <<< "$scheduler_record" || return 1
  test "$main_load" = loaded || return 1
  case "$main_active" in active|inactive) ;; *) return 1 ;; esac
  case "$main_unit_file" in enabled|disabled) ;; *) return 1 ;; esac
  forward_main_record="loaded,active,$main_unit_file"
  test "$scheduler_load" = loaded || return 1
  case "$scheduler_active" in active|inactive) ;; *) return 1 ;; esac
  case "$scheduler_unit_file" in enabled|disabled) ;; *) return 1 ;; esac
  IFS=, read -r ai_service_load ai_service_active ai_service_unit_file \
    <<< "$ai_service_record" || return 1
  IFS=, read -r ai_timer_load ai_timer_active ai_timer_unit_file \
    <<< "$ai_timer_record" || return 1
  case "$ai_service_load" in
    loaded)
      case "$ai_service_unit_file" in
        static) fenced_ai_service_record=loaded,inactive,static ;;
        enabled|disabled) fenced_ai_service_record=loaded,inactive,disabled ;;
        *) return 1 ;;
      esac
      ;;
    not-found) fenced_ai_service_record=not-found,not-found,not-found ;;
    *) return 1 ;;
  esac
  case "$ai_timer_load" in
    loaded) fenced_ai_timer_record=loaded,inactive,disabled ;;
    not-found) fenced_ai_timer_record=not-found,not-found,not-found ;;
    *) return 1 ;;
  esac

  if [ "$phase" = new-runtime-preserved-no-receipt ]; then
    # This phase is the durable commit point.  Never fence or stop a runtime
    # which was already fully re-attested; only revalidate it and finish the
    # atomic journal retirement after an interrupted cleanup.
    V2_RECOVERY_STEP=forward-commit-revalidate
    test ! -e "$DATABASE_WRITER_GUARD_FILE" || return 1
    test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
    if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
      [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
      controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
        "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
        return 1
    fi
    activation_snapshot_assert_new_set "$guarded_sha" || return 1
    controlled_guard_assert_dropin_contract loaded \
      "${ai_service_record%%,*}" "${ai_timer_record%%,*}" || return 1
    controlled_guard_verify_restored_runtime "$forward_main_record" \
      "$forward_scheduler_record" "$guarded_sha" "$ai_service_record" \
      "$ai_timer_record" rollback-only || return 1
    controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
      "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" || return 1
    activation_snapshot_assert_pending_receipt_absent || return 1
    if controlled_v2_keep_no_receipt_evidence "$guarded_sha"; then
      V2_RECOVERY_STEP=forward-commit-preserve-evidence
      controlled_guard_write_restore_file "$guarded_sha" "$main_record" \
        "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
        return 1
      controlled_v2_assert_preserved_no_receipt_transaction \
        "$guarded_sha" || return 1
      echo "v2 recovery preserved runtime $guarded_sha pending authenticated receipt" \
        >&2
      V2_RECOVERY_STEP=complete
      return 0
    fi
    if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
      [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
      V2_RECOVERY_STEP=forward-commit-remove-restore
      rm -f -- "$DATABASE_WRITER_RESTORE_FILE" || return 1
      sync -f "$DATABASE_WRITER_GUARD_DIR" || return 1
      test ! -e "$DATABASE_WRITER_RESTORE_FILE" || return 1
      test ! -L "$DATABASE_WRITER_RESTORE_FILE" || return 1
    fi
    V2_RECOVERY_STEP=forward-commit-retire
    activation_snapshot_remove_new_runtime_preserved_no_receipt || return 1
    echo "v2 recovery finalized preserved runtime $guarded_sha without receipt" \
      >&2
    V2_RECOVERY_STEP=complete
    return 0
  fi

  V2_RECOVERY_STEP=forward-validate-restore-journal
  controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  if [ -e "$DATABASE_WRITER_GUARD_FILE" ] || \
    [ -L "$DATABASE_WRITER_GUARD_FILE" ]; then
    controlled_guard_assert_marker "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  else
    controlled_guard_recreate_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  fi
  V2_RECOVERY_STEP=forward-fence
  controlled_guard_install_dropins || fence_status=$?
  if [ "$fence_status" -eq 0 ]; then
    systemctl daemon-reload || fence_status=$?
  fi
  if [ "$fence_status" -eq 0 ]; then
    controlled_guard_force_all_writers_fenced "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
      fence_status=$?
  fi
  if [ "$fence_status" -eq 0 ]; then
    controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
      fence_status=$?
  fi
  if [ "$fence_status" -ne 0 ]; then
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  if [ "$phase" = runtime-units-installed ] || [ "$phase" = restoring-old ] || \
    [ "$phase" = old-set-restored ]; then
    # The sealed NEW governance pair is created only after the guarded release
    # installed, captured and verified its task contract.  Persist forward
    # intent before changing that state so an interruption can never fall back
    # to the now-incompatible OLD restore path.
    V2_RECOVERY_STEP=forward-begin-governance-restore
    if ! activation_snapshot_set_phase "$guarded_sha" \
        restoring-new-no-receipt; then
      controlled_guard_refence_after_restore_failure "$guarded_sha" \
        "$main_record" "$scheduler_record" "$ai_service_record" \
        "$ai_timer_record" || true
      return 1
    fi
  fi
  V2_RECOVERY_STEP=forward-governance-verify-current
  if ! controlled_guard_governance_contract_snapshot verify \
      "$guarded_sha" "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT"; then
    if [ -n "$continuing_windows_instance" ]; then
      echo "Runtime-only recovery refuses changed shared task snapshots" >&2
      return 1
    fi
    V2_RECOVERY_STEP=forward-governance-restore-exec
    if ! controlled_guard_governance_contract_snapshot restore \
        "$guarded_sha" "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT"; then
      governance_failure_code="${GOVERNANCE_CONTRACT_FAILURE_CODE:-unknown}"
      case "$governance_failure_code" in
        action|snapshot-path|snapshot-seal|runtime-attestation|tool-presence|\
        tool-digest|tool-path|tool-permission|release-metadata|service-user|\
        tool-readability|snapshot-envelope|sealed-identity|contract-shape|\
        engine-schema|live-count|live-id|live-identity|projection|\
        update-rowcount|volatile-drift|database-runtime|runner) ;;
        *) governance_failure_code=unknown ;;
      esac
      V2_RECOVERY_STEP="forward-governance-restore-$governance_failure_code"
      controlled_guard_refence_after_restore_failure "$guarded_sha" \
        "$main_record" "$scheduler_record" "$ai_service_record" \
        "$ai_timer_record" || true
      return 1
    fi
    V2_RECOVERY_STEP=forward-governance-verify-after-restore
    if ! controlled_guard_governance_contract_snapshot verify \
        "$guarded_sha" "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT"; then
      governance_failure_code="${GOVERNANCE_CONTRACT_FAILURE_CODE:-unknown}"
      case "$governance_failure_code" in
        action|snapshot-path|snapshot-seal|runtime-attestation|tool-presence|\
        tool-digest|tool-path|tool-permission|release-metadata|service-user|\
        tool-readability|snapshot-envelope|sealed-identity|contract-shape|\
        engine-schema|live-count|live-id|live-identity|projection|\
        update-rowcount|volatile-drift|database-runtime|runner) ;;
        *) governance_failure_code=unknown ;;
      esac
      V2_RECOVERY_STEP="forward-governance-verify-$governance_failure_code"
      controlled_guard_refence_after_restore_failure "$guarded_sha" \
        "$main_record" "$scheduler_record" "$ai_service_record" \
        "$ai_timer_record" || true
      return 1
    fi
  fi
  V2_RECOVERY_STEP=forward-governance-boundary
  if ! controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record"; then
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=forward-restore-units
  if ! activation_snapshot_restore_new_set "$guarded_sha" || \
    ! systemctl daemon-reload || \
    ! activation_snapshot_assert_new_set "$guarded_sha" || \
    ! controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record"; then
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=forward-verify-governance-fenced
  if ! controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
      "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT"; then
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=forward-verify-gates-fenced
  if ! controlled_guard_verify_restored_runtime "$fenced_main_record" \
      "$fenced_scheduler_record" "$guarded_sha" \
      "$fenced_ai_service_record" "$fenced_ai_timer_record" forward-recovery \
      recover-input-readiness; then
    runtime_failure_code="${RESTORED_RUNTIME_FAILURE_CODE:-unknown}"
    case "$runtime_failure_code" in
      runtime-identity|governance-health|governance-health-strict|\
      governance-health-probe|governance-recheck|governance-health-final|\
      governance-date-final|premarket-task-ensure) ;;
      *) runtime_failure_code=unknown ;;
    esac
    V2_RECOVERY_STEP="forward-verify-gates-fenced-$runtime_failure_code"
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  governance_trade_date="$RESTORED_RUNTIME_GOVERNANCE_TRADE_DATE"
  cutover_deadline_epoch="$RESTORED_RUNTIME_GOVERNANCE_CUTOVER_EPOCH"
  if [[ ! "$governance_trade_date" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || \
    [[ ! "$cutover_deadline_epoch" =~ ^[1-9][0-9]{9,11}$ ]] || \
    ! controlled_guard_assert_activation_deadline \
      "$cutover_deadline_epoch"; then
    V2_RECOVERY_STEP=forward-verify-cutover-result-fenced
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=forward-install-cutover-deadline-fenced
  if ! controlled_guard_install_recovery_cutover_dropins \
      "$cutover_deadline_epoch" "$scheduler_record" \
      "$ai_service_record"; then
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=forward-verify-boundary-fenced
  if ! controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record"; then
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=forward-verify-cutover-deadline-fenced
  if ! controlled_guard_assert_activation_deadline \
      "$cutover_deadline_epoch"; then
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=forward-remove-fence
  if ! controlled_guard_cleanup "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" \
      "$cutover_deadline_epoch"; then
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=forward-verify-runtime
  # The full governance and quality gates passed while every writer remained
  # fenced above.  Start the exact forward processes only now, then verify their
  # PID/environment/command line and both HTTP boundaries without repeating the
  # long database scans.  A committed cleanup retry follows the same rule.
  if ! controlled_guard_verify_restored_runtime "$forward_main_record" \
      "$forward_scheduler_record" "$guarded_sha" "$ai_service_record" \
      "$ai_timer_record" rollback-only strict "$cutover_deadline_epoch" || \
    ! controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
      "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" || \
    ! activation_snapshot_assert_pending_receipt_absent; then
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=forward-remove-cutover-deadline
  if ! controlled_guard_remove_recovery_cutover_dropins \
      "$cutover_deadline_epoch" "$scheduler_record" \
      "$ai_service_record"; then
    controlled_guard_refence_after_restore_failure "$guarded_sha" \
      "$main_record" "$scheduler_record" "$ai_service_record" \
      "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=forward-commit-phase
  if ! activation_snapshot_set_phase "$guarded_sha" \
      new-runtime-preserved-no-receipt; then
    # The phase rename is the logical commit and precedes its fsync checks.  If
    # one of those checks reports a fault after the rename, revalidate the exact
    # committed state and preserve the online runtime instead of re-fencing it.
    if ! activation_snapshot_validate "$guarded_sha" >/dev/null || \
      [ "$(activation_snapshot_phase)" != \
        new-runtime-preserved-no-receipt ]; then
      controlled_guard_refence_after_restore_failure "$guarded_sha" \
        "$main_record" "$scheduler_record" "$ai_service_record" \
        "$ai_timer_record" || true
      return 1
    fi
  fi
  if controlled_v2_keep_no_receipt_evidence "$guarded_sha"; then
    V2_RECOVERY_STEP=forward-preserve-evidence
    controlled_guard_write_restore_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
      return 1
    controlled_v2_assert_preserved_no_receipt_transaction "$guarded_sha" || \
      return 1
    echo "v2 recovery preserved verified runtime $guarded_sha pending authenticated receipt" \
      >&2
    V2_RECOVERY_STEP=complete
    return 0
  fi
  # The phase above is the durable commit.  Cleanup faults from this point must
  # preserve the fully verified forward runtime online for the next read-mostly
  # retry and must never enter the rollback/refence path.
  V2_RECOVERY_STEP=forward-remove-restore
  if ! rm -f -- "$DATABASE_WRITER_RESTORE_FILE" || \
    ! sync -f "$DATABASE_WRITER_GUARD_DIR" || \
    [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    return 1
  fi
  V2_RECOVERY_STEP=forward-retire
  activation_snapshot_remove_new_runtime_preserved_no_receipt || return 1
  test ! -e "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -e "$DATABASE_WRITER_RESTORE_FILE" || return 1
  test ! -L "$DATABASE_WRITER_RESTORE_FILE" || return 1
  test ! -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  echo "v2 recovery preserved verified runtime $guarded_sha without receipt" >&2
  V2_RECOVERY_STEP=complete
  return 0
}
controlled_v2_retire_fenced_old_set_for_newer_deploy() {
  local ai_service_record="$5"
  local ai_timer_record="$6"
  local guarded_sha="$1"
  local main_record="$3"
  local old_runtime_sha="$2"
  local phase
  local scheduler_record="$4"
  V2_RECOVERY_STEP=rollback-retire-validate-request
  test "$DEPLOY_OPERATION" = deploy || return 1
  [[ "$EXPECTED_SHA" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$old_runtime_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  test "$EXPECTED_SHA" != "$guarded_sha" || return 1
  test "$old_runtime_sha" != "$guarded_sha" || return 1
  V2_RECOVERY_STEP=rollback-retire-validate-phase
  phase="$(activation_snapshot_phase)" || return 1
  test "$phase" = old-set-restored || return 1
  V2_RECOVERY_STEP=rollback-retire-validate-snapshot
  activation_snapshot_validate "$guarded_sha" >/dev/null || return 1
  activation_snapshot_assert_old_set "$guarded_sha" || return 1
  # The old unit set can be restored before the task rows are. The guarded
  # release's sealed snapshots still own those rows until recovery restores
  # them, before the replacement captures its baseline.
  V2_RECOVERY_STEP=rollback-retire-validate-governance-snapshot
  controlled_guard_assert_file "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" 600 || \
    return 1
  controlled_guard_assert_file "$ACTIVATION_GOVERNANCE_OLD_SHA" 600 || \
    return 1
  test "$(<"$ACTIVATION_GOVERNANCE_OLD_SHA")" = \
    "$(sha256sum "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" | cut -d' ' -f1)" || \
    return 1
  V2_RECOVERY_STEP=rollback-retire-validate-qmt-snapshot
  controlled_guard_assert_file \
    "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" 600 || return 1
  controlled_guard_assert_file \
    "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA" 600 || return 1
  test "$(<"$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA")" = \
    "$(sha256sum "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" | cut -d' ' -f1)" || \
    return 1
  if [ ! -e "$DATABASE_WRITER_GUARD_FILE" ] && \
    [ ! -L "$DATABASE_WRITER_GUARD_FILE" ]; then
    V2_RECOVERY_STEP=rollback-retire-recreate-guard
    controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
    controlled_guard_recreate_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
    controlled_guard_install_dropins || return 1
    systemctl daemon-reload || return 1
  fi
  V2_RECOVERY_STEP=rollback-retire-force-writers-fenced
  controlled_guard_force_all_writers_fenced "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  V2_RECOVERY_STEP=rollback-retire-assert-boundary
  controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  V2_RECOVERY_STEP=rollback-retire-restore-old-tasks
  controlled_guard_restore_and_verify_governance_snapshot "$guarded_sha" \
    "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" || return 1
  V2_RECOVERY_STEP=rollback-retire-set-phase
  activation_snapshot_set_phase "$guarded_sha" old-runtime-verified || return 1
  V2_RECOVERY_STEP=rollback-retire-cleanup
  controlled_guard_cleanup "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    V2_RECOVERY_STEP=rollback-retire-remove-restore
    rm -f -- "$DATABASE_WRITER_RESTORE_FILE" || return 1
    sync -f "$DATABASE_WRITER_GUARD_DIR" || return 1
  fi
  V2_RECOVERY_STEP=rollback-retire-remove-transaction
  activation_snapshot_remove_old_runtime_verified || return 1
  test ! -e "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -e "$DATABASE_WRITER_RESTORE_FILE" || return 1
  test ! -L "$DATABASE_WRITER_RESTORE_FILE" || return 1
  test ! -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  printf 'v2 recovery retired fenced old set release=%s replacement=%s\n' \
    "$guarded_sha" "$EXPECTED_SHA" >&7
  return 0
}
controlled_v2_rollback_only_recovery() {
  local guarded_sha
  local old_runtime_sha
  local phase
  local main_record
  local scheduler_record
  local ai_service_record
  local ai_timer_record
  local fence_status=0
  local restore_forward_governance=0
  local -a state_lines=()
  V2_RECOVERY_STEP=rollback-validate-request
  test "$DEPLOY_OPERATION" = deploy || return 1
  case "$DEPLOY_ARTIFACT_MODE" in
    ci-resolved-freeze-v1|static-wheel-lock-v2) ;;
    *) return 1 ;;
  esac
  [[ "$EXPECTED_SHA" =~ ^[0-9a-f]{40}$ ]] || return 1
  V2_RECOVERY_STEP=rollback-validate-transaction
  guarded_sha="$(activation_snapshot_recorded_release)" || return 1
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  old_runtime_sha="$(activation_snapshot_old_release "$guarded_sha")" || \
    return 1
  [[ "$old_runtime_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  test "$old_runtime_sha" != "$guarded_sha" || return 1
  phase="$(activation_snapshot_phase)" || return 1
  case "$phase" in
    restoring-new-no-receipt|new-runtime-preserved-no-receipt)
      controlled_v2_forward_preserve_no_receipt_recovery || return 1
      return 0
      ;;
  esac
  case "$phase" in
    prepared|runtime-units-installing|runtime-units-installed|\
    restoring-old|old-set-restored|old-runtime-verified) ;;
    *) return 1 ;;
  esac
  case "$phase" in
    prepared|runtime-units-installing|runtime-units-installed)
      # These phases all span a possible governance write.  Prove the sealed
      # forward restore runtime before any additional service mutation.  A
      # previous EXIT cleanup may have removed it only when the database never
      # changed; in that case the sealed old runtime must independently execute
      # the incoming verifier and prove an exact OLD projection match.
      if [ -e "$RELEASE_VENV_ROOT/$guarded_sha" ] || \
        [ -L "$RELEASE_VENV_ROOT/$guarded_sha" ]; then
        V2_RECOVERY_STEP=rollback-validate-forward-runtime
        controlled_guard_assert_governance_restore_runtime "$guarded_sha" || \
          return 1
        restore_forward_governance=1
      else
        controlled_guard_capture_current_governance_snapshot "$guarded_sha" \
          "$old_runtime_sha" || return 1
      fi
      ;;
  esac
  case "$phase" in
    runtime-units-installed|restoring-old|old-set-restored|old-runtime-verified)
      if [ -e "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" ] || \
        [ -L "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" ] || \
        [ -e "$ACTIVATION_GOVERNANCE_NEW_SHA" ] || \
        [ -L "$ACTIVATION_GOVERNANCE_NEW_SHA" ]; then
        # A same-process rollback retains the sealed forward snapshot after it
        # advances the journal to restoring-old/old-set-restored.  Accept only
        # the complete, hash-verified pair; partial or changed evidence stays
        # fenced.
        activation_snapshot_validate_governance_new || return 1
      fi
      ;;
    *)
      test ! -e "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" || return 1
      test ! -L "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" || return 1
      test ! -e "$ACTIVATION_GOVERNANCE_NEW_SHA" || return 1
      test ! -L "$ACTIVATION_GOVERNANCE_NEW_SHA" || return 1
      test ! -e "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT" || return 1
      test ! -L "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT" || return 1
      test ! -e "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SHA" || return 1
      test ! -L "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SHA" || return 1
      ;;
  esac
  activation_snapshot_validate_rollback_receipt_state \
    "$guarded_sha" "$phase" || return 1
  V2_RECOVERY_STEP=rollback-validate-writer-directory
  controlled_guard_assert_directory || return 1
  V2_RECOVERY_STEP=rollback-validate-writer-file
  controlled_guard_assert_file "$ACTIVATION_UNIT_SNAPSHOT_STATE" 600 || \
    return 1
  V2_RECOVERY_STEP=rollback-read-writer-state
  mapfile -t state_lines < "$ACTIVATION_UNIT_SNAPSHOT_STATE" || return 1
  V2_RECOVERY_STEP=rollback-validate-writer-line-count
  test "${#state_lines[@]}" -eq 6 || return 1
  V2_RECOVERY_STEP=rollback-validate-writer-schema
  test "${state_lines[0]}" = probiga.database-writer-restore.v1 || return 1
  V2_RECOVERY_STEP=rollback-validate-writer-release
  test "${state_lines[1]}" = "release=$guarded_sha" || return 1
  V2_RECOVERY_STEP=rollback-parse-writer-main
  case "${state_lines[2]}" in
    main_unit=*) main_record="${state_lines[2]#main_unit=}" ;;
    *) return 1 ;;
  esac
  V2_RECOVERY_STEP=rollback-parse-writer-scheduler
  case "${state_lines[3]}" in
    scheduler_unit=*) scheduler_record="${state_lines[3]#scheduler_unit=}" ;;
    *) return 1 ;;
  esac
  V2_RECOVERY_STEP=rollback-parse-writer-ai-service
  case "${state_lines[4]}" in
    ai_service_unit=*) ai_service_record="${state_lines[4]#ai_service_unit=}" ;;
    *) return 1 ;;
  esac
  V2_RECOVERY_STEP=rollback-parse-writer-ai-timer
  case "${state_lines[5]}" in
    ai_timer_unit=*) ai_timer_record="${state_lines[5]#ai_timer_unit=}" ;;
    *) return 1 ;;
  esac
  V2_RECOVERY_STEP=rollback-validate-writer-main
  controlled_guard_assert_state_record main "$main_record" || return 1
  V2_RECOVERY_STEP=rollback-validate-writer-scheduler
  controlled_guard_assert_state_record scheduler "$scheduler_record" || return 1
  V2_RECOVERY_STEP=rollback-validate-writer-ai-service
  controlled_guard_assert_state_record ai-service "$ai_service_record" || return 1
  V2_RECOVERY_STEP=rollback-validate-writer-ai-timer
  controlled_guard_assert_state_record ai-timer "$ai_timer_record" || return 1
  if [ "$phase" = old-set-restored ] && \
    [ "$guarded_sha" != "$EXPECTED_SHA" ]; then
    V2_RECOVERY_STEP=rollback-retire-fenced-old-set
    controlled_v2_retire_fenced_old_set_for_newer_deploy \
      "$guarded_sha" "$old_runtime_sha" "$main_record" "$scheduler_record" \
      "$ai_service_record" "$ai_timer_record"
    V2_RECOVERY_STEP=complete
    return 0
  fi
  if [ "$phase" = old-runtime-verified ] && \
    [ ! -e "$DATABASE_WRITER_GUARD_FILE" ] && \
    [ ! -L "$DATABASE_WRITER_GUARD_FILE" ]; then
    # The old runtime is already the committed safe state.  Revalidate it
    # read-only and finish cleanup without recreating the guard or stopping
    # writers again.  Its scheduler execution/audit columns may have advanced
    # since recovery committed, so compare only sealed task identities and
    # configuration here; all earlier rollback phases retain exact comparison.
    if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
      [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
      V2_RECOVERY_STEP=rollback-fast-validate-restore
      controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
        "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
        return 1
    fi
    V2_RECOVERY_STEP=rollback-fast-assert-old-set
    activation_snapshot_assert_old_set "$guarded_sha" || return 1
    V2_RECOVERY_STEP=rollback-fast-verify-old-governance
    controlled_guard_capture_current_governance_snapshot "$guarded_sha" \
      "$old_runtime_sha" verify-stable || return 1
    V2_RECOVERY_STEP=rollback-fast-verify-old-runtime
    controlled_guard_verify_restored_runtime "$main_record" \
      "$scheduler_record" "$old_runtime_sha" "$ai_service_record" \
      "$ai_timer_record" rollback-only || return 1
    if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
      [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
      V2_RECOVERY_STEP=rollback-fast-remove-restore
      rm -f -- "$DATABASE_WRITER_RESTORE_FILE" || return 1
      sync -f "$DATABASE_WRITER_GUARD_DIR" || return 1
      test ! -e "$DATABASE_WRITER_RESTORE_FILE" || return 1
      test ! -L "$DATABASE_WRITER_RESTORE_FILE" || return 1
    fi
    V2_RECOVERY_STEP=rollback-fast-retire-journal
    activation_snapshot_remove_old_runtime_verified || return 1
    V2_RECOVERY_STEP=rollback-fast-verify-retired
    test ! -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
    test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
    echo "v2 rollback-only recovery finalized verified runtime $old_runtime_sha" \
      >&2
    V2_RECOVERY_STEP=complete
    return 0
  fi
  if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    V2_RECOVERY_STEP=rollback-validate-restore
    controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  else
    V2_RECOVERY_STEP=rollback-create-restore
    activation_snapshot_allows_missing_guard_for_recovery "$phase" || return 1
    controlled_guard_write_restore_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  fi
  if [ -e "$DATABASE_WRITER_GUARD_FILE" ] || \
    [ -L "$DATABASE_WRITER_GUARD_FILE" ]; then
    V2_RECOVERY_STEP=rollback-validate-guard
    controlled_guard_assert_marker "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  else
    # Normal activation removes the marker only after the complete pre-start
    # checks, while the durable restore journal deliberately remains until the
    # post-start boundary is finalized.  A disconnect in that window therefore
    # has runtime-units-installed plus no marker and must be re-fenced here.
    V2_RECOVERY_STEP=rollback-recreate-guard
    activation_snapshot_allows_missing_guard_for_recovery "$phase" || return 1
    controlled_guard_recreate_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  fi
  # Reapply the complete fence even when a prior interrupted attempt already
  # recreated the marker.  Marker creation, drop-in loading and writer stops
  # are separate durable steps, so this sequence must itself be idempotent.
  V2_RECOVERY_STEP=rollback-fence
  controlled_guard_install_dropins || fence_status=$?
  if [ "$fence_status" -eq 0 ]; then
    systemctl daemon-reload || fence_status=$?
  fi
  if [ "$fence_status" -eq 0 ]; then
    controlled_guard_force_all_writers_fenced "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
      fence_status=$?
  fi
  if [ "$fence_status" -eq 0 ]; then
    controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
      fence_status=$?
  fi
  if [ "$fence_status" -ne 0 ]; then
    controlled_guard_refence_after_restore_failure \
      "$guarded_sha" "$main_record" "$scheduler_record" \
      "$ai_service_record" "$ai_timer_record" || true
    return 1
  fi
  if { [ "$phase" = runtime-units-installed ] || \
      [ "$phase" = restoring-old ]; } && \
    activation_snapshot_assert_pending_receipt_absent && \
    activation_snapshot_validate_new "$guarded_sha" && \
    activation_snapshot_validate_governance_new && \
    controlled_guard_assert_governance_restore_runtime "$guarded_sha" && \
    controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record"; then
    # Prefer the sealed forward target even when a prior OLD rollback attempt
    # partially changed live governance.  The dedicated recovery durably
    # commits forward intent, restores only the sealed NEW stable task contract
    # (never scheduler runtime/audit columns) and any partially changed NEW unit
    # set, then re-attests everything while all writers remain fenced.
    V2_RECOVERY_STEP=forward-preserve
    controlled_v2_forward_preserve_no_receipt_recovery || return 1
    return 0
  fi
  if [ "$restore_forward_governance" -eq 1 ]; then
    V2_RECOVERY_STEP=rollback-probe-old-governance
    if controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
        "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" rollback-governance \
        >/dev/null 2>&1 && \
      controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
        "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" rollback-qmt \
        >/dev/null 2>&1; then
      :
    else
      V2_RECOVERY_STEP=rollback-restore-old-governance
      if ! controlled_guard_restore_and_verify_governance_snapshot \
          "$guarded_sha" "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT"; then
        controlled_guard_refence_after_restore_failure \
          "$guarded_sha" "$main_record" "$scheduler_record" \
          "$ai_service_record" "$ai_timer_record" || true
        return 1
      fi
    fi
  fi
  V2_RECOVERY_STEP=rollback-restore-old-units
  if ! activation_snapshot_restore_old_set "$guarded_sha" || \
    ! systemctl daemon-reload || \
    ! activation_snapshot_assert_old_set "$guarded_sha" || \
    ! controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record"; then
    controlled_guard_refence_after_restore_failure \
      "$guarded_sha" "$main_record" "$scheduler_record" \
      "$ai_service_record" "$ai_timer_record" || true
    return 1
  fi
  # A failed release venv is deliberately removed during rollback.  Reuse the
  # sealed old interpreter with the authenticated incoming projection verifier;
  # any OLD-column drift remains fenced without depending on the removed venv.
  V2_RECOVERY_STEP=rollback-verify-old-governance
  if ! controlled_guard_capture_current_governance_snapshot "$guarded_sha" \
      "$old_runtime_sha" || \
    ! controlled_guard_cleanup "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record"; then
    controlled_guard_refence_after_restore_failure \
      "$guarded_sha" "$main_record" "$scheduler_record" \
      "$ai_service_record" "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=rollback-verify-old-runtime
  printf 'v2 rollback records main=%s scheduler=%s ai_service=%s ai_timer=%s\n' \
    "$main_record" "$scheduler_record" "$ai_service_record" \
    "$ai_timer_record" >&2
  if ! controlled_guard_restore_previous_writer_states "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
    ! controlled_guard_verify_restored_runtime "$main_record" \
      "$scheduler_record" "$old_runtime_sha" "$ai_service_record" \
      "$ai_timer_record" rollback-only; then
    controlled_guard_refence_after_restore_failure \
      "$guarded_sha" "$main_record" "$scheduler_record" \
      "$ai_service_record" "$ai_timer_record" || true
    return 1
  fi
  V2_RECOVERY_STEP=rollback-commit-phase
  if ! activation_snapshot_set_phase "$guarded_sha" old-runtime-verified; then
    if ! activation_snapshot_validate "$guarded_sha" >/dev/null || \
      [ "$(activation_snapshot_phase)" != old-runtime-verified ]; then
      controlled_guard_refence_after_restore_failure \
        "$guarded_sha" "$main_record" "$scheduler_record" \
        "$ai_service_record" "$ai_timer_record" || true
      return 1
    fi
  fi
  V2_RECOVERY_STEP=rollback-retire
  if ! rm -f -- "$DATABASE_WRITER_RESTORE_FILE" || \
    ! sync -f "$DATABASE_WRITER_GUARD_DIR" || \
    [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ] || \
    ! activation_snapshot_remove_old_runtime_verified; then
    # The durable phase above proves the old runtime is healthy.  Preserve it
    # on cleanup faults and let the next recovery use the read-only fast path.
    return 1
  fi
  test ! -e "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -e "$DATABASE_WRITER_RESTORE_FILE" || return 1
  test ! -L "$DATABASE_WRITER_RESTORE_FILE" || return 1
  test ! -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  echo "v2 rollback-only recovery restored sealed runtime $old_runtime_sha" >&2
  V2_RECOVERY_STEP=complete
  return 0
}
controlled_v2_forward_finalize_recovery() {
  local guarded_sha
  local phase
  local main_record
  local main_load
  local main_active
  local main_unit_file
  local request_matches=0
  local scheduler_record
  local ai_service_record
  local ai_timer_record
  local -a state_lines=()
  test "$DEPLOY_OPERATION" = deploy || return 1
  test "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 || return 1
  [[ "$EXPECTED_SHA" =~ ^[0-9a-f]{40}$ ]] || return 1
  guarded_sha="$(activation_snapshot_recorded_release)" || return 1
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  phase="$(activation_snapshot_phase)" || return 1
  case "$phase" in
    new-runtime-verified|finalized) ;;
    *) return 1 ;;
  esac
  test ! -e "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
  activation_snapshot_validate "$guarded_sha" >/dev/null || return 1
  activation_snapshot_validate_new "$guarded_sha" >/dev/null || return 1
  activation_snapshot_validate_governance_new || return 1
  activation_snapshot_validate_receipt_pending "$guarded_sha" || return 1
  if [ "$guarded_sha" = "$EXPECTED_SHA" ]; then
    # A workflow re-run may reuse the commit while supplying a different
    # dependency or Adata artifact.  Only report the old transaction as this
    # request's success when the complete artifact identity also matches.
    if activation_snapshot_receipt_matches_current_v2_request "$guarded_sha"; then
      request_matches=1
    fi
  fi
  activation_snapshot_assert_new_set "$guarded_sha" || return 1
  controlled_guard_assert_file "$ACTIVATION_UNIT_SNAPSHOT_STATE" 600 || \
    return 1
  mapfile -t state_lines < "$ACTIVATION_UNIT_SNAPSHOT_STATE" || return 1
  test "${#state_lines[@]}" -eq 6 || return 1
  test "${state_lines[0]}" = probiga.database-writer-restore.v1 || return 1
  test "${state_lines[1]}" = "release=$guarded_sha" || return 1
  case "${state_lines[2]}" in
    main_unit=*) main_record="${state_lines[2]#main_unit=}" ;;
    *) return 1 ;;
  esac
  case "${state_lines[3]}" in
    scheduler_unit=*) scheduler_record="${state_lines[3]#scheduler_unit=}" ;;
    *) return 1 ;;
  esac
  case "${state_lines[4]}" in
    ai_service_unit=*) ai_service_record="${state_lines[4]#ai_service_unit=}" ;;
    *) return 1 ;;
  esac
  case "${state_lines[5]}" in
    ai_timer_unit=*) ai_timer_record="${state_lines[5]#ai_timer_unit=}" ;;
    *) return 1 ;;
  esac
  controlled_guard_assert_state_record main "$main_record" || return 1
  controlled_guard_assert_state_record scheduler "$scheduler_record" || return 1
  controlled_guard_assert_state_record ai-service "$ai_service_record" || \
    return 1
  controlled_guard_assert_state_record ai-timer "$ai_timer_record" || return 1
  IFS=, read -r main_load main_active main_unit_file <<< "$main_record" || \
    return 1
  test "$main_load" = loaded || return 1
  case "$main_unit_file" in enabled|disabled) ;; *) return 1 ;; esac
  controlled_guard_assert_dropin_contract loaded \
    "${ai_service_record%%,*}" "${ai_timer_record%%,*}" || return 1
  controlled_guard_verify_restored_runtime \
    "loaded,active,$main_unit_file" loaded,active,enabled "$guarded_sha" \
    "$ai_service_record" "$ai_timer_record" rollback-only || return 1
  controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
    "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" || return 1
  V2_RECOVERY_STEP=forward-finalize-qmt-activation
  local qmt_activation_output
  qmt_activation_output="$(controlled_guard_run_qmt_activation_tool \
    "$CODE_RELEASE_ROOT/$guarded_sha" "$RELEASE_VENV_ROOT/$guarded_sha" \
    "$guarded_sha" --activation-grant-latest)" || return 1
  printf '%s' "$qmt_activation_output" | \
    controlled_guard_validate_qmt_activation_json \
      "$RELEASE_VENV_ROOT/$guarded_sha/bin/python" "$guarded_sha" \
      activation-grant-latest || return 1
  if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    test "$phase" = new-runtime-verified || return 1
    controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
    rm -f -- "$DATABASE_WRITER_RESTORE_FILE" || return 1
    sync -f "$DATABASE_WRITER_GUARD_DIR" || return 1
    test ! -e "$DATABASE_WRITER_RESTORE_FILE" || return 1
    test ! -L "$DATABASE_WRITER_RESTORE_FILE" || return 1
  fi
  if [ "$phase" = new-runtime-verified ]; then
    activation_snapshot_set_phase "$guarded_sha" finalized || return 1
  fi
  activation_snapshot_remove_finalized_before_deploy || return 1
  test ! -e "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -e "$DATABASE_WRITER_RESTORE_FILE" || return 1
  test ! -L "$DATABASE_WRITER_RESTORE_FILE" || return 1
  test ! -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  test ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" || return 1
  V2_FORWARD_FINALIZED_SHA="$guarded_sha"
  V2_FORWARD_FINALIZED_REQUEST_MATCH="$request_matches"
  echo "v2 forward-finalize recovery preserved verified runtime $guarded_sha" >&2
  return 0
}
controlled_guard_sync_activation_journal() {
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local guarded_sha="$1"
  local main_record="$2"
  local scheduler_record="$3"
  controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  sync -f "$DATABASE_WRITER_RESTORE_FILE" || return 1
  sync -f "$DATABASE_WRITER_GUARD_DIR" || return 1
  controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  return 0
}
controlled_guard_finalize_successful_activation() {
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local expected_main_unit_file
  local guarded_sha="$1"
  local main_active
  local main_load
  local main_record="$2"
  local scheduler_record="$3"
  IFS=, read -r main_load main_active expected_main_unit_file <<< "$main_record"
  test "$main_load" = loaded || return 1
  controlled_guard_sync_activation_journal "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  test ! -e "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
  controlled_guard_assert_dropin_contract "${scheduler_record%%,*}" \
    "${ai_service_record%%,*}" "${ai_timer_record%%,*}" || return 1
  test "$(systemctl show -p LoadState --value probiga)" = loaded || return 1
  test "$(systemctl show -p ActiveState --value probiga)" = active || return 1
  test "$(systemctl show -p UnitFileState --value probiga)" = \
    "$expected_main_unit_file" || return 1
  test "$(systemctl show -p LoadState --value probiga-scheduler)" = loaded || \
    return 1
  test "$(systemctl show -p ActiveState --value probiga-scheduler)" = active || \
    return 1
  test "$(systemctl show -p UnitFileState --value probiga-scheduler)" = enabled || \
    return 1
  controlled_guard_apply_unit_state \
    probiga-ai-recommendation-worker.service "$ai_service_record" || return 1
  controlled_guard_apply_unit_state \
    probiga-ai-recommendation-worker.timer "$ai_timer_record" || return 1
  curl --fail --silent --show-error --retry 15 --retry-all-errors \
    --retry-delay 2 --retry-connrefused \
    http://127.0.0.1/api/health >/dev/null || return 1
  curl --fail --silent --show-error --retry 15 --retry-all-errors \
    --retry-delay 2 --retry-connrefused \
    http://127.0.0.1/api/health/runtime >/dev/null || return 1
  activation_snapshot_validate "$guarded_sha" >/dev/null || return 1
  activation_snapshot_validate_new "$guarded_sha" >/dev/null || return 1
  activation_snapshot_assert_new_set "$guarded_sha" || return 1
  activation_snapshot_set_phase "$guarded_sha" new-runtime-verified || return 1
  if ! rm -f -- "$DATABASE_WRITER_RESTORE_FILE" || \
    ! sync -f "$DATABASE_WRITER_GUARD_DIR" || \
    [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    # new-runtime-verified is a durable commit point reached only after every
    # runtime and receipt boundary passed.  A journal-cleanup fault must leave
    # that verified runtime online; startup forward-finalize recovery retries
    # the exact removal without fencing or rolling the release back.
    return 1
  fi
  activation_snapshot_set_phase "$guarded_sha" finalized || return 1
  activation_snapshot_assert_new_set "$guarded_sha" || return 1
  return 0
}
controlled_guard_run_schema_tool() {
  local code_root="$1"
  local guarded_sha="$4"
  local phase="$3"
  local release_venv="$2"
  local adata_sha
  local adata_source
  local adata_tree_sha
  local previous_git_sha
  local previous_contract_sha
  local release_tree_sha=""
  local adapter_registry_seal_sha=""
  local -a phase_args=(--phase "$phase")
  local -a attested_env=()
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  previous_git_sha="$(activation_snapshot_old_release "$guarded_sha")" || \
    return 1
  [[ "$previous_git_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  test "$previous_git_sha" != 0000000000000000000000000000000000000000 || \
    return 1
  test "$previous_git_sha" != "$guarded_sha" || return 1
  previous_contract_sha="$(controlled_guard_component_sha "$previous_git_sha" contract)" || return 1
  [[ "$previous_contract_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  case "$phase" in
    resume) phase_args+=(--writers-fenced) ;;
    preflight|recover) ;;
    *) return 2 ;;
  esac
  adata_sha="$(cat "$release_venv/.adata.gitsha")" || return 1
  adata_tree_sha="$(cat "$release_venv/.adata.tree.sha256")" || return 1
  [[ "$adata_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$adata_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree_sha"
  test -d "$adata_source" || return 1
  test ! -L "$adata_source" || return 1
  test "$(readlink -f "$adata_source")" = "$adata_source" || return 1
  test "$(stat -c '%U:%G' "$adata_source")" = root:root || return 1
  test "$(<"$adata_source/.probiga-adata.gitsha")" = "$adata_sha" || return 1
  test "$(<"$adata_source/.probiga-adata.tree.sha256")" = \
    "$adata_tree_sha" || return 1
  test -z "$(find -P "$adata_source" -xdev \
    \( ! -user root -o -perm /022 \) -print -quit)" || return 1
  if [ -e "$release_venv/.release-tree.sha256" ] || \
    [ -e "$release_venv/.adapter-registry-seal.sha256" ]; then
    test -f "$release_venv/.release-tree.sha256" || return 1
    test -f "$release_venv/.adapter-registry-seal.sha256" || return 1
    release_tree_sha="$(<"$release_venv/.release-tree.sha256")" || return 1
    adapter_registry_seal_sha="$(/usr/bin/cat -- \
      "$release_venv/.adapter-registry-seal.sha256")" || return 1
    [[ "$release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    [[ "$adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    attested_env+=(
      "PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha"
      "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha"
    )
  fi
  (
    cd "$code_root"
    /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      GIT_OPTIONAL_LOCKS=0 \
      PYTHONDONTWRITEBYTECODE=1 \
      PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production \
      PROBIGA_EXPECTED_GIT_SHA="$guarded_sha" \
      PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$guarded_sha/component-release.json" \
      PROBIGA_BUILD_COMMIT_SHA="$guarded_sha" \
      PROBIGA_PREVIOUS_GIT_SHA="$previous_contract_sha" \
      PROBIGA_CODE_ROOT="$code_root" \
      PROBIGA_EXPECTED_ADATA_SHA="$adata_sha" \
      PROBIGA_EXPECTED_ADATA_TREE_SHA256="$adata_tree_sha" \
      PROBIGA_ADATA_SOURCE_DIR="$adata_source" \
      "${attested_env[@]}" \
      "PYTHONPATH=$code_root" \
      "$release_venv/bin/python" -P \
      "$code_root/tools/prepare_strategy_governance_schema.py" \
      "${phase_args[@]}"
  )
}
controlled_guard_run_qmt_activation_tool() {
  local code_root="$1"
  local release_venv="$2"
  local guarded_sha="$3"
  local mode="$4"
  local deployment_attempt_id="${5:-}"
  local target_build_sha="${6:-}"
  local prior_linux_build_sha="${7:-}"
  local finalized_windows_sha="${8:-}"
  local expected_windows_sha
  local adata_sha
  local adata_source
  local adata_tree_sha
  local release_tree_sha=""
  local adapter_registry_seal_sha=""
  local -a attested_env=()
  local -a mode_args=()
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  test "$code_root" = "$CODE_RELEASE_ROOT/$guarded_sha" || return 1
  test "$release_venv" = "$RELEASE_VENV_ROOT/$guarded_sha" || return 1
  test -x "$release_venv/bin/python" || return 1
  test -f "$code_root/tools/run_qmt_windows_edge_release_bootstrap.py" || \
    return 1
  expected_windows_sha="$(controlled_guard_component_sha "$guarded_sha" windows)" || return 1
  [[ "$expected_windows_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  case "$mode" in
    --check-activation)
      test -z "$deployment_attempt_id" || return 1
      mode_args=("$mode")
      ;;
    --activation-grant-latest)
      test -z "$deployment_attempt_id" || return 1
      mode_args=("$mode")
      ;;
    --activation-grant|--repair-activation|--request-compatibility-quiescence)
      [[ "$deployment_attempt_id" =~ ^[0-9a-f]{32}$ ]] || return 1
      mode_args=("$mode" --deployment-attempt-id "$deployment_attempt_id")
      ;;
    --request-forward-quiescence|--request-recoverable-quiescence)
      [[ "$deployment_attempt_id" =~ ^[0-9a-f]{32}$ ]] || return 1
      [[ "$target_build_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
      [[ "$prior_linux_build_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
      test "$target_build_sha" != "$expected_windows_sha" || return 1
      # The sixth argument is the finalized Windows baseline. The controller
      # verifies the actual predecessor against the protected handoff ledger.
      mode_args=("$mode" --deployment-attempt-id "$deployment_attempt_id"
        --prior-build-sha "$target_build_sha"
        --prior-linux-build-sha "$prior_linux_build_sha")
      ;;
    --abort-precutover)
      [[ "$deployment_attempt_id" =~ ^[0-9a-f]{32}$ ]] || return 1
      [[ "$target_build_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
      [[ "$prior_linux_build_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
      [[ "$finalized_windows_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
      test "$target_build_sha" = "$expected_windows_sha" || return 1
      test "$finalized_windows_sha" != "$target_build_sha" || return 1
      mode_args=("$mode" --deployment-attempt-id "$deployment_attempt_id"
        --target-build-sha "$target_build_sha"
        --prior-build-sha "$finalized_windows_sha"
        --prior-linux-build-sha "$prior_linux_build_sha")
      ;;
    *) return 1 ;;
  esac
  adata_sha="$(cat "$release_venv/.adata.gitsha")" || return 1
  adata_tree_sha="$(cat "$release_venv/.adata.tree.sha256")" || return 1
  [[ "$adata_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$adata_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
  adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree_sha"
  test -d "$adata_source" || return 1
  test ! -L "$adata_source" || return 1
  test "$(readlink -f "$adata_source")" = "$adata_source" || return 1
  test "$(stat -c '%U:%G' "$adata_source")" = root:root || return 1
  test "$(<"$adata_source/.probiga-adata.gitsha")" = "$adata_sha" || return 1
  test "$(<"$adata_source/.probiga-adata.tree.sha256")" = \
    "$adata_tree_sha" || return 1
  test -z "$(find -P "$adata_source" -xdev \
    \( ! -user root -o -perm /022 \) -print -quit)" || return 1
  if [ -e "$release_venv/.release-tree.sha256" ] || \
    [ -e "$release_venv/.adapter-registry-seal.sha256" ]; then
    test -f "$release_venv/.release-tree.sha256" || return 1
    test -f "$release_venv/.adapter-registry-seal.sha256" || return 1
    release_tree_sha="$(<"$release_venv/.release-tree.sha256")" || return 1
    adapter_registry_seal_sha="$(/usr/bin/cat -- \
      "$release_venv/.adapter-registry-seal.sha256")" || return 1
    [[ "$release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    [[ "$adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    attested_env+=(
      "PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha"
      "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha"
    )
  fi
  (
    cd "$code_root"
    /usr/bin/env -i \
      PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      GIT_OPTIONAL_LOCKS=0 \
      PYTHONDONTWRITEBYTECODE=1 \
      PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production \
      PROBIGA_STRATEGY_GOVERNANCE_MODE="$STRATEGY_GOVERNANCE_MODE" \
      PROBIGA_EXPECTED_GIT_SHA="$guarded_sha" \
      PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$guarded_sha/component-release.json" \
      PROBIGA_BUILD_COMMIT_SHA="$guarded_sha" \
      PROBIGA_EXPECTED_ADATA_SHA="$adata_sha" \
      PROBIGA_EXPECTED_ADATA_TREE_SHA256="$adata_tree_sha" \
      PROBIGA_ADATA_SOURCE_DIR="$adata_source" \
      PROBIGA_CODE_ROOT="$code_root" \
      "${attested_env[@]}" \
      "PYTHONPATH=$adata_source:$code_root" \
      "$release_venv/bin/python" -P \
      "$code_root/tools/run_qmt_windows_edge_release_bootstrap.py" \
      "${mode_args[@]}" --expected-build-sha "$expected_windows_sha" --compact
  )
}
controlled_guard_validate_qmt_activation_json() {
  local validation_python="$1"
  local expected_sha="$2"
  local expected_mode="$3"
  local expected_attempt="${4:-}"
  "$validation_python" -I -c '
import json
import re
import sys
from datetime import datetime

payload = json.load(sys.stdin)
expected_sha, expected_mode, expected_attempt = sys.argv[1:]
expected_fields = {
    "mode", "status", "schema", "build_sha", "deployment_attempt_id",
    "grant_run_uid", "hold_run_uid", "hold_hash", "granted_at",
    "schema_cutover_verified", "real_order", "grant_hash",
    "activation_granted", "database_writes",
}
attempt = payload.get("deployment_attempt_id")
timestamp = payload.get("granted_at")
valid = (
    isinstance(payload, dict)
    and set(payload) == expected_fields
    and payload.get("mode") == expected_mode
    and payload.get("status") in {"inserted", "idempotent"}
    and payload.get("schema") == "probiga.qmt-windows-edge-release-activation.v1"
    and payload.get("build_sha") == expected_sha
    and isinstance(attempt, str)
    and re.fullmatch(r"[0-9a-f]{32}", attempt) is not None
    and attempt != "0" * 32
    and (not expected_attempt or attempt == expected_attempt)
    and payload.get("grant_run_uid") == f"qmt-edge-grant-{attempt}"
    and payload.get("hold_run_uid") == f"qmt-edge-hold-{attempt}"
    and re.fullmatch(r"[0-9a-f]{64}", str(payload.get("hold_hash") or ""))
    is not None
    and isinstance(timestamp, str)
    and datetime.fromisoformat(timestamp).isoformat(timespec="seconds") == timestamp
    and payload.get("schema_cutover_verified") is True
    and payload.get("real_order") is False
    and re.fullmatch(r"[0-9a-f]{64}", str(payload.get("grant_hash") or ""))
    is not None
    and payload.get("activation_granted") is True
    and payload.get("database_writes") is True
)
raise SystemExit(0 if valid else 2)
' "$expected_sha" "$expected_mode" "$expected_attempt"
}
controlled_guard_validate_qmt_repair_json() {
  local validation_python="$1"
  local expected_sha="$2"
  local expected_attempt="$3"
  "$validation_python" -I -c '
import json
import sys

payload = json.load(sys.stdin)
expected_sha, expected_attempt = sys.argv[1:]
expected_fields = {
    "mode", "status", "build_sha", "deployment_attempt_id",
    "activation_granted", "reason_code", "request_run_uid",
    "hold_run_uid", "grant_run_uid", "database_writes",
}
valid = (
    isinstance(payload, dict)
    and set(payload) == expected_fields
    and payload.get("mode") == "repair-activation"
    and payload.get("status") == "READY"
    and payload.get("build_sha") == expected_sha
    and payload.get("deployment_attempt_id") == expected_attempt
    and payload.get("activation_granted") is True
    and payload.get("reason_code") == ""
    and payload.get("request_run_uid") == f"qmt-edge-request-{expected_sha}"
    and payload.get("hold_run_uid") == f"qmt-edge-hold-{expected_attempt}"
    and payload.get("grant_run_uid") == f"qmt-edge-grant-{expected_attempt}"
    and type(payload.get("database_writes")) is bool
)
raise SystemExit(0 if valid else 2)
' "$expected_sha" "$expected_attempt"
}
verify_qmt_windows_edge_activation() {
  local expected_windows_sha="$1"
  local check_output
  [[ "$expected_windows_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  if ! check_output="$(controlled_guard_run_qmt_activation_tool \
    "$PREPARED_CODE_ROOT" "$RELEASE_VENV_ROOT/$EXPECTED_SHA" \
    "$EXPECTED_SHA" --check-activation)"; then
    printf '%s\n' "$check_output" >&2
    echo "QMT Windows edge activation readback failed before Linux activation" >&2
    return 1
  fi
  printf '%s\n' "$check_output"
  printf '%s' "$check_output" | \
    "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -I -c '
import json
import sys

payload = json.load(sys.stdin)
expected = sys.argv[1]
hold = payload.get("hold") if isinstance(payload, dict) else None
grant = payload.get("grant") if isinstance(payload, dict) else None
valid = (
    payload.get("mode") == "check-activation"
    and payload.get("status") == "READY"
    and payload.get("build_sha") == expected
    and payload.get("activation_granted") is True
    and payload.get("reason_code") == ""
    and payload.get("database_writes") is False
    and isinstance(hold, dict)
    and isinstance(grant, dict)
    and hold.get("build_sha") == expected
    and grant.get("build_sha") == expected
    and grant.get("hold_hash") == hold.get("hold_hash")
)
raise SystemExit(0 if valid else 2)
' "$expected_windows_sha" || return 1
}
ensure_qmt_windows_edge_activation() {
  local inherited_only="${1:-0}"
  local expected_windows_sha
  local repair_output
  case "$inherited_only" in
    0|1) ;;
    *) return 2 ;;
  esac
  expected_windows_sha="$(
    controlled_guard_component_sha "$EXPECTED_SHA" windows
  )" || return 1
  [[ "$expected_windows_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  if [ "$inherited_only" -eq 1 ]; then
    verify_qmt_windows_edge_activation "$expected_windows_sha"
    return
  fi
  if ! repair_output="$(controlled_guard_run_qmt_activation_tool \
    "$PREPARED_CODE_ROOT" "$RELEASE_VENV_ROOT/$EXPECTED_SHA" \
    "$EXPECTED_SHA" --repair-activation \
    "$QMT_EDGE_DEPLOYMENT_ATTEMPT_ID")"; then
    printf '%s\n' "$repair_output" >&2
    echo "QMT Windows edge activation repair failed before Linux activation" >&2
    return 1
  fi
  printf '%s\n' "$repair_output"
  printf '%s' "$repair_output" | controlled_guard_validate_qmt_repair_json \
    "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" \
    "$expected_windows_sha" "$QMT_EDGE_DEPLOYMENT_ATTEMPT_ID" || return 1
  verify_qmt_windows_edge_activation "$expected_windows_sha"
}
prepare_qmt_windows_edge_handoff() {
  local local_instance_id="$1"
  local output status=0 kind
  local -a exclusions=()
  if [ -n "$local_instance_id" ]; then
    exclusions=(--exclude-instance-id "$local_instance_id")
  fi
  # Resume a protected pending target when one exists; otherwise pin the fresh
  # prior Windows identity. Both paths use the existing append-only hold ledger.
  output="$(controlled_guard_run_qmt_activation_tool \
    "$PREPARED_CODE_ROOT" "$RELEASE_VENV_ROOT/$EXPECTED_SHA" "$EXPECTED_SHA" \
    --request-forward-quiescence "$QMT_EDGE_DEPLOYMENT_ATTEMPT_ID" \
    "$PREVIOUS_WINDOWS_SHA" "$PREVIOUS_SHA")" || status=$?
  printf '%s\n' "$output"
  test "$status" -eq 0 || return "$status"
  kind="$(printf '%s' "$output" | "$BOOTSTRAP_PYTHON" -I -c '
import json,re,sys
p=json.load(sys.stdin)
target,prior,prior_linux,attempt=sys.argv[1:]
valid=(isinstance(p,dict) and p.get("mode")=="request-forward-quiescence"
       and p.get("build_sha")==target and p.get("prior_build_sha")==prior
       and p.get("prior_linux_build_sha")==prior_linux
       and p.get("deployment_attempt_id")==attempt and p.get("activation_granted") is False)
if not valid: raise SystemExit(2)
if p.get("status")=="not_applicable":
    if p.get("database_writes") is not False or p.get("context") is not None: raise SystemExit(2)
    print("fresh")
else:
    c=p.get("context")
    valid=(isinstance(c,dict) and c.get("schema")=="probiga.qmt-edge-forward-only-supersession.v1"
           and c.get("protocol")==c.get("schema") and c.get("scope")=="FORWARD_ONLY_SUPERSESSION"
           and c.get("build_sha")==target
           and isinstance(c.get("original_prior_build_sha"),str)
           and re.fullmatch(r"[0-9a-f]{40}",c["original_prior_build_sha"])
           and c["original_prior_build_sha"] not in {"0"*40,target}
           and c["original_prior_build_sha"]==p.get("handoff_prior_build_sha")
           and c.get("deployment_attempt_id")==attempt and c.get("real_order") is False
           and ((p.get("status")=="inserted" and p.get("database_writes") is True)
                or (p.get("status")=="idempotent" and p.get("database_writes") is False)))
    if not valid: raise SystemExit(2)
    print("forward")
' "$EXPECTED_SHA" "$PREVIOUS_WINDOWS_SHA" "$PREVIOUS_SHA" \
    "$QMT_EDGE_DEPLOYMENT_ATTEMPT_ID")" || return $?
  if [ "$kind" = fresh ]; then
    # Set before the call: a lost COMMIT acknowledgement must still attempt the
    # existing unchanged-schema abort, never strand a possibly persisted hold.
    QMT_EDGE_RECOVERABLE_HANDOFF_ATTEMPTED=1
    output="$(controlled_guard_run_qmt_activation_tool \
      "$PREPARED_CODE_ROOT" "$RELEASE_VENV_ROOT/$EXPECTED_SHA" "$EXPECTED_SHA" \
      --request-recoverable-quiescence "$QMT_EDGE_DEPLOYMENT_ATTEMPT_ID" \
      "$PREVIOUS_WINDOWS_SHA" "$PREVIOUS_SHA")" || status=$?
    printf '%s\n' "$output"
    test "$status" -eq 0 || return "$status"
    printf '%s' "$output" | "$BOOTSTRAP_PYTHON" -I -c '
import json,re,sys
p=json.load(sys.stdin)
c=p.get("context") if isinstance(p,dict) else None
target,prior,prior_linux,attempt=sys.argv[1:]
valid=(isinstance(c,dict) and p.get("mode")=="request-recoverable-quiescence"
       and p.get("activation_granted") is False
       and p.get("prior_build_sha")==prior and p.get("prior_linux_build_sha")==prior_linux
       and ((p.get("status")=="inserted" and p.get("database_writes") is True)
            or (p.get("status")=="idempotent" and p.get("database_writes") is False))
       and c.get("build_sha")==target
       and isinstance(c.get("prior_build_sha"),str)
       and re.fullmatch(r"[0-9a-f]{40}",c["prior_build_sha"])
       and c["prior_build_sha"] not in {"0"*40,target}
       and c["prior_build_sha"]==p.get("handoff_prior_build_sha")
       and c.get("deployment_attempt_id")==attempt
       and c.get("protocol")=="probiga.qmt-edge-precutover-recovery.v1"
       and c.get("schema")=="probiga.qmt-edge-precutover-context.v1"
       and c.get("prior_running") is True and c.get("real_order") is False
       and type(c.get("prior_pid")) is int and c["prior_pid"]>0
       and c.get("prior_instance_id")=="{}-{}".format(c.get("prior_host_name"),c.get("prior_pid")))
raise SystemExit(0 if valid else 2)
' "$EXPECTED_SHA" "$PREVIOUS_WINDOWS_SHA" "$PREVIOUS_SHA" \
      "$QMT_EDGE_DEPLOYMENT_ATTEMPT_ID" || return $?
  fi
  # Keep Linux/API serving while the five-minute updater observes the exact
  # hold, drains its owned process tree and stops renewing its writer heartbeat.
  # The later stopped-Linux checks still inspect every other writer unchanged.
  output="$(run_prepared_python_tool \
    "$PREPARED_CODE_ROOT/tools/trading_v3_layer4_maintenance.py" \
    wait-writers --timeout-seconds 600 --poll-seconds 5 \
      --fast-exit-if-zero "${exclusions[@]}")" || status=$?
  printf '%s\n' "$output"
  test "$status" -eq 0 || return "$status"
  printf '%s' "$output" | "$BOOTSTRAP_PYTHON" -I -c '
import json,sys
p=json.load(sys.stdin)
expected=[sys.argv[1]] if sys.argv[1] else []
valid=(isinstance(p,dict) and p.get("status")=="ok" and p.get("ready") is True
       and p.get("live_writer_count")==0 and p.get("live_writers")==[]
       and p.get("zero_confirmations")==2 and p.get("excluded_instance_ids")==expected)
raise SystemExit(0 if valid else 2)
' "$local_instance_id"
}
controlled_guard_run_writer_fence() {
  local adata_sha="$5"
  local adata_source="$3"
  local adata_tree_sha="$6"
  local code_root="$1"
  local guarded_sha="$4"
  local release_venv="$2"
  local service_user="$7"
  local -a excluded_instance_args=()
  if [ -n "${8:-}" ]; then excluded_instance_args=(--exclude-instance-id "$8"); fi
  local release_tree_sha=""
  local adapter_registry_seal_sha=""
  local -a attested_env=()
  if [ -e "$release_venv/.release-tree.sha256" ] || \
    [ -e "$release_venv/.adapter-registry-seal.sha256" ]; then
    test -f "$release_venv/.release-tree.sha256" || return 1
    test -f "$release_venv/.adapter-registry-seal.sha256" || return 1
    release_tree_sha="$(<"$release_venv/.release-tree.sha256")" || return 1
    adapter_registry_seal_sha="$(/usr/bin/cat -- \
      "$release_venv/.adapter-registry-seal.sha256")" || return 1
    [[ "$release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    [[ "$adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    attested_env+=(
      "PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha"
      "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha"
    )
  fi
  (
    cd "$code_root"
    sudo -u "$service_user" /usr/bin/env -i \
      -u MYSQL_URL -u DATABASE_URL -u MYSQL_PWD \
      -u MYSQL_UNIX_PORT -u MYSQL_TEST_LOGIN_FILE \
      PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      API_EMBEDDED_SCHEDULER_ENABLED=false \
      GIT_OPTIONAL_LOCKS=0 \
      PYTHONDONTWRITEBYTECODE=1 \
      PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production \
      PROBIGA_EXPECTED_GIT_SHA="$guarded_sha" \
      PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$guarded_sha/component-release.json" \
      PROBIGA_BUILD_COMMIT_SHA="$guarded_sha" \
      PROBIGA_CODE_ROOT="$code_root" \
      PROBIGA_EXPECTED_ADATA_SHA="$adata_sha" \
      PROBIGA_EXPECTED_ADATA_TREE_SHA256="$adata_tree_sha" \
      PROBIGA_ADATA_SOURCE_DIR="$adata_source" \
      "${attested_env[@]}" \
      "PYTHONPATH=$adata_source:$code_root" \
      "$release_venv/bin/python" -P \
      "$code_root/tools/add_trading_v3_tasks.py" \
      --writer-fence \
      --require-no-live-scheduler-writers \
      --writer-drain-timeout-seconds 660 \
      --writer-drain-poll-seconds 5 "${excluded_instance_args[@]}"
  )
}
controlled_guard_validate_writer_fence_json() {
  local python_bin="$1"
  "$python_bin" -I -c \
    'import json,sys; p=json.load(sys.stdin); q=p.get("writer_quiescence") if isinstance(p,dict) else None; ok=isinstance(p,dict) and p.get("status")=="ok" and p.get("mode")=="writer-fence" and p.get("writer_fence_active") is True and p.get("layer4_writers_enabled") is False and isinstance(p.get("fenced_row_count"),int) and p["fenced_row_count"]>=0 and isinstance(q,dict) and q.get("checked") is True and q.get("ready") is True and q.get("reason_codes")==[] and q.get("live_writers")==[] and isinstance(p.get("tasks"),list); raise SystemExit(0 if ok else 2)'
}
controlled_guard_validate_recover_json() {
  local python_bin="$1"
  "$python_bin" -I -c \
    'import json,sys; p=json.load(sys.stdin); ok=isinstance(p,dict) and p.get("status")=="ok" and p.get("phase")=="recover" and p.get("trust_restoration_verified") is True and p.get("restore_primary_verified") is True and p.get("restore_secondary_verified") is True and p.get("runtime_trust_off_verified") is True and p.get("automatic_real_order_submission") is False; raise SystemExit(0 if ok else 2)'
}
controlled_guard_validate_resume_json() {
  local python_bin="$1"
  "$python_bin" -I -c \
    '
import hashlib
import json
import re
import sys

p = json.load(sys.stdin)
migrations = p.get("v3_migrations") if isinstance(p, dict) else None
trigger = p.get("trigger_contract") if isinstance(p, dict) else None
permission_summary = (
    p.get("runtime_grant_summary") if isinstance(p, dict) else None
)
repair = p.get("legacy_trigger_repair") if isinstance(p, dict) else None
candidates = repair.get("candidate_names") if isinstance(repair, dict) else None
repaired = repair.get("repaired_names") if isinstance(repair, dict) else None
windows = p.get("trigger_trust_window_names") if isinstance(p, dict) else None
binding = p.get("legacy_binding_plan") if isinstance(p, dict) else None
funding = p.get("funding_checkpoint_schema") if isinstance(p, dict) else None
governance_source = (
    p.get("governance_trigger_source_contract")
    if isinstance(p, dict) else None
)
supporting_source = (
    p.get("supporting_trigger_source_contract")
    if isinstance(p, dict) else None
)
pit_schema = p.get("pit_fact_schema") if isinstance(p, dict) else None
qmt_reference = (
    p.get("qmt_reference_schema") if isinstance(p, dict) else None
)
qmt_coverage = (
    p.get("qmt_history_coverage_schema") if isinstance(p, dict) else None
)
qmt_coverage_runtime = (
    p.get("qmt_history_coverage_runtime_schema")
    if isinstance(p, dict) else None
)
scheduler_history = (
    p.get("scheduler_task_history_schema") if isinstance(p, dict) else None
)
scheduler_history_runtime = (
    p.get("scheduler_task_history_runtime_schema")
    if isinstance(p, dict) else None
)
runtime_bundle = (
    p.get("runtime_schema_bundle") if isinstance(p, dict) else None
)
runtime_bundle_runtime = (
    p.get("runtime_schema_bundle_validation")
    if isinstance(p, dict) else None
)
full_trigger_inventory = (
    p.get("full_trigger_inventory") if isinstance(p, dict) else None
)
expected_runtime_bundle_hash = (
    "37b090f41b6cd53441f29677dffbfc8c49f5987831bf70f812ec4c32e8bbd292"
)
expected_recovery_planners = [
    "ai_bridge",
    "analysis_output",
    "recommended_run_history",
    "sim_trade",
    "qmt_catalog",
    "qmt_audit",
]

def recovery_hashes_exact(plan):
    def valid_hash(value):
        return (
            isinstance(value, str)
            and re.fullmatch(r"[0-9a-f]{64}", value) is not None
        )
    if not isinstance(plan, dict) or not valid_hash(plan.get("plan_sha256")):
        return False
    canonical = plan["plan_sha256"]
    recovery_bundle = plan.get("recovery_bundle_sha256")
    atomic = plan.get("atomic_plan_sha256")
    if recovery_bundle is not None and (
        not valid_hash(recovery_bundle) or recovery_bundle != canonical
    ):
        return False
    if atomic is not None and (
        not valid_hash(atomic)
        or (recovery_bundle is None and atomic != canonical)
    ):
        return False
    return True

expected_funding_contract_hash = (
    "47b44f4c1e5201b4ea7cd51f61073fdb4229c245214685c338e24809435a7bde"
)
expected_trigger_source_hash = (
    "0c996da63176ca4630ae71aa21e5f8ff1f50a2718711f2333bfeaf6934dac7c2"
)
expected_trigger_names_hash = (
    "a2f74c8b1d4fa984e2d6aadb6169e13e8d041a1f414f2523aeb5835dc4376e13"
)
expected_supporting_source_hash = (
    "a8a3aa4a2998a90a53bd965062915080a457aecffe086fde15622f641850b5a8"
)
expected_supporting_names_hash = (
    "f26aa672a479a6dfbfba6861d0f86d675aba4494839bc218c64197ec7eceabe7"
)
expected_supporting_owner_counts = {
    "market_field_capture": 5,
    "pit_facts": 6,
    "qmt_attestation": 6,
    "qmt_history_coverage": 4,
    "qmt_membership": 6,
    "qmt_reference": 10,
    "scheduler_task_history": 3,
    "schema_recovery_evidence": 2,
    "strategy_governance": 40,
}  # expected_supporting_owner_counts
expected_full_trigger_nameset_hash = (
    "6df9585376ec190a8d78c996336ff9f2c68bf1a4860e88809561a55df7cbfde5"
)
expected_full_with_v4_trigger_nameset_hash = (
    "a1d2a23569adc5318b5806e3040487cedcb9e31a60da3dae7756ed7bdf7044d7"
)
expected_v2_trigger_source_hash = (
    "5167f36ee731c2544be73590e4e00716f334c58b5746f776e610254904cf8883"
)
expected_managed_trigger_source_hash = (
    "4c9ad66977cf8fcaaf24d5e1b775ea642c1719ad1f3b1008b727af6f3954eba1"
)
expected_pit_contract_hash = (
    "c374e0ba62eb2e5b9bef802ce2bdd89fae0c63391d918e922ff21781707863ae"
)
expected_qmt_reference_contract_hash = (
    "64982c16c517f7e5c0e6ee9b88b1bf33df98f9aebf66440eedc916eae76f3dd5"
)
expected_qmt_tables = [
    "qmt_stock_catalog_batch",
    "qmt_stock_catalog_member",
    "qmt_trade_calendar_batch",
    "qmt_trade_calendar_session",
    "qmt_reference_schema_contract",
]
expected_qmt_triggers = [
    "trg_qmt_calendar_batch_no_delete",
    "trg_qmt_calendar_batch_no_update",
    "trg_qmt_calendar_session_no_delete",
    "trg_qmt_calendar_session_no_update",
    "trg_qmt_reference_contract_no_delete",
    "trg_qmt_reference_contract_no_update",
    "trg_qmt_stock_catalog_batch_no_delete",
    "trg_qmt_stock_catalog_batch_no_update",
    "trg_qmt_stock_catalog_member_no_delete",
    "trg_qmt_stock_catalog_member_no_update",
]
expected_append_physical_hash = (
    "bf537f9ed5fb1d31195092ae6a24262511de6f45bf9addacefebc88e25b6b9d8"
)
expected_metric_physical_hash = (
    "243f0637910b6648b851351f7a4b3cf4cfd3b6e183001e69793dae2544dfb30d"
)
expected_core_append_hash = (
    "1fcde61ce5a5ea0cc16f1910d94da431d044c667383fafd2224217709f555943"
)
expected_core_metric_hash = (
    "a5fa5a3da93040c4520dc1c79bf6e58b71f7c6efa890fcf7b41ba7915c292e92"
)
expected_funding_tables = [
    "st_strategy_funding_checkpoint",
    "st_strategy_funding_daily_fact",
]
expected_funding_table_counts = {
    "st_strategy_funding_daily_fact": {
        "column_count": 29, "index_count": 9,
        "foreign_key_count": 3, "check_count": 7,
    },
    "st_strategy_funding_checkpoint": {
        "column_count": 46, "index_count": 12,
        "foreign_key_count": 7, "check_count": 13,
    },
}  # expected_funding_table_counts
legacy = (
    isinstance(binding, dict)
    and isinstance(binding.get("legacy_run_count"), int)
    and binding["legacy_run_count"] >= 0
    and isinstance(binding.get("legacy_binding_plan_hash"), str)
    and bool(binding["legacy_binding_plan_hash"])
    and binding.get("legacy_binding_pending") is False
    and binding.get("legacy_binding_marker_present")
    is bool(binding["legacy_run_count"])
)
permission_audit_skipped = (
    p.get("permission_audit_status") == "SKIPPED_BY_USER_AUTHORIZATION"
    and p.get("permission_audit_verified") is False
    and p.get("runtime_privilege_boundary_verified") is False
    and p.get("runtime_least_privilege_verified") is False
    and p.get("runtime_legacy_ddl_compatibility") is False
    and p.get("runtime_current_user") == "probiga_runtime@127.0.0.1"
    and p.get("runtime_session_user") == "probiga_runtime@127.0.0.1"
    and p.get("runtime_tls_verified") is True
    and p.get("runtime_grant_count") is None
    and p.get("runtime_grant_contract_hash") == ""
    and isinstance(permission_summary, dict)
    and set(permission_summary) == {
        "permission_audit_status", "permission_audit_verified",
        "runtime_grant_count", "runtime_grant_contract_hash",
    }  # permission_summary_keys
    and permission_summary.get("permission_audit_status")
    == p.get("permission_audit_status")
    and permission_summary.get("permission_audit_verified")
    is p.get("permission_audit_verified")
    and permission_summary.get("runtime_grant_count")
    is p.get("runtime_grant_count")
    and permission_summary.get("runtime_grant_contract_hash")
    == p.get("runtime_grant_contract_hash")
    and p.get("routine_inventory_audit_status")
    == "SKIPPED_BY_USER_AUTHORIZATION"
    and p.get("runtime_self_definer_routine_count") is None
    and p.get("migrator_self_definer_routine_count") is None
    and p.get("runtime_definer_routine_count") is None
    and p.get("runtime_definer_routine_inventory_verified") is False
    and p.get("runtime_definer_routine_inventory_complete") is False
    and p.get("runtime_definer_routine_inventory_authority") == ""
    and p.get("runtime_definer_routine_inventory_schemas") == []
)
funding_hash = (
    str(funding.get("contract_hash") or "")
    if isinstance(funding, dict)
    else ""
)
funding_exact = (
    isinstance(funding, dict)
    and funding.get("table_count") == 2
    and funding.get("tables") == expected_funding_table_counts
    and funding.get("trigger_count") == 4
    and funding_hash == expected_funding_contract_hash
    and re.fullmatch(
        r"[0-9a-f]{64}", str(funding.get("trigger_contract_hash") or "")
    ) is not None
    and p.get("funding_checkpoint_contract_hash") == funding_hash
    and p.get("funding_checkpoint_table_count") == 2
    and p.get("funding_checkpoint_trigger_count") == 4
    and p.get("governance_append_only_trigger_count") == 38
    and p.get("governance_metric_review_trigger_count") == 2
    and isinstance(p.get("governance_trigger_count"), int)
    and p["governance_trigger_count"] == 40
    and p.get("governance_trigger_source_contract_hash")
    == expected_trigger_source_hash
    and p.get("governance_append_only_physical_contract_hash")
    == expected_append_physical_hash
    and p.get("governance_metric_review_physical_contract_hash")
    == expected_metric_physical_hash
    and p.get("governance_append_only_core_contract_hash")
    == expected_core_append_hash
    and p.get("governance_metric_review_core_contract_hash")
    == expected_core_metric_hash
    and funding.get("daily_path_base_authoritative_sessions") == 120
    and funding.get("daily_path_max_incremental_replay_sessions") == 370
    and funding.get("maximum_holding_buffer_sessions") == 250
    and funding.get("bootstrap_mode")
    == "EXPLICIT_FULL_HISTORY_ONCE_PER_VERSION_ACCOUNT"
    and funding.get("bootstrap_is_bounded") is False
    and funding.get("rolling_history_storage")
    == "ADDRESSABLE_APPEND_ONLY_DAILY_FACT_CHAIN"
    and funding.get("checkpoint_target_average_bytes") == 8192
    and funding.get("checkpoint_total_target_bytes") == 8388608
    and funding.get("checkpoint_total_hard_bytes") == 16777216
    and funding.get("batch_max_rows") == 100
    and funding.get("batch_max_bytes") == 4194304
    and funding.get("manifest_max_bytes") == 1048576
    and funding.get("audit_max_bytes") == 131072
    and funding.get("automatic_real_order_submission") is False
    and funding.get("real_order_authority") is False
)
governance_names = (
    governance_source.get("expected_names")
    if isinstance(governance_source, dict) else None
)
governance_names_hash = (
    hashlib.sha256(
        json.dumps(
            governance_names, separators=(",", ":")
        ).encode("utf-8")
    ).hexdigest()
    if isinstance(governance_names, list) else ""
)
governance_source_exact = (
    isinstance(governance_source, dict)
    and governance_source.get("source_contract_hash")
    == expected_trigger_source_hash
    and governance_source.get("append_only_physical_contract_hash")
    == expected_append_physical_hash
    and governance_source.get("metric_review_physical_contract_hash")
    == expected_metric_physical_hash
    and governance_source.get("core_append_only_contract_hash")
    == expected_core_append_hash
    and governance_source.get("core_metric_review_contract_hash")
    == expected_core_metric_hash
    and governance_source.get("funding_schema_contract_hash")
    == expected_funding_contract_hash
    and governance_source.get("observed_count") == 40
    and governance_source.get("required_count") == 40
    and isinstance(governance_source.get("created_count"), int)
    and not isinstance(governance_source.get("created_count"), bool)
    and governance_source.get("created_count") >= 0
    and governance_source.get("created_names")
    == sorted(set(governance_source.get("created_names") or []))
    and len(governance_source.get("created_names") or [])
    == governance_source.get("created_count")
    and governance_names == sorted(set(governance_names or []))
    and len(governance_names or []) == 40
    and governance_names_hash == expected_trigger_names_hash
)
supporting_names = (
    supporting_source.get("expected_names")
    if isinstance(supporting_source, dict) else None
)
supporting_names_hash = (
    hashlib.sha256(
        json.dumps(
            supporting_names, separators=(",", ":")
        ).encode("utf-8")
    ).hexdigest()
    if isinstance(supporting_names, list) else ""
)
supporting_source_exact = (
    isinstance(supporting_source, dict)
    and supporting_source.get("source_contract_hash")
    == expected_supporting_source_hash
    and supporting_source.get("owner_counts")
    == expected_supporting_owner_counts
    and supporting_source.get("required_count") == 82
    and supporting_source.get("optional_count") == 0
    and supporting_source.get("observed_count") == 82
    and supporting_source.get("definer")
    == "probiga_migrator@127.0.0.1"
    and supporting_source.get("metadata_frozen") is True
    and supporting_source.get("legacy_rehome_names") == []
    and isinstance(supporting_source.get("created_count"), int)
    and not isinstance(supporting_source.get("created_count"), bool)
    and supporting_source.get("created_count") >= 0
    and supporting_source.get("created_names")
    == sorted(set(supporting_source.get("created_names") or []))
    and len(supporting_source.get("created_names") or [])
    == supporting_source.get("created_count")
    and set(supporting_source.get("created_names") or [])
    <= set(supporting_names or [])
    and supporting_names == sorted(set(supporting_names or []))
    and len(supporting_names or []) == 82
    and supporting_names_hash == expected_supporting_names_hash
)
full_trigger_names = (
    full_trigger_inventory.get("expected_names")
    if isinstance(full_trigger_inventory, dict)
    else None
)
full_trigger_names_hash = (
    hashlib.sha256(
        json.dumps(
            {
                "schema": "probiga.full-release-trigger-names.v1",
                "names": full_trigger_names,
            },
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()
    if isinstance(full_trigger_names, list)
    else ""
)
full_managed_contract = (
    full_trigger_inventory.get("managed_contract")
    if isinstance(full_trigger_inventory, dict)
    else None
)
full_optional_v4_count = (
    full_trigger_inventory.get("optional_v4_count")
    if isinstance(full_trigger_inventory, dict)
    else None
)
expected_full_count = 175 if full_optional_v4_count == 32 else 143
expected_full_nameset_hash = (
    expected_full_with_v4_trigger_nameset_hash
    if full_optional_v4_count == 32
    else expected_full_trigger_nameset_hash
)
full_trigger_inventory_exact = (
    isinstance(full_trigger_inventory, dict)
    and set(full_trigger_inventory) == {
        "expected_count", "observed_count", "v2_count", "managed_count",
        "optional_v4_count", "base_nameset_sha256",
        "expected_names", "nameset_sha256", "v2_source_contract_sha256",
        "managed_source_contract_sha256", "observed_metadata_sha256",
        "managed_contract", "metadata_frozen", "read_only",
    }  # expected_full_inventory_keys
    and type(full_optional_v4_count) is int
    and full_optional_v4_count in {0, 32}
    and full_trigger_inventory.get("expected_count") == expected_full_count
    and full_trigger_inventory.get("observed_count") == expected_full_count
    and full_trigger_inventory.get("v2_count") == 41
    and full_trigger_inventory.get("managed_count") == 102
    and full_trigger_names == sorted(set(full_trigger_names or []))
    and len(full_trigger_names or []) == expected_full_count
    and full_trigger_names_hash == expected_full_nameset_hash
    and full_trigger_inventory.get("nameset_sha256")
    == expected_full_nameset_hash
    and full_trigger_inventory.get("base_nameset_sha256")
    == expected_full_trigger_nameset_hash
    and full_trigger_inventory.get("v2_source_contract_sha256")
    == expected_v2_trigger_source_hash
    and full_trigger_inventory.get("managed_source_contract_sha256")
    == expected_managed_trigger_source_hash
    and re.fullmatch(
        r"[0-9a-f]{64}",
        str(full_trigger_inventory.get("observed_metadata_sha256") or ""),
    ) is not None
    and full_trigger_inventory.get("metadata_frozen") is True
    and full_trigger_inventory.get("read_only") is True
    and isinstance(full_managed_contract, dict)
    and full_managed_contract.get("required_count") == 102
    and full_managed_contract.get("optional_count") == 0
    and full_managed_contract.get("observed_count") == 102
    and full_managed_contract.get("definer")
    == "probiga_migrator@127.0.0.1"
    and full_managed_contract.get("metadata_frozen") is True
    and full_managed_contract.get("legacy_rehome_names") == []
)
pit_schema_exact = (
    isinstance(pit_schema, dict)
    and pit_schema.get("schema") == "probiga.pit-fact-schema-health.v1"
    and pit_schema.get("status") == "HEALTHY"
    and pit_schema.get("valid") is True
    and pit_schema.get("table_count") == 3
    and pit_schema.get("trigger_count") == 6
    and pit_schema.get("missing_tables") == []
    and pit_schema.get("missing_columns") == {}
    and pit_schema.get("missing_triggers") == []
    and pit_schema.get("contract_hash") == expected_pit_contract_hash
)
qmt_reference_exact = (
    isinstance(qmt_reference, dict)
    and qmt_reference.get("contract_key") == "qmt_reference_truth_v2"
    and qmt_reference.get("contract_hash")
    == expected_qmt_reference_contract_hash
    and qmt_reference.get("table_names") == expected_qmt_tables
    and qmt_reference.get("trigger_names") == expected_qmt_triggers
    and qmt_reference.get("table_ddl_count") == 5
    and qmt_reference.get("migration_ddl_count") == 14
    and qmt_reference.get("runtime_ddl_required") is False
    and re.fullmatch(
        r"[0-9a-f]{64}",
        str(qmt_reference.get("table_contract_hash") or ""),
    ) is not None
    and re.fullmatch(
        r"[0-9a-f]{64}",
        str(qmt_reference.get("trigger_contract_hash") or ""),
    ) is not None
)
qmt_coverage_exact = (
    isinstance(qmt_coverage, dict)
    and qmt_coverage.get("database") == "probiga"
    and qmt_coverage.get("table_count") == 2
    and qmt_coverage.get("foreign_key_count") == 3
    and qmt_coverage.get("trigger_count") == 4
    and qmt_coverage.get("runtime_ddl_required") is False
    and qmt_coverage.get("physical_schema_verified") is True
    and qmt_coverage.get("physical_seal_verified") is True
    and isinstance(qmt_coverage_runtime, dict)
    and qmt_coverage_runtime.get("database") == "probiga"
    and qmt_coverage_runtime.get("table_count") == 2
    and qmt_coverage_runtime.get("trigger_count") == 4
    and qmt_coverage_runtime.get("physical_schema_verified") is True
    and qmt_coverage_runtime.get("physical_seal_verified") is True
)
scheduler_history_exact = (
    isinstance(scheduler_history, dict)
    and scheduler_history.get("table") == "st_scheduled_task_history"
    and scheduler_history.get("status") == "ok"
    and scheduler_history.get("required_index_count") == 6
    and scheduler_history.get("physical_contract_verified") is True
    and scheduler_history.get("runtime_ddl_required") is False
    and isinstance(scheduler_history.get("runtime_validation"), dict)
    and scheduler_history["runtime_validation"].get(
        "physical_contract_verified"
    ) is True
    and isinstance(scheduler_history_runtime, dict)
    and scheduler_history_runtime.get("table")
    == "st_scheduled_task_history"
    and scheduler_history_runtime.get("required_index_count") == 6
    and scheduler_history_runtime.get("physical_contract_verified") is True
    and scheduler_history_runtime.get("runtime_ddl_required") is False
    and scheduler_history_runtime.get("read_only") is True
)
runtime_bundle_exact = (
    isinstance(runtime_bundle, dict)
    and runtime_bundle.get("schema")
    == "probiga.production-runtime-schema-bundle.v1"
    and runtime_bundle.get("contract_hash") == expected_runtime_bundle_hash
    and runtime_bundle.get("migration_count") == 38
    and runtime_bundle.get("seed_count") == 3
    and runtime_bundle.get("validator_count") == 41
    and runtime_bundle.get("recovery_planner_count") == 6
    and runtime_bundle.get("recovery_planner_names")
    == expected_recovery_planners
    and runtime_bundle.get("trigger_installation_policy")
    == "FROZEN_RELEASE_BROKER_ONLY"
    and runtime_bundle.get("broker_owned_trigger_migration_names") == [
        "qmt_stock_catalog_truth",
        "qmt_trade_calendar",
        "market_field_capture",
        "auxiliary_runtime",
    ]
    and isinstance(runtime_bundle.get("migration_names"), list)
    and isinstance(runtime_bundle.get("seed_names"), list)
    and isinstance(runtime_bundle.get("validator_names"), list)
    and isinstance(runtime_bundle.get("migrations"), dict)
    and set(runtime_bundle["migrations"])
    == set(runtime_bundle["migration_names"])
    and isinstance(runtime_bundle.get("seeds"), dict)
    and set(runtime_bundle["seeds"]) == set(runtime_bundle["seed_names"])
    and runtime_bundle.get("recovery_plan_count") == 6
    and isinstance(runtime_bundle.get("recovery_plans"), dict)
    and set(runtime_bundle["recovery_plans"])
    == set(expected_recovery_planners)
    and all(
        isinstance(runtime_bundle["recovery_plans"].get(name), dict)
        and runtime_bundle["recovery_plans"][name].get("status") == "PLANNED"
        and runtime_bundle["recovery_plans"][name].get("read_only") is True
        and runtime_bundle["recovery_plans"][name].get(
            "ready_for_privileged_apply"
        ) is True
        and recovery_hashes_exact(runtime_bundle["recovery_plans"][name])
        for name in expected_recovery_planners
    )
    and runtime_bundle.get("recovery_ready_for_privileged_apply") is True
    and runtime_bundle.get("runtime_ddl_required") is False
    and runtime_bundle.get("privileged_migration") is True
    and runtime_bundle.get("trigger_validation_deferred") is False
    and isinstance(runtime_bundle.get("runtime_validation"), dict)
    and runtime_bundle["runtime_validation"].get("contract_hash")
    == expected_runtime_bundle_hash
    and runtime_bundle["runtime_validation"].get(
        "required_surface_verified"
    ) is True
    and runtime_bundle["runtime_validation"].get("read_only") is True
    and runtime_bundle["runtime_validation"].get("recovery_planner_count") == 6
    and runtime_bundle["runtime_validation"].get("recovery_planner_names")
    == expected_recovery_planners
    and isinstance(runtime_bundle["runtime_validation"].get("contracts"), dict)
    and set(runtime_bundle["runtime_validation"]["contracts"])
    == set(runtime_bundle["validator_names"])
    and isinstance(runtime_bundle_runtime, dict)
    and runtime_bundle_runtime.get("contract_hash")
    == expected_runtime_bundle_hash
    and runtime_bundle_runtime.get("required_surface_verified") is True
    and runtime_bundle_runtime.get("read_only") is True
    and runtime_bundle_runtime.get("recovery_planner_count") == 6
    and runtime_bundle_runtime.get("recovery_planner_names")
    == expected_recovery_planners
    and isinstance(runtime_bundle_runtime.get("contracts"), dict)
    and set(runtime_bundle_runtime["contracts"])
    == set(runtime_bundle_runtime.get("validator_names") or [])
)
allowed = {
    "trg_trade_account_v2_real_disabled_bi",
    "trg_trade_account_v2_real_disabled_bu",
}  # allowed
ok = (
    isinstance(p, dict)
    and p.get("status") == "ok"
    and p.get("phase") == "resume"
    and permission_audit_skipped
    and legacy
    and funding_exact
    and governance_source_exact
    and supporting_source_exact
    and full_trigger_inventory_exact
    and pit_schema_exact
    and qmt_reference_exact
    and qmt_coverage_exact
    and scheduler_history_exact
    and runtime_bundle_exact
    and p.get("trust_restoration_verified") is True
    and p.get("restore_primary_verified") is True
    and p.get("restore_secondary_verified") is True
    and p.get("runtime_trust_off_verified") is True
    and isinstance(repair, dict)
    and repair.get("post_validation_verified") is True
    and isinstance(candidates, list)
    and candidates == sorted(set(candidates))
    and set(candidates) <= allowed
    and repaired == candidates
    and isinstance(windows, list)
    and all(isinstance(x, str) for x in windows)
    and windows == list(dict.fromkeys(windows))
    and p.get("trigger_trust_window_count") == len(windows)
    and p.get("global_trust_changed") is bool(windows)
    and isinstance(migrations, list)
    and bool(migrations)
    and all(
        isinstance(x, dict) and x.get("status") in {"applied", "exists"}
        for x in migrations
    )
    and isinstance(trigger, dict)
    and trigger.get("metadata_frozen") is True
    and trigger.get("legacy_rehome_names") == []
    and trigger.get("definer") == "probiga_migrator@127.0.0.1"
    and trigger.get("required_count") == 102
    and trigger.get("optional_count") == 0
    and trigger.get("observed_count") == 102
    and isinstance(p.get("seeded_strategy_count"), int)
    and p["seeded_strategy_count"] > 0
    and p.get("automatic_real_order_submission") is False
)
raise SystemExit(0 if ok else 2)
'
}
controlled_guard_validate_preflight_json() {
  local python_bin="$1"
  "$python_bin" -I -c \
    '
import hashlib
import json
import re
import sys

p = json.load(sys.stdin)
migrations = p.get("v3_migrations") if isinstance(p, dict) else None
trigger = p.get("trigger_contract") if isinstance(p, dict) else None
permission_summary = (
    p.get("runtime_grant_summary") if isinstance(p, dict) else None
)
binding = p.get("legacy_binding_plan") if isinstance(p, dict) else None
governance_source = (
    p.get("governance_trigger_source_contract")
    if isinstance(p, dict) else None
)
supporting_source = (
    p.get("supporting_trigger_source_contract")
    if isinstance(p, dict) else None
)
pit_schema = p.get("pit_fact_schema") if isinstance(p, dict) else None
qmt_reference = (
    p.get("qmt_reference_schema") if isinstance(p, dict) else None
)
qmt_coverage = (
    p.get("qmt_history_coverage_schema") if isinstance(p, dict) else None
)
scheduler_history = (
    p.get("scheduler_task_history_schema") if isinstance(p, dict) else None
)
runtime_bundle = (
    p.get("runtime_schema_bundle") if isinstance(p, dict) else None
)
expected_runtime_bundle_hash = (
    "37b090f41b6cd53441f29677dffbfc8c49f5987831bf70f812ec4c32e8bbd292"
)
expected_recovery_planners = [
    "ai_bridge",
    "analysis_output",
    "recommended_run_history",
    "sim_trade",
    "qmt_catalog",
    "qmt_audit",
]

def recovery_hashes_exact(plan):
    def valid_hash(value):
        return (
            isinstance(value, str)
            and re.fullmatch(r"[0-9a-f]{64}", value) is not None
        )
    if not isinstance(plan, dict) or not valid_hash(plan.get("plan_sha256")):
        return False
    canonical = plan["plan_sha256"]
    recovery_bundle = plan.get("recovery_bundle_sha256")
    atomic = plan.get("atomic_plan_sha256")
    if recovery_bundle is not None and (
        not valid_hash(recovery_bundle) or recovery_bundle != canonical
    ):
        return False
    if atomic is not None and (
        not valid_hash(atomic)
        or (recovery_bundle is None and atomic != canonical)
    ):
        return False
    return True

expected_funding_contract_hash = (
    "47b44f4c1e5201b4ea7cd51f61073fdb4229c245214685c338e24809435a7bde"
)
expected_trigger_source_hash = (
    "0c996da63176ca4630ae71aa21e5f8ff1f50a2718711f2333bfeaf6934dac7c2"
)
expected_trigger_names_hash = (
    "a2f74c8b1d4fa984e2d6aadb6169e13e8d041a1f414f2523aeb5835dc4376e13"
)
expected_supporting_source_hash = (
    "a8a3aa4a2998a90a53bd965062915080a457aecffe086fde15622f641850b5a8"
)
expected_supporting_names_hash = (
    "f26aa672a479a6dfbfba6861d0f86d675aba4494839bc218c64197ec7eceabe7"
)
expected_supporting_owner_counts = {
    "market_field_capture": 5,
    "pit_facts": 6,
    "qmt_attestation": 6,
    "qmt_history_coverage": 4,
    "qmt_membership": 6,
    "qmt_reference": 10,
    "scheduler_task_history": 3,
    "schema_recovery_evidence": 2,
    "strategy_governance": 40,
}  # expected_supporting_owner_counts
expected_pit_contract_hash = (
    "c374e0ba62eb2e5b9bef802ce2bdd89fae0c63391d918e922ff21781707863ae"
)
expected_qmt_reference_contract_hash = (
    "64982c16c517f7e5c0e6ee9b88b1bf33df98f9aebf66440eedc916eae76f3dd5"
)
expected_qmt_tables = [
    "qmt_stock_catalog_batch",
    "qmt_stock_catalog_member",
    "qmt_trade_calendar_batch",
    "qmt_trade_calendar_session",
    "qmt_reference_schema_contract",
]
expected_qmt_triggers = [
    "trg_qmt_calendar_batch_no_delete",
    "trg_qmt_calendar_batch_no_update",
    "trg_qmt_calendar_session_no_delete",
    "trg_qmt_calendar_session_no_update",
    "trg_qmt_reference_contract_no_delete",
    "trg_qmt_reference_contract_no_update",
    "trg_qmt_stock_catalog_batch_no_delete",
    "trg_qmt_stock_catalog_batch_no_update",
    "trg_qmt_stock_catalog_member_no_delete",
    "trg_qmt_stock_catalog_member_no_update",
]
expected_append_physical_hash = (
    "bf537f9ed5fb1d31195092ae6a24262511de6f45bf9addacefebc88e25b6b9d8"
)
expected_metric_physical_hash = (
    "243f0637910b6648b851351f7a4b3cf4cfd3b6e183001e69793dae2544dfb30d"
)
expected_core_append_hash = (
    "1fcde61ce5a5ea0cc16f1910d94da431d044c667383fafd2224217709f555943"
)
expected_core_metric_hash = (
    "a5fa5a3da93040c4520dc1c79bf6e58b71f7c6efa890fcf7b41ba7915c292e92"
)
legacy = (
    isinstance(binding, dict)
    and isinstance(binding.get("legacy_run_count"), int)
    and binding["legacy_run_count"] >= 0
    and isinstance(binding.get("legacy_binding_plan_hash"), str)
    and bool(binding["legacy_binding_plan_hash"])
    and binding.get("legacy_binding_pending") is False
    and binding.get("legacy_binding_marker_present")
    is bool(binding["legacy_run_count"])
)
permission_audit_skipped = (
    p.get("permission_audit_status") == "SKIPPED_BY_USER_AUTHORIZATION"
    and p.get("permission_audit_verified") is False
    and p.get("runtime_privilege_boundary_verified") is False
    and p.get("runtime_least_privilege_verified") is False
    and p.get("runtime_legacy_ddl_compatibility") is False
    and p.get("runtime_current_user") == "probiga_runtime@127.0.0.1"
    and p.get("runtime_session_user") == "probiga_runtime@127.0.0.1"
    and p.get("runtime_tls_verified") is True
    and p.get("runtime_grant_count") is None
    and p.get("runtime_grant_contract_hash") == ""
    and isinstance(permission_summary, dict)
    and set(permission_summary) == {
        "permission_audit_status", "permission_audit_verified",
        "runtime_grant_count", "runtime_grant_contract_hash",
    }  # permission_summary_keys
    and permission_summary.get("permission_audit_status")
    == p.get("permission_audit_status")
    and permission_summary.get("permission_audit_verified")
    is p.get("permission_audit_verified")
    and permission_summary.get("runtime_grant_count")
    is p.get("runtime_grant_count")
    and permission_summary.get("runtime_grant_contract_hash")
    == p.get("runtime_grant_contract_hash")
    and p.get("routine_inventory_audit_status")
    == "SKIPPED_BY_USER_AUTHORIZATION"
    and p.get("runtime_self_definer_routine_count") is None
    and p.get("migrator_self_definer_routine_count") is None
    and p.get("runtime_definer_routine_count") is None
    and p.get("runtime_definer_routine_inventory_verified") is False
    and p.get("runtime_definer_routine_inventory_complete") is False
    and p.get("runtime_definer_routine_inventory_authority") == ""
    and p.get("runtime_definer_routine_inventory_schemas") == []
)
governance_names = (
    governance_source.get("trigger_names")
    if isinstance(governance_source, dict) else None
)
governance_names_hash = (
    hashlib.sha256(
        json.dumps(
            governance_names, separators=(",", ":")
        ).encode("utf-8")
    ).hexdigest()
    if isinstance(governance_names, list) else ""
)
governance_source_exact = (
    isinstance(governance_source, dict)
    and governance_source.get("trigger_count") == 40
    and governance_source.get("source_contract_hash")
    == expected_trigger_source_hash
    and governance_source.get("append_only_physical_contract_hash")
    == expected_append_physical_hash
    and governance_source.get("metric_review_physical_contract_hash")
    == expected_metric_physical_hash
    and governance_source.get("core_append_only_contract_hash")
    == expected_core_append_hash
    and governance_source.get("core_metric_review_contract_hash")
    == expected_core_metric_hash
    and governance_source.get("funding_schema_contract_hash")
    == expected_funding_contract_hash
    and governance_names == sorted(set(governance_names or []))
    and len(governance_names or []) == 40
    and governance_names_hash == expected_trigger_names_hash
)
supporting_names = (
    supporting_source.get("trigger_names")
    if isinstance(supporting_source, dict) else None
)
supporting_names_hash = (
    hashlib.sha256(
        json.dumps(
            supporting_names, separators=(",", ":")
        ).encode("utf-8")
    ).hexdigest()
    if isinstance(supporting_names, list) else ""
)
supporting_source_exact = (
    isinstance(supporting_source, dict)
    and supporting_source.get("trigger_count") == 82
    and supporting_source.get("source_contract_hash")
    == expected_supporting_source_hash
    and supporting_source.get("owner_counts")
    == expected_supporting_owner_counts
    and supporting_names == sorted(set(supporting_names or []))
    and len(supporting_names or []) == 82
    and supporting_names_hash == expected_supporting_names_hash
)
pit_schema_exact = (
    isinstance(pit_schema, dict)
    and pit_schema.get("schema") == "probiga.pit-fact-schema-health.v1"
    and pit_schema.get("status") == "HEALTHY"
    and pit_schema.get("valid") is True
    and pit_schema.get("table_count") == 3
    and pit_schema.get("trigger_count") == 6
    and pit_schema.get("missing_tables") == []
    and pit_schema.get("missing_columns") == {}
    and pit_schema.get("missing_triggers") == []
    and pit_schema.get("contract_hash") == expected_pit_contract_hash
)
qmt_reference_exact = (
    isinstance(qmt_reference, dict)
    and qmt_reference.get("status")
    == "READY_FOR_PHYSICAL_ATTESTATION"
    and qmt_reference.get("read_only") is True
    and qmt_reference.get("contract_key") == "qmt_reference_truth_v2"
    and qmt_reference.get("contract_hash")
    == expected_qmt_reference_contract_hash
    and qmt_reference.get("table_names") == expected_qmt_tables
    and qmt_reference.get("trigger_names") == expected_qmt_triggers
    and qmt_reference.get("present_tables") == expected_qmt_tables
    and qmt_reference.get("absent_tables") == []
    and qmt_reference.get("missing_columns") == {}
    and qmt_reference.get("table_ddl_count") == 5
    and qmt_reference.get("migration_ddl_count") == 14
    and qmt_reference.get("trigger_ddl_count") == 10
)
qmt_coverage_exact = (
    isinstance(qmt_coverage, dict)
    and qmt_coverage.get("status")
    in {"EMPTY", "READY_FOR_TRIGGER_CUTOVER"}
    and qmt_coverage.get("database") == "probiga"
    and qmt_coverage.get("table_names") == [
        "qmt_history_coverage_manifest",
        "qmt_history_coverage_entity",
    ]
    and qmt_coverage.get("trigger_names") == [
        "trg_qmt_history_coverage_no_update",
        "trg_qmt_history_coverage_no_delete",
        "trg_qmt_history_coverage_entity_no_update",
        "trg_qmt_history_coverage_entity_no_delete",
    ]
    and qmt_coverage.get("runtime_ddl_required") is False
    and qmt_coverage.get("read_only") is True
    and (
        (
            qmt_coverage.get("status") == "EMPTY"
            and qmt_coverage.get("table_count") == 0
            and qmt_coverage.get("physical_schema_verified") is False
        )
        or (
            qmt_coverage.get("status") == "READY_FOR_TRIGGER_CUTOVER"
            and qmt_coverage.get("table_count") == 2
            and qmt_coverage.get("foreign_key_count") == 3
            and qmt_coverage.get("physical_schema_verified") is True
        )
    )
)
scheduler_history_exact = (
    isinstance(scheduler_history, dict)
    and scheduler_history.get("table") == "st_scheduled_task_history"
    and scheduler_history.get("status") in {"READY", "MIGRATION_REQUIRED"}
    and scheduler_history.get("runtime_ddl_required") is False
    and scheduler_history.get("read_only") is True
    and (
        scheduler_history.get("status") == "MIGRATION_REQUIRED"
        or (
            scheduler_history.get("required_index_count") == 6
            and scheduler_history.get("physical_contract_verified") is True
        )
    )
)
runtime_bundle_exact = (
    isinstance(runtime_bundle, dict)
    and runtime_bundle.get("schema")
    == "probiga.production-runtime-schema-bundle.v1"
    and runtime_bundle.get("contract_hash") == expected_runtime_bundle_hash
    and runtime_bundle.get("migration_count") == 38
    and runtime_bundle.get("seed_count") == 3
    and runtime_bundle.get("validator_count") == 41
    and runtime_bundle.get("recovery_planner_count") == 6
    and runtime_bundle.get("recovery_planner_names")
    == expected_recovery_planners
    and runtime_bundle.get("trigger_installation_policy")
    == "FROZEN_RELEASE_BROKER_ONLY"
    and runtime_bundle.get("broker_owned_trigger_migration_names") == [
        "qmt_stock_catalog_truth",
        "qmt_trade_calendar",
        "market_field_capture",
        "auxiliary_runtime",
    ]
    and isinstance(runtime_bundle.get("validator_names"), list)
    and isinstance(runtime_bundle.get("contracts"), dict)
    and set(runtime_bundle["contracts"])
    == set(runtime_bundle["validator_names"])
    and runtime_bundle.get("recovery_plan_count") == 6
    and isinstance(runtime_bundle.get("recovery_plans"), dict)
    and set(runtime_bundle["recovery_plans"])
    == set(expected_recovery_planners)
    and all(
        isinstance(runtime_bundle["recovery_plans"].get(name), dict)
        and runtime_bundle["recovery_plans"][name].get("status") == "PLANNED"
        and runtime_bundle["recovery_plans"][name].get("read_only") is True
        and runtime_bundle["recovery_plans"][name].get(
            "ready_for_privileged_apply"
        ) is True
        and recovery_hashes_exact(runtime_bundle["recovery_plans"][name])
        for name in expected_recovery_planners
    )
    and runtime_bundle.get("recovery_ready_for_privileged_apply") is True
    and all(
        isinstance(item, dict)
        and item.get("status") in {"READY", "MIGRATION_REQUIRED"}
        and item.get("read_only") is True
        for item in runtime_bundle["contracts"].values()
    )
    and runtime_bundle.get("migration_required")
    is (
        any(
            item.get("status") != "READY"
            for item in runtime_bundle["contracts"].values()
        )
        or not runtime_bundle.get("recovery_ready_for_privileged_apply")
    )
    and runtime_bundle.get("read_only") is True
)
ok = (
    isinstance(p, dict)
    and p.get("status") == "ok"
    and p.get("phase") == "preflight"
    and permission_audit_skipped
    and legacy
    and governance_source_exact
    and supporting_source_exact
    and pit_schema_exact
    and qmt_reference_exact
    and qmt_coverage_exact
    and scheduler_history_exact
    and runtime_bundle_exact
    and p.get("global_trust_changed") is False
    and p.get("trust_restoration_verified") is True
    and p.get("pending_v3_versions") == []
    and isinstance(migrations, list)
    and bool(migrations)
    and all(
        isinstance(x, dict) and x.get("status") == "exists"
        for x in migrations
    )
    and isinstance(trigger, dict)
    and trigger.get("metadata_frozen") is True
    and trigger.get("legacy_rehome_names") == []
    and trigger.get("definer") == "probiga_migrator@127.0.0.1"
    and trigger.get("required_count") == 20
    and trigger.get("optional_count") == 82
    and trigger.get("observed_count") in {50, 102}
    and p.get("qmt_table_count") == 4
    and p.get("governance_table_count") == 15
    and p.get("automatic_real_order_submission") is False
)
raise SystemExit(0 if ok else 2)
'
}
# A cutover commits the database boundary before it restarts any writer, so a
# rollback may only release that fence once the boundary is certified against
# the release tree that performed it.  The operator recovery below proves the
# same sequence; keeping the mechanics here stops an in-deploy rollback and a
# broker recovery from drifting apart.  Every step must abort on its own
# because the rollback caller runs with errexit disabled.
controlled_guard_certify_database_boundary() {
  local adata_sha
  local adata_source
  local adata_tree_sha
  local ai_service_record="$4"
  local ai_timer_record="$5"
  local code_root
  local final_recover_output
  local guarded_sha="$1"
  local initial_recover_output
  local main_record="$2"
  local preflight_output
  local release_venv
  local release_venv_target
  local resume_output
  local scheduler_record="$3"
  local service_user
  local writer_fence_output
  service_user="$(systemctl show -p User --value probiga)" || return 1
  test -n "$service_user" || return 1
  test "$service_user" != root || return 1
  controlled_guard_install_dropins || \
    controlled_guard_fail certify_guard_dropins || return 1
  systemctl daemon-reload || \
    controlled_guard_fail certify_daemon_reload || return 1
  controlled_guard_force_all_writers_fenced "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
    controlled_guard_fail certify_writer_fence || return 1
  controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
    controlled_guard_fail certify_boundary_before_schema || return 1
  code_root="$CODE_RELEASE_ROOT/$guarded_sha"
  release_venv="$RELEASE_VENV_ROOT/$guarded_sha"
  test -d "$code_root" || return 1
  test ! -L "$code_root" || return 1
  test "$(readlink -f "$code_root")" = "$code_root" || return 1
  test "$(stat -c '%U' "$code_root")" = root || \
    controlled_guard_fail certify_code_root_owner || return 1
  test -z "$(find -P "$code_root" -xdev \
    \( ! -user root -o -perm /022 \) -print -quit)" || \
    controlled_guard_fail certify_code_root_permissions || return 1
  test "$(git -C "$code_root" rev-parse HEAD)" = "$guarded_sha" || \
    controlled_guard_fail certify_code_root_revision || return 1
  controlled_guard_assert_recovery_code_tree_clean \
    "$code_root" "$guarded_sha" || \
    controlled_guard_fail certify_code_tree_clean || return 1
  sudo -u "$service_user" test ! -w "$code_root" || return 1
  test -L "$release_venv" || return 1
  release_venv_target="$(readlink -f "$release_venv")" || return 1
  case "$release_venv_target" in
    "$RELEASE_VENV_ROOT"/build-*) ;;
    *) controlled_guard_fail certify_release_venv_path || return 1 ;;
  esac
  test "$(dirname "$release_venv_target")" = "$RELEASE_VENV_ROOT" || return 1
  test "$(cat "$release_venv/.probiga.gitsha")" = "$guarded_sha" || \
    controlled_guard_fail certify_release_venv_revision || return 1
  test -x "$release_venv/bin/python" || return 1
  test "$(stat -c '%U' "$release_venv_target")" = root || \
    controlled_guard_fail certify_release_venv_owner || return 1
  controlled_guard_assert_immutable_venv_tree "$release_venv_target" || \
    controlled_guard_fail certify_release_venv_immutable || return 1
  sudo -u "$service_user" test ! -w "$release_venv_target" || return 1
  adata_sha="$(cat "$release_venv/.adata.gitsha")" || return 1
  adata_tree_sha="$(cat "$release_venv/.adata.tree.sha256")" || return 1
  [[ "$adata_sha" =~ ^[0-9a-f]{40}$ ]] || \
    controlled_guard_fail certify_adata_revision || return 1
  [[ "$adata_tree_sha" =~ ^[0-9a-f]{64}$ ]] || \
    controlled_guard_fail certify_adata_tree || return 1
  adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree_sha"
  test -d "$adata_source" || return 1
  test ! -L "$adata_source" || return 1
  test "$(readlink -f "$adata_source")" = "$adata_source" || return 1
  test "$(stat -c '%U' "$adata_source")" = root || \
    controlled_guard_fail certify_adata_owner || return 1
  test "$(cat "$adata_source/.probiga-adata.gitsha")" = "$adata_sha" || \
    controlled_guard_fail certify_adata_revision_mismatch || return 1
  test "$(cat "$adata_source/.probiga-adata.tree.sha256")" = \
    "$adata_tree_sha" || \
    controlled_guard_fail certify_adata_tree_mismatch || return 1
  test -z "$(find -P "$adata_source" -xdev \
    \( ! -user root -o -perm /022 \) -print -quit)" || \
    controlled_guard_fail certify_adata_permissions || return 1
  sudo -u "$service_user" test ! -w "$adata_source" || return 1
  controlled_guard_assert_file \
    "$code_root/tools/prepare_strategy_governance_schema.py" 444 || return 1
  controlled_guard_assert_file \
    "$code_root/tools/add_trading_v3_tasks.py" 444 || return 1
  initial_recover_output="$(controlled_guard_run_schema_tool \
    "$code_root" "$release_venv" recover "$guarded_sha")" || \
    controlled_guard_fail certify_schema_recover_initial || return 1
  printf '%s\n' "$initial_recover_output"
  printf '%s' "$initial_recover_output" \
    | controlled_guard_validate_recover_json \
      "$release_venv/bin/python" || \
    controlled_guard_fail certify_schema_recover_initial_invalid || return 1
  controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
    controlled_guard_fail certify_boundary_after_recover_initial || return 1
  writer_fence_output="$(controlled_guard_run_writer_fence \
    "$code_root" "$release_venv" "$adata_source" "$guarded_sha" \
    "$adata_sha" "$adata_tree_sha" "$service_user")" || \
    controlled_guard_fail certify_writer_fence_tool || return 1
  printf '%s\n' "$writer_fence_output"
  printf '%s' "$writer_fence_output" \
    | controlled_guard_validate_writer_fence_json \
      "$release_venv/bin/python" || \
    controlled_guard_fail certify_writer_fence_invalid || return 1
  controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
    controlled_guard_fail certify_boundary_after_writer_fence || return 1
  resume_output="$(controlled_guard_run_schema_tool \
    "$code_root" "$release_venv" resume "$guarded_sha")" || \
    controlled_guard_fail certify_schema_resume || return 1
  printf '%s\n' "$resume_output"
  printf '%s' "$resume_output" \
    | controlled_guard_validate_resume_json \
      "$release_venv/bin/python" || \
    controlled_guard_fail certify_schema_resume_invalid || return 1
  controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
    controlled_guard_fail certify_boundary_after_resume || return 1
  final_recover_output="$(controlled_guard_run_schema_tool \
    "$code_root" "$release_venv" recover "$guarded_sha")" || \
    controlled_guard_fail certify_schema_recover_final || return 1
  printf '%s\n' "$final_recover_output"
  printf '%s' "$final_recover_output" \
    | controlled_guard_validate_recover_json \
      "$release_venv/bin/python" || \
    controlled_guard_fail certify_schema_recover_final_invalid || return 1
  controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
    controlled_guard_fail certify_boundary_after_recover_final || return 1
  preflight_output="$(controlled_guard_run_schema_tool \
    "$code_root" "$release_venv" preflight "$guarded_sha")" || \
    controlled_guard_fail certify_schema_preflight || return 1
  printf '%s\n' "$preflight_output"
  printf '%s' "$preflight_output" \
    | controlled_guard_validate_preflight_json \
      "$release_venv/bin/python" || \
    controlled_guard_fail certify_schema_preflight_invalid || return 1
  controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
    controlled_guard_fail certify_boundary_final || return 1
}
controlled_guard_forward_task_snapshot_state() {
  local guarded_sha="$1" governance qmt
  if activation_snapshot_validate_governance_new; then
    echo complete
    return 0
  fi
  test "$(activation_snapshot_phase)" = runtime-units-installed || return 1
  activation_snapshot_validate "$guarded_sha" >/dev/null || return 1
  activation_snapshot_task_seal_valid "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" \
    "$ACTIVATION_GOVERNANCE_OLD_SHA" || return 1
  activation_snapshot_task_seal_valid "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" \
    "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA" || return 1
  governance="$(activation_snapshot_task_new_state "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" \
    "$ACTIVATION_GOVERNANCE_NEW_SHA")" || return 1
  qmt="$(activation_snapshot_task_new_state "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT" \
    "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SHA")" || return 1
  case "$governance:$qmt" in
    missing:missing|missing:sealed|sealed:missing) echo "$governance:$qmt" ;;
    *) return 1 ;;
  esac
}
controlled_guard_capture_forward_task_snapshot() (
  local EXPECTED_SHA="$1" kind="$2" snapshot sha capture service_user work source
  case "$kind" in
    governance)
      snapshot="$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT"
      sha="$ACTIVATION_GOVERNANCE_NEW_SHA"
      capture=controlled_guard_governance_snapshot
      ;;
    qmt-announcement)
      snapshot="$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT"
      sha="$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SHA"
      capture=controlled_guard_qmt_announcement_snapshot
      ;;
    *) return 1 ;;
  esac
  test "$(activation_snapshot_task_new_state "$snapshot" "$sha")" = missing || return 1
  service_user="$(systemctl show -p User --value probiga)" || return 1
  test -n "$service_user" && test "$service_user" != root || return 1
  work="$(mktemp -d /tmp/.probiga-forward-task.XXXXXX)" || return 1
  source="$work/capture/snapshot.json"
  trap 'rm -f -- "$source" "$work/sealed-input.json"; rmdir -- "$work/capture" "$work" 2>/dev/null || true' EXIT
  chmod 0711 "$work" || return 1
  install -d -o "$service_user" -m 0700 "$work/capture" || return 1
  "$capture" capture "$EXPECTED_SHA" "$source" || return 1
  # Open the service-produced file as the service user. The installer reads
  # only the resulting copy inside this root-owned directory.
  controlled_guard_run_service_gate_with_deadline "$service_user" \
    "$CONTROLLED_DATABASE_GATE_TIMEOUT" "$CONTROLLED_DATABASE_GATE_KILL_AFTER" \
    /usr/bin/head -c 1048577 -- "$source" > "$work/sealed-input.json" || return 1
  test -s "$work/sealed-input.json" || return 1
  test "$(stat -c %s "$work/sealed-input.json")" -le 1048576 || return 1
  test "$(activation_snapshot_task_new_state "$snapshot" "$sha")" = missing || return 1
  activation_snapshot_install_task_new "$work/sealed-input.json" "$snapshot" "$sha" "$kind"
)
controlled_guard_complete_forward_task_snapshots() {
  local guarded_sha="$1" state windows_instance="${2:-}"
  state="$(controlled_guard_forward_task_snapshot_state "$guarded_sha")" || return 1
  case "$state" in
    complete) return 0 ;;
    sealed:missing)
      controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
        "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" forward-governance partial || return 1
      ;;
    missing:sealed)
      controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
        "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT" forward-qmt partial || return 1
      ;;
  esac
  if [[ "$state" = *:missing ]]; then
    controlled_guard_governance_contract_snapshot restore-enabled-policy "$guarded_sha" \
      "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" rollback-qmt "" \
      "$windows_instance" || return 1
  fi
  if [[ "$state" = missing:* ]]; then
    controlled_guard_capture_forward_task_snapshot "$guarded_sha" governance || return 1
  fi
  if [[ "$state" = *:missing ]]; then
    controlled_guard_capture_forward_task_snapshot "$guarded_sha" qmt-announcement || return 1
  fi
  activation_snapshot_validate_governance_new
}
controlled_guard_completed_forward_windows_instance() {
  local guarded_sha="$1"
  local code_root="$CODE_RELEASE_ROOT/$guarded_sha"
  local release_venv="$RELEASE_VENV_ROOT/$guarded_sha"
  local previous_sha plan adata_sha adata_tree adata_source phase task_snapshots
  phase="$(activation_snapshot_phase)" || return 1
  case "$phase" in
    runtime-units-installed|restoring-old|old-set-restored|restoring-new-no-receipt) ;;
    *) return 1 ;;
  esac
  activation_snapshot_validate_new "$guarded_sha" || return 1
  task_snapshots="$(controlled_guard_forward_task_snapshot_state "$guarded_sha")" || return 1
  activation_snapshot_assert_pending_receipt_absent || return 1
  controlled_guard_assert_governance_restore_runtime "$guarded_sha" || return 1
  test "$(controlled_guard_component_sha "$guarded_sha" windows)" = "$guarded_sha" || return 1
  test "$(controlled_guard_component_sha "$guarded_sha" contract)" = "$guarded_sha" || return 1
  previous_sha="$(activation_snapshot_old_release "$guarded_sha")" || return 1
  plan="$RELEASE_ARTIFACT_ROOT/$guarded_sha/scheduler-task-release-$previous_sha.json"
  controlled_guard_assert_file "$plan" 600 || return 1
  adata_sha="$(<"$release_venv/.adata.gitsha")" || return 1
  adata_tree="$(<"$release_venv/.adata.tree.sha256")" || return 1
  adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree"
  # All validators below are read-only. A prepared/migratable schema is not
  # sufficient: require the exact physical bundle and privileged VERIFIED seal.
  (
    cd "$code_root" || return 1
    /usr/bin/timeout --signal=TERM --kill-after=5s 180s /usr/bin/env -i \
      PATH=/usr/sbin:/usr/bin:/sbin:/bin PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production PROBIGA_EXPECTED_GIT_SHA="$guarded_sha" \
      PROBIGA_BUILD_COMMIT_SHA="$guarded_sha" PROBIGA_CODE_ROOT="$code_root" \
      PROBIGA_COMPONENT_RELEASE_PATH="$RELEASE_ARTIFACT_ROOT/$guarded_sha/component-release.json" \
      PROBIGA_EXPECTED_ADATA_SHA="$adata_sha" PROBIGA_EXPECTED_ADATA_TREE_SHA256="$adata_tree" \
      PROBIGA_ADATA_SOURCE_DIR="$adata_source" "PYTHONPATH=$adata_source:$code_root" \
      "$release_venv/bin/python" -P -c '
import json,sys
from tools.check_schema_expected import _open_read_only_boundary, collect_schema_guard
from tools.scheduler_task_release import validate_plan, validate_applied_plan, _current
from tools.add_trading_v3_tasks import TASKS
from server.api.scheduler_runtime import scheduler_task_host_owner
from server.common.scheduler_tasks import read_fresh_scheduler_writers_on_connection
from server.common.scheduler_runtime_health import check_qmt_windows_edge_identity
from server.common.qmt_edge_release_receipt import check_qmt_edge_release_activation
from server.engine.strategy_governance import validate_prepared_governance_runtime, validate_privileged_trigger_migration_seal
boundary=None
stage="plan_scope"
try:
    target,plan_path,task_snapshots=sys.argv[1:]
    with open(plan_path,encoding="utf-8") as stream: plan=validate_plan(json.load(stream))
    assert plan["target_sha"]==target
    _current(plan)
    scoped=[task for key in plan["upsert_task_types"]+plan["retired_task_types"]
            for side in ("base_tasks","target_tasks")
            for task in [plan[side].get(key)] if task is not None]
    assert all(scheduler_task_host_owner(task)=="linux_standalone" for task in [*TASKS,*scoped])
    stage="physical_schema"
    boundary=_open_read_only_boundary()
    if task_snapshots!="complete":
        stage="applied_empty_task_plan"
        assert not plan["upsert_task_types"] and not plan["retired_task_types"]
        assert validate_applied_plan(boundary.runtime_engine,plan)["status"]=="NOOP"
        stage="physical_schema"
    guard=collect_schema_guard(boundary.migrator_engine)
    assert guard["status"]=="READY" and guard["read_only"] is True and guard["mismatch_count"]==0
    assert guard["check_count"]==len(guard["checks"]) and guard["check_count"]>0
    assert all(item["status"]=="READY" and item["read_only"] is True for item in guard["checks"].values())
    stage="core_runtime"
    validate_prepared_governance_runtime(boundary.runtime_engine)
    from server.common.scheduler_runtime_schema import validate_scheduler_runtime_heartbeat_schema
    from server.common.stock_dividend_schema import validate_stock_dividend_schema
    from server.common.pit_facts import pit_fact_schema_health
    from tools.sync_guojin_qmt_reference_data import validate_reference_tables
    from server.common.qmt_history_coverage import validate_coverage_schema
    from tools.prepare_strategy_governance_schema import _direct_acquisition_progress_schema
    assert validate_scheduler_runtime_heartbeat_schema(boundary.migrator_engine)["physical_contract_verified"] is True
    assert validate_stock_dividend_schema(boundary.runtime_engine)["status"]=="PASS"
    assert pit_fact_schema_health(boundary.migrator_engine)["valid"] is True
    stage="reference"
    validate_reference_tables(boundary.migrator_engine,verify_triggers=True)
    stage="coverage"
    with boundary.migrator_engine.connect() as connection:
        assert validate_coverage_schema(connection,require_triggers=True)["physical_schema_verified"] is True
        progress=_direct_acquisition_progress_schema(connection,allow_absent=False)
        assert progress["status"]=="READY" and progress["physical_schema_verified"] is True
    with boundary.runtime_engine.connect() as connection:
        stage="seal"
        seal=validate_privileged_trigger_migration_seal(connection,expected_build_sha=target)
        assert seal["authority"]=="PRIVILEGED_CUTOVER_TABLE_METADATA_SEAL" and seal["attested_build_sha"]==target
        stage="activation"
        granted,activation=check_qmt_edge_release_activation(connection,expected_build_sha=target)
        assert granted and activation["status"]=="READY" and activation["activation_granted"] is True
        stage="windows_identity"
        ready,identity=check_qmt_windows_edge_identity(connection,expected_build_sha=target)
        assert ready
        current=identity["current"]
        stage="writer_inventory"
        live=read_fresh_scheduler_writers_on_connection(connection)
        assert len(live)==1 and live[0]["instance_id"]==current["instance_id"]
    print(current["instance_id"])
except Exception as exc:
    print("completed_schema_forward_recovery_requires_exact_schema_and_windows_identity stage="+stage+" error_type="+type(exc).__name__,file=sys.stderr)
    raise SystemExit(2)
finally:
    if boundary is not None:
        boundary.runtime_engine.dispose()
        if boundary.migrator_engine is not None: boundary.migrator_engine.dispose()
' "$guarded_sha" "$plan" "$task_snapshots"
  )
}
controlled_database_guard_recovery() {
  local authorized_sha="${1:-}"
  local ai_service_record
  local ai_service_load
  local ai_timer_record
  local ai_timer_load
  local guarded_sha
  local forward_windows_instance writer_fence_output adata_sha adata_tree adata_source
  local main_record
  local scheduler_record
  local scheduler_load
  local -a guard_lines=()
  controlled_guard_assert_storage
  mapfile -t guard_lines < "$DATABASE_WRITER_GUARD_FILE"
  test "${#guard_lines[@]}" -eq 6
  test "${guard_lines[0]}" = probiga.database-writer-guard.v2
  case "${guard_lines[1]}" in
    release=*) guarded_sha="${guard_lines[1]#release=}" ;;
    *) return 1 ;;
  esac
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]]
  test "$guarded_sha" = "$authorized_sha" || return 1
  case "${guard_lines[2]}" in
    main_unit=*) main_record="${guard_lines[2]#main_unit=}" ;;
    *) return 1 ;;
  esac
  case "${guard_lines[3]}" in
    scheduler_unit=*) scheduler_record="${guard_lines[3]#scheduler_unit=}" ;;
    *) return 1 ;;
  esac
  case "${guard_lines[4]}" in
    ai_service_unit=*) ai_service_record="${guard_lines[4]#ai_service_unit=}" ;;
    *) return 1 ;;
  esac
  case "${guard_lines[5]}" in
    ai_timer_unit=*) ai_timer_record="${guard_lines[5]#ai_timer_unit=}" ;;
    *) return 1 ;;
  esac
  scheduler_load="${scheduler_record%%,*}"
  ai_service_load="${ai_service_record%%,*}"
  ai_timer_load="${ai_timer_record%%,*}"
  case "$scheduler_load:$ai_service_load:$ai_timer_load" in
    loaded:loaded:loaded|loaded:not-found:not-found|\
    not-found:loaded:loaded|not-found:not-found:not-found) ;;
    *) return 1 ;;
  esac
  controlled_guard_assert_marker "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record"
  if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record"
  fi
  if forward_windows_instance="$(controlled_guard_completed_forward_windows_instance "$guarded_sha")"; then
    # The shared schema is already VERIFIED at this exact W/C version. Only
    # Linux-owned task definitions are fenced here; never call schema resume.
    adata_sha="$(<"$RELEASE_VENV_ROOT/$guarded_sha/.adata.gitsha")" || return 1
    adata_tree="$(<"$RELEASE_VENV_ROOT/$guarded_sha/.adata.tree.sha256")" || return 1
    adata_source="$ADATA_RUNTIME_ROOT/$adata_sha-$adata_tree"
    writer_fence_output="$(controlled_guard_run_writer_fence \
      "$CODE_RELEASE_ROOT/$guarded_sha" "$RELEASE_VENV_ROOT/$guarded_sha" \
      "$adata_source" "$guarded_sha" "$adata_sha" "$adata_tree" \
      "$(systemctl show -p User --value probiga)" "$forward_windows_instance")" || return 1
    printf '%s\n' "$writer_fence_output"
    printf '%s' "$writer_fence_output" | controlled_guard_validate_writer_fence_json \
      "$RELEASE_VENV_ROOT/$guarded_sha/bin/python" || return 1
    if ! activation_snapshot_validate_governance_new; then
      controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
        "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
    fi
    controlled_guard_complete_forward_task_snapshots "$guarded_sha" \
      "$forward_windows_instance" || return 1
    controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
      "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" || return 1
    controlled_v2_forward_preserve_no_receipt_recovery "$forward_windows_instance" || return 1
    return 0
  fi
  echo "Completed-schema forward recovery is unverified; all writers must stop for schema recovery" >&2
  controlled_guard_certify_database_boundary "$guarded_sha" \
    "$main_record" "$scheduler_record" "$ai_service_record" \
    "$ai_timer_record" || return 1
  echo "controlled database guard recovery validated for $guarded_sha" >&2
  controlled_guard_write_restore_file "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record"
  controlled_guard_cleanup "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record"
  controlled_guard_restore_and_finalize "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record"
}
controlled_database_writer_restore_recovery() {
  local authorized_sha="${1:-}"
  local ai_service_load
  local ai_service_record
  local ai_timer_load
  local ai_timer_record
  local guarded_sha
  local main_record
  local scheduler_load
  local scheduler_record
  local -a restore_lines=()
  controlled_guard_assert_directory
  controlled_guard_assert_file "$DATABASE_WRITER_RESTORE_FILE" 600
  mapfile -t restore_lines < "$DATABASE_WRITER_RESTORE_FILE"
  test "${#restore_lines[@]}" -eq 6
  test "${restore_lines[0]}" = probiga.database-writer-restore.v1
  case "${restore_lines[1]}" in
    release=*) guarded_sha="${restore_lines[1]#release=}" ;;
    *) return 1 ;;
  esac
  [[ "$guarded_sha" =~ ^[0-9a-f]{40}$ ]]
  test "$guarded_sha" = "$authorized_sha" || return 1
  case "${restore_lines[2]}" in
    main_unit=*) main_record="${restore_lines[2]#main_unit=}" ;;
    *) return 1 ;;
  esac
  case "${restore_lines[3]}" in
    scheduler_unit=*) scheduler_record="${restore_lines[3]#scheduler_unit=}" ;;
    *) return 1 ;;
  esac
  case "${restore_lines[4]}" in
    ai_service_unit=*) ai_service_record="${restore_lines[4]#ai_service_unit=}" ;;
    *) return 1 ;;
  esac
  case "${restore_lines[5]}" in
    ai_timer_unit=*) ai_timer_record="${restore_lines[5]#ai_timer_unit=}" ;;
    *) return 1 ;;
  esac
  controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record"
  test ! -e "$DATABASE_WRITER_GUARD_FILE"
  test ! -L "$DATABASE_WRITER_GUARD_FILE"
  scheduler_load="${scheduler_record%%,*}"
  ai_service_load="${ai_service_record%%,*}"
  ai_timer_load="${ai_timer_record%%,*}"
  if ! controlled_guard_recreate_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
    ! controlled_guard_install_dropins || ! systemctl daemon-reload || \
    ! controlled_guard_force_all_writers_fenced "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
    ! controlled_guard_assert_boundary "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record"; then
    controlled_guard_refence_after_restore_failure \
      "$guarded_sha" "$main_record" "$scheduler_record" \
      "$ai_service_record" "$ai_timer_record" || true
    return 1
  fi
  controlled_guard_cleanup "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record"
  controlled_guard_restore_and_finalize "$guarded_sha" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record"
}
controlled_activation_snapshot_only_recovery() {
  local authorized_sha="${1:-}"
  local ai_service_record
  local ai_timer_record
  local guarded_sha
  local old_runtime_sha
  local main_active
  local main_record
  local main_unit_file
  local phase
  local qmt_activation_output
  local scheduler_record
  local -a state_lines=()
  guarded_sha="$(activation_snapshot_recorded_release)" || return 1
  test "$guarded_sha" = "$authorized_sha" || return 1
  old_runtime_sha="$(activation_snapshot_old_release "$guarded_sha")" || \
    return 1
  phase="$(activation_snapshot_phase)" || return 1
  case "$phase" in
    old-runtime-verified|new-runtime-preserved-no-receipt|\
    new-runtime-verified|finalized) ;;
    *) return 1 ;;
  esac
  test ! -e "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
  activation_snapshot_validate_new "$guarded_sha" || return 1
  controlled_guard_assert_file "$ACTIVATION_UNIT_SNAPSHOT_STATE" 600 || return 1
  mapfile -t state_lines < "$ACTIVATION_UNIT_SNAPSHOT_STATE" || return 1
  test "${#state_lines[@]}" -eq 6 || return 1
  test "${state_lines[0]}" = probiga.database-writer-restore.v1 || return 1
  test "${state_lines[1]}" = "release=$guarded_sha" || return 1
  case "${state_lines[2]}" in main_unit=*) main_record="${state_lines[2]#main_unit=}" ;; *) return 1 ;; esac
  case "${state_lines[3]}" in scheduler_unit=*) scheduler_record="${state_lines[3]#scheduler_unit=}" ;; *) return 1 ;; esac
  case "${state_lines[4]}" in ai_service_unit=*) ai_service_record="${state_lines[4]#ai_service_unit=}" ;; *) return 1 ;; esac
  case "${state_lines[5]}" in ai_timer_unit=*) ai_timer_record="${state_lines[5]#ai_timer_unit=}" ;; *) return 1 ;; esac
  controlled_guard_assert_state_record main "$main_record" || return 1
  controlled_guard_assert_state_record scheduler "$scheduler_record" || return 1
  controlled_guard_assert_state_record ai-service "$ai_service_record" || return 1
  controlled_guard_assert_state_record ai-timer "$ai_timer_record" || return 1
  if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    controlled_guard_assert_restore_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  fi
  if [ "$phase" = new-runtime-preserved-no-receipt ]; then
    activation_snapshot_validate_governance_new || return 1
    activation_snapshot_assert_pending_receipt_absent || return 1
    activation_snapshot_assert_new_set "$guarded_sha" || return 1
    IFS=, read -r _main_load main_active main_unit_file <<< "$main_record" || \
      return 1
    case "$main_unit_file" in enabled|disabled) ;; *) return 1 ;; esac
    controlled_guard_assert_dropin_contract loaded \
      "${ai_service_record%%,*}" "${ai_timer_record%%,*}" || return 1
    controlled_guard_verify_restored_runtime \
      "loaded,active,$main_unit_file" loaded,active,enabled "$guarded_sha" \
      "$ai_service_record" "$ai_timer_record" rollback-only || return 1
    controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
      "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" || return 1
    controlled_guard_write_restore_file "$guarded_sha" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || \
      return 1
    controlled_v2_assert_preserved_no_receipt_transaction "$guarded_sha" || \
      return 1
    echo "v2 recovery retained sealed runtime evidence pending authenticated deploy" \
      >&2
    return 0
  fi
  if [ "$phase" = old-runtime-verified ]; then
    activation_snapshot_restore_old_set "$guarded_sha" || return 1
    systemctl daemon-reload || return 1
    activation_snapshot_assert_old_set "$guarded_sha" || return 1
    controlled_guard_restore_and_verify_governance_snapshot "$guarded_sha" \
      "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" || return 1
    controlled_guard_restore_previous_writer_states "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
    controlled_guard_verify_restored_runtime "$main_record" \
      "$scheduler_record" "$old_runtime_sha" "$ai_service_record" \
      "$ai_timer_record" || return 1
    activation_snapshot_set_phase "$guarded_sha" old-runtime-verified || \
      return 1
    if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
      [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
      rm -f -- "$DATABASE_WRITER_RESTORE_FILE" || return 1
      sync -f "$DATABASE_WRITER_GUARD_DIR" || return 1
    fi
    activation_snapshot_remove_old_runtime_verified || return 1
    return 0
  fi
  activation_snapshot_restore_new_set "$guarded_sha" || return 1
  systemctl daemon-reload || return 1
  activation_snapshot_assert_new_set "$guarded_sha" || return 1
  controlled_guard_governance_contract_snapshot restore "$guarded_sha" \
    "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" || return 1
  controlled_guard_governance_contract_snapshot verify "$guarded_sha" \
    "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT" || return 1
  IFS=, read -r _main_load main_active main_unit_file <<< "$main_record" || \
    return 1
  case "$main_unit_file" in
    enabled) systemctl enable probiga || return 1 ;;
    disabled) systemctl disable probiga || return 1 ;;
    *) return 1 ;;
  esac
  systemctl start probiga || return 1
  systemctl enable probiga-scheduler || return 1
  systemctl start probiga-scheduler || return 1
  controlled_guard_apply_unit_state \
    probiga-ai-recommendation-worker.service "$ai_service_record" || return 1
  controlled_guard_apply_unit_state \
    probiga-ai-recommendation-worker.timer "$ai_timer_record" || return 1
  controlled_guard_verify_restored_runtime \
    "loaded,active,$main_unit_file" loaded,active,enabled "$guarded_sha" \
    "$ai_service_record" "$ai_timer_record" || return 1
  if [ "${ai_service_record%%,*}" = loaded ]; then
    test "$(systemctl show -p User --value \
      probiga-ai-recommendation-worker.service)" != root || return 1
    systemctl show -p ExecStart --value \
      probiga-ai-recommendation-worker.service | \
      grep -F -- "/var/lib/probiga/release-venvs/$guarded_sha/bin/python" \
      >/dev/null || return 1
    systemctl show -p ExecStart --value \
      probiga-ai-recommendation-worker.service | \
      grep -F -- "/opt/ProBigA-releases/$guarded_sha/tools/run_ai_recommendation_worker.py --once" \
      >/dev/null || return 1
  fi
  activation_snapshot_set_phase "$guarded_sha" finalized || return 1
  activation_snapshot_assert_new_set "$guarded_sha" || return 1
  publish_deployed_receipt_pending "$guarded_sha" || return 1
  qmt_activation_output="$(controlled_guard_run_qmt_activation_tool \
    "$CODE_RELEASE_ROOT/$guarded_sha" "$RELEASE_VENV_ROOT/$guarded_sha" \
    "$guarded_sha" --activation-grant-latest)" || return 1
  printf '%s' "$qmt_activation_output" | \
    controlled_guard_validate_qmt_activation_json \
      "$RELEASE_VENV_ROOT/$guarded_sha/bin/python" "$guarded_sha" \
      activation-grant-latest || return 1
  if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    rm -f -- "$DATABASE_WRITER_RESTORE_FILE" || return 1
    sync -f "$DATABASE_WRITER_GUARD_DIR" || return 1
  fi
  activation_snapshot_remove_finalized_before_deploy || return 1
  return 0
}
explicit_v2_recovery_failure() {
  local failed_status="$1"
  trap - ERR
  printf 'v2 recovery failed step=%s\n' \
    "${V2_RECOVERY_STEP:-unknown}" >&2 || true
  exit "$failed_status"
}
if [ "$DEPLOY_OPERATION" = recover-database-guard ]; then
  V2_RECOVERY_STEP=dispatch
  trap 'explicit_v2_recovery_failure "$?"' ERR
  materialize_controlled_governance_contract_tool \
    "$PROBIGA_RECOVERY_TOOL_SHA"
  if [ -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" ] && \
    { [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = \
        restoring-new-no-receipt ] || \
      [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = \
        new-runtime-preserved-no-receipt ]; }; then
    controlled_v2_forward_preserve_no_receipt_recovery
  elif [ -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" ] && \
    [ ! -e "$DATABASE_WRITER_GUARD_FILE" ] && \
    { [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = old-runtime-verified ] || \
      [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = \
        new-runtime-preserved-no-receipt ] || \
      [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = new-runtime-verified ] || \
      [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = finalized ]; }; then
    controlled_activation_snapshot_only_recovery \
      "$PROBIGA_RECOVERY_GUARD_SHA"
  elif [ -e "$DATABASE_WRITER_GUARD_FILE" ] || \
    [ -L "$DATABASE_WRITER_GUARD_FILE" ]; then
    controlled_database_guard_recovery "$PROBIGA_RECOVERY_GUARD_SHA"
  elif [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    controlled_database_writer_restore_recovery "$PROBIGA_RECOVERY_GUARD_SHA"
  else
    echo "controlled recovery found no persistent guard or restore state" >&2
    exit 2
  fi
  trap - ERR
  exit 0
fi
: "${EXPECTED_SHA:?EXPECTED_SHA is required}"
: "${RESOLVED_REQUIREMENTS_B64:?RESOLVED_REQUIREMENTS_B64 is required}"
: "${EXPECTED_ADATA_SHA:?EXPECTED_ADATA_SHA is required}"
: "${EXPECTED_ADATA_TREE_SHA256:?EXPECTED_ADATA_TREE_SHA256 is required}"
[[ "$EXPECTED_SHA" =~ ^[0-9a-f]{40}$ ]]
if [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ]; then
  : "${EXPECTED_REQUIREMENTS_SHA256:?EXPECTED_REQUIREMENTS_SHA256 is required}"
  [[ "$EXPECTED_REQUIREMENTS_SHA256" =~ ^[0-9a-f]{64}$ ]]
  if [ -n "${EXPECTED_INPUT_LOCK_SHA256:-}" ] && \
    [ "$EXPECTED_INPUT_LOCK_SHA256" != "$EXPECTED_REQUIREMENTS_SHA256" ]; then
    echo "v2 dependency digest aliases differ" >&2
    exit 2
  fi
  EXPECTED_INPUT_LOCK_SHA256="$EXPECTED_REQUIREMENTS_SHA256"
  test -z "${TRUSTED_WHEEL_MANIFEST_B64:-}"
  EXPECTED_WHEEL_MANIFEST_SHA256=""
else
  : "${EXPECTED_INPUT_LOCK_SHA256:?EXPECTED_INPUT_LOCK_SHA256 is required}"
  : "${TRUSTED_WHEEL_MANIFEST_B64:?TRUSTED_WHEEL_MANIFEST_B64 is required}"
  : "${EXPECTED_WHEEL_MANIFEST_SHA256:?EXPECTED_WHEEL_MANIFEST_SHA256 is required}"
  : "${EXPECTED_RELEASE_TREE_SHA256:?EXPECTED_RELEASE_TREE_SHA256 is required}"
  : "${EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256:?EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256 is required}"
  [[ "$EXPECTED_WHEEL_MANIFEST_SHA256" =~ ^[0-9a-f]{64}$ ]]
  [[ "$EXPECTED_RELEASE_TREE_SHA256" =~ ^[0-9a-f]{64}$ ]]
  [[ "$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" =~ ^[0-9a-f]{64}$ ]]
fi
[[ "$EXPECTED_ADATA_SHA" =~ ^[0-9a-f]{40}$ ]]
[[ "$EXPECTED_ADATA_TREE_SHA256" =~ ^[0-9a-f]{64}$ ]]
[[ "$EXPECTED_INPUT_LOCK_SHA256" =~ ^[0-9a-f]{64}$ ]]
ENGINE_RELEASE_TREE_OID="$(git --git-dir="$CODE_GIT_CACHE" rev-parse \
  "${EXPECTED_SHA}^{tree}")"
[[ "$ENGINE_RELEASE_TREE_OID" =~ ^[0-9a-f]{40,64}$ ]]
ENGINE_RELEASE_TREE_SHA256="$(printf '{"kind":"git-tree","tree":"%s"}' \
  "$ENGINE_RELEASE_TREE_OID" | sha256sum | cut -d' ' -f1)"
[[ "$ENGINE_RELEASE_TREE_SHA256" =~ ^[0-9a-f]{64}$ ]]
if [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ]; then
  EXPECTED_RELEASE_TREE_SHA256="$ENGINE_RELEASE_TREE_SHA256"
  ENGINE_RELEASE_MANIFEST="$(git --git-dir="$CODE_GIT_CACHE" show \
    "${EXPECTED_SHA}:deploy/production_release.env")"
  test "$(printf '%s\n' "$ENGINE_RELEASE_MANIFEST" | \
    grep -c '^ADAPTER_REGISTRY_SEAL_SHA256=[0-9a-f]\{64\}$')" -eq 1
  EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$(printf '%s\n' \
    "$ENGINE_RELEASE_MANIFEST" | sed -n \
    's/^ADAPTER_REGISTRY_SEAL_SHA256=//p')"
  [[ "$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" =~ ^[0-9a-f]{64}$ ]]
  unset ENGINE_RELEASE_MANIFEST
else
  test "$ENGINE_RELEASE_TREE_SHA256" = "$EXPECTED_RELEASE_TREE_SHA256"
fi
LEGACY_LIVE_SHA="$(git rev-parse HEAD)"
PREVIOUS_SHA="$LEGACY_LIVE_SHA"
RELEASE_SCOPE=COORDINATED
PREVIOUS_WINDOWS_SHA=""
PREVIOUS_CONTRACT_SHA=""
TARGET_WINDOWS_SHA="$EXPECTED_SHA"
TARGET_CONTRACT_SHA="$EXPECTED_SHA"
STRICT_WINDOWS_MANIFEST="${STRICT_WINDOWS_MANIFEST:-0}"
COMPONENT_TOOL_ROOT=/var/lib/probiga/component-deploy-tools
BOOTSTRAP_PYTHON=/usr/bin/python3.14
test -x "$BOOTSTRAP_PYTHON"
test "$(stat -c '%U' "$(readlink -f "$BOOTSTRAP_PYTHON")")" = root
test $((8#$(stat -c '%a' "$(readlink -f "$BOOTSTRAP_PYTHON")") & 8#022)) -eq 0
materialize_component_deploy_tools() {
  local tools_sha="${1:-$EXPECTED_SHA}"
  [[ "$tools_sha" =~ ^[0-9a-f]{40}$ ]]
  test ! -L "$COMPONENT_TOOL_ROOT"
  install -d -o root -g root -m 0700 "$COMPONENT_TOOL_ROOT"
  test ! -L "$COMPONENT_TOOL_ROOT/$tools_sha"
  install -d -o root -g root -m 0700 "$COMPONENT_TOOL_ROOT/$tools_sha"
  test "$(readlink -f "$COMPONENT_TOOL_ROOT/$tools_sha")" = "$COMPONENT_TOOL_ROOT/$tools_sha"
  local name temporary destination
  for name in classify_release_scope linux_release_activation; do
    destination="$COMPONENT_TOOL_ROOT/$tools_sha/$name.py"
    temporary="$(mktemp "$COMPONENT_TOOL_ROOT/$tools_sha/.tool.XXXXXX")"
    git --git-dir="$CODE_GIT_CACHE" show "$tools_sha:tools/$name.py" > "$temporary"
    chmod 0400 "$temporary"
    if [ -e "$destination" ] || [ -L "$destination" ]; then
      test -f "$destination" && test ! -L "$destination"
      test "$(stat -c '%U:%G' "$destination")" = root:root
      cmp --silent "$temporary" "$destination"
      rm -f "$temporary"
    else
      mv -T "$temporary" "$destination"
    fi
  done
  COMPONENT_CONTROLLER="$COMPONENT_TOOL_ROOT/$tools_sha/linux_release_activation.py"
  COMPONENT_CLASSIFIER="$COMPONENT_TOOL_ROOT/$tools_sha/classify_release_scope.py"
}
publish_fast_component_ledger() {
  CUTOVER_STEP=publish_component_ledger
  /usr/bin/timeout --signal=TERM --kill-after=5s 120s \
    /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin \
    LANG=C.UTF-8 LC_ALL=C.UTF-8 \
    PROBIGA_DEPLOYMENT_MODE=production \
    PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
    PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
    PROBIGA_COMPONENT_RELEASE_PATH="$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/component-release.json" \
    PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
    "PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
    "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P \
    "$PREPARED_CODE_ROOT/tools/publish_component_release.py" \
    --manifest "$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/component-release.json" \
    --mode publish
  COMPONENT_LEDGER_STATUS=synced
  log_release "component ledger committed and verified before Linux activation"
}
recover_linux_activation_before_inventory() {
  local journal=/var/lib/probiga/linux-activation/transaction.json
  local owner_sha
  if [ -e "$journal" ] || [ -L "$journal" ]; then
    owner_sha="$("$BOOTSTRAP_PYTHON" -I - "$journal" <<'PY'
import hashlib, json, os, re, stat, sys
from pathlib import Path
path = Path(sys.argv[1])
for parent in path.parents:
    info = parent.lstat()
    assert stat.S_ISDIR(info.st_mode) and info.st_uid == 0 and not info.st_mode & 0o022
fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
with os.fdopen(fd, 'rb') as stream:
    info = os.fstat(stream.fileno())
    assert stat.S_ISREG(info.st_mode) and info.st_uid == 0 and info.st_nlink == 1 and stat.S_IMODE(info.st_mode) == 0o600
    content = stream.read(4 * 1024 * 1024 + 1)
    assert len(content) <= 4 * 1024 * 1024
value = json.loads(content)
assert value['schema'] == 'probiga.linux-activation.v1'
seal = value.pop('journal_sha256')
assert seal == hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()
assert re.fullmatch('[0-9a-f]{40}', value['target_sha'])
print(value['target_sha'])
PY
)"
    git --git-dir="$CODE_GIT_CACHE" merge-base --is-ancestor "$owner_sha" "$EXPECTED_SHA"
    # A transaction is interpreted by its own reviewed, sealed controller,
    # even when the next requested main revision changes deployment internals.
    materialize_component_deploy_tools "$owner_sha"
    "$BOOTSTRAP_PYTHON" -I "$COMPONENT_CONTROLLER" recover \
      --health-retries "$HEALTH_RETRIES" \
      --health-interval "$HEALTH_INTERVAL"
  fi
  materialize_component_deploy_tools "$EXPECTED_SHA"
}
resolve_release_execution_scope() {
  local classified_scope="$1"
  case "$classified_scope" in LINUX|COORDINATED) ;; *) return 2 ;; esac
  RELEASE_CLASSIFIED_SCOPE="$classified_scope"
  RELEASE_EXECUTION_SCOPE="$classified_scope"
  RELEASE_SCOPE="$classified_scope"
  RECEIPT_FLAGS=()
  if [ "$RELEASE_MODE" = full ]; then
    # A full request deliberately executes the coordinated database, task,
    # quality, and cross-end transaction even when the path classifier returned
    # LINUX. The component scope remains classifier-owned so a same-SHA retry
    # never changes its immutable manifest identity.
    RELEASE_EXECUTION_SCOPE=COORDINATED
  elif [ "$classified_scope" = COORDINATED ]; then
    if [ "$I_KNOW_DDL_CHANGED" -ne 1 ]; then
      log_release_error \
        "COORDINATED scope requires --full, or --fast --i-know-ddl-changed"
      return 2
    fi
    RELEASE_SCOPE=LINUX
    RELEASE_EXECUTION_SCOPE=LINUX
    RECEIPT_FLAGS=("fast-forced-over-coordinated")
    log_release_warning \
      "fast Linux scope: shared coordinated migrations skipped; native job schema prepared separately"
  else
    RELEASE_SCOPE=LINUX
    RELEASE_EXECUTION_SCOPE=LINUX
  fi
  if [ "$RELEASE_EXECUTION_SCOPE" = LINUX ] && \
    { [ -z "$PREVIOUS_WINDOWS_SHA" ] || \
      [ -z "$PREVIOUS_CONTRACT_SHA" ] || \
      [ ! -f "$RELEASE_ARTIFACT_ROOT/$PREVIOUS_SHA/component-release.json" ]; }; then
    log_release_error \
      "component parent manifest is unavailable; retry with --full"
    return 2
  fi
}
classify_component_release() {
  local windows_manifest_drift=""
  PREVIOUS_WINDOWS_SHA="$(
    controlled_guard_component_sha "$PREVIOUS_SHA" windows 2>/dev/null || true
  )"
  PREVIOUS_CONTRACT_SHA="$(
    controlled_guard_component_sha "$PREVIOUS_SHA" contract 2>/dev/null || true
  )"
  COMPONENT_SCOPE_FILE="$COMPONENT_TOOL_ROOT/$EXPECTED_SHA/scope.json"
  local -a windows_base_args=()
  if [ -n "$PREVIOUS_WINDOWS_SHA" ]; then
    windows_base_args=(--windows-base-sha "$PREVIOUS_WINDOWS_SHA")
  fi
  "$BOOTSTRAP_PYTHON" -I "$COMPONENT_CLASSIFIER" --git-dir "$CODE_GIT_CACHE" \
    --base-sha "$PREVIOUS_SHA" --target-sha "$EXPECTED_SHA" \
    "${windows_base_args[@]}" > "$COMPONENT_SCOPE_FILE"
  chmod 0600 "$COMPONENT_SCOPE_FILE"
  RELEASE_SCOPE="$("$BOOTSTRAP_PYTHON" -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["scope"])' "$COMPONENT_SCOPE_FILE")"
  # A published Windows manifest may have been signed under an older contract
  # schema (v2). Its hash is not comparable with the current classifier, so a
  # code-only Linux delta would otherwise strand the two owners on different
  # contract identities. Re-attest both endpoints with one coordinated build.
  local windows_scope_file="$COMPONENT_TOOL_ROOT/$EXPECTED_SHA/windows-contract.json"
  local windows_manifest="$RELEASE_ARTIFACT_ROOT/$PREVIOUS_WINDOWS_SHA/component-release.json"
  if [ -z "$PREVIOUS_WINDOWS_SHA" ] || [ -z "$PREVIOUS_CONTRACT_SHA" ]; then
    windows_manifest_drift=windows_component_manifest_unavailable
  elif [ -f "$windows_manifest" ]; then
    "$BOOTSTRAP_PYTHON" -I "$COMPONENT_CLASSIFIER" --git-dir "$CODE_GIT_CACHE" \
      --base-sha "$PREVIOUS_WINDOWS_SHA" --target-sha "$PREVIOUS_WINDOWS_SHA" \
      > "$windows_scope_file"
    chmod 0600 "$windows_scope_file"
    local recorded_windows_contract current_windows_contract
    recorded_windows_contract="$("$BOOTSTRAP_PYTHON" -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["contract_sha256"])' "$windows_manifest")"
    current_windows_contract="$("$BOOTSTRAP_PYTHON" -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["contract_sha256"])' "$windows_scope_file")"
    if [ "$recorded_windows_contract" != "$current_windows_contract" ]; then
      windows_manifest_drift=windows_contract_schema_drift
    fi
  else
    windows_manifest_drift=windows_manifest_unavailable
  fi
  if [ -n "$windows_manifest_drift" ]; then
    printf 'release_scope_warning reason=%s classified_scope=%s\n' \
      "$windows_manifest_drift" "$RELEASE_SCOPE" >&2
    if [ "$STRICT_WINDOWS_MANIFEST" -eq 1 ]; then
      RELEASE_SCOPE=COORDINATED
      printf 'release_scope_override=COORDINATED reason=%s strict=true\n' \
        "$windows_manifest_drift" >&2
    fi
  fi
  case "$RELEASE_SCOPE" in
    LINUX)
      TARGET_WINDOWS_SHA="$PREVIOUS_WINDOWS_SHA"
      TARGET_CONTRACT_SHA="$PREVIOUS_CONTRACT_SHA"
      ;;
    COORDINATED) ;;
    *) return 2 ;;
  esac
  printf 'release_scope=%s previous_linux=%s previous_windows=%s previous_contract=%s target_linux=%s\n' \
    "$RELEASE_SCOPE" "$PREVIOUS_SHA" "$PREVIOUS_WINDOWS_SHA" "$PREVIOUS_CONTRACT_SHA" "$EXPECTED_SHA"
  resolve_release_execution_scope "$RELEASE_SCOPE"
  log_release \
    "classification complete classified_scope=$RELEASE_CLASSIFIED_SCOPE execution_scope=$RELEASE_EXECUTION_SCOPE"
}
prepare_component_release_manifest() {
  local publication_mode
  local -a publication_modes=()
  if [ "${RELEASE_SCOPE:-COORDINATED}" = COORDINATED ]; then
    publication_modes=(initialize publish)
  else
    publication_modes=(publish)
  fi
  "$BOOTSTRAP_PYTHON" -I -B - "$CODE_VALIDATION_ROOT" "$EXPECTED_SHA" "$PREVIOUS_SHA" \
    "$COMPONENT_SCOPE_FILE" "$RELEASE_ARTIFACT_ROOT" "$RELEASE_SCOPE" <<'PY'
import json, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from server.common.component_release import _trusted_read, build_component_release, write_component_release
target, previous, report_file, root, release_scope = sys.argv[2:]
report = json.loads(Path(report_file).read_bytes())
assert report['base_sha'] == previous and report['target_sha'] == target
path = Path(root) / target / 'component-release.json'
parent = Path(root) / previous / 'component-release.json'
if path.exists() or path.is_symlink():
    current = _trusted_read(path)
    assert current['linux_build_sha'] == target
    assert current['contract_sha256'] == report['contract_sha256']
    if target != previous:
        assert current['parent_linux_build_sha'] == previous
        assert current['scope'] == release_scope
        if release_scope == 'LINUX':
            old = _trusted_read(parent)
            assert all(current[key] == old[key] for key in ('windows_build_sha', 'contract_build_sha'))
else:
    scope = release_scope
    windows = contract = target
    if scope == 'LINUX':
        old = _trusted_read(parent)
        assert old['linux_build_sha'] == previous
        windows, contract = old['windows_build_sha'], old['contract_build_sha']
    write_component_release(path, build_component_release(linux_build_sha=target,
        windows_build_sha=windows, contract_build_sha=contract,
        parent_linux_build_sha=previous, contract_sha256=report['contract_sha256'], scope=scope))
    _trusted_read(path)
PY
  if [ "$RELEASE_MODE" = fast ]; then
    /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
      PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
      PROBIGA_COMPONENT_RELEASE_PATH="$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/component-release.json" \
      "PYTHONPATH=$ADATA_SOURCE:$CODE_VALIDATION_ROOT" \
      "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P \
      "$CODE_VALIDATION_ROOT/tools/publish_component_release.py" \
      --manifest "$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/component-release.json" \
      --mode sign
    COMPONENT_LEDGER_STATUS=signed
  else
    for publication_mode in "${publication_modes[@]}"; do
      /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin \
        PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
        PROBIGA_DEPLOYMENT_MODE=production PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
        PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
        PROBIGA_COMPONENT_RELEASE_PATH="$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/component-release.json" \
        "PYTHONPATH=$ADATA_SOURCE:$CODE_VALIDATION_ROOT" \
        "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P \
        "$CODE_VALIDATION_ROOT/tools/publish_component_release.py" \
        --manifest "$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/component-release.json" \
        --mode "$publication_mode"
    done
    COMPONENT_LEDGER_STATUS=synced
  fi
}
linux_release_failure() {
  local failed_status="$1"
  local failed_command="${BASH_COMMAND:0:300}"
  trap '' TERM INT HUP
  trap - ERR
  log_release_error \
    "fast mode failed at: $failed_command (status=$failed_status)"
  if [ "$CUTOVER_STEP" = prepare_native_research_job_schema ]; then
    log_release_error \
      "Native job schema failed. Keep task 70 paused, retain additive columns/index, verify prior DDL owner terminal, then retry the same Linux release. Do not switch to --full."
  else
    log_release_error \
      "If this is a schema-related error, retry with: $EXPECTED_SHA --full"
  fi
  # Only the Linux controller can restore its transaction; the coordinated
  # rollback function creates QMT/SQL recovery effects and is never used here.
  "$BOOTSTRAP_PYTHON" -I "$COMPONENT_CONTROLLER" recover \
    --health-retries "$HEALTH_RETRIES" \
    --health-interval "$HEALTH_INTERVAL" || true
  exit "$failed_status"
}
check_fast_release_schema() {
  local guard_output
  local guard_status
  CUTOVER_STEP=fast_release_schema_guard
  guard_status=0
  if guard_output="$(
    cd "$PREPARED_CODE_ROOT" &&
      /usr/bin/timeout --signal=TERM --kill-after=2s \
        "$FAST_SCHEMA_GUARD_TIMEOUT" /usr/bin/env -i \
        PATH=/usr/sbin:/usr/bin:/sbin:/bin \
        GIT_OPTIONAL_LOCKS=0 PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
        "PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
        "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P \
        "$PREPARED_CODE_ROOT/tools/check_schema_expected.py" --json
  )"; then
    printf '%s' "$guard_output" | "$BOOTSTRAP_PYTHON" -I -c \
      'import json,sys; p=json.load(sys.stdin); ok=isinstance(p,dict) and p.get("schema")=="probiga.release-schema-guard.v1" and p.get("status")=="READY" and p.get("read_only") is True and p.get("mismatch_count")==0 and type(p.get("check_count")) is int and p["check_count"]>0; raise SystemExit(0 if ok else 2)' \
      || {
        printf '%s\n' "$guard_output" >&2
        log_release_error \
          "schema guard returned an invalid success contract; retry with --full"
        return 2
      }
    log_release "schema guard passed against the current database"
    return 0
  else
    guard_status=$?
  fi
  printf '%s\n' "$guard_output" >&2
  case "$guard_status" in
    2)
      log_release_error \
        "schema mismatch: code expects tables or columns not present in the database"
      log_release_error "retry with --full to run the coordinated schema path"
      return 2
      ;;
    3)
      log_release_warning \
        "schema guard skipped because the database boundary is unavailable"
      return 0
      ;;
    124|137)
      log_release_error \
        "schema guard exceeded $FAST_SCHEMA_GUARD_TIMEOUT; retry with --full"
      return 2
      ;;
    *)
      log_release_error \
        "schema guard failed with exit=$guard_status; retry with --full"
      return "$guard_status"
      ;;
  esac
}
activate_linux_release() {
  local prepared_dir="$COMPONENT_TOOL_ROOT/$EXPECTED_SHA/prepared"
  local -a ai_arguments=()
  local -a receipt_arguments=()
  local receipt_flag
  install -d -o root -g root -m 0700 "$prepared_dir"
  install -o root -g root -m 0600 "$PREPARED_MAIN_DROPIN" "$prepared_dir/main.conf"
  install -o root -g root -m 0600 "$PREPARED_SCHEDULER_DROPIN" "$prepared_dir/scheduler.service"
  install -o root -g root -m 0600 "$PREPARED_SCHEDULER_RESOURCES" "$prepared_dir/resources.conf"
  if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
    install -o root -g root -m 0600 "$PREPARED_AI_WORKER_DROPIN" "$prepared_dir/ai.conf"
    ai_arguments=(--ai-source "$prepared_dir/ai.conf")
  fi
  for receipt_flag in "${RECEIPT_FLAGS[@]}"; do
    receipt_arguments+=(--receipt-flag "$receipt_flag")
  done
  "$BOOTSTRAP_PYTHON" -I "$COMPONENT_CONTROLLER" activate \
    --target-sha "$EXPECTED_SHA" --previous-sha "$PREVIOUS_SHA" \
    --health-retries "$HEALTH_RETRIES" \
    --health-interval "$HEALTH_INTERVAL" \
    --release-mode "$RELEASE_MODE" \
    --classified-scope "$RELEASE_CLASSIFIED_SCOPE" \
    --ledger-status "$COMPONENT_LEDGER_STATUS" \
    "${receipt_arguments[@]}" \
    --main-source "$prepared_dir/main.conf" \
    --scheduler-source "$prepared_dir/scheduler.service" \
    --resources-source "$prepared_dir/resources.conf" "${ai_arguments[@]}"
  DEPLOY_SUCCEEDED=1
  trap - ERR TERM INT HUP
}
DEPLOY_MAIN_BASHPID="$BASHPID"
DEPLOY_STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
RECEIPT_ID="${EXPECTED_SHA}-$(date -u +%Y%m%dT%H%M%SZ)"
# Keep one sanitized diagnostic descriptor attached to the authenticated caller.
# The rollback handler deliberately detaches stdout/stderr so a closed SSH
# transport cannot interrupt recovery.  Descriptor 6 is used only for the
# bounded failure checkpoint below; no command output, SQL, or credentials are
# ever copied to it.
exec 6>&2
sudo mkdir -p "$RECEIPT_DIR"
sudo chown root:root "$RECEIPT_DIR"
sudo chmod 0700 "$RECEIPT_DIR"
render_receipt_file() {
  local status="$1"
  local active_sha="$2"
  local output_file="$3"
  local ended_at
  local receipt_scope="${RELEASE_CLASSIFIED_SCOPE:-UNCLASSIFIED}"
  local execution_scope="${RELEASE_EXECUTION_SCOPE:-UNCLASSIFIED}"
  local flags_json='[]'
  local lite_manifest_json='null'
  ended_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  if [ "${#RECEIPT_FLAGS[@]}" -gt 0 ]; then
    flags_json='["fast-forced-over-coordinated"]'
  fi
  if [ "$RELEASE_MODE" = fast ]; then
    lite_manifest_json='"component-release-lite.json"'
  fi
  printf '{"schema_version":"probiga.deploy-receipt.v4","status":"%s","mode":"%s","scope":"%s","execution_scope":"%s","flags":%s,"sha":"%s","signed_manifest":"component-release.json","lite_manifest":%s,"ledger":"%s","expected_sha":"%s","previous_sha":"%s","active_sha":"%s","expected_input_lock_sha256":"%s","previous_input_lock_sha256":"%s","active_input_lock_sha256":"%s","expected_resolved_freeze_sha256":"%s","previous_resolved_freeze_sha256":"%s","active_resolved_freeze_sha256":"%s","expected_wheel_manifest_sha256":"%s","expected_adata_sha":"%s","expected_adata_tree_sha256":"%s","previous_adata_sha":"%s","previous_adata_tree_sha256":"%s","active_adata_sha":"%s","active_adata_tree_sha256":"%s","started_at":"%s","ended_at":"%s"}\n' \
    "$status" "$RELEASE_MODE" "$receipt_scope" "$execution_scope" \
    "$flags_json" "$EXPECTED_SHA" "$lite_manifest_json" \
    "$COMPONENT_LEDGER_STATUS" \
    "$EXPECTED_SHA" "$PREVIOUS_SHA" "$active_sha" \
    "$EXPECTED_INPUT_LOCK_SHA256" \
    "${PREVIOUS_INPUT_LOCK_SHA256:-}" \
    "${ACTIVE_INPUT_LOCK_SHA256:-}" \
    "${EXPECTED_RESOLVED_FREEZE_SHA256:-}" \
    "${PREVIOUS_RESOLVED_FREEZE_SHA256:-}" \
    "${ACTIVE_RESOLVED_FREEZE_SHA256:-}" \
    "${EXPECTED_WHEEL_MANIFEST_SHA256:-}" "$EXPECTED_ADATA_SHA" \
    "$EXPECTED_ADATA_TREE_SHA256" "${PREVIOUS_ADATA_SHA:-}" \
    "${PREVIOUS_ADATA_TREE_SHA256:-}" "${ACTIVE_ADATA_SHA:-}" \
    "${ACTIVE_ADATA_TREE_SHA256:-}" \
    "$DEPLOY_STARTED_AT" "$ended_at" \
    > "$output_file" || return 1
  return 0
}
write_receipt() {
  local status="$1"
  local active_sha="$2"
  local receipt_tmp
  receipt_tmp="$(sudo mktemp \
    "$RECEIPT_DIR/.${RECEIPT_ID}.XXXXXX")" || return 1
  if ! render_receipt_file "$status" "$active_sha" "$receipt_tmp"; then
    sudo rm -f "$receipt_tmp"
    return 1
  fi
  if ! sudo chmod 0600 "$receipt_tmp" || \
    ! sudo mv -f "$receipt_tmp" "$RECEIPT_DIR/$RECEIPT_ID.json"; then
    sudo rm -f "$receipt_tmp"
    return 1
  fi
}
persist_deploy_failure_audit() {
  local audit_sha
  local audit_target
  local audit_tmp
  local cutover_started=false
  local failed_line="$3"
  local failed_status="$4"
  local phase="$1"
  local recorded_at
  local step="$2"
  case "$phase" in preflight|preparation|cutover) ;; *) return 1 ;; esac
  [[ "$step" =~ ^[a-z0-9][a-z0-9_]*$ ]] || step=unknown
  [[ "$failed_line" =~ ^[0-9]+$ ]] || return 1
  [[ "$failed_status" =~ ^[0-9]+$ ]] || return 1
  test "$failed_status" -le 255 || return 1
  if [ "$phase" = cutover ]; then
    cutover_started=true
  fi
  recorded_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)" || return 1
  test ! -L "$DEPLOY_FAILURE_AUDIT_DIR" || return 1
  install -d -o root -g root -m 0700 "$DEPLOY_FAILURE_AUDIT_DIR" || return 1
  test "$(readlink -f "$DEPLOY_FAILURE_AUDIT_DIR")" = \
    "$DEPLOY_FAILURE_AUDIT_DIR" || return 1
  test "$(stat -c '%U:%G' "$DEPLOY_FAILURE_AUDIT_DIR")" = root:root || return 1
  test "$(stat -c '%a' "$DEPLOY_FAILURE_AUDIT_DIR")" = 700 || return 1
  audit_tmp="$(mktemp "$DEPLOY_FAILURE_AUDIT_DIR/.failure.XXXXXX")" || return 1
  if ! printf '{"schema_version":"probiga.production-deploy-failure-audit.v1","phase":"%s","cutover_step":"%s","cutover_started":%s,"line":%s,"status":%s,"expected_sha":"%s","previous_sha":"%s","started_at":"%s","recorded_at":"%s"}\n' \
      "$phase" "$step" "$cutover_started" "$failed_line" "$failed_status" \
      "$EXPECTED_SHA" "$PREVIOUS_SHA" "$DEPLOY_STARTED_AT" "$recorded_at" \
      > "$audit_tmp" || \
    ! chown root:root "$audit_tmp" || ! chmod 0444 "$audit_tmp" || \
    ! sync -f "$audit_tmp"; then
    rm -f -- "$audit_tmp"
    return 1
  fi
  if ! audit_sha="$(sha256sum "$audit_tmp" | cut -d' ' -f1)"; then
    rm -f -- "$audit_tmp"
    return 1
  fi
  if [[ ! "$audit_sha" =~ ^[0-9a-f]{64}$ ]]; then
    rm -f -- "$audit_tmp"
    return 1
  fi
  audit_target="$DEPLOY_FAILURE_AUDIT_DIR/$RECEIPT_ID-failure-$audit_sha.json"
  if [ -e "$audit_target" ] || [ -L "$audit_target" ]; then
    if ! test -f "$audit_target" || test -L "$audit_target" || \
      ! cmp --silent "$audit_tmp" "$audit_target"; then
        rm -f -- "$audit_tmp"
        return 1
    fi
    rm -f -- "$audit_tmp" || return 1
  else
    if ! mv -fT "$audit_tmp" "$audit_target"; then
      rm -f -- "$audit_tmp"
      return 1
    fi
  fi
  test "$(stat -c '%U:%G' "$audit_target")" = root:root || return 1
  test "$(stat -c '%a' "$audit_target")" = 444 || return 1
  test "$(sha256sum "$audit_target" | cut -d' ' -f1)" = "$audit_sha" || return 1
  sync -f "$DEPLOY_FAILURE_AUDIT_DIR" || return 1
  printf '%s\n' "$audit_sha"
}
emit_deploy_failure_checkpoint() {
  local audit_sha="${5:-unavailable}"
  local expected_sha="${EXPECTED_SHA:-unavailable}"
  local failed_line="$3"
  local failed_status="$4"
  local phase="$1"
  local previous_sha="${PREVIOUS_SHA:-unavailable}"
  local step="$2"
  case "$phase" in preflight|preparation|cutover) ;; *) phase=unknown ;; esac
  [[ "$step" =~ ^[a-z0-9][a-z0-9_]*$ ]] || step=unknown
  [[ "$failed_line" =~ ^[0-9]+$ ]] || failed_line=0
  if [[ ! "$failed_status" =~ ^[0-9]+$ ]] || \
    [ "$failed_status" -gt 255 ]; then
    failed_status=255
  fi
  [[ "$expected_sha" =~ ^[0-9a-f]{40}$ ]] || expected_sha=unavailable
  [[ "$previous_sha" =~ ^[0-9a-f]{40}$ ]] || previous_sha=unavailable
  [[ "$audit_sha" =~ ^[0-9a-f]{64}$ ]] || audit_sha=unavailable
  printf 'deploy_failure_checkpoint schema=probiga.production-deploy-failure-audit.v1 phase=%s cutover_step=%s line=%s status=%s expected_sha=%s previous_sha=%s audit_sha256=%s\n' \
    "$phase" "$step" "$failed_line" "$failed_status" "$expected_sha" \
    "$previous_sha" "$audit_sha" \
    >&6 || true
}
persist_deployed_receipt_pending() {
  local pending_tmp
  local sha_tmp
  activation_snapshot_validate "$EXPECTED_SHA" >/dev/null || return 1
  activation_snapshot_validate_governance_new || return 1
  pending_tmp="$(mktemp "$ACTIVATION_UNIT_SNAPSHOT_DIR/.receipt.XXXXXX")" || \
    return 1
  sha_tmp="$(mktemp "$ACTIVATION_UNIT_SNAPSHOT_DIR/.receipt-sha.XXXXXX")" || {
    rm -f -- "$pending_tmp"
    return 1
  }
  if ! render_receipt_file DEPLOYED "$EXPECTED_SHA" "$pending_tmp" || \
    ! chown root:root "$pending_tmp" || ! chmod 0600 "$pending_tmp" || \
    ! printf '%s\n' "$(sha256sum "$pending_tmp" | cut -d' ' -f1)" \
      > "$sha_tmp" || ! chown root:root "$sha_tmp" || ! chmod 0600 "$sha_tmp" || \
    ! sync -f "$pending_tmp" || ! sync -f "$sha_tmp" || \
    ! mv -fT "$pending_tmp" "$ACTIVATION_RECEIPT_PENDING" || \
    ! mv -fT "$sha_tmp" "$ACTIVATION_RECEIPT_PENDING_SHA" || \
    ! sync -f "$ACTIVATION_UNIT_SNAPSHOT_DIR"; then
    rm -f -- "$pending_tmp" "$sha_tmp"
    return 1
  fi
  activation_snapshot_validate_receipt_pending "$EXPECTED_SHA" || return 1
  return 0
}
detach_failure_handler_from_transport() {
  # Failure handling must converge even after GitHub closes the SSH transport.
  # Ignore any repeated termination signal and detach output before a builtin or
  # external command can die on SIGPIPE or report a false mutation failure.
  trap '' PIPE TERM INT HUP
  trap - ERR
  set +e
  exec >/dev/null 2>&1
}
precutover_failure() {
  local failure_audit_sha=""
  local failed_status="$1"
  local failed_line="$2"
  if [ "$BASHPID" != "$DEPLOY_MAIN_BASHPID" ]; then
    trap - ERR TERM INT HUP
    exit "$failed_status"
  fi
  detach_failure_handler_from_transport
  set +e
  if [ "${DEPLOY_SUCCEEDED:-0}" -eq 1 ]; then
    exit "$failed_status"
  fi
  failure_audit_sha="$(persist_deploy_failure_audit preflight \
    "${CUTOVER_STEP:-unknown}" "$failed_line" "$failed_status" 2>/dev/null)" || \
    failure_audit_sha=unavailable
  emit_deploy_failure_checkpoint preflight "${CUTOVER_STEP:-unknown}" \
    "$failed_line" "$failed_status" "$failure_audit_sha"
  printf 'deploy_failure phase=preflight line=%s status=%s\n' \
    "$failed_line" "$failed_status" >&2
  write_receipt "PREFLIGHT_FAILED" "$PREVIOUS_SHA" || true
  exit "$failed_status"
}
v2_recovery_failure() {
  local failed_status="$1"
  local failed_line="$2"
  local recovery_step="${V2_RECOVERY_STEP:-unknown}"
  local audit_recovery_step=unknown
  if [[ "$recovery_step" =~ ^[a-z0-9][a-z0-9-]*$ ]]; then
    audit_recovery_step="$recovery_step"
    CUTOVER_STEP="v2_${recovery_step//-/_}"
  else
    CUTOVER_STEP=v2_unknown
  fi
  printf 'v2 recovery failed step=%s\n' "$audit_recovery_step" >&7 || true
  precutover_failure "$failed_status" "$failed_line"
}
trap 'precutover_failure "$?" "$LINENO"' ERR
trap 'precutover_failure 143 "$LINENO"' TERM
trap 'precutover_failure 130 "$LINENO"' INT
trap 'precutover_failure 129 "$LINENO"' HUP
MAIN_SERVICE=probiga
STRATEGY_GOVERNANCE_MODE=REQUIRED
if [ ! -e /etc/probiga/mysql-trigger-admin.ini ] && \
  [ ! -L /etc/probiga/mysql-trigger-admin.ini ] && \
  [ ! -e /etc/probiga/mysql-migrator.ini ] && \
  [ ! -L /etc/probiga/mysql-migrator.ini ] && \
  [ ! -e /home/probiga-deploy/.probiga-db-boundary-stage ] && \
  [ ! -L /home/probiga-deploy/.probiga-db-boundary-stage ]; then
  # The ordinary application account can install additive governance tables,
  # columns and indexes, but it cannot create the reviewed trigger boundary.
  # Keep the release usable in an explicit fail-closed mode until the fixed
  # database identities are provisioned; never represent this as READY.
  STRATEGY_GOVERNANCE_MODE=DEFERRED_DB
fi
readonly STRATEGY_GOVERNANCE_MODE
SERVICE_USER="$(systemctl show -p User --value "$MAIN_SERVICE")"
test -n "$SERVICE_USER"
test "$SERVICE_USER" != root
# Recover before reading old service/drop-in identities: an interrupted Linux
# cutover can legitimately leave a mixed set until its independent journal runs.
recover_linux_activation_before_inventory
prepare_qmt_announcement_checkpoint_root
prepare_qmt_full_market_history_state_root
prepare_qmt_local_gap_repair_state_root
migrate_legacy_flow_progress inspect
prepare_probiga_job_log_root
prepare_data_acceptance_root
materialize_controlled_governance_contract_tool "$EXPECTED_SHA"
if [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ] && \
  [ -d "$ACTIVATION_UNIT_SNAPSHOT_DIR" ] && \
  [ ! -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" ] && \
  [ -f "$ACTIVATION_UNIT_SNAPSHOT_PHASE" ] && \
  [ ! -L "$ACTIVATION_UNIT_SNAPSHOT_PHASE" ] && \
  { [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = new-runtime-verified ] || \
    [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = finalized ]; }; then
  CUTOVER_STEP=v2_forward_finalize_recovery
  trap '' TERM INT HUP
  controlled_v2_forward_finalize_recovery >/dev/null 2>&1
  if [ "$V2_FORWARD_FINALIZED_SHA" = "$EXPECTED_SHA" ] && \
    [ "$V2_FORWARD_FINALIZED_REQUEST_MATCH" -eq 1 ]; then
    trap - ERR TERM INT HUP
    exit 0
  fi
  trap 'precutover_failure 143 "$LINENO"' TERM
  trap 'precutover_failure 130 "$LINENO"' INT
  trap 'precutover_failure 129 "$LINENO"' HUP
fi
if { [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ] || \
    [ "$DEPLOY_ARTIFACT_MODE" = static-wheel-lock-v2 ]; } && \
  { [ -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" ] || \
    [ -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" ]; } && \
  { [ -e "$DATABASE_WRITER_GUARD_FILE" ] || \
    [ -L "$DATABASE_WRITER_GUARD_FILE" ] || \
    [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ] || \
      { [ -f "$ACTIVATION_UNIT_SNAPSHOT_PHASE" ] && \
      [ ! -L "$ACTIVATION_UNIT_SNAPSHOT_PHASE" ] && \
      { [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = prepared ] || \
        [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = \
          runtime-units-installing ] || \
        [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = \
          runtime-units-installed ] || \
        [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = restoring-old ] || \
        [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = old-set-restored ] || \
        [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = old-runtime-verified ] || \
        [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = \
          restoring-new-no-receipt ] || \
        [ "$(<"$ACTIVATION_UNIT_SNAPSHOT_PHASE")" = \
          new-runtime-preserved-no-receipt ]; }; }; }; then
  if controlled_guard_assert_storage && \
    pending_guarded_release="$(activation_snapshot_recorded_release)" && \
    [ "$pending_guarded_release" != "$EXPECTED_SHA" ] && \
    git --git-dir="$CODE_GIT_CACHE" merge-base --is-ancestor \
      "$pending_guarded_release" "$EXPECTED_SHA" && \
    activation_snapshot_validate_new "$pending_guarded_release" && \
    pending_task_snapshots="$(controlled_guard_forward_task_snapshot_state "$pending_guarded_release")" && \
    [ "$pending_task_snapshots" != complete ]; then
    printf 'Activation requires --recover-database-guard %s before deployment\n' \
      "$pending_guarded_release" >&2
    exit 2
  fi
  CUTOVER_STEP=v2_rollback_only_recovery
  # This bounded recovery owns a durable journal and must converge after the
  # caller disconnects.  Do not let transport signals interrupt it between
  # fencing and old-runtime verification; ERR still fails closed.
  trap '' TERM INT HUP
  V2_RECOVERY_STEP=dispatch
  # Keep the recovery call out of an if/!/|| condition: Bash disables errexit
  # throughout every nested helper in those contexts.  A dedicated descriptor
  # preserves one sanitized checkpoint while ordinary recovery output remains
  # detached from a transport which may close at any time.
  exec 7>&2
  trap 'v2_recovery_failure "$?" "$LINENO"' ERR
  controlled_v2_rollback_only_recovery >/dev/null 2>&1
  exec 7>&-
  trap 'precutover_failure "$?" "$LINENO"' ERR
  trap 'precutover_failure 143 "$LINENO"' TERM
  trap 'precutover_failure 130 "$LINENO"' INT
  trap 'precutover_failure 129 "$LINENO"' HUP
fi
BUILD_USER=probiga-build
test "$BUILD_USER" != "$SERVICE_USER"
test "$BUILD_USER" != root
if ! id "$BUILD_USER" >/dev/null 2>&1 && \
  [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ]; then
  # The stable v2 broker predates the dedicated package-build identity.  It is
  # safe for the root engine to provision this non-login account once; no
  # credential, home directory, role, or service permission is granted.
  /usr/sbin/useradd --system --no-create-home --home-dir /var/empty \
    --shell /usr/sbin/nologin "$BUILD_USER"
fi
id "$BUILD_USER" >/dev/null 2>&1 || {
  echo "dedicated non-login build account probiga-build is required" >&2
  exit 2
}
test "$(id -u "$BUILD_USER")" -ne 0
BUILD_SHELL="$(getent passwd "$BUILD_USER" | cut -d: -f7)"
case "$BUILD_SHELL" in
  /usr/sbin/nologin|/sbin/nologin|/bin/false) ;;
  *) echo "probiga-build must use a non-login shell" >&2; exit 2 ;;
esac
sudo -u "$SERVICE_USER" test ! -w /opt/ProBigA
test "$(systemctl show -p LoadState --value "$MAIN_SERVICE")" = loaded
PREVIOUS_MAIN_OBSERVED_ACTIVE_STATE="$(systemctl show \
  -p ActiveState --value "$MAIN_SERVICE")"
PREVIOUS_MAIN_ACTIVE_STATE="$PREVIOUS_MAIN_OBSERVED_ACTIVE_STATE"
PREVIOUS_MAIN_UNIT_FILE_STATE="$(systemctl show \
  -p UnitFileState --value "$MAIN_SERVICE")"
PREVIOUS_MAIN_WAS_STOPPED=0
PREVIOUS_MAIN_NEEDS_FAILED_RESET=0
case "$PREVIOUS_MAIN_ACTIVE_STATE" in
  active) ;;
  inactive) PREVIOUS_MAIN_WAS_STOPPED=1 ;;
  failed)
    # A failed unit with no process is a stopped runtime.  Normalize the
    # rollback contract to inactive after its immutable identity is proven;
    # never revive it merely to inspect /proc or an HTTP endpoint.
    PREVIOUS_MAIN_WAS_STOPPED=1
    PREVIOUS_MAIN_NEEDS_FAILED_RESET=1
    PREVIOUS_MAIN_ACTIVE_STATE=inactive
    ;;
  *)
    echo "probiga service has unsupported active state" >&2
    exit 2
    ;;
esac
PREVIOUS_MAIN_ENABLED=0
  case "$PREVIOUS_MAIN_UNIT_FILE_STATE" in
    enabled) PREVIOUS_MAIN_ENABLED=1 ;;
    disabled) ;;
    masked|masked-runtime|static|linked|linked-runtime|alias|indirect|generated)
      echo "probiga service unit-file state is intentionally blocked" >&2
      exit 2
      ;;
  *)
    echo "probiga service has unsupported unit-file state" >&2
    exit 2
    ;;
esac
AI_WORKER_SERVICE=probiga-ai-recommendation-worker.service
AI_WORKER_TIMER=probiga-ai-recommendation-worker.timer
AI_WORKER_DROPIN=/etc/systemd/system/probiga-ai-recommendation-worker.service.d/release-runtime.conf
SCHEDULER_UNIT=/etc/systemd/system/probiga-scheduler.service
MAIN_RELEASE_DROPIN=/etc/systemd/system/probiga.service.d/scheduler.conf
if [ -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" ] || \
  [ -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" ]; then
  if [ "$V2_FORWARD_PRESERVED_NO_RECEIPT_SHA" = "$EXPECTED_SHA" ]; then
    controlled_v2_assert_preserved_no_receipt_transaction "$EXPECTED_SHA"
  else
    if [ -e "$DATABASE_WRITER_GUARD_FILE" ] || \
      [ -L "$DATABASE_WRITER_GUARD_FILE" ] || \
      [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
      [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
      echo "persistent activation transaction requires controlled recovery" >&2
      false
    fi
    activation_snapshot_remove_finalized_before_deploy
  fi
fi
if [ -e "$DATABASE_WRITER_GUARD_FILE" ] || \
  [ -L "$DATABASE_WRITER_GUARD_FILE" ] || \
  [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
  [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
  if [ "$V2_FORWARD_PRESERVED_NO_RECEIPT_SHA" = "$EXPECTED_SHA" ]; then
    controlled_v2_assert_preserved_no_receipt_transaction "$EXPECTED_SHA"
  else
    echo "persistent database writer guard/restore state requires controlled recovery" >&2
    false
  fi
fi
LEGACY_MAIN_OVERRIDE_DROPINS=(
  /etc/systemd/system/probiga.service.d/release.conf
  /etc/systemd/system/probiga.service.d/release-path.conf
  /etc/systemd/system/probiga.service.d/release-revision.conf
  /etc/systemd/system/probiga.service.d/zz-probiga-env.conf
)
MAIN_LIMITS_DROPIN=/etc/systemd/system/probiga.service.d/limits.conf
MAIN_MARKET_RADAR_DROPIN=/etc/systemd/system/probiga.service.d/market-radar.conf
MAIN_SERVICE_USER_DROPIN=/etc/systemd/system/probiga.service.d/service-user.conf
LEGACY_SCHEDULER_OVERRIDE_DROPINS=(
  /etc/systemd/system/probiga-scheduler.service.d/release.conf
  /etc/systemd/system/probiga-scheduler.service.d/release-path.conf
  /etc/systemd/system/probiga-scheduler.service.d/release-revision.conf
  /etc/systemd/system/probiga-scheduler.service.d/zz-probiga-env.conf
)
SCHEDULER_LIMITS_DROPIN=/etc/systemd/system/probiga-scheduler.service.d/limits.conf
SCHEDULER_RESOURCE_DROPIN=/etc/systemd/system/probiga-scheduler.service.d/release.conf
STATIC_RELEASE_LINK=/opt/ProBigA-current
LEGACY_ADATA_REPOSITORY=/opt/ProBigA/adata
LEGACY_STATE_DIR="$RECEIPT_DIR/legacy-state-$RECEIPT_ID"
quarantine_unsafe_untracked_release_files() {
  declare -A unsafe_paths=()
  local candidate
  local code_root
  local manifest_file
  local relative_path
  local source_path
  local target_path
  local target_parent
  local digest
  local metadata

  collect_untracked_candidate() {
    candidate="$1"
    relative_path="${candidate#./}"
    case "$relative_path" in
      ''|.|/*|..|../*|*/..|*/../*)
        echo "unsafe quarantine path: $relative_path" >&2
        return 2
        ;;
    esac
    if git ls-files --error-unmatch -- "$relative_path" >/dev/null 2>&1; then
      return 0
    fi
    unsafe_paths["$relative_path"]=1
  }

  # Production code/config/evidence roots must contain exactly the Git release.
  # Preserve every non-ignored legacy file from those roots outside the
  # checkout, including harmless-looking .bak files which still make the
  # release identity unverifiable.
  while IFS= read -r -d '' candidate; do
    collect_untracked_candidate "$candidate"
  done < <(git ls-files --others --exclude-standard -z -- \
    server biz integrations tools scripts strategies versions \
    artifacts/trading_v4 artifacts/trading_v5 artifacts/trading_v6 \
    .github deploy requirements-platform.txt .gitattributes .gitignore \
    sitecustomize.py usercustomize.py \
    ':(top,glob)*.py' ':(top,glob)*.pyw' ':(top,glob)*.pyd' \
    ':(top,glob)*.so' ':(top,glob)*/__init__.py' \
    ':(top,glob)*/__init__*.pyc' ':(top,glob)*/__init__*.pyd' \
    ':(top,glob)*/__init__*.so')

  # Git ignores bytecode and some local helpers, but Python can still import
  # them. Include those executable shadows even though status omits them.
  while IFS= read -r -d '' candidate; do
    collect_untracked_candidate "$candidate"
  done < <(find . -maxdepth 1 \( -type f -o -type l \) \
    \( -name '*.py' -o -name '*.pyw' -o -name '*.pyc' \
    -o -name '*.pyo' -o -name '*.pyd' -o -name '*.so' \) -print0)

  for code_root in server biz integrations tools scripts strategies versions; do
    if [ ! -d "$code_root" ]; then
      continue
    fi
    while IFS= read -r -d '' candidate; do
      collect_untracked_candidate "$candidate"
    done < <(find "$code_root" \( -type f -o -type l \) \
      \( -name '*.py' -o -name '*.pyw' -o -name '*.pyc' \
      -o -name '*.pyo' -o -name '*.pyd' -o -name '*.so' \) -print0)
  done

  while IFS= read -r -d '' candidate; do
    collect_untracked_candidate "$candidate"
  done < <(find . -mindepth 2 -maxdepth 2 \( -type f -o -type l \) \
    \( -name '__init__.py' -o -name '*.pyc' -o -name '*.pyo' \
    -o -name '__init__*.pyd' -o -name '__init__*.so' \) -print0)

  if [ "${#unsafe_paths[@]}" -eq 0 ]; then
    return 0
  fi

  mkdir -p "$LEGACY_STATE_DIR/untracked-release-files"
  chown root:root "$LEGACY_STATE_DIR" \
    "$LEGACY_STATE_DIR/untracked-release-files"
  chmod 0700 "$LEGACY_STATE_DIR" \
    "$LEGACY_STATE_DIR/untracked-release-files"
  manifest_file="$LEGACY_STATE_DIR/untracked-release-files.manifest"
  : > "$manifest_file"
  chmod 0600 "$manifest_file"
  for relative_path in "${!unsafe_paths[@]}"; do
    source_path="$REPOSITORY_ROOT/$relative_path"
    target_path="$LEGACY_STATE_DIR/untracked-release-files/$relative_path"
    target_parent="$(dirname "$target_path")"
    mkdir -p "$target_parent"
    chmod 0700 "$target_parent"
    if [ -L "$source_path" ]; then
      digest="$(readlink -- "$source_path" | sha256sum | cut -d' ' -f1)"
    else
      digest="$(sha256sum -- "$source_path" | cut -d' ' -f1)"
    fi
    metadata="$(stat -c '%F|%a|%U:%G|%s|%y' -- "$source_path")"
    printf 'path=%q\tsha256=%s\tstat=%q\n' \
      "$relative_path" "$digest" "$metadata" >> "$manifest_file"
    mv -- "$source_path" "$target_path"
    chown -h root:root -- "$target_path"
    if [ ! -L "$target_path" ]; then
      chmod 0600 -- "$target_path"
    fi
    echo "Quarantined unsafe untracked release file: $relative_path" >&2
  done
  chown -R root:root "$LEGACY_STATE_DIR/untracked-release-files"
  chmod 0600 "$manifest_file"
}
RELEASE_VENV_RETENTION=2
CODE_RELEASE_RETENTION=2
PREBUILD_MIN_AVAILABLE_BYTES=524288000
PREBUILD_WARN_AVAILABLE_BYTES=2147483648

path_is_runtime_referenced() {
  local candidate="$1"
  local proc_dir
  local resolved
  for proc_dir in /proc/[0-9]*; do
    [ -d "$proc_dir" ] || continue
    if [ -r "$proc_dir/cmdline" ] && \
      grep -aFq -- "$candidate" "$proc_dir/cmdline"; then
      return 0
    fi
    if [ -r "$proc_dir/environ" ] && \
      grep -aFq -- "$candidate" "$proc_dir/environ"; then
      return 0
    fi
    resolved="$(readlink -f -- "$proc_dir/exe" 2>/dev/null || true)"
    case "$resolved" in
      "$candidate"|"$candidate"/*) return 0 ;;
    esac
    resolved="$(readlink -f -- "$proc_dir/cwd" 2>/dev/null || true)"
    case "$resolved" in
      "$candidate"|"$candidate"/*) return 0 ;;
    esac
  done
  return 1
}

path_is_opt_link_target() {
  local candidate="$1"
  local link
  local resolved
  for link in /opt/*; do
    [ -L "$link" ] || continue
    resolved="$(readlink -f -- "$link" 2>/dev/null || true)"
    case "$resolved" in
      "$candidate"|"$candidate"/*) return 0 ;;
    esac
  done
  return 1
}

prune_release_venvs() {
  local protected_sha="$1"
  local rollback_sha="${2:-}"
  local release_root_real
  local sha
  local link
  local target
  local build_dir
  local build_real
  local release_scan
  local kept=0
  local removed_bytes=0
  local candidate_bytes=0
  local -a release_shas=()
  declare -A keep_shas=()
  declare -A keep_targets=()

  release_root_real="$(readlink -f -- "$RELEASE_VENV_ROOT")" || return 2
  test "$release_root_real" = "$RELEASE_VENV_ROOT" || return 2
  [[ "$protected_sha" =~ ^[0-9a-f]{40}$ ]] || return 2
  release_scan="$(find "$RELEASE_VENV_ROOT" -mindepth 1 -maxdepth 1 \
    -type l -printf '%T@ %f\n')" || return 2
  mapfile -t release_shas < <(
    printf '%s\n' "$release_scan" | LC_ALL=C sort -nr | awk 'NF {print $2}'
  )

  # The running release is always retained, even if its link timestamp is old.
  link="$RELEASE_VENV_ROOT/$protected_sha"
  test -L "$link" || return 2
  target="$(readlink -f -- "$link")" || return 2
  case "$target" in
    "$RELEASE_VENV_ROOT"/build-*) ;;
    *) echo "protected release venv escaped its immutable root" >&2; return 2 ;;
  esac
  test "$(dirname -- "$target")" = "$RELEASE_VENV_ROOT" || return 2
  keep_shas["$protected_sha"]=1
  keep_targets["$target"]=1
  kept=1

  # Preserve the exact previous immutable venv when it already lives in the
  # external release root. Legacy /opt venvs are outside this cleanup scope.
  if [ -n "$rollback_sha" ] && [ "$rollback_sha" != "$protected_sha" ]; then
    [[ "$rollback_sha" =~ ^[0-9a-f]{40}$ ]] || return 2
  fi
  if [ -n "$rollback_sha" ] && [ "$rollback_sha" != "$protected_sha" ] && \
    [ -L "$RELEASE_VENV_ROOT/$rollback_sha" ]; then
    target="$(readlink -f -- "$RELEASE_VENV_ROOT/$rollback_sha")" || return 2
    case "$target" in
      "$RELEASE_VENV_ROOT"/build-*) ;;
      *) echo "rollback release venv escaped its immutable root" >&2; return 2 ;;
    esac
    test "$(dirname -- "$target")" = "$RELEASE_VENV_ROOT" || return 2
    keep_shas["$rollback_sha"]=1
    keep_targets["$target"]=1
    kept=$((kept + 1))
  fi

  for sha in "${PREVIOUS_WINDOWS_SHA:-}" "${PREVIOUS_CONTRACT_SHA:-}" "${TARGET_WINDOWS_SHA:-}" "${TARGET_CONTRACT_SHA:-}"; do
    [ -n "$sha" ] || continue
    [[ "$sha" =~ ^[0-9a-f]{40}$ ]] || return 2
    if [ -L "$RELEASE_VENV_ROOT/$sha" ]; then
      target="$(readlink -f -- "$RELEASE_VENV_ROOT/$sha")" || return 2
      test "$(dirname -- "$target")" = "$RELEASE_VENV_ROOT" || return 2
      keep_shas["$sha"]=1
      keep_targets["$target"]=1
    fi
  done

  # Keep the newest successful releases until the rollback retention is full.
  kept=${#keep_shas[@]}
  for sha in "${release_shas[@]}"; do
    [[ "$sha" =~ ^[0-9a-f]{40}$ ]] || continue
    [ -n "${keep_shas[$sha]:-}" ] && continue
    link="$RELEASE_VENV_ROOT/$sha"
    target="$(readlink -f -- "$link" 2>/dev/null || true)"
    case "$target" in
      "$RELEASE_VENV_ROOT"/build-*) ;;
      *) continue ;;
    esac
    test "$(dirname -- "$target")" = "$RELEASE_VENV_ROOT" || return 2
    if [ "$kept" -lt "$RELEASE_VENV_RETENTION" ]; then
      keep_shas["$sha"]=1
      keep_targets["$target"]=1
      kept=$((kept + 1))
    fi
  done

  # Remove stale SHA links first. Their build directories are handled below.
  for sha in "${release_shas[@]}"; do
    [[ "$sha" =~ ^[0-9a-f]{40}$ ]] || continue
    [ -n "${keep_shas[$sha]:-}" ] && continue
    link="$RELEASE_VENV_ROOT/$sha"
    target="$(readlink -f -- "$link" 2>/dev/null || true)"
    if path_is_runtime_referenced "$link" || \
      { [ -n "$target" ] && path_is_runtime_referenced "$target"; }; then
      echo "Retained runtime-referenced release venv: $sha" >&2
      [ -n "$target" ] && keep_targets["$target"]=1
      continue
    fi
    rm -f -- "$link" || return 2
    echo "Removed stale release venv link: $sha" >&2
  done

  # Every removable target must be a direct build-* child of the immutable root.
  while IFS= read -r -d '' build_dir; do
    build_real="$(readlink -f -- "$build_dir")" || return 2
    case "$build_real" in
      "$RELEASE_VENV_ROOT"/build-*) ;;
      *) echo "refusing unsafe release venv target: $build_real" >&2; return 2 ;;
    esac
    test "$(dirname -- "$build_real")" = "$RELEASE_VENV_ROOT" || return 2
    [ -n "${keep_targets[$build_real]:-}" ] && continue
    if path_is_runtime_referenced "$build_real" || \
      path_is_opt_link_target "$build_real"; then
      echo "Retained referenced release venv target: $build_real" >&2
      continue
    fi
    candidate_bytes="$(du -sb -- "$build_real" | awk '{print $1}')" || return 2
    rm -rf -- "$build_real" || return 2
    removed_bytes=$((removed_bytes + candidate_bytes))
    echo "Removed stale release venv target: $build_real ($candidate_bytes bytes)" >&2
  done < <(find "$RELEASE_VENV_ROOT" -mindepth 1 -maxdepth 1 \
    -type d -name 'build-*' -print0)
  declare -A keep_shared_sp=()
  for kept_build in "${!keep_targets[@]}"; do
    if [ -f "$kept_build/lib/python3.14/site-packages/_probiga_shared.pth" ]; then
      local sp_ref=""
      sp_ref="$(head -n 1 -- "$kept_build/lib/python3.14/site-packages/_probiga_shared.pth" 2>/dev/null || true)"
      case "$sp_ref" in
        "$RELEASE_VENV_ROOT"/site-packages-[0-9a-f]*)
          keep_shared_sp["$sp_ref"]=1
          ;;
      esac
    fi
  done
  while IFS= read -r -d '' sp_dir; do
    local sp_real=""
    sp_real="$(readlink -f -- "$sp_dir")" || return 2
    case "$sp_real" in
      "$RELEASE_VENV_ROOT"/site-packages-[0-9a-f]*) ;;
      *) continue ;;
    esac
    test "$(dirname -- "$sp_real")" = "$RELEASE_VENV_ROOT" || return 2
    [ -n "${keep_shared_sp[$sp_real]:-}" ] && continue
    if path_is_runtime_referenced "$sp_real"; then
      continue
    fi
    find "$sp_real" -type d -exec chmod u+rwx -- {} + 2>/dev/null || true
    rm -rf -- "$sp_real" || return 2
    echo "Removed unreferenced shared site-packages: $sp_real" >&2
  done < <(find "$RELEASE_VENV_ROOT" -mindepth 1 -maxdepth 1 \
    -type d -name 'site-packages-*' -print0)
  echo "Release venv cleanup reclaimed $removed_bytes bytes" >&2
}

remove_retired_qmt_server_project() {
  local retired_path
  local retired_real
  local unit
  for unit in qmt-agent.service qmt-agent-scheduler.service; do
    systemctl disable --now "$unit" 2>/dev/null || true
    rm -f -- "/etc/systemd/system/$unit" || return 2
  done
  systemctl daemon-reload || return 2
  for retired_path in /opt/qmt-agent /opt/qmt-agent-data; do
    if [ ! -e "$retired_path" ] && [ ! -L "$retired_path" ]; then
      continue
    fi
    test -d "$retired_path" || return 2
    test ! -L "$retired_path" || return 2
    retired_real="$(readlink -f -- "$retired_path")" || return 2
    test "$retired_real" = "$retired_path" || return 2
    case "$retired_real" in
      /opt/qmt-agent|/opt/qmt-agent-data) ;;
      *) echo "refusing retired QMT path outside exact allowlist" >&2; return 2 ;;
    esac
    rm -rf -- "$retired_real" || return 2
    test ! -e "$retired_real" || return 2
    test ! -L "$retired_real" || return 2
    echo "Removed retired QMT server project path: $retired_real" >&2
  done
}

prebuild_reclaim_release_space() {
  local available_bytes
  local build_temp_probe
  local previous_code_name
  local protected_venv
  local journal_path
  local legacy_active_runtime=0
  local space_path

  # Recovery runs before this point.  If any durable activation state remains,
  # do not infer its references and do not delete a byte: the bounded recovery
  # path must resolve that state first.
  for journal_path in \
    "$ACTIVATION_UNIT_SNAPSHOT_DIR" \
    "$DATABASE_WRITER_GUARD_FILE" \
    "$DATABASE_WRITER_RESTORE_FILE"; do
    if [ -e "$journal_path" ] || [ -L "$journal_path" ]; then
      echo "refusing prebuild cleanup while activation journal exists: $journal_path" >&2
      return 2
    fi
  done

  remove_retired_qmt_server_project || return 2

  # Failed same-day releases can leave bounded tar/bundle artifacts in /tmp.
  # Reclaim only ProBigA-owned names that have been idle for at least ten
  # minutes before enforcing the build-space floor.
  prune_release_temp_files || return 2

  [[ "$PREVIOUS_RELEASE_REVISION" =~ ^[0-9a-f]{40}$ ]] || return 2
  [[ "$EXPECTED_SHA" =~ ^[0-9a-f]{40}$ ]] || return 2
  protected_venv="$RELEASE_VENV_ROOT/$PREVIOUS_RELEASE_REVISION"
  case "$PREVIOUS_VENV" in
    "$protected_venv")
      # Preserve the currently running release and the normal second rollback
      # generation selected by prune_release_venvs.  The incoming SHA is only
      # protected when its fully published SHA link already exists; orphaned
      # build-$EXPECTED_SHA-* trees are incomplete and are safe to reclaim.
      prune_release_venvs "$PREVIOUS_RELEASE_REVISION" "$EXPECTED_SHA" || \
        return 2
      ;;
    "$LEGACY_RELEASE_VENV_ROOT/$PREVIOUS_RELEASE_REVISION")
      # The active legacy runtime lives outside this cleanup root.  Without an
      # in-root protected link, retention ordering cannot prove a safe rollback
      # set, so leave every external release venv untouched and fail later if
      # the free-space floor is not already satisfied.
      echo "Skipped prebuild release venv cleanup for legacy active runtime" >&2
      legacy_active_runtime=1
      ;;
    *)
      echo "refusing prebuild cleanup for an unknown active venv path" >&2
      return 2
      ;;
  esac

  if [ "$legacy_active_runtime" -eq 1 ]; then
    echo "Skipped prebuild code release cleanup for legacy active runtime" >&2
  else
    previous_code_name="${PREVIOUS_CODE_ROOT#"$CODE_RELEASE_ROOT"/}"
    if [ "$PREVIOUS_CODE_ROOT" = "$CODE_RELEASE_ROOT/$previous_code_name" ] && \
      [[ "$previous_code_name" =~ ^[0-9a-f]{40}$ ]]; then
      prune_code_releases "$PREVIOUS_CODE_ROOT" "$REPOSITORY_ROOT" || return 2
    elif [ "$PREVIOUS_CODE_ROOT" = "$REPOSITORY_ROOT" ]; then
      echo "Skipped prebuild code release cleanup for legacy active runtime" >&2
    else
      echo "refusing prebuild code cleanup for an unknown active code root" >&2
      return 2
    fi
  fi

  test ! -L "$RELEASE_ARTIFACT_ROOT" || return 2
  install -d -o root -g root -m 0755 "$RELEASE_ARTIFACT_ROOT" || return 2
  test "$(readlink -f -- "$RELEASE_ARTIFACT_ROOT")" = \
    "$RELEASE_ARTIFACT_ROOT" || return 2
  # `df` Available is f_bavail, the capacity available to the non-root build
  # identity.  f_bfree/root write probes include ext4 reserved blocks and would
  # miss the exact pip-wheel failure this gate prevents.
  for space_path in \
    /tmp \
    /var/tmp \
    /opt \
    "$RELEASE_VENV_ROOT" \
    "$RELEASE_ARTIFACT_ROOT" \
    "$CODE_RELEASE_ROOT"; do
    test -d "$space_path" || return 2
    available_bytes="$(df -P -B1 -- "$space_path" | \
      awk 'NR == 2 {print $4}')" || return 2
    [[ "$available_bytes" =~ ^[0-9]+$ ]] || return 2
    if [ "$available_bytes" -lt "$PREBUILD_MIN_AVAILABLE_BYTES" ]; then
      echo "disk full on $space_path; free space and retry (available=$available_bytes required=$PREBUILD_MIN_AVAILABLE_BYTES)" >&2
      return 2
    elif [ "$available_bytes" -lt "$PREBUILD_WARN_AVAILABLE_BYTES" ]; then
      echo "WARNING: low prebuild disk space: path=$space_path available=$available_bytes warning=$PREBUILD_WARN_AVAILABLE_BYTES" >&2
    fi
    echo "Prebuild disk space verified: path=$space_path available=$available_bytes required=$PREBUILD_MIN_AVAILABLE_BYTES warning=$PREBUILD_WARN_AVAILABLE_BYTES" >&2
  done
  build_temp_probe="$(sudo -u "$BUILD_USER" \
    mktemp -d /tmp/.probiga-prebuild.XXXXXX)" || return 2
  case "$build_temp_probe" in
    /tmp/.probiga-prebuild.*) ;;
    *) echo "build-user temp probe escaped /tmp" >&2; return 2 ;;
  esac
  test -d "$build_temp_probe" || return 2
  test ! -L "$build_temp_probe" || return 2
  test "$(dirname -- "$build_temp_probe")" = /tmp || return 2
  sudo -u "$BUILD_USER" rmdir -- "$build_temp_probe" || return 2
  test ! -e "$build_temp_probe" || return 2
  test ! -L "$build_temp_probe" || return 2
}

prune_code_releases() {
  local active_root="$1"
  local rollback_root="$2"
  local entry
  local entry_real
  local entry_name
  local removed_bytes=0
  local candidate_bytes=0
  local release_root_real
  local active_name
  local rollback_name
  local unsafe_link

  test ! -L "$CODE_RELEASE_ROOT" || return 2
  release_root_real="$(readlink -f -- "$CODE_RELEASE_ROOT")" || return 2
  test "$release_root_real" = "$CODE_RELEASE_ROOT" || return 2
  active_name="${active_root#"$CODE_RELEASE_ROOT"/}"
  [[ "$active_name" =~ ^[0-9a-f]{40}$ ]] || return 2
  test "$active_root" = "$CODE_RELEASE_ROOT/$active_name" || return 2
  if [ "$rollback_root" != "$REPOSITORY_ROOT" ]; then
    rollback_name="${rollback_root#"$CODE_RELEASE_ROOT"/}"
    [[ "$rollback_name" =~ ^[0-9a-f]{40}$ ]] || return 2
    test "$rollback_root" = "$CODE_RELEASE_ROOT/$rollback_name" || return 2
  fi
  unsafe_link="$(find "$CODE_RELEASE_ROOT" -mindepth 1 -maxdepth 1 \
    -type l -print -quit)" || return 2
  if [ -n "$unsafe_link" ]; then
    echo "refusing symlink inside immutable code release root" >&2
    return 2
  fi
  while IFS= read -r -d '' entry; do
    entry_name="$(basename -- "$entry")"
    if [[ ! "$entry_name" =~ ^[0-9a-f]{40}$ ]] && \
      [[ ! "$entry_name" =~ ^\.build-[0-9a-f]{40}-[0-9]+$ ]]; then
      continue
    fi
    entry_real="$(readlink -f -- "$entry")" || return 2
    test "$(dirname -- "$entry_real")" = "$CODE_RELEASE_ROOT" || return 2
    case "$entry_real" in
      "$active_root"|"$rollback_root"|\
      "$CODE_RELEASE_ROOT/${PREVIOUS_WINDOWS_SHA:-}"|\
      "$CODE_RELEASE_ROOT/${PREVIOUS_CONTRACT_SHA:-}"|\
      "$CODE_RELEASE_ROOT/${TARGET_WINDOWS_SHA:-}"|\
      "$CODE_RELEASE_ROOT/${TARGET_CONTRACT_SHA:-}") continue ;;
    esac
    if path_is_runtime_referenced "$entry_real" || \
      path_is_opt_link_target "$entry_real"; then
      echo "Retained referenced immutable code release: $entry_real" >&2
      continue
    fi
    candidate_bytes="$(du -sb -- "$entry_real" | awk '{print $1}')" || return 2
    chmod -R u+rwX "$entry_real" 2>/dev/null || true
    if [ -f "$entry_real/.git" ]; then
      git --git-dir="$CODE_GIT_CACHE" worktree remove --force "$entry_real" || \
        return 2
    fi
    if [ -e "$entry_real" ]; then
      rm -rf -- "$entry_real" || return 2
    fi
    removed_bytes=$((removed_bytes + candidate_bytes))
    echo "Removed stale immutable code release: $entry_real ($candidate_bytes bytes)" >&2
  done < <(find "$CODE_RELEASE_ROOT" -mindepth 1 -maxdepth 1 \
    -type d -print0)
  git --git-dir="$CODE_GIT_CACHE" worktree prune || return 2
  echo "Code release cleanup reclaimed $removed_bytes bytes" >&2
}

prune_release_temp_files() {
  local temp_file
  local removed_bytes=0
  local candidate_bytes=0
  while IFS= read -r -d '' temp_file; do
    case "$temp_file" in
      /tmp/probiga-release-*.tar.gz|/tmp/probiga-*.bundle) ;;
      *) echo "refusing unsafe release temp path: $temp_file" >&2; return 2 ;;
    esac
    candidate_bytes="$(stat -c '%s' -- "$temp_file")" || return 2
    rm -f -- "$temp_file" || return 2
    removed_bytes=$((removed_bytes + candidate_bytes))
    echo "Removed stale release temp file: $temp_file ($candidate_bytes bytes)" >&2
  done < <(find /tmp -mindepth 1 -maxdepth 1 -type f \
    \( -name 'probiga-release-*.tar.gz' -o -name 'probiga-*.bundle' \) \
    -mmin +10 -print0)
  echo "Release temp cleanup reclaimed $removed_bytes bytes" >&2
}
assert_service_cannot_write_tree() {
  local tree_root="$1"
  local label="$2"
  local writable_path
  # POSIX symlinks commonly report mode 0777; their effective writability is
  # governed by the resolved target, which is scanned separately by find.
  writable_path="$(find "$tree_root" ! -type l -perm /0222 -print -quit)"
  if [ -n "$writable_path" ]; then
    echo "$label retains a write permission bit: $writable_path" >&2
    return 2
  fi
}
assert_scheduler_triggers_quiescent() {
  local active_state
  local load_state
  local trigger_unit
  local unit_file_state
  for trigger_unit in \
    probiga-scheduler.timer \
    probiga-scheduler.path \
    probiga-scheduler.socket; do
    load_state="$(systemctl show -p LoadState --value "$trigger_unit")" || \
      return 2
    if [ "$load_state" = not-found ]; then
      continue
    fi
    active_state="$(systemctl show -p ActiveState --value "$trigger_unit")" || \
      return 2
    if [ "$active_state" != inactive ]; then
      echo "scheduler activation unit is not quiescent: $trigger_unit ($active_state)" >&2
      return 2
    fi
    unit_file_state="$(systemctl show -p UnitFileState --value "$trigger_unit")" || \
      return 2
    case "$unit_file_state" in
      disabled) ;;
      *)
        echo "scheduler activation unit is enabled: $trigger_unit ($unit_file_state)" >&2
        return 2
        ;;
    esac
  done
}
assert_service_cannot_write_release_paths() {
  local checkout_root="${1:-$REPOSITORY_ROOT}"
  local writable_path
  local writable_root_file
  writable_path="$(sudo -u "$SERVICE_USER" find \
    "$checkout_root/.git" "$checkout_root/.github" \
    "$checkout_root/deploy" "$checkout_root/server" \
    "$checkout_root/biz" "$checkout_root/integrations" \
    "$checkout_root/tools" "$checkout_root/scripts" \
    "$checkout_root/strategies" "$checkout_root/versions" \
    "$checkout_root/artifacts/trading_v4" \
    "$checkout_root/artifacts/trading_v5" \
    "$checkout_root/artifacts/trading_v6" \
    "$checkout_root/requirements-platform.txt" \
    "$checkout_root/.gitattributes" "$checkout_root/.gitignore" \
    -writable -print -quit 2>/dev/null || true)"
  if [ -n "$writable_path" ]; then
    echo "service account can modify protected release paths: $writable_path" >&2
    return 2
  fi
  writable_root_file="$(sudo -u "$SERVICE_USER" find "$checkout_root" -maxdepth 1 \
    -type f \( -name '*.py' -o -name '*.pyw' -o -name '*.pyc' \
    -o -name '*.pyd' -o -name '*.so' \) -writable -print -quit \
    2>/dev/null || true)"
  if [ -n "$writable_root_file" ]; then
    echo "service account can modify root executable code: $writable_root_file" >&2
    return 2
  fi
}
seal_release_checkout() {
  local checkout_root="${1:-$REPOSITORY_ROOT}"
  declare -A tracked_directories=()
  local directory
  local entry
  local git_mode
  local tracked_path
  (
  cd "$checkout_root"
  while IFS= read -r -d '' entry; do
    git_mode="${entry%% *}"
    tracked_path="${entry#*$'\t'}"
    if [ -L "$tracked_path" ]; then
      chown -h root:root -- "$tracked_path"
    else
      chown root:root -- "$tracked_path"
      if [ "$git_mode" = 100755 ]; then
        chmod 0555 -- "$tracked_path"
      else
        chmod 0444 -- "$tracked_path"
      fi
    fi
    directory="$(dirname "$tracked_path")"
    while [ "$directory" != . ]; do
      tracked_directories["$directory"]=1
      directory="$(dirname "$directory")"
    done
  done < <(git ls-files --stage -z)
  for directory in "${!tracked_directories[@]}"; do
    chown root:root -- "$directory"
    chmod 0555 -- "$directory"
  done
  if [ -d .git ]; then
    find .git -type f -exec chown root:root -- {} + \
      -exec chmod 0444 -- {} +
    find .git -type d -exec chown root:root -- {} + \
      -exec chmod 0555 -- {} +
  else
    test -f .git
    chown root:root .git
    chmod 0444 .git
  fi
  )
}
assert_scheduler_triggers_quiescent
write_dropin() {
  local revision="$1"
  local code_root="$2"
  local adata_sha="$3"
  local adata_tree_sha="$4"
  local adata_source="$5"
  local release_tree_sha="$6"
  local adapter_registry_seal_sha="$7"
  local output_file="$8"
  printf '%s\n' \
    '[Service]' \
    'WorkingDirectory=/opt/ProBigA' \
    'ExecStart=' \
    "ExecStart=/usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin API_EMBEDDED_SCHEDULER_ENABLED=false PROBIGA_IN_APP_DEPLOY_ENABLED=0 PROBIGA_DEPLOYMENT_MODE=production PROBIGA_STRATEGY_GOVERNANCE_MODE=$STRATEGY_GOVERNANCE_MODE PROBIGA_STRATEGY_GOVERNANCE_BASE_SCHEMA_READY=true PROBIGA_DEFERRED_SCHEDULER_EXPECTED_GIT_SHA=$DEFERRED_SCHEDULER_EXPECTED_SHA PROBIGA_DEFERRED_SCHEDULER_CODE_ROOT=$DEFERRED_SCHEDULER_CODE_ROOT PROBIGA_ADMIN_AUTH_ENABLED=false QMT_ANNOUNCEMENT_CHECKPOINT_DIR=$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT GIT_OPTIONAL_LOCKS=0 PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 PROBIGA_EXPECTED_GIT_SHA=$revision PROBIGA_COMPONENT_RELEASE_PATH=/var/lib/probiga/release-artifacts/$revision/component-release.json PROBIGA_BUILD_COMMIT_SHA=$revision PROBIGA_CODE_ROOT=$code_root PROBIGA_EXPECTED_ADATA_SHA=$adata_sha PROBIGA_EXPECTED_ADATA_TREE_SHA256=$adata_tree_sha PROBIGA_ADATA_SOURCE_DIR=$adata_source PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha PYTHONPATH=$adata_source:$code_root $RELEASE_VENV_ROOT/$revision/bin/python -P -m uvicorn server.api.main:app --app-dir $code_root --host 127.0.0.1 --port 8000" \
    'Environment=API_EMBEDDED_SCHEDULER_ENABLED=false' \
    'Environment=PROBIGA_IN_APP_DEPLOY_ENABLED=0' \
    'Environment=PROBIGA_DEPLOYMENT_MODE=production' \
    "Environment=PROBIGA_STRATEGY_GOVERNANCE_MODE=$STRATEGY_GOVERNANCE_MODE" \
    'Environment=PROBIGA_STRATEGY_GOVERNANCE_BASE_SCHEMA_READY=true' \
    "Environment=PROBIGA_DEFERRED_SCHEDULER_EXPECTED_GIT_SHA=$DEFERRED_SCHEDULER_EXPECTED_SHA" \
    "Environment=PROBIGA_DEFERRED_SCHEDULER_CODE_ROOT=$DEFERRED_SCHEDULER_CODE_ROOT" \
    'Environment=PROBIGA_ADMIN_AUTH_ENABLED=false' \
    "Environment=QMT_ANNOUNCEMENT_CHECKPOINT_DIR=$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" \
    "Environment=PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT" \
    'Environment=GIT_OPTIONAL_LOCKS=0' \
    'Environment=PYTHONDONTWRITEBYTECODE=1' \
    'Environment=PYTHONSAFEPATH=1' \
    "Environment=PROBIGA_EXPECTED_GIT_SHA=$revision" \
    "Environment=PROBIGA_COMPONENT_RELEASE_PATH=/var/lib/probiga/release-artifacts/$revision/component-release.json" \
    "Environment=PROBIGA_BUILD_COMMIT_SHA=$revision" \
    "Environment=PROBIGA_CODE_ROOT=$code_root" \
    "Environment=PROBIGA_EXPECTED_ADATA_SHA=$adata_sha" \
    "Environment=PROBIGA_EXPECTED_ADATA_TREE_SHA256=$adata_tree_sha" \
    "Environment=PROBIGA_ADATA_SOURCE_DIR=$adata_source" \
    "Environment=PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha" \
    "Environment=PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha" \
    "Environment=PYTHONPATH=$adata_source:$code_root" \
    > "$output_file"
}
assert_scheduler_slice_configuration() {
  # systemd 249 does not reliably replace an earlier Slice dependency with
  # a later drop-in. Operational configuration must not retain that owner.
  if [ -f "$SCHEDULER_LIMITS_DROPIN" ] &&
    grep -Eq '^[[:space:]]*Slice[[:space:]]*=' "$SCHEDULER_LIMITS_DROPIN"; then
    echo "SCHEDULER_RESOURCE_CONFIGURATION_BLOCKED: root maintenance must remove Slice= from $SCHEDULER_LIMITS_DROPIN; the release owns scheduler placement" >&2
    return 1
  fi
}
write_scheduler_resources() {
  # The controller and its children must fit below MemoryHigh. The old
  # probiga-heavy.slice throttled the whole group at 1100M, so even Git and
  # database socket reads stalled when a single dataframe worker grew.
  # Isolate this service from that ancestor; retain a 2GiB hard ceiling on
  # the 3.4GiB production host and leave memory for the API and OS.
  printf '%s\n' '[Service]' 'Slice=system.slice' \
    'MemoryHigh=1792M' 'MemoryMax=2048M' 'MemorySwapMax=512M' > "$1"
}
assert_scheduler_resources() {
  test "$(systemctl show probiga-scheduler --property=Slice --value)" = system.slice &&
  test "$(systemctl show probiga-scheduler --property=MemoryHigh --value)" = 1879048192 &&
  test "$(systemctl show probiga-scheduler --property=MemoryMax --value)" = 2147483648 &&
  test "$(systemctl show probiga-scheduler --property=MemorySwapMax --value)" = 536870912
}
write_scheduler_dropin() {
  local revision="$1"
  local code_root="$2"
  local adata_sha="$3"
  local adata_tree_sha="$4"
  local adata_source="$5"
  local release_tree_sha="$6"
  local adapter_registry_seal_sha="$7"
  local output_file="$8"
  printf '%s\n' \
    '[Unit]' \
    'Description=ProBigA standalone scheduler' \
    'Wants=network-online.target' \
    'After=network-online.target' \
    '' \
    '[Service]' \
    'Type=simple' \
    'CacheDirectory=probiga-native-research' \
    'CacheDirectoryMode=0700' \
    'Environment=PROBIGA_NATIVE_DATASET_ROOT=/var/cache/probiga-native-research' \
    "User=$SERVICE_USER" \
    "Group=$SERVICE_USER" \
    "WorkingDirectory=$code_root" \
    "ExecStart=/usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin API_EMBEDDED_SCHEDULER_ENABLED=false API_SCHEDULER_MAX_CONCURRENT_TASKS=2 PROBIGA_DEPLOYMENT_MODE=production PROBIGA_STRATEGY_GOVERNANCE_MODE=$STRATEGY_GOVERNANCE_MODE PROBIGA_STRATEGY_GOVERNANCE_BASE_SCHEMA_READY=true PROBIGA_SCHEDULER_EXECUTOR_ROLE=linux_standalone QMT_ANNOUNCEMENT_CHECKPOINT_DIR=$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT PROBIGA_NATIVE_DATASET_ROOT=/var/cache/probiga-native-research GIT_OPTIONAL_LOCKS=0 PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 PROBIGA_EXPECTED_GIT_SHA=$revision PROBIGA_COMPONENT_RELEASE_PATH=/var/lib/probiga/release-artifacts/$revision/component-release.json PROBIGA_BUILD_COMMIT_SHA=$revision PROBIGA_CODE_ROOT=$code_root PROBIGA_EXPECTED_ADATA_SHA=$adata_sha PROBIGA_EXPECTED_ADATA_TREE_SHA256=$adata_tree_sha PROBIGA_ADATA_SOURCE_DIR=$adata_source PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha PYTHONPATH=$adata_source:$code_root $RELEASE_VENV_ROOT/$revision/bin/python -P $code_root/tools/run_scheduler_daemon.py" \
    'Restart=on-failure' \
    'RestartSec=5s' \
    'Environment=API_EMBEDDED_SCHEDULER_ENABLED=false' \
    'Environment=PROBIGA_DEPLOYMENT_MODE=production' \
    "Environment=PROBIGA_STRATEGY_GOVERNANCE_MODE=$STRATEGY_GOVERNANCE_MODE" \
    'Environment=PROBIGA_STRATEGY_GOVERNANCE_BASE_SCHEMA_READY=true' \
    'Environment=PROBIGA_SCHEDULER_EXECUTOR_ROLE=linux_standalone' \
    'Environment=API_SCHEDULER_MAX_CONCURRENT_TASKS=2' \
    "Environment=QMT_ANNOUNCEMENT_CHECKPOINT_DIR=$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" \
    "Environment=PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT" \
    'Environment=GIT_OPTIONAL_LOCKS=0' \
    'Environment=PYTHONDONTWRITEBYTECODE=1' \
    'Environment=PYTHONSAFEPATH=1' \
    "Environment=PROBIGA_EXPECTED_GIT_SHA=$revision" \
    "Environment=PROBIGA_COMPONENT_RELEASE_PATH=/var/lib/probiga/release-artifacts/$revision/component-release.json" \
    "Environment=PROBIGA_BUILD_COMMIT_SHA=$revision" \
    "Environment=PROBIGA_CODE_ROOT=$code_root" \
    "Environment=PROBIGA_EXPECTED_ADATA_SHA=$adata_sha" \
    "Environment=PROBIGA_EXPECTED_ADATA_TREE_SHA256=$adata_tree_sha" \
    "Environment=PROBIGA_ADATA_SOURCE_DIR=$adata_source" \
    "Environment=PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha" \
    "Environment=PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha" \
    "Environment=PYTHONPATH=$adata_source:$code_root" \
    '' \
    '[Install]' \
    'WantedBy=multi-user.target' \
    > "$output_file"
}
write_ai_worker_dropin() {
  local revision="$1"
  local code_root="$2"
  local adata_sha="$3"
  local adata_tree_sha="$4"
  local adata_source="$5"
  local release_tree_sha="$6"
  local adapter_registry_seal_sha="$7"
  local output_file="$8"
  printf '%s\n' \
    '[Service]' \
    "User=$SERVICE_USER" \
    "Group=$SERVICE_USER" \
    'WorkingDirectory=/opt/ProBigA' \
    'ExecStart=' \
    "ExecStart=/usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT GIT_OPTIONAL_LOCKS=0 PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 PROBIGA_DEPLOYMENT_MODE=production PROBIGA_EXPECTED_GIT_SHA=$revision PROBIGA_BUILD_COMMIT_SHA=$revision PROBIGA_COMPONENT_RELEASE_PATH=/var/lib/probiga/release-artifacts/$revision/component-release.json PROBIGA_CODE_ROOT=$code_root PROBIGA_EXPECTED_ADATA_SHA=$adata_sha PROBIGA_EXPECTED_ADATA_TREE_SHA256=$adata_tree_sha PROBIGA_ADATA_SOURCE_DIR=$adata_source PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha PYTHONPATH=$adata_source:$code_root $RELEASE_VENV_ROOT/$revision/bin/python -P $code_root/tools/run_ai_recommendation_worker.py --once" \
    'Environment=GIT_OPTIONAL_LOCKS=0' \
    'Environment=PYTHONDONTWRITEBYTECODE=1' \
    'Environment=PYTHONSAFEPATH=1' \
    'Environment=PROBIGA_DEPLOYMENT_MODE=production' \
    "Environment=PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT" \
    "Environment=PROBIGA_EXPECTED_GIT_SHA=$revision" \
    "Environment=PROBIGA_BUILD_COMMIT_SHA=$revision" \
    "Environment=PROBIGA_COMPONENT_RELEASE_PATH=/var/lib/probiga/release-artifacts/$revision/component-release.json" \
    "Environment=PROBIGA_CODE_ROOT=$code_root" \
    "Environment=PROBIGA_EXPECTED_ADATA_SHA=$adata_sha" \
    "Environment=PROBIGA_EXPECTED_ADATA_TREE_SHA256=$adata_tree_sha" \
    "Environment=PROBIGA_ADATA_SOURCE_DIR=$adata_source" \
    "Environment=PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha" \
    "Environment=PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha" \
    "Environment=PYTHONPATH=$adata_source:$code_root" \
    > "$output_file"
}
assert_ai_worker_runtime() {
  local revision="$1"
  local venv_path="${2:-$RELEASE_VENV_ROOT/$revision}"
  local code_root="${3:-$CODE_RELEASE_ROOT/$revision}"
  local verification_mode="${4:-strict}"
  local release_tree_sha adapter_registry_seal_sha
  local has_attested_identity=0
  case "$verification_mode" in
    strict|legacy-rollback) ;;
    *) return 1 ;;
  esac
  if [ "$revision" = "${EXPECTED_SHA:-}" ] || \
    [ -e "$venv_path/.release-tree.sha256" ] || \
    [ -e "$venv_path/.adapter-registry-seal.sha256" ]; then
    test -f "$venv_path/.release-tree.sha256" || return 1
    test -f "$venv_path/.adapter-registry-seal.sha256" || return 1
    release_tree_sha="$(<"$venv_path/.release-tree.sha256")" || return 1
    adapter_registry_seal_sha="$(/usr/bin/cat -- \
      "$venv_path/.adapter-registry-seal.sha256")" || return 1
    [[ "$release_tree_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    [[ "$adapter_registry_seal_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    has_attested_identity=1
  fi
  test "$(systemctl show -p User --value "$AI_WORKER_SERVICE")" = \
    "$SERVICE_USER" || return 1
  test "$(systemctl show -p Group --value "$AI_WORKER_SERVICE")" = \
    "$SERVICE_USER" || return 1
  test "$(systemctl show -p WorkingDirectory --value "$AI_WORKER_SERVICE")" = \
    /opt/ProBigA || return 1
  systemctl show -p ExecStart --value "$AI_WORKER_SERVICE" \
    | grep -F -- 'PYTHONDONTWRITEBYTECODE=1' >/dev/null || return 1
  systemctl show -p ExecStart --value "$AI_WORKER_SERVICE" \
    | grep -F -- 'PYTHONSAFEPATH=1' >/dev/null || return 1
  if ! systemctl show -p ExecStart --value "$AI_WORKER_SERVICE" \
      | grep -F -- '/usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin' \
        >/dev/null; then
    test "$verification_mode" = legacy-rollback || return 1
    test "$revision" != "${EXPECTED_SHA:-}" || return 1
    systemctl show -p ExecStart --value "$AI_WORKER_SERVICE" \
      | grep -F -- '/usr/bin/env ' >/dev/null || return 1
  fi
  systemctl show -p ExecStart --value "$AI_WORKER_SERVICE" \
    | grep -F -- "$venv_path/bin/python" >/dev/null || return 1
  systemctl show -p ExecStart --value "$AI_WORKER_SERVICE" \
    | grep -F -- ' -P ' >/dev/null || return 1
  systemctl show -p ExecStart --value "$AI_WORKER_SERVICE" \
    | grep -F -- "$code_root/tools/run_ai_recommendation_worker.py --once" \
      >/dev/null || return 1
  if [ "$has_attested_identity" -eq 1 ]; then
    systemctl show -p ExecStart --value "$AI_WORKER_SERVICE" \
      | grep -F -- "PROBIGA_RELEASE_TREE_SHA256=$release_tree_sha" \
        >/dev/null || return 1
    systemctl show -p ExecStart --value "$AI_WORKER_SERVICE" \
      | grep -F -- \
        "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$adapter_registry_seal_sha" \
        >/dev/null || return 1
  fi
  return 0
}
assert_ai_worker_writer_fence() {
  local service_active_state
  local service_unit_file_state
  local timer_active_state
  local timer_unit_file_state
  service_active_state="$(systemctl show -p ActiveState --value \
    "$AI_WORKER_SERVICE")" || return 1
  timer_active_state="$(systemctl show -p ActiveState --value \
    "$AI_WORKER_TIMER")" || return 1
  service_unit_file_state="$(systemctl show -p UnitFileState --value \
    "$AI_WORKER_SERVICE")" || return 1
  timer_unit_file_state="$(systemctl show -p UnitFileState --value \
    "$AI_WORKER_TIMER")" || return 1
  test "$service_active_state" = inactive || return 1
  test "$timer_active_state" = inactive || return 1
  case "$service_unit_file_state" in
    disabled|static) ;;
    *) return 1 ;;
  esac
  test "$timer_unit_file_state" = disabled || return 1
  return 0
}
restore_ai_worker_previous_state() {
  if [ "$PREVIOUS_AI_WORKER_SERVICE_ENABLED" -eq 1 ]; then
    sudo systemctl enable "$AI_WORKER_SERVICE" || return 1
  else
    sudo systemctl disable "$AI_WORKER_SERVICE" || return 1
  fi
  if [ "$PREVIOUS_AI_WORKER_TIMER_ENABLED" -eq 1 ]; then
    sudo systemctl enable "$AI_WORKER_TIMER" || return 1
  else
    sudo systemctl disable "$AI_WORKER_TIMER" || return 1
  fi
  if [ "$PREVIOUS_AI_WORKER_SERVICE_ACTIVE" -eq 1 ]; then
    sudo systemctl start "$AI_WORKER_SERVICE" || return 1
  else
    sudo systemctl stop "$AI_WORKER_SERVICE" || return 1
  fi
  if [ "$PREVIOUS_AI_WORKER_TIMER_ACTIVE" -eq 1 ]; then
    sudo systemctl start "$AI_WORKER_TIMER" || return 1
  else
    sudo systemctl stop "$AI_WORKER_TIMER" || return 1
  fi
  return 0
}
assert_ai_worker_previous_state_restored() {
  local service_active_state
  local service_unit_file_state
  local timer_active_state
  local timer_unit_file_state
  service_active_state="$(systemctl show -p ActiveState --value \
    "$AI_WORKER_SERVICE")" || return 1
  timer_active_state="$(systemctl show -p ActiveState --value \
    "$AI_WORKER_TIMER")" || return 1
  service_unit_file_state="$(systemctl show -p UnitFileState --value \
    "$AI_WORKER_SERVICE")" || return 1
  timer_unit_file_state="$(systemctl show -p UnitFileState --value \
    "$AI_WORKER_TIMER")" || return 1
  test "$service_unit_file_state" = \
    "$PREVIOUS_AI_WORKER_SERVICE_UNIT_FILE_STATE" || return 1
  test "$timer_unit_file_state" = \
    "$PREVIOUS_AI_WORKER_TIMER_UNIT_FILE_STATE" || return 1
  if [ "$PREVIOUS_AI_WORKER_SERVICE_ACTIVE" -eq 1 ]; then
    test "$service_active_state" = active || return 1
  else
    test "$service_active_state" = inactive || return 1
  fi
  if [ "$PREVIOUS_AI_WORKER_TIMER_ACTIVE" -eq 1 ]; then
    test "$timer_active_state" = active || return 1
  else
    test "$timer_active_state" = inactive || return 1
  fi
  return 0
}
assert_database_writer_guard_dropin_file() {
  local dropin="$1"
  test -f "$dropin" || return 1
  test ! -L "$dropin" || return 1
  test "$(stat -c '%U:%G' "$dropin")" = root:root || return 1
  test "$(stat -c '%a' "$dropin")" = 644 || return 1
  test "$(wc -l < "$dropin")" -eq 2 || return 1
  grep -Fx '[Unit]' "$dropin" >/dev/null || return 1
  grep -Fx "ConditionPathExists=!$DATABASE_WRITER_GUARD_FILE" \
    "$dropin" >/dev/null
}
install_database_writer_guard_dropins() {
  controlled_guard_install_dropins
}
assert_unit_has_database_writer_guard() {
  local dropin="$2"
  local unit="$1"
  local dropin_paths
  dropin_paths="$(systemctl show -p DropInPaths --value "$unit")" || return 1
  case " $dropin_paths " in
    *" $dropin "*) ;;
    *) return 1 ;;
  esac
}
assert_database_writer_guard_dropins_loaded() {
  local dropin
  for dropin in "${DATABASE_WRITER_GUARD_DROPINS[@]}"; do
    assert_database_writer_guard_dropin_file "$dropin" || return 1
  done
  assert_unit_has_database_writer_guard \
    "$MAIN_SERVICE" "$MAIN_DATABASE_WRITER_GUARD_DROPIN" || return 1
  if [ "$SCHEDULER_UNIT_PRESENT" -eq 1 ]; then
    assert_unit_has_database_writer_guard probiga-scheduler \
      "$SCHEDULER_DATABASE_WRITER_GUARD_DROPIN" || return 1
  fi
  if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
    assert_unit_has_database_writer_guard "$AI_WORKER_SERVICE" \
      "$AI_SERVICE_DATABASE_WRITER_GUARD_DROPIN" || return 1
    assert_unit_has_database_writer_guard "$AI_WORKER_TIMER" \
      "$AI_TIMER_DATABASE_WRITER_GUARD_DROPIN" || return 1
  fi
}
database_writer_guard_inventory() {
  local ai_service_record=not-found,not-found,not-found
  local ai_timer_record=not-found,not-found,not-found
  local main_record="loaded,$PREVIOUS_MAIN_ACTIVE_STATE,$PREVIOUS_MAIN_UNIT_FILE_STATE"
  local scheduler_record=not-found,not-found,not-found
  case "$SCHEDULER_UNIT_PRESENT" in
    0) ;;
    1)
      scheduler_record="loaded,$PREVIOUS_SCHEDULER_ACTIVE_STATE,$PREVIOUS_SCHEDULER_UNIT_FILE_STATE"
      ;;
    *) return 1 ;;
  esac
  case "$AI_WORKER_UNIT_PRESENT" in
    0) ;;
    1)
      ai_service_record="loaded,$PREVIOUS_AI_WORKER_SERVICE_ACTIVE_STATE,$PREVIOUS_AI_WORKER_SERVICE_UNIT_FILE_STATE"
      ai_timer_record="loaded,$PREVIOUS_AI_WORKER_TIMER_ACTIVE_STATE,$PREVIOUS_AI_WORKER_TIMER_UNIT_FILE_STATE"
      ;;
    *) return 1 ;;
  esac
  controlled_guard_assert_state_record main "$main_record" || return 1
  controlled_guard_assert_state_record scheduler "$scheduler_record" || return 1
  controlled_guard_assert_state_record ai-service "$ai_service_record" || \
    return 1
  controlled_guard_assert_state_record ai-timer "$ai_timer_record" || return 1
  printf '%s %s %s %s\n' \
    "$main_record" "$scheduler_record" "$ai_service_record" "$ai_timer_record"
}
persist_database_writer_restore_journal() {
  local ai_service_record
  local ai_timer_record
  local main_record
  local scheduler_record
  read -r main_record scheduler_record ai_service_record ai_timer_record \
    < <(database_writer_guard_inventory) || return 1
  test ! -L "$DATABASE_WRITER_GUARD_DIR" || return 1
  sudo install -d -o root -g root -m 0700 \
    "$DATABASE_WRITER_GUARD_DIR" || return 1
  controlled_guard_assert_directory || return 1
  controlled_guard_write_restore_file "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  activation_snapshot_create || return 1
  controlled_guard_sync_activation_journal "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  activation_snapshot_validate "$EXPECTED_SHA" >/dev/null || return 1
  return 0
}
persist_database_writer_guard() {
  local ai_service_record
  local ai_timer_record
  local guard_tmp
  local main_record
  local scheduler_record
  read -r main_record scheduler_record ai_service_record ai_timer_record \
    < <(database_writer_guard_inventory) || return 1
  test ! -e "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_DIR" || return 1
  sudo install -d -o root -g root -m 0700 \
    "$DATABASE_WRITER_GUARD_DIR" || return 1
  test "$(readlink -f "$DATABASE_WRITER_GUARD_DIR")" = \
    "$DATABASE_WRITER_GUARD_DIR" || return 1
  test "$(stat -c '%U:%G' "$DATABASE_WRITER_GUARD_DIR")" = \
    root:root || return 1
  test "$(stat -c '%a' "$DATABASE_WRITER_GUARD_DIR")" = 700 || return 1
  controlled_guard_assert_restore_file "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  guard_tmp="$(sudo mktemp \
    "$DATABASE_WRITER_GUARD_DIR/.database-migration-unverified.XXXXXX")" || \
    return 1
  if ! printf '%s\n' \
    probiga.database-writer-guard.v2 \
    "release=$EXPECTED_SHA" \
    "main_unit=$main_record" \
    "scheduler_unit=$scheduler_record" \
    "ai_service_unit=$ai_service_record" \
    "ai_timer_unit=$ai_timer_record" \
    | sudo tee "$guard_tmp" >/dev/null || \
    ! sudo chown root:root "$guard_tmp" || \
    ! sudo chmod 0600 "$guard_tmp" || \
    ! sudo mv -fT "$guard_tmp" "$DATABASE_WRITER_GUARD_FILE"; then
    sudo rm -f -- "$guard_tmp"
    return 1
  fi
  test -f "$DATABASE_WRITER_GUARD_FILE" || return 1
  test ! -L "$DATABASE_WRITER_GUARD_FILE" || return 1
  test "$(stat -c '%U:%G' "$DATABASE_WRITER_GUARD_FILE")" = \
    root:root || return 1
  test "$(stat -c '%a' "$DATABASE_WRITER_GUARD_FILE")" = 600 || return 1
  controlled_guard_assert_marker "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  sudo sync -f "$DATABASE_WRITER_GUARD_FILE" || return 1
  sudo sync -f "$DATABASE_WRITER_GUARD_DIR"
}
restore_database_writer_guard_after_cleanup_failure() {
  local ai_service_record
  local ai_timer_record
  local failed=0
  local main_record
  local scheduler_record
  read -r main_record scheduler_record ai_service_record ai_timer_record \
    < <(database_writer_guard_inventory) || return 1
  controlled_guard_recreate_file "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || failed=1
  controlled_guard_install_dropins || failed=1
  sudo systemctl daemon-reload || failed=1
  controlled_guard_force_all_writers_fenced "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || failed=1
  controlled_guard_assert_boundary "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || failed=1
  test "$failed" -eq 0
}
remove_database_writer_guard_after_recovery() {
  local ai_service_load
  local ai_service_record
  local ai_timer_load
  local ai_timer_record
  local dropin
  local main_record
  local scheduler_load
  local scheduler_record
  CUTOVER_STEP=remove_database_writer_guard_inventory
  read -r main_record scheduler_record ai_service_record ai_timer_record \
    < <(database_writer_guard_inventory) || return 1
  scheduler_load="${scheduler_record%%,*}"
  ai_service_load="${ai_service_record%%,*}"
  ai_timer_load="${ai_timer_record%%,*}"
  CUTOVER_STEP=verify_database_writer_guard_marker_before_removal
  controlled_guard_assert_marker "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  CUTOVER_STEP=sync_database_writer_restore_journal_before_removal
  controlled_guard_sync_activation_journal "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  CUTOVER_STEP=verify_database_writer_guard_dropins_before_removal
  for dropin in "${DATABASE_WRITER_GUARD_DROPINS[@]}"; do
    assert_database_writer_guard_dropin_file "$dropin" || return 1
  done
  assert_database_writer_guard_dropins_loaded || return 1
  # Prove the whole fence boundary while the guard marker still exists.  Every
  # writer is already stopped and disabled by this point, so removing the marker
  # before the assertion leaves no recoverable state if the assertion fails:
  # the fence is rebuilt over an already-stopped host and nothing restarts it.
  CUTOVER_STEP=verify_database_writer_boundary_before_guard_removal
  controlled_guard_assert_dropin_boundary "$scheduler_load" \
    "$ai_service_load" "$ai_timer_load" || return 1
  CUTOVER_STEP=remove_database_writer_guard_marker
  if ! sudo rm -f -- "$DATABASE_WRITER_GUARD_FILE" || \
    ! sudo sync -f "$DATABASE_WRITER_GUARD_DIR"; then
    restore_database_writer_guard_after_cleanup_failure || true
    return 1
  fi
  CUTOVER_STEP=verify_database_writer_restore_journal_after_removal
  if [ -e "$DATABASE_WRITER_GUARD_FILE" ] || \
    [ -L "$DATABASE_WRITER_GUARD_FILE" ] || \
    ! controlled_guard_assert_restore_file "$EXPECTED_SHA" "$main_record" \
      "$scheduler_record" "$ai_service_record" "$ai_timer_record"; then
    restore_database_writer_guard_after_cleanup_failure || true
    return 1
  fi
  CUTOVER_STEP=verify_database_writer_guard_dropins_after_removal
  for dropin in "${DATABASE_WRITER_GUARD_DROPINS[@]}"; do
    if ! assert_database_writer_guard_dropin_file "$dropin"; then
      restore_database_writer_guard_after_cleanup_failure || true
      return 1
    fi
  done
  if ! assert_database_writer_guard_dropins_loaded; then
    restore_database_writer_guard_after_cleanup_failure || true
    return 1
  fi
  CUTOVER_STEP=verify_database_writer_boundary_after_guard_removal
  if ! controlled_guard_assert_dropin_boundary "$scheduler_load" \
    "$ai_service_load" "$ai_timer_load"; then
    restore_database_writer_guard_after_cleanup_failure || true
    return 1
  fi
}
point_static_release_to_checkout() {
  local checkout_root="${1:-$REPOSITORY_ROOT}"
  local link_build
  link_build="$(sudo mktemp -d /opt/.probiga-static-link.XXXXXX)"
  sudo ln -s "$checkout_root" "$link_build/current"
  sudo mv -Tf "$link_build/current" "$STATIC_RELEASE_LINK"
  sudo rmdir "$link_build"
  test -L "$STATIC_RELEASE_LINK"
  test "$(readlink -f "$STATIC_RELEASE_LINK")" = "$checkout_root"
  # Nginx may retain an open-file-cache entry for the stable symlink path even
  # after the link is atomically replaced.  Reload workers without dropping
  # connections so every subsequent exact-byte probe resolves the new tree.
  /usr/sbin/nginx -t
  systemctl reload nginx
  systemctl is-active --quiet nginx
}
assert_nginx_static_matches_checkout() {
  local checkout_root="${1:-$REPOSITORY_ROOT}"
  local asset
  local attempt
  local matched
  local response
  test -L "$STATIC_RELEASE_LINK" || return 1
  test "$(readlink -f "$STATIC_RELEASE_LINK")" = "$checkout_root" || \
    return 1
  for asset in js/app.js css/style.css; do
    response="$(mktemp)" || return 1
    matched=0
    for attempt in $(seq 1 15); do
      if curl --fail --silent --show-error \
          -H 'Cache-Control: no-cache' \
          "http://127.0.0.1/static/$asset" > "$response" && \
        cmp --silent "$checkout_root/server/static/$asset" "$response"; then
        matched=1
        break
      fi
      sleep 1
    done
    if [ "$matched" -ne 1 ]; then
      rm -f "$response" || true
      echo "Nginx did not serve the expected static asset after reload: $asset" >&2
      return 1
    fi
    rm -f "$response" || return 1
  done
  return 0
}
write_admin_auth_header_file() {
  local output_file="$1"
  test -f "$output_file" || return 1
  test ! -L "$output_file" || return 1
  test "$(stat -c '%U:%G' -- "$output_file")" = \
    "$SERVICE_USER:$SERVICE_USER" || return 1
  test "$(stat -c '%a' -- "$output_file")" = 600 || return 1
  (
    cd "$PREPARED_CODE_ROOT" || return 1
    sudo -u "$SERVICE_USER" /usr/bin/env -i \
      PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production \
      PROBIGA_ADMIN_AUTH_ENABLED=true \
      PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
      PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
      PROBIGA_COMPONENT_RELEASE_PATH="$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/component-release.json" \
      "PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
      "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P - \
      "$output_file" <<'PY'
from pathlib import Path
import sys

from server.common.config import get_admin_auth_config

config = get_admin_auth_config()
token = str(config.get("token") or "")
if config.get("enabled") is not True:
    Path(sys.argv[1]).write_text(
        "X-ProBigA-Admin-Token: disabled",
        encoding="ascii",
    )
    raise SystemExit(0)
if not token:
    raise SystemExit(2)
try:
    token.encode("ascii")
except UnicodeEncodeError:
    raise SystemExit(2)
if any(ord(character) < 33 or ord(character) > 126 for character in token):
    raise SystemExit(2)
Path(sys.argv[1]).write_text(
    "X-ProBigA-Admin-Token: " + token,
    encoding="ascii",
)
PY
  ) || return 1
  chown root:root -- "$output_file" || return 1
  chmod 0600 -- "$output_file" || return 1
  test "$(stat -c '%U:%G' -- "$output_file")" = root:root || return 1
  test "$(stat -c '%a' -- "$output_file")" = 600 || return 1
  test "$(stat -c '%s' -- "$output_file")" -gt 28 || return 1
  test "$(stat -c '%s' -- "$output_file")" -le 2048 || return 1
  grep -q '^X-ProBigA-Admin-Token: [!-~][!-~]*$' "$output_file" || return 1
}
release_page_asset_url() {
  local page_file="$1"
  local expected_path="$2"
  "$BOOTSTRAP_PYTHON" -I - "$page_file" "$expected_path" <<'PY'
import re
import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

page, expected = sys.argv[1:]
if not re.fullmatch(r"/static/[A-Za-z0-9_/-]+\.(?:js|css)", expected):
    raise SystemExit("invalid expected release asset path")
if any(part in {".", ".."} for part in expected.split("/")):
    raise SystemExit("invalid expected release asset path")

class Assets(HTMLParser):
    def __init__(self):
        super().__init__()
        self.matches = []

    def handle_starttag(self, tag, attributes):
        attrs = dict(attributes)
        key = "src" if tag == "script" else "href" if tag == "link" and "stylesheet" in str(attrs.get("rel", "")).split() else None
        if not key:
            return
        values = [value for name, value in attributes if name == key]
        for value in values:
            if value and urlsplit(value).path == expected:
                if len(values) != 1:
                    raise ValueError("duplicate release asset attribute")
                self.matches.append(value)

parser = Assets()
parser.feed(Path(page).read_text(encoding="utf-8"))
if len(parser.matches) != 1:
    raise SystemExit("release page must reference its asset exactly once")
url = parser.matches[0]
parsed = urlsplit(url)
query = parse_qsl(parsed.query, keep_blank_values=True)
if (parsed.scheme or parsed.netloc or parsed.fragment or
        not url.startswith(expected + "?") or
        any(ord(char) < 33 or ord(char) > 126 for char in url) or
        "\\" in url or len(query) != 1 or query[0][0] != "v" or
        not re.fullmatch(r"[A-Za-z0-9._-]+", query[0][1])):
    raise SystemExit("release asset must use a local versioned URL")
print(url)
PY
}
verify_account_login_api_and_page_smoke() {
  local expected_sha="$1"
  local status_response login_response login_request static_response
  local login_http_code login_script_url
  [[ "$expected_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  login_script_url="$(release_page_asset_url \
    "$PREPARED_CODE_ROOT/server/static/login.html" \
    /static/js/login.js)" || return 1
  status_response="$(mktemp)" || return 1
  login_response="$(mktemp)" || {
    rm -f -- "$status_response"
    return 1
  }
  login_request="$(mktemp)" || {
    rm -f -- "$status_response" "$login_response"
    return 1
  }
  static_response="$(mktemp)" || {
    rm -f -- "$status_response" "$login_response" "$login_request"
    return 1
  }
  chmod 0600 "$status_response" "$login_response" "$login_request" \
    "$static_response" || {
    rm -f -- "$status_response" "$login_response" "$login_request" \
      "$static_response"
    return 1
  }
  if ! "$BOOTSTRAP_PYTHON" -I - "$login_request" <<'PY'
import json
import secrets
import sys
from pathlib import Path

Path(sys.argv[1]).write_text(
    json.dumps({
        "username": "__release_probe_" + secrets.token_hex(16),
        "password": secrets.token_urlsafe(32),
    }, separators=(",", ":")),
    encoding="utf-8",
)
PY
  then
    rm -f -- "$status_response" "$login_response" "$login_request" \
      "$static_response"
    return 1
  fi
  if ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --output "$status_response" http://127.0.0.1/api/auth/status; then
    cat "$status_response" >&2
    rm -f -- "$status_response" "$login_response" "$login_request" \
      "$static_response"
    return 1
  fi
  if ! login_http_code="$(curl --silent --show-error --retry 3 \
      --retry-connrefused --retry-delay 1 \
      --header 'Accept: application/json' \
      --header 'Content-Type: application/json' \
      --data-binary @"$login_request" --output "$login_response" \
      --write-out '%{http_code}' http://127.0.0.1/api/auth/login)" || \
    [ "$login_http_code" != 401 ]; then
    echo "Account login negative-path smoke returned HTTP $login_http_code" >&2
    cat "$login_response" >&2
    rm -f -- "$status_response" "$login_response" "$login_request" \
      "$static_response"
    return 1
  fi
  if ! "$BOOTSTRAP_PYTHON" -I - "$status_response" "$login_response" \
      "$expected_sha" <<'PY'
import json
import sys
from pathlib import Path

status_path, login_path = map(Path, sys.argv[1:3])
expected_sha = sys.argv[3]

def fail(message):
    print(f"account_login_api_smoke invalid={message}", file=sys.stderr)
    raise SystemExit(2)

def read(path):
    try:
        if path.stat().st_size > 1024 * 1024:
            fail(f"response_too_large:{path.name}")
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        fail(f"json:{path.name}:{type(exc).__name__}")
    if not isinstance(payload, dict):
        fail(f"payload_type:{path.name}")
    return payload

status = read(status_path)
login = read(login_path)
if not (
    status.get("status") == "ok"
    and status.get("required") is True
    and status.get("authenticated") is False
    and status.get("user_initialized") is True
    and type(status.get("user_count")) is int
    and status["user_count"] >= 1
    and status.get("registration_open") is False
):
    fail("status_or_initialized_account")
if not (
    login.get("status") == "error"
    and login.get("error") == "invalid_credentials"
    and login.get("authenticated") is not True
):
    fail("negative_login_contract")
print(
    "account_login_api_smoke status=PASS "
    f"build={expected_sha} initialized_users={status['user_count']}"
)
PY
  then
    rm -f -- "$status_response" "$login_response" "$login_request" \
      "$static_response"
    return 1
  fi
  if ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --output "$static_response" http://127.0.0.1/login || \
    ! cmp --silent "$PREPARED_CODE_ROOT/server/static/login.html" \
      "$static_response" || \
    ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --output "$static_response" "http://127.0.0.1$login_script_url" || \
    ! cmp --silent "$PREPARED_CODE_ROOT/server/static/js/login.js" \
      "$static_response" || \
    ! grep -F -- "fetch('/api/auth/' + mode" "$static_response" >/dev/null || \
    ! grep -F -- "fetch('/api/auth/status'" "$static_response" >/dev/null; then
    echo "Account login page/static release smoke failed" >&2
    rm -f -- "$status_response" "$login_response" "$login_request" \
      "$static_response"
    return 1
  fi
  rm -f -- "$status_response" "$login_response" "$login_request" \
    "$static_response"
  echo "Account login API and page smoke passed"
}
verify_strategy_governance_api_and_page_smoke() {
  local expected_sha="$1"
  local expected_trade_date="$2"
  local governance_response index_response app_response admin_header app_script_url
  [[ "$expected_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$expected_trade_date" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || return 1
  app_script_url="$(release_page_asset_url \
    "$PREPARED_CODE_ROOT/server/static/index.html" \
    /static/js/app.js)" || return 1
  governance_response="$(mktemp)" || return 1
  index_response="$(mktemp)" || {
    rm -f -- "$governance_response"
    return 1
  }
  app_response="$(mktemp)" || {
    rm -f -- "$governance_response" "$index_response"
    return 1
  }
  admin_header="$(mktemp)" || {
    rm -f -- "$governance_response" "$index_response" "$app_response"
    return 1
  }
  chown "$SERVICE_USER:$SERVICE_USER" "$admin_header" || {
    rm -f -- "$governance_response" "$index_response" "$app_response" \
      "$admin_header"
    return 1
  }
  chmod 0600 "$governance_response" "$index_response" "$app_response" \
    "$admin_header" || {
    rm -f -- "$governance_response" "$index_response" "$app_response" \
      "$admin_header"
    return 1
  }
  if ! write_admin_auth_header_file "$admin_header"; then
    rm -f -- "$governance_response" "$index_response" "$app_response" \
      "$admin_header"
    return 1
  fi
  if ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --header @"$admin_header" \
      --output "$governance_response" \
      "http://127.0.0.1/api/strategy-center/governance?trade_date=$expected_trade_date"; then
    cat "$governance_response" >&2
    rm -f -- "$governance_response" "$index_response" "$app_response" \
      "$admin_header"
    return 1
  fi
  if ! "$BOOTSTRAP_PYTHON" -I - "$governance_response" \
      "$expected_sha" "$expected_trade_date" <<'PY'
import json
import re
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path

path = Path(sys.argv[1])
expected_sha, expected_trade_date = sys.argv[2:]

def unique_object(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate JSON key")
        value[key] = item
    return value

def fail(message):
    print(f"strategy_governance_api_smoke invalid={message}", file=sys.stderr)
    raise SystemExit(2)

def require_hash(value, length):
    return re.fullmatch(rf"[0-9a-f]{{{length}}}", str(value or "")) is not None

try:
    if path.stat().st_size > 8 * 1024 * 1024:
        fail("response_too_large")
    payload = json.loads(
        path.read_text(encoding="utf-8"), object_pairs_hook=unique_object,
    )
except Exception as exc:
    fail(f"json:{type(exc).__name__}")
if not isinstance(payload, dict):
    fail("payload_type")
run_uid = str(payload.get("run_uid") or "")
result_hash = str(payload.get("canonical_result_hash") or "")
if not (
    payload.get("status") == "ok"
    and payload.get("result_mode") == "CANONICAL_PERSISTED"
    and payload.get("is_canonical") is True
    and payload.get("ranking_response_bounded") is True
    and payload.get("trade_date") == expected_trade_date
    and payload.get("build_commit_sha") == expected_sha
    and payload.get("decision_contract_version")
    == "strategy-governance-decision.v7"
    and require_hash(run_uid, 32)
    and require_hash(result_hash, 64)
    and require_hash(payload.get("decision_hash"), 64)
):
    fail("canonical_identity")

authority_fields = {
    "automatic_real_order_submission",
    "real_order_authority",
    "real_order_submission_enabled",
    "real_order_submission",
    "real_orders_allowed",
    "real_order_allowed",
    "automatic_real_order_authority",
    "real_trading_enabled",
    "order_authority",
}
def is_authority_field(key):
    return key in authority_fields or key.endswith(
        ("_automatic_real_order_submission", "_real_order_authority")
    )
def verify_authority(value, location="$"):
    if isinstance(value, dict):
        for key, item in value.items():
            if is_authority_field(key) and item is not False:
                fail(f"authority:{location}.{key}")
            verify_authority(item, f"{location}.{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            verify_authority(item, f"{location}[{index}]")
verify_authority(payload)

summary = payload.get("summary")
pools = payload.get("pools")
if not isinstance(summary, dict) or not isinstance(pools, dict):
    fail("summary_or_pools_type")
if set(pools) != {"observation", "confirmation", "tradable"}:
    fail("pool_names")
for name in ("observation", "confirmation", "tradable"):
    rows = pools.get(name)
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        fail(f"pool_rows:{name}")
    if summary.get(f"{name}_count") != len(rows):
        fail(f"pool_count:{name}")

rankings = payload.get("ranking_pages")
if not isinstance(rankings, dict) or set(rankings) != {"strategy", "combination"}:
    fail("ranking_pages")
for name, entity_type, collection_key, summary_key in (
    ("strategy", "STRATEGY", "strategies", "strategy_count"),
    ("combination", "COMBINATION", "combinations", "combination_count"),
):
    metadata = rankings.get(name)
    rows = payload.get(collection_key)
    total = summary.get(summary_key)
    if not (
        isinstance(metadata, dict)
        and isinstance(rows, list)
        and isinstance(total, int)
        and not isinstance(total, bool)
        and metadata.get("schema") == "probiga.governance-ranking-page.v1"
        and metadata.get("run_uid") == run_uid
        and metadata.get("canonical_result_hash") == result_hash
        and metadata.get("trade_date") == expected_trade_date
        and metadata.get("entity_type") == entity_type
        and metadata.get("total_count") == total
        and metadata.get("unfiltered_total_count") == total
        and metadata.get("offset") == 0
        and metadata.get("limit") == 50
        and len(rows) == min(50, total)
        and require_hash(metadata.get("page_hash"), 64)
    ):
        fail(f"ranking_identity:{name}")

allocations = payload.get("allocations")
if not isinstance(allocations, list) or not allocations:
    fail("allocations")
weights = []
try:
    for row in allocations:
        if not isinstance(row, dict):
            fail("allocation_row")
        raw = row.get("simulated_weight_pct")
        if isinstance(raw, bool):
            fail("allocation_bool")
        weight = Decimal(str(raw))
        if not weight.is_finite() or weight < 0:
            fail("allocation_weight")
        weights.append(weight)
except (InvalidOperation, TypeError, ValueError):
    fail("allocation_weight")
cash_count = sum(row.get("target_type") == "CASH" for row in allocations)
non_cash_count = sum(row.get("target_type") != "CASH" for row in allocations)
if sum(weights) != Decimal("100") or cash_count != 1:
    fail("allocation_conservation")
if summary.get("allocation_count") != non_cash_count:
    fail("allocation_count")
print(
    "strategy_governance_api_smoke status=PASS "
    f"trade_date={expected_trade_date} run_uid={run_uid} "
    f"canonical_result_hash={result_hash}"
)
PY
  then
    rm -f -- "$governance_response" "$index_response" "$app_response" \
      "$admin_header"
    return 1
  fi
  if ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --header @"$admin_header" \
      --output "$index_response" http://127.0.0.1/ || \
    ! cmp --silent "$PREPARED_CODE_ROOT/server/static/index.html" \
      "$index_response" || \
    ! grep -F -- 'id="tab-strategy-center"' "$index_response" >/dev/null; then
    echo "Strategy governance page entry smoke failed" >&2
    rm -f -- "$governance_response" "$index_response" "$app_response" \
      "$admin_header"
    return 1
  fi
  if ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --output "$app_response" "http://127.0.0.1$app_script_url" || \
    ! cmp --silent "$PREPARED_CODE_ROOT/server/static/js/app.js" \
      "$app_response" || \
    ! grep -F -- '/api/strategy-center/governance' "$app_response" >/dev/null || \
    ! grep -F -- '真实下单权限：关闭' "$app_response" >/dev/null; then
    echo "Strategy governance page application smoke failed" >&2
    rm -f -- "$governance_response" "$index_response" "$app_response" \
      "$admin_header"
    return 1
  fi
  if ! "$BOOTSTRAP_PYTHON" -I - "$app_response" <<'PY'
import re
import sys
from pathlib import Path

source = Path(sys.argv[1]).read_text(encoding="utf-8")
navigation = re.search(r"\bvar\s+APP_NAV\s*=\s*(\[.*?\]);", source, re.S)
if (not navigation or
        not re.search(r"\bid\s*:\s*(['\"])strategy-center\1", navigation.group(1)) or
        not re.search(r"\brenderSidebar\s*\(\s*APP_NAV\s*,", source)):
    raise SystemExit("strategy governance dynamic navigation entry missing")
PY
  then
    rm -f -- "$governance_response" "$index_response" "$app_response" \
      "$admin_header"
    return 1
  fi
  rm -f -- "$governance_response" "$index_response" "$app_response" \
    "$admin_header"
  echo "Strategy governance API and page smoke passed"
}
verify_strategy_pool_api_and_page_smoke() {
  local expected_sha="$1"
  local expected_trade_date="$2"
  local exact_response latest_response context_response static_response
  local admin_header
  [[ "$expected_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$expected_trade_date" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || return 1
  exact_response="$(mktemp)" || return 1
  latest_response="$(mktemp)" || {
    rm -f -- "$exact_response"
    return 1
  }
  context_response="$(mktemp)" || {
    rm -f -- "$exact_response" "$latest_response"
    return 1
  }
  static_response="$(mktemp)" || {
    rm -f -- "$exact_response" "$latest_response" "$context_response"
    return 1
  }
  admin_header="$(mktemp)" || {
    rm -f -- "$exact_response" "$latest_response" "$context_response" \
      "$static_response"
    return 1
  }
  chown "$SERVICE_USER:$SERVICE_USER" "$admin_header" || {
    rm -f -- "$exact_response" "$latest_response" "$context_response" \
      "$static_response" "$admin_header"
    return 1
  }
  chmod 0600 "$exact_response" "$latest_response" "$context_response" \
    "$static_response" "$admin_header" || {
    rm -f -- "$exact_response" "$latest_response" "$context_response" \
      "$static_response" "$admin_header"
    return 1
  }
  if ! write_admin_auth_header_file "$admin_header" || \
    ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --header @"$admin_header" --output "$exact_response" \
      "http://127.0.0.1/api/v3/stock-pool?trade_date=$expected_trade_date" || \
    ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --header @"$admin_header" --output "$latest_response" \
      "http://127.0.0.1/api/v3/stock-pool?before_session_date=$expected_trade_date" || \
    ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --header @"$admin_header" --output "$context_response" \
      "http://127.0.0.1/api/v3/context?trade_date=$expected_trade_date"; then
    cat "$exact_response" "$latest_response" "$context_response" >&2
    rm -f -- "$exact_response" "$latest_response" "$context_response" \
      "$static_response" "$admin_header"
    return 1
  fi
  if ! "$BOOTSTRAP_PYTHON" -I - "$exact_response" "$latest_response" \
      "$context_response" "$expected_sha" "$expected_trade_date" <<'PY'
import json
import re
import sys
from pathlib import Path

exact_path, latest_path, context_path = map(Path, sys.argv[1:4])
expected_sha, expected_trade_date = sys.argv[4:]

def fail(message):
    print(f"strategy_pool_api_smoke invalid={message}", file=sys.stderr)
    raise SystemExit(2)

def unique_object(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate JSON key")
        value[key] = item
    return value

def read_envelope(path):
    try:
        if path.stat().st_size > 16 * 1024 * 1024:
            fail(f"response_too_large:{path.name}")
        envelope = json.loads(
            path.read_text(encoding="utf-8"),
            object_pairs_hook=unique_object,
        )
    except Exception as exc:
        fail(f"json:{path.name}:{type(exc).__name__}")
    if not isinstance(envelope, dict):
        fail(f"envelope_type:{path.name}")
    if envelope.get("code_commit_sha") != expected_sha:
        fail(f"code_identity:{path.name}")
    payload = envelope.get("data")
    if not isinstance(payload, dict):
        fail(f"payload_type:{path.name}")
    return payload

def valid_pool(pool):
    items = pool.get("items")
    summary = pool.get("summary")
    status = str(pool.get("pool_status") or "").upper()
    if not (
        isinstance(pool.get("run_uid"), str)
        and bool(pool["run_uid"])
        and pool.get("pool_readable") is True
        and pool.get("run_status") == "COMPLETED"
        and pool.get("decision_integrity_verified") is True
        and status in {"READY", "EMPTY"}
        and re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}",
            str(pool.get("decision_session_date") or ""),
        )
        and re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}",
            str(pool.get("trade_date") or ""),
        )
        and isinstance(items, list)
        and all(isinstance(item, dict) for item in items)
        and isinstance(summary, dict)
    ):
        return False
    stock_count = summary.get("stock_count")
    candidate_count = summary.get("strategy_candidate_count")
    if (
        type(stock_count) is not int
        or stock_count != len(items)
        or type(candidate_count) is not int
        or candidate_count < 0
        or candidate_count != sum(
            item.get("is_strategy_candidate") is True for item in items
        )
    ):
        return False
    return (
        status == "READY" and candidate_count > 0
    ) or (
        status == "EMPTY" and candidate_count == 0
    )

def unavailable_pool(pool):
    return (
        pool.get("run_uid") is None
        and pool.get("pool_status") == "UNAVAILABLE"
        and pool.get("pool_readable") is False
        and pool.get("decision_integrity_verified") is False
        and pool.get("items") == []
    )

exact = read_envelope(exact_path)
latest = read_envelope(latest_path)
context = read_envelope(context_path)
if valid_pool(exact):
    exact_session = str(exact.get("decision_session_date") or "")
    if exact_session == expected_trade_date:
        if context.get("run_uid") != exact.get("run_uid"):
            fail("exact_context_run_uid")
        selected = exact
        mode = "EXACT_COMPLETED"
    elif exact_session < expected_trade_date:
        if not (
            exact.get("is_as_of_fallback") is True
            and exact.get("requested_trade_date") == expected_trade_date
            and exact.get("trade_date") == exact_session
            and exact.get("historical_read_only") is False
            and context.get("run_uid") == exact.get("run_uid")
            and context.get("requested_date") == expected_trade_date
            and context.get("decision_session_date") == expected_trade_date
            and context.get("data_date") == exact_session
            and context.get("is_as_of_fallback") is True
            and context.get("historical_read_only") is False
        ):
            fail("latest_as_of_contract")
        selected = exact
        mode = "LATEST_COMPLETED_AS_OF"
    else:
        fail("exact_session_date")
else:
    if not unavailable_pool(exact):
        fail("exact_unreadable_contract")
    if (
        context.get("decision_integrity_verified") is True
        and str(context.get("data_status") or "") == "READY"
        and str(context.get("decision_status") or "")
        in {"CANDIDATE_AVAILABLE", "EMPTY"}
    ):
        fail("context_ready_but_exact_pool_missing")
    if valid_pool(latest):
        if str(latest.get("decision_session_date") or "") >= expected_trade_date:
            fail("historical_pool_not_strictly_older")
        if not (
            latest.get("before_session_date") == expected_trade_date
            and latest.get("requested_trade_date") == expected_trade_date
            and latest.get("is_historical_fallback") is True
            and latest.get("historical_read_only") is True
            and latest.get("historical_fallback_status")
            == "HISTORICAL_READ_ONLY"
            and latest.get("historical_fallback_session_date")
            == latest.get("decision_session_date")
        ):
            fail("historical_pool_boundary_contract")
        selected = latest
        mode = "HISTORICAL_READ_ONLY"
    else:
        if not unavailable_pool(latest):
            fail("historical_pool_unavailable_contract")
        selected = latest
        mode = "UNAVAILABLE_NO_VERIFIED_POOL"
print(
    "strategy_pool_api_smoke status=PASS "
    f"mode={mode} requested_trade_date={expected_trade_date} "
    f"decision_session_date={selected.get('decision_session_date')} "
    f"run_uid={selected.get('run_uid')} "
    f"pool_status={selected.get('pool_status')}"
)
PY
  then
    rm -f -- "$exact_response" "$latest_response" "$context_response" \
      "$static_response" "$admin_header"
    return 1
  fi
  if ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --output "$static_response" http://127.0.0.1/static/trading-v3.html || \
    ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --output "$static_response" http://127.0.0.1/static/js/trading-v3.js; then
    echo "Strategy pool iframe/static release smoke failed" >&2
    rm -f -- "$exact_response" "$latest_response" "$context_response" \
      "$static_response" "$admin_header"
    return 1
  fi
  rm -f -- "$exact_response" "$latest_response" "$context_response" \
    "$static_response" "$admin_header"
  echo "Strategy pool API and real iframe page smoke passed"
}
verify_today_strategy_daily_result_smoke() {
  local expected_sha="$1"
  local expected_trade_date="$2"
  local response admin_header
  [[ "$expected_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  [[ "$expected_trade_date" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || return 1
  response="$(mktemp)" || return 1
  admin_header="$(mktemp)" || {
    rm -f -- "$response"
    return 1
  }
  chown "$SERVICE_USER:$SERVICE_USER" "$admin_header" || {
    rm -f -- "$response" "$admin_header"
    return 1
  }
  chmod 0600 "$response" "$admin_header" || {
    rm -f -- "$response" "$admin_header"
    return 1
  }
  if ! write_admin_auth_header_file "$admin_header" || \
    ! curl --fail-with-body --silent --show-error --retry 15 \
      --retry-all-errors --retry-delay 2 --retry-connrefused \
      --header @"$admin_header" --output "$response" \
      "http://127.0.0.1/api/v3/daily-result?trade_date=$expected_trade_date&force=true"; then
    cat "$response" >&2
    rm -f -- "$response" "$admin_header"
    return 1
  fi
  if ! "$BOOTSTRAP_PYTHON" -I - "$response" "$expected_sha" \
      "$expected_trade_date" <<'PY'
import json
import sys
from pathlib import Path

path = Path(sys.argv[1])
expected_sha, expected_trade_date = sys.argv[2:]

def fail(message):
    print(f"today_strategy_daily_result_smoke invalid={message}", file=sys.stderr)
    raise SystemExit(2)

try:
    if path.stat().st_size > 16 * 1024 * 1024:
        fail("response_too_large")
    envelope = json.loads(path.read_text(encoding="utf-8"))
except Exception as exc:
    fail(f"json:{type(exc).__name__}")

data = envelope.get("data") if isinstance(envelope, dict) else None
acceptance = data.get("acceptance") if isinstance(data, dict) else None
build = data.get("build_identity") if isinstance(data, dict) else None
valid = (
    envelope.get("status") == "ok"
    and envelope.get("code_commit_sha") == expected_sha
    and isinstance(data, dict)
    and data.get("schema") == "probiga.trading-v3.daily-result.v1"
    and data.get("delivery_status") == "COMPLETED"
    and data.get("reason_code") == "EXACT_DAILY_RESULT_VERIFIED"
    and data.get("requested_trade_date") == expected_trade_date
    and data.get("authoritative_closed_trade_date") == expected_trade_date
    and data.get("decision_session_date") == expected_trade_date
    and data.get("data_trade_date") == expected_trade_date
    and isinstance(data.get("run_uid"), str)
    and bool(data["run_uid"])
    and isinstance(acceptance, dict)
    and acceptance.get("accepted") is True
    and isinstance(build, dict)
    and build.get("api_build_sha") == expected_sha
    and build.get("canonical_pool_build_sha") == expected_sha
    and build.get("all_match") is True
    and data.get("automatic_real_order_submission") is False
    and data.get("real_order_authority") is False
)
if not valid:
    fail("exact_daily_result_not_accepted")
print(
    "today_strategy_daily_result_smoke status=PASS "
    f"trade_date={expected_trade_date} run_uid={data['run_uid']}"
)
PY
  then
    rm -f -- "$response" "$admin_header"
    return 1
  fi
  rm -f -- "$response" "$admin_header"
  echo "Today strategy daily-result API smoke passed"
}
release_identity_check() {
  local require_clean="$1"
  local checkout_root="${2:-$REPOSITORY_ROOT}"
  (
  cd "$checkout_root"
  sudo -u "$SERVICE_USER" /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin \
    GIT_OPTIONAL_LOCKS=0 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONSAFEPATH=1 \
    PROBIGA_DEPLOYMENT_MODE=production \
    PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
    PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$EXPECTED_SHA/component-release.json" \
    PROBIGA_CODE_ROOT="$checkout_root" \
    PROBIGA_EXPECTED_ADATA_SHA="$EXPECTED_ADATA_SHA" \
    PROBIGA_EXPECTED_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256" \
    PROBIGA_ADATA_SOURCE_DIR="$ADATA_SOURCE" \
    PROBIGA_RELEASE_TREE_SHA256="$EXPECTED_RELEASE_TREE_SHA256" \
    PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
    PYTHONPATH="$ADATA_SOURCE:$checkout_root" \
    PROBIGA_RELEASE_IDENTITY_REQUIRE_CLEAN="$require_clean" \
    "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P -c \
    'import json, os; from server.api.routers.health import _deployed_git_revision; info = _deployed_git_revision(); print(json.dumps(info, ensure_ascii=True, sort_keys=True)); raise SystemExit(2 if os.environ["PROBIGA_RELEASE_IDENTITY_REQUIRE_CLEAN"] == "1" and (info.get("matches_expected") is not True or info.get("code_worktree_clean") is not True) else 0)'
  )
}
BOOTSTRAP_PYTHON=/usr/bin/python3.14
test -x "$BOOTSTRAP_PYTHON"
test "$(stat -c '%U' "$BOOTSTRAP_PYTHON")" = root
sudo -u "$SERVICE_USER" test ! -w "$BOOTSTRAP_PYTHON"
test "$($BOOTSTRAP_PYTHON -I -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" = "3.14"
QMT_EDGE_DEPLOYMENT_ATTEMPT_ID="$(
  "$BOOTSTRAP_PYTHON" -I -c 'import secrets; print(secrets.token_hex(16))'
)"
[[ "$QMT_EDGE_DEPLOYMENT_ATTEMPT_ID" =~ ^[0-9a-f]{32}$ ]]
readonly QMT_EDGE_DEPLOYMENT_ATTEMPT_ID
CUTOVER_STARTED=0
DEFERRED_DB_CUTOVER_STARTED=0
CUTOVER_BASE_SCHEMA_STARTED=0
CUTOVER_BASE_SCHEMA_APPLIED=0
DEFERRED_RELEASE_WRITER_FENCE_STARTED=0
DEFERRED_SCHEDULER_EXPECTED_SHA=""
DEFERRED_SCHEDULER_CODE_ROOT=""
CUTOVER_STEP=preparation
API_STOPPED=0
DEPLOY_SUCCEEDED=0
NEW_VENV_LINK=0
STAGING_WORKTREE=""
PREPARED_CODE_ROOT="$CODE_RELEASE_ROOT/$EXPECTED_SHA"
CODE_VALIDATION_ROOT=""
NEW_CODE_RELEASE=0
SCHEDULER_UNIT_TOUCHED=0
PRE_CUTOVER_SCHEDULER_STOPPED=0
QMT_EDGE_RECOVERABLE_HANDOFF_ATTEMPTED=0
ADATA_CACHE_BUILD=""
ADATA_SOURCE_BUILD=""
ADATA_BUILD_SOURCE=""
ADATA_WHEEL_DIR=""
EXPECTED_BUILD=""
EXPECTED_VENV_TARGET=""
RESOLVED_LOCK=""
TRUSTED_WHEEL_MANIFEST=""
TRUSTED_WHEELHOUSE=""
HEALTH_RESPONSE=""
PREPARED_MAIN_DROPIN=""
PREPARED_SCHEDULER_DROPIN=""
PREPARED_SCHEDULER_RESOURCES=""
PREPARED_AI_WORKER_DROPIN=""
PREVIOUS_DROPIN=""
PREVIOUS_LEGACY_MAIN_DROPIN_DIR=""
declare -a PREVIOUS_LEGACY_MAIN_DROPINS=()
PREVIOUS_SCHEDULER_DROPIN=""
PREVIOUS_LEGACY_SCHEDULER_DROPIN_DIR=""
declare -a PREVIOUS_LEGACY_SCHEDULER_DROPINS=()
PREVIOUS_AI_WORKER_DROPIN=""
PREVIOUS_LOCK_SNAPSHOT=""
GOVERNANCE_TASK_OLD_SOURCE=""
GOVERNANCE_TASK_NEW_SOURCE=""
QMT_ANNOUNCEMENT_TASK_OLD_SOURCE=""
QMT_ANNOUNCEMENT_TASK_NEW_SOURCE=""
GOVERNANCE_TASK_TOUCHED=0
QMT_ANNOUNCEMENT_TASK_TOUCHED=0
SCHEDULER_TASK_PLAN_FILE=""
SCHEDULER_TASK_BEFORE_FILE=""
GOVERNANCE_TRADE_DATE=""
QMT_HISTORY_PREFLIGHT_OUTPUT=""
QMT_HISTORY_WINDOW=""
DATABASE_FORWARD_MIGRATION_STARTED=0
cleanup_prepare_artifacts() {
  [ -z "$PREVIOUS_DROPIN" ] || rm -f -- "$PREVIOUS_DROPIN"
  [ -z "$PREVIOUS_LEGACY_MAIN_DROPIN_DIR" ] || \
    rm -rf -- "$PREVIOUS_LEGACY_MAIN_DROPIN_DIR"
  [ -z "$PREVIOUS_SCHEDULER_DROPIN" ] || \
    rm -f -- "$PREVIOUS_SCHEDULER_DROPIN"
  [ -z "$PREVIOUS_LEGACY_SCHEDULER_DROPIN_DIR" ] || \
    rm -rf -- "$PREVIOUS_LEGACY_SCHEDULER_DROPIN_DIR"
  [ -z "$PREVIOUS_AI_WORKER_DROPIN" ] || \
    rm -f -- "$PREVIOUS_AI_WORKER_DROPIN"
  [ -z "$PREVIOUS_LOCK_SNAPSHOT" ] || rm -f -- "$PREVIOUS_LOCK_SNAPSHOT"
  [ -z "$GOVERNANCE_TASK_OLD_SOURCE" ] || \
    rm -f -- "$GOVERNANCE_TASK_OLD_SOURCE"
  [ -z "$GOVERNANCE_TASK_NEW_SOURCE" ] || \
    rm -f -- "$GOVERNANCE_TASK_NEW_SOURCE"
  [ -z "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE" ] || \
    rm -f -- "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE"
  [ -z "$QMT_ANNOUNCEMENT_TASK_NEW_SOURCE" ] || \
    rm -f -- "$QMT_ANNOUNCEMENT_TASK_NEW_SOURCE"
  [ -z "$PREPARED_MAIN_DROPIN" ] || rm -f -- "$PREPARED_MAIN_DROPIN"
  [ -z "$PREPARED_SCHEDULER_DROPIN" ] || \
    rm -f -- "$PREPARED_SCHEDULER_DROPIN"
  [ -z "$PREPARED_SCHEDULER_RESOURCES" ] || \
    rm -f -- "$PREPARED_SCHEDULER_RESOURCES"
  [ -z "$PREPARED_AI_WORKER_DROPIN" ] || \
    rm -f -- "$PREPARED_AI_WORKER_DROPIN"
}
PREVIOUS_DROPIN="$(mktemp)"
PREVIOUS_DROPIN_PRESENT=0
if sudo test -f "$MAIN_RELEASE_DROPIN"; then
  sudo cat "$MAIN_RELEASE_DROPIN" > "$PREVIOUS_DROPIN"
  PREVIOUS_DROPIN_PRESENT=1
fi
PREVIOUS_LEGACY_MAIN_DROPIN_DIR="$(mktemp -d)"
for legacy_main_dropin in "${LEGACY_MAIN_OVERRIDE_DROPINS[@]}"; do
  if sudo test -f "$legacy_main_dropin"; then
    sudo cat "$legacy_main_dropin" > \
      "$PREVIOUS_LEGACY_MAIN_DROPIN_DIR/$(basename "$legacy_main_dropin")"
    PREVIOUS_LEGACY_MAIN_DROPINS+=("$legacy_main_dropin")
  fi
done
PREVIOUS_SCHEDULER_DROPIN="$(mktemp)"
PREVIOUS_SCHEDULER_DROPIN_PRESENT=0
if sudo test -f "$SCHEDULER_UNIT"; then
  sudo cat "$SCHEDULER_UNIT" > "$PREVIOUS_SCHEDULER_DROPIN"
  PREVIOUS_SCHEDULER_DROPIN_PRESENT=1
fi
PREVIOUS_LEGACY_SCHEDULER_DROPIN_DIR="$(mktemp -d)"
for legacy_scheduler_dropin in "${LEGACY_SCHEDULER_OVERRIDE_DROPINS[@]}"; do
  if sudo test -f "$legacy_scheduler_dropin"; then
    sudo cat "$legacy_scheduler_dropin" > \
      "$PREVIOUS_LEGACY_SCHEDULER_DROPIN_DIR/$(basename "$legacy_scheduler_dropin")"
    PREVIOUS_LEGACY_SCHEDULER_DROPINS+=("$legacy_scheduler_dropin")
  fi
done
PREVIOUS_AI_WORKER_DROPIN="$(mktemp)"
PREVIOUS_AI_WORKER_DROPIN_PRESENT=0
if sudo test -f "$AI_WORKER_DROPIN"; then
  sudo cat "$AI_WORKER_DROPIN" > "$PREVIOUS_AI_WORKER_DROPIN"
  PREVIOUS_AI_WORKER_DROPIN_PRESENT=1
fi
dropin_environment_value() {
  local name="$1"
  sed -n "s|^Environment=$name=||p" "$PREVIOUS_DROPIN" | tail -n 1
}
strict_stopped_dropin_environment_value() {
  local name="$1"
  local -a values=()
  mapfile -t values < <(
    sed -n "s|^Environment=$name=||p" "$PREVIOUS_DROPIN"
  ) || return 1
  test "${#values[@]}" -eq 1 || return 1
  test -n "${values[0]}" || return 1
  printf '%s\n' "${values[0]}"
}
strict_stopped_dropin_execstart() {
  local -a values=()
  mapfile -t values < <(sed -n 's/^ExecStart=\(.\+\)$/\1/p' "$PREVIOUS_DROPIN") || \
    return 1
  test "${#values[@]}" -eq 1 || return 1
  case "${values[0]}" in
    '/usr/bin/env -i '*) ;;
    *) return 1 ;;
  esac
  printf '%s\n' "${values[0]}"
}
strict_stopped_dropin_venv() {
  local execstart="$1"
  local candidate_root
  local candidate_venv
  local -a matching_venvs=()
  for candidate_root in "$RELEASE_VENV_ROOT" "$LEGACY_RELEASE_VENV_ROOT"; do
    candidate_venv="$(printf '%s\n' "$execstart" | sed -n \
      "s|.* \($candidate_root/[0-9a-f]\{40\}\)/bin/python -P -m uvicorn server.api.main:app .*|\1|p")"
    if [ -n "$candidate_venv" ]; then
      matching_venvs+=("$candidate_venv")
    fi
  done
  test "${#matching_venvs[@]}" -eq 1 || return 1
  printf '%s\n' "${matching_venvs[0]}"
}
assert_stopped_previous_runtime_process_state() {
  local main_active
  local main_pid
  local scheduler_active
  local scheduler_load
  local scheduler_pid
  local scheduler_unit_file
  main_active="$(systemctl show -p ActiveState --value "$MAIN_SERVICE")" || \
    return 1
  main_pid="$(systemctl show -p MainPID --value "$MAIN_SERVICE")" || return 1
  case "$main_active" in inactive|failed) ;; *) return 1 ;; esac
  test "$main_pid" = 0 || return 1
  scheduler_load="$(systemctl show -p LoadState --value probiga-scheduler)" || \
    return 1
  scheduler_active="$(systemctl show \
    -p ActiveState --value probiga-scheduler)" || return 1
  scheduler_pid="$(systemctl show -p MainPID --value probiga-scheduler)" || \
    return 1
  scheduler_unit_file="$(systemctl show \
    -p UnitFileState --value probiga-scheduler)" || return 1
  test "$scheduler_load" = loaded || return 1
  test "$scheduler_active" = inactive || return 1
  test "$scheduler_pid" = 0 || return 1
  case "$scheduler_unit_file" in enabled|disabled) ;; *) return 1 ;; esac
  return 0
}
assert_previous_stopped_main_restored() {
  test "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 || return 1
  test "$(systemctl show -p ActiveState --value "$MAIN_SERVICE")" = \
    inactive || return 1
  test "$(systemctl show -p MainPID --value "$MAIN_SERVICE")" = 0 || return 1
  test "$(systemctl show -p UnitFileState --value "$MAIN_SERVICE")" = \
    "$PREVIOUS_MAIN_UNIT_FILE_STATE" || return 1
  controlled_guard_assert_file "$MAIN_RELEASE_DROPIN" 644 || return 1
  cmp --silent "$MAIN_RELEASE_DROPIN" "$PREVIOUS_DROPIN" || return 1
  return 0
}
verify_previous_main_health_or_stopped() {
  local health_path="$1"
  local retry_count="$2"
  local retry_delay="$3"
  case "$health_path" in /api/health|/api/health/runtime) ;; *) return 1 ;; esac
  case "$retry_count" in 3|15) ;; *) return 1 ;; esac
  case "$retry_delay" in 1|2) ;; *) return 1 ;; esac
  if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
    assert_previous_stopped_main_restored || return 1
    return 0
  fi
  systemctl is-active --quiet "$MAIN_SERVICE" || return 1
  curl --fail --silent --show-error --retry "$retry_count" \
    --retry-all-errors --retry-delay "$retry_delay" --retry-connrefused \
    "http://127.0.0.1$health_path" >/dev/null
}
PREVIOUS_MAIN_PID="$(systemctl show "$MAIN_SERVICE" --property=MainPID --value)"
case "$PREVIOUS_MAIN_PID" in
  0)
    test "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 || {
      echo "active probiga service has no main PID" >&2
      exit 2
    }
    assert_stopped_previous_runtime_process_state || {
      echo "stopped production writer state is incomplete or unsafe" >&2
      exit 2
    }
    if [ "$PREVIOUS_DROPIN_PRESENT" -ne 1 ] || \
      ! controlled_guard_assert_file "$MAIN_RELEASE_DROPIN" 644 || \
      ! cmp --silent "$MAIN_RELEASE_DROPIN" "$PREVIOUS_DROPIN" || \
      [ "${#PREVIOUS_LEGACY_MAIN_DROPINS[@]}" -ne 0 ]; then
      echo "stopped probiga service has no safe immutable runtime definition" >&2
      exit 2
    fi
    ;;
  ''|*[!0-9]*)
    echo "probiga service exposed an invalid main PID" >&2
    exit 2
    ;;
  *)
    if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ] || \
      [ "$PREVIOUS_MAIN_OBSERVED_ACTIVE_STATE" != active ]; then
      echo "stopped probiga service unexpectedly retained a main PID" >&2
      exit 2
    fi
    ;;
esac
runtime_environment_value() {
  local name="$1"
  if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
    return 0
  fi
  tr '\0' '\n' < "/proc/$PREVIOUS_MAIN_PID/environ" \
    | sed -n "s|^$name=||p" \
    | tail -n 1
}
STOPPED_PREVIOUS_EXECSTART=""
if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
  PREVIOUS_RELEASE_REVISION="$(strict_stopped_dropin_environment_value \
    PROBIGA_EXPECTED_GIT_SHA)"
  STOPPED_PREVIOUS_EXECSTART="$(strict_stopped_dropin_execstart)"
  PREVIOUS_VENV="$(strict_stopped_dropin_venv \
    "$STOPPED_PREVIOUS_EXECSTART")"
else
  PREVIOUS_RELEASE_REVISION="$(runtime_environment_value \
    PROBIGA_EXPECTED_GIT_SHA)"
  PREVIOUS_VENV=""
fi
if [ -n "$PREVIOUS_RELEASE_REVISION" ]; then
  [[ "$PREVIOUS_RELEASE_REVISION" =~ ^[0-9a-f]{40}$ ]]
fi
if [ -z "$PREVIOUS_RELEASE_REVISION" ]; then
  for candidate_root in "$RELEASE_VENV_ROOT" "$LEGACY_RELEASE_VENV_ROOT"; do
    candidate_revision="$(sed -n \
      "s|^ExecStart=.*$candidate_root/\([0-9a-f]\{40\}\)/bin/python .*|\1|p" \
      "$PREVIOUS_DROPIN" | tail -n 1)"
    if [ -n "$candidate_revision" ]; then
      test -z "$PREVIOUS_RELEASE_REVISION"
      PREVIOUS_RELEASE_REVISION="$candidate_revision"
      PREVIOUS_VENV="$candidate_root/$candidate_revision"
    fi
  done
else
  if [ -z "$PREVIOUS_VENV" ] && \
    [ "$PREVIOUS_MAIN_WAS_STOPPED" -ne 1 ]; then
    for candidate_root in "$RELEASE_VENV_ROOT" "$LEGACY_RELEASE_VENV_ROOT"; do
      if [ -L "$candidate_root/$PREVIOUS_RELEASE_REVISION" ]; then
        PREVIOUS_VENV="$candidate_root/$PREVIOUS_RELEASE_REVISION"
        break
      fi
    done
  fi
  if [ -z "$PREVIOUS_VENV" ] && \
    [ "$PREVIOUS_MAIN_WAS_STOPPED" -ne 1 ]; then
    runtime_python_argv0="$(tr '\0' '\n' \
      < "/proc/$PREVIOUS_MAIN_PID/cmdline" | head -n 1)"
    case "$runtime_python_argv0" in
      "$RELEASE_VENV_ROOT"/[0-9a-f][0-9a-f]*/bin/python|\
      "$LEGACY_RELEASE_VENV_ROOT"/[0-9a-f][0-9a-f]*/bin/python)
        runtime_argv0_venv="$(dirname "$(dirname "$runtime_python_argv0")")"
        runtime_argv0_revision="$(basename "$runtime_argv0_venv")"
        [[ "$runtime_argv0_revision" =~ ^[0-9a-f]{40}$ ]]
        if [ -L "$runtime_argv0_venv" ] && \
          [ -x "$runtime_argv0_venv/bin/python" ]; then
          PREVIOUS_VENV="$runtime_argv0_venv"
        fi
        ;;
    esac
  fi
  if [ -z "$PREVIOUS_VENV" ] && \
    [ "$PREVIOUS_MAIN_WAS_STOPPED" -ne 1 ]; then
    running_venv=""
    mapfile -t matching_venvs < <(
      find "$RELEASE_VENV_ROOT" "$LEGACY_RELEASE_VENV_ROOT" \
        -mindepth 1 -maxdepth 1 -type d \
        -name "build-$PREVIOUS_RELEASE_REVISION-*" -print
    )
    if [ "${#matching_venvs[@]}" -eq 1 ]; then
      running_venv="${matching_venvs[0]}"
    else
      for candidate_venv in "${matching_venvs[@]}"; do
        if grep -aFq -- "$candidate_venv" \
          "/proc/$PREVIOUS_MAIN_PID/maps"; then
          test -z "$running_venv"
          running_venv="$candidate_venv"
        fi
      done
    fi
    test -n "$running_venv"
    test -x "$running_venv/bin/python"
    test "$(stat -c '%U' "$running_venv")" = root
    candidate_root="$(dirname "$running_venv")"
    recovered_link="$candidate_root/.recover-$PREVIOUS_RELEASE_REVISION-$$"
    test ! -e "$candidate_root/$PREVIOUS_RELEASE_REVISION"
    test ! -L "$candidate_root/$PREVIOUS_RELEASE_REVISION"
    ln -s "$running_venv" "$recovered_link"
    mv -T "$recovered_link" "$candidate_root/$PREVIOUS_RELEASE_REVISION"
    PREVIOUS_VENV="$candidate_root/$PREVIOUS_RELEASE_REVISION"
    echo "Recovered active release venv link for $PREVIOUS_RELEASE_REVISION" >&2
  fi
  test -n "$PREVIOUS_VENV"
fi
PREVIOUS_INPUT_LOCK_SHA256=""
PREVIOUS_RESOLVED_FREEZE_SHA256=""
if [ -n "$PREVIOUS_RELEASE_REVISION" ]; then
  PREVIOUS_SHA="$PREVIOUS_RELEASE_REVISION"
  if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
    test "$(basename "$PREVIOUS_VENV")" = "$PREVIOUS_RELEASE_REVISION"
  fi
  test -L "$PREVIOUS_VENV"
  PREVIOUS_VENV_TARGET="$(readlink -f "$PREVIOUS_VENV")"
  case "$PREVIOUS_VENV_TARGET" in
    "$RELEASE_VENV_ROOT"/build-*|"$LEGACY_RELEASE_VENV_ROOT"/build-*) ;;
    *) echo "previous release venv escaped its immutable root" >&2; exit 2 ;;
  esac
  test "$(dirname "$PREVIOUS_VENV_TARGET")" = "$(dirname "$PREVIOUS_VENV")"
  test -x "$PREVIOUS_VENV/bin/python"
  if [ -f "$PREVIOUS_VENV/.requirements.input.sha256" ]; then
    PREVIOUS_INPUT_LOCK_SHA256="$(cat \
      "$PREVIOUS_VENV/.requirements.input.sha256")"
    [[ "$PREVIOUS_INPUT_LOCK_SHA256" =~ ^[0-9a-f]{64}$ ]]
  fi
  if [ -f "$PREVIOUS_VENV/.requirements.freeze.sha256" ]; then
    PREVIOUS_RESOLVED_FREEZE_SHA256="$(cat \
      "$PREVIOUS_VENV/.requirements.freeze.sha256")"
    [[ "$PREVIOUS_RESOLVED_FREEZE_SHA256" =~ ^[0-9a-f]{64}$ ]]
  fi
  if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
    test -f "$PREVIOUS_VENV/.probiga.gitsha"
    test ! -L "$PREVIOUS_VENV/.probiga.gitsha"
    test "$(cat "$PREVIOUS_VENV/.probiga.gitsha")" = \
      "$PREVIOUS_RELEASE_REVISION"
    test -f "$PREVIOUS_VENV/.requirements.input"
    test -f "$PREVIOUS_VENV/.requirements.input.sha256"
    test -f "$PREVIOUS_VENV/.requirements.freeze.sha256"
    test "$(sha256sum "$PREVIOUS_VENV/.requirements.input" | cut -d' ' -f1)" = \
      "$PREVIOUS_INPUT_LOCK_SHA256"
  fi
  PREVIOUS_LOCK_SNAPSHOT="$(mktemp)"
  PYTHONDONTWRITEBYTECODE=1 "$PREVIOUS_VENV/bin/python" \
    -m pip freeze --all --exclude-editable \
    | awk 'tolower($0) !~ /^adata([[:space:]]|==|@)/' \
    | LC_ALL=C sort > "$PREVIOUS_LOCK_SNAPSHOT"
  if [ -n "$PREVIOUS_RESOLVED_FREEZE_SHA256" ]; then
    test "$(sha256sum "$PREVIOUS_LOCK_SNAPSHOT" | cut -d' ' -f1)" = \
      "$PREVIOUS_RESOLVED_FREEZE_SHA256"
  fi
  rm -f "$PREVIOUS_LOCK_SNAPSHOT"
  assert_service_cannot_write_tree "$PREVIOUS_VENV_TARGET" \
    "previous release virtual environment"
  if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
    controlled_guard_assert_immutable_venv_tree "$PREVIOUS_VENV_TARGET"
  fi
fi
if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
  PREVIOUS_CODE_ROOT="$(strict_stopped_dropin_environment_value \
    PROBIGA_CODE_ROOT)"
else
  PREVIOUS_CODE_ROOT="$(dropin_environment_value PROBIGA_CODE_ROOT)"
fi
if [ -z "$PREVIOUS_CODE_ROOT" ] && \
  [ "$PREVIOUS_MAIN_WAS_STOPPED" -ne 1 ]; then
  PREVIOUS_CODE_ROOT="$(runtime_environment_value PROBIGA_CODE_ROOT)"
fi
if [ -z "$PREVIOUS_CODE_ROOT" ] && \
  [ "$PREVIOUS_SHA" = "$LEGACY_LIVE_SHA" ]; then
  PREVIOUS_CODE_ROOT="$REPOSITORY_ROOT"
fi
case "$PREVIOUS_CODE_ROOT" in
  "$REPOSITORY_ROOT")
    echo "legacy mutable code checkout cannot be used as a rollback seed; migrate the active runtime to a sealed /opt/ProBigA-releases/<sha> release out of band" >&2
    exit 2
    ;;
  "$CODE_RELEASE_ROOT/$PREVIOUS_SHA")
    test ! -L "$PREVIOUS_CODE_ROOT"
    test -d "$PREVIOUS_CODE_ROOT"
    test "$(git -C "$PREVIOUS_CODE_ROOT" rev-parse HEAD)" = "$PREVIOUS_SHA"
    if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
      test "$(stat -c '%U:%G' "$PREVIOUS_CODE_ROOT")" = root:root
      test -z "$(find -P "$PREVIOUS_CODE_ROOT" -xdev \
        \( ! -user root -o -perm /022 \) -print -quit)"
    fi
    assert_service_cannot_write_release_paths "$PREVIOUS_CODE_ROOT"
    ;;
  *)
    echo "previous code root escaped immutable release storage" >&2
    exit 2
    ;;
esac
if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
  PREVIOUS_ADATA_SHA="$(strict_stopped_dropin_environment_value \
    PROBIGA_EXPECTED_ADATA_SHA)"
  PREVIOUS_ADATA_TREE_SHA256="$(strict_stopped_dropin_environment_value \
    PROBIGA_EXPECTED_ADATA_TREE_SHA256)"
  PREVIOUS_ADATA_SOURCE="$(strict_stopped_dropin_environment_value \
    PROBIGA_ADATA_SOURCE_DIR)"
else
  PREVIOUS_ADATA_SHA="$(dropin_environment_value PROBIGA_EXPECTED_ADATA_SHA)"
  PREVIOUS_ADATA_TREE_SHA256="$(dropin_environment_value PROBIGA_EXPECTED_ADATA_TREE_SHA256)"
  PREVIOUS_ADATA_SOURCE="$(dropin_environment_value PROBIGA_ADATA_SOURCE_DIR)"
fi
if [ -z "$PREVIOUS_ADATA_SHA" ] && \
  [ "$PREVIOUS_MAIN_WAS_STOPPED" -ne 1 ]; then
  PREVIOUS_ADATA_SHA="$(runtime_environment_value PROBIGA_EXPECTED_ADATA_SHA)"
fi
if [ -z "$PREVIOUS_ADATA_TREE_SHA256" ] && \
  [ "$PREVIOUS_MAIN_WAS_STOPPED" -ne 1 ]; then
  PREVIOUS_ADATA_TREE_SHA256="$(runtime_environment_value PROBIGA_EXPECTED_ADATA_TREE_SHA256)"
fi
if [ -z "$PREVIOUS_ADATA_SOURCE" ] && \
  [ "$PREVIOUS_MAIN_WAS_STOPPED" -ne 1 ]; then
  PREVIOUS_ADATA_SOURCE="$(runtime_environment_value PROBIGA_ADATA_SOURCE_DIR)"
fi
if [ -n "$PREVIOUS_ADATA_SHA$PREVIOUS_ADATA_TREE_SHA256$PREVIOUS_ADATA_SOURCE" ]; then
  [[ "$PREVIOUS_ADATA_SHA" =~ ^[0-9a-f]{40}$ ]]
  [[ "$PREVIOUS_ADATA_TREE_SHA256" =~ ^[0-9a-f]{64}$ ]]
  test -d "$PREVIOUS_ADATA_SOURCE"
  test "$(cat "$PREVIOUS_ADATA_SOURCE/.probiga-adata.gitsha")" = \
    "$PREVIOUS_ADATA_SHA"
  test "$(cat "$PREVIOUS_ADATA_SOURCE/.probiga-adata.tree.sha256")" = \
    "$PREVIOUS_ADATA_TREE_SHA256"
  sudo -u "$SERVICE_USER" test ! -w "$PREVIOUS_ADATA_SOURCE"
  sudo -u "$SERVICE_USER" test ! -w "$(dirname "$PREVIOUS_ADATA_SOURCE")"
  sudo -u "$SERVICE_USER" test ! -w "$(dirname "$(dirname "$PREVIOUS_ADATA_SOURCE")")"
  sudo -u "$SERVICE_USER" test ! -w \
    "$(dirname "$(dirname "$(dirname "$PREVIOUS_ADATA_SOURCE")")")"
else
  echo "legacy mutable adata checkout cannot be used as a rollback seed" >&2
  exit 2
fi
if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
  PREVIOUS_RELEASE_TREE_SHA256="$(strict_stopped_dropin_environment_value \
    PROBIGA_RELEASE_TREE_SHA256)"
  PREVIOUS_ADAPTER_REGISTRY_SEAL_SHA256="$(
    strict_stopped_dropin_environment_value \
      PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256
  )"
  PREVIOUS_BUILD_COMMIT_SHA="$(strict_stopped_dropin_environment_value \
    PROBIGA_BUILD_COMMIT_SHA)"
  test "$(strict_stopped_dropin_environment_value \
    API_EMBEDDED_SCHEDULER_ENABLED)" = false
  test "$(strict_stopped_dropin_environment_value \
    PROBIGA_DEPLOYMENT_MODE)" = production
  test "$PREVIOUS_BUILD_COMMIT_SHA" = "$PREVIOUS_RELEASE_REVISION"
  [[ "$PREVIOUS_RELEASE_TREE_SHA256" =~ ^[0-9a-f]{64}$ ]]
  [[ "$PREVIOUS_ADAPTER_REGISTRY_SEAL_SHA256" =~ ^[0-9a-f]{64}$ ]]
  test -f "$PREVIOUS_VENV/.adata.gitsha"
  test -f "$PREVIOUS_VENV/.adata.tree.sha256"
  test -f "$PREVIOUS_VENV/.release-tree.sha256"
  test -f "$PREVIOUS_VENV/.adapter-registry-seal.sha256"
  test "$(cat "$PREVIOUS_VENV/.adata.gitsha")" = "$PREVIOUS_ADATA_SHA"
  test "$(cat "$PREVIOUS_VENV/.adata.tree.sha256")" = \
    "$PREVIOUS_ADATA_TREE_SHA256"
  test "$(cat "$PREVIOUS_VENV/.release-tree.sha256")" = \
    "$PREVIOUS_RELEASE_TREE_SHA256"
  test "$(cat "$PREVIOUS_VENV/.adapter-registry-seal.sha256")" = \
    "$PREVIOUS_ADAPTER_REGISTRY_SEAL_SHA256"
  PREVIOUS_RELEASE_TREE_OID="$(git -C "$PREVIOUS_CODE_ROOT" rev-parse \
    "${PREVIOUS_RELEASE_REVISION}^{tree}")"
  PREVIOUS_COMPUTED_RELEASE_TREE_SHA256="$(
    printf '{"kind":"git-tree","tree":"%s"}' "$PREVIOUS_RELEASE_TREE_OID" \
      | sha256sum | cut -d' ' -f1
  )"
  test "$PREVIOUS_COMPUTED_RELEASE_TREE_SHA256" = \
    "$PREVIOUS_RELEASE_TREE_SHA256"
  test "$(grep -c \
    '^ADAPTER_REGISTRY_SEAL_SHA256=[0-9a-f]\{64\}$' \
    "$PREVIOUS_CODE_ROOT/deploy/production_release.env")" -eq 1
  test "$(sed -n 's/^ADAPTER_REGISTRY_SEAL_SHA256=//p' \
    "$PREVIOUS_CODE_ROOT/deploy/production_release.env")" = \
    "$PREVIOUS_ADAPTER_REGISTRY_SEAL_SHA256"
  for stopped_execstart_identity in \
    "API_EMBEDDED_SCHEDULER_ENABLED=false" \
    "PROBIGA_DEPLOYMENT_MODE=production" \
    "PROBIGA_EXPECTED_GIT_SHA=$PREVIOUS_RELEASE_REVISION" \
    "PROBIGA_BUILD_COMMIT_SHA=$PREVIOUS_RELEASE_REVISION" \
    "PROBIGA_CODE_ROOT=$PREVIOUS_CODE_ROOT" \
    "PROBIGA_EXPECTED_ADATA_SHA=$PREVIOUS_ADATA_SHA" \
    "PROBIGA_EXPECTED_ADATA_TREE_SHA256=$PREVIOUS_ADATA_TREE_SHA256" \
    "PROBIGA_ADATA_SOURCE_DIR=$PREVIOUS_ADATA_SOURCE" \
    "PROBIGA_RELEASE_TREE_SHA256=$PREVIOUS_RELEASE_TREE_SHA256" \
    "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$PREVIOUS_ADAPTER_REGISTRY_SEAL_SHA256"; do
    stopped_execstart_identity_name="${stopped_execstart_identity%%=*}"
    test "$(printf '%s\n' " $STOPPED_PREVIOUS_EXECSTART " | grep -oF \
      " $stopped_execstart_identity_name=" | wc -l)" -eq 1
    case " $STOPPED_PREVIOUS_EXECSTART " in
      *" $stopped_execstart_identity "*) ;;
      *)
        echo "stopped probiga ExecStart identity is incomplete" >&2
        exit 2
        ;;
    esac
  done
  case " $STOPPED_PREVIOUS_EXECSTART " in
    *" $PREVIOUS_VENV/bin/python -P -m uvicorn server.api.main:app --app-dir $PREVIOUS_CODE_ROOT --host 127.0.0.1 --port 8000 "*) ;;
    *) echo "stopped probiga ExecStart is not the sealed API runtime" >&2; exit 2 ;;
  esac
fi
SCHEDULER_UNIT_PRESENT=0
PREVIOUS_SCHEDULER_ACTIVE=0
PREVIOUS_SCHEDULER_ENABLED=0
PREVIOUS_SCHEDULER_ACTIVE_STATE=not-found
PREVIOUS_SCHEDULER_UNIT_FILE_STATE=not-found
if systemctl list-unit-files probiga-scheduler.service --no-legend \
  | grep -q '^probiga-scheduler.service'; then
  SCHEDULER_UNIT_PRESENT=1
  test "$(systemctl show -p LoadState --value probiga-scheduler)" = loaded
  PREVIOUS_SCHEDULER_ACTIVE_STATE="$(systemctl show \
    -p ActiveState --value probiga-scheduler)"
  PREVIOUS_SCHEDULER_UNIT_FILE_STATE="$(systemctl show \
    -p UnitFileState --value probiga-scheduler)"
  case "$PREVIOUS_SCHEDULER_ACTIVE_STATE" in
    active) PREVIOUS_SCHEDULER_ACTIVE=1 ;;
    inactive) ;;
    *)
      echo "probiga-scheduler has unsupported active state" >&2
      exit 2
      ;;
  esac
  case "$PREVIOUS_SCHEDULER_UNIT_FILE_STATE" in
    enabled) PREVIOUS_SCHEDULER_ENABLED=1 ;;
    disabled) ;;
    masked|masked-runtime|static|linked|linked-runtime|alias|indirect|generated)
      echo "probiga-scheduler unit-file state is intentionally blocked" >&2
      exit 2
      ;;
    *)
      echo "probiga-scheduler has unsupported unit-file state" >&2
      exit 2
      ;;
  esac
fi
EXTERNAL_WRITER_BLOCKED=0
DATABASE_GUARD_MIGRATION_UNVERIFIED=0
DATABASE_WRITER_GUARD_PERSISTED=0
DATABASE_WRITER_RESTORE_PERSISTED=0
AI_WORKER_UNIT_PRESENT=0
PREVIOUS_AI_WORKER_SERVICE_ACTIVE=0
PREVIOUS_AI_WORKER_SERVICE_ENABLED=0
PREVIOUS_AI_WORKER_SERVICE_ACTIVE_STATE=not-found
PREVIOUS_AI_WORKER_SERVICE_UNIT_FILE_STATE=not-found
PREVIOUS_AI_WORKER_TIMER_ACTIVE=0
PREVIOUS_AI_WORKER_TIMER_ENABLED=0
PREVIOUS_AI_WORKER_TIMER_ACTIVE_STATE=not-found
PREVIOUS_AI_WORKER_TIMER_UNIT_FILE_STATE=not-found
AI_WORKER_SERVICE_LOAD="$(systemctl show -p LoadState --value \
  "$AI_WORKER_SERVICE")" || {
  echo "AI worker service inventory failed" >&2
  exit 2
}
AI_WORKER_TIMER_LOAD="$(systemctl show -p LoadState --value \
  "$AI_WORKER_TIMER")" || {
  echo "AI worker timer inventory failed" >&2
  exit 2
}
case "$AI_WORKER_SERVICE_LOAD:$AI_WORKER_TIMER_LOAD" in
  not-found:not-found) ;;
  loaded:loaded)
  AI_WORKER_UNIT_PRESENT=1
  PREVIOUS_AI_WORKER_SERVICE_ACTIVE_STATE="$(systemctl show \
    -p ActiveState --value "$AI_WORKER_SERVICE")"
  PREVIOUS_AI_WORKER_TIMER_ACTIVE_STATE="$(systemctl show \
    -p ActiveState --value "$AI_WORKER_TIMER")"
  PREVIOUS_AI_WORKER_SERVICE_UNIT_FILE_STATE="$(systemctl show \
    -p UnitFileState --value "$AI_WORKER_SERVICE")"
  PREVIOUS_AI_WORKER_TIMER_UNIT_FILE_STATE="$(systemctl show \
    -p UnitFileState --value "$AI_WORKER_TIMER")"
  case "$PREVIOUS_AI_WORKER_SERVICE_ACTIVE_STATE" in
    active) PREVIOUS_AI_WORKER_SERVICE_ACTIVE=1 ;;
    inactive) ;;
    *)
      echo "AI worker service has unsupported active state" >&2
      exit 2
      ;;
  esac
  case "$PREVIOUS_AI_WORKER_TIMER_ACTIVE_STATE" in
    active) PREVIOUS_AI_WORKER_TIMER_ACTIVE=1 ;;
    inactive) ;;
    *)
      echo "AI worker timer has unsupported active state" >&2
      exit 2
      ;;
  esac
  case "$PREVIOUS_AI_WORKER_SERVICE_UNIT_FILE_STATE" in
    enabled) PREVIOUS_AI_WORKER_SERVICE_ENABLED=1 ;;
    disabled|static) ;;
    masked|masked-runtime|linked|linked-runtime|alias|indirect|generated)
      echo "AI worker service unit-file state is intentionally blocked" >&2
      exit 2
      ;;
    *)
      echo "AI worker service has unsupported unit-file state" >&2
      exit 2
      ;;
  esac
  case "$PREVIOUS_AI_WORKER_TIMER_UNIT_FILE_STATE" in
    enabled) PREVIOUS_AI_WORKER_TIMER_ENABLED=1 ;;
    disabled) ;;
    masked|masked-runtime|static|linked|linked-runtime|alias|indirect|generated)
      echo "AI worker timer unit-file state is intentionally blocked" >&2
      exit 2
      ;;
    *)
      echo "AI worker timer has unsupported unit-file state" >&2
      exit 2
      ;;
  esac
  ;;
  *)
    echo "AI worker service/timer inventory is inconsistent or unsupported" >&2
    exit 2
    ;;
esac
if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
  if [ "$PREVIOUS_MAIN_NEEDS_FAILED_RESET" -eq 1 ]; then
    sudo systemctl reset-failed "$MAIN_SERVICE"
  fi
  test "$(systemctl show -p ActiveState --value "$MAIN_SERVICE")" = inactive
  assert_stopped_previous_runtime_process_state
fi
CODE_REPOSITORY_URL=git@github.com:MingMG/probiga.git
ADATA_REPOSITORY_URL=https://github.com/1nchaos/adata.git
ADATA_GIT_CACHE=/var/lib/probiga/release-sources/adata.git
cleanup_staging_worktree() {
  if [ -n "$STAGING_WORKTREE" ]; then
    case "$STAGING_WORKTREE" in
      "$CODE_RELEASE_ROOT"/.build-"$EXPECTED_SHA"-*) ;;
      *) echo "refusing unsafe staging cleanup: $STAGING_WORKTREE" >&2; return 2 ;;
    esac
    test "$(dirname -- "$STAGING_WORKTREE")" = "$CODE_RELEASE_ROOT" || \
      return 2
    chmod -R u+rwX "$STAGING_WORKTREE" 2>/dev/null || true
    git --git-dir="$CODE_GIT_CACHE" worktree remove --force \
      "$STAGING_WORKTREE" 2>/dev/null || true
    rm -rf -- "$STAGING_WORKTREE" || return 2
    STAGING_WORKTREE=""
  fi
}
cleanup_prepare_artifacts() {
  local build_target=""
  local venv_in_use=0
  cleanup_staging_worktree || true
  [ -z "$RESOLVED_LOCK" ] || rm -f -- "$RESOLVED_LOCK"
  [ -z "$TRUSTED_WHEEL_MANIFEST" ] || rm -f -- "$TRUSTED_WHEEL_MANIFEST"
  if [ -n "$TRUSTED_WHEELHOUSE" ]; then
    case "$TRUSTED_WHEELHOUSE" in
      "$RELEASE_ARTIFACT_ROOT"/.wheelhouse-cache-*) \
        chmod -R u+rwX "$TRUSTED_WHEELHOUSE" 2>/dev/null || true
        rm -rf -- "$TRUSTED_WHEELHOUSE"
        ;;
      "$RELEASE_ARTIFACT_ROOT"/wheelhouse-cache-*)
        # A content-addressed, root-owned cache is a durable release input.
        # It is revalidated before every use and must survive this release.
        ;;
    esac
  fi
  [ -z "$HEALTH_RESPONSE" ] || rm -f -- "$HEALTH_RESPONSE"
  if [ -n "$ADATA_SOURCE_BUILD" ]; then
    case "$ADATA_SOURCE_BUILD" in
      "$ADATA_RUNTIME_ROOT"/.build-*) rm -rf -- "$ADATA_SOURCE_BUILD" ;;
    esac
  fi
  for temp_dir in "$ADATA_BUILD_SOURCE" "$ADATA_WHEEL_DIR"; do
    case "$temp_dir" in
      /var/lib/probiga/release-artifacts/.adata-source.*|\
      /var/lib/probiga/release-artifacts/.adata-wheel.*) \
        chmod -R u+rwX "$temp_dir" 2>/dev/null || true
        rm -rf -- "$temp_dir"
        ;;
    esac
  done
  if [ -n "$ADATA_CACHE_BUILD" ]; then
    case "$ADATA_CACHE_BUILD" in
      /var/lib/probiga/release-sources/adata-git.*) \
        rm -rf -- "$ADATA_CACHE_BUILD" ;;
    esac
  fi
  if [ "$DEPLOY_SUCCEEDED" -ne 1 ] && [ -n "$EXPECTED_BUILD" ]; then
    if [ -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" ] || \
      [ -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" ]; then
      # The forward runtime is a durable rollback dependency as soon as the
      # activation journal exists, even before a process references its venv.
      # A later successful rollback/finalization removes the journal before
      # normal retention pruning is allowed to reclaim the runtime.
      venv_in_use=1
      echo "Retained activation-transaction venv after failure" >&2
    elif path_is_runtime_referenced "$RELEASE_VENV_ROOT/$EXPECTED_SHA" || \
      path_is_runtime_referenced "$EXPECTED_BUILD"; then
      venv_in_use=1
      echo "Retained runtime-referenced prepared venv after failure" >&2
    fi
    if [ "$NEW_VENV_LINK" -eq 1 ] && \
      [ "$venv_in_use" -eq 0 ] && [ -L "$RELEASE_VENV_ROOT/$EXPECTED_SHA" ]; then
      build_target="$(readlink -f "$RELEASE_VENV_ROOT/$EXPECTED_SHA")"
      if [ "$build_target" = "$EXPECTED_BUILD" ]; then
        rm -f -- "$RELEASE_VENV_ROOT/$EXPECTED_SHA"
      fi
    fi
    case "$EXPECTED_BUILD:$venv_in_use" in
      "$RELEASE_VENV_ROOT"/build-*:0)
        # Only directories need u+rwx to unlink children; regular files may be
        # hardlinked to an immutable donor venv and must never gain write bits.
        find "$EXPECTED_BUILD" -type d -exec chmod u+rwx {} + 2>/dev/null || true
        rm -rf -- "$EXPECTED_BUILD"
        ;;
    esac
  fi
  rm -f -- "$PREVIOUS_DROPIN" "$PREVIOUS_SCHEDULER_DROPIN" \
    "$PREVIOUS_AI_WORKER_DROPIN"
  [ -z "$PREVIOUS_LEGACY_MAIN_DROPIN_DIR" ] || \
    rm -rf -- "$PREVIOUS_LEGACY_MAIN_DROPIN_DIR"
  [ -z "$PREVIOUS_LEGACY_SCHEDULER_DROPIN_DIR" ] || \
    rm -rf -- "$PREVIOUS_LEGACY_SCHEDULER_DROPIN_DIR"
  [ -z "$PREVIOUS_LOCK_SNAPSHOT" ] || rm -f -- "$PREVIOUS_LOCK_SNAPSHOT"
  [ -z "$GOVERNANCE_TASK_OLD_SOURCE" ] || \
    rm -f -- "$GOVERNANCE_TASK_OLD_SOURCE"
  [ -z "$GOVERNANCE_TASK_NEW_SOURCE" ] || \
    rm -f -- "$GOVERNANCE_TASK_NEW_SOURCE"
  [ -z "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE" ] || \
    rm -f -- "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE"
  [ -z "$QMT_ANNOUNCEMENT_TASK_NEW_SOURCE" ] || \
    rm -f -- "$QMT_ANNOUNCEMENT_TASK_NEW_SOURCE"
  [ -z "$PREPARED_MAIN_DROPIN" ] || rm -f -- "$PREPARED_MAIN_DROPIN"
  [ -z "$PREPARED_SCHEDULER_DROPIN" ] || \
    rm -f -- "$PREPARED_SCHEDULER_DROPIN"
  [ -z "$PREPARED_SCHEDULER_RESOURCES" ] || \
    rm -f -- "$PREPARED_SCHEDULER_RESOURCES"
  [ -z "$PREPARED_AI_WORKER_DROPIN" ] || \
    rm -f -- "$PREPARED_AI_WORKER_DROPIN"
}
verify_venv_dependency_lock() {
  local venv_path="$1"
  local observed_lock
  [[ "${EXPECTED_WHEEL_MANIFEST_SHA256:-}" =~ ^[0-9a-f]{64}$ ]] || return 1
  observed_lock="$(mktemp)"
  if ! "$venv_path/bin/python" -m pip freeze --all --exclude-editable \
    | awk 'tolower($0) !~ /^adata([[:space:]]|==|@)/' \
    | LC_ALL=C sort > "$observed_lock"; then
    rm -f "$observed_lock"
    return 2
  fi
  if ! test -f "$venv_path/.requirements.freeze" || \
    ! test -f "$venv_path/.requirements.freeze.sha256" || \
    ! test -f "$venv_path/.requirements.input" || \
    ! test -f "$venv_path/.requirements.input.sha256" || \
    ! test -f "$venv_path/.wheel-manifest.sha256" || \
    ! test -f "$venv_path/.release-tree.sha256" || \
    ! test -f "$venv_path/.adapter-registry-seal.sha256" || \
    ! cmp --silent "$observed_lock" "$venv_path/.requirements.freeze" || \
    ! test "$(sha256sum "$venv_path/.requirements.input" | cut -d' ' -f1)" = \
      "$EXPECTED_INPUT_LOCK_SHA256" || \
    ! test "$(sha256sum "$venv_path/.requirements.freeze" | cut -d' ' -f1)" = \
      "$(cat "$venv_path/.requirements.freeze.sha256")" || \
    ! test "$(cat "$venv_path/.requirements.input.sha256")" = \
      "$EXPECTED_INPUT_LOCK_SHA256" || \
    ! test "$(cat "$venv_path/.wheel-manifest.sha256")" = \
      "$EXPECTED_WHEEL_MANIFEST_SHA256" || \
    ! test "$(cat "$venv_path/.release-tree.sha256")" = \
      "$EXPECTED_RELEASE_TREE_SHA256" || \
    ! test "$(cat "$venv_path/.adapter-registry-seal.sha256")" = \
      "$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256"; then
    rm -f "$observed_lock"
    return 1
  fi
  if [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ] && \
    { ! test -f "$venv_path/.wheel-manifest" || \
      ! test -f "$venv_path/.artifact-mode" || \
      ! grep -Fx ci-resolved-freeze-v1 "$venv_path/.artifact-mode" >/dev/null || \
      ! test "$(sha256sum "$venv_path/.wheel-manifest" | cut -d' ' -f1)" = \
        "$EXPECTED_WHEEL_MANIFEST_SHA256" || \
      ! cmp --silent "$venv_path/.requirements.input" \
        "$venv_path/.requirements.freeze" || \
      ! test "$(cat "$venv_path/.requirements.freeze.sha256")" = \
        "$EXPECTED_INPUT_LOCK_SHA256"; }; then
    rm -f "$observed_lock"
    return 1
  fi
  if ! "$venv_path/bin/python" -I -m pip check >/dev/null; then
    rm -f "$observed_lock"
    return 1
  fi
  rm -f "$observed_lock" || return 1
  return 0
}

clean_root_pip() {
  local python_bin="$1"
  shift
  /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin \
    HOME=/var/empty \
    LANG=C.UTF-8 LC_ALL=C.UTF-8 \
    PIP_CONFIG_FILE=/dev/null \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_INPUT=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONNOUSERSITE=1 \
    "$python_bin" -I -m pip "$@"
}

validate_hashed_requirements_lock() {
  local lock_file="$1"
  local requirements_input="$CODE_VALIDATION_ROOT/deploy/production_requirements.in"
  local platform_input="$CODE_VALIDATION_ROOT/requirements-platform.txt"
  test -f "$requirements_input" || return 1
  test ! -L "$requirements_input" || return 1
  test -f "$platform_input" || return 1
  test ! -L "$platform_input" || return 1
  "$BOOTSTRAP_PYTHON" -I - "$lock_file" "$requirements_input" \
    "$platform_input" <<'PY'
import hashlib
from pathlib import Path
import re
import sys

path = Path(sys.argv[1])
requirements_input_path = Path(sys.argv[2])
platform_input_path = Path(sys.argv[3])
text = path.read_text(encoding="utf-8")
requirements_input = requirements_input_path.read_bytes()
platform_input = platform_input_path.read_bytes()
if "\r" in text or not text.endswith("\n"):
    raise SystemExit(2)
requirements_input_text = requirements_input.decode("utf-8")
platform_input.decode("utf-8")
if b"\r" in requirements_input or not requirements_input.endswith(b"\n"):
    raise SystemExit(2)
if b"\r" in platform_input or not platform_input.endswith(b"\n"):
    raise SystemExit(2)
lines = text.splitlines()
expected_header = [
    "# PROBIGA_PRODUCTION_REQUIREMENTS_LOCK_VERSION=2",
    "# SOURCE=deploy/production_requirements.in",
    "# REQUIREMENTS_INPUT_SHA256="
    + hashlib.sha256(requirements_input).hexdigest(),
    "# PLATFORM_SOURCE=requirements-platform.txt",
    "# PLATFORM_REQUIREMENTS_SHA256="
    + hashlib.sha256(platform_input).hexdigest(),
    "# TARGET=cp314-manylinux_2_28_x86_64",
    "# STATUS=READY",
    "--only-binary=:all:",
]
if lines[:8] != expected_header:
    raise SystemExit(2)
if [
    line
    for line in requirements_input_text.splitlines()
    if line.startswith("-r ")
] != ["-r ../requirements-platform.txt"]:
    raise SystemExit(2)
logical = []
pending = ""
for raw in text.splitlines():
    line = raw.strip()
    if not line or line.startswith("#"):
        continue
    pending += (" " if pending else "") + line.rstrip("\\").strip()
    if line.endswith("\\"):
        continue
    logical.append(pending)
    pending = ""
if pending or not logical:
    raise SystemExit(2)
for requirement in logical:
    if requirement.startswith(("--only-binary", "--no-index")):
        continue
    if "==" not in requirement:
        raise SystemExit(2)
    if not re.search(r"--hash=sha256:[0-9a-f]{64}(?:\s|$)", requirement):
        raise SystemExit(2)
PY
}

validate_ci_resolved_freeze() {
  local freeze_file="$1"
  "$BOOTSTRAP_PYTHON" -I - "$freeze_file" <<'PY'
from pathlib import Path
import re
import sys

path = Path(sys.argv[1])
text = path.read_text(encoding="utf-8")
if "\r" in text or not text.endswith("\n"):
    raise SystemExit(2)
lines = text.splitlines()
if not lines or lines != sorted(lines):
    raise SystemExit(2)
pattern = re.compile(
    r"[A-Za-z0-9][A-Za-z0-9._-]*=="
    r"[A-Za-z0-9][A-Za-z0-9._+!-]*"
)
normalized = []
for line in lines:
    if line != line.strip() or pattern.fullmatch(line) is None:
        raise SystemExit(2)
    name = line.split("==", 1)[0]
    normalized.append(re.sub(r"[-_.]+", "-", name).lower())
if len(normalized) != len(set(normalized)):
    raise SystemExit(2)
if "setuptools" not in normalized:
    raise SystemExit(2)
PY
}

verify_sealed_wheelhouse() {
  local actual_files
  local expected_files
  local manifest_entries
  local manifest_file="$2"
  local unsafe_name
  local unsafe_path
  local wheel_file
  local wheel_sha
  local wheelhouse="$1"
  test -d "$wheelhouse" || return 1
  test ! -L "$wheelhouse" || return 1
  test "$(readlink -f "$wheelhouse")" = "$wheelhouse" || return 1
  test -f "$manifest_file" || return 1
  test ! -L "$manifest_file" || return 1
  test -f "$wheelhouse/.probiga-wheel-manifest" || return 1
  test ! -L "$wheelhouse/.probiga-wheel-manifest" || return 1
  cmp --silent "$manifest_file" \
    "$wheelhouse/.probiga-wheel-manifest" || return 1
  test "$(stat -c '%U:%G' "$wheelhouse")" = root:root || return 1
  test "$(stat -c '%a' "$wheelhouse")" = 555 || return 1
  unsafe_path="$(find -P "$wheelhouse" -xdev -mindepth 1 -maxdepth 1 \
    \( ! -type f -o ! -user root -o ! -group root -o -perm /222 \
       -o ! -links 1 \) -print -quit)" || return 1
  test -z "$unsafe_path" || return 1
  unsafe_name="$(find -P "$wheelhouse" -xdev -mindepth 1 -maxdepth 1 \
    -type f ! -name '.probiga-wheel-manifest' -printf '%f\n' | \
    grep -Ev '^[A-Za-z0-9_.+-]+\.whl$' || true)"
  test -z "$unsafe_name" || return 1
  manifest_entries="$(mktemp)" || return 1
  expected_files="$(mktemp)" || {
    rm -f -- "$manifest_entries"
    return 1
  }
  actual_files="$(mktemp)" || {
    rm -f -- "$manifest_entries" "$expected_files"
    return 1
  }
  if ! grep -E '^[0-9a-f]{64}  [A-Za-z0-9_.+-]+\.whl$' \
      "$manifest_file" > "$manifest_entries" || \
    ! awk '{print $2}' "$manifest_entries" | LC_ALL=C sort > \
      "$expected_files" || \
    ! find -P "$wheelhouse" -mindepth 1 -maxdepth 1 -type f \
      -name '*.whl' -printf '%f\n' | LC_ALL=C sort > "$actual_files" || \
    ! cmp --silent "$expected_files" "$actual_files"; then
    rm -f -- "$manifest_entries" "$expected_files" "$actual_files"
    return 1
  fi
  while read -r wheel_sha wheel_file; do
    test "$(sha256sum "$wheelhouse/$wheel_file" | cut -d' ' -f1)" = \
      "$wheel_sha" || {
        rm -f -- "$manifest_entries" "$expected_files" "$actual_files"
        return 1
      }
  done < "$manifest_entries"
  rm -f -- "$manifest_entries" "$expected_files" "$actual_files" || \
    return 1
  sudo -u "$SERVICE_USER" test ! -w "$wheelhouse" || return 1
  sudo -u "$BUILD_USER" test ! -w "$wheelhouse" || return 1
  return 0
}

seal_wheelhouse_cache() {
  local manifest_file="$2"
  local unsafe_name
  local unsafe_path
  local wheelhouse="$1"
  test -d "$wheelhouse" || return 1
  test ! -L "$wheelhouse" || return 1
  unsafe_path="$(find -P "$wheelhouse" -xdev -mindepth 1 -maxdepth 1 \
    \( ! -type f -o ! -links 1 \) -print -quit)" || return 1
  test -z "$unsafe_path" || return 1
  unsafe_name="$(find -P "$wheelhouse" -xdev -mindepth 1 -maxdepth 1 \
    -type f -printf '%f\n' | \
    grep -Ev '^[A-Za-z0-9_.+-]+\.whl$' || true)"
  test -z "$unsafe_name" || return 1
  install -o root -g root -m 0444 "$manifest_file" \
    "$wheelhouse/.probiga-wheel-manifest" || return 1
  chown -R root:root "$wheelhouse" || return 1
  find -P "$wheelhouse" -xdev -mindepth 1 -maxdepth 1 -type f \
    -exec chmod 0444 {} + || return 1
  chmod 0555 "$wheelhouse" || return 1
  verify_sealed_wheelhouse "$wheelhouse" "$manifest_file"
}

prepare_trusted_wheelhouse() {
  local actual_files
  local cache_name
  local cache_path
  local expected_files
  local manifest_entries
  local wheelhouse_build
  local wheel_file
  local wheel_sha
  local download_lock="$RESOLVED_LOCK"
  local previous_cache
  local previous_manifest
  local artifact_root="$RELEASE_ARTIFACT_ROOT"
  [[ "$EXPECTED_INPUT_LOCK_SHA256" =~ ^[0-9a-f]{64}$ ]] || return 1
  [[ "$EXPECTED_WHEEL_MANIFEST_SHA256" =~ ^[0-9a-f]{64}$ ]] || return 1
  test ! -L "$artifact_root" || return 1
  install -d -o root -g root -m 0755 "$artifact_root" || return 1
  test "$(readlink -f "$artifact_root")" = "$artifact_root" || return 1
  cache_name="wheelhouse-cache-static-$EXPECTED_INPUT_LOCK_SHA256"
  cache_name="$cache_name-$EXPECTED_WHEEL_MANIFEST_SHA256"
  test "${#cache_name}" -le 247 || return 1
  cache_path="$artifact_root/$cache_name"
  test "$(dirname "$cache_path")" = "$artifact_root" || return 1
  if [ -e "$cache_path" ] || [ -L "$cache_path" ]; then
    TRUSTED_WHEELHOUSE="$cache_path"
    verify_sealed_wheelhouse "$TRUSTED_WHEELHOUSE" \
      "$TRUSTED_WHEEL_MANIFEST" || return 1
    echo "Reused verified dependency wheel cache: input_lock=$EXPECTED_INPUT_LOCK_SHA256" >&2
    return 0
  fi
  wheelhouse_build="$(mktemp -d \
    "$artifact_root/.$cache_name.XXXXXX")" || \
    return 1
  TRUSTED_WHEELHOUSE="$wheelhouse_build"
  chown "$BUILD_USER:$BUILD_USER" "$TRUSTED_WHEELHOUSE" || return 1
  chmod 0700 "$TRUSTED_WHEELHOUSE" || return 1
  previous_manifest="${PREVIOUS_CODE_ROOT:-}/deploy/production_wheel_manifest.lock"
  if [[ "${PREVIOUS_INPUT_LOCK_SHA256:-}" =~ ^[0-9a-f]{64}$ ]] && test -f "$previous_manifest"; then
    previous_cache="$artifact_root/wheelhouse-cache-static-$PREVIOUS_INPUT_LOCK_SHA256-$(sha256sum "$previous_manifest" | cut -d' ' -f1)"
    if test -d "$previous_cache"; then
      verify_sealed_wheelhouse "$previous_cache" "$previous_manifest" || return 1
      download_lock="$("$BOOTSTRAP_PYTHON" -I - "$previous_cache" "$TRUSTED_WHEELHOUSE" "$TRUSTED_WHEEL_MANIFEST" "$RESOLVED_LOCK" <<'PY_REUSE_WHEELS'
import hashlib
from pathlib import Path
import re
import shutil
import sys
import tempfile

source, target, manifest, lock = map(Path, sys.argv[1:])
normalize = lambda value: re.sub(r"[-_.]+", "-", value).lower()
reused = set()
for line in manifest.read_text().splitlines():
    if not re.fullmatch(r"[0-9a-f]{64}  [A-Za-z0-9_.+-]+\.whl", line):
        continue
    digest, filename = line.split()
    candidate = source / filename
    if candidate.is_file() and hashlib.sha256(candidate.read_bytes()).hexdigest() == digest:
        shutil.copyfile(candidate, target / filename)
        name, version = filename.split("-")[:2]
        reused.add((normalize(name), version))
missing = []
for line in lock.read_text().splitlines():
    pinned = re.match(r"([A-Za-z0-9_.-]+)==([^\s]+)", line)
    if not pinned or (normalize(pinned[1]), pinned[2]) not in reused:
        missing.append(line)
with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", delete=False) as stream:
    stream.write("\n".join(missing)+"\n")
    output = Path(stream.name)
output.chmod(0o444)
print(f"Reused {len(reused)} verified dependency wheels; downloading only missing artifacts", file=sys.stderr)
print(output)
PY_REUSE_WHEELS
)" || return 1
    fi
  fi
  if ! sudo -u "$BUILD_USER" /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin \
    HOME=/var/empty \
    LANG=C.UTF-8 LC_ALL=C.UTF-8 \
    PIP_CONFIG_FILE=/dev/null \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_INPUT=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONNOUSERSITE=1 \
    /usr/bin/timeout --signal=TERM --kill-after=10s \
      "$DEPENDENCY_DOWNLOAD_TIMEOUT" \
      "$BOOTSTRAP_PYTHON" -I -m pip download \
      --require-hashes --only-binary=:all: --no-deps \
      --dest "$TRUSTED_WHEELHOUSE" -r "$download_lock"; then
    if test "$download_lock" != "$RESOLVED_LOCK"; then rm -f -- "$download_lock"; fi
    return 1
  fi
  if test "$download_lock" != "$RESOLVED_LOCK"; then rm -f -- "$download_lock"; fi
  manifest_entries="$(mktemp)" || return 1
  expected_files="$(mktemp)" || { rm -f -- "$manifest_entries"; return 1; }
  actual_files="$(mktemp)" || {
    rm -f -- "$manifest_entries" "$expected_files"
    return 1
  }
  if ! grep -E '^[0-9a-f]{64}  [A-Za-z0-9_.+-]+\.whl$' \
      "$TRUSTED_WHEEL_MANIFEST" > "$manifest_entries" || \
    ! awk '{print $2}' "$manifest_entries" | LC_ALL=C sort > "$expected_files" || \
    ! find "$TRUSTED_WHEELHOUSE" -mindepth 1 -maxdepth 1 -type f \
      -name '*.whl' -printf '%f\n' | LC_ALL=C sort > "$actual_files" || \
    ! cmp --silent "$expected_files" "$actual_files"; then
    rm -f -- "$manifest_entries" "$expected_files" "$actual_files"
    return 1
  fi
  while read -r wheel_sha wheel_file; do
    test "$(sha256sum "$TRUSTED_WHEELHOUSE/$wheel_file" | cut -d' ' -f1)" = \
      "$wheel_sha" || {
        rm -f -- "$manifest_entries" "$expected_files" "$actual_files"
        return 1
      }
  done < "$manifest_entries"
  rm -f -- "$manifest_entries" "$expected_files" "$actual_files" || return 1
  seal_wheelhouse_cache "$TRUSTED_WHEELHOUSE" \
    "$TRUSTED_WHEEL_MANIFEST" || return 1
  mv -T -- "$TRUSTED_WHEELHOUSE" "$cache_path" || return 1
  TRUSTED_WHEELHOUSE="$cache_path"
  verify_sealed_wheelhouse "$TRUSTED_WHEELHOUSE" \
    "$TRUSTED_WHEEL_MANIFEST" || return 1
  return 0
}

prepare_ci_resolved_wheelhouse() {
  local actual_files
  local artifact_root="$RELEASE_ARTIFACT_ROOT"
  local cache_name
  local cache_path
  local wheelhouse_build
  local wheel_file
  local wheel_sha
  [[ "$EXPECTED_INPUT_LOCK_SHA256" =~ ^[0-9a-f]{64}$ ]] || return 1
  test ! -L "$artifact_root" || return 1
  install -d -o root -g root -m 0755 "$artifact_root" || return 1
  test "$(readlink -f "$artifact_root")" = "$artifact_root" || return 1
  cache_name="wheelhouse-cache-ci-$EXPECTED_INPUT_LOCK_SHA256"
  test "${#cache_name}" -le 247 || return 1
  cache_path="$artifact_root/$cache_name"
  test "$(dirname "$cache_path")" = "$artifact_root" || return 1
  if [ -e "$cache_path" ] || [ -L "$cache_path" ]; then
    TRUSTED_WHEELHOUSE="$cache_path"
    test -d "$TRUSTED_WHEELHOUSE" || return 1
    test ! -L "$TRUSTED_WHEELHOUSE" || return 1
    test "$(readlink -f "$TRUSTED_WHEELHOUSE")" = \
      "$TRUSTED_WHEELHOUSE" || return 1
    test -f "$TRUSTED_WHEELHOUSE/.probiga-wheel-manifest" || return 1
    test ! -L "$TRUSTED_WHEELHOUSE/.probiga-wheel-manifest" || return 1
    test "$(stat -c '%U:%G' \
      "$TRUSTED_WHEELHOUSE/.probiga-wheel-manifest")" = root:root || return 1
    test $((8#$(stat -c '%a' \
      "$TRUSTED_WHEELHOUSE/.probiga-wheel-manifest") & 8#222)) -eq 0 || \
      return 1
    TRUSTED_WHEEL_MANIFEST="$(mktemp)" || return 1
    install -o root -g root -m 0600 \
      "$TRUSTED_WHEELHOUSE/.probiga-wheel-manifest" \
      "$TRUSTED_WHEEL_MANIFEST" || return 1
    grep -Fx PROBIGA_RUNTIME_WHEEL_MANIFEST_VERSION=1 \
      "$TRUSTED_WHEEL_MANIFEST" >/dev/null || return 1
    grep -Fx TARGET=cp314-manylinux_2_28_x86_64 \
      "$TRUSTED_WHEEL_MANIFEST" >/dev/null || return 1
    grep -Fx SOURCE=ci-resolved-freeze-v1 \
      "$TRUSTED_WHEEL_MANIFEST" >/dev/null || return 1
    if grep -Ev '^(PROBIGA_RUNTIME_WHEEL_MANIFEST_VERSION=1|TARGET=cp314-manylinux_2_28_x86_64|SOURCE=ci-resolved-freeze-v1|[0-9a-f]{64}  [A-Za-z0-9_.+-]+\.whl)$' \
        "$TRUSTED_WHEEL_MANIFEST" >/dev/null; then
      return 1
    fi
    EXPECTED_WHEEL_MANIFEST_SHA256="$(sha256sum \
      "$TRUSTED_WHEEL_MANIFEST" | cut -d' ' -f1)"
    [[ "$EXPECTED_WHEEL_MANIFEST_SHA256" =~ ^[0-9a-f]{64}$ ]] || return 1
    verify_sealed_wheelhouse "$TRUSTED_WHEELHOUSE" \
      "$TRUSTED_WHEEL_MANIFEST" || return 1
    echo "Reused verified dependency wheel cache: input_lock=$EXPECTED_INPUT_LOCK_SHA256" >&2
    return 0
  fi
  wheelhouse_build="$(mktemp -d \
    "$artifact_root/.$cache_name.XXXXXX")" || return 1
  TRUSTED_WHEELHOUSE="$wheelhouse_build"
  chown "$BUILD_USER:$BUILD_USER" "$TRUSTED_WHEELHOUSE" || return 1
  chmod 0700 "$TRUSTED_WHEELHOUSE" || return 1
  sudo -u "$BUILD_USER" /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin \
    HOME=/var/empty \
    LANG=C.UTF-8 LC_ALL=C.UTF-8 \
    PIP_CONFIG_FILE=/dev/null \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_INPUT=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONNOUSERSITE=1 \
    /usr/bin/timeout --signal=TERM --kill-after=10s \
      "$DEPENDENCY_DOWNLOAD_TIMEOUT" \
      "$BOOTSTRAP_PYTHON" -I -m pip download \
      --only-binary=:all: --no-deps \
      --dest "$TRUSTED_WHEELHOUSE" -r "$RESOLVED_LOCK" || return 1
  actual_files="$(mktemp)" || return 1
  if ! find "$TRUSTED_WHEELHOUSE" -mindepth 1 -maxdepth 1 -type f \
      -printf '%f\n' | LC_ALL=C sort > "$actual_files" || \
    ! test -s "$actual_files" || \
    grep -Ev '^[A-Za-z0-9_.+-]+\.whl$' "$actual_files" | grep -q .; then
    rm -f -- "$actual_files"
    return 1
  fi
  TRUSTED_WHEEL_MANIFEST="$(mktemp)" || {
    rm -f -- "$actual_files"
    return 1
  }
  printf '%s\n' \
    PROBIGA_RUNTIME_WHEEL_MANIFEST_VERSION=1 \
    TARGET=cp314-manylinux_2_28_x86_64 \
    SOURCE=ci-resolved-freeze-v1 > "$TRUSTED_WHEEL_MANIFEST" || {
      rm -f -- "$actual_files"
      return 1
    }
  while IFS= read -r wheel_file; do
    wheel_sha="$(sha256sum "$TRUSTED_WHEELHOUSE/$wheel_file" | \
      cut -d' ' -f1)" || {
        rm -f -- "$actual_files"
        return 1
      }
    [[ "$wheel_sha" =~ ^[0-9a-f]{64}$ ]] || {
      rm -f -- "$actual_files"
      return 1
    }
    printf '%s  %s\n' "$wheel_sha" "$wheel_file" \
      >> "$TRUSTED_WHEEL_MANIFEST" || {
        rm -f -- "$actual_files"
        return 1
      }
  done < "$actual_files"
  rm -f -- "$actual_files" || return 1
  EXPECTED_WHEEL_MANIFEST_SHA256="$(sha256sum \
    "$TRUSTED_WHEEL_MANIFEST" | cut -d' ' -f1)"
  [[ "$EXPECTED_WHEEL_MANIFEST_SHA256" =~ ^[0-9a-f]{64}$ ]] || return 1
  seal_wheelhouse_cache "$TRUSTED_WHEELHOUSE" \
    "$TRUSTED_WHEEL_MANIFEST" || return 1
  mv -T -- "$TRUSTED_WHEELHOUSE" "$cache_path" || return 1
  TRUSTED_WHEELHOUSE="$cache_path"
  verify_sealed_wheelhouse "$TRUSTED_WHEELHOUSE" \
    "$TRUSTED_WHEEL_MANIFEST" || return 1
  return 0
}

prepare_code_staging() {
  local cache_parent
  cache_parent="$(dirname "$CODE_GIT_CACHE")"
  test ! -L "$cache_parent"
  test ! -L "$CODE_RELEASE_ROOT"
  install -d -o root -g root -m 0755 "$cache_parent" "$CODE_RELEASE_ROOT"
  test "$(readlink -f "$cache_parent")" = "$cache_parent"
  test "$(readlink -f "$CODE_RELEASE_ROOT")" = "$CODE_RELEASE_ROOT"
  sudo -u "$SERVICE_USER" test ! -w "$CODE_RELEASE_ROOT"
  assert_root_owned_bare_cache "$CODE_GIT_CACHE" "$CODE_REPOSITORY_URL"
  git --git-dir="$CODE_GIT_CACHE" cat-file -e "${EXPECTED_SHA}^{commit}"
  test "$(git --git-dir="$CODE_GIT_CACHE" rev-parse "$EXPECTED_SHA^{commit}")" = \
    "$EXPECTED_SHA"
  chown -R root:root "$CODE_GIT_CACHE"
  chmod -R u+rwX,go+rX,go-w "$CODE_GIT_CACHE"
  assert_root_owned_bare_cache "$CODE_GIT_CACHE" "$CODE_REPOSITORY_URL"
  test ! -L "$PREPARED_CODE_ROOT"
  if [ -d "$PREPARED_CODE_ROOT" ]; then
    test -f "$PREPARED_CODE_ROOT/.git"
    CODE_VALIDATION_ROOT="$PREPARED_CODE_ROOT"
  else
    STAGING_WORKTREE="$CODE_RELEASE_ROOT/.build-$EXPECTED_SHA-$RANDOM"
    git --git-dir="$CODE_GIT_CACHE" worktree add --detach \
      "$STAGING_WORKTREE" "$EXPECTED_SHA"
    CODE_VALIDATION_ROOT="$STAGING_WORKTREE"
  fi
  test "$(git -C "$CODE_VALIDATION_ROOT" rev-parse HEAD)" = "$EXPECTED_SHA"
  assert_service_cannot_write_release_paths "$CODE_VALIDATION_ROOT"
}
fetch_adata_git() {
  local output status reason
  local previous_step="${CUTOVER_STEP:-preparation}"
  CUTOVER_STEP=git_adata_fetch
  echo "deploy_preflight environment=linux-engine stage=git_adata_fetch state=started transport=https effective_proxy=none timeout=120s" >&2
  # This engine is materialized independently by the broker. Keep the same
  # sealed Git environment here; never inherit caller or machine-wide proxies.
  if output="$(/usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin HOME=/var/empty \
    LANG=C.UTF-8 LC_ALL=C.UTF-8 GIT_CONFIG_NOSYSTEM=1 \
    GIT_CONFIG_GLOBAL=/dev/null GIT_ATTR_NOSYSTEM=1 \
    GIT_OPTIONAL_LOCKS=0 GIT_TERMINAL_PROMPT=0 \
    /usr/bin/timeout --signal=TERM --kill-after=5s 120s \
    /usr/bin/git --no-replace-objects \
      -c core.hooksPath=/dev/null -c core.fsmonitor=false \
      -c diff.external= -c protocol.file.allow=never \
      -c http.proxy= -c remote.origin.proxy= -c http.sslVerify=true \
      -c http.lowSpeedLimit=1024 -c http.lowSpeedTime=30 \
      --git-dir="$ADATA_GIT_CACHE" fetch --no-tags origin \
      "$EXPECTED_ADATA_SHA" 2>&1)"; then
    CUTOVER_STEP="$previous_step"
    echo "deploy_preflight environment=linux-engine stage=git_adata_fetch state=completed" >&2
    return 0
  else
    status=$?
  fi
  case "$status:${output,,}" in
    124:*|137:*|*:*timed\ out*|*:*timeout*) reason=network_timeout ;;
    *:*could\ not\ resolve*|*:*name\ or\ service\ not\ known*) reason=dns_resolution_failed ;;
    *:*proxy*|*:*connect\ tunnel*) reason=proxy_connection_failed ;;
    *:*certificate*|*:*ssl\ connect*|*:*tls*) reason=tls_verification_failed ;;
    *:*permission\ denied*|*:*authentication\ failed*|*:*could\ not\ read\ username*) reason=authentication_failed ;;
    *:*connection\ refused*) reason=connection_refused ;;
    *:*network\ is\ unreachable*|*:*no\ route\ to\ host*) reason=network_unreachable ;;
    *:*repository\ not\ found*) reason=repository_access_failed ;;
    *) reason=git_transport_failed ;;
  esac
  # Raw Git errors can include userinfo/token-bearing URLs. Emit only bounded
  # reason codes; the failed preparation retains all current service state.
  printf 'deploy_preflight environment=linux-engine stage=git_adata_fetch state=failed reason=%s exit=%s timeout=120s effective_proxy=none\n' "$reason" "$status" >&2
  return 2
}

prepare_adata_release() {
  local seal_json
  local sealed_tree_sha
  test ! -L "$(dirname "$ADATA_GIT_CACHE")"
  test ! -L "$ADATA_RUNTIME_ROOT"
  ADATA_SOURCE="$ADATA_RUNTIME_ROOT/$EXPECTED_ADATA_SHA-$EXPECTED_ADATA_TREE_SHA256"
  if [ -d "$ADATA_SOURCE" ] && [ ! -L "$ADATA_SOURCE" ] && \
    [ "$(readlink -f "$ADATA_SOURCE")" = "$ADATA_SOURCE" ] && \
    [ "$(stat -c '%U:%G' "$ADATA_SOURCE")" = root:root ] && \
    sudo -u "$SERVICE_USER" test ! -w "$ADATA_RUNTIME_ROOT" && \
    sudo -u "$SERVICE_USER" test ! -w "$(dirname "$ADATA_RUNTIME_ROOT")" && \
    sudo -u "$SERVICE_USER" test ! -w "$ADATA_SOURCE" && \
    sudo -u "$SERVICE_USER" test -x "$ADATA_SOURCE" && \
    sudo -u "$SERVICE_USER" test -r "$ADATA_SOURCE/.probiga-adata.gitsha" && \
    sudo -u "$SERVICE_USER" test -r "$ADATA_SOURCE/.probiga-adata.tree.sha256" && \
    "$BOOTSTRAP_PYTHON" -I "$CODE_VALIDATION_ROOT/server/common/adata_release.py" verify \
      --source "$ADATA_SOURCE" --git-sha "$EXPECTED_ADATA_SHA" \
      --tree-sha256 "$EXPECTED_ADATA_TREE_SHA256" >/dev/null 2>&1; then
    echo "Reusing verified adata source: $ADATA_SOURCE" >&2
    return 0
  fi
  install -d -o root -g root -m 0755 "$(dirname "$ADATA_GIT_CACHE")"
  test ! -L "$ADATA_GIT_CACHE"
  if [ ! -d "$ADATA_GIT_CACHE" ]; then
    ADATA_CACHE_BUILD="$(mktemp -d \
      "$(dirname "$ADATA_GIT_CACHE")/adata-git.XXXXXX")"
    git init --bare "$ADATA_CACHE_BUILD/repository.git"
    git --git-dir="$ADATA_CACHE_BUILD/repository.git" remote add origin \
      "$ADATA_REPOSITORY_URL"
    rm -rf -- "$ADATA_CACHE_BUILD/repository.git/hooks"
    install -d -o root -g root -m 0555 \
      "$ADATA_CACHE_BUILD/repository.git/hooks"
    mv "$ADATA_CACHE_BUILD/repository.git" "$ADATA_GIT_CACHE"
    rmdir "$ADATA_CACHE_BUILD"
    ADATA_CACHE_BUILD=""
  fi
  assert_root_owned_bare_cache "$ADATA_GIT_CACHE" "$ADATA_REPOSITORY_URL"
  if ! git --git-dir="$ADATA_GIT_CACHE" cat-file -e \
    "${EXPECTED_ADATA_SHA}^{commit}"; then
    fetch_adata_git
  fi
  chown -R root:root "$ADATA_GIT_CACHE"
  chmod -R u+rwX,go+rX,go-w "$ADATA_GIT_CACHE"
  assert_root_owned_bare_cache "$ADATA_GIT_CACHE" "$ADATA_REPOSITORY_URL"
  test "$(git --git-dir="$ADATA_GIT_CACHE" rev-parse \
    "${EXPECTED_ADATA_SHA}^{commit}")" = "$EXPECTED_ADATA_SHA"
  install -d -o root -g root -m 0755 "$ADATA_RUNTIME_ROOT"
  test "$(readlink -f "$ADATA_RUNTIME_ROOT")" = "$ADATA_RUNTIME_ROOT"
  ADATA_SOURCE_BUILD="$(mktemp -d \
    "$ADATA_RUNTIME_ROOT/.build-$EXPECTED_ADATA_SHA.XXXXXX")"
  git --git-dir="$ADATA_GIT_CACHE" archive "$EXPECTED_ADATA_SHA" \
    | tar -xf - -C "$ADATA_SOURCE_BUILD"
  seal_json="$("$BOOTSTRAP_PYTHON" -I \
    "$CODE_VALIDATION_ROOT/server/common/adata_release.py" seal \
    --source "$ADATA_SOURCE_BUILD" --git-sha "$EXPECTED_ADATA_SHA")"
  sealed_tree_sha="$(printf '%s' "$seal_json" | "$BOOTSTRAP_PYTHON" -I -c \
    'import json,sys; print(json.load(sys.stdin)["tree_sha256"])')"
  [[ "$sealed_tree_sha" =~ ^[0-9a-f]{64}$ ]]
  test "$sealed_tree_sha" = "$EXPECTED_ADATA_TREE_SHA256"
  ADATA_SOURCE="$ADATA_RUNTIME_ROOT/$EXPECTED_ADATA_SHA-$EXPECTED_ADATA_TREE_SHA256"
  test ! -L "$ADATA_SOURCE"
  if [ ! -d "$ADATA_SOURCE" ]; then
    chown -R root:root "$ADATA_SOURCE_BUILD"
    chmod -R a+rX,a-w "$ADATA_SOURCE_BUILD"
    mv "$ADATA_SOURCE_BUILD" "$ADATA_SOURCE"
    ADATA_SOURCE_BUILD=""
  else
    rm -rf -- "$ADATA_SOURCE_BUILD"
    ADATA_SOURCE_BUILD=""
  fi
  chown -R root:root "$ADATA_SOURCE"
  chmod -R a+rX,a-w "$ADATA_SOURCE"
  sudo -u "$SERVICE_USER" test ! -w "$ADATA_RUNTIME_ROOT"
  sudo -u "$SERVICE_USER" test ! -w "$(dirname "$ADATA_RUNTIME_ROOT")"
  sudo -u "$SERVICE_USER" test ! -w "$ADATA_SOURCE"
  sudo -u "$SERVICE_USER" test -x "$ADATA_SOURCE"
  sudo -u "$SERVICE_USER" test -r "$ADATA_SOURCE/.probiga-adata.gitsha"
  sudo -u "$SERVICE_USER" test -r "$ADATA_SOURCE/.probiga-adata.tree.sha256"
  "$BOOTSTRAP_PYTHON" -I "$CODE_VALIDATION_ROOT/server/common/adata_release.py" verify \
    --source "$ADATA_SOURCE" --git-sha "$EXPECTED_ADATA_SHA" \
    --tree-sha256 "$EXPECTED_ADATA_TREE_SHA256"
}
shared_site_packages_dir() {
  local key=""
  key="$(printf '%s\n%s\n%s\n' \
    "$EXPECTED_INPUT_LOCK_SHA256" \
    "$EXPECTED_ADATA_SHA" \
    "$EXPECTED_ADATA_TREE_SHA256" | sha256sum | cut -d' ' -f1)"
  [[ "$key" =~ ^[0-9a-f]{64}$ ]] || return 1
  printf '%s/site-packages-%s\n' "$RELEASE_VENV_ROOT" "$key"
}
validate_shared_site_packages_dir() {
  local sp_dir="$1"
  test -d "$sp_dir" || return 1
  test ! -L "$sp_dir" || return 1
  test "$(readlink -f -- "$sp_dir")" = "$sp_dir" || return 1
  case "$sp_dir" in
    "$RELEASE_VENV_ROOT"/site-packages-[0-9a-f]*) ;;
    *) return 1 ;;
  esac
  test "$(dirname -- "$sp_dir")" = "$RELEASE_VENV_ROOT" || return 1
  test "$(stat -c '%U:%G' -- "$sp_dir")" = "root:root" || return 1
  test -f "$sp_dir/.probiga-shared-sp.ready" || return 1
  test ! -w "$sp_dir" || {
    local mode=""
    mode="$(stat -c '%a' -- "$sp_dir")" || return 1
    test $((8#$mode & 8#0222)) -eq 0 || return 1
  }
  sudo -u "$SERVICE_USER" test ! -w "$sp_dir" || return 1
  return 0
}
find_reusable_release_venv() {
  local donor_sha="${PREVIOUS_SHA:-}"
  local donor_link=""
  local donor_target=""
  local donor_wheel_sha=""
  [[ "$donor_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  donor_link="$RELEASE_VENV_ROOT/$donor_sha"
  test -L "$donor_link" || return 1
  donor_target="$(readlink -f -- "$donor_link")" || return 1
  case "$donor_target" in
    "$RELEASE_VENV_ROOT"/build-*) ;;
    *) return 1 ;;
  esac
  test "$(dirname -- "$donor_target")" = "$RELEASE_VENV_ROOT" || return 1
  test -d "$donor_target/lib/python3.14/site-packages" || return 1
  test ! -L "$donor_target/lib/python3.14/site-packages" || return 1
  test -f "$donor_target/.requirements.input" || return 1
  test -f "$donor_target/.requirements.input.sha256" || return 1
  test -f "$donor_target/.requirements.freeze" || return 1
  test -f "$donor_target/.requirements.freeze.sha256" || return 1
  test -f "$donor_target/.wheel-manifest.sha256" || return 1
  test -f "$donor_target/.adata.gitsha" || return 1
  test -f "$donor_target/.adata.tree.sha256" || return 1
  test "$(cat "$donor_target/.requirements.input.sha256")" = "$EXPECTED_INPUT_LOCK_SHA256" || return 1
  test "$(sha256sum "$donor_target/.requirements.input" | cut -d' ' -f1)" = "$EXPECTED_INPUT_LOCK_SHA256" || return 1
  test "$(cat "$donor_target/.adata.gitsha")" = "$EXPECTED_ADATA_SHA" || return 1
  test "$(cat "$donor_target/.adata.tree.sha256")" = "$EXPECTED_ADATA_TREE_SHA256" || return 1
  if [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ]; then
    test -f "$donor_target/.artifact-mode" || return 1
    grep -Fx ci-resolved-freeze-v1 "$donor_target/.artifact-mode" >/dev/null || return 1
    test -f "$donor_target/.wheel-manifest" || return 1
    donor_wheel_sha="$(cat "$donor_target/.wheel-manifest.sha256")" || return 1
    [[ "$donor_wheel_sha" =~ ^[0-9a-f]{64}$ ]] || return 1
    test "$(sha256sum "$donor_target/.wheel-manifest" | cut -d' ' -f1)" = "$donor_wheel_sha" || return 1
  else
    test "$(cat "$donor_target/.wheel-manifest.sha256")" = "$EXPECTED_WHEEL_MANIFEST_SHA256" || return 1
  fi
  controlled_guard_assert_immutable_venv_tree "$donor_target" || return 1
  assert_service_cannot_write_tree "$donor_target" "donor release virtual environment" >/dev/null 2>&1 || return 1
  if [ -f "$donor_target/lib/python3.14/site-packages/_probiga_shared.pth" ]; then
    local donor_shared_sp=""
    donor_shared_sp="$(head -n 1 -- "$donor_target/lib/python3.14/site-packages/_probiga_shared.pth")" || return 1
    validate_shared_site_packages_dir "$donor_shared_sp" || return 1
  fi
  printf '%s\n' "$donor_target"
}
prepare_release_venv() {
  local -a adata_wheels=()
  local adata_lock
  local adata_wheel_sha
  local donor_venv=""
  local reused_donor_venv=0
  test ! -L "$RELEASE_VENV_ROOT"
  install -d -o root -g root -m 0755 "$RELEASE_VENV_ROOT"
  test "$(readlink -f "$RELEASE_VENV_ROOT")" = "$RELEASE_VENV_ROOT"
  RESOLVED_LOCK="$(mktemp)"
  printf '%s' "$RESOLVED_REQUIREMENTS_B64" | base64 -d > "$RESOLVED_LOCK"
  test "$(sha256sum "$RESOLVED_LOCK" | cut -d' ' -f1)" = \
    "$EXPECTED_INPUT_LOCK_SHA256"
  if [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ]; then
    validate_ci_resolved_freeze "$RESOLVED_LOCK"
  else
    validate_hashed_requirements_lock "$RESOLVED_LOCK"
    TRUSTED_WHEEL_MANIFEST="$(mktemp)"
    printf '%s' "$TRUSTED_WHEEL_MANIFEST_B64" | base64 -d > \
      "$TRUSTED_WHEEL_MANIFEST"
    test "$(sha256sum "$TRUSTED_WHEEL_MANIFEST" | cut -d' ' -f1)" = \
      "$EXPECTED_WHEEL_MANIFEST_SHA256"
    grep -Fx PROBIGA_TRUSTED_WHEEL_MANIFEST_VERSION=1 \
      "$TRUSTED_WHEEL_MANIFEST" >/dev/null
    grep -Fx TARGET=cp314-manylinux_2_28_x86_64 \
      "$TRUSTED_WHEEL_MANIFEST" >/dev/null
    grep -Fx STATUS=READY "$TRUSTED_WHEEL_MANIFEST" >/dev/null
  fi
  # Both artifact modes use the isolated non-login build account to download
  # wheels. It needs read-only access to this validated, non-secret lock file.
  chmod 0444 "$RESOLVED_LOCK"
  if [ -e "$RELEASE_VENV_ROOT/$EXPECTED_SHA" ]; then
    test -L "$RELEASE_VENV_ROOT/$EXPECTED_SHA"
    EXPECTED_VENV_TARGET="$(readlink -f "$RELEASE_VENV_ROOT/$EXPECTED_SHA")"
    case "$EXPECTED_VENV_TARGET" in
      "$RELEASE_VENV_ROOT"/build-*) ;;
      *) echo "release venv target escaped its immutable root" >&2; return 2 ;;
    esac
    test "$(dirname "$EXPECTED_VENV_TARGET")" = "$RELEASE_VENV_ROOT"
    if [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ]; then
      test -f "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.artifact-mode"
      grep -Fx ci-resolved-freeze-v1 \
        "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.artifact-mode" >/dev/null
      EXPECTED_WHEEL_MANIFEST_SHA256="$(cat \
        "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.wheel-manifest.sha256")"
      [[ "$EXPECTED_WHEEL_MANIFEST_SHA256" =~ ^[0-9a-f]{64}$ ]]
    fi
    test "$(cat "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.requirements.input.sha256")" = \
      "$EXPECTED_INPUT_LOCK_SHA256"
    test "$(cat "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.wheel-manifest.sha256")" = \
      "$EXPECTED_WHEEL_MANIFEST_SHA256"
    test "$(cat "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.release-tree.sha256")" = \
      "$EXPECTED_RELEASE_TREE_SHA256"
    test "$(cat "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.adapter-registry-seal.sha256")" = \
      "$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256"
    test "$(sha256sum "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.requirements.input" | \
      cut -d' ' -f1)" = "$EXPECTED_INPUT_LOCK_SHA256"
    test "$(cat "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.probiga.gitsha")" = \
      "$EXPECTED_SHA"
    test "$(cat "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.adata.gitsha")" = \
      "$EXPECTED_ADATA_SHA"
    test "$(cat "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.adata.tree.sha256")" = \
      "$EXPECTED_ADATA_TREE_SHA256"
    verify_venv_dependency_lock "$RELEASE_VENV_ROOT/$EXPECTED_SHA"
    assert_service_cannot_write_tree "$EXPECTED_VENV_TARGET" \
      "reused release virtual environment"
    EXPECTED_RESOLVED_FREEZE_SHA256="$(cat \
      "$RELEASE_VENV_ROOT/$EXPECTED_SHA/.requirements.freeze.sha256")"
    [[ "$EXPECTED_RESOLVED_FREEZE_SHA256" =~ ^[0-9a-f]{64}$ ]]
  else
    donor_venv="$(find_reusable_release_venv 2>/dev/null || true)"
    if [ -n "$donor_venv" ]; then
      if [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ]; then
        EXPECTED_WHEEL_MANIFEST_SHA256="$(cat "$donor_venv/.wheel-manifest.sha256")"
        TRUSTED_WHEEL_MANIFEST="$(mktemp)"
        cp -- "$donor_venv/.wheel-manifest" "$TRUSTED_WHEEL_MANIFEST"
      fi
      [[ "$EXPECTED_WHEEL_MANIFEST_SHA256" =~ ^[0-9a-f]{64}$ ]]
      EXPECTED_BUILD="$RELEASE_VENV_ROOT/build-$EXPECTED_SHA-$RANDOM"
      "$BOOTSTRAP_PYTHON" -I -m venv --without-pip "$EXPECTED_BUILD"
      local shared_sp_dir=""
      shared_sp_dir="$(shared_site_packages_dir)"
      if ! validate_shared_site_packages_dir "$shared_sp_dir" 2>/dev/null; then
        local donor_sp_source="$donor_venv/lib/python3.14/site-packages"
        if [ -f "$donor_sp_source/_probiga_shared.pth" ]; then
          donor_sp_source="$(head -n 1 -- "$donor_sp_source/_probiga_shared.pth")"
          validate_shared_site_packages_dir "$donor_sp_source"
          shared_sp_dir="$donor_sp_source"
        else
          # One-time migration from legacy per-release site-packages into the
          # content-addressed read-only pool (reflink=auto preserves st_nlink==1).
          local shared_sp_tmp="$RELEASE_VENV_ROOT/.tmp-site-packages-$$-$RANDOM"
          rm -rf -- "$shared_sp_tmp"
          cp -a --reflink=auto -- "$donor_sp_source" "$shared_sp_tmp"
          printf '%s\n' "$EXPECTED_INPUT_LOCK_SHA256" > "$shared_sp_tmp/.probiga-shared-sp.ready"
          chown -R root:root "$shared_sp_tmp"
          chmod -R a+rX,a-w "$shared_sp_tmp"
          if ! mv -T -- "$shared_sp_tmp" "$shared_sp_dir" 2>/dev/null; then
            find "$shared_sp_tmp" -type d -exec chmod u+rwx -- {} + 2>/dev/null || true
            rm -rf -- "$shared_sp_tmp"
            validate_shared_site_packages_dir "$shared_sp_dir"
          fi
        fi
      fi
      # Wire the immutable content-addressed site-packages via a read-only .pth
      # file so subsequent deploys with unchanged dependencies do zero file copies.
      printf '%s\n' "$shared_sp_dir" > "$EXPECTED_BUILD/lib/python3.14/site-packages/_probiga_shared.pth"
      reused_donor_venv=1
      echo "Reusing verified content-addressed site-packages via .pth: $shared_sp_dir" >&2
    else
      if [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ]; then
        prepare_ci_resolved_wheelhouse
      else
        prepare_trusted_wheelhouse
      fi
      [[ "$EXPECTED_WHEEL_MANIFEST_SHA256" =~ ^[0-9a-f]{64}$ ]]
      EXPECTED_BUILD="$RELEASE_VENV_ROOT/build-$EXPECTED_SHA-$RANDOM"
      "$BOOTSTRAP_PYTHON" -I -m venv "$EXPECTED_BUILD"
      if [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ]; then
        clean_root_pip "$EXPECTED_BUILD/bin/python" install \
          --no-index --only-binary=:all: \
          --find-links "$TRUSTED_WHEELHOUSE" -r "$RESOLVED_LOCK" --quiet
      else
        clean_root_pip "$EXPECTED_BUILD/bin/python" install \
          --require-hashes --no-index --only-binary=:all: \
          --find-links "$TRUSTED_WHEELHOUSE" -r "$RESOLVED_LOCK" --quiet
      fi
      sudo -u "$BUILD_USER" test -x "$EXPECTED_BUILD/bin/python"
      sudo -u "$BUILD_USER" test ! -w "$EXPECTED_BUILD"
      ADATA_BUILD_SOURCE="$(mktemp -d \
        /var/lib/probiga/release-artifacts/.adata-source.XXXXXX)"
      ADATA_WHEEL_DIR="$(mktemp -d \
        /var/lib/probiga/release-artifacts/.adata-wheel.XXXXXX)"
      git --git-dir="$ADATA_GIT_CACHE" archive "$EXPECTED_ADATA_SHA" \
        | tar -xf - -C "$ADATA_BUILD_SOURCE"
      chown -R "$BUILD_USER:$BUILD_USER" "$ADATA_BUILD_SOURCE" "$ADATA_WHEEL_DIR"
      # Build with the backend version carried by the CI-resolved freeze.  The
      # bootstrap interpreter intentionally has no mutable build packages.
      sudo -u "$BUILD_USER" /usr/bin/env -i \
        PATH=/usr/sbin:/usr/bin:/sbin:/bin \
        HOME=/var/empty LANG=C.UTF-8 LC_ALL=C.UTF-8 \
        PIP_CONFIG_FILE=/dev/null PIP_DISABLE_PIP_VERSION_CHECK=1 \
        PIP_NO_INPUT=1 PIP_NO_CACHE_DIR=1 PYTHONNOUSERSITE=1 \
        "$EXPECTED_BUILD/bin/python" -I -m pip wheel --no-deps \
          --no-build-isolation --no-index \
          --wheel-dir "$ADATA_WHEEL_DIR" "$ADATA_BUILD_SOURCE" --quiet
      mapfile -t adata_wheels < <(find "$ADATA_WHEEL_DIR" -maxdepth 1 \
        -type f -name '*.whl' -print)
      test "${#adata_wheels[@]}" -eq 1
      chown -R root:root "$ADATA_BUILD_SOURCE" "$ADATA_WHEEL_DIR"
      chmod -R a+rX,a-w "$ADATA_BUILD_SOURCE" "$ADATA_WHEEL_DIR"
      adata_wheel_sha="$(sha256sum "${adata_wheels[0]}" | cut -d' ' -f1)"
      [[ "$adata_wheel_sha" =~ ^[0-9a-f]{64}$ ]]
      adata_lock="$(mktemp)"
      printf 'adata @ file://%s --hash=sha256:%s\n' \
        "${adata_wheels[0]}" "$adata_wheel_sha" > "$adata_lock"
      clean_root_pip "$EXPECTED_BUILD/bin/python" install \
        --require-hashes --no-index --no-deps -r "$adata_lock" --quiet
      rm -f -- "$adata_lock"
      local new_shared_sp=""
      new_shared_sp="$(shared_site_packages_dir)"
      if ! validate_shared_site_packages_dir "$new_shared_sp" 2>/dev/null; then
        printf '%s\n' "$EXPECTED_INPUT_LOCK_SHA256" > "$EXPECTED_BUILD/lib/python3.14/site-packages/.probiga-shared-sp.ready"
        chown -R root:root "$EXPECTED_BUILD/lib/python3.14/site-packages"
        chmod -R a+rX,a-w "$EXPECTED_BUILD/lib/python3.14/site-packages"
        if mv -T -- "$EXPECTED_BUILD/lib/python3.14/site-packages" "$new_shared_sp" 2>/dev/null; then
          install -d -o root -g root -m 0755 "$EXPECTED_BUILD/lib/python3.14/site-packages"
          printf '%s\n' "$new_shared_sp" > "$EXPECTED_BUILD/lib/python3.14/site-packages/_probiga_shared.pth"
        fi
      fi
    fi
    install -o root -g root -m 0444 "$RESOLVED_LOCK" \
      "$EXPECTED_BUILD/.requirements.input"
    "$EXPECTED_BUILD/bin/python" -m pip freeze --all --exclude-editable \
      | awk 'tolower($0) !~ /^adata([[:space:]]|==|@)/' \
      | LC_ALL=C sort > "$EXPECTED_BUILD/.requirements.freeze"
    EXPECTED_RESOLVED_FREEZE_SHA256="$(sha256sum \
      "$EXPECTED_BUILD/.requirements.freeze" | cut -d' ' -f1)"
    [[ "$EXPECTED_RESOLVED_FREEZE_SHA256" =~ ^[0-9a-f]{64}$ ]]
    if [ "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 ]; then
      cmp --silent "$RESOLVED_LOCK" "$EXPECTED_BUILD/.requirements.freeze"
      test "$EXPECTED_RESOLVED_FREEZE_SHA256" = "$EXPECTED_INPUT_LOCK_SHA256"
      install -o root -g root -m 0444 "$TRUSTED_WHEEL_MANIFEST" \
        "$EXPECTED_BUILD/.wheel-manifest"
      printf '%s\n' ci-resolved-freeze-v1 \
        > "$EXPECTED_BUILD/.artifact-mode"
    fi
    printf '%s\n' "$EXPECTED_INPUT_LOCK_SHA256" \
      > "$EXPECTED_BUILD/.requirements.input.sha256"
    printf '%s\n' "$EXPECTED_RESOLVED_FREEZE_SHA256" \
      > "$EXPECTED_BUILD/.requirements.freeze.sha256"
    printf '%s\n' "$EXPECTED_WHEEL_MANIFEST_SHA256" \
      > "$EXPECTED_BUILD/.wheel-manifest.sha256"
    printf '%s\n' "$EXPECTED_RELEASE_TREE_SHA256" \
      > "$EXPECTED_BUILD/.release-tree.sha256"
    printf '%s\n' "$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
      > "$EXPECTED_BUILD/.adapter-registry-seal.sha256"
    printf '%s\n' "$EXPECTED_SHA" > "$EXPECTED_BUILD/.probiga.gitsha"
    printf '%s\n' "$EXPECTED_ADATA_SHA" > "$EXPECTED_BUILD/.adata.gitsha"
    printf '%s\n' "$EXPECTED_ADATA_TREE_SHA256" \
      > "$EXPECTED_BUILD/.adata.tree.sha256"
    verify_venv_dependency_lock "$EXPECTED_BUILD"
    if [ "$reused_donor_venv" -eq 1 ]; then
      chown -R root:root "$EXPECTED_BUILD/bin" "$EXPECTED_BUILD/include" \
        "$EXPECTED_BUILD/lib/python3.14/site-packages"
      chown root:root "$EXPECTED_BUILD" "$EXPECTED_BUILD/lib" \
        "$EXPECTED_BUILD/lib/python3.14" "$EXPECTED_BUILD/pyvenv.cfg" \
        "$EXPECTED_BUILD"/.[a-z]*
      chmod -R a+rX,a-w "$EXPECTED_BUILD/bin" "$EXPECTED_BUILD/include" \
        "$EXPECTED_BUILD/lib/python3.14/site-packages"
      chmod a+rX,a-w "$EXPECTED_BUILD" "$EXPECTED_BUILD/lib" \
        "$EXPECTED_BUILD/lib/python3.14" "$EXPECTED_BUILD/pyvenv.cfg" \
        "$EXPECTED_BUILD"/.[a-z]*
    else
      chown -R root:root "$EXPECTED_BUILD"
      chmod -R a+rX,a-w "$EXPECTED_BUILD"
    fi
    sudo -u "$SERVICE_USER" test -x "$EXPECTED_BUILD/bin/python"
    sudo -u "$SERVICE_USER" "$EXPECTED_BUILD/bin/python" -I -c \
      'import sys; assert sys.version_info[:2] == (3, 14)'
    assert_service_cannot_write_tree "$EXPECTED_BUILD" \
      "new release virtual environment"
    ln -s "$EXPECTED_BUILD" "$RELEASE_VENV_ROOT/$EXPECTED_SHA"
    EXPECTED_VENV_TARGET="$EXPECTED_BUILD"
    NEW_VENV_LINK=1
  fi
  chmod 0555 "$RELEASE_VENV_ROOT"
  sudo -u "$SERVICE_USER" test ! -w "$RELEASE_VENV_ROOT"
  sudo -u "$SERVICE_USER" test -x "$RELEASE_VENV_ROOT"
  rm -f "$RESOLVED_LOCK"
  RESOLVED_LOCK=""
  [ -z "$TRUSTED_WHEEL_MANIFEST" ] || rm -f "$TRUSTED_WHEEL_MANIFEST"
  TRUSTED_WHEEL_MANIFEST=""
  if [ -n "$TRUSTED_WHEELHOUSE" ]; then
    case "$TRUSTED_WHEELHOUSE" in
      "$RELEASE_ARTIFACT_ROOT"/.wheelhouse-cache-*)
        chmod -R u+rwX "$TRUSTED_WHEELHOUSE"
        rm -rf -- "$TRUSTED_WHEELHOUSE"
        ;;
      "$RELEASE_ARTIFACT_ROOT"/wheelhouse-cache-*)
        # Keep the verified content-addressed cache for later commit SHAs.
        ;;
      *)
        echo "refusing unsafe wheelhouse cleanup: $TRUSTED_WHEELHOUSE" >&2
        return 2
        ;;
    esac
  fi
  TRUSTED_WHEELHOUSE=""
  rm -rf "$ADATA_BUILD_SOURCE" "$ADATA_WHEEL_DIR"
  ADATA_BUILD_SOURCE=""
  ADATA_WHEEL_DIR=""
}
prepare_scheduler_task_release_plan() {
  local base_export target_export plan_tmp
  local export_code='import json; from tools.ensure_quality_gate import TASKS,TASK_PAYLOAD_COLUMNS; print(json.dumps({t["task_type"]:{k:t[k] for k in sorted(TASK_PAYLOAD_COLUMNS)} for t in TASKS},ensure_ascii=False,sort_keys=True,separators=(",",":")))'
  local artifact_dir="$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA"
  local helper="$CODE_VALIDATION_ROOT/tools/scheduler_task_release.py"
  [[ "$PREVIOUS_RELEASE_REVISION" =~ ^[0-9a-f]{40}$ ]] || return 1
  SCHEDULER_TASK_PLAN_FILE="$artifact_dir/scheduler-task-release-$PREVIOUS_RELEASE_REVISION.json"
  SCHEDULER_TASK_BEFORE_FILE="$artifact_dir/scheduler-task-before-$PREVIOUS_RELEASE_REVISION.json"
  test -d "$PREVIOUS_CODE_ROOT" && test ! -L "$PREVIOUS_CODE_ROOT" || return 1
  test "$(git -C "$PREVIOUS_CODE_ROOT" rev-parse HEAD)" = "$PREVIOUS_RELEASE_REVISION" || return 1
  test -x "$RELEASE_VENV_ROOT/$PREVIOUS_RELEASE_REVISION/bin/python" || return 1
  test -d "$artifact_dir" && test ! -L "$artifact_dir" || return 1
  test "$(stat -c '%U:%G' "$artifact_dir")" = root:root || return 1
  base_export="$(mktemp)"; target_export="$(mktemp)"
  plan_tmp="$(mktemp "$artifact_dir/.scheduler-task-plan.XXXXXX")"
  if ! /usr/bin/timeout --kill-after=5 30 sudo -u "$SERVICE_USER" /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
    PROBIGA_EXPECTED_GIT_SHA="$PREVIOUS_RELEASE_REVISION" PROBIGA_BUILD_COMMIT_SHA="$PREVIOUS_RELEASE_REVISION" \
    PROBIGA_CODE_ROOT="$PREVIOUS_CODE_ROOT" "PYTHONPATH=$PREVIOUS_ADATA_SOURCE:$PREVIOUS_CODE_ROOT" \
    "$RELEASE_VENV_ROOT/$PREVIOUS_RELEASE_REVISION/bin/python" -P -c "$export_code" > "$base_export"; then
    echo "TASK_RELEASE_PREVIOUS_IMMUTABLE_EXPORT_FAILED" >&2; return 1
  fi
  if ! /usr/bin/timeout --kill-after=5 30 sudo -u "$SERVICE_USER" /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
    PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
    PROBIGA_CODE_ROOT="$CODE_VALIDATION_ROOT" "PYTHONPATH=$ADATA_SOURCE:$CODE_VALIDATION_ROOT" \
    "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P -c "$export_code" > "$target_export"; then
    echo "TASK_RELEASE_TARGET_IMMUTABLE_EXPORT_FAILED" >&2; return 1
  fi
  /usr/bin/timeout --kill-after=5 30 "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P "$helper" build \
    --base "$base_export" --target "$target_export" --previous-sha "$PREVIOUS_RELEASE_REVISION" \
    --target-sha "$EXPECTED_SHA" > "$plan_tmp" || return 1
  if [ -e "$SCHEDULER_TASK_PLAN_FILE" ] || [ -L "$SCHEDULER_TASK_PLAN_FILE" ]; then
    controlled_guard_assert_file "$SCHEDULER_TASK_PLAN_FILE" 600 || return 1
    cmp --silent "$plan_tmp" "$SCHEDULER_TASK_PLAN_FILE" || return 1
  else
    install -o root -g root -m 0600 "$plan_tmp" "$SCHEDULER_TASK_PLAN_FILE" || return 1
    sync -f "$SCHEDULER_TASK_PLAN_FILE" || return 1
    sync -f "$artifact_dir" || return 1
  fi
  rm -f -- "$base_export" "$target_export" "$plan_tmp"
  "$BOOTSTRAP_PYTHON" -I "$helper" bundle --plan "$SCHEDULER_TASK_PLAN_FILE" | \
    /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin PYTHONDONTWRITEBYTECODE=1 \
    PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" "PYTHONPATH=$ADATA_SOURCE:$CODE_VALIDATION_ROOT" \
    "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P "$helper" check-source
}

run_prepared_scheduler_task_release() {
  local action="$1"
  controlled_guard_run_service_gate_with_deadline "$SERVICE_USER" 90s 5s \
    /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
    PROBIGA_DEPLOYMENT_MODE=production PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
    PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" PROBIGA_CODE_ROOT="$PREPARED_CODE_ROOT" \
    PROBIGA_COMPONENT_RELEASE_PATH="$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/component-release.json" \
    PROBIGA_EXPECTED_ADATA_SHA="$EXPECTED_ADATA_SHA" PROBIGA_EXPECTED_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256" \
    PROBIGA_ADATA_SOURCE_DIR="$ADATA_SOURCE" "PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
    "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P \
    "$PREPARED_CODE_ROOT/tools/scheduler_task_release.py" "$action" || {
      echo "TASK_RELEASE_${action}_FAILED_OR_DEADLINE" >&2; return 1;
    }
}

capture_and_apply_scheduler_task_release() {
  local helper="$PREPARED_CODE_ROOT/tools/scheduler_task_release.py"
  local before_tmp audit_tmp
  controlled_guard_assert_file "$SCHEDULER_TASK_PLAN_FILE" 600 || return 1
  before_tmp="$(mktemp)"; audit_tmp="$(mktemp)"
  "$BOOTSTRAP_PYTHON" -I "$helper" bundle --plan "$SCHEDULER_TASK_PLAN_FILE" | \
    run_prepared_scheduler_task_release capture > "$before_tmp" || return 1
  install -o root -g root -m 0600 "$before_tmp" "$SCHEDULER_TASK_BEFORE_FILE" || return 1
  install -o root -g root -m 0600 "$before_tmp" \
    "$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/$RECEIPT_ID-scheduler-task-before.json" || return 1
  sync -f "$SCHEDULER_TASK_BEFORE_FILE" || return 1
  sync -f "$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA" || return 1
  "$BOOTSTRAP_PYTHON" -I "$helper" bundle --plan "$SCHEDULER_TASK_PLAN_FILE" --before "$SCHEDULER_TASK_BEFORE_FILE" | \
    run_prepared_scheduler_task_release apply > "$audit_tmp" || return 1
  install -o root -g root -m 0600 "$audit_tmp" \
    "$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/$RECEIPT_ID-scheduler-task-applied.json" || return 1
  sync -f "$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/$RECEIPT_ID-scheduler-task-applied.json" || return 1
  cat "$audit_tmp"
  rm -f -- "$before_tmp" "$audit_tmp"
}

validate_prepared_scheduler_task_release() {
  local helper="$PREPARED_CODE_ROOT/tools/scheduler_task_release.py"
  controlled_guard_assert_file "$SCHEDULER_TASK_PLAN_FILE" 600 || return 1
  "$BOOTSTRAP_PYTHON" -I "$helper" bundle --plan "$SCHEDULER_TASK_PLAN_FILE" | \
    run_prepared_scheduler_task_release validate
}

prepare_release() {
  if [ "$STRATEGY_GOVERNANCE_MODE" = DEFERRED_DB ]; then
    capture_deferred_scheduler_identity
  fi
  prepare_code_staging
  if [ -n "$PREVIOUS_ADATA_TREE_SHA256" ]; then
    "$BOOTSTRAP_PYTHON" -I \
      "$CODE_VALIDATION_ROOT/server/common/adata_release.py" verify \
      --source "$PREVIOUS_ADATA_SOURCE" --git-sha "$PREVIOUS_ADATA_SHA" \
      --tree-sha256 "$PREVIOUS_ADATA_TREE_SHA256"
  fi
  prepare_adata_release
  prepare_release_venv
  prepare_component_release_manifest
  COMPUTED_ADAPTER_REGISTRY_SEAL_SHA256="$(
    cd "$CODE_VALIDATION_ROOT"
    /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
      PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
      PROBIGA_COMPONENT_RELEASE_PATH="$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/component-release.json" \
      PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
      PROBIGA_RELEASE_TREE_SHA256="$EXPECTED_RELEASE_TREE_SHA256" \
      "PYTHONPATH=$ADATA_SOURCE:$CODE_VALIDATION_ROOT" \
      "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P -c \
      'from server.engine.strategy_execution_adapters import bootstrap_strategy_execution_adapter_registry, seal_strategy_execution_adapter_registry; bootstrap_strategy_execution_adapter_registry(registry_rows=()); print(seal_strategy_execution_adapter_registry())'
  )"
  test "$COMPUTED_ADAPTER_REGISTRY_SEAL_SHA256" = \
    "$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256"
  (
    cd "$CODE_VALIDATION_ROOT"
    /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
      PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
      PROBIGA_COMPONENT_RELEASE_PATH="$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/component-release.json" \
      PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
      "PYTHONPATH=$ADATA_SOURCE:$CODE_VALIDATION_ROOT" \
      "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P -m \
      server.common.release_manifest write \
      --root "$CODE_VALIDATION_ROOT" \
      --release-id "$EXPECTED_SHA" \
      --source-tree-hash "$EXPECTED_RELEASE_TREE_SHA256" \
      --built-at "$DEPLOY_STARTED_AT" \
      --input-lock-sha256 "$EXPECTED_INPUT_LOCK_SHA256" \
      --wheel-manifest-sha256 "$EXPECTED_WHEEL_MANIFEST_SHA256" \
      --adata-sha "$EXPECTED_ADATA_SHA" \
      --adata-tree-sha256 "$EXPECTED_ADATA_TREE_SHA256" \
      --adapter-registry-seal-sha256 \
        "$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256"
  )
  test -r "$CODE_VALIDATION_ROOT/probiga.release.json"
  (
    cd "$CODE_VALIDATION_ROOT"
    /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production \
      PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
      PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
      PROBIGA_COMPONENT_RELEASE_PATH="$RELEASE_ARTIFACT_ROOT/$EXPECTED_SHA/component-release.json" \
      PROBIGA_CODE_ROOT="$CODE_VALIDATION_ROOT" \
      PROBIGA_RELEASE_TREE_SHA256="$EXPECTED_RELEASE_TREE_SHA256" \
      PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
      "PYTHONPATH=$ADATA_SOURCE:$CODE_VALIDATION_ROOT" \
      "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P -c \
      'from server.engine.strategy_execution_adapters import bootstrap_strategy_execution_adapter_registry; p=bootstrap_strategy_execution_adapter_registry(registry_rows=()); assert p["registry_sealed"] is True'
  )
  assert_service_cannot_write_release_paths "$CODE_VALIDATION_ROOT"
  prepare_scheduler_task_release_plan
  if [ "$RELEASE_EXECUTION_SCOPE" = COORDINATED ]; then
    (
      cd "$CODE_VALIDATION_ROOT"
      GIT_OPTIONAL_LOCKS=0 PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
        "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P \
        tools/validate_production_release_boundary.py \
        --require-git-anchor --expected-git-sha "$EXPECTED_SHA"
    )
  fi
  release_identity_check 1 "$CODE_VALIDATION_ROOT"
  if [ -n "$STAGING_WORKTREE" ]; then
    seal_release_checkout "$STAGING_WORKTREE"
    assert_service_cannot_write_release_paths "$STAGING_WORKTREE"
    git --git-dir="$CODE_GIT_CACHE" worktree move \
      "$STAGING_WORKTREE" "$PREPARED_CODE_ROOT"
    STAGING_WORKTREE=""
    CODE_VALIDATION_ROOT="$PREPARED_CODE_ROOT"
    NEW_CODE_RELEASE=1
  fi
  if [ "$NEW_CODE_RELEASE" -eq 1 ]; then
    seal_release_checkout "$PREPARED_CODE_ROOT"
  fi
  assert_service_cannot_write_release_paths "$PREPARED_CODE_ROOT"
  test "$(git -C "$PREPARED_CODE_ROOT" rev-parse HEAD)" = "$EXPECTED_SHA"
  release_identity_check 1 "$PREPARED_CODE_ROOT"
  PREPARED_MAIN_DROPIN="$(mktemp)"
  write_dropin "$EXPECTED_SHA" "$PREPARED_CODE_ROOT" \
    "$EXPECTED_ADATA_SHA" "$EXPECTED_ADATA_TREE_SHA256" "$ADATA_SOURCE" \
    "$EXPECTED_RELEASE_TREE_SHA256" \
    "$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
    "$PREPARED_MAIN_DROPIN"
  chmod 0600 "$PREPARED_MAIN_DROPIN"
  grep -Fx 'Environment=API_EMBEDDED_SCHEDULER_ENABLED=false' \
    "$PREPARED_MAIN_DROPIN" >/dev/null
  grep -Fx \
    "Environment=PROBIGA_STRATEGY_GOVERNANCE_MODE=$STRATEGY_GOVERNANCE_MODE" \
    "$PREPARED_MAIN_DROPIN" >/dev/null
  if [ "$STRATEGY_GOVERNANCE_MODE" = DEFERRED_DB ]; then
    grep -Fx \
      "Environment=PROBIGA_DEFERRED_SCHEDULER_EXPECTED_GIT_SHA=$DEFERRED_SCHEDULER_EXPECTED_SHA" \
      "$PREPARED_MAIN_DROPIN" >/dev/null
    grep -Fx \
      "Environment=PROBIGA_DEFERRED_SCHEDULER_CODE_ROOT=$DEFERRED_SCHEDULER_CODE_ROOT" \
      "$PREPARED_MAIN_DROPIN" >/dev/null
    grep -F -- \
      "PROBIGA_DEFERRED_SCHEDULER_EXPECTED_GIT_SHA=$DEFERRED_SCHEDULER_EXPECTED_SHA" \
      "$PREPARED_MAIN_DROPIN" >/dev/null
    grep -F -- \
      "PROBIGA_DEFERRED_SCHEDULER_CODE_ROOT=$DEFERRED_SCHEDULER_CODE_ROOT" \
      "$PREPARED_MAIN_DROPIN" >/dev/null
  fi
  grep -Fx "Environment=PROBIGA_BUILD_COMMIT_SHA=$EXPECTED_SHA" \
    "$PREPARED_MAIN_DROPIN" >/dev/null
  grep -Fx "Environment=PROBIGA_CODE_ROOT=$PREPARED_CODE_ROOT" \
    "$PREPARED_MAIN_DROPIN" >/dev/null
  grep -Fx "Environment=PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT" \
    "$PREPARED_MAIN_DROPIN" >/dev/null
  grep -Fx "Environment=PROBIGA_RELEASE_TREE_SHA256=$EXPECTED_RELEASE_TREE_SHA256" \
    "$PREPARED_MAIN_DROPIN" >/dev/null
  grep -Fx \
    "Environment=PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
    "$PREPARED_MAIN_DROPIN" >/dev/null
  grep -Fx "Environment=PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
    "$PREPARED_MAIN_DROPIN" >/dev/null
  grep -F -- 'PYTHONSAFEPATH=1' "$PREPARED_MAIN_DROPIN" >/dev/null
  grep -F -- "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python -P " \
    "$PREPARED_MAIN_DROPIN" >/dev/null
  assert_scheduler_slice_configuration || return 1
  PREPARED_SCHEDULER_RESOURCES="$(mktemp)"
  write_scheduler_resources "$PREPARED_SCHEDULER_RESOURCES"
  chmod 0600 "$PREPARED_SCHEDULER_RESOURCES"
  PREPARED_SCHEDULER_DROPIN="$(mktemp)"
  write_scheduler_dropin "$EXPECTED_SHA" "$PREPARED_CODE_ROOT" \
    "$EXPECTED_ADATA_SHA" "$EXPECTED_ADATA_TREE_SHA256" "$ADATA_SOURCE" \
    "$EXPECTED_RELEASE_TREE_SHA256" \
    "$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
    "$PREPARED_SCHEDULER_DROPIN"
  chmod 0600 "$PREPARED_SCHEDULER_DROPIN"
  grep -Fx 'Environment=API_EMBEDDED_SCHEDULER_ENABLED=false' \
    "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  grep -Fx 'Environment=PROBIGA_SCHEDULER_EXECUTOR_ROLE=linux_standalone' \
    "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  grep -Fx 'Environment=API_SCHEDULER_MAX_CONCURRENT_TASKS=2' \
    "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  grep -Fx \
    "Environment=PROBIGA_STRATEGY_GOVERNANCE_MODE=$STRATEGY_GOVERNANCE_MODE" \
    "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  grep -Fx "Environment=PROBIGA_BUILD_COMMIT_SHA=$EXPECTED_SHA" \
    "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  grep -Fx "Environment=PROBIGA_CODE_ROOT=$PREPARED_CODE_ROOT" \
    "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  grep -Fx "Environment=PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT" \
    "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  grep -Fx "Environment=PROBIGA_RELEASE_TREE_SHA256=$EXPECTED_RELEASE_TREE_SHA256" \
    "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  grep -Fx \
    "Environment=PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
    "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  grep -Fx "Environment=PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
    "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  grep -F -- "$PREPARED_CODE_ROOT/tools/run_scheduler_daemon.py" \
    "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  grep -F -- 'PYTHONSAFEPATH=1' "$PREPARED_SCHEDULER_DROPIN" >/dev/null
  if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
    PREPARED_AI_WORKER_DROPIN="$(mktemp)"
    write_ai_worker_dropin "$EXPECTED_SHA" "$PREPARED_CODE_ROOT" \
      "$EXPECTED_ADATA_SHA" "$EXPECTED_ADATA_TREE_SHA256" "$ADATA_SOURCE" \
      "$EXPECTED_RELEASE_TREE_SHA256" \
      "$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
      "$PREPARED_AI_WORKER_DROPIN"
    chmod 0600 "$PREPARED_AI_WORKER_DROPIN"
    grep -Fx "Environment=PROBIGA_CODE_ROOT=$PREPARED_CODE_ROOT" \
      "$PREPARED_AI_WORKER_DROPIN" >/dev/null
    grep -Fx "Environment=PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT" \
      "$PREPARED_AI_WORKER_DROPIN" >/dev/null
    grep -Fx "Environment=PROBIGA_RELEASE_TREE_SHA256=$EXPECTED_RELEASE_TREE_SHA256" \
      "$PREPARED_AI_WORKER_DROPIN" >/dev/null
    grep -Fx \
      "Environment=PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
      "$PREPARED_AI_WORKER_DROPIN" >/dev/null
    grep -F -- "$PREPARED_CODE_ROOT/tools/run_ai_recommendation_worker.py" \
      "$PREPARED_AI_WORKER_DROPIN" >/dev/null
    grep -F -- 'PYTHONSAFEPATH=1' "$PREPARED_AI_WORKER_DROPIN" >/dev/null
  fi
}
assert_prepared_runtime_units_still_current() {
  controlled_guard_assert_file "$MAIN_RELEASE_DROPIN" 644 || return 1
  cmp --silent "$MAIN_RELEASE_DROPIN" "$PREPARED_MAIN_DROPIN" || return 1
  controlled_guard_assert_file "$SCHEDULER_UNIT" 644 || return 1
  cmp --silent "$SCHEDULER_UNIT" "$PREPARED_SCHEDULER_DROPIN" || return 1
  test "$(systemctl show -p NeedDaemonReload --value "$MAIN_SERVICE")" = \
    no || return 1
  test "$(systemctl show -p NeedDaemonReload --value probiga-scheduler)" = \
    no || return 1
  if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
    controlled_guard_assert_file "$AI_WORKER_DROPIN" 644 || return 1
    cmp --silent "$AI_WORKER_DROPIN" "$PREPARED_AI_WORKER_DROPIN" || \
      return 1
    test "$(systemctl show -p NeedDaemonReload --value \
      "$AI_WORKER_SERVICE")" = no || return 1
    test "$(systemctl show -p NeedDaemonReload --value \
      "$AI_WORKER_TIMER")" = no || return 1
  fi
  return 0
}
prepared_active_runtime_matches_current_request() {
  local expected_scheduler_dropin_paths
  local main_dropin_path
  local main_dropin_paths
  local main_pid
  local scheduler_dropin_paths
  local scheduler_pid
  local -a main_cmdline=()
  local -a scheduler_cmdline=()
  local -a expected_env=(
    "PROBIGA_EXPECTED_GIT_SHA=$EXPECTED_SHA"
    "PROBIGA_BUILD_COMMIT_SHA=$EXPECTED_SHA"
    "PROBIGA_CODE_ROOT=$PREPARED_CODE_ROOT"
    "PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT"
    "PROBIGA_EXPECTED_ADATA_SHA=$EXPECTED_ADATA_SHA"
    "PROBIGA_EXPECTED_ADATA_TREE_SHA256=$EXPECTED_ADATA_TREE_SHA256"
    "PROBIGA_ADATA_SOURCE_DIR=$ADATA_SOURCE"
    "PROBIGA_RELEASE_TREE_SHA256=$EXPECTED_RELEASE_TREE_SHA256"
    "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256"
    "API_EMBEDDED_SCHEDULER_ENABLED=false"
    "PROBIGA_DEPLOYMENT_MODE=production"
    "PYTHONSAFEPATH=1"
  )
  test "$PREVIOUS_SHA" = "$EXPECTED_SHA" || return 1
  verify_venv_dependency_lock "$RELEASE_VENV_ROOT/$EXPECTED_SHA" || return 1
  test "$PREVIOUS_INPUT_LOCK_SHA256" = "$EXPECTED_INPUT_LOCK_SHA256" || \
    return 1
  test "$PREVIOUS_RESOLVED_FREEZE_SHA256" = \
    "$EXPECTED_RESOLVED_FREEZE_SHA256" || return 1
  test "$PREVIOUS_ADATA_SHA" = "$EXPECTED_ADATA_SHA" || return 1
  test "$PREVIOUS_ADATA_TREE_SHA256" = "$EXPECTED_ADATA_TREE_SHA256" || \
    return 1
  test "$PREVIOUS_ADATA_SOURCE" = "$ADATA_SOURCE" || return 1
  test "$PREVIOUS_CODE_ROOT" = "$PREPARED_CODE_ROOT" || return 1
  test "$PREVIOUS_VENV" = "$RELEASE_VENV_ROOT/$EXPECTED_SHA" || return 1
  test "$PREVIOUS_DROPIN_PRESENT" -eq 1 || return 1
  test "${#PREVIOUS_LEGACY_MAIN_DROPINS[@]}" -eq 0 || return 1
  cmp --silent "$PREVIOUS_DROPIN" "$PREPARED_MAIN_DROPIN" || return 1
  controlled_guard_assert_file "$MAIN_RELEASE_DROPIN" 644 || return 1
  cmp --silent "$MAIN_RELEASE_DROPIN" "$PREPARED_MAIN_DROPIN" || return 1
  for main_dropin_path in "${LEGACY_MAIN_OVERRIDE_DROPINS[@]}"; do
    test ! -e "$main_dropin_path" || return 1
    test ! -L "$main_dropin_path" || return 1
  done
  [ "$SCHEDULER_UNIT_PRESENT" -eq 1 ] || return 1
  test "$PREVIOUS_SCHEDULER_DROPIN_PRESENT" -eq 1 || return 1
  test "${#PREVIOUS_LEGACY_SCHEDULER_DROPINS[@]}" -eq 0 || return 1
  cmp --silent "$PREVIOUS_SCHEDULER_DROPIN" \
    "$PREPARED_SCHEDULER_DROPIN" || return 1
  controlled_guard_assert_file "$SCHEDULER_UNIT" 644 || return 1
  cmp --silent "$SCHEDULER_UNIT" "$PREPARED_SCHEDULER_DROPIN" || return 1
  for main_dropin_path in "${LEGACY_SCHEDULER_OVERRIDE_DROPINS[@]}"; do
    test ! -e "$main_dropin_path" || return 1
    test ! -L "$main_dropin_path" || return 1
  done
  assert_database_writer_guard_dropins_loaded || return 1
  main_dropin_paths="$(systemctl show "$MAIN_SERVICE" \
    --property=DropInPaths --value)" || return 1
  case " $main_dropin_paths " in
    *" $MAIN_RELEASE_DROPIN "*) ;;
    *) return 1 ;;
  esac
  for main_dropin_path in $main_dropin_paths; do
    case "$main_dropin_path" in
      "$MAIN_RELEASE_DROPIN"|"$MAIN_LIMITS_DROPIN"|\
      "$MAIN_MARKET_RADAR_DROPIN"|"$MAIN_SERVICE_USER_DROPIN"|\
      "$MAIN_DATABASE_WRITER_GUARD_DROPIN") ;;
      *) return 1 ;;
    esac
  done
  scheduler_dropin_paths="$(systemctl show probiga-scheduler \
    --property=DropInPaths --value)" || return 1
  expected_scheduler_dropin_paths="$SCHEDULER_DATABASE_WRITER_GUARD_DROPIN"
  if sudo test -f "$SCHEDULER_LIMITS_DROPIN"; then
    expected_scheduler_dropin_paths="$expected_scheduler_dropin_paths $SCHEDULER_LIMITS_DROPIN"
  fi
  expected_scheduler_dropin_paths="$expected_scheduler_dropin_paths $SCHEDULER_RESOURCE_DROPIN"
  test "$scheduler_dropin_paths" = "$expected_scheduler_dropin_paths" || \
    return 1
  cmp --silent "$SCHEDULER_RESOURCE_DROPIN" "$PREPARED_SCHEDULER_RESOURCES" || return 1
  assert_scheduler_resources || return 1
  assert_prepared_runtime_units_still_current || return 1
  test "$PREVIOUS_MAIN_ACTIVE_STATE" = active || return 1
  test "$(systemctl show -p ActiveState --value "$MAIN_SERVICE")" = \
    "$PREVIOUS_MAIN_ACTIVE_STATE" || return 1
  test "$(systemctl show -p UnitFileState --value "$MAIN_SERVICE")" = \
    "$PREVIOUS_MAIN_UNIT_FILE_STATE" || return 1
  test "$(systemctl show -p ActiveState --value probiga-scheduler)" = active || \
    return 1
  test "$(systemctl show -p UnitFileState --value probiga-scheduler)" = \
    enabled || return 1
  main_pid="$(systemctl show -p MainPID --value "$MAIN_SERVICE")" || return 1
  scheduler_pid="$(systemctl show -p MainPID --value probiga-scheduler)" || \
    return 1
  case "$main_pid:$scheduler_pid" in
    *[!0-9:]*|0:*|*:0|:*|*:) return 1 ;;
  esac
  for expected_value in "${expected_env[@]}"; do
    grep -zFx -- "$expected_value" "/proc/$main_pid/environ" >/dev/null || \
      return 1
    grep -zFx -- "$expected_value" "/proc/$scheduler_pid/environ" \
      >/dev/null || return 1
  done
  grep -zFx -- 'PROBIGA_SCHEDULER_EXECUTOR_ROLE=linux_standalone' \
    "/proc/$scheduler_pid/environ" >/dev/null || return 1
  grep -zFx -- "PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
    "/proc/$main_pid/environ" >/dev/null || return 1
  mapfile -d '' -t main_cmdline < "/proc/$main_pid/cmdline" || return 1
  test "${#main_cmdline[@]}" -ge 7 || return 1
  test "${main_cmdline[0]}" = \
    "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" || return 1
  test "${main_cmdline[1]}" = -P || return 1
  test "${main_cmdline[2]}" = -m || return 1
  test "${main_cmdline[3]}" = uvicorn || return 1
  test "${main_cmdline[4]}" = server.api.main:app || return 1
  test "${main_cmdline[5]}" = --app-dir || return 1
  test "${main_cmdline[6]}" = "$PREPARED_CODE_ROOT" || return 1
  mapfile -d '' -t scheduler_cmdline < "/proc/$scheduler_pid/cmdline" || \
    return 1
  test "${#scheduler_cmdline[@]}" -ge 3 || return 1
  test "${scheduler_cmdline[0]}" = \
    "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" || return 1
  test "${scheduler_cmdline[1]}" = -P || return 1
  test "${scheduler_cmdline[2]}" = \
    "$PREPARED_CODE_ROOT/tools/run_scheduler_daemon.py" || return 1
  curl --fail --silent --show-error --retry 3 --retry-all-errors \
    --retry-delay 1 --retry-connrefused \
    http://127.0.0.1/api/health >/dev/null || return 1
  curl --fail --silent --show-error --retry 3 --retry-all-errors \
    --retry-delay 1 --retry-connrefused \
    http://127.0.0.1/api/health/runtime >/dev/null || return 1
  assert_nginx_static_matches_checkout "$PREPARED_CODE_ROOT" || return 1
  if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
    test "$PREVIOUS_AI_WORKER_DROPIN_PRESENT" -eq 1 || return 1
    cmp --silent "$PREVIOUS_AI_WORKER_DROPIN" \
      "$PREPARED_AI_WORKER_DROPIN" || return 1
    controlled_guard_assert_file "$AI_WORKER_DROPIN" 644 || return 1
    cmp --silent "$AI_WORKER_DROPIN" "$PREPARED_AI_WORKER_DROPIN" || \
      return 1
    assert_ai_worker_runtime "$EXPECTED_SHA" \
      "$RELEASE_VENV_ROOT/$EXPECTED_SHA" "$PREPARED_CODE_ROOT" || return 1
    assert_ai_worker_previous_state_restored || return 1
  else
    test "$PREVIOUS_AI_WORKER_DROPIN_PRESENT" -eq 0 || return 1
    test -z "$PREPARED_AI_WORKER_DROPIN" || return 1
  fi
  if [ "${RELEASE_DATA_VALIDATION_BLOCKING:-1}" -eq 1 ]; then
    run_prepared_python_tool \
      "$PREPARED_CODE_ROOT/tools/check_strategy_governance_health.py" \
      --compact --expected-build-sha "$EXPECTED_SHA" \
      --expected-scheduler-pid "$scheduler_pid" || return 1
  else
    echo "Post-start market-data validation skipped for code release" >&2
  fi
  assert_scheduler_triggers_quiescent || return 1
  assert_nginx_static_matches_checkout "$PREPARED_CODE_ROOT" || return 1
  assert_prepared_runtime_units_still_current || return 1
  test "$(systemctl show -p MainPID --value "$MAIN_SERVICE")" = \
    "$main_pid" || return 1
  test "$(systemctl show -p MainPID --value probiga-scheduler)" = \
    "$scheduler_pid" || return 1
  test "$(systemctl show -p ActiveState --value "$MAIN_SERVICE")" = active || \
    return 1
  test "$(systemctl show -p ActiveState --value probiga-scheduler)" = active || \
    return 1
  return 0
}
prepared_request_is_already_active() {
  finalized_receipt_matches_current_v2_request || return 1
  prepared_active_runtime_matches_current_request || return 1
  return 0
}
finalize_preserved_no_receipt_request() {
  local qmt_activation_output
  test "$DEPLOY_OPERATION" = deploy || return 1
  test "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 || return 1
  test "$V2_FORWARD_PRESERVED_NO_RECEIPT_SHA" = "$EXPECTED_SHA" || \
    return 1
  controlled_v2_assert_preserved_no_receipt_transaction "$EXPECTED_SHA" || \
    return 1
  prepared_active_runtime_matches_current_request || return 1
  ACTIVE_INPUT_LOCK_SHA256="$EXPECTED_INPUT_LOCK_SHA256"
  ACTIVE_RESOLVED_FREEZE_SHA256="$EXPECTED_RESOLVED_FREEZE_SHA256"
  ACTIVE_ADATA_SHA="$EXPECTED_ADATA_SHA"
  ACTIVE_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256"
  CUTOVER_STEP=resume_preserved_no_receipt_transaction
  activation_snapshot_set_phase "$EXPECTED_SHA" runtime-units-installed || \
    return 1
  CUTOVER_STEP=persist_deployed_receipt_pending
  persist_deployed_receipt_pending || return 1
  CUTOVER_STEP=finalize_activation_journal
  controlled_guard_finalize_successful_activation "$EXPECTED_SHA" \
    "$V2_FORWARD_PRESERVED_MAIN_RECORD" \
    "$V2_FORWARD_PRESERVED_SCHEDULER_RECORD" \
    "$V2_FORWARD_PRESERVED_AI_SERVICE_RECORD" \
    "$V2_FORWARD_PRESERVED_AI_TIMER_RECORD" || return 1
  CUTOVER_STEP=write_verified_activation_receipt
  publish_deployed_receipt_pending "$EXPECTED_SHA" || return 1
  if [ "${RELEASE_SCOPE:-COORDINATED}" = COORDINATED ]; then
    CUTOVER_STEP=grant_qmt_windows_edge_activation
    qmt_activation_output="$(controlled_guard_run_qmt_activation_tool \
      "$PREPARED_CODE_ROOT" "$RELEASE_VENV_ROOT/$EXPECTED_SHA" \
      "$EXPECTED_SHA" --activation-grant-latest)" || return 1
    printf '%s\n' "$qmt_activation_output"
    printf '%s' "$qmt_activation_output" | \
      controlled_guard_validate_qmt_activation_json \
        "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" "$EXPECTED_SHA" \
        activation-grant-latest || return 1
  else
    CUTOVER_STEP=preserve_qmt_windows_edge_activation
    echo "QMT Windows edge activation grant skipped for Linux-scope release" >&2
  fi
  DEPLOY_SUCCEEDED=1
  trap '' TERM INT HUP
  CUTOVER_STEP=remove_finalized_activation_journal
  activation_snapshot_remove_finalized_before_deploy || return 1
  return 0
}
install_prepared_dropins() {
  activation_snapshot_set_phase "$EXPECTED_SHA" runtime-units-installing || \
    return 1
  test -s "$PREPARED_MAIN_DROPIN" || return 1
  sudo install -d -o root -g root -m 0755 \
    "$(dirname "$MAIN_RELEASE_DROPIN")" || return 1
  for legacy_main_dropin in "${LEGACY_MAIN_OVERRIDE_DROPINS[@]}"; do
    sudo rm -f "$legacy_main_dropin" || return 1
  done
  sudo install -o root -g root -m 0644 "$PREPARED_MAIN_DROPIN" \
    "$MAIN_RELEASE_DROPIN" || return 1
  test -s "$PREPARED_SCHEDULER_DROPIN" || return 1
  sudo install -d -o root -g root -m 0755 \
    "$(dirname "$SCHEDULER_UNIT")" || return 1
  SCHEDULER_UNIT_TOUCHED=1
  sudo install -o root -g root -m 0644 "$PREPARED_SCHEDULER_DROPIN" \
    "$SCHEDULER_UNIT" || return 1
  for legacy_scheduler_dropin in "${LEGACY_SCHEDULER_OVERRIDE_DROPINS[@]}"; do
    sudo rm -f "$legacy_scheduler_dropin" || return 1
  done
  sudo install -d -o root -g root -m 0755 "$(dirname "$SCHEDULER_RESOURCE_DROPIN")" || return 1
  sudo install -o root -g root -m 0644 "$PREPARED_SCHEDULER_RESOURCES" \
    "$SCHEDULER_RESOURCE_DROPIN" || return 1
  if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
    test -s "$PREPARED_AI_WORKER_DROPIN" || return 1
    sudo install -d -o root -g root -m 0755 \
      "$(dirname "$AI_WORKER_DROPIN")" || return 1
    sudo install -o root -g root -m 0644 "$PREPARED_AI_WORKER_DROPIN" \
      "$AI_WORKER_DROPIN" || return 1
  fi
  sync -f /etc/systemd/system || return 1
  return 0
}
run_prepared_python_tool() {
  (
    cd "$PREPARED_CODE_ROOT" || return 1
    local -a tool_deadline=()
    if [ "${1:-}" = "$PREPARED_CODE_ROOT/tools/add_qmt_announcement_task.py" ] && \
      [ "${2:-}" = --restore-enabled-policy ]; then
      tool_deadline=(/usr/bin/timeout --signal=TERM --kill-after=5s 90s)
    fi
    "${tool_deadline[@]}" sudo -u "$SERVICE_USER" /usr/bin/env -i \
      PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      GIT_OPTIONAL_LOCKS=0 \
      PYTHONDONTWRITEBYTECODE=1 \
      PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production \
      PROBIGA_STRATEGY_GOVERNANCE_MODE="$STRATEGY_GOVERNANCE_MODE" \
      QMT_ANNOUNCEMENT_CHECKPOINT_DIR="$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" \
      PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
      PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$EXPECTED_SHA/component-release.json" \
      PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
      PROBIGA_EXPECTED_ADATA_SHA="$EXPECTED_ADATA_SHA" \
      PROBIGA_EXPECTED_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256" \
      PROBIGA_ADATA_SOURCE_DIR="$ADATA_SOURCE" \
      PROBIGA_CODE_ROOT="$PREPARED_CODE_ROOT" \
      PROBIGA_RELEASE_TREE_SHA256="$EXPECTED_RELEASE_TREE_SHA256" \
      PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
      "PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
      "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P "$@"
  )
}
run_prepared_scheduler_tool() {
  local executor_role="$1"
  shift
  case "$executor_role" in
    linux_provider|linux_standalone) ;;
    *) return 2 ;;
  esac
  (
    cd "$PREPARED_CODE_ROOT" || return 1
    sudo -u "$SERVICE_USER" /usr/bin/env -i \
      PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      GIT_OPTIONAL_LOCKS=0 \
      PYTHONDONTWRITEBYTECODE=1 \
      PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production \
      PROBIGA_STRATEGY_GOVERNANCE_MODE="$STRATEGY_GOVERNANCE_MODE" \
      PROBIGA_SCHEDULER_EXECUTOR_ROLE="$executor_role" \
      QMT_ANNOUNCEMENT_CHECKPOINT_DIR="$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" \
      PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
      PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$EXPECTED_SHA/component-release.json" \
      PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
      PROBIGA_EXPECTED_ADATA_SHA="$EXPECTED_ADATA_SHA" \
      PROBIGA_EXPECTED_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256" \
      PROBIGA_ADATA_SOURCE_DIR="$ADATA_SOURCE" \
      PROBIGA_CODE_ROOT="$PREPARED_CODE_ROOT" \
      PROBIGA_RELEASE_TREE_SHA256="$EXPECTED_RELEASE_TREE_SHA256" \
      PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
      "PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
      "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P "$@"
  )
}
start_release_data_readiness_observer() {
  # This observer is intentionally outside the activation transaction.  It
  # may take hours for both scheduler hosts to produce exact-build evidence,
  # so enqueue a hardened transient service and never make code rollback wait
  # for data completion.
  local parent_root=/var/lib/probiga
  local protected_env=/opt/ProBigA/.env
  local service_group
  local status_file
  local unit_name
  local observer_entrypoint
  local observer_python
  test "${DEPLOY_SUCCEEDED:-0}" -eq 1 || return 1
  [[ "$EXPECTED_SHA" =~ ^[0-9a-f]{40}$ ]] || return 1
  test "$PREPARED_CODE_ROOT" = "$CODE_RELEASE_ROOT/$EXPECTED_SHA" || return 1
  service_group="$(id -gn "$SERVICE_USER")" || return 1
  test -n "$service_group" || return 1
  status_file="$RELEASE_DATA_READINESS_STATUS_ROOT/$EXPECTED_SHA.json"
  unit_name="probiga-release-data-readiness-$EXPECTED_SHA.service"
  observer_entrypoint="$PREPARED_CODE_ROOT/tools/wait_release_data_readiness.py"
  observer_python="$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python"

  test -d "$parent_root" || return 1
  test ! -L "$parent_root" || return 1
  test "$(readlink -f -- "$parent_root")" = "$parent_root" || return 1
  test "$(stat -c '%U:%G' -- "$parent_root")" = root:root || return 1
  test "$(stat -c '%a' -- "$parent_root")" = 755 || return 1
  if [ -e "$RELEASE_DATA_READINESS_STATUS_ROOT" ] || \
    [ -L "$RELEASE_DATA_READINESS_STATUS_ROOT" ]; then
    test -d "$RELEASE_DATA_READINESS_STATUS_ROOT" || return 1
    test ! -L "$RELEASE_DATA_READINESS_STATUS_ROOT" || return 1
    test "$(readlink -f -- "$RELEASE_DATA_READINESS_STATUS_ROOT")" = \
      "$RELEASE_DATA_READINESS_STATUS_ROOT" || return 1
    test "$(stat -c '%U:%G' -- \
      "$RELEASE_DATA_READINESS_STATUS_ROOT")" = root:root || return 1
    test "$(stat -c '%a' -- \
      "$RELEASE_DATA_READINESS_STATUS_ROOT")" = 755 || return 1
  else
    install -d -o root -g root -m 0755 \
      "$RELEASE_DATA_READINESS_STATUS_ROOT" || return 1
  fi

  # The immutable checkout has no .env.  Prove that the existing production
  # secret file is readable only through the service group; it is loaded by
  # the observer process and is never copied into an argument, unit property,
  # public receipt, or deploy-user output.
  test -d /opt/ProBigA || return 1
  test ! -L /opt/ProBigA || return 1
  test "$(readlink -f -- /opt/ProBigA)" = /opt/ProBigA || return 1
  test "$(stat -c '%U:%G' -- /opt/ProBigA)" = root:root || return 1
  test "$(stat -c '%a' -- /opt/ProBigA)" = 755 || return 1
  test -f "$protected_env" || return 1
  test ! -L "$protected_env" || return 1
  test "$(stat -c '%U:%G' -- "$protected_env")" = \
    "root:$service_group" || return 1
  test "$(stat -c '%a' -- "$protected_env")" = 640 || return 1
  test "$(stat -c '%h' -- "$protected_env")" = 1 || return 1
  sudo -u "$SERVICE_USER" test -r "$protected_env" || return 1

  test -f "$observer_entrypoint" || return 1
  test ! -L "$observer_entrypoint" || return 1
  test "$(stat -c '%U:%G' -- "$observer_entrypoint")" = root:root || return 1
  sudo -u "$SERVICE_USER" test ! -w "$observer_entrypoint" || return 1
  test -x "$observer_python" || return 1
  test -x /usr/bin/systemd-run || return 1
  test -x /usr/bin/flock || return 1

  if [ -e "$status_file" ] || [ -L "$status_file" ]; then
    test -f "$status_file" || return 1
    test ! -L "$status_file" || return 1
    test "$(stat -c '%U:%G' -- "$status_file")" = \
      "$SERVICE_USER:$service_group" || return 1
    test "$(stat -c '%a' -- "$status_file")" = 644 || return 1
    test "$(stat -c '%h' -- "$status_file")" = 1 || return 1
  else
    install -o "$SERVICE_USER" -g "$service_group" -m 0644 \
      /dev/null "$status_file" || return 1
  fi

  # An idempotent same-build deployment may find the exact observer still
  # active.  Reuse it only after proving its service identity and immutable
  # entrypoint; otherwise a completed --collect unit is recreated below.
  if systemctl is-active --quiet "$unit_name"; then
    test "$(systemctl show -p User --value "$unit_name")" = \
      "$SERVICE_USER" || return 1
    systemctl show -p ExecStart --value "$unit_name" | \
      grep -F -- "$observer_python" >/dev/null || return 1
    systemctl show -p ExecStart --value "$unit_name" | \
      grep -F -- "$observer_entrypoint" >/dev/null || return 1
    systemctl show -p ExecStart --value "$unit_name" | \
      grep -F -- "$EXPECTED_SHA" >/dev/null || return 1
    return 0
  fi

  truncate -s 0 -- "$status_file" || return 1
  sync -f "$status_file" || return 1
  sync -f "$RELEASE_DATA_READINESS_STATUS_ROOT" || return 1

  /usr/bin/systemd-run \
    --unit="$unit_name" \
    --description="ProBigA exact-build release data readiness observer" \
    --quiet --no-block --collect --service-type=exec \
    --uid="$SERVICE_USER" --gid="$service_group" \
    --working-directory="$PREPARED_CODE_ROOT" \
    --property=Restart=always \
    --property=RestartSec=300 \
    --property='RestartPreventExitStatus=3 4' \
    --property=StartLimitIntervalSec=0 \
    --property=RuntimeMaxSec=21900 \
    --property=TimeoutStopSec=30 \
    --property=KillMode=mixed \
    --property=ProtectSystem=strict \
    --property="ReadWritePaths=$status_file" \
    --property="ReadOnlyPaths=$protected_env" \
    --property=ProtectHome=true \
    --property=NoNewPrivileges=true \
    --property=PrivateTmp=true \
    --property=PrivateDevices=true \
    --property=ProtectKernelTunables=true \
    --property=ProtectKernelModules=true \
    --property=ProtectKernelLogs=true \
    --property=ProtectControlGroups=true \
    --property=ProtectClock=true \
    --property=RestrictRealtime=true \
    --property=RestrictSUIDSGID=true \
    --property=LockPersonality=true \
    --property=CapabilityBoundingSet= \
    --property=AmbientCapabilities= \
    --property='RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6' \
    --property=UMask=0077 \
    --property=Nice=10 \
    --property=IOSchedulingClass=idle \
    /usr/bin/env -i \
      PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      PYTHONDONTWRITEBYTECODE=1 \
      PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production \
      PROBIGA_STRATEGY_GOVERNANCE_MODE="$STRATEGY_GOVERNANCE_MODE" \
      QMT_ANNOUNCEMENT_CHECKPOINT_DIR="$QMT_ANNOUNCEMENT_CHECKPOINT_ROOT" \
      PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
      PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$EXPECTED_SHA/component-release.json" \
      PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
      PROBIGA_EXPECTED_ADATA_SHA="$EXPECTED_ADATA_SHA" \
      PROBIGA_EXPECTED_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256" \
      PROBIGA_ADATA_SOURCE_DIR="$ADATA_SOURCE" \
      PROBIGA_CODE_ROOT="$PREPARED_CODE_ROOT" \
      PROBIGA_RELEASE_TREE_SHA256="$EXPECTED_RELEASE_TREE_SHA256" \
      PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
      "PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
      "$observer_python" -P "$observer_entrypoint" \
        --local-runtime \
        --expected-build-sha "$EXPECTED_SHA" \
        --timeout-seconds 21600 \
        --poll-seconds 60 \
        --status-file "$status_file" || return 1
  return 0
}
prepared_governance_snapshot() {
  local action="$1"
  local entrypoint="$PREPARED_CODE_ROOT/tools/add_strategy_governance_task.py"
  local snapshot="$2"
  case "$action" in
    restore|verify) ;;
    *)
      echo "prepared_governance_snapshot invalid_action" >&2
      return 1
      ;;
  esac
  if [ "$PREPARED_CODE_ROOT" != "$CODE_RELEASE_ROOT/$EXPECTED_SHA" ]; then
    echo "prepared_governance_snapshot invalid_code_root" >&2
    return 1
  fi
  if [ ! -d "$PREPARED_CODE_ROOT" ] || [ -L "$PREPARED_CODE_ROOT" ]; then
    echo "prepared_governance_snapshot invalid_code_tree" >&2
    return 1
  fi
  if [ ! -f "$entrypoint" ] || [ -L "$entrypoint" ]; then
    echo "prepared_governance_snapshot invalid_entrypoint" >&2
    return 1
  fi
  if [ "$(stat -c '%U:%G' "$entrypoint")" != root:root ]; then
    echo "prepared_governance_snapshot invalid_entrypoint_owner" >&2
    return 1
  fi
  if ! sudo -u "$SERVICE_USER" test ! -w "$entrypoint"; then
    echo "prepared_governance_snapshot entrypoint_write_check_failed" >&2
    return 1
  fi
  case "$snapshot" in
    "$GOVERNANCE_TASK_OLD_SOURCE")
      if [ "$action" != verify ]; then
        echo "prepared_governance_snapshot source_restore_rejected" >&2
        return 1
      fi
      ;;
    "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT")
      if ! controlled_guard_assert_file \
        "$ACTIVATION_GOVERNANCE_OLD_SHA" 600 || \
        [ "$(<"$ACTIVATION_GOVERNANCE_OLD_SHA")" != \
          "$(sha256sum "$snapshot" | cut -d' ' -f1)" ]; then
        echo "prepared_governance_snapshot invalid_old_seal" >&2
        return 1
      fi
      ;;
    "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT")
      if [ "$action" != verify ]; then
        echo "prepared_governance_snapshot new_restore_rejected" >&2
        return 1
      fi
      if ! activation_snapshot_validate_governance_new; then
        echo "prepared_governance_snapshot invalid_new_seal" >&2
        return 1
      fi
      ;;
    *)
      echo "prepared_governance_snapshot invalid_snapshot" >&2
      return 1
      ;;
  esac
  if ! controlled_guard_assert_file "$snapshot" 600 || \
    [ ! -s "$snapshot" ]; then
    echo "prepared_governance_snapshot invalid_snapshot_file" >&2
    return 1
  fi
  if ! run_prepared_python_tool "$entrypoint" \
    "--${action}-snapshot" - < "$snapshot"; then
    echo "prepared_governance_snapshot ${action}_failed" >&2
    return 1
  fi
  return 0
}
prepared_qmt_announcement_snapshot() {
  local action="$1"
  local entrypoint="$PREPARED_CODE_ROOT/tools/add_qmt_announcement_task.py"
  local snapshot="$2"
  local mode="--${action}-snapshot"
  case "$action" in
    restore|verify) ;;
    restore-enabled-policy) mode=--restore-enabled-policy ;;
    *) echo "prepared_qmt_announcement_snapshot invalid_action" >&2; return 1 ;;
  esac
  if [ "$PREPARED_CODE_ROOT" != "$CODE_RELEASE_ROOT/$EXPECTED_SHA" ] || \
    [ ! -d "$PREPARED_CODE_ROOT" ] || [ -L "$PREPARED_CODE_ROOT" ]; then
    echo "prepared_qmt_announcement_snapshot invalid_code_root" >&2
    return 1
  fi
  if [ ! -f "$entrypoint" ] || [ -L "$entrypoint" ] || \
    [ "$(stat -c '%U:%G' "$entrypoint")" != root:root ] || \
    ! sudo -u "$SERVICE_USER" test ! -w "$entrypoint"; then
    echo "prepared_qmt_announcement_snapshot invalid_entrypoint" >&2
    return 1
  fi
  case "$snapshot" in
    "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE")
      test "$action" = verify || return 1
      ;;
    "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT")
      controlled_guard_assert_file \
        "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA" 600 || return 1
      test "$(<"$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SHA")" = \
        "$(sha256sum "$snapshot" | cut -d' ' -f1)" || return 1
      ;;
    "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT")
      test "$action" = verify || return 1
      activation_snapshot_validate_governance_new || return 1
      ;;
    *) echo "prepared_qmt_announcement_snapshot invalid_snapshot" >&2; return 1 ;;
  esac
  controlled_guard_assert_file "$snapshot" 600 || return 1
  test -s "$snapshot" || return 1
  run_prepared_python_tool "$entrypoint" \
    "$mode" - < "$snapshot" || return 1
  return 0
}
prepared_restore_and_verify_governance_snapshot() {
  # OLD snapshots predate additive scheduler columns.  The authenticated
  # incoming-release recovery helper compares and restores only their sealed
  # projection, so it remains valid after the fenced schema expansion.
  test "$1" = "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" || return 1
  controlled_guard_restore_and_verify_governance_snapshot "$EXPECTED_SHA" \
    "$1"
}
prepared_v2_rollback_release_database_guard() {
  local ai_service_record
  local ai_timer_record
  local main_record
  local old_runtime_sha
  local scheduler_record
  test "$DEPLOY_OPERATION" = deploy || return 1
  test "$DEPLOY_ARTIFACT_MODE" = ci-resolved-freeze-v1 || return 1
  test "$EXTERNAL_WRITER_BLOCKED" -eq 0 || return 1
  test "$DATABASE_GUARD_MIGRATION_UNVERIFIED" -eq 1 || return 1
  test "$DATABASE_WRITER_GUARD_PERSISTED" -eq 1 || return 1
  test "$DATABASE_WRITER_RESTORE_PERSISTED" -eq 1 || return 1
  old_runtime_sha="$(activation_snapshot_old_release "$EXPECTED_SHA")" || \
    return 1
  test "$old_runtime_sha" = "$PREVIOUS_RELEASE_REVISION" || return 1
  read -r main_record scheduler_record ai_service_record ai_timer_record \
    < <(database_writer_guard_inventory) || return 1
  controlled_guard_assert_restore_file "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  controlled_guard_assert_boundary "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  activation_snapshot_restore_old_set "$EXPECTED_SHA" || return 1
  systemctl daemon-reload || return 1
  activation_snapshot_assert_old_set "$EXPECTED_SHA" || return 1
  controlled_guard_assert_boundary "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  controlled_guard_governance_contract_snapshot verify "$EXPECTED_SHA" \
    "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" rollback-governance || return 1
  controlled_guard_governance_contract_snapshot verify "$EXPECTED_SHA" \
    "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" rollback-qmt || return 1
  controlled_guard_capture_current_governance_snapshot "$EXPECTED_SHA" \
    "$old_runtime_sha" || return 1
  assert_scheduler_triggers_quiescent || return 1
  controlled_guard_cleanup "$EXPECTED_SHA" "$main_record" \
    "$scheduler_record" "$ai_service_record" "$ai_timer_record" || return 1
  return 0
}
run_prepared_database_migration_tool() {
  local entrypoint="$1"
  shift
  local -a native_deadline=()
  test "$entrypoint" = \
    "$PREPARED_CODE_ROOT/tools/prepare_strategy_governance_schema.py"
  test -f "$entrypoint"
  test "$(stat -c '%U' "$entrypoint")" = root
  sudo -u "$SERVICE_USER" test ! -w "$entrypoint"
  if [ "$#" -eq 2 ] && \
    [ "$1" = --phase ] && [ "$2" = preflight ]; then
    :
  elif [ "$#" -eq 2 ] && \
    [ "$1" = --phase ] && [ "$2" = recover ]; then
    :
  elif [ "$#" -eq 3 ] && \
    [ "$1" = --phase ] && \
    { [ "$2" = cutover ] || [ "$2" = resume ] || [ "$2" = native-replay ]; } && \
    [ "$3" = --writers-fenced ]; then
    :
  else
    echo "database migration runner rejected non-allowlisted arguments" >&2
    return 2
  fi
  if [ "$#" -eq 3 ] && [ "$2" = native-replay ]; then
    native_deadline=(/usr/bin/timeout --signal=TERM --kill-after=10s 1800s)
  fi
  (
    cd "$PREPARED_CODE_ROOT"
    "${native_deadline[@]}" /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin \
      GIT_OPTIONAL_LOCKS=0 \
      PYTHONDONTWRITEBYTECODE=1 \
      PYTHONSAFEPATH=1 \
      PROBIGA_DEPLOYMENT_MODE=production \
      PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
      PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$EXPECTED_SHA/component-release.json" \
      PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
      PROBIGA_PREVIOUS_GIT_SHA="$PREVIOUS_CONTRACT_SHA" \
      PROBIGA_EXPECTED_ADATA_SHA="$EXPECTED_ADATA_SHA" \
      PROBIGA_EXPECTED_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256" \
      PROBIGA_ADATA_SOURCE_DIR="$ADATA_SOURCE" \
      PROBIGA_CODE_ROOT="$PREPARED_CODE_ROOT" \
      PROBIGA_RELEASE_TREE_SHA256="$EXPECTED_RELEASE_TREE_SHA256" \
      PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
      "PYTHONPATH=$PREPARED_CODE_ROOT" \
      "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P \
      "$entrypoint" "$@"
  )
}
validate_initial_database_schema_preflight_json() {
  local python_bin="$1"
  local tool_status="$2"
  "$python_bin" -I -c \
    '
import json
import re
import sys

if (
    len(sys.argv) != 2
    or re.fullmatch(r"(?:0|[1-9][0-9]{0,2})", sys.argv[1]) is None
):
    raise SystemExit(2)
tool_status = int(sys.argv[1])
if tool_status > 255:
    raise SystemExit(2)

def strict_object(pairs):
    result = dict()
    for key, value in pairs:
        if key in result:
            raise SystemExit(2)
        result[key] = value
    return result

def emit_canonical(value):
    json.dump(
        value,
        sys.stdout,
        ensure_ascii=True,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    )

payload = json.load(sys.stdin, object_pairs_hook=strict_object)
blocked_stage_reason_codes = dict((
    ("project_environment", "PREFLIGHT_PROJECT_ENVIRONMENT_BLOCKED"),
    ("database_boundary", "PREFLIGHT_DATABASE_BOUNDARY_BLOCKED"),
    ("database_root_execution", "PREFLIGHT_DATABASE_ROOT_EXECUTION_BLOCKED"),
    ("database_admin_credential", "PREFLIGHT_DATABASE_ADMIN_CREDENTIAL_BLOCKED"),
    (
        "database_migrator_credential",
        "PREFLIGHT_DATABASE_MIGRATOR_CREDENTIAL_BLOCKED",
    ),
    (
        "database_credential_separation",
        "PREFLIGHT_DATABASE_CREDENTIAL_SEPARATION_BLOCKED",
    ),
    ("database_tls_ca", "PREFLIGHT_DATABASE_TLS_CA_BLOCKED"),
    (
        "database_engine_construction",
        "PREFLIGHT_DATABASE_ENGINE_CONSTRUCTION_BLOCKED",
    ),
    (
        "database_runtime_connection",
        "PREFLIGHT_DATABASE_RUNTIME_CONNECTION_BLOCKED",
    ),
    ("database_runtime_state", "PREFLIGHT_DATABASE_RUNTIME_STATE_BLOCKED"),
    (
        "database_admin_connection",
        "PREFLIGHT_DATABASE_ADMIN_CONNECTION_BLOCKED",
    ),
    ("database_admin_state", "PREFLIGHT_DATABASE_ADMIN_STATE_BLOCKED"),
    (
        "database_migrator_connection",
        "PREFLIGHT_DATABASE_MIGRATOR_CONNECTION_BLOCKED",
    ),
    ("database_migrator_state", "PREFLIGHT_DATABASE_MIGRATOR_STATE_BLOCKED"),
    (
        "database_duty_separation",
        "PREFLIGHT_DATABASE_DUTY_SEPARATION_BLOCKED",
    ),
    ("dependency_imports", "PREFLIGHT_DEPENDENCY_IMPORTS_BLOCKED"),
    (
        "runtime_identity_transport_boundary",
        "PREFLIGHT_RUNTIME_IDENTITY_TRANSPORT_BOUNDARY_BLOCKED",
    ),
    ("runtime_schema_bundle", "PREFLIGHT_RUNTIME_SCHEMA_BUNDLE_BLOCKED"),
    ("stock_dividend_schema", "PREFLIGHT_STOCK_DIVIDEND_SCHEMA_BLOCKED"),
    ("stock_dividend_task_identity", "PREFLIGHT_STOCK_DIVIDEND_TASK_IDENTITY_BLOCKED"),
    (
        "scheduler_runtime_schema",
        "PREFLIGHT_SCHEDULER_RUNTIME_SCHEMA_BLOCKED",
    ),
    (
        "scheduler_task_history_schema",
        "PREFLIGHT_SCHEDULER_TASK_HISTORY_SCHEMA_BLOCKED",
    ),
    (
        "direct_acquisition_progress_schema",
        "PREFLIGHT_DIRECT_ACQUISITION_PROGRESS_SCHEMA_BLOCKED",
    ),
    ("qmt_reference_schema", "PREFLIGHT_QMT_REFERENCE_SCHEMA_BLOCKED"),
    ("v3_migration_plan", "PREFLIGHT_V3_MIGRATION_PLAN_BLOCKED"),
    ("qmt_attestation_schema", "PREFLIGHT_QMT_ATTESTATION_SCHEMA_BLOCKED"),
    (
        "qmt_history_coverage_schema",
        "PREFLIGHT_QMT_HISTORY_COVERAGE_SCHEMA_BLOCKED",
    ),
    (
        "strategy_governance_schema",
        "PREFLIGHT_STRATEGY_GOVERNANCE_SCHEMA_BLOCKED",
    ),
    ("dynamic_shadow_schema", "PREFLIGHT_DYNAMIC_SHADOW_SCHEMA_BLOCKED"),
    ("pit_fact_schema", "PREFLIGHT_PIT_FACT_SCHEMA_BLOCKED"),
    (
        "release_trigger_contract",
        "PREFLIGHT_RELEASE_TRIGGER_CONTRACT_BLOCKED",
    ),
    ("unclassified", "PREFLIGHT_UNCLASSIFIED_BLOCKED"),
))
blocked_fields = frozenset((
    "status", "phase", "reason", "diagnostic_schema",
    "preflight_substage", "reason_code", "global_trust_changed",
    "trust_restoration_verified", "restore_primary_verified",
    "restore_secondary_verified", "restore_fresh_admin_verified",
    "runtime_trust_off_verified", "runtime_privileges_changed",
    "automatic_real_order_submission",
))
if isinstance(payload, dict) and payload.get("status") == "blocked":
    substage = payload.get("preflight_substage")
    blocked_ok = (
        set(payload) == blocked_fields
        and payload.get("phase") == "preflight"
        and payload.get("reason")
        == "database schema preparation failed closed"
        and payload.get("diagnostic_schema")
        == "probiga.strategy-governance-preflight-diagnostic.v1"
        and isinstance(substage, str)
        and payload.get("reason_code")
        == blocked_stage_reason_codes.get(substage)
        and all(
            type(payload.get(name)) is bool
            for name in (
                "global_trust_changed", "trust_restoration_verified",
                "restore_primary_verified", "restore_secondary_verified",
                "restore_fresh_admin_verified", "runtime_trust_off_verified",
                "runtime_privileges_changed",
                "automatic_real_order_submission",
            )
        )
        and payload.get("global_trust_changed") is False
        and payload.get("runtime_privileges_changed") is False
        and payload.get("automatic_real_order_submission") is False
    )
    if not blocked_ok or tool_status != 2:
        raise SystemExit(2)
    emit_canonical(payload)
    raise SystemExit(0)
bundle = (
    payload.get("runtime_schema_bundle")
    if isinstance(payload, dict) else None
)
governance_recovery = (
    payload.get("governance_cutover_recovery")
    if isinstance(payload, dict) else None
)
expected_planners = [
    "ai_bridge",
    "analysis_output",
    "recommended_run_history",
    "sim_trade",
    "qmt_catalog",
    "qmt_audit",
]
expected_bundle_hash = (
    "37b090f41b6cd53441f29677dffbfc8c49f5987831bf70f812ec4c32e8bbd292"
)
plans = bundle.get("recovery_plans") if isinstance(bundle, dict) else None
contracts = bundle.get("contracts") if isinstance(bundle, dict) else None
permission_summary = (
    payload.get("runtime_grant_summary")
    if isinstance(payload, dict) else None
)
validator_names = (
    bundle.get("validator_names") if isinstance(bundle, dict) else None
)
def valid_hash(value):
    return (
        isinstance(value, str)
        and re.fullmatch(r"[0-9a-f]{64}", value) is not None
    )

def recovery_hashes_exact(plan):
    if not isinstance(plan, dict) or not valid_hash(plan.get("plan_sha256")):
        return False
    canonical = plan["plan_sha256"]
    recovery_bundle = plan.get("recovery_bundle_sha256")
    atomic = plan.get("atomic_plan_sha256")
    if recovery_bundle is not None and (
        not valid_hash(recovery_bundle) or recovery_bundle != canonical
    ):
        return False
    if atomic is not None and (
        not valid_hash(atomic)
        or (recovery_bundle is None and atomic != canonical)
    ):
        return False
    return True

recognized_runtime_contract = (
    isinstance(payload, dict)
    and payload.get("permission_audit_status")
    == "SKIPPED_BY_USER_AUTHORIZATION"
    and payload.get("permission_audit_verified") is False
    and payload.get("runtime_privilege_boundary_verified") is False
    and payload.get("runtime_least_privilege_verified") is False
    and payload.get("runtime_legacy_ddl_compatibility") is False
    and payload.get("runtime_current_user")
    == "probiga_runtime@127.0.0.1"
    and payload.get("runtime_session_user")
    == "probiga_runtime@127.0.0.1"
    and payload.get("runtime_tls_verified") is True
    and payload.get("runtime_grant_count") is None
    and payload.get("runtime_grant_contract_hash") == ""
    and isinstance(permission_summary, dict)
    and set(permission_summary) == {
        "permission_audit_status", "permission_audit_verified",
        "runtime_grant_count", "runtime_grant_contract_hash",
    }  # permission_summary_keys
    and permission_summary.get("permission_audit_status")
    == payload.get("permission_audit_status")
    and permission_summary.get("permission_audit_verified")
    is payload.get("permission_audit_verified")
    and permission_summary.get("runtime_grant_count")
    is payload.get("runtime_grant_count")
    and permission_summary.get("runtime_grant_contract_hash")
    == payload.get("runtime_grant_contract_hash")
)
contracts_exact = (
    isinstance(validator_names, list)
    and validator_names == list(dict.fromkeys(validator_names))
    and isinstance(contracts, dict)
    and set(contracts) == set(validator_names)
    and bundle.get("validator_count") == 41
    and len(validator_names) == 41
    and bundle.get("contract_count") == len(contracts)
    and all(
        isinstance(item, dict)
        and item.get("status") in {"READY", "MIGRATION_REQUIRED"}
        and item.get("read_only") is True
        for item in contracts.values()
    )
)
recovery_exact = (
    isinstance(bundle, dict)
    and bundle.get("recovery_planner_count") == 6
    and bundle.get("recovery_planner_names") == expected_planners
    and bundle.get("recovery_plan_count") == 6
    and isinstance(plans, dict)
    and set(plans) == set(expected_planners)
    and all(
        isinstance(plans.get(name), dict)
        and plans[name].get("status") == "PLANNED"
        and plans[name].get("read_only") is True
        and plans[name].get("ready_for_privileged_apply") is True
        and recovery_hashes_exact(plans[name])
        for name in expected_planners
    )
    and bundle.get("recovery_ready_for_privileged_apply") is True
)
governance_recovery_exact = (
    isinstance(governance_recovery, dict)
    and governance_recovery.get("schema")
    == "probiga.strategy-governance-cutover-recovery.v1"
    and governance_recovery.get("status")
    in {"CUTOVER_READY", "RESUME_REQUIRED", "SEALED"}
    and governance_recovery.get("read_only") is True
    and type(governance_recovery.get("full_migration_marker_present"))
    is bool
    and type(governance_recovery.get("full_migration_marker_hash_verified"))
    is bool
    and type(governance_recovery.get("expected_trigger_count")) is int
    and type(governance_recovery.get("installed_trigger_count")) is int
    and type(governance_recovery.get("missing_trigger_count")) is int
    and governance_recovery["expected_trigger_count"] >= 0
    and governance_recovery["installed_trigger_count"] >= 0
    and governance_recovery["missing_trigger_count"] >= 0
    and governance_recovery["installed_trigger_count"]
    + governance_recovery["missing_trigger_count"]
    == governance_recovery["expected_trigger_count"]
    and governance_recovery.get("full_migration_marker_hash_verified")
    is governance_recovery.get("full_migration_marker_present")
    and type(governance_recovery.get("resume_required")) is bool
    and governance_recovery.get("resume_required")
    is (
        governance_recovery.get("full_migration_marker_hash_verified")
        and governance_recovery["missing_trigger_count"] > 0
    )
    and governance_recovery.get("status")
    == (
        "RESUME_REQUIRED"
        if governance_recovery.get("resume_required")
        else (
            "SEALED"
            if governance_recovery.get("full_migration_marker_hash_verified")
            else "CUTOVER_READY"
        )
    )
)
ok = (
    isinstance(payload, dict)
    and payload.get("status") == "ok"
    and payload.get("phase") == "preflight"
    and recognized_runtime_contract
    and payload.get("routine_inventory_audit_status")
    == "SKIPPED_BY_USER_AUTHORIZATION"
    and payload.get("runtime_self_definer_routine_count") is None
    and payload.get("migrator_self_definer_routine_count") is None
    and payload.get("runtime_definer_routine_count") is None
    and payload.get("runtime_definer_routine_inventory_verified") is False
    and payload.get("runtime_definer_routine_inventory_complete") is False
    and payload.get("runtime_definer_routine_inventory_authority") == ""
    and payload.get("runtime_definer_routine_inventory_schemas") == []
    and payload.get("runtime_privileges_changed") is False
    and payload.get("global_trust_changed") is False
    and payload.get("trust_restoration_verified") is True
    and payload.get("automatic_real_order_submission") is False
    and isinstance(bundle, dict)
    and bundle.get("schema")
    == "probiga.production-runtime-schema-bundle.v1"
    and bundle.get("contract_hash") == expected_bundle_hash
    and bundle.get("migration_count") == 38
    and bundle.get("seed_count") == 3
    and bundle.get("trigger_installation_policy")
    == "FROZEN_RELEASE_BROKER_ONLY"
    and bundle.get("broker_owned_trigger_migration_names") == [
        "qmt_stock_catalog_truth",
        "qmt_trade_calendar",
        "market_field_capture",
        "auxiliary_runtime",
    ]
    and bundle.get("read_only") is True
    and contracts_exact
    and recovery_exact
    and governance_recovery_exact
    and type(bundle.get("migration_required")) is bool
    and bundle.get("migration_required")
    is (
        any(item.get("status") != "READY" for item in contracts.values())
        or not bundle.get("recovery_ready_for_privileged_apply")
    )
)
if not ok or tool_status != 0:
    raise SystemExit(2)
emit_canonical(payload)
' "$tool_status"
}
run_database_boundary_bootstrap() {
  local action="$1"
  local entrypoint="$PREPARED_CODE_ROOT/deploy/production_db_boundary_bootstrap.py"
  case "$action" in
    prepare|commit|rollback|verify) ;;
    *) echo "database boundary bootstrap action is not allowlisted" >&2; return 2 ;;
  esac
  test -f "$entrypoint"
  test ! -L "$entrypoint"
  test "$(stat -c '%F' -- "$entrypoint")" = "regular file"
  test "$(stat -c '%U:%G' -- "$entrypoint")" = root:root
  test "$(stat -c '%h' -- "$entrypoint")" = 1
  test $((8#$(stat -c '%a' -- "$entrypoint") & 8#022)) -eq 0
  sudo -u "$SERVICE_USER" test ! -w "$entrypoint"
  sudo -u probiga-deploy test ! -w "$entrypoint"
  /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin \
    HOME=/root LANG=C.UTF-8 LC_ALL=C.UTF-8 \
    PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
    "$BOOTSTRAP_PYTHON" -I "$entrypoint" "$action"
}
run_initial_database_schema_preflight() {
  local output
  local validated_output
  local tool_status=0
  local validation_status=0
  case "$STRATEGY_GOVERNANCE_MODE" in
    DEFERRED_DB) ;;
    REQUIRED)
      CUTOVER_STEP=prepare_production_database_boundary
      run_database_boundary_bootstrap prepare
      ;;
    *)
      echo "initial database schema preflight mode is unsupported" >&2
      return 2
      ;;
  esac
  CUTOVER_STEP=preflight_strategy_governance_database_schema
  output="$(
    run_prepared_database_migration_tool \
      "$PREPARED_CODE_ROOT/tools/prepare_strategy_governance_schema.py" \
      --phase preflight
  )" || tool_status=$?
  validated_output="$(printf '%s' "$output" \
    | validate_initial_database_schema_preflight_json \
        "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" \
        "$tool_status")" || validation_status=$?
  test "$validation_status" -eq 0 || return "$validation_status"
  output="$validated_output"
  printf '%s\n' "$output"
  test "$tool_status" -eq 0 || return "$tool_status"
}
select_fenced_strategy_governance_schema_phase() {
  local output
  local selected_phase
  local validated_output
  local tool_status=0
  local validation_status=0
  output="$(
    run_prepared_database_migration_tool \
      "$PREPARED_CODE_ROOT/tools/prepare_strategy_governance_schema.py" \
      --phase preflight
  )" || tool_status=$?
  validated_output="$(printf '%s' "$output" \
    | validate_initial_database_schema_preflight_json \
        "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" \
        "$tool_status")" || validation_status=$?
  test "$validation_status" -eq 0 || return "$validation_status"
  output="$validated_output"
  printf '%s\n' "$output"
  test "$tool_status" -eq 0 || return "$tool_status"
  selected_phase="$(printf '%s' "$output" \
    | "$BOOTSTRAP_PYTHON" -I -c \
      'import json,sys; p=json.load(sys.stdin); r=p["governance_cutover_recovery"]; print("resume" if r["resume_required"] is True else "cutover")')"
  case "$selected_phase" in
    cutover|resume) ;;
    *)
      echo "fenced governance schema phase is invalid" >&2
      return 2
      ;;
  esac
  FENCED_STRATEGY_GOVERNANCE_SCHEMA_PHASE="$selected_phase"
}
assert_deferred_scheduler_process_cmdline() {
  local scheduler_pid="$1"
  local expected_sha="$2"
  local expected_code_root="$3"
  local -a scheduler_argv=()
  case "$scheduler_pid" in ''|0|*[!0-9]*) return 1 ;; esac
  [[ "$expected_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
  test "$expected_code_root" = "$CODE_RELEASE_ROOT/$expected_sha" || return 1
  mapfile -d '' -t scheduler_argv < "/proc/$scheduler_pid/cmdline" || return 1
  test "${#scheduler_argv[@]}" -eq 3 || return 1
  test "${scheduler_argv[0]}" = \
    "$RELEASE_VENV_ROOT/$expected_sha/bin/python" || return 1
  test "${scheduler_argv[1]}" = -P || return 1
  test "${scheduler_argv[2]}" = \
    "$expected_code_root/tools/run_scheduler_daemon.py" || return 1
}
capture_deferred_scheduler_identity() {
  local main_pid
  local scheduler_active_state
  local scheduler_unit_file_state
  local scheduler_pid
  local observed_expected_sha
  local observed_build_sha
  local observed_code_root
  test "$STRATEGY_GOVERNANCE_MODE" = DEFERRED_DB || return 1
  scheduler_active_state="$(systemctl show -p ActiveState --value \
    probiga-scheduler)" || return 1
  scheduler_unit_file_state="$(systemctl show -p UnitFileState --value \
    probiga-scheduler)" || return 1
  scheduler_pid="$(systemctl show -p MainPID --value probiga-scheduler)" || \
    return 1
  case "$scheduler_active_state:$scheduler_unit_file_state" in
    active:enabled)
      case "$scheduler_pid" in ''|0|*[!0-9]*) return 1 ;; esac
      observed_expected_sha="$(tr '\0' '\n' \
        < "/proc/$scheduler_pid/environ" | sed -n \
        's/^PROBIGA_EXPECTED_GIT_SHA=//p' | tail -n 1)"
      observed_build_sha="$(tr '\0' '\n' \
        < "/proc/$scheduler_pid/environ" | sed -n \
        's/^PROBIGA_BUILD_COMMIT_SHA=//p' | tail -n 1)"
      observed_code_root="$(tr '\0' '\n' \
        < "/proc/$scheduler_pid/environ" | sed -n \
        's/^PROBIGA_CODE_ROOT=//p' | tail -n 1)"
      [[ "$observed_expected_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
      test "$observed_expected_sha" != "0000000000000000000000000000000000000000" || \
        return 1
      test "$observed_build_sha" = "$observed_expected_sha" || return 1
      test "$observed_code_root" = \
        "$CODE_RELEASE_ROOT/$observed_expected_sha" || return 1
      assert_deferred_scheduler_process_cmdline "$scheduler_pid" \
        "$observed_expected_sha" "$observed_code_root" || return 1
      ;;
    inactive:disabled)
      test "$scheduler_pid" = 0 || return 1
      main_pid="$(systemctl show -p MainPID --value "$MAIN_SERVICE")" || \
        return 1
      case "$main_pid" in ''|0|*[!0-9]*) return 1 ;; esac
      observed_expected_sha="$(tr '\0' '\n' \
        < "/proc/$main_pid/environ" | sed -n \
        's/^PROBIGA_DEFERRED_SCHEDULER_EXPECTED_GIT_SHA=//p' | tail -n 1)"
      observed_code_root="$(tr '\0' '\n' \
        < "/proc/$main_pid/environ" | sed -n \
        's/^PROBIGA_DEFERRED_SCHEDULER_CODE_ROOT=//p' | tail -n 1)"
      [[ "$observed_expected_sha" =~ ^[0-9a-f]{40}$ ]] || return 1
      test "$observed_code_root" = \
        "$CODE_RELEASE_ROOT/$observed_expected_sha" || return 1
      ;;
    *) return 1 ;;
  esac
  # Retain the sealed prior auxiliary identity for rollback and AI-worker
  # attestation only.  During DEFERRED_DB no scheduler process may use it.
  DEFERRED_SCHEDULER_EXPECTED_SHA="$observed_expected_sha"
  DEFERRED_SCHEDULER_CODE_ROOT="$observed_code_root"
}
fence_deferred_release_writers() {
  local writer_fence_result
  test "$STRATEGY_GOVERNANCE_MODE" = DEFERRED_DB || return 1
  writer_fence_result="$(run_prepared_python_tool \
    "$PREPARED_CODE_ROOT/tools/add_trading_v3_tasks.py" \
    --deferred-release-fence-only)" || \
    return 1
  printf '%s\n' "$writer_fence_result"
  printf '%s' "$writer_fence_result" | "$BOOTSTRAP_PYTHON" -I -c \
    'import json,sys; p=json.load(sys.stdin); t=p.get("fenced_task_types") if isinstance(p,dict) else None; expected={"trading_v3_counterfactual_audit","trading_v3_continuous_calibration","trading_v3_close_decision","trading_v3_premarket_review"}; ok=isinstance(p,dict) and p.get("status")=="ok" and p.get("mode")=="deferred-release-fence-only" and p.get("writer_fence_active") is True and p.get("layer4_writers_enabled") is False and p.get("paper_buy_writers_enabled") is False and p.get("fenced_row_count")==4 and isinstance(t,list) and len(t)==4 and set(t)==expected and p.get("tasks")==[]; raise SystemExit(0 if ok else 2)'
}
assert_deferred_database_runtime() {
  local deferred_v3_endpoint
  local governance_response
  local health_response
  local admin_header
  local main_pid
  local scheduler_pid
  test "$STRATEGY_GOVERNANCE_MODE" = DEFERRED_DB || return 1
  systemctl is-active --quiet "$MAIN_SERVICE" || return 1
  test "$(systemctl show -p ActiveState --value probiga-scheduler)" = \
    inactive || return 1
  test "$(systemctl show -p UnitFileState --value probiga-scheduler)" = \
    disabled || return 1
  main_pid="$(systemctl show -p MainPID --value "$MAIN_SERVICE")" || return 1
  scheduler_pid="$(systemctl show -p MainPID --value probiga-scheduler)" || \
    return 1
  case "$main_pid" in ''|0|*[!0-9]*) return 1 ;; esac
  test "$scheduler_pid" = 0 || return 1
  grep -zFx -- "PROBIGA_EXPECTED_GIT_SHA=$EXPECTED_SHA" \
    "/proc/$main_pid/environ" >/dev/null || return 1
  grep -zFx -- "PROBIGA_CODE_ROOT=$PREPARED_CODE_ROOT" \
    "/proc/$main_pid/environ" >/dev/null || return 1
  grep -zFx -- 'PROBIGA_STRATEGY_GOVERNANCE_MODE=DEFERRED_DB' \
    "/proc/$main_pid/environ" >/dev/null || return 1
  grep -zFx -- 'PROBIGA_STRATEGY_GOVERNANCE_BASE_SCHEMA_READY=true' \
    "/proc/$main_pid/environ" >/dev/null || return 1
  grep -zFx -- \
    "PROBIGA_DEFERRED_SCHEDULER_EXPECTED_GIT_SHA=$DEFERRED_SCHEDULER_EXPECTED_SHA" \
    "/proc/$main_pid/environ" >/dev/null || return 1
  grep -zFx -- \
    "PROBIGA_DEFERRED_SCHEDULER_CODE_ROOT=$DEFERRED_SCHEDULER_CODE_ROOT" \
    "/proc/$main_pid/environ" >/dev/null || return 1
  health_response="$(mktemp)" || return 1
  governance_response="$(mktemp)" || {
    rm -f -- "$health_response"
    return 1
  }
  admin_header="$(mktemp)" || {
    rm -f -- "$health_response" "$governance_response"
    return 1
  }
  chown "$SERVICE_USER:$SERVICE_USER" "$admin_header" || {
    rm -f -- "$health_response" "$governance_response" "$admin_header"
    return 1
  }
  chmod 0600 "$health_response" "$governance_response" "$admin_header" || {
    rm -f -- "$health_response" "$governance_response" "$admin_header"
    return 1
  }
  if ! write_admin_auth_header_file "$admin_header"; then
    rm -f -- "$health_response" "$governance_response" "$admin_header"
    return 1
  fi
  if ! curl --fail-with-body --silent --show-error --retry 45 \
      --retry-all-errors --retry-delay 2 --retry-max-time 120 \
      --retry-connrefused \
      --output "$health_response" http://127.0.0.1/api/health || \
    ! "$BOOTSTRAP_PYTHON" -I - "$health_response" "$EXPECTED_SHA" <<'PY'
import json
import sys
from pathlib import Path

payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
expected_sha = sys.argv[2]
expected_code_root = f"/opt/ProBigA-releases/{expected_sha}"
revision = payload.get("release_revision")
standalone = payload.get("standalone_scheduler")
identity = standalone.get("release_identity") if isinstance(standalone, dict) else None
valid = (
    isinstance(payload, dict)
    and payload.get("status") == "degraded"
    and payload.get("strategy_governance_mode") == "DEFERRED_DB"
    and payload.get("base_schema_ready") is True
    and payload.get("schema_ready") is False
    and payload.get("governance_ready") is False
    and payload.get("activation_enabled") is False
    and payload.get("automatic_real_order_submission") is False
    and payload.get("real_order_authority") is False
    and isinstance(revision, dict)
    and revision.get("expected_git_sha") == expected_sha
    and revision.get("matches_expected") is True
    and revision.get("code_worktree_clean") is True
    and isinstance(standalone, dict)
    and standalone.get("verified") is True
    and standalone.get("fenced") is True
    and standalone.get("active") is False
    and standalone.get("state") == "inactive"
    and standalone.get("enabled") is False
    and standalone.get("enablement_state") == "disabled"
    and standalone.get("pid") == 0
    and isinstance(identity, dict)
    and identity.get("ready") is True
    and identity.get("identity_mode") == "FENCED_DEFERRED"
    and identity.get("api_build_sha") == expected_sha
    and identity.get("expected_build_sha") == expected_sha
    and identity.get("expected_code_root") == expected_code_root
    and identity.get("observed_build_sha") is None
    and identity.get("observed_code_root") is None
    and identity.get("same_build_as_api") is None
)
raise SystemExit(0 if valid else 2)
PY
  then
    echo "deferred_runtime_gate_failed gate=health_contract" >&2
    cat "$health_response" >&2
    rm -f -- "$health_response" "$governance_response" "$admin_header"
    return 1
  fi
  if ! curl --fail-with-body --silent --show-error --retry 5 \
      --retry-all-errors --retry-delay 1 --retry-connrefused \
      --header @"$admin_header" \
      --output "$governance_response" \
      http://127.0.0.1/api/strategy-center/governance || \
    ! "$BOOTSTRAP_PYTHON" -I - "$governance_response" <<'PY'
import json
import sys
from pathlib import Path

payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
allocations = payload.get("allocations")
pools = payload.get("pools")
valid = (
    isinstance(payload, dict)
    and payload.get("status") == "degraded"
    and payload.get("strategy_governance_mode") == "DEFERRED_DB"
    and payload.get("base_schema_ready") is True
    and payload.get("result_mode") == "CANONICAL_UNAVAILABLE"
    and payload.get("activation_enabled") is False
    and payload.get("schema_ready") is False
    and payload.get("strategies") == []
    and payload.get("combinations") == []
    and pools == {"observation": [], "confirmation": [], "tradable": []}
    and isinstance(allocations, list)
    and len(allocations) == 1
    and allocations[0].get("target_type") == "CASH"
    and float(allocations[0].get("simulated_weight_pct")) == 100.0
    and payload.get("automatic_real_order_submission") is False
    and payload.get("real_order_authority") is False
)
raise SystemExit(0 if valid else 2)
PY
  then
    echo "deferred_runtime_gate_failed gate=governance_contract" >&2
    cat "$governance_response" >&2
    rm -f -- "$health_response" "$governance_response" "$admin_header"
    return 1
  fi
  for deferred_v3_endpoint in context readiness stock-pool; do
    if ! curl --fail-with-body --silent --show-error --retry 5 \
        --retry-all-errors --retry-delay 1 --retry-connrefused \
        --header @"$admin_header" \
        --output "$governance_response" \
        "http://127.0.0.1/api/v3/$deferred_v3_endpoint" || \
      ! "$BOOTSTRAP_PYTHON" -I - "$governance_response" \
        "$deferred_v3_endpoint" <<'PY'
import json
import sys
from pathlib import Path

payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
endpoint = sys.argv[2]
data = payload.get("data") if isinstance(payload, dict) else None
valid = (
    isinstance(data, dict)
    and data.get("strategy_governance_mode") == "DEFERRED_DB"
    and data.get("governance_deferred") is True
    and data.get("activation_enabled") is False
    and data.get("actionable_output_allowed") is False
)
if endpoint == "context":
    valid = (
        valid
        and payload.get("status") == "blocked"
        and data.get("decision_status") == "BLOCKED"
        and data.get("decision_scope") == "RESEARCH_ONLY"
        and data.get("paper_order_authority") == "NONE"
    )
elif endpoint == "readiness":
    valid = (
        valid
        and payload.get("status") == "blocked"
        and data.get("paper_ready") is False
        and data.get("paper_authority_ready") is False
        and data.get("execution_ready") is False
    )
elif endpoint == "stock-pool":
    items = data.get("items")
    valid = (
        valid
        and isinstance(items, list)
        and all(
            isinstance(item, dict)
            and item.get("actionability") == "RESEARCH_ONLY"
            and isinstance(item.get("action_plan"), dict)
            and item["action_plan"].get("actionability") == "RESEARCH_ONLY"
            and item["action_plan"].get("buy_range") is None
            and item["action_plan"].get("sell_range") is None
            and item["action_plan"].get("protective_stop") is None
            for item in items
        )
    )
else:
    valid = False
raise SystemExit(0 if valid else 2)
PY
    then
      echo "deferred_runtime_gate_failed gate=v3_deferred_contract endpoint=$deferred_v3_endpoint" >&2
      cat "$governance_response" >&2
      rm -f -- "$health_response" "$governance_response" "$admin_header"
      return 1
    fi
  done
  rm -f -- "$health_response" "$governance_response" "$admin_header" || \
    return 1
  curl --fail --silent --show-error --retry 3 --retry-all-errors \
    --retry-delay 1 --retry-connrefused \
    http://127.0.0.1/api/health/runtime >/dev/null || {
      echo "deferred_runtime_gate_failed gate=runtime_health" >&2
      return 1
    }
  run_prepared_python_tool \
    "$PREPARED_CODE_ROOT/tools/prepare_strategy_governance_deferred_schema.py" \
    --verify >/dev/null || {
      echo "deferred_runtime_gate_failed gate=deferred_schema_verify" >&2
      return 1
    }
  run_prepared_python_tool \
    "$PREPARED_CODE_ROOT/tools/add_strategy_governance_task.py" \
    --deferred-disable >/dev/null || {
      echo "deferred_runtime_gate_failed gate=governance_task_disabled" >&2
      return 1
    }
  fence_deferred_release_writers >/dev/null || {
    echo "deferred_runtime_gate_failed gate=deferred_writer_fence" >&2
    return 1
  }
  run_prepared_python_tool \
    "$PREPARED_CODE_ROOT/tools/verify_trading_v3_production.py" \
    --real-trading-closed-only >/dev/null || {
      echo "deferred_runtime_gate_failed gate=real_trading_closed" >&2
      return 1
    }
  assert_nginx_static_matches_checkout "$PREPARED_CODE_ROOT" || {
    echo "deferred_runtime_gate_failed gate=static_release_identity" >&2
    return 1
  }
  verify_account_login_api_and_page_smoke "$EXPECTED_SHA" || {
    echo "deferred_runtime_gate_failed gate=account_login" >&2
    return 1
  }
  return 0
}
rollback_deferred_database_release() {
  local failed_status="${1:-2}"
  local preserve_same_sha_scheduler_fence=0
  local scheduler_safe_to_start=1
  local rollback_failed=0
  trap - ERR TERM INT HUP
  set +e
  echo "Deferred database release failed; restoring previous API/static runtime" >&2
  if [ "$PREVIOUS_SHA" = "$EXPECTED_SHA" ]; then
    # The current build's DEFERRED_DB contract requires the scheduler to stay
    # inactive.  Once a same-SHA repair has fenced a legacy scheduler, putting
    # that process back would be an unsafe rollback to a state this very build
    # rejects.  Keep the safe fence and verify the complete health contract.
    preserve_same_sha_scheduler_fence=1
    scheduler_safe_to_start=0
  fi
  systemctl stop "$MAIN_SERVICE" || rollback_failed=1
  systemctl stop probiga-scheduler || rollback_failed=1
  if [ "$GOVERNANCE_TASK_TOUCHED" -eq 1 ] || \
    [ "$CUTOVER_BASE_SCHEMA_STARTED" -eq 1 ]; then
    if ! run_prepared_python_tool \
      "$PREPARED_CODE_ROOT/tools/add_strategy_governance_task.py" \
      --deferred-disable >/dev/null; then
      scheduler_safe_to_start=0
      rollback_failed=1
    fi
  fi
  if [ "$DEFERRED_RELEASE_WRITER_FENCE_STARTED" -eq 1 ] && \
    ! fence_deferred_release_writers >/dev/null; then
    scheduler_safe_to_start=0
    rollback_failed=1
  fi
  if [ "$PREVIOUS_DROPIN_PRESENT" -eq 1 ]; then
    install -o root -g root -m 0644 "$PREVIOUS_DROPIN" \
      "$MAIN_RELEASE_DROPIN" || rollback_failed=1
  else
    rm -f -- "$MAIN_RELEASE_DROPIN" || rollback_failed=1
  fi
  systemctl daemon-reload || rollback_failed=1
  point_static_release_to_checkout "$PREVIOUS_CODE_ROOT" || rollback_failed=1
  if [ "$PREVIOUS_SCHEDULER_ENABLED" -eq 1 ] && \
    [ "$scheduler_safe_to_start" -eq 1 ]; then
    systemctl enable probiga-scheduler || rollback_failed=1
  else
    systemctl disable probiga-scheduler || rollback_failed=1
  fi
  if [ "$PREVIOUS_SCHEDULER_ACTIVE" -eq 1 ] && \
    [ "$scheduler_safe_to_start" -eq 1 ]; then
    systemctl start probiga-scheduler || rollback_failed=1
  else
    systemctl stop probiga-scheduler || rollback_failed=1
    if [ "$PREVIOUS_SCHEDULER_ACTIVE" -eq 1 ] && \
      [ "$preserve_same_sha_scheduler_fence" -ne 1 ]; then
      rollback_failed=1
    fi
  fi
  if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
    if [ "$PREVIOUS_AI_WORKER_SERVICE_ACTIVE" -eq 1 ]; then
      systemctl start "$AI_WORKER_SERVICE" || rollback_failed=1
    else
      systemctl stop "$AI_WORKER_SERVICE" || rollback_failed=1
    fi
    if [ "$PREVIOUS_AI_WORKER_TIMER_ACTIVE" -eq 1 ]; then
      systemctl start "$AI_WORKER_TIMER" || rollback_failed=1
    else
      systemctl stop "$AI_WORKER_TIMER" || rollback_failed=1
    fi
  fi
  if [ "$PREVIOUS_MAIN_ACTIVE_STATE" = active ]; then
    systemctl start "$MAIN_SERVICE" || rollback_failed=1
  fi
  if [ "$preserve_same_sha_scheduler_fence" -eq 1 ]; then
    assert_deferred_database_runtime || rollback_failed=1
  elif ! verify_previous_main_health_or_stopped /api/health/runtime 15 2 || \
    ! assert_nginx_static_matches_checkout "$PREVIOUS_CODE_ROOT"; then
    rollback_failed=1
  fi
  if [ "$PREVIOUS_SCHEDULER_ACTIVE" -eq 1 ] && \
    [ "$scheduler_safe_to_start" -eq 1 ]; then
    systemctl is-active --quiet probiga-scheduler || rollback_failed=1
    run_prepared_python_tool \
      "$PREPARED_CODE_ROOT/tools/add_strategy_governance_task.py" \
      --deferred-disable >/dev/null || rollback_failed=1
  else
    ! systemctl is-active --quiet probiga-scheduler || rollback_failed=1
  fi
  if [ "$PREVIOUS_SCHEDULER_ENABLED" -eq 1 ] && \
    [ "$scheduler_safe_to_start" -eq 1 ]; then
    systemctl is-enabled --quiet probiga-scheduler || rollback_failed=1
  else
    ! systemctl is-enabled --quiet probiga-scheduler || rollback_failed=1
  fi
  ACTIVE_INPUT_LOCK_SHA256="$PREVIOUS_INPUT_LOCK_SHA256"
  ACTIVE_RESOLVED_FREEZE_SHA256="$PREVIOUS_RESOLVED_FREEZE_SHA256"
  ACTIVE_ADATA_SHA="$PREVIOUS_ADATA_SHA"
  ACTIVE_ADATA_TREE_SHA256="$PREVIOUS_ADATA_TREE_SHA256"
  if [ "$rollback_failed" -eq 0 ]; then
    if [ "$preserve_same_sha_scheduler_fence" -eq 1 ]; then
      write_receipt ROLLED_FORWARD_DEFERRED_SCHEDULER_FENCED \
        "$PREVIOUS_SHA" || true
    elif [ "$CUTOVER_BASE_SCHEMA_STARTED" -eq 1 ]; then
      # MySQL DDL may auto-commit before a later statement fails. Keep all
      # additive results and record that the trigger boundary is still absent.
      write_receipt ROLLED_BACK_DEFERRED_SCHEMA_RETAINED "$PREVIOUS_SHA" || true
    elif [ "$GOVERNANCE_TASK_TOUCHED" -eq 1 ]; then
      write_receipt ROLLED_BACK_GOVERNANCE_TASK_DISABLED "$PREVIOUS_SHA" || true
    else
      write_receipt ROLLED_BACK "$PREVIOUS_SHA" || true
    fi
  else
    write_receipt ROLLBACK_FAILED "$PREVIOUS_SHA" || true
  fi
  exit "$failed_status"
}
deploy_deferred_database_release() {
  local scheduler_pid
  local observed_scheduler_expected_sha
  local observed_scheduler_build_sha
  local observed_scheduler_code_root
  local schema_result
  local schema_status
  test "$STRATEGY_GOVERNANCE_MODE" = DEFERRED_DB
  test "$PREVIOUS_MAIN_ACTIVE_STATE" = active
  case "$PREVIOUS_SCHEDULER_ACTIVE:$PREVIOUS_SCHEDULER_ENABLED" in
    1:1|0:0) ;;
    *) return 1 ;;
  esac
  scheduler_pid="$(systemctl show -p MainPID --value probiga-scheduler)"
  if [ "$PREVIOUS_SCHEDULER_ACTIVE" -eq 1 ]; then
    case "$scheduler_pid" in ''|0|*[!0-9]*) return 1 ;; esac
    observed_scheduler_expected_sha="$(tr '\0' '\n' \
      < "/proc/$scheduler_pid/environ" | sed -n \
      's/^PROBIGA_EXPECTED_GIT_SHA=//p' | tail -n 1)"
    observed_scheduler_build_sha="$(tr '\0' '\n' \
      < "/proc/$scheduler_pid/environ" | sed -n \
      's/^PROBIGA_BUILD_COMMIT_SHA=//p' | tail -n 1)"
    observed_scheduler_code_root="$(tr '\0' '\n' \
      < "/proc/$scheduler_pid/environ" | sed -n \
      's/^PROBIGA_CODE_ROOT=//p' | tail -n 1)"
    [[ "$observed_scheduler_expected_sha" =~ ^[0-9a-f]{40}$ ]]
    test "$observed_scheduler_build_sha" = \
      "$observed_scheduler_expected_sha"
    test "$observed_scheduler_code_root" = \
      "$CODE_RELEASE_ROOT/$observed_scheduler_expected_sha"
    assert_deferred_scheduler_process_cmdline "$scheduler_pid" \
      "$observed_scheduler_expected_sha" "$observed_scheduler_code_root"
  else
    test "$scheduler_pid" = 0
  fi
  if test "$PREVIOUS_SHA" = "$EXPECTED_SHA"; then
    DEFERRED_DB_CUTOVER_STARTED=$((1))
    CUTOVER_STARTED="$DEFERRED_DB_CUTOVER_STARTED"
    CUTOVER_STEP=fence_deferred_scheduler
    systemctl stop probiga-scheduler
    systemctl disable probiga-scheduler
    test "$(systemctl show -p ActiveState --value probiga-scheduler)" = \
      inactive
    test "$(systemctl show -p UnitFileState --value probiga-scheduler)" = \
      disabled
    test "$(systemctl show -p MainPID --value probiga-scheduler)" = 0
    test "$PREVIOUS_CODE_ROOT" = "$PREPARED_CODE_ROOT"
    cmp --silent "$PREVIOUS_DROPIN" "$PREPARED_MAIN_DROPIN"
    run_prepared_python_tool \
      "$PREPARED_CODE_ROOT/tools/prepare_strategy_governance_deferred_schema.py" \
      --verify >/dev/null
    run_prepared_python_tool \
      "$PREPARED_CODE_ROOT/tools/add_strategy_governance_task.py" \
      --deferred-disable >/dev/null
    assert_deferred_database_runtime
    ACTIVE_INPUT_LOCK_SHA256="$EXPECTED_INPUT_LOCK_SHA256"
    ACTIVE_RESOLVED_FREEZE_SHA256="$EXPECTED_RESOLVED_FREEZE_SHA256"
    ACTIVE_ADATA_SHA="$EXPECTED_ADATA_SHA"
    ACTIVE_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256"
    write_receipt DEPLOYED_CODE_ONLY_DEGRADED "$EXPECTED_SHA"
    DEPLOY_SUCCEEDED=1
    trap - ERR TERM INT HUP
    exit 0
  fi
  test -L "$STATIC_RELEASE_LINK"
  test "$(readlink -f "$STATIC_RELEASE_LINK")" = "$PREVIOUS_CODE_ROOT"
  test "${#PREVIOUS_LEGACY_MAIN_DROPINS[@]}" -eq 0
  GOVERNANCE_TASK_OLD_SOURCE="$(mktemp)"
  chown "$SERVICE_USER:$SERVICE_USER" "$GOVERNANCE_TASK_OLD_SOURCE"
  chmod 0600 "$GOVERNANCE_TASK_OLD_SOURCE"
  DEFERRED_DB_CUTOVER_STARTED=$((1))
  CUTOVER_STARTED="$DEFERRED_DB_CUTOVER_STARTED"
  CUTOVER_STEP=stop_deferred_database_writers
  API_STOPPED=1
  systemctl stop "$MAIN_SERVICE"
  ! systemctl is-active --quiet "$MAIN_SERVICE"
  systemctl stop probiga-scheduler
  ! systemctl is-active --quiet probiga-scheduler
  systemctl disable probiga-scheduler
  ! systemctl is-enabled --quiet probiga-scheduler
  if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
    systemctl stop "$AI_WORKER_TIMER"
    systemctl stop "$AI_WORKER_SERVICE"
  fi
  CUTOVER_STEP=disable_governance_task_for_deferred_database
  run_prepared_python_tool \
    "$PREPARED_CODE_ROOT/tools/add_strategy_governance_task.py" \
    --deferred-disable --snapshot-file "$GOVERNANCE_TASK_OLD_SOURCE"
  GOVERNANCE_TASK_TOUCHED=1
  CUTOVER_STEP=fence_deferred_release_writers
  DEFERRED_RELEASE_WRITER_FENCE_STARTED=1
  fence_deferred_release_writers
  CUTOVER_STEP=prepare_deferred_governance_base_schema
  CUTOVER_BASE_SCHEMA_STARTED=1
  if schema_result="$(run_prepared_python_tool \
    "$PREPARED_CODE_ROOT/tools/prepare_strategy_governance_deferred_schema.py" \
    --apply --writers-fenced)"; then
    schema_status=0
  else
    schema_status=$?
    # The tool emits a deliberately redacted JSON failure payload.  Print it
    # before ERR handling detaches the SSH transport so a failed production
    # migration is diagnosable without exposing SQL or credentials.
    printf '%s\n' "$schema_result" >&2
    printf 'deploy_failure phase=cutover cutover_step=%s status=%s\n' \
      "$CUTOVER_STEP" "$schema_status" >&2
    return "$schema_status"
  fi
  printf '%s\n' "$schema_result"
  printf '%s' "$schema_result" | "$BOOTSTRAP_PYTHON" -I -c \
    'import json,sys; p=json.load(sys.stdin); ok=isinstance(p,dict) and p.get("status")=="ok" and p.get("mode")=="DEFERRED_DB_BASE_SCHEMA" and p.get("schema_ready_without_triggers") is True and type(p.get("missing_trigger_count")) is int and p["missing_trigger_count"]>0 and p.get("database_triggers_installed") is False; raise SystemExit(0 if ok else 2)'
  CUTOVER_BASE_SCHEMA_APPLIED=1
  CUTOVER_STEP=install_deferred_main_runtime
  install -d -o root -g root -m 0755 "$(dirname "$MAIN_RELEASE_DROPIN")"
  install -o root -g root -m 0644 "$PREPARED_MAIN_DROPIN" \
    "$MAIN_RELEASE_DROPIN"
  sync -f /etc/systemd/system
  systemctl daemon-reload
  controlled_guard_assert_file "$MAIN_RELEASE_DROPIN" 644
  cmp --silent "$MAIN_RELEASE_DROPIN" "$PREPARED_MAIN_DROPIN"
  CUTOVER_STEP=verify_deferred_scheduler_fenced
  test "$(systemctl show -p ActiveState --value probiga-scheduler)" = \
    inactive
  test "$(systemctl show -p UnitFileState --value probiga-scheduler)" = \
    disabled
  test "$(systemctl show -p MainPID --value probiga-scheduler)" = 0
  if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
    if [ "$PREVIOUS_AI_WORKER_SERVICE_ACTIVE" -eq 1 ]; then
      systemctl start "$AI_WORKER_SERVICE"
    fi
    if [ "$PREVIOUS_AI_WORKER_TIMER_ACTIVE" -eq 1 ]; then
      systemctl start "$AI_WORKER_TIMER"
    fi
  fi
  CUTOVER_STEP=start_deferred_api
  systemctl start "$MAIN_SERVICE"
  systemctl is-active --quiet "$MAIN_SERVICE"
  CUTOVER_STEP=switch_deferred_static_release
  point_static_release_to_checkout "$PREPARED_CODE_ROOT"
  CUTOVER_STEP=verify_deferred_database_release
  assert_deferred_database_runtime
  ACTIVE_INPUT_LOCK_SHA256="$EXPECTED_INPUT_LOCK_SHA256"
  ACTIVE_RESOLVED_FREEZE_SHA256="$EXPECTED_RESOLVED_FREEZE_SHA256"
  ACTIVE_ADATA_SHA="$EXPECTED_ADATA_SHA"
  ACTIVE_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256"
  CUTOVER_STEP=write_deferred_database_receipt
  write_receipt DEPLOYED_CODE_ONLY_DEGRADED "$EXPECTED_SHA"
  DEPLOY_SUCCEEDED=1
  trap - ERR TERM INT HUP
  echo "Deployed $EXPECTED_SHA with deferred trigger boundary; governance remains locked"
  exit 0
}
# A cutover commits the database boundary before it restarts any writer, so a
# rollback may release that fence only once the boundary is certified against
# the release that performed the cutover.  Each artifact mode owns a certifier.
# Any other outcome leaves both flags set, so the caller keeps every writer
# stopped with the fence in place.
rollback_release_database_writer_guard() {
  local guard_ai_service_record=""
  local guard_ai_timer_record=""
  local guard_main_record=""
  local guard_scheduler_record=""
  case "$DEPLOY_ARTIFACT_MODE" in
    ci-resolved-freeze-v1)
      if ! prepared_v2_rollback_release_database_guard; then
        rollback_failure \
          "certify and release the v2 database guard for previous runtime"
        return 1
      fi
      ;;
    static-wheel-lock-v2)
      if ! read -r guard_main_record guard_scheduler_record \
        guard_ai_service_record guard_ai_timer_record \
        < <(database_writer_guard_inventory) || \
        ! controlled_guard_certify_database_boundary \
          "$EXPECTED_SHA" "$guard_main_record" \
          "$guard_scheduler_record" "$guard_ai_service_record" \
          "$guard_ai_timer_record" || \
        ! controlled_guard_cleanup "$EXPECTED_SHA" "$guard_main_record" \
          "$guard_scheduler_record" "$guard_ai_service_record" \
          "$guard_ai_timer_record"; then
        rollback_failure \
          "certify the database boundary and remove the writer guard"
        return 1
      fi
      ;;
    *)
      rollback_failure "select the rollback database guard certifier"
      return 1
      ;;
  esac
  DATABASE_WRITER_GUARD_PERSISTED=0
  DATABASE_GUARD_MIGRATION_UNVERIFIED=0
  return 0
}
rollback() {
  local failed_status="${1:-$?}"
  local failed_line="${2:-0}"
  if [ "$BASHPID" != "$DEPLOY_MAIN_BASHPID" ]; then
    trap - ERR TERM INT HUP
    exit "$failed_status"
  fi
  detach_failure_handler_from_transport
  set +e
  if [ "${DEPLOY_SUCCEEDED:-0}" -eq 1 ]; then
    exit "$failed_status"
  fi
  local failure_audit_sha=""
  local failure_phase=preparation
  local failure_step="${CUTOVER_STEP:-unknown}"
  if [ "${CUTOVER_STARTED:-0}" -eq 1 ]; then
    failure_phase=cutover
  fi
  # Freeze and seal the original ERR location before any rollback helper can
  # mutate CUTOVER_STEP, inspect a partial transaction, or take an early exit.
  failure_audit_sha="$(persist_deploy_failure_audit "$failure_phase" \
    "$failure_step" "$failed_line" "$failed_status" 2>/dev/null)" || \
    failure_audit_sha=unavailable
  emit_deploy_failure_checkpoint "$failure_phase" "$failure_step" \
    "$failed_line" "$failed_status" "$failure_audit_sha"
  local rollback_failed=0
  local current_sha=""
  local committed_phase=""
  local guard_ai_service_record=""
  local guard_ai_timer_record=""
  local guard_governance_runtime=""
  local guard_main_record=""
  local guard_scheduler_record=""
  local observed_scheduler_active=0
  local observed_scheduler_enabled=0
  local restoration_ready=1
  local service_active_state=""
  local services_quiescent=1
  local database_boundary_rollback_failed=0
  if [ "${DEFERRED_DB_CUTOVER_STARTED:-0}" -eq 1 ]; then
    rollback_deferred_database_release "$failed_status"
  fi
  if [ -f "$PREPARED_CODE_ROOT/deploy/production_db_boundary_bootstrap.py" ] && \
    ! run_database_boundary_bootstrap rollback >/dev/null 2>&1; then
    database_boundary_rollback_failed=1
  fi
  if [ -e "$DATABASE_WRITER_GUARD_FILE" ] || \
    [ -L "$DATABASE_WRITER_GUARD_FILE" ]; then
    DATABASE_WRITER_GUARD_PERSISTED=1
  fi
  if [ -e "$DATABASE_WRITER_RESTORE_FILE" ] || \
    [ -L "$DATABASE_WRITER_RESTORE_FILE" ]; then
    DATABASE_WRITER_RESTORE_PERSISTED=1
  fi
  committed_phase="$(activation_snapshot_committed_phase_for_release \
    "$EXPECTED_SHA" 2>/dev/null)" || committed_phase=""
  if [ -n "$committed_phase" ]; then
    case "$committed_phase" in
      new-runtime-verified|finalized)
        DEPLOY_SUCCEEDED=1
        echo "New runtime was already fully verified; refusing an unsafe rollback. Run the exact controlled recovery to finish journal cleanup." >&2
        exit "$failed_status"
        ;;
      old-runtime-verified)
        echo "Old runtime was already fully verified; preserving it online for retryable journal cleanup." >&2
        exit "$failed_status"
        ;;
    esac
  fi
  if [ "$CUTOVER_STARTED" -eq 1 ]; then
    printf 'deploy_failure phase=cutover cutover_step=%s line=%s status=%s\n' \
      "$CUTOVER_STEP" "$failed_line" "$failed_status" >&2
  else
    printf 'deploy_failure phase=preparation step=%s line=%s status=%s\n' \
      "$CUTOVER_STEP" "$failed_line" "$failed_status" >&2
  fi
  if [ "$CUTOVER_STARTED" -eq 0 ]; then
    echo "Release preparation failed before the API stop" >&2
    if [ "${PRE_CUTOVER_SCHEDULER_STOPPED:-0}" -eq 1 ] && \
      [ "$SCHEDULER_UNIT_PRESENT" -eq 1 ]; then
      if [ "$PREVIOUS_SCHEDULER_ACTIVE" -eq 1 ]; then
        sudo systemctl start probiga-scheduler || rollback_failed=1
        systemctl is-active --quiet probiga-scheduler || rollback_failed=1
      else
        sudo systemctl stop probiga-scheduler || rollback_failed=1
        ! systemctl is-active --quiet probiga-scheduler || rollback_failed=1
      fi
      PRE_CUTOVER_SCHEDULER_STOPPED=0
    fi
    if [ "$DATABASE_FORWARD_MIGRATION_STARTED" -eq 1 ]; then
      echo "Forward-only QMT schema preparation may remain installed; no database object will be rolled back or dropped" >&2
    fi
    current_sha="$(git -C "$PREVIOUS_CODE_ROOT" rev-parse HEAD 2>/dev/null)"
    ACTIVE_INPUT_LOCK_SHA256="$PREVIOUS_INPUT_LOCK_SHA256"
    ACTIVE_RESOLVED_FREEZE_SHA256="$PREVIOUS_RESOLVED_FREEZE_SHA256"
    ACTIVE_ADATA_SHA="$PREVIOUS_ADATA_SHA"
    ACTIVE_ADATA_TREE_SHA256="$PREVIOUS_ADATA_TREE_SHA256"
    verify_previous_main_health_or_stopped /api/health 3 1 || rollback_failed=1
    if [ "${QMT_EDGE_RECOVERABLE_HANDOFF_ATTEMPTED:-0}" -eq 1 ]; then
      if [ "$rollback_failed" -eq 0 ] && \
        [ "$database_boundary_rollback_failed" -eq 0 ] && \
        [ "$current_sha" = "$PREVIOUS_SHA" ] && \
        [ "$DATABASE_FORWARD_MIGRATION_STARTED" -eq 0 ]; then
        # The prepared controller derives the prior Windows identity from the
        # exact attempted hold, including when its commit acknowledgement was lost.
        if ! controlled_guard_run_qmt_activation_tool \
          "$PREPARED_CODE_ROOT" "$RELEASE_VENV_ROOT/$EXPECTED_SHA" "$EXPECTED_SHA" \
          --abort-precutover "$QMT_EDGE_DEPLOYMENT_ATTEMPT_ID" "$EXPECTED_SHA" \
          "$PREVIOUS_SHA" "$PREVIOUS_WINDOWS_SHA"; then
          echo "RECOVERY_BLOCKED: Windows pre-cutover abort proof failed" >&2
          rollback_failed=1
        fi
      else
        echo "RECOVERY_BLOCKED: prior runtime/schema was not proven unchanged; Windows remains fenced" >&2
        rollback_failed=1
      fi
    fi
    if [ "$rollback_failed" -ne 0 ] || \
      [ "$database_boundary_rollback_failed" -ne 0 ] || \
      [ "$current_sha" != "$PREVIOUS_SHA" ]; then
      echo "Preparation failed and the untouched service could not be verified" >&2
      write_receipt "PREPARATION_FAILED_UNVERIFIED" "$current_sha" || true
    else
      write_receipt "PREPARATION_FAILED" "$PREVIOUS_SHA" || true
    fi
    exit "$failed_status"
  fi
  echo "Deployment failed; rolling back to $PREVIOUS_SHA" >&2
  if [ "$DATABASE_FORWARD_MIGRATION_STARTED" -eq 1 ]; then
    echo "Database schema changes are forward-only additive; runtime and scheduler are being restored without dropping schema objects" >&2
  fi

  rollback_failure() {
    echo "Rollback step failed: $1" >&2
    rollback_failed=1
  }
  if [ "$database_boundary_rollback_failed" -ne 0 ]; then
    rollback_failure "restore provisional database boundary transaction"
  fi

  if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
    sudo systemctl stop "$AI_WORKER_TIMER" || \
      rollback_failure "stop AI recommendation worker timer"
    sudo systemctl stop "$AI_WORKER_SERVICE" || \
      rollback_failure "stop AI recommendation worker"
    if systemctl is-active --quiet "$AI_WORKER_TIMER"; then
      rollback_failure "AI recommendation worker timer remained active before rollback"
      services_quiescent=0
    fi
    if systemctl is-active --quiet "$AI_WORKER_SERVICE"; then
      rollback_failure "AI recommendation worker remained active before rollback"
      services_quiescent=0
    fi
  fi
  if [ "$services_quiescent" -eq 1 ] && \
    { [ "$SCHEDULER_UNIT_PRESENT" -eq 1 ] || \
      [ "$SCHEDULER_UNIT_TOUCHED" -eq 1 ]; }; then
    sudo systemctl stop probiga-scheduler || \
      rollback_failure "stop probiga-scheduler"
    if ! service_active_state="$(systemctl show -p ActiveState --value \
      probiga-scheduler)"; then
      rollback_failure "inspect probiga-scheduler stop state"
      services_quiescent=0
    else
      case "$service_active_state" in
        inactive|failed) ;;
        *)
          rollback_failure \
            "probiga-scheduler remained $service_active_state before rollback"
          services_quiescent=0
          ;;
      esac
    fi
  fi
  if [ "$API_STOPPED" -eq 1 ]; then
  sudo systemctl stop "$MAIN_SERVICE" || rollback_failure "stop probiga"
  if ! service_active_state="$(systemctl show -p ActiveState --value \
    "$MAIN_SERVICE")"; then
    rollback_failure "inspect probiga stop state"
    services_quiescent=0
  else
    case "$service_active_state" in
      inactive|failed) ;;
      *)
        rollback_failure \
          "probiga remained $service_active_state before rollback"
        services_quiescent=0
        ;;
    esac
  fi
  if [ "$services_quiescent" -eq 1 ]; then
    if [ "$GOVERNANCE_TASK_TOUCHED" -eq 1 ] || \
      [ "$QMT_ANNOUNCEMENT_TASK_TOUCHED" -eq 1 ]; then
      if [ ! -s "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT" ] || \
        [ ! -s "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT" ]; then
        rollback_failure "scheduler task snapshots are missing"
        restoration_ready=0
      elif ! prepared_restore_and_verify_governance_snapshot \
        "$ACTIVATION_GOVERNANCE_OLD_SNAPSHOT"; then
        rollback_failure "restore previous scheduler task set"
        restoration_ready=0
      fi
    fi
    if [ "$restoration_ready" -eq 1 ]; then
      if [ "$PREVIOUS_DROPIN_PRESENT" -eq 1 ]; then
        if ! sudo install -o root -g root -m 0644 "$PREVIOUS_DROPIN" \
          "$MAIN_RELEASE_DROPIN"; then
          rollback_failure "restore previous probiga drop-in"
          restoration_ready=0
        fi
      elif ! sudo rm -f "$MAIN_RELEASE_DROPIN"; then
        rollback_failure "remove release probiga drop-in"
        restoration_ready=0
      fi
    fi
    if [ "$restoration_ready" -eq 1 ]; then
      for legacy_main_dropin in "${PREVIOUS_LEGACY_MAIN_DROPINS[@]}"; do
        if ! sudo install -o root -g root -m 0644 \
          "$PREVIOUS_LEGACY_MAIN_DROPIN_DIR/$(basename "$legacy_main_dropin")" \
          "$legacy_main_dropin"; then
          rollback_failure "restore previous legacy probiga drop-in"
          restoration_ready=0
          break
        fi
      done
    fi
    if [ "$restoration_ready" -eq 1 ]; then
      if [ "$PREVIOUS_SCHEDULER_DROPIN_PRESENT" -eq 1 ]; then
        if ! sudo install -o root -g root -m 0644 \
          "$PREVIOUS_SCHEDULER_DROPIN" "$SCHEDULER_UNIT"; then
          rollback_failure "restore previous scheduler drop-in"
          restoration_ready=0
        fi
      else
        if [ "$SCHEDULER_UNIT_PRESENT" -eq 0 ] && \
          ! sudo systemctl disable probiga-scheduler; then
          rollback_failure "disable first-install scheduler unit"
          restoration_ready=0
        fi
        if ! sudo rm -f "$SCHEDULER_UNIT"; then
          rollback_failure "remove release scheduler unit"
          restoration_ready=0
        fi
      fi
    fi
    if [ "$restoration_ready" -eq 1 ]; then
      for legacy_scheduler_dropin in \
        "${PREVIOUS_LEGACY_SCHEDULER_DROPINS[@]}"; do
        if ! sudo install -o root -g root -m 0644 \
          "$PREVIOUS_LEGACY_SCHEDULER_DROPIN_DIR/$(basename "$legacy_scheduler_dropin")" \
          "$legacy_scheduler_dropin"; then
          rollback_failure "restore previous legacy scheduler drop-in"
          restoration_ready=0
          break
        fi
      done
    fi
    if [ "$restoration_ready" -eq 1 ] && \
      [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
      if [ "$PREVIOUS_AI_WORKER_DROPIN_PRESENT" -eq 1 ]; then
        if ! sudo install -o root -g root -m 0644 \
          "$PREVIOUS_AI_WORKER_DROPIN" "$AI_WORKER_DROPIN"; then
          rollback_failure "restore previous AI recommendation worker drop-in"
          restoration_ready=0
        fi
      elif ! sudo rm -f "$AI_WORKER_DROPIN"; then
        rollback_failure "remove AI recommendation worker release drop-in"
        restoration_ready=0
      fi
    fi
    if [ "$restoration_ready" -eq 1 ] && \
      ! sudo systemctl daemon-reload; then
      rollback_failure "systemd daemon-reload"
      restoration_ready=0
    fi
    if [ "$restoration_ready" -eq 1 ] && \
      ! point_static_release_to_checkout "$PREVIOUS_CODE_ROOT"; then
      rollback_failure "point Nginx static assets at previous code release"
      restoration_ready=0
    fi
    if [ "$restoration_ready" -eq 1 ] && \
      ! assert_nginx_static_matches_checkout "$PREVIOUS_CODE_ROOT"; then
      rollback_failure "verify previous Nginx static assets"
      restoration_ready=0
    fi
    if [ "$restoration_ready" -eq 1 ] && \
      [ "$EXTERNAL_WRITER_BLOCKED" -eq 0 ] && \
      [ "$DATABASE_GUARD_MIGRATION_UNVERIFIED" -eq 1 ]; then
      rollback_release_database_writer_guard || true
    fi
    if [ "$restoration_ready" -eq 1 ] && \
      { [ "$EXTERNAL_WRITER_BLOCKED" -eq 1 ] || \
        [ "$DATABASE_GUARD_MIGRATION_UNVERIFIED" -eq 1 ]; }; then
      sudo systemctl disable "$MAIN_SERVICE" || \
        rollback_failure "disable probiga after database writer block"
      sudo systemctl stop "$MAIN_SERVICE" || \
        rollback_failure "keep probiga stopped after database writer block"
    elif [ "$restoration_ready" -eq 1 ]; then
      if [ "$PREVIOUS_MAIN_ENABLED" -eq 1 ]; then
        sudo systemctl enable "$MAIN_SERVICE" || \
          rollback_failure "enable probiga"
      else
        sudo systemctl disable "$MAIN_SERVICE" || \
          rollback_failure "disable probiga"
      fi
      if [ "$PREVIOUS_MAIN_WAS_STOPPED" -eq 1 ]; then
        sudo systemctl stop "$MAIN_SERVICE" || \
          rollback_failure "keep probiga stopped"
      else
        sudo systemctl start "$MAIN_SERVICE" || rollback_failure "start probiga"
      fi
    else
      rollback_failure "probiga restart skipped after unsafe restore state"
    fi
  else
    rollback_failure "services were not quiescent; runtime restoration skipped"
    restoration_ready=0
  fi
  else
    echo "Cutover aborted before the API stop; leaving its checkout untouched" >&2
  fi
  if [ "$restoration_ready" -eq 1 ] && \
    [ "$SCHEDULER_UNIT_PRESENT" -eq 1 ]; then
    if [ "$EXTERNAL_WRITER_BLOCKED" -eq 1 ] || \
      [ "$DATABASE_GUARD_MIGRATION_UNVERIFIED" -eq 1 ]; then
      sudo systemctl disable probiga-scheduler || \
        rollback_failure "disable scheduler after database writer block"
      sudo systemctl stop probiga-scheduler || \
        rollback_failure "keep scheduler stopped after database writer block"
    else
      if [ "$PREVIOUS_SCHEDULER_ENABLED" -eq 1 ]; then
        sudo systemctl enable probiga-scheduler || \
          rollback_failure "enable probiga-scheduler"
      else
        sudo systemctl disable probiga-scheduler || \
          rollback_failure "disable probiga-scheduler"
      fi
      if [ "$PREVIOUS_SCHEDULER_ACTIVE" -eq 1 ]; then
        sudo systemctl start probiga-scheduler || \
          rollback_failure "start probiga-scheduler"
      else
        sudo systemctl stop probiga-scheduler || \
          rollback_failure "keep probiga-scheduler stopped"
      fi
    fi
  fi
  if [ "$restoration_ready" -eq 1 ] && \
    [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
    if [ "$EXTERNAL_WRITER_BLOCKED" -eq 1 ] || \
      [ "$DATABASE_GUARD_MIGRATION_UNVERIFIED" -eq 1 ]; then
      sudo systemctl disable "$AI_WORKER_TIMER" || \
        rollback_failure "disable AI worker timer after database writer block"
      sudo systemctl disable "$AI_WORKER_SERVICE" || \
        rollback_failure "disable AI worker service after database writer block"
      sudo systemctl stop "$AI_WORKER_TIMER" || \
        rollback_failure "stop AI worker timer after database writer block"
      sudo systemctl stop "$AI_WORKER_SERVICE" || \
        rollback_failure "stop AI worker service after database writer block"
      assert_ai_worker_writer_fence || \
        rollback_failure \
          "AI worker service/timer fence failed after database writer block"
    else
      restore_ai_worker_previous_state || \
        rollback_failure "restore previous AI worker service/timer state"
      assert_ai_worker_previous_state_restored || \
        rollback_failure "verify previous AI worker service/timer state"
    fi
    if [ "$EXTERNAL_WRITER_BLOCKED" -eq 0 ] && \
      [ "$DATABASE_GUARD_MIGRATION_UNVERIFIED" -eq 0 ] && \
      [ "$PREVIOUS_AI_WORKER_DROPIN_PRESENT" -eq 1 ] && \
      [ -n "$PREVIOUS_RELEASE_REVISION" ]; then
      assert_ai_worker_runtime "$PREVIOUS_RELEASE_REVISION" \
        "$PREVIOUS_VENV" "$PREVIOUS_CODE_ROOT" legacy-rollback || \
        rollback_failure "verify previous AI recommendation worker runtime"
    fi
  fi
  if [ "$EXTERNAL_WRITER_BLOCKED" -eq 1 ] || \
    [ "$DATABASE_GUARD_MIGRATION_UNVERIFIED" -eq 1 ]; then
    if ! read -r guard_main_record guard_scheduler_record \
      guard_ai_service_record guard_ai_timer_record \
      < <(database_writer_guard_inventory); then
      rollback_failure "read persistent database writer inventory"
    elif [ "$DATABASE_WRITER_RESTORE_PERSISTED" -ne 1 ] || \
      ! controlled_guard_assert_restore_file "$EXPECTED_SHA" \
        "$guard_main_record" "$guard_scheduler_record" \
        "$guard_ai_service_record" "$guard_ai_timer_record"; then
      rollback_failure "persistent activation journal is missing or changed"
    elif ! controlled_guard_refence_after_restore_failure "$EXPECTED_SHA" \
      "$guard_main_record" "$guard_scheduler_record" \
      "$guard_ai_service_record" "$guard_ai_timer_record"; then
      rollback_failure "re-latch persistent database writer guard"
    else
      DATABASE_WRITER_GUARD_PERSISTED=1
    fi
    if systemctl is-active --quiet "$MAIN_SERVICE"; then
      rollback_failure "probiga restarted after database writer block"
    fi
    if systemctl is-enabled --quiet "$MAIN_SERVICE"; then
      rollback_failure "probiga remained enabled after database writer block"
    fi
    if systemctl is-active --quiet probiga-scheduler; then
      rollback_failure \
        "probiga-scheduler restarted after database writer block"
    fi
    if systemctl is-enabled --quiet probiga-scheduler; then
      rollback_failure \
        "probiga-scheduler remained enabled after database writer block"
    fi
    if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
      assert_ai_worker_writer_fence || \
        rollback_failure \
          "AI worker service/timer escaped database writer block"
    fi
    if [ "$DATABASE_WRITER_GUARD_PERSISTED" -eq 1 ]; then
      if ! read -r guard_main_record guard_scheduler_record \
        guard_ai_service_record guard_ai_timer_record \
        < <(database_writer_guard_inventory) || \
        ! controlled_guard_assert_marker "$EXPECTED_SHA" \
          "$guard_main_record" "$guard_scheduler_record" \
          "$guard_ai_service_record" "$guard_ai_timer_record"; then
        rollback_failure "persistent database writer guard was removed or changed"
      fi
      assert_database_writer_guard_dropins_loaded || \
        rollback_failure "database writer guard drop-ins were removed or unloaded"
    fi
  else
    verify_previous_main_health_or_stopped /api/health 15 2 || \
      rollback_failure "verify previous API state"
  fi
  current_sha="$(git -C "$PREVIOUS_CODE_ROOT" rev-parse HEAD 2>/dev/null)"
  if [ "$current_sha" != "$PREVIOUS_SHA" ]; then
    rollback_failure "verify previous Git revision"
  fi
  if [ "$SCHEDULER_UNIT_PRESENT" -eq 1 ] && \
    [ "$EXTERNAL_WRITER_BLOCKED" -eq 0 ] && \
    [ "$DATABASE_GUARD_MIGRATION_UNVERIFIED" -eq 0 ]; then
    systemctl is-active --quiet probiga-scheduler && \
      observed_scheduler_active=1
    systemctl is-enabled --quiet probiga-scheduler && \
      observed_scheduler_enabled=1
    if [ "$observed_scheduler_active" -ne "$PREVIOUS_SCHEDULER_ACTIVE" ]; then
      rollback_failure "restore probiga-scheduler active state"
    fi
    if [ "$observed_scheduler_enabled" -ne "$PREVIOUS_SCHEDULER_ENABLED" ]; then
      rollback_failure "restore probiga-scheduler enabled state"
    fi
  elif [ "$SCHEDULER_UNIT_TOUCHED" -eq 1 ] && \
    [ "$SCHEDULER_UNIT_PRESENT" -eq 0 ]; then
    if systemctl is-active --quiet probiga-scheduler; then
      rollback_failure "first-install scheduler remained active after rollback"
    fi
    if systemctl is-enabled --quiet probiga-scheduler; then
      rollback_failure "first-install scheduler remained enabled after rollback"
    fi
  fi
  assert_scheduler_triggers_quiescent || \
    rollback_failure "verify scheduler activation units remain quiescent"

  case "$DEPLOY_ARTIFACT_MODE" in
    ci-resolved-freeze-v1) guard_governance_runtime=prepared ;;
    static-wheel-lock-v2) guard_governance_runtime=controlled ;;
    *) rollback_failure "select the rollback governance runtime" ;;
  esac
  if [ "$rollback_failed" -eq 0 ] && \
    [ "$EXTERNAL_WRITER_BLOCKED" -eq 0 ] && \
    [ "$DATABASE_GUARD_MIGRATION_UNVERIFIED" -eq 0 ]; then
    if ! read -r guard_main_record guard_scheduler_record \
      guard_ai_service_record guard_ai_timer_record \
      < <(database_writer_guard_inventory) || \
      [ "$DATABASE_WRITER_RESTORE_PERSISTED" -ne 1 ] || \
      ! controlled_guard_restore_and_finalize "$EXPECTED_SHA" \
        "$guard_main_record" "$guard_scheduler_record" \
        "$guard_ai_service_record" "$guard_ai_timer_record" \
        "$guard_governance_runtime"; then
      rollback_failure "finalize the activation recovery journal"
    else
      DATABASE_WRITER_RESTORE_PERSISTED=0
      if [ -e "$ACTIVATION_UNIT_SNAPSHOT_DIR" ] || \
        [ -L "$ACTIVATION_UNIT_SNAPSHOT_DIR" ]; then
        activation_snapshot_remove_old_runtime_verified || \
          rollback_failure "remove the verified old-runtime activation journal"
      fi
    fi
  fi
  if [ "$rollback_failed" -ne 0 ]; then
    committed_phase="$(activation_snapshot_committed_phase_for_release \
      "$EXPECTED_SHA" 2>/dev/null)" || committed_phase=""
    case "$committed_phase" in
      old-runtime-verified|new-runtime-verified|finalized)
        echo "Verified runtime commit $committed_phase remains online; cleanup will resume on the next controlled recovery." >&2
        ;;
      *)
        if read -r guard_main_record guard_scheduler_record \
          guard_ai_service_record guard_ai_timer_record \
          < <(database_writer_guard_inventory); then
          controlled_guard_write_restore_file "$EXPECTED_SHA" \
            "$guard_main_record" "$guard_scheduler_record" \
            "$guard_ai_service_record" "$guard_ai_timer_record" || true
          controlled_guard_refence_after_restore_failure "$EXPECTED_SHA" \
            "$guard_main_record" "$guard_scheduler_record" \
            "$guard_ai_service_record" "$guard_ai_timer_record" || true
        fi
        ;;
    esac
  fi

  if [ "$rollback_failed" -ne 0 ]; then
    ACTIVE_INPUT_LOCK_SHA256=""
    ACTIVE_RESOLVED_FREEZE_SHA256=""
    ACTIVE_ADATA_SHA=""
    ACTIVE_ADATA_TREE_SHA256=""
    echo "Rollback verification failed" >&2
    write_receipt "ROLLBACK_FAILED" "$current_sha" || true
  elif [ "$DATABASE_GUARD_MIGRATION_UNVERIFIED" -eq 1 ]; then
    ACTIVE_INPUT_LOCK_SHA256="$PREVIOUS_INPUT_LOCK_SHA256"
    ACTIVE_RESOLVED_FREEZE_SHA256="$PREVIOUS_RESOLVED_FREEZE_SHA256"
    ACTIVE_ADATA_SHA="$PREVIOUS_ADATA_SHA"
    ACTIVE_ADATA_TREE_SHA256="$PREVIOUS_ADATA_TREE_SHA256"
    write_receipt "BLOCKED_DATABASE_GUARDS" "$PREVIOUS_SHA" || true
  elif [ "$EXTERNAL_WRITER_BLOCKED" -eq 1 ]; then
    ACTIVE_INPUT_LOCK_SHA256="$PREVIOUS_INPUT_LOCK_SHA256"
    ACTIVE_RESOLVED_FREEZE_SHA256="$PREVIOUS_RESOLVED_FREEZE_SHA256"
    ACTIVE_ADATA_SHA="$PREVIOUS_ADATA_SHA"
    ACTIVE_ADATA_TREE_SHA256="$PREVIOUS_ADATA_TREE_SHA256"
    write_receipt "BLOCKED_EXTERNAL_WRITER" "$PREVIOUS_SHA" || true
  else
    ACTIVE_INPUT_LOCK_SHA256="$PREVIOUS_INPUT_LOCK_SHA256"
    ACTIVE_RESOLVED_FREEZE_SHA256="$PREVIOUS_RESOLVED_FREEZE_SHA256"
    ACTIVE_ADATA_SHA="$PREVIOUS_ADATA_SHA"
    ACTIVE_ADATA_TREE_SHA256="$PREVIOUS_ADATA_TREE_SHA256"
    write_receipt "ROLLED_BACK" "$PREVIOUS_SHA" || true
  fi
  exit "$failed_status"
}
classify_component_release
if [ "$RELEASE_EXECUTION_SCOPE" = LINUX ]; then
  trap 'linux_release_failure "$?"' ERR
  trap 'linux_release_failure 143' TERM
  trap 'linux_release_failure 130' INT
  trap 'linux_release_failure 129' HUP
else
  trap 'rollback "$?" "$LINENO"' ERR
  trap 'rollback 143 "$LINENO"' TERM
  trap 'rollback 130 "$LINENO"' INT
  trap 'rollback 129 "$LINENO"' HUP
fi
# PREPARE: all network, dependency, and release validation work happens while
# the old API remains active. This phase must not mutate the live checkout.
CUTOVER_STEP=prebuild_release_space
prebuild_reclaim_release_space
CUTOVER_STEP=prepare_release
prepare_release
CUTOVER_STEP=prepare_native_research_job_schema
run_prepared_database_migration_tool \
  "$PREPARED_CODE_ROOT/tools/prepare_strategy_governance_schema.py" \
  --phase native-replay --writers-fenced
if [ "$RELEASE_EXECUTION_SCOPE" = LINUX ]; then
  CUTOVER_STEP=fast_release_schema_guard
  check_fast_release_schema
  publish_fast_component_ledger
  if [ "$RELEASE_SCOPE" = COORDINATED ]; then
    CUTOVER_STEP=ensure_inherited_qmt_windows_edge_activation
    ensure_qmt_windows_edge_activation 1
  else
    CUTOVER_STEP=preserve_qmt_windows_edge_activation
    log_release \
      "QMT Windows edge build preserved for Linux-scope fast release"
  fi
  CUTOVER_STEP=activate_linux_components
  activate_linux_release
  log_release "Linux activation complete sha=$EXPECTED_SHA"
  # This branch ends before schema preflight, writer fencing, task mutations,
  # Windows requests, grants and the coordinated rollback state machine.
  exit 0
fi
log_release "coordinated preparation and database gates starting"
# Every remaining release changes the reviewed runtime contract. Linux-only
# changes exited above using the complete current-to-target classification.
# PREPARE DATABASE: every production mode runs the same full read-only schema
# plan and strictly validates its JSON while all existing writers remain online.
# REQUIRED first stages its recoverable credential boundary; DEFERRED_DB without
# that boundary fails here before its service-stop branch can be entered.
CUTOVER_STEP=initial_database_schema_preflight
run_initial_database_schema_preflight
if [ "$STRATEGY_GOVERNANCE_MODE" = DEFERRED_DB ]; then
  deploy_deferred_database_release
fi
if [ "$PREVIOUS_SHA" = "$EXPECTED_SHA" ]; then
  CUTOVER_STEP=verify_production_database_boundary
  run_database_boundary_bootstrap verify
  if [ "$V2_FORWARD_PRESERVED_NO_RECEIPT_SHA" = "$EXPECTED_SHA" ]; then
    CUTOVER_STEP=finalize_preserved_no_receipt_request
    finalize_preserved_no_receipt_request
    trap - ERR TERM INT HUP
    if ! start_release_data_readiness_observer; then
      echo "Warning: release data readiness observer did not start" >&2
    fi
    exit 0
  fi
  if ! prepared_request_is_already_active; then
    echo "existing release SHA does not match the complete finalized request identity" >&2
    false
  fi
  CUTOVER_STEP=ensure_same_sha_qmt_windows_edge_activation
  QMT_EDGE_ACTIVATION_OUTPUT="$(controlled_guard_run_qmt_activation_tool \
    "$PREPARED_CODE_ROOT" "$RELEASE_VENV_ROOT/$EXPECTED_SHA" \
    "$EXPECTED_SHA" --activation-grant-latest)"
  printf '%s\n' "$QMT_EDGE_ACTIVATION_OUTPUT"
  printf '%s' "$QMT_EDGE_ACTIVATION_OUTPUT" | \
    controlled_guard_validate_qmt_activation_json \
      "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" "$EXPECTED_SHA" \
      activation-grant-latest
  ACTIVE_INPUT_LOCK_SHA256="$EXPECTED_INPUT_LOCK_SHA256"
  ACTIVE_RESOLVED_FREEZE_SHA256="$EXPECTED_RESOLVED_FREEZE_SHA256"
  ACTIVE_ADATA_SHA="$EXPECTED_ADATA_SHA"
  ACTIVE_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256"
  CUTOVER_STEP=write_idempotent_deployed_receipt
  trap '' TERM INT HUP
  if ! write_receipt DEPLOYED "$EXPECTED_SHA"; then
    trap 'rollback 143 "$LINENO"' TERM
    trap 'rollback 130 "$LINENO"' INT
    trap 'rollback 129 "$LINENO"' HUP
    false
  fi
  DEPLOY_SUCCEEDED=1
  trap - ERR TERM INT HUP
  if ! start_release_data_readiness_observer; then
    echo "Warning: release data readiness observer did not start" >&2
  fi
  exit 0
fi
GOVERNANCE_TASK_OLD_SOURCE="$(mktemp)"
chown "$SERVICE_USER:$SERVICE_USER" "$GOVERNANCE_TASK_OLD_SOURCE"
chmod 0600 "$GOVERNANCE_TASK_OLD_SOURCE"
CUTOVER_STEP=capture_strategy_governance_task_before_cutover
run_prepared_python_tool \
  "$PREPARED_CODE_ROOT/tools/add_strategy_governance_task.py" \
  --capture-snapshot "$GOVERNANCE_TASK_OLD_SOURCE"
test -s "$GOVERNANCE_TASK_OLD_SOURCE"
chown root:root "$GOVERNANCE_TASK_OLD_SOURCE"
chmod 0600 "$GOVERNANCE_TASK_OLD_SOURCE"
controlled_guard_assert_file "$GOVERNANCE_TASK_OLD_SOURCE" 600
CUTOVER_STEP=preflight_strategy_governance_rollback_channel
prepared_governance_snapshot verify "$GOVERNANCE_TASK_OLD_SOURCE"
QMT_ANNOUNCEMENT_TASK_OLD_SOURCE="$(mktemp)"
chown "$SERVICE_USER:$SERVICE_USER" "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE"
chmod 0600 "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE"
CUTOVER_STEP=capture_qmt_announcement_task_before_cutover
run_prepared_python_tool \
  "$PREPARED_CODE_ROOT/tools/add_qmt_announcement_task.py" \
  --capture-snapshot "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE"
test -s "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE"
chown root:root "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE"
chmod 0600 "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE"
controlled_guard_assert_file "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE" 600
CUTOVER_STEP=preflight_qmt_announcement_rollback_channel
prepared_qmt_announcement_snapshot verify \
  "$QMT_ANNOUNCEMENT_TASK_OLD_SOURCE"

# A coordinated contract change must hold the existing Windows writer before
# either scheduler is stopped. Unchanged QMT strategy bytes need no model reload.
LOCAL_SCHEDULER_INSTANCE_ID=""
LOCAL_SCHEDULER_PID=""
if [ "$SCHEDULER_UNIT_PRESENT" -eq 1 ]; then
  CUTOVER_STEP=capture_linux_scheduler_identity_before_stop
  LOCAL_SCHEDULER_PID="$(systemctl show probiga-scheduler \
    --property=MainPID --value)"
  [[ "$LOCAL_SCHEDULER_PID" =~ ^[1-9][0-9]*$ ]]
  LOCAL_SCHEDULER_HEARTBEAT_STATUS=0
  LOCAL_SCHEDULER_HEARTBEAT_OUTPUT="$(run_prepared_python_tool \
    "$PREPARED_CODE_ROOT/tools/check_scheduler_runtime_heartbeat.py" \
    --expected-build-sha "$PREVIOUS_SHA" \
    --expected-scheduler-pid "$LOCAL_SCHEDULER_PID")" || \
      LOCAL_SCHEDULER_HEARTBEAT_STATUS=$?
  printf '%s\n' "$LOCAL_SCHEDULER_HEARTBEAT_OUTPUT"
  test "$LOCAL_SCHEDULER_HEARTBEAT_STATUS" -eq 0
  LOCAL_SCHEDULER_INSTANCE_ID="$(
    printf '%s' "$LOCAL_SCHEDULER_HEARTBEAT_OUTPUT" | \
      "$BOOTSTRAP_PYTHON" -I -c \
        'import json,sys; p=json.load(sys.stdin); d=p.get("detail"); c=d.get("current") if isinstance(d,dict) else None; ok=p.get("status")=="PASS" and isinstance(c,dict) and c.get("pid")==int(sys.argv[1]) and isinstance(c.get("instance_id"),str) and c["instance_id"] and not any(ch.isspace() for ch in c["instance_id"]); print(c["instance_id"]) if ok else sys.exit(2)' \
        "$LOCAL_SCHEDULER_PID"
  )"
fi
if [ "$RELEASE_SCOPE" = COORDINATED ]; then
  CUTOVER_STEP=request_qmt_windows_edge_quiescence_before_service_stop
  prepare_qmt_windows_edge_handoff "$LOCAL_SCHEDULER_INSTANCE_ID"
fi
CUTOVER_STEP=stop_linux_scheduler_before_writer_quiescence
if [ "$SCHEDULER_UNIT_PRESENT" -eq 1 ]; then
  sudo systemctl stop probiga-scheduler
  ! systemctl is-active --quiet probiga-scheduler
  test ! -d "/proc/$LOCAL_SCHEDULER_PID"
  PRE_CUTOVER_SCHEDULER_STOPPED=1
fi
CUTOVER_STEP=verify_cross_host_writer_quiescence_before_api_stop
WRITER_EXCLUSION_ARGS=()
if [ -n "$LOCAL_SCHEDULER_INSTANCE_ID" ]; then
  WRITER_EXCLUSION_ARGS=(
    --exclude-instance-id "$LOCAL_SCHEDULER_INSTANCE_ID"
  )
fi
WRITER_QUIESCENCE_STATUS=0
WRITER_QUIESCENCE_OUTPUT="$(run_prepared_python_tool \
  "$PREPARED_CODE_ROOT/tools/trading_v3_layer4_maintenance.py" \
  wait-writers --timeout-seconds 30 --poll-seconds 5 \
    --fast-exit-if-zero "${WRITER_EXCLUSION_ARGS[@]}")" || WRITER_QUIESCENCE_STATUS=$?
printf '%s\n' "$WRITER_QUIESCENCE_OUTPUT"
if [ "$WRITER_QUIESCENCE_STATUS" -ne 0 ]; then
  (exit "$WRITER_QUIESCENCE_STATUS")
fi
printf '%s' "$WRITER_QUIESCENCE_OUTPUT" | "$BOOTSTRAP_PYTHON" -I -c \
  'import json,sys; p=json.load(sys.stdin); expected=[sys.argv[1]] if sys.argv[1] else []; ok=isinstance(p,dict) and p.get("status")=="ok" and p.get("ready") is True and p.get("live_writer_count")==0 and p.get("live_writers")==[] and p.get("zero_confirmations")==2 and p.get("excluded_instance_ids")==expected; raise SystemExit(0 if ok else 2)' \
  "$LOCAL_SCHEDULER_INSTANCE_ID"
CUTOVER_STEP=migrate_probiga_job_log_legacy_modes_after_writer_quiescence
migrate_legacy_flow_progress apply
migrate_probiga_job_log_legacy_modes

# CUTOVER: persist the exact pre-cutover activation journal before the first
# stop/disable.  A completed journal is always present before any writer state
# changes; the marker and permanent drop-ins then make an interrupted fence
# recoverable without trusting caller-supplied state.
CUTOVER_STEP=persist_database_writer_restore_journal
persist_database_writer_restore_journal
CUTOVER_STARTED=1
CUTOVER_STEP=commit_production_database_boundary
run_database_boundary_bootstrap commit
DATABASE_GUARD_MIGRATION_UNVERIFIED=1
CUTOVER_STEP=install_database_writer_guard_dropins
install_database_writer_guard_dropins
CUTOVER_STEP=persist_database_writer_guard
persist_database_writer_guard
DATABASE_WRITER_GUARD_PERSISTED=1
CUTOVER_STEP=load_database_writer_guard_dropins
sudo systemctl daemon-reload
assert_database_writer_guard_dropins_loaded

# Fence future writer claims and immediately re-prove the pre-cutover result.
# The only service stopped so far is the Linux scheduler; the old API remains
# online until this final atomic database fence succeeds.
CUTOVER_STEP=writer_fence_before_api_stop
WRITER_FENCE_STATUS=0
WRITER_FENCE_EXCLUSION_ARGS=()
if [ -n "$LOCAL_SCHEDULER_INSTANCE_ID" ]; then
  WRITER_FENCE_EXCLUSION_ARGS=(
    --exclude-instance-id "$LOCAL_SCHEDULER_INSTANCE_ID"
  )
fi
(
  cd "$PREPARED_CODE_ROOT"
  sudo -u "$SERVICE_USER" /usr/bin/env -i \
    PATH=/usr/sbin:/usr/bin:/sbin:/bin GIT_OPTIONAL_LOCKS=0 \
    PYTHONDONTWRITEBYTECODE=1 PYTHONSAFEPATH=1 \
    PROBIGA_DEPLOYMENT_MODE=production \
    PROBIGA_EXPECTED_GIT_SHA="$EXPECTED_SHA" \
    PROBIGA_COMPONENT_RELEASE_PATH="/var/lib/probiga/release-artifacts/$EXPECTED_SHA/component-release.json" \
    PROBIGA_BUILD_COMMIT_SHA="$EXPECTED_SHA" \
    PROBIGA_CODE_ROOT="$PREPARED_CODE_ROOT" \
    PROBIGA_EXPECTED_ADATA_SHA="$EXPECTED_ADATA_SHA" \
    PROBIGA_EXPECTED_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256" \
    PROBIGA_ADATA_SOURCE_DIR="$ADATA_SOURCE" \
    PROBIGA_RELEASE_TREE_SHA256="$EXPECTED_RELEASE_TREE_SHA256" \
    PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256="$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
    "PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
    "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python" -P \
    tools/add_trading_v3_tasks.py --fence-only \
      --require-no-live-scheduler-writers \
      --writer-drain-timeout-seconds 0 \
      --writer-drain-poll-seconds 5 \
      "${WRITER_FENCE_EXCLUSION_ARGS[@]}"
) || WRITER_FENCE_STATUS=$?
if [ "$WRITER_FENCE_STATUS" -ne 0 ]; then
  if [ "$WRITER_FENCE_STATUS" -eq 3 ]; then
    EXTERNAL_WRITER_BLOCKED=1
  fi
  false
fi

# Install the prevalidated runtime and governance schema/task, run the bounded
# daily close, then start and prove health/static.  The live checkout remains
# untouched.
CUTOVER_STEP=stop_auxiliary_writers
if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
  sudo systemctl disable "$AI_WORKER_TIMER"
  sudo systemctl disable "$AI_WORKER_SERVICE"
  sudo systemctl stop "$AI_WORKER_TIMER"
  sudo systemctl stop "$AI_WORKER_SERVICE"
  assert_ai_worker_writer_fence
fi
CUTOVER_STEP=stop_scheduler
if [ "$SCHEDULER_UNIT_PRESENT" -eq 1 ]; then
  sudo systemctl stop probiga-scheduler
  ! systemctl is-active --quiet probiga-scheduler
  sudo systemctl disable probiga-scheduler
fi
CUTOVER_STEP=stop_api
API_STOPPED=1
sudo systemctl disable "$MAIN_SERVICE"
sudo systemctl stop "$MAIN_SERVICE"
! systemctl is-enabled --quiet "$MAIN_SERVICE"
! systemctl is-active --quiet "$MAIN_SERVICE"
! systemctl is-enabled --quiet "$MAIN_SERVICE"
if [ "$SCHEDULER_UNIT_PRESENT" -eq 1 ]; then
  ! systemctl is-active --quiet probiga-scheduler
  ! systemctl is-enabled --quiet probiga-scheduler
fi
if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
  assert_ai_worker_writer_fence
fi
CUTOVER_STEP=select_strategy_governance_database_schema_phase
FENCED_STRATEGY_GOVERNANCE_SCHEMA_PHASE=""
select_fenced_strategy_governance_schema_phase
CUTOVER_STEP=prepare_strategy_governance_database_schema
DATABASE_FORWARD_MIGRATION_STARTED=1
if [ "$FENCED_STRATEGY_GOVERNANCE_SCHEMA_PHASE" = resume ]; then
  run_prepared_database_migration_tool \
    "$PREPARED_CODE_ROOT/tools/prepare_strategy_governance_schema.py" \
    --phase resume --writers-fenced
else
  test "$FENCED_STRATEGY_GOVERNANCE_SCHEMA_PHASE" = cutover
  run_prepared_database_migration_tool \
    "$PREPARED_CODE_ROOT/tools/prepare_strategy_governance_schema.py" \
    --phase cutover --writers-fenced
fi
CUTOVER_STEP=recover_strategy_governance_database_trust
run_prepared_database_migration_tool \
  "$PREPARED_CODE_ROOT/tools/prepare_strategy_governance_schema.py" \
  --phase recover
CUTOVER_STEP=stage_trading_v3_tasks_disabled
run_prepared_python_tool \
  "$PREPARED_CODE_ROOT/tools/add_trading_v3_tasks.py" \
  --writer-fence
CUTOVER_STEP=install_qmt_announcement_task_disabled
if ! run_prepared_python_tool \
  "$PREPARED_CODE_ROOT/tools/add_qmt_announcement_task.py" --disabled; then
  QMT_ANNOUNCEMENT_TASK_TOUCHED=1
  false
fi
QMT_ANNOUNCEMENT_TASK_TOUCHED=1
CUTOVER_STEP=install_qmt_operations_tasks_disabled
if ! run_prepared_python_tool \
  "$PREPARED_CODE_ROOT/tools/add_qmt_operations_tasks.py" --disabled; then
  QMT_ANNOUNCEMENT_TASK_TOUCHED=1
  false
fi
QMT_ANNOUNCEMENT_TASK_TOUCHED=1
# The immutable QMT reference and attestation tables do not exist on a first
# deployment until the privileged schema cutover above has completed.  Keep
# all reads and captures of those tables after the cutover validation.
CUTOVER_STEP=verify_qmt_local_history_provenance_schema_after_cutover
run_prepared_python_tool \
  "$PREPARED_CODE_ROOT/tools/migrate_qmt_local_history_provenance.py" \
  --check-via-primary
# A coordinated component transition owns the Windows hold/grant protocol.
# A full retry whose classified component scope remains LINUX keeps the existing
# Windows build; its scheduler is quiesced only for the database cutover and
# must not be rewritten to the Linux-only target identity.
if [ "$RELEASE_SCOPE" = COORDINATED ]; then
  CUTOVER_STEP=repair_qmt_windows_edge_activation
  ensure_qmt_windows_edge_activation
  # A deferred release still leaves a terminal grant for the background Windows
  # updater. A blocking release additionally proves the exact new heartbeat and
  # native bootstrap receipt before Linux service activation continues.
  CUTOVER_STEP=defer_qmt_windows_edge_release_bootstrap
  echo "QMT Windows edge bootstrap remains scheduler-owned" >&2
else
  CUTOVER_STEP=preserve_qmt_windows_edge_activation
  echo "QMT Windows edge build preserved for Linux-scope full release" >&2
fi
# QMT history readiness is checked by the scheduled consumer.
QMT_HISTORY_TARGET_TRADE_DATE=""
readonly QMT_HISTORY_TARGET_TRADE_DATE
CUTOVER_STEP=skip_qmt_announcement_data_validation
CUTOVER_STEP=install_runtime_units
install_prepared_dropins
CUTOVER_STEP=verify_installed_runtime_units
# ExecStart's `systemctl show` rendering varies across systemd releases and is
# not the installed unit source of truth. Compare the exact files here; the
# post-start /proc checks below independently prove the effective processes.
cmp --silent "$PREPARED_MAIN_DROPIN" \
  "$MAIN_RELEASE_DROPIN"
cmp --silent "$PREPARED_SCHEDULER_DROPIN" "$SCHEDULER_UNIT"
if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
  cmp --silent "$PREPARED_AI_WORKER_DROPIN" "$AI_WORKER_DROPIN"
fi
for legacy_main_dropin in "${LEGACY_MAIN_OVERRIDE_DROPINS[@]}"; do
  test ! -e "$legacy_main_dropin"
  test ! -L "$legacy_main_dropin"
done
cmp --silent "$PREPARED_SCHEDULER_RESOURCES" "$SCHEDULER_RESOURCE_DROPIN"
for legacy_scheduler_dropin in "${LEGACY_SCHEDULER_OVERRIDE_DROPINS[@]}"; do
  [ "$legacy_scheduler_dropin" != "$SCHEDULER_RESOURCE_DROPIN" ] || continue
  test ! -e "$legacy_scheduler_dropin"
  test ! -L "$legacy_scheduler_dropin"
done
activation_snapshot_set_phase "$EXPECTED_SHA" runtime-units-installed
CUTOVER_STEP=install_strategy_governance
DATABASE_FORWARD_MIGRATION_STARTED=1
if ! run_prepared_python_tool \
  "$PREPARED_CODE_ROOT/tools/add_strategy_governance_task.py" \
  --disabled --schema-prepared; then
  GOVERNANCE_TASK_TOUCHED=1
  false
fi
GOVERNANCE_TASK_TOUCHED=1
CUTOVER_STEP=run_strategy_governance
GOVERNANCE_HEALTH_DISPOSITION=skipped
CUTOVER_STEP=enable_strategy_governance_task
run_prepared_python_tool \
  "$PREPARED_CODE_ROOT/tools/add_strategy_governance_task.py" \
  --schema-prepared
CUTOVER_STEP=publish_changed_scheduler_task_contracts
capture_and_apply_scheduler_task_release
CUTOVER_STEP=restore_qmt_user_enabled_policy
prepared_qmt_announcement_snapshot restore-enabled-policy \
  "$ACTIVATION_QMT_ANNOUNCEMENT_OLD_SNAPSHOT"
GOVERNANCE_TASK_NEW_SOURCE="$(mktemp)"
chown "$SERVICE_USER:$SERVICE_USER" "$GOVERNANCE_TASK_NEW_SOURCE"
chmod 0600 "$GOVERNANCE_TASK_NEW_SOURCE"
CUTOVER_STEP=capture_strategy_governance_task_after_enable
run_prepared_python_tool \
  "$PREPARED_CODE_ROOT/tools/add_strategy_governance_task.py" \
  --capture-snapshot "$GOVERNANCE_TASK_NEW_SOURCE"
activation_snapshot_install_governance_new "$GOVERNANCE_TASK_NEW_SOURCE"
QMT_ANNOUNCEMENT_TASK_NEW_SOURCE="$(mktemp)"
chown "$SERVICE_USER:$SERVICE_USER" "$QMT_ANNOUNCEMENT_TASK_NEW_SOURCE"
chmod 0600 "$QMT_ANNOUNCEMENT_TASK_NEW_SOURCE"
CUTOVER_STEP=capture_qmt_announcement_task_after_policy_restore
run_prepared_python_tool \
  "$PREPARED_CODE_ROOT/tools/add_qmt_announcement_task.py" \
  --capture-snapshot "$QMT_ANNOUNCEMENT_TASK_NEW_SOURCE"
activation_snapshot_install_qmt_announcement_new \
  "$QMT_ANNOUNCEMENT_TASK_NEW_SOURCE"
prepared_governance_snapshot verify "$ACTIVATION_GOVERNANCE_NEW_SNAPSHOT"
prepared_qmt_announcement_snapshot verify \
  "$ACTIVATION_QMT_ANNOUNCEMENT_NEW_SNAPSHOT"
CUTOVER_STEP=record_strategy_governance_trade_date
GOVERNANCE_TRADE_DATE="$QMT_HISTORY_TARGET_TRADE_DATE"
CUTOVER_STEP=verify_strategy_governance_before_start
CUTOVER_STEP=daemon_reload
sudo systemctl daemon-reload
assert_database_writer_guard_dropins_loaded
CUTOVER_STEP=verify_scheduler_dropins
MAIN_DROPIN_PATHS="$(systemctl show "$MAIN_SERVICE" \
  --property=DropInPaths --value)"
case " $MAIN_DROPIN_PATHS " in
  *" $MAIN_RELEASE_DROPIN "*) ;;
  *)
    printf 'main_identity missing_release_dropin=%q\n' \
      "$MAIN_DROPIN_PATHS" >&2
    false
    ;;
esac
for main_dropin_path in $MAIN_DROPIN_PATHS; do
  case "$main_dropin_path" in
    "$MAIN_RELEASE_DROPIN"|"$MAIN_LIMITS_DROPIN"|\
    "$MAIN_MARKET_RADAR_DROPIN"|"$MAIN_SERVICE_USER_DROPIN"|\
    "$MAIN_DATABASE_WRITER_GUARD_DROPIN") ;;
    *)
      printf 'main_identity unexpected_dropin=%q\n' \
        "$main_dropin_path" >&2
      false
      ;;
  esac
done
SCHEDULER_DROPIN_PATHS="$(systemctl show probiga-scheduler \
  --property=DropInPaths --value)"
EXPECTED_SCHEDULER_DROPIN_PATHS="$SCHEDULER_DATABASE_WRITER_GUARD_DROPIN"
if sudo test -f "$SCHEDULER_LIMITS_DROPIN"; then
  # This root-owned operational drop-in supplies production resource/runtime
  # limits. The release resource policy overrides the obsolete memory slice.
  # Live process checks below independently prove code,
  # revision, adata, interpreter and script identity.
  EXPECTED_SCHEDULER_DROPIN_PATHS="$SCHEDULER_DATABASE_WRITER_GUARD_DROPIN $SCHEDULER_LIMITS_DROPIN"
fi
EXPECTED_SCHEDULER_DROPIN_PATHS="$EXPECTED_SCHEDULER_DROPIN_PATHS $SCHEDULER_RESOURCE_DROPIN"
assert_scheduler_resources
if [ "$SCHEDULER_DROPIN_PATHS" != "$EXPECTED_SCHEDULER_DROPIN_PATHS" ]; then
  printf 'scheduler_identity unexpected_dropins=%q\n' \
    "$SCHEDULER_DROPIN_PATHS" >&2
  false
fi
CUTOVER_STEP=sync_activation_journal_before_guard_removal
read -r ACTIVATION_MAIN_RECORD ACTIVATION_SCHEDULER_RECORD \
  ACTIVATION_AI_SERVICE_RECORD ACTIVATION_AI_TIMER_RECORD \
  < <(database_writer_guard_inventory)
controlled_guard_sync_activation_journal "$EXPECTED_SHA" \
  "$ACTIVATION_MAIN_RECORD" "$ACTIVATION_SCHEDULER_RECORD" \
  "$ACTIVATION_AI_SERVICE_RECORD" "$ACTIVATION_AI_TIMER_RECORD"
CUTOVER_STEP=remove_database_writer_guard_after_full_prestart
remove_database_writer_guard_after_recovery
DATABASE_WRITER_GUARD_PERSISTED=0
DATABASE_GUARD_MIGRATION_UNVERIFIED=0
CUTOVER_STEP=start_api
if [ "$PREVIOUS_MAIN_ENABLED" -eq 1 ]; then
  sudo systemctl enable "$MAIN_SERVICE"
else
  sudo systemctl disable "$MAIN_SERVICE"
fi
sudo systemctl start "$MAIN_SERVICE"
CUTOVER_STEP=enable_scheduler
sudo systemctl enable probiga-scheduler
CUTOVER_STEP=start_scheduler
sudo systemctl restart probiga-scheduler
CUTOVER_STEP=verify_api_process
SERVICE_MAIN_PID="$(systemctl show "$MAIN_SERVICE" --property=MainPID --value)"
case "$SERVICE_MAIN_PID" in
  ''|0|*[!0-9]*)
    echo "probiga did not expose a valid main PID after restart" >&2
    false
    ;;
esac
grep -zFx -- 'API_EMBEDDED_SCHEDULER_ENABLED=false' \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_EXPECTED_GIT_SHA=$EXPECTED_SHA" \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_BUILD_COMMIT_SHA=$EXPECTED_SHA" \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_CODE_ROOT=$PREPARED_CODE_ROOT" \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT" \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_EXPECTED_ADATA_SHA=$EXPECTED_ADATA_SHA" \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
grep -zFx -- \
  "PROBIGA_EXPECTED_ADATA_TREE_SHA256=$EXPECTED_ADATA_TREE_SHA256" \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_ADATA_SOURCE_DIR=$ADATA_SOURCE" \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_RELEASE_TREE_SHA256=$EXPECTED_RELEASE_TREE_SHA256" \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
grep -zFx -- \
  "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
grep -zFx -- 'PYTHONSAFEPATH=1' \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
grep -zFx -- "PYTHONPATH=$ADATA_SOURCE:$PREPARED_CODE_ROOT" \
  "/proc/$SERVICE_MAIN_PID/environ" >/dev/null
mapfile -d '' -t MAIN_CMDLINE < "/proc/$SERVICE_MAIN_PID/cmdline"
case "${MAIN_CMDLINE[0]}" in
  "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python"|\
  "$EXPECTED_VENV_TARGET/bin/python") ;;
  *)
    printf 'main_identity unexpected_argv0=%q\n' "${MAIN_CMDLINE[0]}" >&2
    false
    ;;
esac
test "${MAIN_CMDLINE[1]}" = -P
test "${MAIN_CMDLINE[2]}" = -m
test "${MAIN_CMDLINE[3]}" = uvicorn
test "${MAIN_CMDLINE[4]}" = server.api.main:app
test "${MAIN_CMDLINE[5]}" = --app-dir
test "${MAIN_CMDLINE[6]}" = "$PREPARED_CODE_ROOT"
test "${MAIN_CMDLINE[7]}" = --host
test "${MAIN_CMDLINE[8]}" = 127.0.0.1
test "${MAIN_CMDLINE[9]}" = --port
test "${MAIN_CMDLINE[10]}" = 8000
test "${#MAIN_CMDLINE[@]}" -eq 11
CUTOVER_STEP=verify_scheduler_process
SCHEDULER_MAIN_PID="$(systemctl show probiga-scheduler --property=MainPID --value)"
case "$SCHEDULER_MAIN_PID" in
  ''|0|*[!0-9]*)
    echo "probiga-scheduler did not expose a valid main PID after restart" >&2
    false
    ;;
esac
grep -zFx -- 'API_EMBEDDED_SCHEDULER_ENABLED=false' \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- 'PROBIGA_SCHEDULER_EXECUTOR_ROLE=linux_standalone' \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- 'PROBIGA_STRATEGY_GOVERNANCE_MODE=REQUIRED' \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_EXPECTED_GIT_SHA=$EXPECTED_SHA" \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_BUILD_COMMIT_SHA=$EXPECTED_SHA" \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_CODE_ROOT=$PREPARED_CODE_ROOT" \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_JOB_LOG_ROOT=$PROBIGA_JOB_LOG_ROOT" \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_EXPECTED_ADATA_SHA=$EXPECTED_ADATA_SHA" \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- \
  "PROBIGA_EXPECTED_ADATA_TREE_SHA256=$EXPECTED_ADATA_TREE_SHA256" \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_ADATA_SOURCE_DIR=$ADATA_SOURCE" \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- "PROBIGA_RELEASE_TREE_SHA256=$EXPECTED_RELEASE_TREE_SHA256" \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- \
  "PROBIGA_EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256=$EXPECTED_ADAPTER_REGISTRY_SEAL_SHA256" \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
grep -zFx -- 'PYTHONSAFEPATH=1' \
  "/proc/$SCHEDULER_MAIN_PID/environ" >/dev/null
# The installed unit was already byte-compared with its prepared source, which
# pins PYTHONPATH twice (Environment and /usr/bin/env).  Verify the live
# interpreter and script directly here; /proc environ can omit PYTHONPATH after
# interpreter startup on this production image even though the unit is exact.
mapfile -d '' -t SCHEDULER_CMDLINE < "/proc/$SCHEDULER_MAIN_PID/cmdline"
case "${SCHEDULER_CMDLINE[0]}" in
  "$RELEASE_VENV_ROOT/$EXPECTED_SHA/bin/python"|\
  "$EXPECTED_VENV_TARGET/bin/python") ;;
  *)
    printf 'scheduler_identity unexpected_argv0=%q\n' \
      "${SCHEDULER_CMDLINE[0]}" >&2
    false
    ;;
esac
test "${SCHEDULER_CMDLINE[1]}" = -P
test "${SCHEDULER_CMDLINE[2]}" = \
  "$PREPARED_CODE_ROOT/tools/run_scheduler_daemon.py"
CUTOVER_STEP=wait_for_first_scheduler_heartbeat
SCHEDULER_HEARTBEAT_READY=0
for _heartbeat_attempt in $(seq 1 "$HEARTBEAT_RETRIES"); do
  if SCHEDULER_HEARTBEAT_OUTPUT="$(run_prepared_python_tool \
      "$PREPARED_CODE_ROOT/tools/check_scheduler_runtime_heartbeat.py" \
      --expected-build-sha "$EXPECTED_SHA" \
      --expected-scheduler-pid "$SCHEDULER_MAIN_PID")"; then
    printf '%s\n' "$SCHEDULER_HEARTBEAT_OUTPUT"
    SCHEDULER_HEARTBEAT_READY=1
    break
  fi
  if [ "$_heartbeat_attempt" -lt "$HEARTBEAT_RETRIES" ]; then
    sleep "$HEARTBEAT_INTERVAL"
  fi
done
if [ "$SCHEDULER_HEARTBEAT_READY" -ne 1 ]; then
  printf '%s\n' "$SCHEDULER_HEARTBEAT_OUTPUT" >&2
fi
test "$SCHEDULER_HEARTBEAT_READY" -eq 1
CUTOVER_STEP=record_strategy_governance_scheduler_heartbeat
CUTOVER_STEP=verify_health
HEALTH_RESPONSE="$(mktemp)"
if ! curl --fail-with-body --silent --show-error --retry "$HEALTH_RETRIES" \
  --retry-all-errors --retry-delay "$HEALTH_INTERVAL" --retry-connrefused \
  --output "$HEALTH_RESPONSE" http://127.0.0.1/api/health; then
  cat "$HEALTH_RESPONSE" >&2
  rm -f "$HEALTH_RESPONSE"
  false
fi
cat "$HEALTH_RESPONSE"
rm -f "$HEALTH_RESPONSE"
HEALTH_RESPONSE=""
sudo systemctl is-active --quiet "$MAIN_SERVICE"
if [ "$PREVIOUS_MAIN_ENABLED" -eq 1 ]; then
  systemctl is-enabled --quiet "$MAIN_SERVICE"
else
  ! systemctl is-enabled --quiet "$MAIN_SERVICE"
fi
point_static_release_to_checkout "$PREPARED_CODE_ROOT"
assert_nginx_static_matches_checkout "$PREPARED_CODE_ROOT"
systemctl is-active --quiet probiga-scheduler
systemctl is-enabled --quiet probiga-scheduler
if [ "$AI_WORKER_UNIT_PRESENT" -eq 1 ]; then
  CUTOVER_STEP=restore_ai_worker_previous_state
  restore_ai_worker_previous_state
  assert_ai_worker_runtime "$EXPECTED_SHA" \
    "$RELEASE_VENV_ROOT/$EXPECTED_SHA" "$PREPARED_CODE_ROOT"
  assert_ai_worker_previous_state_restored
fi
CUTOVER_STEP=verify_scheduler_triggers_quiescent
assert_scheduler_triggers_quiescent
CUTOVER_STEP=verify_changed_scheduler_task_contracts
validate_prepared_scheduler_task_release
if ! prune_release_venvs "$EXPECTED_SHA" "$PREVIOUS_RELEASE_REVISION"; then
  echo "Warning: release venv cleanup failed before final verification" >&2
fi
if ! prune_code_releases "$PREPARED_CODE_ROOT" "$PREVIOUS_CODE_ROOT"; then
  echo "Warning: immutable code release cleanup failed before final verification" >&2
fi
if ! prune_release_temp_files; then
  echo "Warning: release temp cleanup failed before final verification" >&2
fi
CUTOVER_STEP=verify_post_prune_release_identity
release_identity_check 1 "$PREPARED_CODE_ROOT"
CUTOVER_STEP=verify_post_prune_health
HEALTH_RESPONSE="$(mktemp)"
if ! curl --fail-with-body --silent --show-error --retry "$HEALTH_RETRIES" \
  --retry-all-errors --retry-delay "$HEALTH_INTERVAL" --retry-connrefused \
  --output "$HEALTH_RESPONSE" http://127.0.0.1/api/health; then
  cat "$HEALTH_RESPONSE" >&2
  rm -f "$HEALTH_RESPONSE"
  HEALTH_RESPONSE=""
  false
fi
cat "$HEALTH_RESPONSE"
rm -f "$HEALTH_RESPONSE"
HEALTH_RESPONSE=""
curl --fail-with-body --silent --show-error --retry "$HEALTH_RETRIES" \
  --retry-all-errors --retry-delay "$HEALTH_INTERVAL" --retry-connrefused \
  http://127.0.0.1/api/health/runtime >/dev/null
CUTOVER_STEP=skip_market_data_api_smokes
ACTIVE_INPUT_LOCK_SHA256="$EXPECTED_INPUT_LOCK_SHA256"
ACTIVE_RESOLVED_FREEZE_SHA256="$EXPECTED_RESOLVED_FREEZE_SHA256"
ACTIVE_ADATA_SHA="$EXPECTED_ADATA_SHA"
ACTIVE_ADATA_TREE_SHA256="$EXPECTED_ADATA_TREE_SHA256"
CUTOVER_STEP=persist_deployed_receipt_pending
persist_deployed_receipt_pending
CUTOVER_STEP=finalize_activation_journal
controlled_guard_finalize_successful_activation "$EXPECTED_SHA" \
  "$ACTIVATION_MAIN_RECORD" "$ACTIVATION_SCHEDULER_RECORD" \
  "$ACTIVATION_AI_SERVICE_RECORD" "$ACTIVATION_AI_TIMER_RECORD"
CUTOVER_STEP=write_verified_activation_receipt
publish_deployed_receipt_pending "$EXPECTED_SHA"
DEPLOY_SUCCEEDED=1
trap '' TERM INT HUP
CUTOVER_STEP=remove_finalized_activation_journal
activation_snapshot_remove_finalized_before_deploy
trap - ERR TERM INT HUP
if ! start_release_data_readiness_observer; then
  echo "Warning: release data readiness observer did not start" >&2
fi
df -h / >&2
