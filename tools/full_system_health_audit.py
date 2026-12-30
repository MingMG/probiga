#!/usr/bin/env python3
"""ProBigA Full-System Health, Semantic API & 4-Gate Release Audit Tool.

Usage:
    python -B tools/full_system_health_audit.py --all-gates
    python -B tools/full_system_health_audit.py --base-url http://127.0.0.1:18000 --trade-date 2026-12-30
"""
from __future__ import annotations

import argparse
import ast
import concurrent.futures
import json
import os
import shutil
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _load_dotenv_into_env(root: Path) -> None:
    env_file = root / ".env"
    if not env_file.is_file():
        return
    try:
        for raw in env_file.read_text(encoding="utf-8-sig").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            if k:
                os.environ.setdefault(k, v)
    except OSError:
        pass


def _scan_function_unbound_locals(fn_node: ast.AST, rel_path: str) -> list[tuple[str, int, str, str]]:
    """Detect definite use-before-assignment local variables (UnboundLocalError)."""
    findings: list[tuple[str, int, str, str]] = []
    assigned: set[str] = set()
    args = {
        a.arg
        for a in (
            fn_node.args.posonlyargs + fn_node.args.args + fn_node.args.kwonlyargs
        )
    }
    if fn_node.args.vararg:
        args.add(fn_node.args.vararg.arg)
    if fn_node.args.kwarg:
        args.add(fn_node.args.kwarg.arg)
    globals_nonlocals: set[str] = set()

    def collect_assigned(node: ast.AST) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                assigned.add(node.name)
            return
        # Python 3 comprehensions have their own scope; only NamedExpr binds enclosing locals.
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            for sub in ast.walk(node):
                if isinstance(sub, ast.NamedExpr) and isinstance(sub.target, ast.Name):
                    assigned.add(sub.target.id)
            return
        if isinstance(node, (ast.Global, ast.Nonlocal)):
            globals_nonlocals.update(node.names)
            return
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            assigned.add(node.id)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                assigned.add(alias.asname or alias.name.split(".")[0])
        elif isinstance(node, ast.ExceptHandler) and node.name:
            assigned.add(node.name)
        for ch in ast.iter_child_nodes(node):
            collect_assigned(ch)

    for stmt in fn_node.body:
        collect_assigned(stmt)
    locals_only = assigned - args - globals_nonlocals
    if not locals_only:
        return findings

    def add_target(target: ast.AST, cur_def: set[str]) -> None:
        for n in ast.walk(target):
            if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store):
                cur_def.add(n.id)

    def check_expr(node: ast.AST | None, cur_def: set[str], record: bool) -> None:
        if node is None or isinstance(
            node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)
        ):
            return
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            comp_def = set(cur_def)
            for gen in node.generators:
                check_expr(gen.iter, comp_def, record)
                for t in ast.walk(gen.target):
                    if isinstance(t, ast.Name):
                        comp_def.add(t.id)
                for cond in gen.ifs:
                    check_expr(cond, comp_def, record)
            if isinstance(node, ast.DictComp):
                check_expr(node.key, comp_def, record)
                check_expr(node.value, comp_def, record)
            else:
                check_expr(node.elt, comp_def, record)
            return
        if isinstance(node, ast.NamedExpr):
            check_expr(node.value, cur_def, record)
            cur_def.add(node.target.id)
            return
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            if record and node.id in locals_only and node.id not in cur_def:
                findings.append((rel_path, node.lineno, fn_node.name, node.id))
            return
        for ch in ast.iter_child_nodes(node):
            check_expr(ch, cur_def, record)

    def block_terminates(stmts: list[ast.stmt]) -> bool:
        return any(isinstance(s, (ast.Return, ast.Raise, ast.Break, ast.Continue)) for s in stmts)

    def walk_block(stmts: list[ast.stmt], cur_def: set[str], record: bool) -> set[str]:
        d = set(cur_def)
        for st in stmts:
            if isinstance(st, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                d.add(st.name)
            elif isinstance(st, ast.Assign):
                check_expr(st.value, d, record)
                for t in st.targets:
                    if not isinstance(t, ast.Name):
                        check_expr(t, d, record)
                    add_target(t, d)
            elif isinstance(st, ast.AnnAssign):
                if st.value is not None:
                    check_expr(st.value, d, record)
                    add_target(st.target, d)
            elif isinstance(st, ast.AugAssign):
                if record and isinstance(st.target, ast.Name) and st.target.id in locals_only and st.target.id not in d:
                    findings.append((rel_path, st.lineno, fn_node.name, st.target.id))
                check_expr(st.target, d, record)
                check_expr(st.value, d, record)
                add_target(st.target, d)
            elif isinstance(st, (ast.Import, ast.ImportFrom)):
                for alias in st.names:
                    d.add(alias.asname or alias.name.split(".")[0])
            elif isinstance(st, ast.If):
                check_expr(st.test, d, record)
                d1 = walk_block(st.body, d, record)
                d2 = walk_block(st.orelse, d, record) if st.orelse else set(d)
                d = d1 | d2
            elif isinstance(st, (ast.For, ast.AsyncFor)):
                check_expr(st.iter, d, record)
                d_loop = set(d)
                add_target(st.target, d_loop)
                # Two-pass loop body: pass 1 collects loop-carried vars, pass 2 checks definitely-unbound reads.
                d_after_one = walk_block(st.body, d_loop, record=False)
                d1 = walk_block(st.body, d_loop | d_after_one, record=record)
                d2 = walk_block(st.orelse, d, record) if st.orelse else set(d)
                d = d | d1 | d2
            elif isinstance(st, ast.While):
                check_expr(st.test, d, record)
                d_after_one = walk_block(st.body, d, record=False)
                d1 = walk_block(st.body, d | d_after_one, record=record)
                d2 = walk_block(st.orelse, d, record) if st.orelse else set(d)
                d = d | d1 | d2
            elif isinstance(st, (ast.With, ast.AsyncWith)):
                d_w = set(d)
                for item in st.items:
                    check_expr(item.context_expr, d_w, record)
                    if item.optional_vars:
                        add_target(item.optional_vars, d_w)
                d = walk_block(st.body, d_w, record)
            elif isinstance(st, ast.Try):
                d_try = walk_block(st.body, d, record)
                body_exits = block_terminates(st.body)
                d_out = set() if body_exits else set(d_try)
                any_handler_falls_through = False
                for h in st.handlers:
                    dh = set(d_try)
                    if h.name:
                        dh.add(h.name)
                    dh_end = walk_block(h.body, dh, record)
                    if not block_terminates(h.body):
                        any_handler_falls_through = True
                        d_out |= dh_end
                if st.orelse and not body_exits:
                    d_out |= walk_block(st.orelse, d_try, record)
                if st.finalbody:
                    d_out = walk_block(st.finalbody, d_out or d_try, record)
                if body_exits and not any_handler_falls_through:
                    return d_out or d_try
                d = d_out or d_try
            elif isinstance(st, (ast.Return, ast.Raise)):
                check_expr(getattr(st, "value", None) or getattr(st, "exc", None), d, record)
                return d
            else:
                check_expr(st, d, record)
        return d

    walk_block(fn_node.body, set(args), record=True)
    return findings


def run_static_code_gate(repo_root: Path) -> dict:
    """Gate 1: AST syntax + strict UnboundLocalError scan across server/biz/tools + JS check."""
    py_count = 0
    syntax_errors: list[tuple[str, str]] = []
    unbound_errors: list[tuple[str, int, str, str]] = []
    for sub in ("server", "biz", "tools"):
        base = repo_root / sub
        if not base.is_dir():
            continue
        for fp in base.rglob("*.py"):
            if "__pycache__" in fp.parts:
                continue
            py_count += 1
            rel = str(fp.relative_to(repo_root)).replace("\\", "/")
            try:
                tree = ast.parse(fp.read_text(encoding="utf-8-sig"), filename=str(fp))
            except Exception as exc:
                syntax_errors.append((rel, str(exc)))
                continue
            for node in ast.walk(tree):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    unbound_errors.extend(_scan_function_unbound_locals(node, rel))

    js_count = 0
    js_errors: list[str] = []
    node_bin = shutil.which("node")
    js_dir = repo_root / "server" / "static" / "js"
    if node_bin and js_dir.is_dir():
        for fp in js_dir.rglob("*.js"):
            js_count += 1
            cp = subprocess.run([node_bin, "--check", str(fp)], capture_output=True, text=True, timeout=15, check=False)
            if cp.returncode != 0:
                js_errors.append(str(fp.relative_to(repo_root)).replace("\\", "/"))

    passed = not syntax_errors and not unbound_errors and not js_errors
    return {
        "gate": "static_code",
        "result": "PASS" if passed else "FAIL",
        "py_files": py_count,
        "js_files": js_count,
        "syntax_errors": syntax_errors[:10],
        "unbound_errors": unbound_errors[:20],
        "js_errors": js_errors[:10],
    }


def run_battle_chain_gate(trade_date: str) -> dict:
    """Gate 3: Verify unified battle bundle Web/WeCom parity and active strategy contract."""
    try:
        from server.api.routers._engine import get_engine
        from server.common.battle_chain_delivery import load_unified_battle_bundle

        bundle = load_unified_battle_bundle(get_engine(), trade_date=trade_date)
        st = str(bundle.get("status") or "")
        sha = str(bundle.get("content_sha256") or "")
        ok = st == "READY" and len(sha) >= 12
        return {
            "gate": "battle_chain",
            "result": "PASS" if ok else "FAIL",
            "status": st,
            "trade_date": bundle.get("trade_date"),
            "content_sha256": sha,
        }
    except Exception as exc:
        return {"gate": "battle_chain", "result": "FAIL", "error": f"{type(exc).__name__}: {exc}"}


def run_runtime_parity_gate(checkouts: list[Path]) -> dict:
    """Gate 4: Verify co-located production checkouts (HEAD parity, DIRTY=0, PYC=0) & dual scheduler heartbeats."""
    checkout_rows = []
    shas = set()
    issues: list[str] = []
    for path in checkouts:
        if not path.is_dir():
            continue
        head = subprocess.run(["git", "-C", str(path), "rev-parse", "HEAD"], capture_output=True, text=True, timeout=10, check=False).stdout.strip().lower()
        dirty = len([ln for ln in subprocess.run(["git", "-C", str(path), "status", "--porcelain"], capture_output=True, text=True, timeout=10, check=False).stdout.splitlines() if ln.strip()])
        pyc = sum(1 for _ in path.rglob("*.pyc"))
        checkout_rows.append({"path": str(path), "sha": head[:8], "dirty": dirty, "pyc": pyc})
        if head:
            shas.add(head)
        if dirty > 0:
            issues.append(f"{path.name}:dirty={dirty}")
        if pyc > 0:
            issues.append(f"{path.name}:pyc={pyc}")
    if len(shas) > 1:
        issues.append(f"checkout_sha_mismatch:{sorted(s[:8] for s in shas)}")

    expected_sha = next(iter(shas), "")
    heartbeats = []
    try:
        from server.api.routers import hot_data as hd

        rows = hd._read_sql(
            "SELECT executor_role, pid, build_sha, TIMESTAMPDIFF(SECOND, heartbeat_at, NOW()) AS age_s "
            "FROM st_scheduler_runtime ORDER BY heartbeat_at DESC LIMIT 6"
        )
        seen_roles: dict[str, dict] = {}
        for r in rows:
            role = str(r.get("executor_role") or "")
            if role and role not in seen_roles:
                seen_roles[role] = {
                    "role": role,
                    "pid": r.get("pid"),
                    "sha": str(r.get("build_sha") or "")[:8],
                    "full_sha": str(r.get("build_sha") or "").lower(),
                    "age_s": int(r.get("age_s") or 0),
                }
        heartbeats = list(seen_roles.values())
        for req_role in ("linux_standalone", "qmt_windows_edge"):
            hb = seen_roles.get(req_role)
            if not hb:
                issues.append(f"missing_heartbeat:{req_role}")
            else:
                if hb["age_s"] > 180:
                    issues.append(f"stale_heartbeat:{req_role}:{hb['age_s']}s")
                if expected_sha and hb["full_sha"] != expected_sha:
                    issues.append(f"sha_mismatch:{req_role}:{hb['sha']}!={expected_sha[:8]}")
    except Exception as exc:
        issues.append(f"heartbeat_query_error:{type(exc).__name__}")

    return {
        "gate": "runtime_parity",
        "result": "PASS" if not issues else "FAIL",
        "checkouts": checkout_rows,
        "heartbeats": [{k: v for k, v in h.items() if k != "full_sha"} for h in heartbeats],
        "issues": issues,
    }


def _check_endpoint(base_url: str, spec: dict, timeout: float = 30.0, admin_token: str = "", insecure: bool = False) -> dict:
    path = spec["path"]
    url = base_url.rstrip("/") + path
    t0 = time.time()
    headers = {"Accept": "application/json"}
    if admin_token:
        headers["X-ProBigA-Admin-Token"] = admin_token
    ctx = ssl._create_unverified_context() if insecure else None
    try:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            raw = resp.read()
            ms = round((time.time() - t0) * 1000)
            status = resp.status
            ct = resp.headers.get("Content-Type", "")
    except urllib.error.HTTPError as exc:
        ms = round((time.time() - t0) * 1000)
        return {
            "name": spec["name"],
            "group": spec["group"],
            "path": path,
            "http": exc.code,
            "ms": ms,
            "result": "FAIL",
            "detail": f"HTTP {exc.code}",
        }
    except Exception as exc:
        ms = round((time.time() - t0) * 1000)
        return {
            "name": spec["name"],
            "group": spec["group"],
            "path": path,
            "http": 0,
            "ms": ms,
            "result": "FAIL",
            "detail": str(exc)[:120],
        }

    if spec.get("expect_html"):
        ok = status == 200 and len(raw) > 200
        return {
            "name": spec["name"],
            "group": spec["group"],
            "path": path,
            "http": status,
            "ms": ms,
            "result": "PASS" if ok else "FAIL",
            "detail": f"html_bytes={len(raw)}",
        }

    try:
        data = json.loads(raw.decode("utf-8", "replace"))
    except Exception:
        return {
            "name": spec["name"],
            "group": spec["group"],
            "path": path,
            "http": status,
            "ms": ms,
            "result": "FAIL",
            "detail": f"non-JSON response ({ct}): {raw[:80]!r}",
        }

    check_fn = spec.get("check")
    if check_fn:
        try:
            verdict, msg = check_fn(data)
        except Exception as exc:
            verdict, msg = "FAIL", f"assertion error: {exc}"
    else:
        verdict, msg = ("PASS", "ok") if status == 200 else ("FAIL", f"HTTP {status}")

    return {
        "name": spec["name"],
        "group": spec["group"],
        "path": path,
        "http": status,
        "ms": ms,
        "result": verdict,
        "detail": msg,
    }


def build_specs(td: str) -> list[dict]:
    def _nonempty_list(key: str):
        def _fn(d):
            val = d.get(key) if isinstance(d, dict) else d
            n = len(val) if isinstance(val, (list, dict)) else 0
            return ("PASS" if n > 0 else "WARN"), f"{key}={n}"
        return _fn

    def _has_data_or_rows(d):
        if isinstance(d, list):
            return ("PASS" if len(d) > 0 else "WARN"), f"list={len(d)}"
        if isinstance(d, dict):
            for k in ("data", "rows", "items", "tasks", "bars", "strategies", "positions", "orders"):
                v = d.get(k)
                if isinstance(v, list):
                    return ("PASS" if len(v) > 0 else "WARN"), f"{k}={len(v)}"
            if d.get("error"):
                return "FAIL", f"error={str(d.get('error'))[:80]}"
            return "PASS", f"keys={len(d)}"
        return "FAIL", "unexpected payload"

    return [
        # 1. Core Health & Pages
        {"group": "基础设施", "name": "首页 HTML", "path": "/", "expect_html": True},
        {"group": "基础设施", "name": "健康检查", "path": "/api/health",
         "check": lambda d: ("PASS" if d.get("status") == "ok" and d.get("database", {}).get("ready") else "FAIL",
                             f"sha={str(d.get('release_revision',{}).get('actual_git_sha',''))[:8]} db={d.get('database',{}).get('ready')}")},
        {"group": "基础设施", "name": "市场时钟", "path": "/api/hot-data/market-clock"},
        {"group": "基础设施", "name": "认证状态", "path": "/api/auth/status"},
        # 2. 今日驾驶舱 & 大盘
        {"group": "大盘与看板", "name": "行情概览(A股看板)", "path": f"/api/monitor/board?date={td}"},
        {"group": "大盘与看板", "name": "大盘走势趋势", "path": f"/api/hot-data/market-trend?trade_date={td}"},
        {"group": "大盘与看板", "name": "大盘走势阶段", "path": "/api/market-stage/current"},
        {"group": "大盘与看板", "name": "今日看盘", "path": f"/api/trading-day/journal?trade_date={td}"},
        {"group": "大盘与看板", "name": "明日推演", "path": f"/api/market-outlook?trade_date={td}"},
        {"group": "大盘与看板", "name": "市场流动性", "path": f"/api/monitor/liquidity?date={td}"},
        {"group": "大盘与看板", "name": "每日复盘", "path": f"/api/hot-data/daily-review/quant?review_date={td}"},
        {"group": "大盘与看板", "name": "周度策略", "path": f"/api/hot-data/weekly-strategy?trade_date={td}"},
        {"group": "大盘与看板", "name": "板块异动", "path": "/api/sector/movement?group_by=all", "check": _has_data_or_rows},
        {"group": "大盘与看板", "name": "板块轮动", "path": f"/api/hot-data/sector-rotation?trade_date={td}&days=10"},
        {"group": "大盘与看板", "name": "行业均线宽度", "path": f"/api/research/industry-breadth?date={td}&period=30&days=25"},
        {"group": "大盘与看板", "name": "区间高点回撤", "path": f"/api/research/period-drawdowns?date={td}&start=2026-07-01&tmt=false"},
        {"group": "大盘与看板", "name": "全球期货监测", "path": "/api/research/global-futures"},
        # 3. 盘中监控
        {"group": "盘中监控", "name": "盘中监控详情", "path": f"/api/monitor/data?date={td}",
         "check": lambda d: ("PASS" if d.get("status") == "available" and int(d.get("total_count") or 0) >= 3000 else "FAIL",
                             f"status={d.get('status')} up={d.get('up_count')}/{d.get('total_count')} date={d.get('trade_date')}")},
        {"group": "盘中监控", "name": "指挥台行情监控", "path": f"/api/hot-data/command-monitor?date={td}",
         "check": lambda d: ("PASS" if d.get("status") == "available" else "FAIL", f"status={d.get('status')} err={d.get('error')}")},
        {"group": "盘中监控", "name": "板块热力图", "path": f"/api/monitor/sector-heatmap?date={td}"},
        {"group": "盘中监控", "name": "异动雷达", "path": f"/api/market-radar/events?trade_date={td}"},
        {"group": "盘中监控", "name": "盘中播报", "path": "/api/hot-data/intraday-alert-feed"},
        {"group": "盘中监控", "name": "盘中应急(V2)", "path": "/api/v2/accounts/paper-main-v2/intraday?limit=50"},
        {"group": "盘中监控", "name": "狩猎场观察", "path": f"/api/hot-data/hunter-watch?trade_date={td}&limit=12"},
        {"group": "盘中监控", "name": "形态扫描", "path": "/api/screener/pattern-scan?preset=theme_ignition_relay&top=8"},
        # 4. 资金与个股
        {"group": "资金与个股", "name": "全市场股票", "path": f"/api/hot-data/stock-list?trade_date={td}&page=1&page_size=20",
         "check": lambda d: ("PASS" if int(d.get("total") or 0) >= 5000 else "FAIL", f"total={d.get('total')}")},
        {"group": "资金与个股", "name": "个股详情(002583)", "path": f"/api/hot-data/stock-detail?stock_code=002583&trade_date={td}",
         "check": lambda d: ("PASS" if float((d.get("market") or {}).get("market_cap") or 0) > 1e10 else "FAIL",
                             f"mcap={(d.get('market') or {}).get('market_cap')} pe={(d.get('valuation') or {}).get('pe_ttm')}")},
        {"group": "资金与个股", "name": "内置K线(002583)", "path": f"/api/hot-data/stock-kline?stock_code=002583&days=90&end_date={td}",
         "check": lambda d: ("PASS" if int(d.get("count") or 0) >= 60 else "FAIL", f"bars={d.get('count')}")},
        {"group": "资金与个股", "name": "个股资金", "path": f"/api/hot-data/capital-flow?trade_date={td}", "check": _has_data_or_rows},
        {"group": "资金与个股", "name": "宽基ETF资金", "path": f"/api/hot-data/broad-etf-flow?trade_date={td}"},
        {"group": "资金与个股", "name": "龙虎榜", "path": f"/api/hot-data/a-list-daily?trade_date={td}", "check": _has_data_or_rows},
        {"group": "资金与个股", "name": "个股热榜", "path": f"/api/hot-data/fused?snapshot_date={td}", "check": _has_data_or_rows},
        # 5. 选股与策略
        {"group": "选股与策略", "name": "票池演进", "path": f"/api/strategy-pool/evolution?trade_date={td}"},
        {"group": "选股与策略", "name": "推荐股票", "path": f"/api/hot-data/recommended-stocks?trade_date={td}"},
        {"group": "选股与策略", "name": "自己选股状态", "path": "/api/screener/status"},
        {"group": "选股与策略", "name": "V3总览", "path": f"/api/v3/overview?trade_date={td}"},
        {"group": "选股与策略", "name": "V3票池", "path": f"/api/v3/stock-pool?trade_date={td}",
         "check": lambda d: ("PASS" if ((d.get("data") or d).get("trade_date") == td and ((d.get("data") or d).get("summary") or {}).get("stock_count", 0) > 0) else "WARN",
                             f"actual_date={(d.get('data') or d).get('trade_date')} count={((d.get('data') or d).get('summary') or {}).get('stock_count')}")},
        {"group": "选股与策略", "name": "策略中心", "path": f"/api/strategy-center/overview?trade_date={td}"},
        {"group": "选股与策略", "name": "独立驾驶舱(Plan B)", "path": "/api/strategy-center/solo-cockpit",
         "check": lambda d: ("PASS" if d.get("status") == "ok" else "FAIL", f"status={d.get('status')}")},
        {"group": "选股与策略", "name": "实时主线活池", "path": "/api/strategy-center/living-pool",
         "check": lambda d: ("PASS" if d.get("status") == "ok" else "FAIL", f"status={d.get('status')}")},
        {"group": "选股与策略", "name": "市场真相快照", "path": "/api/strategy-center/market-truth",
         "check": lambda d: ("PASS" if d.get("status") == "READY" else "FAIL", f"status={d.get('status')}")},
        {"group": "选股与策略", "name": "V2策略列表", "path": "/api/v2/strategies"},
        {"group": "选股与策略", "name": "V2数据证据", "path": "/api/v2/system/data-evidence"},
        {"group": "选股与策略", "name": "V2历史回测", "path": "/api/v2/research/backtests?limit=30"},
        {"group": "选股与策略", "name": "量化工作台", "path": "/api/quant-workbench"},
        {"group": "选股与策略", "name": "量化策略清单", "path": f"/api/quant-workbench/strategies?trade_date={td}"},
        {"group": "选股与策略", "name": "量化策略表现", "path": f"/api/quant-workbench/strategy-performance?trade_date={td}"},
        # 6. 持仓与模拟盘
        {"group": "持仓与模拟盘", "name": "自选股列表", "path": "/api/portfolio/list"},
        {"group": "持仓与模拟盘", "name": "V2模拟账户", "path": "/api/v2/accounts/paper-main-v2"},
        {"group": "持仓与模拟盘", "name": "QMT每日模拟", "path": f"/api/strategy-center/qmt-results?trade_date={td}"},
        {"group": "持仓与模拟盘", "name": "旧模拟盘看板", "path": "/api/sim-trade/dashboard?trade_mode=live"},
        {"group": "持仓与模拟盘", "name": "旧模拟盘汇总", "path": "/api/sim-trade/recommendation-summary?trade_mode=backtest&days=20"},
        # 7. 资讯与AI
        {"group": "资讯与AI", "name": "财经快讯", "path": f"/api/hot-data/news-flash?trade_date={td}", "check": _has_data_or_rows},
        {"group": "资讯与AI", "name": "个股公告", "path": f"/api/hot-data/stock-notices?trade_date={td}", "check": _has_data_or_rows},
        {"group": "资讯与AI", "name": "研报雷达", "path": f"/api/hot-data/research-radar?trade_date={td}"},
        {"group": "资讯与AI", "name": "股评监控", "path": "/api/commentary/profiles"},
        {"group": "资讯与AI", "name": "AI问答历史", "path": "/api/ai-bridge/questions?channel=stock&limit=5"},
        # 8. 系统运维
        {"group": "系统运维", "name": "调度任务列表", "path": "/api/scheduler/tasks", "check": _has_data_or_rows},
        {"group": "系统运维", "name": "数据获取监控", "path": "/api/datasource/monitor"},
        {"group": "系统运维", "name": "工程验收任务", "path": "/api/project-workflow/tasks"},
    ]


def _resolve_default_trade_date() -> str:
    try:
        from server.api.routers._engine import get_engine
        from server.common.authoritative_market_clock import authoritative_closed_trade_date
        with get_engine().connect() as conn:
            latest = authoritative_closed_trade_date(conn)
            if latest:
                return str(latest)[:10]
    except Exception:
        pass
    from datetime import date as _date
    return _date.today().isoformat()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:18000")
    parser.add_argument("--trade-date", default="")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--admin-token", default="")
    parser.add_argument("--all-gates", action="store_true", help="Run all 4 release gates: static AST/JS, 60+ APIs, battle-chain, dual-node parity.")
    parser.add_argument("--insecure", action="store_true", help="Skip TLS verification for self-signed HTTPS endpoints.")
    parser.add_argument("--json-out", default="")
    args = parser.parse_args()

    _load_dotenv_into_env(ROOT)
    prod_server = Path(r"E:\My Code\ProBigA-server-production")
    if prod_server.is_dir() and not os.environ.get("PROBIGA_ADMIN_TOKEN"):
        _load_dotenv_into_env(prod_server)

    trade_date = args.trade_date.strip() or _resolve_default_trade_date()
    admin_token = (args.admin_token or os.environ.get("PROBIGA_ADMIN_TOKEN", "")).strip()
    gate_reports: list[dict] = []

    if args.all_gates:
        g1 = run_static_code_gate(ROOT)
        gate_reports.append(g1)
        print(
            f"[GATE 1: {g1['result']}] Static AST/JS: py={g1['py_files']} js={g1['js_files']} "
            f"syntax_err={len(g1['syntax_errors'])} unbound={len(g1['unbound_errors'])} js_err={len(g1['js_errors'])}"
        )
        for u in g1["unbound_errors"]:
            print(f"  UNBOUND: {u}")

    specs = build_specs(trade_date)
    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        for res in pool.map(
            lambda s: _check_endpoint(args.base_url, s, admin_token=admin_token, insecure=args.insecure),
            specs,
        ):
            results.append(res)

    counts = {"PASS": 0, "WARN": 0, "FAIL": 0}
    for r in results:
        counts[r["result"]] = counts.get(r["result"], 0) + 1

    print(f"=== ProBigA Full-System Semantic API Audit ({args.base_url}, date={trade_date}) ===")
    print(f"Total={len(results)}  PASS={counts['PASS']}  WARN={counts['WARN']}  FAIL={counts['FAIL']}\n")
    for r in results:
        if r["result"] != "PASS" or r["ms"] >= 3000:
            print(f"[{r['result']:4s}] HTTP={r['http']:3d} {r['ms']:5d}ms  [{r['group']}] {r['name']} ({r['path']}) -> {r['detail']}")

    slow = sorted(results, key=lambda x: x["ms"], reverse=True)[:8]
    print("\n=== Top 8 Slowest Endpoints ===")
    for r in slow:
        print(f"  {r['ms']:5d}ms  HTTP={r['http']:3d}  {r['name']} ({r['path']})")

    if args.all_gates:
        g3 = run_battle_chain_gate(trade_date)
        gate_reports.append(g3)
        print(f"\n[GATE 3: {g3['result']}] Battle Chain: status={g3.get('status')} date={g3.get('trade_date')} sha256={g3.get('content_sha256')} err={g3.get('error')}")
        checkouts = [p for p in (prod_server, Path(r"E:\My Code\ProBigA-qmt-production")) if p.is_dir()] or [ROOT]
        g4 = run_runtime_parity_gate(checkouts)
        gate_reports.append(g4)
        print(f"[GATE 4: {g4['result']}] Runtime Parity: checkouts={g4['checkouts']} heartbeats={g4['heartbeats']} issues={g4['issues']}")

    if args.json_out:
        payload = {"endpoints": results, "gates": gate_reports} if args.all_gates else results
        Path(args.json_out).write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    gate_failed = any(g.get("result") != "PASS" for g in gate_reports)
    return 1 if (counts["FAIL"] > 0 or gate_failed) else 0


if __name__ == "__main__":
    raise SystemExit(main())
