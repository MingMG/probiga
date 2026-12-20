#!/usr/bin/env python3
"""ProBigA Full-System Health, Semantic API & Data-Lineage Audit Tool.

Usage:
    python tools/full_system_health_audit.py --base-url http://47.113.123.190 --trade-date 2026-12-18
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _check_endpoint(base_url: str, spec: dict, timeout: float = 20.0, admin_token: str = "") -> dict:
    path = spec["path"]
    url = base_url.rstrip("/") + path
    t0 = time.time()
    headers = {"Accept": "application/json"}
    if admin_token:
        headers["X-ProBigA-Admin-Token"] = admin_token
    try:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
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
        {"group": "盘中监控", "name": "盘中监控详情", "path": f"/api/monitor/data?trade_date={td}",
         "check": lambda d: ("PASS" if int(d.get("total_count") or 0) >= 3000 else "FAIL",
                             f"up={d.get('up_count')}/{d.get('total_count')} date={d.get('trade_date')}")},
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


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://47.113.123.190")
    parser.add_argument("--trade-date", default="2026-12-18")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--admin-token", default="")
    parser.add_argument("--json-out", default="")
    args = parser.parse_args()

    admin_token = (args.admin_token or os.environ.get("PROBIGA_ADMIN_TOKEN", "")).strip()
    specs = build_specs(args.trade_date)
    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        for res in pool.map(lambda s: _check_endpoint(args.base_url, s, admin_token=admin_token), specs):
            results.append(res)

    counts = {"PASS": 0, "WARN": 0, "FAIL": 0}
    for r in results:
        counts[r["result"]] = counts.get(r["result"], 0) + 1

    print(f"=== ProBigA Full-System Semantic API Audit ({args.base_url}, date={args.trade_date}) ===")
    print(f"Total={len(results)}  PASS={counts['PASS']}  WARN={counts['WARN']}  FAIL={counts['FAIL']}\n")
    for r in results:
        if r["result"] != "PASS" or r["ms"] >= 3000:
            print(f"[{r['result']:4s}] HTTP={r['http']:3d} {r['ms']:5d}ms  [{r['group']}] {r['name']} ({r['path']}) -> {r['detail']}")

    slow = sorted(results, key=lambda x: x["ms"], reverse=True)[:8]
    print("\n=== Top 8 Slowest Endpoints ===")
    for r in slow:
        print(f"  {r['ms']:5d}ms  HTTP={r['http']:3d}  {r['name']} ({r['path']})")

    if args.json_out:
        Path(args.json_out).write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    return 1 if counts["FAIL"] > 0 else 0


if __name__ == "__main__":
    raise SystemExit(main())
