# -*- coding: utf-8 -*-
from __future__ import annotations

from datetime import datetime
from pathlib import Path

from tools.run_agy_stock_bridge import (
    AgyBridgeError,
    CST,
    SOURCE_AGY,
    SOURCE_LABEL_AGY,
    ThreadStore,
    build_agy_prompt,
    process_one_job,
    thread_key_for_job,
)


class FakeApi:
    def __init__(self) -> None:
        self.progress_calls = []
        self.completed_calls = []
        self.failed_calls = []

    def progress(self, request_id: str, worker_id: str) -> None:
        self.progress_calls.append((request_id, worker_id))

    def complete(self, request_id: str, worker_id: str, answer: str) -> None:
        self.completed_calls.append((request_id, worker_id, answer, SOURCE_AGY, SOURCE_LABEL_AGY))

    def fail(self, request_id: str, worker_id: str, message: str) -> None:
        self.failed_calls.append((request_id, worker_id, message))


class FakeAgyProvider:
    def __init__(self, responses) -> None:
        self.responses = list(responses)
        self.calls = []

    def ask(self, prompt: str, *, conversation_id: str | None = None):
        self.calls.append((prompt, conversation_id))
        outcome = self.responses.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def test_stock_prompt_injects_facts_and_handles_followup_and_reset():
    ctx = {
        "stock_code": "300133",
        "stock_name": "华策影视",
        "generated_at": "2026-12-06T10:30:00+08:00",
        "quote": {"price": 7.8, "change_pct": -5.8, "vwap": 8.128, "amount_yi": 8.072, "volume_lots": 993033, "snapshot_at": "2026-12-04 15:00:00", "data_source": "gj_big_qmt_inner"},
        "mirror_sim": {"shares": 9400, "cost_price": 9.713, "cash": 61282.37, "rule": "守7.75"},
        "missing_sections": ["notices"],
    }
    first, reset1 = build_agy_prompt(channel="stock", question="明天怎么看", stock_context=ctx, is_followup=False)
    assert reset1 is False
    assert "华策影视（300133）" in first
    assert "分时均价(黄线) 8.128 元" in first
    assert "守7.75" in first
    assert "notices" in first
    assert "接下来预期情景推演" in first

    follow, reset2 = build_agy_prompt(channel="stock", question="如果低开3%呢", stock_context=ctx, is_followup=True)
    assert reset2 is False
    assert "同一只标的的连续追问" in follow
    assert "如果低开3%呢" in follow

    restarted, reset3 = build_agy_prompt(channel="stock", question="[新对话] 重新分析300133", stock_context=ctx, is_followup=True)
    assert reset3 is True
    assert "[新对话]" not in restarted
    assert "接下来预期情景推演" in restarted


def test_process_one_job_persists_per_stock_thread_and_reuses_on_followup(tmp_path: Path):
    store = ThreadStore(tmp_path / "threads.json")
    api = FakeApi()
    provider = FakeAgyProvider([
        ("第一轮预期分析", "cid-huace-1"),
        ("第二轮低开追问回答", "cid-huace-1"),
        ("重开对话后的分析", "cid-huace-2"),
    ])
    base_job = {
        "request_id": "req-1",
        "channel": "stock",
        "question": "分析 300133",
        "stock_context": {"stock_code": "300133", "stock_name": "华策影视"},
    }
    assert process_one_job(api, provider, store, job=base_job, worker_id="w1", heartbeat_interval=60.0) is True
    assert provider.calls[0][1] is None
    assert api.completed_calls[0][2] == "第一轮预期分析"

    job2 = {**base_job, "request_id": "req-2", "question": "低开3%怎么处理"}
    assert process_one_job(api, provider, store, job=job2, worker_id="w1", heartbeat_interval=60.0) is True
    assert provider.calls[1][1] == "cid-huace-1"

    job3 = {**base_job, "request_id": "req-3", "question": "[新对话] 重新分析 300133"}
    assert process_one_job(api, provider, store, job=job3, worker_id="w1", heartbeat_interval=60.0) is True
    assert provider.calls[2][1] is None
    assert store.get(thread_key_for_job(base_job)) == "cid-huace-2"


def test_process_one_job_reports_failure_without_fake_source(tmp_path: Path):
    store = ThreadStore(tmp_path / "threads.json")
    api = FakeApi()
    provider = FakeAgyProvider([AgyBridgeError("Antigravity CLI timeout")])
    job = {"request_id": "req-err", "channel": "stock", "question": "分析 300133"}
    assert process_one_job(api, provider, store, job=job, worker_id="w1", heartbeat_interval=60.0) is False
    assert api.completed_calls == []
    assert len(api.failed_calls) == 1
    assert "timeout" in api.failed_calls[0][2]


def test_thread_key_scopes_by_stock_and_shanghai_day():
    dt = datetime(2026, 12, 6, 10, 30, tzinfo=CST)
    assert thread_key_for_job({"channel": "stock", "stock_context": {"stock_code": "300133"}}, now_cst=dt) == "stock:300133:2026-12-06"
    assert thread_key_for_job({"channel": "stock", "stock_context": {}}, now_cst=dt) == "stock:market:2026-12-06"
    assert thread_key_for_job({"channel": "general"}, now_cst=dt) == "general:2026-12-06"


def test_general_prompt_injects_portfolio_review_and_forbids_workspace_complaint():
    ctx = {
        "channel": "general",
        "stock_code": None,
        "generated_at": "2026-12-06T17:30:00+08:00",
        "market_overview": {"trade_date": "2026-12-04", "up_cnt": 460, "down_cnt": 5096, "total": 5578, "total_amount_yi": 20400.89},
        "indices": [{"index_code": "000001", "name": "上证指数", "price": 3618.69, "change_pct": -1.24, "as_of": "2026-12-04"}],
        "portfolio_holdings": [
            {
                "stock_code": "300133",
                "short_name": "华策影视",
                "shares": 8300,
                "cost_price": 9.935,
                "price": 7.8,
                "change_pct": -5.8,
                "vwap": 8.129,
                "pnl_pct": -21.49,
                "pnl_amount": -17720.5,
                "quote_date": "2026-12-04",
                "t0_alert": {
                    "triggered": True,
                    "advice_short": "先卖做T",
                    "pattern_label": "冲高回落",
                    "reason": "冲高 8.500 回落至 7.800，建议先卖 4100 股做T",
                    "buyback_note": "企稳接回",
                },
            }
        ],
        "mirror_sim_account": {
            "cash": 61282.37,
            "positions": [{"stock_code": "300133", "stock_name": "华策影视", "shares": 9400, "cost_price": 9.713, "price": 7.8, "pnl_pct": -19.7, "rule": "守7.75"}],
        },
        "daily_review": {"review_date": "2026-12-04", "summary": "两市放量普跌，银行抗跌。", "source": "st_quant_review_digest"},
    }
    first, reset1 = build_agy_prompt(
        channel="general",
        question="明天要怎么看？包括我的持仓要怎么处理",
        stock_context=ctx,
        is_followup=False,
    )
    assert reset1 is False
    assert "切勿抱怨工作区目录为空" in first
    assert "主要指数（2026-12-04）" in first
    assert "上证指数 3618.69" in first
    assert "用户实盘全部持仓" in first
    assert "华策影视(300133)" in first
    assert "先卖做T·冲高回落" in first
    assert "镜像模拟挑战账户" in first
    assert "最新盘后量化复盘摘要" in first
    assert "明天要怎么看？包括我的持仓要怎么处理" in first

    follow, reset2 = build_agy_prompt(
        channel="general",
        question="如果明天低开怎么看",
        stock_context=ctx,
        is_followup=True,
    )
    assert reset2 is False
    assert "切勿抱怨工作区目录为空" in follow
    assert "华策影视(300133)" in follow
    assert "如果明天低开怎么看" in follow
