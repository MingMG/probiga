"""Regression tests for ablation-backed Plan B filter pruning & simplified Solo Cockpit hierarchy."""
from __future__ import annotations

import subprocess
from pathlib import Path

import pandas as pd

from server.engine.verified_strategy import (
    ABLATION_AUDIT_SUMMARY,
    MAINLINE_MARKET_OPEN_UP_MAX_PCT,
    MAINLINE_MARKET_OPEN_UP_MIN_PCT,
    MAINLINE_MAX_RET10_PREV_PCT,
    VERIFIED_STRATEGY_VERSION,
    _filter,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_pruned_filter_drops_redundant_ma5_while_keeping_core_guards():
    """_filter must pass a strong mainline leader above MA20 even if close <= MA5,
    while still rejecting below-MA20, negative flow, and runaway ret10_prev > 80%."""
    df = pd.DataFrame(
        [
            # Leader resting just under MA5 (10.2) but well above MA20 (9.0), strong 10d (+28%) & flow -> MUST PASS
            {
                "is_main": True,
                "amount": 5.0e8,
                "change_pct": 2.5,
                "close": 10.1,
                "ma5": 10.2,
                "ma20": 9.0,
                "ret10_prev": 28.0,
                "main_net_inflow": 3.0e7,
                "cf5": 1.2e8,
                "industry": "计算机",
                "vol20": 3.0,
            },
            # Below MA20 -> MUST REJECT
            {
                "is_main": True,
                "amount": 5.0e8,
                "change_pct": 2.5,
                "close": 8.8,
                "ma5": 8.7,
                "ma20": 9.0,
                "ret10_prev": 5.0,
                "main_net_inflow": 3.0e7,
                "cf5": 1.2e8,
                "industry": "计算机",
                "vol20": 3.0,
            },
            # Parabolic runaway > 80% severe-anomaly danger zone -> MUST REJECT
            {
                "is_main": True,
                "amount": 5.0e8,
                "change_pct": 4.0,
                "close": 18.0,
                "ma5": 16.0,
                "ma20": 12.0,
                "ret10_prev": 86.0,
                "main_net_inflow": 5.0e7,
                "cf5": 2.0e8,
                "industry": "计算机",
                "vol20": 5.0,
            },
            # Negative daily inflow -> MUST REJECT
            {
                "is_main": True,
                "amount": 5.0e8,
                "change_pct": 2.5,
                "close": 10.5,
                "ma5": 10.0,
                "ma20": 9.0,
                "ret10_prev": 15.0,
                "main_net_inflow": -1.0e7,
                "cf5": 1.2e8,
                "industry": "计算机",
                "vol20": 3.0,
            },
        ],
        index=["000938", "000002", "002999", "600100"],
    )

    out = _filter(
        df,
        0.0,
        6.5,
        2.0e8,
        inds={"计算机"},
        ret10_lo=-5.0,
        ret10_hi=MAINLINE_MAX_RET10_PREV_PCT,
    )
    assert list(out.index) == ["000938"]


def test_planb_pair_forward_contract_and_ablation_audit_metadata_intact():
    """Pruning must preserve the registered 2027 planb_pair forward-test contract."""
    assert VERIFIED_STRATEGY_VERSION == "planb-max2-5w-20261230"
    assert MAINLINE_MARKET_OPEN_UP_MIN_PCT == 50.0
    assert MAINLINE_MARKET_OPEN_UP_MAX_PCT == 85.0
    assert MAINLINE_MAX_RET10_PREV_PCT == 80.0
    assert len(ABLATION_AUDIT_SUMMARY["pruned_rules"]) == 2
    assert len(ABLATION_AUDIT_SUMMARY["kept_rules"]) >= 4
    assert len(ABLATION_AUDIT_SUMMARY["honest_warnings"]) >= 2


def test_solo_cockpit_js_action_first_hierarchy_and_syntax():
    js_path = REPO_ROOT / "server/static/js/solo-cockpit.js"
    chk = subprocess.run(["node", "--check", str(js_path)], capture_output=True, text=True, check=False)
    assert chk.returncode == 0, chk.stderr

    src = js_path.read_text(encoding="utf-8")
    assert "scQuickDecisionCard" in src
    assert "深度市场研究层" in src
    assert "scFollowResearchDrawer" in src
    assert "查看本池规则瘦身与 7年/13月留一消融证据" in src
    # Verify action-first order: holdings -> opportunities -> AI copilot -> deep research mounts
    pos_compose = src.index("html += holdingsHtml + oppHtml + aiCopilotHtml")
    assert pos_compose > 0
    assert src.index('id="scMarketBehaviorMount"', pos_compose) < src.index('id="scFollowResearchDrawer"', pos_compose)
