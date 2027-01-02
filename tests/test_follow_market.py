"""Regression tests for V3 'Follow the Market' 4-Gear engine & UI."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from server.engine import follow_market as fm


def _make_sector_db():
    eng = create_engine("sqlite://")
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE sm_intraday_alert_observation (
                trade_date TEXT, observed_at TEXT, session_minute INTEGER, sector_json TEXT
            )
        """))
        # 12/29: 计算机 #1 启动, 通信 #2, 煤炭 #4
        s29 = json.dumps({"items": [
            {"industry_code": "SW1计算机", "industry_name": "计算机", "equal_weight_return_pct": 3.5, "positive_breadth_pct": 91.0, "amount": 1.38e11},
            {"industry_code": "SW1通信", "industry_name": "通信", "equal_weight_return_pct": 2.6, "positive_breadth_pct": 85.0, "amount": 8.3e10},
            {"industry_code": "SW1银行", "industry_name": "银行", "equal_weight_return_pct": 0.9, "positive_breadth_pct": 90.0, "amount": 3.5e10},
            {"industry_code": "SW1煤炭", "industry_name": "煤炭", "equal_weight_return_pct": -1.3, "positive_breadth_pct": 14.0, "amount": 7.8e9},
            {"industry_code": "SW1地产", "industry_name": "地产", "equal_weight_return_pct": -1.5, "positive_breadth_pct": 15.0, "amount": 1.2e10},
        ]})
        # 12/30: 银行 #1, 煤炭 #2 (thin volume < 2.2%!), 计算机 #4 washout (amount still huge)
        s30 = json.dumps({"items": [
            {"industry_code": "SW1银行", "industry_name": "银行", "equal_weight_return_pct": 1.0, "positive_breadth_pct": 95.0, "amount": 3.6e10},
            {"industry_code": "SW1煤炭", "industry_name": "煤炭", "equal_weight_return_pct": 0.5, "positive_breadth_pct": 72.0, "amount": 5.0e9},
            {"industry_code": "SW1通信", "industry_name": "通信", "equal_weight_return_pct": -2.2, "positive_breadth_pct": 12.0, "amount": 7.7e10},
            {"industry_code": "SW1计算机", "industry_name": "计算机", "equal_weight_return_pct": -1.7, "positive_breadth_pct": 23.0, "amount": 1.41e11},
            {"industry_code": "SW1地产", "industry_name": "地产", "equal_weight_return_pct": -1.8, "positive_breadth_pct": 12.0, "amount": 1.1e10},
        ]})
        conn.execute(text("INSERT INTO sm_intraday_alert_observation VALUES ('2026-12-29','2026-12-29 15:00:00',240,:s)"), {"s": s29})
        conn.execute(text("INSERT INTO sm_intraday_alert_observation VALUES ('2026-12-30','2026-12-30 15:00:00',240,:s)"), {"s": s30})
    return eng


def test_five_stage_classifier_detects_diverge_hold_consensus_and_low_vol_trap():
    eng = _make_sector_db()
    with eng.connect() as conn:
        # On 12/30: 计算机 had #1 strong day on 12/29 and holds huge turnover on washout -> DIVERGE_HOLD;
        # 煤炭 has tiny turnover share (<2.2%) -> LOW_VOL_TRAP!
        s30_today = {
            "items": [
                {"industry_code": "SW1银行", "industry_name": "银行", "equal_weight_return_pct": 1.0, "positive_breadth_pct": 95.0, "amount": 3.6e10},
                {"industry_code": "SW1煤炭", "industry_name": "煤炭", "equal_weight_return_pct": 0.5, "positive_breadth_pct": 72.0, "amount": 4.0e9},
                {"industry_code": "SW1计算机", "industry_name": "计算机", "equal_weight_return_pct": -1.7, "positive_breadth_pct": 23.0, "amount": 1.41e11},
                {"industry_code": "SW1电子", "industry_name": "电子", "equal_weight_return_pct": -2.0, "positive_breadth_pct": 15.0, "amount": 1.8e11},
            ]
        }
        active30, ebb30, map30 = fm.classify_sector_five_stages(conn, "2026-12-30", s30_today, {"计算机": ["紫光股份"]})
        assert map30["计算机"]["stage_code"] == "DIVERGE_HOLD"
        assert map30["计算机"]["holding_hits"] == ["紫光股份"]
        assert map30["煤炭"]["stage_code"] == "LOW_VOL_TRAP"
        assert any(s["name"] == "煤炭" for s in ebb30)
        assert active30[0]["name"] == "计算机"

        # On 12/31: 计算机 surges +6.08% & 97.7% breadth -> CONSENSUS_BURST #1 selected FIRST;
        # 银行 drops to dead last (breadth 0.0%) -> MUST be EBB (never DIVERGE_HOLD!);
        # 国防军工 (2.14% share, 258B, washout rebound) -> STRENGTHEN (not LOW_VOL_TRAP!)
        s31_today = {
            "items": [
                {"industry_code": "SW1计算机", "industry_name": "计算机", "equal_weight_return_pct": 6.08, "positive_breadth_pct": 97.7, "amount": 1.81e11},
                {"industry_code": "SW1通信", "industry_name": "通信", "equal_weight_return_pct": 3.48, "positive_breadth_pct": 86.6, "amount": 7.6e10},
                {"industry_code": "SW1国防军工", "industry_name": "国防军工", "equal_weight_return_pct": 3.02, "positive_breadth_pct": 97.5, "amount": 2.58e10},
                {"industry_code": "SW1银行", "industry_name": "银行", "equal_weight_return_pct": -1.46, "positive_breadth_pct": 0.0, "amount": 4.0e10},
                {"industry_code": "SW1地产", "industry_name": "地产", "equal_weight_return_pct": -0.80, "positive_breadth_pct": 20.0, "amount": 1.2e10},
            ]
        }
        active31, ebb31, map31 = fm.classify_sector_five_stages(conn, "2026-12-31", s31_today, {})
        assert active31[0]["name"] == "计算机"
        assert map31["计算机"]["stage_code"] == "CONSENSUS_BURST"
        assert "12/29 #1" in map31["计算机"]["trajectory"] and "12/31 #1" in map31["计算机"]["trajectory"]
        assert map31["银行"]["stage_code"] == "EBB"
        assert any(s["name"] == "银行" for s in ebb31)
        assert map31["国防军工"]["stage_code"] in ("START", "STRENGTHEN")
        assert map31["地产"]["weak_days"] >= 2


def test_evaluate_holding_command_empirically_calibrated_rule3():
    # 1. Cushion >= +7.5% & limit-up -> LOCK_RUN
    c1 = fm.evaluate_holding_command(
        {"close": 27.90, "cost_price": 25.71, "ma5": 25.60, "change_pct": 10.02, "high": 27.90},
        sector_info={"pct": 6.08, "stage_code": "CONSENSUS_BURST", "stage_label": "高潮", "weak_days": 0},
    )
    assert c1["command_code"] == "LOCK_RUN" and c1["has_cushion"] is True

    # 2. Cushion >= +7.5% & intraday pullback >= 4% -> SELL_HALF
    c2 = fm.evaluate_holding_command(
        {"close": 28.00, "cost_price": 25.71, "ma5": 25.60, "change_pct": 1.2, "high": 29.40},
        sector_info={"pct": 1.5, "stage_code": "STRENGTHEN", "stage_label": "加强", "weak_days": 0},
    )
    assert c2["command_code"] == "SELL_HALF" and c2["intraday_pullback_pct"] >= 4.0

    # 3. No cushion & lagging strong sector -> LAGGING_SWAP (China Shipbuilding case)
    c3 = fm.evaluate_holding_command(
        {"close": 38.80, "cost_price": 38.20, "ma5": 37.34, "change_pct": 1.44, "high": 38.95},
        sector_info={"pct": 3.02, "stage_code": "START", "stage_label": "启动", "weak_days": 0},
    )
    assert c3["command_code"] == "LAGGING_SWAP" and c3["relative_to_sector_pct"] == pytest.approx(-1.58, abs=0.05)

    # 4. 1-day sector washout while stock stays above MA5 MUST NOT panic-sell (proven -30% churn in 2025 IS)
    c4 = fm.evaluate_holding_command(
        {"close": 26.00, "cost_price": 25.50, "ma5": 25.20, "change_pct": 0.5, "high": 26.20},
        sector_info={"pct": -1.7, "stage_code": "EBB", "stage_label": "偏弱", "weak_days": 1},
    )
    assert c4["command_code"] == "HOLD_WATCH"

    # 5. Confirmed 2-day sector ebb + broken MA5 -> EBB_EXIT
    c5 = fm.evaluate_holding_command(
        {"close": 24.80, "cost_price": 25.50, "ma5": 25.20, "change_pct": -2.5, "high": 25.40},
        sector_info={"pct": -2.0, "stage_code": "EBB", "stage_label": "退潮", "weak_days": 2},
    )
    assert c5["command_code"] == "EBB_EXIT"

    # 6. Hard stop <= -5% -> HARD_STOP
    c6 = fm.evaluate_holding_command(
        {"close": 24.20, "cost_price": 25.71, "ma5": 25.20, "change_pct": -4.0, "high": 25.00},
        sector_info={"pct": 0.5, "stage_code": "NEUTRAL", "stage_label": "震荡", "weak_days": 0},
    )
    assert c6["command_code"] == "HARD_STOP"


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_follow_market_js_syntax_and_contracts():
    root = Path(__file__).resolve().parents[1]
    for rel in ("server/static/js/follow-market-panel.js", "server/static/js/solo-cockpit.js", "server/static/js/market-panorama.js"):
        res = subprocess.run([shutil.which("node"), "--check", str(root / rel)], capture_output=True, text=True, timeout=10)
        assert res.returncode == 0, f"{rel}: {res.stderr}"
    src = (root / "server/static/js/follow-market-panel.js").read_text(encoding="utf-8")
    for token in ("/api/market/follow-desk", "/api/market/follow-sector-buckets", "只看可买无雷", "今日一屏极简结论", "2025/2026"):
        assert token in src
