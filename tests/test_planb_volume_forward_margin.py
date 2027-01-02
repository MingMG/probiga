"""Deterministic tests for market volume mode guidance, stable ranking, 2027 forward matrix, and Eastmoney margin/lifting sync."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime
from pathlib import Path
import subprocess

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pandas as pd
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from server.api.routers import planb_auction as api
from server.common.qmt_history_coverage import minute_time_grid
from server.engine import market_behavior_engine as mbe
from server.engine import planb_forward_matrix as fm
from server.engine import planb_pair as pair
from server.engine import solo_cockpit as sc
from server.engine import verified_strategy as vs
from tools import sync_margin_lifting_eastmoney as sync_ml

DAY = "2027-01-04"
PRIOR = "2026-12-31"


def test_score_stable_preserves_relative_order_across_cf5_floors():
    """Widening cf5_ratio floor 8% -> 5% -> 0% must never reorder stocks that already passed 8%."""
    universe = pd.DataFrame(
        [
            {"stock_code": "002388", "cf5_ratio": 9.8, "main_net_inflow": 0.4e8, "amount": 2.0e8},
            {"stock_code": "600110", "cf5_ratio": 8.4, "main_net_inflow": 1.2e8, "amount": 2.0e8},
            {"stock_code": "600592", "cf5_ratio": 7.7, "main_net_inflow": 0.8e8, "amount": 2.0e8},
            {"stock_code": "603773", "cf5_ratio": 5.1, "main_net_inflow": 0.3e8, "amount": 2.0e8},
            {"stock_code": "002304", "cf5_ratio": 2.4, "main_net_inflow": 0.2e8, "amount": 2.0e8},
        ]
    ).set_index("stock_code")

    r8 = vs._score_stable(universe[universe["cf5_ratio"] >= 8.0], universe)
    r5 = vs._score_stable(universe[universe["cf5_ratio"] >= 5.0], universe)
    r0 = vs._score_stable(universe, universe)

    order_8 = list(r8.index)
    order_5_of_8 = [c for c in r5.index if c in order_8]
    order_0_of_8 = [c for c in r0.index if c in order_8]
    assert order_8 == order_5_of_8 == order_0_of_8
    assert pytest.approx(r8.loc["002388", "sc"]) == r5.loc["002388", "sc"] == r0.loc["002388", "sc"]

    # Deterministic tie-break by ascending stock_code
    tied = pd.DataFrame(
        [
            {"stock_code": "600001", "cf5_ratio": 9.0, "main_net_inflow": 1.0e8, "amount": 2.0e8},
            {"stock_code": "000001", "cf5_ratio": 9.0, "main_net_inflow": 1.0e8, "amount": 2.0e8},
        ]
    ).set_index("stock_code")
    rt = vs._score_stable(tied, tied)
    assert list(rt.index) == ["000001", "600001"]


def test_market_mode_guidance_and_first_dip_guard():
    # 1) All 3 danger triggers fire together
    g_bad = sc.evaluate_market_mode_guidance(
        amount_yi=14000.0, avg_20d_yi=16500.0, ew_above_ma20=False, market_open_up_pct=58.0
    )
    codes = {r["code"] for r in g_bad["first_dip_guard"]["triggered_rules"]}
    assert codes == {"VOL_SHRINK_GT10", "BELOW_MA20", "OPEN_UP_GE50"}
    assert g_bad["first_dip_guard"]["status"] == "WARNING"
    assert g_bad["mode_code"] == "MAINLINE_OFFENSE"
    assert g_bad["advisory_only"] is True

    # 2) Healthy divergence environment for first_dip
    g_fd = sc.evaluate_market_mode_guidance(
        amount_yi=17800.0, avg_20d_yi=17200.0, ew_above_ma20=True, market_open_up_pct=36.0
    )
    assert g_fd["first_dip_guard"]["status"] == "SAFE"
    assert g_fd["first_dip_guard"]["triggered_rules"] == []
    assert g_fd["mode_code"] == "FIRST_DIP_WINDOW"

    # 3) Crash lock overrides everything
    g_crash = sc.evaluate_market_mode_guidance(
        amount_yi=22000.0, avg_20d_yi=20000.0, ew_above_ma20=True, crash_lock=True
    )
    assert g_crash["mode_code"] == "DEFENSE"

    # 4) Missing inputs stay honest UNKNOWN (never fake 0)
    g_miss = sc.evaluate_market_mode_guidance(amount_yi=None, avg_20d_yi=None, ew_above_ma20=None)
    assert g_miss["available"] is False
    assert g_miss["first_dip_guard"]["status"] == "UNKNOWN"


def test_solo_cockpit_renders_mode_guidance_and_first_dip_guard_without_breaking_buy_logic():
    code = r"""
const assert = require('node:assert/strict');
global.window = {};
global.setInterval = () => 1;
global.clearInterval = () => {};
const reply = {
    status: 'ok', verified_strategy_version: 'fixture',
    selection_rule_version: 'V1', selection_rule_current: true,
    trade_date: '2026-12-31', applicable_trade_date: '2027-01-04',
    server_now: '2027-01-04 09:30:00', quote_age_seconds: 0, quote_is_live: true,
    decision: {status: 'TRADE', light: 'YELLOW', headline: '计划待确认'},
    effective_position_cap_pct: 60, effective_single_cap_pct: 60,
    compound_sizing: {current_equity: 50000, available_cash: 50000, s_budget_yuan: 30000,
                      a_budget_yuan: 10000, brake_level: 0, brake_scale: 1, brake_label: '正常'},
    holdings_guard: {items: [], alert_count: 0},
    market_mode_guidance: {
        available: true, advisory_only: true,
        amount_wan_yi: 1.42, vs_20d_pct: -12.5, ew_above_ma20: false, market_open_up_pct: 32.0,
        mode_code: 'DEFENSE', mode_label: '🛡️ 分歧叠加缩量/破20日线 · 空仓防守', tone: 'danger',
        summary: '缩量破20日线建议防守',
        first_dip_guard: {
            status: 'WARNING', tone: 'danger',
            headline: '⚠️ 首阴触发高危环境（全市场缩量 -12.5% + 全A等权跌破20日线）',
            action_hint: '建议跳过首阴低吸',
            triggered_rules: [{code:'VOL_SHRINK_GT10', label:'缩量', detail:'2026实测首阴胜率14.3%'}]
        }
    },
    playbooks: {dragons: [
        {
            stock_name: '主线票', stock_code: '600001', auction_status: 'EXECUTABLE',
            quote_is_live: true, live_price: 10, live_snapshot_at: '2027-01-04 09:30:00',
            auction_light: {code: 'GREEN', label: '已确认'},
            verified_plan: {strategy_key: 'domestic_mainline', action_tier: 'S', limit_price: 10.39, entry_price: 10, stop_price: 9.50,
                stop_instruction: '止损9.50', weight_pct: 60, buy_date: '2027-01-04', rank: 1},
        },
        {
            stock_name: '首阴票', stock_code: '000002', auction_status: 'EXECUTABLE',
            quote_is_live: true, live_price: 10, live_snapshot_at: '2027-01-04 09:30:00',
            auction_light: {code: 'GREEN', label: '已确认'},
            verified_plan: {strategy_key: 'first_dip', action_tier: 'A', limit_price: 10.19, entry_price: 10, stop_price: 9.60,
                stop_instruction: '止损9.60', weight_pct: 20, buy_date: '2027-01-04', rank: 2},
        },
    ]},
};
global.fetch = async () => ({json: async () => structuredClone(reply)});
require('./server/static/js/solo-cockpit.js');
const root = { querySelector() { return null; }, addEventListener() {} };
(async () => {
    await window.SoloCockpit.load('', root);
    assert.ok(root.innerHTML.includes('scModeGuidanceBar'));
    assert.ok(root.innerHTML.includes('1.42万亿'));
    assert.ok(root.innerHTML.includes('-12.5%'));
    assert.ok(root.innerHTML.includes('sc-v2-fd-guard'));
    assert.equal((root.innerHTML.match(/sc-v2-fd-guard/g) || []).length, 1);
    assert.ok(root.innerHTML.includes('2027前瞻对照'));
    window.SoloCockpit.stop();
})().catch(err => { console.error(err); process.exitCode = 1; });
"""
    res = subprocess.run(
        ["node", "-"], input=code, cwd=Path(__file__).resolve().parents[1],
        capture_output=True, encoding="utf-8", timeout=20, check=False,
    )
    assert res.returncode == 0, res.stderr


def _mk_bar(op: float = 10.0, px: float = 10.2) -> dict:
    return dict(
        auction_open=op, open=op, pre_close=10.0, high=max(op, px), low=min(op, px), close=px,
        limit_up=11.0, limit_down=9.0, suspended=False, vol_ratio=1.0, ma5=10.0, ma10=10.0,
        minutes=[(t[:5], px, 200000.0) for t in minute_time_grid()[1:]],
    )


def _mk_item(code: str, sk: str) -> dict:
    is_fd = sk == "first_dip"
    rec = dict(
        stock_code=code, stock_name=f"样本{code}", industry="电子", strategy_key=sk,
        close=10.0, change_pct=-2.0 if is_fd else 3.0, amount_yi=5.0, amount=5e8,
        action_tier="A" if is_fd else "S", slot_weight_pct=20.0 if is_fd else 60.0,
    )
    rec["verified_plan"] = vs.build_operation_plan(
        rec, signal_date=PRIOR, buy_date=DAY, sell_date="2027-01-05", rank=1
    )
    return rec


def test_forward_matrix_uses_verified_frame_and_dynamic_flow_coverage(monkeypatch):
    # Exercise the real builder without replacing it with a ready-made basket.
    monkeypatch.setattr(vs, "flow_coverage", lambda e, d: (5100, 5700))
    with pytest.raises(ValueError, match="5130"):
        fm.build_signal_candidates(None, PRIOR, DAY, DAY)
    monkeypatch.setattr(vs, "flow_coverage", lambda e, d: (5200, 5700))
    monkeypatch.setattr(vs, "_load_frame", lambda e, d: None)
    with pytest.raises(ValueError, match="信号面板"):
        fm.build_signal_candidates(None, PRIOR, DAY, DAY)


@pytest.mark.parametrize("market,ratio,blocked,base_blocked", [
    (2.49e12, .9, True, False), (2.50e12, .9, False, False),
    (2.51e12, .89999, True, True), (2.50e12-1, 1.01, True, False),
])
def test_new_pair_strict_turnover_boundaries_and_common_sizing(market, ratio, blocked, base_blocked):
    env = dict(turnover=market, regular_ratio=ratio, ew_above_ma20=False)
    fd = dict(_mk_item("000002", "first_dip"), amount=market / 1000)
    ml = dict(_mk_item("600001", "domestic_mainline"), amount=5e9)
    bars = {it["stock_code"]: _mk_bar(10, 10) for it in [fd, ml]}
    for mode, skip in zip(fm.PAIRED_MODES, (base_blocked, blocked)):
        state, row = fm.settle_arm(fm.initial_state(), DAY, PRIOR, [ml, fd], 70., bars, env, mode)
        assert row["picks"][0]["action"] == "模拟买入"
        assert row["picks"][1]["stock_share_pct"] == pytest.approx(.1)
        assert (row["picks"][1]["action"] != "模拟买入") == skip
        assert 23000 <= state["open_positions"][0]["initial_cost_amount"] <= 25000
    if ratio >= .9:
        fd["amount"] -= 1
        _, row = fm.settle_arm(fm.initial_state(), DAY, PRIOR, [fd], 70., bars, env, "vol90_fdcap010")
        assert row["picks"][0]["action"] == "模拟买入"


def test_forward_matrix_gating_atomic_recovery_and_ui(monkeypatch):
    engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE st_strategy_center_config(
         strategy_key TEXT PRIMARY KEY, enabled INTEGER, base_weight REAL,
         config_json TEXT, version INTEGER, updated_by TEXT, updated_at TEXT)"""))
    dates = [PRIOR, DAY, "2027-01-05"]
    monkeypatch.setattr(pair, "calendar", lambda _: dates)
    book = dict(
        version=fm.VERSION, strategy_version=vs.VERIFIED_STRATEGY_VERSION,
        selection_rule_version=vs.SELECTION_RULE_VERSION, dates=dates,
        arms=[dict(a) for a in fm.ARMS], states={a["key"]: fm.initial_state() for a in fm.ARMS},
        days={}, pending=None,
    )
    fm.commit(engine, book)
    with engine.begin() as c:
        c.execute(text("CREATE TABLE st_scheduled_tasks (id INTEGER,enabled INTEGER,script_path TEXT,"
                       "script_args TEXT, interval_minutes INTEGER,task_type TEXT)"))
        c.execute(text("INSERT INTO st_scheduled_tasks VALUES(157,1,'tools/run_planb_forward_matrix.py',"
                       "'--settle',30,'planb_forward_matrix')"))
    monkeypatch.setattr("server.common.scheduler_tasks.upsert_scheduler_task", lambda *a, **k: None)
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2027, 1, 2, tzinfo=tz)
    monkeypatch.setattr(fm, "datetime", Clock)
    old = dict(deepcopy(book), version="planb-forward-matrix-20270102")
    old["arms"] = old["arms"][:8]
    old["states"] = {a["key"]: old["states"][a["key"]] for a in old["arms"]}
    fm.commit(engine, dict(old, pending={"attempts": 1}))
    with pytest.raises(ValueError, match="保留"):
        fm.register(engine)
    assert fm.read(engine)["pending"] == {"attempts": 1}
    fm.commit(engine, old)
    assert fm.register(engine)["arms"] == fm.register(engine)["arms"] == 10
    assert fm.read(engine) == book

    # Signal day: 1.75T (in 1.5~2.0T), shrinking -12% (< -10%), above MA20, next day breadth=40% (<50%)
    # -> fd_off blocks dip, fd_vol_ma20_open blocks dip (shrink -12%), fd_15_20t_open ALLOWS dip!
    fd_item = _mk_item("000002", "first_dip")
    ml_item = _mk_item("600001", "domestic_mainline")
    baskets = {
        a["key"]: ([ml_item] + ([] if a["dip"] == "off" else [fd_item]))
        for a in fm.ARMS
    }
    env = dict(
        signal=PRIOR, flow_coverage=5100, flow_fingerprint="fp",
        amount_yi=17500.0, amt_ma20_yi=19900.0, amt_vs_20d_pct=-12.1, turnover=1.75e12, regular_ratio=.879,
        ew_above_ma20=True, crash_lock=False, icepoint_on=False, first_dip_on=True,
        dt_cnt=3, yzt_avg_ret_pct=3.2, active_mainline_industries=["电子"],
    )
    bars = {"000002": _mk_bar(9.95, 10.05), "600001": _mk_bar(10.05, 10.15)}
    monkeypatch.setattr(fm, "build_signal_candidates", lambda *a, **k: (baskets, env))
    monkeypatch.setattr(fm, "_load_opening_and_bars", lambda *a, **k: (40.0, bars, {"source": "09:30 竞价成交重建"}))

    now = datetime.fromisoformat(DAY + " 16:15:00").replace(tzinfo=fm.CN)
    morning = now.replace(hour=8, minute=0)
    assert fm.advance(engine, morning)["prepared"] == DAY
    frozen = fm.read(engine)
    assert fm.advance(engine, morning)["prepared"] is None and fm.read(engine) == frozen
    assert fm.snapshot(frozen, now=morning)["prepared"]["date"] == DAY
    env["regular_ratio"] = 1.2
    assert fm.advance(engine, datetime.fromisoformat(DAY + " 16:14:00").replace(tzinfo=fm.CN))["status"] == "NOT_STARTED"

    # Simulate mid-settlement crash -> must NOT write partial day
    real_settle = fm.settle_arm
    def fail_once(*a, **k):
        if a[-1] == "vol90_fdcap010":
            raise ValueError("模拟中断")
        return real_settle(*a, **k)
    monkeypatch.setattr(fm, "settle_arm", fail_once)
    with pytest.raises(ValueError):
        fm.advance(engine, now)
    assert not fm.read(engine)["days"]
    assert fm.snapshot(fm.read(engine), now=now)["status"] == "BLOCKED"

    # Recover cleanly and prove idempotency
    monkeypatch.setattr(fm, "settle_arm", real_settle)
    r1 = fm.advance(engine, now)
    assert r1["status"] == "COMPLETE" and r1["written"] == 1
    saved = deepcopy(fm.read(engine))
    assert fm.advance(engine, now)["written"] == 0 and fm.read(engine)["days"] == saved["days"]

    # Verify API response structure (arm_specs list + arm_results dict, no key collision!)
    monkeypatch.setattr(api, "get_engine", lambda: engine)
    app = FastAPI()
    app.include_router(api.router, prefix="/api")
    resp = TestClient(app).get("/api/planb-forward-matrix?date=" + DAY)
    assert resp.status_code == 200 and resp.headers["cache-control"] == "no-store"
    body = resp.json()
    assert len(body["arm_specs"]) == 10
    arms = body["arm_results"]
    # breadth=40% blocks mainline everywhere; shrink -12% blocks fd_vol_ma20_open; 1.75T+<50% allows fd_15_20t_open & ml_base_8pct!
    assert len(arms["fd_off"]["trades"]) == 0
    assert len(arms["fd_vol_ma20_open"]["trades"]) == 0
    assert len(arms["fd_15_20t_open"]["trades"]) == 1
    assert len(arms["ml_base_8pct"]["trades"]) == 1
    assert body["env"]["regular_ratio"] == .879 and not arms[fm.PAIRED_BASE]["trades"]
    assert arms[fm.PAIRED_CAP]["paired_delta"] == 0
    assert not arms[fm.PAIRED_CAP]["trades"]
    # The two plans differ on first-dip size alone. Use raw yuan even when display values round.
    env_2t = dict(env, turnover=2e12, regular_ratio=.95)
    assert fm._dip_env_allowed("vol90", env_2t, 45.0, item={"amount": 25e8})[0]
    assert not fm._dip_env_allowed("vol90_fdcap010", env_2t, 45.0, item={"amount": 25e8})[0]
    assert fm._dip_env_allowed("vol90_fdcap010", env_2t, 45.0, item={"amount": 8e8})[0]
    assert fm._dip_env_allowed("vol90_fdcap010", dict(env_2t, turnover=2.8e12), 45., item={"amount": 35e8})[0]
    fm.commit(engine, dict(saved, version="planb-forward-matrix-20270102"))
    with pytest.raises(ValueError):
        fm.register(engine)
    assert fm.read(engine)["days"] == saved["days"]

    # Verify planb-auction.js renders both panels in Node without error
    js_check = f"""
const assert = require('node:assert/strict');
global.window = {{ refreshAll() {{}} }};
require('./server/static/js/planb-auction.js');
const container = {{ querySelector() {{ return {{ onclick: null }}; }} }};
const pairDoc = {{ status:'NOT_STARTED', first_date:'2027-01-04', initial_cash:50000, history:[], message:'等待结算' }};
const matDoc = {resp.text};
const req = async url => url.includes('forward-matrix') ? matDoc : pairDoc;
const esc = s => String(s == null ? '' : s);
(async () => {{
    await window.PlanBAuction.load(container, '', req, esc);
    assert.ok(container.innerHTML.includes('2027 前瞻并行对照矩阵'));
    assert.ok(container.innerHTML.includes('首阴门控A'));
    assert.ok(container.innerHTML.includes('较基准差额'));
    assert.ok(container.innerHTML.includes('低量组减基础组'));
}})().catch(e => {{ console.error(e); process.exitCode = 1; }});
"""
    jres = subprocess.run(
        ["node", "-"], input=js_check, cwd=Path(__file__).resolve().parents[1],
        capture_output=True, encoding="utf-8", timeout=20, check=False,
    )
    assert jres.returncode == 0, jres.stderr

    # A missing pre-open snapshot may not be recreated using end-of-day features.
    fm.commit(engine, book)
    monkeypatch.setattr(fm, "build_signal_candidates", lambda *a, **k: pytest.fail("look-ahead"))
    assert fm.advance(engine, now)["written"] == 1
    gap = fm.snapshot(fm.read(engine), now=now)
    assert gap["no_signal"] and all(not x["trades"] for x in gap["arm_results"].values())


def test_eastmoney_margin_and_lifting_parsing_units_aggregation_and_readback():
    class FakeResp:
        def __init__(self, payload, status=200):
            self._p, self.status_code = payload, status
        def json(self):
            return self._p

    class FakeSession:
        def __init__(self, payloads):
            self.payloads = list(payloads)
        def get(self, url, params=None, headers=None, timeout=15):
            return FakeResp(self.payloads.pop(0))

    # 1) Margin parsing + SQLite atomic write
    m_sess = FakeSession([{
        "success": True,
        "result": {
            "pages": 1,
            "data": [
                {"DIM_DATE": "2026-12-30 00:00:00", "RZYE": 2151016509806, "RQYE": 29918195261, "RZRQYE": 2180934705067, "RZRQYECZ": 2121098314545},
                {"DIM_DATE": "2026-12-29 00:00:00", "RZYE": 2159132159279, "RQYE": 29707721851, "RZRQYE": 2188839881130, "RZRQYECZ": 2129424437428},
            ],
        },
    }])
    mdf = sync_ml.fetch_margin_frame(start_date="2026-12-01", end_date="2027-01-02", session=m_sess)
    assert list(mdf["trade_date"]) == ["2026-12-29", "2026-12-30"]
    assert pytest.approx(mdf.iloc[-1]["rzye"] / 1e8, abs=0.1) == 21510.2

    # 2) Lifting unit conversion & multi-tranche same-day aggregation (001232 嘉立创)
    l_sess = FakeSession([{
        "success": True,
        "result": {
            "pages": 1,
            "data": [
                {
                    "SECURITY_CODE": "001232", "SECURITY_NAME_ABBR": "嘉立创", "FREE_DATE": "2027-01-05 00:00:00",
                    "CURRENT_FREE_SHARES": 100.0, "ABLE_FREE_SHARES": 100.0,
                    "LIFT_MARKET_CAP": 20101.0, "ALIFT_MARKET_CAP": 20101.0,
                    "TOTAL_RATIO": 0.002, "NEW": 201.01,
                },
                {
                    "SECURITY_CODE": "001232", "SECURITY_NAME_ABBR": "嘉立创", "FREE_DATE": "2027-01-05 00:00:00",
                    "CURRENT_FREE_SHARES": 40.792, "ABLE_FREE_SHARES": 40.792,
                    "LIFT_MARKET_CAP": 8199.59992, "ALIFT_MARKET_CAP": 8199.59992,
                    "TOTAL_RATIO": 0.000534, "NEW": 201.01,
                },
            ],
        },
    }])
    ldf, is_empty = sync_ml.fetch_lifting_frame(start_date="2027-01-01", end_date="2027-01-10", session=l_sess)
    assert not is_empty and len(ldf) == 1
    row = ldf.iloc[0]
    assert row["stock_code"] == "001232" and row["lift_date"] == "2027-01-05"
    assert pytest.approx(row["volume"], rel=1e-6) == 1_407_920.0
    assert pytest.approx(row["amount"], rel=1e-6) == 283_005_999.2
    assert pytest.approx(row["ratio"], rel=1e-4) == 0.2534
    assert pytest.approx(row["price"], rel=1e-6) == 201.01

    # 3) Provider-declared 9201 empty is legal; non-9201 failure fails closed
    empty_sess = FakeSession([{"success": False, "code": 9201, "message": "返回数据为空"}])
    edf, is_empty2 = sync_ml.fetch_lifting_frame(start_date="2027-01-01", end_date="2027-01-10", session=empty_sess)
    assert is_empty2 and edf.empty
    bad_sess = FakeSession([{"success": False, "code": 500, "message": "server error"}])
    with pytest.raises(RuntimeError):
        sync_ml.fetch_lifting_frame(start_date="2027-01-01", end_date="2027-01-10", session=bad_sess)

    # 4) SQLite write + market_behavior_engine readback proof
    eng = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    with eng.begin() as c:
        c.execute(text("CREATE TABLE st_securities_margin (trade_date TEXT PRIMARY KEY, rzye REAL, rqye REAL, rzrqye REAL, rzrqyecz REAL, etl_sync_at TEXT)"))
        c.execute(text("CREATE TABLE st_stock_lifting_last_month (id INTEGER PRIMARY KEY AUTOINCREMENT, stock_code TEXT, short_name TEXT, lift_date TEXT, volume REAL, amount REAL, ratio REAL, price REAL, etl_sync_at TEXT)"))
        c.execute(text("CREATE TABLE si_trade_calendar (trade_date TEXT PRIMARY KEY, trade_status INTEGER)"))
        c.execute(text("CREATE TABLE st_a_list_info (trade_date TEXT, stock_code TEXT, operate_name TEXT, reason TEXT, a_buy_amount REAL, a_sell_amount REAL, a_net_amount REAL)"))
        c.execute(text("CREATE TABLE sm_etf_kline (etf_code TEXT, trade_date TEXT, k_type INTEGER, adjust_type INTEGER, close REAL, change_pct REAL, amount REAL)"))
        c.execute(text("CREATE TABLE sm_stock_capital_flow_daily (trade_date TEXT, stock_code TEXT, main_net_inflow REAL, sm_net_inflow REAL)"))
        c.execute(text("CREATE TABLE st_notice_em (stock_code TEXT, notice_date TEXT, title TEXT)"))
        for d in ("2026-12-30", "2026-12-31", "2027-01-04", "2027-01-05"):
            c.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": d})
    sync_ml.write_margin_frame(eng, mdf)
    sync_ml.write_lifting_frame(eng, ldf, start_date="2027-01-01", end_date="2027-01-10")
    with eng.connect() as conn:
        cal = mbe._build_funding_calendar_section(conn, "2026-12-31")
        assert cal["lifting"]["available"] is True
        assert cal["lifting"]["next_7d_count"] == 1
        assert pytest.approx(cal["lifting"]["next_7d_amount_yi"], abs=0.1) == 2.8
        assert cal["lifting"]["top_items"][0]["name"] == "嘉立创"
        game = mbe._build_capital_game_section(
            conn,
            "2026-12-31",
            ["2026-12-31", "2026-12-30"],
            {"tone": "neutral", "label": "常态", "broken_zt_rate_pct": 20.0, "intraday_fade_count": 5, "crash_le_neg7_count": 2},
            {},
        )
        assert game["margin_feed"]["available"] is True
        assert game["margin_feed"]["trade_date"] == "2026-12-30"
        assert pytest.approx(game["margin_feed"]["rzye_yi"], abs=0.2) == 21510.2
        assert pytest.approx(game["margin_feed"]["delta_yi"], abs=0.2) == -81.2

    # 5) Verify CLI main() passes exact mysql_named_lock(..., timeout_seconds=10) signature
    called_lock = {}
    from contextlib import contextmanager
    @contextmanager
    def _fake_lock(_eng, name, *, timeout_seconds=0):
        called_lock["name"] = name
        called_lock["timeout_seconds"] = timeout_seconds
        yield None
    orig_lock = sync_ml.mysql_named_lock
    orig_eng = sync_ml.create_tool_engine
    orig_fetch = sync_ml.fetch_margin_frame
    try:
        sync_ml.mysql_named_lock = _fake_lock
        sync_ml.create_tool_engine = lambda **kw: eng
        sync_ml.fetch_margin_frame = lambda **kw: mdf
        rc = sync_ml.main(["--dataset", "margin", "--days", "10", "--json"])
        assert rc == 0
        assert called_lock == {"name": "probiga:eastmoney_margin_lifting:margin", "timeout_seconds": 10}
    finally:
        sync_ml.mysql_named_lock = orig_lock
        sync_ml.create_tool_engine = orig_eng
        sync_ml.fetch_margin_frame = orig_fetch
