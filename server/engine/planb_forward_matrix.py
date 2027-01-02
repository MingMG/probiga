"""2027 pure-simulation forward-test matrix for Plan B mainline flow/ranking & first-dip volume gates.

Strictly paper-only: no broker access, no live parameter mutation, no overlap with _planb_mainline_pair_2027.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, time, timedelta
from math import isfinite
import json
import time as clock
from typing import Any
from uuid import uuid4

import pandas as pd
from sqlalchemy import text

from server.common.research_execution_math import can_buy
from server.engine import planb_auction as sim, planb_pair as pair, solo_risk_guard as paper, verified_strategy as plan
from server.engine.market_truth import _kv_write, _recent_trade_dates

KEY = "_planb_forward_matrix_2027"
TASK = "planb_forward_matrix"
VERSION = "planb-forward-matrix-20270102-v2"
FIRST = pair.FIRST
START = time(16, 15)
CUTOFF = time(8, 30)
INITIAL = 50_000.0
CN = pair.CN
PAIRED_BASE = "fixed8_vol90"
PAIRED_CAP = "fixed8_vol90_fdcap"
PAIRED_MODES = ("vol90", "vol90_fdcap010")

ARMS: tuple[dict[str, Any], ...] = (
    dict(key="ml_base_8pct", group="主线资金门槛与稳定排序", label="基准 · 主线8% + 原小池排序 + 首阴全开",
         ml_floor=8.0, rank="pool", dip="base"),
    dict(key="ml_8pct_stable", group="主线资金门槛与稳定排序", label="稳排 · 主线8% + 全池稳排 + 首阴全开",
         ml_floor=8.0, rank="stable", dip="base"),
    dict(key="ml_5pct_stable", group="主线资金门槛与稳定排序", label="主线5% + 全池稳排 + 首阴全开",
         ml_floor=5.0, rank="stable", dip="base"),
    dict(key="ml_pos_stable", group="主线资金门槛与稳定排序", label="主线仅正流入 + 全池稳排 + 首阴全开",
         ml_floor=0.0, rank="stable", dip="base"),
    dict(key="fd_off", group="首阴市场量能与环境门控", label="关闭首阴（仅主线8% + 冰点）",
         ml_floor=8.0, rank="pool", dip="off"),
    dict(key="fd_vol_ma20_open", group="首阴市场量能与环境门控", label="首阴门控A · 非缩量(≥90%)+20日线上+红开<50%",
         ml_floor=8.0, rank="pool", dip="vol_ma20_open"),
    dict(key="fd_15_20t_open", group="首阴市场量能与环境门控", label="首阴门控B · 1.5~2.0万亿+红开<50%",
         ml_floor=8.0, rank="pool", dip="15_20t_open"),
    dict(key="combo_5pct_env", group="双优联合对照", label="联合 · 主线5%稳排 + 首阴门控A",
         ml_floor=5.0, rank="stable", dip="vol_ma20_open"),
    dict(key="fixed8_vol90", group="双AI收敛底座", label="收敛底座 · 主线8%稳排 + 首阴缩量>10%停",
         ml_floor=8.0, rank="stable", dip="vol90"),
    dict(key="fixed8_vol90_fdcap", group="双AI收敛假说", label="量能假说 · 底座 + <2.5万亿时首阴限个股占比<0.10%",
         ml_floor=8.0, rank="stable", dip="vol90_fdcap010"),
)
ARM_MAP = {a["key"]: a for a in ARMS}


def initial_state() -> dict[str, Any]:
    return dict(
        cash=INITIAL,
        initial_capital=INITIAL,
        verified_strategy_version=plan.VERIFIED_STRATEGY_VERSION,
        open_positions=[],
        closed_trades=[],
        equity=INITIAL,
        intraday_max_drawdown_pct=0.0,
    )


def read(engine) -> dict[str, Any] | None:
    with engine.connect() as conn:
        return pair._raw(conn, KEY)


def commit(engine, book: dict[str, Any]) -> None:
    doc = json.loads(json.dumps(book, ensure_ascii=False, allow_nan=False))
    _kv_write(engine, KEY, doc, updated_by=TASK)
    if read(engine) != doc:
        raise ValueError("前瞻对照矩阵写入后读回不一致")


def _check_book(book, days):
    if (not book or book.get("version") != VERSION or book.get("dates") != days
            or book.get("strategy_version") != plan.VERIFIED_STRATEGY_VERSION
            or book.get("selection_rule_version") != plan.SELECTION_RULE_VERSION
            or sorted(book["days"]) != days[1:1 + len(book["days"])]
            or book["arms"] != list(ARMS) or set(book["states"]) != set(ARM_MAP)):
        raise ValueError("前瞻矩阵登记、分组或账本日期不一致，未覆盖")


def register(engine) -> dict[str, Any]:
    from server.common.scheduler_tasks import upsert_scheduler_task

    days = pair.calendar(engine)
    book = read(engine)
    if book is None:
        book = dict(
            version=VERSION,
            strategy_version=plan.VERIFIED_STRATEGY_VERSION,
            selection_rule_version=plan.SELECTION_RULE_VERSION,
            dates=days,
            arms=[dict(a) for a in ARMS],
            registered_at=datetime.now(CN).isoformat(timespec="seconds"),
            states={a["key"]: initial_state() for a in ARMS},
            days={},
            pending=None,
        )
        commit(engine, book)
    elif book["arms"] != list(ARMS):
        # Only expand an untouched registration before the first session. Never invent past equity.
        old = book["arms"]
        if (not old or old != list(ARMS[:len(old)]) or book["days"] or book.get("pending") or book.get("prepared")
                or book["states"] != {a["key"]: initial_state() for a in old}
                or datetime.now(CN).date().isoformat() >= FIRST):
            raise ValueError("前瞻矩阵已开始或口径发生变化，原账本保留")
        book["states"].update({a["key"]: initial_state() for a in ARMS[len(old):]})
        book["arms"] = list(ARMS)
        book["version"] = VERSION
        _check_book(book, days)
        commit(engine, book)
    _check_book(book, days)
    spec = dict(
        task_type=TASK,
        task_name="Plan B 2027前瞻矩阵对照（主线门槛/稳排/首阴量能）",
        group_name="策略研究",
        script_path="tools/run_planb_forward_matrix.py",
        script_args="--settle",
        date_param="",
        interval_minutes=30,
        cron_time="",
        enabled=1,
        description=f"盘前固定候选，盘后按09:30/09:31行情结算{len(ARMS)}组主线与首阴对照，仅模拟。",
    )
    upsert_scheduler_task(
        engine,
        spec,
        lookup_where="task_type=:t",
        lookup_params={"t": TASK},
        update_exclude=set(spec) - {"description"},
    )
    with engine.connect() as conn:
        task = conn.execute(
            text("SELECT id,enabled,script_path,script_args,interval_minutes FROM st_scheduled_tasks WHERE task_type=:t"),
            {"t": TASK},
        ).one()
    return dict(task_id=task.id, version=VERSION, arms=len(book["states"]), sessions=len(days) - 1, records=len(book["days"]))


def _attach_plans(recs: list[dict[str, Any]], *, signal: str, day: str, sell_date: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for idx, rec in enumerate(recs, 1):
        item = dict(rec)
        item["verified_plan"] = plan.build_operation_plan(
            item, signal_date=signal, buy_date=day, sell_date=sell_date, rank=idx
        )
        out.append(item)
    return out


def _apply_drive_filter(
    recs: list[dict[str, Any]],
    drive_map: dict[str, dict[str, Any]],
    filter_mode: str,
    max_picks: int,
) -> list[dict[str, Any]]:
    kept: list[dict[str, Any]] = []
    for rec in recs:
        sc = str(rec["stock_code"]).zfill(6)
        if not can_buy(sc):
            continue
        item = dict(rec)
        dn = drive_map.get(sc)
        if dn:
            item["drive_nature"] = dn
        if filter_mode == "strict_active_lead":
            if not dn or not dn.get("has_minute") or dn.get("code") != "ACTIVE_LEAD":
                continue
        elif filter_mode == "drop_1m_follower":
            if dn and dn.get("has_minute") and dn.get("code") in {"FOLLOWER_UP", "PASSIVE_UP"}:
                continue
        kept.append(item)
    if filter_mode != "none":
        kept.sort(
            key=lambda r: (int((r.get("drive_nature") or {}).get("tier") or 0), float(r.get("score") or 0.0)),
            reverse=True,
        )
    return kept[:max_picks]


def _volume_inputs(engine, signal):
    # Unrounded Shanghai/Shenzhen turnover for the size cap. Exclude risk names and
    # the first five regular observations only for the 20-session volume comparison.
    dates = _recent_trade_dates(engine, signal, 30)
    if len(dates) < 25 or dates[-1] != signal:
        raise ValueError(f"{signal} 量能计算需要完整的交易日历")
    with engine.connect() as conn:
        frame = pd.read_sql(text("""
            SELECT /*+ MAX_EXECUTION_TIME(15000) */ trade_date,stock_code,short_name,amount
            FROM sm_stock_kline
            WHERE k_type=1 AND adjust_type=0 AND trade_date BETWEEN :first AND :last
              AND LEFT(stock_code,2) IN ('00','30','60','68')
              AND close>0 AND pre_close>0 AND open>0 AND low>0 AND amount>0 AND volume>0
              AND high>=GREATEST(open,close) AND low<=LEAST(open,close)
              AND quality_status IN ('VERIFIED','SOURCE_VERIFIED','QMT_ATTESTED') AND permission_status='SUPPORTED'
        """), conn, params={"first": dates[0], "last": signal})
        coverage = conn.execute(text("""
            SELECT DISTINCT trade_date FROM qmt_history_coverage_manifest
            WHERE dataset='stock_daily' AND trade_date BETWEEN :first AND :last AND status='EXACT'
              AND strategy_eligible=1 AND actual_traded_count=expected_traded_count
              AND entity_count=expected_entity_count
        """), dict(first=dates[-20], last=signal)).scalars().all()
    if set(str(d)[:10] for d in coverage) != set(dates[-20:]):
        raise ValueError(f"{signal} 近20日完整日线回执不足")
    frame["trade_date"] = frame.trade_date.astype(str).str[:10]
    if frame.duplicated(["stock_code", "trade_date"]).any() or set(frame.trade_date) != set(dates):
        raise ValueError(f"{signal} 日线日期缺失或重复")
    total = float(frame.loc[frame.trade_date == signal, "amount"].sum())
    regular = frame[~frame.short_name.str.contains("ST|退", case=False, na=True)].sort_values("trade_date")
    amount = regular[regular.groupby("stock_code").cumcount() >= 5].groupby("trade_date").amount.sum()
    window = amount.reindex(dates[-20:])
    if not (window > 0).all() or not isfinite(total) or not 0 < total:
        raise ValueError(f"{signal} 常规股成交额缺失")
    return dict(turnover=total, regular_turnover=float(window.iloc[-1]), regular_avg20=float(window.mean()),
                regular_ratio=float(window.iloc[-1] / window.mean()))


def build_signal_candidates(engine, signal: str, day: str, sell_date: str) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
    """Build all arms from one pre-entry snapshot."""
    cov, daily_rows = plan.flow_coverage(engine, signal)
    sufficient, minimum = plan.flow_coverage_sufficient(cov, daily_rows)
    if not sufficient:
        raise ValueError(f"{signal} 资金流覆盖不足（{cov} < {minimum}），等待补齐")
    loaded = plan._load_frame(engine, signal)
    if loaded is None:
        raise ValueError(f"{signal} 信号面板未就绪")
    s0, market, ind3, fingerprint = loaded
    if s0.empty or signal not in market:
        raise ValueError(f"{signal} 特征面板缺失，等待日线与资金流")

    m = market[signal]
    ret10 = m.get("ret10")
    ret20_m = m.get("ret20")
    amt_yi = m.get("amt")
    amt_ma20_yi = m.get("amt_ma20")
    amt_vs_20d_pct = m.get("amt_vs_20d_pct")
    if amt_yi is None or not isfinite(amt_yi) or amt_yi <= 0:
        raise ValueError(f"{signal} 全市场成交额缺失")
    if amt_ma20_yi is None or not isfinite(amt_ma20_yi) or amt_ma20_yi <= 0 or amt_vs_20d_pct is None or not isfinite(amt_vs_20d_pct):
        raise ValueError(f"{signal} 近20日成交均值缺失")

    dt_cnt = int(round(plan._f(m.get("dt_cnt"), 0.0)))
    crash = ret10 is not None and isfinite(ret10) and ret10 <= plan.CRASH_LOCK_RET10_PCT
    up, hud, prev1 = plan._f(m.get("up"), 50.0), plan._f(m.get("hud_up"), 50.0), plan._f(m.get("prev1_up"), float("nan"))
    icepoint_on = bool(
        not crash
        and up < plan.ICEPOINT_UP_MAX_PCT
        and hud < plan.ICEPOINT_HUD_UP_MAX_PCT
        and (isfinite(prev1) and prev1 < plan.ICEPOINT_PREV1_UP_MAX_PCT)
    )
    idx_ma20 = m.get("idx_ma20", float("nan"))
    ew_above = bool(isfinite(idx_ma20) and plan._f(m.get("idx"), 0.0) >= idx_ma20)
    yzt_avg_ret = m.get("yzt_avg_ret", float("nan"))
    yzt_ok = yzt_avg_ret is not None and isfinite(yzt_avg_ret) and float(yzt_avg_ret) >= plan.FIRST_DIP_MIN_YZT_RET_PCT
    first_dip_on = bool(not crash and dt_cnt <= plan.FIRST_DIP_MAX_DT_CNT and yzt_ok)

    radar = plan.compute_mainline_radar(
        s0, None if (ret20_m is None or not isfinite(ret20_m)) else ret20_m, engine=engine, trade_date=signal
    )
    is_zt_s0 = (s0["is_main"] & (s0["change_pct"] >= 9.5)) | ((~s0["is_main"]) & (s0["change_pct"] >= 19.5))
    ind_zt_map = {
        str(ind): int(cnt)
        for ind, cnt in s0.assign(_zt=is_zt_s0).groupby("industry")["_zt"].sum().items()
        if str(ind) and str(ind) != "其他"
    }
    radar_inds = {str(x.get("industry") or "") for x in (radar.get("sectors") or []) if x.get("industry")}
    strong_zt_inds = {
        ind for ind, p3 in ind3.items()
        if p3 >= plan.RESONANCE_INDUSTRY_3D_PCT and ind_zt_map.get(ind, 0) >= plan.DOMESTIC_MAINLINE_MIN_ZT
    }
    active_ml_inds = sorted(radar_inds | strong_zt_inds)
    mainline_on = bool(not crash and active_ml_inds)

    # 1) Icepoint (identical across all arms)
    ice_raw = (
        plan._ranked(
            plan._filter(s0, 0.3, 5.5, 1.5e8, ret10_lo=-6.0, ret10_hi=10.0),
            "icepoint",
            max(12, plan.STRATEGIES["icepoint"]["max_picks"] * 3),
        )
        if icepoint_on
        else []
    )

    # 2) Mainline pools: frozen positive-flow universe prevents rank drift when floor moves 8 -> 5 -> 0
    ml_variants: dict[tuple[float, str], list[dict[str, Any]]] = {}
    if mainline_on:
        ml_pos_df = plan._filter(
            s0,
            0.0,
            6.5,
            2.0e8,
            inds=set(active_ml_inds),
            ret10_lo=-5.0,
            ret10_hi=plan.MAINLINE_MAX_RET10_PREV_PCT,
            min_cf5_ratio=None,
        )
        limit_ml = max(12, plan.STRATEGIES["domestic_mainline"]["max_picks"] * 3)
        for floor, rank_mode in {(a["ml_floor"], a["rank"]) for a in ARMS}:
            if ml_pos_df.empty:
                ml_variants[(floor, rank_mode)] = []
                continue
            if floor > 0:
                sub = ml_pos_df[
                    ml_pos_df["amt5"].notna()
                    & (ml_pos_df["amt5"] > 0)
                    & ml_pos_df["cf5_ratio"].notna()
                    & (ml_pos_df["cf5_ratio"] >= floor)
                ]
            else:
                sub = ml_pos_df
            if sub.empty:
                ml_variants[(floor, rank_mode)] = []
                continue
            scored = plan._score_stable(sub, ml_pos_df) if rank_mode == "stable" else plan._score(sub)
            recs = [plan._record(str(sc), r, "domestic_mainline", float(r["sc"])) for sc, r in scored.iterrows()]
            ml_variants[(floor, rank_mode)] = plan.cap_per_industry(recs, limit_ml)
    else:
        for floor, rank_mode in {(a["ml_floor"], a["rank"]) for a in ARMS}:
            ml_variants[(floor, rank_mode)] = []

    # 3) First-dip base candidates
    fd_raw: list[dict[str, Any]] = []
    if first_dip_on and "prev_zt" in s0.columns:
        fd_sub = s0[
            s0["prev_zt"].fillna(False).astype(bool)
            & (~s0["is_zt"].fillna(False).astype(bool))
            & s0["change_pct"].between(plan.FIRST_DIP_CHG_MIN_PCT, plan.FIRST_DIP_CHG_MAX_PCT)
            & (s0["vol_ratio5"] <= plan.FIRST_DIP_MAX_VOL_RATIO5)
            & (s0["close"] >= s0["ma5"])
            & (s0["amount"] >= plan.FIRST_DIP_MIN_AMT_YUAN)
        ].copy()
        if not fd_sub.empty:
            fd_sub = fd_sub.loc[fd_sub.index.map(can_buy)].copy()
        if not fd_sub.empty:
            fd_sub["sc"] = fd_sub["amount"].rank(pct=True) * 100.0
            fd_sub = fd_sub.sort_values("amount", ascending=False)
            raw_list = [plan._record(str(sc), r, "first_dip", float(r["sc"])) for sc, r in fd_sub.iterrows()]
            fd_raw = plan.cap_per_industry(raw_list, max(12, plan.STRATEGIES["first_dip"]["max_picks"] * 3))

    # 4) Single batched 1-minute active/follower classification across union of all candidate codes
    all_codes = sorted({
        str(c["stock_code"]).zfill(6)
        for lst in [ice_raw, fd_raw, *ml_variants.values()]
        for c in lst
    })
    drive_map: dict[str, dict[str, Any]] = {}
    if all_codes:
        mmed = plan._f(m.get("med_chg"), 0.0)
        ind_med = {
            str(ind_k): float(grp["change_pct"].median())
            for ind_k, grp in s0.groupby("industry")
            if str(ind_k) and len(grp) > 0
        }
        kmap = {
            sc_c: {
                "open": plan._f(s0.loc[sc_c, "open"]),
                "high": plan._f(s0.loc[sc_c, "high"]),
                "low": plan._f(s0.loc[sc_c, "low"]),
                "close": plan._f(s0.loc[sc_c, "close"]),
                "change_pct": plan._f(s0.loc[sc_c, "change_pct"]),
                "amount": plan._f(s0.loc[sc_c, "amount"]),
                "main_net_inflow": plan._flow(s0.loc[sc_c, "main_net_inflow"]),
                "industry": str(s0.loc[sc_c, "industry"] or ""),
            }
            for sc_c in all_codes
            if sc_c in s0.index
        }
        drive_map = plan.classify_drive_nature(
            engine, signal, all_codes, kline_map=kmap, market_median_pct=mmed, industry_medians=ind_med
        )

    ice_final = _attach_plans(
        _apply_drive_filter(ice_raw, drive_map, "drop_1m_follower", plan.STRATEGIES["icepoint"]["max_picks"]),
        signal=signal,
        day=day,
        sell_date=sell_date,
    )
    fd_final = _attach_plans(
        _apply_drive_filter(fd_raw, drive_map, "none", plan.STRATEGIES["first_dip"]["max_picks"]),
        signal=signal,
        day=day,
        sell_date=sell_date,
    )
    ml_final = {
        k: _attach_plans(
            _apply_drive_filter(v, drive_map, "strict_active_lead", plan.STRATEGIES["domestic_mainline"]["max_picks"]),
            signal=signal,
            day=day,
            sell_date=sell_date,
        )
        for k, v in ml_variants.items()
    }

    baskets: dict[str, list[dict[str, Any]]] = {}
    for arm in ARMS:
        seen: set[str] = set()
        items: list[dict[str, Any]] = []
        for rec in ml_final[(arm["ml_floor"], arm["rank"])] + ice_final:
            if rec["stock_code"] not in seen:
                seen.add(rec["stock_code"])
                items.append(rec)
        if arm["dip"] != "off":
            for rec in fd_final:
                if rec["stock_code"] not in seen:
                    seen.add(rec["stock_code"])
                    items.append(rec)
        baskets[arm["key"]] = items

    env = dict(
        **_volume_inputs(engine, signal),
        signal=signal,
        flow_coverage=cov,
        flow_fingerprint=fingerprint,
        amount_yi=round(float(amt_yi), 1),
        amt_ma20_yi=round(float(amt_ma20_yi), 1),
        amt_vs_20d_pct=round(float(amt_vs_20d_pct), 1),
        ew_above_ma20=ew_above,
        crash_lock=crash,
        icepoint_on=icepoint_on,
        first_dip_on=first_dip_on,
        dt_cnt=dt_cnt,
        yzt_avg_ret_pct=None if (yzt_avg_ret is None or not isfinite(yzt_avg_ret)) else round(float(yzt_avg_ret), 2),
        active_mainline_industries=active_ml_inds,
    )
    return baskets, env


def _dip_env_allowed(
    dip_mode: str,
    env: dict[str, Any],
    breadth: float,
    item: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    if dip_mode in PAIRED_MODES:
        if env["regular_ratio"] < .9:
            return False, "常规股成交额低于含信号日20日均额的90%"
        if dip_mode == "vol90_fdcap010" and env["turnover"] < 2.5e12:
            if not item or not 0 < float(item["amount"]) <= env["turnover"]:
                raise ValueError("缺少有效的首阴个股成交额")
            if float(item["amount"]) * 1000 >= env["turnover"]:
                return False, "市场低于2.5万亿元，首阴个股成交占比达到0.1%"
        return True, ""
    if dip_mode == "off":
        return False, "对照组已关闭首阴模式"
    if dip_mode == "base":
        return True, ""
    if dip_mode == "vol_ma20_open":
        reasons: list[str] = []
        if env["amt_vs_20d_pct"] < -10.0:
            reasons.append(f"全市场缩量{env['amt_vs_20d_pct']:+.1f}%<-10%")
        if not env["ew_above_ma20"]:
            reasons.append("全A破20日线")
        if breadth >= 50.0:
            reasons.append(f"红开{breadth:.1f}%≥50%")
        return (not reasons), "首阴门控A拦回：" + "、".join(reasons)
    if dip_mode == "15_20t_open":
        reasons = []
        amt_wy = env["amount_yi"] / 10000.0
        if not (1.5 <= amt_wy < 2.0):
            reasons.append(f"前日成交{amt_wy:.2f}万亿不在1.5~2.0万亿")
        if breadth >= 50.0:
            reasons.append(f"红开{breadth:.1f}%≥50%")
        return (not reasons), "首阴门控B拦回：" + "、".join(reasons)
    raise ValueError(f"unknown dip_mode: {dip_mode}")


def settle_arm(
    previous: dict[str, Any],
    day: str,
    signal: str,
    items: list[dict[str, Any]],
    breadth: float,
    bars: dict[str, dict[str, Any]],
    env: dict[str, Any],
    dip_mode: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Exact 09:30 print -> 09:31 minute fill -> 240-minute exit simulation for one arm."""
    state = deepcopy(previous)
    trades: list[dict[str, Any]] = []
    for p in state["open_positions"]:
        bar = bars[p["stock_code"]]
        if not bar["suspended"] and abs(bar["pre_close"] - p["latest_price"]) > 0.005:
            raise ValueError(f"{p['stock_code']} 持仓前收变化，需核对权益")

    eligible: list[dict[str, Any]] = []
    picks: dict[str, dict[str, Any]] = {}
    for item in items:
        code, vp = item["stock_code"], item["verified_plan"]
        sk = vp["strategy_key"]
        bar = bars[code]
        pick = picks[code] = dict(code=code, name=item["stock_name"], strategy=sk, gap_pct=None, action="不买入")
        if sk == "first_dip":
            if dip_mode in PAIRED_MODES:
                amount, total = float(item["amount"]), float(env["turnover"])
                if not (0 < amount <= total and isfinite(total)):
                    raise ValueError(f"{code} 首阴成交额或全市场成交额异常")
                pick["stock_share_pct"] = amount / total * 100
            ok_dip, dip_reason = _dip_env_allowed(dip_mode, env, breadth, item=item)
            if not ok_dip:
                pick["reason"] = dip_reason
                continue
        if bar["suspended"] or bar.get("restricted"):
            pick["reason"] = "当日停牌或风险警示"
            continue
        if bar.get("auction_open") is None:
            pick["reason"] = "集合竞价未成交"
            continue
        op = float(bar["auction_open"])
        if abs(bar["pre_close"] - item["close"]) > 0.005:
            pick["reason"] = "前收发生变化，原计划价不适用"
            continue
        gap = round((op / bar["pre_close"] - 1.0) * 100.0, 8)
        pick["gap_pct"] = gap
        req_min = vp.get("requires_market_open_up_pct") if sk == "domestic_mainline" else None
        req_max = vp.get("max_market_open_up_pct") if sk == "domestic_mainline" else None
        status, reason = plan.auction_gate(
            gap,
            at_limit=op >= bar["limit_up"],
            market_open_up_pct=breadth,
            requires_market_open_up_pct=req_min,
            max_market_open_up_pct=req_max,
            gap_up_skip_pct=vp["gap_up_skip_pct"],
            gap_down_skip_pct=vp["gap_down_skip_pct"],
        )
        if status == "EXECUTABLE":
            eligible.append(dict(item, auction_open=op, auction_status=status))
            pick["reason"] = "持仓、现金或整手预算限制"
        else:
            pick["reason"] = reason.replace("09:26 ", "")

    pool = dict(
        flat_items=eligible,
        trade_date=signal,
        verified_strategy_version=plan.VERIFIED_STRATEGY_VERSION,
        selection_rule_version=plan.SELECTION_RULE_VERSION,
        auction_confirmed_at=day + " 09:30:00",
    )
    caps = dict(effective_position_cap_pct=100, effective_single_cap_pct=plan.S_TIER_WEIGHT_PCT)
    account = None
    if dip_mode in PAIRED_MODES:
        from server.engine.planb_study import costs
        caps["effective_single_cap_pct"] = 50
        account = costs(25)
    orders = paper._freeze_paper_buys(state, pool, {}, caps, day + " 09:30:00", account=account)
    for order in orders:
        code = order["stock_code"]
        bar = bars[code]
        pick = picks[code]
        pick.update(order_qty=order["shares"], limit=order["limit_price"], price_0931=bar["minutes"][0][1])
        rejection = paper._paper_buy(state, order, bar, day, account=account)
        if rejection:
            pick.update(reason=sim.REASONS.get(rejection, "成交条件不满足"), rejection=rejection)
        else:
            pos = state["open_positions"][-1]
            pick.update(action="模拟买入", reason="竞价、限价与成交量均通过")
            trades.append(dict(
                code=code,
                name=pos["stock_name"],
                strategy=pos.get("strategy_key"),
                time="09:31",
                side="买入",
                qty=pos["shares"],
                price=pos["entry_price"],
                fees=pos["entry_fee"],
                pnl=None,
                reason=pick["reason"],
            ))

    for p in state["open_positions"]:
        paper._prepare_paper_position(p, bars[p["stock_code"]], day)
    grid = next((bars[p["stock_code"]]["minutes"] for p in state["open_positions"] if not bars[p["stock_code"]]["suspended"]), [])
    for i, (stamp, _, _) in enumerate(grid):
        for p in list(state["open_positions"]):
            before = p["shares"]
            if paper._paper_position_minute(state, p, bars[p["stock_code"]], day, i, account=account):
                state["open_positions"].remove(p)
                trades.append(sim._sale(state["closed_trades"][0], False))
            elif p["shares"] != before:
                trades.append(sim._sale(p, True))
        paper._mark_minute_drawdown(state, day + " " + stamp + ":00")
        if not state["open_positions"]:
            break

    positions = []
    value = state["cash"]
    for p in state["open_positions"]:
        paper._mark_paper_position(p, bars[p["stock_code"]], day, False)
        cost = p["initial_cost_amount"] / p["initial_shares"]
        value += p["shares"] * p["latest_price"]
        positions.append(dict(
            code=p["stock_code"],
            name=p["stock_name"],
            strategy=p.get("strategy_key"),
            qty=p["shares"],
            price=p["latest_price"],
            buy_date=p["entry_date"],
            cost=round(cost, 4),
            pnl=round((p["latest_price"] - cost) * p["shares"], 2),
        ))
    if state["cash"] < 0 or len(positions) > 2 or not isfinite(value):
        raise ValueError("前瞻矩阵账本资金或持仓异常")
    state["equity"] = round(value, 2)
    closed = state["closed_trades"]
    wins = sum(1 for c in closed if float(c.get("pnl_yuan") or 0.0) > 0)
    return state, dict(
        cash=round(state["cash"], 2),
        equity=state["equity"],
        positions=positions,
        picks=list(picks.values()),
        trades=trades,
        closed_count=len(closed),
        win_count=wins,
        total_pnl=round(value - INITIAL, 2),
        daily_pnl=round(value - previous["equity"], 2),
        return_pct=round((value / INITIAL - 1.0) * 100.0, 4),
        drawdown_pct=state["intraday_max_drawdown_pct"],
    )


def _load_opening_and_bars(engine, day: str, baskets: dict[str, list[dict[str, Any]]], states: dict[str, dict[str, Any]]):
    names = {p["stock_code"]: p["stock_name"] for st in states.values() for p in st["open_positions"]}
    all_items: list[dict[str, Any]] = []
    seen_c: set[str] = set()
    for lst in baskets.values():
        for it in lst:
            names[it["stock_code"]] = it["stock_name"]
            if it["stock_code"] not in seen_c:
                seen_c.add(it["stock_code"])
                all_items.append(it)
    with engine.connect() as conn:
        # Use the same verified 09:30 opening prints for every arm.
        breadth, prints, proof = pair.opening(conn, day, {}, all_items)
        bars = paper._paper_quotes(conn, day, names)
    if names.keys() != bars.keys():
        raise ValueError("等待核对日线、停牌及分钟行情：" + "、".join(sorted(names.keys() - bars.keys())))
    for it in all_items:
        code = it["stock_code"]
        bars[code]["auction_open"] = prints.get(code)
    return breadth, bars, proof


def next_day(book: dict[str, Any]) -> str | None:
    return next((d for d in book["dates"][1:] if d not in book["days"]), None)


def due(book: dict[str, Any], now: datetime) -> str | None:
    d = next_day(book)
    today = now.date().isoformat()
    return d if d and (d < today or (d == today and now.time() >= START)) else None


def _prepare(engine, book, now):
    """Persist only currently knowable signals, including during a delayed prior settlement."""
    days = book["dates"]
    for i, day in enumerate(days[1:], 1):
        signal = days[i-1]
        start = datetime.combine(datetime.fromisoformat(signal).date(), START, CN)
        stop = datetime.combine(datetime.fromisoformat(day).date(), CUTOFF, CN)
        if not start <= now < stop or day in book.get("prepared", {}):
            continue
        before = clock.monotonic()
        baskets, env = build_signal_candidates(engine, signal, day, days[min(i+1, len(days)-1)])
        captured = now + timedelta(seconds=clock.monotonic() - before)
        if captured >= stop:
            raise ValueError(f"{day} 候选生成超过盘前截止时间，未用于买入")
        book.setdefault("prepared", {})[day] = dict(
            frozen_at=captured.isoformat(timespec="seconds"), baskets=baskets, env=env)
        commit(engine, book)
        return day
    return None


def advance(engine, now: datetime) -> dict[str, Any]:
    book = read(engine)
    _check_book(book, pair.calendar(engine))
    d = due(book, now)
    # Settle an already due session before preparing the next one. If the prior
    # session is waiting on bars, keep subsequent pre-open windows independent.
    if not d:
        frozen = _prepare(engine, book, now)
        return dict(status="COMPLETE" if book["days"] else "NOT_STARTED", written=0,
                    prepared=frozen, next_date=next_day(book))
    prior = book.get("pending") or {}
    attempts = prior.get("attempts", 0) if prior.get("updated_at", "")[:10] == str(now.date()) else 0
    if attempts >= 14:
        _prepare(engine, book, now)
        return dict(status="BLOCKED", date=d, written=0, message="已保留断点，次日继续核对")

    idx = book["dates"].index(d)
    signal = book["dates"][idx - 1]
    meta = dict(trade_date=d, updated_at=now.isoformat(timespec="seconds"), run_id=uuid4().hex)
    try:
        stored = book.get("prepared", {}).get(d)
        if stored:
            baskets, env = stored["baskets"], stored["env"]
            stamp = datetime.fromisoformat(stored["frozen_at"])
            if (env["signal"] != signal or set(baskets) != set(ARM_MAP)
                    or not datetime.combine(datetime.fromisoformat(signal).date(), START, CN) <= stamp
                    < datetime.combine(datetime.fromisoformat(d).date(), CUTOFF, CN)):
                raise ValueError("盘前候选日期、分组或记录时间异常，保留断点")
            meta["frozen_at"] = stored["frozen_at"]
        else:
            # No retroactive buys after the signal deadline. Existing positions must still exit.
            baskets, env = {k: [] for k in ARM_MAP}, {"signal": signal}
            meta["no_signal"] = True
        breadth, bars, proof = _load_opening_and_bars(engine, d, baskets, book["states"])
        new_states: dict[str, Any] = {}
        day_doc: dict[str, Any] = dict(
            meta,
            status="COMPLETE",
            breadth=round(float(breadth), 2),
            env=env,
            source=proof.get("source") or "09:30 竞价成交重建",
            arms={},
            message=f"已按{proof.get('source') or '09:30 竞价成交重建'}同步结算全部 {len(ARMS)} 组纯模拟账本。",
        )
        for arm in ARMS:
            k = arm["key"]
            new_states[k], day_doc["arms"][k] = settle_arm(
                book["states"][k], d, signal, baskets[k], breadth, bars, env, arm["dip"]
            )
        if not stored:
            day_doc["message"] = "盘前未能固定候选，当日不新买，仅按实际行情结算已有持仓。下次盘前自动重新取数。"
        for k, row in day_doc["arms"].items():
            row["paired_delta"] = (round(row["equity"] - day_doc["arms"][PAIRED_BASE]["equity"], 2)
                                   if k in (PAIRED_BASE, PAIRED_CAP) else None)
    except Exception as exc:
        msg = str(exc) if isinstance(exc, ValueError) and any("\u4e00" <= c <= "\u9fff" for c in str(exc)) else (
            "行情或前瞻矩阵核对未完成，下轮自动从本日续接。"
        )
        book["pending"] = dict(meta, status="BLOCKED", message=msg[:180], attempts=attempts + 1)
        commit(engine, book)
        _prepare(engine, book, now)
        raise

    book["days"][d] = day_doc
    book.get("prepared", {}).pop(d, None)
    book.update(states=new_states, pending=None)
    commit(engine, book)
    return dict(meta, status="COMPLETE", written=1, arms=len(ARMS), source=day_doc["source"])


def snapshot(book: dict[str, Any] | None, requested: str | None = None, now: datetime | None = None) -> dict[str, Any]:
    if not book:
        return dict(status="BLOCKED", arm_specs=[], history=[], message="2027 前瞻矩阵尚未登记")
    arm_meta = book.get("arms") or [dict(a) for a in ARMS]
    history = [
        dict(
            date=d,
            breadth=r.get("breadth"),
            amount_yi=(r.get("env") or {}).get("amount_yi"),
            amt_vs_20d_pct=(r.get("env") or {}).get("amt_vs_20d_pct"),
            ew_above_ma20=(r.get("env") or {}).get("ew_above_ma20"),
            source=r.get("source"),
            equities={ak: r["arms"][ak]["equity"] for ak in r.get("arms", {})},
        )
        for d, r in sorted(book["days"].items(), reverse=True)
    ]
    latest = history[0]["date"] if history else None
    waiting = due(book, now or datetime.now(CN))
    target = requested or waiting or latest
    res: dict[str, Any] = dict(
        version=book.get("version") or VERSION,
        trade_date=target,
        initial_cash=INITIAL,
        first_date=FIRST,
        latest_date=latest,
        settled_sessions=len(history),
        arm_specs=arm_meta,
        history=history,
    )
    prepared = (book.get("prepared") or {}).get(next_day(book))
    if prepared:
        res["prepared"] = dict(date=next_day(book), frozen_at=prepared["frozen_at"], env=prepared["env"],
                               counts={k: len(v) for k, v in prepared["baskets"].items()})
    if target in book["days"]:
        day_rec = dict(book["days"][target])
        day_rec["arm_results"] = day_rec.pop("arms", {})
        res.update(day_rec)
    elif waiting and target == waiting:
        res.update(book.get("pending") or dict(status="BLOCKED", message=f"等待收盘行情与 16:15 调度核对，{len(arm_meta)}组同步结算。"))
    else:
        res.update(
            status="NOT_STARTED",
            message=f"2027 前瞻矩阵已登记（首日 {FIRST}，交易日 16:15 后按 09:30/09:31 行情同步结算 {len(arm_meta)} 组模拟账）。",
        )
    return res
