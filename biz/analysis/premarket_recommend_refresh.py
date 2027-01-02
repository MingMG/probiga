# -*- coding: utf-8 -*-
"""08:30 Premarket Refresh for the Verified Dual-Wallet Pool (strictly <= 08:30 cutoff).

Steps executed strictly with data <= cutoff_at (zero look-ahead):
  1. Load previous trading day's ``post_close`` pool; if it was ``WAITING_DATA`` at 18:15
     (e.g. capital flow finished writing later that night) or from an older strategy version,
     rebuild ``post_close`` now from the completed capital-flow table.
  2. Load morning overseas quotes (05:00 .. cutoff_at). On the live execution morning only,
     perform one bounded fallback fetch if 08:15 snapshot is missing; if still missing,
     explicitly flag ``overseas_status = "MISSING"`` (never pretend overseas is flat).
  3. Filter out candidates hit by pre-cutoff critical notices (立案/退市/造假/违约) or
     by overseas bearish sector drops (<= -1.8%).
  4. Run verified ``里应外合`` (strong 3-day A-share industry + overseas proxy >= +1.8%),
     add up to 3 qualified mainboard picks into the main wallet (industry cap <= 2).
     Unverified overnight news-flash and legacy premarket-theme stock injections are removed.
  5. Recompute plain-Chinese 100k operation plans & decision summary and persist ``premarket``.
"""
from __future__ import annotations

from datetime import datetime
import json
import logging
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.common.research_execution_math import can_buy
from server.engine.market_truth import load_market_truth
from server.engine.strategy_four_lanes import (
    LANE_ORDER,
    POOL_SCHEMA,
    build_four_lane_pool,
    has_restricted_picks,
    load_action_pool,
    load_stock_risk_flags,
    save_premarket_action_pool,
    verified_pool_item,
)
from server.engine.verified_strategy import (
    MAX_PER_INDUSTRY,
    SELECTION_RULE_VERSION,
    VERIFIED_STRATEGY_VERSION,
    attach_domestic_news_to_radar,
    build_operation_plan,
    compute_etf_trend_wallet,
    decision_summary,
    load_premarket_overseas,
    next_trade_dates,
    overseas_industry_signals,
    select_resonance,
    verified_action_policy,
)

SHANGHAI = ZoneInfo("Asia/Shanghai")
_LOG = logging.getLogger(__name__)

_CRIT_NOTICE_KEYWORDS = ("立案调查", "退市风险", "强制退市", "涉嫌违法", "财务造假", "债务违约", "暂停上市")


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def _prev_trade_date(engine: Engine, execution_date: str) -> str:
    with engine.connect() as conn:
        val = conn.execute(
            text(
                "SELECT MAX(trade_date) FROM si_trade_calendar "
                "WHERE trade_date < :d AND trade_status = 1"
            ),
            {"d": execution_date},
        ).scalar()
        if not val:
            val = conn.execute(
                text(
                    "SELECT trade_date FROM sm_stock_kline "
                    "WHERE k_type = 1 AND adjust_type = 0 AND trade_date < :d "
                    "ORDER BY trade_date DESC LIMIT 1"
                ),
                {"d": execution_date},
            ).scalar()
    return str(val)[:10] if val else ""


def _pre_cutoff_critical_notices(
    engine: Engine,
    codes: list[str],
    *,
    prev_td: str,
    cutoff_str: str,
) -> dict[str, str]:
    """Return {stock_code: notice_title} for critical notices published strictly <= cutoff_str."""
    if not codes:
        return {}
    from biz.analysis.sync_analysis_fast import classify_notice_title

    out: dict[str, str] = {}
    ph = ",".join(f":c{i}" for i in range(len(codes)))
    params = {"prev_td": prev_td, "cutoff": cutoff_str, **{f"c{i}": c for i, c in enumerate(codes)}}
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"SELECT stock_code, title, COALESCE(source_time, received_at, etl_sync_at) AS known_at "
                    f"FROM si_notice_eastmoney "
                    f"WHERE stock_code IN ({ph}) AND notice_date >= :prev_td "
                    f"AND COALESCE(source_time, received_at, etl_sync_at) <= :cutoff "
                    f"ORDER BY known_at DESC"
                ),
                params,
            ).mappings().all()
        for r in rows:
            sc = str(r["stock_code"]).strip().zfill(6)
            title = str(r.get("title") or "")
            if sc in out:
                continue
            if int((classify_notice_title(title) or {}).get("critical", 0)) > 0 or any(k in title for k in _CRIT_NOTICE_KEYWORDS):
                out[sc] = f"盘前重大利空公告({str(r.get('known_at') or '')[:16]}): {title[:60]}"
    except Exception as exc:
        _LOG.warning("premarket critical notice query failed: %s", exc)
    return out


def refresh_premarket_recommend_pool(
    engine: Engine,
    *,
    execution_date: str | None = None,
    cutoff_time: str = "08:30:00",
    persist: bool = True,
) -> dict[str, Any]:
    """Run verified 08:30 premarket refresh (overseas resonance + bearish block + critical notice veto)."""
    from server.engine.market_events import build_global_macro_panorama
    from server.engine.solo_risk_guard import evaluate_external_market_gate

    now = _now_shanghai()
    exec_d = str(execution_date or now.date().isoformat())[:10]
    cutoff_dt = datetime.fromisoformat(f"{exec_d} {cutoff_time[:8]}")
    is_live_morning = exec_d == now.date().isoformat()
    if is_live_morning and now < cutoff_dt:
        cutoff_dt = now
    cutoff_str = cutoff_dt.strftime("%Y-%m-%d %H:%M:%S")

    prev_td = _prev_trade_date(engine, exec_d)
    if not prev_td:
        return {"status": "UNAVAILABLE", "reason": "previous_trade_date_unavailable", "execution_date": exec_d}

    base_pool = load_action_pool(engine, trade_date=prev_td, edition="post_close")
    stale_selection = (base_pool.get("status") == "READY"
                       and base_pool.get("selection_rule_version") != SELECTION_RULE_VERSION)
    need_rebuild = (
        base_pool.get("status") != "READY"
        or base_pool.get("verified_strategy_version") != VERIFIED_STRATEGY_VERSION
        or not isinstance(base_pool.get("verified_plan_context"), dict)
        or not isinstance(base_pool.get("etf_trend_wallet"), dict)
        or not isinstance((base_pool.get("mainline_radar") or {}).get("hot_clusters"), list)
    )
    # Refill only before today's auction. Keep the prior close's archived edition intact.
    restricted = has_restricted_picks(base_pool)
    if restricted and (base_pool.get("auction_confirmed_at") or exec_d < now.date().isoformat()):
        persist = False
    refresh_scope = ((restricted or stale_selection) and is_live_morning and now.strftime("%H:%M") < "09:26"
                     and not base_pool.get("auction_confirmed_at"))
    if stale_selection and not refresh_scope:
        return {"status": "UNAVAILABLE", "trade_date": prev_td, "execution_date": exec_d,
                "reason": "选股规则版本不匹配，只能在当日竞价确认前重建名单。"}
    if need_rebuild or refresh_scope:
        truth = load_market_truth(engine, trade_date=prev_td, auto_build=not stale_selection)
        if stale_selection and (truth.get("trade_date") != prev_td or truth.get("status") != "READY"
                                or not base_pool.get("truth_hash")
                                or truth.get("truth_hash") != base_pool["truth_hash"]):
            return {"status": "UNAVAILABLE", "trade_date": prev_td, "execution_date": exec_d,
                    "reason": "无法核对前一交易日的行情快照，未重建名单。"}
        if truth.get("status") == "READY":
            base_pool = build_four_lane_pool(engine, truth, trade_date=prev_td,
                                             persist=persist and not refresh_scope, force=True)

    if base_pool.get("status") == "WAITING_DATA":
        waiting_doc = {
            **base_pool,
            "edition": "premarket",
            "execution_date": exec_d,
            "data_cutoff_at": cutoff_str,
            "observed_at": _now_shanghai().strftime("%Y-%m-%d %H:%M:%S"),
        }
        if persist:
            save_premarket_action_pool(engine, trade_date=prev_td, premarket_doc=waiting_doc)
        return {
            "status": "WAITING_DATA",
            "edition": "premarket",
            "trade_date": prev_td,
            "execution_date": exec_d,
            "data_cutoff_at": cutoff_str,
            "reason": str(base_pool.get("reason") or "主力资金流尚未写全"),
            "items": [],
            "removed_items": [],
        }

    if base_pool.get("status") != "READY" or base_pool.get("selection_rule_version") != SELECTION_RULE_VERSION:
        return {
            "status": "UNAVAILABLE",
            "reason": str(base_pool.get("reason") or "post_close_pool_unavailable"),
            "trade_date": prev_td,
            "execution_date": exec_d,
            "data_cutoff_at": cutoff_str,
        }

    # Load morning overseas quotes; on live execution morning attempt one bounded fallback capture before 09:15 auction
    overseas = load_premarket_overseas(engine, exec_d, cutoff_str)
    effective_cutoff = cutoff_str
    if (
        overseas.get("status") != "READY"
        and is_live_morning
        and now <= datetime.fromisoformat(f"{exec_d} 09:15:00")
        and getattr(engine.dialect, "name", "") != "sqlite"
    ):
        try:
            from tools.refresh_external_market_context import capture_current_observation
            capture_current_observation(engine)
            now_cap = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
            overseas = load_premarket_overseas(engine, exec_d, now_cap)
            effective_cutoff = str(overseas.get("captured_at") or now_cap)[:19]
        except Exception as exc:
            _LOG.warning("premarket fallback overseas capture failed: %s", exc)
    elif overseas.get("captured_at"):
        cap_s = str(overseas.get("captured_at") or "")[:19]
        if cap_s > effective_cutoff:
            effective_cutoff = cap_s

    bull_inds, bear_inds = overseas_industry_signals(overseas)
    plan = dict(base_pool.get("verified_plan_context") or {})
    ext_gate: dict[str, Any] = {}
    if overseas.get("status") == "READY":
        try:
            with engine.connect() as conn:
                ext_gate = evaluate_external_market_gate(conn, as_of_cutoff=effective_cutoff) or {}
        except Exception as exc:
            _LOG.warning("premarket external_gate read failed: %s", exc)
    global_panorama = build_global_macro_panorama(engine, cutoff_at=effective_cutoff)

    # 1. Re-evaluate post-close verified picks against pre-08:30 critical notices & overseas bearish block
    base_items = [json.loads(json.dumps(x, ensure_ascii=False, default=str))
                  for x in (base_pool.get("flat_items") or []) if can_buy(x.get("stock_code"))]
    res_cands = select_resonance(plan, overseas) if overseas.get("status") == "READY" else []
    check_codes = sorted({
        str(x.get("stock_code") or "").zfill(6) for x in base_items if x.get("stock_code")
    } | {str(c["stock_code"]).zfill(6) for c in res_cands})
    crit_notices = _pre_cutoff_critical_notices(engine, check_codes, prev_td=prev_td, cutoff_str=cutoff_str)
    critical_hist, flaw_map = load_stock_risk_flags(engine, prev_td, stock_codes=check_codes)

    kept_raw: list[dict[str, Any]] = []
    removed: list[dict[str, Any]] = []
    main_ind_used: dict[str, int] = {}
    existing_codes: set[str] = set()

    for item in base_items:
        sc = str(item.get("stock_code") or "").zfill(6)
        ind = str(item.get("industry") or "")
        reasons: list[str] = []
        exclude = False
        if sc in crit_notices:
            exclude = True
            reasons.append(crit_notices[sc])
        if ind in bear_inds:
            binfo = bear_inds[ind]
            exclude = True
            reasons.append(f"外盘大跌避雷：{binfo['name']} {binfo['change_pct']:+.2f}% 映射{ind}承压")
        if exclude:
            item["premarket_adjustment"] = "REMOVED"
            item["premarket_reasons"] = reasons
            item["stage"] = "PREMARKET_EXCLUDED"
            item["watch_only"] = True
            item["auction_status"] = "PREMARKET_EXCLUDED"
            item["auction_note"] = "；".join(reasons[:2])
            removed.append(item)
            existing_codes.add(sc)
            continue
        item["premarket_adjustment"] = "UNCHANGED"
        item["premarket_reasons"] = []
        item["stage"] = "PRE_AUCTION_WATCH"
        kept_raw.append(item)
        existing_codes.add(sc)
        if str(item.get("wallet") or "") == "main":
            main_ind_used[ind] = main_ind_used.get(ind, 0) + 1

    # 2. Add verified 08:30 里应外合 picks into the main wallet (industry cap <= 2, zero unverified news picks)
    buy_d, sell_d = next_trade_dates(engine, prev_td, 2)
    if exec_d and exec_d != buy_d:
        buy_d = exec_d
        sell_d = next_trade_dates(engine, buy_d, 1)[0]
    from server.engine.verified_strategy import STRATEGIES as _VER_STRATS
    res_max = int((_VER_STRATS.get("resonance") or {}).get("max_picks") or 3)
    added_cands: list[dict[str, Any]] = []
    for c in res_cands:
        if len(added_cands) >= res_max:
            break
        sc = str(c["stock_code"]).zfill(6)
        ind = str(c.get("industry") or "")
        if sc in existing_codes or sc in crit_notices or sc in critical_hist or ind in bear_inds:
            continue
        if main_ind_used.get(ind, 0) >= MAX_PER_INDUSTRY:
            continue
        vp_chk = build_operation_plan(c, signal_date=prev_td, buy_date=buy_d, sell_date=sell_d, rank=1)
        if int(vp_chk.get("shares") or 0) <= 0:
            continue
        main_ind_used[ind] = main_ind_used.get(ind, 0) + 1
        existing_codes.add(sc)
        added_cands.append(c)

    # 3. Recompute final per-strategy counts, decision summary, and 50k Plan B operation plans
    counts = {
        "icepoint": sum(1 for x in kept_raw if x.get("strategy_key") == "icepoint"),
        "domestic_mainline": sum(1 for x in kept_raw if x.get("strategy_key") == "domestic_mainline"),
        "resonance": len(added_cands),
        "first_dip": sum(1 for x in kept_raw if x.get("strategy_key") == "first_dip"),
    }
    decision = decision_summary(
        status="READY",
        counts=counts,
        plan_reasons=plan.get("reasons") or [],
        overseas_note=str(overseas.get("note") or ""),
        crash_lock=bool((plan.get("market") or {}).get("crash_lock")),
        ew_above_ma20=bool((plan.get("market") or {}).get("ew_above_ma20", True)),
    )
    policy = verified_action_policy(counts, decision)

    # Re-rank kept S-tier items -> added resonance -> kept A-tier first_dip so S-tier always gets slot priority
    kept_s = [x for x in kept_raw if x.get("strategy_key") != "first_dip"]
    kept_a = [x for x in kept_raw if x.get("strategy_key") == "first_dip"]
    final_items: list[dict[str, Any]] = []
    wallet_rank = {"main": 0}

    def _rerank_kept(item_list: list[dict[str, Any]]) -> None:
        for item in item_list:
            vp0 = dict(item.get("verified_plan") or {})
            w_key = str(vp0.get("wallet") or item.get("wallet") or "main")
            wallet_rank[w_key] = wallet_rank.get(w_key, 0) + 1
            if vp0.get("strategy_key"):
                new_vp = build_operation_plan(
                    {
                        "stock_code": item.get("stock_code"),
                        "strategy_key": vp0["strategy_key"],
                        "close": vp0.get("signal_close") or item.get("close"),
                        "requires_market_open_up_pct": vp0.get("requires_market_open_up_pct"),
                        "max_market_open_up_pct": vp0.get("max_market_open_up_pct"),
                        "slot_weight_pct": vp0.get("slot_weight_pct") or vp0.get("weight_pct"),
                        "is_20cm": vp0.get("is_20cm"),
                    },
                    signal_date=prev_td,
                    buy_date=buy_d,
                    sell_date=sell_d,
                    rank=wallet_rank[w_key],
                )
                item["verified_plan"] = new_vp
                item["action_tier"] = new_vp.get("action_tier")
                item["tier_badge"] = new_vp.get("tier_badge")
                item["stop_price"] = new_vp["stop_price"]
                item["stop_loss_price"] = new_vp["stop_price"]
                item["hard_stop_price"] = new_vp["stop_price"]
                item["entry_rule"] = new_vp["buy_instruction"]
            item["action_level"] = policy["action_level"]
            item["action_label"] = policy["action_label"]
            item["position_cap_pct"] = policy["position_cap_pct"]
            item["single_stock_cap_pct"] = policy["single_stock_cap_pct"]
            final_items.append(item)

    _rerank_kept(kept_s)

    added_items: list[dict[str, Any]] = []
    for c in added_cands:
        wallet_rank["main"] += 1
        vp = build_operation_plan(c, signal_date=prev_td, buy_date=buy_d, sell_date=sell_d, rank=wallet_rank["main"])
        it = verified_pool_item(c, vp, policy, flaw=flaw_map.get(c["stock_code"]))
        it["premarket_adjustment"] = "ADDED_RESONANCE"
        it["premarket_reasons"] = [str(c.get("resonance_evidence") or "08:30 里应外合共振")]
        final_items.append(it)
        added_items.append(it)

    _rerank_kept(kept_a)

    lanes_out: dict[str, list[dict[str, Any]]] = {k: [] for k in LANE_ORDER}
    for it in final_items:
        lanes_out.setdefault(str(it.get("lane") or "short_term"), []).append(it)
    active_styles_out = [k for k in ("short_term", "swing", "mainline") if lanes_out[k]]
    dormant_styles_out = [k for k in LANE_ORDER if k not in active_styles_out]

    ctx = {
        "execution_date": exec_d,
        "source_trade_date": prev_td,
        "data_cutoff_at": cutoff_str,
        "stage": "PRE_AUCTION_WATCH",
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "overseas_status": overseas.get("status"),
        "overseas_captured_at": overseas.get("captured_at") or "",
        "overseas_note": overseas.get("note") or "",
        "overseas_bullish_industries": {k: v for k, v in bull_inds.items()},
        "overseas_bearish_industries": {k: v for k, v in bear_inds.items()},
        "global_macro_signals": [s.get("summary") for s in (global_panorama.get("signals") or [])[:5]],
        "global_bullish_sectors": sorted(bull_inds),
        "global_bearish_sectors": sorted(bear_inds),
        "external_label": (
            "⚠️ 今日外盘缺失（里应外合与外盘避雷不可用）"
            if overseas.get("status") != "READY"
            else str(ext_gate.get("label") or "🟢 外盘数据已到位")
        ),
        "external_anti_nuclear": bool(ext_gate.get("anti_nuclear")),
        "kept_count": len(final_items),
        "removed_count": len(removed),
        "added_count": len(added_items),
        "added_codes": [x["stock_code"] for x in added_items],
    }
    radar_pm = attach_domestic_news_to_radar(
        engine,
        base_pool.get("mainline_radar") or plan.get("mainline_radar") or {},
        prev_td,
        cutoff_at=cutoff_str,
    )
    etf_wallet_pm = (
        base_pool.get("etf_trend_wallet")
        or plan.get("etf_trend_wallet")
        or compute_etf_trend_wallet(engine, prev_td)
    )
    observed_at = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    if stale_selection and observed_at >= f"{exec_d} 09:26:00":
        return {"status": "UNAVAILABLE", "trade_date": prev_td, "execution_date": exec_d,
                "reason": "重算结束时已到竞价确认时间，未替换原名单。"}
    premarket_doc: dict[str, Any] = {
        "schema": POOL_SCHEMA,
        "status": "READY",
        "edition": "premarket",
        "stage": "PRE_AUCTION_WATCH",
        "trade_date": prev_td,
        "close_trade_date": prev_td,
        "execution_date": exec_d,
        "applicable_trade_date": exec_d,
        "data_cutoff_at": cutoff_str,
        "observed_at": observed_at,
        "truth_hash": base_pool.get("truth_hash"),
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "selection_rule_version": base_pool["selection_rule_version"],
        "rebuilt_before_auction": stale_selection,
        "overseas_status": overseas.get("status"),
        "overseas_note": overseas.get("note") or "",
        "flow_coverage": base_pool.get("flow_coverage"),
        "flow_audit": base_pool.get("flow_audit") or {},
        "decision": decision,
        "mainline_radar": radar_pm,
        "etf_trend_wallet": etf_wallet_pm,
        "verified_plan_context": base_pool.get("verified_plan_context") or plan,
        "top_n": len(final_items),
        "sentiment_cycle": base_pool.get("sentiment_cycle"),
        "sentiment_label": base_pool.get("sentiment_label"),
        "action_policy": policy,
        "active_styles": active_styles_out,
        "dormant_styles": dormant_styles_out,
        "style_reasons": {},
        "style_switch_facts": base_pool.get("style_switch_facts") or {},
        "no_trade": decision["status"] != "TRADE",
        "light": decision["light"],
        "position_cap_pct": int(policy["position_cap_pct"]),
        "single_stock_cap_pct": int(policy["single_stock_cap_pct"]),
        "lane_notes": {
            k: (f"08:30 盘前已验证名单 ({VERIFIED_STRATEGY_VERSION}) · {len(final_items)} 只" if k == "short_term" else "不在已验证规则内")
            for k in LANE_ORDER
        },
        "lanes": lanes_out,
        "flat_items": final_items,
        "removed_items": removed,
        "added_items": added_items,
        "premarket_context": ctx,
        "total_candidates": len(final_items),
        "auction_confirmed_at": None,
    }
    if persist:
        save_premarket_action_pool(engine, trade_date=prev_td, premarket_doc=premarket_doc)

    return {
        "status": "OK",
        "edition": "premarket",
        "trade_date": prev_td,
        "execution_date": exec_d,
        "data_cutoff_at": cutoff_str,
        "overseas_status": overseas.get("status"),
        "overseas_note": overseas.get("note") or "",
        "decision": decision,
        "action_policy": policy,
        "lanes": lanes_out,
        "items": final_items,
        "removed_items": removed,
        "added_items": added_items,
        "premarket_context": ctx,
    }


def find_missed_recent_recommend_dates(
    engine: Engine,
    *,
    as_of_date: str | None = None,
    lookback_sessions: int = 5,
    min_kline_rows: int = 4500,
) -> list[str]:
    """Return recent closed trading days with complete K-line but no done analysis_fast run."""
    anchor = str(as_of_date or _now_shanghai().date().isoformat())[:10]
    with engine.connect() as conn:
        cal_rows = conn.execute(
            text(
                "SELECT trade_date FROM si_trade_calendar "
                "WHERE trade_date <= :anchor AND trade_status = 1 "
                "ORDER BY trade_date DESC LIMIT :lim"
            ),
            {"anchor": anchor, "lim": int(lookback_sessions) + 1},
        ).fetchall()
        candidates = [str(r[0])[:10] for r in cal_rows]
        if not candidates:
            return []
        ph = ",".join(f":d{i}" for i in range(len(candidates)))
        params = {f"d{i}": d for i, d in enumerate(candidates)}
        k_counts = {
            str(r[0])[:10]: int(r[1] or 0)
            for r in conn.execute(
                text(
                    f"SELECT trade_date, COUNT(*) FROM sm_stock_kline "
                    f"WHERE k_type = 1 AND adjust_type = 0 AND trade_date IN ({ph}) GROUP BY trade_date"
                ),
                params,
            ).fetchall()
        }
        done_dates = {
            str(r[0])[:10]
            for r in conn.execute(
                text(
                    f"SELECT DISTINCT trade_date FROM st_recommended_run_history "
                    f"WHERE status = 'done' AND trade_date IN ({ph})"
                ),
                params,
            ).fetchall()
        }
    return sorted(d for d in candidates if k_counts.get(d, 0) >= min_kline_rows and d not in done_dates)
