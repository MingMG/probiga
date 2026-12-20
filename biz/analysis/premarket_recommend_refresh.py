# -*- coding: utf-8 -*-
"""08:30 Premarket Refresh for the SINGLE Unified Four-Lane Action Pool.

Reads the previous trading day's ``post_close`` edition from ``_daily_action_pool``,
applies strictly pre-cutoff (``<= 08:30:00`` Shanghai time) announcements, overnight/weekend
news flashes, premarket theme hits, and overnight external-market risk gates, and writes
``editions["premarket"]`` back into ``_daily_action_pool`` WITHOUT overwriting ``post_close``.

Zero look-ahead. Zero duplicate stores. Directly consumed by 08:45 early briefing,
09:26 auction confirmation, Web /api/hot-data/recommended-stocks, and solo_cockpit.
"""
from __future__ import annotations

from datetime import datetime
import json
import logging
import re
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.engine.market_truth import (
    evaluate_recommend_action_policy,
    load_market_truth,
    price_limit_threshold_pct,
)
from server.engine.strategy_four_lanes import (
    LANE_ORDER,
    POOL_SCHEMA,
    _make_candidate,
    build_four_lane_pool,
    compute_structural_trade_levels,
    load_action_pool,
    save_premarket_action_pool,
)

SHANGHAI = ZoneInfo("Asia/Shanghai")
_LOG = logging.getLogger(__name__)

_NEG_NEWS_KEYWORDS = (
    "立案", "调查", "处罚", "退市", "违约", "暴雷", "造假", "停产", "起诉",
    "减持", "预亏", "业绩下滑", "问询函", "警示函", "失联", "质押爆仓", "重大诉讼",
)
_CRIT_NEWS_KEYWORDS = ("立案调查", "退市风险", "强制退市", "涉嫌违法", "财务造假", "债务违约")
_POS_NEWS_KEYWORDS = (
    "中标", "重大合同", "业绩预增", "业绩大增", "回购", "增持", "获批",
    "突破", "量产", "战略合作", "利好", "涨价", "政策支持",
)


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
                text("SELECT MAX(trade_date) FROM sm_stock_kline WHERE trade_date < :d"),
                {"d": execution_date},
            ).scalar()
    return str(val)[:10] if val else ""


def refresh_premarket_recommend_pool(
    engine: Engine,
    *,
    execution_date: str | None = None,
    cutoff_time: str = "08:30:00",
    persist: bool = True,
) -> dict[str, Any]:
    """Re-gate previous trade day's unified 4-lane post_close pool using strictly <= cutoff_at data.

    Zero look-ahead:
      - st_news_flash: publish_time > prev_td 15:00:00 AND publish_time <= cutoff_at
      - si_notice_eastmoney: notice_date >= prev_td AND COALESCE(source_time, received_at, etl_sync_at) <= cutoff_at
      - st_premarket_theme_stock_candidate: session_date = execution_date AND created_at <= cutoff_at
      - external market gate: latest snapshot available before cutoff_at
    """
    from biz.analysis.sync_analysis_fast import classify_notice_title
    from server.engine.market_events import build_global_macro_panorama, map_global_text_to_a_share
    from server.engine.solo_risk_guard import evaluate_external_market_gate

    now = _now_shanghai()
    exec_d = str(execution_date or now.date().isoformat())[:10]
    cutoff_dt = datetime.fromisoformat(f"{exec_d} {cutoff_time[:8]}")
    if exec_d == now.date().isoformat() and now < cutoff_dt:
        cutoff_dt = now
    cutoff_str = cutoff_dt.strftime("%Y-%m-%d %H:%M:%S")

    prev_td = _prev_trade_date(engine, exec_d)
    if not prev_td:
        return {"status": "UNAVAILABLE", "reason": "previous_trade_date_unavailable", "execution_date": exec_d}

    base_pool = load_action_pool(engine, trade_date=prev_td, edition="post_close")
    if base_pool.get("status") != "READY":
        truth = load_market_truth(engine, trade_date=prev_td, auto_build=True)
        if truth.get("status") == "READY":
            base_pool = build_four_lane_pool(engine, truth, trade_date=prev_td, persist=persist)
    if base_pool.get("status") != "READY":
        return {
            "status": "UNAVAILABLE",
            "reason": "post_close_pool_unavailable",
            "trade_date": prev_td,
            "execution_date": exec_d,
            "data_cutoff_at": cutoff_str,
        }

    base_items = [dict(x) for x in (base_pool.get("flat_items") or [])]
    codes = [str(it.get("stock_code") or "").strip().zfill(6) for it in base_items]
    prev_close_str = f"{prev_td} 15:00:00"

    notices_by_code: dict[str, list[dict[str, Any]]] = {c: [] for c in codes}
    news_by_code: dict[str, list[dict[str, Any]]] = {c: [] for c in codes}
    theme_by_code: dict[str, list[dict[str, Any]]] = {c: [] for c in codes}
    catalyst_pool: dict[str, dict[str, Any]] = {}
    domestic_flashes: list[str] = []
    global_flashes: list[dict[str, Any]] = []
    ext_gate: dict[str, Any] = {}
    global_panorama = build_global_macro_panorama(engine, cutoff_at=cutoff_str)
    news_total_scanned = 0

    with engine.connect() as conn:
        try:
            ext_gate = evaluate_external_market_gate(conn) or {}
        except Exception as exc:
            _LOG.warning("premarket external_gate read failed: %s", exc)

        if codes:
            ph = ",".join(f":c{i}" for i in range(len(codes)))
            params = {"prev_td": prev_td, "cutoff": cutoff_str, **{f"c{i}": c for i, c in enumerate(codes)}}
            try:
                nrows = conn.execute(
                    text(
                        f"""
                        SELECT stock_code, notice_date, title,
                               COALESCE(source_time, received_at, etl_sync_at) AS known_at
                          FROM si_notice_eastmoney
                         WHERE stock_code IN ({ph})
                           AND notice_date >= :prev_td
                           AND COALESCE(source_time, received_at, etl_sync_at) <= :cutoff
                         ORDER BY known_at DESC
                        """
                    ),
                    params,
                ).mappings().all()
                for nr in nrows:
                    sc = str(nr["stock_code"]).strip().zfill(6)
                    if sc in notices_by_code:
                        notices_by_code[sc].append({
                            "title": str(nr["title"] or ""),
                            "known_at": str(nr["known_at"] or "")[:19],
                            "sentiment": classify_notice_title(str(nr["title"] or "")),
                        })
            except Exception as exc:
                _LOG.warning("premarket notice query failed: %s", exc)

        try:
            frows = conn.execute(
                text(
                    """
                    SELECT title, content, publish_time, level, stocks
                      FROM st_news_flash
                     WHERE publish_time > :since AND publish_time <= :cutoff
                     ORDER BY publish_time DESC
                     LIMIT 800
                    """
                ),
                {"since": prev_close_str, "cutoff": cutoff_str},
            ).mappings().all()
            news_total_scanned = len(frows)
            name_map = {
                str(it["stock_code"]).zfill(6): str(it.get("stock_name") or it.get("short_name") or "")
                for it in base_items
            }
            for fr in frows:
                title_s = str(fr.get("title") or "")
                content_s = str(fr.get("content") or "")[:240]
                stocks_s = str(fr.get("stocks") or "")
                lvl_s = str(fr.get("level") or "C").upper()
                pub_s = str(fr.get("publish_time") or "")[:19]
                hay = f"{stocks_s} {title_s} {content_s}"
                for sc in codes:
                    nm = name_map.get(sc, "")
                    if sc in hay or (len(nm) >= 2 and nm in hay):
                        news_by_code[sc].append({
                            "title": title_s[:160],
                            "publish_time": pub_s,
                            "level": lvl_s,
                        })
                # Item 8: Split domestic vs global macro/overseas news flashes strictly <= cutoff_str
                is_glob, glob_secs = map_global_text_to_a_share(f"{title_s} {content_s}")
                if is_glob and (lvl_s in {"A", "S", "P0", "P1", "1"} or glob_secs):
                    if len(global_flashes) < 8:
                        global_flashes.append({"title": title_s[:100], "publish_time": pub_s, "a_share_sectors": glob_secs})
                elif lvl_s in {"A", "S", "P0", "P1", "1"} and len(domestic_flashes) < 8:
                    domestic_flashes.append(f"{title_s[:80]}({pub_s[11:16]})")

                # Item 3: Discover overnight/weekend P0/P1 positive catalyst stocks (strictly <= cutoff_str)
                is_pos_flash = any(k in title_s for k in _POS_NEWS_KEYWORDS)
                is_neg_flash = any(k in title_s for k in _CRIT_NEWS_KEYWORDS) or any(k in title_s for k in _NEG_NEWS_KEYWORDS)
                if not is_neg_flash and (lvl_s in {"A", "S", "P0", "P1", "1"} or is_pos_flash):
                    for raw_sc in re.findall(r"\b(?:00|30|60|68)\d{4}\b", stocks_s):
                        if raw_sc in codes:
                            continue
                        bonus_sc = 78.0 if lvl_s in {"A", "S", "P0", "1"} else 72.0
                        if is_pos_flash:
                            bonus_sc += 6.0
                        prev_c = catalyst_pool.get(raw_sc)
                        if not prev_c or bonus_sc > prev_c["catalyst_score"]:
                            catalyst_pool[raw_sc] = {
                                "stock_code": raw_sc,
                                "theme_name": "隔夜快讯催化",
                                "catalyst_score": bonus_sc,
                                "evidence": f"隔夜/周末快讯({pub_s}): {title_s[:64]}",
                                "source": "news_flash",
                            }
        except Exception as exc:
            _LOG.warning("premarket news_flash query failed: %s", exc)

        # Premarket theme forecast hits (strictly cutoff_at <= cutoff AND created_at <= cutoff)
        try:
            trows = conn.execute(
                text(
                    """
                    SELECT c.stock_code, c.stock_name, c.theme_name, c.candidate_score, c.signal_status, c.reason
                      FROM st_premarket_theme_stock_candidate c
                      JOIN st_premarket_theme_forecast_run r ON r.run_uid = c.run_uid
                     WHERE r.session_date = :ex_d
                       AND r.cutoff_at <= :cutoff
                       AND c.created_at <= :cutoff
                     ORDER BY c.candidate_score DESC
                     LIMIT 40
                    """
                ),
                {"ex_d": exec_d, "cutoff": cutoff_str},
            ).mappings().all()
            for tr in trows:
                sc = str(tr["stock_code"]).strip().zfill(6)
                cand_sc = float(tr["candidate_score"] or 0.0)
                t_name = str(tr["theme_name"] or "")
                sig_st = str(tr.get("signal_status") or "")
                if sc in theme_by_code:
                    theme_by_code[sc].append({"theme_name": t_name, "candidate_score": cand_sc})
                elif cand_sc >= 65.0 and not any(bad in sig_st for bad in ("排除", "禁买", "BLOCK")):
                    prev_c = catalyst_pool.get(sc)
                    if not prev_c or cand_sc > prev_c["catalyst_score"]:
                        catalyst_pool[sc] = {
                            "stock_code": sc,
                            "stock_name": str(tr.get("stock_name") or ""),
                            "theme_name": t_name,
                            "catalyst_score": cand_sc,
                            "evidence": f"08:30盘前题材({t_name} 分{cand_sc:.1f}): {str(tr.get('reason') or '')[:50]}",
                            "source": "premarket_theme",
                        }
        except Exception as exc:
            _LOG.warning("premarket theme forecast query failed: %s", exc)

    policy = dict(base_pool.get("action_policy") or {})
    if not policy:
        mt = load_market_truth(engine, trade_date=prev_td, auto_build=False)
        policy = dict((mt or {}).get("action_policy") or evaluate_recommend_action_policy((mt or {}).get("metrics") or {}))

    ext_anti_nuclear = bool(ext_gate.get("anti_nuclear"))
    ext_items = list(ext_gate.get("items") or [])
    ext_worst = min(
        (float(x["change_pct"]) for x in ext_items if x.get("change_pct") is not None and "VIX" not in str(x.get("name") or "").upper()),
        default=0.0,
    )
    if ext_anti_nuclear or ext_worst <= -2.5:
        policy["position_cap_pct"] = min(int(policy.get("position_cap_pct") or 15), 15)
        policy["single_stock_cap_pct"] = min(int(policy.get("single_stock_cap_pct") or 5), 5)
        if policy.get("action_level") == "EXECUTABLE":
            policy["action_level"] = "TRIAL"
            policy["action_label"] = "谨慎试错（盘前外盘降级）"
        policy["reasons"] = list(policy.get("reasons") or []) + [
            f"盘前外盘冲击({ext_gate.get('label') or f'{ext_worst:+.2f}%'})，下调总仓位上限至≤{policy['position_cap_pct']}%"
        ]

    single_cap = int(policy.get("single_stock_cap_pct") or 0)
    pos_cap = int(policy.get("position_cap_pct") or 0)
    lanes_out: dict[str, list[dict[str, Any]]] = {k: [] for k in LANE_ORDER}
    kept: list[dict[str, Any]] = []
    removed: list[dict[str, Any]] = []

    for raw in base_items:
        item = json.loads(json.dumps(raw, ensure_ascii=False, default=str))
        sc = str(item.get("stock_code") or "").strip().zfill(6)
        lane_key = str(item.get("lane") or "short_term")
        if lane_key not in lanes_out:
            lane_key = "short_term"
        reasons: list[str] = []
        adj = "UNCHANGED"
        exclude = False

        for n in notices_by_code.get(sc, ()):
            sent = n["sentiment"]
            title = n["title"]
            if sent == "CRITICAL" or any(k in title for k in _CRIT_NEWS_KEYWORDS):
                exclude = True
                reasons.append(f"盘前重大利空公告({n['known_at']}): {title[:60]}")
            elif sent == "NEGATIVE":
                adj = "DOWNGRADED"
                reasons.append(f"盘前利空公告({n['known_at']}): {title[:60]}")
            elif sent == "POSITIVE" and adj != "DOWNGRADED":
                adj = "BOOSTED"
                reasons.append(f"盘前利好公告({n['known_at']}): {title[:60]}")

        for nf in news_by_code.get(sc, ()):
            t = nf["title"]
            if any(k in t for k in _CRIT_NEWS_KEYWORDS):
                exclude = True
                reasons.append(f"盘前重大利空快讯({nf['publish_time']}): {t[:60]}")
            elif any(k in t for k in _NEG_NEWS_KEYWORDS):
                adj = "DOWNGRADED"
                reasons.append(f"盘前偏空快讯({nf['publish_time']}): {t[:60]}")
            elif any(k in t for k in _POS_NEWS_KEYWORDS) and adj != "DOWNGRADED":
                adj = "BOOSTED"
                reasons.append(f"盘前催化快讯({nf['publish_time']}): {t[:60]}")

        themes = theme_by_code.get(sc, ())
        if themes and adj != "DOWNGRADED" and not exclude:
            adj = "BOOSTED"
            t_names = "、".join(t["theme_name"] for t in themes[:2])
            reasons.append(f"命中盘前题材催化({t_names})")

        if ext_anti_nuclear or ext_worst <= -2.5:
            if adj == "UNCHANGED":
                adj = "DOWNGRADED"
            reasons.append("外盘防核门禁触发，仓位下调并收紧试错")

        # Item 8: Overseas-to-A-share sector mapping adjustment (strictly <= cutoff_str)
        ind_ml = f"{item.get('industry') or ''} {item.get('mainline_name') or ''}"
        bull_g = [s for s in (global_panorama.get("bullish_a_share_sectors") or []) if s and any(tok in ind_ml for tok in (s, s[:2]))]
        bear_g = [s for s in (global_panorama.get("bearish_a_share_sectors") or []) if s and any(tok in ind_ml for tok in (s, s[:2]))]
        if bear_g and not exclude:
            adj = "DOWNGRADED"
            reasons.append(f"海外映射承压({'/'.join(bear_g[:2])})")
        elif bull_g and adj != "DOWNGRADED" and not exclude:
            adj = "BOOSTED"
            reasons.append(f"海外映射催化({'/'.join(bull_g[:2])})")

        item["premarket_adjustment"] = "REMOVED" if exclude else adj
        item["premarket_reasons"] = reasons
        item["stage"] = "PREMARKET_EXCLUDED" if exclude else "PRE_AUCTION_WATCH"
        item["action_level"] = str(policy.get("action_level") or item.get("action_level") or "LIGHT_TRIAL")
        item["action_label"] = str(policy.get("action_label") or item.get("action_label") or "轻仓试错")
        item["position_cap_pct"] = pos_cap
        item["single_stock_cap_pct"] = single_cap

        if exclude:
            item["watch_only"] = True
            item["auction_status"] = "PREMARKET_EXCLUDED"
            item["auction_note"] = "；".join(reasons[:2])
            removed.append(item)
            continue

        cur_score = float(item.get("score") or 0.0)
        if adj == "DOWNGRADED":
            item["score"] = round(max(0.0, cur_score - 4.0), 1)
            item["single_stock_cap_pct"] = max(0, int(round(single_cap * 0.5)))
        elif adj == "BOOSTED":
            item["score"] = round(min(100.0, cur_score + 4.0), 1)
        if reasons:
            item["reason"] = (f"[盘前{adj}] " + "；".join(reasons[:2]) + " | " + str(item.get("reason") or ""))[:500]
        lanes_out[lane_key].append(item)
        kept.append(item)

    # Item 3: Dynamic Catalyst Addition (1-2 leaders passing liquidity, non-ST, zero negative notice <= 08:30)
    added_items: list[dict[str, Any]] = []
    act_lvl_now = str(policy.get("action_level") or "LIGHT_TRIAL")
    max_add = 0 if (act_lvl_now == "WATCH_ONLY" or ext_anti_nuclear) else (1 if act_lvl_now == "LIGHT_TRIAL" else 2)
    existing_codes = {str(x.get("stock_code") or "").zfill(6) for x in kept} | {str(x.get("stock_code") or "").zfill(6) for x in removed}
    cand_add_list = [
        v for sc, v in sorted(catalyst_pool.items(), key=lambda kv: (-float(kv[1]["catalyst_score"]), kv[0]))
        if sc not in existing_codes and re.match(r"^(0|3|6)\d{5}$", sc)
    ][:8]

    if max_add > 0 and cand_add_list:
        add_codes = [c["stock_code"] for c in cand_add_list]
        ph_a = ",".join(f":a{i}" for i in range(len(add_codes)))
        params_a = {"prev_td": prev_td, "cutoff": cutoff_str, **{f"a{i}": c for i, c in enumerate(add_codes)}}
        bad_add_codes: set[str] = set()
        kline_add: dict[str, dict[str, Any]] = {}
        with engine.connect() as conn:
            try:
                nr_a = conn.execute(
                    text(
                        f"SELECT stock_code, title FROM si_notice_eastmoney "
                        f"WHERE stock_code IN ({ph_a}) AND notice_date >= :prev_td "
                        f"AND COALESCE(source_time, received_at, etl_sync_at) <= :cutoff"
                    ),
                    params_a,
                ).fetchall()
                for sc_n, title_n in nr_a:
                    sent_n = classify_notice_title(str(title_n or ""))
                    if sent_n in {"CRITICAL", "NEGATIVE"} or any(k in str(title_n or "") for k in _NEG_NEWS_KEYWORDS):
                        bad_add_codes.add(str(sc_n).strip().zfill(6))
            except Exception:
                pass
            try:
                kr_a = conn.execute(
                    text(
                        f"SELECT k.stock_code, COALESCE(s.short_name, k.stock_code) AS short_name, "
                        f"COALESCE(s.industry, '') AS industry, k.open, k.high, k.low, k.close, k.change_pct, k.amount "
                        f"FROM sm_stock_kline k "
                        f"LEFT JOIN sm_stock_snapshot s ON s.stock_code = k.stock_code "
                        f"WHERE k.k_type = 1 AND k.adjust_type = 0 AND k.trade_date = :prev_td "
                        f"AND k.stock_code IN ({ph_a}) AND k.close > 0"
                    ),
                    params_a,
                ).mappings().all()
                for r in kr_a:
                    kline_add[str(r["stock_code"]).strip().zfill(6)] = dict(r)
            except Exception:
                pass

        pool_cap = max(8, int(base_pool.get("top_n") or 8))
        for c_meta in cand_add_list:
            if len(added_items) >= max_add:
                break
            sc = c_meta["stock_code"]
            if sc in bad_add_codes:
                continue
            kr = kline_add.get(sc)
            if not kr:
                continue
            nm = str(kr.get("short_name") or c_meta.get("stock_name") or sc)
            if "ST" in nm.upper() or "退" in nm:
                continue
            cl = float(kr.get("close") or 0.0)
            op = float(kr.get("open") or 0.0)
            hi = float(kr.get("high") or 0.0)
            lo = float(kr.get("low") or 0.0)
            chg = float(kr.get("change_pct") or 0.0)
            amt = float(kr.get("amount") or 0.0)
            lim_t = price_limit_threshold_pct(sc, nm, trade_date=prev_td)
            is_one_word = op > 0 and op == hi == lo and chg >= lim_t
            if amt < 80_000_000 or chg <= -7.0 or is_one_word:
                continue

            lane_k = "mainline" if c_meta.get("source") == "premarket_theme" else "short_term"
            levels = compute_structural_trade_levels(close=cl, lane=lane_k, code=sc)
            ev_txt = str(c_meta.get("evidence") or "")
            new_cand = _make_candidate(
                lane=lane_k,
                stock_code=sc,
                stock_name=nm,
                industry=str(kr.get("industry") or c_meta.get("theme_name") or ""),
                close=cl,
                change_pct=chg,
                amount_yi=amt / 1e8,
                net_inflow_yi=0.0,
                role=f"盘前催化增补·{c_meta.get('theme_name') or '热点'}",
                entry_rule="09:26 竞价确认催化承接（高开 1%~5% 放量优先，禁追一字板）",
                mainline_name=str(c_meta.get("theme_name") or ""),
                score=min(95.0, max(78.0, float(c_meta.get("catalyst_score") or 80.0))),
                action_policy=policy,
                watch_only=False,
                sub_strategy="st_vol_launch_relay" if lane_k == "short_term" else "ml_core_leader_midcap",
                levels=levels,
                reason=f"[盘前ADDED_CATALYST] {ev_txt}",
            )
            new_cand["premarket_adjustment"] = "ADDED_CATALYST"
            new_cand["premarket_reasons"] = [ev_txt]
            new_cand["catalyst_evidence"] = [ev_txt]
            new_cand["stage"] = "PRE_AUCTION_WATCH"

            # Respect max pool size (replace weakest unboosted tail item if already at pool_cap)
            if len(kept) >= pool_cap:
                replaceable = [x for x in kept if x.get("premarket_adjustment") not in {"BOOSTED", "ADDED_CATALYST"}]
                if not replaceable:
                    break
                weakest = min(replaceable, key=lambda x: float(x.get("score") or 0.0))
                kept.remove(weakest)
                w_lane = str(weakest.get("lane") or "short_term")
                if w_lane in lanes_out and weakest in lanes_out[w_lane]:
                    lanes_out[w_lane].remove(weakest)
            lanes_out[lane_k].append(new_cand)
            kept.append(new_cand)
            added_items.append(new_cand)

    for k in LANE_ORDER:
        lanes_out[k].sort(key=lambda x: (float(x.get("score") or 0.0), str(x.get("stock_code") or "")), reverse=True)
    kept.sort(key=lambda x: (float(x.get("score") or 0.0), str(x.get("stock_code") or "")), reverse=True)

    ctx = {
        "execution_date": exec_d,
        "source_trade_date": prev_td,
        "data_cutoff_at": cutoff_str,
        "stage": "PRE_AUCTION_WATCH",
        "news_scanned": news_total_scanned,
        "domestic_catalysts": domestic_flashes[:5],
        "global_news_catalysts": global_flashes[:5],
        "global_macro_signals": [s.get("summary") for s in (global_panorama.get("signals") or [])[:5]],
        "global_bullish_sectors": global_panorama.get("bullish_a_share_sectors") or [],
        "global_bearish_sectors": global_panorama.get("bearish_a_share_sectors") or [],
        "external_label": str(ext_gate.get("label") or ""),
        "external_anti_nuclear": ext_anti_nuclear,
        "kept_count": len(kept),
        "removed_count": len(removed),
        "added_count": len(added_items),
        "added_codes": [x["stock_code"] for x in added_items],
        "boosted_count": sum(1 for x in kept if x["premarket_adjustment"] == "BOOSTED"),
        "downgraded_count": sum(1 for x in kept if x["premarket_adjustment"] == "DOWNGRADED"),
    }
    observed_at = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    premarket_doc: dict[str, Any] = {
        "schema": POOL_SCHEMA,
        "status": "READY",
        "edition": "premarket",
        "stage": "PRE_AUCTION_WATCH",
        "trade_date": prev_td,
        "execution_date": exec_d,
        "data_cutoff_at": cutoff_str,
        "observed_at": observed_at,
        "truth_hash": base_pool.get("truth_hash"),
        "top_n": base_pool.get("top_n", len(base_items)),
        "sentiment_cycle": base_pool.get("sentiment_cycle"),
        "sentiment_label": base_pool.get("sentiment_label"),
        "action_policy": policy,
        "active_styles": base_pool.get("active_styles") or [],
        "dormant_styles": base_pool.get("dormant_styles") or [],
        "style_reasons": base_pool.get("style_reasons") or {},
        "style_switch_facts": base_pool.get("style_switch_facts") or {},
        "no_trade": bool(policy.get("action_level") == "WATCH_ONLY"),
        "light": base_pool.get("light", "YELLOW"),
        "position_cap_pct": pos_cap,
        "single_stock_cap_pct": single_cap,
        "lane_notes": {
            k: f"盘前版(截止 {cutoff_str[11:16]} · 待09:26拍板) · 总仓≤{pos_cap}% · {len(lanes_out[k])} 只"
            for k in LANE_ORDER
        },
        "lanes": lanes_out,
        "flat_items": kept,
        "removed_items": removed,
        "added_items": added_items,
        "premarket_context": ctx,
        "total_candidates": len(kept),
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
        "action_policy": policy,
        "lanes": lanes_out,
        "items": kept,
        "removed_items": removed,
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
                """
                SELECT trade_date
                  FROM si_trade_calendar
                 WHERE trade_date <= :anchor AND trade_status = 1
                 ORDER BY trade_date DESC
                 LIMIT :lim
                """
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
