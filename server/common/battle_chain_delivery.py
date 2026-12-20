# -*- coding: utf-8 -*-
"""Unified Daily Battle Chain Renderer & 3-Channel WeCom Delivery (P2).

All 5 daily/weekly windows read the exact same MarketTruthSnapshot, EventStream,
DailyActionPool, and FourLaneScorecard — producing identical conclusions and
content hashes on both the Web homepage and Enterprise WeChat.

Converged 3-channel routing:
  - ``briefing`` (作战主群): 08:45 premarket, 09:26 auction, 18:15 review, Fri 19:00 weekly
  - ``intraday`` (盘中事件群): P0 critical events, regime/no-trade flips, holding stop alerts
  - ``collection_alert`` (运维告警群): disk runway & collection faults
"""
from __future__ import annotations

from datetime import datetime
import hashlib
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from sqlalchemy.engine import Engine

from integrations.wecom.delivery import deliver_markdown
from server.common.config import get_wecom_webhook
from server.engine.market_events import build_and_persist_event_stream, load_event_stream
from server.engine.market_truth import build_market_truth_snapshot, load_market_truth
from server.engine.strategy_four_lanes import (
    LANE_META,
    build_four_lane_pool,
    compute_four_lane_scorecard,
    confirm_auction_pool,
    evaluate_holding_handoffs,
    load_action_pool,
    load_scorecard,
)

SHANGHAI = ZoneInfo("Asia/Shanghai")
VALID_WINDOWS = frozenset({"premarket", "auction", "intraday", "review", "weekly"})

WINDOW_CHANNELS: dict[str, str] = {
    "premarket": "briefing",
    "auction": "briefing",
    "intraday": "intraday",
    "review": "briefing",
    "weekly": "briefing",
}

WINDOW_TITLES: dict[str, str] = {
    "premarket": "## 🌅 08:45 盘前作战令",
    "auction": "## 🔔 09:26 竞价确认",
    "intraday": "## ⚡ 盘中重要事件提醒",
    "review": "## 📊 18:15 盘后复盘与明日计划",
    "weekly": "## 🏆 每周四类策略成绩单",
}


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def _fmt_mainlines(mainlines: Sequence[Mapping[str, Any]], summary: str) -> list[str]:
    if not mainlines:
        return [f"- **唯一主线**：{summary or '今日无明确主线（电风扇轮动）'}"]
    lines = [f"- **唯一主线 Top {len(mainlines)}**：{summary}"]
    for m in mainlines[:3]:
        lds = "、".join(f"{x['stock_name']}({x['change_pct']:+.1f}%)" for x in (m.get("leaders") or [])[:2]) or "—"
        mids = "、".join(f"{x['stock_name']}" for x in (m.get("mid_caps") or [])[:2]) or "—"
        lines.append(
            f"  - **{m['name']}**（`{m['stage_label']}` · 今日 `{m['change_pct']:+.2f}%` · 涨停 `{m['limit_up_count']}` 家 · 5日持续 `{m['persistence_5d']}天`）：龙头 {lds}｜中军 {mids}"
        )
    return lines


def _fmt_four_lanes(pool: Mapping[str, Any], *, include_auction: bool = False) -> list[str]:
    lanes = pool.get("lanes") or {}
    notes = pool.get("lane_notes") or {}
    ed_lbl = "盘前版" if str(pool.get("edition") or "") == "premarket" else "盘后版"
    cutoff = str(pool.get("data_cutoff_at") or "")
    pol = pool.get("action_policy") or {}
    act_lbl = str(pol.get("action_label") or "")
    cap_txt = f"｜行动 `{act_lbl}` 总仓 `≤{pol.get('position_cap_pct', pool.get('position_cap_pct', 15))}%` 单票 `≤{pol.get('single_stock_cap_pct', pool.get('single_stock_cap_pct', 5))}%`" if act_lbl else ""
    cutoff_txt = f" · 截止 `{cutoff}`" if cutoff else ""
    lines = [f"### 唯一四赛道推荐池（{ed_lbl}{cutoff_txt}{cap_txt}）"]
    for key in ("short_term", "swing", "main_wave", "mainline"):
        name = LANE_META[key]["name"]
        items = list(lanes.get(key) or [])
        note = notes.get(key) or ""
        if not items:
            lines.append(f"- **{name}**：空（{note or '无达标标的'}）")
            continue
        lines.append(f"- **{name}**（{note}）：")
        for it in items[:3]:
            auc = ""
            if include_auction:
                auc = f" · 竞价 `{it.get('auction_status')}`（{it.get('auction_note', '')}）"
            watch_tag = " [仅观察]" if it.get("watch_only") else ""
            rr_txt = f" · 盈亏比 `{it.get('risk_reward_ratio')}:1`" if it.get("risk_reward_ratio") else ""
            pm_tag = f" [{it['premarket_adjustment']}]" if it.get("premarket_adjustment") and it.get("premarket_adjustment") != "UNCHANGED" else ""
            lines.append(
                f"  - `{it['stock_code']} {it['stock_name']}`{watch_tag}{pm_tag} 分 `{it.get('score', '-')}` 收 `{it['close']}` ({it['change_pct']:+.1f}%) · {it['role']} · 止损 `{it.get('stop_loss_price', it['hard_stop_price'])}`{rr_txt}{auc}"
            )
    return lines


def render_battle_chain_markdown(
    window: str,
    *,
    market_truth: Mapping[str, Any],
    event_stream: Mapping[str, Any] | None = None,
    action_pool: Mapping[str, Any] | None = None,
    scorecard: Mapping[str, Any] | None = None,
    handoffs: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Render deterministic Markdown + content hash shared by Web and WeCom."""
    if window not in VALID_WINDOWS:
        raise ValueError(f"unsupported battle chain window: {window}")

    td = str(market_truth.get("trade_date") or "")
    sent = market_truth.get("sentiment") or {}
    gate = market_truth.get("no_trade_gate") or {}
    metrics = market_truth.get("metrics") or {}
    mainlines = list(market_truth.get("mainlines") or [])
    events = list((event_stream or {}).get("events") or [])
    pool = action_pool or {}

    light_icon = {"RED": "🔴", "YELLOW": "🟡", "GREEN": "🟢"}.get(str(gate.get("light") or "YELLOW"), "🟡")
    title = f"{WINDOW_TITLES[window]}｜{td}"
    lines: list[str] = [title, ""]

    # Prominent No-Trade Banner on every decision window
    lines.append(f"> {light_icon} **{gate.get('headline') or '状态待更新'}**")
    lines.append(
        f"- **情绪周期**：`{sent.get('cycle', '-')}` {sent.get('label', '—')}｜总仓位上限 `≤{gate.get('position_cap_pct', 40)}%`｜"
        f"红盘 `{metrics.get('up_coverage_pct', '-')}%`｜中位 `{metrics.get('return_median_pct', '-')}%`｜"
        f"涨停/跌停 `{metrics.get('limit_up_count', 0)}/{metrics.get('limit_down_count', 0)}`｜成交 `{metrics.get('total_amount_yi', '-')}亿`"
    )

    if window in {"premarket", "auction", "review"}:
        lines.extend(_fmt_mainlines(mainlines, str(market_truth.get("mainline_summary") or "")))
        p0_p1 = [e for e in events if e.get("priority") in {"P0_CRITICAL", "P1_HIGH"}][:4]
        if p0_p1:
            lines.append("- **重要消息事件流**：")
            for ev in p0_p1:
                ml_tag = f"[{'/'.join(ev['matched_mainlines'][:2])}]" if ev.get("matched_mainlines") else ""
                lines.append(
                    f"  - `{ev['priority'][:2]}` {ev['direction_label']} {ml_tag} {ev['title']}（{ev['digestion_label']}｜{ev['market_reaction']}）"
                )
        else:
            lines.append("- **重要消息事件流**：近 24h 无 P0/P1 级重大事件")
        lines.append("")
        lines.extend(_fmt_four_lanes(pool, include_auction=(window == "auction")))
        if handoffs:
            lines.append("")
            lines.append("### 持仓策略交接与防死扛提醒")
            for hf in handoffs[:5]:
                lines.append(f"- `{hf['stock_code']} {hf['stock_name']}`（{hf['rule']}）：{hf['action']}")

    elif window == "intraday":
        p0_events = [e for e in events if e.get("priority") == "P0_CRITICAL" or e.get("hits_holding")][:5]
        if p0_events:
            lines.append("### 盘中 P0 重大事件联动（消息 → 板块 → 龙头）")
            for ev in p0_events:
                lat = f" · 延迟 {ev['latency_seconds']}s" if ev.get("latency_seconds") is not None else ""
                lines.append(
                    f"- **{ev['direction_label']}**｜{ev['title']}｜{ev['digestion_label']}｜联动：{ev['market_reaction']}{lat}"
                )
        if handoffs:
            lines.append("### 持仓止损/交接触发")
            for hf in handoffs[:5]:
                lines.append(f"- `{hf['stock_code']} {hf['stock_name']}`（{hf['rule']}）：{hf['action']}")
        if not p0_events and not handoffs and not gate.get("no_trade"):
            return {
                "window": window,
                "trade_date": td,
                "should_push": False,
                "reason": "no_material_intraday_event",
                "markdown": "",
                "content_sha256": "",
            }

    elif window == "weekly":
        sc = scorecard or {}
        lines.append(f"- **统计口径**：{sc.get('entry_basis', 'T+1开盘买入，区分全口径与可成交口径')}（累计记录 `{sc.get('pool_days_recorded', 0)}` 天）")
        for key in ("short_term", "swing", "main_wave", "mainline"):
            row = (sc.get("lanes") or {}).get(key) or {}
            h5 = ((row.get("horizons") or {}).get("5d") or {}).get("fillable") or {}
            h1 = ((row.get("horizons") or {}).get("1d") or {}).get("fillable") or {}
            if h5.get("status") == "READY":
                lines.append(
                    f"- **{LANE_META[key]['name']}**（买不到占比 `{row.get('unfillable_pct', 0)}%`）："
                    f"1日 `{h1.get('avg_pct', '-')}%`｜5日可成交 `{h5['avg_pct']:+.2f}%`（胜率 `{h5['win_rate_pct']}%` / 盈亏比 `{h5.get('plr', '-')}` / 最大单笔 `{h5['max_loss_pct']}%`）"
                )
            else:
                lines.append(f"- **{LANE_META[key]['name']}**：{h5.get('status', '未知(样本不足<10)')}（样本 {row.get('evaluated', 0)}）")
        lines.extend(_fmt_mainlines(mainlines, str(market_truth.get("mainline_summary") or "")))

    markdown = "\n".join(lines).strip()
    digest = hashlib.sha256(markdown.encode("utf-8")).hexdigest()[:16]
    return {
        "window": window,
        "trade_date": td,
        "title": title,
        "channel": WINDOW_CHANNELS[window],
        "should_push": True,
        "markdown": markdown,
        "content_sha256": digest,
        "truth_hash": market_truth.get("truth_hash"),
    }


def dispatch_battle_chain(
    engine: Engine,
    window: str,
    *,
    trade_date: str | None = None,
    push: bool = True,
    force_refresh: bool = False,
    holdings: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Run the unified battle chain for ``window`` and optionally deliver to WeCom."""
    if window not in VALID_WINDOWS:
        raise ValueError(f"unsupported battle chain window: {window}")

    truth = build_market_truth_snapshot(engine, trade_date=trade_date, persist=True, force=force_refresh)
    if truth.get("status") != "READY":
        return {"status": "UNAVAILABLE", "window": window, "reason": truth.get("reason", "truth_unavailable")}

    events = build_and_persist_event_stream(engine, truth, hours=24, persist=True)
    if window == "premarket" and not force_refresh:
        # Directly reuse the 08:30 refreshed premarket edition (no recomputation in 08:45 briefing)
        pool = load_action_pool(engine, trade_date=truth["trade_date"], edition="premarket")
        if pool.get("status") != "READY":
            pool = build_four_lane_pool(engine, truth, persist=True, force=False)
    elif window == "auction":
        pool = load_action_pool(engine, trade_date=truth["trade_date"], edition="auto")
        if pool.get("status") != "READY":
            pool = build_four_lane_pool(engine, truth, persist=True, force=force_refresh)
        pool = confirm_auction_pool(engine, pool, persist=True)
    else:
        pool = build_four_lane_pool(engine, truth, persist=True, force=force_refresh)
    scorecard = compute_four_lane_scorecard(engine, as_of_date=truth["trade_date"], persist=True) if window in {"review", "weekly"} else load_scorecard(engine)
    handoffs = evaluate_holding_handoffs(holdings, truth) if holdings else []
    if window in {"review", "premarket"}:
        # Precompute solo-cockpit persistent cache after close/premarket so web reads stay <300ms.
        try:
            from server.engine.solo_cockpit import build_solo_cockpit
            build_solo_cockpit(engine, requested_date=None, _force=True)
        except Exception:
            pass

    rendered = render_battle_chain_markdown(
        window,
        market_truth=truth,
        event_stream=events,
        action_pool=pool,
        scorecard=scorecard,
        handoffs=handoffs,
    )

    delivery_info: dict[str, Any] = {"status": "NOT_REQUESTED"}
    if push and rendered.get("should_push"):
        channel = WINDOW_CHANNELS[window]
        webhook = get_wecom_webhook(channel, required=False)
        if not webhook and channel != "briefing":
            channel = "briefing"
            webhook = get_wecom_webhook("briefing", required=False)
        if not webhook:
            delivery_info = {"status": "SKIPPED", "reason": f"webhook_unconfigured:{channel}"}
        else:
            # Intraday uses 30-min bucketed topic key; daily windows deduplicate once per day/window
            if window == "intraday":
                slot = _now_shanghai().strftime("%Y-%m-%d:%H") + (":00" if _now_shanghai().minute < 30 else ":30")
                idem_key = f"battle-chain:intraday:{slot}:{rendered['content_sha256']}"
            else:
                idem_key = f"battle-chain:{window}:{truth['trade_date']}:{rendered['content_sha256']}"
            res = deliver_markdown(
                webhook,
                rendered["markdown"],
                engine=engine,
                delivery_kind=f"battle_chain_{window}",
                webhook_kind=channel,
                title=rendered["title"],
                timeout=10.0,
                idempotency_key=idem_key,
            )
            delivery_info = {
                "status": "DELIVERED",
                "channel": channel,
                "delivery_id": res.delivery_id,
                "idempotent_replay": res.idempotent_replay,
            }
    elif push and not rendered.get("should_push"):
        delivery_info = {"status": "SKIPPED", "reason": rendered.get("reason", "nothing_to_push")}

    return {
        "status": "OK",
        "window": window,
        "trade_date": truth["trade_date"],
        "truth_hash": truth.get("truth_hash"),
        "content_sha256": rendered.get("content_sha256"),
        "no_trade": bool((truth.get("no_trade_gate") or {}).get("no_trade")),
        "light": (truth.get("no_trade_gate") or {}).get("light"),
        "markdown": rendered.get("markdown", ""),
        "delivery": delivery_info,
        "market_truth": truth,
        "event_stream": events,
        "action_pool": pool,
        "scorecard": scorecard,
    }


def load_unified_battle_bundle(engine: Engine, trade_date: str | None = None) -> dict[str, Any]:
    """Fast read (<20ms cached) for Web homepage to render identical truth as WeCom."""
    truth = load_market_truth(engine, trade_date=trade_date, auto_build=True)
    if truth.get("status") != "READY":
        return {"status": "UNAVAILABLE", "trade_date": str(trade_date or "")}
    td = truth["trade_date"]
    events = load_event_stream(engine)
    if events.get("trade_date") != td:
        events = build_and_persist_event_stream(engine, truth, hours=24, persist=True)
    pool = load_action_pool(engine, trade_date=td)
    if pool.get("status") != "READY":
        pool = build_four_lane_pool(engine, truth, persist=True)
    scorecard = load_scorecard(engine)
    if not scorecard.get("lanes"):
        scorecard = compute_four_lane_scorecard(engine, as_of_date=td, persist=True)
    rendered = render_battle_chain_markdown(
        "review",
        market_truth=truth,
        event_stream=events,
        action_pool=pool,
        scorecard=scorecard,
    )
    return {
        "status": "READY",
        "trade_date": td,
        "truth_hash": truth.get("truth_hash"),
        "content_sha256": rendered.get("content_sha256"),
        "market_truth": truth,
        "event_stream": events,
        "action_pool": pool,
        "scorecard": scorecard,
    }
