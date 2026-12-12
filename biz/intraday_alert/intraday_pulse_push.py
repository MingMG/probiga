# -*- coding: utf-8 -*-
"""Scheduled intraday pulse brief formatter (e.g. 10:30 / 13:30 / 14:30 WeCom push)."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from biz.review.mainline_radar import fetch_global_index_futures
from biz.review.market_pulse_metrics import (
    compute_fear_greed_index,
    estimate_full_day_turnover,
)

TZ = ZoneInfo("Asia/Shanghai")


def build_intraday_pulse_markdown(
    *,
    observed_turnover_yi: float,
    up_coverage_pct: float | None = None,
    breadth_score: float | None = None,
    drawdown_gt7_count: int | None = None,
    limit_up_count: int | None = None,
    limit_down_count: int | None = None,
    sector_extremes: Mapping[str, Any] | None = None,
    ebb_alerts: Sequence[Mapping[str, Any]] | None = None,
    futures: Mapping[str, Any] | None = None,
    now_cst: datetime | None = None,
) -> str:
    """Build a concise intraday pulse & global-futures brief for WeCom/Feishu delivery."""
    now = now_cst.astimezone(TZ) if now_cst is not None else datetime.now(TZ)
    est = estimate_full_day_turnover(observed_turnover_yi, now_cst=now)
    fg = compute_fear_greed_index(
        up_coverage_pct=up_coverage_pct,
        breadth_score=breadth_score,
        drawdown_gt7_count=drawdown_gt7_count,
        limit_up_count=limit_up_count,
        limit_down_count=limit_down_count,
    )
    fut = dict(futures) if futures is not None else fetch_global_index_futures()

    lines = [
        f"### ProBigA 盘中情绪与跨市场简报｜{now.strftime('%Y-%m-%d %H:%M')}",
        f"- **成交预估**：已成交 `{est['observed_yi']}` 亿 → 预计全天 **`{est['estimated_full_day_yi'] or '—'}` 亿**（进度 {int(est['progress_weight'] * 100)}%）",
        f"- **情绪温度**：恐慌贪婪 **`{fg['score'] if fg['score'] is not None else '—'}`（{fg['label']}）**｜大幅回撤>7% **`{drawdown_gt7_count if drawdown_gt7_count is not None else '—'}` 家**",
    ]
    if fut.get("rows"):
        fut_str = "｜".join(f"{r['name']} {r['change_pct']:+.2f}%" for r in fut["rows"][:4])
        lines.append(f"- **24h 全球股指期货**：{fut_str}（{fut.get('open_bias')}）")
    if sector_extremes:
        hot = sector_extremes.get("overheated") or []
        cold = sector_extremes.get("ice_cold") or []
        if hot or cold:
            hot_txt = "、".join(f"{x['name']}({x['heat_score']})" for x in hot[:2]) or "—"
            cold_txt = "、".join(f"{x['name']}({x['heat_score']})" for x in cold[:2]) or "—"
            lines.append(f"- **板块两头极值**：过热防回落 `{hot_txt}`｜冰点反切候选 `{cold_txt}`")
    for alert in (ebb_alerts or []):
        if alert.get("level") in {"RED", "YELLOW"}:
            reasons = "；".join(alert.get("triggers") or [])
            lines.append(f"- **{alert.get('badge')}（{alert.get('theme_name', '主线')}）**：{reasons} → {alert.get('action_hint', '')}")
    return "\n".join(lines)


def send_intraday_pulse_wecom(
    *,
    observed_turnover_yi: float,
    up_coverage_pct: float | None = None,
    breadth_score: float | None = None,
    drawdown_gt7_count: int | None = None,
    limit_up_count: int | None = None,
    limit_down_count: int | None = None,
    sector_extremes: Mapping[str, Any] | None = None,
    webhook_url: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Send scheduled intraday pulse brief via existing ProBigA WeCom webhook."""
    import httpx
    from server.common.config import get_wecom_webhook

    markdown = build_intraday_pulse_markdown(
        observed_turnover_yi=observed_turnover_yi,
        up_coverage_pct=up_coverage_pct,
        breadth_score=breadth_score,
        drawdown_gt7_count=drawdown_gt7_count,
        limit_up_count=limit_up_count,
        limit_down_count=limit_down_count,
        sector_extremes=sector_extremes,
    )
    if dry_run:
        return {"status": "dry_run", "sent": False, "markdown": markdown}

    target_url = (webhook_url or "").strip() or (get_wecom_webhook("briefing", required=False) or "").strip()
    if not target_url:
        return {"status": "unconfigured", "sent": False, "markdown": markdown}

    resp = httpx.post(
        target_url,
        json={"msgtype": "markdown", "markdown": {"content": markdown}},
        timeout=10.0,
    )
    resp.raise_for_status()
    return {"status": "sent", "sent": True, "http_status": resp.status_code, "markdown": markdown}


if __name__ == "__main__":
    import argparse
    import json

    parser = argparse.ArgumentParser(description="Send ProBigA intraday market pulse brief to WeCom")
    parser.add_argument("--turnover-yi", type=float, default=0.0)
    parser.add_argument("--drawdown-gt7", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    result = send_intraday_pulse_wecom(
        observed_turnover_yi=args.turnover_yi,
        drawdown_gt7_count=args.drawdown_gt7,
        dry_run=args.dry_run,
    )
    print(json.dumps(result, ensure_ascii=False))
