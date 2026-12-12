# -*- coding: utf-8 -*-
"""Scheduled intraday pulse brief formatter (e.g. 10:30 / 13:30 / 14:30 WeCom push)."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping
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
    return "\n".join(lines)
