# -*- coding: utf-8 -*-
"""Option A (interactive HTML/SVG slide deck) + Option C (automated MP4 video) studio."""
from __future__ import annotations

import argparse
import asyncio
from datetime import datetime
import html
import json
import math
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import time
from typing import Any, Mapping
import wave

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from biz.review.deduction_data import (
    build_deduction_plan,
    collect_deduction_data,
    get_deduction_engine,
    resolve_deduction_target_date,
)
from biz.review.deduction_store import (
    ACTIVE_HTML_RE,
    CHINA_TZ,
    deduction_day_dir,
    plan_source_digest,
    prune_old_deduction_videos,
    read_deduction_meta,
    save_html_artifact_cache,
    sha256_file,
    upload_deduction_artifacts,
    write_deduction_meta,
)


def _esc(value: Any) -> str:
    return html.escape("" if value is None else str(value), quote=True)


def _fmt_pct(value: Any, digits: int = 2) -> str:
    if value is None:
        return "—"
    v = float(value)
    return f"{v:+.{digits}f}%"


def _fmt_num(value: Any, spec: str = ".2f", suffix: str = "", fallback: str = "—") -> str:
    if value is None:
        return fallback
    return f"{float(value):{spec}}{suffix}"


def _cls_chg(value: Any) -> str:
    if value is None:
        return "neu"
    v = float(value)
    return "up" if v > 0 else ("dn" if v < 0 else "neu")


def _svg_turnover_bars(series: list[dict[str, Any]]) -> str:
    if not series:
        return '<div class="empty-box">暂无成交额序列</div>'
    w, h = 760, 230
    ml, mr, mt, mb = 44, 18, 30, 34
    pw, ph = w - ml - mr, h - mt - mb
    vals = [float(item.get("sh_sz_trillion") or 0) for item in series]
    vmax = max(max(vals, default=1.0) * 1.18, 0.5)
    n = len(series)
    step = pw / max(1, n)
    bw = min(56.0, step * 0.56)
    parts = [
        f'<svg viewBox="0 0 {w} {h}" class="chart-svg">',
        f'<line x1="{ml}" y1="{h - mb}" x2="{w - mr}" y2="{h - mb}" stroke="#334155" stroke-width="1"/>',
    ]
    for i, item in enumerate(series):
        v = float(item.get("sh_sz_trillion") or 0)
        bh = (v / vmax) * ph if vmax > 0 else 0
        x = ml + step * i + (step - bw) / 2
        y = h - mb - bh
        is_last = i == n - 1
        fill = "#38bdf8" if is_last else "#3b82f6"
        op = "0.95" if is_last else "0.45"
        parts.append(
            f'<rect x="{x:.1f}" y="{y:.1f}" width="{bw:.1f}" height="{max(bh, 2):.1f}" rx="5" fill="{fill}" fill-opacity="{op}"/>'
        )
        parts.append(
            f'<text x="{x + bw / 2:.1f}" y="{y - 7:.1f}" text-anchor="middle" fill="#e2e8f0" font-size="13" font-weight="700">{v:.2f}万</text>'
        )
        cov = item.get("up_coverage_pct")
        if cov is not None:
            cov_col = "#f87171" if cov >= 60 else ("#34d399" if cov <= 35 else "#cbd5e1")
            parts.append(
                f'<text x="{x + bw / 2:.1f}" y="{h - mb + 15:.1f}" text-anchor="middle" fill="#94a3b8" font-size="11">{_esc(item.get("label"))}</text>'
            )
            parts.append(
                f'<text x="{x + bw / 2:.1f}" y="{h - mb + 29:.1f}" text-anchor="middle" fill="{cov_col}" font-size="10">涨{cov:.0f}%</text>'
            )
        else:
            parts.append(
                f'<text x="{x + bw / 2:.1f}" y="{h - mb + 16:.1f}" text-anchor="middle" fill="#94a3b8" font-size="11">{_esc(item.get("label"))}</text>'
            )
    parts.append("</svg>")
    return "".join(parts)


def _svg_industry_bars(leaders: list[dict[str, Any]], laggards: list[dict[str, Any]]) -> str:
    rows: list[tuple[str, float]] = []
    for item in leaders[:6]:
        rows.append((str(item.get("industry_name") or ""), float(item.get("median_return_pct") or 0)))
    seen = {r[0] for r in rows}
    for item in reversed(laggards[:4]):
        nm = str(item.get("industry_name") or "")
        if nm and nm not in seen:
            rows.append((nm, float(item.get("median_return_pct") or 0)))
    if not rows:
        return '<div class="empty-box">暂无行业轮动数据</div>'

    w, h = 760, 380
    ml, mr, mt, mb = 115, 74, 16, 18
    pw, ph = w - ml - mr, h - mt - mb
    abs_max = max(max(abs(v) for _, v in rows), 1.0) * 1.15
    n = len(rows)
    rh = ph / n
    bh = min(22.0, rh * 0.62)
    parts = [f'<svg viewBox="0 0 {w} {h}" class="chart-svg">']
    zero_x = ml + pw * 0.16 if all(v >= 0 for _, v in rows) else ml + pw * 0.45
    pos_span = (w - mr) - zero_x
    neg_span = zero_x - ml
    parts.append(
        f'<line x1="{zero_x:.1f}" y1="{mt}" x2="{zero_x:.1f}" y2="{h - mb}" stroke="#475569" stroke-width="1"/>'
    )
    for i, (name, val) in enumerate(rows):
        cy = mt + rh * i + rh / 2
        y = cy - bh / 2
        if val >= 0:
            bw = (val / abs_max) * pos_span
            x = zero_x
            col = "#ef4444"
            tx = x + bw + 8
            anchor = "start"
        else:
            bw = (abs(val) / abs_max) * neg_span
            x = zero_x - bw
            col = "#10b981"
            tx = x - 8
            anchor = "end"
        parts.append(
            f'<text x="{ml - 10}" y="{cy + 4:.1f}" text-anchor="end" fill="#e2e8f0" font-size="13" font-weight="600">{_esc(name)}</text>'
        )
        parts.append(
            f'<rect x="{x:.1f}" y="{y:.1f}" width="{max(bw, 2):.1f}" height="{bh:.1f}" rx="4" fill="{col}" fill-opacity="0.88"/>'
        )
        parts.append(
            f'<text x="{tx:.1f}" y="{cy + 4:.1f}" text-anchor="{anchor}" fill="{col}" font-size="13" font-weight="700">{val:+.2f}%</text>'
        )
    parts.append("</svg>")
    return "".join(parts)


def _svg_intraday_and_kline(card: Mapping[str, Any], index_minute: list[dict[str, Any]]) -> str:
    minutes = card.get("minutes") or []
    bars = card.get("bars_20d") or []
    w, h = 760, 290

    # Top box: intraday curve (y: 12..145), Bottom box: 20D candles (y: 162..276)
    parts = [f'<svg viewBox="0 0 {w} {h}" class="chart-svg">']

    # --- Top Intraday ---
    ix0, ix1, iy0, iy1 = 46, w - 18, 16, 138
    iw, ih = ix1 - ix0, iy1 - iy0
    stock_pcts = [float(p["pct"]) for p in minutes if p.get("pct") is not None]
    idx_pcts = [float(p["pct"]) for p in index_minute if p.get("pct") is not None]
    all_pcts = stock_pcts + idx_pcts + [0.0]
    pmin = min(all_pcts) if all_pcts else -3.0
    pmax = max(all_pcts) if all_pcts else 3.0
    pad = max((pmax - pmin) * 0.12, 0.5)
    pmin -= pad
    pmax += pad

    def map_py(val: float) -> float:
        return iy1 - ((val - pmin) / max(pmax - pmin, 1e-6)) * ih

    y_zero = map_py(0.0)
    parts.append(
        f'<rect x="{ix0}" y="{iy0}" width="{iw}" height="{ih}" rx="6" fill="#0b1324" stroke="#1e293b"/>'
    )
    parts.append(
        f'<line x1="{ix0}" y1="{y_zero:.1f}" x2="{ix1}" y2="{y_zero:.1f}" stroke="#475569" stroke-width="1" stroke-dasharray="4,4"/>'
    )
    parts.append(f'<text x="{ix0 - 6}" y="{y_zero + 4:.1f}" text-anchor="end" fill="#94a3b8" font-size="10">0%</text>')
    parts.append(f'<text x="{ix0 - 6}" y="{iy0 + 10:.1f}" text-anchor="end" fill="#94a3b8" font-size="10">{pmax:+.1f}%</text>')
    parts.append(f'<text x="{ix0 - 6}" y="{iy1 - 2:.1f}" text-anchor="end" fill="#94a3b8" font-size="10">{pmin:+.1f}%</text>')

    if idx_pcts:
        n_i = len(idx_pcts)
        pts_i = " ".join(
            f"{ix0 + (k / max(1, n_i - 1)) * iw:.1f},{map_py(v):.1f}"
            for k, v in enumerate(idx_pcts)
        )
        parts.append(
            f'<polyline fill="none" stroke="#94a3b8" stroke-width="1.6" stroke-dasharray="4,3" points="{pts_i}"/>'
        )
    if stock_pcts:
        n_s = len(stock_pcts)
        pts_s = " ".join(
            f"{ix0 + (k / max(1, n_s - 1)) * iw:.1f},{map_py(v):.1f}"
            for k, v in enumerate(stock_pcts)
        )
        col = "#ef4444" if (card.get("change_pct") or 0) >= 0 else "#10b981"
        parts.append(f'<polyline fill="none" stroke="{col}" stroke-width="2.4" points="{pts_s}"/>')
    else:
        parts.append(
            f'<text x="{(ix0 + ix1) / 2}" y="{(iy0 + iy1) / 2}" text-anchor="middle" fill="#64748b" font-size="12">当日分时数据暂缺</text>'
        )

    # --- Bottom 20D K-line + MA5 / MA20 ---
    kx0, kx1, ky0, ky1 = 46, w - 18, 158, 276
    kw, kh = kx1 - kx0, ky1 - ky0
    parts.append(
        f'<rect x="{kx0}" y="{ky0}" width="{kw}" height="{kh}" rx="6" fill="#0b1324" stroke="#1e293b"/>'
    )
    if bars:
        lows = [float(b["low"]) for b in bars if b.get("low") is not None]
        highs = [float(b["high"]) for b in bars if b.get("high") is not None]
        closes = [float(b["close"]) for b in bars if b.get("close") is not None]
        kmin = min(lows or [0]) * 0.985
        kmax = max(highs or [1]) * 1.015

        def map_ky(px: float) -> float:
            return ky1 - ((px - kmin) / max(kmax - kmin, 1e-6)) * kh

        nb = len(bars)
        step = kw / max(1, nb)
        cw = max(5.0, min(16.0, step * 0.58))
        ma5_pts: list[str] = []
        ma20_pts: list[str] = []
        for idx, b in enumerate(bars):
            cx = kx0 + step * idx + step / 2
            op = float(b["open"])
            cl = float(b["close"])
            hi = float(b["high"])
            lo = float(b["low"])
            col = "#ef4444" if cl >= op else "#10b981"
            parts.append(
                f'<line x1="{cx:.1f}" y1="{map_ky(hi):.1f}" x2="{cx:.1f}" y2="{map_ky(lo):.1f}" stroke="{col}" stroke-width="1.4"/>'
            )
            top_y = map_ky(max(op, cl))
            bot_y = map_ky(min(op, cl))
            parts.append(
                f'<rect x="{cx - cw / 2:.1f}" y="{top_y:.1f}" width="{cw:.1f}" height="{max(bot_y - top_y, 2.0):.1f}" fill="{col}"/>'
            )
            win5 = closes[max(0, idx - 4) : idx + 1]
            if win5:
                ma5_pts.append(f"{cx:.1f},{map_ky(sum(win5) / len(win5)):.1f}")
            win20 = closes[max(0, idx - 19) : idx + 1]
            if win20:
                ma20_pts.append(f"{cx:.1f},{map_ky(sum(win20) / len(win20)):.1f}")
        if len(ma20_pts) >= 2:
            parts.append(
                f'<polyline fill="none" stroke="#38bdf8" stroke-width="1.5" stroke-opacity="0.85" points="{" ".join(ma20_pts)}"/>'
            )
        if len(ma5_pts) >= 2:
            parts.append(
                f'<polyline fill="none" stroke="#f59e0b" stroke-width="1.8" points="{" ".join(ma5_pts)}"/>'
            )
        parts.append(
            f'<text x="{kx0 + 8}" y="{ky0 + 14}" fill="#94a3b8" font-size="11">20日K线 · <tspan fill="#f59e0b">MA5</tspan> · <tspan fill="#38bdf8">MA20</tspan></text>'
        )
    parts.append("</svg>")
    return "".join(parts)


def _render_slide_body(plan: Mapping[str, Any], slide_idx: int) -> str:
    m = plan["summary_metrics"]
    indices = plan.get("indices") or {}
    if slide_idx == 1:
        idx_cards = []
        for code in ("000001", "399001", "399006", "000688", "899050"):
            it = indices.get(code)
            if not it:
                continue
            chg = it.get("change_pct")
            idx_cards.append(
                f'<div class="mini-card"><div class="lbl">{_esc(it["name"])}</div>'
                f'<div class="val {_cls_chg(chg)}">{_fmt_pct(chg)}</div>'
                f'<div class="sub">{_fmt_num(it.get("close"), ".2f")}</div></div>'
            )
        factor_bars = []
        for f in plan.get("factors") or []:
            sp = f.get("spread_pct_points")
            if sp is None:
                continue
            w_pct = min(100.0, abs(float(sp)) / 4.5 * 100.0)
            col = "#ef4444" if sp >= 0 else "#10b981"
            factor_bars.append(
                f'<div class="factor-row"><span>{_esc(f.get("label"))}</span>'
                f'<div class="factor-track"><div class="factor-fill" style="width:{w_pct:.1f}%;background:{col}"></div></div>'
                f'<strong class="{"up" if sp >= 0 else "dn"}">{sp:+.2f}%</strong></div>'
            )
        amt_str = f'{m["sh_sz_trillion"]:.2f}万亿' if m.get("sh_sz_trillion") else "—"
        diff_str = (
            f'较前日{"+" if m["amt_diff_yi"] >= 0 else ""}{m["amt_diff_yi"]:.0f}亿 ({_fmt_num(m.get("amt_diff_pct"), "+.2f", "%")})'
            if m.get("amt_diff_yi") is not None
            else "对比暂缺"
        )
        return (
            f'<div class="grid-5">{"".join(idx_cards)}</div>'
            f'<div class="grid-2-wide">'
            f'<div class="panel"><h3>沪深官方合计成交额（近7日，不含北交所）</h3>'
            f'<div class="big-stat">{amt_str} <span class="badge">{_esc(diff_str)}</span></div>'
            f'{_svg_turnover_bars(plan.get("turnover_series") or [])}</div>'
            f'<div class="panel"><h3>全市场广度与 T-1 冻结因子风格（Q5 - Q1）</h3>'
            f'<div class="kpi-grid">'
            f'<div class="kpi"><div class="lbl">上涨覆盖率</div><div class="val up">{_fmt_num(m.get("up_coverage_pct"), ".1f", "%")}</div></div>'
            f'<div class="kpi"><div class="lbl">个股中位数</div><div class="val {_cls_chg(m.get("median_pct"))}">{_fmt_pct(m.get("median_pct"))}</div></div>'
            f'<div class="kpi"><div class="lbl">市值加权</div><div class="val {_cls_chg(m.get("cap_weighted_pct"))}">{_fmt_pct(m.get("cap_weighted_pct"))}</div></div>'
            f'<div class="kpi"><div class="lbl">±7%极端家数</div><div class="val"><span class="up">{m.get("ext_up", "—")}</span> / <span class="dn">{m.get("ext_dn", "—")}</span></div></div>'
            f'</div>'
            f'<div class="sub-note">昨日强势股(前10%)今日平均反馈：<strong class="{_cls_chg(m.get("prev_strength_mean_pct"))}">{_fmt_pct(m.get("prev_strength_mean_pct"))}</strong>（正收益 {_fmt_num(m.get("prev_strength_pos_pct"), ".1f", "%")}）</div>'
            f'<div class="factors-box">{"".join(factor_bars)}</div>'
            f'</div></div>'
        )

    if slide_idx == 2:
        ths_rows = []
        for s in (plan.get("ths_sectors") or [])[:9]:
            chg = s.get("change_pct")
            c5 = s.get("cum_5d_pct")
            ths_rows.append(
                f'<tr><td>#{s.get("rank")}</td><td><strong>{_esc(s.get("name"))}</strong></td>'
                f'<td class="{_cls_chg(chg)}">{_fmt_pct(chg)}</td>'
                f'<td class="{_cls_chg(c5)}">{_fmt_pct(c5)}</td></tr>'
            )
        prev_chips = " ".join(
            f'<span class="chip">昨日#{x["rank"]} {_esc(x["name"])} <b class="{_cls_chg(x["change_pct"])}">{_fmt_pct(x["change_pct"])}</b></span>'
            for x in (plan.get("prev_ths_concepts") or [])[:6]
        )
        rot_overlap_txt = f'{int(m["rot_overlap"])} 个' if m.get("rot_overlap") is not None else "暂缺"
        rot_corr_txt = _fmt_num(m.get("rot_corr"), ".2f", fallback="暂缺")
        return (
            f'<div class="grid-2">'
            f'<div class="panel"><h3>申万一级行业涨跌中位数（领涨 vs 垫底）</h3>'
            f'{_svg_industry_bars(plan.get("leaders") or [], plan.get("laggards") or [])}'
            f'<div class="sub-note">轮动状态：<strong>{_esc(m.get("rot_state") or "—")}</strong> · 与 {plan["prev_trade_date"]} 前三重合 <strong>{rot_overlap_txt}</strong> · 相关系数 <strong class="dn">{rot_corr_txt}</strong></div></div>'
            f'<div class="panel"><h3>今日同花顺概念热度前排</h3>'
            f'<table class="tbl"><thead><tr><th>热度</th><th>概念</th><th>当日涨跌</th><th>5日累计</th></tr></thead>'
            f'<tbody>{"".join(ths_rows) or "<tr><td colspan=4>暂无热度概念数据</td></tr>"}</tbody></table>'
            f'<div class="prev-box"><div class="lbl">对照昨日({plan["prev_trade_date"]})概念热度前排：</div><div class="chips">{prev_chips}</div></div>'
            f'</div></div>'
        )

    if slide_idx == 3:
        radar = plan.get("mainline_radar") or {}
        ml_rows = []
        for item in (radar.get("current_mainlines") or [])[:3]:
            ml_rows.append(
                f'<tr><td><strong>{_esc(item.get("name"))}</strong></td>'
                f'<td><span class="tag">{_esc(item.get("stage"))}</span></td>'
                f'<td>{int(item.get("days_in_5d") or 0)}/5日</td>'
                f'<td>{_esc(item.get("evidence"))}</td></tr>'
            )
        em_rows = []
        for item in (radar.get("emerging_candidates") or [])[:3]:
            em_rows.append(
                f'<tr><td><strong>{_esc(item.get("name"))}</strong><div class="sub">{_esc(item.get("stage"))}</div></td>'
                f'<td>{_esc(item.get("evidence"))}</td>'
                f'<td class="inv">{_esc(item.get("invalidation_condition"))}</td></tr>'
            )
        ov_items = "".join(
            f'<li><span class="tag">{_esc(ov.get("source"))}</span> {_esc(ov.get("title"))}</li>'
            for ov in (radar.get("overseas_highlights") or [])[:3]
        )
        rm_items = "".join(
            f'<li><span class="tag">未证实小作文</span> {_esc(rm.get("title"))} <span class="inv">（{_esc(rm.get("tape_resonance"))}）</span></li>'
            for rm in (radar.get("rumor_watch") or [])[:3]
        )
        return (
            f'<div class="grid-2">'
            f'<div class="panel"><h3>当前主线（近5–10日持续性判定）</h3>'
            f'<table class="tbl"><thead><tr><th>主线方向</th><th>阶段</th><th>持续</th><th>客观依据</th></tr></thead>'
            f'<tbody>{"".join(ml_rows) or "<tr><td colspan=4>近5–10日以快速轮动为主，暂无单一绝对主线</td></tr>"}</tbody></table>'
            f'<div class="prev-box" style="margin-top:10px"><div class="lbl">海外财经与科技催化：</div>'
            f'<ul style="margin:6px 0 0 16px;font-size:12px;line-height:1.55">{ov_items or "<li>今日暂无新增海外高权重映射快讯</li>"}</ul></div></div>'
            f'<div class="panel"><h3>可能走出的潜在新主线（潜伏/高低切候选）</h3>'
            f'<table class="tbl"><thead><tr><th>候选方向</th><th>驱动与盘面依据</th><th>客观失效条件</th></tr></thead>'
            f'<tbody>{"".join(em_rows) or "<tr><td colspan=3>暂无满足低位放量+催化共振的新主线候选</td></tr>"}</tbody></table>'
            f'<div class="warn-box" style="margin-top:10px"><strong>市场热议 / 小作文核验（未证实）：</strong>'
            f'<ul style="margin:6px 0 0 16px;font-size:12px;line-height:1.55">{rm_items or "<li>今日无显著未证实小作文线索</li>"}</ul></div></div>'
            f'</div>'
        )

    if slide_idx == 4:
        rows_html = []
        for g in (plan.get("top_gainers") or [])[:9]:
            lhb_txt = "—"
            if g.get("lhb"):
                d0 = g["lhb"][0]
                seats = "、".join(s["alias"] for s in (d0.get("seats") or [])[:2] if s.get("alias"))
                lhb_txt = f'<span class="{_cls_chg(d0["net_wan"])}">{d0["net_wan"] / 10000:+.2f}亿</span>' + (f" ({_esc(seats)})" if seats else "")
            rows_html.append(
                f'<tr><td><strong>{_esc(g["short_name"])}</strong> <span class="code">{_esc(g["stock_code"])}</span></td>'
                f'<td><span class="tag">{_esc(g["board_tag"])}</span></td>'
                f'<td>{_esc(g.get("sw_industry") or "—")}</td>'
                f'<td class="up">{_fmt_pct(g.get("change_pct"))}</td>'
                f'<td>{_fmt_num(g.get("amount_yi"), ".1f", "亿")}</td>'
                f'<td>{lhb_txt}</td>'
                f'<td class="inv">{_esc(g["invalidation"])}</td></tr>'
            )
        return (
            f'<div class="panel full-panel">'
            f'<h3>今日高成交涨停 / 领涨代表梯队与同日龙虎榜披露（按连板与成交排序）</h3>'
            f'<table class="tbl"><thead><tr><th>标的</th><th>周期身份</th><th>申万行业</th><th>涨幅</th><th>成交额</th><th>同日龙虎榜净额</th><th>客观失效参考</th></tr></thead>'
            f'<tbody>{"".join(rows_html)}</tbody></table>'
            f'</div>'
        )

    if slide_idx == 5:
        hot_rows = []
        for h in (plan.get("prev_hot_feedback") or [])[:9]:
            v_cls = "up" if "晋级" in h["verdict"] or "上板" in h["verdict"] or "反核" in h["verdict"] or "延续" in h["verdict"] else "dn"
            hot_rows.append(
                f'<tr><td>#{h["prev_rank"]} <strong>{_esc(h["short_name"])}</strong> <span class="code">{_esc(h["stock_code"])}</span></td>'
                f'<td class="{_cls_chg(h.get("prev_change_pct"))}">{_fmt_pct(h.get("prev_change_pct"))}</td>'
                f'<td class="{_cls_chg(h.get("change_pct"))}">{_fmt_pct(h.get("change_pct"))}</td>'
                f'<td class="{_cls_chg(h.get("low_pct"))}">{_fmt_pct(h.get("low_pct"))}</td>'
                f'<td>{_fmt_num(h.get("amount_yi"), ".1f", "亿")}</td>'
                f'<td class="{v_cls}"><strong>{_esc(h["verdict"])}</strong></td></tr>'
            )
        dec_rows = []
        for d in (plan.get("decliners") or [])[:6]:
            ma5_txt = f'{d["ma5"]:.2f} ({"站上" if d["above_ma5"] else "跌破"})' if d.get("ma5") else "—"
            dec_rows.append(
                f'<tr><td><strong>{_esc(d["short_name"])}</strong> <span class="code">{_esc(d["stock_code"])}</span></td>'
                f'<td>{_esc(d.get("sw_industry") or "—")}</td>'
                f'<td class="dn">{_fmt_pct(d.get("change_pct"))}</td>'
                f'<td>{_fmt_num(d.get("amount_yi"), ".1f", "亿")}</td>'
                f'<td class="{"up" if d["above_ma5"] else "dn"}">{ma5_txt}</td></tr>'
            )
        return (
            f'<div class="grid-2-wide">'
            f'<div class="panel"><h3>昨日({plan["prev_trade_date"]})融合热度前排 → 今日真实去留回检</h3>'
            f'<table class="tbl"><thead><tr><th>昨日热股</th><th>昨日</th><th>今日收盘</th><th>日内最低</th><th>今日成交</th><th>客观定性</th></tr></thead>'
            f'<tbody>{"".join(hot_rows)}</tbody></table></div>'
            f'<div class="panel"><h3>今日高成交逆势大跌风险样本（≤ -7%）</h3>'
            f'<table class="tbl"><thead><tr><th>标的</th><th>行业</th><th>今日跌幅</th><th>成交额</th><th>MA5位置</th></tr></thead>'
            f'<tbody>{"".join(dec_rows) or "<tr><td colspan=5>今日无大额≤-7%标的</td></tr>"}</tbody></table>'
            f'<div class="warn-box">客观复核提示：普涨日依然逆势大跌且跌破 MA5 的高成交标的，说明资金在主升修复窗口主动离场，不可按“洗盘”盲目抄底。</div>'
            f'</div></div>'
        )

    if slide_idx == 6:
        cards_html = []
        idx_min = plan.get("index_minute") or []
        for card in (plan.get("chart_cards") or [])[:4]:
            chg = card.get("change_pct")
            cards_html.append(
                f'<div class="chart-card">'
                f'<div class="cc-head"><div><span class="tag">{_esc(card["role_label"])}</span> '
                f'<strong>{_esc(card["short_name"])}</strong> <span class="code">{_esc(card["stock_code"])}</span></div>'
                f'<div class="{_cls_chg(chg)} cc-pct">{_fmt_pct(chg)} <span class="cc-sub">低 {_fmt_pct(card.get("low_pct"))} · {card.get("amount_yi") or 0:.1f}亿</span></div></div>'
                f'{_svg_intraday_and_kline(card, idx_min)}'
                f'<div class="cc-foot"><span>{_esc(card["board_tag"])} · 现价 {_fmt_num(card.get("close"), ".2f")}</span>'
                f'<span class="inv">失效：{_esc(card["invalidation"])}</span></div></div>'
            )
        return f'<div class="grid-2-tight">{"".join(cards_html)}</div>'

    # Slide 6: Scenarios + 3 watchpoints + counter evidence
    sc_cards = []
    for sc in plan.get("scenarios") or []:
        sc_cards.append(
            f'<div class="sc-card sc-{_esc(sc["key"]).lower()}">'
            f'<div class="sc-top"><strong>{_esc(sc["title"])}</strong><span class="sc-prob">{_esc(sc["prob"])}</span></div>'
            f'<div class="sc-row"><span>触发条件：</span>{_esc(sc["trigger"])}</div>'
            f'<div class="sc-row"><span>应对边界：</span>{_esc(sc["action"])}</div>'
            f'<div class="sc-row inv"><span>失效退出：</span>{_esc(sc["abandon"])}</div></div>'
        )
    watch_rows = []
    for w in plan.get("watch_items") or []:
        watch_rows.append(
            f'<tr><td><span class="tag">{_esc(w["role"])}</span></td>'
            f'<td><strong>{_esc(w["name"])}</strong><div class="sub">{_esc(w["metric"])}</div></td>'
            f'<td>{_esc(w["trigger"])}</td>'
            f'<td class="inv">{_esc(w["abandon"])}</td></tr>'
        )
    return (
        f'<div class="grid-3">{"".join(sc_cards)}</div>'
        f'<div class="panel" style="margin-top:12px"><h3>明日三大核心观察锚点与硬性失效线</h3>'
        f'<table class="tbl"><thead><tr><th>观察位置</th><th>代表标的</th><th>次日验证条件</th><th>客观失效边界</th></tr></thead>'
        f'<tbody>{"".join(watch_rows)}</tbody></table></div>'
        f'<div class="counter-box">{_esc(plan.get("counter_evidence"))} '
        f'<span class="disclaimer">｜以上完全基于客观收盘行情与公开披露生成，仅供复盘研究，不构成投资建议。</span></div>'
    )


def render_deduction_html(
    plan: Mapping[str, Any], *, slide_index: int | None = None, video_mode: bool = False
) -> str:
    """Render Option A standalone interactive HTML/SVG deck (or single 1920x1080 slide for Option C)."""
    slides = plan.get("slides") or []
    active = slide_index or 1
    slide_blocks = []
    nav_buttons = []
    radio_inputs = []
    slide_css_rules = []
    for s in slides:
        idx = int(s["index"])
        if slide_index is not None and idx != slide_index:
            continue
        is_active = " active" if idx == active else ""
        if not video_mode:
            checked = " checked" if idx == active else ""
            radio_inputs.append(f'<input class="deck-ctrl" type="radio" name="slide-nav" id="slide-nav-{idx}"{checked}>')
            nav_buttons.append(
                f'<label class="nav-btn" for="slide-nav-{idx}">{idx}. {_esc(s["tag"].split("·")[-1].strip())}</label>'
            )
            slide_css_rules.append(
                f'#slide-nav-{idx}:checked ~ .topbar label[for="slide-nav-{idx}"]{{background:#1d4ed8;border-color:#3b82f6;color:#fff}}'
                f'#slide-nav-{idx}:checked ~ .slide[data-idx="{idx}"]{{display:flex;flex-direction:column;margin-bottom:18px}}'
            )
        slide_blocks.append(
            f'<section class="slide{is_active if video_mode else ""}" data-idx="{idx}">'
            f'<header class="slide-head"><div><div class="slide-tag">{_esc(s["tag"])}</div>'
            f'<h1>{_esc(s["title"])}</h1><p class="slide-sub">{_esc(s["subtitle"])}</p></div>'
            f'<div class="meta-pill">{_esc(plan["trade_date"])} · ProBigA 客观复盘 · {idx}/{len(slides)}</div></header>'
            f'<div class="slide-body">{_render_slide_body(plan, idx)}</div>'
            f'<footer class="slide-foot"><span>{_esc(s["narration"][:118])}…</span><span>第 {idx} / {len(slides)} 页</span></footer>'
            f'</section>'
        )

    deck_controls = (
        ""
        if video_mode
        else '<input class="deck-ctrl" type="checkbox" id="mode-scroll">' + "".join(radio_inputs)
    )
    toolbar = (
        ""
        if video_mode
        else f'''
    <div class="topbar">
      <div class="brand">ProBigA · 客观演绎与思考 <span>{ _esc(plan["trade_date"]) }</span></div>
      <div class="nav-pills">{"".join(nav_buttons)}</div>
      <div class="mode-actions">
        <label class="mode-btn" for="mode-scroll"><span class="lbl-scroll">切换全览看板</span><span class="lbl-slide">切换幻灯片模式</span></label>
      </div>
    </div>'''
    )
    extra_css = (
        "body{width:1920px;height:1080px;overflow:hidden;padding:18px 32px 92px 32px;}"
        ".deck{height:100%}"
        ".slide{height:100%;display:flex;flex-direction:column;padding:22px 28px}"
        ".slide-body{flex:1;overflow:hidden;justify-content:space-between}"
        ".slide-foot{display:none!important}"
        "h1{font-size:30px}.slide-sub{font-size:14.5px}"
        ".panel h3{font-size:17px}.tbl{font-size:14.5px}.tbl th,.tbl td{padding:9px 9px}"
        ".mini-card .val,.kpi .val{font-size:25px}.sc-card{font-size:14px;padding:14px 16px}"
        if video_mode
        else (
            "body{padding:14px 24px 28px;max-width:1460px;margin:0 auto;}"
            ".deck-ctrl{position:absolute;opacity:0;pointer-events:none;width:0;height:0}"
            ".lbl-slide{display:none}"
            '#mode-scroll:checked ~ .slide{display:flex;flex-direction:column;margin-bottom:18px}'
            '#mode-scroll:checked ~ .topbar label[for="mode-scroll"]{background:#1d4ed8;border-color:#60a5fa;color:#fff}'
            '#mode-scroll:checked ~ .topbar label[for="mode-scroll"] .lbl-scroll{display:none}'
            '#mode-scroll:checked ~ .topbar label[for="mode-scroll"] .lbl-slide{display:inline}'
            + "".join(slide_css_rules)
        )
    )

    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{_esc(plan["trade_date"])} A股客观演绎与思考 · ProBigA</title>
<style>
  *{{box-sizing:border-box;margin:0;padding:0}}
  body{{background:#070d1a;color:#e2e8f0;font-family:"Microsoft YaHei","PingFang SC",system-ui,-apple-system,sans-serif;-webkit-font-smoothing:antialiased}}
  .topbar{{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;margin-bottom:14px;padding:10px 16px;background:#0f172a;border:1px solid #1e293b;border-radius:12px}}
  .brand{{font-size:17px;font-weight:800;color:#f8fafc}}.brand span{{color:#38bdf8;margin-left:6px}}
  .nav-pills{{display:flex;gap:6px;flex-wrap:wrap}}
  .nav-btn,.mode-btn{{display:inline-flex;align-items:center;user-select:none;background:#1e293b;color:#cbd5e1;border:1px solid #334155;border-radius:8px;padding:6px 11px;font-size:12px;cursor:pointer;font-weight:600}}
  .nav-btn.active{{background:#1d4ed8;border-color:#3b82f6;color:#fff}}
  .mode-btn{{background:#0f766e;border-color:#14b8a6;color:#ecfeff}}
  .slide{{display:none;background:linear-gradient(180deg,#0b1326 0%,#080f1e 100%);border:1px solid #1e293b;border-radius:16px;padding:22px 26px}}
  .slide.active,body.scroll-mode .slide{{display:flex;flex-direction:column;margin-bottom:18px}}
  .slide-head{{display:flex;justify-content:space-between;align-items:flex-start;gap:16px;border-bottom:1px solid #1e293b;padding-bottom:12px;margin-bottom:14px}}
  .slide-tag{{font-size:13px;font-weight:800;color:#38bdf8;letter-spacing:.5px;margin-bottom:4px}}
  h1{{font-size:26px;font-weight:800;color:#f8fafc;line-height:1.25}}
  .slide-sub{{font-size:13px;color:#94a3b8;margin-top:4px}}
  .meta-pill{{padding:6px 12px;border-radius:999px;background:#172554;border:1px solid #1d4ed8;color:#bfdbfe;font-size:12px;font-weight:700;white-space:nowrap}}
  .slide-body{{display:flex;flex-direction:column;gap:12px}}
  .grid-5{{display:grid;grid-template-columns:repeat(5,1fr);gap:10px}}
  .grid-3{{display:grid;grid-template-columns:repeat(3,1fr);gap:12px}}
  .grid-2{{display:grid;grid-template-columns:1fr 1fr;gap:14px}}
  .grid-2-wide{{display:grid;grid-template-columns:1.15fr .85fr;gap:14px}}
  .grid-2-tight{{display:grid;grid-template-columns:1fr 1fr;gap:12px}}
  .mini-card,.kpi{{background:#0f172a;border:1px solid #1e293b;border-radius:10px;padding:10px 14px}}
  .mini-card .lbl,.kpi .lbl,.prev-box .lbl{{font-size:12px;color:#94a3b8;font-weight:600}}
  .mini-card .val,.kpi .val{{font-size:22px;font-weight:800;margin-top:2px}}
  .mini-card .sub{{font-size:12px;color:#cbd5e1;margin-top:2px}}
  .panel{{background:#0f172a;border:1px solid #1e293b;border-radius:12px;padding:14px 16px}}
  .panel h3{{font-size:15px;font-weight:700;color:#f1f5f9;margin-bottom:10px}}
  .big-stat{{font-size:26px;font-weight:900;color:#f8fafc;margin-bottom:6px;display:flex;align-items:center;gap:10px}}
  .badge{{font-size:12px;padding:4px 9px;border-radius:999px;background:#1e293b;color:#93c5fd;font-weight:700}}
  .kpi-grid{{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-bottom:10px}}
  .sub-note{{font-size:13px;color:#cbd5e1;background:#111c33;border-radius:8px;padding:8px 11px;margin-top:6px}}
  .factors-box{{display:flex;flex-direction:column;gap:8px;margin-top:10px}}
  .factor-row{{display:grid;grid-template-columns:72px 1fr 66px;align-items:center;gap:10px;font-size:13px}}
  .factor-track{{height:10px;background:#1e293b;border-radius:999px;overflow:hidden}}
  .factor-fill{{height:100%;border-radius:999px}}
  .chart-svg{{width:100%;height:auto;display:block}}
  .tbl{{width:100%;border-collapse:collapse;font-size:13px}}
  .tbl th{{text-align:left;color:#94a3b8;font-weight:700;padding:7px 8px;border-bottom:1px solid #334155}}
  .tbl td{{padding:7px 8px;border-bottom:1px solid #1e293b;color:#e2e8f0;vertical-align:middle}}
  .code{{font-size:11px;color:#64748b;margin-left:4px}}
  .tag{{display:inline-block;padding:2px 7px;border-radius:6px;background:#1e293b;color:#38bdf8;font-size:11px;font-weight:700}}
  .inv{{color:#fbbf24;font-size:12px}}
  .up{{color:#f87171}}.dn{{color:#34d399}}.neu{{color:#cbd5e1}}
  .chips{{display:flex;flex-wrap:wrap;gap:6px;margin-top:6px}}
  .chip{{font-size:11.5px;padding:4px 8px;border-radius:7px;background:#111c33;border:1px solid #1e293b}}
  .prev-box{{margin-top:10px;padding-top:8px;border-top:1px dashed #334155}}
  .warn-box{{margin-top:12px;padding:10px 12px;border-radius:9px;background:#2b1215;border:1px solid #7f1d1d;color:#fecaca;font-size:12.5px;line-height:1.55}}
  .chart-card{{background:#0f172a;border:1px solid #1e293b;border-radius:12px;padding:10px 12px}}
  .cc-head{{display:flex;justify-content:space-between;align-items:center;margin-bottom:6px;font-size:14px}}
  .cc-pct{{font-size:17px;font-weight:800}}.cc-sub{{font-size:11.5px;color:#94a3b8;font-weight:500;margin-left:6px}}
  .cc-foot{{display:flex;justify-content:space-between;font-size:12px;color:#94a3b8;margin-top:6px}}
  .sc-card{{background:#0f172a;border:1px solid #1e293b;border-top:4px solid #38bdf8;border-radius:12px;padding:12px 14px;display:flex;flex-direction:column;gap:7px;font-size:12.5px;line-height:1.5}}
  .sc-continuation{{border-top-color:#ef4444}}.sc-divergence{{border-top-color:#f59e0b}}.sc-retreat{{border-top-color:#10b981}}
  .sc-top{{display:flex;justify-content:space-between;align-items:center;font-size:14px;color:#f8fafc}}
  .sc-prob{{font-size:18px;font-weight:900;color:#38bdf8}}
  .sc-row span{{color:#94a3b8;font-weight:700}}
  .counter-box{{margin-top:10px;padding:11px 14px;border-radius:10px;background:#172554;border:1px solid #1d4ed8;color:#dbeafe;font-size:13px;line-height:1.6}}
  .disclaimer{{color:#93c5fd;font-size:12px}}
  .slide-foot{{display:flex;justify-content:space-between;gap:12px;margin-top:14px;padding-top:10px;border-top:1px solid #1e293b;font-size:12px;color:#94a3b8}}
  .empty-box{{padding:32px;text-align:center;color:#64748b}}
  @media(max-width:960px){{.grid-5,.grid-3,.grid-2,.grid-2-wide,.grid-2-tight{{grid-template-columns:1fr}}}}
  {extra_css}
</style>
</head>
<body>
<div class="deck">
{deck_controls}
{toolbar}
{"".join(slide_blocks)}
</div>
</body>
</html>"""


def _resolve_ffmpeg() -> str:
    env_path = os.environ.get("PROBIGA_FFMPEG_PATH", "").strip()
    if env_path and Path(env_path).is_file():
        return env_path
    found = shutil.which("ffmpeg")
    if found:
        return found
    try:
        import imageio_ffmpeg

        exe = imageio_ffmpeg.get_ffmpeg_exe()
        if exe and Path(exe).is_file():
            return exe
    except ImportError:
        pass
    static_candidates: list[Path] = [
        Path(os.environ.get("LOCALAPPDATA", "") or (Path.home() / "AppData" / "Local")) / "ProBigA" / "bin" / "ffmpeg.exe",
        Path(r"C:\ProgramData\ProBigA\bin\ffmpeg.exe"),
    ]
    bundled_dir = ROOT_DIR / ".venv" / "Lib" / "site-packages" / "imageio_ffmpeg" / "binaries"
    if bundled_dir.is_dir():
        static_candidates.extend(sorted(bundled_dir.glob("ffmpeg-*.exe")))
    for cand in static_candidates:
        if cand.is_file():
            return str(cand)
    raise RuntimeError("VIDEO_DEPENDENCY_MISSING: ffmpeg / imageio-ffmpeg is required")


def ffmpeg_available() -> bool:
    """Return True only when an executable ffmpeg binary is available on this host."""
    try:
        return bool(_resolve_ffmpeg())
    except RuntimeError:
        return False


def _resolve_edge_browser() -> str | None:
    for cand in (
        shutil.which("msedge"),
        shutil.which("chrome"),
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    ):
        if cand and Path(cand).is_file():
            return cand
    return None


def _probe_audio_duration(ffmpeg_exe: str, audio_path: Path) -> float:
    if audio_path.suffix.lower() == ".wav":
        with wave.open(str(audio_path), "rb") as wf:
            return wf.getnframes() / float(wf.getframerate())
    proc = subprocess.run(
        [ffmpeg_exe, "-i", str(audio_path)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="ignore",
        check=False,
    )
    match = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", proc.stderr or "")
    if not match:
        raise RuntimeError(f"AUDIO_PROBE_FAILED: {audio_path.name}")
    hh, mm, ss = int(match.group(1)), int(match.group(2)), float(match.group(3))
    return hh * 3600 + mm * 60 + ss


def _split_captions(text_val: str, max_chars: int = 24) -> list[str]:
    sentences = [s.strip() for s in re.split(r"(?<=[。！？；])", text_val) if s.strip()]
    chunks: list[str] = []
    for sent in sentences:
        if len(sent) <= max_chars:
            chunks.append(sent)
            continue
        sub_parts = [p.strip() for p in re.split(r"(?<=[，、：])", sent) if p.strip()]
        buf = ""
        for part in sub_parts:
            if len(buf) + len(part) <= max_chars:
                buf += part
            else:
                if buf:
                    chunks.append(buf)
                while len(part) > max_chars:
                    chunks.append(part[:max_chars])
                    part = part[max_chars:]
                buf = part
        if buf:
            chunks.append(buf)
    return chunks or [text_val[:max_chars]]


def _srt_ts(seconds: float) -> str:
    ms_total = max(0, int(round(seconds * 1000)))
    hh, rem = divmod(ms_total, 3600_000)
    mm, rem = divmod(rem, 60_000)
    ss, ms = divmod(rem, 1000)
    return f"{hh:02d}:{mm:02d}:{ss:02d},{ms:03d}"


def _ass_ts(seconds: float) -> str:
    cs_total = max(0, int(round(seconds * 100)))
    hh, rem = divmod(cs_total, 360_000)
    mm, rem = divmod(rem, 6_000)
    ss, cs = divmod(rem, 100)
    return f"{hh}:{mm:02d}:{ss:02d}.{cs:02d}"


def build_subtitle_files(
    timed_segments: list[tuple[str, float, float]], srt_path: Path, ass_path: Path
) -> None:
    """Build synchronized SRT and styled ASS subtitle files for burned-in MP4 rendering."""
    srt_lines: list[str] = []
    ass_events: list[str] = []
    cue_idx = 1
    for text_val, start_sec, end_sec in timed_segments:
        chunks = _split_captions(text_val, max_chars=28)
        total_chars = max(1, sum(len(c) for c in chunks))
        dur = max(0.5, end_sec - start_sec)
        cursor = start_sec
        for chunk in chunks:
            seg_dur = dur * (len(chunk) / total_chars)
            nxt = min(end_sec, cursor + seg_dur)
            srt_lines.extend([str(cue_idx), f"{_srt_ts(cursor)} --> {_srt_ts(nxt)}", chunk, ""])
            ass_events.append(
                f"Dialogue: 0,{_ass_ts(cursor)},{_ass_ts(nxt)},Default,,0,0,0,,{chunk}"
            )
            cursor = nxt
            cue_idx += 1

    srt_path.write_text("\n".join(srt_lines), encoding="utf-8")
    ass_header = "\n".join(
        [
            "[Script Info]",
            "ScriptType: v4.00+",
            "PlayResX: 1920",
            "PlayResY: 1080",
            "",
            "[V4+ Styles]",
            "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding",
            "Style: Default,Microsoft YaHei,36,&H00FFFFFF,&H0000FFFF,&H00101828,&HA0000000,-1,0,0,0,100,100,0,0,4,1.5,0,2,80,80,26,1",
            "",
            "[Events]",
            "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text",
        ]
    )
    ass_path.write_text(ass_header + "\n" + "\n".join(ass_events) + "\n", encoding="utf-8")


def _synthesize_slide_audio(
    text_val: str, out_base: Path, *, voice: str = "zh-CN-YunxiNeural", rate: str = "+18%"
) -> Path:
    """Synthesize speech with optional Gemini 3.8 TTS, falling back to edge-tts and SAPI5."""
    from server.common.gemini_api import synthesize_slide_audio_with_fallback

    prefer_gemini = os.environ.get("PROBIGA_DEDUCTION_GEMINI_TTS", "").strip() == "1"
    return synthesize_slide_audio_with_fallback(
        text_val,
        out_base,
        prefer_gemini=prefer_gemini,
        gemini_style="calm and clear financial news anchor",
        edge_voice=voice,
        rate=rate,
    )


def _render_slide_png(
    plan: Mapping[str, Any], slide_idx: int, html_path: Path, png_path: Path, browser_exe: str | None
) -> None:
    html_text = render_deduction_html(plan, slide_index=slide_idx, video_mode=True)
    html_path.write_text(html_text, encoding="utf-8")
    if browser_exe:
        subprocess.run(
            [
                browser_exe,
                "--headless",
                "--disable-gpu",
                "--hide-scrollbars",
                "--window-size=1920,1080",
                "--virtual-time-budget=800",
                f"--screenshot={png_path.resolve()}",
                html_path.resolve().as_uri(),
            ],
            capture_output=True,
            check=True,
            timeout=30,
        )
        if png_path.is_file() and png_path.stat().st_size > 5000:
            return

    # Deterministic Pillow fallback if headless browser is unavailable
    from PIL import Image, ImageDraw, ImageFont

    img = Image.new("RGB", (1920, 1080), (11, 19, 38))
    draw = ImageDraw.Draw(img)
    slide = next(s for s in plan["slides"] if int(s["index"]) == slide_idx)
    font_path = next(
        (
            cand
            for cand in (
                r"C:\Windows\Fonts\msyh.ttc",
                r"C:\Windows\Fonts\simhei.ttf",
                "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
                "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
            )
            if Path(cand).is_file()
        ),
        "",
    )
    font_big = ImageFont.truetype(font_path, 42) if font_path else ImageFont.load_default()
    font_sm = ImageFont.truetype(font_path, 26) if font_path else ImageFont.load_default()
    draw.text((80, 70), str(slide["tag"]), fill=(56, 189, 248), font=font_sm)
    draw.text((80, 120), str(slide["title"]), fill=(248, 250, 252), font=font_big)
    draw.text((80, 190), str(slide["subtitle"]), fill=(148, 163, 184), font=font_sm)
    y_cursor = 270
    for bullet in (slide.get("bullets") or [])[:5]:
        draw.text((90, y_cursor), f"• {bullet}", fill=(226, 232, 240), font=font_sm)
        y_cursor += 54
    narration = str(slide.get("narration") or "")[:120]
    if narration:
        draw.text((90, 880), narration, fill=(148, 163, 184), font=font_sm)
    img.save(png_path)


def render_deduction_video(
    plan: Mapping[str, Any],
    output_dir: Path,
    *,
    voice: str = "zh-CN-YunxiNeural",
    rate: str = "+18%",
) -> dict[str, Any]:
    """Render Option A HTML + Option C MP4 video with synced audio and burned-in subtitles."""
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    work = out / "_assets"
    work.mkdir(parents=True, exist_ok=True)

    trade_date = str(plan["trade_date"])
    html_out = out / f"deduction_{trade_date}.html"
    script_out = out / f"deduction_{trade_date}_script.json"
    srt_out = out / f"deduction_{trade_date}.srt"
    ass_out = work / "subtitles.ass"
    mp4_out = out / f"deduction_{trade_date}.mp4"

    html_out.write_text(render_deduction_html(plan), encoding="utf-8")
    script_out.write_text(json.dumps(plan, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    ffmpeg_exe = _resolve_ffmpeg()
    browser_exe = _resolve_edge_browser()

    slides = plan.get("slides") or []
    slide_items: list[dict[str, Any]] = []
    timed_segments: list[tuple[str, float, float]] = []
    cursor_sec = 0.0
    pause_pad = 0.35

    for slide in slides:
        idx = int(slide["index"])
        slide_html = work / f"slide_{idx}.html"
        slide_png = work / f"slide_{idx}.png"
        _render_slide_png(plan, idx, slide_html, slide_png, browser_exe)

        raw_audio = _synthesize_slide_audio(
            str(slide["narration"]), work / f"audio_{idx}", voice=voice, rate=rate
        )
        raw_dur = _probe_audio_duration(ffmpeg_exe, raw_audio)
        padded_wav = work / f"audio_{idx}_padded.wav"
        # Normalize each audio clip to stereo 44.1kHz WAV + 0.35s trailing pause for crisp sync
        subprocess.run(
            [
                ffmpeg_exe,
                "-y",
                "-i",
                str(raw_audio),
                "-af",
                f"apad=pad_dur={pause_pad}",
                "-t",
                f"{raw_dur + pause_pad:.3f}",
                "-ar",
                "44100",
                "-ac",
                "2",
                str(padded_wav),
            ],
            capture_output=True,
            check=True,
        )
        seg_dur = _probe_audio_duration(ffmpeg_exe, padded_wav)
        timed_segments.append((str(slide["narration"]), cursor_sec, cursor_sec + raw_dur))
        slide_items.append({"index": idx, "png": slide_png, "wav": padded_wav, "duration": seg_dur})
        cursor_sec += seg_dur

    build_subtitle_files(timed_segments, srt_out, ass_out)

    # Concatenate WAV clips deterministically
    audio_concat = work / "audios.txt"
    audio_concat.write_text(
        "\n".join(f"file '{item['wav'].name}'" for item in slide_items) + "\n",
        encoding="utf-8",
    )
    merged_wav = work / "merged.wav"
    subprocess.run(
        [ffmpeg_exe, "-y", "-f", "concat", "-safe", "0", "-i", "audios.txt", "-c", "copy", "merged.wav"],
        cwd=str(work),
        capture_output=True,
        check=True,
    )

    # Video concat demuxer input
    vid_lines = []
    for item in slide_items:
        vid_lines.append(f"file '{item['png'].name}'")
        vid_lines.append(f"duration {item['duration']:.3f}")
    vid_lines.append(f"file '{slide_items[-1]['png'].name}'")
    (work / "images.txt").write_text("\n".join(vid_lines) + "\n", encoding="utf-8")

    subprocess.run(
        [
            ffmpeg_exe,
            "-y",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            "images.txt",
            "-i",
            merged_wav.name,
            "-vf",
            "fps=25,scale=1920:1080:flags=lanczos,ass=subtitles.ass,format=yuv420p",
            "-c:v",
            "libx264",
            "-preset",
            "veryfast",
            "-tune",
            "stillimage",
            "-crf",
            "20",
            "-c:a",
            "aac",
            "-b:a",
            "192k",
            "-t",
            f"{cursor_sec:.3f}",
            "-movflags",
            "+faststart",
            str(mp4_out.resolve()),
        ],
        cwd=str(work),
        capture_output=True,
        check=True,
    )

    mp4_bytes = mp4_out.stat().st_size if mp4_out.is_file() else 0
    mp4_sha = sha256_file(mp4_out) if mp4_bytes > 0 else ""
    src_sha = plan_source_digest(plan)
    duration_sec = round(cursor_sec, 2)
    write_deduction_meta(
        out,
        {
            "trade_date": trade_date,
            "title": str(plan.get("title") or f"{trade_date} 客观复盘演绎"),
            "status": "ready" if mp4_bytes > 0 else "failed",
            "duration_seconds": duration_sec,
            "slide_count": len(slide_items),
            "mp4_bytes": mp4_bytes,
            "video_sha256": mp4_sha,
            "source_sha256": src_sha,
            "voice": voice,
            "rate": rate,
            "generator_host": socket.gethostname(),
            "video_generated_at": datetime.now(CHINA_TZ).isoformat(timespec="seconds"),
            "html_cached": True,
        },
    )
    prune_old_deduction_videos()
    return {
        "trade_date": trade_date,
        "duration_seconds": duration_sec,
        "slide_count": len(slide_items),
        "html_path": str(html_out),
        "mp4_path": str(mp4_out),
        "srt_path": str(srt_out),
        "script_path": str(script_out),
        "mp4_bytes": mp4_bytes,
        "video_sha256": mp4_sha,
        "source_sha256": src_sha,
    }


def _wait_for_ready_digest(engine: Any, target_date: str, timeout_sec: int) -> None:
    if timeout_sec <= 0:
        return
    from sqlalchemy import text as sql_text

    deadline = time.monotonic() + float(timeout_sec)
    while True:
        with engine.connect() as conn:
            status = conn.execute(
                sql_text(
                    "SELECT publish_status FROM st_quant_review_digest "
                    "WHERE review_date=:d AND adjust_type=0 LIMIT 1"
                ),
                {"d": target_date},
            ).scalar()
        if str(status or "").lower() == "ready" or time.monotonic() >= deadline:
            return
        time.sleep(min(15.0, max(1.0, deadline - time.monotonic())))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ProBigA 客观复盘演绎看板(A)与视频(C)生成器")
    parser.add_argument("date", nargs="?", default="", help="目标闭市交易日 YYYY-MM-DD（默认最新）")
    parser.add_argument("--today", action="store_true", help="使用权威最近闭市交易日")
    parser.add_argument("--out-dir", default="", help="输出目录，默认 runtime deduction_studio/<date>")
    parser.add_argument("--html-only", action="store_true", help="仅生成方案A交互式HTML，不合成视频")
    parser.add_argument("--voice", default="zh-CN-YunxiNeural", help="edge-tts 配音角色")
    parser.add_argument("--rate", default="+18%", help="配音语速，例如 +18%%")
    parser.add_argument("--wait-for-review-sec", type=int, default=0, help="若量化复盘未就绪则轮询等待秒数")
    parser.add_argument("--skip-if-unchanged", action="store_true", help="源数据摘要未变化且本地视频就绪时跳过重编")
    parser.add_argument("--force", action="store_true", help="强制重新生成并覆盖同日视频")
    parser.add_argument("--upload", action="store_true", help="生成后使用签名分片协议同步到在线服务器")
    parser.add_argument("--upload-url", default="", help="在线服务器地址（默认 PROBIGA_DEDUCTION_UPLOAD_URL 或 http://127.0.0.1:18000）")
    parser.add_argument("--json", action="store_true", help="输出结构化执行回执 JSON")
    args = parser.parse_args(argv)

    engine = get_deduction_engine()
    requested = None if (args.today or not args.date) else args.date
    target_date, _, _ = resolve_deduction_target_date(engine, requested, allow_fallback=False)
    _wait_for_ready_digest(engine, target_date, int(args.wait_for_review_sec or 0))

    data = collect_deduction_data(engine, target_date)
    plan = build_deduction_plan(data)
    out_dir = Path(args.out_dir) if args.out_dir else deduction_day_dir(plan["trade_date"], create=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    if args.html_only:
        html_text = render_deduction_html(plan)
        html_path = out_dir / f"deduction_{plan['trade_date']}.html"
        html_path.write_text(html_text, encoding="utf-8")
        if not args.out_dir:
            save_html_artifact_cache(plan, html_text)
        print(json.dumps({"status": "html_only", "trade_date": plan["trade_date"], "html_path": str(html_path)}, ensure_ascii=False))
        return 0

    src_sha = plan_source_digest(plan)
    mp4_existing = out_dir / f"deduction_{plan['trade_date']}.mp4"
    meta_existing = read_deduction_meta(out_dir)
    if (
        args.skip_if_unchanged
        and not args.force
        and mp4_existing.is_file()
        and mp4_existing.stat().st_size >= 1024
        and meta_existing.get("source_sha256") == src_sha
        and meta_existing.get("voice") == args.voice
    ):
        # Upgrade any legacy script-bearing HTML in place so CSP/ingest accepts it without re-encoding MP4.
        html_existing = out_dir / f"deduction_{plan['trade_date']}.html"
        if not html_existing.is_file() or ACTIVE_HTML_RE.search(html_existing.read_text(encoding="utf-8")):
            html_existing.write_text(render_deduction_html(plan), encoding="utf-8")
        receipt = {
            "status": "skipped_unchanged",
            "trade_date": plan["trade_date"],
            "mp4_path": str(mp4_existing),
            "mp4_bytes": int(mp4_existing.stat().st_size),
            "duration_seconds": meta_existing.get("duration_seconds"),
            "video_sha256": meta_existing.get("video_sha256") or sha256_file(mp4_existing),
            "source_sha256": src_sha,
        }
    else:
        receipt = render_deduction_video(plan, out_dir, voice=args.voice, rate=args.rate)
        receipt["status"] = "ready"

    if args.upload:
        from server.common.config import get_ai_bridge_config

        server_url = (
            args.upload_url
            or os.environ.get("PROBIGA_DEDUCTION_UPLOAD_URL", "").strip()
            or "http://127.0.0.1:18000"
        )
        secret = str(get_ai_bridge_config().get("token") or "")
        receipt["upload"] = upload_deduction_artifacts(
            out_dir,
            plan["trade_date"],
            server_url=server_url,
            secret=secret,
        )

    print(json.dumps(receipt, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
