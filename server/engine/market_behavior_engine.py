"""Five-Dimension Market Behavior & Capital Context Engine (P0-2 + P1 + P2 + P3).

Read-only market context, empirical funding calendar, capacity tiers, objective
capital game-theory indicators, board-matched 10d/30d severe regulatory anomaly
redlines, and profit-effect style migration.

Design invariants:
- Strictly point-in-time causal: every query is bounded by ``trade_date <= td``.
- Never fabricates or zero-fills missing feeds (e.g. empty margin / lifting tables).
- Separates in-sample (2020-2024, 1,211d) vs out-of-sample (2025-2026, 485d) stats.
- Read-only context: never alters Plan B / verified_strategy order sizing or signals.
"""
from __future__ import annotations

import math
from collections import OrderedDict
from datetime import date, datetime, timedelta
from threading import Lock
from time import monotonic
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

CN_TZ = ZoneInfo("Asia/Shanghai")

# Exact institutional labels verified from production st_a_list_info (excludes brokerage branches)
EXACT_INST_SEAT_LABELS = frozenset({"机构专用", "机构", "机构投资者"})

# Core broad-market ETFs tracked for secondary-market volume anomalies (NOT share subscription attribution)
CORE_BROAD_ETFS: tuple[tuple[str, str], ...] = (
    ("510300", "沪深300ETF"),
    ("510500", "中证500ETF"),
    ("512100", "中证1000ETF"),
    ("159915", "创业板ETF"),
)

# ---------------------------------------------------------------------------
# Verified 7-Year Empirical Benchmark Priors (2020-01-03 ~ 2026-12-31, 1,696d)
# Computed directly from production MySQL sm_stock_kline + si_trade_calendar:
#   IS:  2020-01-03 ~ 2024-12-31 (1,211 trading days)
#   OOS: 2025-01-02 ~ 2026-12-31 (485 trading days)
# Executable style returns are T+1 open -> T+3 close (gross, pre-fees).
# ---------------------------------------------------------------------------
EMPIRICAL_7Y_META: dict[str, Any] = {
    "start": "2020-01-03",
    "end": "2026-12-31",
    "total_days": 1696,
    "is_days": 1211,
    "oos_days": 485,
    "return_basis": "次日开盘买→T+3收盘卖（不含手续费与滑点）",
}

EMPIRICAL_7Y_CALENDAR: dict[str, dict[str, Any]] = {
    "pre_spring_festival_t5": {
        "label": "春节前 T-5",
        "all": {"n": 7, "amt_vs_20d_pct": -10.3, "up_pct_med": 37.3, "pos_day_rate": 28.6},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": -10.3, "up_pct_med": 33.3, "pos_day_rate": 20.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": -12.6, "up_pct_med": 60.9, "pos_day_rate": 50.0},
    },
    "pre_spring_festival_t3": {
        "label": "春节前 T-3",
        "all": {"n": 7, "amt_vs_20d_pct": -10.5, "up_pct_med": 49.1, "pos_day_rate": 42.9},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": -10.5, "up_pct_med": 60.4, "pos_day_rate": 60.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": -8.4, "up_pct_med": 40.7, "pos_day_rate": 0.0},
    },
    "pre_spring_festival_t2": {
        "label": "春节前 T-2",
        "all": {"n": 7, "amt_vs_20d_pct": -3.5, "up_pct_med": 45.9, "pos_day_rate": 42.9},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": -3.5, "up_pct_med": 45.9, "pos_day_rate": 40.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": -9.7, "up_pct_med": 56.3, "pos_day_rate": 50.0},
    },
    "pre_spring_festival_t1": {
        "label": "春节前最后1日",
        "all": {"n": 7, "amt_vs_20d_pct": -8.4, "up_pct_med": 60.6, "pos_day_rate": 57.1},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": 4.5, "up_pct_med": 71.2, "pos_day_rate": 80.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": -16.3, "up_pct_med": 31.2, "pos_day_rate": 0.0},
    },
    "post_spring_festival_t1": {
        "label": "春节后首日",
        "all": {"n": 7, "amt_vs_20d_pct": 7.2, "up_pct_med": 75.2, "pos_day_rate": 85.7},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": 11.8, "up_pct_med": 75.4, "pos_day_rate": 80.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": -3.4, "up_pct_med": 68.7, "pos_day_rate": 100.0},
    },
    "post_spring_festival_t2": {
        "label": "春节后第2日",
        "all": {"n": 7, "amt_vs_20d_pct": 7.5, "up_pct_med": 68.3, "pos_day_rate": 85.7},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": 7.5, "up_pct_med": 65.5, "pos_day_rate": 80.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": 12.5, "up_pct_med": 78.5, "pos_day_rate": 100.0},
    },
    "post_spring_festival_t3": {
        "label": "春节后第3日",
        "all": {"n": 7, "amt_vs_20d_pct": 26.1, "up_pct_med": 76.3, "pos_day_rate": 85.7},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": 26.1, "up_pct_med": 78.1, "pos_day_rate": 100.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": 31.3, "up_pct_med": 61.3, "pos_day_rate": 50.0},
    },
    "pre_national_day_t3": {
        "label": "国庆前 T-3",
        "all": {"n": 7, "amt_vs_20d_pct": -12.2, "up_pct_med": 29.5, "pos_day_rate": 28.6},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": -15.0, "up_pct_med": 29.5, "pos_day_rate": 40.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": -11.1, "up_pct_med": 24.9, "pos_day_rate": 0.0},
    },
    "pre_national_day_t2": {
        "label": "国庆前 T-2",
        "all": {"n": 7, "amt_vs_20d_pct": -17.1, "up_pct_med": 62.6, "pos_day_rate": 71.4},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": -17.1, "up_pct_med": 56.4, "pos_day_rate": 60.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": -17.6, "up_pct_med": 64.4, "pos_day_rate": 100.0},
    },
    "pre_national_day_t1": {
        "label": "国庆前最后1日",
        "all": {"n": 7, "amt_vs_20d_pct": -21.6, "up_pct_med": 49.3, "pos_day_rate": 42.9},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": -23.5, "up_pct_med": 71.4, "pos_day_rate": 60.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": -15.1, "up_pct_med": 47.2, "pos_day_rate": 0.0},
    },
    "post_national_day_t1": {
        "label": "国庆后首日",
        "all": {"n": 7, "amt_vs_20d_pct": -4.8, "up_pct_med": 58.2, "pos_day_rate": 57.1},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": -4.8, "up_pct_med": 76.3, "pos_day_rate": 60.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": 3.1, "up_pct_med": 44.8, "pos_day_rate": 50.0},
    },
    "post_national_day_t2": {
        "label": "国庆后第2日",
        "all": {"n": 7, "amt_vs_20d_pct": 6.4, "up_pct_med": 50.2, "pos_day_rate": 57.1},
        "is_20_24": {"n": 5, "amt_vs_20d_pct": 7.7, "up_pct_med": 45.0, "pos_day_rate": 40.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": 6.0, "up_pct_med": 53.8, "pos_day_rate": 100.0},
    },
    "pre_new_year_t2": {
        "label": "元旦前 T-2",
        "all": {"n": 6, "amt_vs_20d_pct": -2.3, "up_pct_med": 41.5, "pos_day_rate": 33.3},
        "is_20_24": {"n": 4, "amt_vs_20d_pct": -2.3, "up_pct_med": 56.7, "pos_day_rate": 50.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": 1.0, "up_pct_med": 29.3, "pos_day_rate": 0.0},
    },
    "pre_new_year_t1": {
        "label": "元旦前最后1日",
        "all": {"n": 6, "amt_vs_20d_pct": 1.4, "up_pct_med": 71.5, "pos_day_rate": 83.3},
        "is_20_24": {"n": 4, "amt_vs_20d_pct": 1.4, "up_pct_med": 71.5, "pos_day_rate": 100.0},
        "oos_25_26": {"n": 2, "amt_vs_20d_pct": 0.6, "up_pct_med": 65.3, "pos_day_rate": 50.0},
    },
    "post_new_year_t1": {
        "label": "元旦后首日",
        "all": {"n": 5, "amt_vs_20d_pct": 13.7, "up_pct_med": 71.3, "pos_day_rate": 100.0},
        "is_20_24": {"n": 4, "amt_vs_20d_pct": 8.6, "up_pct_med": 70.3, "pos_day_rate": 100.0},
        "oos_25_26": {"n": 1, "amt_vs_20d_pct": 35.2, "up_pct_med": 76.5, "pos_day_rate": 100.0},
    },
    "pre_major_holiday_3d": {
        "label": "长假前3日（兑现缩量窗口）",
        "all": {"n": 60, "amt_vs_20d_pct": -10.5, "up_pct_med": 50.0, "pos_day_rate": 50.0},
        "is_20_24": {"n": 42, "amt_vs_20d_pct": -11.0, "up_pct_med": 60.0, "pos_day_rate": 59.5},
        "oos_25_26": {"n": 18, "amt_vs_20d_pct": -10.2, "up_pct_med": 40.9, "pos_day_rate": 27.8},
    },
    "post_major_holiday_3d": {
        "label": "长假后3日（资金回流窗口）",
        "all": {"n": 57, "amt_vs_20d_pct": 7.5, "up_pct_med": 61.4, "pos_day_rate": 64.9},
        "is_20_24": {"n": 42, "amt_vs_20d_pct": 9.7, "up_pct_med": 61.8, "pos_day_rate": 64.3},
        "oos_25_26": {"n": 15, "amt_vs_20d_pct": 6.4, "up_pct_med": 58.2, "pos_day_rate": 66.7},
    },
    "month_end_1": {
        "label": "月末最后1日",
        "all": {"n": 84, "amt_vs_20d_pct": 1.3, "up_pct_med": 57.2, "pos_day_rate": 56.0},
        "is_20_24": {"n": 60, "amt_vs_20d_pct": 2.5, "up_pct_med": 59.1, "pos_day_rate": 60.0},
        "oos_25_26": {"n": 24, "amt_vs_20d_pct": -1.8, "up_pct_med": 47.5, "pos_day_rate": 45.8},
    },
    "month_end_2": {
        "label": "月末倒数第2日",
        "all": {"n": 84, "amt_vs_20d_pct": -2.3, "up_pct_med": 46.1, "pos_day_rate": 42.9},
        "is_20_24": {"n": 60, "amt_vs_20d_pct": -3.2, "up_pct_med": 44.1, "pos_day_rate": 38.3},
        "oos_25_26": {"n": 24, "amt_vs_20d_pct": 0.4, "up_pct_med": 52.9, "pos_day_rate": 54.2},
    },
    "month_start_1": {
        "label": "月初首日",
        "all": {"n": 83, "amt_vs_20d_pct": 3.4, "up_pct_med": 61.3, "pos_day_rate": 71.1},
        "is_20_24": {"n": 59, "amt_vs_20d_pct": 3.5, "up_pct_med": 61.1, "pos_day_rate": 69.5},
        "oos_25_26": {"n": 24, "amt_vs_20d_pct": -1.4, "up_pct_med": 61.8, "pos_day_rate": 75.0},
    },
    "quarter_end_3d": {
        "label": "季末最后3日（资金考核期）",
        "all": {"n": 84, "amt_vs_20d_pct": -9.4, "up_pct_med": 47.7, "pos_day_rate": 47.6},
        "is_20_24": {"n": 60, "amt_vs_20d_pct": -8.4, "up_pct_med": 51.7, "pos_day_rate": 51.7},
        "oos_25_26": {"n": 24, "amt_vs_20d_pct": -10.2, "up_pct_med": 45.3, "pos_day_rate": 37.5},
    },
    "year_end_3d": {
        "label": "年末最后3日",
        "all": {"n": 21, "amt_vs_20d_pct": -9.8, "up_pct_med": 50.5, "pos_day_rate": 52.4},
        "is_20_24": {"n": 15, "amt_vs_20d_pct": -11.9, "up_pct_med": 59.5, "pos_day_rate": 60.0},
        "oos_25_26": {"n": 6, "amt_vs_20d_pct": 0.6, "up_pct_med": 41.8, "pos_day_rate": 33.3},
    },
    "earnings_window": {
        "label": "业绩预告/年报雷区（1月/4月下半月）",
        "all": {"n": 150, "amt_vs_20d_pct": 0.1, "up_pct_med": 41.1, "pos_day_rate": 40.0},
        "is_20_24": {"n": 105, "amt_vs_20d_pct": 0.0, "up_pct_med": 38.6, "pos_day_rate": 38.1},
        "oos_25_26": {"n": 45, "amt_vs_20d_pct": 0.5, "up_pct_med": 45.3, "pos_day_rate": 44.4},
    },
}

EMPIRICAL_7Y_CAPACITY: dict[str, dict[str, Any]] = {
    "lt_0.8T": {
        "label": "<0.8万亿 · 存量枯水期",
        "supported_mainlines": "仅能支撑 0~1 条超短小盘抱团，大票权重普遍失血",
        "style_guidance": "极度收缩出手频率，避开高位接力(-1.51%)与追高突破(-0.86%)，仅守现金或极小仓试首阴",
        "all": {"n": 460, "up_pct_med": 40.8, "zt_med": 34, "top50_share_med": 17.3, "first_o3": -0.59, "relay_o3": -1.51, "dip_o3": 0.09, "mega_o3": -0.06, "small_o3": -0.32, "brk_o3": -0.86},
        "is_20_24": {"n": 460, "up_pct_med": 40.8, "zt_med": 34, "dip_o3": 0.09, "relay_o3": -1.51},
        "oos_25_26": {"n": 0},
    },
    "0.8T_1.0T": {
        "label": "0.8~1.0万亿 · 存量轮动期",
        "supported_mainlines": "仅能支撑 1 条主线，板块间易跷跷板抽血",
        "style_guidance": "严禁无脑追连板接力(-1.98%)，侧重低位小盘启动(+0.17%)或缩量分歧低吸",
        "all": {"n": 408, "up_pct_med": 48.6, "zt_med": 46, "top50_share_med": 17.2, "first_o3": -0.34, "relay_o3": -1.98, "dip_o3": -0.92, "mega_o3": -0.14, "small_o3": 0.17, "brk_o3": -0.07},
        "is_20_24": {"n": 403, "up_pct_med": 48.5, "zt_med": 46, "small_o3": 0.19, "relay_o3": -2.0},
        "oos_25_26": {"n": 5, "up_pct_med": 51.5, "zt_med": 54, "brk_o3": 0.16, "relay_o3": -0.06},
    },
    "1.0T_1.5T": {
        "label": "1.0~1.5万亿 · 结构轮动容量",
        "supported_mainlines": "可支撑 1~2 条主线轮动，权重中军与小盘题材难同时全面走强",
        "style_guidance": "2025-26 样本外显示此区间追高突破(-0.53%)与连板接力(-0.82%)偏弱，仅首阴回踩(+0.06%)抗跌，以去弱留强+低吸为主",
        "all": {"n": 416, "up_pct_med": 48.8, "zt_med": 56, "top50_share_med": 17.6, "first_o3": -0.12, "relay_o3": -0.3, "dip_o3": -0.78, "mega_o3": -0.28, "small_o3": 0.3, "brk_o3": -0.12},
        "is_20_24": {"n": 296, "up_pct_med": 50.2, "zt_med": 59, "small_o3": 0.52, "dip_o3": -1.04},
        "oos_25_26": {"n": 120, "up_pct_med": 43.1, "zt_med": 53, "dip_o3": 0.06, "relay_o3": -0.82, "brk_o3": -0.53},
    },
    "1.5T_2.0T": {
        "label": "1.5~2.0万亿 · 充裕主线容量",
        "supported_mainlines": "可同时容纳 2~3 条主线及容量科技中军，趋势分歧承接强",
        "style_guidance": "强势主线首阴低吸(+0.93%，样本外+1.18%)显著占优；小盘启动(+0.11%)可辅，仍忌追无脑高位接力(-0.65%)",
        "all": {"n": 184, "up_pct_med": 47.9, "zt_med": 60, "top50_share_med": 17.7, "first_o3": -0.42, "relay_o3": -0.65, "dip_o3": 0.93, "mega_o3": -0.22, "small_o3": 0.11, "brk_o3": -0.28},
        "is_20_24": {"n": 35, "up_pct_med": 49.4, "zt_med": 91, "dip_o3": 0.18, "relay_o3": 0.43},
        "oos_25_26": {"n": 149, "up_pct_med": 47.7, "zt_med": 56, "dip_o3": 1.18, "relay_o3": -0.9, "small_o3": 0.05},
    },
    "ge_2.0T": {
        "label": "≥2.0万亿 · 放量牛市容量",
        "supported_mainlines": "可同时容纳 3 条以上主线 + 大市值权重趋势 + 题材共振",
        "style_guidance": "2025-26 样本外(n=211)六大风格全部转正：首阴低吸(+0.60%)、突破新高(+0.37%)、首板(+0.19%)均具正期望",
        "all": {"n": 228, "up_pct_med": 50.0, "zt_med": 71, "top50_share_med": 19.6, "first_o3": -0.08, "relay_o3": -0.25, "dip_o3": 0.72, "mega_o3": -0.03, "small_o3": -0.21, "brk_o3": 0.22},
        "is_20_24": {"n": 17, "up_pct_med": 57.2, "zt_med": 110, "dip_o3": 3.19, "relay_o3": -5.74},
        "oos_25_26": {"n": 211, "up_pct_med": 49.3, "zt_med": 68, "dip_o3": 0.60, "brk_o3": 0.37, "first_o3": 0.19, "relay_o3": 0.17, "small_o3": 0.09, "mega_o3": 0.06},
    },
}

EMPIRICAL_7Y_ANOMALY_RISK: dict[str, Any] = {
    "all": {"n": 6036, "next_cc_avg": -0.02, "o1_c3_avg": -0.33, "next_crash_le_neg7_pct": 23.6},
    "is_20_24": {"n": 4065, "next_cc_avg": -0.05, "o1_c3_avg": -0.51, "next_crash_le_neg7_pct": 24.5},
    "oos_25_26": {"n": 1971, "next_cc_avg": 0.05, "o1_c3_avg": 0.05, "next_crash_le_neg7_pct": 21.8},
    "summary": "近7年 6,036 次触及严重异动门槛后，次日大跌≤-7%概率达 23.6%（样本内24.5% / 样本外21.8%），追高性价比极低",
}

EMPIRICAL_7Y_MIGRATION: dict[str, dict[str, Any]] = {
    "expand_amt_ge_15pct": {
        "label": "放量加速（较20日均额 ≥+15%）",
        "takeaway": "样本内外双正：资金明显偏向突破新高(+0.72%)、小盘起爆(+0.68%)、首板(+0.54%)与容量中军(+0.54%)；但无脑连板接力(-0.74%)仍为负期望",
        "all": {"n": 303, "first_o3": 0.54, "relay_o3": -0.74, "dip_o3": 0.13, "mega_o3": 0.54, "small_o3": 0.68, "brk_o3": 0.72},
        "is_20_24": {"n": 205, "first_o3": 0.57, "relay_o3": -0.99, "mega_o3": 0.38, "small_o3": 0.90, "brk_o3": 0.67},
        "oos_25_26": {"n": 98, "first_o3": 0.47, "relay_o3": -0.24, "dip_o3": 1.30, "mega_o3": 0.88, "small_o3": 0.22, "brk_o3": 0.83},
    },
    "shrink_amt_lt_neg15pct": {
        "label": "显著缩量（较20日均额 ≤-15%）",
        "takeaway": "样本内外全线走弱：六大模式 T+1→T+3 全部为负（连板接力-1.24%、首阴-0.57%、突破-0.54%），最理性选择是降频缩仓",
        "all": {"n": 289, "first_o3": -0.42, "relay_o3": -1.24, "dip_o3": -0.57, "mega_o3": -0.31, "small_o3": -0.01, "brk_o3": -0.54},
        "is_20_24": {"n": 192, "first_o3": -0.37, "relay_o3": -1.49, "dip_o3": -0.73, "mega_o3": -0.29, "brk_o3": -0.60},
        "oos_25_26": {"n": 97, "first_o3": -0.51, "relay_o3": -0.77, "dip_o3": -0.34, "mega_o3": -0.34, "brk_o3": -0.44},
    },
    "height_suppressed_le3": {
        "label": "连板高度受压（最高板 ≤3板）",
        "takeaway": "2025-26 样本外(n=56)高度受压期普适赚钱效应偏弱（首板-0.73%、首阴-1.13%、连板-0.53%），仅低位小盘启动(+0.22%)微正，以轻仓精选为主",
        "all": {"n": 230, "first_o3": 0.09, "relay_o3": 0.30, "dip_o3": -0.14, "mega_o3": 0.09, "small_o3": 0.41, "brk_o3": 0.35},
        "is_20_24": {"n": 174, "first_o3": 0.34, "relay_o3": 0.59, "dip_o3": 0.26, "small_o3": 0.47, "brk_o3": 0.55},
        "oos_25_26": {"n": 56, "first_o3": -0.73, "relay_o3": -0.53, "dip_o3": -1.13, "mega_o3": -0.65, "small_o3": 0.22, "brk_o3": -0.28},
    },
    "height_normal_4_5": {
        "label": "连板高度常态（最高板 4~5板）",
        "takeaway": "2025-26 样本外(n=252)高度常态期偏向主线首阴回踩(+0.21%)与结构突破(+0.06%)，盲目接力仍无超额(0.00%)",
        "all": {"n": 630, "first_o3": -0.31, "relay_o3": -1.10, "dip_o3": -0.46, "mega_o3": -0.34, "small_o3": -0.17, "brk_o3": -0.43},
        "is_20_24": {"n": 378, "first_o3": -0.41, "relay_o3": -1.85, "dip_o3": -1.08, "mega_o3": -0.52, "small_o3": -0.13, "brk_o3": -0.76},
        "oos_25_26": {"n": 252, "first_o3": -0.16, "relay_o3": 0.00, "dip_o3": 0.21, "mega_o3": -0.06, "small_o3": -0.22, "brk_o3": 0.06},
    },
    "height_open_ge6": {
        "label": "连板空间打开（最高板 ≥6板）",
        "takeaway": "2025-26 样本外(n=177)高标打开后，资金在后排首阴回踩(+1.74%)与低位补涨(+0.19%/+0.16%)胜率最高，直接追高连板(-0.94%)反而吃面",
        "all": {"n": 836, "first_o3": -0.46, "relay_o3": -1.37, "dip_o3": 0.06, "mega_o3": -0.07, "small_o3": 0.04, "brk_o3": -0.33},
        "is_20_24": {"n": 659, "first_o3": -0.62, "relay_o3": -1.49, "dip_o3": -0.45, "small_o3": 0.00},
        "oos_25_26": {"n": 177, "first_o3": 0.16, "relay_o3": -0.94, "dip_o3": 1.74, "mega_o3": 0.08, "small_o3": 0.19, "brk_o3": -0.13},
    },
}

_CACHE_LOCK = Lock()
_CONTEXT_CACHE: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()
_CACHE_TTL_LATEST = 120.0
_CACHE_TTL_HIST = 1800.0
_CACHE_MAX = 24


def _sf(val: Any, default: float | None = None) -> float | None:
    if val is None:
        return default
    try:
        v = float(val)
        return v if math.isfinite(v) else default
    except (TypeError, ValueError):
        return default


def _sround(val: Any, nd: int = 2) -> float | None:
    v = _sf(val)
    return round(v, nd) if v is not None else None


# ---------------------------------------------------------------------------
# P0-2: Board-Matched 10d (+100%) / 30d (+200%) Severe Regulatory Anomaly
# ---------------------------------------------------------------------------
def benchmark_index_for_stock(stock_code: str) -> tuple[str, str]:
    """Return the exchange benchmark index used for deviation calculation."""
    sc = str(stock_code or "").strip().zfill(6)
    if sc.startswith("68"):
        return ("000688", "科创50")
    if sc.startswith("30"):
        return ("399006", "创业板指")
    if sc.startswith("60"):
        return ("000001", "上证指数")
    if sc.startswith("00"):
        return ("399001", "深证成指")
    return ("000001", "上证指数")


def evaluate_regulatory_anomaly(
    stock_code: str,
    ret_10d: float | None,
    ret_30d: float | None,
    bench_ret_10d: float = 0.0,
    bench_ret_30d: float = 0.0,
) -> dict[str, Any]:
    """Evaluate 10-day (+100%) & 30-day (+200%) severe anomaly deviation redlines."""
    bench_code, bench_name = benchmark_index_for_stock(stock_code)
    r10 = _sf(ret_10d)
    r30 = _sf(ret_30d)
    b10 = _sf(bench_ret_10d, 0.0) or 0.0
    b30 = _sf(bench_ret_30d, 0.0) or 0.0

    dev_10d = (r10 - b10) if r10 is not None else None
    dev_30d = (r30 - b30) if r30 is not None else None
    headroom_10d = (100.0 - dev_10d) if dev_10d is not None else None
    headroom_30d = (200.0 - dev_30d) if dev_30d is not None else None

    trig_10 = dev_10d is not None and dev_10d >= 100.0
    trig_30 = dev_30d is not None and dev_30d >= 200.0
    dang_10 = dev_10d is not None and dev_10d >= 80.0
    dang_30 = dev_30d is not None and dev_30d >= 165.0
    watch_10 = dev_10d is not None and dev_10d >= 60.0
    watch_30 = dev_30d is not None and dev_30d >= 130.0

    if trig_10 or trig_30:
        level = "TRIGGERED"
        tone = "danger"
        if trig_10 and trig_30:
            trigger_txt = f"10日偏离+{dev_10d:.1f}%、30日偏离+{dev_30d:.1f}%"
        elif trig_10:
            trigger_txt = f"10日偏离+{dev_10d:.1f}%（超+100%红线）"
        else:
            trigger_txt = f"30日偏离+{dev_30d:.1f}%（超+200%红线）"
        label = f"🚨 触发严重异动（{trigger_txt}）"
        short_label = "🚨 严重异动"
        reason = (
            f"相对{bench_name}已触及严重异动红线（{trigger_txt}），易触发重点监控或停牌核查；"
            f"近7年全市场统计显示触发后次日大跌≤-7%概率为 23.6%（样本外 21.8%），严禁盲目追高。"
        )
    elif dang_10 or dang_30:
        level = "DANGER"
        tone = "danger"
        parts = []
        if dang_10 and headroom_10d is not None:
            parts.append(f"距10日+100%仅剩{max(0.0, headroom_10d):.1f}%")
        if dang_30 and headroom_30d is not None:
            parts.append(f"距30日+200%仅剩{max(0.0, headroom_30d):.1f}%")
        rem_txt = " / ".join(parts)
        label = f"⚠️ 逼近异动红线（{rem_txt}）"
        short_label = "⚠️ 逼近异动"
        reason = (
            f"相对{bench_name}偏离已进入危险区（{rem_txt}），再拉1~2板极易触发监管严重异动提示，"
            f"博弈空间收窄、高位兑现风险陡增。"
        )
    elif watch_10 or watch_30:
        level = "WATCH"
        tone = "warning"
        parts = []
        if watch_10 and dev_10d is not None:
            parts.append(f"10日偏离+{dev_10d:.1f}%")
        if watch_30 and dev_30d is not None:
            parts.append(f"30日偏离+{dev_30d:.1f}%")
        w_txt = " / ".join(parts)
        label = f"👀 异动偏离偏高（{w_txt}）"
        short_label = "👀 偏离偏高"
        reason = f"相对{bench_name}累计偏离偏高（{w_txt}），后续连板需留意 10日+100% / 30日+200% 监管红线空间。"
    else:
        level = "SAFE"
        tone = "neutral"
        label = ""
        short_label = ""
        reason = ""

    return {
        "level": level,
        "has_risk": level != "SAFE",
        "tone": tone,
        "benchmark_code": bench_code,
        "benchmark_name": bench_name,
        "ret_10d": _sround(r10, 1),
        "ret_30d": _sround(r30, 1),
        "dev_10d": _sround(dev_10d, 1),
        "dev_30d": _sround(dev_30d, 1),
        "headroom_10d": _sround(headroom_10d, 1),
        "headroom_30d": _sround(headroom_30d, 1),
        "label": label,
        "short_label": short_label,
        "reason": reason,
    }


def load_benchmark_returns(conn: Connection, trade_date: str) -> dict[str, dict[str, float]]:
    """Compute exact 10-day and 30-day cumulative returns for the 4 board benchmarks <= trade_date."""
    idx_codes = ("000001", "399001", "399006", "000688")
    out: dict[str, dict[str, float]] = {c: {"ret_10d": 0.0, "ret_30d": 0.0} for c in idx_codes}
    d_rows = conn.execute(
        text(
            "SELECT DISTINCT trade_date FROM sm_index_kline "
            "WHERE k_type = 1 AND index_code = '000001' AND trade_date <= :td "
            "ORDER BY trade_date DESC LIMIT 32"
        ),
        {"td": trade_date},
    ).fetchall()
    if not d_rows:
        return out
    d_start = str(d_rows[-1][0])[:10]
    rows = conn.execute(
        text(
            "SELECT index_code, trade_date, close FROM sm_index_kline "
            "WHERE k_type = 1 AND index_code IN ('000001','399001','399006','000688') "
            "AND trade_date BETWEEN :d0 AND :td AND close > 0 "
            "ORDER BY index_code ASC, trade_date ASC"
        ),
        {"d0": d_start, "td": trade_date},
    ).fetchall()
    by_idx: dict[str, list[float]] = {}
    for ic, _dt, cl in rows:
        v = _sf(cl)
        if v and v > 0:
            by_idx.setdefault(str(ic).strip(), []).append(v)
    for ic, closes in by_idx.items():
        if len(closes) >= 11 and closes[-11] > 0:
            out[ic]["ret_10d"] = round((closes[-1] / closes[-11] - 1.0) * 100.0, 2)
        if len(closes) >= 31 and closes[-31] > 0:
            out[ic]["ret_30d"] = round((closes[-1] / closes[-31] - 1.0) * 100.0, 2)
        elif len(closes) >= 2 and closes[0] > 0:
            out[ic]["ret_30d"] = round((closes[-1] / closes[0] - 1.0) * 100.0, 2)
    return out


def _compound_returns_from_bars(bars: list[tuple[str, float, float]]) -> tuple[float | None, float | None]:
    """Compute split-adjusted cumulative 10-day and 30-day return from (date, close, pre_close) bars."""
    factors: list[float] = []
    for _dt, cl, pre in bars:
        if cl > 0 and pre > 0:
            ratio = cl / pre
            if 0.5 <= ratio <= 1.5:
                factors.append(ratio)
    if not factors:
        return (None, None)
    r10 = None
    if len(factors) >= 2:
        prod10 = 1.0
        for f in factors[-10:]:
            prod10 *= f
        r10 = (prod10 - 1.0) * 100.0
    r30 = None
    if len(factors) >= 2:
        prod30 = 1.0
        for f in factors[-30:]:
            prod30 *= f
        r30 = (prod30 - 1.0) * 100.0
    return (r10, r30)


def batch_regulatory_anomaly_map(
    conn: Connection,
    codes: Sequence[str],
    trade_date: str,
) -> dict[str, dict[str, Any]]:
    """Batch-evaluate severe regulatory anomaly redlines for a bounded list of stock codes."""
    clean_codes = sorted({str(c).strip().zfill(6) for c in codes if c and str(c).strip().isdigit()})
    if not clean_codes:
        return {}
    bench_map = load_benchmark_returns(conn, trade_date)
    d_rows = conn.execute(
        text(
            "SELECT DISTINCT trade_date FROM sm_index_kline "
            "WHERE k_type = 1 AND index_code = '000001' AND trade_date <= :td "
            "ORDER BY trade_date DESC LIMIT 30"
        ),
        {"td": trade_date},
    ).fetchall()
    d_start = str(d_rows[-1][0])[:10] if d_rows else trade_date

    ph = ",".join(f":c{i}" for i in range(len(clean_codes)))
    binds: dict[str, Any] = {"d0": d_start, "td": trade_date}
    binds.update({f"c{i}": c for i, c in enumerate(clean_codes)})
    rows = conn.execute(
        text(
            f"SELECT stock_code, trade_date, close, pre_close FROM sm_stock_kline "
            f"WHERE k_type = 1 AND adjust_type = 0 "
            f"AND trade_date BETWEEN :d0 AND :td AND close > 0 AND pre_close > 0 "
            f"AND stock_code IN ({ph}) ORDER BY stock_code ASC, trade_date ASC"
        ),
        binds,
    ).fetchall()
    bars_by_code: dict[str, list[tuple[str, float, float]]] = {}
    for sc, dt_r, cl, pre in rows:
        bars_by_code.setdefault(str(sc).strip().zfill(6), []).append(
            (str(dt_r)[:10], float(cl), float(pre))
        )

    out: dict[str, dict[str, Any]] = {}
    for sc in clean_codes:
        bars = bars_by_code.get(sc) or []
        r10, r30 = _compound_returns_from_bars(bars)
        b_code, _ = benchmark_index_for_stock(sc)
        bm = bench_map.get(b_code) or {"ret_10d": 0.0, "ret_30d": 0.0}
        out[sc] = evaluate_regulatory_anomaly(sc, r10, r30, bm["ret_10d"], bm["ret_30d"])
    return out


# ---------------------------------------------------------------------------
# P1: Funding Calendar Classifier (strictly from si_trade_calendar)
# ---------------------------------------------------------------------------
def classify_funding_calendar_tags(open_dates: list[date], target_idx: int) -> list[str]:
    """Return all active funding-calendar tags for open_dates[target_idx]."""
    if not open_dates or target_idx < 0 or target_idx >= len(open_dates):
        return []
    d = open_dates[target_idx]
    n = len(open_dates)
    tags: list[str] = []

    # Month start / month end / quarter end / year end
    if target_idx > 0 and open_dates[target_idx - 1].month != d.month:
        tags.append("month_start_1")
    if target_idx + 1 < n and open_dates[target_idx + 1].month != d.month:
        tags.append("month_end_1")
    elif target_idx + 2 < n and open_dates[target_idx + 2].month != d.month:
        tags.append("month_end_2")

    if d.month in (3, 6, 9, 12):
        # Within last 3 trading sessions of quarter
        if any(target_idx + k < n and open_dates[target_idx + k].month != d.month for k in (1, 2, 3)):
            tags.append("quarter_end_3d")
    if d.month == 12:
        if any(target_idx + k < n and open_dates[target_idx + k].year != d.year for k in (1, 2, 3)):
            tags.append("year_end_3d")

    # Annual/Q1 earnings disclosure pressure window (Jan 15-31 & Apr 15-30)
    if (d.month == 1 and d.day >= 15) or (d.month == 4 and d.day >= 15):
        tags.append("earnings_window")

    # Holiday gap detection: find breaks between consecutive open trading sessions
    def _holiday_kind(d_before: date, d_after: date) -> str | None:
        gap = (d_after - d_before).days
        if d_before.year != d_after.year and gap >= 3:
            return "new_year"
        if gap >= 6 and (d_before.month in (1, 2) or d_after.month in (1, 2)):
            return "spring_festival"
        if gap >= 6 and (d_before.month in (9, 10) or d_after.month in (9, 10)):
            return "national_day"
        if gap >= 4:
            return "major_holiday"
        return None

    # Pre-holiday lookup (next 1..5 trading sessions hit a holiday gap)
    pre_major = False
    for k in range(1, 6):
        if target_idx + k >= n:
            break
        hk = _holiday_kind(open_dates[target_idx + k - 1], open_dates[target_idx + k])
        if hk is None:
            continue
        if hk == "spring_festival" and k in (1, 2, 3, 5):
            tags.append(f"pre_spring_festival_t{k}")
        elif hk == "national_day" and k in (1, 2, 3):
            tags.append(f"pre_national_day_t{k}")
        elif hk == "new_year" and k in (1, 2):
            tags.append(f"pre_new_year_t{k}")
        if k <= 3 and hk in ("spring_festival", "national_day", "major_holiday"):
            pre_major = True
        break
    if pre_major:
        tags.append("pre_major_holiday_3d")

    # Post-holiday lookup (past 1..3 trading sessions followed a holiday gap)
    post_major = False
    for k in range(1, 4):
        if target_idx - k < 0:
            break
        hk = _holiday_kind(open_dates[target_idx - k], open_dates[target_idx - k + 1])
        if hk is None:
            continue
        if hk == "spring_festival" and k in (1, 2, 3):
            tags.append(f"post_spring_festival_t{k}")
        elif hk == "national_day" and k in (1, 2):
            tags.append(f"post_national_day_t{k}")
        elif hk == "new_year" and k == 1:
            tags.append("post_new_year_t1")
        if hk in ("spring_festival", "national_day", "major_holiday"):
            post_major = True
        break
    if post_major:
        tags.append("post_major_holiday_3d")

    # Deduplicate preserving order
    return list(dict.fromkeys(tags))


def _build_funding_calendar_section(conn: Connection, td_str: str) -> dict[str, Any]:
    td_dt = date.fromisoformat(td_str)
    w_start = (td_dt - timedelta(days=45)).isoformat()
    w_end = (td_dt + timedelta(days=45)).isoformat()
    rows = conn.execute(
        text(
            "SELECT trade_date FROM si_trade_calendar "
            "WHERE trade_status = 1 AND trade_date BETWEEN :s AND :e ORDER BY trade_date ASC"
        ),
        {"s": w_start, "e": w_end},
    ).fetchall()
    open_dates: list[date] = []
    for (r_dt,) in rows:
        if isinstance(r_dt, datetime):
            open_dates.append(r_dt.date())
        elif isinstance(r_dt, date):
            open_dates.append(r_dt)
        else:
            open_dates.append(date.fromisoformat(str(r_dt)[:10]))

    if td_dt not in open_dates:
        # Fallback if calendar table missing or non-trading day queried
        open_dates = sorted(set(open_dates + [td_dt]))
    t_idx = open_dates.index(td_dt)
    today_tags = classify_funding_calendar_tags(open_dates, t_idx)
    next_td = open_dates[t_idx + 1] if (t_idx + 1) < len(open_dates) else None
    next_tags = classify_funding_calendar_tags(open_dates, t_idx + 1) if next_td else []

    # Look ahead up to 10 trading sessions for upcoming major holiday / earnings / month-end switch
    upcoming_events: list[dict[str, Any]] = []
    seen_ev: set[str] = set()
    for step in range(1, min(11, len(open_dates) - t_idx)):
        u_dt = open_dates[t_idx + step]
        u_tags = classify_funding_calendar_tags(open_dates, t_idx + step)
        for tk in u_tags:
            if tk in seen_ev:
                continue
            stat = EMPIRICAL_7Y_CALENDAR.get(tk)
            if not stat:
                continue
            seen_ev.add(tk)
            upcoming_events.append({
                "date": u_dt.isoformat(),
                "trading_days_ahead": step,
                "tag": tk,
                "label": stat["label"],
                "all": stat["all"],
                "is_20_24": stat["is_20_24"],
                "oos_25_26": stat["oos_25_26"],
            })
            if len(upcoming_events) >= 4:
                break
        if len(upcoming_events) >= 4:
            break

    active_windows = [
        {
            "tag": tk,
            "label": EMPIRICAL_7Y_CALENDAR[tk]["label"],
            "all": EMPIRICAL_7Y_CALENDAR[tk]["all"],
            "is_20_24": EMPIRICAL_7Y_CALENDAR[tk]["is_20_24"],
            "oos_25_26": EMPIRICAL_7Y_CALENDAR[tk]["oos_25_26"],
        }
        for tk in today_tags
        if tk in EMPIRICAL_7Y_CALENDAR
    ]

    # Determine liquidity bias for today & next session
    shrink_tags = {"pre_major_holiday_3d", "quarter_end_3d", "year_end_3d", "earnings_window", "pre_spring_festival_t5", "pre_spring_festival_t3", "pre_national_day_t3", "pre_national_day_t2", "pre_national_day_t1"}
    inflow_tags = {"post_new_year_t1", "post_spring_festival_t1", "post_spring_festival_t2", "post_spring_festival_t3", "post_major_holiday_3d", "month_start_1"}

    if any(t in shrink_tags for t in today_tags):
        today_bias, today_tone = "现金需求/收缩窗口", "warning"
    elif any(t in inflow_tags for t in today_tags):
        today_bias, today_tone = "节后/月初资金回流窗口", "safe"
    else:
        today_bias, today_tone = "常规交易窗口（无显著日历抽血）", "neutral"

    next_preview = ""
    if next_td and next_tags:
        n_labels = [EMPIRICAL_7Y_CALENDAR[t]["label"] for t in next_tags if t in EMPIRICAL_7Y_CALENDAR]
        primary_next = next((EMPIRICAL_7Y_CALENDAR[t] for t in next_tags if t in EMPIRICAL_7Y_CALENDAR), None)
        if primary_next:
            a = primary_next["all"]
            next_preview = (
                f"下一交易日 {next_td.isoformat()} 为「{' + '.join(n_labels[:2])}」："
                f"近7年统计(n={a['n']})成交额较20日均 {a['amt_vs_20d_pct']:+.1f}%、红盘胜率 {a['pos_day_rate']:.1f}%。"
            )
    elif next_td:
        next_preview = f"下一交易日 {next_td.isoformat()} 为常规交易日，无特殊节假/季末日历效应。"

    # Honest check of lifting calendar table (currently 0 rows in production)
    lifting_info: dict[str, Any] = {"available": False, "status_label": "限售解禁表暂未采集（0条记录，未参与估算）"}
    try:
        lift_cnt = int(conn.execute(text("SELECT COUNT(*) FROM st_stock_lifting_last_month")).scalar() or 0)
        if lift_cnt > 0:
            l_end = (td_dt + timedelta(days=7)).isoformat()
            l_row = conn.execute(
                text(
                    "SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM st_stock_lifting_last_month "
                    "WHERE lift_date BETWEEN :s AND :e"
                ),
                {"s": td_str, "e": l_end},
            ).fetchone()
            n_lift = int(l_row[0] or 0) if l_row else 0
            amt_lift_yi = round(float(l_row[1] or 0.0) / 1e8, 1) if l_row else 0.0
            top_items: list[dict[str, Any]] = []
            if n_lift > 0:
                t_rows = conn.execute(
                    text(
                        "SELECT stock_code, short_name, lift_date, amount, ratio "
                        "FROM st_stock_lifting_last_month "
                        "WHERE lift_date BETWEEN :s AND :e "
                        "ORDER BY amount DESC LIMIT 3"
                    ),
                    {"s": td_str, "e": l_end},
                ).fetchall()
                for tr in t_rows:
                    top_items.append({
                        "code": str(tr[0] or "").zfill(6),
                        "name": str(tr[1] or tr[0] or ""),
                        "lift_date": str(tr[2] or "")[:10],
                        "amount_yi": round(float(tr[3] or 0.0) / 1e8, 2),
                        "ratio_pct": round(float(tr[4] or 0.0), 2) if tr[4] is not None else None,
                    })
            top_suffix = (
                "（前排：" + "、".join(f"{it['name']} {it['amount_yi']:.1f}亿" for it in top_items[:2]) + "）"
                if top_items
                else ""
            )
            lifting_info = {
                "available": True,
                "next_7d_count": n_lift,
                "next_7d_amount_yi": amt_lift_yi,
                "top_items": top_items,
                "status_label": f"未来7日解禁 {n_lift} 只（约 {amt_lift_yi:.1f} 亿）{top_suffix}",
            }
    except Exception:
        pass

    summary = (
        f"当前处于「{' + '.join(w['label'] for w in active_windows[:2])}」（{today_bias}）。{next_preview}"
        if active_windows
        else f"当前无节假日/季末特殊日历约束（{today_bias}）。{next_preview}"
    )

    return {
        "trade_date": td_str,
        "next_trade_date": next_td.isoformat() if next_td else None,
        "today_bias": today_bias,
        "tone": today_tone,
        "active_windows": active_windows,
        "upcoming_events": upcoming_events,
        "lifting": lifting_info,
        "summary": summary.strip(),
    }


# ---------------------------------------------------------------------------
# P1: Market Capacity Tiering
# ---------------------------------------------------------------------------
def classify_capacity_tier(amount_wan_yi: float) -> str:
    if amount_wan_yi < 0.8:
        return "lt_0.8T"
    if amount_wan_yi < 1.0:
        return "0.8T_1.0T"
    if amount_wan_yi < 1.5:
        return "1.0T_1.5T"
    if amount_wan_yi < 2.0:
        return "1.5T_2.0T"
    return "ge_2.0T"


def _build_market_capacity_section(
    daily_amts: list[tuple[str, float]],
    top50_share_pct: float,
) -> dict[str, Any]:
    if not daily_amts:
        return {
            "available": False,
            "tier_key": "unknown",
            "tier_label": "成交额缺失",
            "tone": "neutral",
            "summary": "当日全市场成交额暂不可用。",
        }
    today_amt_yi = daily_amts[-1][1]
    today_wan_yi = today_amt_yi / 10000.0
    prev_amt_yi = daily_amts[-2][1] if len(daily_amts) >= 2 else today_amt_yi
    prior_20 = [a for _, a in daily_amts[:-1][-20:]]
    avg_20_yi = (sum(prior_20) / len(prior_20)) if prior_20 else today_amt_yi
    avg_5_yi = sum(a for _, a in daily_amts[-5:]) / min(5, len(daily_amts))

    vs_20d_pct = ((today_amt_yi / avg_20_yi - 1.0) * 100.0) if avg_20_yi > 0 else 0.0
    vs_prev_pct = ((today_amt_yi / prev_amt_yi - 1.0) * 100.0) if prev_amt_yi > 0 else 0.0
    tier_key = classify_capacity_tier(today_wan_yi)
    tier_meta = EMPIRICAL_7Y_CAPACITY[tier_key]

    if tier_key == "ge_2.0T" or (tier_key == "1.5T_2.0T" and vs_20d_pct > -10.0):
        tone = "safe"
    elif tier_key in ("lt_0.8T", "0.8T_1.0T") or vs_20d_pct <= -15.0:
        tone = "danger"
    else:
        tone = "warning"

    vol_state = (
        f"较20日均额放量 {vs_20d_pct:+.1f}%"
        if vs_20d_pct >= 15.0
        else (f"较20日均额缩量 {vs_20d_pct:+.1f}%" if vs_20d_pct <= -15.0 else f"较20日均额常态 {vs_20d_pct:+.1f}%")
    )
    summary = (
        f"全市场成交 {today_wan_yi:.2f} 万亿（{today_amt_yi:,.0f}亿，{vol_state}），"
        f"前50活跃股占全市场 {top50_share_pct:.1f}%。{tier_meta['supported_mainlines']}。"
    )

    return {
        "available": True,
        "amount_yi": round(today_amt_yi, 1),
        "amount_wan_yi": round(today_wan_yi, 2),
        "avg_5d_yi": round(avg_5_yi, 1),
        "avg_20d_yi": round(avg_20_yi, 1),
        "vs_20d_pct": round(vs_20d_pct, 1),
        "vs_prev_pct": round(vs_prev_pct, 1),
        "top50_share_pct": round(top50_share_pct, 1),
        "tier_key": tier_key,
        "tier_label": tier_meta["label"],
        "tone": tone,
        "supported_mainlines": tier_meta["supported_mainlines"],
        "style_guidance": tier_meta["style_guidance"],
        "empirical_7y": {
            "all": tier_meta["all"],
            "is_20_24": tier_meta["is_20_24"],
            "oos_25_26": tier_meta["oos_25_26"],
        },
        "recent_5d": [{"date": dt_s, "amount_yi": round(a, 1)} for dt_s, a in daily_amts[-5:]],
        "summary": summary,
    }


# ---------------------------------------------------------------------------
# P2: Dynamic Regulatory Temperature + Market-Wide Severe Anomaly Scan
# ---------------------------------------------------------------------------
def _scan_market_anomalies_and_streaks(
    conn: Connection,
    td_str: str,
    recent_dates_desc: list[str],
    today_rows: list[tuple[Any, ...]],
) -> dict[str, Any]:
    """Compute exact ZT streak ladder, broken-board rate, and market-wide severe anomaly list."""
    bench_map = load_benchmark_returns(conn, td_str)
    d30 = recent_dates_desc[min(29, len(recent_dates_desc) - 1)]
    d15 = recent_dates_desc[min(14, len(recent_dates_desc) - 1)]
    d10 = recent_dates_desc[min(9, len(recent_dates_desc) - 1)]

    # 1) Today's breadth / ZT / DT / broken-board / fade / crash counts from today_rows
    name_map: dict[str, str] = {}
    today_chg_map: dict[str, float] = {}
    zt_today_codes: set[str] = set()
    dt_count = 0
    broken_zt_count = 0
    fade_count = 0
    crash_count = 0
    up_count = 0
    total_count = 0

    for sc_r, sn_r, _op, hi_r, _lo, cl_r, pre_r, _amt, chg_r in today_rows:
        sc = str(sc_r).strip().zfill(6)
        sn = str(sn_r or sc).strip()
        name_map[sc] = sn
        cl = _sf(cl_r, 0.0) or 0.0
        pre = _sf(pre_r, 0.0) or 0.0
        hi = _sf(hi_r, cl) or cl
        chg = _sf(chg_r)
        if chg is None and pre > 0:
            chg = (cl / pre - 1.0) * 100.0
        chg = chg or 0.0
        today_chg_map[sc] = chg
        total_count += 1
        if chg > 0:
            up_count += 1

        is_st = "ST" in sn.upper()
        is_20 = sc.startswith(("30", "68"))
        zt_thr = 4.7 if is_st else (19.6 if is_20 else 9.6)
        dt_thr = -4.7 if is_st else (-19.6 if is_20 else -9.6)

        is_zt = chg >= zt_thr
        if is_zt:
            zt_today_codes.add(sc)
        elif pre > 0 and ((hi / pre - 1.0) * 100.0) >= zt_thr:
            broken_zt_count += 1
        if chg <= dt_thr:
            dt_count += 1
        if pre > 0 and hi > 0 and ((hi / pre - 1.0) * 100.0) >= 5.0 and ((hi - cl) / hi * 100.0) >= 4.0:
            fade_count += 1
        if chg <= -7.0:
            crash_count += 1

    zt_count = len(zt_today_codes)
    zt_attempts = zt_count + broken_zt_count
    broken_zt_rate = round(broken_zt_count / zt_attempts * 100.0, 1) if zt_attempts > 0 else 0.0

    # 2) Compute exact consecutive ZT streak on td_str (only for stocks that ZT today)
    max_streak = 0
    streak_ge3_count = 0
    streak_leaders: list[dict[str, Any]] = []
    if zt_today_codes:
        zt_hist_rows = conn.execute(
            text(
                "SELECT stock_code, trade_date, short_name, change_pct FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :d15 AND :td "
                "AND change_pct >= 4.7 "
                "AND (stock_code LIKE '00%' OR stock_code LIKE '30%' OR stock_code LIKE '60%' OR stock_code LIKE '68%')"
            ),
            {"d15": d15, "td": td_str},
        ).fetchall()
        zt_dates_by_code: dict[str, set[str]] = {}
        for sc_r, dt_r, sn_r, chg_r in zt_hist_rows:
            sc = str(sc_r).strip().zfill(6)
            if sc not in zt_today_codes:
                continue
            sn = str(sn_r or name_map.get(sc, sc))
            is_st = "ST" in sn.upper()
            is_20 = sc.startswith(("30", "68"))
            thr = 4.7 if is_st else (19.6 if is_20 else 9.6)
            if (_sf(chg_r, 0.0) or 0.0) >= thr:
                zt_dates_by_code.setdefault(sc, set()).add(str(dt_r)[:10])

        streak_list: list[tuple[int, str, str]] = []
        for sc in zt_today_codes:
            sn = name_map.get(sc, sc)
            if "ST" in sn.upper():
                continue  # Board height benchmark excludes ST
            dset = zt_dates_by_code.get(sc) or set()
            st_cnt = 0
            for d_check in recent_dates_desc[:15]:
                if d_check in dset:
                    st_cnt += 1
                else:
                    break
            if st_cnt > 0:
                streak_list.append((st_cnt, sc, sn))
        streak_list.sort(key=lambda x: (-x[0], x[1]))
        if streak_list:
            max_streak = streak_list[0][0]
            streak_ge3_count = sum(1 for s, _, _ in streak_list if s >= 3)
            streak_leaders = [
                {"code": sc, "name": sn, "streak": st_cnt, "change_pct": _sround(today_chg_map.get(sc), 2)}
                for st_cnt, sc, sn in streak_list[:5]
                if st_cnt >= 2
            ]

    # 3) Market-wide 10d / 30d severe anomaly scan
    dialect_name = getattr(conn.dialect, "name", "")
    raw_anoms: list[tuple[str, str, float | None, float | None]] = []
    if dialect_name == "mysql":
        a_rows = conn.execute(
            text(
                "SELECT stock_code, "
                "SUBSTRING_INDEX(GROUP_CONCAT(short_name ORDER BY trade_date DESC), ',', 1) AS sn, "
                "COUNT(*) AS n_bars, "
                "MAX(trade_date) AS last_dt, "
                "(EXP(SUM(CASE WHEN trade_date >= :d10 THEN LN(close/pre_close) ELSE 0 END)) - 1.0) * 100.0 AS ret10, "
                "(EXP(SUM(LN(close/pre_close))) - 1.0) * 100.0 AS ret30 "
                "FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 "
                "AND trade_date BETWEEN :d30 AND :td "
                "AND close > 0 AND pre_close > 0 "
                "AND (close / pre_close) BETWEEN 0.5 AND 1.5 "
                "AND (stock_code LIKE '00%' OR stock_code LIKE '30%' OR stock_code LIKE '60%' OR stock_code LIKE '68%') "
                "GROUP BY stock_code "
                "HAVING n_bars >= 6 AND last_dt = :td AND (ret10 >= 58.0 OR ret30 >= 125.0) "
                "ORDER BY GREATEST(ret10, ret30 / 2.0) DESC LIMIT 30"
            ),
            {"d30": d30, "d10": d10, "td": td_str},
        ).fetchall()
        for sc_r, sn_r, _nb, _ld, r10, r30 in a_rows:
            sc = str(sc_r).strip().zfill(6)
            raw_anoms.append((sc, str(sn_r or name_map.get(sc, sc)).strip(), _sf(r10), _sf(r30)))
    else:
        # Portable SQLite fallback for deterministic unit tests
        k_rows = conn.execute(
            text(
                "SELECT stock_code, short_name, trade_date, close, pre_close FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :d30 AND :td "
                "AND close > 0 AND pre_close > 0 ORDER BY stock_code ASC, trade_date ASC"
            ),
            {"d30": d30, "td": td_str},
        ).fetchall()
        by_sc: dict[str, list[tuple[str, float, float]]] = {}
        sn_by_sc: dict[str, str] = {}
        for sc_r, sn_r, dt_r, cl_r, pre_r in k_rows:
            sc = str(sc_r).strip().zfill(6)
            by_sc.setdefault(sc, []).append((str(dt_r)[:10], float(cl_r), float(pre_r)))
            if sn_r:
                sn_by_sc[sc] = str(sn_r).strip()
        for sc, bars in by_sc.items():
            if len(bars) < 2 or bars[-1][0] != td_str:
                continue
            r10, r30 = _compound_returns_from_bars(bars)
            if (r10 is not None and r10 >= 58.0) or (r30 is not None and r30 >= 125.0):
                raw_anoms.append((sc, sn_by_sc.get(sc, name_map.get(sc, sc)), r10, r30))

    anomaly_stocks: list[dict[str, Any]] = []
    lvl_ord = {"TRIGGERED": 0, "DANGER": 1, "WATCH": 2, "SAFE": 3}
    for sc, sn, r10, r30 in raw_anoms:
        if "ST" in sn.upper() or "退" in sn:
            continue
        b_code, _ = benchmark_index_for_stock(sc)
        bm = bench_map.get(b_code) or {"ret_10d": 0.0, "ret_30d": 0.0}
        ev = evaluate_regulatory_anomaly(sc, r10, r30, bm["ret_10d"], bm["ret_30d"])
        if not ev["has_risk"]:
            continue
        anomaly_stocks.append({
            "code": sc,
            "name": sn,
            "change_pct": _sround(today_chg_map.get(sc), 2),
            **ev,
        })
    anomaly_stocks.sort(
        key=lambda x: (
            lvl_ord.get(x["level"], 9),
            -max(x.get("dev_10d") or 0.0, (x.get("dev_30d") or 0.0) / 2.0),
        )
    )

    triggered_cnt = sum(1 for x in anomaly_stocks if x["level"] == "TRIGGERED")
    danger_cnt = sum(1 for x in anomaly_stocks if x["level"] == "DANGER")
    watch_cnt = sum(1 for x in anomaly_stocks if x["level"] == "WATCH")

    # Classify dynamic regulatory temperature
    if max_streak <= 3 or triggered_cnt >= 4 or (dt_count >= 20 and broken_zt_rate >= 38.0):
        reg_level, reg_label, reg_tone = "STRICT", "偏紧（连板高度受压/高位易核）", "danger"
        reg_advice = "高标与连板接力受压，严禁追击逼近 10日+100%/30日+200% 异动红线的品种，优先低位或趋势回踩。"
    elif max_streak >= 6 and dt_count <= 10 and broken_zt_rate < 32.0:
        reg_level, reg_label, reg_tone = "LOOSE", "宽松（连板空间打开）", "safe"
        reg_advice = "高标空间打开带动题材容错，但仍忌追触发严重异动的末班车；后排首阴与主线低位补涨性价比更高。"
    else:
        reg_level, reg_label, reg_tone = "MODERATE", "常态（结构容错、高位分化）", "warning"
        reg_advice = "监管温度中性，常规首板/趋势抱团可做，逼近异动红线个股注意及时落袋。"

    summary = (
        f"最高连板 {max_streak} 板（3板及以上 {streak_ge3_count} 只），"
        f"涨停 {zt_count} / 跌停 {dt_count} / 炸板率 {broken_zt_rate:.1f}%；"
        f"全市场触发严重异动 {triggered_cnt} 只、逼近红线 {danger_cnt} 只、偏离观察 {watch_cnt} 只。"
    )

    return {
        "regulatory_env": {
            "level": reg_level,
            "label": reg_label,
            "tone": reg_tone,
            "max_streak": max_streak,
            "streak_ge3_count": streak_ge3_count,
            "zt_count": zt_count,
            "dt_count": dt_count,
            "broken_zt_count": broken_zt_count,
            "broken_zt_rate_pct": broken_zt_rate,
            "up_pct": round(up_count / total_count * 100.0, 1) if total_count > 0 else 0.0,
            "triggered_count": triggered_cnt,
            "danger_count": danger_cnt,
            "watch_count": watch_cnt,
            "streak_leaders": streak_leaders,
            "anomaly_stocks": anomaly_stocks[:12],
            "advice": reg_advice,
            "empirical_7y_anomaly": EMPIRICAL_7Y_ANOMALY_RISK,
            "summary": summary,
        },
        "selling_pressure": {
            "zt_count": zt_count,
            "broken_zt_count": broken_zt_count,
            "broken_zt_rate_pct": broken_zt_rate,
            "intraday_fade_count": fade_count,
            "crash_le_neg7_count": crash_count,
            "label": (
                "兑现压力偏重（炸板/冲高回落多）"
                if (broken_zt_rate >= 35.0 or crash_count >= 50 or fade_count >= 160)
                else ("抛压温和（承接良好）" if (broken_zt_rate <= 25.0 and crash_count <= 20) else "抛压常态（局部兑现）")
            ),
            "tone": (
                "danger"
                if (broken_zt_rate >= 35.0 or crash_count >= 50)
                else ("safe" if (broken_zt_rate <= 25.0 and crash_count <= 20) else "warning")
            ),
        },
    }


# ---------------------------------------------------------------------------
# P3: Objective Capital Game-Theory Pressures (Hard Evidence Only)
# ---------------------------------------------------------------------------
def _build_capital_game_section(
    conn: Connection,
    td_str: str,
    recent_dates_desc: list[str],
    selling_pressure: dict[str, Any],
    name_map: dict[str, str],
) -> dict[str, Any]:
    d5 = recent_dates_desc[min(4, len(recent_dates_desc) - 1)]
    d21 = recent_dates_desc[min(20, len(recent_dates_desc) - 1)]

    # 1) Verified LHB institutional vs non-institutional flow (dedup per day+stock+reason)
    lhb_rows = conn.execute(
        text(
            "SELECT trade_date, stock_code, operate_name, reason, a_buy_amount, a_sell_amount, a_net_amount "
            "FROM st_a_list_info WHERE trade_date BETWEEN :d5 AND :td"
        ),
        {"d5": d5, "td": td_str},
    ).fetchall()

    # Deduplicate same (trade_date, stock_code) across multiple LHB reasons by picking highest gross turnover reason
    by_day_stock_reason: dict[tuple[str, str], dict[str, list[tuple[str, float, float, float]]]] = {}
    for dt_r, sc_r, op_name, reason, buy_a, sell_a, net_a in lhb_rows:
        dt_s = str(dt_r)[:10]
        sc = str(sc_r).strip().zfill(6)
        op = str(op_name or "").strip()
        rsn = str(reason or "").strip()
        b_v = _sf(buy_a, 0.0) or 0.0
        s_v = _sf(sell_a, 0.0) or 0.0
        n_v = _sf(net_a)
        if n_v is None:
            n_v = b_v - s_v
        by_day_stock_reason.setdefault((dt_s, sc), {}).setdefault(rsn, []).append((op, b_v, s_v, n_v))

    inst_today_net = 0.0
    non_inst_today_net = 0.0
    inst_5d_net = 0.0
    non_inst_5d_net = 0.0
    today_inst_by_stock: dict[str, float] = {}
    today_lhb_stocks: set[str] = set()

    for (dt_s, sc), rsn_map in by_day_stock_reason.items():
        best_rows = max(
            rsn_map.values(),
            key=lambda rows_r: sum(abs(b) + abs(s) + abs(n) for _, b, s, n in rows_r),
        )
        sc_inst_net = 0.0
        sc_non_net = 0.0
        for op, _b, _s, n_v in best_rows:
            if op in EXACT_INST_SEAT_LABELS:
                sc_inst_net += n_v
            else:
                sc_non_net += n_v
        inst_5d_net += sc_inst_net
        non_inst_5d_net += sc_non_net
        if dt_s == td_str:
            today_lhb_stocks.add(sc)
            inst_today_net += sc_inst_net
            non_inst_today_net += sc_non_net
            if abs(sc_inst_net) > 1.0:
                today_inst_by_stock[sc] = sc_inst_net

    top_inst_buys = [
        {"code": sc, "name": name_map.get(sc, sc), "net_yi": round(v / 1e8, 2)}
        for sc, v in sorted(today_inst_by_stock.items(), key=lambda kv: -kv[1])
        if v > 0
    ][:3]
    top_inst_sells = [
        {"code": sc, "name": name_map.get(sc, sc), "net_yi": round(v / 1e8, 2)}
        for sc, v in sorted(today_inst_by_stock.items(), key=lambda kv: kv[1])
        if v < 0
    ][:3]

    lhb_seats = {
        "available": bool(lhb_rows),
        "today_stock_count": len(today_lhb_stocks),
        "inst_today_net_yi": round(inst_today_net / 1e8, 2),
        "inst_5d_net_yi": round(inst_5d_net / 1e8, 2),
        "non_inst_today_net_yi": round(non_inst_today_net / 1e8, 2),
        "non_inst_5d_net_yi": round(non_inst_5d_net / 1e8, 2),
        "top_inst_buys": top_inst_buys,
        "top_inst_sells": top_inst_sells,
        "attribution_note": "严格仅将「机构专用/机构/机构投资者」席位计入机构净额，营业部/游资/自然人单独列示",
    }

    # 2) Core 4 Broad-Market ETFs secondary-market volume ratio (strictly k_type=1, adjust_type=0)
    etf_codes = [c for c, _ in CORE_BROAD_ETFS]
    etf_ph = ",".join(f":e{i}" for i in range(len(etf_codes)))
    etf_binds: dict[str, Any] = {"d21": d21, "td": td_str}
    etf_binds.update({f"e{i}": c for i, c in enumerate(etf_codes)})
    etf_rows = conn.execute(
        text(
            f"SELECT etf_code, trade_date, close, change_pct, amount FROM sm_etf_kline "
            f"WHERE k_type = 1 AND adjust_type = 0 AND etf_code IN ({etf_ph}) "
            f"AND trade_date BETWEEN :d21 AND :td AND close > 0 "
            f"ORDER BY etf_code ASC, trade_date ASC"
        ),
        etf_binds,
    ).fetchall()
    etf_hist: dict[str, list[tuple[str, float, float, float]]] = {}
    for ec, dt_r, cl, chg, amt in etf_rows:
        etf_hist.setdefault(str(ec).strip(), []).append(
            (str(dt_r)[:10], _sf(cl, 0.0) or 0.0, _sf(chg, 0.0) or 0.0, _sf(amt, 0.0) or 0.0)
        )

    broad_etf_items: list[dict[str, Any]] = []
    etf_support_hits = 0
    etf_pressure_hits = 0
    for ec, ename in CORE_BROAD_ETFS:
        bars = etf_hist.get(ec) or []
        if not bars or bars[-1][0] != td_str:
            broad_etf_items.append({"code": ec, "name": ename, "available": False, "signal": "当日无数据"})
            continue
        _dt, cl, chg, amt = bars[-1]
        prior_amts = [b[3] for b in bars[:-1] if b[3] > 0]
        avg20 = (sum(prior_amts) / len(prior_amts)) if prior_amts else amt
        vr20 = (amt / avg20) if avg20 > 0 else 1.0
        if vr20 >= 1.5 and chg >= 0:
            sig, tone = "放量收红（大资金承接特征）", "safe"
            etf_support_hits += 1
        elif vr20 >= 1.5 and chg < 0:
            sig, tone = "放量收绿（权重承压/分歧）", "danger"
            etf_pressure_hits += 1
        elif vr20 <= 0.7:
            sig, tone = "缩量观望", "neutral"
        else:
            sig, tone = "量能常态", "neutral"
        broad_etf_items.append({
            "code": ec,
            "name": ename,
            "available": True,
            "close": round(cl, 3),
            "change_pct": round(chg, 2),
            "amount_yi": round(amt / 1e8, 2),
            "vol_ratio_20d": round(vr20, 2),
            "signal": sig,
            "tone": tone,
        })

    # 3) Main-force vs Retail daily flow divergence (last 5 trading days <= td)
    cf_rows = conn.execute(
        text(
            "SELECT trade_date, SUM(main_net_inflow)/1e8 AS main_yi, SUM(sm_net_inflow)/1e8 AS sm_yi, COUNT(*) AS cnt "
            "FROM sm_stock_capital_flow_daily "
            "WHERE trade_date BETWEEN :d5 AND :td GROUP BY trade_date ORDER BY trade_date ASC"
        ),
        {"d5": d5, "td": td_str},
    ).fetchall()
    cf_today_main = None
    cf_today_sm = None
    cf_5d_main = 0.0
    cf_5d_sm = 0.0
    for dt_r, m_yi, s_yi, _cnt in cf_rows:
        mv = _sf(m_yi, 0.0) or 0.0
        sv = _sf(s_yi, 0.0) or 0.0
        cf_5d_main += mv
        cf_5d_sm += sv
        if str(dt_r)[:10] == td_str:
            cf_today_main = round(mv, 1)
            cf_today_sm = round(sv, 1)

    if cf_today_main is None:
        cf_label, cf_tone = "当日主力/散户流向暂缺", "neutral"
    elif cf_today_main > 50 and (cf_today_sm or 0) < 0:
        cf_label, cf_tone = "主力大单净回流 + 散户兑现（筹码向大单集中）", "safe"
    elif cf_today_main < -100 and (cf_today_sm or 0) > 50:
        cf_label, cf_tone = "主力大单大幅派发 + 散户承接（防高位派发）", "danger"
    elif cf_today_main > 0:
        cf_label, cf_tone = "主力温和净流入", "safe"
    else:
        cf_label, cf_tone = "主力温和净流出（存量博弈）", "warning"

    main_vs_retail = {
        "available": cf_today_main is not None,
        "today_main_yi": cf_today_main,
        "today_retail_yi": cf_today_sm,
        "sum_5d_main_yi": round(cf_5d_main, 1) if cf_rows else None,
        "sum_5d_retail_yi": round(cf_5d_sm, 1) if cf_rows else None,
        "label": cf_label,
        "tone": cf_tone,
    }

    # 4) Recent 5d reduction / inquiry / regulatory notices (USES association_validated=1 index!)
    notice_pressure: dict[str, Any] = {"available": False, "reduction_stocks": 0, "regulatory_stocks": 0}
    try:
        n_rows = conn.execute(
            text(
                "SELECT stock_code, title FROM si_notice_eastmoney "
                "WHERE association_validated = 1 AND notice_date BETWEEN :d5 AND :td "
                "AND (title LIKE '%减持%' OR title LIKE '%问询%' OR title LIKE '%监管%' OR title LIKE '%立案%' OR title LIKE '%严重异常波动%')"
            ),
            {"d5": d5, "td": td_str},
        ).fetchall()
        red_sc: set[str] = set()
        reg_sc: set[str] = set()
        for sc_r, title_r in n_rows:
            sc = str(sc_r or "").strip().zfill(6)
            tt = str(title_r or "")
            if "减持" in tt:
                red_sc.add(sc)
            if any(k in tt for k in ("问询", "监管", "立案", "严重异常波动")):
                reg_sc.add(sc)
        notice_pressure = {
            "available": True,
            "window_days": 5,
            "reduction_stocks": len(red_sc),
            "regulatory_stocks": len(reg_sc),
            "label": f"近5日公告：减持类 {len(red_sc)} 只 · 问询/监管/异动类 {len(reg_sc)} 只",
        }
    except Exception:
        pass

    # 5) Honest status check of margin & lifting tables (NEVER fake 0!)
    margin_feed: dict[str, Any] = {"available": False, "status_label": "两融余额表暂未采集（0条记录，未用0值伪造）"}
    try:
        m_cnt = int(conn.execute(text("SELECT COUNT(*) FROM st_securities_margin")).scalar() or 0)
        if m_cnt > 0:
            m_row = conn.execute(
                text(
                    "SELECT trade_date, rzye, rzrqye FROM st_securities_margin "
                    "WHERE trade_date <= :td ORDER BY trade_date DESC LIMIT 2"
                ),
                {"td": td_str},
            ).fetchall()
            if m_row:
                rzye_yi = round(float(m_row[0][1] or 0.0) / 1e8, 1)
                delta_yi = (
                    round((float(m_row[0][1] or 0.0) - float(m_row[1][1] or 0.0)) / 1e8, 1)
                    if len(m_row) >= 2
                    else None
                )
                m_td = str(m_row[0][0])[:10]
                margin_feed = {
                    "available": True,
                    "trade_date": m_td,
                    "rzye_yi": rzye_yi,
                    "delta_yi": delta_yi,
                    "status_label": (
                        f"融资余额 {rzye_yi:,.1f} 亿"
                        + (f"（日变 {delta_yi:+.1f} 亿 · 截至 {m_td}）" if delta_yi is not None else f"（截至 {m_td}）")
                    ),
                }
    except Exception:
        pass

    # Overall objective game-theory tone
    if cf_tone == "danger" or selling_pressure["tone"] == "danger" or etf_pressure_hits >= 2:
        game_tone = "danger"
    elif cf_tone == "safe" and selling_pressure["tone"] != "danger":
        game_tone = "safe"
    else:
        game_tone = "warning"

    parts_sum = []
    if cf_today_main is not None:
        parts_sum.append(f"全市场主力 {cf_today_main:+.1f}亿 / 散户 {cf_today_sm:+.1f}亿")
    if lhb_seats["available"]:
        parts_sum.append(
            f"龙虎榜机构专用净额 {lhb_seats['inst_today_net_yi']:+.2f}亿（5日 {lhb_seats['inst_5d_net_yi']:+.2f}亿）"
        )
    parts_sum.append(
        f"炸板率 {selling_pressure['broken_zt_rate_pct']:.1f}%、冲高回落≥4% {selling_pressure['intraday_fade_count']} 只、大跌≤-7% {selling_pressure['crash_le_neg7_count']} 只"
    )

    return {
        "tone": game_tone,
        "lhb_seats": lhb_seats,
        "broad_etfs": {
            "items": broad_etf_items,
            "note": "仅记录核心宽基ETF二级市场成交量能相对20日均额的异动，不把二级成交等同于份额申赎或特定机构行为",
            "support_hits": etf_support_hits,
            "pressure_hits": etf_pressure_hits,
        },
        "main_vs_retail": main_vs_retail,
        "selling_pressure": selling_pressure,
        "notice_pressure": notice_pressure,
        "margin_feed": margin_feed,
        "summary": "；".join(parts_sum) + "。",
    }


# ---------------------------------------------------------------------------
# P2: Profit-Effect Migration + 5-Question Synthesis & Falsification Conditions
# ---------------------------------------------------------------------------
def _build_profit_migration_section(
    engine: Engine,
    td_str: str,
    capacity: dict[str, Any],
    reg_env: dict[str, Any],
) -> dict[str, Any]:
    style_rows: list[dict[str, Any]] = []
    try:
        from server.engine.popularity_board import build_popularity_board

        pb = build_popularity_board(engine, requested_date=td_str, scope="non688", limit=10)
        for st in pb.get("styles") or []:
            r10 = _sf(st.get("avg_next_pct"))
            r5 = _sf(st.get("avg_next_5d_pct"))
            delta = _sf(st.get("momentum_delta_pct"))
            if delta is None and r5 is not None and r10 is not None:
                delta = round(r5 - r10, 2)
            if delta is not None and delta >= 0.25:
                trend, trend_tone = "升温↗", "safe"
            elif delta is not None and delta <= -0.25:
                trend, trend_tone = "退温↘", "danger"
            else:
                trend, trend_tone = "平稳→", "neutral"
            style_rows.append({
                "id": st.get("id"),
                "name": st.get("name"),
                "short": st.get("short"),
                "color": st.get("color"),
                "avg_next_10d_pct": _sround(r10, 2),
                "avg_next_5d_pct": _sround(r5, 2),
                "momentum_delta_pct": _sround(delta, 2),
                "avg_win_rate": _sround(st.get("avg_win_rate"), 1),
                "trend": trend,
                "trend_tone": trend_tone,
            })
    except Exception:
        pass

    # Match active empirical 7-year migration regimes
    matched_regimes: list[dict[str, Any]] = []
    vs20 = _sf(capacity.get("vs_20d_pct"), 0.0) or 0.0
    max_st = int(reg_env.get("max_streak") or 0)

    if vs20 >= 15.0:
        matched_regimes.append({"key": "expand_amt_ge_15pct", **EMPIRICAL_7Y_MIGRATION["expand_amt_ge_15pct"]})
    elif vs20 <= -15.0:
        matched_regimes.append({"key": "shrink_amt_lt_neg15pct", **EMPIRICAL_7Y_MIGRATION["shrink_amt_lt_neg15pct"]})

    if max_st <= 3:
        matched_regimes.append({"key": "height_suppressed_le3", **EMPIRICAL_7Y_MIGRATION["height_suppressed_le3"]})
    elif max_st >= 6:
        matched_regimes.append({"key": "height_open_ge6", **EMPIRICAL_7Y_MIGRATION["height_open_ge6"]})
    else:
        matched_regimes.append({"key": "height_normal_4_5", **EMPIRICAL_7Y_MIGRATION["height_normal_4_5"]})

    hot_styles = sorted(
        [s for s in style_rows if (s.get("avg_next_5d_pct") if s.get("avg_next_5d_pct") is not None else (s.get("avg_next_10d_pct") or -9)) > 0],
        key=lambda x: -(x.get("avg_next_5d_pct") if x.get("avg_next_5d_pct") is not None else (x.get("avg_next_10d_pct") or -9)),
    )[:3]
    cooling_styles = [
        s for s in sorted(
            style_rows,
            key=lambda x: (x.get("avg_next_5d_pct") if x.get("avg_next_5d_pct") is not None else (x.get("avg_next_10d_pct") or 0)),
        )
        if (s.get("avg_next_5d_pct") if s.get("avg_next_5d_pct") is not None else (s.get("avg_next_10d_pct") or 0)) < 0
    ][:3]

    if hot_styles:
        hot_names = "、".join(f"{s['short']}({(s['avg_next_5d_pct'] if s['avg_next_5d_pct'] is not None else s['avg_next_10d_pct']):+.2f}%)" for s in hot_styles)
        cool_names = "、".join(f"{s['short']}({(s['avg_next_5d_pct'] if s['avg_next_5d_pct'] is not None else s['avg_next_10d_pct']):+.2f}%)" for s in cooling_styles) or "无明显负反馈"
        summary = f"近5日/10日实盘风格中，赚钱效应领跑：{hot_names}；负反馈偏弱：{cool_names}。"
    else:
        summary = "近期各交易风格均偏弱或缺少正反馈，宜严控出手频率、等待增量资金确认主线。"

    tone = "safe" if (len(hot_styles) >= 2 and vs20 > -15.0) else ("danger" if (not hot_styles or vs20 <= -15.0) else "warning")
    return {
        "tone": tone,
        "basis_note": "8大流派基于 144 模型非688范围最近5日 vs 10日候选股次日收盘均涨幅（含隔夜、未扣交易成本）；条件推演基于近7年样本内外 T+1开盘→T+3收盘统计。",
        "style_rows": style_rows,
        "hot_styles": hot_styles,
        "cooling_styles": cooling_styles,
        "matched_regimes": matched_regimes,
        "summary": summary,
    }


def _build_five_questions_and_falsification(
    calendar: dict[str, Any],
    capacity: dict[str, Any],
    capital_game: dict[str, Any],
    reg_env: dict[str, Any],
    migration: dict[str, Any],
) -> tuple[list[dict[str, str]], list[str]]:
    amt_wy = _sf(capacity.get("amount_wan_yi"), 0.0) or 0.0
    vs20 = _sf(capacity.get("vs_20d_pct"), 0.0) or 0.0
    next_td = calendar.get("next_trade_date") or "下一交易日"

    q1 = calendar.get("summary") or "常规交易窗口，暂未见显著节假日/季末资金抽血。"
    q2 = (
        f"当前 {amt_wy:.2f} 万亿属「{capacity.get('tier_label', '—')}」，"
        f"{capacity.get('supported_mainlines', '')}。{capacity.get('style_guidance', '')}。"
    )
    q3 = capital_game.get("summary") or "暂无资金博弈数据。"
    q4 = (
        f"监管温度「{reg_env.get('label', '—')}」，最高连板 {reg_env.get('max_streak', 0)} 板，"
        f"触发/逼近严重异动 {int(reg_env.get('triggered_count', 0)) + int(reg_env.get('danger_count', 0))} 只。{reg_env.get('advice', '')}"
    )
    hot_txt = "、".join(s["short"] for s in (migration.get("hot_styles") or [])[:2]) or "观望等待新主线"
    regime_take = (migration.get("matched_regimes") or [{}])[0].get("takeaway", "")
    q5 = f"近期资金正向反馈集中在【{hot_txt}】。{regime_take}"

    questions = [
        {"q": "① 未来的钱会变多还是变少？", "a": q1},
        {"q": "② 这些钱能支撑什么规模的行情？", "a": q2},
        {"q": "③ 谁在兑现抛压、哪里有真实承接？", "a": q3},
        {"q": "④ 当前环境下什么交易模式受限？", "a": q4},
        {"q": "⑤ 下一批资金可能去哪？（附证伪条件）", "a": q5},
    ]

    # Explicit, concrete next-day falsification triggers with hard thresholds
    floor_wy = round(max(0.85, amt_wy * 0.82), 2) if amt_wy > 0 else 1.0
    falsifications = [
        f"量能证伪：若 {next_td} 预估/全天成交额跌破 {floor_wy:.2f} 万亿（较今日缩量 >18%），说明增量回流假设失效，退回低仓防守。",
        f"广度与承接证伪：若 {next_td} 红盘率跌破 35% 或炸板率升破 40% 且跌停 ≥15 只，说明承接转弱，停止追涨只守核心。",
        f"风格迁移证伪：若当前领跑流派（{hot_txt}）次日首笔反馈转负且最高连板继续压回 ≤3 板，则放弃短线接力，切换回主线首阴低吸或现金等待。",
    ]
    if vs20 <= -15.0:
        falsifications[0] = (
            f"缩量反转确认（反向证伪）：若 {next_td} 成交额重新放量突破 {round(amt_wy * 1.18, 2):.2f} 万亿且红盘率 ≥60%，"
            "则当前缩量防守判断解除，可恢复正常节奏。"
        )
    return questions, falsifications


def _resolve_target_date(conn: Connection, requested_date: str | None) -> tuple[str, str, list[str]]:
    rows = conn.execute(
        text(
            "SELECT DISTINCT trade_date FROM sm_index_kline "
            "WHERE k_type = 1 AND index_code = '000001' ORDER BY trade_date DESC LIMIT 90"
        )
    ).fetchall()
    dates_desc = [str(r[0])[:10] for r in rows]
    if not dates_desc:
        raise ValueError("尚无可用日线交易日数据")
    latest = dates_desc[0]
    if requested_date and requested_date in dates_desc:
        td = requested_date
        idx = dates_desc.index(td)
        return td, latest, dates_desc[idx:]
    return latest, latest, dates_desc


def build_market_behavior_context(
    engine: Engine,
    *,
    requested_date: str | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Build the complete Five-Dimension Market Behavior & Capital Context snapshot."""
    with engine.connect() as conn:
        td_str, latest_str, dates_desc = _resolve_target_date(conn, requested_date)

    cache_key = f"{td_str}|{latest_str}"
    ttl = _CACHE_TTL_LATEST if td_str == latest_str else _CACHE_TTL_HIST
    now_m = monotonic()
    if not force:
        with _CACHE_LOCK:
            hit = _CONTEXT_CACHE.get(cache_key)
            if hit is not None and (now_m - hit[0]) < ttl:
                _CONTEXT_CACHE.move_to_end(cache_key)
                return hit[1]

    d21 = dates_desc[min(20, len(dates_desc) - 1)]
    with engine.connect() as conn:
        calendar = _build_funding_calendar_section(conn, td_str)

        # 21-day total A-share market turnover (indexed by idx_date_ktype)
        amt_rows = conn.execute(
            text(
                "SELECT trade_date, SUM(amount)/1e8 AS amt_yi FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :d21 AND :td "
                "AND close > 0 AND amount > 0 "
                "AND (stock_code LIKE '00%' OR stock_code LIKE '30%' OR stock_code LIKE '60%' OR stock_code LIKE '68%') "
                "GROUP BY trade_date ORDER BY trade_date ASC"
            ),
            {"d21": d21, "td": td_str},
        ).fetchall()
        daily_amts = [(str(r[0])[:10], float(r[1] or 0.0)) for r in amt_rows]

        # Single fetch of target day A-share bars (~5,500 rows, ~35ms)
        today_rows = conn.execute(
            text(
                "SELECT stock_code, short_name, open, high, low, close, pre_close, amount, change_pct "
                "FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 AND trade_date = :td AND close > 0 "
                "AND (stock_code LIKE '00%' OR stock_code LIKE '30%' OR stock_code LIKE '60%' OR stock_code LIKE '68%')"
            ),
            {"td": td_str},
        ).fetchall()

        name_map = {str(r[0]).strip().zfill(6): str(r[1] or r[0]).strip() for r in today_rows}
        amts_sorted = sorted((_sf(r[7], 0.0) or 0.0 for r in today_rows), reverse=True)
        tot_amt_raw = sum(amts_sorted)
        top50_share_pct = (sum(amts_sorted[:50]) / tot_amt_raw * 100.0) if tot_amt_raw > 0 else 0.0

        capacity = _build_market_capacity_section(daily_amts, top50_share_pct)
        reg_and_sell = _scan_market_anomalies_and_streaks(conn, td_str, dates_desc, today_rows)
        reg_env = reg_and_sell["regulatory_env"]
        capital_game = _build_capital_game_section(conn, td_str, dates_desc, reg_and_sell["selling_pressure"], name_map)

    migration = _build_profit_migration_section(engine, td_str, capacity, reg_env)
    five_questions, falsifications = _build_five_questions_and_falsification(
        calendar, capacity, capital_game, reg_env, migration
    )

    payload: dict[str, Any] = {
        "status": "ok",
        "trade_date": td_str,
        "latest_trade_date": latest_str,
        "generated_at": datetime.now(CN_TZ).strftime("%Y-%m-%d %H:%M:%S"),
        "decision_boundary_note": "本五维驾驶舱为只读市场环境推演与异动风控提示，不自动改写 Plan B 5万纯股买卖信号与复利仓位。",
        "empirical_meta": EMPIRICAL_7Y_META,
        "funding_calendar": calendar,
        "market_capacity": capacity,
        "capital_game": capital_game,
        "regulatory_env": reg_env,
        "profit_migration": migration,
        "five_questions": five_questions,
        "falsification_conditions": falsifications,
    }

    with _CACHE_LOCK:
        _CONTEXT_CACHE[cache_key] = (monotonic(), payload)
        _CONTEXT_CACHE.move_to_end(cache_key)
        while len(_CONTEXT_CACHE) > _CACHE_MAX:
            _CONTEXT_CACHE.popitem(last=False)
    return payload
