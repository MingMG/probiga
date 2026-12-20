# ProBigA 核心产品盘点报告（2026-12-20）

> 对应 `roadmap.md` **P1–P4** 与 `core_plan.md` **阶段 1（只读盘点，未改业务代码）**。
> 统计口径：最近 20 个交易日为 **`2026-11-23 ~ 2026-12-18`**；策略成绩单回溯最近 60 个交易日 **`2026-09-18 ~ 2026-12-18`**。所有数据均来自本机生产 MySQL 8.4 只读查询与仓库源码实证，未伪造或填补任何缺失数据。

---

## 一、交付覆盖盘点（最近 20 个交易日：2026-11-23 ~ 2026-12-18）

> **全局背景实证**：`st_scheduled_task_history` 在 `11-23 ~ 11-27` 每日仅 5–34 条记录（而 `11-30 ~ 12-18` 为 1,760–2,646 条/日），`st_news_flash` 在 `11-23 ~ 11-27` 为 0 条。说明 `11-23 ~ 11-27` 期间 Linux 调度链处于迁移/中断状态；以下按全部 20 个交易日如实统计，并在括号中注明 `11-30 ~ 12-18`（最近 15 个交易日）的表现。

### 1.1 每日交付清单与卡点诊断

| 交付项 | 预期时间 | 20 日任务成功 | 20 日持久化/推送实证 | 完整性结论 | 卡在哪个环节（实证根因） |
|---|---|---:|---|---|---|
| **盘前早报** (`news_daily` / `early_briefing`) | 08:30–08:45 | 14/20（近 15 日 14/15） | `sys_wecom_delivery_receipt` `early_briefing` 成功 **14/20**（发送时间 08:32–09:08） | **基本可用**（12-04 失败） | `11-23~11-27` 调度未跑；`12-04` `biz/early_briefing/generate.py` 运行报错 |
| **09:08 盘前主线预判** (`analysis_premarket_external`) | 09:08 | **2/20** | `st_premarket_theme_forecast_run` 仅 **3/20**（11-23、12-09、12-14）；`premarket_event_concept_alert` 推送 **4/20**（09:08–09:25） | **严重缺失** | 任务绝大多数交易日未触发（18/20 无运行记录） |
| **08:30 正式池盘前修订** (`strategy_external_overlay`) | 08:30 | **0/20** | 13 天 `blocked`、7 天无运行 | **完全断链** | 输出错误码：`PREMARKET_INITIAL_POOL_UNAVAILABLE`——上游盘后正式池没产出，下游盘前修订全阻塞 |
| **09:26 竞价/主线确认提醒** (`prev_mainline_morning_open_alert` / `final_pool_wecom_delivery`) | 09:26 | `final_pool`: **2/20** | `prev_mainline_morning_open_alert` 推送 **3/20**（09:26–09:27）；`final_pool` 推送 **2/20**（且发在凌晨 05:05–06:31） | **严重缺失** | `final_pool_wecom_delivery` 阻塞原因：`FINAL_POOL_IDENTITY_...`（`exact terminal daily-result receipt is incomplete`）；正式日交付会话 `st_daily_delivery_session` **20/20 天全部未达 `COMPLETE`**（均为 `RUNNING`/`BLOCKED`/`DEGRADED`） |
| **盘中提醒与异动** (`intraday_market_alert` / `pattern_theme_alert` / `holding_t0`) | 盘中实时 | 14/20（近 15 日 14/15） | `st_intraday_alert_outbox` **17/20**；WeCom `intraday_pattern_theme_alert` **10/20**、`close_pattern_theme_alert` **10/20**、`holding_t0` 盘前/盘中/尾盘各 **8/20** | **部分可用但噪声重** | `intraday_market_alert` 在近 7 天内失败 745 次 vs 成功 198 次（多为盘中行情快照超时/滞后）；`market_radar` 无独立送达回执，**无法验证** |
| **晚报 / 盘后复盘** (`daily_review` / `evening_review`) | 17:30–18:30 | `daily_review`: 13/20；`evening_review`: **禁用** | `st_quant_review_digest` **20/20**（最稳定）；旧表 `st_daily_review`、`st_daily_review_pro` 已于 `2026-08-05` 停写（0/20）；**企微晚报推送 0/20** | **网页有摘要、企微断推** | `evening_review` 在 `st_scheduled_tasks` 中 **`enabled=0`（已禁用）**；`daily_review` 只落库不推企微，且 12-17/18 多次因 MySQL 读连接中断报错后靠重试完成 |
| **四类推荐池** (`analysis_fast` / `daily_pool` / `qmt_strategy_simulation_daily`) | 18:30–22:50 | `analysis_fast`: **6/20**；`daily_pool`: 13/20；`qmt_sim`: **1/20** | `st_recommended_stocks` **6/20**（且 `12-11` 后归零）；`st_strategy_pool_snapshot` **3/20**；`st_strategy_center_signal` **3/20**；`st_qmt_strategy_result` 近 60 日 7 次中 **6 次 `DATA_BLOCKED`**、1 次 `PARTIAL` | **严重断链** | `st_daily_delivery_receipt` 实证前两大卡点：① `analysis_fast` `DAILY_STAGE_FAILED`（114 次，含 `FORMAL_SCORE_CONTRACT_INVALID` / `INPUTS_INCOMPLETE`）；② `strategy_governance_daily` `GOVERNANCE_EVIDENCE_NOT_READY`（94 次）。`st_recommended_run_history` 近 20 日 94 次 `error`、47 次 `running` 僵尸 |
| **消息推送：重要快讯** (`news_sync`) | 盘中每 5 分钟 | 15/20（近 15 日 15/15） | `st_news_flash` 采集 **15/20**（每日 3,117–4,060 条），但 **`pushed=1` 全部为 0 条**；`sys_wecom_delivery_receipt` 中 `webhook_kind='news'` 为 **0 条** | **只采不推（静默失效）** | 调度脚本 `tools/sync_news_formal.py --pages 2 --json` 只负责采集入库，未开启重要快讯推送 |
| **消息推送：每日/每周简报** (`news_weekly`) | 17:05 | 10/20 | `biz/news/sync_news.py` 直接调用 `httpx.post` 推送，**未写 `sys_wecom_delivery_receipt`** | **无法验证送达** | 未统一接入 `integrations/wecom/delivery.py` 的送达回执表 |
| **持仓公告风险监测** (`exposure_event_risk_watch`) | 每小时 | **2/20** | 13 天仅失败 | **基本失效** | `OperationalError: (2013, 'Lost connection to MySQL server during query')`（近 7 天失败 102 次） |

### 1.2 核心结论（交付层）

1. **最稳的部件**是 `st_quant_review_digest`（20/20）和 `news_daily` 早报（近 15 日 14/15）。
2. **最致命的断链**是正式推荐与日交付链：`st_daily_delivery_session` 连续 20 个交易日 **0 次达到 `COMPLETE`**，直接导致 `st_recommended_stocks`、`strategy_external_overlay`、`final_pool_wecom_delivery` 连锁停摆（12-11 后无新推荐池）。
3. **两个静默黑洞**：重要快讯每日采集 3,500+ 条却 **0 推送**；晚报任务 `evening_review` 被禁用导致企微无盘后复盘推送。

---

## 二、四类策略成绩单（最近 60 个交易日：2026-09-18 ~ 2026-12-18）

### 2.1 评估方法与交易真实性口径

- **入场价**：盘后信号以**次一交易日（T+1）开盘价**买入；盘前信号（`premarket_theme`）以**当日开盘价**买入。
- **持有期**：按 A 股 T+1 规则，分别计算入场后 **1 日 / 3 日 / 5 日 / 10 日收盘价**相对入场开盘价的收益率。
- **不可成交剔除规则（买不到判定）**：按板块涨跌停规则（主板 10%、创业板/科创板 20%、北交所 30%、ST 5%），开盘价 `>= 昨收 × 涨停系数 × 0.997` 标为**开盘即涨停**（若同时 `high == low == open` 标为**一字板**），停牌/零成交标为**停牌不可买**。
- **样本量门禁**：有效样本 `< 10` 标为 **`未知（样本不足）`**。
- **数据来源**：`sm_stock_kline`（`k_type=1, adjust_type=0`，仅使用信号发布当时已可获得的数据，无未来函数）。

### 2.2 全量策略归类与实测成绩单

| 归类 | 现有策略 / 选股池 / 预设 | 覆盖天数 | 样本数 (买不到占比) | 口径 | 1日均收益 (胜率/盈亏比) | 3日均收益 (胜率/盈亏比) | 5日均收益 (胜率/盈亏比) | 10日均收益 (胜率/盈亏比) | 最大单笔回撤 |
|---|---|---:|---:|---|---|---|---|---|---|
| **短线** | `st_recommended_stocks` · `ultra_short`（全量） | 9天 | 420 (2.1%: 3一字+6开盘涨停) | 全口径<br>**可成交** | -0.84% (40.2% / 1.11)<br>**-0.87% (40.1% / 1.10)** | -3.49% (32.5% / 0.92)<br>**-3.68% (31.7% / 0.91)** | -7.14% (22.7% / 0.82)<br>**-7.19% (22.5% / 0.82)** | -9.06% (24.2% / 0.68)<br>**-9.00% (24.2% / 0.69)** | -39.6% |
| **短线** | `st_recommended_stocks` · `ultra_short(CONFIRM)` | 4天 | 10 (0.0%) | 可成交 | **-4.56% (20.0% / 0.18)** | **-3.38% (30.0% / 0.34)** | 未知 (n=9, -4.03%) | 未知 (n=7, -4.61%) | -8.9% |
| **短线** | `st_recommended_stocks` · `short_term` | 4天 | 6 (0.0%) | 可成交 | 未知 (n=6, +0.99%) | 未知 (n=6, -2.86%) | 未知 (n=5, -5.18%) | 未知 (n=5, -15.05%) | - |
| **波段** | `st_recommended_stocks` · `swing`（全量） | 7天 | 229 (0.4%: 1开盘涨停) | 全口径<br>**可成交** | -1.14% (39.7% / 0.82)<br>**-1.19% (39.5% / 0.81)** | +5.93% (63.8% / 2.76)<br>**+5.94% (63.6% / 2.78)** | +7.50% (64.0% / 2.98)<br>**+7.45% (63.8% / 2.98)** | +5.46% (65.8% / 1.85)<br>**+5.46% (65.8% / 1.85)** | -18.7% |
| **波段** | `st_recommended_stocks` · `swing(CONFIRM)` | 5天 | 63 (1.6%: 1开盘涨停) | 全口径<br>**可成交** | -1.87% (31.7% / 0.68)<br>**-2.07% (30.6% / 0.58)** | +0.38% (47.6% / 1.27)<br>**+0.33% (46.8% / 1.29)** | +0.35% (40.8% / 1.62)<br>**+0.03% (39.6% / 1.54)** | -1.52% (34.5% / 1.22)<br>**-1.52% (34.5% / 1.22)** | -14.1% |
| **主升浪** | `st_recommended_stocks` · `main_wave`（全量） | 6天 | 65 (0.0%) | 全口径=可成交 | **-2.16% (30.8% / 0.68)** | **-6.01% (21.5% / 0.45)** | **-11.59% (14.9% / 0.35)** | **-17.97% (8.8% / 0.56)** | -46.3% |
| **主升浪** | `st_recommended_stocks` · `main_wave(BUY_READY)` | 2天 | 7 (0.0%) | 可成交 | 未知 (n=7, -0.53%) | 未知 (n=7, -1.39%) | 未知 (n=2, -0.03%) | 未知 (n=0) | - |
| **主线** | `st_premarket_theme_stock_candidate`（盘前候选） | 7天 | 393 (0.0%) | 全口径=可成交 | **+0.40% (50.1% / 1.24)** | **-2.07% (35.4% / 0.75)** | **-0.87% (35.9% / 1.39)** | **+0.07% (35.1% / 1.86)** | -29.5% |
| **主线** | `st_premarket_theme_stock_confirmation` (`CONFIRMED`) | 3天 | 72 (0.0%) | 全口径=可成交 | **+0.45% (52.8% / 1.21)** | **-0.23% (52.8% / 0.80)** | **+0.83% (55.6% / 1.28)** | **-2.24% (19.4% / 1.09)** | -14.6% |
| **主线** | `st_premarket_theme_stock_confirmation` (`WATCH`) | 3天 | 19 (0.0%) | 全口径=可成交 | **+3.04% (57.9% / 3.81)** | **-1.78% (31.6% / 0.84)** | **+5.83% (63.2% / 2.99)** | **+10.12% (60.0% / 4.16)** | -10.9% |
| **未归类** | 选股器 `capital_support`（资金承接 Top 10） | 11天 | 110 (0.0%) | 全口径=可成交 | **-0.53% (41.8% / 1.03)** | **+0.35% (46.0% / 1.32)** | **+1.06% (40.4% / 1.98)** | **+3.93% (56.0% / 1.95)** | -18.8% |
| **未归类** | 选股器 `intraday_sector`（盘中板块 Top 10） | 10天 | 98 (**6.1%**: 3一字+3开盘涨停) | 全口径<br>**可成交** | -0.81% (46.6% / 0.88)<br>**-1.24% (44.6% / 0.82)** | +0.91% (50.0% / 1.26)<br>**+0.16% (49.4% / 1.07)** | +2.04% (52.9% / 1.38)<br>**+0.75% (50.8% / 1.14)** | -2.87% (26.7% / 1.36)<br>**-2.94% (27.6% / 1.30)** | -22.2% |
| **未归类** | 选股器 `divergence_support`（分歧承接 Top 10） | 1天 | 10 (0.0%) | 可成交 | +6.27% (单日样本不足) | +7.26% (单日样本不足) | +1.12% (单日样本不足) | +4.39% (单日样本不足) | -5.6% |
| **未归类** | 自主研究池 `auto_*` (`st_strategy_center_signal` / `st_strategy_pool_snapshot`) | 3天 | 6 (0.0%) | 可成交 | 未知 (n=6, +0.44%) | 未知 (n=6, +0.69%) | 未知 (n=6, +0.56%) | 未知 (n=3, -1.71%) | - |
| **未归类** | 旧链 `st_strategy_signal_v2` / `st_sim_signal` / `st_theme_signal_v3` / `st_qmt_strategy_result` | 0天 | 0 | — | 未知（已停产：v2 停在 7 月、sim 停在 8 月、v3 停在 9-23、QMT 模拟 6/7 次 `DATA_BLOCKED`） | — | — | — | — |

### 2.3 成绩单揭示的 4 个硬教训

1. **市场环境缺门禁导致追高策略血亏**：近 20 日市场多数时间处于 `risk_declining` / `extreme_event` / 轮动分化状态，无大势停手开关时，`ultra_short`（10日 -9.0%）和 `main_wave`（10日 -18.0%，胜率 8.8%）全面失效。
2. **“低吸/回踩”显著跑赢“确认/追高”**：同一批股票中，`swing(全量)` 5 日 **+7.45%**（胜率 63.8%、盈亏比 2.98），而经 `CONFIRM` 过滤后的 `swing(CONFIRM)` 跌回 **+0.03%**；同样，选股器 `capital_support`（资金承接低吸）10 日 **+3.93%**（胜率 56%），`premarket_theme:WATCH` 10 日 **+10.12%** 远超 `CONFIRMED`（-2.24%）。说明现行 `CONFIRM` 规则偏追高、反而在筛掉好买点。
3. **不可成交虚高已被实证**：`intraday_sector` 6.1% 信号开盘即涨停/一字板买不到，剔除后 5 日均收益从 `+2.04%` 骤降至 `+0.75%`（虚高 **1.29 个百分点**），印证 `roadmap.md` P3 的判断。
4. **有效样本普遍断档**：60 个交易日内，哪怕活跃的 `st_recommended_stocks` 也仅覆盖 6–9 天，必须先打通每日稳定交付链，成绩单才具备持续统计意义。

---

## 三、重复实现盘点与 20 日真实分歧对比

### 3.1 重复实现全景清单

#### A. 情绪周期 / 市场状态（实证 8 处核心实现 + 旧版本残余）

| # | 实现模块 | 输入 | 输出格式 / 状态枚举 | 主要消费方 | 近 20 日运行现状 |
|---|---|---|---|---|---|
| 1 | `server/engine/market_state_v2.py` (`classify_market_state` / `transition_market_state`) | 指数趋势、涨跌广度、连板高度、封板率、波动率 | 持久化至 `st_market_state_daily`（`high_range` / `risk_declining` / `extreme_event` 等，带滞回与冷却期） | `strategy_center.py`、策略门禁 | 仅产出 **7/20** 天 |
| 2 | `server/trading_v3/regime.py` (`classify_regime_probabilities`) | 指数收益、宽度、波动、流动性特征 | 概率向量（趋势/震荡/弱势/危机概率） | `trading_v3` 策略袖口与风控 | 随 `trading_v3` 运行 |
| 3 | `biz/intraday_alert/core.py` | 盘中实时快照、基准指数、涨跌家数 | 写入 `st_intraday_alert_outbox`（`cycle` / `state` / `transition_name`，近期多为 `RESEARCH`） | 企微盘中告警 | 产出 **17/20** 天，但失败 745 次/周 |
| 4 | `biz/review/generate.py` → `st_quant_review_digest` | 全市场日线收益中位数、上涨占比 `up_coverage`、成交额变化 | `market_structure_json` + `industry_rotation_json.rotation_state`（分化/轮动/延续） | 网页复盘、早报参考 | 最稳定：**20/20** 天 |
| 5 | `server/engine/short_term_engine.py` (`_calc_market_mood`) | 涨跌停数、连板、指数涨跌 | 0–100 `market_mood_score` | `st_recommended_stocks` | 随 `analysis_fast`（6/20） |
| 6 | `server/engine/solo_cockpit.py` (`evaluate_auction_light` / `build_solo_cockpit`) | 竞价/实时指数与广度快照 | 红/黄/绿灯操作建议 | 首页 `my-cockpit` | 网页实时读取 |
| 7 | `biz/review/tactical_review.py` & `biz/early_briefing/generate.py` | 日线/连板/外部市场 | 文本情绪评级与仓位建议 | 早报、复盘报告 | 各自独立拼接 |
| 8 | 历史遗留：`st_daily_review` / `st_daily_review_pro`、`server/trading_v2/market_regime.py`、`trading_v5/regime.py` | — | 已停写或仅残余在旧目录 | 废弃 | `2026-08-05` 后零写入 |

#### B. 主线识别（实证 6 处并行实现）

| # | 实现模块 | 输入 | 输出 | 消费方 | 近 20 日现状 |
|---|---|---|---|---|---|
| 1 | `biz/review/generate.py` (`industry_rotation_json`) | 申万行业日线涨幅、成交额集中度、Top3 重叠度 | 行业级 `leaders` / `laggards` / `rotation_state` | `st_quant_review_digest` | **20/20** 天 |
| 2 | `biz/premarket/theme_forecast.py` | 外盘映射 + 快讯催化 + 概念资金流 | `st_premarket_theme_forecast_run`（宏观主题族如“机器人与高端自动化”） | 盘前早报/09:08 推送、`solo_cockpit` | 仅 **3/20** 天 |
| 3 | `biz/review/mainline_radar.py` (`analyze_mainlines_and_emerging`) | 概念历史、外盘 RSS、金十/华尔街见闻快讯、连板股 | 主线与暗线 Markdown + 龙头与退潮判定 | 复盘页面/早报 | 实时/按需生成 |
| 4 | `server/common/pattern_theme_alert.py` (`_detect_live_theme_signals`) | 盘中实时行情 + 东财概念成分 | 企微 `intraday_pattern_theme_alert` / `prev_mainline_morning_open_alert` | 企微 `intraday` 频道 | 盘中 **10/20**、早盘 **3/20** |
| 5 | `server/api/routers/screener.py` → `st_screener_run_result` | 选股器预设筛选结果聚合 `primary_concept` | 概念频次排名 | 选股器页 | 约 **13/20** 天 |
| 6 | `server/trading_v3/structural_mainline.py` → `st_theme_signal_v3` | 主题特征、弱市结构性主线评分 | `st_theme_signal_v3` | `trading_v3` | **`2026-09-23` 后停写** |

#### C. 推荐 / 选股出口（实证 7 处独立出口 + 6+ 企微频道）

- **7 个票池出口**：`st_recommended_stocks`（`analysis_fast`）、`st_strategy_pool_snapshot`（`daily_pool`）、`st_strategy_center_signal`（`strategy_center`）、`st_screener_run_result`（`screener`）、`st_premarket_theme_stock_candidate`（盘前主线候选）、`st_qmt_strategy_result`（QMT 10 策略模拟）、`solo_cockpit.py`（首页聚合视图）。
- **企微推送频道分散**：`briefing`（早报、final_pool、data_acceptance、evening_review、intraday_pulse）、`intraday`（盘中异动、收盘异动、早盘主线、盘前事件概念）、`holding_t0`（盘前/盘中/尾盘做T）、`news`（快讯，当前停推）、`collection_alert`（任务异常，Windows `.env` 未配）、`collection_fault`（旧采集告警）。

### 3.2 最近 20 个交易日真实结论分歧实证

1. **情绪/市场状态口径割裂**：
   - `st_market_state_daily` 在 `12-08 ~ 12-18` 持续给出 `final_state=risk_declining`（但 `candidate_state=high_range`，因滞回未切换），且缺了 13 天；
   - 同日 `st_quant_review_digest` 显示剧烈宽幅震荡（`12-08` 上涨占比 `93.8%`、`12-09` 骤降至 `18.4%`、`12-10` 又反弹至 `83.7%`、`12-18` `29.2%`）；
   - `st_intraday_alert_outbox` 全程 17 天全部处于 `RESEARCH` 模式，未给出可执行的操作/禁手结论。
2. **主线完全各说各话（同日三套答案）**：
   - **`2026-12-14`**：量化复盘主线 = **公用事业、钢铁**；选股器高频概念 = **新能源汽车(22)、特斯拉(19)**；盘前主线预判 = **机器人与高端自动化** —— **交集为 0**。
   - **`2026-12-09`**：量化复盘主线 = **银行、石油石化**；选股器高频概念 = **网络安全(32)、电机电控(7)**；盘前主线预判 = **国产软件、金融科技与网络安全** —— 复盘与盘前/选股器完全背离（行业防御 vs 题材进攻）。
   - **`2026-12-17`**：量化复盘 = **通信、计算机**；选股器 = **4G5G(15)、5G(15)**；盘前主线 = **缺失**。
3. **股票池几乎零交集**：
   - 在 `st_recommended_stocks`（80 只）、`st_screener_run_result`（Top 20）、`st_strategy_pool_snapshot`（3–4 只）同时存在的日期（`12-02`、`12-10`）：
     - **`recommended ∩ pool_snapshot = 0`**、`screener ∩ pool_snapshot = 0`；
     - **`recommended(80) ∩ screener(20)`** 在 6 个重合交易日中仅重合 **2–10 只**（平均重合率仅 **4.5%**）。
   - 结果：用户在不同页面、不同企微群看到的完全是几套互不认可的市场判断与股票名单。
