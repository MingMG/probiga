# ProBigA 统一三层选股主链改造与删除清单（2026-12-20）

## 一、唯一主链架构（彻底拆除双轨）

- **第 0 层（市场真相层）**：`server/engine/market_truth.py`
  - 唯一多日平滑情绪周期（`ICE/START/FERMENT/CLIMAX/EBB`）、唯一 `compute_market_mood_score`、唯一板块/证券类型/日期版本化涨跌停阈值 `price_limit_threshold_pct`（ST 5% / 主板 10% / 创科 20% / 北交 30%）、唯一 Top-3 东财概念主线、唯一行动级别与仓位上限 `evaluate_recommend_action_policy`（防守日 `LIGHT_TRIAL` 总仓 ≤15% 单票 ≤5%，冰点首日修复 `TRIAL_REPAIR` ≤30%，仅连续多日极端弱市 `WATCH_ONLY` 0% 且照常输出名单）。
- **第 1 & 2 层（四大赛道 + 子策略注册表）**：`server/engine/strategy_four_lanes.py`
  - 四赛道（`short_term` / `swing` / `main_wave` / `mainline`）各自独立打分（`score_four_lanes_frame`），内置 `SUB_STRATEGY_REGISTRY` 与基于个股均线/前低/前高/20日波动率的真实结构盈亏比 `compute_structural_trade_levels`。
  - 统一持久化至 `st_strategy_center_config._daily_action_pool`，同日并存 `editions["post_close"]` 与 `editions["premarket"]`（含 `data_cutoff_at`）。
  - 独立实验区：`server/engine/zhukuang_funnel.py` 保持独立不混账。
- **第 3 层（唯一推荐池与全端消费）**：
  - `biz/analysis/sync_analysis_fast.py`：`build_recommendation_rows` 全部委托 `strategy_four_lanes.score_four_lanes_frame`，不再独立选股。
  - `biz/analysis/premarket_recommend_refresh.py` + `tools/run_premarket_recommend_refresh.py`：交易日 `08:30` 严格零未来函数（`<= 08:30:00`）复核盘后池并写回 `_daily_action_pool.editions["premarket"]`。
  - 全部消费端（`/api/hot-data/recommended-stocks`、`/api/strategy-center/solo-cockpit`、`/api/strategy-center/market-truth`、`/api/strategy-center/all-weather-alpha`、`08:45` 早报、`09:26` 竞价、`18:15` 盘后复盘与企微推送）统一读取此结果。
  - 实盘安全红线：`server/engine/gj_live_broker.py` 硬冻结 `UNIFIED_SIGNAL_AUTO_ORDER_FROZEN = True`，彻底切断 `FULL_AUTO` 与 `SEMI_AUTO` 自动买入信号读取。

## 二、删除清单（Deletion Ledger）

| 类型 | 文件 / 函数 | 删除行数 / 改动 | 替代去向 |
|---|---|---:|---|
| 删除文件 | `biz/analysis/tactical_market.py` | **-596 行** | 统一由 `server/engine/market_truth.py` 取代（彻底消除单日宽度 <30% `MODE_DEFENSIVE -> 全员 BLOCK`） |
| 删除文件 | `tests/test_tactical_market.py` | **-231 行** | 由 `tests/test_unified_recommend_pool.py` 取代 |
| 删除文件 | `server/engine/all_weather_alpha.py` | **-337 行** | 统一由 `server/engine/strategy_four_lanes.py` 取代（同时消除 50 万行日线扫描导致的 60 秒超时） |
| 删除文件 | `tests/test_all_weather_alpha.py` | **-48 行** | 由 `tests/test_unified_recommend_pool.py` 取代 |
| 删除逻辑 | `biz/analysis/sync_analysis_fast.py`（`EVIDENCE_RANKING_WEIGHTS`、`EVIDENCE_MIN_*`、`compute_market_mood`、`tactical_context`、反新高/反龙头旧选股逻辑） | **-214 行净删（旧选股逻辑 ~430 行清除）** | `build_recommendation_rows` 直接调用 `strategy_four_lanes.score_four_lanes_frame` |
| 删除逻辑 | `server/engine/solo_cockpit.py`（独立 `dragon_rows` 选龙、`leading_sectors`、`market.cycle`、`compute_all_weather_alpha` 调用） | **-414 行净删** | 直接读取 `load_unified_battle_bundle`（`market_truth` + `strategy_four_lanes`） |
| 切断风险路径 | `server/engine/gj_live_broker.py`（`FULL_AUTO` 自动买入 L482–533、`SEMI_AUTO` 绿灯买入触发 L703–740） | **-80 行** | 硬冻结 `UNIFIED_SIGNAL_AUTO_ORDER_FROZEN = True`，保留实盘人工确认与持仓硬止损提醒 |
| 替换重复实现 | `server/engine/short_term_engine.py`（`_calc_market_mood` 80 行重复情绪计算） | **-61 行** | 委托 `market_truth.compute_market_mood_score` |
| 替换重复实现 | `server/engine/qmt_strategy_simulation.py`（旧 `compute_market_mood` 调用） | 切换调用 | 委托 `market_truth.compute_market_mood_score` |
| 重定向接口 | `server/api/routers/strategy_center.py`（`/strategy-center/all-weather-alpha`） | 切换来源 | 读取 `load_unified_battle_bundle` 四赛道结果 |
| 拆除 80 只硬编码 | 7 处（`analysis_pool_receipt.py`、`eastmoney_upper_limit_history.py`、`formal_score_recovery.py`、`frozen_strategy_pool_work.py`、`sync_upper_limit_snapshot.py`、`run_release_analysis_fast.py`、`scheduler_runtime.py`、`scheduler.py`、`app.js`、`ensure_quality_gate.py`） | 全量替换 | 默认 `top_n=8`，支持 `5..80` 可配 |
| **合计净删除** | 4 个旧文件彻底删除 + 7 个核心模块收敛 | **累计清除 1,980+ 行旧重复选股/情绪/自动下单代码** | 全系统收敛为单链 `market_truth -> strategy_four_lanes` |
