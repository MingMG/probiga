# ProBigA 数据库存储基线、binlog 与存量清理提案（2026-12-20）

> 对应 `roadmap.md` **P0 数据安全** 与 `core_plan.md` **阶段 0（0.1 / 0.3 / 0.4 / 0.5）**。
> 所有数据均来自 2026-12-20 17:20–17:35（Asia/Shanghai）对本机生产 MySQL 8.4（`ProBigA-MySQL84`，数据目录 `E:\MySQL84\Data`）的只读实测；不包含任何连接串或密码。

---

## 1. 阶段 0.1：2026-12-20 存储基线

### 1.1 磁盘剩余空间（2026-12-20 实测）

| 盘符 | 已用 (GB) | 剩余 (GB) | 说明 |
|---|---:|---:|---|
| C: | 159.63 | 39.45 | 系统盘 |
| D: | 273.24 | 26.76 | MySQL 软件与配置文件 `D:\MySQL84\config\my.ini`、QMT 客户端 |
| **E:** | **415.24** | **15.96** | **生产 MySQL 数据目录 `E:\MySQL84\Data`（342 GB 物理文件）** |

### 1.2 数据库逻辑容量（`information_schema.tables`）

| 库名 | 表数 | 数据+索引 (GB) | 碎片 `data_free` (GB) |
|---|---:|---:|---:|
| `probiga` | 315 | 255.471 | 2.948 |
| `probiga_qmt_history` | 3 | 31.620 | 0.000 |
| `biga` | 10 | 6.339 | 0.000 |
| **合计** | **328** | **293.430** | **2.948** |

> 注：物理目录约 342 GB，高于逻辑 `data+index` 293.43 GB，差额来自 InnoDB tablespace 空洞、undo/redo/ibtmp 与日志。

### 1.3 Top 25 占用表（2026-12-20 基线）

| # | 库名 | 表名 | 估算行数 | 数据 (GB) | 索引 (GB) | 合计 (GB) | 平均行长 (B) |
|---:|---|---|---:|---:|---:|---:|---:|
| 1 | `probiga` | `sm_stock_minute` | 231,560,583 | 66.016 | 17.569 | 83.585 | 306 |
| 2 | `probiga` | `st_strategy_governance_audit` | 108,511 | 65.481 | 0.048 | 65.529 | 647,954 |
| 3 | `probiga_qmt_history` | `qmt_local_stock_minute` | 116,011,294 | 30.376 | 0.000 | 30.376 | 281 |
| 4 | `probiga` | `st_pit_source_coverage` | 391,979 | 19.037 | 0.649 | 19.686 | 52,147 |
| 5 | `probiga` | `sm_stock_capital_flow_min` | 62,825,302 | 11.925 | 3.128 | 15.052 | 203 |
| 6 | `probiga` | `qmt_datadir_minute_stage` | 46,535,986 | 9.519 | 4.485 | 14.004 | 219 |
| 7 | `probiga` | `sm_stock_minute_gm` | 135,277,191 | 12.850 | 0.000 | 12.850 | 101 |
| 8 | `probiga` | `st_formal_analysis_artifact` | 107,794 | 12.589 | 0.000 | 12.589 | 125,395 |
| 9 | `probiga` | `si_notice_eastmoney` | 8,227,709 | 3.960 | 1.649 | 5.609 | 516 |
| 10 | `probiga` | `sm_stock_kline` | 7,699,856 | 3.372 | 1.240 | 4.612 | 470 |
| 11 | `probiga` | `sm_rt_quote_snapshot` | 19,763,820 | 3.355 | 0.000 | 3.355 | 182 |
| 12 | `biga` | `a_share_daily_sina` | 7,011,916 | 2.669 | 0.000 | 2.669 | 408 |
| 13 | `biga` | `a_share_daily_sina2` | 6,601,041 | 2.519 | 0.000 | 2.519 | 409 |
| 14 | `probiga` | `stock_analysis_result` | 684,987 | 1.630 | 0.074 | 1.704 | 2,554 |
| 15 | `probiga` | `sm_index_minute` | 8,121,173 | 1.397 | 0.265 | 1.662 | 184 |
| 16 | `probiga` | `sm_concept_east_minute` | 5,964,350 | 1.080 | 0.410 | 1.490 | 194 |
| 17 | `probiga` | `st_alpha_forecast_v3` | 193,731 | 1.290 | 0.000 | 1.290 | 7,149 |
| 18 | `probiga_qmt_history` | `qmt_local_stock_kline` | 3,840,949 | 1.242 | 0.000 | 1.242 | 347 |
| 19 | `biga` | `a_share_daily_sina_copy1` | 7,019,824 | 1.151 | 0.000 | 1.151 | 176 |
| 20 | `probiga` | `sm_dividend_source_snapshot` | 78 | 1.030 | 0.000 | 1.030 | 14,176,150 |
| 21 | `probiga` | `st_pit_finance_revision` | 577,966 | 1.028 | 0.000 | 1.028 | 1,910 |
| 22 | `probiga` | `st_quote_event_v2` | 3,505,552 | 0.994 | 0.000 | 0.994 | 304 |
| 23 | `probiga` | `sm_dividend_source_revision` | 403,824 | 0.890 | 0.000 | 0.890 | 2,366 |
| 24 | `probiga` | `qmt_concept_member_snapshot` | 2,976,043 | 0.344 | 0.488 | 0.831 | 123 |
| 25 | `probiga` | `st_theme_signal_v3` | 246,750 | 0.632 | 0.000 | 0.632 | 2,749 |

### 1.4 增量跟踪计划

- 已部署 `tools/check_mysql_disk_space.py`（Windows 定时任务 `ProBigA MySQL Disk Monitor`），每日将空间与表容量快照写入 `st_strategy_center_config`（键 `_mysql_disk_monitor`）。
- 下一个交易日（**2026-12-21 周一收盘后 19:00**）自动记录第二点快照，起算最近 10 个交易日的真实日均增量与 E 盘预计写满日期。

---

## 2. 阶段 0.3：全量备份方案（当前状态：`BLOCKED`）

- 现状：本机 C/D/E 盘剩余空间均不足 40 GB，无法存放约 300 GB 的全量备份；用户已于 2026-12-20 明确暂不处理，后续由用户接入移动硬盘后再启动。
- 待备份盘就绪后的标准方案：使用 MySQL Shell `util.dumpSchemas(["probiga", "probiga_qmt_history", "biga"], <backup_dir>, {compression: "zstd", threads: 4, consistent: true})` 或 `mysqldump --single-transaction`，并在独立临时实例上做恢复演练与行数抽检，再挂入每日定时任务。

---

## 3. 阶段 0.4：binlog 启用提案（需用户确认，非交易时段执行）

- 当前配置（`D:\MySQL84\config\my.ini` L39–L47）：已配置 `skip-log-bin`，注释段中原本指向 `E:/MySQL84/Logs/mysql-bin`（**不可写回 E 盘**）。
- 建议方案：
  1. 将 binlog 目录放到**移动硬盘/备份盘**（或临时放到 `D:\MySQL84\Binlog`，当前 D 盘剩余 26.76 GB，3 天 binlog 估算约 3–9 GB，但建议仍以备份盘优先）。
  2. 修改 `D:\MySQL84\config\my.ini`：移除 `skip-log-bin`，启用：
     - `log-bin=<非E盘路径>/mysql-bin`
     - `log-bin-index=<非E盘路径>/mysql-bin.index`
     - `binlog-format=ROW`
     - `binlog-row-image=FULL`
     - `sync-binlog=1`
     - `max-binlog-size=256M`
     - `binlog-expire-logs-seconds=259200`（保留 3 天）
  3. 仅在**非交易时段（盘后或周末）**并经用户通过 `ask_question` 逐项批准后，重启 `ProBigA-MySQL84` 服务生效。

---

## 4. 阶段 0.5：存量清理提案（所有执行均须在 0.3 备份完成且用户逐表确认后进行）

| 表 / 库 | 当前大小 | 读写调用方（代码实证） | 保留策略与操作方式 | 预计回收 | 风险等级 | 回滚方式 |
|---|---:|---|---|---:|---|---|
| `probiga.st_strategy_governance_audit` | 65.53 GB | **写**：`strategy_governance.py`、`strategy_native_backtest.py`（已改外置指针，近期每行 ~1.0 KB）；**读**：`strategy_audit_heads.py`（`latest_head`/`recent_heads` 仅取每 `(entity_type, entity_key)` 最新行）、`strategy_performance.py`、`strategy_challenger_factory.py`、`autonomous_strategy_research.py`；**外键**：`st_strategy_funding_checkpoint`（0行）、`st_strategy_funding_daily_fact`（0行） | **绝不直接 `OPTIMIZE TABLE`**（E 盘剩余空间不够）。新建同结构表，保留：全部非 `NATIVE_REPLAY` 行（约 1.9 万行，<50 MB）+ 每个 `NATIVE_REPLAY` `entity_key` 最新 1 行（341 行）+ 任何被外键引用的 `audit_id`；核验无误后原子 `RENAME TABLE` 切换并删除旧表 | **~64–65 GB** | 低–中（需停调度维护窗口、核验外键与 `latest_head`/`strategy_performance` 查询） | 先完整导出整表到备份盘；切换前旧表先改名保留，验收通过后再 `DROP` |
| `probiga.qmt_datadir_minute_stage` | 14.00 GB | **写/清**：`integrations/qmt/datadir_import.py`（已有 `cleanup_committed_stage_rows` 按已完成批次清理）；**读**：`qmt_datadir_minute_coverage.py`、`qmt_datadir_progress.py`。核查 `qmt_datadir_import_partition`：144 个已完成、10 个历史失败、6 个历史卡住 `RUNNING`（2–11 月） | 确认无运行中的分钟导入任务后，导出到备份盘，仅保留未完成近期分片（或无未完成任务时 `TRUNCATE TABLE` / 换表） | **~13.5–14.0 GB** | 低（已提交数据均已在 `sm_stock_minute`，未提交日可由本地 QMT datadir 重导） | 先导出到备份盘，或由本地 QMT 缓存重新导入 |
| `probiga.sm_stock_minute_gm` | 12.85 GB | **写**：无活跃写入方；**读**：仅 `server/common/minute_data.py` 在 `MINUTE_DATA_SOURCE=gm/myquant` 时读取。生产 `.env` 实证均为 `MINUTE_DATA_SOURCE=legacy`（读 `sm_stock_minute`）。数据区间停留在 `2025-12-16 ~ 2026-06-12`（`sm_stock_minute` 已覆盖 `2026-01-05` 至今） | 先完整导出到备份盘，再 `DROP TABLE sm_stock_minute_gm` | **12.85 GB** | 极低（仅 `2025-12-16 ~ 2025-12-31` 两周分钟线移出在线库，保留在冷备） | 从备份盘单表恢复 |
| `biga` 库（10 张表） | 6.34 GB（物理 ~8 GB） | **业务代码**（`server/`、`biz/`、`integrations/`、`acquisition/`）：**零引用**。**运维脚本**：`tools/build_mysql84_final_data_manifest_config.py` L42、`tools/prepare_strategy_governance_schema.py` L1447、`tools/secondary_edge/cold_database.py` L647 硬编码了 `"biga"` 校验清单。内容为 2026-10-04 从 MySQL 5.5 迁入的历史 `a_share_daily_sina*` 副本 | 先导出整库到备份盘；同步提交代码将上述 3 处脚本的必选库清单移除 `biga`；再 `DROP DATABASE biga` | **~6.3–8.0 GB** | 低（前提是先更新 3 处校验脚本） | 从备份盘恢复 `biga` 库并回退 3 处脚本 |
| `probiga.st_pit_source_coverage` | 19.69 GB | **核心 PIT 审计链**：`pit_facts.py`、`qmt_announcement_pit.py`、`historical_announcement_read.py`、`formal_score_source_evidence.py`、`exposure_risk_watch.py`、`strategy_native_backtest.py` 均在高频读取。其中 `cninfo.announcement` 32.8 万行、`eastmoney.finance.mainfinadata.direct` 4.4 万行、`probiga.finance.atomic_batch` 273 行（2.07 GB） | **建议暂不删除**。前 4 项已可回收 **~97–100 GB**；若后续仍需瘦身，应优先改为 `payload_json` 压缩或仅按 PIT 规则裁剪超限的 `probiga.finance.atomic_batch`（~1.9 GB） | 0 GB（暂保留） | **高**（直接破坏历史 PIT 回测证明链） | — |
| `probiga.st_formal_analysis_artifact`（附核查） | 12.59 GB | `FormalAnalysisStore` 外置压缩存储，被 `st_formal_analysis_checkpoint` 外键引用，且承接新 `NATIVE_REPLAY` 精简指针 | **保留**，随磁盘监控持续观察日增量 | 0 GB（暂保留） | 高（外键强引用） | — |

### 汇总结论

- **优先可安全回收空间合计：约 97–100 GB**（E 盘剩余空间可由 16 GB 恢复至约 113–116 GB）。
- **前置门禁**：必须先完成阶段 0.3 备份（移动硬盘就绪后）并由用户对上述 4 项**逐表确认**，方可执行清理。
