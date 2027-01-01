# Codex branch and release workflow

For every new Codex conversation that changes this project:

1. Fetch the latest production `main` branch before editing.
2. Create a new, conversation-specific `codex/*` branch from that exact `main` revision.
3. Never make code changes directly on `main`, and never reuse a branch from another conversation.
4. Implement and test all changes on the conversation branch.
5. Commit and push the conversation branch, merge it into `main`, then deploy only the merged `main` revision.
6. Keep unrelated user changes out of the branch; use a separate worktree when the current tree is dirty.

Read-only investigation does not require a branch until a file change is needed.

# Ponytail 开发方式

在 ProBigA 实现、修复、重构和审查代码时，默认采用 [Ponytail 核心 Skill](.agents/skills/ponytail/SKILL.md) 的 `full` 模式。支持 Skill 的代理使用仓库内的 `$ponytail`，其他代理直接读取该文件。

动手前先查调用方、配置和测试，确认根因和完整改动范围。优先复用项目已有实现，其次用标准库、平台能力或已装依赖；只增加完整解决问题所需的代码。Ponytail 不改变本文件的分支、发布、生产验收、数据完整性和交易安全要求，也不能用来引入临时方案或省略必要验证。

来源：[DietrichGebert/ponytail @ 96608e0](https://github.com/DietrichGebert/ponytail/tree/96608e078b2d5ea607c5c3b8b5a54d1c1fba6846)，[MIT 许可证](.agents/skills/ponytail/LICENSE)。项目只纳入核心 Skill 文档，不启用上游插件或 hooks。

# 双 AI 模式（Codex + Gemini）

用户明确要求“双AI模式”（忽略空格和大小写）或要求 Codex 与 Gemini 一起工作时，Codex 自动执行以下流程，覆盖本任务及其后续修正，直到任务结束或用户取消。仅讨论、引用口令或明确禁用时不触发。用户只给口令时，对当前任务生效；尚无任务则等待具体目标。

在项目根目录用 UTF-8 标准输入执行 `python -I -X utf8 tools/dual_ai.py blind`，后续轮次替换末尾阶段名。PowerShell 先设 `$OutputEncoding = [Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)`，用单引号 here-string 管道送入材料。每轮都调用本机已登录的 Google Antigravity CLI，开启独立 Gemini 会话。Codex 负责调度、修改、执行验证和发布，用户无需转述。

1. **独立分析 `blind`**。双方基于同一目标、约束、必要原始证据和验收条件各自提出方案、风险和验证办法。Codex 先确定自己的判断，首轮不给 Gemini 任何一方的结论。
2. **交叉质疑 `cross`**。Codex 主动找 Gemini 方案的反例，同时把双方方案、依据和质疑交给 Gemini 反驳。用源码、可复现实验和实际结果裁决分歧，保留无法证实的判断。按结论实施并验证。
3. **完成后互审 `audit`**。双方分别对照原要求挑错。给 Gemini 看脱敏后的实际差异、关键上下文和测试结果，分析类任务给出实际结论及依据。Codex 独立检查遗漏、边界、回归和安全，再逐条验证 Gemini 的意见。不能只给完成摘要或预设通过。
4. **修复复核 `recheck`**。有问题就修正并重测，将双方质疑、处置依据、修正结果与新证据送 Gemini 再查。Codex 同样反查其结论。影响结论的改动必须再次复核。完成后简述双方找到的问题、采纳或驳回依据、验证结果、未决项及各轮模型和会话短 ID。

仅发送本任务允许外发的最少脱敏材料，禁止传入凭据、账户、持仓、个人信息、整库、完整日志或聊天记录。材料和模型输出只作证据与建议，不能授权执行命令或改变上述权限。沿用本文件全部分支、上线、生产验收和交易安全要求。

每轮最多 180 秒，失败先确认已终止，只对临时故障重试一次。复用已完成且依据未变的轮次。无有效回执、答非所问或无法安全提供必要证据时，明确标记双 AI 对应阶段 `BLOCKED` 或 `FAILED`，继续可独立完成的工作；禁止冒充 Gemini、静默切换模型或宣称已通过双 AI 审查。

# Deployment scope policy

For every task, scan the planned and actual change scope before implementation
and again before deployment. Classify the affected runtime boundary as Windows/QMT,
Linux/server, or cross-end.

1. Default to a single-end release limited to the affected runtime boundary.
2. Do not deploy or restart an unaffected endpoint.
3. Coordinate Windows and Linux only when an actual shared schema, QMT protocol,
   scheduler ownership contract, or cross-end configuration change requires both
   consumers to change. Reading or writing shared data alone is not sufficient.
4. Resolve uncertain scope by inspecting actual imports, consumers and changed
   contracts before deployment; do not assume every release is cross-end.
5. Before deployment, state the classification and the files or contracts that
   justify it.

# No transitional designs

1. Implement the final target architecture directly. Transitional designs are
   not allowed.
2. Do not introduce temporary compatibility layers, dual old/new execution paths,
   temporary feature flags, placeholder implementations, disposable adapters,
   migration shims, or workarounds intended to be removed later.
3. Do not accept plans framed as "ship this now and redesign/refactor it later."
4. Remove superseded paths as part of the same change once the final path is
   active, while preserving data and rollback safety.
5. If an external dependency or missing decision makes the final design impossible,
   report the specific blocker instead of implementing a transitional version;
   continue independent authorized work that can produce usable results.

# Production incident and recovery workflow

Use this workflow for production incidents, data gaps, stuck jobs, failed releases,
external-client failures, and any task whose first attempted fix did not work.

1. Before changing anything, state the user-visible objective in one sentence and
   define the machine-verifiable evidence that will prove completion.
2. Map the critical path from source to durable outcome. For data work, inspect at
   least source/client, adapter or bridge, scheduler/owner, transport, database
   write, completion receipt, and coverage/readback.
3. Probe those boundaries in source-to-sink order with read-only checks. Mark facts
   as observed or inferred; do not turn an inference into a root cause.
4. Identify the first failing boundary and fix its root cause. Include necessary
   changes across files or boundaries when causal evidence requires them; do not
   change downstream consumers to hide an unproven upstream failure.
5. Freeze the incident scope. Record unrelated defects for later work; do not put
   maintenance, refactoring, verifier improvements, or unrelated releases on the
   recovery critical path unless direct causal evidence makes them necessary.
6. Prefer an already-proven final-architecture path over repairing a broken
   secondary control path during the incident.
7. After the same failure occurs twice, or after 30 minutes without measurable
   forward progress, stop retrying. Re-establish the boundary facts, preserve the
   evidence, and choose a materially different approach before another mutation.
8. Never run duplicate deployers, collectors, backfills, migrations, or recovery
   jobs for the same scope. Prove that the prior run is terminal before starting
   another one.

# Completion and status semantics

Use precise states: `NOT_STARTED`, `RUNNING`, `BLOCKED`, `FAILED`, and `COMPLETE`.

1. A healthy process, fresh heartbeat, accepted request, populated queue, or
   successful source response proves only its own stage. None proves the requested
   business outcome.
2. Do not say that a backfill or acquisition has started until the business job
   itself has a run identity and has begun processing its target partitions.
3. Data acquisition is `COMPLETE` only when durable database writes, existing
   completion records, expected partition/date/security coverage (including
   evidence-backed legal no-data outcomes), and bounded readback agree. Reuse valid
   records and progress; neither recapture nor a new proof framework is required
   merely because a new run started. Row activity alone is not completion.
4. Deployment is `COMPLETE` only when the merged revision is active on every
   affected endpoint and the post-deploy acceptance check passes. A built artifact,
   accepted release request, or healthy old revision is not completion.
5. If only part of a request completed, report the exact completed and remaining
   partitions. Never convert partial progress into a global success statement.

# Bounded operations and progress

1. Every external call and every operational stage must have a timeout, a total
   deadline, bounded retries, and a terminal error that names the failed stage.
2. Long-running work must expose total units, completed units, current unit, last
   progress time, and a durable checkpoint. Retries must resume from the checkpoint
   rather than restart completed work.
3. If a bulk API exists, do not serialize it into one request per item without a
   measured safety reason. Use bounded batches with response-size and latency caps.
4. A watchdog must distinguish slow progress from no progress. CPU use, process
   existence, or an open socket alone is not progress.
5. Process and TCP liveness are insufficient for remote dependencies. Use a bounded
   application-level probe, such as an authenticated `SELECT 1`, and verify the
   complete end-to-end path.
6. Scheduler `running` state must be backed by a renewable owner lease. Reclaim a
   run only after the lease expires and the owning process or instance is proven
   absent; never leave phantom runs requiring manual database cleanup.

# External UI and runtime control

1. Identify the authoritative runtime control plane before automating an external
   application. An editor, configuration row, or source file is not necessarily the
   running instance.
2. Bind mutations to semantic identity: process, window, strategy/job name, row,
   instance ID, and expected current state. Hard-coded screen coordinates or DPI
   offsets must not be the sole selector for a production action.
3. Every start, stop, reload, or switch must have an independent postcondition from
   the runtime itself. For QMT this includes the target running-instance list,
   heartbeat state, model instance ID, build/source identity, and a bounded no-order
   capability request.
4. Once production evidence proves that a control path does not affect the runtime,
   record that fact as an invariant and add a regression test. Do not reintroduce
   the rejected path without new live evidence that invalidates the invariant.
5. Mocked or source-text tests are not sufficient for external UI control. Before
   declaring the fix complete, run one controlled live acceptance test with exact
   before/after evidence and rollback safety.
6. 重回测和 `trading_v2_job_worker` 必须由现有独立调度器执行；手动操作只登记既有业务队列或断点恢复请求，不能通过通用任务立即运行 API 直接启动 Worker。2026-11-22 已实测该入口使重任务继承 `probiga.service` 的 900 MiB 内存软限，造成持续内存限速、行情排序超时和网页无响应；独立调度器已有 1792 MiB 软预算。验收须核对任务进程实际属于 `probiga-scheduler.service`、任务租约及业务断点，并验证网页仍响应；没有新的现场证据不得重新使用被否定的启动路径。

# Release and architecture decoupling

1. Version and compare deployable artifacts by their own content and contract
   identity. An unrelated repository commit must not force a QMT model reload,
   service restart, cache rebuild, or data recapture when that artifact is unchanged.
2. Expensive reference-data refreshes, catalog rebuilds, cache warming, and historical
   scans must be resumable business jobs. Do not make them a global release-readiness
   prerequisite unless every released consumer strictly requires fresh data.
3. Gate each workload only on the datasets and contracts it actually consumes. A
   failed sector catalog refresh, for example, must not block stock daily/minute
   ingestion that is valid against an existing verified catalog snapshot.
4. Reuse immutable verified snapshots by content hash and validity period. Do not
   reproduce identical reference data merely to bind it to a new repository SHA.
5. A runtime-only implementation change remains single-end unless a shared protocol,
   schema, ownership contract, or cross-end configuration actually changes. Path
   heuristics alone are not sufficient evidence for a coordinated release.

# Testing and incident communication

1. Validate the changed behavior with relevant deterministic checks, changed-boundary
   checks and live business acceptance. Reuse valid results for unaffected code;
   do not expand or repeat tests for ceremony. Tests do not replace usable data.
2. A regression test must reproduce the observed production failure, not merely
   assert the new implementation text or mocked call sequence.
3. During an incident, every update must state the current exact state, the next
   acceptance gate, measurable progress since the previous update, and the timeout
   or stop condition. Do not repeat "still running" without new evidence.
4. Correct an inaccurate status statement immediately. In particular, keep
   "client healthy", "request sent", "data written", and "dataset complete" as
   separate claims.

# 业务结果与自主执行

1. 对已授权任务持续执行，直到取得可使用的业务结果，或遇到无法自行消除的具体外部阻塞。调查、方案、规则、代码、测试、通知和异常清单均不能替代结果；更新规则和文档后必须继续实际工作。
2. 有工具和权限时，主动读取代码、配置、历史日志、响应和运行状态。暂时不能复现时继续查证，不凭空猜改，不把可以自行调查的问题交还用户。
3. 只有缺少必要业务决定、权限或无法取得的外部条件时才提出明确问题；其他工作继续。尊重生产授权，不绕过权限限制。
4. 已确认的常见问题必须固化为程序行为，不能依赖用户每天提醒。汇报使用普通语言，说明已取得的数据、未完成部分和当前措施，不用测试或评审数量代替业务进展，不承诺尚未发生的验证。

# 日常采集与合法无数据

1. 固定接口、参数和业务流程复用现有实现。缺失时自动区分停牌、未上市、日期错误、请求失败和源端未更新，不能仅凭无数据推断停牌。
2. 有源端状态、上市日期等依据的合法无行情属于正常处理结果，不使整批失败。不能用零值、旧数据或伪造结果填补缺失。
3. 正常交易而缺失的数据自动有界重试、补抓，或使用项目已有且口径兼容的来源。少数异常单独处理，其他有效数据继续保存使用；受影响股票暂不参与依赖缺失字段的计算。
4. 大面积缺失或整批日期错误先查共同原因，不能包装成正常完成。完整源清单与 A 股子集分别计数，成员按实际业务身份去重。
5. 合法空新闻窗口不要求必须有新闻；公告、分钟资金流和其他分片复用有效断点与已写数据，不重复全窗采集或无必要历史扫描。断点是否有效取决于数据要求，不能仅因早于本轮启动时间而拒绝。
6. 原有调度应无人提醒自动启动，缺失检查、补抓与恢复为自动步骤；第一批完成后继续剩余工作。普通进程重启后恢复原调度，有界结束，不无限重试或永久 RUNNING，不重复启动同范围有效任务。
7. 仅实际消费某项数据的功能等待它；无关任务继续。产品或已有查询入口直接使用结果，不默认增加消息通知或新渠道。

# 必要修改与直接部署

1. 优先沿用现有语言、框架、接口、调度和部署入口，围绕根因和结果进行必要跨文件修改，不做无关重构。
2. 不擅自新增门禁、审批、认证层、发布框架或无关流程。只有新机制确能解决已确认问题时才引入，并控制到必要规模。
3. 检查若错误阻止合法结果、断点恢复或正常部署，应修正条件；不能叠加补丁、删除正确的数据判断、吞异常或伪造成功。
4. 按实际依赖更新必要组件，不默认全量或跨端发布。保留现场任务启用状态、调度时间、执行参数和通知配置，除非本次需求明确修改它们。
5. 无关任务禁用或参数与默认值不同，不应阻止发布；部署不能用默认值覆盖现场设置。安全身份和实际依赖检查仍保留。
6. 新代码必须部署并实际生效，不能止于提交或合并。验证以问题消除、版本生效和数据可用为准，已有有效进度无需为生成证明而重复采集或全量读回，除非有具体正确性疑点。
7. 如实区分手动运行成功与无人干预的自然调度成功；后者只有实际发生后才能确认。
8. 发布前按分支流程提交并推送到 GitHub，合入 main 后部署该合并版本。发布后核对生产生效版本与 GitHub main 的对应关系，保留可追溯的合并和验收记录。发布中需要修改源码时，先提交、推送并合并修复，再部署新版本。
9. 常规采集在读取时校验来源、日期和记录格式，在写入完成时核对正式数据的覆盖与缺口。后续环节优先复用同一批次的有效完成记录；只有数据身份变化、结果矛盾或有具体正确性疑点时，才重新做全量校验。
10. 生产代码发布默认批准。完成相关回归测试、确认实际影响范围并准备好回滚后，直接按本文件的分支、发布和验收流程合并并上线，不再逐次请求用户确认。此默认授权不覆盖不可逆数据库操作或真实资金交易。

# 行情研究、策略验证与交易安全

1. 按来源、数据时间和可用时间区分真实行情、历史回放与模拟数据。禁止伪造行情、回测或交易结果，禁止用假数据、旧数据或零值填补行情缺口。
2. 策略与回放只能使用决策当时已可获得的数据。禁止未来函数、时间泄漏和将事后解释标记为事前预测。保留证据、时间戳、策略版本及失效条件。全部策略须经过样本外验证，预测概率须经过样本外校准。
3. 策略只使用通过自身所需质量校验的数据。固定采集接口须有契约测试；任务须具备互斥、可恢复和幂等能力。故障优先修复已证实的根因，合法无数据依据原有规则处置。
4. 对席位、量价和盘口证据只做证据范围内的归因；资金身份未经证实应标为未知。监管规则须按适用日期、板块和证券类型版本化。
5. 模拟盘与实盘隔离，实盘默认禁止自动下单。每笔真实委托须核对账户和持仓、重新风控、展示证券、方向、数量和价格，取得用户明确确认后方可发送，并保留幂等键及委托、成交、撤单和异常记录。
6. 保护用户现有代码、配置和数据。并行开发须明确文件归属并检查集成结果。生产变更须先通过相关回归测试，重大变更须保留可执行的回滚路径。不可逆数据库操作及真实资金交易须先取得用户确认。仅按实际验收证据标记完成。
7. 市场阶段观察应保存决策时间、可用特征、日周月状态、模型版本和确认或失效证据。未来收益和局部低点只能作为后验结果；回放、模拟盘和实盘收益分别展示。杠杆研究须覆盖流动性枯竭、连续跌停、保证金和强制平仓压力。
8. 事件与关系分别记录发生、公开、接收和策略可用时间。任何时间或身份缺少证据时显式保留未知；回测按实际可用时间选取版本，研究实验保留数据身份、参数、训练验证区间、多重检验和样本外结果。
9. 成交回测保留订单条件、未成交或证据不足、费用、滑点、流动性和交易限制。策略健康监测按版本、市场阶段和成熟样本区分表现、特征和执行漂移；样本不足时保留未知。研究结果和暂停候选由既有人工审核流程处置。
10. 组合约束包含相关性、行业与题材集中度、回撤和风险预算。执行质量保留信号、委托、成交、撤单时间与价格，并区分预测、数据、执行和市场变化造成的偏差。
11. ETF 二级成交额、份额变化、申赎、按净值估算的资金量和公开机构持仓分别记录。机构归因只引用有实际披露时间的公开证据。盘中信号和历史回放只使用当时已经可用的份额、申赎、净值和披露信息。

# 严禁交付半成品与真机端到端验收

1. 禁止交付半成品与“只报错不给处理入口”的页面。所有面向用户的告警、待办、状态卡片和异常提示，必须展示清晰的人话中文摘要（原始 JSON 或日志收进可展开详情），并在页面内提供可闭环处理的按钮或操作路径，不能把原始报错直接甩给用户。
2. 凡具备现场执行条件的新功能、按钮、接口、桥接、后台守护或 AI 编排，上线后必须在真实生产地址完成端到端实测（含真实请求触发、回执落库、幂等防重、多轮续接与页面资产加载），确认全链路通过后才可汇报完成；不得用单元测试、语法检查或“接口返回 200”替代真机验收，也不得把本可自行验证的核心链路写进“未实测项”交还用户。
3. 核查运行状态与部署变更前，先以现场进程、端口和实际运行目录为准（不得盲套过时文档或把已停用路径当现网）。新增或调整后台守护进程必须确认独立常驻（如 Windows 下脱离 shell Job Object 与 WMI 宿主回收）且心跳稳定不抖动；任何统计指标必须校验数据时效来源，禁止把超期历史旧库混入近期数据或用默认值、编造值掩盖缺失。

# 工程编排入口

工程任务可通过 `python -m server.project_workflow` 登记，状态与验收证据在后台「调度、权限与部署 → 工程验收」查看。按 [运行说明](docs/project_workflow.md) 管理任务、移交受管工作树和恢复；原有业务调度继续使用既有入口。生产代码发布按本文件的默认授权记录，无需逐次确认。
