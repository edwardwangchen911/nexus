# Agent 内部模拟周期

## 只读探测超时与暂停接单

宿主存活和允许接单分别判断。纯只读待办探测自身截止，只有原取消归属和全部清理确认后才保持同实例心跳、持久暂停接单；页面显示“存活，暂停接单”，原因码为 `READ_PROBE_DEADLINE`。内层超时、外部取消、清理失败及提交未知不进入此降级路径。

用正常文件配置检查接单状态：

```bash
.venv/bin/python -m nexus.ops.agent_paper_loop --service-status \
  --repo-root . --env-file infra/.env.local
```

`heartbeat.status=fresh` 仅说明存活；`dispatch_ready=false` 表示暂停接单。暂停实例和连续/累计次数持久保存。恢复须完整新探测、最新 inspect、原任务身份/lease 与最终 planner 全部通过，不能重用旧快照或手工清标记。自动从属监控的新领取同受暂停约束；独立人工只读 SEC collect-content 不属于宿主自动调用链。

含暂停标记的数据不得切换为不理解标记的活跃旧消费者。回滚仅用已验证维护镜像并保持研究宿主及消费者停用，保留原暂停、未知费用和审计事实；重新接单仍须支持标记的版本完整核验。不得为恢复而重发未知请求。


## 组合周期与恢复

正式组合上限保持五股，按准入股数和冻结清单并行。独立研究按有效清单、证据与预算准入，不能把正式组合的五股上限用于独立研究。旧记录按其原版本的并发、归属和费用合同核验。

本手册说明组合周期在创建后的研究、恢复和模拟成交步骤。正常组合入口由
[组合管理第一切片](portfolio-management-first-slice.md) 负责：候选是显式冻结的 1–5 个标的，
每个 XNYS 交易日只允许纽约时间 10:00 的一个组合周期。历史 AAPL 五分钟周期只保留给隔离的
Agent-version evaluation，不能通过正常组合入口继续创建。周期只产生内部模拟
订单、成交和账本事实，不访问 Schwab 订单接口，不连接券商交易域，不解除
`execution_locked=true`，也不等于券商模拟盘或实盘。

页面和只读 API 只读取已持久化事实；刷新 `/workspace`、`/decisions` 或 `/paper` 不会触发行情、
模型或周期推进。功能开关
默认关闭，失败不自动重试。正常组合每个候选各有一个绑定研究 Job，每个 Job 至多执行一次；
1–5 个结果全部进入同一 synthesis。不得在 10:05 或当天其他五分钟槽创建第二个正常组合周期。

### 日研究可选监控材料的容量检查

正常正式三股准备在 Run 冻结后、Job 发布前，以实际模型、提示和数据库只读工具计算
各阶段 wire 上界及 research 的输入 allowance。可选 daily v2 整包超限时，回滚本次尚未
发布的完整候选准备，再以 `MONITOR_CONTENT_CAPACITY` 和完整成员数冻结整包缺口；
候选数量、原材料、旧 Run/Output 与消费证明不变，不截断成员，不重派已发布 Job。
缺口后的基础研究仍超限、普通错误或截止超时，保持原准入拒绝并回滚全部新占用。

预览从第一份 v2 材料开始共享原 195 秒绝对截止；整池重建不续期。截止检查位于准备
保存点内，退出时过期亦回滚 Run、Job、预算预留及幂等认领。它不调用模型、不授予
单股或整池执行许可；Worker 原有完整候选容量预检、预算及所有正式门禁仍须通过。
旧 unknown 的费用、预留及审计不受本选择影响。该能力的本地隔离回归不等于部署或
真实模型验收。

### 待办核验遇到对象读取名额耗尽

仅在同一 research_only 宿主的历史 SEC 原件读取明确在启动线程前被对象池拒绝、原只读事务与连接已退出、
当次关联读取均已结束时，允许登记 `READ_PROBE_OBJECT_SATURATED`。数据库在原账户与发送锁下保存禁发状态，
并由独立只读连接确认原编号。确认后宿主维持心跳，付费研究及 Bark 拒发，且仅尝试下一合法桶的 SEC 只读采集。
每桶仍核验原账户静默、宿主、时段、采集回执与去重。任一结果未知，沿原保护停止，不重试原请求。
底层对象读取超时继续按原故障规则处理。回退时，存在新禁发审计或状态必须使用兼容读者，保留记录。

## 1. Preflight：先查状态，不先发请求

在等待 10:00 正式窗口时，可先运行只读候选预检：

```bash
uv run --project engine nexus-engine-agent-paper-readiness --repo-root "$PWD"
```

它从受保护的本地配置读取现有账户和候选批次，在数据库只读事务中核对下一适用
XNYS 交易日、批次与正式研究 Universe、组合合成提示词的有效登记、每只候选的研究快照、
已审核行业证据和前一完整交易日 Alpaca `all` 日线权威。`blocked` 会逐只列出候选缺口，
`synthesis_prompt_status` 单独显示提示词是否有效；
`research_inputs.current_trends` 另列出每只候选的前一交易日趋势证据是否齐全，及其是否已绑定
当前研究快照。它是补充研究输入的提前诊断，不改变 `ready_static` 的交易准入含义；
盘前尚未绑定时显示 `snapshot_status=missing`，不能将证据存在误写为已被 Agent 消费。
`research_inputs.macro_sources` 检验现已持久化的六项 FRED 原件能否在下一决策槽使用；
`projected_for_slot` 表示原件校验通过但当前尚不可见，`available_at` 是预计最早可用时刻，
`missing_series` 显示未通过校验的序列；`snapshot_bindings` 逐只核对当前研究快照是否同时绑定
每个序列的观察与日历证据。正式周期仍按真实决策时刻重新核验可见性与快照绑定，
不能将这一预测当作已发生的研究或订单准入。
`ready_static` 只表示上述已存证据齐备，返回中的
`window_evidence_status=not_evaluated` 表示同日 Schwab 行情、风险查询、
研究 Job、内部模拟执行和页面结果仍须分别验收。该命令不调用 Provider、模型，
不创建周期、订单或任何业务事实。`scheduled_trigger` 只读回 `decision_session`
对应的正常槽位，`current_session_cycles` 读回纽约当地日期已创建的组合周期；
盘后预检下一交易日时，前一交易日的失败触发不会显示成下一交易日的失败。
`normal_cycle_start_status=blocked_scheduled_claim/blocked_existing_cycle` 时不得换 key
启动新的正常周期。`requires_window_evidence` 也不等于可以直接触发，仍须核对
当日风险和行情证据。运行前还须核对 `nexus-local-stack status` 的
代码提交身份；宿主提交与当前 checkout 不一致时状态命令会报
`AGENT_PAPER_HEARTBEAT_RELEASE_MISMATCH`。

本机 Web 已在 `127.0.0.1:3000` 运行且 `nexus-local-stack status` 确认同版本后，可在当天反复运行只读页面整链核对：

```bash
NEXUS_LOCAL_PAPER_READONLY=1 ./node_modules/.bin/playwright test \
  --config playwright.local-paper.config.ts
```

该用例从正常 BFF 读取一条已完成的组合周期，核对决策、提案、当前目标在 API 中的身份一致，再打开 Workspace、Decisions 列表与详情、Paper、Portfolio；它拒绝浏览期间的写请求，并在最后复核业务身份未变。浏览器不保存截图、录屏或 trace。需要已有完成周期；通过只证明这些持久化事实的页面可读性，不替代真实行情、自然时间窗或成交验收。

只在当前代码、API、普通 Worker、PostgreSQL、MinIO 和 Web 来自同一 head，数据库位于当前
Alembic head，且本地 BFF readiness 可解释时继续。`/health/live` 或 Compose `Up` 不足以证明
业务就绪。

```bash
git rev-parse HEAD
uv run --project engine alembic -c engine/alembic.ini current
uv run --project engine alembic -c engine/alembic.ini heads
uv run --project engine nexus-openai-local status --backend codex_sdk
TZ=America/New_York date
```

通过受保护的本地数据库/API 工具按以下顺序读取，不把账户、金额、凭据或完整 payload 复制到
聊天和验收记录：

```text
cycle → cycle events → research Job/Run/Output → decision/bindings
→ batch/orders → raw artifact/manifest/window → fills/ledger/performance
→ Engine API/BFF/page
```

发现当天已有正常组合周期时停止新建，恢复已有 `CYCLE_ID`；错过 10:00 窗口不补跑。
发现 queued/running Job 时先读取其状态；断流、观察超时、worker 退出或终端输出丢失都不是换 key
重放的许可。存在非终态订单时先对账，不删除事实、不重建周期。`unavailable` 是保留的诚实终态，
不恢复、不删除；到下一合法槽后可以新建周期。

当天 10:00 行情采集失败且未创建周期时，唯一例外是用户明确要求的
[同日一次手动恢复](portfolio-management-first-slice.md#同日一次手动恢复)。它有独立入口和持久化
认领，不改变上述正常组合时间窗，也不重放失败槽位。
该手动周期若因随后发现的合成提示词缺失而在成功研究后终止，只能按
[合成配置缺失后的独立恢复](portfolio-management-first-slice.md#合成配置缺失后的独立恢复)
审查一次新的周期；原终态不可重开，第二次仍失败则当天停止。

运行前还必须满足：

- 1–5 个候选都来自同一个已发布的正式研究 Universe（历史 `us_liquid/us_liquid_v1` 或
  `agent_paper_research/reviewed_v1_*`）批次，且各自有当前研究快照、前一完整交易日
  Alpaca SIP delayed `all` 日线、审核行业 authority、完整 XNYS 日历和三类风险查询证据；
- 宏观工具只读取当前时点可见的 `DFF`、`DGS2`、`DGS10`、`CPIAUCSL`、`UNRATE`
  和 `VIXCLS` 严格 FRED vintage；宏观证据不是价格、风控或下单权威；
- 已幂等登记 actionable v4 模型/提示词配置，模型预算可用；
- `infra/.env.local` 保持受保护且未进入 Git；动态 Schwab OAuth token 只能位于主仓库
  `.secrets/nexus-schwab-local/tokens.json`，目录和文件权限分别为 `0700`、`0600`；
- `NEXUS_AGENT_PAPER_CYCLE_ENABLED=true` 仅在本轮手工窗口内启用。模板及默认值仍为 false；
- 当前纽约时间处于合法 XNYS 交易日的 `10:00–10:04:59` 正常组合窗口。

### 10:00 前行情边界

2026-09-15 约 05:45 ET 的一次 20 秒有界实测中，Schwab `LEVELONE_EQUITIES` 为 AAPL 和 NVDA
返回了 `delayed=false` 的双边报价与最近成交；这说明 07:00 前可以做只读行情观察。该归档没有
导入业务库。随后对 NVDA 前五个完整分钟仅请求一次 `pricehistory`，Provider 返回
`SCHWAB_PRICE_HISTORY_RESPONSE_INVALID`，未满足现有精确 5×1 分钟执行窗口合同，且按无重试规则
停止。

因此不要把“WebSocket 有盘前报价”推导为“完整订单闭环已可运行”。当前组合循环只在 10:00 ET
单次窗口开始：决策报价继续使用 Level One，订单成交权威继续使用通过合同校验的 Schwab pricehistory
分钟线。不要临时改用 WebSocket 成交事件拼 K 线，不新增 04:00–07:00 决策专用状态机；若未来
要提前正式窗口，应先用正常产品入口取得一次合格的精确五分钟 pricehistory 证据，再单独评审。

登记当前 actionable 研究版本时只登记配置，不创建 Job、不调用模型：

```bash
uv run --project engine nexus-openai-local setup \
  --backend codex_sdk \
  --structured-synthesis \
  --aggregate-input-tokens 96000 \
  --max-wire-bytes 64000 \
  --inline-citations \
  --actionable-paper \
  --skip-key
```

当前入口登记 `codex-sdk-chatgpt-v5-paper-scope`，预算仍为 96k 聚合输入和 64k wire，
不增加来源请求、模型轮数或执行权限。v5 明确单股研究使用冻结的候选仓位和现金比例；
完整组合分配与约束交由后续 `portfolio_decision` 和确定性风控处理。阶段分工不能消除
真实证据缺口或审计否决。`v4-actionable` 保留原输入说明，旧 Job 继续使用冻结版本；
已明确选定的 Agent 版本、旧 Job 和相同幂等请求继续使用冻结版本。
未显式选定版本的新正式周期可使用最新登记且合格的 v5 配置，同时沿用历史冻结角色提示词；
历史版本完整性校验仍然保留。登记 v5 后须核对正式入口的实际选择，不代表自然周期验收已通过。
无需迁移或改写旧 Run/Output；回滚旧代码前须确认没有运行中的 v5 Job，
旧代码继续选择其支持的 v4 配置，保留 v5 已落盘事实。

## 2. Trigger：冻结一次决策证据

`trigger` 不接受 symbol 或 decision time。数据库固定认领当日纽约时间 10:00 的唯一正常组合周期；
缺少现成风险查询证明时，按既有只读 Alpaca 入口补齐一次，然后对批次中的每个候选做一次有界 Schwab Level One
采集。Schwab 路径固定一次 LOGIN、一次订阅、最多 15 秒/100 帧/8 MiB，不重连、不重试。先按
[组合管理第一切片](portfolio-management-first-slice.md) 创建并核对候选批次；`trigger` 必须显式
绑定该批次，不能从 symbol 或环境默认值推断。

```bash
uv run --project engine nexus-engine-agent-paper-once trigger \
  --account-id "$PAPER_ACCOUNT_ID" \
  --candidate-batch-id "$CANDIDATE_BATCH_ID" \
  --idempotency-key "$TRIGGER_KEY"
```

只接受返回中冻结的 `CYCLE_ID`，并核对决策证据是 `schwab/l1/real_time`、`delayed=false`、
双边报价完整且 quote/artifact/hash 绑定一致。命令结果不明时读取持久状态；只可使用原
`TRIGGER_KEY` 恢复，不能换 key 再请求行情。

以下任一情况立即停止本轮：`AGENT_PAPER_OUTSIDE_WINDOW`、`RISK_INPUT_REQUIRED`、
`SCHWAB_L1_FRESHNESS_UNPROVEN`、`SCHWAB_L1_INCOMPLETE`、候选或证据绑定冲突。不得换数据源、
放宽时间/质量门槛或借用 Shadow 路径。

## 3. Run research：逐个消费该周期已持久化的 Job

### 原生单股研究的只读耗时诊断

按已有研究 Run 读取本机记录的计时。此命令只读数据库，不重建输入、不领取任务，也不调用模型。

```bash
uv run --project engine nexus-engine-research-workload-inspection \
  --repo-root "$PWD" --native-timing-run-id "$RUN_ID"
```

在 `timing_observed` 结果中，`native_timeline_ms` 的所有时间都从 Worker 开始领取任务时算起，
单位为毫秒。后一个值减前一个值才是区间耗时。领取前的整池预检不在此时钟内。

| 需要定位的区间 | 起点 | 终点 |
| --- | --- | --- |
| 领取过程及进入执行器 | 0 | `preparation.executor_entered` |
| 处理器读取与资格核验 | `preparation.handler_entered` | `preparation.qualified` |
| 领取后的整池准备 | `preparation.qualified` | `preparation.pool_ready` |
| 每阶段授权 | `authorization_started` | `authorized` |
| 发送前复核与权限锁 | `pre_send_started` | `fence_acquired` |
| 本地开始发送到收到响应头 | `send_started` | `headers_received` |
| 首个非空数据块到观察到终态 | `first_body_chunk` | `terminal_seen` |

`research`、`critique` 和 `synthesis` 三个阶段分别记录。首个数据块可能只有注释，
`first_event` 才表示解析到首个事件。`stream_wait_ended` 和 `client_cleanup_returned`
只表示等待或清理调用返回。核实终态、清理确认和计费仍须查原回执与预留。
缺失的时间点保持未知。整次研究没有保存计时时返回 `timing_not_recorded`。
不能据此推断零用量、远端取消或供应商耗时，也不能重新发送请求。

### 已有研究请求的只读大小诊断

在调用或重放模型之前，可针对已有 Run 读取冻结输入并重建请求：

```bash
uv run --project engine nexus-engine-research-workload-inspection \
  --repo-root "$PWD" --run-id "$RUN_ID"
```

该入口支持正式 v8 和既有受支持版本，仅在只读事务中读取现有事实，不调用模型、
不领取 Job、不改变预算或执行锁。`research.wire_limit_status=exceeded` 表示当前代码
重建的研究请求超过其冻结配置的上限；`component_bytes` 仅包含固定输入类别的大小，
不输出内容。构造委员会所需的观察期限不是一次新的执行期限。

`original_request_hash_matched=true` 必须有完整且校验通过的原研究角色、冻结输入与
请求哈希匹配；原调用前已拒绝、没有原请求哈希时，仅报告 `current_code_reconstruction`。
critique 只使用它之前的五个研究角色，缺少原研究时明确为不可核验，不制造替代分析。
命令成功仅表示诊断完成，研究阶段未超限不证明未来 critique/synthesis 也未超限，
更不代表来源当前有效、业务准入或自然周期验收通过。诊断结果不允许重放失败周期。

候选财务表呈现可显式加 `--financial-table-candidate`：保留基线哈希及输入，另行报告
`candidate_presentation`。候选仅将全部财务事实按指标及来源/期间组织，保留单位、
原文标签、修订限制、空值、重复事实和原顺序；引用索引先走原生绑定，再编译候选。
完整 wire（包括解释说明）没有净节省时保留基线表示。该选项仅供只读观察，不登记
配置、不调用模型、不修改正式 v8 的默认编译或激活候选。仅存在校验通过的前序输出
时才编译 critique/synthesis；缺失时报告不可核验，不用短假 claims 宣称整链通过。

预算判读须按真实门禁：调用前是此前 SDK 报告的 input tokens 加下一次预检估算不超过
96k；调用后核验真实累计 input/output 不超过 96k/8192。SDK 单次入口另检查预检估算
不超过 64k。三次预检估算之和是诊断量，不是已消费用量，不能与结算混为一谈。

使用 `trigger` 返回的 `CYCLE_ID`。入口从该周期的持久化事件解析唯一 Run，只允许领取与之绑定的
queued `agent.paper.research` Job。每次命令最多领取一个；只有前一 Job 已有明确持久终态时，才为同一
`CYCLE_ID` 再次运行以领取下一个候选 Job，直到 1–5 个候选都终结：

```bash
uv run --project engine nexus-engine-agent-paper-once run-research \
  --cycle-id "$CYCLE_ID"
```

该命令最多处理一个 Job 后立即退出，不扫描普通研究 Job，不执行 `resume`，也不创建新周期。
如果 Job 已在运行、已终态、绑定冲突、已有 Output 或调用结果不明，命令返回
`AGENT_PAPER_RESULT_UNKNOWN`；先查原 Cycle/Job/Run/Output，不再次运行 worker。只有持久化 Output 终态明确后才继续。

### 价格与 SEC 触发的单股增量研究（候选新监控链）

正常入口为 `nexus-engine-research-monitor`（源码运行可用
`PYTHONPATH=engine/src .venv/bin/python -m nexus.ops.research_monitor`）。
正常每日研究终结后由 `reconcile` 核验原生终态、已知结算、原件和独立审核，
分别登记价格与披露覆盖；已有价格回执不会跳过该 Run 尚缺的披露对账。
`scan --calendar-authority-id <已配置日历>` 会先做同一正常对账，再检查当前正常交易时段的
五分钟桶；这两个动作不采集行情或调用模型。`inspect --plan-id <计划>` 只读检查。
正常每日接替无需手工补装；保留的 `install --output-id <原已完成输出>` 仅接受符合原合同的
单类来源，typed/mixed 仍必须走原子对账。缺条件、否决、安装失败和未知用量分别留明确回执，
不以安装新披露计划冒充旧事件已消费，也不解除未知预算或启动宿主。

SEC 结构事件使用独立的完整索引来源，入口为 `nexus-engine-sec-index`，也可通过
`PYTHONPATH=engine/src .venv/bin/python -m nexus.ops.sec_index_local` 运行。
`collect --identity-snapshot-id <已有基础身份> --archive-dir <新私有目录>` 复用正常 SEC
身份采集入口，仅发 directory 和该发行人 submissions 两次有界 GET；不下载正文、不调用模型。
`import` 使用同样两个参数导入已有目录中的原始 directory/submissions 与各自 receipt，
不重新获取或伪造回执。父目录须符合既有私有目录要求。

`inspect --snapshot-id <索引>` 只读核验原件、发行人绑定和本地入库时间；source_fresh 与
原件完整性分别返回。提供 `--baseline-id <已冻结索引> --baseline-as-of <真实冻结时点>`
才比较新增收录 accession；首次收件本身不把全部历史记录认作新增。标识按发行人 CIK 与
accession 固定，不随重复收件或内容 hash 改变。类别仅 8-K/8-K/A，不解释利空、会计修订或重要性。

来源保留全部 recent 元数据：10000 行/8 MiB 输入硬边界，目标类别最多1000项，超限明确拒绝。
未读取历史分片时，无新增保持 unknown；明确新项可返回 true，同时保留 partial 历史覆盖。
同 accession 冲突、来源超过五分钟、未来基线、原件损坏均不产生充分的无新增结论。
旧网络回执离线入库不回填可见时间，同件导入保持首次本地可见时间。
此来源入口当前只保存/读取索引，不派发 outbox 或研究；完整事件触发必须另接有版本的条件、
事件去重及单股冻结上下文，不能套用价格 observation 或价格 latch。

显式 v10 研究的 SEC 条件须经原反方/审计、组合精确采纳及正常来源资格复验后，
通过同一入口 `install --kind disclosure --output-id <原输出>` 安装；重复安装返回原计划。
价格入口仍默认 `--kind price`。SEC 基线固定为该研究 T0 的精确原件，不按安装时点重选。
当前索引仍须实际网络收取五分钟内新鲜，索引新增只证明本地确认新增成员，不证明财务影响。

有 SEC 计划的证券由正常 `scan` 将价格与 SEC 观察封存为一个股票批次，全部新增触发共用
一份 `research.monitor.batch_triggered` outbox；迟到成员另建批次，不追加原批。超过32项仍
保存全部事实及一份聚合通知，另列自动复核容量 blocked，不截断或改成 unknown。
通知失败只重投原 outbox，Bark 原生 message_id 保持该 outbox 身份，不发起研究。
后续 v8/v9/v10 日研究尚未证明 SEC 保留/接替时，旧 SEC 计划停止观察，不能静默延用。

本地候选当前尚未提供混合批次 v2 的正文证据冻结、单股模型准入、消费和双类型原子接替；
旧价格 v1 `admit` 对批次成员返回 `MONITOR_TYPED_CONTEXT_REQUIRED`，自动价格队列亦排除它们，
不能只研究价格而漏掉同批披露。以下 v1 准入说明仅适用于 batch_id 为空的历史价格触发。
0094 新增不可变批次及 deferred 成员/通知归属围栏，不改历史事实；有批次后禁止降级，
回滚镜像必须保留0094及其读取支持。当前候选没有在业务库应用此迁移或启动宿主。

`admit --trigger-id <已落盘触发> --calendar-authority-id <已配置日历>`
使用已正式应用的账户、候选批次、模型与预算配置，只为该证券创建一个原生研究 Job。
它冻结原父论点、原触发报价和本次新鲜决策报价；原正式时效、风险及账户占用检查仍生效。
同一触发重复读取只返回原 Run/Job 和当前状态，不再次执行。研究仍须由正常 Worker 消费；
本增量身份不能直接作为正式组合执行授权。

准入在账户及证券锁内读取该股全部待处理触发，按原检查时间和 ID 固定顺序。
1–32 条一起冻结为一个 Run/Job 和一份 3 次调用预留；超过 32 条返回
`MONITOR_PENDING_OVERFLOW`，不截取前 32 条、不丢弃原件、不创建研究。
任一冻结成员的重复入口都返回同一主成员和原 Run；整组按同一用量结果收尾。
冻结之后新到的触发保持 pending，不追加到旧 Run，也不因旧研究结束就视为已覆盖。

旧计划触发仅在当前有效覆盖计划沿每一代同条件前代链继承时，才可连同原检查原件
冻结到新的父论点；不同条件、继承断裂返回 `MONITOR_PENDING_CONDITION_UNRESOLVED`。
这不修改旧快照，也不把每日较新研究自动解释为已消费旧触发；后者仍须精确消费证据。
0091 在事务提交时校验完整冻结成员及状态一致性，禁止漏成员、迟到追加和复用快照新建 Run。
已有多成员或跨计划继承快照时不能降回 0090；回滚版本必须保留 0091 及相应读取能力。

每日正常研究使用显式登记的 v9 监控提示时，将截止点可见的待处理触发及其父论点、
原始检查和报价嵌入新 `agent_paper_context.pending_monitoring`。截止后到达的触发留待后续，
不阻断合法旧项的冻结，也不追补旧快照。没有待处理触发时保留旧上下文序列化形状；
已有 v8 提示、快照和输出继续按原版本读取。

orchestrator 对冻结集合逐项标记 addressed 或 unresolved，bear 与 evidence_audit 分别审核
精确提案 hash，portfolio 精确采纳。正常 `reconcile` 重新核对原件、三阶段输出及原生 Job
已知结算后，仅为 addressed 项追加不可变每日消费回执。unresolved、审核否决、未采纳或
未知用量均不登记覆盖；原触发、通知、费用及预算记录保留。
后续队列排除已有消费回执的触发；对旧选择再次调用 `admit` 或派发入口只返回
`covered` 和原每日 Run/Output，不创建增量 Job。回执与新监控计划是否合格分别判断，
不会因此获得正式执行许可。0092 同时约束消费回执和增量归属互斥；存在此类冻结快照或
回执后，不能降回 0091，回滚镜像须兼容 0092 及其读取支持。

若这份可选的旧价格待处理集合超过32项，正常日研究不因此被永久阻断：新冻结输入保存
`pending_monitoring_gap`（`daily_monitor_gap_v1`，scope=`unassigned_price_v1`、实际完整总数、
原决策截止与固定超限原因），省略`pending_monitoring`。不截取32项、不消费任何旧触发；
增量入口仍按`MONITOR_PENDING_OVERFLOW`拒绝。模型三阶段不得提出该集合的消费或采纳；
后到事件不改变已冻结gap。该字段只说明此旧价格集合的容量缺口，不代表typed披露已覆盖。
其他身份、原件、预算、未知用量和租约拒绝仍按原入口执行，不因gap而豁免。
此可选字段不新增表或迁移；有gap的新快照须使用支持该字段的读取版本。部署回滚仍需
保留0096及新冻结输入的读取支持，不把旧镜像能启动当作数据兼容证明。

新typed历史复核使用独立`pending_monitoring_v2`及0097消费回执，不改旧Run/Trigger归属。
原已分配成员只允许精确原Output中unresolved且known settled的正常终态；known-failed或
已接受unknown不能借此变为known。原件缺失/容量超限明确`pending_monitoring_v2_gap`，
两种pending与两种gap互斥。新daily两审/审计支持/精确采纳后仅消费addressed；与当前两kind
接替原子提交，迟到冲突或第二类失败不留下半份消费。存在v2 context/proof后禁止降级0097，
兼容回滚镜像须保留其读取及原0096支持。本地候选的wire/token退包与完整页面验收尚待收口，
不得据正常case通过就开启业务调度或宣称全容量可用。

0147 允许新日研纳入可独立验证的完整批次，同时在冻结的 `daily_batch_partition_v1`
中保留其他待复核批次。只有原批次未提交且缺冻结输入，或现有占用结案已证明原执行
关闭、精确原终态及失败证明仍匹配的批次可暂留。数据库核对同一截止时点的完整集合。
同批成员不可拆分，容量、来源冲突、在途或未知读回继续按原保护处理。暂留记录不会
被消费，后补材料只能供下轮重新判断。工作台区分纳入、已处理与暂留，原收尾、预留、
once、发送保护和计划接替的事务边界照旧。已有新版冻结记录时使用识别该记录的兼容
版本回退，数据库拒绝降回 0146。

`NEXUS_MONITOR_DAILY_SDK_CALL_LIMIT` 默认 9，范围 3–90；每笔准入持有 3 次调用额度，
按账户及交易日累计，同日生效上限不超过此前已冻结上限。此约束独立于美元费用，
订阅估价为零也不能无限调用，未知或失败不返还调用额度。

`finish --trigger-id <原触发>` 只核对原 Job、租约消费证明、用量和预算结算后登记收尾。
未终结保持原状态；已知结算可完成，未知保留 unknown、费用及预算占用，禁止自动重试或接受。
旧结果及原 trigger 不重写，终态回执幂等。完成 watch 研究不解除只能 defer 的正式门禁。

`reconcile` 从当前配置候选批次中核对各股最新已终结研究，将原件资格、覆盖结果和原审计记录
一并落盘；正常宿主的五分钟 `scan` 已在检查前调用同一入口，不等待下一轮模型研究。
已结算增量会按冻结前代接替计划，partial 仅在独立价格条件合格时安装，研究质量仍保持 partial。
相同条件和已冻结触发不会因换版本再次触发；冻结之后的检查状态不被吞掉。

无新批准条件时，只有前次覆盖仍有效、未被撤回、证据精确未变且未过期，才保留旧计划。
审计否决或原件未验证会停止该股旧监控，其他股票继续检查；未知费用和预算不释放。
`inspect` 分别返回监控覆盖、研究质量和最新收尾状态，未覆盖不当成“无触发”。
若较新研究已完成但尚未登记覆盖结果，旧触发不能提前绕过它继续准入；先正常 `reconcile`。
历史范围不计入当前五股上限，旧计划与回执原样保留。0090 追加不可改覆盖回执，有历史后禁止降级删除。

已配置正式模型的同一正常宿主会在原前台队列空闲时派发已落盘单股触发；后台五分钟检查与心跳不等待模型。
每日研究、手动请求和到期评估优先；新增量在每日槽前保留既有 preclaim 195 秒、Worker 315 秒
及收尾/重新检查 90 秒的余量，不增加原 Worker 超时。已有原任务按其持久化身份收尾。
启动前重读保护配置和当前优先事项，候选范围或模型变化拒绝消费旧队列。

未创建研究的准入失败按同一账户/股票每五分钟桶最多核验一次；同桶新增触发不能绕过该约束，
其他股票仍可继续。原触发和 outbox 保留。Worker 派发前追加
原 Job 的不可变审计；派发中断、未认领或结果不明不会自动第二次调用。原生终态完成后
正常 finish/reconcile 登记结算和监控接替；退出请求只在精确原 Job 已退出、用量已知、
预算已结算及覆盖回执齐备时确认，不用普通周期状态代替增量收尾证据。
容量 preclaim 明确超界且原 Job 从未认领、没有用量或输出时，经精确原身份与派发审计核对，
使用原生取消流程记为零用量失败；只释放可证明未使用的美元预留，原 3 次调用额度不返还。
普通 skipped、已认领、已有用量及任何未知均不能借此解除占用。

待处理触发的有界合并和实际页面仍待整体集成；这些入口的离线通过
不能当作已部署的连续业务闭环。本机切换前完成相关本地验证和兼容迁移回滚验证，切换后核对运行版本及实际页面。GitHub 合并按分支保护执行。

## 4. Resume：消费已持久化研究结果

```bash
uv run --project engine nexus-engine-agent-paper-once resume \
  --cycle-id "$CYCLE_ID" \
  --idempotency-key "$RESUME_KEY"
```

`resume` 不调用模型、不采集行情，只读取已持久化 Job/Run/Output，并生成确定性 sizing、硬风控、
批次和内部模拟订单。用同一个 `RESUME_KEY` 处理结果不明；不要轮询或换 key。合法结果包括：

- 首次 `resume` 在候选研究全部终态后登记唯一的 `agent.paper.portfolio_synthesis` Job，并返回
  `PORTFOLIO_SYNTHESIS_PENDING`。此时再次执行一次上节的 `run-research --cycle-id "$CYCLE_ID"`
  只领取该 synthesis Job；确认其 Output 已持久化后，再用原 `RESUME_KEY` 执行 `resume`。

- `NO_ORDER_REQUIRED`：maintain/none 是真实不交易结论，没有订单；
- `PAPER_ORDERS_AWAITING_MARKET`：已有风控通过订单，等待五分钟窗口；
- risk rejected：保留拒绝事件，不创建成交；
- research unavailable/failed：保留终态和固定错误码，不替换 Run。

## 5. Collect window：一次 Schwab 五分钟窗口

窗口由周期和 Output 时间确定，CLI 不接受 instrument 或 window-start。请求固定
`price_history/1Min/raw`、`needExtendedHoursData=true`、`[start,start+5m)`，只发一个 GET；响应
实时性未由 Schwab price history 声明，因此持久化为 `delivery_mode=unknown`，不得展示成实时。

```bash
uv run --project engine nexus-engine-agent-paper-once collect-window \
  --cycle-id "$CYCLE_ID"
```

有订单时窗口绑定该订单并用于 `paper_fill`；无订单时只保存一个 `acceptance_probe`，证明行情
合同但绝不制造订单或成交。`PAPER_MARKET_WINDOW_UNAVAILABLE` 表示本次窗口没有形成合格
authority：停止并保留 cycle/order 原状，不重试、不补造 bar、不用最新行情替换冻结窗口。

## 6. Advance：只推进已有内部模拟订单

`resume` 不执行订单。只有上一步已持久化与该订单精确绑定的五根连续分钟线时，才复用现有内部
模拟入口推进；`EVALUATED_AT` 使用已到达窗口的实际核对时间，不伪造未来时间。下述命令只用于尚未进入
受管 v2 窗口协议的历史订单及其原 key 结果核对；某订单一旦已产生 v2 窗口请求，
禁止再用该无窗口命令推进，新请求会在任何成交、撤单或幂等写入前被拒绝。
受管循环必须由正常 Agent Paper 宿主使用持久化的 cycle/window 恢复。

```bash
uv run --project engine python -m nexus.ops.paper_once advance \
  --account-id "$PAPER_ACCOUNT_ID" \
  --order-id "$ORDER_ID" \
  --evaluated-at "$EVALUATED_AT" \
  --idempotency-key "$ADVANCE_KEY"
```

该入口使用现有确定性 VWAP、容量、滑点、reservation、fill 和 ledger 逻辑。`no_data`、
`no_capacity` 或部分成交都是诚实结果；原 `ADVANCE_KEY` 可用于查明不确定结果，但不能通过换 key
重复成交。成交后无需再用 `resume` 推单，进入只读核对。

## 7. DB / API / BFF / page readback

依次核对同一 `CYCLE_ID`：cycle/event hash 与关联 ID；唯一 Job/Run/Output；decision 和风险结果；
订单最新事件；Schwab raw artifact/manifest/window；fill、reservation、借贷平衡 ledger 和绩效。
不得只看 CLI 文本、HTTP 200 或页面标签。

Engine `/internal/v1/paper/cycles/latest`、同源 BFF `/api/v1/paper/cycles/latest`、工作台
`/workspace`、决策详情 `/decisions/{cycleId}` 和 `/paper` 必须引用同一周期。页面应分别显示：

- `决策报价 · Schwab Level One · 实时 · <冻结报价时间>`；
- `执行分钟线 · Schwab pricehistory · 实时性未由响应声明`；
- `execution_locked=true`，且没有创建周期、再次请求行情或券商下单按钮。

工作台上“循环在线”只来自 30 秒内且版本兼容的 `agent_paper` heartbeat；“最近周期已完成”只来自
已保存周期，二者互不替代。heartbeat 过期、缺失或版本不兼容时必须显示离线或未知，即使数据库中
存在最近完成周期。刷新页面只重读已保存事实，不启动或重放 Agent。

只读浏览器核对顺序：

```text
/workspace
→ 一次点击最新决策
→ /decisions/{cycleId}
→ 对照 cycle、decision、order ID 与时间
→ /paper 核对账户、订单和同窗结果
```

没有活动订单时，“无需下单”或“当前没有活动订单”是有效状态；没有精确关联订单且结果不能证明时
必须显示“结果未知”，只允许进入核对原操作结果，不提供重试交易。

同 head 本地栈的浏览器只读验收入口：

```bash
NEXUS_REAL_PORTFOLIO_MANAGEMENT_ACCEPTANCE=1 npm run test:e2e -- \
  tests/e2e/portfolio-management-real.spec.ts
```

### 单次组合周期固定验收顺序

周期使用受保护的本地变量 `NEXUS_ACCEPTANCE_PAPER_ACCOUNT_ID` 和各步骤幂等键；值不得写入命令历史、
聊天、Git 或验收文档。每一个动作前都先按本节开头的事实链顺序读取持久状态，固定流程为：

```text
read current cycle/job/order state
→ trigger 10:00 portfolio cycle
→ run existing one-shot worker（仅当该 Job 为 queued）
→ resume to admit synthesis
→ run synthesis worker（仅当该 Job 为 queued）
→ resume with the original key
→ collect-window（仅当存在订单）并 advance
→ resume and read DB/API/BFF/page
→ cycle 与订单均终态后关闭本次手工窗口
→ read the cycle and disable the feature flag
```

同一交易日不会创建第二个组合决策周期。该周期允许合规 no-trade；但必须形成组合决策并经过确定性
硬风控。使用原幂等键回读不得增加 Job、订单、成交或账本。连接或命令结果未知时只
查原 `run → job → outputs` 和业务事实，不换 key、不重放。原始模型全文、token 和个人账户事实不
进入 Git 或验收记录。

## 8. 连续服务与前台诊断

手工单次组合周期验收完成后，宿主服务仅在下一交易日 10:00 ET 再创建新周期。执行分钟窗口只推进
当前周期已有订单，不代表新的决策槽；每个交易日最多一个组合 cycle，包含 1–5 个候选研究 Job 和
一个 synthesis Job。
正常启停统一使用本地后端入口；它先完成基础 Compose 步骤，仅在受保护配置明确启用时启动宿主机
Agent Paper，停止时则先确认 Agent Paper 已安全退出，再停止 Compose：

```bash
uv run --project engine nexus-local-stack up \
  --repo-root "$PWD" --env-file infra/.env.local --project-name nexus-fosun-live
uv run --project engine nexus-local-stack status \
  --repo-root "$PWD" --env-file infra/.env.local --project-name nexus-fosun-live
uv run --project engine nexus-local-stack down \
  --repo-root "$PWD" --env-file infra/.env.local --project-name nexus-fosun-live
```

`status` 将 Compose、精确归属的宿主机托管状态、数据库 heartbeat 和零外部请求 preflight 作为
四项独立事实报告。Agent Paper 离线不表示 Web/API 离线；页面仍只读取持久化 heartbeat、周期、
Job、Output、订单和窗口，刷新不会启动或重放任何调用。

以下前台命令仅用于开发诊断，不是另一套后台服务：

```bash
AGENT_RUNTIME_MODE=codex_sdk uv run --project engine nexus-engine-agent-paper-loop \
  --account-id "$PAPER_ACCOUNT_ID"
```

每一步都先读已持久化的 cycle、Job、Output、订单和窗口：同槽已完成则等待下一槽；queued Job 只按
该 cycle 的精确 Job ID 领取；running、缺失或结果不明立即停止，不换 key。订单窗口到达后再额外
等待 60 秒发布余量，只请求一次 Schwab pricehistory；窗口合格后才推进对应内部订单。

正式交易日的准备复用现有宿主和已发布候选池，按绑定的 XNYS 日历唤醒。时间均为纽约时间。

- 07:00 起逐股补齐前一完整交易日的 Alpaca 单日全复权凭证和拆股复权趋势。六项 FRED 原件按决策日前一自然日的版本全批共享，只补缺项。盘前核对导入记录和 `projected_for_slot`，不提前绑定快照。距开盘不超过五分钟时，剩余准备交给开盘流程。已开始的一次采集完成后核对原回执。
- 开盘后独立检查前收、同日身份、宏观实际可见性、逐股快照、趋势和研究行情。已有合格原件直接复用。未做盘前准备的宿主仍走完整开盘流程。盘前成功不代表已开盘，也不代表正式研究已完成。
- 10:00 唯一正常组合槽仍执行原有预算、身份、风险、报价与冻结校验。准备不提前创建周期或订单。已知来源不可用时继续检查其他候选，结果不明立即停止。服务重启按原凭证和尝试目录回读，不重放已尝试的请求。

新建独立研究快照以 XNYS 最近已收盘的交易日为准。复星原始日线与 Alpaca 拆股复权趋势分别核对末日，趋势还要有完整的 20 日、200 日均线、14 日 RSI 和 20 日波动率。日期不符或证据不完整时不引用该项，不改写历史快照。增量研究继承的趋势不合格时停止准入。正式前收仍须单日全复权凭证，不能用研究收盘价或趋势代替。

手动研究与监控、正式组合准备和宿主重启均优先回读合格证据。前收与趋势如已有完整归档但尚未导入，核对标的、身份日期、时间范围、复权和原件摘要，再按原用途导入并回读。已失败、残缺、错配或结果不明的原请求不得重发。复星自动补采仍受已配置候选池和授权范围约束。

FRED 宏观准备复用现有固定 origin 采集和严格导入合同，按 XNYS 交易日保留一个幂等
尝试目录。六项已完整且当前快照已绑定时不请求 Provider。缺失时只采集缺失序列；
已知配置或 Provider 失败使宏观工具保持 unavailable，Agent 仍可依其他已冻结证据作出诚实
决策；导入、数据库或回读结果不明则立即 fail closed。不删除失败尝试目录来重试，不切换
数据源，不用当天后来发布的 vintage 回填已有决策。采集失败时，私有尝试目录的
`failure.json` 只记录失败阶段、分页偏移和固定安全码；诊断时先读它，不读取或转发原始响应，
也不把失败目录作为可导入的完整归档。

普通组合槽出现 `unavailable` 或 `failed` 时，保留该终态事实，同槽不重复 Provider 或模型调用；
宿主保持心跳，先在已冻结收盘时点核对绩效，再等待下一个合法的纽约 10:00 组合决策槽。
已注册版本评价继续按其冻结槽位运行，不受普通组合候选批次配置缺失影响。
周期建立前的 Schwab 已知终态失败必须回读同账户、槽位、route 和 schema 的持久化失败声明；
仅回读一致的 `SCHWAB_L1_FRESHNESS_UNPROVEN` / `SCHWAB_L1_INCOMPLETE` 可等待后续槽。
未知结果仍停止，不能凭异常文本重放；综合决策未知、政策未确认和目标待生效保留各自安全边界。
日线、宏观或趋势补齐已有失败尝试时不会删目录或换 key 重放 Provider。已有订单继续使用其冻结窗口。
运行中将
`NEXUS_AGENT_PAPER_CYCLE_ENABLED=false` 或按 `Ctrl-C` 都会停止；历史事实不删除。

内部托管适配器在 Mac 宿主机使用 Codex SDK 登录，不复制凭据、不注入 OpenAI API key，也没有
Compose Agent Paper profile。适配器在 `.secrets/nexus-agent-paper` 维护临时注册，并将 0600 日志写入
`~/Library/Logs/nexus-agent-paper` 的 0700 私有目录；正常使用不直接调用该脚本。

预检只读取本地配置、受保护 token 文件、私有目录权限和 Codex SDK 本机登录状态；不刷新
ChatGPT 登录、不连接数据库、不请求券商、不调用模型；
它一次返回全部固定阻塞码，`status=ready` 才允许进入启动步骤。输出中的
`execution_locked=true` 不代表会解锁交易，`external_requests=0` 表示本次预检没有外部调用。
FRED 未配置只作为可选提示；Schwab access token 已过期时提示首次行情请求需要刷新，其他必需项
缺失均 fail closed。行情请求发现 token 已过期或将在五分钟内到期时，只调用一次既有 refresh
端点；成功后原子替换私密文件并继续，失败则保留旧文件、不重试且不请求 K 线。

先在 `infra/.env.local` 明确配置账户 ID，并保持功能开关为 true。预检
同时核对动态 Schwab token 目录可写；该目录只用于一次刷新后的原子替换。预检发现 token 挂载
只读时拒绝启动。
服务退出后先读取数据库终态和日志中的固定错误码，不直接重启。回滚只需将开关恢复为 false，并
运行统一 `down`；不会删除或改写 cycle、Job、Output、订单、成交、账本和心跳事实。

若普通 `down` 返回 `AGENT_PAPER_SERVICE_STOP_UNCONFIRMED`（退出码非零或缺失，75 是典型情况），
不得重复停止 Compose 或盲目重启。先只读核对原 `cycle → job → outputs → order/window`，
确认没有结果未知、待对账或仍需依赖服务的动作；只有完成该人工核对后，才可对同一
repo/env/project 使用内部恢复命令清理已退出注册。该命令只接受归属精确匹配、已确认
inactive 且未能证明正常退出的注册；running 或退出码 0 均拒绝。它只移除注册，不发信号、
不改业务事实：

```bash
.venv/bin/python scripts/macos/agent-paper-loop-service.py stop \
  --repo-root "$PWD" --env-file "$PWD/infra/.env.local" \
  --project-name nexus-fosun-live --acknowledge-unconfirmed
uv run --project engine nexus-local-stack down \
  --repo-root "$PWD" --env-file infra/.env.local --project-name nexus-fosun-live
```

### 常驻宿主的有界安全恢复

常驻宿主自行执行日准备、自然研究槽及五分钟监控；Codex 的验收跟进不是业务启动源。
macOS 登录用户的 `com.nexus.agent-paper-recovery` 每60秒进行一次只读监督，业务宿主不设置
`KeepAlive`。仅承诺该用户已登录且依赖恢复后的有条件恢复，不承诺未登录或断电时运行。

管理动作沿同一正常服务入口，使用实际批准的 repo/env/project：

```bash
.venv/bin/python scripts/macos/agent-paper-loop-service.py enable-recovery \
  --repo-root "$PWD" --env-file "$PWD/infra/.env.local" --project-name nexus-fosun-live
.venv/bin/python scripts/macos/agent-paper-loop-service.py status \
  --repo-root "$PWD" --env-file "$PWD/infra/.env.local" --project-name nexus-fosun-live
```

`enable-recovery` 对已确认同版健康宿主仅登记管理意愿，零重启；此类旧实例没有新激活回执，
未分类非零退出仍拒绝自动恢复。正常部署可先用候选管理入口 `maintenance` 对正在运行的
旧版精确归属进行维护登记（不安装监督器、不重启），再正常 `stop` 取得退出0且PID消失的
证明，完成版本切换后用正常 `start` 绑定新版本并启动一次受保护实例。禁止先普通启动再为
验收额外重启。没有正常退出证明、尚有启动结果未知或业务占用时，不能借重新启用消除阻塞。
健康的仅监控或普通 API 研究宿主交接到研究模式时，确认业务空闲后用 `stop --for-research`。
控制锁内先核验原实例、模式、进程和配置并请求停止，
让在途心跳在原代次内收尾。确认同一进程消失、主动退出回执和退出码 0 后一并停用并记录证明。
请求后结果不明则停用原代次，不签发正常退出证明。普通 `stop` 仍先停用。
原模式为 `research_only` 时，正常部署使用 `start --resume-research-only`。同机、同配置的普通 API 研究交接在一次管理操作内完成父进程预检，登记新尝试时一起启用监督器。子进程仍须独立核验。异常退出须先按原规则结案，自动恢复不取得研究权限。
同版、同配置的已封存监控正常停机后，沿用同一次父进程预检。按原来源核对封存摘要，
按本次退出核对停机证明和占用。工作目录路径或元数据变化仍会拒绝交接，不自动重试。
托管的研究与仅监控启动在控制锁外等待本次激活。只有同一编号的回执、进程、版本、心跳与模式一致才确认。研究模式须能接单，仅监控须保持研究暂停。未确认时保留原编号，不重复 `start` 或 `kickstart`。

已获准的 `start --resume-research-only` 若在引擎检查时失败，先保留本次命令的
`diagnostic`，再用 `status` 核对监督状态和待确认尝试。`inspection` 标明了失败轮次。

- `initial` 在登记启用前执行。失败时本次检查不改写原停机证明和管理状态。
- `recheck` 在登记启用后执行。监督意愿可能已是 `enabled`，这不代表已经启动。
  外层检查异常会留下 `INSPECTION_UNAVAILABLE`。以本次输出为准，勿把旧诊断当作本次结果。

`engine_inspection` 表示管理器未取得可用回复。`RECOVERY_ENGINE_TIMEOUT` 对应单轮
45 秒上限，`last_stage` 只表示超时前最后收到的阶段，缺失时保留未知。
`RECOVERY_ENGINE_REPLY_INVALID` 表示回复无法解析或结构无效。
`engine_readiness` 表示引擎回复未通过准入，可按 `blocking_codes`、`failed_stage`、
`safe_code` 和阶段耗时排查。不要仅凭超时推断数据库故障或重复启动。

`stop` 先持久化停用意愿；停止失败也不自动拉起。`disable-recovery` 只关闭监督意愿，
`maintenance` 表示维护；两者不自动杀业务宿主。`recover` 是监督器自身使用的单次检查，
只更新私有管理记录，不创建心跳、Job、研究或通知。

待确认启动被停用后，若子进程留下精确的 `rejected/PRE_ACTIVATION_REJECTED` 回执且已退出，
正常 `recover` 可结案这一笔被撤销的启动尝试，仍保持停用。原回执、尝试历史及真实非零退出
保持，另追加本地生命周期审计；这不是接受未知业务影响，也不释放预算。缺回执、checking、
身份不符、进程仍活或75仍拒绝。随后只有显式 `enable-recovery` 经完整当前只读准入、原退避
和限额检查后才创建一个新启动尝试；业务unknown仍阻断，不需手工修改管理文件。

对于已激活后留下真实非零退出、原回执未结案的同boot实例，自动监督仍拒绝恢复。
显式 `reconcile-exit --check-only` 只检查当前资格；去掉 `--check-only` 才发布独立的
不可变生命周期证据。既有 active 实例分支要求已停用或维护、精确旧实例已消失、无待确认启动、无残留
SDK执行者，并在控制锁及生命周期锁内完成当前完整业务准入；75及未解除的未知占用仍拒绝。
该动作不会启动宿主、修改原激活回执或stop证明、接受未知影响、解除预算或重开旧工作。

```bash
.venv/bin/python scripts/macos/agent-paper-loop-service.py reconcile-exit --check-only \
  --repo-root "$PWD" --env-file "$PWD/infra/.env.local" --project-name nexus-fosun-live
```

成功检查不是持续有效的许可。正式发布再次核验全部条件；证明先完整持久化，再登记指针。
中断留下的孤立证明必须经正常入口重新核验，禁止手工补指针。后续正常stop可凭精确证明
退役原注册，但保留原非零退出；新版本显式enable仍执行当前业务检查、退避和次数限制，
只将证明消费到一个新启动身份，子进程在激活前再次验证原件。缺失、损坏或变动的原件
均拒绝；旧证明不授权重放请求、自然槽或通知，也不清除历史未知费用。
消费该证明的新启动在精确确认健康或按既有规则明确终结后，指针与结案转换同次归档；
原证明、消费身份和新实例关联持续保留。跨boot未消费的旧证明只归档为未使用，不转成
新启动许可。管理命令总时限沿用45秒；超时表示结果未确认，原证明或指针可能已落盘，
只能核对原身份及正常入口资格，不能自动重试、清除证明或据此启动宿主。

同 schema 的既有证明继续使用 v1。跨 schema 的 v2 仅支持已验证的完整标识
`0099_research_stages` → `0105_comparison_preclaim`，不按版本大小或迁移祖先自动放行。
证明分别冻结旧 producer（包括旧管理记录中的 schema，不能倒推为旧回执字段）与本次
精确代码 revision/schema；原回执、旧尝试、真实退出及证明 hash 均保持。显式启用在完整
当前准入后登记目标绑定及配置代次，安装返回后、派发前和子进程持有生命周期锁后均复验。
发布后更换目标代码或 schema、未知证明版本、原件变化、待确认写入或新业务占用均拒绝；
不能修改原证明以继续恢复。新尝试仍只消费一次，确认后按原合同归档，不释放未知预算。
此变更不迁移数据库。回滚镜像/工作目录必须支持已有 v2 证据及 0105 数据读取；不支持
该版本的旧实现不能用于启用恢复。回滚时保留维护停用和全部私有管理证据，不删除指针、
重写旧身份或用直接启动绕过检查。

对于已消费原退出证明 P、但父进程未确认健康就退出的唯一 pending B，同一
`reconcile-exit` 提供限定于 `0105_comparison_preclaim` 的显式结案分支。要求同 boot、
完整原消费链及精确 `exited/unclassified` 回执、进程已消失、inactive 且非零非75、
无待确认写入，并在原双锁内重验完整业务准入。自动监督仍拒绝这种未分类退出。
新版本可以验证 B 当时绑定的旧 target；这只用于历史终结，父启动和子激活仍检查当前实际 HEAD。

该分支发布 v3 `pending_consumer_exit` 证明 Q，再以一次原子管理文件更新归档 P→B、
登记 B resolution、结束精确 pending 并安装 Q 指针。P 仍只被 B 消费；原 B 回执、
最后一次确认健康的 active 身份、退避及次数不变。结案不启动、不写业务接受或预算。
后续正常 enable 只消费 Q，并重新执行当前准入及子进程锁内验证；Q 的主体仍是 B，
不能退回旧 active 身份重新消费 P。Q 冻结本次目标代码，发布后更换目标仍拒绝。
证明落盘与管理提交是两个步骤；中断后只核对同一身份，孤立 Q 须重新全量检查，
已提交的结案只读回同一 Q/resolution，不重复归档或新增启动。迟到原件变化继续拒绝。
原 unknown、未知费用和预算均保留；有效的独立研究接受记录仅消除对应历史队列占用，
队列、planner 和后续写准入分别执行原资格检查。
没有数据库迁移；兼容回滚必须支持保留并读取 P、Q、B resolution 及消费状态，
不认识 v3 的旧版本保持维护拒绝，不能将未知证明解释为无证明。

系统重启前已精确激活、随后保持维护停用的实例，可在用户批准重新启用后走原
`enable-recovery`。仅在服务明确停止、旧 active attempt 与 owner/boot 精确绑定、
原 `activated/READY` 回执校验通过且配置未变时，补通既有跨 boot 恢复路径；
pending、75、未知退出及当前结案指针不进入此分支。旧回执按原版本验证，新目标按
当前版本/schema 执行完整准入，检查及安装返回后复验原件与绑定。安装失败保留 disabled，
退避或业务拒绝保留原实例和历史，随后仍可通过正常入口重验；不伪造退出0或消费历史证明。
新尝试仍受原限频、生命周期锁及激活前二次准入保护，不补历史槽、不接受业务未知。
此入口只管理同一个三股宿主，不启动普通 Worker。回滚至缺少此入口的兼容版本时保持
维护停用，保留管理文件及0099业务事实，不以手工改状态代替重新启用。

受保护的 `.secrets/nexus-agent-paper/recovery.json` 保存配置代次、版本/schema、精确进程、
启动尝试和退避；每次启动另有不可复用的 `recovery-activation-<id>.json` 回执。不得删除或
手工修改这些文件来恢复额度或清除未知。启动前重验归属、旧进程/SDK子进程、进程锁、schema
及原账户全部历史占用；新进程在持有原生命周期锁后、首次业务心跳前再次核验配置代次、
boot、SDK进程及数据库准入。旧槽、旧请求、未知费用和预算保护都按原合同保留。

仅明确正常退出、新boot且无未解除占用，或有精确本次回执的依赖断连/日历暂不可用可重验。
代码或数据异常不当作数据库断连；75/退出未确认跨boot仍保留，启动结果丢失不再次kickstart。
1/5/15分钟启动退避与每小时最多3次尝试持久化；连续同实例健康10分钟才重置阶梯，滚动次数
不清空。状态中的 `next_start_at` 取持久化退避截止时间和最近第三次登记满一小时的较晚者。
交接停机前及新尝试登记前各自按当前历史计算。时钟回退、状态损坏、归属/版本变化及未知占用均拒绝。正常status在退出75或查询
失败时仍显示可安全读取的管理诊断；数据库不可用不能沿用旧HEALTHY作为当前结论。

无新依赖或迁移。回滚先maintenance/正常stop并保留全部私有管理与业务事实，确认当前及旧版
消费者兼容后换回已验证镜像/代码；旧版不支持受保护启动时保持停用，不删除管理文件绕过。
只有具备兼容恢复入口的版本才能重新启用。受控测试/健康读回不能代替自然跨日、真实触发与
设备送达验收；21:30跟进不额外创建研究，22:00仍由既有自然槽执行。

## 9. Stop：默认关闭并保留现场

1. 将 `NEXUS_AGENT_PAPER_CYCLE_ENABLED=false`，再运行统一 `nexus-local-stack down`。它仍会检查并
   停止同一 repo/env/project 遗留的 Agent Paper 注册；功能开关不会掩盖实际托管状态。
2. 只读确认没有未解释的 queued/running Job，没有结果未知的模型调用，也没有未对账的
   `proposed`、`risk_approved`、`submitted`、`partially_filled` 订单。
3. 对 `prepared`、`researching`、`decision_recorded`、`risk_evaluated` 或 `awaiting_market` 周期，
   保留现场并记录精确阻塞；不得删记录来制造完成状态。
4. 不删除 cycle、event、Run/Job/Output、订单、raw、window、fill、ledger 或 performance。关闭开关
   只阻止新手工调用，不改写历史事实。

## 10. Rollback：应用回退与数据回退分开

首选应用回退：保持 `NEXUS_AGENT_PAPER_CYCLE_ENABLED=false`，回退应用版本但保留数据库 head 和
所有事实。FRED 自动准备没有新迁移或新表；回退应用时保留已导入的原件、宏观观察和
研究快照，不删数据来伪造“未运行”状态。出现数据合同问题时前向修复；Git 回退不是业务数据恢复。

迁移 `0058_agent_paper_schwab_realtime` 与 `0059_agent_paper_intraday_cycles` 的降级只允许在专用
空临时数据库演练。先按
[备份恢复手册](backup-restore.md)完成独立备份/恢复演练，再对临时库执行：

```bash
DATABASE_URL="$EMPTY_TEMP_DATABASE_URL" \
  uv run --project engine alembic -c engine/alembic.ini upgrade 0059_agent_paper_intraday_cycles
DATABASE_URL="$EMPTY_TEMP_DATABASE_URL" \
  uv run --project engine alembic -c engine/alembic.ini downgrade 0058_agent_paper_schwab_realtime
DATABASE_URL="$EMPTY_TEMP_DATABASE_URL" \
  uv run --project engine alembic -c engine/alembic.ini downgrade 0057_agent_paper_market_window
DATABASE_URL="$EMPTY_TEMP_DATABASE_URL" \
  uv run --project engine alembic -c engine/alembic.ini upgrade 0059_agent_paper_intraday_cycles
```

存在同账户同交易日的多 cycle、多 Agent decision 或同 scope 多版 risk proof 时，0059 downgrade
必须以 `AGENT_PAPER_INTRADAY_FACTS_EXIST` 失败；存在任一 Schwab Agent cycle、decision、authority
或 window 事实时，0058 downgrade 必须以 `SCHWAB_AGENT_PAPER_FACTS_EXIST` 失败。不得为降级删除
事实，不得在当前业务库试跑，不删除 MinIO bucket、volume、数据库或迁移历史。

## 11. 显式新手动请求（以当前实例配置为准）

该入口是用户批准的独立新请求，支持 `research_only` / `research_and_paper`，不重放旧定时失败槽。
目前已完成本地请求、原生周期、受保护 API/CLI，以及只读唤醒、一次领取和显式收尾的隔离验收。
正常宿主已接通只读队列、首次领取 dispatcher 和显式收尾调度；未知启动不重复调用。
正常 trigger 的受控来源和隔离数据库成功创建已验证，手动来源冻结要求盘内；已确认且无占用的
失败终态可显式收尾；已证明完全未执行的研究可在宿主收尾中原生取消并释放预留，未知用量和
其他有效租约继续阻止收尾。宿主协议与正常消费者已通过受控隔离验收；Workspace 显式动作、BFF 和浏览器回执流程已接通。真实来源整链与自然周期验收仍待完成。
不在当前业务库执行下述 start，不据此启用服务。完成宿主与页面验收及获准更新服务后才可使用。

从 `0169_routine_successor` 起，正式付费调度明确失败且全程没有模型调用时，同一纽约交易日、同一 UTC 账日内，在原定时窗口结束后至收盘前，可以用正常的 `research_and_paper` 手动入口接用一次原额度。账户、候选批次和正式模型配置须相同。手动请求使用新时刻、新行情和新研究。没有自动补跑，旧请求仍保留失败状态。

- 支持建周期前的已知拒绝、周期终止且未生成研究，以及全池在发送前取消、原预留逐笔释放并有零用量证明的情况。未提交、结果未知、已派发、仅部分取消、跨日或重复申请不能再次抵扣。SDK、独立研究和单股入口沿用原有规则。
- 日限、实际占用、预留和增量保护照常核算。首次研究与全池额度在同一事务提交，组合只能沿用同一周期。整批准入回滚不会留下接替记录。可按原账日只读联查 `routine_budget_successions`、`routine_budget_credits`、`routine_budget_replacements` 与实际预留和结算。已有旧额度时逐项追加接替记录，保留原账。
- 仅在未出现接替记录且完成停机、空闲、备份和兼容性核验时，可以回退到 0168。已有记录时保留 0169 及其读回校验，使用兼容该版本的回滚构建，禁止删除记录换取降级。

正常入口只读受保护配置中的 `NEXUS_AGENT_PAPER_ACCOUNT_ID`、
`NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID`、`NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID`，
客户端不能提交账户、缩减候选池、切换模型或指定业务时刻。
`NEXUS_AGENT_PAPER_MANUAL_ENABLED` 默认 false；它不解除 execution_locked。
新请求还要求 cycle 开关开启、唯一宿主心跳 30 秒内新鲜、schema 和 release 一致，以及宿主的
`nexus-manual-paper-v1` 领取协议与账户/批次/模型/预算保护/启用配置的 scope 哈希一致。
当前定时宿主不声明该协议，因此即使只改开关也会明确拒绝，不会静默排队到次日。

API：HMAC 验证的 `POST /internal/v1/paper/manual-requests`，必需 `Idempotency-Key`，
body 仅含 `mode`；`GET /internal/v1/paper/manual-requests/{request_id}` 仅读持久化回执。
所有业务时刻及 meta.as_of 使用数据库时钟。另有 `GET /internal/v1/paper/manual-requests`，以原 `Idempotency-Key` 仅查配置账户的持久化回执；查无记录返回 data=null，不能据此重放提交。Workspace 通过受认证 BFF 的同源写入校验、严格 mode body 和原请求键接线。页面先保存请求键，结果不明时只查询原键；刷新不提交。确认终态或固定安全拒绝后须显式选择新请求。

CLI 使用同一服务，不采集来源、不调用模型、不创建周期或订单：

```bash
uv run --project engine nexus-engine-manual-paper --repo-root "$PWD" \
  --env-file infra/.env.local start --mode research_only --idempotency-key "$NEW_REQUEST_KEY"
uv run --project engine nexus-engine-manual-paper --repo-root "$PWD" \
  --env-file infra/.env.local read --request-id "$MANUAL_REQUEST_ID"
```

同键先读原始回执：关闭入口、候选批次轮换、收盘或宿主停止后也不重做采集。
同键改变模式拒绝；新键不绕过旧周期、订单/预留或未知结果。当前 reader 只支持盘内同日新请求，
盘外明确返回 `MANUAL_SESSION_UNAVAILABLE`，不自动变成次日执行。
正式定时预算保护开启时返回 `MANUAL_BUDGET_PROTECTED`，不动定时专用分配，不提高额度。
GET、CLI read、刷新及重复 POST 均不能领取、恢复或重跑未知请求。

### 盘中显式授权，条件满足后由同一宿主领取

仅在用户明确授权“本交易日内条件满足后执行一次正式研究”时，通过受保护配置登记一次。将唯一键先保存在私有目录，正常 CLI 为：

```bash
.venv/bin/nexus-engine-manual-paper --repo-root "$PWD" --env-file infra/.env.local \
  register-formal-intent --idempotency-key "$NEW_REQUEST_KEY"
.venv/bin/nexus-engine-manual-paper --repo-root "$PWD" --env-file infra/.env.local \
  read-formal-intent --idempotency-key "$NEW_REQUEST_KEY"
```

登记返回意图编号和当日交易所收盘截止。待准入意图没有正常请求、预算预留或模型派发权。宿主优先处理原自然槽及现有工作，在同日原日槽五分钟认领窗口结束后复查；仍阻塞时保留原因。转换成功后，用回执的 `request_id` 走既有 `read --request-id` 跟踪。旧未知、有效租约、经济预算绑定及正式准备沿原入口判断。到期后仅查原键；未转换的 pending 可显式 `cancel-formal-intent --idempotency-key`。

`checking` 表示转换事务尚无可消费的确定结果。仅查原身份，宿主重启也不重新转换。维护镜像可读，禁止登记、转换和派发。已有意图时保留 0114 数据，应用回滚到同 schema 的维护镜像。聊天中的授权须由操作者调用一次登记入口才能落盘，宿主只消费数据库事实。

0075 迁移增加不可变请求及回执、仅研究原生终态分支和数据库执行门禁；只在隔离库验证。
有手动事实时不得直接降级删除，应用回退保留 head 与原始事实；尚无主库迁移或服务部署。
旧应用对新 head 的兼容性须单独验证；不能把保留 schema 等同于旧镜像可直接启动。

### 本地隔离的柔性 critique 预算候选

`codex-sdk-chatgpt-v10-flexible-stage-budget` 仅用于隔离验证。正常 `nexus-openai-local setup`
需显式加 `--flexible-stage-budget`、现有完整输入配置参数及 `--database-url-file`（受保护的
`nexus_diag_` 连接文件）；实际数据库也必须通过隔离检查。业务数据库拒绝登记，默认选择、
正式周期和正式输出资格保持不变，不通过注册启用任何业务周期。

新配置的 Job/handler/lease 仍为 180/195/210 秒。critique 仅使用父截止扣除自身关闭 7 秒、
synthesis 完整 45+7 秒后的余量；terminal 5 秒已从父截止扣除。research 60 和 synthesis 45
上限不变，准备与关闭计入原截止；无余量不调用 SDK。新计时记录显式绑定候选版本；旧
v7/v8/v9 的配置哈希、分配和计时 JSON 保持原样。没有重试、额外调用、token 或字节额度。

隔离回归使用正常准备/原生候选准入、完整候选池及精确 Worker，SDK 外部端由替身返回。
这证明接线与边界，不证明自然模型会在期限内完成。未应用迁移、未正式登记或选择候选。
撤回时仅撤回本地候选差量；不得用候选结果改写旧失败或实际运行证据。


## 完整输入耗时诊断（本地候选，非正式验收）

`full-input-timing-diagnostic-v1` 仅用于独立测量历史完整输入的三阶段耗时，
不是 v9/v10 正式模型配置，不登记、选择模型或创建 Run/Job/周期。
入口支持精确冻结身份的 v9/v10 来源，只读核对原正式周期的完整候选清单、事件哈希链、同模型同版本和冻结快照归属，
在全池容量检查通过后只观察指定来源的一份研究。输出标记为当前代码重建，
不声称还原旧调用字节或继续旧请求；完整前序结论仍由正常 staged 验证器传递。

正常入口（只有另行批准真实诊断调用后才执行）：

```bash
uv run --project engine python -m nexus.ops.full_input_timing_diagnostic \
  --repo-root "$PWD" --source-run-id <历史终态研究Run-ID>
```

固定总观察上限 300 秒包含来源检查、初始化、三个阶段及清理；committee 截止为
总截止减 5 秒，每个阶段另留自身 7 秒清理及后续各 7 秒清理，允许观察首阶段超过
旧上限。最多三次调用、96k 输入/8192 输出与 100479 字节限制保持；不能设置任意上限。
这只测量耗时，不证明正式 180 秒合同能完成，也不改变 handler/lease 或执行许可。

规范私有输出是 `.secrets/nexus-full-input-timing/<source-run-id>/`。
来源加载前持久化独立身份及不可重放 attempt；叶子存在一律拒绝，不能删除或换目录
重试未知结果。result 仅保存阶段计时、用量已知部分和安全状态，不打印模型内容或账户事实。
失败或进程中断保留 attempt；旧业务事实不变。撤回候选代码时保留该私有归档。
回执另记加载/验证/编译合计、阶段总墙钟、SDK 分阶段耗时、首推理/首回答及终态通知时间。
通知时间只代表本机收到消息的时刻；远端排队与推理无法进一步拆分。SDK 外的阶段余量包含输出解析、绑定验证和本地调用开销，不冒充纯模型执行时间。
2026-10-17（北京时间）已完成一次获批的 v10 AVGO 冻结输入独立观察：总耗时
88.680 秒，research/critique/synthesis 分别为 45.629/22.776/14.746 秒；
三次调用用量完整，业务表前后摘要一致。它只证明本次观察完成，不还原旧请求的
远端耗时，不证明正式自然周期或尾延迟可靠性；正式 180/195/210 秒合同未调整。
具体证据见主线交接文档当日记录，私有 attempt/result 必须保留且不可重放。


## v10 正式柔性阶段预算接线（本地候选，尚未启用）

正式 v10 沿用 `codex-sdk-chatgpt-v10-flexible-stage-budget` 的精确冻结 hash。
新增 `--formal-flexible-stage-budget` 仅接受显式 formal/full-input 的正常 setup；
原 `--flexible-stage-budget` 仍只用于隔离库，不可隐式改为业务登记。
setup 只登记待选择版本，不创建研究或自动改运行配置；默认研究仍排除这些专用版本。

正式入口必须证明原周期的完整候选清单、事件链、同一冻结模型和快照 context。
Worker 根据已登记的精确 profile 使用原180/195/210秒合同，正常记录和读取阶段轨迹。
输出、组合合成、管理历史读取、目标基线、预算保护及未调用任务作废复用原资格验证；
300秒观察身份始终无业务模型、Job 或输出绑定资格。

迁移草案 `0078_formal_v10_output_binding` 只向现有 SQL 正式分支增加精确 v10 hash，
不改写0077或历史事实。后续切换前须备份并核验代码/数据库兼容性，先部署受支持版本再
登记和选择新模型；本轮没有对业务库执行这些动作。出现 v10 正式输出绑定时直接降级会
被 `V10_OUTPUT_BINDINGS_EXIST` 拒绝。回退应先停用 v10 新任务、保留所有事实；即使没有
绑定，也不能假定旧镜像能正确处理新登记模型，须单独核验消费者兼容性，不删除事实通关。

三/五候选买入及不交易受控 PostgreSQL整链（替身模型）、内部成交/账本及 API/BFF
读回已经通过，活跃目标作为下一轮基线的读取亦通过。研究耗时波动和真实自然周期仍未
证明稳定；180秒预算没有扩大，本机运行版本及选择仍是旧版本。

### 2026-10-15 same-day recovery candidate (local qualification only)

7617eded adds explicit --same-day while preserving the default prior-UTC-day guard. Only terminal failed research with expired lease, no occupied orders, quiescent processes and verified original frozen input/request/terminal metadata is eligible. Unknown usage and its reservation remain unchanged; no old invocation is replayed. New audit schema paper_same_day_close_v1 preserves old v1 audit semantics, verifies later reads at the original audit time and rejects changed facts. A second process check fences commit; late failure rolls back. 129 targeted tests, Ruff, Mypy and review passed; image candidate-4b540cf09743 matched 658 source files. Real failed input was checked read-only, not disposed. Main remains 199c754b/schema0078. No deployment, real seal or new cycle has run. Before rollback, stop new manual requests and retain all new facts; old consumers are not assumed compatible with new audit receipts. Private evidence: .secrets/same-day-close-qualification/verification.json.


### 2026-10-15 manual preparation diagnostics candidate

Candidate 92276fa3 fixes primary trigger diagnostics lost by manual dispatch, including secondary failure while recording unknown or disposing resources. Only fixed trigger_request/trigger_reservation/trigger_provider phases, allowlisted error codes and fixed exception kinds are emitted; original response text remains hidden. Unknown or preparing requests remain non-replayable. No migration, retry, admission, usage, budget or execution permission changes.

368 focused unit tests, 89 isolated PG regressions, 5 post-review targeted PG checks, Ruff, Mypy and independent review passed. Qualification covers same-day failed research disposition through a new v10 request claim/reservation, and normal three-stock v10 HTTP/CLI/host -> trigger_once -> native cycle/research Job persistence with controlled sources, not a live model or simulation acceptance. Candidate image matches 643 Python/migration/project files. Current real batch/model hashes and synthesis prompt read back valid; the old masked preparation cause remains unknown and must not be inferred from tests. Main/runtime and the existing unknown request were not changed. Evidence: .secrets/manual-preparation-diagnostic-qualification/verification.json.


### 未建周期的未知准备收尾（本地候选，尚未部署）

候选入口 `nexus-engine-manual-paper close-unstarted-preparation --request-id <UUID>` 沿用主仓库与受保护环境配置。必须显式指定旧请求，不自动封存或自动创建下一请求。该入口追加独立审计，保持原 unknown 与原预算，不重放旧调用。需原生产者身份及已审查调用顺序、原生认领/周期绑定缺失、实际进程退出和账户无占用的完整证明；缺失或变化返回固定 `MANUAL_PREPARATION_CLOSE_BLOCKED`。维护与正常服务启动共用生命周期锁，持有至提交。

当前真实旧请求尚不符合该候选证据门槛：心跳早于 preparing，事件未绑定原生产者身份。隔离成功不能授权真实收尾、部署或新周期，也不能还原旧屏蔽异常。不得为通过该记录放宽身份规则，或通过重放采集/模型来补历史事实。


### 明确接受历史准备结果未知（本地候选，尚未部署）

`nexus-engine-manual-paper acknowledge-unknown-preparations --request-id <UUID> --claim-id <UUID> --claim-id <UUID> --claim-id <UUID> --claim-id <UUID> --accept-unknown-effects` 使用正常主仓库、受保护配置和数据库时钟。只支持一次明确绑定的一条 unknown 手动请求及四条空回执定时认领，不自动扫描并接受其他未知记录。此入口不证明旧生产者顺序、模型调用或费用为零：原请求、事件、认领及预算全部保留，只追加 `paper.preparation.unknown_acknowledged` 审计以解除这五项调度占用。

维护期间使用既有生命周期、schema、账户和预算日锁，持有至提交；生产者必须退出。读取者重新验证原事实及审计链，迟到周期/认领、事实变更、额外未知占用、有效 Run/Job/租约/订单均拒绝。旧请求和槽位仍不可重放，新任务仍须正常独立准入；仅允许现有本地 Codex 套餐及原额度，受保护经济预算或付费模型不适用。当前零内部定价不回推历史费用。历史正常完成回执按原 route/schema/槽位或请求绑定解码；旧恢复回执按精确前驱和历史周期前缀读取，后续合法周期不使旧回执失效。

对**全新的正式 Sol 研究**，用户已明确接受一项有限的历史风险：即使上述准备处置或自然槽处置的原付款来源无法证明，已接受的旧身份也可以与新研究按自己的当日共享预算准入并存。历史费用仍可能影响共同额度。保留旧 unknown、已有预留和不可变审计，所有旧键永久封锁。以北京时间 2026-11-03 01:25 为前瞻边界，仅该时点前已存在的两类有效处置（每类至多一份）可用于之后的新身份，过往失败槽不能因新规则重新取得发送权。此例外仅适用于正常日槽及显式 `research_and_paper` 的已登记 Sol 配置。每次新派发前重验历史证明；已发送阶段照常记账和清理。新的未知操作须按自身恢复规则处理。独立研究、恢复触发及经济通道不从此例外取得资格。

`nexus-engine-manual-paper check-formal-admission` 用正式配置和数据库只读事务检查手动入口当前能否排队，不创建请求或预留，不采集行情。随后正常 `start --mode research_and_paper` 以独立新身份在锁内重验；价格、准备、账户、完整资金预留和后续阶段许可仍由原生产者执行。同日已有经济绑定时不得使用此例外，先建立的付费正式手动请求也阻断冲突绑定。日槽仍受自身精确时段及经济绑定发布截止约束。


本切片不新增迁移或配置，不部署、不处置真实记录、不启动宿主或新周期。候选可在无真实审计时撤回；未来若批准应用并产生审计或后续事实，回退必须先停用新入口并保留数据、核验消费者兼容性，不能直接删除审计恢复旧调度。隔离测试中正常 CLI/宿主 dispatcher/native 入口已可创建独立三股票周期和三个研究任务；来源受控、模型未调用，不代表真实研究或内部模拟验收通过。

#### Workspace 已处置 unknown 的只读恢复回执（本地候选）

正常配置账户的 GET/CLI 读回，在每次核验处置审计链及原事实绑定后，可附加 preparation_disposition=unknown_acknowledged。这不是新的业务状态、执行许可或费用结算；原 status/code/cycle 及预算不变。canonical reader 不调用投影，避免审计证明递归。未处置时该字段省略，保持旧七字段；非法组合、审计变化或迟到事实仍拒绝，不从请求参数接受该字段。

页面保留 unknown 和历史不确定说明，并提供“开始新的请求”。动作仅移除本地原请求引用，不请求维护、不重放旧 POST、不自动创建周期；用户随后显式开始才生成新 key，后端现有账户、预算、时段、来源和风控准入保持。GET 失败或回执不合格时撤销旧展示回执，保留原 key 并禁止复位。该说明不表示其他账户占用或市场准入已经通过。

本候选无迁移、依赖或配置变更。新版页面兼容旧七字段 API，后续获准部署时先更新兼容页面再更新 API；应用回退先回退 API 再回退页面，保留全部审计与历史事实。本轮仅本地和隔离验收，未更新实际 Web/API/Worker，也未启动真实周期。


### 当前生产者 preparing 中断恢复（本地候选，尚未部署）

正常宿主将 preparing 与 `paper.manual_preparation.execution_started` 一同提交，记录执行身份、生产者 revision/PID 和请求事件哈希；进入正常 trigger（包括刷新和来源准备）前，另行提交 `effects_possible`。执行身份同时进入原生认领哈希与周期首事件，账户锁内校验，旧身份不能在维护后继续创建周期。旧记录没有这些事实时，不推断“未调用”，继续使用其原恢复合同。

正常维护入口为 `uv run --project engine nexus-engine-manual-paper --repo-root <主仓库> --env-file infra/.env.local recover-preparation --request-id <UUID>`。该入口不停止服务；须先按既有流程确认生产者退出，且源码、schema、受保护账户匹配。生命周期锁、账户锁和相关 Job 行锁持有至审计提交；活动研究 Job、有效租约、订单投影占用或不完整证据均拒绝。Worker 用 `SKIP LOCKED` 认领；维护不会执行或取消已有研究 Job。

只有正向证明尚未进入外部操作、无原生认领/周期且其他准入无占用时，追加 unavailable / `MANUAL_PREPARATION_CANCELLED` 与独立审计。已经可能调用但结果未知时，仅追加/保留 unknown 及审计，费用、预留和原认领不变，不因此允许新请求；发现已存在周期时只核对并连接原周期，不创建第二个周期。审计失败整笔回滚；重复维护只读回同一结果。所有旧 key 均只读原记录，新的独立 key 仍走全部既有准入。

GET/CLI 每次验证原事件链、处置锚点、周期执行身份及哈希；未知认领变化或迟到事实使旧处置失效。Workspace 区分安全取消、未知保留和已找到原周期；读回失败即撤销旧处置展示与复位能力，刷新不发起业务写入。此候选不改研究时间/token/预算、不增加重试，不改变定时合同或执行锁。

无新迁移、依赖或配置。未来部署需协调兼容 Web/API/Worker/宿主；在产生新执行日志后，不应恢复不校验执行身份的旧生产者。回退先停新入口与生产者，保留全部请求、认领、审计及周期，核对消费者兼容性后再选择版本；不能删审计恢复调度。上述命令说明不是部署或真实处置授权。

#### 显式接受当前准备结果未知

处置前可通过正常配置入口检查当前资格：

```sh
uv run --project engine nexus-engine-manual-paper --repo-root <仓库> --env-file infra/.env.local check-preparation-acceptance --request-id <UUID>
```

该命令复用接受入口的源码/schema、执行证明、生产者退出、任务/租约、账户占用和历史封存检查，并持有相同的必要维护锁。它不调用审计写入函数，不改变请求、事件、Run、Job、预算或订单；这是带锁的无业务写入检查，不是 PostgreSQL 的 `READ ONLY` 事务。锁争用仍固定拒绝，命令退出后释放锁。返回 `eligible_at_check`（仅检查时满足条件）或 `already_acknowledged`（原处置证明有效），附请求 ID、数据库检查时间、`check_only=true` 和执行锁；不得把回执当作实际处置授权或新周期准入。已接受分支允许后续合法工作，仍验证原证据。实际接受不消费检查回执，必须独立重验全部门禁；迟到事实、版本或占用变化可能使其拒绝。检查不停止服务，不刷新凭据，不调用模型或来源。

仅在用户明确接受指定请求准备结果仍未知后，使用同一正常入口并增加 `--accept-unknown-effects`：

```sh
uv run --project engine nexus-engine-manual-paper --repo-root <主仓库> --env-file infra/.env.local recover-preparation --request-id <UUID> --accept-unknown-effects
```

默认不带此参数的恢复语义不变。该参数支持已有完整当前生产者 STARTED/EFFECTS 执行日志且没有周期的 unknown 请求（包括已追加 unknown_preserved 恢复回执的请求）。无认领时沿用 v1 证明；存在唯一 explicit-manual 空响应认领时，v2 从原请求、preparing 时刻和 execution 重建原生请求哈希，并绑定认领 ID、actor、route、schema、key、内容与创建时间。其他或损坏认领仍拒绝，不回填原响应，不替代历史五项未知处置。首次接受须核验生产者退出、原证据、其他认领、研究任务/Run/有效租约及账户订单占用。既有生命周期/schema/账户锁持有至提交；全局审计锁及短时 Jobs/leases/Run 表锁采用非阻塞获取，竞争时整笔拒绝并回滚，不等待、重试或干预正常研究。

只追加 `paper.manual_preparation.unknown_accepted` 审计。原请求、unknown 事件、执行日志、未知费用及全部预留保持原样；正常 GET 复用 `preparation_disposition=unknown_acknowledged`，不增加业务终态或执行权限。后续合法新周期不改变旧审计；重复操作返回同一接受结果，无需再次停止新的合法生产者。新请求仍独立检查账户、任务、预算、数据与执行条件，不能通过本次接受直接判定账户可用。

执行占用检查不把所有历史 `prepared` 都当作活跃研究：仅当唯一研究 Job 的身份、输入哈希、scope 和时间精确绑定，单次自动尝试已经 `failed/dead_letter`，当前 attempt 已结束且与失效 lease 的 token/fence 对应、无重试路径时，才视为没有执行占用。无 Job、多 Job、身份或时点不符、有效 lease、其他非终态仍拒绝；真实进程退出检查独立保留。此判断不封存该 Run，也不结算或释放未知用量/预算；账户周期仍须通过原有完整准入及有效历史封存验证。

读回只验证该请求的原事实及审计，不绑定全局空闲状态或最新版本。迟到认领/周期、原事件或审计变更均使接受证明失效；即使证明失效，已经存在的接受审计仍永久阻止旧执行身份继续认领、建周期或补写触发结果；触发收尾与接受使用同一账户锁。旧 key 只读旧 unknown，不可重放。正常手动、宿主和原生触发准入仅豁免当前仍有效证明绑定的精确认领，之后合法新请求不使旧证明失效。

无迁移、依赖或配置变更。代码部署本身不处置真实记录，也不启动宿主或新周期；真实未知影响仍须该笔请求的明确接受。部署须同步兼容消费者与生产者；有接受审计后，回退先停新入口及生产者、保留全部事实并核验旧消费者兼容性，不可删除审计或直接恢复不认识该执行拦截的旧版本。

### 正式触发的当日输入准备

正式 manual / scheduled 入口在原生触发认领提交后、创建周期前，复用日线、当日身份、宏观和趋势准备。manual 的范围来自精确 request / execution / claim 与模型、批次哈希；scheduled 保留原定时窗口，槽位之后不新采集身份。已有合格材料只读复用，未知或失败不自动重试。宏观仍允许原有 unavailable，其余必要材料不降级。

准备后通过正常研究快照 builder 冻结新 snapshot，再核对实际正常选择结果、精确 ID、observed_at 及当日 identity binding。旧快照不改写；最终 decision_time 仍由原正式行情流程取得，收盘、价格及时效检查不变。未来非固定白名单异常写入固定 AGENT_PAPER_TRIGGER_FAILED 与 external_effects=unknown；收尾写入失败另记脱敏诊断，不覆盖首异常，也不把未知认领判成已知终态。

### 准备与维护失败诊断（本地候选，未部署）

正常宿主准备日线、宏观、趋势及身份时，异常保留原业务结果，附加固定的
`failure_phase`、`failure_point`、`failure_code`。子步骤区分范围检查、归档、采集、
导入、快照及读回；未细分的外层异常使用 `operation`，不冒充已知根因。
已有归档、采集不可用或验证拒绝仍返回 `unavailable`，另输出
`agent_paper_preparation_unavailable` 安全事件，不增加重采集或重试。
宏观 HTTP 拒绝仅可附经过范围校验的整数 `http_status`，不输出响应正文。

正常 manual-paper CLI 的失败回执保留原错误码，并附 `operation_stage`、
`operation_code` 和 `transaction_outcome`。阶段区分事务开启、业务处理、提交、
回滚、session 关闭、engine 清理与生命周期解锁；后续清理失败记录在
`secondary_failures`，不会替换最初失败。`committed` 只在提交正常返回后设置，
提交异常或取消均保持 `unconfirmed`，不能由非零退出推断未提交或再次执行。
先以正常只读入口核对持久化事实；这些字段不是新的恢复许可。

进程检查的 `HOST_IDENTITY_UNCONFIRMED` 保留原拒绝含义，并可附
`diagnostic_reason`：`ANCESTOR_MISSING`（祖先缺失）、`ANCESTOR_CYCLE`（进程链循环）、
`OWNER_MISMATCH`（属主不符）或 `EXECUTABLE_MISMATCH`（执行文件身份不符）。
封存 CLI 和准备检查封装均保留该固定原因；旧回执未带原因时保持未知。
字段不包含 PID、路径、进程参数或属主标识，不改变身份准入和失败后的处理权限。

诊断字段全部采用固定白名单，原异常、SQL、账户资料及凭据不进入输出。
新诊断无法追溯还原旧的被屏蔽异常；它也不保证上游一定提供足够信息确认根因。
本候选不改变预算、180 秒研究合同、执行锁、失败停止或旧请求不可重放边界。

## 三股票历史研究案例（本地隔离候选）

`nexus-engine-historical-pool` 复用已验证的完整 v9/v10 历史三股票冻结输入，
以当前已选且精确匹配的 v11 配置进行新的历史观察。它不继续旧 Run，不创建业务
Job/Run/Output、周期、目标或订单，也不取得正式输出资格。研究与组合复用现有
committee、完整池容量检查、组合 transport 和引用验证器；没有调用正式 Worker，
因此此入口及其替身测试不能替代正式 Worker、API 或四页面验收。

分开的正常命令如下；`prepare` / `read` 与模型替身隔离验证不代表已执行真实观察。
真实 `run` 须在用户当前批准的范围内执行，失败或未知不得重跑：

```bash
uv run --project engine nexus-engine-historical-pool prepare \
  --repo-root <配置所在主仓库> --source-cycle-id <历史完整三股票周期ID>
uv run --project engine nexus-engine-historical-pool read \
  --case-dir <私有案例叶子目录>
# 只有取得独立真实观察授权后才可执行：
uv run --project engine nexus-engine-historical-pool run \
  --case-dir <同一私有案例叶子目录>
```

`prepare` 使用正常配置解析及只读事务，校验配置账户、来源终态及哈希链、完整池、
冻结证据、快照上下文、历史组合投影/目标、历史日历和当前 v11 身份。全池预检也在
保存前完成，不调用模型或重新采集来源。私有文件为主仓库
`.secrets/nexus-historical-three-stock/<source-cycle-id>-v11/case.sqlite3`，目录0700、
文件0600；同源同版本叶子已存在时拒绝覆盖，后续只读。不得复制或换目录重跑。

隔离库只有案例与诊断输出两张表，无业务连接。执行前先提交不可重试的未知认领；
进程中断、超时、无效输出、用量未知均停止，不继续下一只或组合，不自动重试。
完整池准备最多195秒，每只 v11 研究最多300秒、三次调用、96k输入/8192输出，
各自保留现有关闭和后续阶段余量；组合沿用现有单次 transport 的实际超时及
64k输入/8192输出，不提高现有上限。私有诊断记录已知用量与未决状态，不释放正式
未知预留、不写正式预算，也不宣称对共享业务预算取得了新的排他预留。

`evidence_as_of` 是历史证据时点，`compiled_at` 是本次编译时点，
`observation_started_at/finished_at` 是本次实际调用时间。组合的 decision_time
保留历史值，admitted_at/expires_at 仅描述本次诊断，不代表当时已经形成研究。
每只结果保存独立 output_id、完整角色结果与用量；组合保存完整输入、哈希和引用。
读回重新验证案例、输出哈希及组合绑定；终端只输出固定状态/诊断，不展示账户或研究正文。

研究三阶段返回后，`HISTORICAL_RESEARCH_NOT_ACTIONABLE` 仍由原语义与质量门禁拒绝。
新回执的 `diagnostic.research_rejection`（version=1）分别保存 `semantics_valid` 和
`quality_complete`；两者可能同时为 false，因为 v11 语义门禁本身包含质量完整要求。
`reason_codes` 为拒绝时的固定条件：语义/质量、审查结论、证据审查票与状态、未解决异议、
角色数量、方向/动作、正反论据及审查覆盖等；该安全摘要只保存布尔值、计数和固定代码，不复制
研究正文、缺失证据原文或账户信息。`assessment_conclusion_downgraded` 区分综合时因
证据审查未支持而收紧结论的情况，避免把有效结论和原模型表态混淆。
这些字段只解释拒绝，不替代原准入；原 unknown、已知用量、未知预留和不可重试规则不变。
旧回执缺少该字段时仍表示具体原因未保存，读回不得推断或补写。此诊断仅覆盖历史案例
入口的上述拒绝点，不表示正式 Worker、API 或页面增加了相同诊断。

本地诊断候选进一步在同一受保护案例库的独立 `historical_rejection_details` 表保存
拒绝时已经返回的结构化最终审查意见：逐项原论据及引用、claim_id、状态、理由、
缺失证据和受阻结论，绑定完整案例哈希、成员序号及内容哈希；不保存完整模型输入、
原始响应或内部推理。普通 `read` 仅返回 `private_detail_available`、逐项ID/枚举/计数，
不会打印这些正文。只读排障可在私有库核对原文，不得向聊天或日志复制账户/研究正文。
捕获或私有写入失败时，若安全诊断仍可写，保留原拒绝及已知用量并记
`rejection_archive_status=UNAVAILABLE`；安全写入也失败则退出，认领仍保持unknown，
不得重试模型。诊断失败不会放宽准入或释放未知预留。

旧两表案例保持原样可读，不追补不存在的细节；新三表案例由新读回验证，旧版本会返回
`HISTORICAL_CASE_DATABASE_INVALID`，避免旧读回意外输出正文。该变更仅为私有归档格式，
不迁移业务库。撤回代码时保留新增归档，并使用兼容读回；不得删表以伪装成旧格式。

新增的独立 NVDA 观察使用显式入口，不允许复制旧案例后换目录重跑：

```bash
uv run --project engine nexus-engine-historical-pool prepare-nvda-observation \
  --repo-root <配置所在主仓库> --source-cycle-id <原历史案例周期ID>
# read/run 沿用上述入口，case-dir 使用本命令创建的固定新叶子目录。
```

该入口仅接受完整三股票历史案例中已结束、在 NVDA 研究可用性校验拒绝的 unknown。
原案例只读保留；新身份绑定原完整输入与全部持久化回执哈希，固定保存于
`.secrets/nexus-historical-nvda-observations/<source-cycle-id>-v1/case.sqlite3`。
同源只创建一次，目录已存在即拒绝；执行前验证固定路径、来源未变化及完整池容量，
不能通过复制目录再次执行。准备与执行均通过正常配置、只读数据库事务重新核对精确
v11 身份和当前共享预算，检查不创建排他预留、不释放旧未知费用或预留。

本次显式额度为 NVDA 三阶段最多3次调用、300秒、96k输入/8192输出，组合调用0次。
来源的旧预算字段保留作为原始证据，本次额度由 `observation_limits` 单独显示。
完整池均须校验，但只执行 NVDA；调用前先持久化不可重试认领，失败、超时、取消或
未知即停止。成功只表示这份历史证据下的新 NVDA 观察合格，不表示三股票或正式周期通过。
新回执保留同一拒绝诊断；读回同时核验完整来源绑定、NVDA标的/快照/证据/时点及原序号。
原 `compiled_at` 和 `evidence_as_of` 保留，新身份的 `prepared_at` 与本次调用时间独立记录。
只写新私有诊断库，不执行组合、订单或账本，不修改原观察和正式服务。

当原三股票案例及独立NVDA v1观察均已结束，且v1记录未解决意见但缺少逐项私有详情时，
显式新的诊断使用 `prepare-nvda-rejection-diagnostic --repo-root <主仓库> --source-cycle-id <来源周期>`。
它只创建固定的`<source-cycle-id>-rejection-v2`叶子，不接受任意attempt编号；已存在即拒绝。
新身份绑定完整原案例、v1回执/身份、当前诊断与研究接线源码哈希。prepare与run均先校验
完整三股票容量、精确v11配置与现有预算，并以回滚事务验证私有详情写读；失败不调用模型。
run还核对父回执和代码未变，只调用NVDA，仍为3次/300秒/96k输入/8192输出，失败停止。
取消记录为CANCELLED；详情存储预检失败保留HISTORICAL_DIAGNOSTIC_STORAGE_UNAVAILABLE。
read只读验证父绑定，不做写入探针或配置查询。旧两份观察、未知用量及正式服务保持不变。
新的意见属于新观察，不能当作旧三项正文的恢复。无业务库迁移，撤回代码必须保留新归档，
由兼容版本读回，不删目录重试。该入口不授予正式Worker输出或内部成交资格。

当上述新NVDA诊断已成功，可以用`prepare-pool-completion --repo-root <主仓库>
--source-cycle-id <来源周期>`创建独立的三股票比较案例。固定目录为
`.secrets/nexus-historical-three-stock/<来源周期>-completion-v1`，只允许一次；
prepare/run/read绑定同一完整冻结池、成功NVDA原件及回执。只读复用NVDA输出，不重跑它，
仅新调用其余两股（各3次/300秒/96k输入/8192输出）及组合一次（195秒/64k输入/8192输出）。
prepare/run按三个保守预算单位重验当前配置与共享额度，不新增正式预算预留。
这是额度校验，不是排他额度预留；各诊断的新用量单独保存，旧未知事实不变。
正常`run/read --case-dir <该目录>`沿用原CLI；失败或未知不续跑。读回区分复用1份与
新调用次数，不把历史NVDA用量记成本次费用。组合拒绝保留固定绑定/引用/动作/schema码
及已知用量。正式资格始终为false，执行状态为`HISTORICAL_EXECUTION_NOT_ADMITTED`。
缺少正常Job/Run、组合基线与风险原件和合格执行窗口时不制造订单/成交/账本。
不推送或部署即可隔离验证；撤回代码保留新私有事实，由兼容消费者读取。

`prepare-pool-assessment` 是同一有界比较入口的独立一次性身份，固定后缀
`-assessment-v1`；沿用上述完整池、成功NVDA原件、额度与调用上限，旧completion和
旧观察不可重放。仅此身份复用正常`safe_no_trade_intent_shape_valid`允许合法
`partial/watch/none`进入组合；保留原assessment、审计投票、缺口和未解决意见。
原assessment仍主张买入、审计failed、角色或引用不合法时仍拒绝。组合只能对partial
选择`defer`，读回重验资格和角色原件；`observed`只证明私有观察完成，不代表研究全部
complete、正式周期或成交验收。`deferred_research_count`单独报告，执行资格始终关闭。
新拒绝回执v2保存原/最终stance、action、quality、audit vote；安全汇总仅输出固定枚举，
意见正文仍为私有。旧v1不补字段、不倒推历史；回退消费者必须兼容新profile/v2归档。

预测资料的只读可得性检查采用正常模块CLI，不调用模型或业务库：

```bash
uv run --project engine python -m nexus.ops.forecast_probe probe \
  --repo-root "$PWD" --symbol AVGO --as-of '<原证据UTC时点>'
uv run --project engine python -m nexus.ops.forecast_probe read \
  --directory '<主仓库>/.secrets/nexus-forecast-probe/YYYYMMDD-AVGO-v1' \
  --as-of '<原证据UTC时点>'
```

复用受保护本地FMP配置，仅固定域名analyst-estimates、annual/page0/limit10；
单次请求无重试，新0700目录先占用，成功原件和安全回执0600留存。HTTP拒绝不保存
错误正文，也不凭状态码推断完整套餐权利；目录存在只用read，不换目录重试。
新输入适配器`current_context`只产生partial、不可执行的私有诊断上下文，未接业务研究。
本次received_at晚于旧截止时拒绝旧绑定；预测所属财年/date不能充当来源版本发布时间，
即使本次可访问也保持`FORECAST_VINTAGE_UNVERIFIED`，不得回填旧快照。
增强预测资料不足不阻塞合法defer流程，也不会自动解决研究意见。

10月16日原案例没有匹配的后续执行行情归档，仍标记 `EXECUTION_WINDOW_MISSING`。
最小补证方案是取得同一批 Instrument 在历史决策时点之后、满足既有执行窗口/质量/
可用时间条件的真实行情原件并独立归档，验证标的绑定及严格解析。今天新产生的研究
不能冒充历史当时可得结论；若要使用这些原件做历史成交，仍需单独定义并验收隔离
反事实执行入口，不能导入正式历史周期。另一条已有路径是在未来新周期采集匹配
的新输入和执行行情，走原正式准入。当前候选没有实现或证明内部成交、账本及页面闭环。


### 同一真实暂缓归档的隔离业务消费（本地候选，未部署）

`nexus.ops.historical_assessment` 只消费已完成的三股票 assessment 归档，不运行模型。
先用现有本地备份恢复流程建立独立 `nexus_recovery_*` 数据库，并在该副本应用
0080/0081；不向正式数据库运行。配置入口读取主仓库的本地对象存储配置，
`DATABASE_URL` 必须由隔离验收进程显式提供，不在 shell 命令或日志输出凭据。

```bash
uv run --project engine python -m nexus.ops.historical_assessment   --source-repo '<受保护配置所在主仓库>' --case-dir '<既有assessment归档目录>'
```

入口核验原件与完整池，创建独立、不可变的来源绑定，通过正常 Worker 消费三个研究
Job 和一个组合 Job，再调用正常组合收尾。相同来源/归档不可重复消费；失败保留副本
内已落盘事实，不能删除来源后重试。原观察 ID、输出 ID、结论、缺口和用量保存在来源中，
业务规范化使用新 ID；证据时点、原观察起止与本次导入时间分别保存。消费任务的新模型
用量为零，不表示原观察费用为零。只读对象存储用于原身份与证据的严格读回。

来源周期、研究 Run 及其全部 Output 都没有执行资格；数据库拒绝策略决策与执行引用，
缺少/错绑组合 Output、倒灌可见时间和额外研究 Output 也拒绝。API/BFF 展示原 partial
和来源时间；周日工作台不会把历史归档伪装成当前交易会话，历史决策页可按原日期查看。
正常收尾为 `PORTFOLIO_ASSESSMENT_DEFERRED`，没有订单、成交或新账本事实。

下一轮检查使用真实数据库时间，先等待保留租约自然到期，再复用原账户占用检查。
账户 ready 仅说明该归档没有遗留执行/研究占用，不等于交易时段、宿主、最新数据或
下一次模型研究均已通过。不得伪造将来时间、修改原失败或补造行情来通过下一轮准入。
有新增来源事实时 0081 拒绝降级；回退保留数据并使用兼容消费者。本地迁移和此入口
不包含任何正式服务更新授权。

### 失败组合调用的未知用量接受（本地候选，未部署）

这是一项显式维护动作，只解除精确失败 synthesis 对后续调度的历史占用；不是费用结算、
研究合格、组合成功、合理不交易或执行许可。原 Run/Job/Output、unknown 用量和全部
reserved 预算保持不变。当前预算核算仍包含原预留，新请求仍可能因额度不足被拒绝。

正常入口（须在批准部署及真实处置后使用；本地隔离验证不授予真实写入权限）：

```bash
uv run --project engine nexus-engine-manual-paper --repo-root <仓库> --env-file infra/.env.local check-synthesis-acceptance --cycle-id <UUID> --run-id <UUID>
uv run --project engine nexus-engine-manual-paper --repo-root <仓库> --env-file infra/.env.local accept-failed-synthesis-usage --cycle-id <UUID> --run-id <UUID> --accept-unknown-usage
```

两个命令在首次处理前都核验正式宿主已停止。已干净停止的只读宿主若经正式归档接续自同一笔原生
Responses 定时组合，命令重验原研究退出、调度认领、请求和清理证明后，复用原生研究的进程核验。
首次接受在提交前再次检查相同停止和进程身份。此操作保持付费与 Bark 的现行宿主状态。

隔离原生数据库快照验收时，可在这两个命令显式成对附加
`--recovery-producer-repo-root <原宿主仓库>` 与
`--recovery-producer-env-file <原宿主受保护配置>`。命令自身的 `--repo-root` 与
`--env-file` 仍指向已提交候选及隔离库配置；目标必须为本机不同源库的
`nexus_recovery_*`，实际数据库名须匹配。默认正式路径不变。
只运行候选提交中校验过的检查脚本，按原宿主路径检查注册与退出状态；不会连接源数据库。
检查前后及提交前重验原提交脚本，源配置身份与目标库也在提交前重验；漂移整笔回滚。
该模式仍使用原生命周期互斥、进程/租约/账户/订单/证明门禁，不允许跳过检查，
隔离通过不等于获准处置真实记录。

只接受原生周期中唯一 failed synthesis、单次失败 Job/attempt、failed/null intent Output、
未知用量和完整 reserved 绑定；关联研究必须按原合同成功终态并已结算，partial 不升级。
周期必须已 unavailable/failed 且无本轮策略决策及其下游执行产品。旧手动请求若仍 active、
其他任务、有效租约、订单或计划占用存在，仍拒绝，不顺带处置其他记录。

首次接受重验代码/schema、数据库时间、相关生产者退出；生命周期互斥、账户锁、审计锁和
关联表 NOWAIT 写入围栏保持到提交。check 不追加审计，结果不构成稍后 accept 的授权证据。
只追加 `paper.synthesis.unknown_usage_accepted` 审计，之后再走正常账户准入作提交前校验；
任一失败整体回滚。固定诊断区分历史绑定、接受证明及写入者冲突，不输出原异常正文。

审计读回绑定旧周期、模型/提示/输入、完整输出/任务/attempt/lease/预算关联集合及原时间。
迟到事实、哈希或审计变化使证明失效；审计不可删除、改写或换键重新接受。合法新周期的任务、
预算及新审计不使该历史证明自我失效。重复接受只验证原证明并返回原结果，不要求停止合法
新生产者。无论证明有效与否，旧调用均由终态、非重试策略、唯一身份、fencing 和接受墓碑拒绝。

管理详情只读展示“组合失败／用量未知／未执行”及未接受、已接受或证明失效；不得展示为
completed 或有依据的不调整。只对调度历史检查启用接受证明，其他财务结算和输出资格检查
继续拒绝。页面和 check 不采集、不调用模型、不释放资源。

无迁移。代码回退不得删除新审计或改动历史数据；旧消费者不认识该审计时仍会阻断下一轮，
因此不能将回退代码描述为恢复调度。需要运行生效时须单独批准部署及具体真实处置。

## 独立组合耗时观察（本地隔离入口）

`nexus.ops.synthesis_observation` 只读已完成的真实 `assessment-v1` 三股票归档，
复用三份研究及其原始证据时点；只新增一次组合模型调用。它不是正式 Worker 的预算切换，
不重跑旧观察，不创建正式周期、订单或账本。原研究的 partial 缺口必须保留，输出只接受 defer。

```bash
uv run --project engine python -m nexus.ops.synthesis_observation prepare \
  --repo-root '<受保护配置所在主仓库>' --source '<既有assessment目录>/case.sqlite3'
uv run --project engine python -m nexus.ops.synthesis_observation run \
  --observation-dir '<prepare返回的固定目录>'
uv run --project engine python -m nexus.ops.synthesis_observation read \
  --observation-dir '<同一固定目录>'
```

身份固定绑定来源 completion、原件摘要、完整本地引擎源码及预算。认领先独占写入并落盘；
已认领、取消、失败、未知或成功均不得再次调用，不能换目录重试。SDK工作最多83秒，
清理预留7秒，总观察上限90秒，准备耗时扣减共同截止时间；一次调用最多64k输入、8192输出、0工具。
每股原研究的累计96k限制不改变，也不将原研究费用算作本次零费用。
完整请求和原始响应仅保存在私有目录；用户输出只含安全状态、阶段、时间、用量及摘要。
配置、来源时间、身份或回执拒绝即停止；未知用量不按零结算。

成功的新结果可通过显式入口消费到独立 `nexus_test_` / `nexus_recovery_` 数据库：

```bash
# DATABASE_URL 必须已经指向隔离数据库；正式数据库会拒绝。
uv run --project engine python -m nexus.ops.historical_assessment \
  --source-repo '<受保护配置所在主仓库>' --observation-dir '<同一固定目录>'
```

消费阶段复用四个正常归档 Job、持久化和暂缓收尾，不再调用模型；消费的0调用与前一步的
1次真实调用分别记录。派生来源显式保存原研究观察时间和新组合时间；处理窗口不续期交易权限。
验收应继续核对API、四页面、收尾及下一轮账户准入。该路径不证明正式45秒组合 Worker
已更改、不证明自然成交或长期稳定性；105秒handler/120秒lease仅是配套合同建议，未在此入口冒充生效。

### 组合完整生命周期候选（2026-10-20，本地隔离）

已部署正式服务与本地候选分开判断。本候选只对未来新建的正式组合 Job 写入不可变的
`portfolio_synthesis_job_v2`；旧 v1 Job 保留原 SDK 45 秒，候选/经济评价入口仍生成 v1。
不修改旧 frozen_input、input_hash、模型版本或历史请求，不把独立观察重新导入正式执行。
数据库现有 Job schema_version 为不可变字符串，无新增迁移。产生 v2 Job 后，旧消费者的
精确版本检查会拒绝它，不能直接降级恢复调度；须先停止新生产者并核验兼容消费者，保留全部事实。

v2 使用共同单调时钟起点：正常 Worker 的数据库身份检查之前开始，工作至 T0+83 秒，
SDK 清理至 T0+90 秒，整个 handler 至 T0+105 秒，初始租约仍为120秒。
工作额度包括认领、准备、SDK配置和一次模型调用；这些耗时都扣减同一期限，不从模型开始时重置。
83/90/105 是本地未来版本的有界工程选择，不是旧失败根因结论或成功率保证。
64k组合输入、8192输出、0工具、最多一次调用及三阶段研究累计96k均不改变。
冻结证据有效期仍独立拒绝过期输出，不因新预算续期；checkpoint保持原延续规则，不能延长工作截止。

SDK在返回响应时立即保留可信用量，再清理客户端。关闭前保存准确的自有子进程引用，优雅关闭
超时则终止该子进程、唤醒SDK队列并观察流任务退出；重复父取消不另开清理预算。
优雅关闭超时即使强制清理成功也返回固定失败，已知用量继续保留；未收到用量则未知且保留原预留。
父取消仅在原handler期限内尝试失败落盘；第二次取消或期限耗尽不追加无界终态处理。

终态持久化、最终Job flush前后检查实际租约和证据时间；证据过期的暂存事务明确回滚后，
以同一claim保存一次失败及可信用量。租约失效直接回滚，不把迟到响应回填旧事实。
提交超时/handler中断报告固定 `PORTFOLIO_SYNTHESIS_HANDLER_RESULT_UNKNOWN`，需要读回原Job/Run/Output；
不能假定COMMIT已回滚，也不写替代失败或重新调用模型。

正式宿主的正常resume对精确绑定的过期running组合进行孤儿收尾：历史admitted_at只用于核验原身份，
不授予当前执行权限。原attempt记录lost/LEASE_EXPIRED，Job为dead_letter，组合输出failed且用量未知；
整个事务失败则全部回滚。显式未知接受继续要求生产者退出、无租约/执行占用及完整绑定，保留原预留，
仅解除调度占用；迟到事实使接受失效。它不重放旧调用，也不自动创建下一轮。

隔离验证必须合并核对正式v11资格、实际Worker和SDK适配器（外部SDK客户端替身）、提交结果不明、
父取消/清理失败、证据/租约过期、正常resume、显式未知接受及下一准入；v1和候选隔离拒绝继续回归。
真实归档与既有34.392秒单次模型结果可复用，但不是本候选的真实模型运行或自然周期验收。
正式服务、凭据、原请求与已冻结观察均不因上述本地验证而改变。


本地验收记录（2026-10-20，本候选，未部署）：实际正式v11 Worker/SDK适配器与客户端替身、
孤儿恢复、未知接受和既有正式分支合计44项隔离数据库回归通过；后续新增准备期耗尽、v1兼容及
失败后下一准入断言另以7项定向回归通过，孤儿接受后的管理API另以3项回归通过。SDK/Worker等
560项单测通过，过期预派发修正另复核25项。正式两笔内部成交案例通过真实BFF和四页面读取，
未调用真实模型或券商。此前并行验证时浏览器出现30秒整体与5秒页面等待超时；无其他重型验证
并行时原断言原时限通过（87.20秒），准确超时原因仍未证明，不声称已修复浏览器稳定性。
CI已加入10个正式生命周期分支、9个孤儿恢复分支和同案成交页面路径；固定real-e2e工作流摘要
仅因新增本地隔离测试同步，经独立复核确认权限、网络、凭据和数据库边界不变。远端同版本CI
尚未运行。私有日志位于 `.secrets/synthesis-formal-lifecycle-20261020/`，页面证据为
`.secrets/formal-page-readback-20261010/1e0d488b236e75237e32c48f062ab82c8d8c43ad/count-3/`；
目录名中的父提交不代表完整候选身份，须连同本记录所在提交及工作区差异核对。

### 单股 Sol 的选股与预算核对

在正常本机配置下运行以下只读命令。证券 ID 须属于当前登记的原批次。

```sh
.venv/bin/nexus-engine-manual-paper inspect-single-sol --instrument-id <证券UUID>
```

同一预算日内，账户、批次、选股、模型价档、日限额或历史证明变化都会影响选股摘要。费用栏分别给出所选股、原批次全体研究、组合和一次增量在当前配置下的最坏费用。查询在共享账本锁内读取当天实际占用。全时段容量估算按全部义务仍待履行计算，不授予已预留工作的抵扣。每次读回均为 `budget_reserved=false`、`submit_authorized=false`。实际提交还须由版本化单股入口绑定请求、阶段和截止时间。

在支持 0115 的共享分配器中，单股原生预留与当日保护同一事务提交。账户、原批次、宿主日历、原槽、Sol 价档和当日限额均被冻结。普通研究、组合与决策申请额度时，除已入账占用外，还计入原槽各股、组合及一次增量尚需的最坏费用。只有可按原认领、冻结输入和原生预留核对的那一项才能抵扣一次。已发生的合格增量按同一规则核对。经济绑定与单股保护互斥，跨日或旧事务快照的写入被拒。原未知费用继续按原账本处理。

0115 新增两张不可改写的表，分别记录该保护及已转入原生预留的身份。有保护记录后，数据库拒绝降回 0114。应用回滚须沿保留这些记录的兼容版本读取和结案。

### 盘外独立研究 v2

正常前台有界入口使用主仓库受保护配置和同一宿主锁，不启动调度：

```bash
uv run --project engine nexus-engine-manual-paper --repo-root <仓库> --env-file infra/.env.local run-research --idempotency-key <全新独立请求键>
```

入口固定已批准账户、候选批次、模型、原生三阶段预算与提示词。既有键只核对原回执；失败或未知请求不得换键重放。原子准备完成后以数据库时间冻结共同 `research_as_of`，每股精确绑定原生 Run/Job；没有 PaperCycle、组合目标、计划或订单。页面“仅研究”登记同一 v2 合同，常驻宿主仍遵守原服务启动条件；无常驻宿主时使用上述有界入口。

只读结果沿用 `read --request-id <UUID>` 与工作台回执的逐股研究链接。处理终态、内容质量、用量是否已知、历史观察身份及冻结时间分别展示；观察身份不证明远端最新状态，正式决策必须重新通过原时效、行情、组合和风控检查。

宿主退出后使用 `finish-research --request-id <UUID>`，同样通过上述正常配置入口。收尾只取消证明未调用的任务，精确过期租约按丢失结果关闭，未知费用与预算预留保留并阻止下一准入。准备尚未原子落盘且不存在原生 Run 时可关闭；活动租约或不完整绑定拒绝收尾。该命令不重新执行模型。成功关闭且用量完整的请求之后，独立新请求仍须完整准入。

迁移 0083/0084 增加观察身份分支、请求合同版本及不可变完整成员绑定；v1 历史读取保持兼容。无 v2 数据时可按迁移顺序回退；出现 v2 记录后 0084 拒绝降级。部署回滚必须保留新 schema 和读回支持，停止新 v2 准入，不得把新请求交给旧版本执行；部署前保留数据库备份及验证过的兼容镜像。

### 正式单股研究的提示词范围（v5 Paper scope）

`local-portfolio-synthesis-v5-paper-scope` 是新的角色提示词版本，不是新的模型、预算或执行权限。
通过正常 `nexus-openai-local setup` 的既有 `--formal-bounded-stage-budget` 完整参数组合登记；
登记只新增不可变提示词，不启动研究，也不更新旧 Run、预算保护绑定或明确选定的 Agent 版本。
其他注册方式仍登记原 v4。新登记可能被其他新研究按最新 active 规则选取，因此提示词本身
只在请求明确含 `research_scope=single_security` 时收窄职责，其他上下文保留原组合研究职责。

该标识由正常 builder 根据冻结 v5 提示词、Paper 阶段范围和实际冻结 Paper context 共同生成；
纯研究和合成诊断不能获得该范围。三个阶段都不得仅凭原始权重断言集中度触发或未触发。
单股研究评估证券证据与条件性判断，完整配置、集中度限制及目标权重仍由后续组合阶段和
确定性风控处理。范围澄清不清除已经产生的审计否决、真实资料缺口或会计影响未核验状态。

部署后须通过正常登记及只读读回核对未来选择；旧冻结请求仍构造原 v4 请求，不补写历史。
没有迁移或数据回填。回滚前先确认没有执行中或待执行的新版本 Job，再按既有兼容镜像流程
回滚；保留已落盘提示词和结果。旧代码仍能读取其原有结果结构，但不能证明新范围提示已生效。
离线 wire、SDK 替身或 CI 通过只证明接线与保护，不证明自然模型质量改善或正式投资决策完成。


#### SEC 新增事实与工作容量

`nexus-engine-sec-index inspect` 的 `result=true` 只表示相对于指定冻结基线的新收录身份。
若新增超过32项，仍返回完整 `event_ids`，并单列 `automatic_review_capacity=blocked`；
`impact_review=not_performed` 表示没有据此完成正文/附件的影响复核。不得截取前32项、
把容量不足当成 unknown/false，或用新 baseline 当作全部已研究。历史分片未读且无明确新增仍为 unknown。
索引入口本身不发送通知、创建研究、释放预算或解除占用。

候选0093将固定price/disclosure的数据库身份分开；当前旧价格入口只处理price，
新类型尚不代表SEC自动扫描/通知/增量已启用。迁移前按正常备份/恢复程序验证；无disclosure历史才可降至0092，
已有任何disclosure记录会拒绝降级，不能强行删除事实或保护来回滚。未来部署须保留兼容0093的读取和回滚版本。

### 混合批次的精确正文材料准备

以下是本地候选入口，尚未启用混合v2模型准入或自动精确采集；均不启动宿主、网络采集或模型。

```bash
nexus-engine-research-monitor import-content --index-snapshot-id <已归档SEC索引UUID> \
  --accession <该索引内精确accession> --archive-dir <本地原件目录>
nexus-engine-research-monitor prepare-batch --batch-id <已封口股票批次UUID>
```

归档目录须包含 `<accession>-index.html`（SEC Document Format Files清单）、清单中全部声明
文本原文件，以及每个文件同名的 `.receipt.json`。HTTP receipt固定含source_url、received_at、
sha256、byte_length、http_status=200；只接受该CIK/accession的官方SEC目录URL，不能传当前时钟、
账户或替代正文。支持primary和EX类型的html/htm/txt，不支持PDF/图片等时返回固定未支持原因；
不得省略清单行或缺失附件来通过。最多17份文件，每件原始8MiB、完整可见正文32k字符，不截断。
单文件和清单receipt均不得早于该披露提交时点或晚于实际导入截止。8-K/A仍不推定原件关系和会计修订。

导入逐件归档并在对象存储完成后登记可用时间。重新导入返回精确原身份，读回必须重验原件、
canonical及首次登记时点。该入口不选“最新一条”来代替指定accession；未来正常采集必须按相同
身份生成完整归档，不能重复模型试探缺件。

prepare-batch仅冻结材料：原price检查、SEC事件、父论点及原审计、每份披露清单/正文/附件。
缺正文返回missing_content及排序后的missing_event_ids，冲突/损坏不fallback；容量>32成员或材料包>256KiB明确阻断，原事件
和通知保留。并发准备只保存一个包及一次审计。旧包按原cutoff读回；当前资格检查与历史事实分开，
新计划、迟到冲突、有效期等仍可阻断再次准备。prepared不代表可执行，返回admission=not_checked、
impact_review=not_performed、job_created=false、execution_locked=true；没有预算、Job、消费或
会计采纳副作用。最终v2准入须重新检查当日身份、时段、新鲜价格、账户/未知占用、预算与有效租约。

### 精确采集与混合单股任务（候选）

```bash
nexus-engine-research-monitor collect-content --index-snapshot-id <精确索引UUID> \
  --accession <精确accession> --archive-dir <尚不存在的私有子目录>
nexus-engine-research-monitor admit-batch --batch-id <原封口批次UUID> \
  --materials-snapshot-id <原prepared包UUID> --calendar-authority-id <已配置日历UUID>
```

collect-content仅复用现有SEC_CONTACT，不在参数/回执中回显联系方式。父目录须当前用户拥有且
0700；目标目录须不存在。最多一次清单+17份声明正文、总60秒，严格HTTP200，不重试、不覆盖
失败目录。失败后先读取该目录result.json和已保存原件，不能以换目录自动重试。精确材料读回
必须合格才可准备；行情/身份、时段、预算、未知占用及有效租约仍由随后正式准入重验。

`0151_sec_filing_collection_once` 起，手动 `collect-content` 和原批次材料准备在首个 HTTP 请求
之前共用发行人 CIK 与 accession 的持久认领。换索引、批次或归档目录仍沿原认领读回。
正文已核验时返回原材料，供应商请求数为零。原动作失败、尚无可验回执或身份冲突时禁止再次
采集。部署前先确认旧进程和已通过旧预检的正文采集均已结束。已有认领或结果时数据库拒绝降级，
回退版本必须能保留并执行同一出站保护。新代码默认关闭自动补正文。通过正常 `research_only` 宿主核验之后，从正式入口登记或停止：

```bash
nexus-engine-research-monitor enable-sec-filing-auto
nexus-engine-research-monitor pause-sec-filing-auto
```

登记使用数据库实际时间，限定当前三股基础规则和原市场窗口。只处理登记之后受理且首次发现、
没有现行披露计划和研究绑定的新公告。每个五分钟桶最多认领一件，每个交易日最多三件，
与手动和原有批次共享同一个认领。原价格采集、检查、日研时间及冻结截止照旧；余量不足时跳过。
停止会给该次登记追加持久停用记录，后续出站和可用归档均会复核；该登记不能重新启用。
已经开始的请求只沿原编号读回。合格归档可以进入原日研材料核验，是否消费仍由原逐事件规则决定。

admit-batch只为封存证券创建一个原生三阶段Job和3次call hold，既有9次增量限额与全局USD预算
不变；每日三股研究不计入该增量call表。旧price-v1不得借该入口混收成员。重复只跟踪原Run/Job，
不是重新调用模型。SDK读取独立v2上下文中的完整正文、父论点/审计；模型判断不改财务事实。

finish对typed成功仍显示impact_review=not_verified、coverage=unresolved及未解决事件数，
completed仅表示原生研究已终结。逐事件双审/采纳、按kind消费/原子接替尚待完成，旧reconciler
返回awaiting_mixed_review；不得因此宣称监控版本已接替或宿主可完成coverage退出确认。
未知结果保持unknown和原预算hold；只有严格证明零调用的原生capacity拒绝才走既有封口证明，
不退还3次SDK额度。0095有v2事实后不可降级，回滚需保留该schema及读取支持。

#### 混合批次逐事件采纳及双类收尾（0096，本地候选）

新的v2三阶段输出将逐事件判断保存为aux原文，原ResearchIntent schema不变。正常
`research-monitor reconcile`同时记录逐事件已复核消费证明及price/disclosure两类coverage；
`finish`分别返回原生状态/native_reason、当前review原因、impact_review、coverage及本批
未解决数。scan另返回stock_unresolved_event_count，不混用本批与整股数量。空批次不冒充
已复核；未解决、缺冻结前代或条件不能批准的类别明确gap，不推进该类baseline。

不要对v2调用单类install；公开入口将拒绝，它必须经过原子reconcile。本类新plan要求本类
全部精确事件已有双审采纳回执，任何一类写入失败都回滚候选接替与消费，再留下固定gap。
正常完成及严格零调用拒绝可凭双类持久化回执完成宿主收尾；unknown保留原预留且不重放。
只读检查使用无行锁的完整批次validator；写入口原锁保留。0096产生新回执或typed coverage
后禁止降级，部署回滚镜像须保留0096读取能力。自动typed队列、采集准备与新页面尚待后续
集成；不能手工启动业务宿主或重放历史批次来代替验收。

#### 已登记typed触发的宿主接手（本地候选）

宿主现在可选择完整sealed batch，先经`research-monitor prepare-pending --batch-id`准备
精确缺件，再准备单股当前风险证明/行情，最后沿`admit-batch`创建一个原生Job。每批只允许
一次市场读取尝试，每次正文动作只收一份accession；失败/未知不重放。后台scan仍只读落盘
观测，周期current源捕获尚待接线，不把本入口称作已完成自动行情检测。

同股未准入池>32时停止该股自动复核，不拆小批试探；事实/合并通知与gap保留，不阻断每日
既定槽。无Run时退出须通过正文与行情两个准备证明；有Run继续原身份及原native结算/租约
和双kind收尾，不接受未知或退还未知预留。本机部署须通过相关本地验证，并备有能读取当前数据库的兼容回滚镜像。

#### 五分钟 current 来源与只读D扫描（本地候选）

正常宿主同一桶先走`research-monitor observe --calendar-authority-id`，SEC current后L1，
再走原只读scan。observe只在当前交易窗口、原候选与有效covered计划范围采集；已有fresh
原件可复用。SEC必须真实HTTP200，价源必须原Schwab L1，不退回其他来源，不伪造时间。
同桶失败/unknown不重放，错过桶不补跑；新桶只做新current观察。来源观察不创建研究Job、
预算hold或执行权限，Model未知预算/租约继续保护。

前置来源240秒与D原8秒独立；失败检查存量事实并明确unknown，不能填false或“无事件”。
取消后不scan，无脱离宿主的审计清理任务。没有开启新宿主、交易、Bark目的地或改运行配置。
页面仍只读已落盘事实。完成适用终审、本机部署及实际版本与页面核对后，才确认功能运行生效。

0116 的单股正式入口按以下顺序使用。先以只读命令取得当日精确意图摘要。准备、研究、清理都能在冻结期限内完成，且额度可覆盖原槽研究、组合和一次增量时，才可登记一个新键。

```sh
.venv/bin/nexus-engine-manual-paper inspect-single-sol-intent --instrument-id <证券UUID>
.venv/bin/nexus-engine-manual-paper start-single-sol --instrument-id <同一证券UUID> --idempotency-key <本次唯一键> --expected-intent-hash <原摘要>
```

宿主使用原账户、批次、日历及 Sol 价档。开盘准备至原槽完成期间拒绝新增。原槽后仅在盘中原三股与组合已按原身份完成结算、原周期终结且其他准入条件满足时开放。相同键及意图只读回执，批次、模型、证券或期限变更按冲突处理。超时或未知时保留原键，以请求 ID 只读核对。每笔只生成一股研究，不生成组合、监控计划或订单。保留有效预留、已发生的费用及未知占用。若需回滚，使用能读 0116 的维护镜像；已有 v4 记录时禁止降级数据库。

0117 新增显式的 `shared-budget` 政策，合同见 `docs/design/nexus-budgeted-independent-research-v1.md`。只有获得新的独立研究授权后，才使用下列新意图和新键；默认不传政策仍走上述 v4 单日入口。新入口不会重放已终结请求，也不会因同日已有保护记录就借用旧 Run 或旧预留。

```sh
.venv/bin/nexus-engine-manual-paper inspect-single-sol-intent --admission-policy shared-budget --instrument-id <证券UUID>
.venv/bin/nexus-engine-manual-paper start-single-sol --admission-policy shared-budget --instrument-id <同一证券UUID> --idempotency-key <本次获准的新唯一键> --expected-intent-hash <本政策的原摘要>
```

每笔 v5 请求须重新通过当日身份、账户、自然义务、预算和期限检查，拥有独立 Run/Job 与预留。同键切换政策或更改意图仍拒绝；已经排队的同键只读原回执。已知结案不自动启动后继，未知费用与预留保留，旧接受不覆盖新 v5 未知。自然槽优先、输出上限和共享额度均不变。

回滚需使用理解 0117 与 v5 事实的维护镜像。维护模式拒绝新注册、派发和 Worker 调用，仅允许原事实读回及符合条件的原身份收尾；存在 v5 记录时禁止降级到 0116。镜像切换验收必须保留非空 v4/v5 及未知共存记录，核对正式→维护→正式的完整事实一致性，不能用空库或源码开关测试代替。

0142 的 `off-session` 策略仅供已授权的一笔盘外单股纯 Sol 研究。正式时段以完整 XNYS 权威的实际开收盘为准，研究截止冻结为下一次开盘和原 UTC 日结束两者中较早的时点。按原 $13 共享预算预留，并保护 UTC 账日仍未覆盖的自然义务，包括一次自然增量。原 once 及历史未知占用继续保留。

```sh
.venv/bin/nexus-engine-manual-paper inspect-single-sol-intent --admission-policy off-session --instrument-id <证券UUID>
.venv/bin/nexus-engine-manual-paper start-single-sol --admission-policy off-session --instrument-id <同一证券UUID> --idempotency-key <同一次授权的唯一键> --expected-intent-hash <原摘要>
```

正式读回请求、单股 Run、Job 和账日预留后才算完成接单验收。结果不明时沿原键或请求 ID 核对。开盘或跨 UTC 日后禁止新发送，已发送阶段按原编号收尾和结算。研究材料仅可供纯研究查阅。已有 0142 请求时（包括仅排队的请求），回退使用理解同一 schema 的禁发维护镜像。

0143 仅改变新 V7 首次准备时的账本预留。意图仍按模型统一上界检查，冻结真实输入后按三阶段输入上界、共享 8192 输出和原费率记账。V7 没有自然义务抵扣。日研、组合、增量及既有请求继续使用各自的原规则。

旧路由为 binding v1、发送授权 v2，冻结预留路由为 binding v2、发送授权 v3。新路由的金额始终留在原 UTC 账日，发送守卫检查实际请求及剩余完整费用上界。未知沿原编号保留整笔预留。已有新路由时禁止降为 0142，回退使用理解 0143 的禁发维护镜像。

## Astra 研究与旧账日接续

### 响应失败与用量核对

HTTP 200 只证明收到了响应。先按原 Run、Job、阶段和尝试核对 `research.stage_failure`。
若上游返回 `failed` 或 `incomplete` 且用量无法核实，`failure_code` 记录响应状态，
`usage_failure_code` 保留 `RESPONSES_USAGE_UNKNOWN`。费用仍未知，保留预算，禁止重放。
旧审计只有用量错误时，可核对 `response_terminal.status`，缺少这一项就无法推断当时的响应状态。

`response_terminal.error_state` 区分未提供错误码、格式无效和未收录。`stream_error_code`
仅代表先前独立的错误事件。旧记录的空错误码无法区分上述原因。仅在受保护的本地审计中
按需核对 `provider_request_id`，不把标识、原文或请求头复制到页面、聊天或日志。
工作台仅在审计与失败输出一致时细化说明，旧版仍可使用原用量诊断。回退保留新增审计。

对流内失败和 HTTP 429，分别核对 `error.type` 和 `error.code`。只有
`insufficient_quota` 时只能确认计费额度受限，不能推断余额为零。若有明确子码，
按[官方计费排查说明](https://help.openai.com/en/articles/6614457-troubleshooting-api-usage-and-spend-limits)
区分预付余额、组织获批用量、组织支出、项目支出和密钥支出。模型在列表可见和本机
预算有余量均不能证明服务商会接受生成请求。恢复前不重复请求或切换凭据试探。
核实额度恢复后，先在原预算内用新合成输入验证流式终态、结构和用量，不重发旧研究。

### 模型与预算接续

原三股任务可选择 `gpt-6.3-astra`，沿用 Responses、medium 与 compact v3。提取和推理必须同名。每次请求最多 272,000 输入，三阶段合计至多 816,000 输入并共享 8,192 输出。每份最高预留 8.48768 美元。三份研究、一次组合和一次增量的上界为 42.43840 美元。新 Astra 账日上限为 43 美元，原 Sol 账日仍为 13 美元，统一以 UTC 划日。既有预留、未知费用和一次性授权保持原样。剩余额度不足即拒绝。

- 用 `nexus-platform-local register-astra-profile` 从当天存档的[官方 Standard 表](https://developers.openai.com/api/docs/pricing.md)生成独立价档。注册前核对最近一次成功原文、时间和哈希。该命令不会调用模型或切换宿主。原任务协议保留 `platform-sol-business-v1` 名称。判定型号时要同时核对模型标识、配置哈希、冻结价格及请求中的型号。
- 原文缺失、重复或价格冲突时停止派发。七日有效窗口从原表观测时间起算。注册结果未确认时只按原编号用 `nexus-platform-local inspect-sol-profile --model-config-id` 读回，不再次注册。日常价格检查不续签原价档。
- 0159 同时识别旧版 272K 分界说明和 Standard 表前的新版完整说明。新版规定输入超过 272,000 个令牌后，Astra 整次请求按长上下文计价。两种声明只能有一条，价格仍按原始表格和冻结价档核对。若当日已记录 `SOL_PRICE_SOURCE_UNRECOGNIZED`，保留拒绝，等待下个 UTC 账日的新观察通过，不重写、补发或跳过旧记录。
- 按[部署手册](local-deployment-readiness.md)核验备份、空闲、正常停机证明和原宿主身份。同一次开机仅允许正反核验两个模型名、绑定编号和日限。新宿主单独通过版本、预算、接单和发送边界核验。已有旧日限或预留的账日不得中途转换。
- 0159 回退至 0158 时保留原件和审计。0158 会拒绝新版分界说明。恢复支持原文格式的版本并通过价格校验后，再接续付费研究。已注册 Astra 或已绑定 43 美元账日时，不降级删除其验证逻辑，也不清理账本或重放旧请求。
