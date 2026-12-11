# SEC 研究身份证据采集

此入口仅归档 SEC 当前 ticker/exchange 目录和对应 issuer submissions，供后续研究身份绑定使用。
不连接业务数据库，不注册研究权威，不创建周期、模型任务或订单，也不修改已有身份原件。
`archived` 只证明本批来源取得且关联检查通过，不代表研究身份、决策或执行准入已完成。

从仓库根目录运行正常 CLI；受保护配置中的 `SEC_CONTACT` 由正常配置入口读取，不写入回执：

```sh
uv run --project engine python -m nexus.ops.research_identity_local \
  --repo-root "$PWD" --symbol NVDA --symbol AVGO --symbol AAPL \
  --output-dir '/absolute/private/new-leaf-directory'
```

父目录必须已存在、属于当前用户且权限为 0700；叶子目录必须不存在，入口创建为 0700。
所有归档及回执权限为 0600。目录存在时拒绝运行，应只读检查原结果，不更换目录重试。

一次目录请求供同批 1–5 个唯一 symbol 共享，每个 symbol 最多一次 submissions 请求。
所有请求固定 SEC HTTPS origin、禁止重定向且不重试，总窗口 60 秒；首个失败停止本批。
精确核对唯一 symbol/exchange/CIK 对应，不以字段分别存在代替关联；重复 JSON 字段拒绝。

成功归档包括 `directory.json`、`directory-receipt.json`、每只标的的
`<symbol>-submissions.json` 与 receipt，以及 `result.json`。回执保存原始字节 hash、长度、
来源 URL 和实际 received_at；received_at 不代表 SEC 文件生成或更新时间。
失败保留已取得的非敏感原件，result 只保存固定错误码、阶段和请求次数。

研究用途的 `research_current_identity_session_v1` 已经独立方案审阅：旧严格身份证明作为基础，
两份 SEC 当前来源须在原 Run decision_time 所属纽约日期取得，且全部依赖及引用在决策前可用。
Paper 另须核对正式 decision_session。本采集入口不会自行注册引用，更不会将旧来源或
本次接收时间倒填到历史 Run。这里只证明当前研究规则下的证券—发行人对应；不证明 SEC
当日更新、可交易性、财务修订已消除或任何执行许可。

## 正常导入与冻结

已应用 `0066_research_identity_binding` 的本地数据库可使用以下正常入口：

```sh
uv run --project engine python -m nexus.ops.research_identity_binding_local \
  --repo-root "$PWD" --identity-snapshot-id '<strict-existing-identity-snapshot-uuid>' \
  --collection-dir '/absolute/private/existing-collection-directory'
```

入口以数据库时钟验证旧严格身份证明和同纽约日期的两份 SEC 原件/回执，写入不可变对象、
DataSnapshot 与 ResearchEvidenceRef；重复导入相同包装返回原引用，不更新原件时间。
实际登记时间保留，不允许把决策后登记的引用用于更早决策。同日不同包装并存时，普通
选择保留未知，不挑选最新或较有利的一份；已有 Run 只读其冻结的精确引用。

`registered` 不等于研究或执行通过。仅未来新建的、已有基本研究材料的快照可增加此引用；
身份引用本身不能创建研究快照。总冻结引用仍不超过 100，保留价格与组合上下文预留容量。
研究引用达到 98 时，不为身份补充移除任何已有研究引用（包括未决修订及其依赖）；
新快照和 security tool 明示 `research_identity_evidence_capacity_exhausted`，身份保持 unknown。
工具和执行入口按原 Run decision_time 重读原件；过期、错配、损坏均拒绝，不回填旧 Run。
入口不调用模型、不创建周期或订单，`execution_locked=true` 保持不变。

迁移只扩展现有证据归属函数，不改历史表或记录。启用新版本前须在受控更新中先应用迁移；
旧运行版本不应加载此代码。尚无冻结身份引用时可降回 `0065_portfolio_management`；一旦
引用已被冻结，降级会明确拒绝，应保留迁移和审计记录，以代码回退处理。


## 提前只读检查

使用正常入口 `uv run --project engine nexus-engine-agent-paper-readiness --repo-root "$PWD"`。
`research_inputs.current_identity_binding` 分候选报告当前研究身份凭证的 `evidence_status`
和研究快照的 `snapshot_status`。前者 ready 表示当前严格原件读回符合目标纽约交易日；后者
ready 还要求在研究快照原 cutoff 严格重验其冻结引用、归属和元数据。旧快照不会因为新证据
到达而变成 ready；次日会重新变成 unknown/missing，不沿用昨日凭证。

缺失、错配、歧义或损坏统一报告 `RESEARCH_IDENTITY_EVIDENCE_MISSING_OR_INVALID`；
证据已合格但未冻结到快照报告 `RESEARCH_IDENTITY_SNAPSHOT_MISSING`；引用容量耗尽报告
`research_identity_evidence_capacity_exhausted`。检查只读已持久化原件，不采集新的 SEC 来源，
不写数据库、不调用模型、不创建周期或订单。原 `ready_static` 保持原静态输入语义；身份、
宏观和趋势分别判读，不将这些字段冒充全部研究内容、财务修订审查或交易许可通过。

## 每日宿主准备

已升级至上述迁移的正常宿主在 `PREPARE_INPUTS` 中准备正式候选批次的研究身份。
只在当天纽约市场开盘后、原定 10:00 决策前且该账户尚无当天周期时执行；数据库时钟、
服务日历和实际候选批次决定范围，不从页面触发，也不重放失败或错过的槽位。
每只候选必须有唯一严格基础证明，既有歧义或损坏保持缺口，不挑选较新的证明。

宿主使用受保护配置中的 `SEC_CONTACT`，按纽约日期固定归档到主仓库
`.secrets/nexus-agent-paper/research-identity/YYYYMMDD`。父目录逐级检查当前属主和
0700 权限，叶子目录由采集器创建；同日存在归档时只读取原回执，不换目录重试。
来源失败保留固定错误码，返回 unavailable；宏观、趋势等独立准备仍按原入口继续。

采集完成后再次核对窗口与批次，在一个事务中导入尚未登记的候选，保留已有有效凭证。
任一候选严格校验失败或导入跨过截止时间，整批数据库写入回滚；固定失败标记保存在
同级 `YYYYMMDD-import-failure.json`，其后不重复导入。连接或提交结果未知时不冒充成功。
成功后通过正常宿主快照生产者冻结未来快照，随后以严格读回核对整批是否 ready。
此步骤不调用模型，不创建周期、订单或成交，不替代 10:00 入口独立准入和自然周期验收。

## SEC 公司 Atom 候选

已有正式 SEC 监控规则的宿主可读取对应发行人的官方 Atom，保存原文、回执和不可变候选快照。
它不证明完整区间、接受时间或未命中；即使空结果或没有下一页，也保持无负结论权限。
`source_updated_at` 仅是来源更新时间。候选缺于当前正式 B 时，可以取消短时缓存复用，
随后仍须取得原五分钟桶的 B 采集身份、正常 GET 和原件核验；不能将 Atom 行伪装为 B。

正常入口（不会创建模型任务或通知）：

```sh
.venv/bin/python -m nexus.ops.research_monitor --repo-root "$PWD" \
  observe-sec-candidates --calendar-authority-id '<existing-calendar-uuid>'
.venv/bin/python -m nexus.ops.research_monitor --repo-root "$PWD" \
  inspect-sec-candidates --snapshot-id '<existing-candidate-snapshot-uuid>'
```

宿主仅使用原准备时限与当前桶扣除原刷新、桥接和扫描预留后的余量，工作额度最多沿用单次 HTTP 的十秒；原准备和扫描时限不延长，余量不足即跳过。
同规则同桶在外呼前持久领取，失败、超时或提交结果不明都不重发。提交、连接池或 TLS 等待后，
真正请求头发送前再次核验原桶截止。私有隔离原件可能在取消后写完，但不继续数据库写入或外呼。
只有原件、身份、回执操作/桶、时间顺序、hash 和审计全部核验，且提交确认，才返回可用候选。
已保存候选不承诺在进程中断后自动续接；只读检查使用原快照编号，不重发来源请求。
原研究与通知资格、旧 once、预算、未知费用预留和历史 SEC 矛盾证据均不改变；无迁移。

同一轮多股 SEC 刷新可以复用该五分钟桶内取得的发行人目录原件和原回执。
每股仍独立核对目录中的发行人和交易所，并单独取得和验证该股的 submissions 原件。
目录缺少匹配的身份时沿原入口取证。同一轮以实际 HTTP 请求报告次数，后续刷新轮次重新取证。

## NVDA 已发布的 SEC 日索引

使用已登记的 NVDA 规则核对一个已过去的纽约业务日期。从规则生效当日开始，
每次采集保存 SEC 季度目录、索引响应原件、接收时间、实际 HTTP 版本与传输凭据。
目录同时列出两种格式时沿用 `master.YYYYMMDD.idx`。只列出新格式时读取
`index.YYYYMMDD.json`，并核对索引项、响应版本和索引中的申报日期。
目录未列索引、响应版本不符、传输或解压不完整时，核验拒绝。

```sh
.venv/bin/python -m nexus.ops.research_monitor --repo-root "$PWD" \
  collect-sec-published-day --rule-id '<existing-nvda-rule-uuid>' --date YYYY-MM-DD \
  --archive-dir .secrets/sec-nvda-day-proof
.venv/bin/python -m nexus.ops.research_monitor --repo-root "$PWD" \
  inspect-sec-published-day --rule-id '<existing-nvda-rule-uuid>' --date YYYY-MM-DD \
  --archive-dir .secrets/sec-nvda-day-proof
```

采集要求目标目录尚未存在，最多发送两次官方只读请求。复核沿原目录执行，无外部请求。
结果是该版本列出的目标表单和申报日期。接受时间区间继续沿正式监控核验。
该入口不写数据库、不触发通知或研究、不改变历史覆盖与预算。
