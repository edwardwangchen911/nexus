# 自托管 Bark 只读通知

本入口只消费已经提交的 NEXUS Paper outbox 事实并发送加密的可行动通知。通知不能批准或拒绝订单，
不能改变业务状态，不能触发行情采集、模型调用、模拟盘或实盘写入，也不能修改
`execution_locked=true`。页面刷新仍只读取持久化事实。

领取白名单包括以下已闭合事件：

- `paper.order.risk_rejected@paper_event_v1`：风控拒绝；
- `paper.execution.advance.filled@paper_execution_v1`：最终成交；
- `paper.execution.advance.cancelled@paper_execution_v1` 与
  `paper.execution.cancelled@paper_execution_v1`：最终取消；
- `paper.session.summary.ready@paper_session_summary_v1`：交易日日终简报。

Agent 决策持久化、批次评估、订单提交和部分成交不会被 Bark 领取，保持给其余 outbox 消费者。
待处理/部分成交的延迟合并仍未实现。历史或无法形成完整
`notification_snapshot` 的终态事件会以 `notification_delivery=unavailable` 明确跳过，不回查账户或
制造补充通知。当前没有独立的订单失败 outbox event，因此不会制造“失败”通知。Bark 使用订单 ID
更新同一通知；极端的发送成功/数据库确认前崩溃会重投，但不会堆出不同 ID 的通知。该更新语义要求
Bark App 不低于 1.5.2；自托管 server 已固定为 2.3.5。

## 1. 通知内容与隐私

每条即时通知从对应 outbox 的事件时 `notification_snapshot` 渲染：标题显示内部模拟、代码、买卖方向、
股数和结果；正文按结果显示参考价或成交均价、计划/成交金额、费用、拒绝或取消原因、成交后或未变化的
持仓与可用现金，以及可用时的 Agent 理由和失效条件。订单通知 `id` 是该订单 ID，链接（若配置）只会打开只读
`/paper`。

日终简报复用正常绩效发布入口：XNYS 收盘后，收盘绩效快照与专用 outbox 事件在同一事务提交，
且当天至少有一个 Agent Paper 周期才产生。完全未运行时不产生空简报；绩效失败或事务回滚时不产生
摘要。已有快照重放不补写摘要、不查询后来事实重做历史；部署前的历史快照不追补。

同一内部模拟账户、市场、交易日使用稳定 Bark ID，投递重试更新同一条通知，outbox/attempt 保留
各自审计。正文不展示账户 ID。周期按决策交易日统计，完成包括订单全部终态的 `awaiting_market`
周期；不可用包括 `unavailable`/`failed`，未完成单列，合理不交易仅计明确 `NO_ORDER_REQUIRED`。
订单和风控拒绝按当天批次评估时间统计，成交笔数及费用按当天成交事实统计，全部截止收盘。

净值和回撤取收盘绩效；当日盈亏为相邻交易日收盘净值之差，日收益率分母是前一交易日净值。
没有该前日快照时，两项均显示“暂不可用”。`hold_current` 是当前现金起始模型的初始现金持有对照；
SPY 复用已有同窗口、同初始资金比较，不可比或缺合格日线时显示“暂不可用”。累计对照单列起点与
分母，不把累计收益当作日收益。运行状态截至一次数据库发布时间，包含收盘后已完成的终态处理；
SPY 可使用收盘后、摘要冻结前已持久化的合格当日日线。两类时点分别展示，发送时不再读业务事实。

该切片不新增定时器：只有现有日终绩效入口实际成功发布才会产出摘要；运行故障独立提醒仍未实现。
无需数据库迁移。回退应用版本会停止生产和领取该新事件，已提交绩效与 outbox/attempt 均保留。

这些字段足以让用户在不下单的前提下判断是否需要打开页面，因此内容并非完全移除代码、持仓或金额。
在 iPhone 的锁屏通知预览中建议选择“解锁时”或“从不”，并避免在共享设备上显示预览。Bark 和 NEXUS
不会在发送时查询当前价格、持仓、账户或研究结论；后续变化不得回填既有通知。

## 2. 边界和前置条件

- Bark App 与自托管 server 的注册会把 APNs device token 写入 Bark 自己的 `bark-data` 卷。
- 稳态 Compose 不发布 Bark 端口；NEXUS worker 与 Bark Server 共用网络命名空间，只调用
  `http://127.0.0.1:8080/push`。
- 首次注册时 iPhone 必须临时访问 Mac。只在受信任局域网使用 Mac 的明确 LAN 地址，不绑定
  `0.0.0.0`，不做路由器端口转发、Cloudflare Tunnel 或公网反向代理。完成后立即恢复稳态。
- Bark 官方加密设置选择 AES-128-CBC；key 必须与 `infra/.env.local` 中的值一致且恰好 16 个 ASCII 字符。
- device key 与加密 key 只写入受保护且 Git 忽略的 `infra/.env.local` 和 Bark App，不写入命令参数、聊天、日志、数据库或 Git。
- Bark v2.3.5 的请求日志包含 URL 和请求体。Compose 为 Bark Server 使用 `logging.driver: "none"`，避免 Docker 保存这些请求日志。用 `/ping` 核对服务健康，用 NEXUS 的 outbox、尝试回执和固定失败原因核对投递。已有容器切换前先保全需要留存的旧证据，切换时保持通知 worker 停止。

官方协议依据：[Bark V2 API](https://github.com/Finb/bark-server/blob/master/docs/API_V2.md)、
[加密说明](https://github.com/Finb/Bark/blob/master/docs/en-us/encryption.md)、
[稳定 ID 语义](https://github.com/Finb/Bark/blob/master/docs/en-us/tutorial.md)和
[注册端点](https://github.com/Finb/bark-server/blob/master/route_register.go)。

## 3. 准备本地配置

**受管研究宿主继续保留 `infra/.env.local` 的 `NEXUS_BARK_ENABLED=false`，旧发送容器保持停用。**
适用该模式时跳过下文的旧发送器注册和启动步骤，按本文末尾的专用 SEC 通知入口核对。已有 Bark Server
可用 `/ping` 检查，原通知继续按各自编号读回。

用本机受保护编辑器修改 Git 忽略的 `infra/.env.local`。不要把真实值粘贴到聊天或命令参数。
注册前先保持通知 worker 关闭，选择一段 16 位 ASCII 共享密钥；device key 和启用时间暂时留空：

```bash
chmod 0600 infra/.env.local
```

```dotenv
NEXUS_BARK_ENABLED=false
NEXUS_BARK_DEVICE_KEY=
NEXUS_BARK_ENCRYPTION_KEY=<与 Bark App 相同的 16 位 ASCII 共享密钥>
NEXUS_BARK_ACTIVATED_AT=
NEXUS_BARK_READ_ONLY_URL=
```

若 iPhone 不能只读访问 NEXUS `/paper`，保持链接为空。

## 4. 一次性 iPhone 注册

先在 `infra/.env.local` 把 `NEXUS_BARK_REGISTRATION_BIND_ADDRESS` 临时设置为 Mac 当前受信任
局域网地址，例如 `192.168.x.y`；不要使用示例地址原样运行。只启动 Bark Server：

```bash
docker compose -p nexus-fosun-live --env-file infra/.env.local \
  -f infra/compose.yaml -f infra/compose.bark-register.yaml \
  --profile notifications up -d bark-server
```

在 Bark App 添加 `http://<Mac-LAN-IP>:8080`，完成服务器注册，并在 App 内设置与 `.env.local` 相同
的 AES-128-CBC key。把 App 注册后显示的 device key 写入 `NEXUS_BARK_DEVICE_KEY`，将
`NEXUS_BARK_ENABLED` 改为 `true`，并把 `NEXUS_BARK_ACTIVATED_AT` 设置为当前 UTC 时间。该时间是
领取下限：更早的 queued event 不会发送、不会改状态。

确认后立即把 bind address 恢复为 `127.0.0.1`，再用稳态配置强制重建：

```bash
docker compose -p nexus-fosun-live --env-file infra/.env.local \
  -f infra/compose.yaml --profile notifications \
  up -d --force-recreate bark-server
```

稳态 `docker compose ps` 的 Bark Server 不应显示宿主机 published port。不要在聊天中发送 App
显示的 device key 或加密 key。

## 5. 健康检查与启动

先在容器内部检查 Bark，不发送 APNs 通知：

```bash
docker compose -p nexus-fosun-live --env-file infra/.env.local -f infra/compose.yaml \
  --profile notifications exec bark-server wget -qO- http://127.0.0.1:8080/ping
```

预期为 `pong`，只表示 Bark Server 可以响应。仅在第 3 节的受管宿主禁发限制不适用，
且当前环境已获准发送时，启动专用 worker：

```bash
docker compose -p nexus-fosun-live --env-file infra/.env.local -f infra/compose.yaml \
  --profile notifications up -d bark-server bark-notifications
```

worker 只领取 `activated_at` 之后、白名单内的 outbox。新自然监控通知和测试通知至多尝试一次；
其他 Paper 通知保留原事件的尝试上限。失败记录 `PUBLISHER_FAILED` 并按原规则结案；
它不会重跑业务动作。断流、worker 退出或观察超时
不是投递成功，先按 `outbox_events → outbox_delivery_attempts` 核对状态，不重复触发决策或订单。

长期 SEC 公告页可展开原通知编号和时间。以公告区标明的读取时点核对本地领取和结束回执，
分别显示 Bark 是否确认接受、是否返回非成功 HTTP 响应及手机实收待核验。
读取超时保留原一次尝试，Bark 结果待核验；查看记录不会发起通知。

真实验收必须使用启用后自然产生的一条已批准内部模拟事实，并同时核对：业务事实已提交、对应
outbox event 为 published、delivery attempt 为 published、iPhone 实际显示解密后的通知内容。
缺少任何一项都不能宣称真实 iPhone/APNs 验收完成。

## 6. 关闭与回滚

以下是已获准独立运行的 Bark 环境的关闭步骤。若受管宿主已保留数据库禁发且发送器已停止，
保持现状即可。先在 `infra/.env.local` 设置 `NEXUS_BARK_ENABLED=false`，再只停止本切片服务：

```bash
docker compose -p nexus-fosun-live --env-file infra/.env.local -f infra/compose.yaml \
  --profile notifications stop bark-notifications bark-server
```

这不会删除 Paper 事实、outbox、attempt 或 Bark 注册数据。重新启用时设置新的 UTC
`NEXUS_BARK_ACTIVATED_AT`，避免发送停用期间的历史队列。`docker compose down -v` 会删除卷，
不属于普通回滚；没有用户另行确认不得执行。

## 明确测试通知

独立通信测试需用户明确授权且当前环境允许 Bark 发送。数据库仍禁发时只读回原测试记录。
先保存一个新的测试 UUID，随后通过正常入口提交一次：

```bash
.venv/bin/python -m nexus.ops.notification_test --repo-root "$PWD" \
  --env-file infra/.env.local enqueue --test-id "$TEST_NOTIFICATION_ID"
.venv/bin/python -m nexus.ops.notification_test --repo-root "$PWD" \
  --env-file infra/.env.local read --test-id "$TEST_NOTIFICATION_ID"
```

`diagnostic.notification.test@diagnostic_notification_v1` 只使用既有受保护Bark配置，
不接受目的地、自由正文、业务时间或重试参数。标题及正文固定标注“NEXUS 测试通知｜非投资预警”。
只登记一条outbox及审计，不生成市场触发、研究或订单；原领取起点及业务通知策略不变。
正常消费者在外部发送前持久化attempt，本事件上限为一次；超时、崩溃及确认丢失均不自动重发。
调用结果不明时只read原UUID，不换键、直接调用provider或重建事件。

`queued` 只代表登记；`provider_accepted` 只代表本地Bark服务接受；发送中或无法确认结果为
`unknown`，即使outbox已经dead_letter也不证明设备未收到。设备实收单独确认。
回滚保留outbox/审计；旧消费者忽略新类型，不能修改旧领取起点或补发历史通知。

### 投递失败的安全诊断

新失败保留原 `PUBLISHER_FAILED`、尝试上限、退避和送达状态，在持有当前有效租约的失败结案事务内，
追加 `outbox.delivery.failure@outbox_delivery_failure_v1` 审计。只保存事件身份、尝试序号、固定阶段
（payload / encryption / transport / response / unknown）及白名单原因，不保存异常文本、响应正文、
地址、凭据或设备标识。连接、读取、写入和连接池超时分别记录；HTTP 拒绝、响应解码失败与服务商拒绝
分别记录。诊断不改变重试资格，也不能证明消息未被远端接受。

正常诊断通知 `read` 回执增加 `failure`。无原始细分审计的历史记录返回 `null`；冲突或不合约的审计
只显示 unknown，不推断或回填旧错误。一次测试通知即使发生超时、确认丢失或租约过期，仍保持未知且
最多一次尝试。审计写入失败时结案同事务回滚，后续原租约按既有规则处理，不生成新的投递许可。

本变更不新增数据库迁移、依赖、通知目的地或事件领取范围。回滚应用可继续读取原 outbox/attempt，
新增审计保留；旧应用忽略新增诊断事实，不应删除审计或重新排队以“恢复”通知。

### 新自然监控通知：至多一次外部尝试

`research.monitor.triggered` 与 `research.monitor.batch_triggered` 的新事件显式保存
`max_attempts=1`。同一逻辑事件仍复用原 trigger/batch/outbox 身份，重复扫描不另造通知。
尝试在外发前持久化；HTTP 拒绝、超时、发送后确认丢失及租约过期不授予第二次发送。
claim 提交但外发前退出可能零次发送，这是保守终态；不为补足一次而重放。
处理失败或 lost/dead_letter 不证明设备未收到，设备送达仍未知。

仅新生产者使用此策略。旧事件及回执、测试通知的一次上限、其他事件默认策略、领取起点、
目的地与超时不改写。回滚应用仍按事件既存上限处理，不能重排旧记录。

恢复通知前必须确认所有相关生产者已切换到最终版本，且没有旧生产者在途事务；
检查原领取范围内所有 queued（含延迟可领取）、全部 delivering/待回收尝试，不能只检查当前due。
停服期间落盘且仍可领取的事件不获得补发授权：保持停止，不删除、不改上限或移动起点。
最终检查到恢复生效须复用现有受控互斥边界；不能证明无生产窗口时只部署代码，暂不恢复通知。
活动研究、准备或扫描期间不切换宿主，不启动普通Worker、不新建手动研究。

## 受管宿主的专用 SEC 通知

专用消费者只认数据库许可绑定的 SEC 公告。部署可保持关闭。正式启用与手机测试各按用户授权执行。
`infra/.env.local` 无需改动，原 Bark 容器继续停用，原禁发记录继续有效。

- 消费者配置与操作员配置分别保存于 `.secrets` 下，文件归各自的运行用户所有，权限 `0600`。
  消费者目录只读挂载，仅放 `worker.json`，内含 `role` 为 `worker`、专用数据库连接、既有固定接收端的
  Bark 配置和 `NEXUS_BARK_SEC_CONSUMER_KEY`。密钥为 32 字节随机值的 64 位小写十六进制编码。
  用 `nexus-engine-bark-sec --config <worker.json> identity` 只读取得接收端与消费者摘要。
- 操作员配置使用 `role` 为 `operator`，保存其数据库连接、`account_id`、已授权的 `rule_ids`、
  `recipient_digest` 和 `consumer_digest`。操作员文件不挂入消费者容器。
- `nexus-engine-bark-sec --config <operator.json> issue` 接收 `--operation-id`、`--rule-id` 和逐项登记的 `--cover-hold`。
  0156 起，限时许可用带时区的 `--expires-at`，已授权的持续许可用 `--until-revoked`，必须二选一。
  持续许可无需每日续签。原有限时许可保留原到期时间。`status --permit-id` 只读核对原许可。
  `revoke --permit-id --operation-id` 登记撤销。提交结果未知时按原编号只读核对。
  如果正在传输，撤销会返回 `BARK_SEC_SEND_FENCE_BUSY`，表示尚未撤销。
- 使用 `infra/compose.bark-sec.yaml` 的 `bark-sec-notifications` 专用消费者。用
  `NEXUS_BARK_SEC_IMAGE` 指定验证后的本地完整镜像 ID，并显式提供 `NEXUS_BARK_SEC_CONFIG_DIR`、
  `NEXUS_BARK_SEC_UID` 和 `NEXUS_BARK_SEC_GID`。只启动专用消费者，复用既有 Bark Server，避免启动旧发送器。

原件受理、首次发现和原队列必须落在同一许可期内。从停用状态恢复时使用新的许可编号，原队列、
原投递回执和每公告最多一次的保护照旧。状态不明、过期许可及真正暂停状态继续拒发。
先撤销并读回确认，再停专用消费者。0145 有许可记录时保留数据库及原审计，使用已验证的兼容版本回退。

### 按交易日核对 SEC 五分钟检查

对已收盘的纽约交易日，在已有只读连接配置下，从仓库根目录运行[单日核对](sec-day-coverage.sql)。脚本只返回汇总，不触发采集、补跑、研究或通知。

```bash
psql -X -v session_date=2025-02-07 -f docs/runbooks/sec-day-coverage.sql
```

- 只有当时可见的完整 XNYS 日历一致、整段规则活跃且审计匹配，才统计未见保存记录的时段。`missing_rule_slots` 按规则计数，`missing_distinct_slots` 合并同一时点。首末值为 UTC 起点，中间可能不连续。
- `partial_rule_slots` 和 `unknown_rule_slots` 都属于已保存的检查，两者可能重叠。`uncertain` 表示规则切换、日历冲突或凭证等信息不足，不能由零缺档推断全天连续。交易日未证实、尚未收盘、无适用规则时计数为空。
- 有缺档时按原时点核对宿主运行模式、标的范围、扫描诊断、采集回执和心跳。脚本只对照已保存的规则、状态和检查行与审计的绑定。公告是否收齐、是否应该发送、是否送达分别取证。

盘中需要提前识别缺档时，给上面的命令增加 `-v elapsed=true`。本机可从项目根目录用下面的入口在同一个只读快照中关联首次发现、观察通知和增量研究。

```bash
.venv/bin/python -B scripts/monitor_coverage.py 2025-02-07 --elapsed
```

- `session_not_started`、`no_elapsed_slots` 分别表示未开盘和首段尚未结束。盘中 `elapsed_only` 只统计已结束的整段。未收盘默认仍为 `session_not_closed`。诊断时间为 UTC，交易日按纽约时间。
- `missing_runs` 是至少一条应查规则缺档的连续时段组数。`longest_missing_slots` 和 `trailing_missing_slots` 分别是最长连续缺档和截至最后已结束时段的连续缺档数。每段五分钟，可涉及不同规则。证据不足的格子单列，不补齐。`cutoff_unproven_rule_slots` 只数有审计且明确记录来源截止未证实的检查。
- `received_without_cutoff_rule_slots` 统计有审计、绑定快照并记录原件收到时间、但完整受理截止明确为空的 v1 部分覆盖检查。独立发现新增或存在冲突的检查也可能计入，与上述原因数有重叠，不能相加。缺档、旧版、缺失字段及没有原件接收记录的检查不计入。核对采集执行结果时，仍按原操作编号匹配领取、结果和快照。
- [SEC 公告索引](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) 随公开分发更新。[受理至网站可见的间隔](https://www.sec.gov/about/webmaster-frequently-asked-questions) 没有保证上限。原件新鲜、没有坏行、已读完历史分片或多次返回相同内容，都不足以证明此前受理的公告已经列齐。稍后才出现的公告继续按受理时间、规则生效时间和公告编号核对。
- `missing_intervals` 给出连续缺档的 UTC 起点和不包含的终点、相邻完整记录与实际检查时间。心跳取自已有观测，不能还原进程完整寿命。可加 `--scan-log` 关联本机日志末 2 MiB 中同一计划时点的固定失败码。没有匹配时按原回执核对启停、扫描和采集，不推断停机。只有部分规则缺档时也要分别查看记录数和缺失数。
- `unknown_other_rule_slots` 只数已记录且原因不属于截止未证实的未知检查。维护切换尽量安排在盘外，盘中必要切换时记录停机、恢复心跳和第一批实际检查，单列未覆盖时段。
- `discoveries_by_first_seen_day` 按纽约首次发现日统计，每一列按发现去重，包括此后才结算的结果。认领、认领对应的发送尝试、专用观察通知、服务发布和设备实收要分开。发布只证明服务回执。研究完成和费用结算分开判断。无日历、未开盘时也可能有独立的历史发现，不能据此推断盘中覆盖。

### 单条公告的发送截止

0156 将订阅期限和单条通知截止分开保存。首次发现时冻结当时已发布的 XNYS 日历及该场次收盘时间。限时许可取到期与收盘的较早者。缺少合格场次时保留检查记录，不能发送该条通知。领取和最终发送都要求数据库时间严格早于截止。续订、跨日和发送租约均不能延长截止时间。原撤销、禁发与宿主保护仍然有效。

先在隔离数据库验证宿主、API、专用发送器和管理入口，再同步切换兼容版本。旧绑定按原期限读回，不回填。未写入持续许可和新截止绑定时可退至 0155。任一事实存在时数据库拒绝降级，保留兼容版本及原审计记录。

### 只读宿主的新公告

对同一规则、设备和专用消费者的原许可，经明确授权可以在 0149 增加只读宿主的通知资格。
先完成宿主、消费者和页面兼容切换，再使用原操作员配置及原许可编号执行
`enable-observations --permit-id <ID> --effective-at <UTC>`。生效时间至少在数据库当前时间
30 秒之后，限时许可还须严格早于到期时刻。用 `observation-status --permit-id <ID>` 在生效前读回；
提交未知时沿原编号查询。原许可撤销或到期同时终止这项资格。

只有合法只读宿主在生效后首次发现、且 SEC 受理也晚于生效的新公告，才能沿原公告标识入队一次。
保留原受限标记。历史公告、故障观察、付费和日研消费没有这项资格。页面分别显示研究资格和通知结果，
手机实收在具备独立可核验确认前显示待核验。登记资格后，回退版本须能保留 0149 数据并保持拒发。

### 独立许可下的明确测试

受管研究宿主仅对已经明确授权的一个测试 UUID 开放这条入口。使用单独的 `0600` 私有
`diagnostic_operator` 文件，包含本机数据库连接和 `scope`，其中登记原 `test_id`、
账户、用户授权消息 UUID、当前专用消费者两个身份摘要及本次覆盖的全套 hold UUID。
文件不挂入消费者。已有普通测试 outbox 不可追授。

- `nexus-engine-bark-sec --config <diagnostic-operator.json> diagnostic-issue --expires-at <UTC>`
  同事务登记原授权、原诊断 outbox 和审计，期限最多 15 分钟。
- 单独用已验证的专用消费者配置执行
  `nexus-engine-bark-sec --config <worker.json> diagnostic-run --test-id <原UUID>`。
  此进程只领取这一条测试，保留独立 SEC 发送器及原全局禁发。领取即消耗唯一尝试。
- `diagnostic-status` 读回原授权、outbox 和尝试。未知时继续读同号。
  `diagnostic-revoke` 追加撤销。发送已经开始时撤销返回忙，继续读回原尝试。

诊断文案仍固定为「NEXUS 测试通知｜非投资预警」。Bark 接受回执与手机实收分别核对。
旧版本保持全局禁发，回退时保留全部授权、撤销和投递审计。

### 人工实收确认

只在用户明确要求登记某条通知的实收时办理。操作员先在原来源核对询问、明确答复及登记授权，
并确认三者指向同一公告、outbox 和唯一尝试。来源无法核对时保留「待核验」。

- 使用单独的 `0600` 私有配置，`role` 为 `receipt_operator`。配置含本机数据库连接、
  `account_id`、`rule_ids` 和一项 `approval`。该项包含 `operation_id`、`rule_id`、`event_id`、
  `outbox_id`、`attempt_id`、`source_thread_id`、`source_question_id`、`source_answer_id`、
  `source_authorization_id` 及带 UTC 时区的 `confirmed_at`。答复同时明确要求登记时，答复与授权
  可引用同一条用户消息。照录原平台消息编号，包括 Codex 的 `msg_` 前缀。若原询问由
  `send_message_to_user_async` 实际发给用户，操作员须核对询问内容、投递记录、同会话的明确答复
  和授权，提问编号照录为原 `call_` 加 32 位小写十六进制。答复和授权仍使用原用户消息编号。
  配置中只保留可复核的引用和时间，不保存消息正文、设备标识或 Bark 凭据。
- `nexus-engine-bark-sec --config <receipt-operator.json> record-receipt --operation-id <ID>`
  只追加独立审计记录。结果未知时用同一配置和编号执行 `receipt-status --operation-id <ID>`，
  继续沿原编号读回。操作员文件不进入消费者容器。
- 工作台分别显示原 Bark 结果和「用户确认收到」。确认时间表示用户作出确认的时刻。
  0146 仅为追加事实增加索引。登记前确认 CLI 和 API 均能读回对应的来源编号。
  回退时保留审计和原发送记录。旧 API 可能把无法识别的询问编号显示为实收待核验，
  恢复新版后沿同一编号读回。

### 分开核对盘中时段与公告受理

按纽约交易日执行 `.venv/bin/python -B scripts/monitor_coverage.py YYYY-MM-DD --elapsed --scan-log --atom`。只统计已结束时段。分别核对五分钟检查、公告原件与受理回执、限定通知投递和后续研究。缺少对应日志或存在多条冲突线索时保留未确认状态。不得由检查次数推断来源完整，也不得用发送服务回执代替设备实收。

## 嘉信授权故障与恢复提醒

这条路径默认关闭。启用前按项目规则完成通知权限评审，取得该用途的发送授权，核对原设备和现有禁发记录。原 SEC 许可、诊断许可均不能用于嘉信，旧消费者注册表不变。没有额外行情、续期、模型和交易调用。

### 故障处理

本机观察器每 30 秒检查一次，覆盖盘前。常规短期令牌到期交给行情入口，不推送。只有原版本续期被拒才提示重新授权。凭据不可读及结果未知有不同文案。正常刷新在途时等待。检查不能预测远端是否会拒绝下一次续期，宿主不可用、观察器停止或发送受阻时也无法保证手机收到提示。

- 看到续期拒绝，在受管 Mac 上按原嘉信授权流程操作。结果未知时先核对原记录，勿重复刷新。不要在聊天中粘贴回调、凭据或配置。
- 新凭据只会撤下未发出的旧提示。已经收到服务确认的故障，等待当前正式批次整批、同源、已验证的嘉信双边实时报价。可用最近五分钟内的正式决策或当前五分钟监控的全量采集。只修复文件读取故障时也可以用原有效凭据及故障后的新报价。缺少行情时继续等待。
- 同一故障只尝试提醒一次，首次提醒已确认发布才可尝试一次恢复。新许可不补发此前的拒绝记录。待发超过五分钟即停止，结果不明不重发。服务确认只表示 Bark 接受，手机显示和研究结果均须单独核实。

### 操作与回滚

操作员和消费者使用上一节的受保护文件格式。消费者目录仅放现有固定目标的 `worker.json`，账户与设备摘要须同操作员文件一致。文件应为本用户所有、权限 `0600`。新用途以独立 UUID 绑定原账户、接收端、消费者及全部现有禁发记录。明确登记每个覆盖项，不能自动扩展。

用受管版本的项目 Python 运行。以下名称仅代表本次已核对的本地参数。先查状态，找不到原操作且已获准时才签发。签发、读取、撤销各自独立提交，结果不明按原编号只读核实。

```sh
.venv/bin/python -B -m nexus.ops.schwab_alerts status --config "$OPERATOR" --grant-id "$GRANT"
.venv/bin/python -B -m nexus.ops.schwab_alerts issue --config "$OPERATOR" --grant-id "$GRANT" --cover-hold "$HOLD"
.venv/bin/python -B -m nexus.ops.schwab_alerts watch --repo-root "$PWD" --grant-id "$GRANT" --once
```

持续观察使用同一 `watch` 命令去掉 `--once`，由本机独立进程运行。它只读本机嘉信状态和行情，在本地数据库追加审计和通知。启动配置变化后暂停，核实后再启动。观察器无需 Bark 配置。不要向发送容器挂载券商文件、仓库或操作员配置。

仅在已有 Bark Server 的同一 Compose 项目叠加 `infra/compose.schwab-alerts.yaml`。使用既有消费者目录和 UID、GID，显式指定已验证本地镜像的 `NEXUS_SCHWAB_ALERT_IMAGE` 与原 `NEXUS_SCHWAB_ALERT_GRANT_ID`。只启动 `schwab-alerts` 服务，使用 `--no-deps`。独立发送器每 5 秒按原事件 ID 检查，领取和发送前均核对权限、配置及禁发记录。默认还须研究宿主健康。只有下节独立许可生效时，嘉信授权故障提醒可在宿主暂停或失联期间继续。配置变化和权限冲突仍停止发送。容器无自动重启。宿主、容器或 Mac 重启后先复核状态及配置，再单独恢复这两个进程。

核对 `status` 的许可、最新事件、投递状态和次数。许可显示 `issued` 仅证明登记成功。若出现 `operation_unconfirmed` 或 `check_unavailable`，先查原编号和进程状态，不创建新编号绕过。撤销与停用按以下顺序执行。

```sh
.venv/bin/python -B -m nexus.ops.schwab_alerts revoke --config "$OPERATOR" --grant-id "$GRANT"
.venv/bin/python -B -m nexus.ops.schwab_alerts status --config "$OPERATOR" --grant-id "$GRANT"
```

只有读回 `revoked` 才能确认撤销。若发送正在进行，待原操作结算再核对。停止本机观察器和专用容器即可回退，无需迁移。保留审计与原队列，不改通用开关、SEC 消费者、调度、额度或执行锁。

## 研究宿主之外的故障提醒

这项授权限已核对的原账户、设备和消费者，固定候选批次和交易日历。原嘉信许可、完整禁发记录和设备摘要须逐项匹配。两项许可分别撤销。撤销原许可、新增禁发记录或更换消费者都会阻断独立提醒。不得自动覆盖新的禁发记录。公告正文、研究内容和订单不进入此通道。

在独立部署目录固定已经核验的版本。签发前确认通知无在途或未知结果，备份原启动配置和版本。用操作员私有配置生成并保存一个新编号。以下命令中的每个变量均来自本地已核对的记录，签发时逐项传入全部已获准的 `--cover-hold`。操作结果不明只能按原编号查状态。

```sh
.venv/bin/python -B -m nexus.ops.fault_alerts status --config "$OPERATOR" --grant-id "$FAULT"
.venv/bin/python -B -m nexus.ops.fault_alerts issue --config "$OPERATOR" --grant-id "$FAULT" \
  --schwab-id "$GRANT" --batch-id "$BATCH" --calendar-id "$CALENDAR" --cover-hold "$HOLD"
```

在同一 Compose 项目叠加 `infra/compose.fault-alerts.yaml`，设置 `NEXUS_FAULT_ALERT_IMAGE` 和 `NEXUS_FAULT_ALERT_GRANT_ID`。沿用原只读消费者目录、UID、GID 和 Bark 本机网络。仅启动 `--profile fault-alerts up -d --no-deps fault-alerts`。同步升级原嘉信观察器和发送器，复用同一嘉信许可及事件。不要启动第二份嘉信观察器。独立容器以 `unless-stopped` 重启。核对镜像、只读挂载、网络、服务日志、原事件投递状态及尝试次数。Bark 接受不等于手机实收。宿主交接后复核原设备、禁发清单及许可，检查有无未结束的投递。

- 每 15 秒分开检查各类事件。无对应心跳或超过 90 秒告警。只有 30 秒内唯一有效匹配的心跳能确认恢复。计划短停前可用同一配置和故障许可调用 `maintenance`，仅抑制当前进程 10 分钟。已有停机凭证不能永久抑制告警。宿主在线但仅监控或暂停接单时另行告警。
- 研究宿主正常接单时，常规交易时段的五分钟行情到原截止时间仍缺少认领、同批全部有效原件或发布凭证就告警。按交易日历处理提前收盘。未到截止、休市和状态不明都不能确认恢复。
- 启用公告缺口检测时，按同一许可记录一次开始时间。只核对启用和宿主启动之后的完整常规交易时段窗口。窗口结束再等 30 秒，按同批、同账户和整轮有效的规则逐项比对。研究模式和仅监控模式都能检测缺行或明确的过期原件。暂停、切换、证据不明时不确认恢复。带有效原件的 `partial` 可以证明有检查，无法证明所有公告已收全。
- 公告刷新超时时，查同一轮的 `claim_ordinal`、`claim_phase`、`account_lock_misses`、`batch_elapsed_ms` 和 `claim_elapsed_ms`。整批 90 秒和新认领至少需要的剩余时间保持原约束。在单次认领事务内复用不可变原件，保留逐次身份校验，跨事务重新获取。禁止重放历史采集。
- 最近五分钟且在许可生效后写入的研究阶段失败、SEC 发送前复核失败和整批失败按周期合并。仅报告类别。首次启用不补发历史事件。已持续的停接或失联可以触发一次。
- 按持久化故障去重，确认恢复后静默关闭。超过五分钟的旧消息不能直接发送。仅在能证明从未认领、无尝试、无接收记录且故障仍存在时允许按当前事实重新生成提醒。已尝试或回包未知均不重发。仅将本许可过期的一次性投递租约标为丢失。整机、数据库、Docker、Bark 或网络不可用时无法保证提醒。

故障和嘉信授权提醒均只投递一次。Bark 已确认后，若本地审计链争锁，发送器保留原确认时间和认领，单独回滚本地写入。原有一秒锁等待不变，十秒发送预算内最多再写两次。持续争锁时，投递尝试和事件记为 `PROVIDER_ACCEPTED_AUDIT_BUSY`，按原编号核对 Bark 回执。该标记不能证明手机显示，也不授予补发或发送恢复消息的权限。旧记录不改写。

回滚先用同一操作员配置和故障编号执行 `revoke`，用 `status` 核对撤销。停用独立容器，按备份恢复嘉信发送器和观察器，不影响原研究宿主和公告许可。保留全部审计、投递及旧版读回能力，禁止重放。
