# CI 与离线发布门禁 runbook

## 边界

`.github/workflows/ci.yml` 只验证 synthetic fixture、空 PostgreSQL 和本地回环服务。它不读取 GitHub Secrets，不接触复星、真实账户、真实行情 Provider 或 OpenAI；`permissions` 固定为 `contents: read`。依赖安装和漏洞数据库查询可以访问公开包服务，但复星 gateway 测试必须在 socket guard 下运行，任何非 loopback DNS/TCP 都在系统调用前失败。

CI 不部署、不发布镜像、不改变权限，也不构成复星 SDK admission 或真实只读激活证据。

GitHub 合并遵守分支保护。本机交付按[项目规则](../../AGENTS.md)和[部署手册](local-deployment-readiness.md#既有环境切换与清理)执行，验收不等 CI 或合并。

## 指纹更新

- 常规代码、测试、配置或依赖安全补丁导致测试边界指纹变化时，完整审计并复核差异后可自主更新。禁止只改指纹让检查通过。
- 已接受漏洞的源码或锁文件指纹，仅在接受仍有效、公告及风险范围未扩大、依赖与输入路径已核实、无新增未接受风险且原截止时间不变时，完成同样审计后自主更新。
- 首次接受、新增豁免、扩大范围或延期均须用户明确确认。下文历史记录只适用于当时批准的范围和期限。

## 按工作流定位失败

| Job | 门禁 |
| --- | --- |
| `web` | npm clean install、lint、typecheck、unit、generated client、production build |
| `gateway-offline` | guard 自测、guard 下全部 gateway 测试、Ruff、Mypy |
| `engine-tests` | 静态检查、空库迁移与测试。普通主线推送和 PR 按 [矩阵](../../.github/workflows/ci.yml) 分组，先看实际失败的分组日志。 |
| `engine-postgres` | 汇总各分组结果。与分组同时失败时按同一根因排查。 |
| `e2e` | Playwright Chromium、3 workers 的 synthetic browser E2E；可使用浏览器层的合成 API 响应来验证页面契约 |
| `real-e2e` | 固定 digest PostgreSQL 17 的专用 `nexus_e2e_ci` 空库、锁定 Node/uv/npm/Python 依赖与 Chromium，只运行 `npm run test:e2e:real`，验证本地 Engine、同源 BFF、PostgreSQL 的 fixture 链路 |
| `policy` | 全部策略测试、密钥/精确只读面/TLS 修复/SDK lock/容器/CI 策略、依赖许可证清单、npm/Python 漏洞审计、四个 Compose profile |

普通推送/PR 的 Engine 门禁覆盖 unit、contract、evals、property 及选定集成测试，排除
`performance` 标记；具体清单以 [ci.yml](../../.github/workflows/ci.yml) 为准。
通过 GitHub Actions 的 Run workflow（`workflow_dispatch`）执行全量 Engine 回归及恢复演练；
普通推送的绿灯不代表这两项已执行。

第三方 Actions 使用完整 commit SHA；容器引用同时保留可读 tag 和不可变 SHA-256 digest。两个运行镜像最终都声明非 root 用户，`.dockerignore` 排除 VCS、secret、env、依赖缓存和测试产物域。

`real-e2e` 使用 synthetic 用户、密码、HMAC 和临时 service 数据库；不读取 GitHub Secrets，不启动 Provider、Gateway、worker 或 MinIO，也不访问外部业务 endpoint。它与 `e2e` 分开：前者禁止替换网络响应，覆盖本地真实 fixture 链路；后者覆盖浏览器页面契约。两者均不构成复星 SDK admission、复星激活、真实数据、账户或订单证据。

## 本地复现

在正式服务所在机器上按[本机隔离验收](local-deployment-readiness.md#本机隔离验收)串行复现数据库分组，不照搬远端并行矩阵。

本地结果只覆盖实际执行的命令和环境。区分 PR 提交与合并后的主线提交。运行被替代时先找对应提交和取消原因。CI 失败时先确认
run 的 head SHA 与待验收提交一致，并一次性检查所有失败或取消的 job；收齐日志、完成归因后
再修改和推送，避免逐个错误反复触发新 run。时间相关测试优先使用受控时钟或条件等待，复杂
E2E 可以设置有界的单测试超时，但不得删除断言或降低安全、策略门禁。完成判定以同一 head
SHA 的全部必需 job 成功为准。此判定只描述 CI 状态。已授权修复可在归因后直接推进，普通本机验收按本手册开头的边界执行。

```bash
NEXUS_OFFLINE_SOCKET_GUARD=1 \
PYTHONPATH="$PWD/scripts/offline_guard" \
uv run python scripts/offline_guard/selftest.py

install -d -m 700 "$PWD/.nexus-pytest"
NEXUS_OFFLINE_SOCKET_GUARD=1 \
PYTHONPATH="$PWD/scripts/offline_guard" \
uv run pytest integrations/fosun_gateway/tests -q \
  --basetemp="$PWD/.nexus-pytest/gateway"

uv run pytest tests/policy -q
uv run python scripts/ci/repository_policy.py \
  --root . \
  --inventory-output /tmp/nexus-dependency-inventory.json

uv run python scripts/ci/npm_audit_gate.py --report /tmp/nexus-npm-audit.json
uv run pip-audit --local --skip-editable
```

`pip-audit` 跳过两个 editable 的本地 NEXUS package，因为它们不是第三方发行依赖；本地代码由 Pytest、Ruff、Mypy、E2E 和策略门禁覆盖。不在有效精确授权范围内的第三方已知漏洞仍阻断 CI。

## 历史记录（以下授权均已到期）

本节仅保留当时的范围和证据。旧候选的合入或部署条件不适用于当前交付。

### 2026-10-15 批准的唯一限期风险接受

仅接受 [GHSA-vfj7-8cjw-p6xm](https://github.com/advisories/GHSA-vfj7-8cjw-p6xm)，
截止 **2026-10-22 00:00 UTC（北京时间 08:00）**。这是对尚未修复的 `braces`
高危告警的显式风险接受，不能称为漏洞修复或零漏洞。当前审查的调用点由本地源码、配置和
lint 输入驱动，未发现业务 HTTP/Provider 输入进入 pattern 的路径；空 `next.config.ts`
仍会进入配置 runner，不能声称该依赖不可达。上游争议和本机未复现不作为安全证明。

`npm_audit_gate.py` 仍运行完整 `npm audit --audit-level=high --json`，显式包含 dev、
optional 和 peer 依赖，不重试；完整 JSON 保存在 `--report` 指定的源码树外路径。现行 CI 留存方式见下文。
报告中的各类依赖数量必须与锁文件一致，缺项或漏扫拒绝；截止时间在审计及身份核对完成后检查。
仅当前七个报告节点、两处 fast-glob 节点、单一 advisory、精确依赖锁文件和已审查前端源码/
配置指纹全部匹配时输出 `risk_accepted_until_2026-10-22T00:00:00Z`。所有其他漏洞、报告
异常、依赖漂移、相关源码/配置变化或到期均失败；真正无漏洞且审计成功时才输出 `clean`。
指纹包括版本控制下及非忽略的 JS/TS/JSON 文件，并额外检查根配置及 app/worker 实际文件；
符号链接拒绝。指纹变化依照[指纹更新](#指纹更新)处理。

该批准仅覆盖本地实现和隔离验证，不授权推送或部署。撤销接受时恢复原 npm 审计命令及
对应策略断言即可；业务库、凭据和运行服务均不受影响。上游修复后应升级并恢复无漏洞门禁，
不自动延长期限，也不建立通用漏洞例外清单。

### 2026-10-21 精确身份重新批准

用户已明确批准候选 `ee86a06b` 的历史归档验收修正及 Vite `8.2.4` 补丁沿用上述单项风险接受；
仍截止 **2026-10-22 00:00 UTC（北京时间 08:00）**，不新增 advisory、依赖节点或延长期限。
完整审计已消除 Vite 的新增告警，剩余仍为原 `braces` 单一 advisory 的七个报告节点。
Vite 内嵌的 braces/chokidar 模块与旧版本逐字一致，属于既存暴露，不能称为不可达或已修复。
新锁文件 SHA-256 为 `f82d9d8deb646f0ab7d3a3ba5fc81305ee26321984b8872aa15c1945d830e2e1`，
源码/配置 SHA-256 为 `3cebba5ecc7ca386abd74eb94027648f7412fa68af899105a6968fe941b4d4e6`。
本次明确批准允许在最终 head 全部必需 CI 成功后按持续授权合入、部署；保留回滚版本，安全门禁继续拒绝其他漂移及到期状态。

### 2026-10-23 PR #24 限期延长

用户明确批准候选 `b32c2920` 沿用原单项接受，仅延至 **2026-10-24 00:00 UTC
（北京时间 08:00）**，其余风险范围不变。全量审计仍仅原 advisory 的七个报告节点，
锁文件 `1d5954e6a769aa6818e39758cdf3930ddf54fa369da8ce7b345d916cca971b25`、
源码/配置 `0a7681c877d66e10f574a8883920f36894dd0ed5f4919b1ca32308b0b8d18143`
均未改变。本次只更新期限和对应到期边界测试；新增风险、节点或指纹漂移仍拒绝。
最终提交全部必需 CI 通过、终审关闭后才按既有授权合入部署；不将延期称为漏洞修复。

## Artifact 与日志

只有 `e2e` 或 `real-e2e` 失败时上传各自独立命名的 `test-results/**` artifact，保留 3 天并排除隐藏文件。测试环境只使用 synthetic 用户、账户、金额和响应；不得扩大 artifact 路径到 `.wrangler`、环境文件、完整日志、数据库 dump 或任意工作区目录。`engine-tests` 和 `policy` 在成功或失败后均尝试分别保存合成测试计时文件和 npm 审计报告。上传路径、排除项和保存期限以[工作流](../../.github/workflows/ci.yml)为准。

策略脚本只报告规则名、路径和通用原因，不打印匹配到的密钥内容。依赖 inventory 写入 runner 临时目录且不上传。

## 依赖与镜像更新

1. 从官方发行来源确认目标版本和安全修复；更新直接约束并重新生成 `uv.lock`/`package-lock.json`。
2. 运行 npm/Python 漏洞审计、许可证 inventory 和全量受影响测试；任何强 copyleft 或无许可证元数据必须有单独书面准入，不能只改 allowlist。
3. 镜像升级同时更新可读 tag 与 registry digest，运行两个 Dockerfile `--check`、四个 Compose profile config 和一次本地空库迁移。
4. 复星 SDK 仍由独立 machine-readable admission 控制；`uv.lock` 只允许官方 Git URL、
   `fsopenapi==0.1.0` 与已审核 requested/resolved commit 完全一致的唯一条目。不要借普通依赖升级绕过该门禁。

## 历史本地证据（2026-08-27）

以下记录早于 `real-e2e` job，不包括该门禁，也不代表 GitHub-hosted run 已发生。

- 完整 `npm audit`（含 CI/build devDependencies）：0 vulnerability；`pip-audit`：0 known vulnerability；
- 首次 Python 审计发现 11 条已知漏洞，最小升级到 cryptography 50.0.1、pyarrow 23.0.1、pytest 9.0.3、pytest-asyncio 1.4.0 后清零；首次完整 npm 审计发现 16 条（其中 12 high），升级 Cloudflare/Vinext/Vite/Wrangler、React RSC 和传递依赖后清零；
- gateway 145/145、Engine unit 704/704、Web unit 424/424、Chromium synthetic E2E 64/64；加固后从空 PostgreSQL 顺序迁移至 `0021_manual_job_retry_allowance` 并完成 Engine 全量 1432/1432（23 分 00 秒），临时容器残留 0；
- 加固后 fixture 恢复演练验证 dump 736,450 bytes、1 个对象/245 bytes、migration head、表计数、账本、READY/绩效/审计根与对象哈希，database/object/container residue 全部为 0；
- 策略测试 12/12，761 个第三方依赖完成许可证 inventory，Ruff/Mypy/生成客户端/生产构建/Compose config 均通过；
- 空 PostgreSQL 验证容器结束后残留为 0。

以上是本机离线发布证据，不代表 GitHub-hosted run 已发生，也不代表部署或复星真实激活。
