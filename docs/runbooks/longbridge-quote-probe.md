# 长桥三股只读行情

本机用 OAuth 直接访问长桥 OpenAPI 和行情 WebSocket。支持按需复用与续期，使用项目现有 Python 依赖。命令独立运行，不接入工作台、正式研究、调度或交易。正式来源沿用 [Schwab](schwab-market-stream-local.md)。

## 首次绑定

从含有本工具的源码根目录运行。若为分离工作区，将 `ROOT` 设为持有原有配置和虚拟环境的 Git 主工作区绝对路径，保持 `SRC` 指向当前源码目录。命令不接受令牌、账户或标的参数。

```sh
SRC="$PWD"
ROOT="$PWD"
nexus_longbridge_quotes() {
  PYTHONPATH="$SRC/engine/src" "$ROOT/.venv/bin/python" -B \
    -m nexus.ops.longbridge_quote_probe "$1" --repo-root "$ROOT" "${@:2}"
}
nexus_longbridge_quotes check
```

- `check` 只读核对批准批次三股、标的身份、钥匙串绑定及本地到期状态。不会刷新、开浏览器或请求行情。`not_bound` 表示尚未绑定，`current` 和 `renewal_due` 仅依据本机记录。以 `refresh_available` 判断是否实际取得续期凭据。
- 在已授权持久保存凭据且当前状态为 `not_bound` 时，执行一次 `nexus_longbridge_quotes bind --run first-bind`。在 [Connect](https://open.longbridge.com/connect) 选择模拟账户，仅勾选行情。只在本机隐藏输入框粘贴新授权码或官方说明。若平台附带自选股权限，客户端不提供该接口。资产、订单、交易及无法识别的授权均不接入。
- Connect 授权码一次有效。命令按[官方 CLI 的 Connect 兑换方式](https://github.com/longbridge/longbridge-terminal/blob/main/src/auth.rs)向固定长桥域名提交一次，获得 OAuth Access Token，并保存服务方实际返回的刷新凭据。不要填写传统 API Key 凭据、密码或短信验证码。详见[认证方式](https://open.longbridge.com/zh-CN/docs/getting-started)、[令牌兑换和刷新](https://open.longbridge.com/zh-CN/docs/api)。
- 凭据仅存 macOS 钥匙串中独立的 `nexus.longbridge.paper-quotes.v1` 条目。不导出到环境、仓库、SDK 配置或日志。使用本机登录用户和同一 Python 环境，系统钥匙串有独立的解锁及访问控制。绑定后不重复执行 bind。

## 查询与读回

每次新操作使用未使用过的编号。不要用新编号重播结果未知的操作。

```sh
nexus_longbridge_quotes snapshot --run snapshot-01
nexus_longbridge_quotes read --run snapshot-01
nexus_longbridge_quotes stream --run stream-01
nexus_longbridge_quotes read --run stream-01
```

- `snapshot` 顺次请求一次批量报价、三股各一次盘口、各一次常规时段最近十根不复权一分钟线。检查价格区间和连续性。最近一根可能尚未收线，连续计数不证明已全部收线。
- `stream` 单次申请连接凭证。达到连接上限则退出，不挤占现有连接。仅订阅三股报价、盘口、逐笔成交，开启夜盘，观察 60 秒后按原范围退订并断开。不自动重连。
- `ok` 表示操作完成。覆盖数量、同帧双边有效性、连续性和缺口单列。[实时盘口协议](https://open.longbridge.com/zh-CN/docs/api/ws-push-depth)仅定义序号。首推无序号另计，后续每股至少两条可比较的序号才判断递增。保留盘口事件时间未知，不用成交时间、序号或本机时间补齐。所有结果均无正式准入资格。
- HTTP 失败的回执记录请求序号、接口、最后观察到的阶段和耗时。`proxy_connect` 表示代理隧道握手，`tls` 表示 TLS 握手，`headers` 和 `body` 分别表示等候响应头和响应体。没有状态码时不能推断服务端未收到请求。旧回执不会补填这些字段。
- `read` 只核对本地回执和摘要。回执位于主工作区 `outputs/acceptance/longbridge-<run>/`，仅含汇总、时间与状态。若只有 started 或校验失败，按原编号排查进程与持久化结果，不重发。回执不是可导入业务库的原始行情。

## 续期、停用与回退

每次外部查询前复核原批次三股的代码和标的身份绑定。剩余有效期不超过五分钟时，用原客户端标识和刷新凭据换取新凭据，校验权限及身份后替换并读回。若服务未返回新的刷新令牌则沿用已有值。没有持续进程，不会在闲置期间定时刷新。没有刷新凭据时不承诺跨到期免登录。

本机跨工作区互斥。续期前先持久标记，拒绝、超时、身份不符或进程异常后保持阻止旧凭据再提交。出现 `renewal_blocked`、`no_refresh_grant` 或批次变化，先查原回执和长桥授权状态，不重复尝试，不自动改绑。仅在确需恢复且授权仍适用时由用户重新绑定。

停用只需停止调用。永久撤回时在长桥账户安全设置移除对应 AI Agent 授权，并在 macOS 钥匙串访问中只移除上述独立条目。移除本机条目不会撤销服务器授权。根据[长桥授权说明](https://open.longbridge.com/zh-CN/docs/agent-auth)，已签发访问令牌可能在到期前继续有效。保留已有诊断回执。
