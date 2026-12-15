# 富途 OpenD 三股行情诊断

仅适用于 macOS 本机手动诊断。工具核对已批准的三只美股，正式决策行情仍走原有 [Schwab 入口](schwab-market-stream-local.md)。不写业务库，不装入宿主，不请求持仓、交易、历史行情、模型或通知。回滚只需停用诊断命令，保留已产生的本地回执。没有后台任务、自动重试或自动切换。

## 准备

1. 从[官方入口](https://openapi.futunn.com/futu-api-doc/quick/opend-base.html)安装图形版至 `/Applications/Futu_OpenD.app`。先核实当地注册资格。持有可用牛牛号的用户可在本人完成登录、问卷、协议后使用，详见[权限说明](https://openapi.futunn.com/futu-api-doc/intro/authority.html)。注册受限时停在本机预检。不要提交凭据或为验证购买权限。
2. 只使用本机 `127.0.0.1:11111`。工具核查监听进程、签名和独占地址。若要求额外的认证或加密配置，停止本次验证，保留原安全设置。
3. 从项目根目录运行。已有独立 SDK 环境时跳过安装。该工具只加载官方生成的 protobuf 消息类型，不导入交易类或 SDK 的自动重连组件。

```sh
SDK="$HOME/.local/share/nexus/futu-quote-1215"
uv venv --python 3.12 "$SDK"
uv pip install --python "$SDK/bin/python" --no-deps futu-api==10.12.7208 protobuf==7.37.0
```

## 三种入口

`ROOT` 指向持有本机配置的原项目目录，`RUN` 是每次诊断独占的新编号。以下示例假定从已包含代码的项目目录运行。分离工作区时只调整 `ROOT`，保留当前目录为源码入口。

```sh
ROOT="$PWD"
RUN=example-01
futu_quote_diagnose() {
  PYTHONPATH="$PWD/engine/src" "$ROOT/.venv/bin/python" -B -m nexus.ops.futu_quote_probe \
    "$1" --repo-root "$ROOT" --sdk-python "$SDK/bin/python" --run "$RUN"
}
futu_quote_diagnose check
```

- `check` 只读核对当前候选批次和本机监听，不连接行情服务。仅三股绑定和签名监听均通过时返回 0。
- `futu_quote_diagnose probe` 只在确认可用后手工执行一次。只向本机 SDK 子进程传三个代码，OpenD 会联网。查询行情登录及美股权限，订阅一档盘口所需的整股摆盘和常规时段一分钟线，关闭首推，单股各拉一次盘口和未复权分钟线，观察推送约一分钟后退订并复查当前连接。可能临时占用六项订阅额度。中断、拒绝、超时均不重试，不全局退订。
- `futu_quote_diagnose read` 只按原编号读回，使用 SDK 消息类型解析，不访问数据库、OpenD 或上游。私有目录 `outputs/acceptance/futu-<编号>` 存放绑定、原始行情响应体、接收时间、版本、权限和完整性摘要，不归档登录回包。只有目录或绑定时结果未知，禁止覆盖或自动重放。摘要用于发现意外变更。

## 结论边界

`sample_complete` 仅说明诊断样本完整。三股双边价量、同窗口五根已闭合分钟线、权限复核和订阅释放分别检查。美股分钟线按[纽约时间的窗口末端](https://openapi.futunn.com/futu-api-doc/qa/quote.html)解释，未校验正式市场日历或节假日。盘口推送间隔按本机收包时间统计，不含头尾静默段。缺少推送时无法证明连续性。服务器接收时间缺失、为零、重复和过期分别统计，重复可能来自缓存，非重复也不能排除缓存。

[盘口时间](https://openapi.futunn.com/futu-api-doc/quote/get-order-book.html)不能证明交易所事件时间。权限等级也不能证明覆盖范围和原来源一致。即使诊断退出码为 0，`production_eligible` 始终为假。正式切换前仍需同一常规交易窗口的独立双源对照，逐项核实时间、覆盖、频率、日历和独立来源策略，完成存储、幂等及风险校验。不得混写旧来源、替换旧回执或自动回退。
