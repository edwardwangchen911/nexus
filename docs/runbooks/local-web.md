# 本机 Web 启动

在主仓库运行 `npm run dev:local`。此入口固定监听127.0.0.1，默认端口3000；读取现有受保护且Git忽略的 `infra/.env.local`，只传递Web需要的Engine地址和BFF签名配置，不继承shell中的业务配置，也不传递数据库、模型或券商凭据。不更改原 `npm run dev` 的fixture/开发用法。

只读配置检查：

```bash
npm run dev:local -- --check
```

正常启动：

```bash
npm run dev:local
```

配置文件须归当前用户且权限0600；缺失、跟踪入Git、符号链接、不安全权限或非本机Engine目标均拒绝。`LOCAL_WEB_BFF_CONFIG_REQUIRED`表示该文件没有现有BFF签名配置；不要把密钥粘到聊天或终端输出。`LOCAL_WEB_PORT_IN_USE`表示该端口已有服务，不启动第二实例，不自动停止占用者。

`--check`仅检查启动配置，不代表API/Worker、数据库或业务周期已就绪。启动后从交易工作台核对运行就绪，再运行 `NEXUS_LOCAL_PAPER_READONLY=1 ./node_modules/.bin/playwright test --config playwright.local-paper.config.ts` 做持久化周期与四页只读核验。页面刷新不触发模型或券商采集。
