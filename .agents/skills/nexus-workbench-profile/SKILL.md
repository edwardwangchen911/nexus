---
name: nexus-workbench-profile
description: 分析 NEXUS 工作台首屏、刷新、主动核验、历史活动重复读取和 SQL 耗时，验证提速是否保持原有证据与费用语义。
---

在 `/workspace` 分开测首次打开、刷新、主动核验。观察同源只读请求，记录首屏可见、卡片就绪、服务端与页面完成耗时。按版本、数据范围和冷热条件分组，注明样本量，不用单次耗时推断稳定改善。

- [页面](../../../app/(protected)/workspace/page.tsx)的打开和刷新请求 `/api/v1/workbench/overview`。主动核验请求 `/api/v1/workbench`。另计 `/api/v1/paper/management/portfolio` 和 `/api/v1/paper/actual`，并发请求按实际等待路径分析。检查刷新、切换账户或过期响应会否误用上次核验。
- 追踪[只读路由](../../../engine/src/nexus/api/routes/workbench.py)到 `WorkbenchReadService.read` 与 [read_activity](../../../engine/src/nexus/workbench/activity_read.py)。拆分 SQL 次数与累计耗时、原件读取与解析、占用及费用判断。只记录脱敏聚合，避免输出 SQL 参数或原始响应。
- 优化前后在同一隔离只读快照、同一时点比较完整响应。验证已解除占用但费用未知、迟到事实使凭证失效、不同冻结身份和失败回退。未知费用保持预留，不按零结算，不重放历史请求。就近回归见 `engine/tests/unit/workbench`、`engine/tests/integration/test_workbench_activity_pg.py` 和 `tests/unit/workbench/page.test.tsx`。

已授权改动再从正常页面复验。只读诊断期间不修改服务或开启数据库全量日志。
