---
name: nexus-workbench-profile
description: 分析 NEXUS 工作台首屏、刷新、主动核验、历史活动重复读取和 SQL 耗时，验证提速是否保持原有证据与费用语义。
---

在 `/workspace` 分开测首次打开、刷新、主动核验。观察同源只读请求，记录首屏可见、卡片就绪、服务端与页面完成耗时。区分页面首次打开、服务首次全量核验和同一进程再次核验。按数据范围分组，交替新旧版顺序，报告样本数、中位数和并发负载。

- [页面](../../../app/(protected)/workspace/page.tsx)的打开和刷新请求 `/api/v1/workbench/overview`。主动核验请求 `/api/v1/workbench`。另计 `/api/v1/paper/management/portfolio` 和 `/api/v1/paper/actual`，并发请求按实际等待路径分析。检查刷新、切换账户或过期响应会否误用上次核验。
- 追踪[只读路由](../../../engine/src/nexus/api/routes/workbench.py)到 `WorkbenchReadService.read` 与 [read_activity](../../../engine/src/nexus/workbench/activity_read.py)。拆分 SQL 次数与累计耗时、原件读取与解析、占用及费用判断。只记录脱敏聚合，避免输出 SQL 参数或原始响应。
- 历史核验计数要区分原件复读、周期结算和终态证明展开。对已释放且证据未变的周期，检查重复请求是否跳过后两项。排查容量时可在主工作区单次运行 `.venv/bin/python -B scripts/monitor_coverage.py YYYY-MM-DD --history-capacity`。只读统计与版本检测共用范围和上限，超限只读到上限加一，未超限不保证复用。区分指纹纳入的行数与执行计划实际读取量。单日价格清单保留全部修订，遇到其他价格读取、诊断引用或保存点时核查是否已停用复用。意外全量时先查[复用条件](../../../engine/src/nexus/workbench/history_delta.py)、[行版本与时间边界](../../../engine/src/nexus/workbench/history_versions.py)及[原件清单](../../../engine/src/nexus/workbench/evidence_read_scope.py)。
- 优化前后在同一隔离只读快照、同一时点分别用新会话比较完整响应，确认心跳在比较期间仍有效。验证已解除占用但费用未知、迟到事实使凭证失效、不同冻结身份和失败回退。未知费用保持预留，不按零结算，不重放历史请求。就近回归见 `engine/tests/unit/workbench`、`engine/tests/integration/test_workbench_activity_pg.py` 和 `tests/unit/workbench/page.test.tsx`。

已授权改动再从正常页面复验。只读诊断期间不修改服务或开启数据库全量日志。
