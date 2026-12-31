---
name: nexus-delivery
description: 处理 NEXUS 的工作区接续、GitHub Actions 失败归因、已授权修复交付和本机受控切换。仅查进度或评审时保持只读。
---

先按[接续说明](../../../docs/runbooks/local-deployment-readiness.md#跨工作区接续)定位 Git 主工作区，读现行规则。用主工作区脚本在交付目录运行 `--delivery --skill nexus-delivery --check --json`。文件漂移只影响相关步骤。分别核对主线、候选、运行版、未提交改动和兼容差异。

- 按[CI 手册](../../../docs/runbooks/ci-release-gates.md)一次查全同一提交的失败、取消和聚合任务，区分被替换的运行、测试时序、环境和实际缺陷。已授权范围内直接修复和验证，不另设计划审批。审查只报告有证据的风险和缺测，不自动写 GitHub 评论或标签。
- 按[验证入口](../../../README.md#开发与验证)做就近回归。遵守[本机隔离验收](../../../docs/runbooks/local-deployment-readiness.md#本机隔离验收)，先查跨会话占用，指定唯一临时库负责人，逐案串行，收尾确认释放再做重型检查。合并遵守分支保护，独立本机验收可先行。已知功能、安全或数据风险先解决。不要为变绿放宽校验、重放历史调用或扩展豁免。
- 已授权本机切换按[部署手册](../../../docs/runbooks/local-deployment-readiness.md)核对原模式、任务归属、空闲、备份和回滚。有临时覆盖时按[恢复配置](../../../docs/runbooks/local-deployment-readiness.md#保存本机-compose-恢复配置)保存并核验。保持已有服务范围。通用 Worker 自带日线调度，不能为消除 503 额外启用。启用范围不变且条件满足时，正常短停健康宿主无需另批。启动不明只读原回执。

按同一案例核对页面、API 和持久化记录。分别说明合入、CI、本机生效、自然运行和未验证项。仅在确需跨会话接续时更新主工作区交接。
