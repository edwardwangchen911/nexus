---
name: nexus-runtime-check
description: 只读核查 NEXUS 本机服务、全栈 503、研究接单、通用 Worker、自然调度与通知证据。适用于询问运行状态或诊断中断。
---

从实际运行目录、端口和项目名确认目标。按问题查相关项，记录观察时间和时区。只报告脱敏状态、数量与阻断原因，不打印配置、认证信息或账户数据。

- 从 Web 同源 GET `/api/v1/readiness` 分查数据库、迁移、对象存储和通用 Worker。单独核对 API、Worker 发行版本与研究宿主。按[部署手册](../../../docs/runbooks/local-deployment-readiness.md#只读核对)执行 `nexus-local-stack verify-deployment`。
- 研究宿主按实际配置用 `nexus-engine-agent-paper-loop --service-status` 核对原激活回执、模式、心跳、`dispatch_ready`、阻断原因和执行锁。心跳新鲜仍可能暂停接单。通用 Worker 核对同一实例心跳跨过 30 秒仍在推进、日线根任务唯一性、派生终态与租约。
- 运行中查占用只读回持久化的心跳、任务、租约和原回执。不要在现场运行停机恢复检查或调用 `inspect_recovery_terminal_holds`。即使事务为 `READ ONLY`，它也会取得心跳需要的账户排他锁。完整核验用隔离库，或先按手册确认原宿主已退出。耗时检查后重新核对最新心跳和已结束的监控时段再报告。
- 自然运行按同一交易日和原事件核对五分钟观测、去重、限定投递回执、受影响标的研究与费用结算。需要核对时从主工作区运行 `.venv/bin/python -B scripts/monitor_coverage.py YYYY-MM-DD --elapsed --scan-log`，按纽约交易日只计已结束的五分钟段。缺档按连续区间核对原时段扫描码、启停回执和恢复后的首次检查，日志未匹配不能推定停机。已检查但截止未知单列。按[通知手册](../../../docs/runbooks/bark-read-only-notifications.md)区分服务回执和设备实收。未到期或缺样本时给出下次触发条件和只读入口。

查询不启动服务、不补任务、不触发采集、模型或推送。原调用结果未知时只读回原编号。单项失败仍继续核对独立证据。
