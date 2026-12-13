# 当前交接

只在缺少进度时读 Git 主工作区的对应条目。[核对工作区](runbooks/local-deployment-readiness.md#跨工作区接续)后按原记录验证，旧副本不启动任务。

## 工作台与研究详情 · 2026-12-13

- 本机 Web `823337ec`，研究宿主、API 和 SEC 发送器 `5b079eb5`，回滚版 `321eb3fa`。工作台打开和刷新、两条历史详情、决策列表和一条详情均已核验。主线已合入 [日常申报判断](https://github.com/edwardwangchen911/nexus/pull/428) 和 [取消记录读回](https://github.com/edwardwangchen911/nexus/pull/430)。本机迁移版本 0156，主线 0154，切换前复核兼容性。
- 16 组同快照对照响应一致，历史查询从 3,184 降到 3,108 条。空闲时中位耗时略降，并行测试时上升。继续提速时先分开量数据库等待和应用计算。证据见本机 `outputs/acceptance/` 下的 `workbench-read-321eb3fa.json` 和同目录 `RESULT.md`。
- 研究宿主可接单。通用 Worker 在切换前后均未启动，全栈就绪检查返回 503。按[部署手册](runbooks/local-deployment-readiness.md)核对各服务，不为通过检查开启额外调度。

## 监控自然验收 · 2026-12-13

切换未新增通知尝试。尚缺新价格复核样本，以及自然公告、单次通知、定向增量研究和结算的同一事件证据。沿原事件和请求编号核对，按[通知手册](runbooks/bark-read-only-notifications.md)区分发送回执和手机实收，不重放旧请求或通知。

---

跨会话确需接续时原位更新目标、已验结果、缺口、下一步和证据。等待项写明触发条件与核验入口。完成、取消或被替代的条目移除。日常进度留在会话里。不写凭据、个人账户事实或授权。按需查[历史记录](plans/2026-09-02-nexus-core-iteration-handoff.md)。
