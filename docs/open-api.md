# 开放集成（Open API / Webhook）

给外部平台（运维大屏、调度中心、上游业务系统）的程序化接口：**Bearer 令牌 + JSON REST + 事件推送**。管理入口在【系统管理 → 开放集成】（仅管理员）：API 令牌、Webhook 推送、API 文档三页。

## 认证与作用域

- 令牌形如 `jync_…`，创建时明文只显示一次，库内仅存 SHA-256；可设有效期、可随时吊销。
- 请求头：`Authorization: Bearer <token>`；无令牌/吊销/过期一律 401 JSON（不跳登录页）。
- 作用域三档：`read`（所有 GET）、`run`（触发/取消运行）、`write`（创建项目/ETL 任务/工作流）。越权 403，错误体是 i18n key（如 `error.openapi.scope:run`）。
- 令牌**等同持有人权限**：能看到/能改的对象仍走 Ownership 规则；审计记录记持有人。
- 每令牌限流 100 请求/10 秒；另按客户端地址做 2000 请求/10 秒的粗粒度上限，防止随机令牌洪泛打到元数据库。反代部署时该桶按代理地址共享，正常多令牌调用远低于此值。超限均返回 429。
- 作用域按动作区分：创建项目 / ETL 任务时带 `enabled` 或 `start`、创建工作流时带启用 cron，都会触发运行，需要同时具备 `run` 作用域；只有 `write` 的令牌会被 403。
- `/open-api/**` 不走 CSRF；会话用户的浏览器请求也能到达，但缺作用域 authority 会被 403。

## 端点（v1）

完整清单与 OpenAPI 3.0 文档见【API 文档】页或 `GET /system/open-api/openapi.json`（管理员）。摘要：

- 读：`/projects`、`/projects/{id}`（含 CDC 统计与位点）、`/etl/tasks[/{id}[/runs]]`、`/etl/batches[/{id}/runs]`、`/workflows[/{id}[/runs]]`（边的 `condition` 为 `SUCCESS` / `FAILURE` / `ALWAYS`）、`/workflows/runs/{runId}`、`/connections`、`/mq-targets`（均不含口令/密钥）。读接口与页面列表同口径：主机/端口/Broker 地址对登录用户可见，因此也在读接口中返回；AI 助手工具出于对话安全另行隐藏这些信息。
- 触发：`/projects/{id}/start|stop|sync-now`、`/etl/tasks/{id}/run|cancel`、`/etl/batches/{id}/run`、`/workflows/{id}/run`、`/workflows/runs/{runId}/cancel`。
- 创建：`POST /projects`、`/etl/tasks`（字段名与 CSV 模板列名一致，连接/目标按**名称**引用）、`/workflows`（字段与画布保存体一致；必须省略 `id`，带 id 返回 400）。创建项目 / ETL 任务时带 `enabled` 或 `start` 会同时开始运行，需要 `run` 作用域；创建与启动在同一事务中，启动被拒时不会留下半成品。

错误码：400 校验、401 认证、403 作用域/归属、404 对象不存在、409 状态冲突（如运行中拒绝）、429 限流；错误体 `{"error":"<key>[:detail]"}`。

## Webhook 推送

- 订阅事件：`project.run.finished`（Kafka / RocketMQ 源按轮询批次消费，不按批推送此事件；仅有变更或失败的周期，空闲秒轮不推送）、`etl.run.finished`、`workflow.run.finished`、`project.baseline.done`，或 `*` 全订阅。
- 推送体：`{"event","at","delivery","data":{entityType,entityId,runId,success,…}}`；头 `X-Jync-Event`、`X-Jync-Delivery`、`X-Jync-Signature`（HMAC-SHA256 hex，密钥为订阅密钥，接收方应验签）。
- 10 秒内未获 2xx 重试 2 次（0.5s/2s 退避）；**无持久化发件箱**——接收方长时间宕机漏掉的事件用读接口对账，这是设计契约。
- 订阅密钥与令牌一样只显示一次，库内加密存储；页面上可发测试事件、启停、查看最近投递状态。
- **地址策略**：订阅地址指向回环/链路本地/私网/保留段时默认拒绝（保存时报错，投递前还会重新解析地址再校验一次，防 DNS 重绑定）；确需内网接收方时开启 `alert.webhook.allow-private=true`。云元数据地址任何情况下都不允许。

## 与既有接缝的关系

- 告警 Webhook（失败告警）独立于本功能，继续按告警配置发送。
- Prometheus 指标端点仍是监控平台拉指标的首选；Open API 补充"对象级状态与操作"。
- 配置包导入/导出仍是整实例迁移的工具；Open API 的创建接口面向单对象集成。
