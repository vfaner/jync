# Jync v2.7.0 · 消息队列（Kafka / RocketMQ）、ETL 工作流与开放集成

## 本版概要

v2.7.0 是功能版：消息队列成为完整的事件目标与项目源，新增可视化 ETL 工作流与开放集成，并修复 Oracle 同库误判等问题；涉及消息队列、ETL 或外部集成的用户建议升级。

## 新增

- **消息队列事件目标（Kafka / RocketMQ）**：CDC 变更按行发布 JSON，主题模板、key 模式与初始快照可选，目标卡实时刷新已发送/消费者。
- **消息队列源（Kafka / RocketMQ）**：持续消费主题事件写入 JDBC / Redis，目标提交后才提交消费组位点，毒消息 3 次后跳过。
- **一源多目标 Kafka 出口**：JDBC 主目标项目可附加 Kafka 目标，一次捕获同时写库与发事件，各自独立位点。
- **ETL 写入消息队列**：单任务与批次把取数结果按键发布为 UPSERT 事件，支持追加 / 主键更新与预检。
- **ETL 工作流（DAG）**：任务编排成有向无环图，成功 / 失败 / 始终条件连线，拖拽画布、运行监控与 JSON 导入导出。
- **开放集成（Open API / Webhook）**：API 令牌（read / run / write）+ `/open-api/v1` REST + 四类运行事件 Webhook（HMAC-SHA256 签名）。
- **连接管理分源 / 目标 Tab 与名称搜索**：连接页按源 / 目标分栏，实时同步列表支持任务名称搜索。
- **CSV 批量导入**：连接、ETL 任务与实时同步任务支持双语表头的模板导入，逐行报错、成功行保留。
- **AI 运维助手**：新增 `list_etl_workflows`，状态工具覆盖消息队列目标 / 源与工作流。
- **轮询模式自动补齐新增列**：轮询项目约每 10 分钟复核目标表形状，自动补上源端新增的可空列。
- **达梦 LogMiner 按需切换归档**：归档高水位落后时可自动 `SWITCH LOGFILE`（需 `ALTER SYSTEM` 权限）。

## 优化

- **安装包瘦身**：移除 RocketMQ 客户端的非运行时依赖，`jync.jar` 由 200.4 MB 降至 134.5 MB。
- **变更日志**：新增「ETL 工作流运行」子页，名称模糊搜索与时间范围筛选。
- **CDC 大事务自动抬升**：超限时按堆余量抬升上限并重放同一事务（最多两次），到硬顶或堆不足才停车，状态卡与设置页可见。
- **RocketMQ 目标参与一源多目标**：fan-out 的附加消息队列目标现在同时接受 Kafka 与 RocketMQ；RocketMQ 目标异步发送、DELETE 发 JSON 事件。
- **RocketMQ 目标异步发送**：CDC 目标事务内的消息改为异步递交，commit 等待全部回调；任一条失败则整笔事务失败并重放，语义仍是 at-least-once。
- **ETL 工作流节点重试**：画布选中节点后可设 0–10 次失败重试，`sync.etl.workflow-retry-delay-ms` 控制间隔（默认 1 秒）；成功即继续，用尽后按失败阻断下游；重试会重跑整个任务，UPSERT 幂等，APPEND 等非幂等写入可能重复。
- **运行历史保留**：ETL 工作流运行（含节点行）与专属迁移运行纳入每日自动清理，分别用 `sync.etl.workflow-retention-days` / `sync.migration.history-retention-days`（默认 180 天，0 关闭）；任务/批次沿用 `sync.etl.history-retention-days`。这些保留天数与工作流重试间隔显示在【设置】页，并写入诊断包 `config/sync-settings.json`。
- **内置节点**：工作流新增条件 / 脚本 / 通知节点。条件按 `rowsRead`、`rowsWritten`、`durationMs` 等指标判断直接前驱，真走成功边、假走失败边且不判 run 失败；脚本在所选连接上执行 SQL 并提交；通知复用告警 Webhook（支持 `${workflow}` / `${run}` / `${status}`）。编辑器可在「节点设置」里配置，导入导出与配置包一并携带。
- **执行趋势**：工作流详情新增最近运行耗时 / 失败率趋势，支持最近 20 次 / 7 / 30 / 90 天切换，运行中随监控卡刷新；批次详情补失败率趋势与成功率摘要。
- **脚本节点防护**：语句默认 300 秒超时（`sync.etl.script-timeout-seconds`），取消工作流会中断正在执行的语句。
- **工作流规模**：`etl_workflow_run` / `etl_workflow_node_run` 补索引；工作流列表的最近运行与节点数改为批量查询；监控结构快照缓存 60 秒，5 秒刷新只读节点运行行；ETL 工作池与工作流协调线程数可分别用 `sync.etl-pool-size` / `sync.workflow-coordinators` 调整；运行被删除后监控卡自动停止轮询。

## 修复

- **PostgreSQL 文本列被建成 serial**：只对整数 / 精确小数识别自增，建表丢弃 `nextval` 默认值。
- **PostgreSQL 元数据库下 ETL 任务页 500**：可空检索参数改为 `cast(:q as string)`。
- **一源多目标的额外目标未校验归属**：保存、克隆与启动都要求当前账号可编辑该连接。
- **Oracle ETL 同库误判**：改用 `V$DATABASE.DBID` 识别物理库，同镜像同名容器不再被当成同一数据源。
- **配置包遗漏 ETL 工作流**：导出 / 导入携带工作流与条件边，导入按原任务 id 重映射。
- **同族自动建表丢失原生类型**：PG `json/jsonb`、Oracle 浮点与带时区时间、Oracle→达梦 DATE 保持原生声明。
- **CDC 自动补列对无 DDL 流的引擎不生效**：PG / SQL Server / YStream 改为按行事件与周期复核补列。

## 升级

- 元数据库自动建 `etl_workflow*`、`api_token`、`api_webhook` 并补 MQ / 工作流列，旧数据按原语义读取，无需手工迁移。
- jar：备份 `data/` 后替换 `jync.jar` 重启；容器：拉取 `vfaner/jync:2.7.0`（或 `latest`）后重建，数据卷不变。
- 行为约定：MQ 源只能写 JDBC / Redis；工作流节点只引用独立任务；`/open-api/**` 仅接受 Bearer 令牌；Webhook 无持久发件箱。
