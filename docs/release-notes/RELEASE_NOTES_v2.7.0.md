# Jync v2.7.0 · Kafka 目标与 Kafka 源

## 本版概要

v2.7.0 把 Kafka 做完整：CDC / ETL 可以把变更发布到 Kafka 业务出口，同步项目也可以把 Kafka 主题里的 Jync 事件重放进 JDBC 数据库或 Redis。建议使用 Kafka 或 ETL 的用户升级；不涉及 Kafka 的现有同步行为保持不变。

## 新增

- **Kafka 业务出口**：目标类型选 Kafka，CDC 变更按行发布 UTF-8 JSON 事件；支持初始快照、UPSERT / DELETE、tombstone、`{table}` / `{schema}` / `{projectId}` 主题模板、schema+表+主键或仅主键的 record key、SASL/SSL 与自定义 truststore/keystore、压缩 / linger / 最大请求调优。
- **一源多目标 Kafka 出口**：JDBC 主目标项目可附加一个或多个 Kafka 目标，一次日志捕获同时写库和发事件；每个 Kafka 目标有独立位点、积压与 worker。
- **ETL 写入 Kafka**：单任务与批次可选择 Kafka 目标，把取数结果按键发布为 UPSERT 事件；支持追加 / 主键更新，预检校验源查询、主键、主题模板与 Broker。批次只支持主键更新，成员可逐表改取数 SQL。
- **Kafka 源**：项目源类型选 Kafka，持续消费一个主题的 Jync 事件并写入 JDBC 或 Redis。支持 UPSERT / SNAPSHOT / DELETE 与 tombstone；目标事务提交后才提交消费组位点（at-least-once）；目标表不存在时按首条事件建表，后续事件新增列会自动补列。
- **Kafka 源页面与预检**：项目详情展示 Broker、主题、消费组、初始位点、每个分区的已提交位点与最近轮询错误；预检检查 Broker、主题分区、抽样事件格式与目标连通性。多实例下用执行租约保证同一项目只有一个节点消费。
- **AI 运维助手**：新增 `list_kafka_targets`；`project_status`、`cdc_status` 与 ETL 状态工具返回 Kafka 目标 / 源信息；知识库补充 Kafka 目标、ETL 写入 Kafka 与 Kafka 源。

## 优化

- Kafka 目标列表并行健康检查并有页级预算，同时显示 Broker 与单 topic 的可达性；修改 broker / topic / key 模式 / 快照开关会清理受影响的位点与 fan-out 中转。
- ETL 批次列表的操作（运行、启停、删除）留在批次 Tab 并只刷新列表片段；编辑后回到原 Tab、筛选与展开状态。
- ETL 运行结果中的长错误不再撑开表格；AI 与变更日志的工具输出保持截断。

## 修复

- 旧元数据库升级时 `kafka_target.tombstone_deletes` 非空列导致 H2 启动失败；该列改为可空并用 null-safe 访问器，旧行按关闭处理。
- ETL 批次全部成员失败或全部跳过时显示“失败”，不再误报“部分成功”。
- 修复 ETL 批次操作在 IPv6 / 反向代理 Host 下跳回任务 Tab、导航丢失筛选的问题。
- Kafka fan-out 目标修改后清理 Redis Stream，避免旧事件重新投递到新 Broker。
- **Kafka 源加固**：首次批次失败不再在 `LATEST` 下跳到日志末尾（改为重试该批）；消费组位点与目标事务顺序不变；目标表字符串主键收敛到可建索引的宽度；同一批次后出现的新列会补列而不是丢弃；更换目标时尝试清空消费组位点以便重放；Kafka 源按租约/集群撤离停止，目标语句使用全局查询超时。
- **Kafka 目标加固**：ETL 正在发布或同步任务正在使用时禁止修改目标；`仅主键` key 模式必须配 `{table}` 按表分主题；fan-out Kafka 目标遵守“跳过初始快照”，超大记录按致命错误停住而不是无限重试。
- **CDC 自动补齐新增可空列对无 DDL 流的引擎不生效**：PostgreSQL 逻辑解码、SQL Server CDC 与 YStream 的流里没有可执行的 DDL 语句，旧逻辑只能在目标缺列时永久裁剪该列。现在消费者在该表下一次被解析时（启动后的首个行事件、行形状变化、检测到源 DDL）读取源表元数据并对比目标结构，项目开启「CDC 自动补齐新增可空列」后自动补上可空列；表一直无变更时目标列会等到下一次变更才出现，非空列/主键列仍留给人工。MySQL binlog 与 Oracle / 达梦 LogMiner 的 DDL 待办路径不变。

## 升级

- 元数据库启动时自动增加 `project.source_kind` / `project.source_kafka_id`、`etl_task.target_kind` / `etl_batch.target_kind`，并创建 `kafka_source_offset`；旧项目按 JDBC 源 / JDBC 目标处理，无需手工迁移。
- jar：备份 `data/` 后替换 `jync.jar` 并重启。
- 容器：拉取 `vfaner/jync:2.7.0`（或 `latest`）后重建容器，数据卷保持不变。
- 行为约定：Kafka 源只能写 JDBC / Redis，Kafka → Kafka 会被拒绝；Kafka 源没有 Cron 和“立即同步一轮”，复位请到 Kafka 侧重置消费组位点；ETL 发布的事件 `projectId` 字段填 ETL 任务 id，消息头另带 `jync-etl-task`。
