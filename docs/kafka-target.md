# 消息队列事件目标（Kafka / RocketMQ）

Jync 可以把日志 CDC 捕获的变更、或 ETL 取数结果直接发布到 Kafka，业务应用按主键消费、通知或驱动下游处理。这里描述消息队列作为**目标**（`targetKind=KAFKA`，表单内再选 Kafka 或 RocketMQ）；把 Kafka 主题重放进数据库/Redis 见 [Kafka 源](kafka-source.md)。

## 适用范围

- 实时同步侧只支持日志 CDC：MySQL binlog、Oracle / 达梦 LogMiner、PostgreSQL 逻辑复制、SQL Server CDC、崖山 YStream；ETL 任务与批次也可以把取数结果发布到 Kafka（见下文「ETL 写入 Kafka」）。
- 没有轮询、全量比对、目标表 DDL、同步前结构检查等 JDBC 目标概念；ETL 的 Kafka 目标同样没有目标表，只按键发布 UPSERT 事件。
- 可以作为**一源多目标**项目的附加目标：主目标仍是 JDBC，日志 CDC 捕获一次后同时写 JDBC 和 Kafka；Kafka 不能当主目标。
- 没有主键的表无法生成稳定的记录 key，基线会跳过并告警；CDC 本身也不会为无主键表生成行事件。

## MQ 类型

目标表单顶部的「MQ 类型」选择 Kafka 或 RocketMQ。Kafka 使用 Broker/SASL/SSL、topic 模板、key 模式与 tombstone；RocketMQ 使用 NameServer、生产者组、Namespace、AccessKey/SecretKey、可选 Tag。RocketMQ 的 DELETE 只发 JSON 事件，没有 tombstone / compacted topic 语义，消息大小受 Broker 限制。

项目详情页的「消息队列目标」卡片与 CDC 卡片一样每 5 秒自动刷新：「消费者」连接徽标与「已发送」计数走轻量片段端点 `/projects/<id>/mq-card`，不需要整页刷新；健康徽标仍按页面加载时的一次探测显示（服务端缓存 60 秒，「检测全部」可强制重测）。

## 连接配置

在「配置管理 → 连接管理 → 消息队列」新建目标（表单顶部选 Kafka 或 RocketMQ）：

| 字段 | 说明 |
|---|---|
| Broker 地址 | `host1:9092,host2:9092` |
| Topic 模板 | 单 topic 直接填 `jync-changes`；也可用 `{table}`、`{schema}`、`{projectId}`，例如 `jync-{table}` |
| 跳过初始快照 | 关闭（默认）：首次启动先发送存量行的 `SNAPSHOT`，再发送变更；开启：只发送启用后的变更 |
| 记录 key | `schema + 表名 + 主键`（默认，适合多表共用 topic）或 `仅主键`（必须配 `{table}` 按表分 topic，否则不同表的同主键会冲突） |
| DELETE 格式 | 关闭（默认）：发送 JSON `DELETE` 事件；开启：发送 tombstone（value 为 `null`），供 compacted topic 删除 key。开启 tombstone 时不能使用「仅主键」key 模式：Jync 源需要 key 里带表名才能处理 DELETE |
| 安全协议 | `PLAINTEXT` / `SSL` / `SASL_PLAINTEXT` / `SASL_SSL` |
| SASL 机制 | `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` |
| SSL 存储 | 可选自定义 truststore / keystore 路径与密码，类型支持 `JKS` / `PKCS12` / `PEM`；留空使用 JVM 默认信任库 |
| 压缩 | `none` / `lz4` / `snappy` / `gzip` / `zstd`，默认 `lz4` |
| Linger | 毫秒，默认 5；让 producer 形成小批次而不明显增加延迟 |
| 最大请求 | 默认 1 MB；仍受 Broker `message.max.bytes` 限制 |
| 输出更新前镜像（before） | 默认关闭；开启后，源端能提供完整旧行的 UPDATE 事件会附带 `before`，关闭时事件格式完全不变 |
| before 最大字节数 | 默认 262144 字节（256 KB）；`before` JSON 超过该 UTF-8 字节数时省略 `before`，`0` 表示不单独限制（Kafka 仍受最大请求保护，RocketMQ 受 Broker 限制）；上限 20971520 字节 |

SASL 密码与 SSL 存储密码都只保存加密后的值，编辑页留空表示保留原密码。SSL 默认使用 JVM 默认 truststore；自签 CA 或双向 TLS 可在目标里填写自定义 truststore / keystore 路径、密码与类型。

## 事件格式

记录 key 是 JSON；默认包含源 schema、表名与主键，同一行始终进入同一分区：

```json
{"schema":"shop","table":"orders","pk":{"ID":42}}
```

选择「仅主键」时 key 省略 schema 与表名，建议配合 `{table}` 这类按表分 topic 的模板使用：

```json
{"pk":{"ID":42}}
```

记录 value 是 UTF-8 JSON：

```json
{
  "event": "jync.change",
  "projectId": 12,
  "schema": "shop",
  "table": "orders",
  "op": "UPSERT",
  "pk": {"ID": 42},
  "after": {"ID": 42, "NAME": "widget", "AMOUNT": 12.50},
  "at": "2026-12-04T06:00:00Z"
}
```

- `op=UPSERT`：新增或更新，`after` 是清洗后的完整新行。目标开启「输出更新前镜像（before）」且源端提供完整旧行时，UPDATE 派生的事件会在 `pk` 与 `after` 之间多一个 `before` 对象（字段与 `after` 同一套列名/清洗规则）；INSERT、初始快照、DELETE、ETL 事件以及源端缺少完整旧行时都不带 `before`。
- `op=DELETE`：删除，只带 `pk`，不带旧行（即使源引擎的日志镜像包含完整旧行）。开启 tombstone 后 value 为 `null`，只保留 key 与消息头；compacted topic 会据此删除该 key。
- `op=SNAPSHOT`：初始全量快照行。
- 消息头另带 `jync-op`、`jync-schema`、`jync-table`、`jync-project`。当前版本不把源位点写进事件；需要位点时请以源表主键和 `at` 为准，后续版本再加。
- 二进制列按 Base64 字符串；`DECIMAL` 按**不带引号的 JSON 数字**输出并保留标度（如 `12.50`），避免浮点丢精度，也保证 Jync 源中继时列型推断稳定；时间列按 ISO-8601 字符串。
- `at` 是 Jync 的**发布时间**（ISO-8601），不是源库提交时间；初始快照各行的 `at` 大致相同。需要源侧时间请把时间列放进 `after`。

## 更新前镜像（before）

开启目标的「输出更新前镜像（before）」后，仅有完整旧行的 UPDATE 会携带 `before`：

```json
{
  "event": "jync.change",
  "projectId": 12,
  "schema": "shop",
  "table": "orders",
  "op": "UPSERT",
  "pk": {"ID": 42},
  "before": {"ID": 42, "NAME": "widget", "AMOUNT": 10.00},
  "after": {"ID": 42, "NAME": "widget", "AMOUNT": 12.50},
  "at": "2026-12-19T06:00:00Z"
}
```

各源引擎提供完整旧行的条件：

| 源端 | 提供 `before` 的条件 | 省略 `before` 的情况 |
|---|---|---|
| MySQL / MariaDB 等 binlog | `binlog_row_image=FULL` | `MINIMAL` / `NOBLOB` |
| PostgreSQL / KingbaseES（pgoutput） | 表 `REPLICA IDENTITY FULL` 且旧行元组带全部绑定列 | 默认 `DEFAULT` 身份（仅主键）；`test_decoding` 缺未变化 TOAST 列 |
| Oracle / 达梦 LogMiner | `SQL_REDO` 的 WHERE 旧行完整且覆盖全部绑定列 | 行外 LOB、达梦部分行镜像、无法还原完整旧行 |
| SQL Server CDC | 捕获实例覆盖全部同步列（更新前使用完整行读取） | 主键被移动（拆成 DELETE + INSERT，不带 `before`）、缺列部分更新 |
| 崖山 YStream | 绑定的全部列都在 `oldValues` 中 | 旧值不完整 |

同一 CDC 事务/合并窗口内按主键折叠时：`before` 取该主键**最早一次 UPDATE** 的旧行；若先 INSERT 后 UPDATE、先 DELETE 后 INSERT，或同一窗口内先 DELETE 再 UPDATE，则该主键的净事件省略 `before`，避免给出与源端不符的旧值。关闭 before 时不做任何旧行捕获、不增加内存/事件体积，事件与旧版本逐字节一致。

大小与失败保护：

- `beforeMaxBytes` 只限制 `before` 自身：超过时省略 `before` 而保留 `after`，并在 CDC 统计中计入「超限省略」。
- Kafka 目标开启 before 后仍受「最大请求」总字节数限制；加上 `before` 后超过总上限的事件会省略 `before`，整体仍超限时按原有的超大记录策略处理。RocketMQ 目标没有该表单项，`before` 只受 `beforeMaxBytes` 与 Broker 消息大小限制。
- 目标开启 before 时，同步前预检会探测源端能力并给出 OK / WARN 提示（如未使用日志 CDC、PostgreSQL 未设 `REPLICA IDENTITY FULL`、SQL Server 捕获实例不完整等）；任务详情的 CDC 状态卡片会显示「源端有旧行 / 源端缺旧行 / 超限省略」计数，源端缺旧行时有限流 WARN 日志。
- 一源多目标时，只有勾选了 before 的 Kafka / RocketMQ 额外目标会发布 `before`；JDBC / Redis 目标不请求旧行，MQ 源解码会忽略外部带进来的 `before` 字段。

## 投递语义

- **at-least-once**：一条 CDC 事务的所有消息发送成功后才推进源位点；失败会重放，业务按 `(table, pk)` 幂等消费。
- producer 开启 `acks=all` 与幂等发送；不启用 Kafka 事务，也不承诺 exactly-once。
- RocketMQ 目标在 CDC 事务内异步递交、commit 等待全部回调，任一条失败整笔重放（同 at-least-once）；队列按消息 key 哈希选择，同一行的事件留在同一队列保持先后（与 Kafka 按 key 分区同口径），并发消费端不保证全局顺序。
- 初始快照先记录源位点再读表，随后从该位点回放；快照期间发生的变更会以 `UPSERT` / `DELETE` 重放。
- 未配置 topic 自动创建时，请先由运维创建目标 topic；Jync 不会主动创建业务 topic。
- `maxRequestBytes` 只是生产者侧上限：若大于 Broker 的 `message.max.bytes`（RocketMQ 为 Broker 最大消息体），超大记录会被 Broker 拒收，项目 / 目标以「记录超大」停机待人工处理（不会无限重试）；两侧限额请保持一致。
- RocketMQ 没有 tombstone / 日志压缩语义：DELETE 一律发 JSON 事件，表单对 RocketMQ 拒绝开启 tombstone 开关。
- Kafka 生产者开启幂等（`enable.idempotence=true` 且 `max.in.flight=5`），要求 **Broker ≥ 2.8**（KIP-679）；更旧的 broker 会在连接期报错，请升级 broker 或改用 RocketMQ / JDBC 目标。

## ETL 写入 Kafka

ETL 任务与批次也可以选 Kafka 作为目标：新建单任务时「目标类型」选 Kafka 并选择目标；批次整体选 Kafka 后，每个成员都是一个按键发布的 UPSERT 任务。

- 只支持「追加」与「主键更新」，两者都发布 `op=UPSERT` 事件；主键列必填，并且必须出现在取数结果里。Kafka 侧没有可删除的目标表，因此不支持覆盖 / 范围覆盖、前置 / 后置 SQL、断点续跑与范围条件。
- 任务里的「事件表名」用于事件头 `jync-table` 和 topic 模板的 `{table}`；实际 topic 仍由 Kafka 目标上的模板、批次 id / 任务 id、源 schema 解析。
- 事件 value 与 CDC 相同，`projectId` 字段对 ETL 事件填的是 ETL 任务 id；消息头额外带 `jync-etl-task`。投递同样是 at-least-once，失败重跑会重复投递。
- 仍被 ETL 任务或批次引用的 Kafka 目标不能删除；先停用并删除相关任务或批次。

## 一源多目标

在「同步任务」表单勾选 Kafka 目标即可把它加入一源多目标：主目标仍是 JDBC，捕获侧只读一次源库日志，JDBC 目标和每个 Kafka 目标各自消费同一批事件。Kafka 目标收到的事件契约、初始快照和删除语义与单目标 Kafka 项目完全一致；每个 Kafka 目标有独立的位点和积压，可在任务详情的「一源多目标」卡片里查看。切换 Kafka 目标的 broker / topic / key 模式 / 快照开关时，使用它的任务会被要求停止，并在下次启动时重建基线。

## 状态与排查

- 「Kafka 目标」列表的状态点是页面加载/点击「检测全部」时对 Broker 做的实时健康检查，不需要手工先测试；对不含占位符的单 topic 还会检查 topic 是否存在，带 `{table}` 等占位符的模板只检查 Broker。表单里的「测试连接」采用同一套检查。
- 如果 Broker 开启了自动建 topic，首次发送前字面 topic 尚未存在，健康点和「测试连接」会报 `Topic not found`；可先由运维创建，或等首条事件发送后再检查。关闭自动建 topic 时这是必须的预检。
- 任务详情里的「源端 CDC 连接」表示 Jync 读取源库日志的消费者已连接，不代表 Kafka Broker 可用；两者分开显示。
- 列清洗仍然生效：规则在事件进入 Kafka 前执行，可用于脱敏；它不修改源库。
- 基线已完成后再点「启动」只续流，不会重发存量；要重发快照请点「重建基线」（目标关闭「跳过初始快照」时才会产生 `SNAPSHOT`）。

## 当前边界

- 作为一源多目标里的**附加**目标时，主目标必须是 JDBC 数据库；事件中转仍沿用项目的本地队列 / Redis Stream。Kafka 也可以作为独立项目的源，见 [Kafka 源](kafka-source.md)。
- PostgreSQL 逻辑解码中无法还原的未变化 TOAST 列会按既有规则跳过，不发送不完整的行事件。
- `before` 是可选字段，只在 UPDATE 事件中出现；开启后不改变 DELETE / INSERT / SNAPSHOT / ETL 事件，也不提供源端未记录的历史旧值（如无旧行镜像的引擎只能在满足上表条件时输出）。
- 没有 Schema Registry / Avro 集成；事件格式按本文的 JSON 契约演进。
