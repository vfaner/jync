# Jync v2.7.0 · 消息队列（Kafka / RocketMQ）、ETL 工作流与开放集成

## 本版概要

v2.7.0 是功能版：把消息队列做成完整的业务出口与事件源（Kafka 与 RocketMQ 5.x 双选择），新增可视化 ETL 工作流（DAG 编排、拖拽画布、运行监控、JSON 一键跑），并提供面向外部平台的开放集成（API 令牌 / REST v1 / Webhook 推送）。同时补齐连接管理与批量导入，修复 PostgreSQL 两处真实缺陷与同族自动建表的类型丢失。涉及消息队列、ETL 或外部集成的用户建议升级；不涉及这些功能的现有同步行为保持不变。

## 新增

- **消息队列事件目标（Kafka / RocketMQ）**：目标表单顶部选择 MQ 类型。CDC 变更按行发布 UTF-8 JSON 事件，支持初始快照、UPSERT / DELETE、`{table}` / `{schema}` / `{projectId}` 主题模板、按表+主键或仅主键的 record key；Kafka 支持 tombstone、SASL/SSL 与自定义 truststore/keystore、压缩 / linger / 最大请求调优；RocketMQ 支持 NameServer、生产者组、Namespace、AccessKey/SecretKey、Tag，同步发送、DELETE 只发 JSON（无 tombstone / compacted topic 语义），主题名按 RocketMQ 字符集与 127 长度规则解析并自动清洗。目标卡与 CDC 卡片一样每 5 秒片段刷新「已发送 / 消费者」两行（健康徽标仍按页面加载时一次探测）；健康检查并行且带页级预算；RocketMQ 客户端使用独立实例名（避免同 JVM 重启/探测冲突），NameServer 地址兼容逗号分隔；Tag 上限 256，与表单/列宽对齐并校验字符集；消息队列列表页去「目标」化，说明同一端点可作目标或源。DECIMAL 以 JSON 数字发布（不再加引号），Jync Kafka 源自建表可推断为数值列；开启 tombstone 时禁止「仅主键」key 模式（下游需要 key 里带表名才能处理 DELETE）。
- **消息队列源（Kafka / RocketMQ）**：项目源类型可选 Kafka 或 RocketMQ，持续消费一个主题的 Jync 事件并写入 JDBC 或 Redis；目标事务提交后才提交消费组位点（at-least-once）；目标表不存在时按首条事件建表，后续新增列自动补列；预检检查 Broker / NameServer、主题、抽样事件格式与目标连通性；多实例下用执行租约保证同一项目只有一个节点消费。源下拉按类型过滤并在为空时给出新建引导；租约丢失时自动停止消费者；同一条记录连续 3 次解码失败后记 ERROR 并跳过（避免毒消息永久卡住后续位点），目标写入失败仍退避重试；RocketMQ 源同样在第 3 次投递后跳过格式错误消息，目标失败最多重试 1000 次后由 Broker 转入死信队列；同一主题里同名表来自多个 schema 会报错并跳过，不会把两个模式的行合并进同一张目标表；解码后归一化失败（目标缺列、主键无法构造）同样在 3 次后跳过，不会永久卡住批次。
- **一源多目标 Kafka 出口**：JDBC 主目标项目可附加 Kafka 目标，一次日志捕获同时写库和发事件；每个 Kafka 目标有独立位点、积压与 worker；附加目标只列 Kafka 型。
- **ETL 写入消息队列**：单任务与批次可选择 Kafka / RocketMQ 目标，把取数结果按键发布为 UPSERT 事件；支持追加 / 主键更新，预检校验源查询、主键、主题模板与 Broker。批次追加表时校验新表解析出的主题互不重复（空格/下划线清洗后撞名会被拒绝）；新建未保存任务的预检不再把 `{projectId}` 当成 0 而误报主题不存在。项目 / ETL 表单的 MQ 命名统一为「消息队列事件流 / 消息队列目标」，下拉显示 KAFKA / ROCKETMQ 类型，目标表单的消息示例与 Broker/NameServer 占位符随类型联动。
- **ETL 工作流（DAG）**：把现有 ETL 任务编排成有向无环图，无依赖分支并行执行（受全局 ETL 执行池约束）。连线带结果条件：成功（默认）、失败（源节点失败后执行，可接通知/清理/补偿）、始终（源节点结束后执行）；节点在所有前驱到终态后判断，各入边条件都满足才运行，未满足的记「已阻断」且无关分支继续。提供拖拽画布（任务面板拖入、输出点→输入点连线、连线类型与颜色/标签、缩放平移）与运行监控（节点徽章每 5 秒刷新、失败原因按界面语言显示并跳任务运行历史），画布保存对环、自环、重边、重复任务、批次成员与未知连线类型做服务端校验并本地化报错；支持 JSON 导出/导入（节点按任务名称引用，边带条件，旧版二维数组仍可导入；同名任务多个且都可引用时报歧义错误，不随机绑定）；删除工作流时分页清空运行历史。运行治理：同工作流单 run 互斥；取消请求写入元数据库、由运行所在节点每轮读取，跨节点点击也能停（未开始跳过、在跑走任务取消通道；已排队未启动的节点在执行前再检查取消标记与工作流租约）；节点执行遇到任务已在别处运行记失败而不是并发写同一目标；进程崩溃残留的 `RUNNING` 由每分钟清扫收尾（含同一工作流因租约过期产生的多条旧 run），启动过程中写节点行或入队失败会释放工作流租约；列表「运行中」改为一次批量租约查询；协调节点发现租约被其他节点接管时会取消在跑任务、跳过未开始节点并把 run 记失败，避免两个 DAG 同时写目标；节点提交受并发上限保护，执行池队列满时等待重试、约 60 秒仍满才把未开始节点记失败，不会让协调线程崩溃或误报成功；删除仍被工作流引用的任务会被拒绝，需先移除节点。调度权：编辑器对「启用+有 cron」的节点任务打「自带调度」徽标并在保存时提醒，可勾选清除成员任务的独立 cron（调度权交给工作流，保留启用状态并即时取消触发器）；工作流节点的任务始终可以停用（用于关掉交错的独立 cron），启用则会被拒绝。
- **开放集成（Open API / Webhook）**：系统管理新增「开放集成」组。API 令牌（`jync_…`，SHA-256 存储、明文仅创建时显示一次、read/run/write 作用域、有效期与吊销、每令牌限流，并另有每客户端 2000/10s 的粗粒度上限防止随机令牌洪泛；创建时带 enabled/start 还需要 run 作用域）；`/open-api/v1` 提供项目 / ETL / 批次 / 工作流（边的 `condition` 随详情返回，创建时可回传）/ 连接 / MQ 端点的只读接口（不含口令）、启动/停止/立即同步与触发/取消，以及创建项目 / ETL 任务 / 工作流（字段与 CSV 模板、画布保存体同契约；数组字段按 `;` 传递；创建工作流必须省略 id；创建+启动在同一事务，启动被拒不留半成品）；Webhook 订阅四类运行生命周期事件（`project.run.finished` 仅在有变更或失败的周期推送）、HMAC-SHA256 签名、失败重试 2 次，「发送测试」异步入队，队列满时明确提示未排队；API 文档页与 `openapi.json` 由同一份目录生成（同一路径的多个方法合并为一个路径对象）；MQ 源按轮询批次消费，不按批推送 `project.run.finished`，避免刷爆 Webhook 队列；Redis 基线与数据库基线都会在提交后推送 `project.baseline.done`；单个 Webhook 端点异常不会阻断同事件的其他订阅。`/open-api/**` 为纯 Bearer 面，响应与错误一律 `application/json`（401/403/404/409/429）；纯读接口的可见性与页面一致（写/触发仍过 Ownership）；令牌限流窗口表有界，唯一令牌洪泛不会逐请求扫描整张表；Webhook 事件名与 API 作用域按界面语言显示，保存/推送的线值保持英文。
- **连接管理分源 / 目标 Tab 与名称搜索**：数据库连接页按「源连接 / 目标连接」分 Tab 维护，各自保留分页与搜索；实时同步列表新增任务名称搜索（分页保留条件）。搜索改为一行式（输入框+按钮）并靠右留白；源/目标二级 Tab 使用胶囊分段样式，与顶部主 Tab 区分。
- **CSV 批量导入**：连接、ETL 任务、实时同步任务各提供模板下载与导入；表头跟随当前界面语言（中/英均可导入），模板内置 `# `（井号+空格）注释示例行（导入跳过；名称以 `#` 开头的真实行仍会导入）；逐行报错、成功行保留，单文件最多 5000 行。
- **AI 运维助手**：新增 `list_etl_workflows` 工具；`project_status`、`cdc_status`、`list_kafka_targets` 与 ETL 状态工具覆盖消息队列目标/源与工作流；知识库补充 RocketMQ、工作流、开放集成、同族类型保真与调度权约定。
- **轮询模式自动补齐新增列**：「自动补齐新增可空列」开关不再只属于 CDC——轮询项目约每 10 分钟复核一次目标表形状，源端新增的可空列会自动补到目标（结构同步开启时每轮复核且不限可空列）；开关在轮询项目详情页同样显示。
- **达梦 LogMiner 按需切换归档**：达梦源的项目详情新增「达梦日志归档」卡（只对达梦源渲染，并随当前所选策略即时显隐），说明 DM 只能挖掘归档文件，并提供 `dmSwitchArchiveOnDemand`：检测到 `V$RLOG.FILE_LSN` 高于归档高水位时执行 `ALTER SYSTEM SWITCH LOGFILE`（最多每 5 秒一次），需挖掘账号具备 `ALTER SYSTEM` 权限。DM8 8.1.2.128 实测归档进程会持续追赶 redo（空闲 20 秒 `FILE_LSN` 与归档高水位同步前进，新增行无需切换即可被挖掘），开关用于归档高水位落后的环境。

## 优化

- 安装包瘦身：RocketMQ 经典客户端只用通信与序列化能力，排除其携带的 broker 侧 RocksDB、gRPC / protobuf、OpenTelemetry、Kotlin / OkHttp 等非运行时传递依赖后，`jync.jar` 由 200.4 MB 降至 134.5 MB（约 -33%）；已对 RocketMQ 5.3.2 真实 Broker 完成发送 / 消费冒烟，功能不受影响。

## 修复

- **PostgreSQL 文本列被建成 serial**：PgJDBC 对任何 `nextval(...)` 默认值都报自增，旧逻辑把 `varchar` 文本列映射成 SERIAL。现在非整数/非精确小数的自增标记在元数据层统一清掉，且建表时丢弃 `nextval(...)` 这类源库序列默认值（普通文本默认值仍保留），覆盖所有数据库。
- **PostgreSQL 元数据库下 ETL 任务页 500**：Hibernate 7 把可空 `:q` 推断成 `bytea`，PG 报 `function lower(bytea) does not exist`；ETL 任务/批次的 8 处检索谓词改为 `cast(:q as string)`，空查询与名称查询均有回归测试。
- **一源多目标的额外数据库目标未校验归属**：保存与启动此前只检查角色，直接 POST 可引用其他账号的 TARGET 连接并写入。现在保存、克隆与启动都要求当前账号可编辑该连接；同一校验也覆盖额外 Kafka 目标。
- **Oracle ETL 同库误判**：运行前用 `V$DATABASE.DBID` 识别物理库，不再只比较 `DB_UNIQUE_NAME`；两个用同一镜像创建、都叫 FREE 但端口/DBID 不同的容器可以正常做 ETL。同时带上 CON_NAME 区分同一 CDB 的不同 PDB；PostgreSQL 回退身份加入 postmaster 启动时间，SQL Server 优先用 `database_guid`，不再只靠可能重复的 `ServerName`。身份探测失败时回退到主机/库名，仍保留同库保护。
- **配置包遗漏 ETL 工作流**：导出/导入现在携带工作流、节点与条件边，导入时按原任务 id 重映射；空库校验也计入 `etl_workflow*` 表。
- **同族自动建表丢失原生类型**：PG→PG 的 `json/jsonb` 不再落成 TEXT；Oracle→Oracle 的 `BINARY_FLOAT/BINARY_DOUBLE` 与内联精度的 `TIMESTAMP(n) WITH TIME ZONE` 保持原生声明；Oracle→达梦的 DATE 保留时分秒（按 TIMESTAMP 建）。MySQL 族 COLUMN_TYPE 保真、SQL Server 族与 PG 族既有白名单不变；用户自定义枚举 / 扩展类型、Oracle INTERVAL/ROWID/LONG、SQL Server XML/SQL_VARIANT/ROWVERSION 与跨族组合仍按设计走可移植落地。
- **CDC 自动补齐新增可空列对无 DDL 流的引擎不生效**：PostgreSQL 逻辑解码、SQL Server CDC 与 YStream 的流里没有可执行的 DDL 语句，旧逻辑只能在目标缺列时永久裁剪该列。现在消费者在该表下一次被解析时（启动后的首个行事件、行形状变化、检测到源 DDL）读取源表元数据并对比目标结构，项目开启「自动补齐新增可空列」后自动补上可空列；表一直无变更时，消费者的周期扫描也会约每 10 分钟复核一次源元数据并补列（`jync.cdc.column-recheck-ms` 可调），非空列/主键列仍留给人工。轮询模式的形状复核间隔可用 `jync.sync.shape-reverify-ms` 调整（默认 10 分钟）。真库验收：PG CDC（含空闲表）、PG 轮询（结构同步关闭）、MySQL binlog 仅 DDL 三种场景均自动补列并携带新列值。MySQL binlog 与 Oracle / 达梦 LogMiner 的 DDL 待办路径不变。

## 升级

- 元数据库启动时自动创建 `etl_workflow` / `etl_workflow_node` / `etl_workflow_edge` / `etl_workflow_run` / `etl_workflow_node_run`、`api_token`、`api_webhook`，并给 `kafka_target` 增加 `mq_type` 与 RocketMQ 字段；ETL 工作流运行新增 `cancel_requested_at` 列，边新增 `edge_condition` 列（旧边为空按「成功」处理）；旧项目按 JDBC 源 / 目标处理，旧 Kafka 目标自动视为 KAFKA 类型，无需手工迁移。
- jar：备份 `data/` 后替换 `jync.jar` 并重启。容器：拉取 `vfaner/jync:2.7.0`（或 `latest`）后重建容器，数据卷保持不变。
- 行为约定：MQ 源只能写 JDBC / Redis，MQ → MQ 会被拒绝；RocketMQ 源没有分区位点页面，更换目标后需在 RocketMQ 侧重置消费组位点；工作流节点只能引用独立任务（批次成员不行），同一任务在一个工作流里只能出现一次；`/open-api/**` 只接受 Bearer 令牌（会话调用也返回 401 JSON），令牌等同持有人权限；Webhook 无持久发件箱，接收方长时间宕机漏掉的事件请用读接口对账。
