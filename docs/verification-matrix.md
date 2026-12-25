# 真实数据库验证矩阵

这份文档说明每个数据库产品在 Jync 上**实际验证到什么程度**：用什么版本/镜像、走哪条驱动、验证了哪些策略、验证级别是「自动化容器」「环境门控」还是「手工」，以及最近一次验证是什么时候。验证记录随每次迭代**增量更新**：受影响的数据库产品与策略会重新跑对应用例并更新行内记录，未涉及的组合沿用上一次的验证结论；各版本改动的详细历史见仓库 `docs/release-notes/`。 `*IT` 仍按文中的方式显式运行。

> 验证级别只描述**测试是否存在并能跑**，不承诺所有组合。未跑过的产品在本表中标为「未验证」，不会因为驱动已内置或单元测试通过就写成已验证。

## 验证级别

| 级别 | 含义 | 运行方式 |
|---|---|---|
| 自动化容器 | 测试自己拉起容器，Docker 可用即执行；无 Docker 时通过 `@Testcontainers(disabledWithoutDocker = true)` 干净跳过 | `mvn -q test -Dtest=<类名> -Dapi.version=1.44` |
| 环境门控 | 需要外部实例，通过 `JYNC_*` 环境变量开启；变量缺失时整类跳过 | 见下文的变量表 |
| 手工 | 没有公开容器或驱动不可再分发，需要使用者按步骤自备实例/驱动；不进入自动脚本 | 见「手工验证步骤」 |
| 仅元数据 | 只作为 Jync 自身的元数据库使用，不作为同步源/目标 | 测试内嵌 H2 |

`-Dapi.version=1.44` 用于较新 Docker Engine 上固定 Testcontainers 的 API 协商版本；Docker 版本较老时可去掉。

## 矩阵

| 产品 | 角色 | 测试版本 / 镜像 | 驱动 | 已验证策略 | 验证级别 | 最后验证 | 备注 |
|---|---|---|---|---|---|---|---|
| PostgreSQL | 源 + 目标 | `postgres:16`、`postgres:16-alpine` | `org.postgresql:postgresql`（Boot 管理） | 全量、时间戳/主键轮询、upsert、行数审计、内容校验、PG 逻辑 CDC、元数据库、目标引号小写表复用；并行增量 COPY/批量与故障回退、同实例直写回退、ETL 批次并行故障矩阵、运行时参数热生效 | 自动化容器 + 手工探针 + 环境门控 | 自动化套件 v1.11.0 起持续回归；identity 探针 **2026-11-04（v1.12.0）**；大小写复用 **2026-12-22**；并行 COPY/ETL 故障注入与热调 **2026-12-23** | 目标端类型/主键/LOB 行为由多组 IT 覆盖；DECIMAL/NUMERIC identity 报 "identity column type must be smallint, integer, or bigint"；热调验证使用 MySQL 8.4 元数据库 + 双 PG 16 实例，阈值 0→1 后同一进程下一轮切换为 `PARALLEL_COPY` |
| MySQL | 源 + 目标 | `mysql:8.0`（自动化）；`mysql:8.4.11` 与 `mysql:5.7.44`（本机探针/并行增量，identity DDL + 压缩事务） | `com.mysql:mysql-connector-j:9.6.0`（内置；旧的 `mysql:mysql-connector-java` 坐标是指向它的 relocation POM） | 全量、轮询、upsert、binlog CDC、元数据库；8.4.11 实测拒绝 DECIMAL/NUMERIC `AUTO_INCREMENT`；8.4 → 5.7 并行增量三场景；列默认值 DDL 跨库探针（MySQL 8.4.11 → PostgreSQL 16.15 / Oracle 23ai Free） | 自动化容器 + 手工探针 + 环境门控 IT | 自动化套件 v1.11.0 起持续回归；identity 探针 **2026-11-04（v1.12.0）**；并行增量 **2026-12-23**；默认值转换 **2026-12-24**；Connector/J 9.6.0 连接冒烟 **2026-12-25**（8.4.11 / 8.0.46 / 5.7.44 / MariaDB 11.4） | binlog CDC 有独立容器套件；8.4 对任意 DECIMAL 自增报 ER_WRONG_FIELD_SPEC (1063)；**2026-11-26** 在 8.4.11 实测 `binlog_transaction_compression=ON` 产生 `TRANSACTION_PAYLOAD`，Jync 的有符号解码器可解出 TableMap/WriteRows/XID（`MysqlCompressedBinlogIT`）；5.7 无窗口函数与表达式默认值，v1.13.0 按服务器版本自动适配，**2026-12-23** 已用 5.7.44 目标回归并行增量三场景（`IncrementalParallelIT`）；**2026-12-24** `DdlDefaultConversionIT` 验证 Connector/J 返回的无引号字面量默认值会补引号并保留，表达式默认值丢弃，MySQL→PostgreSQL/Oracle 建表成功 |
| OceanBase | 源 / 目标（MySQL 模式） | `oceanbase/oceanbase-ce:latest`（CE 4.4.2.1） | `com.oceanbase:oceanbase-client`（内置） | 列默认值 DDL 转换探针：Oracle `VARCHAR2(20) DEFAULT SYSDATE` 保持 `VARCHAR(20)` 且不带默认值；`TIMESTAMP/DATE` 当前时间、数值与字符串默认值可建表；OceanBase 作为源 → PostgreSQL 保留字面量默认值、丢弃表达式默认值 | 手工探针（环境门控 IT） | **2026-12-24**（目标）；**2026-12-25**（源） | `DdlDefaultConversionIT`（Oracle 23ai Free → OceanBase CE、OceanBase CE → PostgreSQL 16.15）；OceanBase Connector/J 像 MySQL Connector/J 一样返回无引号原始默认值且 `EXTRA` 不标表达式，已按函数表达式特征区分；OceanBase 在 M1/arm64 原生运行，配置 `MODE=mini` |
| Redis | 仅目标 | `redis:7-alpine` | `io.lettuce:lettuce-core`（Boot 管理） | 基线投影（JSON）、CDC 的 INSERT/UPDATE/DELETE 收敛、Redis 停机期间位点不推进且恢复后重放、带前缀清扫的重建（不误删相邻前缀） | 自动化容器 | **2026-11-05（v1.13.0）** | `RedisProjectionIT`、`MysqlToRedisCdcIT`、`PgToRedisCdcIT`；只作目标、只配 CDC；不支持 Sentinel |
| Kafka | 目标 + 源（MQ 类型 Kafka） | `apache/kafka:3.9.0` | `org.apache.kafka:kafka-clients:3.9.2`（内置） | 初始快照 `SNAPSHOT`、CDC 的 `UPSERT` / `DELETE` 投递、按 `(table, pk)` 幂等消费、位点仅投递成功后推进；一源多目标时 JDBC + Kafka 同时到达；ETL 取数结果按键发布 `UPSERT`（追加 / 主键更新两种模式）；可选 UPDATE `before` 旧行镜像（默认关闭，源端完整旧行才输出，含大小保护/统计/预检）；Kafka 源消费 Jync JSON 事件写入 JDBC / Redis，目标提交后才提交消费组位点 | 自动化容器 | **2026-12-19** | `MysqlToKafkaIT`（MySQL binlog → 真实 broker，含 `binlog_row_image=FULL` 时 UPDATE 带 `before`）、`MysqlFanoutToKafkaIT`（同一次捕获 → JDBC + Kafka）；出口侧只配日志 CDC、消费端按 key 幂等；源侧按 topic 消费 Jync 事件；`MysqlEtlToKafkaIT`（MySQL ETL 取数 → 真实 broker，校验 key/UPSERT/ETL 消息头）与 `KafkaEtlRunnerTest` 共同覆盖；`KafkaToMysqlIT` / `KafkaToRedisIT` 覆盖 Kafka 源，`KafkaSourceDecoderTest` 覆盖事件格式；`PgStreamingConsumerIT`（PG 真库 `REPLICA IDENTITY FULL` UPDATE 带 `before`）与 `SqlServerCdcFoldContainerIT`（SQL Server 真库完整旧行/主键移动/删后插省略）覆盖其他引擎；`scripts/verify-before-image.sh` 统一跑 before 相关单测与容器套件 |
| RocketMQ | 目标 + 源（MQ 类型 RocketMQ） | `apache/rocketmq:5.3.2` | `org.apache.rocketmq:rocketmq-client:5.5.1`（内置；ACL 客户端类自 5.5 起并入 client，不再单独依赖 rocketmq-acl） | CDC 事务内异步发送 JSON 事件（commit 等待回调）、目标提交后消费组位点、NameServer/ProducerGroup/Namespace/AK-SK、无 tombstone、可作为 fan-out 附加目标 | 单元测试 + 真实 Broker IT | **2026-12-09**（客户端 5.3.2）；**客户端升 5.5.1 后待重跑 Broker 冒烟** | `RocketMqFanoutIT` 对真实 `apache/rocketmq:5.3.2` Broker 端到端验证 fan-out 发送；`RocketMqCdcTargetTransactionTest` / `RocketMqFanoutApplierTest` / `RocketMqKeyQueueSelectorTest` 覆盖发送路径与按 key 选队列。5.5.1 仅为修复 fastjson 1.x 高危传入面，协议/API 未变，发布前应再跑一次真实 Broker 冒烟 |
| MariaDB | 源 + 目标 | `mariadb:11.4`（11.4.13） | `org.mariadb.jdbc:mariadb-java-client`（Boot 管理） | 全量、时间戳轮询、更新送达、空转不写入、内容校验；列默认值 DDL 转换探针（MariaDB 11.4.13 → PostgreSQL 16.15） | 自动化容器 + 手工探针 | **2026-11-03（v1.12.0）**；**2026-12-25**（默认值转换） | `MariaDbPollingIT`；驱动用普通正数 fetch size 流式读取，URL 带 `useAffectedRows=true`；MariaDB Connector/J 的字面量默认值带 SQL 引号且含反斜杠转义，`DdlDefaultConversionIT` 已验证解析后跨库建表、表达式默认值丢弃 |
| Oracle | 源 + 目标 | `gvenzl/oracle-free:23`（23ai Free 23.26.3）；`gvenzl/oracle-xe:11-slim`（目标标识列与大小写场景） | `com.oracle.database.jdbc:ojdbc8` | 全量、轮询、upsert、LogMiner CDC、LOB、元数据库、11g 目标 DDL 兼容、目标引号小写表复用不建大写副本；列默认值 DDL 转换探针（Oracle 23ai Free → MySQL 8.4.11 / OceanBase CE 4.4.2.1） | 自动化容器 + 环境门控 + 手工探针 | **2026-12-22**（Oracle 11g/23ai 大小写复用）；**2026-12-24**（默认值转换） | 23 Free 在 arm64 原生运行；11 XE 用 amd64 模拟；`TargetTableCaseVariantIT` 验证两版；**2026-12-24** `DdlDefaultConversionIT` 验证 `VARCHAR2(20) DEFAULT SYSDATE` 在 OceanBase/MySQL 上不再生成 `CURRENT_TIMESTAMP` 默认值，`DATE/TIMESTAMP/数值/字符串` 默认值可正常建表 |
| 达梦 DM | 源 + 目标 | DM8 8.1.2.128（Docker `xuxuclassmate/dameng:latest`，手工实例） | `com.dameng:DmJdbcDriver18:8.1.3.140`（内置） | 原生 `AUTO_INCREMENT`：整数主键自增列建表、显式 ID 直接写入、计数器跟随最大显式值（含批量 INSERT / MERGE）、字典 `IS_AUTOINCREMENT=YES`；另验证了小写带引号对象的 `getTables`/`getColumns` 精确查找与目标引号小写表复用 | 手工探针 + 环境门控 IT | **2026-12-22**（大小写复用；AUTO_INCREMENT 2026-11-26） | `DmAutoIncrementIT`（`JYNC_DM_IT_URL/USER/PASSWORD`）；DM 拒绝修改 AUTO_INCREMENT 列（-2664）、拒绝非整数/非主键 AUTO_INCREMENT；LogMiner 见 `dm-logminer-spike.md` |
| SQL Server | 源 + 目标 | `mcr.microsoft.com/mssql/server:2022-latest`（2022-CU27 16.0.4295.3） | `com.microsoft.sqlserver:mssql-jdbc` | 全量、CDC 源、目标写入（含 LOB）；列默认值 DDL 转换探针（SQL Server 2022 → PostgreSQL 16.15：`((0))`、`(N'abc')`、`(getdate())`、`(sysdatetime())`、`BIT`、字符串拼接表达式） | 自动化容器 + 手工探针 | v1.11.0 及以前持续回归；**2026-12-24**（默认值转换） | `DdlDefaultConversionIT` 在 amd64 模拟容器上执行；SQL Server 元数据带括号 / `N'...'` 默认值可识别，`('a' + 'b')` 与 `VARCHAR DEFAULT (getdate())` 被丢弃 |
| openGauss | 源 + 目标 | `opengauss/opengauss:5.0.0` | `org.opengauss:opengauss-jdbc:6.0.0-og` | 全量、轮询、upsert、PG 逻辑 CDC、Oracle/MySQL/SQL Server 写入适配 | 自动化容器 | v1.11.0 及以前持续回归 | 国产 PG 系内核的代表；其余内核按同一方言族覆盖 |
| GaussDB | 源 + 目标 | GaussDB Kernel 503.1.0（`docker.1ms.run/apecloud/gaussdb:latest`，A/PG 兼容库） | `gaussdbjdbc-506.0.0.b058.jar`（用户自备外置驱动） | A/PG 兼容库 BINARY COPY 全量/增量/ETL APPEND 与 H2 源、UUID/JSON/数组/时间/LOB 扩展类型；pgoutput CDC 探测、基线、流式变更、扩展类型重放、重启续传、publication 刷新 | 环境门控 | **2026-12-23** | `GaussDbCopyIT`（9 用例）与 `GaussDbCdcSourceIT`（3 用例）全部通过；需源库 `wal_level=logical`，驱动经 `JYNC_GAUSSDB_IT_JAR` 注入 |
| ClickHouse | 仅源 | `clickhouse/clickhouse-server:24.8` | `com.clickhouse:clickhouse-jdbc:0.11.0`（**仅测试**，应用不内置） | 元数据读取、无主键 OFFSET 分块全量（2500 行 / 块大小 1000）、空转、目标建表类型兼容 | 自动化容器 | **2026-11-03（v1.12.0）** | `ClickHouseSourceIT`；目标为 PostgreSQL 16；驱动未随包分发 |
| Doris | 仅源 | 由使用者提供（无自动镜像） | MySQL Connector/J | 无主键 duplicate-key 表全量、目标建表、值到达 | 环境门控 | 本次未运行 | `DorisSourceIT`；需要 `JYNC_DORIS_IT_URL/USER/PASSWORD` |
| KingbaseES | 源 + 目标 | V9R1C1B25（本机手工容器） | `cn.com.kingbase:kingbase8:9.0.1.jre7`（内置） | 轮询建表与行送达、空转不重复；专属迁移建表/upsert；**基线 COPY 快路径**（NULL/空串、引号、内嵌换行、DECIMAL 逐值核对通过） | 环境门控 + 手工探针 | **2026-12-12**（COPY CSV 探针）；轮询 IT 历史真库 | `KingbasePollingIT` + `KingbaseLiveIT`；V8R3 与内置 9.x 驱动不兼容；openGauss 同类探针失败（空串被写成 NULL），故 COPY 不覆盖 openGauss/HighGo/Vastbase |
| HighGo | 源 + 目标 | HighGo Database 6.0.1（`jefferlau/highgo:6.0.1`，amd64 模拟，initdb 需显式 md5 认证） | `com.highgo:highgo-jdbc`（内置） | 扩展标量/数组 BINARY COPY（全量、增量、ETL 首次建表、UUID/JSON 文本桥接）、H2 `INTEGER ARRAY`/多维数组回退；基础 COPY CSV 历史探针 | 环境门控 + 真库矩阵 | **2026-12-22** | `PgBinaryCopyExtendedMatrixIT`（PG ↔ HighGo，6 个真库方法中 Infinity 边界仅 PostgreSQL 16 执行）；容器 pg_hba 需使用 md5（HighGo 拒绝 trust） |
| YashanDB | 源 + 目标 | `docker.1ms.run/yasdb/yashandb:23.4.7.100` | `com.yashandb:yashandb-jdbc:1.9.27`（内置） | 轮询建表与行送达、目标引号小写表复用；YStream CDC 需单独探测 | 环境门控 | **2026-12-22**（大小写复用） | `YashanDbPollingIT`、`TargetTableCaseVariantIT`；本表仍**不宣称** YStream CDC 已验证 |
| Elasticsearch SQL | 仅源 | 由使用者提供（集群 + X-Pack SQL JDBC jar） | 用户自备 `customJarPath`（如 `org.elasticsearch.xpack.sql.jdbc.EsDriver`） | 简单索引全量到 JDBC 目标 | 手工 / 环境门控 | 本次未运行 | `ElasticsearchSqlSourceIT`；驱动不在 Maven Central，缺 jar 时 `assumeTrue` 跳过 |
| SAP HANA | 源 + 目标 | HANA Express 2.00.082（手工实例） | `com.sap.db:ngdbc`（已在 Maven Central，不随包再分发） | 结构同步、LIMIT/OFFSET、`UPSERT … WITH PRIMARY KEY`、轮询；真 CDC 不支持 | 手工 | 2026-11-01 spike；v1.12.0 未重跑 | 基本 DDL/分页/upsert 已实测；**DECIMAL identity 规则未真库验证**：按官方文档保留 scale 0 的 `DECIMAL(p,0)`，正数 scale 强制提升到整数段 |
| TDengine | 仅源 | `tdengine/tdengine:3.3.6.0` | `com.taosdata.jdbc:taos-jdbcdriver:3.10.0`（**仅测试**，应用不内置） | 元数据读取、复合主键（`ts` + 声明键 / 声明键 + TAG）分块全量装载、时间戳游标轮询与空转、数值游标按 `MAX` 取水位（迟到的更大 id 可进入窗口）、VARCHAR 按文本读取、超级表入清单而子表不入、超级表 TAG 落为目标普通列、同步删除按主键比对（含文本键，驱动对 VARCHAR 的 `getObject` 答 `byte[]`，键读走共享读取器） | 自动化容器 | **2026-11-19** | `TdengineSourceIT`（目标 PostgreSQL 16）；3.3.6 对 TIMESTAMP 列的 `MAX`/`MIN` 报 `0x2802`，时间戳水位改走 `LAST`、数值/字符仍用 `MAX`；无窗口函数、无 CDC，ETL 目标表须预先存在或由前置 SQL 创建；ETL 目标列是 TIMESTAMP 时源端文本时间先解析为 `java.time` 再绑定（文本绑定报 `0x2303`，单测与 docker 探针确认） |
| Apache IoTDB | 同步仅源，ETL 可作目标（APPEND） | `apache/iotdb:2.0.10-standalone` | `org.apache.iotdb:iotdb-jdbc:2.0.10`（**仅测试**，应用不内置；用户自备 `iotdb-jdbc-2.0.10-jar-with-dependencies.jar`） | 元数据读取（`SHOW TABLES` / `DESC`）、复合主键（TIME + 全部 TAG）分块全量装载、时间戳游标轮询与空转、增量新行到达、同步删除按主键比对、表模型各类型读取（BOOLEAN / INT32 / INT64 / FLOAT / DOUBLE / STRING / TEXT / DATE / BLOB）、可空 TIMESTAMP / DATE 保留 NULL、空 TAG 拒绝、TAG 共享 240 字符主键预算、微秒精度拒绝（含无 SYSTEM 权限回退）；ETL 目标支持预建表的 APPEND（多行 prepared INSERT 分段写入且列名按 IoTDB 规则引用、不自动建表，拒绝 UPSERT / OVERWRITE / RANGE_OVERWRITE，类型绑定适配、BIT 有符号 64 位边界拒绝、高精度 DECIMAL 舍入与 CAST 为 STRING 的无损替代、部分段失败后重跑、毫秒精度校验） | 自动化容器 + 手工探针 | **2026-12-17** | `IotdbSourceIT`（目标 PostgreSQL 16；含空值和 TAG 主键回归）、`IotdbEtlTargetIT`（真实 IoTDB 目标：APPEND、2,001 行跨段多行 INSERT、字符串时间戳、缺失目标不建表、前置 SQL 建表、非 APPEND 模式拒绝、高精度 DECIMAL 的 DOUBLE/STRING 两条路径、保留字与 `$` 列名、首段成功次段失败后重跑）、`IotdbPrecisionIT`（`timestamp_precision=us` 实例及只读账号回退）、`IotdbMetadataReaderTest`（TAG 预算与 MySQL 有界 VARCHAR 主键 DDL）、`IotdbJdbcSupportTest`；用 `mysql:8.0` 手工核对生成的 `VARCHAR(240)` 复合主键 DDL 可建表。仅 2.0 表模型，URL 必须带 `sql_dialect=table`，无 CDC；ETL 目标无日志 CDC 和事务回滚，目标表须预先存在；容器启动命令需改 `MEMORY_SIZE` 并设置 `dn_rpc_address=0.0.0.0` |
| H2 | 仅元数据 | 内嵌 | `com.h2database:h2:2.3.232` | Jync 元数据库启动/读写（2.1 旧格式需先经 v2.7.x 迁移） | 自动化（单元/上下文测试） | `H2StoreFormatCompatibilityTest`、`MetadataStoreFailureAnalyzerTest` | 不作为同步源或目标 |
| MongoDB（原生驱动） | 仅 ETL/专属迁移源 | `mongo:6` | `org.mongodb:mongodb-driver-sync` | ETL 取数、Mongo → Mongo、Mongo → KingbaseES | 自动化容器 | v1.11.0 | 不参与 JDBC 实时同步矩阵 |

DB2 无本地可用实例，默认值 `CURRENT TIMESTAMP` 的识别与本机目标输出目前由 `ColumnDefaultAndIdentityDdlTest` / `Dialect` 单元测试覆盖，真库默认值转换待手工环境补跑；其他已验证的默认值转换见上方 Oracle / MySQL / OceanBase / SQL Server 行与 `DdlDefaultConversionIT`。

Vastbase、RaseSQL、SeaboxSQL 的本轮扩展类型矩阵需要在可用实例/许可环境运行：`PgBinaryCopyExtendedMatrixIT` 已按同一套 `JYNC_PGBIN_IT_*` 环境变量支持它们；本机 Vastbase G100 镜像启动时许可证文件缺失，未计入本轮已跑结果，RaseSQL/SeaboxSQL 暂无公开可运行实例。

运行时参数热生效（2026-12-23）：`HotTuningParallelIncrementalIT`（自动化容器：MySQL 8 元数据库 + PostgreSQL 16 源/目标）通过 `SystemTuningService.apply` 将 `sync.incremental-parallel-min-rows` 从 0 调到 1 后，同一进程下一轮增量由串行 COPY 切换为 `PARALLEL_COPY`；`sync.etl.batch-parallelism` 改为 3 后属性立即生效，外部写入 4 后 `refresh()` 收敛为 4，`resetAll` 清除覆盖并恢复默认；另于 2026-12-23 用本机 MySQL 8.4 元数据库 + 双 PostgreSQL 16 实例人工复核同场景通过。

## 元数据库（metadata-store）

Jync 自身的元数据（连接、任务、游标、变更日志等）走 Hibernate 建表与 JPA 查询，和同步源/目标的方言层是两套东西：**能做同步源/目标，不代表能当元数据库**。

| 元数据库 | 状态 | 证据 |
|---|---|---|
| H2 文件库 | 默认 | 内嵌，`MODE=MySQL`，`ddl-auto: update` |
| MySQL 8 / PostgreSQL 16 / Oracle 23 | 部署文档列出的已验证组合 | `MetadataStore*IT` 容器契约测试：启动建表、自增、LOB、图表聚合 |
| MariaDB 11.4 | 容器契约测试通过（MySQL 协议族） | `MetadataStoreMariaDbIT` |
| 达梦 DM8（8.1.2.128） | 容器契约测试通过 | `ConfigMigrationDmIT`：建表、BIGINT IDENTITY、CLOB、枚举、启动重启 |
| openGauss 5.0 / GaussDB | 容器契约测试通过（openGauss 5.0） | `ConfigMigrationGaussIT`：bigserial、text、枚举、启动重启；商业 GaussDB 走同一方言 + 外置驱动 jar |
| 崖山 YashanDB 23（23.4.7.100） | 容器契约测试通过 | `MetadataStoreYashanIT`：`JyncYasDialect`（Oracle 19 语义）、`timestamp(6)` + UTC 墙钟字面绑定（驱动写时间戳忽略 UTC 日历的适配）、identity 回填、CLOB、图表聚合 |
| 人大金仓 KingbaseES V9（PG 兼容模式） | 容器契约测试通过 | `MetadataStoreKingbaseIT`：镜像需 `DB_MODE=pg` + `ENABLE_CI=no`，PostgreSQL 方言，枚举 CHECK 走 pg_constraint 清理 |

契约测试指 `AbstractMetadataStoreIT`：空库首启建表、管理员播种、定时任务读写、`@Lob` 字段、看板/指标的按小时、分钟聚合，以及 CDC 跳过 DDL 待办的登记、去重、查询与清理。最后一项曾经只在 PostgreSQL 上失败：`details` 早期在 PG 上建成 `oid`，`= ?` 静默查不到、`like` 直接报类型错误；2.6 起改为 `text` 并在启动时迁移旧 `oid`，语句身份走 `details_hash`，待办标记走 `resolution_status`，与方言无关。

## 环境变量（门控测试）

| 测试类 | 必需变量 | 可选变量 | 说明 |
|---|---|---|---|
| `KingbasePollingIT` | `JYNC_KINGBASE_IT_URL`、`JYNC_KINGBASE_IT_USER`、`JYNC_KINGBASE_IT_PASSWORD` | `JYNC_KINGBASE_IT_SOURCE_SCHEMA`（默认 `jync_it_src`）、`JYNC_KINGBASE_IT_TARGET_SCHEMA`（默认 `jync_it_tgt`） | 同一实例两个 schema 作源/目标；测试自行建/删 schema 与表 |
| `YashanDbPollingIT` | `JYNC_YASHAN_IT_URL`、`JYNC_YASHAN_IT_USER`、`JYNC_YASHAN_IT_PASSWORD`、`JYNC_YASHAN_IT_SCHEMA`、`JYNC_YASHAN_IT_TARGET_SCHEMA` | `JYNC_YASHAN_IT_TARGET_URL/USER/PASSWORD` | 两个 schema 必须已存在；测试只建/删自己的表 |
| `DorisSourceIT` | `JYNC_DORIS_IT_URL`、`JYNC_DORIS_IT_USER`、`JYNC_DORIS_IT_PASSWORD` | — | URL 指向的库必须已存在；目标用 PostgreSQL 容器 |
| `ElasticsearchSqlSourceIT` | `JYNC_ES_IT_URL`、`JYNC_ES_IT_DRIVER_JAR` | `JYNC_ES_IT_USER/PASSWORD`、`JYNC_ES_IT_DRIVER_CLASS`（默认 `org.elasticsearch.xpack.sql.jdbc.EsDriver`）、`JYNC_ES_IT_INDEX`（默认 `jync_it_sync`） | 索引通过 REST 写入（ES SQL 只读），目标用 PostgreSQL 容器 |
| `PgSameInstanceDirectFallbackIT` | `JYNC_PG_FALLBACK_IT_URL`、`JYNC_PG_FALLBACK_IT_PASSWORD` | `JYNC_PG_FALLBACK_IT_USER`（默认 `jync_app`）、`JYNC_PG_FALLBACK_IT_SCHEMA`（默认 `public`） | 同实例直写触发器回退与连接中断重试 |
| `IncrementalParallelPgCopyIT`、`IncrementalPgCopyIT`、`IncrementalParallelPgCopyFallbackIT`、`ParallelCopyFaultInjectionIT`、`IncrementalParallelDirectBatchFaultIT`、`EtlBatchParallelRealFaultIT`、`EtlBatchParallelFaultMatrixIT`、`ConcurrencySoakIT` | `JYNC_PG_INC_SRC_URL`、`JYNC_PG_INC_PASSWORD` | `JYNC_PG_INC_DST_URL`（默认同源；跨实例并行 COPY 建议独立目标）、`JYNC_PG_INC_USER`（默认 `jync_app`）、`JYNC_PG_INC_SCHEMA`（默认 `public`）；`ConcurrencySoakIT` 可选 `JYNC_SOAK_WINDOWS`、`JYNC_SOAK_ROWS`、`JYNC_SOAK_ETL_ROUNDS` | 并行 COPY/DIRECT_BATCH/ETL 批次的断连、取消、租约、重试、超时、崩溃恢复与资源不泄漏长稳回归 |
| `IncrementalParallelIT` | `JYNC_MYSQL_INC_SRC_URL`、`JYNC_MYSQL_INC_PASSWORD` | `JYNC_MYSQL_INC_DST_URL`（默认同源）、`JYNC_MYSQL_INC_USER`（默认 `root`） | MySQL 族并行增量三场景：普通表、复合主键、文本 UUID 主键；测试关闭同实例服务端直写以覆盖并行路径 |
| `GaussDbCopyIT`、`GaussDbCdcSourceIT` | `JYNC_GAUSSDB_IT_URL`、`JYNC_GAUSSDB_IT_JAR`、`JYNC_GAUSSDB_IT_PASSWORD` | `JYNC_GAUSSDB_IT_USER`、`JYNC_GAUSSDB_IT_SCHEMA`、`JYNC_GAUSSDB_IT_PG_URL`（PG 兼容库方向） | 扩展类型 BINARY COPY、pgoutput CDC、publication 刷新 |
| `SameInstanceProductBenchmarkIT` | 对应产品的 `JYNC_MYSQL8_IT_URL`、`JYNC_MYSQL57_IT_URL`、`JYNC_MARIADB_IT_URL`、`JYNC_ORACLE_IT_URL`、`JYNC_DM_IT_URL`、`JYNC_YASHAN_IT_URL`、`JYNC_SQLSERVER_IT_URL` 及各自 USER/PASSWORD/SCHEMA | `JYNC_BENCH_PRODUCT_ROWS`（默认 `5000`） | 非 PostgreSQL 产品的同实例空目标全量、顺序/2 worker 并行增量性能基准；结果只打印 |
| `PgBinaryCopyExtendedMatrixIT`（以及 `PgBinaryCopyExtendedBenchmarkIT`） | `JYNC_PGBIN_IT_SRC_URL`、`JYNC_PGBIN_IT_DST_URL`、`JYNC_PGBIN_IT_SRC_PASSWORD`、`JYNC_PGBIN_IT_DST_PASSWORD` | `JYNC_PGBIN_IT_SRC_TYPE/DST_TYPE`（默认 `POSTGRESQL`）、`*_USER`、`*_SCHEMA`、`*_JAR`（GaussDB 外置驱动）；基准行数 `JYNC_PGBIN_BENCH_ROWS` | 跨产品扩展类型/数组、ETL 首建目标、UUID/JSON 文本桥接、特殊值、H2/多维数组回退 |
| `TargetTableCaseVariantIT` | `JYNC_CASE_IT_TYPE`、`JYNC_CASE_IT_URL`、`JYNC_CASE_IT_USER`、`JYNC_CASE_IT_PASSWORD`、`JYNC_CASE_IT_SCHEMA` | — | 目标库已存在引号小写表时复用已有物理表、不创建大小写副本，轮询两轮均成功；2026-12-22 已验证 Oracle 23ai Free、Oracle 11g XE、DM、YashanDB、PostgreSQL 16 |
| `DdlDefaultConversionIT` | `JYNC_DDL_ORACLE_URL/USER/PASSWORD`、`JYNC_DDL_MYSQL_URL/USER/PASSWORD`、`JYNC_DDL_MARIADB_URL/USER/PASSWORD`、`JYNC_DDL_OB_URL/USER/PASSWORD`、`JYNC_DDL_MSSQL_URL/USER/PASSWORD`、`JYNC_DDL_PG_URL/USER/PASSWORD` | — | 2026-12-24 已用 Oracle 23ai Free → MySQL 8.4.11 / OceanBase CE 4.4.2.1、SQL Server 2022 → PostgreSQL 16.15、MySQL 8.4.11 → PostgreSQL / Oracle 实跑通过；2026-12-25 补跑 MariaDB 11.4.13 → PostgreSQL 16.15 与 OceanBase CE 4.4.2.1 → PostgreSQL 16.15；DB2 无本地实例，`CURRENT TIMESTAMP` 仅单元测试覆盖，待真库补跑 |

```bash
# 示例：Kingbase
JYNC_KINGBASE_IT_URL=jdbc:kingbase8://127.0.0.1:54321/test \
JYNC_KINGBASE_IT_USER=system JYNC_KINGBASE_IT_PASSWORD=... \
mvn -q test -Dtest=KingbasePollingIT -Dapi.version=1.44

# 示例：Elasticsearch SQL（需要 X-Pack SQL JDBC jar）
JYNC_ES_IT_URL=jdbc:es://http://127.0.0.1:9200 \
JYNC_ES_IT_DRIVER_JAR=/opt/drivers/elasticsearch-x-pack-sql-jdbc.jar \
mvn -q test -Dtest=ElasticsearchSqlSourceIT -Dapi.version=1.44
```

变量缺失时，JUnit 的 `@EnabledIfEnvironmentVariable` / `assumeTrue` 会让测试显示为 `Skipped: 1`，不是失败。

## 手工验证步骤

### Apache Doris（仅源）

1. 准备一个可写的 Doris 库（FE 9030），确认 `SELECT DATABASE()` 返回目标库。
2. 设置 `JYNC_DORIS_IT_URL=jdbc:mysql://<host>:9030/<db>`、`JYNC_DORIS_IT_USER`、`JYNC_DORIS_IT_PASSWORD`。
3. 运行 `mvn -q test -Dtest=DorisSourceIT -Dapi.version=1.44`。测试会建一张 `DUPLICATE KEY` 表、跑一轮全量并核对 PostgreSQL 目标行值，最后删表。
4. 测试通过只代表「该 Doris 版本 + 该驱动 + 该表形态」的轮询全量可用；Doris 不做目标，也没有 CDC。

### Elasticsearch SQL（仅源）

1. 从 Elastic 官方渠道取得与集群版本匹配的 X-Pack SQL JDBC jar（Maven Central 不提供）。
2. 设置 `JYNC_ES_IT_URL=jdbc:es://http://<host>:9200`、`JYNC_ES_IT_DRIVER_JAR=<jar 路径>`，需要认证时再加 `JYNC_ES_IT_USER/PASSWORD`。
3. 运行 `mvn -q test -Dtest=ElasticsearchSqlSourceIT -Dapi.version=1.44`。测试通过 REST 写入两个文档，跑一轮全量并核对目标表，最后删除索引。
4. 受 `index.max_result_window` 约束；测试只覆盖简单索引到 JDBC 目标，不代表复杂的 SQL 方言面。

## 运行脚本

```bash
# 默认：MariaDB + ClickHouse 两个容器套件
bash scripts/run-verification-matrix.sh

# 额外跑历史容器套件（Oracle / MySQL / openGauss / SQL Server）
JYNC_FULL_MATRIX=1 bash scripts/run-verification-matrix.sh

# MQ before 旧行镜像专项：相关单测 + MySQL/Kafka、SQL Server、PostgreSQL 容器套件
bash scripts/verify-before-image.sh

# 发布前同时跑性能回归（需先设置 JYNC_BENCH_PG_URL / JYNC_BENCH_PG_PASSWORD，可选 JYNC_PGBIN_IT_*）
JYNC_RUN_BENCH=1 bash scripts/pre-release-check.sh
```

`run-verification-matrix.sh` 还会在对应环境变量齐全时运行并行/ETL 故障注入与长稳套件、GaussDB COPY/CDC 套件与 `PgBinaryCopyExtendedMatrixIT`；缺少变量时打印 `SKIP` 并列出缺失变量。GitHub Actions 工作流 `.github/workflows/ci.yml` 在 push/PR 时运行单元套件，Actions 页面手动触发并勾选 `run_container_matrix` 时运行固定容器验证矩阵；性能基准对比仍由本地/发布机通过 `JYNC_RUN_BENCH=1` 的发布检查运行，避免不同硬件直接对比基线。

> 说明：表中「最后验证」只记录该行实际跑过的版本/日期；标为「v1.11.0 及以前持续回归」「v1.11.0 及以前」的行属于历史容器回归记录，本版（v2.8.x）未重新跑历史真库容器，相关能力以当前单元测试与容器套件代码为准；有新真库结果时再更新该行。

`scripts/verify-before-image.sh` 默认带 `-Dapi.version=1.44` 与 `-Dapp.tls.enabled=false`（避免本机 `data/tls` 影响容器测试上下文），需要本机 Docker；Oracle / 达梦 / 崖山 YStream 等无公开容器或未纳入脚本的引擎按脚本末尾提示配置真实源后手工验证。

脚本会逐个打印 `RUN` / `SKIP` 与原因；门控测试没有环境变量时不会失败。脚本不引入 CI，也不在默认 `mvn test` 中执行 `*IT`。
