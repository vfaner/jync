# CDC 性能调优与真实库压测操作手册

本文只处理日志 CDC（MySQL binlog、PostgreSQL logical、Oracle/DM LogMiner、SQL Server CDC、Yashan YStream）的**消费滞后**。轮询同步和全量加载的参数不同，见 `docs/configuration.md`。

## 先判断是“慢”还是“已经丢了”

### 1. 位点已 PURGED

页面或日志出现：

```text
PURGED: Could not find first log file name in binary log index file
ORA-01291 / missing redo
```

含义是持久化位点所在的源日志文件已经被清理。此时：

- 重连、调 batch、重启消费者都不能恢复；
- 先在源库/RDS 调大**本地日志保留期**并确认空间；RDS/Aurora 的 OSS 日志备份保留（如 7 天）不等于本地 binlog 保留（默认可能只有 3 小时或 60 个文件，先到者生效），要为复制单独调大本地 binlog 保留；
- 再停止任务，执行「重建基线」；
- 基线完成后从新位点开始消费；全量耗时必须小于本地 binlog 保留期，否则加载期间锚点日志又会被清掉，Jync 会在基线标记完成前报 PURGED；
- 若使用外部基线接入：dump 的 GTID 必须覆盖源库当前 `gtid_purged`，否则接入会被直接拒绝（dump 早于本地保留期）；MySQL 源若配置了自定义 JDBC URL，binlog 连接现在与 JDBC URL 的主机/端口和 TLS 参数保持一致，避免基线从一个实例读位点、流从另一个实例读而立即 PURGED。

如果位点更新时间和源库保留期相比已经很旧，说明消费者不是“暂时慢”，而是已经停过一段时间。先查消费者在哪个节点持锁、节点是否存活、任务是否被错误状态停住。

### 2. 位点仍在推进，只是落后

看 CDC 状态卡：

- **位点年龄**：持久化位点已经多少秒没有推进；
- **事件延迟**：最新一条事件在应用时已经落后源库多少秒；
- **目标批量耗时**：最近 / 平均 / 峰值，以及每秒写入行数；
- **上次事件**：消费者最后一次处理事件的绝对时间。

如果事件延迟持续增长、目标批量耗时也增长，瓶颈通常在目标写入或目标网络；如果延迟增长但批量耗时正常，检查源端事件量、消费者是否频繁重连，以及目标提交之外的时间。

## 手动调参顺序

### 1. 先确认源库保留期

MySQL/RDS 示例：

```sql
SHOW VARIABLES LIKE 'binlog_expire_logs_seconds';
SHOW VARIABLES LIKE 'expire_logs_days';
SHOW MASTER STATUS;
SHOW BINARY LOGS;
```

保留期至少要覆盖：

```text
预期最长停机时间 + 一次全量基线耗时 + 安全余量
```

大表基线可能需要数小时；如果保留期只有几分钟，基线刚做完日志又会被清掉。

### 2. 调 CDC 回放批量 `sync.cdc.apply-batch-size`

CDC 回放使用独立的**目标端 JDBC 批量** `sync.cdc.apply-batch-size`（默认 2000；设为 0 时新启动的 CDC 消费者回落到 `sync.batch-size`）。它已在系统配置页「性能参数」与 AI 助手 `update_system_params` 的 26 项热调白名单内，保存后对运行中 CDC 消费者的下一批生效；`sync.batch-size`（默认 500）只影响增量轮询，以及新启动 CDC 消费者在 `apply-batch-size=0` 时的回退值。项目级 `batchSize` 只影响全量/轮询，不影响 CDC。

建议从 500 → 1000 → 2000 小步调整（压测或低峰期），每次观察：

- 目标批量耗时是否下降；
- 目标 CPU、IO、redo/undo、锁等待是否上升；
- 事件延迟是否持续下降；
- 是否出现新的写入超时或死锁。

不要一次调到 20000。批量越大，目标单笔事务越大，失败重放和锁持有时间也越长；CDC 仍按源事务分批提交，事务缓冲和每批字节预算继续限制内存。目标已经接近 IO/CPU 上限时，调大 batch 可能更慢。

如果在性能参数里调 `sync.batch-size`（系统管理 → 系统配置或 AI 助手 `update_system_params`），只会改变轮询/全量相关批量以及 `apply-batch-size=0` 时新启动 CDC 消费者的回退值；CDC 回放批量请直接调 `sync.cdc.apply-batch-size`。

### 3. 目标端检查

- 目标表二级索引是否过多；CDC 回放期间是否需要暂时减少非必要索引；
- 是否有触发器、审计、级联操作；
- Oracle 重点看 redo/archive 空间、IO 延迟和提交等待；
- 目标连接池是否被其他任务占满；
- 网络 RTT 是否很高；高延迟链路通常更值得增大 batch。

### 4. 源端检查

- 峰值事务数、单事务行数/字节数；
- 是否存在大量超大事务；超大事务先按 `sync.cdc.auto-escalate-too-large` 按观测行数/字节包络自动抬升上限（仅当另一维度会成为瓶颈时联动；每笔最多两次，上限受 `auto-escalate-max-heap-percent` 约束，默认堆的 25%）并重放，到硬顶仍超出才按 `sync.cdc.max-transaction-rows` / `max-transaction-bytes` 停车。如果停在了自动抬升上限，需同时增大 `max-transaction-bytes` 和 JVM 堆，或在源端拆分事务/改轮询；自动抬升值重启或重建基线后恢复配置值；
- binlog 压缩、网络带宽、代理空闲超时；
- 不要在同一源库上运行多个 Jync 消费者；确认当前消费者在哪个节点持锁。

### 5. 只同步部分表时是否已被过滤

- **MySQL binlog**：binlog 是实例级的，未勾选表事件仍会发送；Jync 在行事件反序列化阶段直接丢弃，不解码行值、不分配行对象。无法减少源端网络发送量，可开启 MySQL 8.0.20+ 的 `binlog_transaction_compression=ON`（`SET PERSIST binlog_transaction_compression=ON`）或使用独立实例。MySQL 源默认开启组提交（`sync.cdc.mysql-group-commit=true`，默认每 16 个源事务 / 2 万行 / 200ms 合并提交，跨事务按主键折叠）。RDS / Aurora 等强制 TLS 的实例在连接的 `extraParams` 或自定义 URL 中设置 `useSSL=true`（或 `sslMode=REQUIRED/VERIFY_CA/VERIFY_IDENTITY`），binlog 连接会跟随；跨故障切换建议开启 GTID。
- **PostgreSQL / 金仓**：`pgoutput` / `syslogical_output` 通过 publication 只发布勾选表，由服务端过滤；补齐复制账号的 publication / 表所有权权限收益最大。回退 `test_decoding` 时服务端仍解码整库，Jync 在解析列值前跳过未勾选表。
- **Oracle / 达梦 LogMiner**：显式选表 ≤ 7200 张时按每 900 张一块（`OR` 连接的多个 `IN`）下推至 `V$LOGMNR_CONTENTS`；超过 7200 张时 SQL 仅保留 schema 过滤，会话在读取 `SQL_REDO` 和合并续片前跳过未选表。schema 内的引擎内部表（Oracle 的 `BIN$`/`MLOG$`/`RUPD$`/`MVIEW$_`/`SYS_IOT_`，达梦的 `##` 临时表）也在 SQL 层直接排除。
- **SQL Server CDC**：只读取勾选表的 capture instance，不扫描其他表的捕获实例。
- **崖山 YStream**：服务端只捕获勾选表；取消勾选后残留表由客户端过滤，未选表的 DML/CHUNK/DDL 不会阻塞任务，也不更新延迟/活动统计。

### 6. Oracle / 达梦 LogMiner 特别检查

- **源端过滤已下推**：`V$LOGMNR_CONTENTS` 查询按项目 schema（`SEG_OWNER`）和显式勾选的表（最多 7200 张，每 900 张一块 `TABLE_NAME` `IN`）过滤，并排除 schema 内引擎生成的内部表（Oracle `BIN$`/`MLOG$`/`RUPD$`/`MVIEW$_`/`SYS_IOT_`、达梦 `##`），不再先把整库/整个 CDB 的所有变更取回 JVM 再丢弃；超过 7200 张表时由会话在读取 `SQL_REDO`/合并续片前跳过未选表。共享繁忙库上建议显式选表；CDB 场景如果只同步一个 PDB，优先使用该 PDB 的服务连接而不是 CDB$ROOT。
- **空闲轮询不再启动挖掘会话**：`CURRENT_SCN` 没有超过已应用位点时只做 `CURRENT_SCN`/`V$TRANSACTION` 轻量查询，不再每秒执行 `ALTER SESSION`、`ADD_LOGFILE`、`START_LOGMNR`、`END_LOGMNR`。
- **长未提交事务**：文件发现下界会回退到最早未提交事务的 `START_SCN`；事务持续不提交时，每个周期都会从更早的归档开始扫描，源端开销随之上升。先确认是否存在长事务（`V$TRANSACTION`），必要时拆事务或改轮询。
- **本质限制**：LogMiner 在源端解析 redo，单线程消费，`SQL_REDO` 还要在 JVM 解析；源库 CPU/IO 饱和时无法靠调 Jync 参数消除。
- **替代方案**：延迟可接受时改用轮询（需要游标列，不捕获 DELETE）或全表比对；Oracle 没有免许可的原生逻辑复制替代——GoldenGate / XStream 需要 License，Debezium / Flink CDC 的 Oracle 连接器底层仍使用 LogMiner/XStream，并不能绕开源端解析开销。

### 7. 仍追不上时

Jync 默认**每个 CDC 项目单消费者线程**，但已内置多种跨事务合并提交与直连 JDBC 目标并行回放。目标提交延迟高、源端事务很碎时，单线程可能达到上限。可以考虑：

- **组提交默认已开启**（按源引擎）：MySQL `sync.cdc.mysql-group-commit`、PostgreSQL `sync.cdc.pg.group-commit`、Oracle/达梦 `sync.cdc.logminer.group-commit`、SQL Server `sync.cdc.mssql.group-commit`、崖山 `sync.cdc.ystream.group-commit`，默认把多个源事务按主键折叠后合并为一次目标提交（MySQL 默认 16 事务 / 2 万行 / 200ms，PostgreSQL 与 LogMiner 每 16 事务 / 2 万行，YStream 每 16 事务 / 2 万行 / 1s）；本地基准（PG 2 万行、单行事务、PostgreSQL 目标）从每行一提交 2805 ms 降到每 16 行一提交 287 ms、每 200 行 79 ms；目标读者看到批次最终状态，失败整批幂等重放。
- **直连 JDBC 目标的并行回放默认已开启**：`sync.cdc.jdbc-parallel-apply=true`、`sync.cdc.jdbc-parallel-apply-workers=2`（1–8），按表并行回放同一源槽的事件，目标连接池容量足够时可把 workers 调到 4；一源多目标、Redis 目标、MQ 业务出口和事务内跨表依赖场景按既有规则回退顺序回放。连接池需满足 `pool >= 1 + workers + 余量`。
- **PostgreSQL 源**流式已默认开启（`sync.cdc.pg.streaming=true`，仅 **pgoutput + 原生 PostgreSQL** 生效；金仓 `syslogical_output`、openGauss 及回退的 `test_decoding` 自动使用拉取，代理/驱动不支持 replication 协议时运行时自动降级为拉取）。默认 `plugin: auto` 在原生 PostgreSQL 权限允许时会自动优先 pgoutput，也可显式设为 `plugin: pgoutput`。流式用 `START_REPLICATION` 接收服务端主动推送的已解码变更，代替每 `idle-poll-ms` 一次的 peek 查询；低延迟场景不再受轮询间隔影响，源库也不再承担重复 peek 的解码开销。槽位点由目标提交后的 standby 反馈推进；空闲等待上限由 `streaming-idle-ms` 控制（默认 5 分钟，兼容超大事务提交前解码期间无消息推送）。本地基准（真实 PG 源 + H2 目标、长驻传输线程）：单事务延迟轮询约 480–510 ms → 流式约 11 ms；积压吞吐约 4.3k–5.8k → 6.7k–8.0k tx/s。
- 拆分项目/按业务表拆成多个任务；
- 把目标库 IO、索引维护、触发器移出回放高峰；
- 对极大历史积压先重建基线，而不是指望 CDC 追上已清理的日志；
- 把性能数据保存下来再评估是否需要并行 apply，不能直接在生产猜测。

## 真实库压测建议

至少覆盖目标产品实际使用的组合。每组记录：

- 源库/目标库版本、网络 RTT、目标 IO；
- 数据量、表宽度、索引数、LOB 比例；
- 事件速率（rows/s、transactions/s）；
- batch 500 / 1000 / 2000 的批量耗时、峰值、错误数；
- 事件延迟和位点年龄曲线；
- 目标 CPU、IO、锁等待、redo 增长。

推荐矩阵：

| 场景 | 关注点 |
|---|---|
| MySQL → Oracle | Oracle 提交/redo、索引维护、LOB |
| MySQL → MySQL | 目标唯一索引、死锁、batch 大小 |
| PostgreSQL logical → 目标库 | slot 滞留 WAL、目标写入延迟 |
| SQL Server CDC → 目标库 | 窗口大小、单事务内存、目标提交 |
| 含 LOB 的 MySQL → Oracle | spill、批量重绑定、事件延迟 |
| 200+ 表项目 | 表切换、连接池争用、状态轮询开销 |

压测时先让源端产生稳定事件流（sysbench 或业务回放），至少跑过一轮目标 checkpoint/redo 周期；不要用 10 秒的峰值判断长期吞吐。

## AI 助手调节

管理员可以直接对助手说：

```text
把这个任务的轮询批量调到 2000，观察下一轮耗时
```

助手会调用 `update_system_params` 生成确认卡（仅限 26 项热调系统性能参数：`sync.batch-size`、`sync.full-load-batch-size`、`sync.fetch-size`、`sync.full-load-fetch-size`、`sync.chunk-size`、`sync.chunk-target-bytes`、`sync.adaptive-chunk-size`、`sync.min-adaptive-chunk-size`、`sync.small-table-fast-path-rows`、`sync.small-table-fast-path-max-bytes`、`sync.same-instance-chunk-max-rows`、`sync.same-instance-chunk-target-bytes`、`sync.bulk-merge-min-rows`、`sync.structure-interval-ms`、`sync.max-retries`、`sync.full-load-parallelism`、`sync.max-concurrent-tables`、`sync.max-pool-size`、`sync.fanout.max-targets`、`sync.cdc.jdbc-parallel-apply`、`sync.cdc.jdbc-parallel-apply-workers`、`sync.cdc.apply-batch-size`、`sync.incremental-parallel-min-rows`、`sync.incremental-pg-copy-min-rows`、`sync.incremental-bulk-min-rows`、`sync.etl.batch-parallelism`）。确认后：

- 本节点保存后，轮询/全量相关参数在下一轮/后续同步轮次生效；
- 其他节点约 30 秒收敛；
- `sync.cdc.apply-batch-size` 对运行中 CDC 的下一批生效；
- `sync.cdc.jdbc-parallel-apply*` 只对之后启动/重启的 CDC 消费者生效。

助手不会自动反复调参；每次只建议一项改动，并要求观察批量耗时、事件延迟和目标错误后再决定下一步。

## PURGED 处置清单

1. 停止任务，确认没有消费者持锁；
2. 修好源/目标连接；
3. 调大日志保留期并确认空间；
4. 重建基线；
5. 启动后确认位点年龄和事件延迟下降；
6. 如仍落后，按上面的顺序调 `sync.cdc.apply-batch-size` 和目标端。
