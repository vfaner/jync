# 配置、调度与运维细节

README 只保留上手所需的最少信息；参数、调度规则、列清洗与统一认证的完整说明在这里维护。部署拓扑与排障另见 [容器部署说明](deploy-container.md) 和[部署与运维手册（PDF）](https://jync.qqmu.com/docs/jync-ops-guide.pdf)。

## 性能调优

全量阶段每张表、每个 worker 打印一行吞吐日志，把"慢"拆成三个可操作的占比：

```text
table=orders thread=full-load-orders rows=10000000 changed=10000000 elapsed=24.0s rows/s=416667.0 read=38% write=52% commit=10% batches=5000 rowsPerBatch=2000
```

`read%` 高先查源库游标与网络；`write%` 高先查目标库约束、索引与大字段；`commit%` 高先加大批量减少提交次数。多数场景只需调这四个参数：

| 参数 | 默认 | 建议 | 作用 |
|---|---|---|---|
| `sync.full-load-batch-size` | `2000` | 1000–5000 | 每批行数；越大提交越少，回滚与内存成本越高 |
| `sync.full-load-fetch-size` | `2000` | 1000–5000 | 源端结果集批量；大字段表调小 |
| `sync.full-load-parallelism` | `4` | 1–4 | 单表并行 worker，受连接池约束；1→2→4 实测 +18% |
| `sync.max-concurrent-tables` | `2` | 池足够再调大 | 多表并发装载，按外键波次执行并受连接池约束 |
| `sync.small-table-fast-path-rows` | `50000` | 0 关闭 | 近似行数不超过该值的表跳过 keyset 分块，单趟流式读完；重试整表重放（幂等吸收） |
| PG 族 URL 默认 `reWriteBatchedInserts=true` | — | 连接 extraParams 可覆盖 | PostgreSQL/openGauss/GaussDB/KingbaseES/RaseSQL/SeaboxSQL/HighGo 预设 URL 带批重写，executeBatch 折成多行 VALUES；MySQL 族同理自带 `rewriteBatchedStatements=true` |
| `sync.safety-lag-max-rows` | `1000000` | 增量窗口重读行数超过该值时，本轮不回退位点（直接持久化 watermark），避免密集边界秒被无限重读；该窗口内晚提交的行改由行数审计兜底。`0` 关闭上限 |
| `sync.null-cursor-max-rows` | `0` | 可空光标列的 NULL 行数超过该值（每表探测一次）后，增量窗口不再附带 `OR cursor IS NULL`。**默认 0 = 不设上限（始终重读）**：关闭该分支会让之后写入的 NULL 光标行永不投递，属于静默漏行，因此只在明确接受时开启 |
| `sync.null-cursor-refresh-ms` | `60000` | NULL 光标行**全量重扫**的最小间隔：两次重扫之间只补投“单列可比较主键大于上次覆盖值”的新 NULL 行；复合主键/不可比较主键退化为每个间隔做一次全量 NULL 扫描、间隔内跳过，首次与到期必扫。每轮先用单行探针缓存是否存在 NULL 行（间隔内复用），没有 NULL 行时不再附带 `OR cursor IS NULL` 分支；新 NULL 行最迟在刷新间隔后的下一轮投递。已投递 NULL 行的后续更新在每个间隔内被发现；`0` = 每轮全量重扫（旧行为）；重启后首轮必定全扫 |
| `sync.row-count-audit-max-tables-per-cycle` | `20` | 一个轮询周期最多审计多少张表的行数（每表一次源/目标 `COUNT(*)`）；按表清单轮转，后续周期轮到其余表。`0` = 不限额 |
| `sync.structure-interval-ms` | `60000` | 轮询周期重读完整结构元数据（索引、注释、视图、例程）的间隔；间隔内复用上一份快照（列/主键/行估算仍每轮刷新）。DDL 最迟在下一次结构读取时被发现；`0` 恢复每轮读取 |
| `sync.chunk-size` | `100000` | 5 万–20 万 | 每块行数上限，也是崩溃后最多重读的行数 |
| `sync.small-tables-first` | `true` | 建议保留 | 有可靠行数估算时小表优先，仍遵守外键波次 |
| `sync.adaptive-chunk-size` | `true` | 大字段表保留 | 按声明的列宽自动缩小宽表/LOB 表的块行数 |
| 源库统计 | — | — | 源库统计信息（NUM_ROWS/行宽）可用时按真实字节自适应分块并驱动小表快路径；达梦/崖山（缺行宽列自动降级）、HANA（SYS.M_TABLES 行数）均支持为"仅行数+声明列宽估算"；未收集统计信息的表退回声明宽度估算，建议源库定期收集统计信息 |
| `sync.chunk-target-bytes` | `67108864` | 32–128 MiB | 每个分块的估算字节上限 |
| `sync.min-adaptive-chunk-size` | `1000` | 1000–5000 | 自适应缩块的下限，避免元数据估算产生过小页 |

实测 1000 万行表全量约 24 秒（约 42 万行/秒，开启任务并行）；延迟建二级索引通常仍有收益，但具体幅度取决于表宽、索引数量、磁盘、网络、目标库写入能力与并发负载，建议以自己环境的吞吐日志为准。

自适应缩块只降低 `chunk-size`，不会放大它；窄表仍按配置值装载。连接中断（SQLState `08`、`Connection is closed`、MySQL 取消语句后的 `getCancelTimer` 空指针）会在当前块内最多重试 3 次并换新连接，检查点仍只在整块提交成功后写入。

MySQL 源连接由程序自动追加 `netTimeoutForStreamingResults=0`（URL 或 extraParams 里显式设置的值优先），避免 Connector/J 默认的 600 秒流式结果集服务端超时在宽表全量时把连接关掉；整体复制仍受 `copy-timeout-seconds` 约束。

> 完整的日志字段说明、瓶颈判断表、连接池硬约束与分步调优见[部署与运维手册](https://jync.qqmu.com/docs/jync-ops-guide.pdf)；性能曲线与采样配置见[用户操作手册](https://jync.qqmu.com/docs/jync-user-guide.pdf)。

## 运行时性能参数与并行批次

- **页面运行时调优**：管理员在「系统设置 → 性能参数」卡片或 AI 助手中可以修改 26 项白名单参数（批量、fetch、chunk、小表快路径行数/字节、同实例分页行数/字节、暂存合并阈值、结构元数据缓存间隔、重试、全量并行度、表并发、连接池、一源多目标上限、CDC 应用批次、CDC 并行开关/worker 数、增量并行阈值、增量 PG COPY/staging 阈值、ETL 批次并行度）。修改写入元数据库 `system_setting` 并附带审计记录，当前实例立即生效（连接池/CDC 并行开关等启动期参数按各自边界在后续消费者/连接池生效），其他节点约 30 秒收敛；清空输入恢复 application.yml 默认。参数也会随配置包导出/导入，导入完成后立即刷新当前实例。
- **按目标库阈值**：`sync.incremental-parallel-min-rows-by-target.<DBTYPE>` 与 `sync.incremental-bulk-min-rows-by-target.<DBTYPE>` 可在页面按目标产品覆盖全局阈值，`0` 表示对该目标关闭；非法产品名/越界值会被拒绝。
- **项目级阈值**：任务进度页可为单个同步任务设置 `incrementalParallelMinRows`（0 禁用，留空跟随全局/目标默认）；该值优先于全局和目标库覆盖，运行中的任务需先停止再修改。
- **小窗口并行保护**：并行增量仍受阈值和 `full-load-parallelism` 约束；当窗口行数较少时实际 worker 数会按每 worker 至少约 5000 行收敛（开启并行时最少 2 个），避免范围查询、连接借用和线程初始化为小窗口带来额外开销。并行增量连续失败后自动回退单流并进入表级退避，Prometheus 暴露 `jync_incremental_parallel_fallback_total`、`jync_incremental_parallel_blocked_total` 与各阶段耗时。
- **ETL 批次并行**：全局 `sync.etl.batch-parallelism`（1 串行，2..8 并行）可在批次表单中按批次覆盖；批次详情显示批次覆盖/全局默认和最近运行实际并行度。并行批次有界在途窗口（约 2×worker）与动态并发门控（成员失败降低并发、连续成功后恢复），成员失败不影响其他成员；运行详情可只重试失败/跳过/取消的成员（取消运行还会补上未开始的排队成员），重试沿用失败成员已有断点检查点，已成功成员不重复执行。
- **升级说明**：本版新增字段 `etl_batch.parallelism`、`etl_batch_run.parallelism`、`etl_batch_run.retry_of_run_id` 由 `ddl-auto=update` 自动追加（无需手工改表）；升级前仍建议备份 `data/` 后替换 jar 重启。旧行字段为空时等价于不覆盖/未记录，行为与旧版一致。
- 基准与回归命令见 [性能回归基准](performance-regression.md)，真库验证范围/环境变量见 [真实数据库验证矩阵](verification-matrix.md)。

## 调度设置

调度决定"增量多久追一次"，分三层：全局默认、任务级覆盖、日志 CDC 的常驻消费。

- **全局默认** `sync.poll-interval`（默认 2000 毫秒）；任务详情页可单独填写轮询间隔或 Cron，留空即继承全局值。调度在任务启动后才注册，运行中的任务需先停止才能修改。
- **轮询间隔**：实际生效范围 **200ms – 24h**。间隔模式错过的触发直接丢弃——积压的十次 2 秒轮询没有意义，下一轮本来就会看到全部变化。
- **Cron**：Quartz 语法，**6 段或 7 段，秒在最前**，填写后优先于轮询间隔；保存与启动时都会校验。按服务器时区求值，部署时请固定 `-Duser.timezone` 或容器 `TZ`；错过的触发会在有空闲线程时补跑一次。

```text
0/2 * * * * ?        每 2 秒
0 0/5 * * * ?        每 5 分钟
0 30 2 * * ?         每天 02:30
0 0 8 ? * MON-FRI    工作日 08:00
```

- **启动即跑一轮**：任务启动后立即执行一次，再按调度运行，不必等第一个间隔。
- **立即同步**：不改变启用状态，从上次成功位置补跑一轮；运行中点击会合并为一轮补跑。
- **停止同步**：取消调度，并让正在执行的一轮在下一个已提交批次边界安全退出，随后释放同步锁。
- **CDC 任务没有 Quartz 调度**：长驻消费者持续回放，页面隐藏调度卡片；空闲挖掘间隔按引擎单独配置。
- **多实例**：Quartz 使用内存存储，节点启动时按数据库里的启用标志重建调度；对账线程每 30 秒对齐一次，实际执行由数据库租约锁互斥。

## 列清洗

在**写入目标库之前**对字符串列做固定规则处理，源库数据不受影响。

| 规则 | 作用 | 示例 |
|---|---|---|
| `TRIM` | 去首尾空白（Unicode 空白） | `"  张三 "` → `"张三"` |
| `UPPER` | 转大写 | `"ab-01"` → `"AB-01"` |
| `LOWER` | 转小写 | `"AB-01"` → `"ab-01"` |
| `BLANK_TO_NULL` | 空串或纯空白转 `NULL` | `"   "` → `NULL` |
| `STRIP_PREFIX` | 去掉一个固定前缀 | 前缀 `CN-`：`"CN-001"` → `"001"` |
| `STRIP_SUFFIX` | 去掉一个固定后缀 | 后缀 `.csv`：`"a.csv"` → `"a"` |
| `REGEX_REPLACE` | 用正则替换全部匹配 | `\s+` → 空格；`^(\d{4})-` → `$1` |
| `MASK_PHONE` | 保留前 3 位与后 4 位，中间遮盖 | `"13800138000"` → `"138****8000"` |
| `MASK_ID_CARD` | 保留前 6 位与后 4 位 | `"110101199003071234"` → `"110101********1234"` |
| `MASK_BANK_CARD` | 只保留后 4 位 | `"6222020200112233445"` → `"***************3445"` |
| `MASK_NAME` | 保留首字符 | `"张三丰"` → `"张**"` |
| `MASK_EMAIL` | 保留本地部分首字符与完整域名 | `"alice@example.com"` → `"a***@example.com"` |
| `HASH_SHA256` | SHA-256 十六进制摘要，可带盐值 | `"alice"` → 64 位十六进制 |

- 规则按"表 + 列"配置，表名与列名**大小写不敏感**；同一张表内按保存顺序依次执行（先 `TRIM` 再 `BLANK_TO_NULL`，纯空白才会变成 `NULL`）。
- **只处理字符串值**，数字与日期原样通过；全量、增量轮询与 CDC 回放走同一套规则。
- 被清洗的列会强制整列物化读取，单值超过 `sync.lob.force-inline-max-bytes`（默认 1MB）会明确报错并指出表、列与配置键。
- `STRIP_PREFIX` / `STRIP_SUFFIX` / `REGEX_REPLACE` 必须填写参数；正则按 Java 语义在保存时校验，非法表达式与替换串直接拒绝。
- 掩码是**格式保留**的：手机号、身份证、银行卡、姓名的结果与原文等长，邮箱为「本地部分首字符 + `***` + 完整域名」，可能比原值略短；短于可保留长度时整串遮盖（手机号 ≤7 位、身份证 ≤10 位、银行卡 ≤8 位、姓名 1 个字符）。它只降低目标库里的可读性，不改变字段类型。
- `HASH_SHA256` 输出固定 **64 个字符**的十六进制摘要，目标列长度不足 64 会在写入时报错；它是**确定性**的：相同输入与相同盐值跨行、跨批次得到相同摘要，写入目标后仍可按该列关联。盐值明文保存在项目配置里，只用于区分用途、避免与其它系统同值互撞，**不能防字典攻击**；需要密钥化假名化时应在上游完成。
- 掩码与哈希同样**只改写目标库**。主键、游标或参与行数核对/内容校验的列被改写后，工具无法再用目标值回源定位；相关限制见[已知限制](known-limitations.md)。

## Redis 缓存目标

当项目的「目标类型」选 Redis 时，投影按**项目**配置，不写进 `application.yml`，也不属于 Redis 连接本身——同一个 Redis 目标可以被多个项目共用，每个项目必须有自己的前缀。这些项保存在项目的 `syncConfig.redisProjection` 里：

| 字段 | 默认 | 说明 |
|---|---|---|
| `keyPrefix` | `jync:<项目ID>:` | 所有键的前缀，保存时自动补结尾 `:`；同一 Redis 目标上不同项目不得相同 |
| `valueFormat` | `JSON` | `JSON`：每行一个 JSON 字符串；`HASH`：每行一个 Hash，field = 列名 / 字段映射后的字段名 |
| `fieldNamingStrategy` | `NONE` | 字段命名策略：`NONE` 保持源列名；`SNAKE_TO_CAMEL` 把 `USER_NAME` / `user_name` 转为 `userName`，适合 JavaBean 属性名。只影响值中的字段名，不改变 key |
| `fieldMappings` | 空 | 按源表的显式字段映射：`源表 -> 源列 -> 目标字段`；优先于命名策略。目标字段须为合法 Java 标识符且同一张表内不冲突；`excludedColumns` 仍按源列判断 |
| `ttlSeconds` | `0` | 键过期秒数；`0` = 不过期。用于让孤儿键自然消失 |
| `excludedColumns` | 空 | 不写入 Redis 的列，大小写不敏感；LOB/二进制默认排除 |
| `maxValueBytes` | `1048576` | 单行投影上限（4KB–16MB）；超限行跳过并计数，不截断、不停机 |
| `maxCommandsPerTransaction` | `10000` | 单个 CDC 事务缓冲的管道命令上限，超过先执行一批再继续 |

> Redis 目标只支持日志 CDC：保存时会拒绝 `POLLING` / `FULL_COMPARE`（`error.project.redis.cdcOnly`），结构同步、索引/视图/存储过程同步对 Redis 无意义并强制关闭。字段命名策略或字段映射属于投影契约：修改后需要重建缓存并清理旧前缀，避免 JSON 旧 key / HASH 旧字段残留。键值语义、孤儿键、HASH 布局漂移与集群行为见[已知限制](known-limitations.md) 12 节。

## 常用配置

`application.yml` 中最常用的 `sync.*` 键（完整清单见[用户操作手册](https://jync.qqmu.com/docs/jync-user-guide.pdf)）：

> **2C4G 低配部署建议**：可以流畅运行普通同步/CDC 与页面浏览，但不要直接套用面向大机器的默认并行度。建议 `sync.full-load-parallelism=2`、`sync.max-concurrent-tables=1~2`、`sync.max-pool-size=5`（按连接覆盖时源/目标各 4~6 条）、`sync.full-load-batch-size=2000`；JVM 建议显式设置 `-XX:MaxRAMPercentage=60`（约 2.4GB 堆上限），给页缓存与系统留余量。大表全量时 COPY/BulkCopy 段缓冲、LOB 落盘会占内存和磁盘，先确认数据盘剩余空间；同时运行多个项目的日志 CDC 会叠加各消费线程与连接池，2 核机器建议错开调度或减少同时启用的项目。页面侧对上千张表的项目详情仍会生成较大的 HTML，低配机器上打开会明显慢于普通页。全量 COPY/BulkCopy/LOAD DATA 在 JVM 堆使用超过上限约 87.5% 时会提前提交当前段释放缓冲；堆充足时仍按批次行数和段字节上限切段，不改变正常吞吐。

| 键 | 默认 | 说明 |
|---|---|---|
| `sync.poll-interval` | `2000` | 全局轮询间隔（毫秒） |
| `sync.batch-size` | `500` | 增量轮询的 JDBC 批次行数；新启动的 CDC 消费者在 `sync.cdc.apply-batch-size=0` 时回落到此值（运行中的 CDC 消费者保持启动时上下文） |
| `sync.fetch-size` | `1000` | 增量读取的结果集批量 |
| `sync.full-load-batch-size` | `2000` | 首次全量每批行数 |
| `sync.full-load-parallelism` | `4` | 单表全量并行 worker 数，受连接池约束 |
| `sync.chunk-size` | `100000` | 全量每块行数；`0` 关闭分块 |
| `sync.max-pool-size` | `5` | 每个数据库连接池的全局默认上限；连接编辑页的「连接池大小」可按连接覆盖（留空跟随此值，2–100）。保存连接后该连接的池立即按新值重建，无需重启 |
| `sync.max-concurrent-tables` | `2` | 多表并发装载上限；受连接池与单表并行度约束 |
| `sync.small-table-fast-path-rows` | `50000` | 小表快路径阈值（近似行数）；0 关闭 |
| `sync.small-table-fast-path-max-bytes` | `268435456` | 小表快路径的估算字节上限，与行数条件同时满足才走单流；`0` 不限制字节 |
| `sync.same-instance-chunk-max-rows` | `20000` | 同实例服务端全量单页最大行数，控制单条语句持锁时间；`0` 不限制行数 |
| `sync.same-instance-chunk-target-bytes` | `33554432` | 同实例服务端全量单页最大估算字节数；`0` 不限制字节 |
| PG 族预设 URL | 带 `reWriteBatchedInserts=true` | 批写入折多行 VALUES，PG 族目标全量写入的主要提速项 |
| `sync.row-count-job-timeout-seconds` | `600` | 精确行数后台任务的总预算（源 + 目标共享）；大表可调大 |
| `sync.crypto-password` / `crypto-salt` | 留空自动生成 | 连接密码与告警地址的加密密钥 |
| `sync.mssql-bulk-baseline` | `true` | SQL Server 的 SQLServerBulkCopy 快路径：同步基线（首趟 INSERT 捷径、有主键）与 ETL 的 APPEND 写入（不可续跑、列未裁剪）共用；precision/scale 取自目标列参数元数据，驱动答不上来整体回退批量（绝不发 0/0 截断 DECIMAL）；仅 mssql-jdbc 连接生效。**同步基线的流式大字段不再排除**：按 `sync.mssql-bulk-stream-lob-max-bytes` 物化，超限值落盘后该表余下行走批量；ETL 的 APPEND 写入仍要求无流式 LOB 列 |
| `sync.mysql-load-data-baseline` | `true` | MySQL 族空目标全量的 `LOAD DATA LOCAL INFILE` 快路径：行渲染成本地 TSV，一条语句交给服务端解析；非空目标则在暂存表上使用它，再 `ON DUPLICATE KEY UPDATE` 合并。连接池按驱动族注入 `allowLoadLocalInfile`（Connector/J 系，并同时用 `allowLoadLocalInfileInPath` 限定在 Jync 的 LOB 落盘目录）或 `allowLocalInfile`（MariaDB / OceanBase）驱动属性（URL 里仍被安全过滤拒绝，用户 extraParams 也加不进去），服务端需 `local_infile=ON`；Jync 会按目标每 5 分钟探测一次服务端 `local_infile`，为 `OFF` 时直接走批量 INSERT 并只提示一次（不会每张表先写一份注定被服务端拒绝的 TSV），打开方式：`SET PERSIST local_infile = ON`（需 `SYSTEM_VARIABLES_ADMIN`）或在 `[mysqld]` 配 `local-infile=1` 后重启。二进制列通过 hex 编码 + 用户变量 + `UNHEX` 支持（不再整表回退批量）；带时区的时间列留在批量路径；**流式大字段按 `sync.mysql-load-data-stream-lob-max-bytes` 物化**；任何失败自动回落批量 INSERT。关闭即强制批量 |
| `sync.mysql-load-data-stream-lob-max-bytes` | `8388608` | LOAD DATA 单个流式值最多物化多少字节（TEXT 按字符计）；超过上限的值落盘后该表余下行走批量 INSERT。0 = 流式字段一律不物化（含流式字段的表不进入 LOAD DATA） |
| `sync.mysql-load-data-segment-bytes` | `67108864` | LOAD DATA 段缓冲累计到该字节数就提前提交（除批次行数外的第二道切段条件）；0 = 只按批次行数切段。此前借用 `sync.lob.batch-max-bytes`（默认 16 MB），调小 CDC 事务内存会连带把全量切成小段 |
| `sync.mssql-bulk-stream-lob-max-bytes` | `8388608` | BulkCopy 单个流式值最多物化多少字节（TEXT 按字符计）；超过上限的值落盘后回落到批量 upsert。0 = 流式字段一律不物化（含流式字段的表不进入 BulkCopy） |
| `sync.mssql-bulk-segment-bytes` | `67108864` | BulkCopy 段缓冲累计到该字节数就提前提交（除批次行数外的第二道切段条件）；0 = 只按批次行数切段 |
| `sync.oracle-direct-path-baseline` | `true` | Oracle 首趟 INSERT（同步基线与 ETL 的 APPEND）附加 `APPEND_VALUES` 直接路径提示：绕过缓冲区缓存直写高水位线之上，大表快数倍；提示建议性、不适用的形状自动回落。**直接路径跳过 INSERT 触发器并在提交前持表级排他锁**，目标表带触发器时请关闭；原生 Oracle 与崖山 YashanDB 预置生效（崖山为 Oracle 兼容语义，已在 23.4.7.100 真库验证；达梦同族语义不同，保持批量） |
| `sync.pg-copy-baseline` | `true` | PG 族基线 COPY 快路径开关：原生 PostgreSQL 与 **KingbaseES** 预置可用（金仓驱动同一套 CopyManager API，已在真库验证 NULL/空串、引号、内嵌换行与 DECIMAL 语义；openGauss 实测会丢失 NULL 与空串的区别，HighGo / Vastbase 未验证，均保持批量）。仅首趟 INSERT 捷径、有主键（逐段提交）时生效（无主键表整块单事务，段失败回滚会吞已拷贝段，故保持批量）；非原生 PG 目标带二进制列时同样保持批量。**同步基线的流式大字段不再排除**：渲染 CSV 时逐个物化（可重放值读落盘文件，一次性值直接读源流），单个值超过 `sync.pg-copy-stream-lob-max-bytes` 时落盘并让该表余下行走批量 upsert；ETL 的 APPEND 写入仍要求无流式 LOB 列。COPY 段失败自动回落批量 upsert（逐行错误粒度不丢），**连续失败两次后本轮剩余段直接走批量**，块级重试仍走原生 upsert 吸收重复 |
| `sync.pg-copy-stream-lob-max-bytes` | `8388608` | COPY 单个流式值最多物化多少字节（TEXT 按字符计）；超过上限的值不会为 COPY 整块读进堆内存，而是落盘后回落到批量 upsert。0 = 流式字段一律不物化（等价于旧行为：含流式字段的表走批量） |
| `sync.pg-copy-segment-bytes` | `67108864` | 一个 COPY 段渲染出的 CSV 达到该字节数就提前提交，而不只按批次行数切段；宽行/大字段表据此压低段内存。0 = 只按批次行数切段 |
| `sync.bulk-merge-baseline` | `true` | **非空目标**的全量装载（PostgreSQL / KingbaseES（PG 兼容模式）/ MySQL / Oracle / 达梦 / 崖山 / SQL Server 目标）：先写一张从目标克隆列、无键无索引的暂存表，再用一条集合语句合并进目标——PostgreSQL / KingbaseES 为 COPY + `ON CONFLICT (主键) DO UPDATE`，MySQL 为批量 INSERT + `ON DUPLICATE KEY UPDATE`，Oracle / 达梦 / 崖山 / SQL Server 为批量插入（SQL Server 走 BulkCopy）+ `MERGE`。默认开启（估算行数低于 `bulk-merge-min-rows` 的表仍走批量 upsert）；需要目标账号有 CREATE/DROP 权限，失败自动回落原有批量 upsert（5 分钟负缓存）。PostgreSQL / KingbaseES / Oracle / 达梦 / SQL Server 的非主键唯一约束冲突仍会报错；MySQL 的 `ON DUPLICATE KEY` 会命中任意唯一键（与其逐行 upsert 同语义）。项目详情 →「全量加载性能」可按任务覆盖（仅目标为 PG / Kingbase / MySQL / Oracle / 达梦 / 崖山 / SQL Server 时显示；留空跟随此处默认） |
| `sync.jdbc-socket-timeout-ms` | `0` | 连接读超时（0 关闭）。按驱动族换算：MySQL/MariaDB 与 SQL Server 用毫秒，PostgreSQL 及 Kingbase/openGauss/GaussDB/HighGo/Vastbase 用秒（向上取整），Oracle 用 `oracle.jdbc.ReadTimeout`；URL 已显式设置时以 URL 为准 |
| `sync.bulk-segment-rows` | `20000` | COPY / BulkCopy / LOAD DATA 段的最大行数（与 64 MB 字节上限先到者为准）；逐行 upsert 仍用 `full-load-batch-size`。段回落到 upsert 时按 apply 批次再切分，避免 SQL Server 2100 参数上限 |
| `sync.bulk-merge-min-rows` | `1000` | 表估算行数低于该值时维持批量 upsert，不为小表建暂存表；`0` = 不做行数门槛。PG 基准：1 千行 169→52ms（约 3.2×），1 万行 388→167ms（约 2.3×）；其它目标仍可按项目覆盖 |
| `sync.full-load-drop-indexes` | `false` | 首次全量装载期间临时删除目标表（仅 **PostgreSQL / KingbaseES**）的**非唯一、非主键、非排他**二级索引，装载结束后按 `pg_get_indexdef` 返回的原文重建，省去大表基线逐行维护二级索引的开销。唯一索引（含 upsert 匹配的主键）与分区表始终不动，装载期间约束语义不变。需要目标账号是表的属主；删除或重建失败不会让装载失败，重建失败会在 ERROR 日志里给出可直接执行的 `CREATE INDEX` 原文，需要人工补建。只作用于首次全量，后续增量与 full-compare 轮次不触发 |
| `sync.oracle-statement-cache-size` | `200` | Oracle 驱动的隐式 PreparedStatement 缓存条数（每条物理连接），减少轮询/CDC 每轮重新 prepare；表很多（几百张以上）时可调大，内存随条数增长，0 关闭。Oracle 预置连接同时注入 `defaultRowPrefetch=500`（短查询每次取 500 行；显式 setFetchSize 的流式读不受影响） |
| SQL Server 预置 URL | 带 `sendStringParametersAsUnicode=false` | 字符串参数按 varchar 发送，varchar 游标/键列比较不走隐式 nvarchar 转换（避免索引扫描） |
| MySQL 系预置 URL | 带 `rewriteBatchedStatements=true` 与 `cachePrepStmts=true&prepStmtCacheSize=1024&prepStmtCacheSqlLimit=16384` | 批写折多行 VALUES + 客户端语句缓存；跨广域网的源可在 extraParams 加 `compressionAlgorithms=zstd,deflate` 启 wire 压缩（局域网不建议：CPU 换不到带宽） |
| `sync.crypto-suite` | `default` | 存储加密与摘要套件的**默认值**：`default`（AES-256-GCM / SHA-256）或 `gm`（SM4-GCM / SM3）。实际以系统配置 → 安全加固 的「加密套件」为准（保存即生效，无需重启），此处只决定从未在页面切换过时的取值。只影响新写入，存量 `enc:` 值与旧 API 令牌两种套件下都可读，切换无需迁移。连接信息脱敏档位同样在系统配置 → 安全加固 |
| `sync.ai.enabled` | `true` | 置 `false` 则 AI 菜单与接口一并下线；这是部署级硬关，「系统管理 → 系统配置 → AI 辅助」的页面开关置灰且无法覆盖。留空/`true` 时由页面开关决定（默认开） |
| `sync.ai.digest-enabled` | `false` | 每日运维摘要：汇总 24h 项目 / 变更日志 / 告警 / ETL 情况，经 AI 写成摘要后推送到告警 Webhook 或邮件。需要已启用的 AI 提供方与至少一个告警通道；页面无开关 |
| `sync.ai.digest-cron` / `digest-zone` | `0 30 9 * * *` / `Asia/Shanghai` | 摘要的触发时间与时区；容器默认 UTC，配错会按 UTC 发送 |
| `sync.ai.bridge.*` | 全关 | 钉钉/飞书机器人只读问答：钉钉字段 `enabled`、`app-key`、`app-secret`、`allowed-conversations`（留空=拒绝全部）、`rate-limit-per-minute`（默认 6）；飞书嵌套字段 `feishu.enabled`、`app-id`、`app-secret`、`verification-token`、`encrypt-key`、`allowed-conversations`、`rate-limit-per-minute`。页面「系统配置 → AI 聊天机器人（钉钉/飞书）」保存的值优先，未保存过的键回落到这里；所有 Secret/Token/Encrypt Key 加密存储且不随配置包导出。配置步骤与安全门槛见 [AI 运维摘要与钉钉/飞书机器人](ai-ops.md) |
| `app.update-check.enabled` | `true` | 新版本检查；关闭后不发起外网请求。也可在「系统配置 → 更新检查」关闭；此处显式设置时页面开关变为只读。检查来源顺序：GitHub → Gitee → 官网 `release-artifact.json`（官网优先用于一键升级，自带 SHA-256 与大小）；同版本重发比对顺序：GitHub 资产 digest → 官网 `https://jync.qqmu.com/release-artifact.json` 的 SHA-256 → Gitee HEAD 大小；官网清单按版本号匹配、10 分钟缓存，取不到就退回大小比较 |
| `alert.webhook.allow-private` | `false` | 是否允许告警与开放集成（Open API）Webhook 指向本机或内网（回环、10/8、172.16/12、192.168/16、100.64/10、fc00::/7）。默认拒绝，避免把「保存 Webhook」变成对服务端所在内网的探测；要发到内网聊天服务或内网接收方时设为 `true`。两类 Webhook 都在保存时校验、并在每次投递前重新解析地址再校验（防 DNS 重绑定）；云元数据地址（169.254.169.254、100.100.100.200）无论该开关都不允许 |
| `metrics.enabled` | `true` | 性能采样总开关，关闭不影响同步链路 |
| `sync.content-audit-interval-ms` | `900000` | 内容级校验间隔（15 分钟）；`0` 关闭。手工「检查内容」不受此值限制 |
| `sync.content-audit-sample-size` | `50` | 每表抽样行数，范围 2–200 |
| `sync.content-audit-max-rows` | `2000000` | 源行数估计超过此值的表跳过内容校验；`0` 不设上限 |
| `sync.content-audit-max-tables-per-cycle` | `1` | 每个同步周期最多校验的表数；`0` 不限制 |
| `sync.content-audit-timeout-seconds` | `60` | 单次内容校验查询的语句超时（秒） |
| `sync.misfire-catchup-hours` | `24` | 启动时补跑停机期间错过的 cron 触发的回看窗口（小时），适用于 ETL 任务/批次/工作流与专属迁移；每个对象最多补跑一次，从未运行过的定时任务不补跑，`0` 关闭 |
| `sync.etl.run-timeout-seconds` | `0` | ETL 单次运行的总时长上限（秒）；超时请求取消当前运行，`0` 不设上限 |
| `sync.etl.history-retention-days` | `180` | ETL 任务/批次运行历史保留天数；`0` 不自动清理 |
| `sync.etl.workflow-retention-days` | `180` | ETL 工作流运行历史（含节点运行行）保留天数；`0` 不自动清理，运行中的执行不会被删 |
| `jync.cdc.column-recheck-ms`（JVM 参数 `-D`） | `600000` | 无 DDL 流的 CDC 引擎（PG 逻辑解码 / SQL Server / YStream）对空闲表源元数据的周期复核间隔；到点复核并自动补新增可空列 |
| `jync.sync.shape-reverify-ms`（JVM 参数 `-D`） | `600000` | 轮询模式目标表形状复核 TTL；过期后重比源/目标列并补新增可空列（开启自动补齐时） |
| `sync.etl-pool-size` | `2` | ETL 运行工人并发数（手动/定时任务与工作流节点共用）；产品惯例「同时最多两份拷贝」，目标库吃得消再调大；夹到 1–32 |
| `sync.workflow-coordinators` | `2` | ETL 工作流协调线程数；协调者在其节点占用执行工人期间驻车，所以它限制的是并发活跃 DAG 数而非节点数 |
| `sync.etl.workflow-retry-delay-ms` | `1000` | 工作流节点失败后到下一次重试的间隔（毫秒）；`0` 立即重试，上限 60000。间隔在节点线程内联等待并占用一个执行池工人：默认池 2 线程下两个节点同时以长间隔重试会推迟其它任务启动，长间隔请同时调大 `sync.etl-pool-size` |
| `sync.etl.script-timeout-seconds` | `300` | 工作流脚本节点的语句超时（秒）；`0` 交给驱动。取消工作流会同时调用 `Statement.cancel()` |
| `sync.etl.http-timeout-seconds` | `30` | 工作流 API / HTTP 请求节点的单次请求超时（秒）；`0` 不设请求超时但仍受 60 秒安全等待上限约束；取消工作流会取消进行中的请求 |
| `sync.etl.workflow-stuck-ms` | `1800000` | 运行中的工作流超过该时长仍无节点进展时触发 `WORKFLOW_STUCK` 告警（毫秒）；`0` 关闭。单节点长时间运行也视为无进展，可按需调大 |
| `sync.etl.bulk-batch-size` | `2000` | ETL 的 APPEND 快路径（PG COPY / SQL Server BulkCopy / MySQL LOAD DATA / Apache IoTDB 多行 INSERT）每次提交的行数；不可续跑路径用更大的段换更少的提交、COPY 调用与进度写入。Apache IoTDB 另受每段最多 20,000 个绑定参数的限制，宽表会自动缩短段。`0` 回落到 `sync.batch-size`；夹到 100–20000。其它写入目标不受影响 |
| `sync.migration.history-retention-days` | `180` | 专属迁移运行历史（含逐索引明细）保留天数；`0` 不自动清理 |

> 口令策略、双因素、会话上限、审计哈希链与日志外送等安全项不在这里：它们在「系统配置 → 安全加固」页签，保存在元数据库里、改后即时生效（口令与会话在下次登录/改密时生效）；默认值即旧行为，可用「套用等保三级推荐基线」一键收紧。审计哈希链与日志外送的细节见[安全与数据边界](security-data-boundary.md)。

> 以上四类运行历史的保留天数与工作流重试间隔同时显示在【设置】页（同步默认值卡片），并写入诊断包 `config/sync-settings.json`；排查「运行记录为什么没了」时不必登录主机查看 `application.yml`。

> 内容校验只报告差异，不修复目标。它要求表有主键、走增量策略、首次全量已完成，并默认排除 LOB/JSON/XML 等不可比列；抽样与排除规则见[已知限制](known-limitations.md) 3.7 节。

日志 CDC 相关（不启用 CDC 可忽略）：

| 键 | 默认 | 说明 |
|---|---|---|
| `sync.cdc.server-id-offset` | `612000` | MySQL 假 replica server id 基数，实际 id = 偏移 + 任务 ID |
| `sync.cdc.lock-ttl-ms` | `30000` | CDC 消费者租约时长 |
| `sync.cdc.supervise-interval-ms` | `10000` | 各节点巡检并抢占 CDC 租约的周期 |
| `sync.cdc.connect-timeout-ms` | `10000` | 连接源库的超时时间 |
| `sync.cdc.reconnect-backoff-ms` | `1000` | 断线重连的初始退避 |
| `sync.cdc.reconnect-backoff-max-ms` | `60000` | 断线重连的退避上限 |
| `sync.cdc.jdbc-scoped-connection` | `true` | 直连 JDBC 目标的 CDC 消费者在整个运行期复用**一个**目标连接（每个源事务仍单独提交），不再每事务借还池连接；应用失败会把该连接标记为可疑并在下一事务重新打开，消费者停止时由管理器释放。默认开启：长连接会占用目标池一个席位，且目标端连接空闲超时/故障需由重开逻辑兜底。语句仍按事务准备（驱动缓存生效） |
| `sync.cdc.jdbc-parallel-apply` | `true` | 直连 JDBC 目标的 CDC 按表并行回放（默认开启）：单个源事务/合并批次涉及多表且总行数达到阈值时分给多个目标连接并行写，同一个槽和一个位点不变；同一张表固定同一 worker 保序，小事务/单表事务走单连接，并行失败自动回退顺序重放并冷却。只对之后启动/重启的消费者生效；`update_system_params` 可调 |
| `sync.cdc.jdbc-parallel-apply-workers` | `2` | 并行回放 worker 连接数（1–8）；目标连接池需满足 `pool >= 1 + workers + 余量`；`update_system_params` 可调 |
| `sync.cdc.jdbc-parallel-apply-cooldown-ms` | `60000` | 连续 2 次并行回退后暂停并行回放、改顺序执行的冷却时间；`0` 关闭冷却 |
| `sync.cdc.idle-backoff-max-ms` | `0` | 会话式轮询引擎（PostgreSQL 轮询、SQL Server CDC、YStream）的空闲退避上限：连续空闲轮询按 2× 递增到该值，任何捞到数据的轮次立即回到零等待，失败轮重置阶梯并走重连退避。`0` 关闭（每次空闲仍按项目/引擎的 `idle-poll-ms`）。LogMiner 始终使用同样的阶梯 |
| `sync.cdc.mysql-group-commit` | `true` | MySQL binlog：把多个源事务合并成一次目标提交（默认开启；单目标，fan-out 项目除外）。事务按主键跨事务折叠（后到操作覆盖先到），达到事务数/行数上限或刷写间隔时一次应用并提交；带落盘/一次性 LOB 的事务会先落地已折叠行再立即应用（LOB 文件在事务结束后即释放），组内空事务先提交当前组再推进位点。失败整组回滚、位点不前进，从最后已提交位点重放 |
| `sync.cdc.mysql-group-commit-transactions` | `16` | 一组最多合并的源事务数，达到即提交 |
| `sync.cdc.mysql-group-commit-max-rows` | `20000` | 一组最多行数，达到即提交；`0` 关闭行数上限 |
| `sync.cdc.mysql-group-commit-flush-ms` | `200` | 低流量时定时提交的最大等待时间；消费者停止时也会先提交当前组 |
| `sync.cdc.apply-batch-size` | `2000` | 一个 CDC 事务写目标端时每批行数（所有 CDC 引擎共用；驱动会折成多行 INSERT/upsert）。大事务吞吐主要受它影响，事务缓冲与每批字节预算仍限制内存；`0` 回落到 `sync.batch-size`（仅新启动的 CDC 消费者）。可在性能参数页或 AI 助手热调，对运行中 CDC 的下一批生效 |
| `sync.cdc.max-transaction-rows` / `max-transaction-bytes` | `1000000` / `512 MiB` | 单个源事务的缓冲上限，超限先自动抬升重放（见下），仍超则按非瞬态失败停车；`0` 不限 |
| `sync.cdc.auto-escalate-too-large` | `true` | 超限自动抬升：按观测行数/字节包络提升触发维度，并只在另一维度会成为瓶颈时联动；每笔事务最多两次，不超过 min(配置×4, 堆占比上限)，要求空闲堆覆盖新增缓冲；关闭后超限即停车 |
| `sync.cdc.auto-escalate-max-heap-percent` | `25` | 自动抬升后的单事务缓冲最多占 JVM 最大堆的百分比，范围 10–50；默认 25 为其他 CDC 消费者和应用保留余量，调高前确认堆内存充足 |
| `sync.cdc.prereq-drift-ms` | `600000` | 运行中 CDC 源库前提漂移复查间隔（binlog_format / wal_level / ARCHIVELOG / 补充日志等）；漂移按告警「CDC 前提漂移」通知，0 关闭 |
| `sync.cdc.logminer.batch-size` | `10000` | LogMiner 单批行数 |
| `sync.cdc.logminer.idle-poll-ms` | `1000` | LogMiner 真空闲休眠 |
| `sync.cdc.logminer.missing-lob-policy` | `skip` | 行外 LOB 无法还原时：`skip` 计数继续，`fail` 停车 |
| `sync.cdc.logminer.group-commit` | `true` | 将多个 LogMiner 源事务按主键跨事务折叠（后到覆盖先到）后合并为一次目标提交，位点推进到组内最后一个 COMMIT。默认开启（已在 Oracle 23ai Free 真机验证：6 个插入/更新/删除事务收敛到与逐事务提交相同的最终状态）。失败整组从原 SCN 幂等重放 |
| `sync.cdc.logminer.group-commit-transactions` | `16` | 一组最多合并的源事务数 |
| `sync.cdc.logminer.group-commit-max-rows` | `20000` | 一组最多净行数；`0` 关闭行数上限。开启组提交后，`sync.lob.spill-max-bytes` 按**组**而不是单个源事务计（组会跨事务共用 spill 会话），接近上限时 Jync 会提前提交该组 |
| `sync.cdc.logminer.archive-floor-warn-scns` | `5000000` | Oracle CDC 状态页预警阈值：源端最早连续可用的归档 SCN 距当前位点不超过该值（或位点/未提交事务下界已被下界越过）时显示“接近/已越过归档下界”；`0` 关闭“接近”预警（已越过仍标红）。实际缺失归档仍需恢复或重建基线 |
| `sync.cdc.ystream.group-commit` | `true` | YStream 版的跨事务折叠提交；保存点仍只在单个源事务内生效。已在 YashanDB 23.4.7.100 真机验证（`YStreamGroupCommitIT`） |
| `sync.cdc.ystream.group-commit-transactions` | `16` | 一组最多合并的源事务数 |
| `sync.cdc.ystream.group-commit-max-rows` | `20000` | 一组最多净行数；`0` 关闭行数上限 |
| `sync.cdc.ystream.group-commit-flush-ms` | `1000` | 部分组在流检查点上的最长等待；`0` 表示每个检查点都提交。源库静默时靠它把已提交事务落地 |
| `sync.cdc.pg.plugin` | `auto` | PG 逻辑解码输出插件：`auto`、`test_decoding`、`pgoutput`（原生 PostgreSQL）或 `syslogical_output`（KingbaseES）。`auto` 下已有复制槽保持原插件不自动切换；全新基线在原生 PostgreSQL 上先探测 pgoutput（创建并删除临时 publication、pgoutput 槽并跑一次二进制 peek，同时校验 CREATE 权限与表所有权），不可用时回退 `test_decoding`；金仓优先探测 `syslogical_output`，旧版本不支持则回退 `test_decoding`。pgoutput / syslogical_output 通过 `pg_logical_slot_peek_binary_changes` 读取紧凑的二进制协议消息，需要 publication（Jync 按 `publication-prefix + 项目 ID` 自动创建/更新，且只发布勾选表，复制账号需有 CREATE 权限和表所有权）。金仓 `syslogical_output` 存在同一后端重复 peek 约 9 次后报 `out of relcacheCallbackList slots` 的内核缺陷，Jync 会使用独立非池化源连接并每 6 次 peek 轮换后端。项目详情按源库只显示可选插件；槽在创建时固定插件，切换后必须重建基线 |
| `sync.cdc.pg.publication-prefix` | `jync_pub_` | pgoutput 的每项目 publication 名称前缀 |
| `sync.cdc.pg.batch-size` | `5000` | 拉取模式下 `pg_logical_slot_peek_changes` 单批行数；流式模式下作为分组提交的行变更批大小（BEGIN/COMMIT/RELATION 协议帧不计数） |
| `sync.cdc.pg.group-commit` | `true` | 把一个 peek 批次内解码出的多个源事务合并成**一次目标提交**（默认开启）：繁忙流里大量小事务原本每个都要付一次目标 commit 的 WAL flush/fsync，目标只需要最终状态。本地位点只写批次最后一个 COMMIT 的 LSN，槽仍按批次推进；目标读者看到的是批次最终状态而不是每个源事务的中间状态；失败时整批回滚并从原 `confirmed_flush` 幂等重放。批大小受 `batch-size` 限制，一个目标事务持有的行数与现有 peek 批次一致。基准（2 万行、单行事务，PostgreSQL 目标）：每行一提交 2805 ms → 每 16 行一提交 287 ms（9.8×），每 200 行 79 ms（35×）。流式传输下同样生效（按已处理的变更行数达到 batch-size 或空闲时提交）。项目详情 →「PostgreSQL 高级设置」可按任务覆盖（留空跟随此处默认） |
| `sync.cdc.pg.streaming` | `true` | 用 PostgreSQL 逻辑复制流（`START_REPLICATION`）替代轮询 `pg_logical_slot_peek_changes`（默认开启）：服务端在事务提交后主动推送已解码消息，去掉轮询间隔的延迟和重复 peek 查询。仅 **pgoutput 插件 + 原生 PostgreSQL**（pgjdbc 的 replication API）或 **金仓 `syslogical_output`**（kingbase8 驱动的逻辑复制 API，默认开启，可设 `sync.cdc.pg.kingbase-streaming=false` 强制拉取）生效；openGauss、回退的 `test_decoding` 等会自动使用拉取；驱动或代理不支持 replication 协议时运行中自动降级为拉取并记 INFO 日志，状态面板同步显示降级提示。`plugin: auto`（默认）在原生 PostgreSQL 权限允许时会自动选中 pgoutput，也可显式设为 `plugin: pgoutput`。槽/publication 的创建与缺失检查不变；槽的 `confirmed_flush` 由 standby 反馈推进（目标提交后才确认），停止时关闭流；无消息空闲超过 `streaming-idle-ms` 才结束本轮并重连。目标写入、at-least-once 与幂等重放语义与拉取完全一致。基准（真实 PG 源 + H2 目标，长驻传输线程）：单事务延迟轮询约 480–510 ms、流式约 11 ms；积压吞吐约 4.3k–5.8k → 6.7k–8.0k tx/s（1.4–1.6×）。项目详情 →「PostgreSQL 高级设置」可按任务覆盖（留空跟随此处默认） |
| `sync.cdc.pg.kingbase-streaming` | `true` | 金仓 `syslogical_output` 流式复制开关：使用内置 kingbase8 驱动自带的 `KBReplicationConnection` / `KBReplicationStream` 走 `START_REPLICATION`，推送消息格式与 pgoutput v1 共用同一解析器。已在 KingbaseES V8R6C008B0014、V9R1C001B0025 + kingbase8 9.0.1 驱动验证推送、目标提交后反馈推进 `confirmed_flush_lsn`、断线续传与分区发布；不支持的驱动/内核/代理自动降级为拉取。设 `false` 可强制拉取 |
| `sync.cdc.pg.streaming-idle-ms` | `300000` | 流式周期在没有任何解码消息时的最长等待（默认 5 分钟）：超大事务在提交前由源端完整解码，期间不会推送消息，需留足等待时间避免反复重连；`0` 回退 30 秒。调小只会让完全空闲的流更早结束本轮并重连；自动补列与新表发现由流式循环内周期维护执行，不依赖结束本轮；调大适合超大事务 |
| `sync.cdc.pg.streaming-group-commit-linger-ms` | `0` | 流式 group-commit 最大等待窗口（毫秒）：默认 `0`，驱动缓冲区没有消息时立刻提交已提交组；大于 `0` 时低于 `batch-size` 的已提交组会继续等待最多该毫秒以合并更多小事务，用单笔延迟换吞吐。低延迟优先保持 `0` |
| `sync.cdc.pg.max-rows-per-cycle` | `100000` | 仅轮询模式：一个 drain 周期最多消费的变更行数，余额在下一周期继续；`0` 回退为 `batch-size`。流式模式保持在长连接上推送，由 `streaming-idle-ms` 与墙钟上限兜底，不按消息数重连 |
| `sync.cdc.pg.idle-poll-ms` | `500` | PostgreSQL 逻辑解码真空闲休眠 |
| `sync.cdc.pg.idle-flush-ms` | `30000` | 空闲时把槽推进到 peek 前捕获的 flush LSN，释放低写入源库的 WAL；流式周期完全空闲结束时也会在槽非活跃后做一次非消费 peek 确认、检查预备事务并推进槽（不推进消费位点）；`0` 关闭；仅 PostgreSQL |
| `sync.cdc.pg.wal-retention-warn-bytes` | `4294967296` | 复制槽滞留 WAL 的面板告警阈值（4 GiB） |
| `sync.cdc.pg.slot-lag-warn-bytes` | `10737418240` | 复制槽解码延迟（`pg_current_wal_lsn() - confirmed_flush_lsn`）的面板告警阈值（10 GiB）；`0` 关闭告警但仍显示数值 |
| `sync.cdc.pg.release-disabled-slot-hours` | `0` | 停用的 PG 逻辑 CDC 任务持续多少小时后自动释放源库复制槽并重置基线（下次启动重建）；`0` 关闭自动释放，仍可在任务详情页手动「释放复制槽」 |
| `sync.cdc.pg.orphan-slot-grace-hours` | `24` | 孤儿 PG 复制槽（项目已删除，或已不再使用 PG 逻辑 CDC）连续多久仍为非活跃后才自动清理；仅处理当前数据库，仍在使用 PG 逻辑 CDC 的项目不会自动删槽。`0` = 立即删除 |
| `sync.cdc.pg.orphan-slot-max-drops-per-sweep` | `5` | 单次巡检对同一源库最多自动清理的孤儿槽数量；超过上限会整批拒绝并记录 ERROR 日志，避免误判或元数据恢复异常一次性清空大量复制槽。`<=0` 关闭自动孤儿槽清理 |
| `sync.cluster.enabled` | `false` | 写入本节点的集群登记行并启用心跳（「系统管理 → 集群管理」）；默认关闭，可在页面开启且各节点共享；显式设置时固定页面开关。租约仲裁始终开启，与此项无关 |
| `sync.cluster.heartbeat-ms` | `10000` | 节点心跳间隔；超过三个间隔未更新在「集群」页显示为离线 |
| `sync.cluster.shared-sessions` | `false` | 会话写入元数据库（Spring Session JDBC），多实例无需粘性会话；首次开启自动建表 |
| `sync.cluster.drain-token` | 空 | 回环撤离接口 `POST /api/cluster/drain` 的共享密钥；空值关闭该接口 |
| `sync.cdc.pg.partial-lob-update` | `true` | UPDATE 因未变化的 TOAST 列缺值时：`true` 只更新流里有值的列（仅直连 JDBC 目标），大字段保留目标原值；目标缺行（影响 0 行）按表计入缺列跳过并提示单表重载/全量补齐；`false` 整行跳过并按表计数（INSERT 复用已有 TOAST 值；fan-out / Redis / 直连 Kafka / RocketMQ 目标始终整行跳过） |
| `sync.cdc.mssql.group-commit` | `true` | 把一个 drain 窗口内的多个源事务合并成一次目标提交（默认开启）：按主键跨事务折叠（后到覆盖先到），窗口行数受 `max-rows-per-cycle` 限制；目标读者看到窗口最终状态，失败整窗从原水位重放 |
| `sync.cdc.mssql.max-rows-per-cycle` | `100000` | SQL Server CDC 单周期折叠行数上限，在事务边界停下；`0` 不限 |
| `sync.cdc.mssql.idle-poll-ms` | `1000` | SQL Server CDC 真空闲休眠 |
| `sync.cdc.change-window-ms` | `10000` | CDC 变更日志按表聚合窗口；`0` 关闭 |
| `sync.cdc.lag-warn-seconds` | `120` | 连续三次告警评估中事件延迟超过此值时触发 CDC 消费滞后告警；`0` 关闭该维度 |
| `sync.cdc.position-stall-warn-seconds` | `300` | 最近仍有事件活动、但位点超过此时间未推进时触发告警；空闲源不会触发；`0` 关闭 |
| `sync.cdc.target-table-repair-enabled` | `true` | 回放发现目标表被删时，只重建并重灌这张（这几张）表，位点不动 |
| `sync.cdc.target-table-repair-max-attempts` | `3` | 连续修复仍缺表的上限，达到即停车；任何成功事务都会重置计数 |
| `sync.fanout.transport` | `SPOOL` | 一源多目标默认事件中转：`SPOOL`（本地追加文件，无外部依赖）或 `REDIS`（Redis Stream；项目级可复用已配置的单机 Redis 目标） |
| `sync.fanout.redis-uri` | `redis://127.0.0.1:6379/0` | 兼容旧配置的 Redis 中转回退地址；任务级已选 Redis 目标时优先复用该目标 |
| `sync.fanout.redis-max-len` | `0` | Redis Stream 近似 MAXLEN 裁剪上限；`0` 不裁剪。裁剪按所有活跃目标确认位点推进，慢目标未确认时不裁剪 |
| `sync.fanout.max-targets` | `20` | 一源多目标项目允许的目标总数（含主目标，2–100）；`update_system_params` 可调，对新保存/修改的目标列表生效 |

> 连接密码、AI 密钥、告警 Webhook 地址与告警邮件的 SMTP 密码以 AES-256 加密存储，`enc:` 前缀防止重复加密；密钥留空时首启自动生成并写入 `data/<库名>.key`。

## 元数据库迁移

Jync 的元数据（连接、同步任务、ETL 任务 / 批次 / 工作流、专属迁移、用户、系统设置）默认存在内置 H2 文件里。要换到 MySQL / PostgreSQL / Oracle / 达梦 DM8 / 崖山 YashanDB / 人大金仓 KingbaseES / GaussDB（含 openGauss），只改 `SPRING_DATASOURCE_*` 是不够的：新库是空的，而且新部署通常有自己的一套 `sync.crypto-*` 密钥——旧库里的 `enc:` 密文在新密钥下全部解不开。**导出配置包就是补上这一步。**

GaussDB 商业版没有内置驱动：把 `gaussdbjdbc.jar` 放到服务器，设置 `SYNC_METADATA_DRIVER_JAR=/path/gaussdbjdbc.jar`，必要时再设置 `SYNC_METADATA_DRIVER_CLASS`；达梦、openGauss、崖山（`jdbc:yasdb:`）与金仓（`jdbc:kingbase8:`）使用随包驱动，方言按 URL 前缀自动选定（崖山用 Oracle 兼容的 `JyncYasDialect`，金仓用 PostgreSQL 方言；金仓实例需以 PG 兼容模式初始化）。达梦/GaussDB/崖山/金仓元数据库暂不支持共享会话（保持默认内存会话）。

流程：

1. 旧实例进入「系统管理 → 系统配置 → 配置包」，输入口令导出。包用 AES-256-GCM 加密，口令至少 8 位；勾选「包含同步进度与游标」可把断点一起带走。
2. 停旧实例，把新库的连接写到环境变量：

   ```bash
   SPRING_DATASOURCE_URL=jdbc:postgresql://db:5432/jync
   SPRING_DATASOURCE_USERNAME=jync
   SPRING_DATASOURCE_PASSWORD=...
   SPRING_DATASOURCE_DRIVER_CLASS_NAME=org.postgresql.Driver
   # 强烈建议显式指定；不设则落到发行包的公开默认密钥
   SYNC_CRYPTO_PASSWORD=...
   # salt 必须是偶数位十六进制字符串
   SYNC_CRYPTO_SALT=0123456789abcdef
   ```

3. 启动新实例。`ddl-auto: update` 会自动建出全部元数据表。
4. 在「系统配置 → 配置包」导入刚才的包。导入成功后连接池、健康检查缓存和调度器会就地重新装载，**不需要再重启**。

几条硬性规则：

- **目标库必须是空的**：`database_config`、`redis_target`、`migration_connection`、`project`、`etl_*`（含 `etl_workflow*`）、`migration_task` 等配置/状态表必须 0 行。`app_user`、`alert_config`、`oa_auth_config`、`system_setting` 例外：用户按用户名合并（同名保留目标端的口令哈希与角色），单例与设置按覆盖/upsert 处理。导入后必须至少还有一个管理员，否则整次导入回滚。
- **密钥随包走**：包内 `meta.json` 携带导出端的 `sync.crypto-*`（外面还有口令加密），导入时先用它解开 `enc:`，再用新部署的密钥重新加密。所以包里带着旧密钥——导入完成后请销毁包文件。
- **强制 HTTPS 的例外**：包里的 `security.require-https=true` 只在导入请求本身是 HTTPS 时保留；明文导入会写成 `false` 并在页面提示，否则新实例导入完就把管理员自己锁在 403 里。
- **不迁移的内容**：变更日志、审计、性能采样、ETL/迁移运行历史、`sync_task` 租约行都不进包，新库从零开始记。TLS 证书与口令存在数据目录（`data/tls`）而不是元数据库，同样不进包；换实例后在「系统配置」重新上传（或填服务器路径——证书文件本来就在挂载点上，只需重存一次地址）并重启，或直接用配置文件模式（`app.tls.keystore-path` / `app.tls.pem-cert-path`）指向挂载的证书。
- **迁移时机**：`chunk_checkpoint`（分块全量的表内断点）也不进包。键表在迁移后重跑一遍是幂等的；但**无主键表**如果在全量装载进行中迁移、目标表又已经写入了部分行，新实例没有断点标记，会把「目标非空」当作「别人填过」，回退到流式全量并按行插入，可能产生重复行。请尽量在全量装载结束后再迁移，或在迁移后核对无主键表的行数。
- **源库残留与名称冲突**：PostgreSQL 逻辑复制槽名为 `sync.cdc.pg.slot-prefix` + project id，崖山 YStream 服务名为 `JYNC_<project id>_<随机后缀>`。导入后 id 会重新分配，位点在换名后的资源上无法续接；导入时**基线完成标记不会被恢复**，首次启动会重新做一次全量加载。PG 槽名只含 project id，因此存在**名称冲突**：新 id 可能恰好等于旧实例上另一个项目的 id，新任务首次启动就会接到那个仍在运行的旧槽上。迁移前请先停掉旧实例的 CDC，或修改 `sync.cdc.pg.slot-prefix` 使名称不可能重叠；YStream 名带随机后缀，冲突概率低，但旧服务同样需要清理。确认不再使用后，请在源库手工清理旧槽（`SELECT pg_drop_replication_slot('<旧槽名>')`）和旧 YStream 服务，否则源库会持续保留 WAL/日志。
- **上限**：单包 ≤ 20 MB，解压后 ≤ 40 MB；超限时导出直接拒绝，请先清理变更日志或不要勾选状态。

## HTTPS 与等保部署

连接密码、AI Key 在**落盘时**加密，但浏览器到 Jync 之间默认是明文 HTTP：登录口令、数据源密码、AI Key 都会出现在请求体里，等保测评与渗透测试会直接判为传输安全不合格。有两种让这一段链路加密的方式，二选一：

| 方式 | 证书在哪 | 适用 |
|---|---|---|
| 反向代理终止 TLS（推荐） | Nginx / 网关 / 云负载均衡 | 对外服务、多实例、已有统一的证书管理 |
| 应用内 TLS | 上传到「系统管理 → 系统配置」页 | 单实例内网、容器直连、不方便再加一层代理 |

### 反向代理终止 TLS（推荐）

Jync 只监听本机 8080，明文只存在于代理到 Jync 的回环/内网这一段。

| 键 | 默认 | 说明 |
|---|---|---|
| `app.security.trusted-proxies` | 空 | 可信代理地址（逗号分隔，支持 IPv4 / IPv6 / CIDR）；只有来自这些对端的 `X-Forwarded-Proto` 才会被采信，其余请求一律按直连处理 |
| `app.security.require-https` | `false` | 强制 HTTPS：判定为非 TLS 的请求直接返回 403。两个例外——不带 Cookie 的 `GET /login`（容器健康探针），以及**尚无可用 HTTPS 端点时**的回环地址（证书坏掉时的应急通道）；应用内证书已在提供服务时回环同样按规则跳转或拒绝，登录 POST 永远不放行 |

部署步骤：

1. 反向代理终止 TLS，并向下游传 `Host`、`X-Forwarded-For`、`X-Forwarded-Proto`。
2. 把代理地址写进 `app.security.trusted-proxies`，否则代理转发来的请求会被当成明文直连。
3. 打开 `app.security.require-https`，并把会话 Cookie 设为 `Secure`：`JYN_COOKIE_SECURE=true`。
4. 打开「配置管理 → 系统信息」，确认「连接加密」一行显示 **HTTPS 已加密**；显示 **HTTP 明文** 说明代理头没传到或 `trusted-proxies` 没配对。

Nginx 参考配置：

```nginx
server {
    listen 80;
    server_name jync.example.com;
    return 301 https://$host$request_uri;
}

server {
    listen 443 ssl;
    server_name jync.example.com;

    ssl_certificate     /etc/nginx/certs/jync.crt;
    ssl_certificate_key /etc/nginx/certs/jync.key;
    ssl_protocols       TLSv1.2 TLSv1.3;
    ssl_ciphers         HIGH:!aNULL:!MD5;

    # 诊断包、批量导入等表单提交
    client_max_body_size 16m;

    location / {
        proxy_pass         http://127.0.0.1:8080;
        proxy_set_header   Host              $host;
        proxy_set_header   X-Real-IP         $remote_addr;
        proxy_set_header   X-Forwarded-For   $proxy_add_x_forwarded_for;
        proxy_set_header   X-Forwarded-Proto $scheme;
        proxy_read_timeout 300s;
    }
}
```

对应环境变量（Docker / K8s）：

```bash
JYN_TRUSTED_PROXIES=127.0.0.1,10.0.0.0/8
JYN_REQUIRE_HTTPS=true
JYN_COOKIE_SECURE=true
```

### 应用内 TLS：上传证书或由配置文件指定

不需要反向代理，Jync 自己监听 HTTPS 端口（建议 8443，可与 HTTP 并存）：

1. 准备密钥库。**私钥口令必须与库口令相同**——页面只接受一个口令，两者不同时会以「无法打开密钥库」拒绝：

   ```bash
   # 自签仅供测试；生产换成 CA 签发的证书，并保证 CN / SAN 与访问域名一致
   openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
       -keyout jync.key -out jync.crt -subj "/CN=jync.example.com"
   openssl pkcs12 -export -in jync.crt -inkey jync.key \
       -out jync.p12 -name jync -passout pass:changeit
   ```

   已有的 JKS 可以直接上传 `.jks`，也可以转成 PKCS#12：

   ```bash
   keytool -importkeystore -srckeystore old.jks -srcstoretype JKS \
       -destkeystore jync.p12 -deststoretype PKCS12
   ```

   **也可以不打包**：页面的 PEM 上传方式直接接收 nginx 常用的材料——证书链和私钥可以是两个文件，也可以合在同一个文件里（HAProxy 风格），不需要口令。Jync 在内存里用随机生成的口令把它封装成 PKCS#12 再落盘，连接器读取的始终是这份封装后的文件。要求：

   - 证书链按「服务器证书 → 中间证书」顺序排列（certbot 的 `fullchain.pem` 即为该顺序）；
   - 私钥为**无口令**的 PKCS#8（`BEGIN PRIVATE KEY`）或 PKCS#1（`BEGIN RSA PRIVATE KEY`）；带口令的私钥和 `BEGIN EC PRIVATE KEY` 等旧格式会被拒绝，先转换：
     `openssl pkcs8 -topk8 -nocrypt -in key.pem -out key-plain.pem`
   - 私钥与证书合并在同一个文件时，把私钥块追加到证书链后面，私钥文件字段留空即可；私钥单独一个文件时，在该字段选择它。
   - Jync 会验证私钥与叶子证书是否配对，不匹配直接拒绝，不会留到下次启动才失败。

2. 以管理员进入「系统管理 → 系统配置 → TLS 证书」。卡片有两个标签页：「PEM 证书」（默认）填证书链路径和（可选的）私钥路径；「密钥库」填 PKCS#12/JKS 路径并填写口令。每个路径字段都是一个输入框加一个「上传…」按钮：点按钮选择本地文件，Jync 把它暂存到 `data/tls/uploads/` 并把服务端绝对路径自动填进输入框；也可以直接手填服务器上已有的绝对路径（见下一节，证书不必复制进数据目录）。填写 HTTPS 端口，按需勾选「重定向 HTTP」，保存。每个文件上限 5 MB；证书已过期或尚未生效会被直接拒绝。
3. **重启 Jync**。连接器在启动时创建，保存只写文件——页面显示「等待重启生效」，重启后才变成「已生效」。
4. 验证：`https://<主机>:8443/login` 能打开；勾选了重定向时，`http://<主机>:8080/login` 返回 307 并指向 HTTPS。

#### 证书文件从哪来：上传或手填挂载路径

页面保存的永远是**路径**，文件可以在两处：点「上传…」由 Jync 暂存进 `app.tls.directory/uploads/`（默认 `./data/tls/uploads`），或者由运维把证书挂载进容器后直接手填**绝对路径**。后者不需要把证书复制进数据目录，容器删除重建后路径依然有效。

- **上传**：选择文件后，Jync 把内容**原样**写入 `data/tls/uploads/staged-<时间戳>-<随机>-<文件名>`（权限 0600）并把该绝对路径回填到输入框。每次上传都落在新文件里，不会覆盖正在使用的证书——保存因口令错误、私钥不配对或证书过期被拒时，旧文件保持原样。文件名只取最后一段，空名、`.`、`..`、含反斜杠或控制字符会被拒绝。保存成功后只保留仍被引用的暂存文件；未被引用的暂存文件超过 1 小时才会被后续保存清理，避免删掉另一个标签页刚上传、还没保存的文件。
- **密钥库**：填 PKCS#12/JKS 的路径和口令。手填的挂载文件不复制、不改写；边车里记 `source=keystore-path` 和路径，口令仍以 `sync.crypto-*` 加密。格式（PKCS#12 / JKS）按文件内容自动识别，替换成另一种格式也能直接读。
- **PEM**：填证书链路径和（可选的）私钥路径，规则与上传相同（服务器证书在前、无口令 PKCS#8/PKCS#1、私钥与证书配对校验）。Jync 在 `data/tls` 生成一个供连接器启动时读取的派生 PKCS#12（随机口令、权限 0600）。注意**路径模式不改写源文件**：私钥与证书留在路径指向的位置，Jync 只读不复制；用「上传…」暂存的 PEM 私钥则以明文（0600）留在 `data/tls/uploads/`，因为保存下来的就是这个路径。不希望明文私钥进数据目录时，手填数据目录外的绝对路径，或改用下面的配置文件模式。
- 保存时当场验证：相对路径、文件不存在或不可读、口令打不开、私钥不配对、证书过期或未生效都会立即拒绝，不会留到下次启动才失败。单个文件上限 5 MB。
- **续期**：替换路径指向的文件并**重启 Jync**，页面无需操作。Jync 每次启动按当前文件内容重新计算摘要，所以原地替换不会再报「密钥库已变更」；PEM 源文件变化时派生 PKCS#12 会自动重建。
- **删除**只清理 `data/tls` 里的边车、暂存的上传文件和派生的 `keystore-*` 文件，绝不删除挂载进来的证书。
- **优先级**：`app.tls.*` / `JYN_TLS_*` 最高，配置了路径时页面只读；否则以页面上最后一次保存的路径为准。

#### 配置文件模式：路径写在配置里，容器重建不丢

页面上传把证书暂存进 `app.tls.directory`（默认 `./data/tls`）。容器被删除重建、又没有挂载该目录时，暂存的文件会一起丢失，下次启动就没有 HTTPS 了。希望仍在页面里管理，就用上一节的上传或手填挂载路径方式；想让部署配置完全接管（页面只读），则把证书路径写进配置或环境变量：文件由运维挂载，Jync 每次启动直接读取。

```yaml
app:
  tls:
    # 二选一：密钥库，或 PEM 证书对
    keystore-path: /etc/jync/tls/jync.p12
    keystore-password: changeit
    # pem-cert-path: /etc/jync/tls/fullchain.pem
    # pem-key-path:  /etc/jync/tls/privkey.pem
    https-port: 8443
    redirect-http: true
```

环境变量写法：`JYN_TLS_KEYSTORE_PATH`、`JYN_TLS_KEYSTORE_PASSWORD`、`JYN_TLS_PEM_CERT_PATH`、`JYN_TLS_PEM_KEY_PATH`、`JYN_TLS_HTTPS_PORT`、`JYN_TLS_REDIRECT_HTTP`。规则：

- **密钥库与 PEM 只能配一种**，同时指定、只给 `pem-key-path` 不给 `pem-cert-path`、端口非法都会在启动时报 `error.tls.config*` 并拒绝启动——宁可起不来，也不要悄悄跑在错误证书上。
- 路径可以是绝对路径（容器里挂载的文件），相对路径按启动工作目录解析。文件缺失、口令错误、证书与私钥不匹配同样拒绝启动。
- PEM 模式在启动时于系统临时目录生成一个随机口令的 PKCS#12（`jync-tls-*.p12`，权限 0600、退出时删除），明文私钥不会落盘；PEM 即可组合文件（证书链 + 私钥同一文件），也可分开。
- 一旦配置了路径，**「系统配置」的 TLS 卡片变为只读**：显示文件位置，上传与删除按钮隐藏；改证书要在配置文件里改并重启。`app.tls.enabled=false` 始终优先，配置了路径也不读取。
- 配置文件模式不受 `app.tls.directory` 影响，也不写 `tls.properties` 边车。

证书续期后替换挂载文件并重启即可，页面不需要任何操作。

| 键 / 环境变量 | 默认 | 说明 |
|---|---|---|
| `app.tls.enabled` / `JYN_TLS_ENABLED` | `true` | 设为 `false` 时不读取证书、不添加 HTTPS 连接器。用于证书损坏或端口被占导致启动失败时救回实例 |
| `app.tls.directory` / `JYN_TLS_DIRECTORY` | `./data/tls` | 密钥库与 `tls.properties` 边车的目录；口令在边车里用 `sync.crypto-*` 加密。**不在配置包里**，备份数据目录时要一起备份 |
| `app.tls.redirect-host` / `JYN_TLS_REDIRECT_HOST` | 空 | HTTP→HTTPS 重定向使用的固定主机名。留空表示使用连接的本机地址（即客户端实际访问的 IP；非法值返回 400）。按域名访问（尤其是 NAT 之后）时必须显式设置，否则浏览器会被跳到 IP，证书域名不匹配 |
| `app.tls.keystore-path` / `JYN_TLS_KEYSTORE_PATH` | 空 | 密钥库文件路径（绝对路径即挂载点）。非空即进入配置文件模式：启动时读取该文件，页面只读 |
| `app.tls.keystore-password` / `JYN_TLS_KEYSTORE_PASSWORD` | 空 | 配置密钥库的口令；必须同时打开库和私钥 |
| `app.tls.pem-cert-path` / `JYN_TLS_PEM_CERT_PATH` | 空 | PEM 证书链路径（与 `keystore-path` 二选一），服务器证书在前、私钥可与之同文件 |
| `app.tls.pem-key-path` / `JYN_TLS_PEM_KEY_PATH` | 空 | PEM 私钥路径（无口令 PKCS#8/PKCS#1），可选；不给时从证书文件里找 |
| `app.tls.https-port` / `JYN_TLS_HTTPS_PORT` | `8443` | 配置文件模式下的 HTTPS 端口；页面保存时端口来自表单 |
| `app.tls.redirect-http` / `JYN_TLS_REDIRECT_HTTP` | `true` | 配置文件模式下是否把 HTTP 请求 307 到 HTTPS |

- **续期**：在新文件上重新导出、再次上传、重启生效；页面在到期前 30 天提示。证书过期后运行中的实例仍会继续用它提供服务（浏览器会报证书过期），删除证书也不会让运行中的实例停止 HTTPS——两种情况都要重新上传或重启。
- **默认密钥告警**：`sync.crypto-*` 仍是随包默认值时，页面会警告边车口令受该密钥保护；应先换成部署专用密钥（见上文密钥说明），再上传证书。
- **多实例**：`data/tls` 是实例本地目录。共享同一张证书时让 `JYN_TLS_DIRECTORY` 指向共享卷，并设置 `JYN_TLS_REDIRECT_HOST`（主机名必须显式指定——各节点不会也不能按请求的 `Host` 去拼跳转目标）；手填挂载路径的方式可以给每个副本挂同一份证书、在每个副本的页面各保存一次路径，证书本身不依赖共享卷；最推荐配置文件模式——把同一份证书分别挂载到各副本并在环境变量里指路，页面读取一致。
- **与 `require-https` 的关系**：可以同时开启。已加载证书且上传时勾选了重定向时，**所有**明文请求（包括本机 localhost）一律 307 到 HTTPS；不带 Cookie 的 `GET /login` 健康探针除外。未勾选重定向时由 `require-https` 决定：有证书在跑则回环也返回 403，没有可用证书时回环放行作为应急通道。
- **开启强制 HTTPS 的前提**：页面开关只有在应用内证书已生效、当前访问本身是 HTTPS（反代终止 TLS），两者满足其一时才允许打开。证书尚未重启生效、已过期或根本没有证书时，页面拒绝开启并说明原因——否则没有 HTTPS 入口时，除回环应急通道外的请求都会被 403 锁住。
- **HTTP/2 与 SNI**：内置连接器只提供这张证书，不支持按域名切换证书（多证书 SNI）；需要多个站点证书时用反向代理方式。

常见故障：

| 现象 | 处理 |
|---|---|
| 启动失败，日志有 `ConnectorStartFailedException` / `Address already in use` | HTTPS 端口被占（重复启动的实例，或 HTTP 与 HTTPS 填了同一个端口）。先以 `JYN_TLS_ENABLED=false` 启动，进页面改端口 |
| 启动失败，页面进不去，日志说密钥库不可读 / 摘要不符 / 缺少私钥 | 文件被替换或边车损坏。以 `JYN_TLS_ENABLED=false` 启动一次，在页面上重新上传或删除证书；手填路径的先确认挂载文件仍在保存的路径上且可读，再重新保存一次 |
| 启动失败，日志有 `error.tls.configFileMissing` / `configSourceConflict` / `configInvalid` | 配置文件模式写错了：检查挂载文件是否存在于该路径、是否同时配了密钥库和 PEM、`https-port` 与 `redirect-http` 是否合法。改好后重启；临时救回用 `JYN_TLS_ENABLED=false` |
| PEM 上传被拒绝：私钥受口令保护 / 与证书不匹配 | 用 `openssl pkcs8 -topk8 -nocrypt` 去掉私钥口令；并确认私钥与证书来自同一对密钥 |
| 保存成功但 `https://` 打不开 | 还没重启；或防火墙 / 容器端口映射没放行 HTTPS 端口 |
| 浏览器提示证书不受信任 | 自签证书的正常现象；生产用 CA 签发 |

- **直接暴露 8080、又没上传证书的部署不要打开 `require-https`**：没有代理时所有请求都判定为明文，除了本机回环应急通道全部返回 403。用应用内 TLS 时，勾选重定向后**所有**明文请求（含本机 localhost）都会 307 到 HTTPS，不会再落到 403；本机脚本用 `curl` 验证时要加 `-L`，或直接访问 HTTPS 端口。
- **HTTPS 生效时**响应带 `Strict-Transport-Security: max-age=31536000; includeSubDomains`；HSTS 一旦被浏览器记住，回退到 HTTP 会打不开页面，切换前先确认证书长期可用。
- 所有响应带 `Content-Security-Policy`（仅允许同源资源）、`Referrer-Policy: same-origin`、`Permissions-Policy`（关闭定位/麦克风/摄像头），`X-Frame-Options: DENY` 由 Spring Security 默认提供。
- `require-https` 用 403 而不是重定向：它不知道 HTTPS 端口在哪，也不该拿可伪造的 `Host` 去拼跳转目标。应用内 TLS 的重定向（307）只在证书已加载且上传时勾选后生效，主机名只取连接的本机地址或 `app.tls.redirect-host`，不采信可伪造的 `Host` 与 `X-Forwarded-Host`，非法值返回 400。反向代理部署的 HTTP→HTTPS 301 仍由上面的 Nginx 完成。
- **反向代理不要开启 `server.forward-headers-strategy=framework`** 之类的全局转发头解析：那会让客户端自带的 `X-Forwarded-For` 改写 `getRemoteAddr()`，绕过登录失败锁定与审计里的真实来源。

### 国密 TLS（TLCP）：由国密网关终止

等保三级 / 密评场景常要求浏览器到服务的链路段使用国密 TLS（TLCP：SM2 证书 + SM3 摘要 + SM4 套件，签名证书与加密证书**双证书**）。Jync **不内置 TLCP**，推荐在部署层由国密网关终止：

- **为什么不内置**：TLCP 不是标准 TLS，OpenJDK 不支持，需要国密 JVM（如龙井 JDK）或国密 JSSE provider，内置的 Tomcat 连接器才会跟着说 TLCP——等于把产品绑死在特定运行时上。网关方案对 Jync 零依赖，且证书与国密策略集中在网关一处管理。
- **部署形态**：国密网关 / 国密 nginx（如 Tongsuo 国密版、Tengine 国密版等）在 443 上终止 TLCP 并持有双证书，向 Jync 用标准 HTTP（回环/内网）或普通 TLS 转发。Jync 侧配置与上面的「反向代理终止 TLS」**完全相同**：

  ```bash
  # 以网关地址为例：网关 → Jync 走明文回环
  JYN_TRUSTED_PROXIES=127.0.0.1          # 换成实际的网关地址 / CIDR
  JYN_REQUIRE_HTTPS=true                 # 判定非 TLS 请求一律 403
  JYN_COOKIE_SECURE=true                 # 会话 Cookie 带 Secure
  ```

  网关必须向下游传 `Host`、`X-Forwarded-For`、`X-Forwarded-Proto: https`——网关是唯一被采信 `X-Forwarded-Proto` 的请求来源（见 `trusted-proxies` 规则）；不传该头时 Jync 会把请求按明文处理，`require-https` 打开后直接 403。
- **验证**：以浏览器经网关访问 `/login`，进「配置管理 → 系统信息」确认「连接加密」显示 **HTTPS 已加密**；网关侧用国密工具（如 Tongsuo 的 `s_client -tlcp`）验证 TLCP 握手与双证书链。
- **Jync 看不到也管不到国密证书**：双证书、套件与证书轮换全部留在网关上；Jync 的「系统配置 → TLS 证书」页保持空置（那里是应用内标准 TLS 的口子，两者不要同时用于同一入口）。
- **存储层加密不受影响**：连接密码、AI Key、告警 Webhook 与 SMTP 口令默认以 **AES-256-GCM / SHA-256** 加密落盘（`sync.crypto-*`，见文首密钥说明）；需要国密时可在「系统配置 → 安全加固 → 加密套件」切到 **SM4-GCM / SM3**（或设 `sync.crypto-suite=gm`），只影响新写入，存量 `enc:` 值与旧 API 令牌在两种套件下都可读，切换无需迁移。是否符合具体密评条款以测评机构判定为准。
- **同样禁止 `forward-headers-strategy=framework`**：与上一条同理，网关转发的请求头由 `trusted-proxies` 白名单控制，不要让框架无条件采信客户端自带的转发头。

## 日志 CDC 前提

六种源库可按任务切换日志 CDC，直接解析源库日志。启动前会逐项探测以下前提：

| 引擎 | 源库前提 | 位点 |
|---|---|---|
| MySQL binlog | 5.7+；`log_bin=ON`、`binlog_format=ROW`、推荐 `binlog_row_image=FULL`（MINIMAL/NOBLOB 仅直连 JDBC 单目标 UPDATE 走部分更新，其余路径缺列跳过）；账号具备 `REPLICATION SLAVE` 与 `REPLICATION CLIENT`；binlog 保留 ≥ 24h | binlog 文件 + 偏移（含 GTID） |
| Oracle LogMiner | 11g+；`ARCHIVELOG` 模式；库级 `SUPPLEMENTAL LOG DATA`；表级 `SUPPLEMENTAL LOG DATA (ALL) COLUMNS`；挖掘权限；归档保留 ≥ 24h | SCN |
| 达梦 LogMiner | DM8；`ARCH_MODE=Y` 归档模式；优先 `RLOG_APPEND_LOGIC=2`（redo 含完整旧镜像）；只能为 1 时直连 JDBC 目标使用部分列更新，扇出/消息队列/Redis 目标仍需 2；如需 CDC 同步 LOB，另设 `LOGMNR_PARSE_LOB=1`、`LOB_MAX_INROW_LEN=8000`（只覆盖 8KB 以内的 LOB）；`V$ARCHIVED_LOG` 可读且 `DBMS_LOGMNR` 可执行；只能挖已归档文件，归档切换周期影响延迟；高水位落后时可在项目开启按需切换（需 `ALTER SYSTEM`；仅当已归档积压追平且 `V$RLOG.FILE_LSN` 高于归档高水位时才会切换，最多每 5 秒一次） | SCN（`MAX(NEXT_CHANGE#)`） |
| PostgreSQL 逻辑解码 | PostgreSQL 11+ 及 PG 系国产内核（openGauss、GaussDB、Kingbase、Highgo、Vastbase、Oscar、RaseSQL、SeaBoxSQL）；`wal_level=logical`；账号具备 `REPLICATION`（openGauss 不要求该属性）；表 `REPLICA IDENTITY` 非 `NOTHING`；openGauss 建议 `enable_slot_log=on` | LSN |
| SQL Server CDC | 2012+；库级 `sp_cdc_enable_db`；SQL Server Agent 运行中；账号在 `cdc_Admin` / `cdc_reader` | LSN |
| 崖山 YStream | YashanDB 23.4+；`ARCHIVELOG` 且连的是主库；账号具备 `CREATE SESSION`、`SELECT ANY TABLE`、`YSTREAM_CAPTURE`、`SELECT ANY DICTIONARY`；**每张选表**执行 `ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`；必须显式选表；每个实例最多 32 个 YStream 服务 | 五元组（`commitScn` / 实例号 / `groupLsn` / `groupOffset` / 行号） |

- **崖山（YashanDB）走 YStream，不走 LogMiner**：23.4.7.100 实测没有 `DBMS_LOGMNR`，它自带的逻辑日志引擎是 YStream（`DBMS_YSTREAM_ADM`），由「YStream 实时日志」策略接入，不建触发器、不改表结构。缺补充日志的表 DML 会**静默不进流**，所以探测与启动都会逐表检查并给出可复制的 ALTER 语句。
- **统一流程**：先记位点 → 分块全量基线 → 长驻线程连续回放。达梦与 Oracle 共用同一套 LogMiner 流水线，只有取位点、可挖文件与调用方式走各自的方言适配层。
- **低空闲延迟**：有数据时本轮捞完立即开下一轮；只有真空闲才休眠（LogMiner / SQL Server 默认 1s、PostgreSQL 500ms，最低 50ms）。MySQL binlog 是服务端推送，不做轮询。
- **只同步部分表时的过滤**：MySQL binlog 为实例级，服务端仍会发送未勾选表的事件，Jync 在反序列化阶段直接跳过（不解码行值）；PostgreSQL / 金仓使用 `pgoutput` / `syslogical_output` 时通过 publication 只发布勾选表，回退 `test_decoding` 时在解析列值前按表名跳过；Oracle / 达梦 LogMiner 将 `SEG_OWNER` + `TABLE_NAME` 条件下推（最多 7200 张，每 900 张一块；超过 7200 张时会话层提前过滤未选表），并在 SQL 层排除引擎内部表（Oracle `BIN$`/`MLOG$`/`RUPD$`/`MVIEW$_`/`SYS_IOT_`、达梦 `##` 临时表）；SQL Server 只读取勾选表的 capture instance；YStream 服务只捕获勾选表，取消勾选后的残留表由客户端过滤且不影响任务统计。

## 登录、权限与统一认证

| 用户名 | 角色 | 初始密码 | 权限 |
|---|---|---|---|
| `admin` | 管理员 | `123456` | 全部操作 |
| `ops` | 运维 | `123456` | 自己创建的资源可写 |
| `view` | 访客 | `123456` | 只读 |

- **权限规则**：写操作要求管理员，或由本地 `ops` 账号操作自己创建的资源；访客可查看全部页面与数据，但没有写按钮，构造越权请求也会被拒。
- **初始账号**：首次启动写入；用户表非空则跳过，不会重置任何人的密码。
- **忘记密码**：无法找回。停服务后清空元数据库的 `app_user` 表（或只把目标账号的 `password_hash` 改成一个已知密码的 BCrypt 串），重启后会重新种入三个默认账号（密码 `123456`，登录后强制改密）。注意只删除单个账号不会补种——播种只在用户表为空时执行。默认 H2 元数据库可用 H2 Shell 操作：

  ```bash
  java -cp h2-2.3.232.jar org.h2.tools.Shell \
    -url "jdbc:h2:file:./data/jync;MODE=MySQL;AUTO_SERVER=TRUE" \
    -user sa -password "" -sql "DELETE FROM app_user"
  ```

  `data/jync.mv.db` 相对于 Jync 的启动目录；使用外部元数据库（MySQL / PostgreSQL / Oracle / 达梦 / GaussDB）时连对应库执行同样的 SQL。

**统一认证**（管理员 → 配置管理 → 外部认证）支持三种方式，同一时刻只生效一种：

| 方式 | 适用场景 | 部署要求 |
|---|---|---|
| 账号密码 | 门户提供登录 API | Jync 能访问该 API；支持表单或 JSON 请求与字段映射 |
| 网关头 | 网关 / 反向代理已完成登录并注入身份头 | Jync 必须在网关之后；只信任 `app.security.trusted-proxies` 内的直接对端 |
| 票据 | 登录中心签发一次性 ticket | 配置校验地址；只接受 http(s)，不跟随重定向 |

- 外部用户只保留会话，不写入 `app_user`，没有本地密码，也没有改密入口。
- 登录会话默认**空闲 8 小时**超时（`server.servlet.session.timeout`，可用 `JYN_SESSION_TIMEOUT` 覆盖），每次认证请求都会滑动续期；没有 JWT/refresh token，也没有 `remember-me`。浏览器关闭后会话 Cookie 通常也会丢失。
- 管理员也可以在 AI 运维助手中说「把登录会话超时改成 12 小时」，助手只生成确认卡；确认后写入元数据库，最低 30 分钟、最高 30 天。新会话立即生效，已有会话在下一次请求时采用。
- 本地账号默认保留为应急入口 `/login/local`。关闭前必须先启用并配置好外部认证；关闭后 `POST /login` 也会被拒绝。
- **恢复本地登录**：以 `JYN_RESET_LOGIN=true` 启动一次（等价于 `app.login.reset-on-startup: true`），Jync 会重新打开本地登录并保存；登录后修好外部配置，去掉变量并改回 `false` 重启。
- 嵌入 iframe 需要 HTTPS，并同时设置 `JYN_COOKIE_SECURE=true` 与 `JYN_COOKIE_SAME_SITE=None`。

## 高吞吐与日志追平推荐配置

当 CDC 出现日志积压、全量基线耗时较长，或增量轮询窗口较大时，可按连接池容量按引擎调整以下参数（均支持运行时调优，建议逐项观察源/目标 CPU、连接池等待和延迟）：

| 场景 | 推荐配置 |
|---|---|
| 全量/增量大表并行 | `sync.full-load-parallelism: 4`、`sync.max-concurrent-tables: 2`（确保源/目标连接池至少 `1 + 表并发 × 单表并行`）；宽表保持 `adaptive-chunk-size=true`，按 `chunk-target-bytes` 自动缩块 |
| 轮询增量大窗口 | 按目标库开启 `sync.incremental-parallel-min-rows-by-target.<TYPE>`（先 10000 左右，小窗口已自动收敛到最少 2 worker）；配置需要快速合入的批量目标启用 `sync.incremental-bulk-target-types` 或按目标阈值 |
| MySQL binlog 追平 | 保持 `sync.cdc.mysql-group-commit=true`，按事务/行数调整 `group-commit-transactions`、`group-commit-max-rows` 和 `apply-batch-size`；目标连接池有余量时开启并行 apply |
| PostgreSQL/GaussDB 逻辑复制 | 优先 `streaming=true` + `pgoutput`（Kingbase 用 `kingbase-streaming`）；追平大事务时增大 `batch-size`、`max-rows-per-cycle` 和 `apply-batch-size`；小事务多时可设置 `streaming-group-commit-linger-ms` 换取更高提交合并率 |
| Oracle/DM LogMiner | 保持 `group-commit=true`，按事务批大小调整 `batch-size`、`group-commit-transactions`、`group-commit-max-rows`；DM 开启归档自动切换并保证归档目录可读；Oracle 仅在目标无 INSERT 触发器时使用 `oracle-direct-path-baseline` |
| SQL Server CDC | 保持 `group-commit=true`，按追平窗口调整 `max-rows-per-cycle`、`apply-batch-size` 和 `jdbc-parallel-apply-workers`；源库 Agent 与 CDC cleanup 保留时间必须覆盖全量/停机窗口 |
| Yashan YStream | 保持流式服务运行与 `group-commit=true`；大事务追平时按 `group-commit-max-rows` / `group-commit-flush-ms` 平衡延迟与提交合并，连接池需为并行 apply 留余量 |
| 全量目标专有写入 | PG/Kingbase 保持 COPY（优先 binary）；MySQL 保持 `mysql-load-data-baseline`（需 `local_infile=ON`）；SQL Server 保持 `mssql-bulk-baseline`；Oracle/Yashan 使用直接路径提示（目标带 INSERT 触发器时关闭 `oracle-direct-path-baseline`） |

> 吞吐不是越大越好：所有并行度都受连接池和源库/目标库容量约束，`max-pool-size` 不足时优先增加单连接批量/并行 worker 只会增加等待；调整后观察 CDC 的 `jdbc_parallel_apply_fallback_total`、增量路径 fallback 和连接池饱和指标。
