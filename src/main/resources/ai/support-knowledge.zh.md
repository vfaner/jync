# Jync 使用知识

## 作者与联系方式

Jync（捷同）由沐沐开源工坊开发和维护，采用 Apache-2.0 许可。官网：https://jync.qqmu.com。
联系方式：QQ 817094 / 2912167928；微信 qqmu66；QQ 群 426669837；邮箱 817094@qq.com。
「Jync / 捷同」名称、logo 与作者署名不得替换后发行，详见仓库中的 TRADEMARK.md。

## 文档与手册下载

- 官网与在线文档：https://jync.qqmu.com
- 用户操作手册：https://jync.qqmu.com/docs/jync-user-guide.pdf
- 部署与运维手册：https://jync.qqmu.com/docs/jync-ops-guide.pdf
- 产品介绍：https://jync.qqmu.com/docs/jync-overview.pdf
- 部署说明：https://jync.qqmu.com/deploy.html
- 数据库能力地图：https://jync.qqmu.com/database.html
仓库内 docs/configuration.md 是配置、调优与 CDC 前提的权威清单。

## 新建同步任务
- 批量导入/模板的「捕获策略」可以填 `CDC`：导入时按源库族自动解析成唯一的日志 CDC 引擎（MySQL→binlog、Oracle/达梦→LogMiner、PG 系→逻辑解码、SQL Server→CDC、崖山→YStream）；源没有日志引擎时该行报错并建议轮询/全量比对。具体引擎名仍接受（老文件往返），导出写具体引擎名。OpenAPI 建项目同样接受 `CDC`。

在「同步任务 → 实时同步」点「新建任务」，先选源连接和目标连接，保存后在详情页选择表、
设置同步策略并启动。源连接必须是「源」用途，目标连接必须是「目标」用途；目标为 Redis 时
选「Redis 缓存目标」。

## 首页看板

「首页」每 10 秒自动刷新：顶部四张卡是任务数/运行中、ETL 任务/启用数、连接数与同步表数、
24 小时变更数；右侧仪表是主机负载、CPU、内存与磁盘；下方是 24 小时趋势图（同步/ETL 可切换）
与最近活动。项目概览列出每张任务的表数、已同步行数与上次同步时间，点任务名进入详情。
看整体是否健康先看这里，单任务的速度与失败细节看任务详情「性能」与「变更日志」。

- 看板顶部「实时状态 · 更新于 HH:mm:ss」的徽标会随每次 10 秒刷新写上最新更新时间；同步任务卡里「异常任务」以红色数字并列显示。
- 四块资源环（负载 / CPU / 内存 / 磁盘）悬停或键盘聚焦可看已用、可用与使用率；CPU 卡还会列出处理器型号、物理/逻辑核心与系统，点「CPU 占用率 top5」可展开只读进程榜（展开期间暂停刷新）。资源环每 5 秒刷新一次。

## 任务创建进阶

- 表名映射：在任务详情的表选择区可把源表写到不同的目标表名；同一次同步内目标名不能重复，
  也不能与其他源表冲突，运行中不能修改表选择或映射。
- 数据预览：只读抽样查看源或目标的若干行，用于确认表选对、清洗规则生效；不会写目标。
- 克隆：从已有任务复制同步设置，目标库刻意留空，需要另选目标后保存。
- 批量创建：读取一次源库表清单，按估算大小（目录统计，可选精确统计）均衡拆成 1–50 个任务，
  创建后保持停止状态，需逐个确认再启动；每个任务独占自己的连接池，同时启动会成倍加压。

## 实时同步的三种策略

- 全量加载：首轮把每张表的基线搬完，按 chunk 分块、可多 worker 并行，断点记在分块表里。
- 增量轮询（POLLING）：按游标列周期查询「游标 > 上次值 且 ≤ 本次最大值」，只做 upsert，
  因此看不到物理删除；要求游标列单调、时区与精度稳定。
- 日志 CDC：长驻线程连续回放 binlog / LogMiner / WAL / 变更表 / YStream，能捕获
  INSERT、UPDATE、DELETE，延迟最低，但需要日志保留、权限与补充日志。
选择顺序：能开日志就用 CDC；否则有可靠更新时间列用轮询；历史小表可用全表比对
（FULL_COMPARE，默认上限 sync.full-compare-max-rows=20000 行）；都不满足时只做一次全量（NONE）。

## 游标策略详解

自动解析顺序（项目里显式指定游标列时优先用指定值）：
1. TIMESTAMP：列名命中 UPDATE_TIME / UPDATED_AT / UPDT_TM / UPDATE_TM 等且为时间类型，捕获新增与更新，最可靠；复合主键或非数字主键不影响时间列被选中。常见的建表时间缩写 CREATE_TM / CRT_TM 在第三步作为 IDENTITY 使用。
2. ROW_SCN：Oracle 表以 WITH ROWDEPENDENCIES 创建时的 ORA_ROWSCN 伪列，没有字段也能捕获更新，
   但每轮 MAX(ORA_ROWSCN) 是全表扫描。
3. IDENTITY：建表时间列或单列整型主键，只捕获新增，已有行的更新不可见。
4. FULL_COMPARE：每轮重读整表按主键 upsert，正确但昂贵，超过行数上限则拒绝。
5. NONE：找不到安全游标，只做一次全量，并在页面说明原因。
游标本身看不到删除：删除检测是单独的比较步骤，表不超过 sync.full-compare-max-rows
（默认 2 万行）时每轮比较两侧主键并删掉目标多出的行，超过则跳过并写明原因；调大
sync.delete-compare-max-rows 可分页比较（默认 0 关闭，代价是每轮全扫目标、逐键回源）。

## 写入期间暂停目标外键约束

- 「同步选项 → 写入期间暂停目标外键约束」默认开启。MySQL 目标是会话级 `SET FOREIGN_KEY_CHECKS=0/1`；SQL Server 目标是逐表 `ALTER TABLE ... NOCHECK` / `WITH CHECK CHECK CONSTRAINT ALL`，属于持久表状态。
- SQL Server 在关闭前先写标记；数据阶段无论成功失败都在 finally 恢复，恢复失败会作废物理连接，避免带 NOCHECK 回到连接池。进程被杀死时标记留下，启动时及之后每 5 分钟自动恢复（目标连接仍存在且没有其他节点持租约时）；目标连接已删除则只清标记。
- 助手不能修改这个开关。

## 无主键表（keyless）的限制

- 没有主键就没有 upsert：首轮全量按普通 INSERT 写入。目标表非空或无法确认目标为空时，这次全量会被拒绝，避免把整表再插一遍；清空目标表或开启「首次加载前清空目标表」后重试。
- 无主键全量改为**单条流式 SELECT（语句级快照）**，不再做 OFFSET 分页；不会因并发写入移动页码，但**不能断点续传**，中断后整表重来。目标必须确认空表。强烈建议加主键，或用 CDC / 只读窗口迁移。
- 日志 CDC 对无主键表只能基线播种，后续变更无法定位目标行；一源多目标的基线会跳过无主键表；FULL_COMPARE 对无主键表只做一次基线播种。

## 同步进度卡片怎么刷新

- 任务详情「各表同步进度」自动刷新：有全量在跑时约 2 秒一次，任务运行中约 5 秒一次
  （表数超过 200 时为 10 秒）。策略 / 游标列、全量状态、增量状态、上次同步与全量进度
  都会就地更新，不需要刷新页面；页面在后台时暂停，回到前台先补一次。
- 「全量进度」列只在还有未完成的全量时显示：正在装载，或停在中途仍可续传（有检查点）。
  所有行都显示 100% 时整列自动隐藏；Jync 全量完成的表显示绿色 100%，进行中的表显示
  `~百分比`；外部基线行没有 Jync 全量进度，显示「—」且会让该列保留；刚启动、还没写第一个
  检查点时显示「装载中…」。累计同步：全量按实际复制行数计（即使
  目标值没变），后续增量按实际变更计；全量进行中的「上次同步」取最新已提交检查点时间。
- 「策略 / 游标列」显示解析后的策略与游标列；显示「—」表示该表还没有进度记录，或没有
  可用游标（增量状态为 LIMITED）。全量完成后解析出的游标会在下一次自动刷新时出现。
- 游标列的黄色索引提示来自页面加载时对源库的索引探测；新设置或更换游标列后要刷新页面
  才会重新判断，这与同步状态是否自动刷新是两件事。

## 目标库表名 / 字段名大小写

- Jync 创建目标对象时按源端拼写加引号（MySQL 反引号、PostgreSQL / Oracle 双引号、
  SQL Server 方括号），本身不做大写转小写或小写转大写。
- 目标对象最终是什么大小写，由目标库的标识符折叠规则决定：MySQL 的
  lower_case_table_names（初始化时固定，1 / 2 会把表名存成小写）；openGauss / Vastbase
  一类产品的 lower_case_column_names（开启时连引号里的列名也会变小写）及表名相关设置。
  这是数据库自己的行为，Jync 无法按会话覆盖。
- 目标标识符大小写在任务详情「同步选项」的「目标表名/字段名大小写」选择：跟随目标库默认
  （Oracle / 达梦 / 崖山等裸标识符折大写，其他保持源端）、保持源端、全部转大写、全部转小写。
  转换作用于目标表、字段、索引和视图/过程名，不改源库，也不改目标 schema。已有目标对象不会
  自动改名，需重建表/基线；目标库已有仅大小写不同的同名表时会按目录实际表名复用该表（不再另建副本），转换后表名/字段名大小写冲突会阻止同步
  （表名映射冲突在保存时也会拒绝）；视图/过程正文、手工 DDL 任务中无法识别的复杂 DDL 及覆盖语句中的对象名不自动改写
  （常见 ALTER 列增删改/重命名及简单索引名/列清单会按策略改写），跨大小写目标请用转换复审或手写 DDL。ETL 任务以及 Kafka/Redis 事件/缓存目标不读取该设置（表名映射仍生效）。
- 表名仍可用「表名映射」逐表改名（映射后再应用大小写策略）；字段名不支持逐列改名，
  列清洗规则只改值、不改列名。
- 2.4.5 起写 Vastbase 等目标前会读取目标目录里的实际列名并按其拼写生成 SQL，所以目标
  折叠成小写后同步仍能正常写入，只是对象名不是大写。
- 要保留大写（非 Oracle / 达梦目标）：先在目标库关闭对应的折叠参数（通常是初始化或
  重启级设置），再重建这些表并重新同步；已经建好的小写对象不会自动改名。

## 全量到底做了什么
- MySQL 5.7 源的表注释同步（Gitee #IL270F）：Connector/J 对 5.7 服务端不回填 getTables().REMARKS（列注释正常、8.0 正常）；读取器在 REMARKS 为空时回落 information_schema.TABLES.TABLE_COMMENT（按 schema 整批、5 分钟缓存）。用户反馈"表注释有时没同步"先问源端版本与表注释是否为空串。
- **全量默认可多表并发**：`sync.max-concurrent-tables` 默认 2（受连接池、外键波次和源库读压约束），表内 `sync.full-load-parallelism` 默认 4（受连接池约束，仍按主键区间并行）。用户要调整时：先用 system_params 读当前值与表规模，给出建议（一般 2–4 起步、上限 8），并按公式 `sync.max-pool-size ≥ 1 + 并发表数 × 表内并行度 + 1~2 余量` 检查连接池，不够就把池一起调（一次 set 多键或两张确认卡）；经 update_system_params 出确认卡，用户点击后即时生效、无需重启。正确性不受并行影响：CDC 模式每表读前记位点锚点、基线期间变更由 CDC 回放补齐；外键波次仍父先子后；源库与生产共用或 2C4G 低配机器建议调低到并行度 2、表并发 1–2 并错峰。小表（≤ sync.small-table-fast-path-rows，默认 5 万）走单趟快路径，"很多小表"场景配合表级并发收益更明显。

- 全量不是只对比或只取水位：Jync 会按源端当前数据整表读取，并按主键 upsert 到目标，
  同时记录水位；之后的增量只读水位之后的变化。水位是全量的副产物，不是它的全部。
- 目标已有数据时：默认不清空目标表，已有行会被更新、缺失行补齐；目标多出来的行不会
  自动删除，需要开启「同步删除」并让删除比对跑一次（受行数上限约束）。
- 支持「值未变化」守卫的方言会把未变化的行报成 0 行，但源端读取和语句执行仍然发生，
  不要把它当成一次免费的校验。
- 目前没有「只设置水位、不重新拷贝数据」的选项；切换策略后的基线一定会重新读一遍表。

## 切换策略后为什么又全量了

- 日志 CDC（binlog / redo / WAL / 变更表 / YStream）和增量轮询都是「增量」，区别是变更来源：
  CDC 读日志，轮询按游标列查新数据。
- 增量轮询必须有一个游标水位才能只读变化。从日志 CDC 切到增量轮询、或者新建一个轮询任务时，
  进度里没有轮询游标，所以第一轮会先做一次全量来建立水位，之后才按游标增量。这不是数据
  意义上的「首次同步」，而是为新策略重建基线。
- 这次全量按主键 upsert，默认不会清空目标表（除非勾选「首次加载前清空目标表」）：已有行会被
  更新，缺失的行会被补上，通常正好修复切换前发现的数据缺口。
- 基线完成后不会再全量；只有游标被清空或不可用、目标表被重建、或者再次切换策略 / 游标列
  时才会重新全量。
### 从轮询切回日志 CDC

- 切换时 Jync 会停掉消费者、清空轮询游标和旧位点，重建一次基线，再从新锚点回放；不会
  沿用轮询之前的旧位点。
- 切换前确认：
  - 表是基表并且有主键。视图没有行变更事件，无主键表难以定位 UPDATE / DELETE，这两类表
    不适合 CDC（通常也是 binlog 阶段数据缺失的原因），应继续使用轮询。
  - 需要传播删除时先开启「同步删除」：新基线完成后会做一次删除比对，清掉轮询期间源端已
    删除、目标还留着的行；否则这些行不会自动消失。
  - binlog / 归档日志的保留期要长于基线耗时；否则锚点日志被清理，切换后会立即报位点过期。
  - 切换会再全量一次（按主键 upsert，默认不清空目标表），大表安排在低峰期。
- 操作顺序：停任务 → 确认 `binlog_format=ROW`、复制账号权限、日志保留期 → 需要时开启
  同步删除 → 切换策略 → 启动 → 观察 CDC 延迟与两侧行数。

## 实时同步注意事项

- 写入按主键 upsert（at-least-once）：目标要有主键或唯一索引，否则重复批次会插入重复行。
- 全量与增量衔接：先定基线再滚动回放；停机期间的变更由位点或游标在重启后补齐。
- 删除：轮询看不到 DELETE；CDC 能回放，但目标行被手工删掉不会自动补回。
- DDL：默认不会自动改目标表结构；可在任务详情开启「自动补齐新增可空列」（轮询与 CDC 项目都显示）：CDC 引擎在元数据刷新或 DDL 流里补列；轮询模式约每 10 分钟复核一次目标表形状，源端新增的可空列会自动补上（开启结构同步时每轮复核且不限可空列）；PG 逻辑解码 / SQL Server CDC / YStream 对**空闲表**也约每 10 分钟复核一次源元数据并补列，不再必须等行变更（系统属性 `jync.cdc.column-recheck-ms` 可调，默认 600000）。轮询的形状复核间隔用 `jync.sync.shape-reverify-ms` 调整（默认 600000）。真库验收覆盖 PG CDC（含空闲表）、PG 轮询（结构同步关）、MySQL binlog 仅 DDL 三种场景。仅自动补可空、非主键、非自增列；差异里含强制列时整表不补，留待办或人工。自动执行后仍会保留「补齐缺失数据」待办，等待人工回放，不会把缺口直接标成完成。其他 DDL 仍登记待办。缺列时 CDC 会裁剪该列并登记待办。一源多目标暂不自动执行。
- 位点或游标过期（binlog、归档、WAL 被清理）只能重建基线，会重新全量。
- 大事务在内存缓冲，默认上限 100 万行 / 512MiB；超限时默认按观测行数/字节包络自动提升上限并联动另一维度（仅在该维度会成为瓶颈时抬高；最多提升到配置值的 4 倍、不超过堆占比上限，默认 25% 且可通过 auto-escalate-max-heap-percent 调到 10..50，同一事务最多 2 次），仍不足或达到硬上限才按非瞬态失败停车。
- 任务管理器里 Java 内存长期偏高不一定是泄漏：不写 `-Xmx` 时 JVM 默认堆上限是物理内存的 1/4，任务结束后已提交堆不会马上还给系统；Windows 上展开「Windows 命令处理程序」组确认 `java` 进程和 `-Xmx`，建议 `-Xms512m -Xmx2g`，并用 `jcmd <pid> GC.heap_info` 看 `used`/`committed`。全量 COPY/BulkCopy/LOAD DATA 在堆使用超过上限约 87.5% 时会提前提交当前段释放缓冲，堆充足时切段行为不变。
- 改同步策略、游标列或表清单会重新初始化对应表，先评估数据量再改。

## 序列 / 自增值会实时同步吗

- **不会实时同步序列当前值。** 全量和 CDC 同步的是表里的行数据；目标端自增/序列生成器只会在全量装载后按已同步的最大主键校正（PostgreSQL/金仓的 SERIAL/IDENTITY 用 `setval` 推进到 `MAX(id)` 且不会低于目标已有序列值；SQL Server 用 `DBCC CHECKIDENT`；Oracle 系按各自方言校正；MySQL 目标的自增列会随显式主键写入自动跟进）。
- CDC 阶段源端新行的主键值会原样写入目标，但源端后续 `nextval()` 不会推进目标序列，因此源、目标序列的“最后值”可能长期不一致；源端有回滚、删除或预取号时差异更明显。这对只读目标/查询库没有影响。
- 如果目标库也要用同一序列/自增列写入，切换前把目标序列对齐到源端当前值（金仓/PostgreSQL 示例：`SELECT setval(pg_get_serial_sequence('schema.table','id'), <源端最后值>, true);`，或对齐到目标 `MAX(id)` 之后留出足够余量），避免应用写入时主键冲突；不要在同步仍在写目标时把目标序列调到低于已同步最大主键的值。任务详情操作栏提供「对齐序列」按钮（仅 PostgreSQL/金仓源和目标同族时显示）：按任务已选表把所有自增列的序列推进到源端当前值（同时识别 SERIAL/IDENTITY 归属序列与 `DEFAULT nextval(...)` 引用的跨 schema 序列），只会向前不会回退，不修改表数据，可按需在切换写入前手动执行或低频执行；源账号需要读取序列权限，目标账号需要 `setval` 权限，一源多目标只对齐主目标，其他数据库族需按方言手工对齐。
- 金仓 `test_decoding` 会把序列的 `nextval()` 输出成 `table public.xxx_id_seq:` 这类无操作类型行，Jync 会静默忽略（仅 DEBUG），不代表数据丢失或解析失败。

## 全量加载性能调优

四个最常用的参数（application.yml 的 sync.*，改完重启）：
- sync.full-load-batch-size：默认 2000，建议 1000–5000。每批行数，越大提交越少，回滚与内存成本越高。
- sync.full-load-fetch-size：默认 2000，建议 1000–5000。源端结果集批量，大字段表调小。
- sync.full-load-parallelism：默认 4（受连接池约束），建议 1–4。单表并行 worker 数，1→2 收益最大。
- sync.chunk-size：默认 100000，建议 5 万–20 万。每块行数，也是崩溃后最多重读的行数；0 关闭分块。
- PG 族目标（PostgreSQL / openGauss / GaussDB / KingbaseES / RaseSQL / SeaboxSQL / HighGo）预设 URL 自本版起默认带 reWriteBatchedInserts=true，批写入折成多行 VALUES 一次往返，是全量写入的主要提速项；MySQL 族一直自带 rewriteBatchedStatements=true；自定义 URL 需自行添加。
- sync.max-concurrent-tables：默认 2（按外键波次并发、受连接池约束；几十张表可适当调大，低配/共用库建议 1–2）。sync.small-table-fast-path-rows：默认 50000，近似行数不超过阈值且有主键的表跳过采样与逐块 checkpoint、单趟流式读完（重试整表重放）。这两个与 full-load-parallelism 都可在系统配置的性能参数里由 AI 确认卡热调，不必重启。
- MySQL 族空目标全量默认走 `LOAD DATA`（服务端需 `local_infile=ON`，失败自动回落批量）。段大小用 `sync.mysql-load-data-segment-bytes`（默认 64MB，0 表示只按行数），不再跟 CDC 的内存参数联动。
- Oracle 连接会自动注入 `defaultRowPrefetch=500` 和语句缓存（`sync.oracle-statement-cache-size`，默认 200）；表很多时可调大，内存随条数增加。
实测 1000 万行表全量约 24 秒（约 42 万行/秒，开启任务并行）；表宽、索引、网络、目标库写入能力与并发负载都会明显影响结果。
先调并行度，再看批量；延迟创建二级索引通常仍有收益，但幅度以自己环境的吞吐日志为准。

## 吞吐日志怎么看

全量阶段每张表、每个 worker 打一行吞吐日志：
table=orders thread=full-load-orders rows=10000000 changed=10000000 elapsed=24.0s rows/s=416667.0 query=3% read=35% write=52% commit=10% batches=5000 rowsPerBatch=2000
- rows/s 就是这张表的同步速度。
- query%/read% 高：瓶颈在源库 SQL、游标与网络，先查源端。
- write% 高：目标库约束、唯一索引、触发器与大字段写入慢。
- commit% 高：提交太频繁，加大 sync.full-load-batch-size。
日志文件：./logs/jync.log（UTF-8），单文件 10MB、保留 30 天、总量 500MB。

## 同步速度与日志在哪里看

- 任务详情「性能」页：吞吐、延迟与失败曲线，按分钟采样，保留 7 天，可选 1 小时 / 24 小时。
- 任务详情「变更日志」：每轮同步的行数、游标值与成败，失败时看「详情」列。
- 「日志管理 → 系统日志」：应用运行日志，与 ./logs/jync.log 同源。
- 数据库性能页：会话数、QPS、缓存命中、锁等待与延迟，默认每 300 秒采样。
- 增量轮询每轮会打：Synced N row(s) (M changed) for 表 in window (...]。
metrics.enabled=false 只关闭采样，不影响同步链路。

## 调度与轮询间隔

- 全局默认 sync.poll-interval，默认 2000 毫秒；任务详情页可单独填轮询间隔或 Cron，留空继承全局值。
- 轮询间隔实际生效范围 200ms–24h；间隔模式错过的触发直接丢弃，下一轮会看到全部变化。
- 任务启动后立即跑一轮，再按调度运行；运行中的任务需先停止才能改调度。
- 「立即同步」不改变启用状态，从上次成功位置补跑；「停止同步」在下一个已提交批次边界安全退出。
- 日志 CDC 任务没有 Quartz 调度，页面隐藏调度卡片。
- 多实例用内存 Quartz 重建调度，实际执行由数据库租约互斥。

## Cron 表达式写法

Cron：同步任务用 Quartz 语法，6 段或 7 段（含年份）；ETL 与专属迁移用 Spring 6 段（无年份段），保存时 7 段会被拒绝，秒在最前，保存与启动时都会校验；填写后优先于轮询间隔。
- 0/2 * * * * ?　　每 2 秒
- 0 0/5 * * * ?　　每 5 分钟
- 0 30 2 * * ?　　每天 02:30
- 0 0 8 ? * MON-FRI　　工作日 08:00
按服务器时区求值，部署时固定 -Duser.timezone 或容器 TZ；错过的触发会在有空闲线程时补跑一次。
ETL 任务/批次/工作流与专属迁移用 Spring 调度器：停机期间错过的一次 cron 触发会在启动时补跑一次
（回看窗口 `sync.misfire-catchup-hours`，默认 24 小时，0 关闭；从未运行过的定时任务不在启动时补跑，
运行历史里触发方式显示为「停机补跑」；多实例同时启动由执行租约裁决，只会补跑一次）。

## 增量轮询与 CDC 批次参数

- sync.batch-size：默认 500，增量轮询的 JDBC 批次行数。CDC 回放使用 `sync.cdc.apply-batch-size`（默认 2000；设为 0 时新启动的 CDC 消费者回退到 sync.batch-size），二者都在系统设置/AI 可热调的 26 项系统性能参数内；其中 `sync.cdc.apply-batch-size` 修改后对运行中 CDC 消费者的下一批生效，`sync.batch-size` 只影响后续轮询/全量相关批量以及新启动 CDC 消费者的回退值，不要用它调运行中的 CDC。
- sync.fetch-size：默认 1000，增量读取的结果集批量。
- sync.cdc.logminer.batch-size：默认 10000，LogMiner 单批行数。
- Oracle/达梦 LogMiner 慢：查询已按项目 schema（及显式选表，最多 7200 张，每 900 张一块）下推 `SEG_OWNER`/`TABLE_NAME` 过滤，并在 SQL 层排除引擎内部表（Oracle `BIN$`/`MLOG$`/`RUPD$`/`MVIEW$_`/`SYS_IOT_`、达梦 `##` 临时表），超过 7200 张时由会话在读取 `SQL_REDO`/合并续片前跳过未选表，不再把整库/整个 CDB 的无关变更拉到 JVM 再丢弃；`CURRENT_SCN` 未超过位点时不启动 LogMiner 会话（只做轻量查询）。仍慢先查：共享库无关表/PDB（显式选表或直连该 PDB 服务）、超长未提交事务把文件发现下界拉回很早、归档文件过多。LogMiner 单线程解析 redo，源库 CPU 高时任务侧无法绕过；可改轮询（需游标列，不捕获 DELETE）或拆任务。Oracle 无免许可原生逻辑复制替代：GoldenGate/XStream 需 License，Debezium/Flink CDC 底层仍是 LogMiner/XStream。
- 真空闲休眠：LogMiner 与 SQL Server 默认 1000ms，PostgreSQL 500ms，最低 50ms；MySQL binlog 由服务端推送。
- sync.cdc.change-window-ms：默认 10000，CDC 变更日志按表聚合窗口，0 关闭。
- 单个源事务缓冲上限：100 万行 / 512MiB。超限先自动抬升（按观测包络提升触发维度，并在目标包络需要时联动另一维度；最多两次，不超过 min(配置×4, 堆占比上限，默认 25%、可配 10..50)，且要求空闲堆覆盖新增缓冲）并从同一位点重放——事务未提交、位点未推进，重放安全；抬升到硬顶或堆不足才按非瞬态失败停车。`sync.cdc.auto-escalate-too-large`（默认 true）可关闭；重启项目回到配置值。CDC 状态卡显示当前生效上限与抬升次数，AI 的 `cdc_status` 工具同样返回 transactionBuffer（配置值/生效值/抬升次数/开关状态）。
- JDBC 目标按表并行回放：`sync.cdc.jdbc-parallel-apply`（默认 true）与 `sync.cdc.jdbc-parallel-apply-workers`（默认 2，范围 1–8）。单个源事务/合并批次涉及多张表且总行数 ≥64 时分给多个目标连接并行写，仍只保留一个源复制槽和一个位点（不会多槽、不会重复解码 WAL）；同一张表固定同一 worker 保序，小事务/单表事务走单连接；并行失败（连接池不足、外键/触发器约束、锁冲突）自动回退为单连接顺序重放，列清洗规则只执行一次。只对之后启动/重启的 CDC 任务生效；worker 数要与目标连接池余量匹配（池 ≥ 1 + worker 数 + 余量），状态卡显示并行批次、顺序回退次数、最近回退原因，以及目标表写入耗时 Top 5（用于定位热点表）；连续 2 次并行回退后会按 `sync.cdc.jdbc-parallel-apply-cooldown-ms`（默认 60000，0 关闭）暂停并行改为顺序执行，冷却到期后重新尝试。反复回退要检查连接池、外键/触发器和锁。

## 连接池与并行度
- SQL Server 基线 BulkCopy 快路径（`sync.mssql-bulk-baseline`，默认开）与 ETL APPEND 的 PG COPY（不可续跑、无流式 LOB、原生 PG 目标）：门槛与回落语义同 PG 基线 COPY；续跑/UPSERT/OVERWRITE 保持批量。
- PG 基线 COPY 快路径（`sync.pg-copy-baseline`，默认开）：原生 PostgreSQL 与 KingbaseES 目标的基线写入走 COPY 协议而非批量 INSERT（金仓已在真库验证 NULL/空串、引号、内嵌换行与 DECIMAL；openGauss 实测会把空串写成 NULL，HighGo/Vastbase 未验证，三者保持批量）。仅首趟 INSERT 捷径、有主键时启用（无主键表保持批量）；流式 LOB 会在 `sync.pg-copy-stream-lob-max-bytes`（默认 8 MiB）内物化后走 COPY，超限值落盘并回退该段批量写入，ETL APPEND 的 PG COPY 仍排除流式 LOB，段失败回落批量 upsert（逐行错误不丢），连续两次失败后其余段直接走批量，重试走原生 upsert 吸收重复。用户问"PG 基线慢/快"时先确认该开关与目标类型。
- 逐族已启用的驱动级优化：原生 PostgreSQL pgoutput 默认优先且流式传输默认开启；金仓 syslogical_output 默认走流式（`sync.cdc.pg.kingbase-streaming` 默认 true，设 false 强制拉取；openGauss/test_decoding 自动拉取，代理/驱动不支持时自动降级）；Oracle 隐式语句缓存 200；SQL Server `sendStringParametersAsUnicode=false`（varchar 游标列不被隐式 nvarchar 转换拖慢）；MySQL 系批写折行 + 语句缓存；Kafka lz4。其余 PG 兼容产品（openGauss / HighGo / Vastbase）暂不走 COPY，保持批量 INSERT。
- MySQL 系预置 URL 自带 `rewriteBatchedStatements=true`（批写折多行 VALUES）与 `cachePrepStmts=true&prepStmtCacheSize=1024`（客户端语句缓存）；Kafka 目标默认 lz4 压缩 + linger 5ms + 幂等 + acks=all，均可按目标覆盖。**跨广域网的 MySQL 源**可在连接 extraParams 加 `compressionAlgorithms=zstd,deflate` 启 wire 压缩（连接器与服务器自动协商，不支持则回退不压缩）；局域网不必开，CPU 换不到带宽。

- sync.max-pool-size 默认 5，是每个数据库连接池的上限。
- 全量 worker、增量轮询与 CDC 回放共用同一个连接池；并行度总和不要超过池上限，否则互相排队。
- 多个任务共用一个连接时同时跑满会抢占连接，建议错峰，或调大连接池后再调并行度。
- 单表并行对整数首列主键按区间均分，其他主键形状从源库有序键集采样边界；采样不被支持时自动退回顺序流式读取。

## 大字段与索引对写入的影响

- LOB/BLOB/JSON 等大字段会同时拖慢读取与写入，fetch-size 调小，避免整批数据长期占内存。
- 目标表二级索引越多写入越慢；首次全量可先延迟创建二级索引，全量完成后再建。
- 目标表有唯一索引时全量走 upsert 而不是 INSERT，吞吐约降到 INSERT 的 1/2.5。
- 列清洗会强制整列物化，单值超过 sync.lob.force-inline-max-bytes（默认 1MB）会明确报错。

## LOB 流式与临时溢写

- 大文本/二进制不再整块读入堆：不超过 sync.lob.inline-max-bytes（默认 64KB）内联，
  更大的值流式读写；关闭 sync.lob.streaming-enabled 即回到整块读取。
- CDC 事务缓冲中超出的值先落盘到 sync.lob.spill-dir（默认临时目录下 jync-lob），
  按事务边界删除；单事务溢写上限 spill-max-bytes（默认 1GiB），残留超过
  spill-retention-hours（默认 24 小时）的目录在启动时清理。
- 单批累计字节超过 batch-max-bytes（默认 16MiB）先提交；单个值超预算时独占一批。
- 主键、游标与列清洗用到的列必须内联，上限 force-inline-max-bytes（默认 1MB），
  超出会报错并指出表与列。
- PostgreSQL/openGauss 源读取期间保持只读事务，fetch size 才生效，代价是源库 vacuum 被推迟。

## 行数核对与内容校验

- 任务详情「核对行数」默认“快速核对”：读数据库统计信息，标记为估算，不做全表扫描。
  精确核对走后台任务，源/目标共享总预算 `sync.row-count-job-timeout-seconds`（默认 600 秒），
  某一侧超时会单独标记；可停止，停止会 cancel 正在执行的 COUNT(*) 语句。一次精确批量
  最多 50 张表，更多时用快速核对或逐表重新核对。
- **两种内容校验，都不是随机抽样**：
  - 页面预览里的「内容校验」：按主键升序读取源 / 目标的前 N 行（10 / 50 / 100 可选），两侧同一排序逐行比对内容与列数，用于人工抽查；
  - 后台周期内容校验：在已同步范围（游标水位以内）按主键排序，用 `NTILE(N)` 把行等分成 N 桶、取每桶第一行，得到 N 个**均匀覆盖整个主键区间的抽样键**（N 默认 50，2~200 可调），再按这些键从源、目标读整行比较非主键列；主键区间不变时每轮抽到同一批键（确定性），不是随机、也不是只取最早或最新的 N 行。
- 后台校验只报告差异、不修复目标；要求表有主键、走增量策略、首次全量已完成。表无主键、行数估算超过 max-rows、取样会退化为全表扫描、目标缺表/缺列、源不支持窗口函数（如 MySQL 5.7）时跳过并给出原因。
- 与「核对行数」的区别：核对行数比 `COUNT(*)`；内容校验按上面的方式抽键逐行比内容。
- 参数：sync.content-audit-interval-ms（900000）、sample-size（50）、max-rows（2000000）、
  max-tables-per-cycle（1）、timeout-seconds（60）。
- LOB、JSON、XML 等不可比列默认排除。
- openGauss / HANA / Oscar 等无法判断“行是否真的变化”的目标，回放窗口会按目标返回的 affected rows 累计，变更行数可能偏大；需要精确变更数的场景请用 CDC。

## 大字段与漂移比对（LONGTEXT / LONGBLOB）

- 预检里的「这些目标列不参与漂移比对」**不是不支持同步**。LONGTEXT / LONGBLOB、CLOB / BLOB、
  JSON / XML 等大字段在全量加载、轮询增量和 CDC 中都会正常读写；大值按
  `sync.lob.streaming-enabled` / `sync.lob.inline-max-bytes` / spill 配置流式处理。
- 这条提示只表示它们不参与**内容级漂移比对**：数据库对这类类型通常没有可靠的 `=` / `<>`
  比较，Jync 无法安全地逐列判断两侧内容是否相同。
- 受影响的是内容审计、全表比对，以及 upsert 的「行没有变化就不重写」判断；行数核对、
  主键匹配和其他普通列比对不受影响。表里只要存在不可比列，该行回放会退化为重写，
  数据仍然正确。
- 预检文案会按捕获方式区分：CDC 项目明确说明每次变更都会写入目标，不提示更新时间列；
  全表比对说明每轮会重读并写入这些列；只有轮询模式才提示「只改大字段可能检测不到，建议
  配置更新时间列（如 updated_at）」。
- 轮询模式下，如果只改了 LOB 列、游标列没有变化，漂移审计可能发现不了这次更新；要覆盖
  这类更新，请使用 CDC（MySQL binlog、PG 逻辑解码、Oracle/达梦 LogMiner、SQL Server CDC、
  崖山 YStream），或给表增加 `updated_at` 这类会变化的游标列。
- 目前不做 LOB 的逐字节/哈希比对；需要发现只修改大字段的更新时，用 CDC 或增加
  `updated_at` 这类会变化的游标列，不要在回答里承诺已经支持哈希比对。

## 同步可靠性与超时参数

- sync.safety-lag-ms：默认 1000，从时间戳水位回退一点，避免时钟乱序提交的源事务被跳过；实际下界按严格 `>` 读取，因此会多回退 1 秒，避免恰好落在边界上的行被漏掉。
- 数值/自增游标没有安全余量：按已提交的最大值推进，先取号后提交的更小 id 可能落到窗口之外；行数审计能兜底但可能滞后，建议改用时间游标或日志 CDC。
- sync.row-count-audit-interval-ms：默认 60000，定期核对两侧行数；缺口不超过
  row-count-repair-max-rows（默认 1000）时按键补齐，更大则清游标重灌该表。
- sync.max-unindexed-scan-rows：默认 100 万；游标列无索引且超过此规模时停掉 COUNT(*) 探测并
  告警，避免每轮全表扫描。
- 超时：query-timeout-seconds 300（数据面语句）、copy-timeout-seconds 1800（整表复制）、
  metadata-query-timeout-seconds 60、pool-wait-ms 10000（池满退让到下一轮）。
- 停机：shutdown-wait-ms 默认 20000，超时后不再等待并回滚未提交批次。
- 卡住判定 stuck-threshold-ms 默认 30 分钟；租约 lock-ttl-ms 5 分钟，持锁节点宕机后其他节点接管。
- reconcile-interval-ms 默认 30000（30 秒），多实例下定期核对谁该跑哪个任务。

## Oracle CDC 配置

1. 源连接用途选「源」，类型选 Oracle。
2. 填写挖掘账号（minerUsername）和密码。该账号要有 LogMiner 权限，授权语句见「Oracle 挖掘权限」。
3. 源库开启 ARCHIVELOG 和库级 SUPPLEMENTAL LOG DATA；选中的表要开 (ALL) COLUMNS。
4. 保存后到任务详情切到日志 CDC，选表并启动。
5. Oracle 11g 及以上；12c 起按版本检查挖掘权限。
6. CDB 环境在 CDB$ROOT 执行 DBMS_LOGMNR，并保证挖掘账号能读目标 PDB 的归档；归档建议保留 24 小时以上。
7. 行外 LOB 只有占位符：默认 skip（跳过并告警，需要补一次全量）；fail 会在第一条停车。状态面板能看到 skip 计数。

## Oracle 挖掘权限

- 非 CDB：给挖掘账号这些权限：
  `GRANT LOGMINING TO <user>; GRANT SELECT ANY TRANSACTION TO <user>;`
  `GRANT EXECUTE ON SYS.DBMS_LOGMNR TO <user>;`
  再授予 `V$DATABASE`、`V$LOG`、`V$LOGFILE`、`V$ARCHIVED_LOG`、`V$LOGMNR_CONTENTS`、`V$TRANSACTION` 的 `SELECT`。
- CDB：挖掘账号要用 COMMON 用户（`C##` 开头），上面的授权都加 `CONTAINER=ALL`。Jync 用它在 CDB$ROOT 挖掘，PDB 里的数据账号不需要这些权限。
- Oracle 12c 起，`GRANT LOGMINING` 给的是系统权限。就绪检查认它，也认 LOGMINING 角色或 DBA。

## MySQL CDC 前提

- MySQL 5.7+；log_bin=ON、binlog_format=ROW、binlog_row_image=FULL（推荐）。若运行中改成 MINIMAL/NOBLOB，仅直连 JDBC 单目标的 UPDATE 会按位图自动走仅更新差异列的部分更新、DELETE 只取主键；主键变更的部分 UPDATE、缺列 INSERT，以及一源多目标/Redis 投影/Kafka/RocketMQ 目标的缺列 UPDATE（需要完整行事件）都会跳过并计入 missing-LOB 跳过数（需要全量同步补齐），建议仍改回 FULL；MySQL 8.0.20+ 的 binlog_transaction_compression（zstd）已支持。
- 只同步部分表：binlog 是实例级的，未勾选表的事件仍会发送，但 Jync 在反序列化阶段直接跳过（不解码行值、不建行对象）；开启 binlog_transaction_compression=ON 可进一步降低传输量。
- 账号需 REPLICATION SLAVE 与 REPLICATION CLIENT（MariaDB 10.5 起该权限名为 BINLOG MONITOR）。
- 任何 MySQL 线协议内核（MariaDB、TiDB、OceanBase、GBase，或声明为 MySQL 的自定义连接）都能
  通过 MySQL 系列校验，但连接测试必须真的解出一条 binlog 事件才算通过。
- binlog 保留 ≥ 24 小时；位点是 binlog 文件 + 偏移（含 GTID）。云数据库（RDS/Aurora 等）强制 TLS 时，在连接的 extraParams 或自定义 URL 设置 `useSSL=true`（或 `sslMode=REQUIRED/VERIFY_CA/VERIFY_IDENTITY`），Jync 的 binlog 连接会跟随该设置；自定义 JDBC URL 的主机/端口也会被 binlog 连接沿用（不再固定用表单 host/port）；跨故障切换建议源库开启 GTID。RDS/Aurora 的本地 binlog 保留默认可能只有 3 小时或 60 个文件（先到者生效），与 OSS 日志备份保留 7 天不是同一设置，需要单独调大并保证大于全量基线耗时。
- 每个任务用 server_id = sync.cdc.server-id-offset（默认 612000）+ 项目 ID；
  同一源库上不要让两个实例的同一项目 ID 同时消费，否则会互相踢下线。
- MySQL 源默认开启组提交（`sync.cdc.mysql-group-commit=true`，每 16 个事务 / 2 万行 / 200ms 提交一次）；支持串行两阶段 XA（8.0.30+ 的单阶段 XA 提交也支持），跨分支交错/分支准备期间并发写跟踪表/DDL 会以 XA_ORDERING 停车，多事务按主键折叠后一次写入；表过滤在行事件反序列化阶段完成。

## 达梦 CDC 前提

- DM8；ARCH_MODE=Y 归档模式；`RLOG_APPEND_LOGIC=2`（redo 含完整旧镜像，推荐）。若只能为 1：直连 JDBC 目标自动使用部分更新模式（UPDATE 仅写改动列，目标行须已存在，主键变更/行外 LOB 仍跳过计数）；扇出、消息队列、Redis 目标仍需 2。
- 账号可读 V$ARCHIVED_LOG、V$RLOG、V$TRX 并可执行 DBMS_LOGMNR（V$RLOG 用于无归档时的基线起点和按需切换，V$TRX 用于检测开放事务）。
- 只能挖已归档文件（在线 redo 加入 `DBMS_LOGMNR` 报 -4546）。DM8 8.1.2.128 实测归档进程会持续追赶 redo：空闲 20 秒 `V$RLOG.FILE_LSN` 与归档高水位同步前进，新增行无需切换归档即可被挖掘；不要盲目定时执行 SWITCH LOGFILE。
- 症状「达梦源改了一个值，目标一直没更新」：先对比 `MAX(V$RLOG.FILE_LSN)` 与 `MAX(V$ARCHIVED_LOG.NEXT_CHANGE#)`。高水位落后时才考虑切换归档；两者基本相等仍不更新，继续查位点、消费者与权限，不要归因于归档。
- 高水位落后时：在项目详情**只对达梦源显示**的「达梦日志归档」卡开启「有未归档变更时自动切换归档日志」（`SyncConfig.dmSwitchArchiveOnDemand`，不在「CDC 空闲轮询」卡）。Jync 每个挖掘周期仅在已归档积压已追平（`MAX(NEXT_CHANGE#) <= 已应用 SCN`）且 `FILE_LSN` 超过归档高水位时才执行 `ALTER SYSTEM SWITCH LOGFILE`（最多每 5 秒一次）；挖掘账号需 `ALTER SYSTEM` 权限，缺权限只告警一次并继续等待归档。
- 刚开启归档、还没有任何归档文件时：旧版本基线会报「no archived redo yet」；现在基线改用当前在线 redo 的 `MAX(V$RLOG.FILE_LSN)` 作为起点继续全量，CDC 启动后等待归档文件出现（开启按需切换则首个挖掘周期自动切换）。只有连 `V$RLOG.FILE_LSN` 也读不到时才会报错。
- 基线锚点/本轮挖掘上界取归档高水位 MAX(NEXT_CHANGE#)；DM 已应用位点记录提交 CSCN+1（游标 `CSCN >=` 包含文件边界，同时避免重复回放边界事务）。

## PostgreSQL 逻辑解码前提

- PostgreSQL 11+，以及 openGauss、GaussDB、Kingbase、Highgo、Vastbase、Oscar、RaseSQL、
  SeaBoxSQL 等 PG 系内核（声明为 POSTGRES 的自定义连接也走同一系列校验，连接测试会实测复制槽）。
- wal_level=logical；账号需 REPLICATION（openGauss 不要求）；openGauss 建议 enable_slot_log=on。
- 每张表 REPLICA IDENTITY 不能是 NOTHING。
- 孤儿复制槽清理：每小时巡检一次，仅扫描 SOURCE 的 PG 系连接与 `database = current_database()`，只处理 `<slotPrefix><数字项目ID>`；活跃槽跳过，仍在使用 PG 逻辑 CDC 的项目（无论源连接配置）或配置不可读的项目绝不自动删槽。宽限期 `sync.cdc.pg.orphan-slot-grace-hours` 默认 24 小时（0=立即）；单次每源最多自动清理 `sync.cdc.pg.orphan-slot-max-drops-per-sweep` 默认 5 个，超限整批拒绝并记 ERROR（<=0 关闭自动清理）。`sync.cdc.pg.release-disabled-slot-hours` 默认 0（关闭）；停用项目可手动调用释放复制槽接口，项目列表可对槽丢失的 PG PURGED 项目批量重建基线。
- 位点是 LSN；复制槽滞留 WAL 超过 4GiB 会在面板告警。
- 复制槽可能被 PostgreSQL 失效（`wal_status=lost`、`restart_lsn` 为空）：常见于消费者长时间停摆、`max_slot_wal_keep_size` 或磁盘压力、备库提升/恢复。报错 `can no longer get changes from replication slot ... has been invalidated` 表示槽里需要的 WAL 已不可恢复，不能续传；删除旧槽并「重建基线」。新版会在重建时自动删除失效槽，旧版需先手工 `pg_drop_replication_slot('槽名')`。
- 默认每 `sync.cdc.pg.idle-flush-ms`（30 秒，0 关闭）在空 peek 时把槽推进到捕获的 flush LSN；流式周期完全空闲（无消息）结束时也会在槽非活跃后做一次非消费 peek 确认、检查预备事务并推进槽，避免低写入源库的槽无限保留 WAL；槽失效后需重建基线。
- 原生 PostgreSQL 解码插件默认 `sync.cdc.pg.plugin=auto`：已有复制槽保持原插件（升级不切槽），全新基线优先探测并使用内置 `pgoutput`（临时 publication + pgoutput 槽 + 二进制 peek，校验 CREATE 权限和表所有权），不满足时回退 `test_decoding`；切换插件必须重建基线。
- 只同步部分表：`pgoutput` 与金仓 `syslogical_output` 通过 publication 只发布勾选表，由服务端过滤；回退 `test_decoding` 时服务端会解码整库，Jync 在解析列值前按表名跳过未选表。优先给复制账号 publication 权限以使用服务端过滤。
- `sync.cdc.pg.streaming` 默认开启：pgoutput + 原生 PostgreSQL 走 `START_REPLICATION` 推送；金仓 syslogical_output 默认使用 kingbase8 驱动逻辑复制 API 走流式（V8R6C008B0014 / V9R1C001B0025 + 9.0.1 驱动已验证推送、反馈推进 confirmed_flush、断线续传与分区发布），设 `sync.cdc.pg.kingbase-streaming=false` 可强制拉取，openGauss 与 test_decoding 回退自动保持拉取；代理/驱动不支持 replication 协议（如 PgBouncer 启动参数拒绝、pg_hba 拒绝、max_wal_senders 满）时本次运行自动降级为拉取并在状态面板提示。流式空闲上限由 `sync.cdc.pg.streaming-idle-ms`（默认 5 分钟）控制，兼容超大事务提交前源端解码期间无消息推送；自动补列/自动同步新表检查在流式循环内周期执行。
- 各产品的数据库内置对象（系统 schema/数据库内的表、视图、存储过程/函数，以及扩展对象、Oracle 回收站/物化视图日志内部表、DM `##` 内部临时表和系统生成过程、MySQL 系内部库、ClickHouse/Doris/Impala/Kingbase/openGauss/DB2/HANA/SQL Server 系统对象等）在对象列表中自动过滤；PG 系扩展对象通过 `pg_depend` 归属识别；旧配置里若已勾选这些对象，也会在读取与同步阶段被跳过并标记为不可读，不会进入结构同步/基线，也不会触发 DROP。
- 人大金仓 KingbaseES 自带二进制输出插件 `syslogical_output`（协议等价 pgoutput v1，支持 publication 与 `pg_logical_slot_peek_binary_changes`）。源库为金仓时捕获策略卡显示为「人大金仓逻辑 CDC」，但底层仍复用 PG 逻辑解码引擎；解码插件可选 test_decoding 或 syslogical_output，跟随默认时首次建槽优先探测 syslogical_output，不支持/旧版本回退 test_decoding，已有复制槽保持原插件不会自动切换（切换需重建基线）。金仓默认经 kingbase8 驱动的 `KBReplicationConnection` 走 START_REPLICATION 流式，设 `sync.cdc.pg.kingbase-streaming=false` 可强制拉取，不支持时自动降级为拉取；CDC 自检也会按金仓自己的插件验证。金仓与 PG 13 以下不能把分区父表直接加入 publication 时，Jync 自动展开为叶子分区并映射回父表；金仓 syslogical_output 槽需在 publication 创建之后再建槽。金仓 syslogical_output 存在内核缺陷：同一后端连接重复调用 peek 约 9 次会报 `out of relcacheCallbackList slots`；Jync 对金仓 syslogical 使用独立非池化源连接，每 6 次 peek 自动换新后端，避免周期性断开。
- 大字段（TOAST，通常 >2KB 的 text/bytea/json）在 UPDATE 未变化时，test_decoding 只输出 `unchanged-toast-datum` 占位，逻辑流里没有真实值。Jync 默认（`sync.cdc.pg.partial-lob-update=true`）对直连 JDBC 目标执行「部分列更新」：只写流里有值的列，未变化的大字段保留目标原值；目标没有这一行（UPDATE 影响 0 行）时无法补值，按表计入面板「缺列跳过的变更」和「缺列跳过的表（次数）」，也计入「跳过不支持事件」总数（两个数字不要相加）。INSERT 复用已有 TOAST 值、主键发生变更、fan-out / Redis / 直连 Kafka / RocketMQ 目标仍整行跳过并计数；关闭该开关可回到整行跳过。计数从本次 CDC 消费启动开始累计；缺口用单表重载或全量补齐，经常出现可把大字段拆到附表，或该表改用轮询 / 定时全量。

- `APPLY_STRIKE_OUT` 伴随 `duplicate key value violates unique constraint`：Jync 按主键 upsert，主键之外的唯一约束/唯一索引冲突不会被吸收；先核对源/目标唯一索引定义（PostgreSQL/金仓重点看部分唯一索引的 `WHERE` 谓词是否一致），再查目标是否有主键不同的重复行或源端发生过主键更新（key-move 可能先 upsert 新键再删旧键）。对齐索引或清理冲突行后重试/重建基线；这不是逻辑解码插件问题。

## SQL Server CDC 前提

- SQL Server 2012+；库级执行 sp_cdc_enable_db，并逐表执行 sp_cdc_enable_table（消费者会一直
  轮询，直到捕获实例出现；只开库级不会捕获任何行）。
- SQL Server Agent 必须运行（捕获作业归它管）；Azure SQL Database 没有 Agent，不支持本模式。
- 账号加入 cdc_Admin / cdc_reader；缺少 VIEW SERVER STATE 时连接自检只能给警告，不阻断。
- 位点是 LSN；真空闲时默认每 1 秒轮询一次。
- 捕获实例创建后新增的列不在 `@captured_column_list` 里。Jync 发现变更表缺少非主键列时，仅直连 JDBC 单目标的 UPDATE after-image 自动走仅更新差异列的部分更新，DELETE/更新前镜像只读主键；缺列 INSERT 及一源多目标/Redis 投影/Kafka/RocketMQ 目标的缺列 UPDATE 会跳过并计入 missing-LOB 跳过数，同时提示重建捕获实例并用全量同步补齐；只有缺少主键列时才按 schema drift 停车，绝不静默把缺失列写成 NULL。源表计算列（computed column）在 SQL Server 变更表里虽然有列，但 CDC 写入的值始终为 NULL（持久化计算列也一样）；Jync 会从 CDC 绑定中排除它，避免用 NULL 覆盖目标（目标为计算列时由目标计算；目标为普通列时 UPDATE 保留原值、INSERT 不回填计算值）。
- 只读取勾选表的 capture instance，其他表的捕获实例不会扫描；其他表若被自行开启 CDC 仍会占用 SQL Server 捕获作业资源。

## 崖山 YStream 前提

- YashanDB 23.4+；ARCHIVELOG 且连接主库；走 YStream，不走 LogMiner。
- 账号需 CREATE SESSION、SELECT ANY TABLE、YSTREAM_CAPTURE、SELECT ANY DICTIONARY。
- 每张选中的表执行 ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS；缺补充日志的 DML 会静默不进流
  （DBA_LOG_GROUPS 里没有类型为 ALL 的组就是没开）。新建的表尤其容易漏，加组后同一条插入立刻可见。
- 必须显式选表；每个实例最多 32 个 YStream 服务。
- 位点是五元组（commitScn / instanceId / groupLsn / groupOffset / batchRowId）。Jync 自己存的
  位点是权威：服务端 checkpoint 只反映它最近一次周期落盘，不能用来决定从哪继续。
- 回滚到 savepoint 的行不会出现在流里（服务端解析 redo 时已过滤，23.4.7 实测不发 savepoint 事件）；
  带 chunked LOB 的行无法拼装，会让任务进入停车状态，需排除该表或改用轮询。
- 服务只对勾选表 `ADD_TABLES` 捕获；取消勾选后残留表由客户端过滤，未选表的 DML/CHUNK/DDL 事件不会阻塞任务，也不更新延迟/活动统计。

## CDC 位点、租约与多实例

- 目标库进程级故障（Connection refused / Communications link failure）不累计 APPLY_STRIKE_OUT：按退避重试、任务显示异常并带最近错误，目标库恢复后自动续跑；数据库或连接池把连接/语句关掉（No operations allowed after statement closed、wait_timeout、池回收）同样按断连重连，不因“语句已关闭”停摆。死锁 / 盘满 / 值被拒等确定性写入失败仍连续 5 次停摆待人工。多任务同时异常 + refused 请先查目标库宿主（OOM / 重启 / 盘满 / 防火墙）。

- 统一流程：先记位点 → 分块全量基线 → 长驻线程连续回放。
- 多实例用数据库租约互斥；持锁节点宕机后，其他节点通常在 60 秒内接管。
- 位点过期（归档或 binlog 已被清理）需要重建基线。
- 目标表被删时默认只重建并重灌这张表，位点不动；连续修复超过 3 次会停车。
- 源库执行 DDL 导致目标缺列时，流内裁剪并登记待办，任务不停摆。
- `Error retrieving record: Can not read response from server... before connection was unexpectedly lost`：来自 MySQL Connector/J 的流式查询读取，不是 binlog 解码；通常是源端连接被 `KILL`/重启、网络或代理超时，或目标写入太慢超过源库 `net_write_timeout`。先看 MySQL 错误日志/`Aborted_clients`，调大 `net_write_timeout`、代理空闲超时，或降低批量/并行度；替换 jar 只有在旧进程仍在查询时才会直接触发。全量分块与单流全量都会在断连时换新连接重试：有主键的分块保留已提交部分，无主键单流会从整表重来；无主键大表建议加主键或改用可切片方案。
- 被跳过的 DDL 会登记为待办（变更日志「在目标库执行 DDL」）；开启自动补齐可空列后，安全子集会在目标自动执行，执行成功后仍保留「补齐缺失数据」待办，失败也回到待办；缺口回放要求任务先停止。DROP TABLE / DROP VIEW 默认写成 `IF EXISTS` 再执行；Oracle / DM / 崖山会自动去掉该子句，并把「对象本来就不存在」当作完成，所以目标已经删过表不会让待办永远红灯。纯存储维护 DDL（Oracle `SHRINK SPACE`/`MOVE`、`ALTER INDEX REBUILD/COALESCE`、MySQL `ENGINE=`/`ROW_FORMAT=`/`ANALYZE`/`OPTIMIZE` 等）不会改列结构，**不登记待办、也不计入跳过 DDL 告警**，只记调试日志。

## CDC 停摆与重建基线

- 需要重建：位点已过期（日志被归档/清理）、消费者多次失败后被停住、目标表丢失或结构被破坏。先看任务状态与变更日志运行态，再做前提自检，排除连接与权限问题。
- 重建做什么：停止消费 → 删除位点 → 清空各表进度与全量检查点（重新按首次加载处理）→ 摘掉错误状态 → 任务启用时立即重启并全量加载；任务已停用时只重置，下次启用再全量。
- 全量加载按主键 upsert：源端仍存在的行会新增或覆盖，默认不会先 TRUNCATE；若任务显式开启「首次加载前清空目标表」，重建后的首次加载会清空目标，回答时要说明这一点。目标表多出来的行不会自动消失。
- 要顺带清掉源端在停摆期间删除的行：先给任务开启「同步删除」再重建，顺序反了不会补历史删除。它按主键比对，只删不加；日志 CDC 下只在基线加载完成后执行一次，之后的删除由日志流自身同步。表要有主键，行数不超过 sync.full-compare-max-rows（默认 20000），超过时需把 sync.delete-compare-max-rows 调到覆盖行数（0 表示关闭分页比对）；列清洗改写主键的表只能内存比对。
- 重建后仍对不上：报表/汇总表若由 Jync 之外的作业生成，任何基线都不会对齐；再查目标端触发器、删除比对上限与源端未提交事务。
- 多节点：必须在持有消费者租约的节点执行，其他节点拒绝是保护。大表全量很重，避开业务高峰。

## 外部基线接入（跳过首次全量）

- 入口在任务详情，仅管理员可见；任务必须已停止、数据库单目标、日志 CDC。Redis 缓存目标与一源多目标不支持。助手只能解释，不能执行。
- **位点是什么**：源端日志流里的一个位置（MySQL 是“binlog 文件名 + 字节偏移”），表示“这份目标数据已经包含到这一刻为止的变更”。Jync 不跑全量，启用后只回放该位置之后的变更；位置之前的行必须已经由你的 dump/备份工具写进目标。它不是行数、不是目标库位点，表进度也不会回填。
- **前提**：先做一致性 dump，并在同一时刻记录源位点。常见做法：`mysqldump --single-transaction --source-data=2`（旧版本 `--master-data=2`）把 `CHANGE REPLICATION SOURCE`/`CHANGE MASTER` 的 FILE/POS/GTID 写进 dump 文件头；Percona XtraBackup 看 `xtrabackup_binlog_info`；或用 `FLUSH TABLES WITH READ LOCK` → `SHOW MASTER STATUS` → dump → `UNLOCK TABLES`。目标和位点必须来自同一份 dump。
- **MySQL 示例**：文件名 `mysql-bin.000123`（只填 `SHOW BINARY LOGS` 的 File 名，不填路径）；位点 `4`（只填数字，范围 4 到该文件大小；不知道精确位点时用文件开头 4；位点=文件大小表示已到文件末尾，后续事件在下一个文件，Jync 会接着读）；GTID 可选，如 `3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100`，Jync 会核对它是源库 `@@GLOBAL.gtid_executed` 的子集且覆盖 `@@GLOBAL.gtid_purged`（否则 dump 早于本地 binlog 保留，启用会立即报 PURGED），即使填了 GTID，文件与位点仍会校验。
- 不知道精确位点时：选一个**确定早于 dump**、且仍在 `SHOW BINARY LOGS` 里的文件，位点填 `4`（文件开头）；会重放一些 dump 已包含的变更，带主键表由 upsert 吸收。不要选晚于 dump 的点。
- **MySQL 常见错误**：用 dump 之后的 `SHOW MASTER STATUS`（会漏掉 dump 期间的变更）；把位点填成行数、文件大小或 event 序号；文件和位点不是同一次查询的结果；binlog 已被 `PURGE`（报文件不存在）；GTID 与位点不是同一时刻。RDS/Aurora 的 OSS 日志备份保留 7 天不等于本地 binlog 保留：本地默认可能只有 3 小时或 60 个文件，需单独调大；全量基线耗时超过本地保留时，基线结束前会报 PURGED。MySQL 8.3+ 带 tag 的 GTID（`uuid:tag:1-5`）同样支持。
- PostgreSQL / 金仓：填 `SELECT pg_current_wal_lsn();`（形如 `0/16B6C50`）或 slot 的 `confirmed_flush_lsn`；项目 slot 必须在 dump 前创建（金仓同样使用 PG 复制槽，插件可以是 test_decoding 或 syslogical_output），填写值不能早于 `restart_lsn` / `confirmed_flush_lsn`，也不能晚于源库当前 WAL 位点，否则 dump 与 slot 之间会有空档或被拒绝。
- SQL Server：填 `SELECT CONVERT(varchar(32), sys.fn_cdc_get_max_lsn(), 1)`（`0x` 开头、共 22 字符）；选中表必须已有在 dump 位点之前创建的 CDC 捕获实例（之后才创建的实例会被拒绝，因为中间的变更从未被捕获），位点不能晚于源库当前最大 CDC LSN，也不能早于捕获实例的 `fn_cdc_get_min_lsn()`（CDC 清理已删除该段变更时会被拒绝，提示调大 `cdc.cleanup` 保留或重建基线）。
- Oracle / 达梦：填 SCN 数字（Oracle `SELECT CURRENT_SCN FROM V$DATABASE`；达梦可查 `SELECT MAX(FILE_LSN) FROM V$RLOG`，与归档 `NEXT_CHANGE#` 同一 LSN 空间），不能早于源库仍可挖掘的最老 redo，也不能晚于当前 SCN（达梦以归档高水位和在线 redo `V$RLOG.FILE_LSN` 的较大值为上限）。
- 崖山：填现有唯一 YStream 服务的 `RESTART_POSITION`，必须完全一致。
- 接入会清空旧位点、旧全量 checkpoint 和错误帽；校验或清理失败不会把基线标成完成。外部基线覆盖的表在 `project_table_status` 中显示 `COMPLETED` + `externalBaseline=true`，累计行数与 `fullLoadPercent` 为空；这不是 `NOT_STARTED`，不代表没有同步。旧的全表配置会从外部基线范围补出表名。之后要重灌请用「重建基线」；接入前请确认目标数据与位点一致，Jync 不做全量校验。

## 数据没有继续同步怎么查

源端新增或修改了数据、目标端没有变化时，先按任务类型分开排查，三类任务不是一回事。

- 实时同步：看两件事——Jync 是否看到变更、是否写成功。最近变更时间与最近成功写入时间都停滞，
  问题在读侧（任务未运行、CDC 停摆、轮询没有触发、位点或时间列前提不满足）；看到了变更但
  最近一次写入失败，问题在写侧（看失败记录里的失败端与错误摘要）。CDC 模式再看消费者是否在
  本节点、位点是否过期；轮询模式看游标列在源端是否真的发生变化（源端更新没有触碰游标列时，
  轮询不会看到新行）。
- ETL：先确认任务启用、Cron 有效、没有正在运行，再看最近结果与连续失败次数。连续成功但
  写入行数一直是 0，说明运行正常、取数范围或断点水位没有新数据（源端确实无新增，或范围条件
  与断点冲突），不是同步故障。如果是批次成员，还要看批次本身是否启用、Cron 是否有效、批次
  内是否还有表；批次最近结果记录在批次上，成员各自也有最近结果，任一成员失败或被跳过，
  批次本次运行都不算成功。
- 专属迁移：看最近一次运行是否仍在 RUNNING，当前索引与已写文档数是否在增长；INTERRUPTED
  表示进程重启中断；失败索引数大于 0 时以运行消息里的摘要为准。
- 在悬浮助手里问同一句话，助手会按资源类型一次调用 diagnose_project、diagnose_etl_task
  或 diagnose_migration 取齐证据，再给结论、建议与可执行项；启动、停止、立即运行、重建
  基线这类动作以确认卡给出，点「确认执行」才生效。工具进度行分别显示等待进行、正在进行、
  已完成或失败，需要连源库的前提自检与行数核对在完成前不应当作结论。
- 三类任务都不把进程日志文件发给 AI；诊断依据是任务状态、运行历史与产品元数据。

## ETL 任务与变量

ETL 任务用客户自己的取数 SQL 复制结果行，支持覆盖、追加、范围覆盖与主键更新。SQL 里可用
`${date}`、`${datetime}`、`${yesterday}`、`${yesterdayStart}`、`${todayStart}`、`${tomorrowStart}`、
`${weekStart}`（周一开始）、`${nextWeekStart}`、`${hourStart}`、`${nextHourStart}`、`${month}`、
`${monthStart}`、`${nextMonthStart}`、`${lastMonth}`、`${lastMonthStart}`、`${year}`、`${yearStart}`、
`${nextYearStart}`、`${lastYear}`、`${lastYearStart}`、`${taskName}`、`${targetTable}`、`${runIndex}`、
`${lastSuccessStart}`、`${lastSuccessDate}`、`${epochMillis}`、`${epochSeconds}` 等内置变量，也可在任务上自定义
`name=value` 变量。未知变量会在保存、预检、运行时分别报错；自定义变量与内置变量同名（区分大小写）时自定义优先。

`${runIndex}` 是该任务已成功运行的次数：首次运行是 0，每次成功加 1，失败不计数（重试仍读同一个值）；
修改取数 SQL 或变量定义后从 0 重新开始。适合按运行次数推进窗口的取数，
例如 `WHERE slot = ${runIndex}` 或 `WHERE ts >= DATE_SUB('${datetime}', INTERVAL 1 HOUR)`。

- **源与目标「看起来同库」**：同一个连接行不能同时当源和目标（保存即拒绝）。两个连接行指向同一库、不同 schema、甚至两台实例上的同名表都是允许的——清洗旧表写新表这类方向只要**源 SQL 不读取目标表**就能跑；只有「确认是同一个库 + 源 SQL 读了写入表」才拒绝（`error.etl.same.table`）。批量任务按同名表复制，因此同端点仍然整体拒绝。Oracle 账号读不到 `V$DATABASE` 时物理身份按未知处理（不再退回可比字段），避免同镜像容器被误判为同一个库。
## ETL 运行方式与断点续跑

- 写入方式：覆盖（清空重写）、追加、范围覆盖（按范围条件删除后写入）、主键更新（按 upsert_key_columns 存在则更新，否则插入）。
- 全量完成后写检查点，中断后从断点续跑；修改取数 SQL、变量或目标表会清空检查点。
- 运行中的任务不能编辑；预检会校验 SQL 结构、目标表与列、变量引用。
- 多个 ETL 任务同时运行由执行租约互斥，同一任务不会并发跑两遍。

## ETL 运行状态、取消与监控

- 「调度」和「状态」是两件事：调度列显示 Cron，没有 Cron 就是「手动」；状态列显示此刻是否有执行在跑（运行中），空闲时显示启用/停用或空闲。手动任务也可以「立即运行」，运行期间显示运行中，不代表它被改成了定时任务。
- 运行中可能来自三种情况：本节点正在执行、已入队等待空闲线程、或集群中另一节点正在执行（以后台进度行为准，心跳 30 分钟内有效）。不要只凭列表状态断定是哪一种。
- 取消：列表和详情都能取消；排队中的运行也能取消，取消后记为 CANCELED，不再打开连接、不执行 preSql。运行已经结束时点取消只提示「运行已结束」，这不是故障。
- 详情页「最近一次运行」：起止时间、耗时、读取/写入行数、行/秒、触发方式（手动/定时）；失败时保留错误详情。
- 「跳过列 xxx」不是失败：目标表已存在时，Jync 只写取数结果与目标表同名的列（不区分大小写），目标表没有的列被忽略并列入结果。需要这些值就先在目标表添加同名列再重跑；本次运行新建的目标表按结果列建表，不会出现跳过列。
- 趋势图可切换最近 20 次 / 7 / 30 / 90 天，分别画耗时（秒）与吞吐（行/秒），带最大值刻度和起止时间。
- 运行历史只展示最近 5 条；底部「查看全部历史」跳到「日志管理 → 变更日志 → ETL 任务运行」，并带上当前任务筛选；任务运行行尾的查看按钮可打开单次运行详情。
- ETL 列表把「任务」和「批次」分成两个 Tab，默认 10 条/页，支持按名称搜索与状态筛选（运行中/启用/停用/手动）；批次默认收起，同一时间只展开一个，展开后成员可按名称/目标表筛选与排序，超过 10 个单独分页。
- 常见问法：为什么手动任务显示运行中（正在执行、排队或另一节点在执行，不是调度被改成定时）；
  取消为什么提示「运行已结束」（点击前运行已经完成）；跳过列是什么（目标表缺少这些列，
  值未写入，运行本身成功）；批次为什么没跑（看批次启用、Cron、成员数与最近一次运行，
  用 etl_batch_status）。
- 任务详情右上角有「最近 24 小时」卡片：运行次数、成功次数、写入行数；下面是最近一次运行。批次详情页同样有批次的 24 小时运行次数、成功批次数与写入行数。跨任务的实时状态看 ETL 列表（自动刷新），历史看变更日志。

## 变更日志的 ETL 与专属迁移视图

「日志管理 → 变更日志」有实时同步、ETL、专属迁移三个视图；ETL 下再分「ETL 任务运行」和「ETL 批次运行」两个子页。

- 分页：三个视图都按默认 20 条/页分页，可切换每页条数、跳页；任务/批次/状态筛选会随页码保留，切换子页会回到第一页。
- 按日期删除（仅管理员）：ETL 任务运行、ETL 批次运行、专属迁移都支持，删除范围跟随当前筛选。规则与实时同步一致：只能选昨天或更早，所选日期当天及之前的记录会删除，今天的记录永远保留；产品不提供「一键清空」。
- ETL 任务运行删除 etl_run 历史；ETL 批次运行删除 etl_batch_run 汇总，不会自动删除同批次成员在任务视图里的运行行，需要时再到任务视图清理。
- 专属迁移删除 migration_run 及对应的 migration_run_index 索引明细；状态为 RUNNING 的执行不会被删除，等结束后再清理。
- 每次删除都会写一条审计（操作人、条数、截止日期、清理的是哪个视图）。
- 删除只影响历史展示，不会改动任务配置、检查点或目标数据；趋势图与「最近一次运行」按剩余历史重新计算。

## ETL 批次

同源同目标的表可以组成批次：一个批次只有一条调度和一对源/目标连接，批次内的表任务按顺序执行，成员没有自己的调度。批次编辑页展示每张表的写入方式和上次运行结果。

- 新建批次：勾选表并选择写入方式（默认覆盖）；勾选的表会生成默认 `select *` 的取数任务，之后可逐表修改。选「主键更新」时主键列可以留空，按各表源库主键生成（复合主键可用）；没有主键的表会被整体拒绝并列出表名。「范围覆盖」不在新建和批量设置里提供，需要逐表设置范围条件。
- 成员可以逐表编辑取数 SQL、写入方式、范围条件、主键列、前后置 SQL 等；源/目标连接沿用批次，不能单独改。
- 编辑批次：可以改名称、描述、Cron 和查询超时（超时只作用于之后新建的成员，已有成员各自保留）；源/目标连接创建后不可更改。
- 批量设置写入方式：一次修改全部成员（覆盖/追加/主键更新）。选主键更新时主键列同样可以留空、按各表主键生成，没有主键的表会被拒绝并列出（与加表不同）。改写入方式或主键列会清空该表检查点并重置运行序号，与单任务修改取数配置一致。
- 添加表：不允许两张表写同一个目标表；新成员继承现有成员一致的写入方式（模式混合或全是范围覆盖时按覆盖）。继承主键更新时主键列一致则沿用，否则按新表主键生成；没有主键的新表按覆盖加入并在提示中点名，不再拒绝整个选择。
- 克隆批次：复制批次设置和全部表任务，可以指定新的源/目标连接（例如复制到另一套环境）；副本默认停用，不继承检查点和上次运行结果，核对后再启用。
- 启用批次需要 Cron 表达式和至少一张表；移出最后一张表会自动停用批次调度。批次运行中或成员运行中，不能批量改模式或移出成员；新加的表从下一轮运行开始参与。
- 批次可以从列表「立即运行」整批，也可以在成员列表单独运行某张表；同一张表不会并发运行两遍。删除批次会连同成员和检查点一起删除，运行中不能删除。
- 新建时选写入方式、批量修改、克隆和加表都在批次页面完成；AI 助手没有对应工具，只能说明页面位置，不要声称已经代为操作。

## ETL 注意事项

- 取数 SQL 由客户完全掌控；新建目标表时结果列就是目标列。目标表已存在时只写结果列与目标列的交集：目标缺少的列跳过并告警。目标的自增 / GENERATED ALWAYS / 计算列不显式写入，由目标生成；把这类列用作 UPSERT 主键列会失败。
- 覆盖：写入方式的 DELETE 与第一批数据在同一事务里提交；首批写入失败会回滚，旧数据保留。取数结果为空时会显式提交 DELETE，目标被清空。中断后重跑从头开始。追加：不删除，配 resume_key_column 可断点续跑。
- 范围覆盖：按 range_condition 删除后写入；带断点续跑时失败不重复删除，跑完清检查点。
- UPSERT：按 upsert_key_columns 判断存在则更新；每次都要重放全部行，不认断点。
- 改取数 SQL、变量、目标表、范围条件、断点列或 upsert 键都会清空检查点。
- MongoDB 原生源的断点键不能混合类型或全为 null，否则预检直接拒绝（跨 BSON 类型排序会跳数）。
- 运行中不能编辑；同一任务由执行租约防重入，同源同目标可组成批次共享连接与调度。
- preSql 在目标表创建后、写入方式的 DELETE 与取数之前执行，并立即提交；从检查点续跑时不会重放。APPEND 成功后保留检查点，所以 preSql 通常只在第一次运行执行；OVERWRITE 每次运行都会清检查点，preSql 每次都会执行。postSql 在写入完成后执行；两者共用变量替换与脚本校验。
- 源连接与目标连接不能指向同一个物理库：同类型、同 host/端口/库/schema 的两条连接记录也会被拒绝（同服务器不同 schema 允许）。
- 运行时还会向数据库本身确认物理身份：MySQL 用 server_uuid、PostgreSQL 用 system_identifier、Oracle 用 V$DATABASE.DBID、SQL Server 用 ServerName；Oracle 不再只比较 DB_UNIQUE_NAME，因此两个用同一镜像创建、都叫 FREE 但 DBID 不同的容器不会被误判为同库；Oracle 同时带上 CON_NAME 区分同一 CDB 的不同 PDB。PostgreSQL 的回退身份加入 postmaster 启动时间，SQL Server 优先用 database_guid（不再只靠可能重复的 ServerName）。若预检通过而执行报「源连接与目标连接必须不同」，先确认两侧 DBID 是否真的相同。
- 目标 schema/表名按目标方言加引号：MySQL 反引号、PostgreSQL/Oracle/DM 双引号、SQL Server 方括号；Oracle 系按大写折叠，PostgreSQL 保留配置大小写。ETL 任务不读取实时同步里的「目标表名/字段名大小写」设置，Oracle / 达梦目标仍按大写建表写入。
- MongoDB 原生源按采样文档推断目标列；运行中遇到采样未覆盖的字段会中止并报错，不会静默丢字段。Oracle 预检中的 ORA-00942 只给警告：既可能是表不存在，也可能是账号看不到。

## ETL 写入 Kafka

- ETL 任务和批次都可以把取数结果发布到 Kafka 目标：新建任务时「目标类型」选 Kafka 再选目标；批次整体选 Kafka 后只支持主键更新（UPSERT），成员仍可逐表改取数 SQL。
- Kafka 目标只接受追加与主键更新两种模式，两者都按键发布 `op=UPSERT` 事件；主键列必填且必须出现在取数结果里。不支持覆盖/范围覆盖、前后置 SQL、断点续跑与范围条件：Kafka 没有目标表可删，也不保存消费位点。
- 任务里的「事件表名」用于事件头 `jync-table` 和 topic 模板的 `{table}`；实际 topic 由 Kafka 目标上的模板、批次 id / 任务 id 与源 schema 解析。消息头另带 `jync-etl-task`。
- 预检会探测源查询、主键列、topic 模板解析与 Broker 可达性。写入是 at-least-once：失败重跑会重复投递，业务按 key 幂等。
- 删除仍被 ETL 任务或批次引用的 Kafka 目标会被拒绝；要停用相关任务或批次并删除后再删目标。

## 结构同步

结构同步对比源与目标的表、索引、视图、存储过程/函数，生成可审阅的 DDL 后执行。跨数据库
类型时按方言族做类型映射、函数转换与标识符引号处理；执行前逐条展示差异。

## 专属迁移概览

「专属迁移」不走 JDBC，与实时同步、ETL 互不影响，也不占用 JDBC 连接池。
- 三种链路：Elasticsearch / OpenSearch → Easysearch；MongoDB → MongoDB；MongoDB → KingbaseES。
- 复制的是运行那一刻的整个索引或集合，不是持续同步；重复运行 OVERWRITE 可让目标收敛。
- 支持手动或 cron 定时、运行中取消，并保留最近 50 次运行历史。
- 多实例部署下运行槽位走共享数据库租约（`migration:<任务 id>`，与 ETL 同一张租约表），不会两个节点同时跑同一任务；取消令牌是节点本地的，跨实例取消停不掉另一节点正在执行的那次运行。

## 专属迁移创建步骤

1. 同步任务 → 专属迁移 → 管理连接，先建专属连接：ES/OpenSearch/Easysearch 填基础地址，
   选 Basic 或 API Key；MongoDB 填连接串与数据库名。
2. 新建迁移任务，选择迁移类型，勾选索引或集合（支持 glob，系统索引默认排除）。
3. 目标命名选与源同名、加前缀或加后缀；写入方式选删除后重建、追加或已存在则失败。
4. 先点「预检」，通过后保存，再「立即运行」或启用 cron。

## 专属迁移预检与运行

- 预检检查源与目标可达、目标版本兼容性、_source 是否开启、mapping 是否兼容、目标是否已存在。
- 模式没有匹配到任何索引会判为失败，避免 0/0 的假成功。
- ES 迁移复制 settings（清理后）、mappings 与 aliases，按 _id / _routing 用 _bulk 写入文档。
- MongoDB → KingbaseES 会采样文档推断列再建表；目标缺列、类型不符、_id 无唯一索引都会在预检报出。
- 进程重启后遗留的 RUNNING 运行记录会标记为 INTERRUPTED。

## 专属迁移注意事项

- 复制的是运行时刻的快照，不是持续同步；源端之后的变更需再跑一次（OVERWRITE 会让目标收敛）。
- 一次最多 200 个索引或集合；glob 不匹配任何对象判为失败，不做 0/0 的假成功。
- ES → Easysearch：复制清理后的 settings、mappings 与 aliases，按 _id / _routing 批量写入；
  _source 被关闭的索引在预检就拒绝。批次默认 1000 条 / 10MB，scroll 5 分钟。
- MongoDB → MongoDB：默认批 1000 条 / 8MB，可分别开关集合选项、索引与文档复制；
  写模式、命名与 continueOnError 按任务配置。
- MongoDB → KingbaseES：按采样文档（默认 200 条）推断列，嵌套对象与数组按 JSON 文本存；
  _id 必须能作主键，目标缺列或类型不符在预检报出。
- 预检通过再运行；进程重启遗留的 RUNNING 会标记 INTERRUPTED，需要人工重跑。

## Redis 缓存目标

- 项目的目标类型选 Redis；Redis 是独立目标（单机或 Cluster，不支持 Sentinel），不是 DatabaseType。
- 只支持日志 CDC，保存时会拒绝 POLLING / FULL_COMPARE。
- 投影按项目配置：keyPrefix（默认 jync:<项目ID>:）、valueFormat（JSON 或 HASH）、
  ttlSeconds、excludedColumns、maxValueBytes、maxCommandsPerTransaction。
- 语义是基线 + 回放 + 前缀清扫重建；超限行跳过并计数，不截断、不停机。

## Kafka 业务出口

- 目标类型选 Kafka；Kafka 可作为**业务出口**（CDC 与 ETL 都可以发布），也可作为**源**（见下一节），但不是 Jync 内部事件中转。作为出口时只支持日志 CDC（MySQL binlog、PG 逻辑解码、Oracle/达梦 LogMiner、SQL Server CDC、崖山 YStream）；轮询 / 全表比对、Redis 缓存目标与专属迁移都不适用。
- 每个目标可配：broker 地址、topic 模板（单 topic 或 `{table}` / `{schema}` / `{projectId}`）、记录 key（schema+表+主键，或仅主键；仅主键必须配 `{table}` 按表分 topic，否则不同表同主键会冲突）、DELETE 格式（JSON 或 tombstone）、初始快照开关、压缩 / linger / max request，以及 SASL/SSL（PLAIN、SCRAM-SHA-256/512，可自定义 truststore/keystore，密码加密保存）。
- 事件是 UTF-8 JSON：key 为 `{"schema","table","pk"}` 或 `{"pk":...}`；value 的 `event=jync.change`，`op` 为 `SNAPSHOT` / `UPSERT` / `DELETE`，带 `pk`、`after`、`at`；消息头另有 `jync-op` / `jync-schema` / `jync-table` / `jync-project`。投递语义是 **at-least-once**，业务按 `(table, pk)` 幂等消费；不启用 Kafka 事务，不承诺 exactly-once。
- 初始快照：目标关闭「跳过全量」时，首次启动先发存量行的 `SNAPSHOT`，再发之后的变更；开启则只发启动后的变更。重建基线会重新发快照。开启 tombstone 后 DELETE 的 value 为 `null`，compacted topic 才会真正删除 key；JSON 模式则发普通 DELETE 事件。开启 tombstone 时不能使用「仅主键」key 模式（key 必须带表名，否则 Jync 源无法解码 DELETE）。
- 一源多目标：Kafka / RocketMQ 都可以作为 JDBC 主目标项目的**附加业务出口**勾选；主目标仍必须是 JDBC 数据库，MQ 目标不能当 fan-out 主目标。每个 MQ 目标有独立 worker、位点和积压；修改目标的 broker / topic / key 模式 / 快照开关要求先停止任务，下次启动会重建基线并清掉旧中转事件。fan-out 事件契约是完整行，缺列的部分 UPDATE 不会发布，按 missing-LOB 跳过计数（Redis 投影和直接 Kafka/RocketMQ 目标同理），请用源端完整日志配置 + 全量补齐。
- 限制：不自动创建业务 topic（Broker 关闭自动创建时需先由运维建 topic）；无主键表无法生成稳定 key，基线跳过；没有 Schema Registry / Avro / Protobuf 集成；Kafka 作为**源**见下一节（不是 Jync 内部事件中转）；一源多目标的内部事件中转（本地队列或 Redis Stream）与 Kafka 业务出口是两层，不要混用。
- 项目详情页「消息队列目标」卡的「已发送 / 消费者」每 5 秒随 CDC 卡一起自动刷新（片段端点 `/projects/<id>/mq-card`）；健康徽标仍是页面加载时的一次探测（服务端缓存 60 秒）。
- 排查：目标列表的状态点会做实时 Broker 健康检查，并对不含占位符的单 topic 检查 topic 是否存在；带占位符的模板只检查 Broker。若 Broker 开启自动建 topic，首条事件发送前可能报 `Topic not found`。任务详情里「源端 CDC 连接」只表示源库消费者已连接，不代表 Kafka 可用；Kafka 连接状态单独显示。校验失败先看 Broker 可达性、SASL/SSL 配置、topic 权限与 `message.max.bytes`。

## Kafka 源（Kafka → 数据库/Redis）

- 新建项目时「源类型」选 Kafka，再选择 Kafka 源（与 Kafka 目标共用 Broker、SASL/SSL 配置）。目标只能是数据库或 Redis；Kafka → Kafka 会被拒绝，避免回环。
- 源设置在项目详情页：主题必须是具体名称（不支持占位符）；消费组留空时默认 `jync-project-<项目 id>`；初始位点只在该组没有已提交位点时生效（最早/最新）。表选择为空表示接收主题内全部表，非空时按事件里的 `table` 过滤。
- 事件格式沿用 Jync 的 JSON：`op` 为 `UPSERT` / `SNAPSHOT` / `DELETE`，`table` 是表名，`pk` 是主键对象，`after` 是完整行。tombstone（value 为 null）的 key 必须带 `table` 与 `pk`，因此 record key 不能使用「仅主键」模式。
- 数据库目标的表已存在时按其列和主键写入；表不存在时用首条事件推断列（JSON 整数→BIGINT、带小数的数字→DECIMAL、布尔→BOOLEAN、字符串→VARCHAR(4000)，字符串主键收敛到 255）并按 `pk` 建主键。Jync 的 DECIMAL 以 JSON 数字发布，自建表会保留数值类型；时间 / 二进制在事件里仍是字符串，自建表会落为文本，需要原生类型请先建表。之后的事件必须带完整 `after`；缺列会报错重试而不是写 null。
- 位点是消费组：目标事务提交成功后才 `commitSync`，进程崩溃会重放这一批，目标 upsert/delete 幂等，语义为 at-least-once。每个分区已提交的位点显示在项目详情页。
- 毒消息：同一条记录连续 3 次解码失败后，Jync 记 ERROR 并跳过它继续消费（否则单个坏事件会永久卡住后续位点）；被跳过的记录不会写入目标，需要从源侧补发或人工处理；解码后归一化阶段的确定性失败（目标缺列、主键无法构造）同样在第 3 次尝试后跳过，不会永久卡住批次。
- 同一主题里同名表来自不同 schema 会报 `error.project.kafkaSource.schemaConflict` 并跳过：绑定按表名缓存，合并两个 schema 会让 DELETE 误删另一模式的行；请按 schema 拆分主题或过滤表。
- 多实例部署时同一项目由租约选出一个节点消费，其余节点不启动；消费组本身仍负责分区分配。预检会检查 Broker、主题分区、抽样事件格式与目标连通性。
- 停止状态下更换目标会尝试清空该消费组在此主题上的位点，让新目标按初始位点重放；Broker 拒绝时需手工重置。
- Kafka 源是持续消费：没有 Cron、没有「立即同步一轮」，也不支持页面重置进度；要重置请在 Kafka 侧重置消费组位点。
- 这仍然不是 Jync 内部事件中转：它用于把业务主题重放进数据库/缓存，与同步任务内部队列、Redis Stream 无关。

## RocketMQ 目标与源

- 消息队列目标表单的「MQ 类型」可选 Kafka / RocketMQ。RocketMQ 填 NameServer、topic 模板、生产者组、Namespace、AccessKey/SecretKey、可选 Tag；CDC 目标事务内异步发送（commit 等待全部回调），队列按消息 key 哈希选择、同一行的事件留在同一队列保持先后（并发消费端不保证全局顺序，与 Kafka 按 key 分区同口径）；ETL 写入仍逐条同步发送；DELETE 只发 JSON（无 tombstone / compacted topic），消息大小受 Broker 限制。目标 topic 可预先创建；Broker 开启 autoCreateTopicEnable 时也会在首次发送时创建。Broker 刚启动、路由尚未注册时，首条发送可能报 `No route info of this topic`，事务会按 at-least-once 重放，下一轮即可成功；排障时也可用 mqadmin updateTopic 预先建好 topic。
- 源类型可选 RocketMQ：填 NameServer、topic、消费组、Tag、初始位点；Broker 在目标事务提交后才提交消费组位点，语义仍是 at-least-once；预检会检查 NameServer、topic 与目标。格式错误的消息第三次投递后跳过并记 ERROR；目标写入失败最多重试 1000 次，之后由 Broker 转入死信队列，需要人工处理。
- 同一 Broker + topic + 消费组只能对应一个项目；更换目标后按提示在 RocketMQ 侧重置消费组位点。Kafka 与 RocketMQ 目标都可以作为一源多目标的额外出口（RocketMQ 的 DELETE 发 JSON）；RocketMQ 源仍不能 fan-out。

## 多跳中继（中间库 / 跳板机 / 消息队列）

- 跨网络中继两种：①**中间库中继**——在双方都可达的跳板机放一个中间库（临时实例即可），源侧项目把它当 JDBC 目标写、目的侧项目把它当源读（还可对中间库开 CDC），中间库是唯一交汇点，两跳实例之间不互连；②**消息队列中继**——Broker 放双方均可达区，源侧把行事件（UPSERT / DELETE / SNAPSHOT，含初始快照）发布到 Kafka / RocketMQ，目的侧以 MQ 源消费写回 DB / Redis，第二跳按首条事件自动建表（时间 / 二进制要原生类型需先建表），at-least-once。
- 分级部署就是中间库中继的多跳：每级都是独立项目，中间库既是上一级目标、也是下一级源库；每多一跳端到端延迟叠加一级；HTTPS 只用于各节点管理界面，Jync 节点之间不直传数据。
- fan-out 内部的 spool 磁盘 / Redis 中继是**实例内**缓冲（源侧读取与目标侧写入解耦），不是跨网络中继；慢目标自己积压、自己重放，不拖源库与其他目标。
- 中继取舍（无变化更新线性跨跳传播、两跳共用同一 MySQL 实例时需错开 `sync.cdc.server-id-offset`、MQ 中继只走行事件不走索引/视图/存储过程）见随包 `docs/known-limitations.md` §22。

## ETL 工作流（DAG 编排）

- 【同步任务 → ETL 工作流】（ETL 任务页副标题亦有文字链）把现有独立任务与内置**条件/脚本/API/通知**节点编排成 DAG：边表示依赖（前驱成功后后继才跑），无依赖分支并行（受全局 2 线程 ETL 池限制）。编辑器是拖拽画布（左栏任务面板与「内置节点」面板拖入、输出点→输入点连线、滚轮缩放；选中内置节点后在「节点设置」里填条件表达式、脚本连接与 SQL、或通知内容）；保存提交整图 JSON。
- 连线带结果条件：成功（默认，前驱成功才走）、失败（前驱失败后走，用于通知/清理/补偿）、始终（前驱成功、失败或被阻断后都走）。画布上方先选类型再连线，选中已有连线后点类型可改；失败边红色虚线、始终边灰色点线。
- 工作流的保存/删除/手动运行/取消/导入写入管理员审计（明细只记节点类型构成，不记脚本 SQL 与 Webhook）；JSON 导出要求写权限且仅限自己可编辑的工作流（非所有者按 id 也拿不到，脚本明文不外泄）。脚本节点每次运行前重新校验工作流所有者对该连接的编辑权，归属漂移（转移/降权/删号）时节点失败并给出明确原因，定时触发同样受约束。
- 脚本节点默认 300 秒语句超时（`sync.etl.script-timeout-seconds`，0 交给驱动）；取消工作流时处理请求的实例会立即中断本机语句；多实例下持有执行的协调者约 1 秒内从共享取消标记发现请求并调用 `Statement.cancel()`；通知节点带 3 秒 HTTP 超时。
- **API / HTTP 请求节点**：调用业务系统 HTTP API（POST/PUT/PATCH/DELETE/GET），URL/请求头/请求体支持 `${workflow}`/`${run}`/`${status}`；请求头加密保存不回显，2xx 为成功，遵守 URL/内网地址策略且不跟随重定向，默认 30 秒超时（`sync.etl.http-timeout-seconds`）。管理员可在**设置 → 系统设置 → ETL 工作流**全局关闭「调用 API / HTTP 请求节点」和「SQL / 回写节点」（默认开启）；关闭后隐藏对应节点，保存/导入/配置包导入拒绝，已有节点运行到该步骤失败并提示，不会静默跳过。
- 内置节点：**条件**按「指标 运算符 数字」判断直接前驱结果（rowsRead / rowsWritten / durationMs / nodesSucceeded / nodesFailed / nodesTotal，取直接前驱之和），可用 AND / OR（&& / ||）组合、AND 优先、支持括号，为真走成功边、为假走失败边（状态「条件不满足」，不把 run 判失败），表达式非法则节点失败；**设置变量**（SET_VAR）按 `${workflow}/${run}/${status}/${var.*}` 等占位符展开模板值并输出为下游变量（不访问数据库/网络，不重试）；**等待条件**（WAIT_UNTIL）在选定连接上轮询只读 SELECT/WITH，直到条件为真或超时，单次轮询的瞬时连接/死锁错误会在超时前继续重试，非瞬时错误立即失败；**等待**（WAIT）由协调器非阻塞计时，不占 ETL 执行线程；**脚本**在选定连接上执行 SQL 并提交（默认 300 秒语句超时，取消可中断），成功后监控显示影响行数与耗时；**通知**把消息发到「设置 → 告警」的 Webhook（支持 ${workflow}/${run}/${status}），也可给单个节点配自定义 Webhook——加密存储、不回显、不随 JSON 导出与配置包迁移，按通用 JSON 格式投递，校验规则与告警 Webhook 相同（含 allow-private）；未配置或投递失败时节点失败。编辑器工具栏有「自动布局」（按依赖分层重排）；右键菜单或 Ctrl/Cmd+C、V 可复制内置节点（副本不带自定义 Webhook 与已存请求头密文），支持多选、框选与全屏画布。
- 监控页节点徽章：等待执行/执行中/已成功/执行失败/已阻断/已跳过/条件不满足，5 秒自动刷新；失败行给出原因并可跳任务运行历史。节点在所有前驱到终态后判断，每条入边条件都满足才执行；未满足的记「已阻断」，无关分支继续。
- **续跑**：运行历史里失败 / 已取消的 run 可「从此续跑」：生成新的手动 run，上次成功的节点直接复用原结果（任务不重跑），其余节点按原图重新执行；与普通运行共用租约，仍只允许一个 run；APPEND 任务与非幂等脚本在重跑部分可能重复写入。
- **CDC 前提漂移告警**（`CDC_PREREQ_DRIFT`）：运行中的 CDC 项目按 `sync.cdc.prereq-drift-ms`（默认 10 分钟，0 关闭）对源库重跑连接页同款就绪探测；其中开复制流的 BINLOG_EVENT_READABLE 仅作能力证明，不计入漂移判定，任一前提转为不满足即按告警通知并列出检查项名称；探测异常不计漂移，连通性归「连接不健康」告警。
- 同一工作流同时只允许一个 run。取消请求写入元数据库（`etl_workflow_run.cancel_requested_at`），由协调节点每轮读取，因此在任意节点点击都能停：未开始节点记跳过，在跑任务走任务取消通道；已经排队但尚未开始的节点在启动前会再检查取消标记与工作流租约，不会在取消或租约被接管后仍执行。进程崩溃残留的 `RUNNING` 由每分钟清扫按租约状态收尾，同一工作流因租约过期产生的多条旧 run 也会被收掉。协调节点若发现租约已被其他节点接管，会取消在跑任务、跳过未开始节点并把 run 记失败，避免两个 DAG 同时写目标；节点进入排空（drain）时，已启动的 run 仍会继续执行完；节点提交有并发上限；执行池队列满时会等待在跑节点完成后重试，约 60 秒仍满才把未开始节点记失败（run 不会误报成功）。节点不能是批次成员（批次自带顺序执行、共享连接与独立调度，不作为 DAG 节点；需要编排时把表拆成独立任务）；同任务在一个工作流只能出现一次；删除仍被工作流引用的任务会被拒绝，需先把节点从工作流移除。任务/脚本/查询/HTTP/通知节点可设 0–10 次失败重试（间隔由 `sync.etl.workflow-retry-delay-ms` 控制，默认 1 秒），条件、设置变量与等待节点不重试；成功即继续，用尽后按失败阻断下游。重试会重新执行整个动作：UPSERT 与幂等脚本安全，APPEND 或非幂等脚本可能重复。详情页「执行趋势」卡可切换最近 20 次 / 7 天 / 30 天 / 90 天（长窗口按 6 小时 / 1 天聚合），运行中随监控卡 5 秒刷新；「执行流」卡常驻：无运行时显示 DAG 结构与灰色「未运行」节点，有运行时节点边框按状态着色。
- 失败 / 已取消的运行可在运行历史里「从此续跑」：上次成功的节点直接复用原结果（任务节点不重新执行，明细标注复用了哪个 run 的结果），其余节点按原图重新执行，条件节点按新一轮前驱结果重新判断；续跑生成新的手动 run，与普通运行共用同一把租约，同一工作流仍只允许一个 run。与重试同理，重新执行的部分对 APPEND 任务与非幂等脚本可能重复写入，复用节点不会再次写入。
- 列表支持导出/导入 JSON：`TASK` 节点按任务**名称**引用（缺任务报错；多个可引用的同名独立任务（批次成员不算）时报「存在多个同名任务」，不会随机绑定），内置节点用 `kind` + 各自配置字段（conditionExpr / variableName+variableValue / scriptConnectionId+scriptSql / notifyMessage）；cron 启用后按调度触发，手动「运行」随时可触发。
- 工作流节点的独立任务可以随时「停用」，用来关掉与工作流交错的独立 cron；「启用」会被拒绝，需先在编辑器清除独立调度或把任务移出工作流。
- 工作流不接管成员任务自身的 cron：自带启用定时的任务仍会独立触发，与工作流交错且共享断点水位。编辑器对这类任务打「自带调度」徽标，保存时弹窗提醒，并可用「保存时清除节点任务的独立 cron」把调度权收归工作流（清空成员 cron 并将任务停用；工作流执行节点不受该标志影响）。

## 同族类型保真（自动建表）

- 同族建表尽量照搬源声明：
  - MySQL：用 COLUMN_TYPE，保留 ENUM/SET、BIT 宽度、unsigned、空间类型、时间精度。
  - SQL Server：保留 MONEY、DATETIME 系、带长度的字符/二进制类型。
  - PostgreSQL：保留 uuid、interval、网络类型、xml/json、常见数组、text、无精度 numeric、money、varbit、时间精度；timetz 的时区偏移也原样写回。
  - Oracle：保留 NUMBER 精度、NCHAR/NVARCHAR2、TIMESTAMP 精度、XMLTYPE、浮点类型。
  - DB2：保留 TIMESTAMP/TIME 的小数秒精度和 DECFLOAT。
  - Oracle→达梦：DATE 按 TIMESTAMP 建，保住时分秒。
- 达梦/崖山目标用原生类型名（TINYINT/INT/BIGINT、VARCHAR、DECIMAL、CLOB/BLOB）。同族时原生 VARCHAR(n) 保留长度和 CHAR/BYTE 语义，达梦→达梦还保留原生 BIT、TIME、NVARCHAR(n)；跨族或超 1000 字符才转 CLOB。达梦的 CHAR/NCHAR 以及不带 CHAR 的 VARCHAR(n) 按字节计长（CHAR(10 CHAR) 也被当成 10 字节），非达梦来源的 CHAR/NCHAR 到达梦会改为 VARCHAR(n CHAR)/NVARCHAR(n)，避免长度相同却报 String truncated；已有目标列需改列或重建。达梦整数主键用 AUTO_INCREMENT，崖山仍用序列+触发器。
- 崖山→崖山保留 NUMBER/DATE/FLOAT/TIMESTAMP/浮点；NCHAR、NVARCHAR2、XMLTYPE 因真库绑定失败，改走 CHAR/VARCHAR 文本。
- 目标没有等价类型时走可移植落地：自定义枚举/扩展类型、PG 特殊数组、Oracle INTERVAL/ROWID/LONG、SQL Server XML/SQL_VARIANT/ROWVERSION 等。
- 是否保留只看“源和目标是否同方言族”；只影响新建表/新增列，已有目标列不会自动改。
- 用户问“为什么类型和源不一样”时，对照这些有意转换：
  - MySQL TIMESTAMP → DATETIME(p)：避免目标会话时区重新解释，保住看到的墙钟时间。
  - PG 固定 bit(n) → BOOLEAN/整数：PG 不接受整数或布尔直接写 bit，保留原类型会写入失败；数值不变，varbit 仍保留。
  - Oracle DATE → 达梦 TIMESTAMP：达梦 DATE 只有日期，会丢时分秒。
  - 宽度/精度按目标上限收敛（如 DB2 31 位、MySQL 时间 6 位）；Oracle VARCHAR2 会补 CHAR 语义，防中文按字节溢出。
  - 自增和默认值是另一条轨道（IDENTITY/AUTO_INCREMENT/序列+触发器），不算类型转换。
- 用户坚持要原声明：只能提前手工建表/建列，类型映射没有逐列开关。

## 开放集成（Open API / Webhook）

- 【系统管理 → 开放集成】三页：API 令牌（Bearer `jync_…`，SHA-256 存储、明文仅一次、作用域 read/run/write、每令牌限流 100/10s、每客户端 2000/10s；创建时带 enabled/start 触发运行还需 run 作用域）、Webhook 推送（四类运行生命周期事件或 `*`，HMAC-SHA256 签名头 X-Jync-Signature，10s 未 2xx 重试 2 次、无持久发件箱；「发送测试」异步入队，队列满会明确提示未排队）、API 文档（含 OpenAPI JSON 下载）。
- API 文档页内置「在线调试」页签（swagger 式）：左侧接口列表、右侧可编辑请求（路径 / 查询参数按 spec 提示、留空不传；创建类接口直接给可编辑 JSON 骨架），请求体与响应均 JSON 高亮，只读 Content-Type 仅在带请求体的接口显示；令牌只留本页内存、不存储不上送第三方。调试发送真实请求，POST 会创建对象或触发运行，页面有醒目警告。
- `/open-api/v1/**` 全 JSON：读项目/ETL/批次/工作流（边的 `condition` 为 SUCCESS/FAILURE/ALWAYS）/连接/MQ 端点（不含口令），触发 start/stop/sync-now/run/cancel，创建项目/ETL/工作流（字段名与 CSV 模板、画布保存体一致；创建工作流必须省略 id，带 id 返回 400）。令牌等同持有人权限并过 Ownership；401/403/404/409/429 均 JSON 错误体（i18n key）。
- `project.run.finished` 只推送有变更或失败的周期，空闲秒轮不推送；Kafka / RocketMQ 源按轮询批次消费，不按批推送 `project.run.finished`（否则会刷爆 Webhook 队列）；基线完成推 `project.baseline.done`。

## CSV 批量导入

- 数据库连接页、ETL 任务页、实时同步任务页都提供「下载模板 / 导入 CSV」。连接模板列：名称、类型、角色、主机、端口、数据库/schema、账号、密码、额外参数、自定义 URL/驱动/驱动包、Oracle 挖掘账号；任务模板按连接**名称**引用源/目标，支持目标类型 JDBC/KAFKA（Kafka 目标名）、写入方式、主键列、Cron、启停等。
- CSV 是明文文件（含密码），只允许有写权限的用户导入；逐行导入并把失败行和原因列在页面上。模板示例行以 `# `（井号+空格）开头，只有这个前缀会被当作注释；名称本身以 `#` 开头（如 `#demo`）仍会正常导入。批量任务不包含 ETL 批次定义，批次需单独维护。
- 模板表头跟随当前界面语言（中/英），导入时两种表头都识别；模板内以 `#` 开头的示例行不会被导入，页面上同一条示例以红字展示。实时同步模板按名称引用源/目标连接、消息队列目标与 Redis 目标，`enabled=true`（或「是 / 启用」）的行导入后立即启动，启动失败会保留为已停止并在错误列表说明。
- 实时同步模板默认下载为 **Excel（.xlsx）**：源类型 / 目标类型 / 初始位点 / 捕获策略 / 启用五列带下拉选择框，捕获策略下拉是中文（轮询 / 全量比对 / Binlog CDC / LogMiner CDC / PostgreSQL 逻辑解码 / SQL Server CDC / YStream CDC），导入时中文与英文枚举名都认；`?format=csv` 仍可下载旧版纯文本模板，导入同时接受 .csv 与 .xlsx。示例行把所有列都填了参考值。
- 实时同步任务详情页提供「导出配置 CSV」：把当前项目导成一行与模板同列的 CSV（表 / 视图按分号拼接），改一改就能再导入，或照着这行批量拼其余的表；几千张表不必在页面上逐表勾选，也可用【实时同步任务 → 批量】向导按源/目标连接与任务数自动分箱全部表。表 / 视图列以分号或逗号分隔，**表名本身含分号或逗号时无法经 CSV 通道往返**（会被拆成两个名字），这类表请在表单里勾选。
- 数据库连接页内分「源连接 / 目标连接」两个 Tab，各自有名称搜索和分页。
- 编码与上限：导入接受 UTF-8（含 BOM）与中文 Windows Excel 另存出的 GBK/ANSI 文件；单个文件最多 5000 行，服务端边读边计数，超限立即失败。导出的 CSV 中若单元格以 `= + - @` 开头会加一个 `'` 前缀防止 Excel 执行公式，再次导入时该前缀自动还原。

## 列清洗规则

- 在写入目标库之前处理字符串列，源库数据不受影响；按「表 + 列」配置，大小写不敏感。
- 同一张表内按保存顺序执行；全量、增量轮询与 CDC 回放走同一套规则，数字与日期原样通过。
- 常用规则：TRIM、UPPER、LOWER、BLANK_TO_NULL。
- 需要参数的规则：STRIP_PREFIX、STRIP_SUFFIX、REGEX_REPLACE（正则按 Java 语义在保存时校验）。

## 掩码与哈希

- MASK_PHONE、MASK_ID_CARD、MASK_BANK_CARD、MASK_NAME、MASK_EMAIL 保留格式，长度基本不变。
- HASH_SHA256 输出固定 64 位十六进制摘要，确定性，可带盐；盐只防跨系统碰撞，不能防字典攻击。
- 目标列长度不足 64 会在写入时报错。
- 掩码与哈希只改写目标库；主键、游标或核对列被改写后，无法再用目标值回源定位。

## 连接与驱动

除 GBase、神通、GaussDB、SAP HANA、ClickHouse、Hive、Impala、TDengine、Apache IoTDB、
Elasticsearch、MongoDB 外，驱动随包内置。这些厂商需要自备 JDBC jar 并在连接表单里填写 jar 路径；驱动类名
不同可在同一张卡片覆盖。

## TDengine 与时序数据

- 只走 WebSocket（6041）；需自备官方 `taos-jdbcdriver-3.10.0-dist.jar`（`-dist` 包含 Netty
  等依赖，普通 jar 会缺类），连接必须写明数据库名。
- 实时同步里只作「源」，没有日志 CDC：只有轮询 / 全表比对，看不到窗口内被覆盖或删除的中间
  过程。开启「同步删除」且表在行数上限内时，按主键比对仍可清理目标端多余的行。
- 主键与游标：无声明主键时 `ts` 唯一；超级表按 `ts + 主键 + TAG` 定位，子表不单独列举。
  游标列要手工指定（通常是 `ts`）；时间戳水位用 `LAST(列)`（TDengine 拒绝 TIMESTAMP 的
  `MAX`/`MIN`），整型 / 字符游标仍用 `MAX`。
- 写入 TDengine 只能走 ETL，且目标表必须事先存在（普通表或子表），或在「前置 SQL」里自建；
  Jync 不会自动建表，超级表不能作目标，ETL 也不支持 UPSERT 模式。
- 范围覆盖的删除条件必须带 `ts` 时间窗，否则 TDengine 拒绝整轮删除（该轮不会写入任何行）；
  「覆盖」模式的整表删除可用。
- 不要把 `DECIMAL` 列用作 ETL 目标列：3.3.6 服务端配 3.10.0 / 3.8.4 驱动会把十进制按文本
  发出、服务端按二进制解码，写入错误数值且不报错。建表请改用 `DOUBLE`（有精度损失）或换用
  已修复的服务端 / 驱动组合。
- `BINARY` 与 `VARCHAR` 在驱动层不可区分，按文本读取（非 UTF-8 字节会损坏），二进制保真请用
  `VARBINARY`；`BIGINT UNSIGNED` 映射为 `DECIMAL(20,0)`，`GEOMETRY` 映射为 `VARBINARY`。
- 没有二级索引（索引只能建在 TAG 上）；游标列不是主键前导列时，每次增量读取都是全表扫描。
  没有事务，失败重跑可能留下部分数据。
- 版本基线：服务端 3.3.6 社区版 + 驱动 3.10.0，其他组合未验证。

## Apache IoTDB（表模型轮询源与 ETL 目标）

- 仅 2.0 表模型：JDBC URL 必须带 `sql_dialect=table`，默认 RPC 端口 6667；树模型与 1.x 不支持。
  需自备 `iotdb-jdbc-2.0.10-jar-with-dependencies.jar`（普通 jar 缺 Thrift / TsFile 依赖），连接必须写明数据库名。
- 实时同步只作源，没有日志 CDC，只有轮询与全表比对；ETL 可作源或 **APPEND 目标**。
  开启同步删除且表在行数上限内时，可按主键清理目标端多余的行。
- ETL 目标只支持 APPEND：目标表须预先存在（或在「前置 SQL」中自行建表），Jync 不生成 IoTDB 表 DDL；
  UPSERT、OVERWRITE、RANGE_OVERWRITE 会被明确拒绝。IoTDB 对同一 `(time, TAG)` 的 INSERT 是覆盖而非报错，
  也没有事务回滚，后续段失败会留下已提交段的数据，重跑依赖同 `(time, TAG)` 覆盖收敛。
  多比特 BIT 按 INT64 精确写入，超出有符号 64 位范围会被拒绝；DECIMAL/NUMERIC 转为 DOUBLE 可能舍入，
  需要无损十进制时在取数 SQL 中 CAST 成 STRING 写入 STRING/TEXT 字段，或缩放成整数；TIME 需 CAST 为支持的类型。
  驱动把目标列都报成 `isWritable=false`，Jync 对 IoTDB 目标不按该标志过滤列。APPEND 批会合并成参数化
  多行 `INSERT`，列名按 IoTDB 双引号规则引用（取数列标签仍须是 ETL 普通标识符）；每段受批量大小和最多 20,000 个绑定参数约束，宽表自动缩短段。
- 行身份是 `time` + 全部 TAG 列；修改 TAG 等于换一台设备。游标列要手工指定（通常是 TIME 列），
  时间游标看不到旧时间点被覆盖或改写，需要全表比对 / 内容校验。`MAX(time)` 与窗口函数在 2.0.10 可用。
- TAG 不能为空：空 TAG 无法写入关系型主键，全量装载前会检查和增量逐行检查，失败时报告表名和列名，不会静默漏行。TIMESTAMP / DATE 字段的 SQL NULL 会保留为 NULL，真实的 1970-01-01 零点不会被误清空。
- STRING 没有长度：TAG 主键列按有界 VARCHAR 映射，所有 TAG 共享 240 字符预算（单 TAG 240，两个各 120；SQL Server NVARCHAR 按 UTF-16 码元计数）。TAG 超长时读取失败并报告列名和字符数，不截断；非主键 STRING / TEXT 按无界文本读取。
- 类型映射：`STRING` / `TEXT` 为文本，`INT32` → INTEGER，`INT64` → BIGINT，`FLOAT` → REAL，
  `DOUBLE` → DOUBLE，`BOOLEAN` → BOOLEAN，`DATE` → DATE，`TIMESTAMP` → TIMESTAMP，`BLOB` → BLOB；
  未知类型按文本读取。驱动不支持 `getCharacterStream` / `getBinaryStream`，大文本与 `BLOB` 整值读取，超大值注意内存。
- 驱动拒绝 `setObject(LocalDateTime)` 与 `getObject(idx, LocalDateTime.class)`，时间值按 `Timestamp` 读写；
  `getCatalog()` 返回产品名而不是库名，默认库来自 `SHOW CURRENT_DATABASE`，主键来自 `DESC` / `information_schema.columns` 的 Category（批量读取优先一次查询 `information_schema.columns`，失败回退逐表 `DESC`）。
- 只支持毫秒精度：同步读取、ETL 源和 ETL 目标都会检查服务端的 `timestamp_precision`（`SHOW VARIABLES`，无 SYSTEM 权限时回退到 `now()` 的时间量级），`us` 或 `ns` 会被拒绝并提示改为 `ms`。
- 版本基线：服务端与驱动 2.0.10。

## 用户角色与权限

- 内置 admin（系统管理员）、ops（运维）、view（访客），初始密码都是 123456，首次登录强制改密。
- admin 拥有全部资源与系统配置；ops 可查看全部资源，写操作只限自己名下的资源，不能进入
  系统配置、外部认证、告警、审计、AI 配置与配置包；view 只读。
- 所有写操作都是 POST，要求管理员或运维；访客构造请求也会被拒。
- 归属按创建者账号记录；升级前创建的资源没有归属，运维只读且不能在新任务里引用。

## 外部认证与统一认证

「配置管理 → 外部认证」支持三种方式，同一时刻只生效一种：
- 账号密码：门户提供登录 API，Jync 能访问该 API，支持表单或 JSON 与字段映射。
- 网关头：网关已完成登录并注入身份头；只信任 app.security.trusted-proxies 内的直接对端。
- 票据：登录中心签发一次性 ticket；只接受 http(s)，不跟随重定向。
外部用户只保留会话，不写入 app_user，没有本地密码与改密入口。

## 忘记密码与本地应急登录

- 忘记密码无法找回：删除 app_user 对应行后重启会重新种入初始账号。
- 本地账号默认保留为应急入口 /login/local；关闭前必须先启用并配置好外部认证。
- 关闭本地登录后 POST /login 也会被拒绝。
- 恢复：以 JYN_RESET_LOGIN=true 启动一次（等价 app.login.reset-on-startup: true），
  修好外部配置后去掉变量并改回 false 重启。

## HTTPS 方式一：反向代理终止 TLS

- Jync 只监听本机 8080，由 Nginx、网关或云负载均衡终止 TLS，明文只存在于代理到 Jync 的内网段。
- 代理必须转发 Host、X-Forwarded-For、X-Forwarded-Proto。
- 设置 app.security.trusted-proxies（或 JYN_TRUSTED_PROXIES），否则代理来的请求会被当明文直连。
- 打开 app.security.require-https（或 JYN_REQUIRE_HTTPS=true），会话 Cookie 设 Secure：
  JYN_COOKIE_SECURE=true。
- 在「配置管理 → 系统信息」确认「连接加密」显示 HTTPS 已加密。
- 不要开启 server.forward-headers-strategy=framework，否则客户端可伪造来源地址。
- **国密 TLS（TLCP）不内置**：由国密网关 / 国密 nginx 在前端终止（双证书在网关侧），
  向后转发时 Jync 侧配置与反向代理方式完全相同（trusted-proxies / require-https /
  Secure Cookie 不变，网关要传 X-Forwarded-Proto: https）。应用内 TLS 只支持标准 TLS。
  连接密码等存储加密默认 AES-256-GCM，可在「系统配置 → 安全加固」切换为 SM4-GCM / SM3 国密套件。

## HTTPS 方式二：应用内证书

- 进入「配置管理 → 系统配置 → TLS 证书」，选择「PEM 证书」或「密钥库（PKCS#12/JKS）」。
- PEM 要求证书链按服务器证书在前排列，私钥为无口令的 PKCS#8/PKCS#1，并会校验私钥与证书配对。
- 密钥库的口令必须同时能打开库和私钥；单文件上限 5MB，证书过期或未生效会被拒绝。
- 填写 HTTPS 端口（默认 8443），可勾选把 HTTP 重定向到 HTTPS；保存后必须重启才生效。
- 也可以用配置文件 app.tls.keystore-path / app.tls.pem-cert-path 或 JYN_TLS_* 接管，页面变为只读。
- 启动失败时可用 JYN_TLS_ENABLED=false 救回实例。

## 强制 HTTPS 与安全响应头

- app.security.require-https 默认 false；开启后判定为非 TLS 的请求直接返回 403。
- 两个例外：不带 Cookie 的 GET /login（健康探针），以及尚无可用 HTTPS 端点时的回环应急通道。
- 直接暴露 8080 又没上传证书时不要开启强制 HTTPS，否则除本机回环外全部 403。
- HTTPS 生效时响应带 HSTS；所有响应带 CSP、Referrer-Policy、Permissions-Policy 与 X-Frame-Options。
- 嵌入 iframe 需要 HTTPS，并同时设置 JYN_COOKIE_SECURE=true 与 JYN_COOKIE_SAME_SITE=None。

- **安全加固页签（系统配置）**：连接信息三档脱敏、加密套件（AES/SM4）、口令策略（最短长度、大小写数字符号、轮换天数、禁用最近 N 个旧口令）、单用户并发会话上限、双因素（TOTP：关闭/允许/强制，用户在「双因素认证」页自助注册，可显示恢复码）、审计哈希链（自开启时刻起可校验未改动）、审计日志外送（syslog UDP/TCP 或 HTTP JSON）。所有项默认等于旧行为，一键「套用等保三级推荐基线」可把口令、会话、审计链、脱敏一次性收紧；基线自检卡逐项显示已满足/未启用，但不代表"已符合等保三级"。
- **连接信息脱敏（安全加固）**：系统配置 → 安全加固 可把连接信息展示设为「完整 / 脱敏 / 严格」。脱敏后数据库连接 / Redis 与消息队列目标列表、项目详情中的目标卡片、性能页头部、Kafka 源项目页、只读 API 与诊断包里的主机、端口与账号只显示部分内容（如 `10.20.*.*:****`），编辑表单仍显示真实值；列表行上的「暂时显示」回显一次并写入审计 `CONNECTION_DETAILS_REVEAL`；严格档列表不提供揭示入口，真实地址只在编辑页可见；viewer 角色无论设置哪一档都只看脱敏值。
- **国密一期（SM4/SM3）**：系统配置 → 安全加固 的「加密套件」可直接切换（默认 AES-256-GCM / SHA-256，切到国密即 SM4-GCM / SM3，保存后下一次写入生效，无需重启；application.yml 的 `sync.crypto-suite` 只作默认值）。新写入的连接密码 / AI 密钥用 SM4-GCM（`enc:sm4:` 前缀），API 令牌摘要用 SM3，Webhook 额外发出 `X-Jync-Signature-V2: sm3=…` 并行签名头（旧 SHA-256 头保留）；存量 `enc:` 值与旧令牌两种套件下都能读，切换无需迁移数据。SM2 未使用，国密 TLS 不在应用内终结（由前置网关承担）。

## 元数据库迁移与配置包

- 元数据默认存在内置 H2 文件；换 MySQL / PostgreSQL / Oracle 时，只改 SPRING_DATASOURCE_* 不够。
- 流程：旧实例「配置管理 → 系统配置 → 配置包」输入口令导出（可勾选同步进度与游标；ETL 工作流随任务一起导出，节点任务 id 在导入时重映射）→ 停旧实例
  → 配置新库的 SPRING_DATASOURCE_* 与 SYNC_CRYPTO_* → 启动新实例 → 导入配置包，无需再重启。
- 目标库的配置与状态表（含 `etl_workflow*`）必须为空；用户按用户名合并，导入后必须至少还有一个管理员。
- 包用 AES-256-GCM 加密，口令至少 8 位，单包 ≤ 20MB；包里携带旧加密密钥，导入后请销毁。源实例切到国密（SM4-GCM）后写入的敏感值按 `enc:sm4:` 前缀识别，导入时用包内源密钥解密、按目标套件重加密——AES 与国密实例之间可双向导入。
- 不进包：变更日志、审计、性能采样、运行历史、分块断点、TLS 证书。
- 导入会重新分配项目 id，且不恢复「基线已完成」标记：CDC 项目首次启动会重新做一次全量加载。
  PG 复制槽名只含 project id、YStream 服务名带随机后缀，换库后旧槽/旧服务必须手工清理，
  否则新实例可能接到仍在运行的旧槽上；迁移前先停掉旧实例的 CDC。

## 启动 jync.jar 或 Docker 时指定外部元数据库

不设置 `SPRING_DATASOURCE_*` 时，Jync 使用内置 H2（默认 `./data/jync.mv.db`）；生产环境建议换成外部库：MySQL 8 / PostgreSQL 16 / Oracle 23 / 达梦 DM8 / 崖山 YashanDB 23 / 人大金仓 KingbaseES V9（PG 兼容模式）/ GaussDB（含 openGauss）。

### jync.jar 启动

先在目标数据库创建空库和账号。MySQL 示例：

```sql
CREATE DATABASE jync CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
```

启动前设置环境变量，再用 JDK 17 运行：

```bash
export SPRING_DATASOURCE_URL='jdbc:mysql://db:3306/jync?useSSL=true&serverTimezone=Asia/Shanghai'
export SPRING_DATASOURCE_USERNAME='jync'
export SPRING_DATASOURCE_PASSWORD='change-me'
export SPRING_DATASOURCE_DRIVER_CLASS_NAME='com.mysql.cj.jdbc.Driver'
export SYNC_CRYPTO_PASSWORD='a-long-random-secret'
export SYNC_CRYPTO_SALT='0123456789abcdef'  # 偶数位十六进制
java -jar jync.jar
```

`SYNC_CRYPTO_SALT` 必须是偶数位十六进制字符串；示例值上线前要换掉。PostgreSQL 的 URL 例如 `jdbc:postgresql://db:5432/jync`，驱动为 `org.postgresql.Driver`；Oracle 可用 `jdbc:oracle:thin:@//db:1521/FREEPDB1`，驱动为 `oracle.jdbc.OracleDriver`。新库的表由 `ddl-auto: update` 自动创建；不是只改 URL 就会带上旧数据，已有 H2 数据要按上一节导出配置包再导入。`SYNC_CRYPTO_PASSWORD/SALT` 必须显式设置并长期保持不变；`/app/data` 仍建议挂载，用于 TLS 证书和备份。

### Docker / Compose 启动

Jync 镜像只包含应用和 JDBC 驱动，不包含 MySQL / PostgreSQL / Oracle 数据库服务。仓库提供三个外部元数据库示例：

```bash
docker compose -f deploy/docker-compose.mysql.yml up -d --build
# 也可换成 postgres 或 oracle 示例
```

示例会同时启动数据库和 Jync，并已通过 `SPRING_DATASOURCE_*` 指向数据库；生产使用已有数据库时，可以删掉数据库服务，只保留 Jync 并改这些变量。若直接 `docker run`：

```bash
docker run -d --name jync -p 8080:8080 \
  -e SPRING_DATASOURCE_URL='jdbc:mysql://db:3306/jync?useSSL=true&serverTimezone=Asia/Shanghai' \
  -e SPRING_DATASOURCE_USERNAME=jync \
  -e SPRING_DATASOURCE_PASSWORD=change-me \
  -e SPRING_DATASOURCE_DRIVER_CLASS_NAME=com.mysql.cj.jdbc.Driver \
  -e SYNC_CRYPTO_PASSWORD=a-long-random-secret \
  -e SYNC_CRYPTO_SALT=0123456789abcdef \
  -v jync-data:/app/data -v jync-logs:/app/logs \
  vfaner/jync:latest
```

修改 Compose 的环境变量后要执行 `docker compose up -d` 重建容器（`restart` 不会重新读取环境变量）。旧实例已有数据时，先在旧实例导出配置包，启动新实例后再导入；不要直接删除 H2 文件当作迁移。

## 备份、升级与数据目录

- 升级前备份整个数据目录（默认 ./data，容器内 /app/data），其中包含 H2 元数据库与 data/tls 证书。
- 元数据表结构由 ddl-auto: update 自动演进，不需要手工迁移（PostgreSQL 元数据库的 `oid` → `text` 转换见下节）。
- Docker 换镜像标签重建容器即可，数据卷不动；K8s 改组 kustomization 的 newTag。
- 停机期间源库的变更由游标或 CDC 位点在重启后自动补齐。
- 不要自行更换内嵌 H2 的版本：内置 H2 为 2.3.232（写格式 3），v2.8.0 起已移除 2.1 旧引擎与首启自动迁移器；仍为 2.1 格式的存量库请先用 v2.7.2–v2.7.6 启动迁移，或从旧版本导出配置包后导入新版本。

## 元数据库支持（达梦 / GaussDB / 崖山 / 金仓）

- 外部元数据库支持 H2（默认）、MySQL 8、PostgreSQL 16、Oracle 23、达梦 DM8、崖山 YashanDB 23、人大金仓 KingbaseES V9（PG 兼容模式）、GaussDB（含 openGauss）。
- 达梦、openGauss、崖山（`jdbc:yasdb:` 前缀）与金仓（`jdbc:kingbase8:` 前缀）的驱动随包，方言按 URL 前缀自动选定；商业 GaussDB 需把 `gaussdbjdbc.jar` 放到服务器，设置 `SYNC_METADATA_DRIVER_JAR`（jar 内有多个驱动时再设 `SYNC_METADATA_DRIVER_CLASS`），Jync 会在 DataSource 创建前加载它，不需要改启动脚本的 classpath。
- 达梦 / GaussDB 元数据库使用内置的 `JyncDmDialect` / `JyncGaussDialect`，首次启动自动建表，升级时 `ddl-auto: update` 自动演进；枚举 CHECK 会在启动时清理。
- 崖山使用内置 `JyncYasDialect`（Oracle 19 语义）：崖山驱动写时间戳会忽略 UTC 日历、按 JVM 时区换算，方言层改用普通 `timestamp(6)` 列 + `LocalDateTime` 字面绑定，保证库内墙钟始终为 UTC，看板/性能页的 SQL 分桶不受服务器与会话时区影响。
- 金仓实例必须以 PG 兼容模式初始化（容器镜像需 `DB_MODE=pg` 且 `ENABLE_CI=no`），产品名 KingbaseES 按前缀钉到 PostgreSQL 方言，其余行为与 PostgreSQL 元数据库一致。
- 共享会话（`SYNC_CLUSTER_SHARED_SESSIONS`）暂不支持达梦 / GaussDB / 崖山 / 金仓，请保持默认内存会话。
- 从 H2 或旧元数据库迁移到这些库，仍用「系统管理 → 系统配置 → 配置包」导出/导入。

## PostgreSQL 元数据库升级

- 旧版本的 PostgreSQL 元数据库把 `@Lob String` 存成 `oid` 大对象，读取要求连接在事务中；当前版本存 `text`，并在应用启动、Hibernate 建表之前自动把旧 `oid` 列转换为 `text`，保留内容并清理旧大对象（升级前先停掉所有实例）。
- 这是**非滚动升级**：升级前必须停止所有 Jync 实例。检测到其他节点仍有心跳时，新版本会拒绝启动并提示先停全部实例。
- 转换失败会拒绝启动，并给出失败的表 / 列和手工 `ALTER TABLE ... USING convert_from(lo_get(...), ...)` 语句；不会让 Hibernate 用不带 `USING` 的 `ALTER ... TYPE text` 覆盖数据。
- H2 / MySQL / Oracle 元数据库不需要这一步；升级前仍建议备份元数据库与 data 目录。
- 之前用 `spring.datasource.hikari.auto-commit: false` 绕过该问题的部署，升级后可以删除；它不是正式修复，并且会让启动期非事务 `JdbcTemplate` 写入在连接归还时被回滚。

## 通知设置（原「告警通知」）

菜单已更名为「通知设置」（配置管理 → 通知设置）。告警部分支持同步失败、轮询卡死、项目未运行、CDC 停摆、CDC 消费滞后、数据漂移、连接健康、
PG slot 积压、DDL 被跳过（CDC 遇到无法自动执行的 DDL）、CDC 目标端已修复，以及 ETL 任务/批次
失败、超时、长时间未成功、部分成功，和 ETL 工作流运行失败 / 定时工作流超过 24 小时无运行记录
（与工作流列表同一条批量查询评估；取消的运行不算失败）。CDC 消费滞后在
事件延迟或仍有活动但位点停滞连续三次评估后触发；空闲源不会因位点年龄误报。
同步/CDC/ETL/迁移失败的错误里如果带空间不足信息（Oracle `ORA-01653/01654/00257/19809`、MySQL `1114/1021`、SQL Server `1105/9002`、PostgreSQL `53100`、中文“表空间不足”等），告警正文会直接说明“数据库空间不足”并提示清理源/目标库表空间或磁盘；没有独立的表空间巡检。
页面按「告警分类 / Webhook 通知 / 邮件通知」三个页签分组（同一个表单，保存一次写入全部
字段）：总开关、消息语言与重复提醒间隔在页签之上的通用卡里，对两个通道同时生效；分类开关
在宽屏排成多列、窄屏回落单列；各通道的「发送测试」按钮在对应页签内。重复提醒间隔 0 = 只发首次和恢复；
5–1440 分钟会重复提醒，长期未恢复时间隔逐步拉长（每连续 8 个基础间隔翻倍，最多 16 倍且不超过 24 小时）。
关闭通知总开关会清理活动中的条件告警状态：重新打开时故障仍在就重新按首次通知，已恢复则不补发恢复消息。
Webhook 通道支持通用 JSON、钉钉、企业微信、飞书；可设置冷却时间与恢复通知。Webhook 地址与加签密钥均加密存储，并按「系统配置 → 安全加固 → 连接信息展示」级别掩码回显（脱敏隐藏 ? 之后、严格只显示协议头）；掩码形态原样保存视为未修改，可直接编辑或勾选清除。
默认拒绝指向本机或内网的 Webhook（alert.webhook.allow-private=false），发到内网聊天服务时再打开。
另有独立的**邮件通道**（可与 Webhook 同时开启或单独使用）：在告警页填 SMTP 服务器、端口
（留空按传输安全方式取 25 / 465 / 587）、传输安全（无加密 / SSL / STARTTLS，STARTTLS 强制升级成功
才发送）、用户名、密码或授权码、发件地址与最多 20 个收件人；内网匿名中继可不填用户名密码。
SMTP 密码加密存储、不回显、留空表示保留、可勾选清除；「发送测试」在字段为掩码或留空时自动使用已保存值。两个通道各自
异步投递并各记「最近一次投递」结果，任一通道故障不影响另一个；「发送测试邮件」按钮用当前表单
（密码留空时用已存密码）立即验证。Webhook/邮件对超时、连接失败和 5xx 自动重试 2 次（约 2 秒、5 秒后）；4xx、
认证失败和平台拒绝（签名/关键词错误）不重试。每个通道队列上限 128，满了会丢弃并在「最近一次投递」显示原因。邮件正文与 Webhook 文本一致，主题固定为「【Jync】告警」，
语言跟随告警语言设置。

新增「完成通知」页签（默认全关）：只对"有明确终点"的动作发成功通知——基线完成、ETL 运行成功、工作流运行成功、有变更或失败的同步周期结束；实时同步的日常成功周期不通知（避免刷屏），失败结果仍走「告警分类」。完成通知复用同一 Webhook/邮件通道、消息模板（`{kind}`=完成）与加签密钥。面向程序的签名 JSON 订阅仍在「开放集成 → Webhook 推送」，与通知设置相互独立。

## 审计日志

「日志管理 → 审计日志」默认只增不删，任何账号都不能修改记录；管理员可以按日期选择性清理
（删除所选日期当天及之前的记录，今天的记录始终保留，因此不存在一次清空），清理动作本身会再记
一条审计（操作人、截止日期、条数），所以痕迹删不掉。
记录登录成功/失败与来源、任务与连接的新增/修改/删除、强制解锁、捕获策略切换、CDC 基线重建、
变更日志、审计日志、系统日志归档以及 ETL / 迁移运行历史的按日期清理、专属迁移与 ETL 的写操作、配置包导入导出、诊断包导出、AI 助手提问等。
每条含时间、操作人、动作与详情，可按动作与用户筛选，并支持按时间范围（闭区间，含当天）过滤，
分页链接保留筛选条件；合规审计时用它还原「谁在何时改了什么」。ETL 工作流的保存/删除/手动运行/
取消/导入也在审计范围内。
「日志管理 → 变更日志」同样按日期删除：实时同步视图按项目 / 仅失败筛选；ETL 任务运行、
ETL 批次运行、专属迁移三个 tab 各自按当前筛选清理（迁移会连同索引明细，RUNNING 执行保留），
未完成的 DDL 任务属于待办不会被删除。「日志管理 → 系统日志」管理员也可按日期删除已滚动的归档文件（文件名带
日期），正在写入的 jync.log 与 .tmp 不受影响；这次清理同样会记入审计。
保留期默认：变更日志与审计日志各 180 天（sync.change-log-retention-days /
sync.audit-retention-days，每小时自动清理，设 0 关闭）；ETL 任务/批次运行历史默认 180 天
（sync.etl.history-retention-days，每日清理，设 0 关闭）；ETL 工作流运行（含节点行）与专属迁移运行
默认也是 180 天（sync.etl.workflow-retention-days / sync.migration.history-retention-days，
每日清理，RUNNING 不删）。这些数值显示在【设置】页（同步默认值卡片），并写入诊断包
config/sync-settings.json；系统日志滚动保留 30 天
（logging.logback.rollingpolicy.max-history，另有单文件 10MB 与总量 500MB 上限）。

## 诊断包与技术支持

「系统配置 → 诊断包」下载一个 zip：程序版本、配置结构、同步进度、最近变更、操作审计与日志尾部，
另附 manifest.json 记录每个条目的字节数与 SHA-256。密码、加密密文、含凭据的连接地址、游标值
与 CDC 布局签名不会包含；自由文本经过脱敏。整包上限 10MB，超限返回 413 并提示减少日志或最近记录。
包内仍可能含业务信息，请按敏感文件处理；报障时附上诊断包、复现步骤与任务名。

## Prometheus 指标接入

- 设置 metrics.prometheus-token（或环境变量 JYN_METRICS_TOKEN）后，可抓取
  GET /api/metrics/prometheus；token 留空时端点关闭。
- 认证用 Authorization: Bearer <token>，这是唯一门槛，抓取端不需要 Jync 会话。
- 应用内采样与 Prometheus 端点互不影响；关闭采样不影响同步链路。
- 内网没有 Prometheus 时，任务详情「性能」页与数据库性能页已覆盖日常观察。

## 检查更新与一键升级

- 「系统信息」与导航圆点会检查新版本：GitHub 优先，超时或失败自动改查 Gitee（app.gitee-url）。
- 成功结果缓存 10 分钟、失败 1 分钟；版本号相同也会比对安装包摘要，只有证明不同才提示。
- 纯内网两个平台都访问不了时，在「系统配置 → 更新检查」关闭，导航圆点与升级提醒随之消失；
  配置文件里显式赋值后该开关变为只读。
- 一键升级下载新版 jync.jar（Gitee 附件超 100MB 时按 part 分片下载）并校验，替换当前文件，
  旧文件保留为 jync.jar.bak；随后需重启生效，重启会中断运行中的同步任务，建议选空闲时段。
- 容器部署不能替换镜像内的 jar：拉取新镜像标签后重建容器，数据卷（/app/data）保持不动。
  AI 助手的 runtime_info 能回答当前版本、最新版本与部署方式，但不会代执行升级或重启。

## 常见排查

- 任务显示运行但进度不动：看详情页的活动周期与「距上次进展」分钟数，超过阈值会标记卡住。
- 行数对不上：先在预览页核对两侧 COUNT(*)，再检查游标列是否单调、是否有未提交事务。
- CDC 延迟上涨或停摆：检查源库日志保留时间、消费者位点与网络；位点过期或错误状态停住时按「CDC 停摆与重建基线」处理。
  面板的延迟是「最近一个已应用变更在源库产生的时刻」到本机处理时刻之差，源库空闲不会增长；
  SQL Server CDC 按提交 LSN 查 cdc.lsn_time_mapping 采样，映射行已被清理时保持上一次采样。
- 重建基线后两侧仍对不上：重建本身不删行；要清掉源端已删除的行需开启「同步删除」并满足主键与行数上限；由 Jync 之外作业生成的报表表不归基线管理。
- 连接测试失败：确认端口、账号权限与防火墙；自备驱动时确认 jar 路径与驱动类名。
- 全量慢：先看吞吐日志的 query/read/write/commit 占比，再按对应方向调参。
- 页面 403：多为开了强制 HTTPS 但请求仍是明文，检查代理头与 trusted-proxies。
- 保存证书后 HTTPS 页面打不开：连接器只在启动时加载证书，重启 Jync 并确认 HTTPS 端口已放行。
- 开启 SSO 后登录循环：/login/local 本地登录仍可用；配置改坏了可用 JYN_RESET_LOGIN=true 启动
  恢复，恢复后立即改回。

## AI 配置

「配置管理 → AI 配置」维护模型端点，同一时刻只有一个启用；密钥与数据库密码一样加密存储，
编辑时留空表示保留原密钥。
- 协议：OpenAI 兼容（自建与多数国产端点）、Anthropic、Ollama（兼容层）、Ollama（原生接口）；
  保存前可「探测连通性」，尽早发现填错。
- 参数：Base URL、模型名、最大 token（长存储过程要留足）、超时秒数、深度思考（默认跟随；
  本地推理模型不关会把预算花在思考上，正文可能为空）。最大 token 与深度思考主要影响
  「存储过程转换」；运维助手每次回答使用固定的短回复预算，不读这里的最大 token 设置。
- 用途一：存储过程转换的 AI 草稿。用途二：悬浮运维助手，只在存在启用供应商时出现。
- 探测与转换都会请求你配置的端点，转换还会带上存储过程源码；内网或有合规要求的部署请优先接
  本地/自建端点。没有启用供应商时不产生任何外部请求；sync.ai.enabled=false 彻底移除该功能。

## 钉钉/飞书机器人只读问答（聊天入口）

- 开关与凭证：「系统配置 → 诊断与开关 → AI 聊天机器人（钉钉）」页面配置（保存到元数据库，AppSecret 加密存储、掩码回显），未保存过的项回落 `sync.ai.bridge.*`；钉钉开放平台把机器人的「消息接收地址」配置为 `POST /api/integrations/dingtalk/robot`，回调需公网可达（建议 HTTPS + 反向代理限流）。群自定义机器人不能接收消息，必须是企业内部应用机器人。
- 安全：入口是公开路径，只信钉钉签名（`timestamp` 头 + `Base64(HMAC-SHA256(timestamp + "\n" + appSecret))`，时间戳超过 1 小时拒绝，验签失败按来源 IP 限流且请求体不超过 64KB）；回发地址必须是钉钉官方域。`allowed-conversations`（conversationId 或 senderStaffId，逗号分隔）留空=拒绝所有会话，必须显式放行；每个会话每分钟最多 `rate-limit-per-minute` 条（默认 6）；同一 msgId 在单节点内去重（钉钉会重试；多实例部署时重复消息可能被另一节点各答一次）。
- 只读保证：该入口以 viewer 身份提问，且工具集按显式只读标记再过滤一层——只有 `ReadOnlyTool` 工具对聊天入口可见，写工具默认不可见、即使模型凭空给出也不会执行；涉及写操作的提问会收到「请到 Jync 页面操作」的提示。
- 交互：钉钉要求秒回，回调立即 200，答案在后台生成后经 `sessionWebhook` 回发（纯文本，超长截断）；
- 飞书入口：「系统配置 → 诊断与开关 → AI 聊天机器人（飞书）」配置 App ID、App Secret、Verification Token、Encrypt Key、白名单与限流（保存到元数据库，`sync.ai.bridge.feishu.*` 为默认值），回调 `POST /api/integrations/feishu/robot`；需在飞书开放平台启用自建应用机器人、订阅 `im.message.receive_v1` 并授予 `im:message` 等权限。配置 Encrypt Key 时校验 `X-Lark-Signature` 并用 AES-256-CBC 解密；回复固定调用 `https://open.feishu.cn/`（tenant_access_token 换取）。
- 限流或回答队列满时会异步回一条简短提示（提问过于频繁 / 当前排队较多）；前提：AI 端点已配置并启用；入站路径只记录被拒的会话 ID 与投递失败，不保存提问正文。

## AI 每日运维摘要（推送到通知通道）

- 开关：`sync.ai.digest-enabled`（默认关闭，AI 调用有成本）；时间：`sync.ai.digest-cron`（默认每天 09:30）。启用前提是 AI 端点已在「AI 配置」里配置并启用。
- 内容：过去 24 小时的项目状态（总数 / 启用 / 异常）、变更日志成败与失败集中的对象、未恢复告警、ETL 失败次数；由 AI 写成一段简短摘要（先用结论、再列异常、最后给一条建议），配一句汇总标题后推送到已配置的 **Webhook / 邮件**通道（沿用通知设置的格式与加签）。
- AI 不可用或调用失败时退回原始事实；投递采用同步确认，Webhook/邮件都失败时不写「当日已发送」标记（当天可手动重试）；没有配置任何通道时只记调试日志、同样不写标记。
- 每个元数据库每天最多发一次（`ai.digest.last-sent`），单节点内不会重复；多实例在同一时刻同时触发时可能各发一次（检查与写入非原子，按日粒度可接受）。管理员可随时手动触发：`POST /api/ai/digest`（管理端点，忽略当天已发送记录）。
- 摘要只读取 Jync 自身的状态数据，不查业务库内容；看到的项目名 / 表名与告警推送是同一批信息。

## 存储过程转换与 AI 草稿

在项目详情进入「转换复审」：列出源库的视图、存储过程与函数，先做机械转换（类型、函数与引号按
方言族映射），逐条对比原始定义与自动转换结果。
- 可以手工编辑并「保存为覆盖」，覆盖优先于自动转换，也可删除覆盖恢复自动转换；失效覆盖（对象
  已不在源库或已取消选中）仍保留，对象回来后重新生效。
- 启用 AI 供应商后可「用 AI 起草」，模型给的只是候选：要人工核对、可编辑保存，不会自动进入
  目标库；同一对象已缓存草稿时优先复用，避免重复计费。
- 「在目标库做语法检查」会用临时名创建后删除，只证明目标库接受这段 DDL，不证明行为一致；
  游标语义、异常处理、NULL 拼接等仍需用真实数据核对。
- 转换本身不写目标库；结构同步执行的是自动转换结果或你保存的覆盖。

## AI 运维助手能查什么

- 内嵌悬浮窗面向管理员与运维，可查项目运行状态、进度行数、最近失败、1 小时吞吐与延迟。
- 取证与执行优先级：实时状态/历史/指标/待办 → 先调用工具；产品规则 → search_docs；报错 →
  search_logs；文档和日志不足 → search_instance_code；最后才用通用经验（标明推断）。用户要求
  改设置时先调用对应 control_* / update_* 生成确认卡，不要只教用户去页面操作。
- 可查单个同步任务的详情（project_status）：两端连接的名称与类型、捕获策略、选中表数量、
  同步数据 / 结构 / 删除等开关、下次计划时间，以及运行状态与当前周期进度。目标为 Kafka /
  RocketMQ 时额外给出 topic 模板、key 模式、DELETE 格式、快照开关与安全协议；MQ 源会给出
  topic、消费组与初始位点；达梦 LogMiner 会给出 `dmSwitchArchiveOnDemand` 与空闲轮询间隔；
  一源多目标会列出 JDBC 与 Kafka 目标及各自是否为主目标。
- 可查 Kafka / RocketMQ 端点列表（list_kafka_targets）：id、名称、消息队列类型、topic 模板、
  key 模式、DELETE 格式、是否跳过初始快照、安全协议与归属；同一端点可作目标或项目源，
  不返回 broker 地址、SASL/SSL 密码或证书路径。
- 可查任务内每张表的同步状态（project_table_status）：COMPLETED 首次全量已完成并在增量
  （Jync 全量为 fullLoadPercent=100；外部基线表没有此值）；IN_PROGRESS 正在装载/可续传，
  或游标被清空、等待下一次全量
  （可能没有 fullLoadRowsCopied）；INCOMPLETE 首次全量未完成，或游标被清空、等待下一次
  全量；轮询任务在两次周期之间也可能暂时如此，不要只凭它断定任务已停止，要结合 running /
  租约 / 下次计划时间；NOT_STARTED 已勾选但还没有任何进度。每行同时给出 rowsSyncedTotal（累计同步行数：
  全量按复制行数，增量按实际变更，不是目标当前行数）、最近同步时间（全量进行中是最新检查点
  时间）、本次全量已拷贝行数与百分比、检查点更新时间；incrementalState 为 RUNNING /
  PAUSED / ERROR / LIMITED / WAITING，是项目级运行状态与表游标能力推断，不代表 CDC 单表
  已追平。可按表名子串或状态过滤；表很多时
  先给各状态计数，返回结果有上限并标记截断。任务在运行不代表每张表都已完成，未开始的表
  没有进度行，不能只凭任务状态推断。selectionKnown=false 表示旧配置没有明确的表清单，
  摘要只能基于已有进度行，回答时应说明「未开始表无法完整列出」。
- 可查本实例应用日志（search_logs）：按关键词、级别与滚动文件搜索，返回最近的匹配行；用于解释报错栈和“为什么失败”。
- 可查当前部署实例的代码/配置线索（search_instance_code）：搜索 jar 内 application.yml、i18n、AI 文档、模板、静态 JS 与 com.qqmu.jync 的 class 常量（错误消息/SQL/属性名）；不读取业务数据，也没有 .java 源码。
- 可查某个任务尚未收尾的 CDC DDL 待办（project_ddl_tasks）：最多 20 条，给出待办 id、表、
  状态（PENDING/FAILED）、是否已执行/已回放、目标 SQL、错误与受影响表；用于解释「为什么目标
  缺列 / 还需要回放」。
- 可查变更日志（CDC）运行态：连接状态、位点、最近错误、跳过 DDL 与列裁剪等计数，并区分
  「本节点持有消费者」与「消费者在其他节点或未运行」；一源多目标还会逐个返回 JDBC / Kafka
  目标的位点、积压、worker 状态与最近错误，Kafka 目标附带 topic 模板、key 模式和 DELETE 格式。
- 可对单个项目做变更日志前提自检（归档日志、binlog 格式与保留期、补充日志、复制/挖掘权限、
  server_id 冲突等），逐项列出不通过的原因；该自检会连接源库，一次对话最多执行 2 次，
  只能对自己有编辑权的任务执行（与页面上的自检按钮同一权限）。
- 可查当前生效的告警（同步失败、轮询卡死、CDC 停摆、数据漂移、连接不健康、PG slot 积压、
  DDL 被跳过）。
- 可查 ETL 任务状态（etl_status）：启用、调度方式（手动/定时）、是否批次成员（batchId）、
  目标类型与名称（数据库连接 / Kafka 目标）、是否运行/排队/其他节点执行、实时进度、最近结果
  与跳过列、下次触发时间；可按名称找任务，不传参数时列出最新 10 个，列表同样带 batchId。
- 可诊断单个 ETL 任务（diagnose_etl_task）：启用、调度方式、Cron 是否有效、是否在运行
  （含排队中与其他节点执行）、实时进度、源连接与目标（数据库或 Kafka）名称、最近结果
  与跳过列，以及最近 20 次运行
  的触发方式、耗时、读取/写入行数、取消/跳过标记和时间，用于区分「运行正常但没有新数据」
  与「一直失败」。结果里 batchId 非空表示它是批次成员，与同批次任务共享连接与调度。
- 可查最近 1–168 小时内失败或取消的 ETL 任务/批次运行（recent_etl_failures）：任务与批次
  按时间合并，跳过触发不计，取消会标注；错误摘要只对最新一次运行存在，并按对话语言显示。
- 可查 ETL 批次状态（etl_batch_status）：启用、Cron/手动、两端连接名与目标类型、成员数、是否在运行
  （含排队与其他节点）、成员完成数与实时行数、最近结果，以及最近 10 次批次运行的触发方式、
  耗时、成员成功/失败/跳过数与读写行数；用于回答「这个批次为什么没跑/跑到哪一张表」。
- 可查 ETL 工作流（DAG）列表（list_etl_workflows）：名称、Cron/手动、启用、是否有运行中的
  run、节点数，以及最近一次运行的状态/触发方式/开始结束时间；回答「工作流为什么没跑」先看这里，
  单次运行的逐节点状态去工作流监控页。
- 可列出专属迁移任务（list_migrations），并诊断单个任务（diagnose_migration）：迁移类型、
  两端连接名、启用状态、最近运行状态、当前索引、读写文档数与失败索引数。
- 可查最近 1 小时到 7 天内的失败记录（默认 24 小时，最多 20 条）：告警只看仍生效的问题，
  这里能看到凌晨失败、早上已恢复的短暂故障；可按任务过滤。
- 用户描述同步任务问题（停摆、数据对不上、反复失败、变慢）时，助手用一次 diagnose_project
  取齐任务状态、最近失败、生效告警、CDC 位点与关键开关（captureStrategy、syncDeletes、
  truncateBeforeInitialLoad、fullCompareMaxRows、deleteCompareMaxRows）；同时给出「最近一次
  变更」与「最近一次成功写入」的时间，用来区分没看到变更（读侧）与看到却写失败（写侧）。
  CDC 还会返回 `performance.diagnosis`：PURGED、CONSUMER_ELSEWHERE、BASELINE_RUNNING、
  POSITION_STALLED、TARGET_WRITE_SLOW、CATCHING_UP、HEALTHY；TARGET_WRITE_SLOW 且带
  suggestedBatchSize 时，可建议用 update_system_params 调大 `sync.cdc.apply-batch-size` 并生成确认卡，
  确认后本节点运行中的 CDC 下一批生效；`sync.batch-size` 只影响轮询/全量。
- 回答按「结论 → 依据 → 建议 → 可执行项」组织：可执行项对应运行态操作，以确认卡呈现，
  每张卡是一个可选方案，用户点「确认执行」才会生效；改任务配置、删目标表、重跑外部报表
  作业这类助手不能执行的动作会写成人工步骤，不会伪装成确认卡。
- 排障建议顺序：先看告警与最近失败，再看任务状态，再看变更日志运行态，必要时做前提自检，
  最后对照本知识库的前提与已知限制。数据对不上时，优先核对同步删除开关、全量比对上限与
  目标表是否由外部作业生成。
- 可查连接的数据库指标（1h / 24h）、连接列表、项目列表与 Kafka 目标列表，并核对单表两侧行数。
- 可解释单列类型映射（explain_type_mapping）：给定源/目标数据库类型、列 TYPE_NAME、JDBC 类型、长度/精度与可选源声明（如 MySQL COLUMN_TYPE），返回是否同族、目标建表类型、绑定 JDBC 类型以及源声明是否被原样保留；用于回答「同库/同类型会不会改字段类型、长度是否一样」，只读且不连接数据库。
- 可检索本知识库回答产品用法，并按描述生成新任务草稿，由用户确认后预填表单。
- 可查变更日志、审计日志、系统日志、指标与 ETL 运行历史（任务/批次）的实际保留期
  （log_retention），回答「日志保留多久」「旧记录为什么没了」；删除日志或运行历史本身仍是
  页面上的手工操作，助手不能代删。
- 可查当前运行版本、最新发布版本与更新状态、是否为容器部署（runtime_info），回答「是不是最新版」「怎么升级」「Docker 还是 jar」；升级、拉镜像与重启进程仍需人工执行。
- 管理员可查多实例集群（cluster_status）：登记开关与来源（配置文件 / 数据库 / 默认）、本节点别名与 ACTIVE / DRAINING 状态、登记节点列表（node-1 这类别名、版本、状态、心跳距今、在线 / 离线）以及当前同步 / ETL 执行租约（对象、持有节点别名、过期时间、是否有效）。用于回答「哪些实例在跑」「这个项目现在由哪个节点执行」「这个节点撤离了吗」「滚动升级到哪一步」。查询是只读的：开启登记、撤离节点、释放租约仍需在「系统管理 → 集群」页面或 drain 接口人工完成，助手不会生成这类确认卡。

## AI 运维助手的操作与边界

- 可执行运行态操作：启动 / 停止同步任务、立即同步一次、重建 CDC 基线、启用 / 停用 /
  立即运行 / 取消 ETL 任务（排队中的运行也能取消）、启用 / 停用 / 立即运行 / 取消专属
  迁移任务。助手只生成「确认卡」，
  不会直接执行；点「确认执行」后服务端按当前账号的角色与资源归属再校验一次——运维只能
  操作自己名下的资源，管理员可操作全部，访客不显示助手。重建基线会触发一次全量加载；
  多节点部署时必须在持有消费者租约的节点执行。没有可用 Cron 的迁移任务不能启用，已在
  运行的迁移不能重复立即运行，没有运行中的迁移也取消不了——这些前置条件在生成卡片前检查。
- 可调整任务级性能参数（update_project_params）：批量大小（1–20000）、全量并行度（1–8）、
  轮询间隔（≥200 毫秒，仅轮询 / 全表比对策略）、CDC 空闲轮询（≥50 毫秒，仅 LogMiner /
  PostgreSQL 逻辑复制 / SQL Server CDC / YStream）。任务必须已停止，运行中先生成「停止
  任务」卡；只对调用者有编辑权的任务生成卡片，管理员可操作全部。卡片逐项列出原值 → 新值，
  点「确认执行」后才落库，下次启动生效，并写入审计（字段与新值）。
- 可批量调整游标列（update_project_cursor）：columns 是「表名 → 游标字段」，空字段表示
  恢复自动识别；priority 是项目级有序优先级（最多 20 个）。只适用于增量轮询任务；日志
  CDC、全表比对和 Redis 目标不使用游标列。改动过游标列的表下次同步会重新全量，任务必须
  先停止；单张确认卡最多 20 项改动，更多请分多次。
- 可调整调度 Cron（update_project_schedule）：Cron 优先于轮询间隔，传空字符串会清空 Cron
  并回到轮询间隔；只适用于轮询 / 全表比对，日志 CDC 与 Redis 目标没有 Quartz 调度。
  Cron 按服务端 JVM 时区解释，页面显示的「下次触发」也是该时区。
- 可调整连接驱动参数（update_connection_params）：先用 connection_details 查看当前
  extraParams 与使用该连接的任务；只能增删改 extraParams（如 connectTimeout、socketTimeout、
  批处理与 keepalive 开关；set 设置、remove 删除，合计最多 20 项），不能改主机、端口、库名、账号、密码、自定义 URL、驱动 jar 或
  连接类型。连接可能被多个任务共用，调用者必须能编辑该连接且所有使用它的任务都已停止；
  若连接还被其他账号的任务使用，只有管理员可以通过助手修改。卡片列出旧值→新值和受影响任务。
- 管理员可查看 / 调整 26 项系统性能参数（system_params / update_system_params）：批量、
  fetch、chunk、chunk-target-bytes、自适应 chunk、重试次数、单表全量并行度、多表并发数、
  连接池上限、一源多目标上限、全量小表快路径阈值、同实例分页阈值、暂存合并阈值、
  结构元数据缓存间隔、CDC 应用批次/目标并行开关/worker 数（`sync.small-table-fast-path-*`、
  `sync.same-instance-chunk-*`、`sync.bulk-merge-min-rows`、`sync.structure-interval-ms`、
  `sync.cdc.apply-batch-size`、`sync.cdc.jdbc-parallel-apply`、
  `sync.cdc.jdbc-parallel-apply-workers`），以及增量并行阈值、增量 PG COPY 阈值、增量
  staging bulk 阈值和 ETL 批次并行度（`sync.incremental-parallel-min-rows`、
  `sync.incremental-pg-copy-min-rows`、`sync.incremental-bulk-min-rows`、
  `sync.etl.batch-parallelism`，均带 sync. 前缀，值为字符串；set 设置、reset 恢复
  application.yml 基准）。`sync.cdc.apply-batch-size` 在本节点保存后对运行中 CDC 消费者的
  下一批立即生效，其他节点约 30 秒收敛；`sync.batch-size` 只影响轮询/全量相关批量以及
  `cdc.apply-batch-size=0` 时新启动 CDC 消费者的回退值，不要用它调运行中的 CDC；轮询任务
  下一轮生效。CDC 并行参数对之后启动/重启的 CDC 任务生效；其余参数对后续同步轮次生效。只管理员可用。恢复默认回到各节点自己的 application.yml，
  多节点部署应保持基准一致。超时、线程、保留期、比对 / 删除语义、CDC 事务上限、TLS / 认证 /
  密钥等仍不开放。
- 操作范围有边界：删除、上述字段以外的改配置、连接身份字段、系统设置、外部认证、告警、
  AI 配置、用户与审计都不在助手的操作范围内；不能执行 SQL。表选择、捕获策略、同步删除 /
  清空、列清洗 / 掩码、DDL 覆盖与 application.yml 系统参数（连接池、chunk、超时、
  max-concurrent-tables 等）仍不能通过助手修改，只给属性名、建议值与「改配置并重启」的
  说明。变更日志（CDC）任务不支持「立即同步」，这类任务
  只能用重建基线，助手会直接说明，不会给出点了必然被拒绝的卡片。
## AI 运维助手的数据边界

- 工具结果是查询那一刻的快照，不是持续刷新：回答会带上时间或距今分钟数，需要最新状态时
  重新查询。前提自检一次对话最多 2 次、行数核对最多 3 次，到达上限时助手会说明并建议到
  页面自行执行或另开对话。
- 所有数字必须来自工具结果，不编造；工具失败时说明原因，不用相同参数反复重试。
- 集群工具只返回 `node-1` 这类本次响应的别名、版本、状态、心跳距今与租约归属，不把主机名、端口、注册键或租约 owner 原文发给模型；节点列表与租约列表使用同一套别名，可用于回答「哪个实例在跑这个项目」。
- Kafka 工具只返回目标名称、topic 模板、key / DELETE 格式、快照开关、安全协议与归属；broker 地址、SASL/SSL 密码与证书路径不会发给模型。

## ClickHouse 作为数据源

- 只作「源」，没有日志 CDC：实时同步走轮询或全表比对；开启「同步删除」且表在行数上限内时按主键比对清理目标端多余行。
- 驱动需自备 `clickhouse-jdbc`（应用不内置）。无主键表按 LIMIT/OFFSET 分页全量，重试可能重复写入，建议声明主键或改用有唯一值的游标列。
- 游标列建议用 DateTime64 或数值列；时间水位按墙钟字面量比较，与服务器 / JVM 时区无关（2.4.4 起修复）。
- 目标端自动建表的类型映射：String → TEXT、Decimal(p,s) → NUMERIC(p,s)、DateTime64 → TIMESTAMP、Nullable → 可空列。

## 多实例与集群管理

- 跨主机多副本必须使用外部元数据库（MySQL / PostgreSQL / Oracle / 达梦 DM8 / 崖山 YashanDB 23 / 金仓 KingbaseES V9 / GaussDB），所有节点使用同一个连接串；H2 文件库只支持同一台主机上的多进程共享。
- 各节点版本一致、时钟同步（租约 TTL 与心跳都依赖时钟）。两个实例连接同一源库时，相同项目 ID 会算出相同的 MySQL server_id；演示实例请先停 CDC，或修改 sync.cdc.server-id-offset。
- 多实例需显式设置相同的 SYNC_CRYPTO_PASSWORD / SYNC_CRYPTO_SALT，否则各自生成的密钥不同，节点之间解不开对方写入的密文。
- 「系统管理 → 集群」是管理员页：登记开关、节点列表（版本、状态、心跳、连通性）与执行租约。登记默认关闭，可在页面打开（值存共享元数据库，其他节点约 10 秒内收敛）；显式设置 `sync.cluster.enabled` 时由配置文件钉死，页面变为只读。
- 登记开关只是可见性：开启后节点每 10 秒写一次心跳，登记主键是 `host:HTTP 端口`，重启更新同一行而不是新增一行；执行互斥始终由租约表（`sync_task.lock_owner`、`etl_run_lock`）决定，登记关闭不影响租约。
- 节点身份与租约 owner 是 `host:服务端口:随机后缀`。应用内 HTTPS 生效时，页面与身份里的服务端口使用 HTTPS 端口，否则使用 `server.port`；`host:HTTP 端口` 只作为登记主键，因此开启或关闭 HTTPS 不会多出一个节点。
- 节点状态：ACTIVE 正常；DRAINING 不再接受新的同步 / CDC / ETL 工作，已在运行的周期在批次边界结束并释放租约；STOPPED 是进程退出时写的最终状态。超过 3 个心跳未更新的行显示为离线；登记启动时会清理心跳超过 7 天的旧行。
- 健康检查 `GET /api/health/cluster`：元数据库可达且本节点 ACTIVE 返回 200；DRAINING、STOPPED 或元数据库不可达返回 503，供负载均衡摘流。节点心跳间隔由 `sync.cluster.heartbeat-ms` 配置（默认 10 秒）。
- 撤离：页面右上角「撤离本节点」（管理员），或脚本 / K8s preStop 调用 `POST /api/cluster/drain`（仅回环地址，需要 `X-Jync-Drain-Token`，令牌为空时接口关闭）。撤离不会强杀正在运行的工作。
- 滚动升级顺序：先撤离节点并等待在途批次结束、从负载均衡摘除；再替换 jar / 镜像并启动；确认节点恢复 ACTIVE、健康检查 200 后处理下一个节点。租约由其他节点自动接管，不需要手工清理。PostgreSQL 元数据库例外：必须全停后再升级，见「PostgreSQL 元数据库升级」。
- 会话默认是节点内存会话，负载均衡需要粘性会话；设置 `SYNC_CLUSTER_SHARED_SESSIONS=true` 可改用 Spring Session JDBC 共享会话（可选），首次开启会把 `SPRING_SESSION*` 表建在元数据库，Cookie 名从 `JSESSIONID` 变为 `SESSION`，用户需重新登录一次。
- Quartz 使用内存存储，节点启动时按数据库里的启用标志重建调度；每个节点都会评估 Cron，执行由租约去重，不会重复跑，但会有少量锁竞争。
- 应用内 TLS 配置与 fan-out 本地 spool 都是节点本地状态；多副本建议由 Ingress 终止 TLS，fan-out 跨节点必须用 Redis Stream 中转或共享 data 目录。

## 报错日志速查

用户可以把完整报错直接粘贴到右下角「AI 辅助」提问，不需要先整理。长日志会保留开头与结尾，中间出现省略标记时说明日志被截断；关键异常位于中间时，请把那一小段再单独粘贴一次。排查时先找第一条 ERROR 与 `Caused by`，不要把 Jync 回显的 SQL 当成根因。

- `Batch write failed ... Column "X" not found in upsert attrno state initialization`：海量 / openGauss 目标的带引号列名大小写与目标目录不一致。2.4.5 起按目标实际列名生成 SQL；升级重启后仍报错时，检查目标列是否被 `lower_case_column_names` 存成了另一种大小写。
- `INSERT ... ON CONFLICT ... DO UPDATE ... WHERE ... was aborted: UPDATE with where condition is not yet supported`：海量不接受“值未变化”守卫。2.4.5 起原生写入去掉该守卫，带安全余量的增量窗口改用 UPDATE + INSERT 模拟。
- `unsupported literal: TIME'...'`：达梦 LogMiner 的 ANSI TIME 字面量；2.4.5 已支持 `TIME` / `TIMESTAMP WITH TIME ZONE` 等形态，升级并重启 CDC 即可。
- `Skipping INSERT/UPDATE/DELETE row on schema.table: <原因>`：CDC 主动跳过该行，目标可能缺少这条变更；按冒号后的原因处理，不要把它当成网络抖动反复重试。
- `OUT_CLOB` / `OUT_BLOB`（达梦）或状态页「缺列跳过的变更」：达梦是行外 LOB 正文不在 redo，设置 `LOGMNR_PARSE_LOB=1` 和 `LOB_MAX_INROW_LEN=8000` 后 8KB 以内可挖掘；PostgreSQL 是 test_decoding 对大字段（TOAST）未变化时只能给 `unchanged-toast-datum` 占位、没有真实值。默认会做部分列更新（只写流里有值的列，大字段保留目标原值）；目标缺行、INSERT、主键变更或 fan-out/Redis 目标仍整行跳过并计数，用单表重载或全量补齐。
- 「无主键表,仅基线播种」：要么源表确实没有主键，要么元数据表名大小写与实际不一致导致没读到主键。先核对源表主键定义，再看报错里的 schema 与表名大小写；真正无主键的表 CDC 只能做一次基线播种，后续变更不会跟踪。
- `大型对象无法被用在自动确认事务模式` / `Unable to access lob stream`（PostgreSQL 元数据库）：旧版元数据库把 `@Lob String` 存成 `oid`，事务外读取失败；当前版本启动时会把旧 `oid` 列转换成 `text`。升级前必须停掉所有实例；临时加 `spring.datasource.hikari.auto-commit: false` 可绕过，升级后应删除。详见「PostgreSQL 元数据库升级」。
- 源 `DATETIME(3)`、目标变成 `DATETIME(6)`：MySQL → MySQL 的同族类型映射。当前版本保留源精度并直接采用 `information_schema.COLUMNS.COLUMN_TYPE` 的完整声明（含 `TIMESTAMP`、`TIME`、`ENUM`、`SET`、`BIT`、`GEOMETRY`）；已存在的目标列不会自动改，重建目标表或等对应列结构变更时才会按新规则生成。

## 达梦 LogMiner 跳过事件与 LOB

状态页的「跳过不支持事件」是 CDC 跳过的**总数**，其中包含「缺列跳过的变更」，两者不要相加；例如显示 5875 与 2035，表示其中 2035 条是 LOB，剩余约 3840 条是其他原因。

- 先看 WARN 日志 `Skipping <OP> row on <schema>.<table>: <原因>`。`unsupported literal` 是某种字面量没有解析；`column ... not in binding` 是 redo 列与当前元数据不一致；`where missing PK column` 是 redo 的 WHERE 没有主键。
- LOB 表会显示每张表的跳过数。`LOGMNR_PARSE_LOB=0`（默认）时 CLOB/BLOB 以 `OUT_CLOB` / `OUT_BLOB` 出现；执行 `CALL SP_SET_PARA_VALUE(1,'LOGMNR_PARSE_LOB',1)` 与 `CALL SP_SET_PARA_VALUE(1,'LOB_MAX_INROW_LEN',8000)`（必要时重启）后，8KB 以内的 LOB 可以进入 CDC。
- 超过 8KB 或真正行外存储的 LOB 内容不在归档 redo 里，标准 LogMiner 无法还原；把这几张表拆成轮询任务 / 定时 ETL，或把大 LOB 拆表、只保留引用。
- `sync.cdc.logminer.missing-lob-policy=skip` 会保留目标旧值并计数；`fail` 会在第一条 redo 缺列处停住，适合不能接受静默偏差的场景。
- LogMiner 的 `PURGED`（ORA-01291）详情带 resume SCN、mining start SCN（仅当未提交事务或持久化恢复下界把挖掘起点拉早时）与 oldest continuous redo：最老连续 redo 晚于 resume SCN 是保留期不足；最老连续 redo 早于 resume SCN 却仍缺文件，是归档空档/文件被删/其他 thread 或 resetlogs 分支，调大保留期无效，先查 `V$ARCHIVED_LOG` 连续性；若 mining start SCN 早于最老连续 redo，说明未提交事务/恢复下界起点的归档已被删，该事务早期 DML 无法安全挖掘。Jync 会在 `ADD_LOGFILE/START_LOGMNR` 前按 thread/sequence/resetlogs 校验连续覆盖，直接报出缺失的 SCN 与下一个可用 sequence；`V$ARCHIVED_LOG` 中 `DELETED=YES` 的旧行不参与选文件或计算下限，`oldestMineableScn` 返回从最新 redo 往前连续可用的下界（遇缺口即停）。CDC 状态页展示源端归档下界并在接近/越过位点时预警。

## MySQL 自增同步到达梦

- 达梦 8 目标：**整数类型且属于主键**的自增列使用原生 `AUTO_INCREMENT`（实测 8.1.2.128）。目标字典会显示自增；源端显式 ID 可以直接写入，无需 `SET IDENTITY_INSERT`；计数器自动跟随最大显式值（包括批量 INSERT 和 MERGE），全量后不需要推进序列。显式 0 会被当作“生成值”，与 MySQL 默认行为一致。
- 非主键自增列、或类型不是整数（例如 Oracle 系来源的 NUMBER 自增）仍使用 `SEQ_<表>_<列>` + `TRG_<表>_<列>` 触发器模拟，目标字典不显示“自增”属正常。旧版/既有表不会被自动转换，需要原生属性时重建目标表并重新基线。
- 达梦不允许修改 `AUTO_INCREMENT` 列（`试图修改自增列`，错误 -2664），因此这类列的类型变更会失败并留在变更日志；需要先重建目标表（或改由人工用目标端允许的方式调整），不要反复重试 MODIFY。不要建议改成达梦原生 IDENTITY——显式 ID 插入会被拒绝。
- 目标没有对应 SEQ/TRG 时检查：任务是否开启「同步结构」；目标表是否手工预建且结构同步关闭；源端 MySQL 的 AUTO_INCREMENT 是否被元数据读到；是否是旧版本/旧基线。需要重灌时用「重建基线」。
- 达梦目标默认把未加引号的标识符折叠为大写。若要求与源端（如 MySQL 小写）一致，在任务详情「同步选项」的「目标表名/字段名大小写」选择「保持源端」或「全部转小写」：之后按源端/映射里的拼写加双引号建对象并写列，业务 SQL 也要带同样的引号大小写。已存在的大写对象不会自动改名，需重建目标表并重新基线；目标库已有仅大小写不同的同名表时会按目录实际表名复用；不要建议改达梦全局参数来转小写，容易生成另一个带引号的小写对象。

## LogMiner ORA-01291 反复重建仍失败

- 不要先归因保留期：如果归档保留 3 天、基线只跑几十分钟，保留期不是原因。`ORA-01291: missing logfile` 表示覆盖 resume SCN 的某个归档文件不在或不可访问。
- 如果部署的构建只从 `DEST_ID = 1` 选归档，而本地归档实际在 `DEST_ID = 2`（1 号目的地是备库/远程），Jync 就看不到并会报缺文件。当前实现会读取所有 `DEST_ID`，按 thread+sequence 去重并优先本地副本；部署此类构建后仍需确认文件真实存在。
- 现场检查：`V$ARCHIVED_LOG` 的 `DEST_ID`、`DELETED`、`STATUS`、`SEQUENCE#` 是否连续、相邻 `NEXT_CHANGE#` 是否等于下一个 `FIRST_CHANGE#`；并确认存在 `FIRST_CHANGE# <= resume AND NEXT_CHANGE# > resume` 的行。没有这行说明锚点未被归档覆盖（归档缺口或 resetlogs/incarnation 变化），重建基线也无法恢复。RAC 每个 thread 都必须连续。
- 当前实现会在基线完成时检查 anchor 是否被归档或 CURRENT redo 覆盖；不覆盖会在标记基线完成前直接报“源端归档缺口”，避免先标完成、稍后才 ORA-01291。
- 每天定时 RMAN 清理归档时，保留策略必须覆盖「全量期间 + 停机/空闲期间 + 最长未提交事务」；不要无时间限制执行 `DELETE ARCHIVELOG ALL`，也不要让 `BACKED UP n TIMES` 在中间 sequence 留下空洞。RMAN 删除与 CDC 发现文件之间的瞬时窗口，Jync 会刷新一次文件列表重试；确实被删的日志不会自动跳过。
- 处理：从备份恢复缺失归档，或对确认不需要的已删除 stale 行执行 `CROSSCHECK` + `DELETE EXPIRED` 清理控制文件记录，再重建。日志确实丢失时无法增量恢复，只能重新全量并保证后续保留期。
- 如果报错是 `LogMiner cannot add archive file '<路径>' (missing, deleted or not locally accessible on the source)`，那是 Jync 已经把要加的具体文件路径报出来了：按这个路径检查 `DEST_ID`/`STANDBY_DEST`（备库/远端不可读）、`DELETED`/`STATUS`、文件是否在本地；不要只看 `V$ARCHIVED_LOG` 的 SCN 是否连续。

## 同族同步保留原生类型

同族默认保留源列的原生类型，不再统一转成通用类型；跨族仍按可移植映射（例如目标没有对应类型时把 JSON 写成 TEXT / CLOB）。

- MySQL → MySQL：直接用源端 `COLUMN_TYPE`，保留 `UNSIGNED`、`ENUM/SET`、`BIT(n)`、`GEOMETRY`、时间精度、`TEXT/BLOB` 变体和 `JSON`；`TIMESTAMP` 落成同精度的 `DATETIME(p)`。BIT 按数值写，GEOMETRY 按字节写。
- PostgreSQL 族：`JSON/JSONB` 在所有 PG 系产品保留；`uuid`、`interval`、网络类型、`xml` 和常见数组在原生 PG、openGauss、GaussDB、Kingbase、HighGo 保留。同族还保留 `text`、无精度 `numeric`、`money`、`varbit`、`timetz`（带偏移）和时间精度；固定 `bit(n)` 按 `BOOLEAN`/整数落地。Vastbase、OSCAR 除 JSON 外走可移植类型；数组只保证常见标量元素。
- Oracle → Oracle：保留 `NUMBER/NUMERIC/DECIMAL`、`DATE`、`NCHAR/NVARCHAR2`、`FLOAT`、`TIMESTAMP` 及带时区形态、`XMLTYPE`。
- Oracle → 达梦：保留 `NUMBER/NCHAR/NVARCHAR2/FLOAT/TIMESTAMP/XMLTYPE`；源 `DATE` 转 `TIMESTAMP` 以保住时分秒。达梦、崖山同族的原生 `VARCHAR(n)` 保留长度和 CHAR/BYTE 语义，跨族才用 `VARCHAR(n CHAR)/CLOB`。
- DB2 → DB2：保留 `TIMESTAMP/TIME` 的小数秒精度和 `DECFLOAT(16/34)`；`XML`、`GRAPHIC/VARGRAPHIC/DBCLOB` 仍走可移植落地。
- SQL Server → SQL Server：保留 `UNIQUEIDENTIFIER`、`MONEY/SMALLMONEY`、`DATETIME` 系、带精度的 `DATETIME2/DATETIMEOFFSET/TIME`、带长度的 `VARCHAR/NVARCHAR/VARBINARY`、定长 `CHAR/NCHAR/BINARY`、`TEXT/NTEXT/IMAGE`。
- 这些规则只影响新建的目标表；已有目标列不会自动 ALTER。升级后目标仍是旧类型时，重建目标表并重新基线，或等对应列发生结构变更，不要只手工改一半。

## 目标端列名大小写与类型精度

- 海量等 PG 系目标开启 `lower_case_column_names` 后，带引号建出的列可能存成小写；Jync 2.4.5 起写海量前会读取目标目录的实际列名，按实际大小写生成 INSERT / UPDATE / DELETE，不需要改库参数。
- 达梦源表名/视图名/存储过程名是小写（带引号创建）时，元数据读取会先按实际大小写查询再回退大写：表/列注释、视图定义、存储过程/函数定义不再丢失；序列+触发器模拟自增列按 DM 的 ALL_TRIGGERS（STATUS=Y、无 TRIGGER_TYPE）识别，不再漏判为普通列。
- MySQL → MySQL 的 `DATETIME` / `TIME` 保留源列精度，`TEXT` / `BLOB` / `JSON` / `BINARY` 保留原类型；跨库源仍按更宽精度建目标，避免丢微秒。
- 这些类型变化只影响新建的目标表；已有目标表不会自动 ALTER，需要重建目标表或等对应列发生结构变更。

## 视图与存储过程的跨 schema 改写

源 schema 与目标 schema 不同（例如 `public` → `app`）时，结构同步会在自动转换后改写视图、函数、存储过程、包体等对象定义中的源 schema 限定名，让对象指向目标 schema 下的表。

- 只改限定名的第一个段：`public.orders.id` → `app.orders.id`，不会把列名或别名 `public` 误改。
- 识别裸标识符、双引号、MySQL 反引号与反斜杠转义、MySQL `#` 注释、SQL Server 方括号，以及 PostgreSQL `$tag$` 函数体（函数体内部递归改写）。
- 单引号字符串与注释里的内容不改写；源 schema 与目标 schema 相同时不做任何改写。
- 手工保存的 DDL 覆盖按原文执行，不参与自动改写；覆盖头里写的 schema 必须等于项目目标 schema，否则结构同步会拒绝执行并给出原因。
- 视图 / 存储过程自动转换被判定为不安全时，Jync 会拒绝执行并列出原因，此时应修改源对象或提供 DDL 覆盖；改写本身不会绕过这个安全判断。

## 升级与兼容注意事项

- **H2 升级**：内置 H2 为 2.3.232（写格式 3）；v2.8.0 起已移除 H2 2.1 旧引擎与首启自动迁移器。仍为 2.1 格式的存量库请先用 v2.7.2–v2.7.6 启动一次完成自动迁移，或从旧版本导出配置包后导入新版本；2.3 格式可直接替换 jar。
- **元数据结构随首次启动自动演进**（`ddl-auto: update`）；升级前备份元数据库与 `data/` 目录。多节点滚动升级按「撤离 → 替换 → 确认 ACTIVE → 下一个」执行。
- **元数据库选择**：内置 H2（零依赖），或换成 MySQL / PostgreSQL / Oracle / 达梦 / GaussDB / 崖山 / 金仓等外部库；从内置 H2 迁移到外部库必须走配置包导出 / 导入，只改连接串不会迁移数据。
- **快路径开关**：`sync.pg-copy-baseline`、`sync.mssql-bulk-baseline`、`sync.oracle-direct-path-baseline`（Oracle 目标带 INSERT 触发器时必须关）；小表（≤ `sync.small-table-fast-path-rows`）全量整表幂等重放，不做表内断点续传。
- **安全策略生效后的行为**：TOTP 连败 5 次锁 15 分钟（跨会话）；管理员重置口令会吊销该用户全部 API 令牌；套用等保基线后存量账号下次登录需改密一次。
- **Kafka 源**：目标只能是 JDBC / Redis；消费组位点在目标事务提交后才提交（at-least-once）。
- **停机补跑与多实例**：停机期间错过的 ETL / 迁移 Cron 触发在启动时最多补跑一次（`sync.misfire-catchup-hours`，默认 24 小时，0 关闭）；ETL 与专属迁移的多实例由数据库租约裁决，同一任务只有单执行者。
- **目标表类型**：新建立的目标表按源列完整声明生成（MySQL 完整列声明、PG 特殊类型与数组、Oracle XMLTYPE、SQL Server 原生类型等）；已存在的目标列不会自动改类型。

## Docker 部署与 ARM64

- 官方镜像支持 **linux/amd64（x86_64）** 与 **linux/arm64（aarch64）**。`aarch64` 就是 ARM64，不是第三种架构；Docker 平台名统一写 `arm64`，32 位 ARM 才是 `arm/v7`。
- 在 `uname -m` 输出 `aarch64` 的机器上直接运行 `docker pull vfaner/jync:latest`，Docker 会自动选择 arm64 镜像；不要加 `--platform linux/amd64`，否则会走 QEMU 模拟，出现 `exec format error` 或明显变慢。
- 银河麒麟 V10 aarch64（内核 4.19）可以运行，但需要实际安装 Docker / containerd；只有内核不等于有 Docker。Podman 也可直接运行同一镜像。
- Docker Hub 不可达时改用 `ghcr.io/vfaner/jync:latest`；完全离线可在一台机器 `docker save` 后拷贝 `docker load`，或直接使用 `jync.jar` + JDK 17 aarch64。
- 麒麟 / SELinux 环境下目录挂载用命名卷，或给 bind mount 加 `:Z`；否则容器可能没有写权限。
- 默认账号 `admin / 123456`，首次登录强制修改密码；数据与日志分别挂载 `/app/data`、`/app/logs`。

## 两级中转（跨隔离区暂存库）

源库与目标库分处两个不能互通的网络区时，可以让两台 Jync 通过 DMZ 里的一台暂存数据库衔接：

- 第一跳 Jync A：源库 → 暂存库（普通同步项目，源端用日志 CDC）；第二跳 Jync B：暂存库 → 目标库，把暂存库自身的 binlog / WAL 当日志源。暂存库是完整数据副本，不是队列，也不是 Jync 的元数据库。
- 前提：暂存库支持日志 CDC；暂存表保留源表名、列名与主键（第二跳才能幂等 upsert）；容量按源库全量规划；两台 Jync 各自使用独立元数据库；源库凭据只在 A 区、目标库凭据只在 B 区。
- 启动顺序：hop1 基线 + CDC → 校验暂存数据 → hop2 基线 + CDC → 校验目标 → 切流。端到端延迟是两跳之和。
- 删除与清空：两跳都要开启「同步删除」/ truncate；列清洗与掩码只在最后一跳做，第一跳做了不可逆清洗会让暂存库成为脱敏后的副本。
- DDL 两段式：第一跳变更日志出现待办 → 在 A 执行到暂存库 → 暂存库 binlog 产生该 DDL → 在 B 的变更日志执行到目标库。可空 `ADD COLUMN` 可在两跳分别开启自动补齐；不要用不带默认 schema 的客户端手工执行 DDL，否则 binlog 事件可能不带库名，第二跳会跳过。
- 监控：两跳分别看延迟与错误；暂存库 binlog 保留时长决定第二跳最长能停机多久，超出后需要重建基线。
- 与多实例的关系：每个区可各自部署多实例，暂存库成为跨区共享依赖，需要单独做高可用；两跳各自持有自己的项目租约。
- 详细步骤、排查表与实测结论见 `docs/relay-staging.md`。

## 一源多目标（fan-out）

- **适用**：日志级捕获项目（MySQL binlog、PostgreSQL 逻辑解码、Oracle / 达梦 LogMiner、SQL Server CDC、崖山 YStream）。轮询 / 全表比对没有 fan-out 运行器；Redis 缓存目标不能作为 fan-out 主目标，Kafka / RocketMQ 只能作为附加业务出口、不能当主目标。
- **怎么建**：新建或编辑任务时，在「目标数据库」一个框里多选——第一枚标签是主目标，其余是额外目标；下方的「Kafka 业务出口」复选框可追加 Kafka 目标。额外目标必须是当前账号可编辑的连接（直接 POST 别人拥有的连接会被拒绝），且角色为 TARGET、不能是源端或主目标本身。目标列表变更要求任务已停止；新增目标会清空共享锚点，下次启动对所有目标重跑基线。
- **数量**：默认最多 20 个（1 主 + 额外 JDBC 目标 + Kafka / RocketMQ 目标）。系统参数 `sync.fanout.max-targets`（2–100）可放宽，管理员也可以让 AI 运维助手改；调整只影响之后的保存，已在跑的项目不会被停。
- **基线**：只读源库一遍，行数据经中转分发给所有目标；无主键表跳过；JDBC 目标各自建表，Kafka 目标收到 `SNAPSHOT` 事件。基线完成后等待各目标确认快照，最多 5 分钟；超时后继续启动，未确认目标不写「基线完成」进度，其 spool 保留快照和后续事件，恢复后追平；spool 达 2GB 或坏记录会停下该目标，下次启动要求重建基线。
- **DDL**：默认不会自动执行（与单目标一致，登记为变更日志待办）；单目标可开启「自动补齐新增可空列」，一源多目标仍要求人工执行。管理员在变更日志点「在目标库执行」时，语句会按各 JDBC 目标的 schema / 引号 / 表名映射改写后依次应用；Kafka / RocketMQ 目标没有表结构，不参与 DDL，任一 JDBC 目标失败会在任务上标出目标名并保持可重试；随后的「补齐缺失数据」也回放到每个目标。跨库族目标语法不同时需要分别手工调整。
- **自动同步新增表**：开启时立即记录当时的源表清单，之后新建的表才算“新增”（建表后才打开开关不会自动加入，需手动勾选）；只加有主键的表；Kafka/Redis 事件目标不适用。运行中按引擎扫描——MySQL binlog 在启动/重连时检测；PG、LogMiner、SQL Server、YStream 每分钟扫描。Oracle 新表自动补 `ALL COLUMN LOGGING`（账号需 ALTER 权限）；达梦由系统参数覆盖；SQL Server 自动创建捕获实例并沿用已有实例的角色；YStream 把新表加入运行中的服务并先补补充日志。额外目标在该表第一笔变更到达时自动建表并重灌。
- **目标自愈**：JDBC 额外目标缺**表**时自动按源端结构重建、重灌并重放暂存的变更；Kafka 目标没有表结构，不需要自愈；缺**列**等其它结构漂移不会自动补齐，该目标 worker 会停止、积压增长，人工补齐后自动重放；积压达到 spool 上限或遇到坏记录时按致命错误处理，需要重建基线。
- **事件中转**：任务详情「同步选项 → 内部事件队列」二选一，只供 Jync 捕获线程与目标 worker 使用，不是 Kafka 业务出口：
  - 本地队列（默认）：写在 `data/fanout/<任务 id>/<目标 id>.log`，单目标上限 2GB，零外部依赖；超限或读到无法解码的记录时该目标本轮停止重试并写 `.failed` 标记，下次启动要求重建基线。
  - Redis Stream：直接选一个已配置的**单机** Redis 目标（复用缓存投影的连接与加密口令）。每个项目一条 `jync:fanout:<任务 id>:events`、每个目标一个消费组，按事务 ACK，worker 重启先重读 pending；`XACK` 失败会让该目标从 PEL 重放，不会假装确认。本次启动要跑基线时，新建消费组从流尾创建，避免重放历史；正常恢复仍从流头重放积压。集群 Redis 目标不支持；默认不裁剪，用 `XINFO STREAM` 监控。可选 `sync.fanout.redis-max-len`（0=关闭）设近似 MAXLEN；开启后只有所有活跃目标的确认位点都追上最后一条已发布事件时才裁剪，慢目标未确认时不会裁剪，因此不会因裁剪丢未消费事件。
  - 删除项目、切回本地队列或更换 Redis 目标时，Jync 会删除整条 stream；只移除部分目标时会 `XGROUP DESTROY` 对应消费组。删除是尽力而为，Redis 不可达时要手工清理。
- 多实例 / 跨节点部署必须用 Redis（或让所有节点共享 data 目录），否则节点切换后本地 spool 里未确认的事件新节点读不到。
- **性能口径**：源端只有一条日志流、一次基线读、一次目录扫描、每表一次元数据读取，与目标数量无关；目标写入按目标并行。成本在 Jync 与目标侧：每个 JDBC 目标一条 worker、一个连接池位、一份中转，每个 Kafka 目标一条 worker 和 producer；20 目标请确认目标库 `max_connections`，并注意 spool 磁盘上限（每目标 2GB）。
- **位点展示**：项目详情「各目标位点 / 落盘积压」显示每个 JDBC / Kafka 目标的名称、文件:偏移 / LSN / SCN、已应用事务数、worker 最近错误和积压字节。位点是展示与排查用的，按目标每秒最多写一次；恢复以中转的确认位点为准。积压只增且 worker 报错，说明该目标写不进去，先看错误里的表名/列名。
- **排查**：某个目标落后——看积压字节与 worker 错误（Kafka 目标再看 topic 是否存在、SASL/SSL 与 broker 限额）；所有目标都落后——看源端日志/网络与捕获错误；新增目标后没数据——确认任务停过并重建了基线；Redis 中转启动失败——确认选的目标可达且不是集群。
