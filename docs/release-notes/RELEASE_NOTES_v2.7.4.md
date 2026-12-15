# Jync v2.7.4 · 全量与 CDC 提速、金仓逻辑解码与可靠性加固

## 本版概要

v2.7.4 集中优化全量与日志 CDC：非空目标暂存合并、MySQL LOAD DATA、COPY/BulkCopy 流式大字段、CDC 分组提交与目标并行回放；支持金仓 `syslogical_output` 与 PostgreSQL pgoutput/流式复制；新增切换前「对齐序列」；修复部分唯一索引、系统扩展对象、同族字段保真及一批告警、界面与安全问题。金仓、大表全量或 CDC 吞吐敏感的用户建议升级。

## 新增

- **全量快路径扩展**：非空目标暂存合并支持 PostgreSQL / KingbaseES / MySQL / Oracle / 达梦 / SQL Server，默认开启并失败自动回落；MySQL 空目标支持 `LOAD DATA LOCAL INFILE`（含二进制列与流式大字段）；PG COPY / SQL Server BulkCopy 支持流式大字段按上限物化；新增首次全量可选删除/重建非唯一二级索引（`sync.full-load-drop-indexes`，默认关闭）。
- **CDC 引擎与传输**：金仓新增 `syslogical_output` 二进制插件与自动探测/回退，独立源连接每 6 次 peek 轮换规避 `out of relcacheCallbackList slots`；PostgreSQL 新增 pgoutput、publication 自动维护、`START_REPLICATION` 流式复制（opt-in）及任务级「PostgreSQL 高级设置」。
- **CDC 吞吐**：PG / MySQL / SQL Server / LogMiner / YStream 支持跨源事务分组提交（当前默认开启）；直连 JDBC 目标支持运行期连接复用与按表并行回放（默认 2 worker、同表保序、外键预检、失败顺序回退与冷却）；新增 `sync.cdc.apply-batch-size`（默认 2000）。
- **序列对齐（切换前）**：任务详情新增「对齐序列」，按已选表将目标序列推进到源端当前值，只前进不回退、不改表数据，每个 schema 一次目录查询，不进入 CDC 热路径；状态按 100 个序列一批读取、失败自动回退逐个核对，当前支持 PostgreSQL/金仓同族源和目标。
- **元数据与观测**：PG 系（含金仓）自动过滤 `sys_stat_statements` 等扩展对象；扩充 CDC 状态面板（并行回放、回退原因、Top5 慢表、源库槽位/滞留 WAL/延迟告警、长事务与慢目标诊断）；支持停用 PG 任务按小时自动释放复制槽与孤儿槽清理。
- **ETL 批量装载**：ETL 写 MySQL 的 `APPEND`/`OVERWRITE`/`RANGE_OVERWRITE` 支持 `LOAD DATA LOCAL INFILE`（含二进制列 hex/UNHEX、时区类型自动回退、`local_infile` 探测与失败回落）；ETL `UPSERT` 先写入无键临时暂存表，再用一条 `ON DUPLICATE KEY UPDATE` 合并。
- **升级源与页面状态**：版本检查与一键升级新增官网 `release-artifact.json` 源并作为默认下载源（GitHub → Gitee → 官网）；任务表状态区分「排队中 / 加载中」并显示排队计数。
- **告警、界面与 AI**：重复提醒支持仅首次+恢复及长故障退避；Webhook 队列有界并短暂重试；新增磁盘空间不足、迁移失败/完成通知；上千张表页面渲染与轮询优化；登录片段重定向修复；AI 助手新增类型映射工具与知识库更新；钉钉机器人改为显式只读工具标记并补充限流/忙碌提示，新增飞书机器人只读问答（事件验签/解密、tenant_access_token 回复、白名单/限流/去重）。

## 修复

- **部分/过滤唯一索引**：PostgreSQL/金仓读取并重建 `WHERE` 谓词、SQL Server 读取 `filter_definition`；目录不可读或表达式索引不再误建为全量唯一索引；缓存按单次元数据扫描隔离，DDL 重建后立即生效。
- **同族类型与数据保真**：Oracle→Oracle 保留 CHAR/BYTE 语义、LOB/RAW/INTERVAL/LONG；PostgreSQL→PostgreSQL 保留数组、bit/varbit、money、timetz/timestamptz 偏移与精度；达梦/崖山/DB2 保留 VARCHAR、时间精度与 DECFLOAT；修复 PG 空 LOB、Oracle 空 BLOB、生成列过滤、MySQL JSON/字符集/YEAR(0000) 等。
- **CDC 与全量正确性**：修复 SQL Server 多捕获实例共享预算、MySQL 分组失败毒化与混合字符集、PG 绑定刷新/部分 TOAST 更新/主键变更、YStream checkpoint、DATE 光标同日漏读、空表探测缓存、暂存 latch 与续跑边界校验；Oracle 26ai LONG 元数据、CDB 挖掘权限与 APPEND_VALUES 修复。
- **金仓/PostgreSQL 与日志**：修复系统扩展对象基线失败与部分唯一索引冲突误报；`PARSE_STRIKE_OUT` 带出最后失败原因并中文化；金仓 `test_decoding` 序列 `nextval()` 行静默忽略；无主键表无法映射 WARN 每表周期仅提示一次；健康检查 Hikari 重复 INFO/WARN 降噪；源库槽统计只统计当前数据库并排除当前轮询槽；唯一约束冲突中文诊断提示检查部分唯一索引/重复行/主键变更。
- **安全与配置**：修复 MFA 已登录会话绕过验证注册、用户改名遗漏工作流/API Token/Webhook 归属、降权后旧会话仍有效、AI Provider 并发覆盖、配置包/诊断脱敏遗漏等；连接与空间错误提示中文化并点名连接身份。
- **实时同步与 CDC 修复**：MySQL binlog 正确处理 `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` / `RELEASE SAVEPOINT`，避免回滚的行被写入目标；压缩事务逐事件流式分发，避免大事务解压前撑爆堆；优雅停止前刷新分组提交位点；SQL Server 多捕获实例按公平份额分配单周期预算。
- **MySQL ETL 边界修复**：修复 `OVERWRITE`/`RANGE_OVERWRITE` 多段加载时后续段 `LOAD DATA` 回退误删前面已提交段的数据；修复跨库限定名 UPSERT 唯一索引探测读错当前库；ETL 同源校验收紧 Oracle/DB2/HANA 的默认 schema 身份。
- **全量状态与配置管理**：每张表首次全量完成后立即落库进度（避免完成表仍显示装载中、中断后整表重跑）；删除/切换连接角色时校验 ETL 任务、批次和工作流脚本节点引用；配置包导入在写库前校验空引用、工作流节点重复 ID 与悬空边；审计日志外送目标增加格式校验。
- **PG/Kingbase 逻辑 CDC**：启动时旧复制槽位点自动对齐已记录位点；位点回退告警中文化并限频；新增无进展看门狗与源库长事务/目标慢 SQL 卡点诊断；源库槽汇总采样按实例共享缓存并去重告警。
- **ETL 与自动同步**：历史 ETL 任务 `write_mode` 为空时按 `OVERWRITE` 处理，修复重跑不清理目标旧数据；自动同步新增表只自动加入有主键基表，无主键表跳过并在日志/变更日志提示一次，元数据读取失败下一轮重试。
- **机器人回调**：钉钉/飞书回调先去重再计入限流，重复重试不再消耗提问额度；限流与验签失败窗口增加硬上限；只读回答截断不超过 3000 字符。

## 优化

- 轮询/全量：暂存表复用、复制槽位点批量推进、空闲轮询退避、结构元数据快照复用、行数审计轮转、续跑校验与 `null-cursor`/`safety-lag` 边界；`full-load-parallelism` 默认 4、`max-concurrent-tables` 默认 2。
- CDC 内存与引擎：缓冲行紧凑化、事务预算全局回收、LOB 落盘仅限直连 JDBC、LogMiner 源端/CDB 过滤下推、单分片 `SQL_REDO` 零复制、方言缓存与 CDB 连接复用；驱动语句缓存扩容（MySQL/PG/Oracle/SQL Server/DB2）。
- 页面与诊断：任务表状态新增「排队中/排队等待」以区分等待与加载，全量完成表即时更新；源库槽汇总采样按实例 20 秒共享缓存；仪表盘/ETL/变更日志/全量进度查询轻量化，源端探测并发，千表行 `content-visibility:auto`；槽位、序列、Hikari 等重复日志节流或降级，任务结果与失败摘要中文化。
- 基准：PG 非空目标暂存合并约 2.3×–3.2×、暂存复用约 1.34×；PG 分组提交单行事务约 9.8×（200 行批约 35×）；PG 流式延迟约 500ms→11ms、吞吐约 1.4–1.6×；首次全量删建二级索引（20 万行双索引）约 1.53×。

## 升级

- 无需元数据库结构变更。默认开启项：非空目标暂存合并、PG/MySQL/SQL Server/LogMiner/YStream 分组提交、`jdbc-scoped-connection`、`jdbc-parallel-apply`、MySQL LOAD DATA（需服务端 `local_infile=ON`）；失败均自动回落。`full-load-parallelism=4`、`max-concurrent-tables=2`，2C4G 或与业务共用库建议按文档调低。
- 金仓已有复制槽继续使用创建时插件，切换 `syslogical_output` 需重建基线。序列不会实时同步到目标；目标库也要写入时，请在切换前点击任务详情「对齐序列」或按方言手工 `setval`。
- jar：备份 `data/` 后替换 `jync.jar` 重启；容器：拉取 `vfaner/jync:2.7.4`（或 `latest`）后重建。
