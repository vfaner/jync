# Jync v2.8.0 · 同实例直写、并行增量、运行时调优与定时运维报告

## 本版概要

本版扩展同实例全量直写与并行增量快路径，新增 ETL 批次并行与重试、运行时性能参数、GaussDB pgoutput CDC、ETL 工作流设置变量节点及性能回归工具。

## 新增

- **同实例服务端直写**：支持 PostgreSQL/Kingbase/openGauss/GaussDB/MySQL/MariaDB/Oracle/达梦/崖山/SQL Server 等空目标与非空目标同实例服务端直写，并支持原生与字符串 UUID 主键分块边界直通。
- **并行增量与同族 COPY**：PG 族新增 COPY OUT→COPY IN 直通与 staging merge，增量按主键范围并行 COPY/批量写入并支持 staging bulk load、路径耗时观测与失败回退。
- **ETL 批次并行与重试**：支持全局/批次并行度覆盖、有界在途窗口与动态并发门控，成员失败隔离并可按失败/跳过/取消成员重试（含取消后未启动的排队成员）。
- **运行时性能参数**：系统设置页新增性能参数卡片（26 项白名单、按目标库阈值覆盖、编辑/重置/参数说明，修改持久化到元数据库并按节点刷新且随配置包导入导出），项目进度页支持单个任务的增量并行阈值覆盖。
- **GaussDB CDC 与 BINARY COPY 扩展**：GaussDB 支持 pgoutput 拉取式 CDC（publication 自动刷新、槽位兼容、扩展类型重放），PG 族 BINARY COPY 支持 uuid/json/jsonb/time/timetz/timestamptz、常见一维数组及 infinity 等特殊值。
- **ETL 工作流与变量增强**：ETL 工作流新增设置变量节点（SET_VAR），ETL 变量新增日期时间区间、上次成功时间、时间戳等内置值并支持自定义变量覆盖同名内置值。
- **Redis 字段命名与映射**：Redis 缓存投影新增 `SNAKE_TO_CAMEL` 字段命名策略与按表字段映射，适配 JavaBean 字段名并在 HASH 模式下清理旧目标字段。
- **告警与完成通知增强**：新增 CDC 日志保留风险、CDC 事务缓冲压力、工作流卡死告警与 ETL 批次完成通知，告警设置按同步/CDC/ETL/迁移/基础设施分组展示；通知模板支持分类编码、项目 ID 等机器可读变量，邮件复用 Webhook 消息模板。
- **定时运维报告**：独立页面管理多条日报 / 周报 / 月报，支持全部或指定同步项目 / ETL 任务 / 批次 / 工作流范围，可选 Webhook / 邮件、报告模板与 AI 摘要，支持立即发送、复制与配置包迁移；定时发送失败按 5 / 15 / 30 分钟最多重试 3 次，每次发送历史可查（每报告保留 100 条/最长 180 天）；支持报告内容章节开关、分类分条明细、独立总结（AI 或确定性）、新增 `{conclusion}` 变量、同步/ETL 环比、ETL 失败任务 Top 5、期间恢复告警数与模板预览，手动发送后台执行不阻塞页面；发送历史支持结果/触发方式筛选与失败详情、CSV 导出，历史保留条数/天数可配置；列表显示下次发送/待重试时间；告警恢复日志移入日志管理（按 180 天固定保留），定时报告列表/发送历史/告警恢复日志支持分页，历史保留设置改为弹窗配置，并新增 AI 助手只读查询工具。
- **可观测性与性能回归**：Prometheus 新增运行时参数、按目标/项目阈值、ETL 批次并行度等指标，提供性能回归基线与并发/故障/跨产品验证脚本及 GitHub Actions CI。

## 更新与优化

- 增量小窗口按每 worker 约 5000 行收敛有效并行度，降低范围拆分、连接借用与线程初始化开销，连续失败后自动回退单流并进入表级退避。
- NULL 光标行增量探测在刷新间隔内缓存单行探针，无 NULL 行时不再附带 `OR cursor IS NULL` 查询。
- CDC 大事务自动抬升按观测行数/字节包络联动提升，仅在另一维度会成为瓶颈时同步扩大，降低无效缓冲占用。
- 优化 PostgreSQL 文本读取与随机主键全量加载，降低全量阶段回表与等待开销。
- Redis 基线与 CDC 投影复用字段名解析结果并集中序列化，减少逐行编码与映射开销。

## 修复

- 修复跨产品 BINARY COPY 的 jsonb 版本字节、openGauss `DATE[]` 元数据、PG `TIMETZ` ETL 偏移丢失及多维/H2 数组回退问题。
- 修复 PostgreSQL 逻辑 CDC 解码失败静默跳过与 pgoutput PostGIS 类型解析问题。
- 修复 Oracle LogMiner 将无 CURRENT redo 的非活动 RAC thread 误判为 PURGED、在线 redo 覆盖判断未校验 RESETLOGS/CURRENT_SCN，以及 MySQL 生成列误判与包超限误判为连接错误的问题。
- 修复 SQL Server moved-key before-image 配对、空捕获实例过保留期误钳位，以及 PostgreSQL 流式事务 stall 超时、YStream 预算重置、MySQL binlog 记账与 CDC TRUNCATE 边界问题。
- 修复取消 ETL 批次后重试遗漏未启动排队成员，以及成员查询超时隔离与节点崩溃恢复历史问题。
- 修复同实例直写触发器/连接中断回退、并行 COPY 断连/租约丢失/取消与 staging 清理问题。
- 修复目标表大小写变体未按实际表名复用，以及并行增量失败并发回退、失败表游标泄漏与进度污染问题。
- 修复 ETL 工作流只读 SQL 方言校验、取消时脚本/查询注册竞态、等待条件瞬时轮询错误直接失败及历史运行误关联问题。
- 修复 H2 源 ETL 时间精度与配置包运行时参数往返问题。

## 升级

- `etl_batch.parallelism`、`etl_batch_run.parallelism/retry_of_run_id`、`etl_workflow_node.var_name/var_value` 等新列及定时报告表 `scheduled_report` 由 `ddl-auto=update` 自动追加，无需手工改表，升级前建议备份 `data/` 后替换 `jync.jar` 重启。
- 内嵌 H2 元数据库为 2.3.232，本版起移除 H2 2.1 旧引擎与首启自动迁移器；仍为 2.1 格式（写格式 2）的存量库请先用 v2.7.2–v2.7.6 启动完成自动迁移，或从旧版本导出配置包后导入。
- 新运行时参数与批次并行度默认保持旧行为（全局批次并行度默认 1、增量并行阈值默认 0 关闭、工作流卡死告警默认 30 分钟），可在系统设置页按需调整。
- GaussDB CDC 需源库 `wal_level=logical` 并使用内置 `pgoutput`，不支持 `START_REPLICATION` 时按轮询拉取运行。
- 容器拉取 `vfaner/jync:2.8.0` / `latest`（GitHub/Gitee/Docker Hub 对应版本）后重建，性能回归与验证矩阵命令见 `docs/performance-regression.md`、`docs/verification-matrix.md`。
