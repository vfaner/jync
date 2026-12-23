# Jync v2.8.0 · 同实例直写、并行增量、运行时调优与定时运维报告

## 本版概要

本版新增同实例服务端直写、并行增量与 PG 族同族 COPY、ETL 批次并行与重试、运行时性能参数、GaussDB pgoutput CDC、ETL 工作流设置变量节点、定时运维报告及性能回归工具。

## 新增

- **同实例服务端直写**：支持 PostgreSQL/Kingbase/openGauss/GaussDB/MySQL/MariaDB/Oracle/达梦/崖山/SQL Server 等空/非空目标的同实例直写，并支持 UUID 主键分块边界直通。
- **并行增量与同族 COPY**：PG 族新增 COPY OUT→COPY IN 直通与 staging merge，增量按主键范围并行 COPY/批量写入，支持 staging bulk load、路径耗时观测与失败回退。
- **ETL 批次并行与重试**：支持全局/批次并行度、有界在途窗口与动态并发门控，成员失败隔离，并可重试失败、跳过或取消成员（含未启动的排队成员）。
- **运行时性能参数**：系统设置页新增 26 项性能参数在线调整与按目标库阈值覆盖，支持编辑、重置、按节点刷新及配置包导入导出；项目进度页支持单任务增量并行阈值覆盖。
- **GaussDB CDC 与 BINARY COPY**：GaussDB 支持 pgoutput 拉取式 CDC（publication 自动刷新、槽位兼容、扩展类型重放）；PG 族 BINARY COPY 支持 uuid/json/jsonb/time/timetz/timestamptz、一维数组及 infinity 等特殊值。
- **ETL 工作流与变量**：ETL 工作流新增设置变量节点（SET_VAR）；ETL 变量新增日期时间区间、上次成功时间、时间戳等内置值，并支持自定义变量覆盖同名内置变量。
- **Redis 字段命名与映射**：缓存投影新增 `SNAKE_TO_CAMEL` 命名策略与按表字段映射，适配 JavaBean 字段名并在 HASH 模式下清理旧目标字段。
- **告警与完成通知**：新增 CDC 日志保留风险、CDC 事务缓冲压力、工作流卡死告警与 ETL 批次完成通知；告警设置按同步/CDC/ETL/迁移/基础设施分组，通知模板支持分类编码、项目 ID 等变量，邮件复用 Webhook 模板。
- **定时运维报告**：独立页面管理多条日报/周报/月报，支持全量或指定对象范围、Webhook/邮件、模板、AI 摘要、失败重试、发送历史筛选与 CSV 导出、可配置保留；新增模板预览、环比统计、期间恢复告警统计、告警恢复历史页及 AI 助手只读查询工具。
- **可观测性与性能回归**：Prometheus 新增运行时参数、阈值与 ETL 批次并行度指标，提供性能回归基线、并发/故障/跨产品验证脚本及 GitHub Actions CI。

## 更新与优化

- 增量小窗口按每 worker 约 5000 行收敛并行度，降低范围拆分与线程开销，连续失败后自动回退单流并进入表级退避。
- NULL 光标行增量探测在刷新间隔内缓存单行探针，无 NULL 行时不再附带额外查询。
- CDC 大事务自动抬升按行数/字节包络联动调整，减少无效缓冲占用。
- 优化 PostgreSQL 文本读取、随机主键全量加载，以及 Redis 字段名解析与序列化开销。

## 修复

- 修复跨产品 BINARY COPY 的 jsonb 版本字节、openGauss `DATE[]` 元数据、PG `TIMETZ` ETL 偏移丢失及多维/H2 数组回退问题。
- 修复 PostgreSQL 逻辑 CDC 解码失败静默跳过与 pgoutput PostGIS 类型解析问题。
- 修复 Oracle LogMiner 将无 CURRENT redo 的非活动 RAC thread 误判为 PURGED、在线 redo 覆盖判断缺少 RESETLOGS/CURRENT_SCN 校验，以及 MySQL 生成列与包超限误判问题。
- 修复 SQL Server moved-key before-image 配对、空捕获实例过保留期误钳位，以及 PostgreSQL 流式事务 stall 超时、YStream 预算重置、MySQL binlog 记账与 CDC TRUNCATE 边界问题。
- 修复 ETL 批次取消后重试遗漏未启动排队成员、成员查询超时隔离与节点崩溃恢复历史问题。
- 修复同实例直写触发器/连接中断回退、并行 COPY 断连/租约丢失/取消与 staging 清理问题。
- 修复目标表大小写变体复用、并行增量失败并发回退、失败表游标泄漏与进度污染问题。
- 修复 ETL 工作流只读 SQL 方言校验、取消时脚本/查询注册竞态、等待条件瞬时错误直接失败及历史运行误关联问题。

## 升级

- 新列与定时报告表由 `ddl-auto=update` 自动追加，无需手工改表；升级前建议备份 `data/` 后替换 `jync.jar` 重启。
- 内嵌 H2 为 2.3.232，本版移除 H2 2.1 旧引擎与首启迁移器；2.1 格式存量库请先用 v2.7.2–v2.7.6 完成自动迁移，或从旧版本导出配置包后导入。
- 新参数默认保持旧行为（批次并行度 1、增量并行阈值 0、工作流卡死告警 30 分钟），可按需调整；GaussDB CDC 需 `wal_level=logical` 且不支持复制协议时自动按拉取运行。
- 容器拉取 `vfaner/jync:2.8.0` 或 `latest` 后重建；性能回归与验证矩阵命令见 `docs/performance-regression.md`、`docs/verification-matrix.md`。
