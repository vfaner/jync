# Jync v2.8.0 · 同实例直写、并行增量与 ETL 批次并行增强

## 本版概要

本版扩展同实例服务端直写与同族 COPY 快路径，新增并行增量窗口、ETL 批次并行/失败重试、GaussDB pgoutput CDC、跨产品 BINARY COPY 扩展类型/数组矩阵，以及运行时性能参数页面、Prometheus 指标与性能回归基线。

## 新增

- **同实例服务端直写扩展**：PostgreSQL/Kingbase/openGauss/GaussDB/MySQL/MariaDB/Oracle/达梦/崖山/SQL Server 等支持空目标与非空目标同实例服务端 INSERT/SELECT/ON CONFLICT/MERGE/OUTPUT 直写；支持原生与字符串 UUID 主键分块边界直通。
- **增量多路径优化**：PG 族 COPY OUT→COPY IN 直通与 staging merge、按主键范围并行 COPY/批量增量、staging bulk load、并行失败回退单流与表级退避、阶段耗时与窗口行数观测、阈值建议。
- **ETL 批次并行与重试**：支持全局/批次级并行度覆盖、有界在途窗口与动态并发门控、取消/失败隔离、只重试失败/跳过/取消成员（含取消后未启动的排队成员）、成员级实时进度与并行度历史。
- **GaussDB CDC 与跨产品 BINARY COPY**：GaussDB 支持 pgoutput 拉取式 CDC（publication 自动刷新、`confirmed_flush` 槽位兼容、扩展类型重放）；PG 族 BINARY COPY 支持 uuid/json/jsonb/time/timetz/timestamptz、常见一维数组及 json/jsonb 数组、特殊数值/时间 infinity、目标列目录驱动编码与 UUID/JSON 文本桥接。
- **运行时性能参数**：系统配置页新增运行时可调性能参数卡片（19 项白名单 + 按目标库阈值覆盖、分类展示、审计、清空恢复默认），项目进度页支持项目级并行阈值覆盖；配置包导入后立即刷新当前实例。
- **可观测性与基准**：Prometheus 新增运行时参数、按目标/项目生效阈值、ETL 批次并行度/覆盖批次数等指标；新增 `scripts/performance-regression.sh` + 基线 JSON 自动对比、并行/ETL 真实库故障矩阵、并发长稳套件、跨产品矩阵及 GitHub Actions CI。

## 优化

- PG 族/信创产品同族 COPY 与同实例直写覆盖更多目标类型；非空目标暂存表合并与并行增量窗口减少逐行写入开销。
- 增量小窗口按每 worker 约 5000 行收敛有效并行度，降低范围拆分、连接借用与线程初始化开销；连续失败自动回退并退避。
- ETL 批次并行连接池按并行度分配、成员队列等待与并行运行计数可见；批次失败重试沿用检查点，避免重复写入。
- 运行时调优改为元数据库持久化并按节点刷新，避免改配置重启；配置包导入导出覆盖标量与目标库覆盖。

## 修复

- 修复跨产品 BINARY COPY 目标类型映射导致的 jsonb 版本字节、openGauss `DATE[]` 元数据报告、PG `TIMETZ` ETL 偏移丢失及多维/H2 数组回退问题。
- 修复取消 ETL 批次后重试遗漏未启动排队成员的问题；补充成员查询超时隔离与节点崩溃恢复历史。
- 加固同实例直写触发器/连接中断回退、并行 COPY 断连/租约丢失/取消与 staging 清理，补充真实库故障注入回归。
- 修正 H2 源 ETL 时间精度、运行日志/审计与配置包运行时参数往返问题。

## 升级

- `etl_batch.parallelism`、`etl_batch_run.parallelism/retry_of_run_id` 等新列由 `ddl-auto=update` 自动追加，无需手工改表；升级前仍建议备份 `data/` 后替换 `jync.jar` 重启。
- 内嵌 H2 元数据库为 2.3.232，本版起移除 H2 2.1 旧引擎与首启自动迁移器；仍为 2.1 格式（写格式 2）的存量库请先用 v2.7.x 启动完成自动迁移，或从旧版本导出配置包后导入。
- 新运行时参数与批次并行度默认保持旧行为（全局批次并行度默认 1，增量并行阈值默认 0 关闭）；可在系统设置页按需调整。
- GaussDB CDC 需源库 `wal_level=logical` 并使用内置 `pgoutput`；不支持 `START_REPLICATION` 时按轮询拉取运行。
- 容器拉取 `vfaner/jync:2.8.0` / `latest`（GitHub/Gitee/Docker Hub 对应版本）后重建；性能回归与验证矩阵命令见 `docs/performance-regression.md`、`docs/verification-matrix.md`。
