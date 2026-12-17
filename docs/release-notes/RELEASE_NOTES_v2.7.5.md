# Jync v2.7.5 · IoTDB 接入、CDC 按表过滤与中文提示完善

## 本版概要

本版新增 Apache IoTDB 源库接入，重点优化“只同步部分表”时的 CDC 过滤与追平速度，并统一完善中文提示展示。

## 新增

- **Apache IoTDB 源库**：支持 2.0 表模型作为实时同步源（轮询 / 全表比对）和 ETL 源，按 `TIME + TAG` 复合主键读取，支持基线空 TAG 校验、类型映射与元数据批量读取。
- **中文提示完善**：PostgreSQL / 金仓、SQL Server、Oracle / 达梦、崖山 YStream 的前置检查失败详情均已中文化；统一整理超时、连接回收、GaussDB 批量模式、空间不足、唯一约束冲突等排查建议，中英文界面分别显示；MySQL binlog 策略卡片补充“实例级 binlog”和事务压缩说明。

## 优化

- **CDC 按表过滤与提速**：MySQL binlog 在反序列化阶段直接跳过未勾选表行事件，并复用压缩事务解析器、缓存表绑定；PostgreSQL `test_decoding`、Oracle / 达梦 LogMiner、YStream 同样在客户端提前过滤。新增勾选表采用定向补基线，减少无谓解码、内存占用和追平时间。
- **全量与读取热路径**：优化 CDC 行映射、pgoutput 解析、全量批量写入、表预览主键读取、Oracle 注释预加载、仪表盘资源采集缓存和元数据快照计算。

## 修复

- 修复外部基线通配范围及 MySQL 未知字符集/排序规则回退问题。

## 升级

- 无需改表。
- IoTDB 需自备 `iotdb-jdbc-2.0.10-jar-with-dependencies.jar`，服务端 `timestamp_precision` 须为 `ms`。
- MySQL 8.0.20+ 可开启 `binlog_transaction_compression=ON` 降低传输量；PostgreSQL / 金仓建议给复制账号补齐 publication 权限以使用服务端按表过滤。
- jar：备份 `data/` 后替换 `jync.jar` 重启；容器：拉取 `vfaner/jync:2.7.5` 或 `latest` 后重建。
