# Jync v2.7.4 · 全量与 CDC 提速、金仓逻辑解码与可靠性加固

## 本版概要

本版重点提升全量与 CDC 吞吐，新增金仓逻辑解码、PostgreSQL 流式复制和切换前序列对齐，并修复数据正确性与安全问题。

## 新增

- **全量提速**：非空目标暂存合并支持主流数据库，MySQL 空目标支持 `LOAD DATA`，PG/SQL Server 支持大字段流式加载。
- **逻辑 CDC**：金仓新增 `syslogical_output` 二进制插件，PostgreSQL 新增 pgoutput、publication 自动维护与流式复制。
- **CDC 吞吐**：MySQL、PG、SQL Server、LogMiner、YStream 支持事务分组提交，JDBC 目标支持连接复用与按表并行回放。
- **ETL 批量**：ETL 写 MySQL 支持 `LOAD DATA` 与暂存表 `UPSERT` 合并。
- **运维能力**：新增切换前「对齐序列」、飞书机器人只读问答和官网升级源。

## 修复

- **唯一索引与字段保真**：修复部分唯一索引 `WHERE` 谓词丢失，并保留 Oracle、PostgreSQL、达梦、崖山、DB2 同族同步的字段类型、精度与语义。
- **CDC 正确性**：修复 SQL Server 多捕获实例预算、MySQL `SAVEPOINT` 回滚与压缩事务、PG 绑定刷新、YStream checkpoint 及金仓系统扩展对象过滤等问题。
- **全量状态**：每张表全量完成后立即落库并区分「排队中/加载中」，避免完成表显示装载中或中断后整表重跑。
- **ETL 与配置**：修复 ETL 空写入模式、MySQL 多段覆盖回退误删数据和跨库 UPSERT 索引探测问题，并加强连接引用与配置包导入校验。
- **安全加固**：修复 MFA 会话绕过、改名遗漏资源归属、降权会话仍有效、AI Provider 并发覆盖及机器人回调限流与密钥脱敏问题。
- **状态与校验**：修正 CDC 基线进行中/已停止状态与 PG/金仓传输方式显示；完善开放集成令牌过期、Webhook 事件校验与密钥不可读提示；Redis fanout 引用阻止删除和修改；完成通知 Webhook 与邮件通道隔离；数据库连接与配置包导入校验端口范围。

## 优化

- **性能**：PG 分组提交单行事务约 9.8 倍，流式延迟由约 500ms 降至 11ms，非空目标暂存合并约 2.3–3.2 倍。
- **内存与日志**：紧凑化 CDC 缓冲并限制 LOB 落盘范围，重复日志与空闲轮询统一降噪。

## 升级

- 无需改表；低配或共用库建议调低 `full-load-parallelism` 与 `max-concurrent-tables`，MySQL `LOAD DATA` 需服务端开启 `local_infile`。
- 金仓旧复制槽沿用原插件，切换 `syslogical_output` 需重建基线；切换写入前可按需执行「对齐序列」。
- jar：备份 `data/` 后替换 `jync.jar` 重启；容器：拉取 `vfaner/jync:2.7.4` 或 `latest` 后重建。
