# Jync v2.7.6 · 金仓流式、事件前镜像与 ETL 工作流增强

## 本版概要

本版默认启用金仓 `syslogical_output` 流式复制，新增消息队列事件前镜像、项目级目标标识符大小写与 ETL 工作流节点/调度能力，并加固多引擎 CDC 与页面性能。

## 新增

- **金仓 `syslogical_output` 流式复制**：默认通过 kingbase8 驱动逻辑复制 API 使用 `START_REPLICATION` 推送，降低延迟并在驱动/内核不支持时自动降级为拉取。
- **消息队列事件前镜像**：Kafka / RocketMQ 目标及一源多目标可选输出 UPDATE before 旧行镜像，默认关闭并支持大小限制、统计、预检与配置包导入导出。
- **项目级目标标识符大小写**：支持 AUTO / KEEP / UPPER / LOWER 策略，覆盖目标建表、全量、DDL 改写与 CDC DDL 任务。
- **ETL 工作流节点增强**：新增查询、等待、等待条件节点，HTTP 节点支持期望状态码、JSON 断言与输出变量，通知支持邮件及更多模板变量。
- **ETL 工作流调度增强**：支持运行中再次触发排队、单节点及下游重跑、工作流复制、节点失败重试与条件表达式扩展。
- **PG 异常基线批量重建**：项目列表支持批量重建 PG 槽丢失/PURGED 项目并汇总逐项目结果。
- **达梦 `RLOG_APPEND_LOGIC=1` 兼容**：直连 JDBC 目标支持部分列更新，其余目标仍提示保持为 2。

## 优化

- **一源多目标发布**：Spool 批量写入与 Redis Stream XADD pipeline 批量发布事件，减少逐条写入开销。
- **全量加载优化**：PG/金仓支持低相关性文本主键自动回退顺序扫描避免随机回表、PG14+ 按 heap block 并行与区间续传、`pg_stats` 直方图轻量切分、宽行/LOB 自适应 fetch size、小表字节阈值、共享实例并行上限可配置以及可选延迟唯一索引。
- **PG/金仓 CDC 热路径**：pgoutput 零拷贝解析、列类型名预计算与流式读取自适应等待；复用紧凑行 schema、预计算绑定下标与 JDBC 类型、复用目标 PreparedStatement 并缓存部分更新计划，LSN 比较与对象复用走标量/缓存路径；流式分组按真实变更行数提交、长连接不再按消息数重连，金仓空闲无待处理 WAL 时跳过 binary peek，增加可选 linger 窗口与流式 WAL 采样。
- **元数据库共址保护**：源/目标与外部元数据库位于同一 host:port 时给出提示并把全量并行度限制为不超过 2，降低共享实例被首轮全量拖垮的风险。
- **PG 全量与发布**：PG COPY 大段直写按 256 KiB 分块、publication 签名按内容缓存，减少重复查询与大段内存占用。
- **MySQL CDC 热路径**：组提交复用 LOB 标记，去掉默认路径逐事务全字段扫描。
- **消息队列**：合并 Kafka 健康探测 AdminClient 并限制单目标探测超时，优化 RocketMQ 批量消费与基线性能。
- **前端与界面**：按页面拆分脚本与样式、SVG 图标外置并带版本缓存、AI 助手按需加载；宽屏统一容器与看板/CDC 状态卡重排；列表筛选无过滤条件时跳过逐行 DOM 遍历，fanout 状态卡内容不变时不重绘。
- **文案与知识库**：补齐中英文提示与文档，统一 AI 工具说明和知识库中的参数与限制说明。

## 修复

- **PG 复制槽维护**：孤儿槽只扫描当前数据库，默认 24 小时宽限期，仍在使用 PG 逻辑 CDC 的项目不自动删槽，单次每源最多自动清理 5 个。
- **CDC 与界面升级补丁**：修复 MySQL binlog 反序列化失败后继续读取导致事件被跳过的问题（立即断流重放）；PG/金仓释放复制槽未删除成功时改为明确告警，先删槽再删 publication，并优先显示记录的槽名；金仓停止状态按实际插件显示流式/自动/拉取与计划槽名；外部元数据库不可用时不再提示恢复 H2 数据目录。
- **金仓/PG 分区发布**：金仓及 PG 13 以下不能直接发布分区父表时自动展开为叶子分区，并将叶子事件映射回父表；补充金仓槽早于 publication 创建时的明确诊断。
- **PG/金仓解析与流式**：修复 test_decoding 数组显式下界与转义解析、PG16 key tuple 兼容及流式映射边界；支持 PostGIS geometry/geography、bit/varbit 与 TIMETZ；分区确认前校验层级变化，PG/金仓回放 TRUNCATE（含 RESTART IDENTITY）；修复 DROP COLUMN 旧行重试、replica identity 错误分类、槽推进校验及 publication 名称沿用。
- **PG/金仓全量与结构同步**：修复 COPY 的 timestamptz 时区偏移与 Boolean/数值转换；保留索引 INCLUDE、访问方法与 NULLS NOT DISTINCT；按 MATERIALIZED VIEW 重建物化视图；修正 money 零小数位解析与序列对齐。
- **MySQL binlog**：修复 GTID 校验、SAVEPOINT 注释回滚、空缓冲位点推进与压缩事务事件解析问题。
- **MySQL CDC 与 8→5.7 兼容**：修复空闲目标连接失效误报、group commit 空事务位点推进、savepoint 恢复后的 spool LOB 检测、DATETIME 精度识别；新建表元数据缓存失效重读，字符集回退保留旧版列排序规则。
- **Oracle/达梦 LogMiner**：修复恢复下界清理目标不前进、达梦按需归档切换条件与位点推进、DDL/LOB/瞬态错误分类问题。
- **SQL Server CDC**：完善捕获实例缺列/计算列处理、缺列 UPDATE 部分更新与 LSN 恢复，避免缺失列被静默写入 NULL；修复 op3/op4 混合配对。
- **多引擎 CDC 与 fan-out**：加固 MySQL/LogMiner/YStream/fan-out TRUNCATE 回放、fan-out 裁剪与 spool 持久性及故障重基线、XA 分支校验、YStream 事务/保存点预算、Redis HASH 误判与目标 worker 恢复。
- **标识符与内置对象**：修复 Oracle/达梦/崖山源端带引号标识符大小写读取，精确过滤各数据库内置系统对象。
- **ETL 工作流与调度**：修复节点执行只读校验、取消等待、响应处理、续跑状态、定时触发禁用、并发队列边界、检查点保存失败终止续跑、进度按 runToken 精确清理、目标 schema 校验与自读保护绕过；多节点定期对齐 ETL 调度。
- **消息队列**：修复消息队列源过滤、RocketMQ 生命周期与表列映射、消费防毒丸及预检边界问题。
- **登录与权限**：修复登录/权限拒绝误报与 SSO 外部会话提示问题。

## 升级

- 无需改表。
- 金仓 `syslogical_output` 默认开启流式，需源库 `wal_level=logical` 并有可用 `max_wal_senders`；不支持时自动降级拉取，可设 `sync.cdc.pg.kingbase-streaming=false` 强制拉取。
- 金仓 publication 需在复制槽创建前存在（正常启动流程已保证），PG/金仓分区父表会自动展开为叶子分区发布。
- 目标标识符大小写默认 AUTO 保持原有行为；事件前镜像默认关闭；ETL 工作流新增节点与调度策略按需配置。
- 新增可选全量调优项：`sync.small-table-fast-path-max-bytes`、`sync.defer-unique-indexes-baseline`、`sync.metadata-shared-instance-parallelism-cap`，默认值保持兼容，可按需调整。
- jar 备份 `data/` 后替换 `jync.jar` 重启，容器拉取 `vfaner/jync:2.7.6` 或 `latest` 后重建。
