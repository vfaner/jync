# Jync v2.7.2 · 等保安全基线、国密一期、导入导出闭环与全量提速

## 本版概要

v2.7.2 带来安全加固页签（等保三级技术支撑）与国密一期；实时同步模板升级为带下拉的 Excel 并新增配置导出闭环；目标库进程级故障后五引擎自动续跑；全量流式读断连不再跨表级联；逐族驱动级优化与小表快路径显著缩短全量墙钟。涉及安全合规、批量导入、CDC 稳定性或全量性能的用户建议升级。

## 新增

- **安全加固页签（等保三级技术支撑）**：连接信息三档脱敏（「暂时显示」回显一次并写审计）、口令策略（长度/复杂度/轮换/历史）、单用户会话上限、双因素 TOTP（自助注册 + 一次性恢复码）、审计哈希链、审计日志外送（syslog / HTTP）与「套用等保三级推荐基线 + 自检清单」；全部默认等于旧行为。
- **国密一期**：加密套件可切 SM4-GCM / SM3（默认仍 AES-256-GCM / SHA-256，切换即时生效）；新密文带 `enc:sm4:` 前缀，令牌摘要用 SM3，Webhook 并行发送 HMAC-SM3 签名头；存量双套件可读，切换免迁移。
- **Excel 模板与配置导出**：实时同步模板默认 `.xlsx`，固定值列带下拉（捕获策略收敛为 CDC 中文别名、导入按源库自动解析引擎），示例行填全 18 列，导入认 csv/xlsx 双格式与中英值词汇；项目详情新增「导出配置 CSV」，改一改即可再导入。

## 优化

- **基线/ETL 批量拷贝快路径**：PG 基线走 COPY 协议（`sync.pg-copy-baseline`）、ETL 的 APPEND 写入（不可续跑、无流式 LOB、原生 PG 目标）复用同一通道、SQL Server 基线走 SQLServerBulkCopy（`sync.mssql-bulk-baseline`）；三者门槛一致（首趟 INSERT 捷径、有主键、无流式 LOB 列），段失败回滚后回落批量 upsert（逐行错误粒度不丢），块级重试走原生 upsert 吸收重复；openGauss/金仓等 PG 族与无主键表保持批量；ETL 的 APPEND 写入同样接 Oracle `APPEND_VALUES` 与 SQL Server BulkCopy（precision/scale 取自目标列参数元数据）。
- **逐族驱动级提速**：PG 族七种预设 URL 默认 `reWriteBatchedInserts=true`（批写入折多行 VALUES）；MySQL 族加客户端语句缓存；Oracle 预置连接开隐式语句缓存；SQL Server 预置 URL 关闭字符串参数 Unicode 隐式转换；PG 14+ 大事务流式解码；Web 响应 gzip。
- **Oracle 基线直接路径**：首趟 INSERT 捷径附加 `APPEND_VALUES` 提示，绕过缓冲区缓存直写高水位线之上，大表基线可快数倍；提示是建议性的，不适用时优化器自动忽略。直接路径会跳过 INSERT 触发器并在提交前持表级排他锁，目标表带触发器时可关 `sync.oracle-direct-path-baseline`（达梦同族方言但语义不同，保持批量）。
- **全量墙钟**：小表快路径 `sync.small-table-fast-path-rows`（默认 5 万）单趟读完免采样与逐块 checkpoint；`max-concurrent-tables` 与 `full-load-parallelism` 纳入运行时热调；流式读断连后隔离污染连接，单点断连不再跨表级联。
- **消息队列与中继加固**：RocketMQ 基线与 ETL 写入按 key 选队列 + 异步屏障；超大记录统一致命停机；Redis 中继 XTRIM 节流、消费批量与 max.poll.records 压堆峰；spool 位点原子改名与 cap 预警；codec→decoder 闭环测试钉住两跳中继契约。
- **依赖治理**：内嵌 H2 升 2.3.232 并首启自动迁移旧引擎库；多项依赖漏洞治理。
- 另优化若干小项（ETL 常量 header 缓存、导出表清单排序、批量导入去重复源查询等）。

## 修复

- **目标库连通性自愈**：Connection refused 等连通性失败不再累计 APPLY_STRIKE_OUT，五引擎退避重试、目标恢复自动续跑；确定性写入失败仍 5 次停摆。
- **ETL 同源误判**：改表级重叠判定，放开同库不同表与跨实例同名表。
- **CDC/ETL 审查修复**：PG 停车前租约复核；LogMiner/Binlog 自动补列对齐三引擎；PG/SqlServer 换主不误熔断；ETL checkpoint 保存失败不再记假失败。
- **安全加固三轮审查修复**：MFA 与需改密死锁、TOTP 用户级滑动锁、恢复码 BCrypt、管理员重置吊销会话、口令历史动态分页；恢复码并发消费加锁（同一码不能放行两个会话）、重置口令同步吊销该用户 API 令牌、MFA 放行前缀收紧；审计链并发与转发计数、改密弹窗 UX 等复审小项。
- **批量拷贝快路径修复**：SQL Server BulkCopy 按源元数据下发真实 precision/scale（DECIMAL 不再截断、DATETIME2 保留小数秒）；PG COPY 加原生 PG 类型闸，RaseSQL/SeaboxSQL 等复用 pgjdbc 的 PG 系保持批量；ETL COPY 段回落改安全回滚（断连不再掩盖原始错误）。
- **H2 旧引擎回落**：旧引擎库回落外部 jar 并在缺资源时给出 IDE 指引。
- 另修复若干小项（CSV 首格 "PK" 误判、富文本/乱序单元格读取、Redis 未装配提示等）。

## 升级

- 元数据库自动演进（`totp_enabled` 可空列、H2 2.3.232 自动迁移）；配置包不携带双因素密钥，换实例需重新注册；升级前备份元数据库与 data 目录。
- 行为变化：目标库故障恢复后任务自动续跑（2.7.1 停摆的仍需启用一次）；TOTP 连败 5 次锁 15 分钟（跨会话）；小表全量不再支持表内断点续跑（重试整表幂等重放）；PG 族预置 URL 带批重写（extraParams 可覆盖）；管理员重置口令会吊销该用户全部 API 令牌（需重新签发）；套用等保基线后，存量账号下次登录需改密一次（口令年龄从改密时起算）。
- jar：备份 `data/` 后替换 `jync.jar` 重启；容器：拉取 `vfaner/jync:2.7.2`（或 `latest`）后重建。
