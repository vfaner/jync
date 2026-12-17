# Jync v2.7.5 · IoTDB 接入、ETL 工作流与 CDC 加固

## 本版概要

本版新增 IoTDB 源库与 ETL 目标、ETL 工作流 API 节点，并加固 MySQL / PG / 金仓 / 达梦 CDC。

## 新增

- **Apache IoTDB 源与 ETL 目标**：支持 2.0 表模型作为实时同步源、ETL 源和仅 APPEND 的 ETL 目标，目标表须预先创建。
- **ETL 工作流增强**：新增支持模板变量、加密请求头、超时取消和 URL 校验的 API / HTTP 节点，并支持自定义节点名称。
- **工作流安全开关**：系统设置可全局关闭 HTTP 请求与 SQL 回写节点。
- **中文提示完善**：补齐各引擎前置检查失败详情与常见错误排查建议。

## 优化

- **CDC 按表过滤**：在反序列化或解码前过滤 MySQL、PG、金仓、达梦和 YStream 的未选表事件。
- **MySQL CDC 热路径**：采用行映射直填、仅解码主键和压缩事务流式解析。
- **按表基线**：新增勾选表只做定向补基线。
- **全量与读取优化**：优化全量批量写入、表预览、Oracle 注释预加载、仪表盘采集和元数据快照。
- **序列对齐**：支持识别默认值 `nextval` 引用的跨 schema 序列。
- **工作流画布**：支持亮暗主题、点阵缩放和可搜索连接选择器。
- **CDC 追平与过滤**：MySQL 跳过无用的 ROWS_QUERY/ANNOTATE_ROWS 解析，LogMiner 大表集过滤分块下推，YStream 低流量按时间提交；精简 CDC 状态与提示文案。
- **ETL 与同步热路径**：ETL PG COPY 改为按行流式渲染并增加分段字节上限；工作流同次运行复用连接池；RocketMQ 异步发送可靠收口；缓存游标索引探测结果，补全配置包导入校验。

## 修复

- **外部基线**：补齐 MySQL GTID、PG 未来 LSN、SQL Server 保留范围与捕获实例时间、达梦 SCN 上界校验，并完善验证重跑与配置恢复。
- **MySQL binlog**：修复非事务表 COMMIT、DDL / 管理语句位点、Savepoint 预算和自动同步新表识别问题。
- **MySQL 连接**：binlog 连接跟随自定义 JDBC URL 的主机端口和 TLS 参数。
- **达梦 CDC**：修复无归档锚点、DDL owner、BIT 字面量和探测权限问题。
- **达梦源库与类型**：支持触发器自增、小写对象、过程 / 函数读取，并保留 BIT / TIME / NVARCHAR 与 CHAR / NCHAR 语义。
- **工作流与页面**：修复 Thymeleaf 内联模板解析、字符截断、外部基线通配范围和 MySQL 未知字符集回退问题。
- **CDC 稳定性**：修复 MySQL GTID 校验与 Savepoint 回滚预算、PG 绑定刷新/位点持久化/复制标识索引校验、LogMiner 瞬态错误分类与断点续挖、YStream 回滚/未选表过滤、SQL Server 角色与扫描预算问题。
- **界面交互**：修复登录页密码显隐、修改密码跳转、连接校验回跳角色、连接测试重复弹窗、健康检测失败后状态卡住、行数核对估算徽章及浏览器加载文案缺失问题。

## 升级

- 无需改表。
- IoTDB 需自备 JDBC 驱动并确保服务端 `timestamp_precision` 为 `ms`；ETL 目标表须预先创建且仅支持 APPEND。
- MySQL 8.0.20+ 可开启 `binlog_transaction_compression=ON` 降低传输量。
- RDS / Aurora 强制 TLS 时在连接参数或自定义 URL 配置 `useSSL=true` 或 `sslMode=REQUIRED`。
- jar 备份 `data/` 后替换 `jync.jar` 重启，容器拉取 `vfaner/jync:2.7.5` 或 `latest` 后重建。
