# Jync 捷同 · 异构数据库实时同步工具

> **Jync**：**J** 代表 Java，**ync** 是 sync 的缩写；中文名 **捷同**，寓意敏捷同步、两库皆同。
> 单 JAR 交付的异构数据库同步引擎：分块并行的全量、只读零侵入的增量、秒级的日志 CDC，外加按 SQL 取数的 ETL、专属迁移与 Redis 缓存投影。

**简体中文** | [English](README_EN.md)

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Java 17+](https://img.shields.io/badge/Java-17%2B-orange.svg)](https://openjdk.org/)
[![Spring Boot 4.1](https://img.shields.io/badge/Spring%20Boot-4.1-brightgreen.svg)](https://spring.io/projects/spring-boot)
[![Version](https://img.shields.io/github/v/release/vfaner/jync?label=version)](https://github.com/vfaner/jync/releases)
[![Docker Sponsored OSS](https://img.shields.io/badge/Docker-Sponsored%20OSS-2496ED?logo=docker&logoColor=white)](https://hub.docker.com/r/vfaner/jync)
[![GitHub star](https://img.shields.io/github/stars/vfaner/jync?label=GitHub%20star)](https://github.com/vfaner/jync)
[![Gitee star](https://gitee.com/super_rgh/jync/badge/star.svg?theme=dark)](https://gitee.com/super_rgh/jync)

<p align="center">
  <a href="docs/images/jync.png" target="_blank" rel="noopener"><img src="docs/images/jync.png" alt="Jync 捷同 · 异构数据库实时同步工具" width="760"></a>
</p>

Jync 是面向**信创迁移与异构数据集成**的开源同步工具：单个 jar 启动，浏览器完成建连接、选表、配调度与启动；在 **36 种数据库（另支持自定义 JDBC 类型）** 之间持续同步**结构与数据**，另有三条不走 JDBC 的专属迁移链路（Elasticsearch / OpenSearch → Easysearch、MongoDB → MongoDB、MongoDB → KingbaseES）。

自身不依赖 Kafka、Flink、ZooKeeper，也不需要编写作业代码；如需事件驱动，可把日志 CDC / ETL 结果发布到 Kafka / RocketMQ，也可以从 Kafka / RocketMQ 消费事件写入数据库或 Redis（均为可选）。Apache-2.0 协议，可完全私有化部署、内网离线运行。覆盖全量、轮询、日志 CDC、ETL 与工作流、Redis 缓存投影、Kafka / RocketMQ 事件目标与源、一源多目标分发，并提供可选 AI 运维助手。

**目录** · [核心亮点](#核心亮点) · [架构与数据通路](#架构与数据通路) · [多目标集群与中继](#多目标集群与中继) · [界面速览](#界面速览) · [AI 智能体](#ai-智能体可选) · [支持的数据库](#支持的数据库) · [快速开始](#快速开始) · [技术栈与架构](#技术栈与架构) · [文档与测试](#文档与测试) · [参与贡献](#参与贡献) · [开源协议](#开源协议)

## 核心亮点

- **一个 JAR 就够**：Spring Boot 单体 + Thymeleaf SSR + 内嵌 H2，零外部依赖，内网离线可用。
- **全量快而稳**：主键 keyset 分块、单表并行、流式读取、逐块提交与检查点；同实例支持服务端直写与 UUID 主键直通，大表基线走批量拷贝协议（PG COPY / SQL Server BulkCopy / Oracle APPEND_VALUES，失败自动回落批量）；实测 1000 万行约 24 秒（开启任务并行）；停机、断网、进程被杀都可从检查点续传，写入幂等；单笔源事务超限时按观测行数/字节包络自动抬升上限并重放（有界），到硬顶才停车并给出建议值。
- **增量很轻**：轮询只读游标之后的变化，大窗口按主键范围并行 COPY/批量写入并自动回退退避；六类源库可切换日志 CDC，秒级延迟。
- **结构与数据一起走**：缺表自动建表、索引、视图与存储过程，内置各方言类型映射与函数转换。
- **一源多目标**：一份源数据分发到多个目标，各自独立位点与补数。
- **ETL 与工作流**：按 SQL 取数写入 JDBC / 消息队列（覆盖 / 追加 / 区间覆盖 / UPSERT，断点续跑与预检），批次支持并行度与成员级失败重试；任务可编排成 DAG（条件 / 设置变量 / 脚本 / 查询 / 等待 / 等待条件 / API / 通知等内置节点），按成功 / 失败 / 始终分流，提供拖拽画布、运行监控与 JSON 导入导出。源和目标可以是同一个库——清洗旧表写新表直接可用，只有「源 SQL 读取了要写入的那张表」才会被拒绝（防止自我覆盖），跨实例同名表、不同 schema、同机不同端口都放行。
- **Redis 缓存投影**：选中的表投影为 Redis 缓存（前缀、TTL、值格式、字段命名策略/按表字段映射可选，方便映射为 JavaBean 字段名），CDC 变更同步更新或删除。
- **消息队列双角色**：Kafka / RocketMQ 既是事件目标（按行 JSON、主题模板、初始快照），也可作为项目源把事件写回 JDBC / Redis。
- **专属迁移**：Elasticsearch / OpenSearch → Easysearch、MongoDB → MongoDB / KingbaseES，带预检、进度与运行记录。
- **运行时调优与观测**：系统设置页可在线调整 26 项性能参数并支持按目标库阈值覆盖，项目进度页可设置单个任务的增量并行阈值；Prometheus 指标、性能回归基线与验证脚本随包提供。
- **安全、角色与告警**：三角色与资源归属、口令与密钥加密存储、CSRF、应用内 HTTPS；连接地址可按**三档脱敏**（完整 / 脱敏 / 严格）展示，viewer 角色始终只看到脱敏值，「暂时显示」写审计；存储加密与签名支持**国密套件**（SM4-GCM / SM3，系统配置可切换，默认 AES-256-GCM / SHA-256，存量数据无需迁移）；提供等保三级技术支撑（口令策略、TOTP、审计哈希链与推荐基线自检）；元数据库可换 MySQL / PostgreSQL / Oracle / 达梦 DM8 / 崖山 YashanDB / 人大金仓 KingbaseES / GaussDB；同步失败、CDC 停摆/日志保留风险/事务缓冲压力、工作流卡死等可推送钉钉 / 企业微信 / 飞书 / Webhook / 邮件（SMTP）；「通知设置」另提供按需开启的**完成通知**（基线完成、ETL/批次/工作流运行成功等）。
- **集成与 AI**：开放集成（API 令牌 + REST + Webhook 签名）与 CSV 批量导入；可选 AI 运维助手自然语言查状态、断流自检与任务草稿；可开启**定时运维报告**（日报 / 周报 / 月报汇总状态、同步与告警，可选用 AI 生成摘要后推送 Webhook / 邮件）与**钉钉/飞书机器人只读问答**（验签/解密回调 + 白名单 + 限流，写入类操作不执行）。

## 架构与数据通路

<p align="center">
  <a href="docs/images/topo-pipelines.svg" target="_blank" rel="noopener"><img src="docs/images/topo-pipelines.svg" alt="Jync 数据通路总览：同步链路与取数编排" width="860"></a>
</p>

| 通路 | 源侧要求 | 延迟 | 适用 |
|---|---|---|---|
| 全量基线 | 只读账号 | 一次性 | 首播、补数、对账基线 |
| 轮询增量 | 只读账号 + 游标列 | 秒～分钟（按调度） | 无日志权限、不允许任何侵入 |
| 日志 CDC | binlog / 归档 / 逻辑解码等前提 | 秒级 | 生产库实时同步，零触发器零轮询压力 |
| Redis 缓存投影 | 随同步 / CDC 附带 | 随行 | 热点表缓存、会话与画像读取 |
| 消息队列双角色 | Kafka / RocketMQ 可选 | 秒级 | 事件分发下游、跨系统事件回写 |
| ETL 任务 / 工作流 / 批次 | 按 SQL 取数 | 按调度 | 报表加工、跨库取数、DAG 编排与批量执行 |

六类日志 CDC：MySQL binlog、Oracle LogMiner、达梦 LogMiner、PostgreSQL 系逻辑解码（含金仓 syslogical_output、GaussDB pgoutput）、SQL Server CDC、崖山 YStream；前提清单见下文 [CDC 前提](#cdc-前提任务页自检逐项检查)。

## 多目标、集群与中继

<p align="center">
  <a href="docs/images/topo-cluster.svg" target="_blank" rel="noopener"><img src="docs/images/topo-cluster.svg" alt="多实例集群、fan-out 中继与分级部署拓扑" width="860"></a>
</p>

- **一源多目标 fan-out（推荐）**：默认 1 个主目标 + 最多 19 个额外目标（可配 2–100）；每个目标独立位点、独立中继、独立进度，一个目标故障不影响其他目标。适合一个源库多个下游（报表库、查询库、灾备库、分库）。
- **中继传输**：fan-out 的源侧读取与目标侧写入之间隔一层中继（spool 磁盘或 Redis），慢目标自己积压、自己重放，不拖住源库与其他目标。
- **多实例集群**：多个实例共享同一外部元数据库、前置负载均衡；数据库租约保证同一项目 / 任务只有一个执行者，节点故障租约过期即由其他实例接管。组合示例与 K8s 清单见 [多实例高可用部署](docs/deploy-cluster.md)。
- **分级部署（中间库中转）**：每一级都是独立 Jync 项目，中间库既是上一级目标、也是下一级源库；Jync 节点之间不直传数据，HTTPS 仅用于各节点管理界面。分级每多一跳，端到端延迟叠加一级；适合总部 / 分支机构分级汇聚或分发。
- **两地网络不通也能中继**：在双方都可达的跳板机上放一个中间库（临时实例即可），源侧 Jync 把它当目标写、目的侧 Jync 把它当源读——中间库是唯一交汇点，两跳实例之间不互连。例如西安 ⇄ 南京直连不通、但各自到跳板机可达时，西安 → 跳板机中间库 → 南京即成链路（拓扑图面板 ④）。
- **消息队列也能当交汇点**：Broker 放在双方均可达区，源侧 Jync 把日志 CDC / ETL 的行事件（UPSERT / DELETE / SNAPSHOT，含初始快照）发布到 Kafka / RocketMQ，目的侧 Jync 以 MQ 源消费写回数据库或 Redis；第二跳可按首条事件自动建表（时间 / 二进制要原生类型就先建好目标表），目标事务提交后才提交消费位点（at-least-once）。与中间库中继相比，免去在跳板区养一个数据库实例，代价是只走行事件、不走索引 / 视图 / 存储过程等完整结构（拓扑图面板 ⑤）。

## 界面速览

<!-- 两行三列等宽；同行选长宽比接近的截图，等宽下高度自然齐平，无需维护缩略图副本。 -->
<table>
  <tr>
    <td align="center" width="33%"><a href="docs/images/jync_kanban.png" target="_blank" rel="noopener"><img src="docs/images/jync_kanban.png" alt="看板" width="100%"></a><br><sub><b>看板</b> · 资源、任务与 24h 趋势</sub></td>
    <td align="center" width="33%"><a href="docs/images/jync_db.png" target="_blank" rel="noopener"><img src="docs/images/jync_db.png" alt="连接管理" width="100%"></a><br><sub><b>连接管理</b> · 源 / 目标分栏</sub></td>
    <td align="center" width="33%"><a href="docs/images/jync_xiangmu.png" target="_blank" rel="noopener"><img src="docs/images/jync_xiangmu.png" alt="实时同步任务" width="100%"></a><br><sub><b>实时同步任务</b> · 状态、上次同步与详情</sub></td>
  </tr>
  <tr>
    <td align="center"><a href="docs/images/jync_mq.png" target="_blank" rel="noopener"><img src="docs/images/jync_mq.png" alt="消息队列目标" width="100%"></a><br><sub><b>消息队列</b> · Kafka / RocketMQ 事件目标与源</sub></td>
    <td align="center"><a href="docs/images/jync_etl_workflow_edit.png" target="_blank" rel="noopener"><img src="docs/images/jync_etl_workflow_edit.png" alt="ETL 工作流画布" width="100%"></a><br><sub><b>ETL 工作流</b> · 拖拽 DAG 画布与条件分流</sub></td>
    <td align="center"><a href="docs/images/jync_docs_api.png" target="_blank" rel="noopener"><img src="docs/images/jync_docs_api.png" alt="开放集成" width="100%"></a><br><sub><b>开放集成</b> · API 文档与令牌 · <a href="docs/images/jync_docs_api_debug.png" target="_blank" rel="noopener">在线调试</a></sub></td>
  </tr>
</table>

> 更多界面（日志 CDC、性能曲线、列清洗、告警、暗色主题等）见[官网功能页](https://jync.qqmu.com/features.html)。

## AI 智能体（可选）

AI 只做**助手**，不参与同步链路：未启用供应商时不产生任何外部请求，`sync.ai.enabled=false` 可整体移除。

<!-- 三图长宽比不同（1.44 / 1.68 / 2.11），按长宽比给宽度属性，渲染高度即齐平。 -->
<table>
  <tr>
    <td align="center" width="33%"><a href="docs/images/jync_ai_kefu.png" target="_blank" rel="noopener"><img src="docs/images/jync_ai_kefu.png" alt="AI 智能体" width="68%"></a><br><sub><b>AI 智能体</b> · 自然语言查状态、诊断与自检</sub></td>
    <td align="center" width="33%"><a href="docs/images/jync_xiangmu_suoyin_ai.png" target="_blank" rel="noopener"><img src="docs/images/jync_xiangmu_suoyin_ai.png" alt="AI 起草" width="79%"></a><br><sub><b>结构转换 AI 起草</b> · 候选 SQL 人工审阅后保存</sub></td>
    <td align="center" width="33%"><a href="docs/images/jync_ai.png" target="_blank" rel="noopener"><img src="docs/images/jync_ai.png" alt="AI 配置" width="100%"></a><br><sub><b>AI 配置</b> · 协议、模型与深度思考 · <a href="docs/images/jync_ai_add.png" target="_blank" rel="noopener">新增供应商</a></sub></td>
  </tr>
</table>

- **问状态不用翻页面**：任务状态、进度与吞吐、源/目标行数、数据库指标、当前告警、ETL 最近结果、CDC 缓冲上限与抬升状态都有只读工具；CDC 断流时逐项自检前提，按「告警 → 任务 → 日志流 → 自检 → 文档」给依据明确的结论。
- **运行态变更由页面完成**：AI 准备动作与影响说明，执行由页面按钮发起并再次校验角色与归属；AI 不执行 SQL、不删任务、不改白名单外配置。
- **知识库随包、模型任选**：用法与已知限制来自随包文档，不联网检索、查不到就说查不到；OpenAI 兼容（含国产端点与自建）、Anthropic、Ollama，密钥加密存储、页面不回显。
- **额外触达**：可开启**定时运维报告**（日报 / 周报 / 月报汇总项目、变更日志、告警与 ETL 情况，经告警 Webhook / 邮件推送；AI 摘要可选，不可用时退回原始事实）与**钉钉/飞书机器人只读问答**（应用机器人验签/解密回调，白名单默认全拒、按会话限流，只下发只读工具）。配置与边界见 [AI 运维摘要与钉钉/飞书机器人](docs/ai-ops.md)。

## 支持的数据库

内置 **36 种**预设类型（含 19 种国产 / 信创库），其中 25 种驱动随包内置；下图是官网的数据库能力地图（上半部分为 JDBC 实时同步 / ETL 矩阵，底部为独立的专属迁移链路）。

[![数据库能力地图与专属迁移链路](docs/images/jync_dbmaps.png)](https://jync.qqmu.com/database.html)

- **六类日志 CDC**：MySQL binlog、Oracle LogMiner、达梦 LogMiner、PostgreSQL 系逻辑解码（含金仓 syslogical_output、GaussDB pgoutput）、SQL Server CDC、崖山 YStream。
- **实时同步只作源的引擎**：Doris、ClickHouse、Hive、Impala、TDengine、Apache IoTDB（2.0 表模型）、Elasticsearch、MongoDB 没有日志 CDC，走轮询或全表比对；其中 TDengine、Apache IoTDB 可在 ETL 中作为目标（Apache IoTDB 本版仅 APPEND，目标表须预先存在）。
- **Redis 是同步目标**：把每一行按 CDC 投影为 JSON / HASH 缓存，支持 TTL、前缀清扫与基线重建。
- **Kafka / RocketMQ 是事件目标，也可以作为源**：日志 CDC / ETL 按行发布 JSON 事件；MQ 源消费同样的 JSON 事件写入数据库或 Redis，目标提交后才提交消费组位点（at-least-once）。MQ → MQ 会被拒绝。
- **自定义数据库**：JDBC URL + 驱动类名 + 驱动 jar，运行时独立类加载，可选方言家族。
- **需自备驱动**：GBase、神通 Oscar、华为 GaussDB、SAP HANA、ClickHouse、Hive、Impala、TDengine、Apache IoTDB、Elasticsearch、MongoDB 的驱动未随包内置（受包体大小或版本适配影响），需自备 jar。

### CDC 前提（任务页「自检」逐项检查）

- **MySQL binlog**：`binlog_format=ROW`，推荐 `binlog_row_image=FULL`（MINIMAL/NOBLOB 下仅直连 JDBC 单目标的 UPDATE 会按位图部分更新，一源多目标 / Redis / Kafka / RocketMQ 的缺列 UPDATE 会跳过并计数），账号需 `REPLICATION SLAVE` 与 `REPLICATION CLIENT`。
- **Oracle LogMiner / 达梦 LogMiner**：开启 `ARCHIVELOG`，并配置库级或表级 `SUPPLEMENTAL LOG DATA (ALL) COLUMNS`。达梦只能挖掘归档文件（在线 redo 加入会报 `-4546`）；DM8 归档进程会持续追赶 redo，若归档高水位落后，可在项目详情开启「达梦日志归档」按需切换（需 `ALTER SYSTEM` 权限；仅当已归档积压追平且在线 redo 高于归档高水位时才切换，最多每 5 秒一次）。
- **PostgreSQL 系**：`wal_level=logical`；SQL Server 开启库级 CDC；崖山 YStream 需逐表补充日志。
- 默认轮询模式不碰源库 binlog，也不建触发器，一个只读账号即可；完整清单见[配置与调优](docs/configuration.md)。

## 快速开始

默认使用内置 H2 元数据库，单个 `jync.jar` 即可启动；生产环境建议使用 MySQL / PostgreSQL / Oracle / 达梦 DM8 / 崖山 YashanDB / 人大金仓 KingbaseES / GaussDB 元数据库。

| 项 | 要求 |
|---|---|
| JDK | **17+** |
| 端口 | 默认 `8080` |
| 内存 / 磁盘 | 堆建议 ≥ 512MB，磁盘预留 ≥ 1GB |
| 工作目录 | `./data`（元数据库 / 密钥 / TLS 证书）与 `./logs` |

从[官网下载页](https://jync.qqmu.com/download.html)（GitHub 不可达时可用）、[Gitee Releases](https://gitee.com/super_rgh/jync/releases/latest) 或 [GitHub Releases](https://github.com/vfaner/jync/releases/latest) 下载 `jync.jar`；源码构建执行 `mvn clean package -DskipTests`，产物为 `target/jync.jar`。

### 1. JAR（默认 H2）

```bash
mkdir -p /opt/jync && cd /opt/jync
java -Xms512m -Xmx2g -Duser.timezone=Asia/Shanghai -jar jync.jar
```

Windows 上同样建议显式写 `-Xms512m -Xmx2g`（至少 1g）：不写 `-Xmx` 时 JVM 默认按物理内存的 1/4 设堆上限，且任务结束后已提交的堆不会立即还给系统，任务管理器里会长期显示较高内存，容易被误判为泄漏。低配机器可把 `-Xmx` 调到 1g～2g；不要低于 1g，也不要为了省内存调低全量并行度（会直接降低传输吞吐）。

访问 `http://<服务器>:8080`，使用 `admin / 123456`、`ops / 123456` 或 `view / 123456` 登录，首次登录强制修改密码。

从旧版本升级：备份 `data/` 后替换 jar 启动。v2.8.0 起已移除随包的 H2 2.1 旧引擎与自动迁移器：H2 2.3 格式可直接替换；仍停留在 H2 2.1 格式（写格式 2，v2.7.1 及更早默认）的存量库，请先用 v2.7.2–v2.7.6 启动一次完成自动迁移，或从旧版本导出配置包后导入新版本。

需要覆盖配置时，使用叠加式配置：

```bash
java -jar jync.jar --spring.config.additional-location=file:./application.yml
```

不要使用 `spring.config.location`，否则会丢掉 jar 内置配置。

### 2. JAR + 外部元数据库

先创建空库和账号；MySQL 示例：

```sql
CREATE DATABASE jync CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
```

启动前设置环境变量：

```bash
export SPRING_DATASOURCE_URL='jdbc:mysql://db.example.com:3306/jync?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai&characterEncoding=UTF-8'
export SPRING_DATASOURCE_USERNAME='jync'
export SPRING_DATASOURCE_PASSWORD='change-me'
export SPRING_DATASOURCE_DRIVER_CLASS_NAME='com.mysql.cj.jdbc.Driver'
export SYNC_CRYPTO_PASSWORD='a-long-random-secret'
export SYNC_CRYPTO_SALT='0123456789abcdef'  # 偶数位十六进制
java -jar jync.jar
```

`SYNC_CRYPTO_SALT` 必须是偶数位十六进制字符串；示例值上线前要换掉。PostgreSQL 使用 `jdbc:postgresql://db.example.com:5432/jync` / `org.postgresql.Driver`，Oracle 使用 `jdbc:oracle:thin:@//db.example.com:1521/FREEPDB1` / `oracle.jdbc.OracleDriver`。新库由 `ddl-auto: update` 自动建表。

`SYNC_CRYPTO_*` 必须显式设置并长期保持不变；更换后已保存的连接密码将无法解密。已有 H2 数据不能只改连接串，需先在旧实例导出配置包，启动新实例后导入，详见[元数据库迁移](docs/configuration.md#元数据库迁移)。

### 3. Docker（默认 H2）

```bash
docker pull vfaner/jync:latest
docker compose -f docker-compose.release.yml up -d
```

官方镜像支持 linux/amd64 与 linux/arm64；备用镜像为 `ghcr.io/vfaner/jync:latest`。数据在 `./data` 与 `./logs`，重建容器不会丢失。

### 4. Docker + 外部元数据库

Jync 镜像本身不包含数据库服务。最简方式是在 `docker-compose.release.yml` 的 `environment` 下取消 MySQL / PostgreSQL / Oracle 对应注释，填入真实地址和密码；保持与 `TZ` 相同的 6 空格缩进，不要使用 Tab。然后执行：

```bash
docker compose -f docker-compose.release.yml up -d
```

也可以直接用 `deploy/` 下的组合示例，让数据库与 Jync 一起启动：

```bash
docker compose -f deploy/docker-compose.mysql.yml up -d --build
# 也可换成 postgres / oracle 示例
```

使用已有托管数据库时，保留 `SPRING_DATASOURCE_*` 环境变量并删除数据库服务。示例默认从源码构建；使用官方镜像时把 `build` 换成 `image: vfaner/jync:latest`。修改 Compose 环境变量后要执行 `docker compose up -d`，`restart` 不会重新读取。

### 5. Kubernetes 与生产部署

Kubernetes 清单在 `deploy/k8s/`；HTTPS、外部元数据库迁移、升级备份和更多参数见[部署说明](docs/deploy-container.md)与[部署与运维手册](https://jync.qqmu.com/docs/jync-ops-guide.pdf)。

## 技术栈与架构

**技术栈**：Java 17 · Spring Boot 4.1 · Spring Data JPA / Hibernate · Quartz · H2 / MySQL / PostgreSQL / Oracle / 达梦 DM8 / 崖山 YashanDB / 人大金仓 KingbaseES / GaussDB 元数据库 · Thymeleaf 服务端渲染 · 原生 JavaScript（无 CDN、无前端构建）。

```text
com.qqmu.jync
├── config / controller / dto / model / repository   配置、MVC 与数据模型
├── service
│   ├── connection / metadata / converter            连接、元数据与方言转换
│   ├── sync / cdc / etl / migration                 四条数据通路
│   └── alert / task / lob / ai                      告警、调度与锁、大字段、AI
└── util                                             工具类
```

- **三层锁**：Quartz `@DisallowConcurrentExecution` → JVM 内按任务 `ReentrantLock` → 数据库租约锁（跨重启与跨实例）。
- **链路隔离**：实时同步与 ETL 使用 JDBC 连接与任务；专属迁移有独立连接模型与运行记录。

## 文档与测试

- **配置与调优**：[docs/configuration.md](docs/configuration.md)
- **CDC 性能调优与压测**：[docs/cdc-performance-tuning.md](docs/cdc-performance-tuning.md)
- **ETL 工作流（DAG 编排 + 拖拽画布 + 运行监控）**：[docs/etl-workflow.md](docs/etl-workflow.md)
- **消息队列事件目标（Kafka / RocketMQ）**：[docs/kafka-target.md](docs/kafka-target.md)
- **消息队列源（Kafka / RocketMQ）**：[docs/kafka-source.md](docs/kafka-source.md)
- **开放集成（API 令牌 / REST v1 / Webhook）**：[docs/open-api.md](docs/open-api.md)
- **AI 运维摘要与钉钉/飞书机器人**：[docs/ai-ops.md](docs/ai-ops.md)
- **多实例高可用部署（集群 / 租约 / 负载均衡）**：[docs/deploy-cluster.md](docs/deploy-cluster.md)
- **容器部署**：[docs/deploy-container.md](docs/deploy-container.md)
- **安全与数据边界**：[docs/security-data-boundary.md](docs/security-data-boundary.md)
- **已知限制**：[docs/known-limitations.md](docs/known-limitations.md)
- **性能回归基准**：[docs/performance-regression.md](docs/performance-regression.md)
- **真库验证矩阵**：[docs/verification-matrix.md](docs/verification-matrix.md)
- **发布说明**：[docs/release-notes/](docs/release-notes/)

`mvn test` 运行全量单元测试，覆盖方言与 SQL 改写、全量与续传、六类 CDC、Redis 投影、Kafka / RocketMQ 事件目标与源、ETL 与工作流、开放集成、专属迁移、告警、角色归属、AI 助手与安全。真库集成测试（`*IT`）需 Docker，命令见验证矩阵。

## 参与贡献

Jync 的全部能力免费开源：没有付费版，也不做功能阉割。如果它帮到了你，欢迎 **[赞助支持](https://jync.qqmu.com/donate.html)**，让这个开源免费项目继续走下去。

- **反馈与建议**：通过下方任一渠道联系；附上版本号、操作步骤和相关日志，能更快定位问题。
- **提交代码**：PR 欢迎；动手前先开个 issue 对一下方案，避免方向不一致白做。
- **点个 Star**：不花钱的支持同样重要，Star ⭐ 能让更多人发现 Jync。

| 渠道 | 账号 |
|---|---|
| QQ | [817094](https://wpa.qq.com/msgrd?v=3&uin=817094&site=qq&menu=yes) / [2912167928](https://wpa.qq.com/msgrd?v=3&uin=2912167928&site=qq&menu=yes) |
| QQ 群 | [426669837 · 沐沐开源工坊](https://qun.qq.com/universal-share/share?ac=1&authKey=xm%2BfgdraFGDpH8GHkV4DbuMjArg6BsPdNnXKUqcWvFXI1ocS56TcioSRYOVBvn5Q&busi_data=eyJncm91cENvZGUiOiI0MjY2Njk4MzciLCJ0b2tlbiI6Ind0V1pMYlVieXJkQmtnMVgveUFsOHFnbFhTd28wUE03dy9uVUErVExBdnlkMENnMis0UmhqWlJjcURzRHFnUEMiLCJ1aW4iOiI4MTcwOTQifQ%3D%3D&data=tZVIfZoO6N9QWSJE6ZbdZR15OmuLpSVucid5TicWYaMgb9Go1B975NZk0iZOo69AEzXQ4XucFtenImLltzFI5w&svctype=4&tempid=h5_group_info) |
| 微信 | qqmu66 |
| 邮箱 | [817094@qq.com](mailto:817094@qq.com) |
| 官网 | <https://jync.qqmu.com> |

## 开源协议

[Apache License, Version 2.0](LICENSE)：可商用、可修改、可私有化部署。内置第三方 JDBC 驱动各自适用原厂许可证，见 [THIRD_PARTY_LICENSES.md](THIRD_PARTY_LICENSES.md)。

项目由沐沐开源工坊维护：GitHub [@vfaner](https://github.com/vfaner)、Gitee [@super_rgh](https://gitee.com/super_rgh)、AtomGit [@vfaner](https://atomgit.com/vfaner)。Apache-2.0 不包含商标授权，「Jync / 捷同」名称与 logo 的使用边界见 [TRADEMARK.md](TRADEMARK.md)。
