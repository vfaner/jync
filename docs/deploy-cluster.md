# 多实例高可用部署

Jync 可以多个实例共享同一个**外部元数据库**运行，前置负载均衡。同步、CDC 与 ETL 的执行
由数据库租约仲裁，同一项目不会在两个实例上同时运行；节点故障后，租约过期即由其他实例接管。

> 单实例部署见 [deploy-container.md](deploy-container.md)。本文只讲多实例。

## 前提

- **外部元数据库**：MySQL、PostgreSQL、Oracle、达梦 DM8、崖山 YashanDB、人大金仓 KingbaseES（PG 兼容模式）或 GaussDB（含 openGauss），所有节点用同一个连接串。GaussDB 商业版需通过 `SYNC_METADATA_DRIVER_JAR` 指定驱动 jar。内置 H2 文件库
  无法跨主机共享，多实例必须换外部库（从 H2 迁移请导出/导入配置包，见 deploy-container.md）。
- 各节点版本一致，时钟同步（租约 TTL 与心跳都依赖时钟）。
- 负载均衡能访问每个节点的 8080；健康检查使用 `GET /api/health/cluster`。

## 拓扑

```
             ┌────────────┐
  浏览器 ───▶│ 负载均衡    │  粘性会话（默认）或共享会话
             └──┬──────┬──┘
                │      │
        ┌───────▼─┐  ┌─▼───────┐
        │ jync-1  │  │ jync-2  │   同一镜像、同一外部元数据库
        └────┬────┘  └────┬────┘
             └──────┬─────┘
              ┌─────▼──────┐
              │ 元数据库   │  租约 / 位点 / 任务配置 / 集群登记
              └────────────┘
```

示例见 [`deploy/cluster/`](../deploy/cluster/)：

- `docker-compose.cluster.yml` + `nginx.conf`：MySQL 元数据库 + 2 个 Jync + Nginx（ip_hash）；
- `k8s.yaml`：Deployment 2 副本、就绪探针、preStop 撤离、Service ClientIP 亲和。

```bash
docker compose -f deploy/cluster/docker-compose.cluster.yml up -d
# 打开 http://localhost:8080；初始账号 admin / ops / view，密码 123456，登录后立即修改
```

## 会话与登录

有两种模式，二选一：

1. **节点内存会话（默认）**：负载均衡必须做粘性会话（示例里 Nginx 用 `ip_hash`，
   K8s 用 `sessionAffinity: ClientIP`）。节点故障或被撤离后，该节点上的用户需要重新登录；
   同步、CDC、ETL 的数据链路不受影响（租约接管）。
2. **共享会话（可选）**：设置 `SYNC_CLUSTER_SHARED_SESSIONS=true`，会话写入共享的元数据库
   （Spring Session JDBC），不再需要粘性会话，撤离节点也不会让用户掉线。首次开启时应用
   会自动在元数据库创建 `SPRING_SESSION*` 表（MySQL / PostgreSQL / Oracle / SQL Server /
   DB2 / H2）；多节点同时首启的建表竞争由应用容忍。注意：
   - 会话 Cookie 从 `JSESSIONID` 变为 `SESSION`，升级后用户需要**重新登录一次**；
   - 滚动升级时如果登录主体类发生不兼容变化，旧会话会被视为失效（需要重新登录），
     不影响数据链路；
   - 元数据库需要具备建表/读写权限。

达梦 / GaussDB 元数据库没有 Spring Session JDBC 建表脚本，请保持默认内存会话（不要启用 `SYNC_CLUSTER_SHARED_SESSIONS`）。

## 集群页与健康检查

在「系统管理 → 集群管理」启用集群登记后（值存于共享元数据库，一次保存所有节点生效；
显式设置 `sync.cluster.enabled=true` 时页面锁定为开）：

- 「系统管理 → 集群」显示所有登记节点（版本、状态、心跳、连通性）与执行租约
  （实时同步 / ETL / 专属迁移、持有节点、过期时间）；
- 专属迁移的运行槽位同样走数据库租约（`migration:<任务 id>`）：同一迁移同一时刻只在
  一个节点运行，节点故障后租约过期由其他节点接管，与实时同步 / ETL 同机制；
- `GET /api/health/cluster` 供负载均衡做就绪检查：元数据库可达且节点 ACTIVE 返回 200；
  节点撤离或元数据库不可达返回 503。响应不包含主机名等敏感信息。

节点心跳默认 10 秒一次（`sync.cluster.heartbeat-ms`），超过三个间隔未更新在页面上显示离线。

## 撤离与滚动升级

撤离（drain）让节点先退出服务：不再接受新的同步/CDC/ETL 任务，运行中的周期在批次边界
结束并释放租约，就绪检查返回 503。

- **页面**：「集群」页右上角「撤离本节点」（管理员）。
- **脚本 / K8s preStop**：`POST /api/cluster/drain`，仅回环调用，需要
  `X-Jync-Drain-Token` 头且与服务端 `sync.cluster.drain-token` 一致；令牌为空时接口关闭。
  K8s 示例已把它放在 preStop 中，并保留 15 秒给负载均衡摘流。

滚动升级顺序（逐节点）：

1. 撤离节点 A（页面按钮或调用 drain 接口），等待它从负载均衡摘除、在途批次结束；
2. 替换节点 A 的 jar/镜像并启动，确认集群页 A 恢复 ACTIVE、健康检查 200；
3. 对节点 B（及更多节点）重复。

租约在撤离后由其他节点接管；无需手工清理。元数据结构随新版本首次启动自动演进
（`ddl-auto: update`），建议升级前备份元数据库。

## 注意事项

- **测试 / 演示实例不要连生产元数据库**：它会按租约抢走 CDC 消费者并接管调度，
  生产侧会看到消费者被踢与项目停车。
- **调度模型**：当前每个节点都会评估 cron，执行由租约去重——不会重复跑，但多节点会
  有少量锁竞争；公平调度（leader + 工作队列）在后续版本提供。
- **fan-out 本地 spool**：spool 是节点本地状态，节点故障后该目标的 spool 可能丢弃；
  需要跨节点存活时使用 Redis Stream 传输，或接受重建基线。
- **TLS 证书**：证书文件位于各节点的数据目录；多节点需共享卷或逐节点上传。若在节点内
  启用应用自带的 HTTPS 并重定向 HTTP，浏览器会被 307 到 HTTPS，而 `GET /api/health/cluster`
  与回环 `POST /api/cluster/drain` 不受重定向影响，探针和 preStop 仍正常工作；生产环境仍
  建议由 Ingress / 负载均衡终止 TLS（示例 K8s 清单即如此）。
- **日志**：各节点本地日志；用「集群」页定位当前执行者。
- **PostgreSQL 元数据库升级不能滚动进行**：2.6 起会在应用启动、Hibernate 建表之前，把 2.5 及更早版本留下的 `oid` 大对象文本列转换成 `text`。转换期间旧节点无法正确读取；发现其他节点仍有心跳时新版本会拒绝启动。升级 PostgreSQL 元数据库前必须停掉所有 Jync 实例（不能逐节点滚动），H2 / MySQL / Oracle 元数据库不需要这一步。

## 排查

| 现象 | 检查 |
| --- | --- |
| 集群页只看到本节点 | 其他节点是否启用了集群登记（页面开关或 `sync.cluster.enabled=true`）、是否连同一个元数据库 |
| 节点显示离线 | 心跳是否在写（日志 `jync-cluster-heartbeat`）、元数据库是否可达、时钟是否同步 |
| 健康检查 503 | 节点是否已撤离（状态 DRAINING）、元数据库连接是否正常、`/login` 是否 200 |
| 项目不上线 | 另一节点是否持有租约（集群页的租约列表）、源库/目标库连通性 |
| 撤离后仍被请求 | 负载均衡是否已把就绪检查指向 `/api/health/cluster` 且失败阈值合理 |

跨网络隔离区、通过 DMZ 暂存库衔接的持续同步拓扑见 [relay-staging.md](relay-staging.md)。
