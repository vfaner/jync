# Jync · Real-time Heterogeneous Database Synchronization

> **Jync** — **J** for Java, **ync** for sync. A single-JAR engine for heterogeneous databases:
> chunked parallel full loads, read-only incremental polling, and second-level log CDC, plus
> SQL-driven ETL, dedicated migrations and Redis cache projections.

**English** | [简体中文](README.md)

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Java 17+](https://img.shields.io/badge/Java-17%2B-orange.svg)](https://openjdk.org/)
[![Spring Boot 4.1](https://img.shields.io/badge/Spring%20Boot-4.1-brightgreen.svg)](https://spring.io/projects/spring-boot)
[![Version](https://img.shields.io/github/v/release/vfaner/jync?label=version)](https://github.com/vfaner/jync/releases)
[![Docker Sponsored OSS](https://img.shields.io/badge/Docker-Sponsored%20OSS-2496ED?logo=docker&logoColor=white)](https://hub.docker.com/r/vfaner/jync)
[![GitHub star](https://img.shields.io/github/stars/vfaner/jync?label=GitHub%20star)](https://github.com/vfaner/jync)
[![Gitee star](https://gitee.com/super_rgh/jync/badge/star.svg?theme=dark)](https://gitee.com/super_rgh/jync)

<p align="center">
  <a href="docs/images/jync.png" target="_blank" rel="noopener"><img src="docs/images/jync.png" alt="Jync · real-time heterogeneous database synchronization" width="760"></a>
</p>

Jync is an open-source tool for **database migration and heterogeneous data integration**:
start one jar, open the browser, and build continuous **schema + data** synchronization between
**36 database types** (19 domestic / Xinchuang, custom JDBC types included). Three non-JDBC **dedicated migrations** cover
Elasticsearch / OpenSearch → Easysearch, MongoDB → MongoDB, and MongoDB → KingbaseES.

No Kafka, Flink or ZooKeeper cluster is required to run Jync, and there is no job code to write.
When event-driven delivery is useful, log CDC changes and ETL results can be published straight
to Kafka or RocketMQ, and Kafka / RocketMQ can also be consumed as a project source into JDBC or
Redis (both optional). Apache-2.0 licensed and fully self-hostable, including air-gapped networks.
It covers full loads, polling, log CDC, ETL and workflows, Redis cache projections, Kafka /
RocketMQ event targets and sources, and one-source-many-target fan-out, with an optional AI
operations assistant.

## Highlights

- **One JAR**: Spring Boot monolith + Thymeleaf SSR + Quartz + embedded H2; no external services,
  ready for air-gapped networks.
- **Fast, safe full loads**: primary-key keyset chunks, per-table parallelism, streamed reads,
  per-chunk commits and checkpoints; same-instance server-side direct writes with UUID key
  passthrough, and batch copy protocols for large baselines (PG COPY, SQL Server BulkCopy,
  Oracle APPEND_VALUES, falling back to batches on failure) — about 24 seconds for a 10M-row
  table in our test with task parallelism.
- **Light incremental sync**: polling reads only rows after the cursor, with key-range parallel
  COPY/batch windows and automatic fallback/backoff; six engines support log CDC for
  second-level latency.
- **One source, many targets**: fan out one source to several targets, each with its own position
  and transport; baseline, DDL and gap replay advance per target.
- **Schema travels with data**: missing tables, indexes, views and routines are created; type
  mapping and function conversion are built in.
- **ETL**: run one SQL query into a JDBC or message-queue target with OVERWRITE, APPEND,
  RANGE_OVERWRITE or UPSERT, variables, resumable runs, precheck and run history; batches share
  a connection and schedule with per-batch parallelism and failed-member retry.
- **ETL workflows (DAG)**: compose standalone ETL tasks and built-in nodes (condition, set
  variable, script, query, wait, wait-until, HTTP, notify) into a directed acyclic graph with
  parallel branches; edges can be success / failure / always, so a failure can run a
  compensation or notification branch while unmet descendants show as Blocked. Drag canvas,
  run monitor, JSON export/import, plus cross-node cancel and cleanup of runs left by a restart.
- **Runtime tuning and observability**: adjust 26 performance parameters online in System
  settings (including per-target threshold overrides), override the incremental parallel
  threshold per project, and use bundled Prometheus metrics, performance regression baselines
  and verification scripts.
- **Redis cache projection**: project selected tables into Redis (key prefix, TTL, value format and per-table field naming/mapping configurable, including JavaBean-style camelCase names); CDC updates/deletes keep the cache in step.
- **Message-queue event target (Kafka / RocketMQ)**: publish log CDC changes as per-row JSON
  events (UPSERT / DELETE / SNAPSHOT), with a single topic or `{table}` / `{schema}` /
  `{projectId}` templates, pk-only keys, tombstones for DELETE (Kafka), an initial snapshot
  switch, SASL/SSL and producer tuning (Kafka), NameServer / producer group / namespace /
  AK-SK / tags (RocketMQ). Kafka can also be an additional sink of a one-source-many-target
  project, so one capture lands in a database and publishes to Kafka at the same time. The
  same endpoint can also be a project source: it consumes those JSON events into JDBC or Redis
  and commits the consumer-group offset only after the target transaction commits.
- **Dedicated migrations**: Elasticsearch / OpenSearch → Easysearch, MongoDB → MongoDB and
  MongoDB → KingbaseES, with their own connection model, precheck, progress/cancel and run history.
- **Security and HTTPS**: admin / operator / viewer with ownership isolation; BCrypt passwords,
  encrypted connection passwords and webhook URLs, CSRF protection; in-app TLS 1.2/1.3 or a
  reverse proxy; the metadata store can be MySQL / PostgreSQL / Oracle / DM8 / YashanDB /
  KingbaseES / GaussDB (openGauss); offline-ready.
- **Resumable by design**: stop, network loss or kill -9 all resume from checkpoints; writes are
  idempotent and changes made while down are replayed on restart.
- **Roles and alerts**: admin / operator / viewer with ownership isolation; failures, CDC
  stalls/log-retention risk/transaction-buffer pressure and workflow stalls can be pushed to
  DingTalk, WeCom, Feishu or a custom webhook; the notification settings also offer opt-in
  completion notices (baseline done, successful ETL/batch/workflow runs).
- **Open integration**: API tokens (read/run/write scopes, limited per token and per client) + `/open-api/v1` REST (read state,
  trigger runs, create tasks) + webhook run events signed with HMAC-SHA256, for external
  platforms. Connections are grouped into source / target tabs with name search; connections,
  ETL tasks and sync tasks all support CSV template import.
- **Optional AI agent**: natural-language status, per-table progress and diagnostics, pasted-log
  analysis, task drafts and confirmation-card tuning. Two extra channels can be enabled: a
  **scheduled ops report** (daily/weekly/monthly summary of project, change-log, alert and ETL state, optionally AI-written, pushed
  through the alert webhook / e-mail; raw facts are sent when AI is unavailable) and a
  **read-only DingTalk robot** (signed callback, allowlist that defaults to deny, per-conversation
  rate limit, only read-only tools). Configuration and boundaries: [AI ops digest and DingTalk
  robot](docs/ai-ops.md).

## Architecture and data paths

<p align="center">
  <a href="docs/images/topo-pipelines.svg" target="_blank" rel="noopener"><img src="docs/images/topo-pipelines.svg" alt="Jync data paths: sync pipelines and ETL orchestration" width="860"></a>
</p>

| Path | Source requirement | Latency | Fits |
|---|---|---|---|
| Full baseline | read-only account | one-off | initial load, backfill, reconciliation baseline |
| Polling increment | read-only account + cursor column | seconds–minutes (schedule) | no log access, zero intrusion |
| Log CDC | binlog / archive / logical decoding prerequisites | seconds | production realtime without triggers or polling load |
| Redis cache projection | rides along with sync / CDC | per row | hot-table cache, session and profile reads |
| Message-queue dual role | Kafka / RocketMQ optional | seconds | event fan-out downstream, event write-back |
| ETL task / workflow / batch | SQL-driven | per schedule | reporting extracts, cross-db fetch, DAG orchestration |

Six log-CDC engines: MySQL binlog, Oracle LogMiner, DM LogMiner, PostgreSQL-family logical
decoding (including KingbaseES syslogical_output and GaussDB pgoutput), SQL Server CDC and YashanDB YStream; prerequisites are listed under
[CDC prerequisites](#cdc-prerequisites-checked-by-the-task-page-self-check).

## Multi-target, cluster and relay

<p align="center">
  <a href="docs/images/topo-cluster.svg" target="_blank" rel="noopener"><img src="docs/images/topo-cluster.svg" alt="Multi-instance cluster, fan-out relay and tiered deployment topology" width="860"></a>
</p>

- **One-source-many-target fan-out (recommended)**: one primary target plus up to 19 extra
  targets (configurable 2–100); each target keeps its own position, relay and progress, so one
  failing target never blocks the others. Fits one source feeding several downstreams
  (reporting, query, DR, sharded copies).
- **Relay transport**: fan-out decouples source-side reading from target-side writing through a
  relay (spool disk or Redis); a slow target accumulates and replays on its own without stalling
  the source or other targets.
- **Multi-instance cluster**: several instances share one external metadata database behind a
  load balancer; database leases guarantee a single executor per project / task, and an expired
  lease is taken over by another instance after a node failure. Compose examples and K8s
  manifests: [multi-instance HA deployment](docs/deploy-cluster.md).
- **Tiered deployment (intermediate database relay)**: every tier is an independent Jync
  project; the intermediate database is the upper tier's target and the lower tier's source at
  the same time. Jync nodes never exchange data directly — HTTPS serves each node's management
  UI only. Each extra hop adds one level of end-to-end latency; fits headquarters / branch
  tiered aggregation or distribution.
- **Relay between two sites with no direct network**: put an intermediate database (a temporary
  instance is enough) on a jump host both sites can reach; the source-side Jync writes it as a
  target and the destination-side Jync reads it as a source — the intermediate database is the
  only meeting point and the two hop instances never connect to each other. For example, when
  Xi'an and Nanjing cannot reach each other but both reach the jump host, the chain becomes
  Xi'an → jump-host intermediate DB → Nanjing (topology panel ④).
- **A message queue works as the meeting point too**: put the broker in a zone both sites can
  reach; the source-side Jync publishes log-CDC / ETL row events (UPSERT / DELETE / SNAPSHOT,
  initial snapshot included) to Kafka / RocketMQ and the destination-side Jync consumes them as
  an MQ source into a database or Redis. The second hop can auto-create tables from the first
  event (pre-create the target table when native time / binary types matter), and consumer
  offsets commit only after the target transaction (at-least-once). Compared with the
  intermediate-database relay it saves you from running a database instance in the jump zone,
  at the cost of carrying row events only — no indexes / views / procedures (topology panel ⑤).

## Screenshots

<!-- Two rows of three equal-width cells; screenshots with close aspect ratios share a row,
     so equal width also means equal height — no thumbnail copies to maintain. -->
<table>
  <tr>
    <td align="center" width="33%"><a href="docs/images/jync_kanban.png" target="_blank" rel="noopener"><img src="docs/images/jync_kanban.png" alt="Dashboard" width="100%"></a><br><sub><b>Dashboard</b> · resources, tasks and a 24h trend</sub></td>
    <td align="center" width="33%"><a href="docs/images/jync_db.png" target="_blank" rel="noopener"><img src="docs/images/jync_db.png" alt="Connections" width="100%"></a><br><sub><b>Connections</b> · source and target side by side</sub></td>
    <td align="center" width="33%"><a href="docs/images/jync_xiangmu.png" target="_blank" rel="noopener"><img src="docs/images/jync_xiangmu.png" alt="Sync tasks" width="100%"></a><br><sub><b>Sync tasks</b> · state, last sync and details</sub></td>
  </tr>
  <tr>
    <td align="center"><a href="docs/images/jync_mq.png" target="_blank" rel="noopener"><img src="docs/images/jync_mq.png" alt="Message queue" width="100%"></a><br><sub><b>Message queue</b> · Kafka / RocketMQ target and source</sub></td>
    <td align="center"><a href="docs/images/jync_etl_workflow_edit.png" target="_blank" rel="noopener"><img src="docs/images/jync_etl_workflow_edit.png" alt="ETL workflow canvas" width="100%"></a><br><sub><b>ETL workflow</b> · drag DAG canvas with condition branches</sub></td>
    <td align="center"><a href="docs/images/jync_docs_api.png" target="_blank" rel="noopener"><img src="docs/images/jync_docs_api.png" alt="Open integration" width="100%"></a><br><sub><b>Open integration</b> · API docs and tokens · <a href="docs/images/jync_docs_api_debug.png" target="_blank" rel="noopener">debug console</a></sub></td>
  </tr>
</table>

> More screens (log CDC, performance curves, column cleaning, alerts, dark theme) are on the
> [features page](https://jync.qqmu.com/features.html).

## AI agent (optional)

AI is only an **assistant** and never part of the sync path: with no provider enabled it makes
no outbound request, and `sync.ai.enabled=false` removes the feature entirely.

<!-- The three shots have different aspect ratios (1.44 / 1.68 / 2.11); width attributes
     proportional to the aspect make their rendered heights line up. -->
<table>
  <tr>
    <td align="center" width="33%"><a href="docs/images/jync_ai_kefu.png" target="_blank" rel="noopener"><img src="docs/images/jync_ai_kefu.png" alt="AI agent" width="68%"></a><br><sub><b>AI agent</b> · ask, diagnose and self-check</sub></td>
    <td align="center" width="33%"><a href="docs/images/jync_xiangmu_suoyin_ai.png" target="_blank" rel="noopener"><img src="docs/images/jync_xiangmu_suoyin_ai.png" alt="AI draft" width="79%"></a><br><sub><b>AI-drafted conversion</b> · candidate SQL, reviewed before saving</sub></td>
    <td align="center" width="33%"><a href="docs/images/jync_ai.png" target="_blank" rel="noopener"><img src="docs/images/jync_ai.png" alt="AI providers" width="100%"></a><br><sub><b>AI providers</b> · protocol, model and reasoning effort · <a href="docs/images/jync_ai_add.png" target="_blank" rel="noopener">add provider</a></sub></td>
  </tr>
</table>

- **Ask instead of clicking**: task details, per-table progress, throughput, row counts,
  database metrics, active alerts and the latest ETL result all have read-only tools; for a
  stalled CDC stream it checks every prerequisite (connection, privileges, position, skip
  counters) and answers evidence-first.
- **Runtime changes stay on the page**: the agent prepares the action and its impact; execution
  is started from the page button and re-checks role and ownership. It can tune project
  parameters and a connection's JDBC extraParams on stopped tasks via confirmation cards; it
  cannot run SQL, edit other configuration or delete tasks.
- **Knowledge ships with the jar, any model plugs in**: parameters, prerequisites and known
  limits come from the bundled documentation, never from the internet; OpenAI-compatible
  (including self-hosted), Anthropic and Ollama keys are encrypted at rest and never echoed.
- **Reports and chat robots**: an optional daily / weekly / monthly ops report can be pushed to the alert webhook
  or email, and DingTalk / Feishu application robots answer read-only questions (signature
  check, conversation whitelist, rate limit, read-only tools only). See
  [AI ops digest and DingTalk/Feishu robots](docs/ai-ops.md).

## Supported databases

**36** preset types, 25 drivers bundled. The capability map below shows the JDBC sync / ETL matrix
and the separate dedicated-migration chains.

[![Database capability map](docs/images/jync_dbmaps.png)](https://jync.qqmu.com/database.html)

- **Six log CDC engines**: MySQL binlog, Oracle LogMiner, DM LogMiner, PostgreSQL logical
  decoding (including KingbaseES syslogical_output and GaussDB pgoutput), SQL Server CDC, YashanDB YStream.
- **Source-only for real-time sync**: Doris, ClickHouse, Hive, Impala, TDengine, Apache IoTDB
  (2.0 table model), Elasticsearch and MongoDB have no log CDC — polling or full comparison only.
  TDengine and Apache IoTDB can also be ETL targets (IoTDB is APPEND-only in this version and
  its target table must pre-exist).
- **Redis is a target**: each row is projected to a JSON / HASH entry via CDC, with TTL, prefix
  sweep and baseline rebuild.
- **Kafka / RocketMQ can be an event target or a source**: log CDC changes are published as
  per-row JSON events for idempotent `(table, pk)` consumption; an MQ source replays those
  events into JDBC or Redis after committing each target transaction (at-least-once).
- **Custom databases**: JDBC URL + driver class + driver jar, loaded at runtime in an isolated
  class loader.
- **Driver not bundled**: GBase, ShenTong Oscar, GaussDB, SAP HANA, ClickHouse, Hive, Impala,
  TDengine, Apache IoTDB, Elasticsearch and MongoDB drivers are not shipped in the
  distribution (size or version-matching reasons); supply the jar yourself.

### CDC prerequisites (checked by the task-page self-check)

- **MySQL binlog**: `binlog_format=ROW`, `binlog_row_image=FULL` recommended (with MINIMAL/NOBLOB
  only direct single-JDBC-target UPDATEs use partial updates; fan-out / Redis / Kafka / RocketMQ
  paths skip and count missing-column UPDATEs), and the account needs `REPLICATION SLAVE` and
  `REPLICATION CLIENT`.
- **Oracle LogMiner / DM LogMiner**: `ARCHIVELOG` enabled plus database- or table-level
  `SUPPLEMENTAL LOG DATA (ALL) COLUMNS`. DM can only mine archived files (adding the online
  redo fails with `-4546`); its archiver normally keeps up with redo, and when the archive
  high-water lags the project detail offers an optional on-demand switch (requires
  `ALTER SYSTEM`; switches only when the archived backlog is caught up and the online redo is
  above the archive high-water, at most once every 5 seconds).
- **PostgreSQL family**: `wal_level=logical`; SQL Server needs database-level CDC; YashanDB
  YStream needs supplemental logging per table.
- The default polling mode never reads the source's binlog and installs no triggers, so a
  read-only account is enough. Full list: [configuration](docs/configuration.md).

## Quick start

Jync runs as a single `jync.jar` with embedded H2 by default. MySQL, PostgreSQL, Oracle, DM8, YashanDB, KingbaseES or GaussDB (openGauss) are recommended for production metadata.

| Item | Requirement |
|---|---|
| JDK | **17+** |
| Port | `8080` by default |
| Memory / disk | heap ≥ 512 MB, about 1 GB free disk |
| Working directory | `./data` (metadata / keys / TLS) and `./logs` |

Download `jync.jar` from the [official download page](https://jync.qqmu.com/download.html) (useful when GitHub is unreachable), [Gitee Releases](https://gitee.com/super_rgh/jync/releases/latest) or [GitHub Releases](https://github.com/vfaner/jync/releases/latest); build from source with `mvn clean package -DskipTests` (artifact: `target/jync.jar`).

### 1. JAR with embedded H2

```bash
mkdir -p /opt/jync && cd /opt/jync
java -Xms512m -Xmx2g -Duser.timezone=Asia/Shanghai -jar jync.jar
```

On Windows, set `-Xms512m -Xmx2g` explicitly as well (at least 1g). Without `-Xmx`, the JVM
defaults the heap ceiling to one quarter of physical memory, and committed heap is not
returned to the OS immediately after a task finishes, so Task Manager keeps showing a high
resident size long after the work — easily mistaken for a leak. On small machines 1g–2g is
enough; do not drop below 1g, and do not reduce full-load parallelism just to save memory
(that directly lowers transfer throughput).

Upgrading from an earlier release: back up `data/` and replace the jar. v2.8.0 removed the
bundled H2 2.1 legacy engine and first-boot migrator: H2 2.3-format stores upgrade directly;
a store still in H2 2.1 format (write format 2, the default through v2.7.1) must first be
started once with v2.7.2–v2.7.6 to auto-migrate, or exported as a config package from the old
release and imported into the new one.

Open `http://<host>:8080` and sign in with `admin / 123456`, `ops / 123456` or `view / 123456`; the first login forces a password change.

To add configuration overrides, use layered configuration:

```bash
java -jar jync.jar --spring.config.additional-location=file:./application.yml
```

Do not use `spring.config.location`; it replaces the jar's built-in configuration.

### 2. JAR with an external metadata database

Create an empty database and account first. MySQL example:

```sql
CREATE DATABASE jync CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
```

Set these variables before startup:

```bash
export SPRING_DATASOURCE_URL='jdbc:mysql://db.example.com:3306/jync?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai&characterEncoding=UTF-8'
export SPRING_DATASOURCE_USERNAME='jync'
export SPRING_DATASOURCE_PASSWORD='change-me'
export SPRING_DATASOURCE_DRIVER_CLASS_NAME='com.mysql.cj.jdbc.Driver'
export SYNC_CRYPTO_PASSWORD='a-long-random-secret'
export SYNC_CRYPTO_SALT='0123456789abcdef'  # even-length hex
java -jar jync.jar
```

`SYNC_CRYPTO_SALT` must be an even-length hexadecimal string; replace the sample before production. For PostgreSQL use `jdbc:postgresql://db.example.com:5432/jync` / `org.postgresql.Driver`; for Oracle use `jdbc:oracle:thin:@//db.example.com:1521/FREEPDB1` / `oracle.jdbc.OracleDriver`. Tables are created by `ddl-auto: update`.

Set `SYNC_CRYPTO_*` explicitly and keep it stable; changing it makes stored connection passwords undecryptable. Existing H2 data must be exported as a config package and imported after the new instance starts; changing the JDBC URL alone is not a migration. See [metadata migration](docs/configuration.md#元数据库迁移).

### 3. Docker with embedded H2

```bash
docker pull vfaner/jync:latest
docker compose -f docker-compose.release.yml up -d
```

Official images support linux/amd64 and linux/arm64; the mirror is `ghcr.io/vfaner/jync:latest`. Data lives in `./data` and `./logs`, so recreating the container keeps it.

### 4. Docker with an external metadata database

The Jync image does not contain a database server. The simplest path is to uncomment the MySQL / PostgreSQL / Oracle environment block in `docker-compose.release.yml`, fill in the address and password, and keep the same six-space indentation as `TZ` (spaces, not tabs), then run:

```bash
docker compose -f docker-compose.release.yml up -d
```

Alternatively, the examples under `deploy/` start a database and Jync together:

```bash
docker compose -f deploy/docker-compose.mysql.yml up -d --build
# or the postgres / oracle example
```

For an existing managed database, keep the `SPRING_DATASOURCE_*` variables and remove the database service. The examples build from source by default; for the official image replace `build` with `image: vfaner/jync:latest`. After changing Compose environment variables run `docker compose up -d`; `restart` does not reread them.

### 5. Kubernetes and production deployment

Kubernetes manifests live under `deploy/k8s/`; HTTPS, metadata migration, upgrades/backup and advanced settings are covered in [deployment notes](docs/deploy-container.md) and the [operations guide](https://jync.qqmu.com/docs/jync-ops-guide.pdf).

## Stack and architecture

**Stack**: Java 17 · Spring Boot 4.1 · Spring Data JPA / Hibernate · Quartz · H2 / MySQL /
PostgreSQL / Oracle / DM8 / YashanDB / KingbaseES / GaussDB metadata store · Thymeleaf SSR ·
vanilla JavaScript (no CDN, no frontend build).

```text
com.qqmu.jync
├── config / controller / dto / model / repository   configuration, MVC and models
├── service
│   ├── connection / metadata / converter            connections, metadata and dialects
│   ├── sync / cdc / etl / migration                 four data paths
│   └── alert / task / lob / ai                      alerts, scheduling and locks, LOB, AI
└── util                                             utilities
```

- **Three lock layers**: Quartz `@DisallowConcurrentExecution` → per-task JVM `ReentrantLock` →
  database lease (across restarts and instances).
- **Path isolation**: sync and ETL use JDBC connections; dedicated migrations have their own
  connection model and run history.

## Docs and tests

- **Configuration and tuning**: [docs/configuration.md](docs/configuration.md)
- **CDC performance tuning and load testing**: [docs/cdc-performance-tuning.md](docs/cdc-performance-tuning.md)
- **ETL workflows (DAG orchestration, drag canvas, run monitor)**: [docs/etl-workflow.md](docs/etl-workflow.md)
- **Message-queue event target (Kafka / RocketMQ)**: [docs/kafka-target.md](docs/kafka-target.md)
- **Message-queue source (Kafka / RocketMQ)**: [docs/kafka-source.md](docs/kafka-source.md)
- **Open integration (API tokens / REST v1 / webhooks)**: [docs/open-api.md](docs/open-api.md)
- **AI ops digest and DingTalk/Feishu robots**: [docs/ai-ops.md](docs/ai-ops.md)
- **Multi-instance HA deployment (cluster / leases / load balancing)**: [docs/deploy-cluster.md](docs/deploy-cluster.md)
- **Container deployment**: [docs/deploy-container.md](docs/deploy-container.md)
- **Security and data boundary**: [docs/security-data-boundary.md](docs/security-data-boundary.md)
- **Known limitations**: [docs/known-limitations.md](docs/known-limitations.md)
- **Performance regression baseline**: [docs/performance-regression.md](docs/performance-regression.md)
- **Verification matrix**: [docs/verification-matrix.md](docs/verification-matrix.md)
- **Release notes**: [docs/release-notes/](docs/release-notes/)

`mvn test` runs the full unit suite covering dialect and SQL rewriting, full
loads and resume, the six CDC engines, Redis projection, Kafka / RocketMQ event targets and
sources, ETL and workflows, open integration, dedicated migration, alerts, ownership, the AI
assistant and security.
Real-database `*IT` suites need Docker; commands are in the verification matrix.

## Contributing

Every Jync feature is free and open source — no paid tier, no feature gating. If Jync saves you time, please consider **[sponsoring the project](https://jync.qqmu.com/donate.html)** so it can keep going.

- **Bugs and ideas**: reach us through any channel below; the version, steps to reproduce and relevant logs get you a faster answer.
- **Code**: PRs are welcome. Opening an issue first to agree on the approach saves everyone a rewrite.
- **A star**: a free way to help — it makes Jync easier for others to find.

| Channel | Account |
|---|---|
| QQ | [817094](https://wpa.qq.com/msgrd?v=3&uin=817094&site=qq&menu=yes) / [2912167928](https://wpa.qq.com/msgrd?v=3&uin=2912167928&site=qq&menu=yes) |
| QQ group | [426669837 · Mumu Open Source Workshop](https://qun.qq.com/universal-share/share?ac=1&authKey=xm%2BfgdraFGDpH8GHkV4DbuMjArg6BsPdNnXKUqcWvFXI1ocS56TcioSRYOVBvn5Q&busi_data=eyJncm91cENvZGUiOiI0MjY2Njk4MzciLCJ0b2tlbiI6Ind0V1pMYlVieXJkQmtnMVgveUFsOHFnbFhTd28wUE03dy9uVUErVExBdnlkMENnMis0UmhqWlJjcURzRHFnUEMiLCJ1aW4iOiI4MTcwOTQifQ%3D%3D&data=tZVIfZoO6N9QWSJE6ZbdZR15OmuLpSVucid5TicWYaMgb9Go1B975NZk0iZOo69AEzXQ4XucFtenImLltzFI5w&svctype=4&tempid=h5_group_info) |
| WeChat | qqmu66 |
| Email | [817094@qq.com](mailto:817094@qq.com) |
| Website | <https://jync.qqmu.com> |

## License

[Apache License, Version 2.0](LICENSE): commercial use, modification and private deployment are
allowed. Bundled third-party JDBC drivers keep their own licenses — see
[THIRD_PARTY_LICENSES.md](THIRD_PARTY_LICENSES.md).

Maintained by Mumu Open Source Workshop: GitHub [@vfaner](https://github.com/vfaner),
Gitee [@super_rgh](https://gitee.com/super_rgh), AtomGit [@vfaner](https://atomgit.com/vfaner).
Apache-2.0 does not grant trademark rights; use of the Jync name and logo is covered by
[TRADEMARK.md](TRADEMARK.md).
