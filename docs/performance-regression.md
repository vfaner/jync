# 性能回归基准

本页记录与并行增量、ETL 批次并行/重试、跨库 BINARY COPY 相关的可重复基准。基准只在显式传入环境变量时运行，不进入默认 `mvn test`，也不与某台机器的绝对耗时绑定；测试本身会断言行数、路径和幂等性，耗时只打印 `[BENCH ...]` 行供同一环境前后对比。

## 覆盖场景

| 测试 | 场景 | 关键断言 |
| --- | --- | --- |
| `IncrementalParallelBenchmarkIT` | 并行增量 COPY：单流 / 2 worker / 4 worker | 路径必须分别为 `COPY_PASSTHROUGH` / `PARALLEL_COPY`，行数与主键唯一 |
| `IncrementalParallelBenchmarkIT` | 并行增量 DIRECT_BATCH：单流 / 2 worker / 4 worker | 路径必须分别为 `DIRECT_BATCH` / `PARALLEL_BATCH`，行数与主键唯一 |
| `EtlBatchParallelBenchmarkIT` | ETL 批次 4 个成员 × N 行，批次并行度 1 / 2 / 4 | 每轮 4 个目标表总行数正确、批次成功 |
| `EtlBatchParallelBenchmarkIT` | 4 成员中 1 个成员失败，再只重试失败成员 | 首轮 `failed=1/ok=3`，重试 `members=1` 且最终 4 表完整 |
| `PgBinaryCopyExtendedBenchmarkIT` | 扩展标量 + 数组的跨产品 BINARY COPY 全量装载 | 目标行数正确，打印实际路径（`COPY_PASSTHROUGH` / `JDBC_COPY`） |
| `SameInstanceProductBenchmarkIT` | MySQL 8/5.7、MariaDB、Oracle、DM、Yashan、SQL Server 同实例空目标全量、顺序与 2 worker 并行增量 | 每轮目标行数正确，打印 `SAME_INSTANCE_SERVER` / `DIRECT_BATCH` / `PARALLEL_BATCH` 路径 |

`EtlBatchParallelBenchmarkIT` 的源端是测试 JVM 内的 H2 内存表，目标端是真实 PostgreSQL，因此主要衡量目标侧并行装载与重试开销，不测量源库读取瓶颈。

## 运行方式

推荐用脚本一次运行并保存日志：

```bash
export JYNC_BENCH_PG_URL='jdbc:postgresql://127.0.0.1:5432/jyncdb'
export JYNC_BENCH_PG_USER='jync_app'
export JYNC_BENCH_PG_PASSWORD='...'
export JYNC_BENCH_PG_SCHEMA='public'
# 可选：同时跑跨产品二进制 COPY 基准
export JYNC_PGBIN_IT_SRC_URL='jdbc:postgresql://127.0.0.1:5432/jyncdb'
export JYNC_PGBIN_IT_SRC_TYPE=POSTGRESQL JYNC_PGBIN_IT_SRC_USER=jync_app
export JYNC_PGBIN_IT_SRC_PASSWORD='...' JYNC_PGBIN_IT_SRC_SCHEMA=public
export JYNC_PGBIN_IT_DST_URL='jdbc:opengauss://127.0.0.1:15436/postgres'
export JYNC_PGBIN_IT_DST_TYPE=OPENGAUSS JYNC_PGBIN_IT_DST_USER=jync
export JYNC_PGBIN_IT_DST_PASSWORD='...' JYNC_PGBIN_IT_DST_SCHEMA=public
./scripts/performance-regression.sh
```

脚本默认把结果与 `docs/performance-baseline.json` 对比：超过基线 `maxRegressionPercent`（默认 30%，可用 `JYNC_BENCH_MAX_REGRESSION_PCT` 覆盖）或路径掉出快路径时输出 `FAIL` 并以非零状态退出；行数配置与环境变量和基线不一致时跳过该项避免误报。确认新的性能基线后执行：

```bash
./scripts/performance-regression.sh --save-baseline
```

基线文件路径可用 `JYNC_BENCH_BASELINE` 指定；也可以直接用 `scripts/performance-baseline.py compare|save` 处理已保存的日志。

也可以单独运行：

```bash
JYNC_BENCH_PG_URL=... JYNC_BENCH_PG_PASSWORD=... \
  mvn -Dtest=IncrementalParallelBenchmarkIT,EtlBatchParallelBenchmarkIT test
```

常用可调环境变量：

- `JYNC_BENCH_ROWS`（默认 20000）、`JYNC_BENCH_PAYLOAD`（默认 256）：增量基准每个窗口的行数和文本宽度。
- `JYNC_BENCH_ETL_ROWS`（默认 20000）、`JYNC_BENCH_ETL_PAYLOAD`（默认 256）：ETL 基准每个成员的行数和文本宽度。
- `JYNC_PGBIN_BENCH_ROWS`（默认 10000）：扩展类型 BINARY COPY 基准的行数。
- `JYNC_BENCH_PRODUCT_ROWS`（默认 5000）：非 PostgreSQL 产品基准的行数（并行增量窗口为一半）。
- 产品基准在这些环境变量存在时自动加入脚本：`JYNC_MYSQL8_IT_URL`、`JYNC_MYSQL57_IT_URL`、`JYNC_MARIADB_IT_URL`、`JYNC_ORACLE_IT_URL`、`JYNC_DM_IT_URL`、`JYNC_YASHAN_IT_URL`、`JYNC_SQLSERVER_IT_URL`（及已有用户名/密码/schema 变量）。

## 基线（2026-12-22，本机实测）

环境：macOS arm64，PostgreSQL 16（`127.0.0.1:5432`，同机元数据库 H2 内存），openGauss 5.0（`127.0.0.1:15436`）。同一配置重复跑两轮，记录范围；跨机器或跨数据库参数时只比较同一环境的前后变化。

### 并行增量（20,000 行/窗口，payload 256B）

| 场景 | 第 1 轮 | 第 2 轮 | 说明 |
| --- | --- | --- | --- |
| COPY 单流 | 81 ms / 246,914 行/秒 | 79 ms / 253,165 行/秒 | `COPY_PASSTHROUGH` |
| COPY 2 worker | 73 ms / 273,973 行/秒 | 82 ms / 243,902 行/秒 | `PARALLEL_COPY` |
| COPY 4 worker | 82 ms / 243,902 行/秒 | 73 ms / 273,973 行/秒 | `PARALLEL_COPY` |
| DIRECT_BATCH 单流 | 154 ms / 129,870 行/秒 | 141 ms / 141,844 行/秒 | `DIRECT_BATCH` |
| DIRECT_BATCH 2 worker | 101 ms / 198,020 行/秒 | 90 ms / 222,222 行/秒 | `PARALLEL_BATCH` |
| DIRECT_BATCH 4 worker | 106 ms / 188,679 行/秒 | 94 ms / 212,766 行/秒 | `PARALLEL_BATCH` |

小窗口下 2/4 worker 的耗时包含线程池、范围采样和连接借还开销，收益会随窗口增大、行内容变宽或网络延迟上升而放大；回归关注 `path` 是否掉回单流及同配置耗时是否明显变差。

### ETL 批次并行与失败重试（4 个成员 × 20,000 行，payload 256B）

| 场景 | 第 1 轮 | 第 2 轮 | 说明 |
| --- | --- | --- | --- |
| 批次并行度 1 | 334 ms / 239,521 行/秒 | 366 ms / 218,579 行/秒 | 串行 |
| 批次并行度 2 | 206 ms / 388,350 行/秒 | 190 ms / 421,053 行/秒 | 并行成员 |
| 批次并行度 4 | 163 ms / 490,798 行/秒 | 164 ms / 487,805 行/秒 | 并行成员 |
| 1 成员失败首轮 | 204 ms | 193 ms | 失败成员触发并发退避 |
| 只重试失败成员 | 90 ms | 95 ms | 只重跑失败成员 20,000 行 |

### 非 PostgreSQL 产品同实例直写与并行增量（5,000 行全量 / 2,500 行窗口，本机容器实测）

| 产品 | 全量（`SAME_INSTANCE_SERVER`） | 顺序增量（`DIRECT_BATCH`） | 2 worker 增量（`PARALLEL_BATCH`） |
| --- | --- | --- | --- |
| MySQL 8.4 | 144 ms / 34,722 行/秒 | 46 ms / 54,348 行/秒 | 75 ms / 33,333 行/秒 |
| MySQL 5.7 | 150 ms / 33,333 行/秒 | 73 ms / 34,247 行/秒 | 67 ms / 37,313 行/秒 |
| MariaDB 11.4 | 187 ms / 26,738 行/秒 | 55 ms / 45,455 行/秒 | 63 ms / 39,683 行/秒 |
| Oracle 26ai Free (jync_app) | 438 ms / 11,416 行/秒 | 89 ms / 28,090 行/秒 | 65 ms / 38,462 行/秒 |
| 达梦 DM8 | 242 ms / 20,661 行/秒 | 455 ms / 5,495 行/秒 | 442 ms / 5,656 行/秒 |
| SQL Server 2022 | 337 ms / 14,837 行/秒 | 117 ms / 21,368 行/秒 | 103 ms / 24,272 行/秒 |

小窗口下并行增量包含线程池与范围拆分开销，MySQL/MariaDB 上可能少于或接近顺序增量；回归重点是路径不退回 `DIRECT_BATCH` 以及大窗口下的吞吐趋势。产品小窗口基线在 `docs/performance-baseline.json` 中使用较宽的 `maxRegressionPercent=60`，Oracle/DM/Yashan/SQL Server 在有实例时可直接跑同一环境变量驱动的基准并记录结果。

### 跨产品扩展类型 BINARY COPY（10,000 行）

| 方向 | 耗时 | 吞吐 | 路径 |
| --- | --- | --- | --- |
| PostgreSQL → PostgreSQL | 309 ms | 32,362 行/秒 | `COPY_PASSTHROUGH` |
| PostgreSQL → openGauss 5.0 | 640 ms | 15,625 行/秒 | `JDBC_COPY`（目标二进制渲染） |

## 结果解读与回归判定

- 基准测试会断言数据行数、主键唯一性和选中的路径；单次测试本身不写死绝对阈值，脚本层按 `docs/performance-baseline.json` 的相对阈值比较，便于在同一环境做回归门禁。
- 同一环境连续跑 2-3 次：正常波动约 ±15%-25%，小窗口（2 万行）受 JVM 预热、检查点和数据库缓存影响更明显；大窗口或更大 payload 结果更稳定。
- 如果同一环境的中位数比基线慢超过约 30%，或路径从 `PARALLEL_COPY` / `PARALLEL_BATCH` / `COPY_PASSTHROUGH` 掉到回退路径，应优先排查：阈值配置、连接池等待、staging 失败退避、目标触发器/约束、以及最近改动是否关闭了对应快路径。
- 有意调整算法或默认参数时，在本页更新基线和日期，并注明环境差异。
