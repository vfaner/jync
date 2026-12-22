# Jync knowledge


A new "Completion" tab (all off by default) notifies only actions with a definite end: baseline done, a successful ETL run, a successful workflow run, and a polling cycle with changes or errors that finished. Routine successful polling cycles are never notified (no spam), and failures stay with the alert categories. Completion notices reuse the same webhook/email channels, message template ({kind}=Completed) and signing secret. Signed-JSON subscriptions for programs remain under Open API → Webhook pushes and are independent of this page.
## Author and contact

Jync is developed and maintained by 沐沐开源工坊 under the Apache License, 2.0. Official website:
https://jync.qqmu.com. Contact: QQ 817094 / 2912167928; WeChat qqmu66; QQ group 426669837;
email 817094@qq.com. The Jync name, logo and author attribution must not be replaced when
redistributing — see TRADEMARK.md in the repository.

## Documentation and manual downloads

- Website and online docs: https://jync.qqmu.com
- User guide (PDF): https://jync.qqmu.com/docs/jync-user-guide.pdf
- Deployment and operations guide (PDF): https://jync.qqmu.com/docs/jync-ops-guide.pdf
- Product overview (PDF): https://jync.qqmu.com/docs/jync-overview.pdf
- Deployment page: https://jync.qqmu.com/deploy.html
- Database capability map: https://jync.qqmu.com/database.html
The repository file docs/configuration.md is the authoritative list of configuration,
tuning and CDC prerequisites.

## Creating a sync task
- Bulk import/template "capture strategy" accepts the alias CDC: at import it resolves to the source family's one log engine (MySQL binlog, Oracle/DM LogMiner, PG-family logical decoding, SQL Server CDC, Yashan YStream); sources without a log engine fail that row with a hint to use polling/full compare. Concrete engine names remain accepted for round-trips, and exports keep writing the concrete name. The Open API create endpoint accepts CDC too.

Open Sync tasks → Real-time sync → New task. Pick a SOURCE connection and a TARGET connection,
save, then choose tables and a strategy on the detail page. Use a Redis cache target by choosing
the REDIS target kind.

## Dashboard at a glance

The Dashboard refreshes every 10 seconds: four cards (tasks and running, ETL tasks and enabled,
connections and synced tables, changes in 24 hours), host load/CPU/memory/disk gauges, a 24-hour
trend chart (sync or ETL), recent activity, and a project overview with table count, synced rows
and last sync time per task. Start here for overall health; per-task speed and failures live on
the task's Performance and Change log tabs.

- The "Live status · Updated HH:mm:ss" pill at the top writes the latest refresh time on every 10-second poll; the task card shows failing tasks as a red count beside the running count.
- Hover or keyboard-focus the four resource gauges (load / CPU / memory / disk) for used,
  available and percentage details; the CPU card also lists the processor model,
  physical/logical cores and OS, and "Top 5 CPU processes" expands a read-only list (refresh
  pauses while it is open). The gauges refresh every 5 seconds.

## Creating tasks at scale

- Table mapping: a source table can be written to another target table name; target names must be
  unique within one task. Mapping and table selection lock while running.
- Data preview: read-only sample rows from source or target; it never writes.
- Clone: copies an existing task's settings and deliberately leaves the target empty; pick another
  target before saving.
- Bulk create: reads the table list once and splits it by estimated size (catalog stats, optional
  exact COUNT(*)) into 1-50 stopped tasks; each task has its own pool, so starting many multiplies
  the load on both databases.

## The three capture strategies

- Full load: chunked, optionally parallel passes; checkpoints are resumable.
- Polling (POLLING): each cycle runs "cursor > last AND cursor <= new max" and upserts; the
  cursor never shows deletes.
- Log CDC: a long-running thread replays binlog / LogMiner / WAL / change tables / YStream,
  capturing INSERT, UPDATE and DELETE; it needs log retention, grants and supplemental
  logging.
Order: CDC if logging is possible; else polling with a last-modified column; else
full-table compare for small tables (sync.full-compare-max-rows=20000); else one full load.

## Cursor strategies explained

Auto-resolution (an explicit cursor wins):
1. TIMESTAMP: name matches UPDATE_TIME / UPDATED_AT / UPDT_TM / UPDATE_TM and type is
   temporal; sees inserts and updates. A composite or non-numeric primary key does not prevent
   a timestamp column from being selected. Creation abbreviations CREATE_TM / CRT_TM are used
   by the IDENTITY step below.
2. ROW_SCN: Oracle ORA_ROWSCN on a WITH ROWDEPENDENCIES table; no column, but a full scan
   each cycle.
3. IDENTITY: creation timestamp or single integral primary key; inserts only.
4. FULL_COMPARE: re-reads and upserts the whole table each cycle, under a row ceiling.
5. NONE: no safe cursor; one full load, with the reason shown.
Deletes: under sync.full-compare-max-rows (20000) both key sets are compared each cycle;
above that it is skipped.

## Pausing target foreign keys during a load

- "Pause target foreign keys during the load" is on by default. MySQL uses session-level `SET FOREIGN_KEY_CHECKS=0/1`; SQL Server uses per-table `ALTER TABLE ... NOCHECK` / `WITH CHECK CHECK CONSTRAINT ALL`, which is persistent table state.
- SQL Server records a marker before disabling. The data phase restores constraints in `finally`; a failed restore aborts the physical connection so NOCHECK cannot return to the pool. A killed process leaves the marker, and startup plus a 5-minute job restore it (unless the target connection is gone or another node holds the lease). The assistant cannot change this switch.

## Keyless tables

- Without a primary key there is no upsert: the first full load uses plain INSERT. A non-empty target (or one that cannot be proven empty) is refused; empty it or enable "truncate target before initial load" and retry.
- A keyless full load uses one streamed SELECT (statement-level snapshot), not OFFSET pages; concurrent writes cannot shift later pages, but it cannot resume after an interruption and the target must be proven empty. Add a primary key, or migrate through CDC/a read-only window.
- Log CDC can only seed a keyless table; later changes cannot address its target rows. Fan-out baselines skip keyless tables. FULL_COMPARE seeds once and then skips.

## How the progress card refreshes

- The task-detail table-progress card refreshes itself: about every 2 seconds while a full
  load runs, about every 5 seconds while the task is running (10 seconds above 200 tables).
  The strategy/cursor column, full-load state, incremental state, last sync time and
  full-load progress all update in place - no page reload. Polling pauses while the page is
  hidden and catches up when it comes back.
- The full-load progress column exists only while a full load is unfinished: loading now, or
  stopped mid-way with resumable checkpoints. It hides itself once every visible row is at
  100%; a Jync-completed row shows a green 100%, active rows show an approximate percentage,
  and an external-baseline row shows "—" (and keeps the column visible); the cell says
  "Loading..." before the first checkpoint. Lifetime rows synced count rows copied
  by a full load (even when the target values did not change) and actual changes in later
  incremental cycles; while a full load runs, last sync is the newest committed checkpoint.
- The strategy/cursor column shows the resolved strategy badge and cursor column. An em dash
  means the table has no progress row yet, or no usable cursor (incremental state LIMITED).
  A cursor resolved at the end of a full load appears on the next automatic refresh.
- The yellow index hint next to a cursor column comes from a source-side probe made when the
  page was loaded; after setting or changing a cursor column, reload the page to re-evaluate
  it. This is independent of the automatic status refresh.

## Target table / column name case

- Jync creates target objects with the source spelling, quoted (backticks on MySQL, double
  quotes on PostgreSQL / Oracle, brackets on SQL Server); it does not convert identifiers to
  upper or lower case.
- The stored case is decided by the target database's folding rules: MySQL's
  lower_case_table_names (fixed at initialisation; 1 / 2 stores table names lower-case), and
  openGauss / Vastbase-style lower_case_column_names (which lower-cases even quoted column
  names) plus their table-name setting. Jync cannot override this per session.
- Oracle-family targets (Oracle / Dameng / YashanDB) fold bare identifiers to upper case by default. When the source
  spelling (for example a lower-case MySQL `user_info`) must be kept, enable "Preserve source
  identifier case" in the project's sync options: Jync then creates columns and tables with
  double-quoted source spelling (`"user_info"`), and a mapped table name keeps the spelling it
  was given. The switch is shown for Oracle-family targets only and is off by default; existing upper-case target objects
  are not renamed, so recreate them and re-baseline, and application SQL must quote the same
  case. ETL tasks do not follow this switch.
- With the switch off, table names can still be renamed one by one with the task's table-name
  mapping; column names cannot be renamed — column rules transform values, not identifiers.
- Since 2.4.5 Jync reads the target catalog's actual column spellings for Vastbase-family
  targets, so syncing still works after folding; only the object names differ.
- To keep upper case on other targets, turn the folding parameter off in the target first
  (usually an initialisation or restart-time setting), then recreate the tables and resync.
  Objects already created in lower case are not renamed automatically.

## What a full load actually does
- MySQL 5.7 source table comments (Gitee #IL270F): Connector/J does not populate getTables().REMARKS for 5.7 servers (column comments are fine, 8.0 is fine); the reader falls back to information_schema.TABLES.TABLE_COMMENT when REMARKS is blank (one schema-wide read, 5-minute cache). For "table comments sometimes missing" reports, ask for the source version and whether the comment is an empty string.
- **Full loads run concurrent tables by default**: sync.max-concurrent-tables defaults to 2 (bounded by the connection pool, FK waves and source read pressure); intra-table workers are sync.full-load-parallelism (default 4, key-range workers, also pool-capped). When a user wants to tune it: read current values with system_params, propose a concurrency (typically 2-4, cap 8) and check the pool with pool >= 1 + tables x parallelism + 1-2 spare, raising sync.max-pool-size in the same recommendation when needed; issue the update_system_params confirmation card — it applies immediately after the click, no restart. Parallelism never costs correctness: CDC projects anchor the log position per table before reading and replay the in-between changes; FK waves still order parents first; on sources shared with production or a 2C4G host lower to parallelism 2 and tables 1-2 and off-peak. Small tables (<= sync.small-table-fast-path-rows, default 50k) take the single-pass fast path, which combines well with table concurrency.

- A full load is not a comparison or a watermark probe: Jync reads the whole source table and
  upserts it into the target, recording the watermark as a side effect; later incremental
  cycles read only what changed after that watermark.
- When the target already holds data, it is not cleared by default: existing rows are updated
  and missing rows are filled. Rows that exist only on the target are not removed unless delete
  propagation is enabled and the delete comparison runs (within its row ceiling).
- Dialects with an "unchanged row" guard may report 0 rows for unchanged rows, but the source
  read and the statement still execute; this is not a free consistency check.
- There is no "set the watermark without copying" option; a baseline after a strategy switch
  always reads the table again.

## Why a strategy switch triggers another full load

- Log CDC (binlog / redo / WAL / change tables / YStream) and cursor polling are both
  incremental; they differ in where changes come from: the log, or a cursor-column query.
- Polling needs a cursor watermark to read only changes. After switching from log CDC to
  polling, or when a polling task is created, the table has no polling cursor, so the first
  cycle runs a full load to establish the watermark and later cycles are incremental. This is
  not a first sync in the data sense — it is a new baseline for the new strategy.
- That load upserts by primary key and does not clear the target by default (unless
  "truncate before initial load" is enabled): existing rows are refreshed and missing rows are
  filled, which usually repairs the gap that motivated the switch.
- Once the baseline finishes, no further full load runs unless the cursor is cleared or
  unreadable, the target table is recreated, or the strategy/cursor column changes again.
### Switching back from polling to log CDC

- Jync stops the consumer, clears the polling cursor and the old position, runs a new baseline
  and then streams from the new anchor; it never resumes the position from before the polling
  period.
- Before switching, verify:
  - The table is a base table with a primary key. Views have no row-change events and keyless
    tables cannot locate updates/deletes, so neither suits CDC (this is usually why data was
    missing during the binlog phase); keep them on polling.
  - If deletes matter, enable delete propagation first: the new baseline finishes with one
    delete comparison that removes rows deleted at the source during the polling period;
    otherwise they stay on the target.
  - Binlog / archive retention must exceed the baseline duration, or the anchor logs are
    purged and the switch immediately reports an expired position.
  - The switch runs another full load (primary-key upsert, target not cleared by default);
    schedule it off-peak for large tables.
- Order of operations: stop the task → confirm `binlog_format=ROW`, replication privileges and
  log retention → enable delete propagation if needed → switch the strategy → start → watch
  CDC lag and row counts.

## Real-time sync caveats

- Writes are key-based upserts (at-least-once): the target needs a primary or unique key.
- Baseline first, replay second; downtime changes are caught up from position or cursor.
- Source DDL does not alter the target schema; use schema sync. CDC trims missing columns
  and records a TODO instead of stopping.
- An expired position or cursor (purged binlog, archive or WAL) forces a baseline rebuild.
- A transaction is buffered up to the default 1,000,000 rows / 512MiB; on a trip the limit is auto-raised by default from the observed row/byte envelope and co-adjusts the other dimension only when it would become the bottleneck (up to min(4x configured, configurable heap share, default 25% / 10-50), at most 2 raises with a free-heap check) and the task parks only when the hard cap or heap cannot accommodate it.
- High Java memory in Task Manager is not necessarily a leak: without `-Xmx` the JVM heap
  ceiling defaults to a quarter of physical memory, and committed heap is not returned to
  the OS immediately when a task ends. On Windows expand the "Windows Command Processor"
  group to confirm the `java` process and its `-Xmx`; `-Xms512m -Xmx2g` is the recommended
  baseline, and `jcmd <pid> GC.heap_info` shows used vs committed. Bulk COPY/BulkCopy/LOAD
  DATA also commits the current segment early once heap use exceeds about 87.5% of the
  ceiling; segmentation is unchanged on a healthy heap.
- Changing the strategy, cursor column or table list re-initialises those tables.

## Are sequence / auto-increment values replicated in real time?

- **No — sequence current values are not replicated in real time.** Full load and CDC
  replicate table rows. The target's sequence/identity generator is advanced once after a
  full load to at least the largest loaded key (PostgreSQL/Kingbase SERIAL/IDENTITY use
  `setval` raised to `MAX(id)` without lowering an already-higher target sequence;
  SQL Server uses `DBCC CHECKIDENT`; Oracle-family targets use their dialect; MySQL
  auto-increment columns advance automatically with explicit key inserts).
- During CDC the source row's key value is written as-is, but later source `nextval()`
  calls do not advance the target sequence, so the two "last value"s can drift apart
  (especially with rolled-back transactions, deletes or cached pre-allocations). This does
  not matter for a read-only target.
- If the target application also inserts through that sequence, align the target sequence
  to the source's current value before cutover (Kingbase/PostgreSQL example:
  `SELECT setval(pg_get_serial_sequence('schema.table','id'), <source last_value>, true);`)
  or leave enough headroom above target `MAX(id)` to avoid duplicate-key errors. Never
  lower the target sequence below the largest key already synced while CDC is still
  writing. The task detail action bar also has an "Align sequences" button (shown when the
  source and target are both PostgreSQL-family): it advances every auto-increment column of
  the selected tables to the source's current value (discovering both owned SERIAL/IDENTITY
  sequences and sequences referenced by a column default `nextval(...)`, including ones in
  a different schema), only forwards and never lowers, and does not modify table data — run it manually before cutover or at low frequency. The
  source account needs permission to read sequences and the target account needs `setval`
  permission; fan-out only aligns the primary target, and other database families need
  manual alignment with their own sequence SQL.
- KingbaseES `test_decoding` prints sequence `nextval()` activity as a no-op line such as
  `table public.xxx_id_seq:`. Jync ignores these silently (DEBUG only); they are not data
  loss or decode failures.

## Tuning a full load

Useful sync.* settings (restart to apply):
- full-load-batch-size: 2000 (1000–5000). Rows per commit; larger means fewer commits, more
  rollback and memory.
- full-load-fetch-size: 2000 (1000–5000). Source result batch; lower it for wide fields.
- full-load-parallelism: 4 by default (pool-capped), range 1–4; workers per table, 1→2 gains most.
- chunk-size: 100000 (50k–200k). Rows per chunk and the most a crash re-reads; 0 disables it.
- max-concurrent-tables: 2 by default (tables load in foreign-key waves and stay bounded by the connection pool; set 1-2 on shared boards or 2C4G hosts). small-table-fast-path-rows: 50000; keyed tables at or below the approximate row count skip sampling and per-chunk checkpoints for one streamed pass (a retry replays the whole table). Both, like full-load-parallelism, are hot-tunable through the AI confirmation card in the system performance parameters.
- MySQL-family empty targets use `LOAD DATA` by default (the server needs `local_infile=ON`; failures fall back to batched INSERT). The segment budget is `sync.mysql-load-data-segment-bytes` (default 64MB; 0 means row count only) and no longer tracks the CDC memory setting.
- Oracle connections automatically set `defaultRowPrefetch=500` and a statement cache (`sync.oracle-statement-cache-size`, default 200). Raise the cache when a project has many tables; memory grows with the entry count.
A 10M-row table took about 24 seconds in our test (~420k rows/s) with task parallelism. Row width, indexes, network,
target write capacity and concurrent load all affect the result.
Raise parallelism first, then batch; deferring secondary indexes usually still helps, but
measure it on your own environment.

## Reading the throughput log

Each table and worker prints one throughput line during a full load:
table=orders thread=full-load-orders rows=10000000 changed=10000000 elapsed=24.0s rows/s=416667.0 query=3% read=35% write=52% commit=10% batches=5000 rowsPerBatch=2000
- rows/s is that table's sync speed.
- High query%/read%: the source SQL, cursor or network is the bottleneck.
- High write%: target constraints, unique indexes, triggers or large fields are slow.
- High commit%: commits are too frequent; raise sync.full-load-batch-size.
Log file: ./logs/jync.log (UTF-8), 10MB per file, kept 30 days, 500MB total.

## Where to see sync speed and logs

- Task detail → Performance: throughput, lag and failure curves, sampled per minute, kept 7 days,
  with 1-hour and 24-hour ranges.
- Task detail → Change log: rows, cursor value and success per cycle; open the Detail column on failure.
- Log management → System log: the application log, same source as ./logs/jync.log.
- Database performance page: sessions, QPS, cache hit, lock waits and latency, sampled every 300s.
- Each polling cycle logs: Synced N row(s) (M changed) for table in window (...].
Setting metrics.enabled=false only stops sampling; sync is unaffected.

## Scheduling and poll interval

- Global sync.poll-interval is 2000 ms; a task may set its own interval or cron, otherwise it
  inherits the global value.
- Effective range is 200ms–24h; missed ticks are dropped because the next cycle sees everything.
- A task runs once at start, then follows its schedule; stop it before editing the schedule.
- "Sync now" keeps the state and catches up from the last success; "Stop sync" exits at the next
  committed batch boundary.
- Log CDC tasks have no Quartz schedule and hide the scheduling card.
- Instances rebuild the in-memory schedule; a database lease excludes concurrent runs.
- reconcile-interval-ms (default 30000, 30 s): how often instances re-check which one should
  run which task, so a failed node hands over within that window.

## Cron expressions

Sync tasks use Quartz syntax with 6 or 7 fields (year included); ETL and dedicated-migration tasks
use Spring's 6-field syntax (no year field), and a 7-field expression is refused on save. Seconds
come first, expressions are validated on save and at start, and a schedule overrides the poll
interval.
- 0/2 * * * * ?    every 2 seconds
- 0 0/5 * * * ?    every 5 minutes
- 0 30 2 * * ?     daily at 02:30
- 0 0 8 ? * MON-FRI    weekdays at 08:00
Evaluation uses the server time zone, so pin -Duser.timezone or the container TZ; a missed run
executes once when a worker becomes free. ETL tasks/batches/workflows and dedicated migrations run
on the Spring scheduler: one cron firing missed while every instance was down is caught up once at
startup (`sync.misfire-catchup-hours` look-back, default 24 h, 0 disables; a schedule that never
ran is not caught up, the run history shows the trigger as "Catch-up", and simultaneous
multi-instance startups are deduplicated by the execution lease).

## Incremental and CDC batching

- sync.batch-size: default 500, JDBC batch rows for incremental polling. CDC apply uses
  `sync.cdc.apply-batch-size` (default 2000; 0 falls back to sync.batch-size for newly started
  CDC consumers), and both are among the 26 hot-tunable system/AI parameters. A running CDC
  consumer on the node where `sync.cdc.apply-batch-size` is saved reads the new value for its
  next batch; `sync.batch-size` affects polling/full-load batches on the next round and does
  not change an already-running CDC consumer's context. Other nodes converge within about 30
  seconds.
- sync.fetch-size: default 1000, result-set batch for incremental reads.
- sync.cdc.logminer.batch-size: default 10000, rows per LogMiner batch.
- Slow Oracle/Dameng LogMiner: the V$LOGMNR_CONTENTS query now pushes the project schema
  and explicit table selection (up to 7200 tables, 900 per SQL chunk) down as `SEG_OWNER`/`TABLE_NAME`
  filters instead of fetching every change in the database/CDB and discarding it in Java;
  when the selection exceeds 7200 tables, the session drops unselected rows before reading or
  merging SQL_REDO. A poll whose CURRENT_SCN has not advanced past the anchor skips starting a LogMiner
  session entirely (only the light checks run). If still slow, check unrelated tables/PDBs
  on a shared source (select tables explicitly or connect directly to that PDB service),
  very long uncommitted transactions (they pull the file-discovery floor far back), and
  the number of archive logs. LogMiner decodes redo single-threaded on the source; if
  source CPU is the limit, Jync cannot bypass it — consider polling (needs a cursor column,
  does not capture DELETE) or splitting projects. Oracle has no free native logical
  replication alternative: GoldenGate/XStream are licensed and Debezium/Flink CDC still
  use LogMiner/XStream underneath.
- Idle sleep: LogMiner and SQL Server default 1000ms, PostgreSQL 500ms, minimum 50ms; MySQL binlog
  is pushed by the server.
- sync.cdc.change-window-ms: default 10000, groups CDC change-log rows per table; 0 disables it.
- One source transaction is capped at 1,000,000 rows or 512MiB. On a trip the limit is first
  raised automatically from the observed row/byte envelope (co-adjusting the other
  dimension only when it would become the bottleneck; at most twice, never past
  min(4x configured, configurable heap share, default 25%), and only when the free heap
  covers the extra buffer) and the same transaction is
  replayed from the saved position — the transaction never committed and the position never
  advanced, so the replay is safe. Reaching the ceiling or lacking heap parks the consumer as
  a non-transient failure. `sync.cdc.auto-escalate-too-large` (default true) disables the
  raise; restarting the project returns to the configured limits. The CDC status card and the
  `cdc_status` tool show the effective limits and the raise count.
- JDBC per-table parallel apply: `sync.cdc.jdbc-parallel-apply` (default true) and
  `sync.cdc.jdbc-parallel-apply-workers` (default 2, range 1-8). A transaction/group touching
  multiple tables with at least 64 rows is written across worker connections, still with one
  source replication slot and one position (no extra slots, no duplicate WAL decoding). A table
  always maps to the same worker and keeps its order; small/single-table transactions use one
  connection. A failed parallel attempt (pool shortage, foreign keys/triggers, locks) retries
  sequentially on one connection and column cleansing rules run once. Applies to CDC consumers
  started or restarted after the change. Size workers against target pool headroom (pool >= 1
  + workers + spare); the status card shows parallel batches, sequential fallbacks, the last fallback reason and the top 5 slowest target tables. After two consecutive sequential fallbacks, parallel apply pauses for `sync.cdc.jdbc-parallel-apply-cooldown-ms` (default 60000, 0 disables) and runs sequentially until the cooldown expires, then retries.

## Connection pool and parallelism
- SQL Server baseline BulkCopy fast path (sync.mssql-bulk-baseline, on by default) and PG COPY for ETL APPEND writes (non-resumable, no streaming LOBs, native PG target): same gates and fallback semantics as the PG baseline COPY; resumable/UPSERT/OVERWRITE stay on batches.
- PG baseline COPY fast path (sync.pg-copy-baseline, on by default): baselines into native PostgreSQL and KingbaseES targets stream over the COPY protocol instead of batched INSERTs (Kingbase was verified on a live instance for NULL vs empty string, quotes, embedded newlines and DECIMAL; openGauss turned a quoted empty string into NULL, and HighGo/Vastbase are unverified, so those three stay on batches). Only the first-attempt INSERT shortcut on keyed tables qualifies (keyless tables stay on batches); streaming LOBs are materialized up to `sync.pg-copy-stream-lob-max-bytes` (default 8 MiB) for COPY, larger values spill and fall back to batches for that segment, while ETL APPEND PG COPY still excludes streaming LOBs, a failed segment falls back to the batched upsert (per-row errors preserved), and after two consecutive failures the rest of the pass uses batches; chunk retries use the native upsert to absorb replays.
- Per-family driver-level optimizations already on: native PostgreSQL prefers pgoutput with streaming on by default; KingbaseES syslogical_output streams by default (`sync.cdc.pg.kingbase-streaming=true`; set false to force pull; openGauss/test_decoding keep pull and unsupported transports fall back automatically); Oracle implicit statement cache 200; SQL Server sendStringParametersAsUnicode=false (varchar cursor/key columns keep index seeks); MySQL-family batch rewrite + statement cache; Kafka lz4.
- MySQL-family preset URLs carry rewriteBatchedStatements=true (batch writes folded into multi-row VALUES) and cachePrepStmts=true&prepStmtCacheSize=1024 (client-side statement cache); Kafka targets default to lz4 compression, linger 5 ms, idempotence and acks=all, all overridable per target. For MySQL sources across a WAN, add compressionAlgorithms=zstd,deflate to the connection extraParams to enable wire compression (negotiated, falls back silently); on a LAN it only costs CPU.

- sync.max-pool-size defaults to 5 per database connection pool.
- Full-load workers, incremental polling and CDC replay share one pool; keep the total parallelism
  within the pool size or the threads queue behind each other.
- When several tasks share a connection, running them at once competes for connections; stagger
  them or enlarge the pool before raising parallelism.
- Per-table parallelism splits an integral leading key arithmetically; other key shapes sample
  boundaries from the ordered key set, falling back to sequential streaming when unsupported.

## Large fields and indexes

- LOB, BLOB and JSON fields slow both reads and writes; lower fetch-size so a batch does not hold
  large values in memory.
- More secondary indexes on the target mean slower writes; create secondary indexes after the
  initial full load has finished.
- With a unique index on the target, the full load uses upsert instead of INSERT and runs at about
  1/2.5 of the INSERT throughput.
- Column cleaning forces the whole column to be materialized; a value above
  sync.lob.force-inline-max-bytes (default 1MB) fails with a clear error.

## LOB streaming and spill files

- Values up to sync.lob.inline-max-bytes (64KB) stay inline; larger ones stream unless
  streaming-enabled=false.
- CDC buffer values above the limit spill to sync.lob.spill-dir (jync-lob in the temp dir),
  deleted at transaction boundaries; spill-max-bytes caps one transaction at 1GiB and startup
  removes residue older than spill-retention-hours (default 24 hours).
- A batch is committed once it accumulates batch-max-bytes (default 16MiB); a single value above
  that budget gets a batch of its own.
- Primary key, cursor and cleaned columns must be inline; above force-inline-max-bytes (1MB) the
  task fails naming table and column.
- PostgreSQL/openGauss sources keep the read transaction open, delaying vacuum.

## Row counts and content audit

- Task detail → Check row count defaults to a fast estimate from catalog statistics (marked
  approximate). Exact checks run in a background job; the source and target share one total
  budget, `sync.row-count-job-timeout-seconds` (default 600 s), and a slow side is marked
  TIMEOUT independently. Stop cancels the live COUNT(*) statement. One exact batch is limited
  to 50 tables; use the estimate or re-check individual tables for more.
- There are two content checks, and neither is random sampling:
  - The preview dialog's Content check reads the first N rows (10 / 50 / 100) of source and
    target in primary-key order, with the same ordering on both sides, for a manual spot check;
  - The periodic background content audit orders rows by primary key inside the synced range
    (up to the cursor watermark), splits them into N evenly sized `NTILE` buckets and takes the
    first row of each bucket — N deterministic keys spread across the whole key range (N
    defaults to 50, adjustable 2–200). Those keys are fetched from source and target in full
    and the non-key columns are compared; the same keys are sampled each cycle while the range
    is unchanged. It never samples randomly, nor just the oldest or newest rows.
- The background audit only reports differences and never repairs the target, and requires a
  primary key, an incremental strategy and a finished full load. Tables without a primary key,
  an estimate above max-rows, a sampling query that would become a full scan, a missing target
  table/column, or a source without window functions (MySQL 5.7) are skipped with a reason.
- Row-count check vs content audit: the former compares COUNT(*); the latter samples keys as
  above and compares row values.
- Settings: sync.content-audit-interval-ms (900000), sample-size (50), max-rows (2000000),
  max-tables-per-cycle (1), timeout-seconds (60).
- LOB, JSON and XML columns are excluded by default.
- Targets that cannot tell whether a row really changed (openGauss, HANA, Oscar and similar) count the target's affected rows during replay windows, so changed-row totals can be inflated; use CDC when exact change counts matter.

## Large columns and drift comparison (LONGTEXT / LONGBLOB)

- The precheck note "these target columns are excluded from drift comparison" does **not**
  mean the columns are unsupported. LONGTEXT / LONGBLOB, CLOB / BLOB, JSON / XML and similar
  large columns are read and written normally by full loads, polling and CDC; large values
  are streamed/spilled according to `sync.lob.streaming-enabled`, `sync.lob.inline-max-bytes`
  and the spill settings.
- The note only means they are excluded from **content-level drift comparison**: databases
  generally do not define a reliable `=` / `<>` for these types, so Jync cannot safely compare
  their contents column by column.
- This affects content audit, full comparison, and the upsert "row did not change, do not
  rewrite" guard. Row-count checks, primary-key matching and comparisons of ordinary columns
  are unaffected. If a table has any non-comparable column, replay rewrites the row instead
  of skipping it; the data is still correct.
- The precheck wording is capture-mode specific: CDC states that every change is written and
  does not recommend an updated-at column; full compare states that every cycle re-reads and
  writes these columns; only polling says an update limited to a large column may be missed
  and recommends a changing cursor column such as `updated_at`.
- In polling mode, an update that changes only a LOB column while the cursor column stays the
  same may not be detected by the drift audit. Use CDC (MySQL binlog, PG logical decoding,
  Oracle/Dameng LogMiner, SQL Server CDC, Yashan YStream) or add a changing cursor column such
  as `updated_at` to cover those updates.
- Byte/hash-level LOB comparison is not implemented. To detect updates that only change a
  large column, use CDC or add a changing cursor column such as `updated_at`; do not tell
  users hash comparison already exists.

## Reliability and timeout settings

- sync.safety-lag-ms (1000) rewinds the timestamp watermark so out-of-order commits are not
  skipped. The window's lower bound is strict `>`, so the effective rewind is one second larger
  than configured; this keeps a row exactly on the boundary from being missed.
- A numeric/identity cursor has no safety margin: it advances to the committed maximum, so a
  transaction that took a lower id before committing can fall outside the window. The row-count
  audit is the fallback and can lag; prefer a time cursor or log CDC when this matters.
- row-count-audit-interval-ms (60000) compares counts; gaps up to row-count-repair-max-rows (1000)
  are repaired by key, larger ones clear the cursor and reload the table.
- max-unindexed-scan-rows (1,000,000) stops COUNT(*) probing on a big table without a leading
  index on the cursor column, and warns.
- Timeouts: query 300s, copy 1800s, metadata 60s; pool-wait-ms 10000 yields to the next cycle.
- shutdown-wait-ms 20000; stuck-threshold-ms 30 min; lock-ttl-ms 5 min.

## Oracle CDC setup

1. Create a SOURCE connection of type Oracle.
2. Enter the mining user and password. It needs LogMiner privileges; see "Oracle mining privileges" for the grants.
3. The source needs ARCHIVELOG and database-level SUPPLEMENTAL LOG DATA; each selected table needs (ALL) COLUMNS.
4. Switch to log CDC on the task detail page, select tables and start.
5. Oracle 11g and later; the mining-role check adapts to the server version.
6. In a CDB, DBMS_LOGMNR runs in CDB$ROOT and the mining user must read the target PDB's archives; keep archives for at least 24 hours.
7. Out-of-line LOBs appear as placeholders: skip (default) warns and keeps the old target value (run a full sync to catch up); fail parks at the first one. The status card shows the skip counts.

## Oracle mining privileges

- Non-CDB: grant the mining user:
  `GRANT LOGMINING TO <user>; GRANT SELECT ANY TRANSACTION TO <user>;`
  `GRANT EXECUTE ON SYS.DBMS_LOGMNR TO <user>;`
  plus `SELECT` on `V$DATABASE`, `V$LOG`, `V$LOGFILE`, `V$ARCHIVED_LOG`, `V$LOGMNR_CONTENTS`, `V$TRANSACTION`.
- CDB: the mining user must be a common user (`C##` prefix), and every grant needs `CONTAINER=ALL`. Jync mines from CDB$ROOT with it; the PDB data account needs none of these.
- On Oracle 12c+, `GRANT LOGMINING` grants a system privilege. The readiness check accepts it, the LOGMINING role, or DBA.

## MySQL CDC prerequisites

- MySQL 5.7+; log_bin=ON, binlog_format=ROW, binlog_row_image=FULL (recommended). If the source is switched to MINIMAL/NOBLOB while running, a single direct JDBC target applies UPDATEs from the bitmap as update-only statements touching just the changed columns, and DELETE only needs the primary key; a partial UPDATE that moves the PK, a partial INSERT, and partial UPDATEs for fan-out, Redis projection, Kafka or RocketMQ targets (which require complete row events) are skipped and counted as missing-LOB skips (run a full sync to catch them up). Switching back to FULL is still recommended; zstd binlog_transaction_compression (MySQL 8.0.20+) is supported.
- Partial table selection: binlog is instance-wide, so events for unselected tables are still sent, but Jync discards them during deserialization without decoding row values or allocating row objects; enabling binlog_transaction_compression=ON (MySQL 8.0.20+) reduces traffic further.
- The account needs REPLICATION SLAVE and REPLICATION CLIENT (named BINLOG MONITOR from MariaDB
  10.5 on).
- Any MySQL-wire kernel (MariaDB, TiDB, OceanBase, GBase, or a CUSTOM connection declared as MySQL)
  passes the family gate, but the connection test must decode one real binlog event to pass.
- Keep binlog for at least 24 hours; the position is binlog file + offset (including GTID). When a
  managed database (RDS/Aurora etc.) requires TLS, set `useSSL=true` (or `sslMode=REQUIRED/VERIFY_CA/VERIFY_IDENTITY`)
  in the connection's extraParams or custom URL; the binlog replication connection follows it and also
  uses the custom JDBC URL's host/port instead of the form host/port. Enable
  GTID on the source when failover safety matters. On RDS/Aurora, local binlog retention can default
  to only 3 hours or 60 files (whichever comes first); OSS log-backup retention (such as 7 days) is a
  different setting. Raise local binlog retention to outlast the full baseline.
- Each task uses server_id = sync.cdc.server-id-offset (default 612000) + project id; never let two
  instances consume the same project id against one source, or they will disconnect each other.
- MySQL sources group-commit by default (`sync.cdc.mysql-group-commit=true`: 16 transactions / 20k rows /
  200ms per commit), folding rows by primary key into one target commit; unselected tables are dropped
  during row-event deserialization.

## Dameng CDC prerequisites

- DM8; ARCH_MODE=Y archive mode; `RLOG_APPEND_LOGIC=2` (full before-images; recommended). If it can only be 1, direct JDBC targets use partial-column UPDATEs (changed columns only; the target row must exist; key moves/out-of-line LOBs still skip and count); fan-out, message-queue and Redis targets still require 2.
- The account can read V$ARCHIVED_LOG, V$RLOG and V$TRX and execute DBMS_LOGMNR (V$RLOG serves the no-archive baseline anchor and on-demand switching; V$TRX detects open transactions).
- Only archived files can be mined (adding the online redo fails with `-4546`). On DM8 8.1.2.128
  the archiver keeps up with redo: over 20 idle seconds `V$RLOG.FILE_LSN` and the archive
  high-water advanced together, and a newly inserted row was mined from the existing archive
  without any switch. Do not schedule `SWITCH LOGFILE` blindly.
- Symptom "a value changed on the DM source but the target never updates": first compare
  `MAX(V$RLOG.FILE_LSN)` with `MAX(V$ARCHIVED_LOG.NEXT_CHANGE#)`. Only a lagging high-water calls for
  a switch; if the two are level, keep checking the position, consumer and privileges instead
  of blaming archiving.
- When the high-water lags, enable "switch the archive log on demand" in the DM-only "DM log
  archiving" card (`SyncConfig.dmSwitchArchiveOnDemand`; not the CDC idle-poll card). Each
  mining cycle switches only when the archived backlog is caught up (`MAX(NEXT_CHANGE#) <= applied SCN`)
  and `FILE_LSN` is above the archive high-water, running `ALTER SYSTEM SWITCH LOGFILE`
  (at most once every 5 s). The mining account needs ALTER SYSTEM;
  without it Jync warns once and keeps waiting for the source's own switches.
- Right after archiving is enabled with no archive file yet: older builds failed the baseline
  with "no archived redo yet"; the baseline now anchors at the current online
  `MAX(V$RLOG.FILE_LSN)` and runs the full load, then CDC waits for the archive file (or
  switches it on the first cycle when on-demand switching is enabled). It only fails when
  `V$RLOG.FILE_LSN` itself cannot be read.
- The baseline anchor / mining high-water is the archive high-water MAX(NEXT_CHANGE#); the DM applied position stores commit CSCN+1 (inclusive `CSCN >=` cursor covers the file boundary without replaying the boundary transaction).

## PostgreSQL logical decoding prerequisites

- PostgreSQL 11+, plus PG-family kernels such as openGauss, GaussDB, Kingbase, Highgo, Vastbase,
  Oscar, RaseSQL and SeaBoxSQL (a CUSTOM connection declared as POSTGRES goes through the same
  family gate and the live probe tests the slot for real).
- wal_level=logical; the account needs REPLICATION (openGauss does not require it); openGauss
  should set enable_slot_log=on.
- Every table's REPLICA IDENTITY must not be NOTHING.
- Orphan slot cleanup runs hourly on SOURCE PG-family connections only and filters `database = current_database()`, matching only `<slotPrefix><numeric project id>`. Active slots are skipped; slots of projects still using PG logical CDC (on any source config) or with unreadable config are never auto-dropped. Grace period `sync.cdc.pg.orphan-slot-grace-hours` defaults to 24 hours (0 = immediate); at most `sync.cdc.pg.orphan-slot-max-drops-per-sweep` (default 5) slots per source may be auto-dropped per sweep — exceeding it refuses the whole batch with an ERROR (<=0 disables auto cleanup). `sync.cdc.pg.release-disabled-slot-hours` defaults to 0; stopped projects can release their slot via API, and the project list offers batch PG baseline rebuild for slot-purge projects.
- The position is the LSN; a replication slot retaining more than 4GiB of WAL raises a panel alert.
- PostgreSQL can invalidate a slot (`wal_status=lost`, `restart_lsn` NULL) when the consumer is down too long, `max_slot_wal_keep_size` or disk pressure discards its WAL, or a standby promotion/restore loses it. `can no longer get changes from replication slot ... has been invalidated` means the WAL is unrecoverable and the slot cannot resume: drop it and rebuild the baseline. New builds drop the invalid slot during the rebuild; older builds need `pg_drop_replication_slot('<name>')` first.
- By default every `sync.cdc.pg.idle-flush-ms` (30 s, 0 disables) an empty peek advances the slot to the flush LSN captured just before it; a fully idle streaming cycle (no messages) also closes, confirms the inactive slot with a non-consuming one-row peek, checks prepared transactions and advances the slot, so a low-write source does not retain WAL forever; an invalidated slot still needs a fresh baseline.
- Native PostgreSQL decoding uses `sync.cdc.pg.plugin=auto` by default: an existing slot keeps its plugin (upgrade never switches it); a fresh baseline probes and prefers built-in `pgoutput` (temporary publication + pgoutput slot + binary peek, checking CREATE and table ownership) and falls back to `test_decoding` when unavailable; switching the plugin requires rebuilding the baseline.
- Partial table selection: `pgoutput` and KingbaseES `syslogical_output` publish only selected tables through a publication (server-side filtering); the `test_decoding` fallback still decodes the whole database, but Jync skips unselected tables by name before parsing column values. Grant the replication account publication permissions to use server-side filtering.
- `sync.cdc.pg.streaming` is on by default: pgoutput + native PostgreSQL uses START_REPLICATION push; KingbaseES syslogical_output uses the kingbase8 driver replication API for streaming by default (push, confirmed_flush feedback, reconnect resume and partition publication verified on V8R6C008B0014 and V9R1C001B0025 with the 9.0.1 driver; set sync.cdc.pg.kingbase-streaming=false to force pull); openGauss and test_decoding fallbacks stay on pull polling automatically. When the driver/proxy cannot carry the replication protocol (for example PgBouncer rejecting the replication startup parameter, pg_hba refusal, or max_wal_senders exhaustion), the run degrades to pull polling and shows a note on the status panel. `sync.cdc.pg.streaming-idle-ms` (default 5 minutes) bounds an idle stream so a large transaction still being decoded at commit is not mistaken for an idle stream; column auto-add and auto-sync new-table checks run periodically inside the streaming loop.
- PG-family built-in extension objects (for example KingbaseES `sys_stat_statements` or native PostgreSQL `pg_stat_statements` views/functions) are recognized via `pg_depend` extension membership and excluded from object listings and structure/baseline sync; a legacy selection that still lists them is skipped and marked unreadable (never treated as a source DROP). These system objects cannot normally be recreated on other databases and do not need syncing.
- KingbaseES ships its own binary output plugin `syslogical_output` (protocol v1 equivalent to pgoutput, supporting publications and `pg_logical_slot_peek_binary_changes`). A KingbaseES source shows the capture strategy as "KingbaseES logical CDC" while reusing the PG logical decoding engine underneath; its decoding plugin can be test_decoding or syslogical_output. With the inherited default, first slot creation probes syslogical_output and falls back to test_decoding when unavailable/older; an existing slot keeps its plugin (switching requires a baseline rebuild). KingbaseES streams through the kingbase8 driver's KBReplicationConnection by default (set `sync.cdc.pg.kingbase-streaming=false` to force pull) and falls back to pull automatically when unsupported; the CDC probe verifies Kingbase's own plugin as well. When KingbaseES or PostgreSQL < 13 cannot publish a partitioned parent directly, Jync expands the parent to leaf partitions for the publication and maps leaf events back to the parent binding; a KingbaseES syslogical_output slot must be created after its publication. A KingbaseES syslogical_output kernel defect exhausts relcache callbacks after about nine peek calls on one backend (`out of relcacheCallbackList slots`); Jync uses a dedicated non-pooled source connection for syslogical_output and recycles it every six peeks.
- A large column (TOASTed, typically text/bytea/json over 2 KB) that an UPDATE did not change is
  emitted by test_decoding as an `unchanged-toast-datum` placeholder — the logical stream has no real
  value. With the default `sync.cdc.pg.partial-lob-update=true`, a direct JDBC target gets a partial
  update: only the columns the stream carries are written, and the unchanged large column keeps its
  current value. When the target row is missing (the UPDATE matches 0 rows), the row cannot be
  filled, so it is tallied per table under "changes skipped for missing columns" and "tables with missing-column
  skips (count)" on the CDC panel (also included in "unsupported events skipped" — do not
  add the two counters). INSERTs reusing an existing TOAST value, key-moving UPDATEs, and
  fan-out/Redis/direct Kafka/RocketMQ targets still skip the whole change and count it; switching the flag off restores
  that behaviour everywhere. The tally accumulates from this CDC consumer start; catch up with a
  single-table reload or a full load. If it recurs often, move the large column to a side table or
  switch that table to polling / a scheduled full load.

- `APPLY_STRIKE_OUT` with `duplicate key value violates unique constraint`: Jync upserts by primary key, so a secondary/partial unique constraint or index conflict is not absorbed; compare source/target unique index definitions (on PostgreSQL/Kingbase check partial unique index `WHERE` predicates first), then look for duplicate target rows with another primary key or a source key-changing update (key-move may upsert the new key before deleting the old one). Align the index or remove the conflicting row, then retry/re-baseline; this is not a logical decoding plugin failure.

## SQL Server CDC prerequisites

- SQL Server 2012+; run sp_cdc_enable_db at database level AND sys.sp_cdc_enable_table per table
  (the consumer keeps polling until the capture instance appears; database-level alone captures
  nothing).
- SQL Server Agent must be running (the capture job runs under it); Azure SQL Database has no
  Agent and is not supported.
- The account must be in cdc_Admin / cdc_reader; without VIEW SERVER STATE the connection probe
  degrades to a warning instead of failing.
- The position is the LSN; the consumer polls every 1 second when idle.
- Only capture instances of selected tables are read; capture instances of other tables are ignored (though tables independently CDC-enabled still consume SQL Server capture job resources).

## YashanDB YStream prerequisites

- YashanDB 23.4+; ARCHIVELOG mode and a connection to the primary; uses YStream, not LogMiner.
- The account needs CREATE SESSION, SELECT ANY TABLE, YSTREAM_CAPTURE and SELECT ANY DICTIONARY.
- Run ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS on every selected table; without it DML silently
  misses the stream (the table has no ALL-type group in DBA_LOG_GROUPS). Newly created tables are
  the usual gap; once the group exists the same insert appears in the stream immediately.
- Tables must be selected explicitly; each instance allows at most 32 YStream services.
- The position is a five-part tuple (commitScn / instanceId / groupLsn / groupOffset /
  batchRowId). Jync's own stored position is the authority: the server checkpoint only reflects
  its last periodic flush and must not decide where to resume.
- Rows rolled back to a savepoint never appear in the stream (the server filters them while
  parsing redo; 23.4.7 was measured not to emit savepoint LCRs). A row carrying a chunked LOB
  cannot be assembled and parks the project: exclude that table or switch it to polling.
- The service captures only selected tables via `ADD_TABLES`; tables left in the service after
  unselection are filtered client-side, and their DML/CHUNK/DDL events neither block the project
  nor update activity/lag statistics.

## CDC positions, leases and multi

- Target process-level outages (Connection refused / Communications link failure) do NOT accrue APPLY_STRIKE_OUT: the consumer retries with capped backoff, the task shows 异常 with the last error, and it resumes on its own once the target is back. A handle the database or pool closed underneath Jync (No operations allowed after statement closed, wait_timeout, pool recycling) is treated the same way: reconnect and replay instead of parking on "statement closed". Deterministic write failures (deadlock, disk full, value rejected) still park after five consecutive strikes. Many tasks abnormal at once plus refused ⇒ check the target host first (OOM kill / restart / disk full / firewall).

- The flow is: record the position → chunked full-load baseline → long-running replay thread.
- Multiple instances use a database lease; after the lock holder dies, another node usually takes
  over within 60 seconds.
- An expired position (archives or binlog already purged) requires a new baseline.
- If a target table is dropped, Jync rebuilds and reloads only that table without moving the
  position; more than 3 consecutive repairs stop the consumer.
- A source DDL that leaves the target missing a column is trimmed in-stream and recorded as a todo;
  the task keeps running.
- Columns added after a capture instance was created are not in its `@captured_column_list`. When
  the change table lacks non-key columns, a single direct JDBC target applies UPDATE
  after-images as update-only statements touching just the captured columns, while DELETE and
  update-before images use primary keys; partial INSERTs and partial UPDATEs for fan-out, Redis
  projection, Kafka or RocketMQ targets (which require complete row events) are skipped and
  counted as missing-LOB skips, and Jync asks for the capture instance to be recreated plus a
  full sync to catch up; only a missing primary-key column parks
  with a schema-drift error. Missing values are never written as NULL.
- SQL Server change tables include a source table's computed columns but store NULL in every
  change row (persisted or not), so Jync drops them from the CDC binding instead of writing
  NULL over the target (the full load still reads them): a target computed column computes
  itself, while a plain target column keeps its baseline/previous value on UPDATE and is not
  populated by CDC INSERTs.
- `Error retrieving record: Can not read response from server ... before connection was unexpectedly lost` comes from Connector/J streaming a query result, not from binlog decoding. The source connection was killed/restarted, a proxy/network timeout fired, or the target was slow enough to exceed MySQL `net_write_timeout`. Check the MySQL error log/`Aborted_clients`, raise `net_write_timeout`/proxy idle timeouts, or reduce batch size/parallelism. Replacing the jar only triggers it when the old process was still querying. Both chunked and single-stream full loads retry on a fresh connection after a disconnect: a keyed chunk keeps its committed part, a keyless single stream restarts the table. Add a primary key or use a sliceable plan for a huge keyless table.
- Storage-only DDL (Oracle `SHRINK SPACE`/`MOVE`, `ALTER INDEX REBUILD/COALESCE`, MySQL `ENGINE=`/`ROW_FORMAT=`/`ANALYZE`/`OPTIMIZE`) does not change columns and is not filed as a todo or counted as skipped DDL; it is only debug-logged.
- A skipped DDL is recorded as a todo (Change log → execute DDL on target); with "Auto-add nullable CDC columns" enabled, a single-target project automatically applies ALTER statements containing only ADD COLUMN where every new column is nullable and has no key/unique/identity/generated/reference clause. Even on success the task stays pending for "replay missing rows"; a gap replay requires the
project to be stopped. A failure also returns to the todo. Fan-out stays manual. DROP TABLE / DROP VIEW
  is stored with `IF EXISTS`; Oracle/DM/YashanDB strip the clause and treat "object already gone"
  as done, so an already-dropped target table no longer leaves the todo red forever.

## CDC stalls and rebuilding the baseline

- Rebuild when the position has expired (logs archived or purged), the consumer has been parked by
  repeated failures, or a target table was lost or damaged. Read task state and CDC runtime state
  first, then run the prerequisite self-check to rule out connectivity and privileges.
- A rebuild stops the consumer, deletes the position, clears every table's progress and
  full-load checkpoints so it is treated as a first load again, lifts the error state, then
  restarts an enabled task with a full load. A disabled task is only reset; the next start runs
  the full load.
- The full load upserts by primary key: rows still present at the source are inserted or
  overwritten, and the target is not truncated by default. If the task explicitly enables
  "truncate target before initial load", the rebuild's first load will truncate it. Extra rows
  already on the target do not disappear because of a rebuild.
- To remove rows the source deleted while the stream was down, enable "sync deletes" before the
  rebuild; enabling it afterwards does not recover the missed deletes. It compares primary keys and
  only deletes, and under log CDC it runs once when the baseline load completes — later deletes are
  carried by the log stream itself. The table needs a primary key and must be within
  sync.full-compare-max-rows (default 20000). Above that, raise sync.delete-compare-max-rows to
  cover the row count (0 disables the paged comparison). A table whose primary key is rewritten by
  a column rule can only use the in-memory comparison.
- Still mismatched after a rebuild: report or summary tables produced outside Jync are never
  aligned by any baseline; also check target triggers, the delete-comparison ceiling and open
  source transactions.
- Multiple instances: run the rebuild on the node holding the consumer lease; other nodes refuse
  it by design. A full load of a large table is heavy, so avoid peak hours.

## External baseline adoption (skip the first full load)

- The entry lives on the project detail page and is admin-only. The task must be stopped, a single database target, and log CDC. Redis cache targets and one-source-many-target projects are not supported. The assistant can explain it but cannot execute it.
- **What the position is**: a point in the source's change stream (for MySQL, a binlog file name plus a byte offset) meaning "the target already contains every change up to here". Jync copies no rows and, after the task starts, replays only changes after that point; rows before it must already be in the target from your own dump/backup tool. It is not a row count, not a target-side position, and table progress is not backfilled.
- **Prerequisite**: take a consistent dump and record the source position at the same instant. Typical ways: `mysqldump --single-transaction --source-data=2` (older versions `--master-data=2`) writes the `CHANGE REPLICATION SOURCE` / `CHANGE MASTER` FILE/POS/GTID into the dump header; Percona XtraBackup records them in `xtrabackup_binlog_info`; or `FLUSH TABLES WITH READ LOCK` → `SHOW MASTER STATUS` → dump → `UNLOCK TABLES`. The target and the position must come from the same dump.
- **MySQL example**: file `mysql-bin.000123` (the File name from `SHOW BINARY LOGS`, not a path); position `4` (digits only, 4..the file's byte size; use 4 when the exact point is unknown; a position equal to the file size means the end of that file, so later events are in the next file and Jync continues there); GTID is optional, e.g. `3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100`. Jync checks the GTID is a subset of the source's `@@GLOBAL.gtid_executed` and covers `@@GLOBAL.gtid_purged` (otherwise the dump predates local binlog retention and the stream would fail with PURGED immediately); the file and position are still validated when GTID is supplied.
- If the exact point is unknown: pick a file you are sure is **older than the dump** and still listed by `SHOW BINARY LOGS`, and enter position `4` (the file start). Some changes already in the dump are replayed; primary-key upserts absorb them. Never pick a point later than the dump.
- **Common MySQL mistakes**: using `SHOW MASTER STATUS` after the dump (misses changes made during the dump); entering a row count, file size, or event number as the position; mixing a file and a position from different queries; using a binlog file that the source already purged (reported as file missing); using a GTID from a different instant than the file/position. On RDS/Aurora, OSS log-backup retention (for example 7 days) is not local binlog retention: local retention can default to only 3 hours or 60 files and must be raised separately; if a full baseline outlasts local retention, it fails with PURGED before being marked complete.
- PostgreSQL / Kingbase: use `SELECT pg_current_wal_lsn();` (for example `0/16B6C50`) or the slot's `confirmed_flush_lsn`. The project slot must exist before the dump (Kingbase uses the same PG slot model with test_decoding or syslogical_output); the value cannot be earlier than `restart_lsn` / `confirmed_flush_lsn` or later than the current WAL position, otherwise the dump and slot leave a gap or adoption is rejected.
- SQL Server: use `SELECT CONVERT(varchar(32), sys.fn_cdc_get_max_lsn(), 1)` (0x prefix, 22 characters). The selected tables must already have CDC capture instances created at or before the dump position (an instance created later would leave changes between the dump and its creation uncaptured and is rejected), and the LSN cannot be later than the source's current maximum CDC LSN or earlier than the capture instance's `fn_cdc_get_min_lsn()` (CDC cleanup has purged that range; adoption is rejected with a hint to raise cdc.cleanup retention or rebuild the baseline).
- Oracle / Dameng: use an SCN (Oracle `SELECT CURRENT_SCN FROM V$DATABASE`; on Dameng use `SELECT MAX(FILE_LSN) FROM V$RLOG`, which shares the LSN space with archive `NEXT_CHANGE#`). It cannot be earlier than the oldest redo still mineable, nor later than the current SCN (on Dameng the upper bound is the larger of the archive high-water and the online redo `V$RLOG.FILE_LSN`).
- Yashan: use the existing unique YStream service's `RESTART_POSITION`; it must match exactly.
- Adoption clears the old position, old full-load checkpoints and the ERROR hat; a validation or cleanup failure never marks the baseline done. Tables covered by the external baseline show `COMPLETED` with `externalBaseline=true` and no cumulative rows or `fullLoadPercent` in `project_table_status`; they are not `NOT_STARTED` and are not "never synced". A legacy all-tables config gets its table list from the external scope. Use Rebuild baseline to reload. Confirm the target matches the position first: Jync performs no full-load verification.

## When data stops arriving

When the source has new or changed rows and the target shows nothing, split the question by task
type — the three kinds fail for different reasons.

- Real-time sync asks two things: did Jync see a change, and did it write one? If both the newest
  change and the newest successful write are stale, the cause is on the read side (task not running,
  CDC stalled, polling never triggered, a prerequisite on the position or timestamp column unmet).
  If changes are seen but the newest write failed, the cause is on the write side — read the failing
  side and error summary in the failure list. With CDC, also check whether the consumer is on this
  node and whether the position has expired; with polling, check that the cursor column actually
  changes at the source (an update that leaves the cursor column untouched is invisible to polling).
- ETL: confirm the task is enabled, its cron is valid and it is not running, then read the latest
  result line and the consecutive-failure count. Repeated successful runs that write 0 rows mean the
  run is healthy and the extraction window or resume watermark has no new data (the source really
  has none, or the range condition conflicts with the checkpoint) — not a sync fault. For a batch
  member, also check the batch itself: enabled, valid cron, at least one table. The batch records
  its own last result and each member has one too; one failed or skipped member means the batch run
  was not a clean success.
- Dedicated migration: check whether the newest run is still RUNNING and whether the current index
  and written-document count are growing; INTERRUPTED means the process restarted mid-run; when
  failed indices are above zero, quote the summary in the run message.
- Ask the same question in the floating assistant and it gathers the evidence in one call —
  diagnose_project, diagnose_etl_task or diagnose_migration, by task type — then answers with a
  conclusion, recommendations and executable items. Start, stop, run-now and rebuild actions are
  confirmation cards and take effect only after Confirm. Each tool line goes through queued,
  running, done or failed; the self-check and row comparison, which open the source database,
  are not evidence until they finish.
- None of the three kinds sends the process log file to the AI; diagnosis uses task state, run
  history and product metadata only.

## ETL tasks and variables

ETL runs the customer's own SELECT and copies the rows; write modes are overwrite, append, range
overwrite and upsert by key. Built-in variables include `${date}`, `${datetime}`, `${yesterday}`,
`${yesterdayStart}`, `${todayStart}`, `${tomorrowStart}`, `${weekStart}` (Monday), `${nextWeekStart}`,
`${hourStart}`, `${nextHourStart}`, `${month}`, `${monthStart}`, `${nextMonthStart}`, `${lastMonth}`,
`${lastMonthStart}`, `${year}`, `${yearStart}`, `${nextYearStart}`, `${lastYear}`, `${lastYearStart}`,
`${taskName}`, `${targetTable}`, `${runIndex}`, `${lastSuccessStart}`, `${lastSuccessDate}`,
`${epochMillis}` and `${epochSeconds}`; custom `name=value` variables can be added per task. Unknown
variables are rejected on save, precheck and run; a same-named custom variable (case-sensitive) overrides
the built-in.

`${runIndex}` is the number of successful runs of the task: 0 on the first run, +1 per success,
unchanged by a failure (a retry reads the same value), and back to 0 after the extraction SQL or its
variables change. It suits a window that advances by run, e.g. `WHERE slot = ${runIndex}`.

- "Looks like the same database": one connection row cannot be source and target (refused at save). Two rows pointing at one database, at different schemas, or at same-named tables in two instances are all allowed — cleaning an old table into a new one only needs the source query to stay away from the target table. Only "confidently the same database AND the query reads the table it writes" is refused (error.etl.same.table). Batches copy table-to-table under the same name, so they keep the strict endpoint refusal. When an Oracle account cannot read V$DATABASE the physical identity is treated as unknown instead of falling back to comparable fields, so same-image containers are no longer mistaken for one database.
## ETL run modes and resume

- Write modes: overwrite (clear and rewrite), append, range overwrite (delete by a range
  condition, then write), and upsert by key (update rows matching upsert_key_columns, insert the
  rest).
- A checkpoint is written after the load; a rerun resumes from it. Editing the SQL, variables or
  target table clears the checkpoint.
- A running task cannot be edited; precheck validates the SQL shape, target table and columns, and
  variable references.
- An execution lease prevents the same ETL task from running twice concurrently.

## ETL run state, cancellation and monitoring

- Schedule and status are different columns: the schedule shows the cron (manual when empty); the
  status shows whether an execution is running right now, otherwise enabled/disabled/idle. A
  manual task can still be run now; it shows running while that one-off execution is in flight,
  which does not mean its schedule changed.
- "Running" can mean: executing on this node, queued behind other work, or executing on another
  cluster node (judged by the shared progress row, heartbeat within 30 minutes). Do not infer
  which from the list alone.
- Cancellation is available from the list and the detail pages. A queued run can also be
  cancelled; it is recorded as CANCELED and no connection or pre-SQL is opened. Clicking cancel
  after the run already finished only reports "the run has already finished" - not a fault.
- The detail page's last-run card shows start/finish times, duration, rows read/written, rows per
  second and the trigger badge (manual/scheduled); a failure keeps the error detail.
- A "skipped column" badge is not a failure: when the target table exists, Jync writes only the
  columns present in both the extraction result and the target (case-insensitive). Result columns
  missing from the target are ignored and listed. Add the column to the target and rerun if those
  values are needed; a table created by the run uses the result columns and reports none.
- The trend card switches between the last 20 runs / 7 / 30 / 90 days and charts duration
  (seconds) and throughput (rows/s) with max ticks and start/end times.
- The history table shows only the newest 5 runs; "View full history" opens Logs -> Change log ->
  ETL task runs with the task filter applied, and the action at the end of a row opens its
  single-run detail.
- The ETL list separates Tasks and Batches into tabs, 10 rows per page, with a name search and a status filter (running / enabled / disabled / manual); batches start collapsed, only one expands at a time, and an expanded batch's members can be filtered/sorted by name or target table and page separately past 10.
- Common questions: why a manual task shows running (it is executing, queued, or running on
  another node - the schedule did not change); why cancel says the run already finished (it
  completed before the click); what a skipped column means (the target lacks that column, its
  values were not written, the run itself succeeded); why a batch did not run (check enabled,
  cron, member count and the latest run with etl_batch_status).
- The task detail's right column carries a "last 24 hours" card (runs, successes, rows written)
  above the last-run card; a batch detail page shows the batch's 24-hour runs, successes and rows.
  Cross-task live state is on the ETL list (auto-refreshed), and history is in the change log.

## Change-log views for ETL and dedicated migration

Logs -> Change log has tabs for realtime sync, ETL and dedicated migration; ETL has "ETL task
runs" and "ETL batch runs" sub-tabs.

- Paging: all three views default to 20 rows per page with a size selector and page jump; filters
  are kept across pages, and switching tabs starts again at page one.
- Delete by date (administrators only): available on all three tabs and scoped by the current
  filter. The rule matches realtime sync: the cutoff is yesterday or earlier, records on or before
  that day are removed, today's records always survive, and there is no clear-all.
- ETL task runs deletes etl_run history; ETL batch runs deletes etl_batch_run summaries and does
  not remove the members' task-run rows shown in the task tab, so purge those separately when
  needed.
- Dedicated migration deletes migration_run and its migration_run_index evidence; a run still in
  RUNNING is kept until it finishes.
- Every purge writes an audit entry (actor, count, cutoff and which tab was cleared).
- A purge only changes displayed history: task configuration, checkpoints and target data are
  untouched. The trend and the last-run card recompute from the remaining history.

## ETL batches

Tables with the same source and target can form a batch: one schedule and one source/target pair
per batch, members run one after another, and members have no schedule of their own. The edit page
shows each table's write mode and last result.

- Creating a batch: pick the tables and the write mode for all generated tasks (overwrite by
  default); each table gets a `select *` task that can be edited per member. With upsert, the key
  columns may be left empty to use each table's source primary key (composite keys supported);
  tables without a primary key are refused as a whole and listed. Range overwrite is not offered
  here or in a bulk change — its condition is per table.
- A member can be edited per table (extraction SQL, write mode, range condition, key columns,
  pre/post SQL); its source/target stay the batch's pair and cannot be changed on the member.
- Editing a batch: name, description, cron and query timeout can change; the timeout applies only
  to members created afterwards (existing members keep their own), and the source/target pair is
  fixed once the batch exists.
- Bulk write-mode change: applies one mode (overwrite / append / upsert) to every member. With
  upsert, the key columns may again be left empty to use each table's primary key; tables without a
  primary key are refused and listed (unlike adding a table). Changing the mode or key columns
  clears that table's checkpoint and resets its run counter, exactly like editing the task's
  extraction.
- Adding tables: two members cannot write the same target table. A new member inherits the mode
  every existing member agrees on (mixed batches and all-range-overwrite batches keep overwrite);
  with upsert, a shared key list carries over, otherwise each new table's primary key is used.
  A new table without a primary key joins as overwrite and is named in the message instead of
  refusing the whole selection.
- Cloning a batch copies the settings and every table task, optionally onto another source/target
  (typically another environment); the copy starts disabled, has no checkpoints or last-run state,
  and is meant to be reviewed before enabling.
- Enabling a batch needs a cron expression and at least one table; removing the last table disables
  the schedule automatically. While the batch or one of its members is running, the mode cannot be
  changed in bulk and members cannot be removed; tables added meanwhile join the next run.
- Run the whole batch from the list's run-now, or one member from the member list; the same table
  never runs twice concurrently. Deleting a batch deletes its members and checkpoints, and is
  refused while running.
- Choosing a write mode when creating, bulk changes, cloning and adding tables are page actions;
  the assistant has no tool for them and only explains where to click.

## ETL caveats

- The customer's SELECT defines the target columns for a newly created table. For an existing target, Jync writes the intersection of result and target columns and warns about missing ones. Identity / GENERATED ALWAYS / computed columns are not written explicitly; using one as an UPSERT key fails.
- Overwrite commits the write-mode DELETE in the same transaction as the first batch, so a failed first batch rolls it back; an empty extraction commits the DELETE and empties the target. Append resumes from its resume key.
- Range overwrite deletes by range_condition; a resumed run skips the delete, a finished run
  clears the checkpoint.
- UPSERT updates rows matching upsert_key_columns; it replays every row, ignoring checkpoints.
- Editing the SQL, variables, target table, range condition, resume key or upsert keys clears
  it.
- A native MongoDB resume key must not mix BSON types or be all null.
- preSql runs after target creation and before the write-mode DELETE/extraction, committed immediately; it is skipped when resuming. APPEND keeps its checkpoint after success, so preSql normally runs only on the first run; OVERWRITE clears the checkpoint each run, so preSql runs every time. postSql runs after the load.
- Source and target must not be the same physical database; two connection rows with the same type/host/port/database/schema are refused (different schemas on one server are allowed).
- Target schema/table names are quoted by target dialect: backticks for MySQL, double quotes for PostgreSQL/Oracle/DM, brackets for SQL Server; Oracle family folds to upper case, PostgreSQL preserves the configured case.
- A native MongoDB source infers target columns from a sample; a later unseen field aborts the run instead of being dropped. Oracle precheck ORA-00942 is only a warning: it can mean missing or invisible to the account.

## ETL publishing to Kafka

- An ETL task or batch can publish its extraction rows to a Kafka target: choose KAFKA as the
  target kind on a new task. A Kafka batch supports only upsert members; each member can still
  edit its extraction SQL.
- Only append and upsert are accepted; both emit keyed `op=UPSERT` events. Key columns are
  required and must appear in the query result. Overwrite/range overwrite, pre/post SQL, resume
  keys and range conditions are rejected: Kafka has no target table to delete and no consumer
  position to persist.
- The task's "event table" feeds the `jync-table` header and the `{table}` placeholder of the
  target's topic template; the concrete topic comes from the template, batch id / task id and
  source schema. Headers also carry `jync-etl-task`.
- Precheck probes the source query, key columns, topic-template resolution and the broker.
  Delivery is at-least-once: a rerun after a failure republishes rows, so consumers key on the
  record key.
- Deleting a Kafka target still referenced by an ETL task or batch is refused; remove or stop
  those references first.

## Schema sync

Schema sync compares tables, indexes, views and routines, then shows the generated DDL for review
before applying. Cross-database runs map types, functions and identifier quoting by dialect family.

## Dedicated migration overview

Dedicated migration does not use JDBC and is independent of real-time sync and ETL; it does not
consume the JDBC pool.
- Three chains: Elasticsearch / OpenSearch → Easysearch; MongoDB → MongoDB; MongoDB → KingbaseES.
- It copies the whole index or collection as of the run, not continuously; rerunning OVERWRITE
  makes the target converge.
- It supports manual or cron runs, cancellation, and keeps the last 50 run records.
- On multi-instance deployments the run slot uses the shared database lease
  (`migration:<task id>`, the same lease table ETL uses), so two nodes never run one task at the
  same time; the cancellation token is node-local — cancelling from another instance cannot
  stop a run already executing elsewhere.

## Creating a dedicated migration

1. Sync tasks → Dedicated migration → Manage connections: for ES/OpenSearch/Easysearch enter the
   base URL and Basic or API Key auth; for MongoDB enter the connection string and database name.
2. Create a migration task, choose the type, and select indexes or collections (glob patterns are
   supported; system indexes are excluded by default).
3. Target naming: same as source, add a prefix, or add a suffix. Write mode: overwrite, append, or
   fail if it exists.
4. Run Precheck first, then save, then Run now or enable a cron schedule.

## Dedicated migration precheck and runs

- Precheck verifies source and target reachability and version compatibility, _source availability,
  mapping compatibility and existing target objects.
- A pattern that matches no index is a failure, never a 0/0 success.
- ES migration copies settings (cleaned), mappings and aliases, and writes documents by _id /
  _routing with _bulk.
- MongoDB → KingbaseES samples documents to infer columns and create tables; missing columns, type
  mismatches and a missing unique index on _id are reported by precheck.
- A RUNNING record left by a process restart is marked INTERRUPTED.

## Dedicated migration caveats

- A run is a snapshot, not a feed; rerun for later changes.
- At most 200 indices/collections per task; a glob matching nothing fails.
- ES → Easysearch copies cleaned settings, mappings and aliases; _source-disabled indices
  fail precheck. Batches: 1000 docs / 10MB.
- MongoDB → MongoDB: 1000-doc / 8MB batches; options, indexes and documents toggle separately.
- MongoDB → KingbaseES infers columns from 200 sampled docs, stores nested objects as JSON
  text, keys on _id; precheck reports missing columns and type mismatches.
- A RUNNING record left by a restart is INTERRUPTED and must be rerun.

## Redis cache target

- Choose REDIS as the project's target kind; Redis is a standalone target (standalone or Cluster,
  no Sentinel) and is not a DatabaseType.
- Only log CDC is supported; POLLING and FULL_COMPARE are rejected on save.
- Projection is configured per project: keyPrefix (default jync:<projectId>:), valueFormat (JSON or
  HASH), ttlSeconds, excludedColumns, maxValueBytes and maxCommandsPerTransaction.
- Semantics are baseline + replay + prefix sweep rebuild; oversized rows are skipped and counted,
  never truncated and never stopping the task.

## Kafka business sink

- Choose KAFKA as the target kind for a business sink (CDC and ETL can both publish); a Kafka
  *source* is a separate project shape, and neither is Jync's internal event queue. Only log CDC is supported (MySQL binlog, PostgreSQL logical
  decoding, Oracle/Dameng LogMiner, SQL Server CDC, YashanDB YStream); polling/full-compare,
  Redis cache targets and dedicated migrations do not apply.
- Each target configures: bootstrap servers, a topic template (one topic or `{table}` /
  `{schema}` / `{projectId}`), the record key (schema + table + primary key, or primary key
  only, which requires a `{table}` per-table topic; tombstones require the table-aware key and
  cannot use PK-only), delete format (JSON or tombstone), the initial-snapshot switch,
  compression / linger / max request, and SASL/SSL (PLAIN, SCRAM-SHA-256/512, optional custom
  truststore/keystore; passwords are stored encrypted).
- Events are UTF-8 JSON: the key is `{"schema","table","pk"}` or `{"pk":...}`; the value has
  `event=jync.change`, `op` = `SNAPSHOT` / `UPSERT` / `DELETE`, plus `pk`, `after` and `at`;
  headers carry `jync-op`, `jync-schema`, `jync-table` and `jync-project`. Delivery is
  **at-least-once**; consumers must be idempotent on `(table, pk)`. Kafka transactions are not
  used and exactly-once is not promised.
- Initial snapshot: with "skip full load" off, the first start publishes existing rows as
  `SNAPSHOT` and then streams later changes; with it on, only changes after start are sent.
  Rebuilding the baseline republishes the snapshot. With tombstones enabled a DELETE has a
  `null` value so a compacted topic removes the key; JSON mode sends a normal DELETE event.
- Fan-out: Kafka or RocketMQ can be checked as an **additional business sink** on a
  JDBC-primary project; the primary target must still be a JDBC database, and an MQ target
  cannot be the fan-out primary. Each MQ target has its own worker, position and backlog.
  Editing a Kafka target's broker / topic / key mode / snapshot switch requires stopping the
  project; the next start re-baselines and clears stale transport events.
- Limits: Jync does not create business topics (create them first when broker auto-create is
  off); keyless tables are skipped by the baseline; no Schema Registry / Avro / Protobuf
  integration; Kafka is not a source; the internal fan-out transport (local queue or Redis
  Stream) and the Kafka business sink are separate layers.
- On the project detail page the message-queue target card's "sent / consumer" rows refresh
  every 5 seconds through the lightweight `/projects/<id>/mq-card` fragment endpoint, just like
  the CDC card; the health badge stays a once-per-page-load probe (server-cached for 60 s).
- Troubleshooting: the target list's status dot probes the broker and, for a literal topic,
  checks that the topic exists; templates with placeholders probe only the broker. With broker
  auto-create enabled, a literal topic can report `Topic not found` until the first event. The
  project's "source CDC connection" means the source consumer is connected, not that Kafka is
  reachable; Kafka health is shown separately. Check broker reachability, SASL/SSL settings,
  topic permissions and `message.max.bytes` first.

## Kafka source (Kafka -> database/Redis)

- Choose Kafka as the project source type, then pick a Kafka source row (it reuses the Kafka
  target's broker and SASL/SSL settings). The target must be a database or Redis; Kafka -> Kafka
  is refused to avoid a replay loop.
- Source settings live on the project page: the topic must be a literal name (no placeholders);
  an empty consumer group defaults to `jync-project-<id>`; the initial offset applies only when
  the group has no committed offset (earliest/latest). An empty table selection accepts every
  table in the topic; a non-empty one filters by the event's `table` field.
- The event contract is Jync's JSON: `op` is UPSERT / SNAPSHOT / DELETE, `table` names the table,
  `pk` is the key object and `after` is the full row. A tombstone (null value) needs `table` and
  `pk` in its key, so the record key cannot use the PK-only mode.
- For a database target, an existing table supplies its columns and primary key. A missing table
  is created from the first event (integral JSON numbers -> BIGINT, fractional numbers ->
  DECIMAL, boolean -> BOOLEAN, strings -> VARCHAR(4000), textual keys capped at 255 so every
  target can index them; key from `pk`). Jync publishes DECIMAL as a JSON number, so an
  auto-created table keeps a numeric type; temporal/binary values are still JSON strings and
  become text unless the table is pre-created. Later events must carry the full `after` image;
  a missing column fails and retries instead of writing NULL.
- The consumer group is the position: offsets are committed only after the target transaction
  committed. A crash replays that poll; target upserts/deletes are idempotent, so delivery is
  at-least-once. Per-partition committed offsets are shown on the project page.
- Poison record: after 3 consecutive decode failures at the same record, Jync logs an ERROR and
  skips it so one bad event cannot stall every later offset; the skipped record is not written
  to the target and must be replayed or fixed at the source. Deterministic failures after
  decoding (missing target column, unbuildable key) follow the same three-attempt skip, so
  they cannot stall the batch forever.
- The same table name from two schemas on one topic fails with
  `error.project.kafkaSource.schemaConflict` and is skipped: bindings are keyed by table name,
  so merging schemas would let a DELETE remove the other schema's row. Split the topic by schema
  or filter tables.
- In a cluster, a lease lets one node consume the project while the consumer group still assigns
  partitions. Precheck checks the broker, topic partitions, a sampled event and the target.
- Changing the target while stopped tries to clear this group's offsets for the topic so the new
  target replays from the configured initial offset; if the broker refuses, reset the group
  manually before starting.
- A Kafka source is continuous: no cron, no "sync now", and no page-level reset; reset the
  consumer group offsets in Kafka instead.
- This is still not Jync's internal event transport: it replays business topics into a
  database/cache, unrelated to the sync task's internal queue or Redis Stream.

## RocketMQ target and source

- The MQ target form has a type selector: Kafka or RocketMQ. RocketMQ needs NameServer, topic
  template, producer group, namespace, AccessKey/SecretKey and optional tags. CDC target transactions send asynchronously (commit waits for every callback) and pick the
  queue by message-key hash, so one row's events stay in one queue in order (no global order
  for concurrent consumers, same contract as Kafka's key partitioning); ETL writes remain one
  synchronous send per row. DELETE is always JSON (no tombstone or
  compacted-topic semantics), and message size is bounded by the broker. The target topic may be created up front, or the broker's autoCreateTopicEnable creates it
  on the first send. A broker that has just started may not have registered its route yet;
  the first send then reports `No route info of this topic` and the transaction is replayed
  at-least-once, succeeding on the next round. mqadmin updateTopic also works for pre-creating
  the topic while troubleshooting.
- A RocketMQ source needs NameServer, topic, consumer group, tags and initial offset. The broker
  commits the consumer-group offset only after the target transaction, so delivery remains
  at-least-once. Precheck checks the NameServer, topic and target. A malformed message is
  skipped with an ERROR after its third delivery; target failures retry up to 1000 times, after
  which the broker moves the message to the DLQ for manual handling.
- One broker + topic + consumer group may belong to one project only; after changing the target,
  reset the RocketMQ group offsets as prompted. Kafka and RocketMQ targets can both be additional fan-out sinks (RocketMQ sends
  DELETE as JSON); a RocketMQ source cannot fan out.

## Multi-hop relay (middle database / jump host / message queue)

- Two cross-network relay shapes: (1) **middle-database relay** - put an intermediate database on a jump host both sites can reach (a temporary instance is enough); the source-side project writes it as a JDBC target and the destination-side project reads it as a source (CDC can even run against it). The middle database is the only meeting point; the two hop instances never connect to each other. (2) **message-queue relay** - put the broker in a zone both sites reach; the source side publishes row events (UPSERT / DELETE / SNAPSHOT, initial snapshot included) to Kafka / RocketMQ and the destination side consumes them as an MQ source into a database or Redis; the second hop auto-creates tables from the first event (pre-create the table when native time / binary types matter), at-least-once.
- Tiered deployment is middle-database relay with more hops: every tier is an independent project and the middle database is the upper tier's target and the lower tier's source; each extra hop adds one level of end-to-end latency; HTTPS serves each node's management UI only - Jync nodes never exchange data directly.
- The spool-disk / Redis relay inside fan-out is **intra-instance** buffering (source-side reading decoupled from target-side writing), not a cross-network relay; a slow target accumulates and replays on its own without stalling the source or the other targets.
- Relay trade-offs (unchanged updates propagate linearly hop by hop, different `sync.cdc.server-id-offset` values when two hops share one MySQL instance, MQ relay carries row events only - no indexes / views / procedures) are documented in the bundled `docs/known-limitations.md` section 22.

## ETL workflows (DAG orchestration)

- ETL tasks -> Workflows composes existing standalone tasks and built-in condition/script/API/notify
  nodes into a DAG: an edge means the successor starts after the predecessor succeeded;
  independent branches run in parallel (bounded by the global two-thread ETL pool). The editor is
  a drag canvas (task palette plus a built-in-node palette on the left, output-port to input-port
  connections, wheel zoom; selecting a built-in node opens Node settings for its expression,
  script connection/SQL, or message); saving posts the whole graph as JSON.
- Edges carry an outcome gate: Success (default; runs only after the source succeeded), Failure
  (runs after the source failed, for notification/cleanup/compensation) and Always (runs after
  success, failure or a blocked source). Pick the type above the canvas before drawing; select
  an existing edge and click a type to change it (failure edges are red dashed, always edges
  grey dotted).
- The monitor shows per-node badges Waiting / Running / Succeeded / Failed / Blocked / Skipped,
  refreshed every 5 s; failed rows carry the reason and link to the task run. A node is
  evaluated once every predecessor is terminal and runs only when every incoming gate matches;
  otherwise it is marked Blocked while unrelated branches still run.
- Workflow save/delete/manual-run/cancel/import are written to the admin audit trail (the detail
  records the node-kind counts, never script SQL or webhook material); JSON export requires a
  writer and, like the editor, a workflow the caller may edit — another owner's script SQL cannot
  be fetched by guessing an id. A SCRIPT node re-checks on every run that the workflow owner may
  still edit its connection, so ownership drift (transfer, role change, deleted user) fails the
  node with a clear reason instead of running SQL on a foreign connection; scheduled fires are
  covered too.
- A SCRIPT node defaults to a 300-second statement timeout
  (`sync.etl.script-timeout-seconds`; 0 leaves it to the driver), and cancelling the workflow calls `Statement.cancel()` on the live statement (the owner
  coordinator notices the shared cancel marker within about a second even when the click
  landed on another instance); a NOTIFY node has a 3-second HTTP timeout.
- CDC prerequisite drift (CDC_PREREQ_DRIFT): every sync.cdc.prereq-drift-ms (default 10 min, 0 off) each running CDC project's source is re-probed with the same readiness checks as the connection page ; the live-stream proof (BINLOG_EVENT_READABLE) still runs as a capability check but never counts as drift; any prerequisite that turned failing raises an alert naming the checks. A probe that throws is not drift; reachability stays with the unhealthy-connection alert.
- Resume: a failed or canceled run can be continued from the run history ("resume from here"): a new manual run reuses the succeeded nodes' original results (their tasks are not re-executed) and re-runs the rest over the same graph; it shares the ordinary run lease, so still one run per workflow. Like retries, the re-run part may double-write APPEND tasks and non-idempotent scripts.
- API / HTTP request node: calls a business HTTP API (POST/PUT/PATCH/DELETE/GET), with `${workflow}`/`${run}`/`${status}` in URL, headers and body; headers are encrypted and never displayed, 2xx succeeds, URL/private-address policy applies, redirects are not followed, default 30 s timeout (`sync.etl.http-timeout-seconds`). Administrators can globally disable "API / HTTP request nodes" and "SQL / write-back nodes" under Settings -> System settings -> ETL workflow (both default on); when off, nodes are hidden from the palette, saving/JSON import/config-package import is rejected, and existing nodes fail clearly instead of being skipped.
- Built-in nodes: a **condition** evaluates "metric operator number" atoms over its direct
  predecessors (rowsRead / rowsWritten / durationMs / nodesSucceeded / nodesFailed /
  nodesTotal, summed), combinable with AND / OR (&& / ||; AND binds tighter, no parentheses),
  taking the Success edge when true and the Failure edge when false (status "Condition
  false", which does not fail the run); an invalid expression fails the node. A **set-variable**
  node expands a template (`${workflow}`, `${run}`, `${status}`, `${var.name}` and friends)
  into a downstream variable without touching a database or the network; a **query** node runs
  a read-only SELECT/WITH and exposes its first row's columns as variables; a **wait-until**
  node polls such a query until its condition holds or times out (transient
  connection/deadlock errors on one poll keep retrying until the deadline, other errors fail
  immediately); a **wait** node delays without holding an ETL worker. A **script**
  runs one SQL statement on the chosen connection and commits (300-second default statement
  timeout; cancelling the workflow interrupts it); the monitor then shows the affected-row
  count and elapsed time on the succeeded node. A **notify** posts to the webhook configured
  under Settings -> Alerts (supports ${workflow}, ${run} and ${status}), or to a per-node
  custom webhook - stored encrypted, never shown again, not carried by JSON export or config
  packages, posted as the generic JSON envelope and validated exactly like the alert webhook
  (including allow-private); a missing channel or rejected delivery fails the node. The
  editor toolbar has Auto layout (dependency-layered re-arrangement) and Duplicate (built-in
  nodes only; a task cannot appear twice in one workflow, and the copy does not carry a
  custom webhook).
- The coordinator holds a metadata-store lease. If another node takes it over (for example a
  metadata outage longer than the TTL), the coordinator cancels running tasks, skips waiting
  nodes and marks the run failed, so two DAGs never write the same targets. A node entering
  drain does not fail in-flight DAG nodes as busy; the started run finishes. Submissions are
  capped; a saturated ETL queue waits and retries, and only after about 60 s marks the
  unstarted nodes failed (the run is never reported SUCCESS).
- One run per workflow at a time. A cancel request is written to the metadata store
  (`etl_workflow_run.cancel_requested_at`) and read by the coordinator every round, so a click on
  any node stops it: waiting nodes are skipped and running tasks go through the task cancel path.
  A node already queued on the executor re-checks the cancel marker and the workflow lease
  before it starts its ETL task, so neither a cancel nor a takeover lets it run afterwards.
  Runs left RUNNING by a crash are swept every minute (older RUNNING rows of the same workflow,
  created after lease expiry, are closed too). Batch members cannot be nodes - a batch owns sequential execution, shared connections and
  its own schedule, so it is not a DAG node (split the tables into standalone tasks to orchestrate
  them); a task appears at most once per workflow. The trend card switches between last 20 / 7 / 30 / 90 days; long windows bucket into 6-hour
  or daily averages so a frequent scheduler still covers the whole window. The detail page's
  "Execution flow" card always
  shows the DAG: grey "Not run" nodes without a run, colored borders once a run is selected. Deleting a task still referenced by a workflow is refused; remove the
  node from the workflow first. Task, script, query, HTTP and notify nodes can retry a failed attempt 0–10
  times (`sync.etl.workflow-retry-delay-ms`, default 1 s); conditions, set-variable and wait
  nodes are not retried. Success
  continues, exhaustion fails the node and blocks its downstream. A retry reruns the whole
  action: UPSERT and idempotent scripts are safe, while APPEND-style writes or non-idempotent
  scripts may duplicate work.
- A failed or canceled run can be resumed from the run history ("Resume from here"): nodes that
  succeeded in that run reuse their results (task nodes do not re-execute; the node detail records
  which run's result was reused) while every other node reruns per the graph, with conditions
  re-evaluated against the new round's predecessors. Resuming creates a new manual run under the
  same workflow lease, so there is still one run at a time. As with retries, the rerun part may
  duplicate APPEND-style writes or non-idempotent scripts; reused nodes never write twice.
- Workflows export/import as JSON: TASK nodes reference tasks by name (a missing task is an
  error, and several same-named standalone tasks the actor may reference make the import fail
  as ambiguous rather than picking one; batch members are ignored for this check), while
  built-in nodes carry `kind` plus their own fields (conditionExpr, scriptConnectionId +
  scriptSql, or notifyMessage); an enabled cron schedules runs and manual runs are always
  available.
- A task that is a workflow node can always be disabled, which is how the interleaved standalone
  cron is stopped; enabling it is refused until the editor clears its own schedule or the node
  is removed.
- A workflow does not take over a member task's own cron: a task with an enabled schedule keeps
  firing on it, interleaving with workflow runs and sharing the same resume watermark. The editor
  badges such tasks ("own schedule"), warns on save, and offers "clear member cron on save" to hand
  scheduling to the workflow (clears the member crons and marks the tasks disabled; workflow node execution does not depend on that flag).

## Same-family type fidelity (auto-created targets)

- Same-family new tables copy the source declaration where the target supports it:
  - MySQL: `COLUMN_TYPE` keeps ENUM/SET, BIT width, unsigned, spatial types and time precision.
  - SQL Server: MONEY, the DATETIME family, and lengthed char/binary types.
  - PostgreSQL: uuid, interval, network types, xml/json, common arrays, text, unconstrained numeric, money, varbit and time precision; a timetz offset is written back as-is.
  - Oracle: NUMBER precision, NCHAR/NVARCHAR2, TIMESTAMP precision, XMLTYPE and float types.
  - DB2: fractional-second precision for TIMESTAMP/TIME and DECFLOAT.
  - Oracle -> DM: DATE becomes TIMESTAMP so the time of day survives.
- DM/Yashan targets use their own names (TINYINT/INT/BIGINT, VARCHAR, DECIMAL, CLOB/BLOB). Same-family keeps a native VARCHAR(n)'s length and CHAR/BYTE semantics; DM-to-DM also preserves native BIT, TIME and NVARCHAR(n). Only cross-family or past 1000 characters becomes CLOB. DM CHAR/NCHAR and bare VARCHAR(n) count bytes (even CHAR(10 CHAR) is treated as 10 bytes), so non-DM CHAR/NCHAR lands as VARCHAR(n CHAR)/NVARCHAR(n); existing target columns are not altered automatically. DM integer primary keys use AUTO_INCREMENT; Yashan keeps sequence+trigger.
- Yashan -> Yashan keeps NUMBER/DATE/FLOAT/TIMESTAMP/floats. NCHAR, NVARCHAR2 and XMLTYPE fall back to CHAR/VARCHAR text because real-instance binds failed.
- Types with no target equivalent land portably: user-defined enums/extension types, special PG arrays, Oracle INTERVAL/ROWID/LONG, SQL Server XML/SQL_VARIANT/ROWVERSION.
- Preservation is decided by "same dialect family"; it applies to new tables/columns only, never alters existing target columns.
- When a user asks "why is the target type different", use these intentional conversions:
  - MySQL TIMESTAMP -> DATETIME(p): avoids reinterpreting the wall clock in the target session zone.
  - PG fixed bit(n) -> BOOLEAN/integer: PG cannot assign integer/boolean to bit, so keeping bit(n) failed every write; the numeric value is unchanged. varbit is still preserved.
  - Oracle DATE -> DM TIMESTAMP: DM DATE has no time of day.
  - Width/precision is clamped to the target ceiling (DB2 31 digits, MySQL time 6); Oracle VARCHAR2 gains CHAR semantics so CJK text counts by characters.
  - Auto-increment and defaults are a separate track, not type translation.
- If the user insists on the source declaration: pre-create the target table/column by hand; there is no per-column mapping switch.

## Open integration (Open API / webhooks)

- System -> Open integration holds three pages: API tokens (Bearer `jync_...`, SHA-256 stored,
  plaintext shown once, scopes read/run/write, 100 req/10 s per token and 2000 req/10 s per
  client; creating with enabled/start also requires the run scope), webhook pushes (four run
  lifecycle events or `*`, HMAC-SHA256 X-Jync-Signature header, two retries, no durable outbox;
  "send test" is queued asynchronously and says so when the queue is full) and API docs (with an
  OpenAPI JSON download).
- The API docs page embeds an **online debug** tab (swagger-style): endpoint list on the left, an editable request on the right (path / query parameters hinted from the spec, blank means omitted; creation endpoints provide an editable JSON skeleton), JSON-highlighted request body and response, and a read-only Content-Type shown only for endpoints with a body; the token stays in this page's memory - never stored, never sent to a third party. Debug sends real requests: POST creates objects or triggers runs, and the page warns about it.
- `/open-api/v1/**` is all-JSON: read projects/ETL/batches/workflows (edges carry
  `condition`: SUCCESS/FAILURE/ALWAYS)/connections/MQ endpoints
  (never credentials), trigger start/stop/sync-now/run/cancel, create projects/ETL tasks/
  workflows (field names match the CSV templates and the canvas payload; a create workflow
  payload must omit `id`). A token acts as its owner through the ordinary ownership rules;
  401/403/404/409/429 all answer JSON error keys.
- `project.run.finished` fires only for cycles with changes or errors (idle polling is silent);
  Kafka / RocketMQ sources consume per poll batch and do not fire this event per batch (it would
  flood the webhook queue); baseline completion fires `project.baseline.done`.

## CSV bulk import

- The database-connections, ETL-task and real-time-sync pages offer "Download template /
  Import CSV". The
  connection template carries name, type, role, host, port, database/schema, user, password,
  extra params, custom URL/driver/jar and Oracle mining credentials. Tasks reference source and
  target by connection name and support target kind JDBC or KAFKA (Kafka target name), write
  mode, key columns, cron and enabled state.
- CSV is plain text and may contain passwords, so import is restricted to writers. Rows are
  imported independently and failures are listed with their reasons. ETL batches are not part
  of the task template and must be managed separately.
- Template headers follow the current UI language (Chinese or English) and both are accepted
  on import; the template's commented example row (leading `#`) is skipped on import and shown
  in red on the page. The sync-project template references source/target connections, MQ
  targets and Redis targets by name; rows with enabled=true are started right after import and
  a failed start stays stopped and is listed as a row error.
- Within Database connections, source and target connections are separate tabs with a name
  search and independent pagination.

- The real-time-sync template now downloads as **Excel (.xlsx)** by default: the source
  kind, target kind, initial offset, capture strategy and enabled columns carry in-cell
  pick-lists; the strategy list is localized (Polling / Full compare / Binlog CDC / ...) and
  the importer accepts both the localized label and the enum name. `?format=csv` still serves
  the plain-text template, and import accepts .csv as well as .xlsx. The example row fills
  every column with reference values.
- The real-time-sync project detail page offers "Export config CSV"; the tables / views cells are semicolon- or comma-separated, so **a table name that itself contains a semicolon or comma cannot round-trip through the CSV channel** (it splits into two names) — pick such tables in the form instead: one template-shaped row
  describing the project (tables semicolon-joined), ready to edit and re-import or to copy the
  row style across thousands of tables. For very large catalogs the bulk wizard
  (real-time tasks -> Bulk) bins every source table into N tasks automatically — no per-table
  picking anywhere.

- Encoding and limits: imports accept UTF-8 (with BOM) and GBK/ANSI files saved by a Chinese
  Windows Excel; at most 5000 rows per file, counted while reading so an oversized upload fails
  immediately. Exported CSV cells starting with `= + - @` get a `'` prefix so Excel does not run
  them as formulas; the prefix is restored on re-import.

## Column cleaning rules

- Runs before writing to the target; the source is untouched. Rules are per table and column and
  are case-insensitive.
- Rules run in saved order per table; full load, polling and CDC replay all use the same rules, and
  numbers and dates pass through unchanged.
- Common rules: TRIM, UPPER, LOWER, BLANK_TO_NULL.
- Rules that need an argument: STRIP_PREFIX, STRIP_SUFFIX, REGEX_REPLACE (Java regex, validated on save).

## Masking and hashing

- MASK_PHONE, MASK_ID_CARD, MASK_BANK_CARD, MASK_NAME and MASK_EMAIL preserve the format and
  roughly the length.
- HASH_SHA256 emits a fixed 64-character hex digest, deterministically, optionally salted; the salt
  only separates systems and does not resist dictionary attacks.
- A target column shorter than 64 characters fails on write.
- Masking and hashing only rewrite the target; a masked primary key, cursor or audit column can no
  longer be used to locate the source row.

## Connections and drivers

Drivers are bundled except GBase, ShenTong, GaussDB, SAP HANA, ClickHouse, Hive, Impala,
TDengine, Apache IoTDB, Elasticsearch and MongoDB. For those, provide the vendor jar path in the connection
form; override the driver class on the same card when it differs.

## TDengine and time-series data

- WebSocket only (port 6041); supply the official `taos-jdbcdriver-3.10.0-dist.jar` (the `-dist`
  build bundles Netty and friends; the plain jar fails on missing classes). The connection must
  name a database.
- In real-time sync it is a SOURCE only, with no log CDC: polling or full comparison, so an
  update or delete inside a polling window is not visible as such. With "sync deletes" enabled
  and the table inside the row limit, the primary-key comparison still removes extra target rows.
- Keys and cursors: without a declared primary key `ts` is unique; a super table is located by
  `ts + declared key + TAG`, and subtables are not listed individually. Specify the cursor column
  by hand (usually `ts`); timestamp watermarks use `LAST(column)` (TDengine rejects `MAX`/`MIN`
  on TIMESTAMP), while integer and character cursors keep `MAX`.
- Writing to TDengine is ETL-only, and the target table must already exist (a normal table or a
  subtable) or be created by the pre-SQL. Jync never creates TDengine tables, a super table
  cannot be a target, and ETL does not support UPSERT there.
- A range-overwrite delete condition must carry a `ts` time window, otherwise TDengine rejects
  the whole delete (no row is written in that run); the plain overwrite delete works.
- Never use a `DECIMAL` column as an ETL target: server 3.3.6 with driver 3.10.0 / 3.8.4 sends
  the decimal as text and decodes it as binary, writing a wrong value without an error. Use
  `DOUBLE` (with precision loss) or a fixed server / driver combination.
- `BINARY` and `VARCHAR` are indistinguishable in the driver and read as text (non-UTF-8 bytes
  are corrupted); use `VARBINARY` for binary fidelity. `BIGINT UNSIGNED` maps to `DECIMAL(20,0)`
  and `GEOMETRY` to `VARBINARY`.
- No secondary indexes (indexes exist only on TAGs); when the cursor column is not the leading
  primary-key column every incremental read scans the whole table. No transactions, so a failed
  rerun may leave partial data.
- Baseline: server 3.3.6 community with driver 3.10.0; other combinations are unverified.

## Apache IoTDB (table-model polling source and ETL target)

- Table model 2.0 only: the JDBC URL must carry `sql_dialect=table`, and the default RPC port
  is 6667. Tree-model and 1.x deployments are unsupported. Supply
  `iotdb-jdbc-2.0.10-jar-with-dependencies.jar` (the plain jar misses Thrift / TsFile
  dependencies); the connection must name a database.
- A real-time sync SOURCE only and no log CDC — polling or full comparison only; ETL can use it
  as a source or an **APPEND target**. With sync-deletes enabled and a table inside the row
  limits, the primary-key comparison still cleans extra target rows.
- ETL targets support APPEND only: the target table must pre-exist (or be created in pre-SQL)
  and Jync generates no IoTDB table DDL; UPSERT, OVERWRITE and RANGE_OVERWRITE are refused.
  IoTDB INSERT overwrites the same `(time, TAG)` rather than rejecting it, and the driver has no
  transaction rollback, so a later segment failure leaves earlier committed segments behind and
  a rerun converges through the same-key overwrite. Multi-bit BIT binds exactly through INT64
  and values outside the signed 64-bit range are rejected; DECIMAL/NUMERIC bind as DOUBLE and
  may round — for exact decimal use CAST to STRING into a STRING/TEXT field, or scale to an
  integer. TIME must be CAST in the extraction SQL. The driver reports every target column as
  `isWritable=false`; Jync ignores that flag for IoTDB targets. APPEND batches merge into
  parameterized multi-row INSERTs whose column names follow IoTDB's double-quote rules (result
  column labels still follow the existing ETL plain-identifier rule; each segment bounded by
  the bulk batch size and at most 20,000 bind parameters; wide tables use shorter segments).
- The row identity is `time` plus every TAG column; changing a TAG identifies another device.
  Specify the cursor column by hand (usually the TIME column). A time cursor cannot see an
  overwritten value at an existing time point; use full comparison or content audit for that.
  `MAX(time)` and the window functions used by bucket sampling work on 2.0.10.
- TAGs cannot be NULL: a NULL TAG cannot be written to a relational primary key. A full load
  checks for it before writing and incremental reads check every row, failing with the table
  and column name rather than silently skipping rows. SQL NULL in nullable TIMESTAMP / DATE
  fields is preserved as NULL, while a real 1970-01-01 epoch value is kept.
- STRING has no declared length: TAG key columns map to a bounded VARCHAR, with all TAGs
  sharing a 240-character budget (one TAG gets 240, two get 120 each; SQL Server NVARCHAR counts UTF-16 code units). An over-long TAG fails
  on read with its column and character count instead of being truncated; non-key STRING /
  TEXT stays unbounded.
- Type mapping: `STRING` / `TEXT` become text, `INT32` → INTEGER, `INT64` → BIGINT, `FLOAT`
  → REAL, `DOUBLE` → DOUBLE, `BOOLEAN` → BOOLEAN, `DATE` → DATE, `TIMESTAMP` → TIMESTAMP,
  `BLOB` → BLOB; unknown types read as text. The driver has no `getCharacterStream` /
  `getBinaryStream`, so large text and `BLOB` values are read whole; very large values need memory.
- The driver rejects `setObject(LocalDateTime)` and `getObject(idx, LocalDateTime.class)`;
  temporal values travel as `Timestamp`. `getCatalog()` returns the product name instead of
  the database: the default database comes from `SHOW CURRENT_DATABASE`, and the primary key
  comes from the DESC / information_schema.columns Category column (batch metadata prefers one
  information_schema.columns query and falls back to per-table DESC).
- Millisecond precision only: sync reads, ETL sources and ETL targets check the server's
  `timestamp_precision` (`SHOW VARIABLES`, falling back to the `now()` epoch magnitude when the
  account lacks SYSTEM privilege) and reject `us` or `ns`, asking the operator to set `ms`.
- Baseline: server and driver 2.0.10.

## Users, roles and permissions

- Built-in accounts: admin, ops and view; all start with 123456 and must change it at first login.
- admin has every resource and system setting; ops can view everything but writes only its own
  resources and cannot enter system settings, external auth, alerts, audit, AI settings or config
  packages; view is read-only.
- Every write is a POST requiring admin or ops; a viewer's constructed request is rejected.
- Ownership follows the creator; pre-upgrade resources have no owner, so ops can read but not
  reference them in new tasks.

## External authentication and SSO

Configuration → External authentication supports three modes; only one is active at a time:
- Username/password: the portal exposes a login API; Jync must reach it and maps form or JSON fields.
- Gateway header: the gateway authenticated and injects identity headers; Jync must sit behind it
  and only trusts direct peers in app.security.trusted-proxies.
- Ticket: the login center issues a one-time ticket; only http(s) is accepted, redirects are not
  followed.
External users keep only a session; they are not written to app_user and have no local password.

## Password recovery and local login

- A forgotten password cannot be recovered: delete the app_user row and restart to re-seed the
  built-in accounts.
- Local login stays available as an emergency entrance at /login/local; enable and configure external
  auth before disabling it.
- With local login disabled, POST /login is rejected too.
- To recover, start once with JYN_RESET_LOGIN=true (or app.login.reset-on-startup: true), fix the
  external configuration, then remove the flag and set it back to false.

## HTTPS via reverse proxy

- Jync listens on 8080 locally; Nginx, a gateway or a cloud balancer terminates TLS, so plaintext
  exists only between proxy and Jync.
- The proxy must forward Host, X-Forwarded-For and X-Forwarded-Proto.
- Set app.security.trusted-proxies (JYN_TRUSTED_PROXIES), or proxied requests count as plaintext.
- Enable app.security.require-https (JYN_REQUIRE_HTTPS=true) and JYN_COOKIE_SECURE=true.
- Configuration → System info should show the connection as HTTPS encrypted.
- Do not enable server.forward-headers-strategy=framework; clients could forge their address.
- **ShangMi TLS (TLCP) is not built in**: terminate it at a ShangMi gateway / GM-TLS nginx
  (dual certificates stay there) and forward to Jync with exactly the reverse-proxy settings
  above (trusted-proxies / require-https / Secure Cookie unchanged; the gateway must send
  X-Forwarded-Proto: https). In-app TLS is standard TLS only. Stored secrets remain
  AES-256-GCM encrypted by default; a source instance that wrote secrets under the national-crypto suite (SM4-GCM) is recognized by the `enc:sm4:` prefix and decrypted with the package's source key, so AES and SM4 instances can exchange packages in either direction.

## HTTPS with in-app certificates

- Open Configuration → System settings → TLS certificate; choose PEM or Keystore (PKCS#12/JKS).
- PEM needs the server certificate first and an unencrypted PKCS#8/PKCS#1 key; Jync verifies the key
  matches the certificate.
- A keystore password must open both store and key; files are capped at 5MB, expired certificates
  are rejected.
- Set the HTTPS port (default 8443), optionally redirect HTTP, save, then restart.
- app.tls.keystore-path / app.tls.pem-cert-path or JYN_TLS_* can take over; the page turns read-only.
- If startup fails, JYN_TLS_ENABLED=false recovers the instance.

## Enforcing HTTPS and security headers

- app.security.require-https defaults to false; when enabled, requests judged non-TLS get 403.
- Two exceptions: a cookie-less GET /login health probe, and loopback when no HTTPS endpoint is
  available yet.
- Never enable it when 8080 is exposed directly and no certificate is uploaded, or everything except
  loopback gets 403.
- HTTPS responses carry HSTS; all responses carry CSP, Referrer-Policy, Permissions-Policy and
  X-Frame-Options.
- Embedding in an iframe needs HTTPS plus JYN_COOKIE_SECURE=true and JYN_COOKIE_SAME_SITE=None.

- Hardening tab (系统配置): endpoint masking (three levels), crypto suite (AES/SM4), password policy (length, complexity, rotation days, reuse history), per-user session cap, two-factor TOTP (off/optional/required; users enrol on the Two-factor page and get one-time recovery codes), audit hash chain (verified from the moment it is enabled) and audit forwarding (syslog UDP/TCP or HTTP JSON). Every item defaults to the old behaviour; one click applies the recommended baseline (password, sessions, chain, masking) and the checklist shows met / not-enabled — which is not a claim of 等保三级 compliance.
- Connection-info masking (系统配置 → Security): the endpoint display can be Full, Masked or Strict. When masked, database/Redis/MQ target lists, project-detail target cards, the performance header, Kafka-source pages, read APIs and diagnostics show host, port and account partially (e.g. 10.20.*.*:****) while the edit form keeps real values; a per-row "reveal" returns one audited glimpse (audit action CONNECTION_DETAILS_REVEAL), and in strict mode the list offers no reveal at all — real endpoints are seen on the edit form only. A viewer never sees real endpoints regardless of the setting.
- National crypto phase 1 (SM4/SM3): the suite is switchable on 系统配置 → Security (default AES-256-GCM / SHA-256; switch to SM4-GCM / SM3 and the next write uses it — no restart, sync.crypto-suite in application.yml is only the default). New connection passwords and AI keys are stored with SM4-GCM (enc:sm4: prefix), API token digests use SM3, and webhooks send an additional X-Jync-Signature-V2: sm3=... header (the SHA-256 header stays). Existing enc: values and old tokens keep working under either suite, so no data migration is needed. SM2 is unused and national-crypto TLS is terminated by a fronting gateway, not in-app.

## Metadata database migration and config package

- Metadata defaults to H2; moving to MySQL / PostgreSQL / Oracle is more than a datasource change.
- Export a config package (optionally with progress and cursors), stop the old instance, set
  SPRING_DATASOURCE_* and SYNC_CRYPTO_* for the new database, start it, then import.
- Target config and state tables must be empty; users merge by name, keeping one administrator.
- The AES-256-GCM package needs an 8+ character password, is limited to 20MB, and carries the
  old keys — destroy it after import.
- Not included: change logs, audit, metrics, run history, checkpoints, TLS files.
- Import reallocates project ids and does NOT restore the "baseline done" flag, so a CDC project
  runs a full load again on first start. PG slot names contain only the project id and YStream
  service names carry a random suffix: stop the old instance's CDC and clean old slots/services
  before importing, or a new task can attach to a slot that is still running.

## Starting jync.jar or Docker with an external metadata database

Without `SPRING_DATASOURCE_*`, Jync uses embedded H2 at `./data/jync.mv.db`. MySQL 8, PostgreSQL 16, Oracle 23, DM8, YashanDB 23, KingbaseES V9 (PG-compatible mode) and GaussDB (incl. openGauss) are supported for production metadata.

### Starting jync.jar

Create an empty database and account first. For MySQL:

```sql
CREATE DATABASE jync CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
```

Set the environment and run with JDK 17:

```bash
export SPRING_DATASOURCE_URL='jdbc:mysql://db:3306/jync?useSSL=true&serverTimezone=Asia/Shanghai'
export SPRING_DATASOURCE_USERNAME='jync'
export SPRING_DATASOURCE_PASSWORD='change-me'
export SPRING_DATASOURCE_DRIVER_CLASS_NAME='com.mysql.cj.jdbc.Driver'
export SYNC_CRYPTO_PASSWORD='a-long-random-secret'
export SYNC_CRYPTO_SALT='0123456789abcdef'  # even-length hex
java -jar jync.jar
```

`SYNC_CRYPTO_SALT` must be an even-length hexadecimal string; replace the sample before production. For PostgreSQL use `jdbc:postgresql://db:5432/jync` and `org.postgresql.Driver`; for Oracle use `jdbc:oracle:thin:@//db:1521/FREEPDB1` and `oracle.jdbc.OracleDriver`. Tables are created by `ddl-auto: update` in the empty database. Changing the URL alone does not migrate existing H2 data: export a config package from the old instance, start the new one, then import it. Set `SYNC_CRYPTO_PASSWORD/SALT` explicitly and keep them stable; keep `/app/data` mounted for TLS certificates and backups.

### Starting with Docker / Compose

The Jync image contains the application and JDBC drivers, not a MySQL/PostgreSQL/Oracle server. Ready-made examples live in:

```bash
docker compose -f deploy/docker-compose.mysql.yml up -d --build
# or docker-compose.postgres.yml / docker-compose.oracle.yml
```

They start the database and Jync together and point Jync at it. For an existing managed database, remove the database service and keep only Jync with the same environment variables. A direct `docker run` looks like:

```bash
docker run -d --name jync -p 8080:8080 \
  -e SPRING_DATASOURCE_URL='jdbc:mysql://db:3306/jync?useSSL=true&serverTimezone=Asia/Shanghai' \
  -e SPRING_DATASOURCE_USERNAME=jync \
  -e SPRING_DATASOURCE_PASSWORD=change-me \
  -e SPRING_DATASOURCE_DRIVER_CLASS_NAME=com.mysql.cj.jdbc.Driver \
  -e SYNC_CRYPTO_PASSWORD=a-long-random-secret \
  -e SYNC_CRYPTO_SALT=0123456789abcdef \
  -v jync-data:/app/data -v jync-logs:/app/logs \
  vfaner/jync:latest
```

After editing Compose environment variables, run `docker compose up -d` to recreate the container; `restart` does not reread them. If the old instance has data, export a config package first and import it into the new instance; do not treat deleting the H2 file as a migration.

## Backup, upgrade and data directory

- Back up the whole data directory (default ./data, /app/data in containers) before upgrading; it
  holds the H2 metadata database and data/tls.
- Metadata tables evolve automatically through ddl-auto: update; no manual migration is needed
  (the PostgreSQL oid → text conversion is covered below).
- With Docker, pull the new tag and recreate the container; the data volume stays. In K8s, change
  newTag in the kustomization.
- Changes made on the source while Jync is down are caught up from the cursor or CDC position.
- Do not replace the bundled H2 version: embedded H2 is 2.3.232 (write format 3), and v2.8.0 removed the 2.1 legacy engine and first-boot migrator. A store still in 2.1 format must first be migrated with v2.7.2–v2.7.6, or exported as a config package from the old release and imported into the new one.

## Metadata store support (Dameng / GaussDB / YashanDB / KingbaseES)

- External metadata stores: H2 (default), MySQL 8, PostgreSQL 16, Oracle 23, Dameng DM8,
  YashanDB 23, KingbaseES V9 (PG compatibility mode), GaussDB (including openGauss).
- The Dameng, openGauss, YashanDB (`jdbc:yasdb:` prefix) and KingbaseES (`jdbc:kingbase8:`
  prefix) drivers are bundled and the dialect is selected from the URL prefix. Commercial
  GaussDB needs `gaussdbjdbc.jar` on the server and `SYNC_METADATA_DRIVER_JAR` (plus
  `SYNC_METADATA_DRIVER_CLASS` when the jar advertises several drivers); Jync loads it before
  the DataSource, so the launch classpath does not have to be edited.
- Dameng/GaussDB metadata use the built-in `JyncDmDialect` / `JyncGaussDialect`; the schema is
  created on first start and evolves through `ddl-auto: update`. Enum CHECK constraints are
  removed at startup.
- YashanDB uses the built-in `JyncYasDialect` (Oracle 19 semantics): the Yashan driver ignores
  the UTC calendar when writing timestamps and converts with the JVM zone, so the dialect pins
  plain `timestamp(6)` columns plus literal `LocalDateTime` binding — the stored wall clock is
  always UTC and the SQL calendar bucketing on the dashboard/metrics pages is independent of
  server and session time zones.
- A KingbaseES instance must be initialized in PG compatibility mode (container images need
  `DB_MODE=pg` and `ENABLE_CI=no`); the "KingbaseES" product name is pinned to the PostgreSQL
  dialect by URL prefix, and everything else behaves like a PostgreSQL metadata store.
- Shared sessions (`SYNC_CLUSTER_SHARED_SESSIONS`) are not available on Dameng/GaussDB/
  YashanDB/KingbaseES yet; keep the default in-memory sessions.
- Moving existing metadata to these stores still uses the configuration package export/import.

## Upgrading a PostgreSQL metadata store

- Older releases stored `@Lob String` values in a PostgreSQL metadata store as `oid` large
  objects, and reading them required a transaction. The current version maps them as `text` and,
  before Hibernate creates or updates the schema, converts the legacy `oid` columns to `text`,
  preserving the text and unlinking the old large objects.
- This is a **non-rolling upgrade**: stop every Jync instance first. If another node still has a
  recent heartbeat, the new release refuses to start and asks you to stop all instances.
- A failed conversion aborts startup with the table/column and the manual
  `ALTER TABLE ... USING convert_from(lo_get(...), ...)` statement; Hibernate is never allowed to
  run its plain `ALTER ... TYPE text`, which would replace the text with the numeric OID.
- H2, MySQL and Oracle metadata stores need no such step; still back up the metadata database and
  the data directory before upgrading.
- If you added `spring.datasource.hikari.auto-commit: false` to work around the old error, remove it
  after upgrading. It is not a real fix and makes startup `JdbcTemplate` writes non-transactional
  (Hikari rolls them back when the connection is returned).

## Notification settings (formerly "Alert notifications")

The menu is now "Notification settings" (Settings → Notification settings). Alerts cover sync failures, stalled polling, idle projects, stopped CDC, drift, connection health,
PG slot backlog, skipped DDL (a CDC statement that could not be applied automatically) and a
repaired CDC target table. When a sync/CDC/ETL/migration error carries an out-of-space signal
(Oracle `ORA-01653/01654/00257/19809`, MySQL `1114/1021`, SQL Server `1105/9002`, PostgreSQL `53100`, localised "tablespace full" wording), the alert body says so and points at freeing tablespace or disk on the source/target. There is no separate tablespace polling. The page groups its settings into three tabs — Alert categories, Webhook,
Email — inside one form (a single save writes everything): the master switch, message language and
repeat interval sit in the General card above the tabs and apply to both channels, the category
switches flow into multiple columns on wide screens, and each channel's "send a test" button lives
in its own tab. A repeat interval of 0 means first alert + recovery only; 5–1440 repeats, and a fault
that lasts gets progressively wider intervals (doubling every eight base intervals, up to 16x and
never more than 24 hours). Switching notifications off clears active condition states: turning it
back on announces a still-broken fault afresh, and sends no stale recovery for one that already cleared. Generic JSON, DingTalk, WeCom and Feishu are supported, with cooldown and
recovery notices. The webhook URL and signing secret are stored encrypted and echoed back at the configured connection-details level (masked hides everything after "?", strict shows only the scheme); a submitted mask counts as unchanged. Webhooks pointing at localhost or private
networks are rejected by default (alert.webhook.allow-private=false); enable it for internal chat
services. A separate **email channel** can run alongside the webhook or on its own: the alerts page
takes an SMTP host, port (blank falls back to the security mode's conventional 25 / 465 / 587),
transport security (none / SSL / STARTTLS — STARTTLS must succeed or the send fails), username,
password or authorization code, a from address and up to 20 recipients; an anonymous intranet relay
needs no credentials. The SMTP password is stored encrypted, never echoed; a blank field keeps the
stored one and a checkbox clears it. "Send a test" uses the stored value whenever the field is blank
or still shows the mask. Both channels deliver asynchronously
and keep their own "last delivery" outcome — one being down never silences the other. Webhook/email
deliveries retry transient failures (timeouts, connection errors, 5xx) twice, about 2 and 5 seconds
later; 4xx, authentication failures and platform rejections (signature/keyword) are not retried.
Each channel queue is capped at 128; overflow is dropped and shown in "last delivery". The "Send a
test email" button validates the current draft immediately (using the stored password when the field
is blank). The email body matches the webhook text with a fixed "[Jync] Alert" subject, in the
configured alert language.

## Audit log

Logs → Audit log is append-only by default: no account can edit rows. An administrator may purge
by date (everything on or before the selected day; today's rows always survive, so there is no
clear-all), and the purge itself is recorded as a new audit event (actor, cutoff, count) — the
trim can never erase its own trace. It records login success and failure with source, project and
connection create/update/delete, force unlock, capture-strategy switches, CDC baseline rebuilds,
date purges of the change, audit and system logs plus ETL/migration run histories, dedicated migration and ETL writes, config-package import/export,
ETL workflow save/delete/manual-run/cancel/import, diagnostics exports and AI assistant questions,
each with time, user, action and detail. Filter by action or user, or by an inclusive date range
(pager links keep the filter), to reconstruct who changed what. Logs → Change log offers the same date-based
deletion scoped to the current filter (project / errors only); the ETL task-run, ETL batch-run and
dedicated-migration tabs each purge the rows matching their current filter (migration also removes
its index evidence but keeps a RUNNING run). Open DDL tasks are pending work and are never deleted. Logs → System log lets administrators delete rolled archive files by date as
well; the live jync.log and .tmp intermediates are untouched, and that purge is recorded
in the audit trail too. Retention defaults: change log and
audit log 180 days each (sync.change-log-retention-days / sync.audit-retention-days, hourly
auto-prune, 0 disables); ETL run and batch history defaults to 180 days
(sync.etl.history-retention-days, daily prune, 0 disables); ETL workflow runs (with node rows) and
dedicated-migration runs also default to 180 days (sync.etl.workflow-retention-days /
sync.migration.history-retention-days, daily prune, RUNNING rows are never removed). These values
appear under Settings (sync defaults) and in the diagnostics bundle's
config/sync-settings.json; system log rolls with a 30-day history
(logging.logback.rollingpolicy.max-history, plus 10MB per file and a 500MB total cap).

## Diagnostics bundle

System settings → Diagnostics downloads a zip with the version, config shape, sync progress,
recent changes, audit and log tail, plus manifest.json listing each entry's size and SHA-256.
Passwords, encrypted payloads, credentialed URLs, cursor values and CDC layout signatures are
omitted; free text is redacted. The bundle is capped at 10MB (HTTP 413 beyond); it may still
contain business data, so treat it as sensitive. Attach it with reproduction steps and the task
name when asking for support.

## Prometheus metrics

- Set metrics.prometheus-token (env JYN_METRICS_TOKEN) to expose GET /api/metrics/prometheus; a
  blank token keeps the endpoint closed.
- Scrape with Authorization: Bearer <token>; this header is the only gate and no Jync session is
  needed.
- In-app sampling and the Prometheus endpoint are independent; disabling sampling does not affect
  sync.
- Without Prometheus, the task Performance page and the connection metrics page cover daily use.

## Update check and one-click upgrade

- The nav dot and System info check releases: GitHub first, Gitee (app.gitee-url) on failure.
- Success is cached 10 minutes, failure 1 minute; at an equal version the jar digest is compared,
  and a notice appears only when it differs.
- Offline: switch it off under System settings → Update check; the dot and prompts disappear. A
  value in the config file makes the switch read-only.
- One-click upgrade downloads the jar (split into 100MB parts from Gitee when needed), verifies and
  swaps it, keeping jync.jar.bak. Restart to finish; it interrupts running tasks, so use a quiet
  window.
- A container cannot swap the jar inside its image: pull the new image tag and recreate the
  container; the volume behind /app/data stays. runtime_info reports the version and deployment,
  but the assistant never performs the upgrade or restart.

## Troubleshooting sync issues

- Running but no progress: check the activity cycle and minutes since progress; over the threshold
  the task is flagged as stuck.
- Row counts differ: compare COUNT(*) on both sides, then check cursor monotonicity and open
  transactions.
- The lag panel is "time the newest applied change was produced at the source" versus "time this
  node processed it"; an idle source does not grow it. SQL Server CDC samples
  cdc.lsn_time_mapping by commit LSN and keeps the previous sample when the mapping row is gone.
- CDC lag grows or the stream stalls: check log retention, consumer position and network; for an
  expired position or a parked consumer see "CDC stalls and rebuilding the baseline".
- Row counts still differ after a rebuild: a rebuild does not delete rows; removing rows deleted
  at the source needs "sync deletes" plus the primary-key and row-count bounds; report tables
  produced outside Jync are not managed by any baseline.
- Slow full load: read the query/read/write/commit shares in the throughput log, then tune that side.
- Changes not arriving: confirm the chosen strategy and that the cursor column moves; for CDC check
  the prerequisites for the source engine.

## Troubleshooting connections and HTTPS

- Connection test fails: check port, grants and firewall; for vendor drivers check the jar path
  and driver class.
- HTTP 403 on pages: usually require-https is on while the request is still plaintext; check the
  proxy headers and trusted-proxies.
- HTTPS page unreachable after saving a certificate: the connector starts at boot, so restart Jync
  and open the HTTPS port in the firewall or container mapping.
- Login loop after enabling SSO: /login/local stays available; re-enable local login with
  JYN_RESET_LOGIN=true if the external configuration is broken.

## AI providers

Settings → AI providers holds model endpoints; one is enabled at a time and keys are encrypted
like database passwords. Uses: AI drafts for procedure conversion and the floating assistant.
- Protocols: OpenAI-compatible, Anthropic, Ollama compatible and native.
- Fields: base URL, model, max tokens (long procedures need room), timeout and reasoning (follow
  by default; local reasoning models may return no body). Max tokens and reasoning mainly govern
  procedure conversion; the operations assistant uses a fixed short reply budget and does not read
  this setting.
- Probes and drafts call your endpoint and send procedure source; prefer a local endpoint. With no
  provider there is no external request; sync.ai.enabled=false removes the feature.

## DingTalk/Feishu robot read-only Q&A (chat entry)

- Switch and credentials: configured on the system settings page (System settings -> Diagnostics & switches -> AI chat robot (DingTalk); stored in the metadata store with the AppSecret encrypted and echoed as a mask), falling back to `sync.ai.bridge.*` for anything never saved there; point the robot's message-receiving address in the DingTalk console at `POST /api/integrations/dingtalk/robot` (needs to be reachable from the internet; use HTTPS and a rate-limited reverse proxy). Group custom robots cannot receive messages - use an enterprise application robot.
- Security: the endpoint is public and trusts only the DingTalk signature (failed verifications are throttled per source IP and the body is capped at 64 KB; the reply address must be a DingTalk official domain) (`timestamp` header + `Base64(HMAC-SHA256(timestamp + "\n" + appSecret))`, requests older than one hour are refused); `allowed-conversations` (conversationId or senderStaffId, comma-separated) empty means deny everyone - conversations must be explicitly allowed; at most `rate-limit-per-minute` questions per conversation per minute (default 6); each msgId is deduplicated within one node (DingTalk retries; in a multi-instance deployment a duplicate may be answered once by each node).
- Read-only guarantee: questions run as a viewer, and the tool list is filtered by an explicit read-only capability marker (`ReadOnlyTool`) - write tools are invisible to this channel and will not execute even if the model names one; write-intent questions get a "do it on the Jync page" notice.
- Interaction: DingTalk expects a fast acknowledgement; the callback answers 200 immediately and the answer is pushed back through `sessionWebhook` (plain text, truncated when long).
- Feishu entry: configure App ID, App Secret, Verification Token, Encrypt Key, allowlist and rate limit under System settings -> Diagnostics & switches -> AI chat robot (Feishu) (stored in metadata; `sync.ai.bridge.feishu.*` supplies defaults); callback is `POST /api/integrations/feishu/robot`. Requires a Feishu self-built app bot with `im.message.receive_v1` subscribed and `im:message` permissions. With Encrypt Key set, callbacks are checked via `X-Lark-Signature` and AES-256-CBC decrypted; replies call only `https://open.feishu.cn/` using tenant_access_token. Throttled or busy questions receive a short notice; requires an enabled AI provider; inbound traffic logs only refused IDs and delivery failures - question text is never stored.

## AI daily ops digest (pushed to the notification channels)

- Switch: `sync.ai.digest-enabled` (off by default -- AI calls cost money); schedule: `sync.ai.digest-cron` (default 09:30 daily). Requires an AI provider configured and enabled on the AI settings page.
- Content: last-24h project states (total / enabled / in error), change-log successes and failures with the most affected objects, open alerts and ETL failure count; the AI turns them into a short digest (verdict first, exceptions next, one suggestion last), prefixed with a header and pushed to the configured **Webhook / e-mail** channels using the notification settings' format and signing.
- When the AI is unavailable or the call fails, the raw facts are sent instead. Delivery is confirmed synchronously: if both webhook and e-mail fail, the day is NOT marked as sent and the digest can be retried manually; with no channel configured it only logs and marks nothing.
- At most once per day per metadata store (`ai.digest.last-sent`), so a single node never duplicates it; simultaneous triggers from several instances may each send once (the check and write are not atomic - acceptable at day granularity). admins can trigger it on demand with `POST /api/ai/digest` (admin-only, ignores the same-day marker).
- The digest only reads Jync's own state -- no business data is queried; the names it mentions are the same ones alert notifications already carry.

## Procedure conversion and AI drafts

Conversion review lists a task's views, procedures and functions with a mechanical conversion
(types, functions, quoting) beside the original DDL.
- Save as override to replace the automatic result; overrides can be deleted.
- Draft with AI yields a candidate only: review, edit and save it; nothing reaches the target
  automatically, and a cached draft is reused.
- Check syntax on the target creates and drops a temporary object; acceptance does not prove
  behaviour, so test cursors, exceptions and NULL concatenation.
- Conversion never writes the target.

## What the AI operations assistant can do

- The floating assistant is for admins and operators; it reads project state, progress, the last
  failure, and 1-hour throughput and lag.
- Evidence and execution order: live state/history/metrics/todos → call the tool first; product
  rules → search_docs; errors → search_logs; if docs and logs are insufficient →
  search_instance_code; only then use general experience, labeled as inference. For a requested
  change, call the matching control_*/update_* tool to produce a confirmation card instead of
  only pointing at the page.
- Suggested order for a sync problem: alerts and recent failures, task status, CDC runtime state,
  the prerequisite self-check, then this knowledge base for prerequisites and limits. For a
  mismatch, check syncDeletes, the comparison limits, and whether the target comes from another job.
- Administrators can read the multi-instance cluster (cluster_status): whether the registry is on
  and where that setting comes from (configuration / database / default), this node's alias and
  ACTIVE/DRAINING state, the registered nodes (aliases, version, state, heartbeat age,
  online/offline) and the sync/ETL execution leases currently held (object, owner alias, expiry,
  live). It answers "which
  instances are running", "which node executes this project", "is this node drained" and "where is
  the rolling upgrade". It is read-only: enabling the registry, draining a node and releasing a
  lease stay on System management → Cluster or the drain endpoint, and the assistant offers no
  card for them.
- It reads one task's details (project_status): both connection names and types, capture strategy,
  selected-table count, sync data/structure/delete switches and next scheduled run. For a Kafka /
  RocketMQ target it also reports topic template, key mode, delete format, snapshot switch and
  security protocol; an MQ source reports topic, consumer group and offset reset; a DM LogMiner
  project reports `dmSwitchArchiveOnDemand` and the idle poll interval; a fan-out project lists
  its JDBC and Kafka targets and marks the primary.
- It lists Kafka / RocketMQ endpoints (list_kafka_targets): id, name, MQ type, topic template,
  key mode, delete format, skip-initial-snapshot, security protocol and owner. The same endpoint
  can be a target or a project source; broker hosts, SASL/SSL passwords and certificate paths
  are never returned.
- It reads per-table sync state inside a task (project_table_status), including tables that never
  started (see below).
- Answers follow "conclusion → evidence → recommendations → executable items"; a runtime action
  becomes a confirmation card, one per option, effective only after Confirm. Actions it cannot
  perform (editing configuration, dropping a table, rerunning an external report job) are written
  as manual steps, never as cards.
- When the user describes a sync-task symptom (stall, mismatch, repeated failures, slowdown), one
  diagnose_project call gathers task state, recent failures, active alerts, the CDC position, the
  rebuild-relevant switches (captureStrategy, syncDeletes, truncateBeforeInitialLoad,
  fullCompareMaxRows, deleteCompareMaxRows) and the newest change / newest successful write times —
  separating "never saw a change" (read side) from "saw it and the write failed" (write side). For
  CDC it also returns performance.diagnosis (PURGED, CONSUMER_ELSEWHERE, BASELINE_RUNNING,
  POSITION_STALLED, TARGET_WRITE_SLOW, CATCHING_UP, HEALTHY); when TARGET_WRITE_SLOW carries a
  suggestedBatchSize, offer update_system_params to raise sync.cdc.apply-batch-size as a
  confirmation card (hot-tunable; applies to the next CDC batch on this node; sync.batch-size
  only affects polling/full-load and does not tune a running CDC consumer).
- It searches this installation's own application log (`search_logs`) by keyword, level and
  rolled file — use it to explain an error stack or a failure.
- It searches the deployed artifact (`search_instance_code`) for configuration and code
  constants: application.yml, i18n, AI docs, templates, static JS and com.qqmu.jync class
  constants (error messages/SQL/property names). It does not read business data and the jar
  contains no .java sources.
- It reads the open CDC DDL tasks of one project (`project_ddl_tasks`, up to 20): task id,
  table, status (PENDING/FAILED), executed/replayed flags, target SQL, error and affected tables —
  use it when the target is missing a column or a replay is still outstanding.
- It reads change-log (CDC) runtime state: connection, position, last error, skipped DDL and
  pruned-column counters, and whether the consumer runs on this node or elsewhere. For a fan-out
  project it also returns each JDBC/Kafka target's position, backlog, worker state and last error;
  Kafka rows include topic template, key mode and delete format.
- It can run the change-log prerequisite self-check for one project (archivelog, binlog format and
  retention, supplemental logging, replication or mining privileges, server-id collisions) and list
  every failing item. It opens the source database, runs at most twice per conversation, and needs
  edit rights on the project — the same right as the page's self-check button.
## Assistant diagnosis: suggested executable steps

- It lists the alert conditions active right now (sync failure, stuck polling, CDC stopped or
  lagging, drift, unhealthy connection, PG slot backlog, skipped DDL).
- It reads ETL task state (etl_status): enabled, schedule mode (manual/scheduled), batchId (a
  non-null value means a batch member), target kind and name (database connection or Kafka
  target), running/queued/other-node state, live progress, the last result and skipped columns,
  and the next scheduled time; filter by name or list the newest 10. The list rows carry batchId
  too.

- It diagnoses one ETL task (diagnose_etl_task): enabled, schedule mode, cron validity, in-flight
  state (including queued or owned by another node) with live counters, the source connection and
  the target (database or Kafka) name, the latest result and skipped columns, and the last 20 runs
  with trigger, duration, read/written
  rows, cancel/skip flags and timestamps - separating "running fine with no new data" from
  "failing all night". A non-null batchId marks a batch member sharing connections and scheduling.
- It lists failed or canceled ETL task and batch runs from the last 1-168 hours
  (recent_etl_failures): merged by time, skipped triggers excluded, canceled runs marked, and
  a localized error summary only for the newest run of each task or batch.
- It reads ETL batch state (etl_batch_status): enabled, cron/manual, both connections, member
  count, running state (including queued or another node), member and row progress, the latest
  result, and the last 10 batch runs with trigger, duration, member success/failure/skip counts
  and row stats - answering "why did this batch not run" or "which table is it on".
- It lists ETL workflows (list_etl_workflows): name, cron/manual, enabled, whether a run is
  active, node count and the latest run's status/trigger/start/finish. Use the workflow monitor
  page for per-node status of one run.
- It lists dedicated-migration tasks (list_migrations) and diagnoses one (diagnose_migration): type,
  both connections, enabled state, latest run status, current index, documents read and written, and
  failed-index count.
- It reads failure history over the last 1 to 168 hours (default 24, at most 20 rows), optionally
  for one project — including short failures from last night that had already recovered, which the
  alert board no longer shows.

## Assistant: connections, runtime and retention

- It reads connection database metrics (1h / 24h), lists connections and projects, and compares the
  exact row count of one table on both sides.
- It explains one column's type mapping (explain_type_mapping): given the source/target database
  types, TYPE_NAME, JDBC type, size/precision and an optional source declaration (such as MySQL
  COLUMN_TYPE), it returns whether the families match, the target DDL type, the bind JDBC type and
  whether the source declaration was preserved verbatim. Use it for "does a same-type sync change
  the field type or length?" questions; read-only and it never connects to a database.
- It searches this knowledge base for how-to answers and drafts a new task from a description, which
  the user must review before it pre-fills the form.
- It reads the effective retention windows for change-log, audit, system-log, metrics and ETL
  run/batch history data (log_retention), so "how long are logs kept" and "why did old entries
  disappear" are answered from the running configuration; deleting logs or history itself stays
  a manual page action.
- The running version, newest published version and update state, plus whether this instance runs
  in a container (runtime_info), so "am I on the latest version", "how do I upgrade" and "Docker
  or jar" are answered from the installation; upgrading, pulling images and restarting remain
  manual actions.

## Assistant actions and confirmation cards

- Runtime actions it can perform: start / stop a sync task, sync once now, rebuild the CDC
  baseline, enable / disable / run / cancel an ETL task (a queued run can be cancelled too), and
  enable / disable / run / cancel a dedicated-migration task. The assistant only produces a confirmation card and never executes
  directly; when you click "Confirm" the server checks the acting account's role and resource
  ownership again — an operator can only act on resources they own, an administrator on anything,
  and viewers never see the assistant. A baseline rebuild triggers a full load and, with multiple
  instances, must run on the node holding the consumer lease. Preconditions are checked before a
  card is shown: a migration task without a usable cron cannot be enabled, one already running
  cannot be started again, and a task with no run in flight cannot be cancelled.
- Runtime tuning it can prepare (update_project_params): batch size (1-20000), full-load
  parallelism (1-8), poll interval (at least 200 ms; polling / full-compare only) and CDC idle
  poll (at least 50 ms; LogMiner, PostgreSQL logical, SQL Server CDC or YStream only). The task
  must be stopped; while it is running the assistant prepares a Stop card first. Cards are only
  prepared for tasks the caller may edit (administrators may edit anything). Each card lists the
  old and new values; nothing is written until Confirm, the change takes effect on the next start,
  and the audit row carries the field names and new values.
- Administrators can read and override 26 system performance parameters
  (system_params / update_system_params): batch, fetch, chunk sizing, retry count, per-table
  full-load parallelism, max concurrent tables, max pool size, fan-out target cap,
  small-table fast-path thresholds, same-instance page thresholds, bulk-merge threshold,
  structure metadata cache interval, CDC apply batch, incremental thresholds, ETL batch
  parallelism, and CDC target parallel apply / workers (`sync.small-table-fast-path-*`,
  `sync.same-instance-chunk-*`, `sync.bulk-merge-min-rows`, `sync.structure-interval-ms`,
  `sync.cdc.apply-batch-size`, `sync.cdc.jdbc-parallel-apply`,
  `sync.cdc.jdbc-parallel-apply-workers`), all with the sync. prefix, as strings; set
  overrides, reset restores the application.yml base. `sync.cdc.apply-batch-size` applies to
  the next batch of a running CDC consumer on this node; `sync.batch-size` only affects
  polling/full-load batches (and the fallback for newly started CDC consumers when
  apply-batch-size=0); CDC parallel apply applies to consumers started or restarted
  afterwards; other changes apply to subsequent sync rounds and converge across nodes in
  about 30 seconds; administrator only. Reset restores each node's
  own application.yml value, so keep those bases consistent across a cluster. Timeouts,
  threads, retention, comparison/delete semantics, CDC transaction limits and
  TLS/authentication/keys remain closed.
- Actions have a boundary: deletes, configuration changes beyond the fields above, connection
  identity fields, system settings, external authentication, alerts, AI settings, users and audit
  are outside the assistant's reach, and it cannot run SQL. Table selection, capture strategy,
  sync deletes/truncate, column cleansing/masking, DDL overrides and application.yml properties
  (pool, chunk, timeouts, max-concurrent-tables) still cannot be changed through the assistant;
  those are advice plus the property name and a restart requirement. A change-log (CDC) project cannot "sync now"; it can only rebuild its
  baseline, and the assistant says so instead of offering a card that is bound to be refused.

## Task, schedule and connection tuning

- Batch cursor columns and priority (update_project_cursor): columns maps table to cursor column
  (blank returns to auto-detection); priority is an ordered list, at most 20. Polling projects
  only — log CDC, full compare and Redis targets do not use cursor columns. A table whose effective
  cursor changes is re-loaded on the next cycle, and the task must be stopped. One card carries
  at most 20 changes; split a larger batch.
- Cron (update_project_schedule): a cron takes precedence over the poll interval; an empty value
  clears it and returns to interval scheduling. Polling / full-compare only — log CDC and Redis
  targets have no Quartz schedule. Cron is interpreted in the server JVM's time zone.
- Connection driver parameters (update_connection_params): inspect current values and dependent
  tasks with connection_details first. Only extraParams can be changed (connectTimeout,
  socketTimeout, batching and keep-alive flags, etc.; set adds/updates, remove deletes, at most
  20 changes in total); host, port, database, account, password, custom URL, driver jar and
  connection type stay on the page. A connection may be shared: the caller must be able to edit
  it and every task using it must be stopped; if another account's task also uses it, only an
  administrator may change it through the assistant. The card lists old and new values plus
  affected tasks.

## Assistant limits and data boundary

- Tool results are a snapshot taken at query time, not a live feed: answers carry the time or the
  minutes since then, and a fresh call is needed for a newer state. The prerequisite self-check
  runs at most twice and the row comparison at most three times per conversation; on reaching the
  cap the assistant says so and points to the page or a new conversation.
- Every number must come from a tool result and is never made up; when a tool fails, explain why
  instead of retrying the same call.
- The cluster tool returns only per-response aliases (`node-1`, …), versions, states, heartbeat
  ages and lease ownership; host names, ports, registry keys and raw lease-owner ids never leave
  the process. The node list and the lease list share the same aliases, so "which instance runs
  this project" is answered by joining them.
- Kafka tools return only the target name, topic template, key/delete format, snapshot switch,
  security protocol and owner; broker hosts, SASL/SSL passwords and certificate paths never reach
  the model.

## Task and table status questions

- "Show me this task's details" is project_status: both connection names and types, capture
  strategy, selected-table count, sync data/structure/delete switches, next scheduled run, running
  state, current cycle, last failure and 1-hour metrics.
- "Has table X finished?" is project_table_status. States: COMPLETED (initial full load done,
  incremental sync continues; fullLoadPercent is 100 for a Jync load, absent for an external
  baseline), IN_PROGRESS (loading/resumable, or a
  cleared cursor is waiting for its full reload; it may have no fullLoadRowsCopied), INCOMPLETE
  (the initial load never finished, or a cleared cursor is awaiting the next reload; a polling
  task may show this between cycles, so do not infer "stopped" without running/lease/schedule),
  NOT_STARTED
  (selected, no progress yet). Each row carries an incrementalState (RUNNING / PAUSED / ERROR /
  LIMITED / WAITING, inferred from the project state and the table's cursor capability, not a
  per-table CDC catch-up proof), rowsSyncedTotal (lifetime synced rows: full loads count copied
  rows, incremental cycles count actual changes; not the target's current row count), last sync
  time (the newest checkpoint while a full load is active), rows copied by the current full load
  and its percentage, and the checkpoint update time.
- Filter by table-name substring (case-insensitive) or by state; large projects return per-state
  counts first, and a capped list is marked truncated — report the total, do not present the
  sample as complete.
- A running task does not mean every table finished. Never-started tables have no progress row,
  so table state cannot be inferred from project_status progress or from the task's running flag.
- selectionKnown=false marks a legacy config with no explicit table list: the summary is based on
  existing progress rows only, so never-started tables cannot be listed — say so.
- These are metadata snapshots taken at query time, not live counters; when answering, quote the
  time or minute count from the result.

## ClickHouse as a source

- Source only, no log CDC: real-time sync uses polling or full comparison; with sync deletes on and
  the table within the row ceiling, extra target rows are removed by primary-key comparison.
- The driver is not bundled (supply `clickhouse-jdbc`). Keyless tables load through LIMIT/OFFSET
  paging, so a retry can duplicate rows — declare a primary key or use a unique cursor column.
- Prefer a DateTime64 or numeric cursor column; temporal watermarks compare as wall-clock literals
  and no longer depend on the server/JVM zone (fixed in 2.4.4).
- Auto-created targets map String → TEXT, Decimal(p,s) → NUMERIC(p,s), DateTime64 → TIMESTAMP and
  Nullable → a nullable column.

## Running multiple instances and cluster management

- Cross-host replicas need an external metadata database (MySQL, PostgreSQL, Oracle, DM8, YashanDB, KingbaseES or GaussDB) with the
  same connection string on every node; H2 files only share within one host.
- Keep versions and clocks aligned (lease TTL and heartbeats depend on the clock). Set the same
  SYNC_CRYPTO_PASSWORD / SYNC_CRYPTO_SALT on every node, or each generates its own key and cannot
  decrypt the others' values.
- System management → Cluster is administrator-only: the registry switch, the node list (version, state,
  heartbeat, reachability) and execution leases. The registry is off by default; enabling it from
  the page stores the switch in the shared metadata database and other nodes converge within about
  10 seconds. An explicit `sync.cluster.enabled` pins the switch from configuration and makes the
  page read-only.
- The registry is visibility only: an enabled node writes a heartbeat every 10 seconds, keyed by
  `host:HTTP port`, so a restart updates one row instead of adding another. Execution is always
  arbitrated by the lease tables (`sync_task.lock_owner`, `etl_run_lock`); turning the registry off
  never disables leases.
- Node identity and lease owner are `host:serving port:random suffix`. When the in-app HTTPS
  connector is active the page and identity use the HTTPS port, otherwise `server.port`. The
  `host:HTTP port` is only the registry key, so toggling HTTPS does not create a second node.
- Node states: ACTIVE; DRAINING (no new sync/CDC/ETL work starts, running cycles finish at a batch
  boundary and release their leases); STOPPED (written when the process exits). Rows with no
  heartbeat for three intervals show offline; rows older than seven days are pruned when the
  registry starts.
- `GET /api/health/cluster` returns 200 when the metadata database is reachable and this node is
  ACTIVE, and 503 when DRAINING, STOPPED or the database is unreachable, so a load balancer can
  remove the node. `sync.cluster.heartbeat-ms` sets the interval (default 10 seconds).
- Drain from the cluster page (administrator) or call `POST /api/cluster/drain` from a script or a
  K8s preStop hook (loopback only, `X-Jync-Drain-Token` required; the endpoint is closed when the
  token is empty). Draining does not kill running work.
- Rolling upgrade per node: drain, wait for in-flight batches and load-balancer removal, replace
  the jar/image, start, confirm ACTIVE and a 200 health check, then move to the next node. Leases
  are taken over automatically; no manual cleanup is needed. A PostgreSQL metadata store is the
  exception: stop every node and upgrade with full downtime; see the PostgreSQL upgrade section.
- Sessions are in-memory per node by default (sticky sessions required). Set
  `SYNC_CLUSTER_SHARED_SESSIONS=true` to opt into Spring Session JDBC in the shared metadata
  database; the first start creates the `SPRING_SESSION*` tables, the cookie changes from
  `JSESSIONID` to `SESSION`, and users sign in once more.
- Quartz is in-memory and rebuilds schedules from the database; every node evaluates cron and the
  lease deduplicates execution, so jobs do not run twice, but a little lock contention remains.
- In-app TLS settings and fan-out local spools are node-local; prefer Ingress TLS for replicas, and
  use the Redis Stream transport or a shared data directory for fan-out across nodes.
- Two instances on one source compute the same MySQL server_id for the same project id; stop CDC
  on demo instances first, or change sync.cdc.server-id-offset.

## Reading an error log

Users can paste a complete error into the AI assistant; there is no need to trim it first. Long messages keep both the head and the tail; an omission marker means the middle was cut, so ask for that section separately. Start with the first ERROR line and its `Caused by`, and do not treat the SQL echoed by Jync as the root cause.

- `Batch write failed ... Column "X" not found in upsert attrno state initialization`: a quoted identifier's case differs from the Vastbase/openGauss catalog spelling. 2.4.5 generates SQL from the target catalog's spelling; after upgrading, check whether `lower_case_column_names` stored the columns in another case.
- `UPDATE with where condition is not yet supported within INSERT ON CONFLICT`: Vastbase rejects the unchanged-row guard. 2.4.5 writes the native statement without it and emulates guarded incremental windows with UPDATE + INSERT.
- `unsupported literal: TIME'...'`: a Dameng LogMiner ANSI TIME literal. 2.4.5 supports it; upgrade and restart CDC.
- `Skipping INSERT/UPDATE/DELETE row on schema.table: <reason>`: CDC deliberately skipped the row, so the target may miss that change. Act on the reason; do not retry blindly.
- `OUT_CLOB` / `OUT_BLOB` (Dameng) or "missing columns" skips on the panel: Dameng redo has no out-of-row LOB content — set `LOGMNR_PARSE_LOB=1` and `LOB_MAX_INROW_LEN=8000` for values up to 8 KB. On PostgreSQL, test_decoding can only print `unchanged-toast-datum` for a TOASTed value the UPDATE did not change; the default applies a partial update (only the carried columns, the large column keeps its target value), while a missing target row, INSERTs, key-moving UPDATEs and fan-out/Redis targets still skip and count — catch up with a single-table reload or a full load.
- "No-PK tables, baseline seeding only": the source really has no primary key, or metadata read the table under a different case and missed it. Check the key definition and the schema/table spelling; a genuinely keyless table is only seeded once.
- `large objects cannot be used in auto-commit mode` / `Unable to access lob stream` on a PostgreSQL metadata store: releases up to 2.5 stored `@Lob String` values as `oid`, which cannot be read outside a transaction. 2.6 converts the legacy columns to `text` at startup. Stop all instances before upgrading; `spring.datasource.hikari.auto-commit: false` is a temporary workaround and should be removed afterwards. See the PostgreSQL metadata upgrade section.
- Source `DATETIME(3)` becoming `DATETIME(6)`: MySQL-to-MySQL type mapping. The current version preserves the source precision and uses the full `information_schema.COLUMNS.COLUMN_TYPE` declaration (including `TIMESTAMP`, `TIME`, `ENUM`, `SET`, `BIT`, `GEOMETRY`); existing target columns are not altered automatically — rebuild the target table or wait for that column's next structural change.

## Dameng LogMiner skipped events and LOBs

"Unsupported events skipped" is the total, and it includes "changes skipped for missing columns"; do not add the two counters. For example, 5875 and 2035 means 2035 are LOB rows and about 3840 have other reasons.

- Read `Skipping <OP> row on <schema>.<table>: <reason>`. `unsupported literal` is an unparsed literal; `column ... not in binding` is redo/catalog mismatch; `where missing PK column` means the WHERE clause carried no primary key.
- The LOB table list shows per-table counts. With `LOGMNR_PARSE_LOB=0` (default), CLOB/BLOB appear as `OUT_CLOB`/`OUT_BLOB`. `CALL SP_SET_PARA_VALUE(1,'LOGMNR_PARSE_LOB',1)` plus `LOB_MAX_INROW_LEN=8000` (restart if needed) makes values up to 8 KB minable.
- LOB content above 8 KB or stored out of row is not in the archived redo; standard LogMiner cannot recover it. Split those tables into polling/ETL tasks, or move large LOBs to separate tables and keep a reference.
- `sync.cdc.logminer.missing-lob-policy=skip` keeps the old target value and counts the skip; `fail` stops at the first missing-column change.
- A LogMiner `PURGED` (ORA-01291) detail includes the resume SCN, mining start SCN (only when an open transaction or persisted resume floor widened the start), and the oldest continuous redo. If the oldest continuous redo is LATER than resume, retention is too short. If the oldest is EARLIER than resume but a file is still missing, it is an archive gap/deleted file/thread/resetlogs issue — raising retention will not help; check `V$ARCHIVED_LOG` continuity. If mining start is earlier than the oldest continuous redo, the archive covering an open transaction/resume floor was deleted and that transaction's earlier DML cannot be mined safely. Before ADD_LOGFILE/START_LOGMNR, Jync validates continuous coverage by thread/sequence/resetlogs and reports the missing SCN and next available sequence directly. Rows with `DELETED=YES` are not selected or counted in the floor; `oldestMineableScn` walks back from the newest redo and stops at the last gap. The CDC status panel shows the source archive floor and warns when it approaches or passes the position.

## MySQL auto-increment synced to Dameng

- On DM8, an **integer auto-increment column that is part of the primary key** uses native `AUTO_INCREMENT` (verified on 8.1.2.128). The target dictionary shows auto-increment; explicit source IDs are written as-is without `SET IDENTITY_INSERT`; the counter follows the largest explicit value (including multi-row INSERT and MERGE), so no post-load reseed is needed. An explicit 0 is treated as "generate a value", matching MySQL's default.
- Non-key auto-increment columns, or non-integer types (for example NUMBER identity from an Oracle-family source), keep the `SEQ_<table>_<column>` + `TRG_<table>_<column>` trigger emulation; not showing "auto-increment" in the dictionary is then expected. Existing tables are not converted automatically; recreate them and re-baseline to get the native attribute.
- DM rejects modifying an `AUTO_INCREMENT` column (`attempt to modify auto-increment column`, error -2664), so a type change on such a column fails and stays in the change log; recreate the target table (or change it by a target-side method DM allows) instead of retrying MODIFY. Do not recommend native DM IDENTITY: explicit ID inserts are rejected.
- If the SEQ/TRG objects are missing, check whether Sync structure is enabled, whether the target table was pre-created with structure sync off, whether the MySQL AUTO_INCREMENT flag was read from metadata, and whether this is an old baseline. Rebuild the baseline to reload.
- Target identifier case is selected under the project's sync options ("Target identifier case"): follow the target default (Oracle/Dameng/YashanDB fold bare names to upper case; others keep the source spelling), keep source case, upper case, or lower case. It applies to target tables, columns, indexes and view/routine names, never to the source or the target schema. Existing target objects are not renamed — recreate/rebuild the baseline; when the target already has a table differing only by case (on case-sensitive targets such as Oracle/Dameng/YashanDB/PostgreSQL), Jync adopts that physical spelling for DDL/DML instead of creating a second table; table/column collisions after conversion are still blocked; view/routine body identifiers, identifiers inside complex DDL shapes in manual tasks, and override statements are not rewritten automatically (ordinary ALTER column clauses and simple index names/column lists do follow the policy; otherwise use conversion review or write that DDL manually). ETL tasks and Kafka/Redis event/cache targets ignore this setting (table name mapping still applies). Do not suggest changing a global DM parameter to lowercase.

## LogMiner ORA-01291 keeps failing after rebuilds

- Do not blame retention first: three days of archives with a baseline that takes minutes means retention is not the cause. `ORA-01291: missing logfile` means an archive covering the resume SCN is absent or inaccessible.
- If the deployed build selects only `DEST_ID = 1` while the local archive copy is on `DEST_ID = 2` (destination 1 is standby/remote), Jync cannot see it and reports a missing file. The current implementation reads all destinations, deduplicates by thread+sequence and prefers the local copy; still verify the files exist after deploying such a build.
- Check `V$ARCHIVED_LOG`: `DEST_ID`, `DELETED`, `STATUS`, sequence continuity and whether each `NEXT_CHANGE#` equals the next `FIRST_CHANGE#`; also require a row with `FIRST_CHANGE# <= resume AND NEXT_CHANGE# > resume`. If none exists, the anchor is not covered (archive gap or resetlogs/incarnation); rebuilding cannot recover it. Every RAC thread must be continuous.
- The current implementation checks whether the anchor is covered by an archived log or CURRENT redo before marking the baseline done, so a source gap fails early with a clear message instead of a later ORA-01291.
- When RMAN purges archives daily, retention must cover the full baseline plus idle/down windows and the longest open transaction; do not run an unbounded `DELETE ARCHIVELOG ALL`, and make sure `BACKED UP n TIMES` does not leave holes in the middle of a thread's sequence chain. Jync refreshes and retries once when an archive disappears between discovery and ADD_LOGFILE; logs that are genuinely gone are never skipped.
- Fix by restoring missing archives, or after confirming they are unnecessary run `CROSSCHECK` + `DELETE EXPIRED` to clear stale control-file rows, then rebuild. Logs that are truly gone cannot be recovered incrementally; re-run a full baseline and keep enough retention afterwards.
- `LogMiner cannot add archive file '<path>' (missing, deleted or not locally accessible on the source)` names the exact file Jync tried to add. Check that path's `DEST_ID`/`STANDBY_DEST` (standby/remote copies are unreadable), `DELETED`/`STATUS` and local existence; a continuous SCN list in `V$ARCHIVED_LOG` is not sufficient if the selected destination is remote.

## Same-family sync keeps native types

Within one family the target keeps the source column's native type instead of falling back to a portable type; across families the portable mapping still applies (for example JSON becomes TEXT/CLOB when the target has no equivalent).

- MySQL → MySQL: uses `COLUMN_TYPE`, keeping `UNSIGNED`, `ENUM/SET`, `BIT(n)`, `GEOMETRY`, time precision, `TEXT/BLOB` variants and `JSON`; `TIMESTAMP` lands as same-precision `DATETIME(p)`. BIT is written as a number and GEOMETRY as bytes.
- PostgreSQL family: `JSON/JSONB` is kept on every PG-family product; `uuid`, `interval`, network types, `xml` and common arrays are kept on native PG, openGauss, GaussDB, Kingbase and HighGo. Same-family also keeps `text`, unconstrained `numeric`, `money`, `varbit`, `timetz` (with offset) and time precision; fixed `bit(n)` lands as `BOOLEAN`/integer. Vastbase and OSCAR keep only JSON natively; arrays cover common scalar elements.
- Oracle → Oracle: `NUMBER/NUMERIC/DECIMAL`, `DATE`, `NCHAR/NVARCHAR2`, `FLOAT`, `TIMESTAMP` (with zone forms) and `XMLTYPE`.
- Oracle → Dameng: `NUMBER/NCHAR/NVARCHAR2/FLOAT/TIMESTAMP/XMLTYPE`; source `DATE` becomes `TIMESTAMP` to keep the time of day. Same-family Dameng/Yashan native `VARCHAR(n)` keeps length and CHAR/BYTE semantics; only cross-family uses `VARCHAR(n CHAR)/CLOB`.
- DB2 → DB2: `TIMESTAMP/TIME` fractional seconds and `DECFLOAT(16/34)`; `XML`, `GRAPHIC/VARGRAPHIC/DBCLOB` still use the portable landing.
- SQL Server → SQL Server: `UNIQUEIDENTIFIER`, `MONEY/SMALLMONEY`, the `DATETIME` family, precision-bearing `DATETIME2/DATETIMEOFFSET/TIME`, lengthed `VARCHAR/NVARCHAR/VARBINARY`, fixed `CHAR/NCHAR/BINARY`, `TEXT/NTEXT/IMAGE`.
- These rules apply to newly created targets only; existing columns are not altered automatically. After an upgrade, rebuild the target table and re-baseline if it still has the old type, rather than altering only part of it by hand.

## Target identifier case and type precision

- On Vastbase and other PG-family targets with `lower_case_column_names`, quoted columns may be stored lower-case. 2.4.5 reads the target catalog's actual spelling before writing.
- For quoted lower-case Dameng tables/views/procedures, metadata lookups now try the reported spelling first and then fall back to upper case, so comments, view/procedure definitions and trigger-based auto-increment detection (DM ALL_TRIGGERS uses STATUS=Y and has no TRIGGER_TYPE) are not lost.
- MySQL-to-MySQL keeps `DATETIME`/`TIME` precision and the original `TEXT`/`BLOB`/`JSON`/`BINARY` types; cross-family sources still widen to avoid truncation.
- These rules apply to newly created targets only; existing columns are not altered automatically.

## Cross-schema rewrite for views and routines

When the source and target schemas differ (for example `public` → `app`), schema sync rewrites the source schema qualifier in view, function, procedure and package bodies after automatic conversion, so the object references the tables in the target schema.

- Only the first qualifier segment is rewritten: `public.orders.id` → `app.orders.id`; a column or alias named `public` is never touched.
- Bare identifiers, double quotes, MySQL backticks with backslash escapes, MySQL `#` comments, SQL Server brackets and PostgreSQL `$tag$` bodies (recursively rewritten inside) are recognised.
- Contents of single-quoted strings and comments are left alone; no rewrite happens when the schemas are equal.
- A saved DDL override runs verbatim and is not rewritten; its header schema must equal the project's target schema, or schema sync refuses to run it and explains why.
- When automatic conversion of the view or routine is judged unsafe, Jync refuses it and lists the reasons; the rewrite does not bypass that safety check. Edit the source object or provide an override instead.

## Upgrading and compatibility notes

- **H2 upgrades**: the embedded H2 is 2.3.232 (write format 3); since v2.8.0 the H2 2.1 legacy engine and first-boot migrator are no longer bundled. A store still in 2.1 format must first be started once with v2.7.2–v2.7.6 to auto-migrate, or exported as a config package from the old release and imported into the new one; a 2.3-format store can replace the jar directly.
- **The metadata schema evolves on first start** (`ddl-auto: update`); back up the metadata database and the `data/` directory first. Rolling upgrades: drain -> replace -> confirm ACTIVE -> next node.
- **Metadata store choices**: embedded H2 (zero dependencies) or an external MySQL / PostgreSQL / Oracle / Dameng / GaussDB / YashanDB / KingbaseES. Moving from embedded H2 to an external store goes through the config-package export / import - changing the connection string alone does not migrate data.
- **Fast-path switches**: `sync.pg-copy-baseline`, `sync.mssql-bulk-baseline`, `sync.oracle-direct-path-baseline` (must be off when the Oracle target has INSERT triggers). Small tables (<= `sync.small-table-fast-path-rows`) replay whole on retry - no mid-table resume.
- **After a security policy takes effect**: five failed TOTP attempts lock for 15 minutes across sessions; an admin password reset revokes all of that user's API tokens; after applying the classified-protection baseline, existing accounts must change their password on next sign-in.
- **Kafka sources**: the target must be JDBC or Redis; the consumer group advances only after the target transaction commits (at-least-once).
- **Missed cron triggers and multi-instance**: ETL / migration triggers missed while stopped are caught up at most once at startup (`sync.misfire-catchup-hours`, default 24h, 0 disables); ETL and dedicated migrations take a database lease in multi-instance deployments - one executor per task.
- **Target table types**: new target tables are created from the full source column declaration (complete MySQL declarations, PG special types and arrays, Oracle XMLTYPE, SQL Server native types); existing target columns are not altered automatically.

## Docker deployment and ARM64

- Official images support **linux/amd64 (x86_64)** and **linux/arm64 (aarch64)**. `aarch64` is ARM64, not a third architecture; Docker calls it `arm64`, while 32-bit ARM is `arm/v7`.
- On a machine where `uname -m` prints `aarch64`, run `docker pull vfaner/jync:latest` and Docker selects the arm64 image automatically. Do not force `--platform linux/amd64`; that uses QEMU and can produce `exec format error` or severe slowdown.
- Kylin V10 aarch64 (kernel 4.19) can run Jync, but Docker or containerd must actually be installed; a supported kernel alone is not enough. Podman can run the same image.
- If Docker Hub is unreachable, use `ghcr.io/vfaner/jync:latest`. For fully offline hosts, `docker save` / `docker load` on another machine, or run `jync.jar` with a JDK 17 aarch64 build.
- On Kylin or SELinux, use named volumes or add `:Z` to bind mounts so the container can write `/app/data` and `/app/logs`.
- Default accounts are `admin / 123456` (plus `ops` and `view`); the first login forces a password change.

## Two-hop relay across isolated zones

When the source and target sit in two networks that cannot reach each other, two Jync instances can meet at a staging database in the DMZ:

- Hop 1 (Jync A): source → staging, as an ordinary sync project using log-based capture on the source. Hop 2 (Jync B): staging → target, treating the staging database's own binlog/WAL as the source log. The staging database is a full copy of the data, not a queue and not Jync's metadata store.
- Prerequisites: the staging database supports log-based capture; staging tables keep the source table names, column names and primary keys (so hop 2 can apply idempotent upserts); size the staging database for the full source; each Jync uses its own metadata database; source credentials stay in zone A and target credentials in zone B.
- Start order: hop 1 baseline + CDC → verify staging → hop 2 baseline + CDC → verify the target → cut over. End-to-end lag is the sum of both hops.
- Deletes and truncate must be enabled on both hops. Do column cleansing or masking on the last hop only; an irreversible mask on hop 1 turns the staging copy into a masked dataset.
- DDL is two-phase: a hop-1 change-log todo → execute it on A into staging → staging's binlog carries the DDL → execute it on B into the target. Nullable `ADD COLUMN` can be auto-applied on both hops; do not run DDL manually from a client without a default schema, or the binlog event may carry no database name and hop 2 will skip it.
- Monitor both hops separately; the staging binlog retention decides how long hop 2 can be down before it needs a re-baseline.
- For multi-instance layouts, each zone can run its own cluster; the staging database becomes a shared cross-zone dependency and needs its own high availability. Each hop holds its own project lease.
- Full steps, a troubleshooting table and the measured results are in `docs/relay-staging.md`.

## One source, many targets (fan-out)

- **Supported sources**: log-based capture only (MySQL binlog, PostgreSQL logical decoding, Oracle / Dameng LogMiner, SQL Server CDC, YashanDB YStream). Polling and full-compare have no fan-out runner; a Redis cache target cannot be the primary target, and Kafka / RocketMQ targets can only be additional business sinks, never the primary.
- **How to configure**: on the project form, pick several targets in the single target box — the first chip is the primary, the rest are extras; the Kafka / RocketMQ business-sink checkboxes add MQ targets. Extra database targets must be connections the caller can edit (a direct POST naming someone else's connection is refused), with the TARGET role, and must not be the source or primary target. Changing the list requires the project to be stopped; adding a target clears the shared anchor so the next start re-runs the baseline for every target.
- **How many**: 20 by default (1 primary + extra JDBC targets + Kafka / RocketMQ targets); `sync.fanout.max-targets` (2–100) raises it, and an administrator can change it through the AI assistant. Later saves only; running projects are not stopped.
- **Baseline**: the source is read once and rows are fanned out; keyless tables are skipped; each JDBC target creates its own tables and each MQ target receives `SNAPSHOT` events. The baseline waits up to 5 minutes for each target to acknowledge the snapshot; after the timeout capture starts anyway, only acknowledged targets get the "baseline done" progress mark, and the lagging target's spool retains the snapshot and later events until it catches up. A 2 GB spool or a corrupt record stops that target and requires a re-baseline on the next start.
- **DDL**: not applied automatically by default (same as single-target; it opens a change-log task). A single-target project may enable "Auto-add nullable CDC columns"; fan-out still requires manual execution. When an administrator runs the statement from the change log, it is rewritten for each JDBC target (schema, quoting, table mapping) and executed there; Kafka / RocketMQ targets have no table structure and do not participate, and a failing JDBC target is named on the task and the task stays retryable. "Replay missing rows" also replays into every JDBC target. Cross-engine syntax differences must be adjusted by hand.
- **Auto-sync new tables**: enabling the switch snapshots the source table list immediately; only tables created afterwards count as new (a table that existed before the switch stays unselected and must be ticked by hand), and only tables with a primary key are added. Kafka/Redis event targets are not supported. While running, MySQL binlog checks at start/reconnect; PG, LogMiner, SQL Server and YStream scan every minute. Oracle tables get ALL COLUMN LOGGING automatically (needs ALTER privilege); Dameng is covered by its system parameter; SQL Server creates a capture instance reusing the role of an existing one; YStream adds the table to the running service after enabling supplemental logging. An extra target creates and reloads the table on its first change.
- **Target self-heal**: a missing **table** on an extra JDBC target is recreated from the source structure, reloaded and the buffered transaction replayed; Kafka has no table structure and needs no repair; a missing **column** is not repaired automatically — that worker stops, the backlog grows, and a replay happens after the column is aligned manually. Hitting the spool cap or an undecodable record is fatal for the run and requires a re-baseline next start.
- **Event transport**: task detail → sync options → internal event queue. It is only for Jync capture → target workers and is not the Kafka business sink:
  - Local queue (default): `data/fanout/<project id>/<target id>.log`, 2 GB cap per target, no external dependency; a full spool or an undecodable record stops that target for the run, writes a `.failed` marker, and requires a re-baseline on the next start;
  - Redis Stream: pick a configured **single-node** Redis target (the same connection and encrypted password the cache projection uses). One stream `jync:fanout:<project id>:events` per project, one consumer group per target, transaction-level ACK, pending entries re-read after a worker restart; a failed XACK stops the worker and replays from the PEL instead of pretending success. A group created for a run that will publish a baseline starts at the stream tail (the baseline republishes what the target needs); a normal resume still creates groups at the head and replays the backlog. Cluster targets are not supported; the stream is not trimmed by default — monitor with `XINFO STREAM`. `sync.fanout.redis-max-len` (0 = off) enables an approximate MAXLEN; trimming only runs when every active target has acknowledged the last published event, so unread events are never trimmed away.
  - Deleting a project, switching back to the local queue, or changing the Redis target deletes the whole stream; removing some targets runs XGROUP DESTROY for their groups. Cleanup is best-effort. Trimming is group-ack aware, so it cannot drop unread events; still size the cap for the slowest target and monitor XINFO.
  - Multi-instance / cross-node deployments must use Redis (or a shared data directory); otherwise undelivered events in a node-local spool are invisible after a failover.
## Fan-out delivery, positions and troubleshooting

- **Performance**: one source log stream, one baseline read, one catalog scan a minute and one metadata read per table — independent of target count; target writes run in parallel. Costs sit on Jync and the targets: one worker, one pool seat and one queue/consumer group per JDBC target, and one worker plus producer per Kafka target. For 20 targets check each JDBC target's `max_connections` and the spool disk cap (2 GB per JDBC target). Change-log and per-table change counts are claimed once per source transaction, so they do not multiply by target count.
- **Positions**: the detail page shows each JDBC/Kafka target's name, file:offset / LSN / SCN, applied transactions, the worker's last error and spool backlog. Positions are display/diagnostic state, written at most once a second per target; recovery uses the transport's acknowledged offset. A backlog that only grows with a worker error means that target cannot accept writes — read the table/column named in the error.
- **Troubleshooting**: one target behind — backlog and worker error (for Kafka also topic existence, SASL/SSL and broker limits); all targets behind — source log/network and capture error; no data after adding a target — the project must have been stopped so the baseline re-ran; Redis transport won't start — the selected Redis target must be reachable and not a cluster.
