package com.qqmu.jync.service.cdc;

import java.sql.SQLException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.IntSupplier;

import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.service.kafka.KafkaCdcTargetTransaction;
import com.qqmu.jync.service.kafka.KafkaClients;
import com.qqmu.jync.service.kafka.KafkaTargetService;
import com.qqmu.jync.service.projection.redis.RedisCdcTargetTransaction;
import com.qqmu.jync.service.projection.redis.RedisProjectionWriter;
import com.qqmu.jync.service.projection.redis.RedisRowSerializer;
import com.qqmu.jync.service.projection.redis.RedisTargetService;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * Opens the target-side write handle for one CDC transaction, dispatching on the project's
 * target kind — the one place that knows a cache target is not a JDBC target.
 *
 * <p>One instance belongs to one consumer run: it carries that run's counters and statement
 * timeout, so the transactions it opens feed the same stats the stream handler updates.
 *
 * <p>The two-argument constructor is the JDBC-only form that hand-built consumers and their tests
 * use. A Redis project can only be served by the four-argument form the manager builds; asking a
 * JDBC-only factory for one is a wiring bug and throws rather than borrowing a JDBC connection,
 * which would write the rows nowhere and still let the consumer advance the position.
 */
public class CdcTargetTransactionFactory {

    private final CdcRuntimeStats stats;
    private final int queryTimeoutSeconds;
    private final RedisTargetService redisTargets;
    private final RedisProjectionWriter redisWriter;
    /** Live {@code sync.batch-size}; the system settings page may change it while running. */
    private final IntSupplier batchSize;
    /**
     * "database.table" -> column names seen by earlier transactions of this run, HASH mode only.
     * Transaction-scoped state could never see a layout change (a DDL cannot run inside one
     * CDC transaction); this factory lives exactly as long as the run, so it can.
     */
    private final Map<String, Set<String>> hashColumnsByTable = new ConcurrentHashMap<>();
    /** Bindings already validated against the HASH layout history (per-run fast path). */
    private final Map<CdcTableBinding, Boolean> hashCheckedBindings = new ConcurrentHashMap<>();
    /**
     * Table name -> compiled column rules, shared by every MQ/Redis transaction of this run.
     * Those transactions live for one source transaction, so compiling the rules per
     * transaction re-read every rule and recompiled every REGEX_REPLACE pattern.
     */
    private final Map<String, com.qqmu.jync.service.sync.ColumnCleanser> cleansersByTable =
            new ConcurrentHashMap<>();
    /**
     * Table name -> Redis value serializer, shared by every Redis transaction of this run.
     * The serializer holds the resolved field mapping/name cache for one source table, so
     * rebuilding it per source transaction would repeat that setup on every commit.
     */
    private final Map<String, RedisRowSerializer> redisSerializersByTable =
            new ConcurrentHashMap<>();
    /** Resolved for the life of this run: a target edit requires a consumer restart. */
    private volatile RedisTarget cachedRedisTarget;
    /** Opt-in run-scoped target connection (see {@link #setScopedConnection}). */
    private boolean scopedConnection;
    private volatile java.sql.Connection scopedTarget;
    private volatile boolean scopedBroken;
    /** nanoTime of the last borrow; an idle handle is probed before reuse. */
    private volatile long scopedLastUsedNanos;
    /** Applier reused by the sequential scoped path so prepared statements survive commits. */
    private CdcEventApplier scopedApplier;
    /**
     * Oracle/PostgreSQL-sized multi-table transactions write JDBC targets table-parallel on
     * one source slot (see {@link ParallelJdbcApplySession}). Disabled by default so tests
     * and hand-built factories keep the single-connection path until explicitly enabled.
     */
    private boolean parallelApply;
    private int parallelApplyWorkers = 1;
    private long parallelApplyCooldownMs = 60_000L;
    private volatile ParallelJdbcApplySession parallelSession;
    private volatile SyncContext parallelSessionContext;

    /** Opt-in: hold one target JDBC connection for the consumer run, committing per tx. */
    public void setScopedConnection(boolean enabled) {
        this.scopedConnection = enabled;
    }

    /**
     * Opt-in: apply a transaction's independent tables concurrently on worker connections.
     * The source slot/position stay single; worker count above the connection pool simply
     * queues or falls back to the sequential path.
     */
    public void setParallelApply(boolean enabled, int workers) {
        setParallelApply(enabled, workers, 60_000L);
    }

    public void setParallelApply(boolean enabled, int workers, long cooldownMs) {
        this.parallelApply = enabled && workers > 1;
        this.parallelApplyWorkers = Math.max(1, workers);
        this.parallelApplyCooldownMs = Math.max(0L, cooldownMs);
    }

    private java.sql.Connection scopedConnection(SyncContext ctx) throws SQLException {
        long now = System.nanoTime();
        java.sql.Connection current = scopedTarget;
        if (current != null && !scopedBroken
                && CdcConnectionLiveness.isUsable(current, scopedLastUsedNanos, now)) {
            scopedLastUsedNanos = now;
            return current;
        }
        CdcEventApplier applier = scopedApplier;
        if (applier != null) {
            applier.closeCachedStatements();
        }
        scopedTarget = null;
        scopedLastUsedNanos = 0L;
        closeQuietly(current);
        java.sql.Connection opened = ctx.getConnectionProvider().open(ctx.getTargetConfig());
        scopedTarget = opened;
        scopedBroken = false;
        scopedLastUsedNanos = System.nanoTime();
        return opened;
    }

    /** Releases the run-scoped connections and apply workers; called on stop. */
    public void closeScoped() {
        CdcEventApplier applier = scopedApplier;
        scopedApplier = null;
        if (applier != null) {
            applier.closeCachedStatements();
        }
        java.sql.Connection current = scopedTarget;
        scopedTarget = null;
        scopedLastUsedNanos = 0L;
        closeQuietly(current);
        ParallelJdbcApplySession session = parallelSession;
        parallelSession = null;
        parallelSessionContext = null;
        if (session != null) {
            session.close();
        }
    }

    private static void closeQuietly(java.sql.Connection connection) {
        if (connection == null) {
            return;
        }
        try {
            connection.close();
        } catch (SQLException | RuntimeException ignored) {
            // Teardown is best-effort; the pool/connection is being discarded anyway.
        }
    }

    private volatile Long cachedRedisTargetId;
    private volatile KafkaTarget cachedKafkaTarget;
    private volatile Long cachedKafkaTargetId;


    /**
     * Statements, bind types and column rules shared by every transaction of this run. Built
     * on the first JDBC transaction — the factory is constructed before the run's context
     * exists — and keyed by binding identity, so a DDL-rebuilt binding gets a fresh plan.
     */
    private volatile CdcWritePlanCache writePlans;

    /**
     * Fan-out runtimes of this node; when one is registered for the project, the transaction
     * becomes a publisher and every target applies it through its own worker. Null in
     * hand-built factories/tests, which keeps the direct-write path.
     */
    private final com.qqmu.jync.service.fanout.FanoutRuntimeRegistry fanoutRuntimes;
    private final KafkaTargetService kafkaTargets;
    private final KafkaClients kafkaClients;
    /** Optional; hand-built factories only serve Kafka/JDBC/Redis. */
    private com.qqmu.jync.service.kafka.RocketMqClients rocketMqClients;

    public CdcTargetTransactionFactory(CdcRuntimeStats stats, int queryTimeoutSeconds) {
        this(stats, queryTimeoutSeconds, null, null, null, null, null, null);
    }

    public CdcTargetTransactionFactory(CdcRuntimeStats stats, int queryTimeoutSeconds,
                                       IntSupplier batchSize) {
        this(stats, queryTimeoutSeconds, null, null, null, batchSize, null, null);
    }

    public CdcTargetTransactionFactory(CdcRuntimeStats stats, int queryTimeoutSeconds,
                                       RedisTargetService redisTargets,
                                       RedisProjectionWriter redisWriter) {
        this(stats, queryTimeoutSeconds, redisTargets, redisWriter, null, null, null, null);
    }

    public CdcTargetTransactionFactory(CdcRuntimeStats stats, int queryTimeoutSeconds,
                                       RedisTargetService redisTargets,
                                       RedisProjectionWriter redisWriter,
                                       com.qqmu.jync.service.fanout.FanoutRuntimeRegistry
                                               fanoutRuntimes) {
        this(stats, queryTimeoutSeconds, redisTargets, redisWriter, fanoutRuntimes, null, null, null);
    }

    public CdcTargetTransactionFactory(CdcRuntimeStats stats, int queryTimeoutSeconds,
                                       RedisTargetService redisTargets,
                                       RedisProjectionWriter redisWriter,
                                       com.qqmu.jync.service.fanout.FanoutRuntimeRegistry
                                               fanoutRuntimes,
                                       IntSupplier batchSize,
                                       KafkaTargetService kafkaTargets,
                                       KafkaClients kafkaClients) {
        this.stats = stats;
        this.queryTimeoutSeconds = queryTimeoutSeconds;
        this.redisTargets = redisTargets;
        this.redisWriter = redisWriter;
        this.fanoutRuntimes = fanoutRuntimes;
        this.batchSize = batchSize;
        this.kafkaTargets = kafkaTargets;
        this.kafkaClients = kafkaClients;
    }

    /** Convenience constructor for callers that only need a Kafka target, mostly tests. */
    public CdcTargetTransactionFactory(CdcRuntimeStats stats, int queryTimeoutSeconds,
                                       KafkaTargetService kafkaTargets,
                                       KafkaClients kafkaClients) {
        this(stats, queryTimeoutSeconds, null, null, null, null, kafkaTargets, kafkaClients);
    }

    /** Injected by the consumer manager; unit-built factories leave it null. */
    public void setRocketMqClients(com.qqmu.jync.service.kafka.RocketMqClients rocketMqClients) {
        this.rocketMqClients = rocketMqClients;
    }

    /**
     * Whether this project's live target(s) asked for complete UPDATE pre-images. JDBC/Redis
     * targets and fan-out projects without an MQ target with {@code includeBefore} return false,
     * so the capture engines stay on their original key-only old-image path.
     */
    public boolean wantsBefore(Project project) {
        if (project == null) {
            return false;
        }
        com.qqmu.jync.service.fanout.FanoutRuntime fanout =
                fanoutRuntimes == null ? null : fanoutRuntimes.get(project.getId());
        if (fanout != null) {
            return fanout.wantsBeforeImage();
        }
        KafkaTarget target = kafkaTarget(project);
        return target != null && target.isIncludeBefore();
    }

    /**
     * Effective before-image byte cap of the target(s) that opted into before, or 0 when
     * there is no cap / no opt-in. Lets the capture side drop a single huge old value before
     * buffering it instead of retaining a payload the target will omit anyway.
     */
    public int beforeImageMaxBytes(Project project) {
        if (project == null) {
            return 0;
        }
        com.qqmu.jync.service.fanout.FanoutRuntime fanout =
                fanoutRuntimes == null ? null : fanoutRuntimes.get(project.getId());
        if (fanout != null) {
            return fanout.beforeImageMaxBytes();
        }
        KafkaTarget target = kafkaTarget(project);
        return target != null && target.isIncludeBefore()
                ? target.effectiveBeforeMaxBytes() : 0;
    }

    private KafkaTarget kafkaTarget(Project project) {
        if (project.getTargetKindOrDefault() != SyncTargetKind.KAFKA) {
            return null;
        }
        Long targetId = project.getTargetKafkaId();
        if (targetId == null) {
            return null;
        }
        KafkaTarget target = cachedKafkaTarget;
        if (target == null || !targetId.equals(cachedKafkaTargetId)) {
            target = kafkaTargets == null ? null
                    : kafkaTargets.find(targetId).orElse(null);
            if (target != null) {
                cachedKafkaTarget = target;
                cachedKafkaTargetId = targetId;
            }
        }
        return target;
    }

    public CdcTargetTransaction open(Project project, SyncContext ctx) throws SQLException {
        if (project != null) {
            CdcDdlAutoExecutor.awaitPending(project.getId());
        }
        com.qqmu.jync.service.fanout.FanoutRuntime fanout =
                fanoutRuntimes == null ? null : fanoutRuntimes.get(project.getId());
        if (fanout != null) {
            return new com.qqmu.jync.service.fanout.FanoutTargetTransaction(
                    fanout.transport());
        }
        if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
            if (redisTargets == null || redisWriter == null) {
                throw new IllegalStateException("Redis CDC targets need the Redis target and"
                        + " projection beans; this factory was built for JDBC only");
            }
            RedisTarget redisTarget = cachedRedisTarget;
            Long redisId = project.getTargetRedisId();
            if (redisTarget == null || redisId == null
                    || !redisId.equals(cachedRedisTargetId)) {
                if (redisId == null) {
                    throw new IllegalStateException("Redis target is not configured for"
                            + " project " + project.getId());
                }
                redisTarget = redisTargets.find(redisId).orElseThrow(() ->
                        new IllegalStateException("Redis target " + redisId
                                + " no longer exists"));
                cachedRedisTarget = redisTarget;
                cachedRedisTargetId = redisId;
            }
            return new RedisCdcTargetTransaction(ctx, redisTarget, redisWriter, stats,
                    hashColumnsByTable, cleansersByTable, hashCheckedBindings,
                    redisSerializersByTable);
        }
        if (project.getTargetKindOrDefault() == SyncTargetKind.KAFKA) {
            Long targetId = project.getTargetKafkaId();
            KafkaTarget target = targetId == null ? null : cachedKafkaTarget;
            if (target == null || targetId == null || !targetId.equals(cachedKafkaTargetId)) {
                target = targetId == null || kafkaTargets == null ? null
                        : kafkaTargets.find(targetId).orElse(null);
                if (target != null) {
                    cachedKafkaTarget = target;
                    cachedKafkaTargetId = targetId;
                }
            }
            if (target != null
                    && target.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ) {
                if (rocketMqClients == null) {
                    throw new IllegalStateException("RocketMQ CDC targets need the RocketMQ"
                            + " client bean; this factory was built without it");
                }
                return new com.qqmu.jync.service.kafka.RocketMqCdcTargetTransaction(
                        ctx, target, rocketMqClients.producer(target), stats, cleansersByTable);
            }
            if (kafkaTargets == null || kafkaClients == null) {
                throw new IllegalStateException("Kafka CDC targets need the Kafka target and"
                        + " client beans; this factory was built without them");
            }
            if (target == null) {
                throw new IllegalStateException("Kafka target is not configured for project "
                        + project.getId());
            }
            return new KafkaCdcTargetTransaction(ctx, target,
                    kafkaClients.producer(target), stats, cleansersByTable);
        }
        if (parallelApply && parallelApplyWorkers > 1) {
            return parallelSession(ctx).openTransaction();
        }
        if (scopedConnection) {
            java.sql.Connection scoped = scopedConnection(ctx);
            CdcEventApplier applier = scopedApplier;
            if (applier == null) {
                applier = new CdcEventApplier(ctx, stats, queryTimeoutSeconds, writePlans(ctx),
                        true, batchSize);
                scopedApplier = applier;
            }
            return new JdbcCdcTargetTransaction(scoped, applier, () -> scopedBroken = true);
        }
        return new JdbcCdcTargetTransaction(ctx, stats, queryTimeoutSeconds, writePlans(ctx),
                batchSize);
    }

    private ParallelJdbcApplySession parallelSession(SyncContext ctx) {
        ParallelJdbcApplySession session = parallelSession;
        if (session != null && parallelSessionContext == ctx) {
            return session;
        }
        synchronized (this) {
            if (parallelSession == null || parallelSessionContext != ctx) {
                parallelSession = new ParallelJdbcApplySession(ctx, stats, queryTimeoutSeconds,
                        writePlans(ctx), batchSize, parallelApplyWorkers, scopedConnection,
                        parallelApplyCooldownMs);
                parallelSessionContext = ctx;
            }
            return parallelSession;
        }
    }

    /**
     * The run's statement cache, created once. One consumer drives its transactions from a
     * single thread, so the plain check-then-set cannot race in production; it stays
     * assignment-safe for a hand-built caller that opens transactions from two threads.
     */
    CdcWritePlanCache writePlans(SyncContext ctx) {
        CdcWritePlanCache current = writePlans;
        if (current == null) {
            current = new CdcWritePlanCache(ctx);
            writePlans = current;
        }
        return current;
    }
}
