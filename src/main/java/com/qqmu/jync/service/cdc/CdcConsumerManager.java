package com.qqmu.jync.service.cdc;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncTaskRepository;
import com.qqmu.jync.service.CaptureStrategyParser;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.kafka.KafkaClients;
import com.qqmu.jync.service.kafka.KafkaTargetService;
import com.qqmu.jync.service.projection.redis.RedisProjectionWriter;
import com.qqmu.jync.service.projection.redis.RedisTargetService;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * Owns the CDC consumer threads of this node (task book B6/B7): one long-lived thread per
 * BINLOG_CDC project, guarded by the project's daemon lease.
 *
 * <p>Three entry points, all idempotent, all safe to call from any thread:
 * <ul>
 *   <li>{@link #ensureStarted} — UI start / bootstrap / reconcile / supervise takeover.</li>
 *   <li>{@link #ensureStopped} — UI stop / strategy switch / disable; joins the consumer
 *       so that when it returns, the old stream can no longer write (Review Focus #5).</li>
 *   <li>{@link #supervise} — the periodic convergence tick every node runs. This is the
 *       failover engine: a dead node's leases expire (≤ 30s), the next tick (≤ 10s) grabs
 *       them and launches consumers — total takeover &lt; 60s (acceptance B⑤).</li>
 * </ul>
 *
 * <p>A project parked in ERROR (fatal CDC failure, B7) is never restarted automatically —
 * on any node. The hat is lifted only by a human "rebuild baseline" (Task 17) going
 * through {@code taskStore.markCdcRunning}.
 */
@Slf4j
@Service
public class CdcConsumerManager {

    /**
     * Starts a consumer on its own thread and returns the STARTED thread so the manager
     * can join it later. Injectable for tests (a fake can hand back a thread that never
     * ran, or a recording spy); the default marks the thread daemon so a stuck consumer
     * can never block JVM exit.
     */
    @FunctionalInterface
    public interface ConsumerStarter {
        Thread start(Runnable consumer, String threadName);
    }

    private static final ConsumerStarter DEFAULT_STARTER = (consumer, threadName) -> {
        Thread t = new Thread(consumer, threadName);
        t.setDaemon(true);
        t.start();
        return t;
    };

    /** One live consumer of this node: its stop handle, its thread (for join) and its stats. */
    private static final class Registration {
        final ManagedCdcConsumer consumer;
        final Thread thread;
        final CdcRuntimeStats stats;
        /**
         * The lease this consumer runs under. Kept here so a dead thread's handle can be
         * released even when the consumer never reached its own finally block; closing it
         * twice is a no-op (see {@link SyncLockService.LockHandle#close}).
         */
        final SyncLockService.LockHandle lock;
        /** Owns the run-scoped target connection when the opt-in is enabled. */
        final CdcTargetTransactionFactory targetTransactions;

        Registration(ManagedCdcConsumer consumer, Thread thread, CdcRuntimeStats stats,
                     SyncLockService.LockHandle lock,
                     CdcTargetTransactionFactory targetTransactions) {
            this.consumer = consumer;
            this.thread = thread;
            this.stats = stats;
            this.lock = lock;
            this.targetTransactions = targetTransactions;
        }
    }

    private final ProjectRepository projectRepository;
    private final SyncTaskRepository taskRepository;
    private final SyncLockService lockService;
    private final SyncContextFactory contextFactory;
    private final BinlogClientFactory clientFactory;
    private final CdcPositionStore positionStore;
    private final CdcBaselineService baselineService;
    private final SyncTaskStore taskStore;
    private final SyncStateWriter stateWriter;
    private final DataSourceManager dataSourceManager;
    private final SyncProperties properties;
    private final ConsumerStarter starter;
    private final LogMinerSessionFactory logMinerSessionFactory;
    private final YStreamClientFactory yStreamClientFactory;
    private final YStreamServiceLifecycle yStreamLifecycle;
    private final RedisTargetService redisTargets;

    /**
     * Raised transaction-buffer limits: cleared when a consumer starts or stops so a manual
     * restart begins from the configured limits. Optional for hand-built manager tests.
     */
    @Autowired(required = false)
    private CdcBudgetEscalation budgetEscalation;
    /** Optional so hand-built manager tests keep the old constructor; Spring injects it. */
    @Autowired(required = false)
    private FanoutCdcConsumerFactory fanoutFactory;
    /** Optional for the same reason: tests that never fan out keep the direct-write path. */
    @Autowired(required = false)
    private com.qqmu.jync.service.fanout.FanoutRuntimeRegistry fanoutRuntimes;
    private final RedisProjectionWriter redisProjectionWriter;
    /** Optional so hand-built manager tests keep the old constructor; Spring injects them. */
    @Autowired(required = false)
    private KafkaTargetService kafkaTargets;
    @Autowired(required = false)
    private KafkaClients kafkaClients;
    @Autowired(required = false)
    private com.qqmu.jync.service.kafka.RocketMqClients rocketMqClients;
    /**
     * Target-table repair handed to every engine it supports; null in hand-built managers
     * (tests), where a missing target table parks instead of looping.
     */
    private final CdcTargetRepairService targetRepair;

    /** projectId -> live consumer of THIS node. Absent = not owned here (other node or stopped). */
    private final Map<Long, Registration> registry = new ConcurrentHashMap<>();
    /**
     * What the prerequisite-drift watcher needs per consumer this node runs: the strategy
     * decides which probe to run, the source config where to run it. Registered together
     * with the thread and removed on stop, so the watcher never probes a stopped project
     * or one owned by another node.
     */
    private final Map<Long, DriftSubject> driftSubjects = new ConcurrentHashMap<>();

    /**
     * One running CDC consumer, as far as the drift watcher is concerned.
     *
     * @param selectedTables the source tables selected when the consumer started; the
     *                       watcher's per-table prerequisite checks (supplemental logging,
     *                       replica identity, capture instances) need them, and an empty
     *                       list would silently skip exactly the checks that catch a DBA
     *                       flipping one table's setting. A snapshot: tables auto-added
     *                       mid-run join the watch when the consumer restarts.
     */
    public record DriftSubject(long projectId, String projectName,
                               com.qqmu.jync.model.CaptureStrategy strategy,
                               com.qqmu.jync.model.DatabaseConfig source,
                               java.util.Set<String> selectedTables) {
    }

    private static java.util.Set<String> selectedTables(com.qqmu.jync.service.sync.SyncContext ctx) {
        if (ctx == null || ctx.getConfig() == null || ctx.getConfig().getTables() == null) {
            return java.util.Set.of();
        }
        return java.util.Set.copyOf(ctx.getConfig().getTables());
    }

    /** Live subjects on this node; empty when no CDC consumer runs here. */
    public Map<Long, DriftSubject> driftSubjects() {
        return driftSubjects;
    }

    /**
     * projectId -> number of stops requested so far. A start acquires its lease and reads
     * this counter under the monitor, builds its context WITHOUT it (that step connects to
     * both endpoints and can wait out a connect timeout), then re-enters and refuses to
     * register when the counter moved: a stop that ran while the build was in flight has
     * already returned, so registering here would revive a consumer the caller declared
     * stopped. Same idea as the polling runner's stop epochs.
     */
    private final Map<Long, Long> stopGenerations = new ConcurrentHashMap<>();

    /**
     * Supervision runs on its own daemon thread: ensureStarted builds endpoint connections
     * and ensureStopped joins consumers, which must not occupy the shared Spring scheduler
     * threads that also drive ETL control, log pruning and alert evaluation.
     */
    private final ExecutorService supervisorExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "jync-cdc-supervise");
        t.setDaemon(true);
        return t;
    });
    private final AtomicBoolean supervisorRunning = new AtomicBoolean();

    /**
     * Projects already warned about while parked in ERROR. {@link #supervise} re-asks every
     * tick, so without this the same WARN repeats every 10 s for as long as the project stays
     * parked (thousands of identical lines a day, hiding real ones). The warning marks a
     * state change, not a heartbeat: emit it once per park episode and drop the marker when
     * the ERROR hat is lifted, a consumer starts, or the project is stopped — a later park
     * is a new episode and warns again.
     */
    private final Set<Long> parkedWarned = ConcurrentHashMap.newKeySet();

    /**
     * Set by the ready event. The legacy {@code details_hash} backfill is an
     * {@code ApplicationRunner} while {@link #supervise} is {@code @Scheduled}: scheduled
     * tasks start during refresh, before runners finish. A consumer opened while an old
     * skipped-DDL row still lacks its hash could file that DDL a second time on reconnect,
     * so supervision stays silent until the runners are done. {@code SyncBootstrap} starts
     * the consumers at the same readiness point, so nothing is delayed.
     */
    private volatile boolean ready;

    /**
     * Set before the first stop is requested and never cleared: once the context is closing,
     * a start that slips in — a UI click, a supervise tick, a strategy switch — would take a
     * lease and run a consumer past the shutdown join, with nothing left to stop it.
     */
    private volatile boolean shuttingDown;

    /**
     * Set by {@link #stopAll()} when the node drains. Drain is terminal for the process, so a
     * start that slips in afterwards must not run here. The per-project stop generation is
     * not enough on its own: a start that is already inside its out-of-monitor context build
     * is not yet in {@code registry}, so {@link #stopAll()} iterating the registry would
     * never bump its generation — it would register after the drain had swept the node.
     */
    private volatile boolean drained;

    @Autowired
    public CdcConsumerManager(ProjectRepository projectRepository,
                              SyncTaskRepository taskRepository,
                              SyncLockService lockService,
                              SyncContextFactory contextFactory,
                              BinlogClientFactory clientFactory,
                              CdcPositionStore positionStore,
                              CdcBaselineService baselineService,
                              SyncTaskStore taskStore,
                              SyncStateWriter stateWriter,
                              DataSourceManager dataSourceManager,
                              SyncProperties properties,
                              LogMinerSessionFactory logMinerSessionFactory,
                              YStreamClientFactory yStreamClientFactory,
                              YStreamServiceLifecycle yStreamLifecycle,
                              RedisTargetService redisTargets,
                              RedisProjectionWriter redisProjectionWriter,
                              CdcTargetRepairService targetRepair) {
        this(projectRepository, taskRepository, lockService, contextFactory, clientFactory,
                positionStore, baselineService, taskStore, stateWriter, dataSourceManager,
                properties, DEFAULT_STARTER, logMinerSessionFactory, yStreamClientFactory,
                yStreamLifecycle, redisTargets, redisProjectionWriter, targetRepair);
    }

    public CdcConsumerManager(ProjectRepository projectRepository,
                              SyncTaskRepository taskRepository,
                              SyncLockService lockService,
                              SyncContextFactory contextFactory,
                              BinlogClientFactory clientFactory,
                              CdcPositionStore positionStore,
                              CdcBaselineService baselineService,
                              SyncTaskStore taskStore,
                              SyncStateWriter stateWriter,
                              DataSourceManager dataSourceManager,
                              SyncProperties properties,
                              ConsumerStarter starter,
                              LogMinerSessionFactory logMinerSessionFactory,
                              YStreamClientFactory yStreamClientFactory,
                              YStreamServiceLifecycle yStreamLifecycle,
                              RedisTargetService redisTargets,
                              RedisProjectionWriter redisProjectionWriter) {
        this(projectRepository, taskRepository, lockService, contextFactory, clientFactory,
                positionStore, baselineService, taskStore, stateWriter, dataSourceManager,
                properties, starter, logMinerSessionFactory, yStreamClientFactory,
                yStreamLifecycle, redisTargets, redisProjectionWriter, null);
    }

    public CdcConsumerManager(ProjectRepository projectRepository,
                              SyncTaskRepository taskRepository,
                              SyncLockService lockService,
                              SyncContextFactory contextFactory,
                              BinlogClientFactory clientFactory,
                              CdcPositionStore positionStore,
                              CdcBaselineService baselineService,
                              SyncTaskStore taskStore,
                              SyncStateWriter stateWriter,
                              DataSourceManager dataSourceManager,
                              SyncProperties properties,
                              ConsumerStarter starter,
                              LogMinerSessionFactory logMinerSessionFactory,
                              YStreamClientFactory yStreamClientFactory,
                              YStreamServiceLifecycle yStreamLifecycle,
                              RedisTargetService redisTargets,
                              RedisProjectionWriter redisProjectionWriter,
                              CdcTargetRepairService targetRepair) {
        this.projectRepository = projectRepository;
        this.taskRepository = taskRepository;
        this.lockService = lockService;
        this.contextFactory = contextFactory;
        this.clientFactory = clientFactory;
        this.positionStore = positionStore;
        this.baselineService = baselineService;
        this.taskStore = taskStore;
        this.stateWriter = stateWriter;
        this.dataSourceManager = dataSourceManager;
        this.properties = properties;
        this.starter = starter;
        this.logMinerSessionFactory = logMinerSessionFactory;
        this.yStreamClientFactory = yStreamClientFactory;
        this.yStreamLifecycle = yStreamLifecycle;
        this.redisTargets = redisTargets;
        this.redisProjectionWriter = redisProjectionWriter;
        this.targetRepair = targetRepair;
    }

    /**
     * The capture strategy stored in the project's sync_config JSON. The parsing itself
     * lives in {@link CaptureStrategyParser} so CDC routing and the save/rebuild paths share
     * one read; corrupt or absent config means POLLING, so a broken row can never silently
     * claim a CDC consumer.
     */
    public CaptureStrategy strategyOf(Project project) {
        String json = project == null ? null : project.getSyncConfig();
        Long projectId = project == null ? null : project.getId();
        return CaptureStrategyParser.parse(json, projectId);
    }

    /**
     * Starts the consumer for one project on THIS node, if it should run here.
     *
     * <p>Skips, in order: already registered (idempotence — a dead thread is NOT pruned
     * here; only {@link #supervise} prunes, so a fatally parked project is never revived
     * by a UI click racing the tick); ERROR hat (B7 — a fatal CDC failure parks the
     * project until a human rebuilds the baseline; restarting it here would loop the
     * failure across every node); lease held elsewhere (another node owns the stream —
     * launching here would mean two writers).
     *
     * <p>The monitor covers only the decisions and the registration. The context build —
     * which connects to both endpoints — runs outside it, so a stop of ANY project does
     * not wait for a database that is slow or unreachable; the re-entry then checks
     * {@link #stopGenerations} so a stop that landed during the build wins.
     */
    public void ensureStarted(Project project) {
        Long projectId = project.getId();
        // Cheap early out before any metadata query: supervise/reconcile call this on every
        // tick for every enabled CDC project, including ones already running on this node.
        synchronized (this) {
            if (shuttingDown || drained) {
                log.debug("CDC project {} start refused: the node is not accepting CDC work",
                        projectId);
                return;
            }
            if (registry.containsKey(projectId)) {
                return;
            }
        }
        // The lease is a row of sync_task. The config package deliberately carries no
        // runtime state, so an imported project has none: the lease UPDATE would match
        // zero rows and the consumer would silently never start — a restored CDC project
        // looks configured but never resumes. Idempotent for the normal paths, where the
        // scheduler already created the row. Runs outside the monitor: it touches the DB.
        SyncTask ensuredTask = null;
        try {
            ensuredTask = taskStore.ensureTask(project);
        } catch (RuntimeException e) {
            log.warn("Could not ensure the sync-task row for CDC project {}: {}",
                    projectId, e.getMessage());
        }
        long stopGeneration;
        SyncLockService.LockHandle lock;
        synchronized (this) {
            if (shuttingDown || drained) {
                log.debug("CDC project {} start refused: the node is not accepting CDC work",
                        projectId);
                return;
            }
            if (registry.containsKey(projectId)) {
                // 幂等:已在本节点运行。注意这里只回答"有没有消费者在跑",不回答"跑的是
                // 不是该策略的那个":策略切换必须先经 ensureStopped 把旧消费者 join 掉
                // (ProjectService.applyStrategySwitch 两条分支都是这样),否则这条早退
                // 会让新引擎永远起不来,整条流还停在旧策略上。
                return;
            }
            if (hasErrorHat(projectId, ensuredTask)) {
                if (parkedWarned.add(projectId)) {
                    log.warn("CDC project {} is parked in ERROR; not starting a consumer"
                            + " (rebuild the baseline to resume)", projectId);
                } else {
                    log.debug("CDC project {} is still parked in ERROR", projectId);
                }
                return;
            }
            parkedWarned.remove(projectId);                      // 帽子已摘:下一段停机会重新警告
            lock = lockService.tryAcquireForDaemon(
                    projectId, properties.getCdc().getLockTtlMs());
            if (lock == null) {
                // Steady state for every passive node in a cluster: supervise retries each
                // tick, so INFO here would repeat for as long as the owner keeps running.
                log.debug("CDC project {} is being consumed by another node; skipping here",
                        projectId);
                return;
            }
            stopGeneration = stopGenerations.getOrDefault(projectId, 0L);
        }
        if (budgetEscalation != null) {
            // A fresh consumer run starts from the configured limits; only this run's
            // trips may raise them. Cleared before construction because some consumers
            // build their first budget in the constructor.
            budgetEscalation.clear(projectId);
        }
        boolean registered = false;
        try {
            // Building the context connects to both endpoints to resolve their default
            // schemas and can wait out a connect timeout. It must NOT run under the
            // monitor: ensureStopped is synchronized, so a UI stop would otherwise queue
            // behind an unreachable database.
            // A Redis target has no JDBC endpoint to resolve, so the ordinary build (which
            // insists on a target database) cannot serve it. Same lock wiring, source side only.
            SyncContext ctx = switch (project.getTargetKindOrDefault()) {
                case REDIS -> contextFactory.buildForRedis(project, lock.owner(), lock::renew, null);
                case KAFKA -> contextFactory.buildForKafka(project, lock.owner(), lock::renew, null);
                default -> contextFactory.build(project, lock.owner(), lock::renew);
            };
            CaptureStrategy strategy = strategyOf(project);
            CdcRuntimeStats stats = new CdcRuntimeStats();
            CdcTargetTransactionFactory targetTransactions = newTargetTransactionFactory(stats);
            ManagedCdcConsumer consumer = consumerFor(project, lock, ctx, strategy, stats,
                    targetTransactions);
            synchronized (this) {
                if (stopGenerations.getOrDefault(projectId, 0L) != stopGeneration) {
                    // A stop ran while we were connecting. It found nothing to stop and
                    // already returned, so registering now would revive what it stopped.
                    lock.close();
                    log.info("CDC project {} was stopped while its consumer was being"
                            + " prepared; not starting it", projectId);
                    return;
                }
                if (shuttingDown || drained) {
                    // onShutdown()/drain() may have run while we were connecting: it saw an
                    // empty registry (this start was not in it yet), returned, and the bar is
                    // now up. Registering here would start a consumer after the context
                    // closed or after the node drained, holding a lease until the JVM dies.
                    lock.close();
                    log.info("CDC project {} start refused: the node stopped accepting CDC"
                            + " work while its consumer was being prepared", projectId);
                    return;
                }
                Thread thread = starter.start(consumer, "jync-cdc-" + projectId);
                registry.put(projectId, new Registration(consumer, thread, stats, lock,
                        targetTransactions));
                registered = true;
                // The drift watcher re-probes exactly the consumers this node runs; a
                // subject registered elsewhere would double-probe the same source.
                driftSubjects.put(projectId, new DriftSubject(projectId, project.getName(),
                        strategy, ctx.getSourceConfig(), selectedTables(ctx)));
            }
            log.info("CDC consumer ({}) for project {} started on this node as {}",
                    strategy, projectId, lock.owner());
        } catch (RuntimeException e) {
            if (registered) {
                log.warn("CDC project {} started but post-registration setup failed ({});"
                        + " leaving the registered consumer running", projectId, e.toString());
                return;
            }
            lock.close();                                        // 先放租约:他节点可接管
            // A stop that landed during the build already answered "should this run?";
            // it must not be overridden by an ERROR hat the failure would otherwise earn
            // (the next enable would find the project parked and silently keep it down).
            if (stopGenerationChanged(projectId, stopGeneration) || drained || shuttingDown) {
                // An unregistered in-flight start has no stop generation to bump when
                // stopAll() sweeps the registry; the drain/shutdown flag is the only sign
                // that this start was abandoned. Parking here would stamp the shared ERROR
                // hat while the node is leaving the cluster.
                log.info("CDC project {} was stopped or the node drained while its consumer"
                        + " was being prepared; not parking the start failure", projectId);
            } else if (CdcFailureClassifier.classify(e) != CdcFailureClassifier.Kind.TRANSIENT) {
                // Only a failure a human must fix earns the ERROR hat. build() connects to
                // both endpoints to resolve their default schemas, so the common case here is
                // a TRANSIENT outage (the database simply is not up yet, or a network blip on
                // a supervise tick). Parking that would kill CDC on every node until somebody
                // rebuilds the baseline by hand — the exact failure mode the consumers avoid
                // by retrying TRANSIENT and parking only after a strike-out.
                parkQuietly(projectId, project.getName(), e);    // ERROR 帽子,防跨节点重启风暴
            } else {
                log.warn("CDC project {} could not start (transient, the next supervise tick"
                        + " will retry): {}", projectId, CdcFailureClassifier.describe(e));
            }
            throw e;
        } catch (Error e) {
            // Errors bypass the RuntimeException handling above; an unclosed lease would
            // hold the JVM semaphore at zero and keep renewing the DB lease forever.
            if (!registered) {
                lock.close();
            }
            throw e;
        }
    }

    /**
     * Whether an {@link #ensureStopped} for this project landed after the given generation
     * was read. Read under the monitor so it cannot interleave with the bump in
     * {@code ensureStopped} — otherwise a stop committed just after the check would still
     * let a start failure park the project.
     */
    private synchronized boolean stopGenerationChanged(Long projectId, long expected) {
        return stopGenerations.getOrDefault(projectId, 0L) != expected;
    }

    /** One factory per consumer run; the single place that knows a cache target is not JDBC. */
    private CdcTargetTransactionFactory newTargetTransactionFactory(CdcRuntimeStats stats) {
        CdcTargetTransactionFactory factory = new CdcTargetTransactionFactory(
                stats, properties.getQueryTimeoutSeconds(), redisTargets, redisProjectionWriter,
                fanoutRuntimes, properties::cdcApplyBatchSize, kafkaTargets, kafkaClients);
        factory.setRocketMqClients(rocketMqClients);
        factory.setScopedConnection(properties.getCdc().isJdbcScopedConnection());
        int workers = Math.max(1, Math.min(8,
                properties.getCdc().getJdbcParallelApplyWorkers()));
        factory.setParallelApply(properties.getCdc().isJdbcParallelApply(), workers,
                Math.max(0L, properties.getCdc().getJdbcParallelApplyCooldownMs()));
        return factory;
    }

    /**
     * One engine instance for the project's capture strategy.
     *
     * <p>Constructors only wire fields — no I/O — so this runs outside the monitor, right
     * before the registration half of {@link #ensureStarted}.
     */
    private ManagedCdcConsumer consumerFor(Project project, SyncLockService.LockHandle lock,
                                           SyncContext ctx, CaptureStrategy strategy,
                                           CdcRuntimeStats stats,
                                           CdcTargetTransactionFactory targetTransactions) {
        boolean fanout = fanoutFactory != null
                && project.getTargetKindOrDefault() == SyncTargetKind.JDBC
                && (hasItems(ctx.getConfig().getFanoutTargetDbIds())
                    || hasItems(ctx.getConfig().getFanoutKafkaTargetIds()));
        if (strategy == CaptureStrategy.BINLOG_CDC && fanout) {
            return fanoutFactory.create(project, lock, ctx, stats);
        }
        ManagedCdcConsumer engine = engineConsumer(project, lock, ctx, strategy, stats,
                targetTransactions);
        if (fanout && strategy.isLogCdc()) {
            // The JDBC engines keep their stream untouched; the wrapper owns the runtime and
            // the registry redirects their baseline and transactions to it.
            return fanoutFactory.wrapEngine(project, lock, ctx, stats, engine);
        }
        return engine;
    }

    private static boolean hasItems(java.util.List<Long> ids) {
        return ids != null && !ids.isEmpty();
    }

    /** The unmodified engine instance for the strategy (constructors only wire fields). */
    private ManagedCdcConsumer engineConsumer(Project project, SyncLockService.LockHandle lock,
                                              SyncContext ctx, CaptureStrategy strategy,
                                              CdcRuntimeStats stats,
                                              CdcTargetTransactionFactory targetTransactions) {
        if (strategy == CaptureStrategy.LOGMINER_CDC) {
            return new LogMinerCdcConsumer(project, lock, ctx, positionStore,
                    baselineService, taskStore, stateWriter, dataSourceManager,
                    stats, properties, logMinerSessionFactory, targetTransactions,
                    targetRepair);
        }
        if (strategy == CaptureStrategy.PG_LOGICAL_CDC) {
            return new PgLogicalCdcConsumer(project, lock, ctx, positionStore,
                    baselineService, taskStore, stateWriter, dataSourceManager,
                    stats, properties, targetTransactions, targetRepair);
        }
        if (strategy == CaptureStrategy.SQLSERVER_CDC) {
            return new SqlServerCdcConsumer(project, lock, ctx, positionStore,
                    baselineService, taskStore, stateWriter, dataSourceManager,
                    stats, properties, targetTransactions, targetRepair);
        }
        if (strategy == CaptureStrategy.YSTREAM_CDC) {
            return new YStreamCdcConsumer(project, lock, ctx, positionStore,
                    baselineService, taskStore, stateWriter, dataSourceManager,
                    stats, properties, yStreamClientFactory, yStreamLifecycle,
                    JdbcYStreamServiceOps::new, targetTransactions, targetRepair);
        }
        return new CdcConsumer(project, lock, ctx, clientFactory,
                positionStore, baselineService, taskStore, stateWriter,
                dataSourceManager, stats, properties, targetTransactions, targetRepair);
    }

    /** True after {@link #stopAll()}: this process will not start another CDC consumer. */
    public boolean isDraining() {
        return drained;
    }

    /**
     * Stops every consumer this node runs and refuses new ones for the rest of the process.
     * A draining node must stop being a CDC executor: the projects' leases are released as
     * each consumer exits, so another node can take them over instead of waiting for the TTL.
     */
    public void stopAll() {
        // Set the flag and snapshot under the same monitor ensureStarted uses for its
        // re-check and registry.put. Otherwise a start could pass the check, then this
        // method could set the flag and snapshot an empty/short registry before that start
        // registered, leaving a consumer running on the draining node.
        List<Long> projects;
        synchronized (this) {
            drained = true;
            projects = new ArrayList<>(registry.keySet());
        }
        supervisorExecutor.shutdown();
        // One shared budget, like onShutdown. Otherwise N projects could each wait the
        // full shutdown-wait plus the interrupt grace and overrun a preStop window.
        long deadline = System.currentTimeMillis() + Math.max(0L, properties.getShutdownWaitMs())
                + STOP_INTERRUPT_GRACE_MS;
        for (Long projectId : projects) {
            ensureStopped(projectId, deadline);
        }
    }

    /**
     * Stops this node's consumer for the project and WAITS for it (Review Focus #5):
     * when this method returns, the old stream can no longer write to the target —
     * essential before a strategy switch starts a polling job for the same project.
     * The buffered (uncommitted-position) transaction replays after the next start,
     * so stopping mid-stream loses nothing.
     *
     * <p>Honesty clause (final review FIX 2): when the join budget expires, the thread is
     * interrupted and then re-joined for a short grace window. If it STILL lives, that is
     * logged at ERROR before returning — the caller (disable / rebaseline / strategy
     * switch) must be able to see that "stopped" is not yet trustworthy. The chunked
     * load's chunk-boundary interrupt check and the consumer's quiet stop-requested exit
     * make death within the grace window the expected case; the signature is unchanged.
     */
    public void ensureStopped(Long projectId) {
        ensureStopped(projectId,
                System.currentTimeMillis() + Math.max(0L, properties.getShutdownWaitMs())
                        + STOP_INTERRUPT_GRACE_MS);
    }

    private void ensureStopped(Long projectId, long deadline) {
        Registration registration;
        synchronized (this) {
            // Bump FIRST, even when nothing is registered here: a start that is inside its
            // out-of-monitor context build reads this on re-entry and must not register.
            stopGenerations.merge(projectId, 1L, Long::sum);
            parkedWarned.remove(projectId);                      // 停/启边界:下次启动重新提示
            driftSubjects.remove(projectId);
            if (budgetEscalation != null) {
                // No consumer here means no tripping transaction under a raised limit:
                // return the project to its configured limits.
                budgetEscalation.clear(projectId);
            }
            registration = registry.remove(projectId);
        }
        if (targetRepair != null) {
            targetRepair.clearAttempts(projectId);
        }
        if (registration == null) {
            return;                                              // 本节点没有该消费者
        }
        // The join can take up to shutdown-wait + grace. Do not hold the manager monitor:
        // one stuck target write would otherwise block start/stop and supervise for every
        // other CDC project on this node.
        registration.consumer.requestStop();
        long waitMs = Math.max(0L, deadline - System.currentTimeMillis());
        try {
            if (waitMs > 0) {
                registration.thread.join(waitMs);
            }
            if (registration.thread.isAlive()) {
                log.error("CDC consumer for project {} did not stop within the shared"
                                + " shutdown budget; interrupting it (position may lag,"
                                + " replay will absorb)", projectId);
                registration.thread.interrupt();
                confirmInterruptedStop(projectId, registration.thread, deadline);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            registration.thread.interrupt();
            log.warn("Interrupted while waiting for the CDC consumer of project {} to stop",
                    projectId);
            confirmInterruptedStop(projectId, registration.thread, deadline);
        }
        // The consumer thread has stopped (or is being abandoned); the run-scoped target
        // connection must not stay checked out of its pool.
        registration.targetTransactions.closeScoped();
    }

    /** Post-interrupt grace window of {@link #ensureStopped} (final review FIX 2). */
    private static final long STOP_INTERRUPT_GRACE_MS = 5_000L;

    /**
     * Re-joins an interrupted consumer thread for a short grace window and says LOUDLY if
     * it survives: returning silently while the consumer may keep writing is exactly the
     * false "stopped" the callers of {@link #ensureStopped} must not believe.
     */
    private void confirmInterruptedStop(Long projectId, Thread thread) {
        confirmInterruptedStop(projectId, thread, Long.MAX_VALUE);
    }

    private void confirmInterruptedStop(Long projectId, Thread thread, long deadline) {
        long grace = Math.max(0L, Math.min(STOP_INTERRUPT_GRACE_MS,
                deadline - System.currentTimeMillis()));
        try {
            if (grace > 0) {
                thread.join(grace);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (thread.isAlive()) {
            log.error("CDC consumer thread for project {} is STILL ALIVE {} ms after being"
                    + " interrupted; it may keep writing to the target until it reaches its"
                    + " next stop check — this node's stopped state for the project is NOT"
                    + " trustworthy", projectId, STOP_INTERRUPT_GRACE_MS);
        }
    }

    /** Runtime stats of this node's consumer for the project; null when not owned here. */
    public CdcRuntimeStats statsFor(Long projectId) {
        Registration registration = registry.get(projectId);
        return registration == null ? null : registration.stats;
    }

    /** Opens {@link #supervise} once the application runners (hash backfill included) ran. */
    @EventListener(ApplicationReadyEvent.class)
    void onApplicationReady() {
        ready = true;
    }

    /**
     * The periodic convergence tick — the failover engine (B6). Every node runs it:
     * <ol>
     *   <li>R2 prune: drop registrations whose thread has died (a fatal park or a quiet
     *       lease-lost exit leaves a corpse behind; without pruning, this node could
     *       never take the project back — B6 failback would stay broken forever. The
     *       ERROR hat in {@link #ensureStarted} still blocks reviving a parked project,
     *       so pruning cannot cause a restart storm.)</li>
     *   <li>start: every enabled BINLOG_CDC project without a live consumer here gets
     *       {@link #ensureStarted} — including the takeover path: the dead node's lease
     *       expires after ≤ lockTtlMs (30s) and the next tick (≤ 10s) acquires it.</li>
     *   <li>stop: registered consumers whose project is no longer enabled-CDC get
     *       {@link #ensureStopped} (disabled, deleted, or switched back to polling).</li>
     * </ol>
     *
     * <p>Deliberately NOT {@code synchronized}: every mutation is delegated to the
     * synchronized {@link #ensureStarted}/{@link #ensureStopped}, so holding the monitor
     * for the whole tick would only make a UI stop wait behind the rest of the tick's
     * projects — including their network connects.
     *
     * <p>A no-op until the application-ready event (see {@code ready}): the scheduled
     * thread can run while the startup runners are still working.
     */
    @Scheduled(fixedDelayString = "${sync.cdc.supervise-interval-ms:10000}")
    public void superviseScheduled() {
        if (!ready || shuttingDown || drained) {
            return;
        }
        if (!supervisorRunning.compareAndSet(false, true)) {
            return;
        }
        try {
            supervisorExecutor.execute(() -> {
                try {
                    supervise();
                } catch (RuntimeException e) {
                    log.warn("CDC supervise tick failed: {}", e.toString());
                } finally {
                    supervisorRunning.set(false);
                }
            });
        } catch (RejectedExecutionException e) {
            supervisorRunning.set(false);
        }
    }

    public void supervise() {
        if (!ready || shuttingDown || drained) {
            return;
        }
        registry.entrySet().removeIf(entry -> {
            if (entry.getValue().thread.isAlive()) {
                return false;
            }
            log.info("Pruning dead CDC consumer registration for project {}", entry.getKey());
            entry.getValue().targetTransactions.closeScoped();
            // Release the lease with the registration. A consumer that died before its own
            // finally (a failure in its prelude — the task-store mark, the slot-name check)
            // never closed the handle, and an unclosed handle keeps the per-project JVM
            // semaphore at zero forever: this node could never acquire it again — the B6
            // failback this prune exists for would stay broken — while the handle's
            // watchdog kept renewing the DB lease so no other node could take over either.
            // Idempotent: a clean exit already closed it.
            entry.getValue().lock.close();
            Long projectId = entry.getKey();
            driftSubjects.remove(projectId);
            if (targetRepair != null) {
                targetRepair.clearAttempts(projectId);
            }
            if (budgetEscalation != null) {
                budgetEscalation.clear(projectId);
            }
            return true;
        });

        Set<Long> wanted = new HashSet<>();
        boolean startedAny = false;
        try {
            for (Project project : projectRepository.findByEnabledTrue()) {
                if (!strategyOf(project).isLogCdc()) {
                    continue;
                }
                wanted.add(project.getId());
                if (!registry.containsKey(project.getId())) {
                    try {
                        ensureStarted(project);
                        // ensureStarted also returns when another node holds the lease or
                        // the project is parked; re-read so the later fresh project query is
                        // skipped unless this tick actually registered something.
                        if (registry.containsKey(project.getId())) {
                            startedAny = true;
                        }
                    } catch (RuntimeException e) {
                        log.error("CDC supervise could not start project {}: {}",
                                project.getId(), e.getMessage());
                    }
                }
            }
            if (startedAny) {
                // Not synchronized (see the javadoc): a stop can commit between the read
                // above and ensureStarted, which would leave that consumer running until
                // the next tick. Re-read once so the stop wins inside this same tick.
                wanted = cdcProjectIds();
            }
        } catch (RuntimeException e) {
            // A database hiccup makes `wanted` incomplete — converging stops against it
            // would kill healthy consumers. Abort the tick; the next one retries.
            log.warn("CDC supervise tick aborted, projects unreadable: {}", e.getMessage());
            return;
        }

        for (Long projectId : new ArrayList<>(registry.keySet())) {
            if (!wanted.contains(projectId)) {
                try {
                    ensureStopped(projectId);
                } catch (RuntimeException e) {
                    log.error("CDC supervise could not stop project {}: {}",
                            projectId, e.getMessage());
                }
            }
        }
    }

    /** Ids of the enabled projects that need a consumer, read fresh from the store. */
    private Set<Long> cdcProjectIds() {
        Set<Long> ids = new HashSet<>();
        for (Project project : projectRepository.findByEnabledTrue()) {
            if (strategyOf(project).isLogCdc()) {
                ids.add(project.getId());
            }
        }
        return ids;
    }

    /**
     * Graceful shutdown (B6): stop every consumer, current transaction first — finish or
     * drop it, persist the position, release the lease, exit. Semantics aligned with
     * BoundedQuartzShutdown: a shared total budget ({@code sync.shutdown-wait-ms}), each
     * join consuming what is left; a consumer that overruns the budget is reported and
     * interrupted — its position may lag, and at-least-once replay absorbs the overlap.
     * No {@code @PreDestroy}: this listener already covers the shutdown path, and a
     * second hook would double-stop.
     */
    @EventListener(ContextClosedEvent.class)
    public void onShutdown() {
        // Take the snapshot under the same monitor ensureStarted uses to register. The flag
        // and the empty-registry check used to be separate reads: a start that passed the
        // flag check could register after shutdown looked at an empty map, leaving a live
        // consumer with no supervisor.
        Map<Long, Registration> consumers;
        synchronized (this) {
            shuttingDown = true;
            consumers = new java.util.LinkedHashMap<>(registry);
        }
        supervisorExecutor.shutdown();
        if (consumers.isEmpty()) {
            return;
        }
        log.info("Shutting down {} CDC consumer(s)", consumers.size());
        for (Registration registration : consumers.values()) {
            registration.consumer.requestStop();                 // 先全部发停,再逐个等
        }
        long deadline = System.currentTimeMillis() + properties.getShutdownWaitMs();
        for (Map.Entry<Long, Registration> entry : consumers.entrySet()) {
            Thread thread = entry.getValue().thread;
            try {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining > 0) {
                    thread.join(remaining);
                }
                if (thread.isAlive()) {
                    log.error("CDC consumer for project {} did not stop within the shutdown"
                            + " budget; position may lag, replay will absorb", entry.getKey());
                    thread.interrupt();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                thread.interrupt();
                log.warn("Interrupted during CDC shutdown; remaining consumers may lag");
                break;
            }
        }
        for (Registration registration : consumers.values()) {
            if (!registration.thread.isAlive()) {
                registration.targetTransactions.closeScoped();
            }
        }
        registry.clear();
    }

    /** The B7 ERROR hat: a fatally parked project must not be auto-restarted anywhere. */
    private boolean hasErrorHat(Long projectId, SyncTask ensuredTask) {
        if (ensuredTask != null) {
            return ensuredTask.getStatus() == TaskStatus.ERROR;
        }
        return taskRepository.findByProjectId(projectId)
                .map(task -> task.getStatus() == TaskStatus.ERROR)
                .orElse(false);
    }

    /** Startup-failure parking: ERROR hat + audit trail, both guarded (never mask the cause). */
    private void parkQuietly(Long projectId, String projectName, RuntimeException cause) {
        String detail = "CDC consumer failed to start: " + CdcFailureClassifier.describe(cause);
        try {
            taskStore.recordCdcFailure(projectId, CdcFailureClassifier.describe(cause));
        } catch (RuntimeException e) {
            log.warn("Could not record the CDC start failure of project {}: {}",
                    projectId, e.getMessage());
        }
        try {
            stateWriter.recordLog(projectId, ObjectType.PROJECT, projectName,
                    ChangeType.ERROR, detail, false, 0L);
        } catch (RuntimeException e) {
            log.warn("Could not record the CDC start-failure log of project {}: {}",
                    projectId, e.getMessage());
        }
    }
}
