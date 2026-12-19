package com.qqmu.jync.service.kafka;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.KafkaSourceOffset;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.repository.KafkaSourceOffsetRepository;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;
import com.qqmu.jync.service.cdc.CdcTargetTransactionFactory;
import com.qqmu.jync.service.projection.redis.RedisProjectionWriter;
import com.qqmu.jync.service.projection.redis.RedisTargetService;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * Consumes Jync change events from a Kafka source topic and applies them to a JDBC or Redis
 * target.
 *
 * <p>One long-lived consumer per project, elected by the same {@code sync_task} lease the CDC
 * consumers use, so two cluster nodes never split a project's partitions between them. The
 * consumer group is the resume point: offsets are committed only AFTER the target transaction
 * commits, which makes delivery at-least-once on a crash between the two.
 *
 * <p>This is not Jync's internal event transport. It exists so a business topic can be
 * replayed into a database/cache with the same target appliers CDC uses.
 */
@Slf4j
@Service
public class KafkaSourceManager {

    /** Prefix stored in sync_task.last_sync_result when a target-change group reset failed. */
    public static final String GROUP_RESET_PENDING = "error.project.kafkaSource.groupResetPending";

    private final SyncContextFactory contextFactory;
    private final SyncLockService lockService;
    private final SyncTaskStore taskStore;
    private final KafkaTargetRepository kafkaTargets;
    private final KafkaClients clients;
    private final KafkaSourceDecoder decoder;
    private final KafkaSourceOffsetRepository offsets;
    private final SyncProperties properties;
    private final RedisTargetService redisTargets;
    private final RedisProjectionWriter redisWriter;
    /** Optional: validates a reconciled/imported MQ-source→Redis projection before starting. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.projection.redis.RedisProjectionPolicy redisPolicy;
    /** Optional: task-failure reporting skips a project a concurrent Stop disabled. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.ProjectRepository projectRepository;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.cdc.CdcPositionStore cdcPositions;

    private final Map<Long, Registration> registry = new ConcurrentHashMap<>();
    /** Bumped by every stop, so a start that was mid-connect cannot revive a stopped project. */
    private final Map<Long, Long> stopGenerations = new ConcurrentHashMap<>();
    private final AtomicBoolean shuttingDown = new AtomicBoolean();

    public KafkaSourceManager(SyncContextFactory contextFactory, SyncLockService lockService,
                              SyncTaskStore taskStore, KafkaTargetRepository kafkaTargets,
                              KafkaClients clients, KafkaSourceDecoder decoder,
                              KafkaSourceOffsetRepository offsets, SyncProperties properties,
                              @Lazy RedisTargetService redisTargets,
                              @Lazy RedisProjectionWriter redisWriter) {
        this.contextFactory = contextFactory;
        this.lockService = lockService;
        this.taskStore = taskStore;
        this.kafkaTargets = kafkaTargets;
        this.clients = clients;
        this.decoder = decoder;
        this.offsets = offsets;
        this.properties = properties;
        this.redisTargets = redisTargets;
        this.redisWriter = redisWriter;
    }

    /** Called by start/startup/reconcile; idempotent and non-blocking on I/O under the lock. */
    public void ensureStarted(Project project) {
        if (project.getSourceKindOrDefault() != SyncSourceKind.KAFKA
                || !Boolean.TRUE.equals(project.getEnabled())) {
            return;
        }
        Long projectId = project.getId();
        if (shuttingDown.get() || registry.containsKey(projectId)) {
            return;
        }
        try {
            taskStore.ensureTask(project);
        } catch (RuntimeException e) {
            log.warn("Could not ensure the sync-task row for Kafka source project {}: {}",
                    projectId, e.getMessage());
        }
        long stopGeneration;
        synchronized (this) {
            // Capture BEFORE acquiring the lease: a Stop that happens while we wait for the
            // lock bumps the generation and must win over this stale start attempt.
            stopGeneration = stopGenerations.getOrDefault(projectId, 0L);
        }
        SyncLockService.LockHandle lock = lockService.tryAcquireForDaemon(
                projectId, properties.getCdc().getLockTtlMs());
        if (lock == null) {
            log.info("Kafka source project {} is consumed by another node; skipping here",
                    projectId);
            return;
        }
        boolean pendingResetFailed = false;
        try {
            try {
                retryPendingGroupReset(project);
            } catch (RuntimeException e) {
                pendingResetFailed = true;
                throw e;
            }
            SyncContext ctx = contextFactory.buildForKafkaSource(project, lock.owner(),
                    lock::renew, null);
            SyncConfig config = ctx.getConfig();
            if (project.getTargetKindOrDefault()
                    == com.qqmu.jync.model.SyncTargetKind.REDIS && redisPolicy != null) {
                // A reconciled/imported Redis target must pass the same projection contract
                // checks as the settings page; a glob/conflicting prefix would overwrite
                // another project's keys.
                redisPolicy.applyForMqSource(project, config, cdcPositions);
            }
            KafkaTarget source = sourceTarget(project);
            ConsumerWorker worker = new ConsumerWorker(project, config, source, ctx, lock);
            synchronized (this) {
                if (shuttingDown.get() || registry.containsKey(projectId)
                        || stopGenerations.getOrDefault(projectId, 0L) != stopGeneration
                        || !stillEnabled(projectId)) {
                    lock.close();
                    return;
                }
                Thread thread = new Thread(worker, "jync-kafka-source-" + projectId);
                thread.setDaemon(true);
                registry.put(projectId, new Registration(worker, thread, lock));
                thread.start();
            }
            log.info("Kafka source consumer for project {} started on {} (topic {}, group {})",
                    projectId, lock.owner(), config.getKafkaSourceTopic(),
                    worker.groupId());
        } catch (RuntimeException e) {
            lock.close();
            log.warn("Could not start the Kafka source consumer for project {}: {}",
                    projectId, e.getMessage());
            if (!pendingResetFailed) {
                recordStartFailure(projectId, e);
            }
            throw e;
        }
    }

    private void recordStartFailure(Long projectId, RuntimeException e) {
        recordFailure(projectId, "error.project.kafkaSource.startFailed", e);
    }

    private void recordFailure(Long projectId, String key, RuntimeException e) {
        if (taskStore == null || projectDisabled(projectId)) {
            return;
        }
        try {
            String detail = e.getMessage() == null ? e.toString() : e.getMessage();
            taskStore.recordCdcFailure(projectId, key + ": " + detail);
        } catch (RuntimeException ignored) {
            // Best-effort status update; the original failure is what the caller needs.
        }
    }

    private boolean projectDisabled(Long projectId) {
        if (projectRepository == null) {
            return false;
        }
        try {
            return projectRepository.findById(projectId)
                    .map(p -> !Boolean.TRUE.equals(p.getEnabled())).orElse(true);
        } catch (RuntimeException e) {
            // Best-effort failure reporting: a project lookup error must not mask the real
            // startup failure or block the caller's exception path.
            return false;
        }
    }

    /**
     * Enforces a failed target-change group reset at the single place a consumer can start
     * (manual start, reconcile, bootstrap), not only in ProjectService.startMqSource.
     */
    private void retryPendingGroupReset(Project project) {
        if (taskStore == null || project.getId() == null) {
            return;
        }
        SyncTask task = taskStore.find(project.getId()).orElse(null);
        String last = task == null ? null : task.getLastSyncResult();
        if (last == null || !last.startsWith(GROUP_RESET_PENDING)) {
            return;
        }
        resetConsumerGroup(project);
        taskStore.markStoppedClearingResult(project.getId());
    }

    /**
     * Marks the task RUNNING only while this worker still owns the registration. A Stop that
     * removed the registration first keeps its STOPPED status instead of being overwritten.
     */
    private synchronized void markRunningIfCurrent(Long projectId, ConsumerWorker worker) {
        Registration registration = registry.get(projectId);
        if (registration != null && registration.worker() == worker && !worker.isStopped()) {
            if (stillEnabled(projectId)) {
                taskStore.markCdcRunning(projectId);
            } else {
                // A remote Stop disabled the project while the worker was opening its
                // consumer; do not revive it and wake the worker out of its poll.
                worker.stop();
            }
        }
    }

    private boolean stillEnabled(Long projectId) {
        if (projectRepository == null) {
            return true;
        }
        return projectRepository.findById(projectId)
                .map(p -> Boolean.TRUE.equals(p.getEnabled())).orElse(false);
    }

    /** The worker removes its own registration when the thread ends on its own. */
    private void workerExited(Long projectId, ConsumerWorker worker) {
        synchronized (this) {
            Registration registration = registry.get(projectId);
            if (registration != null && registration.worker() == worker) {
                registry.remove(projectId);
                registration.lock().close();
            }
        }
    }

    public void ensureStopped(Long projectId) {
        Registration registration;
        synchronized (this) {
            stopGenerations.merge(projectId, 1L, Long::sum);
            registration = registry.remove(projectId);
        }
        if (registration == null) {
            return;
        }
        registration.worker().stop();
        registration.thread().interrupt();
        try {
            registration.thread().join(10_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (registration.thread().isAlive()) {
            // The worker may still be inside a target commit. Releasing the lease here would
            // let another node start a second consumer while this one writes; the worker's
            // own finally block closes it when the statement returns.
            log.warn("Kafka source consumer for project {} did not stop within 10s; keeping its"
                    + " lease until the in-flight statement returns", projectId);
            return;
        }
        registration.lock().close();
        log.info("Kafka source consumer for project {} stopped", projectId);
    }

    public boolean isRunning(Long projectId) {
        return registry.containsKey(projectId);
    }

    /** Lightweight page snapshot; null when this node does not run the project. */
    public Status status(Long projectId) {
        Registration registration = registry.get(projectId);
        if (registration == null) {
            return null;
        }
        return registration.worker().status();
    }

    public List<KafkaSourceOffset> offsets(Long projectId) {
        return offsets.findByProjectIdOrderByTopicAscPartitionAsc(projectId);
    }

    /** Drops per-project bookkeeping when the project is deleted; ids are not reused often,
     *  but a long-lived instance should not keep one stale generation per historical id. */
    public void evictProject(Long projectId) {
        stopGenerations.remove(projectId);
    }

    /** Cluster drain: stop consumers and refuse new starts until the process exits. */
    public void drain() {
        shuttingDown.set(true);
        for (Long projectId : new ArrayList<>(registry.keySet())) {
            ensureStopped(projectId);
        }
    }

    /**
     * Clears the consumer group's offsets for a Kafka source whose target changed, so the
     * next start replays the topic into the new target according to the initial-offset policy.
     * Throws when the broker refuses the deletion; the local display rows are kept in that
     * case because they still describe the real group offsets, and the caller records the
     * pending reset on the task so Start retries it before consuming.
     */
    public void resetConsumerGroup(Project project) {
        SyncConfig config = contextFactory.parseConfig(project);
        String topic = MqSourceBatch.requireTopic(config);
        String group = MqSourceBatch.resolveGroupId(config, project.getId());
        clients.deleteConsumerGroupOffsets(sourceTarget(project), group, topic);
        offsets.deleteByProjectId(project.getId());
    }

    @EventListener(ContextClosedEvent.class)
    public void onShutdown() {
        drain();
    }

    private KafkaTarget sourceTarget(Project project) {
        Long id = project.getSourceKafkaId();
        KafkaTarget source = id == null ? null : kafkaTargets.findById(id).orElse(null);
        if (source == null
                || source.getMqTypeOrDefault() != com.qqmu.jync.model.MqType.KAFKA) {
            throw new IllegalStateException("error.project.kafkaSource.target.required");
        }
        return source;
    }

    public record Status(boolean running, String topic, String groupId, Instant lastPollAt,
                         String lastError) {
    }

    private record Registration(ConsumerWorker worker, Thread thread,
                                SyncLockService.LockHandle lock) {
    }

    /** One consumer thread; failures seek back to the committed group position and retry. */
    private final class ConsumerWorker implements Runnable {

        private final Project project;
        private final SyncConfig config;
        private final KafkaTarget source;
        private final SyncContext ctx;
        private final SyncLockService.LockHandle lock;
        private final CdcTargetTransactionFactory targets;
        private final KafkaSourceTableBindings bindings;
        private final String topic;
        private final String groupId;
        private final AtomicBoolean stopped = new AtomicBoolean();
        private volatile KafkaConsumer<String, String> consumer;
        private volatile Instant lastPollAt;
        private volatile String lastError;
        /** First offset of each partition in the latest poll, used to retry without loss. */
        private volatile Map<TopicPartition, Long> pollStartOffsets = Map.of();
        /**
         * Decode attempts per malformed record, plus records already skipped in the current
         * retry loop. Per record, not one shared slot: a batch can contain several poison
         * messages, and each must reach its own limit instead of resetting the other.
         */
        private final MqSourcePoisonState poison = new MqSourcePoisonState();
        /** Cached display offsets by topic+partition; avoids one repository read per poll. */
        private final Map<String, KafkaSourceOffset> offsetRows = new LinkedHashMap<>();

        private ConsumerWorker(Project project, SyncConfig config, KafkaTarget source,
                               SyncContext ctx, SyncLockService.LockHandle lock) {
            this.project = project;
            this.config = config;
            this.source = source;
            this.ctx = ctx;
            this.lock = lock;
            this.topic = MqSourceBatch.requireTopic(config);
            this.groupId = MqSourceBatch.resolveGroupId(config, project.getId());
            CdcRuntimeStats stats = new CdcRuntimeStats();
            this.targets = new CdcTargetTransactionFactory(stats,
                    properties.getQueryTimeoutSeconds(),
                    redisTargets, redisWriter, null, properties::cdcApplyBatchSize, null, null);
            this.bindings = new KafkaSourceTableBindings(ctx, config);
        }

        private String groupId() {
            return groupId;
        }

        private boolean isStopped() {
            return stopped.get();
        }

        @Override
        public void run() {
            long backoffMs = 1_000L;
            try (KafkaConsumer<String, String> opened = clients.consumer(source, groupId,
                    config.getKafkaSourceOffsetResetOrDefault())) {
                consumer = opened;
                opened.subscribe(List.of(topic));
                markRunningIfCurrent(project.getId(), this);
                while (!stopped.get()) {
                    try {
                        pollOnce(opened);
                        lastError = null;
                        backoffMs = 1_000L;
                        // The batch was applied and committed; any skip state is stale.
                        poison.clear();
                    } catch (WakeupException e) {
                        if (stopped.get()) {
                            break;
                        }
                        throw e;
                    } catch (KafkaSourceFormatException e) {
                        if (stopped.get()) {
                            break;
                        }
                        fail(opened, e.messageKey(), e.getMessage());
                    } catch (Exception e) {
                        if (stopped.get()) {
                            break;
                        }
                        lastError = e.getMessage() == null ? e.toString() : e.getMessage();
                        fail(opened, "error.project.kafkaSource.apply.failed", lastError);
                    }
                    if (stopped.get()) {
                        break;
                    }
                    if (!lock.renew()) {
                        log.warn("Kafka source project {} lost its lease; stopping this consumer",
                                project.getId());
                        break;
                    }
                    if (lastError != null) {
                        seekToCommitted(opened);
                        sleep(backoffMs);
                        backoffMs = Math.min(30_000L, backoffMs * 2);
                    }
                }
            } catch (WakeupException e) {
                // stop() woke the poll; the loop is done.
            } catch (RuntimeException e) {
                log.warn("Kafka source consumer for project {} stopped: {}",
                        project.getId(), e.getMessage());
                if (!stopped.get()) {
                    recordFailure(project.getId(), "error.project.kafkaSource.consumerFailed", e);
                }
            } finally {
                lock.close();
                consumer = null;
                workerExited(project.getId(), this);
            }
        }

        private void pollOnce(KafkaConsumer<String, String> opened) throws Exception {
            ConsumerRecords<String, String> records = opened.poll(Duration.ofMillis(500));
            lastPollAt = Instant.now();
            if (records.isEmpty()) {
                return;
            }
            Map<TopicPartition, Long> starts = new LinkedHashMap<>();
            for (TopicPartition partition : records.partitions()) {
                starts.put(partition, records.records(partition).get(0).offset());
            }
            pollStartOffsets = starts;
            List<MqSourceBatch.Item> items = new ArrayList<>();
            for (ConsumerRecord<String, String> record : records) {
                Optional<KafkaSourceEvent> decoded;
                try {
                    decoded = decoder.decode(record, config);
                    if (decoded.isPresent()) {
                        KafkaSourceEvent event = decoded.get();
                        bindings.checkSchema(event.schema(), event.table());
                        items.add(new MqSourceBatch.Item(event,
                                event.op() == KafkaSourceEvent.Op.DELETE
                                        ? MqSourceBatch.ItemOp.DELETE
                                        : MqSourceBatch.ItemOp.UPSERT));
                    }
                } catch (KafkaSourceFormatException e) {
                    if ("error.project.kafkaSource.schemaConflict".equals(e.messageKey())) {
                        // Table-level configuration problem, not a malformed record: never
                        // skip one schema's rows silently; fail visibly and retry.
                        throw e;
                    }
                    String key = record.topic() + "-" + record.partition()
                            + "@" + record.offset();
                    if (poison.isSkipped(key)) {
                        // Already skipped in this retry loop; another record is still failing.
                        continue;
                    }
                    int attempts = poison.incrementAttempts(key);
                    if (attempts < MqSourceBatch.POISON_SKIP_AFTER) {
                        throw e;
                    }
                    // Skipping is deliberate after repeated deterministic failures; the
                    // alternative (seek back forever) keeps every later offset unapplied.
                    log.error("Kafka source project {}: skipping poison record {} after {}"
                                    + " attempts ({}): {}", project.getId(), key,
                            attempts, e.messageKey(), e.getMessage());
                    poison.markSkipped(key);
                    continue;
                }
            }
            if (items.isEmpty()) {
                // Every record was filtered out by the project's table selection; there is
                // no target work to protect, so the group may advance.
                commitOffsets(opened, records);
                return;
            }
            long started = System.currentTimeMillis();
            // Resolve bindings and normalize every group BEFORE opening the target
            // transaction. Binding resolution may CREATE/ALTER the target table on its own
            // connection; doing that while a target transaction is already open can block on
            // that transaction's metadata lock (and on MySQL deadlock until timeout).
            List<MqSourceBatch.Group> groups = MqSourceBatch.group(project.getId(), items,
                    bindings, poison, stopped::get);
            if (stopped.get()) {
                return;
            }
            if (groups.isEmpty()) {
                // Every group was a DELETE for a table that does not exist yet.
                commitOffsets(opened, records);
                return;
            }
            long upserts;
            long deletes;
            try {
                try (CdcTargetTransaction target = targets.open(project, ctx)) {
                    long[] counts = MqSourceBatch.apply(target, groups);
                    upserts = counts[0];
                    deletes = counts[1];
                    target.commit();
                }
            } catch (SQLException | RuntimeException e) {
                // The target may have been dropped/changed under a cached binding. Rebuild
                // every binding on the retry so a missing table can be recreated instead of
                // failing against the same stale layout forever.
                for (MqSourceBatch.Group group : groups) {
                    bindings.invalidate(group.binding().getTable());
                }
                if (!MqSourceBatch.isDeterministicRowError(e)) {
                    throw e;
                }
                // Re-resolve bindings after invalidation before isolating rows, so a stale
                // layout that caused the deterministic-looking failure can heal instead of
                // quarantining rows against the old binding.
                List<MqSourceBatch.Group> fresh = MqSourceBatch.group(
                        project.getId(), items, bindings, poison, stopped::get);
                // One bad row (value too long / constraint violation) must not strand every
                // later offset forever: isolate rows and quarantine it after N attempts.
                long[] counts = MqSourceBatch.applyIsolating(project, ctx, targets, fresh,
                        poison);
                upserts = counts[0];
                deletes = counts[1];
            }
            // The target transaction is committed: only now may the consumer group advance.
            // A crash in between replays this poll against idempotent upserts/deletes.
            commitOffsets(opened, records);
            SyncResult result = new SyncResult();
            result.setRowsInserted(upserts);
            result.setRowsDeleted(deletes);
            result.setTablesProcessed((int) items.stream()
                    .map(item -> item.event().table().toUpperCase(java.util.Locale.ROOT))
                    .distinct().count());
            result.setDurationMs(System.currentTimeMillis() - started);
            taskStore.recordBatchOutcome(project.getId(), result);
        }

        private void commitOffsets(KafkaConsumer<String, String> opened,
                                   ConsumerRecords<String, String> records) {
            Map<TopicPartition, OffsetAndMetadata> commits = new LinkedHashMap<>();
            List<KafkaSourceOffset> rows = new ArrayList<>();
            for (TopicPartition partition : records.partitions()) {
                List<ConsumerRecord<String, String>> list = records.records(partition);
                long next = list.get(list.size() - 1).offset() + 1;
                commits.put(partition, new OffsetAndMetadata(next));
                String offsetKey = offsetKey(partition.topic(), partition.partition());
                KafkaSourceOffset row = offsetRows.get(offsetKey);
                if (row == null) {
                    row = offsets
                            .findByProjectIdAndTopicAndPartition(project.getId(),
                                    partition.topic(), partition.partition())
                            .orElseGet(KafkaSourceOffset::new);
                    offsetRows.put(offsetKey, row);
                }
                row.setProjectId(project.getId());
                row.setTopic(partition.topic());
                row.setPartition(partition.partition());
                row.setOffset(next);
                rows.add(row);
            }
            // Target rows are already committed; committing here is the at-least-once point
            // (a crash between the two replays this poll, and the target writes are idempotent).
            opened.commitSync(commits);
            List<KafkaSourceOffset> saved = offsets.saveAll(rows);
            if (saved != null) {
                for (KafkaSourceOffset row : saved) {
                    if (row != null && row.getId() != null && row.getTopic() != null) {
                        offsetRows.put(offsetKey(row.getTopic(), row.getPartition()), row);
                    }
                }
            }
            for (KafkaSourceOffset row : rows) {
                // A freshly inserted row may still carry a null id if the repository returns
                // a different managed instance; do not cache it as an update target.
                if (row.getId() == null) {
                    offsetRows.remove(offsetKey(row.getTopic(), row.getPartition()));
                }
            }
        }

        private static String offsetKey(String topic, int partition) {
            return topic + '\u0000' + partition;
        }

        private void seekToCommitted(KafkaConsumer<String, String> opened) {
            try {
                for (TopicPartition partition : opened.assignment()) {
                    // Kafka 4.x removed the single-partition overload; ask for the one-key set.
                    OffsetAndMetadata committed = opened.committed(java.util.Set.of(partition))
                            .get(partition);
                    if (committed != null) {
                        opened.seek(partition, committed.offset());
                        continue;
                    }
                    Long pollStart = pollStartOffsets.get(partition);
                    if (pollStart != null) {
                        // No committed offset yet: retry the exact records this poll read.
                        // Seeking to the log end here (LATEST) would discard a whole batch.
                        opened.seek(partition, pollStart);
                    } else if ("LATEST".equals(config.getKafkaSourceOffsetResetOrDefault())) {
                        opened.seekToEnd(List.of(partition));
                    } else {
                        opened.seekToBeginning(List.of(partition));
                    }
                }
            } catch (RuntimeException e) {
                // Without a successful seek the consumer would resume after the failed
                // records and silently skip them. Stop; the reconciler restarts from the
                // group's committed offsets.
                lastError = "could not seek to the committed offset: " + e.getMessage();
                log.warn("Could not seek the Kafka source consumer of project {}; stopping"
                        + " this consumer so a restart resumes from committed offsets: {}",
                        project.getId(), e.toString());
                stopped.set(true);
            }
        }

        private void fail(KafkaConsumer<String, String> opened, String messageKey,
                          String detail) {
            lastError = detail;
            log.warn("Kafka source project {} failed ({}): {}", project.getId(), messageKey,
                    detail);
            SyncResult result = new SyncResult();
            result.addError(messageKey + ": " + detail);
            taskStore.recordBatchOutcome(project.getId(), result);
        }

        private void sleep(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                stopped.set(true);
            }
        }

        private void stop() {
            stopped.set(true);
            KafkaConsumer<String, String> current = consumer;
            if (current != null) {
                try {
                    current.wakeup();
                } catch (IllegalStateException e) {
                    // The worker's try-with-resources may have closed the consumer between the
                    // field read and this call; a closed consumer is already stopping, and an
                    // escaping exception would skip ensureStopped's interrupt/join/lock.close.
                    log.debug("Kafka source consumer already closed during stop: {}",
                            e.toString());
                }
            }
        }

        private Status status() {
            return new Status(!stopped.get(), topic, groupId, lastPollAt, lastError);
        }
    }
}
