package com.qqmu.jync.service.kafka;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeOrderlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerOrderly;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.KafkaSourceOffset;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;
import com.qqmu.jync.model.Project;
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
 * RocketMQ 5.x push-consumer source. The broker commits the consumer-group offset only after
 * the listener returns {@code SUCCESS}; the listener returns success only after the target
 * transaction committed. The listener is orderly per queue so a failed batch is retried in
 * place instead of being sent to the retry topic while newer events overtake it.
 */
@Slf4j
@Service
public class RocketMqSourceManager {

    /** Non-quarantinable failures (schema/permission/outage) trigger a consumer restart. */
    private static final int MAX_FAILURE_ATTEMPTS_BEFORE_RESTART = 10;

    private final SyncContextFactory contextFactory;
    private final SyncLockService lockService;
    private final SyncTaskStore taskStore;
    private final KafkaTargetRepository kafkaTargets;
    private final RocketMqClients clients;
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
    private final Map<Long, Long> stopGenerations = new ConcurrentHashMap<>();
    private final AtomicBoolean shuttingDown = new AtomicBoolean();

    public RocketMqSourceManager(SyncContextFactory contextFactory, SyncLockService lockService,
                                 SyncTaskStore taskStore, KafkaTargetRepository kafkaTargets,
                                 RocketMqClients clients, KafkaSourceDecoder decoder,
                                 KafkaSourceOffsetRepository offsets, SyncProperties properties,
                                 RedisTargetService redisTargets,
                                 RedisProjectionWriter redisWriter) {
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

    public void ensureStarted(Project project) {
        if (project.getSourceKindOrDefault() != SyncSourceKind.ROCKETMQ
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
            log.warn("Could not ensure the sync-task row for RocketMQ source project {}: {}",
                    projectId, e.getMessage());
        }
        long stopGeneration;
        synchronized (this) {
            // Capture before waiting for the lease so a Stop that lands meanwhile wins.
            stopGeneration = stopGenerations.getOrDefault(projectId, 0L);
        }
        SyncLockService.LockHandle lock = lockService.tryAcquireForDaemon(
                projectId, properties.getCdc().getLockTtlMs());
        if (lock == null) {
            log.info("RocketMQ source project {} is consumed by another node; skipping here",
                    projectId);
            return;
        }
        boolean leaseHandled = false;
        try {
            SyncContext ctx = contextFactory.buildForKafkaSource(project, lock.owner(),
                    lock::renew, null);
            SyncConfig config = ctx.getConfig();
            if (project.getTargetKindOrDefault()
                    == com.qqmu.jync.model.SyncTargetKind.REDIS && redisPolicy != null) {
                redisPolicy.applyForMqSource(project, config, cdcPositions);
            }
            KafkaTarget source = sourceTarget(project);
            String topic = MqSourceBatch.requireTopic(config);
            String group = MqSourceBatch.resolveGroupId(config, project.getId());
            DefaultMQPushConsumer consumer = clients.consumer(source, group, topic,
                    config.getKafkaSourceTags(), config.getKafkaSourceOffsetResetOrDefault());
            Processor processor = new Processor(project, config, ctx, lock);
            consumer.registerMessageListener((MessageListenerOrderly) (messages, context) -> {
                if (!processor.beginDelivery()) {
                    return ConsumeOrderlyStatus.SUSPEND_CURRENT_QUEUE_A_MOMENT;
                }
                try {
                    processor.process(messages);
                    if (!processor.renewLease()) {
                        // Another instance may own the project now; stop this consumer so it
                        // cannot split the topic with the new owner. Shut down off the consume
                        // thread (shutdown waits for the listener to return). The broker may
                        // redeliver before shutdown lands, so only the thread that flips the
                        // flag spawns the stopper — otherwise every redelivery adds one.
                        if (processor.stopped.compareAndSet(false, true)) {
                            processor.lastError = "lost the project lease";
                            log.warn("RocketMQ source project {} lost its lease; stopping the"
                                    + " consumer", projectId);
                            Thread stopper = new Thread(
                                    () -> ensureStopped(projectId, processor),
                                    "jync-rocketmq-lease-" + projectId);
                            stopper.setDaemon(true);
                            stopper.start();
                        }
                        return ConsumeOrderlyStatus.SUSPEND_CURRENT_QUEUE_A_MOMENT;
                    }
                    processor.lastError = null;
                    processor.clearPoisonState();
                    processor.resetFailures();
                    return ConsumeOrderlyStatus.SUCCESS;
                } catch (KafkaSourceFormatException e) {
                    context.setSuspendCurrentQueueTimeMillis(suspendDelayMs(messages));
                    processor.lastError = e.getMessage() == null ? e.toString() : e.getMessage();
                    log.warn("RocketMQ source project {} failed ({}): {}", projectId,
                            e.messageKey(), processor.lastError);
                    if (!processor.stopped.get()) {
                        SyncResult result = new SyncResult();
                        result.addError(e.messageKey() + ": " + processor.lastError);
                        taskStore.recordBatchOutcome(projectId, result);
                    }
                    processor.stopAfterRepeatedFailures(projectId);
                    return ConsumeOrderlyStatus.SUSPEND_CURRENT_QUEUE_A_MOMENT;
                } catch (Exception e) {
                    context.setSuspendCurrentQueueTimeMillis(suspendDelayMs(messages));
                    processor.lastError = e.getMessage() == null ? e.toString() : e.getMessage();
                    log.warn("RocketMQ source project {} failed: {}", projectId,
                            processor.lastError);
                    if (!processor.stopped.get()) {
                        SyncResult result = new SyncResult();
                        result.addError("error.project.kafkaSource.apply.failed: "
                                + processor.lastError);
                        taskStore.recordBatchOutcome(projectId, result);
                    }
                    processor.stopAfterRepeatedFailures(projectId);
                    return ConsumeOrderlyStatus.SUSPEND_CURRENT_QUEUE_A_MOMENT;
                } finally {
                    processor.endDelivery();
                }
            });
            consumer.setConsumeThreadMin(1);
            consumer.setConsumeThreadMax(1);
            // shutdown() otherwise awaits 0 ms and returns while the listener may still be
            // committing the target; the lease would be released under the next owner.
            consumer.setAwaitTerminationMillisWhenShutdown(10_000L);
            // One target transaction per message (the default batch of 1) turns every event
            // into a commit round trip. A pull batch comes from a single queue, so a bigger
            // batch keeps per-key order while amortizing the commit.
            consumer.setConsumeMessageBatchMaxSize(64);
            // Orderly mode keeps retrying the same queue (no broker retry topic that newer
            // messages could overtake); process() skips malformed poison records after three
            // deliveries, so no separate maxReconsumeTimes cap is needed here.
            Registration registration = new Registration(processor, consumer, lock);
            synchronized (this) {
                if (shuttingDown.get() || registry.containsKey(projectId)
                        || stopGenerations.getOrDefault(projectId, 0L) != stopGeneration
                        || !stillEnabled(projectId)) {
                    processor.stopped.set(true);
                    shutdownConsumer(consumer);
                    if (processor.releaseLeaseOrDefer()) {
                        lock.close();
                    }
                    leaseHandled = true;
                    return;
                }
                // Register before start() so a concurrent stop can always find and stop the
                // consumer instead of returning while it is starting up.
                registry.put(projectId, registration);
            }
            try {
                consumer.start();
            } catch (Exception e) {
                // start() may already have allocated the MQClientInstance / Netty threads
                // before failing; shut it down or they leak for the life of the process.
                synchronized (this) {
                    if (registry.get(projectId) == registration) {
                        registry.remove(projectId);
                    }
                }
                processor.stopped.set(true);
                shutdownConsumer(consumer);
                if (processor.releaseLeaseOrDefer()) {
                    lock.close();
                }
                leaseHandled = true;
                throw new IllegalStateException("RocketMQ consumer start failed: "
                        + e.getMessage(), e);
            }
            // A stop may have raced start(): ensureStopped already removed the registration,
            // set stopped and shut the consumer down. Check and mark under the manager lock so
            // a concurrent Stop cannot interleave between the check and markCdcRunning.
            boolean stoppedDuringStart = false;
            boolean releaseLeaseHere = false;
            RuntimeException markFailure = null;
            synchronized (this) {
                Registration current = registry.get(projectId);
                if (processor.stopped.get() || current != registration
                        || !stillEnabled(projectId)) {
                    stoppedDuringStart = true;
                    processor.stopped.set(true);
                    if (current == registration) {
                        registry.remove(projectId);
                        releaseLeaseHere = true;
                    }
                } else {
                    try {
                        taskStore.markCdcRunning(projectId);
                    } catch (RuntimeException e) {
                        markFailure = e;
                    }
                }
            }
            if (stoppedDuringStart) {
                shutdownConsumer(consumer);
                if (releaseLeaseHere && processor.releaseLeaseOrDefer()) {
                    lock.close();
                }
                leaseHandled = true;
                return;
            }
            if (markFailure != null) {
                // The consumer is already running: remove it and release its lease instead of
                // leaving an unregistered reader behind after the start call failed. A lease
                // deferred because a listener is still in flight is released by endDelivery.
                synchronized (this) {
                    if (registry.get(projectId) == registration) {
                        registry.remove(projectId);
                    }
                }
                processor.stopped.set(true);
                shutdownConsumer(consumer);
                if (processor.releaseLeaseOrDefer()) {
                    lock.close();
                }
                leaseHandled = true;
                throw markFailure;
            }
            if (processor.stopped.get()) {
                return;
            }
            log.info("RocketMQ source consumer for project {} started on {} (topic {}, group {})",
                    projectId, lock.owner(), topic, group);
        } catch (RuntimeException e) {
            if (!leaseHandled) {
                lock.close();
            }
            log.warn("Could not start the RocketMQ source consumer for project {}: {}",
                    projectId, e.getMessage());
            recordStartFailure(projectId, e);
            throw e;
        }
    }

    private void recordStartFailure(Long projectId, RuntimeException e) {
        if (taskStore == null || projectDisabled(projectId)) {
            return;
        }
        try {
            String detail = e.getMessage() == null ? e.toString() : e.getMessage();
            taskStore.recordCdcFailure(projectId,
                    "error.project.mqSource.startFailed: " + detail);
        } catch (RuntimeException ignored) {
            // Best-effort status update; the original start failure is what the caller needs.
        }
    }

    private boolean stillEnabled(Long projectId) {
        if (projectRepository == null) {
            return true;
        }
        return projectRepository.findById(projectId)
                .map(p -> Boolean.TRUE.equals(p.getEnabled())).orElse(false);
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

    private synchronized boolean isRegistered(Long projectId, Registration registration) {
        return registry.get(projectId) == registration;
    }

    /** Delays a suspended queue with a bounded exponential backoff (1s .. 30s). */
    private static long suspendDelayMs(List<MessageExt> messages) {
        int max = 0;
        if (messages != null) {
            for (MessageExt message : messages) {
                if (message != null) {
                    max = Math.max(max, message.getReconsumeTimes());
                }
            }
        }
        return Math.min(30_000L, 1_000L << Math.min(max, 5));
    }

    public void ensureStopped(Long projectId) {
        ensureStopped(projectId, null);
    }

    /**
     * Stops only when {@code expected} still owns the registration. A delayed lease-lost
     * stopper from an old consumer must not tear down a newer consumer created after restart.
     */
    private void ensureStopped(Long projectId, Processor expected) {
        Registration registration;
        synchronized (this) {
            Registration current = registry.get(projectId);
            if (expected != null && (current == null || current.processor() != expected)) {
                return;
            }
            stopGenerations.merge(projectId, 1L, Long::sum);
            registration = registry.remove(projectId);
        }
        if (registration == null) {
            return;
        }
        registration.processor().stopped.set(true);
        try {
            registration.consumer().shutdown();
        } catch (RuntimeException e) {
            log.debug("RocketMQ consumer shutdown for project {}: {}", projectId, e.toString());
        }
        boolean closeNow = registration.processor().releaseLeaseOrDefer();
        if (closeNow) {
            registration.lock().close();
            log.info("RocketMQ source consumer for project {} stopped", projectId);
        } else {
            // shutdown() waited up to 10s; a listener still inside a target commit keeps the
            // lease until it returns so no other node can start a second consumer meanwhile.
            log.warn("RocketMQ source consumer for project {} did not stop within the wait;"
                    + " keeping its lease until the in-flight listener returns", projectId);
        }
    }

    public boolean isRunning(Long projectId) {
        return registry.containsKey(projectId);
    }

    public Status status(Long projectId) {
        Registration registration = registry.get(projectId);
        if (registration == null) {
            return null;
        }
        return new Status(!registration.processor().stopped.get(),
                registration.processor().topic, registration.processor().group,
                registration.processor().lastPollAt, registration.processor().lastError);
    }

    public List<KafkaSourceOffset> offsets(Long projectId) {
        return offsets.findByProjectIdOrderByTopicAscPartitionAsc(projectId);
    }

    public void evictProject(Long projectId) {
        stopGenerations.remove(projectId);
    }

    public void drain() {
        shuttingDown.set(true);
        for (Long projectId : new ArrayList<>(registry.keySet())) {
            ensureStopped(projectId);
        }
    }

    @EventListener(ContextClosedEvent.class)
    public void onShutdown() {
        drain();
    }

    /**
     * RocketMQ stores consumer offsets on the broker; a target change cannot clear them from
     * this node without an admin tool. Drop our display rows and tell the operator to reset
     * the group before the next start.
     */
    public void resetConsumerGroup(Project project) {
        offsets.deleteByProjectId(project.getId());
        log.warn("RocketMQ source project {} target changed; reset consumer group '{}' offsets"
                        + " in RocketMQ before starting it again",
                project.getId(), MqSourceBatch.resolveGroupId(
                        contextFactory.parseConfig(project), project.getId()));
    }

    private KafkaTarget sourceTarget(Project project) {
        Long id = project.getSourceKafkaId();
        KafkaTarget source = id == null ? null : kafkaTargets.findById(id).orElse(null);
        if (source == null || source.getMqTypeOrDefault() != MqType.ROCKETMQ) {
            throw new IllegalStateException("error.project.mqSource.target.required");
        }
        return source;
    }

    private static void shutdownConsumer(DefaultMQPushConsumer consumer) {
        try {
            consumer.shutdown();
        } catch (RuntimeException e) {
            log.debug("RocketMQ consumer shutdown failed: {}", e.toString());
        }
    }

    public record Status(boolean running, String topic, String groupId, Instant lastPollAt,
                         String lastError) {
    }

    private record Registration(Processor processor, DefaultMQPushConsumer consumer,
                                SyncLockService.LockHandle lock) {
    }

    private final class Processor {
        private final Project project;
        private final SyncConfig config;
        private final SyncContext ctx;
        private final CdcTargetTransactionFactory targets;
        private final KafkaSourceTableBindings bindings;
        private final String topic;
        private final String group;
        private final SyncLockService.LockHandle lease;
        private final AtomicBoolean stopped = new AtomicBoolean();
        private final Object leaseMonitor = new Object();
        private int activeDeliveries;
        private int consecutiveFailures;
        private boolean releaseLeaseWhenIdle;
        private volatile Instant lastPollAt;
        private volatile String lastError;
        private final MqSourcePoisonState poison = new MqSourcePoisonState();

        private Processor(Project project, SyncConfig config, SyncContext ctx,
                          SyncLockService.LockHandle lease) {
            this.project = project;
            this.config = config;
            this.ctx = ctx;
            this.lease = lease;
            this.topic = MqSourceBatch.requireTopic(config);
            this.group = MqSourceBatch.resolveGroupId(config, project.getId());
            CdcRuntimeStats stats = new CdcRuntimeStats();
            this.targets = new CdcTargetTransactionFactory(stats,
                    properties.getQueryTimeoutSeconds(), redisTargets, redisWriter, null,
                    properties::cdcApplyBatchSize, null, null);
            this.bindings = new KafkaSourceTableBindings(ctx, config);
        }

        /** Marks one listener invocation active; false once stop has been requested. */
        private boolean beginDelivery() {
            synchronized (leaseMonitor) {
                if (stopped.get()) {
                    return false;
                }
                activeDeliveries++;
                return true;
            }
        }

        /** Closes a deferred lease when the last in-flight listener returns. */
        private void endDelivery() {
            boolean close = false;
            synchronized (leaseMonitor) {
                if (activeDeliveries > 0) {
                    activeDeliveries--;
                }
                if (activeDeliveries == 0 && releaseLeaseWhenIdle) {
                    releaseLeaseWhenIdle = false;
                    close = true;
                }
            }
            if (close) {
                lease.close();
                log.info("RocketMQ source consumer for project {} stopped after its"
                        + " in-flight listener returned", project.getId());
            }
        }

        private void resetFailures() {
            consecutiveFailures = 0;
        }

        /**
         * Stops this consumer after repeated non-quarantinable failures (schema conflict,
         * permission/DDL errors, a persistent target outage) instead of suspending the queue
         * forever. The project stays enabled; ScheduleReconciler restarts it shortly while the
         * task's ERROR status keeps the failure visible.
         */
        private void stopAfterRepeatedFailures(long projectId) {
            boolean stop;
            synchronized (leaseMonitor) {
                consecutiveFailures++;
                stop = consecutiveFailures >= MAX_FAILURE_ATTEMPTS_BEFORE_RESTART;
            }
            if (stop && stopped.compareAndSet(false, true)) {
                log.error("RocketMQ source project {} failed {} consecutive deliveries;"
                        + " stopping the consumer so a reconciliation tick restarts it",
                        projectId, consecutiveFailures);
                Thread stopper = new Thread(() -> ensureStopped(projectId, this),
                        "jync-rocketmq-failed-" + projectId);
                stopper.setDaemon(true);
                stopper.start();
            }
        }

        /** True when ensureStopped may close the lease now; otherwise endDelivery closes it. */
        private boolean releaseLeaseOrDefer() {
            synchronized (leaseMonitor) {
                if (activeDeliveries == 0) {
                    return true;
                }
                releaseLeaseWhenIdle = true;
                return false;
            }
        }

        private void process(List<MessageExt> messages) throws Exception {
            lastPollAt = Instant.now();
            List<MqSourceBatch.Item> items = new ArrayList<>();
            for (MessageExt message : messages) {
                String key = message.getKeys();
                String value = message.getBody() == null ? null
                        : new String(message.getBody(), java.nio.charset.StandardCharsets.UTF_8);
                Optional<KafkaSourceEvent> decoded;
                try {
                    decoded = decoder.decode(message.getTopic(),
                            message.getQueueId(), message.getQueueOffset(), key, value, config);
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
                        // skip one schema's rows silently; keep retrying visibly instead.
                        throw e;
                    }
                    // Count attempts per record, not via broker reconsumeTimes: orderly
                    // SUSPEND increments every message of the batch together.
                    String poisonKey = "rmq:" + message.getTopic() + ":"
                            + message.getQueueId() + "@" + message.getQueueOffset();
                    if (poison.isSkipped(poisonKey)) {
                        continue;
                    }
                    int attempts = poison.incrementAttempts(poisonKey);
                    if (attempts < MqSourceBatch.POISON_SKIP_AFTER) {
                        throw e;
                    }
                    // Skip only this record, not the batch: the other messages must still be
                    // applied. Blocking the queue forever would strand every later event.
                    log.error("RocketMQ source project {}: skipping poison message {}@{} after"
                                    + " {} deliveries ({}): {}", project.getId(),
                            message.getQueueId(), message.getQueueOffset(),
                            attempts, e.messageKey(), e.getMessage());
                    poison.markSkipped(poisonKey);
                    continue;
                }
            }
            if (items.isEmpty()) {
                return;
            }
            List<MqSourceBatch.Group> groups = MqSourceBatch.group(project.getId(), items,
                    bindings, poison, null);
            if (groups.isEmpty()) {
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
                for (MqSourceBatch.Group group : groups) {
                    bindings.invalidate(group.binding().getTable());
                }
                if (!MqSourceBatch.isDeterministicRowError(e)) {
                    throw e;
                }
                List<MqSourceBatch.Group> fresh = MqSourceBatch.group(
                        project.getId(), items, bindings, poison, null);
                long[] counts = MqSourceBatch.applyIsolating(project, ctx, targets, fresh,
                        poison);
                upserts = counts[0];
                deletes = counts[1];
            }
            SyncResult result = new SyncResult();
            result.setRowsInserted(upserts);
            result.setRowsDeleted(deletes);
            result.setTablesProcessed((int) items.stream()
                    .map(item -> item.event().table().toUpperCase(java.util.Locale.ROOT))
                    .distinct().count());
            taskStore.recordBatchOutcome(project.getId(), result);
        }

        /** Clears per-record retry state after a successful delivery, including empty batches. */
        private void clearPoisonState() {
            poison.clear();
        }

        private boolean renewLease() {
            return ctx.renewLease();
        }
    }
}
