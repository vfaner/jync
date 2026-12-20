package com.qqmu.jync.service.kafka;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;

import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.service.cdc.CdcBeforeImages;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;
import com.qqmu.jync.service.sync.ColumnCleanser;
import com.qqmu.jync.service.sync.SyncContext;

import lombok.extern.slf4j.Slf4j;

/**
 * RocketMQ flavour of the CDC target transaction. Every message is handed to the producer
 * asynchronously; {@link #commit()} waits for all callbacks and throws when any send failed,
 * so the source position stays put and the whole transaction is republished (at-least-once).
 */
@Slf4j
public final class RocketMqCdcTargetTransaction implements CdcTargetTransaction {

    private final SyncContext ctx;
    private final KafkaTarget target;
    private final DefaultMQProducer producer;
    private final CdcRuntimeStats stats;
    private final KafkaEventCodec codec = new KafkaEventCodec();
    /** Run-scoped column-rule cache, shared by every transaction of one consumer run. */
    private final Map<String, ColumnCleanser> cleansers;
    private final Map<String, Long> upsertsByTable = new LinkedHashMap<>();
    private final Map<String, Long> deletesByTable = new LinkedHashMap<>();
    /**
     * Async sends: one transaction hands every message to the client, then commit waits for
     * all callbacks. A failure throws from commit, so the source position stays put and the
     * transaction is republished (the usual at-least-once contract).
     */
    private final Object completion = new Object();
    private final AtomicReference<Exception> sendFailure = new AtomicReference<>();
    private final java.util.concurrent.atomic.AtomicInteger sendFailures =
            new java.util.concurrent.atomic.AtomicInteger();
    private int inFlight;
    private boolean committed;
    private long skipped;

    public RocketMqCdcTargetTransaction(SyncContext ctx, KafkaTarget target,
                                       DefaultMQProducer producer, CdcRuntimeStats stats) {
        this(ctx, target, producer, stats, new java.util.concurrent.ConcurrentHashMap<>());
    }

    /**
     * @param cleansers the run-scoped column-rule cache; the factory passes the same map to
     *                  every transaction it opens
     */
    public RocketMqCdcTargetTransaction(SyncContext ctx, KafkaTarget target,
                                       DefaultMQProducer producer, CdcRuntimeStats stats,
                                       Map<String, ColumnCleanser> cleansers) {
        this.ctx = ctx;
        this.target = target;
        this.producer = producer;
        this.stats = stats;
        this.cleansers = cleansers;
    }

    @Override
    public void applyUpserts(CdcTableBinding binding, List<Map<String, Object>> rows)
            throws SQLException {
        publish(binding, rows, KafkaEventCodec.OP_UPSERT, null);
    }

    @Override
    public void applyUpsertsWithBefore(CdcTableBinding binding,
                                       List<Map<String, Object>> rows,
                                       List<Map<String, Object>> beforeRows)
            throws SQLException {
        publish(binding, rows, KafkaEventCodec.OP_UPSERT, beforeRows);
    }

    @Override
    public void applyDeletes(CdcTableBinding binding, List<Map<String, Object>> rows)
            throws SQLException {
        publish(binding, rows, KafkaEventCodec.OP_DELETE, null);
    }

    @Override
    public void commit() throws SQLException {
        if (committed) {
            return;
        }
        committed = true;
        long timeoutMs = Math.max(1_000L, producer.getSendMsgTimeout() + 5_000L);
        long deadline = System.currentTimeMillis() + timeoutMs;
        synchronized (completion) {
            while (inFlight > 0) {
                long left = deadline - System.currentTimeMillis();
                if (left <= 0) {
                    throw new SQLException("RocketMQ sends did not complete within "
                            + timeoutMs + " ms; the transaction will be republished");
                }
                try {
                    completion.wait(left);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new SQLException("Interrupted while waiting for RocketMQ sends", e);
                }
            }
        }
        Exception error = sendFailure.get();
        if (error != null) {
            int extra = sendFailures.get() - 1;
            throw new SQLException(error.getMessage()
                    + (extra > 0 ? " (and " + extra
                            + " more send failure(s) in this transaction)" : ""), error);
        }
        upsertsByTable.forEach(stats::addTableUpserts);
        deletesByTable.forEach(stats::addTableDeletes);
        if (skipped > 0) {
            stats.addUnmappable(skipped);
            log.warn("RocketMQ target {} skipped {} row(s) without a complete primary key",
                    target.getName(), skipped);
        }
    }

    @Override
    public void close() {
        // commit() already waited for every callback; an aborted transaction is republished
        // from the same source position, and the producer itself belongs to the target
        // runtime, so there is nothing to release here.
    }

    private void publish(CdcTableBinding binding, List<Map<String, Object>> rows, String op,
                         List<Map<String, Object>> beforeRows)
            throws SQLException {
        if (rows == null || rows.isEmpty()) {
            return;
        }
        String topic = RocketMqTopics.resolve(target.getTopicTemplate(),
                ctx.getProject() == null ? null : ctx.getProject().getId(),
                binding.getDatabase(), binding.getTable());
        ColumnCleanser cleanser = cleansers.computeIfAbsent(binding.getTable(),
                table -> ColumnCleanser.forTable(ctx.getConfig(), table));
        long projectId = projectId();
        String tableProperty = nullSafe(binding.getTable());
        String schemaProperty = nullSafe(binding.getDatabase());
        String projectProperty = String.valueOf(projectId);
        boolean delete = KafkaEventCodec.OP_DELETE.equals(op);
        boolean useBefore = target.isIncludeBefore() && !delete
                && beforeRows != null && !beforeRows.isEmpty();
        long accepted = 0;
        for (int index = 0; index < rows.size(); index++) {
            Map<String, Object> source = rows.get(index);
            if (source == null) {
                continue;
            }
            Map<String, Object> row = cleanser.apply(source);
            Map<String, Object> before = null;
            if (useBefore) {
                Map<String, Object> rawBefore = index < beforeRows.size()
                        ? beforeRows.get(index) : null;
                if (rawBefore != null && !rawBefore.isEmpty()) {
                    before = cleanser.isNoOp() ? rawBefore
                            : cleanser.apply(new LinkedHashMap<>(rawBefore));
                }
            }
            String beforeJson = null;
            int beforeMaxBytes = target.effectiveBeforeMaxBytes();
            if (before != null && beforeMaxBytes > 0) {
                if (CdcBeforeImages.anyValueExceeds(before, beforeMaxBytes)) {
                    before = null;
                    CdcBeforeImages.recordOversize(stats, "RocketMQ target " + target.getName()
                            + " UPDATE on " + binding.getTable());
                } else {
                    beforeJson = codec.encodeObject(binding, before);
                    if (CdcBeforeImages.utf8Exceeds(beforeJson, beforeMaxBytes)) {
                        before = null;
                        beforeJson = null;
                        CdcBeforeImages.recordOversize(stats, "RocketMQ target " + target.getName()
                                + " UPDATE on " + binding.getTable());
                    }
                }
            }
            KafkaEventCodec.Encoded encoded = delete
                    ? codec.encodeDelete(binding, row, target.getKeyMode(), projectId, null)
                    : beforeJson != null
                            ? codec.encodeUpsertWithEncodedBefore(binding, row,
                                    target.getKeyMode(), projectId, null, before, beforeJson)
                            : codec.encodeUpsert(binding, row, target.getKeyMode(), projectId,
                                    null, before);
            if (encoded == null || encoded.value() == null) {
                skipped++;
                continue;
            }
            String key = encoded.key();
            String value = encoded.value();
            Message message = new Message(topic,
                    target.getTags() == null || target.getTags().isBlank()
                            ? null : target.getTags(),
                    key, value.getBytes(StandardCharsets.UTF_8));
            message.putUserProperty(JyncEventHeaders.OP, op);
            message.putUserProperty(JyncEventHeaders.TABLE, tableProperty);
            message.putUserProperty(JyncEventHeaders.SCHEMA, schemaProperty);
            message.putUserProperty(JyncEventHeaders.PROJECT, projectProperty);
            sendAsync(message, tableProperty);
            accepted++;
        }
        if (accepted > 0) {
            Map<String, Long> tally = delete ? deletesByTable : upsertsByTable;
            tally.merge(binding.getTable(), accepted, Long::sum);
        }
    }

    /**
     * Hands one message to RocketMQ's async sender. Failures (both the callback and a
     * synchronous client rejection) are recorded; commit reports the first one after every
     * callback has settled, so a partial batch never looks successful.
     */
    private void sendAsync(Message message, String table) {
        synchronized (completion) {
            inFlight++;
        }
        try {
            // Key-affine queue selection: events of one row stay in one queue, so their
            // relative order survives (the same guarantee Kafka's partitioner gives).
            producer.send(message, RocketMqKeyQueueSelector.BY_KEY, message.getKeys(),
                    new SendCallback() {
                @Override
                public void onSuccess(SendResult result) {
                    complete();
                }

                @Override
                public void onException(Throwable e) {
                    recordFailure(table, e);
                    complete();
                }
            });
        } catch (Exception e) {
            recordFailure(table, e);
            complete();
        }
    }

    /**
     * Keeps the first failure for the thrown cause and counts the rest: a broker-wide
     * outage fails every send, and reporting only the first one hides the scope.
     */
    private void recordFailure(String table, Throwable e) {
        sendFailures.incrementAndGet();
        sendFailure.compareAndSet(null,
                new SQLException("RocketMQ send failed for table "
                        + table + ": " + e.getMessage(), e));
    }

    private void complete() {
        synchronized (completion) {
            if (inFlight > 0) {
                inFlight--;
            }
            completion.notifyAll();
        }
    }

    private long projectId() {
        return ctx.getProject() == null || ctx.getProject().getId() == null
                ? 0L : ctx.getProject().getId();
    }

    private static String nullSafe(String value) {
        return value == null ? "" : value;
    }
}
