package com.qqmu.jync.service.fanout;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;

import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.service.cdc.CdcBeforeImages;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.kafka.JyncEventHeaders;
import com.qqmu.jync.service.kafka.RocketMqKeyQueueSelector;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.kafka.KafkaEventCodec;
import com.qqmu.jync.service.kafka.RocketMqTopics;
import com.qqmu.jync.service.sync.ColumnCleanser;
import com.qqmu.jync.service.sync.SyncContext;

import lombok.extern.slf4j.Slf4j;

/**
 * Publishes a fan-out project's captured changes to one RocketMQ target.
 *
 * <p>Mirrors {@link KafkaFanoutApplier}: the capture side publishes every row once to the
 * shared transport, this applier turns each target's copy into the same JSON contract
 * (SNAPSHOT / UPSERT / DELETE). RocketMQ has no tombstone: a DELETE is always a JSON event,
 * so the target's tombstone flag is deliberately ignored.
 *
 * <p>Sends are asynchronous ({@code send(Message, SendCallback)}); the transaction returns
 * only after every callback settled and the first failure is surfaced. The worker then keeps
 * the spool position, so a failed transaction is replayed (at-least-once).
 */
@Slf4j
public final class RocketMqFanoutApplier implements EventApplier {

    private final SyncContext sourceCtx;
    private final KafkaTarget target;
    private final DefaultMQProducer producer;
    private final CdcBindingResolver bindings;
    private final CdcRuntimeStats stats;
    private final KafkaEventCodec codec = new KafkaEventCodec();
    private final Map<String, ColumnCleanser> cleansers = new HashMap<>();
    /** Per-table topic and user-property values; a target's template is fixed for the run. */
    private final Map<String, TopicProperties> topicCache = new HashMap<>();

    private record TopicProperties(String topic, String table, String schema) {
    }

    public RocketMqFanoutApplier(SyncContext sourceCtx, KafkaTarget target,
                                 DefaultMQProducer producer, CdcBindingResolver bindings,
                                 CdcRuntimeStats stats) {
        this.sourceCtx = sourceCtx;
        this.target = target;
        this.producer = producer;
        this.bindings = bindings;
        this.stats = stats;
    }

    @Override
    public void applyTransaction(String transactionId, String commitPosition,
                                 List<ChangeEvent> rows) throws Exception {
        if (rows == null || rows.isEmpty()) {
            return;
        }
        boolean snapshot = transactionId != null && transactionId.startsWith("baseline");
        if (snapshot && target.isSkipFullLoad()) {
            return;
        }
        AsyncGate gate = new AsyncGate();
        Map<String, Long> upserts = new HashMap<>();
        Map<String, Long> deletes = new HashMap<>();
        Long projectId = sourceCtx.projectId();
        String projectProperty = String.valueOf(projectId);
        String tags = target.getTags() == null || target.getTags().isBlank()
                ? null : target.getTags();
        boolean targetWantsBefore = target.isIncludeBefore();
        int skipped = 0;
        String lastSchema = null;
        String lastTable = null;
        CdcTableBinding lastBinding = null;
        boolean haveLast = false;
        for (ChangeEvent event : rows) {
            if (event == null || event.kind() != ChangeEvent.EventKind.ROW) {
                continue;
            }
            if (event.operation() == ChangeEvent.ChangeOperation.TRUNCATE) {
                throw new FanoutFatalTargetException("RocketMQ fan-out target "
                        + target.getName() + " does not support TRUNCATE events for "
                        + event.schema() + "." + event.table()
                        + "; reset the downstream state manually or use a JDBC target", null);
            }
            CdcTableBinding binding;
            if (haveLast && java.util.Objects.equals(lastSchema, event.schema())
                    && java.util.Objects.equals(lastTable, event.table())) {
                binding = lastBinding;
            } else {
                binding = bindings.resolve(event.schema(), event.table());
                lastSchema = event.schema();
                lastTable = event.table();
                lastBinding = binding;
                haveLast = true;
            }
            if (binding == null || !binding.isApplicable()) {
                continue;
            }
            Map<String, Object> source = event.operation() == ChangeEvent.ChangeOperation.DELETE
                    && event.oldRow() != null ? event.oldRow() : event.row();
            if (source == null) {
                continue;
            }
            ColumnCleanser cleanser = cleansers.computeIfAbsent(binding.getTable(),
                    table -> ColumnCleanser.forTable(sourceCtx.getConfig(), table));
            // Same rule as the Kafka applier: the copy only protects the shared event row
            // from apply()'s mutation; with no rules for this table the row goes as-is.
            Map<String, Object> row = cleanser.isNoOp()
                    ? source : cleanser.apply(new java.util.LinkedHashMap<>(source));
            boolean delete = event.operation() == ChangeEvent.ChangeOperation.DELETE;
            Map<String, Object> before = null;
            if (!delete && !snapshot && targetWantsBefore
                    && event.oldRow() != null && !event.oldRow().isEmpty()) {
                before = cleanser.isNoOp() ? event.oldRow()
                        : cleanser.apply(new java.util.LinkedHashMap<>(event.oldRow()));
            }
            String beforeJson = null;
            int beforeMaxBytes = target.effectiveBeforeMaxBytes();
            if (before != null && beforeMaxBytes > 0) {
                if (CdcBeforeImages.anyValueExceeds(before, beforeMaxBytes)) {
                    before = null;
                    CdcBeforeImages.recordOversize(stats, "RocketMQ fan-out target "
                            + target.getName() + " UPDATE on " + event.table());
                } else {
                    beforeJson = codec.encodeObject(binding, before);
                    if (CdcBeforeImages.utf8Exceeds(beforeJson, beforeMaxBytes)) {
                        before = null;
                        beforeJson = null;
                        CdcBeforeImages.recordOversize(stats, "RocketMQ fan-out target "
                                + target.getName() + " UPDATE on " + event.table());
                    }
                }
            }
            String key;
            String value;
            String op;
            String topic;
            String tableProperty;
            String schemaProperty;
            try {
                op = snapshot ? KafkaEventCodec.OP_SNAPSHOT
                        : (delete ? KafkaEventCodec.OP_DELETE : KafkaEventCodec.OP_UPSERT);
                KafkaEventCodec.Encoded encoded = snapshot
                        ? codec.encodeSnapshot(binding, row, target.getKeyMode(), projectId)
                        : (delete
                                ? codec.encodeDelete(binding, row, target.getKeyMode(),
                                        projectId, null)
                                : beforeJson != null
                                        ? codec.encodeUpsertWithEncodedBefore(binding, row,
                                                target.getKeyMode(), projectId, null,
                                                before, beforeJson)
                                        : codec.encodeUpsert(binding, row,
                                                target.getKeyMode(), projectId, null,
                                                before));
                if (encoded == null || encoded.value() == null) {
                    if (encoded == null) {
                        skipped++;
                    }
                    continue;
                }
                key = encoded.key();
                value = encoded.value();
                String cacheKey = cacheKey(event.schema(), event.table());
                TopicProperties cached = topicCache.get(cacheKey);
                if (cached == null) {
                    cached = new TopicProperties(
                            RocketMqTopics.resolve(target.getTopicTemplate(), projectId,
                                    event.schema(), event.table()),
                            nullSafe(event.table()), nullSafe(event.schema()));
                    topicCache.put(cacheKey, cached);
                }
                topic = cached.topic();
                tableProperty = cached.table();
                schemaProperty = cached.schema();
            } catch (IllegalArgumentException e) {
                // The same row keeps failing on every replay: park the target instead of
                // spinning the spool.
                throw new FanoutFatalTargetException("RocketMQ fan-out target "
                        + target.getName() + " cannot encode a row: " + e.getMessage(), e);
            }
            Message message = new Message(topic, tags, key,
                    value.getBytes(StandardCharsets.UTF_8));
            message.putUserProperty(JyncEventHeaders.OP, op);
            message.putUserProperty(JyncEventHeaders.TABLE, tableProperty);
            message.putUserProperty(JyncEventHeaders.SCHEMA, schemaProperty);
            message.putUserProperty(JyncEventHeaders.PROJECT, projectProperty);
            send(gate, message, event.table());
            Map<String, Long> tally = snapshot || !delete ? upserts : deletes;
            tally.merge(binding.getTable(), 1L, Long::sum);
        }
        Exception failure = gate.await(
                Math.max(1_000L, producer.getSendMsgTimeout() + 5_000L));
        if (failure != null) {
            // A message the client rejects permanently — by far the most common being a body
            // over the broker's maximum (one oversized TEXT/BLOB row rejected synchronously)
            // — fails identically on every replay. Restarting the worker every five minutes
            // would leave the target stuck forever with no visible reason, so classify it as
            // fatal and let the supervisor park the target with the error.
            Throwable root = failure;
            while (root != null) {
                if (root instanceof MQClientException && root.getMessage() != null
                        && root.getMessage().toLowerCase(Locale.ROOT)
                                .contains("size over max")) {
                    throw new FanoutFatalTargetException("RocketMQ fan-out target "
                            + target.getName() + " rejected a message permanently: "
                            + root.getMessage(), failure);
                }
                root = root.getCause();
            }
            int extra = gate.extraFailures();
            throw new SQLException("RocketMQ fan-out target " + target.getName()
                    + " delivery failed: " + failure.getMessage()
                    + (extra > 0 ? " (and " + extra
                            + " more send failure(s) in this transaction)" : ""), failure);
        }
        if (skipped > 0) {
            log.warn("RocketMQ fan-out target {} skipped {} row(s) without a complete"
                    + " primary key", target.getName(), skipped);
        }
        countOnce(transactionId == null ? commitPosition : transactionId, upserts, deletes);
    }

    @Override
    public void applyDdl(ChangeEvent event) {
        // Topics have no schema to migrate; the JSON contract is versioned by the docs.
    }

    private void send(AsyncGate gate, Message message, String table) {
        gate.started();
        try {
            // Key-affine queue selection, same contract as the CDC target path: events of
            // one row stay in one queue so their order survives the async dispatch.
            producer.send(message, RocketMqKeyQueueSelector.BY_KEY, message.getKeys(),
                    new SendCallback() {
                @Override
                public void onSuccess(SendResult result) {
                    gate.done(null, table);
                }

                @Override
                public void onException(Throwable e) {
                    gate.done(e, table);
                }
            });
        } catch (Exception e) {
            // Synchronous client rejection (queue full, producer not started, …): the
            // transaction must fail rather than report a partially delivered batch.
            gate.done(e, table);
        }
    }

    private void countOnce(String transactionId, Map<String, Long> upserts,
                           Map<String, Long> deletes) {
        if (stats == null) {
            return;
        }
        for (Map.Entry<String, Long> entry : upserts.entrySet()) {
            if (stats.claimFanoutTableMetric(transactionId, entry.getKey(), true)) {
                stats.addTableUpserts(entry.getKey(), entry.getValue());
            }
        }
        for (Map.Entry<String, Long> entry : deletes.entrySet()) {
            if (stats.claimFanoutTableMetric(transactionId, entry.getKey(), false)) {
                stats.addTableDeletes(entry.getKey(), entry.getValue());
            }
        }
    }

    private static String cacheKey(String schema, String table) {
        return (schema == null ? "\u0000" : schema) + '\u0000'
                + (table == null ? "\u0000" : table);
    }

    private static String nullSafe(String value) {
        return value == null ? "" : value;
    }

    /** One transaction's outstanding async sends and the first failure. */
    private static final class AsyncGate {
        private final Object lock = new Object();
        private final AtomicReference<Exception> failure = new AtomicReference<>();
        private final java.util.concurrent.atomic.AtomicInteger failures =
                new java.util.concurrent.atomic.AtomicInteger();
        private int inFlight;

        void started() {
            synchronized (lock) {
                inFlight++;
            }
        }

        /** Failures beyond the first one kept as the cause; zero when only one send failed. */
        int extraFailures() {
            return Math.max(0, failures.get() - 1);
        }

        void done(Throwable error, String table) {
            if (error != null) {
                failures.incrementAndGet();
                failure.compareAndSet(null, new SQLException(
                        "RocketMQ send failed for table " + table + ": " + error.getMessage(),
                        error));
            }
            synchronized (lock) {
                if (inFlight > 0) {
                    inFlight--;
                }
                lock.notifyAll();
            }
        }

        Exception await(long timeoutMs) throws SQLException {
            long deadline = System.currentTimeMillis() + timeoutMs;
            synchronized (lock) {
                while (inFlight > 0) {
                    long left = deadline - System.currentTimeMillis();
                    if (left <= 0) {
                        return new SQLException("RocketMQ sends did not complete within "
                                + timeoutMs + " ms; the transaction will be replayed");
                    }
                    try {
                        lock.wait(left);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return new SQLException("Interrupted while waiting for RocketMQ sends", e);
                    }
                }
            }
            return failure.get();
        }
    }
}
