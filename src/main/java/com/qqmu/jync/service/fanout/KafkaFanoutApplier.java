package com.qqmu.jync.service.fanout;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.service.cdc.CdcBeforeImages;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.kafka.JyncEventHeaders;
import com.qqmu.jync.service.kafka.KafkaEventCodec;
import com.qqmu.jync.service.kafka.KafkaTopics;
import com.qqmu.jync.service.sync.ColumnCleanser;
import com.qqmu.jync.service.sync.SyncContext;

import lombok.extern.slf4j.Slf4j;

/**
 * Publishes a fan-out project's captured changes to one Kafka target.
 *
 * <p>The capture side publishes every row once to the shared transport; this applier turns
 * each target's copy into the same JSON contract as a single-target Kafka project. A
 * baseline transaction ({@code baseline:...}) becomes SNAPSHOT events, streamed transactions
 * become UPSERT/DELETE. Delivery is at-least-once: the worker only acknowledges after flush
 * and every send callback succeeded.
 */
@Slf4j
public final class KafkaFanoutApplier implements EventApplier {

    private final SyncContext sourceCtx;
    private final KafkaTarget target;
    private final Producer<String, String> producer;
    private final CdcBindingResolver bindings;
    private final CdcRuntimeStats stats;
    private final KafkaEventCodec codec = new KafkaEventCodec();
    private final Map<String, ColumnCleanser> cleansers = new HashMap<>();
    /** Per-table topic and header bytes; a target's template is fixed for the run. */
    private final Map<String, TopicHeaders> topicCache = new HashMap<>();
    private static final byte[] OP_UPSERT_BYTES =
            KafkaEventCodec.OP_UPSERT.getBytes(StandardCharsets.UTF_8);
    private static final byte[] OP_DELETE_BYTES =
            KafkaEventCodec.OP_DELETE.getBytes(StandardCharsets.UTF_8);
    private static final byte[] OP_SNAPSHOT_BYTES =
            KafkaEventCodec.OP_SNAPSHOT.getBytes(StandardCharsets.UTF_8);

    private record TopicHeaders(String topic, byte[] table, byte[] schema) {
    }

    public KafkaFanoutApplier(SyncContext sourceCtx, KafkaTarget target,
                              Producer<String, String> producer, CdcBindingResolver bindings,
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
            // The target asked for changes only; the shared baseline still produces SNAPSHOT
            // events for the primary target, but this sink must not publish them.
            return;
        }
        AtomicReference<Exception> failure = new AtomicReference<>();
        Map<String, Long> upserts = new HashMap<>();
        Map<String, Long> deletes = new HashMap<>();
        Long projectId = sourceCtx.projectId();
        byte[] projectHeader = String.valueOf(projectId).getBytes(StandardCharsets.UTF_8);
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
                throw new FanoutFatalTargetException("Kafka fan-out target "
                        + target.getName() + " does not support TRUNCATE events for "
                        + event.schema() + "." + event.table()
                        + "; truncate the topic/downstream state manually or use a JDBC target",
                        null);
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
            // The copy exists only because apply() mutates: with no rules for this table the
            // shared event row can go straight to the codec (fan-out targets only read it).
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
                    CdcBeforeImages.recordOversize(stats, "Kafka fan-out target "
                            + target.getName() + " UPDATE on " + event.table());
                } else {
                    beforeJson = codec.encodeObject(binding, before);
                    if (CdcBeforeImages.utf8Exceeds(beforeJson, beforeMaxBytes)) {
                        before = null;
                        beforeJson = null;
                        CdcBeforeImages.recordOversize(stats, "Kafka fan-out target "
                                + target.getName() + " UPDATE on " + event.table());
                    }
                }
            }
            String key;
            String value;
            String topic;
            byte[] tableHeader;
            byte[] schemaHeader;
            try {
                if (delete && !snapshot && target.isTombstoneDeletes()) {
                    key = codec.key(binding, row, target.getKeyMode());
                    if (key == null) {
                        skipped++;
                        continue;
                    }
                    value = null;
                } else {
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
                    if (!delete && before != null && encoded != null
                            && CdcBeforeImages.requestExceeds(encoded.key(), encoded.value(),
                                    target.effectiveMaxRequestBytes(), binding.getTable(),
                                    binding.getDatabase(), projectId)) {
                        encoded = codec.encodeUpsert(binding, row, target.getKeyMode(),
                                projectId, null, null);
                        before = null;
                        if (encoded != null && encoded.value() != null
                                && !CdcBeforeImages.requestExceeds(encoded.key(),
                                        encoded.value(), target.effectiveMaxRequestBytes(),
                                        binding.getTable(), binding.getDatabase(), projectId)) {
                            CdcBeforeImages.recordRequestOversize(stats, "Kafka fan-out target "
                                    + target.getName() + " UPDATE on " + event.table());
                        }
                    }
                    if (encoded == null || encoded.value() == null) {
                        if (encoded == null) {
                            skipped++;
                        }
                        continue;
                    }
                    key = encoded.key();
                    value = encoded.value();
                }
                String cacheKey = cacheKey(event.schema(), event.table());
                TopicHeaders cached = topicCache.get(cacheKey);
                if (cached == null) {
                    String resolvedTopic = KafkaTopics.resolve(target.getTopicTemplate(),
                            projectId, event.schema(), event.table());
                    cached = new TopicHeaders(resolvedTopic,
                            nullSafe(event.table()).getBytes(StandardCharsets.UTF_8),
                            nullSafe(event.schema()).getBytes(StandardCharsets.UTF_8));
                    topicCache.put(cacheKey, cached);
                }
                topic = cached.topic();
                tableHeader = cached.table();
                schemaHeader = cached.schema();
            } catch (IllegalArgumentException e) {
                // The same row/encoding/topic fails on every retry: parking the target is
                // the only safe outcome, matching the single-target Kafka classifier.
                throw new FanoutFatalTargetException("Kafka fan-out target " + target.getName()
                        + " cannot encode a row: " + e.getMessage(), e);
            }
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
            byte[] opHeader = snapshot ? OP_SNAPSHOT_BYTES
                    : (delete ? OP_DELETE_BYTES : OP_UPSERT_BYTES);
            record.headers().add(JyncEventHeaders.OP, opHeader);
            record.headers().add(JyncEventHeaders.TABLE, tableHeader);
            record.headers().add(JyncEventHeaders.SCHEMA, schemaHeader);
            record.headers().add(JyncEventHeaders.PROJECT, projectHeader);
            try {
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        failure.compareAndSet(null, exception);
                    }
                });
            } catch (RuntimeException e) {
                if (e instanceof org.apache.kafka.common.errors.RecordTooLargeException) {
                    throw new FanoutFatalTargetException("Kafka fan-out target "
                            + target.getName() + " rejected an oversized record: "
                            + e.getMessage(), e);
                }
                throw failure("Kafka send failed for table " + event.table(), e);
            }
            Map<String, Long> tally = snapshot || !delete ? upserts : deletes;
            tally.merge(binding.getTable(), 1L, Long::sum);
        }
        try {
            producer.flush();
        } catch (RuntimeException e) {
            throw failure("Kafka flush failed", e);
        }
        Exception error = failure.get();
        if (error != null) {
            if (error instanceof org.apache.kafka.common.errors.RecordTooLargeException) {
                throw new FanoutFatalTargetException("Kafka fan-out target " + target.getName()
                        + " rejected an oversized record: " + error.getMessage(), error);
            }
            throw failure("Kafka delivery failed", error);
        }
        if (skipped > 0) {
            // Keep parity with the single-target Kafka sink: a row without a complete key
            // is skipped, but the loss is visible instead of silent.
            log.warn("Kafka fan-out target {} skipped {} row(s) without a complete primary key",
                    target.getName(), skipped);
        }
        countOnce(transactionId == null ? commitPosition : transactionId, upserts, deletes);
    }

    @Override
    public void applyDdl(ChangeEvent event) {
        // Topics have no schema to migrate; the JSON contract is versioned by the docs.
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

    private static SQLException failure(String message, Exception cause) {
        return new SQLException(message + (cause.getMessage() == null
                ? "" : ": " + cause.getMessage()), cause);
    }
}
