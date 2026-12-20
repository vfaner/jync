package com.qqmu.jync.service.kafka;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.service.cdc.CdcBeforeImages;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;
import com.qqmu.jync.service.sync.ColumnCleanser;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * Publishes one CDC transaction to Kafka.
 *
 * <p>Records are sent as the rows arrive and the transaction commits only after every send
 * callback has completed. A failure therefore leaves the source position untouched; replay
 * republishes the transaction, which is the usual at-least-once contract. The producer is
 * idempotent, so retries inside the client do not duplicate records for the same producer
 * session.
 */
public class KafkaCdcTargetTransaction implements CdcTargetTransaction {

    private static final Logger log = LoggerFactory.getLogger(KafkaCdcTargetTransaction.class);

    private final SyncContext ctx;
    private final KafkaTarget target;
    private final Producer<String, String> producer;
    private final CdcRuntimeStats stats;
    private final KafkaEventCodec codec = new KafkaEventCodec();
    /**
     * Table name -> cleanser. Owned by the run-scoped factory: a transaction object lives
     * for one source transaction, so a per-instance map recompiled every table's regex
     * rules for every transaction.
     */
    private final Map<String, ColumnCleanser> cleansers;
    private final AtomicReference<Exception> sendFailure = new AtomicReference<>();
    private final Map<String, Long> upsertsByTable = new HashMap<>();
    private final Map<String, Long> deletesByTable = new HashMap<>();
    private long skipped;
    private boolean committed;

    public KafkaCdcTargetTransaction(SyncContext ctx, KafkaTarget target,
                                     Producer<String, String> producer, CdcRuntimeStats stats) {
        this(ctx, target, producer, stats, new java.util.concurrent.ConcurrentHashMap<>());
    }

    /**
     * @param cleansers the run-scoped column-rule cache; the factory passes the same map to
     *                  every transaction it opens
     */
    public KafkaCdcTargetTransaction(SyncContext ctx, KafkaTarget target,
                                     Producer<String, String> producer, CdcRuntimeStats stats,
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
        try {
            producer.flush();
        } catch (RuntimeException e) {
            throw failure("Kafka flush failed", e);
        }
        Exception error = sendFailure.get();
        if (error != null) {
            throw failure("Kafka delivery failed", error);
        }
        // addTableUpserts/-Deletes also advance the project-wide totals; adding the sums
        // again would report every streamed row twice on the detail card.
        upsertsByTable.forEach(stats::addTableUpserts);
        deletesByTable.forEach(stats::addTableDeletes);
        if (skipped > 0) {
            stats.addUnmappable(skipped);
            log.warn("Kafka target {} skipped {} row(s) without a complete primary key",
                    target.getName(), skipped);
        }
    }

    @Override
    public void close() {
        // Records already handed to the producer may still be delivered; the position was not
        // advanced, so replay is the recovery path. Nothing to roll back.
    }

    private void publish(CdcTableBinding binding, List<Map<String, Object>> rows, String op,
                         List<Map<String, Object>> beforeRows)
            throws SQLException {
        if (rows == null || rows.isEmpty()) {
            return;
        }
        String topic = KafkaTopics.resolve(target.getTopicTemplate(),
                ctx.getProject() == null ? null : ctx.getProject().getId(),
                binding.getDatabase(), binding.getTable());
        ColumnCleanser cleanser = cleansers.computeIfAbsent(binding.getTable(),
                table -> ColumnCleanser.forTable(ctx.getConfig(), table));
        Long projectId = projectId();
        byte[] opHeader = op.getBytes(StandardCharsets.UTF_8);
        byte[] tableHeader = nullSafe(binding.getTable()).getBytes(StandardCharsets.UTF_8);
        byte[] schemaHeader = nullSafe(binding.getDatabase()).getBytes(StandardCharsets.UTF_8);
        byte[] projectHeader = String.valueOf(projectId).getBytes(StandardCharsets.UTF_8);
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
                            : cleanser.apply(new java.util.LinkedHashMap<>(rawBefore));
                }
            }
            String beforeJson = null;
            int beforeMaxBytes = target.effectiveBeforeMaxBytes();
            if (before != null && beforeMaxBytes > 0) {
                if (CdcBeforeImages.anyValueExceeds(before, beforeMaxBytes)) {
                    before = null;
                    CdcBeforeImages.recordOversize(stats, "Kafka target " + target.getName()
                            + " UPDATE on " + binding.getTable());
                } else {
                    beforeJson = codec.encodeObject(binding, before);
                    if (CdcBeforeImages.utf8Exceeds(beforeJson, beforeMaxBytes)) {
                        before = null;
                        beforeJson = null;
                        CdcBeforeImages.recordOversize(stats, "Kafka target " + target.getName()
                                + " UPDATE on " + binding.getTable());
                    }
                }
            }
            String key;
            String value;
            if (delete && target.isTombstoneDeletes()) {
                // A tombstone is intentionally a null value: compacted topics only drop the
                // key on null, and the headers still carry the operation and source table.
                key = codec.key(binding, row, target.getKeyMode());
                if (key == null) {
                    skipped++;
                    continue;
                }
                value = null;
            } else {
                KafkaEventCodec.Encoded encoded = delete
                        ? codec.encodeDelete(binding, row, target.getKeyMode(), projectId, null)
                        : beforeJson != null
                                ? codec.encodeUpsertWithEncodedBefore(binding, row,
                                        target.getKeyMode(), projectId, null, before, beforeJson)
                                : codec.encodeUpsert(binding, row, target.getKeyMode(),
                                        projectId, null, before);
                if (!delete && before != null && encoded != null
                        && CdcBeforeImages.requestExceeds(encoded.key(), encoded.value(),
                                target.effectiveMaxRequestBytes(), binding.getTable(),
                                binding.getDatabase(), projectId)) {
                    encoded = codec.encodeUpsert(binding, row, target.getKeyMode(), projectId,
                            null, null);
                    before = null;
                    if (encoded != null && encoded.value() != null
                            && !CdcBeforeImages.requestExceeds(encoded.key(), encoded.value(),
                                    target.effectiveMaxRequestBytes(), binding.getTable(),
                                    binding.getDatabase(), projectId)) {
                        // Only the before image pushed an otherwise-fitting record over the
                        // limit; an after-only record that is still oversized is left to the
                        // target's normal oversized-record path and must not be blamed on before.
                        CdcBeforeImages.recordRequestOversize(stats, "Kafka target "
                                + target.getName() + " UPDATE on " + binding.getTable());
                    }
                }
                if (encoded == null || encoded.value() == null) {
                    skipped++;
                    continue;
                }
                key = encoded.key();
                value = encoded.value();
            }
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
            record.headers().add(JyncEventHeaders.OP, opHeader);
            record.headers().add(JyncEventHeaders.TABLE, tableHeader);
            record.headers().add(JyncEventHeaders.SCHEMA, schemaHeader);
            record.headers().add(JyncEventHeaders.PROJECT, projectHeader);
            try {
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        sendFailure.compareAndSet(null, exception);
                    }
                });
            } catch (RuntimeException e) {
                throw failure("Kafka send failed for table " + binding.getTable(), e);
            }
            accepted++;
        }
        if (accepted > 0) {
            Map<String, Long> tally = delete ? deletesByTable : upsertsByTable;
            tally.merge(binding.getTable(), accepted, Long::sum);
        }
    }

    private Long projectId() {
        return ctx.getProject() == null ? null : ctx.getProject().getId();
    }

    private static String nullSafe(String value) {
        return value == null ? "" : value;
    }

    private static SQLException failure(String message, Exception cause) {
        return new SQLException(message + (cause.getMessage() == null
                ? "" : ": " + cause.getMessage()), cause);
    }
}
