package com.qqmu.jync.service.kafka;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.BooleanSupplier;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;
import com.qqmu.jync.service.cdc.CdcTargetTransactionFactory;
import com.qqmu.jync.service.sync.SyncContext;

import lombok.extern.slf4j.Slf4j;

/**
 * Shared batch folding for Kafka and RocketMQ sources. Both managers receive decoded events
 * from a single queue/partition stream, resolve/create target-table bindings, split runs at
 * layout changes, normalize rows against the binding and apply the resulting groups in one
 * target transaction. Keeping this in one place prevents the two source transports from
 * drifting on poison-message handling or row-ordering semantics.
 */
@Slf4j
final class MqSourceBatch {

    /** Attempts at one malformed record before it is skipped with an ERROR. */
    static final int POISON_SKIP_AFTER = 3;

    enum ItemOp {
        UPSERT,
        DELETE
    }

    record Item(KafkaSourceEvent event, ItemOp op) {
    }

    record Group(CdcTableBinding binding, List<Map<String, Object>> rows, boolean delete) {
    }

    private MqSourceBatch() {
    }

    static String requireTopic(SyncConfig config) {
        String topic = config.getKafkaSourceTopic();
        if (topic == null || topic.isBlank()) {
            throw new IllegalStateException("error.project.kafkaSource.topic.required");
        }
        return topic.trim();
    }

    static String resolveGroupId(SyncConfig config, Long projectId) {
        String configured = config.getKafkaSourceConsumerGroup();
        return configured == null || configured.isBlank()
                ? "jync-project-" + projectId : configured.trim();
    }

    /**
     * Groups consecutive same-table/same-operation events, resolving each group's binding
     * and normalizing every row before any target transaction is opened. A DELETE for a target
     * table that does not exist yet is skipped; other binding errors propagate to the caller.
     */
    static List<Group> group(long projectId, List<Item> items,
                             KafkaSourceTableBindings bindings,
                             MqSourcePoisonState poison,
                             BooleanSupplier stopRequested) throws SQLException {
        List<Group> groups = new ArrayList<>();
        int index = 0;
        while (index < items.size()) {
            if (stopRequested != null && stopRequested.getAsBoolean()) {
                return groups;
            }
            Item first = items.get(index);
            int runEnd = index + 1;
            while (runEnd < items.size()) {
                Item next = items.get(runEnd);
                if (!next.op().equals(first.op())
                        || !next.event().table().equalsIgnoreCase(first.event().table())) {
                    break;
                }
                runEnd++;
            }
            CdcTableBinding binding;
            try {
                binding = bindings.resolve(first.event().table(), first.event().row(),
                        first.event().pk(), first.op() == ItemOp.UPSERT);
            } catch (KafkaSourceFormatException e) {
                if (first.op() == ItemOp.DELETE
                        && "error.project.kafkaSource.tableMissing".equals(e.messageKey())) {
                    // The table does not exist yet, so there is no row to delete; a later
                    // UPSERT in the same topic can create it. Skipping keeps a
                    // delete-before-insert sequence from blocking the topic forever.
                    log.info("Skipping a DELETE for table {} on MQ source project {}: the"
                            + " target table does not exist yet", first.event().table(),
                            projectId);
                    index = runEnd;
                    continue;
                }
                throw e;
            } catch (SQLException e) {
                bindings.invalidate(first.event().table());
                throw e;
            }
            // A producer rolling out a new column must not lose it just because the first
            // record of this run was written with the old layout: split the run where the
            // layout changes, so the new records get a re-read/extended binding.
            int end = index + 1;
            while (end < runEnd
                    && KafkaSourceTableBindings.covers(binding,
                            items.get(end).event().row())) {
                end++;
            }
            boolean delete = first.op() == ItemOp.DELETE;
            List<Map<String, Object>> rows = new ArrayList<>(end - index);
            for (int i = index; i < end; i++) {
                KafkaSourceEvent event = items.get(i).event();
                try {
                    rows.add(delete ? bindings.normalizeKey(binding, event.row())
                            : bindings.normalize(binding, event.row()));
                } catch (KafkaSourceFormatException e) {
                    // The event disagreed with the cached/read layout; rebuild it, and
                    // after repeated failures skip this record instead of looping.
                    if (!poison.skipNormalization(projectId, delete, binding,
                            event.pk(), event.row(), e, bindings)) {
                        throw e;
                    }
                }
            }
            if (!rows.isEmpty()) {
                groups.add(new Group(binding, rows, delete));
            }
            index = end;
        }
        return groups;
    }

    /**
     * Whether a target failure is a deterministic per-row data/integrity violation (value
     * too long, NOT NULL/unique/FK/check constraint) rather than a connectivity or
     * infrastructure error. Only these may be quarantined after repeated attempts.
     */
    static boolean isDeterministicRowError(Throwable failure) {
        for (Throwable c = failure; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (c instanceof SQLException sql) {
                String state = sql.getSQLState();
                if (state != null) {
                    String trimmed = state.trim().toUpperCase(Locale.ROOT);
                    if (trimmed.startsWith("22") || trimmed.startsWith("23")
                            || trimmed.startsWith("21")) {
                        return true;
                    }
                }
            }
            String message = c.getMessage();
            if (message == null) {
                continue;
            }
            String lower = message.toLowerCase(Locale.ROOT);
            if (lower.contains("ora-12899") || lower.contains("ora-01400")
                    || lower.contains("ora-00001") || lower.contains("ora-02290")
                    || lower.contains("ora-02291") || lower.contains("ora-02292")
                    || lower.contains("data too long") || lower.contains("value too large")
                    || lower.contains("duplicate entry") || lower.contains("duplicate key")
                    || lower.contains("violates unique constraint")
                    || lower.contains("violates not-null constraint")
                    || lower.contains("violates check constraint")
                    || lower.contains("violates foreign key constraint")) {
                return true;
            }
        }
        return false;
    }

    static String applyPoisonKey(boolean delete, CdcTableBinding binding,
                                         Map<String, Object> row) {
        StringBuilder key = new StringBuilder("apply:").append(delete ? "D:" : "U:");
        appendField(key, binding.getTable());
        for (String pk : binding.pkNames()) {
            appendField(key, pk);
            appendField(key, poisonValue(row.get(pk)));
        }
        // Include the normalized row content so a corrected event for the same PK is not
        // mistaken for the quarantined row; sorted keys keep retries byte-identical.
        key.append(poisonFingerprint(row));
        return key.toString();
    }

    static String normalizationPoisonKey(boolean delete, CdcTableBinding binding,
                                         Map<String, Object> pk, Map<String, Object> row) {
        StringBuilder key = new StringBuilder("norm:").append(delete ? "D:" : "U:");
        appendField(key, binding.getTable());
        key.append(poisonFingerprint(pk)).append(poisonFingerprint(row));
        return key.toString();
    }

    private static String poisonFingerprint(Map<String, Object> row) {
        StringBuilder out = new StringBuilder();
        java.util.TreeMap<String, Object> sorted = new java.util.TreeMap<>();
        if (row != null) {
            row.forEach((k, v) -> {
                if (k != null) {
                    sorted.put(k, v);
                }
            });
        }
        for (Map.Entry<String, Object> entry : sorted.entrySet()) {
            appendField(out, entry.getKey());
            appendField(out, poisonValue(entry.getValue()));
        }
        return out.toString();
    }

    private static String poisonValue(Object value) {
        if (value instanceof byte[] bytes) {
            return java.util.Base64.getEncoder().encodeToString(bytes);
        }
        return String.valueOf(value);
    }

    private static void appendField(StringBuilder target, String value) {
        if (value == null) {
            target.append("N;");
            return;
        }
        target.append(value.length()).append(':').append(value).append(';');
    }

    /**
     * Slow path after a deterministic row error: applies each normalized row in its own
     * target transaction, so one bad row can be identified and quarantined after
     * {@link #POISON_SKIP_AFTER} failures without dropping the rest of the batch. A bad row
     * below the limit rethrows (offsets stay uncommitted and the batch is retried), which
     * preserves the existing at-least-once retry semantics.
     */
    static long[] applyIsolating(Project project, SyncContext ctx,
                                 CdcTargetTransactionFactory targets, List<Group> groups,
                                 MqSourcePoisonState poison) throws SQLException {
        long upserts = 0;
        long deletes = 0;
        for (Group group : groups) {
            for (Map<String, Object> row : group.rows()) {
                String key = applyPoisonKey(group.delete(), group.binding(), row);
                if (poison.isSkipped(key)) {
                    continue;
                }
                try (CdcTargetTransaction target = targets.open(project, ctx)) {
                    if (group.delete()) {
                        target.applyDeletes(group.binding(), List.of(row));
                    } else {
                        target.applyUpserts(group.binding(), List.of(row));
                    }
                    target.commit();
                } catch (SQLException | RuntimeException e) {
                    if (!isDeterministicRowError(e)) {
                        throw e;
                    }
                    int attempts = poison.incrementAttempts(key);
                    if (attempts < POISON_SKIP_AFTER) {
                        log.warn("MQ source project {}: row {} failed deterministically"
                                + " ({}/{}), will retry: {}", project.getId(), key,
                                attempts, POISON_SKIP_AFTER, e.getMessage());
                        throw e;
                    }
                    log.error("MQ source project {}: skipping row {} after {} deterministic"
                            + " target failures: {}", project.getId(), key, attempts,
                            e.getMessage());
                    poison.markSkipped(key);
                    continue;
                }
                if (group.delete()) {
                    deletes++;
                } else {
                    upserts++;
                }
            }
        }
        return new long[]{upserts, deletes};
    }

    /** Applies groups in source order and returns {upserts, deletes}. */
    static long[] apply(CdcTargetTransaction target, List<Group> groups) throws SQLException {
        long upserts = 0;
        long deletes = 0;
        for (Group group : groups) {
            if (group.delete()) {
                target.applyDeletes(group.binding(), group.rows());
                deletes += group.rows().size();
            } else {
                target.applyUpserts(group.binding(), group.rows());
                upserts += group.rows().size();
            }
        }
        return new long[]{upserts, deletes};
    }
}
