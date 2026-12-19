package com.qqmu.jync.service.kafka;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;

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
                    if (!poison.skipNormalization(projectId, first.event().table(),
                            event.pk(), e, bindings)) {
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
