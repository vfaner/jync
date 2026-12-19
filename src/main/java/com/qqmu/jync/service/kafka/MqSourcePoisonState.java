package com.qqmu.jync.service.kafka;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import lombok.extern.slf4j.Slf4j;

/**
 * Per-consumer retry/skip state for poisonous source records. Decode failures are keyed by
 * transport identity (topic/partition/offset or broker reconsume count); normalization
 * failures are keyed by table + primary key because they happen after decoding.
 */
@Slf4j
final class MqSourcePoisonState {

    private final Map<String, Integer> attempts = new LinkedHashMap<>();
    private final Set<String> skipped = new LinkedHashSet<>();

    boolean isSkipped(String key) {
        return skipped.contains(key);
    }

    int incrementAttempts(String key) {
        return attempts.merge(key, 1, Integer::sum);
    }

    void markSkipped(String key) {
        attempts.remove(key);
        skipped.add(key);
    }

    void clear() {
        attempts.clear();
        skipped.clear();
    }

    /**
     * Handles one deterministic normalization failure. Returns true when this record should
     * be skipped now (the caller has already reached the poison-attempt limit); false when
     * the caller should retry the batch after rebuilding the binding.
     */
    boolean skipNormalization(long projectId, String table, Map<String, Object> pk,
                              KafkaSourceFormatException e,
                              KafkaSourceTableBindings bindings) {
        // TreeMap: the pk map's iteration order is the JSON field order, which two
        // equivalent events from different producers may not share; the poison counter
        // must track the identity, not the ordering.
        String key = "norm:" + table.toLowerCase(Locale.ROOT) + ":"
                + new TreeMap<>(pk);
        if (skipped.contains(key)) {
            return true;
        }
        int count = attempts.merge(key, 1, Integer::sum);
        if (count < MqSourceBatch.POISON_SKIP_AFTER) {
            bindings.invalidate(table);
            return false;
        }
        log.error("MQ source project {}: skipping record of table {} after {}"
                + " normalization failures ({}): {}", projectId, table, count,
                e.messageKey(), e.getMessage());
        attempts.remove(key);
        skipped.add(key);
        return true;
    }
}
