package com.qqmu.jync.service.projection.redis;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The optional projection: one hash per row, field per column, every value a string.
 *
 * <p>A column that is SQL {@code NULL} produces no field, so a row previously carrying a value
 * needs an {@code HDEL} for it — otherwise a cache reader keeps seeing the stale value. Those
 * columns travel in {@link RedisMutation#deleteFields()}.
 */
public class RedisRowSerializerHash implements RedisRowSerializer {

    private final Set<String> excludedColumns;
    private final boolean hasExclusions;
    private final int maxValueBytes;
    private final long ttlSeconds;
    private final RedisFieldNameResolver fieldNames;

    public RedisRowSerializerHash(Set<String> excludedColumns, int maxValueBytes, long ttlSeconds) {
        this(excludedColumns, maxValueBytes, ttlSeconds, RedisFieldNameResolver.none());
    }

    public RedisRowSerializerHash(Set<String> excludedColumns, int maxValueBytes,
                                  long ttlSeconds, RedisFieldNameResolver fieldNames) {
        this.excludedColumns = RedisValues.lowerCase(excludedColumns);
        this.hasExclusions = !this.excludedColumns.isEmpty();
        this.maxValueBytes = maxValueBytes;
        this.ttlSeconds = ttlSeconds;
        this.fieldNames = fieldNames == null ? RedisFieldNameResolver.none() : fieldNames;
    }

    @Override
    public RedisMutation upsert(String key, Map<String, Object> row) {
        Map<String, String> fields = new LinkedHashMap<>();
        List<String> deleteFields = new ArrayList<>();
        boolean mapped = !fieldNames.isNoOp();
        Set<String> targets = mapped ? new HashSet<>() : null;
        int bytes = 0;
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (hasExclusions
                    && excludedColumns.contains(RedisValues.lower(entry.getKey()))) {
                continue;
            }
            String target = fieldNames.fieldName(entry.getKey());
            if (target == null || target.isBlank()) {
                target = entry.getKey();
            }
            if (mapped && !targets.add(target.toLowerCase(Locale.ROOT))) {
                return null;
            }
            Object value = entry.getValue();
            if (value == null) {
                // A mapped field that became NULL must remove the TARGET field name.
                deleteFields.add(target);
                continue;
            }
            String text = RedisValues.text(value);
            if (text == null) {
                return null;
            }
            fields.put(target, text);
            bytes += RedisValues.utf8Length(target) + RedisValues.utf8Length(text);
        }
        if (maxValueBytes > 0 && bytes > maxValueBytes) {
            return null;
        }
        return new RedisMutation(RedisMutation.Kind.HSET, key, fields, null, deleteFields,
                ttlSeconds);
    }

    @Override
    public RedisMutation delete(String key) {
        return new RedisMutation(RedisMutation.Kind.DEL, key, Map.of(), null, List.of(), 0);
    }
}
