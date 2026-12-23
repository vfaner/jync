package com.qqmu.jync.service.projection.redis;

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The default projection: one key per row, value is the whole row as a JSON object.
 *
 * <p>The document is built by hand, not by Jackson. Serializing an arbitrary {@code Map} through a
 * default {@code ObjectMapper} would guess types (a {@code BigDecimal} becoming {@code 1.285E2}, a
 * {@code byte[]} becoming Base64 without a decision) — the shape here is a contract with consumers,
 * so every branch is explicit.
 */
public class RedisRowSerializerJson implements RedisRowSerializer {

    private final Set<String> excludedColumns;
    private final boolean hasExclusions;
    private final int maxValueBytes;
    private final long ttlSeconds;
    private final RedisFieldNameResolver fieldNames;

    public RedisRowSerializerJson(Set<String> excludedColumns, int maxValueBytes, long ttlSeconds) {
        this(excludedColumns, maxValueBytes, ttlSeconds, RedisFieldNameResolver.none());
    }

    public RedisRowSerializerJson(Set<String> excludedColumns, int maxValueBytes,
                                  long ttlSeconds, RedisFieldNameResolver fieldNames) {
        this.excludedColumns = RedisValues.lowerCase(excludedColumns);
        this.hasExclusions = !this.excludedColumns.isEmpty();
        this.maxValueBytes = maxValueBytes;
        this.ttlSeconds = ttlSeconds;
        this.fieldNames = fieldNames == null ? RedisFieldNameResolver.none() : fieldNames;
    }

    @Override
    public RedisMutation upsert(String key, Map<String, Object> row) {
        StringBuilder json = new StringBuilder(64 + row.size() * 16).append('{');
        boolean first = true;
        boolean mapped = !fieldNames.isNoOp();
        Set<String> targets = mapped ? new HashSet<>() : null;
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (hasExclusions
                    && excludedColumns.contains(RedisValues.lower(entry.getKey()))) {
                continue;
            }
            String target = mapped ? fieldNames.fieldName(entry.getKey()) : entry.getKey();
            if (target == null || target.isBlank()) {
                target = entry.getKey();
            }
            // A mapping that collapses two source columns onto one target must not silently
            // overwrite one with the other; the row is skipped like any other unsafe projection.
            // With no mapping configured, leave legacy case-distinct column names untouched.
            if (mapped && !targets.add(target.toLowerCase(Locale.ROOT))) {
                return null;
            }
            if (!first) {
                json.append(',');
            }
            first = false;
            RedisValues.appendQuoted(json, target);
            json.append(':');
            if (!RedisValues.appendJson(json, entry.getValue())) {
                return null;
            }
        }
        json.append('}');
        if (maxValueBytes > 0 && RedisValues.utf8Length(json) > maxValueBytes) {
            return null;
        }
        return new RedisMutation(RedisMutation.Kind.SET, key, Map.of(), json.toString(),
                List.of(), ttlSeconds);
    }

    @Override
    public RedisMutation delete(String key) {
        return new RedisMutation(RedisMutation.Kind.DEL, key, Map.of(), null, List.of(), 0);
    }
}
