package com.qqmu.jync.service.projection.redis;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

import com.qqmu.jync.dto.RedisProjectionConfig;

/**
 * Resolves source column names to the field names written into Redis for one source table.
 *
 * <p>Resolution order: an explicit per-table mapping wins; otherwise the project's naming
 * strategy applies; otherwise the source column name is kept. Table and source names are
 * matched case-insensitively, matching the rest of the Redis projection and column-rule code.
 * The Redis key grammar is deliberately not affected: only value fields / JSON keys are
 * renamed.
 */
public final class RedisFieldNameResolver {

    /** JavaBean-friendly target names; keeps mapped JSON keys usable by Java consumers. */
    private static final Pattern TARGET_NAME =
            Pattern.compile("[A-Za-z_$][A-Za-z0-9_$]{0,127}");

    private static final RedisFieldNameResolver NONE =
            new RedisFieldNameResolver(RedisFieldNamingStrategy.NONE, Map.of());

    private final RedisFieldNamingStrategy strategy;
    /** Lower-case source column name -> target field name. */
    private final Map<String, String> explicit;
    /** Per-resolver cache: a table's column set is fixed, and CDC rows reuse the same names. */
    private final Map<String, String> resolved = new ConcurrentHashMap<>();

    public RedisFieldNameResolver(RedisFieldNamingStrategy strategy,
                                  Map<String, String> explicitMappings) {
        this.strategy = strategy == null ? RedisFieldNamingStrategy.NONE : strategy;
        Map<String, String> byLower = new LinkedHashMap<>();
        if (explicitMappings != null) {
            for (Map.Entry<String, String> entry : explicitMappings.entrySet()) {
                if (entry.getKey() == null || entry.getKey().isBlank()
                        || entry.getValue() == null || entry.getValue().isBlank()) {
                    continue;
                }
                byLower.put(entry.getKey().trim().toLowerCase(Locale.ROOT),
                        entry.getValue().trim());
            }
        }
        this.explicit = byLower;
    }

    public static RedisFieldNameResolver none() {
        return NONE;
    }

    /** Resolves the mappings of one source table from the project's projection config. */
    public static RedisFieldNameResolver forTable(RedisProjectionConfig projection,
                                                  String sourceTable) {
        if (projection == null) {
            return NONE;
        }
        RedisFieldNamingStrategy strategy = projection.getFieldNamingStrategy() == null
                ? RedisFieldNamingStrategy.NONE : projection.getFieldNamingStrategy();
        Map<String, String> explicit = explicitForTable(projection, sourceTable);
        if (strategy == RedisFieldNamingStrategy.NONE && explicit.isEmpty()) {
            return NONE;
        }
        return new RedisFieldNameResolver(strategy, explicit);
    }

    /** Case-insensitive lookup of one table's explicit mapping. */
    public static Map<String, String> explicitForTable(RedisProjectionConfig projection,
                                                       String sourceTable) {
        if (projection == null || projection.getFieldMappings() == null
                || sourceTable == null || sourceTable.isBlank()) {
            return Map.of();
        }
        Map<String, String> merged = new LinkedHashMap<>();
        for (Map.Entry<String, Map<String, String>> table
                : projection.getFieldMappings().entrySet()) {
            if (table.getKey() == null || !sourceTable.trim().equalsIgnoreCase(table.getKey().trim())
                    || table.getValue() == null) {
                continue;
            }
            for (Map.Entry<String, String> mapping : table.getValue().entrySet()) {
                if (mapping.getKey() == null || mapping.getKey().isBlank()
                        || mapping.getValue() == null || mapping.getValue().isBlank()) {
                    continue;
                }
                merged.putIfAbsent(mapping.getKey().trim().toLowerCase(Locale.ROOT),
                        mapping.getValue().trim());
            }
        }
        return merged;
    }

    /** The field name written for {@code sourceColumn}; never null for a non-null source. */
    public String fieldName(String sourceColumn) {
        if (sourceColumn == null) {
            return null;
        }
        if (isNoOp()) {
            return sourceColumn;
        }
        return resolved.computeIfAbsent(sourceColumn, source -> {
            String mapped = explicit.get(source.toLowerCase(Locale.ROOT));
            if (mapped != null) {
                return mapped;
            }
            return switch (strategy) {
                case NONE -> source;
                case SNAKE_TO_CAMEL -> snakeToCamel(source);
            };
        });
    }

    /** Whether this resolver leaves every name unchanged. */
    public boolean isNoOp() {
        return strategy.isNoOp() && explicit.isEmpty();
    }

    public static boolean isValidTargetName(String value) {
        return value != null && TARGET_NAME.matcher(value).matches();
    }

    /** Converts a database-style name to a lower camel case property name. */
    public static String snakeToCamel(String source) {
        if (source == null || source.isEmpty()) {
            return source;
        }
        if (source.indexOf('_') < 0) {
            // An all-upper single word (ID, NAME, URL) is a typical Oracle/DM column; a
            // mixed-case name is already camelCase and must not be lower-cased.
            String upper = source.toUpperCase(Locale.ROOT);
            return source.equals(upper) && !source.equals(source.toLowerCase(Locale.ROOT))
                    ? source.toLowerCase(Locale.ROOT) : source;
        }
        String[] parts = source.split("_+");
        StringBuilder out = new StringBuilder(source.length());
        boolean first = true;
        for (String part : parts) {
            if (part.isEmpty()) {
                continue;
            }
            if (first) {
                out.append(part.toLowerCase(Locale.ROOT));
                first = false;
            } else {
                out.append(Character.toUpperCase(part.charAt(0)));
                if (part.length() > 1) {
                    out.append(part.substring(1).toLowerCase(Locale.ROOT));
                }
            }
        }
        return out.length() == 0 ? source : out.toString();
    }
}
