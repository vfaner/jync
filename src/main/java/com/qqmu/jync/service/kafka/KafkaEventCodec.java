package com.qqmu.jync.service.kafka;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.KafkaKeyMode;
import com.qqmu.jync.service.cdc.CdcTableBinding;

/**
 * Builds the JSON document published to Kafka.
 *
 * <p>The JSON is written by hand for the same reason the Redis projection does it: a generic
 * object mapper's defaults for {@code BigDecimal} and binary values would silently change the
 * contract. Every value type the CDC decoders produce has an explicit branch here.
 *
 * <p>The record key is a JSON object containing the source table and primary-key values. It is
 * stable for a row and deliberately includes the table, so a single shared topic still routes
 * every change of one row to the same partition without assuming primary keys are unique across
 * tables.
 */
@Component
public final class KafkaEventCodec {

    public static final String OP_UPSERT = "UPSERT";
    public static final String OP_DELETE = "DELETE";
    public static final String OP_SNAPSHOT = "SNAPSHOT";

    /** Encodes one row as a JSON object using the same canonicalization as event rows. */
    public String encodeObject(CdcTableBinding binding, Map<String, Object> object) {
        if (object == null) {
            return "null";
        }
        StringBuilder json = new StringBuilder(64 + object.size() * 16);
        appendObject(json, object, plan(binding));
        return json.toString();
    }

    /** Combined record key and JSON value, encoded from one primary-key lookup. */
    public record Encoded(String key, String value) {
    }

    /**
     * Per-binding canonicalization policy, built once from column metadata. Looking up the
     * column kind by exact name avoids the per-cell {@code toUpperCase}/{@code toLowerCase}
     * allocations the previous implementation paid for every value.
     */
    private enum ColumnKind {
        NONE, TEMPORAL, BIT, INTEGRAL
    }

    private static final class BindingPlan {
        static final BindingPlan EMPTY = new BindingPlan(Map.of(), Map.of());

        final Map<String, ColumnKind> exact;
        final Map<String, ColumnKind> upper;

        private BindingPlan(Map<String, ColumnKind> exact, Map<String, ColumnKind> upper) {
            this.exact = exact;
            this.upper = upper;
        }

        ColumnKind kind(String name) {
            if (name == null || exact.isEmpty()) {
                return ColumnKind.NONE;
            }
            ColumnKind kind = exact.get(name);
            if (kind != null) {
                return kind;
            }
            return upper.getOrDefault(name.toUpperCase(Locale.ROOT), ColumnKind.NONE);
        }

        static BindingPlan build(CdcTableBinding binding) {
            if (binding == null || binding.getMeta() == null
                    || binding.getMeta().getColumns() == null) {
                return EMPTY;
            }
            Map<String, ColumnKind> exact = new HashMap<>();
            Map<String, ColumnKind> upper = new HashMap<>();
            for (ColumnMeta column : binding.getMeta().getColumns()) {
                if (column == null || column.getName() == null) {
                    continue;
                }
                ColumnKind kind = kindOf(column);
                exact.putIfAbsent(column.getName(), kind);
                upper.putIfAbsent(column.getName().toUpperCase(Locale.ROOT), kind);
            }
            return exact.isEmpty() ? EMPTY
                    : new BindingPlan(Map.copyOf(exact), Map.copyOf(upper));
        }

        private static ColumnKind kindOf(ColumnMeta column) {
            String typeName = column.getTypeName() == null
                    ? "" : column.getTypeName().toLowerCase(Locale.ROOT);
            int type = column.getJdbcType();
            if (isTemporal(type, typeName)) {
                return ColumnKind.TEMPORAL;
            }
            if (isBit(type, typeName)) {
                return ColumnKind.BIT;
            }
            if (isIntegral(type)) {
                return ColumnKind.INTEGRAL;
            }
            return ColumnKind.NONE;
        }
    }

    private static final int PLAN_CACHE_MAX = 1024;
    private static final Map<CdcTableBinding, BindingPlan> PLANS = new ConcurrentHashMap<>();

    private static BindingPlan plan(CdcTableBinding binding) {
        if (binding == null) {
            return BindingPlan.EMPTY;
        }
        BindingPlan cached = PLANS.get(binding);
        if (cached != null) {
            return cached;
        }
        BindingPlan built = BindingPlan.build(binding);
        if (PLANS.size() >= PLAN_CACHE_MAX) {
            // Bound retention of old bindings after repeated DDLs/projects; rebuilding one
            // plan is much cheaper than unbounded metadata retention.
            PLANS.clear();
        }
        BindingPlan raced = PLANS.putIfAbsent(binding, built);
        return raced == null ? built : raced;
    }

    /** Null when the binding or row has no complete primary key, so there is nothing to key on. */
    public String key(CdcTableBinding binding, Map<String, Object> row) {
        return key(binding, row, KafkaKeyMode.TABLE_AND_PK);
    }

    /** @param mode null behaves like {@link KafkaKeyMode#TABLE_AND_PK} (legacy rows) */
    public String key(CdcTableBinding binding, Map<String, Object> row, KafkaKeyMode mode) {
        Map<String, Object> pk = primaryKey(binding, row);
        return pk == null ? null : keyJson(binding, pk, mode, plan(binding));
    }

    public Encoded encodeUpsert(CdcTableBinding binding, Map<String, Object> row,
                                KafkaKeyMode mode, Long projectId, String position) {
        return encodeUpsert(binding, row, mode, projectId, position, null);
    }

    /**
     * Combined encoding with an optional complete pre-update image. {@code before == null}
     * produces exactly the same bytes as the five-argument overload (default-off path).
     */
    public Encoded encodeUpsert(CdcTableBinding binding, Map<String, Object> row,
                                KafkaKeyMode mode, Long projectId, String position,
                                Map<String, Object> before) {
        return encode(OP_UPSERT, binding, row, mode, projectId, position, true, before, null);
    }

    /**
     * As the six-argument overload with the before image already encoded by the caller
     * (it measured the image against the target's before-size cap before deciding to keep
     * it). Produces exactly the same bytes as encoding the same before map inline.
     */
    public Encoded encodeUpsertWithEncodedBefore(CdcTableBinding binding,
                                                 Map<String, Object> row, KafkaKeyMode mode,
                                                 Long projectId, String position,
                                                 Map<String, Object> before, String beforeJson) {
        return encode(OP_UPSERT, binding, row, mode, projectId, position, true, before,
                beforeJson);
    }

    public Encoded encodeSnapshot(CdcTableBinding binding, Map<String, Object> row,
                                  KafkaKeyMode mode, Long projectId) {
        return encode(OP_SNAPSHOT, binding, row, mode, projectId, null, true, null, null);
    }

    public Encoded encodeDelete(CdcTableBinding binding, Map<String, Object> row,
                                KafkaKeyMode mode, Long projectId, String position) {
        return encode(OP_DELETE, binding, row, mode, projectId, position, false, null, null);
    }

    private Encoded encode(String op, CdcTableBinding binding, Map<String, Object> row,
                           KafkaKeyMode mode, Long projectId, String position,
                           boolean includeAfter, Map<String, Object> before,
                           String beforeJson) {
        Map<String, Object> pk = primaryKey(binding, row);
        if (pk == null) {
            return null;
        }
        BindingPlan plan = plan(binding);
        return new Encoded(keyJson(binding, pk, mode, plan),
                eventJson(op, binding, row, pk, projectId, position, includeAfter, before,
                        beforeJson, plan));
    }

    public String upsert(CdcTableBinding binding, Map<String, Object> row, Long projectId,
                         String position) {
        return event(OP_UPSERT, binding, row, projectId, position, true);
    }

    public String snapshot(CdcTableBinding binding, Map<String, Object> row, Long projectId) {
        return event(OP_SNAPSHOT, binding, row, projectId, null, true);
    }

    public String delete(CdcTableBinding binding, Map<String, Object> row, Long projectId,
                         String position) {
        return event(OP_DELETE, binding, row, projectId, position, false);
    }

    private String event(String op, CdcTableBinding binding, Map<String, Object> row,
                         Long projectId, String position, boolean includeAfter) {
        Map<String, Object> pk = primaryKey(binding, row);
        if (pk == null) {
            return null;
        }
        return eventJson(op, binding, row, pk, projectId, position, includeAfter, null,
                null, plan(binding));
    }

    private static String eventJson(String op, CdcTableBinding binding, Map<String, Object> row,
                                    Map<String, Object> pk, Long projectId, String position,
                                    boolean includeAfter, Map<String, Object> before,
                                    String beforeJson, BindingPlan plan) {
        StringBuilder json = new StringBuilder(128 + row.size() * 16
                + (before == null ? 0 : before.size() * 16));
        json.append('{');
        field(json, "event", "jync.change", true);
        field(json, "projectId", projectId, false);
        field(json, "schema", binding.getDatabase(), false);
        field(json, "table", binding.getTable(), false);
        field(json, "op", op, false);
        json.append(",\"pk\":");
        appendObject(json, pk, plan);
        if (before != null) {
            json.append(",\"before\":");
            if (beforeJson != null) {
                json.append(beforeJson);
            } else {
                appendObject(json, before, plan);
            }
        }
        if (includeAfter) {
            json.append(",\"after\":");
            appendObject(json, row, plan);
        }
        if (position != null && !position.isBlank()) {
            field(json, "position", position, false);
        }
        field(json, "at", Instant.now().toString(), false);
        json.append('}');
        return json.toString();
    }

    private static String keyJson(CdcTableBinding binding, Map<String, Object> pk,
                                  KafkaKeyMode mode, BindingPlan plan) {
        StringBuilder json = new StringBuilder(64);
        json.append('{');
        if (mode != KafkaKeyMode.PK_ONLY) {
            field(json, "schema", binding.getDatabase(), true);
            field(json, "table", binding.getTable(), false);
            json.append(',');
        }
        json.append("\"pk\":");
        appendObject(json, pk, plan);
        json.append('}');
        return json.toString();
    }

    private static Map<String, Object> primaryKey(CdcTableBinding binding,
                                                  Map<String, Object> row) {
        if (binding == null || row == null || binding.getMeta() == null
                || binding.getMeta().getPrimaryKeys() == null
                || binding.getMeta().getPrimaryKeys().isEmpty()) {
            return null;
        }
        Map<String, Object> pk = new LinkedHashMap<>();
        for (String name : binding.getMeta().getPrimaryKeys()) {
            Object value = value(row, name);
            if (value == null) {
                return null;
            }
            pk.put(name, value);
        }
        return pk;
    }

    private static Object value(Map<String, Object> row, String name) {
        Object direct = row.get(name);
        if (direct != null || row.containsKey(name)) {
            return direct;
        }
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(name)) {
                return entry.getValue();
            }
        }
        return null;
    }

    /**
     * The JDBC baseline reader and the CDC decoders do not always materialize the same SQL
     * type the same way (MySQL TIMESTAMP is a String on one path and java.sql.Timestamp on
     * the other; a BIT/TINYINT(1) can be Integer or Boolean). The Kafka key must be byte-for-byte
     * identical for both paths, so values are canonicalized against the column metadata
     * before either the key or the payload is written.
     */
    private static Object canonical(BindingPlan plan, String column, Object value) {
        if (value == null) {
            return null;
        }
        switch (plan.kind(column)) {
            case TEMPORAL: {
                Object temporal = temporal(value);
                return temporal == null ? value : temporal;
            }
            case BIT:
                if (value instanceof Boolean bool) {
                    return bool ? 1 : 0;
                }
                if (value instanceof String text && ("true".equalsIgnoreCase(text)
                        || "false".equalsIgnoreCase(text))) {
                    return "true".equalsIgnoreCase(text) ? 1 : 0;
                }
                return value;
            case INTEGRAL:
                return value instanceof Boolean bool ? (bool ? 1 : 0) : value;
            case NONE:
            default:
                return value;
        }
    }

    private static boolean isTemporal(int type, String typeName) {
        return type == Types.DATE || type == Types.TIME || type == Types.TIMESTAMP
                || type == Types.TIME_WITH_TIMEZONE || type == Types.TIMESTAMP_WITH_TIMEZONE
                || typeName.contains("date") || typeName.contains("time");
    }

    private static boolean isBit(int type, String typeName) {
        return type == Types.BIT || type == Types.BOOLEAN
                || "bit".equals(typeName) || "boolean".equals(typeName) || "bool".equals(typeName);
    }

    private static boolean isIntegral(int type) {
        return type == Types.TINYINT || type == Types.SMALLINT || type == Types.INTEGER
                || type == Types.BIGINT;
    }

    private static Object temporal(Object value) {
        if (value instanceof java.sql.Timestamp timestamp) {
            return timestamp.toLocalDateTime().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
        }
        if (value instanceof LocalDateTime dateTime) {
            return dateTime.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
        }
        if (value instanceof java.sql.Date date) {
            return date.toLocalDate().format(DateTimeFormatter.ISO_LOCAL_DATE);
        }
        if (value instanceof LocalDate date) {
            return date.format(DateTimeFormatter.ISO_LOCAL_DATE);
        }
        if (value instanceof java.sql.Time time) {
            return time.toLocalTime().format(DateTimeFormatter.ISO_LOCAL_TIME);
        }
        if (value instanceof LocalTime time) {
            return time.format(DateTimeFormatter.ISO_LOCAL_TIME);
        }
        if (value instanceof OffsetDateTime dateTime) {
            return dateTime.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        }
        if (value instanceof ZonedDateTime dateTime) {
            return dateTime.toOffsetDateTime().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        }
        if (value instanceof Instant instant) {
            return DateTimeFormatter.ISO_INSTANT.format(instant);
        }
        if (value instanceof String text) {
            return normalizeTemporalText(text);
        }
        return null;
    }

    private static String normalizeTemporalText(String text) {
        // Standard JDBC/ISO forms take the direct parse path: the old trial chain threw
        // three exceptions for every ISO timestamp text, which dominated temporal cells.
        if (text.length() == 10 && text.charAt(4) == '-' && text.charAt(7) == '-') {
            try {
                return LocalDate.parse(text, DateTimeFormatter.ISO_LOCAL_DATE)
                        .format(DateTimeFormatter.ISO_LOCAL_DATE);
            } catch (RuntimeException ignored) {
                // Non-ISO date text: use the legacy parser below.
            }
        } else if (text.length() > 10 && text.charAt(4) == '-'
                && text.charAt(7) == '-') {
            char separator = text.charAt(10);
            if (separator == 'T') {
                try {
                    return LocalDateTime.parse(text, DateTimeFormatter.ISO_LOCAL_DATE_TIME)
                            .format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
                } catch (RuntimeException ignored) {
                    // Offset/other ISO forms were returned unchanged by the legacy chain.
                    return text;
                }
            }
            if (separator == ' ') {
                try {
                    return java.sql.Timestamp.valueOf(text).toLocalDateTime()
                            .format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
                } catch (IllegalArgumentException ignored) {
                    // Fall through to the legacy parser below.
                }
            }
        } else if (text.length() >= 8 && text.charAt(2) == ':'
                && text.charAt(5) == ':' && text.indexOf('-') < 0) {
            try {
                return java.sql.Time.valueOf(text).toLocalTime()
                        .format(DateTimeFormatter.ISO_LOCAL_TIME);
            } catch (IllegalArgumentException ignored) {
                try {
                    return LocalTime.parse(text, DateTimeFormatter.ISO_LOCAL_TIME)
                            .format(DateTimeFormatter.ISO_LOCAL_TIME);
                } catch (RuntimeException ignored2) {
                    // Fall through to the legacy parser below.
                }
            }
        }
        try {
            return java.sql.Timestamp.valueOf(text).toLocalDateTime()
                    .format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
        } catch (IllegalArgumentException ignored) {
            // Fall through to the date / time / ISO forms.
        }
        try {
            return java.sql.Date.valueOf(text).toLocalDate()
                    .format(DateTimeFormatter.ISO_LOCAL_DATE);
        } catch (IllegalArgumentException ignored) {
            // Not a date.
        }
        try {
            return java.sql.Time.valueOf(text).toLocalTime()
                    .format(DateTimeFormatter.ISO_LOCAL_TIME);
        } catch (IllegalArgumentException ignored) {
            // Not a time.
        }
        try {
            return LocalDateTime.parse(text, DateTimeFormatter.ISO_LOCAL_DATE_TIME)
                    .format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
        } catch (RuntimeException ignored) {
            return text;
        }
    }

    private static void field(StringBuilder json, String name, Object value, boolean first) {
        if (!first) {
            json.append(',');
        }
        appendQuoted(json, name);
        json.append(':');
        appendJson(json, value);
    }

    /** Writes a row while canonicalizing each cell against the binding, without a map copy. */
    private static void appendObject(StringBuilder json, Map<String, Object> values,
                                     BindingPlan plan) {
        json.append('{');
        boolean first = true;
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            if (!first) {
                json.append(',');
            }
            first = false;
            appendQuoted(json, entry.getKey());
            json.append(':');
            appendJson(json, canonical(plan, entry.getKey(), entry.getValue()));
        }
        json.append('}');
    }

    static void appendJson(StringBuilder out, Object value) {
        if (value == null) {
            out.append("null");
            return;
        }
        if (value instanceof String string) {
            appendQuoted(out, string);
            return;
        }
        if (value instanceof CharSequence chars) {
            appendQuoted(out, chars.toString());
            return;
        }
        if (value instanceof Byte || value instanceof Short || value instanceof Integer
                || value instanceof Long || value instanceof BigInteger) {
            out.append(value);
            return;
        }
        if (value instanceof BigDecimal decimal) {
            // A JSON number, not a quoted string: a Jync Kafka source re-reading this event
            // must infer DECIMAL, and external consumers expect numeric JSON.
            out.append(decimal.toPlainString());
            return;
        }
        if (value instanceof Float number) {
            out.append(Float.isFinite(number) ? number : "null");
            return;
        }
        if (value instanceof Double number) {
            out.append(Double.isFinite(number) ? number : "null");
            return;
        }
        if (value instanceof Boolean bool) {
            out.append(bool ? "true" : "false");
            return;
        }
        String text = text(value);
        if (text == null) {
            throw new IllegalArgumentException("Kafka event cannot encode a value of type "
                    + value.getClass().getName());
        }
        appendQuoted(out, text);
    }

    private static String text(Object value) {
        if (value instanceof LocalDate date) {
            return date.format(DateTimeFormatter.ISO_LOCAL_DATE);
        }
        if (value instanceof LocalTime time) {
            return time.format(DateTimeFormatter.ISO_LOCAL_TIME);
        }
        if (value instanceof LocalDateTime dateTime) {
            return dateTime.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
        }
        if (value instanceof OffsetDateTime dateTime) {
            return dateTime.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        }
        if (value instanceof ZonedDateTime dateTime) {
            return dateTime.toOffsetDateTime().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        }
        if (value instanceof Instant instant) {
            return DateTimeFormatter.ISO_INSTANT.format(instant);
        }
        if (value instanceof java.sql.Timestamp timestamp) {
            return timestamp.toLocalDateTime().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
        }
        if (value instanceof java.sql.Date date) {
            return date.toLocalDate().format(DateTimeFormatter.ISO_LOCAL_DATE);
        }
        if (value instanceof java.sql.Time time) {
            return time.toLocalTime().format(DateTimeFormatter.ISO_LOCAL_TIME);
        }
        if (value instanceof byte[] bytes) {
            return Base64.getEncoder().encodeToString(bytes);
        }
        return null;
    }

    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private static void appendQuoted(StringBuilder out, String value) {
        out.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append("\\u")
                                .append(HEX[(c >> 12) & 0xF])
                                .append(HEX[(c >> 8) & 0xF])
                                .append(HEX[(c >> 4) & 0xF])
                                .append(HEX[c & 0xF]);
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }

}
