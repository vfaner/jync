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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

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

    /** Null when the binding or row has no complete primary key, so there is nothing to key on. */
    public String key(CdcTableBinding binding, Map<String, Object> row) {
        return key(binding, row, KafkaKeyMode.TABLE_AND_PK);
    }

    /** @param mode null behaves like {@link KafkaKeyMode#TABLE_AND_PK} (legacy rows) */
    public String key(CdcTableBinding binding, Map<String, Object> row, KafkaKeyMode mode) {
        Map<String, Object> pk = primaryKey(binding, row);
        return pk == null ? null : keyJson(binding, pk, mode);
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
        StringBuilder json = new StringBuilder(128 + row.size() * 16);
        json.append('{');
        field(json, "event", "jync.change", true);
        field(json, "projectId", projectId, false);
        field(json, "schema", binding.getDatabase(), false);
        field(json, "table", binding.getTable(), false);
        field(json, "op", op, false);
        json.append(",\"pk\":");
        appendObject(json, canonicalMap(binding, pk));
        if (includeAfter) {
            json.append(",\"after\":");
            appendObject(json, canonicalMap(binding, row));
        }
        if (position != null && !position.isBlank()) {
            field(json, "position", position, false);
        }
        field(json, "at", Instant.now().toString(), false);
        json.append('}');
        return json.toString();
    }

    private static String keyJson(CdcTableBinding binding, Map<String, Object> pk,
                                  KafkaKeyMode mode) {
        StringBuilder json = new StringBuilder(64);
        json.append('{');
        if (mode != KafkaKeyMode.PK_ONLY) {
            field(json, "schema", binding.getDatabase(), true);
            field(json, "table", binding.getTable(), false);
            json.append(',');
        }
        json.append("\"pk\":");
        appendObject(json, canonicalMap(binding, pk));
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
        if (row.containsKey(name)) {
            return row.get(name);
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
    private static Map<String, Object> canonicalMap(CdcTableBinding binding,
                                                    Map<String, Object> values) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            out.put(entry.getKey(), canonical(binding, entry.getKey(), entry.getValue()));
        }
        return out;
    }

    private static Object canonical(CdcTableBinding binding, String column, Object value) {
        if (value == null) {
            return null;
        }
        ColumnMeta meta = column(binding, column);
        if (meta == null) {
            return value;
        }
        String typeName = meta.getTypeName() == null
                ? "" : meta.getTypeName().toLowerCase(Locale.ROOT);
        int type = meta.getJdbcType();
        if (isTemporal(type, typeName)) {
            Object temporal = temporal(value);
            return temporal == null ? value : temporal;
        }
        if (isBit(type, typeName) || (isIntegral(type) && value instanceof Boolean)) {
            if (value instanceof Boolean bool) {
                return bool ? 1 : 0;
            }
            if (value instanceof String text && ("true".equalsIgnoreCase(text)
                    || "false".equalsIgnoreCase(text))) {
                return "true".equalsIgnoreCase(text) ? 1 : 0;
            }
        }
        return value;
    }

    private static ColumnMeta column(CdcTableBinding binding, String name) {
        if (binding == null || binding.getMeta() == null
                || binding.getMeta().getColumns() == null) {
            return null;
        }
        for (ColumnMeta column : binding.getMeta().getColumns()) {
            if (column != null && column.getName() != null
                    && column.getName().equalsIgnoreCase(name)) {
                return column;
            }
        }
        return null;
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
        try {
            return java.sql.Timestamp.valueOf(text).toLocalDateTime()
                    .format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
        } catch (IllegalArgumentException ignored) {
            // Fall through to the date / time / ISO forms.
        }
        for (java.util.function.Function<String, ?> parser : List.of(
                (java.util.function.Function<String, Object>) java.sql.Date::valueOf,
                (java.util.function.Function<String, Object>) java.sql.Time::valueOf)) {
            try {
                Object parsed = parser.apply(text);
                if (parsed instanceof java.sql.Date date) {
                    return date.toLocalDate().format(DateTimeFormatter.ISO_LOCAL_DATE);
                }
                if (parsed instanceof java.sql.Time time) {
                    return time.toLocalTime().format(DateTimeFormatter.ISO_LOCAL_TIME);
                }
            } catch (IllegalArgumentException ignored) {
                // Try the next representation.
            }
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

    private static void appendObject(StringBuilder json, Map<String, Object> values) {
        json.append('{');
        boolean first = true;
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            if (!first) {
                json.append(',');
            }
            first = false;
            appendQuoted(json, entry.getKey());
            json.append(':');
            appendJson(json, entry.getValue());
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
                        out.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }

}
