package com.qqmu.jync.service.kafka;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

import com.qqmu.jync.dto.SyncConfig;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Decodes the Jync event contract from a Kafka source topic.
 *
 * <p>Accepted on the value: the JSON produced by {@link KafkaEventCodec} — {@code op} is
 * UPSERT / SNAPSHOT / DELETE, {@code table} names the source table, {@code after} carries the
 * full row and {@code pk} the key. DELETE may instead be a tombstone (null value); its key
 * then has to carry both the table and the key object.
 *
 * <p>The value is business data only; the project's table selection filters records by the
 * {@code table} field before any binding is resolved.
 */
@Component
public class KafkaSourceDecoder {

    private final ObjectMapper mapper;

    public KafkaSourceDecoder(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    /** Empty when the record's table is outside the project's selection. */
    public java.util.Optional<KafkaSourceEvent> decode(ConsumerRecord<String, String> record,
                                                       SyncConfig config) {
        return decode(record.topic(), record.partition(), record.offset(),
                record.key(), record.value(), config);
    }

    /** Transport-neutral form, also used by the RocketMQ source. */
    public java.util.Optional<KafkaSourceEvent> decode(String topic, int partition, long offset,
                                                       String keyValue, String valueText,
                                                       SyncConfig config) {
        String where = topic + "-" + partition + "@" + offset;
        JsonNode key = parse(keyValue, where, true);
        JsonNode value = parse(valueText, where, false);
        if (value == null) {
            if (key == null) {
                throw invalid(where, "a tombstone has no key to identify its table and row");
            }
            String table = text(key, "table");
            String schema = text(key, "schema");
            if (table == null || table.isBlank()) {
                throw invalid(where, "a tombstone key must contain the table name;"
                        + " the target's PK_ONLY key mode cannot be used with tombstones");
            }
            if (!selected(table, config)) {
                return java.util.Optional.empty();
            }
            Map<String, Object> pk = object(key.get("pk"));
            if (pk == null || pk.isEmpty()) {
                throw invalid(where, "the tombstone key has no pk object");
            }
            requireNonNullKey(where, pk);
            return java.util.Optional.of(new KafkaSourceEvent(schema, table,
                    KafkaSourceEvent.Op.DELETE, pk, pk));
        }

        String op = text(value, "op");
        if (op == null) {
            throw invalid(where, "the value has no op field");
        }
        String table = text(value, "table");
        String schema = text(value, "schema");
        if (schema == null && key != null) {
            schema = text(key, "schema");
        }
        if (table == null || table.isBlank()) {
            table = key == null ? null : text(key, "table");
        }
        if (table == null || table.isBlank()) {
            throw invalid(where, "the event has no table field");
        }
        if (!selected(table, config)) {
            return java.util.Optional.empty();
        }
        String normalized = op.trim().toUpperCase(Locale.ROOT);
        Map<String, Object> pk = object(value.get("pk"));
        if (pk == null && key != null) {
            pk = object(key.get("pk"));
        }
        if ("DELETE".equals(normalized)) {
            if (pk == null || pk.isEmpty()) {
                throw invalid(where, "a DELETE event has no pk object");
            }
            requireNonNullKey(where, pk);
            return java.util.Optional.of(new KafkaSourceEvent(schema, table,
                    KafkaSourceEvent.Op.DELETE, pk, pk));
        }
        if (!"UPSERT".equals(normalized) && !"SNAPSHOT".equals(normalized)) {
            throw invalid(where, "unsupported op '" + op + "'");
        }
        Map<String, Object> after = object(value.get("after"));
        if (after == null || after.isEmpty()) {
            throw invalid(where, "an UPSERT/SNAPSHOT event has no after object");
        }
        if (pk == null || pk.isEmpty()) {
            throw invalid(where, "an UPSERT/SNAPSHOT event has no pk object");
        }
        requireNonNullKey(where, pk);
        // The key is the authoritative identity even when the after image omits a key
        // column; overlay it so the target binding always finds every key value.
        after.putAll(pk);
        return java.util.Optional.of(new KafkaSourceEvent(schema, table,
                KafkaSourceEvent.Op.UPSERT, after, pk));
    }

    /** A DELETE value may be a JSON object even when the key is missing; op still applies. */
    private JsonNode parse(String raw, String where, boolean key) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            JsonNode node = mapper.readTree(raw);
            if (node == null || !node.isObject()) {
                throw invalid(where, (key ? "key" : "value") + " is not a JSON object");
            }
            return node;
        } catch (KafkaSourceFormatException e) {
            throw e;
        } catch (RuntimeException e) {
            throw invalid(where, (key ? "key" : "value") + " is not valid JSON: "
                    + e.getMessage());
        }
    }

    private static boolean selected(String table, SyncConfig config) {
        if (config == null || config.getTables() == null || config.getTables().isEmpty()) {
            return true;
        }
        for (String candidate : config.getTables()) {
            if (candidate != null && candidate.equalsIgnoreCase(table)) {
                return true;
            }
        }
        return false;
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? null : value.asString();
    }

    private static Map<String, Object> object(JsonNode node) {
        if (node == null || node.isNull() || !node.isObject()) {
            return null;
        }
        Map<String, Object> out = new LinkedHashMap<>();
        Iterator<Map.Entry<String, JsonNode>> fields = node.properties().iterator();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            out.put(field.getKey(), scalar(field.getValue()));
        }
        return out;
    }

    /** JSON scalars map to the Java types the JDBC applier binds; nested values stay JSON. */
    private static Object scalar(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isString()) {
            return node.asString();
        }
        if (node.isBoolean()) {
            return node.asBoolean();
        }
        if (node.isIntegralNumber()) {
            // BigDecimal, not BigInteger: pgjdbc (and some other drivers) reject
            // setObject(BigInteger) at bind time, which would stall the source forever.
            return node.canConvertToLong() ? node.asLong() : node.decimalValue();
        }
        if (node.isFloatingPointNumber()) {
            // BigDecimal, not double: decimal columns keep their exact value and the table
            // binding can infer DECIMAL instead of DOUBLE.
            return node.decimalValue();
        }
        return node.toString();
    }

    private static void requireNonNullKey(String where, Map<String, Object> pk) {
        for (Map.Entry<String, Object> entry : pk.entrySet()) {
            if (entry.getValue() == null) {
                throw invalid(where, "pk column '" + entry.getKey() + "' is null");
            }
        }
    }

    private static KafkaSourceFormatException invalid(String where, String detail) {
        return new KafkaSourceFormatException("error.project.kafkaSource.event.invalid",
                where + ": " + detail);
    }
}
