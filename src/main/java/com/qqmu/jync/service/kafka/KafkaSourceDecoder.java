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
        JsonNode value = parseValue(valueText, topic, partition, offset);
        // A non-tombstone event carries table/pk in its JSON value; a plain business key
        // (e.g. "order-123" or a RocketMQ KEYS property) must not make the record poison.
        // Only a tombstone, which has no value, needs a decodable JSON key object.
        JsonNode key = parseKey(keyValue, topic, partition, offset, value == null);
        if (value == null) {
            if (key == null) {
                throw invalid(where(topic, partition, offset),
                        "a tombstone has no key to identify its table and row");
            }
            String table = text(key, "table", topic, partition, offset);
            String schema = text(key, "schema", topic, partition, offset);
            if (table == null || table.isBlank()) {
                throw invalid(where(topic, partition, offset),
                        "a tombstone key must contain the table name;"
                        + " the target's PK_ONLY key mode cannot be used with tombstones");
            }
            if (!selected(table, config)) {
                return java.util.Optional.empty();
            }
            Map<String, Object> pk = object(key.get("pk"));
            if (pk == null || pk.isEmpty()) {
                throw invalid(where(topic, partition, offset),
                        "the tombstone key has no pk object");
            }
            requireNonNullKey(topic, partition, offset, pk);
            return java.util.Optional.of(new KafkaSourceEvent(schema, table,
                    KafkaSourceEvent.Op.DELETE, pk, pk));
        }

        String op = text(value, "op", topic, partition, offset);
        if (op == null) {
            throw invalid(where(topic, partition, offset), "the value has no op field");
        }
        String table = text(value, "table", topic, partition, offset);
        String schema = text(value, "schema", topic, partition, offset);
        // Only consult the key for missing fields when it looks like a Jync key object
        // (table or pk). A producer's business JSON key (e.g. {"id":1,"schema":123}) must
        // neither poison the record nor fabricate a schema/table.
        JsonNode keyPk = key == null ? null : key.get("pk");
        boolean jyncKey = keyPk != null && keyPk.isObject();
        if (schema == null && jyncKey) {
            schema = looseText(key, "schema");
        }
        if (table == null || table.isBlank()) {
            table = jyncKey ? looseText(key, "table") : null;
        }
        if (table == null || table.isBlank()) {
            throw invalid(where(topic, partition, offset), "the event has no table field");
        }
        if (!selected(table, config)) {
            return java.util.Optional.empty();
        }
        String normalized = op.trim().toUpperCase(Locale.ROOT);
        Map<String, Object> pk = object(value.get("pk"));
        if (pk == null && jyncKey) {
            pk = object(key.get("pk"));
        }
        if ("DELETE".equals(normalized)) {
            if (pk == null || pk.isEmpty()) {
                throw invalid(where(topic, partition, offset),
                        "a DELETE event has no pk object");
            }
            requireNonNullKey(topic, partition, offset, pk);
            return java.util.Optional.of(new KafkaSourceEvent(schema, table,
                    KafkaSourceEvent.Op.DELETE, pk, pk));
        }
        if (!"UPSERT".equals(normalized) && !"SNAPSHOT".equals(normalized)) {
            throw invalid(where(topic, partition, offset), "unsupported op '" + op + "'");
        }
        Map<String, Object> after = object(value.get("after"));
        if (after == null || after.isEmpty()) {
            throw invalid(where(topic, partition, offset),
                    "an UPSERT/SNAPSHOT event has no after object");
        }
        if (pk == null || pk.isEmpty()) {
            throw invalid(where(topic, partition, offset),
                    "an UPSERT/SNAPSHOT event has no pk object");
        }
        requireNonNullKey(topic, partition, offset, pk);
        // The key is the authoritative identity even when the after image omits a key
        // column; overlay it so the target binding always finds every key value.
        after.putAll(pk);
        return java.util.Optional.of(new KafkaSourceEvent(schema, table,
                KafkaSourceEvent.Op.UPSERT, after, pk));
    }

    private static String where(String topic, int partition, long offset) {
        return topic + "-" + partition + "@" + offset;
    }

    /** A null value is a tombstone; an empty string is a malformed value, not a DELETE. */
    private JsonNode parseValue(String raw, String topic, int partition, long offset) {
        if (raw == null) {
            return null;
        }
        if (raw.isBlank()) {
            // A tombstone is a null value, not an empty string: treating an empty payload as
            // a DELETE would turn a malformed producer message into a real row deletion.
            throw invalid(where(topic, partition, offset), "value is empty");
        }
        try {
            JsonNode node = mapper.readTree(raw);
            if (node == null || !node.isObject()) {
                throw invalid(where(topic, partition, offset), "value is not a JSON object");
            }
            return node;
        } catch (KafkaSourceFormatException e) {
            throw e;
        } catch (RuntimeException e) {
            throw invalid(where(topic, partition, offset),
                    "value is not valid JSON: " + e.getMessage());
        }
    }

    /**
     * Parses the record key. A tombstone requires a JSON object key; for a normal value an
     * ordinary business key or a non-object payload is simply ignored (the value supplies
     * table/schema/pk), so key formats used by other producers do not become poison records.
     */
    private JsonNode parseKey(String raw, String topic, int partition, long offset,
                              boolean required) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            JsonNode node = mapper.readTree(raw);
            if (node == null) {
                return null;
            }
            if (node.isNull()) {
                if (required) {
                    throw invalid(where(topic, partition, offset), "key is not a JSON object");
                }
                return null;
            }
            if (!node.isObject()) {
                if (required) {
                    throw invalid(where(topic, partition, offset), "key is not a JSON object");
                }
                return null;
            }
            return node;
        } catch (KafkaSourceFormatException e) {
            throw e;
        } catch (RuntimeException e) {
            if (required) {
                throw invalid(where(topic, partition, offset),
                        "key is not valid JSON: " + e.getMessage());
            }
            return null;
        }
    }

    private static boolean selected(String table, SyncConfig config) {
        // SyncConfig keeps a cached case-insensitive membership index and distinguishes
        // "legacy all tables" from an explicit empty selection (which selects none).
        return config == null || config.includesTable(table);
    }

    private static String text(JsonNode node, String field, String topic, int partition,
                               long offset) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        if (!value.isString()) {
            // Jackson 3 throws a coercion error for object/array values; wrapping it as a
            // format error is what lets the source skip the poison record after 3 tries.
            throw invalid(where(topic, partition, offset),
                    "field '" + field + "' is not a string");
        }
        return value.asString();
    }

    /** Lenient optional key-field read: non-string values are ignored, not format errors. */
    private static String looseText(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value != null && value.isString() ? value.asString() : null;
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

    private static void requireNonNullKey(String topic, int partition, long offset,
                                          Map<String, Object> pk) {
        for (Map.Entry<String, Object> entry : pk.entrySet()) {
            if (entry.getValue() == null) {
                throw invalid(where(topic, partition, offset),
                        "pk column '" + entry.getKey() + "' is null");
            }
        }
    }

    private static KafkaSourceFormatException invalid(String where, String detail) {
        return new KafkaSourceFormatException("error.project.kafkaSource.event.invalid",
                where + ": " + detail);
    }
}
