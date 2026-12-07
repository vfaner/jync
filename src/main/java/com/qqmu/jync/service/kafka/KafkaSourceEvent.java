package com.qqmu.jync.service.kafka;

import java.util.Map;

/** One decoded Jync change event from a Kafka source topic. */
public record KafkaSourceEvent(String schema, String table, Op op,
                               Map<String, Object> row, Map<String, Object> pk) {

    public enum Op {
        UPSERT,
        DELETE
    }
}
