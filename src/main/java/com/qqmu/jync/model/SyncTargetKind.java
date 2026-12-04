package com.qqmu.jync.model;

/**
 * What a project writes to.
 *
 * <p>Separate from {@link DatabaseType} on purpose: every JDBC/SQL path (dialects, metadata
 * readers, ETL, the five CDC consumers) assumes a relational target, and a Redis target does
 * not speak any of it. Keeping the kind on the project leaves those paths untouched.
 */
public enum SyncTargetKind {
    /** A relational target described by {@code DatabaseConfig}; the historical behaviour. */
    JDBC,
    /** A cache target described by {@link RedisTarget}. */
    REDIS,
    /** A Kafka event-stream target described by {@link KafkaTarget}. */
    KAFKA;

    /** True when rows are materialized in a relational target. */
    public boolean isJdbc() {
        return this == JDBC;
    }

    /**
     * True when the target is an event/cache sink rather than a relational database. Those
     * targets have no JDBC endpoint, no cursor column and no polling cycle; they are served by
     * the CDC pipeline only.
     */
    public boolean isEventTarget() {
        return this == REDIS || this == KAFKA;
    }
}
