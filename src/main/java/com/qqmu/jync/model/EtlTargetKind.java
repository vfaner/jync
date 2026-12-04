package com.qqmu.jync.model;

/** What an ETL task writes to. The target id lives in {@code target_db_id} in both cases. */
public enum EtlTargetKind {
    /** A relational database connection ({@link DatabaseConfig}). */
    JDBC,
    /** A Kafka business sink ({@link KafkaTarget}); the id is a Kafka target id. */
    KAFKA
}
