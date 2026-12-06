package com.qqmu.jync.model;

/** What a sync project reads from. The source id lives in a kind-specific column. */
public enum SyncSourceKind {
    /** A relational database connection ({@link DatabaseConfig}). */
    JDBC,
    /** A Kafka broker ({@link KafkaTarget}) feeding Jync change events. */
    KAFKA,
    /** A RocketMQ NameServer ({@link KafkaTarget} with {@code mqType=ROCKETMQ}). */
    ROCKETMQ
}
