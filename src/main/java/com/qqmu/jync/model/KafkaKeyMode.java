package com.qqmu.jync.model;

/** How a Kafka record key identifies one row. */
public enum KafkaKeyMode {

    /** Schema, table and primary key; safe when several tables share one topic. */
    TABLE_AND_PK,

    /**
     * Primary key only. Intended for a per-table topic template ({@code {table}}), where the
     * table name is already the topic and repeating it in every key only wastes bytes.
     */
    PK_ONLY
}
