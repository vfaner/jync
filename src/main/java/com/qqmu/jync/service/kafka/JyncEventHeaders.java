package com.qqmu.jync.service.kafka;

/**
 * Event envelope header / RocketMQ user-property names shared by every Jync MQ producer
 * (CDC, baseline, fan-out and ETL). Keeping them in one place prevents transports from
 * drifting on the wire contract.
 */
public final class JyncEventHeaders {

    public static final String OP = "jync-op";
    public static final String TABLE = "jync-table";
    public static final String SCHEMA = "jync-schema";
    public static final String PROJECT = "jync-project";
    public static final String ETL_TASK = "jync-etl-task";

    private JyncEventHeaders() {
    }
}
