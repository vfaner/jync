package com.qqmu.jync.service.converter;

import com.qqmu.jync.model.DatabaseType;

/**
 * Apache IoTDB 2.0 table-model read dialect.
 *
 * <p>Identifiers are quoted with double quotes. The documented pagination grammar puts
 * {@code OFFSET} before {@code LIMIT} (2.0.10 also accepts the reverse order, but the preset
 * emits the documented form). Row identity is the TIME column plus all TAG columns, which the
 * metadata reader supplies as the primary key. {@code MAX} over a TIMESTAMP column and the
 * window functions the key sampler uses ({@code NTILE}, {@code ROW_NUMBER}) both work on
 * 2.0.10, so this dialect keeps the shared implementations for them.
 *
 * <p>IoTDB's PreparedStatement rejects {@code setObject(LocalDateTime)} ("Can't infer the SQL
 * type for an instance of java.time.LocalDateTime") while {@code setObject(Timestamp)} works.
 * The inherited flag makes cursor and window bounds that arrive as {@code LocalDateTime}
 * travel as a {@code Timestamp} object on the source connection.
 */
public class IotdbDialect extends PollingSourceDialect {

    public IotdbDialect() {
        super(DatabaseType.IOTDB, '"', true);
    }

    @Override
    public boolean bindsWallClockAsTimestampObject() {
        return true;
    }

    @Override
    public boolean lobStreamingUnsupported() {
        // ResultSet.getCharacterStream / getBinaryStream throw "Method not supported" in the
        // 2.0.10 driver; the shared sync reader reads getString / getBytes inline instead.
        return true;
    }

    @Override
    public String getPaginationSql(String baseSql, long offset, int limit) {
        return offset == 0L
                ? baseSql + " LIMIT " + limit
                : baseSql + " OFFSET " + offset + " LIMIT " + limit;
    }
}
