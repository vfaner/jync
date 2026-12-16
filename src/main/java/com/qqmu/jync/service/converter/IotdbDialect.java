package com.qqmu.jync.service.converter;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.iotdb.IotdbJdbcSupport;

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
    public String comparisonPlaceholder(Integer jdbcType) {
        // IoTDB refuses DATE <= STRING ("Cannot apply operator: DATE <= STRING") and a bare
        // prepared DATE parameter is interpolated as a quoted string. CAST(? AS DATE) both
        // binds a PreparedStatement Date and accepts an inlined '2026-01-06' literal.
        if (jdbcType != null && jdbcType == Types.DATE) {
            return "CAST(? AS DATE)";
        }
        return super.comparisonPlaceholder(jdbcType);
    }

    @Override
    public String comparisonPlaceholder(Integer jdbcType, Object value) {
        return comparisonPlaceholder(jdbcType);
    }

    @Override
    public int streamingFetchSize(int configured) {
        // The driver's default fetch batch is 5000 rows per RPC; Jync's generic 1000/2000
        // budgets would override it downward and add Thrift round trips.
        return Math.max(configured, IotdbJdbcSupport.MIN_FETCH_SIZE);
    }

    @Override
    public boolean lobStreamingUnsupported() {
        // ResultSet.getCharacterStream / getBinaryStream throw "Method not supported" in the
        // 2.0.10 driver; the shared sync reader reads getString / getBytes inline instead.
        return true;
    }

    @Override
    public void validateSourceTableData(Connection conn, String schema, TableMeta table)
            throws SQLException {
        List<String> tags = new ArrayList<>();
        for (String key : table.getPrimaryKeys()) {
            ColumnMeta column = table.column(key).orElse(null);
            if (column == null || column.getJdbcType() == Types.TIMESTAMP
                    || column.getJdbcType() == Types.TIMESTAMP_WITH_TIMEZONE) {
                continue;
            }
            tags.add(key);
        }
        if (tags.isEmpty()) {
            return;
        }
        StringBuilder sql = new StringBuilder("SELECT ");
        for (int i = 0; i < tags.size(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append(quoteIdentifier(tags.get(i)));
        }
        sql.append(" FROM ").append(qualify(schema, table.getName())).append(" WHERE ");
        for (int i = 0; i < tags.size(); i++) {
            if (i > 0) {
                sql.append(" OR ");
            }
            String ref = quoteIdentifier(tags.get(i));
            sql.append(ref).append(" IS NULL");
        }
        sql.append(" LIMIT 1");
        try (Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery(sql.toString())) {
            if (rs.next()) {
                for (int i = 0; i < tags.size(); i++) {
                    if (rs.getObject(i + 1) == null) {
                        throw new SQLException(
                                IotdbJdbcSupport.nullKeyMessage(table.getName(), tags.get(i)));
                    }
                }
            }
        }
    }

    @Override
    public String getPaginationSql(String baseSql, long offset, int limit) {
        return offset == 0L
                ? baseSql + " LIMIT " + limit
                : baseSql + " OFFSET " + offset + " LIMIT " + limit;
    }
}
