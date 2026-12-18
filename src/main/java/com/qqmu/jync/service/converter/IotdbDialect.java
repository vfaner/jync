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
import com.qqmu.jync.model.TargetIdentifierCase;
import com.qqmu.jync.service.iotdb.IotdbJdbcSupport;

/**
 * Apache IoTDB 2.0 table-model read dialect, also used as the ETL target's value-binding
 * dialect.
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
 *
 * <p>For ETL targets the table is always pre-created (Jync emits no DDL for the table model),
 * and the same driver constraints shape the parameter types: it has no {@code setObject}
 * support for {@code LocalDateTime}, {@code BigDecimal}/{@code BigInteger}, {@code Short} or
 * {@code OffsetDateTime}. {@code bindJdbcType} maps those source types onto the small set of
 * target types the driver can bind, and the shared writer binds numbers through the target
 * typed setters.
 */
public class IotdbDialect extends PollingSourceDialect {

    public IotdbDialect() {
        super(DatabaseType.IOTDB, '"', true);
    }

    @Override
    public SqlDialect withTargetIdentifierCase(TargetIdentifierCase identifierCase) {
        IotdbDialect copy = new IotdbDialect();
        copy.targetIdentifierCase = identifierCase == null
                ? TargetIdentifierCase.AUTO : identifierCase;
        return copy;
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

    /**
     * The shared ETL binder uses this to call {@code setInt}/{@code setLong}/{@code setFloat}/
     * {@code setDouble} instead of {@code setObject}. The 2.0.10 driver rejects
     * {@code setObject(Short)}, {@code setObject(BigDecimal)} and {@code setBigDecimal}
     * outright, so the target binding types below must reach typed setters.
     */
    @Override
    public boolean bindsNumbersWithTargetType() {
        return true;
    }

    /**
     * Maps a source's JDBC type to a bind type the IoTDB table-model PreparedStatement accepts.
     *
     * <p>IoTDB has no DECIMAL, TINYINT, SMALLINT, TIME or TIMEZONE target type of its own. The
     * table is pre-created, so these are bind-shape choices, not DDL: small integers travel as
     * int, decimals as double, and zone-aware timestamps as a timestamp. A multi-bit BIT value
     * arrives from JDBC as bytes and is decoded through the numeric branch, then written to a
     * signed INT64 so values above 2^53 do not silently round through double; one-bit BIT stays
     * boolean. Values outside the signed 64-bit range are rejected by the target writer. The
     * mapping is only used when IoTDB is the target.
     *
     * <p>Unicode and text-LOB source types map to VARCHAR. The shared binder binds an
     * NVARCHAR/NCHAR/LONGNVARCHAR target with {@code setNString}, and streams a text LOB
     * through {@code setCharacterStream}/{@code setClob}; the 2.0.10 driver rejects all three
     * ("Parameter only supports BOOLEAN,INT32,INT64,FLOAT,DOUBLE,TEXT data type") while
     * accepting the materialized String through {@code setObject} into a STRING/TEXT field.
     */
    @Override
    public int bindJdbcType(ColumnMeta column, DatabaseType sourceType, int effectiveType) {
        switch (effectiveType) {
            case Types.TINYINT:
            case Types.SMALLINT:
                return Types.INTEGER;
            case Types.FLOAT:
            case Types.REAL:
                return Types.REAL;
            case Types.NUMERIC:
            case Types.DECIMAL:
                return Types.DOUBLE;
            case Types.TIMESTAMP_WITH_TIMEZONE:
                return Types.TIMESTAMP;
            case Types.BIT:
                int size = column == null || column.getSize() == null ? 1 : column.getSize();
                return size > 1 ? Types.BIGINT : Types.BOOLEAN;
            case Types.NCHAR:
            case Types.NVARCHAR:
            case Types.LONGNVARCHAR:
            case Types.CLOB:
            case Types.NCLOB:
            case Types.LONGVARCHAR:
                return Types.VARCHAR;
            default:
                return effectiveType;
        }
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
