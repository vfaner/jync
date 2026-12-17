package com.qqmu.jync.service.converter;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;

class IotdbDialectTest {

    private final IotdbDialect dialect = new IotdbDialect();

    @Test
    void quotesWithDoubleQuotesAndEmitsTheDocumentedOffsetBeforeLimit() {
        assertThat(dialect.explicitType()).isEqualTo(DatabaseType.IOTDB);
        assertThat(dialect.qualify("iot", "events")).isEqualTo("\"iot\".\"events\"");
        assertThat(dialect.getPaginationSql("SELECT * FROM t", 0, 10))
                .isEqualTo("SELECT * FROM t LIMIT 10");
        assertThat(dialect.getPaginationSql("SELECT * FROM t", 20, 10))
                .isEqualTo("SELECT * FROM t OFFSET 20 LIMIT 10");
        assertThat(dialect.supportsOffsetPaging()).isTrue();
    }

    @Test
    void sendsLocalDateTimeBoundsAsTimestampObjects() {
        // IoTDB PreparedStatement 2.0.10 rejects setObject(LocalDateTime) with
        // "Can't infer the SQL type"; setObject(Timestamp) works.
        assertThat(dialect.bindsWallClockAsTimestampObject()).isTrue();
    }

    @Test
    void disablesLobStreamingBecauseTheDriverThrowsOnTheStreamingGetters() {
        // ResultSet.getCharacterStream / getBinaryStream throw "Method not supported" in the
        // 2.0.10 driver; text and binary values are read inline with getString / getBytes.
        assertThat(dialect.lobStreamingUnsupported()).isTrue();
    }

    @Test
    void castsDateComparisonsBecauseIotdbRejectsDateAgainstString() {
        assertThat(dialect.comparisonPlaceholder(Types.DATE)).isEqualTo("CAST(? AS DATE)");
        assertThat(dialect.comparisonPlaceholder(Types.DATE, java.sql.Date.valueOf("2026-01-06")))
                .isEqualTo("CAST(? AS DATE)");
        assertThat(dialect.comparisonPlaceholder(Types.TIMESTAMP)).isEqualTo("?");
    }

    @Test
    void keepsTheDriversDefaultFetchBatchInsteadOfShrinkingIt() {
        assertThat(dialect.streamingFetchSize(1000)).isEqualTo(5000);
        assertThat(dialect.streamingFetchSize(2000)).isEqualTo(5000);
        assertThat(dialect.streamingFetchSize(12000)).isEqualTo(12000);
    }

    @Test
    void keepsMaxWatermarksAndWindowFunctionsThat2010Supports() {
        // Probed on apache/iotdb:2.0.10-standalone: MAX(time) works and the key sampler's
        // NTILE / ROW_NUMBER OVER (ORDER BY ...) queries return rows.
        assertThat(dialect.supportsWindowFunctions()).isTrue();
        assertThat(dialect.highWatermarkMaxExpression("\"time\"", Types.TIMESTAMP))
                .isEqualTo("MAX(\"time\")");
    }

    @Test
    void mapsTargetBindingsToTypesTheDriverCanSet() {
        // 2.0.10 throws from setObject(Short), setObject(BigDecimal), setObject(ZonedDateTime),
        // and setBigDecimal; the ETL binder therefore needs types that select its typed
        // setters, and the driver converts them into IoTDB's numeric/string field types.
        assertThat(dialect.bindsNumbersWithTargetType()).isTrue();
        assertThat(dialect.bindJdbcType(column(Types.TINYINT, null), DatabaseType.MYSQL,
                Types.TINYINT)).isEqualTo(Types.INTEGER);
        assertThat(dialect.bindJdbcType(column(Types.SMALLINT, null), DatabaseType.MYSQL,
                Types.SMALLINT)).isEqualTo(Types.INTEGER);
        assertThat(dialect.bindJdbcType(column(Types.DECIMAL, null), DatabaseType.POSTGRESQL,
                Types.DECIMAL)).isEqualTo(Types.DOUBLE);
        assertThat(dialect.bindJdbcType(column(Types.NUMERIC, null), DatabaseType.ORACLE,
                Types.NUMERIC)).isEqualTo(Types.DOUBLE);
        assertThat(dialect.bindJdbcType(column(Types.FLOAT, null), DatabaseType.MYSQL,
                Types.FLOAT)).isEqualTo(Types.REAL);
        assertThat(dialect.bindJdbcType(column(Types.TIMESTAMP_WITH_TIMEZONE, null),
                DatabaseType.POSTGRESQL, Types.TIMESTAMP_WITH_TIMEZONE))
                .isEqualTo(Types.TIMESTAMP);
        assertThat(dialect.bindJdbcType(column(Types.BIT, 1), DatabaseType.MYSQL, Types.BIT))
                .isEqualTo(Types.BOOLEAN);
        assertThat(dialect.bindJdbcType(column(Types.BIT, 8), DatabaseType.MYSQL, Types.BIT))
                .isEqualTo(Types.BIGINT);
        assertThat(dialect.bindJdbcType(column(Types.BIT, 64), DatabaseType.MYSQL, Types.BIT))
                .isEqualTo(Types.BIGINT);
        assertThat(dialect.bindJdbcType(column(Types.INTEGER, null), DatabaseType.H2,
                Types.INTEGER)).isEqualTo(Types.INTEGER);
    }

    private static ColumnMeta column(int jdbcType, Integer size) {
        ColumnMeta column = new ColumnMeta();
        column.setJdbcType(jdbcType);
        column.setSize(size);
        return column;
    }
}
