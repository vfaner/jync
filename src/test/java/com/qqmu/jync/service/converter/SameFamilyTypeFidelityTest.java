package com.qqmu.jync.service.converter;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * Inside one product family the source declaration is the target declaration: a column the
 * target's own dictionary knows must not be reshaped into a portable look-alike. Only types
 * the target genuinely lacks (or that cannot bind, like a user-defined enum) may fall back.
 */
class SameFamilyTypeFidelityTest {

    private static ColumnMeta column(String typeName, int jdbcType) {
        ColumnMeta column = new ColumnMeta();
        column.setName("c");
        column.setTypeName(typeName);
        column.setJdbcType(jdbcType);
        return column;
    }

    @Test
    void postgresToJsonbStaysJsonbAndArraysKeepTheirElement() {
        PostgresqlDialect dialect = new PostgresqlDialect();

        assertThat(dialect.mapType(column("jsonb", Types.OTHER), DatabaseType.POSTGRESQL))
                .isEqualTo("JSONB");
        assertThat(dialect.mapType(column("json", Types.OTHER), DatabaseType.POSTGRESQL))
                .isEqualTo("JSON");
        assertThat(dialect.mapType(column("_int4", Types.ARRAY), DatabaseType.POSTGRESQL))
                .isEqualTo("int4[]");
        assertThat(dialect.mapType(column("uuid", Types.OTHER), DatabaseType.POSTGRESQL))
                .isEqualTo("UUID");
    }

    @Test
    void postgresKeepsTextAndUnconstrainedNumeric() {
        PostgresqlDialect dialect = new PostgresqlDialect();

        // pgjdbc reports text as an unbounded VARCHAR; the generic path created varchar.
        assertThat(dialect.mapType(column("text", Types.VARCHAR), DatabaseType.POSTGRESQL))
                .isEqualTo("TEXT");
        // An unconstrained numeric must not be narrowed to DECIMAL(38,10).
        assertThat(dialect.mapType(column("numeric", Types.NUMERIC), DatabaseType.POSTGRESQL))
                .isEqualTo("NUMERIC");
    }

    @Test
    void aUserDefinedEnumStillLandsAsTextEvenInsidePostgres() {
        // The enum type lives in the SOURCE database only; structure sync does not create
        // types, so the portable text landing stays.
        assertThat(new PostgresqlDialect()
                .mapType(column("mood", Types.OTHER), DatabaseType.POSTGRESQL))
                .isEqualTo("TEXT");
    }

    @Test
    void crossFamilyJsonbKeepsThePortableLanding() {
        String mapped = new MySqlDialect()
                .mapType(column("jsonb", Types.OTHER), DatabaseType.POSTGRESQL);

        assertThat(mapped).doesNotContain("JSONB");
    }

    @Test
    void oracleToOracleKeepsBinaryFloatIntervalsAndZonedTimestamps() {
        OracleDialect dialect = new OracleDialect();

        assertThat(dialect.mapType(column("BINARY_FLOAT", Types.REAL), DatabaseType.ORACLE))
                .isEqualTo("BINARY_FLOAT");
        assertThat(dialect.mapType(column("BINARY_DOUBLE", Types.DOUBLE), DatabaseType.ORACLE))
                .isEqualTo("BINARY_DOUBLE");
        // INTERVAL keeps its portable landing by design: its bind image cannot be carried.
        ColumnMeta zoned = column("TIMESTAMP(6) WITH TIME ZONE", Types.TIMESTAMP);
        zoned.setDecimalDigits(6);
        assertThat(dialect.mapType(zoned, DatabaseType.ORACLE))
                .isEqualTo("TIMESTAMP(6) WITH TIME ZONE");
    }

    @Test
    void oracleDateWidensToTimestampOnDmButStaysDateOnOracle() {
        OracleDialect dm = (OracleDialect)
                new OracleDialect(11).forProduct(DatabaseType.DM);

        // Oracle DATE carries a time of day; DM DATE does not.
        assertThat(dm.mapType(column("DATE", Types.TIMESTAMP), DatabaseType.ORACLE))
                .isEqualTo("TIMESTAMP");
        // Same product keeps its own DATE (date-only on both sides).
        assertThat(dm.mapType(column("DATE", Types.TIMESTAMP), DatabaseType.DM))
                .isEqualTo("DATE");
    }

    @Test
    void oracleBinaryFloatKeepsThePortableLandingOnDm() {
        OracleDialect dm = (OracleDialect)
                new OracleDialect(11).forProduct(DatabaseType.DM);

        assertThat(dm.mapType(column("BINARY_FLOAT", Types.REAL), DatabaseType.ORACLE))
                .doesNotContain("BINARY_FLOAT");
    }

    @Test
    void crossFamilyOracleSpecialsKeepThePortableLanding() {
        String mapped = new MySqlDialect()
                .mapType(column("BINARY_FLOAT", Types.REAL), DatabaseType.ORACLE);

        assertThat(mapped).doesNotContain("BINARY_FLOAT");
    }
}
