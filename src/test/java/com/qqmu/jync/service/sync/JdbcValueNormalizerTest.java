package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;

/**
 * Vendor values must leave the driver as portable Java values.
 *
 * <p>{@code getObject} returns driver-private classes for SQL Server's {@code DateTimeOffset},
 * Oracle's {@code XMLTYPE} and every geometry type; no target driver can bind those. The
 * normalizer reads the payload a portable target column can store, and stays out of the way
 * for standard types so the regular getter choice still applies.
 */
class JdbcValueNormalizerTest {

    private final ResultSet rs = mock(ResultSet.class);

    @Test
    void uniqueIdentifierReadsAsText() throws SQLException {
        when(rs.getString(1)).thenReturn("0f8fad5b-d9cb-469f-a165-70867728950e");
        assertThat(JdbcValueNormalizer.read(rs, 1, -145, "uniqueidentifier",
                DatabaseType.SQLSERVER)).isEqualTo("0f8fad5b-d9cb-469f-a165-70867728950e");
    }

    @Test
    void xmlTypeReadsAsText() throws SQLException {
        when(rs.getString(1)).thenReturn("<a/>");
        assertThat(JdbcValueNormalizer.read(rs, 1, 2007, "XMLTYPE", DatabaseType.ORACLE))
                .isEqualTo("<a/>");
        assertThat(JdbcValueNormalizer.read(rs, 1, -152, "xml", DatabaseType.SQLSERVER))
                .isEqualTo("<a/>");
    }

    @Test
    void intervalReadsAsText() throws SQLException {
        when(rs.getString(1)).thenReturn("+01-02");
        assertThat(JdbcValueNormalizer.read(rs, 1, -103, "INTERVALYM", DatabaseType.ORACLE))
                .isEqualTo("+01-02");
    }

    @Test
    void rowIdReadsAsText() throws SQLException {
        when(rs.getString(1)).thenReturn("AAAEMUAAJAAABcEAAA");
        assertThat(JdbcValueNormalizer.read(rs, 1, Types.ROWID, "ROWID", DatabaseType.ORACLE))
                .isEqualTo("AAAEMUAAJAAABcEAAA");
    }

    @Test
    void moneyReadsAsBigDecimal() throws SQLException {
        when(rs.getString(1)).thenReturn("12.34");
        assertThat(JdbcValueNormalizer.read(rs, 1, -148, "money", DatabaseType.SQLSERVER))
                .isEqualTo(new BigDecimal("12.34"));
        when(rs.getBigDecimal(1)).thenReturn(new BigDecimal("12.34"));
        assertThat(JdbcValueNormalizer.read(rs, 1, -100001, "DECFLOAT", DatabaseType.DB2))
                .isEqualTo(new BigDecimal("12.34"));
    }

    @Test
    void geometryReadsAsWkbBytes() throws SQLException {
        byte[] wkb = {1, 2, 3};
        when(rs.getBytes(1)).thenReturn(wkb);
        assertThat(JdbcValueNormalizer.read(rs, 1, -157, "geometry", DatabaseType.SQLSERVER))
                .isSameAs(wkb);
        assertThat(JdbcValueNormalizer.read(rs, 1, Types.BINARY, "GEOMETRY",
                DatabaseType.MYSQL)).isSameAs(wkb);
        // PG-compatible forks are not verified to return text; they keep WKB bytes.
        assertThat(JdbcValueNormalizer.read(rs, 1, Types.OTHER, "GEOMETRY",
                DatabaseType.KINGBASE)).isSameAs(wkb);
    }

    @Test
    void postgisGeometryReadsAsDecodedEwkbBytes() throws SQLException {
        // pgjdbc does not know PostGIS types: getBytes returns the ASCII bytes of the hex
        // EWKB text, which would land as text in the bytea/BLOB target. Decode it to the
        // same bytes CDC produces.
        when(rs.getString(1)).thenReturn("0101000020E6100000");
        assertThat(JdbcValueNormalizer.read(rs, 1, Types.OTHER, "geometry",
                DatabaseType.POSTGRESQL))
                .isEqualTo(new byte[]{0x01, 0x01, 0x00, 0x00, 0x20, (byte) 0xE6,
                        0x10, 0x00, 0x00});
    }

    @Test
    void oracleStandardTimezoneNamesAreNormalizedToo() throws SQLException {
        // ojdbc reports -101/-102 with the SQL-standard TYPE_NAME spellings; without the
        // aliases the driver-private oracle.sql objects reached non-Oracle targets.
        OffsetDateTime value = OffsetDateTime.of(2026, 10, 12, 4, 29, 23, 0,
                ZoneOffset.ofHours(8));
        when(rs.getObject(1, OffsetDateTime.class)).thenReturn(value);
        assertThat(JdbcValueNormalizer.read(rs, 1, -101, "TIMESTAMP WITH TIME ZONE",
                DatabaseType.ORACLE)).isEqualTo(value);

        java.sql.Timestamp local = java.sql.Timestamp.valueOf("2026-10-12 04:29:23");
        when(rs.getTimestamp(1)).thenReturn(local);
        assertThat(JdbcValueNormalizer.read(rs, 1, -102,
                "TIMESTAMP WITH LOCAL TIME ZONE", DatabaseType.ORACLE)).isEqualTo(local);

        // Oracle's dictionary spelling carries the fractional-seconds modifier.
        assertThat(JdbcValueNormalizer.read(rs, 1, -101,
                "TIMESTAMP(6) WITH TIME ZONE", DatabaseType.ORACLE)).isEqualTo(value);
    }

    @Test
    void dateTimeOffsetKeepsItsOffset() throws SQLException {
        OffsetDateTime value = OffsetDateTime.of(2026, 10, 22, 8, 30, 0, 0, ZoneOffset.ofHours(8));
        when(rs.getObject(1, OffsetDateTime.class)).thenReturn(value);
        assertThat(JdbcValueNormalizer.read(rs, 1, -155, "datetimeoffset",
                DatabaseType.SQLSERVER)).isEqualTo(value);
    }

    @Test
    void dateTimeOffsetFallsBackToDriverText() throws SQLException {
        when(rs.getObject(1, OffsetDateTime.class))
                .thenThrow(new SQLException("not supported"));
        when(rs.getString(1)).thenReturn("2026-10-22 08:30:00 +08:00");
        assertThat(JdbcValueNormalizer.read(rs, 1, -155, "datetimeoffset",
                DatabaseType.SQLSERVER)).isEqualTo("2026-10-22 08:30:00 +08:00");
    }

    @Test
    void moneyWithGroupingParsesInsteadOfFailingTheTable() throws SQLException {
        when(rs.getString(1)).thenReturn("$1,234.56");
        assertThat(JdbcValueNormalizer.read(rs, 1, Types.DOUBLE, "MONEY",
                DatabaseType.POSTGRESQL)).isEqualTo(new BigDecimal("1234.56"));

        when(rs.getString(1)).thenReturn("(1.234,56 €)");
        assertThat(JdbcValueNormalizer.read(rs, 1, Types.DOUBLE, "MONEY",
                DatabaseType.POSTGRESQL)).isEqualTo(new BigDecimal("-1234.56"));
    }

    @Test
    void everyParenthesizedTypeModifierIsRemoved() {
        // Oracle reports both modifiers; the old single-group strip left SECONDS(6) on.
        assertThat(JdbcValueNormalizer.normalizedTypeName("INTERVAL DAY(2) TO SECOND(6)"))
                .isEqualTo("INTERVAL DAY TO SECOND");
        assertThat(JdbcValueNormalizer.normalizedTypeName("TIMESTAMP(6) WITH LOCAL TIME ZONE"))
                .isEqualTo("TIMESTAMP WITH LOCAL TIME ZONE");
    }

    @Test
    void standardTypesStayUnhandled() throws SQLException {
        assertThat(JdbcValueNormalizer.read(rs, 1, Types.VARCHAR, "VARCHAR",
                DatabaseType.MYSQL)).isSameAs(JdbcValueNormalizer.UNHANDLED);
        assertThat(JdbcValueNormalizer.read(rs, 1, Types.CLOB, "CLOB",
                DatabaseType.ORACLE)).isSameAs(JdbcValueNormalizer.UNHANDLED);
        assertThat(JdbcValueNormalizer.read(rs, 1, Types.VARCHAR, null,
                DatabaseType.MYSQL)).isSameAs(JdbcValueNormalizer.UNHANDLED);
        // A driver reporting the standard zone-aware code keeps the instant read path.
        assertThat(JdbcValueNormalizer.read(rs, 1, Types.TIMESTAMP_WITH_TIMEZONE,
                "TIMESTAMP WITH TIME ZONE", DatabaseType.ORACLE))
                .isSameAs(JdbcValueNormalizer.UNHANDLED);
        verify(rs, never()).getString(anyInt());
    }
}
