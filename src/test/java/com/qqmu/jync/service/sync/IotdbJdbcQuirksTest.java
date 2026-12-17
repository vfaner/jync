package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.IotdbDialect;

/**
 * Probe-backed JDBC quirks of the IoTDB 2.0.10 driver that the source and ETL target paths
 * have to absorb.
 */
class IotdbJdbcQuirksTest {

    @Test
    void readsTimestampsFromRawMillisInsteadOfTheDriverConverter() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        Timestamp value = Timestamp.valueOf("2026-01-01 00:00:01");
        when(rs.getLong(1)).thenReturn(value.getTime());

        assertThat(JdbcRowMapper.readTemporal(rs, 1, Types.TIMESTAMP, "TIMESTAMP",
                DatabaseType.IOTDB)).isEqualTo(value);

        verify(rs).getLong(1);
        verify(rs, never()).getTimestamp(1);
        verify(rs, never()).getObject(1, LocalDateTime.class);
    }

    @Test
    void readsAPreEpochFractionalTimestampThatBreaksTheDriverConverter() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        Timestamp value = Timestamp.valueOf("1969-12-31 23:59:59.123");
        when(rs.getLong(1)).thenReturn(value.getTime());
        when(rs.wasNull()).thenReturn(false);

        assertThat(JdbcRowMapper.readTemporal(rs, 1, Types.TIMESTAMP, "TIMESTAMP",
                DatabaseType.IOTDB)).isEqualTo(value);
    }

    @Test
    void aNullTimestampFieldReturnsNull() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getLong(1)).thenReturn(0L);
        when(rs.wasNull()).thenReturn(true);

        assertThat(JdbcRowMapper.readTemporal(rs, 1, Types.TIMESTAMP, "TIMESTAMP",
                DatabaseType.IOTDB)).isNull();
    }

    @Test
    void aRealEpochZeroTimestampIsKept() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getLong(1)).thenReturn(0L);
        when(rs.wasNull()).thenReturn(false);

        assertThat(JdbcRowMapper.readTemporal(rs, 1, Types.TIMESTAMP, "TIMESTAMP",
                DatabaseType.IOTDB)).isEqualTo(new Timestamp(0L));
    }

    @Test
    void aNullDateFieldReturnsNullDespiteItsSentinelValue() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getDate(1)).thenReturn(java.sql.Date.valueOf("0002-11-30"));
        when(rs.wasNull()).thenReturn(true);

        assertThat(JdbcRowMapper.readValue(rs, 1, Types.DATE, "DATE", DatabaseType.IOTDB))
                .isNull();
    }

    @Test
    void aRealEpochZeroDateIsKept() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        java.sql.Date epoch = java.sql.Date.valueOf("1970-01-01");
        when(rs.getDate(1)).thenReturn(epoch);
        when(rs.wasNull()).thenReturn(false);

        assertThat(JdbcRowMapper.readValue(rs, 1, Types.DATE, "DATE", DatabaseType.IOTDB))
                .isSameAs(epoch);
    }

    @Test
    void bindsLocalDateTimeCursorBoundsAsTimestampObjects() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        LocalDateTime wall = LocalDateTime.of(2026, 1, 1, 0, 0, 1);

        JdbcRowMapper.bindParameter(ps, 1, wall, new IotdbDialect());

        verify(ps).setObject(1, Timestamp.valueOf(wall));
        verify(ps, never()).setObject(1, wall);
    }

    @Test
    void etlResumeKeyUsesTheSameTimestampObjectBinding() {
        assertThat(JdbcRowMapper.bindsWallClockThroughTimestampObject(DatabaseType.IOTDB))
                .isTrue();
    }

    @Test
    void etlTargetBindsLocalDateTimeAsTimestampObject() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        LocalDateTime wall = LocalDateTime.of(2026, 1, 2, 3, 4, 5);

        JdbcRowMapper.bindTargetValue(ps, 1, wall, Types.TIMESTAMP, new IotdbDialect(), null);

        verify(ps).setObject(1, Timestamp.valueOf(wall));
        verify(ps, never()).setObject(1, wall);
        verify(ps, never()).setTimestamp(1, Timestamp.valueOf(wall));
    }

    @Test
    void etlTargetUsesTypedNumericSettersForShortAndDecimal() throws Exception {
        PreparedStatement shortPs = mock(PreparedStatement.class);
        JdbcRowMapper.bindTargetValue(shortPs, 1, (short) 7, Types.INTEGER,
                new IotdbDialect(), null);
        verify(shortPs).setInt(1, 7);
        verify(shortPs, never()).setObject(1, (short) 7);

        // DECIMAL/NUMERIC map to DOUBLE by contract; the test values are well past double's
        // 53-bit precision so the conversion is exercised rather than a small exact decimal.
        BigDecimal decimal = new BigDecimal("12345678901234567.123456789");
        PreparedStatement decimalPs = mock(PreparedStatement.class);
        JdbcRowMapper.bindTargetValue(decimalPs, 1, decimal, Types.DOUBLE,
                new IotdbDialect(), null);
        verify(decimalPs).setDouble(1, decimal.doubleValue());
        verify(decimalPs, never()).setObject(1, decimal);
    }

    @Test
    void etlTargetDecodesMultiBitValuesAsExactInt64() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);

        JdbcRowMapper.bindTargetValue(ps, 1, new byte[]{0x01, 0x02}, Types.BIGINT,
                new IotdbDialect(), null);

        verify(ps).setLong(1, 258L);
        verify(ps, never()).setBytes(1, new byte[]{0x01, 0x02});
    }
}
