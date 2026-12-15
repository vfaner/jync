package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.IotdbDialect;

/**
 * Probe-backed JDBC quirks of the IoTDB 2.0.10 driver that the source path has to absorb.
 */
class IotdbJdbcQuirksTest {

    @Test
    void readsTimestampsWithGetTimestampInsteadOfTheUnsupportedTypedGetter() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        Timestamp value = Timestamp.valueOf("2026-01-01 00:00:01");
        when(rs.getTimestamp(1)).thenReturn(value);

        assertThat(JdbcRowMapper.readTemporal(rs, 1, Types.TIMESTAMP, "TIMESTAMP",
                DatabaseType.IOTDB)).isSameAs(value);

        verify(rs).getTimestamp(1);
        verify(rs, never()).getObject(1, LocalDateTime.class);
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
}
