package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.service.converter.IotdbDialect;
import com.qqmu.jync.service.lob.LobBinder;

class IotdbTargetAdapterTest {

    @Test
    void onlyAppendIsSupportedForIotdbTargets() {
        assertThat(IotdbTargetAdapter.supportsWriteMode(EtlWriteMode.APPEND)).isTrue();
        assertThat(IotdbTargetAdapter.supportsWriteMode(EtlWriteMode.UPSERT)).isFalse();
        assertThat(IotdbTargetAdapter.supportsWriteMode(EtlWriteMode.OVERWRITE)).isFalse();
        assertThat(IotdbTargetAdapter.supportsWriteMode(EtlWriteMode.RANGE_OVERWRITE)).isFalse();

        assertThatThrownBy(() -> IotdbTargetAdapter.requireSupportedWriteMode(
                EtlWriteMode.OVERWRITE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.iotdb.writeMode");
    }

    @Test
    void onlyIotdbSkipsTheColumnWritableFlag() {
        // The workaround is deliberately scoped to IoTDB: other drivers' isWritable flags
        // identify generated columns and must keep filtering them out.
        assertThat(IotdbTargetAdapter.trustsColumnWritableFlag(DatabaseType.IOTDB)).isFalse();
        assertThat(IotdbTargetAdapter.trustsColumnWritableFlag(DatabaseType.POSTGRESQL)).isTrue();
        assertThat(IotdbTargetAdapter.trustsColumnWritableFlag(DatabaseType.MYSQL)).isTrue();
    }

    @Test
    void aWideTableCapsTheRowsInOneMultiRowInsert() {
        assertThat(IotdbTargetAdapter.segmentRowLimit(2000, 3)).isEqualTo(2000);
        assertThat(IotdbTargetAdapter.segmentRowLimit(2000, 13)).isEqualTo(1538);
        assertThat(IotdbTargetAdapter.segmentRowLimit(100, 20_000)).isEqualTo(1);
    }

    @Test
    void multiRowInsertQuotesColumnsWithIotdbRules() {
        assertThat(IotdbTargetAdapter.multiRowInsertSql(new IotdbDialect(), "dst",
                List.of("time", "select", "with space", "a\"b"), 2))
                .isEqualTo("INSERT INTO dst (\"time\", \"select\", \"with space\", \"a\"\"b\")"
                        + " VALUES (?, ?, ?, ?), (?, ?, ?, ?)");
    }

    @Test
    void aValueAboveDoublePrecisionStaysExactInInt64() throws SQLException {
        BigInteger value = new BigInteger("9007199254740993"); // 2^53 + 1
        PreparedStatement statement = mock(PreparedStatement.class);
        Connection target = mock(Connection.class);
        when(target.prepareStatement(anyString())).thenReturn(statement);
        List<Object[]> rows = new ArrayList<>();
        rows.add(new Object[]{value.toByteArray()});

        IotdbTargetAdapter.insertSegment(target, "dst", List.of("bits"),
                List.of(Types.BIGINT), null, new IotdbDialect(), LobBinder.NOOP, rows, null);

        verify(statement).setLong(1, 9_007_199_254_740_993L);
        verify(statement).executeUpdate();
    }

    @Test
    void aBitValueAtLongMaxBindsExactly() throws SQLException {
        PreparedStatement statement = mock(PreparedStatement.class);
        Connection target = mock(Connection.class);
        when(target.prepareStatement(anyString())).thenReturn(statement);
        List<Object[]> rows = new ArrayList<>();
        rows.add(new Object[]{BigInteger.valueOf(Long.MAX_VALUE).toByteArray()});

        IotdbTargetAdapter.insertSegment(target, "dst", List.of("bits"),
                List.of(Types.BIGINT), null, new IotdbDialect(), LobBinder.NOOP, rows, null);

        verify(statement).setLong(1, Long.MAX_VALUE);
        verify(statement).executeUpdate();
    }

    @Test
    void aBitValueAboveLongMaxIsRejectedBeforeSql() throws SQLException {
        Connection target = mock(Connection.class);
        List<Object[]> rows = new ArrayList<>();
        rows.add(new Object[]{new byte[]{(byte) 0x80, 0, 0, 0, 0, 0, 0, 0}});

        assertThatThrownBy(() -> IotdbTargetAdapter.insertSegment(target, "dst",
                List.of("bits"), List.of(Types.BIGINT), null, new IotdbDialect(),
                LobBinder.NOOP, rows, null))
                .isInstanceOf(EtlProgramException.class)
                .hasMessage("error.etl.iotdb.integerOutOfRange:bits");
        verify(target, never()).prepareStatement(anyString());
    }

    @Test
    void anUnsignedBigIntegerAboveLongMaxIsRejected() throws SQLException {
        Connection target = mock(Connection.class);
        List<Object[]> rows = new ArrayList<>();
        rows.add(new Object[]{new BigInteger("18446744073709551615")});

        assertThatThrownBy(() -> IotdbTargetAdapter.insertSegment(target, "dst",
                List.of("bits"), List.of(Types.BIGINT), null, new IotdbDialect(),
                LobBinder.NOOP, rows, null))
                .isInstanceOf(EtlProgramException.class)
                .hasMessage("error.etl.iotdb.integerOutOfRange:bits");
        verify(target, never()).prepareStatement(anyString());
    }
}
