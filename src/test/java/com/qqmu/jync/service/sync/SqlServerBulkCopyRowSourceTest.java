package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.sql.Types;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.microsoft.sqlserver.jdbc.ISQLServerBulkData;

/**
 * The TDS bulk stream takes its column metadata from ISQLServerBulkData: a DECIMAL
 * declared 0/0 would land truncated and a DATETIME2 with scale 0 would silently drop
 * its fraction, so the handler must answer with the real per-column values instead of
 * constant zeros. The driver is runtime-scope; the test drives invoke() by method name.
 */
class SqlServerBulkCopyRowSourceTest {

    private static int invokeInt(SqlServerBulkCopyBridge.RowSource source,
                                 String method, int column) throws Exception {
        Method m = ISQLServerBulkData.class.getMethod(method, int.class);
        return (Integer) source.invoke(null, m, new Object[]{column});
    }

    @Test
    void reportsTheRealPrecisionAndScalePerColumn() throws Exception {
        SqlServerBulkCopyBridge.RowSource source = new SqlServerBulkCopyBridge.RowSource(
                List.of("amt", "ts", "name"),
                Map.of("amt", Types.DECIMAL, "ts", Types.TIMESTAMP, "name", Types.NVARCHAR),
                Map.of("amt", new int[]{18, 2}, "ts", new int[]{3, 3}),
                List.of(Map.of("amt", new BigDecimal("1.23"), "name", "x")));

        assertThat(invokeInt(source, "getColumnType", 1)).isEqualTo(Types.DECIMAL);
        assertThat(invokeInt(source, "getPrecision", 1)).isEqualTo(18);
        assertThat(invokeInt(source, "getScale", 1)).isEqualTo(2);
        assertThat(invokeInt(source, "getPrecision", 2)).isEqualTo(3);
        assertThat(invokeInt(source, "getScale", 2)).isEqualTo(3);
    }

    @Test
    void aMissingEntryFallsBackToZerosWhichTheDriverRendersAsMax() throws Exception {
        SqlServerBulkCopyBridge.RowSource source = new SqlServerBulkCopyBridge.RowSource(
                List.of("name"),
                Map.of("name", Types.NVARCHAR),
                Map.of(),
                List.of(Map.of("name", "x")));

        assertThat(invokeInt(source, "getPrecision", 1)).isZero();
        assertThat(invokeInt(source, "getScale", 1)).isZero();
    }

    @Test
    void bitBytesIntoANumericColumnBecomeTheNumber() throws Exception {
        // MySQL BIT(n>1) arrives as byte[] while the column type says SMALLINT; a raw
        // byte[] failed the driver's encoder for the whole segment.
        SqlServerBulkCopyBridge.RowSource source = new SqlServerBulkCopyBridge.RowSource(
                List.of("flag"),
                Map.of("flag", Types.SMALLINT),
                Map.of(),
                List.of(Map.of("flag", new byte[]{0x05})));

        Method next = ISQLServerBulkData.class.getMethod("next");
        assertThat(source.invoke(null, next, new Object[0])).isEqualTo(true);
        Method rowData = ISQLServerBulkData.class.getMethod("getRowData");
        Object[] row = (Object[]) source.invoke(null, rowData, new Object[0]);
        assertThat(row[0]).isEqualTo(java.math.BigInteger.valueOf(5));
    }

    @Test
    void aTargetSpellingThatDiffersOnlyInCaseResolvesTheSourceRow() throws Exception {
        SqlServerBulkCopyBridge.RowSource source = new SqlServerBulkCopyBridge.RowSource(
                List.of("id", "name"),
                Map.of("id", Types.BIGINT, "name", Types.NVARCHAR),
                Map.of(),
                List.of(Map.of("ID", 7L, "NAME", "x")));

        Method next = ISQLServerBulkData.class.getMethod("next");
        assertThat(source.invoke(null, next, new Object[0])).isEqualTo(true);
        Method rowData = ISQLServerBulkData.class.getMethod("getRowData");
        Object[] row = (Object[]) source.invoke(null, rowData, new Object[0]);
        assertThat(row[0]).isEqualTo(7L);
        assertThat(row[1]).isEqualTo("x");
    }

    @Test
    void aNullMapIsTolerated() throws Exception {
        SqlServerBulkCopyBridge.RowSource source = new SqlServerBulkCopyBridge.RowSource(
                List.of("name"),
                Map.of("name", Types.NVARCHAR),
                null,
                List.of(Map.of("name", "x")));

        assertThat(invokeInt(source, "getPrecision", 1)).isZero();
        assertThat(invokeInt(source, "getScale", 1)).isZero();
    }
}
