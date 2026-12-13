package com.qqmu.jync.service.lob;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.Reader;
import java.io.StringReader;
import java.io.StringWriter;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Types;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.service.converter.MySqlDialect;
import com.qqmu.jync.service.converter.OracleDialect;
import com.qqmu.jync.service.converter.PostgresDialect;

/**
 * How a {@code LobValue} reaches the target driver. Oracle cannot take a streamed value in
 * a MERGE (the placeholder is a LONG), so it must be copied into a temporary CLOB/BLOB
 * first; everyone else gets the reader directly and the driver reads it at execute time.
 */
class LobBinderStreamTest {

    private static StringWriter writerFor(Clob clob) throws Exception {
        StringWriter writer = new StringWriter();
        when(clob.setCharacterStream(1L)).thenReturn(writer);
        return writer;
    }

    @Test
    void anEmptyStringIsLeftToTheDriverWhenTheRescueIsSwitchedOff() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection conn = mock(Connection.class);
        when(ps.getConnection()).thenReturn(conn);

        // With sync.lob.oracle-empty-string-as-empty-clob=false the caller binds '' itself
        // and Oracle stores its usual NULL; no temporary CLOB may be created.
        assertThat(LobBinder.bind(ps, 1, "", Types.CLOB,
                new OracleDialect().withEmptyStringAsLob(false), LobBinder.NOOP)).isFalse();
        verify(conn, never()).createClob();
    }

    @Test
    void oracleCopiesTextIntoATemporaryClob() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection conn = mock(Connection.class);
        Clob clob = mock(Clob.class);
        LobBinder.Tracker tracker = mock(LobBinder.Tracker.class);
        when(ps.getConnection()).thenReturn(conn);
        when(conn.createClob()).thenReturn(clob);
        StringWriter writer = writerFor(clob);

        String text = "x".repeat(40_000);
        LobValue value = LobValues.oneShotText(new StringReader(text), text.length());

        assertThat(LobBinder.bind(ps, 1, value, Types.CLOB, new OracleDialect(), tracker))
                .isTrue();

        assertThat(writer.toString()).hasSize(40_000);
        verify(ps).setClob(1, clob);
        verify(tracker).track(clob);
    }

    @Test
    void oracleCopiesBinaryIntoATemporaryBlob() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection conn = mock(Connection.class);
        Blob blob = mock(Blob.class);
        LobBinder.Tracker tracker = mock(LobBinder.Tracker.class);
        ByteArrayOutputStream copied = new ByteArrayOutputStream();
        when(ps.getConnection()).thenReturn(conn);
        when(conn.createBlob()).thenReturn(blob);
        when(blob.setBinaryStream(1L)).thenReturn(copied);

        LobValue value = LobValues.oneShotBinary(
                new java.io.ByteArrayInputStream(new byte[33_000]), 33_000);

        assertThat(LobBinder.bind(ps, 1, value, Types.BLOB, new OracleDialect(), tracker))
                .isTrue();

        assertThat(copied.size()).isEqualTo(33_000);
        verify(ps).setBlob(1, blob);
        verify(tracker).track(blob);
    }

    @Test
    void oracleKeepsANonNullEmptyBinaryAsAnEmptyBlob() throws Exception {
        // Oracle has no zero-length RAW: setBytes(new byte[0]) binds NULL. A zero-length
        // temporary BLOB keeps the source's non-null empty value (and satisfies NOT NULL).
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection conn = mock(Connection.class);
        Blob blob = mock(Blob.class);
        when(ps.getConnection()).thenReturn(conn);
        when(conn.createBlob()).thenReturn(blob);

        assertThat(LobBinder.bind(ps, 1, new byte[0], Types.BLOB, new OracleDialect(),
                LobBinder.NOOP)).isTrue();

        verify(conn).createBlob();
        verify(ps).setBlob(1, blob);
        verify(blob, never()).setBytes(anyInt(), any(byte[].class));
    }

    @Test
    void anNvarcharTargetGetsTheUnicodeStream() throws Exception {
        // SQL Server encodes setCharacterStream with the database codepage; an NVARCHAR
        // stream must go through the N-variant or non-codepage characters become '?'.
        PreparedStatement ps = mock(PreparedStatement.class);
        LobValue value = LobValues.text("\u4e2d\u6587");

        assertThat(LobBinder.bind(ps, 1, value, Types.NVARCHAR,
                new com.qqmu.jync.service.converter.SqlServerDialect(), LobBinder.NOOP))
                .isTrue();

        verify(ps).setNCharacterStream(eq(1), any(Reader.class), eq(2L));
        verify(ps, never()).setCharacterStream(eq(1), any(Reader.class), eq(2L));
    }

    @Test
    void postgresGetsTheReaderWithItsKnownLength() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        LobValue value = LobValues.text("hello");

        assertThat(LobBinder.bind(ps, 1, value, Types.VARCHAR, new PostgresDialect(),
                LobBinder.NOOP)).isTrue();

        verify(ps).setCharacterStream(eq(1), any(Reader.class), eq(5));
    }

    @Test
    void unknownLengthFallsBackToTheLengthlessSetter() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        LobValue value = LobValues.oneShotText(new StringReader("abc"), -1);

        assertThat(LobBinder.bind(ps, 1, value, Types.CLOB, new PostgresDialect(),
                LobBinder.NOOP)).isTrue();

        verify(ps).setCharacterStream(eq(1), any(Reader.class));
    }

    @Test
    void aKnownLengthUsesTheIntSetterBecausePgJdbcDoesNotImplementTheLongOne() throws Exception {
        // org.postgresql / org.opengauss 的 PgPreparedStatement 对
        // setCharacterStream(int, Reader, long) 直接抛 notImplemented，只有 int 重载会真正
        // 读取 Reader。传 long 会让任何带回放长度的文本（CDC 落盘、SQL Server 源）写不进
        // PostgreSQL/openGauss 目标。
        PreparedStatement ps = mock(PreparedStatement.class);
        doThrow(new java.sql.SQLFeatureNotSupportedException(
                "setCharacterStream(int, Reader, long) is not implemented"))
                .when(ps).setCharacterStream(eq(1), any(Reader.class), anyLong());

        LobValue value = LobValues.text("hello");

        assertThat(LobBinder.bind(ps, 1, value, Types.VARCHAR, new PostgresDialect(),
                LobBinder.NOOP)).isTrue();

        verify(ps).setCharacterStream(eq(1), any(Reader.class), eq(5));
    }

    @Test
    void aReplayableValueCanBeBoundTwiceWithIdenticalContent() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        LobValue value = LobValues.text("repeat");

        assertThat(LobBinder.bind(ps, 1, value, Types.CLOB, new PostgresDialect(),
                LobBinder.NOOP)).isTrue();
        assertThat(LobBinder.bind(ps, 1, value, Types.CLOB, new PostgresDialect(),
                LobBinder.NOOP)).isTrue();

        ArgumentCaptor<Reader> readers = ArgumentCaptor.forClass(Reader.class);
        verify(ps, times(2)).setCharacterStream(eq(1), readers.capture(), eq(6));
        for (Reader reader : readers.getAllValues()) {
            try (Reader r = reader) {
                StringBuilder sb = new StringBuilder();
                char[] buffer = new char[16];
                int n;
                while ((n = r.read(buffer)) != -1) {
                    sb.append(buffer, 0, n);
                }
                assertThat(sb.toString()).isEqualTo("repeat");
            }
        }
    }

    /**
     * 普通 PostgreSQL 不应被 GaussDB 的驱动问题连累：大 bytea 继续流式绑定，
     * 整块物化只留给 openGauss / GaussDB 这些确实拒绝二进制流的驱动。
     */
    @Test
    void postgresBinaryLobKeepsStreamingInsteadOfMaterializing() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        byte[] payload = new byte[70_000];
        payload[0] = 1;
        payload[payload.length - 1] = 2;
        LobValue value = LobValues.oneShotBinary(
                new java.io.ByteArrayInputStream(payload), payload.length);

        assertThat(LobBinder.bind(ps, 1, value, Types.BLOB, new PostgresDialect(),
                LobBinder.NOOP)).isTrue();

        verify(ps).setBinaryStream(eq(1), any(java.io.InputStream.class), eq(70_000L));
        verify(ps, never()).setBytes(anyInt(), any(byte[].class));
    }

    @Test
    void postgresBinaryLobAlsoStreamsIntoVarbinaryTargets() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        byte[] payload = new byte[] {7, 8, 9};
        LobValue value = LobValues.oneShotBinary(
                new java.io.ByteArrayInputStream(payload), payload.length);

        assertThat(LobBinder.bind(ps, 1, value, Types.VARBINARY, new PostgresDialect(),
                LobBinder.NOOP)).isTrue();

        verify(ps).setBinaryStream(eq(1), any(java.io.InputStream.class), eq(3L));
    }

    @Test
    void openGaussMaterializesByteaLobsIntoSetBytes() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        byte[] payload = new byte[] {9, 8, 7};
        LobValue value = LobValues.oneShotBinary(
                new java.io.ByteArrayInputStream(payload), payload.length);

        assertThat(LobBinder.bind(ps, 1, value, Types.BLOB,
                new com.qqmu.jync.service.converter.OpenGaussDialect(), LobBinder.NOOP))
                .isTrue();

        verify(ps).setBytes(eq(1), eq(payload));
    }

    @Test
    void gaussDbOwnsTheByteaBytesBinding() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        byte[] payload = new byte[] {3, 4, 5};
        LobValue value = LobValues.oneShotBinary(
                new java.io.ByteArrayInputStream(payload), payload.length);

        assertThat(LobBinder.bind(ps, 1, value, Types.BLOB,
                new com.qqmu.jync.service.converter.GaussDbDialect(), LobBinder.NOOP))
                .isTrue();

        verify(ps).setBytes(eq(1), eq(payload));
    }

    /**
     * A-compatibility blob 列：服务端按 blob 解码，bytea 载荷会被判成二进制格式错误，
     * 因此流式二进制值也物化后走驱动的 blob 通道（setBlob）。
     */
    @Test
    void gaussDbMaterializesBlobColumnLobsIntoSetBlob() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        byte[] payload = new byte[] {6, 5, 4};
        LobValue value = LobValues.oneShotBinary(
                new java.io.ByteArrayInputStream(payload), payload.length);

        assertThat(LobBinder.bind(ps, 1, value, Types.BLOB,
                new com.qqmu.jync.service.converter.GaussDbDialect(), LobBinder.NOOP, true))
                .isTrue();

        verify(ps).setBlob(eq(1), any(java.io.InputStream.class), eq(3L));
        verify(ps, never()).setBytes(anyInt(), any(byte[].class));
    }

    @Test
    void mysqlBinaryGoesThroughSetBinaryStream() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        LobValue value = LobValues.binary(new byte[9000]);

        assertThat(LobBinder.bind(ps, 1, value, Types.BLOB, new MySqlDialect(),
                LobBinder.NOOP)).isTrue();

        verify(ps).setBinaryStream(eq(1), any(java.io.InputStream.class), eq(9000L));
    }

    @Test
    void ordinaryValuesStillFallThrough() throws Exception {
        PreparedStatement ps = mock(PreparedStatement.class);
        assertThat(LobBinder.bind(ps, 1, "small", Types.VARCHAR, new PostgresDialect(),
                LobBinder.NOOP)).isFalse();
        assertThat(LobBinder.bind(ps, 1, new byte[] {1}, Types.BLOB, new MySqlDialect(),
                LobBinder.NOOP)).isFalse();
    }
}
