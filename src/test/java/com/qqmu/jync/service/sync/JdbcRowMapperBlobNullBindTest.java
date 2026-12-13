package com.qqmu.jync.service.sync;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.sql.PreparedStatement;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.service.converter.GaussDbDialect;
import com.qqmu.jync.service.converter.OpenGaussDialect;
import com.qqmu.jync.service.converter.PostgresDialect;

/**
 * GaussDB 驱动把 {@link Types#BLOB} 映射到 A 兼容的 {@code blob}，而 {@code setBytes} 声明的是
 * {@code bytea}；{@code batchMode=on} 又按第一行决定整列类型。首行是 NULL blob、后续行是字节时，
 * 服务端按 blob 二进制解码后续字节，报 "incorrect binary data format in bind parameter N"。
 * 因此 bytea 目标的 NULL 也必须走 {@code setBytes(idx, null)}，与其他行声明同一类型。
 */
class JdbcRowMapperBlobNullBindTest {

    private final PreparedStatement ps = mock(PreparedStatement.class);

    private void bindNullWith(com.qqmu.jync.service.converter.SqlDialect dialect, int type)
            throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("b", null);
        Map<String, Integer> types = new LinkedHashMap<>();
        types.put("b", type);
        JdbcRowMapper.bind(ps, row, List.of("b"), types, dialect);
    }

    @Test
    void aNullBlobOnGaussDbIsBoundAsBytesSoTheBatchColumnStaysBytea() throws Exception {
        bindNullWith(new GaussDbDialect(), Types.BLOB);

        verify(ps).setBytes(1, (byte[]) null);
        verify(ps, never()).setNull(anyInt(), anyInt());
    }

    @Test
    void aNullBlobOnOpenGaussIsBoundAsBytesToo() throws Exception {
        bindNullWith(new OpenGaussDialect(), Types.BLOB);

        verify(ps).setBytes(1, (byte[]) null);
    }

    @Test
    void stockPostgresBindsANullBlobAsBytesNotOid() throws Exception {
        // pgjdbc maps setNull(BLOB) to Oid.OID, and an OID-typed NULL assigned to a
        // text/bytea column is rejected with 42804.
        bindNullWith(new PostgresDialect(), Types.BLOB);

        verify(ps).setBytes(1, (byte[]) null);
        verify(ps, never()).setNull(anyInt(), anyInt());
    }

    @Test
    void postgresTextLobsAndUnicodeTypesUseALongVarcharNull() throws Exception {
        // None of CLOB/NCLOB/NCHAR/NVARCHAR is a text/bytea OID in pgjdbc's setNull
        // switch; CLOB/NCLOB are OID and the Unicode ones are not listed at all.
        bindNullWith(new PostgresDialect(), Types.CLOB);
        verify(ps).setNull(1, Types.LONGVARCHAR);

        bindNullWith(new PostgresDialect(), Types.NCLOB);
        verify(ps, org.mockito.Mockito.times(2)).setNull(1, Types.LONGVARCHAR);
    }

    @Test
    void oracleKeepsItsTypedClobNull() throws Exception {
        // The fix is scoped to the PostgreSQL family; Oracle requires the typed NULL.
        bindNullWith(new com.qqmu.jync.service.converter.OracleDialect(), Types.CLOB);

        verify(ps).setNull(1, Types.CLOB);
    }

    @Test
    void aNullTextColumnIsUnaffected() throws Exception {
        bindNullWith(new GaussDbDialect(), Types.VARCHAR);

        verify(ps).setNull(1, Types.VARCHAR);
    }
}
