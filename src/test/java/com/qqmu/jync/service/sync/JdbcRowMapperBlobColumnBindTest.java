package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.io.InputStream;
import java.sql.PreparedStatement;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.service.converter.GaussDbDialect;
import com.qqmu.jync.service.converter.PostgresDialect;

/**
 * openGauss/GaussDB 的 A 兼容 {@code blob} 与 {@code bytea} 是两种类型，驱动对两者声明的参数类型
 * 不同：{@code setBytes} 声明 bytea，往 blob 列写会被服务端按 blob 解码，报
 * "incorrect binary data format in bind parameter N"。外部迁移工具建的表保留 Oracle 风格的
 * {@code blob}，所以写侧按目标目录把这类列走 {@code setBlob}；Jync 自建的 bytea 列保持 setBytes。
 */
class JdbcRowMapperBlobColumnBindTest {

    private final PreparedStatement ps = mock(PreparedStatement.class);
    private final byte[] payload = {1, 2, 3};

    private void bind(Object value, int targetType, Set<String> blobColumns,
                      com.qqmu.jync.service.converter.SqlDialect dialect) throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("FILE_BLOB", value);
        Map<String, Integer> types = new LinkedHashMap<>();
        types.put("FILE_BLOB", targetType);
        JdbcRowMapper.bind(ps, row, List.of("FILE_BLOB"), types, dialect, null, blobColumns);
    }

    @Test
    void aBlobColumnBindsBytesThroughTheDriversBlobPath() throws Exception {
        bind(payload, Types.BLOB, Set.of("FILE_BLOB"), new GaussDbDialect());

        verify(ps).setBlob(eq(1), any(InputStream.class), eq(3L));
        verify(ps, never()).setBytes(anyInt(), any(byte[].class));
    }

    @Test
    void aNullInABlobColumnDeclaresTheBlobType() throws Exception {
        bind(null, Types.BLOB, Set.of("FILE_BLOB"), new GaussDbDialect());

        verify(ps).setNull(1, Types.BLOB);
        verify(ps, never()).setBytes(anyInt(), any());
    }

    @Test
    void aByteaColumnKeepsSetBytes() throws Exception {
        bind(payload, Types.BLOB, Set.of(), new GaussDbDialect());

        verify(ps).setBytes(eq(1), eq(payload));
        verify(ps, never()).setBlob(anyInt(), any(InputStream.class), eq(3L));
    }

    @Test
    void aNullByteaColumnIsBoundAsBytesSoTheBatchTypeStaysBytea() throws Exception {
        bind(null, Types.BLOB, Set.of(), new GaussDbDialect());

        verify(ps).setBytes(1, (byte[]) null);
        verify(ps, never()).setNull(anyInt(), anyInt());
    }

    @Test
    void onlyTheGaussFamilyAsksForTheTargetCatalogRead() {
        // The blob marker is only produced for a dialect that opted in; the others never read
        // the target catalog for it and keep the bytea bind.
        assertThat(new GaussDbDialect().bindsACompatibilityBlobColumns()).isTrue();
        assertThat(new com.qqmu.jync.service.converter.OpenGaussDialect()
                .bindsACompatibilityBlobColumns()).isTrue();
        assertThat(new PostgresDialect().bindsACompatibilityBlobColumns()).isFalse();
    }
}
