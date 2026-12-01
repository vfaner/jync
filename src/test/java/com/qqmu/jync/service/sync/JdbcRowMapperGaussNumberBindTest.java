package com.qqmu.jync.service.sync;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.service.converter.GaussDbDialect;
import com.qqmu.jync.service.converter.PostgresDialect;
import com.qqmu.jync.service.converter.SqlDialect;

/**
 * GaussDB 的 batchMode 默认开启，批量报文按第一行绑定值决定每列类型；载体类型与目标列
 * 不一致时（源 Integer 的 ID 写进目标 BIGINT），报文按 int4 编码、服务端按 int8 解码，
 * 报 "incorrect binary data format in bind parameter N"。GaussDB 方言因此按目标列类型
 * 绑定数值，其他方言保持原来的载体类型。
 */
class JdbcRowMapperGaussNumberBindTest {

    private final PreparedStatement ps = mock(PreparedStatement.class);

    private void bindWith(SqlDialect dialect, Object value, int targetType) throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("n", value);
        Map<String, Integer> types = new LinkedHashMap<>();
        types.put("n", targetType);
        JdbcRowMapper.bind(ps, row, List.of("n"), types, dialect);
    }

    @Test
    void anIntegerIntoABigintColumnIsBoundAsLong() throws Exception {
        bindWith(new GaussDbDialect(), 5, Types.BIGINT);

        verify(ps).setLong(1, 5L);
        verify(ps, never()).setObject(anyInt(), any());
    }

    @Test
    void aLongIntoAnIntColumnIsBoundAsInt() throws Exception {
        bindWith(new GaussDbDialect(), 7L, Types.INTEGER);

        verify(ps).setInt(1, 7);
        verify(ps, never()).setObject(anyInt(), any());
    }

    @Test
    void aDecimalIntoANumericColumnIsBoundAsBigDecimal() throws Exception {
        bindWith(new GaussDbDialect(), 12.5d, Types.NUMERIC);

        verify(ps).setBigDecimal(1, BigDecimal.valueOf(12.5d));
    }

    @Test
    void aValueThatDoesNotFitTheColumnIsLeftToTheDatabase() throws Exception {
        // Silent truncation would write a wrong id; the server's own cast error is honest.
        bindWith(new GaussDbDialect(), Long.MAX_VALUE, Types.INTEGER);

        verify(ps).setObject(1, Long.MAX_VALUE);
        verify(ps, never()).setInt(anyInt(), anyInt());
    }

    @Test
    void aNonFiniteNumberIsLeftToTheDriver() throws Exception {
        // BigDecimal has no NaN/Infinity; throwing NumberFormatException here would escape
        // bind() as an unchecked surprise.
        bindWith(new GaussDbDialect(), Double.NaN, Types.NUMERIC);

        verify(ps).setObject(1, Double.NaN);
        verify(ps, never()).setBigDecimal(anyInt(), any());
    }

    @Test
    void otherDialectsKeepTheCarrierType() throws Exception {
        bindWith(new PostgresDialect(), 5, Types.BIGINT);

        verify(ps).setObject(1, 5);
        verify(ps, never()).setLong(anyInt(), anyLong());
    }
}
