package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.ResultSet;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;

/**
 * A target generated/computed column is not part of the write list. Reading it anyway was
 * wasteful (and a huge generated column could dominate the load); the read plan now walks
 * its result-set position without calling a getter, so later columns keep their indexes.
 */
class RowReadPlanSkipTest {

    @Test
    void aSkippedColumnIsNotReadAndStaysOutOfTheRow() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(1);
        when(rs.getObject(3)).thenReturn(2);
        RowReadPlan plan = RowReadPlan.of(
                List.of("A", "TOTAL", "B"),
                List.of(Types.INTEGER, Types.INTEGER, Types.INTEGER),
                List.of("INT", "INT", "INT"),
                null, Set.of("total"));

        Map<String, Object> row = JdbcRowMapper.readRowInto(rs, plan,
                DatabaseType.H2, new LinkedHashMap<>(), null);

        assertThat(row).containsEntry("A", 1).containsEntry("B", 2);
        assertThat(row).doesNotContainKey("TOTAL");
        verify(rs, never()).getObject(2);
        verify(rs, times(1)).getObject(1);
        verify(rs, times(1)).getObject(3);
    }
}
