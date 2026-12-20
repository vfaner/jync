package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class SequenceAlignmentBatchStateTest {

    private static final String A_SEQ = "\"public\".\"a_seq\"";
    private static final String B_SEQ = "\"public\".\"b_seq\"";
    private static final String OK_SEQ = "\"public\".\"ok_seq\"";
    private static final String BAD_SEQ = "\"public\".\"bad_seq\"";

    @Test
    void readsSeveralSequenceStatesInOneQuery() throws Exception {
        Connection conn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenReturn(rs);
        when(rs.next()).thenReturn(true, true, false);
        when(rs.getInt(1)).thenReturn(1, 0);
        when(rs.getLong(2)).thenReturn(20L, 10L);
        when(rs.getBoolean(3)).thenReturn(true, false);

        SequenceAlignmentService.SequenceStates states = SequenceAlignmentService
                .loadSequenceStates(conn, List.of(A_SEQ, B_SEQ));

        assertThat(states.errors()).isEmpty();
        assertThat(states.state(A_SEQ)).containsExactly(10L, 0L);
        assertThat(states.state(B_SEQ)).containsExactly(20L, 1L);
        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(statement).executeQuery(sql.capture());
        assertThat(sql.getValue())
                .contains("UNION ALL")
                .contains(A_SEQ)
                .contains(B_SEQ)
                .endsWith("ORDER BY 1");
    }

    @Test
    void caseDifferingColumnNamesResolveExactlyFirst() {
        SequenceAlignmentService.TableSequences sequences =
                new SequenceAlignmentService.TableSequences("t", List.of(
                        new SequenceAlignmentService.SequenceColumn("id", A_SEQ),
                        new SequenceAlignmentService.SequenceColumn("ID", B_SEQ)));

        assertThat(sequences.sequenceFor("ID")).isEqualTo(B_SEQ);
        assertThat(sequences.sequenceFor("id")).isEqualTo(A_SEQ);
        // Folded fallback only when no exact spelling exists.
        assertThat(sequences.sequenceFor("Id")).isEqualTo(A_SEQ);
    }

    @Test
    void aFailedBatchFallsBackPerSequenceAndIsolatesItsError() throws Exception {
        Connection conn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(conn.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString()))
                .thenThrow(new SQLException("UNION ALL unsupported"));

        PreparedStatement good = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true, false);
        when(rs.getLong(1)).thenReturn(42L);
        when(rs.getBoolean(2)).thenReturn(true);
        when(good.executeQuery()).thenReturn(rs);
        when(conn.prepareStatement("SELECT last_value, is_called FROM " + OK_SEQ))
                .thenReturn(good);
        when(conn.prepareStatement("SELECT last_value, is_called FROM " + BAD_SEQ))
                .thenThrow(new SQLException("permission denied"));

        SequenceAlignmentService.SequenceStates states = SequenceAlignmentService
                .loadSequenceStates(conn, List.of(OK_SEQ, BAD_SEQ));

        assertThat(states.state(OK_SEQ)).containsExactly(42L, 1L);
        assertThat(states.error(BAD_SEQ)).isEqualTo("permission denied");
    }
}
