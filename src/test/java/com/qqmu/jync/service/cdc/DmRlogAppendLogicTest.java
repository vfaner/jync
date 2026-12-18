package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

import org.junit.jupiter.api.Test;

class DmRlogAppendLogicTest {

    private Connection connWithValue(String value) throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("V$DM_INI"))).thenReturn(rs);
        when(rs.next()).thenReturn(value != null);
        if (value != null) {
            when(rs.getString(1)).thenReturn(value);
        }
        return conn;
    }

    @Test
    void valueTwoPasses() throws Exception {
        assertThatCode(() -> DmRlogAppendLogic.requireTwo(connWithValue("2")))
                .doesNotThrowAnyException();
    }

    @Test
    void valueOneIsRefusedWithItsCurrentValue() throws Exception {
        assertThatThrownBy(() -> DmRlogAppendLogic.requireTwo(connWithValue("1")))
                .isInstanceOf(DmRlogAppendLogicException.class)
                .satisfies(e -> {
                    DmRlogAppendLogicException ex = (DmRlogAppendLogicException) e;
                    assertThat(ex.currentValue()).isEqualTo("1");
                    assertThat(ex.getMessage()).isEqualTo("error.cdc.dm.rlogAppendLogic");
                });
    }

    @Test
    void absentParameterIsRefusedAsUnknown() throws Exception {
        assertThatThrownBy(() -> DmRlogAppendLogic.requireTwo(connWithValue(null)))
                .isInstanceOf(DmRlogAppendLogicException.class)
                .satisfies(e -> assertThat(
                        ((DmRlogAppendLogicException) e).currentValue()).isEqualTo("?"));
    }

    @Test
    void valueOneIsAllowedForADirectJdbcTarget() throws Exception {
        com.qqmu.jync.model.Project project = new com.qqmu.jync.model.Project();
        com.qqmu.jync.dto.SyncConfig config = new com.qqmu.jync.dto.SyncConfig();
        assertThatCode(() -> DmRlogAppendLogic.requireAllowed(connWithValue("1"), project,
                config)).doesNotThrowAnyException();
    }

    @Test
    void valueOneIsRefusedForFanoutAndNonJdbcTargets() throws Exception {
        com.qqmu.jync.model.Project project = new com.qqmu.jync.model.Project();
        com.qqmu.jync.dto.SyncConfig fanout = new com.qqmu.jync.dto.SyncConfig();
        fanout.setFanoutTargetDbIds(java.util.List.of(2L));
        assertThatThrownBy(() -> DmRlogAppendLogic.requireAllowed(connWithValue("1"),
                project, fanout)).isInstanceOf(DmRlogAppendLogicException.class);

        project.setTargetKind(com.qqmu.jync.model.SyncTargetKind.KAFKA);
        assertThatThrownBy(() -> DmRlogAppendLogic.requireAllowed(connWithValue("1"),
                project, new com.qqmu.jync.dto.SyncConfig()))
                .isInstanceOf(DmRlogAppendLogicException.class);
    }
}
