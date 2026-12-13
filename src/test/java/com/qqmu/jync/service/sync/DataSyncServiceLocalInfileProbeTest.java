package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.ChunkCheckpointRepository;

/**
 * A target whose server has {@code local_infile=OFF} rejects every LOAD DATA with error
 * 3948. The full load must learn that before rendering a segment, but must keep the old
 * optimistic behavior when the probe itself cannot be answered (another fork, permission,
 * transient failure) and must not ask again for every chunk.
 */
class DataSyncServiceLocalInfileProbeTest {

    @Test
    void anOffServerDisablesLoadDataAndIsAskedOnlyOnce() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery("SELECT @@global.local_infile")).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getInt(1)).thenReturn(0);
        DataSyncService service = service();

        assertThat(service.mysqlLocalInfileEnabled(conn, ctx(1L))).isFalse();
        assertThat(service.mysqlLocalInfileEnabled(conn, ctx(1L)))
                .as("the probe result is cached for every chunk of the load")
                .isFalse();
        verify(st, times(1)).executeQuery("SELECT @@global.local_infile");
    }

    @Test
    void anOnServerKeepsTheLoadDataFastPath() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery("SELECT @@global.local_infile")).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getInt(1)).thenReturn(1);

        assertThat(service().mysqlLocalInfileEnabled(conn, ctx(2L))).isTrue();
    }

    @Test
    void anUnanswerableProbeKeepsThePreviousAttemptAndFallback() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery("SELECT @@global.local_infile"))
                .thenThrow(new SQLException("Unknown system variable 'local_infile'"));

        assertThat(service().mysqlLocalInfileEnabled(conn, ctx(3L)))
                .as("a fork without the variable must not silently lose the LOAD DATA path")
                .isTrue();
    }

    private static DataSyncService service() {
        return new DataSyncService(new SyncProperties(),
                mock(ChunkCheckpointRepository.class));
    }

    private static SyncContext ctx(long projectId) {
        Project project = new Project();
        project.setId(projectId);
        project.setTargetDbId(projectId + 100);
        return SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .batchSize(50)
                .build();
    }
}
