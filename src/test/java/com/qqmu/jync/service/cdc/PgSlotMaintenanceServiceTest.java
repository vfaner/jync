package com.qqmu.jync.service.cdc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.connection.DataSourceManager;

class PgSlotMaintenanceServiceTest {

    private final ProjectRepository projectRepository = mock(ProjectRepository.class);
    private final DatabaseConfigRepository databaseConfigRepository =
            mock(DatabaseConfigRepository.class);
    private final DataSourceManager dataSourceManager = mock(DataSourceManager.class);
    private final CdcOperationsService operationsService = mock(CdcOperationsService.class);
    private final SyncProperties properties = new SyncProperties();
    private final PgSlotMaintenanceService service = new PgSlotMaintenanceService(
            projectRepository, databaseConfigRepository, dataSourceManager,
            operationsService, properties);

    @Test
    void autoReleaseIsOffByDefaultButOrphanCleanupStillRuns() {
        when(databaseConfigRepository.findAll()).thenReturn(List.of());
        service.sweep();
        verify(operationsService, never()).releaseSlot(any());
        verify(projectRepository, never()).findDisabledIdAndConfig();
        // Orphan cleanup is independent of the auto-release switch.
        verify(databaseConfigRepository).findAll();
    }

    @Test
    void disabledProjectIsReleasedOnlyAfterTheConfiguredHours() {
        properties.getCdc().getPg().setReleaseDisabledSlotHours(24);
        ProjectRepository.IdAndConfig row = mock(ProjectRepository.IdAndConfig.class);
        when(row.getId()).thenReturn(1L);
        when(row.getSyncConfig()).thenReturn("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        when(projectRepository.findDisabledIdAndConfig()).thenReturn(List.of(row));
        when(databaseConfigRepository.findAll()).thenReturn(List.of());

        // First sweep only records the disable time.
        service.sweep();
        verify(operationsService, never()).releaseSlot(1L);

        // Pretend it was first seen 25 hours ago.
        java.util.Map<Long, Long> seen = new java.util.HashMap<>();
        seen.put(1L, System.currentTimeMillis() - 25 * 3_600_000L);
        ReflectionTestUtils.setField(service, "disabledSince", seen);
        service.sweep();
        verify(operationsService).releaseSlot(1L);
    }

    @Test
    void orphanInactiveSlotOfDeletedProjectIsDroppedButExistingProjectIsKept() throws Exception {
        DatabaseConfig source = new DatabaseConfig();
        source.setId(5L);
        source.setName("pg-source");
        source.setRole(ConnectionRole.SOURCE);
        source.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findAll()).thenReturn(List.of(source));
        Connection conn = mock(Connection.class);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);
        PreparedStatement ps = mock(PreparedStatement.class);
        Statement st = mock(Statement.class);
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, true, true, false);
        when(rs.getString(1)).thenReturn("jync_9", "jync_7", "other_slot");
        when(rs.getBoolean(2)).thenReturn(false, false, false);
        when(projectRepository.findById(9L)).thenReturn(Optional.empty());
        com.qqmu.jync.model.Project kept = new com.qqmu.jync.model.Project();
        kept.setId(7L);
        kept.setSourceDbId(5L);
        kept.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        when(projectRepository.findById(7L)).thenReturn(Optional.of(kept));

        service.sweep();

        verify(st).execute(contains("pg_drop_replication_slot('jync_9')"));
        verify(st, never()).execute(contains("jync_7"));
        verify(st, never()).execute(contains("other_slot"));
    }
}
