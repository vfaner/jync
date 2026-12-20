package com.qqmu.jync.service.cdc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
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
        properties.getCdc().getPg().setOrphanSlotGraceHours(0);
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
        when(conn.prepareStatement(contains("FROM pg_replication_slots"))).thenReturn(ps);
        when(conn.createStatement()).thenReturn(st);
        ResultSet owned = mock(ResultSet.class);
        when(owned.next()).thenReturn(true);
        when(owned.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(owned);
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
        verify(conn).prepareStatement(contains("database = current_database()"));
    }


    @Test
    void orphanInactiveSlotWaitsForGracePeriodBeforeDrop() throws Exception {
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
        when(conn.prepareStatement(contains("FROM pg_replication_slots"))).thenReturn(ps);
        when(conn.createStatement()).thenReturn(st);
        ResultSet owned = mock(ResultSet.class);
        when(owned.next()).thenReturn(true);
        when(owned.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(owned);
        ResultSet rs = mock(ResultSet.class);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, false, true, false);
        when(rs.getString(1)).thenReturn("jync_9");
        when(rs.getBoolean(2)).thenReturn(false);
        when(projectRepository.findById(9L)).thenReturn(Optional.empty());

        // First sweep only records the orphan; default 24h grace must not drop it.
        service.sweep();
        verify(st, never()).execute(contains("jync_9"));

        // Pretend it was first seen 25 hours ago.
        java.util.Map<String, Long> seen = new java.util.HashMap<>();
        seen.put("5:jync_9", System.currentTimeMillis() - 25 * 3_600_000L);
        ReflectionTestUtils.setField(service, "orphanSince", seen);
        service.sweep();
        verify(st).execute(contains("pg_drop_replication_slot('jync_9')"));
    }


    @Test
    void orphanSlotOfLivePgProjectOnAnotherSourceConfigIsNeverAutoDropped() throws Exception {
        properties.getCdc().getPg().setOrphanSlotGraceHours(0);
        DatabaseConfig source = new DatabaseConfig();
        source.setId(5L);
        source.setName("pg-source-a");
        source.setRole(ConnectionRole.SOURCE);
        source.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findAll()).thenReturn(List.of(source));
        Connection conn = mock(Connection.class);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);
        PreparedStatement ps = mock(PreparedStatement.class);
        Statement st = mock(Statement.class);
        when(conn.prepareStatement(contains("FROM pg_replication_slots"))).thenReturn(ps);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("jync_7");
        when(rs.getBoolean(2)).thenReturn(false);
        com.qqmu.jync.model.Project live = new com.qqmu.jync.model.Project();
        live.setId(7L);
        live.setSourceDbId(99L);   // same cluster registered under another source config
        live.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        when(projectRepository.findById(7L)).thenReturn(Optional.of(live));

        service.sweep();

        verify(st, never()).execute(contains("pg_drop_replication_slot('jync_7')"));
    }

    @Test
    void orphanSlotOfExistingProjectWithUnreadableConfigIsNeverAutoDropped() throws Exception {
        properties.getCdc().getPg().setOrphanSlotGraceHours(0);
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
        when(conn.prepareStatement(contains("FROM pg_replication_slots"))).thenReturn(ps);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("jync_7");
        when(rs.getBoolean(2)).thenReturn(false);
        com.qqmu.jync.model.Project broken = new com.qqmu.jync.model.Project();
        broken.setId(7L);
        broken.setSourceDbId(5L);
        broken.setSyncConfig("{not-json");
        when(projectRepository.findById(7L)).thenReturn(Optional.of(broken));

        service.sweep();

        verify(st, never()).execute(contains("pg_drop_replication_slot('jync_7')"));
    }

    @Test
    void massOrphanCleanupAboveTheSafetyCapDropsNothing() throws Exception {
        properties.getCdc().getPg().setOrphanSlotGraceHours(0);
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
        when(conn.prepareStatement(contains("FROM pg_replication_slots"))).thenReturn(ps);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, true, true, true, true, true, false);
        when(rs.getString(1)).thenReturn("jync_1", "jync_2", "jync_3", "jync_4", "jync_5",
                "jync_6");
        when(rs.getBoolean(2)).thenReturn(false, false, false, false, false, false);
        when(projectRepository.findById(anyLong())).thenReturn(Optional.empty());

        service.sweep();

        // Six candidates exceed the default cap of 5: the whole batch is refused.
        verify(st, never()).execute(contains("pg_drop_replication_slot"));
    }

    @Test
    void leftoverOrphanPublicationWithoutASlotIsDropped() throws Exception {
        properties.getCdc().getPg().setOrphanSlotGraceHours(0);
        DatabaseConfig source = new DatabaseConfig();
        source.setId(5L);
        source.setName("pg-source");
        source.setRole(ConnectionRole.SOURCE);
        source.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findAll()).thenReturn(List.of(source));
        Connection conn = mock(Connection.class);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);
        PreparedStatement slotPs = mock(PreparedStatement.class);
        ResultSet slotRs = mock(ResultSet.class);
        when(slotRs.next()).thenReturn(false);
        when(slotPs.executeQuery()).thenReturn(slotRs);
        when(conn.prepareStatement(contains("FROM pg_replication_slots"))).thenReturn(slotPs);
        PreparedStatement pubPs = mock(PreparedStatement.class);
        ResultSet pubRs = mock(ResultSet.class);
        when(pubRs.next()).thenReturn(true, false);
        when(pubRs.getString(1)).thenReturn("jync_pub_9");
        when(pubPs.executeQuery()).thenReturn(pubRs);
        when(conn.prepareStatement(contains("FROM pg_publication"))).thenReturn(pubPs);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        when(projectRepository.findById(9L)).thenReturn(Optional.empty());

        service.sweep();

        verify(st).execute(contains("DROP PUBLICATION IF EXISTS \"jync_pub_9\""));
        verify(st, never()).execute(contains("pg_drop_replication_slot"));
    }
}
