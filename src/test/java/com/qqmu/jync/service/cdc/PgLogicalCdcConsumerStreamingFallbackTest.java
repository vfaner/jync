package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * A source/proxy/driver that accepts normal pgoutput polling but rejects the replication
 * protocol (PgBouncer, pg_hba, a non-pgjdbc driver) must degrade to polling for the run,
 * not retry streaming forever or park the project.
 */
class PgLogicalCdcConsumerStreamingFallbackTest {

    @Test
    void unsupportedStreamingTransportFallsBackToPollingForTheRun() throws Exception {
        Connection source = mock(Connection.class);
        when(source.getAutoCommit()).thenReturn(true);
        Statement st = mock(Statement.class);
        when(source.createStatement()).thenReturn(st);

        when(st.executeQuery(anyString())).thenAnswer(inv -> {
            String sql = inv.getArgument(0);
            ResultSet rs = mock(ResultSet.class);
            if (sql.contains("pg_type")) {
                when(rs.next()).thenReturn(true);
                when(rs.getLong(1)).thenReturn(1L);          // pg_lsn present -> native PG dialect
            } else if (sql.contains("pg_replication_slots")) {
                when(rs.next()).thenReturn(true);
                when(rs.getString(1)).thenReturn("0/1000");
                when(rs.getString(2)).thenReturn("pgoutput");
            } else if (sql.contains("version()")) {
                when(rs.next()).thenReturn(true);
                when(rs.getString(1)).thenReturn("PostgreSQL 16");
            } else if (sql.contains("pg_prepared_xacts")) {
                when(rs.next()).thenReturn(false);
            } else {
                when(rs.next()).thenReturn(false);
            }
            return rs;
        });

        PreparedStatement pubPs = mock(PreparedStatement.class);
        ResultSet pubAbsent = mock(ResultSet.class);
        when(pubAbsent.next()).thenReturn(false);
        when(pubPs.executeQuery()).thenReturn(pubAbsent);
        when(source.prepareStatement(contains("puballtables"))).thenReturn(pubPs);

        PreparedStatement peekPs = mock(PreparedStatement.class);
        ResultSet emptyPeek = mock(ResultSet.class);
        when(emptyPeek.next()).thenReturn(false);
        when(peekPs.executeQuery()).thenReturn(emptyPeek);
        when(source.prepareStatement(contains("peek_binary_changes"))).thenReturn(peekPs);

        DataSourceManager dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(any())).thenReturn(source);
        when(dsm.openReplicationConnection(any())).thenThrow(new SQLException(
                "unsupported startup parameter: replication"));

        SyncProperties properties = new SyncProperties();
        properties.getCdc().setReconnectBackoffMs(1L);
        properties.getCdc().setReconnectBackoffMaxMs(1L);
        properties.getCdc().getPg().setIdlePollMs(1L);
        properties.getCdc().getPg().setIdleFlushMs(0L);
        properties.getCdc().getPg().setBatchSize(100L);

        SyncConfig config = new SyncConfig();
        config.setPgPlugin("pgoutput");
        config.setPgStreaming(true);
        DatabaseConfig sourceConfig = new DatabaseConfig();
        sourceConfig.setType(DatabaseType.POSTGRESQL);
        sourceConfig.setRole(ConnectionRole.SOURCE);
        sourceConfig.setName("src");
        MetadataReader reader = mock(MetadataReader.class);
        SyncContext ctx = SyncContext.builder()
                .config(config)
                .sourceConfig(sourceConfig)
                .targetDialect(new GenericSqlDialect())
                .batchSize(100)
                .sourceReader(reader)
                .connectionProvider(cfg -> {
                    throw new SQLException("no target write expected");
                })
                .build();

        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.flushDurably(anyLong())).thenReturn(true);
        CdcPosition anchored = mock(CdcPosition.class);
        when(anchored.getLsn()).thenReturn("0/1000");
        when(anchored.isBaselineDone()).thenReturn(true);
        when(positionStore.find(1L)).thenReturn(Optional.of(anchored));

        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        java.util.concurrent.atomic.AtomicInteger renewals =
                new java.util.concurrent.atomic.AtomicInteger();
        when(lock.renew()).thenAnswer(inv -> renewals.getAndIncrement() < 2);

        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        Project project = new Project();
        project.setId(1L);
        project.setName("pg-fallback");

        PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(project, lock, ctx,
                positionStore, mock(CdcBaselineService.class), taskStore, stateWriter,
                dsm, stats, properties);

        consumer.run();

        assertThat(stats.snapshot()).containsEntry("pgTransport", "polling")
                .containsEntry("pgTransportFallback", true);
        verify(dsm).openReplicationConnection(any());
        verify(peekPs, atLeastOnce()).executeQuery();
        verify(taskStore, never()).recordCdcFailure(anyLong(), anyString());
        verify(stateWriter, atLeastOnce()).recordLog(eq(1L), eq(ObjectType.PROJECT),
                eq("pg-fallback"), eq(ChangeType.INFO), contains("自动降级为拉取"),
                eq(true), anyLong());
    }
}
