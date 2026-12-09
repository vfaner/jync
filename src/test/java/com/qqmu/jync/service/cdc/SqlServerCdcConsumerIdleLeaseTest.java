package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.sync.ConnectionProvider;
import com.qqmu.jync.service.sync.LockLostException;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * The idle advance (a scan window that folded nothing) persists the watermark so a quiet
 * source cannot park the project as PURGED after a restart. It is still a position write:
 * a node that lost its lease mid-scan must not move the LSN the takeover node resumes from,
 * exactly like the commit path's {@code requireLease}.
 */
class SqlServerCdcConsumerIdleLeaseTest {

    private static final String FROM_LSN = "0x00000000000000000000";
    private static final String MAX_LSN = "0x0000002857ae025800ff";

    private Connection sourceConn;
    private CdcPositionStore positionStore;
    private SyncContext ctx;
    private SqlServerCdcConsumer consumer;

    @BeforeEach
    void setUp() throws SQLException {
        sourceConn = mock(Connection.class);

        PreparedStatement maxPs = mock(PreparedStatement.class);
        ResultSet maxRs = mock(ResultSet.class);
        when(maxRs.next()).thenReturn(true);
        when(maxRs.getString(1)).thenReturn(MAX_LSN);
        when(maxPs.executeQuery()).thenReturn(maxRs);
        when(sourceConn.prepareStatement(contains("fn_cdc_get_max_lsn"))).thenReturn(maxPs);

        PreparedStatement discoveryPs = mock(PreparedStatement.class);
        when(discoveryPs.executeQuery()).thenAnswer(inv -> {
            ResultSet rs = mock(ResultSet.class);
            when(rs.next()).thenReturn(true, false);
            when(rs.getString(1)).thenReturn("dbo");
            when(rs.getString(2)).thenReturn("t1");
            when(rs.getString(3)).thenReturn("dbo_t1");
            return rs;
        });
        when(sourceConn.prepareStatement(contains("cdc.change_tables"))).thenReturn(discoveryPs);

        // An idle window: the capture-instance scan returns no rows at all.
        PreparedStatement changesPs = mock(PreparedStatement.class);
        when(changesPs.executeQuery()).thenAnswer(inv -> {
            ResultSet rs = mock(ResultSet.class);
            ResultSetMetaData md = mock(ResultSetMetaData.class);
            when(md.getColumnCount()).thenReturn(3);
            when(md.getColumnName(1)).thenReturn("__$start_lsn");
            when(md.getColumnName(2)).thenReturn("__$operation");
            when(md.getColumnName(3)).thenReturn("id");
            when(rs.getMetaData()).thenReturn(md);
            when(rs.next()).thenReturn(false);
            return rs;
        });
        when(sourceConn.prepareStatement(contains("fn_cdc_get_all_changes_")))
                .thenReturn(changesPs);

        TableMeta meta = new TableMeta();
        meta.setName("t1");
        meta.setSchema("dbo");
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(java.sql.Types.INTEGER);
        id.setPrimaryKey(true);
        meta.setColumns(new ArrayList<>(List.of(id)));
        meta.setPrimaryKeys(new ArrayList<>(List.of("id")));
        com.qqmu.jync.service.metadata.MetadataReader reader =
                mock(com.qqmu.jync.service.metadata.MetadataReader.class);
        when(reader.readTable(any(), anyString(), anyString())).thenReturn(meta);
        DataSourceManager dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(any())).thenReturn(mock(Connection.class));

        ctx = mock(SyncContext.class);
        SyncConfig config = mock(SyncConfig.class);
        when(config.includesTable("t1")).thenReturn(true);
        when(config.targetTableName("t1")).thenReturn("t1");
        when(ctx.getConfig()).thenReturn(config);
        when(ctx.getSourceReader()).thenReturn(reader);
        when(ctx.getBatchSize()).thenReturn(100);
        when(ctx.getConnectionProvider()).thenReturn(mock(ConnectionProvider.class));

        Project project = new Project();
        project.setId(1L);
        project.setName("mssql-idle");
        positionStore = mock(CdcPositionStore.class);
        consumer = new SqlServerCdcConsumer(project,
                mock(SyncLockService.LockHandle.class), ctx,
                positionStore, mock(CdcBaselineService.class),
                mock(SyncTaskStore.class), mock(SyncStateWriter.class),
                dsm, new CdcRuntimeStats(), new SyncProperties());
    }

    @Test
    void anIdleWindowPersistsTheWatermarkWhileTheLeaseHolds() throws Exception {
        SqlServerCdcConsumer.DrainResult result = consumer.drain(sourceConn, FROM_LSN);

        assertThat(result.nextLsn).isEqualTo(MAX_LSN);
        verify(positionStore).advanceLsn(1L, MAX_LSN);
    }

    @Test
    void anIdleWindowAfterTheLeaseIsLostAdvancesNothing() throws Exception {
        doThrow(new LockLostException("lease reclaimed by another instance"))
                .when(ctx).requireLease();

        assertThatThrownBy(() -> consumer.drain(sourceConn, FROM_LSN))
                .isInstanceOf(LockLostException.class);
        verify(positionStore, never()).advanceLsn(any(), anyString());
    }
}
