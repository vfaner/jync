package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.function.Predicate;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.monitor.ChangeDetector;
import com.qqmu.jync.service.monitor.CursorStrategyResolver;

/** Polling auto-sync only offers keyed base tables; metadata errors stay retryable. */
class SyncEngineAutoSyncEligibilityTest {

    @Test
    void pollingAutoSyncRequiresAPrimaryKeyAndLeavesMetadataErrorsRetryable() throws Exception {
        AutoSyncService autoSync = mock(AutoSyncService.class);
        MetadataReader reader = mock(MetadataReader.class);
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        SyncEngine engine = new SyncEngine(dataSourceManager, mock(ChangeDetector.class),
                mock(CursorStrategyResolver.class), mock(StructureSyncService.class),
                mock(DataSyncService.class), mock(SyncStateWriter.class),
                new SyncProperties(), mock(ContentAuditService.class), autoSync);

        Project project = new Project();
        project.setId(9L);
        project.setName("auto-sync");
        SyncConfig config = new SyncConfig();
        config.setAutoSyncNewTables(true);
        config.setObjectSelectionExplicit(true);
        config.setTables(new java.util.LinkedHashSet<>(List.of("KEEP")));
        config.setSyncStructure(false);
        config.setSyncData(false);
        config.setSyncViews(false);
        config.setSyncProcedures(false);
        Connection sourceConn = mock(Connection.class);
        DatabaseConfig sourceCfg = new DatabaseConfig();
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(config)
                .sourceConfig(sourceCfg)
                .targetConfig(new DatabaseConfig())
                .sourceSchema("APP")
                .sourceReader(reader)
                .targetReader(mock(MetadataReader.class))
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new GenericSqlDialect())
                .batchSize(50)
                .build();

        when(reader.listTableNames(sourceConn, "APP"))
                .thenReturn(List.of("KEEP", "ORDERS", "LOGS", "BROKEN"));
        TableMeta keyed = new TableMeta();
        keyed.setName("ORDERS");
        keyed.setPrimaryKeys(List.of("ID"));
        TableMeta keyless = new TableMeta();
        keyless.setName("LOGS");
        when(reader.readTable(sourceConn, "APP", "ORDERS")).thenReturn(keyed);
        when(reader.readTable(sourceConn, "APP", "LOGS")).thenReturn(keyless);
        when(reader.readTable(sourceConn, "APP", "BROKEN"))
                .thenThrow(new SQLException("dictionary unavailable"));
        when(reader.readAllForData(any(), any(), any(), any(), any(), anyBoolean(), anyBoolean()))
                .thenReturn(new DatabaseMeta());
        when(autoSync.reconcile(any(), any(), any(), any())).thenReturn(List.of());

        engine.readSourceMetadata(sourceConn, ctx);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Predicate<String>> filter = ArgumentCaptor.forClass(Predicate.class);
        verify(autoSync).reconcile(any(), any(), any(), filter.capture());
        assertThat(filter.getValue().test("ORDERS")).isTrue();
        assertThat(filter.getValue().test("LOGS")).isFalse();
        assertThatThrownBy(() -> filter.getValue().test("BROKEN"))
                .isInstanceOf(IllegalStateException.class);
    }
}
