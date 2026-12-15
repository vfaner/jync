package com.qqmu.jync.service;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.connection.ConnectionTestService;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.task.SyncTaskStore;
import com.qqmu.jync.util.CryptoUtil;

@ExtendWith(MockitoExtension.class)
class DatabaseConfigServiceEtlUsageTest {

    @Mock private DatabaseConfigRepository repository;
    @Mock private ProjectRepository projectRepository;
    @Mock private SyncTaskStore taskStore;
    @Mock private DataSourceManager dataSourceManager;
    @Mock private ConnectionTestService connectionTestService;
    @Mock private CryptoUtil cryptoUtil;
    @Mock private AdminAuditService auditService;
    @Mock private com.qqmu.jync.repository.DbMetricSampleRepository metricSamples;
    @Mock private EtlTaskRepository etlTasks;
    @Mock private EtlBatchRepository etlBatches;
    @Mock private EtlWorkflowNodeRepository workflowNodes;
    @Mock private EtlWorkflowRepository workflows;

    private DatabaseConfigService service;

    @BeforeEach
    void setUp() {
        lenient().when(taskStore.find(any())).thenReturn(Optional.empty());
        service = new DatabaseConfigService(repository, projectRepository, taskStore,
                dataSourceManager, connectionTestService, cryptoUtil, auditService, metricSamples);
        ReflectionTestUtils.setField(service, "etlTaskRepository", etlTasks);
        ReflectionTestUtils.setField(service, "etlBatchRepository", etlBatches);
        ReflectionTestUtils.setField(service, "etlWorkflowNodeRepository", workflowNodes);
        ReflectionTestUtils.setField(service, "etlWorkflowRepository", workflows);
    }

    @Test
    void deleteIsRefusedWhenEtlTaskOrBatchStillUsesTheConnection() {
        DatabaseConfig connection = connection(5L, ConnectionRole.SOURCE);
        when(repository.findById(5L)).thenReturn(Optional.of(connection));
        when(projectRepository.findBySourceDbIdOrTargetDbId(5L, 5L)).thenReturn(List.of());
        EtlTask task = new EtlTask();
        task.setId(9L);
        task.setName("orders-etl");
        EtlBatch batch = new EtlBatch();
        batch.setId(3L);
        batch.setName("night-batch");
        when(etlTasks.findUsingConnection(5L, EtlTargetKind.KAFKA)).thenReturn(List.of(task));
        when(etlBatches.findUsingConnection(5L, EtlTargetKind.KAFKA)).thenReturn(List.of(batch));

        assertThatThrownBy(() -> service.delete(5L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("error.connection.etl.in.use:")
                .hasMessageContaining("orders-etl")
                .hasMessageContaining("night-batch");
        verify(repository, never()).deleteById(5L);
    }

    @Test
    void roleChangeIsRefusedWhenEtlTaskUsesTheConnection() {
        DatabaseConfig existing = connection(5L, ConnectionRole.SOURCE);
        DatabaseConfig incoming = connection(5L, ConnectionRole.TARGET);
        when(repository.findById(5L)).thenReturn(Optional.of(existing));
        when(projectRepository.findBySourceDbIdOrTargetDbId(5L, 5L)).thenReturn(List.of());
        EtlTask task = new EtlTask();
        task.setId(9L);
        task.setName("orders-etl");
        when(etlTasks.findUsingConnection(5L, EtlTargetKind.KAFKA)).thenReturn(List.of(task));

        assertThatThrownBy(() -> service.save(incoming, null, null, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("error.connection.role.etl.in.use:")
                .hasMessageContaining("orders-etl");
        verify(repository, never()).save(any());
    }

    private static DatabaseConfig connection(Long id, ConnectionRole role) {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(id);
        config.setName("conn-x");
        config.setType(DatabaseType.MYSQL);
        config.setRole(role);
        config.setHost("db.example.com");
        return config;
    }
}
