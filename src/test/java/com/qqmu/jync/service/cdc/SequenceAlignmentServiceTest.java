package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncContextFactory;

@ExtendWith(MockitoExtension.class)
class SequenceAlignmentServiceTest {

    @Mock private ProjectRepository projectRepository;
    @Mock private DatabaseConfigRepository databaseConfigRepository;
    @Mock private SyncContextFactory contextFactory;
    @Mock private DataSourceManager dataSourceManager;
    @Mock private SyncStateWriter stateWriter;

    private SequenceAlignmentService service() {
        return new SequenceAlignmentService(projectRepository, databaseConfigRepository,
                contextFactory, dataSourceManager, stateWriter);
    }

    @Test
    void nonPostgresFamilyIsRefusedBeforeOpeningConnections() {
        Project project = new Project();
        project.setId(1L);
        project.setSourceDbId(2L);
        project.setTargetDbId(3L);
        DatabaseConfig source = new DatabaseConfig();
        source.setId(2L);
        source.setType(DatabaseType.MYSQL);
        DatabaseConfig target = new DatabaseConfig();
        target.setId(3L);
        target.setType(DatabaseType.POSTGRESQL);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(databaseConfigRepository.findById(2L)).thenReturn(Optional.of(source));
        when(databaseConfigRepository.findById(3L)).thenReturn(Optional.of(target));

        assertThatThrownBy(() -> service().alignProject(1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.sequenceAlign.unsupported");
        verifyNoInteractions(contextFactory, dataSourceManager, stateWriter);
    }

    @Test
    void nonJdbcTargetKindIsRefusedBeforeResolvingDatabaseConfigs() {
        Project project = new Project();
        project.setId(1L);
        project.setSourceDbId(2L);
        project.setTargetDbId(3L);
        project.setTargetKind(SyncTargetKind.KAFKA);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));

        assertThatThrownBy(() -> service().alignProject(1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.sequenceAlign.unsupported");
        verifyNoInteractions(databaseConfigRepository, contextFactory, dataSourceManager,
                stateWriter);
    }

    @Test
    void resetRequiresTheProjectToBeStoppedBeforeOpeningConnections() {
        Project project = new Project();
        project.setId(1L);
        project.setEnabled(true);
        project.setSourceDbId(2L);
        project.setTargetDbId(3L);
        DatabaseConfig source = new DatabaseConfig();
        source.setId(2L);
        source.setType(DatabaseType.POSTGRESQL);
        DatabaseConfig target = new DatabaseConfig();
        target.setId(3L);
        target.setType(DatabaseType.POSTGRESQL);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(databaseConfigRepository.findById(2L)).thenReturn(Optional.of(source));
        when(databaseConfigRepository.findById(3L)).thenReturn(Optional.of(target));

        assertThatThrownBy(() -> service().resetProject(1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.sequenceAlign.resetRequiresStopped");
        verifyNoInteractions(contextFactory, dataSourceManager, stateWriter);
    }

    @Test
    void resetRefusesWhenAnotherSyncLeaseIsHeldEvenIfTheProjectLooksStopped() {
        Project project = new Project();
        project.setId(1L);
        project.setEnabled(false);
        project.setSourceDbId(2L);
        project.setTargetDbId(3L);
        DatabaseConfig source = new DatabaseConfig();
        source.setId(2L);
        source.setType(DatabaseType.POSTGRESQL);
        DatabaseConfig target = new DatabaseConfig();
        target.setId(3L);
        target.setType(DatabaseType.POSTGRESQL);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(databaseConfigRepository.findById(2L)).thenReturn(Optional.of(source));
        when(databaseConfigRepository.findById(3L)).thenReturn(Optional.of(target));
        com.qqmu.jync.service.task.SyncLockService lock =
                org.mockito.Mockito.mock(com.qqmu.jync.service.task.SyncLockService.class);
        when(lock.tryAcquire(1L)).thenReturn(null);
        SequenceAlignmentService svc = service();
        org.springframework.test.util.ReflectionTestUtils.setField(svc, "syncLock", lock);

        assertThatThrownBy(() -> svc.resetProject(1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.sequenceAlign.resetRequiresStopped");
        verifyNoInteractions(contextFactory, dataSourceManager, stateWriter);
    }
}
