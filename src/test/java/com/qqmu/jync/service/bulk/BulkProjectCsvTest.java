package com.qqmu.jync.service.bulk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.kafka.KafkaTargetService;
import com.qqmu.jync.service.task.SyncContextFactory;

class BulkProjectCsvTest {

    @Test
    void createsAStoppedProjectFromARowAndResolvesEndpointsByName() throws Exception {
        ProjectService projects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        KafkaTargetService kafka = mock(KafkaTargetService.class);
        SyncContextFactory contextFactory = mock(SyncContextFactory.class);
        when(connections.findByName("src")).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findByName("dst")).thenReturn(Optional.of(config(2L, "dst")));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projects.save(any(), any())).thenAnswer(invocation -> {
            Project project = invocation.getArgument(0);
            project.setId(7L);
            return project;
        });
        BulkProjectCsvService service =
                new BulkProjectCsvService(projects, connections, kafka, contextFactory);

        String csv = BulkProjectCsvService.HEADER + "\n"
                + "nightly,,JDBC,src,,,,,,JDBC,dst,,,POLLING,orders;users,,0 0 2 * * ?,false\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
        ArgumentCaptor<Project> saved = ArgumentCaptor.forClass(Project.class);
        verify(projects).save(saved.capture(), any());
        assertThat(saved.getValue().getName()).isEqualTo("nightly");
        assertThat(saved.getValue().getSourceKindOrDefault()).isEqualTo(SyncSourceKind.JDBC);
        assertThat(saved.getValue().getSourceDbId()).isEqualTo(1L);
        assertThat(saved.getValue().getTargetKindOrDefault()).isEqualTo(SyncTargetKind.JDBC);
        assertThat(saved.getValue().getTargetDbId()).isEqualTo(2L);
        verify(projects, never()).start(any(), any());

        ArgumentCaptor<SyncConfig> config = ArgumentCaptor.forClass(SyncConfig.class);
        verify(contextFactory).serializeConfig(config.capture());
        assertThat(config.getValue().getCaptureStrategy())
                .isEqualTo(CaptureStrategy.POLLING);
        assertThat(config.getValue().getTables()).containsExactly("orders", "users");
        assertThat(config.getValue().getCronExpression()).isEqualTo("0 0 2 * * ?");
    }

    @Test
    void anEnabledRowIsStartedAfterSaving() throws Exception {
        ProjectService projects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        KafkaTargetService kafka = mock(KafkaTargetService.class);
        SyncContextFactory contextFactory = mock(SyncContextFactory.class);
        when(connections.findByName(any())).thenAnswer(invocation ->
                Optional.of(config(3L, invocation.getArgument(0))));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projects.save(any(), any())).thenAnswer(invocation -> {
            Project project = invocation.getArgument(0);
            project.setId(8L);
            return project;
        });
        BulkProjectCsvService service =
                new BulkProjectCsvService(projects, connections, kafka, contextFactory);

        String csv = BulkProjectCsvService.HEADER + "\n"
                + "live,,JDBC,src,,,,,,JDBC,dst,,,,,,,true\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
        verify(projects).start(eq(8L), any());
    }

    @Test
    void aMissingSourceConnectionBecomesARowErrorNotAFailure() throws Exception {
        ProjectService projects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        KafkaTargetService kafka = mock(KafkaTargetService.class);
        SyncContextFactory contextFactory = mock(SyncContextFactory.class);
        when(connections.findByName(any())).thenReturn(Optional.empty());
        BulkProjectCsvService service =
                new BulkProjectCsvService(projects, connections, kafka, contextFactory);

        String csv = BulkProjectCsvService.HEADER + "\n"
                + "broken,,JDBC,nowhere,,,,,,JDBC,dst,,,,,,,\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isZero();
        assertThat(result.errors()).singleElement()
                .satisfies(error -> assertThat(error.message())
                        .isEqualTo("error.csv.connection.missing"));
        verify(projects, never()).save(any(), any());
    }

    @Test
    void aChineseTemplateImportsThroughTheSameColumnNames() throws Exception {
        ProjectService projects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        KafkaTargetService kafka = mock(KafkaTargetService.class);
        SyncContextFactory contextFactory = mock(SyncContextFactory.class);
        when(connections.findByName("src")).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findByName("dst")).thenReturn(Optional.of(config(2L, "dst")));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projects.save(any(), any())).thenAnswer(invocation -> invocation.getArgument(0));
        BulkProjectCsvService service =
                new BulkProjectCsvService(projects, connections, kafka, contextFactory);

        String csv = BulkProjectCsvService.header(java.util.Locale.CHINA) + "\n"
                + "夜跑,,JDBC,src,,,,,,JDBC,dst,,,,POLLING,,,0 0 2 * * ?,false\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
        ArgumentCaptor<Project> saved = ArgumentCaptor.forClass(Project.class);
        verify(projects).save(saved.capture(), any());
        assertThat(saved.getValue().getName()).isEqualTo("夜跑");
        assertThat(saved.getValue().getSourceKindOrDefault()).isEqualTo(SyncSourceKind.JDBC);
    }

    private static ByteArrayInputStream input(String csv) {
        return new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8));
    }

    private static DatabaseConfig config(Long id, String name) {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(id);
        config.setName(name);
        return config;
    }
}
