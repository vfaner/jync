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
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.KafkaTarget;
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
                + "夜跑,,JDBC,src,,,,,,JDBC,dst,,,POLLING,,,0 0 2 * * ?,false\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
        ArgumentCaptor<Project> saved = ArgumentCaptor.forClass(Project.class);
        verify(projects).save(saved.capture(), any());
        assertThat(saved.getValue().getName()).isEqualTo("夜跑");
        assertThat(saved.getValue().getSourceKindOrDefault()).isEqualTo(SyncSourceKind.JDBC);
    }

    /** 「CDC」别名按源库解析成它唯一的日志引擎：MySQL→binlog、Oracle→LogMiner。 */
    @Test
    void theCdcAliasResolvesToTheSourcesOwnLogEngine() throws Exception {
        DatabaseConfig mysql = config(1L, "my-src");
        mysql.setType(com.qqmu.jync.model.DatabaseType.MYSQL);
        DatabaseConfig oracle = config(3L, "ora-src");
        oracle.setType(com.qqmu.jync.model.DatabaseType.ORACLE);
        ProjectService projects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        KafkaTargetService kafka = mock(KafkaTargetService.class);
        SyncContextFactory contextFactory = mock(SyncContextFactory.class);
        when(connections.findByName("my-src")).thenReturn(Optional.of(mysql));
        when(connections.findByName("ora-src")).thenReturn(Optional.of(oracle));
        when(connections.findByName("dst")).thenReturn(Optional.of(config(2L, "dst")));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projects.save(any(), any())).thenAnswer(invocation -> invocation.getArgument(0));
        BulkProjectCsvService service =
                new BulkProjectCsvService(projects, connections, kafka, contextFactory);

        String header = BulkProjectCsvService.header(java.util.Locale.CHINA);
        String csv = header + "\n"
                + "a,,JDBC,my-src,,,,,,JDBC,dst,,,CDC（按源库自动）,,,0 0 2 * * ?,false\n"
                + "b,,JDBC,ora-src,,,,,,JDBC,dst,,,CDC,,,0 0 2 * * ?,false\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.errors()).isEmpty();
        assertThat(result.created()).isEqualTo(2);
        org.mockito.ArgumentCaptor<com.qqmu.jync.dto.SyncConfig> configs =
                org.mockito.ArgumentCaptor.forClass(com.qqmu.jync.dto.SyncConfig.class);
        verify(contextFactory, org.mockito.Mockito.times(2)).serializeConfig(configs.capture());
        assertThat(configs.getAllValues().get(0).getCaptureStrategy())
                .isEqualTo(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        assertThat(configs.getAllValues().get(1).getCaptureStrategy())
                .isEqualTo(com.qqmu.jync.model.CaptureStrategy.LOGMINER_CDC);
    }

    /** 没有日志引擎的源写「CDC」：只坏这一行，错误键点名改用轮询/全量比对。 */
    @Test
    void theCdcAliasOnASourceWithoutLogCdcFailsThatRowOnly() throws Exception {
        DatabaseConfig es = config(1L, "es-src");
        es.setType(com.qqmu.jync.model.DatabaseType.ELASTICSEARCH);
        ProjectService projects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        KafkaTargetService kafka = mock(KafkaTargetService.class);
        SyncContextFactory contextFactory = mock(SyncContextFactory.class);
        when(connections.findByName("es-src")).thenReturn(Optional.of(es));
        when(connections.findByName("dst")).thenReturn(Optional.of(config(2L, "dst")));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        BulkProjectCsvService service =
                new BulkProjectCsvService(projects, connections, kafka, contextFactory);

        String csv = BulkProjectCsvService.header(java.util.Locale.CHINA) + "\n"
                + "a,,JDBC,es-src,,,,,,JDBC,dst,,,CDC,,,0 0 2 * * ?,false\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isZero();
        assertThat(result.errors()).hasSize(1);
        assertThat(result.errors().get(0).message()).contains("error.project.strategy.noCdc");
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

    @Test
    void theXlsxTemplateCarriesDropdownsAndImportsBackWithChineseValues() throws Exception {
        byte[] xlsx = BulkProjectCsvService.templateXlsx(Locale.SIMPLIFIED_CHINESE);
        String sheet = null;
        try (java.util.zip.ZipInputStream zip =
                     new java.util.zip.ZipInputStream(new ByteArrayInputStream(xlsx))) {
            java.util.zip.ZipEntry entry;
            while ((entry = zip.getNextEntry()) != null) {
                if (entry.getName().equals("xl/worksheets/sheet1.xml")) {
                    sheet = new String(zip.readAllBytes(), StandardCharsets.UTF_8);
                }
            }
        }
        assertThat(sheet).isNotNull()
                .contains("<dataValidation type=\"list\"")
                .contains("轮询,全量比对")
                .contains("TRUE,FALSE");

        List<List<String>> records = new ArrayList<>(
                XlsxIO.read(new ByteArrayInputStream(xlsx)));
        records.set(1, List.of("nightly", "", "JDBC", "src", "", "", "", "", "",
                "JDBC", "dst", "", "", "轮询", "orders;users", "", "0 0 2 * * ?", "是"));
        byte[] edited = XlsxIO.workbook(records.get(0), records.subList(1, 2), Map.of());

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

        BulkImportResult result =
                service.importCsv(new ByteArrayInputStream(edited), AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
        ArgumentCaptor<SyncConfig> config = ArgumentCaptor.forClass(SyncConfig.class);
        verify(contextFactory).serializeConfig(config.capture());
        assertThat(config.getValue().getCaptureStrategy())
                .isEqualTo(CaptureStrategy.POLLING);
        // 「是」 in the enabled column starts the project, same as TRUE.
        verify(projects).start(any(), any());
    }

    /** The dropdown ranges and every cell ref go through this; Z/AA is the classic trap. */
    @Test
    void columnLettersCoverTheSingleAndDoubleLetterBoundary() {
        assertThat(XlsxIO.columnLetter(0)).isEqualTo("A");
        assertThat(XlsxIO.columnLetter(17)).isEqualTo("R");
        assertThat(XlsxIO.columnLetter(25)).isEqualTo("Z");
        assertThat(XlsxIO.columnLetter(26)).isEqualTo("AA");
        assertThat(XlsxIO.columnLetter(702)).isEqualTo("AAA");
    }

    @Test
    void anExistingProjectExportsAsOneReimportableRow() throws Exception {
        Project project = new Project();
        project.setName("nightly");
        project.setSourceKind(SyncSourceKind.JDBC);
        project.setSourceDbId(1L);
        project.setTargetKind(SyncTargetKind.JDBC);
        project.setTargetDbId(2L);
        project.setEnabled(true);
        project.setSyncConfig("{\"captureStrategy\":\"BINLOG_CDC\","
                + "\"tables\":[\"orders\",\"users\"],\"cronExpression\":\"0 0 2 * * ?\"}");

        ProjectService projects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        KafkaTargetService kafka = mock(KafkaTargetService.class);
        SyncContextFactory contextFactory = mock(SyncContextFactory.class);
        when(connections.findById(1L)).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findById(2L)).thenReturn(Optional.of(config(2L, "dst")));
        when(connections.findByName("src")).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findByName("dst")).thenReturn(Optional.of(config(2L, "dst")));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projects.save(any(), any())).thenAnswer(invocation -> {
            Project saved = invocation.getArgument(0);
            saved.setId(9L);
            return saved;
        });
        BulkProjectCsvService service =
                new BulkProjectCsvService(projects, connections, kafka, contextFactory);

        String csv = service.exportCsv(project, Locale.SIMPLIFIED_CHINESE);

        assertThat(csv).startsWith("名称,描述,源类型,")
                .contains("nightly,,JDBC,src,,")
                .contains("Binlog CDC")
                .contains("orders;users")
                .endsWith("TRUE\r\n");

        // The exported row is a valid import row: same columns, same names.
        BulkImportResult result = service.importCsv(
                new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)),
                AccessGuard.system());
        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
    }

    /**
     * Formula-injection guard round-trip: a name starting with '=' exports with the
     * spreadsheet's leading apostrophe (so Excel does not evaluate it) and the importer
     * strips exactly that shape back, keeping the export → edit → import loop faithful.
     */
    @Test
    void aFormulaLikeNameIsGuardedOnExportAndRestoredOnImport() throws Exception {
        ProjectService projects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        SyncContextFactory contextFactory = mock(SyncContextFactory.class);
        when(connections.findByName("src")).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findByName("dst")).thenReturn(Optional.of(config(2L, "dst")));
        when(connections.findById(1L)).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findById(2L)).thenReturn(Optional.of(config(2L, "dst")));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projects.save(any(), any())).thenAnswer(invocation -> {
            Project saved = invocation.getArgument(0);
            saved.setId(9L);
            return saved;
        });
        BulkProjectCsvService service = new BulkProjectCsvService(
                projects, connections, mock(KafkaTargetService.class), contextFactory);

        Project project = new Project();
        project.setName("=SUM(1,1)");
        project.setSourceKind(SyncSourceKind.JDBC);
        project.setSourceDbId(1L);
        project.setTargetKind(SyncTargetKind.JDBC);
        project.setTargetDbId(2L);
        project.setSyncConfig("{\"tables\":[\"orders\"],\"captureStrategy\":\"POLLING\"}");
        String csv = service.exportCsv(project, Locale.ENGLISH);
        assertThat(csv).contains("'=SUM(1,1)");

        org.mockito.ArgumentCaptor<Project> saved =
                org.mockito.ArgumentCaptor.forClass(Project.class);
        BulkImportResult result = service.importCsv(
                new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)),
                AccessGuard.system());
        assertThat(result.errors()).isEmpty();
        org.mockito.Mockito.verify(projects).save(saved.capture(), any());
        assertThat(saved.getValue().getName()).isEqualTo("=SUM(1,1)");
    }

    /** A CSV whose first project name starts with "PK" is not a zip archive. */
    @Test
    void aCsvWhoseFirstNameStartsWithPkStillImportsAsCsv() throws Exception {
        ProjectService projects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        SyncContextFactory contextFactory = mock(SyncContextFactory.class);
        when(connections.findByName("src")).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findByName("dst")).thenReturn(Optional.of(config(2L, "dst")));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projects.save(any(), any())).thenAnswer(invocation -> invocation.getArgument(0));
        BulkProjectCsvService service = new BulkProjectCsvService(
                projects, connections, mock(KafkaTargetService.class), contextFactory);

        String csv = BulkProjectCsvService.HEADER + "\n"
                + "PK-sync,,JDBC,src,,,,,,JDBC,dst,,,POLLING,orders,,,false\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
    }

    @Test
    void aDescriptionWithCommasAndQuotesSurvivesTheExportImportRoundTrip() throws Exception {
        Project project = exportedProject();
        project.setDescription("nightly, \"quoted\" copy");
        BulkProjectCsvService service = exportService();

        String csv = service.exportCsv(project, Locale.SIMPLIFIED_CHINESE);
        BulkImportResult result = service.importCsv(
                new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)),
                AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
        ArgumentCaptor<Project> saved = ArgumentCaptor.forClass(Project.class);
        verify(exportProjects).save(saved.capture(), any());
        assertThat(saved.getValue().getDescription()).isEqualTo("nightly, \"quoted\" copy");
    }

    @Test
    void aCorruptSyncConfigExportsAnEmptyTableListInsteadOfThrowing() throws Exception {
        Project project = exportedProject();
        project.setSyncConfig("{not json at all");

        String csv = exportService().exportCsv(project, Locale.SIMPLIFIED_CHINESE);

        assertThat(csv.split("\\r\\n")[1].split(",", -1)).hasSize(18);
    }

    @Test
    void aMessageQueueProjectExportsItsBrokerReferencesByName() throws Exception {
        Project project = exportedProject();
        project.setSourceKind(SyncSourceKind.KAFKA);
        project.setSourceDbId(null);
        project.setSourceKafkaId(5L);
        project.setTargetKind(SyncTargetKind.KAFKA);
        project.setTargetDbId(null);
        project.setTargetKafkaId(6L);
        KafkaTargetService kafka = mock(KafkaTargetService.class);
        when(kafka.find(5L)).thenReturn(Optional.of(target(5L, "events-in")));
        when(kafka.find(6L)).thenReturn(Optional.of(target(6L, "events-out")));
        BulkProjectCsvService service = new BulkProjectCsvService(
                mock(ProjectService.class), mock(DatabaseConfigService.class), kafka,
                mock(SyncContextFactory.class));

        String csv = service.exportCsv(project, Locale.SIMPLIFIED_CHINESE);

        assertThat(csv).contains("KAFKA,,events-in,")
                .contains("KAFKA,,,events-out,");
    }

    private static Project exportedProject() {
        Project project = new Project();
        project.setName("nightly");
        project.setSourceKind(SyncSourceKind.JDBC);
        project.setSourceDbId(1L);
        project.setTargetKind(SyncTargetKind.JDBC);
        project.setTargetDbId(2L);
        project.setEnabled(false);
        project.setSyncConfig("{\"captureStrategy\":\"POLLING\",\"tables\":[\"orders\"]}");
        return project;
    }

    private static KafkaTarget target(Long id, String name) {
        KafkaTarget target = new KafkaTarget();
        target.setId(id);
        target.setName(name);
        return target;
    }

    /**
     * Wired so exportCsv resolves both endpoint names and a re-import can save again; the
     * projects mock stays reachable for the round-trip assertion.
     */
    private ProjectService exportProjects;
    private SyncContextFactory exportContextFactory;

    private BulkProjectCsvService exportService() {
        exportProjects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        when(connections.findById(1L)).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findById(2L)).thenReturn(Optional.of(config(2L, "dst")));
        when(connections.findByName("src")).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findByName("dst")).thenReturn(Optional.of(config(2L, "dst")));
        when(exportProjects.save(any(), any()))
                .thenAnswer(invocation -> invocation.getArgument(0));
        exportContextFactory = mock(SyncContextFactory.class);
        when(exportContextFactory.serializeConfig(any())).thenReturn("{}");
        return new BulkProjectCsvService(exportProjects, connections,
                mock(KafkaTargetService.class), exportContextFactory);
    }


    @Test
    void exportedTableListsAreSortedRegardlessOfStorageOrder() throws Exception {
        Project project = exportedProject();
        project.setSyncConfig("{\"tables\":[\"zeta\",\"alpha\"]}");

        String csv = exportService().exportCsv(project, Locale.SIMPLIFIED_CHINESE);

        assertThat(csv).contains("alpha;zeta");
    }

    @Test
    void aCronWithCommasAndAMultilineDescriptionSurviveTheRoundTrip() throws Exception {
        Project project = exportedProject();
        project.setDescription("line one\nline two");
        project.setSyncConfig("{\"captureStrategy\":\"POLLING\",\"tables\":[\"orders\"],"
                + "\"cronExpression\":\"0 0 2,14 * * ?\"}");
        BulkProjectCsvService service = exportService();

        String csv = service.exportCsv(project, Locale.ENGLISH);
        BulkImportResult result = service.importCsv(
                new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)),
                AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        assertThat(result.errors()).isEmpty();
        ArgumentCaptor<Project> saved = ArgumentCaptor.forClass(Project.class);
        verify(exportProjects).save(saved.capture(), any());
        assertThat(saved.getValue().getDescription()).isEqualTo("line one\nline two");
        ArgumentCaptor<SyncConfig> config = ArgumentCaptor.forClass(SyncConfig.class);
        verify(contextFactoryOfExport()).serializeConfig(config.capture());
        assertThat(config.getValue().getCronExpression()).isEqualTo("0 0 2,14 * * ?");
    }

    @Test
    void anUnrecognizedStrategyValueFailsWithTheInvalidKeyRowError() throws Exception {
        ProjectService projects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        when(connections.findByName("src")).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findByName("dst")).thenReturn(Optional.of(config(2L, "dst")));
        BulkProjectCsvService service = new BulkProjectCsvService(projects, connections,
                mock(KafkaTargetService.class), mock(SyncContextFactory.class));

        String csv = BulkProjectCsvService.HEADER + "\n"
                + "nightly,,JDBC,src,,,,,,JDBC,dst,,,TELEPATHY,orders,,,false\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isZero();
        assertThat(result.errors()).singleElement()
                .satisfies(error -> assertThat(error.message())
                        .isEqualTo("error.csv.captureStrategy.invalid"));
    }

    @Test
    void theEnabledColumnAcceptsTheChineseAlias() throws Exception {
        ProjectService projects = mock(ProjectService.class);
        DatabaseConfigService connections = mock(DatabaseConfigService.class);
        SyncContextFactory contextFactory = mock(SyncContextFactory.class);
        when(connections.findByName("src")).thenReturn(Optional.of(config(1L, "src")));
        when(connections.findByName("dst")).thenReturn(Optional.of(config(2L, "dst")));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projects.save(any(), any())).thenAnswer(invocation -> {
            Project saved = invocation.getArgument(0);
            saved.setId(11L);
            return saved;
        });
        BulkProjectCsvService service = new BulkProjectCsvService(
                projects, connections, mock(KafkaTargetService.class), contextFactory);

        String csv = BulkProjectCsvService.HEADER + "\n"
                + "nightly,,JDBC,src,,,,,,JDBC,dst,,,POLLING,orders,,,启用\n";
        BulkImportResult result = service.importCsv(input(csv), AccessGuard.system());

        assertThat(result.created()).isEqualTo(1);
        verify(projects).start(eq(11L), any());
    }

    @Test
    void aNullSyncConfigExportsAnEmptyTableListWithoutThrowing() throws Exception {
        Project project = exportedProject();
        project.setSyncConfig(null);

        String csv = exportService().exportCsv(project, Locale.ENGLISH);

        assertThat(csv.split("\\r\\n")[1].split(",", -1)).hasSize(18);
    }

    @Test
    void aDeletedKafkaSourceExportsAVisibleMarkerInsteadOfABlankCell() throws Exception {
        Project project = exportedProject();
        project.setSourceKind(SyncSourceKind.KAFKA);
        project.setSourceDbId(null);
        project.setSourceKafkaId(5L);
        KafkaTargetService kafka = mock(KafkaTargetService.class);
        when(kafka.find(5L)).thenReturn(Optional.empty());
        BulkProjectCsvService service = new BulkProjectCsvService(
                mock(ProjectService.class), mock(DatabaseConfigService.class), kafka,
                mock(SyncContextFactory.class));

        String csv = service.exportCsv(project, Locale.ENGLISH);

        assertThat(csv).contains("#deleted-mq-target:5");
    }

    private SyncContextFactory contextFactoryOfExport() {
        return exportContextFactory;
    }
}
