package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.ProjectRepository;

import tools.jackson.databind.ObjectMapper;

/**
 * Auto-sync must only add tables that appeared after the switch was enabled, and must keep
 * the snapshot/selection persistent so a restart does not sweep in old unselected tables.
 */
class AutoSyncServiceTest {

    private ProjectRepository projects;
    private ObjectMapper mapper;
    private SyncStateWriter stateWriter;
    private AutoSyncService service;
    private Project project;
    private SyncConfig config;

    @BeforeEach
    void setUp() {
        projects = mock(ProjectRepository.class);
        mapper = mock(ObjectMapper.class);
        stateWriter = mock(SyncStateWriter.class);
        when(mapper.writeValueAsString(any())).thenReturn("{}");
        service = new AutoSyncService(projects, mapper, stateWriter);

        project = new Project();
        project.setId(1L);
        project.setName("proj");

        config = new SyncConfig();
        config.setObjectSelectionExplicit(true);
        config.setTables(new LinkedHashSet<>(List.of("KEEP")));
        config.setAutoSyncNewTables(true);
    }

    @Test
    void theFirstCycleSnapshotsExistingTablesWithoutAddingAny() {
        List<String> added = service.reconcile(project, config,
                List.of("KEEP", "OLD_UNSELECTED"));

        assertThat(added).isEmpty();
        assertThat(config.getAutoSyncKnownTables()).containsExactly("KEEP", "OLD_UNSELECTED");
        assertThat(config.getTables()).containsExactly("KEEP");
        verify(projects).save(project);
        verify(stateWriter, never()).recordLog(anyLong(), any(), anyString(), any(),
                anyString(), any(Boolean.class), anyLong());
    }

    @Test
    void tablesAppearingAfterTheSnapshotAreAddedAndLogged() {
        service.reconcile(project, config, List.of("KEEP", "OLD_UNSELECTED"));

        List<String> added = service.reconcile(project, config,
                List.of("KEEP", "OLD_UNSELECTED", "NEW_TABLE"));

        assertThat(added).containsExactly("NEW_TABLE");
        assertThat(config.getTables()).containsExactlyInAnyOrder("KEEP", "NEW_TABLE");
        assertThat(config.getAutoSyncKnownTables()).contains("NEW_TABLE");
        verify(stateWriter).recordLog(eqId(), any(), anyString(), any(ChangeType.class),
                anyString(), any(Boolean.class), anyLong());
    }

    @Test
    void matchingIsCaseInsensitiveAndKnownTablesAreNotAddedTwice() {
        config.setAutoSyncKnownTables(new ArrayList<>(List.of("NEW_TABLE")));
        service.reconcile(project, config, List.of("KEEP", "NEW_TABLE"));

        assertThat(service.reconcile(project, config,
                List.of("KEEP", "new_table", "New_Table"))).isEmpty();
    }

    @Test
    void aSingleCycleNeverAddsMoreThanTheSafetyCap() {
        config.setAutoSyncKnownTables(new ArrayList<>());
        List<String> source = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            source.add("T" + i);
        }

        List<String> added = service.reconcile(project, config, source);

        assertThat(added).hasSize(AutoSyncService.MAX_PER_CYCLE);
        // The pre-existing selection (KEEP) stays; only the additions are capped.
        assertThat(config.getTables()).hasSize(AutoSyncService.MAX_PER_CYCLE + 1);
    }

    @Test
    void legacySyncEverythingProjectsNeedNoAutoSync() {
        SyncConfig all = new SyncConfig();
        all.setAutoSyncNewTables(true);
        all.setObjectSelectionExplicit(false);

        assertThat(service.reconcile(project, all, List.of("A", "B"))).isEmpty();
        verify(projects, never()).save(any());
    }

    @Test
    void theEligibilityPredicateCanRejectKeylessTables() {
        config.setAutoSyncKnownTables(new ArrayList<>(List.of("KEEP")));

        List<String> added = service.reconcile(project, config,
                List.of("KEEP", "NO_PK", "WITH_PK"),
                table -> !table.equals("NO_PK"));

        assertThat(added).containsExactly("WITH_PK");
        assertThat(config.getTables()).doesNotContain("NO_PK");
        assertThat(config.getAutoSyncIgnoredTables()).containsExactly("NO_PK");
        verify(stateWriter).recordLog(eqId(), any(), anyString(), any(ChangeType.class),
                org.mockito.ArgumentMatchers.contains("skipped 1 new table"), anyBoolean(),
                anyLong());
    }

    @Test
    void aRejectedTableIsCheckedAndReportedOnlyOnce() {
        config.setAutoSyncKnownTables(new ArrayList<>(List.of("KEEP")));
        java.util.concurrent.atomic.AtomicInteger checks =
                new java.util.concurrent.atomic.AtomicInteger();

        service.reconcile(project, config, List.of("KEEP", "NO_PK"),
                table -> checks.incrementAndGet() > 0 && !table.equals("NO_PK"));
        List<String> second = service.reconcile(project, config, List.of("KEEP", "NO_PK"),
                table -> checks.incrementAndGet() > 0 && !table.equals("NO_PK"));

        assertThat(second).isEmpty();
        assertThat(checks.get()).isEqualTo(1);
        verify(stateWriter).recordLog(eqId(), any(), anyString(), any(ChangeType.class),
                org.mockito.ArgumentMatchers.contains("skipped 1 new table"), anyBoolean(),
                anyLong());
    }

    @Test
    void aFailedEligibilityCheckIsRetriedInsteadOfBeingIgnored() {
        config.setAutoSyncKnownTables(new ArrayList<>(List.of("KEEP")));

        List<String> first = service.reconcile(project, config, List.of("KEEP", "NEW"),
                table -> {
                    throw new IllegalStateException("metadata unavailable");
                });

        assertThat(first).isEmpty();
        assertThat(config.getAutoSyncIgnoredTables()).isEmpty();
        verify(stateWriter, never()).recordLog(anyLong(), any(), anyString(), any(),
                anyString(), any(Boolean.class), anyLong());

        List<String> second = service.reconcile(project, config, List.of("KEEP", "NEW"),
                table -> true);
        assertThat(second).containsExactly("NEW");
        assertThat(config.getTables()).contains("NEW");
    }

    @Test
    void rollbackRemovesABatchSoTheNextAttemptSeesItAsNew() {
        service.reconcile(project, config, List.of("KEEP"));
        List<String> added = service.reconcile(project, config, List.of("KEEP", "NEW"));

        service.rollback(project, config, added);

        assertThat(config.getTables()).doesNotContain("NEW");
        assertThat(config.getAutoSyncKnownTables()).doesNotContain("NEW");
    }

    @Test
    void persistenceMergesOnlyAutoSyncDeltasIntoTheFreshConfig() {
        config.setAutoSyncKnownTables(new ArrayList<>(List.of("KEEP")));
        Project fresh = new Project();
        fresh.setId(1L);
        fresh.setName("proj");
        fresh.setSyncConfig("fresh-json");
        SyncConfig freshConfig = new SyncConfig();
        freshConfig.setObjectSelectionExplicit(true);
        freshConfig.setTables(new LinkedHashSet<>(List.of("KEEP")));
        freshConfig.setAutoSyncKnownTables(new ArrayList<>(List.of("KEEP")));
        freshConfig.setTableNameMapping(Map.of("src", "dst"));
        when(projects.findById(1L)).thenReturn(Optional.of(fresh));
        when(mapper.readValue("fresh-json", SyncConfig.class)).thenReturn(freshConfig);
        when(projects.compareAndSetSyncConfig(org.mockito.ArgumentMatchers.eq(1L), any(), any(), anyString()))
                .thenReturn(1);

        List<String> added = service.reconcile(project, config, List.of("KEEP", "NEW"));

        assertThat(added).containsExactly("NEW");
        assertThat(freshConfig.getTables()).contains("KEEP", "NEW");
        assertThat(freshConfig.getTableNameMapping()).containsEntry("src", "dst");
        verify(projects).compareAndSetSyncConfig(org.mockito.ArgumentMatchers.eq(1L), any(), any(), anyString());
        verify(projects, never()).save(fresh);
    }

    @Test
    void disabledSwitchDoesNothing() {
        config.setAutoSyncNewTables(false);

        assertThat(service.reconcile(project, config, List.of("A"))).isEmpty();
        verify(projects, never()).save(any());
    }

    private static Long eqId() {
        return org.mockito.ArgumentMatchers.eq(1L);
    }

    @Test
    void aConcurrentOperatorSaveWinsOverTheAutoSyncCasAndIsRetriedAgainstFreshConfig() {
        config.setAutoSyncKnownTables(new ArrayList<>(List.of("KEEP")));
        Project firstRead = new Project();
        firstRead.setId(1L);
        firstRead.setSyncConfig("operator-edited-json");
        firstRead.setUpdatedAt(java.time.Instant.parse("2026-12-24T10:00:00Z"));
        SyncConfig operatorConfig = new SyncConfig();
        operatorConfig.setObjectSelectionExplicit(true);
        operatorConfig.setTables(new LinkedHashSet<>(List.of("KEEP", "OPERATOR_ADDED")));
        operatorConfig.setAutoSyncKnownTables(new ArrayList<>(List.of("KEEP")));
        Project secondRead = new Project();
        secondRead.setId(1L);
        secondRead.setSyncConfig("operator-edited-json");
        secondRead.setUpdatedAt(java.time.Instant.parse("2026-12-24T10:00:01Z"));
        when(projects.findById(1L)).thenReturn(Optional.of(firstRead), Optional.of(secondRead));
        when(mapper.readValue("operator-edited-json", SyncConfig.class))
                .thenReturn(operatorConfig);
        when(projects.compareAndSetSyncConfig(org.mockito.ArgumentMatchers.eq(1L), any(), any(), anyString()))
                .thenReturn(0, 1);

        service.reconcile(project, config, List.of("KEEP", "OPERATOR_ADDED", "NEW"));

        assertThat(operatorConfig.getTables()).contains("KEEP", "OPERATOR_ADDED", "NEW");
        verify(projects, org.mockito.Mockito.times(2))
                .compareAndSetSyncConfig(org.mockito.ArgumentMatchers.eq(1L), any(), any(),
                        anyString());
        verify(projects, never()).save(any());
    }
}
