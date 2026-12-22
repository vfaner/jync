package com.qqmu.jync.service.settings;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.security.access.AccessDeniedException;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.SystemSetting;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.repository.SystemSettingRepository;
import com.qqmu.jync.service.auth.AccessGuard;

class SystemTuningServiceTest {

    private final SyncProperties properties = new SyncProperties();
    private final SystemSettingRepository repository = mock(SystemSettingRepository.class);
    private final SystemSettingService settings = mock(SystemSettingService.class);
    private final Map<String, String> rows = new LinkedHashMap<>();
    private SystemTuningService tuning;

    @BeforeEach
    void setUp() {
        when(repository.findAll()).thenAnswer(inv -> {
            List<SystemSetting> list = new ArrayList<>();
            rows.forEach((key, value) -> {
                SystemSetting row = new SystemSetting();
                row.setKey(key);
                row.setValue(value);
                row.setUpdatedAt(Instant.now());
                list.add(row);
            });
            return list;
        });
        when(settings.putValue(anyString(), anyString())).thenAnswer(inv -> {
            rows.put(inv.getArgument(0), inv.getArgument(1));
            return java.util.Optional.empty();
        });
        org.mockito.Mockito.doAnswer(inv -> {
            rows.remove(inv.getArgument(0, String.class));
            return null;
        }).when(settings).removeValue(anyString());
        tuning = new SystemTuningService(properties, repository, settings);
    }

    @Test
    void baseValuesComeFromApplicationYmlAndAreNotOverriddenByDefault() {
        assertThat(tuning.items()).hasSize(26)   // + full-load / pool / CDC / incremental / ETL tuning
                .anySatisfy(item -> {
                    assertThat(item.key()).isEqualTo("sync.batch-size");
                    assertThat(item.value()).isEqualTo("500");
                    assertThat(item.base()).isEqualTo("500");
                    assertThat(item.overridden()).isFalse();
                });
    }

    @Test
    void previewShowsOldNewAndRangeFailuresWithoutWriting() {
        List<SystemTuningService.Change> changes = tuning.preview(
                Map.of("sync.batch-size", "1000",
                        "sync.adaptive-chunk-size", "off"),
                List.of());
        assertThat(changes).anySatisfy(change -> {
            assertThat(change.key()).isEqualTo("sync.batch-size");
            assertThat(change.before()).isEqualTo("500");
            assertThat(change.after()).isEqualTo("1000");
            assertThat(change.beforeIsDefault()).isTrue();
        });
        assertThat(changes).anySatisfy(change -> {
            assertThat(change.key()).isEqualTo("sync.adaptive-chunk-size");
            assertThat(change.after()).isEqualTo("false");
        });

        assertThatThrownBy(() -> tuning.preview(Map.of("sync.chunk-size", "10"), List.of()))
                .hasMessage("error.system.param.range");
        assertThatThrownBy(() -> tuning.preview(Map.of("sync.retention-days", "1"), List.of()))
                .hasMessage("error.system.param.notAllowed");
        assertThatThrownBy(() -> tuning.preview(Map.of("sync.batch-size", "x"), List.of()))
                .hasMessage("error.system.param.invalid");
        assertThatThrownBy(() -> tuning.preview(Map.of("sync.batch-size", "1000"),
                List.of("sync.batch-size")))
                .hasMessage("error.system.param.conflict");
        verify(settings, never()).putValue(anyString(), anyString());
    }

    @Test
    void anAdminApplyPersistsAndUpdatesTheLivePropertiesBean() {
        tuning.apply(Map.of("sync.batch-size", "1000", "sync.max-retries", "1"),
                List.of(), admin());

        assertThat(properties.getBatchSize()).isEqualTo(1000);
        assertThat(properties.getMaxRetries()).isEqualTo(1);
        assertThat(rows).containsEntry("sync.batch-size", "1000")
                .containsEntry("sync.max-retries", "1");
        assertThat(tuning.items()).anySatisfy(item -> {
            assertThat(item.key()).isEqualTo("sync.batch-size");
            assertThat(item.overridden()).isTrue();
        });
    }

    @Test
    void resetRemovesTheOverrideAndRestoresTheYmlBase() {
        rows.put("sync.batch-size", "1000");
        tuning.refresh();
        assertThat(properties.getBatchSize()).isEqualTo(1000);

        tuning.apply(Map.of(), List.of("sync.batch-size"), admin());

        assertThat(properties.getBatchSize()).isEqualTo(500);
        assertThat(rows).doesNotContainKey("sync.batch-size");
        verify(settings).removeValue("sync.batch-size");
    }

    @Test
    void cdcParallelApplyParametersAreValidatedAppliedAndReset() {
        tuning.apply(Map.of("sync.cdc.jdbc-parallel-apply", "false",
                "sync.cdc.jdbc-parallel-apply-workers", "4"), List.of(), admin());
        assertThat(properties.getCdc().isJdbcParallelApply()).isFalse();
        assertThat(properties.getCdc().getJdbcParallelApplyWorkers()).isEqualTo(4);

        assertThatThrownBy(() -> tuning.preview(
                Map.of("sync.cdc.jdbc-parallel-apply-workers", "9"), List.of()))
                .hasMessage("error.system.param.range");
        assertThatThrownBy(() -> tuning.preview(
                Map.of("sync.cdc.jdbc-parallel-apply-workers", "0"), List.of()))
                .hasMessage("error.system.param.range");

        tuning.apply(Map.of(), List.of("sync.cdc.jdbc-parallel-apply",
                "sync.cdc.jdbc-parallel-apply-workers"), admin());
        assertThat(properties.getCdc().isJdbcParallelApply()).isTrue();
        assertThat(properties.getCdc().getJdbcParallelApplyWorkers()).isEqualTo(2);
    }

    @Test
    void anOperatorCannotApplySystemParameters() {
        assertThatThrownBy(() -> tuning.apply(Map.of("sync.batch-size", "1000"), List.of(),
                AccessGuard.of("ops1", UserRole.OPS)))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(properties.getBatchSize()).isEqualTo(500);
    }

    @Test
    void anInvalidStoredRowFallsBackToTheYmlBaseAndDoesNotBreakRefresh() {
        rows.put("sync.chunk-size", "not-a-number");
        tuning.refresh();

        assertThat(properties.getChunkSize()).isEqualTo(100_000);
        assertThat(tuning.items()).anySatisfy(item -> {
            assertThat(item.key()).isEqualTo("sync.chunk-size");
            assertThat(item.value()).isEqualTo("100000");
            assertThat(item.overridden()).isFalse();
        });
    }

    @Test
    void resetAllClearsEveryScalarOverrideAndRestoresTheYmlBase() {
        tuning.apply(Map.of("sync.batch-size", "1000", "sync.max-retries", "1"),
                List.of(), admin());
        assertThat(properties.getBatchSize()).isEqualTo(1000);
        assertThat(properties.getMaxRetries()).isEqualTo(1);

        List<SystemTuningService.Change> changes = tuning.resetAll(admin());

        assertThat(changes).hasSize(2);
        assertThat(properties.getBatchSize()).isEqualTo(500);
        assertThat(properties.getMaxRetries()).isEqualTo(3);
        assertThat(rows).doesNotContainKeys("sync.batch-size", "sync.max-retries");
        assertThat(tuning.items()).noneMatch(SystemTuningService.Item::overridden);
        assertThat(tuning.resetAll(admin())).isEmpty();
        assertThatThrownBy(() -> tuning.resetAll(AccessGuard.of("ops1", UserRole.OPS)))
                .isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void externalRuntimeTuningAndTargetOverridesConvergeOnRefresh() {
        rows.put("sync.incremental-parallel-min-rows", "4000");
        rows.put("sync.incremental-parallel-min-rows-by-target.OPENGAUSS", "7000");
        rows.put("sync.etl.batch-parallelism", "3");

        tuning.refresh();

        assertThat(properties.getIncrementalParallelMinRows()).isEqualTo(4000);
        assertThat(properties.incrementalParallelMinRowsFor(
                com.qqmu.jync.model.DatabaseType.POSTGRESQL)).isEqualTo(4000);
        assertThat(properties.incrementalParallelMinRowsFor(
                com.qqmu.jync.model.DatabaseType.OPENGAUSS)).isEqualTo(7000);
        assertThat(properties.getEtl().getBatchParallelism()).isEqualTo(3);
        assertThat(tuning.targetOverrides()).singleElement()
                .satisfies(item -> assertThat(item.value()).isEqualTo("7000"));
    }

    @Test
    void anotherNodesWriteConvergesOnRefresh() {
        rows.put("sync.full-load-fetch-size", "5000");

        tuning.refresh();

        assertThat(properties.getFullLoadFetchSize()).isEqualTo(5000);
    }

    @Test
    void incrementalAndEtlParallelTunablesApplyAndValidate() {
        tuning.apply(Map.of("sync.incremental-parallel-min-rows", "5000",
                "sync.incremental-pg-copy-min-rows", "2500",
                "sync.incremental-bulk-min-rows", "750",
                "sync.etl.batch-parallelism", "4"), List.of(), admin());

        assertThat(properties.getIncrementalParallelMinRows()).isEqualTo(5000);
        assertThat(properties.getIncrementalPgCopyMinRows()).isEqualTo(2500);
        assertThat(properties.getIncrementalBulkMinRows()).isEqualTo(750);
        assertThat(properties.getEtl().getBatchParallelism()).isEqualTo(4);
        assertThat(rows).containsEntry("sync.etl.batch-parallelism", "4");

        assertThatThrownBy(() -> tuning.preview(
                Map.of("sync.etl.batch-parallelism", "9"), List.of()))
                .hasMessage("error.system.param.range");
        assertThatThrownBy(() -> tuning.preview(
                Map.of("sync.incremental-parallel-min-rows", "-1"), List.of()))
                .hasMessage("error.system.param.range");
        // 0 is a meaningful "disabled" value, not a missing override.
        tuning.apply(Map.of("sync.incremental-parallel-min-rows", "0"), List.of(), admin());
        assertThat(properties.getIncrementalParallelMinRows()).isZero();
    }

    @Test
    void fullLoadAndCdcBatchTunablesApplyAndValidate() {
        tuning.apply(Map.of(
                        "sync.small-table-fast-path-rows", "12000",
                        "sync.small-table-fast-path-max-bytes", "134217728",
                        "sync.same-instance-chunk-max-rows", "10000",
                        "sync.same-instance-chunk-target-bytes", "16777216",
                        "sync.bulk-merge-min-rows", "2000",
                        "sync.structure-interval-ms", "30000",
                        "sync.cdc.apply-batch-size", "1000"),
                List.of(), admin());

        assertThat(properties.getSmallTableFastPathRows()).isEqualTo(12000L);
        assertThat(properties.getSmallTableFastPathMaxBytes()).isEqualTo(134217728L);
        assertThat(properties.getSameInstanceChunkMaxRows()).isEqualTo(10000);
        assertThat(properties.getSameInstanceChunkTargetBytes()).isEqualTo(16777216L);
        assertThat(properties.getBulkMergeMinRows()).isEqualTo(2000L);
        assertThat(properties.getStructureIntervalMs()).isEqualTo(30000L);
        assertThat(properties.getCdc().getApplyBatchSize()).isEqualTo(1000);

        assertThatThrownBy(() -> tuning.preview(
                Map.of("sync.small-table-fast-path-max-bytes", "4294967297"), List.of()))
                .hasMessage("error.system.param.range");
        assertThatThrownBy(() -> tuning.preview(
                Map.of("sync.same-instance-chunk-max-rows", "1000001"), List.of()))
                .hasMessage("error.system.param.range");
        assertThatThrownBy(() -> tuning.preview(
                Map.of("sync.cdc.apply-batch-size", "20001"), List.of()))
                .hasMessage("error.system.param.range");
    }

    @Test
    void perTargetThresholdsApplyResetAndRejectUnknownProducts() {
        var change = tuning.applyTarget("parallel", "POSTGRESQL", "12000", admin());
        assertThat(change.key())
                .isEqualTo("sync.incremental-parallel-min-rows-by-target.POSTGRESQL");
        assertThat(change.before()).isEqualTo("0");
        assertThat(change.after()).isEqualTo("12000");
        assertThat(properties.incrementalParallelMinRowsFor(
                com.qqmu.jync.model.DatabaseType.POSTGRESQL)).isEqualTo(12000);
        assertThat(tuning.targetOverrides()).hasSize(1);

        tuning.applyTarget("parallel", "POSTGRESQL", "", admin());
        assertThat(rows).doesNotContainKey(
                "sync.incremental-parallel-min-rows-by-target.POSTGRESQL");
        assertThat(properties.incrementalParallelMinRowsFor(
                com.qqmu.jync.model.DatabaseType.POSTGRESQL)).isEqualTo(0);
        assertThat(tuning.targetOverrides()).isEmpty();

        tuning.applyTarget("bulk", "oracle", "300", admin());
        assertThat(properties.incrementalBulkMinRowsFor(
                com.qqmu.jync.model.DatabaseType.ORACLE)).isEqualTo(300);

        assertThatThrownBy(() -> tuning.applyTarget("parallel", "NOT_A_DB", "1", admin()))
                .hasMessage("error.system.param.invalid");
        assertThatThrownBy(() -> tuning.applyTarget("other", "POSTGRESQL", "1", admin()))
                .hasMessage("error.system.param.invalid");
        assertThatThrownBy(() -> tuning.applyTarget("parallel", "POSTGRESQL", "10000001",
                admin())).hasMessage("error.system.param.range");
        assertThatThrownBy(() -> tuning.applyTarget("parallel", "POSTGRESQL", "1",
                AccessGuard.of("ops1", UserRole.OPS)))
                .isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void perTargetResetReportsTheEffectiveYamlFallback() {
        SyncProperties custom = new SyncProperties();
        custom.setIncrementalParallelMinRows(5000);
        custom.setIncrementalBulkMinRows(1500);
        SystemTuningService scoped = new SystemTuningService(custom, repository, settings);

        scoped.applyTarget("parallel", "POSTGRESQL", "12000", admin());
        var resetParallel = scoped.applyTarget("parallel", "POSTGRESQL", "", admin());
        assertThat(resetParallel.after()).isEqualTo("5000");
        assertThat(custom.incrementalParallelMinRowsFor(
                com.qqmu.jync.model.DatabaseType.POSTGRESQL)).isEqualTo(5000);

        scoped.applyTarget("bulk", "DM", "0", admin());
        assertThat(scoped.targetOverrides()).singleElement()
                .satisfies(item -> assertThat(item.base()).isEqualTo("1500"));
        var resetBulk = scoped.applyTarget("bulk", "DM", "", admin());
        assertThat(resetBulk.after()).isEqualTo("1500");
        assertThat(custom.incrementalBulkMinRowsFor(
                com.qqmu.jync.model.DatabaseType.DM)).isEqualTo(1500);
    }

    private AccessGuard admin() {
        return AccessGuard.of("admin", UserRole.ADMIN);
    }
}
