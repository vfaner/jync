package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * The initial full load and the incremental/CDC replay share one code path but not one
 * budget. They must be tuned independently: raising the full-load batch to make a million-row
 * seed faster must not grow the transactions of a two-second incremental window or of a CDC
 * replay, which sit in front of live applications.
 */
class SyncPropertiesDefaultsTest {

    @Test
    void fullLoadKnobsAreSeparateFromTheIncrementalDefaults() {
        SyncProperties properties = new SyncProperties();

        assertThat(properties.getBatchSize()).isEqualTo(500);
        assertThat(properties.getFetchSize()).isEqualTo(1000);

        assertThat(properties.getFullLoadBatchSize()).isEqualTo(2000);
        assertThat(properties.getFullLoadFetchSize()).isEqualTo(2000);
        assertThat(properties.getFullLoadParallelism())
                .as("4 workers measured ~216k rows/s vs ~184k at 2 and ~117k at 1;"
                        + " the connection pool still caps the effective value")
                .isEqualTo(4);
        assertThat(properties.getMaxConcurrentTables())
                .as("two tables at a time roughly doubles many-small-table loads;"
                        + " the pool and foreign-key waves still bound it")
                .isEqualTo(2);

        assertThat(properties.isInitialLoadInsertFirst())
                .as("the INSERT-only initial load is the faster path and must be on by default")
                .isTrue();

        assertThat(properties.isDeferSecondaryIndexes())
                .as("building secondary indexes after the load halved its duration in the benchmark")
                .isTrue();
    }

    /**
     * The switch was Oracle-only in 1.7.6/1.7.7, so an install may still carry the old key in
     * its YAML. Renaming it must not silently re-enable a path the operator turned off.
     */
    @Test
    void theOldOracleOnlyKeyStillBindsAsAnAlias() {
        new ApplicationContextRunner()
                .withUserConfiguration(PropertiesConfig.class)
                .withPropertyValues("sync.oracle-initial-load-insert-first=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(SyncProperties.class).isInitialLoadInsertFirst())
                            .isFalse();
                });
    }

    /**
     * These keys live under {@code sync.etl.*} / {@code sync.migration.*} in the YAML. A flat
     * field would silently ignore them (the workflow retry delay shipped that way once), so
     * this binds the documented paths end to end.
     */
    @Test
    void nestedEtlAndMigrationKeysBind() {
        new ApplicationContextRunner()
                .withUserConfiguration(PropertiesConfig.class)
                .withPropertyValues(
                        "sync.etl.history-retention-days=30",
                        "sync.etl.workflow-retention-days=45",
                        "sync.etl.workflow-retry-delay-ms=2500",
                        "sync.etl.script-timeout-seconds=120",
                        "sync.migration.history-retention-days=60")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    SyncProperties properties = context.getBean(SyncProperties.class);
                    assertThat(properties.getEtl().getHistoryRetentionDays()).isEqualTo(30);
                    assertThat(properties.getEtl().getWorkflowRetentionDays()).isEqualTo(45);
                    assertThat(properties.getEtl().getWorkflowRetryDelayMs()).isEqualTo(2500L);
                    assertThat(properties.getEtl().getScriptTimeoutSeconds()).isEqualTo(120);
                    assertThat(properties.getMigration().getHistoryRetentionDays())
                            .isEqualTo(60);
                });
    }

    @Test
    void theRenamedKeyBindsToo() {
        new ApplicationContextRunner()
                .withUserConfiguration(PropertiesConfig.class)
                .withPropertyValues("sync.initial-load-insert-first=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(SyncProperties.class).isInitialLoadInsertFirst())
                            .isFalse();
                });
    }

    @EnableConfigurationProperties(SyncProperties.class)
    static class PropertiesConfig {
    }
}
