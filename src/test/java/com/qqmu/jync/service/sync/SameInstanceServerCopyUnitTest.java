package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.service.converter.OracleDialect;
import com.qqmu.jync.service.converter.PostgresDialect;
import com.qqmu.jync.service.converter.SqlServerDialect;
import com.qqmu.jync.util.TargetTableVerifier;

class SameInstanceServerCopyUnitTest {

    @Test
    void projectSelectStarKeepsDialectPaginationWrappers() {
        assertThat(DataSyncService.projectSelectStar(
                "SELECT * FROM t WHERE id > ? ORDER BY id LIMIT 2 OFFSET 0", "a, b"))
                .isEqualTo("SELECT a, b FROM t WHERE id > ? ORDER BY id LIMIT 2 OFFSET 0");
        assertThat(DataSyncService.projectSelectStar(
                "SELECT TOP (2) * FROM [dbo].[t] WHERE [id] > ? ORDER BY [id]", "a, b"))
                .isEqualTo("SELECT TOP (2) a, b FROM [dbo].[t] WHERE [id] > ? ORDER BY [id]");
        assertThat(DataSyncService.projectSelectStar(
                "SELECT * FROM (SELECT * FROM t ORDER BY id) WHERE ROWNUM <= 2", "a, b"))
                .isEqualTo("SELECT a, b FROM (SELECT * FROM t ORDER BY id) WHERE ROWNUM <= 2");
        assertThat(DataSyncService.projectSelectStar("SELECT 1 FROM dual", "a")).isNull();
    }

    @Test
    void mysqlSameInstanceCopyAcceptsTimestampToAutoCreatedDatetime() {
        ColumnMeta source = new ColumnMeta();
        source.setName("created_at");
        source.setJdbcType(Types.TIMESTAMP);
        source.setTypeName("TIMESTAMP");
        TargetTableVerifier.TargetColumnSnapshot targetDatetime =
                new TargetTableVerifier.TargetColumnSnapshot("created_at", Types.TIMESTAMP,
                        19, "DATETIME", "YES", "CURRENT_TIMESTAMP", false, false);
        TargetTableVerifier.TargetColumnSnapshot targetTimestamp =
                new TargetTableVerifier.TargetColumnSnapshot("created_at", Types.TIMESTAMP,
                        19, "TIMESTAMP", "YES", "CURRENT_TIMESTAMP", false, false);

        assertThat(DataSyncService.serverCopyCompatibleType(source, targetDatetime,
                DatabaseType.MYSQL, DatabaseType.MYSQL)).isTrue();
        assertThat(DataSyncService.serverCopyCompatibleType(source, targetTimestamp,
                DatabaseType.MYSQL, DatabaseType.MYSQL)).isTrue();
        // Only the MySQL TIMESTAMP -> DATETIME mapping is a deliberate same-family rewrite.
        assertThat(DataSyncService.serverCopyCompatibleType(source, targetDatetime,
                DatabaseType.POSTGRESQL, DatabaseType.MYSQL)).isFalse();
    }

    @Test
    void supportedBoundaryPkTypesIncludeNativeAndSqlServerUuids() {
        assertThat(DataSyncService.supportsServerCopyPkColumn(
                Types.OTHER, "uuid", DatabaseType.POSTGRESQL)).isTrue();
        assertThat(DataSyncService.supportsServerCopyPkColumn(
                Types.CHAR, "uniqueidentifier", DatabaseType.SQLSERVER)).isTrue();
        assertThat(DataSyncService.supportsServerCopyPkColumn(
                Types.BIGINT, "bigint", DatabaseType.ORACLE)).isTrue();
        assertThat(DataSyncService.supportsServerCopyPkColumn(
                Types.OTHER, "jsonb", DatabaseType.POSTGRESQL)).isFalse();
        assertThat(DataSyncService.supportsServerCopyPkColumn(
                Types.BINARY, "bytea", DatabaseType.POSTGRESQL)).isFalse();
    }

    @Test
    void guardedOracleAndSqlServerStagingMergeUseDialectGuardPlacement() {
        String oracle = DataSyncService.stagingMergeSql(new OracleDialect(), "HR", "T", "S",
                java.util.List.of("ID", "NAME"), java.util.List.of("ID"), true);
        assertThat(oracle)
                .contains("MERGE INTO \"HR\".\"T\" t USING")
                .contains("WHEN MATCHED THEN UPDATE SET")
                .contains("WHERE (t.\"NAME\" <> s.\"NAME\"");
        String sqlServer = DataSyncService.stagingMergeSql(new SqlServerDialect(), "dbo", "T",
                "S", java.util.List.of("ID", "NAME"), java.util.List.of("ID"), true);
        assertThat(sqlServer)
                .contains("MERGE INTO [dbo].[T] AS t USING")
                .contains("WHEN MATCHED AND (t.[NAME] <> s.[NAME]");
    }

    @Test
    void guardedPostgresStagingMergeSkipsUnchangedRows() {
        String guarded = DataSyncService.stagingMergeSql(new PostgresDialect(), "public",
                "target", "stage", java.util.List.of("id", "name"), java.util.List.of("id"),
                true);
        assertThat(guarded)
                .contains("INSERT INTO \"public\".\"target\" AS jync_t")
                .contains("ON CONFLICT (\"id\") DO UPDATE SET")
                .contains("WHERE (jync_t.\"name\" IS DISTINCT FROM EXCLUDED.\"name\")");
        String unguarded = DataSyncService.stagingMergeSql(new PostgresDialect(), "public",
                "target", "stage", java.util.List.of("id", "name"), java.util.List.of("id"));
        assertThat(unguarded).doesNotContain("WHERE (jync_t.").doesNotContain(" AS jync_t ");
    }
}
