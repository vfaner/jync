package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;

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
}
