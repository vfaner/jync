package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.TargetIdentifierCase;
import com.qqmu.jync.service.converter.MySqlDialect;
import com.qqmu.jync.service.converter.OracleDialect;
import com.qqmu.jync.service.converter.PostgresDialect;
import com.qqmu.jync.service.converter.SqlDialect;

/** Existing case-variant target tables are adopted under their physical spelling. */
class TargetTableCaseResolverTest {

    private static SyncContext context(DatabaseType type, SyncConfig config) {
        Project project = new Project();
        project.setId(1L);
        project.setName("case-adopt");
        return SyncContext.builder()
                .project(project)
                .config(config)
                .targetType(type)
                .targetFamily(type.getFamily())
                .targetSchema("APP")
                .targetDialect(type == DatabaseType.ORACLE
                        ? new OracleDialect() : new PostgresDialect())
                .build();
    }

    @Test
    void adoptsQuotedLowerCaseOracleTableAndQuotesItExactly() {
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(List.of("T_TMP_H_ZT")));
        config.setObjectSelectionExplicit(true);
        SyncContext ctx = context(DatabaseType.ORACLE, config);

        String adopted = TargetTableCaseResolver.pinFromListing(ctx,
                List.of("t_tmp_h_zt"), "T_TMP_H_ZT");

        // Only the lowercase variant exists; it is adopted instead of creating a twin.
        assertThat(adopted).isEqualTo("t_tmp_h_zt");
        assertThat(config.targetTableName("T_TMP_H_ZT")).isEqualTo("t_tmp_h_zt");
        assertThat(ctx.getTargetDialect().quoteIdentifier("t_tmp_h_zt"))
                .isEqualTo("\"t_tmp_h_zt\"");
        assertThat(ctx.targetPreservesIdentifierCase("t_tmp_h_zt")).isTrue();
    }

    @Test
    void exactPhysicalTableNeedsNoPin() {
        SyncConfig config = new SyncConfig();
        SyncContext ctx = context(DatabaseType.ORACLE, config);

        assertThat(TargetTableCaseResolver.pinFromListing(ctx, List.of("T_TMP_H_ZT"),
                "T_TMP_H_ZT")).isNull();
        assertThat(config.adoptedPhysicalTargetTableName("T_TMP_H_ZT")).isNull();
    }

    @Test
    void postgresLowerPolicyAdoptsExistingUpperCaseTable() {
        SyncConfig config = new SyncConfig();
        config.setTargetIdentifierCase(TargetIdentifierCase.LOWER);
        SyncContext ctx = context(DatabaseType.POSTGRESQL, config);

        String adopted = TargetTableCaseResolver.pinFromListing(ctx, List.of("ORDERS"),
                "ORDERS");

        assertThat(adopted).isEqualTo("ORDERS");
        assertThat(config.targetTableName("ORDERS")).isEqualTo("ORDERS");
        assertThat(ctx.getTargetDialect().quoteIdentifier("ORDERS")).isEqualTo("\"ORDERS\"");
        assertThat(ctx.targetPreservesIdentifierCase("ORDERS")).isTrue();
    }

    @Test
    void isolatedDialectCopiesKeepVersionStateAndDoNotSharePinnedNames() {
        SqlDialect mysql57 = new MySqlDialect().withServerMajorVersion(5);
        assertThat(mysql57.isolatedCopy().supportsWindowFunctions()).isFalse();

        PostgresDialect shared = new PostgresDialect();
        SqlDialect contextCopy = shared.isolatedCopy();
        contextCopy.preserveExactTargetIdentifier("orders");
        assertThat(contextCopy.isExactTargetIdentifier("orders")).isTrue();
        assertThat(shared.isExactTargetIdentifier("orders")).isFalse();
    }

    @Test
    void oracleAutoFoldingPinsLowerCasePhysicalNameForLowerCaseSource() {
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(List.of("orders")));
        config.setObjectSelectionExplicit(true);
        SyncContext ctx = context(DatabaseType.ORACLE, config);

        TargetTableCaseResolver.pinFromListing(ctx, List.of("orders"), List.of("orders"));

        assertThat(config.targetTableName("orders")).isEqualTo("orders");
        assertThat(ctx.getTargetDialect().quoteIdentifier("orders")).isEqualTo("\"orders\"");
        assertThat(ctx.targetPreservesIdentifierCase("orders")).isTrue();
    }
}
