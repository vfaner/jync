package com.qqmu.jync.service.task;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.MySqlDialect;
import com.qqmu.jync.service.converter.OracleDialect;

/**
 * Oracle-family dictionaries key unquoted identifiers upper case, so a lower-case configured
 * schema must be folded before it is used. A CUSTOM connection that declared Oracle speaks the
 * same dictionary.
 */
class SyncContextFactorySchemaFoldingTest {

    // Only the schema folding is under test; every collaborator stays null.
    private final SyncContextFactory factory =
            new SyncContextFactory(null, null, null, null, null, null, new SyncProperties(),
                    null, new PoolActivity(new SyncProperties()));

    private static DatabaseConfig db(DatabaseType type, DatabaseType.DialectFamily family) {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(type);
        config.setDialectFamily(family);
        return config;
    }

    @Test
    void anOraclePresetFoldsItsSchema() {
        assertThat(factory.normalizeConfiguredSchema(db(DatabaseType.ORACLE, null), "app"))
                .isEqualTo("APP");
    }

    @Test
    void aCustomOracleConnectionFoldsItsSchemaTheSameWay() {
        assertThat(factory.normalizeConfiguredSchema(
                        db(DatabaseType.CUSTOM, DatabaseType.DialectFamily.ORACLE), "app"))
                .isEqualTo("APP");
    }

    /**
     * DB2 keys unquoted identifiers upper case exactly like Oracle, and the DB2 reader already
     * folds the schema for its catalog lookups. The target DDL quotes the schema verbatim, so a
     * lower-case configured name would address a schema DB2 does not have — the bulk plan path
     * already folds DB2, and this path must agree with it.
     */
    @Test
    void aDb2PresetFoldsItsSchema() {
        assertThat(factory.normalizeConfiguredSchema(db(DatabaseType.DB2, null), "app"))
                .isEqualTo("APP");
    }

    @Test
    void aCustomDb2ConnectionFoldsItsSchemaTheSameWay() {
        assertThat(factory.normalizeConfiguredSchema(
                        db(DatabaseType.CUSTOM, DatabaseType.DialectFamily.DB2), "app"))
                .isEqualTo("APP");
    }

    @Test
    void otherFamiliesKeepTheConfiguredCase() {
        assertThat(factory.normalizeConfiguredSchema(
                        db(DatabaseType.CUSTOM, DatabaseType.DialectFamily.POSTGRES), "mySchema"))
                .isEqualTo("mySchema");
        assertThat(factory.normalizeConfiguredSchema(db(DatabaseType.MYSQL, null), "mySchema"))
                .isEqualTo("mySchema");
    }

    @Test
    void theTargetDialectPreservesIdentifierCaseOnlyWhenTheProjectAsksForIt() {
        SyncConfig config = new SyncConfig();
        assertThat(factory.applyTargetDialectOptions(new OracleDialect(), config)
                .quoteIdentifier("user_info"))
                .isEqualTo("\"USER_INFO\"");

        config.setPreserveTargetIdentifierCase(true);
        assertThat(factory.applyTargetDialectOptions(new OracleDialect(), config)
                .quoteIdentifier("user_info"))
                .isEqualTo("\"user_info\"");
    }

    @Test
    void theIdentifierCaseOptionLeavesDialectsWithoutFoldingAlone() {
        SyncConfig config = new SyncConfig();
        config.setPreserveTargetIdentifierCase(true);
        MySqlDialect mysql = new MySqlDialect();
        assertThat(factory.applyTargetDialectOptions(mysql, config)).isSameAs(mysql);
    }

    @Test
    void explicitTargetCaseConvertsTablesAndColumnsButNotTheSchema() {
        SyncConfig config = new SyncConfig();
        config.setTargetIdentifierCase(com.qqmu.jync.model.TargetIdentifierCase.UPPER);
        com.qqmu.jync.service.converter.SqlDialect upper =
                factory.applyTargetDialectOptions(new OracleDialect(), config);
        assertThat(upper.quoteIdentifier("user_info")).isEqualTo("\"USER_INFO\"");
        assertThat(upper.qualify("MySchema", "orders"))
                .isEqualTo("\"MySchema\".\"ORDERS\"");

        config.setTargetIdentifierCase(com.qqmu.jync.model.TargetIdentifierCase.LOWER);
        com.qqmu.jync.service.converter.SqlDialect lower =
                factory.applyTargetDialectOptions(new OracleDialect(), config);
        assertThat(lower.quoteIdentifier("USER_INFO")).isEqualTo("\"user_info\"");

        config.setTargetIdentifierCase(com.qqmu.jync.model.TargetIdentifierCase.KEEP);
        com.qqmu.jync.service.converter.SqlDialect keep =
                factory.applyTargetDialectOptions(new OracleDialect(), config);
        assertThat(keep.quoteIdentifier("user_info")).isEqualTo("\"user_info\"");
    }
}
