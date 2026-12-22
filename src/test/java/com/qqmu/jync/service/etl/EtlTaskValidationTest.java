package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;

class EtlTaskValidationTest {

    @Test
    void localhostAndLoopbackAddressesAreTheSameEndpointForABatch() {
        DatabaseConfig source = config("localhost");
        DatabaseConfig target = config("127.0.0.1");

        assertThatThrownBy(() -> EtlTaskValidation.rejectSameEndpointForBatch(source, target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.sameEndpoint");
    }

    @Test
    void differentDatabasesOnTheSameHostAreAllowed() {
        DatabaseConfig source = config("localhost");
        DatabaseConfig target = config("localhost");
        target.setDatabaseName("other_db");

        assertThatCode(() -> EtlTaskValidation.rejectSameEndpointForBatch(source, target))
                .doesNotThrowAnyException();
    }

    /**
     * 用户现场：同一台机器上两个 Oracle 容器（不同端口）被运行时的弱身份判成同一个库。
     * 现在同端点只在「源 SQL 读的就是目标表」时才拒绝；清洗旧表写新表必须放行。
     */
    @Test
    void theSameEndpointIsAllowedWhenTheQueryReadsAnotherTable() {
        DatabaseConfig source = config("localhost");
        DatabaseConfig target = config("localhost");
        EtlTask task = task("SELECT * FROM old_orders", "new_orders");

        assertThatCode(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .doesNotThrowAnyException();
    }

    @Test
    void theSameEndpointIsRefusedWhenTheQueryReadsTheTargetTable() {
        DatabaseConfig source = config("localhost");
        DatabaseConfig target = config("localhost");
        EtlTask task = task("SELECT * FROM new_orders", "new_orders");

        assertThatThrownBy(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.same.table");
    }

    @Test
    void aCustomUrlOnOneSideStillMatchesTheSameFieldsEndpointOnTheOther() {
        DatabaseConfig source = config("db.local");
        source.setCustomUrl("jdbc:mysql://db.local:3306/shop?useSSL=false");
        DatabaseConfig target = config("db.local");
        EtlTask task = task("SELECT * FROM orders", "orders");

        assertThatThrownBy(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.same.table");
    }

    @Test
    void aQueryUsingTheTargetTableVariableIsRefusedAsASelfRead() {
        DatabaseConfig source = config("localhost");
        DatabaseConfig target = config("localhost");
        EtlTask task = task("SELECT * FROM ${targetTable}", "dst");

        assertThatThrownBy(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.same.table");
    }

    @Test
    void batchesKeepTheStrictEndpointGuardBecauseTheyCopyTableToTable() {
        DatabaseConfig source = config("localhost");
        DatabaseConfig target = config("127.0.0.1");

        assertThatThrownBy(() -> EtlTaskValidation.rejectSameEndpointForBatch(source, target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.sameEndpoint");
    }

    /** 同库两个 schema、同表名：清洗 A.orders → B.orders 不应被当成自我覆盖。 */
    @Test
    void theSameTableNameInAnotherSchemaIsNotSelfRead() {
        DatabaseConfig source = config("localhost");
        source.setSchemaName("legacy");
        DatabaseConfig target = config("localhost");
        target.setSchemaName("clean");
        EtlTask task = task("SELECT * FROM legacy.orders", "orders");

        assertThatCode(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .doesNotThrowAnyException();
    }

    /**
     * 现场：同一台 Oracle、同一个 service，两个用户（schema）各有 ORDERS；schemaName 都留空。
     * 默认 schema 就是用户名，不能因为两边 schemaName 都是空就当成自我读取。
     */
    @Test
    void twoOracleUsersOnTheSameServiceAreDifferentSchemas() {
        DatabaseConfig source = oracleConfig("app_owner");
        DatabaseConfig target = oracleConfig("app_clean");
        EtlTask task = task("SELECT * FROM orders", "orders");

        assertThatCode(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .doesNotThrowAnyException();
    }

    @Test
    void twoDb2UsersOnTheSameDatabaseAreDifferentSchemas() {
        DatabaseConfig source = db2Config("APP_OWNER");
        DatabaseConfig target = db2Config("APP_CLEAN");
        EtlTask task = task("SELECT * FROM orders", "orders");

        assertThatCode(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .doesNotThrowAnyException();
    }

    @Test
    void twoHanaUsersOnTheSameDatabaseAreDifferentSchemas() {
        DatabaseConfig source = hanaConfig("APP_OWNER");
        DatabaseConfig target = hanaConfig("APP_CLEAN");
        EtlTask task = task("SELECT * FROM orders", "orders");

        assertThatCode(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .doesNotThrowAnyException();
    }

    /**
     * PostgreSQL 的默认 schema 通常是 public，不同用户可能仍是同一个 schema；这里必须
     * 保持保守，避免把真实的自我覆盖放行。
     */
    @Test
    void twoPostgresUsersWithoutSchemaStillCountAsTheSamePublicSchema() {
        DatabaseConfig source = postgresConfig("app_owner");
        DatabaseConfig target = postgresConfig("app_clean");
        EtlTask task = task("SELECT * FROM orders", "orders");

        assertThatThrownBy(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.same.table");
    }

    @Test
    void theSameOracleUserIsStillASelfRead() {
        DatabaseConfig source = oracleConfig("app_owner");
        DatabaseConfig target = oracleConfig("app_owner");
        EtlTask task = task("SELECT * FROM orders", "orders");

        assertThatThrownBy(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.same.table");
    }

    /** 配置导入装出来的任务不走保存校验：运行路径必须自己拒绝同一个连接行。 */
    @Test
    void theRunPathRejectsTheSameConnectionRowEvenWithoutTableOverlap() {
        DatabaseConfig source = config("localhost");
        DatabaseConfig target = config("localhost");
        EtlTask task = task("SELECT * FROM old_orders", "new_orders");
        task.setSourceDbId(5L);
        task.setTargetDbId(5L);

        assertThatThrownBy(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.same.database");
    }

    /** 同表不同库（库名不同）本就放行。 */
    @Test
    void theSameTableNameInAnotherDatabaseIsAllowed() {
        DatabaseConfig source = config("localhost");
        DatabaseConfig target = config("localhost");
        target.setDatabaseName("shop_copy");
        EtlTask task = task("SELECT * FROM orders", "orders");

        assertThatCode(() -> EtlTaskValidation.rejectSelfRead(task, source, target))
                .doesNotThrowAnyException();
    }

    @Test
    void batchesAndTasksShareTheTargetSchemaGuard() {
        DatabaseConfig target = config("localhost");
        target.setSchemaName("shop; DROP TABLE orders");

        assertThatThrownBy(() -> EtlTaskValidation.validateTargetSchema(target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.targetSchema.invalid");
    }

    private static EtlTask task(String sql, String targetTable) {
        EtlTask task = new EtlTask();
        task.setSourceSql(sql);
        task.setTargetTable(targetTable);
        return task;
    }

    private static DatabaseConfig oracleConfig(String username) {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.ORACLE);
        config.setHost("localhost");
        config.setPort(1521);
        config.setDatabaseName("ORCL");
        config.setUsername(username);
        return config;
    }

    private static DatabaseConfig db2Config(String username) {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.DB2);
        config.setHost("localhost");
        config.setPort(50000);
        config.setDatabaseName("SAMPLE");
        config.setUsername(username);
        return config;
    }

    private static DatabaseConfig hanaConfig(String username) {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.HANA);
        config.setHost("localhost");
        config.setPort(30015);
        config.setDatabaseName("HDB");
        config.setUsername(username);
        return config;
    }

    private static DatabaseConfig postgresConfig(String username) {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.POSTGRESQL);
        config.setHost("localhost");
        config.setPort(5432);
        config.setDatabaseName("shop");
        config.setUsername(username);
        return config;
    }

    private static DatabaseConfig config(String host) {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.MYSQL);
        config.setHost(host);
        config.setPort(3306);
        config.setDatabaseName("shop");
        config.setSchemaName("shop");
        return config;
    }
}
