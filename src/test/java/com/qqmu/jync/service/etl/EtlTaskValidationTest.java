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
                .hasMessage("error.etl.same.database");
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
    void batchesKeepTheStrictEndpointGuardBecauseTheyCopyTableToTable() {
        DatabaseConfig source = config("localhost");
        DatabaseConfig target = config("127.0.0.1");

        assertThatThrownBy(() -> EtlTaskValidation.rejectSameEndpointForBatch(source, target))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.same.database");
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

    private static EtlTask task(String sql, String targetTable) {
        EtlTask task = new EtlTask();
        task.setSourceSql(sql);
        task.setTargetTable(targetTable);
        return task;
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
