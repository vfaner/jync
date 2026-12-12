package com.qqmu.jync.service.connection;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;

/** 族级驱动属性：Oracle 隐式语句缓存只给 Oracle，Mongo 的 database 不受影响。 */
class DataSourceManagerDriverPropsTest {

    private static DatabaseConfig config(DatabaseType type) {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(type);
        config.setDatabaseName("db1");
        return config;
    }

    @Test
    void oracleGetsTheImplicitStatementCacheAndAWiderRowPrefetch() {
        assertThat(DataSourceManager.driverProperties(config(DatabaseType.ORACLE)))
                .containsEntry("oracle.jdbc.implicitStatementCacheSize", "50")
                // Catalog/key/audit statements otherwise fetch Oracle's 10-row default.
                .containsEntry("defaultRowPrefetch", "500");
    }

    @Test
    void otherFamiliesKeepTheirExistingBehaviour() {
        assertThat(DataSourceManager.driverProperties(config(DatabaseType.MYSQL))).isEmpty();
        assertThat(DataSourceManager.driverProperties(config(DatabaseType.MONGODB)))
                .containsEntry("database", "db1");
    }
}
