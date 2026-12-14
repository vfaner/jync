package com.qqmu.jync.service.connection;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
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
                .containsEntry("oracle.jdbc.implicitStatementCacheSize", "200")
                // Catalog/key/audit statements otherwise fetch Oracle's 10-row default.
                .containsEntry("defaultRowPrefetch", "500");
    }

    @Test
    void oracleStatementCacheSizeIsConfigurableAndClamped() {
        assertThat(DataSourceManager.driverProperties(config(DatabaseType.ORACLE), 1000))
                .containsEntry("oracle.jdbc.implicitStatementCacheSize", "1000");
        assertThat(DataSourceManager.driverProperties(config(DatabaseType.ORACLE), 0))
                .containsEntry("oracle.jdbc.implicitStatementCacheSize", "0");
        assertThat(DataSourceManager.driverProperties(config(DatabaseType.ORACLE), -5))
                .containsEntry("oracle.jdbc.implicitStatementCacheSize", "0");
        assertThat(DataSourceManager.driverProperties(config(DatabaseType.ORACLE), 99999))
                .containsEntry("oracle.jdbc.implicitStatementCacheSize", "10000");
    }

    @Test
    void otherFamiliesKeepTheirExistingBehaviour() {
        assertThat(DataSourceManager.driverProperties(config(DatabaseType.MYSQL))).isEmpty();
        assertThat(DataSourceManager.driverProperties(config(DatabaseType.MONGODB)))
                .containsEntry("database", "db1");
        assertThat(DataSourceManager.driverProperties(config(DatabaseType.DB2)))
                .containsEntry("maxStatements", "100");
    }

    @Test
    void loadDataEnablesLocalInfileThroughTheDriverProperty() {
        SyncProperties properties = new SyncProperties();
        DataSourceManager manager = new DataSourceManager(null, null, properties);
        String spill = java.nio.file.Paths.get(properties.getLob().getSpillDir())
                .toAbsolutePath().normalize().toString();
        // Connector/J is additionally restricted to Jync's own spill directory, so a
        // compromised source cannot ask the driver for arbitrary local files.
        assertThat(manager.connectionProperties(config(DatabaseType.MYSQL)))
                .containsEntry("allowLoadLocalInfile", "true")
                .containsEntry("allowLoadLocalInfileInPath", spill);
        // MariaDB uses allowLocalInfile and has no path-restriction property. OceanBase's
        // driver is a Connector/J fork and reads allowLoadLocalInfile (a local-infile
        // option spelled allowLocalInfile is ignored there).
        assertThat(manager.connectionProperties(config(DatabaseType.MARIADB)))
                .containsEntry("allowLocalInfile", "true")
                .doesNotContainKey("allowLoadLocalInfileInPath");
        assertThat(manager.connectionProperties(config(DatabaseType.OCEANBASE)))
                .containsEntry("allowLoadLocalInfile", "true")
                .containsEntry("allowLoadLocalInfileInPath", spill)
                .doesNotContainKey("allowLocalInfile");
        // Other families never receive either key.
        assertThat(manager.connectionProperties(config(DatabaseType.ORACLE)))
                .doesNotContainKeys("allowLoadLocalInfile", "allowLocalInfile",
                        "allowLoadLocalInfileInPath");
    }

    @Test
    void disablingTheLoadDataFastPathStopsInjectingTheProperty() {
        SyncProperties properties = new SyncProperties();
        properties.setMysqlLoadDataBaseline(false);
        DataSourceManager manager = new DataSourceManager(null, null, properties);
        assertThat(manager.connectionProperties(config(DatabaseType.MYSQL)))
                .doesNotContainKeys("allowLoadLocalInfile",
                        "allowLoadLocalInfileInPath");
    }
}
