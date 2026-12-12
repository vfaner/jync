package com.qqmu.jync.service.connection;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;

/**
 * pgjdbc sends each statement of a batch on its own round trip unless the URL asks for
 * {@code reWriteBatchedInserts}, which folds a batch into multi-row VALUES inserts — the
 * same lever Connector/J's rewrite gives MySQL targets. Every pgjdbc-derived preset
 * (including the Kingbase / openGauss / HighGo forks, which ignore unknown properties at
 * worst) carries the flag so a PostgreSQL-family target is not silently row-by-row.
 */
class PgBatchRewriteUrlTest {

    private final DataSourceManager manager =
            new DataSourceManager(null, null, new SyncProperties());

    private static DatabaseConfig config(DatabaseType type) {
        DatabaseConfig c = new DatabaseConfig();
        c.setName("target");
        c.setType(type);
        c.setHost("db");
        c.setPort(type.getDefaultPort());
        c.setDatabaseName("shop");
        return c;
    }

    @Test
    void everyPostgresWirePresetAsksPgjdbcToRewriteBatches() {
        for (DatabaseType type : new DatabaseType[] {
                DatabaseType.POSTGRESQL, DatabaseType.OPENGAUSS, DatabaseType.GAUSSDB,
                DatabaseType.KINGBASE, DatabaseType.RASESQL, DatabaseType.SEABOXSQL,
                DatabaseType.HIGHGO, DatabaseType.VASTBASE}) {
            String url = manager.buildJdbcUrl(config(type));
            assertThat(url).as(type.name()).contains("reWriteBatchedInserts=true");
            assertThat(url.split("reWriteBatchedInserts", -1)).as(type.name()).hasSize(2);
        }
    }
}
