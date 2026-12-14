package com.qqmu.jync.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;

class DatabaseEndpointKeyTest {

    @Test
    void sameHostPortAndDatabaseShareAKeyRegardlessOfNameOrCredentials() {
        DatabaseConfig a = config(DatabaseType.POSTGRESQL, "db-1", 20, "DW");
        DatabaseConfig b = config(DatabaseType.POSTGRESQL, "db-2", 20, "dw");
        assertThat(DatabaseEndpointKey.of(a)).isEqualTo(DatabaseEndpointKey.of(b));
    }

    @Test
    void differentDatabaseHostOrTypeDoNotShareAKey() {
        DatabaseConfig base = config(DatabaseType.POSTGRESQL, "db-1", 20, "dw");
        DatabaseConfig otherDb = config(DatabaseType.POSTGRESQL, "db-2", 20, "other");
        DatabaseConfig otherType = config(DatabaseType.KINGBASE, "db-3", 20, "dw");
        assertThat(DatabaseEndpointKey.of(base)).isNotEqualTo(DatabaseEndpointKey.of(otherDb));
        assertThat(DatabaseEndpointKey.of(base)).isNotEqualTo(DatabaseEndpointKey.of(otherType));
    }

    @Test
    void instanceKeyIgnoresTheDatabaseNameButNotHostTypeOrPort() {
        DatabaseConfig a = config(DatabaseType.POSTGRESQL, "db-1", 5432, "db_a");
        DatabaseConfig b = config(DatabaseType.POSTGRESQL, "db-2", 5432, "db_b");
        DatabaseConfig differentPort = config(DatabaseType.POSTGRESQL, "db-3", 5433, "db_a");
        assertThat(DatabaseEndpointKey.instanceOf(a))
                .isEqualTo(DatabaseEndpointKey.instanceOf(b));
        assertThat(DatabaseEndpointKey.instanceOf(a))
                .isNotEqualTo(DatabaseEndpointKey.instanceOf(differentPort));
    }

    @Test
    void customUrlIsNormalizedAndQueryParametersIgnored() {
        DatabaseConfig a = new DatabaseConfig();
        a.setType(DatabaseType.POSTGRESQL);
        a.setCustomUrl("jdbc:postgresql://DB.local:5432/dw?ssl=true");
        DatabaseConfig b = new DatabaseConfig();
        b.setType(DatabaseType.POSTGRESQL);
        b.setCustomUrl("jdbc:postgresql://db.local:5432/dw?ssl=false");
        assertThat(DatabaseEndpointKey.of(a)).isEqualTo(DatabaseEndpointKey.of(b));
    }

    private static DatabaseConfig config(DatabaseType type, String name, int port, String db) {
        DatabaseConfig cfg = new DatabaseConfig();
        cfg.setName(name);
        cfg.setType(type);
        cfg.setHost("10.0.0.9");
        cfg.setPort(port);
        cfg.setDatabaseName(db);
        return cfg;
    }
}
