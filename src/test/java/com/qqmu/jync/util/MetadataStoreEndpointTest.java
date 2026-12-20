package com.qqmu.jync.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;

class MetadataStoreEndpointTest {

    @Test
    void matchesSameHostAndPortForDifferentDatabases() {
        DatabaseConfig target = config(DatabaseType.MYSQL, "127.0.0.1", 3306);

        assertThat(MetadataStoreEndpoint.sharesInstance(
                "jdbc:mysql://localhost:3306/jync?useSSL=false", target)).isTrue();
    }

    @Test
    void differentPortOrHostIsNotShared() {
        DatabaseConfig target = config(DatabaseType.MYSQL, "127.0.0.1", 3306);

        assertThat(MetadataStoreEndpoint.sharesInstance(
                "jdbc:mysql://localhost:3307/jync", target)).isFalse();
        assertThat(MetadataStoreEndpoint.sharesInstance(
                "jdbc:mysql://db.example.com:3306/jync", target)).isFalse();
    }

    @Test
    void usesTheDatabaseTypeDefaultPortWhenTheConnectionLeavesItBlank() {
        assertThat(MetadataStoreEndpoint.sharesInstance(
                "jdbc:kingbase8://kb:54321/jync",
                config(DatabaseType.KINGBASE, "KB", null))).isTrue();
        assertThat(MetadataStoreEndpoint.sharesInstance(
                "jdbc:dm://dmhost:5236",
                config(DatabaseType.DM, "dmhost", null))).isTrue();
        assertThat(MetadataStoreEndpoint.sharesInstance(
                "jdbc:yasdb://yas:1688/jync",
                config(DatabaseType.YASHANDB, "yas", null))).isTrue();
    }

    @Test
    void parsesOracleServiceUrls() {
        DatabaseConfig oracle = config(DatabaseType.ORACLE, "ora", 1521);

        assertThat(MetadataStoreEndpoint.sharesInstance(
                "jdbc:oracle:thin:@//ora:1521/ORCLPDB1", oracle)).isTrue();
        assertThat(MetadataStoreEndpoint.sharesInstance(
                "jdbc:oracle:thin:@ora:1521:ORCL", oracle)).isTrue();
    }

    @Test
    void parsesCustomUrls() {
        DatabaseConfig target = new DatabaseConfig();
        target.setType(DatabaseType.POSTGRESQL);
        target.setCustomUrl("jdbc:postgresql://DB.LOCAL:5432/app?reWriteBatchedInserts=true");

        assertThat(MetadataStoreEndpoint.sharesInstance(
                "jdbc:postgresql://db.local:5432/jync", target)).isTrue();
    }

    @Test
    void embeddedH2MetadataHasNoNetworkEndpoint() {
        DatabaseConfig target = config(DatabaseType.MYSQL, "localhost", 3306);

        assertThat(MetadataStoreEndpoint.sharesInstance(
                "jdbc:h2:file:./data/jync;MODE=MySQL", target)).isFalse();
    }

    @Test
    void blankOrNullInputsAreNeverShared() {
        DatabaseConfig target = config(DatabaseType.MYSQL, "localhost", 3306);

        assertThat(MetadataStoreEndpoint.sharesInstance(null, target)).isFalse();
        assertThat(MetadataStoreEndpoint.sharesInstance("  ", target)).isFalse();
        assertThat(MetadataStoreEndpoint.sharesInstance(
                "jdbc:mysql://localhost:3306/jync", null)).isFalse();
    }

    private static DatabaseConfig config(DatabaseType type, String host, Integer port) {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(type);
        config.setHost(host);
        config.setPort(port);
        return config;
    }
}
