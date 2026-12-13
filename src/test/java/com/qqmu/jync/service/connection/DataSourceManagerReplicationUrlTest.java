package com.qqmu.jync.service.connection;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * pgjdbc needs BOTH {@code replication=database} and an assumed server version >= 9.4 in
 * the startup packet; without the latter the driver silently omits the replication
 * parameter and the server parses {@code START_REPLICATION} as SQL.
 */
class DataSourceManagerReplicationUrlTest {

    @Test
    void addsBothReplicationStartupProperties() {
        assertThat(DataSourceManager.replicationUrl(
                "jdbc:postgresql://h:5432/db"))
                .isEqualTo("jdbc:postgresql://h:5432/db"
                        + "?replication=database&assumeMinServerVersion=9.4");
        assertThat(DataSourceManager.replicationUrl(
                "jdbc:postgresql://h:5432/db?ssl=false"))
                .isEqualTo("jdbc:postgresql://h:5432/db?ssl=false"
                        + "&replication=database&assumeMinServerVersion=9.4");
    }

    @Test
    void keepsOperatorProvidedValues() {
        String url = "jdbc:postgresql://h:5432/db?replication=true"
                + "&assumeMinServerVersion=12";
        assertThat(DataSourceManager.replicationUrl(url)).isEqualTo(url);
        // Only the missing property is added.
        assertThat(DataSourceManager.replicationUrl(
                "jdbc:postgresql://h:5432/db?assumeMinServerVersion=11"))
                .endsWith("&replication=database");
    }
}
