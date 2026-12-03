package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import com.zaxxer.hikari.HikariDataSource;

class ProjectTargetKindBackfillTest {

    private static String url() {
        return "jdbc:h2:mem:target-kind-" + System.nanoTime()
                + ";MODE=MySQL;DB_CLOSE_DELAY=-1";
    }

    private static void seed(String url) throws Exception {
        try (Connection connection = DriverManager.getConnection(url, "sa", "")) {
            connection.createStatement().execute(
                    "create table project (id bigint primary key, target_kind varchar(16))");
            connection.createStatement().execute(
                    "insert into project values (1, null)");
        }
    }

    private static String targetKind(String url) throws Exception {
        try (Connection connection = DriverManager.getConnection(url, "sa", "");
             var result = connection.createStatement().executeQuery(
                     "select target_kind from project where id = 1")) {
            return result.next() ? result.getString(1) : null;
        }
    }

    @Test
    void fillsLegacyRowsAndIsIdempotent() throws Exception {
        String url = url();
        seed(url);
        JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource(url, "sa", ""));
        ProjectTargetKindBackfill backfill = new ProjectTargetKindBackfill(jdbc);

        backfill.run(null);
        backfill.run(null);

        assertThat(targetKind(url)).isEqualTo("JDBC");
    }

    /**
     * The explicit auto-commit in the runner is what keeps the backfill from being rolled back
     * on a pool configured with auto-commit disabled (the PostgreSQL oid workaround).
     */
    @Test
    void commitsEvenWhenThePoolDisablesAutoCommit() throws Exception {
        String url = url();
        seed(url);
        HikariDataSource dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(url);
        dataSource.setUsername("sa");
        dataSource.setAutoCommit(false);
        dataSource.setMaximumPoolSize(1);
        try {
            new ProjectTargetKindBackfill(new JdbcTemplate(dataSource)).run(null);
        } finally {
            dataSource.close();
        }

        assertThat(targetKind(url)).isEqualTo("JDBC");
    }
}
