package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MSSQLServerContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * mssql-jdbc statement pooling A/B: CDC prepares one statement per source transaction on a
 * connection; with {@code disableStatementPooling=false&statementPoolingCacheSize=50} the
 * driver reuses the server-side handle instead of re-preparing every time. Results are
 * printed, not asserted against machine speed.
 * Explicit run: {@code mvn test -Dtest=SqlServerStatementPoolBenchmarkIT}.
 */
@Testcontainers(disabledWithoutDocker = true)
class SqlServerStatementPoolBenchmarkIT {

    private static final int TX = 1_000;

    @Container
    private static final MSSQLServerContainer<?> MSSQL =
            new MSSQLServerContainer<>(DockerImageName.parse(
                    "mcr.microsoft.com/mssql/server:2022-latest")).acceptLicense();

    @Test
    void pooledStatementsVersusTheDefault() throws Exception {
        try (Connection conn = open(); Statement st = conn.createStatement()) {
            st.execute("IF OBJECT_ID(N'dbo.pool_bench', N'U') IS NOT NULL"
                    + " DROP TABLE dbo.pool_bench");
            st.execute("CREATE TABLE dbo.pool_bench (id INT PRIMARY KEY, v NVARCHAR(100))");
            for (int i = 0; i < TX; i++) {
                st.execute("INSERT INTO dbo.pool_bench VALUES (" + i + ", 'x')");
            }
        }
        long plain = run(MSSQL.getJdbcUrl());
        long pooled = run(MSSQL.getJdbcUrl()
                + ";disableStatementPooling=false;statementPoolingCacheSize=50");
        System.out.println("[mssql statement-pool benchmark] tx=" + TX
                + " default=" + plain + "ms pooled=" + pooled + "ms");
        assertThat(plain).isPositive();
        assertThat(pooled).isPositive();
    }

    /** One prepared UPDATE + commit per transaction, exactly the CDC apply shape. */
    private long run(String url) throws Exception {
        try (Connection c = open(url)) {
            c.setAutoCommit(false);
            long started = System.nanoTime();
            for (int i = 0; i < TX; i++) {
                try (PreparedStatement ps = c.prepareStatement(
                        "UPDATE dbo.pool_bench SET v = ? WHERE id = ?")) {
                    ps.setNString(1, "v" + i);
                    ps.setInt(2, i);
                    ps.executeUpdate();
                }
                c.commit();
            }
            return (System.nanoTime() - started) / 1_000_000L;
        }
    }

    private static Connection open() throws Exception {
        return DriverManager.getConnection(MSSQL.getJdbcUrl(),
                MSSQL.getUsername(), MSSQL.getPassword());
    }

    private static Connection open(String url) throws Exception {
        return DriverManager.getConnection(url, MSSQL.getUsername(), MSSQL.getPassword());
    }
}
