package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * CDC 目标提交开销的 A/B 基准：同样 2 万行，按「每行一个事务」与「每 N 行一个事务」
 * 写入 PostgreSQL，量化分组提交（把多个源事务合成一次目标提交）能省下多少。
 * 结果只打印，不与机器速度绑定。
 * 显式运行：{@code mvn test -Dtest=CdcGroupCommitBenchmarkIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class CdcGroupCommitBenchmarkIT {

    private static final int ROWS = 20_000;

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("groupcommit")
                    .withUsername("jync")
                    .withPassword("jync");

    @Test
    void oneCommitPerRowVersusBatchedCommits() throws Exception {
        long perRow = run(1);
        long per16 = run(16);
        long per200 = run(200);

        System.out.println("[cdc group-commit benchmark] rows=" + ROWS
                + " commitPerRow=" + perRow + "ms"
                + " commitPer16=" + per16 + "ms"
                + " commitPer200=" + per200 + "ms"
                + " speedup16=" + String.format(java.util.Locale.ROOT, "%.2f",
                        perRow / (double) Math.max(1, per16))
                + " speedup200=" + String.format(java.util.Locale.ROOT, "%.2f",
                        perRow / (double) Math.max(1, per200)));
    }

    private long run(int rowsPerCommit) throws Exception {
        try (Connection conn = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS commit_bench");
            st.execute("CREATE TABLE commit_bench (id BIGINT PRIMARY KEY, v TEXT)");
        }
        try (Connection conn = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword())) {
            conn.setAutoCommit(false);
            long started = System.nanoTime();
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO commit_bench (id, v) VALUES (?, ?)"
                            + " ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v")) {
                for (int i = 0; i < ROWS; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "row-" + i);
                    ps.addBatch();
                    if ((i + 1) % rowsPerCommit == 0) {
                        ps.executeBatch();
                        conn.commit();
                    }
                }
            }
            conn.commit();
            return (System.nanoTime() - started) / 1_000_000L;
        }
    }
}
