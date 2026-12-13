package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.KingbaseDialect;

/**
 * KingbaseES V9（PostgreSQL 兼容模式）的真库验收：UNLOGGED CTAS + COPY 进暂存 +
 * {@code ON CONFLICT} 合并。镜像只有 amd64，这里显式指定平台以便在 arm64 主机上通过
 * Docker 模拟运行。显式运行：{@code mvn test -Dtest=DataSyncServiceBulkMergeKingbaseIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class DataSyncServiceBulkMergeKingbaseIT {

    @Container
    @SuppressWarnings("resource")
    private static final GenericContainer<?> KINGBASE =
            new GenericContainer<>(
                    DockerImageName.parse("docker.1ms.run/if010/kingbase:v009r001c001b0025"))
                    .withCreateContainerCmdModifier(cmd -> cmd.withPlatform("linux/amd64"))
                    .withEnv("PASSWORD", "jync123456")
                    .withEnv("DB_USER", "system")
                    .withEnv("DB_MODE", "pg")
                    .withEnv("ENABLE_CI", "no")
                    .withExposedPorts(54321)
                    .waitingFor(Wait.forListeningPort())
                    .withStartupTimeout(java.time.Duration.ofSeconds(300));

    private final KingbaseDialect dialect = new KingbaseDialect();

    @Test
    void aStagedCopyMergesIntoANonEmptyTarget() throws Exception {
        String url = "jdbc:kingbase8://" + KINGBASE.getHost() + ":"
                + KINGBASE.getMappedPort(54321) + "/test";
        try (Connection conn = DriverManager.getConnection(url, "system", "jync123456");
             Statement st = conn.createStatement()) {
            assertThat(PgCopyBridge.available(conn, DatabaseType.KINGBASE)).isTrue();
            conn.setAutoCommit(false);
            st.execute("CREATE TABLE \"ORDERS\" (\"ID\" bigint PRIMARY KEY,"
                    + " \"ORDER_NO\" text NOT NULL, \"AMOUNT\" numeric(12,2) NOT NULL)");
            st.execute("INSERT INTO \"ORDERS\" VALUES (1, 'OLD-1', 10)");
            st.execute("INSERT INTO \"ORDERS\" VALUES (2, 'OLD-2', 20)");

            String stage = "JY_STG_1_TEST";
            st.execute(DataSyncService.stagingCreateSql(dialect, null, stage, "ORDERS",
                    List.of("ID", "ORDER_NO", "AMOUNT")));

            List<byte[]> lines = new ArrayList<>();
            lines.add(row(1, "NEW-1", "11.00"));
            lines.add(row(2, "NEW-2", "22.00"));
            lines.add(row(3, "NEW-3", "33.00"));
            PgCopyBridge.copyInCsv(conn, "COPY \"" + stage
                    + "\" (\"ID\", \"ORDER_NO\", \"AMOUNT\") FROM STDIN CSV", lines);

            st.execute(DataSyncService.stagingMergeSql(dialect, null, "ORDERS", stage,
                    List.of("ID", "ORDER_NO", "AMOUNT"), List.of("ID")));
            conn.commit();

            try (ResultSet rs = st.executeQuery(
                    "SELECT \"ID\", \"ORDER_NO\", \"AMOUNT\" FROM \"ORDERS\" ORDER BY \"ID\"")) {
                List<String> rows = new ArrayList<>();
                while (rs.next()) {
                    rows.add(rs.getLong(1) + "|" + rs.getString(2) + "|"
                            + rs.getBigDecimal(3).setScale(2).toPlainString());
                }
                assertThat(rows).containsExactly(
                        "1|NEW-1|11.00", "2|NEW-2|22.00", "3|NEW-3|33.00");
            }
            st.execute("DROP TABLE \"" + stage + "\"");
            conn.commit();
        }
    }

    private static byte[] row(long id, String orderNo, String amount) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", id);
        row.put("ORDER_NO", orderNo);
        row.put("AMOUNT", new BigDecimal(amount));
        Map<String, Integer> types = Map.of(
                "ID", Types.BIGINT, "ORDER_NO", Types.VARCHAR, "AMOUNT", Types.DECIMAL);
        return PgCopyRenderer.renderRow(row, List.of("ID", "ORDER_NO", "AMOUNT"), types);
    }
}
