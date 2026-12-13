package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.service.converter.OracleDialect;

/**
 * 达梦 DM8 的暂存合并真库验收：CTAS + 批量 INSERT + {@code MERGE}。DM 与 Oracle 同族，
 * SQL 形状复用 Oracle 方言；镜像为 amd64，这里显式指定平台以便在 arm64 主机上模拟运行。
 * 显式运行：{@code mvn test -Dtest=DataSyncServiceBulkMergeDmIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class DataSyncServiceBulkMergeDmIT {

    @Container
    @SuppressWarnings("resource")
    private static final GenericContainer<?> DM =
            new GenericContainer<>(DockerImageName.parse("xuxuclassmate/dameng:latest"))
                    .withCreateContainerCmdModifier(cmd -> cmd.withPlatform("linux/amd64"))
                    .withEnv("SYSDBA_PWD", "SYSDBA001")
                    .withExposedPorts(5236)
                    .waitingFor(Wait.forListeningPort())
                    .withStartupTimeout(java.time.Duration.ofSeconds(300));

    private final OracleDialect dialect = new OracleDialect();

    @Test
    void aStagedBatchMergesIntoANonEmptyTarget() throws Exception {
        String url = "jdbc:dm://" + DM.getHost() + ":" + DM.getMappedPort(5236);
        try (Connection conn = DriverManager.getConnection(url, "SYSDBA", "SYSDBA001");
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE \"ORDERS\" (\"ID\" BIGINT PRIMARY KEY,"
                    + " \"ORDER_NO\" VARCHAR(32) NOT NULL,"
                    + " \"AMOUNT\" DECIMAL(12,2) NOT NULL)");
            st.execute("INSERT INTO \"ORDERS\" VALUES (1, 'OLD-1', 10)");
            st.execute("INSERT INTO \"ORDERS\" VALUES (2, 'OLD-2', 20)");

            String stage = "JY_STG_1_TEST";
            st.execute(DataSyncService.stagingCreateSql(dialect, null, stage, "ORDERS",
                    List.of("ID", "ORDER_NO", "AMOUNT")));

            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO \"" + stage + "\" (\"ID\", \"ORDER_NO\", \"AMOUNT\")"
                            + " VALUES (?, ?, ?)")) {
                addRow(ps, 1, "NEW-1", "11.00");
                addRow(ps, 2, "NEW-2", "22.00");
                addRow(ps, 3, "NEW-3", "33.00");
                ps.executeBatch();
            }

            st.execute(DataSyncService.stagingMergeSql(dialect, null, "ORDERS", stage,
                    List.of("ID", "ORDER_NO", "AMOUNT"), List.of("ID")));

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
        }
    }

    private static void addRow(PreparedStatement ps, int id, String orderNo, String amount)
            throws Exception {
        ps.setInt(1, id);
        ps.setString(2, orderNo);
        ps.setBigDecimal(3, new BigDecimal(amount));
        ps.addBatch();
    }
}
