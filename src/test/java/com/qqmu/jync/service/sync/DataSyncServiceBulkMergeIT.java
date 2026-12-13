package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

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
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.service.converter.PostgresqlDialect;

/**
 * 非空目标暂存合并的真库验收：UNLOGGED 暂存表从目标克隆列、COPY 进暂存、
 * 一条 {@code INSERT ... ON CONFLICT} 合并，冲突行更新、新行插入。
 * 显式运行：{@code mvn test -Dtest=DataSyncServiceBulkMergeIT}；没有 Docker 时整类跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
class DataSyncServiceBulkMergeIT {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("mergeit")
                    .withUsername("jync")
                    .withPassword("jync");

    private final PostgresqlDialect dialect = new PostgresqlDialect();

    @Test
    void aStagedCopyMergesIntoANonEmptyTarget() throws Exception {
        try (Connection conn = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement st = conn.createStatement()) {
            conn.setAutoCommit(false);
            st.execute("CREATE TABLE orders (id INT PRIMARY KEY, order_no TEXT NOT NULL,"
                    + " amount NUMERIC(12,2) NOT NULL)");
            st.execute("INSERT INTO orders VALUES (1, 'OLD-1', 10), (2, 'OLD-2', 20)");

            String stage = "jync_stage_1_test_1";
            st.execute(DataSyncService.stagingCreateSql(dialect, "public", stage,
                    "orders", List.of("id", "order_no", "amount")));

            List<byte[]> lines = new ArrayList<>();
            lines.add(row(1, "NEW-1", "11.00"));
            lines.add(row(2, "NEW-2", "22.00"));
            lines.add(row(3, "NEW-3", "33.00"));
            PgCopyBridge.copyInCsv(conn, "COPY public." + stage
                    + " (id, order_no, amount) FROM STDIN CSV", lines);

            st.execute(DataSyncService.stagingMergeSql(dialect, "public", "orders", stage,
                    List.of("id", "order_no", "amount"), List.of("id")));
            conn.commit();

            try (ResultSet rs = st.executeQuery(
                    "SELECT id, order_no, amount::text FROM orders ORDER BY id")) {
                List<String> rows = new ArrayList<>();
                while (rs.next()) {
                    rows.add(rs.getInt(1) + "|" + rs.getString(2) + "|" + rs.getString(3));
                }
                assertThat(rows).containsExactly(
                        "1|NEW-1|11.00", "2|NEW-2|22.00", "3|NEW-3|33.00");
            }
            st.execute("DROP TABLE " + stage);
            conn.commit();
        }
    }

    private static byte[] row(int id, String orderNo, String amount) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("order_no", orderNo);
        row.put("amount", new java.math.BigDecimal(amount));
        Map<String, Integer> types = Map.of(
                "id", Types.INTEGER, "order_no", Types.VARCHAR, "amount", Types.DECIMAL);
        return PgCopyRenderer.renderRow(row, List.of("id", "order_no", "amount"), types);
    }
}
