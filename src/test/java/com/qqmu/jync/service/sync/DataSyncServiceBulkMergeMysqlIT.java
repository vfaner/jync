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
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.service.converter.MySqlDialect;

/**
 * 非空目标暂存合并的 MySQL 真库验收：CTAS 从目标克隆列、批量 INSERT 进暂存、
 * 一条 {@code INSERT ... ON DUPLICATE KEY UPDATE} 合并，冲突行更新、新行插入。
 * 显式运行：{@code mvn test -Dtest=DataSyncServiceBulkMergeMysqlIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class DataSyncServiceBulkMergeMysqlIT {

    @Container
    private static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("mergeit")
                    .withUsername("jync")
                    .withPassword("jync");

    private final MySqlDialect dialect = new MySqlDialect();

    @Test
    void aStagedBatchMergesIntoANonEmptyTarget() throws Exception {
        try (Connection conn = DriverManager.getConnection(MYSQL.getJdbcUrl(),
                MYSQL.getUsername(), MYSQL.getPassword());
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE orders (id INT PRIMARY KEY, order_no VARCHAR(32)"
                    + " NOT NULL, amount DECIMAL(12,2) NOT NULL)");
            st.execute("INSERT INTO orders VALUES (1, 'OLD-1', 10), (2, 'OLD-2', 20)");

            String stage = "jync_stage_1_test_1";
            st.execute(DataSyncService.stagingCreateSql(dialect, null, stage, "orders",
                    List.of("id", "order_no", "amount")));

            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO `" + stage + "` (`id`, `order_no`, `amount`)"
                            + " VALUES (?, ?, ?)")) {
                addRow(ps, 1, "NEW-1", "11.00");
                addRow(ps, 2, "NEW-2", "22.00");
                addRow(ps, 3, "NEW-3", "33.00");
                ps.executeBatch();
            }

            st.execute(DataSyncService.stagingMergeSql(dialect, null, "orders", stage,
                    List.of("id", "order_no", "amount"), List.of("id")));

            try (ResultSet rs = st.executeQuery(
                    "SELECT id, order_no, amount FROM orders ORDER BY id")) {
                List<String> rows = new ArrayList<>();
                while (rs.next()) {
                    rows.add(rs.getInt(1) + "|" + rs.getString(2) + "|"
                            + rs.getBigDecimal(3).toPlainString());
                }
                assertThat(rows).containsExactly(
                        "1|NEW-1|11.00", "2|NEW-2|22.00", "3|NEW-3|33.00");
            }
            st.execute("DROP TABLE `" + stage + "`");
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
