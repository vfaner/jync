package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.MySqlDialect;
import com.qqmu.jync.service.monitor.CursorStrategy;

/**
 * 存量 MySQL 数据的零日期哨兵：{@code '0000-00-00'} 在 getDate/getTimestamp 上直接抛
 * "Zero date value prohibited"，但 getString 可以原样取回。水位路径应保留字面量（最小
 * 可能边界），并以文本形式绑回服务端——MySQL 对比时按字符串强转日期。
 *
 * <p>显式运行：{@code mvn test -Dtest=MySqlZeroDateWatermarkIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class MySqlZeroDateWatermarkIT {

    @Container
    @SuppressWarnings("resource")
    private static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("jync")
                    .withUsername("jync")
                    .withPassword("jync");

    private static Connection connect() throws Exception {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), "jync", "jync");
    }

    @Test
    void zeroDateWatermarksAreCarriedAsLiteralsAndBindBack() throws Exception {
        MySqlDialect dialect = new MySqlDialect();
        try (Connection conn = connect();
             Statement st = conn.createStatement()) {
            // Strict mode rejects zero dates on INSERT; legacy servers did not enforce it.
            st.execute("SET SESSION sql_mode=''");
            st.execute("CREATE TABLE z (id INT PRIMARY KEY, d DATE, dt DATETIME)");
            st.execute("INSERT INTO z VALUES (1, '0000-00-00', '0000-00-00 00:00:00')");

            String dateLiteral;
            try (ResultSet rs = st.executeQuery("SELECT MAX(d) FROM z")) {
                rs.next();
                Object value = DataSyncService.readWatermarkValue(rs,
                        CursorStrategy.timestamp("d", Types.DATE, "test"), "date",
                        DatabaseType.MYSQL);
                dateLiteral = JdbcRowMapper.cursorToString(value);
            }
            assertThat(dateLiteral).isEqualTo("0000-00-00");
            assertThat(JdbcRowMapper.cursorFromString(dateLiteral, Types.DATE))
                    .isEqualTo("0000-00-00");
            String datePlaceholder = dialect.comparisonPlaceholder(Types.DATE, dateLiteral);
            try (var ps = conn.prepareStatement(
                    "SELECT COUNT(*) FROM z WHERE d <= " + datePlaceholder)) {
                JdbcRowMapper.bindParameter(ps, 1, dateLiteral, dialect);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    assertThat(rs.getInt(1)).isEqualTo(1);
                }
            }

            String timestampLiteral;
            try (ResultSet rs = st.executeQuery("SELECT MAX(dt) FROM z")) {
                rs.next();
                Object value = DataSyncService.readWatermarkValue(rs,
                        CursorStrategy.timestamp("dt", Types.TIMESTAMP, "test"), "datetime",
                        DatabaseType.MYSQL);
                timestampLiteral = JdbcRowMapper.cursorToString(value);
            }
            assertThat(timestampLiteral).isEqualTo("0000-00-00 00:00:00");
            assertThat(JdbcRowMapper.cursorFromString(timestampLiteral, Types.TIMESTAMP))
                    .isEqualTo("0000-00-00 00:00:00");
            String timestampPlaceholder =
                    dialect.comparisonPlaceholder(Types.TIMESTAMP, timestampLiteral);
            try (var ps = conn.prepareStatement(
                    "SELECT COUNT(*) FROM z WHERE dt <= " + timestampPlaceholder)) {
                JdbcRowMapper.bindParameter(ps, 1, timestampLiteral, dialect);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    assertThat(rs.getInt(1)).isEqualTo(1);
                }
            }
        }
    }
}
