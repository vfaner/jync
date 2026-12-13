package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.testcontainers.containers.MSSQLServerContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.service.sync.SqlServerBulkCopyBridge;

/**
 * SQL Server 基线快路径的真库验收。mssql 镜像只有 amd64：ARM 开发机跳过，x86 的
 * CI/linux 上运行。显式运行：{@code mvn test -Dtest=SqlServerBulkCopyIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
@EnabledOnOs(architectures = {"x86_64", "amd64"})
class SqlServerBulkCopyIT {

    @Container
    @SuppressWarnings("resource")
    private static final MSSQLServerContainer<?> MSSQL =
            new MSSQLServerContainer<>(DockerImageName.parse("mcr.microsoft.com/mssql/server:2022-latest"))
                    .acceptLicense();

    @Test
    void bufferedRowsLandThroughBulkCopyIncludingUnicodeAndNulls() throws Exception {
        try (Connection conn = DriverManager.getConnection(MSSQL.getJdbcUrl(),
                MSSQL.getUsername(), MSSQL.getPassword())) {
            assertThat(SqlServerBulkCopyBridge.available(conn)).isTrue();
            try (Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE dbo.t(id INT PRIMARY KEY, name NVARCHAR(50), "
                        + "bin VARBINARY(8), note NVARCHAR(50), amt DECIMAL(18,2), "
                        + "ts DATETIME2(3))");
            }
            List<String> columns = List.of("id", "name", "bin", "note", "amt", "ts");
            Map<String, Integer> types = Map.of("id", Types.INTEGER, "name", Types.NVARCHAR,
                    "bin", Types.VARBINARY, "note", Types.NVARCHAR,
                    "amt", Types.DECIMAL, "ts", Types.TIMESTAMP);
            // TDS column metadata comes from these; 0/0 on amt/ts would truncate the
            // decimal and drop the datetime fraction.
            Map<String, int[]> precisionScale = Map.of(
                    "id", new int[]{10, 0}, "name", new int[]{50, 0},
                    "bin", new int[]{8, 0}, "note", new int[]{50, 0},
                    "amt", new int[]{18, 2}, "ts", new int[]{3, 3});
            Map<String, Object> one = new LinkedHashMap<>();
            one.put("id", 1);
            one.put("name", "中文,with\"quote");
            one.put("bin", new byte[]{1, 2});
            one.put("note", null);
            one.put("amt", new java.math.BigDecimal("1234.56"));
            one.put("ts", java.sql.Timestamp.valueOf("2026-12-11 10:20:30.123"));
            Map<String, Object> two = new LinkedHashMap<>();
            two.put("id", 2);
            two.put("name", "");
            two.put("bin", null);
            two.put("note", "x");
            two.put("amt", null);
            two.put("ts", null);
            SqlServerBulkCopyBridge.bulkCopyRows(conn, "[dbo].[t]", columns, types,
                    precisionScale, List.of(one, two), 60, false, false);
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT COUNT(*), SUM(CASE WHEN note IS NULL THEN 1 ELSE 0 END) FROM dbo.t")) {
                rs.next();
                assertThat(rs.getLong(1)).isEqualTo(2);
                assertThat(rs.getLong(2)).isEqualTo(1);
            }
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT name, amt, ts FROM dbo.t WHERE id = 1")) {
                rs.next();
                assertThat(rs.getString(1)).isEqualTo("中文,with\"quote");
                assertThat(rs.getBigDecimal(2)).isEqualByComparingTo("1234.56");
                assertThat(rs.getTimestamp(3))
                        .isEqualTo(java.sql.Timestamp.valueOf("2026-12-11 10:20:30.123"));
            }
        }
    }
}
