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
                        + "bin VARBINARY(8), note NVARCHAR(50))");
            }
            List<String> columns = List.of("id", "name", "bin", "note");
            Map<String, Integer> types = Map.of("id", Types.INTEGER, "name", Types.NVARCHAR,
                    "bin", Types.VARBINARY, "note", Types.NVARCHAR);
            Map<String, Object> one = new LinkedHashMap<>();
            one.put("id", 1);
            one.put("name", "中文,with\"quote");
            one.put("bin", new byte[]{1, 2});
            one.put("note", null);
            Map<String, Object> two = new LinkedHashMap<>();
            two.put("id", 2);
            two.put("name", "");
            two.put("bin", null);
            two.put("note", "x");
            SqlServerBulkCopyBridge.bulkCopyRows(conn, "[dbo].[t]", columns, types,
                    List.of(one, two));
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT COUNT(*), SUM(CASE WHEN note IS NULL THEN 1 ELSE 0 END) FROM dbo.t")) {
                rs.next();
                assertThat(rs.getLong(1)).isEqualTo(2);
                assertThat(rs.getLong(2)).isEqualTo(1);
            }
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT name FROM dbo.t WHERE id = 1")) {
                rs.next();
                assertThat(rs.getString(1)).isEqualTo("中文,with\"quote");
            }
        }
    }
}
