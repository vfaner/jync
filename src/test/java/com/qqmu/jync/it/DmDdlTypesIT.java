package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.converter.OracleDialect;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;

/**
 * Real DM8: MySQL-shaped metadata becomes DM's own type spellings — INT/BIGINT/SMALLINT/
 * TINYINT/VARCHAR instead of NUMBER/VARCHAR2 — and the generated DDL executes on DM with
 * values (CJK included) round-tripping through the created table.
 *
 * <pre>
 * JYNC_DM_IT_URL=jdbc:dm://host:5236?schema=SYSDBA \
 * JYNC_DM_IT_USER=SYSDBA JYNC_DM_IT_PASSWORD=... \
 * [JYNC_DM_IT_SCHEMA=SYSDBA] mvn -q test -Dtest=DmDdlTypesIT
 * </pre>
 */
@EnabledIfEnvironmentVariable(named = "JYNC_DM_IT_URL", matches = ".+")
class DmDdlTypesIT {

    private static final String TABLE = "JYNC_DDL_IT";

    @Test
    void mysqlShapedMetadataCreatesNativeDmTypes() throws Exception {
        String url = System.getenv("JYNC_DM_IT_URL");
        String user = envOrDefault("JYNC_DM_IT_USER", "SYSDBA");
        String password = System.getenv("JYNC_DM_IT_PASSWORD");
        assumeTrue(password != null && !password.isBlank(), "JYNC_DM_IT_PASSWORD is required");
        String schema = System.getenv("JYNC_DM_IT_SCHEMA");

        SqlDialect dm = new SqlDialectFactory(
                List.of(new OracleDialect(), new GenericSqlDialect()), new GenericSqlDialect())
                .forType(DatabaseType.DM, 11);
        String create = dm.getCreateTableSql(table(), schema, TABLE, DatabaseType.MYSQL);

        assertThat(create).contains("\"ID\" BIGINT")
                .contains("\"N\" INT")
                .contains("\"S\" SMALLINT")
                .contains("\"T1\" TINYINT")
                .contains("\"NAME\" VARCHAR(50 CHAR)")
                .contains("\"WIDE\" CLOB")
                .contains("\"AMOUNT\" DECIMAL(10,2)")
                .contains("\"CREATED\" TIMESTAMP")
                .doesNotContain("NUMBER")
                .doesNotContain("VARCHAR2");

        try (Connection conn = DriverManager.getConnection(url, user, password)) {
            conn.setAutoCommit(true);
            executeQuietly(conn, "DROP TABLE " + qualified(schema, TABLE));
            try {
                execute(conn, create);
                execute(conn, "INSERT INTO " + qualified(schema, TABLE)
                        + "(\"ID\",\"N\",\"S\",\"T1\",\"NAME\",\"WIDE\",\"AMOUNT\",\"CREATED\")"
                        + " VALUES (1,42,7,3,'中文名称',REPEAT('x',3000),12.34,"
                        + "TIMESTAMP '2026-12-08 10:00:00')");

                try (Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery("SELECT \"NAME\", LENGTH(\"WIDE\"),"
                             + " \"AMOUNT\", \"N\" FROM " + qualified(schema, TABLE))) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getString(1)).isEqualTo("中文名称");
                    assertThat(rs.getInt(2)).isEqualTo(3000);
                    assertThat(rs.getBigDecimal(3)).isEqualByComparingTo("12.34");
                    assertThat(rs.getInt(4)).isEqualTo(42);
                }
            } finally {
                executeQuietly(conn, "DROP TABLE " + qualified(schema, TABLE));
            }
        }
    }

    private static String qualified(String schema, String table) {
        return schema == null || schema.isBlank() ? "\"" + table + "\""
                : "\"" + schema + "\".\"" + table + "\"";
    }

    private static void execute(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static void executeQuietly(Connection conn, String sql) {
        try {
            execute(conn, sql);
        } catch (SQLException ignored) {
            // absent table is the expected first state
        }
    }

    private static String envOrDefault(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static TableMeta table() {
        TableMeta table = new TableMeta();
        table.setName(TABLE);
        List<ColumnMeta> columns = new ArrayList<>();
        ColumnMeta id = column("id", Types.BIGINT, "BIGINT", 19, 0);
        id.setNullable(false);
        id.setPrimaryKey(true);
        id.setAutoIncrement(true);
        columns.add(id);
        columns.add(column("n", Types.INTEGER, "INT", 10, 0));
        columns.add(column("s", Types.SMALLINT, "SMALLINT", 5, 0));
        columns.add(column("t1", Types.TINYINT, "TINYINT", 3, 0));
        columns.add(column("name", Types.VARCHAR, "VARCHAR", 50, 0));
        columns.add(column("wide", Types.VARCHAR, "VARCHAR", 4000, 0));
        ColumnMeta amount = column("amount", Types.DECIMAL, "DECIMAL", 10, 2);
        columns.add(amount);
        columns.add(column("created", Types.TIMESTAMP, "TIMESTAMP", 0, 0));
        table.setColumns(columns);
        table.setPrimaryKeys(List.of("id"));
        return table;
    }

    private static ColumnMeta column(String name, int jdbcType, String typeName, int size,
                                     int scale) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(jdbcType);
        column.setTypeName(typeName);
        column.setSize(size);
        column.setDecimalDigits(scale);
        column.setNullable(true);
        return column;
    }
}
