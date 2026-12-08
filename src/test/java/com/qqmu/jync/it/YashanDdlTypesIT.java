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
 * Real YashanDB: MySQL-shaped metadata becomes Yashan's own type spellings — INT/BIGINT/
 * SMALLINT/TINYINT/VARCHAR instead of NUMBER/VARCHAR2 — and the generated DDL executes on
 * Yashan with CJK text, CLOB and DECIMAL round-tripping.
 *
 * <pre>
 * JYNC_YASHAN_IT_URL=jdbc:yasdb://host:1688/yashandb \
 * JYNC_YASHAN_IT_USER=... JYNC_YASHAN_IT_PASSWORD=... \
 * [JYNC_YASHAN_IT_SCHEMA=SYS] mvn -q test -Dtest=YashanDdlTypesIT
 * </pre>
 */
@EnabledIfEnvironmentVariable(named = "JYNC_YASHAN_IT_URL", matches = ".+")
class YashanDdlTypesIT {

    private static final String TABLE = "JYNC_DDL_IT";

    @Test
    void mysqlShapedMetadataCreatesNativeYashanTypes() throws Exception {
        String url = System.getenv("JYNC_YASHAN_IT_URL");
        String user = System.getenv("JYNC_YASHAN_IT_USER");
        String password = System.getenv("JYNC_YASHAN_IT_PASSWORD");
        String schema = System.getenv("JYNC_YASHAN_IT_SCHEMA");
        assumeTrue(user != null && !user.isBlank()
                && password != null && !password.isBlank(), "user and password are required");

        SqlDialect yashan = new SqlDialectFactory(
                List.of(new OracleDialect(), new GenericSqlDialect()), new GenericSqlDialect())
                .forType(DatabaseType.YASHANDB, 11);
        String create = yashan.getCreateTableSql(table(), schema, TABLE, DatabaseType.MYSQL);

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
                        + " VALUES (1,42,7,3,'中文名称',RPAD('x',3000,'x'),12.34,"
                        + " TIMESTAMP '2026-12-08 10:00:00')");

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

    /**
     * Oracle→Yashan keeps the declarations Yashan really binds (NUMBER/DATE/TIMESTAMP/
     * BINARY_FLOAT) and degrades the three that fail at write/read time (NCHAR, NVARCHAR2,
     * XMLTYPE) to the portable landing.
     */
    @Test
    void oracleShapedMetadataKeepsOnlyTheVerifiedOracleTypes() throws Exception {
        String url = System.getenv("JYNC_YASHAN_IT_URL");
        String user = System.getenv("JYNC_YASHAN_IT_USER");
        String password = System.getenv("JYNC_YASHAN_IT_PASSWORD");
        String schema = System.getenv("JYNC_YASHAN_IT_SCHEMA");
        assumeTrue(user != null && !user.isBlank()
                && password != null && !password.isBlank(), "user and password are required");

        SqlDialect yashan = new SqlDialectFactory(
                List.of(new OracleDialect(), new GenericSqlDialect()), new GenericSqlDialect())
                .forType(DatabaseType.YASHANDB, 11);
        String create = yashan.getCreateTableSql(oracleTable(), schema, TABLE, DatabaseType.ORACLE);

        assertThat(create).contains("\"ID\" NUMBER(19)")
                .contains("\"AMOUNT\" NUMBER(10,2)")
                .contains("\"D\" DATE")
                .contains("\"TS\" TIMESTAMP(6)")
                .contains("\"BF\" BINARY_FLOAT")
                .contains("\"NV\" VARCHAR(50 CHAR)")
                .doesNotContain("NVARCHAR2")
                .doesNotContain("XMLTYPE");

        try (Connection conn = DriverManager.getConnection(url, user, password)) {
            conn.setAutoCommit(true);
            executeQuietly(conn, "DROP TABLE " + qualified(schema, TABLE));
            try {
                execute(conn, create);
                execute(conn, "INSERT INTO " + qualified(schema, TABLE)
                        + "(\"ID\",\"AMOUNT\",\"D\",\"TS\",\"BF\",\"NV\")"
                        + " VALUES (1,12.34,TO_DATE('2026-12-08 12:34:56',"
                        + "'YYYY-MM-DD HH24:MI:SS'),TIMESTAMP '2026-12-08 10:00:00',1.5,'abc')");

                try (Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery("SELECT TO_CHAR(\"D\","
                             + "'YYYY-MM-DD HH24:MI:SS'), \"AMOUNT\", \"NV\" FROM "
                             + qualified(schema, TABLE))) {
                    assertThat(rs.next()).isTrue();
                    // Yashan's DATE keeps the time of day, so the Oracle declaration is
                    // preserved instead of widening to TIMESTAMP.
                    assertThat(rs.getString(1)).isEqualTo("2026-12-08 12:34:56");
                    assertThat(rs.getBigDecimal(2)).isEqualByComparingTo("12.34");
                    assertThat(rs.getString(3)).isEqualTo("abc");
                }
            } finally {
                executeQuietly(conn, "DROP TABLE " + qualified(schema, TABLE));
            }
        }
    }

    private static TableMeta oracleTable() {
        TableMeta table = new TableMeta();
        table.setName(TABLE);
        List<ColumnMeta> columns = new ArrayList<>();
        ColumnMeta id = column("id", Types.NUMERIC, "NUMBER", 19, 0);
        id.setNullable(false);
        id.setPrimaryKey(true);
        columns.add(id);
        columns.add(column("amount", Types.NUMERIC, "NUMBER", 10, 2));
        columns.add(column("d", Types.TIMESTAMP, "DATE", 7, 0));
        columns.add(column("ts", Types.TIMESTAMP, "TIMESTAMP", 11, 6));
        columns.add(column("bf", Types.FLOAT, "BINARY_FLOAT", 0, 0));
        columns.add(column("nv", Types.NVARCHAR, "NVARCHAR2", 50, 0));
        columns.add(column("x", Types.OTHER, "XMLTYPE", 0, 0));
        table.setColumns(columns);
        table.setPrimaryKeys(List.of("id"));
        return table;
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

    private static TableMeta table() {
        TableMeta table = new TableMeta();
        table.setName(TABLE);
        List<ColumnMeta> columns = new ArrayList<>();
        ColumnMeta id = column("id", Types.BIGINT, "BIGINT", 19, 0);
        id.setNullable(false);
        id.setPrimaryKey(true);
        columns.add(id);
        columns.add(column("n", Types.INTEGER, "INT", 10, 0));
        columns.add(column("s", Types.SMALLINT, "SMALLINT", 5, 0));
        columns.add(column("t1", Types.TINYINT, "TINYINT", 3, 0));
        columns.add(column("name", Types.VARCHAR, "VARCHAR", 50, 0));
        columns.add(column("wide", Types.VARCHAR, "VARCHAR", 4000, 0));
        columns.add(column("amount", Types.DECIMAL, "DECIMAL", 10, 2));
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
