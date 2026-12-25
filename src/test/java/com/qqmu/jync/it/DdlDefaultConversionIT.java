package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.MySqlDialect;
import com.qqmu.jync.service.converter.OracleDialect;
import com.qqmu.jync.service.converter.PostgresDialect;
import com.qqmu.jync.service.metadata.MySQLMetadataReader;
import com.qqmu.jync.service.metadata.OracleMetadataReader;
import com.qqmu.jync.service.metadata.SqlServerMetadataReader;

/**
 * Real-database probe for column-default DDL conversion. Env-gated so the default test run
 * skips it; point the JYNC_DDL_* variables at real Oracle / MySQL / OceanBase / SQL Server /
 * PostgreSQL instances to execute the generated CREATE TABLE statements.
 *
 * <p>2026-12-24 local verification:
 * Oracle 23ai Free → MySQL 8.4.11 / OceanBase CE 4.4.2.1; SQL Server 2022 → PostgreSQL 16.15.
 */
class DdlDefaultConversionIT {

    private static Connection open(String urlEnv, String userEnv, String passEnv) throws SQLException {
        String url = System.getenv(urlEnv);
        assumeTrue(url != null && !url.isBlank(), urlEnv + " is not set");
        return DriverManager.getConnection(url, System.getenv(userEnv),
                System.getenv(passEnv) == null ? "" : System.getenv(passEnv));
    }

    private static boolean envPresent(String name) {
        String v = System.getenv(name);
        return v != null && !v.isBlank();
    }

    private static void exec(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    private static void dropQuietly(Connection c, String sql) {
        try (Statement st = c.createStatement()) {
            st.execute(sql);
        } catch (SQLException ignored) {
        }
    }

    private static Map<String, String> defaults(Connection c, String sql, String nameCol,
                                                String defCol) throws SQLException {
        Map<String, String> out = new LinkedHashMap<>();
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                out.put(rs.getString(nameCol).toUpperCase(Locale.ROOT), rs.getString(defCol));
            }
        }
        return out;
    }

    @Test
    void oracleVarcharSysdateDefaultsCreateSuccessfullyOnMysqlAndOceanBase() throws SQLException {
        assumeTrue(envPresent("JYNC_DDL_ORACLE_URL") && envPresent("JYNC_DDL_MYSQL_URL")
                && envPresent("JYNC_DDL_OB_URL"), "Oracle/MySQL/OB env not set");
        try (Connection oracle = open("JYNC_DDL_ORACLE_URL", "JYNC_DDL_ORACLE_USER",
                "JYNC_DDL_ORACLE_PASSWORD")) {
            dropQuietly(oracle, "DROP TABLE DDL_DEFAULTS PURGE");
            exec(oracle, "CREATE TABLE DDL_DEFAULTS ("
                    + "ID NUMBER(19) PRIMARY KEY,"
                    + "CJSJ VARCHAR2(20) DEFAULT SYSDATE,"
                    + "XGSJ VARCHAR2(20) DEFAULT SYSDATE,"
                    + "TS TIMESTAMP DEFAULT SYSTIMESTAMP,"
                    + "D DATE DEFAULT SYSDATE,"
                    + "N NUMBER(10) DEFAULT 7,"
                    + "NOTE VARCHAR2(20) DEFAULT 'N',"
                    + "EXPR VARCHAR2(20) DEFAULT ('A' || 'B'))");
            TableMeta meta = new OracleMetadataReader().readTable(oracle, "DDLTEST", "DDL_DEFAULTS");

            try (Connection mysql = open("JYNC_DDL_MYSQL_URL", "JYNC_DDL_MYSQL_USER",
                    "JYNC_DDL_MYSQL_PASSWORD")) {
                dropQuietly(mysql, "DROP TABLE IF EXISTS DDL_DEFAULTS_MY");
                String ddl = new MySqlDialect().getCreateTableSql(meta, "test",
                        "DDL_DEFAULTS_MY", DatabaseType.ORACLE);
                exec(mysql, ddl);
                Map<String, String> defs = defaults(mysql,
                        "SELECT COLUMN_NAME, COLUMN_DEFAULT FROM information_schema.COLUMNS "
                                + "WHERE TABLE_SCHEMA='test' AND TABLE_NAME='DDL_DEFAULTS_MY'",
                        "COLUMN_NAME", "COLUMN_DEFAULT");
                assertThat(defs.get("CJSJ")).isNull();
                assertThat(defs.get("XGSJ")).isNull();
                assertThat(defs.get("TS")).containsIgnoringCase("CURRENT_TIMESTAMP");
                assertThat(defs.get("D")).containsIgnoringCase("CURRENT_TIMESTAMP");
                assertThat(defs.get("N")).isEqualTo("7");
                assertThat(defs.get("NOTE")).contains("N");
                assertThat(defs.get("EXPR")).isNull();
            }

            try (Connection ob = open("JYNC_DDL_OB_URL", "JYNC_DDL_OB_USER",
                    "JYNC_DDL_OB_PASSWORD")) {
                dropQuietly(ob, "DROP TABLE IF EXISTS DDL_DEFAULTS_OB");
                String ddl = new MySqlDialect().forProduct(DatabaseType.OCEANBASE)
                        .getCreateTableSql(meta, "test", "DDL_DEFAULTS_OB", DatabaseType.ORACLE);
                exec(ob, ddl);
                Map<String, String> defs = defaults(ob,
                        "SELECT COLUMN_NAME, COLUMN_DEFAULT FROM information_schema.COLUMNS "
                                + "WHERE TABLE_SCHEMA='test' AND TABLE_NAME='DDL_DEFAULTS_OB'",
                        "COLUMN_NAME", "COLUMN_DEFAULT");
                assertThat(defs.get("CJSJ")).isNull();
                assertThat(defs.get("XGSJ")).isNull();
                assertThat(defs.get("TS")).containsIgnoringCase("CURRENT_TIMESTAMP");
                assertThat(defs.get("D")).containsIgnoringCase("CURRENT_TIMESTAMP");
                assertThat(defs.get("N")).isEqualTo("7");
                assertThat(defs.get("NOTE")).contains("N");
                assertThat(defs.get("EXPR")).isNull();
            }
        }
    }

    @Test
    void sqlServerParenthesizedDefaultsCreateSuccessfullyOnPostgres() throws SQLException {
        assumeTrue(envPresent("JYNC_DDL_MSSQL_URL") && envPresent("JYNC_DDL_PG_URL"),
                "SQL Server/PostgreSQL env not set");
        try (Connection mssql = open("JYNC_DDL_MSSQL_URL", "JYNC_DDL_MSSQL_USER",
                "JYNC_DDL_MSSQL_PASSWORD")) {
            dropQuietly(mssql, "DROP TABLE dbo.ddl_defaults");
            exec(mssql, "CREATE TABLE dbo.ddl_defaults ("
                    + "id INT PRIMARY KEY,"
                    + "v_col VARCHAR(20) DEFAULT (N'abc'),"
                    + "n INT DEFAULT ((0)),"
                    + "ts DATETIME2 DEFAULT (sysdatetime()),"
                    + "dt DATETIME DEFAULT (getdate()),"
                    + "flag BIT DEFAULT ((1)),"
                    + "expr VARCHAR(20) DEFAULT ('a' + 'b'),"
                    + "v_time VARCHAR(20) DEFAULT (getdate()))");
            TableMeta meta = new SqlServerMetadataReader().readTable(mssql, "dbo", "ddl_defaults");

            try (Connection pg = open("JYNC_DDL_PG_URL", "JYNC_DDL_PG_USER",
                    "JYNC_DDL_PG_PASSWORD")) {
                dropQuietly(pg, "DROP TABLE IF EXISTS ddl_defaults");
                String ddl = new PostgresDialect().getCreateTableSql(meta, "public",
                        "ddl_defaults", DatabaseType.SQLSERVER);
                exec(pg, ddl);
                Map<String, String> defs = defaults(pg,
                        "SELECT column_name, column_default FROM information_schema.columns "
                                + "WHERE table_schema='public' AND table_name='ddl_defaults'",
                        "column_name", "column_default");
                assertThat(defs.get("V_COL")).contains("'abc'");
                assertThat(defs.get("N")).isEqualTo("0");
                assertThat(defs.get("TS")).containsIgnoringCase("CURRENT_TIMESTAMP");
                assertThat(defs.get("DT")).containsIgnoringCase("CURRENT_TIMESTAMP");
                assertThat(defs.get("FLAG")).isEqualToIgnoringCase("true");
                assertThat(defs.get("EXPR")).isNull();
                assertThat(defs.get("V_TIME")).isNull();
            }
        }
    }

    @Test
    void mysqlDefaultsCreateSuccessfullyOnPostgresAndOracle() throws SQLException {
        assumeTrue(envPresent("JYNC_DDL_MYSQL_URL") && envPresent("JYNC_DDL_PG_URL")
                && envPresent("JYNC_DDL_ORACLE_URL"), "MySQL/PostgreSQL/Oracle env not set");
        try (Connection mysql = open("JYNC_DDL_MYSQL_URL", "JYNC_DDL_MYSQL_USER",
                "JYNC_DDL_MYSQL_PASSWORD")) {
            dropQuietly(mysql, "DROP TABLE IF EXISTS ddl_defaults_mysql");
            exec(mysql, "CREATE TABLE ddl_defaults_mysql ("
                    + "id BIGINT PRIMARY KEY AUTO_INCREMENT,"
                    + "note VARCHAR(20) DEFAULT 'N',"
                    + "flag TINYINT(1) DEFAULT 0,"
                    + "ts DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6),"
                    + "expr VARCHAR(20) DEFAULT (CONCAT('a','b')))");
            TableMeta meta = new MySQLMetadataReader().readTable(mysql, "test", "ddl_defaults_mysql");

            try (Connection pg = open("JYNC_DDL_PG_URL", "JYNC_DDL_PG_USER",
                    "JYNC_DDL_PG_PASSWORD")) {
                dropQuietly(pg, "DROP TABLE IF EXISTS ddl_defaults_mysql");
                String ddl = new PostgresDialect().getCreateTableSql(meta, "public",
                        "ddl_defaults_mysql", DatabaseType.MYSQL);
                exec(pg, ddl);
                Map<String, String> defs = defaults(pg,
                        "SELECT column_name, column_default FROM information_schema.columns "
                                + "WHERE table_schema='public' AND table_name='ddl_defaults_mysql'",
                        "column_name", "column_default");
                assertThat(defs.get("NOTE")).contains("'N'");
                assertThat(defs.get("FLAG")).isEqualTo("0");
                assertThat(defs.get("TS")).containsIgnoringCase("CURRENT_TIMESTAMP");
                assertThat(defs.get("EXPR")).isNull();
            }

            try (Connection oracle = open("JYNC_DDL_ORACLE_URL", "JYNC_DDL_ORACLE_USER",
                    "JYNC_DDL_ORACLE_PASSWORD")) {
                dropQuietly(oracle, "DROP TABLE DDL_DEFAULTS_MY PURGE");
                String ddl = new OracleDialect().getCreateTableSql(meta, "DDLTEST",
                        "DDL_DEFAULTS_MY", DatabaseType.MYSQL);
                exec(oracle, ddl);
                Map<String, String> defs = defaults(oracle,
                        "SELECT COLUMN_NAME, DATA_DEFAULT FROM ALL_TAB_COLUMNS "
                                + "WHERE OWNER='DDLTEST' AND TABLE_NAME='DDL_DEFAULTS_MY'",
                        "COLUMN_NAME", "DATA_DEFAULT");
                assertThat(defs.get("NOTE")).contains("'N'");
                assertThat(defs.get("TS")).containsIgnoringCase("SYSTIMESTAMP");
                assertThat(defs.get("EXPR")).isNull();
            }
        }
    }
    @Test
    void mariadbAndOceanBaseLiteralDefaultsCreateOnPostgres() throws SQLException {
        assumeTrue(envPresent("JYNC_DDL_MARIADB_URL") && envPresent("JYNC_DDL_OB_URL")
                && envPresent("JYNC_DDL_PG_URL"), "MariaDB/OB/PostgreSQL env not set");
        verifyMySqlFamilySource("JYNC_DDL_MARIADB_URL", "JYNC_DDL_MARIADB_USER",
                "JYNC_DDL_MARIADB_PASSWORD");
        verifyMySqlFamilySource("JYNC_DDL_OB_URL", "JYNC_DDL_OB_USER", "JYNC_DDL_OB_PASSWORD");
    }

    private void verifyMySqlFamilySource(String urlEnv, String userEnv, String passEnv)
            throws SQLException {
        try (Connection src = open(urlEnv, userEnv, passEnv)) {
            dropQuietly(src, "DROP TABLE IF EXISTS probe_def");
            exec(src, "CREATE TABLE probe_def ("
                    + "id INT PRIMARY KEY,"
                    + "s VARCHAR(50) DEFAULT 'hello',"
                    + "q VARCHAR(50) DEFAULT 'it''s',"
                    + "quote_val VARCHAR(50) DEFAULT '''abc''',"
                    + "emp VARCHAR(50) DEFAULT '',"
                    + "dt DATE DEFAULT '2026-12-24',"
                    + "num INT DEFAULT 5,"
                    + "en ENUM('a','b') DEFAULT 'b',"
                    + "ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,"
                    + "expr VARCHAR(50) DEFAULT (CONCAT('a','b')))");
            TableMeta meta = new MySQLMetadataReader().readTable(src, "test", "probe_def");
            try (Connection pg = open("JYNC_DDL_PG_URL", "JYNC_DDL_PG_USER",
                    "JYNC_DDL_PG_PASSWORD")) {
                dropQuietly(pg, "DROP TABLE IF EXISTS probe_def");
                String ddl = new PostgresDialect().getCreateTableSql(meta, "public",
                        "probe_def", DatabaseType.MYSQL);
                exec(pg, ddl);
                Map<String, String> defs = defaults(pg,
                        "SELECT column_name, column_default FROM information_schema.columns "
                                + "WHERE table_schema='public' AND table_name='probe_def'",
                        "column_name", "column_default");
                assertThat(defs.get("S")).contains("'hello'");
                assertThat(defs.get("Q")).contains("it''s");
                assertThat(defs.get("QUOTE_VAL")).contains("'''abc'''");
                assertThat(defs.get("EMP")).contains("''");
                assertThat(defs.get("DT")).contains("'2026-12-24'");
                assertThat(defs.get("NUM")).isEqualTo("5");
                assertThat(defs.get("EN")).contains("'b'");
                assertThat(defs.get("TS")).containsIgnoringCase("CURRENT_TIMESTAMP");
                assertThat(defs.get("EXPR")).isNull();
            }
        }
    }

}
