package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.PostgresqlDialect;
import com.qqmu.jync.service.monitor.CursorStrategy;

/**
 * 游标列的值全是 PostgreSQL 特殊值 {@code '-infinity'} 时，增量水位的整条往返：
 * MAX 读回字面量 → 游标持久化与重解析 → {@code ?::timestamp} 绑回服务端 → 出现有限值后
 * 窗口正常前进。修复前该表每轮报 "Unparseable high-watermark" 并停止同步。
 *
 * <p>显式运行：{@code mvn test -Dtest=PostgresInfinityWatermarkIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class PostgresInfinityWatermarkIT {

    @Container
    @SuppressWarnings("resource")
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("jync")
                    .withUsername("jync")
                    .withPassword("jync");

    private static Connection connect() throws Exception {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), "jync", "jync");
    }

    /** The production watermark read, folded into one helper. */
    private static String watermarkLiteral(Statement st) throws Exception {
        try (ResultSet rs = st.executeQuery("SELECT MAX(ts) FROM t")) {
            rs.next();
            Object value = JdbcRowMapper.readTemporal(rs, 1, Types.TIMESTAMP, "timestamp",
                    DatabaseType.POSTGRESQL);
            return JdbcRowMapper.cursorToString(value);
        }
    }

    @Test
    void aDateColumnStuckAtNegativeInfinityKeepsItsSentinelInsteadOfASentinelYear()
            throws Exception {
        // getDate turns '-infinity' into 9055-12-03, and a cursor from that year silently
        // strands every real date (all read as "already delivered"). The literal must win.
        PostgresqlDialect dialect = new PostgresqlDialect();
        try (Connection conn = connect();
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE td (id INT PRIMARY KEY, d DATE)");
            st.execute("INSERT INTO td VALUES (1, '-infinity')");

            String literal;
            try (ResultSet rs = st.executeQuery("SELECT MAX(d) FROM td")) {
                rs.next();
                Object value = DataSyncService.readWatermarkValue(rs,
                        CursorStrategy.timestamp("d", Types.DATE, "test"), "date",
                        DatabaseType.POSTGRESQL);
                literal = JdbcRowMapper.cursorToString(value);
            }
            assertThat(literal).isEqualTo("-infinity");
            assertThat(JdbcRowMapper.cursorFromString(literal, Types.DATE)).isEqualTo("-infinity");

            String cast = dialect.comparisonPlaceholder(Types.DATE, literal);
            assertThat(cast).isEqualTo("?::date");
            try (var ps = conn.prepareStatement("SELECT COUNT(*) FROM td WHERE d <= " + cast)) {
                JdbcRowMapper.bindParameter(ps, 1, literal, dialect);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    assertThat(rs.getInt(1)).isEqualTo(1);
                }
            }
        }
    }

    @Test
    void aNumericColumnStuckAtNegativeInfinityRoundsTripsThroughItsText() throws Exception {
        // pgjdbc returns NUMERIC (14+) infinity from getObject as a Double("-Infinity")
        // (getBigDecimal throws); the text form binds back with the numeric cast and the
        // window advances once a finite value arrives.
        PostgresqlDialect dialect = new PostgresqlDialect();
        try (Connection conn = connect();
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE tn (id INT PRIMARY KEY, n NUMERIC)");
            st.execute("INSERT INTO tn VALUES (1, '-Infinity')");

            String literal;
            try (ResultSet rs = st.executeQuery("SELECT MAX(n) FROM tn")) {
                rs.next();
                Object value = DataSyncService.readWatermarkValue(rs,
                        CursorStrategy.identity("n", Types.NUMERIC, "test"), "numeric",
                        DatabaseType.POSTGRESQL);
                literal = JdbcRowMapper.cursorToString(value);
            }
            assertThat(literal).isEqualTo("-Infinity");
            assertThat(JdbcRowMapper.cursorFromString(literal, Types.NUMERIC))
                    .isEqualTo("-Infinity");

            String cast = dialect.comparisonPlaceholder(Types.NUMERIC, literal);
            assertThat(cast).isEqualTo("?::numeric");
            try (var ps = conn.prepareStatement("SELECT COUNT(*) FROM tn WHERE n <= " + cast)) {
                JdbcRowMapper.bindParameter(ps, 1, literal, dialect);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    assertThat(rs.getInt(1)).isEqualTo(1);
                }
            }

            st.execute("INSERT INTO tn VALUES (2, 5)");
            try (ResultSet rs = st.executeQuery("SELECT MAX(n) FROM tn")) {
                rs.next();
                Object value = DataSyncService.readWatermarkValue(rs,
                        CursorStrategy.identity("n", Types.NUMERIC, "test"), "numeric",
                        DatabaseType.POSTGRESQL);
                assertThat(DataSyncService.isAfter(value, literal)).isTrue();
            }
        }
    }

    @Test
    void aTableStuckAtNegativeInfinityResumesOnceAFiniteValueArrives() throws Exception {
        PostgresqlDialect dialect = new PostgresqlDialect();
        String cast = dialect.comparisonPlaceholder(Types.TIMESTAMP);
        try (Connection conn = connect();
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP)");
            st.execute("INSERT INTO t VALUES (1, '-infinity')");

            // 1) MAX reads back as the sentinel literal — not a driver sentinel year.
            String literal = watermarkLiteral(st);
            assertThat(literal).isEqualTo("-infinity");

            // 2) It persists and re-parses as the same literal (this was the failing step).
            assertThat(JdbcRowMapper.cursorFromString(literal, Types.TIMESTAMP))
                    .isEqualTo("-infinity");

            // 3) The literal binds through the production cast placeholder: the seed's
            //    bounded read (col <= watermark) still delivers the -infinity row.
            try (var ps = conn.prepareStatement("SELECT COUNT(*) FROM t WHERE ts <= " + cast)) {
                JdbcRowMapper.bindParameter(ps, 1, literal, dialect);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    assertThat(rs.getInt(1)).isEqualTo(1);
                }
            }

            // 4) A finite value arrives: the watermark moves and the window
            //    (lastCursor, watermark] delivers exactly the new row.
            st.execute("INSERT INTO t VALUES (2, TIMESTAMP '2026-12-12 10:00:00')");
            String finite = watermarkLiteral(st);
            assertThat(DataSyncService.isAfter(
                    JdbcRowMapper.cursorFromString(finite, Types.TIMESTAMP), literal)).isTrue();
            try (var ps = conn.prepareStatement(
                    "SELECT COUNT(*) FROM t WHERE ts > " + cast + " AND ts <= " + cast)) {
                JdbcRowMapper.bindParameter(ps, 1, literal, dialect);
                JdbcRowMapper.bindParameter(ps, 2, finite, dialect);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    assertThat(rs.getInt(1)).isEqualTo(1);
                }
            }
        }
    }
}
