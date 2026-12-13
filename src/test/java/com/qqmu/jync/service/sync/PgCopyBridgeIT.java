package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * COPY 快路径的机制级真库验收：反射桥接 + CSV 渲染在真 PostgreSQL 上往返混合类型；
 * 段失败时 copyIn 取消且事务回滚（回落批量 upsert 的前提）。
 * 显式运行：{@code mvn test -Dtest=PgCopyBridgeIT}；没有 Docker 时整类跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
class PgCopyBridgeIT {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("copyit")
                    .withUsername("jync")
                    .withPassword("jync");

    private static final List<String> ORDER = List.of("id", "name", "blob", "flag", "ts");
    private static final Map<String, Integer> TYPES = Map.of(
            "id", Types.INTEGER, "name", Types.VARCHAR, "blob", Types.VARBINARY,
            "flag", Types.BOOLEAN, "ts", Types.TIMESTAMP);

    private Connection open() throws Exception {
        Connection conn = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
        conn.setAutoCommit(false);
        return conn;
    }

    @Test
    void mixedTypesRoundTripThroughTheCopyProtocol() throws Exception {
        try (Connection conn = open(); Statement st = conn.createStatement()) {
            assertThat(PgCopyBridge.available(conn)).isTrue();
            st.execute("CREATE TABLE t(id INT PRIMARY KEY, name TEXT, blob BYTEA, "
                    + "flag BOOLEAN, ts TIMESTAMP)");
            String sql = "COPY t (id, name, blob, flag, ts) FROM STDIN CSV";

            Map<String, Object> one = new LinkedHashMap<>();
            one.put("id", 1);
            one.put("name", "with,comma \"quote\"\nand newline");
            one.put("blob", new byte[]{1, 2, (byte) 255});
            one.put("flag", true);
            one.put("ts", java.sql.Timestamp.valueOf("2026-12-11 01:02:03.456"));
            Map<String, Object> two = new LinkedHashMap<>();
            two.put("id", 2);
            two.put("name", "");
            two.put("blob", null);
            two.put("flag", false);
            two.put("ts", null);

            long copied = PgCopyBridge.copyInCsv(conn, sql, List.of(
                    PgCopyRenderer.renderRow(one, ORDER, TYPES),
                    PgCopyRenderer.renderRow(two, ORDER, TYPES)));
            conn.commit();

            assertThat(copied).isEqualTo(2);
            ResultSet rs = st.executeQuery(
                    "SELECT name, blob, flag, ts FROM t WHERE id = 1");
            rs.next();
            assertThat(rs.getString(1)).isEqualTo("with,comma \"quote\"\nand newline");
            assertThat(rs.getBytes(2)).containsExactly(1, 2, 255);
            assertThat(rs.getBoolean(3)).isTrue();
            assertThat(rs.getTimestamp(4))
                    .isEqualTo(java.sql.Timestamp.valueOf("2026-12-11 01:02:03.456"));
            rs = st.executeQuery("SELECT name, blob, ts FROM t WHERE id = 2");
            rs.next();
            assertThat(rs.getString(1)).isEmpty();
            assertThat(rs.getBytes(2)).isNull();
            assertThat(rs.getTimestamp(3)).isNull();
        }
    }

    @Test
    void aPreRenderedSegmentStreamsAsOneBuffer() throws Exception {
        try (Connection conn = open(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE v(id INT PRIMARY KEY, name TEXT)");
            String sql = "COPY v (id, name) FROM STDIN CSV";
            StringBuilder line = new StringBuilder();
            Integer[] types = {Types.INTEGER, Types.VARCHAR};
            PgCopyRenderer.renderRow(Map.of("id", 1, "name", "a"), List.of("id", "name"),
                    types, line);
            byte[] first = line.toString().getBytes(StandardCharsets.UTF_8);
            PgCopyRenderer.renderRow(Map.of("id", 2, "name", "b"), List.of("id", "name"),
                    types, line);
            byte[] second = line.toString().getBytes(StandardCharsets.UTF_8);
            byte[] segment = new byte[first.length + second.length];
            System.arraycopy(first, 0, segment, 0, first.length);
            System.arraycopy(second, 0, segment, first.length, second.length);

            assertThat(PgCopyBridge.copyInCsv(conn, sql, segment)).isEqualTo(2);
            conn.commit();
            ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM v");
            rs.next();
            assertThat(rs.getLong(1)).isEqualTo(2);
        }
    }

    @Test
    void aFailedSegmentCancelsAndRollsBackSoTheBatchFallbackStartsClean() throws Exception {
        try (Connection conn = open(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE u(id INT PRIMARY KEY, name TEXT)");
            conn.commit();
            String sql = "COPY u (id, name) FROM STDIN CSV";

            byte[] good = PgCopyRenderer.renderRow(
                    Map.of("id", 1, "name", "ok"), List.of("id", "name"),
                    Map.of("id", Types.INTEGER, "name", Types.VARCHAR));
            assertThatThrownBy(() -> PgCopyBridge.copyInCsv(conn, sql, List.of(good,
                    "1,ok\n2,dup\n".getBytes(StandardCharsets.UTF_8))))
                    .isInstanceOf(Exception.class);

            // 失败的 COPY 使整个事务 aborted：回落批量前必须先回滚（生产路径同）。
            conn.rollback();
            // 段被取消且未提交：回落批量前表必须仍是空的。
            ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM u");
            rs.next();
            assertThat(rs.getLong(1)).isZero();
            // 连接仍可用：回落的批量 upsert 要用同一条连接。
            st.execute("INSERT INTO u VALUES (3, 'after')");
            conn.commit();
            rs = st.executeQuery("SELECT COUNT(*) FROM u");
            rs.next();
            assertThat(rs.getLong(1)).isEqualTo(1);
        }
    }
}
