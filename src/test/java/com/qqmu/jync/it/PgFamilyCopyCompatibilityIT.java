package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.Locale;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * Raw COPY CSV compatibility probe for PostgreSQL-family products beyond PostgreSQL/Kingbase.
 * Run per vendor candidate with:
 * JYNC_PGFAMILY_IT_URL / USER / PASSWORD / TYPE (or PREFIX) and optional SCHEMA.
 * The probe verifies NULL vs empty string, commas/quotes/newlines, unicode, numeric,
 * timestamp and bytea round-trip before a product may be added to PgCopyBridge's allowlist.
 * Validated: PostgreSQL 16, KingbaseES V9, HighGo 6.0.1, Vastbase G100 (A and PG
 * compatibility) and openGauss 5.0 in PG-compatibility mode. openGauss A-compatibility
 * fails CSV because COPY input turns stored empty strings into NULL; PgCopyBridge gates
 * openGauss CSV COPY on the live database compatibility mode.
 */
@EnabledIfEnvironmentVariable(named = "JYNC_PGFAMILY_IT_URL", matches = ".+")
class PgFamilyCopyCompatibilityIT {

    @Test
    void vendorCopyCsvPreservesNullEmptyAndScalarTypes() throws Exception {
        String url = System.getenv("JYNC_PGFAMILY_IT_URL");
        String user = System.getenv("JYNC_PGFAMILY_IT_USER");
        String pass = System.getenv("JYNC_PGFAMILY_IT_PASSWORD");
        assumeTrue(user != null && pass != null, "credentials are required");
        String schema = System.getenv("JYNC_PGFAMILY_IT_SCHEMA");
        String type = env("JYNC_PGFAMILY_IT_TYPE", "POSTGRESQL").toUpperCase(Locale.ROOT);
        String prefix = System.getenv("JYNC_PGFAMILY_IT_PREFIX");
        if (prefix == null || prefix.isBlank()) {
            prefix = switch (type) {
                case "POSTGRESQL", "RASESQL", "SEABOXSQL" -> "org.postgresql";
                case "KINGBASE" -> "com.kingbase8";
                case "HIGHGO" -> "com.highgo.jdbc";
                case "VASTBASE" -> "cn.com.vastbase";
                case "OPENGAUSS" -> "org.opengauss";
                default -> null;
            };
        }
        assumeTrue(prefix != null && !prefix.isBlank(),
                "set JYNC_PGFAMILY_IT_PREFIX for this product");
        String src = qualified(schema, "jync_copy_probe_src");
        String dst = qualified(schema, "jync_copy_probe_dst");
        try (Connection c = DriverManager.getConnection(url, user, pass)) {
            try (Statement st = c.createStatement()) {
                dropQuietly(st, src);
                dropQuietly(st, dst);
                st.execute("CREATE TABLE " + src
                        + " (id INT PRIMARY KEY, txt TEXT, vc VARCHAR(100), amount NUMERIC(12,3),"
                        + " ts TIMESTAMP, flag BOOLEAN, raw BYTEA)");
                st.execute("CREATE TABLE " + dst
                        + " (id INT PRIMARY KEY, txt TEXT, vc VARCHAR(100), amount NUMERIC(12,3),"
                        + " ts TIMESTAMP, flag BOOLEAN, raw BYTEA)");
            }
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + src
                    + " VALUES (?,?,?,?,?,?,?)")) {
                ps.setInt(1, 1);
                ps.setNull(2, java.sql.Types.VARCHAR);
                ps.setNull(3, java.sql.Types.VARCHAR);
                ps.setNull(4, java.sql.Types.NUMERIC);
                ps.setNull(5, java.sql.Types.TIMESTAMP);
                ps.setNull(6, java.sql.Types.BOOLEAN);
                ps.setNull(7, java.sql.Types.VARBINARY);
                ps.executeUpdate();

                ps.setInt(1, 2);
                ps.setString(2, "");
                ps.setString(3, "empty");
                ps.setBigDecimal(4, BigDecimal.ZERO);
                ps.setTimestamp(5, Timestamp.valueOf("2026-01-02 03:04:05.123456"));
                ps.setBoolean(6, false);
                ps.setBytes(7, new byte[0]);
                ps.executeUpdate();

                ps.setInt(1, 3);
                ps.setString(2, "comma,quote\"line\n第二行");
                ps.setString(3, "中文");
                ps.setBigDecimal(4, new BigDecimal("-123.456"));
                ps.setTimestamp(5, Timestamp.valueOf("2026-12-31 23:59:59.5"));
                ps.setBoolean(6, true);
                ps.setBytes(7, new byte[]{0, 1, (byte) 0x7f, (byte) 0xff});
                ps.executeUpdate();
            }
            String sourceEmpty;
            try (Statement st = c.createStatement();
                 ResultSet rs = st.executeQuery("SELECT txt FROM " + src + " WHERE id = 2")) {
                assertThat(rs.next()).isTrue();
                sourceEmpty = rs.getString(1);
            }
            byte[] csv = copyOut(c, prefix, "COPY (SELECT id, txt, vc, amount, ts, flag, raw"
                    + " FROM " + src + " ORDER BY id) TO STDOUT CSV");
            copyIn(c, prefix, "COPY " + dst
                    + " (id, txt, vc, amount, ts, flag, raw) FROM STDIN CSV", csv);
            verifyCopiedRows(c, dst, sourceEmpty);
            try (Statement st = c.createStatement()) {
                st.execute("DELETE FROM " + dst);
            }
            byte[] binary = copyOut(c, prefix, "COPY (SELECT id, txt, vc, amount, ts, flag,"
                    + " raw FROM " + src + " ORDER BY id) TO STDOUT BINARY");
            copyIn(c, prefix, "COPY " + dst
                    + " (id, txt, vc, amount, ts, flag, raw) FROM STDIN BINARY", binary);
            verifyCopiedRows(c, dst, sourceEmpty);
            System.out.println("PG_COPY_COMPAT PASS " + type + " (" + prefix + ")");
        } finally {
            try (Connection c = DriverManager.getConnection(url, user, pass);
                 Statement st = c.createStatement()) {
                dropQuietly(st, src);
                dropQuietly(st, dst);
            }
        }
    }

    private static void verifyCopiedRows(Connection c, String dst, String sourceEmpty)
            throws Exception {
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, txt, vc, amount, ts, flag, raw"
                     + " FROM " + dst + " ORDER BY id")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).isEqualTo(1);
            assertThat(rs.getString(2)).isNull();
            assertThat(rs.getString(3)).isNull();
            assertThat(rs.getBigDecimal(4)).isNull();
            assertThat(rs.getTimestamp(5)).isNull();
            assertThat(rs.getObject(6)).isNull();
            assertThat(rs.getBytes(7)).isNull();

            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).isEqualTo(2);
            // openGauss/Vastbase A-compatibility stores '' as NULL before COPY ever runs;
            // what must round-trip is whatever the source actually holds.
            assertThat(rs.getString(2)).isEqualTo(sourceEmpty);
            assertThat(rs.getString(3)).isEqualTo("empty");
            assertThat(rs.getBigDecimal(4)).isEqualByComparingTo(BigDecimal.ZERO);
            assertThat(rs.getTimestamp(5))
                    .isEqualTo(Timestamp.valueOf("2026-01-02 03:04:05.123456"));
            assertThat(rs.getBoolean(6)).isFalse();
            assertThat(rs.getBytes(7)).isEmpty();

            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).isEqualTo(3);
            assertThat(rs.getString(2)).isEqualTo("comma,quote\"line\n第二行");
            assertThat(rs.getString(3)).isEqualTo("中文");
            assertThat(rs.getBigDecimal(4)).isEqualByComparingTo("-123.456");
            assertThat(rs.getTimestamp(5))
                    .isEqualTo(Timestamp.valueOf("2026-12-31 23:59:59.5"));
            assertThat(rs.getBoolean(6)).isTrue();
            assertThat(rs.getBytes(7)).containsExactly(0, 1, 0x7f, (byte) 0xff);
            assertThat(rs.next()).isFalse();
        }
    }

    private static byte[] copyOut(Connection conn, String prefix, String sql) throws Exception {
        Class<?> base = Class.forName(prefix + ".core.BaseConnection");
        Object pg = conn.unwrap(base);
        Class<?> managerType = Class.forName(prefix + ".copy.CopyManager");
        Constructor<?> ctor = managerType.getConstructor(base);
        Object manager = ctor.newInstance(pg);
        Method copyOut = managerType.getMethod("copyOut", String.class);
        Object copy = copyOut.invoke(manager, sql);
        Class<?> copyType = Class.forName(prefix + ".copy.CopyOut");
        Method read = copyType.getMethod("readFromCopy");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        while (true) {
            byte[] chunk = (byte[]) read.invoke(copy);
            if (chunk == null) {
                break;
            }
            out.write(chunk);
        }
        return out.toByteArray();
    }

    private static void copyIn(Connection conn, String prefix, String sql, byte[] data)
            throws Exception {
        Class<?> base = Class.forName(prefix + ".core.BaseConnection");
        Object pg = conn.unwrap(base);
        Class<?> managerType = Class.forName(prefix + ".copy.CopyManager");
        Constructor<?> ctor = managerType.getConstructor(base);
        Object manager = ctor.newInstance(pg);
        Method copyIn = managerType.getMethod("copyIn", String.class);
        Object copy = copyIn.invoke(manager, sql);
        Class<?> copyType = Class.forName(prefix + ".copy.CopyIn");
        Method write = copyType.getMethod("writeToCopy", byte[].class, int.class, int.class);
        Method end = copyType.getMethod("endCopy");
        write.invoke(copy, data, 0, data.length);
        end.invoke(copy);
    }

    private static void dropQuietly(Statement st, String table) {
        try {
            st.execute("DROP TABLE " + table);
        } catch (Exception ignored) {
            // best-effort cleanup
        }
    }

    private static String qualified(String schema, String table) {
        return schema == null || schema.isBlank()
                ? "\"" + table + "\"" : "\"" + schema + "\".\"" + table + "\"";
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
